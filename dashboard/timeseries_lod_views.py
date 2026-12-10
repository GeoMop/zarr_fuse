"""Schedule bounded time-series reads for one Panel pane."""

import asyncio
import logging
from collections.abc import Callable

import numpy as np
import pandas as pd
from holoviews import streams

from dashboard.timeseries_loader import SeriesKey, TimeseriesLoader, TimeseriesWindow


logger = logging.getLogger(__name__)
WindowChanged = streams.Stream.define("LODWindowChanged", revision=0)
Bounds = tuple[pd.Timestamp, pd.Timestamp]
Request = tuple[Bounds, tuple[SeriesKey, ...]]


def visible_bounds(x_range, bounds: Bounds) -> Bounds | None:
    """Clamp the browser's time range to the source date range."""
    if x_range is None or len(x_range) != 2:
        return None
    try:
        start, end = (
            pd.Timestamp(value, unit="ms") if isinstance(value, (int, float, np.number)) else pd.Timestamp(value)
            for value in x_range
        )
        if pd.isna(start) or pd.isna(end):
            return None
        start, end = max(start, bounds[0]), min(end, bounds[1])
    except (TypeError, ValueError, OverflowError):
        return None
    return (start, end) if start < end else None


class PaneWindow:
    """Keep one worker active and publish only the latest requested window."""

    def __init__(self, doc, loader: TimeseriesLoader, *, raw_only: bool, is_current: Callable[[], bool]) -> None:
        self.doc = doc
        self.loader = loader
        self.raw_only = raw_only
        self.is_current = is_current
        self.changed = WindowChanged()
        self.selection_stream: streams.Params | None = None
        self.wanted: Request | None = None
        self.loaded: tuple[Request, TimeseriesWindow] | None = None
        self._task = None
        self._timer = None
        self._delivery = None
        self.closed = False

    def request(self, bounds: Bounds, series: tuple[SeriesKey, ...]) -> TimeseriesWindow:
        if self.closed or not self.is_current():
            return TimeseriesWindow({})
        key = (bounds, series) if series else None
        if key != self.wanted:
            self.wanted = key
            self._cancel_timer()
            if key is not None and (self.loaded is None or self.loaded[0] != key):
                if self.doc is None:
                    self.loaded = key, self._read(key)
                else:
                    self._timer = self.doc.add_timeout_callback(self._start, 100)
        if key is None:
            return TimeseriesWindow({})
        if self.loaded is not None and self.loaded[0] == key:
            return self.loaded[1]
        return TimeseriesWindow({}, status="Loading time series…")

    def _read(self, key: Request) -> TimeseriesWindow:
        bounds, series = key
        try:
            return self.loader.read(*bounds, series, raw_only=self.raw_only)
        except Exception:
            logger.exception("Time-series window read failed")
            return TimeseriesWindow({}, status="Time-series read failed")

    def _start(self) -> None:
        self._timer = None
        if self.closed or not self.is_current() or self._task is not None or self.wanted is None:
            return
        if self.loaded is None or self.loaded[0] != self.wanted:
            self._task = asyncio.create_task(self._load(self.wanted))

    async def _load(self, key: Request) -> None:
        result = await asyncio.to_thread(self._read, key)
        if self.closed or not self.is_current():
            self._task = None
            return

        def deliver() -> None:
            self._delivery = self._task = None
            if self.closed or not self.is_current():
                return
            if self.wanted == key:
                self.loaded = key, result
                self.changed.event(revision=self.changed.revision + 1)
            elif self._timer is None:
                self._start()

        self._delivery = self.doc.add_next_tick_callback(deliver)

    def _cancel_timer(self) -> None:
        if self._timer is not None:
            self.doc.remove_timeout_callback(self._timer)
            self._timer = None

    def close(self, *, session_destroyed: bool = False) -> None:
        self.closed = True
        if session_destroyed:
            self._timer = None  # The document already discarded its callbacks.
        self._cancel_timer()
        if self._delivery is not None and not session_destroyed:
            self.doc.remove_next_tick_callback(self._delivery)
        if self._task is not None:
            self._task.cancel()
        if self.selection_stream is not None:
            self.selection_stream.unwatch()
            self.selection_stream = None
        self._delivery = self._task = self.wanted = self.loaded = None
