"""Schedule and publish windowed reads for a time-series pane."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from threading import Event

import numpy as np
import pandas as pd
from holoviews import streams

from dashboard.perf_summary import count, measure_operation
from dashboard.profiling import operation

logger = logging.getLogger(__name__)
Bounds = tuple[pd.Timestamp, pd.Timestamp]
TraceKey = tuple[int, int]
Traces = dict[TraceKey, tuple[pd.DatetimeIndex, np.ndarray]]
WindowResult = tuple[Traces, str, tuple[Bounds, ...]]
_WindowChanged = streams.Stream.define("TimeseriesWindowChanged", revision=0)


def _plot_samples(parts, time_dim, depth_dim) -> tuple[pd.DatetimeIndex, np.ndarray]:
    """Join runs with NaNs so line glyphs stop at skipped storage blocks."""
    times, values = [], []
    for part in parts:
        if times:
            times.append(times[-1][-1:])
            values.append(np.full((1, values[-1].shape[1]), np.nan))
        times.append(pd.DatetimeIndex(part.indexes[time_dim]))
        if depth_dim in part.dims:
            values.append(part.transpose(time_dim, depth_dim).values)
        else:
            values.append(part.transpose(time_dim).values[:, None])
    if len(times) == 1:
        return times[0], values[0]
    return times[0].append(times[1:]), np.concatenate(values)


@dataclass(frozen=True)
class SiteWindow:
    """Depth positions requested for one entity."""

    entity: int
    depths: tuple[int, ...]
    single_trace: bool


@dataclass(frozen=True)
class _Request:
    bounds: Bounds
    sites: tuple[SiteWindow, ...]

    def covers(self, other: _Request) -> bool:
        start, end = self.bounds
        requested_start, requested_end = other.bounds
        if not start <= requested_start <= requested_end <= end:
            return False
        depths = {site.entity: set(site.depths) for site in self.sites}
        return all(
            set(site.depths) <= depths.get(site.entity, set()) for site in other.sites
        )


class TimeseriesWindow:
    """Keep one loaded window and coalesce requests while a read is in flight."""

    def __init__(self, doc, data, *, pane: str = "right") -> None:
        self.doc = doc
        self.data = data
        self.context = (data.view_name, data.group_path, data.display_variable)
        self.client = data.client
        self.pane = pane
        self._operation_name = f"timeseries.{pane}_window"
        self.changed = _WindowChanged()
        self._selection: streams.Params | None = None
        self._closed = False
        self._wanted: _Request | None = None
        self._loaded: dict[bool, tuple[_Request, WindowResult]] = {}
        self._error = ""
        self._timeout = None
        self._delivery = None
        self._active: tuple[_Request, Event, asyncio.Task] | None = None

    def watch_selection(self, selection_state) -> streams.Params:
        """Create the right-only watcher that must be released when the pane retires."""
        self._selection = streams.Params(selection_state, parameters=["version"])
        return self._selection

    def _is_current(self) -> bool:
        return not self._closed and self.context == (
            self.data.view_name,
            self.data.group_path,
            self.data.display_variable,
        )

    def _covered(self, request: _Request) -> WindowResult | None:
        exact = self._loaded.get(False)
        if exact is not None and exact[0].covers(request):
            return exact[1]
        preview = self._loaded.get(True)
        if preview is not None and preview[0] == request:
            return preview[1]
        return None

    def request(
        self,
        bounds: Bounds,
        sites: tuple[SiteWindow, ...],
        time_dim: str,
        depth_dim: str | None,
    ) -> WindowResult:
        """Queue an uncovered window and return available traces, status, and sampled coverage."""
        if not self._is_current():
            return {}, "", ()
        if not sites:
            self.clear_selection()
            return {}, "", ()
        request = _Request(bounds, sites)
        covered = self._covered(request)
        if request != self._wanted:
            self._wanted = request
            self._error = ""
            self._cancel_timeout()
            active_covers = False
            if self._active is not None:
                active, stop, _ = self._active
                active_covers = not stop.is_set() and (
                    active == request if self.pane == "left" else active.covers(request)
                )
                if not active_covers:
                    stop.set()
            if covered is not None:
                with measure_operation(f"{self._operation_name}.covered"):
                    count(f"{self._operation_name}.coverage_hit")
            elif not active_covers and self.doc is not None:
                self._timeout = self.doc.add_timeout_callback(
                    lambda: self._start(time_dim, depth_dim), 75
                )
        if self.doc is None:
            return {}, "", ()
        if covered is not None:
            return covered
        previous = {}
        coverage = ()
        status = self._error or "Loading window…"
        if self.pane == "left" and self._loaded:
            _, (previous, previous_status, coverage) = self._loaded.get(True) or self._loaded[False]
            if previous and previous_status:
                status = f"{previous_status} · {status}"
        return previous, status, coverage

    def _cancel_timeout(self) -> None:
        if self._timeout is not None:
            self.doc.remove_timeout_callback(self._timeout)
            self._timeout = None

    def close(self, *, session_destroyed: bool = False) -> None:
        """Retire timeouts and delivery when the pane is replaced or destroyed."""
        self._closed = True
        if session_destroyed:
            # Bokeh has already removed its scheduled callbacks and destroyed
            # the document's callback dispatcher before invoking this hook.
            self._timeout = None
        self.clear_selection()
        if self._selection is not None:
            self._selection.unwatch()
            self._selection = None
        if self._delivery is not None:
            handle, op = self._delivery
            if not session_destroyed:
                self.doc.remove_next_tick_callback(handle)
            op.finish(status="cancelled")
            self._delivery = None
        if self._active is not None:
            _, _, task = self._active
            task.cancel()
            self._active = None
        self._loaded.clear()
        self.doc = None

    def clear_selection(self) -> None:
        """Withdraw the request when no sites supply a time range."""
        self._wanted = None
        self._cancel_timeout()
        if self._active is not None:
            _, stop, _ = self._active
            stop.set()

    def _start(self, time_dim: str, depth_dim: str | None) -> None:
        self._timeout = None
        request = self._wanted
        if (
            not self._is_current()
            or request is None
            or self._active is not None
            or self._covered(request) is not None
        ):
            return
        stop = Event()
        task = asyncio.create_task(self._load(request, time_dim, depth_dim, stop))
        self._active = (request, stop, task)

    def _read(
        self, request: _Request, time_dim: str, depth_dim: str | None, stop: Event
    ) -> WindowResult:
        """Materialize each selected site in the worker thread."""
        view, group, variable = self.context
        start, end = request.bounds
        traces: Traces = {}
        status = ""
        coverage = ()
        year = self.pane == "left"
        with measure_operation(f"{self._operation_name}.read"):
            if year:
                parts_by_site, status, coverage = self.client.get_timeseries_preview(
                    view,
                    group,
                    variable=variable,
                    start=start,
                    end=end,
                    sites={site.entity: None if site.single_trace else site.depths for site in request.sites},
                    cancelled=stop.is_set,
                )
            for site in request.sites:
                if stop.is_set():
                    break
                if year:
                    parts = parts_by_site.get(site.entity, ())
                else:
                    parts = (
                        self.client.get_timeseries_window_data(
                            view,
                            group,
                            variable=variable,
                            entity_index=site.entity,
                            depth_indices=None if site.single_trace else site.depths,
                            start=start,
                            end=end,
                        ),
                    )
                if not parts:
                    continue
                times, values = _plot_samples(parts, time_dim, depth_dim)
                for column, depth in enumerate(site.depths):
                    traces[(site.entity, depth)] = (times, values[:, column])
        return traces, status, coverage

    async def _load(
        self, request: _Request, time_dim: str, depth_dim: str | None, stop: Event
    ) -> None:
        op = operation(self._operation_name, sites=len(request.sites))
        status = ""
        coverage = ()
        with op.activate():
            try:
                traces, status, coverage = await asyncio.to_thread(
                    self._read, request, time_dim, depth_dim, stop
                )
            except asyncio.CancelledError:
                op.finish(status="cancelled")
                return
            except Exception:
                logger.exception("Time-series window read failed")
                traces = None
        if not self._is_current():
            op.finish(status="cancelled")
            return

        def apply() -> None:
            self._delivery = None
            self._active = None
            if not self._is_current():
                op.finish(status="cancelled")
                return
            wanted = self._wanted
            if (
                wanted is not None
                and not stop.is_set()
                and request.covers(wanted)
                and ((traces is not None and not status) or request == wanted)
            ):
                self._error = "Window load failed" if traces is None else ""
                if traces is not None:
                    self._loaded[bool(status)] = (request, (traces, status, coverage))
                with measure_operation(f"{self._operation_name}.update"):
                    if traces is not None:
                        count(
                            "timeseries.loaded_samples",
                            sum(len(times) for times, _ in traces.values()),
                        )
                    self.changed.event(revision=self.changed.revision + 1)
                op.finish(status="error" if self._error else "ok")
            else:
                op.finish(status="cancelled")
                if self._timeout is None:
                    self._start(time_dim, depth_dim)

        self._delivery = (self.doc.add_next_tick_callback(op.wrap(apply)), op)


def make_timeseries_windows(doc, data) -> dict[str, TimeseriesWindow]:
    """Create the three independent pane controllers for one dashboard context."""
    return {
        pane: TimeseriesWindow(doc, data, pane=pane)
        for pane in ("left", "mid", "right")
    }
