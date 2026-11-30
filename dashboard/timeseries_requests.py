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
from dashboard.timeseries_sampling import Bounds, Trace, merge_coverage, merge_timeseries_samples

logger = logging.getLogger(__name__)
TraceKey = tuple[int, int]
Traces = dict[TraceKey, Trace]
WindowResult = tuple[Traces, str, tuple[Bounds, ...]]
_WindowChanged = streams.Stream.define("TimeseriesWindowChanged", revision=0)
YEAR_HISTORY_MAX_WINDOWS = 8
YEAR_HISTORY_MAX_BYTES = 32 * 1024**2


def _plot_samples(parts, time_dim, depth_dim) -> tuple[pd.DatetimeIndex, np.ndarray, tuple[slice, ...]]:
    """Join runs with NaNs so line glyphs stop at skipped storage blocks."""
    times, values, runs = [], [], []
    start = 0
    for part in parts:
        if times:
            times.append(times[-1][-1:])
            values.append(np.full((1, values[-1].shape[1]), np.nan))
        times.append(pd.DatetimeIndex(part.indexes[time_dim]))
        stop = start + len(times[-1])
        runs.append(slice(start, stop))
        start = stop + 1
        if depth_dim in part.dims:
            values.append(part.transpose(time_dim, depth_dim).values)
        else:
            values.append(part.transpose(time_dim).values[:, None])
    if len(times) == 1:
        return times[0], values[0], tuple(runs)
    return times[0].append(times[1:]), np.concatenate(values), tuple(runs)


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
    """Reuse loaded data and coalesce requests while a read is in flight."""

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
        self._year_history: dict[_Request, tuple[WindowResult, int]] = {}
        self._preview_runs: tuple[slice, ...] = ()
        self._combined_preview: WindowResult | None = None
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
        for saved in reversed(self._year_history):
            if saved.covers(request):
                return self._year_history[saved][0]
        preview = self._loaded.get(True)
        if preview is not None and preview[0] == request:
            return self._year_preview(*preview)
        return None

    def _save_window(self, request: _Request, result: WindowResult, runs: tuple[slice, ...]) -> None:
        traces, status, _ = result
        self._loaded[bool(status)] = (request, result)
        if self.pane != "left":
            return
        self._combined_preview = None
        if status:
            self._preview_runs = runs
        elif traces:
            time_indexes = {id(times): times for times, _ in traces.values()}
            size = sum(times.nbytes for times in time_indexes.values()) + sum(
                values.nbytes for _, values in traces.values()
            )
            if size <= YEAR_HISTORY_MAX_BYTES:
                self._year_history[request] = result, size
                while (
                    len(self._year_history) > YEAR_HISTORY_MAX_WINDOWS
                    or sum(size for _, size in self._year_history.values()) > YEAR_HISTORY_MAX_BYTES
                ):
                    del self._year_history[next(iter(self._year_history))]

    def _year_preview(self, request: _Request, result: WindowResult) -> WindowResult:
        """Draw matching exact windows over a sampled preview without fetching again."""
        if self._combined_preview is not None:
            return self._combined_preview
        preview, status, coverage = result
        if not coverage or not self._year_history:
            return result
        start, end = request.bounds
        windows = []
        for saved, ((traces, _, _), _) in self._year_history.items():
            lo, hi = max(start, saved.bounds[0]), min(end, saved.bounds[1])
            if lo <= hi and preview.keys() <= traces.keys():
                windows.append(((lo, hi), traces))
        if not windows:
            return result
        combined = merge_coverage(coverage + tuple(bounds for bounds, _ in windows))
        keys = tuple(preview)
        times = preview[keys[0]][0]
        # The reader selects the same timestamps for every trace, so the merge can share one time axis.
        parts = [
            (times[run], np.column_stack([preview[key][1][run] for key in keys]))
            for run in self._preview_runs
        ]
        exact = []
        for bounds, saved in windows:
            index = saved[keys[0]][0]
            if index.tz is not None:
                index = index.tz_convert("UTC").tz_localize(None)
            lo, hi = bounds
            visible = slice(index.searchsorted(lo), index.searchsorted(hi, side="right"))
            values = np.column_stack([saved[key][1][visible] for key in keys])
            exact.append((bounds, (index[visible], values)))
        times, values = merge_timeseries_samples(parts, exact, combined)
        traces = {key: (times, values[:, column]) for column, key in enumerate(keys)}
        self._combined_preview = traces, status, combined
        return self._combined_preview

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
            preview = self._loaded.get(True)
            previous, previous_status, coverage = (
                self._year_preview(*preview) if preview is not None else self._loaded[False][1]
            )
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
        self._year_history.clear()
        self._preview_runs = ()
        self._combined_preview = None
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
    ) -> tuple[WindowResult, tuple[slice, ...]]:
        """Materialize selected sites and keep sampled run offsets for future merging."""
        view, group, variable = self.context
        start, end = request.bounds
        traces: Traces = {}
        status = ""
        coverage = ()
        runs = ()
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
                times, values, runs = _plot_samples(parts, time_dim, depth_dim)
                for column, depth in enumerate(site.depths):
                    traces[(site.entity, depth)] = (times, values[:, column])
        return (traces, status, coverage), runs

    async def _load(
        self, request: _Request, time_dim: str, depth_dim: str | None, stop: Event
    ) -> None:
        op = operation(self._operation_name, sites=len(request.sites))
        status = ""
        coverage = ()
        runs = ()
        with op.activate():
            try:
                (traces, status, coverage), runs = await asyncio.to_thread(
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
                    self._save_window(request, (traces, status, coverage), runs)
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
