"""Schedule and publish windowed reads for a time-series pane."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from threading import Event

import numpy as np
import pandas as pd
from holoviews import streams

from dashboard.data import PreviewParts
from dashboard.perf_summary import count, measure_operation
from dashboard.profiling import operation
from dashboard.timeseries_sampling import Bounds, Trace, extrema_indices, join_timeseries_runs, merge_coverage

logger = logging.getLogger(__name__)
TraceKey = tuple[int, int]
Traces = dict[TraceKey, Trace]
WindowResult = tuple[Traces, str, tuple[Bounds, ...]]
_WindowChanged = streams.Stream.define("TimeseriesWindowChanged", revision=0)
YEAR_OVERVIEW_BINS = 250
YEAR_OVERVIEW_DELAY_MS = 150


def _plot_samples(parts, time_dim, depth_dim) -> Trace:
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


@dataclass(frozen=True)
class _OverviewRun:
    """Reduced samples from adjacent storage blocks that have all been read."""

    positions: slice
    bounds: Bounds
    traces: Traces


def _add_overview_run(runs: dict[int, _OverviewRun], incoming: _OverviewRun, edges: np.ndarray) -> None:
    """Merge touching storage runs, keeping only the per-bin representative points."""
    before = next((run for run in runs.values() if run.positions.stop == incoming.positions.start), None)
    after = runs.get(incoming.positions.stop)
    adjacent = [run for run in (before, incoming, after) if run is not None]
    if len(adjacent) == 1:
        runs[incoming.positions.start] = incoming
        return

    traces: Traces = {}
    for key in incoming.traces:
        parts = [run.traces[key] for run in adjacent]
        times = parts[0][0].append([index for index, _ in parts[1:]])
        values = np.concatenate([trace for _, trace in parts])
        keep = extrema_indices(times, values, YEAR_OVERVIEW_BINS, edges=edges)
        traces[key] = times[keep], values[keep]
    for neighbor in (before, after):
        if neighbor is not None:
            del runs[neighbor.positions.start]
    first, last = adjacent[0], adjacent[-1]
    runs[first.positions.start] = _OverviewRun(
        slice(first.positions.start, last.positions.stop),
        (first.bounds[0], last.bounds[1]),
        traces,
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
        self._loaded: tuple[_Request, WindowResult] | None = None
        self._preview_parts: PreviewParts | None = None
        self._overview_runs: dict[int, _OverviewRun] = {}
        self._overview_failed: _Request | None = None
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
        if self._loaded is None:
            return None
        saved, result = self._loaded
        if saved == request or (self.pane != "left" and saved.covers(request)):
            return result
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
            self._overview_failed = None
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
                if self.doc is not None and self._can_complete(request, covered):
                    self._queue_overview(time_dim, depth_dim)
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
        if self.pane == "left" and self._loaded is not None:
            _, (previous, previous_status, coverage) = self._loaded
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
            if op is not None:
                op.finish(status="cancelled")
            self._delivery = None
        if self._active is not None:
            _, _, task = self._active
            task.cancel()
            self._active = None
        self._loaded = None
        self._preview_parts = None
        self._overview_runs = {}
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
        ):
            return
        covered = self._covered(request)
        stop = Event()
        if covered is None:
            task = asyncio.create_task(self._load(request, time_dim, depth_dim, stop))
        elif self._can_complete(request, covered) and self._preview_parts is not None:
            task = asyncio.create_task(
                self._load_overview(request, time_dim, depth_dim, self._preview_parts, stop)
            )
        else:
            return
        self._active = (request, stop, task)

    def _can_complete(self, request: _Request, result: WindowResult) -> bool:
        return (
            self.pane == "left" and result[1] == "Sampled preview"
            and self._preview_parts is not None and self._overview_failed != request
        )

    def _queue_overview(self, time_dim: str, depth_dim: str | None) -> None:
        self._timeout = self.doc.add_timeout_callback(
            lambda: self._start(time_dim, depth_dim), YEAR_OVERVIEW_DELAY_MS
        )

    def _read(
        self, request: _Request, time_dim: str, depth_dim: str | None, stop: Event
    ) -> tuple[WindowResult, PreviewParts | None]:
        """Materialize selected sites and keep raw preview blocks for the overview."""
        view, group, variable = self.context
        start, end = request.bounds
        traces: Traces = {}
        status = ""
        coverage = ()
        preview = None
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
                if coverage:
                    preview = parts_by_site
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
        return (traces, status, coverage), preview

    def _read_overview(
        self, request: _Request, time_dim: str, depth_dim: str | None,
        preview: PreviewParts, runs: dict[int, _OverviewRun], stop: Event,
    ) -> Iterator[WindowResult]:
        """Reduce each newly read block and yield a frame with current coverage."""
        view, group, variable = self.context
        start, end = request.bounds
        edges = np.linspace(start.value, end.value, YEAR_OVERVIEW_BINS + 1)[1:-1]
        for block in self.client.iter_timeseries_overview(
            view, group, variable=variable, start=start, end=end,
            sites={site.entity: None if site.single_trace else site.depths for site in request.sites},
            preview=preview, cancelled=stop.is_set,
            covered=tuple(run.positions for run in runs.values()),
        ):
            if stop.is_set():
                return
            if block.parts:
                traces: Traces = {}
                for site in request.sites:
                    times, values = _plot_samples((block.parts[site.entity],), time_dim, depth_dim)
                    if times.tz is not None:
                        times = times.tz_convert("UTC").tz_localize(None)
                    for column, depth in enumerate(site.depths):
                        samples = values[:, column]
                        keep = extrema_indices(times, samples, YEAR_OVERVIEW_BINS, edges=edges)
                        traces[site.entity, depth] = times[keep], samples[keep]
                _add_overview_run(runs, _OverviewRun(block.positions, (times[0], times[-1]), traces), edges)
            if block.from_preview:
                continue

            ordered = [runs[position] for position in sorted(runs)]
            if block.complete:
                if len(ordered) != 1:
                    raise ValueError("The completed year overview must cover one continuous run of time blocks")
                yield ordered[0].traces, "Full-range overview", ()
                return
            coverage = merge_coverage(tuple(run.bounds for run in ordered))
            result = {
                key: join_timeseries_runs([run.traces[key] for run in ordered], coverage)
                for key in ordered[0].traces
            }
            yield result, "Sampled preview", coverage

    async def _load_overview(
        self, request: _Request, time_dim: str, depth_dim: str | None, preview: PreviewParts, stop: Event,
    ) -> None:
        updates = self._read_overview(request, time_dim, depth_dim, preview, self._overview_runs, stop)
        completed = False
        with measure_operation(f"{self._operation_name}.overview"):
            try:
                while self._is_current() and not stop.is_set():
                    result = await asyncio.to_thread(next, updates, None)
                    if result is None or stop.is_set() or not self._is_current():
                        break
                    completed = result[1] == "Full-range overview"
                    await self._publish_overview(request, result, completed, stop)
                    if completed:
                        break
            except asyncio.CancelledError:
                return
            except Exception:
                logger.exception("Time-series overview read failed")
        if not self._is_current():
            return

        def finish() -> None:
            self._delivery = None
            self._active = None
            if not self._is_current():
                return
            if request == self._wanted and not stop.is_set():
                if not completed:
                    self._overview_failed = request
            elif self._timeout is None:
                self._start(time_dim, depth_dim)

        self._delivery = (self.doc.add_next_tick_callback(finish), None)

    async def _publish_overview(
        self, request: _Request, result: WindowResult, completed: bool, stop: Event,
    ) -> None:
        """Wait for one document update before starting the next read."""
        applied = asyncio.get_running_loop().create_future()

        def apply() -> None:
            self._delivery = None
            try:
                if not self._is_current() or stop.is_set() or request != self._wanted:
                    return
                self._loaded = request, result
                if completed:
                    self._preview_parts = None
                    self._overview_runs = {}
                self.changed.event(revision=self.changed.revision + 1)
            finally:
                if not applied.done():
                    applied.set_result(None)

        self._delivery = (self.doc.add_next_tick_callback(apply), None)
        await applied

    async def _load(
        self, request: _Request, time_dim: str, depth_dim: str | None, stop: Event
    ) -> None:
        op = operation(self._operation_name, sites=len(request.sites))
        status = ""
        coverage = ()
        preview = None
        with op.activate():
            try:
                (traces, status, coverage), preview = await asyncio.to_thread(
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
                    self._loaded = request, (traces, status, coverage)
                    self._preview_parts = preview
                    self._overview_runs = {}
                with measure_operation(f"{self._operation_name}.update"):
                    if traces is not None:
                        count(
                            "timeseries.loaded_samples",
                            sum(len(times) for times, _ in traces.values()),
                        )
                    self.changed.event(revision=self.changed.revision + 1)
                if preview is not None and self._wanted == request and self._timeout is None:
                    self._queue_overview(time_dim, depth_dim)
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
