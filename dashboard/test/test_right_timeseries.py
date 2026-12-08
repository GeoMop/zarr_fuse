"""Exercise the right pane's windowed reads without a live server or S3."""

import asyncio
from threading import Event, get_ident
from types import SimpleNamespace

import holoviews as hv
import numpy as np
import pandas as pd
import panel as pn
import pytest
import xarray as xr
from bokeh.document import Document
from bokeh.models import GlyphRenderer, Line, Scatter, VStrip
from holoviews import streams
from zarr.storage import LocalStore

from dashboard import timeseries_requests
from dashboard.multi_time_views import build_timeseries_views
from dashboard.timeseries_requests import TimeseriesWindow


class _Document:
    """Drive document callbacks on the test event loop."""

    def add_timeout_callback(self, callback, timeout):
        return asyncio.get_running_loop().call_later(timeout / 1000, callback)

    def remove_timeout_callback(self, handle):
        handle.cancel()

    def add_next_tick_callback(self, callback):
        return asyncio.get_running_loop().call_soon(callback)

    def remove_next_tick_callback(self, handle):
        handle.cancel()


def _windows(data, doc=None, *, right=None):
    return {
        pane: right
        if pane == "day" and right is not None
        else TimeseriesWindow(doc, data, pane=pane)
        for pane in ("full_range", "month", "day")
    }


async def _until(predicate):
    async with asyncio.timeout(8):
        while not predicate():
            await asyncio.sleep(0.01)


def _curves(view):
    return [element for element in view[()].values() if isinstance(element, hv.Curve)]


def _plot_stream(view, kind):
    return next(stream for stream in view.streams if isinstance(stream, kind))


def _pan(view, start, end):
    _plot_stream(view, streams.RangeX).event(
        x_range=(pd.Timestamp(start), pd.Timestamp(end))
    )
    return _curves(view)


def test_initial_day_uses_window_reader_and_preserves_raw_values(
    setup_right, monkeypatch
):
    """The right pane draws only day samples from the window reader."""
    ds, data, state, store = setup_right
    read = data.client.get_timeseries_window_data
    calls = []

    def track(*args, **kwargs):
        calls.append((get_ident(), kwargs))
        return read(*args, **kwargs)

    monkeypatch.setattr(data.client, "get_timeseries_window_data", track)

    async def run():
        controller = TimeseriesWindow(_Document(), data)
        _, _, right, *_ = build_timeseries_views(
            data, {}, state, windows=_windows(data, right=controller)
        )
        try:
            plot = hv.renderer("bokeh").get_plot(right)
            assert not len(_curves(right)[0])
            assert "Loading window" in plot.state.title.text
            await _until(lambda: len(_curves(right)[0]) > 0)
            thread, request = calls[0]
            assert thread != get_ident()
            start, end = request["start"], request["end"]
            assert end - start == pd.Timedelta(days=1)
            expected = ds.temp.sel(time=slice(start, end)).isel(entity=0, depth=0)
            curve = _curves(right)[0]
            np.testing.assert_array_equal(
                curve.dimension_values(0), expected.time.values
            )
            np.testing.assert_array_equal(curve.dimension_values(1), expected.values)
            assert np.isnan(expected.values).any()
            assert len(calls) == 1
            assert store.chunk_reads("temp")[0] == 4
            glyphs = [r for r in plot.state.renderers if isinstance(r, GlyphRenderer)]
            curves = [r for r in glyphs if isinstance(r.glyph, Line) and r.visible]
            markers = [r for r in glyphs if isinstance(r.glyph, Scatter) and r.visible]
            assert len(curves) == len(markers) == 2
            for marker in markers:
                stamps = pd.to_datetime(marker.data_source.data["time"])
                assert (stamps >= start).all() and (stamps <= end).all()
        finally:
            controller.close()

    asyncio.run(run())


def test_zoom_pan_reset_reuses_covered_window_and_tracks_shared_center(
    setup_right, monkeypatch
):
    """Zoom within coverage, debounce uncovered pans, and keep the shared center and reset."""
    ds, data, state, _ = setup_right
    reader = data.client.get_timeseries_window_data
    calls = []

    def record(*args, **kwargs):
        calls.append((kwargs["start"], kwargs["end"]))
        return reader(*args, **kwargs)

    monkeypatch.setattr(data.client, "get_timeseries_window_data", record)

    async def run():
        controller = TimeseriesWindow(_Document(), data)
        left, mid, right, *_ = build_timeseries_views(
            data, {}, state, windows=_windows(data, right=controller)
        )
        try:
            plot = hv.renderer("bokeh").get_plot(right)
            await _until(lambda: len(_curves(right)[0]) > 0)
            home_start, home_end = calls[0]
            reset_start, reset_end = (
                plot.state.x_range.reset_start,
                plot.state.x_range.reset_end,
            )
            zoom_start = home_start + pd.Timedelta("3h")
            zoom_end = home_end - pd.Timedelta("3h")
            curve = _pan(right, zoom_start, zoom_end)[0]
            assert len(curve) == len(ds.sel(time=slice(zoom_start, zoom_end)).time)
            assert len(calls) == 1
            assert controller._timeout is None

            for day in (2, 3, 4):
                _pan(right, f"2024-01-0{day}T00:00", f"2024-01-0{day}T12:00")
            await _until(lambda: len(_curves(right)[0]) > 0)
            assert calls[1:] == [
                (pd.Timestamp("2024-01-04"), pd.Timestamp("2024-01-04T12:00"))
            ]
            assert plot.state.x_range.reset_start == reset_start
            assert plot.state.x_range.reset_end == reset_end

            # Zoom out past both edges of the 12-hour window just loaded.
            expanded = (
                pd.Timestamp("2024-01-03T22:00"),
                pd.Timestamp("2024-01-04T14:00"),
            )
            _pan(right, *expanded)
            await _until(lambda: len(_curves(right)[0]) > 0)
            assert calls[-1] == expanded

            _pan(right, home_start, home_end)
            await _until(lambda: len(_curves(right)[0]) > 0)
            assert calls[-1] == calls[0]
            center = pd.Timestamp("2024-01-03T09:00")
            _plot_stream(left, streams.Tap).event(x=center)
            await _until(lambda: len(_curves(right)[0]) > 0)
            assert calls[-1] == (
                center - pd.Timedelta("12h"),
                center + pd.Timedelta("12h"),
            )
            for view in (left, mid, right):
                assert [
                    line.data
                    for line in view[()].values()
                    if isinstance(line, hv.VLine)
                ] == [center]
        finally:
            controller.close()

    asyncio.run(run())


@pytest.mark.parametrize(
    "supersede", ["pan", "variable", "dataset", "reload", "selection"]
)
@pytest.mark.parametrize("pane", ["full_range", "day"])
def test_in_flight_result_cannot_publish_after_supersession(
    setup_right, monkeypatch, supersede, pane
):
    """An obsolete read can finish on its thread without updating the pane."""
    _, data, state, _ = setup_right
    reader_name = "get_timeseries_preview" if pane == "full_range" else "get_timeseries_window_data"
    reader = getattr(data.client, reader_name)
    entered, release, finished = Event(), Event(), Event()
    calls = []

    def block(*args, **kwargs):
        calls.append(kwargs)
        if not entered.is_set():
            entered.set()
            try:
                assert release.wait(8)
                return reader(*args, **kwargs)
            finally:
                finished.set()
        return reader(*args, **kwargs)

    monkeypatch.setattr(data.client, reader_name, block)

    async def run():
        windows = _windows(data, _Document())
        controller = windows[pane]
        left, _, right, *_ = build_timeseries_views(data, {}, state, windows=windows)
        view = left if pane == "full_range" else right
        try:
            _curves(view)
            await _until(entered.is_set)
            if supersede == "pan":
                _pan(view, "2024-01-03", "2024-01-03T12:00")
                await _until(lambda: controller._timeout is None)
                assert len(calls) == 1
            elif supersede == "selection":
                state.clear()
                _curves(view)
            else:
                controller.close()
                if supersede == "variable":
                    data.display_variable = "other"
                elif supersede == "dataset":
                    data.view_name = "other"
                else:
                    data.client.clear_cache()
            release.set()
            await _until(finished.is_set)
            if supersede == "pan":
                await _until(lambda: controller.changed.revision == 1)
                if pane == "full_range":
                    assert len(calls) == 1
                    assert calls[0]["start"] == pd.Timestamp("2024-01-01")
                else:
                    assert len(calls) == 2
                    assert _curves(view)[0].dimension_values(0)[0] == np.datetime64("2024-01-03")
            else:
                if supersede == "selection":
                    await _until(lambda: controller._active is None)
                assert controller.changed.revision == 0
                assert not len(_curves(view)[0])
        finally:
            release.set()
            for window in windows.values():
                window.close()

    asyncio.run(run())


@pytest.mark.parametrize("covered", [True, False])
def test_slow_read_is_reused_or_skips_obsolete_sites(setup_right, monkeypatch, covered):
    """Zoom into an active read or supersede it without waiting for obsolete sites."""
    ds, data, state, _ = setup_right
    times = ds.indexes["time"]
    state.add_site(1, "B", [0.0, 3.0], times)
    entered, release = Event(), Event()
    call_order = []
    reader = data.client.get_timeseries_window_data

    def record(*args, **kwargs):
        bounds = (kwargs["start"], kwargs["end"])
        call_order.append((bounds, kwargs["entity_index"]))
        if not entered.is_set():
            entered.set()
            assert release.wait(8)
        return reader(*args, **kwargs)

    monkeypatch.setattr(data.client, "get_timeseries_window_data", record)

    async def run():
        controller = TimeseriesWindow(_Document(), data)
        _, _, right, *_ = build_timeseries_views(
            data, {}, state, windows=_windows(data, right=controller)
        )
        try:
            _curves(right)
            await _until(entered.is_set)
            home, _ = call_order[0]
            if covered:
                first, last = home
                target = (first + pd.Timedelta(hours=1), last - pd.Timedelta(hours=1))
            else:
                target = (pd.Timestamp("2024-01-03"), pd.Timestamp("2024-01-03T06:00"))
            _pan(right, *target)
            await _until(lambda: controller._timeout is None)
            assert call_order == [(home, 0)]
            release.set()
            await _until(lambda: controller.changed.revision == 1)
            expected = (
                [(home, 0), (home, 1)]
                if covered
                else [(home, 0), (target, 0), (target, 1)]
            )
            assert call_order == expected
            samples = ds.sel(time=slice(*target)).indexes["time"]
            np.testing.assert_array_equal(
                _curves(right)[0].dimension_values(0), samples
            )
        finally:
            release.set()
            controller.close()

    asyncio.run(run())


def test_replacing_right_pane_detaches_selection_and_plot_callbacks(setup_right):
    """Dispose the right-only watcher and let Panel detach its plot subscribers."""
    _, data, state, _ = setup_right
    controller = TimeseriesWindow(None, data)
    _, _, right, *_ = build_timeseries_views(
        data, {}, state, windows=_windows(data, right=controller)
    )
    selection = _plot_stream(right, streams.Params)
    layout = pn.Column(pn.pane.HoloViews(right))
    layout.get_root(Document())
    assert selection._watchers
    assert controller.changed.subscribers
    controller.close()
    layout.objects = []
    assert not selection._watchers
    assert not controller.changed.subscribers
    assert not _plot_stream(right, streams.RangeX).subscribers


def test_close_removes_queued_document_delivery(setup_right):
    """Closing after worker completion removes the pending update from the document."""
    _, data, state, _ = setup_right

    class DeferredDocument(_Document):
        next_ticks = None

        def add_next_tick_callback(self, callback):
            self.next_ticks = callback
            return callback

        def remove_next_tick_callback(self, handle):
            assert self.next_ticks is handle
            self.next_ticks = None

    async def run():
        document = DeferredDocument()
        controller = TimeseriesWindow(document, data)
        _, _, right, *_ = build_timeseries_views(
            data, {}, state, windows=_windows(data, right=controller)
        )
        try:
            _curves(right)
            await _until(lambda: document.next_ticks is not None)
        finally:
            controller.close()
        assert document.next_ticks is None
        assert controller.changed.revision == 0

    asyncio.run(run())


def test_teardown_releases_watcher_after_bokeh_destroys_document(setup_right):
    """Session cleanup can run after the document callback dispatcher is destroyed."""
    _, data, state, _ = setup_right
    document = Document()
    controller = TimeseriesWindow(document, data)
    _, _, right, *_ = build_timeseries_views(
        data, {}, state, windows=_windows(data, right=controller)
    )
    _curves(right)
    assert controller._timeout is not None
    document.callbacks.destroy()
    controller.close(session_destroyed=True)
    assert controller._timeout is None
    assert not _plot_stream(right, streams.Params)._watchers


def test_selection_empty_window_and_error_stay_local(setup_right, monkeypatch):
    """Keep valid depths and sites, and render gaps and read errors without history values."""
    ds, data, state, _ = setup_right
    reader = data.client.get_timeseries_window_data
    calls = []

    def record(*args, **kwargs):
        calls.append(kwargs)
        if kwargs["start"] == pd.Timestamp("2024-01-03"):
            raise OSError("fixture read failure")
        return reader(*args, **kwargs)

    monkeypatch.setattr(data.client, "get_timeseries_window_data", record)

    async def run():
        controller = TimeseriesWindow(_Document(), data)
        left, _, right, *_ = build_timeseries_views(
            data, {}, state, windows=_windows(data, right=controller)
        )
        try:
            plot = hv.renderer("bokeh").get_plot(right)
            await _until(lambda: len(_curves(right)) == 2)
            state.set_checked("A", 0.0, False)
            assert [curve.label for curve in _curves(right)] == ["A @ 3.00"]
            assert len(calls) == 1
            times = ds.indexes["time"]
            state.add_site(1, "B", [0.0, 3.0], times)
            await _until(lambda: len(_curves(right)) == 3)
            assert [
                (call["entity_index"], call["depth_indices"]) for call in calls[-2:]
            ] == [
                (0, (1,)),
                (1, (0, 1)),
            ]
            state.remove_site(0)
            assert [curve.label for curve in _curves(right)] == ["B @ 0.00", "B @ 3.00"]
            _pan(right, "2024-01-02T00:10", "2024-01-02T00:20")
            await _until(lambda: "Loading window" not in plot.state.title.text)
            assert not len(_curves(right)[0])
            assert "failed" not in plot.state.title.text
            _pan(right, "2024-01-03", "2024-01-03T05:00")
            await _until(lambda: "Window load failed" in plot.state.title.text)
            assert "Window load failed" not in hv.Store.lookup_options(
                "bokeh", left[()], "plot"
            ).kwargs.get("title", "")
        finally:
            controller.close()

    asyncio.run(run())


def test_middle_scales_dense_windows_without_losing_peaks_or_gaps(
    setup_right, monkeypatch
):
    """Dense adaptive curves keep exact peak timestamps and explicit NaN breaks."""
    _, data, state, _ = setup_right
    samples = None
    calls = []

    def read(*args, depth_indices, start, end, **kwargs):
        nonlocal samples
        calls.append((start, end))
        times = pd.date_range(start, end, periods=6000)
        times = times.insert(124, times[123]).delete(700)
        samples = np.zeros(6000)
        samples[123], samples[124] = 90, -30
        samples[250:253] = np.nan
        return xr.DataArray(
            np.repeat(samples[:, None], len(depth_indices), axis=1),
            dims=("time", "depth"),
            coords={"time": times},
        )

    monkeypatch.setattr(data.client, "get_timeseries_window_data", read)

    async def run():
        windows = _windows(data, _Document())
        _, mid, _, *_ = build_timeseries_views(data, {}, state, windows=windows)
        try:
            assert not len(_curves(mid)[0])
            await _until(lambda: len(_curves(mid)[0]) > 0)
            assert calls[0][1] - calls[0][0] == pd.Timedelta(days=30)
            curve = _curves(mid)[0]
            values = curve.dimension_values(1)
            assert len(values) < len(samples)
            assert values[np.isfinite(values)].max() == 90
            assert values[np.isfinite(values)].min() == -30
            assert np.isnan(values).any()
            timestamps = curve.dimension_values(0)
            assert (
                timestamps[np.flatnonzero(values == 90)[0]]
                == timestamps[np.flatnonzero(values == -30)[0]]
            )
        finally:
            for controller in windows.values():
                controller.close()

    asyncio.run(run())


@pytest.mark.parametrize("coverage_unit", ["ns", "us"])
def test_left_coverage_strip_handles_long_intervals(setup_right, monkeypatch, coverage_unit):
    _, data, state, _ = setup_right
    start = pd.Timestamp("2022-11-26").as_unit("ns")
    end = pd.Timestamp("2026-11-05").as_unit("ns")
    lo = pd.Timestamp("2024-01-01").as_unit(coverage_unit)
    hi = pd.Timestamp("2024-10-24").as_unit(coverage_unit)
    state.update_site_data(0, pd.DatetimeIndex([start, end]))
    windows = _windows(data)
    traces = {(0, 0): (pd.DatetimeIndex([lo, hi]), np.array([12.0, 13.0]))}
    monkeypatch.setattr(windows["full_range"], "request", lambda *_: (traces, "Sampled preview", ((lo, hi),)))
    left, _, _, *_ = build_timeseries_views(data, {}, state, windows=windows)
    try:
        plot = hv.renderer("bokeh").get_plot(left)
        strip = next(axis for axis in plot.state.below if axis.name == "year_coverage")
        ticks = pd.to_datetime(strip.ticker.ticks, unit="ms")
        assert len(ticks) == round(((hi - lo) / (end - start)) * 512) + 1
        assert ticks[0] == lo and ticks[-1] == hi
    finally:
        for controller in windows.values():
            controller.close()


def test_left_completes_preview_in_background_and_caches_reset(setup_right, monkeypatch):
    ds, data, state, store = setup_right
    ready, release = Event(), Event()
    before_second_block, finish = Event(), Event()
    complete = data.client.iter_timeseries_overview

    def blocked(*args, **kwargs):
        ready.set()
        assert release.wait(5)
        for batch in complete(*args, **kwargs):
            yield batch
            if not before_second_block.is_set() and store.chunk_reads("temp")[0] > 24:
                before_second_block.set()
                assert finish.wait(5)

    monkeypatch.setattr(data.client, "iter_timeseries_overview", blocked)

    async def run():
        windows = _windows(data, _Document())
        left, _, _, *_ = build_timeseries_views(data, {}, state, windows=windows)
        try:
            plot = hv.renderer("bokeh").get_plot(left)
            await _until(ready.is_set)
            assert "Sampled preview" in plot.state.title.text
            assert store.chunk_reads("temp")[0] == 24
            release.set()
            await _until(before_second_block.is_set)
            assert "Sampled preview" in plot.state.title.text
            assert ds.time.values[20] in _curves(left)[0].dimension_values(0)
            strip = next(axis for axis in plot.state.below if axis.name == "year_coverage")
            assert strip.visible
            ticks = pd.to_datetime(strip.ticker.ticks, unit="ms")
            assert ((ticks >= ds.time.values[16]) & (ticks <= ds.time.values[31])).any()
            assert store.chunk_reads("temp")[0] == 26
            finish.set()
            await _until(lambda: plot.state.title.text == "temp over Time (1 site)")
            assert store.chunk_reads("temp")[0] == 132  # One read per selected measurement chunk.
            assert len({key for key, _ in store.reads if key.startswith("temp/c/")}) == 132
            curve = _curves(left)[0]
            assert curve.dimension_values(0)[0] == ds.time.values[0]
            assert curve.dimension_values(0)[-1] == ds.time.values[-1]
            assert ds.time.values[20] in curve.dimension_values(0)
            assert np.isnan(curve.dimension_values(1)).sum() == 1
            strip = next(axis for axis in plot.state.below if axis.name == "year_coverage")
            assert not strip.visible

            reads = store.chunk_reads("temp")
            revision = windows["full_range"].changed.revision
            _pan(left, *ds.time.values[[16, 30]])
            await asyncio.sleep(0.12)
            assert plot.state.title.text == "temp over Time (1 site)"
            assert not strip.visible
            assert windows["full_range"].changed.revision == revision
            assert store.chunk_reads("temp") == reads
            _pan(left, *ds.time.values[[0, -1]])
            assert plot.state.title.text == "temp over Time (1 site)"
            assert store.chunk_reads("temp") == reads
        finally:
            release.set()
            finish.set()
            for controller in windows.values():
                controller.close()

    asyncio.run(run())


def test_left_zoom_uses_only_the_running_background_scan(setup_right, monkeypatch):
    ds, data, state, store = setup_right
    ready, release = Event(), Event()
    complete = data.client.iter_timeseries_overview
    plan_chunks = data.client._plan_timeseries_chunks
    plans = []

    def track_plan(*args, **kwargs):
        plan = plan_chunks(*args, **kwargs)
        plans.append(plan)
        return plan

    def blocked(preview, *, cancelled, **kwargs):
        assert preview[0] is plans[0]
        ready.set()
        assert release.wait(5)
        assert not cancelled()
        yield from complete(preview, cancelled=cancelled, **kwargs)

    monkeypatch.setattr(data.client, "_plan_timeseries_chunks", track_plan)
    monkeypatch.setattr(data.client, "iter_timeseries_overview", blocked)

    async def run():
        windows = _windows(data, _Document())
        left, _, _, *_ = build_timeseries_views(data, {}, state, windows=windows)
        try:
            plot = hv.renderer("bokeh").get_plot(left)
            await _until(ready.is_set)
            _pan(left, *ds.time.values[[16, 30]])
            await asyncio.sleep(0.12)
            assert "Sampled preview" in plot.state.title.text
            assert store.chunk_reads("temp")[0] == 24
            assert len(_curves(left)[0]) == 0

            release.set()
            await _until(lambda: plot.state.title.text == "temp over Time (1 site)")
            assert ds.time.values[20] in _curves(left)[0].dimension_values(0)
            assert len(plans) == 1
            assert store.chunk_reads("temp")[0] == 132
        finally:
            release.set()
            for controller in windows.values():
                controller.close()

    asyncio.run(run())


@pytest.mark.parametrize("interrupt", ["reload", "read error"])
def test_left_background_overview_respects_cancellation_and_read_errors(setup_right, monkeypatch, interrupt):
    ds, data, state, store = setup_right
    ready, release = Event(), Event()
    complete = data.client.iter_timeseries_overview
    interrupted = []

    def blocked(*args, cancelled, **kwargs):
        ready.set()
        assert release.wait(5)
        if interrupt == "read error":
            raise OSError("measurement chunk unavailable")
        interrupted.append(cancelled())
        yield from complete(*args, cancelled=cancelled, **kwargs)

    monkeypatch.setattr(data.client, "iter_timeseries_overview", blocked)

    async def run():
        windows = _windows(data, _Document())
        left, _, _, *_ = build_timeseries_views(data, {}, state, windows=windows)
        try:
            plot = hv.renderer("bokeh").get_plot(left)
            await _until(ready.is_set)
            assert "Sampled preview" in plot.state.title.text
            controller = windows["full_range"]
            if interrupt == "reload":
                controller.close()
                data.client.clear_cache()
            release.set()
            if interrupt == "reload":
                await _until(lambda: interrupted == [True])
                assert controller.changed.revision == 1
                assert store.chunk_reads("temp")[0] == 24
            else:
                await _until(lambda: controller._active is None)
                assert controller.changed.revision == 1
                assert plot.state.below[0].visible
                assert store.chunk_reads("temp")[0] == 24
            assert "Sampled preview" in plot.state.title.text
        finally:
            release.set()
            for controller in windows.values():
                controller.close()

    asyncio.run(run())


def test_left_zoom_and_pan_do_not_fetch_skipped_blocks(setup_right, monkeypatch):
    """The coverage strip and curve reflect only the blocks already loaded."""
    monkeypatch.setattr(timeseries_requests, "YEAR_OVERVIEW_DELAY_MS", 60_000)
    ds, data, state, store = setup_right

    async def run():
        windows = _windows(data, _Document())
        left, _, _, *_ = build_timeseries_views(data, {}, state, windows=windows)
        try:
            plot = hv.renderer("bokeh").get_plot(left)
            await _until(lambda: "Sampled preview" in plot.state.title.text)
            preview = _curves(left)[0]
            assert np.isnan(preview.dimension_values(1)[16])
            assert store.chunk_reads("temp")[0] == 24
            start, end = ds.time.values[[16, 30]]
            assert not np.isin(start, preview.dimension_values(0))
            strip = next(axis for axis in plot.state.below if axis.name == "year_coverage")
            assert plot.state.below[0] is strip
            assert strip.axis_label == "Loaded periods"
            assert strip.visible
            ticks = pd.to_datetime(strip.ticker.ticks, unit="ms")
            assert not ((ticks >= start) & (ticks <= end)).any()
            assert ticks.min() == ds.time.values[0]
            assert not any(
                isinstance(renderer, GlyphRenderer) and isinstance(renderer.glyph, VStrip)
                for renderer in plot.state.renderers
            )
            _pan(left, start, end)
            await asyncio.sleep(0.12)
            assert len(_curves(left)[0]) == 0
            assert "Sampled preview" in plot.state.title.text
            assert not strip.visible
            assert store.chunk_reads("temp")[0] == 24

            _pan(left, *ds.time.values[[0, 10]])
            assert strip.visible
            assert len(_curves(left)[0]) == 11
            _pan(left, *ds.time.values[[0, -1]])
            assert strip.visible
            assert store.chunk_reads("temp")[0] == 24
            state.clear()
            assert not strip.visible
        finally:
            for controller in windows.values():
                controller.close()

    asyncio.run(run())


def test_left_refresh_extends_preview_after_appending_data(setup_right, tmp_path, monkeypatch):
    ds, data, state, _ = setup_right
    last = ds.indexes["time"][-1] + pd.Timedelta(hours=1)
    expanded = tmp_path / "expanded.zarr"
    ds.to_zarr(expanded, consolidated=False, encoding={"temp": {"chunks": (1, 16, 1)}})
    store = LocalStore(expanded, read_only=True)
    monkeypatch.setattr(
        data.client, "_get_group", lambda *_: SimpleNamespace(
            store=store, group_path="", dataset=xr.open_zarr(store, consolidated=False),
        )
    )
    async def run():
        windows = _windows(data, _Document())
        left, _, _, *_ = build_timeseries_views(data, {}, state, windows=windows)
        try:
            await _until(lambda: len(_curves(left)[0]) > 0)
            assert pd.Timestamp(_curves(left)[0].dimension_values(0)[-1]) == last
        finally:
            for controller in windows.values():
                controller.close()

    with store:
        site = data.client.get_timeseries_site_metadata("view", "/", variable="temp", entity_index=0)
        ds.isel(time=[-1]).assign_coords(time=[last]).to_zarr(
            expanded, append_dim="time", consolidated=False
        )
        data.client.clear_cache()
        updated = data.client.get_timeseries_site_metadata("view", "/", variable="temp", entity_index=0)
        assert updated["times"][-1] > site["times"][-1]
        state.update_sites_data([(0, updated)])
        asyncio.run(run())
