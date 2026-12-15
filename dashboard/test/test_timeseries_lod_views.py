import asyncio
from threading import Event
from types import SimpleNamespace

import holoviews as hv
import pandas as pd
from holoviews import streams

from dashboard.data import LocalClient
from dashboard.multi_time_views import build_timeseries_views, fetch_registered_site_payload
from dashboard.plot_selection import SelectionState
from dashboard.test.test_timeseries_loader import make_loader
from dashboard.test.test_timeseries_lod_store import lod_source as lod_source
from dashboard.timeseries_loader import TimeseriesWindow
from dashboard.timeseries_lod_views import PaneWindow


def build_lod_views(tmp_path, lod_source, monkeypatch, *, with_overview=True):
    loader, raw_calls = make_loader(tmp_path, lod_source)
    if with_overview:
        monkeypatch.setenv("ZF_TIMESERIES_LOD_PATH", str(loader.path))
    else:
        monkeypatch.delenv("ZF_TIMESERIES_LOD_PATH", raising=False)
    client = loader.client
    client.get_timeseries_site_metadata = LocalClient.get_timeseries_site_metadata.__get__(client)
    client.get_view = lambda _: {
        "defaults": {"default_site": "BH-A"}, "schema_display": {},
        "schema": {"fields": {"time": "time", "entity": "borehole", "vertical": "depth"}},
        "visualization": {"timeseries": {"middle_window_days": 1 / 48, "right_window_hours": 1}},
    }
    data = SimpleNamespace(client=client, view_name="bukov_endpoint", group_path="/bukov", display_variable="rock_temp")
    state = SelectionState()
    site = fetch_registered_site_payload(client, data.view_name, data.group_path, data.display_variable, 0)
    assert len(site["times"]) == 2 and all(len(trace) == 0 for trace in site["series"])
    state.add_site(0, "BH-A", site["depths"], site["series"], site["times"])
    controllers = []
    views = build_timeseries_views(data, {}, state, pane_windows=controllers, variable_metadata={})
    return views, controllers, raw_calls


def test_without_overview_full_and_month_report_missing_while_day_reads(tmp_path, lod_source, monkeypatch):
    """The plots still use windowed reads when an overview path is absent."""
    views, controllers, raw_calls = build_lod_views(tmp_path, lod_source, monkeypatch, with_overview=False)
    try:
        plots = []
        for view, controller in zip(views[:3], controllers, strict=True):
            controller.loader.point_budget = 8
            plots.append(hv.renderer("bokeh").get_plot(view))
        for plot, controller in zip(plots[:2], controllers[:2], strict=True):
            result = controller.loaded[1]
            assert "Overview unavailable" in result.status and not result.traces
            assert plot.state.title.text == result.status
        assert controllers[2].loaded[1].traces
        assert len(raw_calls) == 1

        times = lod_source[0].tz_localize(None)
        month_range = next(stream for stream in views[1].streams if isinstance(stream, streams.RangeX))
        month_range.event(x_range=(times[51], times[55]))
        month = controllers[1].loaded[1]
        assert month.level == 0 and month.traces and not month.status
        assert len(raw_calls) == 2
    finally:
        for controller in controllers:
            controller.close()


def test_full_range_uses_lod_then_raw_on_zoom(tmp_path, lod_source, monkeypatch):
    views, controllers, raw_calls = build_lod_views(tmp_path, lod_source, monkeypatch)
    full_range = views[0]
    controllers[0].loader.point_budget = 8
    try:
        plot = hv.renderer("bokeh").get_plot(full_range)
        assert controllers[0].loaded[1].level > 0
        assert raw_calls == []

        times = lod_source[0].tz_localize(None)
        range_stream = next(stream for stream in full_range.streams if isinstance(stream, streams.RangeX))
        range_stream.event(x_range=(times[15], times[18]))
        assert controllers[0].loaded[0][0] == (times[15], times[18])
        assert controllers[0].loaded[1].level == 0
        assert pd.Timestamp(plot.state.x_range.start) == times[15]
        assert pd.Timestamp(plot.state.x_range.end) == times[18]
        assert raw_calls
        range_stream.event(x_range=(times[0], times[-1]))
        assert controllers[0].loaded[1].level > 0
    finally:
        for controller in controllers:
            controller.close()


def test_month_uses_the_same_store_and_day_keeps_exact_values(tmp_path, lod_source, monkeypatch):
    views, controllers, raw_calls = build_lod_views(tmp_path, lod_source, monkeypatch)
    try:
        for controller in controllers:
            controller.loader.point_budget = 8
        for view in views[:3]:
            hv.renderer("bokeh").get_plot(view)
        assert controllers[0].loader.path == controllers[1].loader.path
        assert controllers[1].loaded[1].level > 0
        assert controllers[2].loaded[1].level == 0
        assert len(raw_calls) == 1
        assert controllers[1].loaded[0][0][1] - controllers[1].loaded[0][0][0] == pd.Timedelta(minutes=30)

        times = lod_source[0].tz_localize(None)
        tap = next(stream for stream in views[0].streams if isinstance(stream, streams.Tap))
        old_day_window = controllers[2].loaded[0][0]
        tap.event(x=times[24])
        assert controllers[2].loaded[0][0] != old_day_window
        assert controllers[2].loaded[0][0][0] <= times[24] <= controllers[2].loaded[0][0][1]
    finally:
        for controller in controllers:
            controller.close()


def test_obsolete_window_is_not_published_while_a_read_is_in_flight():
    class Doc:
        def add_timeout_callback(self, callback, delay):
            return asyncio.get_running_loop().call_later(0, callback)

        def add_next_tick_callback(self, callback):
            return asyncio.get_running_loop().call_soon(callback)

        remove_timeout_callback = remove_next_tick_callback = lambda self, handle: handle.cancel()

    async def run():
        active, release = Event(), Event()
        start = pd.Timestamp("2024-01-01")
        old = (start, start + pd.Timedelta(days=1))
        new = (start, start + pd.Timedelta(hours=1))

        def read(lo, hi, series, **kwargs):
            if (lo, hi) == old:
                active.set()
                assert release.wait(5)
            return TimeseriesWindow({}, status=str(hi))

        controller = PaneWindow(Doc(), SimpleNamespace(read=read), raw_only=False, is_current=lambda: True)
        try:
            controller.request(old, ((0, 0),))
            assert await asyncio.to_thread(active.wait, 5)
            controller.request(new, ((0, 0),))
            release.set()
            async with asyncio.timeout(5):
                while controller.loaded is None:
                    await asyncio.sleep(.01)
            assert controller.loaded[0][0] == new
            assert controller.changed.revision == 1
        finally:
            release.set()
            controller.close()

    asyncio.run(run())
