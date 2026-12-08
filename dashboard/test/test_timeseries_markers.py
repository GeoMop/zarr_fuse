"""Test visible marker positions after asynchronous plot data arrives."""

import asyncio

import holoviews as hv
import pandas as pd
import pytest
from bokeh.models import GlyphRenderer, Scatter

from dashboard import timeseries_requests
from dashboard.multi_time_views import build_timeseries_views
from dashboard.test.test_right_timeseries import (
    _curves,
    _Document,
    _pan,
    _until,
    _windows,
)


@pytest.mark.parametrize("pane", ["full_range", "month", "day"])
def test_indicator_markers_are_inside_the_visible_window(
    pane, setup_right, monkeypatch
):
    """Each pane places indicator markers inside its Bokeh x-range."""
    monkeypatch.setattr(timeseries_requests, "YEAR_OVERVIEW_DELAY_MS", 60_000)
    _, data, state, _ = setup_right
    async def run():
        windows = _windows(data, _Document())
        left, mid, right, *_ = build_timeseries_views(data, {}, state, windows=windows)
        view = {"full_range": left, "month": mid, "day": right}[pane]
        try:
            plot = hv.renderer("bokeh").get_plot(view)
            await _until(lambda: len(_curves(view)[0]) > 0)
            start, end = (
                pd.Timestamp(value)
                for value in (plot.state.x_range.start, plot.state.x_range.end)
            )
            def check_markers(lo, hi):
                markers = [
                    renderer
                    for renderer in plot.state.renderers
                    if isinstance(renderer, GlyphRenderer) and isinstance(renderer.glyph, Scatter)
                ]
                assert markers
                for renderer in markers:
                    times = pd.to_datetime(renderer.data_source.data["time"])
                    assert (times >= lo).all() and (times <= hi).all()

            check_markers(start, end)
            if pane == "full_range":
                lo, hi = pd.Timestamp("2024-01-01T01:00"), pd.Timestamp("2024-01-01T12:00")
                revision = windows["full_range"].changed.revision
                preview_times = pd.DatetimeIndex(_curves(view)[0].dimension_values(0))
                _pan(view, lo, hi)
                zoomed_times = pd.DatetimeIndex(_curves(view)[0].dimension_values(0))
                assert len(zoomed_times) == 12
                assert zoomed_times.equals(preview_times[(preview_times >= lo) & (preview_times <= hi)])
                check_markers(lo, hi)
                _pan(view, start, end)
                assert windows["full_range"].changed.revision == revision
                assert preview_times.equals(pd.DatetimeIndex(_curves(view)[0].dimension_values(0)))
                check_markers(start, end)
            state.clear()
            assert not len(_curves(view)[0])
        finally:
            for controller in windows.values():
                controller.close()

    asyncio.run(run())
