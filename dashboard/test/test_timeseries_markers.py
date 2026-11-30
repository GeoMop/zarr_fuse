"""Test visible marker positions after asynchronous plot data arrives."""

import asyncio

import holoviews as hv
import pandas as pd
import pytest
from bokeh.models import GlyphRenderer, Scatter

from dashboard.multi_time_views import build_timeseries_views
from dashboard.test.test_right_timeseries import (
    _curves,
    _Document,
    _pan,
    _until,
    _windows,
)


@pytest.mark.parametrize("pane", ["left", "mid", "right"])
def test_indicator_markers_are_inside_the_visible_window(
    pane, setup_right
):
    """Each pane places indicator markers inside its Bokeh x-range."""
    _, data, state, _ = setup_right
    async def run():
        windows = _windows(data, _Document())
        left, mid, right, *_ = build_timeseries_views(data, {}, state, windows=windows)
        view = {"left": left, "mid": mid, "right": right}[pane]
        try:
            plot = hv.renderer("bokeh").get_plot(view)
            await _until(lambda: len(_curves(view)[0]) > 0)
            start, end = (
                pd.Timestamp(value)
                for value in (plot.state.x_range.start, plot.state.x_range.end)
            )
            markers = [
                renderer
                for renderer in plot.state.renderers
                if isinstance(renderer, GlyphRenderer)
                and isinstance(renderer.glyph, Scatter)
            ]
            assert markers
            for renderer in markers:
                times = pd.to_datetime(renderer.data_source.data["time"])
                assert (times >= start).all() and (times <= end).all()
            if pane == "left":
                _pan(view, "2024-01-03", "2024-01-04")
                await _until(lambda: windows["left"].changed.revision == 2)
                zoomed_times = pd.DatetimeIndex(_curves(view)[0].dimension_values(0))
                assert len(zoomed_times) == 25
                _pan(view, start, end)
                assert windows["left"].changed.revision == 2
                assert zoomed_times.isin(_curves(view)[0].dimension_values(0)).all()
                for renderer in markers:
                    times = pd.to_datetime(renderer.data_source.data["time"])
                    assert (times >= start).all() and (times <= end).all()
            state.clear()
            assert not len(_curves(view)[0])
        finally:
            for controller in windows.values():
                controller.close()

    asyncio.run(run())
