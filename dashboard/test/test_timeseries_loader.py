from types import SimpleNamespace

import numpy as np
import xarray as xr

from dashboard.config import SchemaFieldsConfig
from dashboard.test.test_timeseries_lod_store import lod_source as lod_source, write_fixture
from dashboard.timeseries_loader import TimeseriesLoader


def make_loader(tmp_path, lod_source, *, create_store=True, append_reading=False):
    timestamps, values, _, _ = lod_source
    path = tmp_path / "rock_temp.zarr"
    if create_store:
        write_fixture(path, lod_source)
    time_values = timestamps.tz_localize(None).to_numpy().copy()
    if append_reading:
        time_values = np.concatenate((time_values, time_values[-1:] + np.timedelta64(1, "m")))
        values = np.concatenate((values, values[-1:]))
    source = xr.Dataset(
        {"rock_temp": (("time", "borehole", "depth"), values.reshape(-1, 2, 2))},
        coords={"time": time_values, "borehole": ["BH-A", "BH-B"], "depth": [5., 10.]},
    )
    calls = []

    def raw_read(view, group, *, variable, entity_index, start, end, depth_indices):
        calls.append((entity_index, depth_indices))
        lo, hi = start.tz_localize(None), end.tz_localize(None)
        return source[variable].sel(time=slice(lo, hi)).isel(borehole=entity_index, depth=list(depth_indices))

    fields = SchemaFieldsConfig("lat", "lon", "time", "borehole", "depth")
    client = SimpleNamespace(
        get_timeseries_group=lambda *_: (source, fields, source.indexes["time"]),
        get_timeseries_window_data=raw_read,
    )
    return TimeseriesLoader(client, "bukov_endpoint", "/bukov", "rock_temp", path, point_budget=8), calls


def test_loader_uses_raw_at_threshold_and_groups_depths(tmp_path, lod_source):
    timestamps, values, _, _ = lod_source
    loader, calls = make_loader(tmp_path, lod_source)
    result = loader.read(timestamps[0], timestamps[7], ((0, 0), (0, 1)))
    assert calls == [(0, (0, 1))]
    assert result.status == ""
    np.testing.assert_array_equal(result.traces[0, 1][1], values[:8, 1])


def test_loader_chooses_finest_suitable_lod_and_keeps_neighbors(tmp_path, lod_source):
    timestamps, values, levels, _ = lod_source
    loader, calls = make_loader(tmp_path, lod_source)
    result = loader.read(timestamps[15], timestamps[32], ((0, 0), (1, 0)))
    assert calls == []
    assert result.level == 1
    kept = levels[0].positions[0]
    ticks = timestamps[kept]
    lo = ticks.searchsorted(timestamps[15], side="left")
    hi = ticks.searchsorted(timestamps[32], side="right")
    expected = kept[max(0, lo - 1):hi + 1]
    np.testing.assert_array_equal(result.traces[0, 0][1], values[expected, 0])


def test_loader_reports_missing_lods_without_wide_raw_read(tmp_path, lod_source):
    timestamps, _, _, _ = lod_source
    loader, calls = make_loader(tmp_path, lod_source, create_store=False)
    result = loader.read(timestamps[0], timestamps[-1], ((0, 0),))
    assert not result.traces
    assert "overview" in result.status.lower()
    assert calls == []
    assert loader.read(timestamps[0], timestamps[3], ((0, 0),)).traces


def test_loader_uses_saved_overview_after_append(tmp_path, lod_source):
    """Appending a live reading leaves the saved overview usable."""
    loader, calls = make_loader(tmp_path, lod_source, append_reading=True)
    _, _, live_times = loader.client.get_timeseries_group()
    result = loader.read(live_times[0], live_times[-1], ((0, 0),))
    assert result.level > 0 and len(result.traces[0, 0][0]) > 0
    assert calls == []
