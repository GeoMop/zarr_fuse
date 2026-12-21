from types import SimpleNamespace

import numpy as np
import pandas as pd
import xarray as xr
from zarr.storage import LocalStore

from dashboard.config import SchemaConfig, SchemaFieldsConfig
from dashboard.scripts.benchmark_timeseries import CountingStore
from dashboard.scripts.build_timeseries_lods import build_timeseries_lods
from dashboard.timeseries_lod import iter_m4_levels
from dashboard.timeseries_lod_store import open_lod_store, read_lod_window


def test_preprocessing_reads_each_source_chunk_once_and_saves_coarsest(tmp_path):
    times = pd.date_range("2024-01-01", periods=64, freq="h")
    values = np.column_stack((np.tile([5., 1., 7., 3.], 16), np.tile([7., 3., 1., 5.], 16)))
    values[13:22, 1] = np.nan
    values = np.column_stack((values, values + 10))
    source = tmp_path / "original.zarr"
    xr.Dataset(
        {"rock_temp": (("borehole", "when", "depth"), values.reshape(64, 2, 2).transpose(1, 0, 2))},
        coords={"borehole": ["A", "B"], "when": times, "depth": [1., 2.]},
    ).to_zarr(source, group="bukov", encoding={"rock_temp": {"chunks": (2, 11, 2)}}, consolidated=False)
    target = tmp_path / "lod.zarr"
    schema = SchemaConfig(file="", fields=SchemaFieldsConfig("lat", "lon", "when", "borehole", "depth"))
    with CountingStore(LocalStore(source, read_only=True)) as counted:
        client = SimpleNamespace(
            _get_group=lambda *_: SimpleNamespace(store=counted, group_path="/bukov"),
            _view_config=lambda _: SimpleNamespace(schema=schema),
        )
        build_timeseries_lods(client, "local", "/bukov", target, point_budget=8)
        reads = [key for key, _ in counted.reads if key.startswith("bukov/rock_temp/c/")]
        assert len(reads) == len(set(reads)) == 6

    store = open_lod_store(target)
    assert store.attrs["source"] == "local/bukov/rock_temp"
    expected = list(iter_m4_levels(times, values, pd.Timedelta(hours=1), times[0], point_budget=8))
    assert store.attrs["level_count"] == 1
    for column, kept in enumerate(expected[-1].positions):
        borehole, depth = divmod(column, 2)
        loaded_times, loaded_values = read_lod_window(store, 1, borehole, depth, times[0], times[-1])
        np.testing.assert_array_equal(loaded_times.asi8, times.as_unit("ns").asi8[kept])
        np.testing.assert_array_equal(loaded_values, values[kept, column])
    assert not list(tmp_path.glob(".lod-source-*"))
