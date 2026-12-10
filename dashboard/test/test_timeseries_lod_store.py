import numpy as np
import pandas as pd
import pytest
import zarr
from zarr.storage import LocalStore

from dashboard.scripts.benchmark_timeseries import CountingStore
from dashboard.timeseries_lod import iter_m4_levels
from dashboard.timeseries_lod_store import open_lod_store, read_lod_window, write_lod_store


@pytest.fixture
def lod_source():
    offsets = np.arange(64)
    offsets[2] = 1  # Two retained readings at the same time, on opposite sides of a chunk boundary.
    origin = pd.Timestamp("2024-01-01T00:02:00Z")
    timestamps = origin + pd.to_timedelta(offsets, unit="min")
    values = np.column_stack((
        np.tile([5, 1, 7, 3], 16), np.tile([1, 5, 3, 7], 16),
        np.tile([7, 3, 5, 1], 16), np.full(64, np.nan),
    ))
    values[13:22, 1] = np.nan
    params = {
        "source": "bukov_endpoint/bukov/rock_temp",
        "bucket_origin": origin,
        "nominal_interval": pd.Timedelta(minutes=1),
        "point_budget": 10,
        "chunk_samples": 2,
    }
    levels = list(iter_m4_levels(
        timestamps, values, params["nominal_interval"], origin, point_budget=params["point_budget"],
    ))
    return timestamps, values, levels, params


def write_fixture(path, lod_source, levels=None):
    timestamps, values, default_levels, params = lod_source
    write_lod_store(
        path, timestamps, values, ["BH-A", "BH-B"], [5.0, 10.0],
        default_levels if levels is None else levels, **params,
    )


def test_round_trip_keeps_coordinates_metadata_and_selected_rows(tmp_path, lod_source):
    path = tmp_path / "rock_temp.zarr"
    timestamps, values, levels, params = lod_source
    write_fixture(path, lod_source)

    store = open_lod_store(path)
    assert store.store.read_only
    assert store.attrs["source"] == params["source"]
    assert store.attrs["source_shape"] == [64, 2, 2]
    assert store.attrs["source_start_ns"] == timestamps[0].value
    assert store.attrs["source_end_ns"] == timestamps[-1].value
    assert store.attrs["bucket_origin_ns"] == params["bucket_origin"].value
    assert store.attrs["nominal_interval_ns"] == params["nominal_interval"].value
    assert store.attrs["point_budget"] == params["point_budget"]
    assert store.attrs["level_count"] == len(levels) == 2
    assert store["borehole"][:].tolist() == ["BH-A", "BH-B"]
    np.testing.assert_array_equal(store["depth"][:], [5.0, 10.0])

    start, end = timestamps[1], timestamps[48]
    for level_number, level in enumerate(levels, start=1):
        group = store[f"lod_{level_number}"]
        assert group["value"].chunks == (1, 1, 2)
        assert group.attrs["bucket_duration_ns"] == level.bucket_duration.value
        assert group.attrs["budget_met"] == level.budget_met
        for series, positions in enumerate(level.positions):
            expected = positions[(timestamps[positions] >= start) & (timestamps[positions] <= end)]
            borehole, depth = divmod(series, 2)
            times, readings = read_lod_window(store, level_number, borehole, depth, start, end)
            pd.testing.assert_index_equal(times, timestamps[expected])
            np.testing.assert_array_equal(readings, values[expected, series])
            assert readings.dtype == values.dtype


def test_small_window_reads_only_the_requested_chunks(tmp_path, lod_source):
    path = tmp_path / "rock_temp.zarr"
    timestamps, values, _, _ = lod_source
    write_fixture(path, lod_source)

    with CountingStore(LocalStore(path, read_only=True)) as counted:
        store = open_lod_store(counted)
        counted.reads.clear()
        # Pick an exact timestamp that falls in just one data chunk.
        times, readings = read_lod_window(store, 1, 0, 0, timestamps[15], timestamps[15])
        pd.testing.assert_index_equal(times, timestamps[[15]])
        np.testing.assert_array_equal(readings, values[[15], 0])
        for array in ("time", "value"):
            assert counted.chunk_reads(f"lod_1/{array}")[0] == 1
            data_keys = [key for key, _ in counted.reads if key.startswith(f"lod_1/{array}/c/")]
            assert data_keys == [f"lod_1/{array}/c/0/0/1"]


def test_inclusive_duplicate_timestamps_span_chunk_boundaries(tmp_path, lod_source):
    path = tmp_path / "rock_temp.zarr"
    timestamps, values, _, _ = lod_source
    write_fixture(path, lod_source)

    times, readings = read_lod_window(open_lod_store(path), 1, 0, 0, timestamps[1], timestamps[1])

    pd.testing.assert_index_equal(times, timestamps[[1, 2]])
    np.testing.assert_array_equal(readings, values[[1, 2], 0])


def test_empty_window_and_all_missing_series_stay_distinct(tmp_path, lod_source):
    path = tmp_path / "rock_temp.zarr"
    timestamps, _, _, _ = lod_source
    write_fixture(path, lod_source)
    store = open_lod_store(path)

    times, readings = read_lod_window(store, 1, 1, 1, timestamps[0], timestamps[-1])
    pd.testing.assert_index_equal(times, timestamps[[0]])
    np.testing.assert_array_equal(readings, [np.nan])

    times, readings = read_lod_window(store, 1, 1, 1, timestamps[1], timestamps[-1])
    assert times.empty and readings.size == 0


def test_interrupted_write_does_not_publish_store(tmp_path, lod_source):
    path = tmp_path / "rock_temp.zarr"
    _, _, levels, _ = lod_source

    def broken_levels():
        yield levels[0]
        assert not path.exists()
        raise RuntimeError("Stopped during generation")

    with pytest.raises(RuntimeError, match="Stopped during generation"):
        write_fixture(path, lod_source, broken_levels())
    assert list(tmp_path.iterdir()) == []


def test_open_rejects_an_incomplete_or_incompatible_store(tmp_path):
    path = tmp_path / "rock_temp.zarr"
    root = zarr.open_group(store=path, mode="w", zarr_format=3)

    with pytest.raises(ValueError, match="incomplete"):
        open_lod_store(path)

    root.attrs.update({"complete": True, "format_version": 999})
    with pytest.raises(ValueError, match="version"):
        open_lod_store(path)


def test_existing_store_is_not_overwritten(tmp_path, lod_source):
    path = tmp_path / "rock_temp.zarr"
    write_fixture(path, lod_source)

    with pytest.raises(FileExistsError):
        write_fixture(path, lod_source)

    assert open_lod_store(path).attrs["level_count"] == 2
