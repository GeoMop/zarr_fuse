from typing import *
import shutil
import time
import os
import copy
from dotenv import load_dotenv


import numpy as np
import numpy.testing as npt
from pathlib import Path
import polars as pl
import xarray as xr
import pytest
import zarr
import time
import fsspec

from zarr.storage import FsspecStore

import zarr_fuse as zf
from zarr_fuse.tools import report
import logging
logging.basicConfig(level=logging.INFO)

# Load environment variables from .env file


script_dir = Path(__file__).parent
inputs_dir = script_dir / "inputs"
workdir = script_dir / "workdir"


# async def get_items(store):
#     return [x async for x in store.list()]
#
# def _store_ls(schema, **kwargs):
#     """
#     Listing still doesn't work for S3. Trying to
#     call store.list() within own loop breaks all subsequent zarr operations as
#     the loop get closed.
#     :param schema:
#     :param kwargs:
#     :return:
#     """
#     options = zf.zarr_storage._zarr_fuse_options(node_schema, **kwargs)
#     store = zf.zarr_storage._zarr_store_open(options)
#     if not isinstance(store, FsspecStore):
#         path = Path(str(store).lstrip("file:")).parent # folder above the zarr store
#         return os.listdir(path)
#     else:
#         loop = fsspec.asyn.get_loop()
#         return fsspec.asyn.sync(loop, get_items, store)

def _store_ls(schema, **kwargs):
    node_schema = zf.schema.deserialize(schema) if not isinstance(schema, zf.zarr_schema.NodeSchema) else schema
    options = zf.zarr_storage._zarr_fuse_options(node_schema, **kwargs)
    store = zf.zarr_storage._zarr_store_open(options)
    if not isinstance(store, FsspecStore):
        # Handle Windows path properly - remove file:// protocol and normalize
        store_path_str = str(store)
        if store_path_str.startswith("file://"):
            store_path_str = store_path_str[7:]  # Remove file://
        elif store_path_str.startswith("file:"):
            store_path_str = store_path_str[5:]  # Remove file:
        path = Path(store_path_str).parent # folder above the zarr store
        return os.listdir(path)
    else:
        loop = fsspec.asyn.get_loop()                     # fsspec’s global loop
        sess = fsspec.asyn.sync(loop, store.fs.set_session)   # ensure s3 client is made on that loop
        async def _collect():
            return [k async for k in store.list_dir("")]
        try:
            return fsspec.asyn.sync(loop, _collect)
        finally:
            # close the client and drop cached FS instances to avoid leaking to next tests
            fsspec.asyn.sync(loop, sess.close)
            type(store.fs).clear_instance_cache()

@pytest.mark.parametrize("options",[
    {"STORE_URL":"open_store_tst.zarr", "WORKDIR":"to_be_overwritten_by_schema"},
    {"STORE_URL":"s3://test-zarr-storage/open_store_tst.zarr", "S3_ENDPOINT_URL": "to_be_overwritten_by_schema"}
])
def test_open_store(smart_tmp_path, options):
    """
    Single test function, parametrized by (schema_file, options_dict) pairs:

    - LOCAL:
      * Uses WORKDIR (env) + relative STORE_URL (kwargs).
      * Asserts store is created under WORKDIR.

    - S3:
      * Loads real creds/endpoint/URL from .env and injects via env (ZF_*).
      * Uses extra S3_OPTIONS from the schema ATTRS.
      * Performs real I/O (no mocks).

    For both:
      * Verifies dataset gets initialized (__structure__ present).
      * Creates/deletes a key directly in the store mapping (bypassing Node API).
    """
    load_dotenv()
    schema = zf.schema.deserialize(inputs_dir / "schema_open_store_tst.yaml")
    schema.ds.ATTRS['WORKDIR'] = str(smart_tmp_path)
    zf.remove_store(schema, **options)
    print("AFTER REMOVAL: ", _store_ls(schema, **options))  # Should be empty
    node = zf.open_store(schema, **options)
    #print("AFTER Node open: ", _store_ls(schema, **options))  # Should be empty

    # Common assertions for both backends
    assert isinstance(node, zf.Node)
    ds = node.dataset
    assert "__structure__" in ds.attrs


@pytest.mark.parametrize("logger_option", ['default', None])
def test_open_store_default_logger_behavior(monkeypatch, logger_option):
    schema = zf.schema.deserialize(inputs_dir / "schema_open_store_tst.yaml")
    captured = {}
    sentinel_store = object()

    monkeypatch.setattr(zf.zarr_storage, "_zarr_store_open", lambda options: sentinel_store)

    def capture_node(name, store, **kwargs):
        captured.update(name=name, store=store, kwargs=kwargs)
        return captured

    monkeypatch.setattr(zf.zarr_storage, "Node", capture_node)

    node = zf.zarr_storage.open_store(
        schema,
        STORE_URL="default_logger.zarr",
        LOGGER=logger_option,
    )

    assert node["kwargs"]["logger"] is None


def test_open_store_local_logger(monkeypatch):
    schema = zf.schema.deserialize(inputs_dir / "schema_open_store_tst.yaml")
    captured = {}
    sentinel_store = object()

    monkeypatch.setattr(zf.zarr_storage, "_zarr_store_open", lambda options: sentinel_store)

    def capture_node(name, store, **kwargs):
        captured.update(name=name, store=store, kwargs=kwargs)
        return captured

    monkeypatch.setattr(zf.zarr_storage, "Node", capture_node)

    node = zf.zarr_storage.open_store(
        schema,
        STORE_URL="local_logger.zarr",
        LOGGER='local',
    )

    assert isinstance(node["kwargs"]["logger"], zf.zarr_storage.RaisingLogger)


def test_node_logger_override(monkeypatch):
    class FakeStore:
        read_only = True

    logger = logging.getLogger("test_node_logger_override")
    monkeypatch.setattr(zf.zarr_storage.Node, "_make_consistent", lambda self, new_schema: {})

    node = zf.zarr_storage.Node("", FakeStore(), logger=logger)

    assert node.logger is logger


def test_zarr_fuse_options_rejects_unknown_logger():
    with pytest.raises(zf.zarr_storage.ZFOptionError):
        zf.zarr_storage._zarr_fuse_options(None, LOGGER='unknown')


def test_datetime_encoding_roundtrip(smart_tmp_path):
    store_path = smart_tmp_path / "datetime_roundtrip.zarr"
    shutil.rmtree(store_path, ignore_errors=True)
    schema_dict = {
        "VARS": {
            "temperature": {
                "unit": "K",
                "df_col": "temp",
                "coords": ["date_time"],
            },
        },
        "COORDS": {
            "date_time": {
                "unit": {"tick": "s", "tz": "UTC"},
                "source_unit": {"tick": "s", "tz": "UTC"},
                "df_col": "timestamp",
                "chunk_size": 8,
            },
        },
        "ATTRS": {
            "STORE_URL": str(store_path),
        },
    }

    schema_dict_ms = copy.deepcopy(schema_dict)
    schema_dict_ms["COORDS"]["date_time"]["source_unit"] = {"tick": "ms", "tz": "UTC"}

    node = zf.open_store(schema_dict)
    node.update(pl.DataFrame({
        "timestamp": ["1970-01-01T00:00:01+00:00"],
        "temp": [280.0],
    }))

    node = zf.open_store(schema_dict_ms)
    node.update(pl.DataFrame({
        "timestamp": ["1970-01-01T01:00:02.000+01:00"],
        "temp": [281.0],
    }))

    reopened = zf.open_store(schema_dict).dataset
    expected_times = np.array(
        ["1970-01-01T00:00:01", "1970-01-01T00:00:02"],
        dtype="datetime64[s]",
    )
    npt.assert_array_equal(reopened["date_time"].values.astype("datetime64[s]"), expected_times)
    npt.assert_array_equal(reopened["temperature"].values, np.array([280.0, 281.0]))


def _delayed_datetime_schema(
        smart_tmp_path: Path,
        store_name: str,
        date_time_step_limits,
) -> dict:
    """Prepare a clean local store and return a minimal delayed-update schema."""
    store_path = smart_tmp_path / store_name
    shutil.rmtree(store_path, ignore_errors=True)
    coord = {
        "unit": {"tick": "s", "tz": "UTC"},
        "source_unit": {"tick": "s", "tz": "UTC"},
        "df_col": "timestamp",
        "chunk_size": 2,
        "step_limits": date_time_step_limits,
    }

    return {
        "VARS": {
            "temperature": {
                "unit": "degC",
                "df_col": "temp",
                "coords": ["date_time"],
            },
        },
        "COORDS": {
            "date_time": coord,
        },
        "ATTRS": {
            "STORE_URL": str(store_path),
        },
    }


def _write_delayed_datetime_batches(
        smart_tmp_path: Path,
        store_name: str,
        date_time_step_limits,
        update_count: int | None = None,
) -> xr.Dataset:
    """Prepare a schema and write delayed datetime batches through reopened nodes."""
    schema_dict = _delayed_datetime_schema(
        smart_tmp_path,
        store_name,
        date_time_step_limits,
    )
    updates = [
        ("2025-09-17T06:00:00+00:00", 17.25),
        ("2025-09-19T06:00:00+00:00", 19.25),
        ("2025-09-18T22:00:00+00:00", 18.0),
        ("2025-09-17T22:00:00+00:00", 17.0),
    ]
    selected_updates = updates if update_count is None else updates[:update_count]
    for timestamp, temp in selected_updates:
        node = zf.open_store(schema_dict)
        try:
            node.update(pl.DataFrame({"timestamp": [timestamp], "temp": [temp]}))
        except AssertionError:
            print(f"date_time coord size: {node.dataset.sizes['date_time']}")
            raise

    return zf.open_store(schema_dict).dataset


def _assert_date_time_sorted(ds: xr.Dataset) -> None:
    """Report date_time coordinate size and assert monotonic nondecreasing order."""
    date_time = ds["date_time"].values.astype("datetime64[s]")
    print(f"date_time coord size: {date_time.size}")
    assert np.all(date_time[:-1] <= date_time[1:])


def test_update_sorted_merge_none(smart_tmp_path, caplog):
    """
    Default coordinate merge cannot insert delayed date_time values into an existing range.
    """
    caplog.set_level(logging.ERROR, logger="zarr_fuse.interpolate")
    reopened = _write_delayed_datetime_batches(
        smart_tmp_path,
        "delayed_datetime_batches_default.zarr",
        date_time_step_limits=None,
    )
    _assert_date_time_sorted(reopened)
    assert reopened.sizes["date_time"] == 1
    assert "Rejected coordinates" in caplog.text


def test_update_sorted_merge_step(smart_tmp_path):
    """
    Stepped date_time merge reserves a gap and lets delayed real values update it later.
    """
    initial_gap = _write_delayed_datetime_batches(
        smart_tmp_path,
        "delayed_datetime_batches_stepped.zarr",
        date_time_step_limits=[15, 61, "minute"],
        update_count=2,
    )
    assert initial_gap.sizes["date_time"] > 2
    assert np.isnan(initial_gap["temperature"].values[1:-1]).all()

    reopened = _write_delayed_datetime_batches(
        smart_tmp_path,
        "delayed_datetime_batches_stepped.zarr",
        date_time_step_limits=[15, 61, "minute"],
    )
    _assert_date_time_sorted(reopened)


def test_merge_ds_preserves_values_across_overlap_and_extensions(tmp_path):
    """
    Preserve omitted values through sparse overlap and multidimensional extensions.

    The variables span one, two, and three dimensions. Updates cover a sparse
    overlap, a pure time extension, combined time/depth extension, simultaneous
    zero-overlap extensions, and mixed overlap/extensions on all three axes.
    """
    store_path = tmp_path / "multidimensional_nan_preservation.zarr"
    shutil.rmtree(store_path, ignore_errors=True)
    variable_dims = {
        "measurement": ("date_time", "borehole", "depth"),
        "time_borehole_value": ("date_time", "borehole"),
        "time_depth_value": ("date_time", "depth"),
        "profile_value": ("borehole", "depth"),
        "time_value": ("date_time",),
        "borehole_value": ("borehole",),
        "depth_value": ("depth",),
    }
    schema_dict = {
        "VARS": {
            name: {"unit": "", "coords": list(dims)}
            for name, dims in variable_dims.items()
        },
        "COORDS": {
            "borehole": {
                "unit": "",
                "type": "int64",
                "sorted": False,
                "chunk_size": 2,
            },
            "date_time": {
                "unit": "",
                "type": "int64",
                "sorted": True,
                "chunk_size": 2,
            },
            "depth": {
                "unit": "",
                "type": "int64",
                "sorted": False,
                "chunk_size": 2,
            },
        },
        "ATTRS": {
            "STORE_URL": str(store_path),
        },
    }

    def update(date_time, borehole, depth, **values):
        """Open the store afresh and merge one concrete dataset update."""
        assert values.keys() == variable_dims.keys()
        node = zf.open_store(schema_dict)
        node.update_from_ds(xr.Dataset(
            {
                name: (dims, np.asarray(values[name], dtype=float))
                for name, dims in variable_dims.items()
            },
            coords={
                "borehole": np.asarray(borehole),
                "date_time": np.asarray(date_time),
                "depth": np.asarray(depth),
            },
        ))

    update(
        date_time=[0],
        borehole=[1, 2, 3],
        depth=[10, 20, 30],
        measurement=[[
            [111, 112, 113],
            [121, 122, 123],
            [131, 132, 133],
        ]],
        time_borehole_value=[[41, 42, 43]],
        time_depth_value=[[51, 52, 53]],
        borehole_value=[1, 2, 3],
        profile_value=[
            [11, 12, 13],
            [21, 22, 23],
            [31, 32, 33],
        ],
        time_value=[10],
        depth_value=[61, 62, 63],
    )

    update(
        date_time=[0],
        borehole=[1, 3],
        depth=[10, 30],
        measurement=[[
            [211, 213],
            [231, 233],
        ]],
        time_borehole_value=[[141, 143]],
        time_depth_value=[[151, 153]],
        borehole_value=[101, 303],
        profile_value=[
            [111, 113],
            [331, 333],
        ],
        time_value=[20],
        depth_value=[161, 163],
    )

    overlap = zf.open_store(schema_dict).dataset
    # Sparse overlap values overwrite matching cells, while omitted borehole 2
    # and depth 20 retain their initial values instead of becoming NaN.
    npt.assert_allclose(overlap["measurement"].sel(date_time=0), [
        [211, 112, 213],
        [121, 122, 123],
        [231, 132, 233],
    ])
    # Each two-dimensional pair preserves values omitted along either axis.
    npt.assert_allclose(overlap["time_borehole_value"], [[141, 42, 143]])
    npt.assert_allclose(overlap["time_depth_value"], [[151, 52, 153]])
    npt.assert_allclose(overlap["borehole_value"], [101, 2, 303])
    npt.assert_allclose(overlap["profile_value"], [
        [111, 12, 113],
        [21, 22, 23],
        [331, 32, 333],
    ])
    npt.assert_allclose(overlap["time_value"], [20])
    # All three single-dimension variables preserve omitted coordinates.
    npt.assert_allclose(overlap["depth_value"], [161, 62, 163])

    update(
        date_time=[1],
        borehole=[1, 3],
        depth=[10, 30],
        measurement=[[
            [311, 313],
            [331, 333],
        ]],
        time_borehole_value=[[241, 243]],
        time_depth_value=[[251, 253]],
        borehole_value=[1001, 3003],
        profile_value=[
            [211, 213],
            [431, 433],
        ],
        time_value=[30],
        depth_value=[261, 263],
    )

    time_extension = zf.open_store(schema_dict).dataset
    # A pure time extension preserves lower-dimensional variables at omitted
    # borehole/depth positions, even though the full dataset overlap is empty.
    npt.assert_allclose(time_extension["borehole_value"], [1001, 2, 3003])
    npt.assert_allclose(time_extension["profile_value"], [
        [211, 12, 213],
        [21, 22, 23],
        [431, 32, 433],
    ])
    # Pair variables containing the new time keep NaN at omitted coordinates,
    # since no value exists there at that new time.
    npt.assert_allclose(
        time_extension["time_borehole_value"].sel(date_time=1),
        [241, np.nan, 243],
        equal_nan=True,
    )
    npt.assert_allclose(
        time_extension["time_depth_value"].sel(date_time=1),
        [251, np.nan, 253],
        equal_nan=True,
    )
    # The depth-only variable is independent of the time extension and retains
    # the omitted existing depth value.
    npt.assert_allclose(time_extension["depth_value"], [261, 62, 263])
    # The three-dimensional variable has no old value at the new time, so its
    # omitted borehole/depth combinations must remain NaN rather than be filled.
    npt.assert_allclose(time_extension["measurement"].sel(date_time=1), [
        [311, np.nan, 313],
        [np.nan, np.nan, np.nan],
        [331, np.nan, 333],
    ], equal_nan=True)
    # The preceding overlap slice is unaffected by appending the new time.
    npt.assert_allclose(time_extension["measurement"].sel(date_time=0), [
        [211, 112, 213],
        [121, 122, 123],
        [231, 132, 233],
    ])

    update(
        date_time=[1, 2],
        borehole=[1, 3],
        depth=[30, 40],
        measurement=[
            [[413, 414], [433, 434]],
            [[513, 514], [533, 534]],
        ],
        time_borehole_value=[
            [341, 343],
            [441, 443],
        ],
        time_depth_value=[
            [353, 354],
            [453, 454],
        ],
        borehole_value=[2001, 4003],
        profile_value=[
            [313, 314],
            [533, 534],
        ],
        time_value=[40, 50],
        depth_value=[363, 364],
    )

    result = zf.open_store(schema_dict).dataset
    # This update overlaps time 1 and depth 30 while extending both time and
    # depth. Coordinate assertions prove both extension passes were applied.
    npt.assert_array_equal(result.coords["borehole"], [1, 2, 3])
    npt.assert_array_equal(result.coords["date_time"], [0, 1, 2])
    npt.assert_array_equal(result.coords["depth"], [10, 20, 30, 40])
    # The borehole-only variable is rewritten in both extension passes. Its
    # omitted existing value must survive both passes.
    npt.assert_allclose(result["borehole_value"], [2001, 2, 4003])
    # The depth-only variable overlaps at depth 30 and extends at depth 40;
    # omitted depths retain their values from the preceding update.
    npt.assert_allclose(result["depth_value"], [261, 62, 363, 364])
    # The profile spans the extended depth but not time. Existing cells survive,
    # supplied cells overwrite, and the new depth has no value for borehole 2.
    npt.assert_allclose(result["profile_value"], [
        [211, 12, 313, 314],
        [21, 22, 23, np.nan],
        [431, 32, 533, 534],
    ], equal_nan=True)
    # The time/borehole pair verifies sparse overwrite on the overlapping time
    # and sparse population on the new time, independently of depth extension.
    npt.assert_allclose(result["time_borehole_value"], [
        [141, 42, 143],
        [341, np.nan, 343],
        [441, np.nan, 443],
    ], equal_nan=True)
    # The time/depth pair verifies all old/overlap/new combinations for the two
    # dimensions extended together.
    npt.assert_allclose(result["time_depth_value"], [
        [151, 52, 153, np.nan],
        [251, np.nan, 353, 354],
        [np.nan, np.nan, 453, 454],
    ], equal_nan=True)
    # Time-only values verify that an update can overlap and extend its own axis
    # while remaining independent of the simultaneously extended depth.
    npt.assert_allclose(result["time_value"], [20, 40, 50])
    # The old time slice keeps prior values and gains only an empty new depth.
    npt.assert_allclose(result["measurement"].sel(date_time=0), [
        [211, 112, 213, np.nan],
        [121, 122, 123, np.nan],
        [231, 132, 233, np.nan],
    ], equal_nan=True)
    # The overlapping time receives supplied depth values but preserves earlier
    # values at coordinates omitted by this update.
    npt.assert_allclose(result["measurement"].sel(date_time=1), [
        [311, np.nan, 413, 414],
        [np.nan, np.nan, np.nan, np.nan],
        [331, np.nan, 433, 434],
    ], equal_nan=True)
    # The new time has values only at explicitly supplied borehole/depth pairs.
    npt.assert_allclose(result["measurement"].sel(date_time=2), [
        [np.nan, np.nan, 513, 514],
        [np.nan, np.nan, np.nan, np.nan],
        [np.nan, np.nan, 533, 534],
    ], equal_nan=True)

    # Time and borehole have no overlap, while depth overlaps at 20 and extends
    # at 50. Empty disjoint slabs must still extend their own coordinate axes.
    update(
        date_time=[3],
        borehole=[4, 5],
        depth=[20, 50],
        measurement=[[
            [614, 615],
            [624, 625],
        ]],
        time_borehole_value=[[64, 65]],
        time_depth_value=[[610, 620]],
        borehole_value=[4, 5],
        profile_value=[
            [410, 420],
            [510, 520],
        ],
        time_value=[60],
        depth_value=[710, 720],
    )

    non_overlapping_extension = zf.open_store(schema_dict).dataset
    npt.assert_array_equal(non_overlapping_extension.coords["date_time"], [0, 1, 2, 3])
    npt.assert_array_equal(non_overlapping_extension.coords["borehole"], [1, 2, 3, 4, 5])
    npt.assert_array_equal(non_overlapping_extension.coords["depth"], [10, 20, 30, 40, 50])
    npt.assert_allclose(
        non_overlapping_extension["measurement"].sel(
            date_time=3,
            borehole=[4, 5],
            depth=[20, 50],
        ),
        [[614, 615], [624, 625]],
    )
    npt.assert_allclose(non_overlapping_extension["borehole_value"].sel(borehole=[4, 5]), [4, 5])
    npt.assert_allclose(non_overlapping_extension["depth_value"].sel(depth=50), 720)
    assert np.isnan(
        non_overlapping_extension["measurement"].sel(date_time=0, borehole=4, depth=50)
    )
    assert np.isnan(
        non_overlapping_extension["measurement"].sel(date_time=3, borehole=1, depth=50)
    )

    # Every dimension now contains one overlapping and one extending value.
    # This checks merged-coordinate maintenance through all reverse-order passes.
    update(
        date_time=[3, 4],
        borehole=[5, 6],
        depth=[50, 60],
        measurement=[
            [[801, 802], [803, 804]],
            [[811, 812], [813, 814]],
        ],
        time_borehole_value=[
            [805, 806],
            [815, 816],
        ],
        time_depth_value=[
            [807, 808],
            [817, 818],
        ],
        borehole_value=[825, 826],
        profile_value=[
            [827, 828],
            [837, 838],
        ],
        time_value=[809, 819],
        depth_value=[829, 830],
    )

    mixed_extensions = zf.open_store(schema_dict).dataset
    npt.assert_array_equal(mixed_extensions.coords["date_time"], [0, 1, 2, 3, 4])
    npt.assert_array_equal(mixed_extensions.coords["borehole"], [1, 2, 3, 4, 5, 6])
    npt.assert_array_equal(mixed_extensions.coords["depth"], [10, 20, 30, 40, 50, 60])
    npt.assert_allclose(
        mixed_extensions["measurement"].sel(
            date_time=[3, 4],
            borehole=[5, 6],
            depth=[50, 60],
        ),
        [
            [[801, 802], [803, 804]],
            [[811, 812], [813, 814]],
        ],
    )
    npt.assert_allclose(mixed_extensions["time_value"].sel(date_time=4), 819)
    npt.assert_allclose(mixed_extensions["borehole_value"].sel(borehole=6), 826)
    npt.assert_allclose(mixed_extensions["depth_value"].sel(depth=60), 830)


@pytest.mark.parametrize(
    ("var_type", "na_value", "dtype"),
    [
        pytest.param("float64", "nan", np.float64, id="float"),
        pytest.param("int64", -1, np.int64, id="integer"),
        pytest.param("str[8]", "<NA>", "U8", id="string"),
        pytest.param("str", "<NA>", np.dtypes.StringDType(), id="vlen-string"),
    ],
)
def test_merge_ds_respects_schema_na_value(tmp_path, var_type, na_value, dtype):
    """Use the variable sentinel for overlap preservation and extension fill."""
    schema_dict = {
        "VARS": {
            "data": {
                "unit": "",
                "type": var_type,
                "na_value": na_value,
                "coords": ["time", "depth"],
            },
        },
        "COORDS": {
            "time": {"unit": "", "type": "int64", "sorted": False},
            "depth": {"unit": "", "type": "int64", "sorted": False},
        },
        "ATTRS": {"STORE_URL": str(tmp_path / "schema_na_value.zarr")},
    }

    node = zf.open_store(schema_dict)
    node.update_from_ds(xr.Dataset(
        {"data": (("time", "depth"), np.array([[10, 20]], dtype=dtype))},
        coords={"time": [0], "depth": [1, 2]},
    ))

    node = zf.open_store(schema_dict)
    node.update_from_ds(xr.Dataset(
        {
            "data": (
                ("time", "depth"),
                np.array([[na_value, 30], [40, na_value]], dtype=dtype),
            ),
        },
        coords={"time": [0, 1], "depth": [2, 3]},
    ))

    result = zf.open_store(schema_dict).dataset["data"]
    expected = np.array([[10, 20, 30], [na_value, 40, na_value]], dtype=dtype)
    assert result.dtype == expected.dtype
    npt.assert_array_equal(result, expected)


@pytest.mark.parametrize(
    ("var_type", "dtype"),
    [
        pytest.param("str[4]", np.dtype("<U4"), id="fixed"),
        pytest.param("str", np.dtypes.StringDType(), id="variable"),
    ],
)
def test_str_keeps_unicode(tmp_path, var_type, dtype):
    """
    Both string types store any Unicode characters. The str[n] is UTF-32 with a fixed size
    of 4*n bytes, so n counts characters, not UTF-8 bytes.
    """
    schema_dict = {
        "VARS": {
            "label": {"type": var_type, "coords": ["x"]},
        },
        "COORDS": {
            "x": {"unit": "", "type": "int64", "sorted": False},
        },
        "ATTRS": {"STORE_URL": str(tmp_path / "unicode.zarr")},
    }
    labels = np.array(["žluť", "°C", "µS/m"], dtype=dtype)

    node = zf.open_store(schema_dict)
    node.update_from_ds(xr.Dataset({"label": ("x", labels)}, coords={"x": [0, 1, 2]}))

    result = zf.open_store(schema_dict).dataset["label"]
    assert result.dtype == dtype
    npt.assert_array_equal(result, labels)


def test_update_does_not_spread_nan_interpolation(tmp_path):
    """Preserve neighboring values when an update has a missing source value."""
    schema_dict = {
        "VARS": {
            "data": {
                "unit": "",
                "type": "float64",
                "na_value": "nan",
                "coords": ["x"],
            },
        },
        "COORDS": {
            "x": {"unit": "", "type": "float64", "sorted": True},
        },
        "ATTRS": {"STORE_URL": str(tmp_path / "nan_interpolation.zarr")},
    }

    node = zf.open_store(schema_dict)
    node.update_from_ds(xr.Dataset(
        {"data": ("x", np.array([0.0, 5.0, 10.0, 15.0, 20.0]))},
        coords={"x": [0.0, 0.5, 1.0, 1.5, 2.0]},
    ))

    node = zf.open_store(schema_dict)
    node.update_from_ds(xr.Dataset(
        {"data": ("x", np.array([10.0, np.nan, 30.0, 40.0]))},
        coords={"x": [0.0, 1.0, 2.0, 3.0]},
    ))

    result = zf.open_store(schema_dict).dataset["data"].values
    npt.assert_allclose(
        result,
        np.array([10.0, 15.0, 10.0, 25.0, 30.0, 40.0]),
    )


def test_write_ds_partial_chunk_update(smart_tmp_path):
    """Node.write_ds must overwrite a region smaller than its Zarr chunk."""
    store_path = smart_tmp_path / "partial_chunk_update.zarr"
    shutil.rmtree(store_path, ignore_errors=True)
    schema_dict = {
        "VARS": {
            "data": {
                "unit": "degC",
                "coords": ["x"],
            },
        },
        "COORDS": {
            "x": {
                "unit": "h",
                "chunk_size": 2,
            },
        },
        "ATTRS": {
            "STORE_URL": str(store_path),
        },
    }

    node = zf.open_store(schema_dict)
    node.write_ds(xr.Dataset(
        {"data": ("x", np.array([10.0, 11.0]))},
        coords={"x": np.array([0.0, 1.0])},
    ), mode="a")

    node = zf.open_store(schema_dict)
    node.write_ds(xr.Dataset(
        {"data": ("x", np.array([12.0]))},
        coords={"x": np.array([1.0])},
    ), mode="r+", region="auto")

    reopened = zf.open_store(schema_dict).dataset
    np.testing.assert_array_equal(reopened["data"].values, np.array([10.0, 12.0]))


def test_first_update_chunks_by_schema_chunk_size(tmp_path):
    """The chunk shape follows the schema chunk_size of every dimension, not the size of the first update."""
    schema_dict = {
        "VARS": {
            "data": {"unit": "", "type": "float64", "coords": ["x"]},
            "grid": {"unit": "", "type": "float64", "coords": ["x", "y"]},
        },
        "COORDS": {
            "x": {"unit": "", "type": "float64", "chunk_size": 3},
            "y": {"unit": "", "type": "float64"},
        },
        "ATTRS": {"STORE_URL": str(tmp_path / "first_update_chunks.zarr")},
    }

    zf.open_store(schema_dict).update(
        pl.DataFrame({"x": [0.0, 0.0], "y": [0.0, 1.0], "data": [10.0, 10.0], "grid": [1.0, 2.0]})
    )
    zf.open_store(schema_dict).update(pl.DataFrame({
        "x": [1.0, 2.0, 3.0, 4.0],
        "y": [0.0, 0.0, 0.0, 0.0],
        "data": [11.0, 12.0, 13.0, 14.0],
        "grid": [3.0, 4.0, 5.0, 6.0],
    }))

    group = zarr.open_group(str(tmp_path / "first_update_chunks.zarr"), mode="r")
    assert group["x"].chunks == (3,)
    assert group["data"].chunks == (3,)
    assert group["grid"].chunks == (3, 1024)
    assert group["y"].chunks == (1024,)

    ds = zf.open_store(schema_dict).dataset
    np.testing.assert_array_equal(ds["x"].values, [0.0, 1.0, 2.0, 3.0, 4.0])
    np.testing.assert_array_equal(ds["data"].values, [10.0, 11.0, 12.0, 13.0, 14.0])
    np.testing.assert_array_equal(
        ds["grid"].values,
        [[1.0, 2.0], [3.0, np.nan], [4.0, np.nan], [5.0, np.nan], [6.0, np.nan]],
    )


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="interpolate_ds reindexes the unsorted overlap with NaN and fill_missing "
           "restores only values equal to the schema na_value, so the untouched rows "
           "between the updated ones are overwritten for every variable whose na_value "
           "is not NaN (str, int, float with a sentinel); datetime variables raise "
           "instead (#139).",
)
def test_update_of_non_adjacent_unsorted_rows_keeps_rows_between(tmp_path):
    """Overwriting rows 0 and 2 of an unsorted coordinate must leave row 1 intact."""
    schema_dict = {
        "VARS": {
            "label": {"type": "str[8]", "coords": ["x"]},
            "count": {"type": "int64", "na_value": -1, "coords": ["x"]},
        },
        "COORDS": {"x": {"unit": "", "type": "float64", "sorted": False}},
        "ATTRS": {"STORE_URL": str(tmp_path / "unsorted_gap.zarr")},
    }

    zf.open_store(schema_dict).update(
        pl.DataFrame({"x": [0.0, 1.0, 2.0], "label": ["a", "b", "c"], "count": [0, 1, 2]})
    )
    zf.open_store(schema_dict).update(
        pl.DataFrame({"x": [0.0, 2.0], "label": ["A", "C"], "count": [10, 12]})
    )

    ds = zf.open_store(schema_dict).dataset
    np.testing.assert_array_equal(ds["label"].values, ["A", "b", "C"])
    np.testing.assert_array_equal(ds["count"].values, [10, 1, 12])


def test_merge_ds_expands_empty_cartesian_extension(smart_tmp_path):
    """Extend one coordinate when another update coordinate is rejected."""
    store_path = smart_tmp_path / "empty_cartesian_extension.zarr"
    shutil.rmtree(store_path, ignore_errors=True)
    schema_dict = {
        "VARS": {
            "data": {
                "unit": "degC",
                "coords": ["x", "p"],
            },
        },
        "COORDS": {
            "x": {
                "unit": "h",
                "sorted": True,
                "step_limits": "no_new",
            },
            "p": {
                "unit": "",
                "type": "str[8]",
                "sorted": False,
                "step_limits": [],
            },
        },
        "ATTRS": {
            "STORE_URL": str(store_path),
        },
    }

    node = zf.open_store(schema_dict)
    node.update_from_ds(xr.Dataset(
        {"data": (("x", "p"), np.array([[10.0, 11.0], [20.0, 21.0]]))},
        coords={"x": np.array([1.0, 2.0]), "p": np.array(["A", "B"], dtype="U8")},
    ))

    node = zf.open_store(schema_dict)
    node.update_from_ds(xr.Dataset(
        {"data": (("x", "p"), np.array([[30.0], [40.0]]))},
        coords={"x": np.array([3.0, 10.0]), "p": np.array(["C"], dtype="U8")},
    ))

    reopened = zf.open_store(schema_dict).dataset
    np.testing.assert_array_equal(reopened.coords["x"].values, np.array([1.0, 2.0]))
    np.testing.assert_array_equal(reopened.coords["p"].values, np.array(["A", "B", "C"]))
    npt.assert_allclose(
        reopened["data"],
        [[10.0, 11.0, np.nan], [20.0, 21.0, np.nan]],
        equal_nan=True,
    )


def test_update_from_ds_schema():
    schema = zf.schema.deserialize(inputs_dir / "schema_open_store_tst.yaml")

    class DummyNode:
        _validate_ds_against_schema = zf.Node._validate_ds_against_schema
        _merge_and_check_coords = zf.Node._merge_and_check_coords
        update_from_ds = zf.Node.update_from_ds

        def __init__(self, ds_schema):
            self._schema = ds_schema
            self.group_path = ""
            self.logger = logging.getLogger("test_update_from_ds")
            self.merged = None

        @property
        def schema(self):
            return self._schema

        def merge_ds(self, ds_update):
            self.merged = ds_update
            return ds_update, {}

    node = DummyNode(schema.ds)

    ds = xr.Dataset(
        data_vars={
            "temperature": (("time",), np.array([280.0, 281.0])),
        },
        coords={
            "time": np.array([1000, 1001]),
        },
    )

    written_ds = node.update_from_ds(ds)

    assert node.merged is ds
    npt.assert_array_equal(written_ds.coords["time"].values, np.array([1000, 1001]))
    npt.assert_array_equal(written_ds["temperature"].values, np.array([280.0, 281.0]))

    ds_bad_dims = xr.Dataset(
        data_vars={
            "temperature": (("sample",), np.array([280.0, 281.0])),
        },
        coords={
            "time": ("sample", np.array([1000, 1001])),
        },
    )
    with pytest.raises(ValueError, match=r"Coordinate 'time'.*must be 1D with dimension 'time'"):
        node.update_from_ds(ds_bad_dims)

    ds_bad_coord_values = xr.Dataset(
        data_vars={
            "temperature": (("time",), np.array([280.0, 281.0])),
        },
        coords={
            "time": np.array([1000.0, np.nan]),
        },
    )
    with pytest.raises(ValueError, match=r"Coordinate 'time'.*contains NaN/NaT values"):
        node.update_from_ds(ds_bad_coord_values)


def sync_remove_store(storage_options, path):
    so = storage_options.copy()
    so['asynchronous'] = False  # Ensure synchronous operation
    fs = fsspec.filesystem('s3', **so)
    try:
        fs.rm(path, recursive=True, maxdepth=None)
    except FileNotFoundError:
        pass

def sync_list_dirs(storage_options, root_path):
    so = storage_options.copy()
    so['asynchronous'] = False
    fs = fsspec.filesystem('s3', **so)
    directories = []

    def _list_dirs(path):
        try:
            entries = fs.ls(path, detail=True)
        except FileNotFoundError:
            return
        for entry in entries:
            # For s3fs, entry['type'] is 'directory' for dirs, 'file' for files
            if entry.get('type') == 'directory':
                directories.append(entry['name'])
                _list_dirs(entry['name'])

    _list_dirs(root_path)
    return directories


"""
This is an inital test of xarray, zarr functionality that we build on.
This requires dask.
"""
@report
def aux_read_struc(fname, storage_type="local"):
    struc_path = inputs_dir / fname
    schema = zf.schema.deserialize(struc_path)
    kwargs =  {"WORKDIR": str(workdir), "S3_ENDPOINT_URL": "https://s3.cl4.du.cesnet.cz"}
    if storage_type == "s3":
        # Use open_storage with S3 schema - UNIQUE PATH!
        tox_env_name = os.environ.get("TOX_ENV_NAME", "local")
        store_name = Path(fname).with_suffix(".zarr")
        store_url = f"s3://test-zarr-storage/{tox_env_name}/{store_name}"
        kwargs['STORE_URL'] = str(store_url)
    else:

        # Local storage logic
        store_path = (workdir / fname).with_suffix(".zarr")
        #if store_path.exists():
        #    shutil.rmtree(store_path)
        kwargs['STORE_URL'] = str(store_path)
    zf.remove_store(schema, **kwargs)
    node = zf.open_store(schema, **kwargs)
    return schema, node.store, node

# Recursively update each node with its corresponding data.
def _update_tree(node: zf.Node, df_map: dict):
    if node.group_path in df_map:
        #print(f"Updating node {node.group_path}.")
        #assert (Path(node.store.root) / node.group_path).exists()
        node.update(df_map[node.group_path])
        assert len(node.dataset.coords) == 1
        assert len(node.dataset.data_vars) == 1

    for key, child in node.items():
        _update_tree(child, df_map)


@report
def _create_test_data():
    """Create standardized test data for all nodes."""
    return {
        "": pl.DataFrame({"time": [1000], "temperature": [280.0]}),
        "child_2": pl.DataFrame({"time": [1002], "temperature": [282.0]}),
        "child_1/child_3": pl.DataFrame({"time": [1003], "temperature": [283.0]}),
    }

@report
def _run_full_test(tree, df_map):
    """Run comprehensive test with full tree traversal."""
    _update_tree(tree, df_map)
    #print(f"[TIMING] _update_tree: {time.time() - t1:.2f}s")
    #t2 = time.time()

    # V3 doesn't have consolidated data support yet (only as undocumented)
    # we can not use it for parallel writes anyway.
    #zarr.consolidate_metadata(tree.store)
    #print(f"[TIMING] consolidate_metadata: {time.time() - t2:.2f}s")
    #print(f"[TIMING] test_node_tree TOTAL: {time.time() - start_time:.2f}s")




@report
def _run_local_validation(tree, df_map):
    """Run additional validation steps for local storage."""
    _run_full_test(tree, df_map)

    @report
    def collect_nodes(node, nodes_dict):
        nodes_dict[node.group_path] = node
        for key, child in node.items():
            collect_nodes(child, nodes_dict)
        return nodes_dict

    #t3 = time.time()
    root_node = zf.Node.read_store(tree.store)
    nodes = collect_nodes(root_node, {})
    #print(f"[TIMING] read_store + collect_nodes: {time.time() - t3:.2f}s")

    #t4 = time.time()
    expected = {
        key: (df['time'].to_numpy(), df['temperature'].to_numpy())
        for key, df in df_map.items()
    }
    for node_name, (exp_time, exp_temp) in expected.items():
        ds = nodes[node_name].dataset
        np.testing.assert_array_equal(ds.coords["time"].values, exp_time)
        np.testing.assert_array_equal(ds["temperature"].values, exp_temp)
    #print(f"[TIMING] assertions: {time.time() - t4:.2f}s")

    assert set(root_node.children.keys()) == {"child_1", "child_2"}
    assert set(root_node.children["child_1"].children.keys()) == {"child_3"}


@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_node_tree(storage_type, load_repo_secret_env):
    #import time
    #start = time.time()
    #print(f"[TIMING] test_node_tree({storage_type}) START")
    
    #t0 = time.time()
    schema, store, tree = aux_read_struc("schema_tree.yaml", storage_type=storage_type)
    assert tree.schema == schema.ds
    assert tree['child_1'].schema == schema.groups['child_1'].ds
    #print(f"[TIMING] aux_read_struc: {time.time() - t0:.2f}s")
    
    #t1 = time.time()
    df_map = _create_test_data()
    
    if storage_type == "s3":
        _run_full_test(tree, df_map)  # Direct full test!
    else:
        _run_local_validation(tree, df_map)


def _check_ds_attrs_weather(ds, schema_ds):
    # Check that the dataset has the expected attributes.
    assert "description" in ds.attrs
    assert "__structure__" in ds.attrs
    for key, coord in schema_ds.COORDS.items():
        assert key in ds.coords
        assert ds.coords[key].attrs['composed'] == coord.composed
        assert ds.coords[key].attrs['chunk_size'] == coord.chunk_size
        if len(coord.composed) > 1:
            assert ds.coords[key].dtype == 'int64'
            for sub_coord in coord.composed:
                assert sub_coord in ds.data_vars
                assert sub_coord not in ds.coords

@pytest.mark.parametrize("storage_type", ["local", "s3"])
def test_update_weather(tmp_path, storage_type, load_repo_secret_env):
    # Example YAML file content (as a string for illustration):
    import pandas as pd

    schema, store, tree = aux_read_struc("schema_weather.yaml", storage_type=storage_type)
    ds_schema = schema.ds
    assert len(ds_schema.COORDS) == 2
    assert len(ds_schema.VARS) == 3
    print("Coordinates:")
    for coord in ds_schema.COORDS:
        print(coord)
    print("\nQuantities:")

    # # Clean store and recreate tree for each variable (to ensure clean state)
    # if storage_type == "local":
    #     import shutil
    #     workdir = Path(__file__).parent / "workdir"
    #     store_path = (workdir / "structure_weather.yaml").with_suffix(".zarr")
    #     if store_path.exists():
    #         shutil.rmtree(store_path)
    #
    #     # Recreate tree after store cleanup
    #     structure, store, tree = aux_read_struc("structure_weather.yaml", storage_type=storage_type)
    # elif storage_type == "s3":
    #     # No cleanup needed - each test uses unique S3 path
    #     # Recreate tree for clean state
    #     structure, store, tree = aux_read_struc("structure_weather.yaml", storage_type=storage_type)

    # Create a Polars DataFrame with 6 temperature readings.
    # Two time stamps (e.g. 1000 and 2000 seconds) and three latitude values (e.g. 10.0, 20.0, 30.0).
    # These are input time stemps in CET timezone. Going to be stored in UTC.
    t1 = "2025-05-13T07:00:00Z"
    t2 = "2025-05-13T09:00:00Z"
    t3 = "2025-05-13T8:00:00Z"
    t3_5 = "2025-05-13T20:00:00Z"
    t4 = "2025-05-14T8:00:00Z"

    df = pl.DataFrame({
        "timestamp": [t1, t1, t1, t2, t2, t2],
        "latitude": [10.0, 20.0, 20.0, 10.0, 20.0, 20.0],
        "longitude": [10.0, 10.0, 20.0, 10.0, 10.0, 20.0],
        "temp": [280.0, 281.0, 282.0, 283.0, 284.0, 285.0]
    })
    @report
    def update(df):
        tree.update(df)
        return tree.dataset

    # Update the dataset atomically using the Polars DataFrame.
    updated_ds = update(df)
    _check_ds_attrs_weather(updated_ds, ds_schema)

    # Now, re-read the entire Zarr storage from scratch.
    @report
    def reread(store):
        new_tree = zf.Node.read_store(store)
        new_ds = new_tree.dataset
        return new_ds

    new_ds = reread(store)
    _check_ds_attrs_weather(new_ds, ds_schema)
    print("Updated dataset:")
    print(new_ds)

    # --- Assertions ---
    # We expect that the update function (via update_xarray_nd) will reshape the temperature data
    # into a (time, lat) array, i.e. shape (2, 3), with coordinates "time" and "lat".
    # Even initial DS should have time of year with step exactly 1 hour.
    # Check the shape of the temperature variable.
    assert new_ds["temperature"].shape == (2,3)     #(3, 3)

    source_dt_unit = tree.schema.COORDS["time of year"].source_unit
    parsed_cet = np.array([source_dt_unit.parse(t1), source_dt_unit.parse(t2)], dtype="datetime64[h]")
    expected_utc_values = pd.to_datetime([t1, t2]).values
    ref_cet = expected_utc_values.astype("datetime64[h]") + np.timedelta64(1, "h")
    np.testing.assert_array_equal(parsed_cet, ref_cet)

    # The schema parses these inputs through a fixed CET source timezone.
    # For explicit "...Z" timestamps, storage should still end up at the same UTC instants.
    ref_vec = expected_utc_values.astype("datetime64[h]")
    np.testing.assert_array_equal(pd.Series(ref_vec).values, expected_utc_values.astype("datetime64[h]"))
    np.testing.assert_array_equal(new_ds["time of year"].values, ref_vec)

    # Check that the "lat" coordinate was updated to [10.0, 20.0, 30.0]
    np.testing.assert_array_equal(new_ds["latitude"].values, [20.0, 20.0, 10.0])
    out_unit = zf.units.DateTimeUnit(tick='h', tz="UTC", dayfirst=False, yearfirst=True)
    for row in df.iter_rows(named=True):
        time_str_array = np.array([row["timestamp"]])
        time = tree.schema.COORDS["time of year"].convert_values(time_str_array)[0]
        lat = row["latitude"]
        lon = row["longitude"]
        new_temp = new_ds["temperature"].sel({"time of year":time, "lat_lon":hash((lat, lon))})
        ref_temp_K = row["temp"] + 273.15
        assert  new_temp.values == np.array(ref_temp_K)

    # Second update, test merging
    df2 = pl.DataFrame({
        "timestamp": [t4, t4, t4, t3, t3, t3],  #  t1 < t3 < t2 < t4
        "latitude": [20.0, 10.0, 20.0, 10.0, 20.0, 20.0],
        "longitude": [10.0, 10.0, 20.0, 10.0, 20.0, 10.0],
        "temp": [381.0, 380.0, 382.0, 383.0, 385.0, 384.0]
    })

    # Update the dataset atomically using the Polars DataFrame.
    update(df2)
    updated_ds = tree.dataset

    # Time t3 is only used to interpolate to t2, not added to the dataset.
    assert updated_ds.sizes == {'time of year':4, 'lat_lon':3}  #[26, 3]
    _check_ds_attrs_weather(updated_ds, ds_schema)

    # Now, re-read the entire Zarr storage from scratch.
    new_ds = reread(store)
    _check_ds_attrs_weather(new_ds, ds_schema)
    print("Updated dataset:")
    print(new_ds)

   # --- Assertions ---
    # We expect that the update function (via update_xarray_nd) will reshape the temperature data
    # into a (time, lat) array, i.e. shape (2, 3), with coordinates "time" and "lat".
    # Check the shape of the temperature variable.
    assert new_ds["temperature"].shape == (4, 3)

    # Check that the "time" coordinate was updated to [1000, 2000]

    # check times are sorted
    parsed_cet = np.array(
        [source_dt_unit.parse(ts) for ts in [t1, t2, t3_5, t4]],
        dtype="datetime64[ns]",
    )
    ref_cet = (
        pd.to_datetime([t1, t2, t3_5, t4]).values.astype("datetime64[ns]")
        + np.timedelta64(1, "h")
    )
    np.testing.assert_array_equal(parsed_cet, ref_cet)

    times_pd = pd.to_datetime([t1, t2, t3_5, t4])
    ref_times = times_pd.values.astype("datetime64[ns]")
    np.testing.assert_array_equal(new_ds["time of year"].values, ref_times)
    # !! Wrong order, not sorted

    # Check that the "lat" coordinate was updated to [10.0, 20.0, 30.0]
    np.testing.assert_array_equal(new_ds["latitude"].values, [20.0, 20.0, 10.0])
    np.testing.assert_array_equal(new_ds["longitude"].values, [20.0, 10.0, 10.0])


def test_update_tensors(tmp_path):
    schema, store, tree = aux_read_struc("schema_tensors.yaml")
    ds_schema = schema.ds
    assert len(ds_schema.COORDS) == 3
    assert len(ds_schema.VARS) == 2
    print("Coordinates:")
    for coord in ds_schema.COORDS:
        print(coord)
    print("\nQuantities:")
    for var in ds_schema.VARS:
        print(var)



def test_node_read_df():
    # Create an in‑memory Zarr store (a dict works as a Zarr store)
    store = {}

    # Create a simple dataset with one coordinate ("time") and one variable ("temperature").
    # We use 5 time points with increasing temperature values.
    times = np.array(
        ["2025-01-01", "2025-01-02", "2025-01-03", "2025-01-04", "2025-01-05"],
        dtype="datetime64[ns]"
    )
    temperature = xr.DataArray(
        np.arange(5),
        dims=["time"],
        coords={"time": times}
    )
    ds = xr.Dataset({"temperature": temperature})
    ds.coords["time"].attrs["composed"] = ["time"]

    # Write the dataset to the Zarr store at the root group.
    #ds.to_zarr(store, mode="w")

    # Create a Node instance for the root (empty name) with the given store.
    #node = zf.Node("", store)

    # Use read_df to select a subset of the data.
    # For example, select times from "2025-01-02" to "2025-01-04" (inclusive).
    df_polars = zf.Node._read_df(ds, "temperature", time=slice("2025-01-02", "2025-01-04"))

    # Convert the Polars DataFrame to Pandas for easier assertions.
    df = df_polars.to_pandas()

    # Expected results:
    # The subset should contain rows corresponding to "2025-01-02", "2025-01-03", "2025-01-04"
    expected_times = np.array(
        ["2025-01-02", "2025-01-03", "2025-01-04"],
        dtype="datetime64[ns]"
    )
    expected_temp = np.array([1, 2, 3])

    # Verify the number of rows is as expected.
    assert df.shape[0] == 3, "Expected three rows in the subset."

    # Check that the 'time' column matches the expected times.
    np.testing.assert_array_equal(df["time"].values, expected_times)

    # Check that the 'temperature' values match.
    np.testing.assert_array_equal(df["temperature"].values, expected_temp)





def update_zarr_store(zarr_path: str, ds_update: xr.Dataset) -> None:
    """
    Update/append 'ds_update' into an existing Zarr store at 'zarr_path'.
    - Dims: 'time' and 'x'.
    - Possibly extends the 'time' dimension if new time coords go beyond existing range.
    - Uses region='auto' so xarray infers which slices to overwrite/append.
    """
    ds_update.to_zarr(
        zarr_path,
        mode="r+",        # read/write (store must already exist)
        region="auto"     # infer slice(s) from coords to overwrite or append
    )




@pytest.fixture
def sample_df():
    # Create a sample Polars DataFrame with multi-index columns: time_stamp and location,
    # plus two data columns: var1 and var2.
    location = [(1.,2.), (3., 4.0), (5., 6.0), (1., 3.)]
    loc_x, loc_y = zip(*location)
    loc_struct = pl.DataFrame(dict(x=loc_x, y=loc_y)).to_struct()
    df = pl.DataFrame({
        "time_stamp": [1, 2, 3, 4],
        "location": loc_struct,
        "sensor": ["A", "B", "C", "A"],
        "var1": [0.0, 0.0, 0.0, 0.0],
        "var2": [0, 0, 0, 0]
    })
    return df

class DummyLogger:
    def debug(self, *a, **k): pass
    def info(self, *a, **k): pass
    def warning(self, *a, **k): pass
    def error(self, *a, **k): pass

class TestPivotND:
    t = ['2021-03-01T23:00:00', '2021-03-02T22:00:00']
    lat_lon = [(50.0, 14.0), (51.0, 15.0)]

    def composed(self, vars):
        tuple_list = zip(*vars)
        hash_list = [hash(tuple(t)) for t in tuple_list]
        return np.array(hash_list, dtype=np.int64).tolist()

    def check_temp(self, ds, ref_mat):
        da_lat_lon = self.composed((ds['latitude'].values, ds['longitude'].values))
        np.testing.assert_array_equal( da_lat_lon, ds['lat_lon'].values)

        basemat = np.full_like(ref_mat, np.nan)
        ref_t = (np.array(self.t, dtype='datetime64[h]') - np.timedelta64(1, 'h')).tolist()  # CET to UTC
        ref_lat_lon = self.composed(zip(*self.lat_lon))
        ds_t_subset = [ref_t.index(v) for v in ds['time of year'].values]
        print(ref_lat_lon)
        ds_lat_lon_subset = [ref_lat_lon.index(v) for v in ds['lat_lon'].values]
        basemat[np.ix_(ds_t_subset, ds_lat_lon_subset)] = ds['temperature'].values
        np.testing.assert_allclose( basemat, ref_mat, equal_nan=True)

    def _run_case(self, case:Dict[str, np.ndarray], ref_mat ):
        df_all = pl.DataFrame(case)
        ds_all = zf.zarr_storage.pivot_nd(self.schema, df_all, self.logger)
        self.check_temp(ds_all, ref_mat)
        return ds_all

    def test_pivot_nd_weather(self):
        schema = zf.schema.deserialize(Path(inputs_dir/"schema_weather.yaml")).ds
        self.schema = schema
        self.logger = DummyLogger()

        t0, t1 = self.t
        (lat0, lon0), (lat1, lon1) = self.lat_lon


        # (a) all values valid
        case_all = {
            "timestamp": np.array([t0, t0, t1, t1]),
            "latitude": np.array([lat0, lat1, lat0, lat1]),
            "longitude": np.array([lon0, lon1, lon0, lon1]),
            "temp": np.array([0, 10, 50.0, 500]),
        }
        ref_all = np.array(
            [
                [0, 10],
                [50, 500],
            ],
            dtype=float,
        )
        self._run_case(case_all, ref_all + 273.15)

        temp_var = schema.VARS["temperature"]
        fill = temp_var.na_value

        # (b) NaN in variable (temperature) – that cell should stay at fill_value
        case_nan_var = {
            "timestamp": np.array([t0, t0, t1, t1]),
            "latitude": np.array([lat0, lat1, lat0, lat1]),
            "longitude": np.array([lon0, lon1, lon0, lon1]),
            "temp": np.array([273.0, np.nan, 275.0, 276.0]),
        }
        ref_nan_var = np.array(
            [
                [273.0, fill],
                [275.0, 276.0],
            ],
            dtype=float,
        )
        self._run_case(case_nan_var, ref_nan_var+ 273.15)

        # (c) NaN in coords – row with NaN coord is dropped; 999.0 must never appear
        case_nan_coord = {
            "timestamp": np.array([t0, t0, t1, t1]),
            "latitude": np.array([lat0, np.nan, lat0, lat1]),
            "longitude": np.array([lon0, lon1, lon0, lon1]),
            "temp": np.array([273.0, 999.0, 275.0, 276.0]),
        }
        ref_nan_coord = np.array(
            [
                [273.0, fill],  # row with NaN coord → no update, stays fill
                [275.0, 276.0],
            ],
            dtype=float,
        )
        ds_nan_coord = self._run_case(case_nan_coord, ref_nan_coord+ 273.15)

        # explicit extra check for case (c): 999.0 must not be present
        assert 999.0 not in ds_nan_coord["temperature"].values


# def test_pivot_nd():
#     # Create a sample Polars DataFrame with columns for a 3D multi-index.
#     df = pl.DataFrame({
#         "time": [1, 1, 1, 2, 2],
#         "loc": ["A", "A", "B", "A", "B"],
#         "sensor": ["X", "Y", "X", "X", "Y"],
#         "var": [10.0, 11.0, 12.0, 20.0, 21.0]
#     })
#     dims = ["time", "loc", "sensor"]
#
#     # Call pivot_nd to generate the N-d array and the coordinate mapping.
#     arr, unique_coords = pivot_nd(df, dims, "var", fill_value=np.nan)
#
#     # Expected unique coordinates:
#     # time: [1, 2]
#     # loc:  ["A", "B"]
#     # sensor: ["X", "Y"]
#     expected_coords = {
#         "time": np.array([1, 2]),
#         "loc": np.array(["A", "B"]),
#         "sensor": np.array(["X", "Y"])
#     }
#
#     # Check that unique_coords match.
#     for d in dims:
#         np.testing.assert_array_equal(unique_coords[d], expected_coords[d])
#
#     # The resulting array should have shape (2, 2, 2)
#     assert arr.shape == (2, 2, 2)
#
#     # Expected array construction:
#     # For time=1, loc="A", sensor="X": 10.0
#     # For time=1, loc="A", sensor="Y": 11.0
#     # For time=1, loc="B", sensor="X": 12.0
#     # For time=1, loc="B", sensor="Y": missing -> NaN
#     # For time=2, loc="A", sensor="X": 20.0
#     # For time=2, loc="A", sensor="Y": missing -> NaN
#     # For time=2, loc="B", sensor="X": missing -> NaN
#     # For time=2, loc="B", sensor="Y": 21.0
#     expected_arr = np.array([
#         [[10.0, 11.0],
#          [12.0, np.nan]],
#         [[20.0, np.nan],
#          [np.nan, 21.0]]
#     ])
#
#     np.testing.assert_allclose(arr, expected_arr, equal_nan=True)

@pytest.mark.skip
def test_update_dense():
    # Example YAML file content (as a string for illustration):
    schema, store, tree = aux_read_struc("schema_transport.yaml")
    assert '__structure__' in tree.dataset.attrs
    childs = [key for key, _ in tree._storage_group_paths()]
    assert childs == ["run_XYZ"]
    node = tree["run_XYZ"]

    ds_schema = node.schema
    assert len(ds_schema.COORDS) == 5
    assert len(ds_schema.VARS) == 8
    print("Coordinates:")
    for coord in ds_schema.COORDS:
        print(coord)
    print("\nQuantities:")
    for var in ds_schema.VARS:
        print(var)

    qmc = np.arange(8, dtype=np.int64)
    param_name = ["mesh_seed", "edz_seed", "source"]

    int_to_bits = lambda x: ((x >> np.arange(2, -1, -1)) & 1).astype(bool)
    A_sample = [int_to_bits(q) for q in qmc]
    node.update_dense(dict(qmc=qmc, param_name=param_name, A_sample=A_sample))
    # TODO:
    # First write does just partial coords initialization
    # Subsequent calls fail.

    # iid 0, qmc 0
    ## Parameters update
    params_1 = np.random.rand(8, 3)
    node.update_dense(dict(
        iid=[0],
        qmc=[0],
        param_name=param_name,
        param=params_1[0, None, None, :]
    ))
    ## Conc update
    time = np.array([1000, 2000])
    X = np.array([10.0, 20.0, 30.0])
    conc_1 = np.random.rand(8, 2, 3)  # shape (time, X, qmc)
    node.update_dense(dict(
        iid=[0],
        qmc=[0],
        time=time,
        X=X,
        conc=conc_1[0, None, None, :, :]
    ))

    # idd 0, qmc 1
    # update both
    node.update_dense(dict(
        iid=[0],
        qmc=[1],
        time=time,
        X=X,
        param_name=param_name,
        param= params_1[None, 1:2,  :],   # coords:[ "iid", "qmc", "param_name"]
        conc=conc_1[None, 1:2, :, :] # coords:  [ "iid", "qmc", "time", "X"]
    ))
    # idd 0, qmc 2 .. 8
    # update both
    node.update_dense(dict(
        iid=[0],
        qmc=[2, 3, 4, 5, 6, 7],
        time=time,
        X=X,
        param_name=param_name,
        param=params_1[None, 2:, :],
        conc=conc_1[None, 2:, :, :]
    ))
    assert '__structure__' in node.dataset.attrs

    root_group = zarr.open_group(store, path="", mode='r')
    sub_groups = [k for k, g in root_group.groups()]
    assert sub_groups == ["run_XYZ"]

    # Now, re-read the entire Zarr storage from scratch.
    new_tree = zf.Node.read_store(store)
    new_ds = new_tree["run_XYZ"].dataset

    #np.testing.assert_array_equal(new_ds["time of year"].values, ref_times)
    # !! Wrong order, not sorted
    # Check that the "lat" coordinate was updated to [10.0, 20.0, 30.0]
    #np.testing.assert_array_equal(new_ds["latitude"].values, [20.0, 20.0, 10.0])
    #np.testing.assert_array_equal(new_ds["longitude"].values, [20.0, 10.0, 10.0])
