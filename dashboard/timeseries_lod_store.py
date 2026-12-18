"""Persist M4 levels locally and read selected series over a time window."""

from collections.abc import Iterable, Sequence
from hashlib import sha256
from operator import index
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import zarr
from zarr.abc.store import Store

from dashboard.timeseries_lod import M4Level


FORMAT_VERSION = 1
CHUNK_SAMPLES = 1024
SERIES_DIMS = ("borehole", "depth")


def time_axis_digest(timestamps: pd.DatetimeIndex) -> str:
    """Identify the full UTC time axis with a platform-independent digest."""
    return sha256(timestamps.as_unit("ns").asi8.astype("<i8", copy=False)).hexdigest()


def write_lod_store(
    destination: Path,
    timestamps: pd.DatetimeIndex,
    values: np.ndarray,
    boreholes: Sequence[str],
    depths: Sequence[float],
    levels: Iterable[M4Level],
    *,
    source: str,
    bucket_origin: pd.Timestamp,
    nominal_interval: pd.Timedelta,
    reduction_factor: int = 4,
    point_budget: int = 1200,
    chunk_samples: int = CHUNK_SAMPLES,
) -> None:
    """Publish a complete store, with series ordered by borehole then depth.

    Values are a time-by-series array. Pass a credential-free source identifier.
    Timestamps are stored as UTC nanoseconds, interpreting naive times as UTC.
    The destination must be new. A failed write leaves it absent.
    """
    destination = Path(destination).absolute()
    if destination.exists():
        raise FileExistsError(destination)
    chunk_samples = index(chunk_samples)
    if chunk_samples <= 0:
        raise ValueError("Chunk size must be positive")
    series_shape = (len(boreholes), len(depths))
    if values.shape != (len(timestamps), series_shape[0] * series_shape[1]):
        raise ValueError("Values must have one row per timestamp and one column per borehole/depth pair")
    if timestamps.hasnans or not timestamps.is_monotonic_increasing:
        raise ValueError("Timestamps must be ascending and contain no NaT")
    ticks = timestamps.as_unit("ns").asi8

    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".lod-", dir=destination.parent) as temp:
        pending = Path(temp) / "store.zarr"
        root = zarr.open_group(store=pending, mode="w", zarr_format=3)
        names = root.create_array("borehole", shape=(len(boreholes),), dtype="str", dimension_names=("borehole",))
        names[:] = np.asarray(boreholes, dtype=str)
        root.create_array("depth", data=np.asarray(depths), dimension_names=("depth",))

        level_count = 0
        for level_count, level in enumerate(levels, start=1):
            group = root.create_group(f"lod_{level_count}")
            _write_level(group, level, ticks, values, series_shape, chunk_samples)

        root.attrs.update({
            "format_version": FORMAT_VERSION,
            "source": source,
            "source_shape": [len(ticks), *series_shape],
            "source_time_digest": time_axis_digest(timestamps),
            "source_start_ns": int(ticks[0]) if len(ticks) else None,
            "source_end_ns": int(ticks[-1]) if len(ticks) else None,
            "bucket_origin_ns": bucket_origin.value,
            "nominal_interval_ns": nominal_interval.value,
            "reduction_factor": reduction_factor,
            "point_budget": point_budget,
            "level_count": level_count,
            "complete": True,
        })
        if destination.exists():
            raise FileExistsError(destination)
        pending.rename(destination)


def _write_level(
    group: zarr.Group,
    level: M4Level,
    ticks: np.ndarray,
    values: np.ndarray,
    series_shape: tuple[int, int],
    chunk_samples: int,
) -> None:
    """Store each series in its own chunks and index those chunks by time."""
    if len(level.positions) != values.shape[1]:
        raise ValueError("LOD must have positions for each source series")
    sample_count = np.asarray([len(kept) for kept in level.positions], dtype=np.int64).reshape(series_shape)
    max_samples = int(sample_count.max(initial=0))
    max_chunks = (max_samples + chunk_samples - 1) // chunk_samples
    array_shape = (*series_shape, max_samples)
    array_chunks = (1, 1, chunk_samples)
    sample_dims = (*SERIES_DIMS, "sample")
    times = group.create_array(
        "time", shape=array_shape, chunks=array_chunks, dtype="int64", dimension_names=sample_dims
    )
    readings = group.create_array(
        "value", shape=array_shape, chunks=array_chunks, dtype=values.dtype, dimension_names=sample_dims
    )
    group.create_array("sample_count", data=sample_count, dimension_names=SERIES_DIMS)
    bounds = group.create_array(
        "chunk_bounds", shape=(*series_shape, max_chunks, 2), chunks=(1, 1, max(1, max_chunks), 2),
        dtype="int64", dimension_names=(*SERIES_DIMS, "chunk", "bound"),
    )
    for column, kept in enumerate(level.positions):
        if not len(kept):
            continue
        if kept[0] < 0 or kept[-1] >= len(ticks) or np.any(kept[1:] <= kept[:-1]):
            raise ValueError("LOD positions must be increasing original row numbers")
        borehole, depth = divmod(column, series_shape[1])
        kept_times = ticks[kept]
        times[borehole, depth, :len(kept)] = kept_times
        readings[borehole, depth, :len(kept)] = values[kept, column]
        first = kept_times[::chunk_samples]
        last = kept_times[np.minimum(np.arange(1, len(first) + 1) * chunk_samples, len(kept)) - 1]
        bounds[borehole, depth, :len(first), :] = np.column_stack((first, last))
    group.attrs.update({"bucket_duration_ns": level.bucket_duration.value, "budget_met": level.budget_met})


def open_lod_store(source: Path | Store) -> zarr.Group:
    """Open a published store read-only and check its format version."""
    root = zarr.open_group(store=source, mode="r", zarr_format=3)
    if root.attrs.get("complete") is not True:
        raise ValueError("LOD store is incomplete")
    if root.attrs.get("format_version") != FORMAT_VERSION:
        raise ValueError("Unsupported LOD store format version")
    return root


def read_lod_window(
    store: zarr.Group,
    level: int,
    borehole: int,
    depth: int,
    start: pd.Timestamp | str,
    end: pd.Timestamp | str,
) -> tuple[pd.DatetimeIndex, np.ndarray]:
    """Read one series over inclusive [start, end], returning UTC timestamps."""
    group = store[f"lod_{level}"]
    times, rows = locate_lod_window(group, borehole, depth, start, end)
    return times, group["value"][borehole, depth, rows]


def locate_lod_window(
    group: zarr.Group,
    borehole: int,
    depth: int,
    start: pd.Timestamp | str,
    end: pd.Timestamp | str,
    *,
    neighbors: bool = False,
    limit: int | None = None,
) -> tuple[pd.DatetimeIndex, slice] | None:
    """Find time rows before loading measurements, or return None for an oversized window."""
    start_ns, end_ns = pd.Timestamp(start).value, pd.Timestamp(end).value
    if start_ns == pd.NaT.value or end_ns == pd.NaT.value or start_ns > end_ns:
        raise ValueError("Window requires valid timestamps with start at or before end")
    times = group["time"]
    if not (0 <= borehole < times.shape[0] and 0 <= depth < times.shape[1]):
        raise IndexError("Invalid borehole or depth index")
    chunk_samples = times.chunks[-1]
    count = int(group["sample_count"][borehole, depth])
    chunk_count = (count + chunk_samples - 1) // chunk_samples
    bounds = group["chunk_bounds"][borehole, depth, :chunk_count, :]
    first_chunk = int(np.searchsorted(bounds[:, 1], start_ns, side="left"))
    last_chunk = int(np.searchsorted(bounds[:, 0], end_ns, side="right"))
    if limit is not None and (last_chunk - first_chunk - 2) * chunk_samples > limit:
        return None  # The complete interior chunks alone exceed the budget.

    first = min(count, first_chunk * chunk_samples)
    last = min(count, last_chunk * chunk_samples)
    if neighbors:
        first, last = max(0, first - 1), min(count, last + 1)
    ticks = times[borehole, depth, first:last]
    lo = int(np.searchsorted(ticks, start_ns, side="left"))
    hi = int(np.searchsorted(ticks, end_ns, side="right"))
    if limit is not None and hi - lo > limit:
        return None
    if neighbors:
        lo, hi = max(0, lo - 1), min(len(ticks), hi + 1)
    return pd.to_datetime(ticks[lo:hi], unit="ns", utc=True), slice(first + lo, first + hi)
