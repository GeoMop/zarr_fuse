"""Generate a local rock_temp LOD store from a configured Zarr source."""

import argparse
import mmap
from collections import deque
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryFile
from time import perf_counter

import numpy as np
import pandas as pd
import xarray as xr

from dashboard.config import load_environment_from_config, resolve_schema_fields
from dashboard.data import LocalClient
from dashboard.timeseries_lod import iter_m4_levels
from dashboard.timeseries_lod_store import open_lod_store, write_lod_store


VARIABLE = "rock_temp"


def build_timeseries_lods(
    client: LocalClient,
    view: str,
    group: str,
    destination: Path,
    *,
    reduction_factor: int = 4,
    point_budget: int = 1200,
) -> None:
    """Read each source time block once and save only the coarsest overview level."""
    if destination.exists():
        raise FileExistsError(destination)
    fields = resolve_schema_fields(client._view_config(view).schema, group)
    if fields is None or fields.vertical is None:
        raise ValueError("The source must define time, borehole and depth fields")
    node = client._get_group(view, group)
    with xr.open_zarr(node.store, group=node.group_path.strip("/") or None, chunks=None, consolidated=False) as ds:
        timesteps = ds.indexes[fields.time]
        if not isinstance(timesteps, pd.DatetimeIndex) or timesteps.hasnans or not timesteps.is_monotonic_increasing:
            raise ValueError("The source needs an ascending datetime coordinate without NaT")
        deltas = np.diff(timesteps.as_unit("ns").asi8)
        widths, counts = np.unique(deltas[deltas > 0], return_counts=True)
        if not len(widths):
            raise ValueError("At least two distinct timestamps are needed to infer the source cadence")
        cadence = pd.Timedelta(int(widths[counts.argmax()]), unit="ns")
        array = ds[VARIABLE].transpose(fields.time, fields.entity, fields.vertical)
        stored_chunks = array.encoding["chunks"]
        # Encoding retains source dimension order after transpose.
        chunk_size = stored_chunks[ds[VARIABLE].dims.index(fields.time)]
        boreholes = ds[fields.entity].values.astype(str).tolist()
        depths = ds[fields.vertical].values.tolist()
        shape = (len(timesteps), len(boreholes) * len(depths))
        destination.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryFile(dir=destination.parent, prefix=".lod-source-") as temp:
            temp.truncate(array.dtype.itemsize * shape[0] * shape[1])
            with mmap.mmap(temp.fileno(), 0) as backing:
                values = np.ndarray(shape, dtype=array.dtype, buffer=backing)
                for start in range(0, len(timesteps), chunk_size):
                    stop = min(start + chunk_size, len(timesteps))
                    block = array.isel({fields.time: slice(start, stop)}).values
                    values[start:stop] = block.reshape(stop - start, shape[1])
                origin = timesteps[0]
                with closing(iter_m4_levels(
                    timesteps, values, cadence, origin, reduction_factor=reduction_factor, point_budget=point_budget,
                )) as levels:
                    source = "/".join(filter(None, (view, group.strip("/"), VARIABLE)))
                    coarsest = deque(levels, maxlen=1)
                    write_lod_store(
                        destination, timesteps, values, boreholes, depths, coarsest,
                        source=source, bucket_origin=origin, nominal_interval=cadence,
                        reduction_factor=reduction_factor, point_budget=point_budget,
                    )


def main() -> None:
    """Parse the configured source and report the generated store size."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("views_yaml", type=Path)
    parser.add_argument("view")
    parser.add_argument("group")
    parser.add_argument("--workdir", type=Path)
    args = parser.parse_args()
    workdir = args.workdir or args.views_yaml.resolve().parent.parent / "workdir"
    destination = workdir / "timeseries-overviews" / f"{VARIABLE}.zarr"
    load_environment_from_config(args.views_yaml)
    started = perf_counter()
    build_timeseries_lods(LocalClient(args.views_yaml), args.view, args.group, destination)
    store = open_lod_store(destination)
    for level in range(1, store.attrs["level_count"] + 1):
        group = store[f"lod_{level}"]
        samples = group["sample_count"][:]
        print(f"lod_{level}: {int(samples.sum())} retained rows, at most {int(samples.max())} per line")
    size = sum(path.stat().st_size for path in destination.rglob("*") if path.is_file())
    print(f"{destination}: {store.attrs['level_count']} levels, {size:,} bytes in {perf_counter() - started:.2f} s")


if __name__ == "__main__":
    main()
