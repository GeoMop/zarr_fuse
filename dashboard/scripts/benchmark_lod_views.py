"""Compare history, progressive preview, and LOD reads against the same source."""

import argparse
import subprocess
import sys
from pathlib import Path
from time import perf_counter
from types import ModuleType, SimpleNamespace

import numpy as np
import pandas as pd
from zarr.storage import LocalStore

from dashboard.config import load_environment_from_config
from dashboard.data import LocalClient
from dashboard.scripts.benchmark_timeseries import CountingStore
from dashboard.timeseries_loader import TimeseriesLoader


def progressive_client_class(ref: str):
    """Use the historical benchmark input without changing the checked-out branch."""
    source = subprocess.check_output([
        "git", "-c", f"safe.directory={Path.cwd().as_posix()}", "show", f"{ref}:dashboard/data.py",
    ], text=True, encoding="utf-8")
    module = ModuleType("_progressive_benchmark_data")
    sys.modules[module.__name__] = module
    exec(compile(source, f"{ref}:dashboard/data.py", "exec"), module.__dict__)
    return module.LocalClient


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("views_yaml", type=Path)
    parser.add_argument("view")
    parser.add_argument("group")
    parser.add_argument("lod_store", type=Path)
    parser.add_argument("--progressive-ref", default="origin/perf/timeseries-progressive-loading")
    args = parser.parse_args()
    load_environment_from_config(args.views_yaml)
    baseline = LocalClient(args.views_yaml)
    node = baseline._get_group(args.view, args.group)
    dataset, fields, times = baseline.get_timeseries_group(args.view, args.group)
    progressive_class = progressive_client_class(args.progressive_ref)
    measurement = "/".join(filter(None, (args.group.strip("/"), "rock_temp")))
    end = times[-1]
    scopes = {"full": (times[0], end), "month": (end - pd.Timedelta(days=30), end),
              "zoom": (end - pd.Timedelta(days=7), end)}

    def instrument(client, source):
        client._get_group = lambda *_: SimpleNamespace(
            dataset=dataset, store=source, group_path=node.group_path,
        )

    # Open coordinates through the counting store too, while the table reports measurement I/O only.
    import xarray as xr
    from dashboard import timeseries_loader

    print("selection,scope,method,cache,read_ms,raw_gets,raw_bytes,lod_gets,lod_bytes,returned_points")
    for selected in (((0, 0),), ((0, 0), (0, 1), (1, 0), (1, 1))):
        sites = {entity: tuple(depth for site, depth in selected if site == entity) for entity, _ in selected}
        for scope, (start, stop) in scopes.items():
            for mode in ("history", "progressive", "lod"):
                counted = CountingStore(node.store.with_read_only(True))
                lod_counted = CountingStore(LocalStore(args.lod_store, read_only=True))
                client = (progressive_class if mode == "progressive" else LocalClient)(args.views_yaml)
                with xr.open_zarr(counted, group=node.group_path, consolidated=False) as counted_ds:
                    dataset = counted_ds
                    instrument(client, counted)
                    loader = TimeseriesLoader(client, args.view, args.group, "rock_temp", args.lod_store)
                    normal_open = timeseries_loader.open_lod_store
                    timeseries_loader.open_lod_store = lambda _: normal_open(lod_counted)
                    try:
                        for cache in ("cold", "repeat"):
                            counted.reads.clear()
                            lod_counted.reads.clear()
                            begin = perf_counter()
                            if mode == "history":
                                points = 0
                                for entity, depths in sites.items():
                                    result = client.get_timeseries_data(
                                        args.view, args.group, 0., 0., variable="rock_temp", entity_index=entity,
                                    )
                                    index = pd.DatetimeIndex(result["times"])
                                    visible = np.count_nonzero((index >= start) & (index <= stop))
                                    points += visible * len(depths)
                            elif mode == "progressive" and scope == "full":
                                parts, _, _, _ = client.get_timeseries_preview(
                                    args.view, args.group, variable="rock_temp", start=start, end=stop, sites=sites,
                                )
                                points = sum(part.size for runs in parts.values() for part in runs)
                            elif mode == "progressive":
                                points = sum(client.get_timeseries_window_data(
                                    args.view, args.group, variable="rock_temp", entity_index=entity,
                                    depth_indices=depths, start=start, end=stop,
                                ).size for entity, depths in sites.items())
                            else:
                                result = loader.read(start, stop, selected)
                                if not result.traces:
                                    raise RuntimeError(result.status)
                                points = sum(len(values) for _, values in result.traces.values())
                            elapsed = (perf_counter() - begin) * 1000
                            gets, size = counted.chunk_reads(measurement)
                            lod_reads = [(key, size) for key, size in lod_counted.reads if "/c/" in key]
                            lod_bytes = sum(size for _, size in lod_reads)
                            print(f"{len(selected)},{scope},{mode},{cache},{elapsed:.2f},{gets},{size},"
                                  f"{len(lod_reads)},{lod_bytes},{points}", flush=True)
                    finally:
                        timeseries_loader.open_lod_store = normal_open
                        lod_counted.close()


if __name__ == "__main__":
    main()
