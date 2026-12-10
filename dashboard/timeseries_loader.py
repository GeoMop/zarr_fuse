"""Choose and read one resolution for the requested time-series window."""

from collections import defaultdict
from dataclasses import dataclass
from os import getenv
from pathlib import Path

import numpy as np
import pandas as pd
import zarr

from dashboard.data import LocalClient
from dashboard.timeseries_lod_store import locate_lod_window, open_lod_store, time_axis_digest


SeriesKey = tuple[int, int]
Traces = dict[SeriesKey, tuple[pd.DatetimeIndex, np.ndarray]]


def configured_lod_path(group: str, variable: str | None) -> Path | None:
    """Enable the new data path only for the configured Bukov rock-temperature store."""
    path = getenv("ZF_TIMESERIES_LOD_PATH")
    if path and group.strip("/") == "bukov" and variable == "rock_temp":
        return Path(path)
    return None


@dataclass(frozen=True)
class TimeseriesWindow:
    traces: Traces
    level: int = 0
    status: str = ""


class TimeseriesLoader:
    """Use raw values when bounded, otherwise consult a matching local LOD store."""

    def __init__(
        self, client: LocalClient, view: str, group: str, variable: str, path: Path,
        *, point_budget: int = 1200,
    ) -> None:
        self.client = client
        self.context = (view, group.strip("/"), variable)
        self.path = path
        self.point_budget = point_budget
        self._overview = None
        self._overview_checked = False

    def _open_matching_overview(self, dataset, fields, times: pd.DatetimeIndex) -> zarr.Group | None:
        if self._overview_checked:
            return self._overview
        self._overview_checked = True
        if not self.path.is_dir():
            return None
        try:
            overview = open_lod_store(self.path)
            attrs = overview.attrs
            names = dataset[fields.entity].values.astype(str)
            depths = dataset[fields.vertical].values
            if (
                attrs.get("source") == "/".join(filter(None, self.context))
                and attrs.get("source_shape") == [len(times), len(names), len(depths)]
                and attrs.get("source_time_digest") == time_axis_digest(times)
                and np.array_equal(overview["borehole"][:], names)
                and np.array_equal(overview["depth"][:], depths, equal_nan=True)
            ):
                self._overview = overview
        except (OSError, ValueError, KeyError, zarr.errors.GroupNotFoundError):
            return None
        return self._overview

    def read(
        self, start: pd.Timestamp, end: pd.Timestamp, series: tuple[SeriesKey, ...], *, raw_only: bool = False,
    ) -> TimeseriesWindow:
        """Return a visible window, plus neighboring LOD points for line continuity."""
        if not series:
            return TimeseriesWindow({})
        series = tuple(dict.fromkeys(series))
        start, end = pd.to_datetime([start, end], utc=True)
        if pd.isna(start) or pd.isna(end) or start > end:
            raise ValueError("Window requires valid timestamps with start at or before end")
        view, group, _ = self.context
        dataset, fields, times = self.client.get_timeseries_group(view, group)
        ticks = times.as_unit("ns").asi8
        count = np.searchsorted(ticks, end.value, side="right") - np.searchsorted(ticks, start.value)
        if count <= self.point_budget or raw_only:
            return TimeseriesWindow(self._read_raw(fields, start, end, series))

        overview = self._open_matching_overview(dataset, fields, times)
        if overview is None or not overview.attrs["level_count"]:
            return TimeseriesWindow({}, status="Overview unavailable. Zoom in for measurements.")
        try:
            return self._read_lod(overview, start, end, series)
        except (OSError, ValueError, KeyError, zarr.errors.GroupNotFoundError):
            return TimeseriesWindow({}, status="Overview unavailable. Zoom in for measurements.")

    def _read_lod(self, overview, start, end, series) -> TimeseriesWindow:
        coarsest = overview.attrs["level_count"]
        for level in range(1, coarsest + 1):
            group = overview[f"lod_{level}"]
            selections = {}
            for borehole, depth in series:
                window = locate_lod_window(
                    group, borehole, depth, start, end, neighbors=True, limit=self.point_budget,
                )
                if window is None:
                    break
                selections[borehole, depth] = window
            if len(selections) == len(series):
                status = ""
                break
        else:
            # Preserve genuine gaps when even the coarsest level exceeds the budget.
            selections = {
                (borehole, depth): locate_lod_window(group, borehole, depth, start, end, neighbors=True)
                for borehole, depth in series
            }
            status = "Overview exceeds point budget"
        values = group["value"]
        return TimeseriesWindow({
            (borehole, depth): (times, values[borehole, depth, rows])
            for (borehole, depth), (times, rows) in selections.items()
        }, level, status)

    def _read_raw(self, fields, start, end, series) -> Traces:
        view, group, variable = self.context
        by_borehole = defaultdict(dict)
        for borehole, depth in series:
            by_borehole[borehole][depth] = None
        traces = {}
        for borehole, selected in by_borehole.items():
            depths = tuple(selected)
            raw = self.client.get_timeseries_window_data(
                view, group, variable=variable, entity_index=borehole, depth_indices=depths, start=start, end=end,
            )
            times = pd.to_datetime(raw.indexes[fields.time], utc=True)
            values = raw.transpose(fields.time, fields.vertical).values
            traces.update({(borehole, depth): (times, values[:, i]) for i, depth in enumerate(depths)})
        return traces
