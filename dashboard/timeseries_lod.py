"""Build aligned levels of detail from already loaded time-series arrays."""

from collections.abc import Iterator
from dataclasses import dataclass
from operator import index

import numpy as np
import pandas as pd

from dashboard.timeseries_m4 import m4_indices


@dataclass(frozen=True)
class M4Level:
    """One bucket width and read-only original row positions for each series."""

    bucket_duration: pd.Timedelta
    positions: tuple[np.ndarray, ...]
    budget_met: bool


def iter_m4_levels(
    timestamps: pd.DatetimeIndex,
    values: np.ndarray,
    nominal_interval: pd.Timedelta,
    bucket_origin: pd.Timestamp,
    *,
    reduction_factor: int = 4,
    point_budget: int = 1200,
) -> Iterator[M4Level]:
    """Yield progressively coarser M4 levels for columns of a time-by-series array.

    All levels share the supplied origin. The first bucket is four times the
    nominal interval times the reduction factor. Each later width grows by
    that factor and uses only the rows retained at the previous level.

    The budget counts retained rows, including gap markers, per series. Yield
    no levels if the raw data already fits. If enlarging the buckets can no
    longer merge any of them, stop even if the last level exceeds the budget.
    """
    reduction_factor, point_budget = index(reduction_factor), index(point_budget)
    if reduction_factor < 2:
        raise ValueError("Reduction factor must be at least 2")
    if point_budget < 1:
        raise ValueError("Point budget must be positive")
    if values.ndim != 2 or len(values) != len(timestamps):
        raise ValueError("Values must be a time-by-series array with one row per timestamp")
    if timestamps.hasnans or not timestamps.is_monotonic_increasing:
        raise ValueError("Timestamps must be ascending and contain no NaT")
    if pd.isna(nominal_interval) or nominal_interval <= pd.Timedelta(0):
        raise ValueError("Nominal interval must be positive")
    if pd.isna(bucket_origin):
        raise ValueError("Bucket origin cannot be NaT")
    if len(timestamps) <= point_budget or values.shape[1] == 0:
        return

    # Once the full time span fits in the buckets immediately around the origin,
    # wider buckets cannot merge any more groups. The origin remains a boundary.
    origin_ns = bucket_origin.value
    final_width_ns = max(origin_ns - timestamps[0].value, timestamps[-1].value - origin_ns + 1)
    width = nominal_interval * (4 * reduction_factor)
    previous = None
    while True:
        if previous is None:
            positions = tuple(m4_indices(timestamps, series, width, bucket_origin) for series in values.T)
        else:
            positions = tuple(
                kept[m4_indices(timestamps[kept], series[kept], width, bucket_origin)]
                for kept, series in zip(previous, values.T, strict=True)
            )
        budget_met = all(len(kept) <= point_budget for kept in positions)
        for kept in positions:
            kept.setflags(write=False)
        yield M4Level(width, positions, budget_met)
        if budget_met or width.value >= final_width_ns:
            return
        previous = positions
        width *= reduction_factor
