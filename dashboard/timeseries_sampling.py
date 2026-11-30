"""Reduce dense time-series traces for display."""

from itertools import pairwise

import numpy as np
import pandas as pd


def extrema_indices(
    times: pd.DatetimeIndex, values: np.ndarray, bins: int
) -> np.ndarray:
    """Keep first, last, min and max in each time bin within each finite run."""
    if len(values) <= bins or len(values) == 0:
        return np.arange(len(values))
    ticks = times.asi8
    bucket = np.searchsorted(np.linspace(ticks[0], ticks[-1], bins + 1)[1:-1], ticks)
    finite = np.isfinite(values)
    split = (finite[1:] != finite[:-1]) | (finite[1:] & (bucket[1:] != bucket[:-1]))
    edges = np.r_[0, np.flatnonzero(split) + 1, len(values)]
    keep = []
    for start, end in pairwise(edges):
        if finite[start]:
            segment = values[start:end]
            keep.extend(
                (start, start + segment.argmin(), start + segment.argmax(), end - 1)
            )
        else:
            keep.append(start)
    return np.unique(keep)
