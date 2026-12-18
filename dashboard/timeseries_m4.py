"""Select original measurements for fixed-duration M4 time buckets."""

from itertools import pairwise

import numpy as np
import pandas as pd


def m4_indices(
    timestamps: pd.DatetimeIndex,   # When each reading was taken.
    values: np.ndarray,             # One reading per timestamp, in the same order.
    bucket_duration: pd.Timedelta,  # How long each bucket is, for example 10 minutes.
    bucket_origin: pd.Timestamp,    # The reference time that aligns all bucket boundaries.
) -> np.ndarray:                    # Original row positions to keep, for example [0, 2, 4].
    """Return original positions in chronological order, including gap markers.

    Buckets are left-inclusive and right-exclusive, aligned to bucket_origin.
    Timestamps must be ascending and may repeat. Naive times are treated as UTC.
    For each finite run within a bucket, keep first, minimum, maximum and last.
    Tied extrema use the earliest position. A contiguous run of non-finite
    values keeps its first position as a gap marker, even across bucket edges.
    Empty buckets generate no markers because source timestamps may be irregular.
    """
    if values.ndim != 1 or len(values) != len(timestamps):
        raise ValueError("Measurements must be one-dimensional with one value per timestamp")
    if timestamps.hasnans or not timestamps.is_monotonic_increasing:
        raise ValueError("Timestamps must be ascending and contain no NaT")
    if pd.isna(bucket_duration) or bucket_duration <= pd.Timedelta(0):
        raise ValueError("Bucket duration must be positive")
    if pd.isna(bucket_origin):
        raise ValueError("Bucket origin cannot be NaT")
    if not len(values):
        return np.empty(0, dtype=np.intp)

    width = bucket_duration.value
    bucket, offset = np.divmod(timestamps.as_unit("ns").asi8, width)
    # Shift the bucket boundaries to the origin without subtracting large timestamps.
    bucket -= offset < bucket_origin.value % width
    finite = np.isfinite(values)
    split = (finite[1:] != finite[:-1]) | (finite[1:] & (bucket[1:] != bucket[:-1]))
    boundaries = np.r_[0, np.flatnonzero(split) + 1, len(values)]

    selected = []
    for start, stop in pairwise(boundaries):
        selected.append(start)
        if finite[start]:
            run = values[start:stop]
            selected.extend((start + run.argmin(), start + run.argmax(), stop - 1))
    return np.unique(selected)
