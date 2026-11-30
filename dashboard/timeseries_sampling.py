"""Prepare time-series traces for display."""

from itertools import pairwise

import numpy as np
import pandas as pd


Bounds = tuple[pd.Timestamp, pd.Timestamp]
Trace = tuple[pd.DatetimeIndex, np.ndarray]


def merge_coverage(intervals: tuple[Bounds, ...]) -> tuple[Bounds, ...]:
    """Coalesce overlapping loaded intervals without spanning unloaded time."""
    merged: list[Bounds] = []
    for start, end in sorted(intervals):
        if merged and start - merged[-1][1] <= pd.Timedelta(1, unit="ns"):
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    return tuple(merged)


def merge_timeseries_samples(
    preview: list[Trace], exact: list[tuple[Bounds, Trace]], coverage: tuple[Bounds, ...]
) -> Trace:
    """Replace preview samples in exact windows and break lines between loaded intervals."""
    times, values = [], []
    replacements: list[Bounds] = []

    def keep_samples(trace: Trace) -> None:
        index, samples = trace
        if index.tz is not None:
            index = index.tz_convert("UTC").tz_localize(None)
        keep = np.ones(len(index), dtype=bool)
        for start, end in replacements:
            keep[index.searchsorted(start):index.searchsorted(end, side="right")] = False
        times.append(index[keep])
        values.append(samples[keep])

    for bounds, trace in reversed(exact):
        keep_samples(trace)
        replacements.append(bounds)
    for trace in preview:
        keep_samples(trace)

    # Midpoints are outside covered intervals, so no synthetic NaN replaces a real sample.
    gaps = [end + (start - end) / 2 for (_, end), (start, _) in pairwise(coverage)]
    if gaps:
        times.append(pd.DatetimeIndex(gaps))
        values.append(np.full((len(gaps), *values[0].shape[1:]), np.nan))
    index = times[0].append(times[1:])
    order = np.argsort(index.asi8, kind="stable")
    return index[order], np.concatenate(values)[order]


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
