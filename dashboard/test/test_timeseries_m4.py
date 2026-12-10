import numpy as np
import pandas as pd
import pytest

from dashboard.timeseries_m4 import m4_indices


ORIGIN = pd.Timestamp("2024-01-01T00:02:00Z")
BUCKET = pd.Timedelta(minutes=10)


@pytest.mark.parametrize(
    ("minute_offsets", "values", "expected"),
    [
        (range(10), [4, 5, 9, 3, 5, -2, 0, 4, 5, 6], [0, 2, 5, 9]),
        ([-3, -2, -1, 0, 2, 39, 40, 41], [3, 3, 3, 9, 2, 6, 8, 8], [0, 2, 3, 4, 5, 6, 7]),
        ([0, 0, 0, 0, 0, 1, 2], [4, -2, -2, 9, 9, 2, 3], [0, 1, 3, 6]),
        (range(5), [7, 7, 7, 7, 7], [0, 4]),
        ([], [], []),
    ],
    ids=["extrema", "irregular-empty-partial-buckets", "duplicate-times-tied-extrema", "constant", "empty"],
)
def test_keeps_original_positions_in_time_order(minute_offsets, values, expected):
    timestamps = ORIGIN + pd.to_timedelta(minute_offsets, unit="min")

    selected = m4_indices(timestamps, np.asarray(values), BUCKET, ORIGIN)

    np.testing.assert_array_equal(selected, expected)
    assert np.issubdtype(selected.dtype, np.integer)


def test_keeps_one_gap_marker_across_bucket_boundaries():
    timestamps = ORIGIN + pd.to_timedelta([0, 1, 2, 3, 8, 10, 11, 12, 13, 14, 15, 16, 17], unit="min")
    values = np.array([3, 8, -2, 4, np.nan, np.nan, np.inf, 6, 2, 9, 4, -np.inf, np.nan])

    selected = m4_indices(timestamps, values, BUCKET, ORIGIN)

    np.testing.assert_array_equal(selected, [0, 1, 2, 3, 4, 7, 8, 9, 10, 11])
    np.testing.assert_array_equal(np.isfinite(values[selected]), [1, 1, 1, 1, 0, 1, 1, 1, 1, 0])


def test_all_missing_series_keeps_only_the_start_of_the_gap():
    timestamps = pd.date_range(ORIGIN, periods=3, freq="h")

    selected = m4_indices(timestamps, np.full(3, np.nan), BUCKET, ORIGIN)

    np.testing.assert_array_equal(selected, [0])


def test_keeps_extrema_on_both_sides_of_a_gap_in_the_same_bucket():
    timestamps = pd.date_range(ORIGIN, periods=9, freq="min")
    values = np.array([4, 9, -5, 6, np.nan, 3, 5, 2, 4])

    selected = m4_indices(timestamps, values, BUCKET, ORIGIN)

    np.testing.assert_array_equal(selected, np.arange(9))


def test_bucket_alignment_uses_exact_timestamps():
    origin = ORIGIN + pd.Timedelta(1, unit="ns")
    timestamps = origin + pd.to_timedelta([-3, -2, -1, 0, 1, 2], unit="ns")

    selected = m4_indices(timestamps, np.ones(6), pd.Timedelta(3, unit="ns"), origin.tz_convert("Europe/Prague"))

    np.testing.assert_array_equal(selected, [0, 2, 3, 5])


@pytest.mark.parametrize("timestamps", [pd.DatetimeIndex([pd.NaT]), pd.date_range(ORIGIN, periods=2)[::-1]])
def test_rejects_missing_or_unsorted_timestamps(timestamps):
    with pytest.raises(ValueError, match="ascending.*NaT"):
        m4_indices(timestamps, np.ones(len(timestamps)), BUCKET, ORIGIN)


@pytest.mark.parametrize("duration", [pd.Timedelta(0), -BUCKET, pd.NaT])
def test_rejects_invalid_bucket_duration(duration):
    with pytest.raises(ValueError, match="duration must be positive"):
        m4_indices(pd.DatetimeIndex([ORIGIN]), np.ones(1), duration, ORIGIN)


@pytest.mark.parametrize("values", [np.ones(2), np.ones((1, 1))])
def test_requires_one_value_per_timestamp(values):
    with pytest.raises(ValueError, match="one-dimensional.*one value per timestamp"):
        m4_indices(pd.DatetimeIndex([ORIGIN]), values, BUCKET, ORIGIN)


def test_rejects_missing_bucket_origin():
    with pytest.raises(ValueError, match="origin cannot be NaT"):
        m4_indices(pd.DatetimeIndex([ORIGIN]), np.ones(1), BUCKET, pd.NaT)
