import numpy as np
import pandas as pd
import pytest

from dashboard import timeseries_lod
from dashboard.timeseries_lod import iter_m4_levels
from dashboard.timeseries_m4 import m4_indices


ORIGIN = pd.Timestamp("2024-01-01T00:02:00Z")
CADENCE = pd.Timedelta(minutes=1)


def test_coarser_levels_use_only_points_retained_by_finer_levels(monkeypatch):
    timestamps = pd.date_range(ORIGIN, periods=64, freq=CADENCE)
    first = np.tile([5, 1, 7, 3], 16)
    second = np.tile([1, 5, 3, 7], 16)
    values = np.column_stack((first, second))
    input_sizes = []

    def track_input(times, series, width, origin):
        input_sizes.append(len(times))
        return m4_indices(times, series, width, origin)

    monkeypatch.setattr(timeseries_lod, "m4_indices", track_input)
    levels = list(iter_m4_levels(timestamps, values, CADENCE, ORIGIN, point_budget=4))

    assert [level.bucket_duration for level in levels] == [16 * CADENCE, 64 * CADENCE]
    assert input_sizes == [64, 64, 16, 12]
    assert [level.budget_met for level in levels] == [False, True]
    np.testing.assert_array_equal(levels[-1].positions[0], [0, 1, 2, 63])
    np.testing.assert_array_equal(levels[-1].positions[1], [0, 3, 63])


def test_hierarchical_selection_matches_direct_m4_with_ties_and_gaps():
    offsets = np.r_[np.arange(-5, 66), 65, np.arange(66, 263)]
    offsets = offsets[~np.isin(offsets, [20, 33, 225])]
    timestamps = ORIGIN + pd.to_timedelta(offsets, unit="min")
    values = np.column_stack((offsets % 7, offsets % 4, np.full(len(offsets), np.nan)))
    values[(offsets >= 13) & (offsets <= 31), 0] = np.nan
    values[(offsets >= 60) & (offsets <= 71), 1] = np.nan

    levels = list(iter_m4_levels(timestamps, values, CADENCE, ORIGIN, point_budget=12))

    assert len(levels) >= 3
    for level in levels:
        for series, positions in zip(values.T, level.positions, strict=True):
            expected = m4_indices(timestamps, series, level.bucket_duration, ORIGIN)
            np.testing.assert_array_equal(positions, expected)
    assert levels[-1].budget_met


def test_yielded_positions_cannot_be_changed_before_building_the_next_level():
    timestamps = pd.date_range(ORIGIN, periods=64, freq=CADENCE)
    values = np.tile([5, 1, 7, 3], 16).reshape(-1, 1)
    levels = iter_m4_levels(timestamps, values, CADENCE, ORIGIN, point_budget=4)

    first = next(levels)
    with pytest.raises(ValueError, match="read-only"):
        first.positions[0][0] = 63

    second = next(levels)
    np.testing.assert_array_equal(second.positions[0], [0, 1, 2, 63])
    assert not second.positions[0].flags.writeable


def test_stops_when_preserving_gaps_prevents_meeting_budget():
    timestamps = pd.date_range(ORIGIN, periods=21, freq=CADENCE)
    values = np.ones((21, 1))
    values[1::2] = np.nan

    levels = list(iter_m4_levels(timestamps, values, CADENCE, ORIGIN, point_budget=4))

    assert [level.bucket_duration for level in levels] == [16 * CADENCE, 64 * CADENCE]
    assert not levels[-1].budget_met
    np.testing.assert_array_equal(levels[-1].positions[0], np.arange(21))


def test_stops_when_origin_permanently_separates_two_groups():
    timestamps = ORIGIN + pd.to_timedelta([-2, -1, 0, 1], unit="min")

    levels = list(iter_m4_levels(timestamps, np.ones((4, 1)), CADENCE, ORIGIN, point_budget=1))

    assert len(levels) == 1
    assert not levels[-1].budget_met


@pytest.mark.parametrize("shape", [(0, 2), (2, 2), (8, 0)])
def test_no_levels_needed_when_raw_fits_or_has_no_series(shape):
    timestamps = pd.date_range(ORIGIN, periods=shape[0], freq=CADENCE)

    assert list(iter_m4_levels(timestamps, np.zeros(shape), CADENCE, ORIGIN, point_budget=2)) == []


def test_reduction_factor_changes_bucket_widths():
    timestamps = pd.date_range(ORIGIN, periods=64, freq=CADENCE)
    values = (np.arange(64) % 5).reshape(-1, 1)

    levels = list(iter_m4_levels(timestamps, values, CADENCE, ORIGIN, reduction_factor=2, point_budget=4))

    assert [level.bucket_duration for level in levels] == [8 * CADENCE, 16 * CADENCE, 32 * CADENCE, 64 * CADENCE]


@pytest.mark.parametrize(("kwargs", "error"), [({"reduction_factor": 1}, "factor"), ({"point_budget": 0}, "budget")])
def test_rejects_settings_that_prevent_valid_reduction(kwargs, error):
    timestamps = pd.date_range(ORIGIN, periods=2, freq=CADENCE)

    with pytest.raises(ValueError, match=error):
        list(iter_m4_levels(timestamps, np.ones((2, 1)), CADENCE, ORIGIN, **kwargs))
