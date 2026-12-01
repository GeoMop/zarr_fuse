from types import SimpleNamespace

import numpy as np
import pandas as pd

from dashboard.multi_time_views import fetch_registered_site_payload
from dashboard.timeseries_sampling import extrema_indices, join_timeseries_runs, merge_coverage


def test_reduction_preserves_peaks_and_missing_runs():
    times = pd.Timestamp("2024-01-01") + pd.to_timedelta(
        [0, 1, 1, 3, 5, 6, 7, 10, 11], unit="s"
    )
    values = np.array([0, 12, -7, 0, np.nan, np.nan, 0, 5, 0])
    assert extrema_indices(times, values, 1).tolist() == [0, 1, 2, 3, 4, 6, 7, 8]


def test_fixed_time_bins_reduce_batches_to_same_extrema_and_gaps_as_full_array():
    times = pd.date_range("2020-01-01", periods=10000, freq="h")
    values = np.sin(np.arange(len(times)) / 500)
    values[4999:5035] = np.nan
    values[3481] = 100
    values[7902] = -100
    bins = 250
    edges = np.linspace(times[0].value, times[-1].value, bins + 1)[1:-1]
    keep = []
    for offset in range(0, len(times), 500):
        part = slice(offset, offset + 500)
        keep.extend(offset + extrema_indices(times[part], values[part], bins, edges=edges))
    result = np.asarray(keep)[extrema_indices(times[keep], values[keep], bins, edges=edges)]
    expected = extrema_indices(times, values, bins, edges=edges)
    np.testing.assert_array_equal(result, expected)
    assert len(result) <= 4 * bins + 4
    assert {3481, 4999, 7902} <= set(result)


def test_join_loaded_runs_keeps_duplicates_and_real_missing_values():
    times = pd.date_range("2024-01-01", periods=9, freq="h")
    runs = [
        (times[[0, 1, 1, 2]], np.array([2, 3, 4, np.nan])),
        (times[[8]], np.array([9])),
    ]
    coverage = merge_coverage(((times[0], times[2]), (times[8], times[8])))

    result_times, values = join_timeseries_runs(runs, coverage)
    np.testing.assert_array_equal(result_times, times[[0, 1, 1, 2, 5, 8]])
    np.testing.assert_array_equal(values, [2, 3, 4, np.nan, np.nan, 9])


def test_static_site_metadata_does_not_register_a_time_series(setup_right, monkeypatch):
    ds, data, _, _ = setup_right
    ds = ds.assign(project_id=("entity", ["A", "B"]))
    monkeypatch.delenv("ZF_TIMESERIES_OVERVIEW_DIR", raising=False)
    monkeypatch.setattr(
        data.client, "_get_group", lambda *_: SimpleNamespace(dataset=ds)
    )

    assert fetch_registered_site_payload(data.client, "view", "/", "project_id", 0) is None
