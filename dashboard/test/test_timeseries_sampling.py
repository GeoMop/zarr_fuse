from types import SimpleNamespace

import numpy as np
import pandas as pd

from dashboard.multi_time_views import fetch_registered_site_payload
from dashboard.timeseries_sampling import extrema_indices, merge_coverage, merge_timeseries_samples


def test_reduction_preserves_peaks_and_missing_runs():
    times = pd.Timestamp("2024-01-01") + pd.to_timedelta(
        [0, 1, 1, 3, 5, 6, 7, 10, 11], unit="s"
    )
    values = np.array([0, 12, -7, 0, np.nan, np.nan, 0, 5, 0])
    assert extrema_indices(times, values, 1).tolist() == [0, 1, 2, 3, 4, 6, 7, 8]


def test_exact_samples_replace_preview_duplicates_without_bridging_skipped_time():
    times = pd.date_range("2024-01-01", periods=9, freq="h")
    preview = [(times[[0, 1, 1]], np.array([2, 3, 4])), (times[[8]], np.array([9]))]
    exact = [
        ((times[1], times[3]), (times[[1, 1, 2, 3]], np.array([5, 6, 7, 0]))),
        ((times[3], times[4]), (times[[3, 4]], np.array([np.nan, 8]))),
    ]
    coverage = merge_coverage(((times[0], times[1]), (times[8], times[8])) + tuple(w for w, _ in exact))

    result_times, values = merge_timeseries_samples(preview, exact, coverage)

    assert coverage == ((times[0], times[4]), (times[8], times[8]))
    np.testing.assert_array_equal(result_times, times[[0, 1, 1, 2, 3, 4, 6, 8]])
    np.testing.assert_array_equal(values, [2, 5, 6, 7, np.nan, 8, np.nan, 9])


def test_static_site_metadata_does_not_register_a_time_series(setup_right, monkeypatch):
    ds, data, _, _ = setup_right
    ds = ds.assign(project_id=("entity", ["A", "B"]))
    monkeypatch.delenv("ZF_TIMESERIES_OVERVIEW_DIR", raising=False)
    monkeypatch.setattr(
        data.client, "_get_group", lambda *_: SimpleNamespace(dataset=ds)
    )

    assert fetch_registered_site_payload(data.client, "view", "/", "project_id", 0) is None
