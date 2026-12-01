import pandas as pd
import pytest

from dashboard.multi_time_views import _visible_time_range


@pytest.mark.parametrize(
    ("reported", "expected"),
    [
        (("2024-01-01", "2024-01-03"), ("2024-01-02", "2024-01-03")),
        (("2024-01-03", "2024-01-05"), ("2024-01-03", "2024-01-04")),
        ((1704240000000, 1704326400000), ("2024-01-03", "2024-01-04")),
        (("2024-01-01", "2024-01-02"), None),
        ((pd.NaT, "2024-01-03"), None),
        (("invalid", "2024-01-03"), None),
        (None, None),
    ],
)
def test_visible_time_range(reported, expected):
    bounds = pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-04")
    assert _visible_time_range(reported, bounds) == (tuple(map(pd.Timestamp, expected)) if expected else None)
