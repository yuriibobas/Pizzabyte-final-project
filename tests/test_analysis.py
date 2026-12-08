"""Статистичні і візуальні допоміжні функції аналізу."""
import numpy as np


def test_boot_ci_covers_median():
    from citibike.eda import boot_ci
    x = np.random.default_rng(0).exponential(10, 5000)
    lo, hi = boot_ci(x)
    assert lo < np.median(x) < hi


def test_boot_ci_diff_sign():
    from citibike.eda import boot_ci_diff
    rng = np.random.default_rng(1)
    lo, hi = boot_ci_diff(rng.normal(12, 3, 3000), rng.normal(8, 3, 3000))
    assert 3 < lo < hi < 5


def test_class_colors_bins_and_counts():
    from citibike.spatial import DEMAND_BINS, class_colors
    colors, stops = class_colors([0, 5, 10, 30, 500, 1000], DEMAND_BINS)
    assert len(colors) == 6 and len(stops) == len(DEMAND_BINS) - 1
    assert colors[0] == colors[1] != colors[2]                  # 0 і 5 в одному класі, 10 уже в наступному
    assert stops[-1][1].startswith("400 і більше") and stops[-1][1].endswith("2")


def test_to_hex_roundtrip():
    import h3
    from citibike.spatial import to_hex
    cell = h3.latlng_to_cell(40.758, -73.985, 9)
    assert to_hex(h3.str_to_int(cell)) == cell


def test_display_fallback_prints(capsys):
    import pandas as pd
    from citibike._runtime import display
    display(pd.DataFrame({"a": [1]}))
    assert "a" in capsys.readouterr().out
