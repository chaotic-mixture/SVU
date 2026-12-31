from validation.window_rebase import rebase_display, slice_panel


def _panel():
    import pandas as pd

    idx = pd.date_range("2020-01-01", periods=10, freq="D")
    return pd.DataFrame(
        {
            "A": [1.0, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8, 1.9],
            "B": [2.0, 2.0, 2.1, 2.2, 2.1, 2.3, 2.4, 2.3, 2.5, 2.6],
        },
        index=idx,
    )


def test_window_start_rebases_to_100():
    panel = _panel()
    groups = {"g1": ["A"], "g2": ["B"]}
    window = slice_panel(panel, "2020-01-04", "2020-01-08")
    display = rebase_display(window, groups)
    assert display.index.min().strftime("%Y-%m-%d") == "2020-01-04"
    assert display.index.max().strftime("%Y-%m-%d") == "2020-01-08"
    assert abs(display["SVU"].iloc[0] - 100.0) < 1e-9
    assert (display["SVU"] == 100.0).all()
    assert abs(display["ICATI-CB"].iloc[0] - 100.0) < 1e-9
    assert abs(display["A"].iloc[0] - 100.0) < 1e-9
    assert abs(display["B"].iloc[0] - 100.0) < 1e-9


def test_later_window_is_not_the_full_sample_path():
    panel = _panel()
    groups = {"g1": ["A"], "g2": ["B"]}
    full = rebase_display(panel, groups)
    later = rebase_display(slice_panel(panel, "2020-01-06", "2020-01-10"), groups)
    assert abs(later["A"].iloc[0] - 100.0) < 1e-9
    assert abs(full.loc["2020-01-06", "A"] - 100.0) > 1.0


def test_unequal_category_sizes_after_incomplete_window_start():
    import math

    import pandas as pd

    panel = pd.DataFrame(
        {"A": [9, 2, 2], "B": [None, 3, 3], "C": [64, 1, 64]},
        index=pd.date_range("2020-01-01", periods=3),
    )
    window = slice_panel(panel, "2020-01-01", "2020-01-03")
    assert window.index.equals(panel.index[1:])
    display = rebase_display(window, {"pair": ["A", "B"], "solo": ["C"]})

    # Only C changes. Its category weight is 1/2, entity weight 1/3.
    # Thus the denominator grows by sqrt(64) = 8, the equal basket by 4.
    expected = {
        "SVU": 100, "ICATI-CB": 100, "ICATI-EW": 50, "USD": 12.5,
        "A": 12.5, "B": 12.5, "C": 800,
        "pair baseline": 12.5, "solo baseline": 800,
    }
    for column, final in expected.items():
        assert math.isclose(display[column].iloc[0], 100, rel_tol=1e-12)
        assert math.isclose(display[column].iloc[-1], final, rel_tol=1e-12)


def test_common_quote_shock_changes_only_the_external_usd_reference():
    import pandas as pd

    panel = _panel().assign(C=[3, 2, 1, 4, 2, 6, 9, 5, 1, 8])
    groups = {"pair": ["A", "B"], "solo": ["C"]}
    scale = pd.Series([2, 4, 1, 2, 8, 4, 2, 1, 8, 2], index=panel.index)
    base = rebase_display(panel, groups)
    shocked = rebase_display(panel.mul(scale, axis=0), groups)

    # Both baskets and every asset acquire the same date-specific factor.
    # USD is outside the basket: its numerator stays fixed, not rescaled.
    expected = base.copy()
    expected["USD"] *= scale.iloc[0] / scale
    pd.testing.assert_frame_equal(shocked, expected, check_exact=False, rtol=1e-12, atol=1e-12)


def test_nested_window_preserves_relative_paths_across_missing_dates():
    import pandas as pd

    panel = _panel().assign(C=[3, 2, 1, None, 2, 6, None, 5, 1, 8])
    groups = {"pair": ["A", "B"], "solo": ["C"]}
    full = rebase_display(panel.dropna(), groups)
    window = slice_panel(panel, "2020-01-04", "2020-01-09")
    assert window.index.equals(panel.index[[4, 5, 7, 8]])

    # Fixed basket: changing the origin rescales each displayed series
    # by a constant, even when the requested start is incomplete.
    overlap = full.loc[window.index]
    expected = overlap.div(overlap.iloc[0], axis="columns") * 100
    actual = rebase_display(window, groups)
    pd.testing.assert_frame_equal(actual, expected, check_exact=False, rtol=1e-12, atol=1e-12)
