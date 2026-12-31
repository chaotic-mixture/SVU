import pandas as pd

from validation.icati import calculate_icati, flat_svu, relative_to_icati


def sample_panel():
    dates = pd.date_range("2024-01-01", periods=6, freq="D")
    return pd.DataFrame(
        {
            "A": [1.0, 1.01, 1.02, 1.03, 1.04, 1.05],
            "B": [2.0, 2.02, 2.01, 2.04, 2.03, 2.06],
        },
        index=dates,
    )


def test_svu_display_line_is_flat_100():
    panel = sample_panel()
    icati = calculate_icati(panel, {"A": 0.5, "B": 0.5})
    svu = flat_svu(icati)
    assert (svu == 100.0).all()
    assert svu.name == "SVU"


def test_dynamic_index_is_named_icati_not_svu():
    panel = sample_panel()
    icati = calculate_icati(panel, {"A": 0.5, "B": 0.5})
    assert icati.name == "ICATI"
    assert icati.iloc[0] == 100.0
    relative = relative_to_icati(panel, icati)
    assert set(relative.columns) == {"A", "B"}


def test_relative_to_icati_avoids_intermediate_overflow():
    import numpy as np

    # A has a return of 10**350 (not individually representable). Its
    # equal-weight ICATI-relative curve is representable: 100 * 10**175.
    panel = pd.DataFrame({"A": [1e-250, 1e100], "B": [1., 1.]})
    index = calculate_icati(panel, {"A": 0.5, "B": 0.5})
    relative = relative_to_icati(panel, index)
    assert np.isfinite(relative.to_numpy()).all()
    assert (relative.iloc[0] == 100.).all()
    np.testing.assert_allclose(relative.iloc[1], [1e177, 1e-173], rtol=1e-12, atol=0.)


def test_relative_to_icati_rejects_unrepresentable_final_values():
    import pytest

    for prices in ([1e-250, 1e100], [1e100, 1e-250]):
        panel = pd.DataFrame({"A": prices, "B": [1., 1.]})
        index = calculate_icati(panel, {"A": 0., "B": 1.})
        with pytest.raises(ValueError, match="finite positive numeric range"):
            relative_to_icati(panel, index)


def test_relative_to_icati_preserves_normal_range_and_base():
    import numpy as np

    panel = sample_panel()
    index = calculate_icati(panel, {"A": 0.25, "B": 0.75}, base=73.)
    relative = relative_to_icati(panel, index, base=37.)
    expected = (panel / panel.iloc[0] * 37.).div(index / index.iloc[0], axis=0)
    np.testing.assert_allclose(relative, expected, rtol=1e-14, atol=0.)
    assert (relative.iloc[0] == 37.).all()
    assert relative.index.equals(panel.index)
    assert relative.columns.equals(panel.columns)


def test_relative_to_icati_maximum_float_neighbor():
    import math
    import sys

    import pytest

    base = sys.float_info.max
    index = pd.Series([1., 1.])
    flat = pd.DataFrame({"A": [1., 1.]})
    assert relative_to_icati(flat, index, base).iloc[1, 0] == base
    rising = pd.DataFrame({"A": [1., math.nextafter(1., math.inf)]})
    with pytest.raises(ValueError, match="finite positive numeric range"):
        relative_to_icati(rising, index, base)


def test_relative_to_icati_smallest_subnormal_neighbors():
    import math

    import pytest

    base = math.ulp(0.)
    index = pd.Series([1., 1.])
    # Tie at half the smallest positive float rounds to even (zero).
    for ratio in (math.nextafter(.5, 0.), .5):
        with pytest.raises(ValueError, match="finite positive numeric range"):
            relative_to_icati(pd.DataFrame({"A": [1., ratio]}), index, base)
    above = pd.DataFrame({"A": [1., math.nextafter(.5, 1.)]})
    assert relative_to_icati(above, index, base).iloc[1, 0] == base
