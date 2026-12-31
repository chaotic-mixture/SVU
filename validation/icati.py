"""SVU/ICATI 命名分离：固定标准单位与动态共同趋势指数。"""
from __future__ import annotations
from fractions import Fraction

import numpy as np
import pandas as pd
from validation.baseline import calculate_index, validate_panel

def flat_svu(index: pd.Series, base: float = 100.0) -> pd.Series:
    """固定 SVU 显示基线。"""
    return pd.Series(base, index=index.index, name="SVU")

def calculate_icati(panel: pd.DataFrame, weights: dict[str, float], base: float = 100.0) -> pd.Series:
    """计算动态 ICATI，不将结果命名为 SVU。"""
    result = calculate_index(panel, weights, base=base)
    result.name = "ICATI"
    return result

def relative_to_icati(panel: pd.DataFrame, icati: pd.Series, base: float = 100.0) -> pd.DataFrame:
    """将资产曲线转换为相对 ICATI 的固定 SVU 坐标。"""
    validate_panel(panel, base)
    if not panel.index.equals(icati.index) or not np.isfinite(icati).all() or (icati <= 0).any():
        raise ValueError("ICATI must be finite, positive and aligned with the panel")
    # Subtract the denominator's log return before exponentiating. A finite
    # Asset/ICATI ratio may otherwise overflow in either intermediate ratio.
    log_prices = np.log(panel.to_numpy(dtype=float))
    log_index = np.log(icati.to_numpy(dtype=float))
    log_relative = ((log_prices - log_prices[0])
                    - (log_index - log_index[0])[:, None] + np.log(base))
    with np.errstate(over="ignore", under="ignore"):
        values = np.exp(log_relative)
    # Logarithms can collapse adjacent floats at the overflow and subnormal
    # boundaries. Round the exact binary64 input ratio once for those cells;
    # keep the ordinary range vectorized. The margins include both edges.
    edge = (log_relative > 709.) | (log_relative < -708.)
    if edge.any():
        prices = panel.to_numpy(dtype=float)
        levels = icati.to_numpy(dtype=float)
        scale = Fraction(float(base)) * Fraction(float(levels[0]))
        for i, j in zip(*np.nonzero(edge)):
            exact = (scale * Fraction(float(prices[i, j]))
                     / Fraction(float(prices[0, j])) / Fraction(float(levels[i])))
            try:
                values[i, j] = float(exact)
            except OverflowError as exc:
                raise ValueError("relative ICATI values exceed finite positive numeric range") from exc
    if not np.isfinite(values).all() or (values <= 0).any():
        raise ValueError("relative ICATI values exceed finite positive numeric range")
    values[0] = base
    return pd.DataFrame(values, index=panel.index, columns=panel.columns)
