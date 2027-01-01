from pathlib import Path

import pandas as pd

from validation.build_daily_dashboard import load_panel


def test_daily_dashboard_template_has_window_slider_and_zh_controls():
    text = (Path(__file__).resolve().parents[1] / "validation" / "dashboard_daily.html").read_text(encoding="utf-8")
    assert "startSlider" in text
    assert "endSlider" in text
    assert "niceTicks" in text
    assert "thin(" in text
    assert "画法 041" in text
    assert "chainLevel" in text
    assert "plotIndices" in text
    assert "在场重标" in text
    assert "timeTicks" in text
    assert "onPlotMove" in text
    assert "calcAssets" in text
    assert "全部货币" in text
    assert "恢复默认" in text
    assert "axisAssets" in text
    assert "所选全部历史" in text


def test_panel_keeps_history_before_common_basket():
    db = Path(__file__).resolve().parents[1] / "svu.db"
    if not db.exists():
        import pytest

        pytest.skip("svu.db is private and not shipped")
    panel, groups, control = load_panel()
    assert "NIKKEI225" in panel.columns
    assert "GOLD_LBMA_PM_USD_OZ" in panel.columns
    assert "NASDAQ" in panel.columns
    assert panel.index.min() < pd.Timestamp("2016-01-01")
    assert panel["NIKKEI225"].first_valid_index() < pd.Timestamp("2016-01-01")
    assert panel.isna().any().any()
    assert set(groups) == {"currency", "energy", "monetary_hedge", "equity_index"}
    assert "SP500" not in (control.get("equity_index") or [])
    assert "DJIA" not in (control.get("equity_index") or [])


def test_basket_revision_label_tracks_source_and_language():
    """Exercise the actual offline renderer, not just the presence of both strings."""
    import shutil
    import subprocess

    import pytest

    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js is needed to execute the report UI")
    ui = Path(__file__).resolve().parents[1] / "validation" / "report_ui.js"
    script = """
const assert = require('node:assert/strict');
const note = {};
const document = {documentElement: {}, getElementById: id => {
  assert.equal(id, 'basketRevision');
  return note;
}};
const DATA = {basket_revision: {id: 'test'}};
""" + ui.read_text(encoding="utf-8") + """
for (const simulated of [false, true]) {
  if (simulated) DATA.source_kind = 'SIMULATED';
  language = 'en';
  showBasketRevision();
  assert.equal(note.textContent, simulated
    ? 'test · Simulated observations only · No live quotes'
    : 'test · Actual observations only · No live quotes');
  language = 'zh';
  showBasketRevision();
  assert.equal(note.textContent, simulated
    ? 'test · 仅使用模拟数据 · 非实时行情'
    : 'test · 仅使用真实报价 · 非实时行情');
}
delete DATA.basket_revision;
showBasketRevision();
assert.equal(note.hidden, true);
"""
    subprocess.run([node, "-"], input=script, encoding="utf-8", check=True, timeout=10)
