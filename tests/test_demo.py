import json

from scripts.demo import build, build_gallery
from validation.report_html import read_payload


def test_synthetic_input_to_serializable_report(tmp_path):
    result = build(tmp_path / "fresh" / "reports")
    assert result["status"] == "SIMULATED"
    assert result["icati"][0] == 100
    assert json.loads((tmp_path / "fresh/reports/demo.json").read_text())["domain"]["relative_baseline"] == [100.] * len(result["icati"])
    assert "SIMULATED" in (tmp_path / "fresh/reports/demo.html").read_text(encoding="utf-8")


def test_offline_gallery_is_self_contained_and_explicitly_simulated(tmp_path):
    import re
    unrelated = tmp_path / 'personal.json'
    unrelated.write_text('{"preserve":true}')
    build_gallery(tmp_path)
    assert unrelated.read_text() == '{"preserve":true}'
    pages = list(tmp_path.rglob('*.html'))
    assert len(pages) == 7  # The daily view has a legacy alias.
    for page in pages:
        html = page.read_text(encoding='utf-8')
        assert 'id="simulation"' in html and '<html lang="en">' in html
        assert read_payload(html)['source_kind'] == 'SIMULATED'
        assert '__REPORT_UI__' not in html and '__PAYLOAD__' not in html
        for link in re.findall(r'href="([^"]+\.html)"', html):
            target = (page.parent / link).resolve()
            assert target.is_relative_to(tmp_path.resolve()) and target.is_file()
    for path in tmp_path.rglob('*.md'):
        assert 'SIMULATED' in path.read_text(encoding='utf-8')
    labor = read_payload((tmp_path / 'labor.html').read_text(encoding='utf-8'))
    assert labor['benchmarks']['available']
    assert labor['benchmarks']['generation'] == 'SIMULATED'
    assert labor['series']['CES0500000003'][-1]['conversion']['svu'] > 0
    assert all(r['conversion'] is None for g in labor['ilo']['series']
               if g['country'] == 'HKG' for r in g['rows'])


def test_demo_exports_match_independent_two_asset_calculation(tmp_path):
    import csv
    from decimal import Decimal
    from pathlib import Path

    fixture = Path(__file__).parent / "fixtures" / "synthetic_panel.csv"
    with fixture.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == 6
    build(tmp_path)
    data = json.loads((tmp_path / "demo.json").read_text(encoding="utf-8"))
    relative = data["domain"]["relative"]
    assert len(data["icati"]) == len(relative["A"]) == len(relative["B"]) == len(rows)

    # Check the serialized values without reusing the production index helpers.
    for i, row in enumerate(rows):
        a, b = (Decimal(row[key]) / Decimal(rows[0][key]) for key in ("A", "B"))
        trend = (a * b).sqrt()
        assert abs(data["icati"][i] - float(100 * trend)) < 1e-10
        for key, growth in (("A", a), ("B", b)):
            # The domain view rounds relative levels to eight decimal places.
            assert abs(relative[key][i] - float(100 * growth / trend)) < 5.01e-9

    assert [f"{relative[k][-1]:.2f}" for k in ("A", "B")] == ["100.97", "99.04"]
