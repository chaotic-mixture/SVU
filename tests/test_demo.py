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
