import json
import sqlite3

import pandas as pd
import pytest
import yaml

from scripts import load_public_database as loader
from scripts import rebuild_research as rebuild
from scripts import daily_official_refresh as refresh


def test_initial_load_creates_reports_in_fresh_workspace(tmp_path, monkeypatch):
    manifest = {"dataset_id": "SYNTHETIC", "retrieved_at_utc": "2024-01-01", "numeraire": "USD", "frequency": "daily",
                "normalized_file": "prices.csv", "normalized_sha256": "synthetic", "macro_file": "macro.csv", "macro_sha256": "synthetic",
                "assets": [{"symbol": "EURUSD", "unit": "USD per EUR", "fred_series": "SYNTHETIC"}]}
    man, prices, macro = [tmp_path / name for name in ['manifest.json', 'prices.csv', 'macro.csv']]
    man.write_text(json.dumps(manifest))
    pd.DataFrame([{"timestamp": "2024-01-01", "symbol": "EURUSD", "value": 1., "source": "SIMULATED", "unit": "USD per EUR"}]).to_csv(prices, index=False)
    pd.DataFrame(columns=['timestamp', 'symbol', 'value', 'source', 'unit']).to_csv(macro, index=False)
    for name, value in {'ROOT': tmp_path, 'DB': tmp_path / 'svu.db', 'MANIFEST': man, 'PRICES': prices, 'MACRO': macro}.items():
        monkeypatch.setattr(loader, name, value)
    loader.main()
    loader.main()
    with sqlite3.connect(tmp_path / 'svu.db') as con:
        assert con.execute('select count(*) from research_price_observations').fetchone()[0] == 1
    assert (tmp_path / 'reports/database_load_latest.json').is_file()


def test_rebuild_orders_fetch_load_then_views(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(rebuild, 'ROOT', tmp_path)
    monkeypatch.setattr(rebuild, 'validate_batch', lambda root, loader: None)
    monkeypatch.setattr(refresh, 'rebuild_outputs', lambda: [{'status': 'ok'}])
    rebuild.rebuild(download=True, runner=calls.append)
    assert calls[:2] == ['scripts.fetch_public_data', 'scripts.load_public_database']
    assert calls[-2:] == ['scripts.create_unique_views', 'scripts.create_entity_dedup_layer']


def test_rebuild_rejects_modified_csv_before_loading(tmp_path):
    import hashlib
    import pytest
    folder = tmp_path / 'data/processed'
    folder.mkdir(parents=True)
    data = folder / 'official_energy.csv'
    data.write_bytes(b'original')
    manifest = {'processed_file': 'data/processed/official_energy.csv', 'processed_sha256': hashlib.sha256(data.read_bytes()).hexdigest()}
    (folder / 'official_energy_manifest.json').write_text(json.dumps(manifest))
    rebuild.validate_batch(tmp_path, 'load_official_energy')
    data.write_bytes(b'modified')
    with pytest.raises(ValueError, match='hash mismatch'):
        rebuild.validate_batch(tmp_path, 'load_official_energy')


def test_v04_changes_only_retired_bgn_membership():
    old = yaml.safe_load((rebuild.ROOT / 'config/svu_v03_candidate.yaml').read_text(encoding='utf-8'))
    new = yaml.safe_load((rebuild.ROOT / 'config/svu_v04_candidate.yaml').read_text(encoding='utf-8'))
    for pool in ['category_groups', 'long_history_groups']:
        assert 'BGNUSD_ECB' in old[pool]['currency']
        assert new[pool] == {key: [s for s in members if s != 'BGNUSD_ECB']
                             for key, members in old[pool].items()}
    assert sum(map(len, new['category_groups'].values())) == 37
    assert new['basket_revision']['calculation'] == 'independent_full_history_recalculation_not_spliced'


@pytest.mark.parametrize('refresh_case', ['preview_and_recovery', 'lbma_403'])
def test_synthetic_database_to_all_research_outputs(tmp_path, monkeypatch, refresh_case):
    from scripts import create_unique_views, create_entity_dedup_layer
    from validation import build_daily_dashboard, build_domain_dashboard, build_v03_snapshot
    cfg = yaml.safe_load((rebuild.ROOT / 'config/svu_v04_candidate.yaml').read_text(encoding='utf-8'))
    symbols = sorted(set(sum(cfg['category_groups'].values(), []) + sum(cfg['long_history_groups'].values(), [])))
    (tmp_path / 'config').mkdir()
    (tmp_path / 'config/svu_v04_candidate.yaml').write_text(yaml.safe_dump(cfg), encoding='utf-8')
    manifest = {"dataset_id": "SIMULATED", "retrieved_at_utc": "2024-01-01", "numeraire": "USD", "frequency": "daily",
                "normalized_file": "prices.csv", "normalized_sha256": "synthetic", "macro_file": "macro.csv", "macro_sha256": "synthetic",
                "assets": [{"symbol": symbol, "unit": "synthetic", "fred_series": "SIMULATED"} for symbol in symbols]}
    (tmp_path / 'manifest.json').write_text(json.dumps(manifest))
    rows = [{"timestamp": day, "symbol": symbol, "value": 1 + j * .01 + i * .002,
             "source": "SIMULATED", "unit": "synthetic"}
            for j, symbol in enumerate(symbols) for i, day in enumerate(pd.date_range('2024-01-01', periods=8))]
    pd.DataFrame(rows).to_csv(tmp_path / 'prices.csv', index=False)
    pd.DataFrame(columns=['timestamp', 'symbol', 'value', 'source', 'unit']).to_csv(tmp_path / 'macro.csv', index=False)
    for module in [loader, create_unique_views, create_entity_dedup_layer, build_daily_dashboard, build_domain_dashboard, build_v03_snapshot, refresh]:
        monkeypatch.setattr(module, 'ROOT', tmp_path)
        if hasattr(module, 'DB'): monkeypatch.setattr(module, 'DB', tmp_path / 'svu.db')
    monkeypatch.setattr(loader, 'MANIFEST', tmp_path / 'manifest.json')
    monkeypatch.setattr(loader, 'PRICES', tmp_path / 'prices.csv')
    monkeypatch.setattr(loader, 'MACRO', tmp_path / 'macro.csv')
    loader.main()
    create_unique_views.main()
    create_entity_dedup_layer.main()
    result = refresh.rebuild_outputs()
    assert len(result) == 6
    assert all(row['status'] != 'failed' for row in result), result
    from scripts.publication import current_directory
    output = current_directory(tmp_path / 'reports')
    assert (output / 'svu_daily.html').is_file()
    snapshot = json.loads((output / 'svu_v03_snapshot.json').read_text(encoding='utf-8'))
    assert snapshot['database']['economic_entities'] > 30
    assert snapshot['status'] == 'diagnostic_only'
    for domain in refresh.DOMAIN_KEYS:
        assert (output / f'domains/{domain}.html').is_file()
    if refresh_case == 'lbma_403':
        check_lbma_denials(tmp_path, output, monkeypatch)
    else:
        check_partial_refresh(tmp_path, output, monkeypatch)


def check_partial_refresh(root, output, monkeypatch):
    """Exercise failure, a mismatched draft and recovery against the same generation."""
    from scripts.publication import write_entry_page
    from validation.report_html import read_payload
    from validation.build_daily_dashboard import load_panel, build_payload

    reports = root / 'reports'
    pointer = (reports / 'current.json').read_bytes()
    published = (output / 'svu_daily.html').read_bytes()
    original = read_payload(published.decode('utf-8'))
    panel, groups, control = load_panel(root / 'svu.db')
    panel.loc[pd.Timestamp('2024-01-09')] = panel.iloc[-1]
    panel.loc[pd.Timestamp('2024-01-10')] = panel.iloc[-1]
    panel.loc[pd.Timestamp('2024-01-10'), 'GOLD_LBMA_PM_USD_OZ'] = None
    monkeypatch.setattr('validation.build_daily_dashboard.load_panel', lambda db: (panel, groups, control))
    result = {
        'run_date': '2024-01-11', 'status': 'partial_failed', 'records_inserted': 73,
        'assets_checked': 2, 'domain_views': [{'status': 'failed'}],
        'details': [{'symbol': 'GOLD_LBMA_PM_USD_OZ', 'status': 'failed', 'error': 'private diagnostic'},
                    {'symbol': 'EURUSD', 'status': 'updated'}],
    }
    assert refresh.finish_refresh(result, labor_status=0) == 1
    report = json.loads((reports / 'daily_refresh_latest.json').read_text(encoding='utf-8'))
    assert report['publication'] == 'retained' and report['published_end'] == '2024-01-08'
    assert report['preview'] == {'complete_end': '2024-01-09', 'latest': '2024-01-10'}
    assert report['labor_status'] == 'ok'
    for name in ['preview.html', 'index.html', 'svu_daily.html', 'svu_v03_dashboard.html']:
        page = (reports / name).read_text(encoding='utf-8')
        assert 'private diagnostic' not in page and '__REPORT_UI__' not in page
        data = read_payload(page)
        summary = data.pop('refresh')
        assert summary['failed_symbols'] == ['GOLD_LBMA_PM_USD_OZ']
        if name == 'preview.html':
            assert data['preview'] is True and data['prices']['GOLD_LBMA_PM_USD_OZ'][-1] is None
            assert data['complete_end'] == '2024-01-09'
        else:
            assert data == original and summary['preview_end'] == '2024-01-10'
    for domain in refresh.DOMAIN_KEYS:
        view = (reports / 'views' / output.name / f'{domain}.html').read_text(encoding='utf-8')
        assert read_payload(view) == read_payload((output / f'domains/{domain}.html').read_text(encoding='utf-8'))
        assert 'href="../../index.html"' in view and 'href="../../labor.html"' in view

    bad = build_payload(panel, groups, control)
    bad['basket_revision'] = {'id': 'different'}
    mismatch = {k: v for k, v in result.items() if k != 'preview'}
    write_entry_page(reports, mismatch, bad)
    assert 'differs' in mismatch['preview_error']
    assert not (reports / 'preview.html').exists()
    home = read_payload((reports / 'index.html').read_text(encoding='utf-8'))
    assert 'preview_end' not in home['refresh'] and home['refresh']['publication'] == 'retained'
    assert (reports / 'current.json').read_bytes() == pointer
    assert (output / 'svu_daily.html').read_bytes() == published
    write_entry_page(reports, result, build_payload(panel, groups, control))
    assert (reports / 'preview.html').is_file()
    assert all(row['status'] == 'ok' for row in refresh.rebuild_outputs())
    assert (reports / 'current.json').read_bytes() != pointer
    assert not (reports / 'preview.html').exists()
    assert (output / 'svu_daily.html').read_bytes() == published


def check_lbma_denials(root, output, monkeypatch):
    """Simulate both LBMA denials alongside one successful daily observation."""
    from collections import Counter
    from validation.report_html import read_payload

    reports = root / 'reports'
    pointer = (reports / 'current.json').read_bytes()
    published = (output / 'svu_daily.html').read_bytes()
    original = read_payload(published.decode('utf-8'))
    domain_files = {domain: (output / f'domains/{domain}.html').read_bytes()
                    for domain in refresh.DOMAIN_KEYS}
    symbols = {
        'EURUSD': 'FRED:SYNTHETIC_FX',
        'GOLD_LBMA_PM_USD_OZ': 'https://prices.lbma.org.uk/json/gold_pm.json',
        'SILVER_LBMA_USD_OZ': 'https://prices.lbma.org.uk/json/silver.json',
    }
    db = root / 'svu.db'
    with sqlite3.connect(db) as con:
        # All prices are artificial; only these three registered sources are tested.
        con.execute("update research_assets set source='SIMULATED_OFFLINE'")
        for symbol, source in symbols.items():
            con.execute('update research_assets set source=? where symbol=?', (source, symbol))
        before = con.execute('select count(*) from research_price_observations').fetchone()[0]
    monkeypatch.setattr(refresh, 'RAW', root / 'raw')
    urls = Counter()
    fred = 'https://fred.stlouisfed.org/graph/fredgraph.csv?id=SYNTHETIC_FX'

    def get(url, timeout):
        urls[url] += 1
        response = refresh.requests.Response()
        response.url = url
        if url == fred:
            response.status_code = 200
            response._content = b'DATE,SYNTHETIC_FX\n2024-01-09,2.1\n'
        elif url in {symbols['GOLD_LBMA_PM_USD_OZ'], symbols['SILVER_LBMA_USD_OZ']}:
            response.status_code = 403
            response._content = b'SIMULATED access denial'
        else:
            pytest.fail(f'unexpected request: {url}')
        return response

    monkeypatch.setattr(refresh.requests, 'get', get)
    monkeypatch.setattr(refresh, 'rebuild_outputs', lambda: pytest.fail('incomplete refresh must not publish'))
    monkeypatch.setattr('scripts.refresh_labor.rebuild_benchmarks',
                        lambda root: pytest.fail('unpublished prices must not reprice earnings'))
    assert refresh.run_refresh(sqlite3.connect(db), labor_status=0) == 1
    assert urls == Counter([fred, symbols['GOLD_LBMA_PM_USD_OZ'], symbols['SILVER_LBMA_USD_OZ']])
    with sqlite3.connect(db) as con:
        assert con.execute('select count(*) from research_price_observations').fetchone()[0] == before + 1
        assert con.execute('select symbol, observed_at, value from research_price_observations '
                           'where dataset_id=?', (refresh.LIVE,)).fetchall() == [('EURUSD', '2024-01-09', 2.1)]
    assert len(list((root / 'raw').glob('*.csv'))) == 1
    assert not list((root / 'raw').glob('LBMA_*'))
    outcome = json.loads((reports / 'daily_refresh_latest.json').read_text(encoding='utf-8'))
    assert outcome['status'] == 'partial_failed' and outcome['publication'] == 'retained'
    assert outcome['records_inserted'] == 1 and outcome['assets_checked'] == 3
    assert set(outcome['failed_symbols']) == {'GOLD_LBMA_PM_USD_OZ', 'SILVER_LBMA_USD_OZ'}
    assert outcome['published_end'] == '2024-01-08'
    assert outcome['preview'] == {'complete_end': '2024-01-08', 'latest': '2024-01-09'}
    assert outcome['labor_status'] == 'ok'
    assert (reports / 'current.json').read_bytes() == pointer
    assert (output / 'svu_daily.html').read_bytes() == published
    assert all((output / f'domains/{key}.html').read_bytes() == value
               for key, value in domain_files.items())
    stable = read_payload((reports / 'index.html').read_text(encoding='utf-8'))
    stable.pop('refresh')
    assert stable == original
    preview = read_payload((reports / 'preview.html').read_text(encoding='utf-8'))
    assert preview['preview'] is True and len(preview['official_assets']) == 37
    assert preview['prices']['EURUSD'][-1] == 2.1
    assert all(preview['prices'][symbol][-1] is None for symbol in outcome['failed_symbols'])
