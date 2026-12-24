"""Offline, synthetic-only end-to-end research example."""
from __future__ import annotations

import argparse
from datetime import date
import hashlib
import json
from pathlib import Path

import pandas as pd
import numpy as np
import yaml

from validation.icati import calculate_icati, relative_to_icati
from validation.domain_view import build_domain_view

ROOT = Path(__file__).resolve().parents[1]


def build_labor_example(output):
    """Exercise country comparison and missing conversions without official data."""
    from scripts.labor_benchmarks import attach_conversions, calculate_benchmarks
    from scripts.refresh_labor import render_page
    from validation.report_html import read_payload

    market = (output / 'svu_daily.html').read_bytes()
    payload = read_payload(market.decode('utf-8'))
    if payload.get('source_kind') != 'SIMULATED':
        raise ValueError('The example requires synthetic market data')
    benchmarks = calculate_benchmarks(payload, today=date(2023, 2, 1))
    benchmarks.update(generation='SIMULATED', source_sha256=hashlib.sha256(market).hexdigest())
    names = json.loads((ROOT / 'config/labor_countries.json').read_text(encoding='utf-8'))
    countries = {code: names[code]['en'] for code in ('CHN', 'USA', 'JPN', 'RUS', 'HKG')}
    groups = []
    for i, country in enumerate(countries):
        for metric, scale in [('monthly', 150), ('hourly', 1), ('hours', 2)]:
            if country == 'CHN' and metric == 'hourly':
                continue  # Include one missing indicator in the example.
            rows = []
            for j, year in enumerate(range(2018, 2023)):
                value = (14 + i + (i + 1) * j / 4) * scale
                usd = None if country == 'HKG' or metric == 'hours' else value / (i + 1)
                rows.append(dict(year=str(year), value=value, usd=usd, status='', notes=[]))
            groups.append(dict(country=country, metric=metric, source='DEMO', rows=rows))
    months = [f'{year}-{month:02d}' for year in range(2020, 2023) for month in range(1, 13)]
    data = {
        'source_kind': 'SIMULATED', 'raw_sha256': 'SIMULATED', 'retrieved_at': None,
        'ilo': dict(series=groups, countries=countries, country_names={c: names[c] for c in countries},
                    statuses={}, sources={'DEMO': 'SIMULATED'}, raw_sha256={}),
        'series': {
            'CES0500000003': [dict(month=m, value=20 + i / 10, preliminary=False) for i, m in enumerate(months)],
            'CES0500000002': [dict(month=m, value=32 + i % 4, preliminary=False) for i, m in enumerate(months)],
        },
    }
    attach_conversions(data, benchmarks)
    (output / 'labor.html').write_text(render_page(ROOT, data), encoding='utf-8')


def build_gallery(output):
    """Exercise all six chart templates using synthetic prices and labour data."""
    from validation.build_daily_dashboard import main as daily
    from validation.build_domain_dashboard import build as domain
    cfg = yaml.safe_load((ROOT / 'config/svu_v04_candidate.yaml').read_text(encoding='utf-8'))
    groups, control = cfg['category_groups'], cfg['long_history_groups']
    assets = sorted(set(sum(groups.values(), []) + sum(control.values(), [])))
    dates = pd.bdate_range('2020-01-01', periods=800)
    t = np.arange(len(dates))
    panel = pd.DataFrame({name: np.exp(.0001 * (j % 5 - 2) * t + .02 * np.sin(t / (10 + j)))
                          for j, name in enumerate(assets)}, index=dates)
    panel.attrs.update(basket_revision=cfg['basket_revision'], source_kind='SIMULATED')
    daily(output_dir=output, panel_data=(panel, groups, control))
    for name, members in groups.items():
        domain(name, output_dir=output, panel=panel, assets=members)
    build_labor_example(output)


def build(output: Path):
    frame = pd.read_csv(ROOT / "tests/fixtures/synthetic_panel.csv", parse_dates=["date"])
    if set(frame.source) != {"SIMULATED"}:
        raise ValueError("demo fixture must be explicitly synthetic")
    panel = frame.set_index("date").drop(columns="source")
    index = calculate_icati(panel, {name: 1 / len(panel.columns) for name in panel.columns})
    relative = relative_to_icati(panel, index)
    view = build_domain_view(panel, list(panel.columns), domain_key="synthetic")
    result = {"status": "SIMULATED", "icati": index.tolist(), "domain": view}
    output.mkdir(parents=True, exist_ok=True)
    (output / "demo.json").write_text(json.dumps(result, indent=2, allow_nan=False), encoding="utf-8")
    (output / "demo.html").write_text(
        '<!doctype html><html lang="en"><meta charset="utf-8"><title>SVU synthetic demo</title>'
        '<h1>SIMULATED — offline calculation example</h1><p>SVU = 100; ICATI is the dynamic trend. '
        'These are synthetic observations, not market evidence.</p>' + relative.to_html() + '</html>',
        encoding="utf-8",
    )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "reports/demo")
    parser.add_argument("--gallery", action="store_true", help="generate all chart templates with synthetic data")
    args = parser.parse_args()
    if args.gallery:
        build_gallery(args.output)
    else:
        build(args.output)


if __name__ == "__main__":
    main()
