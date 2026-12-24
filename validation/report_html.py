"""Render self-contained, bilingual reports without external script requests."""
import json
from pathlib import Path
import re


TEMPLATES = Path(__file__).resolve().parent


def render_html(template, payload):
    """Substitute trusted scripts first, then embed JSON as inert script data."""
    if '__REPORT_UI__' in template:
        template = template.replace('__REPORT_UI__', (TEMPLATES / 'report_ui.js').read_text(encoding='utf-8'))
    if payload.get('source_kind') == 'SIMULATED':
        banner = '<aside id="simulation" role="note" style="padding:12px;background:#422c09;color:#ffda88;font-weight:600">SIMULATED</aside>'
        template = template.replace('<main>', '<main>' + banner, 1)
        template = template.replace('href="../../labor.html"', 'href="./labor.html"')
        template = template.replace('href="../../../labor.html"', 'href="../labor.html"')
    data = json.dumps(payload, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
    return template.replace('__PAYLOAD__', data.replace('<', '\\u003c'))


def read_payload(page):
    """Read only the JSON literal from a generated market or labour page."""
    marker = re.search(r'\bconst DATA\s*=\s*', page)
    if not marker:
        raise ValueError('Missing report data')
    return json.JSONDecoder().raw_decode(page, marker.end())[0]
