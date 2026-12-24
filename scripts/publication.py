"""Publish a complete immutable report generation through one atomic pointer."""
from contextlib import closing, contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import uuid

from validation.report_html import TEMPLATES, read_payload, render_html

DOMAINS = ('currency', 'energy', 'monetary_hedge', 'equity_index')


@contextmanager
def operation_lock(path):
    """Process lock released by the OS even when a process crashes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a+b') as handle:
        if handle.tell() == 0:
            handle.write(b'0')
            handle.flush()
        handle.seek(0)
        if os.name == 'nt':
            import msvcrt
            lock = lambda: msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            unlock = lambda: msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            lock = lambda: fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            unlock = lambda: fcntl.flock(handle, fcntl.LOCK_UN)
        try:
            lock()
        except OSError as exc:
            raise RuntimeError('another research operation is running') from exc
        try:
            yield
        finally:
            handle.seek(0)
            unlock()


def current_directory(reports):
    pointer = json.loads((reports / 'current.json').read_text(encoding='utf-8'))
    generation = pointer['generation']
    if not re.fullmatch(r'[0-9]{8}T[0-9]{6}Z-[a-f0-9]{32}', generation):
        raise ValueError('invalid report generation')
    directory = reports / 'generations' / generation
    if not directory.is_dir() or directory.is_symlink() or not directory.resolve().is_relative_to(reports.resolve()):
        raise ValueError('report generation unavailable')
    marker = json.loads((directory / 'generation.json').read_text(encoding='utf-8'))
    if marker.get('generation') != generation or marker.get('status') != 'complete':
        raise ValueError('report generation is not complete')
    return directory


def atomic_text(path, text):
    """A reader should see either the previous file or a complete replacement."""
    temporary = path.with_name('.entry-' + uuid.uuid4().hex + '.tmp')
    try:
        temporary.write_text(text, encoding='utf-8')
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def entry_generation(path):
    if path.is_symlink() or not path.is_file():
        return None
    try:
        with path.open('rb') as handle:
            marker = handle.readline(160).strip()
    except OSError:
        return None
    match = re.fullmatch(rb'<!-- SVU ([0-9]{8}T[0-9]{6}Z-[a-f0-9]{32}) -->', marker)
    return match[1].decode('ascii') if match else None


def entry_matches(path, current):
    return entry_generation(path) == current.name


def render_domains(reports, current):
    """Retemplate published domain payloads without reading newer database rows."""
    directory = reports / 'views' / current.name
    if (reports / 'views').is_symlink() or directory.is_symlink() or not directory.resolve().is_relative_to(reports.resolve()):
        raise ValueError('Invalid view directory')
    directory.mkdir(parents=True, exist_ok=True)
    template = (TEMPLATES / 'domain_view.html').read_text(encoding='utf-8')
    template = template.replace('href="../svu_daily.html"', 'href="../../index.html"')
    template = template.replace('href="../../../labor.html"', 'href="../../labor.html"')
    for domain in DOMAINS:
        data = read_payload((current / 'domains' / f'{domain}.html').read_text(encoding='utf-8'))
        if data['domain_key'] != domain:
            raise ValueError('Unexpected published domain')
        html = template.replace('__TITLE__', 'SVU').replace('__DOMAIN__', domain)
        atomic_text(directory / f'{domain}.html', render_html(html, data))


def write_preview(path, template, published, preview, summary):
    """A preview may extend coverage, never change membership or release status."""
    if summary['publication'] != 'retained' or not summary['failed_symbols']:
        raise ValueError('Preview requires an incomplete source refresh')
    for key in ('groups', 'control_groups', 'official_assets', 'basket_revision'):
        if preview[key] != published[key]:
            raise ValueError('Preview basket differs from publication')
    if preview.get('source_kind') != published.get('source_kind'):
        raise ValueError('Preview and publication use different source types')
    if preview['complete_end'] < published['complete_end'] or preview['latest'] < published['latest']:
        raise ValueError('Preview would shorten published coverage')
    draft = dict(preview, preview=True, refresh=summary)
    atomic_text(path, render_html(template, draft))
    return {'latest': preview['latest'], 'complete_end': preview['complete_end']}


def write_entry_page(reports, refresh=None, preview=None):
    """Use published JSON for the stable site. Only the separate preview may use pending rows."""
    current = current_directory(reports)
    page = (current / 'svu_daily.html').read_text(encoding='utf-8')
    marker = f'<!-- SVU {current.name} -->\n'
    preview_path = reports / 'preview.html'
    has_preview = False

    def entry(template, prefix):
        return (marker + template.replace('href="domains/', 'href="' + prefix)
                .replace('href="svu_daily.html"', 'href="./index.html"')
                .replace('href="../../labor.html"', 'href="./labor.html"'))

    if re.search(r'\bconst DATA\s*=', page):
        published = read_payload(page)
        render_domains(reports, current)
        template = entry((TEMPLATES / 'dashboard_daily.html').read_text(encoding='utf-8'),
                         './views/' + current.name + '/')
        if refresh:
            summary = {k: refresh[k] for k in ('run_date', 'records_inserted', 'status', 'publication', 'failed_symbols')}
            summary['published_end'] = published['complete_end']
            refresh['published_end'] = published['complete_end']
            refresh['generation'] = current.name
            if preview is not None:
                try:
                    refresh['preview'] = write_preview(preview_path, template, published, preview, summary)
                except (KeyError, OSError, TypeError, ValueError) as exc:
                    refresh['preview_error'] = str(exc)[:500]
                else:
                    summary['preview_end'] = preview['latest']
                    has_preview = True
            published['refresh'] = summary
        page = render_html(template, published)
    else:
        # A legacy/custom builder may have produced a static page without a payload.
        page = entry(page, './generations/' + current.name + '/domains/')
    for name in ['index.html', 'svu_daily.html', 'svu_v03_dashboard.html']:
        atomic_text(reports / name, page)
    if not has_preview and entry_generation(preview_path):
        # Retire only the generated convenience page. Never touch dated snapshots.
        preview_path.unlink(missing_ok=True)


def publish(root, builders=None):
    root = Path(root)
    reports = root / 'reports'
    reports.mkdir(parents=True, exist_ok=True)
    with operation_lock(reports / '.publish.lock'):
        generation = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ-') + uuid.uuid4().hex
        output = reports / 'generations' / generation
        output.mkdir(parents=True)
        fd, filename = tempfile.mkstemp(prefix='.input-', suffix='.db', dir=reports)
        os.close(fd)
        snapshot = Path(filename)
        results = []
        try:
            with closing(sqlite3.connect((root / 'svu.db').resolve().as_uri() + '?mode=ro', uri=True)) as source:
                with closing(sqlite3.connect(snapshot)) as destination:
                    source.backup(destination)
            if builders is None:
                from validation.build_domain_dashboard import build
                from validation.build_daily_dashboard import main as daily
                from validation.build_v03_snapshot import main as summary
                builders = [(domain, lambda out, db, name=domain: build(name, output_dir=out, db_path=db))
                            for domain in DOMAINS]
                builders += [('daily', lambda out, db: daily(output_dir=out, db_path=db)),
                             ('snapshot', lambda out, db: summary(output_dir=out, db_path=db))]
            for name, builder in builders:
                builder(output, snapshot)
                results.append({'domain_key': name, 'status': 'ok', 'generation': generation})
            if not (output / 'svu_daily.html').is_file() or not (output / 'svu_v03_snapshot.json').is_file():
                raise ValueError('generation lacks dashboard or snapshot')
            # A leaked builder connection must fail before switching the pointer.
            snapshot.unlink()
            pointer = {'generation': generation, 'status': 'complete', 'built_at_utc': datetime.now(timezone.utc).isoformat()}
            (output / 'generation.json').write_text(json.dumps(pointer), encoding='utf-8')
            temporary = reports / f'.current-{uuid.uuid4().hex}.json'
            try:
                with temporary.open('w', encoding='utf-8') as handle:
                    json.dump(pointer, handle)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(temporary, reports / 'current.json')
            finally:
                temporary.unlink(missing_ok=True)
            try:
                write_entry_page(reports)
            except (OSError, ValueError, KeyError, TypeError) as exc:
                # The authoritative pointer has already committed. A convenience
                # entry-file failure must not mark that complete generation failed.
                results.append({'domain_key': 'local_entry', 'status': 'failed',
                                'generation': generation, 'error': str(exc)[:500],
                                'publication_complete': True})
            return results
        except Exception as exc:
            failure = {'status': 'failed', 'error': str(exc)[:500], 'previous_generation_preserved': True}
            (output / 'failed.json').write_text(json.dumps(failure), encoding='utf-8')
            raise
        finally:
            snapshot.unlink(missing_ok=True)
