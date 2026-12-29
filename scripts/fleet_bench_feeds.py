#!/usr/bin/env python3
"""Opt-in external living-leaderboard feeds (Python 3.9+ stdlib only).

Sources
  tbench        Terminal-Bench leaderboard embedded in the www.tbench.ai page (primary).
  aa            Artificial Analysis Coding Agent Index (artificialanalysis.ai/agents/coding).
  livebench     LiveBench 2.0 coding leaderboard CSV (livebench.ai, auto-discovers latest release).

Nothing here runs on import and only `refresh_source()` touches the network. Parsed rows
are cached as immutable snapshots:

  <budget_dir>/benchmark-cache/<source>/current.json            mutable pointer + HTTP validators
  <budget_dir>/benchmark-cache/<source>/<snapshot_id>/manifest.json
  <budget_dir>/benchmark-cache/<source>/<snapshot_id>/observations.jsonl

A snapshot id hashes the canonical sorted rows plus the benchmark/edition header (never
the raw download), so upstream rebuilds with identical content keep the same id while an
edition bump always produces a new one. `as_of` is the newest row date for the same reason.

External scores are advisory context: they never set a tier and never feed routing.
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import datetime
import difflib
import hashlib
import http.client
import io
import json
import math
import os
import re
import shutil
import socket
import stat
import string
import sys
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import fleet_compat  # noqa: E402

SOURCES = ('tbench', 'aa', 'livebench')
ALLOWED_HOSTS = (
    'www.tbench.ai', 'tbench.ai',
    'artificialanalysis.ai', 'www.artificialanalysis.ai', 'livebench.ai',
)
SOURCE_URLS = {
    'tbench': 'https://www.tbench.ai/',
    'aa': 'https://artificialanalysis.ai/agents/coding',
    'livebench': 'https://livebench.ai/',
}

SCHEMA_VERSION = 1
PARSER_VERSION = 1  # Bump on normalization changes: suppresses conditional requests once.
TTL_S = 24 * 3600
TIMEOUT_S = 20.0
TOTAL_DEADLINE_S = 60.0
MAX_REDIRECTS = 5
MIN_ROWS = 10
MAX_ROWS = 20000
MAX_ROW_KEY = 200
KEEP_SNAPSHOTS = 2
STALE_STAGING_S = 3600

MB = 1024 * 1024
MAX_BYTES = {'tbench': 10 * MB, 'aa': 10 * MB, 'livebench': 5 * MB}
MAX_CACHE_JSON = 1 * MB
MAX_CACHE_ROWS = 32 * MB
MATCH_CACHE_NAME = 'new_model_matches.json'

USER_AGENT = 'benchmark-feed-reader/1.0'
_HEADER_ALLOW = ('user-agent', 'accept', 'accept-encoding', 'if-none-match', 'if-modified-since')
_SECRET_ENV_RE = re.compile(r'(?:API_?KEY|TOKEN|SECRET|PASSWORD|PASSWD|CREDENTIAL)', re.I)

ROW_KEYS = frozenset({
    'row_key', 'model_label', 'canonical_model', 'effort', 'harness', 'score', 'score_unit',
    'ci95', 'stderr', 'cost_usd', 'date', 'verified',
})
TIERS = ('L0', 'L1', 'L2', 'L3', 'L4')
Z95 = 1.96
SCORE_EPS = 1e-6

_SNAPSHOT_RE = re.compile(r'(tbench|aa|livebench)@([0-9]{4}-[0-9]{2}-[0-9]{2}|undated)#([0-9a-f]{12})')
_DATE_RE = re.compile(r'([0-9]{4})-([0-9]{2})-([0-9]{2})(?![0-9])')
_NUMBER_RE = re.compile(r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?')

Fetcher = Callable[[str, Dict[str, str]], Tuple[int, bytes, Dict[str, str]]]


class FeedError(Exception):
    """Expected fetch/parse/cache failure whose message is safe to display."""


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def _clean_text(value: Any, limit: int = 120) -> str:
    """Single-line, printable, length-capped copy of untrusted text."""
    text = ''.join(ch if ch.isprintable() else ' ' for ch in str(value))
    return ' '.join(text.split())[:limit]


def _safe_error(exc: BaseException) -> str:
    """Error text without paths, URLs' query strings, or upstream payloads."""
    if isinstance(exc, FeedError):
        return _clean_text(exc, 200)
    if isinstance(exc, OSError) and exc.strerror:
        return _clean_text('{}: {}'.format(type(exc).__name__, exc.strerror), 200)
    return type(exc).__name__


def _num(value: Any) -> Optional[float]:
    """Finite float from a JSON number or plain decimal string; None otherwise."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, str):
        value = value.strip()
        if not _NUMBER_RE.fullmatch(value):
            return None
    elif not isinstance(value, (int, float)):
        return None
    try:
        out = float(value)
    except (ValueError, OverflowError):
        return None
    return out if math.isfinite(out) else None


def _date(value: Any) -> str:
    match = _DATE_RE.match(value.strip()) if isinstance(value, str) else None
    if not match or not (1 <= int(match.group(2)) <= 12 and 1 <= int(match.group(3)) <= 31):
        return ''
    return match.group(0)


# ---------------------------------------------------------------------------
# Model identity: exact versions and variants are always preserved
# ---------------------------------------------------------------------------

# Routing/vendor prefixes that only say who serves the model. An unknown prefix stays part
# of the identity, so it can never silently alias an unqualified model.
_PROVIDER_PREFIXES = frozenset({
    'openai', 'openai-codex', 'anthropic', 'google', 'google-ai-ultra', 'google-gemini-cli',
    'kimi-coding', 'moonshotai', 'meta', 'meta-llama', 'x-ai', 'xai', 'z-ai', 'zai', 'deepseek',
    'deepseek-ai', 'qwen', 'mistralai', 'minimax', 'tencent', 'xiaomi', 'openrouter',
})
_CLAUDE_FAMILIES = frozenset({'opus', 'sonnet', 'haiku', 'fable', 'mythos'})

# Curated same-model spellings, canonical -> canonical. Only add a pair when the publisher
# itself equates the two names; variants (speed, context, size) are never aliases.
_ALIASES = {
    'k3': 'kimi-k3',
    'k3-256k': 'kimi-k3-256k',
    'k3.1-pro': 'kimi-k3.1-pro',
    'muse-wonder-1.0': 'muse-wonder',
    'muse-ember-1.0': 'muse-ember',
    'inkling-2-small': 'inkling-small-2',
    'mistral-large-4.0': 'mistral-large-4',
    'gemini-3-pro-preview': 'gemini-3-pro',
    'gemini-3-flash-preview': 'gemini-3-flash',
    'gemini-3.1-pro-preview': 'gemini-3.1-pro',
}

_EFFORT_WORDS = ('none', 'off', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max')
_EFFORT_ALIASES = {
    'off': 'none', 'disabled': 'none', 'extra-high': 'xhigh', 'x-high': 'xhigh', 'maximum': 'max',
    'med': 'medium', 'min': 'minimal', '': 'unknown', 'default': 'unknown', 'n-a': 'unknown',
}
_LABEL_EFFORT_RE = re.compile(r'\s*\((?:' + '|'.join(_EFFORT_WORDS) + r')\)\s*$')
_FULL_DATE_RE = re.compile(r'(?<![0-9])(20[0-9][0-9])[-_.]([0-9][0-9])[-_.]([0-9][0-9])(?![0-9])')
# "claude-opus-5-5" -> "claude-opus-5.5"; needs two standalone 1-2 digit parts.
_DASH_VERSION_RE = re.compile(r'(?<![^-])([0-9]{1,2})-([0-9]{1,2})(?![^-])')


def _canonical_model(name: Any) -> str:
    """Spelling-normalized identity; keeps version, date, size, speed and context variants."""
    text = unicodedata.normalize('NFKC', str(name or '')[:300]).strip().lower()
    text = _split_trailing_paren(text)[0]
    text = _LABEL_EFFORT_RE.sub('', text)
    while '/' in text:
        head, tail = text.split('/', 1)
        if head.strip() not in _PROVIDER_PREFIXES:
            break
        text = tail
    text = _FULL_DATE_RE.sub(r'\1\2\3', text)
    text = re.sub(r'[^\w.+]+|_+', '-', text).strip('-.')
    text = re.sub(r'-{2,}', '-', text)
    text = _DASH_VERSION_RE.sub(r'\1.\2', text)
    if text.split('-', 1)[0] in _CLAUDE_FAMILIES:
        text = 'claude-' + text
    return text[:120]


def _resolved_model(name: Any) -> str:
    canonical = _canonical_model(name)
    return _ALIASES.get(canonical, canonical)


def _normalize_effort(value: Any) -> str:
    text = re.sub(r'[\s_/]+', '-', str(value if value is not None else '').strip().lower())
    text = _EFFORT_ALIASES.get(text, text)
    # Junk such as a stray number in the effort column must not become its own cohort.
    return text if re.fullmatch(r'[a-z][a-z-]{0,23}|[0-9]{1,4}k', text) else 'unknown'


# ---------------------------------------------------------------------------
# Row normalization and snapshot identity
# ---------------------------------------------------------------------------

def _make_row(*, label: Any, model: Any, effort: str, harness: Any, score: float, ci95: Optional[float],
              stderr: Optional[float], cost_usd: Optional[float], date: str,
              verified: Optional[bool]) -> Dict[str, Any]:
    canonical = _canonical_model(model)
    if not canonical:
        raise FeedError('row has no usable model name')
    if not 0.0 <= score <= 100.0:
        raise FeedError('row score is outside 0..100')
    for spread in (ci95, stderr):
        if spread is not None and not 0.0 <= spread <= 100.0:
            raise FeedError('row uncertainty is outside 0..100')
    if cost_usd is not None and cost_usd < 0:
        raise FeedError('row cost is negative')

    def rounded(value: Optional[float]) -> Optional[float]:
        return None if value is None else round(value, 6)

    return {
        'row_key': '', 'model_label': _clean_text(label), 'canonical_model': canonical,
        'effort': effort, 'harness': _clean_text(harness or '', 80) or 'unknown',
        'score': round(score, 6), 'score_unit': 'pct', 'ci95': rounded(ci95),
        'stderr': rounded(stderr), 'cost_usd': rounded(cost_usd), 'date': date,
        'verified': verified,
    }


def _dump(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def _bounded_key(key: str) -> str:
    """`key` itself, or a truncated prefix plus a digest of the whole key when it is too long."""
    if len(key) <= MAX_ROW_KEY:
        return key
    return '{}~{}'.format(key[:MAX_ROW_KEY - 13], hashlib.sha256(key.encode('utf-8')).hexdigest()[:12])


def _finalize_rows(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Drop exact duplicates, assign unique order-independent keys, and sort canonically."""
    unique = {_dump(row): dict(row) for row in rows}
    seen: Dict[str, int] = {}
    out = []
    for text in sorted(unique, key=lambda t: (unique[t]['date'], t)):
        row = unique[text]
        base = '|'.join((row['canonical_model'], row['effort'], _canonical_model(row['harness'])))
        seen[base] = seen.get(base, 0) + 1
        row['row_key'] = _bounded_key(base if seen[base] == 1 else '{}~{}'.format(base, seen[base]))
        out.append(row)
    return sorted(out, key=lambda r: r['row_key'])


def _content_sha(benchmark: str, edition: str, rows: Sequence[Dict[str, Any]]) -> str:
    lines = [_dump({'benchmark': benchmark, 'edition': edition})] + [_dump(row) for row in rows]
    return hashlib.sha256('\n'.join(lines).encode('utf-8')).hexdigest()


def _valid_row(row: Any) -> bool:
    if not isinstance(row, dict) or set(row) != ROW_KEYS or row['score_unit'] != 'pct':
        return False
    if not all(isinstance(row[k], str) for k in ('row_key', 'model_label', 'canonical_model',
                                                 'effort', 'harness', 'date')):
        return False
    if not row['row_key'] or not row['canonical_model'] or not row['effort']:
        return False
    if len(row['row_key']) > MAX_ROW_KEY or row['date'] != _date(row['date']):
        return False

    def native(value: Any) -> bool:
        # Cached rows hold JSON numbers only; numeric strings mean corruption, not data.
        return type(value) in (int, float) and _num(value) is not None and value >= 0

    if not all(row[key] is None or native(row[key]) for key in ('ci95', 'stderr', 'cost_usd')):
        return False
    return native(row['score']) and row['score'] <= 100 and (row['verified'] is None
                                                             or isinstance(row['verified'], bool))


def _valid_snapshot_id(snapshot_id: Any, source: str) -> bool:
    """The strict grammar excludes separators, '..', drive colons and NULs by construction."""
    match = _SNAPSHOT_RE.fullmatch(snapshot_id) if isinstance(snapshot_id, str) else None
    return bool(match and match.group(1) == source)


# ---------------------------------------------------------------------------
# tbench.ai parser
# ---------------------------------------------------------------------------

def _flight_text(html: str) -> str:
    """Concatenate the Next.js flight stream: self.__next_f.push([1, "<chunk>"]) string chunks."""
    decoder, marker, parts, pos = json.JSONDecoder(), 'self.__next_f.push(', [], 0
    while True:
        pos = html.find(marker, pos)
        if pos < 0:
            return ''.join(parts)
        pos += len(marker)
        try:
            chunk, pos = decoder.raw_decode(html, pos)
        except ValueError:
            continue
        if isinstance(chunk, list) and len(chunk) == 2 and chunk[0] == 1 and isinstance(chunk[1], str):
            parts.append(chunk[1])


def _embedded_leaderboards(text: str) -> Iterator[Dict[str, Any]]:
    decoder, marker, pos = json.JSONDecoder(), '"leaderboard"', 0
    for _ in range(256):
        pos = text.find(marker, pos)
        if pos < 0:
            return
        start = len(text[max(0, pos - 64):pos].rstrip())
        start += max(0, pos - 64) - 1
        pos += len(marker)
        if start < 0 or text[start] != '{':
            continue
        try:
            obj, _end = decoder.raw_decode(text, start)
        except ValueError:
            continue
        if isinstance(obj, dict) and isinstance(obj.get('leaderboard'), dict) and isinstance(obj.get('rows'), list):
            yield obj


def _tbench_version(board: Mapping[str, Any]) -> Tuple[int, ...]:
    """Version from the published title ("Terminal-Bench 4.1"), else the slug ("4-1-0")."""
    title = board.get('title')
    match = re.search(r'([0-9]+(?:\.[0-9]+)+)\s*$', title) if isinstance(title, str) else None
    if match:
        return tuple(int(p) for p in match.group(1).split('.'))
    name = board.get('name')
    if isinstance(name, str) and re.fullmatch(r'[0-9]+(?:[-.][0-9]+)+', name):
        parts = [int(p) for p in re.split(r'[-.]', name)]
        while len(parts) > 2 and parts[-1] == 0:
            parts.pop()
        return tuple(parts)
    return ()


def _tbench_row(raw: Any) -> Dict[str, Any]:
    meta = raw.get('metadata') if isinstance(raw, dict) else None
    metrics = raw.get('metrics') if isinstance(raw, dict) else None
    if not isinstance(meta, dict) or not isinstance(metrics, dict):
        raise FeedError('tbench row is missing metadata or metrics')

    def label(key: str) -> str:
        value = meta.get(key)
        value = value.get('label') if isinstance(value, dict) else value
        # A leading "$" is a flight-stream reference, not text.
        if not isinstance(value, str) or not value.strip() or value.startswith('$'):
            raise FeedError('tbench row is missing ' + key)
        return value

    model, harness = label('model_display'), label('agent_display')
    score, day = _num(metrics.get('accuracy')), _date(meta.get('date'))
    if score is None or not day or not isinstance(meta.get('reasoning_effort'), str):
        raise FeedError('tbench row is missing accuracy, date or reasoning_effort')
    verified = meta.get('verified')
    return _make_row(
        label=model, model=model, effort=_normalize_effort(meta['reasoning_effort']), harness=harness,
        score=score, ci95=_num(metrics.get('accuracy_ci95_half_width')), stderr=None,
        cost_usd=_num(metrics.get('total_cost_usd')), date=day,
        verified=verified if isinstance(verified, bool) else None)


def _parse_tbench(body: bytes) -> Dict[str, Any]:
    try:
        html = body.decode('utf-8')
        boards = list(_embedded_leaderboards(_flight_text(html))) or list(_embedded_leaderboards(html))
    except (UnicodeDecodeError, RecursionError):
        raise FeedError('tbench page could not be decoded') from None
    candidates = []
    for obj in boards:
        package = obj['leaderboard'].get('package')
        if isinstance(package, str) and not package.startswith('terminal-bench/'):
            continue
        version = _tbench_version(obj['leaderboard'])
        shown = [r for r in obj['rows'] if not isinstance(r, dict) or r.get('status') in (None, 'display')]
        if version and len(shown) >= MIN_ROWS:
            candidates.append((version, len(shown), obj['leaderboard'], shown))
    if not candidates:
        raise FeedError('no Terminal-Bench leaderboard with a version and at least {} rows found '
                        '(page layout changed?)'.format(MIN_ROWS))
    version, _count, board, shown = max(candidates, key=lambda c: c[:2])
    return {
        'benchmark': 'Terminal-Bench', 'edition': '.'.join(map(str, version)),
        'metric': 'task resolution rate', 'cost_basis': 'total_run_usd',
        'source_updated_at': _clean_text(board.get('updated_at') or '', 40),
        'attribution': 'Terminal-Bench (tbench.ai)', 'rows': [_tbench_row(r) for r in shown],
    }


def _split_trailing_paren(text: str) -> Tuple[str, str]:
    """Linear-time split of trailing '(effort)' without regex backtracking."""
    s = text[:300].strip()
    if s.endswith(')'):
        open_idx = s.rfind('(')
        if open_idx > 0 and '(' not in s[open_idx + 1:-1]:
            head = s[:open_idx].strip()
            tail = s[open_idx + 1:-1].strip()
            if head:
                return head, tail
    return s, ''


def _aa_latest_date(raw: Mapping[str, Any]) -> str:
    versions = raw.get('versions')
    best = ''
    if isinstance(versions, Mapping):
        for entry in versions.values():
            if not isinstance(entry, Mapping):
                continue
            for bound in ('max', 'min'):
                info = entry.get(bound)
                if isinstance(info, Mapping):
                    day = _date(info.get('dateReleased'))
                    if day and day > best:
                        best = day
    return best


def _parse_aa(body: bytes) -> Dict[str, Any]:
    """Parse Artificial Analysis Coding Agent Index rows from Next.js Flight payload."""
    try:
        html = body.decode('utf-8')
        text = _flight_text(html) or html
    except (UnicodeDecodeError, RecursionError):
        raise FeedError('AA coding agents page could not be decoded') from None
    decoder = json.JSONDecoder()
    seen: set = set()
    rows: List[Dict[str, Any]] = []
    for marker in ('"benchmarkRows":[', '"rows":['):
        pos = 0
        for _ in range(128):
            pos = text.find(marker, pos)
            if pos < 0:
                break
            arr_start = text.find('[', pos)
            pos += len(marker)
            if arr_start < 0:
                break
            try:
                arr, _end = decoder.raw_decode(text, arr_start)
            except ValueError:
                continue
            if not isinstance(arr, list):
                continue
            for item in arr:
                if not isinstance(item, dict):
                    continue
                harness = item.get('agentName')
                model_obj = item.get('model')
                if not isinstance(harness, str) or not isinstance(model_obj, dict):
                    continue
                raw_score = _num(item.get('indexScore'))
                if raw_score is None:
                    continue
                score = raw_score * 100.0 if 0.0 <= raw_score <= 1.0 else raw_score
                if not 0.0 <= score <= 100.0:
                    continue
                release = model_obj.get('release') if isinstance(model_obj.get('release'), dict) else {}
                display = item.get('display') if isinstance(item.get('display'), dict) else {}
                model_name = release.get('shortName') or display.get('model') or model_obj.get('name')
                if not isinstance(model_name, str) or not model_name.strip():
                    continue
                # Bound string and strip trailing "(Effort)" in linear time if release.shortName is absent.
                model_clean = (
                    _split_trailing_paren(model_name)[0]
                    if not release.get('shortName')
                    else model_name[:300].strip()
                )
                effort_obj = model_obj.get('effort') if isinstance(model_obj.get('effort'), dict) else {}
                effort = _normalize_effort(effort_obj.get('slug') or model_obj.get('shortSuffix') or '')
                rid = item.get('id') if isinstance(item.get('id'), str) and item.get('id') else '{}|{}|{}'.format(harness, model_clean, effort)
                if rid in seen:
                    continue
                seen.add(rid)
                mean = item.get('mean') if isinstance(item.get('mean'), dict) else {}
                label = item.get('shortLabel') or item.get('displayLabel') or '{} - {}'.format(harness, model_clean)
                cost = _num(mean.get('costUsd'))
                if cost is not None and cost < 0:
                    cost = None
                if len(rows) >= MAX_ROWS:
                    raise FeedError('AA coding agents page has too many rows')
                rows.append(_make_row(
                    label=label, model=model_clean, effort=effort, harness=harness,
                    score=score, ci95=None, stderr=None, cost_usd=cost,
                    date=_aa_latest_date(item), verified=True))
    if len(rows) < MIN_ROWS:
        raise FeedError('AA coding agents page yielded fewer than {} rows (layout changed?)'.format(MIN_ROWS))
    return {
        'benchmark': 'AA Coding Agent Index', 'edition': 'Coding Agent Index',
        'metric': 'index score (0-100)', 'cost_basis': 'mean_per_task_usd',
        'source_updated_at': '', 'attribution': 'Artificial Analysis (artificialanalysis.ai/agents/coding)',
        'rows': rows,
    }


def _parse_livebench(body: bytes, *, release: str = '') -> Dict[str, Any]:
    """Parse LiveBench 2.0 table.csv rows (model, coding score 0..100)."""
    try:
        text = body.decode('utf-8-sig')
    except UnicodeDecodeError:
        raise FeedError('LiveBench CSV could not be decoded') from None
    reader = csv.reader(io.StringIO(text, newline=''), strict=True)
    date = '{}-{}-{}'.format(release[:4], release[4:6], release[6:8]) if re.fullmatch(r'20[0-9]{6}', release) else ''
    rows: List[Dict[str, Any]] = []
    try:
        header = next(reader, None)
        if not header or 'model' not in header or 'coding' not in header:
            raise FeedError('LiveBench CSV is missing model or coding column')
        if header.count('model') != 1 or header.count('coding') != 1:
            raise FeedError('LiveBench CSV has duplicate model or coding columns')
        if len(header) > 256:
            raise FeedError('LiveBench CSV header has too many columns')
        model_idx, coding_idx = header.index('model'), header.index('coding')
        for index, row in enumerate(reader, 1):
            if index > MAX_ROWS:
                raise FeedError('LiveBench CSV has too many rows')
            if not row or not any(cell.strip() for cell in row):
                continue
            if len(row) != len(header):
                raise FeedError('LiveBench CSV row width does not match the header')
            coding_cell = row[coding_idx].strip()
            if not coding_cell:
                continue
            model = row[model_idx].strip()
            score = _num(coding_cell)
            if score is None:
                raise FeedError('LiveBench CSV has a non-numeric coding score')
            if not 0.0 <= score <= 100.0:
                raise FeedError('LiveBench CSV coding score is outside 0..100')
            rows.append(_make_row(
                label=model, model=model, effort='unknown', harness='LiveBench 2.0',
                score=score, ci95=None, stderr=None, cost_usd=None,
                date=date, verified=None))
    except csv.Error:
        raise FeedError('LiveBench CSV is malformed') from None
    if len(rows) < MIN_ROWS:
        raise FeedError('LiveBench CSV yielded fewer than {} rows'.format(MIN_ROWS))
    edition = '2.0 coding ({})'.format(date) if date else '2.0 coding'
    return {
        'benchmark': 'LiveBench 2.0', 'metric': 'coding', 'edition': _clean_text(edition),
        'cost_basis': None,
        'source_member': 'data/{}/table.csv'.format(release) if release else 'table.csv',
        'source_updated_at': date, 'attribution': 'LiveBench 2.0 (livebench.ai)',
        'rows': rows,
    }


def _livebench_js_url(home_html: bytes) -> str:
    match = re.search(r'src="(?:\./|/)?(static/js/main\.[A-Za-z0-9_-]+\.js)"',
                      home_html.decode('utf-8', 'replace'))
    if not match:
        raise FeedError('LiveBench homepage has no main JS bundle URL')
    return _check_url('https://livebench.ai/' + match.group(1))


def _valid_release_date(token: str) -> bool:
    if not re.fullmatch(r'20[0-9]{6}', token):
        return False
    try:
        datetime.date(int(token[:4]), int(token[4:6]), int(token[6:8]))
    except ValueError:
        return False
    return True


def _livebench_latest_release(js_body: bytes) -> str:
    text = js_body.decode('utf-8', 'replace')
    dates: List[str] = []
    pos = 0
    while True:
        start = text.find('Yt=[', pos)
        if start == -1:
            break
        end = text.find(']', start + 4)
        if end == -1:
            break  # No closing bracket remains after this point either.
        if end - start <= 65536:
            dates.extend(re.findall(r'20[0-9]{6}', text[start + 4:end]))
        pos = end + 1
    if not dates:
        idx = text.find('RELEASE_IDS')
        if idx != -1:
            seg_start = text.find('[', idx, idx + 128)
            seg_end = text.find(']', seg_start + 1) if seg_start != -1 else -1
            if seg_start != -1 and seg_end != -1 and seg_end - seg_start <= 65536:
                dates = re.findall(r'20[0-9]{6}', text[seg_start + 1:seg_end])
    valid_dates = [d for d in dates if _valid_release_date(d)]
    if not valid_dates:
        raise FeedError('LiveBench JS bundle has no release dates')
    return max(valid_dates)


_PARSERS = {
    'tbench': _parse_tbench,
    'aa': _parse_aa,
    'livebench': _parse_livebench,
}


# ---------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------

def _check_url(url: str) -> str:
    try:
        parts = urllib.parse.urlsplit(url)
        host, port = (parts.hostname or '').lower(), parts.port
    except ValueError:
        raise FeedError('malformed URL refused') from None
    if parts.scheme.lower() != 'https':
        raise FeedError('non-HTTPS URL refused')
    if host not in ALLOWED_HOSTS or port not in (None, 443) or parts.username or parts.password:
        raise FeedError('host is not on the allowlist: ' + _clean_text(host, 80))
    return url


class _DeadlineReader(io.RawIOBase):
    """Socket reader that re-arms the socket timeout from one shared deadline before every recv.

    A plain socket timeout restarts on each byte, so a peer trickling headers or body data
    could otherwise hold the connection open far beyond the overall limit.
    """

    def __init__(self, raw: Any, sock: Any, deadline: float) -> None:
        super().__init__()
        self._raw, self._sock, self._deadline = raw, sock, deadline

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> Optional[int]:
        self._sock.settimeout(_hop_timeout(self._deadline))
        try:
            return self._raw.readinto(buffer)
        except socket.timeout:
            _hop_timeout(self._deadline)
            raise FeedError('network error: read timed out') from None

    def close(self) -> None:
        self._raw.close()
        super().close()


def _hop_timeout(deadline: float) -> float:
    """Per-operation socket timeout that never extends past the shared deadline."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise FeedError('download exceeded the time limit')
    return min(TIMEOUT_S, remaining)


def _deadline_response(deadline: float) -> type:
    class Response(http.client.HTTPResponse):
        def __init__(self, sock: Any, *args: Any, **kwargs: Any) -> None:
            super().__init__(sock, *args, **kwargs)
            self.fp = io.BufferedReader(_DeadlineReader(self.fp.detach(), sock, deadline))
    return Response


class _DeadlineHTTPS(urllib.request.HTTPSHandler):
    def __init__(self, deadline: float) -> None:
        super().__init__()
        self._response_class = _deadline_response(deadline)

    def https_open(self, req):  # type: ignore[no-untyped-def]
        def connect(host: str, **kwargs: Any) -> http.client.HTTPSConnection:
            conn = http.client.HTTPSConnection(host, **kwargs)
            conn.response_class = self._response_class  # type: ignore[assignment]
            return conn
        return self.do_open(connect, req)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Surface redirects as HTTPError. The stock handler reads the whole intermediate body."""

    def http_error_302(self, req, fp, code, msg, headers):  # type: ignore[no-untyped-def]
        return None

    http_error_301 = http_error_303 = http_error_307 = http_error_308 = http_error_302


def _redirect_target(url: str, location: str) -> str:
    try:
        target = urllib.parse.urljoin(url, location)
    except ValueError:
        raise FeedError('malformed URL refused') from None
    return _check_url(urllib.parse.quote(target, safe=string.punctuation, encoding='iso-8859-1', errors='replace'))


def _strip_secret_env(environ: Mapping[str, str]) -> Dict[str, str]:
    """Copy of `environ` without credential-like variables (AA_API_KEY and friends)."""
    return {k: v for k, v in environ.items() if not _SECRET_ENV_RE.search(k)}


def _safe_headers(headers: Mapping[str, str], environ: Optional[Mapping[str, str]] = None) -> Dict[str, str]:
    """Allowlisted request headers only; any value carrying an env credential is dropped."""
    env = os.environ if environ is None else environ
    clean = _strip_secret_env(env)
    secrets = [v for k, v in env.items() if k not in clean and len(v) >= 6]
    return {k: v for k, v in headers.items()
            if k.lower() in _HEADER_ALLOW and '\r' not in v and '\n' not in v
            and not any(s in v for s in secrets)}


def _read_capped(resp: Any, cap: int, deadline: float) -> bytes:
    declared = resp.headers.get('Content-Length')
    if declared and declared.isascii() and declared.isdigit() and int(declared) > cap:
        raise FeedError('response exceeds the size limit')
    chunks, total = [], 0
    while True:
        if time.monotonic() > deadline:
            raise FeedError('download exceeded the time limit')
        chunk = resp.read(65536)
        if not chunk:
            return b''.join(chunks)
        total += len(chunk)
        if total > cap:
            raise FeedError('response exceeds the size limit')
        chunks.append(chunk)


def _default_fetcher(url: str, headers: Dict[str, str]) -> Tuple[int, bytes, Dict[str, str]]:
    """GET with manual redirects: every hop is allowlisted and all hops share one deadline."""
    parsed_url = urllib.parse.urlsplit(url)
    host_l, path_l = (parsed_url.hostname or '').lower(), parsed_url.path.lower()
    if host_l == 'livebench.ai':
        cap = MAX_BYTES['livebench']
    elif 'artificialanalysis.ai' in host_l:
        cap = MAX_BYTES['aa']
    else:
        cap = MAX_BYTES['tbench']
    deadline = time.monotonic() + TOTAL_DEADLINE_S
    opener = urllib.request.build_opener(_NoRedirect(), _DeadlineHTTPS(deadline))
    _check_url(url)
    for _hop in range(MAX_REDIRECTS + 1):
        request = urllib.request.Request(url, headers=_safe_headers(headers))
        try:
            with opener.open(request, timeout=_hop_timeout(deadline)) as resp:
                return int(resp.status), _read_capped(resp, cap, deadline), dict(resp.headers.items())
        except urllib.error.HTTPError as exc:  # Redirects, 304 Not Modified and real errors.
            with exc:  # Closes the connection without reading the body.
                response = dict(exc.headers.items()) if exc.headers else {}
                location = exc.headers.get('Location') if exc.headers else None
                if exc.code not in (301, 302, 303, 307, 308) or not location:
                    return int(exc.code), b'', response
                url = _redirect_target(url, location)
        except urllib.error.URLError as exc:
            reason = exc.reason
            if isinstance(reason, FeedError):
                raise reason from None
            kind = type(reason).__name__ if isinstance(reason, BaseException) else 'URLError'
            raise FeedError('network error: ' + kind) from None
    raise FeedError('too many redirects')


# ---------------------------------------------------------------------------
# Snapshot cache
# ---------------------------------------------------------------------------

def _budget_root(budget_dir: Optional[str]) -> str:
    raw = budget_dir or os.environ.get('AGY_BUDGET_DIR')
    if not raw:
        xdg = os.environ.get('XDG_CACHE_HOME')
        raw = os.path.join(xdg, 'agent-budget') if xdg else os.path.join('~', '.cache', 'agent-budget')
    return os.path.realpath(os.path.expanduser(raw))


def cache_root(budget_dir: Optional[str] = None) -> str:
    return os.path.join(_budget_root(budget_dir), 'benchmark-cache')


def _check_source(source: Any) -> str:
    if source not in SOURCES:
        raise FeedError('unknown source')
    return source


def _read_cache_file(budget_dir: Optional[str], parts: Tuple[str, ...], limit: int) -> bytes:
    """Read a regular file below the budget dir, refusing symlinks at every hop."""
    fd = fleet_compat.open_in_dir_nofollow(
        _budget_root(budget_dir), ('benchmark-cache',) + parts,
        os.O_RDONLY | getattr(os, 'O_BINARY', 0), nonblock=True)
    with os.fdopen(fd, 'rb') as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise FeedError('cache entry is not a regular file')
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise FeedError('cache entry is too large')
    return data


def _read_cache_json(budget_dir: Optional[str], parts: Tuple[str, ...]) -> Dict[str, Any]:
    data = json.loads(_read_cache_file(budget_dir, parts, MAX_CACHE_JSON).decode('utf-8'))
    if not isinstance(data, dict):
        raise FeedError('cache entry is not a JSON object')
    return data


def _read_pointer(source: str, budget_dir: Optional[str]) -> Optional[Dict[str, Any]]:
    try:
        pointer = _read_cache_json(budget_dir, (source, 'current.json'))
    except (OSError, ValueError, FeedError, RecursionError):
        return None
    if (pointer.get('schema_version') != SCHEMA_VERSION or _num(pointer.get('fetched_at')) is None
            or not _valid_snapshot_id(pointer.get('snapshot_id'), source)):
        return None
    return pointer


def _read_manifest(source: str, dir_parts: Tuple[str, ...], snapshot_id: str,
                   budget_dir: Optional[str]) -> Dict[str, Any]:
    manifest = _read_cache_json(budget_dir, (source,) + dir_parts + ('manifest.json',))
    if (manifest.get('schema_version') != SCHEMA_VERSION or manifest.get('source') != source
            or manifest.get('snapshot_id') != snapshot_id
            or not all(isinstance(manifest.get(k), str) and manifest[k] for k in ('edition', 'benchmark', 'as_of'))
            or type(manifest.get('row_count')) is not int):
        raise FeedError('snapshot manifest is invalid')
    return manifest


def _read_snapshot(source: str, dir_parts: Tuple[str, ...], snapshot_id: str,
                   budget_dir: Optional[str]) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """Fully validated snapshot, including the content hash bound into its id."""
    if not _valid_snapshot_id(snapshot_id, source):
        raise FeedError('snapshot id is invalid')
    manifest = _read_manifest(source, dir_parts, snapshot_id, budget_dir)
    raw = _read_cache_file(budget_dir, (source,) + dir_parts + ('observations.jsonl',), MAX_CACHE_ROWS)
    rows = [json.loads(line) for line in raw.decode('utf-8').splitlines()]
    if len(rows) != manifest['row_count'] or len(rows) < MIN_ROWS or not all(map(_valid_row, rows)):
        raise FeedError('snapshot rows are invalid')
    digest = _content_sha(manifest['benchmark'], manifest['edition'], rows)
    if digest[:12] != snapshot_id[-12:] or len({r['row_key'] for r in rows}) != len(rows):
        raise FeedError('snapshot content does not match its id')
    return manifest, rows


def load_current_snapshot(source: str, *, budget_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Current snapshot from cache only; None when absent, corrupt, or reached through a symlink.

    The returned manifest carries `fetched_at` (last successful check) from the pointer.
    """
    if source not in SOURCES:
        return None
    pointer = _read_pointer(source, budget_dir)
    if pointer is None:
        return None
    snapshot_id = pointer['snapshot_id']
    try:
        manifest, rows = _read_snapshot(source, (snapshot_id,), snapshot_id, budget_dir)
    except (OSError, ValueError, FeedError, RecursionError):
        return None
    prev_id, prev = pointer.get('prev_snapshot_id'), None
    if prev_id != snapshot_id and _valid_snapshot_id(prev_id, source):
        try:
            prev = _read_manifest(source, (prev_id,), prev_id, budget_dir)
        except (OSError, ValueError, FeedError, RecursionError):
            prev = None
    return {'manifest': dict(manifest, fetched_at=float(pointer['fetched_at'])), 'rows': rows,
            'prev_manifest': prev}


def _write_file(path: str, text: str) -> None:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_BINARY', 0)
    fd = fleet_compat.open_regular_nofollow(path, flags, 0o600)
    with os.fdopen(fd, 'wb') as stream:
        stream.write(text.encode('utf-8'))
        stream.flush()
        os.fsync(stream.fileno())


def _real_dir(path: str) -> None:
    """Create `path` if missing and refuse a symlink or non-directory in its place."""
    os.makedirs(path, mode=0o700, exist_ok=True)
    if not stat.S_ISDIR(os.lstat(path).st_mode):
        raise FeedError('cache directory is a symlink or not a directory')


@contextlib.contextmanager
def _source_lock(source_dir: str) -> Iterator[None]:
    fd = fleet_compat.open_regular_nofollow(os.path.join(source_dir, '.lock'), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fleet_compat.fcntl.flock(fd, fleet_compat.LOCK_EX)
        try:
            yield
        finally:
            fleet_compat.fcntl.flock(fd, fleet_compat.LOCK_UN)
    finally:
        os.close(fd)


def _prune(source_dir: str, source: str, keep: Sequence[Optional[str]]) -> None:
    """Drop snapshots outside `keep` and staging dirs orphaned by a crash. Best effort."""
    for name in os.listdir(source_dir):
        path = os.path.join(source_dir, name)
        try:
            info = os.lstat(path)
        except OSError:
            continue
        if not stat.S_ISDIR(info.st_mode):
            continue
        orphan = name.startswith('.staging-') and time.time() - info.st_mtime > STALE_STAGING_S
        if orphan or (_valid_snapshot_id(name, source) and name not in keep):
            shutil.rmtree(path, ignore_errors=True)


def _commit(source: str, parsed: Optional[Dict[str, Any]], validators: Dict[str, str], now: float,
            budget_dir: Optional[str], expect_id: Optional[str] = None) -> None:
    """Publish `parsed` (or, when None after a 304, just refresh the pointer's timestamps)."""
    root = cache_root(budget_dir)
    source_dir = os.path.join(root, source)
    _real_dir(root)
    _real_dir(source_dir)
    staging_name = '.staging-{}-{}'.format(os.getpid(), threading.get_ident())
    staging = os.path.join(source_dir, staging_name)
    with _source_lock(source_dir):
        pointer = _read_pointer(source, budget_dir) or {}
        old_id = pointer.get('snapshot_id')
        promoted: Optional[str] = None  # New snapshot directory not yet referenced by current.json.
        try:
            shutil.rmtree(staging, ignore_errors=True)  # Leftover from a reused pid/tid.
            os.mkdir(staging, 0o700)
            if parsed is None:
                if old_id != expect_id:
                    raise FeedError('snapshot changed during a conditional refresh; retry')
                snapshot_id = str(old_id)
            else:
                rows = _finalize_rows(parsed['rows'])
                if not MIN_ROWS <= len(rows) <= MAX_ROWS:
                    raise FeedError('unexpected number of leaderboard rows')
                digest = _content_sha(parsed['benchmark'], parsed['edition'], rows)
                as_of = max(r['date'] for r in rows) or 'undated'
                snapshot_id = '{}@{}#{}'.format(source, as_of, digest[:12])
                manifest = {k: v for k, v in parsed.items() if k != 'rows'}
                manifest.update(
                    schema_version=SCHEMA_VERSION, parser_version=PARSER_VERSION, source=source,
                    snapshot_id=snapshot_id, as_of=as_of, row_count=len(rows), content_sha256=digest,
                    score_unit='pct', source_url=SOURCE_URLS[source], first_fetched_at=now)
                staged = os.path.join(staging, 'snapshot')
                os.mkdir(staged, 0o700)
                _write_file(os.path.join(staged, 'manifest.json'), _dump(manifest) + '\n')
                _write_file(os.path.join(staged, 'observations.jsonl'), ''.join(_dump(r) + '\n' for r in rows))
                _read_snapshot(source, (staging_name, 'snapshot'), snapshot_id, budget_dir)
                final = os.path.join(source_dir, snapshot_id)
                try:
                    _read_snapshot(source, (snapshot_id,), snapshot_id, budget_dir)
                except (OSError, ValueError, FeedError, RecursionError):
                    if os.path.islink(final):
                        raise FeedError('snapshot path is a symlink') from None
                    if os.path.lexists(final):  # Damaged copy: move aside, removed with staging.
                        fleet_compat.atomic_replace(final, os.path.join(staging, 'damaged'))
                    if snapshot_id not in (old_id, pointer.get('prev_snapshot_id')):
                        promoted = final
                    fleet_compat.atomic_replace(staged, final)
            prev_id = pointer.get('prev_snapshot_id') if old_id == snapshot_id else old_id
            current = {
                'schema_version': SCHEMA_VERSION, 'parser_version': PARSER_VERSION, 'source': source,
                'snapshot_id': snapshot_id,
                'prev_snapshot_id': prev_id if _valid_snapshot_id(prev_id, source) else None,
                'fetched_at': now, 'etag': validators.get('etag', ''),
                'last_modified': validators.get('last-modified', ''),
            }
            if source == 'livebench':
                current['csv_etag'] = _clean_text(validators.get('csv_etag', ''), 256)
                current['csv_last_modified'] = _clean_text(validators.get('csv_last_modified', ''), 256)
            _write_file(os.path.join(staging, 'current.json'), _dump(current) + '\n')
            fleet_compat.atomic_replace(os.path.join(staging, 'current.json'),
                                        os.path.join(source_dir, 'current.json'))
            promoted = None
            _prune(source_dir, source, (snapshot_id, current['prev_snapshot_id'])[:KEEP_SNAPSHOTS])
        finally:
            if promoted is not None:
                shutil.rmtree(promoted, ignore_errors=True)
            shutil.rmtree(staging, ignore_errors=True)


def _describe(snapshot: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    manifest = snapshot['manifest'] if snapshot else {}
    prev = (snapshot or {}).get('prev_manifest') or {}
    return {
        'snapshot_id': manifest.get('snapshot_id'), 'edition': manifest.get('edition'),
        'as_of': manifest.get('as_of'), 'row_count': manifest.get('row_count', 0),
        'fetched_at': manifest.get('fetched_at'),
        'edition_changed': bool(prev) and prev['edition'] != manifest.get('edition'),
        'prev_edition': prev.get('edition'),
    }


def refresh_source(source: str, *, force: bool = False, budget_dir: Optional[str] = None,
                   fetcher: Optional[Fetcher] = None, now: Optional[float] = None) -> Dict[str, Any]:
    """Fetch, validate and publish one source (or 'all'). Never raises for feed failures.

    `force` bypasses the 24h TTL; a conditional request is still used when the cached
    snapshot is intact. Any failure leaves the existing snapshot untouched.
    """
    if source == 'all':
        results = {s: refresh_source(s, force=force, budget_dir=budget_dir, fetcher=fetcher, now=now)
                   for s in SOURCES}
        return {'ok': all(r['ok'] for r in results.values()), 'sources': results}

    result: Dict[str, Any] = {'ok': False, 'source': _clean_text(source, 40), 'cached': False,
                              'stale_fallback': False, 'changed': False, 'not_modified': False}
    before: Optional[Dict[str, Any]] = None
    try:
        _check_source(source)
        moment = float(time.time() if now is None else now)
        before = load_current_snapshot(source, budget_dir=budget_dir)
        pointer = (_read_pointer(source, budget_dir) if before else None) or {}
        if before and not force and 0 <= moment - before['manifest']['fetched_at'] < TTL_S:
            result.update(_describe(before), ok=True, cached=True, error=None)
            return result

        accept = 'text/html'
        headers = {'User-Agent': USER_AGENT, 'Accept-Encoding': 'identity', 'Accept': accept}
        if before and pointer.get('parser_version') == PARSER_VERSION:
            for header, key in (('If-None-Match', 'etag'), ('If-Modified-Since', 'last_modified')):
                if isinstance(pointer.get(key), str) and pointer[key]:
                    headers[header] = pointer[key]
        url = _check_url(SOURCE_URLS[source])
        status, body, raw_headers = (fetcher or _default_fetcher)(url, _safe_headers(headers))
        response = {str(k).lower(): _clean_text(v, 256) for k, v in dict(raw_headers or {}).items()}
        if status == 304 and before:
            validators = {'etag': response.get('etag') or str(pointer.get('etag') or ''),
                          'last-modified': str(pointer.get('last_modified') or '')}
            if source == 'livebench':
                member = before['manifest'].get('source_member')
                match = re.fullmatch(r'data/(20[0-9]{6})/table\.csv', member) if isinstance(member, str) else None
                if not match:
                    raise FeedError('LiveBench snapshot has no revalidatable CSV source')
                release = match.group(1)
                fetch = fetcher or _default_fetcher
                csv_req_headers = {'User-Agent': USER_AGENT, 'Accept-Encoding': 'identity', 'Accept': 'text/csv'}
                for header, key in (('If-None-Match', 'csv_etag'), ('If-Modified-Since', 'csv_last_modified')):
                    if isinstance(pointer.get(key), str) and pointer[key]:
                        csv_req_headers[header] = pointer[key]
                csv_url = _check_url('https://livebench.ai/' + str(member))
                csv_status, csv_body, csv_raw = fetch(csv_url, _safe_headers(csv_req_headers))
                csv_resp = {str(k).lower(): _clean_text(v, 256) for k, v in dict(csv_raw or {}).items()}
                if csv_status == 304:
                    validators['csv_etag'] = csv_resp.get('etag') or str(pointer.get('csv_etag') or '')
                    validators['csv_last_modified'] = str(pointer.get('csv_last_modified') or '')
                    _commit(source, None, validators, moment, budget_dir, before['manifest']['snapshot_id'])
                    result.update(cached=True, not_modified=True)
                elif csv_status == 200:
                    if not isinstance(csv_body, bytes) or len(csv_body) > MAX_BYTES['livebench']:
                        raise FeedError('response exceeds the size limit')
                    if csv_resp.get('content-encoding', 'identity').lower() not in ('', 'identity'):
                        raise FeedError('unexpected content encoding')
                    validators['csv_etag'] = csv_resp.get('etag', '')
                    validators['csv_last_modified'] = csv_resp.get('last-modified', '')
                    _commit(source, _parse_livebench(csv_body, release=release), validators, moment, budget_dir)
                else:
                    raise FeedError('unexpected HTTP status {} for LiveBench CSV'.format(int(csv_status)))
            else:
                _commit(source, None, validators, moment, budget_dir, before['manifest']['snapshot_id'])
                result.update(cached=True, not_modified=True)
        elif status == 200:
            if not isinstance(body, bytes) or len(body) > MAX_BYTES[source]:
                raise FeedError('response exceeds the size limit')
            if response.get('content-encoding', 'identity').lower() not in ('', 'identity'):
                raise FeedError('unexpected content encoding')
            if source == 'livebench':
                head = body.lstrip()[:64].lower()
                if b'static/js/main.' in body or head.startswith((b'<!', b'<html')):
                    fetch = fetcher or _default_fetcher
                    js_url = _livebench_js_url(body)
                    js_status, js_body, js_raw = fetch(js_url, _safe_headers({
                        'User-Agent': USER_AGENT, 'Accept-Encoding': 'identity',
                        'Accept': 'application/javascript'}))
                    js_headers = {str(k).lower(): _clean_text(v, 256) for k, v in dict(js_raw or {}).items()}
                    if js_status != 200:
                        raise FeedError('unexpected HTTP status {} for LiveBench JS'.format(int(js_status)))
                    if not isinstance(js_body, bytes) or len(js_body) > MAX_BYTES['livebench']:
                        raise FeedError('response exceeds the size limit')
                    if js_headers.get('content-encoding', 'identity').lower() not in ('', 'identity'):
                        raise FeedError('unexpected content encoding')
                    release = _livebench_latest_release(js_body)
                    csv_url = _check_url('https://livebench.ai/data/{}/table.csv'.format(release))
                    csv_status, csv_body, csv_raw = fetch(csv_url, _safe_headers({
                        'User-Agent': USER_AGENT, 'Accept-Encoding': 'identity', 'Accept': 'text/csv'}))
                    csv_headers = {str(k).lower(): _clean_text(v, 256) for k, v in dict(csv_raw or {}).items()}
                    if csv_status != 200:
                        raise FeedError('unexpected HTTP status {} for LiveBench CSV'.format(int(csv_status)))
                    if not isinstance(csv_body, bytes) or len(csv_body) > MAX_BYTES['livebench']:
                        raise FeedError('response exceeds the size limit')
                    if csv_headers.get('content-encoding', 'identity').lower() not in ('', 'identity'):
                        raise FeedError('unexpected content encoding')
                    csv_validators = dict(
                        response, csv_etag=csv_headers.get('etag', ''),
                        csv_last_modified=csv_headers.get('last-modified', ''))
                    _commit(source, _parse_livebench(csv_body, release=release), csv_validators, moment, budget_dir)
                else:
                    _commit(source, _parse_livebench(body), response, moment, budget_dir)
            else:
                _commit(source, _PARSERS[source](body), response, moment, budget_dir)
        else:
            raise FeedError('unexpected HTTP status {}'.format(int(status)))
        after = load_current_snapshot(source, budget_dir=budget_dir)
        if after is None:
            raise FeedError('published snapshot failed verification')
        old_id = before['manifest']['snapshot_id'] if before else None
        result.update(_describe(after), ok=True, error=None,
                      changed=after['manifest']['snapshot_id'] != old_id)
    except Exception as exc:  # Fail closed: callers always get a structured, sanitized result.
        result.update(_describe(before), ok=False, cached=before is not None,
                      stale_fallback=before is not None, error=_safe_error(exc))
    return result


def feeds_summary(*, budget_dir: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """Cache-only status per source; performs no network access and creates no files."""
    out = {}
    for source in SOURCES:
        snapshot = load_current_snapshot(source, budget_dir=budget_dir)
        info = _describe(snapshot)
        fetched = info['fetched_at']
        info.update(available=snapshot is not None,
                    age_s=None if fetched is None else max(0.0, time.time() - fetched))
        out[source] = info
    return out


# ---------------------------------------------------------------------------
# Model matching
# ---------------------------------------------------------------------------

# Tokens that describe a variant, not a family; sharing only these is not a resemblance.
_VARIANT_TOKENS = frozenset({'pro', 'max', 'mini', 'nano', 'flash', 'lite', 'preview', 'highspeed', 'fast',
                             'large', 'small', 'super', 'code', 'coding'})
_FUZZY_FLOOR = 0.3


def match_candidates(query: str, rows: Sequence[Dict[str, Any]], *, limit: int = 8) -> List[Dict[str, Any]]:
    """Rows ranked exact, then curated alias, then fuzzy suggestion.

    Each result is a row copy plus `match_kind`, `similarity`, `differs_by` and
    `requires_confirmation`. Fuzzy suggestions must never be bound without a user click.
    """
    wanted = _canonical_model(query)
    if not wanted or limit <= 0:
        return []
    resolved, tokens = _ALIASES.get(wanted, wanted), set(wanted.split('-'))
    tokens |= set(resolved.split('-'))
    ranked = []
    for row in rows:
        name = row['canonical_model']
        if name == wanted:
            kind, similarity, differs = 'exact', 1.0, []
        elif _ALIASES.get(name, name) == resolved:
            kind, similarity, differs = 'alias', 1.0, []
        else:
            other = set(name.split('-'))
            family = {t for t in tokens & other if t[0].isalpha()} - _VARIANT_TOKENS
            similarity = (0.7 * len(tokens & other) / len(tokens | other)
                          + 0.3 * difflib.SequenceMatcher(None, resolved, name, autojunk=False).ratio())
            if not family or similarity < _FUZZY_FLOOR:
                continue
            kind, differs = 'fuzzy_suggest', sorted(set(resolved.split('-')) ^ other)
        ranked.append(dict(row, match_kind=kind, similarity=round(similarity, 4), differs_by=differs,
                           requires_confirmation=kind == 'fuzzy_suggest'))
    ranked.sort(key=lambda r: (-r['similarity'], -r['score'], r['row_key']))
    # List every suggested model once before repeating one at its other efforts.
    seen: Dict[str, int] = {}
    order = {'exact': 0, 'alias': 1, 'fuzzy_suggest': 2}
    keyed = []
    for row in ranked:
        repeat = seen.get(row['canonical_model'], 0)
        seen[row['canonical_model']] = repeat + 1
        kind = order[row['match_kind']]
        keyed.append(((kind, repeat if kind == 2 else 0), row))
    keyed.sort(key=lambda item: item[0])  # Stable: keeps the similarity order within a group.
    return [row for _key, row in keyed[:limit]]


# ---------------------------------------------------------------------------
# Relative position
# ---------------------------------------------------------------------------

def _effective_ci(row: Mapping[str, Any]) -> Optional[float]:
    ci95, stderr = _num(row.get('ci95')), _num(row.get('stderr'))
    return ci95 if ci95 is not None else (None if stderr is None else Z95 * stderr)


def _compare(a: Mapping[str, Any], b: Mapping[str, Any]) -> Tuple[int, bool]:
    """(sign of a-b with 0 meaning statistically tied, whether a CI was unavailable)."""
    delta, ci_a, ci_b = a['score'] - b['score'], _effective_ci(a), _effective_ci(b)
    missing = ci_a is None or ci_b is None
    band = 0.0 if ci_a is None or ci_b is None else math.hypot(ci_a, ci_b)
    if abs(delta) < SCORE_EPS or (not missing and abs(delta) <= band):
        return 0, missing
    return (1 if delta > 0 else -1), missing


def _same_harness(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    return a['harness'].casefold() == b['harness'].casefold()


def _tau_b(signs: Sequence[Tuple[int, int]]) -> Tuple[Optional[float], int, int]:
    """Kendall tau-b from per-pair (score sign, tier sign); None when either side is all ties."""
    concordant = sum(1 for x, y in signs if x * y > 0)
    discordant = sum(1 for x, y in signs if x * y < 0)
    untied_x = sum(1 for x, _y in signs if x)
    untied_y = sum(1 for _x, y in signs if y)
    if not untied_x or not untied_y:
        return None, concordant, discordant
    return (concordant - discordant) / math.sqrt(untied_x * untied_y), concordant, discordant


def _measured_tier(agent_id: str, model: str, bench_status: Optional[Mapping[str, Any]]) -> Optional[int]:
    """Boundary tier from a micro_bench record that passed contiguously from L0 on this model.

    Accepts `collect_status()` output or its inner per-agent mapping.
    """
    agents = (bench_status or {}).get('agents', bench_status)
    slot = agents.get(agent_id) if isinstance(agents, Mapping) else None
    micro = slot.get('micro_bench') if isinstance(slot, Mapping) else None
    if not isinstance(micro, Mapping) or micro.get('max_tier') not in TIERS:
        return None
    if _resolved_model(micro.get('model')) != model:
        return None  # The agent was re-pointed after calibration.
    tier, scores = TIERS.index(micro['max_tier']), micro.get('scores_by_tier')
    if not isinstance(scores, Mapping) or not (_num(micro.get('passed')) or 0) > 0:
        return None
    if any((_num(scores.get(t)) or 0.0) <= 0.0 for t in TIERS[:tier + 1]):
        return None
    # Records floor max_tier at L0 even when L0 failed; the scout role reveals that case.
    roles = micro.get('recommended_role_tiers')
    if isinstance(roles, Mapping) and 'scout' in roles and roles['scout'] is None:
        return None
    return tier


def _declared_tier(agent: Mapping[str, Any], baseline: Any) -> Optional[int]:
    """Configured tier from the baseline row, else from the agent's own role map.

    The coding role is preferred; agents without one (review-only) use their highest role tier.
    """
    for origin in (baseline, agent):
        if not isinstance(origin, Mapping):
            continue
        roles = origin.get('roles')
        roles = roles if isinstance(roles, Mapping) else {}
        valid = {k: v for k, v in list(roles.items()) + [('preset', origin.get('preset_tier'))]
                 if type(v) is int and 0 <= v <= 4}
        if valid:
            return valid.get('project-coding', valid.get('preset', max(valid.values())))
    return None


def _local_models(local_agents: Mapping[str, Any], excluded: set, target_agent_id: Optional[str],
                  bench_status: Optional[Mapping[str, Any]],
                  baselines: Optional[Mapping[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """One entry per resolved model, represented by its best-evidenced agent."""
    grouped: Dict[str, List[Tuple[Tuple[int, int, str], Dict[str, Any]]]] = {}
    for agent_id, agent in local_agents.items():
        if agent_id == target_agent_id or not isinstance(agent, Mapping):
            continue
        model = _resolved_model(agent.get('model'))
        if not model or model in excluded:
            continue
        tier, evidence = _measured_tier(agent_id, model, bench_status), 'measured'
        if tier is None:
            tier, evidence = _declared_tier(agent, (baselines or {}).get(agent_id)), 'declared'
        quality = 0 if evidence == 'measured' else (1 if tier is not None else 2)
        grouped.setdefault(model, []).append(((quality, len(agent_id), agent_id), {
            'agent_id': agent_id, 'evidence_kind': evidence, 'tier': tier,
            'effort': _normalize_effort(agent.get('default_thinking'))}))
    out = {}
    for model, entries in grouped.items():
        entries.sort(key=lambda e: e[0])
        out[model] = dict(entries[0][1], agent_ids=sorted(e[1]['agent_id'] for e in entries))
    return out


def _find_target(target_row: Mapping[str, Any], rows: Sequence[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The snapshot's own copy of the target; None when it came from another snapshot."""
    score = _num(target_row.get('score'))
    for row in rows:
        if (row['row_key'] == target_row.get('row_key') and score is not None
                and row['canonical_model'] == target_row.get('canonical_model')
                and abs(row['score'] - score) < SCORE_EPS):
            return row
    return None


def compute_relative_position(target_row: Dict[str, Any], snapshot: Dict[str, Any],
                              local_agents: Dict[str, Dict[str, Any]], *,
                              bench_status: Optional[Dict[str, Any]] = None,
                              baselines: Optional[Dict[str, Dict[str, Any]]] = None,
                              target_agent_id: Optional[str] = None) -> Dict[str, Any]:
    """Place one leaderboard row among locally configured models within a single snapshot.

    Advisory only. Anchor `local_tier` values are the anchors' own integer tiers; no tier
    is ever derived or interpolated for the target. `percentile` is a 0..1 fraction.
    """
    manifest, rows = snapshot['manifest'], snapshot['rows']
    result: Dict[str, Any] = {
        'status': 'unanchored', 'matched_anchors_k': 0, 'board_rank': None, 'board_n': len(rows),
        'percentile': None, 'edition': manifest.get('edition'), 'snapshot_id': manifest.get('snapshot_id'),
        'as_of': manifest.get('as_of'), 'target_score': _num(target_row.get('score')),
        'target_ci95': _effective_ci(target_row), 'target_effort': target_row.get('effort') or 'unknown',
        'target_harness': target_row.get('harness') or 'unknown', 'above': [], 'below': [], 'tied': [],
        'tau_b': None, 'concordant_pairs': 0, 'discordant_pairs': 0, 'anchor_envelope': None,
        'cohort_note': '', 'advisory_only': True,
    }
    target = _find_target(target_row, rows)
    if target is None:
        result['cohort_note'] = 'Selected row is not part of this snapshot; pick the model again.'
        return result

    scores = [r['score'] for r in rows]
    higher = sum(1 for s in scores if s - target['score'] >= SCORE_EPS)
    lower = sum(1 for s in scores if target['score'] - s >= SCORE_EPS)
    equal = len(scores) - higher - lower
    result.update(board_rank=higher + 1, percentile=(lower + 0.5 * equal) / len(scores))

    excluded = {_ALIASES.get(target['canonical_model'], target['canonical_model'])}
    if target_agent_id and isinstance(local_agents.get(target_agent_id), Mapping):
        excluded.add(_resolved_model(local_agents[target_agent_id].get('model')))
    models = _local_models(local_agents, excluded, target_agent_id, bench_status, baselines)

    by_model: Dict[str, List[Dict[str, Any]]] = {}
    for row in rows:
        name = _ALIASES.get(row['canonical_model'], row['canonical_model'])
        if name in models:
            by_model.setdefault(name, []).append(row)

    notes, effort = [], target['effort']
    if effort == 'unknown':
        notes.append('Target effort is unknown; anchors may use different efforts.')
    else:
        same = {m: [r for r in rs if r['effort'] == effort] for m, rs in by_model.items()}
        same = {m: rs for m, rs in same.items() if rs}
        if same:
            if len(same) < len(by_model):
                notes.append('{} local model(s) skipped: no {} effort row.'.format(
                    len(by_model) - len(same), effort))
            by_model = same
        elif by_model:
            notes.append('No local model has a {} effort row; anchors use other efforts and are '
                         'not like-for-like.'.format(effort))

    anchors: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
    for model in sorted(by_model):
        local = models[model]
        # Closest configuration first, then the newest result.
        row = max(by_model[model], key=lambda r: (_same_harness(r, target),
                                                  r['effort'] == local['effort'], r['date'], r['score'],
                                                  r['row_key']))
        sign, ci_missing = _compare(row, target)
        tier = local['tier']
        entry = {
            'agent_id': local['agent_id'], 'agent_ids': local['agent_ids'], 'canonical_model': model,
            'model_label': row['model_label'], 'row_key': row['row_key'], 'score': row['score'],
            'ci95': _effective_ci(row), 'delta': round(row['score'] - target['score'], 6),
            'effort': row['effort'], 'harness': row['harness'], 'evidence_kind': local['evidence_kind'],
            'local_tier': None if tier is None else TIERS[tier], 'ci_unavailable': ci_missing,
        }
        result['above' if sign > 0 else 'below' if sign < 0 else 'tied'].append(entry)
        anchors.append((row, entry))
    for side in ('above', 'below', 'tied'):
        result[side].sort(key=lambda e: (abs(e['delta']), e['agent_id']))

    if not all(_same_harness(r, target) for r, _e in anchors):
        notes.append('Harness differs between target and some anchors.')
    if any(e['ci_unavailable'] for _r, e in anchors):
        notes.append('Confidence intervals are unavailable for some comparisons; order there is nominal.')
    if len({e['evidence_kind'] for _r, e in anchors}) > 1:
        notes.append('Anchor tiers mix measured and declared evidence.')

    count = len(anchors)
    result['matched_anchors_k'] = count
    if count == 1:
        result['status'] = 'single_anchor'
    elif count >= 2:
        result['status'] = 'weak_bracket'
    tiered = [(row, TIERS.index(e['local_tier'])) for row, e in anchors if e['local_tier'] is not None]
    if count >= 3:
        signs = [(_compare(a, b)[0], (ta > tb) - (ta < tb))
                 for i, (a, ta) in enumerate(tiered) for b, tb in tiered[i + 1:]]
        tau, result['concordant_pairs'], result['discordant_pairs'] = _tau_b(signs)
        result['tau_b'] = tau
        if len(tiered) < 3 or tau is None:
            # Too few tiers, or no variation: agreement is unknown rather than poor.
            notes.append('Rank agreement cannot be assessed from the available anchor tiers.')
        elif tau < 0.5:
            result['status'] = 'discordant'
        elif len(tiered) >= 5 and tau >= 0.8:
            result['status'] = 'consistent_advisory'
        else:
            result['status'] = 'anchored_advisory'
    if anchors:
        lower_a = result['below'][0] if result['below'] else None
        upper_a = result['above'][0] if result['above'] else None
        result['anchor_envelope'] = {
            'score_min': min(e['score'] for _r, e in anchors), 'score_max': max(e['score'] for _r, e in anchors),
            'nearest_below': lower_a and {k: lower_a[k] for k in ('agent_id', 'score', 'local_tier')},
            'nearest_above': upper_a and {k: upper_a[k] for k in ('agent_id', 'score', 'local_tier')},
        }
    result['cohort_note'] = ' '.join(notes)
    return result


_MATCH_CANDIDATE_KEYS = ('row_key', 'model_label', 'effort', 'harness', 'score', 'ci95', 'date')
_POSITION_SUMMARY_KEYS = ('board_rank', 'board_n', 'percentile', 'status', 'matched_anchors_k',
                          'tau_b', 'cohort_note')


def _compact_candidate(row: Optional[Mapping[str, Any]]) -> Optional[Dict[str, Any]]:
    return None if row is None else {k: row.get(k) for k in _MATCH_CANDIDATE_KEYS}


def load_new_model_matches(*, budget_dir: Optional[str] = None) -> Dict[str, Any]:
    """Cached unrated-agent leaderboard matches; cache-only, symlink-safe, never writes."""
    try:
        root = cache_root(budget_dir)
        path = os.path.join(root, MATCH_CACHE_NAME)
        info = os.lstat(path)
        if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_CACHE_JSON:
            return {}
        data = _read_cache_json(budget_dir, (MATCH_CACHE_NAME,))
    except (OSError, ValueError, FeedError, RecursionError):
        return {}
    return {source: entry for source, entry in data.items()
            if source in SOURCES and isinstance(entry, dict)}


def match_unrated_agents(local_agents: Mapping[str, Any], rated_counts: Optional[Mapping[str, Any]],
                         *, sources: Optional[Sequence[str]] = None,
                         budget_dir: Optional[str] = None,
                         bench_status: Optional[Dict[str, Any]] = None,
                         baselines: Optional[Dict[str, Dict[str, Any]]] = None,
                         now: Optional[float] = None, persist: bool = True) -> Dict[str, Any]:
    """Match only locally unrated agents to cached leaderboards (advisory, zero routing weight).

    Single exact/alias matches (and multi-effort ones uniquely resolved by default_thinking)
    are selected automatically with their relative position. Fuzzy-only or ambiguous matches
    stay `needs_confirm` and are never auto-bound. Rated agents are never matched.
    """
    target_sources = tuple(dict.fromkeys(s for s in (sources or SOURCES) if s in SOURCES))
    agents = {aid: entry for aid, entry in (local_agents.items() if isinstance(local_agents, Mapping) else ())
              if isinstance(aid, str) and isinstance(entry, Mapping)}
    rated_map = rated_counts if isinstance(rated_counts, Mapping) else {}
    unrated_ids: List[str] = []
    skipped_rated_count = 0
    for aid in sorted(agents):
        try:
            n_rated = int(rated_map.get(aid, 0) or 0)
        except (TypeError, ValueError):
            n_rated = 0
        if n_rated > 0:
            skipped_rated_count += 1
        else:
            unrated_ids.append(aid)

    moment = float(time.time() if now is None else now)
    produced: Dict[str, Any] = {}
    for source in target_sources:
        snapshot = load_current_snapshot(source, budget_dir=budget_dir)
        if snapshot is None:
            continue
        rows = snapshot['rows']
        matches: Dict[str, Any] = {}
        matched_count = needs_confirm_count = no_match_count = 0
        for aid in unrated_ids:
            agent = agents[aid]
            candidates = match_candidates(agent.get('model') or '', rows, limit=max(8, len(rows)))
            certain = [c for c in candidates if c['match_kind'] in ('exact', 'alias')]
            fuzzy = [c for c in candidates if c['match_kind'] not in ('exact', 'alias')]
            selected: Optional[Dict[str, Any]] = None
            if len(certain) == 1:
                selected, status = certain[0], 'matched'
            elif len(certain) > 1:
                eff = _normalize_effort(agent.get('default_thinking'))
                eff_hits = [c for c in certain if eff != 'unknown' and c['effort'] == eff]
                if len(eff_hits) == 1:
                    selected, status = eff_hits[0], 'effort_matched'
                else:
                    status = 'needs_confirm'
            elif candidates:
                status = 'needs_confirm'
            else:
                status = 'no_match'

            compact_pos = None
            if selected is not None:
                pos = compute_relative_position(
                    selected, snapshot, dict(agents), bench_status=bench_status,
                    baselines=baselines, target_agent_id=aid)
                compact_pos = {k: pos.get(k) for k in _POSITION_SUMMARY_KEYS}
                for side in ('below', 'above', 'tied'):
                    compact_pos[side] = list(pos.get(side) or ())[:2]

            if status in ('matched', 'effort_matched'):
                matched_count += 1
            elif status == 'needs_confirm':
                needs_confirm_count += 1
            else:
                no_match_count += 1
            top = selected if selected is not None else (candidates[0] if candidates else None)
            matches[aid] = {
                'model': str(agent.get('model') or ''),
                'default_thinking': str(agent.get('default_thinking') or ''),
                'status': status,
                'candidate_count': len(certain) + len(fuzzy[:8]),
                'selected_row_key': selected['row_key'] if selected else None,
                'match_kind': selected['match_kind'] if selected else (candidates[0]['match_kind'] if candidates else ''),
                'top_candidate': _compact_candidate(top),
                'position': compact_pos,
                'candidates': [_compact_candidate(c) for c in candidates[:4]] if status == 'needs_confirm' else [],
            }

        manifest = snapshot['manifest']
        produced[source] = {
            'source': source, 'snapshot_id': manifest['snapshot_id'],
            'edition': manifest.get('edition'), 'as_of': manifest.get('as_of'),
            'matched_at': moment, 'checked_unrated_count': len(unrated_ids),
            'skipped_rated_count': skipped_rated_count, 'matched_count': matched_count,
            'needs_confirm_count': needs_confirm_count, 'no_match_count': no_match_count,
            'matches': matches,
        }

    if persist and produced:
        root = cache_root(budget_dir)
        _real_dir(root)
        target = os.path.join(root, MATCH_CACHE_NAME)
        staging = os.path.join(root, '.staging-matches-{}-{}.json'.format(os.getpid(), threading.get_ident()))
        lock_fd = fleet_compat.open_regular_nofollow(
            os.path.join(root, '.new-model-matches.lock'), os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fleet_compat.fcntl.flock(lock_fd, fleet_compat.LOCK_EX)
            try:
                merged = dict(load_new_model_matches(budget_dir=budget_dir))
                for src, rec in produced.items():
                    cur = load_current_snapshot(src, budget_dir=budget_dir)
                    if cur is None or cur['manifest']['snapshot_id'] != rec['snapshot_id']:
                        continue
                    existing = merged.get(src)
                    if isinstance(existing, dict) and existing.get('snapshot_id') == rec['snapshot_id']:
                        try:
                            prev_at = float(existing.get('matched_at') or 0)
                        except (TypeError, ValueError):
                            prev_at = 0.0
                        if rec['matched_at'] < prev_at:
                            continue
                    merged[src] = rec

                payload = _dump(merged) + '\n'
                if len(payload.encode('utf-8')) > MAX_CACHE_JSON:
                    compacted = {
                        src: dict(rec, matches={
                            aid: dict(entry, position=None, candidates=[])
                            for aid, entry in (rec.get('matches') or {}).items()
                            if isinstance(entry, dict)
                        }) if isinstance(rec, dict) else rec
                        for src, rec in merged.items()
                    }
                    compact_payload = _dump(compacted) + '\n'
                    if len(compact_payload.encode('utf-8')) > MAX_CACHE_JSON:
                        return produced  # Keep the last good cache file rather than writing an oversized one.
                    payload = compact_payload
                if os.path.lexists(staging):
                    os.unlink(staging)
                _write_file(staging, payload)
                fleet_compat.atomic_replace(staging, target)
                return merged
            finally:
                fleet_compat.fcntl.flock(lock_fd, fleet_compat.LOCK_UN)
        finally:
            os.close(lock_fd)
            try:
                if os.path.lexists(staging):
                    os.unlink(staging)
            except OSError:
                pass
    return produced


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description='Opt-in external benchmark leaderboard feeds (advisory only).')
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument('--refresh', choices=SOURCES + ('all',), help='fetch a source (network)')
    action.add_argument('--summary', action='store_true', help='show cached snapshot status (no network)')
    action.add_argument('--match', metavar='MODEL', help='match a model against cached rows (no network)')
    action.add_argument('--self-test', action='store_true', help='run offline self-tests')
    parser.add_argument('--source', choices=SOURCES, default='tbench', help='source used by --match')
    parser.add_argument('--force', action='store_true', help='ignore the 24h TTL for --refresh')
    args = parser.parse_args(argv)
    if args.self_test:
        return _self_test()
    if args.refresh:
        out: Any = refresh_source(args.refresh, force=args.force)
    elif args.summary:
        out = feeds_summary()
    else:
        snapshot = load_current_snapshot(args.source)
        out = match_candidates(args.match, snapshot['rows']) if snapshot else []
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0 if not args.refresh or out['ok'] else 1


# ---------------------------------------------------------------------------
# Offline self-tests (temp budget dir, mock fetcher, no network)
# ---------------------------------------------------------------------------

_AUDIT: Dict[str, Any] = {'live': None, 'hits': [], 'net': [], 'installed': False}


def _audit_hook(event: str, args: Tuple[Any, ...]) -> None:
    live = _AUDIT['live']
    if live is None:
        return
    if event in ('socket.connect', 'socket.getaddrinfo', 'socket.gethostbyname', 'urllib.Request'):
        _AUDIT['net'].append(event)
        raise RuntimeError('network access attempted during self-test')
    if event == 'open' or event.startswith(('os.', 'shutil.')):
        for arg in args:
            if isinstance(arg, str) and (arg == live or arg.startswith(live + os.sep)):
                _AUDIT['hits'].append(event)


def _fx_tbench(version: str = '4.1', rows: int = 12, bump: float = 0.0, *, drop: str = '',
               boards: Sequence[Tuple[str, int]] = ()) -> bytes:
    """Synthetic page mirroring the live layout: a flight stream split across push() chunks."""
    names = ['GPT-6.1 Sol', 'GPT-6.1 Terra', 'Kimi K3', 'Opus 5.5', 'Gemini 3.8 Flash', 'GLM-5.3-Flash']

    def board(ver: str, count: int) -> Dict[str, Any]:
        entries = []
        for i in range(count):
            name = names[i] if i < len(names) else 'Filler {}'.format(i)
            meta = {'date': '2026-09-{:02d}'.format(i % 27 + 1), 'reasoning_effort': 'max',
                    'model_display': {'label': name, 'url': 'https://example.com'},
                    'agent_display': {'label': 'Codex', 'url': 'https://example.com'}}
            metrics = {'accuracy': 70 - i * 2 + bump, 'accuracy_ci95_half_width': 2.5,
                       'total_cost_usd': 100 + i, 'display_cost': '$$1'}
            meta.pop(drop, None)
            metrics.pop(drop, None)
            entries.append({'id': str(i), 'status': 'display', 'metadata': meta, 'metrics': metrics})
        return {'leaderboard': {'package': 'terminal-bench/terminal-bench', 'name': ver.replace('.', '-') + '-0',
                                'title': 'Terminal-Bench ' + ver, 'updated_at': '2026-12-22T00:00:00+00:00'},
                'rows': entries}

    stream = 'd:null\n' + ''.join('{:x}:{}\n'.format(i + 39, json.dumps(board(v, n)))
                                  for i, (v, n) in enumerate(boards or [(version, rows)]))
    cut = len(stream) // 2
    pushes = ''.join('<script>self.__next_f.push({})</script>'.format(json.dumps([1, part]))
                     for part in (stream[:cut], stream[cut:]))
    return ('<html><script>(self.__next_f=self.__next_f||[]).push([0])</script>' + pushes + '</html>').encode()


def _fx_row(model: str, score: float, ci: Optional[float] = 1.0, effort: str = 'max',
            stderr: Optional[float] = None, harness: str = 'h') -> Dict[str, Any]:
    return _make_row(label=model, model=model, effort=effort, harness=harness, score=score, ci95=ci,
                     stderr=stderr, cost_usd=None, date='2026-09-01', verified=None)


def _fx_snapshot(*rows: Dict[str, Any]) -> Dict[str, Any]:
    return {'manifest': {'edition': '4.1', 'snapshot_id': 'tbench@2026-09-01#' + '0' * 12,
                         'as_of': '2026-09-01'}, 'rows': _finalize_rows(rows), 'prev_manifest': None}


def _self_test() -> int:
    import tempfile
    import warnings
    from unittest import mock

    tests: List[Tuple[str, bool]] = []

    def check(name: str, fn: Callable[[], Any]) -> None:
        try:
            tests.append((name, bool(fn())))
        except Exception as exc:
            tests.append(('{} ({}: {})'.format(name, type(exc).__name__, exc), False))

    def raises(fn: Callable[[], Any], text: str = '') -> bool:
        try:
            fn()
        except FeedError as exc:
            return text in str(exc)
        return False

    def serve(body: bytes, status: int = 200, headers: Optional[Dict[str, str]] = None) -> Any:
        return mock.Mock(side_effect=lambda url, hdrs: (status, body, headers or {}))

    if not _AUDIT['installed']:
        sys.addaudithook(_audit_hook)
        _AUDIT['installed'] = True
    live = os.path.realpath(os.path.join(os.path.expanduser('~'), '.cache', 'agent-budget'))
    _AUDIT.update(live=live, hits=[], net=[])
    caught: List[Any] = []
    try:
        with tempfile.TemporaryDirectory() as td, warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            env = {'AGY_BUDGET_DIR': os.path.join(td, 'budget'), 'HOME': td, 'AA_API_KEY': 'aa-secret-value'}
            with mock.patch.dict(os.environ, env):
                _test_parsers(check, raises)
                _test_cache(check, raises, serve, td)
                _test_matching(check)
                _test_position(check)
                _test_new_model_matches(check, td)
                _test_match_hardening(check, td)
                _test_network(check, raises)
    finally:
        _AUDIT['live'] = None
    check('isolation: no network events were raised', lambda: not _AUDIT['net'])
    check('isolation: live budget cache was never opened or listed', lambda: not _AUDIT['hits'])
    check('no Python warnings were emitted', lambda: not caught)

    for name, ok in tests:
        print('[{}] {}'.format('PASS' if ok else 'FAIL', name))
    passed = sum(1 for _name, ok in tests if ok)
    print('Summary: {}/{} passed'.format(passed, len(tests)))
    return 0 if passed == len(tests) else 1


def _test_parsers(check: Any, raises: Any) -> None:
    parsed = _parse_tbench(_fx_tbench())
    first = parsed['rows'][0]
    check('tbench: flight JSON split across chunks parses', lambda: (
        parsed['edition'] == '4.1' and len(parsed['rows']) == 12 and first['canonical_model'] == 'gpt-6.1-sol'
        and first['score'] == 70.0 and first['ci95'] == 2.5 and first['effort'] == 'max'
        and first['harness'] == 'Codex' and first['cost_usd'] == 100.0 and first['date'] == '2026-09-01'))
    check('tbench: Claude labels gain their family prefix', lambda: (
        parsed['rows'][3]['canonical_model'] == 'claude-opus-5.5'))
    check('tbench: newest edition wins numerically (4.10 > 4.9)', lambda: _parse_tbench(
        _fx_tbench(boards=[('4.10', 12), ('4.9', 14)]))['edition'] == '4.10')
    check('tbench: near-empty new edition does not displace a full one', lambda: _parse_tbench(
        _fx_tbench(boards=[('4.1', 12), ('4.2', 3)]))['edition'] == '4.1')
    check('tbench: slug supplies the version when the title has none', lambda: (
        _tbench_version({'title': 'Terminal-Bench', 'name': '4-2-0'}) == (4, 2)))
    check('tbench: fewer than 10 rows is rejected', lambda: raises(
        lambda: _parse_tbench(_fx_tbench(rows=9)), 'at least 10'))
    for field in ('accuracy', 'date', 'model_display', 'agent_display', 'reasoning_effort'):
        check('tbench: missing {} is rejected'.format(field), lambda field=field: raises(
            lambda: _parse_tbench(_fx_tbench(drop=field)), 'missing'))
    check('tbench: out-of-range score is rejected', lambda: raises(
        lambda: _parse_tbench(_fx_tbench(bump=40)), '0..100'))

    arabic = '\u0662\u0660\u0662\u0666-\u0660\u0669-\u0660\u0661'
    check('dates and snapshot ids accept ASCII digits only', lambda: (
        _date('2026-09-01T00:00') == '2026-09-01' and _date(arabic) == '' and _num('\u0667') is None
        and _valid_snapshot_id('tbench@2026-09-01#0123456789ab', 'tbench')
        and not _valid_snapshot_id('tbench@' + arabic + '#0123456789ab', 'tbench')))
    long_rows = [_fx_row('m' * 150 + tail, score, harness='h' * 80, effort='e' * 24)
                 for tail, score in (('a', 1), ('b', 2), ('a', 3))]
    keys = [r['row_key'] for r in _finalize_rows(long_rows)]
    pinned = _bounded_key('k' * 200 + 'a')
    check('row keys stay within 200 characters, unique and order-independent', lambda: (
        len(set(keys)) == len(keys) and all(len(k) == MAX_ROW_KEY for k in keys)
        and keys == [r['row_key'] for r in _finalize_rows(long_rows[::-1])]))
    check('long row keys end in a deterministic 12-character digest of the full key', lambda: (
        pinned == 'k' * 187 + '~' + hashlib.sha256(b'k' * 200 + b'a').hexdigest()[:12]
        and pinned != _bounded_key('k' * 200 + 'b') and _bounded_key('k' * 200) == 'k' * 200))
    row = _finalize_rows([_fx_row('model', 50)])[0]
    check('cached rows: native numbers and nulls are valid', lambda: (
        _valid_row(row) and _valid_row(dict(row, score=50, ci95=None, cost_usd=0))))
    for field, values in (('score', ('50', True, None, -1, 101, float('nan'), 10 ** 400, [])),
                          ('ci95', ('1.0', True, -1, {})), ('stderr', ('0.5', False)), ('cost_usd', ('3', 'x')),
                          ('verified', (1, 'true')), ('date', (arabic, '2026-09-01T00', 5)),
                          ('row_key', ('k' * 201, ''))):
        check('cached rows: corrupt {} fails closed without raising'.format(field), lambda field=field, values=values: (
            not any(_valid_row(dict(row, **{field: value})) for value in values)))

    aa_rows = [
        {'id': 'aa-{}'.format(i), 'agentName': 'Antigravity CLI',
         'model': {'release': {'shortName': 'Gemini Helium'}, 'effort': {'slug': 'high'}},
         'shortLabel': 'Antigravity CLI - Gemini Helium (high)',
         'indexScore': 0.5 + i * 0.01, 'mean': {'costUsd': 0.42},
         'versions': {'v': {'max': {'dateReleased': '2026-12-20'}}}}
        for i in range(10)
    ]
    aa_html = ('<script>self.__next_f.push([1,' + json.dumps('x:"benchmarkRows":' + json.dumps(aa_rows)) + '])</script>').encode('utf-8')
    aa_parsed = _parse_aa(aa_html)
    check('aa: parses Flight benchmarkRows and scales 0..1 score to pct', lambda: (
        len(aa_parsed['rows']) == 10 and aa_parsed['rows'][0]['score'] == 50.0
        and aa_parsed['rows'][0]['harness'] == 'Antigravity CLI'
        and aa_parsed['rows'][0]['effort'] == 'high'
        and aa_parsed['rows'][0]['date'] == '2026-12-20'))
    check('aa: deduplicates repeated ids across rows and benchmarkRows', lambda: (
        len(_parse_aa(('<script>self.__next_f.push([1,' + json.dumps(
            '"rows":' + json.dumps(aa_rows[:2]) + ',"benchmarkRows":' + json.dumps(aa_rows)) + '])</script>').encode('utf-8'))['rows']) == 10))
    lb_csv = ('model,coding,math\n' + '\n'.join(
        'GPT-5.2-{},{}.5,90'.format(i, 60 + i) for i in range(11)) + '\nModelBlank,,90\n\n').encode('utf-8')
    check('livebench: blank coding cells and blank lines are skipped and a model is required', lambda: (
        len(_parse_livebench(lb_csv, release='20261216')['rows']) == 11
        and raises(lambda: _parse_livebench(('model,coding\n' + '\n'.join(
            'm{},50'.format(i) for i in range(10)) + '\n,55\n').encode('utf-8'), release='20261216'))))
    lb_parsed = _parse_livebench(lb_csv, release='20261216')
    check('livebench: parses CSV coding scores with release metadata', lambda: (
        len(lb_parsed['rows']) == 11 and lb_parsed['edition'] == '2.0 coding (2026-12-16)'
        and lb_parsed['rows'][0]['date'] == '2026-12-16'
        and lb_parsed['rows'][0]['harness'] == 'LiveBench 2.0'
        and lb_parsed['rows'][0]['effort'] == 'unknown'
        and lb_parsed['rows'][0]['model_label'] == 'GPT-5.2-0'
        and lb_parsed['rows'][0]['canonical_model'] == 'gpt-5.2-0'
        and lb_parsed['rows'][0]['verified'] is None
        and lb_parsed['source_member'] == 'data/20261216/table.csv'
        and _parse_livebench(lb_csv)['edition'] == '2.0 coding'
        and _parse_livebench(lb_csv)['rows'][0]['date'] == ''))
    lb_good_rows = '\n'.join('m{},50'.format(i) for i in range(10))
    check('livebench: rejects non-numeric and out-of-range coding scores', lambda: all(
        raises(lambda bad=bad: _parse_livebench(('model,coding\n' + lb_good_rows + '\n' + bad + '\n').encode('utf-8')))
        for bad in ('bad,abc', 'bad,nan', 'bad,inf', 'bad,-1', 'bad,100.5')))
    check('livebench: rejects missing coding column and too few rows', lambda: (
        raises(lambda: _parse_livebench(('model,score\n' + lb_good_rows + '\n').encode('utf-8')), 'coding')
        and raises(lambda: _parse_livebench(('model,coding\n' + '\n'.join(
            'm{},50'.format(i) for i in range(9)) + '\n').encode('utf-8')), 'fewer than 10')))
    check('livebench: rejects duplicate required headers and wide headers', lambda: (
        raises(lambda: _parse_livebench(('model,model,coding\n' + lb_good_rows + '\n').encode('utf-8')), 'duplicate')
        and raises(lambda: _parse_livebench(('model,coding,coding\n' + lb_good_rows + '\n').encode('utf-8')), 'duplicate')
        and raises(lambda: _parse_livebench((
            'model,coding,' + ','.join('c{}'.format(i) for i in range(255)) + '\n'
            + '\n'.join('m{},50,{}'.format(i, ','.join(['1'] * 255)) for i in range(10)) + '\n').encode('utf-8')),
            'too many columns')))
    check('livebench: rejects short or wide mismatched data rows', lambda: (
        raises(lambda: _parse_livebench(('model,coding,extra\n' + lb_good_rows.replace(',50', ',50,x') + '\nshort,50\n').encode('utf-8')), 'width')
        and raises(lambda: _parse_livebench(('model,coding\n' + lb_good_rows + '\nwide,50,extra\n').encode('utf-8')), 'width')))
    lb_html = b'<html><body><script type="module" src="./static/js/main.Abc_123-x.js"></script></body></html>'
    lb_js = b'const x=1;Yt=["20260601","20261216","20260101"];function f(){}'
    check('livebench: discovers main JS bundle URL and latest release', lambda: (
        _livebench_js_url(lb_html) == 'https://livebench.ai/static/js/main.Abc_123-x.js'
        and _livebench_js_url(b'<script src="/static/js/main.Z9.js"></script>') == 'https://livebench.ai/static/js/main.Z9.js'
        and _livebench_latest_release(lb_js) == '20261216'
        and _livebench_latest_release(b'const RELEASE_IDS=["20260101","20260202"];') == '20260202'))
    check('livebench: rejects missing JS bundle URL or release list', lambda: (
        raises(lambda: _livebench_js_url(b'<html>no script</html>'), 'JS bundle')
        and raises(lambda: _livebench_latest_release(b'const other=[1,2,3];'), 'release')))
    check('livebench: unclosed repeated Yt=[ rejects in linear time and skips invalid dates', lambda: (
        raises(lambda: _livebench_latest_release(('Yt=[' * 50000).encode('ascii')), 'release')
        and _livebench_latest_release(
            b'x Yt=["20261216" junk Yt=["20269999","20261220","20271345","20260229","20240101"]') == '20261220'
        and _livebench_latest_release(b'Yt=["20261216","20269999"]') == '20261216'))


def _test_cache(check: Any, raises: Any, serve: Any, td: str) -> None:
    base = os.path.join(td, 'budget')
    check('cache: summary and load on a missing dir create nothing', lambda: (
        all(not v['available'] and v['row_count'] == 0 for v in feeds_summary().values())
        and all(load_current_snapshot(s) is None for s in SOURCES) and not os.path.exists(base)))
    down = refresh_source('tbench', fetcher=_mock_raise(OSError(61, 'Connection refused', '/private/path')))
    check('refresh: first-ever failure is sanitized and creates nothing', lambda: (
        not down['ok'] and not down['cached'] and not down['stale_fallback'] and 'private' not in down['error']
        and not os.path.exists(base)))
    check('cache_root: honors the env and explicit budget dirs', lambda: (
        cache_root() == os.path.join(os.path.realpath(base), 'benchmark-cache')
        and cache_root(td) == os.path.join(os.path.realpath(td), 'benchmark-cache')))

    tdir = os.path.join(cache_root(), 'tbench')

    def snapshots() -> List[str]:
        return sorted(n for n in os.listdir(tdir) if n.startswith('tbench@'))

    def no_staging() -> bool:
        return not [n for n in os.listdir(tdir) if 'staging' in n]

    fetch = serve(_fx_tbench(), headers={'ETag': '"v1"'})
    one = refresh_source('tbench', fetcher=fetch, now=1000.0)
    loaded = load_current_snapshot('tbench')
    check('refresh: publishes a verified snapshot', lambda: (
        one['ok'] and one['changed'] and one['edition'] == '4.1' and _valid_snapshot_id(one['snapshot_id'], 'tbench')
        and one['as_of'] == '2026-09-12' and sorted(os.listdir(os.path.join(tdir, one['snapshot_id'])))
        == ['manifest.json', 'observations.jsonl'] and no_staging()))
    check('load: rows follow the documented schema with unique keys', lambda: (
        len(loaded['rows']) == 12 and all(set(r) == ROW_KEYS for r in loaded['rows'])
        and len({r['row_key'] for r in loaded['rows']}) == 12 and loaded['prev_manifest'] is None))
    fresh = refresh_source('tbench', fetcher=fetch, now=1000.0 + TTL_S - 1)
    check('refresh: TTL serves cache without a fetch', lambda: (
        fresh['ok'] and fresh['cached'] and fetch.call_count == 1))
    not_modified = serve(b'', 304)
    cond = refresh_source('tbench', fetcher=not_modified, now=1000.0 + TTL_S)
    check('refresh: expiry sends If-None-Match and a 304 renews the pointer', lambda: (
        cond['ok'] and cond['not_modified'] and cond['fetched_at'] == 1000.0 + TTL_S
        and not_modified.call_args[0][1]['If-None-Match'] == '"v1"'
        and _read_pointer('tbench', None)['etag'] == '"v1"'))

    pointer_path = os.path.join(tdir, 'current.json')

    def pointer_bytes() -> bytes:
        with open(pointer_path, 'rb') as stream:
            return stream.read()

    before = pointer_bytes()
    failures = {
        'malformed HTML': serve(b'<html>redesigned</html>'), 'HTTP 503': serve(b'', 503),
        'too few rows': serve(_fx_tbench(rows=4)), 'missing field': serve(_fx_tbench(drop='accuracy')),
        'network error': _mock_raise(TimeoutError()), 'oversized body': serve(b'x' * (MAX_BYTES['tbench'] + 1)),
        'gzip body': serve(_fx_tbench(), headers={'Content-Encoding': 'gzip'}),
    }
    for name, fetcher in failures.items():
        res = refresh_source('tbench', force=True, fetcher=fetcher)
        check('refresh: {} keeps the previous snapshot'.format(name), lambda res=res: (
            not res['ok'] and res['cached'] and res['stale_fallback'] and res['error']
            and res['snapshot_id'] == one['snapshot_id'] and pointer_bytes() == before and no_staging()))
    with _mock_patch('_write_file', side_effect=OSError(28, 'No space left on device')):
        full = refresh_source('tbench', force=True, fetcher=serve(_fx_tbench('4.2')))
    check('refresh: write failure cleans staging and keeps the pointer', lambda: (
        not full['ok'] and full['stale_fallback'] and pointer_bytes() == before and no_staging()))

    real_replace = fleet_compat.atomic_replace

    def failing_pointer(src: str, dst: str, **kwargs: Any) -> None:
        if os.path.basename(dst) == 'current.json':
            raise OSError(5, 'Input/output error')
        real_replace(src, dst, **kwargs)

    ids_before = snapshots()
    with _mock_attr(fleet_compat, 'atomic_replace', failing_pointer):
        unpublished = [refresh_source('tbench', force=True, fetcher=serve(_fx_tbench(v))) for v in ('5.0', '5.1')]
    check('refresh: failed pointer update removes the promoted snapshot', lambda: (
        not any(r['ok'] for r in unpublished) and all(r['stale_fallback'] for r in unpublished)
        and snapshots() == ids_before == [one['snapshot_id']] and pointer_bytes() == before and no_staging()))

    same_rows = refresh_source('tbench', force=True, fetcher=serve(_fx_tbench('4.2')), now=2000.0)
    summary = feeds_summary()['tbench']
    check('refresh: 4.1 -> 4.2 bump is detected even with identical rows', lambda: (
        same_rows['ok'] and same_rows['edition'] == '4.2' and same_rows['edition_changed']
        and same_rows['prev_edition'] == '4.1' and same_rows['snapshot_id'] != one['snapshot_id']
        and summary['available'] and summary['edition_changed'] and summary['prev_edition'] == '4.1'
        and summary['age_s'] > 0))
    three = refresh_source('tbench', force=True, fetcher=serve(_fx_tbench('4.2', bump=1)), now=3000.0)
    check('retention: only the latest two of three snapshots remain', lambda: (
        snapshots() == sorted([same_rows['snapshot_id'], three['snapshot_id']]) and no_staging()
        and load_current_snapshot('tbench')['prev_manifest']['snapshot_id'] == same_rows['snapshot_id']))
    again = refresh_source('tbench', force=True, fetcher=serve(_fx_tbench('4.2', bump=1)), now=4000.0)
    check('refresh: unchanged content keeps the id and the previous snapshot', lambda: (
        again['ok'] and not again['changed'] and len(snapshots()) == 2
        and load_current_snapshot('tbench')['prev_manifest']['snapshot_id'] == same_rows['snapshot_id']))

    rows_path = os.path.join(tdir, three['snapshot_id'], 'observations.jsonl')
    with open(rows_path, 'ab') as stream:
        stream.write(b'{broken\n')
    check('load: corrupt JSONL fails closed', lambda: load_current_snapshot('tbench') is None)
    with _mock_attr(fleet_compat, 'atomic_replace', failing_pointer):
        half = refresh_source('tbench', fetcher=serve(_fx_tbench('4.2', bump=1)), now=4001.0)
    check('refresh: failed pointer update never deletes a referenced snapshot', lambda: (
        not half['ok'] and len(snapshots()) == 2 and three['snapshot_id'] in snapshots() and no_staging()))
    with open(rows_path, 'ab') as stream:
        stream.write(b'{broken\n')
    repaired = refresh_source('tbench', fetcher=serve(_fx_tbench('4.2', bump=1)), now=4001.0)
    check('refresh: corrupt snapshot is replaced despite a fresh TTL', lambda: (
        repaired['ok'] and repaired['snapshot_id'] == three['snapshot_id'] and no_staging()))
    with open(rows_path, 'rb') as stream:
        text = stream.read()
    with open(rows_path, 'wb') as stream:
        stream.write(text.replace(b'"score":71.0', b'"score":99.0'))
    check('load: edited score no longer matches the snapshot id', lambda: load_current_snapshot('tbench') is None)
    with open(rows_path, 'wb') as stream:
        stream.write(text)
    if not fleet_compat.IS_WINDOWS:
        outside = os.path.join(td, 'outside.jsonl')
        os.rename(rows_path, outside)
        os.symlink(outside, rows_path)
        check('load: symlinked rows file fails closed', lambda: load_current_snapshot('tbench') is None)
        os.unlink(rows_path)
        os.rename(outside, rows_path)
        check('load: restored rows file loads again', lambda: load_current_snapshot('tbench') is not None)
        moved = os.path.join(td, 'moved')
        os.rename(tdir, moved)
        os.symlink(moved, tdir)
        kept = pointer_bytes()
        linked = refresh_source('tbench', force=True, fetcher=serve(_fx_tbench('4.3')))
        check('refresh: symlinked source dir is refused for read and write', lambda: (
            load_current_snapshot('tbench') is None and not linked['ok'] and pointer_bytes() == kept))
        os.unlink(tdir)
        os.rename(moved, tdir)
    check('snapshot ids: traversal, drive and foreign-source forms are refused', lambda: not any(
        _valid_snapshot_id(bad, 'tbench') for bad in (
            '../x', 'tbench@2026-01-01#..', 'C:x', 'tbench@2026-01-01#0123456789ab/..', None, '',
            'tbench@2026-01-01#0123456789ab\n', 'aa@2026-01-01#0123456789ab')))
    with open(pointer_path, 'w', encoding='utf-8') as stream:
        stream.write(_dump({'schema_version': SCHEMA_VERSION, 'fetched_at': 1.0, 'snapshot_id': '../../x'}))
    check('load: pointer to an unsafe id fails closed', lambda: load_current_snapshot('tbench') is None)

    lb_header = 'model,coding\n'
    lb_rows = ['GPT-5.2-{} (high),{}.25'.format(i, 50 + i) for i in range(12)]
    csv_a = (lb_header + '\n'.join(lb_rows) + '\n').encode('utf-8')
    csv_b = (lb_header + '\n'.join(reversed(lb_rows)) + '\n').encode('utf-8')
    lb_home = b'<!DOCTYPE html><script src="./static/js/main.hash99.js"></script>'
    lb_js_body = b'var Yt=["20251001","20261216","20260301"];'

    def lb_hop_fetch(csv_body: bytes, calls: List[Tuple[str, Dict[str, str]]]) -> Fetcher:
        def fetch(url: str, hdrs: Dict[str, str]) -> Tuple[int, bytes, Dict[str, str]]:
            calls.append((url, hdrs))
            if url == 'https://livebench.ai/':
                return 200, lb_home, {'ETag': '"lb-1"'}
            if url == 'https://livebench.ai/static/js/main.hash99.js':
                return 200, lb_js_body, {}
            if url == 'https://livebench.ai/data/20261216/table.csv':
                return 200, csv_body, {'ETag': '"csv-1"', 'Last-Modified': 'Wed, 16 Dec 2026 00:00:00 GMT'}
            return 404, b'', {}
        return fetch

    lb_dir = os.path.join(td, 'lb')
    calls_a: List[Tuple[str, Dict[str, str]]] = []
    first = refresh_source('livebench', budget_dir=lb_dir, fetcher=lb_hop_fetch(csv_a, calls_a), now=1000.0)
    calls_b: List[Tuple[str, Dict[str, str]]] = []
    second = refresh_source('livebench', force=True, budget_dir=lb_dir,
                            fetcher=lb_hop_fetch(csv_b, calls_b), now=2000.0)
    check('livebench: 3-hop HTML -> JS -> CSV discovery fetches expected URLs and headers', lambda: (
        len(calls_a) == 3
        and calls_a[0][1].get('Accept') == 'text/html'
        and calls_a[1][1].get('Accept') == 'application/javascript'
        and calls_a[2][1].get('Accept') == 'text/csv'
        and all('If-None-Match' not in h for _u, h in calls_a[1:])
        and first['edition'] == '2.0 coding (2026-12-16)' and first['as_of'] == '2026-12-16'))
    check('livebench: reversed CSV with identical rows keeps the snapshot id', lambda: (
        first['ok'] and second['ok'] and not second['changed']
        and first['snapshot_id'] == second['snapshot_id'] and second['fetched_at'] == 2000.0))
    check('livebench: 3-hop discovery persists CSV validators alongside homepage validators', lambda: (
        _read_pointer('livebench', lb_dir).get('etag') == '"lb-1"'
        and _read_pointer('livebench', lb_dir).get('csv_etag') == '"csv-1"'))

    csv_304_calls: List[Tuple[str, Dict[str, str]]] = []

    def both_304(url: str, hdrs: Dict[str, str]) -> Tuple[int, bytes, Dict[str, str]]:
        csv_304_calls.append((url, hdrs))
        return (304, b'', {'ETag': '"csv-1"'}) if url.endswith('table.csv') else (304, b'', {'ETag': '"lb-1"'})

    not_mod = refresh_source('livebench', force=True, budget_dir=lb_dir, fetcher=both_304, now=3000.0)
    check('livebench: homepage 304 + CSV 304 revalidates CSV and renews freshness cleanly', lambda: (
        not_mod['ok'] and not_mod['not_modified'] and not not_mod['changed']
        and len(csv_304_calls) == 2 and not_mod['fetched_at'] == 3000.0
        and csv_304_calls[0][1].get('If-None-Match') == '"lb-1"'
        and csv_304_calls[1][1].get('If-None-Match') == '"csv-1"'
        and csv_304_calls[1][1].get('Accept') == 'text/csv'
        and _read_pointer('livebench', lb_dir).get('csv_etag') == '"csv-1"'))

    csv_c = (lb_header + '\n'.join(
        'GPT-5.2-{} (high),{}.75'.format(i, 80 + i) for i in range(12)) + '\n').encode('utf-8')
    csv_200_calls: List[Tuple[str, Dict[str, str]]] = []

    def csv_200_fetch(url: str, hdrs: Dict[str, str]) -> Tuple[int, bytes, Dict[str, str]]:
        csv_200_calls.append((url, hdrs))
        return ((200, csv_c, {'ETag': '"csv-2"'}) if url.endswith('table.csv')
                else (304, b'', {'ETag': '"lb-1"'}))

    csv_changed = refresh_source('livebench', force=True, budget_dir=lb_dir, fetcher=csv_200_fetch, now=4000.0)
    saved_after = load_current_snapshot('livebench', budget_dir=lb_dir)
    check('livebench: homepage 304 + CSV 200 publishes updated snapshot and CSV validators', lambda: (
        csv_changed['ok'] and not csv_changed['not_modified'] and csv_changed['changed']
        and csv_changed['snapshot_id'] != not_mod['snapshot_id']
        and len(csv_200_calls) == 2 and csv_200_calls[1][1].get('If-None-Match') == '"csv-1"'
        and saved_after is not None and saved_after['rows'][0]['score'] == 80.75
        and _read_pointer('livebench', lb_dir).get('csv_etag') == '"csv-2"'
        and _read_pointer('livebench', lb_dir).get('etag') == '"lb-1"'))

    def home_304_csv_down(url: str, hdrs: Dict[str, str]) -> Tuple[int, bytes, Dict[str, str]]:
        return (500, b'', {}) if url.endswith('table.csv') else (304, b'', {})

    csv_down = refresh_source('livebench', force=True, budget_dir=lb_dir, fetcher=home_304_csv_down, now=5000.0)
    check('livebench: homepage 304 + CSV failure keeps prior snapshot as stale fallback', lambda: (
        not csv_down['ok'] and csv_down['stale_fallback']
        and csv_down['snapshot_id'] == csv_changed['snapshot_id'] and csv_down['fetched_at'] == 4000.0))
    direct = refresh_source('livebench', force=True, budget_dir=os.path.join(td, 'lb-direct'),
                            fetcher=serve(csv_a), now=1000.0)
    check('livebench: direct CSV body without HTML falls through to CSV parser', lambda: (
        direct['ok'] and direct['row_count'] == 12 and direct['edition'] == '2.0 coding'))

    all_res = refresh_source('all', force=True, budget_dir=os.path.join(td, 'other'), fetcher=lambda url, _h: (
        (200, csv_a, {}) if url.startswith('https://livebench.ai/') else (500, b'', {})))
    check('refresh all: sources succeed and fail independently', lambda: (
        not all_res['ok'] and all_res['sources']['livebench']['ok']
        and not all_res['sources']['tbench']['ok']))
    check('refresh: unknown source is a structured error', lambda: (
        refresh_source('../x', fetcher=_mock_raise(AssertionError()))['error'] == 'unknown source'))


def _mock_raise(exc: BaseException) -> Fetcher:
    def fetch(_url: str, _headers: Dict[str, str]) -> Tuple[int, bytes, Dict[str, str]]:
        raise exc
    return fetch


def _mock_patch(name: str, **kwargs: Any) -> Any:
    from unittest import mock
    return mock.patch.dict(globals(), {name: mock.Mock(**kwargs)})


def _mock_attr(target: Any, name: str, value: Any) -> Any:
    from unittest import mock
    return mock.patch.object(target, name, value)


def _test_new_model_matches(check: Any, td: str) -> None:
    module = sys.modules[__name__]
    bdir = os.path.join(td, 'nm-budget')
    check('new model matches: load returns {} without creating cache dirs/files', lambda: (
        load_new_model_matches(budget_dir=bdir) == {} and not os.path.exists(bdir)))

    rows_t = _finalize_rows([
        _fx_row('gpt-6.1-sol', 80.0, effort='high'),
        _fx_row('claude-opus-5.5', 75.0, effort='high'),
        _fx_row('multi-model', 70.0, effort='high'),
        _fx_row('multi-model', 65.0, effort='low'),
    ])
    snap_t = {'manifest': {'edition': '4.1', 'snapshot_id': 'tbench@2026-09-01#aaaaaaaaaaaa',
                           'as_of': '2026-09-01'}, 'rows': rows_t, 'prev_manifest': None}
    rows_aa = _finalize_rows([_fx_row('kimi-k3', 60.0, effort='max'), _fx_row('gpt-6.1-sol', 70.0, effort='max')])
    snap_aa = {'manifest': {'edition': 'coding-1', 'snapshot_id': 'aa@2026-09-01#bbbbbbbbbbbb',
                            'as_of': '2026-09-01'}, 'rows': rows_aa, 'prev_manifest': None}
    snaps = {'tbench': snap_t, 'aa': snap_aa}
    local_agents = {
        'rated-agent': {'model': 'gpt-6.1-sol', 'default_thinking': 'high'},
        'anchor-agent': {'model': 'claude-opus-5.5', 'default_thinking': 'high'},
        'new-exact': {'model': 'gpt-6.1-sol', 'default_thinking': 'high'},
        'new-effort': {'model': 'multi-model', 'default_thinking': 'low'},
        'new-fuzzy': {'model': 'gpt-6.1-luna', 'default_thinking': 'high'},
        'new-none': {'model': 'qqq-nope-unrelated', 'default_thinking': 'high'},
        'bad-entry': 'not-a-mapping',
    }
    rated = {'rated-agent': 3, 'anchor-agent': 5}

    def fake_load(source: str, *, budget_dir: Optional[str] = None) -> Any:
        return snaps.get(source)

    def run_call(sources: Sequence[str]) -> Dict[str, Any]:
        with _mock_attr(module, 'load_current_snapshot', fake_load):
            return match_unrated_agents(local_agents, rated, sources=sources, budget_dir=bdir, now=1234.0)

    first: Dict[str, Any] = {}

    def run_first() -> bool:
        nonlocal first
        first = run_call(('tbench',))
        rec = first['tbench']
        m = rec['matches']
        pos = m['new-exact']['position'] or {}
        return (rec['checked_unrated_count'] == 4 and rec['skipped_rated_count'] == 2
                and 'rated-agent' not in m and 'anchor-agent' not in m and 'bad-entry' not in m
                and m['new-exact']['status'] == 'matched' and m['new-exact']['match_kind'] == 'exact'
                and pos.get('board_rank') == 1 and pos.get('matched_anchors_k', 0) >= 1
                and set(pos) == {'board_rank', 'board_n', 'percentile', 'status', 'matched_anchors_k',
                                 'tau_b', 'below', 'above', 'tied', 'cohort_note'})
    check('new model matches: rated skipped, exact matched with position', run_first)

    def check_effort() -> bool:
        m = first['tbench']['matches']
        me = m['new-effort']
        row = next(r for r in rows_t if r['row_key'] == me['selected_row_key'])
        return (me['status'] == 'effort_matched' and row['effort'] == 'low'
                and me['position'] is not None and first['tbench']['matched_count'] == 2)
    check('new model matches: multi-effort disambiguated by default_thinking', check_effort)

    def check_fuzzy() -> bool:
        m = first['tbench']['matches']
        mf, mn = m['new-fuzzy'], m['new-none']
        return (mf['status'] == 'needs_confirm' and mf['selected_row_key'] is None and mf['position'] is None
                and 1 <= len(mf['candidates']) <= 4 and mf['top_candidate'] is not None
                and mn['status'] == 'no_match' and mn['selected_row_key'] is None and mn['candidates'] == []
                and first['tbench']['needs_confirm_count'] == 1 and first['tbench']['no_match_count'] == 1)
    check('new model matches: fuzzy-only needs_confirm without auto-binding', check_fuzzy)

    def check_persist_merge() -> bool:
        second = run_call(('aa',))
        loaded = load_new_model_matches(budget_dir=bdir)
        loaded['tbench']['matches']['new-exact']['model'] = 'mutated'
        again = load_new_model_matches(budget_dir=bdir)
        target = os.path.join(cache_root(bdir), MATCH_CACHE_NAME)
        ok = (set(second) == {'tbench', 'aa'} and set(loaded) == {'tbench', 'aa'}
              and second['aa']['snapshot_id'] == 'aa@2026-09-01#bbbbbbbbbbbb'
              and second['tbench']['snapshot_id'] == 'tbench@2026-09-01#aaaaaaaaaaaa'
              and again['tbench']['matches']['new-exact']['model'] == 'gpt-6.1-sol')
        # Symlinked match cache is refused without following it.
        os.unlink(target)
        outside = os.path.join(td, 'outside-matches.json')
        with open(outside, 'w', encoding='utf-8') as stream:
            stream.write('{"tbench": {"bad": 1}}')
        os.symlink(outside, target)
        refused = load_new_model_matches(budget_dir=bdir) == {}
        os.unlink(target)
        run_call(('tbench',))
        return ok and refused and load_new_model_matches(budget_dir=bdir).get('tbench') is not None
    check('new model matches: persist merges across sources and stays symlink-safe', check_persist_merge)


def _test_match_hardening(check: Any, td: str) -> None:
    module = sys.modules[__name__]

    # #2: a 9th exact row at the configured effort must not be truncated out of disambiguation.
    crowd_rows = _finalize_rows(
        [_fx_row('crowded-model', 99.0, effort='high', harness='ha'),
         _fx_row('crowded-model', 10.0, effort='high', harness='hb')]
        + [_fx_row('crowded-model', 90.0 - i, effort='low', harness='l%d' % i) for i in range(7)])
    crowd_snap = {'manifest': {'edition': '1', 'snapshot_id': 'tbench@2026-09-01#cccccccccccc', 'as_of': '2026-09-01'},
                  'rows': crowd_rows, 'prev_manifest': None}

    def check_ninth_row() -> bool:
        bdir = os.path.join(td, 'nm-hardening-2')
        with _mock_attr(module, 'load_current_snapshot', lambda s, *, budget_dir=None: crowd_snap):
            res = match_unrated_agents(
                {'a9': {'model': 'crowded-model', 'default_thinking': 'high'}}, {},
                sources=('tbench',), budget_dir=bdir, persist=False)
            # Also 9 exact rows all sharing the configured effort are never unique.
            many_rows = _finalize_rows([
                _fx_row('crowded-model', 50.0 + i, effort='high', harness='s%d' % i) for i in range(9)])
            with _mock_attr(module, 'load_current_snapshot', lambda s, *, budget_dir=None: dict(
                    crowd_snap, rows=many_rows)):
                res_all = match_unrated_agents(
                    {'a9all': {'model': 'crowded-model', 'default_thinking': 'high'}}, {},
                    sources=('tbench',), budget_dir=bdir, persist=False)
        m = res['tbench']['matches']['a9']
        mall = res_all['tbench']['matches']['a9all']
        return (m['status'] == 'needs_confirm' and m['selected_row_key'] is None and m['candidate_count'] == 9
                and len(m['candidates']) == 4
                and mall['status'] == 'needs_confirm' and mall['selected_row_key'] is None)
    check('match hardening: 9th exact row at configured effort prevents false unique match', check_ninth_row)

    # #3: stale snapshot_id and older matched_at are rejected under the persist lock.
    snap_v1 = {'manifest': {'edition': '1', 'snapshot_id': 'tbench@2026-09-01#111111111111', 'as_of': '2026-09-01'},
               'rows': crowd_rows[:10], 'prev_manifest': None}
    snap_v2 = {'manifest': {'edition': '2', 'snapshot_id': 'tbench@2026-09-01#222222222222', 'as_of': '2026-09-01'},
               'rows': crowd_rows[:10], 'prev_manifest': None}

    def check_stale_guard() -> bool:
        bdir = os.path.join(td, 'nm-hardening-3')
        phase = {'current': snap_v1}

        def fake_load(source: str, *, budget_dir: Optional[str] = None) -> Any:
            return phase['current'] if source == 'tbench' else None

        agents = {'a-new': {'model': 'crowded-model', 'default_thinking': 'high'}}
        with _mock_attr(module, 'load_current_snapshot', fake_load):
            # Real cache seeded at v2 (matched_at=5000); a stale v1 computation must not overwrite it.
            seed = match_unrated_agents(agents, {}, sources=('tbench',), budget_dir=bdir, now=5000.0)
            seed_id = seed['tbench']['snapshot_id']
            # v2 persist while current snapshot stays v2 works (seed_id == v1 until we swap).
            phase['current'] = snap_v2
            res_v2 = match_unrated_agents(agents, {}, sources=('tbench',), budget_dir=bdir, now=6000.0)
            v2_id = res_v2['tbench']['snapshot_id']
            # Now compute from v1 snapshot by switching current AFTER matching produced starts.
            calls = {'n': 0}

            def racing_load(source: str, *, budget_dir: Optional[str] = None) -> Any:
                calls['n'] += 1
                # First call per match_unrated_agents source load returns v1; lock revalidation sees v2.
                return snap_v1 if calls['n'] == 1 else snap_v2

            with _mock_attr(module, 'load_current_snapshot', racing_load):
                match_unrated_agents(agents, {}, sources=('tbench',), budget_dir=bdir, now=7000.0)
            after_race = load_new_model_matches(budget_dir=bdir)
            # Older matched_at on same snapshot_id must not overwrite a newer cached entry.
            match_unrated_agents(agents, {}, sources=('tbench',), budget_dir=bdir, now=100.0)
            after_older = load_new_model_matches(budget_dir=bdir)
        return (seed_id == snap_v1['manifest']['snapshot_id']
                and v2_id == snap_v2['manifest']['snapshot_id']
                and after_race['tbench']['snapshot_id'] == v2_id
                and after_race['tbench']['matched_at'] == 6000.0
                and after_older['tbench']['matched_at'] == 6000.0)
    check('match hardening: stale snapshot_id and older matched_at rejected under lock', check_stale_guard)

    # #4: MAX_CACHE_JSON compaction and hard skip never leave an oversized file on disk.
    def check_size_cap() -> bool:
        bdir = os.path.join(td, 'nm-hardening-4')
        agents = {'agent-%03d' % i: {'model': 'crowded-model', 'default_thinking': 'high'} for i in range(12)}
        with _mock_attr(module, 'load_current_snapshot', lambda s, *, budget_dir=None: crowd_snap):
            first = match_unrated_agents(agents, {}, sources=('tbench',), budget_dir=bdir, now=100.0)
        target = os.path.join(cache_root(bdir), MATCH_CACHE_NAME)
        with open(target, 'rb') as stream:
            normal_bytes = stream.read()
        compact_cap = max(4000, len(normal_bytes) // 2)
        with _mock_attr(module, 'MAX_CACHE_JSON', compact_cap), \
                _mock_attr(module, 'load_current_snapshot', lambda s, *, budget_dir=None: crowd_snap):
            match_unrated_agents(agents, {}, sources=('tbench',), budget_dir=bdir, now=200.0)
            with open(target, 'rb') as stream:
                compact_bytes = stream.read()
            compact_loaded = load_new_model_matches(budget_dir=bdir)
            # Now shrink the cap below even the compact payload: target must stay byte-identical.
            tiny_cap = max(256, len(compact_bytes) // 2)
            with _mock_attr(module, 'MAX_CACHE_JSON', tiny_cap):
                fallback = match_unrated_agents(
                    dict(agents, extra={'model': 'crowded-model', 'default_thinking': 'high'}), {},
                    sources=('tbench',), budget_dir=bdir, now=300.0)
            with open(target, 'rb') as stream:
                after_skip_bytes = stream.read()
        m0 = compact_loaded['tbench']['matches']['agent-000']
        return (len(normal_bytes) > compact_cap and 0 < len(compact_bytes) <= compact_cap
                and m0['position'] is None and m0['candidates'] == []
                and after_skip_bytes == compact_bytes and 'extra' in fallback['tbench']['matches']
                and not [n for n in os.listdir(os.path.dirname(target)) if n.startswith('.staging-matches-')])
    check('match hardening: MAX_CACHE_JSON compaction and oversized skip keep target valid', check_size_cap)


def _test_matching(check: Any) -> None:
    names = ('gpt-6.1-sol', 'gpt-6.1-terra', 'kimi-k3', 'kimi-k3-256k', 'glm-5.3', 'glm-5.3-flash',
             'gemini-3-flash', 'gemini-3-flash-lite', 'gpt-5.4', 'gpt-5.4-mini', 'gpt-5.4-pro', 'qwen3.8-max',
             'claude-opus-5', 'claude-opus-5.5')
    rows = _finalize_rows([_fx_row(n, 50.0 - i) for i, n in enumerate(names)])

    def bound(query: str) -> List[Tuple[str, str]]:
        return [(c['canonical_model'], c['match_kind']) for c in match_candidates(query, rows, limit=50)
                if c['match_kind'] != 'fuzzy_suggest']

    for query, expected in (
            ('gpt-6.1-sol', 'gpt-6.1-sol'), ('gpt-6.1-terra', 'gpt-6.1-terra'), ('kimi-k3-256k', 'kimi-k3-256k'),
            ('glm-5.3', 'glm-5.3'), ('glm-5.3-flash', 'glm-5.3-flash'), ('gemini-3-flash', 'gemini-3-flash'),
            ('gemini-3-flash-lite', 'gemini-3-flash-lite'), ('gpt-5.4-mini', 'gpt-5.4-mini'),
            ('gpt-5.4-pro', 'gpt-5.4-pro'), ('GPT-6.1 Sol', 'gpt-6.1-sol'), ('claude-opus-5-5', 'claude-opus-5.5'),
            ('openai-codex/gpt-6.1-sol', 'gpt-6.1-sol')):
        check('match: {} binds only itself'.format(query), lambda query=query, expected=expected: (
            bound(query) == [(expected, 'exact')]))
    check('match: k3 aliases kimi-k3 but never k3-256k', lambda: bound('kimi-coding/k3') == [('kimi-k3', 'alias')])
    check('match: k3-256k aliases only the 256k row', lambda: bound('k3-256k') == [('kimi-k3-256k', 'alias')])
    for query in ('gpt-6.1', 'opus', 'qwen3.8', 'gpt-5.4-nano', 'k3-highspeed', 'acme/gpt-6.1-sol'):
        check('match: {} yields suggestions at most'.format(query), lambda query=query: bound(query) == [])
    fuzzy = match_candidates('gpt-6.1-luna', rows)
    check('match: fuzzy rows require confirmation and name the difference', lambda: (
        fuzzy and all(c['match_kind'] == 'fuzzy_suggest' and c['requires_confirmation'] for c in fuzzy)
        and fuzzy[0]['differs_by'] == ['luna', 'sol']))
    order = [c['match_kind'] for c in match_candidates('gpt-6.1-sol', rows)]
    check('match: exact ranks first and limit is honored', lambda: (
        order[0] == 'exact' and set(order[1:]) == {'fuzzy_suggest'}
        and len(match_candidates('gpt-6.1-sol', rows, limit=2)) == 2 and not match_candidates('', rows)))
    many = _finalize_rows([_fx_row('claude-opus-5', 50, effort=e) for e in ('low', 'high', 'max')]
                          + [_fx_row('claude-opus-5.5', 60)])
    check('match: fuzzy suggestions show distinct models before repeats', lambda: (
        len({c['canonical_model'] for c in match_candidates('opus', many, limit=2)}) == 2))


def _test_position(check: Any) -> None:
    specs = (('t', 50.0), ('a', 80.0), ('b', 70.0), ('c', 30.0), ('d', 20.0), ('e', 10.0))
    snap = _fx_snapshot(*[_fx_row('model-' + n, s) for n, s in specs])

    def pick(snapshot: Dict[str, Any], model: str) -> Dict[str, Any]:
        return next(r for r in snapshot['rows'] if r['canonical_model'] == model)

    target = pick(snap, 'model-t')

    def agents(names: str) -> Dict[str, Dict[str, Any]]:
        return {n: {'model': 'model-' + n} for n in names}

    def tiers(**values: int) -> Dict[str, Dict[str, Any]]:
        return {n: {'roles': {'project-coding': v}} for n, v in values.items()}

    def pos(names: str, base: Optional[Dict[str, Any]] = None, **kwargs: Any) -> Dict[str, Any]:
        return compute_relative_position(target, snap, agents(names), baselines=base, **kwargs)

    none = pos('')
    check('position: K=0 is unanchored with board rank and mid-rank percentile', lambda: (
        none['status'] == 'unanchored' and none['matched_anchors_k'] == 0 and none['board_rank'] == 3
        and none['board_n'] == 6 and abs(none['percentile'] - 3.5 / 6) < 1e-12 and none['advisory_only'] is True
        and none['anchor_envelope'] is None))
    check('position: K=1 is single_anchor', lambda: (
        pos('a')['status'] == 'single_anchor' and pos('a')['above'][0]['agent_id'] == 'a'))
    two = pos('ac', tiers(a=4, c=2))
    check('position: K=2 is weak_bracket with no tau', lambda: (
        two['status'] == 'weak_bracket' and two['tau_b'] is None and len(two['below']) == 1
        and two['anchor_envelope']['nearest_above']['local_tier'] == 'L4'))
    three = pos('abc', tiers(a=4, b=3, c=2))
    check('position: K=3 concordant is anchored_advisory', lambda: (
        three['status'] == 'anchored_advisory' and three['tau_b'] == 1.0 and three['concordant_pairs'] == 3))
    inverted = pos('abc', tiers(a=1, b=2, c=4))
    check('position: K=3 inverted is discordant', lambda: (
        inverted['status'] == 'discordant' and inverted['tau_b'] == -1.0 and inverted['discordant_pairs'] == 3))
    ties = pos('abc', tiers(a=3, b=3, c=2))
    check('position: tau-b applies the tie correction', lambda: abs(ties['tau_b'] - 2 / math.sqrt(6)) < 1e-12)
    flat = pos('abc', tiers(a=3, b=3, c=3))
    check('position: identical anchor tiers leave agreement unassessed', lambda: (
        flat['tau_b'] is None and flat['status'] == 'weak_bracket' and 'cannot be assessed' in flat['cohort_note']))
    five = pos('abcde', tiers(a=4, b=4, c=3, d=2, e=1))
    check('position: K=5 strong agreement is consistent_advisory', lambda: (
        five['status'] == 'consistent_advisory' and five['matched_anchors_k'] == 5 and five['advisory_only'] is True))
    check('position: anchor tiers are integers, never interpolated', lambda: all(
        e['local_tier'] in TIERS for side in ('above', 'below', 'tied') for e in five[side]))
    check('position: review-only agent falls back to its highest role tier', lambda: (
        pos('a', {'a': {'roles': {'review': 4}}})['above'][0]['local_tier'] == 'L4'))

    near = _fx_snapshot(_fx_row('model-t', 50, 3), _fx_row('model-a', 54, 3), _fx_row('model-b', 54.5, 3),
                        _fx_row('model-c', 51, None), _fx_row('model-d', 54, None, stderr=3 / Z95))
    res = compute_relative_position(pick(near, 'model-t'), near, agents('abcd'))
    check('position: CI overlap ties at hypot(3,3)=4.24, separates beyond it', lambda: (
        [e['agent_id'] for e in res['tied']] == ['a', 'd'] and 'b' in [e['agent_id'] for e in res['above']]))
    check('position: missing CI is flagged and compared nominally', lambda: (
        [e['agent_id'] for e in res['above'] if e['ci_unavailable']] == ['c'] and 'nominal' in res['cohort_note']))
    check('position: stderr converts to a 95% half-width', lambda: (
        abs(next(e for e in res['tied'] if e['agent_id'] == 'd')['ci95'] - 3.0) < 1e-5))

    dup = {'omp-sol': {'model': 'openai-codex/model-a'}, 'sol': {'model': 'model-a'}, 'c': {'model': 'model-c'}}
    deduped = compute_relative_position(target, snap, dup)
    check('position: sol and omp-sol count once', lambda: (
        deduped['matched_anchors_k'] == 2 and deduped['above'][0]['agent_id'] == 'sol'
        and deduped['above'][0]['agent_ids'] == ['omp-sol', 'sol']))
    mine = dict(dup, twin={'model': 'openai/model-t'})
    check('position: target agent and its model never anchor themselves', lambda: (
        compute_relative_position(target, snap, mine, target_agent_id='sol')['matched_anchors_k'] == 1))

    def micro(**over: Any) -> Dict[str, Any]:
        record = {'model': 'model-a', 'max_tier': 'L2', 'passed': 3, 'total': 5,
                  'scores_by_tier': {'L0': 1.0, 'L1': 1.0, 'L2': 1.0, 'L3': 0.0},
                  'recommended_role_tiers': {'scout': 2}}
        record.update(over)
        return {'agents': {'a': {'micro_bench': record}}}

    def evidence(status: Dict[str, Any]) -> Tuple[str, str]:
        entry = pos('a', tiers(a=4), bench_status=status)['above'][0]
        return entry['evidence_kind'], entry['local_tier']

    check('position: contiguous micro_bench is measured evidence', lambda: evidence(micro()) == ('measured', 'L2'))
    check('position: inner per-agent status mapping is accepted', lambda: (
        evidence(micro()['agents']) == ('measured', 'L2')))
    for name, over in (('gap below the boundary', {'scores_by_tier': {'L0': 1.0, 'L2': 1.0}}),
                       ('nothing passed', {'max_tier': 'L0', 'passed': 0}),
                       ('another model', {'model': 'model-b'}),
                       ('L0 floor after an L0 failure', {'max_tier': 'L0',
                                                         'recommended_role_tiers': {'scout': None}})):
        check('position: micro_bench with {} is only declared'.format(name), lambda over=over: (
            evidence(micro(**over)) == ('declared', 'L4')))

    mixed = _fx_snapshot(_fx_row('model-t', 50, effort='high'), _fx_row('model-a', 80, effort='high'),
                         _fx_row('model-a', 90, effort='max'), _fx_row('model-b', 70, effort='max'))
    high = compute_relative_position(pick(mixed, 'model-t'), mixed, agents('ab'))
    check('position: same-effort cohort is enforced when available', lambda: (
        high['matched_anchors_k'] == 1 and high['above'][0]['score'] == 80 and 'skipped' in high['cohort_note']))
    cross = compute_relative_position(pick(mixed, 'model-t'), mixed, agents('b'))
    check('position: cross-effort fallback is disclosed', lambda: (
        cross['matched_anchors_k'] == 1 and 'not like-for-like' in cross['cohort_note']))
    stale = compute_relative_position(dict(target, score=12.0), snap, agents('abc'))
    check('position: row from another snapshot is refused', lambda: (
        stale['status'] == 'unanchored' and stale['board_rank'] is None and 'not part of' in stale['cohort_note']))


def _test_network(check: Any, raises: Any) -> None:
    for url in ('http://www.tbench.ai/', 'https://evil.example/', 'https://www.tbench.ai.evil.example/',
                'https://user:pw' '@tbench.ai/', 'https://tbench.ai:8443/', 'file:///etc/hosts'):
        check('network: {} is refused'.format(url), lambda url=url: raises(lambda: _check_url(url), 'refused')
              or raises(lambda: _check_url(url), 'allowlist'))

    class Unread(io.BytesIO):
        """Intermediate body that must be closed but never read."""
        def read(self, *_args: Any) -> bytes:
            raise AssertionError('intermediate response body was read')

        read1 = readinto = readline = read  # type: ignore[assignment]

    def headers_for(**values: str) -> Any:
        message = http.client.HTTPMessage()
        for key, value in values.items():
            message[key] = value
        return message

    def follow(*locations: str, final: bytes = b'done', tick: float = 0.0) -> Dict[str, Any]:
        """Run the real fetcher over scripted hops, using the real no-redirect error dispatch."""
        log: Dict[str, Any] = {'urls': [], 'timeouts': [], 'bodies': []}
        clock = [100.0]
        dispatcher = urllib.request.build_opener(_NoRedirect())

        def open_hop(request: Any, timeout: float) -> Any:
            hop = len(log['urls'])
            log['urls'].append(request.full_url)
            log['timeouts'].append(timeout)
            clock[0] += tick
            if hop < len(locations):
                body = Unread(b'x' * 10)
                log['bodies'].append(body)
                return dispatcher.error('http', request, body, 302, 'Found', headers_for(Location=locations[hop]))
            resp = io.BytesIO(final)
            resp.status, resp.headers = 200, headers_for()  # type: ignore[attr-defined]
            return resp

        opener = type('Opener', (), {'open': staticmethod(open_hop)})()
        with _mock_attr(urllib.request, 'build_opener', lambda *_h: opener), \
                _mock_attr(time, 'monotonic', lambda: clock[0]):
            try:
                log['result'] = _default_fetcher('https://www.tbench.ai/', {'Accept': 'text/html'})
            except FeedError as exc:
                log['error'] = str(exc)
        log['closed'] = all(b.closed for b in log['bodies'])
        return log

    ok = follow('https://tbench.ai/x', '/y z')
    check('network: allowlisted redirects are followed without reading intermediate bodies', lambda: (
        ok['result'][:2] == (200, b'done') and ok['closed'] and len(ok['bodies']) == 2
        and ok['urls'] == ['https://www.tbench.ai/', 'https://tbench.ai/x', 'https://tbench.ai/y%20z']))
    for name, target, message in (('a foreign host', 'https://evil.example/x', 'allowlist'),
                                  ('plain HTTP', 'http://www.tbench.ai/', 'non-HTTPS'),
                                  ('a scheme-relative foreign host', '//evil.example/x', 'allowlist'),
                                  ('a malformed URL', 'https://[bad/', 'malformed')):
        check('network: redirect to {} is refused on a later hop'.format(name), lambda target=target, message=message: (
            (lambda log: message in log['error'] and len(log['urls']) == 2 and log['closed'])(
                follow('https://tbench.ai/x', target))))
    loop = follow(*['https://tbench.ai/x'] * 20)
    check('network: redirect chains stop at the hop limit', lambda: (
        loop['error'] == 'too many redirects' and len(loop['urls']) == MAX_REDIRECTS + 1 and loop['closed']))
    slow = follow(*['https://tbench.ai/x'] * 5, tick=25.0)
    check('network: all hops share one deadline', lambda: (
        'time limit' in slow['error'] and slow['timeouts'] == [20.0, 20.0, 10.0]))

    class FakeSocket:
        """In-memory socket trickling one byte per recv while the clock advances."""
        def __init__(self, data: bytes, tick: float) -> None:
            self.data, self.tick, self.now, self.timeouts = io.BytesIO(data), tick, 0.0, []

        def settimeout(self, value: float) -> None:
            self.timeouts.append(value)

        def makefile(self, _mode: str) -> Any:
            sock = self

            class Raw(io.RawIOBase):
                def readable(self) -> bool:
                    return True

                def readinto(self, buffer: Any) -> int:
                    sock.now += sock.tick
                    chunk = sock.data.read(1)
                    buffer[:len(chunk)] = chunk
                    return len(chunk)
            return io.BufferedReader(Raw())

    def trickle(tick: float) -> Tuple[FakeSocket, Any]:
        sock = FakeSocket(b'HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello', tick)
        with _mock_attr(time, 'monotonic', lambda: sock.now):
            resp = _deadline_response(60.0)(sock)
            try:
                resp.begin()
                return sock, _read_capped(resp, 99, 60.0)
            except FeedError as exc:
                return sock, str(exc)
            finally:
                resp.close()

    quick, dripped = trickle(0.01), trickle(5.0)
    check('network: deadline-aware responses still parse normally', lambda: quick[1] == b'hello')
    check('network: trickled headers cannot outlast the shared deadline', lambda: (
        'time limit' in dripped[1] and dripped[0].now == 60.0 and dripped[0].timeouts[-1] == 5.0))
    check('network: AA_API_KEY and other credentials are stripped from env', lambda: (
        _strip_secret_env({'AA_API_KEY': 'x', 'GH_TOKEN': 'y', 'PATH': '/bin'}) == {'PATH': '/bin'}
        and 'AA_API_KEY' not in _strip_secret_env(os.environ)))
    check('network: headers are allowlisted and never carry an env secret', lambda: (
        _safe_headers({'User-Agent': USER_AGENT, 'Authorization': 'Bearer q', 'Accept': 'aa-secret-value',
                       'If-None-Match': 'a\r\nX: y'}) == {'User-Agent': USER_AGENT}))

    class Body(io.BytesIO):
        headers: Dict[str, str] = {}

    check('network: body size is capped while streaming', lambda: raises(
        lambda: _read_capped(Body(b'x' * 100), 99, time.monotonic() + 60), 'size limit'))
    check('network: slow downloads hit the total deadline', lambda: raises(
        lambda: _read_capped(Body(b'x'), 99, time.monotonic() - 1), 'time limit'))


if __name__ == '__main__':
    # As a standalone process nothing here needs credentials, so drop them outright.
    for _name in set(os.environ) - set(_strip_secret_env(os.environ)):
        os.environ.pop(_name, None)
    sys.exit(main())
