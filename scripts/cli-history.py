#!/usr/bin/env python3
"""Read-only CLI history aggregation; only the private budget cache is written.

Costs are catalog-priced API equivalents, not subscription cash spending. Supplying
roots replaces (never supplements) the default roots, including in offline tests.
"""

import argparse
import datetime
import gzip
import fleet_compat
import hashlib
import importlib.util
import json
import math
import os
import re
import stat
import sys
import tempfile
import time
from typing import Any, Dict, List, Tuple

PARSER_VER = 8
SOURCES = ('claude', 'pi', 'omp', 'codex', 'kimi-code')
AGY_SCOPES = ('none', 'delegated', 'all')
HISTORY_SCOPES = ('all', 'fleet')
_DEFAULT_AGY_SESSIONS = object()
COUNTS = ('turns', 'in_uncached', 'cache_read', 'cache_write', 'in_total', 'out', 'tokens')
DAY_COUNTS = ('tokens', 'in_total', 'cache_read', 'out', 'turns')
METRICS = ('tokens', 'cost', 'turns')
EXCLUDED_PROVIDERS = frozenset({'agy', 'agy-3p'})
AGY_LEDGER_ADAPTERS = frozenset({'agy', 'agy-native'})
_AGY_MODEL_PREFIXES = ('gemini-4-argon', 'gemini-4-carbon', 'gemini-4-hydrogen', 'gemini-4-neon')


def normalize_history_scope(history_scope=None) -> str:
    value = '' if history_scope is None else str(history_scope).strip().lower()
    aliases = {'': 'all', 'all': 'all', 'local': 'all', 'fleet': 'fleet', 'dispatched': 'fleet'}
    if value not in aliases:
        raise ValueError('Invalid history_scope')
    return aliases[value]


def normalize_agy_scope(agy_scope=None, include_agy=False) -> str:
    if agy_scope is None or (isinstance(agy_scope, str) and not agy_scope.strip()):
        return 'delegated' if include_agy else 'none'
    value = str(agy_scope).strip().lower()
    aliases = {'none': 'none', '0': 'none', 'false': 'none',
               'delegated': 'delegated', '1': 'delegated', 'true': 'delegated',
               'all': 'all', 'main': 'all', '2': 'all'}
    if value not in aliases:
        raise ValueError('Invalid agy_scope')
    return aliases[value]


def default_agy_sessions_dir() -> str:
    return os.environ.get('AGY_MAIN_SESSIONS_DIR', os.path.join(
        os.path.expanduser('~'), '.gemini', 'antigravity-cli', 'sessions'))


def _in_agy_scope(bucket, scope):
    if scope == 'none':
        return (bucket['source'] not in ('agy', 'agy-native', 'agy-main')
                and not _is_excluded(bucket['provider'], bucket['model']))
    return scope == 'all' or bucket['source'] != 'agy-main'


def _is_excluded(provider, model=''):
    """Identify Antigravity providers/models for the non-AGY scope."""
    if provider in EXCLUDED_PROVIDERS:
        return True
    m = str(model or '').strip().lower()
    if '/' in m:
        m = m.split('/', 1)[1]
    return m.startswith(_AGY_MODEL_PREFIXES) or 'antigravity' in m


def _load_budget():
    path = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'agent-budget.py')
    spec = importlib.util.spec_from_file_location('cli_history_budget', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def default_roots():
    home = os.path.expanduser('~')
    return {source: os.path.join(home, path) for source, path in (
        ('claude', '.claude/projects'), ('pi', '.pi/agent/sessions'),
        ('omp', '.omp/agent/sessions'), ('codex', '.codex/sessions'),
        ('kimi-code', '.kimi-code/sessions'))}


def _number(value):
    try:
        return (isinstance(value, (int, float)) and not isinstance(value, bool)
                and math.isfinite(value) and value >= 0)
    except OverflowError:
        return False


def _count(value):
    return int(value) if _number(value) else 0


def _cost(value):
    return float(value) if _number(value) else 0.0


def _add_cost(left, right):
    return min(left + right, sys.float_info.max)


def normalize_provider(provider, model=''):
    name = provider.strip().lower() if isinstance(provider, str) else ''
    aliases = {'openai-codex': 'gpt', 'openai': 'gpt', 'gpt-pi': 'gpt', 'gpt-omp': 'gpt',
               'kimi-coding': 'kimi', 'kimi-code': 'kimi', 'anthropic': 'claude',
               'xai': 'grok', 'xai-oauth': 'grok', 'google': 'google', 'gemini': 'google',
               'google-antigravity': 'agy', 'antigravity': 'agy',
               'muse-code': 'muse', 'meta': 'muse'}
    if name:
        if name.startswith('mtplx'):
            return 'mtplx'
        if name.startswith('colab'):
            return 'colab'
        return aliases.get(name, name)
    model = str(model).lower()
    for needles, result in ((('claude', 'sonnet', 'opus', 'haiku'), 'claude'),
                            (('gpt', 'codex', 'o1', 'o3', 'o4'), 'gpt'),
                            (('kimi', 'k3', 'kcode'), 'kimi'), (('grok', 'xai'), 'grok'),
                            (('gemini', 'google'), 'google'), (('muse',), 'muse')):
        if model.startswith(needles):
            return result
    # Provider-qualified model IDs are common in pi/omp.
    if '/' in model:
        return normalize_provider(model.split('/', 1)[0])
    return 'unknown'


def _is_synthetic_model(value) -> bool:
    return isinstance(value, str) and value.strip().startswith('<') and value.strip().endswith('>')


def _label(value, fallback):
    if isinstance(value, str):
        label = value.strip()
        if label and not _is_synthetic_model(label):
            return label
    return fallback


def _date(value, fallback):
    try:
        if isinstance(value, str):
            parsed = datetime.datetime.fromisoformat(value.replace('Z', '+00:00'))
            return datetime.date.fromtimestamp(parsed.timestamp()).isoformat()
        if _number(value):
            return datetime.date.fromtimestamp(value / 1000 if value > 1e12 else value).isoformat()
    except (ValueError, OverflowError, OSError):
        pass
    return datetime.date.fromtimestamp(fallback).isoformat()


def _usage(usage, fields, subset=False):
    inp, read, write, out = (_count(usage.get(key)) for key in fields)
    total = inp if subset else inp + read + write
    return {'in_uncached': max(0, inp - read) if subset else inp,
            'cache_read': read, 'cache_write': write, 'in_total': total,
            'out': out, 'tokens': total + out}


def _priced(budget, prices, usage, model, provider, fallback=None, *, at_ts=None):
    if isinstance(usage, dict) and usage.get('invalid_counters') is True:
        return 0.0
    equivalent, _ = budget.price_usage(usage, model, provider, prices=prices, at_ts=at_ts)
    return _cost(equivalent if _number(equivalent) else fallback)


def _merge(dest, bucket):
    key = tuple(bucket[k] for k in ('date', 'provider', 'source', 'model')) + (
        bool(bucket.get('telemetry_only') is True),)
    if key not in dest:
        dest[key] = dict(bucket)
    else:
        target = dest[key]
        for field in COUNTS:
            target[field] += bucket[field]
        target['cost'] = _add_cost(target['cost'], bucket['cost'])


def _parse_file(path, source, mtime, budget, prices):
    """Return compact daily buckets, or None on an unreadable/incomplete file."""
    buckets, snapshots = {}, {}
    model, prev_tot = 'codex', None
    claude_model = ''

    def record(row, usage, model, provider, timestamp, fallback=None):
        if usage['tokens'] <= 0 or _is_excluded(provider, model):
            return
        bucket = dict(usage, date=_date(timestamp, mtime), provider=provider,
                      source=source, model=model, turns=1)
        bucket['cost'] = _priced(budget, prices, usage, model, provider, fallback,
                                 at_ts=_agy_snapshot_timestamp(timestamp) or mtime)
        _merge(buckets, bucket)

    try:
        with open(path, encoding='utf-8', errors='replace') as stream:
            for index, line in enumerate(stream):
                try:
                    row = json.loads(line)
                except (ValueError, TypeError, RecursionError):
                    continue
                if not isinstance(row, dict):
                    continue
                kind = row.get('type')
                message = row.get('message')
                if source == 'claude':
                    if kind != 'assistant' or not isinstance(message, dict):
                        continue
                    raw_model = message.get('model')
                    real_model = _label(raw_model, '')
                    synthetic = _is_synthetic_model(raw_model)
                    if real_model:
                        claude_model = real_model
                    cmodel = claude_model if synthetic else (real_model or claude_model or 'claude')
                    if not isinstance(message.get('usage'), dict):
                        continue
                    mid = message.get('id')
                    # Resolve in file order; a later real model cannot label an earlier stub.
                    key = ('id', mid) if isinstance(mid, str) and mid else ('line', index)
                    if synthetic:
                        usage = _usage(message['usage'], ('input_tokens', 'cache_read_input_tokens',
                                       'cache_creation_input_tokens', 'output_tokens'))
                        if usage['tokens'] <= 0:
                            continue  # Do not freeze a key on an empty synthetic placeholder.
                    previous = snapshots.get(key)
                    if synthetic and previous is not None and previous[2]:
                        continue  # Only real snapshots are protected from synthetic overwrite.
                    snapshots[key] = (row, cmodel, not synthetic)
                elif source in ('pi', 'omp'):
                    if (kind != 'message' or not isinstance(message, dict)
                            or message.get('role') != 'assistant'
                            or not isinstance(message.get('usage'), dict)):
                        continue
                    u = message['usage']
                    model = _label(message.get('model'), source)
                    provider = normalize_provider(message.get('provider'), model)
                    reported = u.get('cost')
                    record(row, _usage(u, ('input', 'cacheRead', 'cacheWrite', 'output')),
                           model, provider, row.get('timestamp') or message.get('timestamp'),
                           reported.get('total') if isinstance(reported, dict) else None)
                elif source == 'codex':
                    payload = row.get('payload')
                    if not isinstance(payload, dict):
                        continue
                    if kind == 'turn_context':
                        model = _label(payload.get('model'), model)
                    elif kind == 'event_msg' and payload.get('type') == 'token_count':
                        info = payload.get('info')
                        if not isinstance(info, dict):
                            continue
                        total = info.get('total_token_usage')
                        tot = total.get('total_tokens') if isinstance(total, dict) else None
                        last = info.get('last_token_usage')
                        if isinstance(last, dict) and (tot is None or tot != prev_tot):
                            record(row, _usage(last, ('input_tokens', 'cached_input_tokens',
                                   'cache_write_input_tokens', 'output_tokens'), subset=True),
                                   model, 'gpt', row.get('timestamp'))
                        prev_tot = tot
                elif source == 'kimi-code' and kind == 'usage.record' and isinstance(row.get('usage'), dict):
                    raw_model = row.get('model')
                    if isinstance(raw_model, str):
                        raw_model = raw_model.strip().removeprefix('kimi-code/')
                    model = _label(raw_model, 'kimi')
                    record(row, _usage(row['usage'], ('inputOther', 'inputCacheRead',
                           'inputCacheCreation', 'output')), model, 'kimi', row.get('time'))
        for row, cmodel, _ in snapshots.values():
            message = row['message']
            if not cmodel:
                continue
            record(row, _usage(message['usage'], ('input_tokens', 'cache_read_input_tokens',
                   'cache_creation_input_tokens', 'output_tokens')),
                   cmodel, 'claude', row.get('timestamp'))
    except OSError:
        return None
    return list(buckets.values())


def _native_session_ids(source, session_id):
    """Exact native filename identities, including Pi/OMP '<ts>_<sid>' suffixes."""
    ids = {session_id}
    if source in ('pi', 'omp'):
        match = re.match(r'^\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}(?:[.\-]\d+)?Z?_(.+)$', session_id)
        if match:
            ids.add(match.group(1))
    return ids


def _walk(root, source):
    root = os.path.abspath(os.path.expanduser(os.fspath(root)))
    # Do not follow a redirected history root or directory symlinks.
    if os.path.islink(root):
        return
    real_root = os.path.realpath(root)
    for parent, dirs, names in os.walk(root, followlinks=False):
        dirs[:] = [name for name in dirs if not os.path.islink(os.path.join(parent, name))]
        for name in names:
            if not name.endswith('.jsonl') or (source == 'kimi-code' and name != 'wire.jsonl'):
                continue
            path = os.path.join(parent, name)
            real = os.path.realpath(path)
            if os.path.commonpath((real_root, real)) != real_root:
                continue
            try:
                st = os.stat(path)
                if stat.S_ISREG(st.st_mode):
                    yield real, st, name[:-6]
            except OSError:
                continue


def _read_cache(path):
    try:
        fd = (fleet_compat.open_regular_nofollow(path, nonblock=True) if fleet_compat.IS_WINDOWS else
              os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK))
        with os.fdopen(fd, encoding='utf-8') as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                return {}
            cache = json.load(stream)
        return cache['files'] if isinstance(cache, dict) and isinstance(cache.get('files'), dict) else {}
    except (OSError, ValueError, TypeError, RecursionError):
        return {}


def _valid_entry(entry, st, session_id, source, *, path=None, tz_id=None, price_fp=None):
    if (not isinstance(entry, dict) or entry.get('parser_ver') != PARSER_VER
            or entry.get('mtime_ns') != st.st_mtime_ns or entry.get('size') != st.st_size
            or entry.get('session_id') != session_id or not isinstance(entry.get('buckets'), list)):
        return False
    if entry.get('tz_id') != tz_id or entry.get('price_fp') != price_fp:
        return False
    if source == 'agy-main' and any(entry.get(k) != v for k, v in {
            'path': path, 'dev': st.st_dev, 'ino': st.st_ino,
            'ctime_ns': st.st_ctime_ns, 'tz_id': tz_id, 'price_fp': price_fp}.items()):
        return False
    for bucket in entry['buckets']:
        if (not isinstance(bucket, dict) or bucket.get('source') != source
                or not all(isinstance(bucket.get(k), str) for k in ('date', 'provider', 'model'))
                or not _label(bucket.get('model'), '') or bucket['model'] != _label(bucket['model'], '')
                or not all(_number(bucket.get(k)) for k in (*COUNTS, 'cost'))
                or not all(isinstance(bucket[k], int) for k in COUNTS)):
            return False
        try:
            datetime.date.fromisoformat(bucket['date'])
        except ValueError:
            return False
    return True


def _write_cache(path, files):
    parent = os.path.dirname(path)
    os.makedirs(parent, mode=0o700, exist_ok=True)
    os.chmod(parent, 0o700)
    fd, tmp = tempfile.mkstemp(prefix='.cli-history.', suffix='.tmp', dir=parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            if not fleet_compat.IS_WINDOWS:
                os.fchmod(stream.fileno(), 0o600)
            json.dump({'files': files}, stream, ensure_ascii=False, allow_nan=False, separators=(',', ':'))
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def _stream_session_id(budget, run_id):
    """Best-effort native session_id recovery from runs/<run_id>/stream.ndjson.gz."""
    if not run_id or not hasattr(budget, '_run_artifact'):
        return ''
    path = budget._run_artifact(run_id, 'stream.ndjson.gz')
    if not path or not os.path.isfile(path):
        return ''
    try:
        with gzip.open(path, 'rt', encoding='utf-8', errors='replace') as stream:
            for idx, line in enumerate(stream):
                if idx >= 12:
                    break
                try:
                    row = json.loads(line)
                except (ValueError, TypeError):
                    continue
                if not isinstance(row, dict):
                    continue
                sid = row.get('session_id')
                if isinstance(sid, str) and sid:
                    return sid
    except OSError:
        return ''
    return ''


_AGY_THINKING_RE = re.compile(r'\s*\(\s*(minimal|low|medium|high|xhigh|max)\s*\)\s*$', re.IGNORECASE)


def _strip_agy_thinking(raw_model) -> Tuple[str, str]:
    """Extract a known terminal thinking suffix before stripping it from the model label."""
    if isinstance(raw_model, str):
        text = raw_model.strip()
    else:
        text = str(raw_model).strip() if raw_model else ''
    match = _AGY_THINKING_RE.search(text)
    if not match:
        return text, 'unknown'
    return text[:match.start()].strip(), match.group(1).lower()


def _normalize_agy_main_model(raw_model: str) -> Tuple[str, str]:
    stripped, _ = _strip_agy_thinking(raw_model)
    name = stripped.lower()
    provider = 'agy-3p' if any(part in name for part in ('claude', 'opus', 'sonnet', 'haiku')) else 'agy'
    if provider == 'agy' and 'orchestrator' in name:
        for family in ('neon', 'carbon', 'hydrogen'):
            if family in name:
                return provider, f'agy/gemini-4-{family}'
    slug = re.sub(r'[^a-z0-9]+', '-', name).strip('-') or 'main'
    return provider, f'{provider}/{slug}'


def _safe_agy_conversation_id(value) -> str:
    if not isinstance(value, str):
        return ''
    candidate = value.strip()
    if (not candidate or len(candidate) > 255 or candidate in ('.', '..')
            or '/' in candidate or '\\' in candidate
            or any(ord(ch) < 32 or ord(ch) == 127 or 0xD800 <= ord(ch) <= 0xDFFF for ch in candidate)):
        return ''
    return candidate


def _agy_snapshot_timestamp(value):
    """Normalize AGY epoch-ms (or epoch-s / ISO-8601) timestamps to valid epoch seconds."""
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            ts = datetime.datetime.fromisoformat(text.replace('Z', '+00:00')).timestamp()
        except (ValueError, OverflowError, OSError):
            return None
    elif _number(value) and value > 0:
        ts = value / 1000 if value > 1e12 else float(value)
    else:
        return None
    if ts <= 0:
        return None
    try:
        datetime.date.fromtimestamp(ts)
    except (ValueError, OverflowError, OSError):
        return None
    return ts


def _row_session_id(row: Dict[str, Any]) -> str:
    """Return a ledger row's child session ID, falling back to agy-native child_conv_id.

    Never falls back to parent_conv_id: a parent conversation is not a child worker.
    """
    if not isinstance(row, dict):
        return ''
    sid = str(row.get('session_id') or '').strip()
    if not sid and str(row.get('adapter') or '') == 'agy-native':
        sid = str(row.get('child_conv_id') or '').strip()
    return sid


def _fleet_agy_session_ids(budget_mod, now, *, preloaded_runs=None) -> set:
    """Session IDs already tracked by AGY fleet ledger runs (running or completed)."""
    if preloaded_runs is None:
        load_runs = getattr(budget_mod, 'load_runs', None)
        if not callable(load_runs):
            return set()
        rows = load_runs(limit=None, now=now)
        if not isinstance(rows, list):
            return set()
    else:
        rows = preloaded_runs
    ids = set()
    for row in rows:
        if isinstance(row, dict) and str(row.get('adapter') or '') in AGY_LEDGER_ADAPTERS:
            sid = _row_session_id(row)
            if sid:
                ids.add(sid)
    return ids


def _agy_snapshot_usage(sc: Dict[str, Any]) -> Tuple[Dict[str, Any], bool]:
    read_raw, write_raw, uncached_raw = (sc.get(k) for k in ('cacheRead', 'cacheWrite', 'uncachedInput'))
    read = int(read_raw) if _number(read_raw) else None
    write = int(write_raw) if _number(write_raw) else None
    uncached = int(uncached_raw) if _number(uncached_raw) else None
    total_raw = sc.get('totalPrompt')
    has_total = _number(total_raw) and total_raw > 0
    if has_total:
        in_total = int(total_raw)
    else:
        parts = [v for v in (uncached, read, write) if v is not None]
        in_total = sum(parts) if parts else (0 if _number(total_raw) else None)
    if uncached is None and in_total is not None and (_number(total_raw) or (read is not None and write is not None)):
        uncached = max(0, in_total - (read or 0) - (write or 0))
    usage = dict(in_total=in_total, cache_read=read, cache_write=write, in_uncached=uncached)
    return usage, bool(has_total or (not _number(total_raw) and in_total is not None and in_total > 0))


def _agy_warm_cache_hit_pct(sc: Dict[str, Any], usage: Dict[str, Any]):
    """Compute a cache ratio only from a reported totalPrompt or all three explicit input parts."""
    read, total = usage.get('cache_read'), usage.get('in_total')
    if not (_number(read) and _number(total) and total > 0):
        return None
    total_raw = sc.get('totalPrompt')
    if (_number(total_raw) and total_raw > 0) or all(
            _number(sc.get(k)) for k in ('uncachedInput', 'cacheRead', 'cacheWrite')):
        return round(read / total * 100, 1)
    return None


def _agy_snapshot_cost(budget, prices, usage, model, provider, raw_cost, reported, *, has_usage, at_ts=None):
    if reported is not None:
        return reported, 'reported'
    if not has_usage:
        return None, 'unknown'
    price_usage = getattr(budget, 'price_usage', None)
    if callable(price_usage):
        # The price catalog uses bare model slugs, not display names/effort suffixes.
        bare_model = model.split('/', 1)[1] if '/' in model else model
        equivalent, _ = price_usage(dict(usage, out=0, tokens=usage['in_total'] or 0),
                                    bare_model, provider, prices=prices, at_ts=at_ts)
        if _number(equivalent):
            return float(equivalent), 'estimated_prompt_only'
    if _number(raw_cost):
        return float(raw_cost), 'reported'
    return None, 'unknown'


def scan_agy_main_conversations(agy_sessions_dir=_DEFAULT_AGY_SESSIONS, budget_mod=None, now=None, *, preloaded_runs=None) -> Dict[str, Dict[str, Any]]:
    """Read main AGY snapshots into deduplicated conversation records; never write or follow links."""
    if agy_sessions_dir is _DEFAULT_AGY_SESSIONS:
        agy_sessions_dir = default_agy_sessions_dir()
    if not agy_sessions_dir or not os.path.isdir(agy_sessions_dir) or os.path.islink(agy_sessions_dir):
        return {}
    budget = budget_mod if budget_mod is not None else _load_budget()
    cur = time.time() if now is None else now
    prices = budget.load_prices()
    if not isinstance(prices, dict):
        prices = {'models': {}}
    skip_session_ids = _fleet_agy_session_ids(budget, cur, preloaded_runs=preloaded_runs)
    sessions = {}
    try:
        # Pin the directory and open only regular, non-symlink entries relative to it.
        fd = (agy_sessions_dir if fleet_compat.IS_WINDOWS else
              os.open(agy_sessions_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW))
    except OSError:
        return {}
    try:
        with os.scandir(fd) as entries:
            for entry in entries:
                if not entry.name.endswith('.json'):
                    continue
                try:
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    leaf = (fleet_compat.open_in_dir_nofollow(
                        agy_sessions_dir, (entry.name,), nonblock=True) if fleet_compat.IS_WINDOWS else
                        os.open(entry.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd))
                    with os.fdopen(leaf, encoding='utf-8') as stream:
                        st = os.fstat(stream.fileno())
                        if not stat.S_ISREG(st.st_mode):
                            continue
                        rec = json.load(stream)
                    if not isinstance(rec, dict):
                        continue
                    conv_id = _safe_agy_conversation_id(rec.get('conversationId'))
                    id_source = 'conversationId'
                    if not conv_id:
                        conv_id = _safe_agy_conversation_id(entry.name[:-5])
                        id_source = 'filename_fallback'
                    if not conv_id or conv_id in skip_session_ids:
                        continue
                    sc = rec.get('sessionCache')
                    raw_cost = rec.get('costUsd')
                    reported = float(raw_cost) if _number(raw_cost) and raw_cost > 0 else None
                    if isinstance(sc, dict):
                        usage, has_usage = _agy_snapshot_usage(sc)
                        turns_raw = sc.get('turns')
                        turns = int(turns_raw) if _number(turns_raw) else None
                        warm_hit_pct = _agy_warm_cache_hit_pct(sc, usage)
                    else:
                        usage = dict(in_total=None, cache_read=None, cache_write=None, in_uncached=None)
                        has_usage = False
                        turns = None
                        warm_hit_pct = None
                    if not has_usage and reported is None:
                        usage = dict(in_total=None, cache_read=None, cache_write=None, in_uncached=None)
                        warm_hit_pct = None
                    raw_model = rec.get('modelId') or rec.get('modelDisplayName')
                    model_raw = raw_model if isinstance(raw_model, str) else (str(raw_model) if raw_model else '')
                    base_model, thinking = _strip_agy_thinking(raw_model)
                    provider, model = _normalize_agy_main_model(base_model)
                    first_seen_at = _agy_snapshot_timestamp(rec.get('firstSeenAt'))
                    updated_at = _agy_snapshot_timestamp(rec.get('updatedAt'))
                    if updated_at is not None:
                        timestamp_source = 'updatedAt'
                    elif first_seen_at is not None:
                        updated_at = first_seen_at
                        timestamp_source = 'firstSeenAt'
                    elif _number(st.st_mtime) and st.st_mtime > 0:
                        updated_at = float(st.st_mtime)
                        timestamp_source = 'mtime'
                    else:
                        updated_at = None
                        timestamp_source = 'unknown'
                    cost_usd, cost_source = _agy_snapshot_cost(
                        budget, prices, usage, model, provider, raw_cost, reported,
                        has_usage=has_usage, at_ts=updated_at)
                    record = dict(
                        schema_version=1,
                        conversation_id=conv_id,
                        id_source=id_source,
                        has_session_cache=isinstance(sc, dict),
                        provider=provider,
                        model=model,
                        model_raw=model_raw,
                        thinking=thinking,
                        first_seen_at=first_seen_at,
                        updated_at=updated_at,
                        timestamp_source=timestamp_source,
                        date=_date(updated_at, cur),
                        turns=turns,
                        usage=usage,
                        warm_cache_hit_pct=warm_hit_pct,
                        cost_usd=cost_usd,
                        cost_source=cost_source,
                        model_history='snapshot_only',
                    )
                    # Duplicate snapshots of one conversation are totals, not additive events.
                    rank = (updated_at if updated_at is not None else 0.0, st.st_mtime_ns, entry.name)
                    if conv_id not in sessions or rank > sessions[conv_id][0]:
                        sessions[conv_id] = (rank, record)
                except (OSError, ValueError, TypeError, UnicodeError, RecursionError):
                    continue
    except OSError:
        pass
    finally:
        if not fleet_compat.IS_WINDOWS:
            os.close(fd)
    return {conv_id: record for conv_id, (_, record) in sessions.items()}


def _agy_brain_dir(sessions_dir, agy_brain_dir=None):
    """Explicit session/test roots never discover the host brain implicitly."""
    if agy_brain_dir is not None:
        return agy_brain_dir
    if sessions_dir is _DEFAULT_AGY_SESSIONS:
        return os.environ.get('AGY_BRAIN_DIR') or os.path.join(
            os.path.dirname(os.path.abspath(default_agy_sessions_dir())), 'brain')
    if sessions_dir:
        return os.path.join(os.path.dirname(os.path.abspath(sessions_dir)), 'brain')
    return None


def _timezone_id():
    # Include DST rules/names and TZ overrides, not just today's UTC offset.
    return json.dumps([os.environ.get('TZ'), time.tzname, time.timezone,
                       time.altzone, time.daylight, getattr(time.localtime(), 'tm_gmtoff', None)],
                      separators=(',', ':'))


def _price_fingerprint(prices):
    return hashlib.sha256(json.dumps(prices, sort_keys=True, separators=(',', ':'),
                                     allow_nan=False).encode()).hexdigest()


def _stat_identity(st):
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _parse_agy_transcript(stream, budget, prices):
    """Mirror agy-check eligible turns/model carry, retaining only dated daily sums.

    An undated eligible turn still updates the carried model. Neither status nor
    step_index is an identity/filter. A partial tail may be displayed, not cached.
    """
    combined, last_model, complete = {}, 'unknown', True
    for line in stream:
        complete = line.endswith(b'\n')
        try:
            row = json.loads(line)
        except (ValueError, TypeError, UnicodeError, RecursionError):
            continue
        if (not isinstance(row, dict) or row.get('type') != 'PLANNER_RESPONSE'
                or not _number(row.get('input_tokens'))):
            continue
        raw_model = row.get('model')
        if isinstance(raw_model, str) and raw_model.strip():
            last_model = raw_model.strip()
        provider, model = _normalize_agy_main_model(last_model)
        created = row.get('created_at')
        if not isinstance(created, str):
            continue
        try:
            ts = datetime.datetime.fromisoformat(created.replace('Z', '+00:00')).timestamp()
            date = datetime.date.fromtimestamp(ts).isoformat()
        except (ValueError, OverflowError, OSError):
            continue
        def counter(*names):
            return next((int(row[name]) for name in names if _number(row.get(name))), 0)
        usage = dict(in_uncached=int(row['input_tokens']),
                     cache_read=counter('cache_read_tokens', 'cache_read_input_tokens'),
                     cache_write=counter('cache_creation_input_tokens', 'cache_creation_tokens',
                                         'cache_write_tokens'),
                     out=_count(row.get('output_tokens')))
        usage['in_total'] = sum(usage[k] for k in ('in_uncached', 'cache_read', 'cache_write'))
        usage['tokens'] = usage['in_total'] + usage['out']
        _merge(combined, dict(usage, date=date, provider=provider, source='agy-main',
                             model=model, turns=1,
                             cost=_priced(budget, prices, usage, model, provider, at_ts=ts)))
    return list(combined.values()), complete


def _scan_agy_main_sessions(sessions_dir, *, skip_session_ids, cur, budget, prices,
                            agy_brain_dir=None, old=None, files=None) -> List[Dict[str, Any]]:
    """Read per-turn daily usage beneath pinned, non-symlink directory FDs.

    Snapshot scorecards deliberately remain in scan_agy_main_conversations().
    Check exclusions before opening a conversation or consulting its cache.
    """
    brain = _agy_brain_dir(sessions_dir, agy_brain_dir)
    if not brain:
        return []
    brain = os.path.abspath(os.path.expanduser(os.fspath(brain)))
    old = {} if old is None else old
    files = {} if files is None else files
    combined = {}
    tz_id, price_fp = _timezone_id(), _price_fingerprint(prices)
    flags = 0 if fleet_compat.IS_WINDOWS else os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        root_fd = brain if fleet_compat.IS_WINDOWS else os.open(brain, flags)
    except OSError:
        return []
    try:
        with os.scandir(root_fd) as entries:
            for entry in entries:
                cid = _safe_agy_conversation_id(entry.name)
                if not cid or cid in skip_session_ids:
                    continue
                fd = None
                try:
                    if fleet_compat.IS_WINDOWS:
                        leaf = fleet_compat.open_in_dir_nofollow(
                            brain, (entry.name, '.system_generated', 'logs', 'transcript.jsonl'), nonblock=True)
                    else:
                        fd = os.open(entry.name, flags, dir_fd=root_fd)
                        for component in ('.system_generated', 'logs'):
                            nxt = os.open(component, flags, dir_fd=fd)
                            os.close(fd)
                            fd = nxt
                        leaf = os.open('transcript.jsonl', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                                       dir_fd=fd)
                    with os.fdopen(leaf, 'rb') as stream:
                        before = os.fstat(stream.fileno())
                        if not stat.S_ISREG(before.st_mode):
                            continue
                        path = os.path.join(brain, cid, '.system_generated', 'logs', 'transcript.jsonl')
                        cached = old.get(path)
                        if _valid_entry(cached, before, cid, 'agy-main', path=path,
                                        tz_id=tz_id, price_fp=price_fp):
                            buckets, complete = cached['buckets'], True
                        else:
                            buckets, complete = _parse_agy_transcript(stream, budget, prices)
                        after = os.fstat(stream.fileno())
                        if complete and _stat_identity(before) == _stat_identity(after):
                            files[path] = dict(path=path, session_id=cid, dev=before.st_dev,
                                               ino=before.st_ino, size=before.st_size,
                                               mtime_ns=before.st_mtime_ns, ctime_ns=before.st_ctime_ns,
                                               parser_ver=PARSER_VER, tz_id=tz_id,
                                               price_fp=price_fp, buckets=buckets)
                        for bucket in buckets:
                            _merge(combined, bucket)
                except (OSError, ValueError):
                    continue
                finally:
                    if fd is not None:
                        os.close(fd)
    except OSError:
        pass
    finally:
        if not fleet_compat.IS_WINDOWS:
            os.close(root_fd)
    return list(combined.values())


_BRAIN_SUMMARY_CACHE = {}
_BRAIN_SUMMARY_CACHE_MAX = 256
_BRAIN_SUMMARY_MAX_BYTES = 16 * 1024 * 1024
# Keys written by real Antigravity transcript steps (including fields read above).
_BRAIN_TRANSCRIPT_EVENT_KEYS = frozenset({
    'type', 'role', 'step_type', 'step_index', 'created_at',
    'plannerResponse', 'userInput', 'usage', 'usageMetadata', 'metadata',
    'model', 'content', 'message', 'messages', 'events', 'prompt', 'text',
    'input_tokens', 'output_tokens', 'cache_read_tokens', 'cache_read_input_tokens',
    'cache_creation_input_tokens', 'cache_creation_tokens', 'cache_write_tokens',
})


def _brain_summary_lines(stream, size):
    """Yield lines from a transcript, bounding oversized files to head + tail bytes."""
    limit = max(1024, int(_BRAIN_SUMMARY_MAX_BYTES))
    if size <= limit:
        for line in stream.read(limit).split(b'\n'):
            yield line
        return
    head_size = limit // 2
    tail_size = limit - head_size
    head = stream.read(head_size)
    stream.seek(max(0, size - tail_size))
    tail = stream.read(tail_size)
    # Drop head's unterminated tail fragment and tail's leading partial line.
    for line in head.split(b'\n')[:-1]:
        yield line
    for line in tail.split(b'\n')[1:]:
        yield line


def _cache_brain_summary(key, value):
    while len(_BRAIN_SUMMARY_CACHE) >= _BRAIN_SUMMARY_CACHE_MAX and _BRAIN_SUMMARY_CACHE:
        try:
            _BRAIN_SUMMARY_CACHE.pop(next(iter(_BRAIN_SUMMARY_CACHE)))
        except (StopIteration, KeyError):
            break
    _BRAIN_SUMMARY_CACHE[key] = value


def scan_brain_main_session_summaries(brain_dir, *, skip_session_ids=(), cur=None,
                                      budget=None, prices=None,
                                      max_age_sec=7 * 86400, limit=20) -> Dict[str, Dict[str, Any]]:
    """Return non-PII main-session summaries from recent brain transcripts only.

    Never follows symlinks or consults HUD session snapshots. Candidate transcripts
    are stat-checked through pinned directory FDs before only the newest bounded
    subset is opened and parsed.
    """
    if not brain_dir:
        return {}
    try:
        brain = os.path.abspath(os.path.expanduser(os.fspath(brain_dir)))
        limit_n = max(0, int(limit))
        max_age = float(max_age_sec)
    except (TypeError, ValueError, OverflowError, OSError):
        return {}
    if limit_n == 0:
        return {}
    now = time.time() if cur is None else cur
    skip_ids = set(skip_session_ids or ())
    priced_scan = budget is not None and prices is not None
    try:
        price_fp = _price_fingerprint(prices) if (priced_scan and isinstance(prices, dict)) else None
    except (TypeError, ValueError, RecursionError):
        price_fp = ('unhashable', id(prices))
    dir_flags = 0 if fleet_compat.IS_WINDOWS else os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    leaf_flags = 0 if fleet_compat.IS_WINDOWS else os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    try:
        root_fd = brain if fleet_compat.IS_WINDOWS else os.open(brain, dir_flags)
    except OSError:
        return {}

    def open_transcript_leaf(cid):
        if fleet_compat.IS_WINDOWS:
            return fleet_compat.open_in_dir_nofollow(
                brain, (cid, '.system_generated', 'logs', 'transcript.jsonl'), nonblock=True)
        fd = os.open(cid, dir_flags, dir_fd=root_fd)
        try:
            for component in ('.system_generated', 'logs'):
                nxt = os.open(component, dir_flags, dir_fd=fd)
                os.close(fd)
                fd = nxt
            return os.open('transcript.jsonl', leaf_flags, dir_fd=fd)
        finally:
            os.close(fd)

    candidates = []
    summaries: Dict[str, Dict[str, Any]] = {}
    try:
        with os.scandir(root_fd) as entries:
            for entry in entries:
                cid = _safe_agy_conversation_id(entry.name)
                if not cid or cid in skip_ids:
                    continue
                leaf_fd = None
                try:
                    leaf_fd = open_transcript_leaf(cid)
                    st = os.fstat(leaf_fd)
                    if stat.S_ISREG(st.st_mode) and now - st.st_mtime <= max_age:
                        candidates.append((float(st.st_mtime), cid))
                except (OSError, ValueError, TypeError, OverflowError):
                    continue
                finally:
                    if leaf_fd is not None:
                        os.close(leaf_fd)

        candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
        for _, cid in candidates[:max(limit_n * 2, 40)]:
            if len(summaries) >= limit_n:
                break
            leaf_fd = None
            try:
                leaf_fd = open_transcript_leaf(cid)
                with os.fdopen(leaf_fd, 'rb') as stream:
                    leaf_fd = None  # stream owns the descriptor now
                    st = os.fstat(stream.fileno())
                    if not stat.S_ISREG(st.st_mode):
                        continue
                    cache_key = (cid, st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, price_fp)
                    if cache_key in _BRAIN_SUMMARY_CACHE:
                        cached = _BRAIN_SUMMARY_CACHE.pop(cache_key)
                        _BRAIN_SUMMARY_CACHE[cache_key] = cached  # refresh LRU recency
                        if cached is not None:
                            summaries[cid] = dict(cached, usage=dict(cached['usage']))
                        continue
                    limit_bytes = max(1024, int(_BRAIN_SUMMARY_MAX_BYTES))
                    usage_partial = st.st_size > limit_bytes
                    first_ts = last_ts = None
                    last_raw_model = 'unknown'
                    turns = 0
                    step_count = 0
                    totals = dict(in_uncached=0, cache_read=0, cache_write=0, out=0, in_total=0)
                    warm = dict(in_uncached=0, cache_read=0, cache_write=0)
                    cost_api_eq = 0.0
                    for raw_line in _brain_summary_lines(stream, st.st_size):
                        try:
                            row = json.loads(raw_line)
                        except (ValueError, TypeError, UnicodeError, RecursionError):
                            continue
                        if not isinstance(row, dict) or not (row.keys() & _BRAIN_TRANSCRIPT_EVENT_KEYS):
                            continue
                        step_count += 1
                        ts = _agy_snapshot_timestamp(row.get('created_at'))
                        if ts is not None:
                            first_ts = ts if first_ts is None else min(first_ts, ts)
                            last_ts = ts if last_ts is None else max(last_ts, ts)
                        if row.get('type') != 'PLANNER_RESPONSE' or not _number(row.get('input_tokens')):
                            continue
                        raw_model = row.get('model')
                        if isinstance(raw_model, str) and raw_model.strip():
                            last_raw_model = raw_model.strip()
                        base_model, _ = _strip_agy_thinking(last_raw_model)
                        turn_provider, turn_model = _normalize_agy_main_model(base_model)
                        def counter(*names):
                            return next((int(row[k]) for k in names if _number(row.get(k))), 0)
                        turn_usage = dict(
                            in_uncached=int(row['input_tokens']),
                            cache_read=counter('cache_read_tokens', 'cache_read_input_tokens'),
                            cache_write=counter('cache_creation_input_tokens', 'cache_creation_tokens',
                                                'cache_write_tokens'),
                            out=_count(row.get('output_tokens')),
                        )
                        turn_usage['in_total'] = sum(turn_usage[k] for k in (
                            'in_uncached', 'cache_read', 'cache_write'))
                        turns += 1
                        for key in totals:
                            totals[key] += turn_usage[key]
                        if turns > 1:
                            for key in warm:
                                warm[key] += turn_usage[key]
                        if budget is not None and prices is not None:
                            try:
                                priced = _priced(budget, prices, turn_usage, turn_model, turn_provider,
                                                 at_ts=ts if ts is not None else st.st_mtime)
                                cost_api_eq += _cost(priced)
                            except Exception:
                                pass
                    if turns == 0 and step_count == 0:
                        _cache_brain_summary(cache_key, None)
                        continue
                    usage = dict(totals, tokens=totals['in_total'] + totals['out'])
                    warm_in_total = warm['in_uncached'] + warm['cache_read'] + warm['cache_write']
                    warm_usage = dict(in_uncached=warm['in_uncached'], cache_read=warm['cache_read'],
                                      cache_write=warm['cache_write'], in_total=warm_in_total)
                    warm_sc = dict(totalPrompt=warm_in_total, uncachedInput=warm['in_uncached'],
                                   cacheRead=warm['cache_read'], cacheWrite=warm['cache_write'])
                    base_model, thinking = _strip_agy_thinking(last_raw_model)
                    provider, model = _normalize_agy_main_model(base_model)
                    summaries[cid] = dict(
                        conversation_id=cid,
                        source='transcript',
                        started_at=first_ts if first_ts is not None else float(st.st_mtime),
                        updated_at=max(last_ts, st.st_mtime) if last_ts is not None else float(st.st_mtime),
                        raw_model=last_raw_model,
                        provider=provider,
                        model=model,
                        thinking=thinking,
                        turns=turns,
                        step_count=step_count,
                        usage_partial=usage_partial,
                        usage=usage,
                        tokens=usage['tokens'],
                        warm_cache_hit_pct=_agy_warm_cache_hit_pct(warm_sc, warm_usage),
                        cost_api_eq=cost_api_eq,
                    )
                    _cache_brain_summary(cache_key, dict(summaries[cid], usage=dict(usage)))
            except (OSError, ValueError, TypeError, UnicodeError, RecursionError):
                continue
            finally:
                if leaf_fd is not None:
                    os.close(leaf_fd)
    except OSError:
        return summaries
    finally:
        if not fleet_compat.IS_WINDOWS:
            os.close(root_fd)
    return summaries


def _ledger_usage(raw, row_tokens=None):
    usage = {key: _count(raw.get(key)) for key in COUNTS if key != 'turns'}
    # Display counts may be normalized below; never turn an inconsistent reported
    # total (or an upstream rejection) into apparently valid pricing evidence.
    if raw.get('invalid_counters') is True or (
            _number(raw.get('in_total')) and raw['in_total'] < sum(
                raw[k] if _number(raw.get(k)) else 0
                for k in ('in_uncached', 'cache_read', 'cache_write'))):
        usage['invalid_counters'] = True
    if not _number(raw.get('in_total')):
        usage['in_total'] = usage['in_uncached'] + usage['cache_read'] + usage['cache_write']
    elif usage['cache_write'] and _number(raw.get('in_uncached')) and _number(raw.get('cache_read')):
        usage['in_total'] = max(usage['in_total'],
                                usage['in_uncached'] + usage['cache_read'] + usage['cache_write'])
    if not _number(raw.get('in_uncached')):
        usage['in_uncached'] = max(0, usage['in_total'] - usage['cache_read'] - usage['cache_write'])
    usage['tokens'] = _count(row_tokens) if _number(row_tokens) else usage['in_total'] + usage['out']
    if usage['cache_write']:
        usage['tokens'] = max(usage['tokens'], usage['in_total'] + usage['out'])
    return usage


def _ledger_buckets(row, *, budget, prices, cur, scope, source):
    """Normalize a completed ledger run identically in both history scopes,
    expanding validated daily splits before mixed-model usage buckets."""
    daily = row.get('usage_by_day')
    validate_days = getattr(budget, '_validated_usage_by_day', None)
    daily = validate_days(daily) if callable(validate_days) else None
    if daily:
        buckets = []
        for entry in daily:
            # Compact daily evidence has a date, not an exact execution time.
            # Do not let the parent run's started_at override this day's rates.
            ts = datetime.datetime.fromisoformat(entry['date'] + 'T12:00:00').timestamp()
            split = dict(row, ts=ts, started_at=ts, model=entry['model'], model_resolved=entry['model'],
                         pool=entry['pool'], usage=entry, turns=entry['turns'], tokens=entry['tokens'])
            for key in ('usage_by_day', 'usage_by_model', 'cost_api_eq', 'cost_usd', 'cost_cash'):
                split.pop(key, None)
            for bucket in _ledger_buckets(split, budget=budget, prices=prices, cur=cur,
                                           scope=scope, source=source):
                bucket['date'] = entry['date']
                bucket['turns'] = entry['turns']
                buckets.append(bucket)
        return buckets
    raw = row.get('usage')
    raw = raw if isinstance(raw, dict) else {}
    usage = _ledger_usage(raw, row.get('tokens'))
    raw_model = next((label for label in (_label(row.get('model_resolved'), ''), _label(row.get('model'), ''))
                      if label), 'fleet')
    provider = normalize_provider(row.get('pool'), raw_model)
    if scope == 'none' and (row.get('adapter') in AGY_LEDGER_ADAPTERS or _is_excluded(provider, raw_model)):
        return []
    # Keep Antigravity models distinct from direct Claude/Google usage.
    model = (f'{provider}/{raw_model}'
             if provider in ('agy', 'agy-3p') and '/' not in raw_model else raw_model)
    has_token_usage = (raw.get('coverage') != 'none'
                       and any(_number(raw.get(k)) for k in ('in_uncached', 'in_total', 'cache_read', 'cache_write', 'out')))
    price_in = dict(usage, coverage=raw.get('coverage') if has_token_usage and raw.get('coverage') else ('full' if has_token_usage else 'none'))
    fallback = next((row[k] for k in ('cost_api_eq', 'cost_usd', 'cost_cash') if _number(row.get(k))), None)
    turns_raw = row.get('turns')
    if not _number(turns_raw) and row.get('adapter') == 'agy-native':
        turns_raw = raw.get('turns')
    default_turns = max(1, _count(turns_raw))
    raw_ts = row.get('started_at') or row.get('ts')
    at_ts = _agy_snapshot_timestamp(raw_ts)
    common = dict(date=_date(raw_ts, cur), source=source,
                  telemetry_only=row.get('telemetry_only') is True)
    ubm = row.get('usage_by_model')
    entries = (list(ubm.values()) if isinstance(ubm, dict)
               else list(ubm) if isinstance(ubm, (list, tuple)) else [])
    entries = [e for e in entries if isinstance(e, dict)]
    if entries:
        buckets = []
        for entry in entries:
            entry_raw = entry.get('usage') if isinstance(entry.get('usage'), dict) else entry
            entry_usage = _ledger_usage(entry_raw, entry.get('tokens'))
            entry_model = _label(entry.get('model'), _label(entry_raw.get('model'), raw_model))
            entry_provider = normalize_provider(entry.get('pool') or row.get('pool'), entry_model)
            if scope == 'none' and _is_excluded(entry_provider, entry_model):
                continue
            entry_labeled = (f'{entry_provider}/{entry_model}'
                             if entry_provider in ('agy', 'agy-3p') and '/' not in entry_model else entry_model)
            entry_has_tokens = (entry_raw.get('coverage') != 'none'
                                and any(_number(entry_raw.get(k)) for k in ('in_uncached', 'in_total', 'cache_read', 'cache_write', 'out')))
            entry_price_in = dict(entry_usage, coverage=(entry_raw.get('coverage') if entry_has_tokens and entry_raw.get('coverage')
                                                         else ('full' if entry_has_tokens else 'none')))
            if entry_raw.get('invalid_counters') is True or (
                    _number(entry_raw.get('in_total')) and entry_raw['in_total'] < sum(
                        entry_raw[k] if _number(entry_raw.get(k)) else 0
                        for k in ('in_uncached', 'cache_read', 'cache_write'))):
                entry_price_in['invalid_counters'] = True
            entry_fallback = float(entry['cost_api_eq']) if _number(entry.get('cost_api_eq')) else None
            entry_turns = entry.get('turns')
            if not _number(entry_turns) and _number(entry_raw.get('turns')):
                entry_turns = entry_raw['turns']
            buckets.append(dict(entry_usage, **common, model=entry_labeled, provider=entry_provider,
                                turns=max(1, _count(entry_turns)) if entry_turns is not None else default_turns,
                                cost=_priced(budget, prices, entry_price_in, entry_model, entry_provider,
                                             entry_fallback, at_ts=at_ts)))
        return buckets
    return [dict(usage, **common, model=model, provider=provider, turns=default_turns,
                 cost=_priced(budget, prices, price_in, raw_model, provider, fallback, at_ts=at_ts))]


def _ledger_bucket(row, *, budget, prices, cur, scope, source):
    buckets = _ledger_buckets(row, budget=budget, prices=prices, cur=cur, scope=scope, source=source)
    return buckets[0] if buckets else None


def scan_fleet_history(budget_mod=None, *, now=None, include_agy=False, agy_scope=None) -> List[Dict[str, Any]]:
    """Ledger-only dispatch totals, without external histories, dedupe or main AGY."""
    scope = normalize_agy_scope(agy_scope, include_agy)
    budget = budget_mod if budget_mod is not None else _load_budget()
    cur = time.time() if now is None else now
    prices, combined = budget.load_prices(), {}
    rows = budget.load_runs(limit=None, now=cur) or []
    billed_agy_sids = {
        _row_session_id(row)
        for row in rows
        if str(row.get('adapter') or '') == 'agy' and _row_session_id(row)
    }
    for row in rows:
        if row.get('exit_class') == 'running':
            continue
        adapter = str(row.get('adapter') or '')
        sid = _row_session_id(row)
        if adapter == 'agy-native' and sid and sid in billed_agy_sids:
            continue
        source = adapter if adapter in AGY_LEDGER_ADAPTERS else (adapter or 'fleet')
        for bucket in _ledger_buckets(row, budget=budget, prices=prices, cur=cur, scope=scope, source=source):
            _merge(combined, bucket)
    return list(combined.values())


def scan_history(budget_mod=None, *, roots=None, now=None, include_agy=False, agy_scope=None,
                 agy_sessions_dir=_DEFAULT_AGY_SESSIONS, agy_brain_dir=None, history_scope='all'):
    """Scan CLI trees/main AGY, or take the strictly ledger-only fleet path."""
    hscope = normalize_history_scope(history_scope)
    scope = normalize_agy_scope(agy_scope, include_agy)
    if hscope == 'fleet':
        return scan_fleet_history(budget_mod, now=now, agy_scope=scope)
    budget = budget_mod if budget_mod is not None else _load_budget()
    cur = time.time() if now is None else now
    if agy_sessions_dir is _DEFAULT_AGY_SESSIONS:
        if roots is None:
            agy_brain_dir = _agy_brain_dir(agy_sessions_dir, agy_brain_dir)
            agy_sessions_dir = default_agy_sessions_dir()
        else:
            agy_sessions_dir = None
    roots = default_roots() if roots is None else roots
    prices = budget.load_prices()
    price_fp, tz_id = _price_fingerprint(prices), _timezone_id()
    cache_path = os.path.join(budget._budget_dir(), 'cli-history-cache.json')
    old = _read_cache(cache_path)
    files, combined, ext_sessions, seen = {}, {}, {s: set() for s in SOURCES}, set()
    changed = False
    for source in SOURCES:
        root = roots.get(source)
        if root is None:
            continue
        for path, st, session_id in _walk(root, source):
            if path in seen:
                continue
            seen.add(path)
            entry = old.get(path)
            if not _valid_entry(entry, st, session_id, source, tz_id=tz_id, price_fp=price_fp):
                changed = True
                buckets = _parse_file(path, source, st.st_mtime, budget, prices)
                if buckets is None:
                    continue
                entry = {'mtime_ns': st.st_mtime_ns, 'size': st.st_size, 'parser_ver': PARSER_VER,
                         'session_id': session_id, 'buckets': buckets, 'price_fp': price_fp, 'tz_id': tz_id}
                try:
                    after = os.stat(path)
                    if (after.st_mtime_ns, after.st_size) == (st.st_mtime_ns, st.st_size):
                        files[path] = entry
                except OSError:
                    pass
            else:
                files[path] = entry
            if any(bucket.get('tokens', 0) > 0 for bucket in entry['buckets']):
                ext_sessions[source].update(_native_session_ids(source, session_id))
            for bucket in entry['buckets']:
                _merge(combined, bucket)
    rows = budget.load_runs(limit=None, now=cur) or []
    billed_agy_sids = {
        _row_session_id(row)
        for row in rows
        if str(row.get('adapter') or '') == 'agy' and _row_session_id(row)
    }
    fleet_agy_sids = _fleet_agy_session_ids(budget, cur, preloaded_runs=rows)
    for row in rows:
        adapter = str(row.get('adapter') or '')
        sid = _row_session_id(row)
        if row.get('exit_class') == 'running':
            continue
        if adapter == 'agy-native' and sid and sid in billed_agy_sids:
            continue
        if adapter in ext_sessions:
            sid = row.get('session_id') if isinstance(row.get('session_id'), str) else ''
            if not sid and adapter == 'claude' and row.get('run_id'):
                sid = _stream_session_id(budget, row['run_id'])
            if sid and sid in ext_sessions[adapter]:
                continue
        source = adapter if adapter in AGY_LEDGER_ADAPTERS else 'fleet'
        for bucket in _ledger_buckets(row, budget=budget, prices=prices, cur=cur, scope=scope,
                                      source=source):
            _merge(combined, bucket)
    if scope == 'all':
        for bucket in _scan_agy_main_sessions(agy_sessions_dir, skip_session_ids=fleet_agy_sids,
                                              cur=cur, budget=budget, prices=prices,
                                              agy_brain_dir=agy_brain_dir, old=old, files=files):
            _merge(combined, bucket)
    if changed or files != old:
        try:
            _write_cache(cache_path, files)
        except OSError:
            pass  # Read-only/unavailable cache must not disable historical usage.
    return list(combined.values())


def clamp_weeks(weeks):
    try:
        return max(1, min(52, int(weeks)))
    except (ValueError, TypeError, OverflowError):
        return 16


def clamp_days(days):
    """0 means All time; otherwise clamp to 1..3650 days (default 112 = 16w)."""
    try:
        val = int(days)
        if val == 0:
            return 0
        return max(1, min(3650, val))
    except (ValueError, TypeError, OverflowError):
        return 112


def _hit(read, total):
    return read / total * 100.0 if total > 0 and read <= total else None


def build_heatmap(budget_mod=None, *, weeks=16, metric='tokens', provider=None, model=None,
                  source=None, roots=None, now=None, buckets=None, include_agy=False, agy_scope=None,
                  history_scope='all'):
    """Build the locked Sun..Sat heatmap contract, using local calendar dates.

    providers/sources are window-wide facets; models respects provider/source but
    not the selected model. Active days and peak use the selected metric.
    """
    if metric not in METRICS:
        raise ValueError('Invalid metric')
    hscope = normalize_history_scope(history_scope)
    scope = normalize_agy_scope(agy_scope, include_agy)
    if hscope == 'fleet' and scope == 'all':
        scope = 'delegated'
    weeks = clamp_weeks(weeks)
    cur = time.time() if now is None else now
    today = datetime.date.fromtimestamp(cur)
    start = today - datetime.timedelta(days=(today.weekday() + 1) % 7 + (weeks - 1) * 7)
    start_s, end_s = start.isoformat(), today.isoformat()
    buckets = (scan_history(budget_mod, roots=roots, now=cur, agy_scope=scope, history_scope=hscope)
               if buckets is None else buckets)
    window = [b for b in buckets if start_s <= b['date'] <= end_s and _in_agy_scope(b, scope)]
    providers = sorted({b['provider'] for b in window})
    sources = sorted({b['source'] for b in window})
    scoped = [b for b in window if (not provider or b['provider'] == provider)
              and (not source or b['source'] == source)]
    models = sorted({b['model'] for b in scoped})
    days = {}
    for offset in range((today - start).days + 1):
        date = (start + datetime.timedelta(days=offset)).isoformat()
        days[date] = dict.fromkeys(DAY_COUNTS, 0)
        days[date].update(date=date, cost=0.0, by_model={}, by_source={})
    for bucket in scoped:
        if model and bucket['model'] != model:
            continue
        day = days[bucket['date']]
        for key in DAY_COUNTS:
            day[key] += bucket[key]
        day['cost'] = _add_cost(day['cost'], bucket['cost'])
        for field, key in (('by_model', (bucket['model'], bucket['provider'])), ('by_source', bucket['source'])):
            dest = day[field]
            if key not in dest:
                dest[key] = dict(label=bucket['model'] if field == 'by_model' else bucket['source'],
                                 tokens=0, cost=0.0, turns=0)
                if field == 'by_model':
                    dest[key]['provider'] = bucket['provider']
            for count in ('tokens', 'turns'):
                dest[key][count] += bucket[count]
            dest[key]['cost'] = _add_cost(dest[key]['cost'], bucket['cost'])
    totals = dict.fromkeys(DAY_COUNTS, 0)
    totals.update(cost=0.0, active_days=0, warm_hit_pct=None, peak_day=None, peak_val=0)
    win_models, win_sources = {}, {}
    for bucket in scoped:
        if model and bucket['model'] != model:
            continue
        for dest, key, is_m in ((win_models, (bucket['model'], bucket['provider']), True),
                                (win_sources, bucket['source'], False)):
            if key not in dest:
                dest[key] = dict(label=bucket['model'] if is_m else bucket['source'],
                                 tokens=0, cost=0.0, turns=0)
                if is_m:
                    dest[key]['provider'] = bucket['provider']
            for count in ('tokens', 'turns'):
                dest[key][count] += bucket[count]
            dest[key]['cost'] = _add_cost(dest[key]['cost'], bucket['cost'])
    for day in days.values():
        for key in DAY_COUNTS:
            totals[key] += day[key]
        totals['cost'] = _add_cost(totals['cost'], day['cost'])
        if day[metric] > 0:
            totals['active_days'] += 1
        if day[metric] > totals['peak_val']:
            totals['peak_day'], totals['peak_val'] = day['date'], day[metric]
        day['cache_hit_pct'] = _hit(day['cache_read'], day['in_total'])
        for field in ('by_model', 'by_source'):
            values = sorted(day[field].values(), key=lambda v: (-v[metric], v['label'], v.get('provider', '')))
            if field == 'by_model':
                day['model_count'] = sum(1 for v in values if v[metric] > 0)
            day[field] = values[:6] if field == 'by_model' else values
    totals['warm_hit_pct'] = _hit(totals['cache_read'], totals['in_total'])
    sorted_wm = sorted(win_models.values(), key=lambda v: (-v[metric], v['label'], v.get('provider', '')))
    sorted_ws = sorted(win_sources.values(), key=lambda v: (-v[metric], v['label']))
    totals['model_count'] = sum(1 for v in sorted_wm if v[metric] > 0)
    totals['by_model'] = sorted_wm[:8]
    totals['by_source'] = sorted_ws
    return {'ok': True, 'weeks': weeks, 'metric': metric, 'agy_scope': scope, 'history_scope': hscope,
            'start_date': start_s, 'end_date': end_s,
            'providers': providers, 'models': models, 'sources': sources, 'totals': totals,
            'days': list(days.values())}


def build_matrix(budget_mod=None, *, days=112, metric='tokens', provider=None, max_rows=12,
                 roots=None, now=None, buckets=None, include_agy=False, agy_scope=None,
                 history_scope='all'):
    """Build a dense Model x CLI-Source cross-tab matrix across tracked CLIs."""
    if metric not in METRICS:
        raise ValueError('Invalid metric')
    hscope = normalize_history_scope(history_scope)
    scope = normalize_agy_scope(agy_scope, include_agy)
    if hscope == 'fleet' and scope == 'all':
        scope = 'delegated'
    days = clamp_days(days)
    try:
        max_rows = max(1, min(40, int(max_rows)))
    except (ValueError, TypeError, OverflowError):
        max_rows = 12
    cur = time.time() if now is None else now
    today = datetime.date.fromtimestamp(cur)
    end_s = today.isoformat()
    start_s = None if days == 0 else (today - datetime.timedelta(days=days - 1)).isoformat()
    buckets = (scan_history(budget_mod, roots=roots, now=cur, agy_scope=scope, history_scope=hscope)
               if buckets is None else buckets)
    window = [b for b in buckets if b['date'] <= end_s
              and (start_s is None or b['date'] >= start_s) and _in_agy_scope(b, scope)]
    if start_s is None and window:
        start_s = min(b['date'] for b in window)
    providers = sorted({b['provider'] for b in window})
    scoped = [b for b in window if not provider or b['provider'] == provider]

    row_map = {}
    col_map = {}
    totals = dict.fromkeys(DAY_COUNTS, 0)
    totals.update(cost=0.0)
    for b in scoped:
        if b['tokens'] <= 0 and b['turns'] <= 0 and b['cost'] <= 0:
            continue
        rkey = (b['model'], b['provider'])
        row = row_map.get(rkey)
        if row is None:
            row = dict.fromkeys(DAY_COUNTS, 0)
            row.update(label=b['model'], provider=b['provider'], is_other=False, cost=0.0, cells={})
            row_map[rkey] = row
        src = b['source']
        cell = row['cells'].get(src)
        if cell is None:
            cell = {'tokens': 0, 'cost': 0.0, 'turns': 0}
            row['cells'][src] = cell
        col = col_map.get(src)
        if col is None:
            col = dict.fromkeys(DAY_COUNTS, 0)
            col.update(cost=0.0)
            col_map[src] = col
        for key in DAY_COUNTS:
            row[key] += b[key]
            col[key] += b[key]
            totals[key] += b[key]
        row['cost'] = _add_cost(row['cost'], b['cost'])
        col['cost'] = _add_cost(col['cost'], b['cost'])
        totals['cost'] = _add_cost(totals['cost'], b['cost'])
        cell['tokens'] += b['tokens']
        cell['turns'] += b['turns']
        cell['cost'] = _add_cost(cell['cost'], b['cost'])

    sources = sorted(col_map.keys(), key=lambda s: (-col_map[s][metric], -col_map[s]['tokens'], s))
    ranked = sorted(row_map.values(), key=lambda r: (-r[metric], -r['tokens'], r['label'], r['provider']))
    model_count = len(ranked)
    display = []
    for row in ranked[:max_rows]:
        out_row = dict(row)
        out_row['cache_hit_pct'] = _hit(row['cache_read'], row['in_total'])
        display.append(out_row)
    if len(ranked) > max_rows:
        rest = dict.fromkeys(DAY_COUNTS, 0)
        rest.update(label=f'Other (+{len(ranked) - max_rows} models)', provider='', is_other=True, cost=0.0, cells={})
        for row in ranked[max_rows:]:
            for key in DAY_COUNTS:
                rest[key] += row[key]
            rest['cost'] = _add_cost(rest['cost'], row['cost'])
            for src, c in row['cells'].items():
                dest = rest['cells'].setdefault(src, {'tokens': 0, 'cost': 0.0, 'turns': 0})
                dest['tokens'] += c['tokens']
                dest['turns'] += c['turns']
                dest['cost'] = _add_cost(dest['cost'], c['cost'])
        rest['cache_hit_pct'] = _hit(rest['cache_read'], rest['in_total'])
        display.append(rest)

    by_source = {}
    for src in sources:
        c = col_map[src]
        by_source[src] = {'tokens': c['tokens'], 'cost': c['cost'], 'turns': c['turns'],
                          'cache_hit_pct': _hit(c['cache_read'], c['in_total'])}
    totals['warm_hit_pct'] = _hit(totals['cache_read'], totals['in_total'])
    totals['model_count'] = model_count
    totals['by_source'] = by_source
    return {'ok': True, 'days': days, 'metric': metric, 'agy_scope': scope, 'history_scope': hscope,
            'start_date': start_s or end_s, 'end_date': end_s,
            'providers': providers, 'sources': sources, 'totals': totals, 'rows': display}


def run_self_tests():
    from contextlib import ExitStack
    from types import SimpleNamespace
    from unittest.mock import Mock, patch

    tests = []
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH') or tempfile.gettempdir()) as td, ExitStack() as stack:
        budget = _load_budget()
        bdir = os.path.join(td, 'budget')
        prices_path = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), 'defaults', 'prices.json')
        with open(prices_path, encoding='utf-8') as stream:
            prices = json.load(stream)
        stack.enter_context(patch.object(budget, '_budget_dir', return_value=bdir))
        stack.enter_context(patch.object(budget, 'load_prices', return_value=prices))
        roots = {source: os.path.join(td, source) for source in SOURCES}
        now = datetime.datetime(2026, 12, 9, 12).timestamp()  # Wednesday, local time.
        stamp = datetime.datetime.fromtimestamp(now, datetime.timezone.utc).isoformat()
        today = datetime.date.fromtimestamp(now).isoformat()

        def fixture(source, name, records):
            path = os.path.join(roots[source], 'nested', name)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, 'w', encoding='utf-8') as stream:
                for rec in records:
                    stream.write(rec + '\n' if isinstance(rec, str) else json.dumps(rec) + '\n')
            os.utime(path, (now, now))
            return path

        claude = lambda mid, n: {'type': 'assistant', 'timestamp': stamp, 'message': {'id': mid, 'model': 'claude-sonnet-4-5', 'usage': {'input_tokens': n, 'cache_read_input_tokens': 20, 'cache_creation_input_tokens': 3, 'output_tokens': 4}}}
        cpath = fixture('claude', 'session-c.jsonl', [claude('m1', 1), 'broken', [], claude('m1', 10), {'type': 'assistant', 'message': None}])
        def pi_message(model='gpt-6.1-sol', provider='openai-codex', cost=99):
            return {'type': 'message', 'timestamp': stamp, 'message': {'role': 'assistant', 'model': model, 'provider': provider, 'usage': {'input': 10, 'cacheRead': 20, 'cacheWrite': 3, 'output': 4, 'cost': {'total': cost}}}}
        ppath = fixture('pi', 'pi.jsonl', [pi_message(), {'type': 'message', 'message': {'role': 'user', 'usage': {'input': 999}}}])
        fixture('omp', 'omp.jsonl', [pi_message('custom-model', 'Custom', 0.25)])
        def codex(tot, last=True):
            return {'type': 'event_msg', 'timestamp': stamp, 'payload': {'type': 'token_count', 'info': {'total_token_usage': {'total_tokens': tot}, 'last_token_usage': {'input_tokens': 30, 'cached_input_tokens': 20, 'cache_write_input_tokens': 3, 'output_tokens': 4} if last else None}}}
        fixture('codex', 'codex.jsonl', [{'type': 'turn_context', 'payload': {'model': 'gpt-6.1-sol'}}, codex(34), codex(34), codex(68), {'type': 'event_msg', 'payload': []}])
        fixture('kimi-code', 'wire.jsonl', [{'type': 'usage.record', 'time': now * 1000, 'model': 'kimi-code/k3', 'usage': {'inputOther': 10, 'inputCacheRead': 20, 'inputCacheCreation': 3, 'output': 4}}])
        buckets = scan_history(budget, roots=roots, now=now)
        by_source = {b['source']: b for b in buckets}
        tests.append(('all five CLI formats parsed', set(by_source) == set(SOURCES)))
        tests.append(('Claude latest message.id snapshot wins', by_source['claude']['tokens'] == 37 and by_source['claude']['turns'] == 1))
        tests.append(('additive CLI input includes both cache categories', all(by_source[s]['in_total'] == 33 and by_source[s]['tokens'] == 37 for s in ('claude', 'pi', 'omp', 'kimi-code'))))
        tests.append(('Codex repeated totals deduplicated with subset cache accounting', by_source['codex']['turns'] == 2 and by_source['codex']['tokens'] == 68 and by_source['codex']['in_uncached'] == 20 and by_source['codex']['cache_write'] == 6))
        tests.append(('catalog price takes precedence over pi reported cost', abs(by_source['pi']['cost'] - 0.0000975) < 1e-12))
        tests.append(('unknown omp model falls back to reported cost', by_source['omp']['cost'] == 0.25))
        tests.append(('Kimi prefix cleaned and epoch milliseconds parsed locally', by_source['kimi-code']['model'] == 'k3' and by_source['kimi-code']['date'] == today))
        tests.append(('provider aliases and model inference normalized', all(normalize_provider(a, m) == p for a, m, p in [('anthropic', '', 'claude'), ('openai', '', 'gpt'), ('kimi-coding', '', 'kimi'), ('xai', '', 'grok'), ('gemini', '', 'google'), ('gpt-omp', '', 'gpt'), ('', 'claude-opus-4', 'claude'), ('', 'openai-codex/gpt-6.1-sol', 'gpt'), ('Custom', '', 'custom')])))
        cache_path = os.path.join(bdir, 'cli-history-cache.json')
        cache_stat = os.stat(cache_path)
        tests.append(('cache and parent are private 0600/0700', fleet_compat.IS_WINDOWS or (stat.S_IMODE(cache_stat.st_mode) == 0o600 and stat.S_IMODE(os.stat(bdir).st_mode) == 0o700)))
        tests.append(('cache keyed by realpath with version and compact session buckets', set(_read_cache(cache_path)[os.path.realpath(cpath)]) == {'mtime_ns', 'size', 'parser_ver', 'session_id', 'buckets', 'price_fp', 'tz_id'}))
        with patch.dict(globals(), _parse_file=Mock(wraps=_parse_file)):
            parser = _parse_file
            cached = scan_history(budget, roots=roots, now=now)
            tests.append(('unchanged files never reparse or rewrite cache', parser.call_count == 0 and cached == buckets and os.stat(cache_path).st_mtime_ns == cache_stat.st_mtime_ns))
            st = os.stat(ppath)
            os.utime(ppath, ns=(st.st_atime_ns, st.st_mtime_ns + 1000))
            scan_history(budget, roots=roots, now=now)
            tests.append(('mtime-only change reparses exactly one file', parser.call_count == 1))
            parser.reset_mock()
            st = os.stat(ppath)
            with open(ppath, 'a') as stream:
                stream.write('broken-tail\n')
            os.utime(ppath, ns=(st.st_atime_ns, st.st_mtime_ns))
            scan_history(budget, roots=roots, now=now)
            tests.append(('size-only change reparses exactly one file', parser.call_count == 1))
        cache = _read_cache(cache_path)
        cache[os.path.realpath(ppath)]['parser_ver'] = 0
        _write_cache(cache_path, cache)
        with patch.dict(globals(), _parse_file=Mock(wraps=_parse_file)):
            scan_history(budget, roots=roots, now=now)
            tests.append(('parser version invalidates cached file', _parse_file.call_count == 1))
        changed_prices = dict(prices, regression_price_version=1)
        with patch.object(budget, 'load_prices', return_value=changed_prices), \
                patch.object(budget, 'price_usage', return_value=(7.0, None)) as pricer, \
                patch.dict(globals(), _parse_file=Mock(wraps=_parse_file)):
            repriced = scan_history(budget, roots=roots, now=now)
            tests.append(('price fingerprint invalidates every CLI source and reprices unchanged files',
                          _parse_file.call_count == len(SOURCES) and pricer.called
                          and all(bucket['cost'] == 7.0 * bucket['turns'] for bucket in repriced)))
        scan_history(budget, roots=roots, now=now)
        with patch.dict(globals(), _timezone_id=lambda: 'regression-timezone',
                        _parse_file=Mock(wraps=_parse_file)):
            scan_history(budget, roots=roots, now=now)
            tests.append(('timezone identity invalidates cached buckets for every CLI source',
                          _parse_file.call_count == len(SOURCES)
                          and all(entry['tz_id'] == 'regression-timezone'
                                  for entry in _read_cache(cache_path).values())))
        with patch.object(budget, 'price_usage', wraps=budget.price_usage) as pricer:
            _parse_file(cpath, 'claude', now + 86400, budget, prices)
            tests.append(('CLI history pricing uses row epoch rather than file modification time',
                          pricer.called and all(call.kwargs['at_ts'] == now for call in pricer.call_args_list)))
        os.unlink(ppath)
        scan_history(budget, roots=roots, now=now)
        tests.append(('deleted files pruned from cache', os.path.realpath(ppath) not in _read_cache(cache_path)))
        # A scan with explicit roots never falls back to actual CLI directories.
        with patch.dict(globals(), default_roots=lambda: (_ for _ in ()).throw(AssertionError('real roots forbidden'))):
            tests.append(('empty injectable roots stay completely isolated', scan_history(budget, roots={}, now=now) == []))
        outside = os.path.join(td, 'outside')
        os.makedirs(outside)
        with open(os.path.join(outside, 'escape.jsonl'), 'w') as stream:
            stream.write(json.dumps(claude('escape', 999)))
        os.symlink(outside, os.path.join(roots['claude'], 'escape-dir'))
        os.symlink(os.path.join(outside, 'escape.jsonl'), os.path.join(roots['claude'], 'escape.jsonl'))
        fixture('claude', 'ignored.txt', [claude('ignored', 999)])
        fixture('kimi-code', 'ignored.jsonl', [{'type': 'usage.record', 'usage': {'output': 999}}])
        safe = scan_history(budget, roots=roots, now=now)
        tests.append(('outside symlinks and non-history files excluded', sum(b['tokens'] for b in safe if b['source'] == 'claude') == 37 and sum(b['tokens'] for b in safe if b['source'] == 'kimi-code') == 37))
        # The real load_runs merges start/end ledger events inside the temp budget dir.
        os.makedirs(bdir, exist_ok=True)
        fleet_usage = {'in_uncached': 10, 'cache_read': 20, 'cache_write': 3, 'in_total': 33, 'out': 4, 'coverage': 'full'}
        with open(os.path.join(bdir, 'ledger.jsonl'), 'w') as stream:
            rows = [dict(ev='start', run_id='r_match', ts=now - 2, pool='claude', adapter='claude', session_id='session-c', model='claude-sonnet', usage=fleet_usage),
                    dict(ev='end', run_id='r_match', ts=now - 1, duration_s=1),
                    dict(ev='end', run_id='r_fleet', ts=now - 1, pool='gpt-omp', adapter='omp', model='gpt-6.1-sol', usage=fleet_usage, turns=2),
                    dict(ev='end', run_id='r_duration', ts=now - 1, pool='muse', adapter='muse', duration_s=10),
                    dict(ev='end', run_id='r_agy_skip', ts=now - 1, pool='agy', adapter='agy', session_id='fleet-neon', model='gemini-4-argon', usage=fleet_usage),
                    dict(ev='end', run_id='r_agy3p_ok', ts=now - 1, pool='agy-3p', adapter='agy', model='claude-opus-5-5', usage=fleet_usage, turns=1),
                    dict(ev='start', run_id='r_agy3p_run', ts=now - 1, pid=os.getpid(), pool='agy-3p', adapter='agy', session_id='fleet-running', model='claude-opus-5-5')]
            for row in rows:
                stream.write(json.dumps(row) + '\n')
        # Zero-token failed auth stub (like github-copilot 400 error) and Antigravity external turns must be excluded.
        zero_stub = {'type': 'message', 'timestamp': stamp, 'message': {'role': 'assistant', 'model': 'gpt-5.4', 'provider': 'github-copilot', 'usage': {'input': 0, 'output': 0, 'cacheRead': 0, 'cacheWrite': 0}}}
        agy_ext = pi_message('gemini-4-argon', 'google-antigravity', 1.2)
        fixture('pi', 'skip-stub-and-agy.jsonl', [zero_stub, agy_ext])
        all_after = scan_history(budget, roots=roots, now=now)
        fleet = [b for b in all_after if b['source'] == 'fleet']
        tests.append(('fleet Claude session overlap skipped after start/end merge', len(fleet) == 2 and not any(b['provider'] == 'claude' for b in fleet)))
        tests.append(('fleet tokens, pool normalization and duration-only runs included', sum(b['tokens'] for b in fleet) == 37 and sum(b['turns'] for b in fleet) == 3 and {b['provider'] for b in fleet} == {'gpt', 'muse'}))
        tests.append(('Antigravity providers/models and zero-token auth stubs excluded', not any(b['provider'] in ('agy', 'agy-3p', 'github-copilot') for b in all_after)))
        all_with_agy = scan_history(budget, roots=roots, now=now, include_agy=True)
        hm_no_agy = build_heatmap(budget, weeks=1, buckets=all_with_agy, now=now, include_agy=False)
        hm_with_agy = build_heatmap(budget, weeks=1, buckets=all_with_agy, now=now, include_agy=True)
        agy_3p_buckets = [b for b in all_with_agy if b['provider'] == 'agy-3p']
        tests.append(('include_agy keeps agy/agy-3p distinct from claude/fleet and drops running runs',
                      'agy' not in hm_no_agy['providers']
                      and 'agy-3p' not in hm_no_agy['providers']
                      and 'agy' in hm_with_agy['providers']
                      and 'agy-3p' in hm_with_agy['providers']
                      and all(b['source'] == 'agy' for b in all_with_agy if b['provider'] in ('agy', 'agy-3p'))
                      and len(agy_3p_buckets) == 1
                      and agy_3p_buckets[0]['model'] == 'agy-3p/claude-opus-5-5'
                      and agy_3p_buckets[0]['turns'] == 1
                      and 'agy-3p/claude-opus-5-5' in hm_with_agy['models']))
        tests.append(('AGY scope aliases and legacy boolean defaults normalize',
                      AGY_SCOPES == ('none', 'delegated', 'all')
                      and all(normalize_agy_scope(value) == expected for expected, values in (
                          ('none', ('none', '0', 'false', False)),
                          ('delegated', ('delegated', '1', 'true', True)),
                          ('all', ('all', 'main', '2'))) for value in values)
                      and normalize_agy_scope(None, True) == 'delegated'
                      and normalize_agy_scope('', False) == 'none'
                      and normalize_agy_scope('none', True) == 'none'))
        for builder in (normalize_agy_scope, scan_history, build_heatmap, build_matrix):
            try:
                builder(agy_scope='bogus')
                tests.append((f'{builder.__name__} rejects invalid AGY scope', False))
            except ValueError as exc:
                tests.append((f'{builder.__name__} rejects invalid AGY scope', str(exc) == 'Invalid agy_scope'))
        tests.append(('main model effort suffixes, families and fallback normalize', all(
            _normalize_agy_main_model(raw) == expected for raw, expected in (
                ('Gemini 4 Neon (XHigh)', ('agy', 'agy/gemini-4-neon')),
                ('Gemini 4 Carbon (High)', ('agy', 'agy/gemini-4-carbon')),
                ('Gemini 4 Hydrogen (Low)', ('agy', 'agy/gemini-4-hydrogen')),
                ('Claude Opus 5.5 (High)', ('agy-3p', 'agy-3p/claude-opus-5-5')),
                ('Claude Sonnet 5.5 (Medium)', ('agy-3p', 'agy-3p/claude-sonnet-5-5')),
                ('Haiku (Low)', ('agy-3p', 'agy-3p/haiku')),
                ('Orchestrator (Neon)', ('agy', 'agy/gemini-4-neon')),
                ('Orchestrator (Carbon)', ('agy', 'agy/gemini-4-carbon')),
                ('Orchestrator (Hydrogen)', ('agy', 'agy/gemini-4-hydrogen')),
                ('Other Model!', ('agy', 'agy/other-model')),
                ('', ('agy', 'agy/main'))))))
        sessions_dir = os.path.join(td, 'agy-main', 'sessions')
        os.makedirs(sessions_dir)

        def transcript_fixture(session_root, cid, records, *, tail='\n'):
            path = os.path.join(os.path.dirname(session_root), 'brain', cid,
                                '.system_generated', 'logs', 'transcript.jsonl')
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, 'w', encoding='utf-8') as stream:
                stream.write('\n'.join(r if isinstance(r, str) else json.dumps(r) for r in records) + tail)
            return path

        def turn(inp=0, read=0, write=0, out=5, model='Gemini 4 Neon (XHigh)', ts=stamp, **extra):
            return dict(type='PLANNER_RESPONSE', input_tokens=inp, cache_read_tokens=read,
                        cache_creation_input_tokens=write, output_tokens=out, model=model,
                        created_at=ts, **extra)

        def main_fixture(name, **overrides):
            rec = dict(conversationId=name, modelId='Gemini 4 Neon (XHigh)', updatedAt=now * 1000,
                       sessionCache=dict(cacheRead=60, cacheWrite=10, uncachedInput=30, totalPrompt=100, turns=3),
                       costUsd=1.25)
            rec.update(overrides)
            path = os.path.join(sessions_dir, name + '.json')
            with open(path, 'w') as stream:
                json.dump(rec, stream)
            os.utime(path, (now, now))
            return path

        main_fixture('fleet-neon', costUsd=9999)
        main_fixture('fleet-running', costUsd=9999)
        main_fixture('neon-main', firstSeenAt=(now - 86400) * 1000)
        main_fixture('neon-old', conversationId='neon-main', updatedAt=(now - 86400) * 1000, costUsd=9999)
        main_fixture('opus-main', modelId='Claude Opus 5.5 (High)', costUsd=float('nan'),
                     sessionCache=dict(cacheRead=60, cacheWrite=10, uncachedInput=30, totalPrompt=100, turns=0))
        main_fixture('orchestrator', modelId='Orchestrator (Neon)', costUsd=0,
                     sessionCache=dict(cacheRead=20, uncachedInput=30, totalPrompt=50))
        main_fixture('cost-only', modelId='', modelDisplayName='Gemini 4 Carbon (High)', costUsd=0.5,
                     sessionCache=dict(cacheRead=3, uncachedInput=7))
        main_fixture('first-seen', modelId='Other Model', updatedAt='bad', firstSeenAt=(now - 86400) * 1000,
                     costUsd=0.1, sessionCache=dict(totalPrompt=10))
        main_fixture('mtime', conversationId='', modelId='', updatedAt=None, costUsd=0.2,
                     sessionCache=dict(totalPrompt=10))
        main_fixture('zero', costUsd=0, sessionCache=dict(totalPrompt=0, uncachedInput=999))
        main_fixture('bad-cache', sessionCache=[])
        main_fixture('poison-zero', costUsd=float('inf'), sessionCache=dict(totalPrompt=-10))
        for name, raw in (('malformed', '{broken'), ('not-object', '[]'), ('unicode', '\udcff')):
            with open(os.path.join(sessions_dir, name + '.json'), 'w', errors='surrogateescape') as stream:
                stream.write(raw)
        external_main = os.path.join(outside, 'main.json')
        with open(external_main, 'w') as stream:
            json.dump(dict(conversationId='escape', costUsd=9999, sessionCache={}), stream)
        os.symlink(external_main, os.path.join(sessions_dir, 'escape.json'))
        os.symlink(outside, os.path.join(sessions_dir, 'escape-dir'))

        def snapshot_fingerprint():
            return {entry.name: (entry.stat(follow_symlinks=False).st_size,
                                 entry.stat(follow_symlinks=False).st_mtime_ns)
                    for entry in os.scandir(sessions_dir)}

        for cid, records in {
                'fleet-neon': [turn(9999)], 'fleet-running': [turn(9999)],
                'neon-main': [turn(30, 60, 10), turn(out=5), turn(out=5)],
                'orchestrator': [turn(30, 20, model='Orchestrator (Neon)')],
                'opus-main': [turn(30, 60, 10, model='Claude Opus 5.5 (High)')],
                'cost-only': [turn(7, 3, model='Gemini 4 Carbon (High)')],
                'first-seen': [turn(10, model='Other Model', ts=datetime.datetime.fromtimestamp(
                    now - 86400, datetime.timezone.utc).isoformat())],
                'mtime': [turn(10, model='unknown')],
        }.items():
            transcript_fixture(sessions_dir, cid, records)
        before_main = snapshot_fingerprint()
        all_scopes = scan_history(budget, roots=roots, now=now, agy_scope='all', agy_sessions_dir=sessions_dir)
        main_buckets = [b for b in all_scopes if b['source'] == 'agy-main']
        main_neon = next(b for b in main_buckets if b['model'] == 'agy/gemini-4-neon')
        tests.append(('main transcripts exclude completed/running fleet IDs independent of snapshots',
                      sum(b['tokens'] for b in main_buckets) == 320
                      and sum(b['turns'] for b in main_buckets) == 8
                      and len(main_buckets) == 5 and main_neon['tokens'] == 170))
        tests.append(('main transcript usage includes output and both cached input parts',
                      main_neon['in_total'] == 150 and main_neon['out'] == 20
                      and main_neon['cache_read'] == 80 and main_neon['cache_write'] == 10
                      and all(b['tokens'] == b['in_total'] + b['out'] for b in main_buckets)
                      and any(b['provider'] == 'agy-3p' and b['model'] == 'agy-3p/claude-opus-5-5'
                              for b in main_buckets)))
        tests.append(('transcript costs ignore snapshot totals and use scoped execution-time rates',
                      math.isclose(sum(b['cost'] for b in main_buckets), 0.0009326)))
        tests.append(('main dates use only turn timestamps and leave snapshots untouched',
                      main_neon['date'] == today
                      and next(b for b in main_buckets if b['model'] == 'agy/other-model')['date']
                          == datetime.date.fromtimestamp(now - 86400).isoformat()
                      and next(b for b in main_buckets if b['model'] == 'agy/unknown')['date'] == today
                      and snapshot_fingerprint() == before_main))
        for scope, sources in (('none', set()), ('delegated', {'agy'}), ('all', {'agy', 'agy-main'})):
            for builder in (build_heatmap, build_matrix):
                result = builder(buckets=all_scopes, now=now, agy_scope=scope)
                tests.append((f'{builder.__name__} filters {scope} and returns scope',
                              result['agy_scope'] == scope
                              and set(result['sources']) & {'agy', 'agy-main'} == sources
                              and result['totals']['tokens'] == sum(b['tokens'] for b in all_scopes
                                                                   if _in_agy_scope(b, scope))))
        matrix_main = build_matrix(buckets=all_scopes, now=now, agy_scope='all')
        tests.append(('main AGY is a distinct matrix column/cell, never direct Claude/Google',
                      matrix_main['totals']['by_source']['agy-main']['tokens'] == 320
                      and any(r['provider'] == 'agy-3p' and r['cells'].get('agy-main', {}).get('tokens') == 105
                              for r in matrix_main['rows'])))
        for scope in ('none', 'delegated'):
            with patch.dict(globals(), _scan_agy_main_sessions=Mock(side_effect=AssertionError('main scan forbidden'))):
                result = scan_history(budget, roots=roots, now=now, agy_scope=scope, agy_sessions_dir=sessions_dir)
                tests.append((f'{scope} scan never reads main snapshots', not any(b['source'] == 'agy-main' for b in result)))
        with patch.dict(globals(), default_agy_sessions_dir=Mock(side_effect=AssertionError('host sessions forbidden'))):
            isolated = scan_history(budget, roots=roots, now=now, agy_scope='all')
            tests.append(('explicit roots with all scope never discover host AGY sessions', isolated == all_with_agy))
        with patch.dict(os.environ, AGY_MAIN_SESSIONS_DIR=sessions_dir), patch.dict(globals(), default_roots=lambda: roots):
            tests.append(('default main sessions path honors env only when roots omitted',
                          default_agy_sessions_dir() == sessions_dir
                          and scan_history(budget, now=now, agy_scope='all') == all_scopes))
        linked_sessions = os.path.join(td, 'linked-main')
        os.symlink(sessions_dir, linked_sessions)
        tests.append(('missing main transcript roots are ignored read-only', all(
            _scan_agy_main_sessions(None, agy_brain_dir=path, skip_session_ids=set(),
                                    cur=now, budget=budget, prices=prices) == []
            for path in (None, os.path.join(td, 'absent')))))
        with patch('os.open', side_effect=PermissionError('unreadable')):
            tests.append(('unreadable main snapshot directory is ignored gracefully',
                          _scan_agy_main_sessions(sessions_dir, skip_session_ids=set(), cur=now,
                                                  budget=budget, prices=prices) == []))
        tests.append(('legacy include_agy still means delegated even with all-scope buckets',
                      build_heatmap(buckets=all_scopes, now=now, include_agy=True)['agy_scope'] == 'delegated'
                      and 'agy-main' not in build_matrix(buckets=all_scopes, now=now, include_agy=True)['sources']))

        # Conversation-level AGY scanner: thinking, identity, dedupe, usage/cost provenance.
        conv_dir = os.path.join(td, 'agy-conversations', 'sessions')
        os.makedirs(conv_dir)

        def conv_fixture(name, rec, *, mtime_ns=None):
            path = os.path.join(conv_dir, name + '.json')
            with open(path, 'w', encoding='utf-8') as stream:
                json.dump(rec, stream)
            ns = int(now * 1_000_000_000) if mtime_ns is None else mtime_ns
            os.utime(path, ns=(ns, ns))
            return path

        def conv_rec(**overrides):
            rec = dict(modelId='Gemini 4 Neon (Low)', updatedAt=now * 1000, costUsd=0.01,
                       sessionCache=dict(totalPrompt=10, cacheRead=0, cacheWrite=0, uncachedInput=10, turns=1))
            rec.update(overrides)
            return rec

        conv_fixture('hydrogen', dict(
            conversationId='conv-hydrogen', modelId='Gemini 4 Hydrogen (XHigh)',
            modelDisplayName='Gemini 4 Hydrogen (XHigh)',
            firstSeenAt=(now - 7200) * 1000, updatedAt=(now - 3600) * 1000, costUsd=0.75,
            sessionCache=dict(totalPrompt=200, cacheRead=150, cacheWrite=20, uncachedInput=30, turns=4)))
        conv_fixture('sonnet', dict(
            conversationId='conv-sonnet', modelId='Claude Sonnet 5.5 (High)',
            sessionCache=dict(totalPrompt=100, cacheRead=50, cacheWrite=10, turns=0)))
        for name, raw_model in (
                ('neon-minimal', 'Gemini 4 Neon (Minimal)'),
                ('neon-max', 'Gemini 4 Neon (MAX)'),
                ('carbon-medium', 'Gemini 4 Carbon ( medium )'),
                ('carbon-low', 'Gemini 4 Carbon (LOW)'),
                ('orchestrator-neon', 'Orchestrator (Neon)'),
                ('bare-carbon', 'Gemini 4 Carbon'),
                ('missing-model', None)):
            conv_fixture(name, conv_rec(conversationId=name, modelId=raw_model,
                                        costUsd=None if name == 'neon-max' else 0.01))
        conv_fixture('display-fallback', conv_rec(
            conversationId='display-fallback', modelId='', modelDisplayName='Claude Sonnet 5.5 (High)'))
        for name, raw_id in (
                ('fallback-empty', ''), ('fallback-blank', '   '), ('fallback-int', 12345),
                ('fallback-bool', True), ('fallback-list', ['conv']),
                ('fallback-traversal', '../escape'), ('fallback-dot', '..'),
                ('fallback-slash', 'a/b'), ('fallback-backslash', 'a\\b'),
                ('fallback-control', 'bad\x01id'), ('fallback-surrogate', 'bad\ud800id')):
            conv_fixture(name, conv_rec(conversationId=raw_id))
        conv_fixture('custom-id', conv_rec(conversationId='  conv-custom  '))
        for empty_stem in ('', '.', '..'):
            conv_fixture(empty_stem, conv_rec(conversationId=''))

        conv_fixture('dedup-old', conv_rec(
            conversationId='conv-dedup', updatedAt=(now - 86400) * 1000, costUsd=99.0,
            sessionCache=dict(totalPrompt=900, cacheRead=800, turns=12)))
        conv_fixture('dedup-new', conv_rec(
            conversationId='conv-dedup', costUsd=1.5,
            sessionCache=dict(totalPrompt=120, cacheRead=60, cacheWrite=10, uncachedInput=50, turns=3)))
        conv_fixture('dedup-tie-a', conv_rec(conversationId='conv-tie', costUsd=0.1))
        conv_fixture('dedup-tie-b', conv_rec(
            conversationId='conv-tie', costUsd=0.25, sessionCache=dict(totalPrompt=25, turns=2)))
        conv_fixture('dedup-mtime-a', conv_rec(
            conversationId='conv-mtime-tie', costUsd=0.3, sessionCache=dict(totalPrompt=30, turns=2)),
            mtime_ns=int(now * 1_000_000_000) + 5_000_000_000)
        conv_fixture('dedup-mtime-b', conv_rec(
            conversationId='conv-mtime-tie', costUsd=0.4, sessionCache=dict(totalPrompt=40, turns=4)))

        conv_fixture('missing-turns', conv_rec(
            conversationId='missing-turns', modelId='Mystery Model', costUsd=None,
            sessionCache=dict(totalPrompt=100, cacheRead=25, cacheWrite=5)))
        for idx, bad_turns in enumerate((None, -2, True, '5', float('nan'))):
            conv_fixture(f'bad-turns-{idx}', conv_rec(
                conversationId=f'bad-turns-{idx}', sessionCache=dict(totalPrompt=10, turns=bad_turns)))
        conv_fixture('unpaired-cache', conv_rec(
            conversationId='unpaired-cache', costUsd=0.25, sessionCache=dict(totalPrompt=100)))
        conv_fixture('partial-cache', conv_rec(
            conversationId='partial-cache', costUsd=0.1, sessionCache=dict(cacheRead=40)))
        conv_fixture('write-only-cache', conv_rec(
            conversationId='write-only-cache', costUsd=0.1, sessionCache=dict(cacheWrite=10)))
        conv_fixture('zero-total', conv_rec(
            conversationId='zero-total', modelId='Solo ZeroTotal', costUsd=0.5,
            sessionCache=dict(totalPrompt=0, cacheRead=0, turns=0)))
        conv_fixture('zero-cache', conv_rec(
            conversationId='zero-cache', costUsd=0.05,
            sessionCache=dict(totalPrompt=80, cacheRead=0, cacheWrite=0, turns=1)))
        conv_fixture('rounding', conv_rec(
            conversationId='rounding', costUsd=0.05,
            sessionCache=dict(totalPrompt=3, cacheRead=1, cacheWrite=0, uncachedInput=2, turns=1)))
        conv_fixture('cost-only-no-usage', conv_rec(
            conversationId='cost-only-no-usage', modelId='Mystery Model', costUsd=0.3,
            sessionCache=dict(turns=2)))
        conv_fixture('unknown-cost', conv_rec(
            conversationId='unknown-cost', modelId='Mystery Model', costUsd=None,
            sessionCache=dict(totalPrompt=10, turns=1)))
        conv_fixture('solo-zero-turn', conv_rec(
            conversationId='solo-zero-turn', modelId='Solo ZeroTurn', costUsd=0.02,
            sessionCache=dict(totalPrompt=5, turns=0)))
        conv_fixture('solo-missing-turn', conv_rec(
            conversationId='solo-missing-turn', modelId='Solo MissingTurn', costUsd=0.02,
            sessionCache=dict(totalPrompt=5)))
        conv_fixture('explicit-zero-cost', conv_rec(
            conversationId='explicit-zero-cost', modelId='Mystery Model', costUsd=0,
            sessionCache=dict(totalPrompt=10, turns=1)))
        no_cache_rec = conv_rec(conversationId='no-cache', modelId='Claude Opus 5.5 (High)')
        del no_cache_rec['sessionCache']
        del no_cache_rec['costUsd']
        conv_fixture('no-cache', no_cache_rec)
        conv_fixture('no-cache-with-cost', conv_rec(
            conversationId='no-cache-with-cost', modelId='Solo CostOnly', costUsd=0.4, sessionCache=None))
        conv_fixture('non-dict-cache', conv_rec(
            conversationId='non-dict-cache', modelId='Solo NonDict', sessionCache=[], costUsd=None))
        conv_fixture('empty-cache-dict', conv_rec(
            conversationId='empty-cache-dict', modelId='Solo EmptyDict', sessionCache={}, costUsd=None))
        conv_fixture('zero-cache-all', conv_rec(
            conversationId='zero-cache-all', modelId='Solo ZeroCache', costUsd=0,
            sessionCache=dict(totalPrompt=0, cacheRead=0, cacheWrite=0, uncachedInput=0, turns=0)))
        conv_fixture('dedup-clear-old', conv_rec(
            conversationId='conv-cleared', modelId='Solo Cleared', updatedAt=(now - 3600) * 1000,
            costUsd=5.0, sessionCache=dict(totalPrompt=500, cacheRead=200, turns=8)))
        conv_fixture('dedup-clear-new', conv_rec(
            conversationId='conv-cleared', modelId='Solo Cleared', updatedAt=now * 1000,
            costUsd=None, sessionCache=None))
        conv_fixture('all-parts-explicit', conv_rec(
            conversationId='all-parts-explicit', modelId='Solo AllParts', costUsd=None,
            sessionCache=dict(uncachedInput=0, cacheRead=40, cacheWrite=0)))
        conv_fixture('two-parts-only', conv_rec(
            conversationId='two-parts-only', modelId='Solo TwoParts', costUsd=0.1,
            sessionCache=dict(uncachedInput=20, cacheRead=40)))
        for bad_name, bad_raw in (('conv-malformed', '{broken'), ('conv-array', '[]'), ('conv-unicode', '\udcff')):
            with open(os.path.join(conv_dir, bad_name + '.json'), 'w', errors='surrogateescape') as stream:
                stream.write(bad_raw)
        os.symlink(os.path.join(sessions_dir, 'neon-main.json'), os.path.join(conv_dir, 'linked.json'))
        os.symlink(outside, os.path.join(conv_dir, 'linked-dir'))
        with open(os.path.join(conv_dir, 'ignored.txt'), 'w') as stream:
            stream.write('{}')

        def conv_fingerprint():
            return {entry.name: (entry.stat(follow_symlinks=False).st_size,
                                 entry.stat(follow_symlinks=False).st_mtime_ns)
                    for entry in os.scandir(conv_dir)}

        before_convs = conv_fingerprint()
        conversations = scan_agy_main_conversations(conv_dir, budget_mod=budget, now=now)
        tests.append(('conversation scan leaves snapshots untouched and skips links/non-JSON/malformed/empty stems',
                      conv_fingerprint() == before_convs
                      and not {'linked', 'linked-dir', 'ignored', 'conv-malformed', 'conv-array', 'conv-unicode',
                               '', '.', '..'} & set(conversations)))
        hyd = conversations['conv-hydrogen']
        tests.append(('conversation thinking suffix extracted before stripping with raw model preserved',
                      hyd['provider'] == 'agy' and hyd['model'] == 'agy/gemini-4-hydrogen'
                      and hyd['thinking'] == 'xhigh' and hyd['model_raw'] == 'Gemini 4 Hydrogen (XHigh)'
                      and hyd['turns'] == 4
                      and hyd['usage'] == dict(in_total=200, cache_read=150, cache_write=20, in_uncached=30)
                      and hyd['warm_cache_hit_pct'] == 75.0
                      and hyd['cost_usd'] == 0.75 and hyd['cost_source'] == 'reported'
                      and hyd['first_seen_at'] == now - 7200 and hyd['updated_at'] == now - 3600
                      and hyd['timestamp_source'] == 'updatedAt' and hyd['date'] == today
                      and hyd['schema_version'] == 1 and hyd['model_history'] == 'snapshot_only'))
        son = conversations['conv-sonnet']
        tests.append(('conversation third-party model, derived uncached input, zero turns and mtime fallback',
                      son['provider'] == 'agy-3p' and son['model'] == 'agy-3p/claude-sonnet-5-5'
                      and son['thinking'] == 'high' and son['turns'] == 0
                      and son['usage'] == dict(in_total=100, cache_read=50, cache_write=10, in_uncached=40)
                      and son['warm_cache_hit_pct'] == 50.0
                      and son['cost_source'] == 'estimated_prompt_only'
                      and math.isclose(son['cost_usd'], 0.00011)
                      and son['first_seen_at'] is None and son['updated_at'] == now
                      and son['timestamp_source'] == 'mtime'))
        expected_thinking = {
            'neon-minimal': ('agy/gemini-4-neon', 'minimal'),
            'neon-max': ('agy/gemini-4-neon', 'max'),
            'carbon-medium': ('agy/gemini-4-carbon', 'medium'),
            'carbon-low': ('agy/gemini-4-carbon', 'low'),
            'orchestrator-neon': ('agy/gemini-4-neon', 'unknown'),
            'bare-carbon': ('agy/gemini-4-carbon', 'unknown'),
            'missing-model': ('agy/main', 'unknown'),
            'display-fallback': ('agy-3p/claude-sonnet-5-5', 'high'),
        }
        tests.append(('conversation known thinking levels normalize and absent/non-level suffixes stay unknown',
                      all(conversations[cid]['model'] == model and conversations[cid]['thinking'] == level
                          and conversations[cid]['thinking'] != 'none'
                          for cid, (model, level) in expected_thinking.items())
                      and conversations['missing-model']['model_raw'] == ''
                      and conversations['display-fallback']['model_raw'] == 'Claude Sonnet 5.5 (High)'))
        fallback_ids = [cid for cid in conversations if cid.startswith('fallback-')]
        tests.append(('conversation id_source prefers validated string conversationId else safe filename stem',
                      len(fallback_ids) == 11
                      and all(conversations[cid]['id_source'] == 'filename_fallback' for cid in fallback_ids)
                      and conversations['conv-custom']['id_source'] == 'conversationId'
                      and conversations['conv-hydrogen']['id_source'] == 'conversationId'))
        dedup = conversations['conv-dedup']
        tests.append(('conversation duplicate snapshots pick latest cumulative total without summing',
                      dedup['usage']['in_total'] == 120 and dedup['usage']['cache_read'] == 60
                      and dedup['turns'] == 3 and dedup['cost_usd'] == 1.5
                      and conversations['conv-tie']['usage']['in_total'] == 25
                      and conversations['conv-tie']['cost_usd'] == 0.25
                      and conversations['conv-mtime-tie']['usage']['in_total'] == 30
                      and conversations['conv-mtime-tie']['cost_usd'] == 0.3))
        mt = conversations['missing-turns']
        tests.append(('conversation missing/invalid turns stay None while valid zero is preserved',
                      mt['turns'] is None
                      and mt['usage'] == dict(in_total=100, cache_read=25, cache_write=5, in_uncached=70)
                      and mt['warm_cache_hit_pct'] == 25.0
                      and mt['cost_usd'] is None and mt['cost_source'] == 'unknown'
                      and all(conversations[f'bad-turns-{i}']['turns'] is None for i in range(5))
                      and conversations['conv-sonnet']['turns'] == 0
                      and conversations['zero-total']['turns'] == 0))
        tests.append(('conversation warm_cache_hit_pct handles unpaired fields, zero total, zero read and rounding',
                      conversations['unpaired-cache']['usage'] == dict(
                          in_total=100, cache_read=None, cache_write=None, in_uncached=100)
                      and conversations['unpaired-cache']['warm_cache_hit_pct'] is None
                      and conversations['unpaired-cache']['turns'] is None
                      and conversations['partial-cache']['usage'] == dict(
                          in_total=40, cache_read=40, cache_write=None, in_uncached=None)
                      and conversations['partial-cache']['warm_cache_hit_pct'] is None
                      and conversations['write-only-cache']['usage'] == dict(
                          in_total=10, cache_read=None, cache_write=10, in_uncached=None)
                      and conversations['write-only-cache']['warm_cache_hit_pct'] is None
                      and conversations['zero-total']['usage']['in_total'] == 0
                      and conversations['zero-total']['warm_cache_hit_pct'] is None
                      and conversations['zero-cache']['warm_cache_hit_pct'] == 0.0
                      and conversations['rounding']['warm_cache_hit_pct'] == 33.3
                      and conversations['cost-only-no-usage']['usage']['in_total'] is None
                      and conversations['cost-only-no-usage']['warm_cache_hit_pct'] is None))
        tests.append(('conversation cost_source distinguishes reported, catalog estimate and unknown',
                      conversations['unknown-cost']['cost_usd'] is None
                      and conversations['unknown-cost']['cost_source'] == 'unknown'
                      and conversations['explicit-zero-cost']['cost_usd'] == 0.0
                      and conversations['explicit-zero-cost']['cost_source'] == 'reported'
                      and conversations['cost-only-no-usage']['cost_usd'] == 0.3
                      and conversations['cost-only-no-usage']['cost_source'] == 'reported'
                      and conversations['neon-max']['cost_source'] == 'estimated_prompt_only'))
        null_usage = dict(in_total=None, cache_read=None, cache_write=None, in_uncached=None)
        no_cache = conversations['no-cache']
        tests.append(('P1-1 missing sessionCache keeps valid conversationId with null usage/turns/cost for attribution',
                      no_cache['conversation_id'] == 'no-cache' and no_cache['id_source'] == 'conversationId'
                      and no_cache['model'] == 'agy-3p/claude-opus-5-5' and no_cache['thinking'] == 'high'
                      and no_cache['usage'] == null_usage and no_cache['turns'] is None
                      and no_cache['warm_cache_hit_pct'] is None
                      and no_cache['cost_usd'] is None and no_cache['cost_source'] == 'unknown'
                      and conversations['non-dict-cache']['usage'] == null_usage
                      and conversations['empty-cache-dict']['usage'] == null_usage
                      and conversations['no-cache-with-cost']['usage'] == null_usage
                      and conversations['no-cache-with-cost']['cost_usd'] == 0.4
                      and conversations['no-cache-with-cost']['cost_source'] == 'reported'))
        zero_all = conversations['zero-cache-all']
        tests.append(('P1-1 zero-valued sessionCache is preserved for attribution without fabricating cost or hit pct',
                      zero_all['model'] == 'agy/solo-zerocache'
                      and zero_all['usage'] == null_usage
                      and zero_all['turns'] == 0 and zero_all['warm_cache_hit_pct'] is None
                      and zero_all['cost_usd'] is None and zero_all['cost_source'] == 'unknown'))
        cleared = conversations['conv-cleared']
        tests.append(('P1-1 newer usage-free snapshot wins dedup rank over older usage-positive snapshot',
                      cleared['updated_at'] == now and cleared['timestamp_source'] == 'updatedAt'
                      and cleared['usage'] == null_usage and cleared['turns'] is None
                      and cleared['cost_usd'] is None and cleared['cost_source'] == 'unknown'))
        tests.append(('P2 partial cache counters never fabricate a 100% hit ratio without explicit total or all parts',
                      conversations['partial-cache']['warm_cache_hit_pct'] is None
                      and conversations['two-parts-only']['warm_cache_hit_pct'] is None
                      and conversations['all-parts-explicit']['usage'] == dict(
                          in_total=40, cache_read=40, cache_write=0, in_uncached=0)
                      and conversations['all-parts-explicit']['warm_cache_hit_pct'] == 100.0
                      and conversations['conv-hydrogen']['warm_cache_hit_pct'] == 75.0))

        first_seen_convs = scan_agy_main_conversations(sessions_dir, budget_mod=budget, now=now)
        fs_rec = next(r for r in first_seen_convs.values() if r['model'] == 'agy/other-model')
        mtime_rec = next(r for r in first_seen_convs.values() if r['model'] == 'agy/main')
        tests.append(('conversation firstSeenAt/mtime timestamp sources, local dates and default dir/budget resolution',
                      'fleet-neon' not in first_seen_convs and 'fleet-running' not in first_seen_convs
                      and first_seen_convs['bad-cache']['has_session_cache'] is False
                      and first_seen_convs['bad-cache']['usage'] == dict(
                          in_total=None, cache_read=None, cache_write=None, in_uncached=None)
                      and first_seen_convs['bad-cache']['cost_usd'] == 1.25
                      and first_seen_convs['bad-cache']['cost_source'] == 'reported'
                      and first_seen_convs['zero']['usage'] == dict(
                          in_total=None, cache_read=None, cache_write=None, in_uncached=None)
                      and first_seen_convs['zero']['cost_source'] == 'unknown'
                      and fs_rec['timestamp_source'] == 'firstSeenAt'
                      and fs_rec['updated_at'] == now - 86400 and fs_rec['first_seen_at'] == now - 86400
                      and fs_rec['date'] == datetime.date.fromtimestamp(now - 86400).isoformat()
                      and fs_rec['turns'] is None and fs_rec['warm_cache_hit_pct'] is None
                      and mtime_rec['timestamp_source'] == 'mtime' and mtime_rec['id_source'] == 'filename_fallback'
                      and mtime_rec['model_raw'] == '' and mtime_rec['thinking'] == 'unknown'))
        with patch.dict(globals(), default_agy_sessions_dir=Mock(return_value=conv_dir)):
            tests.append(('conversation scanner resolves _DEFAULT_AGY_SESSIONS via default_agy_sessions_dir',
                          scan_agy_main_conversations(budget_mod=budget, now=now) == conversations))
        load_budget_mock = Mock(return_value=budget)
        with patch.dict(globals(), _load_budget=load_budget_mock):
            tests.append(('conversation scanner loads budget lazily when budget_mod omitted',
                          scan_agy_main_conversations(conv_dir, now=now) == conversations
                          and load_budget_mock.call_count == 1))
        minimal_budget = SimpleNamespace(load_prices=lambda: prices, price_usage=budget.price_usage)
        tests.append(('conversation scanner works with minimal budget module lacking load_runs',
                      scan_agy_main_conversations(conv_dir, budget_mod=minimal_budget, now=now) == conversations))
        real_fstat = os.fstat

        def zero_mtime_fstat(fd):
            st = real_fstat(fd)
            return os.stat_result((st.st_mode, st.st_ino, st.st_dev, st.st_nlink, st.st_uid, st.st_gid,
                                   st.st_size, st.st_atime, 0, st.st_ctime,
                                   st.st_atime_ns, 0, st.st_ctime_ns))

        with patch('os.fstat', side_effect=zero_mtime_fstat):
            zero_mtime_convs = scan_agy_main_conversations(conv_dir, budget_mod=budget, now=now)
            tests.append(('conversation timestamp_source is unknown when record and mtime clocks are absent',
                          zero_mtime_convs['conv-sonnet']['timestamp_source'] == 'unknown'
                          and zero_mtime_convs['conv-sonnet']['updated_at'] is None
                          and zero_mtime_convs['conv-sonnet']['date'] == today
                          and zero_mtime_convs['conv-hydrogen']['timestamp_source'] == 'updatedAt'
                          and bool(json.dumps(zero_mtime_convs, allow_nan=False))))
        tests.append(('conversation scanner ignores missing/linked roots and unreadable directories',
                      scan_agy_main_conversations(None, budget_mod=budget, now=now) == {}
                      and scan_agy_main_conversations(linked_sessions, budget_mod=budget, now=now) == {}))
        with patch('os.open', side_effect=PermissionError('unreadable')):
            tests.append(('conversation scanner handles unreadable directory gracefully',
                          scan_agy_main_conversations(conv_dir, budget_mod=budget, now=now) == {}))

        fleet_conv_dir = os.path.join(td, 'agy-conv-fleet')
        os.makedirs(fleet_conv_dir)
        for cid in ('live-worker', 'done-worker', 'claude-worker'):
            with open(os.path.join(fleet_conv_dir, cid + '.json'), 'w') as stream:
                json.dump(conv_rec(conversationId=cid, costUsd=50.0), stream)
        with patch.object(budget, 'load_runs', return_value=[
                dict(adapter='agy', session_id='live-worker', exit_class='running'),
                dict(adapter='agy', session_id='done-worker', exit_class='ok'),
                dict(adapter='claude', session_id='claude-worker', exit_class='running')]):
            fleet_convs = scan_agy_main_conversations(fleet_conv_dir, budget_mod=budget, now=now)
            tests.append(('conversation scanner excludes running/completed AGY fleet workers only',
                          set(fleet_convs) == {'claude-worker'}))
        preloaded = [dict(adapter='agy', session_id='live-worker'),
                     dict(adapter='agy-native', child_conv_id='done-worker', parent_conv_id='claude-worker')]
        with patch.object(budget, 'load_runs', side_effect=AssertionError('preloaded scan reread the ledger')) as run_load:
            preloaded_convs = scan_agy_main_conversations(fleet_conv_dir, budget_mod=budget, now=now,
                                                         preloaded_runs=preloaded)
            empty_preloaded = scan_agy_main_conversations(fleet_conv_dir, budget_mod=budget, now=now,
                                                          preloaded_runs=[])
            tests.append(('preloaded conversation scans reuse ledger rows including native child IDs without reads',
                          set(preloaded_convs) == {'claude-worker'}
                          and _fleet_agy_session_ids(budget, now, preloaded_runs=preloaded)
                              == {'live-worker', 'done-worker'} and not run_load.called))
            tests.append(('explicit empty preloaded ledger never falls back to load_runs',
                          set(empty_preloaded) == {'live-worker', 'done-worker', 'claude-worker'}
                          and not run_load.called))
        with patch.object(budget, 'load_runs', return_value=preloaded) as run_load:
            fallback_convs = scan_agy_main_conversations(fleet_conv_dir, budget_mod=budget, now=now)
            tests.append(('omitted preloaded ledger preserves scanner load_runs call contract',
                          fallback_convs == preloaded_convs and run_load.call_count == 1
                          and run_load.call_args.kwargs == {'limit': None, 'now': now}))
        extra_skip = _scan_agy_main_sessions(conv_dir, skip_session_ids={'conv-hydrogen'},
                                             cur=now, budget=budget, prices=prices)
        tests.append(('snapshot-only conversations stay in scorecards, never fabricate daily usage',
                      extra_skip == [] and len(conversations) > 30
                      and conversations['solo-zero-turn']['turns'] == 0
                      and conversations['solo-missing-turn']['turns'] is None))

        # Exact projection parity: locked bucket schema, merged totals, dates and heatmap/matrix cells.
        projected = _scan_agy_main_sessions(sessions_dir, skip_session_ids={'fleet-neon', 'fleet-running'},
                                            cur=now, budget=budget, prices=prices)
        yesterday = datetime.date.fromtimestamp(now - 86400).isoformat()
        expected_projected = {
            (today, 'agy', 'agy-main', 'agy/gemini-4-neon'): dict(
                in_total=150, in_uncached=60, cache_read=80, cache_write=10, out=20, turns=4, cost=0.000522),
            (today, 'agy-3p', 'agy-main', 'agy-3p/claude-opus-5-5'): dict(
                in_total=100, in_uncached=30, cache_read=60, cache_write=10, out=5, turns=1, cost=0.000282),
            (today, 'agy', 'agy-main', 'agy/gemini-4-carbon'): dict(
                in_total=10, in_uncached=7, cache_read=3, cache_write=0, out=5, turns=1, cost=0.0001286),
            (today, 'agy', 'agy-main', 'agy/unknown'): dict(
                in_total=10, in_uncached=10, cache_read=0, cache_write=0, out=5, turns=1, cost=0),
            (yesterday, 'agy', 'agy-main', 'agy/other-model'): dict(
                in_total=10, in_uncached=10, cache_read=0, cache_write=0, out=5, turns=1, cost=0),
        }
        projected_by_key = {(b['date'], b['provider'], b['source'], b['model']): b for b in projected}
        tests.append(('heatmap projection preserves exact merged bucket schema, counts, costs and date buckets',
                      len(projected) == 5 and set(projected_by_key) == set(expected_projected)
                      and all(set(b) == {'date', 'provider', 'source', 'model', 'turns', 'in_total',
                                         'in_uncached', 'cache_read', 'cache_write', 'out', 'tokens', 'cost'}
                              and b['tokens'] == b['in_total'] + b['out']
                              and all(b[k] == v for k, v in expected_projected[key].items() if k != 'cost')
                              and math.isclose(b['cost'], expected_projected[key]['cost'], rel_tol=1e-12, abs_tol=1e-15)
                              for key, b in projected_by_key.items())))
        proj_heat = build_heatmap(buckets=projected, now=now, agy_scope='all')
        proj_days = {d['date']: d for d in proj_heat['days']}
        proj_matrix = build_matrix(buckets=projected, now=now, agy_scope='all')
        tests.append(('heatmap and matrix share output-inclusive per-turn daily totals',
                      proj_heat['totals']['tokens'] == 320 and proj_heat['totals']['turns'] == 8
                      and proj_heat['totals']['active_days'] == 2
                      and proj_days[today]['tokens'] == 305 and proj_days[today]['turns'] == 7
                      and proj_days[today]['cache_hit_pct'] == 143 / 270 * 100
                      and math.isclose(proj_days[today]['cost'], 0.0009326)
                      and proj_days[yesterday]['tokens'] == 15 and proj_days[yesterday]['turns'] == 1
                      and proj_days[yesterday]['cost'] == 0
                      and proj_matrix['totals']['tokens'] == 320 and proj_matrix['totals']['turns'] == 8
                      and proj_matrix['totals']['by_source'] == {'agy-main': {
                          'tokens': 320, 'cost': proj_matrix['totals']['cost'], 'turns': 8,
                          'cache_hit_pct': 143 / 280 * 100}}))
        source_only = [dict(buckets[0], source=s) for s in ('agy', 'agy-main')]
        tests.append(('none filters AGY sources independently of provider/model metadata',
                      build_heatmap(buckets=source_only, now=now)['totals']['tokens'] == 0
                      and build_matrix(buckets=source_only, now=now)['sources'] == []))
        tests.append(('history scope aliases normalize with all-CLI default',
                      HISTORY_SCOPES == ('all', 'fleet') and all(
                          normalize_history_scope(value) == expected for expected, values in (
                              ('all', (None, '', 'all', 'local')),
                              ('fleet', ('fleet', 'dispatched'))) for value in values)))
        for builder in (normalize_history_scope, scan_history, build_heatmap, build_matrix):
            try:
                builder(history_scope='bogus')
                tests.append((f'{builder.__name__} rejects invalid history scope', False))
            except ValueError as exc:
                tests.append((f'{builder.__name__} rejects invalid history scope', str(exc) == 'Invalid history_scope'))
        # No external walk, cache access, native SID recovery or main snapshot discovery
        # is permitted on the fleet-only path, even when real fixture roots are supplied.
        forbidden = {name: Mock(side_effect=AssertionError(f'fleet history touched {name}'))
                     for name in ('default_roots', 'default_agy_sessions_dir', '_walk', '_read_cache',
                                  '_write_cache', '_stream_session_id', '_scan_agy_main_sessions',
                                  'scan_agy_main_conversations')}
        with patch.dict(globals(), forbidden):
            fleet_none = scan_history(budget, roots=roots, now=now, history_scope='fleet',
                                      agy_scope='none', agy_sessions_dir=sessions_dir)
            fleet_delegated = scan_history(budget, roots=roots, now=now, history_scope='fleet',
                                           agy_scope='delegated', agy_sessions_dir=sessions_dir)
            tests.append(('fleet-only scan keeps overlapping Claude ledger runs, not native CLI tokens',
                          {b['source'] for b in fleet_none} == {'claude', 'omp', 'muse'}
                          and sum(b['tokens'] for b in fleet_none) == 74
                          and next(b for b in fleet_none if b['source'] == 'claude')['tokens'] == 37
                          and sum(b['turns'] for b in fleet_none) == 4))
            tests.append(('fleet-only scanner counts delegated AGY and never main or running sessions',
                          sum(b['tokens'] for b in fleet_delegated) == 148
                          and sum(b['turns'] for b in fleet_delegated) == 6
                          and {b['source'] for b in fleet_delegated} == {'claude', 'omp', 'muse', 'agy'}
                          and scan_fleet_history(budget, now=now, agy_scope='all') == fleet_delegated
                          and scan_fleet_history(budget, now=now, include_agy=True) == fleet_delegated))
            for builder in (build_heatmap, build_matrix):
                for agy, expected in (('none', 74), ('delegated', 148), ('all', 148)):
                    result = builder(budget, roots=roots, now=now, history_scope='fleet', agy_scope=agy)
                    tests.append((f'{builder.__name__} ledger-only {agy} scope excludes all standalone histories',
                                  result['history_scope'] == 'fleet'
                                  and result['agy_scope'] == ('delegated' if agy == 'all' else agy)
                                  and result['totals']['tokens'] == expected
                                  and 'agy-main' not in result['sources']
                                  and 'claude' in result['sources']))
                result = builder(buckets=fleet_delegated + main_buckets, now=now,
                                 history_scope='fleet', agy_scope='all')
                tests.append((f'{builder.__name__} clamps all AGY even with injected main buckets',
                              result['agy_scope'] == 'delegated' and result['totals']['tokens'] == 148
                              and 'agy-main' not in result['sources']))
            tests.append(('fleet-only scans never touch external history/cache/snapshots',
                          all(mock.call_count == 0 for mock in forbidden.values())))
        adapter_rows = [dict(adapter=adapter, pool=pool, model=model, ts=now, exit_class='ok',
                             usage=dict(in_uncached=10, out=1), cost_usd=0.5)
                        for adapter, pool, model in (
                            ('claude', 'claude', 'claude-opus-5-5'), ('pi', 'gpt-pi', 'gpt-6.1-sol'),
                            ('muse', 'meta', 'muse'), ('omp', 'gpt-omp', 'gpt-6.1-sol'),
                            ('codex', 'openai-codex', 'gpt-6.1-sol'), ('grok', 'xai', 'grok-4'),
                            ('agy', 'agy-3p', 'claude-opus-5-5'), ('', 'custom', 'custom-model'))]
        with patch.object(budget, 'load_runs', return_value=adapter_rows + [adapter_rows[0]]):
            dispatched = scan_fleet_history(budget, now=now, agy_scope='all')
            tests.append(('fleet source uses each dispatch adapter and merges matching runs',
                          {b['source'] for b in dispatched} == {'claude', 'pi', 'muse', 'omp', 'codex', 'grok', 'agy', 'fleet'}
                          and sum(b['tokens'] for b in dispatched) == 99
                          and next(b for b in dispatched if b['source'] == 'claude')['turns'] == 2
                          and next(b for b in dispatched if b['source'] == 'agy')['model'] == 'agy-3p/claude-opus-5-5'
                          and next(b for b in dispatched if b['source'] == 'fleet')['cost'] == 0.5))
        cost_only_claude = [dict(adapter='claude', pool='claude', model='claude-opus-5-5', ts=now,
                                 exit_class='ok', usage={'coverage': 'none'}, cost_usd=0.05)]
        with patch.object(budget, 'load_runs', return_value=cost_only_claude):
            co_buckets = scan_fleet_history(budget, now=now, agy_scope='none')
            co_hm = build_heatmap(buckets=co_buckets, now=now, history_scope='fleet', agy_scope='none', metric='cost')
            co_mx = build_matrix(buckets=co_buckets, now=now, history_scope='fleet', agy_scope='none', metric='cost')
            tests.append(('cost-only Claude ledger row with coverage=none preserves recorded cost_usd fallback',
                          len(co_buckets) == 1 and math.isclose(co_buckets[0]['cost'], 0.05)
                          and math.isclose(co_hm['totals']['cost'], 0.05)
                          and math.isclose(co_mx['totals']['cost'], 0.05)))
        tests.append(('synthetic model detection handles case/whitespace and all angle placeholders',
                      all(_is_synthetic_model(value) for value in ('<synthetic>', ' <SyNtHeTiC> ', '<unknown>'))
                      and not any(_is_synthetic_model(value) for value in (None, 123, '', 'opus', 'claude-opus-5-5'))))
        tests.append(('model labels trim valid strings and reject blank/non-string/placeholders consistently',
                      _label(' opus ', 'fallback') == 'opus'
                      and all(_label(value, 'fallback') == 'fallback'
                              for value in ('', '   ', '<synthetic>', ' <UNKNOWN> ', None, True, 7, {}))))
        synthetic_usage = dict(in_uncached=1000, in_total=1000, cache_read=0, cache_write=0,
                               out=50, coverage='full')
        synthetic_ledger = dict(adapter='claude', pool='claude', model='opus', model_resolved='<synthetic>',
                                ts=now, exit_class='quota', usage=synthetic_usage, cost_usd=2.30)
        with patch.object(budget, 'load_runs', return_value=[synthetic_ledger]):
            # Preserve the recorded-cost fallback when a catalog cannot price the model.
            with patch.object(budget, 'load_prices', return_value={'models': {}}):
                recovered = scan_fleet_history(budget, now=now)
                tests.append(('fleet ledger ignores synthetic resolved model and retains opus tokens/recorded cost',
                              len(recovered) == 1 and recovered[0]['model'] == 'opus'
                              and recovered[0]['tokens'] == 1050 and math.isclose(recovered[0]['cost'], 2.30)))
                for hscope in HISTORY_SCOPES:
                    for builder in (build_heatmap, build_matrix):
                        result = builder(budget, roots={}, now=now, history_scope=hscope)
                        labels = result['models'] if builder is build_heatmap else [r['label'] for r in result['rows']]
                        tests.append((f'{builder.__name__} {hscope} attributes synthetic ledger usage/cost to opus',
                                      labels == ['opus'] and result['totals']['tokens'] == 1050
                                      and math.isclose(result['totals']['cost'], 2.30)))
            catalog_recovered = scan_fleet_history(budget, now=now)
            expected_cost = budget.price_usage(synthetic_usage, 'opus', 'claude', prices=prices)[0]
            tests.append(('synthetic ledger falls back to real opus model for catalog pricing',
                          catalog_recovered[0]['model'] == 'opus'
                          and math.isclose(catalog_recovered[0]['cost'], expected_cost)))
        fallback_cases = ((None, '<synthetic>', 'fleet'), ('<synthetic>', '<unknown>', 'fleet'),
                          ('opus', '<SYNTHETIC>', 'opus'), ('opus', 'claude-opus-5-5', 'claude-opus-5-5'))
        tests.append(('ledger model fallback never retains a synthetic primary or resolved name', all(
            _ledger_bucket(dict(synthetic_ledger, model=raw, model_resolved=resolved),
                           budget=budget, prices=prices, cur=now, scope='none', source='claude')['model'] == expected
            for raw, resolved, expected in fallback_cases)))
        tests.append(('all-CLI history remains unchanged after fleet-only scans',
                      scan_history(budget, roots=roots, now=now, agy_scope='all', agy_sessions_dir=sessions_dir) == all_scopes))
        # Model x CLI Source matrix checks
        mat = build_matrix(days=112, metric='tokens', max_rows=2, buckets=buckets, now=now)
        tests.append(('build_matrix produces dense active Model x CLI rows with Other rollover',
                      mat['ok'] and len(mat['rows']) == 3 and mat['rows'][-1]['is_other']
                      and set(mat['sources']) == set(SOURCES) and mat['totals']['tokens'] == 216
                      and mat['totals']['model_count'] == 4))
        mat_all = build_matrix(days=0, metric='cost', provider='gpt', buckets=buckets, now=now)
        tests.append(('build_matrix honors days=0 all-time, cost metric and provider filter',
                      mat_all['days'] == 0 and all(r['provider'] == 'gpt' for r in mat_all['rows'])
                      and set(mat_all['sources']) == {'pi', 'codex'}))
        # Use the original five-parser snapshot for deterministic aggregation checks.
        heat = build_heatmap(weeks=16, buckets=buckets, now=now)
        start = datetime.date.fromisoformat(heat['start_date'])
        tests.append(('16-week grid is Sunday aligned and ends today', start.weekday() == 6 and heat['end_date'] == today and len(heat['days']) == 109 and (datetime.date.fromisoformat(today) - start).days // 7 == 15))
        tests.append(('every calendar day is emitted including zero days', len({d['date'] for d in heat['days']}) == 109 and all(d['tokens'] == 0 and d['cache_hit_pct'] is None for d in heat['days'][:-1])))
        tests.append(('totals, weighted cache hits and peak match all sources', heat['totals']['tokens'] == 216 and heat['totals']['turns'] == 6 and heat['totals']['active_days'] == 1 and heat['totals']['peak_day'] == today and abs(heat['totals']['warm_hit_pct'] - 120 / 192 * 100) < 1e-10))
        filtered = build_heatmap(buckets=buckets, now=now, provider='gpt', source='pi', model='gpt-6.1-sol')
        tests.append(('provider/source/model filtering with independent facet lists', filtered['totals']['tokens'] == 37 and filtered['models'] == ['gpt-6.1-sol'] and filtered['providers'] == heat['providers'] and filtered['sources'] == heat['sources']))
        empty = build_heatmap(buckets=buckets, now=now, provider='absent')
        tests.append(('unmatched filters return zero grid and null peaks', empty['totals']['tokens'] == 0 and empty['totals']['peak_day'] is None and empty['totals']['warm_hit_pct'] is None and empty['models'] == []))
        tests.append(('model facet ignores selected model', build_heatmap(buckets=buckets, now=now, model='absent')['models'] == heat['models']))
        tests.append(('weeks clamp 1..52 and invalid input defaults to 16', all(build_heatmap(buckets=[], now=now, weeks=w)['weeks'] == expected for w, expected in [(0, 1), (999, 52), ('bad', 16)])))
        boundary = dict(buckets[0], date=(start - datetime.timedelta(days=1)).isoformat())
        future = dict(buckets[0], date=(datetime.date.fromtimestamp(now) + datetime.timedelta(days=1)).isoformat())
        tests.append(('out-of-window and future dates excluded from facets and totals', build_heatmap(buckets=buckets + [boundary, future], now=now) == heat))
        tests.append(('cost and turns metric rankings honored', build_heatmap(buckets=buckets, now=now, metric='cost')['days'][-1]['by_source'][0]['label'] == 'omp' and build_heatmap(buckets=buckets, now=now, metric='turns')['days'][-1]['by_source'][0]['label'] == 'codex'))
        many = [dict(buckets[0], model=f'm{i}', tokens=i) for i in range(10)]
        ranked = build_heatmap(buckets=many, now=now)['days'][-1]['by_model']
        tests.append(('model breakdown limited to six descending entries', [b['label'] for b in ranked] == ['m9', 'm8', 'm7', 'm6', 'm5', 'm4']))
        mc_buckets = [dict(buckets[0], date=today, model=f'mc{i}', tokens=100 + i) for i in range(8)]
        mc_buckets.append(dict(buckets[0], date=today, model='mc-zero', tokens=0, turns=0, cost=0.0))
        mc_heat = build_heatmap(buckets=mc_buckets, now=now)
        mc_day = next(d for d in mc_heat['days'] if d['date'] == today)
        tests.append(('daily model_count counts positive-metric models before truncation',
                      len(mc_day['by_model']) == 6 and mc_day['model_count'] == 8
                      and mc_heat['totals']['model_count'] == 8))
        try:
            build_heatmap(buckets=[], metric='bad', now=now)
            tests.append(('invalid metric rejected', False))
        except ValueError:
            tests.append(('invalid metric rejected', True))
        missing_ids = [claude(None, 1), claude(None, 2)]
        fixture('claude', 'missing.jsonl', missing_ids)
        tests.append(('missing Claude IDs remain independent records', sum(b['turns'] for b in scan_history(budget, roots=roots, now=now) if b['source'] == 'claude') == 3))
        # Numeric poison must never reach strict JSON; timestamp fallbacks remain local.
        bad = pi_message('unknown', '', float('nan'))
        bad.pop('timestamp')
        bad['message']['timestamp'] = now * 1000
        bad['message']['usage'].update(input=float('inf'), cacheRead=-3, output=True)
        fixture('pi', 'bad.jsonl', [bad, '{truncated'])
        poison = build_heatmap(budget, roots=roots, now=now)
        tests.append(('nonfinite/negative/bool numbers sanitized; strict JSON serializes', bool(json.dumps(poison, allow_nan=False)) and all(math.isfinite(d['cost']) for d in poison['days'])))
        tests.append(('ISO, milliseconds, seconds and invalid timestamp fallback', all(_date(value, now) == today for value in (stamp, now * 1000, now, 'invalid', None))))
        fixture('codex', 'no-total.jsonl', [codex(None), codex(None), codex(100, False), codex(100), codex(200)])
        tests.append(('Codex missing totals count independently; no-last events advance dedupe state', sum(b['turns'] for b in scan_history(budget, roots=roots, now=now) if b['source'] == 'codex') == 5))
        with open(cache_path, 'w') as stream:
            stream.write('{corrupt')
        tests.append(('corrupt cache rebuilt gracefully', bool(scan_history(budget, roots=roots, now=now)) and bool(_read_cache(cache_path))))
        native_dir = os.path.join(td, 'synthetic-native')
        os.makedirs(native_dir)
        native_real = dict(type='assistant', timestamp=stamp, message=dict(id='real', model='claude-opus-5-5',
                           usage=dict(input_tokens=100, output_tokens=10)))
        native_stub = dict(type='assistant', timestamp=stamp, message=dict(id='quota', model=' <SyNtHeTiC> ',
                           usage=dict(input_tokens=7, output_tokens=3)))
        native_sonnet = dict(type='assistant', timestamp=stamp, message=dict(id='sonnet', model='claude-sonnet-4-5',
                             usage=dict(input_tokens=40, output_tokens=5)))
        native_cases = (
            ('real-then-synthetic', [native_real, native_stub], {'claude-opus-5-5': 120}),
            ('synthetic-only', [native_stub], {}),
            ('synthetic-before-real', [native_stub, native_real], {'claude-opus-5-5': 110}),
            ('model-switch-before-quota', [native_real, native_sonnet, native_stub],
             {'claude-opus-5-5': 110, 'claude-sonnet-4-5': 55}),
            ('snapshot-replacement', [native_real, dict(native_stub, message=dict(native_stub['message'], id='real'))],
             {'claude-opus-5-5': 110}),
            ('same-id-after-model-switch', [native_real, native_sonnet,
             dict(native_stub, message=dict(native_stub['message'], id='real'))],
             {'claude-opus-5-5': 110, 'claude-sonnet-4-5': 45}),
            ('real-model-without-usage', [dict(type='assistant', message=dict(model='claude-opus-5-5')), native_stub],
             {'claude-opus-5-5': 10}),
            ('synthetic-zero-then-positive-same-id', [native_real,
             dict(native_stub, message=dict(native_stub['message'], usage=dict(input_tokens=0, output_tokens=0))),
             native_stub], {'claude-opus-5-5': 120}),
        )
        for name, frames, expected in native_cases:
            path = os.path.join(native_dir, name + '.jsonl')
            with open(path, 'w', encoding='utf-8') as stream:
                for frame in frames:
                    stream.write(json.dumps(frame) + '\n')
            parsed = _parse_file(path, 'claude', now, budget, prices)
            tests.append((f'Claude native {name} never emits a synthetic model bucket',
                          {b['model']: b['tokens'] for b in parsed} == expected))
        label_dir = os.path.join(td, 'native-label-validation')
        os.makedirs(label_dir)
        label_cases = (
            ('pi', [pi_message(' <synthetic> ')], 'pi'),
            ('omp', [pi_message('   ')], 'omp'),
            ('codex', [{'type': 'turn_context', 'payload': {'model': True}}, codex(34)], 'codex'),
            ('kimi-code', [{'type': 'usage.record', 'time': now * 1000, 'model': {},
                            'usage': {'inputOther': 10, 'inputCacheRead': 20,
                                      'inputCacheCreation': 3, 'output': 4}}], 'kimi'),
            ('kimi-code', [{'type': 'usage.record', 'time': now * 1000, 'model': 'kimi-code/<synthetic>',
                            'usage': {'inputOther': 10, 'inputCacheRead': 20,
                                      'inputCacheCreation': 3, 'output': 4}}], 'kimi'),
            ('kimi-code', [{'type': 'usage.record', 'time': now * 1000, 'model': 'kimi-code/',
                            'usage': {'inputOther': 10, 'inputCacheRead': 20,
                                      'inputCacheCreation': 3, 'output': 4}}], 'kimi'),
            ('claude', [dict(native_real, message=dict(native_real['message'], id='blank', model='   '))], 'claude'),
            ('pi', [pi_message(' gpt-6.1-sol ')], 'gpt-6.1-sol'),
        )
        for idx, (source, rows, expected_model) in enumerate(label_cases):
            path = os.path.join(label_dir, f'{source}-{idx}.jsonl')
            with open(path, 'w', encoding='utf-8') as stream:
                for row in rows:
                    stream.write(json.dumps(row) + '\n')
            label_buckets = _parse_file(path, source, now, budget, prices)
            tests.append((f'{source} native parsing sanitizes invalid/trimmed model labels',
                          len(label_buckets) == 1 and label_buckets[0]['model'] == expected_model))
        with patch.object(budget, 'load_runs', return_value=[]):
            native_roots = {'claude': native_dir}
            fresh_native = scan_history(budget, roots=native_roots, now=now)
            old_cache = _read_cache(cache_path)
            cached_path = os.path.realpath(os.path.join(native_dir, 'real-then-synthetic.jsonl'))
            for invalid_label in ('', '   ', '<synthetic>', False, 7):
                old_cache = _read_cache(cache_path)
                old_cache[cached_path]['parser_ver'] = PARSER_VER
                old_cache[cached_path]['buckets'][0]['model'] = invalid_label
                _write_cache(cache_path, old_cache)
                with patch.dict(globals(), _parse_file=Mock(wraps=_parse_file)):
                    rebuilt = scan_history(budget, roots=native_roots, now=now)
                    tests.append((f'current-version cached invalid model label {invalid_label!r} is invalidated',
                                  rebuilt == fresh_native and _parse_file.call_count == 1
                                  and all(_label(b['model'], '') == b['model'] for b in rebuilt)))
            old_cache = _read_cache(cache_path)
            old_cache[cached_path]['parser_ver'] = PARSER_VER - 1
            old_cache[cached_path]['buckets'][0]['model'] = '<synthetic>'
            _write_cache(cache_path, old_cache)
            with patch.dict(globals(), _parse_file=Mock(wraps=_parse_file)):
                rebuilt = scan_history(budget, roots=native_roots, now=now)
                tests.append(('older native cache with synthetic model is reparsed into real model buckets',
                              rebuilt == fresh_native and _parse_file.call_count == 1
                              and not any(_is_synthetic_model(b['model']) for b in rebuilt)))
        with patch('builtins.open', side_effect=PermissionError('unreadable')):
            tests.append(('unreadable history ignored gracefully', _parse_file(cpath, 'claude', now, budget, prices) is None))
        dedupe_dir = os.path.join(td, 'synthetic-only-dedupe')
        os.makedirs(dedupe_dir)
        with open(os.path.join(dedupe_dir, 'recoverable.jsonl'), 'w', encoding='utf-8') as stream:
            stream.write(json.dumps(native_stub) + '\n')
        recoverable_ledger = dict(synthetic_ledger, run_id='r_recoverable', session_id='recoverable')
        def recovered_opus(result):
            return (len(result) == 1 and result[0]['model'] == 'opus' and result[0]['tokens'] == 1050
                    and math.isclose(result[0]['cost'], 2.30))
        with patch.object(budget, 'load_runs', return_value=[recoverable_ledger]), \
             patch.object(budget, 'load_prices', return_value={'models': {}}):
            dedupe_roots = {'claude': dedupe_dir}
            uncached = scan_history(budget, roots=dedupe_roots, now=now, history_scope='all', agy_scope='none')
            tests.append(('all-CLIs uncached synthetic-only native file does not discard recoverable ledger usage',
                          recovered_opus(uncached)))
            fleet_recovered = scan_history(budget, roots=dedupe_roots, now=now,
                                           history_scope='fleet', agy_scope='none')
            tests.append(('fleet-only scope independently retains recoverable Opus ledger tokens/cost',
                          recovered_opus(fleet_recovered)))
            dedupe_cache = _read_cache(cache_path)
            dedupe_entry = dedupe_cache[os.path.realpath(os.path.join(dedupe_dir, 'recoverable.jsonl'))]
            with patch.dict(globals(), _parse_file=Mock(side_effect=AssertionError('cache miss'))):
                cached = scan_history(budget, roots=dedupe_roots, now=now, history_scope='all', agy_scope='none')
            tests.append(('all-CLIs valid empty-bucket cache hit still retains recoverable ledger usage',
                          dedupe_entry['buckets'] == [] and recovered_opus(cached)))
        sibling_dir = os.path.join(td, 'exact-session-dedupe-siblings')
        exact_dir = os.path.join(td, 'exact-session-dedupe-positive')
        os.makedirs(sibling_dir)
        os.makedirs(exact_dir)
        for directory, names in ((sibling_dir, ('session-X.jsonl', 'session-X-retry.jsonl')),
                                 (exact_dir, ('session-X.jsonl',))):
            for name in names:
                frame = native_stub if directory is sibling_dir and name == 'session-X.jsonl' else native_real
                with open(os.path.join(directory, name), 'w', encoding='utf-8') as stream:
                    stream.write(json.dumps(frame) + '\n')
        sibling_ledger = dict(synthetic_ledger, run_id='r_exact_sibling', session_id='session-X')
        with patch.object(budget, 'load_runs', return_value=[sibling_ledger]), \
             patch.object(budget, 'load_prices', return_value={'models': {}}):
            sibling_result = scan_history(budget, roots={'claude': sibling_dir}, now=now,
                                          history_scope='all', agy_scope='none')
            exact_result = scan_history(budget, roots={'claude': exact_dir}, now=now,
                                        history_scope='all', agy_scope='none')
        tests.append(('exact Claude session dedupe retains ledger when only sibling retry has native usage',
                      any(b['source'] == 'fleet' and b['model'] == 'opus' and b['tokens'] == 1050
                          and math.isclose(b['cost'], 2.30) for b in sibling_result)
                      and any(b['source'] == 'claude' and b['tokens'] == 110 for b in sibling_result)))
        tests.append(('exact positive-token Claude session still dedupes matching ledger usage',
                      len(exact_result) == 1 and exact_result[0]['source'] == 'claude'
                      and exact_result[0]['tokens'] == 110))
        decorated = (
            '2026-12-09T12-00-00Z_session-pi',
            '2026-12-09T12-00-00.123Z_session-pi',
            '2026-12-09T12-00-00-456Z_session-pi',
            '2026-12-09T12-00-00.789_session-pi',
        )
        tests.append(('Pi/OMP filename suffixes require ISO-like timestamps and reject arbitrary prefixes',
                      all(_native_session_ids(source, name) == {name, 'session-pi'}
                          for source in ('pi', 'omp') for name in decorated)
                      and all(_native_session_ids(source, 'retry_session-pi') == {'retry_session-pi'}
                              for source in ('pi', 'omp'))
                      and _native_session_ids('claude', 'session-X-retry') == {'session-X-retry'}))
        tests.append(('locked top-level and daily response field sets', set(heat) == {'ok', 'weeks', 'metric', 'agy_scope', 'history_scope', 'start_date', 'end_date', 'providers', 'models', 'sources', 'totals', 'days'} and set(heat['days'][0]) == {'date', 'tokens', 'in_total', 'cache_read', 'out', 'cost', 'turns', 'cache_hit_pct', 'by_model', 'by_source', 'model_count'}))

        # Native AGY subagent (agy-native) ledger attribution, scope filtering and session dedupe.
        tests.append(('AGY_LEDGER_ADAPTERS covers both agy and agy-native',
                      AGY_LEDGER_ADAPTERS == frozenset({'agy', 'agy-native'})))
        native_parent_dir = os.path.join(td, 'agy-native-parents', 'sessions')
        os.makedirs(native_parent_dir)
        for cid, tokens in (('sess-native', 9000), ('sess-shared', 9000), ('sess-running', 9000),
                            ('conv-parent-native', 30), ('conv-parent-shared', 40), ('conv-parent-running', 50)):
            main_fixture(cid, conversationId=cid, costUsd=50.0,
                         sessionCache=dict(totalPrompt=tokens, uncachedInput=tokens, cacheRead=0, cacheWrite=0, turns=1))
            os.replace(os.path.join(sessions_dir, cid + '.json'), os.path.join(native_parent_dir, cid + '.json'))
            transcript_fixture(native_parent_dir, cid, [turn(tokens, out=0)])

        native_ledger_rows = [
            dict(run_id='r_agy_only', adapter='agy', session_id='sess-agy', parent_conv_id='conv-parent-agy',
                 pool='agy', model='gemini-4-neon', ts=now - 10, exit_class='ok',
                 usage={'in_uncached': 100, 'out': 10, 'coverage': 'full'}),
            dict(run_id='r_native_only', adapter='agy-native', telemetry_only=True, session_id='sess-native',
                 parent_conv_id='conv-parent-native', pool='agy-3p', model='claude-sonnet-5-5', ts=now - 10,
                 exit_class='ok', usage={'in_uncached': 200, 'out': 20, 'coverage': 'full'}),
            dict(run_id='r_dup_agy', adapter='agy', session_id='sess-shared', parent_conv_id='conv-parent-shared',
                 pool='agy', model='gemini-4-carbon', ts=now - 10, exit_class='ok',
                 usage={'in_uncached': 50, 'out': 5, 'coverage': 'full'}),
            dict(run_id='r_dup_native', adapter='agy-native', telemetry_only=True, session_id='sess-shared',
                 parent_conv_id='conv-parent-shared', pool='agy', model='gemini-4-carbon', ts=now - 9,
                 exit_class='ok', usage={'in_uncached': 50, 'out': 5, 'coverage': 'full'}),
            dict(run_id='r_empty_sid_native', adapter='agy-native', telemetry_only=True, session_id='',
                 pool='agy', model='gemini-4-carbon', ts=now - 10, exit_class='ok',
                 usage={'in_uncached': 10, 'out': 1, 'coverage': 'full'}),
            dict(run_id='r_running_native', adapter='agy-native', telemetry_only=True, session_id='sess-running',
                 parent_conv_id='conv-parent-running', pool='agy', model='gemini-4-neon', ts=now - 5,
                 exit_class='running', usage={'in_uncached': 999, 'out': 999, 'coverage': 'full'}),
            dict(run_id='r_claude_control', adapter='claude', session_id='sess-claude', pool='claude',
                 model='claude-opus-5-5', ts=now - 10, exit_class='ok',
                 usage={'in_uncached': 7, 'out': 3, 'coverage': 'full'}),
        ]
        with patch.object(budget, 'load_runs', return_value=native_ledger_rows):
            sids = _fleet_agy_session_ids(budget, now)
            tests.append(('fleet AGY session exclusion covers agy and agy-native child IDs only, never parent_conv_id',
                          sids == {'sess-agy', 'sess-native', 'sess-shared', 'sess-running'}
                          and not sids & {'conv-parent-native', 'conv-parent-shared', 'conv-parent-running', 'conv-parent-agy'}))
            native_convs = scan_agy_main_conversations(native_parent_dir, budget_mod=budget, now=now)
            tests.append(('main conversation scan skips native child snapshots while keeping parent main sessions',
                          set(native_convs) == {'conv-parent-native', 'conv-parent-shared', 'conv-parent-running'}))
            fleet_none = scan_history(budget, roots={}, now=now, agy_scope='none', history_scope='fleet')
            fleet_delegated = scan_history(budget, roots={}, now=now, agy_scope='delegated', history_scope='fleet')
            fleet_all = scan_history(budget, roots={}, now=now, agy_scope='all', history_scope='fleet')
            tests.append(('fleet-only history excludes agy-native for scope=none and includes it with source=agy-native',
                          sum(b['tokens'] for b in fleet_none) == 10
                          and {b['source'] for b in fleet_none} == {'claude'}
                          and sum(b['tokens'] for b in fleet_delegated) == 406
                          and {b['source'] for b in fleet_delegated} == {'claude', 'agy', 'agy-native'}
                          and sum(b['tokens'] for b in fleet_delegated if b['source'] == 'agy-native') == 231
                          and fleet_all == fleet_delegated
                          and scan_fleet_history(budget, now=now, agy_scope='delegated') == fleet_delegated))
            for hscope in ('fleet', 'all'):
                control_src = 'claude' if hscope == 'fleet' else 'fleet'
                all_tokens = 526 if hscope == 'all' else 406
                all_sources = ({control_src, 'agy', 'agy-native', 'agy-main'} if hscope == 'all'
                               else {control_src, 'agy', 'agy-native'})
                for scope, expected_tokens, expected_sources in (
                        ('none', 10, {control_src}),
                        ('delegated', 406, {control_src, 'agy', 'agy-native'}),
                        ('all', all_tokens, all_sources)):
                    result = scan_history(budget, roots={}, now=now, agy_scope=scope,
                                          agy_sessions_dir=native_parent_dir, history_scope=hscope)
                    tests.append((f'scan_history {hscope}/{scope} native scope totals, main exclusion and agy-vs-native dedupe',
                                  sum(b['tokens'] for b in result) == expected_tokens
                                  and {b['source'] for b in result} == expected_sources))
            injected_native = [dict(buckets[0], source='agy', provider='agy', model='agy/gemini-4-neon'),
                               dict(buckets[0], source='agy-native', provider='agy', model='agy/gemini-4-neon'),
                               dict(buckets[0], source='agy-main', provider='agy', model='agy/gemini-4-neon')]
            for scope, expected_sources in (('none', set()), ('delegated', {'agy', 'agy-native'}),
                                            ('all', {'agy', 'agy-native', 'agy-main'})):
                hm = build_heatmap(buckets=injected_native, now=now, agy_scope=scope)
                mx = build_matrix(buckets=injected_native, now=now, agy_scope=scope)
                tests.append((f'heatmap/matrix {scope} scope filters agy-native and agy-main buckets',
                              set(hm['sources']) == expected_sources and set(mx['sources']) == expected_sources))

        # End-to-end: real record_native_event_once rows flow through load_runs into scan_fleet_history.
        with patch.object(budget, 'load_runs', wraps=budget.load_runs):
            budget.record_native_event_once('start', 'r_e2e_native', dict(
                ts=now - 60, pool='agy', model='gemini-4-neon', session_id='sess-e2e',
                parent_conv_id='conv-e2e', native_kind='subagent', native_agent_name='e2e'))
            budget.record_native_event_once('end', 'r_e2e_native', dict(
                ts=now - 30, pool='agy', model='gemini-4-neon', session_id='sess-e2e',
                usage={'in_uncached': 10, 'out': 2, 'coverage': 'full'}))
            e2e_buckets = scan_fleet_history(budget, now=now, agy_scope='delegated')
            tests.append(('real agy-native ledger run scans as source=agy-native in delegated fleet history',
                          any(b['source'] == 'agy-native' and b['model'] == 'agy/gemini-4-neon'
                              and b['tokens'] == 12 for b in e2e_buckets)
                          and not any(b['source'] == 'agy-native' for b in scan_fleet_history(
                              budget, now=now, agy_scope='none'))))

        # P1-1 full pipeline: NativeBridge -> record_native_event_once -> load_runs -> scan_history
        # with an overlapping child snapshot in the sessions dir and a parent main conversation.
        tests.append(('P1-1 _row_session_id uses child_conv_id only for agy-native and never parent_conv_id',
                      _row_session_id({'adapter': 'agy-native', 'child_conv_id': ' child-1 ',
                                       'parent_conv_id': 'parent-1'}) == 'child-1'
                      and _row_session_id({'adapter': 'agy-native', 'parent_conv_id': 'parent-1'}) == ''
                      and _row_session_id({'adapter': 'agy-native', 'session_id': 'sid-1',
                                           'child_conv_id': 'child-1'}) == 'sid-1'
                      and _row_session_id({'adapter': 'agy', 'child_conv_id': 'child-2'}) == ''))
        native_spec = importlib.util.spec_from_file_location(
            'cli_history_fleet_native', os.path.join(os.path.dirname(os.path.realpath(__file__)), 'fleet_native.py'))
        fleet_native = importlib.util.module_from_spec(native_spec)
        native_spec.loader.exec_module(fleet_native)
        bridge_root = os.path.join(td, 'native-bridge')
        bridge_bdir = os.path.join(bridge_root, 'budget')
        os.makedirs(bridge_bdir)
        brain_root = os.path.join(bridge_root, 'brain')
        parent_cid, child_cid = 'conv-bridge-parent', 'conv-bridge-child'
        for cid in (parent_cid, child_cid):
            tdir = os.path.join(brain_root, cid, '.system_generated', 'logs')
            os.makedirs(tdir)
            with open(os.path.join(tdir, 'transcript.jsonl'), 'w', encoding='utf-8') as stream:
                if cid == parent_cid:
                    stream.write(json.dumps({
                        'type': 'GENERIC', 'tool_call_id': 'call-bridge',
                        'content': 'Created the following subagent: {"child_id": "%s"}' % child_cid,
                        'created_at': now - 120}) + '\n')
                else:
                    for step, inp, cache, out in ((0, 100, 40, 10), (1, 50, 0, 5)):
                        stream.write(json.dumps({
                            'type': 'PLANNER_RESPONSE', 'step_index': step, 'input_tokens': inp,
                            'cache_read_tokens': cache, 'output_tokens': out,
                            'model': 'gemini-4-neon', 'created_at': now - 110 + step * 10}) + '\n')
        bridge = fleet_native.NativeBridge(
            state_dir=os.path.join(bridge_root, 'state-root'),
            status_dir=os.path.join(bridge_root, 'status'),
            brain_root=brain_root, budget_mod=budget, budget_dir=bridge_bdir,
            drain_seconds=0, clock=lambda: now)
        hook_base = {'conversationId': parent_cid, 'cwd': td}
        bridge.pre(dict(hook_base, step_index=0, toolCall={
            'name': 'invoke_subagent', 'id': 'call-bridge',
            'args': {'Role': 'write', 'TypeName': 'coding', 'Model': 'gemini-4-neon', 'label': 'bridge-e2e'}}))
        bridge.post(dict(hook_base, result={'child_id': child_cid}, toolCall={
            'name': 'invoke_subagent', 'id': 'call-bridge', 'args': {}}), wake=False)
        bridge.stop({'conversationId': child_cid, 'terminationReason': 'NO_TOOL_CALL',
                     'modelName': 'gemini-4-neon', 'ts': now - 90}, wake=False)
        with patch.object(budget, '_budget_dir', return_value=bridge_bdir):
            bridge.reconcile_once()
            transcript_fixture(os.path.join(bridge_root, 'sessions'), parent_cid,
                               [turn(480, out=10), turn(out=5), turn(out=5)])
            bridge_rows = [r for r in budget.load_runs(limit=None, now=now) if r['run_id'] == 'native-' + child_cid]
            bridge_sessions = os.path.join(bridge_root, 'sessions')
            os.makedirs(bridge_sessions)
            for cid, tokens, turns in ((parent_cid, 500, 3), (child_cid, 9999, 9)):
                with open(os.path.join(bridge_sessions, cid + '.json'), 'w', encoding='utf-8') as stream:
                    json.dump({'conversationId': cid, 'modelId': 'gemini-4-neon', 'costUsd': 1.0,
                               'updatedAt': int(now * 1000),
                               'sessionCache': {'totalPrompt': tokens, 'uncachedInput': tokens,
                                                'cacheRead': 0, 'cacheWrite': 0, 'turns': turns}}, stream)
            bridge_all = scan_history(budget, roots={}, now=now, agy_scope='all',
                                      agy_sessions_dir=bridge_sessions, history_scope='all')
            by_src = {}
            for b in bridge_all:
                by_src.setdefault(b['source'], []).append(b)
            native_b = (by_src.get('agy-native') or [{}])[0]
            main_b = (by_src.get('agy-main') or [{}])[0]
            tests.append(('P1-1 NativeBridge->ledger->scan_history dedupes child_conv_id snapshot, preserves usage turns and parent main',
                          len(bridge_rows) == 1 and _row_session_id(bridge_rows[0]) == child_cid
                          and native_b.get('tokens') == 205 and native_b.get('turns') == 2
                          and main_b.get('tokens') == 500 and main_b.get('turns') == 3
                          and sum(b['tokens'] for b in bridge_all) == 705
                          and sum(b['tokens'] for b in scan_history(
                              budget, roots={}, now=now, agy_scope='delegated',
                              agy_sessions_dir=bridge_sessions, history_scope='fleet')) == 205))

        # Round-2 P1-11 part 2: mixed-model usage_by_model flows through load_runs()
        # and scan_history() with per-model pricing and cache_write-inclusive tokens.
        mixed_bdir = os.path.join(td, 'mixed-model-budget')
        os.makedirs(mixed_bdir)
        mixed_by_model = {
            'gemini-4-neon': dict(in_uncached=1_000_000, cache_read=0, cache_write=100_000, out=100_000,
                                  in_total=1_100_000, tokens=1_200_000, turns=1, coverage='full',
                                  model='gemini-4-neon', pool='agy-3p'),
            'claude-sonnet-5-5': dict(in_uncached=1_000_000, cache_read=1_000_000, cache_write=200_000, out=50_000,
                                      in_total=2_200_000, tokens=2_250_000, turns=2, coverage='full',
                                      model='claude-sonnet-5-5', pool='claude'),
        }
        with patch.object(budget, '_budget_dir', return_value=mixed_bdir):
            budget.record_native_event_once('start', 'r_mixed_e2e', {
                'ts': now - 60, 'pool': 'agy-3p', 'model': 'claude-sonnet-5-5',
                'session_id': 'sess-mixed-e2e'})
            budget.record_native_event_once('end', 'r_mixed_e2e', {
                'ts': now - 30, 'pool': 'agy-3p', 'model': 'claude-sonnet-5-5',
                'session_id': 'sess-mixed-e2e',
                'usage': {'in_uncached': 2_000_000, 'cache_read': 1_000_000, 'cache_write': 300_000,
                          'out': 150_000, 'in_total': 3_300_000, 'tokens': 3_450_000, 'coverage': 'full'},
                'usage_by_model': mixed_by_model})
            mixed_run = next(r for r in budget.load_runs(limit=None, now=now) if r['run_id'] == 'r_mixed_e2e')
            mixed_buckets = scan_history(budget, roots={}, now=now, agy_scope='delegated', history_scope='fleet')
            mixed_none = scan_history(budget, roots={}, now=now, agy_scope='none', history_scope='fleet')
        mixed_by_label = {b['model']: b for b in mixed_buckets}
        tests.append(('P1-11 mixed-model load_runs + scan_history price per model and include cache_write in tokens',
                      math.isclose(mixed_run['cost_api_eq'], 9.6)
                      and set(mixed_by_label) == {'agy-3p/gemini-4-neon', 'claude-sonnet-5-5'}
                      and math.isclose(mixed_by_label['agy-3p/gemini-4-neon']['cost'], 4.8)
                      and mixed_by_label['agy-3p/gemini-4-neon']['tokens'] == 1_200_000
                      and mixed_by_label['agy-3p/gemini-4-neon']['in_total'] == 1_100_000
                      and mixed_by_label['agy-3p/gemini-4-neon']['turns'] == 1
                      and math.isclose(mixed_by_label['claude-sonnet-5-5']['cost'], 4.8)
                      and mixed_by_label['claude-sonnet-5-5']['tokens'] == 2_250_000
                      and mixed_by_label['claude-sonnet-5-5']['in_total'] == 2_200_000
                      and mixed_by_label['claude-sonnet-5-5']['turns'] == 2
                      and all(b['telemetry_only'] is True for b in mixed_buckets)
                      and mixed_none == []))

        # Wave 2: transcript-only discovery, exact per-turn parity and safe caching.
        parity_sessions = os.path.join(td, 'turn-parity', 'sessions')
        os.makedirs(parity_sessions)
        parity_brain = os.path.join(os.path.dirname(parity_sessions), 'brain')
        midnight = datetime.datetime.combine(datetime.date.fromtimestamp(now), datetime.time())
        local_times = [midnight - datetime.timedelta(days=1, seconds=1),
                       midnight - datetime.timedelta(days=1), midnight]
        iso_times = [dt.astimezone().isoformat() for dt in local_times]
        parity_path = transcript_fixture(parity_sessions, 'transcript-only', [
            turn(10, 20, 3, 7, 'gemini-4-neon', iso_times[0]),
            turn(30, 40, 5, 11, 'claude-sonnet-5-5', iso_times[1]),
            turn(50, 60, 7, 13, '   ', iso_times[2]),
        ])

        def parity_scan(**kwargs):
            with patch.object(budget, 'load_runs', return_value=[]) as loads:
                result = scan_history(budget, roots={}, now=now, agy_scope='all',
                                      agy_sessions_dir=parity_sessions, **kwargs)
                tests.append(('main scan loads ledger exactly once', loads.call_count == 1))
                return result

        parity = parity_scan()
        parity_days = {b['date']: b for b in parity}
        tests.append(('three-day transcript splits at local midnight with nonzero output and actual models',
                      set(parity_days) == {dt.date().isoformat() for dt in local_times}
                      and [parity_days[dt.date().isoformat()]['tokens'] for dt in local_times] == [40, 86, 130]
                      and [parity_days[dt.date().isoformat()]['out'] for dt in local_times] == [7, 11, 13]
                      and [parity_days[dt.date().isoformat()]['provider'] for dt in local_times]
                          == ['agy', 'agy-3p', 'agy-3p']
                      and parity_days[today]['model'] == 'agy-3p/claude-sonnet-5-5'))
        tests.append(('transcript-only conversation is included without snapshot; snapshot-only stays scorecard-only',
                      len(parity) == 3
                      and scan_agy_main_conversations(parity_sessions, budget_mod=budget, now=now,
                                                      preloaded_runs=[]) == {}
                      and extra_skip == [] and 'conv-hydrogen' in conversations))
        original_cache = _read_cache(cache_path)
        meta = original_cache[parity_path]
        tests.append(('transcript cache contains compact aggregates and validation metadata, never raw text',
                      set(meta) == {'path', 'session_id', 'dev', 'ino', 'size', 'mtime_ns', 'ctime_ns',
                                    'parser_ver', 'tz_id', 'price_fp', 'buckets'}
                      and meta['parser_ver'] == PARSER_VER and meta['session_id'] == 'transcript-only'
                      and 'PLANNER_RESPONSE' not in json.dumps(meta)
                      and len(meta['buckets']) == 3))
        with patch.dict(globals(), _parse_agy_transcript=Mock(wraps=_parse_agy_transcript)):
            warm_parity = parity_scan()
            tests.append(('warm transcript scan uses cached buckets without reparsing',
                          warm_parity == parity and _parse_agy_transcript.call_count == 0))
        with patch.dict(globals(), _timezone_id=lambda: 'different-timezone',
                        _parse_agy_transcript=Mock(wraps=_parse_agy_transcript)):
            parity_scan()
            tests.append(('timezone fingerprint invalidates transcript cache', _parse_agy_transcript.call_count == 1))
        if hasattr(time, 'tzset'):
            original_tz = os.environ.get('TZ')
            try:
                with patch.dict(os.environ, TZ='UTC0'):
                    time.tzset()
                    utc_parity = parity_scan()
                    utc_fingerprint = _read_cache(cache_path)[parity_path]['tz_id']
                with patch.dict(os.environ, TZ='XXX12'):
                    time.tzset()
                    west_parity = parity_scan()
                    west_fingerprint = _read_cache(cache_path)[parity_path]['tz_id']
                tests.append(('actual local timezone changes re-bucket cached timestamps',
                              utc_fingerprint != west_fingerprint
                              and {(b['date'], b['tokens']) for b in utc_parity}
                                  != {(b['date'], b['tokens']) for b in west_parity}))
            finally:
                if original_tz is None:
                    os.environ.pop('TZ', None)
                else:
                    os.environ['TZ'] = original_tz
                time.tzset()
        parity_scan()
        changed_prices = json.loads(json.dumps(prices))
        changed_prices['models']['agy/gemini-4-neon']['input'] += 1
        with patch.object(budget, 'load_prices', return_value=changed_prices), \
             patch.dict(globals(), _parse_agy_transcript=Mock(wraps=_parse_agy_transcript)):
            repriced = parity_scan()
            tests.append(('effective price catalog fingerprint invalidates and reprices cached turns',
                          _parse_agy_transcript.call_count == 1
                          and sum(b['cost'] for b in repriced) > sum(b['cost'] for b in parity)))
        parity_scan()
        with open(parity_path, 'a', encoding='utf-8') as stream:
            stream.write(json.dumps(turn(1, out=2)) + '\n')
        appended = parity_scan()
        tests.append(('append invalidates transcript cache and includes new output',
                      sum(b['tokens'] for b in appended) == 259 and sum(b['turns'] for b in appended) == 4))
        transcript_fixture(parity_sessions, 'transcript-only', [turn(3, out=4)])
        truncated = parity_scan()
        tests.append(('truncate invalidates transcript cache rather than retaining old totals',
                      sum(b['tokens'] for b in truncated) == 7 and sum(b['turns'] for b in truncated) == 1))
        prior = os.stat(parity_path)
        replacement = os.path.join(os.path.dirname(parity_path), 'replacement')
        with open(replacement, 'w', encoding='utf-8') as stream:
            stream.write(json.dumps(turn(8, out=4)) + '\n')
        os.utime(replacement, ns=(prior.st_atime_ns, prior.st_mtime_ns))
        os.replace(replacement, parity_path)
        with patch.dict(globals(), _parse_agy_transcript=Mock(wraps=_parse_agy_transcript)):
            replaced = parity_scan()
            tests.append(('inode replacement with identical size/mtime invalidates cache',
                          os.stat(parity_path).st_size == prior.st_size
                          and os.stat(parity_path).st_ino != prior.st_ino
                          and _parse_agy_transcript.call_count == 1 and replaced[0]['tokens'] == 12))
        transcript_fixture(parity_sessions, 'transcript-only', [turn(9)], tail='')
        partial = parity_scan()
        tests.append(('incomplete trailing line may display but is never cached',
                      sum(b['tokens'] for b in partial) == 14 and parity_path not in _read_cache(cache_path)))
        transcript_fixture(parity_sessions, 'transcript-only', [turn(9)])
        real_parse = _parse_agy_transcript

        def changing_parse(stream, *args):
            result = real_parse(stream, *args)
            with open(parity_path, 'a', encoding='utf-8') as writer:
                writer.write('\n')
            return result

        with patch.dict(globals(), _parse_agy_transcript=changing_parse):
            parity_scan()
        tests.append(('fstat detects changes during read and refuses unstable cache entries',
                      parity_path not in _read_cache(cache_path)))
        with patch.dict(globals(), _write_cache=Mock(side_effect=PermissionError('read-only'))):
            tests.append(('unwritable transcript cache never disables daily usage', bool(parity_scan())))

        # Repeated indices/status, invalid counters, fallback fields, undated model carry.
        transcript_fixture(parity_sessions, 'transcript-only', [
            '{malformed', [], {'type': 'USER_INPUT', 'input_tokens': 9999, 'model': 'claude-opus-5-5'},
            *[turn(bad, model='claude-opus-5-5') for bad in (True, False, -1, float('nan'), float('inf'), '10')],
            turn(1, out=2, model='', step_index=9, status='ERROR'),
            turn(0, out=0, model='gemini-4-neon', step_index=9),
            turn(0, out=0, model='', step_index=9, status='RUNNING'),
            turn(99, model='claude-sonnet-5-5', ts='not-a-date'),
            turn(99, model='', ts=None), turn(99, model='', ts=now),
            dict(type='PLANNER_RESPONSE', input_tokens=3.9, output_tokens=True,
                 cache_read_tokens=False, cache_read_input_tokens=4.9,
                 cache_creation_input_tokens=-2, cache_creation_tokens=5.9, model='', created_at=stamp),
            turn(2, read=float('nan'), write=float('inf'), out=-1, model=''),
        ])
        exact = parity_scan()
        exact_models = {b['model']: b for b in exact}
        tests.append(('repeated step_index/status and zero-valued turns are never filtered or deduplicated',
                      sum(b['turns'] for b in exact) == 5
                      and exact_models['agy/gemini-4-neon']['turns'] == 2
                      and exact_models['agy/gemini-4-neon']['tokens'] == 0))
        tests.append(('malformed/boolean/nonfinite/negative inputs skipped; invalid optional counters sanitize/fallback',
                      sum(b['tokens'] for b in exact) == 17
                      and exact_models['agy-3p/claude-sonnet-5-5']['cache_read'] == 4
                      and exact_models['agy-3p/claude-sonnet-5-5']['cache_write'] == 5
                      and exact_models['agy-3p/claude-sonnet-5-5']['out'] == 0))
        tests.append(('undated eligible turns carry models but never daily tokens; absent first model is unknown',
                      exact_models['agy/unknown']['tokens'] == 3
                      and exact_models['agy-3p/claude-sonnet-5-5']['tokens'] == 14
                      and exact_models['agy-3p/claude-sonnet-5-5']['turns'] == 2
                      and not any(b['model'].endswith('opus-5-5') for b in exact)))

        # Exclusion must happen before transcript reads AND cache lookup.
        dedup_rows = [dict(adapter='agy', session_id='transcript-only', exit_class='running'),
                      dict(adapter='agy', session_id='done-headless', exit_class='ok', pool='agy',
                           model='gemini-4-neon', ts=now, usage={'in_uncached': 2, 'out': 1}),
                      dict(adapter='agy-native', child_conv_id='native-child', parent_conv_id='parent-main',
                           exit_class='running'),
                      dict(adapter='agy-native', child_conv_id='done-native', parent_conv_id='parent-main',
                           exit_class='ok', pool='agy', model='gemini-4-neon', ts=now,
                           usage={'in_uncached': 3, 'out': 1})]
        for cid in ('done-headless', 'native-child', 'done-native', 'parent-main'):
            transcript_fixture(parity_sessions, cid, [turn(10, out=1)])
        with patch.object(budget, 'load_runs', return_value=dedup_rows) as loads, \
             patch.dict(globals(), _parse_agy_transcript=Mock(wraps=_parse_agy_transcript)):
            dedup_daily = scan_history(budget, roots={}, now=now, agy_scope='all',
                                      agy_sessions_dir=parity_sessions)
            tests.append(('running/completed headless/native child SIDs excluded before parsing; parents preserved',
                          loads.call_count == 1 and _parse_agy_transcript.call_count == 1
                          and sum(b['tokens'] for b in dedup_daily if b['source'] == 'agy-main') == 11
                          and {e['session_id'] for e in _read_cache(cache_path).values()} == {'parent-main'}))

        # Each redirected component and special leaf must fail closed without chmod.
        security_sessions = os.path.join(td, 'transcript-security', 'sessions')
        security_brain = os.path.join(os.path.dirname(security_sessions), 'brain')
        safe_path = transcript_fixture(security_sessions, 'safe', [turn(3, out=2)])
        real_conv = os.path.dirname(os.path.dirname(os.path.dirname(safe_path)))
        for label, component in (('conversation', ''), ('system', '.system_generated'),
                                 ('logs', '.system_generated/logs'),
                                 ('leaf', '.system_generated/logs/transcript.jsonl')):
            bad_conv = os.path.join(security_brain, label)
            target = os.path.join(real_conv, component) if component else real_conv
            link = os.path.join(bad_conv, component) if component else bad_conv
            os.makedirs(os.path.dirname(link), exist_ok=True)
            os.symlink(target, link)
        fifo_path = os.path.join(security_brain, 'fifo', '.system_generated', 'logs', 'transcript.jsonl')
        os.makedirs(os.path.dirname(fifo_path))
        if fleet_compat.IS_WINDOWS:
            os.mkdir(fifo_path)
        else:
            os.mkfifo(fifo_path)
        linked_brain = os.path.join(td, 'linked-brain')
        os.symlink(security_brain, linked_brain)
        with patch('os.fchmod', side_effect=AssertionError('reader must not chmod'), create=True):
            secure = _scan_agy_main_sessions(security_sessions, skip_session_ids=set(),
                                             cur=now, budget=budget, prices=prices)
            no_links = _scan_agy_main_sessions(None, agy_brain_dir=linked_brain, skip_session_ids=set(),
                                               cur=now, budget=budget, prices=prices)
        tests.append(('symlinks at brain/conversation/system/logs/leaf and FIFOs rejected read-only',
                      len(secure) == 1 and secure[0]['tokens'] == 5 and secure[0]['turns'] == 1
                      and no_links == []))
        with patch.dict(os.environ, AGY_BRAIN_DIR=security_brain):
            tests.append(('explicit sessions override host AGY_BRAIN_DIR; explicit brain override still works',
                          _agy_brain_dir(parity_sessions) == parity_brain
                          and _agy_brain_dir(_DEFAULT_AGY_SESSIONS) == security_brain
                          and _agy_brain_dir(parity_sessions, security_brain) == security_brain))

        # Historical schedules: transcript and snapshot estimates use real timestamps.
        boundary = 1796112000
        rate_sessions = os.path.join(td, 'rate-parity', 'sessions')
        for family in ('carbon', 'argon'):
            transcript_fixture(rate_sessions, family, [
                turn(1_000_000, out=0, model='gemini-4-' + family,
                     ts=datetime.datetime.fromtimestamp(boundary + delta, datetime.timezone.utc).isoformat())
                for delta in (-1, 1)])
        rate_buckets = _scan_agy_main_sessions(rate_sessions, skip_session_ids=set(), cur=now,
                                               budget=budget, prices=prices)
        tests.append(('Carbon and Argon turns price at execution timestamps across schedule boundary',
                      math.isclose(sum(b['cost'] for b in rate_buckets), 12)))
        for ts, expected in ((boundary - 1, 2), (boundary + 1, 4)):
            cost, _ = _agy_snapshot_cost(budget, prices, {'in_total': 1_000_000, 'in_uncached': 1_000_000,
                                                         'cache_read': 0, 'cache_write': 0},
                                         'agy/gemini-4-carbon', 'agy', None, None, has_usage=True, at_ts=ts)
            row = dict(adapter='agy', pool='agy', model='gemini-4-carbon', ts=now,
                       started_at=ts, usage={'in_uncached': 1_000_000, 'out': 0})
            ledger = _ledger_buckets(row, budget=budget, prices=prices, cur=now, scope='all', source='agy')
            tests.append(('snapshot and ledger pricing honor historical at_ts ' + str(ts),
                          cost == expected and ledger[0]['cost'] == expected))
        daily_entries = [dict(date=dt.date().isoformat(), model='gemini-4-neon', pool='agy',
                              in_uncached=10, cache_read=2, cache_write=1, in_total=13,
                              out=3, tokens=16, turns=1) for dt in local_times]
        split_row = dict(adapter='agy', model='gemini-4-neon', pool='agy', ts=now,
                         usage={'in_uncached': 9999, 'out': 9999}, usage_by_day=daily_entries)
        split = _ledger_buckets(split_row, budget=budget, prices=prices, cur=now, scope='all', source='agy')
        invalid_split = _ledger_buckets(dict(split_row, usage_by_day=[dict(daily_entries[0], tokens=0)]),
                                        budget=budget, prices=prices, cur=now, scope='all', source='agy')
        tests.append(('validated ledger usage_by_day expands exact dates/models instead of run-start totals',
                      len(split) == 3 and {b['date'] for b in split} == set(parity_days)
                      and all(b['tokens'] == 16 and b['out'] == 3 and b['turns'] == 1 for b in split)
                      and len(invalid_split) == 1 and invalid_split[0]['tokens'] == 19998))

        # Round-1 audit regressions: alternate write counters, safe cache reads,
        # aggregate fallback, daily rate isolation and rejected pricing evidence.
        from io import BytesIO
        write_aliases = [
            dict(type='PLANNER_RESPONSE', model='gemini-4-neon', created_at=stamp,
                 input_tokens=10, output_tokens=2, **fields)
            for fields in (
                {'cache_write_tokens': 7},
                {'cache_creation_input_tokens': None, 'cache_creation_tokens': -1, 'cache_write_tokens': 7},
                {'cache_creation_input_tokens': 0, 'cache_creation_tokens': 99, 'cache_write_tokens': 99},
                {'cache_creation_tokens': 3, 'cache_write_tokens': 99},
                {'cache_write_tokens': True},
            )]
        write_buckets, complete = _parse_agy_transcript(
            BytesIO(('\n'.join(json.dumps(r) for r in write_aliases) + '\n').encode()), budget, prices)
        write_bucket = write_buckets[0]
        tests.append(('P1 main transcript cache_write_tokens fallback preserves precedence, valid zero and pricing',
                      complete and len(write_buckets) == 1 and write_bucket['cache_write'] == 17
                      and write_bucket['in_total'] == 67 and write_bucket['out'] == 10
                      and write_bucket['tokens'] == 77 and write_bucket['turns'] == 5
                      and math.isclose(write_bucket['cost'], (50 * 3 + 17 * 3 + 10 * 15) / 1e6)))

        safe_cache = os.path.join(td, 'audit-cache.json')
        with open(safe_cache, 'w', encoding='utf-8') as stream:
            json.dump({'files': {'sentinel': {'buckets': []}}}, stream)
        cache_link, cache_fifo = safe_cache + '.link', safe_cache + '.fifo'
        os.symlink(safe_cache, cache_link)
        if fleet_compat.IS_WINDOWS:
            os.mkdir(cache_fifo)
        else:
            os.mkfifo(cache_fifo)
        tests.append(('P1 cache reader accepts regular JSON but rejects symlinks, FIFOs and directories without blocking',
                      _read_cache(safe_cache) == {'sentinel': {'buckets': []}}
                      and _read_cache(cache_link) == {} and _read_cache(cache_fifo) == {}
                      and _read_cache(td) == {}))

        empty_daily = _ledger_buckets(dict(split_row, usage_by_day=[]), budget=budget, prices=prices,
                                       cur=now, scope='all', source='agy')
        no_daily = _ledger_buckets({k: v for k, v in split_row.items() if k != 'usage_by_day'},
                                    budget=budget, prices=prices, cur=now, scope='all', source='agy')
        tests.append(('P1 empty usage_by_day falls through to complete aggregate usage and cost',
                      empty_daily == no_daily and len(empty_daily) == 1
                      and empty_daily[0]['tokens'] == 19998 and empty_daily[0]['cost'] > 0))
        with patch.object(budget, 'load_runs', return_value=[dict(split_row, usage_by_day=[], exit_class='ok')]):
            empty_fleet = scan_fleet_history(budget, now=now, agy_scope='all')
            empty_all = scan_history(budget, roots={}, now=now, agy_scope='all', agy_sessions_dir=None)
        tests.append(('P1 empty daily splits retain runs in both fleet-only and all-CLI history',
                      empty_fleet == empty_all == no_daily))

        schedule_days = [dict(daily_entries[0], date=date, model='gemini-4-carbon',
                              in_uncached=1_000_000, cache_read=0, cache_write=0, in_total=1_000_000,
                              out=0, tokens=1_000_000) for date in ('2026-11-30', '2026-12-02')]
        carbon_start = datetime.datetime.fromisoformat('2026-11-30T10:00:00').timestamp()
        carbon_row = dict(split_row, model='gemini-4-carbon', started_at=carbon_start, ts=carbon_start,
                          usage_by_day=schedule_days)
        with patch.object(budget, 'price_usage', wraps=budget.price_usage) as price_calls:
            carbon_days = _ledger_buckets(carbon_row, budget=budget, prices=prices, cur=now,
                                          scope='all', source='agy')
        priced_dates = [_date(call.kwargs['at_ts'], now) for call in price_calls.call_args_list]
        tests.append(('P1 each daily split overrides parent started_at and uses its own scheduled Carbon rate',
                      [b['date'] for b in carbon_days] == ['2026-11-30', '2026-12-02']
                      and [b['cost'] for b in carbon_days] == [2, 4]
                      and priced_dates == ['2026-11-30', '2026-12-02']
                      and carbon_row['started_at'] == carbon_start))

        inconsistent_cases = (
            dict(in_total=100, cache_read=150, in_uncached=None, out=10),
            dict(in_total=100, cache_read=80, in_uncached=30, out=10),
            dict(in_total=100, cache_read=50, cache_write=30, in_uncached=30, out=10),
            dict(in_total=100, cache_read=100.5, out=10),
            dict(in_total=100, cache_read=0, in_uncached=100, out=10, invalid_counters=True),
        )
        for idx, inconsistent in enumerate(inconsistent_cases):
            bad_row = dict(adapter='agy', pool='agy', model='gemini-4-neon', ts=now, usage=inconsistent)
            with patch.object(budget, 'price_usage', wraps=budget.price_usage) as price_calls:
                bad_bucket = _ledger_buckets(bad_row, budget=budget, prices=prices,
                                             cur=now, scope='all', source='agy')[0]
            tests.append((f'P1 inconsistent/rejected ledger counters case {idx} never receive a synthetic catalog price',
                          not price_calls.called and bad_bucket.get('invalid_counters') is True
                          and bad_bucket['cost'] == 0))
            bad_row['usage_by_model'] = [dict(inconsistent, model='gemini-4-neon')]
            with patch.object(budget, 'price_usage', wraps=budget.price_usage) as price_calls:
                bad_model = _ledger_buckets(bad_row, budget=budget, prices=prices,
                                            cur=now, scope='all', source='agy')[0]
            tests.append((f'P1 mixed-model inconsistent counters case {idx} preserve invalid pricing provenance',
                          not price_calls.called and bad_model.get('invalid_counters') is True
                          and bad_model['cost'] == 0))
            for nested in (False, True):
                bad_entry = dict(model='gemini-4-neon', cost_api_eq=999)
                bad_entry.update({'usage': inconsistent} if nested else inconsistent)
                with patch.object(budget, 'price_usage', wraps=budget.price_usage) as price_calls:
                    rejected = _ledger_buckets(dict(bad_row, usage_by_model=[bad_entry]),
                                               budget=budget, prices=prices, cur=now, scope='all', source='agy')[0]
                tests.append((f'Round2 invalid mixed-model bucket {idx} nested={nested} cannot restore stored cost',
                              rejected['cost'] == 0 and rejected.get('invalid_counters') is True
                              and not price_calls.called))
        with patch.object(budget, 'price_usage', return_value=(123, None)) as price_calls:
            rejected_price = _priced(budget, prices, {'invalid_counters': True},
                                     'gemini-4-neon', 'agy', fallback=999)
        tests.append(('Round2 explicitly invalid usage bypasses both catalog and stored fallback price',
                      rejected_price == 0.0 and not price_calls.called))
        tests.append(('Round2 valid unknown usage can still fall back to its stored cost',
                      _priced(budget, prices, {'coverage': 'none'}, 'unknown', 'agy', fallback=1.25) == 1.25))
        valid_usage = dict(in_total=200, cache_read=150, out=10)
        valid_bucket = _ledger_buckets(dict(adapter='agy', pool='agy', model='gemini-4-neon', ts=now,
                                            usage=valid_usage), budget=budget, prices=prices,
                                       cur=now, scope='all', source='agy')[0]
        tests.append(('P1 consistent total-only usage still derives uncached input and catalog price',
                      valid_bucket['in_uncached'] == 50 and not valid_bucket.get('invalid_counters')
                      and math.isclose(valid_bucket['cost'], (50 * 3 + 150 * .15 + 10 * 15) / 1e6)))

        # Round-2 P1-3 part 1: telemetry_only=True rows with a non-native adapter
        # keep their marker, never merge into normal buckets, and stay separable.
        telemetry_rows = [
            dict(run_id='r_tel_normal', adapter='custom-adapter', pool='claude', model='claude-opus-5-5',
                 ts=now - 10, exit_class='ok', telemetry_only=False,
                 usage={'in_uncached': 100, 'cache_read': 0, 'cache_write': 0, 'out': 10, 'coverage': 'full'}),
            dict(run_id='r_tel_observed', adapter='custom-adapter', pool='claude', model='claude-opus-5-5',
                 ts=now - 10, exit_class='ok', telemetry_only=True,
                 usage={'in_uncached': 100, 'cache_read': 0, 'cache_write': 0, 'out': 10, 'coverage': 'full'}),
        ]
        with patch.object(budget, 'load_runs', return_value=telemetry_rows):
            tel_buckets = scan_fleet_history(budget, now=now, agy_scope='none')
            tel_by_flag = {b['telemetry_only']: b for b in tel_buckets}
        expected_tel_cost = budget.price_usage(telemetry_rows[0]['usage'], 'claude-opus-5-5', 'claude', prices=prices)[0]
        tests.append(('P1-3 telemetry_only non-native rows stay separate from normal routing-economics buckets',
                      len(tel_buckets) == 2
                      and tel_by_flag[False]['cost'] == expected_tel_cost
                      and tel_by_flag[False]['tokens'] == 110
                      and tel_by_flag[True]['cost'] == expected_tel_cost
                      and tel_by_flag[True]['tokens'] == 110))

        # HUD-independent live brain main-session summaries.
        summary_root = os.path.join(td, 'brain-summaries')
        summary_brain = os.path.join(summary_root, 'brain')
        iso_at = lambda ts: datetime.datetime.fromtimestamp(ts, datetime.timezone.utc).isoformat()

        def summary_fixture(cid, rows, mtime=now, raw_tail=b''):
            path = os.path.join(summary_brain, cid, '.system_generated', 'logs', 'transcript.jsonl')
            os.makedirs(os.path.dirname(path), exist_ok=True)
            payload = b''.join(
                (r if isinstance(r, bytes) else json.dumps(r).encode('utf-8')) + b'\n'
                for r in rows) + raw_tail
            with open(path, 'wb') as stream:
                stream.write(payload)
            os.utime(path, (mtime, mtime))
            return path

        live_transcript = summary_fixture('brain-live', [
            {'type': 'USER_INPUT', 'model': 'Ignore Non Turn Model', 'input_tokens': 999,
             'prompt': 'private prompt sentinel', 'created_at': iso_at(now - 110)},
            turn(30, 60, 10, out=5, model='Gemini 4 Neon (XHigh)', ts=iso_at(now - 100)),
            turn(10, 80, 0, out=7, model='', ts=iso_at(now - 50)),
            b'\xff\xfe\x80not-utf8-json',
            turn(20, 60, 0, out=8, model='Gemini 4 Neon (High)', ts=iso_at(now - 20)),
        ], raw_tail=b'{"type": "PLANNER_RESPONSE", "input_tokens": 9999')
        summary_fixture('brain-skip-me', [turn(50, out=1)], mtime=now - 1)
        summary_fixture('brain-stale', [turn(70, out=1)], mtime=now - 10 * 86400)
        summary_fixture('brain-aged', [turn(80, out=1)], mtime=now - 7200)
        summary_fixture('brain-newest', [turn(5, out=1, model='Claude Sonnet 5.5 (Medium)')], mtime=now - 0.25)
        summary_fixture('brain-single-turn', [turn(10, 5, out=2)], mtime=now - 2)

        # Conversation dir, intermediate dir and leaf symlinks all point at real data.
        outside_conv = os.path.join(td, 'outside-brain-conv')
        outside_logs = os.path.join(outside_conv, '.system_generated', 'logs')
        os.makedirs(outside_logs)
        with open(live_transcript, 'rb') as src, open(os.path.join(outside_logs, 'transcript.jsonl'), 'wb') as dst:
            dst.write(src.read())
        os.symlink(outside_conv, os.path.join(summary_brain, 'brain-linked-dir'))
        linked_sys = os.path.join(summary_brain, 'brain-sym-system')
        os.makedirs(linked_sys)
        os.symlink(os.path.join(summary_brain, 'brain-live', '.system_generated'),
                   os.path.join(linked_sys, '.system_generated'))
        linked_leaf_dir = os.path.join(summary_brain, 'brain-sym-leaf', '.system_generated', 'logs')
        os.makedirs(linked_leaf_dir)
        os.symlink(live_transcript, os.path.join(linked_leaf_dir, 'transcript.jsonl'))
        linked_root = os.path.join(td, 'brain-summary-link')
        os.symlink(summary_brain, linked_root)

        brain_summaries = scan_brain_main_session_summaries(
            summary_brain, skip_session_ids=('brain-skip-me',), cur=now,
            budget=budget, prices=prices, max_age_sec=3600)
        bs = brain_summaries.get('brain-live', {})
        expected_summary_keys = {
            'conversation_id', 'source', 'started_at', 'updated_at', 'raw_model', 'provider',
            'model', 'thinking', 'turns', 'step_count', 'usage_partial', 'usage', 'tokens',
            'warm_cache_hit_pct', 'cost_api_eq',
        }
        tests.append(('brain summaries parse multi-turn transcripts live without any HUD session files',
                      not os.path.exists(os.path.join(summary_root, 'sessions'))
                      and set(bs) == expected_summary_keys
                      and bs['conversation_id'] == 'brain-live' and bs['source'] == 'transcript'
                      and bs['turns'] == 3 and bs['step_count'] == 4
                      and bs['raw_model'] == 'Gemini 4 Neon (High)' and bs['model'] == 'agy/gemini-4-neon'
                      and bs['provider'] == 'agy' and bs['thinking'] == 'high'))
        tests.append(('brain summary usage, warm cache ratio and timestamps aggregate accurately',
                      bs['usage'] == dict(in_uncached=60, cache_read=200, cache_write=10, out=20,
                                          in_total=270, tokens=290)
                      and bs['tokens'] == 290 and math.isclose(bs['warm_cache_hit_pct'], 82.4)
                      and bs['started_at'] == now - 110 and bs['updated_at'] == now
                      and bs['cost_api_eq'] > 0
                      and 'private prompt sentinel' not in json.dumps(bs)))
        tests.append(('brain summaries honor skip_session_ids, max_age_sec and ignore all symlinks',
                      set(brain_summaries) == {'brain-live', 'brain-newest', 'brain-single-turn'}
                      and scan_brain_main_session_summaries(linked_root, cur=now) == {}
                      and scan_brain_main_session_summaries(None, cur=now) == {}))
        unpriced = scan_brain_main_session_summaries(
            summary_brain, skip_session_ids=('brain-skip-me',), cur=now, max_age_sec=3600)
        newest_only = scan_brain_main_session_summaries(
            summary_brain, skip_session_ids=('brain-live', 'brain-skip-me'),
            cur=now, max_age_sec=3600, limit=1)
        tests.append(('brain summaries default cost to 0.0, omit warm ratio before turn 2 and cap limit',
                      unpriced['brain-live']['cost_api_eq'] == 0.0
                      and unpriced['brain-single-turn']['warm_cache_hit_pct'] is None
                      and list(newest_only) == ['brain-newest']))

        summary_fixture('brain-empty', [], mtime=now - 1)
        summary_fixture('brain-garbage', [b'{broken', b'\xff\xfe', b'[]'], mtime=now - 1)
        summary_fixture('brain-empty-obj', [{}], mtime=now - 1)
        summary_fixture('brain-unexpected-obj', [{'unexpected': True}], mtime=now - 1)
        summary_fixture('brain-mixed-objs', [{}, {'unexpected': True}, turn(5, out=1)], mtime=now - 1)
        _BRAIN_SUMMARY_CACHE.clear()
        cached_pass1 = scan_brain_main_session_summaries(
            summary_brain, skip_session_ids=('brain-skip-me',), cur=now,
            budget=budget, prices=prices, max_age_sec=3600)
        with patch('json.loads', wraps=json.loads) as loads_spy:
            cached_pass2 = scan_brain_main_session_summaries(
                summary_brain, skip_session_ids=('brain-skip-me',), cur=now,
                budget=budget, prices=prices, max_age_sec=3600)
            hit_reused = loads_spy.call_count == 0
        tests.append(('brain summary cache reuses unchanged results with zero reparsing and skips empty files',
                      'brain-empty' not in cached_pass1 and 'brain-garbage' not in cached_pass1
                      and 'brain-live' in cached_pass1 and cached_pass1 == cached_pass2 and hit_reused))
        tests.append(('empty or unrecognized JSON objects yield no transcript summary activity',
                      'brain-empty-obj' not in cached_pass1 and 'brain-unexpected-obj' not in cached_pass1
                      and cached_pass1['brain-mixed-objs']['step_count'] == 1
                      and cached_pass1['brain-mixed-objs']['turns'] == 1
                      and bs.get('usage_partial') is False))
        single_path = summary_fixture('brain-single-turn', [
            turn(10, 5, out=2), turn(12, 3, out=4, ts=iso_at(now - 1))], mtime=now - 1)
        cached_mutated = scan_brain_main_session_summaries(
            summary_brain, skip_session_ids=('brain-skip-me',), cur=now,
            budget=budget, prices=prices, max_age_sec=3600)
        tests.append(('brain summary cache invalidates changed transcript stat identity',
                      single_path and cached_mutated['brain-single-turn']['turns'] == 2))

        bounded_brain = os.path.join(td, 'bounded-brain')
        huge_path = os.path.join(bounded_brain, 'huge', '.system_generated', 'logs', 'transcript.jsonl')
        os.makedirs(os.path.dirname(huge_path), exist_ok=True)
        big_rows = [
            turn(11, out=2, ts=iso_at(now - 30)),
            dict(turn(50000, out=500, ts=iso_at(now - 20)), pad='x' * 6000),
            turn(13, out=3, ts=iso_at(now - 10)),
        ]
        with open(huge_path, 'w', encoding='utf-8') as stream:
            for row in big_rows:
                stream.write(json.dumps(row) + '\n')
        with patch.dict(globals(), _BRAIN_SUMMARY_MAX_BYTES=1024):
            bounded = scan_brain_main_session_summaries(
                bounded_brain, cur=now, budget=budget, prices=prices)
        _BRAIN_SUMMARY_CACHE.clear()
        unpriced_first = scan_brain_main_session_summaries(
            summary_brain, skip_session_ids=('brain-skip-me',), cur=now, max_age_sec=3600)
        with patch('json.loads', wraps=json.loads) as unpriced_spy:
            unpriced_second = scan_brain_main_session_summaries(
                summary_brain, skip_session_ids=('brain-skip-me',), cur=now, max_age_sec=3600)
            unpriced_hit = unpriced_spy.call_count == 0
        tests.append(('unpriced brain summary polls also hit cache without mixing priced entries',
                      unpriced_hit and unpriced_first == unpriced_second
                      and all(v['cost_api_eq'] == 0.0 for v in unpriced_second.values())))
        _BRAIN_SUMMARY_CACHE.clear()
        tests.append(('oversized transcripts parse bounded head and tail without middle bloat',
                      bounded['huge']['turns'] == 2
                      and bounded['huge']['tokens'] == (11 + 2) + (13 + 3)
                      and bounded['huge'].get('usage_partial') is True))
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    failed = sum(not ok for _, ok in tests)
    print(f'Summary: {len(tests) - failed}/{len(tests)} passed')
    return int(bool(failed))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--self-test', action='store_true')
    parser.add_argument('--weeks', default=16)
    parser.add_argument('--metric', choices=METRICS, default='tokens')
    for name in ('provider', 'model', 'source'):
        parser.add_argument('--' + name)
    args = parser.parse_args()
    if args.self_test:
        return run_self_tests()
    payload = build_heatmap(weeks=args.weeks, metric=args.metric, provider=args.provider, model=args.model, source=args.source)
    print(json.dumps(payload, ensure_ascii=False, allow_nan=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
