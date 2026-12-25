#!/usr/bin/env python3
"""T130 read-only Main Orchestrator Scorecard & Multi-Agent Composition Quality.

Pure statistical aggregation over supplied main-conversation snapshots, worker
ledger runs, main outcomes, and workflow events. This module NEVER imports
``agent-routing.py``, NEVER writes ledger/outcome/config files, and NEVER mutates
its inputs. Main conversation ``cost_usd`` (lifetime snapshots) is never added
into workflow delegated cost. Attribution from ``model_history='snapshot_only'``
remains explicitly flagged as snapshot uncertainty.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import hashlib
import importlib.util
import json
import math
import os
import re
import sys
import time
from typing import Any, Collection, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

SCHEMA_VERSION = 1
DEFAULT_GAP_TAU_S = 600.0
WORKFLOW_ID_RE = re.compile(r'^wf_[A-Za-z0-9][A-Za-z0-9._-]{5,63}$')
MAIN_OUTCOME_LABELS = ('clean', 'drifted', 'stalled')
CONCLUSIVE_VERDICTS = ('accepted', 'changes_required', 'rejected')
CLOSURE_LABELS = ('accepted', 'abandoned', 'execution_failed', 'cancelled')
DELIVERED_EXIT_CLASSES = frozenset({'ok', 'ok_extended'})
CANCEL_EXIT_CLASSES = frozenset({'cancelled', 'canceled', 'killed'})
OPEN_EXIT_CLASSES = frozenset({'running', 'lost'})
THINKING_LEVELS = frozenset({'minimal', 'low', 'medium', 'high', 'xhigh', 'max'})
MODEL_THINKING_SUFFIX_RE = re.compile(
    r'(?:\s*\(\s*|-)(minimal|low|medium|high|xhigh|max)\s*\)?\s*$', re.IGNORECASE)
MIN_CLUSTER_EPISODES = 20
MIN_CLUSTER_CONVS = 10
MAX_ADEQUATE_CI_WIDTH = 0.20
MAX_CLUSTER_SHARE = 0.50
VALID_COMBO_TIERS = ('all', 'L1', 'L2', 'L3', 'L4', 'unknown')

# Utility is an independent factual dimension, never a Main rank/rubric input.
# Keep the legacy FPCR/FAS share limit unchanged; utility uses the stricter 25%.
DEFAULT_UTILITY_CONFIG = {
    'metric_version': 'v2', 't_scale_s': 600.0, 'c_scale_usd': 5.0,
    'q_r1': 1.00, 'q_r2': 0.85, 'q_r3': 0.70, 'q_r4_plus': 0.40, 'q_failed': 0.00,
    # Adjacent-round quality dominance permits 15% total discount, split 60:40.
    'alpha_time': 0.09, 'beta_cost': 0.06,
    'min_workflows': MIN_CLUSTER_EPISODES, 'min_convs': MIN_CLUSTER_CONVS,
    'max_conv_share': 0.25, 'min_closure_coverage': 0.90, 'max_ci_width_pts': 20.0,
}
DEFAULT_UTILITY_CONFIG_PUBLIC = dict(DEFAULT_UTILITY_CONFIG)
UTILITY_OUTCOMES = ('r1', 'r2', 'r3', 'r4_plus', 'failed', 'accepted_unknown_round', 'incomplete')
# Two-sided 95% Student-t critical values, indexed by df - 1 (not a normal CI).
_STUDENT_T_975 = (
    12.7062047364, 4.3026527297, 3.1824463053, 2.7764451052, 2.5705818356,
    2.4469118511, 2.3646242516, 2.3060041352, 2.2621571629, 2.2281388520,
    2.2009851601, 2.1788128297, 2.1603686565, 2.1447866879, 2.1314495456,
    2.1199052992, 2.1098155778, 2.1009220402, 2.0930240544, 2.0859634473,
    2.0796138447, 2.0738730679, 2.0686576104, 2.0638985616, 2.0595385528,
    2.0555294386, 2.0518305165, 2.0484071418, 2.0452296421, 2.0422724563,
)

_SIBLING_CACHE: Dict[str, Any] = {}


def _load_sibling(module_name: str, filename: str) -> Any:
    """Load a pure sibling module by file path without requiring sys.path edits."""
    if not re.fullmatch(r'[a-z0-9_]+', module_name) or 'routing' in module_name:
        raise ValueError(f'Disallowed sibling module: {module_name}')
    if module_name in _SIBLING_CACHE:
        return _SIBLING_CACHE[module_name]
    try:
        mod = importlib.import_module(module_name)
    except ImportError:
        mod = None
    if mod is None:
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), filename)
        spec = importlib.util.spec_from_file_location(module_name, path)
        if spec is None or spec.loader is None:
            raise ImportError(f'Cannot locate sibling {filename}')
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    _SIBLING_CACHE[module_name] = mod
    return mod


def _is_observation_only(row: Any) -> bool:
    try:
        return bool(_load_sibling('fleet_metrics', 'fleet_metrics.py').is_observation_only(row))
    except Exception:
        return isinstance(row, Mapping) and (row.get('adapter') == 'agy-native' or row.get('telemetry_only') is True)


# ---------------------------------------------------------------------------
# Numeric, exit, and model identity primitives
# ---------------------------------------------------------------------------

def _is_num(value: Any) -> bool:
    try:
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    except OverflowError:
        return False


def _num(value: Any) -> Optional[float]:
    return float(value) if _is_num(value) else None


def _round(value: Optional[float], digits: int = 4) -> Optional[float]:
    return round(float(value), digits) if value is not None else None


def _median(values: Sequence[float]) -> Optional[float]:
    ordered = sorted(float(v) for v in values)
    if not ordered:
        return None
    mid = len(ordered) // 2
    return ordered[mid] if len(ordered) % 2 else 0.5 * (ordered[mid - 1] + ordered[mid])


def _percentile(values: Sequence[float], q: float) -> Optional[float]:
    ordered = sorted(float(v) for v in values)
    if not ordered:
        return None
    pos = max(0.0, min(100.0, float(q))) / 100.0 * (len(ordered) - 1)
    lo, hi = math.floor(pos), math.ceil(pos)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo)


def _local_betacf(a: float, b: float, x: float) -> float:
    qab, qap, qam = a + b, a + 1.0, a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < 1e-300:
        d = 1e-300
    d = 1.0 / d
    h = d
    for m in range(1, 201):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        if abs(d) < 1e-300:
            d = 1e-300
        c = 1.0 + aa / c
        if abs(c) < 1e-300:
            c = 1e-300
        d = 1.0 / d
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        if abs(d) < 1e-300:
            d = 1e-300
        c = 1.0 + aa / c
        if abs(c) < 1e-300:
            c = 1e-300
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < 3e-14:
            break
    return h


def _local_betainc(a: float, b: float, x: float) -> float:
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    bt = math.exp(math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b)
                  + a * math.log(x) + b * math.log1p(-x))
    if x < (a + 1.0) / (a + b + 2.0):
        return bt * _local_betacf(a, b, x) / a
    return 1.0 - bt * _local_betacf(b, a, 1.0 - x) / b


def _local_beta_ppf(a: float, b: float, q: float) -> float:
    """Standalone regularized incomplete-beta quantile fallback."""
    if q <= 0.0:
        return 0.0
    if q >= 1.0:
        return 1.0
    lo, hi = 0.0, 1.0
    for _ in range(52):
        mid = 0.5 * (lo + hi)
        if _local_betainc(a, b, mid) < q:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def _beta_ppf(a: float, b: float, q: float) -> float:
    try:
        return float(_load_sibling('fleet_capability', 'fleet_capability.py').beta_ppf(a, b, q))
    except (ImportError, AttributeError):
        return _local_beta_ppf(a, b, q)


def _beta_11_summary(successes: int, trials: int) -> Dict[str, Optional[float]]:
    """Uniform Beta(1, 1) posterior mean and 95% equal-tail credible interval."""
    alpha, beta = 1.0 + successes, 1.0 + max(0, trials - successes)
    if trials <= 0:
        return {'posterior_mean': None, 'ci_low': None, 'ci_high': None}
    return {
        'posterior_mean': _round(alpha / (alpha + beta), 6),
        'ci_low': _round(_beta_ppf(alpha, beta, 0.025), 6),
        'ci_high': _round(_beta_ppf(alpha, beta, 0.975), 6),
    }


def _classify_exit(run: Mapping[str, Any]) -> str:
    try:
        return _load_sibling('fleet_metrics', 'fleet_metrics.py').classify_exit_kind(run)
    except (ImportError, AttributeError):
        ec = str(run.get('exit_class') or '')
        if ec in OPEN_EXIT_CLASSES or (not ec and run.get('ended_at') is None and run.get('exit_code') is None):
            return 'running'
        if ec in ('ok', 'ok_extended'):
            return 'ok'
        if ec in CANCEL_EXIT_CLASSES or ec == 'quota':
            return 'neutral'
        if ec:
            return 'hard_failure'
        code = run.get('exit_code')
        return 'ok' if code == 0 else ('hard_failure' if isinstance(code, int) else 'unknown')


def _norm_thinking(raw: Any) -> str:
    val = str(raw if raw is not None else '').strip().lower()
    return val if val in THINKING_LEVELS else 'unknown'


def _slugify_model(text: str) -> str:
    return re.sub(r'[^a-z0-9]+', '-', text.strip().lower()).strip('-')


_COMBO_MODEL_ALIASES = {
    'gemini-neon': 'gemini-4-neon',
    'gemini-carbon': 'gemini-4-carbon',
    'gemini-hydrogen': 'gemini-4-hydrogen',
    'orchestrator-neon': 'gemini-4-neon',
    'orchestrator-carbon': 'gemini-4-carbon',
    'orchestrator-hydrogen': 'gemini-4-hydrogen',
}
_GRAY_TEST_SUFFIXES = (
    'experimental', 'contributor', 'preview', 'tiered', 'canary',
    'latest', 'beta', 'alpha', 'exp',
)


def _normalize_combo_model_alias(bare: str) -> str:
    if not bare:
        return ''
    name = _slugify_model(str(bare))
    if 'orchestrator' in name:
        for family in ('neon', 'carbon', 'hydrogen'):
            if family in name:
                return f'gemini-4-{family}'
    if name in _COMBO_MODEL_ALIASES:
        return _COMBO_MODEL_ALIASES[name]
    for suffix in _GRAY_TEST_SUFFIXES:
        token = f'-{suffix}'
        if name.endswith(token):
            stem = name[:-len(token)]
            if '-' in stem and len(stem) >= 5:
                return _COMBO_MODEL_ALIASES.get(stem, stem)
            return name
    return name


def _split_model_thinking(raw_model: Any, raw_thinking: Any = None) -> Tuple[str, str]:
    """Return (bare_model_slug, thinking) from a model label and optional effort."""
    text = str(raw_model if raw_model is not None else '').strip()
    thinking = _norm_thinking(raw_thinking)
    if not text:
        return '', thinking
    base = text.split('/', 1)[1] if '/' in text else text
    match = MODEL_THINKING_SUFFIX_RE.search(base)
    if match:
        if thinking == 'unknown':
            thinking = match.group(1).lower()
        base = base[:match.start()].strip(' -()')
    return _slugify_model(base), thinking


def _infer_provider(model: Any, default: str = '') -> str:
    prov = str(default or '').strip().lower()
    if prov:
        return prov
    name = str(model or '').strip().lower()
    if '/' in name:
        return name.split('/', 1)[0]
    if 'orchestrator' in name and any(fam in name for fam in ('neon', 'carbon', 'hydrogen')):
        return 'agy'
    if any(tok in name for tok in ('claude', 'opus', 'sonnet', 'haiku')):
        return 'agy-3p'
    if any(tok in name for tok in ('gemini', 'agy', 'gpt', 'o3', 'o4')):
        return 'agy'
    return 'unknown' if not name else 'agy-3p'


def _canonical_model(provider: Any, model: Any, thinking: Any = None) -> Dict[str, str]:
    """Canonical display + provider-agnostic identity for one model/effort pair."""
    bare, think = _split_model_thinking(model, thinking)
    bare = _normalize_combo_model_alias(bare) if bare else bare
    prov = _infer_provider(model, provider if isinstance(provider, str) else '')
    if not bare or bare in ('unknown', 'main'):
        return {'provider': prov or 'unknown', 'model': 'unknown', 'bare': '', 'thinking': think}
    return {'provider': prov, 'model': bare, 'bare': bare, 'thinking': think}


def _execution_fact(run: Mapping[str, Any]) -> str:
    try:
        return str(_load_sibling('fleet_metrics', 'fleet_metrics.py').execution_fact(run))
    except Exception:
        ec = str(run.get('exit_class') or '')
        if ec == 'ok_extended':
            return 'ok_extended'
        kind = _classify_exit(run)
        return {'ok': 'ok', 'running': 'running', 'neutral': 'neutral'}.get(kind, 'unknown_exit')


def _delivered(run: Mapping[str, Any]) -> bool:
    return _execution_fact(run) in ('ok', 'ok_extended')


def _valid_round_value(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def _run_round(run: Mapping[str, Any]) -> int:
    value = run.get('workflow_round')
    return int(value) if _valid_round_value(value) else 1


def _authoritative_conversations(conv_map: Mapping[str, Any]) -> Dict[str, Any]:
    return {cid: c for cid, c in conv_map.items()
            if isinstance(c, Mapping) and c.get('id_source') == 'conversationId'}


def _executor_label(run: Mapping[str, Any]) -> str:
    """Prefer model_resolved over dispatched model; never Cartesian-expand pools."""
    resolved = str(run.get('model_resolved') or '').strip()
    dispatched = str(run.get('model') or '').strip()
    chosen = resolved or dispatched
    if not chosen:
        return 'unknown'
    bare, _ = _split_model_thinking(chosen)
    return _normalize_combo_model_alias(bare) if bare else 'unknown'


# ---------------------------------------------------------------------------
# Interval algebra: orchestrator gaps vs workflow occupied wall time
# ---------------------------------------------------------------------------

def _run_interval(run: Mapping[str, Any], *, allow_estimate: bool = False) -> Optional[Tuple[float, float]]:
    start, end = _num(run.get('started_at')), _num(run.get('ended_at'))
    if start is not None and end is not None and end >= start:
        return start, end
    if allow_estimate and start is not None:
        dur = _num(run.get('duration_s'))
        if dur is not None and dur >= 0.0:
            return start, start + dur
    return None


def _merge_intervals(intervals: Iterable[Tuple[float, float]]) -> List[Tuple[float, float]]:
    ordered = sorted((float(s), float(e)) for s, e in intervals if e >= s)
    merged: List[Tuple[float, float]] = []
    for start, end in ordered:
        if merged and start <= merged[-1][1]:
            if end > merged[-1][1]:
                merged[-1] = (merged[-1][0], end)
        else:
            merged.append((start, end))
    return merged


def _union_duration(intervals: Iterable[Tuple[float, float]]) -> float:
    return sum(end - start for start, end in _merge_intervals(intervals))


def _is_open_or_censored(run: Mapping[str, Any]) -> bool:
    ec = str(run.get('exit_class') or '')
    if ec in OPEN_EXIT_CLASSES:
        return True
    if run.get('ended_at') is None and run.get('interval_source') != 'estimated_duration':
        kind = _classify_exit(run)
        return kind == 'running' or (not ec and run.get('exit_code') is None)
    return False


def _compute_gap_metrics(linked_runs: Sequence[Mapping[str, Any]], gap_tau_s: float) -> Dict[str, Any]:
    """Sum short inter-child gaps over merged ledger intervals; censor open bridges."""
    completed: List[Tuple[float, float]] = []
    sum_dur = 0.0
    for run in linked_runs:
        if run.get('interval_source') != 'ledger_events':
            continue
        interval = _run_interval(run)
        if interval is not None:
            completed.append(interval)
            sum_dur += interval[1] - interval[0]
    merged = _merge_intervals(completed)
    occupied_s = sum(end - start for start, end in merged)
    parallelism = (sum_dur / occupied_s) if merged and occupied_s > 0.0 else None

    open_spans: List[Tuple[float, Optional[float]]] = []
    for run in linked_runs:
        if not _is_open_or_censored(run):
            continue
        start, end = _num(run.get('started_at')), _num(run.get('ended_at'))
        if start is not None:
            open_spans.append((start, end))
    estimated_spans: List[Tuple[float, float]] = []
    for run in linked_runs:
        if run.get('interval_source') == 'estimated_duration':
            est = _run_interval(run, allow_estimate=True)
            if est is not None:
                estimated_spans.append(est)

    gap_sum, measured_n, censored_n, excluded_n = 0.0, 0, 0, 0
    excluded_s = 0.0
    short_gaps: List[float] = []
    for (_, prev_end), (next_start, _) in zip(merged, merged[1:]):
        gap = next_start - prev_end
        if gap <= 0.0:
            continue
        if any(start <= next_start and (end is None or end >= prev_end)
               for start, end in open_spans):
            censored_n += 1
        elif any(start < next_start and end > prev_end for start, end in estimated_spans):
            censored_n += 1
        elif gap <= gap_tau_s:
            gap_sum += gap
            measured_n += 1
            short_gaps.append(gap)
        else:
            excluded_n += 1
            excluded_s += gap
    return {
        'orch_gap_s': _round(gap_sum, 4) if measured_n else None,
        '_short_gaps_s': short_gaps,
        'measured_gap_n': measured_n,
        'censored_gap_n': censored_n,
        'excluded_idle_n': excluded_n,
        'excluded_idle_s': _round(excluded_s, 4),
        'occupied_union_s': _round(occupied_s, 4) if merged else None,
        'parallelism_ratio': _round(parallelism, 4),
    }


# ---------------------------------------------------------------------------
# Main Orchestrator Scorecard
# ---------------------------------------------------------------------------

def _dedupe_conversations(conversations: Any) -> Tuple[Dict[str, Dict[str, Any]], int]:
    items = conversations.values() if isinstance(conversations, Mapping) else (conversations or [])
    best: Dict[str, Tuple[Tuple[float, float], Dict[str, Any]]] = {}
    total = 0
    for rec in items:
        if not isinstance(rec, Mapping):
            continue
        total += 1
        cid = str(rec.get('conversation_id') or '').strip()
        if not cid:
            continue
        upd = _num(rec.get('updated_at'))
        first = _num(rec.get('first_seen_at'))
        rank = (upd if upd is not None else (first if first is not None else 0.0),
                first if first is not None else 0.0)
        copied = dict(rec)
        copied['conversation_id'] = cid
        if cid not in best or rank > best[cid][0]:
            best[cid] = (rank, copied)
    return {cid: val for cid, (_, val) in best.items()}, max(0, total - len(best))


def _dedupe_runs(all_runs: Any) -> Tuple[Dict[str, Dict[str, Any]], List[Dict[str, Any]], int]:
    items = all_runs.values() if isinstance(all_runs, Mapping) else (all_runs or [])
    by_id: Dict[str, Dict[str, Any]] = {}
    anon: List[Dict[str, Any]] = []
    total = 0
    for rec in items:
        if not isinstance(rec, Mapping):
            continue
        total += 1
        rid = str(rec.get('run_id') or '').strip()
        if not rid:
            anon.append(dict(rec))
            continue
        prev = by_id.get(rid)
        if prev is None or (_num(rec.get('ended_at')) or 0.0) >= (_num(prev.get('ended_at')) or 0.0):
            by_id[rid] = dict(rec)
    return by_id, anon, max(0, total - len(by_id) - len(anon))


def _classify_attribution(conv: Mapping[str, Any], linked_runs: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    snap = _canonical_model(conv.get('provider'), conv.get('model'), conv.get('thinking'))
    explicit_bares: Dict[str, Dict[str, Any]] = {}
    explicit_thinks: set = set()
    for run in linked_runs:
        raw_model = run.get('orchestrator_model')
        raw_model = raw_model.strip() if isinstance(raw_model, str) else ''
        raw_think_raw = run.get('orchestrator_thinking')
        raw_think = raw_think_raw.strip() if isinstance(raw_think_raw, str) else ''
        if not raw_model and not raw_think:
            continue
        # (a) explicit thinking field, (b) suffix in model, (c) snapshot (applied later).
        bare, suffix_think = _split_model_thinking(raw_model, None)
        field_think = _norm_thinking(raw_think) if raw_think else 'unknown'
        dispatch_think = field_think if field_think != 'unknown' else suffix_think
        if bare:
            cand = _canonical_model('', raw_model, dispatch_think if dispatch_think != 'unknown' else None)
            if cand['bare']:
                explicit_bares[cand['bare']] = cand
        if dispatch_think != 'unknown':
            explicit_thinks.add(dispatch_think)
    has_explicit = bool(explicit_bares or explicit_thinks)
    if len(explicit_bares) > 1 or len(explicit_thinks) > 1:
        status = 'mixed_or_changed'
        chosen = {'provider': 'mixed', 'model': '(mixed_or_changed)', 'bare': '', 'thinking': 'mixed'}
    elif has_explicit:
        exp_bare = next(iter(explicit_bares)) if explicit_bares else ''
        exp_think = next(iter(explicit_thinks)) if explicit_thinks else 'unknown'
        model_conflict = bool(exp_bare and snap['bare'] and exp_bare != snap['bare'])
        think_conflict = (exp_think != 'unknown' and snap['thinking'] != 'unknown'
                          and exp_think != snap['thinking'])
        if model_conflict or think_conflict:
            status = 'mixed_or_changed'
            chosen = {'provider': 'mixed', 'model': '(mixed_or_changed)', 'bare': '', 'thinking': 'mixed'}
        else:
            cand = explicit_bares.get(exp_bare) if exp_bare else None
            status = 'dispatch_explicit'
            chosen = {
                'provider': snap['provider'] if (not exp_bare or exp_bare == snap['bare']) else (cand['provider'] if cand else snap['provider']),
                'model': snap['model'] if (not exp_bare or exp_bare == snap['bare']) else (cand['model'] if cand else snap['model']),
                'bare': exp_bare or snap['bare'],
                'thinking': exp_think if exp_think != 'unknown' else snap['thinking'],
            }
            if not chosen['bare']:
                chosen['model'] = 'unknown'
    elif snap['bare']:
        status = 'snapshot_latest'
        chosen = snap
    else:
        status = 'unknown'
        chosen = snap
    return {
        'attribution': status,
        'provider': chosen['provider'],
        'model': chosen['model'],
        'thinking': chosen['thinking'],
        'explicit_children_n': sum(1 for r in linked_runs if r.get('orchestrator_model') or r.get('orchestrator_thinking')),
        'snapshot_only': conv.get('model_history') == 'snapshot_only',
    }


def _outcome_state(conv: Mapping[str, Any], outcome: Any) -> str:
    if not isinstance(outcome, Mapping):
        return 'unrated'
    label = outcome.get('label')
    if label not in MAIN_OUTCOME_LABELS:
        return 'unrated'
    rated_through = _num(outcome.get('rated_through_updated_at'))
    if rated_through is None:
        rated_through = _num(outcome.get('ts'))
    updated = _num(conv.get('updated_at'))
    if rated_through is not None and updated is not None and updated > rated_through:
        return 'stale'
    return str(label)


def _valid_workflow_id(value: Any) -> bool:
    return isinstance(value, str) and bool(WORKFLOW_ID_RE.fullmatch(value))


def _conversation_ts(conv: Mapping[str, Any]) -> Optional[float]:
    upd = _num(conv.get('updated_at'))
    return upd if upd is not None else _num(conv.get('first_seen_at'))


def _matches_tier(tier: str, cohort: str, child_tiers: Sequence[str]) -> bool:
    if tier in ('', 'all', None):
        return True
    if tier in ('multi_agent', 'multi_agent_orchestrated'):
        return cohort == 'multi_agent_orchestrated'
    if tier in ('solo', 'solo_routine', 'unknown_scope'):
        return cohort in ('solo_routine', 'unknown_scope') if tier == 'solo' else cohort == tier
    if tier in ('L1', 'L2', 'L3', 'L4'):
        return tier in child_tiers
    raise ValueError(f'Unsupported tier filter: {tier}')


def _usage_cache_totals(usage: Any) -> Optional[Tuple[float, float]]:
    if not isinstance(usage, Mapping):
        return None
    total, read = _num(usage.get('in_total')), _num(usage.get('cache_read'))
    if total is not None and read is not None and total > 0.0 and 0.0 <= read <= total:
        return total, read
    return None


def build_main_scorecard(
    conversations: Any,
    all_runs: Any,
    main_outcomes: Optional[Mapping[str, Any]],
    *,
    days: float = 30,
    tier: str = 'all',
    now: Optional[float] = None,
    gap_tau_s: float = DEFAULT_GAP_TAU_S,
    workflow_events: Optional[Iterable[Mapping[str, Any]]] = None,
) -> Dict[str, Any]:
    """Aggregate distinct main conversations without child pseudoreplication."""
    cur = time.time() if now is None else _num(now)
    if cur is None:
        raise ValueError('now must be a finite epoch timestamp')
    days_val = _num(days)
    if days_val is None or days_val <= 0:
        raise ValueError('days must be positive')
    tau = _num(gap_tau_s)
    if tau is None or tau <= 0:
        raise ValueError('gap_tau_s must be positive')
    tier_norm = str(tier or 'all').strip()
    window_start = cur - days_val * 86400.0

    conv_map, dup_snaps = _dedupe_conversations(conversations)
    run_map, anon_runs, dup_runs = _dedupe_runs(all_runs)
    outcomes = main_outcomes if isinstance(main_outcomes, Mapping) else {}

    authoritative_ids = set(_authoritative_conversations(conv_map))
    fallback_ids = set(conv_map) - authoritative_ids
    ledger_starts = [ts for r in run_map.values() for ts in [_num(r.get('started_at')) or _num(r.get('ts'))]
                     if ts is not None and ts <= cur]
    ledger_start = min(ledger_starts) if ledger_starts else None

    children_by_conv: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    unlinked_runs_n = fallback_blocked_n = 0
    for rid, run in run_map.items():
        pcid = run.get('parent_conv_id')
        if not pcid or not isinstance(pcid, str):
            unlinked_runs_n += 1
        elif pcid in authoritative_ids:
            run.setdefault('run_id', rid)
            children_by_conv[pcid].append(run)
        else:
            unlinked_runs_n += 1
            if pcid in fallback_ids:
                fallback_blocked_n += 1

    utility_workflows: List[Dict[str, Any]] = []
    workflows_by_conv = (_main_workflows_by_conv(run_map.values(), workflow_events,
                                               window_start=window_start, cur=cur,
                                               utility_workflows=utility_workflows)
                         if workflow_events is not None else {})
    utility_baselines = _build_utility_baselines(utility_workflows)
    cohort_counts: Counter = Counter()
    attribution_counts: Counter = Counter()
    cost_scope_counts: Counter = Counter()
    classified: List[Dict[str, Any]] = []
    undated_n = out_of_window_n = 0

    for cid, conv in conv_map.items():
        linked = sorted(children_by_conv.get(cid, []),
                        key=lambda r: (_num(r.get('started_at')) or 0.0, str(r.get('run_id') or '')))
        conv_ts = _conversation_ts(conv)
        if linked:
            cohort = 'multi_agent_orchestrated'
        elif conv_ts is not None and ledger_start is not None and conv_ts >= ledger_start:
            cohort = 'solo_routine'
        else:
            cohort = 'unknown_scope'
        cohort_counts[cohort] += 1
        attr = _classify_attribution(conv, linked)
        attribution_counts[attr['attribution']] += 1
        child_tiers = sorted({str(r.get('complexity_tier')) for r in linked if r.get('complexity_tier')})

        if conv_ts is None:
            undated_n += 1
            continue
        if not (window_start <= conv_ts <= cur) or not _matches_tier(tier_norm, cohort, child_tiers):
            out_of_window_n += 1
            continue

        first_seen = _num(conv.get('first_seen_at'))
        cost_scope = 'lifetime_snapshot' if (first_seen is not None and first_seen < window_start) else 'in_window'
        cost_scope_counts[cost_scope] += 1
        gap_metrics = _compute_gap_metrics(linked, tau)
        child_n = len(linked)
        turns = _num(conv.get('turns'))
        known_turns = int(turns) if turns is not None and turns >= 1 and turns.is_integer() else None
        delegation = (child_n / known_turns) if (child_n > 0 and known_turns is not None) else None
        cache_pair = (_usage_cache_totals(conv.get('usage'))
                      if conv.get('warm_cache_hit_pct') is not None else None)
        rework_n = sum(
            1 for r in linked
            if r.get('retry_of') or str(r.get('exit_class') or '') in CANCEL_EXIT_CLASSES
            or r.get('outcome') == 'rework'
        )
        outcome_state = _outcome_state(conv, outcomes.get(cid))
        has_workflow = any(_valid_workflow_id(r.get('workflow_id')) and not r.get('workflow_meta_conflict')
                           for r in linked)
        workflows = workflows_by_conv.get(cid, []) if cid in authoritative_ids else []
        closed_workflows = [w for w in workflows if w['closure'] != 'incomplete']
        accepted_workflows = [w for w in closed_workflows if w['accepted']]
        acceptance_counts = {
            f'accept_{n}r_n': sum(w['convergence_rounds'] is not None and w['convergence_rounds'] <= n
                                 for w in accepted_workflows)
            for n in (1, 2, 3)
        }
        snap_canon = _canonical_model(conv.get('provider'), conv.get('model'), conv.get('thinking'))
        classified.append({
            'conversation_id': cid,
            'id_source': conv.get('id_source') or 'unknown',
            'date': conv.get('date'),
            'updated_at': conv_ts,
            'first_seen_at': first_seen,
            'cohort': cohort,
            'cost_scope': cost_scope,
            'cost_usd': _num(conv.get('cost_usd')),
            'turns': known_turns,
            'child_n': child_n,
            'child_ok_n': sum(r.get('exit_class') == 'ok' for r in linked),
            'child_terminal_n': sum(_execution_fact(r) not in ('running', 'unknown_exit', 'unknown') for r in linked),
            'workflows_n': len(workflows),
            'workflows_closed_n': len(closed_workflows),
            'workflows_accepted_n': len(accepted_workflows),
            **acceptance_counts,
            'delegation_intensity': _round(delegation),
            'worker_leverage': _round(delegation),
            'rework_cancel_n': rework_n,
            'rework_cancel_pct': _round(rework_n / child_n * 100.0, 2) if child_n else None,
            'rework_cancel_low_sample': child_n < 5,
            'warm_cache_hit_pct': _round(cache_pair[1] / cache_pair[0] * 100.0, 2) if cache_pair else None,
            '_cache_pair': cache_pair,
            '_workflows': workflows,
            '_linked_runs': linked,
            '_snapshot_key': (snap_canon['provider'], snap_canon['model'], snap_canon['thinking']) if snap_canon['bare'] else None,
            'outcome_state': outcome_state,
            'workflow_linked': has_workflow,
            'child_complexity_tiers': child_tiers,
            **attr,
            **gap_metrics,
        })

    classified.sort(key=lambda c: (-c['updated_at'], c['conversation_id']))
    return _assemble_main_scorecard(
        classified, cohort_counts, attribution_counts, cost_scope_counts,
        window_start=window_start, cur=cur, days=days_val, tier=tier_norm, gap_tau_s=tau,
        utility_baselines=utility_baselines,
        coverage_base={
            'input_conversations_n': len(conv_map),
            'duplicate_snapshots_n': dup_snaps,
            'authoritative_conversations_n': len(authoritative_ids),
            'filename_fallback_n': len(fallback_ids),
            'undated_conversations_n': undated_n,
            'out_of_window_conversations_n': out_of_window_n,
            'ledger_runs_n': len(run_map) + len(anon_runs),
            'duplicate_runs_n': dup_runs,
            'ledger_start_at': ledger_start,
            'linked_child_runs_n': sum(c['child_n'] for c in classified),
            'linked_child_runs_total_n': sum(len(v) for v in children_by_conv.values()),
            'unlinked_child_runs_n': unlinked_runs_n,
            'fallback_blocked_runs_n': fallback_blocked_n,
        },
    )


def _main_rubric(records: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    counts = Counter(r['outcome_state'] for r in records)
    rated_n = sum(counts[k] for k in MAIN_OUTCOME_LABELS)
    score_sum = counts['clean'] * 100 + counts['drifted'] * 50 + counts['stalled'] * 0
    unrated_list = [
        {
            'conversation_id': r['conversation_id'],
            'updated_at': r['updated_at'],
            'date': r['date'],
            'cohort': r['cohort'],
            'stale': r['outcome_state'] == 'stale',
            'reason': 'stale_after_resume' if r['outcome_state'] == 'stale' else 'unrated',
        }
        for r in sorted(records, key=lambda x: (-x['updated_at'], x['conversation_id']))
        if r['outcome_state'] in ('unrated', 'stale')
    ]
    return {
        'clean_n': counts['clean'],
        'drifted_n': counts['drifted'],
        'stalled_n': counts['stalled'],
        'rated_n': rated_n,
        'clean_pct': _round(counts['clean'] / rated_n * 100.0, 2) if rated_n else None,
        'avg_score_points': _round(score_sum / rated_n, 1) if rated_n else None,
        'stale_n': counts['stale'],
        'unrated_n': counts['unrated'],
        'unrated_conversations': unrated_list,
    }


def _main_bucket_row(
    key: Tuple[str, str, str], records: Sequence[Mapping[str, Any]],
    utility_baselines: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    sessions_n = len(records)
    orch = [r for r in records if r['cohort'] == 'multi_agent_orchestrated']
    solo_n = sum(1 for r in records if r['cohort'] == 'solo_routine')
    unknown_scope_n = sum(1 for r in records if r['cohort'] == 'unknown_scope')
    rubric = _main_rubric(records)
    priced = [r['cost_usd'] for r in records if r['cost_usd'] is not None]
    cache_pairs = [r['_cache_pair'] for r in records if r['_cache_pair'] is not None]
    in_sum = sum(p[0] for p in cache_pairs)
    read_sum = sum(p[1] for p in cache_pairs)
    child_sum = sum(r['child_n'] for r in orch)
    rework_n = sum(r['rework_cancel_n'] for r in orch)
    rework_cancel_pct = _round(rework_n / child_sum * 100.0, 2) if child_sum else None
    child_ok_n = sum(r.get('child_ok_n', 0) for r in orch)
    child_terminal_n = sum(r.get('child_terminal_n', 0) for r in orch)
    workflows_n = sum(r.get('workflows_n', 0) for r in records)
    workflows_closed_n = sum(r.get('workflows_closed_n', 0) for r in records)
    workflows_accepted_n = sum(r.get('workflows_accepted_n', 0) for r in records)
    acceptance_pcts = {
        f'accept_{n}r_pct': _round(sum(r.get(f'accept_{n}r_n', 0) for r in records)
                                 / workflows_closed_n * 100.0, 2) if workflows_closed_n else None
        for n in (1, 2, 3)
    }
    if workflows_closed_n:
        eng_completion_pct, eng_completion_source = acceptance_pcts['accept_3r_pct'], 'workflow_3r'
    else:
        eng_completion_pct, eng_completion_source = None, None
    child_no_rework_pct = _round(100.0 - rework_cancel_pct, 2) if rework_cancel_pct is not None else None
    leverages = [r['worker_leverage'] for r in orch if r['worker_leverage'] is not None]
    gaps = [r['orch_gap_s'] for r in orch if r['orch_gap_s'] is not None]
    transition_gaps = [g for r in orch for g in r.get('_short_gaps_s', [])]
    excluded_n = sum(r['excluded_idle_n'] for r in orch)
    excluded_s = sum(r['excluded_idle_s'] for r in orch)
    turns = [r['turns'] for r in records if r['turns'] is not None]
    pars = [r['parallelism_ratio'] for r in orch if r['parallelism_ratio'] is not None]
    low_sample = sessions_n < 5 or rubric['rated_n'] < 5
    return {
        'provider': key[0],
        'model': key[1],
        'thinking': key[2],
        'sessions_n': sessions_n,
        'orchestrated_n': len(orch),
        'solo_n': solo_n,
        'unknown_scope_n': unknown_scope_n,
        'orchestrated_pct': _round(len(orch) / sessions_n * 100.0, 2),
        'median_orch_gap_s': _round(_median(gaps)),
        'median_gap_per_transition_s': _round(_median(transition_gaps)),
        'p90_gap_per_transition_s': _round(_percentile(transition_gaps, 90)),
        'gap_transitions_n': len(transition_gaps),
        'excluded_idle_n': excluded_n,
        'excluded_idle_s': _round(excluded_s, 4),
        'median_turns_per_conv': _round(_median(turns)),
        'median_parallelism_ratio': _round(_median(pars)),
        'median_worker_leverage': _round(_median(leverages)),
        'median_child_runs_per_orchestrated_session': _round(_median([r['child_n'] for r in orch])),
        'child_runs_n': child_sum,
        'total_cost_usd': _round(sum(priced), 6) if priced else None,
        'cost_per_session_usd': _round(sum(priced) / len(priced), 4) if priced else None,
        'known_cost_usd': _round(sum(priced), 6),
        'priced_conversations_n': len(priced),
        'cost_complete': len(priced) == sessions_n,
        'warm_cache_hit_pct': _round(read_sum / in_sum * 100.0, 2) if in_sum > 0 else None,
        'cache_conversations_n': len(cache_pairs),
        'rework_cancel_n': child_sum,
        'rework_child_total_n': child_sum,
        'child_no_rework_pct': child_no_rework_pct,
        'reworked_child_n': rework_n,
        'rework_cancel_pct': rework_cancel_pct,
        'rework_cancel_low_sample': child_sum < 5,
        'workflows_n': workflows_n,
        'workflows_closed_n': workflows_closed_n,
        'workflows_accepted_n': workflows_accepted_n,
        **acceptance_pcts,
        'child_ok_rate_pct': _round(child_ok_n / child_terminal_n * 100.0, 2) if child_terminal_n else None,
        'eng_completion_pct': eng_completion_pct,
        'eng_completion_source': eng_completion_source,
        'workflow_linked_n': sum(1 for r in orch if r['workflow_linked']),
        'snapshot_only_n': sum(1 for r in records if r['snapshot_only']),
        'low_sample': low_sample,
        **_utility_row_fields([w for r in records for w in r.get('_workflows', [])],
                              utility_baselines),
        **rubric,
    }


def _engineering_row(
    key: Tuple[str, str, str],
    wfs: Sequence[Mapping[str, Any]],
    child_runs: Sequence[Mapping[str, Any]],
    *,
    explicit_workflows_n: int = 0,
    partial_explicit_workflows_n: int = 0,
    snapshot_fallback_workflows_n: int = 0,
    from_mixed_conversations_n: int = 0,
    explicit_child_runs_n: int = 0,
    snapshot_fallback_child_runs_n: int = 0,
    utility_baselines: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    closed = [w for w in wfs if w.get('closure') != 'incomplete']
    accepted = [w for w in closed if w.get('accepted')]
    accept_ns = {
        n: sum(1 for w in accepted if w.get('convergence_rounds') is not None and w['convergence_rounds'] <= n)
        for n in (1, 2, 3)
    }
    workflows_closed_n = len(closed)
    accept_pcts = {
        n: _round(accept_ns[n] / workflows_closed_n * 100.0, 2) if workflows_closed_n else None
        for n in (1, 2, 3)
    }
    child_runs_n = len(child_runs)
    child_terminal_n = sum(1 for r in child_runs if _execution_fact(r) not in ('running', 'unknown_exit', 'unknown'))
    child_ok_n = sum(1 for r in child_runs if r.get('exit_class') == 'ok')
    reworked_child_n = sum(
        1 for r in child_runs
        if r.get('retry_of') or str(r.get('exit_class') or '') in CANCEL_EXIT_CLASSES or r.get('outcome') == 'rework')
    rework_cancel_pct = _round(reworked_child_n / child_runs_n * 100.0, 2) if child_runs_n else None
    return {
        'provider': key[0],
        'model': key[1],
        'thinking': key[2],
        'workflows_n': len(wfs),
        'workflows_closed_n': workflows_closed_n,
        'workflows_accepted_n': len(accepted),
        'accept_1r_n': accept_ns[1],
        'accept_2r_n': accept_ns[2],
        'accept_3r_n': accept_ns[3],
        'accept_1r_pct': accept_pcts[1],
        'accept_2r_pct': accept_pcts[2],
        'accept_3r_pct': accept_pcts[3],
        'eng_completion_pct': accept_pcts[3],
        'eng_completion_source': 'workflow_3r' if workflows_closed_n else None,
        'workflow_conv_n': len({w.get('parent_conv_id') for w in wfs if w.get('parent_conv_id')}),
        'explicit_workflows_n': explicit_workflows_n,
        'partial_explicit_workflows_n': partial_explicit_workflows_n,
        'snapshot_fallback_workflows_n': snapshot_fallback_workflows_n,
        'from_mixed_conversations_n': from_mixed_conversations_n,
        'child_runs_n': child_runs_n,
        'child_terminal_n': child_terminal_n,
        'child_ok_n': child_ok_n,
        'child_ok_rate_pct': _round(child_ok_n / child_terminal_n * 100.0, 2) if child_terminal_n else None,
        'reworked_child_n': reworked_child_n,
        'rework_child_total_n': child_runs_n,
        'rework_cancel_pct': rework_cancel_pct,
        'child_no_rework_pct': _round(100.0 - rework_cancel_pct, 2) if rework_cancel_pct is not None else None,
        'explicit_child_runs_n': explicit_child_runs_n,
        'snapshot_fallback_child_runs_n': snapshot_fallback_child_runs_n,
        **_utility_row_fields(list(wfs), utility_baselines),
    }


def _build_engineering_attribution(
    records: Sequence[Mapping[str, Any]],
    utility_baselines: Optional[Mapping[str, Any]] = None,
) -> Tuple[List[Dict[str, Any]], Optional[Dict[str, Any]], Optional[Dict[str, Any]], int]:
    parent_by_id: Dict[str, Mapping[str, Any]] = {str(r.get('conversation_id')): r for r in records}
    eng_wfs: Dict[Tuple[str, str, str], List[Dict[str, Any]]] = defaultdict(list)
    eng_child: Dict[Tuple[str, str, str], List[Mapping[str, Any]]] = defaultdict(list)
    wf_meta: Dict[Tuple[str, str, str], Dict[str, int]] = defaultdict(lambda: {
        'explicit_workflows_n': 0, 'partial_explicit_workflows_n': 0,
        'snapshot_fallback_workflows_n': 0, 'from_mixed_conversations_n': 0})
    child_meta: Dict[Tuple[str, str, str], Dict[str, int]] = defaultdict(lambda: {
        'explicit_child_runs_n': 0, 'snapshot_fallback_child_runs_n': 0})
    # Ensure keys are registered even for workflow-only or child-only models.
    def _ensure(key: Tuple[str, str, str]) -> None:
        _ = eng_wfs[key]
        _ = eng_child[key]
        _ = wf_meta[key]
        _ = child_meta[key]

    mixed_wfs: List[Dict[str, Any]] = []
    unattributed_wfs: List[Dict[str, Any]] = []
    mixed_from_mixed_n = 0
    unattributed_from_mixed_n = 0

    for rec in records:
        for wf in rec.get('_workflows', []) or []:
            runs = wf.get('runs', []) or []
            explicit_keys: set = set()
            runs_with_model = 0
            for r in runs:
                om = r.get('orchestrator_model') if isinstance(r, Mapping) else None
                om_str = om.strip() if isinstance(om, str) else ''
                if not om_str:
                    continue
                canon = _canonical_model('', r.get('orchestrator_model'), r.get('orchestrator_thinking'))
                if not canon['bare']:
                    continue
                runs_with_model += 1
                explicit_keys.add((canon['provider'], canon['model'], canon['thinking']))
            missing_explicit_runs = len(runs) - runs_with_model
            parent_id = wf.get('parent_conv_id') or rec.get('conversation_id')
            parent = parent_by_id.get(str(parent_id)) if parent_id else None
            if parent is None:
                parent = rec
            if len(explicit_keys) == 1:
                key = next(iter(explicit_keys))
                _ensure(key)
                eng_wfs[key].append(wf)
                wf_meta[key]['explicit_workflows_n'] += 1
                if missing_explicit_runs > 0:
                    wf_meta[key]['partial_explicit_workflows_n'] += 1
                if parent.get('attribution') == 'mixed_or_changed':
                    wf_meta[key]['from_mixed_conversations_n'] += 1
            elif len(explicit_keys) > 1:
                mixed_wfs.append(wf)
                if parent.get('attribution') == 'mixed_or_changed':
                    mixed_from_mixed_n += 1
            else:
                snap_key = parent.get('_snapshot_key')
                if parent.get('attribution') != 'mixed_or_changed' and snap_key is not None:
                    key = (str(snap_key[0]), str(snap_key[1]), str(snap_key[2]))
                    _ensure(key)
                    eng_wfs[key].append(wf)
                    wf_meta[key]['snapshot_fallback_workflows_n'] += 1
                else:
                    unattributed_wfs.append(wf)
                    if parent.get('attribution') == 'mixed_or_changed':
                        unattributed_from_mixed_n += 1

    unattributed_child_runs_n = 0
    for rec in records:
        parent = rec
        for r in rec.get('_linked_runs', []) or []:
            if not isinstance(r, Mapping):
                continue
            om = r.get('orchestrator_model')
            om_str = om.strip() if isinstance(om, str) else ''
            canon = _canonical_model('', r.get('orchestrator_model'), r.get('orchestrator_thinking')) if om_str else None
            if om_str and canon is not None and canon['bare']:
                key = (canon['provider'], canon['model'], canon['thinking'])
                _ensure(key)
                eng_child[key].append(r)
                child_meta[key]['explicit_child_runs_n'] += 1
            else:
                snap_key = parent.get('_snapshot_key')
                if parent.get('attribution') != 'mixed_or_changed' and snap_key is not None:
                    key = (str(snap_key[0]), str(snap_key[1]), str(snap_key[2]))
                    _ensure(key)
                    eng_child[key].append(r)
                    child_meta[key]['snapshot_fallback_child_runs_n'] += 1
                else:
                    unattributed_child_runs_n += 1

    all_keys = {k for k in set(eng_wfs) | set(eng_child) if eng_wfs.get(k) or eng_child.get(k)}
    rows: List[Dict[str, Any]] = []
    for key in all_keys:
        rows.append(_engineering_row(
            key, eng_wfs.get(key, []), eng_child.get(key, []),
            explicit_workflows_n=wf_meta[key]['explicit_workflows_n'],
            partial_explicit_workflows_n=wf_meta[key]['partial_explicit_workflows_n'],
            snapshot_fallback_workflows_n=wf_meta[key]['snapshot_fallback_workflows_n'],
            from_mixed_conversations_n=wf_meta[key]['from_mixed_conversations_n'],
            explicit_child_runs_n=child_meta[key]['explicit_child_runs_n'],
            snapshot_fallback_child_runs_n=child_meta[key]['snapshot_fallback_child_runs_n'],
            utility_baselines=utility_baselines))
    rows.sort(key=lambda r: (-r['workflows_n'], -(r['engineering_utility']['eligible_n'] or 0),
                             r['provider'], r['model'], r['thinking']))
    mixed_row = None
    if mixed_wfs:
        mixed_row = _engineering_row(('mixed', '(mixed_workflow)', 'mixed'), mixed_wfs, [],
                                     from_mixed_conversations_n=mixed_from_mixed_n,
                                     utility_baselines=utility_baselines)
        mixed_row['excluded_from_single_model_comparison'] = True
    unattributed_row = None
    if unattributed_wfs:
        unattributed_row = _engineering_row(('unknown', '(unattributed)', 'unknown'), unattributed_wfs, [],
                                            from_mixed_conversations_n=unattributed_from_mixed_n,
                                            utility_baselines=utility_baselines)
        unattributed_row['excluded_from_single_model_comparison'] = True
    return rows, mixed_row, unattributed_row, unattributed_child_runs_n


def _assemble_main_scorecard(
    records: Sequence[Mapping[str, Any]],
    cohort_counts: Counter,
    attribution_counts: Counter,
    cost_scope_counts: Counter,
    *,
    window_start: float,
    cur: float,
    days: float,
    tier: str,
    gap_tau_s: float,
    coverage_base: Dict[str, Any],
    utility_baselines: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    single: Dict[Tuple[str, str, str], List[Mapping[str, Any]]] = defaultdict(list)
    mixed: List[Mapping[str, Any]] = []
    for rec in records:
        if rec['attribution'] == 'mixed_or_changed':
            mixed.append(rec)
        else:
            single[(rec['provider'], rec['model'], rec['thinking'])].append(rec)

    rows = [_main_bucket_row(k, v, utility_baselines) for k, v in single.items()]
    rows.sort(key=lambda r: (
        not r['low_sample'],
        r['clean_pct'] if r['clean_pct'] is not None else -1.0,
        r['sessions_n'],
        r['orchestrated_n'],
        r['model'],
    ), reverse=True)
    for idx, row in enumerate(rows, 1):
        row['rank'] = idx if not row['low_sample'] else None

    mixed_row = (_main_bucket_row(('mixed', '(mixed_or_changed)', 'mixed'), mixed, utility_baselines)
                 if mixed else None)
    if mixed_row is not None:
        mixed_row['rank'] = None
        mixed_row['excluded_from_single_model_comparison'] = True

    sessions_n = len(records)
    orch = [r for r in records if r['cohort'] == 'multi_agent_orchestrated']
    priced = [r['cost_usd'] for r in records if r['cost_usd'] is not None]
    leverages = [r['worker_leverage'] for r in orch if r['worker_leverage'] is not None]
    explicit_n = sum(1 for r in orch if r['attribution'] == 'dispatch_explicit')
    wf_n = sum(1 for r in orch if r['workflow_linked'])
    rubric = _main_rubric(records)
    kpis = {
        'sessions': sessions_n,
        'orchestrated_n': len(orch),
        'orchestrated_pct': _round(len(orch) / sessions_n * 100.0, 2) if sessions_n else None,
        'median_worker_leverage': _round(_median(leverages)),
        'median_child_runs_per_session': _round(_median([r['child_n'] for r in orch])),
        'total_cost_usd': _round(sum(priced), 6) if priced else None,
        'known_cost_usd': _round(sum(priced), 6),
        'cost_complete': len(priced) == sessions_n,
        'explicit_join_pct': _round(explicit_n / len(orch) * 100.0, 2) if orch else None,
        'workflow_coverage_pct': _round(wf_n / len(orch) * 100.0, 2) if orch else None,
    }
    public_records = [{k: v for k, v in r.items() if not k.startswith('_')} for r in records]
    eng_rows, mixed_wf_row, unattributed_wf_row, unattributed_child_n = _build_engineering_attribution(
        records, utility_baselines)
    return {
        'schema_version': SCHEMA_VERSION,
        'window': {'days': days, 'start': window_start, 'end': cur, 'tier': tier, 'gap_tau_s': gap_tau_s},
        'kpis': kpis,
        'model_leaderboard': rows,
        'engineering_leaderboard': eng_rows,
        'mixed_workflow': mixed_wf_row,
        'unattributed_workflows': unattributed_wf_row,
        'unattributed_child_runs_n': unattributed_child_n,
        'utility_config': {**DEFAULT_UTILITY_CONFIG_PUBLIC,
                           'baselines': utility_baselines if utility_baselines is not None
                           else _build_utility_baselines([])},
        'mixed_or_changed': mixed_row,
        'conversations': public_records,
        'rubric': rubric,
        'coverage': {
            **coverage_base,
            'in_window_conversations_n': sessions_n,
            'cohort_counts': dict(cohort_counts),
            'attribution_counts': dict(attribution_counts),
            'cost_scope_counts': dict(cost_scope_counts),
            'mixed_or_changed_n': len(mixed),
        },
    }


# ---------------------------------------------------------------------------
# Multi-Agent Composition Quality
# ---------------------------------------------------------------------------

def _run_stage(run: Mapping[str, Any]) -> str:
    stage = run.get('workflow_stage')
    if isinstance(stage, str) and stage:
        return stage
    return 'review' if run.get('role') == 'review' else 'execute'


def _is_initial_executor_run(run: Mapping[str, Any]) -> bool:
    return _run_stage(run) in ('execute', 'fix') and _run_round(run) == 1


def _workflow_executor_models(runs: Sequence[Mapping[str, Any]]) -> List[Mapping[str, Any]]:
    initial = [r for r in runs if _is_initial_executor_run(r)]
    delivered = [r for r in initial if _delivered(r)]
    return delivered or initial


def _composition_tuple(
    wf_runs: Sequence[Mapping[str, Any]],
    conv: Optional[Mapping[str, Any]],
    events: Sequence[Mapping[str, Any]],
    first_reviewer_run_id: Optional[str] = None,
) -> Tuple[str, str, str]:
    # Only an authoritative snapshot may supply the orchestrator; callers pass
    # conv=None for filename_fallback / non-authoritative parents.
    if conv is not None and conv.get('id_source') != 'conversationId':
        conv = None
    orch_labels = sorted({
        _canonical_model('', r.get('orchestrator_model'), r.get('orchestrator_thinking'))['bare']
        for r in wf_runs if r.get('orchestrator_model') or r.get('orchestrator_thinking')
    } - {''})
    if len(orch_labels) == 1:
        orch = orch_labels[0]
    elif len(orch_labels) > 1:
        orch = '(mixed_orchestrator)'
    elif conv is not None and conv.get('model'):
        orch = _canonical_model(conv.get('provider'), conv.get('model'), conv.get('thinking'))['model']
    else:
        orch = 'unknown'

    exec_models = sorted({_executor_label(r) for r in _workflow_executor_models(wf_runs)}) or ['no_executor']
    executor = ' + '.join(exec_models)

    preferred = next((r for r in wf_runs if first_reviewer_run_id and r.get('run_id') == first_reviewer_run_id), None)
    if preferred is not None:
        reviewer = _executor_label(preferred)
        return orch, executor, reviewer
    reviewers = sorted(
        (r for r in wf_runs if _run_stage(r) == 'review' or r.get('role') == 'review'),
        key=lambda r: (_run_round(r), _num(r.get('started_at')) or 0.0, str(r.get('run_id') or '')),
    )
    if reviewers:
        first_key = (_run_round(reviewers[0]), _num(reviewers[0].get('started_at')) or 0.0)
        tied = [r for r in reviewers
                if (_run_round(r), _num(r.get('started_at')) or 0.0) == first_key]
        reviewer = ' + '.join(sorted({_executor_label(r) for r in tied}))
    else:
        # No raw-event reviewer fallback: only validated verdicts (passed in
        # via first_reviewer_run_id from _replay_workflow) may attribute a reviewer.
        reviewer = 'no_reviewer'
    return orch, executor, reviewer


def _event_round(event: Mapping[str, Any]) -> Optional[int]:
    raw = event.get('round_num') if event.get('round_num') is not None else event.get('round')
    if raw is None:
        return 1
    return int(raw) if _valid_round_value(raw) else None


def _validate_verdict(event: Mapping[str, Any], members: Mapping[str, Mapping[str, Any]]) -> bool:
    rnd = _event_round(event)
    if rnd is None:
        return False
    if event.get('ts') is not None and _num(event['ts']) is None:
        return False
    rev_id = event.get('review_run_id')
    if rev_id is not None and rev_id != '':
        if not isinstance(rev_id, str) or rev_id not in members:
            return False
        rev = members[rev_id]
        if _run_stage(rev) != 'review' or _run_round(rev) != rnd:
            return False
    artifacts = event.get('artifact_run_ids')
    if artifacts is not None and not isinstance(artifacts, (list, tuple)):
        return False
    if artifacts:
        for aid in artifacts:
            if not isinstance(aid, str) or aid not in members:
                return False
            art = members[aid]
            if _run_stage(art) not in ('execute', 'fix', 'verify') or _run_round(art) > rnd:
                return False
    return True


def _workflow_run_groups(
    runs: Iterable[Mapping[str, Any]],
) -> Tuple[Dict[str, List[Mapping[str, Any]]], set]:
    """Shared explicit-workflow eligibility: corrupt or ambiguous attribution poisons the whole workflow."""
    by_wf: Dict[str, List[Mapping[str, Any]]] = defaultdict(list)
    poisoned = set()
    for run in runs:
        if not isinstance(run, Mapping) or _is_observation_only(run):
            continue
        conflict_ids = run.get('workflow_meta_conflict_ids')
        if isinstance(conflict_ids, (list, tuple)):
            poisoned.update(wid for wid in conflict_ids if _valid_workflow_id(wid))
        wid = run.get('workflow_id')
        if not _valid_workflow_id(wid):
            continue
        by_wf[wid].append(run)
        if (any(run.get(k) for k in ('workflow_meta_conflict', 'workflow_meta_corrupt', 'workflow_id_corrupt'))
                or (run.get('workflow_round') is not None and not _valid_round_value(run['workflow_round']))
                or (run.get('parent_conv_id') is not None and not isinstance(run['parent_conv_id'], str))
                or (run.get('depends_on') is not None and (not isinstance(run['depends_on'], list)
                    or not all(isinstance(d, str) for d in run['depends_on'])))
                or (run.get('workflow_stage') is not None and not isinstance(run['workflow_stage'], str))
                or (conflict_ids is not None and (not isinstance(conflict_ids, (list, tuple))
                    or any(not _valid_workflow_id(entry) for entry in conflict_ids)))):
            poisoned.add(wid)
    for wid, members in by_wf.items():
        parents = {r['parent_conv_id'] for r in members
                   if isinstance(r.get('parent_conv_id'), str) and r['parent_conv_id']}
        if len(parents) > 1:
            poisoned.add(wid)
    return by_wf, poisoned


def derive_combined_outcomes(
    runs: Iterable[Mapping[str, Any]],
    workflow_events: Iterable[Mapping[str, Any]],
    *, now: Optional[float] = None, summary_run_ids: Optional[Collection[str]] = None,
) -> Dict[str, Any]:
    """Read-only dual-track grading audit; never replaces ledger outcomes or scores.

    Explicit artifact coverage is exact, and negative evidence is sticky per run,
    not per workflow: a later fixer does not inherit an earlier run's rework.
    With no watermark, all supplied valid events are considered (including future ones).
    Always validate against complete ledger membership and return all runs in
    ``by_run``. ``summary_run_ids`` restricts only summary run counts/rates; its
    quarantine count covers verdicts in workflows containing those selected runs.
    """
    cur = _num(now) if now is not None else None
    if now is not None and cur is None:
        raise ValueError('now must be a finite epoch timestamp')
    runs = list(runs)
    by_id = {r['run_id']: r for r in runs if isinstance(r, Mapping)
             and isinstance(r.get('run_id'), str) and r['run_id'].strip()}
    grouped, poisoned = _workflow_run_groups(runs)
    members_by_wf = {wid: {r['run_id']: r for r in members
                          if isinstance(r.get('run_id'), str) and r['run_id'].strip()}
                     for wid, members in grouped.items()}
    selected_ids = set(by_id) if summary_run_ids is None else set(by_id).intersection(summary_run_ids)
    summary_workflows = {by_id[rid].get('workflow_id') for rid in selected_ids
                         if isinstance(by_id[rid].get('workflow_id'), str)}

    severity = {'accepted': 1, 'changes_required': 2, 'rejected': 3}
    verdict_by_run: Dict[str, str] = {}
    external = set()
    closes: Dict[str, Mapping[str, Any]] = {}
    quarantined = 0
    for event in workflow_events:
        if not isinstance(event, Mapping):
            continue
        ts = _num(event.get('ts'))
        if cur is not None and ts is not None and ts > cur:
            continue
        wid = event.get('workflow_id')
        if not isinstance(wid, str) or wid not in members_by_wf:
            continue
        members = members_by_wf[wid]
        if wid in poisoned or (event.get('ts') is not None and ts is None):
            if event.get('ev') == 'verdict' and wid in summary_workflows:
                quarantined += 1
            continue
        if event.get('ev') == 'close' and event.get('closure') in CLOSURE_LABELS:
            # Timestamp order; append order breaks ties, matching workflow replay.
            if wid not in closes or (ts or 0.0) >= (_num(closes[wid].get('ts')) or 0.0):
                closes[wid] = event
        elif event.get('ev') == 'verdict':
            if not _validate_verdict(event, members):
                quarantined += wid in summary_workflows
                continue
            label = event.get('verdict')
            if label not in CONCLUSIVE_VERDICTS:
                continue
            artifacts = event.get('artifact_run_ids')
            covered = artifacts if artifacts else (
                rid for rid, run in members.items()
                if _run_stage(run) in ('execute', 'fix', 'verify')
                and _run_round(run) <= _event_round(event))
            for rid in covered:
                if severity[label] > severity.get(verdict_by_run.get(rid), 0):
                    verdict_by_run[rid] = label
                if event.get('review_run_id') or event.get('source') in ('inspector', 'user'):
                    external.add(rid)

    by_run: Dict[str, Any] = {}
    labels = ('clean', 'rework', 'takeover', 'fail', 'unrated')
    claimed_counts = dict.fromkeys(labels, 0)
    combined_counts = dict.fromkeys(labels, 0)
    basis_counts: Counter = Counter()
    coding_n = review_n = reviewed_n = overclaim_n = reviewed_clean_n = stricter_n = both_n = 0
    for rid, run in by_id.items():
        raw_claim = run.get('outcome')
        claim = raw_claim.strip().lower() if isinstance(raw_claim, str) else None
        claim = claim if claim in labels[:-1] else None
        source = run.get('outcome_source') or None
        review = _run_stage(run) == 'review'
        verdict = verdict_by_run.get(rid)
        wid = run.get('workflow_id')
        failed = (isinstance(wid, str)
                  and closes.get(wid, {}).get('closure') in ('execution_failed', 'abandoned'))
        strict = (None if review else 'rework' if verdict in ('changes_required', 'rejected')
                  else 'clean' if verdict == 'accepted' else 'fail' if failed else None)
        if review:
            combined, basis = None, 'review_run'
        elif source == 'user' and claim is not None:
            combined, basis = claim, 'user_override'
        elif verdict is not None:
            reviewed_outcome = 'clean' if verdict == 'accepted' else 'rework'
            if claim in ('takeover', 'fail') or (verdict == 'accepted' and claim == 'rework'):
                combined, basis = claim, 'orchestrator_stricter'
            elif claim == reviewed_outcome:
                combined, basis = claim, 'reviewed_agreed'
            elif claim == 'clean':
                combined, basis = 'rework', 'reviewer_downgraded'
            else:
                combined, basis = reviewed_outcome, 'reviewer_only'
        elif failed and claim in (None, 'clean'):
            combined, basis = 'fail', 'workflow_failed'
        elif claim is not None:
            combined, basis = claim, 'auto_exit' if source == 'auto-exit' else 'orchestrator_only'
        else:
            combined, basis = None, 'unrated'
        by_run[rid] = {
            'outcome_claimed': claim, 'outcome_claimed_source': source,
            'is_review_run': review, 'reviewer_verdict': verdict,
            'has_external_reviewer': rid in external, 'outcome_derived_strict': strict,
            'outcome_combined': combined, 'outcome_basis': basis,
        }
        if rid not in selected_ids:
            continue
        claimed_counts[claim or 'unrated'] += 1
        combined_counts[combined or 'unrated'] += 1
        basis_counts[basis] += 1
        if review:
            review_n += 1
        else:
            coding_n += 1
            reviewed_n += verdict is not None
            if basis != 'user_override':
                overclaim_n += claim == 'clean' and verdict in ('changes_required', 'rejected')
                reviewed_clean_n += claim == 'clean' and verdict is not None
                stricter_n += basis == 'orchestrator_stricter'
                both_n += claim is not None and verdict is not None
    disagreement_n = overclaim_n + stricter_n
    return {'by_run': by_run, 'summary': {
        'total_runs': len(selected_ids), 'coding_runs_n': coding_n, 'review_runs_n': review_n,
        'reviewed_coding_n': reviewed_n, 'quarantined_verdicts_n': quarantined,
        'orchestrator_overclaim_n': overclaim_n, 'reviewed_claimed_clean_n': reviewed_clean_n,
        'orchestrator_overclaim_rate': round(overclaim_n / reviewed_clean_n, 4) if reviewed_clean_n else None,
        'orchestrator_stricter_n': stricter_n, 'disagreement_n': disagreement_n,
        'reviewed_both_n': both_n,
        'disagreement_rate': round(disagreement_n / both_n, 4) if both_n else None,
        'basis_counts': dict(basis_counts), 'claimed_counts': claimed_counts,
        'combined_counts': combined_counts,
    }}


def _workflow_window_events(
    runs: Sequence[Mapping[str, Any]], events: Sequence[Mapping[str, Any]],
    window_start: float, cur: float,
) -> Optional[List[Mapping[str, Any]]]:
    """Discard future events before applying the shared workflow overlap gate."""
    as_of_events = [e for e in events if e.get('ts') is None
                    or (_num(e.get('ts')) is not None and _num(e.get('ts')) <= cur)]
    timestamps = [ts for r in runs for ts in [_num(r.get('started_at')) or _num(r.get('ts'))] if ts is not None]
    timestamps += [_num(e.get('ts')) for e in as_of_events if _num(e.get('ts')) is not None]
    if not timestamps or max(timestamps) < window_start or min(timestamps) > cur:
        return None
    return as_of_events


def _main_workflows_by_conv(
    runs: Iterable[Mapping[str, Any]], workflow_events: Iterable[Mapping[str, Any]],
    *, window_start: float, cur: float,
    utility_workflows: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, List[Dict[str, Any]]]:
    """Replay explicit, unambiguous workflows; never promote inferred/native traces."""
    events_by_wf: Dict[str, List[Mapping[str, Any]]] = defaultdict(list)
    for event in workflow_events:
        if isinstance(event, Mapping) and _valid_workflow_id(event.get('workflow_id')):
            events_by_wf[event['workflow_id']].append(event)
    by_wf, poisoned = _workflow_run_groups(runs)
    result: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for wid, members in by_wf.items():
        parents = {r['parent_conv_id'] for r in members
                   if isinstance(r.get('parent_conv_id'), str) and r['parent_conv_id']}
        if wid not in poisoned and len(parents) <= 1:
            events = _workflow_window_events(members, events_by_wf[wid], window_start, cur)
            if events is not None:
                replay = _replay_workflow(wid, members, events)
                if utility_workflows is not None:
                    utility_workflows.append(replay)
                if parents:
                    result[next(iter(parents))].append(replay)
    return result


def _modal_complexity_tier(runs: Sequence[Mapping[str, Any]]) -> str:
    counts = Counter(r.get('complexity_tier') for r in runs
                     if r.get('complexity_tier') in ('L1', 'L2', 'L3', 'L4'))
    return max(counts, key=lambda tier: (counts[tier], tier), default='unknown')


def _utility_run_start(run: Mapping[str, Any]) -> Optional[float]:
    """Recover a start without mistaking a legacy terminal ts for intake time."""
    start = _num(run.get('started_at'))
    if start is not None:
        return start
    duration = _num(run.get('duration_s'))
    if duration is None or duration < 0.0:
        return None
    end = _num(run.get('ended_at'))
    if end is None:
        end = _num(run.get('ts'))
    return end - duration if end is not None else None


def _intake_complexity_tier(runs: Sequence[Mapping[str, Any]]) -> str:
    """Freeze the R1 intake cohort before inspecting tiers; never promote fixes."""
    round_one = [r for r in runs if _run_round(r) == 1 and _run_stage(r) != 'fix']
    initial = [r for r in round_one if _is_initial_executor_run(r)]
    candidates = [r for r in (initial or round_one)
                  if r.get('complexity_tier') in ('L1', 'L2', 'L3', 'L4')]

    def intake_key(run: Mapping[str, Any]) -> Tuple[float, str]:
        start = _num(run.get('started_at'))
        if start is None:
            start = _num(run.get('ts'))
        return (start if start is not None else 0.0, str(run.get('run_id') or ''))

    ordered = sorted(candidates, key=intake_key)
    if not ordered:
        return 'unknown'
    earliest = intake_key(ordered[0])[0]
    return max(r['complexity_tier'] for r in ordered if intake_key(r)[0] == earliest)


def _build_utility_baselines(workflows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    """Frozen global scales in the legacy tier schema; sample counts are descriptive."""
    baselines = {}
    for tier in ('L1', 'L2', 'L3', 'L4', 'unknown'):
        n = sum(1 for w in workflows if w.get('closure') in CLOSURE_LABELS
                and w.get('utility_outcome') in UTILITY_OUTCOMES[:5]
                and w.get('intake_complexity_tier') == tier
                and _num(w.get('elapsed_s')) is not None and w['elapsed_s'] > 0
                and w.get('cost_complete') is True
                and _num(w.get('total_cost_api_eq')) is not None and w['total_cost_api_eq'] > 0)
        baselines[tier] = {
            't_ref_s': 600.0, 'c_ref_usd': 5.0, 'source': 'frozen', 'sample_n': n,
        }
    return baselines


def _student_t_975(df: int) -> float:
    """95% two-sided critical value: table through df=30, then Cornish-Fisher."""
    if df <= 30:
        return _STUDENT_T_975[df - 1]
    z = 1.959963984540054
    return (z + (z**3 + z) / (4.0 * df)
            + (5.0 * z**5 + 16.0 * z**3 + 3.0 * z) / (96.0 * df**2)
            + (3.0 * z**7 + 19.0 * z**5 + 17.0 * z**3 - 15.0 * z) / (384.0 * df**3))


def _compute_engineering_utility(
    wfs: Sequence[Mapping[str, Any]], baselines: Mapping[str, Any],
    config: Mapping[str, Any] = DEFAULT_UTILITY_CONFIG,
) -> Dict[str, Any]:
    """Bounded v2 utility, independent of legacy baselines, with clustered uncertainty."""
    try:
        t_scale = float(config.get('t_scale_s', 600.0))
    except (TypeError, ValueError, OverflowError):
        t_scale = 600.0
    if not math.isfinite(t_scale) or t_scale <= 0:
        t_scale = 600.0
    try:
        c_scale = float(config.get('c_scale_usd', 5.0))
    except (TypeError, ValueError, OverflowError):
        c_scale = 5.0
    if not math.isfinite(c_scale) or c_scale <= 0:
        c_scale = 5.0
    # Each clustered episode carries score and raw, pre-clamp decomposition.
    per_conv: Dict[str, List[Tuple[float, float, float, float]]] = defaultdict(list)
    scores = []
    unclustered_n = 0
    round_counts = dict.fromkeys(UTILITY_OUTCOMES, 0)
    for w in wfs:
        outcome = w.get('utility_outcome', 'incomplete')
        if outcome in round_counts:
            round_counts[outcome] += 1
        elapsed, cost = _num(w.get('elapsed_s')), _num(w.get('total_cost_api_eq'))
        if (outcome not in UTILITY_OUTCOMES[:5] or elapsed is None or elapsed < 0
                or w.get('cost_complete') is not True or cost is None or cost < 0):
            continue
        t_val, c_val = max(0.0, elapsed), max(0.0, cost)
        outcome_pts = 100.0 * float(config[f'q_{outcome}'])
        time_deduct = outcome_pts * float(config['alpha_time']) * (t_val / (t_val + t_scale))
        cost_deduct = outcome_pts * float(config['beta_cost']) * (c_val / (c_val + c_scale))
        score = max(0.0, min(100.0, outcome_pts - time_deduct - cost_deduct))
        scores.append(score)
        if w.get('parent_conv_id'):
            per_conv[w['parent_conv_id']].append((score, outcome_pts, time_deduct, cost_deduct))
        else:
            unclustered_n += 1
    eligible_n, conv_n = len(scores), len(per_conv)
    conv_means = [sum(e[0] for e in v) / len(v) for v in per_conv.values()]
    cluster_mean = sum(conv_means) / conv_n if conv_n else None
    components = {
        name: _round(sum(sum(e[i] for e in v) / len(v) for v in per_conv.values()) / conv_n, 6)
        for i, name in enumerate(('outcome_pts', 'time_deduct_pts', 'cost_deduct_pts'), 1)
    } if conv_n else None
    ci_low = ci_high = ci_width = None
    if conv_n >= 2:
        df = conv_n - 1
        critical = _student_t_975(df)
        sample_variance = sum((v - cluster_mean) ** 2 for v in conv_means) / df
        margin = critical * math.sqrt(sample_variance / conv_n)
        ci_low, ci_high = max(0.0, cluster_mean - margin), min(100.0, cluster_mean + margin)
        ci_width = ci_high - ci_low
    total_n = len(wfs)
    closed_n = sum(w.get('closure') in CLOSURE_LABELS for w in wfs)
    closure_coverage = _round(closed_n / total_n * 100.0, 2) if total_n else None
    eligible_coverage = _round(eligible_n / total_n * 100.0, 2) if total_n else None
    max_share = max((len(v) for v in per_conv.values()), default=0) / eligible_n if eligible_n else 0.0
    if not eligible_n:
        gate = 'unavailable'
    elif eligible_n < config['min_workflows'] or conv_n < config['min_convs'] or unclustered_n:
        gate = 'insufficient_evidence'
    elif (max_share > config['max_conv_share']
          or (eligible_coverage is not None and eligible_coverage < config['min_closure_coverage'] * 100.0)
          or ci_width is None or ci_width > config['max_ci_width_pts']):
        gate = 'descriptive_only'
    else:
        gate = 'adequate'
    return {
        'metric_version': str(config.get('metric_version', 'v2')),
        'score': _round(cluster_mean, 6), 'components': components,
        'pooled_score': _round(sum(scores) / eligible_n, 6) if eligible_n else None,
        'ci_low': _round(ci_low, 6), 'ci_high': _round(ci_high, 6), 'ci_width': _round(ci_width, 6),
        'eligible_n': eligible_n, 'total_workflows_n': total_n, 'closed_n': closed_n,
        'conv_n': conv_n, 'unclustered_n': unclustered_n, 'max_conv_share': _round(max_share, 6),
        'closure_coverage_pct': closure_coverage, 'eligible_coverage_pct': eligible_coverage,
        'cost_complete_n': sum(w.get('cost_complete') is True for w in wfs),
        'excluded_unknown_round_n': round_counts['accepted_unknown_round'],
        'round_counts': round_counts, 'gate': gate,
    }


def _utility_row_fields(
    wfs: Sequence[Mapping[str, Any]], baselines: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Compact factual primitives for live client recomputation; no identifiers leak."""
    if baselines is None:
        baselines = _build_utility_baselines(wfs)
    ordered = sorted(wfs, key=lambda w: (_num(w.get('_utility_ts')) or 0.0,
                                         str(w.get('workflow_id') or '')), reverse=True)
    clusters: Dict[str, int] = {}
    episodes = []
    for w in ordered[:500]:
        cid = w.get('parent_conv_id')
        cluster = clusters.setdefault(cid, len(clusters)) if cid else None
        episodes.append({
            'c': cluster, 'o': w.get('utility_outcome', 'incomplete'),
            't': _round(w.get('elapsed_s'), 3), 'usd': _round(w.get('total_cost_api_eq'), 6),
            'cc': bool(w.get('cost_complete')), 'tier': w.get('intake_complexity_tier', 'unknown'),
        })
    return {'engineering_utility': _compute_engineering_utility(wfs, baselines),
            'utility_episodes': episodes, 'utility_episodes_truncated': len(wfs) > 500}


def _replay_workflow(
    wf_id: str,
    wf_runs: Sequence[Mapping[str, Any]],
    events: Sequence[Mapping[str, Any]],
) -> Dict[str, Any]:
    members: Dict[str, Mapping[str, Any]] = {}
    for r in wf_runs:
        rid = r.get('run_id')
        if isinstance(rid, str) and rid:
            members[rid] = r
    raw_verdicts = [e for e in events if e.get('ev') == 'verdict'
                    and e.get('verdict') in CONCLUSIVE_VERDICTS + ('inconclusive',)]
    verdicts = sorted(
        (e for e in raw_verdicts if _validate_verdict(e, members)),
        key=lambda e: (_event_round(e) or 1, _num(e.get('ts')) or 0.0),
    )
    quarantined_verdicts_n = len(raw_verdicts) - len(verdicts)
    closes = sorted((e for e in events if e.get('ev') == 'close' and e.get('closure') in CLOSURE_LABELS),
                    key=lambda e: _num(e.get('ts')) or 0.0)
    r1_conclusive = [e for e in verdicts if _event_round(e) == 1 and e.get('verdict') in CONCLUSIVE_VERDICTS]
    first_r1 = r1_conclusive[0]['verdict'] if r1_conclusive else None
    first_r1_event = r1_conclusive[0] if r1_conclusive else None
    first_reviewer_run_id = None
    reviewer_event = first_r1_event
    if reviewer_event is not None:
        cand_rev = reviewer_event.get('review_run_id')
        if isinstance(cand_rev, str) and cand_rev in members:
            first_reviewer_run_id = cand_rev
    accepted_verdicts = [e for e in verdicts if e.get('verdict') == 'accepted']
    accept_round = (_event_round(accepted_verdicts[0]) if accepted_verdicts else None)
    # Single terminal state machine: last closure is terminal and overrides verdicts.
    if closes:
        closure = closes[-1]['closure']
        is_accepted = closure == 'accepted'
    elif accepted_verdicts:
        closure = 'accepted'
        is_accepted = True
    else:
        closure = None
        is_accepted = False
    first_accept_idx = next((i for i, e in enumerate(verdicts) if e.get('verdict') == 'accepted'), None)
    pre_accept = verdicts[:first_accept_idx] if first_accept_idx is not None else verdicts
    negatives_before_accept = [e for e in pre_accept if e.get('verdict') in ('changes_required', 'rejected')]
    # ALL round-1 conclusive negatives disqualify first pass, even after an
    # earlier round-1 accepted (accepted -> changes_required -> accepted).
    r1_negatives = [e for e in r1_conclusive if e.get('verdict') in ('changes_required', 'rejected')]
    first_pass_disqualified = bool(negatives_before_accept or r1_negatives)
    negative_rounds = {_event_round(e) for e in negatives_before_accept}
    if r1_negatives:
        negative_rounds.add(1)
    if is_accepted and accept_round is not None:
        lower = 1 if not first_pass_disqualified else max(2, 1 + len(negative_rounds))
        convergence_rounds = max(accept_round, lower)
    else:
        # A close-only acceptance proves closure, not the round of convergence.
        convergence_rounds = None
    review_starts = [ts for r in wf_runs if _run_stage(r) == 'review'
                     for ts in [_num(r.get('started_at')) or _num(r.get('ts'))] if ts is not None]
    observed_rework = bool(negatives_before_accept or r1_negatives or any(
        _run_stage(r) in ('execute', 'fix')
        and (r.get('workflow_stage') == 'fix' or _run_round(r) > 1)
        and any(review_ts < ts for review_ts in review_starts)
        for r in wf_runs for ts in [_num(r.get('started_at')) or _num(r.get('ts'))] if ts is not None
    ))

    initial = [r for r in wf_runs if _is_initial_executor_run(r)]
    delivered = [r for r in initial if _delivered(r)]
    terminal_initial = [r for r in initial if _execution_fact(r) not in ('running', 'unknown_exit', 'unknown')]

    fpcr_eligible = bool(delivered and first_r1)
    fpcr_success = bool(fpcr_eligible and first_r1 == 'accepted' and not first_pass_disqualified and is_accepted)
    known_outcome = bool(terminal_initial and (closure is not None or r1_conclusive))
    has_retry_or_retry_link = any(r.get('retry_of') or _run_round(r) > 1 for r in wf_runs)
    all_initial_clean = bool(initial) and all(_delivered(r) for r in initial)
    fas_eligible = known_outcome
    fas_success = bool(
        fas_eligible and is_accepted and closure == 'accepted' and accept_round == 1
        and not first_pass_disqualified and not has_retry_or_retry_link and all_initial_clean
    )
    parent = next((r.get('parent_conv_id') for r in wf_runs
                   if isinstance(r.get('parent_conv_id'), str) and r.get('parent_conv_id')), None)
    known_costs = [cost for r in wf_runs for cost in [_num(r.get('cost_api_eq'))] if cost is not None]
    cost_complete = bool(wf_runs) and len(known_costs) == len(wf_runs)
    starts = [_utility_run_start(r) for r in wf_runs]
    all_starts_known = bool(wf_runs) and all(s is not None for s in starts)
    min_start = min(starts) if all_starts_known else None
    ends = []
    run_ends_complete = bool(wf_runs)
    for r, start in zip(wf_runs, starts):
        end = _num(r.get('ended_at'))
        duration = _num(r.get('duration_s'))
        if end is None and start is not None and duration is not None and duration >= 0.0:
            end = start + duration
        if end is None or start is None or end < start or min_start is None:
            run_ends_complete = False
        else:
            ends.append(end)
    ends.extend(ts for e in closes for ts in [_num(e.get('ts'))]
                if ts is not None and min_start is not None and ts >= min_start)
    # Score the same quantized primitives sent to clients. Missing endpoints are
    # unknown elapsed, not zero-time work or a span over only the known workers.
    elapsed_s = (_round(max(0.0, max(ends) - min_start), 3)
                 if min_start is not None and ends and run_ends_complete else None)
    if closure not in CLOSURE_LABELS:
        utility_outcome = 'incomplete'
    elif is_accepted and convergence_rounds is not None:
        utility_outcome = f'r{convergence_rounds}' if convergence_rounds <= 3 else 'r4_plus'
    elif is_accepted:
        utility_outcome = 'accepted_unknown_round'
    else:
        utility_outcome = 'failed'
    return {
        'workflow_id': wf_id,
        'parent_conv_id': parent,
        'runs': wf_runs,
        'complexity_mode': _modal_complexity_tier(wf_runs),
        'intake_complexity_tier': _intake_complexity_tier(wf_runs),
        'elapsed_s': elapsed_s,
        'wall_time_s': _union_duration(iv for r in wf_runs
                                     for iv in [_run_interval(r, allow_estimate=True)] if iv is not None),
        'cost_complete': cost_complete,
        'total_cost_api_eq': _round(sum(known_costs), 6) if cost_complete else None,
        'utility_outcome': utility_outcome,
        '_utility_ts': max([s for s in starts if s is not None] + ends, default=0.0),
        'known_cost_api_eq': sum(known_costs) if known_costs else None,
        'first_r1': first_r1,
        'first_reviewer_run_id': first_reviewer_run_id,
        'validated_verdicts': list(verdicts),
        'quarantined_verdicts_n': quarantined_verdicts_n,
        'fpcr_eligible': fpcr_eligible,
        'fpcr_success': fpcr_success,
        'fas_eligible': fas_eligible,
        'fas_success': fas_success,
        'closure': closure or 'incomplete',
        'accepted': bool(is_accepted),
        'convergence_rounds': convergence_rounds,
        'observed_rework': observed_rework,
    }


def _inferred_episodes(
    unlinked_candidates: Sequence[Mapping[str, Any]],
    conv_map: Mapping[str, Mapping[str, Any]],
    window_start: float,
    cur: float,
    complexity_tier: str = 'all',
) -> List[Dict[str, Any]]:
    by_conv: Dict[str, List[Mapping[str, Any]]] = defaultdict(list)
    authoritative = _authoritative_conversations(conv_map)
    for run in unlinked_candidates:
        pcid = run.get('parent_conv_id')
        if isinstance(pcid, str) and pcid in authoritative:
            by_conv[pcid].append(run)
    grouped: Dict[Tuple[str, str, str], List[Dict[str, Any]]] = defaultdict(list)
    for pcid, runs in by_conv.items():
        ordered = sorted(runs, key=lambda r: (_num(r.get('started_at')) or 0.0, str(r.get('run_id') or '')))
        episode: List[Mapping[str, Any]] = []
        for run in ordered:
            ts = _num(run.get('started_at')) or _num(run.get('ts'))
            if ts is None or not (window_start <= ts <= cur):
                continue
            if episode:
                prev_end = _num(episode[-1].get('ended_at'))
                if prev_end is None or ts - prev_end > DEFAULT_GAP_TAU_S:
                    if len(episode) >= 2:
                        grouped[_composition_tuple(episode, conv_map.get(pcid), [])].append(
                            _inferred_trace(pcid, episode))
                    episode = []
            episode.append(run)
        if len(episode) >= 2:
            grouped[_composition_tuple(episode, conv_map.get(pcid), [])].append(
                _inferred_trace(pcid, episode))
    rows = []
    for (orch, executor, reviewer), traces in sorted(grouped.items()):
        if complexity_tier != 'all':
            traces = [t for t in traces if _modal_complexity_tier(t['runs']) == complexity_tier]
        if not traces:
            continue
        complexity_counts = Counter(_modal_complexity_tier(t['runs']) for t in traces)
        complexity_mode = max(complexity_counts, key=lambda tier: (
            complexity_counts[tier], ('unknown', 'L1', 'L2', 'L3', 'L4').index(tier)))
        episode_costs = []
        for trace in traces:
            costs = [cost for r in trace['runs'] for cost in [_num(r.get('cost_api_eq'))] if cost is not None]
            if costs:
                episode_costs.append(sum(costs))
        all_runs = [r for t in traces for r in t['runs']]
        priced = [_num(r.get('cost_api_eq')) for r in all_runs]
        known = [p for p in priced if p is not None]
        rows.append({
            'orchestrator': orch,
            'initial_executor': executor,
            'first_reviewer': reviewer,
            'executors': [] if executor in ('*', 'no_executor') else sorted(set(executor.split(' + '))),
            'reviewers': [] if reviewer in ('*', 'no_reviewer') else sorted(set(reviewer.split(' + '))),
            'provenance': 'inferred_candidate',
            'scoring_weight': 0.0,
            'episodes_n': len(traces),
            'complexity_mode': complexity_mode,
            'known_cost_per_episode_usd': _round(_median(episode_costs), 6) if episode_costs
                else (_round(sum(known) / len(traces), 6) if known and traces else None),
            'conv_n': len({t['parent_conv_id'] for t in traces}),
            'known_cost_api_eq': _round(sum(known), 6),
            'complete_cost_api_eq': _round(sum(known), 6) if len(known) == len(priced) else None,
            'cost_complete': len(known) == len(priced),
            'wall_time_s': _round(sum(t['wall_time_s'] for t in traces), 4),
            'fpcr': None,
            'fas': None,
            'rounds': None,
            'traces': [{k: v for k, v in t.items() if k != 'runs'} for t in traces],
        })
    return rows


def _inferred_trace(pcid: str, episode: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    rids = [str(r.get('run_id') or '') for r in episode]
    digest = hashlib.sha1('|'.join(rids).encode('utf-8')).hexdigest()[:12]
    return {
        'trace_id': f'inferred_{digest}',
        'parent_conv_id': pcid,
        'run_ids': rids,
        'runs': list(episode),
        'wall_time_s': _round(_union_duration(
            iv for r in episode for iv in [_run_interval(r, allow_estimate=True)] if iv is not None), 4),
    }


def build_composition_leaderboard(
    conversations: Any,
    all_runs: Any,
    workflow_events: Any,
    *,
    days: float = 30,
    provenance: str = 'explicit',
    complexity_tier: str = 'all',
    slice_orch: Optional[Sequence[str]] = None,
    slice_exec: Optional[Sequence[str]] = None,
    slice_exec_mode: str = 'any',
    slice_rev: Optional[Sequence[str]] = None,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    """Evaluate explicit (orchestrator x executor x reviewer) workflow trios."""
    cur = time.time() if now is None else _num(now)
    if cur is None:
        raise ValueError('now must be a finite epoch timestamp')
    days_val = _num(days)
    if days_val is None or days_val <= 0:
        raise ValueError('days must be positive')
    prov = str(provenance or 'explicit').strip()
    if prov not in ('explicit', 'explicit_plus_inferred'):
        raise ValueError(f'Unsupported provenance mode: {prov}')
    tier_norm = str(complexity_tier).strip()
    if tier_norm not in VALID_COMBO_TIERS:
        raise ValueError(f'Unsupported complexity tier: {tier_norm}')
    orch_set = {s.strip() for s in (slice_orch or ()) if s.strip()}
    exec_set = {s.strip() for s in (slice_exec or ()) if s.strip()}
    rev_set = {s.strip() for s in (slice_rev or ()) if s.strip()}
    exec_mode = str(slice_exec_mode).strip()
    if exec_mode not in ('any', 'solo', 'exact'):
        raise ValueError(f'Unsupported slice executor mode: {exec_mode}')
    window_start = cur - days_val * 86400.0

    conv_map, _ = _dedupe_conversations(conversations)
    run_map, anon_runs, _ = _dedupe_runs(all_runs)
    # Observation-only native telemetry never enters composition scoring (v1).
    run_map = {rid: r for rid, r in run_map.items() if not _is_observation_only(r)}
    anon_runs = [r for r in anon_runs if not _is_observation_only(r)]
    events_by_wf: Dict[str, List[Mapping[str, Any]]] = defaultdict(list)
    orphan_events_n = 0
    for ev in workflow_events or []:
        if not isinstance(ev, Mapping):
            continue
        wf_id = ev.get('workflow_id')
        if _valid_workflow_id(wf_id):
            events_by_wf[wf_id].append(ev)
        else:
            orphan_events_n += 1

    corrupt_reasons: Counter = Counter()
    unlinked_candidates: List[Mapping[str, Any]] = []
    unlinked_public: List[Dict[str, Any]] = []
    authoritative_map = _authoritative_conversations(conv_map)
    # P1-2/P1-12: collect ALL poisoned workflow ids BEFORE grouping/filtering.
    poisoned: set = set()
    malformed_keys: set = set()
    candidate_by_wf: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    malformed_runs: List[Dict[str, Any]] = []
    corrupt_blank_runs: List[Dict[str, Any]] = []
    for rid, run in run_map.items():
        run.setdefault('run_id', rid)
        wf_raw = run.get('workflow_id')
        has_wf = wf_raw is not None and wf_raw != ''
        reasons: List[str] = []
        pcid = run.get('parent_conv_id')
        if pcid is not None and pcid != '' and not isinstance(pcid, str):
            reasons.append('malformed_parent_conv_id')
        if has_wf and not isinstance(wf_raw, str):
            reasons.append('malformed_workflow_id')
        if 'workflow_round' in run and run.get('workflow_round') is not None and not _valid_round_value(run.get('workflow_round')):
            reasons.append('corrupt_workflow_round')
        if 'depends_on' in run and run.get('depends_on') is not None:
            dep = run.get('depends_on')
            if not isinstance(dep, list) or not all(isinstance(d, str) for d in dep):
                reasons.append('malformed_depends_on')
        stage_raw = run.get('workflow_stage')
        if stage_raw is not None and stage_raw != '' and not isinstance(stage_raw, str):
            reasons.append('corrupt_workflow_type')
        if run.get('workflow_meta_conflict') is True:
            reasons.append('meta_conflict')
        if run.get('workflow_meta_corrupt') is True:
            reasons.append('meta_corrupt')
        if run.get('workflow_id_corrupt'):
            reasons.append('workflow_id_corrupt')
        conflict_ids = run.get('workflow_meta_conflict_ids')
        if conflict_ids is not None:
            if isinstance(conflict_ids, (list, tuple)):
                for entry in conflict_ids:
                    if _valid_workflow_id(entry):
                        poisoned.add(entry)
                    else:
                        reasons.append('meta_conflict')
            else:
                reasons.append('meta_conflict')
        if not has_wf:
            # Corrupt-id flags are checked BEFORE blank ids become ordinary unlinked.
            if run.get('workflow_meta_corrupt') or run.get('workflow_id_corrupt'):
                for reason in dict.fromkeys(reasons or ['meta_corrupt']):
                    corrupt_reasons[reason] += 1
                corrupt_blank_runs.append(run)
                continue
            if reasons:
                for reason in reasons:
                    corrupt_reasons[reason] += 1
            unlinked_candidates.append(run)
            continue
        if not _valid_workflow_id(wf_raw):
            corrupt_reasons['malformed_workflow_id'] += 1
            for reason in reasons:
                if reason != 'malformed_workflow_id':
                    corrupt_reasons[reason] += 1
            malformed_keys.add(wf_raw if isinstance(wf_raw, str) else repr(wf_raw))
            malformed_runs.append(run)
            unlinked_candidates.append(run)
            unlinked_public.append({'run_id': rid, 'reason': 'malformed_workflow_id'})
            continue
        wf_id = str(wf_raw)
        candidate_by_wf[wf_id].append(run)
        if reasons:
            poisoned.add(wf_id)
            for reason in reasons:
                corrupt_reasons[reason] += 1
    # Cross-conversation reuse poisons the workflow (checked on full grouping).
    for wf_id, runs in candidate_by_wf.items():
        parents_pre = {r.get('parent_conv_id') for r in runs
                       if isinstance(r.get('parent_conv_id'), str) and r.get('parent_conv_id')}
        if len(parents_pre) > 1:
            poisoned.add(wf_id)
            corrupt_reasons['cross_conversation'] += 1
    by_wf: Dict[str, List[Mapping[str, Any]]] = {}
    corrupt_run_ids: set = set()
    for wf_id, runs in candidate_by_wf.items():
        if wf_id in poisoned:
            for r in runs:
                corrupt_run_ids.add(str(r.get('run_id') or ''))
        else:
            by_wf[wf_id] = list(runs)
    corrupt_runs_n = len(corrupt_run_ids) + len(malformed_runs) + len(corrupt_blank_runs)
    corrupt_wfs_n = len(poisoned | malformed_keys)

    in_window: List[Dict[str, Any]] = []
    out_of_window_n = 0
    for wf_id, wf_runs in sorted(by_wf.items()):
        parents = {r.get('parent_conv_id') for r in wf_runs
                   if isinstance(r.get('parent_conv_id'), str) and r.get('parent_conv_id')}
        events = _workflow_window_events(wf_runs, events_by_wf.get(wf_id, []), window_start, cur)
        if events is None:
            out_of_window_n += 1
            continue
        replay = _replay_workflow(wf_id, wf_runs, events)
        parent_id = next(iter(parents)) if parents else None
        if parent_id is not None and parent_id in authoritative_map:
            replay['parent_conv'] = authoritative_map.get(parent_id)
        replay['trio'] = _composition_tuple(
            wf_runs, authoritative_map.get(parent_id) if parent_id else None,
            replay.get('validated_verdicts', []),
            replay.get('first_reviewer_run_id'))
        intervals = [iv for r in wf_runs for iv in [_run_interval(r, allow_estimate=True)] if iv is not None]
        replay['wall_time_s'] = _union_duration(intervals)
        in_window.append(replay)

    # Count reference samples before display-tier filtering; scales never adapt.
    utility_baselines = _build_utility_baselines(in_window)
    if tier_norm != 'all':
        in_window = [wf for wf in in_window if wf['complexity_mode'] == tier_norm]

    complete, incomplete = [], []
    excluded_no_reviewer_n = excluded_no_executor_n = 0
    for wf in in_window:
        no_executor = wf['trio'][1] == 'no_executor'
        no_reviewer = wf['trio'][2] == 'no_reviewer'
        excluded_no_executor_n += no_executor
        excluded_no_reviewer_n += no_reviewer
        (incomplete if no_executor or no_reviewer else complete).append(wf)

    trios: Dict[Tuple[str, str, str], List[Dict[str, Any]]] = defaultdict(list)
    for wf in complete:
        trios[wf['trio']].append(wf)
    rows, insufficient_rows = [], []
    for trio, wfs in trios.items():
        row = _composition_trio_row(trio, wfs, utility_baselines)
        (insufficient_rows if row['episodes_n'] < 3 else rows).append(row)
    sort_key = lambda r: (r['fpcr_ci_low'] if r['fpcr_ci_low'] is not None else -1.0,
                          r['fpcr'] if r['fpcr'] is not None else -1.0, r['episodes_n'])
    rows.sort(key=sort_key, reverse=True)
    insufficient_rows.sort(key=sort_key, reverse=True)
    rank_counter = 0
    for row in rows:
        if row.get('display_gate') == 'adequate':
            rank_counter += 1
            row['rank'] = rank_counter
        else:
            row['rank'] = None
    for row in insufficient_rows:
        row['rank'] = None

    inferred = _inferred_episodes(unlinked_candidates, conv_map, window_start, cur,
                                  complexity_tier=tier_norm) if prov == 'explicit_plus_inferred' else []

    # Additive completeness/censoring diagnostics over complete trios; never feeds scoring.
    closed_complete_n = sum(1 for w in complete if w['closure'] in CLOSURE_LABELS)
    unclosed_complete_n = len(complete) - closed_complete_n
    missing_r1_n = sum(1 for w in complete if w.get('first_r1') is None)
    round_transition_no_verdict_n = sum(
        1 for w in complete
        if w.get('first_r1') is None and any(_run_round(r) >= 2 for r in w.get('runs') or ()))
    # Manski-style FPCR bounds: missing R1 verdicts among delivered complete workflows
    # could all be failures (lower) or all be first-pass successes (upper).
    delivered_complete = [
        w for w in complete
        if any(_is_initial_executor_run(r) and _delivered(r) for r in w.get('runs') or ())]
    delivered_n = len(delivered_complete)
    eligible_n = sum(1 for w in delivered_complete if w.get('fpcr_eligible'))
    success_n = sum(1 for w in delivered_complete if w.get('fpcr_success'))
    missing_n = delivered_n - eligible_n
    fpcr_bounds = {
        'delivered_n': delivered_n,
        'eligible_n': eligible_n,
        'missing_n': missing_n,
        'observed': _round(success_n / eligible_n, 4) if eligible_n else None,
        'lower': _round(success_n / delivered_n, 4) if delivered_n else None,
        'upper': _round((success_n + missing_n) / delivered_n, 4) if delivered_n else None,
    }
    by_executor_map: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for wf in complete:
        for ex in sorted(set(wf['trio'][1].split(' + '))):
            if ex:
                by_executor_map[ex].append(wf)
    by_executor = []
    for ex, group_wfs in by_executor_map.items():
        marginal_row = _composition_trio_row(('*', ex, '*'), group_wfs, utility_baselines)
        marginal_row['solo_exec_n'] = sum(1 for w in group_wfs if ' + ' not in w['trio'][1])
        by_executor.append(marginal_row)
    by_reviewer_map: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for wf in complete:
        by_reviewer_map[wf['trio'][2]].append(wf)
    by_reviewer = [_composition_trio_row(('*', '*', reviewer), group_wfs, utility_baselines)
                   for reviewer, group_wfs in by_reviewer_map.items()]
    by_pair_map: Dict[Tuple[str, str], List[Dict[str, Any]]] = defaultdict(list)
    for wf in complete:
        by_pair_map[(wf['trio'][1], wf['trio'][2])].append(wf)
    by_pair = [_composition_trio_row(('*', executor, reviewer), group_wfs, utility_baselines)
               for (executor, reviewer), group_wfs in by_pair_map.items()]
    for marginal_list in (by_executor, by_reviewer, by_pair):
        marginal_list.sort(key=sort_key, reverse=True)
    marginals = {'by_executor': by_executor, 'by_reviewer': by_reviewer, 'by_pair': by_pair}
    # Pool before compacting: per-trio utility cluster ids are local to each row.
    # This also preserves the true episode median and server Beta FPCR interval.
    if complete:
        overall_row = _composition_trio_row(('*', '*', '*'), complete,
                                            utility_baselines=utility_baselines)
    else:
        overall_row = {
            'episodes_n': 0, 'conv_n': 0, 'fpcr': None,
            'fpcr_posterior_mean': None, 'fpcr_ci_low': None, 'fpcr_ci_high': None,
            'engineering_utility': None, 'wall_time_s_median': None,
            'known_cost_per_episode_usd': None, 'complexity_counts': {},
            'display_gate': 'insufficient_evidence',
        }
    executor_counts = [
        0 if wf['trio'][1] in ('*', 'no_executor', '') else len(set(wf['trio'][1].split(' + ')))
        for wf in complete]
    overall = {
        **overall_row, 'rank': None, 'matched_trios_n': len(rows) + len(insufficient_rows),
        'solo_exec_n': sum(n == 1 for n in executor_counts),
        'multi_exec_n': sum(n >= 2 for n in executor_counts),
        'inferred_matches_n': sum(row['episodes_n'] for row in inferred),
    }
    slice_fields = {}
    if orch_set or exec_set or rev_set or exec_mode != 'any':
        def members(label):
            return set() if label in ('*', 'no_executor', 'no_reviewer', '') else set(label.split(' + '))

        def matches(trio):
            orch, executor, reviewer = trio
            execs = members(executor)
            if orch_set and orch not in orch_set:
                return False
            if exec_mode == 'solo':
                if len(execs) != 1 or (exec_set and not execs & exec_set):
                    return False
            elif exec_mode == 'exact':
                if (exec_set and execs != exec_set) or (not exec_set and len(execs) < 2):
                    return False
            elif exec_set and not execs & exec_set:
                return False
            return not rev_set or bool(members(reviewer) & rev_set)

        matched_wfs = [wf for wf in complete if matches(wf['trio'])]
        inferred_matches_n = sum(
            row['episodes_n'] for row in inferred
            if matches((row['orchestrator'], row['initial_executor'], row['first_reviewer'])))
        slice_filter = {'orch': sorted(orch_set), 'exec': sorted(exec_set),
                        'exec_mode': exec_mode, 'rev': sorted(rev_set)}
        if matched_wfs:
            slice_trio = tuple(next(iter(values)) if len(values) == 1 else '*'
                               for values in (orch_set, exec_set, rev_set))
            # Use the full leaderboard's reference samples, never slice-local scales.
            slice_row = _composition_trio_row(slice_trio, matched_wfs, utility_baselines)
        else:
            slice_row = {
                'episodes_n': 0, 'conv_n': 0, 'fpcr': None,
                'fpcr_posterior_mean': None, 'fpcr_ci_low': None, 'fpcr_ci_high': None,
                'engineering_utility': None, 'wall_time_s_median': None,
                'known_cost_per_episode_usd': None, 'complexity_counts': {},
                'display_gate': 'insufficient_evidence',
            }
        slice_fields['slice'] = {
            **slice_row, 'rank': None, 'is_user_slice': True,
            'matched_trios_n': len({wf['trio'] for wf in matched_wfs}),
            'solo_exec_n': sum(len(members(wf['trio'][1])) == 1 for wf in matched_wfs),
            'multi_exec_n': sum(len(members(wf['trio'][1])) >= 2 for wf in matched_wfs),
            'inferred_matches_n': inferred_matches_n, 'filter': slice_filter,
        }
    return {
        **slice_fields,
        'schema_version': SCHEMA_VERSION,
        'window': {'days': days_val, 'start': window_start, 'end': cur, 'provenance': prov,
                   'complexity_tier': tier_norm},
        'rows': rows,
        'overall': overall,
        'marginals': marginals,
        'utility_config': {**DEFAULT_UTILITY_CONFIG_PUBLIC, 'baselines': utility_baselines},
        'insufficient_rows': insufficient_rows,
        'exploratory_inferred': inferred,
        'coverage': {
            'ledger_runs_n': len(run_map) + len(anon_runs),
            'explicit_workflows_n': len(by_wf) + corrupt_wfs_n,
            'in_window_workflows_n': len(in_window),
            'excluded_incomplete_workflows_n': len(incomplete),
            'excluded_no_reviewer_workflows_n': excluded_no_reviewer_n,
            'excluded_no_executor_workflows_n': excluded_no_executor_n,
            'out_of_window_workflows_n': out_of_window_n,
            'unlinked_runs_n': len(unlinked_candidates),
            'unlinked_runs': unlinked_public,
            'excluded_corrupt_n': corrupt_runs_n,
            'excluded_corrupt_runs_n': corrupt_runs_n,
            'excluded_corrupt_workflows_n': corrupt_wfs_n,
            'corrupt_reasons': dict(corrupt_reasons),
            'orphan_workflow_events_n': orphan_events_n,
            'provenance': prov,
            'inferred_candidate_traces_n': sum(r['episodes_n'] for r in inferred),
            'complete_workflows_n': len(complete),
            'closed_complete_workflows_n': closed_complete_n,
            'unclosed_complete_workflows_n': unclosed_complete_n,
            'unclosed_rate': _round(unclosed_complete_n / len(complete), 4) if complete else None,
            'missing_r1_verdict_n': missing_r1_n,
            'round_transition_without_verdict_n': round_transition_no_verdict_n,
            'fpcr_bounds': fpcr_bounds,
        },
    }


_THINKING_ORDER = {level: i for i, level in enumerate(
    ('minimal', 'low', 'medium', 'high', 'xhigh', 'max'))}


def _modal_thinking(values: Sequence[str]) -> str:
    counts = Counter(v for v in values if v in THINKING_LEVELS)
    if not counts:
        return 'unknown'
    return max(counts, key=lambda level: (counts[level], _THINKING_ORDER.get(level, -1)))


def _run_thinking(run: Mapping[str, Any], model_keys: Sequence[str],
                  thinking_keys: Sequence[str]) -> str:
    raw_thinking = next((run.get(k) for k in thinking_keys if run.get(k) is not None), None)
    model = next((run.get(k) for k in model_keys if run.get(k)), None)
    _, think = _split_model_thinking(model, raw_thinking)
    return think


def _workflow_orchestrator_thinking(w: Mapping[str, Any]) -> str:
    runs = [r for r in (w.get('runs') or []) if isinstance(r, Mapping)]
    modal = _modal_thinking([
        _run_thinking(r, ('orchestrator_model',), ('orchestrator_thinking',)) for r in runs])
    if modal != 'unknown':
        return modal
    for key in ('conv', 'conversation', 'parent_conv', 'orchestrator_conv'):
        conv_obj = w.get(key)
        if isinstance(conv_obj, Mapping):
            think = _run_thinking(conv_obj, ('model',), ('thinking',))
            if think != 'unknown':
                return think
    for key in ('orchestrator_thinking', 'thinking'):
        think = _norm_thinking(w.get(key))
        if think != 'unknown':
            return think
    return 'unknown'


def _workflow_executor_thinking(w: Mapping[str, Any],
                                executor_label: Optional[str] = None) -> str:
    runs = [r for r in (w.get('runs') or []) if isinstance(r, Mapping)]
    candidates = _workflow_executor_models(runs)
    if executor_label:
        candidates = [r for r in candidates if _executor_label(r) == executor_label]
    return _modal_thinking([
        _run_thinking(r, ('model_resolved', 'model'), ('thinking', 'executor_thinking'))
        for r in candidates])


def _workflow_reviewer_thinking(w: Mapping[str, Any]) -> str:
    runs = [r for r in (w.get('runs') or []) if isinstance(r, Mapping)]
    target = w.get('first_reviewer_run_id')
    preferred = next((r for r in runs if target and r.get('run_id') == target), None)
    if preferred is None:
        reviewers = sorted(
            (r for r in runs if _run_stage(r) == 'review' or r.get('role') == 'review'),
            key=lambda r: (_run_round(r), _num(r.get('started_at')) or 0.0, str(r.get('run_id') or '')))
        preferred = reviewers[0] if reviewers else None
    if preferred is None:
        return 'unknown'
    return _run_thinking(preferred, ('model_resolved', 'model'), ('thinking', 'reviewer_thinking'))


def _trio_thinking_fields(wfs: Sequence[Mapping[str, Any]],
                          trio: Optional[Tuple[str, str, str]] = None) -> Tuple[Dict[str, str], Dict[str, Dict[str, int]]]:
    executor_filter: Optional[str] = None
    if trio is not None and len(trio) == 3 and trio[1] != '*' and ' + ' not in trio[1]:
        executor_filter = trio[1]
    per_role: Dict[str, List[str]] = {'orchestrator': [], 'executor': [], 'reviewer': []}
    for w in wfs:
        if not isinstance(w, Mapping):
            continue
        per_role['orchestrator'].append(_workflow_orchestrator_thinking(w))
        per_role['executor'].append(_workflow_executor_thinking(w, executor_filter))
        per_role['reviewer'].append(_workflow_reviewer_thinking(w))
    counts: Dict[str, Dict[str, int]] = {}
    summary: Dict[str, str] = {}
    for role, values in per_role.items():
        counter = Counter(v for v in values if v in THINKING_LEVELS)
        counts[role] = {k: counter[k] for k in sorted(counter)}
        summary[role] = (next(iter(counts[role])) if len(counts[role]) == 1
                         else 'mixed' if len(counts[role]) > 1 else 'unknown')
    return summary, counts


def _composition_trio_row(
    trio: Tuple[str, str, str], wfs: Sequence[Mapping[str, Any]],
    utility_baselines: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    episodes_n = len(wfs)
    complexity_counts = Counter(w['complexity_mode'] for w in wfs)
    complexity_mode = max(complexity_counts, key=lambda tier: (
        complexity_counts[tier], ('unknown', 'L1', 'L2', 'L3', 'L4').index(tier)), default='unknown')
    episode_costs = [cost for w in wfs for cost in [_num(w.get('known_cost_api_eq'))] if cost is not None]
    conv_ids = [w['parent_conv_id'] for w in wfs if w['parent_conv_id']]
    conv_n = len(set(conv_ids))
    unclustered_n = episodes_n - len(conv_ids)
    fpcr_num = sum(1 for w in wfs if w['fpcr_success'])
    fpcr_den = sum(1 for w in wfs if w['fpcr_eligible'])
    fas_num = sum(1 for w in wfs if w['fas_success'])
    fas_den = sum(1 for w in wfs if w['fas_eligible'])
    fpcr_beta = _beta_11_summary(fpcr_num, fpcr_den)
    fas_beta = _beta_11_summary(fas_num, fas_den)

    closed_wfs = [w for w in wfs if w['closure'] in CLOSURE_LABELS]
    accepted_wfs = [w for w in wfs if w['accepted']]
    rounds = [w['convergence_rounds'] for w in accepted_wfs if w['convergence_rounds'] is not None]
    accepted_by_round = {k: sum(w['accepted'] and w['convergence_rounds'] is not None
                              and w['convergence_rounds'] <= k for w in closed_wfs) for k in (1, 2, 3)}
    observed_rework_n = sum(bool(w.get('observed_rework')) for w in wfs)
    closures = Counter(w['closure'] for w in wfs)
    rejected_n = sum(1 for w in wfs if w['closure'] != 'accepted' and not w['accepted']
                     and any(e == 'rejected' for e in [w.get('first_r1')]))
    all_runs = [r for w in wfs for r in w['runs']]
    priced = [_num(r.get('cost_api_eq')) for r in all_runs]
    known = [p for p in priced if p is not None]
    cost_complete = bool(all_runs) and len(known) == len(priced)
    known_cost = _round(sum(known), 6)

    eligible_wfs = [w for w in wfs if w['fpcr_eligible']]
    fpcr_conv_ids = [w['parent_conv_id'] for w in eligible_wfs if w['parent_conv_id']]
    fpcr_conv_n = len(set(fpcr_conv_ids))
    fpcr_conv_counts = Counter(fpcr_conv_ids)
    fpcr_max_share = (max(fpcr_conv_counts.values()) / len(eligible_wfs)) if fpcr_conv_counts else 0.0
    max_share = fpcr_max_share if eligible_wfs else 0.0
    per_conv_fpcr: Dict[str, List[int]] = defaultdict(list)
    for w in eligible_wfs:
        if w['parent_conv_id']:
            per_conv_fpcr[w['parent_conv_id']].append(1 if w['fpcr_success'] else 0)
    conv_rates = [sum(v) / len(v) for v in per_conv_fpcr.values()]
    cluster_fpcr = _round(sum(conv_rates) / len(conv_rates), 6) if conv_rates else None
    cluster_median_fpcr = _round(_median(conv_rates), 6) if conv_rates else None
    pooled_fpcr = _round(fpcr_num / fpcr_den, 6) if fpcr_den else None
    fpcr_unclustered_n = len(eligible_wfs) - len(fpcr_conv_ids)
    cluster_skew = bool(fpcr_max_share > MAX_CLUSTER_SHARE or fpcr_unclustered_n > 0
                        or (pooled_fpcr is not None and cluster_fpcr is not None
                            and abs(pooled_fpcr - cluster_fpcr) > 0.15))

    def metric_gate(eligible, successes, beta):
        denominator = len(eligible)
        if not denominator:
            return 'unavailable'
        per_conv = defaultdict(list)
        for w, success in zip(eligible, successes):
            if w['parent_conv_id']:
                per_conv[w['parent_conv_id']].append(int(success))
        clustered_n = sum(len(values) for values in per_conv.values())
        if (denominator < MIN_CLUSTER_EPISODES or len(per_conv) < MIN_CLUSTER_CONVS
                or clustered_n < denominator):
            return 'insufficient_evidence'
        pooled = sum(successes) / denominator
        cluster_mean = sum(sum(v) / len(v) for v in per_conv.values()) / len(per_conv)
        skew = (max(len(v) for v in per_conv.values()) / denominator > MAX_CLUSTER_SHARE
                or abs(pooled - cluster_mean) > 0.15)
        ci_width = beta['ci_high'] - beta['ci_low'] if beta['ci_low'] is not None else 1.0
        if skew or ci_width > MAX_ADEQUATE_CI_WIDTH or not cost_complete:
            return 'descriptive_only'
        return 'adequate'

    fas_wfs = [w for w in wfs if w['fas_eligible']]
    metric_gates = {
        'fpcr': metric_gate(eligible_wfs, [w['fpcr_success'] for w in eligible_wfs], fpcr_beta),
        'fas': metric_gate(fas_wfs, [w['fas_success'] for w in fas_wfs], fas_beta),
        'convergence': metric_gate(closed_wfs,
            [w['accepted'] and w['convergence_rounds'] is not None and w['convergence_rounds'] <= 3
             for w in closed_wfs], _beta_11_summary(accepted_by_round[3], len(closed_wfs))),
    }
    utility_fields = _utility_row_fields(wfs, utility_baselines)
    metric_gates['utility'] = utility_fields['engineering_utility']['gate']
    gate = metric_gates['fpcr']
    if fpcr_den == 0 and (fas_den > 0 or closed_wfs):
        gate = ('descriptive_only' if 'descriptive_only' in (metric_gates['fas'], metric_gates['convergence'])
                else 'insufficient_evidence')
    trio_thinking, trio_thinking_counts = _trio_thinking_fields(wfs, trio)

    return {
        'orchestrator': trio[0],
        'initial_executor': trio[1],
        'first_reviewer': trio[2],
        'executors': [] if trio[1] in ('*', 'no_executor') else sorted(set(trio[1].split(' + '))),
        'reviewers': [] if trio[2] in ('*', 'no_reviewer') else sorted(set(trio[2].split(' + '))),
        'trio': {'orchestrator': trio[0], 'initial_executor': trio[1], 'first_reviewer': trio[2]},
        'trio_thinking': trio_thinking,
        'trio_thinking_counts': trio_thinking_counts,
        'is_multi_executor': ' + ' in trio[1],
        'provenance': 'explicit',
        'episodes_n': episodes_n,
        'complexity_counts': dict(complexity_counts),
        'complexity_mode': complexity_mode,
        'known_cost_per_episode_usd': _round(_median(episode_costs), 6) if episode_costs
            else (_round(known_cost / episodes_n, 6) if known and episodes_n > 0 and known_cost is not None else None),
        'conv_n': conv_n,
        'fpcr_conv_n': fpcr_conv_n,
        'fpcr_unclustered_workflows_n': fpcr_unclustered_n,
        'unclustered_workflows_n': unclustered_n,
        'max_conv_share': _round(max_share, 4),
        'fpcr_max_conv_share': _round(fpcr_max_share, 4),
        'cluster_skew_warning': cluster_skew,
        'cluster_weighted_fpcr': cluster_fpcr,
        'cluster_median_fpcr': cluster_median_fpcr,
        'fpcr_numerator': fpcr_num,
        'fpcr_denominator': fpcr_den,
        'fpcr': pooled_fpcr,
        'fpcr_posterior_mean': fpcr_beta['posterior_mean'],
        'fpcr_ci_low': fpcr_beta['ci_low'],
        'fpcr_ci_high': fpcr_beta['ci_high'],
        'fas_numerator': fas_num,
        'fas_denominator': fas_den,
        'fas': _round(fas_num / fas_den, 6) if fas_den else None,
        'fas_posterior_mean': fas_beta['posterior_mean'],
        'fas_ci_low': fas_beta['ci_low'],
        'fas_ci_high': fas_beta['ci_high'],
        'accepted_n': len(accepted_wfs),
        'closed_n': len(closed_wfs),
        'observed_rework_n': observed_rework_n,
        'observed_rework_pct': _round(observed_rework_n / episodes_n * 100.0, 2) if episodes_n else None,
        'convergence_rounds_median': _round(_median(rounds), 4),
        'convergence_rounds_p90': _round(_percentile(rounds, 90), 4),
        'accept_1r_pct': _round(accepted_by_round[1] / len(closed_wfs) * 100.0, 2) if closed_wfs else None,
        'accept_2r_pct': _round(accepted_by_round[2] / len(closed_wfs) * 100.0, 2) if closed_wfs else None,
        'accept_3r_pct': _round(accepted_by_round[3] / len(closed_wfs) * 100.0, 2) if closed_wfs else None,
        'accept_1r_given_accepted_pct': _round(sum(r <= 1 for r in rounds) / len(rounds) * 100.0, 2) if rounds else None,
        'accept_2r_given_accepted_pct': _round(sum(r <= 2 for r in rounds) / len(rounds) * 100.0, 2) if rounds else None,
        'convergence_given_acceptance_3r_pct': _round(sum(r <= 3 for r in rounds) / len(rounds) * 100.0, 2) if rounds else None,
        'incomplete_n': closures['incomplete'],
        'abandoned_n': closures['abandoned'],
        'execution_failed_n': closures['execution_failed'],
        'cancelled_n': closures['cancelled'],
        'rejected_n': rejected_n,
        'priced_runs': len(known),
        'total_runs': len(all_runs),
        'cost_complete': cost_complete,
        'known_cost_api_eq': known_cost,
        'delegated_cost_api_eq': known_cost,
        'complete_cost_api_eq': known_cost if cost_complete else None,
        'wall_time_s': _round(sum(w['wall_time_s'] for w in wfs), 4),
        'wall_time_s_median': _round(_median([w['wall_time_s'] for w in wfs]), 4),
        'display_gate': gate,
        'metric_gates': metric_gates,
        **utility_fields,
    }


# ---------------------------------------------------------------------------
# IO bridge: read-only loader over injected or sibling modules
# ---------------------------------------------------------------------------

def build_main_insights_payload(
    budget_mod: Any = None,
    cli_history_mod: Any = None,
    *,
    days: float = 30,
    tier: str = 'all',
    provenance: str = 'explicit',
    complexity_tier: str = 'all',
    slice_orch: Optional[Sequence[str]] = None,
    slice_exec: Optional[Sequence[str]] = None,
    slice_exec_mode: str = 'any',
    slice_rev: Optional[Sequence[str]] = None,
    agy_sessions_dir: Optional[str] = None,
    now: Optional[float] = None,
    gap_tau_s: float = DEFAULT_GAP_TAU_S,
    main_conversations: Optional[Mapping[str, Any]] = None,
    worker_runs: Optional[Iterable[Mapping[str, Any]]] = None,
    main_outcomes: Optional[Mapping[str, Any]] = None,
    workflow_events: Optional[Iterable[Mapping[str, Any]]] = None,
) -> Dict[str, Any]:
    """Build the combined T130 payload from preloaded data or read-only loaders.

    Accepts both ``(budget_mod, cli_history_mod, ...)`` and the preloaded keyword
    contract used by ``agent-budget.aggregate_main_and_compositions``.
    """
    cur = time.time() if now is None else _num(now)
    if cur is None:
        raise ValueError('now must be a finite epoch timestamp')
    if worker_runs is None or main_outcomes is None or workflow_events is None:
        if budget_mod is None:
            budget_mod = _load_sibling('agent_budget', 'agent-budget.py')
    if worker_runs is None:
        worker_runs = budget_mod.load_runs(limit=None)
    if main_outcomes is None:
        main_outcomes = budget_mod.load_main_outcomes()
    if workflow_events is None:
        workflow_events = budget_mod.load_workflow_events()
    if main_conversations is None:
        if cli_history_mod is None:
            cli_history_mod = _load_sibling('cli_history', 'cli-history.py')
        scan_kwargs: Dict[str, Any] = {'budget_mod': budget_mod, 'now': cur}
        if agy_sessions_dir is not None:
            scan_kwargs['agy_sessions_dir'] = agy_sessions_dir
        main_conversations = cli_history_mod.scan_agy_main_conversations(**scan_kwargs)

    # Both scorecards consume these iterables; retain identical replay inputs.
    worker_runs = list(worker_runs.values()) if isinstance(worker_runs, Mapping) else list(worker_runs)
    workflow_events = list(workflow_events)
    main_card = build_main_scorecard(
        main_conversations, worker_runs, main_outcomes,
        days=days, tier=tier, now=cur, gap_tau_s=gap_tau_s, workflow_events=workflow_events)
    compositions = build_composition_leaderboard(
        main_conversations, worker_runs, workflow_events,
        days=days, provenance=provenance, complexity_tier=complexity_tier, now=cur,
        slice_orch=slice_orch, slice_exec=slice_exec,
        slice_exec_mode=slice_exec_mode, slice_rev=slice_rev)
    return {
        'schema_version': SCHEMA_VERSION,
        'generated_at': cur,
        'window': {'days': days, 'end': cur, 'tier': tier, 'provenance': provenance},
        'main': main_card,
        'compositions': compositions,
        'utility_config': compositions['utility_config'],
        # Keep full workflow membership for cross-window verdict validation. This
        # audit is deliberately ledger-wide, independent of scorecard windows.
        'grading_audit': derive_combined_outcomes(worker_runs, workflow_events, now=cur)['summary'],
    }


# ---------------------------------------------------------------------------
# Exhaustive offline self-tests
# ---------------------------------------------------------------------------

def _self_test() -> int:
    import ast
    import copy
    import inspect
    import tempfile
    from types import MappingProxyType, SimpleNamespace

    results: List[Tuple[str, bool, str]] = []

    def check(name: str, condition: Any, detail: str = '') -> None:
        results.append((name, bool(condition), detail))

    def legacy_metric_gates(row: Mapping[str, Any]) -> Dict[str, str]:
        # Additive utility must not change any existing metric's gate.
        return {k: v for k, v in row['metric_gates'].items() if k != 'utility'}

    now = 1_700_000_000.0
    day = 86400.0
    base = now - 2 * day

    def conv(cid: str, **kw: Any) -> Dict[str, Any]:
        rec = {
            'conversation_id': cid, 'id_source': 'conversationId',
            'provider': 'agy-3p', 'model': 'agy-3p/claude-sonnet-4-6', 'thinking': 'xhigh',
            'first_seen_at': base, 'updated_at': base + 3600, 'date': '2023-11-14',
            'turns': 4, 'usage': {'in_total': 1000, 'cache_read': 800, 'cache_write': 0, 'in_uncached': 200},
            'warm_cache_hit_pct': 80.0, 'cost_usd': 1.0, 'cost_source': 'reported',
            'model_history': 'snapshot_only',
        }
        rec.update(kw)
        return rec

    def run(rid: str, pcid: Optional[str] = 'c1', start: float = base, dur: float = 60.0, **kw: Any) -> Dict[str, Any]:
        rec = {
            'run_id': rid, 'parent_conv_id': pcid, 'started_at': start,
            'ended_at': start + dur if start is not None and dur is not None else None,
            'duration_s': dur, 'interval_source': 'ledger_events' if dur is not None else None,
            'exit_class': 'ok', 'exit_code': 0, 'model': 'exec-a', 'model_resolved': 'exec-a',
            'pool': 'p1', 'role': 'project-coding', 'cost_api_eq': 0.10, 'cost_cash': 0.0,
        }
        rec.update(kw)
        return rec

    def verdict(wf: str, rnd: int = 1, label: str = 'accepted', **kw: Any) -> Dict[str, Any]:
        return {'ev': 'verdict', 'workflow_id': wf, 'round_num': rnd, 'verdict': label,
                'review_run_id': '', 'artifact_run_ids': [], 'source': 'inspector',
                'ts': base + rnd * 100, **kw}

    def close(wf: str, closure: str = 'accepted', ts: float = base + 500) -> Dict[str, Any]:
        return {'ev': 'close', 'workflow_id': wf, 'closure': closure, 'source': 'orchestrator', 'ts': ts}

    # 1. Snapshot dedupe & distinct-conversation counting (no pseudoreplication).
    dup_snaps = [conv('c1', updated_at=base), conv('c1', updated_at=base + 500)]
    fanout = [run(f'r{i}', start=base + i * 100) for i in range(6)]
    card = build_main_scorecard(dup_snaps, fanout, {}, now=now)
    row = card['model_leaderboard'][0]
    check('snapshot dedupe keeps latest record', card['coverage']['duplicate_snapshots_n'] == 1
          and card['conversations'][0]['updated_at'] == base + 500)
    check('child fan-out never pseudoreplicates orchestrator sessions',
          row['sessions_n'] == 1 and row['orchestrated_n'] == 1 and row['child_runs_n'] == 6)
    check('warm cache hit uses pooled valid counters', row['warm_cache_hit_pct'] == 80.0)
    check('leaderboard exposes per-transition gap stats, median turns, and rework denominator',
          row['gap_transitions_n'] == 5 and row['median_gap_per_transition_s'] == 40.0
          and row['p90_gap_per_transition_s'] == 40.0 and row['excluded_idle_n'] == 0
          and row['excluded_idle_s'] == 0.0 and row['median_turns_per_conv'] == 4.0
          and row['rework_cancel_n'] == 6 and row['reworked_child_n'] == 0
          and row['rework_cancel_low_sample'] is False and '_short_gaps_s' not in card['conversations'][0])
    check('standalone Beta quantile fallback matches analytic Beta(1,1) and Beta(2,1)',
          all(abs(_local_beta_ppf(1, 1, q) - q) < 1e-12 for q in (0.025, 0.5, 0.975))
          and all(abs(_local_beta_ppf(2, 1, q) - math.sqrt(q)) < 1e-12 for q in (0.025, 0.5, 0.975)))

    # 2. Attribution: snapshot_latest, dispatch_explicit, mixed model & effort exclusion.
    attr_convs = [
        conv('c_snap'),
        conv('c_exp', updated_at=base + 10),
        conv('c_mix', updated_at=base + 20),
        conv('c_think', updated_at=base + 30),
    ]
    attr_runs = [
        run('a1', 'c_snap'),
        run('a2', 'c_exp', orchestrator_model='claude-sonnet-4-6', orchestrator_thinking='xhigh'),
        run('a3', 'c_mix', orchestrator_model='agy-3p/claude-opus-4-6', orchestrator_thinking='xhigh'),
        run('a4', 'c_mix', orchestrator_model='agy-3p/claude-sonnet-4-6', orchestrator_thinking='xhigh'),
        run('a5', 'c_think', orchestrator_model='agy-3p/claude-sonnet-4-6', orchestrator_thinking='high'),
    ]
    acard = build_main_scorecard(attr_convs, attr_runs, {}, now=now)
    by_cid = {c['conversation_id']: c for c in acard['conversations']}
    check('snapshot_only fallback attribution flagged',
          by_cid['c_snap']['attribution'] == 'snapshot_latest' and by_cid['c_snap']['snapshot_only'] is True)
    check('dispatch_explicit attribution matches bare child slug to prefixed snapshot',
          by_cid['c_exp']['attribution'] == 'dispatch_explicit')
    check('mixed model and mixed thinking attribution detected',
          by_cid['c_mix']['attribution'] == 'mixed_or_changed'
          and by_cid['c_think']['attribution'] == 'mixed_or_changed')
    check('mixed conversations excluded from single-model rows',
          len(acard['model_leaderboard']) == 1
          and acard['model_leaderboard'][0]['sessions_n'] == 2
          and acard['mixed_or_changed']['sessions_n'] == 2
          and acard['mixed_or_changed']['excluded_from_single_model_comparison'] is True)

    # 3. Cohort classification across truncated windows + cost_scope + tier filter.
    orch_old = [run('old1', 'c_old_orch', start=now - 10 * day, dur=60)]
    coh_convs = [
        conv('c_old_orch', updated_at=now - day, first_seen_at=now - 40 * day),
        conv('c_solo', updated_at=now - 2 * day, first_seen_at=now - 2 * day, turns=6),
        conv('c_unknown', updated_at=now - 15 * day, first_seen_at=now - 50 * day),
    ]
    # Ledger starts 10 days ago; c_unknown (15d ago) predates coverage, c_old_orch has real children.
    coh_runs = orch_old + [run('recent', 'other', start=now - 10 * day, dur=30)]
    ccard = build_main_scorecard(coh_convs, coh_runs, {}, days=30, now=now)
    c_by_id = {c['conversation_id']: c for c in ccard['conversations']}
    check('orchestrated conversation never misclassified when children fall outside 7d window',
          build_main_scorecard(coh_convs[:1], coh_runs, {}, days=7, now=now)['conversations'][0]['cohort']
          == 'multi_agent_orchestrated')
    check('solo_routine vs unknown_scope split at ledger coverage start',
          c_by_id['c_solo']['cohort'] == 'solo_routine'
          and c_by_id['c_unknown']['cohort'] == 'unknown_scope')
    check('lifetime_snapshot vs in_window cost scope tracked',
          c_by_id['c_old_orch']['cost_scope'] == 'lifetime_snapshot'
          and c_by_id['c_solo']['cost_scope'] == 'in_window')
    check('tier filters solo vs multi_agent',
          len(build_main_scorecard(coh_convs, coh_runs, {}, tier='solo', now=now)['conversations']) == 2
          and len(build_main_scorecard(coh_convs, coh_runs, {}, tier='multi_agent', now=now)['conversations']) == 1)
    coh_row = ccard['model_leaderboard'][0]
    check('solo_n counts strictly solo_routine so sessions equal cohort sum',
          coh_row['sessions_n'] == coh_row['orchestrated_n'] + coh_row['solo_n'] + coh_row['unknown_scope_n']
          and coh_row['orchestrated_n'] == 1 and coh_row['solo_n'] == 1 and coh_row['unknown_scope_n'] == 1
          and coh_row['median_turns_per_conv'] == 4.0)

    # 4. filename_fallback IDs excluded from authoritative child join.
    fb_card = build_main_scorecard(
        [conv('fb1', id_source='filename_fallback')], [run('fb_child', 'fb1')], {}, now=now)
    check('filename_fallback never authoritatively joins child runs',
          fb_card['conversations'][0]['cohort'] == 'solo_routine'
          and fb_card['coverage']['fallback_blocked_runs_n'] == 1)

    # 5. Overlapping parallel fan-out gap merging, parallelism, and 0-transition None.
    t0 = base
    par_runs = [
        run('p1', 'c1', start=t0, dur=100),
        run('p2', 'c1', start=t0 + 50, dur=100),
        run('p3', 'c1', start=t0 + 200, dur=50),
    ]
    pcard = build_main_scorecard([conv('c1')], par_runs, {}, now=now)['conversations'][0]
    check('parallel fan-out merges touching/overlapping union',
          pcard['occupied_union_s'] == 200.0 and pcard['parallelism_ratio'] == 1.25)
    check('short inter-child gap measured once after merge',
          pcard['orch_gap_s'] == 50.0 and pcard['measured_gap_n'] == 1)
    single_card = build_main_scorecard([conv('c1', turns=None)], [run('s1', 'c1')], {}, now=now)
    single = single_card['conversations'][0]
    check('zero measurable transitions returns None never zero', single['orch_gap_s'] is None)
    check('zero-transition leaderboard row returns None gap stats and None median turns',
          single_card['model_leaderboard'][0]['median_gap_per_transition_s'] is None
          and single_card['model_leaderboard'][0]['p90_gap_per_transition_s'] is None
          and single_card['model_leaderboard'][0]['gap_transitions_n'] == 0
          and single_card['model_leaderboard'][0]['rework_cancel_n'] == 1
          and single_card['model_leaderboard'][0]['rework_cancel_low_sample'] is True
          and single_card['model_leaderboard'][0]['median_turns_per_conv'] is None)
    long_runs = [run('lg_a1', 'c_a', start=t0, dur=50), run('lg_a2', 'c_a', start=t0 + 100, dur=50),
                 run('lg_a3', 'c_a', start=t0 + 500, dur=50)] + [
        run(f'lg_b{i}', 'c_b', start=t0 + i * 70, dur=60) for i in range(50)]
    long_row = build_main_scorecard(
        [conv('c_a'), conv('c_b')], long_runs, {}, now=now)['model_leaderboard'][0]
    check('per-transition median and p90 stay low despite summed long-session gaps',
          long_row['median_orch_gap_s'] == 445.0 and long_row['gap_transitions_n'] == 51
          and long_row['median_gap_per_transition_s'] == 10.0 and long_row['p90_gap_per_transition_s'] == 10.0)

    # 6. Overnight >600s gap excluded from orchestrator active gap.
    over = build_main_scorecard([conv('c1')], [
        run('o1', 'c1', start=t0, dur=100), run('o2', 'c1', start=t0 + 3700, dur=100),
    ], {}, now=now)['conversations'][0]
    check('overnight >600s gap excluded and counted',
          over['orch_gap_s'] is None and over['excluded_idle_n'] == 1 and over['excluded_idle_s'] == 3600.0)
    over_row = build_main_scorecard([conv('c1')], [
        run('o1', 'c1', start=t0, dur=100), run('o2', 'c1', start=t0 + 3700, dur=100),
    ], {}, now=now)['model_leaderboard'][0]
    check('leaderboard aggregates excluded overnight idle totals and None short-gap stats',
          over_row['excluded_idle_n'] == 1 and over_row['excluded_idle_s'] == 3600.0
          and over_row['median_gap_per_transition_s'] is None and over_row['gap_transitions_n'] == 0)

    # 7. Running and lost child intervals censor bridged gaps.
    running = build_main_scorecard([conv('c1')], [
        run('g1', 'c1', start=t0, dur=100),
        run('g_run', 'c1', start=t0 + 120, dur=None, ended_at=None, exit_class='running', exit_code=None),
        run('g2', 'c1', start=t0 + 400, dur=50),
    ], {}, now=now)['conversations'][0]
    lost = build_main_scorecard([conv('c1')], [
        run('l1', 'c1', start=t0, dur=100),
        run('l_lost', 'c1', start=t0 + 150, dur=100, exit_class='lost', exit_code=None),
        run('l2', 'c1', start=t0 + 400, dur=50),
    ], {}, now=now)['conversations'][0]
    check('running-run bridge censors gap',
          running['censored_gap_n'] == 1 and running['orch_gap_s'] is None and running['excluded_idle_n'] == 0)
    check('lost-run bridge censors gap', lost['censored_gap_n'] >= 1 and lost['orch_gap_s'] is None)

    # 8. Timeout-to-replacement separates Collaboration FPCR from Operational FAS.
    wf_runs = [
        run('t1', 'c1', start=t0, dur=60, workflow_id='wf_to0001', workflow_stage='execute',
            exit_class='timeout_stalled', exit_code=124, model='exec-timeout', model_resolved='exec-timeout'),
        run('t2', 'c1', start=t0 + 70, dur=60, workflow_id='wf_to0001', workflow_stage='execute',
            retry_of='t1', model='exec-timeout', model_resolved='exec-timeout'),
        run('v1', 'c1', start=t0 + 140, dur=30, workflow_id='wf_to0001', workflow_stage='review',
            role='review', model='rev-a', model_resolved='rev-a', orchestrator_model='orch-x'),
        run('c1r', 'c1', start=t0, dur=60, workflow_id='wf_clean01', workflow_stage='execute',
            orchestrator_model='orch-x'),
        run('v2', 'c1', start=t0 + 70, dur=30, workflow_id='wf_clean01', workflow_stage='review',
            role='review', model='rev-a', model_resolved='rev-a', orchestrator_model='orch-x'),
    ]
    board = build_composition_leaderboard(
        [conv('c1')], wf_runs,
        [verdict('wf_to0001'), close('wf_to0001'), verdict('wf_clean01', ts=t0 + 120), close('wf_clean01', ts=t0 + 150)],
        now=now)
    to_row = next(r for r in board['insufficient_rows'] if r['initial_executor'] == 'exec-timeout')
    check('timeout replacement keeps FPCR=1 but FAS=0',
          to_row['fpcr_denominator'] == 1 and to_row['fpcr_numerator'] == 1
          and to_row['fas_denominator'] == 1 and to_row['fas_numerator'] == 0)
    check('Beta(1,1) posterior mean and 95% interval populated',
          to_row['fpcr_posterior_mean'] == 0.666667
          and 0.0 < to_row['fpcr_ci_low'] < 0.5 < to_row['fpcr_ci_high'] < 1.0)

    # 9. Multi-round fix convergence + parallel multi-member executor without Cartesian product.
    mr_runs, mr_evs = [], []
    for wf, n_fix in (('wf_fix001', 1), ('wf_fix002', 2), ('wf_fix003', 0)):
        mr_runs.append(run(f'{wf}_e', 'c1', start=t0, dur=50, workflow_id=wf,
                           workflow_stage='execute', orchestrator_model='orch-x'))
        mr_runs.append(run(f'{wf}_v', 'c1', start=t0 + 60, dur=20, workflow_id=wf,
                           role='review', model='rev-a', model_resolved='rev-a', orchestrator_model='orch-x'))
        mr_evs.append(verdict(wf, 1, 'accepted' if n_fix == 0 else 'changes_required'))
        for k in range(n_fix):
            mr_runs.append(run(f'{wf}_f{k}', 'c1', start=t0 + (k + 1) * 100, dur=50, workflow_id=wf,
                               workflow_stage='fix', workflow_round=k + 2, orchestrator_model='orch-x'))
            mr_evs.append(verdict(wf, k + 2, 'accepted' if k == n_fix - 1 else 'changes_required'))
    mr_runs.append(run('par_b', 'c1', start=t0, dur=50, workflow_id='wf_par001',
                       model='exec-b', model_resolved='exec-b', orchestrator_model='orch-x'))
    mr_runs.append(run('par_a', 'c1', start=t0, dur=50, workflow_id='wf_par001',
                       model='exec-a', model_resolved='exec-a', orchestrator_model='orch-x'))
    mr_runs.append(run('par_rev', 'c1', start=t0 + 60, dur=20, workflow_id='wf_par001',
                       role='review', model='rev-b', model_resolved='rev-b', orchestrator_model='orch-x'))
    mr_evs.append(verdict('wf_par001', ts=t0 + 100))
    mr_board = build_composition_leaderboard([conv('c1')], mr_runs, mr_evs, now=now)
    mr_row = next(r for r in mr_board['rows'] if r['initial_executor'] == 'exec-a')
    check('convergence rounds = 1 + distinct changes_required cycles',
          mr_row['episodes_n'] == 3 and mr_row['convergence_rounds_median'] == 2.0
          and mr_row['convergence_rounds_p90'] == 2.8 and mr_row['accept_1r_pct'] == 33.33
          and mr_row['accept_2r_pct'] == 66.67 and mr_row['accept_3r_pct'] == 100.0)
    check('parallel initial executors combine sorted unique without Cartesian product',
          any(r['initial_executor'] == 'exec-a + exec-b' and r['first_reviewer'] == 'rev-b'
              for r in mr_board['insufficient_rows']))

    sparse_runs, sparse_events = [], []
    for rnd in (2, 3, 4):
        wid = f'wf_sparse{rnd}'
        sparse_run = run(f'sparse{rnd}', workflow_id=wid)
        sparse_runs.extend([sparse_run, run(f'sparse{rnd}_v', workflow_id=wid, role='review',
                                           model='rev-a', model_resolved='rev-a')])
        sparse_events.extend([verdict(wid, rnd), close(wid)])
        sparse_replay = _replay_workflow(wid, [sparse_run], [verdict(wid, rnd), close(wid)])
        check(f'sparse Round {rnd} acceptance preserves its factual convergence round',
              sparse_replay['convergence_rounds'] == rnd and sparse_replay['fpcr_eligible'] is False
              and sparse_replay['observed_rework'] is False)
    close_only = _replay_workflow('wf_closeonly', [run('closeonly')], [close('wf_closeonly')])
    check('close-only acceptance earns no FAS credit and leaves convergence honestly unknown',
          close_only['accepted'] is True and close_only['convergence_rounds'] is None
          and close_only['fas_eligible'] is True and close_only['fas_success'] is False
          and close_only['observed_rework'] is False)
    explicit_r1 = _replay_workflow('wf_explicitr1', [run('explicitr1')],
                                   [verdict('wf_explicitr1', 1), close('wf_explicitr1')])
    check('explicit round-1 accepted verdict retains FAS credit',
          explicit_r1['fas_success'] is True and explicit_r1['convergence_rounds'] == 1)
    sparse_runs.extend([run('closeonly', workflow_id='wf_closeonly'),
                        run('closeonly_v', workflow_id='wf_closeonly', role='review',
                            model='rev-a', model_resolved='rev-a')])
    sparse_events.append(close('wf_closeonly'))
    sparse_payload = build_main_insights_payload(
        main_conversations=[conv('c1')], worker_runs=sparse_runs, main_outcomes={},
        workflow_events=sparse_events, now=now)
    sparse_main = sparse_payload['main']['model_leaderboard'][0]
    sparse_trio = sparse_payload['compositions']['rows'][0]
    check('R4 and unknown close-only convergence never count as Acc3R; main/composition agree',
          sparse_main['workflows_closed_n'] == sparse_trio['closed_n'] == 4
          and sparse_main['accept_3r_pct'] == sparse_trio['accept_3r_pct'] == 50.0
          and sparse_trio['accept_1r_pct'] == 0.0 and sparse_trio['accept_2r_pct'] == 25.0
          and sparse_trio['convergence_given_acceptance_3r_pct'] == 66.67
          and sparse_trio['display_gate'] == 'insufficient_evidence' and sparse_trio['rank'] is None
          and legacy_metric_gates(sparse_trio) == {'fpcr': 'unavailable', 'fas': 'insufficient_evidence',
                                            'convergence': 'insufficient_evidence'})
    rework_base = [run('rw-exec', workflow_stage='execute', start=t0),
                   run('rw-review', role='review', workflow_stage='review', start=t0 + 100)]
    for stage, rnd in (('fix', 1), ('execute', 2)):
        rw_runs = rework_base + [run('rw-fix', workflow_stage=stage, workflow_round=rnd, start=t0 + 200)]
        rw_replay = _replay_workflow('wf_observed', rw_runs, [verdict('wf_observed')])
        check(f'observed {stage}/R{rnd} after review records rework without inventing FPCR verdicts',
              rw_replay['observed_rework'] is True and rw_replay['fpcr_success'] is True
              and len(rw_replay['validated_verdicts']) == 1)
    no_rework_cases = [rework_base,
        rework_base + [run('rw-before', workflow_stage='fix', workflow_round=2, start=t0 + 50)],
        rework_base + [run('rw-support', workflow_stage='support', workflow_round=2, start=t0 + 200)],
        rework_base + [run('rw-review2', workflow_stage='review', workflow_round=2, start=t0 + 200)],
        [run('rw-no-review', workflow_stage='fix', workflow_round=2, start=t0 + 200)]]
    check('observed rework needs factual review-before-coding order, not just late/support/review runs',
          all(not _replay_workflow('wf_observed', runs, [])['observed_rework'] for runs in no_rework_cases))
    negative_replay = _replay_workflow('wf_negative', [run('rw-negative')], [verdict('wf_negative', label='changes_required')])
    check('explicit negative reviews are factual observed rework even without a fix run',
          negative_replay['observed_rework'] is True and negative_replay['fpcr_success'] is False)
    rw_row = _composition_trio_row(('o', 'e', 'r'), [dict(w, wall_time_s=0.0)
        for w in (rw_replay, negative_replay, close_only)])
    check('composition exposes factual observed rework counts over all episodes',
          rw_row['observed_rework_n'] == 2 and rw_row['observed_rework_pct'] == 66.67)

    # Main engineering completion is measured over closed workflows, not just accepted ones.
    eng_runs, eng_events = [], []
    for i in range(6):
        wid = f'wf_eng{i:03d}'
        eng_runs.extend([
            run(f'eng{i}', 'eng-a' if i < 3 else 'eng-b', workflow_id=wid),
            run(f'eng{i}_v', 'eng-a' if i < 3 else 'eng-b', workflow_id=wid,
                role='review', model='rev-a', model_resolved='rev-a')])
        if i < 4:
            eng_events.extend(verdict(wid, rnd, 'changes_required') for rnd in range(1, i + 1))
            eng_events.extend([verdict(wid, i + 1), close(wid)])
        elif i == 4:
            eng_events.extend([verdict(wid), close(wid, 'abandoned')])
    eng_convs = [conv('eng-a', cost_usd=2.0), conv('eng-b', cost_usd=6.0),
                 conv('eng-solo', cost_usd=float('inf'))]
    eng_inputs = copy.deepcopy((eng_convs, eng_runs, eng_events))
    eng_card = build_main_scorecard(eng_convs, eng_runs, {}, now=now, workflow_events=eng_events)
    eng_row = eng_card['model_leaderboard'][0]
    eng_by_conv = {c['conversation_id']: c for c in eng_card['conversations']}
    check('main workflow counters are per-conversation and replay convergence rounds',
          eng_by_conv['eng-a']['workflows_n'] == 3 and eng_by_conv['eng-a']['workflows_closed_n'] == 3
          and eng_by_conv['eng-a']['workflows_accepted_n'] == 3
          and [eng_by_conv['eng-a'][f'accept_{n}r_n'] for n in (1, 2, 3)] == [1, 2, 3]
          and eng_by_conv['eng-b']['workflows_n'] == 3 and eng_by_conv['eng-b']['workflows_closed_n'] == 2
          and eng_by_conv['eng-b']['workflows_accepted_n'] == 1 and eng_by_conv['eng-b']['accept_3r_n'] == 0)
    check('main per-session cost averages only finite priced sessions, not child costs',
          eng_row['sessions_n'] == 3 and eng_row['priced_conversations_n'] == 2
          and eng_row['cost_per_session_usd'] == 4.0 and eng_row['total_cost_usd'] == 8.0)
    check('main <=3-round completion uses all closed workflows including nonaccepted closures',
          eng_row['workflows_n'] == 6 and eng_row['workflows_closed_n'] == 5
          and eng_row['workflows_accepted_n'] == 4
          and [eng_row[f'accept_{n}r_pct'] for n in (1, 2, 3)] == [20.0, 40.0, 60.0]
          and eng_row['eng_completion_pct'] == 60.0 and eng_row['eng_completion_source'] == 'workflow_3r')
    eng_trios = build_composition_leaderboard(eng_convs, eng_runs, eng_events, now=now)
    check('main and composition use identical closed-workflow acceptance denominators',
          [eng_trios['rows'][0][f'accept_{n}r_pct'] for n in (1, 2, 3)] == [20.0, 40.0, 60.0]
          and eng_trios['rows'][0]['accept_3r_pct'] == eng_row['accept_3r_pct']
          and eng_trios['rows'][0]['closed_n'] == eng_row['workflows_closed_n'] == 5
          and eng_trios['rows'][0]['convergence_given_acceptance_3r_pct'] == 75.0
          and eng_trios['rows'][0]['accept_1r_given_accepted_pct'] == 25.0
          and eng_trios['rows'][0]['accept_2r_given_accepted_pct'] == 50.0)
    default_eng = build_main_scorecard(eng_convs, eng_runs, {}, now=now)['model_leaderboard'][0]
    check('main without workflow evidence never promotes child no-rework into engineering completion',
          default_eng['workflows_n'] == 0 and default_eng['accept_3r_pct'] is None
          and default_eng['eng_completion_pct'] is None and default_eng['eng_completion_source'] is None
          and default_eng['child_no_rework_pct'] == 100.0
          and default_eng['rework_child_total_n'] == default_eng['rework_cancel_n'] == 12)
    proxy_card = build_main_scorecard([conv('proxy', cost_usd=None)], [
        run(f'proxy{i}', 'proxy', exit_class=ec, exit_code=None if ec in ('running', 'lost') else 0)
        for i, ec in enumerate(('ok', 'ok_extended', 'error', 'cancelled', 'running', 'lost'))
    ], {}, now=now, workflow_events=[])
    proxy_row = proxy_card['model_leaderboard'][0]
    check('child ok rate counts literal ok over terminal children, excluding running and unknown exits',
          proxy_row['child_ok_rate_pct'] == 25.0)
    check('child no-rework remains a separate descriptive field, not engineering completion',
          proxy_row['child_no_rework_pct'] == 83.33
          and proxy_row['eng_completion_pct'] is None and proxy_row['eng_completion_source'] is None
          and proxy_row['rework_child_total_n'] == 6 and proxy_row['rework_cancel_n'] == 6
          and proxy_row['cost_per_session_usd'] is None)
    no_children = build_main_scorecard([conv('solo-only', cost_usd=0)], [], {}, now=now)['model_leaderboard'][0]
    check('no workflow or child evidence leaves completion and child ok rate unavailable',
          no_children['eng_completion_pct'] is None and no_children['eng_completion_source'] is None
          and no_children['child_ok_rate_pct'] is None and no_children['accept_3r_pct'] is None
          and no_children['cost_per_session_usd'] == 0.0 and no_children['child_no_rework_pct'] is None)
    quarantine_runs = [
        run('eng-conflict', 'eng-a', workflow_id='wf_quaran1', workflow_meta_conflict=True),
        run('eng-clean-member', 'eng-a', workflow_id='wf_quaran1'),
        run('eng-cross-a', 'eng-a', workflow_id='wf_quaran2'),
        run('eng-cross-b', 'eng-b', workflow_id='wf_quaran2'),
        run('eng-native', 'eng-a', workflow_id='wf_quaran3', telemetry_only=True),
    ]
    quarantined_main = build_main_scorecard(eng_convs, quarantine_runs, {}, now=now,
                                            workflow_events=[close(f'wf_quaran{i}') for i in (1, 2, 3)])
    check('main completion excludes poisoned, cross-conversation and observation-only workflows',
          quarantined_main['model_leaderboard'][0]['workflows_n'] == 0)
    bridge_eng = build_main_insights_payload(
        main_conversations=eng_convs, worker_runs=iter(eng_runs), main_outcomes={},
        workflow_events=iter(eng_events), now=now)
    check('payload bridge forwards identical workflow replay evidence to main and composition scorecards',
          bridge_eng['main']['model_leaderboard'][0]['accept_3r_pct'] == 60.0
          and bridge_eng['compositions']['rows'][0]['accept_3r_pct'] == 60.0)
    for mapping_type in (dict, MappingProxyType):
        mapped_eng = build_main_insights_payload(
            main_conversations=eng_convs, worker_runs=mapping_type({r['run_id']: r for r in eng_runs}),
            main_outcomes={}, workflow_events=eng_events, now=now)
        check(f'payload bridge preserves Mapping worker runs: {mapping_type.__name__}',
              mapped_eng == bridge_eng and mapped_eng['main']['coverage']['linked_child_runs_n'] == 12
              and mapped_eng['compositions']['coverage']['in_window_workflows_n'] == 6)
    check('engineering completion replay never mutates source conversations, runs or events',
          (eng_convs, eng_runs, eng_events) == eng_inputs)

    resumed = [conv('resumed', first_seen_at=now - 60 * day, updated_at=now - 10)]
    expired_runs = [run('expired-worker', 'resumed', start=now - 40 * day, workflow_id='wf_expired1'),
                    run('resumed-worker', 'resumed', start=now - 60, exit_class='cancelled')]
    expired_events = [close('wf_expired1', ts=now - 39 * day)]
    expired_payload = build_main_insights_payload(
        main_conversations=resumed, worker_runs=expired_runs, main_outcomes={},
        workflow_events=expired_events, days=7, now=now)
    expired_row = expired_payload['main']['model_leaderboard'][0]
    check('resumed conversation cannot import expired workflow closures into main completion',
          expired_row['workflows_n'] == expired_row['workflows_closed_n'] == 0
          and expired_row['accept_3r_pct'] is None and expired_row['eng_completion_source'] is None
          and expired_row['eng_completion_pct'] is None and expired_row['child_no_rework_pct'] == 50.0
          and expired_payload['main']['conversations'][0]['workflows_n'] == 0
          and expired_payload['compositions']['coverage']['in_window_workflows_n'] == 0)
    future_run = run('future-close-worker', 'resumed', start=now - 100, workflow_id='wf_future01')
    future_runs = [future_run, run('future-close-reviewer', 'resumed', start=now - 80, dur=10,
                                  workflow_id='wf_future01', role='review',
                                  model='rev-a', model_resolved='rev-a')]
    for past_events, expected_closed, expected_accepted in (([], 0, 0),
            ([verdict('wf_future01', ts=now - 50)], 1, 1)):
        future_events = past_events + [close('wf_future01', 'abandoned' if past_events else 'accepted', ts=now + 100)]
        future_payload = build_main_insights_payload(
            main_conversations=resumed, worker_runs=future_runs, main_outcomes={},
            workflow_events=future_events, days=7, now=now)
        future_row = future_payload['main']['model_leaderboard'][0]
        future_trio = future_payload['compositions']['insufficient_rows'][0]
        check(f'future closures neither create nor override as-of workflow outcomes: prior={bool(past_events)}',
              future_row['workflows_n'] == 1 and future_row['workflows_closed_n'] == expected_closed
              and future_row['workflows_accepted_n'] == expected_accepted
              and future_trio['accepted_n'] == expected_accepted
              and future_row['accept_3r_pct'] == (100.0 if past_events else None)
              and future_row['eng_completion_source'] == ('workflow_3r' if past_events else None))
    future_verdicts = build_main_insights_payload(
        main_conversations=resumed, worker_runs=future_runs, main_outcomes={},
        workflow_events=[verdict('wf_future01', ts=now + 100)], now=now)
    check('future verdicts are excluded from main and composition replay',
          future_verdicts['main']['model_leaderboard'][0]['workflows_closed_n'] == 0
          and future_verdicts['main']['model_leaderboard'][0]['accept_3r_pct'] is None
          and future_verdicts['compositions']['insufficient_rows'][0]['accepted_n'] == 0)
    future_only = build_main_insights_payload(
        main_conversations=resumed, worker_runs=[dict(future_run, started_at=now + 50)], main_outcomes={},
        workflow_events=[close('wf_future01', ts=now + 100)], days=7, now=now)
    check('entirely future workflows fail the shared window overlap gate',
          future_only['main']['model_leaderboard'][0]['workflows_n'] == 0
          and future_only['compositions']['coverage']['in_window_workflows_n'] == 0)
    check('shared workflow window gate rejects undated workflows and includes exact boundaries',
          _workflow_window_events([{'started_at': None}], [], now - 7 * day, now) is None
          and _workflow_window_events([{'started_at': now - 7 * day}],
                                      [close('wf_future01', ts=now)], now - 7 * day, now)
              == [close('wf_future01', ts=now)])
    for malformed_ids in ([None], [123], ['bad-id'], [{}], ['wf_other001', 'bad-id']):
        conflict_runs = [run('malformed-old', 'resumed', start=now - 40 * day,
                             workflow_id='wf_badconf1', workflow_meta_conflict_ids=malformed_ids),
                         run('malformed-current', 'resumed', start=now - 100, workflow_id='wf_badconf1')]
        conflict_payload = build_main_insights_payload(
            main_conversations=resumed, worker_runs=conflict_runs, main_outcomes={},
            workflow_events=[close('wf_badconf1', ts=now - 50)], days=7, now=now)
        check(f'malformed conflict-id entries quarantine the whole workflow before windowing: {malformed_ids!r}',
              conflict_payload['main']['model_leaderboard'][0]['workflows_n'] == 0
              and conflict_payload['main']['model_leaderboard'][0]['workflows_closed_n'] == 0
              and conflict_payload['compositions']['coverage']['excluded_corrupt_workflows_n'] >= 1
              and conflict_payload['compositions']['coverage']['in_window_workflows_n'] == 0)

    # 10. Incomplete workflow costs + wall-time union + no main cost double counting.
    cost_board = build_composition_leaderboard([conv('c1', cost_usd=99.0)], [
        run('k1', 'c1', start=t0, dur=100, workflow_id='wf_cost01', cost_api_eq=0.25, orchestrator_model='orch-x'),
        run('k2', 'c1', start=t0 + 50, dur=150, workflow_id='wf_cost01', cost_api_eq=None,
            role='review', model='rev-a', model_resolved='rev-a', orchestrator_model='orch-x'),
        run('k3', 'c1', start=t0, dur=50, workflow_id='wf_cost02', cost_api_eq=0.50, orchestrator_model='orch-y'),
        run('k4', 'c1', start=t0 + 50, dur=50, workflow_id='wf_cost02', cost_api_eq=0.75,
            role='review', model='rev-a', model_resolved='rev-a', orchestrator_model='orch-y'),
    ], [verdict('wf_cost01'), verdict('wf_cost02')], now=now)
    inc_row = next(r for r in cost_board['insufficient_rows'] if r['orchestrator'] == 'orch-x')
    full_row = next(r for r in cost_board['insufficient_rows'] if r['orchestrator'] == 'orch-y')
    check('incomplete workflow cost exposes known_cost and None complete_cost',
          inc_row['known_cost_api_eq'] == 0.25 and inc_row['complete_cost_api_eq'] is None
          and inc_row['cost_complete'] is False and inc_row['priced_runs'] == 1 and inc_row['total_runs'] == 2)
    check('wall_time_s uses interval union, not sum or main snapshot cost',
          inc_row['wall_time_s'] == 200.0 and inc_row['known_cost_api_eq'] == 0.25)
    check('complete workflow cost sums distinct run costs only',
          full_row['complete_cost_api_eq'] == 1.25 and full_row['cost_complete'] is True)

    # Composition complexity strata and per-episode known-cost medians.
    check('complexity mode ignores invalid tiers and prefers the higher tier on ties',
          _modal_complexity_tier([{'complexity_tier': t} for t in ('L1', 'L1', 'L4', 'bad')]) == 'L1'
          and all(_modal_complexity_tier([{'complexity_tier': 'L1'}, {'complexity_tier': t}]) == t
                  for t in ('L2', 'L3', 'L4'))
          and _modal_complexity_tier([{'complexity_tier': t} for t in ('L1', 'L2', 'L3', 'L4')]) == 'L4'
          and _modal_complexity_tier([{}, {'complexity_tier': 'unknown'}, {'complexity_tier': []}]) == 'unknown'
          and _modal_complexity_tier([]) == 'unknown')
    replay_cost = _replay_workflow('wf_tcost01', [
        run(f'tcost{i}', cost_api_eq=cost, complexity_tier='L3')
        for i, cost in enumerate((0.25, None, float('nan'), float('inf'), True, '1.0'))
    ], [])
    check('workflow replay exposes modal complexity and sums only finite numeric known costs',
          replay_cost['complexity_mode'] == 'L3' and replay_cost['known_cost_api_eq'] == 0.25
          and _replay_workflow('wf_tcost02', [run('no_cost', cost_api_eq=None)], [])['known_cost_api_eq'] is None
          and _replay_workflow('wf_tcost03', [run('zero_cost', cost_api_eq=0)], [])['known_cost_api_eq'] == 0.0)
    tier_labels = ('L1', 'L2', 'L3', 'L4', 'unknown', 'unknown')
    tier_costs = (0.25, 1.0, 5.0, 10.0, None, float('nan'))
    tier_runs, tier_inferred = [], []
    for i, (tier_label, cost) in enumerate(zip(tier_labels, tier_costs)):
        for j in range(2):
            attrs = dict(complexity_tier=tier_label if j == 0 else 'invalid',
                         cost_api_eq=cost if j == 0 else None, orchestrator_model='orch-tier')
            tier_runs.append(run(f'tier{i}_{j}', start=t0 + i * 1000 + j * 20, dur=10,
                                 workflow_id=f'wf_tier{i:03d}', workflow_stage='review' if j else 'execute',
                                 **attrs))
            tier_inferred.append(run(f'inf_tier{i}_{j}', start=t0 + i * 1000 + j * 20, dur=10, **attrs))
    tier_board = build_composition_leaderboard(
        [conv('c1')], tier_runs + tier_inferred, [], provenance='explicit_plus_inferred', now=now)
    tier_row = tier_board['rows'][0]
    check('composition complexity counts include unknown and workflow mode can be unknown',
          tier_row['complexity_counts'] == {'L1': 1, 'L2': 1, 'L3': 1, 'L4': 1, 'unknown': 2}
          and tier_row['complexity_mode'] == 'unknown')
    check('explicit and inferred per-episode costs use median of priced episodes, not pooled mean',
          tier_row['known_cost_per_episode_usd'] == 3.0
          and tier_board['exploratory_inferred'][0]['known_cost_per_episode_usd'] == 3.0
          and tier_board['exploratory_inferred'][0]['complexity_mode'] == 'unknown')
    mode_wfs = [dict(_replay_workflow(f'wf_mode{i:03d}', [
        run(f'mode{i}', complexity_tier=tier_label)], []), wall_time_s=0.0)
        for i, tier_label in enumerate(('unknown', 'L1', 'L2', 'L3', 'L4'))]
    check('workflow-level complexity ties prefer L4 over L3, L2, L1 and unknown',
          all(_composition_trio_row(('o', 'e', 'r'), mode_wfs[:n])['complexity_mode'] ==
              ('unknown', 'L1', 'L2', 'L3', 'L4')[n - 1] for n in range(1, 6)))
    fallback_row = _composition_trio_row(('o', 'e', 'r'),
                                         [dict(w, known_cost_api_eq=None) for w in mode_wfs])
    check('per-episode cost falls back to pooled known cost and handles empty cohorts',
          fallback_row['known_cost_per_episode_usd'] == 0.1
          and _composition_trio_row(('o', 'e', 'r'), [])['known_cost_per_episode_usd'] is None)
    for combo_tier in VALID_COMBO_TIERS:
        filtered = build_composition_leaderboard(
            [conv('c1')], tier_runs + tier_inferred, [], provenance='explicit_plus_inferred',
            complexity_tier=combo_tier, now=now)
        explicit_rows = filtered['rows'] + filtered['insufficient_rows']
        inferred_rows = filtered['exploratory_inferred']
        expected_n = 6 if combo_tier == 'all' else tier_labels.count(combo_tier)
        check(f'composition complexity_tier={combo_tier} filters explicit workflows and inferred traces',
              filtered['window']['complexity_tier'] == combo_tier
              and filtered['coverage']['in_window_workflows_n'] == expected_n
              and filtered['coverage']['inferred_candidate_traces_n'] == expected_n
              and sum(r['episodes_n'] for r in explicit_rows) == expected_n
              and sum(r['episodes_n'] for r in inferred_rows) == expected_n
              and (combo_tier == 'all' or all(r['complexity_mode'] == combo_tier
                                            for r in explicit_rows + inferred_rows)))
        if combo_tier == 'unknown':
            check('unpriced explicit and inferred episodes return None instead of 0.0 for per-episode cost',
                  explicit_rows[0]['known_cost_per_episode_usd'] is None
                  and inferred_rows[0]['known_cost_per_episode_usd'] is None)
    normalized = build_composition_leaderboard([], [], [], complexity_tier=' L3 ', now=now)
    check('composition complexity tier normalizes surrounding whitespace',
          normalized['window']['complexity_tier'] == 'L3')
    invalid_tiers = ('bogus', 'l3', '', None, 3)
    invalid_rejected = 0
    for invalid_tier in invalid_tiers:
        try:
            build_composition_leaderboard([], [], [], complexity_tier=invalid_tier, now=now)
        except ValueError:
            invalid_rejected += 1
    check('composition rejects invalid complexity tiers', invalid_rejected == len(invalid_tiers))

    # 11. Simpson cohort/cluster protection and conservative display gates.
    big_runs, big_evs = [], []
    for i in range(20):
        wf = f'wf_big{i:03d}'
        big_runs.extend([
            run(f'{wf}_e', f'conv_{i % 12}', start=t0, dur=40, workflow_id=wf, orchestrator_model='orch-x'),
            run(f'{wf}_v', f'conv_{i % 12}', start=t0 + 50, dur=20, workflow_id=wf, role='review',
                model='rev-a', model_resolved='rev-a', orchestrator_model='orch-x'),
        ])
        big_evs.append(verdict(wf, 1, 'accepted'))
    big_board = build_composition_leaderboard(
        [conv(f'conv_{i}') for i in range(12)], big_runs, big_evs, now=now)
    big_row = big_board['rows'][0]
    check('large multi-conversation trio reaches adequate gate',
          big_row['episodes_n'] == 20 and big_row['conv_n'] == 12
          and big_row['fpcr'] == 1.0 and big_row['display_gate'] == 'adequate' and big_row['rank'] == 1
          and legacy_metric_gates(big_row) == dict.fromkeys(('fpcr', 'fas', 'convergence'), 'adequate'))
    # Incomplete compositions never compete with independently reviewed trios.
    incomplete_cases = (
        ('unreviewed', 'execute', 'L1', 1, 0),
        ('review_only', 'review', 'L2', 0, 1),
        ('support_only', 'support', 'L3', 1, 1),
    )
    incomplete_runs, incomplete_events = [], []
    for name, stage, tier_label, no_reviewer_n, no_executor_n in incomplete_cases:
        wid = f'wf_{name}'
        case_runs = [run(name, workflow_id=wid, workflow_stage=stage, complexity_tier=tier_label)]
        case_events = [verdict(wid), close(wid)]
        case_board = build_composition_leaderboard([conv('c1')], case_runs, case_events, now=now)
        case_coverage = case_board['coverage']
        check(f'composition excludes {name} from both row sets with exact non-double-counted coverage',
              case_board['rows'] == [] and case_board['insufficient_rows'] == []
              and case_coverage['in_window_workflows_n'] == 1
              and case_coverage['excluded_incomplete_workflows_n'] == 1
              and case_coverage['excluded_no_reviewer_workflows_n'] == no_reviewer_n
              and case_coverage['excluded_no_executor_workflows_n'] == no_executor_n)
        if name == 'unreviewed':
            case_replay = _replay_workflow(wid, case_runs, case_events)
            case_main = build_main_scorecard([conv('c1')], case_runs, {}, now=now,
                                             workflow_events=case_events)
            case_main_row = case_main['model_leaderboard'][0]
            check('accepted unreviewed workflow retains Main completion and utility, never a Combo score',
                  case_replay['fpcr_success'] is True
                  and _composition_tuple(case_runs, None, case_events)[2] == 'no_reviewer'
                  and case_main['conversations'][0]['workflows_n'] == 1
                  and case_main_row['workflows_n'] == case_main_row['workflows_accepted_n'] == 1
                  and case_main_row['accept_3r_pct'] == 100.0
                  and case_main_row['engineering_utility']['eligible_n'] == 1
                  and case_main_row['engineering_utility']['score'] > 90.0)
        incomplete_runs.extend(case_runs)
        incomplete_events.extend(case_events)

    expired_incomplete = run('expired-incomplete', start=now - 40 * day,
                             workflow_id='wf_oldincomplete', workflow_stage='support')
    mixed_board = build_composition_leaderboard(
        [conv(f'conv_{i}') for i in range(12)] + [conv('c1')],
        big_runs + incomplete_runs + [expired_incomplete],
        big_evs + incomplete_events + [close('wf_oldincomplete', ts=now - 39 * day)], now=now)
    check('complete trios retain scoring and rank when incomplete and expired workflows coexist',
          mixed_board['rows'] == big_board['rows']
          and mixed_board['insufficient_rows'] == big_board['insufficient_rows']
          and mixed_board['coverage']['in_window_workflows_n'] == 23
          and mixed_board['coverage']['excluded_incomplete_workflows_n'] == 3
          and mixed_board['coverage']['excluded_no_reviewer_workflows_n'] == 2
          and mixed_board['coverage']['excluded_no_executor_workflows_n'] == 2
          and mixed_board['coverage']['out_of_window_workflows_n'] == 1)
    for name, stage, tier_label, no_reviewer_n, no_executor_n in incomplete_cases:
        filtered_incomplete = build_composition_leaderboard(
            [], incomplete_runs, incomplete_events, complexity_tier=tier_label, now=now)
        check(f'incomplete composition coverage respects {tier_label} filtering',
              filtered_incomplete['rows'] == filtered_incomplete['insufficient_rows'] == []
              and filtered_incomplete['coverage']['in_window_workflows_n'] == 1
              and filtered_incomplete['coverage']['excluded_incomplete_workflows_n'] == 1
              and filtered_incomplete['coverage']['excluded_no_reviewer_workflows_n'] == no_reviewer_n
              and filtered_incomplete['coverage']['excluded_no_executor_workflows_n'] == no_executor_n)
    check('complete-only cohort reports zero incomplete exclusions',
          big_board['coverage']['excluded_incomplete_workflows_n'] == 0
          and big_board['coverage']['excluded_no_reviewer_workflows_n'] == 0
          and big_board['coverage']['excluded_no_executor_workflows_n'] == 0)

    # Additive completeness/censoring diagnostics and Manski FPCR bounds over complete trios.
    def cov_review(rid: str, wf: str, rnd: int = 1) -> Dict[str, Any]:
        return run(rid, start=t0 + 50 * rnd, dur=20, workflow_id=wf, workflow_stage='review',
                   workflow_round=rnd, role='review', model='rev-a', model_resolved='rev-a',
                   orchestrator_model='orch-cov')

    cov_runs = [
        run('cov_pass_e', start=t0, dur=40, workflow_id='wf_cov_pass', orchestrator_model='orch-cov'),
        cov_review('cov_pass_v', 'wf_cov_pass'),
        run('cov_fail_e', start=t0, dur=40, workflow_id='wf_cov_fail', orchestrator_model='orch-cov'),
        cov_review('cov_fail_v', 'wf_cov_fail'),
        run('cov_r2_e1', start=t0, dur=40, workflow_id='wf_cov_r2', orchestrator_model='orch-cov'),
        cov_review('cov_r2_v1', 'wf_cov_r2'),
        run('cov_r2_e2', start=t0 + 150, dur=40, workflow_id='wf_cov_r2', workflow_stage='fix',
            workflow_round=2, orchestrator_model='orch-cov'),
        cov_review('cov_r2_v2', 'wf_cov_r2', rnd=2),
        run('cov_uncl_e', start=t0, dur=40, workflow_id='wf_cov_unclosed', orchestrator_model='orch-cov'),
        cov_review('cov_uncl_v', 'wf_cov_unclosed'),
        run('cov_inc_e', start=t0, dur=40, workflow_id='wf_cov_incomplete', orchestrator_model='orch-cov'),
    ]
    cov_evs = [
        verdict('wf_cov_pass', 1, 'accepted', review_run_id='cov_pass_v', artifact_run_ids=['cov_pass_e']),
        close('wf_cov_pass'),
        verdict('wf_cov_fail', 1, 'changes_required', review_run_id='cov_fail_v', artifact_run_ids=['cov_fail_e']),
        close('wf_cov_fail', 'abandoned'),
        verdict('wf_cov_r2', 2, 'accepted', review_run_id='cov_r2_v2', artifact_run_ids=['cov_r2_e2']),
        close('wf_cov_r2'),
        verdict('wf_cov_unclosed', 1, 'changes_required', review_run_id='cov_uncl_v',
                artifact_run_ids=['cov_uncl_e']),
    ]
    cov_board = build_composition_leaderboard([conv('c1')], cov_runs, cov_evs, now=now)
    cov = cov_board['coverage']
    check('composition coverage tracks complete closure, missing R1 verdicts, and unverdicted round transitions',
          cov['in_window_workflows_n'] == 5 and cov['excluded_incomplete_workflows_n'] == 1
          and cov['complete_workflows_n'] == 4
          and cov['closed_complete_workflows_n'] == 3
          and cov['unclosed_complete_workflows_n'] == 1
          and cov['unclosed_rate'] == 0.25
          and cov['missing_r1_verdict_n'] == 1
          and cov['round_transition_without_verdict_n'] == 1)
    check('Manski FPCR identification bounds bracket observed rate with one censored R1 verdict',
          cov['fpcr_bounds'] == {
              'delivered_n': 4, 'eligible_n': 3, 'missing_n': 1,
              'observed': 0.3333, 'lower': 0.25, 'upper': 0.5,
          }
          and cov['fpcr_bounds']['lower'] <= cov['fpcr_bounds']['observed'] <= cov['fpcr_bounds']['upper']
          and len(cov_board['rows']) == 1 and cov_board['rows'][0]['episodes_n'] == 4)
    empty_cov = build_composition_leaderboard([], [], [], now=now)['coverage']
    check('empty complete cohort reports null unclosed rate and null FPCR bounds',
          empty_cov['complete_workflows_n'] == 0 and empty_cov['unclosed_complete_workflows_n'] == 0
          and empty_cov['unclosed_rate'] is None and empty_cov['missing_r1_verdict_n'] == 0
          and empty_cov['round_transition_without_verdict_n'] == 0
          and empty_cov['fpcr_bounds'] == {
              'delivered_n': 0, 'eligible_n': 0, 'missing_n': 0,
              'observed': None, 'lower': None, 'upper': None,
          })

    wide_board = build_composition_leaderboard(
        [conv(f'conv_{i}') for i in range(12)], big_runs,
        [verdict(f'wf_big{i:03d}', 1, 'accepted' if i < 18 else 'changes_required') for i in range(20)], now=now)
    check('wide 95% credible interval capped at descriptive_only',
          wide_board['rows'][0]['fpcr'] == 0.9 and wide_board['rows'][0]['display_gate'] == 'descriptive_only'
          and wide_board['rows'][0]['rank'] is None)
    skew_runs, skew_evs = [], []
    for i in range(20):
        wf = f'wf_skew{i:03d}'
        pcid = 'dominant' if i < 11 else f'minor_{i}'
        skew_runs.extend([
            run(f'{wf}_e', pcid, start=t0, dur=40, workflow_id=wf, orchestrator_model='orch-x'),
            run(f'{wf}_v', pcid, start=t0 + 50, dur=20, workflow_id=wf, role='review',
                model='rev-a', model_resolved='rev-a', orchestrator_model='orch-x'),
        ])
        skew_evs.append(verdict(wf, 1, 'accepted'))
    skew_row = build_composition_leaderboard(
        [conv('dominant')] + [conv(f'minor_{i}') for i in range(9, 20)], skew_runs, skew_evs, now=now)['rows'][0]
    check('single-cluster dominance flagged and capped at descriptive_only',
          skew_row['conv_n'] == 10 and skew_row['max_conv_share'] == 0.55
          and skew_row['cluster_skew_warning'] is True and skew_row['display_gate'] == 'descriptive_only'
          and skew_row['rank'] is None)
    gate_wfs = [dict(_replay_workflow(f'wf_big{i:03d}', big_runs[i * 2:i * 2 + 2],
                                    [verdict(f'wf_big{i:03d}')]), wall_time_s=0.0) for i in range(20)]
    limited_fas = _composition_trio_row(('o', 'e', 'r'),
        [dict(w, fas_eligible=i < 2, fas_success=i < 2) for i, w in enumerate(gate_wfs)])
    limited_closed = _composition_trio_row(('o', 'e', 'r'),
        [w if i < 2 else dict(w, closure='incomplete', accepted=False, convergence_rounds=None)
         for i, w in enumerate(gate_wfs)])
    check('metric gates use independent FAS and closed-workflow evidence denominators',
          legacy_metric_gates(limited_fas) == {'fpcr': 'adequate', 'fas': 'insufficient_evidence', 'convergence': 'adequate'}
          and legacy_metric_gates(limited_closed) == {'fpcr': 'adequate', 'fas': 'adequate', 'convergence': 'insufficient_evidence'})
    close_board = build_composition_leaderboard(
        [conv(f'conv_{i}') for i in range(12)], big_runs,
        [close(f'wf_big{i:03d}') for i in range(20)], now=now)
    close_row = close_board['rows'][0]
    check('real FAS and closure evidence remains visible without FPCR, but is never ranked',
          close_row['fpcr_denominator'] == 0 and close_row['fas_denominator'] == close_row['closed_n'] == 20
          and close_row['display_gate'] == 'insufficient_evidence' and close_row['rank'] is None
          and legacy_metric_gates(close_row) == {'fpcr': 'unavailable', 'fas': 'adequate', 'convergence': 'adequate'}
          and close_row['accept_3r_pct'] == 0.0 and close_row['convergence_given_acceptance_3r_pct'] is None)
    unpriced_board = build_composition_leaderboard(
        [conv(f'conv_{i}') for i in range(12)], [dict(r, cost_api_eq=None) for r in big_runs],
        [close(f'wf_big{i:03d}') for i in range(20)], now=now)
    check('missing cost with adequate FAS/convergence evidence is descriptive-only and unranked',
          unpriced_board['rows'][0]['display_gate'] == 'descriptive_only'
          and unpriced_board['rows'][0]['rank'] is None
          and legacy_metric_gates(unpriced_board['rows'][0]) ==
              {'fpcr': 'unavailable', 'fas': 'descriptive_only', 'convergence': 'descriptive_only'})
    empty_metrics = build_composition_leaderboard([conv('c1')],
        [run('unclosed', workflow_id='wf_unclosed'),
         run('unclosed_v', workflow_id='wf_unclosed', role='review',
             model='rev-a', model_resolved='rev-a')], [], now=now)['insufficient_rows'][0]
    check('only genuinely absent FPCR/FAS/closure evidence is unavailable',
          empty_metrics['display_gate'] == 'unavailable' and empty_metrics['rank'] is None
          and legacy_metric_gates(empty_metrics) == dict.fromkeys(('fpcr', 'fas', 'convergence'), 'unavailable'))
    check('episodes < 3 routed to insufficient_rows',
          len(big_board['insufficient_rows']) == 0 and all(r['episodes_n'] >= 3 for r in big_board['rows']))

    # 12. Stale main outcomes after resume vs fresh ratings.
    oc_convs = [
        conv('c_stale', updated_at=t0 + 200),
        conv('c_fresh', updated_at=t0 + 100),
        conv('c_drift', updated_at=t0 + 100),
        conv('c_stall', updated_at=t0 + 100),
    ]
    oc_map = {
        'c_stale': {'label': 'clean', 'rated_through_updated_at': t0 + 150, 'ts': t0 + 160},
        'c_fresh': {'label': 'clean', 'rated_through_updated_at': t0 + 150, 'ts': t0 + 160},
        'c_drift': {'label': 'drifted', 'rated_through_updated_at': t0 + 150, 'ts': t0 + 160},
        'c_stall': {'label': 'stalled', 'rated_through_updated_at': t0 + 150, 'ts': t0 + 160},
    }
    ocard = build_main_scorecard(oc_convs, [], oc_map, now=now)
    check('stale main outcome after resume excluded from rated_n and listed newest first',
          ocard['rubric']['stale_n'] == 1 and ocard['rubric']['rated_n'] == 3
          and ocard['rubric']['clean_pct'] == 33.33
          and ocard['rubric']['unrated_conversations'][0]['conversation_id'] == 'c_stale'
          and ocard['rubric']['unrated_conversations'][0]['stale'] is True)
    check('main rubric average scores clean=100 drifted=50 stalled=0 and is null without ratings',
          ocard['rubric']['avg_score_points'] == 50.0
          and [_main_rubric([dict(ocard['conversations'][0], outcome_state=label)])['avg_score_points']
               for label in ('clean', 'drifted', 'stalled')] == [100.0, 50.0, 0.0]
          and _main_rubric([])['avg_score_points'] is None)

    # 13. Explicit vs inferred_candidate zero-weight separation.
    inf_runs = [
        run('i1', 'c1', start=t0, dur=60), run('i2', 'c1', start=t0 + 100, dur=60),
        run('i3', 'c1', start=t0 + 1000, dur=60),
    ]
    exp_board = build_composition_leaderboard([conv('c1')], inf_runs, [], provenance='explicit', now=now)
    inf_board = build_composition_leaderboard([conv('c1')], inf_runs, [], provenance='explicit_plus_inferred', now=now)
    check('official rows remain strictly explicit in explicit_plus_inferred mode',
          inf_board['rows'] == exp_board['rows']
          and inf_board['insufficient_rows'] == exp_board['insufficient_rows']
          and inf_board['exploratory_inferred'][0]['scoring_weight'] == 0.0
          and inf_board['exploratory_inferred'][0]['fpcr'] is None
          and inf_board['exploratory_inferred'][0]['fas'] is None
          and inf_board['exploratory_inferred'][0]['rounds'] is None
          and inf_board['exploratory_inferred'][0]['episodes_n'] == 1
          and inf_board['coverage']['inferred_candidate_traces_n'] == 1)

    # 14. Corrupt and cross-conversation workflows excluded.
    corrupt_board = build_composition_leaderboard([conv('c1'), conv('c2')], [
        run('bad1', 'c1', workflow_id='wf_bad001', workflow_meta_conflict=True),
        run('x1', 'c1', workflow_id='wf_cross01'), run('x2', 'c2', workflow_id='wf_cross01'),
        run('mal1', 'c1', workflow_id='bad_id'), run('unl1', 'c1'),
    ], [], now=now)
    check('conflicting, cross-conversation, and malformed workflows excluded',
          corrupt_board['coverage']['excluded_corrupt_workflows_n'] == 3
          and corrupt_board['coverage']['in_window_workflows_n'] == 0
          and corrupt_board['coverage']['unlinked_runs_n'] == 2)

    # 14b. Round-1 P1 regression tests (P1-2..P1-10, P1-12).
    # P1-2: every poison source excludes all member runs, with separate counters.
    p2_runs = [
        run('p1_e', 'c1', workflow_id='wf_pois001', workflow_stage='execute'),
        run('p1_b', 'c1', workflow_id='wf_pois001', workflow_stage='execute', workflow_meta_conflict=True),
        run('p2_e', 'c1', workflow_id='wf_pois002', workflow_stage='execute',
            workflow_meta_conflict_ids=['wf_pois002']),
        run('p3_e', 'c1', workflow_id='wf_pois003', workflow_stage='execute'),
        run('p3_b', 'c1', workflow_id='wf_pois003', workflow_stage='execute', workflow_meta_corrupt=True),
        run('pc_e', 'c1', workflow_id='wf_pclean1', workflow_stage='execute', orchestrator_model='orch-x'),
    ]
    p2_board = build_composition_leaderboard(
        [conv('c1')], p2_runs, [verdict(w) for w in ('wf_pois001', 'wf_pois002', 'wf_pois003', 'wf_pclean1')], now=now)
    check('P1-2 all poison sources exclude every member run with separate counters',
          p2_board['coverage']['excluded_corrupt_workflows_n'] == 3
          and p2_board['coverage']['excluded_corrupt_runs_n'] == 5
          and p2_board['coverage']['in_window_workflows_n'] == 1)

    # P1-3: only conversationId snapshots are authoritative in both scorers.
    p3_card = build_main_scorecard(
        [conv('cx', id_source='scan')], [run('cx_r', 'cx')], {}, now=now)
    p3_fb = build_composition_leaderboard(
        [conv('fbp', id_source='filename_fallback', model='agy-3p/fb-model')],
        [run('fb_e', 'fbp', workflow_id='wf_fb00001', workflow_stage='execute'),
         run('fb_v', 'fbp', workflow_id='wf_fb00001', role='review',
             model='rev-a', model_resolved='rev-a')], [verdict('wf_fb00001')], now=now)
    p3_exp = build_composition_leaderboard(
        [conv('fbp', id_source='filename_fallback', model='agy-3p/fb-model')],
        [run('fb_e2', 'fbp', workflow_id='wf_fb00002', workflow_stage='execute', orchestrator_model='orch-x'),
         run('fb_v2', 'fbp', workflow_id='wf_fb00002', role='review',
             model='rev-a', model_resolved='rev-a', orchestrator_model='orch-x')],
        [verdict('wf_fb00002')], now=now)
    check('P1-3 non-conversationId sources never join or name orchestrator, explicit workflow kept',
          p3_card['conversations'][0]['child_n'] == 0
          and p3_fb['insufficient_rows'][0]['orchestrator'] == 'unknown'
          and p3_fb['coverage']['in_window_workflows_n'] == 1
          and p3_exp['insufficient_rows'][0]['orchestrator'] == 'orch-x')

    # P1-4: thinking precedence (field > suffix > snapshot) and independent merging.
    snap_conv = conv('ct', model='agy-3p/claude-sonnet-4-6', thinking='xhigh')
    a_tonly = _classify_attribution(snap_conv, [run('t1', 'ct', orchestrator_thinking='xhigh')])
    a_suffix = _classify_attribution(conv('ct', model='agy-3p/claude-sonnet-4-6', thinking='unknown'),
                                     [run('t2', 'ct', orchestrator_model='claude-sonnet-4-6 (XHigh)')])
    a_field = _classify_attribution(conv('ct', model='agy-3p/claude-sonnet-4-6', thinking='high'),
                                    [run('t3', 'ct', orchestrator_model='claude-sonnet-4-6 (Low)',
                                         orchestrator_thinking='high')])
    a_suffix_wins = _classify_attribution(conv('ct', model='agy-3p/claude-sonnet-4-6', thinking='low'),
                                          [run('t4', 'ct', orchestrator_model='claude-sonnet-4-6 (XHigh)')])
    a_canon = _classify_attribution(snap_conv, [run('t5', 'ct', orchestrator_model='CLAUDE-SONNET-4-6',
                                                    orchestrator_thinking='xhigh')])
    check('P1-4 thinking-only, suffix, field precedence and canonical slugs merge without unknown',
          a_tonly['attribution'] == 'dispatch_explicit' and a_tonly['model'] == 'claude-sonnet-4-6'
          and a_suffix['thinking'] == 'xhigh' and a_suffix['attribution'] == 'dispatch_explicit'
          and a_field['thinking'] == 'high'
          and a_suffix_wins['attribution'] == 'mixed_or_changed'
          and a_canon['attribution'] == 'dispatch_explicit' and a_canon['model'] == 'claude-sonnet-4-6')

    # P1-5: rated_through=None falls back to rating ts.
    check('P1-5 None rated_through uses rating ts as stale cutoff',
          _outcome_state(conv('cs', updated_at=t0 + 200),
                         {'label': 'clean', 'rated_through_updated_at': None, 'ts': t0 + 160}) == 'stale'
          and _outcome_state(conv('cs', updated_at=t0 + 100),
                             {'label': 'clean', 'rated_through_updated_at': None, 'ts': t0 + 160}) == 'clean')

    # P1-6: estimated intervals censor intersecting gaps but stay out of occupancy.
    p6 = _compute_gap_metrics([
        run('e1', 'c1', start=t0, dur=100), run('e2', 'c1', start=t0 + 200, dur=50),
        run('est', 'c1', start=t0 + 120, dur=60, interval_source='estimated_duration'),
    ], 600.0)
    check('P1-6 estimated interval censors intersecting gap and is excluded from occupancy',
          p6['censored_gap_n'] == 1 and p6['orch_gap_s'] is None and p6['occupied_union_s'] == 150.0)

    # P1-7: terminal closure overrides acceptance; same-round negative spoils first pass.
    exec_rev = [
        run('x_e', 'c1', workflow_id='wf_term001', workflow_stage='execute'),
        run('x_v', 'c1', workflow_id='wf_term001', workflow_stage='review', role='review',
            model='rev-a', model_resolved='rev-a'),
    ]
    rep_abandoned = _replay_workflow('wf_term001', exec_rev,
                                     [verdict('wf_term001', ts=t0 + 100), close('wf_term001', 'abandoned', ts=t0 + 900)])
    rep_same_round = _replay_workflow('wf_term001', exec_rev, [
        verdict('wf_term001', 1, 'changes_required', ts=t0 + 100),
        verdict('wf_term001', 1, 'accepted', ts=t0 + 200)])
    rep_rejected_first = _replay_workflow('wf_term001', exec_rev, [
        verdict('wf_term001', 1, 'rejected', ts=t0 + 100),
        verdict('wf_term001', 1, 'accepted', ts=t0 + 200)])
    check('P1-7 terminal closure overrides accepted and same-round negative yields >=2 rounds, no FPCR/FAS',
          rep_abandoned['accepted'] is False and rep_abandoned['closure'] == 'abandoned'
          and rep_abandoned['fpcr_success'] is False and rep_abandoned['fas_success'] is False
          and rep_same_round['fpcr_success'] is False and rep_same_round['fas_success'] is False
          and (rep_same_round['convergence_rounds'] or 0) >= 2
          and rep_rejected_first['fpcr_success'] is False and (rep_rejected_first['convergence_rounds'] or 0) >= 2)

    # P1-8: verdict references are validated; conclusive r1 reviewer is credited.
    rep_outside = _replay_workflow('wf_term001', exec_rev,
                                    [verdict('wf_term001', review_run_id='outside_run')])
    rep_wrong_stage = _replay_workflow('wf_term001', exec_rev,
                                       [verdict('wf_term001', review_run_id='x_e')])
    rep_bad_artifact = _replay_workflow('wf_term001', exec_rev,
                                        [verdict('wf_term001', artifact_run_ids=['x_v'])])
    p8_runs = [
        run('q_e', 'c1', start=t0, workflow_id='wf_pref001', workflow_stage='execute', orchestrator_model='orch-x'),
        run('q_v1', 'c1', start=t0 + 60, workflow_id='wf_pref001', workflow_stage='review', role='review',
            model='rev-early', model_resolved='rev-early', orchestrator_model='orch-x'),
        run('q_v2', 'c1', start=t0 + 80, workflow_id='wf_pref001', workflow_stage='review', role='review',
            model='rev-late', model_resolved='rev-late', orchestrator_model='orch-x'),
    ]
    p8_board = build_composition_leaderboard([conv('c1')], p8_runs, [
        verdict('wf_pref001', 1, 'changes_required', review_run_id='q_v1', ts=t0 + 100),
        verdict('wf_pref001', 1, 'accepted', review_run_id='q_v2', ts=t0 + 200)], now=now)
    check('P1-8 outside/wrong-stage verdicts quarantined and conclusive reviewer credited',
          rep_outside['quarantined_verdicts_n'] == 1 and rep_outside['fpcr_eligible'] is False
          and rep_wrong_stage['quarantined_verdicts_n'] == 1
          and rep_bad_artifact['quarantined_verdicts_n'] == 1
          and p8_board['insufficient_rows'][0]['first_reviewer'] == 'rev-early')

    inverted_runs = [dict(p8_runs[0], started_at=t0, ended_at=t0 + 300),
                     dict(p8_runs[1], started_at=t0 + 200, ended_at=t0 + 100)]
    inverted = _replay_workflow('wf_pref001', inverted_runs, [])
    check('Engineering Utility rejects a worker end before its own start, even after workflow start',
          inverted['elapsed_s'] is None)

    # P1-9: ok_extended delivered identically for FPCR and FAS via execution_fact.
    p9_runs = [
        run('n_e', 'c1', workflow_id='wf_ext0001', workflow_stage='execute', exit_class='ok_extended',
            orchestrator_model='orch-x'),
        run('n_v', 'c1', start=t0 + 70, workflow_id='wf_ext0001', workflow_stage='review', role='review',
            model='rev-a', model_resolved='rev-a', orchestrator_model='orch-x'),
    ]
    rep_ext = _replay_workflow('wf_ext0001', p9_runs, [verdict('wf_ext0001'), close('wf_ext0001')])
    check('P1-9 literal ok_extended counts for both FPCR delivery and FAS',
          _execution_fact(p9_runs[0]) == 'ok_extended' and rep_ext['fpcr_success'] is True
          and rep_ext['fas_eligible'] is True and rep_ext['fas_success'] is True)

    # P1-10: cluster metrics over FPCR-eligible only; mean not median; gated rows unranked.
    def fake_wf(cid, eligible, success):
        return {'parent_conv_id': cid, 'fpcr_eligible': eligible, 'fpcr_success': success,
                'fas_eligible': eligible, 'fas_success': success, 'accepted': success,
                'convergence_rounds': 1 if success else None, 'closure': 'accepted' if success else 'incomplete',
                'first_r1': 'accepted' if success else 'changes_required', 'runs': [], 'wall_time_s': 0.0,
                'complexity_mode': 'unknown', 'known_cost_api_eq': None}
    p10_row = _composition_trio_row(('orch-x', 'exec-a', 'rev-a'), [
        fake_wf('ca', True, True), fake_wf('cb', True, True), fake_wf('cc', True, False),
        fake_wf('cd', False, False)])
    p10_board = build_composition_leaderboard([conv('c1')], [
        run(f'g{i}_{stage}', 'c1', workflow_id=f'wf_gate00{i}', workflow_stage=stage,
            orchestrator_model='orch-x')
        for i in range(3) for stage in ('execute', 'review')],
        [verdict(f'wf_gate00{i}') for i in range(3)], now=now)
    check('P1-10 eligible-only cluster mean/median/share and rank=None for insufficient gate',
          p10_row['fpcr_conv_n'] == 3 and p10_row['fpcr_max_conv_share'] == 0.3333
          and p10_row['cluster_weighted_fpcr'] == 0.666667 and p10_row['cluster_median_fpcr'] == 1.0
          and p10_board['rows'][0]['display_gate'] == 'insufficient_evidence'
          and p10_board['rows'][0]['rank'] is None)

    # P1-12: malformed types quarantine cleanly instead of raising TypeError.
    p12_board = build_composition_leaderboard([conv('c1'), conv('c2')], [
        run('m_p1', ['c1'], workflow_id='wf_badpar1', workflow_stage='execute'),
        run('m_p2', 'c1', workflow_id='wf_badpar1', workflow_stage='execute'),
        run('m_w', 'c1', workflow_id=['wf_bad']),  # type: ignore[arg-type]
        run('m_r1', 'c1', workflow_id='wf_badrnd1', workflow_stage='execute', workflow_round=True),
        run('m_r2', 'c1', workflow_id='wf_badrnd1', workflow_stage='execute'),
        run('m_d', 'c1', workflow_id='wf_baddep1', workflow_stage='execute', depends_on='not-a-list'),
        run('m_ok', 'c1', workflow_id='wf_ok00001', workflow_stage='execute', orchestrator_model='orch-x'),
    ], [verdict('wf_ok00001')], now=now)
    rep_bad_round_ev = _replay_workflow('wf_term001', exec_rev, [verdict('wf_term001', round_num='1')])  # type: ignore[arg-type]
    check('P1-12 malformed parent/workflow/round/depends_on quarantined without raising',
          p12_board['coverage']['excluded_corrupt_workflows_n'] == 4
          and p12_board['coverage']['excluded_corrupt_runs_n'] == 6
          and p12_board['coverage']['in_window_workflows_n'] == 1
          and rep_bad_round_ev['quarantined_verdicts_n'] == 1)

    # 14c. Round-2 surgical P1 regression tests.
    # R2 P1-1: unvalidated warm_cache_hit_pct=None never re-fabricates 100%.
    r2p1_card = build_main_scorecard(
        [conv('partial', usage={'in_total': 40, 'cache_read': 40, 'cache_write': 0, 'in_uncached': 0},
              warm_cache_hit_pct=None)], [], {}, now=now)
    check('R2 P1-1 partial snapshot with warm_cache_hit_pct=None yields None cache hit, never 100%',
          r2p1_card['conversations'][0]['warm_cache_hit_pct'] is None
          and r2p1_card['model_leaderboard'][0]['warm_cache_hit_pct'] is None)

    # R2 P1-4: display-name slug normalization matches snapshot and dispatch.
    r2p4 = _classify_attribution(
        conv('cs2', model='agy-3p/claude-sonnet-4-6', thinking='xhigh'),
        [run('s1', 'cs2', orchestrator_model='Claude Sonnet 4.6 (XHigh)')])
    check('R2 P1-4 Claude Sonnet 4.6 (XHigh) dispatch matches agy-3p/claude-sonnet-4-6 snapshot',
          r2p4['attribution'] == 'dispatch_explicit' and r2p4['model'] == 'claude-sonnet-4-6'
          and r2p4['thinking'] == 'xhigh')

    # R2 P1-7: accepted -> changes_required -> accepted in round 1 is not first-pass clean.
    rep_r2p7 = _replay_workflow('wf_term001', exec_rev, [
        verdict('wf_term001', 1, 'accepted', ts=t0 + 100),
        verdict('wf_term001', 1, 'changes_required', ts=t0 + 200),
        verdict('wf_term001', 1, 'accepted', ts=t0 + 300)])
    check('R2 P1-7 round-1 accepted->changes_required->accepted earns no FPCR/FAS and >=2 rounds',
          rep_r2p7['fpcr_success'] is False and rep_r2p7['fas_success'] is False
          and (rep_r2p7['convergence_rounds'] or 0) >= 2)

    # R2 P1-8: quarantined verdict referencing executor as reviewer supplies no reviewer.
    r2p8_runs = [run('z_e', 'c1', workflow_id='wf_quar001', workflow_stage='execute',
                     orchestrator_model='orch-x')]
    r2p8_board = build_composition_leaderboard(
        [conv('c1')], r2p8_runs, [verdict('wf_quar001', review_run_id='z_e')], now=now)
    check('R2 P1-8 quarantined executor-as-reviewer verdict never supplies first_reviewer',
          _composition_tuple(r2p8_runs, None, [verdict('wf_quar001', review_run_id='z_e')])[2] == 'no_reviewer'
          and r2p8_board['rows'] == []
          and r2p8_board['insufficient_rows'] == []
          and r2p8_board['coverage']['excluded_no_reviewer_workflows_n'] == 1
          and r2p8_board['coverage']['excluded_incomplete_workflows_n'] == 1)

    # R2 P1-10: gate uses FPCR-eligible convs only (exact counterexample).
    r2_runs, r2_evs = [], []
    for i in range(20):
        wf = f'wf_elg{i:03d}'
        pcid = 'conv_a' if i < 10 else 'conv_b'
        r2_runs.extend([
            run(f'{wf}_e', pcid, start=t0, dur=40, workflow_id=wf, workflow_stage='execute',
                orchestrator_model='orch-x'),
            run(f'{wf}_v', pcid, start=t0 + 50, dur=20, workflow_id=wf, workflow_stage='review',
                role='review', model='rev-a', model_resolved='rev-a', orchestrator_model='orch-x')])
        r2_evs.append(verdict(wf, 1, 'accepted'))
    for i in range(8):
        wf = f'wf_unr{i:03d}'
        r2_runs.extend([
            run(f'{wf}_e', f'other_{i}', start=t0, dur=40, workflow_id=wf, workflow_stage='execute',
                orchestrator_model='orch-x'),
            run(f'{wf}_v', f'other_{i}', start=t0 + 50, dur=20, workflow_id=wf, workflow_stage='review',
                role='review', model='rev-a', model_resolved='rev-a', orchestrator_model='orch-x')])
    r2p10_board = build_composition_leaderboard(
        [conv('conv_a'), conv('conv_b')] + [conv(f'other_{i}') for i in range(8)], r2_runs, r2_evs, now=now)
    r2p10_row = next(r for r in r2p10_board['rows'] + r2p10_board['insufficient_rows'] if r['episodes_n'] == 28)
    check('R2 P1-10 20 eligible across 2 convs + 8 unrated across 8 convs gates insufficient, rank None',
          r2p10_row['fpcr_denominator'] == 20 and r2p10_row['fpcr_conv_n'] == 2
          and r2p10_row['conv_n'] == 10 and r2p10_row['display_gate'] == 'insufficient_evidence'
          and r2p10_row['rank'] is None)

    # R2 P1-12: agent-budget.load_runs(workflow_id=[]) end-to-end quarantine.
    r2_scratch = os.environ.get('AGY_SCRATCH')
    if r2_scratch and os.path.isdir(r2_scratch):
        with tempfile.TemporaryDirectory(dir=r2_scratch) as td2:
            ledger_events = [
                {'ev': 'start', 'run_id': 'r_bad', 'ts': base, 'parent_conv_id': 'c1',
                 'workflow_id': [], 'model': 'exec-a'},
                {'ev': 'end', 'run_id': 'r_bad', 'ts': base + 60, 'exit_code': 0},
                {'ev': 'start', 'run_id': 'r_clean', 'ts': base, 'parent_conv_id': 'c1',
                 'workflow_id': 'wf_load001', 'workflow_stage': 'execute',
                 'orchestrator_model': 'orch-x', 'model': 'exec-a'},
                {'ev': 'end', 'run_id': 'r_clean', 'ts': base + 60, 'exit_code': 0},
            ]
            with open(os.path.join(td2, 'ledger.jsonl'), 'w', encoding='utf-8') as fh:
                for ev2 in ledger_events:
                    fh.write(json.dumps(ev2) + '\n')
            old_budget_dir = os.environ.get('AGY_BUDGET_DIR')
            os.environ['AGY_BUDGET_DIR'] = td2
            try:
                loaded_runs = _load_sibling('agent_budget', 'agent-budget.py').load_runs(limit=None, now=now)
            finally:
                if old_budget_dir is None:
                    os.environ.pop('AGY_BUDGET_DIR', None)
                else:
                    os.environ['AGY_BUDGET_DIR'] = old_budget_dir
            bad_loaded = next(r for r in loaded_runs if r.get('run_id') == 'r_bad')
            r2p12_board = build_composition_leaderboard(
                [conv('c1')], loaded_runs, [verdict('wf_load001')], now=now)
            check('R2 P1-12 load_runs workflow_id=[] feeds board as corrupt, not ordinary unlinked',
                  bad_loaded.get('workflow_id_corrupt') is True
                  and r2p12_board['coverage']['excluded_corrupt_runs_n'] == 1
                  and r2p12_board['coverage']['excluded_corrupt_n'] == 1
                  and r2p12_board['coverage']['unlinked_runs_n'] == 0
                  and r2p12_board['coverage']['in_window_workflows_n'] == 1)

    # 14b. Observation-only native runs: counted in Main Scorecard, excluded from Composition.
    native_runs = [
        run('nat1', 'c1', start=t0, dur=100, adapter='agy-native'),
        run('nat2', 'c1', start=t0 + 50, dur=100, adapter='agy-native'),
        run('nat3', 'c1', start=t0 + 200, dur=50, telemetry_only=True),
    ]
    native_card = build_main_scorecard([conv('c1')], native_runs, {}, now=now)
    native_row = native_card['model_leaderboard'][0]
    native_conv = native_card['conversations'][0]
    check('Main Scorecard counts linked native subagents in orchestrated_n/child_runs_n/orch_gap_s',
          native_row['orchestrated_n'] == 1 and native_row['child_runs_n'] == 3
          and native_conv['child_n'] == 3 and native_conv['orch_gap_s'] == 50.0
          and native_conv['parallelism_ratio'] == 1.25
          and native_card['coverage']['linked_child_runs_n'] == 3)
    check('Main Scorecard verified linkage ignores unlinked native runs',
          build_main_scorecard([conv('c1')], [run('natx', None, adapter='agy-native')], {}, now=now)['coverage']['linked_child_runs_n'] == 0)
    comp_ext = [
        run('ce1', 'c1', start=t0, dur=50, workflow_id='wf_extcomp1', workflow_stage='execute',
            orchestrator_model='orch-x', model='exec-a', model_resolved='exec-a'),
        run('cv1', 'c1', start=t0 + 60, dur=30, workflow_id='wf_extcomp1', workflow_stage='review',
            role='review', orchestrator_model='orch-x', model='rev-a', model_resolved='rev-a'),
    ]
    comp_events = [verdict('wf_extcomp1'), close('wf_extcomp1')]
    comp_before = build_composition_leaderboard([conv('c1')], comp_ext, comp_events, provenance='explicit_plus_inferred', now=now)
    comp_native = [
        run('cne1', 'c1', start=t0, dur=50, workflow_id='wf_natcomp1', workflow_stage='execute',
            adapter='agy-native', orchestrator_model='orch-x', model='exec-native', model_resolved='exec-native'),
        run('cnv1', 'c1', start=t0 + 60, dur=30, workflow_id='wf_natcomp1', workflow_stage='review',
            role='review', telemetry_only=True, orchestrator_model='orch-x', model='rev-native', model_resolved='rev-native'),
        run('cnu1', 'c1', start=t0 + 200, dur=50, adapter='agy-native', model='exec-native', model_resolved='exec-native'),
        run('cnu2', 'c1', start=t0 + 260, dur=50, telemetry_only=True, model='rev-native', model_resolved='rev-native'),
    ]
    comp_after = build_composition_leaderboard(
        [conv('c1')], comp_ext + comp_native, comp_events + [verdict('wf_natcomp1'), close('wf_natcomp1')],
        provenance='explicit_plus_inferred', now=now)
    check('Composition Leaderboard excludes observation-only native rows from scored trios',
          comp_before == comp_after
          and all('native' not in (r.get('initial_executor') or '') and 'native' not in (r.get('first_reviewer') or '')
                  for r in comp_after['rows'] + comp_after['insufficient_rows'] + comp_after['exploratory_inferred']))

    # Step 2. Independent Engineering Utility v2 index and compact primitives.
    defaults = _build_utility_baselines([])
    check('utility v2 defaults expose frozen global scales, weights, and unchanged thresholds',
          DEFAULT_UTILITY_CONFIG == DEFAULT_UTILITY_CONFIG_PUBLIC == {
              'metric_version': 'v2', 't_scale_s': 600.0, 'c_scale_usd': 5.0,
              'q_r1': 1.0, 'q_r2': .85, 'q_r3': .70, 'q_r4_plus': .40, 'q_failed': 0.0,
              'alpha_time': .09, 'beta_cost': .06, 'min_workflows': 20, 'min_convs': 10,
              'max_conv_share': .25, 'min_closure_coverage': .90, 'max_ci_width_pts': 20.0}
          and defaults == {tier: {'t_ref_s': 600., 'c_ref_usd': 5., 'source': 'frozen', 'sample_n': 0}
                           for tier in ('L1', 'L2', 'L3', 'L4', 'unknown')})
    frozen_runs = [run('intake', complexity_tier='L2', workflow_stage='execute', workflow_round=1),
                   run('later-fix', start=t0 + 100, complexity_tier='L4', workflow_stage='fix', workflow_round=2)]
    frozen = _replay_workflow('wf_frozen01', frozen_runs, [verdict('wf_frozen01', 2)])
    check('utility intake tier freezes R1 L2 despite a later L4 fix and legacy L4 mode',
          frozen['intake_complexity_tier'] == 'L2' and frozen['complexity_mode'] == 'L4')
    tie_runs = [run('z', start=10, complexity_tier='L2'), run('a', start=10, complexity_tier='L4'),
                run('b', start=20, complexity_tier='L3')]
    check('utility intake ties choose highest tier regardless of run id or input order',
          _intake_complexity_tier(tie_runs) == _intake_complexity_tier(list(reversed(tie_runs))) == 'L4')
    check('utility intake prefers initial executors over earlier reviews and later initials',
          _intake_complexity_tier([run('review', start=t0 - 100, role='review', complexity_tier='L4'),
                                  *frozen_runs, run('late-initial', start=t0 + 200, complexity_tier='L3')]) == 'L2')
    check('utility intake falls back only to R1 runs when no initial executor exists, then unknown',
          _intake_complexity_tier([run('bad-tier', start=0, role='review', complexity_tier='bad'),
                                  run('fallback', start=5, role='review', complexity_tier='L1'),
                                  run('fix', start=10, workflow_round=2, complexity_tier='L4')]) == 'L1'
          and _intake_complexity_tier([{'complexity_tier': []}, {}]) == 'unknown'
          and _intake_complexity_tier([]) == 'unknown')
    check('utility intake supports ts fallback and a factual epoch-zero start',
          _intake_complexity_tier([run('zero', start=0, ts=99, complexity_tier='L1'),
                                  run('one', start=1, complexity_tier='L4')]) == 'L1'
          and _intake_complexity_tier([run('ts-only', start=None, ts=5, complexity_tier='L2'),
                                      run('later', start=10, complexity_tier='L4')]) == 'L2')
    elapsed_runs = [run('elapsed-a', start=t0, dur=50),
                    run('elapsed-b', start=t0 + 200, dur=50)]
    elapsed_wf = _replay_workflow('wf_elapsed1', elapsed_runs, [verdict('wf_elapsed1'), close('wf_elapsed1')])
    check('utility elapsed includes worker idle gaps and closure lag, not occupied wall time',
          elapsed_wf['elapsed_s'] == 500.0 and elapsed_wf['wall_time_s'] == 100.0)
    check('utility elapsed without close uses latest terminal run end',
          _replay_workflow('wf_elapsed1', elapsed_runs, [verdict('wf_elapsed1')])['elapsed_s'] == 250.0)
    check('utility elapsed supports duration and ts fallback without changing wall-time union',
          _replay_workflow('wf_elapsed1', [run('duration', start=None, ts=0, dur=10, ended_at=None)],
                           [])['elapsed_s'] == 10.0
          and _replay_workflow('wf_elapsed1', [run('duration', start=0, dur=10, ended_at=None)],
                               [])['wall_time_s'] == 10.0)
    check('utility elapsed rejects pre-start endpoints instead of fabricating zero-time work',
          _replay_workflow('wf_elapsed1', [run('negative', start=100, ended_at=90)],
                           [close('wf_elapsed1', ts=50)])['elapsed_s'] is None)
    check('utility elapsed needs both an observed start and end',
          _replay_workflow('wf_elapsed1', [run('undated', start=None, ended_at=None, dur=None)],
                           [close('wf_elapsed1')])['elapsed_s'] is None
          and _replay_workflow('wf_elapsed1', [run('open', dur=None)], [])['elapsed_s'] is None)
    check('utility replay complete cost is distinct from known partial cost',
          elapsed_wf['cost_complete'] is True and elapsed_wf['total_cost_api_eq'] == .2
          and replay_cost['cost_complete'] is False and replay_cost['total_cost_api_eq'] is None
          and replay_cost['known_cost_api_eq'] == .25
          and _replay_workflow('wf_empty001', [], [])['cost_complete'] is False
          and _replay_workflow('wf_zero0001', [run('free', cost_api_eq=0)], [])['total_cost_api_eq'] == 0.0)

    def utility_wf(outcome='r1', cid='u', elapsed=0.0, cost=0.0, tier='L1', **kw):
        return {'parent_conv_id': cid, 'utility_outcome': outcome, 'elapsed_s': elapsed,
                'total_cost_api_eq': cost, 'cost_complete': True, 'intake_complexity_tier': tier,
                'closure': 'incomplete' if outcome == 'incomplete' else 'accepted' if outcome != 'failed' else 'abandoned',
                **kw}

    def utility(wfs, config=DEFAULT_UTILITY_CONFIG):
        return _compute_engineering_utility(wfs, defaults, config)

    for rnd, outcome, expected in ((1, 'r1', 100.), (2, 'r2', 85.), (3, 'r3', 70.),
                                   (4, 'r4_plus', 40.), (7, 'r4_plus', 40.)):
        replay = _replay_workflow('wf_formula1', [run('formula', dur=0, cost_api_eq=0, complexity_tier='L1')],
                                  [verdict('wf_formula1', rnd)])
        summary = utility([replay])
        check(f'utility exact R{rnd} quality weight and outcome',
              replay['utility_outcome'] == outcome and summary['score'] == expected
              and summary['pooled_score'] == expected and summary['round_counts'][outcome] == 1)
    for label in ('abandoned', 'execution_failed', 'cancelled'):
        failed_wf = _replay_workflow('wf_failed01', [run('failed', dur=60)],
                                     [verdict('wf_failed01'), close('wf_failed01', label)])
        check(f'utility {label} overrides acceptance and scores zero',
              failed_wf['utility_outcome'] == 'failed' and utility([failed_wf])['score'] == 0.0)
    for outcome, elapsed, cost, expected in (
            ('r1', 537., 3.50, 93.27875213409902),
            ('r1', 732., 4.52, 92.20531455825574),
            ('r2', 547., .68, 80.74118029888135),
            ('r1', 0., 0., 100.), ('r1', 600., 5., 92.5),
            ('r1', 1e9, 1e9, 85.00000542999676)):
        check(f'utility v2 exact bounded worked example: {outcome}/{elapsed}/{cost}',
              abs(utility([utility_wf(outcome, elapsed=elapsed, cost=cost)])['score'] - expected) < 1e-6)
    check('utility v2 applies independent half-saturation time and cost discounts',
          utility([utility_wf(elapsed=600)])['score'] == 95.5
          and utility([utility_wf(cost=5)])['score'] == 97.)
    tier_scores = [utility([utility_wf(tier=tier, elapsed=537, cost=3.50)])['score'] for tier in defaults]
    check('utility v2 has zero classification bonus across L1-L4 and unknown',
          all(score == 93.278752 for score in tier_scores))
    check('utility v2 ignores even stale tier references and accepts absent reference metadata',
          _compute_engineering_utility([utility_wf(elapsed=537, cost=3.50)], {})['score'] == tier_scores[0]
          and _compute_engineering_utility([utility_wf(elapsed=537, cost=3.50)],
                                          {'L1': {'t_ref_s': 1., 'c_ref_usd': .001}})['score'] == tier_scores[0])
    for scale in (None, 'invalid', 0., -1., float('nan'), float('inf'), float('-inf')):
        check(f'utility v2 invalid half-saturation scales fall back: {scale}',
              utility([utility_wf(elapsed=600, cost=5)],
                      {**DEFAULT_UTILITY_CONFIG, 't_scale_s': scale})['score'] == 92.5
              and utility([utility_wf(elapsed=600, cost=5)],
                          {**DEFAULT_UTILITY_CONFIG, 'c_scale_usd': scale})['score'] == 92.5)
    check('utility v2 missing scales/version use frozen defaults; custom scales/version remain explicit',
          utility([utility_wf(elapsed=600, cost=5)],
                  {k: v for k, v in DEFAULT_UTILITY_CONFIG.items()
                   if k not in ('t_scale_s', 'c_scale_usd', 'metric_version')})['score'] == 92.5
          and utility([])['metric_version'] == 'v2'
          and utility([utility_wf(elapsed=300, cost=1)],
                      {**DEFAULT_UTILITY_CONFIG, 't_scale_s': '300', 'c_scale_usd': '1',
                       'metric_version': 3})['metric_version'] == '3'
          and utility([utility_wf(elapsed=300, cost=1)],
                      {**DEFAULT_UTILITY_CONFIG, 't_scale_s': '300', 'c_scale_usd': '1'})['score'] == 92.5)
    bounds = {'r1': (85., 100.), 'r2': (72.25, 85.), 'r3': (59.5, 70.),
              'r4_plus': (34., 40.), 'failed': (0., 0.)}
    for outcome, (lower, upper) in bounds.items():
        check(f'utility v2 default outcome bounds: {outcome}',
              utility([utility_wf(outcome)])['score'] == upper
              and lower <= utility([utility_wf(outcome, elapsed=1e9, cost=1e9)])['score'] <= upper)
    check('utility v2 preserves adjacent-round quality dominance even at extreme expense',
          all(utility([utility_wf(better, elapsed=1e9, cost=1e9)])['score']
              >= utility([utility_wf(worse)])['score']
              for better, worse in zip(bounds, list(bounds)[1:]))
          and bounds['r2'][0] > bounds['r3'][1]
          and math.isclose(DEFAULT_UTILITY_CONFIG['alpha_time'] + DEFAULT_UTILITY_CONFIG['beta_cost'],
                           min(1 - DEFAULT_UTILITY_CONFIG[f'q_{b}'] / DEFAULT_UTILITY_CONFIG[f'q_{a}']
                               for a, b in zip(list(bounds)[:4], list(bounds)[1:4]))))
    excluded = utility([close_only, replay_cost, utility_wf('incomplete')])
    check('utility close-only acceptance never fabricates R1 and missing costs are excluded',
          close_only['utility_outcome'] == 'accepted_unknown_round'
          and excluded['excluded_unknown_round_n'] == 1 and excluded['eligible_n'] == 0
          and excluded['round_counts']['incomplete'] == 2 and excluded['cost_complete_n'] == 2
          and excluded['gate'] == 'unavailable')
    check('utility excludes missing, nonfinite, negative and boolean elapsed/cost primitives',
          utility([utility_wf(elapsed=v) for v in (None, float('nan'), float('inf'), -1., True)]
                  + [utility_wf(cost=v) for v in (None, float('nan'), float('inf'), -1., True)])['eligible_n'] == 0)
    check('utility permits custom quality and penalty weights and clamps score to 0-100',
          utility([utility_wf('r2', elapsed=600)],
                  {**DEFAULT_UTILITY_CONFIG, 'q_r2': .5, 'alpha_time': 1., 'beta_cost': 1.})['score'] == 25.
          and utility([utility_wf('r2', elapsed=1200, cost=10)],
                      {**DEFAULT_UTILITY_CONFIG, 'alpha_time': 1., 'beta_cost': 1.})['score'] == 0.
          and utility([utility_wf()], {**DEFAULT_UTILITY_CONFIG, 'q_r1': 2.})['score'] == 100.
          and utility([utility_wf()], {**DEFAULT_UTILITY_CONFIG, 'q_r1': -1.})['score'] == 0.)
    component_summary = utility([utility_wf('r1', 'a', elapsed=600, cost=5) for _ in range(3)]
                                + [utility_wf('r2', 'b', cost=5), utility_wf('failed', None)])
    check('utility components use equal-conversation weights and exclude unclustered episodes',
          component_summary['components'] == {'outcome_pts': 92.5, 'time_deduct_pts': 2.25,
                                               'cost_deduct_pts': 2.775}
          and component_summary['score'] == 87.475
          and abs(component_summary['components']['outcome_pts']
                  - component_summary['components']['time_deduct_pts']
                  - component_summary['components']['cost_deduct_pts'] - component_summary['score']) < 1e-6)
    clamped_summary = utility([utility_wf()], {**DEFAULT_UTILITY_CONFIG, 'q_r1': 2.})
    check('utility components honestly retain raw pre-clamp values for custom weights',
          clamped_summary['score'] == 100.
          and clamped_summary['components'] == {'outcome_pts': 200., 'time_deduct_pts': 0., 'cost_deduct_pts': 0.})
    check('utility components are null without conversation clusters, including unclustered-only data',
          utility([])['components'] is None and utility([utility_wf(cid=None)])['components'] is None)
    clustered = utility([utility_wf('r1', 'a') for _ in range(3)] + [utility_wf('failed', 'b')])
    check('utility equal-conversation mean differs from pooled episode mean under fanout',
          clustered['score'] == 50. and clustered['pooled_score'] == 75.
          and clustered['conv_n'] == 2 and clustered['eligible_n'] == 4
          and clustered['max_conv_share'] == .75)
    check('utility Student-t df=1 CI is clipped to score bounds',
          clustered['ci_low'] == 0. and clustered['ci_high'] == 100. and clustered['ci_width'] == 100.)
    ci_config = {**DEFAULT_UTILITY_CONFIG, 'q_r1': .80, 'q_r2': .85, 'q_r3': .90}
    small_ci_wfs = [utility_wf(o, o) for o in ('r1', 'r2', 'r3')]
    small_ci = utility(small_ci_wfs, ci_config)
    expected_margin = 4.3026527297 * 5. / math.sqrt(3)
    check('utility exact Student-t df=2 CI uses sample standard deviation of conversation means',
          small_ci['score'] == 85. and abs(small_ci['ci_low'] - (85. - expected_margin)) < 1e-6
          and abs(small_ci['ci_high'] - (85. + expected_margin)) < 1e-6
          and abs(small_ci['ci_width'] - 2 * expected_margin) < 1e-6)
    for n, critical in ((31, 2.0422724563), (32, 2.0395116989197106)):
        many_ci = utility([utility_wf('r1' if i % 2 else 'r2', str(i)) for i in range(n)])
        values = [100. if i % 2 else 85. for i in range(n)]
        mean = sum(values) / n
        margin = critical * math.sqrt(sum((v - mean) ** 2 for v in values) / (n - 1) / n)
        check(f'utility CI critical-value boundary conv_n={n}',
              abs(many_ci['ci_low'] - (mean - margin)) < 1e-6
              and abs(many_ci['ci_high'] - (mean + margin)) < 1e-6)
    check('utility fewer than two conversations has no CI, including all-unclustered evidence',
          all(utility([utility_wf(cid=cid)])[k] is None
              for cid in ('one', None) for k in ('ci_low', 'ci_high', 'ci_width')))
    unclustered = utility([utility_wf('r1', 'a'), utility_wf('failed', None)])
    check('utility unclustered workflows enter pooled score but never the cluster mean',
          unclustered['score'] == 100. and unclustered['pooled_score'] == 50.
          and unclustered['unclustered_n'] == 1 and unclustered['gate'] == 'insufficient_evidence'
          and utility([utility_wf(cid=None)])['score'] is None
          and utility([utility_wf(cid=None)])['pooled_score'] == 100.)
    adequate_wfs = [utility_wf(cid=f'cluster{i % 10}') for i in range(20)]
    check('utility strict gate transitions unavailable -> insufficient -> descriptive -> adequate',
          [utility(w)['gate'] for w in ([], adequate_wfs[:19],
              adequate_wfs + [utility_wf('incomplete') for _ in range(3)], adequate_wfs)] ==
          ['unavailable', 'insufficient_evidence', 'descriptive_only', 'adequate'])
    check('utility independently enforces minimum conversations and unclustered exclusion',
          utility([utility_wf(cid=f'c{i % 9}') for i in range(20)])['gate'] == 'insufficient_evidence'
          and utility(adequate_wfs + [utility_wf(cid=None)])['gate'] == 'insufficient_evidence')
    share_boundary = [utility_wf(cid='dominant') for _ in range(5)] + [utility_wf(cid=f'other{i}') for i in range(15)]
    check('utility 25-percent share boundary is inclusive; dominance beyond it is descriptive',
          utility(share_boundary)['gate'] == 'adequate'
          and utility([*share_boundary[:5], utility_wf(cid='dominant'), *share_boundary[6:]])['gate'] == 'descriptive_only')
    check('utility eligibility coverage, not merely closure coverage, gates missing cost/unknown rounds',
          utility(adequate_wfs + [utility_wf('accepted_unknown_round') for _ in range(3)])['gate'] == 'descriptive_only'
          and utility(adequate_wfs + [utility_wf(cost_complete=False) for _ in range(3)])['closure_coverage_pct'] == 100.
          and utility(adequate_wfs + [utility_wf(cost_complete=False) for _ in range(3)])['gate'] == 'descriptive_only')
    check('utility 90-percent eligible coverage boundary is inclusive',
          utility(adequate_wfs[:18] + [utility_wf('incomplete') for _ in range(2)],
                  {**DEFAULT_UTILITY_CONFIG, 'min_workflows': 18})['gate'] == 'adequate')
    wide_utility_wfs = [utility_wf('r1' if i % 2 else 'failed', f'c{i % 10}') for i in range(20)]
    check('utility wide clustered CI is descriptive-only and custom width can permit it',
          utility(wide_utility_wfs)['gate'] == 'descriptive_only'
          and utility(wide_utility_wfs, {**DEFAULT_UTILITY_CONFIG, 'max_ci_width_pts': 100.})['gate'] == 'adequate')
    exact_ci_width = (85. + expected_margin) - (85. - expected_margin)
    exact_width_config = {**ci_config, 'min_workflows': 3, 'min_convs': 3, 'max_conv_share': 1.,
                          'max_ci_width_pts': exact_ci_width}
    check('utility CI width gate uses a strict greater-than threshold',
          utility(small_ci_wfs, exact_width_config)['gate'] == 'adequate'
          and utility(small_ci_wfs, {**exact_width_config, 'max_ci_width_pts': 2 * expected_margin - .001})['gate'] == 'descriptive_only')
    check('utility custom thresholds can change evidence gate without changing score',
          utility(adequate_wfs[:2], {**DEFAULT_UTILITY_CONFIG, 'min_workflows': 2, 'min_convs': 2,
                                   'max_conv_share': .5})['gate'] == 'adequate'
          and utility(adequate_wfs[:2])['score'] == 100.)
    empty_utility = utility([])
    check('utility empty summary is unavailable with null coverage, scores, and CI',
          empty_utility['gate'] == 'unavailable' and empty_utility['score'] is None
          and empty_utility['pooled_score'] is None and empty_utility['max_conv_share'] == 0.
          and empty_utility['closure_coverage_pct'] is None and empty_utility['eligible_coverage_pct'] is None
          and empty_utility['round_counts'] == dict.fromkeys(UTILITY_OUTCOMES, 0))

    for tier_name in ('L1', 'L2', 'L3', 'L4', 'unknown'):
        reference_wfs = [utility_wf(tier=tier_name, elapsed=10. * (i + 1), cost=.01 * (i + 1)) for i in range(10)]
        slow_wfs = [utility_wf(tier=tier_name, elapsed=1e9, cost=1e9) for _ in range(25)]
        before = _build_utility_baselines(reference_wfs[:9])
        at_ten = _build_utility_baselines(reference_wfs)
        after = _build_utility_baselines(reference_wfs + slow_wfs)
        check(f'utility {tier_name} scales remain frozen at nine, ten and after 25 slow expensive episodes',
              all(refs[tier_name] == {'t_ref_s': 600., 'c_ref_usd': 5., 'source': 'frozen', 'sample_n': n}
                  for refs, n in ((before, 9), (at_ten, 10), (after, 35)))
              and all(_compute_engineering_utility([wf], before)['score']
                      == _compute_engineering_utility([wf], at_ten)['score']
                      == _compute_engineering_utility([wf], after)['score'] for wf in reference_wfs))
    invalid_refs = [utility_wf(**{'elapsed': 60., 'cost': .05, **kw}) for kw in (
        {'outcome': 'incomplete'}, {'elapsed': 0}, {'elapsed': float('nan')},
        {'cost': 0}, {'cost': float('inf')}, {'cost_complete': False},
        {'elapsed': -1}, {'cost': -1})]
    check('utility baselines reject incomplete, unpriced, nonfinite, zero and negative reference pairs',
          _build_utility_baselines(invalid_refs)['L1']['sample_n'] == 0)
    check('utility tiny observed reference pairs never shrink frozen scales',
          _build_utility_baselines([utility_wf(elapsed=.1, cost=.0001) for _ in range(10)])['L1'] ==
          {'t_ref_s': 600., 'c_ref_usd': 5., 'source': 'frozen', 'sample_n': 10})
    check('utility baseline samples include factual failures but exclude unknown-round acceptances',
          _build_utility_baselines([utility_wf('failed', elapsed=60, cost=.1),
                                    utility_wf('accepted_unknown_round', elapsed=60, cost=.1)])['L1']['sample_n'] == 1)
    stable_runs = [run(f'stable{i}', f'c{i % 10}', workflow_id=f'wf_stable{i:03d}', complexity_tier='L2',
                       workflow_round=1) for i in range(10)]
    stable_runs += [run('stable-fix', 'c0', workflow_id='wf_stable000', start=t0 + 100,
                        workflow_stage='fix', workflow_round=2, complexity_tier='L4')]
    stable_events = [verdict(f'wf_stable{i:03d}') for i in range(10)]
    stable_all = build_composition_leaderboard([], stable_runs, stable_events, now=now)
    stable_l2 = build_composition_leaderboard([], stable_runs, stable_events, complexity_tier='L2', now=now)
    stable_main = build_main_scorecard([], stable_runs, {}, tier='solo', now=now, workflow_events=stable_events)
    check('utility baselines stay frozen before composition tier filtering and Main conversation filtering',
          stable_all['utility_config'] == stable_l2['utility_config'] == stable_main['utility_config']
          and stable_all['utility_config']['baselines']['L2']['source'] == 'frozen'
          and stable_all['utility_config']['baselines']['L2']['sample_n'] == 10
          and stable_l2['coverage']['in_window_workflows_n'] == 9)
    check('utility Main baseline includes in-window explicit workflows even without parents or snapshots',
          build_main_scorecard([], [dict(r, parent_conv_id=None) for r in stable_runs], {}, now=now,
                               workflow_events=stable_events)['utility_config'] == stable_all['utility_config'])
    check('utility payload exposes shared default config at top level and both scorecards',
          bridge_eng['utility_config'] == bridge_eng['main']['utility_config'] == bridge_eng['compositions']['utility_config']
          and 'baselines' in bridge_eng['utility_config'])
    check('utility is unavailable without explicit workflow evidence, never substituted from child success',
          default_eng['engineering_utility']['gate'] == no_children['engineering_utility']['gate'] == 'unavailable'
          and default_eng['utility_episodes'] == no_children['utility_episodes'] == [])

    independent_convs = [conv(f'ind{i}', model='model-a' if i < 5 else 'model-b') for i in range(10)]
    independent_runs = [run(f'ind{i}', f'ind{i}', workflow_id=f'wf_ind{i:03d}') for i in range(10)]
    independent_outcomes = {f'ind{i}': {'label': 'clean' if i < 5 else 'drifted', 'ts': now} for i in range(10)}
    independent_events = [close(f'wf_ind{i:03d}', 'abandoned') if i < 5 else verdict(f'wf_ind{i:03d}') for i in range(10)]
    independent_card = build_main_scorecard(independent_convs, independent_runs, independent_outcomes,
                                            now=now, workflow_events=independent_events)
    independent_rows = {r['model']: r for r in independent_card['model_leaderboard']}
    check('utility Main ranking remains human-rubric based even when engineering scores reverse it',
          independent_rows['model-a']['rank'] == 1 and independent_rows['model-a']['clean_pct'] == 100.
          and independent_rows['model-a']['engineering_utility']['score'] == 0.
          and independent_rows['model-b']['rank'] == 2 and independent_rows['model-b']['clean_pct'] == 0.
          and independent_rows['model-b']['engineering_utility']['score'] == 99.064171)
    inverse_events = [verdict(f'wf_ind{i:03d}') if i < 5 else close(f'wf_ind{i:03d}', 'abandoned') for i in range(10)]
    inverse_card = build_main_scorecard(independent_convs, independent_runs, independent_outcomes,
                                       now=now, workflow_events=inverse_events)
    check('utility changing engineering evidence never changes Main rank, clean_pct or human rubric',
          [(r['model'], r['rank'], r['clean_pct']) for r in independent_card['model_leaderboard']] ==
          [(r['model'], r['rank'], r['clean_pct']) for r in inverse_card['model_leaderboard']]
          and independent_card['rubric'] == inverse_card['rubric'])
    human_changed = build_main_scorecard(independent_convs, independent_runs, {},
                                        now=now, workflow_events=independent_events)
    check('utility changing human ratings never changes engineering summaries or episode primitives',
          all(r['engineering_utility'] == independent_rows[r['model']]['engineering_utility']
              and r['utility_episodes'] == independent_rows[r['model']]['utility_episodes']
              for r in human_changed['model_leaderboard']))
    check('utility Main private replay lists never leak into public conversation records',
          all('_workflows' not in r for r in independent_card['conversations']))
    mixed_utility = build_main_scorecard(attr_convs, attr_runs, {}, now=now, workflow_events=[])['mixed_or_changed']
    check('utility fields are also present on Main mixed-model rows without ranking them',
          mixed_utility['rank'] is None and mixed_utility['engineering_utility']['gate'] == 'unavailable'
          and mixed_utility['utility_episodes'] == [] and mixed_utility['utility_episodes_truncated'] is False)

    def expand_utility_episodes(episodes):
        return [{'parent_conv_id': f"cluster{e['c']}" if e['c'] is not None else None,
                 'utility_outcome': e['o'], 'elapsed_s': e['t'], 'total_cost_api_eq': e['usd'],
                 'cost_complete': e['cc'], 'intake_complexity_tier': e['tier'],
                 'closure': 'incomplete' if e['o'] == 'incomplete' else 'accepted'} for e in episodes]

    for surface, utility_row, refs in (
            ('composition', eng_trios['rows'][0], eng_trios['utility_config']['baselines']),
            ('Main', eng_row, eng_card['utility_config']['baselines'])):
        recomputed = _compute_engineering_utility(expand_utility_episodes(utility_row['utility_episodes']), refs)
        check(f'utility compact {surface} episodes exactly reproduce backend summary and gate',
              recomputed == utility_row['engineering_utility']
              and utility_row['utility_episodes_truncated'] is False
              and all(set(e) == {'c', 'o', 't', 'usd', 'cc', 'tier'} for e in utility_row['utility_episodes']))
        custom = {**DEFAULT_UTILITY_CONFIG, 'q_r2': .25, 'alpha_time': .5, 'beta_cost': .25}
        check(f'utility compact {surface} episodes support live custom-weight recomputation',
              _compute_engineering_utility(expand_utility_episodes(utility_row['utility_episodes']), refs, custom)['score']
              != utility_row['engineering_utility']['score'])
    check('utility Main and composition agree exactly for identical explicit workflow cohorts',
          eng_row['engineering_utility'] == eng_trios['rows'][0]['engineering_utility']
          and eng_row['utility_episodes'] == eng_trios['rows'][0]['utility_episodes'])
    check('utility composition gate is additive and never replaces the existing display gate',
          all(r['metric_gates']['utility'] == r['engineering_utility']['gate']
              for b in (eng_trios, big_board, close_board, unpriced_board)
              for r in b['rows'] + b['insufficient_rows'])
          and close_row['engineering_utility']['gate'] == 'unavailable'
          and close_row['display_gate'] == 'insufficient_evidence')
    compact_wfs = [utility_wf(cid=None if i == 0 else f'c{i % 3}', elapsed=60.123456, cost=.123456789,
                               workflow_id=f'wf_compact{i:03d}', _utility_ts=i) for i in range(501)]
    compact = _utility_row_fields(list(reversed(compact_wfs)), defaults)
    check('utility compact episodes retain 500 most recent workflows while backend aggregates all',
          len(compact['utility_episodes']) == 500 and compact['utility_episodes_truncated'] is True
          and compact['engineering_utility']['eligible_n'] == 501
          and compact['engineering_utility']['unclustered_n'] == 1
          and compact['utility_episodes'][0] == {'c': 0, 'o': 'r1', 't': 60.123, 'usd': .123457, 'cc': True, 'tier': 'L1'}
          and all(e['c'] is not None for e in compact['utility_episodes']))
    compact_full = _utility_row_fields(compact_wfs[:500], defaults)
    check('utility compact cluster indices are shared per conversation, with None for unclustered',
          compact_full['utility_episodes_truncated'] is False
          and compact_full['utility_episodes'][-1]['c'] is None
          and [e['c'] for e in compact_full['utility_episodes'][:6]] == [0, 1, 2, 0, 1, 2])
    check('utility episode order and cluster numbering are deterministic under input reversal',
          _utility_row_fields(compact_wfs, defaults) == compact)
    utility_inputs = copy.deepcopy((DEFAULT_UTILITY_CONFIG, defaults, adequate_wfs))
    _utility_row_fields(adequate_wfs, defaults)
    _build_utility_baselines(adequate_wfs)
    check('utility scoring and baseline helpers never mutate config, baselines, or workflows',
          (DEFAULT_UTILITY_CONFIG, defaults, adequate_wfs) == utility_inputs)

    # Round-1 audit P1 regressions: intake, baseline, CI, precision, window, endpoints.
    unknown_intake = [run('p1-intake', complexity_tier=None, workflow_stage='execute', workflow_round=1)]
    appended_fix = run('p1-later', start=t0 + 100, complexity_tier='L4', workflow_stage='fix', workflow_round=2)
    check('P1-1 appending an R2 L4 fix never changes unknown R1 intake',
          _intake_complexity_tier(unknown_intake) == _intake_complexity_tier(unknown_intake + [appended_fix]) == 'unknown'
          and _replay_workflow('wf_p1intake', unknown_intake + [appended_fix], [])['intake_complexity_tier'] == 'unknown')
    check('P1-1 invalid initial tier never falls back to a valid R1 review tier',
          _intake_complexity_tier(unknown_intake + [run('p1-review', role='review', complexity_tier='L3')]) == 'unknown')
    check('P1-1 without initial executors only R1 non-fix tiers are eligible',
          _intake_complexity_tier([run('p1-review', role='review', complexity_tier='L2'), appended_fix]) == 'L2'
          and _intake_complexity_tier([appended_fix]) == 'unknown'
          and _intake_complexity_tier([run('p1-fix-r1', workflow_stage='fix', workflow_round=1,
                                          complexity_tier='L4')]) == 'unknown'
          and _intake_complexity_tier([run('p1-exec-r2', workflow_round=2, complexity_tier='L4')]) == 'unknown')

    nine_refs = [utility_wf(elapsed=100., cost=.20) for _ in range(9)]
    unknown_ref = utility_wf('accepted_unknown_round', elapsed=10000., cost=10.)
    guarded_ref = _build_utility_baselines(nine_refs + [unknown_ref])['L1']
    check('P1-2 nine eligible plus one unknown-round acceptance retain frozen scales and eligible count',
          guarded_ref['sample_n'] == 9 and guarded_ref['source'] == 'frozen'
          and guarded_ref['t_ref_s'] == 600. and guarded_ref['c_ref_usd'] == 5.)
    ten_ref = _build_utility_baselines(nine_refs + [utility_wf('failed', elapsed=100., cost=.20), unknown_ref])['L1']
    check('P1-2 ten score-eligible closures update only the count, never frozen scales',
          ten_ref == {'sample_n': 10, 'source': 'frozen', 't_ref_s': 600., 'c_ref_usd': 5.})
    check('P1-2 baselines exclude ineligible outcomes even when closure and pricing look valid',
          _build_utility_baselines([utility_wf(o, elapsed=60, cost=.1, closure='accepted')
                                   for o in ('accepted_unknown_round', 'incomplete', 'invalid')])['L1']['sample_n'] == 0)

    for df, expected_critical in ((31, 2.0395116989197106), (60, 2.0002976984090295),
                                  (1000, 1.9623390808247598)):
        check(f'P1-3 Cornish-Fisher critical value df={df}',
              abs(_student_t_975(df) - expected_critical) < 1e-12)
    check('P1-3 critical values preserve the table and decline smoothly past df=30',
          all(_student_t_975(df) == _STUDENT_T_975[df - 1] for df in range(1, 31))
          and 1.96 < _student_t_975(1000) < _student_t_975(60) < _student_t_975(31) < _student_t_975(30))
    check('P1-3 large-df critical values converge to the exact normal quantile',
          abs(_student_t_975(10**9) - 1.959963984540054) < 3e-9)

    fractional_runs = [run(f'p1-fraction{i}', f'fraction{i % 2}', start=t0 + i * 200,
                           dur=123.456789 + i * .123456, cost_api_eq=.123456789 + i * .001234567,
                           complexity_tier='L1', workflow_id=f'wf_fraction{i}') for i in range(3)]
    fractional_events = [verdict(f'wf_fraction{i}', i + 1) for i in range(3)]
    fractional_replays = [_replay_workflow(f'wf_fraction{i}', [r], [fractional_events[i]])
                          for i, r in enumerate(fractional_runs)]
    check('P1-4 replay quantizes elapsed and cost before either scoring or episode emission',
          fractional_replays[0]['elapsed_s'] == 123.457
          and fractional_replays[0]['total_cost_api_eq'] == .123457
          and fractional_replays[0]['known_cost_api_eq'] == .123456789)
    fractional_reviewers = [
        run(f'p1-fraction{i}_v', r['parent_conv_id'], start=r['ended_at'], dur=0., cost_api_eq=0.,
            workflow_id=r['workflow_id'], role='review', model='rev-a', model_resolved='rev-a')
        for i, r in enumerate(fractional_runs)]
    fractional_payload = build_main_insights_payload(
        main_conversations=[conv('fraction0'), conv('fraction1')],
        worker_runs=fractional_runs + fractional_reviewers,
        main_outcomes={}, workflow_events=fractional_events, now=now)
    for surface, section, frac_row in (
            ('Main', fractional_payload['main'], fractional_payload['main']['model_leaderboard'][0]),
            ('composition', fractional_payload['compositions'], fractional_payload['compositions']['rows'][0])):
        wire_episodes = json.loads(json.dumps(frac_row['utility_episodes']))
        expanded = expand_utility_episodes(wire_episodes)
        refs = section['utility_config']['baselines']
        check(f'P1-4 fractional {surface} episodes reproduce the entire default summary exactly',
              _compute_engineering_utility(expanded, refs) == frac_row['engineering_utility'])
        check(f'P1-4 fractional {surface} episodes reproduce custom-weight scoring exactly',
              _compute_engineering_utility(expanded, refs, custom) ==
              _compute_engineering_utility(fractional_replays, refs, custom))
        check(f'P1-4 {surface} wire primitives equal replay values without further precision loss',
              sorted((e['t'], e['usd']) for e in wire_episodes) ==
              sorted((w['elapsed_s'], w['total_cost_api_eq']) for w in fractional_replays))

    expired_future_run = run('p1-expired', 'p1-resumed', start=now - 40 * day, workflow_id='wf_p1expired')
    future_close_event = close('wf_p1expired', ts=now + day)
    check('P1-5 future close cannot make an expired workflow overlap the current window',
          _workflow_window_events([expired_future_run], [future_close_event], now - 7 * day, now) is None)
    check('P1-5 future-only events cannot make an undated workflow observable',
          _workflow_window_events([{}], [future_close_event], now - 7 * day, now) is None)
    check('P1-5 as-of windowing retains boundary and undated events while dropping future events',
          _workflow_window_events([{'started_at': now - 7 * day}],
                                  [{'ts': None}, {'ts': now}, {'ts': now + 1}], now - 7 * day, now) ==
          [{'ts': None}, {'ts': now}])
    expired_future_payload = build_main_insights_payload(
        main_conversations=[conv('p1-resumed', updated_at=now - 1)], worker_runs=[expired_future_run],
        main_outcomes={}, workflow_events=[future_close_event], days=7, now=now)
    check('P1-5 Main and compositions exclude future-resurrected workflows and baseline samples',
          expired_future_payload['main']['model_leaderboard'][0]['workflows_n'] == 0
          and expired_future_payload['compositions']['coverage']['in_window_workflows_n'] == 0
          and expired_future_payload['main']['utility_config']['baselines'] == defaults
          and expired_future_payload['compositions']['utility_config']['baselines'] == defaults)

    end_only = run('p1-end-only', start=None, dur=None, ended_at=None, ts=t0 + 100, cost_api_eq=.05)
    end_only_replay = _replay_workflow('wf_endonly1', [end_only], [verdict('wf_endonly1'), close('wf_endonly1')])
    check('P1-6 bare legacy end-only ts never creates a start, even with an accepted closure',
          _utility_run_start(end_only) is None and end_only_replay['elapsed_s'] is None
          and utility([end_only_replay])['eligible_n'] == 0
          and utility([end_only_replay])['gate'] == 'unavailable')
    for endpoint in ('ended_at', 'ts'):
        legacy = run('p1-legacy', start=None, dur=25., ended_at=None, **({'ts': t0 + 100} if endpoint == 'ts' else {}))
        legacy[endpoint] = t0 + 100
        recovered = _replay_workflow('wf_recover1', [legacy], [verdict('wf_recover1')])
        check(f'P1-6 legacy {endpoint} plus duration recovers a factual start and full elapsed',
              _utility_run_start(legacy) == t0 + 75 and recovered['elapsed_s'] == 25.
              and utility([recovered])['eligible_n'] == 1)
    check('P1-6 started_at wins, followed by ended_at-duration, never a contradictory ts',
          _utility_run_start({'started_at': 0., 'ended_at': 100., 'duration_s': 25., 'ts': 1000.}) == 0.
          and _utility_run_start({'ended_at': 100., 'duration_s': 25., 'ts': 1000.}) == 75.)
    check('P1-6 missing, negative and nonfinite durations never turn terminal ts into a start',
          all(_utility_run_start({'ts': 100., 'duration_s': d}) is None
              for d in (None, -1., float('inf'), float('nan'), True)))
    check('P1-6 an end timestamp alone is not a start timestamp',
          _replay_workflow('wf_endonly1', [dict(end_only, ended_at=t0 + 100)],
                           [verdict('wf_endonly1')])['elapsed_s'] is None)
    mixed_missing_start = _replay_workflow(
        'wf_mixstart1',
        [dict(end_only, ended_at=t0 + 100), run('p1-complete-zero', start=t0 + 100, dur=0., cost_api_eq=.05)],
        [verdict('wf_mixstart1')],
    )
    check('P1-6 mixed workflow with an end-only missing-start run stays unknown elapsed',
          mixed_missing_start['elapsed_s'] is None and utility([mixed_missing_start])['eligible_n'] == 0)
    missing_end = run('p1-no-end', start=t0, dur=None, ended_at=None)
    check('P1-6 missing terminal endpoints remain unknown despite a close or another completed run',
          _replay_workflow('wf_missing1', [missing_end], [close('wf_missing1')])['elapsed_s'] is None
          and _replay_workflow('wf_missing1', [missing_end, run('p1-known-end')],
                               [verdict('wf_missing1')])['elapsed_s'] is None)
    check('P1-6 invalid pre-start endpoints cannot yield free zero-time utility',
          utility([_replay_workflow('wf_badend01', [run('p1-bad-end', start=100., ended_at=99.)],
                                    [verdict('wf_badend01')])])['eligible_n'] == 0)
    check('P1-6 genuine observed zero duration stays eligible, unlike unknown elapsed',
          _replay_workflow('wf_realzero', [run('p1-zero', start=0., dur=0.)],
                           [verdict('wf_realzero')])['elapsed_s'] == 0.)

    # Dual-track grading is additive: exact coverage, sticky evidence, no score changes.
    def grade_run(rid: str, rnd: int = 1, stage: str = 'execute', **kw: Any) -> Dict[str, Any]:
        return run(rid, **{'workflow_id': 'wf_grading1', 'workflow_stage': stage, 'workflow_round': rnd, **kw})

    grade_runs = [grade_run('gr-r1', outcome='clean', outcome_source='orchestrator'),
                  grade_run('gr-r3', 3, 'fix'), grade_run('gr-review', stage='review', outcome='fail')]
    grade_events = [verdict('wf_grading1', label='changes_required', artifact_run_ids=['gr-r1']),
                    verdict('wf_grading1', 3, artifact_run_ids=['gr-r1', 'gr-r3'])]
    grade_before = copy.deepcopy((grade_runs, grade_events))
    graded = derive_combined_outcomes(grade_runs, grade_events, now=now)
    gb = graded['by_run']
    check('grading cumulative acceptance never erases R1 negative evidence',
          gb['gr-r1']['reviewer_verdict'] == 'changes_required'
          and gb['gr-r1']['outcome_combined'] == 'rework'
          and gb['gr-r1']['outcome_basis'] == 'reviewer_downgraded')
    check('grading R3-only fixer does not inherit R1 rework',
          gb['gr-r3']['reviewer_verdict'] == 'accepted' and gb['gr-r3']['outcome_combined'] == 'clean'
          and gb['gr-r3']['outcome_basis'] == 'reviewer_only')
    check('grading review runs isolated even with a claimed failure',
          gb['gr-review'] == {'outcome_claimed': 'fail', 'outcome_claimed_source': None,
              'is_review_run': True, 'reviewer_verdict': None, 'has_external_reviewer': False,
              'outcome_derived_strict': None, 'outcome_combined': None, 'outcome_basis': 'review_run'})
    check('grading never mutates runs or nested artifact lists', (grade_runs, grade_events) == grade_before)
    same_round = [verdict('wf_grading1', label='changes_required', artifact_run_ids=['gr-r1']),
                  verdict('wf_grading1', artifact_run_ids=['gr-r1'])]
    for ordered in (same_round, list(reversed(same_round))):
        check('grading same-round negative verdict remains sticky in either event order',
              derive_combined_outcomes(grade_runs, ordered)['by_run']['gr-r1']['outcome_combined'] == 'rework')
    rejected = derive_combined_outcomes(grade_runs, same_round + [
        verdict('wf_grading1', label='rejected', artifact_run_ids=['gr-r1'])])['by_run']['gr-r1']
    check('grading rejected outranks changes_required and accepted', rejected['reviewer_verdict'] == 'rejected')
    fallback = derive_combined_outcomes(grade_runs, [verdict('wf_grading1', 2)])['by_run']
    missing_artifacts = verdict('wf_grading1', 2)
    del missing_artifacts['artifact_run_ids']
    check('grading empty or missing artifact list falls back only through the event round',
          fallback['gr-r1']['reviewer_verdict'] == 'accepted'
          and fallback['gr-r3']['reviewer_verdict'] is None
          and fallback['gr-review']['reviewer_verdict'] is None
          and derive_combined_outcomes(grade_runs, [missing_artifacts])['by_run'] == fallback)

    invalid_events = [verdict('wf_grading1', artifact_run_ids=['outside']),
                      verdict('wf_grading1', artifact_run_ids=['gr-review']),
                      verdict('wf_grading1', artifact_run_ids=['gr-r3']),
                      verdict('wf_grading1', review_run_id='gr-r1'),
                      verdict('wf_grading1', 2, review_run_id='gr-review'),
                      verdict('wf_grading1', review_run_id='outside'),
                      verdict('wf_grading1', 0)]
    quarantined = derive_combined_outcomes(grade_runs, invalid_events)
    check('grading quarantines outside, wrong-stage, wrong-round and invalid-round verdicts',
          quarantined['summary']['quarantined_verdicts_n'] == 7
          and all(g['reviewer_verdict'] is None for g in quarantined['by_run'].values()))
    check('grading unreviewed claim stays orchestrator-only with no derived fact',
          quarantined['by_run']['gr-r1']['outcome_basis'] == 'orchestrator_only'
          and quarantined['by_run']['gr-r1']['outcome_derived_strict'] is None)
    for source, reviewer_id, expected in (('orchestrator', '', False), ('inspector', '', True),
                                          ('user', '', True), ('orchestrator', 'gr-review', True)):
        external_grade = derive_combined_outcomes(grade_runs, [verdict(
            'wf_grading1', source=source, review_run_id=reviewer_id, artifact_run_ids=['gr-r1'])])
        check(f'grading external-review evidence source={source} reviewer={reviewer_id!r}',
              external_grade['by_run']['gr-r1']['has_external_reviewer'] is expected)
    check('grading external-review evidence accumulates across covering verdicts',
          derive_combined_outcomes(grade_runs, [verdict('wf_grading1', source='orchestrator'),
              verdict('wf_grading1', label='changes_required')])['by_run']['gr-r1']['has_external_reviewer'])

    # Complete combination truth table, independent of execution exit facts.
    for label in CONCLUSIVE_VERDICTS:
        for claim in (None, 'clean', 'rework', 'takeover', 'fail'):
            reviewed_claim = 'clean' if label == 'accepted' else 'rework'
            expected = claim if claim in ('takeover', 'fail') or (label == 'accepted' and claim == 'rework') else reviewed_claim
            basis = ('orchestrator_stricter' if expected == claim and claim not in (None, reviewed_claim)
                     else 'reviewer_only' if claim is None else 'reviewed_agreed' if claim == reviewed_claim
                     else 'reviewer_downgraded')
            combo = derive_combined_outcomes([grade_run('combo', outcome=claim)], [
                verdict('wf_grading1', label=label)])['by_run']['combo']
            check(f'grading combines {claim!r} and {label}', combo['outcome_combined'] == expected
                  and combo['outcome_basis'] == basis and combo['outcome_derived_strict'] == reviewed_claim)
            override = derive_combined_outcomes([grade_run('combo', outcome=claim, outcome_source='user')], [
                verdict('wf_grading1', label=label)])['by_run']['combo']
            check(f'grading user override {claim!r} and {label}',
                  override['outcome_combined'] == (claim or reviewed_claim)
                  and override['outcome_basis'] == ('user_override' if claim else 'reviewer_only'))
    for closure in ('execution_failed', 'abandoned'):
        failed_runs = [grade_run(f'failed-{i}', outcome=claim) for i, claim in enumerate(
            (None, 'clean', 'rework', 'takeover', 'fail'))] + [grade_run('failed-review', stage='review')]
        failed_grade = derive_combined_outcomes(failed_runs, [close('wf_grading1', closure)])['by_run']
        check(f'grading {closure} downgrades clean/unrated, preserves stricter claims, isolates reviews',
              [failed_grade[f'failed-{i}']['outcome_combined'] for i in range(5)]
              == ['fail', 'fail', 'rework', 'takeover', 'fail']
              and all(failed_grade[f'failed-{i}']['outcome_derived_strict'] == 'fail' for i in range(5))
              and failed_grade['failed-0']['outcome_basis'] == failed_grade['failed-1']['outcome_basis'] == 'workflow_failed'
              and failed_grade['failed-review']['outcome_combined'] is None)
    check('grading latest closure uses timestamp, not list order, with append-order ties',
          derive_combined_outcomes([grade_run('c')], [close('wf_grading1', ts=base + 600),
              close('wf_grading1', 'abandoned')])['by_run']['c']['outcome_combined'] is None
          and derive_combined_outcomes([grade_run('c')], [close('wf_grading1'),
              close('wf_grading1', 'abandoned')])['by_run']['c']['outcome_combined'] == 'fail')
    future_events = [verdict('wf_grading1', ts=now + 1), close('wf_grading1', 'execution_failed', ts=now + 1)]
    check('grading watermark excludes future verdicts and closures; no watermark includes them',
          derive_combined_outcomes([grade_run('future')], future_events, now=now)['by_run']['future']['outcome_combined'] is None
          and derive_combined_outcomes([grade_run('future')], future_events)['by_run']['future']['outcome_combined'] == 'clean')
    check('grading verdict at watermark is included',
          derive_combined_outcomes([grade_run('edge')], [verdict('wf_grading1', ts=now)], now=now)
          ['by_run']['edge']['outcome_combined'] == 'clean')
    normalized = derive_combined_outcomes([
        grade_run('norm', outcome=' CLEAN ', outcome_source='orchestrator'),
        grade_run('auto', outcome='fail', outcome_source='auto-exit'),
        *[grade_run(f'unrated-{i}', outcome=claim) for i, claim in enumerate(('unrated', '', 'bogus', None))],
        {'run_id': ''}, {'run_id': None}, {'run_id': []}, grade_run('no-wf', workflow_id=None),
    ], [])
    check('grading normalizes claims, auto-exit and invalid IDs without requiring workflow metadata',
          normalized['summary']['total_runs'] == 7
          and normalized['by_run']['norm']['outcome_claimed'] == 'clean'
          and normalized['by_run']['auto']['outcome_basis'] == 'auto_exit'
          and all(normalized['by_run'][f'unrated-{i}']['outcome_claimed'] is None for i in range(4)))

    audit_runs = [grade_run('a', outcome='clean'), grade_run('b', outcome='clean'),
                  grade_run('c', outcome='clean'), grade_run('d', outcome='rework'),
                  grade_run('e', outcome='fail'), grade_run('f', outcome='clean', outcome_source='user'),
                  grade_run('g'), grade_run('review', stage='review', outcome='clean')]
    audit_events = [verdict('wf_grading1', label=label, artifact_run_ids=[rid]) for rid, label in (
        ('a', 'changes_required'), ('b', 'accepted'), ('c', 'rejected'), ('d', 'accepted'),
        ('e', 'changes_required'), ('f', 'changes_required'), ('g', 'accepted'))]
    audit_summary = derive_combined_outcomes(iter(audit_runs), iter(audit_events), now=now)['summary']
    check('grading exact summary counts, user/review exclusions and disagreement denominators',
          audit_summary == {'total_runs': 8, 'coding_runs_n': 7, 'review_runs_n': 1,
              'reviewed_coding_n': 7, 'quarantined_verdicts_n': 0,
              'orchestrator_overclaim_n': 2, 'reviewed_claimed_clean_n': 3,
              'orchestrator_overclaim_rate': 0.6667, 'orchestrator_stricter_n': 2,
              'disagreement_n': 4, 'reviewed_both_n': 5, 'disagreement_rate': 0.8,
              'basis_counts': {'reviewer_downgraded': 2, 'reviewed_agreed': 1, 'orchestrator_stricter': 2,
                               'user_override': 1, 'reviewer_only': 1, 'review_run': 1},
              'claimed_counts': {'clean': 5, 'rework': 1, 'takeover': 0, 'fail': 1, 'unrated': 1},
              'combined_counts': {'clean': 3, 'rework': 3, 'takeover': 0, 'fail': 1, 'unrated': 1}})
    empty_audit = derive_combined_outcomes([], [])['summary']
    check('grading empty audit has null rates and explicit zero outcome buckets',
          empty_audit['total_runs'] == 0 and empty_audit['orchestrator_overclaim_rate'] is None
          and empty_audit['disagreement_rate'] is None
          and empty_audit['claimed_counts'] == empty_audit['combined_counts'] == dict.fromkeys(
              ('clean', 'rework', 'takeover', 'fail', 'unrated'), 0))
    audit_payload_before = copy.deepcopy((audit_runs, audit_events))
    audit_payload = build_main_insights_payload(main_conversations={}, worker_runs=audit_runs,
        main_outcomes={}, workflow_events=audit_events, now=now)
    check('grading payload audit matches pure summary without mutating caller data',
          audit_payload['grading_audit'] == audit_summary and (audit_runs, audit_events) == audit_payload_before)

    # Round-1 audit regressions: full membership, poisoned attribution, malformed events.
    cohort_ids = {'gr-r3', 'unknown'}
    cohort_before = copy.deepcopy((grade_runs, grade_events, cohort_ids))
    cohort_grade = derive_combined_outcomes(grade_runs, grade_events, now=now, summary_run_ids=cohort_ids)
    check('grading summary cohort retains full reviewer/artifact validation and full by_run',
          cohort_grade['by_run'] == graded['by_run']
          and cohort_grade['summary']['total_runs'] == cohort_grade['summary']['coding_runs_n'] == 1
          and cohort_grade['summary']['reviewed_coding_n'] == 1
          and cohort_grade['summary']['combined_counts']['clean'] == 1
          and cohort_grade['summary']['quarantined_verdicts_n'] == 0
          and (grade_runs, grade_events, cohort_ids) == cohort_before)
    check('grading explicitly empty summary cohort stays empty, including quarantine counts',
          derive_combined_outcomes(grade_runs, invalid_events, summary_run_ids=[])['summary'] == empty_audit)
    for corruption in ({'workflow_round': 'bad'}, {'workflow_round': None, 'workflow_meta_corrupt': True},
                       {'workflow_meta_conflict': True}, {'workflow_id_corrupt': True}):
        corrupt_grade = derive_combined_outcomes([grade_run('corrupt', outcome='clean', **corruption)],
            [verdict('wf_grading1'), close('wf_grading1', 'execution_failed')], now=now)
        check(f'grading poisoned workflow never receives verdict or closure facts: {corruption}',
              corrupt_grade['by_run']['corrupt']['reviewer_verdict'] is None
              and corrupt_grade['by_run']['corrupt']['outcome_derived_strict'] is None
              and corrupt_grade['by_run']['corrupt']['outcome_combined'] == 'clean'
              and corrupt_grade['summary']['quarantined_verdicts_n'] == 1)
    for conflicting_run in (grade_run('other-parent', parent_conv_id='different-conversation'),
                            grade_run('other-id', workflow_id='wf_other001',
                                      workflow_meta_conflict_ids=['wf_grading1'])):
        conflict_grade = derive_combined_outcomes([grade_run('target'), conflicting_run],
            [verdict('wf_grading1'), close('wf_grading1', 'abandoned')], summary_run_ids=['target'])
        check('grading cross-conversation or conflict-ID attribution poisons selected workflow',
              conflict_grade['by_run']['target']['reviewer_verdict'] is None
              and conflict_grade['by_run']['target']['outcome_derived_strict'] is None
              and conflict_grade['summary']['quarantined_verdicts_n'] == 1)
    for malformed in ({'artifact_run_ids': {}}, {'artifact_run_ids': False}, {'artifact_run_ids': 0},
                      {'artifact_run_ids': ''}, {'review_run_id': False}, {'review_run_id': 0},
                      {'review_run_id': {}}, {'ts': 'bad'}, {'ts': float('nan')}, {'ts': float('inf')}):
        bad_event = verdict('wf_grading1', **malformed)
        bad_grade = derive_combined_outcomes([grade_run('target')], [bad_event], now=now)
        check(f'grading malformed preloaded verdict quarantined, never workflow-wide fallback: {malformed}',
              bad_grade['summary']['quarantined_verdicts_n'] == 1
              and bad_grade['by_run']['target']['reviewer_verdict'] is None
              and bad_grade['by_run']['target']['outcome_combined'] is None)
    for empty_artifacts in (None, [], ()):
        check(f'grading legitimate empty artifacts and absent timestamp retain fallback: {empty_artifacts!r}',
              derive_combined_outcomes([grade_run('target')], [verdict('wf_grading1',
                  artifact_run_ids=empty_artifacts, ts=None)], now=now)['by_run']['target']['outcome_combined'] == 'clean')
    check('grading malformed closure timestamps cannot bypass the watermark',
          all(derive_combined_outcomes([grade_run('target')], [close('wf_grading1', 'abandoned', ts=ts)],
              now=now)['by_run']['target']['outcome_derived_strict'] is None
              for ts in ('bad', float('nan'), float('inf'))))

    # 15. Routing isolation (AST + source), input immutability, and payload bridge contracts.
    src = inspect.getsource(sys.modules[__name__])
    tree = ast.parse(src)
    imports = [n.names[0].name for n in ast.walk(tree) if isinstance(n, ast.Import)] + [
        n.module or '' for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)]
    check('zero routing imports in module AST', not any('routing' in name for name in imports))
    snapshot_inputs = copy.deepcopy((attr_convs, attr_runs, oc_map, wf_runs, [verdict('wf_to0001')]))
    build_main_scorecard(attr_convs, attr_runs, oc_map, now=now)
    build_composition_leaderboard(attr_convs, wf_runs, [verdict('wf_to0001')], provenance='explicit_plus_inferred', now=now)
    check('calculation functions never mutate inputs',
          (attr_convs, attr_runs, oc_map, wf_runs, [verdict('wf_to0001')]) == snapshot_inputs)

    calls = []
    fake_budget = SimpleNamespace(
        load_runs=lambda **kw: calls.append('runs') or fanout,
        load_main_outcomes=lambda: calls.append('outcomes') or {},
        load_workflow_events=lambda: calls.append('events') or [],
    )
    fake_hist = SimpleNamespace(scan_agy_main_conversations=lambda **kw: calls.append(('scan', kw)) or {'c1': conv('c1')})
    payload = build_main_insights_payload(fake_budget, fake_hist, now=now)
    preloaded = build_main_insights_payload(
        main_conversations={'c1': conv('c1')}, worker_runs=fanout, main_outcomes={},
        workflow_events=[], days=7, tier='L3', provenance='explicit', complexity_tier='L4', now=now)
    check('payload bridge supports budget/history modules and preloaded kwargs',
          payload['main']['kpis']['sessions'] == 1 and preloaded['main']['window']['tier'] == 'L3'
          and preloaded['compositions']['window']['complexity_tier'] == 'L4'
          and calls.count('runs') == 1)
    scratch_root = os.environ.get('AGY_SCRATCH')
    if scratch_root and os.path.isdir(scratch_root):
        with tempfile.TemporaryDirectory(dir=scratch_root) as td:
            build_main_insights_payload(fake_budget, fake_hist, agy_sessions_dir=td, now=now)
            check('payload builder performs zero filesystem writes', os.listdir(td) == [])

    # 16. T129 combo alias normalization, trio thinking, and marginals.
    check('combo alias table and gray suffix stripping keep synthetic and full names',
          _normalize_combo_model_alias('gemini-neon') == 'gemini-4-neon'
          and _normalize_combo_model_alias('gemini-carbon') == 'gemini-4-carbon'
          and _normalize_combo_model_alias('gemini-hydrogen') == 'gemini-4-hydrogen'
          and _normalize_combo_model_alias('muse-wonder-1-0-contributor') == 'muse-wonder-1-0'
          and _normalize_combo_model_alias('muse-wonder-full-1-0-contributor') == 'muse-wonder-full-1-0'
          and _normalize_combo_model_alias('muse-wonder-1.0') == 'muse-wonder-1-0'
          and _normalize_combo_model_alias('rev-a') == 'rev-a'
          and _normalize_combo_model_alias('orch-a') == 'orch-a'
          and _normalize_combo_model_alias('exec-a') == 'exec-a'
          and _normalize_combo_model_alias('gemini-4-neon-full') == 'gemini-4-neon-full'
          and _canonical_model('', 'muse-wonder-1.0-contributor')['bare'] == 'muse-wonder-1-0'
          and _executor_label({'model': 'gemini-neon', 'model_resolved': 'gemini-neon'}) == 'gemini-4-neon'
          and _executor_label({'model': 'rev-a', 'model_resolved': 'rev-a'}) == 'rev-a')

    alias_specs = [
        ('wf_alias001', 'gemini-neon', 'rev-a', True),
        ('wf_alias002', 'gemini-4-neon', 'rev-a', True),
        ('wf_alias003', 'muse-wonder-1.0-contributor', 'rev-a', True),
        ('wf_alias004', 'muse-wonder-1.0', 'rev-a', True),
        ('wf_alias005', 'muse-wonder-full-1.0-contributor', 'rev-a', True),
    ]
    alias_runs, alias_events = [], []
    for idx, (wid, exec_model, rev_model, ok_flag) in enumerate(alias_specs):
        alias_runs.extend([
            run(f'al{idx}e', 'c1', workflow_id=wid, workflow_stage='execute',
                model=exec_model, model_resolved=exec_model),
            run(f'al{idx}r', 'c1', workflow_id=wid, workflow_stage='review', role='review',
                model=rev_model, model_resolved=rev_model),
        ])
        alias_events.extend([verdict(wid), close(wid)])
    alias_board = build_composition_leaderboard([conv('c1')], alias_runs, alias_events, now=now)
    alias_all = alias_board['rows'] + alias_board['insufficient_rows']
    alias_by_exec = {r['initial_executor']: r for r in alias_all}
    check('gemini-neon and muse contributor aliases merge into single combo buckets',
          alias_by_exec.get('gemini-4-neon', {}).get('episodes_n') == 2
          and alias_by_exec.get('muse-wonder-1-0', {}).get('episodes_n') == 2
          and alias_by_exec.get('muse-wonder-full-1-0', {}).get('episodes_n') == 1
          and 'gemini-neon' not in alias_by_exec and len(alias_all) == 3)

    def think_wf(cid, orch_t, exec_t, rev_t, eligible=True, success=True):
        return {'parent_conv_id': cid, 'fpcr_eligible': eligible, 'fpcr_success': success,
                'fas_eligible': eligible, 'fas_success': success, 'accepted': success,
                'convergence_rounds': 1 if success else None,
                'closure': 'accepted' if success else 'incomplete',
                'first_r1': 'accepted' if success else 'changes_required',
                'first_reviewer_run_id': f'{cid}-r',
                'runs': [
                    {'run_id': f'{cid}-e', 'workflow_stage': 'execute', 'workflow_round': 1,
                     'role': 'project-coding', 'model': 'exec-a', 'model_resolved': 'exec-a',
                     'thinking': exec_t, 'orchestrator_model': 'orch-a',
                     'orchestrator_thinking': orch_t, 'exit_class': 'ok', 'exit_code': 0,
                     'started_at': base, 'cost_api_eq': 0.10},
                    {'run_id': f'{cid}-r', 'workflow_stage': 'review', 'workflow_round': 1,
                     'role': 'review', 'model': 'rev-a', 'model_resolved': 'rev-a',
                     'thinking': rev_t, 'exit_class': 'ok', 'exit_code': 0,
                     'started_at': base + 10, 'cost_api_eq': 0.10},
                ], 'wall_time_s': 0.0, 'complexity_mode': 'unknown', 'known_cost_api_eq': 0.2}

    agree_row = _composition_trio_row(('orch-a', 'exec-a', 'rev-a'),
                                      [think_wf('ta', 'xhigh', 'high', 'xhigh'),
                                       think_wf('tb', 'xhigh', 'high', 'xhigh')])
    mixed_row = _composition_trio_row(('orch-a', 'exec-a', 'rev-a'),
                                      [think_wf('ta', 'xhigh', 'high', 'xhigh'),
                                       think_wf('tc', 'high', 'low', 'high')])
    check('trio_thinking reports agreed xhigh/high and mixed across workflows',
          agree_row['trio_thinking'] == {'orchestrator': 'xhigh', 'executor': 'high', 'reviewer': 'xhigh'}
          and agree_row['trio_thinking_counts'] == {
              'orchestrator': {'xhigh': 2}, 'executor': {'high': 2}, 'reviewer': {'xhigh': 2}}
          and mixed_row['trio_thinking'] == {'orchestrator': 'mixed', 'executor': 'mixed', 'reviewer': 'mixed'}
          and mixed_row['trio_thinking_counts']['executor'] == {'high': 1, 'low': 1})
    check('is_multi_executor reflects plus-joined executor label',
          _composition_trio_row(('o', 'a + b', 'r'), [think_wf('ta', 'xhigh', 'high', 'xhigh')])['is_multi_executor'] is True
          and _composition_trio_row(('o', 'a', 'r'), [think_wf('ta', 'xhigh', 'high', 'xhigh')])['is_multi_executor'] is False
          and agree_row['is_multi_executor'] is False)

    marg_specs = [
        ('wf_marg0001', 'gemini-neon', 'rev-a', True),
        ('wf_marg0002', 'gemini-4-neon', 'rev-a', False),
        ('wf_marg0003', 'exec-a', 'rev-b', True),
        ('wf_marg0004', 'exec-a', 'rev-a', True),
    ]
    marg_runs, marg_events = [], []
    for idx, (wid, exec_model, rev_model, ok_flag) in enumerate(marg_specs):
        marg_runs.extend([
            run(f'mg{idx}e', 'c1', workflow_id=wid, workflow_stage='execute',
                model=exec_model, model_resolved=exec_model),
            run(f'mg{idx}r', 'c1', workflow_id=wid, workflow_stage='review', role='review',
                model=rev_model, model_resolved=rev_model),
        ])
        if ok_flag:
            marg_events.extend([verdict(wid), close(wid)])
        else:
            marg_events.extend([verdict(wid, label='changes_required'), close(wid, 'abandoned')])
    marg_board = build_composition_leaderboard([conv('c1')], marg_runs, marg_events, now=now)
    marg = marg_board.get('marginals', {})
    by_exec_m = {r['initial_executor']: r for r in marg.get('by_executor', [])}
    by_rev_m = {r['first_reviewer']: r for r in marg.get('by_reviewer', [])}
    by_pair_m = {(r['initial_executor'], r['first_reviewer']): r for r in marg.get('by_pair', [])}
    check('marginals by_executor/by_reviewer/by_pair counts and fpcr math',
          by_exec_m.get('gemini-4-neon', {}).get('episodes_n') == 2
          and by_exec_m.get('gemini-4-neon', {}).get('fpcr') == 0.5
          and by_exec_m.get('gemini-4-neon', {}).get('solo_exec_n') == 2
          and by_exec_m.get('exec-a', {}).get('episodes_n') == 2
          and by_exec_m.get('exec-a', {}).get('fpcr') == 1.0
          and by_rev_m.get('rev-a', {}).get('episodes_n') == 3
          and by_rev_m.get('rev-a', {}).get('fpcr') == 0.666667
          and by_rev_m.get('rev-b', {}).get('episodes_n') == 1
          and by_pair_m.get(('gemini-4-neon', 'rev-a'), {}).get('episodes_n') == 2
          and by_pair_m.get(('gemini-4-neon', 'rev-a'), {}).get('fpcr') == 0.5
          and by_pair_m.get(('exec-a', 'rev-a'), {}).get('fpcr') == 1.0
          and sum(r['episodes_n'] for r in marg_board['rows'] + marg_board['insufficient_rows']) == 4)

    # P2: alias-canonical attribution keys, parent_conv fallback, executor marginal filter.
    p2_snap = conv('c_p2gem', provider='agy', model='agy/gemini-4-neon', thinking='high')
    p2_single = _classify_attribution(p2_snap, [
        run('p2g1', 'c_p2gem', orchestrator_model='gemini-neon', orchestrator_thinking='high')])
    p2_pair = _classify_attribution(p2_snap, [
        run('p2g2', 'c_p2gem', orchestrator_model='gemini-neon', orchestrator_thinking='high'),
        run('p2g3', 'c_p2gem', orchestrator_model='gemini-4-neon', orchestrator_thinking='high')])
    check('P2 gemini-neon dispatch vs gemini-4-neon snapshot is dispatch_explicit not mixed',
          p2_single['attribution'] == 'dispatch_explicit' and p2_single['model'] == 'gemini-4-neon'
          and p2_pair['attribution'] == 'dispatch_explicit' and p2_pair['model'] == 'gemini-4-neon')

    p2_fb_runs = [
        run('p2f_e', 'c1', workflow_id='wf_p2fb0001', workflow_stage='execute',
            model='exec-a', model_resolved='exec-a'),
        run('p2f_r', 'c1', workflow_id='wf_p2fb0001', workflow_stage='review', role='review',
            model='rev-a', model_resolved='rev-a'),
    ]
    p2_fb_board = build_composition_leaderboard(
        [conv('c1')], p2_fb_runs, [verdict('wf_p2fb0001'), close('wf_p2fb0001')], now=now)
    p2_fb_rows = p2_fb_board['rows'] + p2_fb_board['insufficient_rows']
    p2_direct = _workflow_orchestrator_thinking({
        'runs': [{'run_id': 'p2d_e', 'orchestrator_model': 'orch-a'}],
        'parent_conv': {'model': 'orch-a', 'thinking': 'xhigh'}})
    check('P2 orchestrator_thinking snapshot fallback via parent_conv when runs omit it',
          p2_direct == 'xhigh' and len(p2_fb_rows) == 1
          and p2_fb_rows[0]['trio_thinking']['orchestrator'] == 'xhigh')

    p2_multi_runs = [
        run('p2m_a', 'c1', workflow_id='wf_p2mx0001', workflow_stage='execute',
            model='exec-a', model_resolved='exec-a', thinking='low'),
        run('p2m_b', 'c1', workflow_id='wf_p2mx0001', workflow_stage='execute',
            model='exec-b', model_resolved='exec-b', thinking='high'),
        run('p2m_r', 'c1', workflow_id='wf_p2mx0001', workflow_stage='review', role='review',
            model='rev-a', model_resolved='rev-a'),
    ]
    p2_multi_board = build_composition_leaderboard(
        [conv('c1')], p2_multi_runs, [verdict('wf_p2mx0001'), close('wf_p2mx0001')], now=now)
    p2_by_exec = {r['initial_executor']: r for r in p2_multi_board['marginals']['by_executor']}
    p2_by_pair = {(r['initial_executor'], r['first_reviewer']): r
                  for r in p2_multi_board['marginals']['by_pair']}
    check('P2 executor marginal for A in A-low + B-high workflow reports low not high',
          p2_by_exec.get('exec-a', {}).get('trio_thinking', {}).get('executor') == 'low'
          and p2_by_exec.get('exec-b', {}).get('trio_thinking', {}).get('executor') == 'high'
          and p2_by_pair.get(('exec-a + exec-b', 'rev-a'), {}).get(
              'trio_thinking', {}).get('executor') in ('low', 'high', 'mixed'))

    # User slices: explicit-only membership, globally fixed scales, and additive metadata.
    slice_runs, slice_events = [], []
    slice_convs = [conv(f'slice{i}') for i in range(7)] + [conv('slice-inf')]
    slice_specs = [
        (['exec-a'], 'rev-a', 'orch-x', True),
        (['exec-a'], 'rev-a', 'orch-x', False),
        (['exec-a'], 'rev-a', 'orch-x', True),
        (['exec-b'], 'rev-a', 'orch-y', True),
        (['exec-a', 'exec-b'], 'rev-a', 'orch-x', True),
        (['exec-a', 'exec-b'], 'rev-a', 'orch-y', False),
        (['exec-a', 'exec-b', 'exec-c'], 'rev-b', 'orch-x', True),
    ]
    for i, (execs, reviewer, orch, success) in enumerate(slice_specs):
        wid = f'wf_slice{i:03d}'
        for j, model in enumerate(execs):
            slice_runs.append(run(f'sl{i}e{j}', f'slice{i}', workflow_id=wid,
                                  workflow_stage='execute', model=model, model_resolved=model,
                                  thinking='low' if j == 0 else 'high', orchestrator_model=orch))
        slice_runs.append(run(f'sl{i}r', f'slice{i}', start=base + 70, workflow_id=wid,
                              workflow_stage='review', role='review', model=reviewer,
                              model_resolved=reviewer, orchestrator_model=orch))
        slice_events.extend([verdict(wid, label='accepted' if success else 'changes_required'),
                             close(wid, 'accepted' if success else 'abandoned')])
    # Neither an incomplete explicit workflow nor an old complete workflow may enter a slice.
    slice_runs.extend([
        run('sl-incomplete', 'slice0', workflow_id='wf_sliceinc', orchestrator_model='orch-x'),
        run('sl-old-e', 'slice0', start=now - 40 * day, workflow_id='wf_sliceold',
            workflow_stage='execute', orchestrator_model='orch-x'),
        run('sl-old-r', 'slice0', start=now - 40 * day, workflow_id='wf_sliceold',
            role='review', workflow_stage='review', model='rev-a', model_resolved='rev-a',
            orchestrator_model='orch-x'),
    ])
    # Two traces in ONE inferred row: count workflows, not grouped rows.
    for i in range(2):
        slice_runs.extend([
            run(f'sli{i}e', 'slice-inf', start=base + i * 10000, orchestrator_model='orch-x'),
            run(f'sli{i}r', 'slice-inf', start=base + i * 10000 + 70,
                workflow_stage='review', role='review', model='rev-a', model_resolved='rev-a',
                orchestrator_model='orch-x'),
        ])

    def slice_board(**kwargs):
        return build_composition_leaderboard(slice_convs, slice_runs, slice_events,
                                             provenance='explicit_plus_inferred', now=now, **kwargs)

    unsliced = slice_board()
    check('slice no-overlap: explicit trio episode sum equals complete in-window workflows',
          sum(r['episodes_n'] for r in unsliced['rows'] + unsliced['insufficient_rows']) == 7
          == unsliced['coverage']['complete_workflows_n']
          and unsliced['coverage']['excluded_incomplete_workflows_n'] == 1
          and unsliced['coverage']['out_of_window_workflows_n'] == 1)
    a_slice_board = slice_board(slice_exec=['exec-a'])
    a_slice = a_slice_board['slice']
    a_marginal = next(r for r in unsliced['marginals']['by_executor'] if r['initial_executor'] == 'exec-a')
    ab_slice = slice_board(slice_exec=['exec-b', 'exec-a'], slice_exec_mode='exact', slice_rev=['rev-a'])['slice']
    ab_pair = next(r for r in unsliced['marginals']['by_pair']
                   if r['initial_executor'] == 'exec-a + exec-b' and r['first_reviewer'] == 'rev-a')
    cross_fields = ('episodes_n', 'conv_n', 'fpcr_posterior_mean', 'fpcr_ci_low', 'fpcr_ci_high')
    for label, sliced, marginal in (('executor A any', a_slice, a_marginal),
                                     ('executor A+B exact reviewer R', ab_slice, ab_pair)):
        check(f'slice {label} exactly matches marginal statistics and utility',
              all(sliced[k] == marginal[k] for k in cross_fields)
              and sliced['engineering_utility']['score'] == marginal['engineering_utility']['score'])
    union_slice = slice_board(slice_exec=['exec-a', 'exec-b'])['slice']
    check('slice any union counts parallel A+B only once with accurate solo/multi/trio totals',
          union_slice['episodes_n'] == union_slice['conv_n'] == 7
          and union_slice['solo_exec_n'] == 4 and union_slice['multi_exec_n'] == 3
          and union_slice['matched_trios_n'] == 5)
    check('slice solo with no executor selection includes all and only single executors',
          slice_board(slice_exec_mode='solo')['slice']['episodes_n'] == 4)
    check('slice solo with executor selection intersects only single executors',
          slice_board(slice_exec=['exec-a'], slice_exec_mode='solo')['slice']['episodes_n'] == 3)
    check('slice exact with no executor selection includes all and only multi executors',
          slice_board(slice_exec_mode='exact')['slice']['episodes_n'] == 3)
    check('slice exact excludes executor supersets and counts matching trios across orchestrators',
          ab_slice['episodes_n'] == ab_slice['multi_exec_n'] == ab_slice['matched_trios_n'] == 2
          and ab_slice['solo_exec_n'] == 0)
    staged = slice_board(slice_orch=[' orch-y ', 'orch-y', ''], slice_exec=['exec-b'],
                         slice_exec_mode='solo', slice_rev=['rev-a'])['slice']
    check('slice stages intersect and normalize whitespace/duplicates without changing labels',
          staged['episodes_n'] == 1 and staged['filter'] == {
              'orch': ['orch-y'], 'exec': ['exec-b'], 'exec_mode': 'solo', 'rev': ['rev-a']})
    check('slice reviewer selection uses OR intersection, not an exact reviewer label',
          slice_board(slice_rev=['rev-a', 'rev-b'])['slice']['episodes_n'] == 7)
    check('slice inferred matches count traces but never enter explicit statistics',
          a_slice['episodes_n'] == 6 and a_slice['inferred_matches_n'] == 2
          and unsliced['exploratory_inferred'][0]['episodes_n'] == 2
          and unsliced['exploratory_inferred'][0]['fpcr'] is None
          and unsliced['exploratory_inferred'][0]['scoring_weight'] == 0.0)
    check('slice keeps single-executor thinking attribution exact for parallel workflows',
          a_slice['trio_thinking_counts'] == a_marginal['trio_thinking_counts']
          and a_slice['trio_thinking']['executor'] == 'low')
    from unittest.mock import patch
    with patch(__name__ + '._composition_trio_row', wraps=_composition_trio_row) as row_spy:
        baseline_board = slice_board(slice_exec=['exec-a'])
        check('slice passes the exact global utility baseline object explicitly to trio row',
              row_spy.call_args.args[2] is baseline_board['utility_config']['baselines'])
    empty_slice = slice_board(slice_exec=['missing'])['slice']
    check('slice empty cohort has the complete clean zero/null unranked contract',
          empty_slice == {
              'episodes_n': 0, 'conv_n': 0, 'matched_trios_n': 0, 'solo_exec_n': 0,
              'multi_exec_n': 0, 'inferred_matches_n': 0, 'fpcr': None,
              'fpcr_posterior_mean': None, 'fpcr_ci_low': None, 'fpcr_ci_high': None,
              'engineering_utility': None, 'wall_time_s_median': None,
              'known_cost_per_episode_usd': None, 'complexity_counts': {},
              'display_gate': 'insufficient_evidence', 'rank': None, 'is_user_slice': True,
              'filter': {'orch': [], 'exec': ['missing'], 'exec_mode': 'any', 'rev': []}})
    check('slice omitted and normalized-empty filters preserve every existing leaderboard field',
          'slice' not in unsliced and unsliced == slice_board(slice_orch=[' '], slice_exec=[], slice_rev=[''])
          and {k: v for k, v in a_slice_board.items() if k != 'slice'} == unsliced)
    check('slice is never numerically ranked, including nonempty cohorts',
          all(r['rank'] is None and r['is_user_slice'] for r in (a_slice, ab_slice, union_slice, staged)))
    all_combo_rows = unsliced['rows'] + unsliced['insufficient_rows'] + unsliced['exploratory_inferred']
    check('explicit sufficient/insufficient and inferred rows expose sorted unique trio arrays',
          bool(unsliced['rows']) and bool(unsliced['insufficient_rows'])
          and all(r['executors'] == sorted(set(r['initial_executor'].split(' + ')))
                  and r['reviewers'] == sorted(set(r['first_reviewer'].split(' + '))) for r in all_combo_rows)
          and _composition_trio_row(('*', '*', '*'), [])['executors'] == []
          and _composition_trio_row(('*', 'no_executor', 'no_reviewer'), [])['reviewers'] == [])
    tied_runs = [
        run('slt-e', workflow_id='wf_slicetie', workflow_stage='execute'),
        run('slt-a', workflow_id='wf_slicetie', workflow_stage='review', role='review',
            model='rev-a', model_resolved='rev-a'),
        run('slt-b', workflow_id='wf_slicetie', workflow_stage='review', role='review',
            model='rev-b', model_resolved='rev-b'),
    ]
    tied_event = verdict('wf_slicetie', review_run_id='slt-e')
    tied_board = build_composition_leaderboard([conv('c1')], tied_runs, [tied_event],
                                               slice_rev=['rev-b'], now=now)
    tied_replay = _replay_workflow('wf_slicetie', tied_runs, [tied_event])
    check('reviewer tie arrays preserve both reviewers while quarantined R1 remains ineligible',
          tied_board['insufficient_rows'][0]['reviewers'] == ['rev-a', 'rev-b']
          and tied_board['insufficient_rows'][0]['first_reviewer'] == 'rev-a + rev-b'
          and tied_board['slice']['episodes_n'] == 1 and tied_board['slice']['fpcr_denominator'] == 0
          and tied_replay['fpcr_eligible'] is False and tied_replay['quarantined_verdicts_n'] == 1)
    sliced_payload = build_main_insights_payload(
        main_conversations=slice_convs, worker_runs=slice_runs, main_outcomes={}, workflow_events=slice_events,
        now=now, provenance='explicit_plus_inferred', slice_exec=['exec-a'])
    check('top-level insights builder forwards slice filters unchanged to composition aggregation',
          sliced_payload['compositions'] == a_slice_board)
    try:
        slice_board(slice_exec_mode='invalid')
        check('slice invalid executor mode raises ValueError', False)
    except ValueError:
        check('slice invalid executor mode raises ValueError', True)

    # Overall Combos KPIs must share one cluster space across every explicit trio.
    overall_runs, overall_events = [], []
    overall_convs = [conv('overall-shared'), conv('overall-other')]
    for i, (cid, duration) in enumerate((('overall-shared', 10), ('overall-shared', 30),
                                        ('overall-other', 90), ('overall-shared', 200))):
        wid = f'wf_overall{i:03d}'
        models = ['exec-a', 'exec-b'] if i == 3 else ['exec-a']
        reviewer = 'rev-b' if i == 3 else 'rev-a'
        for j, model in enumerate(models):
            overall_runs.append(run(f'ov{i}e{j}', cid, dur=duration, workflow_id=wid,
                                    workflow_stage='execute', model=model, model_resolved=model,
                                    orchestrator_model='orch-x', complexity_tier='L2' if i == 3 else 'L1'))
        overall_runs.append(run(f'ov{i}r', cid, dur=duration, workflow_id=wid,
                                workflow_stage='review', role='review', model=reviewer,
                                model_resolved=reviewer, orchestrator_model='orch-x'))
        overall_events.extend([verdict(wid, label='changes_required' if i == 1 else 'accepted'),
                               close(wid, 'abandoned' if i == 1 else 'accepted')])
    pooled = build_composition_leaderboard(overall_convs, overall_runs, overall_events, now=now)
    pooled_sliced = build_composition_leaderboard(
        overall_convs, overall_runs, overall_events, slice_rev=['rev-b'], now=now)
    overall = pooled['overall']
    trio_rows = pooled['rows'] + pooled['insufficient_rows']
    check('overall is always present and unranked, independent of user slice filters',
          overall == pooled_sliced['overall'] and overall['rank'] is None
          and overall['episodes_n'] == sum(r['episodes_n'] for r in trio_rows) == 4
          and pooled_sliced['slice']['episodes_n'] == 1 and 'slice' not in pooled
          and 'is_user_slice' not in overall and 'filter' not in overall)
    check('overall deduplicates conversations across trio rows in one utility cluster space',
          sum(r['conv_n'] for r in trio_rows) == 3 and overall['conv_n'] == 2
          and overall['engineering_utility']['conv_n'] == 2
          and sorted(Counter(e['c'] for e in overall['utility_episodes']).values()) == [1, 3])
    check('overall counts explicit solo/multi executor workflows and distinct trios exactly once',
          overall['solo_exec_n'] == 3 and overall['multi_exec_n'] == 1
          and overall['matched_trios_n'] == len(pooled['rows']) + len(pooled['insufficient_rows']) == 2
          and overall['inferred_matches_n'] == 0)
    check('overall wall time is the true episode median, never a median of row medians',
          overall['wall_time_s_median'] == 60.0
          and _median([r['wall_time_s_median'] for r in trio_rows]) == 115.0)
    pooled_beta = _beta_11_summary(3, 4)
    check('overall exposes the server Beta FPCR posterior and interval over all explicit episodes',
          overall['fpcr_numerator'] == 3 and overall['fpcr_denominator'] == 4 and overall['fpcr'] == .75
          and overall['fpcr_posterior_mean'] == pooled_beta['posterior_mean']
          and overall['fpcr_ci_low'] == pooled_beta['ci_low']
          and overall['fpcr_ci_high'] == pooled_beta['ci_high'])
    overall_wfs = [
        _replay_workflow(f'wf_overall{i:03d}',
                         [r for r in overall_runs if r['workflow_id'] == f'wf_overall{i:03d}'],
                         [e for e in overall_events if e['workflow_id'] == f'wf_overall{i:03d}'])
        for i in range(4)]
    for wf in overall_wfs:
        wf['parent_conv'] = next(c for c in overall_convs if c['conversation_id'] == wf['parent_conv_id'])
    expected_overall = _composition_trio_row(
        ('*', '*', '*'), overall_wfs, utility_baselines=pooled['utility_config']['baselines'])
    check('overall metrics exactly match a single pooled trio row, including clustered utility',
          all(overall[k] == v for k, v in expected_overall.items()))
    with patch(__name__ + '._composition_trio_row', wraps=_composition_trio_row) as overall_spy:
        baseline_pooled = build_composition_leaderboard(overall_convs, overall_runs, overall_events, now=now)
        check('overall explicitly receives the leaderboard exact global utility baseline object',
              overall_spy.call_args.args[0] == ('*', '*', '*')
              and len(overall_spy.call_args.args[1]) == 4
              and overall_spy.call_args.kwargs['utility_baselines'] is baseline_pooled['utility_config']['baselines'])
    check('overall inferred count is informational and incomplete/old/inferred episodes never affect metrics',
          unsliced['overall'] == a_slice_board['overall']
          and unsliced['overall']['episodes_n'] == unsliced['overall']['conv_n'] == 7
          and unsliced['overall']['inferred_matches_n'] == 2
          and sum(r['episodes_n'] for r in unsliced['exploratory_inferred']) == 2)
    tier_overall = build_composition_leaderboard(
        overall_convs, overall_runs, overall_events, complexity_tier='L2', now=now)['overall']
    check('overall respects the leaderboard complexity tier and retains its global utility baselines',
          tier_overall['episodes_n'] == tier_overall['conv_n'] == tier_overall['multi_exec_n'] == 1
          and tier_overall['solo_exec_n'] == 0 and tier_overall['matched_trios_n'] == 1
          and tier_overall['engineering_utility'] == _composition_trio_row(
              ('*', '*', '*'), overall_wfs[-1:], utility_baselines=pooled['utility_config']['baselines'])['engineering_utility'])
    for label, empty_board in (
            ('no workflows', build_composition_leaderboard([], [], [], now=now)),
            ('inferred-only', build_composition_leaderboard(
                [conv('c1')], inf_runs, [], provenance='explicit_plus_inferred', slice_exec=['missing'], now=now))):
        inferred_total = sum(r['episodes_n'] for r in empty_board['exploratory_inferred'])
        check(f'overall empty explicit cohort returns clean zero/null summary: {label}',
              empty_board['overall'] == {
                  'episodes_n': 0, 'conv_n': 0, 'matched_trios_n': 0, 'solo_exec_n': 0,
                  'multi_exec_n': 0, 'inferred_matches_n': inferred_total, 'fpcr': None,
                  'fpcr_posterior_mean': None, 'fpcr_ci_low': None, 'fpcr_ci_high': None,
                  'engineering_utility': None, 'wall_time_s_median': None,
                  'known_cost_per_episode_usd': None, 'complexity_counts': {},
                  'display_gate': 'insufficient_evidence', 'rank': None}
              and (inferred_total > 0 if label == 'inferred-only' else 'slice' not in empty_board))

    # 3-grain: switched parent rescues pure workflows; child grain is independent.
    ce_conv = conv('ce_mix', provider='agy', model='agy/gemini-4-neon', thinking='high')
    ce_runs = [
        run('ce_helium_e', 'ce_mix', workflow_id='wf_helium01', workflow_stage='execute',
            orchestrator_model='Gemini Helium (XHigh)'),
        run('ce_neon_e1', 'ce_mix', start=base + 200, workflow_id='wf_neon0001', workflow_stage='execute',
            orchestrator_model='Gemini 4 Neon (High)'),
        run('ce_neon_e2', 'ce_mix', start=base + 300, workflow_id='wf_neon0001', workflow_stage='execute',
            orchestrator_model='Gemini Neon (High)'),
        run('ce_mix_e1', 'ce_mix', start=base + 400, workflow_id='wf_mixed001', workflow_stage='execute',
            orchestrator_model='Gemini Helium (XHigh)'),
        run('ce_mix_e2', 'ce_mix', start=base + 500, workflow_id='wf_mixed001', workflow_stage='execute',
            orchestrator_model='Gemini 4 Neon (High)'),
        run('ce_empty', 'ce_mix', start=base + 600, orchestrator_model=''),
    ]
    ce_events = [verdict('wf_helium01'), close('wf_helium01'),
                 verdict('wf_neon0001'), close('wf_neon0001'),
                 verdict('wf_mixed001'), close('wf_mixed001')]
    ce_card = build_main_scorecard([ce_conv], ce_runs, {}, now=now, workflow_events=ce_events)
    ce_eng = {r['model']: r for r in ce_card['engineering_leaderboard']}
    ce_helium = ce_eng.get('gemini-helium', {})
    ce_neon = ce_eng.get('gemini-4-neon', {})
    check('3-grain Helium rescued from mixed parent with zero pure conversations',
          ce_helium.get('workflows_n') == 1 and ce_helium.get('from_mixed_conversations_n') == 1
          and ce_helium.get('explicit_workflows_n') == 1 and ce_helium.get('provider') == 'agy'
          and ce_helium.get('thinking') == 'xhigh'
          and not any(r['model'] == 'gemini-helium' for r in ce_card['model_leaderboard'])
          and 'rank' not in ce_helium)
    check('3-grain Neon aliases merge cleanly without provider split',
          ce_neon.get('workflows_n') == 1 and ce_neon.get('provider') == 'agy'
          and ce_neon.get('thinking') == 'high' and ce_neon.get('from_mixed_conversations_n') == 1
          and len([r for r in ce_card['engineering_leaderboard'] if r['model'] == 'gemini-4-neon']) == 1
          and all(r['provider'] != '' for r in ce_card['engineering_leaderboard']))
    check('3-grain intra-workflow mixed workflow goes to mixed_workflow bucket only',
          ce_card['mixed_workflow'] is not None and ce_card['mixed_workflow']['workflows_n'] == 1
          and ce_card['mixed_workflow']['provider'] == 'mixed'
          and ce_card['mixed_workflow']['model'] == '(mixed_workflow)'
          and ce_card['mixed_workflow']['excluded_from_single_model_comparison'] is True
          and ce_card['unattributed_workflows'] is None)
    check('3-grain empty-model child run is unattributed, never redistributed',
          ce_card['unattributed_child_runs_n'] == 1
          and ce_helium.get('child_runs_n') == 2 and ce_neon.get('child_runs_n') == 3)
    check('3-grain mixed conversation stays excluded and cache count is honest',
          ce_card['mixed_or_changed'] is not None
          and ce_card['mixed_or_changed']['excluded_from_single_model_comparison'] is True
          and ce_card['mixed_or_changed']['cache_conversations_n'] == 1
          and all('cache_conversations_n' in r for r in ce_card['model_leaderboard']))
    ce_total_wfs = sum(c['workflows_n'] for c in ce_card['conversations'])
    check('3-grain conservation: sessions partition over leaderboard plus mixed',
          sum(r['sessions_n'] for r in ce_card['model_leaderboard'])
          + (ce_card['mixed_or_changed']['sessions_n'] if ce_card['mixed_or_changed'] else 0)
          == ce_card['kpis']['sessions'])
    check('3-grain conservation: workflows partition over engineering plus mixed/unattributed',
          sum(r['workflows_n'] for r in ce_card['engineering_leaderboard'])
          + (ce_card['mixed_workflow']['workflows_n'] if ce_card['mixed_workflow'] else 0)
          + (ce_card['unattributed_workflows']['workflows_n'] if ce_card['unattributed_workflows'] else 0)
          == ce_total_wfs and ce_total_wfs == 3)
    check('3-grain conservation: child runs partition over engineering plus unattributed',
          sum(r['child_runs_n'] for r in ce_card['engineering_leaderboard'])
          + ce_card['unattributed_child_runs_n'] == ce_card['coverage']['linked_child_runs_n']
          and ce_card['coverage']['linked_child_runs_n'] == 6)
    # Snapshot fallback + partial explicit: pure parent, one workflow with a blank run.
    fb_conv = conv('ce_fb', provider='agy', model='agy/gemini-4-neon', thinking='high')
    fb_runs = [
        run('ce_fb_e1', 'ce_fb', workflow_id='wf_fallback1', workflow_stage='execute',
            orchestrator_model='Gemini 4 Neon (High)'),
        run('ce_fb_e2', 'ce_fb', start=base + 100, workflow_id='wf_fallback1', workflow_stage='execute',
            orchestrator_model=''),
        run('ce_fb_s1', 'ce_fb', start=base + 200, workflow_id='wf_snapshot1', workflow_stage='execute',
            orchestrator_model=''),
    ]
    fb_events = [verdict('wf_fallback1'), close('wf_fallback1'),
                 verdict('wf_snapshot1'), close('wf_snapshot1')]
    fb_card = build_main_scorecard([fb_conv], fb_runs, {}, now=now, workflow_events=fb_events)
    fb_eng = {r['model']: r for r in fb_card['engineering_leaderboard']}
    fb_neon = fb_eng.get('gemini-4-neon', {})
    check('3-grain partial explicit and snapshot fallback workflow attribution',
          fb_neon.get('workflows_n') == 2 and fb_neon.get('explicit_workflows_n') == 1
          and fb_neon.get('partial_explicit_workflows_n') == 1
          and fb_neon.get('snapshot_fallback_workflows_n') == 1
          and fb_neon.get('from_mixed_conversations_n') == 0
          and fb_neon.get('snapshot_fallback_child_runs_n') == 2
          and fb_card['unattributed_child_runs_n'] == 0
          and fb_card['unattributed_workflows'] is None and fb_card['mixed_workflow'] is None)
    check('3-grain conservation holds for fallback card',
          sum(r['workflows_n'] for r in fb_card['engineering_leaderboard'])
          + (fb_card['mixed_workflow']['workflows_n'] if fb_card['mixed_workflow'] else 0)
          + (fb_card['unattributed_workflows']['workflows_n'] if fb_card['unattributed_workflows'] else 0)
          == sum(c['workflows_n'] for c in fb_card['conversations'])
          and sum(r['child_runs_n'] for r in fb_card['engineering_leaderboard'])
          + fb_card['unattributed_child_runs_n'] == fb_card['coverage']['linked_child_runs_n']
          and sum(r['sessions_n'] for r in fb_card['model_leaderboard'])
          + (fb_card['mixed_or_changed']['sessions_n'] if fb_card['mixed_or_changed'] else 0)
          == fb_card['kpis']['sessions'])

    # Astra R1 P1: snapshot fallback must use original snapshot, not dispatch overlay.
    unk_conv = conv('ce_unk', provider='agy', model='', thinking='high')
    unk_runs = [
        run('ce_unk_e', 'ce_unk', workflow_id='wf_unkexp01', workflow_stage='execute',
            orchestrator_model='Gemini 4 Neon (High)'),
        run('ce_unk_b', 'ce_unk', start=base + 100, workflow_id='wf_unkblk01', workflow_stage='execute',
            orchestrator_model=''),
    ]
    unk_events = [verdict('wf_unkexp01'), close('wf_unkexp01'),
                  verdict('wf_unkblk01'), close('wf_unkblk01')]
    unk_card = build_main_scorecard([unk_conv], unk_runs, {}, now=now, workflow_events=unk_events)
    unk_eng = {r['model']: r for r in unk_card['engineering_leaderboard']}
    unk_neon = unk_eng.get('gemini-4-neon', {})
    check('R1 snapshot fallback: unknown-snapshot blank workflow/child not attributed to explicit Neon',
          unk_neon.get('workflows_n') == 1 and unk_neon.get('explicit_workflows_n') == 1
          and unk_neon.get('snapshot_fallback_workflows_n') == 0
          and unk_neon.get('snapshot_fallback_child_runs_n') == 0
          and unk_neon.get('child_runs_n') == 1 and unk_neon.get('explicit_child_runs_n') == 1
          and unk_card['unattributed_workflows'] is not None
          and unk_card['unattributed_workflows']['workflows_n'] == 1
          and unk_card['unattributed_child_runs_n'] == 1
          and all('_snapshot_key' not in c for c in unk_card['conversations']))
    check('R1 snapshot fallback: conservation holds for unknown-snapshot card',
          sum(r['workflows_n'] for r in unk_card['engineering_leaderboard'])
          + (unk_card['mixed_workflow']['workflows_n'] if unk_card['mixed_workflow'] else 0)
          + (unk_card['unattributed_workflows']['workflows_n'] if unk_card['unattributed_workflows'] else 0)
          == sum(c['workflows_n'] for c in unk_card['conversations'])
          and sum(r['child_runs_n'] for r in unk_card['engineering_leaderboard'])
          + unk_card['unattributed_child_runs_n'] == unk_card['coverage']['linked_child_runs_n'])

    # Astra R1 P1: bogus raw models have empty bare and never create explicit identity.
    check('R1 explicit bare: (High)/unknown/main canonicalize to empty bare',
          all(_canonical_model('', bogus)['bare'] == '' for bogus in ('(High)', 'unknown', 'main'))
          and all(_canonical_model('', bogus, 'high')['bare'] == '' for bogus in ('(High)', 'unknown', 'main')))
    for bogus_idx, bogus in enumerate(('(High)', 'unknown', 'main')):
        bogus_wid = f'wf_bogus{bogus_idx:03d}x'
        bogus_card = build_main_scorecard(
            [conv('ce_bogus', provider='agy', model='agy/gemini-4-neon', thinking='high')],
            [run('ce_bogus_e', 'ce_bogus', workflow_id=bogus_wid, workflow_stage='execute',
                 orchestrator_model=bogus)],
            {}, now=now, workflow_events=[verdict(bogus_wid), close(bogus_wid)])
        check(f'R1 explicit bare: raw {bogus!r} creates no bogus engineering row',
              not any(r['model'] in ('unknown', 'main', '') for r in bogus_card['engineering_leaderboard'])
              and all(r.get('explicit_workflows_n') == 0 and r.get('explicit_child_runs_n') == 0
                      for r in bogus_card['engineering_leaderboard'])
              and sum(r['workflows_n'] for r in bogus_card['engineering_leaderboard'])
              + (bogus_card['mixed_workflow']['workflows_n'] if bogus_card['mixed_workflow'] else 0)
              + (bogus_card['unattributed_workflows']['workflows_n'] if bogus_card['unattributed_workflows'] else 0) == 1
              and sum(r['child_runs_n'] for r in bogus_card['engineering_leaderboard'])
              + bogus_card['unattributed_child_runs_n'] == 1)

    # Astra R1 P1: Orchestrator (Neon|Carbon|Hydrogen) parity with cli-history.
    def _canon_key(raw, thinking=None):
        c = _canonical_model('', raw, thinking)
        return (c['provider'], c['model'], c['thinking'])
    check('R1 orchestrator alias: Orchestrator (Neon) equals Gemini 4 Neon key',
          _canon_key('Orchestrator (Neon)') == _canon_key('Gemini 4 Neon') == ('agy', 'gemini-4-neon', 'unknown')
          and _canon_key('Orchestrator (Neon)', 'high') == _canon_key('Gemini 4 Neon', 'high')
          == ('agy', 'gemini-4-neon', 'high')
          and _canon_key('Orchestrator (Carbon)', 'high') == ('agy', 'gemini-4-carbon', 'high')
          and _canon_key('Orchestrator (Hydrogen)', 'high') == ('agy', 'gemini-4-hydrogen', 'high')
          and _normalize_combo_model_alias('orchestrator-neon') == 'gemini-4-neon')

    # Astra R1 P2: excluded buckets carry from_mixed provenance.
    check('R1 from_mixed: mixed_workflow bucket counts mixed-parent provenance',
          ce_card['mixed_workflow'] is not None
          and ce_card['mixed_workflow']['from_mixed_conversations_n'] == 1)
    mixb_conv = conv('ce_mixb', provider='agy', model='agy/gemini-4-neon', thinking='high')
    mixb_runs = [
        run('ce_mixb_h', 'ce_mixb', workflow_id='wf_mixbhel1', workflow_stage='execute',
            orchestrator_model='Gemini Helium (XHigh)'),
        run('ce_mixb_n', 'ce_mixb', start=base + 100, workflow_id='wf_mixbneo1', workflow_stage='execute',
            orchestrator_model='Gemini 4 Neon (High)'),
        run('ce_mixb_m1', 'ce_mixb', start=base + 200, workflow_id='wf_mixbmix1', workflow_stage='execute',
            orchestrator_model='Gemini Helium (XHigh)'),
        run('ce_mixb_m2', 'ce_mixb', start=base + 300, workflow_id='wf_mixbmix1', workflow_stage='execute',
            orchestrator_model='Gemini 4 Neon (High)'),
        run('ce_mixb_b', 'ce_mixb', start=base + 400, workflow_id='wf_mixbblk1', workflow_stage='execute',
            orchestrator_model=''),
    ]
    mixb_events = [ev for wid in ('wf_mixbhel1', 'wf_mixbneo1', 'wf_mixbmix1', 'wf_mixbblk1')
                   for ev in (verdict(wid), close(wid))]
    mixb_card = build_main_scorecard([mixb_conv], mixb_runs, {}, now=now, workflow_events=mixb_events)
    check('R1 from_mixed: mixed and unattributed buckets count mixed-parent provenance',
          mixb_card['mixed_workflow'] is not None
          and mixb_card['mixed_workflow']['workflows_n'] == 1
          and mixb_card['mixed_workflow']['from_mixed_conversations_n'] == 1
          and mixb_card['unattributed_workflows'] is not None
          and mixb_card['unattributed_workflows']['workflows_n'] == 1
          and mixb_card['unattributed_workflows']['from_mixed_conversations_n'] == 1
          and mixb_card['unattributed_child_runs_n'] == 1)

    failed = [(name, detail) for name, ok, detail in results if not ok]
    for name, ok, detail in results:
        suffix = f' -- {detail}' if detail and not ok else ''
        print(f"[{'PASS' if ok else 'FAIL'}] {name}{suffix}")
    print(f'Summary: {len(results) - len(failed)}/{len(results)} passed')
    return 1 if failed else 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description='T130 read-only orchestrator & composition scorecards.')
    parser.add_argument('--self-test', action='store_true', help='Run offline unit tests')
    parser.add_argument('--days', type=float, default=30)
    parser.add_argument('--tier', default='all')
    parser.add_argument('--provenance', default='explicit', choices=('explicit', 'explicit_plus_inferred'))
    parser.add_argument('--agy-sessions-dir', default=None)
    parser.add_argument('--json', action='store_true', help='Print combined payload JSON')
    args = parser.parse_args(argv)
    if args.self_test:
        return _self_test()
    payload = build_main_insights_payload(
        days=args.days, tier=args.tier, provenance=args.provenance, agy_sessions_dir=args.agy_sessions_dir)
    if args.json:
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        kpis = payload['main']['kpis']
        print(f"Main sessions: {kpis['sessions']} (orchestrated {kpis['orchestrated_pct']}%) | "
              f"Composition trios: {len(payload['compositions']['rows'])}")
    return 0


if __name__ == '__main__':
    sys.exit(main())
