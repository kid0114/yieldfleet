#!/usr/bin/env python3
"""Dependency-free fleet taxonomy, exit semantics, timeout policy and metrics.

No ledger, registry, environment or network reads occur in calculation functions.
The timeout-policy CLI emits JSON by default, or shell exports with --shell.
"""

import argparse
from collections import Counter
from collections.abc import Mapping
import json
import math
import re
import shlex
import sys
import time
from typing import Dict

CANONICAL_ROLES = ('scout', 'fast-task', 'project-coding', 'review', 'advisor')
ROLE_ALIASES = {'write': 'project-coding', 'audit': 'review', 'brainstorm': 'advisor', 'research': 'scout'}
UNLABELED_ROLE_SENTINEL = '@unlabeled'
_ROLE_RE = re.compile(r'[a-z0-9][a-z0-9-]{1,31}')
_SPECIALTY_RE = re.compile(r'[a-z0-9][a-z0-9-]{1,39}')
CANONICAL_ACTIVE_CLIPS = frozenset({'timeout_working', 'timeout_generating', 'timeout_in_tool'})
ACTIVE_CLIPS = CANONICAL_ACTIVE_CLIPS | frozenset({'timeout_active'})
HARD_FAILURES = frozenset({'error', 'fail', 'failed', 'timeout_stalled'})
OUTCOME_LABELS = ('clean', 'rework', 'takeover', 'fail', 'unrated')
TRUSTED_OUTCOME_SOURCES = frozenset({'user', 'inspector', 'orchestrator'})
QUALITY_LABEL_SCORES = {'clean': 100, 'rework': 50, 'takeover': 15, 'fail': 0}
COMPLEXITY_TIERS = ('L1', 'L2', 'L3', 'L4')
LOOKUP_TIER = 'L0'
ALL_COMPLEXITY_TIERS = ('L0', 'L1', 'L2', 'L3', 'L4')
COMPLEXITY_SCHEME = 'v1'
_ROLE_COMPLEXITY_DEFAULTS = {'scout': 'L1', 'fast-task': 'L1', 'project-coding': 'L2', 'review': 'L3', 'advisor': 'L3'}
_ROLE_COMPLEXITY_FLOORS = {'scout': 'L1', 'fast-task': 'L1', 'project-coding': 'L2', 'review': 'L3', 'advisor': 'L3'}
_TIER_RANK = {'L1': 1, 'L2': 2, 'L3': 3, 'L4': 4}
_RANK_TIER = {1: 'L1', 2: 'L2', 3: 'L3', 4: 'L4'}
ALLOCATION_LABELS = ('optimal', 'burn_exempt', 'overkill', 'underpowered', 'timeout_clipped', 'unknown')
_COMPLEXITY_BASES = {'scout': 1.0, 'fast-task': 1.0, 'project-coding': 2.4,
                     'review': 3.0, 'advisor': 3.0}
_ALLOCATION_BANDS = {'L0': (1, 1), 'L1': (1, 2), 'L2': (2, 3), 'L3': (3, 4), 'L4': (4, 4)}
_EXEC_FAILURE_SCORES = {'active_clip': 25, 'unknown': 20, 'hard_failure': 0}
GLOBAL_DYNAMIC_CAP_S = 1800
HARD_ADMIN_MAX_S = 3600
PRESET_TIMEOUT_DEFAULTS = {'quick': 90, 'ephemeral': 300, 'engineering': 600, '': 600}
ADAPTER_OBSERVABILITY = {
    'pi': 'structured', 'omp': 'structured', 'claude': 'structured',
    'muse': 'structured', 'codex': 'structured', 'agy': 'structured',
    'grok': 'opaque', 'kimi-cli': 'opaque', 'generic': 'opaque',
}


def normalize_role(raw):
    low = str(raw if raw is not None else '').strip().lower()
    if not low:
        return '', 'unlabeled'
    if low in ROLE_ALIASES:
        return ROLE_ALIASES[low], 'legacy_alias'
    if low in CANONICAL_ROLES or _ROLE_RE.fullmatch(low):
        return low, 'explicit'
    return '', 'invalid'


def normalize_role_filter(raw):
    value = str(raw if raw is not None else '').strip()
    if not value:
        return None
    if value == UNLABELED_ROLE_SENTINEL:
        return ''
    return normalize_role(value)[0]


def normalize_specialty(raw):
    low = str(raw if raw is not None else '').strip().lower()
    return low if _SPECIALTY_RE.fullmatch(low) else ''


def infer_legacy_role(row):
    """Deterministically backfill a role for genuinely blank synthetic legacy rows."""
    raw_role = row.get('role')
    originally_blank = str(raw_role if raw_role is not None else '').strip() == ''
    synthetic_legacy = (row.get('_synthesized_legacy') is True
                        or str(row.get('run_id') or '').startswith('legacy_'))
    if not originally_blank or not synthetic_legacy:
        return '', 'unlabeled'
    mode, preset = str(row.get('mode') or ''), str(row.get('preset') or '')
    if mode == 'read-only' and preset == 'quick':
        return 'scout', 'legacy_inferred'
    if mode == 'read-only' and preset == 'ephemeral':
        return 'review', 'legacy_inferred'
    if mode == 'write' and preset in ('engineering', ''):
        return 'project-coding', 'legacy_inferred'
    return '', 'unlabeled'


def is_observation_only(row) -> bool:
    """True for native Antigravity telemetry that must never enter external CLI evidence."""
    return isinstance(row, Mapping) and (row.get('adapter') == 'agy-native' or row.get('telemetry_only') is True)


def is_active_clip(exit_class):
    value = str(exit_class or '')
    return value in ACTIVE_CLIPS or value.startswith('timeout_active')


def classify_exit_kind(run):
    """Classify infrastructure/neutral exits before agent-attributable failures."""
    exit_class = str(run.get('exit_class') or '')
    if (run.get('quota_hit') is True or run.get('exit_code') in (75, 127, 130, 143)
            or exit_class in {'quota', 'quota_429', 'auth', 'auth_error', 'install',
                              'missing_cli', 'network', 'cancelled', 'canceled', 'killed',
                              'interrupted'}):
        return 'neutral'
    if is_active_clip(exit_class):
        return 'active_clip'
    if exit_class in HARD_FAILURES:
        return 'hard_failure'
    if exit_class == 'running' or (run.get('ev') == 'start' and not exit_class and run.get('exit_code') is None):
        return 'running'
    if exit_class == 'ok':
        return 'ok'
    if not exit_class:
        code = run.get('exit_code')
        if isinstance(code, int) and not isinstance(code, bool):
            return 'ok' if code == 0 else 'hard_failure'
    return 'unknown'


def classify_infra_scope(run):
    """Return the neutral availability scope, or None for non-infra exits."""
    if classify_exit_kind(run) != 'neutral':
        return None
    exit_class = str(run.get('exit_class') or '')
    if run.get('quota_hit') is True or run.get('exit_code') == 75 or exit_class in ('quota', 'quota_429'):
        return 'pool_quota'
    if exit_class in ('auth', 'auth_error'):
        return 'auth'
    if run.get('exit_code') == 127 or exit_class in ('install', 'missing_cli'):
        return 'install'
    if exit_class == 'network':
        return 'network'
    if (run.get('exit_code') in (130, 143)
            or exit_class in ('cancelled', 'canceled', 'killed', 'interrupted')):
        return 'cancelled'
    return None


def trusted_outcome(run, outcomes=None):
    """Return the effective label, provenance, and explicit quality trust flag.

    Legacy string overrides have no provenance; they must not inherit a source
    from a different copied ledger outcome.
    """
    outcome = outcomes.get(run.get('run_id')) if outcomes is not None else None
    if isinstance(outcome, dict):
        label, source = outcome.get('label') or 'unrated', outcome.get('source') or ''
    elif isinstance(outcome, str) and outcome:
        label, source = outcome, ''
    else:
        label, source = run.get('outcome') or 'unrated', run.get('outcome_source') or ''
    trusted = label in OUTCOME_LABELS[:-1] and source in TRUSTED_OUTCOME_SOURCES
    return label, source, trusted


def local_rated_counts(runs, outcomes=None) -> Dict[str, int]:
    """All-time trusted rated production run counts per canonical string agent_id."""
    counts: Dict[str, int] = {}
    seen_runs = set()
    for row in runs or ():
        if not isinstance(row, Mapping):
            continue
        if is_observation_only(row) or row.get('run_kind') == 'micro_bench' or row.get('synthetic') is True:
            continue
        agent_id = str(row.get('agent_id') or '').strip()
        if not agent_id:
            continue
        run_id = row.get('run_id')
        run_key = run_id if isinstance(run_id, str) and run_id else None
        if run_key is not None and run_key in seen_runs:
            continue
        outcome_rec = outcomes.get(run_key) if isinstance(outcomes, Mapping) and run_key is not None else None
        if is_quality_eligible(row, outcome_rec):
            counts[agent_id] = counts.get(agent_id, 0) + 1
            if run_key is not None:
                seen_runs.add(run_key)
    return counts


def execution_fact(run):
    """Separate execution facts from artifact assessments, without ledger reads."""
    kind = classify_exit_kind(run)
    if kind in ('running', 'neutral'):
        return kind
    if run.get('exit_class') == 'ok_extended':
        return 'ok_extended'
    if kind == 'ok':
        extensions = _mapping(run.get('timing')).get('timeout_extensions')
        return 'ok_extended' if _number(extensions) and extensions > 0 else 'ok'
    if run.get('exit_class') == 'timeout_stalled':
        return 'timeout_stalled'
    return {'active_clip': 'timeout_clipped', 'unknown': 'unknown_exit'}.get(kind, 'exec_failed')


def _health_dimension(events, now, window_sec):
    """Replay applicable (timestamp, bad) events without mutable health state."""
    state = 'healthy'
    expiry_ts = None
    rolling = []
    consecutive_success = 0
    for ts, bad in events:
        # The rolling window always contains the latest five applicable rows,
        # including rows observed while degraded; neutral rows never enter it.
        rolling = (rolling + [(ts, bad)])[-5:]
        consecutive_success = 0 if bad else consecutive_success + 1
        if state == 'degraded' and ts >= expiry_ts:
            state = 'half_open'
        if state == 'healthy':
            if len(rolling) >= 5 and sum(item_bad for _, item_bad in rolling) >= 3:
                trigger_ts = max(item_ts for item_ts, item_bad in rolling if item_bad)
                expiry_ts = trigger_ts + window_sec
                state = 'degraded'
                # Two newest successes are early healing, including when the
                # fifth observation completes an already-qualified window.
                if consecutive_success >= 2:
                    state, expiry_ts = 'healthy', None
                elif ts >= expiry_ts:
                    state = 'half_open'
                    if not bad:
                        state, expiry_ts = 'healthy', None
        elif state == 'degraded':
            if consecutive_success >= 2:
                state, expiry_ts = 'healthy', None
        else:  # half_open: exactly one applicable result settles the probe
            if bad:
                state, expiry_ts = 'degraded', ts + window_sec
            else:
                state, expiry_ts = 'healthy', None
    if state == 'degraded' and now >= expiry_ts:
        state = 'half_open'
    elif state == 'half_open' and now < expiry_ts:
        state = 'degraded'
    cooldown = (max(0.0, expiry_ts - now) / 3600.0
                if state == 'degraded' and expiry_ts is not None else 0.0)
    return state, cooldown


def evaluate_agent_health(rows, outcomes=None, now=None, window_sec=86400.0,
                          trusted_only_quality=False):
    """Reduce independent execution and rated-artifact health from ledger facts.

    Rolling degradation requires five applicable observations and three failures.
    Two consecutive successes heal early. Expiry permits a half-open probe; one
    applicable success heals it and one attributable failure starts a fresh 24h.
    """
    cur = time.time() if now is None else float(now)
    window = float(window_sec)
    if not math.isfinite(cur) or not math.isfinite(window) or window <= 0:
        raise ValueError('now and window_sec must be finite; window_sec must be positive')
    execution, quality = [], []
    for index, row in enumerate(rows or []):
        if not isinstance(row, Mapping) or is_observation_only(row):
            continue
        ts = row.get('ts')
        if (not isinstance(ts, (int, float)) or isinstance(ts, bool)
                or not math.isfinite(ts)):
            continue
        event = (float(ts), index)
        fact = execution_fact(row)
        if fact in ('ok', 'ok_extended'):
            execution.append((event, False))
            label, _, _ = trusted_outcome(row, outcomes)
            if is_quality_eligible(row, (outcomes or {}).get(row.get('run_id'))):
                quality.append((event, label != 'clean'))
        elif classify_exit_kind(row) == 'hard_failure':
            execution.append((event, True))
    execution.sort(key=lambda item: item[0])
    quality.sort(key=lambda item: item[0])
    exec_events = [(ts, bad) for (ts, _), bad in execution]
    qual_events = [(ts, bad) for (ts, _), bad in quality]
    exec_state, exec_cooldown = _health_dimension(exec_events, cur, window)
    qual_state, qual_cooldown = _health_dimension(qual_events, cur, window)
    degraded = exec_state == 'degraded' or qual_state == 'degraded'
    half_open = not degraded and (exec_state == 'half_open' or qual_state == 'half_open')
    health_state = 'degraded' if degraded else ('half_open' if half_open else 'healthy')
    return {
        'exec_degraded': exec_state == 'degraded',
        'qual_degraded': qual_state == 'degraded',
        'degraded': degraded,
        'exec_state': exec_state,
        'qual_state': qual_state,
        'health_state': health_state,
        'recovery_probe_eligible': half_open,
        'cooldown_hours_left': round(max(exec_cooldown, qual_cooldown), 2),
        'exec_recent_n': len(exec_events[-5:]),
        'exec_recent_bad': sum(bad for _, bad in exec_events[-5:]),
        'qual_recent_n': len(qual_events[-5:]),
        'qual_recent_bad': sum(bad for _, bad in qual_events[-5:]),
    }


def is_quality_eligible(run, outcome_rec=None) -> bool:
    """Only trusted assessments of successfully executed artifacts enter quality.

    outcome_rec is the effective outcome event (or an untrusted legacy string),
    not the outcomes-by-run mapping. Missing evidence kinds retain explicit
    legacy user/inspector/manual-orchestrator assessments on OK runs.
    """
    if execution_fact(run) not in ('ok', 'ok_extended'):
        return False
    if outcome_rec is None:
        label, source, trusted = trusted_outcome(run)
        evidence = run.get('outcome_evidence_kind', run.get('evidence_kind'))
    else:
        label, source, trusted = trusted_outcome(run, {run.get('run_id'): outcome_rec})
        evidence = outcome_rec.get('evidence_kind') if isinstance(outcome_rec, dict) else None
    return bool(trusted and evidence in ('artifact_assessment', '', None))


def is_auto_failure(run, outcomes=None):
    label, source, _ = trusted_outcome(run, outcomes)
    return label == 'fail' and source == 'auto-exit'


def _positive_int(value, name):
    if isinstance(value, bool):
        raise ValueError(f'{name} must be a positive integer')
    try:
        result = int(value)
        if result <= 0 or result != float(value):
            raise ValueError
    except (ValueError, TypeError, OverflowError):
        raise ValueError(f'{name} must be a positive integer') from None
    return result


def resolve_timeout_policy(*, preset='', explicit_timeout=None, max_timeout=None,
                           extend_step=None, active_window=None, dynamic_timeout=None,
                           hard_timeout=False, planner_budget=None, adapter='',
                           env_dynamic=True, recommended_timeout_s=None, complexity_tier=None):
    # Validate every supplied input up front, independent of hard/dynamic mode.
    if complexity_tier == '':
        complexity_tier = None
    if complexity_tier is not None and complexity_tier not in ALL_COMPLEXITY_TIERS:
        raise ValueError('complexity_tier must be one of L1, L2, L3, L4')
    for name, supplied in (('explicit_timeout', explicit_timeout), ('planner_budget', planner_budget)):
        if supplied is not None:
            _positive_int(supplied, name)
    requested = _positive_int(max_timeout, 'max_timeout') if max_timeout is not None else None
    explicit_step = _positive_int(extend_step, 'extend_step') if extend_step is not None else None
    if active_window is None:
        explicit_window = None
    else:
        try:
            if isinstance(active_window, bool) or not isinstance(active_window, (int, float)):
                raise ValueError
            explicit_window = float(active_window)
        except (ValueError, OverflowError):
            raise ValueError('active_window must be finite and positive') from None
        if not math.isfinite(explicit_window) or explicit_window <= 0:
            raise ValueError('active_window must be finite and positive')
    base = _positive_int(explicit_timeout if explicit_timeout is not None else
                         planner_budget if planner_budget is not None else
                         PRESET_TIMEOUT_DEFAULTS.get(preset, 600), 'base_timeout')
    if requested is not None and requested < base:
        raise ValueError(f'max_timeout ({max_timeout}) must be >= base_timeout ({base})')
    mode = 'hard' if (hard_timeout or not env_dynamic or
                      (explicit_timeout is not None and dynamic_timeout is not True and max_timeout is None)) else 'dynamic'
    if mode == 'hard':
        maximum = base
    elif requested is not None:
        maximum = min(HARD_ADMIN_MAX_S, requested)
        if maximum < base:
            raise ValueError(f'base_timeout ({base}) exceeds hard admin maximum ({HARD_ADMIN_MAX_S})')
        if maximum == base:
            mode = 'hard'
    else:
        if explicit_timeout is None and complexity_tier in ('L3', 'L4'):
            base = max(base, 600 if complexity_tier == 'L4' else 300)
        if complexity_tier == 'L4' and base > HARD_ADMIN_MAX_S:
            raise ValueError(f'base_timeout ({base}) exceeds hard admin maximum ({HARD_ADMIN_MAX_S})')
        maximum = (min(HARD_ADMIN_MAX_S, max(base * 2, 2400)) if complexity_tier == 'L4'
                   else max(base, min(GLOBAL_DYNAMIC_CAP_S, 2 * base)))
    step = explicit_step if explicit_step is not None else max(60, min(180, base // 3))
    window = explicit_window if explicit_window is not None else min(90.0, float(base))
    result = dict(timeout_policy_version=1, timeout_mode=mode, base_timeout_s=base,
                  max_timeout_s=maximum, extend_step_s=step, active_window_s=window,
                  silent_tool_window_s=180.0, child_timeout_s=maximum,
                  observability=ADAPTER_OBSERVABILITY.get(adapter or '', 'opaque'),
                  recommended_timeout_s=recommended_timeout_s)
    if complexity_tier is not None:
        result['complexity_tier'] = complexity_tier
    return result


def _number(value):
    try:
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0
    except OverflowError:
        return False


def percentile(values, q):
    """Linear percentile over finite, nonnegative counters (including zero)."""
    ordered = sorted(float(v) for v in values if _number(v))
    if not ordered:
        return None
    position = max(0.0, min(100.0, float(q))) / 100.0 * (len(ordered) - 1)
    lower, upper = math.floor(position), math.ceil(position)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def _mapping(value):
    return value if isinstance(value, dict) else {}


def resolve_complexity(role_cfg=None, *, role='', specialty='', owns_count=None,
                       explicit=None, strict_floor=False) -> dict:
    """Single authoritative complexity resolver (v1 scheme).

    Canonical roles have fixed defaults and safety floors independent of static
    role_cfg min_tier/deadline_s. Explicit tiers are honored (strict_floor rejects
    below-floor explicit intent). Derived tiers apply only high-damage bumps and
    role-specific owns_count breadth escalation, always clamped to role floor.
    """
    cfg = _mapping(role_cfg)
    role = normalize_role(role)[0]
    specialty = normalize_specialty(specialty)  # normalized per v1 contract; never a blanket discount
    clean_owns = (owns_count if isinstance(owns_count, int)
                  and not isinstance(owns_count, bool) and owns_count >= 0 else None)

    if role in _ROLE_COMPLEXITY_DEFAULTS:
        role_default = _ROLE_COMPLEXITY_DEFAULTS[role]
        floor = _ROLE_COMPLEXITY_FLOORS[role]
    else:
        minimum = cfg.get('min_tier')
        if isinstance(minimum, int) and not isinstance(minimum, bool) and 1 <= minimum <= 4:
            role_default = floor = _RANK_TIER[minimum]
        else:
            role_default, floor = 'L2', 'L1'

    if explicit is not None and str(explicit).strip() != '':
        if explicit not in ALL_COMPLEXITY_TIERS:
            raise ValueError('complexity_tier must be one of L1, L2, L3, L4')
        if explicit == LOOKUP_TIER:
            minimum = cfg.get('min_tier')
            valid_min_one = (isinstance(minimum, int) and not isinstance(minimum, bool)
                             and minimum == 1)
            l0_floor_allowed = (role == 'scout' or (role not in _ROLE_COMPLEXITY_DEFAULTS
                                                   and valid_min_one))
            if l0_floor_allowed:
                return {'tier': LOOKUP_TIER, 'source': 'explicit', 'scheme': COMPLEXITY_SCHEME,
                        'role': role, 'floor': LOOKUP_TIER, 'owns_count': clean_owns}
            if strict_floor:
                raise ValueError(f"complexity_tier '{explicit}' is below role '{role}' floor '{floor}'")
            return {'tier': explicit, 'source': 'explicit', 'scheme': COMPLEXITY_SCHEME,
                    'role': role, 'floor': floor, 'owns_count': clean_owns}
        if _TIER_RANK[explicit] < _TIER_RANK[floor]:
            if strict_floor:
                raise ValueError(f"complexity_tier '{explicit}' is below role '{role}' floor '{floor}'")
        return {'tier': explicit, 'source': 'explicit', 'scheme': COMPLEXITY_SCHEME,
                'role': role, 'floor': floor, 'owns_count': clean_owns}

    rank = _TIER_RANK[role_default]
    source = 'derived_role'
    if _number(cfg.get('bad_outcome_usd')) and cfg['bad_outcome_usd'] >= 20:
        rank = min(4, rank + 1)
        source = 'derived_damage'
    if clean_owns is not None and clean_owns >= 4:
        if role == 'project-coding':
            rank = min(3, rank + 1)
            source = 'derived_owns'
        elif role not in _ROLE_COMPLEXITY_DEFAULTS:
            rank = min(4, rank + 1)
            source = 'derived_owns'
    rank = max(rank, _TIER_RANK[floor])
    return {'tier': _RANK_TIER[rank], 'source': source, 'scheme': COMPLEXITY_SCHEME,
            'role': role, 'floor': floor, 'owns_count': clean_owns}


def derive_complexity_tier(role_cfg=None, *, role='', specialty='', owns_count=None):
    """Thin wrapper around resolve_complexity for legacy callers."""
    return resolve_complexity(role_cfg, role=role, specialty=specialty,
                              owns_count=owns_count)['tier']


def classify_allocation_fit(run, *, complexity_tier, agent_tier=None, is_burn=False):
    """Describe allocation fit without affecting routing or quota economics."""
    if str(run.get('exit_class') or '').startswith('timeout'):
        return 'timeout_clipped'
    if not isinstance(agent_tier, int) or isinstance(agent_tier, bool) or agent_tier <= 0:
        return 'unknown'
    if complexity_tier not in _ALLOCATION_BANDS:
        return 'unknown'
    low, high = _ALLOCATION_BANDS[complexity_tier]
    if agent_tier < low:
        return 'underpowered'
    overthink = (complexity_tier == 'L1' and agent_tier >= 3
                 and str(run.get('thinking') or '').strip().lower() in ('xhigh', 'max'))
    if agent_tier > high or overthink:
        return 'burn_exempt' if is_burn or run.get('is_burn') is True else 'overkill'
    return 'optimal'


def compute_run_exec_score(run):
    """Score display execution without changing the routing exit classifier."""
    if run.get('exit_class') == 'ok_extended':
        return 75
    kind = classify_exit_kind(run)
    if kind in ('running', 'neutral'):
        return None
    if kind == 'ok':
        extensions = _mapping(run.get('timing')).get('timeout_extensions')
        return 90 if not _number(extensions) else 100 if extensions == 0 else 75
    return _EXEC_FAILURE_SCORES[kind]


def _run_scoring(run, scoring_context):
    context = _mapping(scoring_context)
    role = normalize_role(run.get('role'))[0]
    agent = _dimension(run, 'agent_id')
    tiers = _mapping(context.get('agent_tiers'))
    tier = tiers.get((agent, role), tiers.get(agent, run.get('agent_tier')))
    owns_count = run.get('owns_count')
    if owns_count is None and isinstance(run.get('owns'), (list, tuple)):
        owns_count = len(run['owns'])
    persisted_tier = run.get('complexity_tier')
    if persisted_tier in ALL_COMPLEXITY_TIERS:
        complexity = persisted_tier
    else:
        complexity = derive_complexity_tier(_mapping(context.get('roles')).get(role),
                                           role=role, specialty=run.get('specialty'),
                                           owns_count=owns_count)
    burn = run.get('is_burn')
    if not isinstance(burn, bool):
        burn = str(run.get('pool') or '') in (context.get('burn_pools') or ())
    return (complexity, classify_allocation_fit(run, complexity_tier=complexity,
                                               agent_tier=tier, is_burn=burn),
            compute_run_exec_score(run))


def annotate_runs_scoring(runs, *, outcomes=None, scoring_context=None):
    """Return shallow copies with display scores; nested ledger values stay shared.

    Context roles are normalized role -> config, agent_tiers prefers (agent, role)
    over agent defaults, and burn_pools is a set of pool names. Outcome overrides
    do not alter execution or allocation annotations.
    """
    result = []
    for run in runs:
        complexity, fit, execution = _run_scoring(run, scoring_context)
        result.append(dict(run, complexity_tier=complexity, allocation_fit=fit, exec_score=execution))
    return result


def _dominant_count(counts, labels):
    """Use label order to resolve ties, never input order."""
    return max(labels, key=lambda label: counts[label]) if any(counts[label] for label in labels) else None


def _warm_hit(usage):
    usage = _mapping(usage)
    total, read = usage.get('in_total'), usage.get('cache_read')
    return (read / total * 100.0 if usage.get('coverage') != 'none'
            and _number(total) and total > 0 and _number(read) and read <= total else None)


def _dimension(run, key):
    if key == 'role':
        return normalize_role(run.get(key))[0]
    if key == 'specialty':
        return normalize_specialty(run.get(key))
    if key == 'model':
        return str(run.get('model_resolved') or run.get('model') or '')
    return str(run.get(key) or '')


def build_facets(runs):
    roles, specialties = Counter(), Counter()
    for run in runs:
        roles[_dimension(run, 'role')] += 1
        specialty = _dimension(run, 'specialty')
        if specialty:
            specialties[specialty] += 1
    return ([dict(role=key, runs=n) for key, n in sorted(roles.items(), key=lambda pair: (-pair[1], pair[0]))],
            [dict(specialty=key, runs=n) for key, n in sorted(specialties.items(), key=lambda pair: (-pair[1], pair[0]))])


def aggregate_efficiency(runs, group_keys, *, outcomes=None, scoring_context=None):
    """Aggregate any tuple of dimensions without mutating or truncating input.

    Legacy rated_count/clean_rate_pct include all labels for compatibility;
    trusted_* are the quality metrics. Runtime attempts and quality are separate.
    The legacy pool field denotes the first (normally newest) row's pool.
    """
    group_keys = tuple(group_keys)
    groups = {}
    for run in runs:
        groups.setdefault(tuple(_dimension(run, key) for key in group_keys), []).append(run)
    result = []
    # Peer costs and group weights use exact run strata, never display modes.
    stratum_groups, result_strata = {}, []
    for key, rows in groups.items():
        timings = [_mapping(r.get('timing')) for r in rows]
        usages = [_mapping(r.get('usage')) for r in rows]
        # Display-only success normalization: routing retains its legacy exit
        # classifier, while literal extended OK is a successful completed run.
        kinds = ['ok' if execution_fact(r) in ('ok', 'ok_extended') else classify_exit_kind(r)
                 for r in rows]
        labels = [trusted_outcome(r, outcomes) for r in rows]
        counts = {label: sum(value[0] == label for value in labels) for label in OUTCOME_LABELS}
        rated = sum(counts[label] for label in OUTCOME_LABELS[:-1])
        # Execution failures and inferred operational transitions are not artifact
        # assessments. Keep raw/legacy outcome counts intact for diagnostics.
        eligible = [is_quality_eligible(r, outcomes.get(r.get('run_id')) if outcomes is not None else None)
                    for r in rows]
        quality_labels = [value for value, allowed in zip(labels, eligible) if allowed]
        trusted_n = len(quality_labels)
        trusted_clean = sum(value[0] == 'clean' for value in quality_labels)
        terminal = sum(kind != 'running' for kind in kinds)
        scores = [_run_scoring(r, scoring_context) for r in rows]
        terminal_scores = [score for score, kind in zip(scores, kinds) if kind != 'running']
        complexity_counts = {tier: sum(score[0] == tier for score in terminal_scores)
                             for tier in ALL_COMPLEXITY_TIERS}
        complexity_mode = _dominant_count(complexity_counts, ALL_COMPLEXITY_TIERS)
        allocation_counts = {label: sum(score[1] == label for score in terminal_scores)
                             for label in ALLOCATION_LABELS}
        allocation_fit = _dominant_count(allocation_counts, ALLOCATION_LABELS[:-1]) or 'unknown'
        execution = [score[2] for score in terminal_scores if score[2] is not None]
        execution_sum, exec_n = sum(execution), len(execution)
        quality_sum = sum(QUALITY_LABEL_SCORES[label] for label, _, _ in quality_labels)
        ok_count = sum(kind == 'ok' for kind in kinds)
        tps = [u['out'] / t['model_ms'] * 1000.0 for u, t in zip(usages, timings)
               if _number(u.get('out')) and u['out'] > 0 and _number(t.get('model_ms')) and t['model_ms'] > 0]
        cached = [u for u in usages if _warm_hit(u) is not None]
        scale = max((u['in_total'] for u in cached), default=1)
        cache_hit = (sum(u['cache_read'] / scale for u in cached)
                     / sum(u['in_total'] / scale for u in cached) * 100.0) if cached else None
        costs = [r['cost_api_eq'] for r in rows if _number(r.get('cost_api_eq'))]
        priced_terminal = [(r, kind, lbl_tuple) for r, kind, lbl_tuple in zip(rows, kinds, labels)
                           if kind != 'running' and _number(r.get('cost_api_eq'))]
        priced_spend = sum(r['cost_api_eq'] for r, _, _ in priced_terminal)
        priced_ok_n = sum(1 for _, kind, _ in priced_terminal if kind == 'ok')
        api_eq_per_ok_usd = round(priced_spend / priced_ok_n, 4) if priced_ok_n > 0 else None
        evaluated = [r for r, _, (lbl, src, trusted) in priced_terminal
                     if is_quality_eligible(r, outcomes.get(r.get('run_id')) if outcomes is not None else None)
                     or (lbl == 'fail' and src == 'auto-exit')]
        priced_clean_n = sum(1 for r, _, (lbl, _, _) in priced_terminal if lbl == 'clean'
                             and is_quality_eligible(r, outcomes.get(r.get('run_id')) if outcomes is not None else None))
        api_eq_per_clean_usd = (round(priced_spend / priced_clean_n, 4)
                                if priced_terminal and len(evaluated) == len(priced_terminal) and priced_clean_n > 0 else None)
        ext_known = [_number(t.get('timeout_extensions')) for t in timings]
        extensions = [t['timeout_extensions'] if known else 0 for t, known in zip(timings, ext_known)]
        ok_on_time_count = sum(kind == 'ok' and _number(t.get('timeout_extensions')) and t['timeout_extensions'] == 0
                               for kind, t in zip(kinds, timings))
        post_ext_ok_count = sum(kind == 'ok' and _number(t.get('timeout_extensions')) and t['timeout_extensions'] > 0
                                for kind, t in zip(kinds, timings))
        ok_ext_unknown_count = sum(kind == 'ok' and not _number(t.get('timeout_extensions'))
                                   for kind, t in zip(kinds, timings))
        ttfts = [t['ttft_ms'] for t in timings if _number(t.get('ttft_ms'))]
        # Honest net speed/thinking: only samples with finite 0 <= reasoning <= out qualify.
        net_tps = [(u['out'] - u['reasoning']) / t['model_ms'] * 1000.0 for u, t in zip(usages, timings)
                   if _number(u.get('out')) and u['out'] > 0 and _number(t.get('model_ms')) and t['model_ms'] > 0
                   and _number(u.get('reasoning')) and u['reasoning'] <= u['out']]
        thinking_ratios = [u['reasoning'] / u['out'] * 100.0 for u in usages
                           if _number(u.get('out')) and u['out'] > 0
                           and _number(u.get('reasoning')) and u['reasoning'] <= u['out']]
        extra, ok_durations = [], []
        for r, t in zip(rows, timings):
            elapsed = t.get('execution_elapsed_s')
            base = t.get('base_timeout_s')
            extra.append(t['extra_occupied_s'] if _number(t.get('extra_occupied_s')) else
                         max(0, elapsed - base) if _number(elapsed) and _number(base) else 0)
            if execution_fact(r) in ('ok', 'ok_extended'):
                # Zero/invalid execution clocks fall back to shell duration (matches agent-routing).
                duration = elapsed if _number(elapsed) and elapsed > 0 else r.get('duration_s')
                if _number(duration):
                    ok_durations.append(duration)
        role_facets, specialty_facets = build_facets(rows)
        row = dict(pool=str(rows[0].get('pool') or ''), runs=len(rows),
                   ok_count=ok_count,
                   fail_count=sum(r.get('exit_class') in ('error', 'killed', 'lost')
                                  and not (is_observation_only(r)
                                           and r.get('exit_class') in ('cancelled', 'canceled', 'killed'))
                                  for r in rows),
                   timeout_count=sum(str(r.get('exit_class') or '').startswith('timeout') for r in rows),
                   quota_hits=sum(r.get('quota_hit') is True or r.get('exit_class') == 'quota' for r in rows),
                   terminal_runs=terminal, running_count=len(rows) - terminal,
                   ok_rate_pct=round(ok_count / terminal * 100.0, 1) if terminal else None,
                   dur_p50_s=percentile((r.get('duration_s') for r in rows), 50),
                   dur_p90_s=percentile((r.get('duration_s') for r in rows), 90),
                   ttft_p50_ms=percentile(ttfts, 50),
                   ttft_p25_ms=percentile(ttfts, 25), ttft_p75_ms=percentile(ttfts, 75), ttft_n=len(ttfts),
                   tps_p50=percentile(tps, 50), tps_p25=percentile(tps, 25), tps_p75=percentile(tps, 75), tps_n=len(tps),
                   net_tps_p25=percentile(net_tps, 25), net_tps_p50=percentile(net_tps, 50),
                   net_tps_p75=percentile(net_tps, 75), net_tps_n=len(net_tps),
                   thinking_ratio_p50=percentile(thinking_ratios, 50), thinking_ratio_n=len(thinking_ratios),
                   warm_cache_hit_pct=cache_hit, cache_runs=len(cached),
                   api_eq_p50=percentile(costs, 50), priced_runs=len(costs), rated_count=rated,
                   api_eq_per_ok_usd=api_eq_per_ok_usd, api_eq_per_clean_usd=api_eq_per_clean_usd,
                   clean_rate_pct=round(counts['clean'] / rated * 100.0, 1) if rated else None,
                   outcomes=counts, trusted_rated_count=trusted_n, trusted_clean_count=trusted_clean,
                   trusted_clean_rate_pct=round(trusted_clean / trusted_n * 100.0, 1) if trusted_n else None,
                   auto_failure_count=sum(is_auto_failure(r, outcomes)
                                          and not (is_observation_only(r)
                                                   and str(r.get('exit_class') or '') in ('cancelled', 'canceled', 'killed'))
                                          for r in rows),
                   active_timeout_count=sum(kind == 'active_clip' for kind in kinds),
                   stalled_timeout_count=sum(r.get('exit_class') == 'timeout_stalled' for r in rows),
                   hard_fail_other_count=sum(kind == 'hard_failure' and r.get('exit_class') != 'timeout_stalled'
                                             for kind, r in zip(kinds, rows)),
                   neutral_count=sum(kind == 'neutral' for kind in kinds),
                   unknown_count=sum(kind == 'unknown' for kind in kinds),
                   extended_runs=sum(n > 0 for n in extensions), total_extensions=sum(extensions),
                   extra_occupied_s=sum(extra),
                   ok_on_time_count=ok_on_time_count, post_ext_ok_count=post_ext_ok_count,
                   ok_ext_unknown_count=ok_ext_unknown_count,
                   dur_ok_p50_s=percentile(ok_durations, 50), dur_ok_p90_s=percentile(ok_durations, 90),
                   dur_ok_n=len(ok_durations),
                   legacy_inferred_count=sum(r.get('role_source') == 'legacy_inferred' for r in rows),
                   role_counts={f['role']: f['runs'] for f in role_facets},
                   specialty_counts={f['specialty']: f['runs'] for f in specialty_facets},
                   pools=sorted({str(r['pool']) for r in rows if r.get('pool')}),
                   models=sorted({_dimension(r, 'model') for r in rows if _dimension(r, 'model')}),
                   sample_tier='insufficient' if terminal < 5 else 'low_n' if terminal < 20 else 'established')
        row['scoring'] = dict(
            complexity_counts=complexity_counts, complexity_mode=complexity_mode,
            exec_n=exec_n, exec_score=round(execution_sum / exec_n, 1) if exec_n else None,
            reliability_score=round((execution_sum + 5 * 60) / (exec_n + 5), 1) if exec_n else None,
            quality_n=trusted_n, quality_score=round(quality_sum / trusted_n, 1) if trusted_n else None,
            allocation_counts=allocation_counts, allocation_fit=allocation_fit, efficiency_index=None)
        row.update(zip(group_keys, key))
        result.append(row)
        stratum_totals = {}
        for r, kind, score in zip(rows, kinds, scores):
            if kind != 'running' and _number(r.get('cost_api_eq')):
                stratum = (_dimension(r, 'role'), score[0])
                totals = stratum_totals.get(stratum)
                if totals is None:
                    totals = stratum_totals[stratum] = [0, 0]
                totals[0] += r['cost_api_eq']
                totals[1] += kind == 'ok'
        group_strata = {}
        for stratum, (spend, ok_n) in stratum_totals.items():
            if ok_n:
                cost = spend / ok_n
                group_strata[stratum] = (ok_n, cost)
                stratum_groups.setdefault(stratum, []).append(cost)
        result_strata.append(group_strata)
    baselines = {stratum: percentile(peers, 50) for stratum, peers in stratum_groups.items()
                 if len(peers) >= 2}
    for row, group_strata in zip(result, result_strata):
        expected_spend = matched_spend = 0
        for stratum, (ok_n, cost) in group_strata.items():
            if stratum in baselines:
                expected_spend += ok_n * baselines[stratum]
                matched_spend += ok_n * cost
        if matched_spend > 0:
            row['scoring']['efficiency_index'] = round(max(0.2, min(3.0, expected_spend / matched_spend)), 2)
    result.sort(key=lambda row: (-row['runs'], row.get('agent_id', ''), row.get('thinking', ''),
                                 row.get('role', ''), tuple(str(row.get(k, '')) for k in group_keys)))
    return result


def _complexity_value_error(fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except ValueError as exc:
        return str(exc)
    return None


def run_self_tests():
    tests = []
    def check(name, value):
        tests.append((name, bool(value)))
    def rejects(name, kwargs, message=None):
        try:
            resolve_timeout_policy(**kwargs)
        except ValueError as exc:
            check(name, message is None or str(exc) == message)
        else:
            check(name, False)

    for raw in (None, '', '  '):
        check(f'unlabeled role {raw!r}', normalize_role(raw) == ('', 'unlabeled'))
    for alias, role in ROLE_ALIASES.items():
        check(f'canonical alias {alias}', normalize_role(' ' + alias.upper() + ' ') == (role, 'legacy_alias'))
    check('built-in and custom role slugs', all(normalize_role(r) == (r, 'explicit') for r in CANONICAL_ROLES + ('data-ops', 'a' * 32)))
    check('invalid role slugs', all(normalize_role(r) == ('', 'invalid') for r in ('a', '-abc', 'has space', 'a' * 33, 'x_y')))
    check('role filter distinguishes all, aliases and unlabeled', normalize_role_filter('') is None and normalize_role_filter('@unlabeled') == '' and normalize_role_filter('write') == 'project-coding')
    check('specialty normalization and boundaries', normalize_specialty(' Backend-Systems ') == 'backend-systems' and normalize_specialty('a' * 40) == 'a' * 40 and all(normalize_specialty(v) == '' for v in (None, '', 'a', 'a' * 41, 'bad_name')))
    for value in sorted(ACTIVE_CLIPS) + ['timeout_active_legacy']:
        check(f'active exit takes precedence {value}', is_active_clip(value) and classify_exit_kind(dict(exit_class=value, exit_code=142)) == 'active_clip')
    for value in HARD_FAILURES:
        check(f'hard failure {value}', classify_exit_kind(dict(exit_class=value, exit_code=0)) == 'hard_failure')
    check('neutral diagnoses override nonzero codes', all(classify_exit_kind(dict(exit_class=v, exit_code=1)) == 'neutral' for v in ('killed', 'quota', 'cancelled', 'canceled')))
    check('E02: quota_hit plus generic hard failure is pool-neutral',
          classify_exit_kind(dict(exit_class='timeout_stalled', exit_code=1, quota_hit=True)) == 'neutral'
          and classify_infra_scope(dict(exit_class='error', quota_hit=True)) == 'pool_quota'
          and execution_fact(dict(exit_class='error', quota_hit=True)) == 'neutral')
    check('E03: exit 75 is pool-neutral before nonzero fallback',
          classify_exit_kind(dict(exit_code=75)) == 'neutral'
          and classify_infra_scope(dict(exit_code=75)) == 'pool_quota'
          and execution_fact(dict(exit_code=75)) == 'neutral')
    infra_scopes = {'auth': 'auth', 'auth_error': 'auth', 'install': 'install',
                    'missing_cli': 'install', 'network': 'network', 'cancelled': 'cancelled',
                    'canceled': 'cancelled', 'killed': 'cancelled', 'interrupted': 'cancelled',
                    'quota_429': 'pool_quota'}
    check('E04: auth/install/network/cancellation are neutral with exact scope',
          all(classify_exit_kind(dict(exit_class=kind, exit_code=1)) == 'neutral'
              and classify_infra_scope(dict(exit_class=kind, exit_code=1)) == scope
              for kind, scope in infra_scopes.items())
          and classify_infra_scope(dict(exit_class='ok')) is None
          and classify_infra_scope(dict(exit_class='error', exit_code=130)) == 'cancelled')
    check('L4 E04: missing executable rc127 is install-neutral even with a generic error',
          all(classify_exit_kind(dict(exit_code=127, exit_class=kind)) == 'neutral'
              and classify_infra_scope(dict(exit_code=127, exit_class=kind)) == 'install'
              for kind in ('', 'error', 'failed')))
    for evidence, source in (('auto_rework', 'orchestrator'), ('execution_diagnostic', 'user'), ('artifact_assessment', 'auto-exit')):
        diagnostic_rows = [dict(run_id=f'diagnostic-{i}', ts=100 + i, exit_class='ok',
                                outcome='rework', outcome_source=source, outcome_evidence_kind=evidence)
                           for i in range(5)]
        diagnostic_health = evaluate_agent_health(diagnostic_rows, now=200)
        check(f'L4 Artifact: {source}/{evidence} cannot degrade artifact health',
              not diagnostic_health['qual_degraded'] and diagnostic_health['qual_recent_n'] == 0)
    health_now = 1800000000.0
    def health_row(index, exit_class='ok', **extra):
        return dict(run_id=f'health_{index}', ts=health_now - 1000 + index,
                    exit_class=exit_class, exit_code=0 if exit_class == 'ok' else 1, **extra)
    e05_rows = [health_row(i) for i in range(18)] + [health_row(18, 'error'), health_row(19, 'error')]
    e05_health = evaluate_agent_health(e05_rows, now=health_now)
    check('E05: eighteen unrated OK plus two errors never trigger a 24h ban',
          not e05_health['degraded'] and e05_health['health_state'] == 'healthy'
          and e05_health['exec_recent_n'] == 5 and e05_health['exec_recent_bad'] == 2
          and e05_health['qual_recent_n'] == 0)
    e06_rows = [health_row(30 + i) for i in range(5)]
    e06_outcomes = {row['run_id']: {'label': label, 'source': 'user'}
                    for row, label in zip(e06_rows, ('fail', 'rework', 'clean', 'takeover', 'clean'))}
    e06_health = evaluate_agent_health(e06_rows, e06_outcomes, now=health_now)
    check('E06: bad rated OK artifacts degrade quality only',
          not e06_health['exec_degraded'] and e06_health['qual_degraded']
          and e06_health['exec_recent_bad'] == 0 and e06_health['qual_recent_bad'] == 3)
    e07_rows = [health_row(40), health_row(41), health_row(42, 'error'),
                health_row(43, 'error'), health_row(44, 'error')]
    e07_degraded = evaluate_agent_health(e07_rows, now=health_now)
    e07_half_open = evaluate_agent_health(e07_rows, now=health_now + 86401)
    probe_ts = health_now - 1000 + 44 + 86400 + 1
    e07_success = evaluate_agent_health(e07_rows + [dict(health_row(45), ts=probe_ts)], now=probe_ts)
    e07_failure = evaluate_agent_health(e07_rows + [dict(health_row(45, 'error'), ts=probe_ts)], now=probe_ts)
    e07_neutral = evaluate_agent_health(e07_rows + [dict(health_row(45, 'network'), ts=probe_ts)], now=probe_ts)
    check('E07: anchored 24h expiry enters half_open and permits one probe',
          e07_degraded['exec_degraded'] and e07_degraded['cooldown_hours_left'] > 23
          and e07_half_open['health_state'] == 'half_open' and not e07_half_open['degraded']
          and e07_half_open['recovery_probe_eligible']
          and e07_success['health_state'] == 'healthy' and e07_failure['health_state'] == 'degraded'
          and 23.9 < e07_failure['cooldown_hours_left'] <= 24
          and e07_neutral['health_state'] == 'half_open' and e07_neutral['recovery_probe_eligible'])
    e07_early = evaluate_agent_health(e07_rows + [health_row(45), health_row(46)], now=health_now)
    check('two consecutive applicable successes heal degradation early',
          e07_early['health_state'] == 'healthy' and not e07_early['degraded'])
    e09_probe = dict(health_row(45), ts=probe_ts)
    e09_health = evaluate_agent_health(e07_rows + [e09_probe], now=probe_ts)
    e09_qual = evaluate_agent_health(e06_rows + [health_row(55)], e06_outcomes, now=health_now)
    qual_probe_ts = health_now + 86401
    unrated_qual_probe = dict(health_row(56), ts=qual_probe_ts)
    e09_qual_half_open = evaluate_agent_health(
        e06_rows + [unrated_qual_probe], e06_outcomes, now=qual_probe_ts)
    clean_qual_probe = dict(health_row(57), ts=qual_probe_ts)
    clean_qual_outcomes = dict(e06_outcomes)
    clean_qual_outcomes[clean_qual_probe['run_id']] = {'label': 'clean', 'source': 'user'}
    e09_qual_healed = evaluate_agent_health(
        e06_rows + [clean_qual_probe], clean_qual_outcomes, now=qual_probe_ts)
    check('E09: unrated OK heals execution only and never invents quality recovery',
          e09_health['exec_state'] == 'healthy' and e09_health['qual_recent_n'] == 0
          and e09_qual['qual_degraded'] and e09_qual['qual_state'] == 'degraded'
          and e09_qual['qual_recent_n'] == 5
          and e09_qual_half_open['qual_state'] == 'half_open'
          and e09_qual_half_open['health_state'] == 'half_open'
          and e09_qual_healed['qual_state'] == 'healthy')
    check('running start, ok and fallback code semantics', classify_exit_kind(dict(ev='start')) == 'running' and classify_exit_kind(dict(exit_class='ok', exit_code=1)) == 'ok' and classify_exit_kind(dict(exit_code=0)) == 'ok' and classify_exit_kind(dict(exit_code=-15)) == 'hard_failure' and classify_exit_kind(dict(exit_class='lost', exit_code=1)) == 'unknown' and classify_exit_kind(dict(exit_code=True)) == 'unknown')
    run = dict(run_id='r1', outcome='clean', outcome_source='user')
    check('copied ledger trusted outcome', trusted_outcome(run) == ('clean', 'user', True))
    check('P1-9 literal extended OK scores as completed without changing routing classification',
          all(execution_fact(dict(exit_class='ok_extended', timing=timing)) == 'ok_extended'
              and compute_run_exec_score(dict(exit_class='ok_extended', timing=timing)) == 75
              for timing in ({}, {'timeout_extensions': 0}, {'timeout_extensions': 3}))
          and classify_exit_kind(dict(exit_class='ok_extended')) == 'unknown')
    extended_ok = aggregate_efficiency([dict(exit_class='ok_extended', cost_api_eq=1.25, duration_s=20)], ())[0]
    check('P1-9 priced extended OK counts as successful in display rates and cost denominators',
          extended_ok['ok_count'] == 1 and extended_ok['unknown_count'] == 0
          and extended_ok['ok_rate_pct'] == 100.0 and extended_ok['api_eq_per_ok_usd'] == 1.25
          and extended_ok['dur_ok_n'] == 1 and extended_ok['dur_ok_p50_s'] == 20
          and classify_exit_kind(dict(exit_class='ok_extended')) == 'unknown')
    for source in ('user', 'inspector', 'orchestrator', 'auto-exit', ''):
        check(f'quality provenance trust boundary {source!r}',
              trusted_outcome(dict(outcome='clean', outcome_source=source))
              == ('clean', source, source in ('user', 'inspector', 'orchestrator')))
    check('override string never inherits provenance', trusted_outcome(run, {'r1': 'fail'}) == ('fail', '', False))
    check('auto failures are execution, not quality', is_auto_failure(run, {'r1': dict(label='fail', source='auto-exit')}) and not trusted_outcome(run, {'r1': dict(label='fail', source='auto-exit')})[2])
    check('unrated is never trusted', not trusted_outcome(dict(outcome='unrated', outcome_source='inspector'))[2])
    for exit_class in ('ok', 'ok_extended', 'error', 'timeout_working', 'timeout_stalled', 'lost', 'cancelled', 'running'):
        for source in ('user', 'inspector', 'orchestrator', 'auto-exit', ''):
            for evidence in (None, '', 'artifact_assessment', 'operational_takeover', 'auto_rework', 'unknown'):
                for label in ('clean', 'rework', 'takeover', 'fail', 'unrated'):
                    assessment = dict(label=label, source=source, evidence_kind=evidence)
                    expected = (exit_class in ('ok', 'ok_extended') and source in TRUSTED_OUTCOME_SOURCES
                                and label != 'unrated' and evidence in (None, '', 'artifact_assessment'))
                    row = dict(run_id='quality', exit_class=exit_class, outcome=label,
                               outcome_source=source, outcome_evidence_kind=evidence)
                    check(f'quality gate {exit_class}/{source}/{evidence}/{label}',
                          is_quality_eligible(row, assessment) == expected
                          and is_quality_eligible(row) == expected)
    diagnostic = dict(run_id='diagnostic', exit_class='ok', outcome='rework', outcome_source='orchestrator',
                      outcome_evidence_kind='auto_rework')
    diagnostic_stats = aggregate_efficiency([diagnostic], ())[0]
    check('diagnostic transitions retain raw labels without quality leakage',
          diagnostic_stats['outcomes']['rework'] == 1 and diagnostic_stats['trusted_rated_count'] == 0
          and diagnostic_stats['scoring']['quality_score'] is None)
    check('explicit assessment overrides diagnostic evidence without inheriting it',
          is_quality_eligible(diagnostic, dict(label='fail', source='user', evidence_kind='artifact_assessment'))
          and not is_quality_eligible(diagnostic, 'clean'))
    for preset, base in PRESET_TIMEOUT_DEFAULTS.items():
        p = resolve_timeout_policy(preset=preset)
        check(f'preset policy {preset!r}', p['timeout_mode'] == 'dynamic' and p['base_timeout_s'] == base and p['max_timeout_s'] == base * 2 and p['child_timeout_s'] == base * 2)
    check('explicit timeout remains hard by default', resolve_timeout_policy(explicit_timeout=90)['timeout_mode'] == 'hard')
    check('explicit dynamic opt-in', resolve_timeout_policy(explicit_timeout=90, dynamic_timeout=True)['max_timeout_s'] == 180)
    check('explicit max opts in and clamps admin ceiling', resolve_timeout_policy(explicit_timeout=600, max_timeout=5000)['max_timeout_s'] == HARD_ADMIN_MAX_S)
    check('max equal base is hard', resolve_timeout_policy(explicit_timeout=600, max_timeout=600)['timeout_mode'] == 'hard')
    for kw in (dict(hard_timeout=True), dict(env_dynamic=False)):
        p = resolve_timeout_policy(explicit_timeout=90, max_timeout=300, dynamic_timeout=True, **kw)
        check(f'hard override {kw}', p['timeout_mode'] == 'hard' and p['max_timeout_s'] == 90)
    check('planner budget is dynamic, explicit wins', resolve_timeout_policy(planner_budget=240)['max_timeout_s'] == 480 and resolve_timeout_policy(planner_budget=240, explicit_timeout=120)['base_timeout_s'] == 120)
    check('dynamic cap never shortens base', resolve_timeout_policy(planner_budget=2400)['max_timeout_s'] == 2400 and resolve_timeout_policy(planner_budget=1200)['max_timeout_s'] == 1800)
    check('recommendation stays advisory', resolve_timeout_policy(preset='quick', recommended_timeout_s=3500)['max_timeout_s'] == 180)
    for kwargs in ({}, dict(preset='quick'), dict(planner_budget=2400),
                   dict(explicit_timeout=90), dict(explicit_timeout=90, dynamic_timeout=True),
                   dict(max_timeout=3000), dict(hard_timeout=True), dict(env_dynamic=False)):
        legacy = resolve_timeout_policy(**kwargs)
        check(f'absent/empty complexity preserves legacy policy {kwargs}',
              legacy == resolve_timeout_policy(complexity_tier=None, **kwargs)
              == resolve_timeout_policy(complexity_tier='', **kwargs)
              and 'complexity_tier' not in legacy)
    for tier, base, maximum in (('L1', 90, 180), ('L2', 90, 180),
                                 ('L3', 300, 600), ('L4', 600, 2400)):
        policy = resolve_timeout_policy(preset='quick', complexity_tier=tier)
        check(f'{tier} dynamic floor and cap',
              policy['complexity_tier'] == tier and policy['timeout_mode'] == 'dynamic'
              and policy['base_timeout_s'] == base and policy['max_timeout_s'] == maximum
              and policy['child_timeout_s'] == maximum)
        explicit = resolve_timeout_policy(explicit_timeout=90, dynamic_timeout=True, complexity_tier=tier)
        check(f'{tier} preserves explicit dynamic base',
              explicit['base_timeout_s'] == 90 and explicit['max_timeout_s'] == (2400 if tier == 'L4' else 180))
        for overrides in (dict(hard_timeout=True), dict(env_dynamic=False), dict(explicit_timeout=90)):
            hard = resolve_timeout_policy(preset='quick', complexity_tier=tier, **overrides)
            check(f'{tier} preserves hard mode {overrides}',
                  hard['timeout_mode'] == 'hard' and hard['base_timeout_s'] == hard['max_timeout_s'] == 90)
        bounded = resolve_timeout_policy(preset='quick', max_timeout=120, complexity_tier=tier)
        check(f'{tier} respects explicit max without raising floor',
              bounded['base_timeout_s'] == 90 and bounded['max_timeout_s'] == 120)
    check('L3 keeps global dynamic cap',
          resolve_timeout_policy(planner_budget=1200, complexity_tier='L3')['max_timeout_s'] == 1800)
    for base, maximum in ((300, 2400), (1200, 2400), (1500, 3000), (2400, 3600), (3600, 3600)):
        policy = resolve_timeout_policy(planner_budget=base, complexity_tier='L4')
        check(f'L4 scales cap through admin ceiling for budget={base}',
              policy['base_timeout_s'] == max(base, 600) and policy['max_timeout_s'] == maximum)
    rejects('L4 planner budget above admin ceiling rejected',
            dict(planner_budget=3601, complexity_tier='L4'),
            f'base_timeout (3601) exceeds hard admin maximum ({HARD_ADMIN_MAX_S})')
    rejects('L4 explicit dynamic timeout above admin ceiling rejected',
            dict(explicit_timeout=3601, dynamic_timeout=True, complexity_tier='L4'),
            f'base_timeout (3601) exceeds hard admin maximum ({HARD_ADMIN_MAX_S})')
    for tier in ('l4', 'L5', ' ', 4, False, [], {}):
        rejects(f'invalid complexity tier {tier!r}', dict(complexity_tier=tier),
                'complexity_tier must be one of L1, L2, L3, L4')
    rejects('hard mode rejects invalid complexity tier', dict(complexity_tier='L5', hard_timeout=True))
    check('steps, windows and observability', resolve_timeout_policy(explicit_timeout=30)['extend_step_s'] == 60 and resolve_timeout_policy(explicit_timeout=30)['active_window_s'] == 30.0 and resolve_timeout_policy(extend_step=75, active_window=25, adapter='pi')['observability'] == 'structured' and resolve_timeout_policy(adapter='agy')['observability'] == 'structured' and resolve_timeout_policy(adapter='unknown')['observability'] == 'opaque')
    rejects('max below base rejected', dict(explicit_timeout=100, max_timeout=99), 'max_timeout (99) must be >= base_timeout (100)')
    for value in (0, -1, True, 1.5, 'oops', float('inf')):
        rejects(f'invalid base {value!r}', dict(explicit_timeout=value))
    rejects('nonfinite active window rejected', dict(active_window=float('nan')))
    # P1 #4: contradictory/non-positive inputs fail loudly even in hard mode.
    rejects('hard mode still rejects max below base', dict(explicit_timeout=100, max_timeout=99, hard_timeout=True),
            'max_timeout (99) must be >= base_timeout (100)')
    rejects('env_dynamic=False still rejects max below base', dict(explicit_timeout=100, max_timeout=99, env_dynamic=False),
            'max_timeout (99) must be >= base_timeout (100)')
    for value in (0, -5, True, 1.5):
        rejects(f'invalid max_timeout {value!r} rejected in hard mode', dict(explicit_timeout=100, max_timeout=value, hard_timeout=True))
    for value in (0, -1, True):
        rejects(f'invalid planner_budget {value!r} rejected even when explicit timeout wins', dict(explicit_timeout=100, planner_budget=value))
    for value in (0, -1, True, 1.5):
        rejects(f'extend_step {value!r} rejected instead of defaulting', dict(extend_step=value))
    for value in (0, 0.0, -1, -0.5, True, float('inf')):
        rejects(f'active_window {value!r} rejected instead of defaulting', dict(active_window=value))
    check('valid hard-mode max below ceiling still resolves to base', resolve_timeout_policy(explicit_timeout=100, max_timeout=100, hard_timeout=True)['max_timeout_s'] == 100)
    fixtures = [dict(agent_id='a', thinking='high', role='write', specialty='Backend-Systems', pool='p', model='old', model_resolved='new',
                     run_id='ok', exit_class='ok', duration_s=999, outcome='clean', outcome_source='inspector',
                     timing=dict(execution_elapsed_s=120, base_timeout_s=90, timeout_extensions=2)),
                dict(agent_id='a', thinking='high', role='project-coding', exit_class='timeout_working', outcome='fail', outcome_source='auto-exit',
                     timing=dict(timeout_extensions=1, extra_occupied_s=40)),
                dict(agent_id='a', thinking='high', exit_class='running'),
                dict(agent_id='a', thinking='high', exit_class='timeout_stalled', outcome='rework', outcome_source='user')]
    stats = aggregate_efficiency(fixtures, ('agent_id', 'thinking'))[0]
    check('terminal denominator excludes running', stats['runs'] == 4 and stats['terminal_runs'] == 3 and stats['running_count'] == 1 and stats['ok_rate_pct'] == 33.3)
    check('legacy and trusted quality separated', stats['rated_count'] == 3 and stats['clean_rate_pct'] == 33.3 and stats['trusted_rated_count'] == 1 and stats['trusted_clean_count'] == 1 and stats['trusted_clean_rate_pct'] == 100 and stats['auto_failure_count'] == 1)
    check('extension and clip telemetry', stats['active_timeout_count'] == stats['stalled_timeout_count'] == 1 and stats['extended_runs'] == 2 and stats['total_extensions'] == 3 and stats['extra_occupied_s'] == 70 and stats['post_ext_ok_count'] == 1)
    check('ok durations use execution clock only for ok rows', stats['dur_ok_n'] == 1 and stats['dur_ok_p50_s'] == stats['dur_ok_p90_s'] == 120)
    check('role, specialty, pool and resolved model provenance', stats['role_counts'] == {'project-coding': 2, '': 2} and stats['specialty_counts'] == {'backend-systems': 1} and stats['pools'] == ['p'] and stats['models'] == ['new'])
    check('role aggregation normalizes without mutating inputs', aggregate_efficiency(fixtures, ('role',))[0]['role'] == '' and fixtures[0]['role'] == 'write')
    check('all running success rate is unknown', aggregate_efficiency([dict(exit_class='running')], ())[0]['ok_rate_pct'] is None)
    # P1 #3: trusted quality counts are bounded by terminal_runs (running attempts never count).
    early = aggregate_efficiency([dict(exit_class='running', outcome='clean', outcome_source='user')], ())[0]
    check('early user rating on a running attempt never yields 1/0 trusted',
          early['terminal_runs'] == 0 and early['trusted_rated_count'] == 0 and early['trusted_clean_count'] == 0
          and early['trusted_clean_rate_pct'] is None)
    five_ok = [dict(exit_class='ok', outcome='clean', outcome_source='user') for _ in range(5)]
    mixed = aggregate_efficiency(five_ok + [dict(ev='start', outcome='clean', outcome_source='inspector'),
                                            dict(exit_class='running', outcome='fail', outcome_source='user')], ())[0]
    check('running rated attempts never produce 6/5 trusted',
          mixed['terminal_runs'] == 5 and mixed['running_count'] == 2 and mixed['trusted_rated_count'] == 5
          and mixed['trusted_clean_count'] == 5 and mixed['trusted_clean_rate_pct'] == 100.0
          and mixed['trusted_rated_count'] <= mixed['terminal_runs'])
    via_overrides = aggregate_efficiency([dict(run_id='live', exit_class='running'), dict(run_id='done', exit_class='ok')], (),
                                         outcomes={'live': dict(label='clean', source='user'), 'done': dict(label='clean', source='user')})[0]
    check('trusted override on a running run is excluded from the terminal numerator',
          via_overrides['terminal_runs'] == 1 and via_overrides['trusted_rated_count'] == 1 and via_overrides['trusted_clean_count'] == 1)
    # P1 #6: non-positive execution_elapsed_s is invalid and falls back to duration_s (as agent-routing does).
    zero_exec = aggregate_efficiency([dict(exit_class='ok', duration_s=60, timing=dict(execution_elapsed_s=0)),
                                      dict(exit_class='ok', duration_s=70, timing=dict(execution_elapsed_s=-3)),
                                      dict(exit_class='ok', duration_s=80, timing=dict(execution_elapsed_s=40))], ())[0]
    check('ok duration percentiles ignore execution_elapsed_s <= 0 and use duration_s',
          zero_exec['dur_ok_n'] == 3 and zero_exec['dur_ok_p50_s'] == 60 and math.isclose(zero_exec['dur_ok_p90_s'], 68))
    check('zero execution clock with zero duration_s stays a valid zero-length sample',
          aggregate_efficiency([dict(exit_class='ok', duration_s=0, timing=dict(execution_elapsed_s=0))], ())[0]['dur_ok_p50_s'] == 0)
    check('empty aggregates and facets', aggregate_efficiency([], ('agent_id',)) == [] and build_facets([]) == ([], []))
    for n, tier in ((4, 'insufficient'), (5, 'low_n'), (19, 'low_n'), (20, 'established')):
        check(f'sample tier {n}', aggregate_efficiency([dict(exit_class='ok')] * n, ())[0]['sample_tier'] == tier)
    check('facets use all rows beyond response limit', build_facets(fixtures * 30)[0] == [dict(role='', runs=60), dict(role='project-coding', runs=60)] and build_facets(fixtures * 30)[1] == [dict(specialty='backend-systems', runs=30)])
    check('arbitrary dimensions and stable ties', [r['pool'] for r in aggregate_efficiency([dict(pool='z'), dict(pool='a')], ('pool',))] == ['a', 'z'])
    check('invalid numeric telemetry remains strict JSON', bool(json.dumps(aggregate_efficiency([dict(exit_class='ok', duration_s=float('nan'), timing=dict(execution_elapsed_s=float('inf')), usage=dict(out=1e308), cost_api_eq=float('nan'))], ()), allow_nan=False)))
    # Slice 2A: deterministic legacy role inference for run_id-less historical rows.
    legacy_base = dict(run_id='legacy_3', role='', mode='', preset='')
    check('legacy read-only quick maps to scout', infer_legacy_role(dict(legacy_base, mode='read-only', preset='quick')) == ('scout', 'legacy_inferred'))
    check('legacy read-only ephemeral maps to review', infer_legacy_role(dict(legacy_base, mode='read-only', preset='ephemeral')) == ('review', 'legacy_inferred'))
    check('legacy write with engineering or blank preset maps to project-coding', all(infer_legacy_role(dict(legacy_base, mode='write', preset=preset)) == ('project-coding', 'legacy_inferred') for preset in ('engineering', '')))
    check('unmapped legacy mode/preset combinations stay unlabeled', all(infer_legacy_role(dict(legacy_base, mode=mode, preset=preset)) == ('', 'unlabeled') for mode, preset in (('read-only', 'engineering'), ('read-only', ''), ('write', 'quick'), ('write', 'ephemeral'), ('', ''))))
    check('inference never relabels modern, labeled or originally invalid rows',
          infer_legacy_role(dict(run_id='r1', role='', mode='read-only', preset='quick')) == ('', 'unlabeled')
          and infer_legacy_role(dict(run_id='legacy_1', role='scout', mode='write', preset='engineering')) == ('', 'unlabeled')
          and infer_legacy_role(dict(run_id='legacy_2', role='write', mode='read-only', preset='quick')) == ('', 'unlabeled')
          and infer_legacy_role(dict(run_id='legacy_2', role='bad role', mode='read-only', preset='quick')) == ('', 'unlabeled'))
    check('inference accepts only blank roles with genuine synthetic legacy provenance',
          infer_legacy_role(dict(run_id='', role=None, _synthesized_legacy=True,
                                 mode='read-only', preset='quick')) == ('scout', 'legacy_inferred')
          and infer_legacy_role(dict(run_id='legacy_4', role='   ', mode='read-only', preset='quick')) == ('scout', 'legacy_inferred')
          and infer_legacy_role(dict(run_id='', role='', mode='read-only', preset='quick')) == ('', 'unlabeled'))
    # Slice 2A: mutually-exclusive terminal reliability buckets partition non-running runs.
    reliability = aggregate_efficiency([
        dict(exit_class='ok', timing=dict(timeout_extensions=0)),
        dict(exit_class='ok', timing=dict(timeout_extensions=2)),
        dict(exit_code=0, timing=dict(timeout_extensions=1)),
        dict(exit_class='ok'),
        dict(exit_class='timeout_working'),
        dict(exit_class='timeout_stalled'),
        dict(exit_class='error'),
        dict(exit_code=1),
        dict(exit_class='killed'),
        dict(exit_class='lost'),
        dict(exit_class='running'),
    ], ())[0]
    reliability_sum = sum(reliability[key] for key in ('ok_on_time_count', 'post_ext_ok_count', 'ok_ext_unknown_count',
                                                       'active_timeout_count', 'stalled_timeout_count', 'hard_fail_other_count',
                                                       'neutral_count', 'unknown_count'))
    check('all eight terminal reliability buckets partition terminal_runs with unknown extensions separate',
          reliability['terminal_runs'] == 10 and reliability['running_count'] == 1
          and reliability_sum == reliability['terminal_runs']
          and reliability['ok_on_time_count'] == 1 and reliability['post_ext_ok_count'] == 2
          and reliability['ok_ext_unknown_count'] == 1
          and reliability['extended_runs'] == 2 and reliability['total_extensions'] == 3
          and reliability['active_timeout_count'] == 1 and reliability['stalled_timeout_count'] == 1
          and reliability['hard_fail_other_count'] == 2 and reliability['neutral_count'] == 1
          and reliability['unknown_count'] == 1)
    # Slice 2A: honest speed/thinking percentiles and normalized cost per completion.
    speed = aggregate_efficiency([
        dict(exit_class='ok', usage=dict(out=100, reasoning=20), timing=dict(ttft_ms=100, model_ms=2000)),
        dict(exit_class='ok', usage=dict(out=50), timing=dict(ttft_ms=300, model_ms=1000)),
    ], ())[0]
    check('ttft and tps quartiles report honest values and sample sizes',
          speed['ttft_n'] == 2 and speed['ttft_p25_ms'] == 150 and speed['ttft_p75_ms'] == 250
          and speed['tps_n'] == 2 and speed['tps_p25'] == 50 and speed['tps_p75'] == 50)
    check('net tps requires finite reasoning and never fakes zero samples',
          speed['net_tps_n'] == 1 and speed['net_tps_p25'] == speed['net_tps_p50'] == speed['net_tps_p75'] == 40.0
          and speed['thinking_ratio_n'] == 1 and speed['thinking_ratio_p50'] == 20.0)
    missing_reasoning = aggregate_efficiency([dict(exit_class='ok', usage=dict(out=50), timing=dict(model_ms=1000))], ())[0]
    check('net tps and thinking ratio stay None, not 0, when reasoning is unknown',
          missing_reasoning['net_tps_p25'] is None and missing_reasoning['net_tps_p50'] is None
          and missing_reasoning['net_tps_p75'] is None and missing_reasoning['net_tps_n'] == 0
          and missing_reasoning['thinking_ratio_p50'] is None and missing_reasoning['thinking_ratio_n'] == 0)
    check('reasoning above output is excluded from net speed and thinking ratio',
          aggregate_efficiency([dict(exit_class='ok', usage=dict(out=10, reasoning=20), timing=dict(model_ms=1000))], ())[0]['net_tps_n'] == 0)
    unpriced = aggregate_efficiency([dict(exit_class='ok'), dict(exit_class='error')], ())[0]
    check('cost per completion stays None without priced runs', unpriced['api_eq_per_ok_usd'] is None and unpriced['api_eq_per_clean_usd'] is None)
    zero_ok = aggregate_efficiency([dict(exit_class='error', cost_api_eq=1.0)], ())[0]
    check('cost per completion stays None when nothing succeeded despite priced runs', zero_ok['api_eq_per_ok_usd'] is None and zero_ok['api_eq_per_clean_usd'] is None)
    unpriced_ok = aggregate_efficiency([dict(exit_class='ok', outcome='clean', outcome_source='user'),
                                        dict(exit_class='error', cost_api_eq=1.5)], ())[0]
    check('an unpriced OK cannot borrow spend from a priced error',
          unpriced_ok['api_eq_per_ok_usd'] is None and unpriced_ok['api_eq_per_clean_usd'] is None)
    priced = aggregate_efficiency([dict(exit_class='ok', cost_api_eq=0.5, outcome='clean', outcome_source='user'),
                                   dict(exit_class='error', cost_api_eq=1.5)], ())[0]
    check('priced OK cost is terminal-cohort based while unrated errors block clean cost',
          priced['api_eq_per_ok_usd'] == 2.0 and priced['api_eq_per_clean_usd'] is None)
    priced_auto_fail = aggregate_efficiency([dict(exit_class='ok', cost_api_eq=0.5, outcome='clean', outcome_source='user'),
                                             dict(exit_class='error', cost_api_eq=1.5, outcome='fail', outcome_source='auto-exit')], ())[0]
    check('auto-exit failures provide evaluated coverage for clean completion cost',
          priced_auto_fail['api_eq_per_ok_usd'] == 2.0 and priced_auto_fail['api_eq_per_clean_usd'] == 2.0
          and priced_auto_fail['api_eq_per_clean_usd'] >= priced_auto_fail['api_eq_per_ok_usd'])
    inferred = aggregate_efficiency([dict(role_source='legacy_inferred', exit_class='ok'),
                                     dict(role_source='explicit', exit_class='ok'), dict(exit_class='ok')], ())[0]
    check('legacy_inferred provenance is counted per group', inferred['legacy_inferred_count'] == 1)
    # Slice 2B-2: display scoring is pure and independent of routing economics.
    check('complexity fallback roles and aliases',
          [derive_complexity_tier(role=role) for role in ('scout', 'fast-task', 'project-coding', 'review', 'advisor', 'data-ops', '', 'write')]
          == ['L1', 'L1', 'L2', 'L3', 'L3', 'L2', 'L2', 'L2'])
    check('complexity minimum tier thresholds for custom roles',
          [derive_complexity_tier(dict(min_tier=tier)) for tier in (1, 2, 3, 4)] == list(COMPLEXITY_TIERS))
    check('static deadline_s never promotes or discounts complexity',
          derive_complexity_tier(dict(min_tier=1, deadline_s=240)) == 'L1'
          and derive_complexity_tier(dict(min_tier=2, deadline_s=9999)) == 'L2'
          and derive_complexity_tier(dict(min_tier=3, deadline_s=10)) == 'L3'
          and derive_complexity_tier(dict(min_tier=2, bad_outcome_usd=20)) == 'L3'
          and derive_complexity_tier(dict(min_tier=3), owns_count=4) == 'L4')
    check('complexity damage bump applies once and ignores deadline_s',
          derive_complexity_tier(dict(min_tier=1, deadline_s=240, bad_outcome_usd=20)) == 'L2'
          and derive_complexity_tier(dict(min_tier=1, deadline_s=240, bad_outcome_usd=20),
                                     role='scout', owns_count=10) == 'L2')
    check('non-integer min_tier falls back while specialty never blanket-discounts',
          derive_complexity_tier(dict(min_tier=2.5)) == 'L2'
          and derive_complexity_tier(dict(min_tier=2.5, deadline_s=60)) == 'L2'
          and derive_complexity_tier(dict(min_tier=3, deadline_s=60), specialty='reverify') == 'L3'
          and all(derive_complexity_tier(dict(min_tier=3), specialty=s) == 'L3'
                  for s in ('reverify', 'audit-fix', 'test-suite')))
    check('complexity just below adjustments and invalid config use fallback',
          derive_complexity_tier(dict(min_tier=1, deadline_s=239, bad_outcome_usd=19.9), owns_count=3) == 'L1'
          and derive_complexity_tier(dict(min_tier=True, deadline_s=None), role='review') == 'L3'
          and derive_complexity_tier(dict(min_tier=5), role='scout') == 'L1')
    custom_context = dict(roles={'data-ops': dict(min_tier=3, deadline_s=240)},
                          agent_tiers={('a', 'data-ops'): 4, 'a': 1}, burn_pools={'burn'})
    custom_run = dict(agent_id='a', role='data-ops', exit_class='ok', pool='burn',
                      owns=['one', 'two', 'three', 'four'], timing=dict(timeout_extensions=0))
    custom_before = json.dumps(custom_run, sort_keys=True)
    custom_annotated = annotate_runs_scoring([custom_run], scoring_context=custom_context)[0]
    check('custom roles annotation and shallow-copy nonmutation',
          custom_annotated['complexity_tier'] == 'L4' and custom_annotated['allocation_fit'] == 'optimal'
          and custom_annotated['exec_score'] == 100 and custom_annotated is not custom_run
          and custom_annotated['timing'] is custom_run['timing']
          and json.dumps(custom_run, sort_keys=True) == custom_before)
    persisted_l4 = annotate_runs_scoring(
        [dict(role='project-coding', complexity_tier='L4', agent_tier=4, exit_class='ok')])
    check('explicit persisted L4 project-coding run scores allocation_fit optimal instead of L2 overkill',
          persisted_l4[0]['complexity_tier'] == 'L4'
          and persisted_l4[0]['allocation_fit'] == 'optimal'
          and annotate_runs_scoring(
              [dict(role='project-coding', complexity_tier='invalid', agent_tier=4)],
              scoring_context={'roles': {'project-coding': dict(min_tier=2)}})[0]['complexity_tier'] == 'L2')
    check('annotation role-specific tier precedes default tier',
          annotate_runs_scoring([dict(agent_id='a', role='review')], scoring_context={
              'agent_tiers': {('a', 'review'): 4, 'a': 1}})[0]['allocation_fit'] == 'optimal'
          and annotate_runs_scoring([dict(agent_id='a', role='review')], scoring_context={
              'agent_tiers': {'a': 1}})[0]['allocation_fit'] == 'underpowered')
    check('annotation canonicalizes aliases, ignores canonical min_tier override, and caps owns bump at L3',
          annotate_runs_scoring([dict(role='write', agent_tier=3, owns_count=4)], scoring_context={
              'roles': {'project-coding': dict(min_tier=3)}})[0]['complexity_tier'] == 'L3'
          and annotate_runs_scoring([dict(role='data-ops', agent_tier=4, owns_count=4)], scoring_context={
              'roles': {'data-ops': dict(min_tier=3)}})[0]['complexity_tier'] == 'L4'
          and annotate_runs_scoring([dict(role='scout', agent_tier=1)])[0]['allocation_fit'] == 'optimal')

    # v1 authoritative resolve_complexity contract.
    check('v1 scheme and canonical tables are fixed L1..L4',
          COMPLEXITY_SCHEME == 'v1' and COMPLEXITY_TIERS == ('L1', 'L2', 'L3', 'L4')
          and _ROLE_COMPLEXITY_DEFAULTS == {'scout': 'L1', 'fast-task': 'L1', 'project-coding': 'L2',
                                            'review': 'L3', 'advisor': 'L3'}
          and _ROLE_COMPLEXITY_FLOORS == _ROLE_COMPLEXITY_DEFAULTS
          and _TIER_RANK == {'L1': 1, 'L2': 2, 'L3': 3, 'L4': 4}
          and _RANK_TIER == {1: 'L1', 2: 'L2', 3: 'L3', 4: 'L4'})
    canonical_cfgs = {
        'scout': dict(min_tier=1, deadline_s=45, bad_outcome_usd=0.35),
        'fast-task': dict(min_tier=1, deadline_s=90, bad_outcome_usd=1.0),
        'project-coding': dict(min_tier=2, deadline_s=300, bad_outcome_usd=3.0),
        'review': dict(min_tier=3, deadline_s=240, bad_outcome_usd=2.5),
        'advisor': dict(min_tier=3, deadline_s=120, bad_outcome_usd=1.5),
    }
    parity_cases = [
        (role, specialty, owns)
        for role in list(CANONICAL_ROLES) + ['write', 'audit', 'brainstorm', 'research']
        for specialty in ('', 'reverify', 'audit-fix', 'test-suite', 'backend-systems')
        for owns in (None, 0, 3, 4, 12)
    ]
    def _canon_cfg_for(role_name):
        norm = normalize_role(role_name)[0]
        return canonical_cfgs.get(norm)
    check('canonical parity with vs without canonical role_cfg and specialty/owns variations',
          all(resolve_complexity(_canon_cfg_for(r), role=r, specialty=s, owns_count=o)['tier']
              == resolve_complexity(None, role=r, specialty=s, owns_count=o)['tier']
              == derive_complexity_tier(_canon_cfg_for(r), role=r, specialty=s, owns_count=o)
              == derive_complexity_tier(None, role=r, specialty=s, owns_count=o)
              for r, s, o in parity_cases))
    check('canonical defaults ignore extreme role_cfg min_tier and deadline_s',
          all(resolve_complexity(dict(min_tier=mt, deadline_s=dl), role=r)['tier']
              == _ROLE_COMPLEXITY_DEFAULTS[r]
              for r in CANONICAL_ROLES for mt in (1, 2, 3, 4, 99) for dl in (1, 45, 240, 3600)))
    check('canonical derived defaults and provenance',
          [(resolve_complexity(role=r)['tier'], resolve_complexity(role=r)['source']) for r in CANONICAL_ROLES]
          == [('L1', 'derived_role'), ('L1', 'derived_role'), ('L2', 'derived_role'),
              ('L3', 'derived_role'), ('L3', 'derived_role')])
    check('review and advisor floor protection against reverify/specialty/min_tier discounts',
          all(resolve_complexity(dict(min_tier=1, deadline_s=30), role=r, specialty=s)['tier'] == 'L3'
              and resolve_complexity(dict(min_tier=1, deadline_s=30), role=r, specialty=s)['floor'] == 'L3'
              for r in ('review', 'advisor') for s in ('reverify', 'audit-fix', 'test-suite')))
    check('owns_count >= 4 escalates project-coding L2->L3 capped at L3 and never auto-bumps others',
          resolve_complexity(role='project-coding', owns_count=3)['tier'] == 'L2'
          and resolve_complexity(role='project-coding', owns_count=4)['tier'] == 'L3'
          and resolve_complexity(role='project-coding', owns_count=4)['source'] == 'derived_owns'
          and resolve_complexity(role='project-coding', owns_count=100)['tier'] == 'L3'
          and resolve_complexity(role='project-coding', explicit='L4')['tier'] == 'L4'
          and all(resolve_complexity(role=r, owns_count=100)['tier'] == t
                  for r, t in (('scout', 'L1'), ('fast-task', 'L1'), ('review', 'L3'), ('advisor', 'L3'))))
    check('custom role owns_count escalation caps at L4 and respects min_tier floor',
          resolve_complexity(dict(min_tier=1), role='data-ops', owns_count=4)['tier'] == 'L2'
          and resolve_complexity(dict(min_tier=3), role='data-ops', owns_count=4)['tier'] == 'L4'
          and resolve_complexity(dict(min_tier=4), role='data-ops', owns_count=4)['tier'] == 'L4'
          and resolve_complexity(None, role='data-ops', owns_count=4)['tier'] == 'L3'
          and resolve_complexity(None, role='data-ops', owns_count=4)['source'] == 'derived_owns'
          and resolve_complexity(dict(min_tier=3), role='data-ops', explicit='L1')['tier'] == 'L1')
    check('custom role explicit below min_tier floor rejected only under strict_floor',
          _complexity_value_error(resolve_complexity, dict(min_tier=3), role='data-ops', explicit='L1', strict_floor=True)
          is not None
          and resolve_complexity(dict(min_tier=3), role='data-ops', explicit='L1', strict_floor=False)['tier'] == 'L1')
    check('owns_count accepts only non-bool int >= 0 (0 preserved, float/bool/str/negative -> None)',
          all(resolve_complexity(role='project-coding', owns_count=bad)['owns_count'] is None
              and resolve_complexity(role='project-coding', owns_count=bad)['tier'] == 'L2'
              for bad in (None, 4.0, True, False, '4', -1, [1, 2, 3, 4]))
          and resolve_complexity(role='project-coding', owns_count=0)['owns_count'] == 0
          and resolve_complexity(role='project-coding', owns_count=4)['owns_count'] == 4)
    check('custom min_tier accepts only non-bool int in 1..4',
          all(resolve_complexity(dict(min_tier=bad))['role'] == '' and
              resolve_complexity(dict(min_tier=bad))['floor'] == 'L1'
              and resolve_complexity(dict(min_tier=bad))['tier'] == 'L2'
              for bad in (True, False, 1.0, 2.5, '3', 0, 5, None)))
    check('custom fallback floor is L1 when min_tier invalid vs min_tier when valid',
          _complexity_value_error(resolve_complexity, dict(min_tier=2), explicit='L1', strict_floor=True) is not None
          and _complexity_value_error(resolve_complexity, dict(min_tier='2'), explicit='L1', strict_floor=True) is None
          and resolve_complexity(dict(min_tier='2'), explicit='L1', strict_floor=True)['tier'] == 'L1')
    for _r_fl, _bad_t in (('review', 'L1'), ('review', 'L2'), ('advisor', 'L1'), ('advisor', 'L2'),
                          ('project-coding', 'L1')):
        _msg = _complexity_value_error(resolve_complexity, role=_r_fl, explicit=_bad_t, strict_floor=True)
        check(f'strict_floor rejects {_r_fl}+{_bad_t} with exact error',
              _msg == f"complexity_tier '{_bad_t}' is below role '{_r_fl}' floor '{_ROLE_COMPLEXITY_FLOORS[_r_fl]}'")
        _relaxed = resolve_complexity(role=_r_fl, explicit=_bad_t, strict_floor=False)
        check(f'non-strict explicit {_r_fl}+{_bad_t} returns explicit tier and provenance',
              _relaxed['tier'] == _bad_t and _relaxed['source'] == 'explicit'
              and _relaxed['scheme'] == 'v1' and _relaxed['floor'] == _ROLE_COMPLEXITY_FLOORS[_r_fl])
    check('strict_floor permits at-or-above floor explicit tiers',
          resolve_complexity(role='review', explicit='L3', strict_floor=True)['tier'] == 'L3'
          and resolve_complexity(role='review', explicit='L4', strict_floor=True)['tier'] == 'L4'
          and resolve_complexity(role='advisor', explicit='L3', strict_floor=True)['tier'] == 'L3'
          and resolve_complexity(role='scout', explicit='L1', strict_floor=True)['tier'] == 'L1')
    check('additive L0 constants and allocation band extend v1 without mutating L1-L4 tables',
          LOOKUP_TIER == 'L0' and ALL_COMPLEXITY_TIERS == ('L0', 'L1', 'L2', 'L3', 'L4')
          and COMPLEXITY_TIERS == ('L1', 'L2', 'L3', 'L4')
          and _ALLOCATION_BANDS['L0'] == (1, 1))
    check('explicit L0 works for scout (and min_tier=1 custom roles) with L0 floor provenance',
          resolve_complexity(role='scout', explicit='L0', strict_floor=True) == {
              'tier': 'L0', 'source': 'explicit', 'scheme': 'v1', 'role': 'scout',
              'floor': 'L0', 'owns_count': None}
          and resolve_complexity(role='scout', explicit='L0', strict_floor=False)['floor'] == 'L0'
          and resolve_complexity(dict(min_tier=1), role='data-ops', explicit='L0', strict_floor=True)['floor'] == 'L0')
    check('L0 allocation fit flags Tier-1 optimal and Tier-2 overkill/burn_exempt via annotate_runs_scoring',
          classify_allocation_fit({}, complexity_tier='L0', agent_tier=1) == 'optimal'
          and classify_allocation_fit({}, complexity_tier='L0', agent_tier=2) == 'overkill'
          and classify_allocation_fit({}, complexity_tier='L0', agent_tier=2, is_burn=True) == 'burn_exempt'
          and annotate_runs_scoring([
              dict(role='scout', complexity_tier='L0', agent_tier=1, exit_class='ok'),
              dict(role='scout', complexity_tier='L0', agent_tier=2, exit_class='ok'),
          ]) == [
              dict(role='scout', complexity_tier='L0', agent_tier=1, exit_class='ok', allocation_fit='optimal', exec_score=90),
              dict(role='scout', complexity_tier='L0', agent_tier=2, exit_class='ok', allocation_fit='overkill', exec_score=90),
          ])
    for _r_l0, _fl_l0 in (('fast-task', 'L1'), ('project-coding', 'L2'), ('review', 'L3'), ('advisor', 'L3')):
        check(f'strict_floor rejects L0 on {_r_l0} with exact floor error and permits when relaxed',
              _complexity_value_error(resolve_complexity, role=_r_l0, explicit='L0', strict_floor=True)
              == f"complexity_tier 'L0' is below role '{_r_l0}' floor '{_fl_l0}'"
              and resolve_complexity(role=_r_l0, explicit='L0', strict_floor=False)['tier'] == 'L0')
    for _bad_exp in ('L5', 'l1', 'bogus', 1, True, []):
        check(f'invalid explicit complexity {_bad_exp!r} rejected regardless of strict_floor',
              _complexity_value_error(resolve_complexity, role='review', explicit=_bad_exp, strict_floor=False)
              == 'complexity_tier must be one of L1, L2, L3, L4'
              and _complexity_value_error(resolve_complexity, role='scout', explicit=_bad_exp, strict_floor=True)
              == 'complexity_tier must be one of L1, L2, L3, L4')
    check('explicit None/empty/whitespace uses derived path',
          all(resolve_complexity(role='review', explicit=e)['source'] == 'derived_role'
              for e in (None, '', '   ')))
    import io as _io
    from contextlib import redirect_stdout as _redirect_stdout, redirect_stderr as _redirect_stderr
    def _run_cli(argv):
        out, err = _io.StringIO(), _io.StringIO()
        with _redirect_stdout(out), _redirect_stderr(err):
            try:
                rc = main(argv)
            except SystemExit as exc:
                rc = exc.code if isinstance(exc.code, int) else 2
        return rc, out.getvalue(), err.getvalue()
    _rc, _out, _err = _run_cli(['resolve-complexity', '--role', 'project-coding', '--owns-count', '4'])
    _js = json.loads(_out) if _rc == 0 else {}
    check('CLI resolve-complexity json output',
          _rc == 0 and _err == '' and _js['tier'] == 'L3' and _js['source'] == 'derived_owns'
          and _js['scheme'] == 'v1' and _js['floor'] == 'L2' and _js['owns_count'] == 4)
    _rc, _out, _err = _run_cli(['resolve-complexity', '--role', 'review', '--format', 'tsv'])
    check('CLI resolve-complexity tsv output is tier\\tsource\\tscheme\\tfloor',
          _rc == 0 and _out == 'L3\tderived_role\tv1\tL3\n' and _err == '')
    _rc, _out, _err = _run_cli(['resolve-complexity', '--role', 'review', '--explicit', 'L4', '--format', 'shell'])
    check('CLI resolve-complexity shell exports',
          _rc == 0 and 'export TIER=L4' in _out and 'export SOURCE=explicit' in _out
          and 'export SCHEME=v1' in _out)
    _rc, _out, _err = _run_cli(['resolve-complexity', '--role', 'review', '--explicit', 'L2', '--strict-floor'])
    check('CLI resolve-complexity strict-floor violation exits 2 with stderr',
          _rc == 2 and _out == '' and "floor 'L3'" in _err)
    _rc, _out, _err = _run_cli(['resolve-complexity', '--role', 'advisor', '--explicit', 'L1', '--strict-floor'])
    check('CLI resolve-complexity advisor+L1 strict-floor violation exits 2',
          _rc == 2 and 'below role' in _err)
    _rc, _out, _err = _run_cli(['resolve-complexity', '--explicit', 'L5'])
    check('CLI resolve-complexity invalid tier exits 2 without strict-floor',
          _rc == 2 and _out == '' and 'complexity_tier must be one of L1, L2, L3, L4' in _err)
    import os as _os
    import subprocess as _subprocess
    _rc, _out, _err = _run_cli(['resolve-complexity', '--role', 'data-ops',
                                '--role-min-tier', '3', '--owns-count', '4', '--format', 'tsv'])
    check('CLI resolve-complexity custom role cfg flags resolve min_tier and owns_count',
          _rc == 0 and _out == 'L4\tderived_owns\tv1\tL3\n' and _err == '')
    _sp = _subprocess.run([sys.executable, _os.path.abspath(__file__), 'resolve-complexity',
                           '--role', 'advisor', '--explicit', 'L2', '--strict-floor', '--format', 'tsv'],
                          capture_output=True, text=True)
    check('resolve-complexity subprocess CLI exits 2 on strict-floor violation',
          _sp.returncode == 2 and _sp.stdout == '' and 'below role' in _sp.stderr)
    check('annotation empty input and outcome independence',
          annotate_runs_scoring([]) == []
          and annotate_runs_scoring([custom_run], outcomes={'x': dict(label='fail', source='user')},
                                    scoring_context=custom_context) == [custom_annotated])
    for complexity, low, high in (('L1', 1, 2), ('L2', 2, 3), ('L3', 3, 4), ('L4', 4, 4)):
        check(f'allocation optimal band {complexity}',
              all(classify_allocation_fit({}, complexity_tier=complexity, agent_tier=tier) == 'optimal'
                  for tier in range(low, high + 1)))
        if low > 1:
            check(f'allocation underpowered {complexity}',
                  classify_allocation_fit({}, complexity_tier=complexity, agent_tier=low - 1, is_burn=True) == 'underpowered')
        check(f'allocation overkill and burn exemption {complexity}',
              classify_allocation_fit({}, complexity_tier=complexity, agent_tier=high + 1) == 'overkill'
              and classify_allocation_fit({}, complexity_tier=complexity, agent_tier=high + 1, is_burn=True) == 'burn_exempt')
    check('allocation invalid tiers are unknown',
          all(classify_allocation_fit({}, complexity_tier='L1', agent_tier=tier) == 'unknown'
              for tier in (None, 0, -1, True, False, 2.0, '2')))
    check('timeout allocation precedes missing tier and burn exemption',
          all(classify_allocation_fit(dict(exit_class=exit_class, is_burn=True),
                                      complexity_tier='L1') == 'timeout_clipped'
              for exit_class in ('timeout_working', 'timeout_stalled', 'timeout_other')))
    check('L1 overthinking and explicit ledger burn flag',
          all(classify_allocation_fit(dict(thinking=thinking), complexity_tier='L1', agent_tier=3) == 'overkill'
              for thinking in ('xhigh', 'max'))
          and classify_allocation_fit(dict(is_burn=True), complexity_tier='L1', agent_tier=3) == 'burn_exempt'
          and classify_allocation_fit(dict(is_burn=1), complexity_tier='L1', agent_tier=3) == 'overkill')
    check('annotation context burn pool exemption',
          annotate_runs_scoring([dict(role='scout', agent_id='a', pool='burn')],
                                scoring_context=custom_context)[0]['allocation_fit'] == 'optimal'
          and annotate_runs_scoring([dict(role='scout', agent_id='a', pool='burn')], scoring_context={
              'agent_tiers': {'a': 4}, 'burn_pools': {'burn'}})[0]['allocation_fit'] == 'burn_exempt')
    burn_runs = [
        dict(role='scout', agent_tier=4, pool='burn', is_burn=False),
        dict(role='scout', agent_tier=4, pool='normal', is_burn=True),
        dict(role='scout', agent_tier=4, pool='burn'),
        dict(role='scout', agent_tier=4, pool='normal'),
    ]
    check('recorded burn flags override pool context in both directions',
          [r['allocation_fit'] for r in annotate_runs_scoring(
              burn_runs, scoring_context={'burn_pools': {'burn'}})]
          == ['overkill', 'burn_exempt', 'burn_exempt', 'overkill']
          and annotate_runs_scoring([burn_runs[2]])[0]['allocation_fit'] == 'overkill')
    for extensions, expected in ((0, 100), (1, 75), (2.5, 75), (None, 90), (-1, 90),
                                 (True, 90), ('0', 90), (float('nan'), 90)):
        check(f'execution extension score {extensions!r}',
              compute_run_exec_score(dict(exit_class='ok', timing=dict(timeout_extensions=extensions))) == expected)
    check('execution all exit classes and exit-code fallback',
          [compute_run_exec_score(dict(exit_class=kind)) for kind in
           ('running', 'killed', 'quota', 'ok', 'timeout_working', 'lost', 'timeout_stalled', 'error')]
          == [None, None, None, 90, 25, 20, 0, 0]
          and compute_run_exec_score(dict(ev='start')) is None
          and compute_run_exec_score(dict(exit_code=0, timing=dict(timeout_extensions=0))) == 100
          and compute_run_exec_score(dict(exit_code=1)) == 0)
    scoring_runs = [
        dict(agent_id='a', role='scout', exit_class='ok', timing=dict(timeout_extensions=0),
             outcome='clean', outcome_source='user', cost_api_eq=1),
        dict(agent_id='a', role='scout', exit_class='ok', timing=dict(timeout_extensions=1),
             outcome='rework', outcome_source='inspector', cost_api_eq=3),
        dict(agent_id='a', role='scout', exit_class='error', outcome='takeover', outcome_source='user'),
        dict(agent_id='a', role='scout', exit_class='lost', outcome='fail', outcome_source='inspector'),
        dict(agent_id='a', role='scout', exit_class='timeout_working', outcome='fail', outcome_source='auto-exit'),
        dict(agent_id='a', role='scout', exit_class='killed', outcome='unrated', outcome_source='user'),
        dict(agent_id='a', role='scout', exit_class='ok', outcome='clean', outcome_source='auto-exit'),
        dict(agent_id='a', role='review', exit_class='running', owns_count=4,
             outcome='clean', outcome_source='user', cost_api_eq=100),
    ]
    scoring_before = json.dumps(scoring_runs, sort_keys=True)
    scored = aggregate_efficiency(scoring_runs, ('agent_id',), scoring_context={'agent_tiers': {'a': 1}})[0]['scoring']
    check('terminal complexity and allocation exclude live attempts',
          scored['complexity_counts'] == {'L0': 0, 'L1': 7, 'L2': 0, 'L3': 0, 'L4': 0}
          and scored['complexity_mode'] == 'L1'
          and scored['allocation_counts'] == dict(optimal=6, burn_exempt=0, overkill=0,
                                                 underpowered=0, timeout_clipped=1, unknown=0)
          and scored['allocation_fit'] == 'optimal' and scored['efficiency_index'] is None)
    check('execution mean excludes neutrals and reliability shrinks toward sixty',
          scored['exec_n'] == 6 and scored['exec_score'] == 51.7 and scored['reliability_score'] == 55.5)
    check('quality score uses only trusted assessments on OK artifacts, never execution failures',
          scored['quality_n'] == 2 and scored['quality_score'] == 75
          and QUALITY_LABEL_SCORES == dict(clean=100, rework=50, takeover=15, fail=0))
    override_score = aggregate_efficiency([
        dict(run_id='live', exit_class='running'), dict(run_id='done', exit_class='ok'),
        dict(run_id='legacy', exit_class='ok', outcome_source='user')], (), outcomes={
            'live': dict(label='clean', source='user'), 'done': dict(label='takeover', source='inspector'),
            'legacy': 'clean'})[0]['scoring']
    check('scoring quality respects override provenance and terminal-only trust',
          override_score['quality_n'] == 1 and override_score['quality_score'] == 15)
    live_score = aggregate_efficiency([dict(exit_class='running', outcome='clean', outcome_source='user')], ())[0]['scoring']
    check('running-only scores are unknown with zero terminal samples',
          live_score['complexity_counts'] == dict.fromkeys(ALL_COMPLEXITY_TIERS, 0)
          and live_score['complexity_mode'] is None and live_score['exec_n'] == live_score['quality_n'] == 0
          and live_score['exec_score'] is live_score['quality_score'] is live_score['reliability_score'] is None
          and live_score['allocation_counts'] == dict.fromkeys(ALLOCATION_LABELS, 0)
          and live_score['allocation_fit'] == 'unknown' and live_score['efficiency_index'] is None)
    neutral_score = aggregate_efficiency([dict(exit_class='killed', outcome='clean', outcome_source='user')], ())[0]['scoring']
    check('neutral runs count complexity but neither quality nor execution',
          sum(neutral_score['complexity_counts'].values()) == 1
          and neutral_score['quality_score'] is None and neutral_score['quality_n'] == neutral_score['exec_n'] == 0
          and neutral_score['reliability_score'] is None)
    ties = [dict(role='review', agent_tier=2, exit_class='ok'),
            dict(role='scout', agent_tier=3, exit_class='ok'),
            dict(role='scout', exit_class='ok')]
    tie_a = aggregate_efficiency(ties, ())[0]['scoring']
    tie_b = aggregate_efficiency(reversed(ties), ())[0]['scoring']
    check('dominant complexity and nonunknown allocation ties are deterministic',
          tie_a == tie_b and tie_a['complexity_mode'] == 'L1' and tie_a['allocation_fit'] == 'overkill')
    complexity_tie = aggregate_efficiency(ties[:2], ())[0]['scoring']
    check('complexity ties prefer lower band', complexity_tie['complexity_mode'] == 'L1')
    def indexed(rows, **kwargs):
        return {row['agent_id']: row['scoring']['efficiency_index']
                for row in aggregate_efficiency(rows, ('agent_id',), **kwargs)}
    comparable = [
        dict(agent_id='a', role='scout', exit_class='ok', cost_api_eq=1),
        dict(agent_id='b', role='scout', exit_class='ok', cost_api_eq=3),
        dict(agent_id='c', role='review', exit_class='ok', cost_api_eq=100),
    ]
    check('efficiency median matches role and complexity instead of pooling roles',
          indexed(comparable) == {'a': 2.0, 'b': 0.67, 'c': None})
    complex_costs = [
        dict(agent_id='a', role='project-coding', exit_class='ok', cost_api_eq=1),
        dict(agent_id='b', role='project-coding', exit_class='ok', cost_api_eq=3),
        dict(agent_id='d', role='project-coding', owns_count=4, exit_class='ok', cost_api_eq=100)]
    check('efficiency isolates complexity strata within the same role',
          indexed(complex_costs)
          == {'a': 2.0, 'b': 0.67, 'd': None})
    # An isolated higher band (project-coding L3 from owns breadth) has no peer in its exact stratum.
    check('efficiency insufficient complexity sample stays unknown',
          indexed([dict(agent_id='a', role='project-coding', exit_class='ok', cost_api_eq=1),
                   dict(agent_id='b', role='project-coding', owns_count=4, exit_class='ok', cost_api_eq=3)])
          == {'a': None, 'b': None})
    repeated = [dict(agent_id='a', role='scout', exit_class='ok', cost_api_eq=cost) for cost in (1, 3)]
    check('single group is insufficient even with multiple matched priced OK runs',
          indexed(repeated) == {'a': None}
          and indexed(repeated[:1]) == {'a': None})
    check('group baselines use per-OK cohort spend including failures',
          indexed(comparable[:2] + [dict(agent_id='a', role='scout', exit_class='error', cost_api_eq=4)])
          == {'a': 0.8, 'b': 1.33})
    check('mixed-role groups combine only their exact role baselines',
          indexed(comparable + [dict(agent_id='a', role='review', exit_class='ok', cost_api_eq=2)])
          == {'a': 3.0, 'b': 0.67, 'c': 0.51})
    mixed_complexity = [
        dict(agent_id='a', role='project-coding', exit_class='ok', cost_api_eq=1),
        dict(agent_id='a', role='write', exit_class='ok', cost_api_eq=1),
        dict(agent_id='a', role='project-coding', owns_count=4, exit_class='ok', cost_api_eq=100),
        dict(agent_id='b', role='project-coding', exit_class='ok', cost_api_eq=1),
    ]
    check('unmatched L3 spend cannot contaminate matched normalized-role L2 costs',
          indexed(mixed_complexity) == {'a': 1.0, 'b': 1.0})
    local_failures = [
        dict(agent_id='a', role='project-coding', exit_class='ok', cost_api_eq=1),
        dict(agent_id='a', role='project-coding', exit_class='error', cost_api_eq=3),
        dict(agent_id='a', role='project-coding', owns_count=4, exit_class='ok', cost_api_eq=4),
        dict(agent_id='b', role='project-coding', exit_class='ok', cost_api_eq=2),
        dict(agent_id='c', role='project-coding', owns_count=4, exit_class='ok', cost_api_eq=4),
    ]
    check('priced L2 failures affect only the L2 stratum spend',
          indexed(local_failures) == {'a': 0.88, 'b': 1.5, 'c': 1.0})
    weighted_strata = [
        dict(agent_id='a', role='project-coding', exit_class='ok', cost_api_eq=1),
        dict(agent_id='a', role='project-coding', exit_class='ok', cost_api_eq=1),
        dict(agent_id='a', role='project-coding', owns_count=4, exit_class='ok', cost_api_eq=8),
        dict(agent_id='b', role='project-coding', exit_class='ok', cost_api_eq=3),
        dict(agent_id='b', role='project-coding', owns_count=4, exit_class='ok', cost_api_eq=4),
    ]
    check('multiple matched strata weight baseline and raw cost by priced OK count',
          indexed(weighted_strata) == {'a': 1.0, 'b': 1.14})
    check('unpriced and running attempts cannot alter matched costs or create peers',
          indexed(mixed_complexity + [
              dict(agent_id='a', role='project-coding', exit_class='ok'),
              dict(agent_id='a', role='project-coding', exit_class='error'),
              dict(agent_id='a', role='project-coding', exit_class='running', cost_api_eq=1000),
              dict(agent_id='b', role='project-coding', owns_count=4, exit_class='ok'),
              dict(agent_id='b', role='project-coding', owns_count=4, exit_class='running', cost_api_eq=1),
          ]) == {'a': 1.0, 'b': 1.0})
    cheap_runs = [dict(agent_id=agent, role='scout', exit_class='ok', cost_api_eq=0.000014)
                  for agent in ('a', 'b')]
    cheap_groups = aggregate_efficiency(cheap_runs, ('agent_id',))
    check('ultra-cheap raw costs score normally while serialized per-OK costs round to zero',
          all(row['api_eq_per_ok_usd'] == 0 and row['scoring']['efficiency_index'] == 1.0
              for row in cheap_groups))
    check('nonidentical ultra-cheap costs retain raw precision in peer ratios',
          indexed(cheap_runs[:1] + [
              dict(agent_id='b', role='scout', exit_class='ok', cost_api_eq=0.000028)])
          == {'a': 1.5, 'b': 0.75})
    check('efficiency requires priced OK samples rather than priced failures',
          indexed([dict(agent_id='a', role='scout', exit_class='ok', cost_api_eq=1),
                   dict(agent_id='b', role='scout', exit_class='error', cost_api_eq=2),
                   dict(agent_id='c', role='scout', exit_class='ok')])
          == {'a': None, 'b': None, 'c': None})
    check('zero and missing costs avoid division and fabricated scores',
          indexed([dict(agent_id='a', role='scout', exit_class='ok', cost_api_eq=0),
                   dict(agent_id='b', role='scout', exit_class='ok', cost_api_eq=0),
                   dict(agent_id='c', role='scout', exit_class='ok')])
          == {'a': None, 'b': None, 'c': None})
    check('zero-cost peers contribute a baseline but zero group spend remains unknown',
          indexed([dict(agent_id='a', role='scout', exit_class='ok', cost_api_eq=0),
                   dict(agent_id='b', role='scout', exit_class='ok', cost_api_eq=2)])
          == {'a': None, 'b': 0.5})
    check('zero-cost matched strata can combine with positive matched spend',
          indexed([dict(agent_id=agent, role=role, exit_class='ok', cost_api_eq=cost)
                   for agent in ('a', 'b') for role, cost in (('scout', 0), ('review', 2))])
          == {'a': 1.0, 'b': 1.0})
    check('efficiency clamps both ends',
          indexed([dict(agent_id='a', role='scout', exit_class='ok', cost_api_eq=cost) for cost in (1,)]
                  + [dict(agent_id=aid, role='scout', exit_class='ok', cost_api_eq=100)
                     for aid in ('b', 'c')]) == {'a': 3.0, 'b': 1.0, 'c': 1.0}
          and indexed([dict(agent_id='a', role='scout', exit_class='ok', cost_api_eq=100)]
                      + [dict(agent_id=aid, role='scout', exit_class='ok', cost_api_eq=1)
                         for aid in ('b', 'c')]) == {'a': 0.2, 'b': 1.0, 'c': 1.0})
    aggregate_efficiency(scoring_runs, ('role', 'agent_id'), scoring_context=custom_context)
    check('aggregate scoring does not mutate ledger rows',
          json.dumps(scoring_runs, sort_keys=True) == scoring_before)
    check('reliability prior fades with repeated scored executions',
          aggregate_efficiency([dict(exit_class='ok', timing=dict(timeout_extensions=0))] * 5, ())[0]['scoring']['reliability_score'] == 80
          and aggregate_efficiency([dict(exit_class='error')], ())[0]['scoring']['reliability_score'] == 50)
    check('is_observation_only detects agy-native and telemetry_only only',
          is_observation_only({'adapter': 'agy-native'}) is True
          and is_observation_only({'telemetry_only': True}) is True
          and is_observation_only({'adapter': 'agy-native', 'telemetry_only': False}) is True
          and is_observation_only({'adapter': 'pi'}) is False
          and is_observation_only({'telemetry_only': False}) is False
          and is_observation_only({'telemetry_only': 1}) is False
          and is_observation_only(None) is False
          and is_observation_only('agy-native') is False
          and is_observation_only({}) is False)
    for _ec in ('cancelled', 'canceled', 'killed'):
        _native_cancel = aggregate_efficiency(
            [dict(adapter='agy-native', exit_class=_ec, outcome='fail', outcome_source='auto-exit')], ())[0]
        check(f'native {_ec} remains neutral and is not a failure',
              _native_cancel['fail_count'] == 0 and _native_cancel['neutral_count'] == 1
              and _native_cancel['auto_failure_count'] == 0 and _native_cancel['ok_count'] == 0
              and classify_exit_kind(dict(exit_class=_ec)) == 'neutral')
    check('telemetry_only killed remains neutral and is not a failure',
          aggregate_efficiency([dict(telemetry_only=True, exit_class='killed')], ())[0]['fail_count'] == 0)
    check('external killed still counts in legacy fail_count',
          aggregate_efficiency([dict(adapter='pi', exit_class='killed')], ())[0]['fail_count'] == 1)
    l0_policy = resolve_timeout_policy(preset='quick', complexity_tier='L0')
    check('L0 timeout policy preserves the ordinary lightweight timeout',
          l0_policy['complexity_tier'] == 'L0' and l0_policy['base_timeout_s'] == 90
          and l0_policy['max_timeout_s'] == 180)
    lrc_runs = [
        {'run_id': 'r1', 'agent_id': 'agent-a', 'exit_class': 'ok', 'outcome': 'clean', 'outcome_source': 'user',
         'outcome_evidence_kind': 'artifact_assessment'},
        {'run_id': 'r1', 'agent_id': 'agent-a', 'exit_class': 'ok', 'outcome': 'clean', 'outcome_source': 'user'},  # duplicate
        {'run_id': 'r2', 'agent_id': 'agent-a', 'exit_class': 'ok', 'outcome': 'unrated'},  # rated via outcomes override
        {'run_id': 'r3', 'agent_id': 'agent-b', 'exit_class': 'ok', 'outcome': 'clean', 'outcome_source': 'inspector'},  # legacy no evidence_kind
        {'run_id': 'r4', 'agent_id': 'agent-b', 'exit_class': 'ok', 'run_kind': 'micro_bench', 'outcome': 'clean', 'outcome_source': 'user'},
        {'run_id': 'r5', 'agent_id': 'agent-b', 'exit_class': 'ok', 'synthetic': True, 'outcome': 'clean', 'outcome_source': 'user'},
        {'run_id': 'r6', 'agent_id': 'agent-b', 'exit_class': 'ok', 'adapter': 'agy-native', 'outcome': 'clean', 'outcome_source': 'user'},
        {'run_id': 'r7', 'agent_id': 'agent-b', 'exit_class': 'ok', 'telemetry_only': True, 'outcome': 'clean', 'outcome_source': 'user'},
        {'run_id': 'r8', 'agent_id': 'agent-b', 'exit_class': 'ok', 'outcome': 'unrated', 'outcome_source': 'user'},
        {'run_id': 'r9', 'agent_id': 'agent-b', 'exit_class': 'ok', 'outcome': 'clean', 'outcome_source': 'auto-exit'},
        {'run_id': 'r10', 'agent_id': '', 'exit_class': 'ok', 'outcome': 'clean', 'outcome_source': 'user'},
        {'run_id': 'r11', 'agent_id': 'agent-b', 'exit_class': 'ok', 'outcome': 'rework', 'outcome_source': 'orchestrator',
         'outcome_evidence_kind': 'auto_rework'},
        {'run_id': 'r12', 'agent_id': 'agent-b', 'exit_class': 'ok', 'outcome': 'takeover', 'outcome_source': 'orchestrator',
         'outcome_evidence_kind': 'operational_takeover'},
        {'run_id': 'r13', 'agent_id': 'agent-b', 'exit_class': 'error', 'outcome': 'fail', 'outcome_source': 'user',
         'outcome_evidence_kind': 'artifact_assessment'},
        {'run_id': 'r14', 'agent_id': 'agent-b', 'exit_class': 'ok', 'outcome': 'unrated'},  # auto_rework via outcomes override
        None, 'not-a-dict', 42,
    ]
    lrc_outcomes = {
        'r2': {'label': 'rework', 'source': 'orchestrator', 'ts': 1.0, 'evidence_kind': 'artifact_assessment'},
        'r14': {'label': 'rework', 'source': 'orchestrator', 'ts': 2.0, 'evidence_kind': 'auto_rework'},
    }
    lrc = local_rated_counts(lrc_runs, lrc_outcomes)
    check('local_rated_counts skips non-production/unrated/auto_rework/non-OK rows and deduplicates run_id',
          lrc == {'agent-a': 2, 'agent-b': 1} and local_rated_counts(None) == {})
    from contextlib import redirect_stdout
    import io
    l0_output = io.StringIO()
    with redirect_stdout(l0_output):
        l0_rc = main(['timeout-policy', '--preset', 'quick', '--complexity-tier', 'L0'])
    check('timeout-policy CLI accepts L0',
          l0_rc == 0 and json.loads(l0_output.getvalue()) == l0_policy)
    l0_counts = aggregate_efficiency([
        dict(agent_id='lookup', role='scout', complexity_tier='L0', exit_class='ok')], ())[0]['scoring']
    check('L0-only observed complexity has a nonzero count and L0 mode',
          l0_counts['complexity_counts'] == {'L0': 1, 'L1': 0, 'L2': 0, 'L3': 0, 'L4': 0}
          and l0_counts['complexity_mode'] == 'L0')
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    passed = sum(ok for _, ok in tests)
    print(f'Summary: {passed}/{len(tests)} passed')
    return int(passed != len(tests))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--self-test', action='store_true')
    sub = parser.add_subparsers(dest='cmd')
    policy = sub.add_parser('timeout-policy', help='Resolve V1 policy; JSON or uppercase shell exports')
    policy.add_argument('--preset', default='')
    policy.add_argument('--explicit-timeout', '--timeout', type=int, default=None)
    policy.add_argument('--planner-budget', type=int, default=None)
    policy.add_argument('--complexity-tier', choices=ALL_COMPLEXITY_TIERS, default=None)
    policy.add_argument('--max-timeout', type=int, default=None)
    policy.add_argument('--extend-step', type=int, default=None)
    policy.add_argument('--active-window', type=float, default=None)
    policy.add_argument('--dynamic-timeout', action='store_true', default=None)
    policy.add_argument('--hard-timeout', action='store_true')
    policy.add_argument('--env-dynamic', type=lambda v: v.lower() not in ('0', 'false', 'no', 'off'), default=True)
    policy.add_argument('--no-env-dynamic', dest='env_dynamic', action='store_false')
    policy.add_argument('--adapter', default='')
    policy.add_argument('--recommended-timeout-s', type=float, default=None)
    policy.add_argument('--format', choices=('json', 'shell'), default='json')
    policy.add_argument('--shell', action='store_true')
    policy.add_argument('--json', action='store_true', help='JSON is the default output')
    cx = sub.add_parser('resolve-complexity', help='Resolve v1 complexity tier, source, scheme and floor')
    cx.add_argument('--role', default='')
    cx.add_argument('--specialty', default='')
    cx.add_argument('--owns-count', type=int, default=None)
    cx.add_argument('--explicit', default='')
    cx.add_argument('--role-min-tier', type=int, default=None)
    cx.add_argument('--role-bad-outcome-usd', type=float, default=None)
    cx.add_argument('--strict-floor', action='store_true')
    cx.add_argument('--format', choices=('json', 'shell', 'tsv'), default='json')
    args = parser.parse_args(argv)
    if args.self_test:
        return run_self_tests()
    if args.cmd == 'resolve-complexity':
        try:
            role_cfg = {}
            if args.role_min_tier is not None:
                role_cfg['min_tier'] = args.role_min_tier
            if args.role_bad_outcome_usd is not None:
                role_cfg['bad_outcome_usd'] = args.role_bad_outcome_usd
            result = resolve_complexity(
                role_cfg, role=args.role, specialty=args.specialty, owns_count=args.owns_count,
                explicit=args.explicit, strict_floor=args.strict_floor)
        except ValueError as exc:
            print(f'fleet_metrics: {exc}', file=sys.stderr)
            return 2
        if args.format == 'tsv':
            print(f"{result['tier']}\t{result['source']}\t{result['scheme']}\t{result['floor']}")
        elif args.format == 'shell':
            for key, value in result.items():
                print(f'export {key.upper()}={shlex.quote("" if value is None else str(value))}')
        else:
            print(json.dumps(result, allow_nan=False))
        return 0
    if args.cmd == 'timeout-policy':
        kwargs = {k: v for k, v in vars(args).items() if k not in ('self_test', 'cmd', 'format', 'shell', 'json')}
        try:
            result = resolve_timeout_policy(**kwargs)
            if args.shell or args.format == 'shell':
                for key, value in result.items():
                    print(f'export {key.upper()}={shlex.quote("" if value is None else str(value))}')
            else:
                print(json.dumps(result, allow_nan=False))
        except (ValueError, TypeError) as exc:
            parser.error(str(exc))
        return 0
    parser.print_help()
    return 2


if __name__ == '__main__':
    raise SystemExit(main())
