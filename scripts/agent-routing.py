#!/usr/bin/env python3
"""Phase 2 cache-only routing. No dispatch, collectors, or roster writes.

Pair IDs are '<registered agent_id>:<thinking>' (e.g. 'k3:xhigh', 'codex:').
Policy patches contain only user policy, never agent profiles or adapter facts.
Durations, quality and API-equivalent costs are estimates with explicit priors;
missing observed telemetry stays null. Both scorers always run, independently
of live_engine. Mode is advisory policy, not permission to launch a worker.
"""

import argparse
import copy
import hashlib
import importlib.util
import json
import math
import os
import re
import shlex
import statistics
import sys
import tempfile
import time
import zoneinfo
from datetime import datetime, timezone
from typing import Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)
import fleet_compat

fcntl = fleet_compat.fcntl
IS_WINDOWS = fleet_compat.IS_WINDOWS

DEFAULTS_PATH = os.path.join(SCRIPT_DIR, '..', 'defaults', 'routing.json')
PRIOR_WEIGHT = 8.0
# Mirrors the micro_bench writer schema in agent-benchmark.py (validate_micro_record).
MICRO_BENCH_PRIOR_WEIGHT = 2.0
MICRO_BENCH_STATUS = 'calibrated_hint'
MICRO_REQUIRED_KEYS = frozenset({
    'ev', 'agent_id', 'model', 'thinking', 'pack_version', 'ts', 'max_tier',
    'recommended_role_tiers', 'scores_by_tier', 'latency_s', 'passed', 'total',
    'prior_weight', 'status'})
MICRO_OPTIONAL_KEYS = frozenset({
    'model_resolved', 'adapter', 'timeout_s', 'timed_out_tiers', 'run_ids', 'cost_api_eq'})
ACTIVE_CLIPS = {'timeout_working', 'timeout_generating', 'timeout_in_tool'}
TIER_PRIORS = {1: 0.68, 2: 0.76, 3: 0.83, 4: 0.88}
ROLE_DURATION_PRIORS = {'scout': 35.0, 'fast-task': 75.0, 'project-coding': 260.0,
                        'review': 180.0, 'advisor': 110.0}
EFFORT_DURATION = {'low': 0.85, 'med': 1.00, 'medium': 1.00, 'high': 1.15,
                   'xhigh': 1.30, 'max': 1.45}
THINK_RANK = {'none': 0, 'off': 0, 'minimal': 1, 'low': 2, 'medium': 3, 'high': 4, 'xhigh': 5, 'max': 6}
# bad_outcome_usd prices the user-visible damage of a failed/reworked result on
# top of the rescue worker's own cost (escalation base cost).
ROLES = {
    'scout': dict(label='Scout / Fast-Check', description='Read-only file search, code lookup, web check',
                  min_tier=1, requires=['readonly_verified'], deadline_s=45, wait_usd_per_min=0.18,
                  mode='read-only', bad_outcome_usd=0.35),
    'fast-task': dict(label='Fast Task', description='Unit tests, utility scripts, boilerplate, small edits',
                      min_tier=1, requires=['write'], deadline_s=90, wait_usd_per_min=0.10,
                      mode='write', bad_outcome_usd=1.0),
    'project-coding': dict(label='Project Coding', description='Multi-file features, state machines, UI, refactors',
                           min_tier=2, requires=['write'], deadline_s=540.0, wait_usd_per_min=0.06,
                           mode='write', bad_outcome_usd=3.0),
    'review': dict(label='Review / Audit', description='Read-only code review, architecture critique, root-cause debug',
                   min_tier=3, requires=['readonly_verified'], deadline_s=240, wait_usd_per_min=0.05,
                   mode='read-only', bad_outcome_usd=2.5),
    'advisor': dict(label='Advisor / Brainstorm', description='No-tools multi-perspective architecture debate and trade-offs',
                    min_tier=3, requires=['no_tools_ok'], deadline_s=120, wait_usd_per_min=0.08,
                    mode='no-tools', bad_outcome_usd=1.5),
}
POLICY_KEYS = {'version', 'mode', 'live_engine', 'blind_spot_review', 'deny_agents', 'auto_trial',
               'role_overrides', 'burn_guard', 'usd_cny_rate', 'fx_fee_pct', 'pool_economics',
               'prefer_agents', 'custom_roles', 'custom_specialties', 'time_windows', 'agent_profiles'}
AGENT_ID_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]{0,63}')
AGENT_PROFILE_FIELDS = {'baseline_mode', 'preset_tier', 'roles', 'specialty_authorities'}
BASELINE_MODES = ('auto', 'preset', 'custom')
AUTO_BASELINE_ROLES = {'scout': 2, 'fast-task': 2, 'project-coding': 2}
BASELINE_PRESETS = {
    'light': {'preset_tier': 1, 'roles': {'scout': 1, 'fast-task': 1}},
    'worker': {'preset_tier': 2, 'roles': {'scout': 2, 'fast-task': 2, 'project-coding': 2}},
    'senior': {'preset_tier': 3, 'roles': {'scout': 3, 'fast-task': 3, 'project-coding': 3, 'review': 3, 'advisor': 3}},
    'reviewer': {'preset_tier': 4, 'roles': {'review': 4, 'advisor': 4}},
}
EARNED_AUTHORITY_MIN_N, EARNED_AUTHORITY_MIN_RATED_N, EARNED_AUTHORITY_MIN_P_CLEAN = 10, 5, 0.88
DAY_NAMES = ('mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun')
TIME_WINDOW_FIELDS = {'id', 'target_type', 'target', 'mode', 'days', 'start', 'end', 'tz', 'enabled', 'note'}
SLUG_RE = re.compile(r'[a-z0-9][a-z0-9-]{1,31}')
ROLE_MODES = {'read-only': 'readonly_verified', 'write': 'write', 'no-tools': 'no_tools_ok'}
CAPABILITIES = ('write', 'readonly_verified', 'no_tools_ok', 'long_ctx_1m', 'web_search')
CUSTOM_ROLE_FIELDS = {'label', 'description', 'mode', 'min_tier', 'deadline_s', 'wait_usd_per_min',
                      'bad_outcome_usd', 'requires', 'inherit_from'}
CUSTOM_ROLE_REQUIRED = {'label', 'mode', 'min_tier', 'deadline_s', 'inherit_from'}
CUSTOM_ROLE_DEFAULTS = dict(wait_usd_per_min=0.25, bad_outcome_usd=2.0)
CUSTOM_SPECIALTY_FIELDS = {'label', 'requires', 'authority_agents'}
OVERRIDE_FIELDS = ('pin', 'pin_set_at', 'escalate_to', 'cooldown_fallback', 'specialty', 'deadline_s', 'timeout_s')
PREFER_BAND = 0.15
HARD_TIMEOUT_TAIL = 0.015
CHECKIN_BOUNDS = (30, 100)
BASE_RESETS_PER_MONTH = 4.33
DEFAULT_SUB_EFFICIENCY_X = 5.0
SHARED_BILLING_PARENT = {'agy-3p': 'agy'}
DEFAULT_USD_CNY_RATE = 6.72
DEFAULT_FX_FEE_PCT = 1.5
SUPPORTED_CURRENCIES = ('USD', 'CNY', 'HKD', 'EUR', 'GBP', 'JPY', 'SGD', 'TWD')
DEFAULT_FX_RATES = {
    'USD': 1.0, 'CNY': 6.72, 'HKD': 7.83, 'EUR': 0.925,
    'GBP': 0.773, 'JPY': 161.3, 'SGD': 1.296, 'TWD': 33.07,
}
POLICY_VERSION = '1.0.0'
QUALITY_DELTA = {'L0': None, 'L1': None, 'L2': 0.08, 'L3': 0.08, 'L4': 0.05}
BURN_MIN = {'L0': 0.50, 'L1': 0.58, 'L2': 0.68, 'L3': 0.75, 'L4': 0.80}
BAD_OUTCOME_MULTIPLIER = {'L0': 0.50, 'L1': 1.00, 'L2': 1.00, 'L3': 1.50, 'L4': 2.00}
EFFORT_ORDER = ('', 'none', 'off', 'minimal', 'low', 'med', 'medium', 'high', 'xhigh', 'max')


def _cli_name():
    name = os.environ.get('AGY_FLEET_CLI_NAME') or 'aw'
    return name if re.fullmatch(r'[A-Za-z0-9._-]+', name) else 'aw'


def _sibling(filename):
    spec = importlib.util.spec_from_file_location('routing_' + filename.replace('-', '_'),
                                                os.path.join(SCRIPT_DIR, filename))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


fleet_metrics = _sibling('fleet_metrics.py')
reg_mod = _sibling('agent-registry.py')
ROLE_ALIASES = fleet_metrics.ROLE_ALIASES
HARD_FAILURES = fleet_metrics.HARD_FAILURES
normalize_role = fleet_metrics.normalize_role
classify_exit_kind = fleet_metrics.classify_exit_kind


def _defaults():
    with open(DEFAULTS_PATH, encoding='utf-8') as stream:
        return json.load(stream)


def _default_policy(defaults=None):
    defaults = {'time_windows': [], **(_defaults() if defaults is None else defaults)}
    policy = {key: copy.deepcopy(defaults[key]) for key in POLICY_KEYS}
    # defaults['agent_profiles'] is the curated table, not a user override.
    policy['agent_profiles'] = {}
    return policy


def _normalize_time_window(rule):
    return dict(rule, days=[day for day in DAY_NAMES if day in (rule.get('days') or [])],
                tz=rule.get('tz', 'local'), enabled=rule.get('enabled', True),
                note=rule.get('note', '').strip())


def _validate_time_windows(rules, registry=None):
    if not isinstance(rules, list) or len(rules) > 64:
        raise ValueError('time_windows must be a list of at most 64 rules')
    seen = set()
    agents = registry.get('agents', {}) if registry is not None else None
    pools = {a.get('pool') for a in agents.values() if a.get('pool')} if agents is not None else None
    for rule in rules:
        if not isinstance(rule, dict) or set(rule) - TIME_WINDOW_FIELDS:
            raise ValueError('time_windows rules must be objects with only: ' + ', '.join(sorted(TIME_WINDOW_FIELDS)))
        rid = rule.get('id')
        if not isinstance(rid, str) or not re.fullmatch(r'[a-z0-9][a-z0-9_-]{0,47}', rid) or rid in seen:
            raise ValueError('time_windows.id must be unique and match ^[a-z0-9][a-z0-9_-]{0,47}$')
        seen.add(rid)
        target_type, target = rule.get('target_type'), rule.get('target')
        if target_type not in ('agent', 'pool') or not isinstance(target, str) or not target.strip():
            raise ValueError('time_windows requires target_type agent/pool and a non-empty target')
        known = agents if target_type == 'agent' else pools
        if known is not None and target not in known:
            raise ValueError(f'time_windows target is not a registered {target_type}: {target!r}')
        if rule.get('mode') not in ('block', 'allow'):
            raise ValueError('time_windows.mode must be block or allow')
        days = rule.get('days', [])
        if (not isinstance(days, list) or not all(isinstance(day, str) and day in DAY_NAMES for day in days)
                or len(days) != len(set(days))):
            raise ValueError('time_windows.days must be a unique list of mon..sun')
        for field in ('start', 'end'):
            value = rule.get(field)
            if not isinstance(value, str) or not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]', value):
                raise ValueError(f'time_windows.{field} must be strict 24h HH:MM')
        if rule['start'] == rule['end']:
            raise ValueError('time_windows.start and end must differ')
        tz = rule.get('tz', 'local')
        if not isinstance(tz, str):
            raise ValueError('time_windows.tz must be local or an IANA timezone')
        if tz != 'local':
            _validate_iana_tz_name(tz)
        if type(rule.get('enabled', True)) is not bool:
            raise ValueError('time_windows.enabled must be boolean')
        if not _text(rule.get('note', ''), 80, allow_empty=True):
            raise ValueError('time_windows.note must be a string of at most 80 characters without control characters')


# Syntax-only fallback used ONLY when the host has no tz database at all (Windows
# without the tzdata wheel). Accepts Area/Location names and single-segment
# standard aliases (GMT, UTC, CET, EST5EDT, Japan ...).
_IANA_TZ_NAME_RE = re.compile(r'[A-Za-z][A-Za-z0-9_+-]*(?:/[A-Za-z0-9_+-][A-Za-z0-9_+.-]*)*\Z')
_MISSING_TZDATA_WARNED: set = set()


def _warn_missing_tzdata(tz: str) -> None:
    if tz not in _MISSING_TZDATA_WARNED:
        _MISSING_TZDATA_WARNED.add(tz)
        try:
            sys.stderr.write(
                f'agent-routing: IANA timezone data for {tz!r} is unavailable (falling back to local time); '
                "install the tzdata package (e.g. 'pip install tzdata') for exact timezone evaluation.\n"
            )
        except Exception:
            pass


def _tz_database_available() -> bool:
    try:
        return bool(zoneinfo.available_timezones())
    except Exception:
        return False


def _validate_iana_tz_name(tz: str) -> None:
    """Validate via ZoneInfo first; use a syntax check only on hosts without any tz database.

    Existing zone names such as GMT, CET or Japan are always accepted when the
    tz database knows them. When ZoneInfo cannot find a key and the host has
    tzdata, the name is rejected. When the host has no tz database at all
    (Windows without tzdata), well-formed names are tolerated so the routing
    policy is not quarantined.
    """
    invalid = ValueError(f'time_windows.tz is not a valid IANA timezone: {tz!r}')
    if not isinstance(tz, str) or not tz or len(tz) > 128 or '\x00' in tz:
        raise invalid from None
    if tz in ('UTC', 'Etc/UTC'):
        return
    try:
        ZoneInfo(tz)
        return
    except ZoneInfoNotFoundError:
        pass
    except Exception:
        # Malformed keys (absolute paths, '..', directories, bad files) are never valid.
        raise invalid from None
    if not _tz_database_available() and _IANA_TZ_NAME_RE.fullmatch(tz):
        _warn_missing_tzdata(tz)
        return
    raise invalid from None


def is_time_window_active(rule, now=None) -> bool:
    if not rule.get('enabled', True):
        return False
    cur = time.time() if now is None else now
    tz = rule.get('tz', 'local')
    if tz == 'local':
        dt = datetime.fromtimestamp(cur).astimezone()
    else:
        if tz in ('UTC', 'Etc/UTC'):
            dt = datetime.fromtimestamp(cur, tz=timezone.utc)
        else:
            try:
                dt = datetime.fromtimestamp(cur, tz=ZoneInfo(tz))
            except ZoneInfoNotFoundError:
                _warn_missing_tzdata(tz)
                dt = datetime.fromtimestamp(cur).astimezone()
    day_set = set(rule.get('days') or DAY_NAMES)
    now_m = dt.hour * 60 + dt.minute
    start_h, start_m = map(int, rule['start'].split(':'))
    end_h, end_m = map(int, rule['end'].split(':'))
    start_m += start_h * 60
    end_m += end_h * 60
    if start_m < end_m:
        return DAY_NAMES[dt.weekday()] in day_set and start_m <= now_m < end_m
    return ((DAY_NAMES[dt.weekday()] in day_set and now_m >= start_m)
            or (DAY_NAMES[(dt.weekday() - 1) % 7] in day_set and now_m < end_m))


def format_time_window_summary(rule) -> str:
    days = [day for day in DAY_NAMES if day in (rule.get('days') or DAY_NAMES)]
    if len(days) == 7:
        day_text = ''
    elif days == list(DAY_NAMES[:5]):
        day_text = ' mon-fri'
    else:
        day_text = ' ' + ','.join(days)
    mode = 'Blocked' if rule['mode'] == 'block' else 'Allowed only'
    note = rule.get('note', '').strip()
    return (f"{mode} {rule['start']}-{rule['end']}{day_text} {rule.get('tz', 'local')}"
            + (f' ({note})' if note else ''))


def evaluate_time_windows(rules, agent_id='', pool='', *, now=None) -> dict:
    cur = time.time() if now is None else now
    matching = [rule for rule in rules if rule.get('enabled', True) and (
        (rule['target_type'] == 'agent' and rule['target'] == agent_id)
        or (rule['target_type'] == 'pool' and rule['target'] == pool))]

    def blocked(rule):
        return dict(blocked=True, rule_id=rule['id'], mode=rule['mode'],
                    target_type=rule['target_type'], target=rule['target'],
                    summary=format_time_window_summary(rule))

    for rule in matching:
        if rule['mode'] == 'block' and is_time_window_active(rule, now=cur):
            return blocked(rule)
    for target_type in ('agent', 'pool'):
        allowed = [rule for rule in matching if rule['mode'] == 'allow' and rule['target_type'] == target_type]
        if allowed and not any(is_time_window_active(rule, now=cur) for rule in allowed):
            return blocked(allowed[0])
    return dict(blocked=False, rule_id=None, mode=None, target_type=None, target=None, summary=None)


def check_agent_time_window(agent_id='', pool='', *, now=None, policy=None, reg_mod=None) -> Optional[dict]:
    if policy is None:
        policy = load_policy(reg_mod)
    rules = policy.get('time_windows') or []
    if not rules:
        return None
    if not pool and agent_id:
        reg_mod = reg_mod or _sibling('agent-registry.py')
        pool = _registry(reg_mod).get('agents', {}).get(agent_id, {}).get('pool', '')
    result = evaluate_time_windows(rules, agent_id, pool, now=now)
    return result if result['blocked'] else None


def _quarantine_routing(path):
    try:
        base = f'{path}.corrupt-{time.time_ns()}'
        dst, suffix = base, 0
        while os.path.lexists(dst):
            suffix += 1
            dst = f'{base}-{suffix}'
        os.replace(path, dst)
    except OSError:
        pass


def _read_json(path, default, *, quarantine=False):
    try:
        with open(path, encoding='utf-8') as stream:
            return json.load(stream)
    except FileNotFoundError:
        return copy.deepcopy(default)
    except (ValueError, UnicodeError):
        if not quarantine:
            raise
        _quarantine_routing(path)
        return copy.deepcopy(default)


def _number(value, maximum=1e12):
    try:
        return (isinstance(value, (int, float)) and not isinstance(value, bool)
                and math.isfinite(value) and 0 <= value <= maximum)
    except OverflowError:
        return False


def _merge(base, patch, *, _depth=0):
    # Recurse through pool_economics -> pool -> fields too; null resets a field,
    # while omitted pools/fields retain their existing values.
    result = copy.deepcopy(base)
    for key, value in patch.items():
        if _depth == 0 and key == 'time_windows':
            result[key] = [_normalize_time_window(copy.deepcopy(rule)) for rule in value]
        elif isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = _merge(result[key], value, _depth=_depth + 1)
        else:
            result[key] = copy.deepcopy(value)
    return result


def _registry(reg_mod):
    return reg_mod.load_registry(reg_mod._config_path('agents.json', 'AGY_AGENTS_REGISTRY', fallback=True))


class PolicyNotFound(LookupError):
    """A custom role/specialty addressed for deletion does not exist (HTTP 404)."""


def _text(value, maximum, *, allow_empty=False):
    if (not isinstance(value, str) or len(value) > maximum or (not allow_empty and not value.strip())
            or any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in value)):
        return False
    try:
        value.encode('utf-8')
    except UnicodeEncodeError:
        return False
    return True


def _slug(value):
    return isinstance(value, str) and SLUG_RE.fullmatch(value) is not None


def _caps_list(value, name):
    if (not isinstance(value, list) or not all(isinstance(cap, str) and cap in CAPABILITIES for cap in value)
            or len(value) != len(set(value))):
        raise ValueError(f'{name} must be a unique list drawn from: {", ".join(CAPABILITIES)}')


def _agent_list(value, name, agents):
    if (not isinstance(value, list)
            or not all(isinstance(aid, str) and aid.strip() and (agents is None or aid in agents) for aid in value)
            or len(value) != len(set(value))):
        raise ValueError(f'{name} must be a unique list of non-empty registered agent IDs')


def _validate_custom_role(rid, spec, *, partial=False):
    if not _slug(rid) or rid in ROLES or rid in ROLE_ALIASES:
        raise ValueError(f'custom role id {rid!r} must match ^[a-z0-9][a-z0-9-]{{1,31}}$ and must not '
                         'collide with a built-in role or role alias')
    if not isinstance(spec, dict) or set(spec) - CUSTOM_ROLE_FIELDS:
        raise ValueError(f'custom_roles.{rid} must be an object with only: {", ".join(sorted(CUSTOM_ROLE_FIELDS))}')
    missing = set() if partial else CUSTOM_ROLE_REQUIRED - set(spec)
    if missing:
        raise ValueError(f'custom_roles.{rid} is missing required fields: {", ".join(sorted(missing))}')
    if 'label' in spec and not _text(spec['label'], 64):
        raise ValueError(f'custom_roles.{rid}.label must be a non-empty string of at most 64 characters')
    if spec.get('description') is not None and not _text(spec['description'], 240, allow_empty=True):
        raise ValueError(f'custom_roles.{rid}.description must be null or a string of at most 240 characters')
    if 'mode' in spec and (not isinstance(spec['mode'], str) or spec['mode'] not in ROLE_MODES):
        raise ValueError(f'custom_roles.{rid}.mode must be read-only, write or no-tools')
    if 'min_tier' in spec and (type(spec['min_tier']) is not int or not 1 <= spec['min_tier'] <= 4):
        raise ValueError(f'custom_roles.{rid}.min_tier must be an integer in 1..4')
    if 'deadline_s' in spec and (not _number(spec['deadline_s']) or not 10 <= spec['deadline_s'] <= 3600):
        raise ValueError(f'custom_roles.{rid}.deadline_s must be finite in 10..3600')
    for field, cap in (('wait_usd_per_min', 10), ('bad_outcome_usd', 100)):
        if spec.get(field) is not None and (not _number(spec[field]) or spec[field] > cap):
            raise ValueError(f'custom_roles.{rid}.{field} must be null or finite in 0..{cap}')
    if spec.get('requires') is not None:
        _caps_list(spec['requires'], f'custom_roles.{rid}.requires')
    if 'inherit_from' in spec and (not isinstance(spec['inherit_from'], str) or spec['inherit_from'] not in ROLES):
        raise ValueError(f'custom_roles.{rid}.inherit_from must be one of: {", ".join(ROLES)}')


def _validate_custom_specialty(sid, spec, *, agents=None, partial=False):
    if not _slug(sid) or sid in _defaults()['specialty_catalog']:
        raise ValueError(f'custom specialty id {sid!r} must match ^[a-z0-9][a-z0-9-]{{1,31}}$ and must not '
                         'collide with a built-in specialty')
    if not isinstance(spec, dict) or set(spec) - CUSTOM_SPECIALTY_FIELDS:
        raise ValueError(f'custom_specialties.{sid} must be an object with only: '
                         f'{", ".join(sorted(CUSTOM_SPECIALTY_FIELDS))}')
    if not partial and 'label' not in spec:
        raise ValueError(f'custom_specialties.{sid} is missing required field: label')
    if 'label' in spec and not _text(spec['label'], 64):
        raise ValueError(f'custom_specialties.{sid}.label must be a non-empty string of at most 64 characters')
    if spec.get('requires') is not None:
        _caps_list(spec['requires'], f'custom_specialties.{sid}.requires')
    if spec.get('authority_agents') is not None:
        _agent_list(spec['authority_agents'], f'custom_specialties.{sid}.authority_agents', agents)


def _validate_agent_profiles(value, known_roles, known_specialties, *, allow_empty_roles=False):
    """Strict shape check; a None entry (patch only) deletes that agent's override."""
    if not isinstance(value, dict):
        raise ValueError('agent_profiles must be an object keyed by agent id')
    for aid, spec in value.items():
        if not isinstance(aid, str) or AGENT_ID_RE.fullmatch(aid) is None:
            raise ValueError(f'agent_profiles key {aid!r} must be a 1..64 character agent id '
                             '(letters, digits, dot, underscore, hyphen)')
        if spec is None:
            continue
        name = f'agent_profiles.{aid}'
        if not isinstance(spec, dict) or set(spec) - AGENT_PROFILE_FIELDS:
            raise ValueError(f'{name} must be null or an object with only: {", ".join(sorted(AGENT_PROFILE_FIELDS))}')
        mode = spec.get('baseline_mode', 'auto')
        if not isinstance(mode, str) or mode not in BASELINE_MODES:
            raise ValueError(f'{name}.baseline_mode must be one of: {", ".join(BASELINE_MODES)}')
        tier = spec.get('preset_tier')
        if tier is not None and (type(tier) is not int or not 1 <= tier <= 4):
            raise ValueError(f'{name}.preset_tier must be null or an integer in 1..4')
        if mode == 'preset' and tier is None:
            raise ValueError(f'{name}.preset_tier is required when baseline_mode is preset')
        roles = spec.get('roles')
        if not allow_empty_roles:
            if mode == 'custom' and not roles:
                raise ValueError('custom baseline requires at least one role')
            if 'roles' in spec and roles is not None and not roles:
                raise ValueError(f'{name}.roles must not be empty')
        if roles is not None:
            if not isinstance(roles, dict):
                raise ValueError(f'{name}.roles must be an object mapping role id to tier 1..4')
            for rid, rtier in roles.items():
                if not isinstance(rid, str) or rid not in known_roles:
                    raise ValueError(f'{name}.roles key {rid!r} is not a known role')
                if type(rtier) is not int or not 1 <= rtier <= 4:
                    raise ValueError(f'{name}.roles.{rid} must be an integer in 1..4')
        auth = spec.get('specialty_authorities')
        if auth is not None and (not isinstance(auth, list)
                                 or not all(isinstance(sid, str) and sid in known_specialties for sid in auth)):
            raise ValueError(f'{name}.specialty_authorities must be a list of known specialty ids')


def normalize_agent_profile(spec):
    """Canonical persisted form of one validated override (roles sorted, authorities deduped)."""
    out = dict(baseline_mode=spec.get('baseline_mode') or 'auto', preset_tier=spec.get('preset_tier'))
    mode = out['baseline_mode']
    roles = spec.get('roles')
    if mode == 'custom' and not roles:
        raise ValueError('custom baseline requires at least one role')
    if 'roles' in spec and roles is not None and not roles:
        raise ValueError('explicit roles must not be empty')
    if roles is not None:
        out['roles'] = {rid: spec['roles'][rid] for rid in sorted(spec['roles'])}
    if spec.get('specialty_authorities') is not None:
        out['specialty_authorities'] = list(dict.fromkeys(spec['specialty_authorities']))
    return out


def _merge_agent_profiles(old, patch):
    """Per-agent replace (not deep merge); a None entry deletes that override."""
    result = {aid: copy.deepcopy(spec) for aid, spec in (old or {}).items() if spec is not None}
    for aid, spec in (patch or {}).items():
        if spec is None:
            result.pop(aid, None)
        else:
            result[aid] = normalize_agent_profile(spec)
    return result


def normalize_custom_role(spec):
    """Canonical persisted form: every field present, defaults filled, requires deduplicated."""
    return dict(label=spec['label'], description=spec.get('description') or '', mode=spec['mode'],
                min_tier=spec['min_tier'], deadline_s=spec['deadline_s'],
                wait_usd_per_min=(spec['wait_usd_per_min'] if spec.get('wait_usd_per_min') is not None
                                  else CUSTOM_ROLE_DEFAULTS['wait_usd_per_min']),
                bad_outcome_usd=(spec['bad_outcome_usd'] if spec.get('bad_outcome_usd') is not None
                                 else CUSTOM_ROLE_DEFAULTS['bad_outcome_usd']),
                requires=list(spec.get('requires') or []), inherit_from=spec['inherit_from'])


def normalize_custom_specialty(spec):
    return dict(label=spec['label'], requires=list(spec.get('requires') or []),
                authority_agents=list(spec.get('authority_agents') or []))


def role_table(policy):
    """Effective role configs: five built-ins first, then custom roles sorted by id."""
    table = {rid: dict(copy.deepcopy(cfg), is_custom=False, inherit_from=None) for rid, cfg in ROLES.items()}
    customs = (policy or {}).get('custom_roles') or {}
    for rid in sorted(customs):
        spec = normalize_custom_role(customs[rid])
        table[rid] = dict(label=spec['label'], description=spec['description'], min_tier=spec['min_tier'],
                          requires=list(dict.fromkeys([ROLE_MODES[spec['mode']]] + spec['requires'])),
                          deadline_s=spec['deadline_s'], wait_usd_per_min=spec['wait_usd_per_min'],
                          mode=spec['mode'], bad_outcome_usd=spec['bad_outcome_usd'],
                          is_custom=True, inherit_from=spec['inherit_from'])
    return table


def _normalize_overrides(policy):
    policy['role_overrides'] = {role: dict(dict.fromkeys(OVERRIDE_FIELDS), **(override or {}))
                                for role, override in policy['role_overrides'].items()}
    return policy


def _pairs(registry):
    pairs = {}
    for aid, agent in registry.get('agents', {}).items():
        if agent.get('enabled', True) is False:
            continue
        levels = agent.get('thinking_levels') or ['']
        default = agent.get('default_thinking', '')
        for thinking in dict.fromkeys(([default] if default in levels else []) + levels):
            pairs[f'{aid}:{thinking}'] = (aid, thinking)
    return pairs


def _validate_patch(patch, registry=None, *, context=None, check_billing_graph=True,
                    allow_empty_roles=None):
    """Validate structure; check references only for new patches with a registry.

    context is the already-saved policy a patch will merge into: its custom roles and
    specialties are valid override targets, and partial updates to them are allowed.
    """
    def obj(value, keys, name):
        if not isinstance(value, dict) or set(value) - keys:
            raise ValueError(f'{name} must be an object with only: {", ".join(sorted(keys))}')

    obj(patch, POLICY_KEYS, 'policy')
    if 'version' in patch and (type(patch['version']) is not int or patch['version'] != 1):
        raise ValueError('version must be 1')
    if 'mode' in patch and patch['mode'] not in ('auto', 'guided', 'manual'):
        raise ValueError('mode must be auto, guided or manual')
    if 'live_engine' in patch and patch['live_engine'] not in ('expected_cost', 'expected_loss'):
        raise ValueError('live_engine must be expected_cost or expected_loss')
    if 'blind_spot_review' in patch and type(patch['blind_spot_review']) is not bool:
        raise ValueError('blind_spot_review must be boolean')
    if 'usd_cny_rate' in patch and patch['usd_cny_rate'] is not None and (
            not _number(patch['usd_cny_rate'], maximum=50.0) or patch['usd_cny_rate'] < 1.0):
        raise ValueError('usd_cny_rate must be null or finite in 1.0..50.0')
    if 'fx_fee_pct' in patch and patch['fx_fee_pct'] is not None and (
            not _number(patch['fx_fee_pct'], maximum=15.0) or patch['fx_fee_pct'] < 0.0):
        raise ValueError('fx_fee_pct must be null or finite in 0.0..15.0')
    if 'pool_economics' in patch:
        economics = patch['pool_economics']
        if (not isinstance(economics, dict)
                or not all(isinstance(pool, str) and pool.strip() for pool in economics)):
            raise ValueError('pool_economics must be an object keyed by non-empty pool names')
        for pool, plan in economics.items():
            try:
                pool.encode('utf-8', errors='strict')
            except UnicodeEncodeError as exc:
                raise ValueError(f'pool_economics key must be valid UTF-8: {exc}') from None
            obj(plan, {'billing_mode', 'billing_parent', 'monthly_usd', 'monthly_currency',
                       'monthly_cap_api_usd', 'resets_per_month'}, f'pool_economics.{pool}')
            parent = plan.get('billing_parent')
            if parent is not None and (not _text(parent, 64, allow_empty=True)
                                       or parent.strip() != parent or parent == pool):
                raise ValueError(f'pool_economics.{pool}.billing_parent must be null, empty (standalone), '
                                 'or a trimmed parent pool name of at most 64 characters, without controls or self-parenting')
            if plan.get('billing_mode') not in (None, 'subscription', 'api_key'):
                raise ValueError(f'pool_economics.{pool}.billing_mode must be null, subscription or api_key')
            mcur = plan.get('monthly_currency')
            if mcur is not None and (not isinstance(mcur, str) or mcur not in SUPPORTED_CURRENCIES):
                raise ValueError(f'pool_economics.{pool}.monthly_currency must be null or one of {", ".join(SUPPORTED_CURRENCIES)}')
            for field in ('monthly_usd', 'monthly_cap_api_usd', 'resets_per_month'):
                value = plan.get(field)
                if value is None:
                    continue
                if (not _number(value, maximum=math.inf)
                        or (field == 'monthly_cap_api_usd' and value <= 0)
                        or (field == 'resets_per_month' and not 0.5 <= value <= 60.0)):
                    raise ValueError(f'pool_economics.{pool}.{field} must be finite and '
                                     + ('in 0.5..60.0' if field == 'resets_per_month' else
                                        '> 0' if field == 'monthly_cap_api_usd' else '>= 0'))
            monthly, cap = plan.get('monthly_usd'), plan.get('monthly_cap_api_usd')
            resets = float(plan['resets_per_month']) if plan.get('resets_per_month') is not None else BASE_RESETS_PER_MONTH
            cur_code = plan.get('monthly_currency') or 'USD'
            # Foreign-billed plans pay the card/FX fee on top of spot, exactly like evaluation.
            fee = patch['fx_fee_pct'] if 'fx_fee_pct' in patch else (context or {}).get('fx_fee_pct')
            fee = float(fee) if _number(fee, maximum=15.0) else DEFAULT_FX_FEE_PCT
            manual_fx = patch['usd_cny_rate'] if 'usd_cny_rate' in patch else (context or {}).get('usd_cny_rate')
            if monthly is None:
                monthly_in_usd = None
            elif cur_code == 'USD':
                monthly_in_usd = round(float(monthly), 4)
            elif cur_code == 'CNY' and manual_fx is not None:
                monthly_in_usd = round(float(monthly) / round(float(manual_fx), 4), 4)
            else:
                monthly_in_usd = round((float(monthly) / DEFAULT_FX_RATES[cur_code]) * (1.0 + fee / 100.0), 4)
            if monthly is not None and float(monthly) > 0 and (not math.isfinite(monthly_in_usd) or monthly_in_usd <= 0):
                raise ValueError(f'pool_economics.{pool} monthly cost must be finite and round above zero')
            if plan.get('billing_mode') != 'api_key' and monthly_in_usd is not None and monthly_in_usd > 0 and cap is not None and cap > 0:
                eff_cap = round(float(cap) * (resets / BASE_RESETS_PER_MONTH), 2)
                if not math.isfinite(eff_cap) or eff_cap <= 0:
                    raise ValueError(f'pool_economics.{pool} effective capacity must be finite and round above zero')
                eff_x = round(eff_cap / float(monthly_in_usd), 2)
                rate = float(monthly_in_usd) / eff_cap
                if not math.isfinite(eff_x) or not math.isfinite(rate):
                    raise ValueError(f'pool_economics.{pool} pricing ratios must be finite')
        merged_econ = _merge((context or {}).get('pool_economics') or {}, economics, _depth=1)
        # Keep canonical price-catalog children active in both preview and save;
        # activate legacy provider aliases only when registered or present in policy.
        active_pools = {'agy-3p', 'pi-ultra'}
        if registry is not None:
            active_pools |= {agent.get('pool', '') for agent in (registry.get('agents') or {}).values()}
        default_children = set(SHARED_BILLING_PARENT) & (set(merged_econ) | active_pools)
        effective_parents = {}
        for pool in sorted(set(merged_econ) | default_children):
            plan = merged_econ.get(pool, {})
            parent = plan.get('billing_parent')
            standalone = (plan.get('billing_mode') == 'api_key'
                          or (plan.get('monthly_usd') is not None and float(plan['monthly_usd']) > 0))
            if parent and standalone:
                raise ValueError(f'pool_economics.{pool}.billing_parent conflicts with standalone '
                                 'billing_mode=api_key or monthly_usd > 0')
            effective_parents[pool] = (None if parent == '' else parent if parent is not None else
                                      None if standalone else SHARED_BILLING_PARENT.get(pool))
        if check_billing_graph:
            visited = set()
            for pool in sorted(effective_parents):
                path = []
                path_set = set()
                current = pool
                while current and current not in visited:
                    if current in path_set:
                        cycle = path[path.index(current):] + [current]
                        raise ValueError('pool_economics billing_parent cycle: ' + ' -> '.join(cycle))
                    path.append(current)
                    path_set.add(current)
                    current = effective_parents.get(current)
                visited.update(path)
            for child, parent in sorted(effective_parents.items()):
                if parent and effective_parents.get(parent):
                    raise ValueError('pool_economics billing_parent cannot form a 2-hop chain: '
                                     f'{child} -> {parent} -> {effective_parents[parent]}; '
                                     'billing parents must be top-level pools')
    agents = registry.get('agents', {}) if registry is not None else None
    pairs = _pairs(registry) if registry is not None else None
    if 'deny_agents' in patch:
        denied = patch['deny_agents']
        if (not isinstance(denied, list)
                or not all(isinstance(aid, str) and aid.strip() and (agents is None or aid in agents)
                           for aid in denied)
                or len(denied) != len(set(denied))):
            raise ValueError('deny_agents must be a unique list of non-empty registered agent IDs')
    if 'prefer_agents' in patch:
        _agent_list(patch['prefer_agents'], 'prefer_agents', agents)
    if 'time_windows' in patch:
        _validate_time_windows(patch['time_windows'], registry)
    context_roles = (context or {}).get('custom_roles') or {}
    context_specialties = (context or {}).get('custom_specialties') or {}
    if 'custom_roles' in patch:
        if not isinstance(patch['custom_roles'], dict):
            raise ValueError('custom_roles must be an object keyed by custom role id')
        for rid, spec in patch['custom_roles'].items():
            _validate_custom_role(rid, spec, partial=rid in context_roles)
    if 'custom_specialties' in patch:
        if not isinstance(patch['custom_specialties'], dict):
            raise ValueError('custom_specialties must be an object keyed by custom specialty id')
        for sid, spec in patch['custom_specialties'].items():
            _validate_custom_specialty(sid, spec, agents=agents, partial=sid in context_specialties)
    known_roles = set(ROLES) | set(context_roles) | set(patch.get('custom_roles') or {})
    if 'agent_profiles' in patch:
        if allow_empty_roles is None:
            allow_empty_roles = not check_billing_graph
        _validate_agent_profiles(
            patch['agent_profiles'], known_roles,
            set(_defaults()['specialty_catalog']) | set(context_specialties)
            | set(patch.get('custom_specialties') or {}),
            allow_empty_roles=allow_empty_roles)
    if 'burn_guard' in patch:
        guard = patch['burn_guard']
        obj(guard, {'mode', 'inspector_min_tier', 'min_trusted_rated_n', 'economic_action'}, 'burn_guard')
        if 'mode' in guard and guard['mode'] not in ('shadow', 'off'):
            raise ValueError('burn_guard.mode must be shadow or off')
        if 'inspector_min_tier' in guard and (type(guard['inspector_min_tier']) is not int
                                              or guard['inspector_min_tier'] not in (3, 4)):
            raise ValueError('burn_guard.inspector_min_tier must be 3 or 4')
        if 'min_trusted_rated_n' in guard and (type(guard['min_trusted_rated_n']) is not int
                                              or not 0 <= guard['min_trusted_rated_n'] <= 200):
            raise ValueError('burn_guard.min_trusted_rated_n must be an integer in 0..200')
        if 'economic_action' in guard and guard['economic_action'] not in ('warn',):
            raise ValueError('burn_guard.economic_action must be warn')
    if 'auto_trial' in patch:
        trial = patch['auto_trial']
        obj(trial, {'enabled', 'roles', 'max_n', 'bonus_usd', 'bonus_loss', 'exclude_agents'}, 'auto_trial')
        if 'enabled' in trial and type(trial['enabled']) is not bool:
            raise ValueError('auto_trial.enabled must be boolean')
        for field, known in (('roles', ROLES), ('exclude_agents', agents)):
            if field in trial:
                value = trial[field]
                if (not isinstance(value, list)
                        or not all(isinstance(x, str) and (known is None or x in known) for x in value)
                        or len(value) != len(set(value))):
                    raise ValueError(f'auto_trial.{field} must be a unique list of registered names')
        if 'max_n' in trial and (type(trial['max_n']) is not int or not 0 <= trial['max_n'] <= 1000):
            raise ValueError('auto_trial.max_n must be an integer in 0..1000')
        for field, cap in (('bonus_usd', 100), ('bonus_loss', 100)):
            if field in trial and (not _number(trial[field]) or trial[field] > cap):
                raise ValueError(f'auto_trial.{field} must be finite in 0..{cap}')
    if 'role_overrides' in patch:
        obj(patch['role_overrides'], known_roles, 'role_overrides')
        catalog = (set(_defaults()['specialty_catalog']) | set(context_specialties)
                   | set(patch.get('custom_specialties') or {}))
        for role, override in patch['role_overrides'].items():
            obj(override, set(OVERRIDE_FIELDS), role)
            specialty = override.get('specialty')
            if specialty is not None and (not isinstance(specialty, str) or specialty not in catalog):
                raise ValueError(f'{role}.specialty must be null or a catalog specialty')
            for field in ('deadline_s', 'timeout_s'):
                value = override.get(field)
                if value is not None and (not _number(value) or not 10 <= value <= 3600):
                    raise ValueError(f'{role}.{field} must be null or finite in 10..3600')
            for field in ('pin', 'cooldown_fallback', 'escalate_to'):
                value = override.get(field)
                known = (set(agents) | set(pairs)) if field == 'escalate_to' and agents is not None else pairs
                if value is not None and (not isinstance(value, str) or (known is not None and value not in known)):
                    raise ValueError(f'{role}.{field} must be null or a registered ' +
                                     ('agent_id or agent_id:thinking pair_id' if field == 'escalate_to' else 'agent_id:thinking pair_id'))
            if override.get('pin_set_at') is not None and not _number(override['pin_set_at']):
                raise ValueError(f'{role}.pin_set_at must be null or a finite timestamp')
    # Also rejects non-finite numbers and lone UTF-16 surrogates hidden anywhere in input.
    try:
        json.dumps(patch, allow_nan=False, ensure_ascii=False).encode('utf-8', errors='strict')
    except UnicodeEncodeError as exc:
        raise ValueError(f'policy must contain valid UTF-8 strings: {exc}') from None


def load_policy(reg_mod=None, *, registry=None):
    reg_mod = reg_mod or _sibling('agent-registry.py')
    defaults = _defaults()
    base = _default_policy(defaults)
    path = reg_mod._config_path('routing.json', 'AGY_ROUTING_CONFIG', fallback=False)
    saved = _read_json(path, {}, quarantine=True)
    # Only saved overrides use the retired built-in name; explicit custom
    # ui-qa definitions and newly submitted patches retain their own validation.
    if isinstance(saved, dict):
        specialties = saved.get('custom_specialties', {})
        overrides = saved.get('role_overrides')
        if (isinstance(specialties, dict) and 'ui-qa' not in specialties
                and isinstance(overrides, dict)):
            for override in overrides.values():
                if isinstance(override, dict) and override.get('specialty') == 'ui-qa':
                    override['specialty'] = 'ui-design'
    # An upgrade can promote a former custom specialty to a built-in. Prefer
    # the built-in in memory; GET must not repair the saved file on disk.
    if isinstance(saved, dict) and isinstance(saved.get('custom_specialties'), dict):
        saved['custom_specialties'] = {
            sid: spec for sid, spec in saved['custom_specialties'].items()
            if sid not in defaults['specialty_catalog']}
    # Taxonomy churn must not quarantine the whole policy: forget profile roles
    # and specialties that no longer exist (the agent override itself survives).
    if isinstance(saved, dict) and isinstance(saved.get('agent_profiles'), dict):
        known_roles = set(ROLES) | set(saved.get('custom_roles') if isinstance(saved.get('custom_roles'), dict) else ())
        known_sids = set(defaults['specialty_catalog']) | set(
            saved.get('custom_specialties') if isinstance(saved.get('custom_specialties'), dict) else ())
        for spec in saved['agent_profiles'].values():
            if not isinstance(spec, dict):
                continue
            if isinstance(spec.get('roles'), dict):
                spec['roles'] = {rid: t for rid, t in spec['roles'].items() if rid in known_roles}
            if isinstance(spec.get('specialty_authorities'), list):
                spec['specialty_authorities'] = [sid for sid in spec['specialty_authorities'] if sid in known_sids]
    # Hand-edited billing graphs are guarded at evaluation; saves remain strict.
    try:
        _validate_patch(saved, check_billing_graph=False)
        policy = _merge(base, saved)
        policy['agent_profiles'] = {aid: spec for aid, spec in policy['agent_profiles'].items() if spec is not None}
        _validate_patch(policy, check_billing_graph=False)
    except ZoneInfoNotFoundError:
        # Missing IANA tz database (e.g. Windows without tzdata) is never file corruption.
        _warn_missing_tzdata('time_windows')
        policy = _merge(base, saved)
        policy['agent_profiles'] = {aid: spec for aid, spec in policy['agent_profiles'].items() if spec is not None}
    except (ValueError, TypeError, KeyError, AttributeError):
        _quarantine_routing(path)
        policy = base
    # Registry churn must not brick reads or unrelated repairs. Keep stale role
    # references for gate diagnostics, but retired exclusions/denials do nothing.
    agents = (registry if registry is not None else _registry(reg_mod)).get('agents', {})
    policy['auto_trial']['exclude_agents'] = [aid for aid in policy['auto_trial']['exclude_agents'] if aid in agents]
    policy['deny_agents'] = [aid for aid in policy['deny_agents'] if aid in agents]
    policy['prefer_agents'] = [aid for aid in policy['prefer_agents'] if aid in agents]
    for spec in policy['custom_specialties'].values():
        if spec.get('authority_agents') is not None:
            spec['authority_agents'] = [aid for aid in spec['authority_agents'] if aid in agents]
    return _normalize_overrides(policy)


def _locked_update(mutate, now=None, *, reg_mod=None):
    """Lock the entire read/mutate/stamp/validate/atomic 0600 save.

    mutate(old_policy, registry) returns the new full policy (or raises ValueError /
    PolicyNotFound before anything is written).
    """
    reg_mod = reg_mod or _sibling('agent-registry.py')
    cur = time.time() if now is None else now
    if not _number(cur):
        raise ValueError('now must be a finite timestamp')
    registry = _registry(reg_mod)
    # Validate once before touching the config directory so malformed requests
    # never create lock files; the locked pass below is authoritative.
    mutate(load_policy(reg_mod, registry=registry), registry)
    path = reg_mod._config_path('routing.json', 'AGY_ROUTING_CONFIG', fallback=False)
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, mode=0o700, exist_ok=True)
    if not IS_WINDOWS:
        os.chmod(parent, 0o700)
    # Lock a stable sibling inode, not the policy inode replaced on each save.
    with os.fdopen(os.open(path + '.lock', os.O_CREAT | os.O_RDWR, 0o600), 'r+') as lock:
        if not IS_WINDOWS:
            os.fchmod(lock.fileno(), 0o600)
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        old = load_policy(reg_mod, registry=registry)
        policy = _normalize_overrides(mutate(old, registry))
        empty = dict.fromkeys(OVERRIDE_FIELDS)
        for role, override in policy['role_overrides'].items():
            previous = old['role_overrides'].get(role, empty)
            if override['pin'] != previous['pin']:
                override['pin_set_at'] = cur if override['pin'] is not None else None
            else:
                # The timestamp is server-owned, including when a full policy is posted.
                override['pin_set_at'] = previous['pin_set_at']
        _validate_patch(policy, allow_empty_roles=True)
        fd, tmp = tempfile.mkstemp(prefix='.routing.', suffix='.tmp', dir=parent)
        try:
            if not IS_WINDOWS:
                os.fchmod(fd, 0o600)
            with os.fdopen(fd, 'w', encoding='utf-8') as stream:
                json.dump(policy, stream, indent=2, allow_nan=False)
                stream.write('\n')
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(tmp, path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
    return policy


def save_policy(patch, now=None, *, reg_mod=None):
    """Validate new references against the saved policy, then deep-merge the patch."""
    def mutate(old, registry):
        _validate_patch(patch, registry, context=old)
        merged = _merge(old, {key: value for key, value in patch.items() if key != 'agent_profiles'})
        if 'agent_profiles' in patch:
            merged['agent_profiles'] = _merge_agent_profiles(old.get('agent_profiles'), patch['agent_profiles'])
        return merged
    return _locked_update(mutate, now, reg_mod=reg_mod)


def save_custom_role(role_id, spec, now=None, *, reg_mod=None, create_only=False, allow_identical=False):
    """Create/replace a role, or atomically refuse an existing create-only ID."""
    _validate_custom_role(role_id, spec)
    normalized = normalize_custom_role(spec)

    def mutate(old, _registry_data):
        if create_only and role_id in old['custom_roles']:
            if allow_identical and normalize_custom_role(old['custom_roles'][role_id]) == normalized:
                return old
            raise ValueError(f'custom role {role_id!r} already exists')
        policy = copy.deepcopy(old)
        policy['custom_roles'][role_id] = normalized
        return policy
    return _locked_update(mutate, now, reg_mod=reg_mod)


def delete_custom_role(role_id, now=None, *, reg_mod=None):
    """Delete a custom role and prune its role override; built-ins are refused."""
    if role_id in ROLES:
        raise ValueError(f'built-in role {role_id!r} cannot be deleted')

    def mutate(old, _registry_data):
        if role_id not in old['custom_roles']:
            raise PolicyNotFound(f'custom role {role_id!r} not found')
        policy = copy.deepcopy(old)
        del policy['custom_roles'][role_id]
        policy['role_overrides'].pop(role_id, None)
        for spec in policy['agent_profiles'].values():
            if isinstance(spec, dict) and isinstance(spec.get('roles'), dict):
                spec['roles'].pop(role_id, None)
        return policy
    return _locked_update(mutate, now, reg_mod=reg_mod)


def save_custom_specialty(specialty_id, spec, now=None, *, reg_mod=None, create_only=False, allow_identical=False):
    """Create/replace a specialty, with collision checks inside the policy lock."""
    def mutate(old, registry):
        _validate_custom_specialty(specialty_id, spec, agents=registry.get('agents', {}))
        normalized = normalize_custom_specialty(spec)
        if create_only and specialty_id in old['custom_specialties']:
            if allow_identical and normalize_custom_specialty(old['custom_specialties'][specialty_id]) == normalized:
                return old
            raise ValueError(f'custom specialty {specialty_id!r} already exists')
        policy = copy.deepcopy(old)
        policy['custom_specialties'][specialty_id] = normalized
        return policy
    return _locked_update(mutate, now, reg_mod=reg_mod)


def delete_custom_specialty(specialty_id, now=None, *, reg_mod=None):
    """Delete a custom specialty and clear every role override selecting it."""
    if specialty_id in _defaults()['specialty_catalog']:
        raise ValueError(f'built-in specialty {specialty_id!r} cannot be deleted')

    def mutate(old, _registry_data):
        if specialty_id not in old['custom_specialties']:
            raise PolicyNotFound(f'custom specialty {specialty_id!r} not found')
        policy = copy.deepcopy(old)
        del policy['custom_specialties'][specialty_id]
        for spec in policy['agent_profiles'].values():
            if isinstance(spec.get('specialty_authorities'), list):
                spec['specialty_authorities'] = [sid for sid in spec['specialty_authorities'] if sid != specialty_id]
        for override in policy['role_overrides'].values():
            if override.get('specialty') == specialty_id:
                override['specialty'] = None
        return policy
    return _locked_update(mutate, now, reg_mod=reg_mod)


def _proposals_path(budget_dir=None):
    return (os.environ.get('AGY_TAXONOMY_PROPOSALS')
            or os.path.join(budget_dir or os.environ.get('AGY_BUDGET_DIR')
                            or os.path.expanduser('~/.cache/agent-budget'), 'taxonomy-proposals.json'))


def _validate_proposal_key(kind, item_id):
    if kind not in ('role', 'specialty'):
        raise ValueError('proposal kind must be role or specialty')
    if not _slug(item_id):
        raise ValueError('proposal id must match ^[a-z0-9][a-z0-9-]{1,31}$')


def _taxonomy_known(policy):
    return ({('role', rid) for rid in ROLES}
            | {('specialty', sid) for sid in _defaults()['specialty_catalog']}
            | {('role', rid) for rid in policy.get('custom_roles', {})}
            | {('specialty', sid) for sid in policy.get('custom_specialties', {})})


def _validate_proposal_input(kind, item_id, spec, *, reason='', source='agent',
                             sample_count=1, agents=None, policy=None):
    _validate_proposal_key(kind, item_id)
    if (kind, item_id) in _taxonomy_known(policy or {}):
        raise ValueError(f'{kind} {item_id!r} is already solidified')
    if not _text(reason, 200, allow_empty=True):
        raise ValueError('proposal reason must be a string of at most 200 characters without control characters')
    if source not in ('agent', 'cluster', 'dispatch'):
        raise ValueError('proposal source must be agent, cluster or dispatch')
    if type(sample_count) is not int or not 1 <= sample_count <= 100000:
        raise ValueError('proposal sample_count must be an integer in 1..100000')
    if kind == 'role':
        _validate_custom_role(item_id, spec)
        return normalize_custom_role(spec)
    _validate_custom_specialty(item_id, spec, agents=agents)
    return normalize_custom_specialty(spec)


def load_taxonomy_proposals(*, budget_dir=None):
    """Read cached proposals only; malformed stores never cause GET-side repairs."""
    empty = dict(version=1, proposals=[], dismissed=[])
    try:
        state = _read_json(_proposals_path(budget_dir), empty)
    except (OSError, ValueError, UnicodeError):
        return empty
    if (not isinstance(state, dict) or type(state.get('version')) is not int or state['version'] != 1
            or not isinstance(state.get('proposals'), list) or not isinstance(state.get('dismissed'), list)):
        return empty
    # Check the whole cached record, including unknown metadata, so malformed
    # escaped surrogates cannot leak through otherwise valid spec validation.
    def valid_record(record):
        if not isinstance(record, dict):
            return False
        try:
            json.dumps(record, allow_nan=False, ensure_ascii=False).encode('utf-8')
        except (ValueError, TypeError):
            return False
        return True

    # Keep corrupt entries out of consumers, without rewriting the source file.
    pending = []
    for record in state['proposals']:
        if not valid_record(record):
            continue
        try:
            normalized = _validate_proposal_input(
                record.get('kind'), record.get('id'), record.get('spec'),
                reason=record.get('reason', ''), source=record.get('source', 'agent'),
                sample_count=record.get('sample_count', 1))
            if not _number(record.get('created_at')) or not _number(record.get('updated_at')):
                continue
        except (ValueError, TypeError):
            continue
        pending.append(dict(record, spec=normalized, label=normalized['label'],
                            description=normalized.get('description') or '', reason=record.get('reason', ''),
                            source=record.get('source', 'agent'), sample_count=record.get('sample_count', 1)))
    dismissed = [record for record in state['dismissed'] if valid_record(record)
                 and record.get('kind') in ('role', 'specialty') and _slug(record.get('id'))
                 and _number(record.get('dismissed_at'))]
    return dict(version=1, proposals=pending[-50:], dismissed=dismissed[-100:])


def _locked_proposals_update(mutate, *, budget_dir=None):
    path = _proposals_path(budget_dir)
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, mode=0o700, exist_ok=True)
    # The budget directory may contain other caches; do not chmod its parent.
    with os.fdopen(os.open(path + '.lock', os.O_CREAT | os.O_RDWR, 0o600), 'r+') as lock:
        if not IS_WINDOWS:
            os.fchmod(lock.fileno(), 0o600)
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        state = load_taxonomy_proposals(budget_dir=budget_dir)
        result = mutate(state)
        fd, tmp = tempfile.mkstemp(prefix='.taxonomy.', suffix='.tmp', dir=parent)
        try:
            if not IS_WINDOWS:
                os.fchmod(fd, 0o600)
            with os.fdopen(fd, 'w', encoding='utf-8') as stream:
                json.dump(state, stream, indent=2, allow_nan=False)
                stream.write('\n')
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(tmp, path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
        return result


def _proposal_time(now):
    cur = time.time() if now is None else now
    if not _number(cur):
        raise ValueError('now must be a finite timestamp')
    return round(cur, 3)


def propose_taxonomy_item(kind, item_id, spec, *, reason='', source='agent', sample_count=1,
                          now=None, reg_mod=None, budget_dir=None):
    reg_mod = reg_mod or _sibling('agent-registry.py')
    registry = _registry(reg_mod)
    cur = _proposal_time(now)

    def validated():
        return _validate_proposal_input(kind, item_id, spec, reason=reason, source=source,
                                        sample_count=sample_count, agents=registry.get('agents', {}),
                                        policy=load_policy(reg_mod, registry=registry))

    validated()  # Invalid requests must not create directories or lock files.

    def mutate(state):
        normalized = validated()
        previous = next((p for p in state['proposals'] if (p['kind'], p['id']) == (kind, item_id)), None)
        record = dict(id=item_id, kind=kind, label=normalized['label'],
                      description=normalized.get('description') or '', reason=reason, source=source,
                      sample_count=sample_count, spec=normalized,
                      created_at=previous['created_at'] if previous else cur, updated_at=cur)
        state['proposals'] = [p for p in state['proposals'] if (p['kind'], p['id']) != (kind, item_id)]
        state['proposals'] = (state['proposals'] + [record])[-50:]
        if source in ('agent', 'dispatch'):
            state['dismissed'] = [p for p in state['dismissed'] if (p['kind'], p['id']) != (kind, item_id)]
        return record
    return _locked_proposals_update(mutate, budget_dir=budget_dir)


def approve_taxonomy_proposal(kind, item_id, *, spec_override=None, now=None, reg_mod=None,
                              budget_dir=None, ledger_rows=None):
    _validate_proposal_key(kind, item_id)
    cur = _proposal_time(now)
    reg_mod = reg_mod or _sibling('agent-registry.py')

    def mutate(state):
        record = next((p for p in state['proposals'] if (p['kind'], p['id']) == (kind, item_id)), None)
        if record is None and spec_override is None:
            raise PolicyNotFound(f'taxonomy proposal {kind}:{item_id} not found')
        spec = spec_override if spec_override is not None else record['spec']
        registry = _registry(reg_mod)
        # Validate built-ins and structure here, but decide custom collisions
        # only under routing.json.lock. Identical post-commit retries may clean
        # up a proposal whose previous store replacement failed.
        normalized = _validate_proposal_input(kind, item_id, spec, agents=registry.get('agents', {}))
        saved = (save_custom_role if kind == 'role' else save_custom_specialty)(
            item_id, normalized, now=cur, reg_mod=reg_mod, create_only=True, allow_identical=True)
        approved = dict(record or dict(kind=kind, id=item_id, source='cluster', sample_count=1,
                                        reason='', created_at=cur),
                        spec=normalized, label=normalized['label'],
                        description=normalized.get('description') or '', updated_at=cur)
        state['proposals'] = [p for p in state['proposals'] if (p['kind'], p['id']) != (kind, item_id)]
        state['dismissed'] = [p for p in state['dismissed'] if (p['kind'], p['id']) != (kind, item_id)]
        return saved, approved
    return _locked_proposals_update(mutate, budget_dir=budget_dir)


def dismiss_taxonomy_proposal(kind, item_id, *, now=None, budget_dir=None):
    _validate_proposal_key(kind, item_id)
    cur = _proposal_time(now)

    def mutate(state):
        record = dict(kind=kind, id=item_id, dismissed_at=cur)
        state['proposals'] = [p for p in state['proposals'] if (p['kind'], p['id']) != (kind, item_id)]
        state['dismissed'] = ([p for p in state['dismissed'] if (p['kind'], p['id']) != (kind, item_id)]
                              + [record])[-100:]
        return record
    return _locked_proposals_update(mutate, budget_dir=budget_dir)


def discover_taxonomy_suggestions(rows, policy, registry, proposals_state, *, min_samples=5):
    """Deterministic ledger signals, never persistence or dispatch."""
    excluded = _taxonomy_known(policy)
    excluded.update((p['kind'], p['id']) for key in ('proposals', 'dismissed')
                    for p in proposals_state.get(key, []))
    patterns = (
        ('infra-ops', r'\b(vps|docker|deploy|openclash|nginx|ssh|systemd|tunnel|dns|firewall)\b',
         'Infra / Deployment Ops', []),
        ('security-audit', r'\b(security|csrf|xss|auth|token|secret|vuln|cve|sandbox)\b',
         'Security / Auth Audit', ['readonly_verified']),
        ('docs-authoring', r'\b(readme|changelog|docs?|guide|tutorial|markdown)\b',
         'Documentation / Guides', []),
        ('perf-profiling', r'\b(perf|benchmark|profil|latency|ttft|throughput|memory)\b',
         'Performance / Profiling', []),
        ('data-pipeline', r'\b(sql|sqlite|etl|csv|parquet|scrape|dataset|migration)\b',
         'Data / SQL / Migrations', []),
    )
    explicit, clusters = {}, {}
    compiled = [(sid, re.compile(pattern, re.I)) for sid, pattern, _, _ in patterns]
    for row in rows:
        if fleet_metrics.is_observation_only(row):
            continue
        specialty = row.get('specialty')
        if specialty:
            if _slug(specialty):
                explicit[specialty] = explicit.get(specialty, 0) + 1
            continue
        text = ' '.join(value for value in (row.get('label'), row.get('task')) if isinstance(value, str))
        for sid, pattern in compiled:
            if pattern.search(text):
                clusters[sid] = clusters.get(sid, 0) + 1
    suggestions = {}

    def add(sid, label, requires, count, reason):
        if ('specialty', sid) not in excluded:
            suggestions[sid] = dict(kind='specialty', id=sid, label=label, description='',
                                    spec=dict(label=label, requires=requires, authority_agents=None),
                                    source='cluster', sample_count=count, reason=reason)

    for sid, count in sorted(explicit.items()):
        if count >= 3:
            add(sid, sid.replace('-', ' ').title(), [], count,
                f'Observed {count} runs using unregistered specialty "{sid}"')
    for sid, _, label, requires in patterns:
        count = clusters.get(sid, 0)
        if count >= min_samples and sid not in suggestions:
            add(sid, label, requires, count, f'Observed {count} runs matching {label}')
    return sorted(suggestions.values(), key=lambda p: (-p['sample_count'], p['id']))[:3]


class _LegacyReadOnlyBudget:
    """Compatibility for Phase 1: get_snapshot(False) refreshes; evaluate_budget
    does not exist. Do not monkeypatch shared modules in a threaded HTTP server.
    Read raw overrides/focus so their expiry cleanup cannot write during GET.
    """
    def __init__(self, budget, reg_mod, registry):
        self.budget, self.reg_mod, self.registry = budget, reg_mod, registry

    def get_snapshot(self, *, refresh=False, now=None):
        assert not refresh
        snap = _read_json(self.budget._snapshot_path(), {})
        return snap if isinstance(snap, dict) else {}

    def evaluate_budget(self, snap, *, now, conv_id=None):
        overrides = _read_json(self.budget._overrides_path(), {})
        overrides = {key: value for key, value in overrides.items() if isinstance(value, dict)} if isinstance(overrides, dict) else {}
        path = self.reg_mod._config_path('english-gate.json', 'AGY_FLEET_CONFIG', fallback=False)
        cfg = _read_json(path, {})
        # active_focus_pool itself is read-only; load_config would expire and
        # persist state. Sanitize expiry locally, retaining session precedence.
        def active(entry):
            if not isinstance(entry, dict) or not isinstance(entry.get('agents'), list):
                return None
            expiry = entry.get('expires_at')
            return entry if expiry is None or (_number(expiry) and expiry > now) else None

        cfg = cfg if isinstance(cfg, dict) else {}
        sessions = cfg.get('session_only') or {}
        readonly_cfg = dict(only_agents=active(cfg.get('only_agents')),
                            session_only={key: active(value) for key, value in sessions.items()}
                            if isinstance(sessions, dict) else {})
        gate_mod = _sibling('fleet-gate.py')
        active_rule = getattr(gate_mod, 'active_gate_rule', None)
        if callable(active_rule):
            gate_rule = active_rule(readonly_cfg, conv_id=conv_id)
        else:
            # Legacy gate module: read the mode straight from config before the
            # allowlist-only 3-tuple so a deny list is never inverted.
            gate_rule = _gate_rule_from_cfg(readonly_cfg, conv_id)
            legacy = getattr(gate_mod, 'active_focus_pool', None)
            if gate_rule is None and callable(legacy):
                gate_rule = legacy(readonly_cfg, conv_id=conv_id)
        # overrides.json is read raw (elapsed cooldowns unpruned): pass it as raw_overrides too so
        # an elapsed-but-unconfirmed cooldown keeps the pool refresh_pending/COOLDOWN (T128 P1 #3).
        # In-flight and not-yet-reported usage is already spent for the next decision (read-only).
        load_reservations = getattr(self.budget, 'load_reservations', None)
        extra = {'reservations': load_reservations()} if callable(load_reservations) else {}
        return self.budget.evaluate_all(snap, overrides=overrides, reg_data=self.registry,
                                        gate_pool=gate_rule, now=now, raw_overrides=overrides, **extra)


def _median(values):
    # Divide first to avoid overflowing the mean of two large finite values.
    values = sorted(v for v in values if _number(v))
    if not values:
        return None
    mid = len(values) // 2
    return values[mid] if len(values) % 2 else values[mid - 1] / 2 + values[mid] / 2


def _label(run, outcomes):
    label, source, trusted = fleet_metrics.trusted_outcome(run, outcomes)
    # Active clips and neutral exits need trusted quality ratings. Automatic
    # failures on unknown exits likewise cannot assess an artifact.
    kind = fleet_metrics.classify_exit_kind(run)
    if not trusted and (kind in ('active_clip', 'neutral')
                        or (kind == 'unknown' and label == 'fail' and source == 'auto-exit')):
        return 'unrated'
    return label


def _exit_kind(run):
    return classify_exit_kind(run)


def _bad_exit(run):
    return _exit_kind(run) == 'hard_failure'


def _thinking_adjust(thinking, default_thinking, role_min_tier):
    """Scale effort against a role-appropriate reference, keeping L1 penalties gentle."""
    cur_r = THINK_RANK.get(thinking)
    if cur_r is None:
        return 0.0, 1.0, 1.0
    def_r = THINK_RANK.get(default_thinking)
    if role_min_tier <= 1:
        ref_r = min(THINK_RANK['medium'], def_r) if def_r is not None else THINK_RANK['medium']
    else:
        ref_r = def_r if def_r is not None else THINK_RANK['high']
    diff = cur_r - ref_r
    if diff == 0:
        return 0.0, 1.0, 1.0
    if role_min_tier <= 1:
        steps = abs(diff)
        if diff < 0:
            qual_pen = min(0.24, steps * 0.04) if cur_r <= 1 else min(0.18, steps * 0.015)
            return (-round(qual_pen, 6), round(max(0.65, 1.0 - steps * 0.10), 6),
                    round(max(0.70, 1.0 - steps * 0.08), 6))
        return (round(min(0.015, steps * 0.006), 6),
                round(min(1.45, 1.0 + steps * 0.12), 6),
                round(min(1.35, 1.0 + steps * 0.10), 6))
    if diff < 0:
        steps = -diff
        qual_pen = round(min(0.32 if role_min_tier >= 2 else 0.24,
                             steps * (0.075 if role_min_tier >= 2 else 0.035)), 6)
        dur_scale = round(max(0.65, 1.0 - steps * 0.06), 6)
        qw_scale = round(max(0.70, 1.0 - steps * 0.05), 6)
        return -qual_pen, dur_scale, qw_scale
    # Slightly higher thinking than default: modest quality bump, slower & heavier quota.
    steps = diff
    qual_bump = round(min(0.02, steps * 0.01), 6)
    dur_scale = round(min(1.35, 1.0 + steps * 0.15), 6)
    qw_scale = round(min(1.30, 1.0 + steps * 0.12), 6)
    return qual_bump, dur_scale, qw_scale


def _completed_elapsed(row):
    """Valid completed execution timing, preserving the legacy duration_s fallback."""
    timing = row.get('timing')
    elapsed = timing.get('execution_elapsed_s') if isinstance(timing, dict) else None
    if not (_number(elapsed, maximum=math.inf) and elapsed > 0):
        elapsed = row.get('duration_s')
    return float(elapsed) if _number(elapsed, maximum=math.inf) else None


def _runtime_samples(rows):
    completed, censored, missing_censor_n = [], [], 0
    for row in rows:
        exit_class = str(row.get('exit_class') or '')
        if fleet_metrics.is_active_clip(exit_class):
            timing = row.get('timing')
            elapsed = timing.get('censor_elapsed_s') if isinstance(timing, dict) else None
            if _number(elapsed, maximum=math.inf) and elapsed > 0:
                censored.append(float(elapsed))
            else:
                missing_censor_n += 1
        elif not exit_class.startswith('timeout') and _exit_kind(row) not in ('running', 'neutral'):
            elapsed = _completed_elapsed(row)
            if elapsed is not None:
                completed.append(elapsed)
    return completed, censored, missing_censor_n


def _runtime_evidence(rows, prior_dur, config, *, donor_rows=None, donor_source=None,
                      target_effort='', g_role=1.0, g_role_sample_count=0, g_role_arm_count=0):
    completed, censored, missing_censor_n = _runtime_samples(rows)
    donor_rows = list(donor_rows or [])
    donor_completed, donor_censored = [], []
    target_multiplier = EFFORT_DURATION.get(target_effort, 1.0)
    for row in donor_rows:
        effort_multiplier = EFFORT_DURATION.get(row.get('thinking') or '', 1.0)
        scale = target_multiplier / effort_multiplier
        exit_class = str(row.get('exit_class') or '')
        if fleet_metrics.is_active_clip(exit_class):
            timing = row.get('timing')
            elapsed = timing.get('censor_elapsed_s') if isinstance(timing, dict) else None
            if _number(elapsed, maximum=math.inf) and elapsed > 0:
                donor_censored.append(float(elapsed) * scale)
        elif not exit_class.startswith('timeout') and _exit_kind(row) not in ('running', 'neutral'):
            elapsed = _completed_elapsed(row)
            if elapsed is not None:
                donor_completed.append(elapsed * scale)
    # Gamma(shape=a, rate=b) on the exponential hazard. Exact-arm peers set a
    # leave-one-channel-out prior, not extra local completions: genuine harness
    # speed differences must eventually dominate that fixed-strength prior.
    k, alpha = PRIOR_WEIGHT, config['target_tail_probability']
    exposure = sum(completed) + sum(censored)
    empirical_prior = None
    if donor_source == 'exact_arm':
        empirical_prior = ((k * g_role * prior_dur + sum(donor_completed) + sum(donor_censored))
                           / (k + len(donor_completed)))
        donor_weight = k if donor_completed or donor_censored else 0.0
        donor_target = empirical_prior
        a = k + 1 + len(completed)
        b = k * empirical_prior + exposure
    else:
        donor_cap = 16.0 if donor_source == 'sibling' else 8.0
        donor_weight = min(donor_cap, len(donor_completed) / 4.0) if donor_completed else 0.0
        donor_target = statistics.fmean(donor_completed) if donor_completed else None
        # Bounded cross-effort censoring adds exposure, never a completion.
        donor_exposure = (donor_weight * (sum(donor_completed) + sum(donor_censored)) / len(donor_completed)
                          if donor_completed else 0.0)
        a = k + 1 + len(completed) + donor_weight
        b = k * g_role * prior_dur + exposure + donor_exposure
    model = dict(kind='gamma_exponential', a=a, b=b, completed_n=len(completed),
                 censored_n=len(censored), missing_censor_n=missing_censor_n,
                 exposure_s=exposure, extrapolated=not completed and not donor_completed)
    recommended = min(3600, max(30, int(math.ceil(b * (alpha ** (-1.0 / a) - 1.0)))))
    estimate = b / (a - 1)
    return dict(duration_model=model, est_dur_s=estimate, duration_estimate_s=estimate,
                duration_prior_s=prior_dur, duration_calibrated_prior_s=g_role * prior_dur,
                duration_empirical_prior_s=empirical_prior,
                duration_donor_source=donor_source if donor_rows else None,
                duration_donor_target_s=donor_target, duration_donor_weight=donor_weight,
                duration_donor_n=len(donor_completed), g_role=g_role,
                g_role_sample_count=g_role_sample_count, g_role_arm_count=g_role_arm_count,
                recommended_timeout_s=recommended, dur_p50_s=_median(completed), duration_n=len(completed))


def _survival(model, seconds):
    return (model['b'] / (model['b'] + max(0.0, seconds))) ** model['a']


def _derive_execution_timeout(model, recommended_timeout_s, complexity_tier=''):
    """Return the canonical (check-in, hard timeout) used by scoring and execution."""
    checkin = (min(300, max(60, int(math.ceil(recommended_timeout_s))))
               if _number(recommended_timeout_s) and recommended_timeout_s > 0 else 90)
    hard = max(checkin * 2, 180)
    model = model or {}
    if (_number(model.get('a')) and model['a'] > 0
            and _number(model.get('b')) and model['b'] > 0):
        hard = max(hard, int(math.ceil(_tail_quantile(model, HARD_TIMEOUT_TAIL))))
    hard = min(1800, max(600, hard)) if complexity_tier == 'L4' else min(1200, hard)
    return checkin, hard


def _runtime_budget(candidate, role, override, cfg=None, complexity_tier=''):
    model = candidate['duration_model']
    deadline = override.get('deadline_s') or (cfg or ROLES[role])['deadline_s']
    if override.get('timeout_s') is not None:
        budget = override['timeout_s']
    else:
        _, budget = _derive_execution_timeout(
            model, candidate['recommended_timeout_s'], complexity_tier)
    a, b = model['a'], model['b']
    occupied = (b / (a - 1)) * (1.0 - (b / (b + budget)) ** (a - 1))
    risk_budget = _survival(model, budget)
    candidate.update(effective_deadline_s=deadline, effective_timeout_s=budget, risk_budget=budget,
                     timeout_risk_at_deadline=_survival(model, deadline),
                     timeout_risk_at_budget=risk_budget, expected_occupied_s=occupied,
                     p_rank=(1.0 - risk_budget) * candidate.get('p_mean', candidate.get('p_clean', 0.0)),
                     p_safe=(1.0 - risk_budget) * candidate.get('p_lower', candidate.get('p_clean', 0.0)))


def _evidence(rows, outcomes, tier, prior_dur, prior_api, prior_clean=None, timeout_model=None, now=None,
              *, donor_rows=None, donor_source=None, target_effort='', g_role=1.0,
              g_role_sample_count=0, g_role_arm_count=0, duration_donor_rows=None, duration_donor_source=None,
              exact_local_rows=None, price_donor_rows=None, price_donor_source=None,
              sibling_quality_rows=None):
    rows = [row for row in rows if not fleet_metrics.is_observation_only(row)]
    donor_rows = [row for row in (donor_rows or []) if not fleet_metrics.is_observation_only(row)
                  and _exit_kind(row) != 'running']
    total = len(rows)
    rows = [row for row in rows if _exit_kind(row) != 'running']
    rated_labels = ('clean', 'rework', 'takeover', 'fail')
    rated = [row for row in rows if _label(row, outcomes) in rated_labels]
    unrated_rows = [row for row in rows if _label(row, outcomes) not in rated_labels]
    unrated_bad = sum(_bad_exit(row) for row in unrated_rows)
    trusted_rated_n = sum(fleet_metrics.is_quality_eligible(row, outcomes.get(row.get('run_id'))) for row in rated)
    costs = [row.get('cost_api_eq') for row in rows if _number(row.get('cost_api_eq'))]
    api = _median(costs)
    price_rows = donor_rows if price_donor_rows is None else price_donor_rows
    price_source = donor_source if price_donor_rows is None else price_donor_source
    peer_costs = [row['cost_api_eq'] for row in price_rows
                  if not fleet_metrics.is_observation_only(row) and _exit_kind(row) != 'running'
                  and _number(row.get('cost_api_eq'))]
    peer_api = _median(peer_costs)
    price_cap = 16.0 if price_source == 'sibling' else 8.0
    price_weight = (float(len(peer_costs)) if price_source == 'exact_arm'
                    else min(price_cap, len(peer_costs) / 4.0))
    workload_prior = ((PRIOR_WEIGHT * prior_api + price_weight * peer_api) / (PRIOR_WEIGHT + price_weight)
                      if peer_api is not None else prior_api)
    if price_source == 'exact_arm':
        base_api = ((PRIOR_WEIGHT * workload_prior + len(costs) * api) / (PRIOR_WEIGHT + len(costs))
                    if api is not None else workload_prior)
    else:
        base_api = ((PRIOR_WEIGHT * prior_api + price_weight * (peer_api or 0.0) + len(costs) * (api or 0.0))
                    / (PRIOR_WEIGHT + price_weight + len(costs)))
    n, rn = len(rows), len(rated)
    conv_ids = {str(r.get('parent_conv_id')).strip() for r in rows
                if isinstance(r.get('parent_conv_id'), str) and str(r.get('parent_conv_id')).strip()}
    clustered_n = sum(1 for r in rows if isinstance(r.get('parent_conv_id'), str)
                      and str(r.get('parent_conv_id')).strip())
    base_prior = max(0.35, min(0.98, prior_clean if _number(prior_clean) else TIER_PRIORS.get(tier, TIER_PRIORS[1])))
    # Execution, artifact quality, and infrastructure are strictly partitioned.
    # In particular active clips and neutral exits never become rated artifacts.
    exec_ok = sum(fleet_metrics.execution_fact(row) in ('ok', 'ok_extended') for row in rows)
    exec_fail = sum(_bad_exit(row) for row in rows)
    rated_art = [row for row in rated if fleet_metrics.is_quality_eligible(row, outcomes.get(row.get('run_id')))]
    rated_ok_art = len(rated_art)
    art_clean = sum(_label(row, outcomes) == 'clean' for row in rated_art)
    unrated_ok = sum(fleet_metrics.execution_fact(row) in ('ok', 'ok_extended') for row in unrated_rows)
    donor_rated_art = [row for row in donor_rows
                       if fleet_metrics.is_quality_eligible(row, outcomes.get(row.get('run_id')))]
    donor_clean = sum(_label(row, outcomes) == 'clean' for row in donor_rated_art)
    local_p_clean = (PRIOR_WEIGHT * base_prior + art_clean) / (PRIOR_WEIGHT + rated_ok_art)
    # Arm-level quality population: the channel's full local eligible history is
    # selected the same way whether or not exact-arm peers exist, so the first
    # peer rating never discards local ratings (no discontinuous jump). Exact-arm
    # peers then add global evidence for the same arm, each run counted once.
    # `exact_local_rows` is retained for call compatibility only.
    quality_local, seen_quality_ids = [], set()
    for row in rated_art:
        rid = row.get('run_id')
        if rid:
            if rid in seen_quality_ids:
                continue
            seen_quality_ids.add(rid)
        quality_local.append(row)
    if donor_source == 'exact_arm':
        donor_rated_art = [row for row in donor_rated_art
                           if not row.get('run_id') or row.get('run_id') not in seen_quality_ids]
        donor_clean = sum(_label(row, outcomes) == 'clean' for row in donor_rated_art)
        donor_weight = float(len(donor_rated_art))
        donor_p_clean = donor_clean / len(donor_rated_art) if donor_rated_art else None
        donor_term = donor_weight * donor_p_clean if donor_p_clean is not None else 0.0
        # Smooth transition from cross-effort sibling evidence to exact-arm peer evidence:
        # until exact-arm peers match sibling donor weight, retain residual sibling weight
        # (deduplicated by run_id) so the first exact-arm peer never causes a jump.
        if sibling_quality_rows:
            seen_with_peers = seen_quality_ids | {
                row.get('run_id') for row in donor_rated_art if row.get('run_id')}
            sib_rated = [
                row for row in sibling_quality_rows
                if not fleet_metrics.is_observation_only(row) and _exit_kind(row) != 'running'
                and fleet_metrics.is_quality_eligible(row, outcomes.get(row.get('run_id')))
                and (not row.get('run_id') or row.get('run_id') not in seen_with_peers)
            ]
            sib_rem = max(0.0, min(16.0, len(sib_rated) / 4.0) - donor_weight)
            if sib_rem > 0.0 and sib_rated:
                sib_p = sum(_label(row, outcomes) == 'clean' for row in sib_rated) / len(sib_rated)
                donor_term += sib_rem * sib_p
                donor_weight += sib_rem
                donor_p_clean = donor_term / donor_weight
    else:
        donor_cap = 16.0 if donor_source == 'sibling' else 8.0
        donor_weight = min(donor_cap, len(donor_rated_art) / 4.0) if donor_rated_art else 0.0
        donor_p_clean = donor_clean / len(donor_rated_art) if donor_rated_art else None
        donor_term = donor_weight * donor_p_clean if donor_p_clean is not None else 0.0
    n_eff = PRIOR_WEIGHT + donor_weight + len(quality_local)
    p_mean = ((PRIOR_WEIGHT * base_prior + donor_term
               + sum(_label(row, outcomes) == 'clean' for row in quality_local)) / n_eff)
    sigma_p = math.sqrt(p_mean * (1.0 - p_mean) / (n_eff + 1.0))
    p_lower = max(0.0, p_mean - 1.28 * sigma_p)
    p_exec = ((PRIOR_WEIGHT * base_prior ** 0.35 + exec_ok)
              / (PRIOR_WEIGHT + exec_ok + exec_fail))
    runtime = _runtime_evidence(
        rows, prior_dur, timeout_model or dict(prior_weight=PRIOR_WEIGHT, target_tail_probability=0.10),
        donor_rows=donor_rows if duration_donor_rows is None else duration_donor_rows,
        donor_source=donor_source if duration_donor_rows is None else duration_donor_source, target_effort=target_effort,
        g_role=g_role, g_role_sample_count=g_role_sample_count, g_role_arm_count=g_role_arm_count)
    health = fleet_metrics.evaluate_agent_health(rows, outcomes, now=now)
    health_payload = dict(health)
    health_cooldown = health_payload.pop('cooldown_hours_left')
    return dict(
        n=n, local_run_count=n, in_flight_n=total - n, rated_n=rn,
        local_rated_count=len(rated_art), trusted_rated_n=trusted_rated_n, clean_count=art_clean,
        donor_source=donor_source if donor_rows else None, donor_weight=donor_weight,
        donor_run_count=len(donor_rows), donor_rated_count=len(donor_rated_art),
        donor_p_clean=donor_p_clean, quality_n_eff=n_eff, quality_sigma_p=sigma_p,
        conv_n=len(conv_ids), unclustered_n=n - clustered_n,
        fail_or_rework_count=sum(_label(row, outcomes) in ('fail', 'rework') for row in rated_art),
        bad_rated_count=sum(_label(row, outcomes) in ('fail', 'rework', 'takeover') for row in rated_art),
        unrated_bad_count=unrated_bad, recent_n=health['exec_recent_n'],
        recent_bad=health['exec_recent_bad'], health_cooldown_hours_left=health_cooldown, **health_payload,
        active_timeout_count=sum(_exit_kind(row) == 'active_clip' for row in rows),
        hard_failure_count=exec_fail, exec_ok_count=exec_ok, unrated_ok_count=unrated_ok,
        unknown_exit_count=sum(_exit_kind(row) == 'unknown' for row in rows),
        evidence='prior' if n == 0 else ('low_n' if n < 20 else 'established'),
        clean_rate=art_clean / len(rated_art) if rated_art else None,
        api_eq_p50_usd=api, priced_n=len(costs),
        price_donor_source=price_source if peer_costs else None, price_donor_n=len(peer_costs),
        price_donor_weight=price_weight, price_empirical_prior_usd=workload_prior,
        p_mean=p_mean, p_lower=p_lower, p_rank=p_mean, p_safe=p_lower, local_p_clean=local_p_clean,
        p_clean=p_mean, p_exec=p_exec, p_artifact_clean=p_mean,
        quality_coverage=rated_ok_art / exec_ok if exec_ok else None, **runtime,
        base_api_eq_usd=base_api,
    )


def _prior_duration(profile, role, inherit_from=None):
    """Medium-effort role baseline; never reset an omitted coding role to generic seconds."""
    role_default = ROLE_DURATION_PRIORS.get(role, ROLE_DURATION_PRIORS.get(inherit_from, 90.0))
    prior = (profile or {}).get('prior_dur_s', role_default)
    if not isinstance(prior, dict):
        return float(prior)
    if role in prior:
        return float(prior[role])
    if inherit_from and inherit_from in prior:
        return float(prior[inherit_from])
    return max(float(prior.get('default', role_default)), role_default)


def _role_effort_prior(profile, role, effort, inherit_from=None):
    return _prior_duration(profile, role, inherit_from) * EFFORT_DURATION.get(effort or '', 1.0)


def _duration_calibration(rows, role, cfg, agents, profiles, reg_mod, registry):
    """Upward-only workload calibration from independent canonical-model arms."""
    by_arm = {}
    for row in rows:
        if fleet_metrics.execution_fact(row) not in ('ok', 'ok_extended'):
            continue
        elapsed = _completed_elapsed(row)
        if elapsed is None or elapsed <= 0:
            continue
        aid = row.get('agent_id')
        agent = agents.get(aid) or {}
        adapter = row.get('adapter') or (registry.get('routes', {}).get(agent.get('route'), {}) or {}).get('adapter', '')
        model = row.get('model') or agent.get('model') or ''
        arm = reg_mod.normalize_model_identity(model, adapter) if model else ''
        if not arm:
            continue
        by_arm.setdefault(arm, []).append((row, elapsed))
    if len(by_arm) < 2 or sum(len(items) for items in by_arm.values()) < 10:
        return dict(g_role=1.0, g_role_sample_count=0, g_role_arm_count=len(by_arm))
    log_ratios = []
    for arm, items in by_arm.items():
        latest = sorted(items, key=lambda item: (item[0].get('ts') or 0, str(item[0].get('run_id') or '')),
                        reverse=True)[:10]
        for row, elapsed in latest:
            profile = profiles.get(row.get('agent_id')) or {}
            d0 = _role_effort_prior(profile, role, row.get('thinking') or '', cfg.get('inherit_from'))
            if d0 > 0:
                log_ratios.append(math.log(elapsed / d0))
    if len(log_ratios) < 10 or len(by_arm) < 2:
        return dict(g_role=1.0, g_role_sample_count=0, g_role_arm_count=len(by_arm))
    g_role = min(2.5, max(1.0, math.exp(sum(log_ratios) / (len(log_ratios) + 10.0))))
    return dict(g_role=g_role, g_role_sample_count=len(log_ratios), g_role_arm_count=len(by_arm))


def _run_complexity(row, roles_cfg):
    explicit = row.get('complexity_tier')
    if explicit in fleet_metrics.ALL_COMPLEXITY_TIERS:
        return explicit
    role = normalize_role(row.get('role'))[0]
    owns_count = row.get('owns_count')
    if owns_count is None and isinstance(row.get('owns'), (list, tuple)):
        owns_count = len(row['owns'])
    return fleet_metrics.derive_complexity_tier(
        roles_cfg.get(role), role=role, specialty=row.get('specialty', ''), owns_count=owns_count)


def _load_benchmark_pack_version():
    """Missing/unreadable optional packs must not prevent ordinary routing."""
    try:
        with open(os.path.join(SCRIPT_DIR, '..', 'defaults', 'benchmark_probes.json'),
                  encoding='utf-8') as stream:
            pack = json.load(stream)
        version = pack.get('pack_version') if isinstance(pack, dict) else None
        return version if isinstance(version, str) and version else None
    except (OSError, ValueError):
        return None


def _bench_model(value):
    return value.strip().lower() if isinstance(value, str) else ''


def _bench_thinking(value):
    """Normalized arm: unresolved is 'default', never the disabled-reasoning 'none' arm."""
    effort = value.strip().lower() if isinstance(value, str) else ''
    return {'': 'default', 'off': 'none'}.get(effort, effort)


def _micro_bench_hint(hints, aid, model, thinking):
    """Exact-arm record only: no cross-effort/default fallback and no stale model alias."""
    rec = hints.get((aid, _bench_model(model), _bench_thinking(thinking)))
    if rec is None:
        return None
    resolved = _bench_model(rec.get('model_resolved'))
    return None if resolved and resolved != _bench_model(model) else rec


def _micro_bench_score(hints, aid, model, thinking, tier):
    """Measured score for one tier; a timed-out tier is unmeasured, whatever its score says."""
    rec = _micro_bench_hint(hints, aid, model, thinking)
    if rec is None or tier in (rec.get('timed_out_tiers') or []):
        return None
    return rec['scores_by_tier'].get(tier)


def _valid_micro_bench(rec):
    """Strict reader-side twin of the benchmark writer's micro_bench schema."""
    tiers = fleet_metrics.ALL_COMPLEXITY_TIERS

    def text(value):
        return isinstance(value, str) and bool(value.strip())

    def tier_floats(value, upper):
        return (isinstance(value, dict) and set(value) <= set(tiers)
                and all(type(v) is float and math.isfinite(v) and 0.0 <= v <= upper
                        for v in value.values()))

    if not isinstance(rec, dict) or rec.get('ev') != 'micro_bench':
        return False
    keys = set(rec)
    if not MICRO_REQUIRED_KEYS <= keys or keys - MICRO_REQUIRED_KEYS - MICRO_OPTIONAL_KEYS:
        return False
    roles, passed, total = rec['recommended_role_tiers'], rec['passed'], rec['total']
    if not (all(text(rec[key]) for key in ('agent_id', 'model', 'thinking', 'pack_version'))
            and type(rec['ts']) is float and math.isfinite(rec['ts'])
            and rec['max_tier'] in tiers
            and isinstance(roles, dict) and set(roles) <= set(ROLES)
            and all(v is None or (type(v) is int and 1 <= v <= 4) for v in roles.values())
            and rec['scores_by_tier'] and tier_floats(rec['scores_by_tier'], 1.0)
            and tier_floats(rec['latency_s'], math.inf)
            and type(passed) is int and type(total) is int and 0 <= passed <= total and total > 0
            and type(rec['prior_weight']) is float and rec['prior_weight'] == MICRO_BENCH_PRIOR_WEIGHT
            and rec['status'] == MICRO_BENCH_STATUS):
        return False
    # Optional fields: absent is fine, present must be well typed.
    timed_out, run_ids = rec.get('timed_out_tiers', []), rec.get('run_ids', {})
    timeout_s, cost = rec.get('timeout_s'), rec.get('cost_api_eq')
    try:
        return (all(rec.get(key) is None or text(rec[key]) for key in ('model_resolved', 'adapter'))
                and (timeout_s is None or (_finite_number(timeout_s) and timeout_s > 0))
                and isinstance(timed_out, list) and all(t in tiers for t in timed_out)
                and isinstance(run_ids, dict) and set(run_ids) <= set(tiers)
                and all(text(v) for v in run_ids.values())
                and (cost is None or (_finite_number(cost) and cost >= 0)))
    except OverflowError:  # JSON integers beyond float range
        return False


def _load_micro_bench_hints(budget_mod, pack_version=None):
    """One lock-safe read; newest schema-valid record per model and exact arm.

    Match known pack versions exactly. A corrupt line cannot erase good records.
    external_hint / external_ref rows are display-only and never reach routing.
    Use the writer's advisory lock; contention or unsafe paths fail open to no hint.
    """
    try:
        budget_dir_fn = getattr(budget_mod, '_budget_dir', None)
        if not callable(budget_dir_fn):
            return {}
        budget_dir = budget_dir_fn()
        if not isinstance(budget_dir, str) or not budget_dir:
            return {}
        path = os.path.join(budget_dir, 'benchmarks.jsonl')
        if os.path.islink(path) or not os.path.isfile(path):
            return {}
        lock_path = os.path.join(budget_dir, '.benchmarks.lock')
        if os.path.islink(lock_path):
            return {}
        lock_fd = fleet_compat.open_regular_nofollow(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            try:
                fd = fleet_compat.open_regular_nofollow(path)
                with os.fdopen(fd, encoding='utf-8', errors='replace') as stream:
                    raw_lines = stream.readlines()
            finally:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)
        hints, orders = {}, {}
        for idx, line in enumerate(raw_lines):
            try:
                rec = json.loads(line)
            except (ValueError, RecursionError):
                continue
            if not _valid_micro_bench(rec):
                continue
            if pack_version is not None and rec['pack_version'] != pack_version:
                continue
            key = (rec['agent_id'], _bench_model(rec['model']), _bench_thinking(rec['thinking']))
            order = (rec['ts'], idx)
            if key not in orders or order >= orders[key]:
                hints[key], orders[key] = rec, order
        return hints
    except (OSError, ValueError):
        return {}


def _exact_arm_index(grouped, registry, roles_cfg):
    """Explicit model + actual effort + action + complexity, partitioned by channel."""
    arms, seen = {}, set()
    for (aid, effort, role, model), rows in grouped.items():
        if not model:
            continue
        agent = registry.get('agents', {}).get(aid) or {}
        adapter = (registry.get('routes', {}).get(agent.get('route'), {}) or {}).get('adapter', '')
        for row in rows:
            rid = row.get('run_id')
            if rid:
                if rid in seen:
                    continue
                seen.add(rid)
            key = (model, effort, role, _run_complexity(row, roles_cfg))
            channel = (aid, row.get('adapter') or adapter)
            arms.setdefault(key, {}).setdefault(channel, []).append(row)
    return arms


def _candidate_evidence_rows(grouped, aid, thinking, role, model_identity, agents, reg_mod, registry,
                             *, dimension=None, outcomes=None, exact_arms=None, complexity_tier=''):
    """Choose one evidence tier per dimension; health always receives local rows only."""
    def applicable(row):
        if dimension == 'quality':
            return fleet_metrics.is_quality_eligible(row, (outcomes or {}).get(row.get('run_id')))
        if dimension == 'duration':
            completed, censored, _ = _runtime_samples([row])
            return bool(completed or censored)
        if dimension == 'price':
            return _exit_kind(row) != 'running' and _number(row.get('cost_api_eq'))
        return _exit_kind(row) != 'running'
    if model_identity:
        local = (grouped.get((aid, thinking, role, model_identity), [])
                 + grouped.get((aid, thinking, role, ''), []))
    else:
        local = [row for (row_aid, effort, action, _), bucket in grouped.items()
                 if (row_aid, effort, action) == (aid, thinking, role) for row in bucket]
    agent = agents.get(aid) or {}
    adapter = (registry.get('routes', {}).get(agent.get('route'), {}) or {}).get('adapter', '')
    local = [row for row in local if not adapter or not row.get('adapter') or row['adapter'] == adapter]
    if model_identity:
        if exact_arms is None:
            exact_arms = _exact_arm_index(grouped, registry, ROLES)
        level = complexity_tier or fleet_metrics.derive_complexity_tier(ROLES.get(role), role=role)
        arm = exact_arms.get((model_identity, thinking, role, level), {})
        peers = [row for channel, bucket in arm.items() if channel != (aid, adapter)
                 for row in bucket if applicable(row)]
        if peers:
            return local, peers, 'exact_arm'
    sibling = []
    for (row_aid, effort, action, row_model), bucket in grouped.items():
        if row_aid != aid or effort == thinking or action != role:
            continue
        if not model_identity or row_model in ('', model_identity):
            sibling.extend(row for row in bucket if applicable(row)
                           and (not adapter or not row.get('adapter') or row['adapter'] == adapter))
    if sibling:
        return local, sibling, 'sibling'
    if not model_identity:
        return local, [], None
    canonical = []
    for (row_aid, effort, action, row_model), bucket in grouped.items():
        if row_aid == aid or action != role or effort == thinking:
            continue
        if row_model == model_identity:
            match = True
        elif row_model == '':
            agent = agents.get(row_aid) or {}
            adapter = (registry.get('routes', {}).get(agent.get('route'), {}) or {}).get('adapter', '')
            match = bool(agent.get('model')) and reg_mod.normalize_model_identity(
                agent.get('model'), adapter) == model_identity
        else:
            match = False
        if match:
            canonical.extend(row for row in bucket if applicable(row))
    return local, canonical, 'canonical_model' if canonical else None


def _tail_quantile(model, tail):
    """Predictive Lomax quantile: seconds after which only `tail` of runs are still going."""
    return model['b'] * (tail ** (-1.0 / model['a']) - 1.0)


def _normalize_gate_rule(gate_pool_or_rule):
    """Accept a legacy 3-tuple, a 4-tuple, or an only/exclude rule dictionary."""
    if gate_pool_or_rule is None:
        return None
    scope, agents, expiry, mode = 'global', None, None, 'only'
    if isinstance(gate_pool_or_rule, dict):
        scope = gate_pool_or_rule.get('scope', 'global')
        agents = gate_pool_or_rule.get('agents')
        expiry = gate_pool_or_rule.get('expires_at')
        mode = gate_pool_or_rule.get('mode', 'only')
    elif isinstance(gate_pool_or_rule, (tuple, list)) and len(gate_pool_or_rule) in (3, 4):
        scope, agents, expiry = gate_pool_or_rule[:3]
        if len(gate_pool_or_rule) == 4:
            mode = gate_pool_or_rule[3]
    else:
        return None
    if not isinstance(agents, (tuple, list)):
        return None
    agents = list(dict.fromkeys(str(agent).strip().lower() for agent in agents if str(agent).strip()))
    if not agents or (expiry is not None and not _number(expiry)):
        return None
    return dict(scope=str(scope or 'global'), mode='exclude' if mode == 'exclude' else 'only',
                agents=agents, expires_at=float(expiry) if expiry is not None else None)


def _seed_pacing_helper(budget_mod):
    """Reuse the caller's already loaded budget module instead of importing a second copy."""
    global _BUDGET_HELPER_CACHE
    if _BUDGET_HELPER_CACHE is None and all(callable(getattr(budget_mod, name, None)) for name in (
            'weekly_pacing', 'all_focus_pools_cooled')):
        _BUDGET_HELPER_CACHE = budget_mod


def _pacing_math():
    """Shared pacing functions; there is no second copy of the policy to fall back to."""
    helper = _budget_helper()
    if helper is None or not callable(getattr(helper, 'weekly_pacing', None)):
        raise RuntimeError('agent-budget.py pacing helpers are unavailable')
    return helper


def _pool_overlay(pool, pools, focus, simulate, reg_mod, now):
    """Quota economics for one candidate pool, priced on reservation-adjusted balances.

    The weekly curve, 5h blend and reset bucket come from agent-budget.py: classified records
    already carry lambda_wk; bare records are priced here with the same functions. Opportunity,
    guard and lambda stay independent outputs.
    """
    pacing = _pacing_math()
    own = pools.get(pool) or {}
    primary = pools.get(own.get('shared_account_with')) or own
    related = [own, primary] + [pools.get(alias) or {}
                                for rec in (own, primary) for alias in rec.get('shared_aliases') or []]
    canonical_id = own.get('canonical_pool_id')
    if canonical_id:
        related += [rec for rec in pools.values() if isinstance(rec, dict)
                    and rec.get('canonical_pool_id') == canonical_id and all(rec is not seen for seen in related)]

    def effective(rec, key, reserved_key, reported):
        if key in rec:
            return rec[key] if _finite_number(rec[key]) else None
        if not _finite_number(rec.get(reported)):
            return None
        return max(0.0, rec[reported] - (rec[reserved_key] if _finite_number(rec.get(reserved_key)) else 0.0))

    def horizon_discount(hrs):
        """Price of quota a saved credit, announced reset or manual focus asks to spend first."""
        return round(0.02 + 0.23 * min(1.0, max(0.0, (hrs - 12.0) / 60.0)), 4) if _number(hrs) else 0.05

    eff_wk = effective(primary, 'weekly_eff_rem_pct', 'reserved_wk_pct', 'weekly_rem_pct')
    cooldowns = [rec for rec in related if rec.get('state') == 'COOLDOWN']
    state = 'COOLDOWN' if cooldowns else primary.get('state', 'NORMAL')
    rule = _normalize_gate_rule(focus)
    agents = rule['agents'] if rule else []
    rule_mode = rule['mode'] if rule else 'only'
    in_list = bool(rule and (pool in agents or reg_mod.pool_to_gate_backend(pool) in agents))
    if rule_mode == 'exclude':
        # Deny lists never turn the complement into a burn-first allowlist.
        focused = False
        focus_allowed = not in_list
        # Deny lists stay hard gates even in --no-burn simulation.
        focus_excluded = bool(in_list)
    else:
        focused = bool(rule and in_list)
        focus_allowed = bool(rule is None or focused)
        focus_excluded = bool(rule is not None and not focused and not simulate)
    h5_rem = eff_h5 = None
    has_h5 = scoped_h5 = False
    for rec in related:
        h5_resets = rec.get('window_5h_resets_at')
        # Each shared record's headroom/guard expires with its own 5h window.
        if _number(h5_resets) and h5_resets <= now:
            continue
        rem = rec.get('window_5h_rem_pct')
        if _number(rem):
            h5_rem = min(h5_rem, rem) if h5_rem is not None else rem
        eff = effective(rec, 'window_5h_eff_rem_pct', 'reserved_h5_pct', 'window_5h_rem_pct')
        if eff is not None:
            eff_h5 = min(eff_h5, eff) if eff_h5 is not None else eff
        has_h5 = bool(has_h5 or eff is not None or _number(h5_resets)
                      or rec.get('window_5h_status') == 'awaiting_update')
        conserving = rec.get('state') == 'CONSERVE' or (rec is primary and state == 'CONSERVE')
        scoped_h5 = scoped_h5 or (conserving and rec.get('conserve_scope') in ('5h', 'both'))
    blend, h5_guard = pacing.five_hour_blend(has_h5, eff_h5)
    if scoped_h5 and blend < 1.0:
        blend, h5_guard = 1.0, 'CONSERVE'
    burst_guarded = blend > 0.0
    if state != 'COOLDOWN' and any(value is not None and value <= pacing.HARD_FLOOR_PCT for value in (eff_wk, eff_h5)):
        state = 'COOLDOWN'
    credits_count = max((int(rec.get('reset_credits_count') or 0)
                         for rec in related if not isinstance(rec.get('reset_credits_count'), bool)), default=0)
    credit_ends = [rec.get('reset_credits_soonest') for rec in related
                   if _number(rec.get('reset_credits_soonest')) and rec['reset_credits_soonest'] > now]
    credit_hrs = (min(credit_ends) - now) / 3600 if credit_ends else None
    has_expiring_credit = credits_count > 0 and _number(credit_hrs) and credit_hrs <= 72.0
    extra_hrs = None
    has_announced_reset = False
    for rec in related:
        reset_at = rec.get('extra_reset_at')
        if reset_at is not None:
            # Absolute timestamps supersede cached hours and expire all metadata.
            if not _finite_number(reset_at) or reset_at <= now:
                continue
            hrs = (reset_at - now) / 3600
        else:
            hrs = rec.get('extra_reset_hours_left')
        has_announced_reset = has_announced_reset or bool(rec.get('announced_reset'))
        if _number(hrs, maximum=math.inf) and hrs > 0:
            extra_hrs = min(extra_hrs, hrs) if extra_hrs is not None else hrs
    has_announced_reset = bool(has_announced_reset or (_number(extra_hrs) and extra_hrs <= 72.0))
    wk_resets = primary.get('weekly_resets_at')
    wk_hrs = primary.get('weekly_hours_left')
    if not _number(wk_hrs):
        wk_hrs = (wk_resets - now) / 3600 if _number(wk_resets) and wk_resets > now else None
    pool_window_fn = getattr(pacing, '_pool_window_hours', None)
    win_h = pool_window_fn(primary) if callable(pool_window_fn) else pacing.WEEKLY_WINDOW_HOURS
    weekly = pacing.weekly_pacing(eff_wk, wk_hrs, fresh=primary.get('conf') not in ('low', 'none'),
                                  window_hours=win_h)
    if _finite_number(primary.get('lambda_wk')):
        # The classifier also knows saved-credit and family-redundancy relief.
        weekly.update(lambda_wk=float(primary['lambda_wk']),
                      weekly_opportunity=primary.get('weekly_opportunity') or weekly['weekly_opportunity'])
    lambda_wk, opportunity = weekly['lambda_wk'], weekly['weekly_opportunity']
    if state == 'CONSERVE' and primary.get('conserve_scope') != '5h':
        lambda_wk = max(lambda_wk, pacing.CONSERVE_LAMBDA)
    burnable = eff_wk is None or eff_wk >= pacing.NO_BURN_FLOOR_PCT
    horizon_burn = (has_expiring_credit or has_announced_reset) and burnable
    focus_burn = focused and burnable
    burn_candidate = state != 'COOLDOWN' and (opportunity == 'EXPIRING_SURPLUS' or horizon_burn or focus_burn)
    burn_reason = ('focus_pool' if focused else 'expiring_credit' if has_expiring_credit else
                   'announced_reset' if has_announced_reset and _number(extra_hrs)
                   and (not _number(wk_hrs) or extra_hrs <= wk_hrs) else 'expiring_surplus')
    burn_horizons = [hrs for hrs in (wk_hrs, credit_hrs if has_expiring_credit else None,
                                    extra_hrs if has_announced_reset else None)
                     if _number(hrs) and hrs > 0]
    burn_hrs = min(burn_horizons) if burn_horizons else None
    net_surplus = primary.get('net_surplus_pct')
    if not _finite_number(net_surplus):
        net_surplus = own.get('net_surplus_pct')
    # Neutral price: keeps deficits and the 5h guard, drops every burn discount.
    horizon_hrs = [hrs for hrs, active in ((credit_hrs, has_expiring_credit), (extra_hrs, has_announced_reset))
                   if active and _number(hrs) and hrs > 0]
    lambda_normal = pacing.blend_pool_lambda(max(1.0, lambda_wk), blend, h5_guard)
    if state == 'COOLDOWN':
        lambda_burn = lambda_normal
    elif focus_burn:
        lambda_burn = horizon_discount(burn_hrs)  # manual focus deliberately overrides the 5h guard
    else:
        # The guard blends the discount away continuously; it never switches it off at 50%.
        lambda_burn = pacing.blend_pool_lambda(
            min(lambda_wk, horizon_discount(min(horizon_hrs, default=None))) if horizon_burn else lambda_wk,
            blend, h5_guard)
    burn_requested = bool(burn_candidate and lambda_burn < 1.0)
    surplus_urgency = (round(min(1.0, max(0.0, (1.0 - lambda_wk) / 0.95)), 4)
                       if burn_requested and burn_reason == 'expiring_surplus' else None)
    burn = bool(not simulate and burn_requested)
    pool_lambda = max(1.0, lambda_normal) if simulate else lambda_burn
    lam = pool_lambda
    if not burn:
        burn_reason = None
    remaining = []
    for rec in cooldowns:
        until = rec.get('cooldown_until')
        ends = [until] if _number(until) and until > now else [rec.get('window_5h_resets_at'), rec.get('weekly_resets_at')]
        remaining.extend((end - now) / 3600 for end in ends if _number(end) and end > now)
    return dict(pool_state=state, pool_telemetry_known=bool(own), lambda_pool=round(lam, 6), is_burn=burn,
                lambda_normal=round(lambda_normal, 6), lambda_burn=round(lambda_burn, 6), burn_requested=burn_requested,
                focus_allowed=focus_allowed, burn_reason=burn_reason,
                burn_hours_left=round(burn_hrs, 2) if _number(burn_hrs) else None,
                burst_guarded=burst_guarded,
                window_5h_rem_pct=round(h5_rem, 1) if _number(h5_rem) else None,
                reset_credits_count=credits_count,
                credit_hours_left=round(credit_hrs, 2) if _number(credit_hrs) else None,
                weekly_hours_left=round(wk_hrs, 2) if _number(wk_hrs) else None,
                net_surplus_pct=round(float(net_surplus), 2) if _finite_number(net_surplus) else None,
                extra_reset_hours_left=round(extra_hrs, 2) if _number(extra_hrs) else None,
                surplus_urgency=surplus_urgency,
                cooldown_hours_left=min(remaining) if remaining else None,
                focus_excluded=focus_excluded,
                canonical_pool_id=canonical_id or own.get('shared_account_with') or pool,
                lambda_wk=round(lambda_wk, 6), pool_lambda=round(pool_lambda, 6),
                weekly_opportunity=opportunity, five_hour_guard=h5_guard, five_hour_blend=round(blend, 6),
                h_start_hours=weekly['h_start_hours'],
                reset_bucket=pacing.reset_bucket(pool_lambda, blend, wk_hrs, eff_wk, window_hours=win_h),
                linear_net_surplus_pct=(round(weekly['linear_net_surplus_pct'], 2)
                                        if weekly['linear_net_surplus_pct'] is not None else None),
                weekly_eff_rem_pct=round(eff_wk, 2) if eff_wk is not None else None,
                window_5h_eff_rem_pct=round(eff_h5, 2) if eff_h5 is not None else None,
                in_flight_pool_count=max((int(rec.get('in_flight_pool_count') or 0) for rec in related), default=0))


def _base_cost(candidate, role, base_quota, use_normal_lambda=False, cfg=None):
    api_key = candidate['billing_mode'] == 'api_key'
    cash = candidate['direct_api_usd'] if api_key else 0.0
    lam = (candidate['lambda_normal'] if use_normal_lambda
           else candidate.get('applied_lambda', candidate.get('lambda_pool', 1.0)))
    sub_unit = (candidate['sub_amortized_usd'] if candidate['pricing_source'] == 'subscription_plan'
                else base_quota * candidate['qw'])
    quota = 0.0 if api_key else sub_unit * lam
    return cash + quota + candidate['expected_occupied_s'] / 60 * (cfg or ROLES[role])['wait_usd_per_min']


def _apply_burn_eligibility(candidate, level):
    """Conservative confidence gates only the subscription discount, never candidacy."""
    p_safe = float(candidate.get('p_safe', 0.0) or 0.0)
    pool_lambda = candidate.get('pool_lambda', candidate.get('lambda_pool', 1.0))
    pool_lambda = float(pool_lambda if _finite_number(pool_lambda) else 1.0)
    if candidate.get('degraded'):
        reason = 'degraded'
    elif candidate.get('recovery_probe'):
        reason = 'recovery_probe'
    elif p_safe < BURN_MIN[level] - 1e-12:
        reason = f'p_safe_below_{level}_{BURN_MIN[level]:.2f}'
    else:
        reason = None
    burn_ok = reason is None
    applied_lambda = pool_lambda if burn_ok else max(1.0, pool_lambda)
    candidate.update(p_safe=p_safe, pool_lambda=pool_lambda, burn_eligible=burn_ok,
                     burn_ineligible_reason=reason, applied_lambda=applied_lambda,
                     trial_credit=0.0, is_trial=False)
    return applied_lambda


def _score(candidate, role, trial, escalation_base_cost, base_quota, cfg=None):
    """Authoritative risk-adjusted EC plus diagnostic Loss for one eligible pair."""
    cfg = cfg or ROLES[role]
    level = candidate.get('complexity_tier') or ('L%d' % min(4, max(1, candidate.get('effective_min_tier', cfg['min_tier']))))
    if level not in QUALITY_DELTA:
        level = 'L2'
    if role == 'review':
        effective = max(1.0, candidate.get('lambda_normal', candidate.get('pool_lambda', 1.0)))
        candidate.update(pool_lambda=effective, lambda_pool=effective, is_burn=False, burn_requested=False)
    lam = _apply_burn_eligibility(candidate, level)
    risk_budget = min(1.0, max(0.0, float(candidate['timeout_risk_at_budget'])))
    # Predictive p_rank already incorporates timeout risk, without a confidence penalty.
    # Clamp only malformed external inputs so
    # the three modeled outcomes remain a strict, mutually exclusive partition.
    p_rank = min(1.0 - risk_budget, max(0.0, float(candidate.get('p_rank', 0.0))))
    candidate['p_rank'] = p_rank
    p_bad = max(0.0, (1.0 - risk_budget) - p_rank)
    occupied = candidate['expected_occupied_s']
    api_key = candidate['billing_mode'] == 'api_key'
    cash = candidate['direct_api_usd'] if api_key else 0.0
    sub_unit = (candidate['sub_amortized_usd'] if candidate['pricing_source'] == 'subscription_plan'
                else base_quota * candidate['qw'])
    degraded = bool(candidate.get('degraded'))
    bad_outcome = cfg.get('bad_outcome_usd') or 0.0
    multiplier = BAD_OUTCOME_MULTIPLIER[level]
    # Rescue and takeover are conditional components of the SAME bad-artifact event.
    # Their sum is multiplied by P_bad exactly once; timeout has its own disjoint mass.
    rework_conditional = (escalation_base_cost + bad_outcome) * (1.5 if degraded else 1.0)
    takeover_conditional = 0.45 * (1.0 - float(candidate.get('p_artifact_clean', candidate.get('p_clean', 0.0)))) ** 2
    timeout_conditional = escalation_base_cost + bad_outcome * 0.5
    ec = dict(quota=0.0 if api_key else sub_unit * lam, cash=cash,
              wait=(occupied / 60) * cfg['wait_usd_per_min'],
              rework=p_bad * multiplier * rework_conditional,
              timeout=risk_budget * timeout_conditional,
              takeover=p_bad * multiplier * takeover_conditional,
              trial_credit=0.0)
    ec['unsubsidized_total'] = sum(v for k, v in ec.items() if k != 'trial_credit')
    ec['rank_total'] = ec['unsubsidized_total']
    ec['total'] = max(0.01, ec['rank_total'])
    ec['basis'] = {'effective': {key: ec[key] for key in ('quota', 'cash', 'total', 'rank_total')}}
    for basis, unit in (('sub_cash', cash if api_key else sub_unit), ('api_list', candidate['direct_api_usd'])):
        rt = unit + ec['wait'] + ec['rework'] + ec['timeout'] + ec['takeover']
        ec['basis'][basis] = dict(quota=0.0, cash=unit, total=max(0.01, rt), rank_total=rt)
    burn_credit = 0.0 if api_key else sub_unit * max(0.0, 1.0 - lam)
    deadline = candidate['effective_deadline_s']
    budget_s = candidate['effective_timeout_s']
    horizon = min(deadline, budget_s)
    # p_rank = p_mean * F(B) already includes budget survival F(B) = 1 - S(B).
    # P(clean by D) = p_mean * F(min(D, B)) = p_rank * F(min(D, B)) / F(B): never
    # discount F(B) twice, so D >= B yields exactly p_rank.
    if deadline >= budget_s:
        by_deadline = p_rank
    else:
        f_budget = 1.0 - risk_budget
        f_horizon = 1.0 - _survival(candidate['duration_model'], horizon)
        by_deadline = (p_rank * min(1.0, max(0.0, f_horizon / f_budget))) if f_budget > 0.0 else 0.0
    weight = 45.0 if int(candidate.get('effective_min_tier', cfg['min_tier'])) >= 3 else 28.0
    ratio = sub_unit / max(0.01, base_quota)
    x = 6.5 * ratio * lam
    quota_loss = x if x <= 25.0 else 25.0 + 6.5 * math.log1p((x - 25.0) / 6.5)
    loss = dict(quality=weight * p_bad, timeout=45.0 * risk_budget,
                time=min(30.0, 14.0 * occupied / deadline), cash=min(20.0, cash * 25.0),
                quota=0.0 if api_key else quota_loss, trial_credit=0.0)
    loss['unsubsidized_total'] = sum(v for k, v in loss.items() if k != 'trial_credit')
    loss['rank_total'] = loss['unsubsidized_total']
    loss['total'] = max(0.5, loss['rank_total'])
    candidate.update(
        ec=ec, loss=loss, diagnostic_loss=loss['rank_total'], expected_cost=ec['unsubsidized_total'],
        p_clean_by_D=by_deadline, escalation_target_base_cost=escalation_base_cost,
        outcome_probabilities={'clean': p_rank, 'bad_artifact': p_bad, 'timeout': risk_budget},
        bad_outcome_recovery_usd=rework_conditional + takeover_conditional,
        timeout_recovery_usd=timeout_conditional, burn_credit=burn_credit,
        ec_quota=ec['quota'], ec_cash=ec['cash'], ec_wait=ec['wait'],
        ec_rework=ec['rework'], ec_takeover=ec['takeover'], ec_timeout=ec['timeout'],
    )


def _candidate_ec_value(candidate):
    value = candidate.get('expected_cost')
    if _finite_number(value):
        return float(value)
    value = candidate.get('ec', 0.0)
    if isinstance(value, dict):
        value = value.get('unsubsidized_total', value.get('rank_total', value.get('total', 0.0)))
    return float(value) if _finite_number(value) else 0.0


def _candidate_loss_value(candidate):
    value = candidate.get('diagnostic_loss')
    if _finite_number(value):
        return float(value)
    value = candidate.get('loss', 0.0)
    if isinstance(value, dict):
        value = value.get('rank_total', value.get('unsubsidized_total', value.get('total', 0.0)))
    return float(value) if _finite_number(value) else 0.0


def _json_normalized(value):
    """Convert decision evidence into a deterministic, strict-JSON-compatible form."""
    if isinstance(value, dict):
        # Missing and explicit-null evidence have the same unknown semantics; omit
        # both from snapshot hashes so cosmetic serialization changes cannot fork IDs.
        return {str(k): _json_normalized(value[k]) for k in sorted(value, key=lambda item: str(item))
                if value[k] is not None}
    if isinstance(value, (list, tuple)):
        return [_json_normalized(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return sorted((_json_normalized(item) for item in value), key=lambda item: repr(item))
    if isinstance(value, float) and not math.isfinite(value):
        return repr(value)
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return repr(value)


def _decision_hash(material):
    payload = json.dumps(_json_normalized(material), sort_keys=True, separators=(',', ':'),
                         ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()


def decide(request, candidates, *, policy=None, policy_version=POLICY_VERSION, snapshot=None,
           gated_out=None, scoring=None):
    """Return the single canonical qualification and economic-dispatch Decision.

    ``request`` is a normalized role/complexity request. ``candidates`` are hard-gate
    enriched pairs; ``scoring`` optionally supplies the production _score_candidates
    inputs. Pure callers may instead pass pre-scored candidates. No caller needs to
    re-sort the returned candidates: the winner is always ordered_candidates[0].
    """
    if not isinstance(request, dict):
        raise ValueError('decision request must be an object')
    role = normalize_role(request.get('role'))[0]
    cfg = request.get('cfg') or (scoring or {}).get('cfg') or ROLES.get(role)
    if cfg is None:
        raise ValueError(f'unknown decision role: {role}')
    effective_min_tier = int(request.get('effective_min_tier', cfg['min_tier']))
    level = request.get('complexity_tier') or request.get('level')
    if level not in QUALITY_DELTA:
        level = 'L4' if effective_min_tier >= 4 else 'L3' if effective_min_tier >= 3 else (
            'L2' if effective_min_tier >= 2 else 'L1')
    normalized_request = {key: _json_normalized(value) for key, value in request.items()
                          if key != 'cfg' and not key.startswith('_')}
    normalized_request.update(role=role, complexity_tier=level, effective_min_tier=effective_min_tier)

    work = copy.deepcopy(list(candidates or []))
    excluded = {}
    gated = copy.deepcopy(list(gated_out or []))
    for item in gated:
        pid = item.get('pair_id') or str(item.get('agent_id', ''))
        excluded[pid] = item.get('reason') or (item.get('reasons') or ['hard_eligibility'])[0]
    eligible = []
    for candidate in work:
        candidate.setdefault('pair_id', f"{candidate.get('agent_id', '')}:{candidate.get('thinking', '')}")
        candidate.update(is_trial=False, trial_credit=0.0)
        candidate['complexity_tier'] = level
        candidate['effective_min_tier'] = effective_min_tier
        candidate.setdefault('estimated_window_usage', estimate_window_usage(candidate))
        if request.get('timeout_budget_s') is not None:
            budget = request['timeout_budget_s']
            if not _finite_number(budget) or budget <= 0:
                raise ValueError('timeout_budget_s must be positive and finite')
            _runtime_budget(candidate, role, {'timeout_s': budget}, cfg)
        if request.get('simulate_no_burn') or role == 'review':
            effective = max(1.0, candidate.get('lambda_normal', candidate.get('pool_lambda', 1.0)))
            candidate.update(pool_lambda=effective, lambda_pool=effective, is_burn=False, burn_requested=False)
        reason = None
        tier = candidate.get('tier')
        required_caps = list(cfg.get('requires') or []) + list(request.get('specialty_requires') or [])
        missing_cap = next((cap for cap in required_caps
                            if (candidate.get('capabilities') or {}).get(cap) is not True), None) \
            if 'capabilities' in candidate else None
        if isinstance(tier, int) and not isinstance(tier, bool) and tier < effective_min_tier:
            reason = 'tier'
        elif missing_cap:
            reason = 'cap:' + missing_cap
        elif candidate.get('denied') or candidate.get('authorized') is False:
            reason = 'denied'
        elif candidate.get('time_window_blocked'):
            reason = 'time_window'
        elif candidate.get('pool_state') == 'COOLDOWN' or candidate.get('cooldown_hours_left'):
            reason = 'cooldown'
        elif candidate.get('focus_excluded'):
            reason = 'focus_pool'
        elif candidate.get('capability_failure') or candidate.get('tier_failure'):
            reason = candidate.get('capability_failure') and 'capability' or 'tier'
        elif candidate.get('recovery_probe_active'):
            reason = 'recovery_probe_active'
        elif candidate.get('degraded') and not candidate.get('recovery_probe'):
            reason = 'degraded'
        elif candidate.get('hard_eligible') is False or candidate.get('eligible') is False:
            reason = candidate.get('exclusion_reason') or 'hard_eligibility'
        if reason:
            candidate.update(qualification_status='excluded', exclusion_reason=reason)
            excluded[candidate['pair_id']] = reason
            gated.append(dict(candidate, reason=reason, reasons=[reason]))
        else:
            eligible.append(candidate)

    # The relative anchor is deliberately independent of economics and conservation.
    healthy = [c for c in eligible if not c.get('conserve') and not c.get('degraded')
               and not c.get('recovery_probe')]
    anchors = healthy or eligible
    reference = max((float(c.get('p_safe', 0.0) or 0.0) for c in anchors), default=0.0)
    delta = QUALITY_DELTA[level]
    requested_prior = TIER_PRIORS[effective_min_tier]
    qualified = []
    for candidate in eligible:
        _apply_burn_eligibility(candidate, level)
        p_rank = float(candidate.get('p_rank', 0.0))
        # Prior-only models compete against the requested tier, not an incumbent's
        # accumulated confidence. Real local/donor evidence smoothly removes this ceiling.
        prior_share = PRIOR_WEIGHT / max(PRIOR_WEIGHT, candidate.get('quality_n_eff', PRIOR_WEIGHT))
        admission_reference = reference - prior_share * max(0.0, reference - requested_prior)
        qualifies = delta is None or p_rank >= admission_reference - delta - 1e-12
        candidate.update(quality_reference=reference, quality_admission_reference=admission_reference, quality_delta=delta,
                         qualification_status='qualified' if qualifies else 'excluded',
                         exclusion_reason=None if qualifies else 'quality_envelope')
        if qualifies:
            qualified.append(candidate)
        else:
            excluded[candidate['pair_id']] = 'quality_envelope'
            gated.append(dict(candidate, reason='quality_envelope', reasons=['quality_envelope']))

    if scoring is not None and eligible:
        _score_candidates(eligible, role, scoring['trial'], scoring['profiles'], scoring['override'],
                          scoring['base_quota'], scoring.get('cfg') or cfg)
    else:
        for candidate in eligible:
            _apply_burn_eligibility(candidate, level)
            ec_value = _candidate_ec_value(candidate)
            loss_value = _candidate_loss_value(candidate)
            if not isinstance(candidate.get('ec'), dict):
                candidate['ec'] = dict(quota=0.0, cash=0.0, wait=0.0, rework=0.0,
                                       timeout=0.0, takeover=0.0, trial_credit=0.0,
                                       unsubsidized_total=ec_value, rank_total=ec_value, total=max(0.01, ec_value))
            if not isinstance(candidate.get('loss'), dict):
                candidate['loss'] = dict(quality=0.0, timeout=0.0, time=0.0, cash=0.0,
                                         quota=0.0, trial_credit=0.0, unsubsidized_total=loss_value,
                                         rank_total=loss_value, total=max(0.5, loss_value))
            candidate.update(expected_cost=ec_value, diagnostic_loss=loss_value, trial_credit=0.0,
                             burn_credit=float(candidate.get('burn_credit', 0.0) or 0.0))

    prefer_authority = bool(request.get('prefer_authority'))
    authority_active = prefer_authority and any(c.get('authority_match') for c in qualified)
    leading = [c for c in qualified if not authority_active or c.get('authority_match')]
    best_ec = min((_candidate_ec_value(c) for c in leading), default=0.0)
    band = min(0.05 * abs(best_ec), 0.03) if best_ec > 0 else 0.0
    efforts = sorted({str(c.get('thinking', '')) for c in qualified},
                     key=lambda effort: (EFFORT_ORDER.index(effort) if effort in EFFORT_ORDER else len(EFFORT_ORDER), effort))
    effort_index = {effort: index for index, effort in enumerate(efforts)}

    def sort_key(candidate):
        auth_rank = 0 if not authority_active or candidate.get('authority_match') else 1
        in_band = auth_rank == 0 and (_candidate_ec_value(candidate) - best_ec) <= band + 1e-9
        candidate['near_tie'] = bool(in_band and len(leading) > 1)
        candidate['in_near_tie_band'] = in_band
        candidate['auth_rank'] = auth_rank
        candidate['effort_idx'] = effort_index[str(candidate.get('thinking', ''))]
        candidate['tie_break_reason'] = ('near-tie EC; reset horizon / diagnostic Loss'
                                         if in_band else 'authority partition / EC' if auth_rank else 'EC')
        ec_rounded, loss_rounded = round(_candidate_ec_value(candidate), 6), round(_candidate_loss_value(candidate), 6)
        if in_band:
            return (auth_rank, 0, float(candidate.get('reset_bucket', 3.5)), loss_rounded,
                    ec_rounded, candidate['agent_id'], candidate['effort_idx'])
        return (auth_rank, 1, ec_rounded, loss_rounded, candidate['agent_id'], candidate['effort_idx'])

    ordered = sorted(qualified, key=sort_key)
    band_members = sum(candidate['in_near_tie_band'] for candidate in ordered)
    for candidate in ordered:
        candidate['near_tie'] = bool(candidate['in_near_tie_band'] and band_members > 1)
    if ordered:
        ordered[0]['tie_break_reason'] = ('near-tie EC; #1 won on reset horizon / Loss'
                                          if ordered[0]['near_tie']
                                          else 'lowest EC in leading partition')
    for candidate in ordered:
        candidate['vs_winner_delta'] = None if candidate is ordered[0] else (
            _candidate_ec_value(candidate) - _candidate_ec_value(ordered[0]))
        if candidate is not ordered[0] and candidate['near_tie']:
            candidate['tie_break_reason'] = 'near-tie EC; #1 won on reset horizon / Loss'
    eligible.sort(key=lambda c: c['pair_id'])
    qualified_sorted = sorted(qualified, key=lambda c: c['pair_id'])
    score_breakdown = {
        c['pair_id']: {
            'ec': c.get('ec'), 'diagnostic_loss': _candidate_loss_value(c),
            'outcome_probabilities': c.get('outcome_probabilities'),
            'pool_lambda': c.get('pool_lambda'), 'applied_lambda': c.get('applied_lambda'),
            'burn_eligible': c.get('burn_eligible'), 'burn_credit': c.get('burn_credit', 0.0),
            'trial_credit': 0.0,
        } for c in eligible
    }
    snapshot_material = {
        'request': normalized_request, 'policy_version': policy_version,
        'policy': policy or {}, 'snapshot': snapshot,
        'candidates': [{
            'pair_id': c['pair_id'], 'p_rank': c.get('p_rank'), 'p_safe': c.get('p_safe'),
            'quality_n_eff': c.get('quality_n_eff'),
            'pool_lambda': c.get('pool_lambda'), 'conserve': bool(c.get('conserve')),
            'degraded': bool(c.get('degraded')), 'recovery_probe': bool(c.get('recovery_probe')),
            'health_state': c.get('health_state'), 'reset_bucket': c.get('reset_bucket'),
        } for c in sorted(work, key=lambda item: item['pair_id'])],
    }
    decision = dict(
        policy_version=policy_version, snapshot_id=_decision_hash(snapshot_material),
        request=normalized_request, eligible_candidates=eligible,
        qualified_candidates=qualified_sorted, ordered_candidates=ordered,
        excluded_reasons=excluded, winner=ordered[0] if ordered else None,
        score_breakdown=score_breakdown, gated_out=gated,
        estimated_window_usage=ordered[0].get('estimated_window_usage') if ordered else None,
        quality_reference=reference, quality_delta=delta,
        authority_available=any(c.get('authority_match') for c in qualified),
        authority_partition_active=authority_active, near_tie_band=band,
        live_engine='expected_cost', diagnostic_engine='expected_loss',
    )
    json.dumps(decision, allow_nan=False)
    return decision


def _rank(candidates, engine, prefer_authority=False, *, unsubsidized=False):
    return sorted(candidates, key=lambda c: (not c['authority_match'] if prefer_authority else False,
                                            c[engine]['unsubsidized_total' if unsubsidized else 'rank_total'],
                                            c['est_dur_s'], -c['p_clean'],
                                            c['agent_id'], not c['default_thinking'], c['thinking']))


def _diff(ranked, engine):
    if len(ranked) < 2:
        return 'Only one eligible candidate.' if ranked else 'No eligible candidates.'
    first, second = ranked[:2]
    fields = [key for key in first[engine] if key not in ('total', 'rank_total', 'unsubsidized_total', 'basis')]
    key = max(fields, key=lambda field: abs(first[engine][field] - second[engine][field]))
    delta = first[engine][key] - second[engine][key]
    units = 'USD' if engine == 'ec' else 'loss points'
    direction = 'more' if delta > 0 else 'less' if delta < 0 else 'equal'
    if key == 'trial_credit':
        direction = 'more credit' if delta > 0 else 'less credit' if delta < 0 else 'equal credit'
    return (f"{first['pair_id']} ranks ahead of {second['pair_id']}; largest component delta is "
            f"{key}: {abs(delta):.3f} {units} ({direction}).")


def _bare_model_key(model):
    raw = str(model or '').strip().lower()
    bare = raw.split('/')[-1].strip() if raw else ''
    for suffix in ('-low', '-medium', '-high', '-xhigh'):
        if bare.endswith(suffix):
            bare = bare[:-len(suffix)]
            break
    return bare


_GRAY_SUFFIX_RE = re.compile(r'-(?:contributor|tiered|preview|experimental|exp|beta|alpha|canary|rc\d*|latest)$')
_FULL_VARIANT_RE = re.compile(r'-full(?=-\d|$)')


def _model_variant_stem(model):
    stem = _bare_model_key(model)
    while True:
        stripped = _GRAY_SUFFIX_RE.sub('', stem)
        if stripped == stem:
            return stem
        stem = stripped


def _model_full_fallback_stem(stem):
    return _FULL_VARIANT_RE.sub('', stem)


_BUDGET_HELPER_CACHE = None


def _budget_helper(budget_mod=None):
    global _BUDGET_HELPER_CACHE
    fn = getattr(budget_mod, 'all_focus_pools_cooled', None) if budget_mod is not None else None
    if callable(fn):
        return budget_mod
    if _BUDGET_HELPER_CACHE is not None:
        return _BUDGET_HELPER_CACHE
    try:
        mod = _sibling('agent-budget.py')
        if callable(getattr(mod, 'all_focus_pools_cooled', None)):
            _BUDGET_HELPER_CACHE = mod
            return mod
    except Exception:
        pass
    return None


def _focus_all_cooled(allowed, budget_mod, cur, snap=None, overrides=None):
    """Strict ALL-pools cooldown check via canonical budget helper.

    Positive exhaustion is judged only against the RAW snapshot plus active raw
    overrides, never against evaluate_all's classified pools, whose synthetic
    recovery_unconfirmed COOLDOWN must not relax a focus/exclude restriction.
    """
    try:
        lst = [str(a).strip() for a in (allowed or []) if str(a).strip()]
    except Exception:
        return False
    if not lst:
        return False
    helper_snap = snap if isinstance(snap, dict) else None
    if overrides is None:
        path_fn = getattr(budget_mod, '_overrides_path', None)
        if callable(path_fn):
            try:
                raw = _read_json(path_fn(), {})
                overrides = {k: v for k, v in raw.items() if isinstance(v, dict)} if isinstance(raw, dict) else {}
            except Exception:
                overrides = None
    helper = _budget_helper(budget_mod)
    if helper is None:
        return False
    try:
        return bool(helper.all_focus_pools_cooled(lst, now=cur, snap=helper_snap, overrides=overrides))
    except Exception:
        return False


# Mirrors fleet-gate.py VALID_BACKENDS: the exclude-fallback universe when no agent is registered.
_BUILTIN_GATE_BACKENDS = ('claude', 'pi', 'omp', 'muse', 'codex', 'grok', 'kimi', 'agy', 'agy-3p')


def _exclude_fallback_backends(agents, excluded, reg_mod):
    """Non-excluded gate backends from the canonical registered agent pools (fleet-gate parity)."""
    def gate_backend(pool_name):
        try:
            return reg_mod.pool_to_gate_backend(pool_name)
        except Exception:
            return {'gpt-pi': 'pi', 'gpt-omp': 'omp'}.get(pool_name, pool_name)
    registered = list(dict.fromkeys(
        gate_backend(a.get('pool') or '') for a in (agents or {}).values()
        if isinstance(a, dict) and a.get('pool'))) or list(_BUILTIN_GATE_BACKENDS)
    excluded = set(excluded or [])
    return [backend for backend in registered if backend and backend not in excluded]


def _gate_rule_from_cfg(cfg, conv_id=None):
    """Mode-preserving rule from an already expiry-sanitized gate config (session wins)."""
    if not isinstance(cfg, dict):
        return None
    def entry_rule(entry, scope):
        if not isinstance(entry, dict) or not isinstance(entry.get('agents'), list) or not entry['agents']:
            return None
        return _normalize_gate_rule(dict(scope=scope, mode=entry.get('mode', 'only'),
                                         agents=entry['agents'], expires_at=entry.get('expires_at')))
    sessions = cfg.get('session_only')
    if conv_id and isinstance(sessions, dict):
        rule = entry_rule(sessions.get(str(conv_id)), 'session')
        if rule is not None:
            return rule
    return entry_rule(cfg.get('only_agents'), 'global')


def _find_profile_donor(aid, agent, agents, profiles):
    """Best curated same-model donor id for an unprofiled agent, else None."""
    agent = agent if isinstance(agent, dict) else {}
    agents = agents if isinstance(agents, dict) else {}
    target_identity = reg_mod.normalize_model_identity(agent.get('model'), agent.get('adapter') or agent.get('route') or '')
    exact = [other_id for other_id, other in agents.items() if other_id != aid and other_id in profiles
             and isinstance(other, dict) and target_identity
             and reg_mod.normalize_model_identity(other.get('model'), other.get('adapter') or other.get('route') or '') == target_identity]
    if exact:
        return min(exact, key=lambda other_id: (agents[other_id].get('route') != agent.get('route'), other_id))
    target_bare = _bare_model_key(agent.get('model'))
    if not target_bare:
        return None
    target_stem = _model_variant_stem(agent.get('model'))
    target_no_full = _model_full_fallback_stem(target_stem)
    donors = []
    for other_id, other_agent in agents.items():
        if other_id == aid or other_id not in profiles or not isinstance(other_agent, dict):
            continue
        donor_bare = _bare_model_key(other_agent.get('model'))
        if not donor_bare:
            continue
        route_mismatch = 0 if agent.get('route') and other_agent.get('route') == agent.get('route') else 1
        if donor_bare == target_bare:
            donors.append((0, route_mismatch, -len(donor_bare), other_id))
            continue
        donor_stem = _model_variant_stem(other_agent.get('model'))
        if len(target_stem) >= 5 and '-' in target_stem and donor_stem == target_stem:
            donors.append((1, route_mismatch, -len(donor_bare), other_id))
        elif (target_no_full != target_stem and len(target_no_full) >= 5 and '-' in target_no_full
              and donor_stem == target_no_full):
            donors.append((2, route_mismatch, -len(donor_bare), other_id))
    donors.sort()
    return donors[0][-1] if donors else None


def _resolve_agent_profile(aid, agent, agents, profiles, adapter, adapter_caps):
    profiles = profiles or {}
    if aid in profiles:
        return profiles[aid]
    agent = agent if isinstance(agent, dict) else {}
    agents = agents if isinstance(agents, dict) else {}
    adapter_caps = adapter_caps if isinstance(adapter_caps, dict) else {}
    acap = adapter_caps.get(adapter, {}) if isinstance(adapter_caps.get(adapter, {}), dict) else {}
    donor_id = _find_profile_donor(aid, agent, agents, profiles)
    if donor_id is not None:
        inherited = copy.deepcopy(profiles[donor_id])
        caps = dict(inherited.get('capabilities') or {})
        caps['readonly_verified'] = acap.get('readonly_verified') is True
        if acap.get('no_tools_ok') is False:
            caps['no_tools_ok'] = False
        if acap.get('write') is False:
            caps['write'] = False
        inherited['capabilities'] = caps
        if not _number(inherited.get('prior_api_eq_usd')):
            inherited['prior_api_eq_usd'] = 0.25
        if not _number(inherited.get('qw')):
            inherited['qw'] = 1.0
        if inherited.get('prior_dur_s') is None and inherited.get('prior_duration_s') is None:
            inherited['prior_dur_s'] = copy.deepcopy(ROLE_DURATION_PRIORS)
        if inherited.get('prior_dur_s') is not None:
            inherited.setdefault('prior_duration_s', inherited['prior_dur_s'])
        # Exact identities and explicitly declared specialty-only equivalents may
        # transfer expertise when the receiving channel satisfies each specialty's
        # capabilities. Stem/-full fallbacks never qualify. Evidence identities,
        # role omissions and operational permissions are unaffected by this map.
        defaults = _defaults()
        equivalences = defaults.get('specialty_identity_equivalences', {})
        target_identity = reg_mod.normalize_model_identity(agent.get('model'), adapter)
        donor = agents.get(donor_id) or {}
        donor_identity = reg_mod.normalize_model_identity(
            donor.get('model'), donor.get('adapter') or donor.get('route') or '')
        target_identity = equivalences.get(target_identity, target_identity)
        donor_identity = equivalences.get(donor_identity, donor_identity)
        exact_canonical = bool(target_identity and target_identity == donor_identity)
        specialty_catalog = defaults.get('specialty_catalog', {})
        supported = [sid for sid in (inherited.get('specialty_authorities') or [])
                     if exact_canonical and all(caps.get(cap) is True for cap in
                                                (specialty_catalog.get(sid) or {}).get('requires', []))]
        inherited['specialty_authorities'] = supported
        inherited['specialty_authorities_inherited'] = bool(supported)
        inherited['specialty_authority_donor'] = donor_id if exact_canonical else None
        inherited['roles'] = dict(inherited.get('roles') or {})

        def _remap_escalation_target(raw_target):
            if not isinstance(raw_target, str) or not raw_target.strip():
                return raw_target
            my_route = agent.get('route')
            if not my_route:
                return raw_target
            t_aid, sep, t_th = raw_target.strip().partition(':')
            t_agent = agents.get(t_aid)
            if not isinstance(t_agent, dict) or t_agent.get('route') == my_route:
                return raw_target
            t_bare = _bare_model_key(t_agent.get('model'))
            if not t_bare:
                return raw_target
            peers = []
            for other_id, other_agent in agents.items():
                if other_id == aid or other_id == t_aid or not isinstance(other_agent, dict):
                    continue
                if other_agent.get('route') != my_route:
                    continue
                if _bare_model_key(other_agent.get('model')) == t_bare:
                    peers.append((0 if other_agent.get('pool') == agent.get('pool') else 1, other_id))
            if not peers:
                return raw_target
            peers.sort()
            peer_id = peers[0][1]
            return f'{peer_id}:{t_th}' if sep else peer_id

        esc = inherited.get('escalate_to')
        if isinstance(esc, str):
            inherited['escalate_to'] = _remap_escalation_target(esc)
        elif isinstance(esc, dict):
            inherited['escalate_to'] = {k: _remap_escalation_target(v) for k, v in esc.items()}
        return inherited
    try:
        burn_weight = float(agent.get('burn_weight') or 1.0)
    except (TypeError, ValueError):
        burn_weight = 1.0
    if not math.isfinite(burn_weight):
        burn_weight = 1.0
    model_l = str(agent.get('model') or '').lower()
    if 'gemini' in model_l or 'google' in model_l:
        family = 'google'
    elif 'claude' in model_l or 'opus' in model_l or 'sonnet' in model_l:
        family = 'claude'
    elif 'gpt' in model_l or 'codex' in model_l:
        family = 'gpt'
    elif 'kimi' in model_l or 'k3' in model_l:
        family = 'kimi'
    elif 'muse' in model_l:
        family = 'muse'
    else:
        provider = model_l.split('/')[0].strip() if '/' in model_l else ''
        bare = _bare_model_key(agent.get('model'))
        family = provider if provider and provider != bare else (bare.split('-')[0] if bare else 'unknown')
    caps = {'write': acap.get('write') is not False,
            'no_tools_ok': bool(acap.get('no_tools_ok', False)),
            'long_ctx_1m': False, 'web_search': False,
            'readonly_verified': acap.get('readonly_verified') is True}
    return dict(roles=dict(AUTO_BASELINE_ROLES),
                family=family, prior_api_eq_usd=0.25, qw=1.0,
                prior_dur_s=copy.deepcopy(ROLE_DURATION_PRIORS),
                prior_duration_s=copy.deepcopy(ROLE_DURATION_PRIORS),
                capabilities=caps, specialty_authorities=[])


def _clean_profile_base():
    return dict(family='unknown', qw=1.0,
                capabilities={'write': True, 'no_tools_ok': True, 'long_ctx_1m': False, 'web_search': False},
                prior_dur_s={'default': 90}, prior_api_eq_usd=0.15, roles={}, specialty_authorities=[])


def _preset_roles(tier):
    roles = {'scout': tier, 'fast-task': tier, 'project-coding': tier}
    if tier >= 3:
        roles.update({'review': tier, 'advisor': tier})
    return roles


def _profile_base_source(aid, agent, agents, profiles):
    profiles = profiles if isinstance(profiles, dict) else {}
    if aid in profiles:
        return 'curated'
    agents = agents if isinstance(agents, dict) else {}
    if isinstance(agent, dict) and agent and _find_profile_donor(aid, agent, agents, profiles) is not None:
        return 'donor'
    return 'fallback'


def _apply_agent_profile_override(base, override, base_source=None):
    """Layer one validated user override over a curated/donor/fallback base (never mutates base)."""
    profile = copy.deepcopy(base) if base else _clean_profile_base()
    mode = override.get('baseline_mode') or 'auto'
    tier = override.get('preset_tier')
    has_explicit_roles = 'roles' in override and override['roles'] is not None
    if has_explicit_roles:
        # Explicit '{}' (for example after deleting a role) grants ZERO roles;
        # never fall back to preset or AUTO_BASELINE_ROLES authority.
        roles = dict(override['roles'])
    elif mode == 'preset' and type(tier) is int and 1 <= tier <= 4:
        roles = _preset_roles(tier)
    else:
        base_roles = (base or {}).get('roles') or {}
        if base_roles and base_source != 'fallback':
            roles = dict(base_roles)
        else:
            roles = dict(AUTO_BASELINE_ROLES)
    profile['roles'] = roles
    if override.get('specialty_authorities') is not None:
        profile['specialty_authorities'] = list(dict.fromkeys(override['specialty_authorities']))
    # 'user_auto' marks a baseline_mode=auto choice without explicit roles; unknown
    # models get neutral AUTO_BASELINE_ROLES and keep trial/explore eligibility.
    profile['_profile_source'] = 'user_auto' if mode == 'auto' and not has_explicit_roles else 'user'
    if profile['_profile_source'] == 'user_auto':
        profile['_baseline_source'] = 'user_auto'
    return profile


def _resolve_effective_profile(aid, agent, agents, profiles, adapter, adapter_caps, user_profiles=None):
    """Curated/donor/fallback profile with the policy's agent_profiles override applied."""
    override = (user_profiles or {}).get(aid)
    if not isinstance(override, dict):
        return _resolve_agent_profile(aid, agent, agents, profiles, adapter, adapter_caps)
    base_source = _profile_base_source(aid, agent, agents, profiles)
    if isinstance(agent, dict) and agent:
        base = _resolve_agent_profile(aid, agent, agents, profiles, adapter, adapter_caps)
    else:
        base = (profiles or {}).get(aid)
    return _apply_agent_profile_override(base, override, base_source=base_source)


def _baseline_row(aid, agent, agents, profiles, adapter, adapter_caps, override):
    agent = agent if isinstance(agent, dict) else {}
    base_source = _profile_base_source(aid, agent, agents, profiles)
    if agent:
        base_profile = _resolve_agent_profile(aid, agent, agents, profiles, adapter, adapter_caps)
    else:
        base_profile = (profiles or {}).get(aid)
    base_roles = {rid: t for rid, t in ((base_profile or {}).get('roles') or {}).items()
                  if type(t) is int and 1 <= t <= 4}
    profile = _resolve_effective_profile(aid, agent, agents, profiles, adapter, adapter_caps,
                                         {aid: override} if isinstance(override, dict) else None)
    if isinstance(override, dict):
        source = profile['_profile_source']
        mode = override.get('baseline_mode') or 'auto'
        tier = override.get('preset_tier')
    else:
        source = base_source
        mode, tier = ('auto' if source == 'fallback' else 'curated'), None
    roles = {rid: t for rid, t in (profile.get('roles') or {}).items()
             if type(t) is int and 1 <= t <= 4}
    return dict(agent_id=aid, source=source, baseline_mode=mode,
                preset_tier=tier if type(tier) is int and 1 <= tier <= 4 else None,
                roles=roles, base_source=base_source, base_roles=base_roles,
                specialty_authorities=list(profile.get('specialty_authorities') or []),
                prior_s0_by_role={rid: round(TIER_PRIORS[t] * 100.0, 1) for rid, t in roles.items()},
                has_user_override=isinstance(override, dict))


def _baseline_inputs(reg_mod, policy, registry):
    reg_mod = reg_mod or _sibling('agent-registry.py')
    if registry is None:
        try:
            registry = _registry(reg_mod)
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            registry = {}
    if policy is None:
        try:
            policy = load_policy(reg_mod, registry=registry)
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            policy = {}
    adapter_caps = getattr(reg_mod, 'ADAPTER_CAPS', getattr(reg_mod, 'ADAPTER_CAPABILITIES', {})) or {}
    return registry or {}, (policy or {}).get('agent_profiles') or {}, adapter_caps


def _baseline_for(aid, registry, user_profiles, adapter_caps, profiles):
    agents = registry.get('agents') or {}
    agent = agents.get(aid) or {}
    adapter = (registry.get('routes') or {}).get(agent.get('route'), {}).get('adapter', '')
    return _baseline_row(aid, agent, agents, profiles, adapter, adapter_caps, user_profiles.get(aid))


def agent_baseline_preview(agent_id, *, reg_mod=None, policy=None, registry=None):
    """JSON-safe effective baseline (roles, authorities, Prior S0 %) for a registered or proposed agent."""
    registry, user_profiles, adapter_caps = _baseline_inputs(reg_mod, policy, registry)
    return _baseline_for(agent_id, registry, user_profiles, adapter_caps, _defaults()['agent_profiles'])


def all_agent_baselines(reg_mod=None, *, policy=None, registry=None):
    """agent_baseline_preview for every registered agent and every proposed override, one read each."""
    registry, user_profiles, adapter_caps = _baseline_inputs(reg_mod, policy, registry)
    profiles = _defaults()['agent_profiles']
    ids = list(dict.fromkeys(list((registry.get('agents') or {})) + [a for a in user_profiles if user_profiles[a]]))
    return {aid: _baseline_for(aid, registry, user_profiles, adapter_caps, profiles) for aid in ids}


def effective_agent_profiles(reg_mod=None, *, policy=None, registry=None):
    """Resolved profile (user overrides applied) for every registered agent; for scoring-context wiring."""
    registry, user_profiles, adapter_caps = _baseline_inputs(reg_mod, policy, registry)
    profiles, agents = _defaults()['agent_profiles'], registry.get('agents') or {}
    return {aid: _resolve_effective_profile(
        aid, agent, agents, profiles,
        (registry.get('routes') or {}).get(agent.get('route'), {}).get('adapter', ''), adapter_caps, user_profiles)
        for aid, agent in agents.items()}


def _score_candidates(candidates, role, trial, profiles, override, base_quota, cfg=None):
    cfg = cfg or ROLES[role]
    # Rescue/rework is future work, never subsidized by today's expiring quota.
    base_costs = {c['pair_id']: _base_cost(c, role, base_quota, use_normal_lambda=True, cfg=cfg) for c in candidates}
    for candidate in candidates:
        _score(candidate, role, trial, base_costs[candidate['pair_id']] * 1.35, base_quota, cfg)
    fallback_rank = _rank(candidates, 'ec')
    for candidate in candidates:
        aid = candidate['agent_id']
        configured = (profiles.get(aid) or {}).get('escalate_to')
        if isinstance(configured, dict):
            configured = configured.get(role) or (configured.get(cfg['inherit_from']) if cfg.get('inherit_from') else None) or configured.get('default')
        configured = override.get('escalate_to') or configured
        # ONLY this already-gated list may supply a rescue target. Exact pairs
        # take precedence; an unavailable exact effort must not become an agent match.
        target = next((c for c in fallback_rank if c['pair_id'] == configured), None)
        exact = target is not None and ':' in configured
        if target is None:
            target = next((c for c in fallback_rank if c['agent_id'] == configured), None)
        candidate['escalate_to_blocked'] = configured if configured and target is None else None
        blocked_aid = configured.partition(':')[0] if isinstance(configured, str) and configured and target is None else ''
        if target is None:
            others = [c for c in fallback_rank if c['agent_id'] not in (aid, blocked_aid)]
            target = next((c for c in others if c['tier'] > candidate['tier']), None)
            if target is None and others:
                target = others[0]
        escalation_base = (base_costs[target['pair_id']] if target is not None
                           else base_costs[candidate['pair_id']] * 1.35)
        candidate['escalate_to'] = (target['pair_id'] if exact else target['agent_id']) if target else None
        candidate['escalate_to_available'] = target is not None
        _score(candidate, role, trial, escalation_base, base_quota, cfg)


def _normal_candidates(candidates):
    normal = copy.deepcopy(candidates)
    for candidate in normal:
        candidate.update(lambda_pool=candidate['lambda_normal'], pool_lambda=candidate['lambda_normal'],
                         is_burn=False, burn_requested=False, burn_reason=None, is_trial=False)
    return normal


def _burn_inspector(executor, candidates, reviewers, role, override, review_override,
                    policy, defaults, agents, focus_active, *, simulate_no_burn=False, cfg=None, focus_mode=None,
                    inspector_min_tier=None):
    """Shadow-only plan: one independent normal-priced inspection, no dispatch.

    Neutral references retain focus and hard gates, remove pins and subsidies,
    and use the live engine. A second unfocused reference is diagnostic only.
    """
    guard = policy['burn_guard']
    if guard['mode'] == 'off':
        return dict(mode='off', required=False, reasons=[], status='disabled', reason=None, pair_id=None)
    base_quota, _raw_profiles = defaults['base_quota_usd'], defaults['agent_profiles']
    # A complexity slice may raise (never lower) the configured inspector floor, e.g. L4 writes
    # require a Tier-4 inspector exactly like agent-runtime's cross-family inspection.
    insp_min_tier = guard['inspector_min_tier']
    if isinstance(inspector_min_tier, int) and not isinstance(inspector_min_tier, bool):
        insp_min_tier = max(insp_min_tier, inspector_min_tier)
    _adapter_by_aid, _adapter_caps_local = {}, {}
    for _c in list(candidates or []) + list(reviewers or []):
        if _c.get('agent_id'):
            _adapter_by_aid[_c['agent_id']] = _c.get('adapter', '')
        if _c.get('adapter'):
            _adapter_caps_local[_c['adapter']] = {
                'readonly_verified': (_c.get('capabilities') or {}).get('readonly_verified') is True,
                'no_tools_ok': (_c.get('capabilities') or {}).get('no_tools_ok'),
                'write': (_c.get('capabilities') or {}).get('write')}
    profiles = {aid: _resolve_agent_profile(aid, (agents or {}).get(aid, {}), agents or {},
                                             _raw_profiles, _adapter_by_aid.get(aid, ''), _adapter_caps_local)
                for aid in (agents or {})} if agents else _raw_profiles
    no_trial = dict(policy['auto_trial'], enabled=False)
    engine = 'ec' if policy['live_engine'] == 'expected_cost' else 'loss'
    specialty = override.get('specialty')

    def neutral_winner(unfocused=False):
        neutral = _normal_candidates([c for c in candidates if unfocused or not c['focus_excluded']])
        if unfocused:
            for c in neutral:
                c['focus_excluded'] = False
        _score_candidates(neutral, role, no_trial, profiles, override, base_quota, cfg)
        ranked = _rank(neutral, engine, bool(specialty and any(c['authority_match'] for c in neutral)),
                       unsubsidized=True)
        return ranked[0] if ranked else None

    def resolve(e):
        family = e.get('family')
        if not isinstance(family, str) or not family:
            return None
        eligible = _normal_candidates([
            c for c in reviewers
            if c['capabilities'].get('readonly_verified') is True
            and c['tier'] >= insp_min_tier
            and THINK_RANK.get(c['thinking'], -1) >= THINK_RANK.get(agents[c['agent_id']].get('default_thinking', ''), 0)
            and isinstance(c.get('family'), str) and c['family'] and c['family'] != family
            and not c['degraded'] and c['pool_state'] != 'COOLDOWN'
            and all(c['capabilities'].get(cap) is True for cap in
                    defaults['specialty_catalog'].get(specialty, {}).get('requires', []))])
        in_focus = [c for c in eligible if c['focus_allowed']]
        # Cross-focus exemption exists only for allowlists; a deny list never
        # resurrects an excluded reviewer, even when no other reviewer remains.
        pool_eligible = in_focus if (in_focus or focus_mode != 'only') else eligible
        _score_candidates(pool_eligible, 'review', no_trial, profiles, review_override, base_quota)
        ranked = _rank(pool_eligible, 'ec', bool(specialty and any(c['authority_match'] for c in pool_eligible)),
                       unsubsidized=True)
        return ranked[0] if ranked else None

    def incremental(i):
        return round(_base_cost(i, 'review', base_quota, use_normal_lambda=True), 4)

    def reference(e, needs_inspection):
        if e is None:
            return dict(pair_id=None, required=needs_inspection, status='unavailable',
                        executor_unsubsidized_ec=None, inspector_pair_id=None,
                        incremental_ec=None, paired_total_ec=None)
        i = resolve(e) if needs_inspection else None
        ready = not needs_inspection or i is not None
        extra = incremental(i) if i else 0.0
        cost = round(e['ec']['unsubsidized_total'], 4)
        return dict(pair_id=e['pair_id'], required=needs_inspection, status='ready' if ready else 'blocked',
                    executor_unsubsidized_ec=cost, inspector_pair_id=i['pair_id'] if i else None,
                    incremental_ec=extra if ready else None,
                    paired_total_ec=round(cost + extra, 4) if ready else None)

    neutral = neutral_winner()
    result = dict(mode='shadow', required=False, reasons=[], weak_reasons=[], status='unavailable',
                  reason='no_executor', pair_id=None, focus_exemption_needed=False,
                  incremental_ec=None, executor_unsubsidized_ec=None, paired_total_ec=None,
                  delta_ec=None, economic_warning=False, estimate_kind='conservative_one_inspection',
                  neutral_eligible_winner=neutral['pair_id'] if neutral else None,
                  reference=reference(neutral, focus_active))
    if focus_active:
        result['unfocused_reference'] = dict(reference(neutral_winner(True), False), requires_focus_change=True)
    if executor is None:
        return result
    e = executor
    def_rank = THINK_RANK.get(agents[e['agent_id']].get('default_thinking', ''), 0)
    cur_rank = THINK_RANK.get(e['thinking'], def_rank)
    weak = []
    if e['tier'] < 4:
        weak.append('weak_tier')
    if cur_rank < def_rank:
        weak.append('weak_thinking')
    if e['trusted_rated_n'] < guard['min_trusted_rated_n']:
        weak.append('low_rated_n')
    if specialty and not e['authority_match']:
        weak.append('non_authority')
    burn_requested = bool(e['burn_requested'] and not simulate_no_burn)
    shifted = bool(burn_requested and (neutral is None or e['pair_id'] != neutral['pair_id']))
    reasons = (['focus'] if focus_active else []) + (['burn_shifted'] if shifted else []) + (weak if burn_requested else [])
    required = bool(focus_active or (burn_requested and (shifted or weak)))
    cost = round(e['ec']['unsubsidized_total'], 4)
    i = resolve(e)
    result.update(required=required, reasons=reasons, weak_reasons=weak, burn_shifted=shifted,
                  executor_pair_id=e['pair_id'], executor_unsubsidized_ec=cost, reason=None)
    if i is None:
        result.update(status='blocked' if required else 'optional',
                      reason='no_independent_inspector', paired_total_ec=None if required else cost)
        return result
    extra = incremental(i)
    paired = round(cost + extra, 4) if required else cost
    ref_total = result['reference']['paired_total_ec']
    delta = round(paired - ref_total, 4) if required and ref_total is not None and math.isfinite(ref_total) else None
    result.update(status='ready' if required else 'optional', pair_id=i['pair_id'],
                  agent_id=i['agent_id'], thinking=i['thinking'], family=i['family'],
                  cross_family=True, pool=i['pool'], tier=i['tier'],
                  focus_exemption_needed=not i['focus_allowed'], lambda_pool=i['lambda_normal'],
                  lambda_normal=i['lambda_normal'], is_burn=False, burn_reason=None, trial_credit=0,
                  incremental_ec=extra, paired_total_ec=paired, delta_ec=delta,
                  economic_warning=bool(required and delta is not None and delta > 0.01))
    return result


def prepare_routing_inputs(budget_mod, reg_mod, *, policy=None, conv_id=None, now=None, live_fx=None,
                           observed_30d_api_usd=None, observed_30d_main_api_usd=None):
    """Load every input evaluate_routing needs exactly once, for reuse across evaluations.

    The result is an immutable snapshot: evaluate_routing(_prepared=...) only reads it, so
    callers may share one dict across complexity tiers but must not mutate it either.
    """
    cur = time.time() if now is None else now
    if not _number(cur):
        raise ValueError('Invalid now or simulate_no_burn')
    registry = _registry(reg_mod)
    if policy is None:
        policy = load_policy(reg_mod, registry=registry)
    else:
        _validate_patch(policy, check_billing_graph=False)
        policy = _normalize_overrides(_merge(_default_policy(), policy))
    view = budget_mod if callable(getattr(budget_mod, 'evaluate_budget', None)) else _LegacyReadOnlyBudget(budget_mod, reg_mod, registry)
    _seed_pacing_helper(budget_mod)
    snap = view.get_snapshot(refresh=False, now=cur)
    ev = view.evaluate_budget(snap, now=cur, **({'conv_id': conv_id} if conv_id is not None else {}))
    pack_version = _load_benchmark_pack_version()
    return dict(now=cur, reg_data=registry, policy=policy, snapshot=snap, budget_ev=ev,
                pack_version=pack_version,
                micro_bench_hints=_load_micro_bench_hints(budget_mod, pack_version),
                runs=budget_mod.load_runs(limit=None, days=None, now=cur),
                outcomes=budget_mod.load_outcomes(), prices=budget_mod.load_prices(),
                live_fx=live_fx, observed_30d_api_usd=observed_30d_api_usd,
                observed_30d_main_api_usd=observed_30d_main_api_usd, validate_json=True)


def evaluate_routing(budget_mod, reg_mod, *, simulate_no_burn=False, policy=None, now=None, role_overrides=None,
                     conv_id=None, live_fx=None, only_roles=None, observed_30d_api_usd=None, complexity_tier='',
                     observed_30d_main_api_usd=None, _prepared=None, timeout_budget_s=None):
    """Score every role from one input snapshot.

    _prepared (from prepare_routing_inputs) replaces all loading and is authoritative for
    policy, conv_id, FX and observed spend; validate_json=False skips the output check for
    callers that validate their own final payload.
    """
    if complexity_tier not in ('', 'all', *fleet_metrics.ALL_COMPLEXITY_TIERS):
        raise ValueError('Invalid complexity_tier')
    tier_filter = complexity_tier if complexity_tier in fleet_metrics.ALL_COMPLEXITY_TIERS else ''
    if now is None:
        now = time.time() if _prepared is None else _prepared['now']
    cur = now
    if not _number(cur) or type(simulate_no_burn) is not bool:
        raise ValueError('Invalid now or simulate_no_burn')
    prepared = _prepared if _prepared is not None else prepare_routing_inputs(
        budget_mod, reg_mod, policy=policy, conv_id=conv_id, now=cur, live_fx=live_fx,
        observed_30d_api_usd=observed_30d_api_usd, observed_30d_main_api_usd=observed_30d_main_api_usd)
    defaults, registry = _defaults(), prepared['reg_data']
    # The policy is echoed in the result, so a shared snapshot needs its own copy.
    policy = prepared['policy'] if _prepared is None else copy.deepcopy(prepared['policy'])
    # Expected Loss remains available diagnostically, but never selects live dispatch.
    policy['live_engine'] = 'expected_cost'
    live_fx = prepared['live_fx']
    observed_30d_api_usd = prepared['observed_30d_api_usd']
    observed_30d_main_api_usd = prepared['observed_30d_main_api_usd']
    if timeout_budget_s is not None:
        if not _finite_number(timeout_budget_s) or timeout_budget_s <= 0:
            raise ValueError('timeout_budget_s must be positive and finite')
    if role_overrides is not None:
        # Persisted policy keeps the 10..3600 contract. Only caller-supplied
        # overrides are validated here; the positive per-request CLI budget is
        # merged below so values such as 5 seconds remain legal.
        _validate_patch({'role_overrides': role_overrides}, context=policy)
    if timeout_budget_s is not None:
        targets = only_roles if only_roles is not None else role_table(policy)
        role_overrides = copy.deepcopy(role_overrides or {})
        for target in targets:
            role_overrides.setdefault(target, {})['timeout_s'] = timeout_budget_s
    if role_overrides is not None:
        request_patch = {'role_overrides': role_overrides}
        policy = _normalize_overrides(_merge(policy, request_patch))
    roles_cfg = role_table(policy)
    if only_roles is not None:
        only_roles = set(only_roles)
        unknown = only_roles - set(roles_cfg)
        if unknown:
            raise ValueError(f'unknown role(s): {", ".join(sorted(unknown))}')
        # Review's blind-spot gate depends on the planned project-coding writer.
        if 'review' in only_roles and policy['blind_spot_review']:
            only_roles.add('project-coding')
    snap, ev = prepared['snapshot'], prepared['budget_ev']
    runs, outcomes, prices = prepared['runs'], prepared['outcomes'], prepared['prices']
    # A rolling 30-day window; role aliases map only to their own action role.
    # Unknown/empty roles remain separate, as does unknown thinking effort.
    runs = [row for row in runs if _number(row.get('ts')) and cur - 30 * 86400 <= row['ts'] <= cur]
    runs = [row for row in runs if not fleet_metrics.is_observation_only(row)
            and row.get('run_kind') != 'micro_bench' and row.get('synthetic') is not True]
    if tier_filter:
        runs = [row for row in runs if _run_complexity(row, roles_cfg) == tier_filter]
    grouped, seen_runs = {}, set()
    for row in runs:
        if any(key in row and not isinstance(row[key], str)
               for key in ('agent_id', 'thinking', 'role', 'specialty')):
            continue
        rid = row.get('run_id')
        if rid:
            if rid in seen_runs:
                continue
            seen_runs.add(rid)
        run_role = normalize_role(row.get('role'))[0]
        model_identity = reg_mod.normalize_model_identity(row.get('model') or '', row.get('adapter') or '')
        grouped.setdefault((row.get('agent_id'), row.get('thinking') or '', run_role, model_identity), []).append(row)
    exact_arms = _exact_arm_index(grouped, registry, roles_cfg)
    focus_rule = _normalize_gate_rule(ev.get('gate_rule') or ev.get('gate_pool'))
    if focus_rule and focus_rule['expires_at'] is not None and focus_rule['expires_at'] <= cur:
        focus_rule = None
    rule_mode = focus_rule['mode'] if focus_rule else 'only'
    # Legacy consumers receive a 3-tuple only for allowlists. A deny list is
    # exposed exclusively through focus_rule so it cannot be inverted by accident.
    focus = ((focus_rule['scope'], list(focus_rule['agents']), focus_rule['expires_at'])
             if focus_rule and rule_mode == 'only' else None)
    pools = ev.get('pools') or {}
    profiles, agents, pairs = defaults['agent_profiles'], registry.get('agents', {}), _pairs(registry)
    adapter_caps = getattr(reg_mod, 'ADAPTER_CAPS', getattr(reg_mod, 'ADAPTER_CAPABILITIES', {})) or {}
    resolved_profiles = {}
    for _aid, _agent in agents.items():
        _adapter = registry.get('routes', {}).get(_agent.get('route'), {}).get('adapter', '')
        resolved_profiles[_aid] = _resolve_effective_profile(_aid, _agent, agents, profiles, _adapter, adapter_caps,
                                                             policy.get('agent_profiles'))
    # Effective specialty catalog: built-ins (authority from curated profiles) plus
    # host-defined custom specialties (authority from their explicit agent list).
    custom_specialties = policy.get('custom_specialties') or {}
    catalog = {}
    for sid, spec in defaults['specialty_catalog'].items():
        catalog[sid] = dict(label=spec.get('label', sid), requires=list(spec.get('requires', [])),
                            authority_agents=[aid for aid in agents
                                              if sid in resolved_profiles.get(aid, {}).get('specialty_authorities', [])],
                            is_custom=False)
    for sid in sorted(custom_specialties):
        spec = normalize_custom_specialty(custom_specialties[sid])
        catalog[sid] = dict(label=spec['label'], requires=spec['requires'],
                            authority_agents=[aid for aid in spec['authority_agents'] if aid in agents], is_custom=True)
    defaults = dict(defaults, specialty_catalog=catalog)

    def authorities(aid):
        own = list(resolved_profiles.get(aid, {}).get('specialty_authorities', []))
        return own + [sid for sid in sorted(custom_specialties)
                      if aid in catalog[sid]['authority_agents'] and sid not in own]
    # Resolve multi-currency live spot rates + FX fee markup upfront so foreign-billed plans convert cleanly.
    manual_fx = policy.get('usd_cny_rate')
    fee_pct = float(policy['fx_fee_pct']) if policy.get('fx_fee_pct') is not None else DEFAULT_FX_FEE_PCT
    fx_fetched_at = None
    spot_rates = dict(DEFAULT_FX_RATES)
    live_rates_raw = live_fx.get('rates') if isinstance(live_fx, dict) and isinstance(live_fx.get('rates'), dict) else {}
    has_live = False
    for code in SUPPORTED_CURRENCIES:
        if code == 'USD':
            spot_rates['USD'] = 1.0
            continue
        rv = live_rates_raw.get(code)
        if _number(rv, maximum=10000.0) and rv > 0:
            spot_rates[code] = round(float(rv), 4)
            has_live = True
    if (isinstance(live_fx, dict) and _number(live_fx.get('rate'), maximum=50.0)
            and live_fx['rate'] >= 1.0 and 'CNY' not in live_rates_raw):
        spot_rates['CNY'] = round(float(live_fx['rate']), 4)
        has_live = True
    if has_live:
        fx_source = str(live_fx.get('source') or 'live')
        fx_fetched_at = float(live_fx['fetched_at']) if _number(live_fx.get('fetched_at')) else None
    else:
        fx_source = 'fallback'
    eff_rates = {'USD': 1.0}
    for code in SUPPORTED_CURRENCIES:
        if code == 'USD':
            continue
        eff_rates[code] = round(spot_rates[code] * (1.0 + fee_pct / 100.0), 4)
    if manual_fx is not None:
        spot_cny = round(float(manual_fx), 4)
        eff_fx = spot_cny
        eff_rates['CNY'] = eff_fx
        spot_rates['CNY'] = spot_cny
        fx_source = 'manual'
        fx_fetched_at = None
    else:
        spot_cny = spot_rates['CNY']
        eff_fx = eff_rates['CNY']

    pool_billing = prices.get('pool_billing') or {}
    plan_overrides = policy['pool_economics']
    known_pools = ({agent.get('pool', '') for agent in agents.values()}
                   | set(pools) | set(pool_billing) | set(plan_overrides))
    known_pools.discard('')
    denied_set = set(policy['deny_agents'])
    excluded_trial = set((policy.get('auto_trial') or {}).get('exclude_agents') or [])

    # Explicit empty parents unbundle; null restores automatic shared-account billing.
    candidate_parents, parent_sources, default_parents = {}, {}, {}
    for pool in sorted(known_pools):
        plan = plan_overrides.get(pool, {})
        has_standalone = (plan.get('billing_mode') == 'api_key'
                          or (plan.get('monthly_usd') is not None and float(plan['monthly_usd']) > 0))
        own_rec = pools.get(pool) or {}
        default_parent = own_rec.get('shared_account_with') or SHARED_BILLING_PARENT.get(pool)
        default_parent = (default_parent if isinstance(default_parent, str) and default_parent != pool
                          and default_parent in known_pools else None)
        default_parents[pool] = default_parent
        raw_parent = plan.get('billing_parent')
        candidate_parent = source = None
        if raw_parent == '':
            pass
        elif isinstance(raw_parent, str) and raw_parent.strip():
            if not has_standalone and raw_parent != pool and raw_parent in known_pools:
                candidate_parent, source = raw_parent, 'explicit'
        elif not has_standalone and default_parent:
            candidate_parent, source = default_parent, 'auto'
        if candidate_parent:
            candidate_parents[pool] = candidate_parent
            parent_sources[pool] = source
    # Ignore nested/cyclic edges from hand-edited policy or shared_account_with.
    # Never silently redirect a child's explicit bill to a different ancestor.
    billing_parent_map = {child: parent for child, parent in candidate_parents.items()
                          if parent not in candidate_parents}
    billing_members_map = {pool: [pool] for pool in known_pools}
    for child, parent in sorted(billing_parent_map.items()):
        billing_members_map.setdefault(parent, [parent]).append(child)

    obs_raw = observed_30d_api_usd if isinstance(observed_30d_api_usd, dict) else {}
    main_obs_raw = observed_30d_main_api_usd if isinstance(observed_30d_main_api_usd, dict) else {}
    def _pool_provider_keys(pool_name):
        # Attribute shared provider keys once, even when billing groups split.
        if pool_name == 'gpt-pi' or (pool_name == 'gpt-omp' and 'gpt-pi' not in known_pools):
            return ('gpt', pool_name)
        if pool_name == 'pi-ultra' and 'google-ai-ultra' not in known_pools:
            return ('pi-ultra', 'google-ai-ultra')
        return (pool_name,)

    pool_econ_map = {}
    # First pass: evaluate primary billing groups (no billing_parent).
    for pool in sorted(known_pools):
        plan = plan_overrides.get(pool, {})
        billing = plan.get('billing_mode') or pool_billing.get(pool) or 'unknown'
        if isinstance(billing, dict):  # Legacy prices may wrap the billing mode.
            billing = billing.get('billing_mode') or 'unknown'
        monthly = float(plan['monthly_usd']) if plan.get('monthly_usd') is not None else None
        monthly_currency = plan.get('monthly_currency') or 'USD'
        # Convert foreign bills at spot, then add the fee to the USD charge.
        # A manual CNY rate remains an all-in override, as for local display.
        if monthly is None:
            monthly_in_usd = None
        elif monthly_currency == 'USD':
            monthly_in_usd = round(monthly, 4)
        elif monthly_currency == 'CNY' and manual_fx is not None:
            monthly_in_usd = round(monthly / spot_cny, 4)
        else:
            monthly_in_usd = round((monthly / spot_rates.get(monthly_currency, 1.0))
                                   * (1.0 + fee_pct / 100.0), 4)
        cap = float(plan['monthly_cap_api_usd']) if plan.get('monthly_cap_api_usd') is not None else None
        resets = float(plan['resets_per_month']) if plan.get('resets_per_month') is not None else BASE_RESETS_PER_MONTH
        own_rec = pools.get(pool) or {}
        prim_rec = pools.get(own_rec.get('shared_account_with')) or own_rec
        rel_recs = [own_rec, prim_rec] + [pools.get(al) or {} for al in own_rec.get('shared_aliases', [])]
        credits = 0
        for rec in rel_recs:
            cnt = rec.get('reset_credits_count')
            if isinstance(cnt, bool) or not isinstance(cnt, (int, float)) or cnt <= 0:
                continue
            soonest = rec.get('reset_credits_soonest')
            if _number(soonest) and soonest <= cur:
                continue  # Exclude expired reset credits from capacity amortization.
            credits = max(credits, int(cnt))

        members = billing_members_map.get(pool, [pool]) if pool not in billing_parent_map else [pool]
        seen_obs_keys = set()
        group_observed = 0.0
        group_main = 0.0
        for member in members:
            for key in _pool_provider_keys(member):
                if key in seen_obs_keys:
                    continue
                seen_obs_keys.add(key)
                val = obs_raw.get(key)
                if _number(val) and val > 0:
                    group_observed += float(val)
                main_val = main_obs_raw.get(key)
                if _number(main_val) and main_val > 0:
                    group_main += float(main_val)
        group_observed = round(group_observed, 2) if group_observed > 0 else 0.0
        # Main sessions are display-only; routing capacity continues to use delegated spend.
        group_main = round(group_main, 2) if group_main > 0 else 0.0
        group_total = round(group_observed + group_main, 2)

        active_agents = sum(
            1 for aid, a in agents.items()
            if a.get('pool') in members and a.get('enabled', True) is not False
            and aid not in denied_set and aid not in excluded_trial
        )

        effective_cap = efficiency = rate = cap_source = None
        priced = False
        if billing == 'subscription' and monthly_in_usd is not None and monthly_in_usd > 0:
            if cap is not None and cap > 0:
                base_cap = cap
                cap_source = 'manual'
            else:
                baseline_cap = round(monthly_in_usd * DEFAULT_SUB_EFFICIENCY_X, 2)
                if group_observed > baseline_cap:
                    base_cap = group_observed
                    cap_source = 'observed_30d'
                else:
                    base_cap = baseline_cap
                    cap_source = 'estimated_default'
            priced = True
            # Configured resets already describe the plan's monthly capacity. One-shot
            # live reset credits are reported (and drive burn urgency) but are not
            # amortized again here, which would double-subsidize the same quota.
            effective_cap = round(base_cap * (resets / BASE_RESETS_PER_MONTH), 2)
            # Finite inputs can still overflow or round capacity down to zero.
            # Refuse unrepresentable plans with ValueError (HTTP 400), not NaN/Inf
            # or a division-by-zero 500.
            if not math.isfinite(effective_cap) or effective_cap <= 0:
                raise ValueError(f'pool_economics.{pool} effective capacity must be finite and round above zero')
            efficiency = round(effective_cap / monthly_in_usd, 2)
            rate = monthly_in_usd / effective_cap
            if not math.isfinite(efficiency) or not math.isfinite(rate):
                raise ValueError(f'pool_economics.{pool} pricing ratios must be finite')
        pool_econ_map[pool] = dict(billing_mode=billing, monthly_usd=monthly,
                                   monthly_currency=monthly_currency, effective_monthly_usd=monthly_in_usd,
                                   monthly_cap_api_usd=cap, resets_per_month=resets, live_reset_credits=credits,
                                   effective_monthly_cap_usd=effective_cap, sub_efficiency_x=efficiency,
                                   sub_rate=rate, priced=priced, cap_source=cap_source,
                                   observed_30d_api_usd=group_observed if group_observed > 0 else None,
                                   observed_30d_main_api_usd=group_main if group_main > 0 else None,
                                   observed_30d_total_api_usd=group_total if group_total > 0 else None,
                                   billing_parent=billing_parent_map.get(pool),
                                   billing_parent_source=parent_sources.get(pool) if pool in billing_parent_map else None,
                                   default_billing_parent=default_parents[pool],
                                   billing_members=members if pool not in billing_parent_map else [],
                                   active_agents_count=active_agents)

    # Second pass: child pools inherit shared subscription economics from their billing parent
    # while preserving their own independent quota state and live_reset_credits.
    for child, parent in sorted(billing_parent_map.items()):
        pe = pool_econ_map.get(parent)
        ce = pool_econ_map.get(child)
        if not pe or not ce:
            continue
        if pe['priced'] or pe['billing_mode'] == 'api_key':
            for field in ('billing_mode', 'monthly_usd', 'monthly_currency', 'effective_monthly_usd',
                          'monthly_cap_api_usd', 'resets_per_month', 'effective_monthly_cap_usd',
                          'sub_efficiency_x', 'sub_rate', 'priced', 'cap_source', 'observed_30d_api_usd',
                          'observed_30d_main_api_usd', 'observed_30d_total_api_usd'):
                ce[field] = pe[field]
    # Current registry spells this ADAPTER_CAPABILITIES; support the short contract
    # name as well. No JSON field may contribute readonly_verified.
    adapter_caps = getattr(reg_mod, 'ADAPTER_CAPS', getattr(reg_mod, 'ADAPTER_CAPABILITIES', {}))
    latest_write = max((row for row in runs if row.get('role') in ('project-coding', 'write') or row.get('mode') == 'write'),
                       key=lambda row: row['ts'], default=None)
    historical_write_family = (resolved_profiles.get(latest_write.get('agent_id'), {}).get('family')
                               if latest_write else None)
    if latest_write and not historical_write_family and (
            latest_write.get('agent_id') in profiles or latest_write.get('agent_id') in agents):
        _lw_agent = agents.get(latest_write.get('agent_id'), {})
        _lw_adapter = registry.get('routes', {}).get(_lw_agent.get('route'), {}).get('adapter', '')
        historical_write_family = _resolve_agent_profile(
            latest_write.get('agent_id'), _lw_agent, agents, profiles, _lw_adapter, adapter_caps).get('family')

    role_calibration = {
        role: _duration_calibration(
            [row for row in runs if normalize_role(row.get('role'))[0] == role],
            role, cfg, agents, resolved_profiles, reg_mod, registry)
        for role, cfg in roles_cfg.items()
    }
    micro_bench_hints = prepared.get('micro_bench_hints') or {}

    def build_candidates(role, override, min_tier=None, floor_blocked=False):
        # Build from this evaluation's immutable registry/budget/ledger snapshot.
        # Focus stays a separate gate, so inspector resolution can exempt it.
        # min_tier lets a complexity slice raise the capability floor (never lower
        # it); floor_blocked gates every pair when the slice sits below the role floor.
        cfg = roles_cfg[role]
        gate_tier = cfg['min_tier'] if min_tier is None else max(cfg['min_tier'], min_tier)
        inherit = cfg.get('inherit_from')
        selected_specialty = override.get('specialty')
        execution_tier = tier_filter or fleet_metrics.derive_complexity_tier(
            cfg, role=role, specialty=selected_specialty or '')
        specialty_requires = catalog.get(selected_specialty, {}).get('requires', [])
        candidates, gated = [], []
        for pair_id, (aid, thinking) in pairs.items():
            agent = agents[aid]
            if agent.get('enabled', True) is False:
                continue
            adapter0 = registry.get('routes', {}).get(agent.get('route'), {}).get('adapter', '')
            profile = resolved_profiles.get(aid) or _resolve_agent_profile(
                aid, agent, agents, profiles, adapter0, adapter_caps)
            pool = agent.get('pool', '')
            tw = evaluate_time_windows(policy.get('time_windows', []), aid, pool, now=cur)
            adapter = registry.get('routes', {}).get(agent.get('route'), {}).get('adapter', '')
            caps = dict(profile.get('capabilities', {}))
            caps['readonly_verified'] = adapter_caps.get(adapter, {}).get('readonly_verified') is True
            if adapter_caps.get(adapter, {}).get('no_tools_ok') is False:
                caps['no_tools_ok'] = False
            role_tiers = profile.get('roles', {})
            tier = role_tiers.get(role, role_tiers.get(inherit, 0) if inherit else 0)
            overlay = _pool_overlay(pool, pools, focus_rule, simulate_no_burn, reg_mod, cur)
            if role == 'review':
                overlay.update(lambda_pool=max(1.0, overlay['lambda_normal']),
                               pool_lambda=max(1.0, overlay['lambda_normal']), is_burn=False,
                               burn_requested=False, burn_reason=None)
            model_identity = reg_mod.normalize_model_identity(agent.get('model') or '', adapter)
            agent_authorities = authorities(aid)
            candidate = dict(pair_id=pair_id, agent_id=aid, thinking=thinking, family=profile.get('family'),
                             model_identity=model_identity, adapter=adapter, pool=pool, tier=tier, capabilities=caps,
                             default_thinking=thinking == agent.get('default_thinking', ''),
                             time_window_blocked=tw['blocked'], time_window_summary=tw['summary'],
                             time_window_rule_id=tw['rule_id'], specialty_authorities=agent_authorities,
                             authority_match=bool(selected_specialty and selected_specialty in agent_authorities),
                             authority_source='static' if selected_specialty and selected_specialty in agent_authorities else None,
                             baseline_source=profile.get('_profile_source'),
                             micro_bench_score=None,
                             **overlay)
            structural_reasons = ['complexity_floor'] if floor_blocked else []
            if aid in denied_set:
                structural_reasons.append('denied')
            if tier < gate_tier:
                structural_reasons.append('tier')
            structural_reasons.extend('cap:' + cap for cap in dict.fromkeys(cfg['requires'] + specialty_requires)
                           if caps.get(cap) is not True)
            if structural_reasons:
                reasons = structural_reasons[:]
                if tw['blocked']:
                    reasons.append('time_window')
                if overlay['pool_state'] == 'COOLDOWN':
                    reasons.append('cooldown')
                gated.append(dict(candidate, reason=reasons[0], reasons=reasons))
                continue
            rows, donor_rows, donor_source = _candidate_evidence_rows(
                grouped, aid, thinking, role, model_identity, agents, reg_mod, registry,
                dimension='quality', outcomes=outcomes, exact_arms=exact_arms, complexity_tier=execution_tier)
            sibling_quality_rows = None
            if donor_source == 'exact_arm':
                sibling_quality_rows = [
                    row for (row_aid, effort, action, row_model), bucket in grouped.items()
                    if row_aid == aid and effort != thinking and action == role
                    and (not model_identity or row_model in ('', model_identity))
                    for row in bucket
                    if (not adapter or not row.get('adapter') or row['adapter'] == adapter)
                ]
            _, duration_donors, duration_source = _candidate_evidence_rows(
                grouped, aid, thinking, role, model_identity, agents, reg_mod, registry,
                dimension='duration', exact_arms=exact_arms, complexity_tier=execution_tier)
            _, price_donors, price_source = _candidate_evidence_rows(
                grouped, aid, thinking, role, model_identity, agents, reg_mod, registry,
                dimension='price', exact_arms=exact_arms, complexity_tier=execution_tier)
            exact_local = exact_arms.get((model_identity, thinking, role, execution_tier), {}).get((aid, adapter), [])
            q_delta, _dur_scale, qw_scale = _thinking_adjust(thinking, agent.get('default_thinking', ''), cfg['min_tier'])
            prior_p = max(0.35, min(0.98, TIER_PRIORS.get(tier, TIER_PRIORS[1]) + q_delta))
            calibration = role_calibration.get(role, dict(g_role=1.0, g_role_sample_count=0, g_role_arm_count=0))
            evidence = _evidence(rows, outcomes, tier, _role_effort_prior(profile, role, thinking, inherit),
                                 profile['prior_api_eq_usd'] * qw_scale, prior_clean=prior_p,
                                 timeout_model=defaults['timeout_model'], now=cur,
                                 donor_rows=donor_rows, donor_source=donor_source, target_effort=thinking,
                                 duration_donor_rows=duration_donors, duration_donor_source=duration_source,
                                 exact_local_rows=exact_local, price_donor_rows=price_donors,
                                 price_donor_source=price_source, sibling_quality_rows=sibling_quality_rows,
                                 **calibration)
            bench_score = None
            if micro_bench_hints and evidence.get('local_rated_count') == 0:
                bench_score = _micro_bench_score(
                    micro_bench_hints, aid, agent.get('model'), thinking, execution_tier)
                if bench_score is not None:
                    prior_p_nudged = ((PRIOR_WEIGHT * prior_p + MICRO_BENCH_PRIOR_WEIGHT * bench_score)
                                      / (PRIOR_WEIGHT + MICRO_BENCH_PRIOR_WEIGHT))
                    evidence = _evidence(
                        rows, outcomes, tier, _role_effort_prior(profile, role, thinking, inherit),
                        profile['prior_api_eq_usd'] * qw_scale, prior_clean=prior_p_nudged,
                        timeout_model=defaults['timeout_model'], now=cur,
                        donor_rows=donor_rows, donor_source=donor_source, target_effort=thinking,
                        duration_donor_rows=duration_donors, duration_donor_source=duration_source,
                        exact_local_rows=exact_local, price_donor_rows=price_donors,
                        price_donor_source=price_source, sibling_quality_rows=sibling_quality_rows,
                        **calibration)
            pool_econ = pool_econ_map[pool]
            billing = agent.get('billing_mode') or pool_econ['billing_mode']
            if isinstance(billing, dict):
                billing = billing.get('billing_mode') or 'unknown'
            direct_api = round(evidence['base_api_eq_usd'], 4)
            if billing == 'api_key':
                sub_amortized, pricing_source = direct_api, 'api_key'
                # Clear subscription-only burn overlay flags on pay-as-you-go API pools
                # while keeping independent focus_allowed / focus_excluded gates intact.
                candidate.update(is_burn=False, burn_requested=False, burn_reason=None,
                                 lambda_pool=1.0, lambda_burn=1.0, lambda_normal=1.0, pool_lambda=1.0,
                                 expiring_credit=False)
            elif pool_econ['priced']:
                sub_amortized = round(direct_api * pool_econ['sub_rate'], 4)
                pricing_source = 'subscription_plan'
            else:
                sub_amortized, pricing_source = None, 'quota_fallback'
            candidate.update(evidence, qw=round(profile['qw'] * qw_scale, 4), billing_mode=billing,
                             direct_api_usd=direct_api, sub_amortized_usd=sub_amortized,
                             sub_efficiency_x=pool_econ['sub_efficiency_x'], pricing_source=pricing_source,
                             conserve=overlay['pool_state'] == 'CONSERVE',
                             recovery_probe=bool(evidence.get('health_state') == 'half_open'
                                                 and evidence.get('recovery_probe_eligible')),
                             recovery_probe_active=bool(evidence.get('health_state') == 'half_open'
                                                        and not evidence.get('recovery_probe_eligible')),
                             micro_bench_score=bench_score,
                             evidence_group=_evidence_group(evidence.get('local_rated_count', 0)))
            candidate['estimated_window_usage'] = estimate_window_usage(candidate)
            # Earned specialty authority: a model with no static authority but a strong,
            # healthy track record on this role must not be frozen out of --specialty routing.
            if (selected_specialty and not candidate['authority_match']
                    and evidence['n'] >= EARNED_AUTHORITY_MIN_N and evidence['local_rated_count'] >= EARNED_AUTHORITY_MIN_RATED_N
                    and evidence['local_p_clean'] >= EARNED_AUTHORITY_MIN_P_CLEAN and not evidence['degraded']):
                candidate.update(authority_match=True, authority_source='earned')
            _runtime_budget(candidate, role, override, cfg, complexity_tier=execution_tier)
            if overlay['pool_state'] == 'COOLDOWN' or tw['blocked']:
                reasons = []
                if tw['blocked']:
                    reasons.append('time_window')
                if overlay['pool_state'] == 'COOLDOWN':
                    reasons.append('cooldown')
                gated.append(dict(candidate, reason=reasons[0], reasons=reasons))
                continue
            candidates.append(candidate)
        return candidates, gated

    roles = {}
    evidence_rows = sorted((row for items in grouped.values() for row in items),
                           key=lambda row: (str(row.get('run_id') or ''), float(row.get('ts') or 0.0)))
    evidence_run_ids = {str(row.get('run_id') or '') for row in evidence_rows}
    decision_evidence_id = _decision_hash({
        'evidence': evidence_rows,
        'health': {key: value for key, value in outcomes.items() if str(key) in evidence_run_ids},
        'quota': snap,
        'reservations': ev.get('reservations') or ev.get('reservation_snapshot') or ev.get('pools'),
        'pricing': prices, 'economics': pool_econ_map,
    })
    empty_override = dict.fromkeys(OVERRIDE_FIELDS)
    prefer_agents = list(policy.get('prefer_agents') or [])
    for role, cfg in roles_cfg.items():
        if only_roles is not None and role not in only_roles:
            continue
        override = dict(empty_override, **(policy['role_overrides'].get(role) or {}))
        selected_specialty = override.get('specialty')
        # v1 complexity capability floor: a tier slice raises the per-role tier gate to
        # the slice's allocation band (L3 -> Tier 3+, L4 -> Tier 4 only) and marks a
        # role inapplicable when the slice sits below the role's own complexity floor.
        role_floor = fleet_metrics.resolve_complexity(cfg, role=role)['floor']
        if tier_filter == fleet_metrics.LOOKUP_TIER:
            min_tier_val = cfg.get('min_tier')
            valid_min_one = (isinstance(min_tier_val, int) and not isinstance(min_tier_val, bool)
                             and min_tier_val == 1)
            tier_applicable = (role == 'scout' or (role not in fleet_metrics._ROLE_COMPLEXITY_DEFAULTS
                                                  and valid_min_one))
            effective_min_tier = max(cfg['min_tier'], fleet_metrics._ALLOCATION_BANDS['L0'][0])
        elif tier_filter:
            tier_applicable = fleet_metrics._TIER_RANK[tier_filter] >= fleet_metrics._TIER_RANK[role_floor]
            effective_min_tier = max(cfg['min_tier'], fleet_metrics._ALLOCATION_BANDS[tier_filter][0])
        else:
            tier_applicable, effective_min_tier = True, cfg['min_tier']
        all_candidates, gated = build_candidates(role, override, min_tier=effective_min_tier,
                                                 floor_blocked=not tier_applicable)
        candidates = [c for c in all_candidates if not c['focus_excluded']]
        exclusion_reason = 'excluded_pool' if rule_mode == 'exclude' else 'focus_pool'
        gated.extend(dict(c, reason=exclusion_reason, reasons=[exclusion_reason])
                     for c in all_candidates if c['focus_excluded'])
        # Focus/exclude exhaustion fallback: recover a hard pool restriction only
        # when no eligible candidate remains and every permitted backend is cooled.
        focus_pool_exhausted = False
        _recovered_ids = set()
        if focus_rule is not None and not candidates:
            _all_cooled = False
            if rule_mode == 'only':
                _focus_allowed = list(focus_rule['agents'])
                _all_cooled = _focus_all_cooled(_focus_allowed, budget_mod, cur, snap=snap)
            elif any(g.get('reason') == 'excluded_pool' for g in gated):
                # Same backend universe as fleet-gate.py: all registered pools, not this role's slice.
                _non_excluded = _exclude_fallback_backends(agents, focus_rule['agents'], reg_mod)
                _all_cooled = bool(_non_excluded) and _focus_all_cooled(_non_excluded, budget_mod, cur, snap=snap)
            if _all_cooled:
                _recovered = []
                _remaining = []
                for _g in gated:
                    if _g.get('reason') == exclusion_reason:
                        _c = dict(_g)
                        _c.pop('reason', None)
                        _c.pop('reasons', None)
                        _c['focus_excluded'] = False
                        _recovered.append(_c)
                    else:
                        _remaining.append(_g)
                if _recovered:
                    candidates = _recovered
                    gated = _remaining
                    _recovered_ids = {c['pair_id'] for c in _recovered}
                    focus_pool_exhausted = True
        planned_family = roles.get('project-coding', {}).get('winner', {}).get('family')
        planned_family = planned_family if isinstance(planned_family, str) and planned_family else None
        write_family = planned_family or historical_write_family
        write_family_source = ('planned_project_coding' if planned_family else
                               'historical_ledger' if historical_write_family else None)
        blind_spot_applied = False
        if (role == 'review' and policy['blind_spot_review'] and write_family
                and any(c['family'] != write_family for c in candidates)):
            same = [c for c in candidates if c['family'] == write_family]
            if same:
                blind_spot_applied = True
                candidates = [c for c in candidates if c['family'] != write_family]
                gated.extend(dict(c, reason='same_family_review', reasons=['same_family_review']) for c in same)
        # decide() owns scoring, hard/relative qualification, burn eligibility and
        # every automatic ordering decision. Legacy fields below are projections only.
        effective_trial = dict(policy['auto_trial'], enabled=False, bonus_usd=0.0, bonus_loss=0.0)
        decision = decide(
            dict(role=role, cfg=cfg, complexity_tier=tier_filter,
                 effective_min_tier=effective_min_tier, prefer_authority=bool(selected_specialty),
                 specialty=selected_specialty, simulate_no_burn=simulate_no_burn),
            candidates, policy=policy, snapshot=decision_evidence_id, gated_out=gated,
            scoring=dict(trial=effective_trial, profiles=resolved_profiles, override=override,
                         base_quota=defaults['base_quota_usd'], cfg=cfg))
        eligible_candidates = decision['eligible_candidates']
        candidates = decision['qualified_candidates']
        gated = decision['gated_out']
        for candidate in eligible_candidates:
            candidate['is_pareto'] = not any(
                other['est_dur_s'] <= candidate['est_dur_s'] and other['p_clean'] >= candidate['p_clean']
                and (other['est_dur_s'] < candidate['est_dur_s'] or other['p_clean'] > candidate['p_clean'])
                for other in eligible_candidates)
        unconstrained_ec, unconstrained_loss = _rank(candidates, 'ec'), _rank(candidates, 'loss')
        for engine, ranked in (('ec', unconstrained_ec), ('loss', unconstrained_loss)):
            for rank, candidate in enumerate(ranked, 1):
                candidate['unconstrained_' + engine + '_rank'] = rank
        # Diagnostic rank annotations may exist on quality-gated rows too; they are
        # never included in decide().ordered_candidates.
        for engine, ranked in (('ec', _rank(eligible_candidates, 'ec')),
                               ('loss', _rank(eligible_candidates, 'loss'))):
            for rank, candidate in enumerate(ranked, 1):
                candidate['unconstrained_' + engine + '_rank'] = rank
        unconstrained_winner = unconstrained_ec[0] if unconstrained_ec else None
        authority_available = decision['authority_available']
        prefer_authority = decision['authority_partition_active']
        ec_rank = decision['ordered_candidates']
        loss_rank = _rank(candidates, 'loss', prefer_authority)
        auto = ec_rank[0] if ec_rank else None
        # prefer_agents remains accepted legacy configuration, but cannot override the
        # frozen automatic winner. A guided/manual pin is handled separately below.
        preferred_agent, prefer_applied = None, False
        winner, source, unavailable = auto, 'auto', None
        raw_pin = override['pin']
        pin_ignored_by_auto = bool(policy['mode'] == 'auto' and raw_pin)
        pin = None if policy['mode'] == 'auto' else raw_pin
        indexed = {c['pair_id']: c for c in candidates}  # qualified only: pins cannot bypass the envelope
        pinned = indexed.get(pin)
        stale = bool(pin and override['pin_set_at'] is not None and cur - override['pin_set_at'] > 7 * 86400)
        regret = None
        if pin:
            if pinned:
                winner, source = pinned, 'pin'
                regret = round(pinned['ec']['total'] - auto['ec']['total'], 3)
            else:
                blocked = next((c for c in gated if c['pair_id'] == pin), None)
                reasons = blocked['reasons'] if blocked else ['unregistered_pair']
                # Denial and capability/tier refusal precede cooldown fallback.
                if 'denied' in reasons:
                    source, unavailable = 'pin_blocked_gate', 'denied'
                elif any(reason in ('tier', 'complexity_floor') or reason.startswith('cap:') for reason in reasons):
                    source, unavailable = 'pin_blocked_gate', reasons[0]
                elif 'time_window' in reasons:
                    winner = indexed.get(override['cooldown_fallback']) or auto
                    source, unavailable = 'pin_fallback_time_window', 'time_window'
                elif 'cooldown' in reasons:
                    winner = indexed.get(override['cooldown_fallback']) or auto
                    source, unavailable = 'pin_fallback_cooldown', 'cooldown'
                else:
                    source, unavailable = 'pin_blocked_gate', reasons[0]
        if focus_pool_exhausted and winner is not None:
            source = 'focus_fallback_cooldown'
        resolution = dict(winner or {}, pair_id=winner['pair_id'] if winner else None, source=source,
                          focus_pool_exhausted=bool(focus_pool_exhausted and winner is not None),
                          regret_usd=regret, stale_pin=stale, pinned_pair_id=pin,
                          pin_ignored_by_auto=pin_ignored_by_auto, pinned_unavailable_reason=unavailable,
                          prefer_applied=bool(prefer_applied and source == 'auto'))
        authority_delta = (round(winner['ec']['total'] - unconstrained_winner['ec']['total'], 3)
                           if prefer_authority and winner and unconstrained_winner else None)
        roles[role] = dict(id=role, **copy.deepcopy(cfg), candidates=eligible_candidates, gated_out=gated,
                           decision=decision, snapshot_id=decision['snapshot_id'],
                           selected_specialty=selected_specialty, authority_available=authority_available,
                           specialty_fallback=bool(selected_specialty and not authority_available),
                           unconstrained_winner=unconstrained_winner['pair_id'] if unconstrained_winner else None,
                           authority_cost_delta_usd=authority_delta,
                           ec=dict(winner=ec_rank[0]['pair_id'] if ec_rank else None,
                                   ranked=[c['pair_id'] for c in ec_rank], diff_sentence=_diff(ec_rank, 'ec')),
                           loss=dict(winner=loss_rank[0]['pair_id'] if loss_rank else None,
                                     ranked=[c['pair_id'] for c in loss_rank], diff_sentence=_diff(loss_rank, 'loss')),
                           auto_winner=auto['pair_id'] if auto else None, winner=resolution,
                           focus_pool_exhausted=bool(focus_pool_exhausted and winner is not None),
                           preferred_agent=preferred_agent, prefer_applied=prefer_applied,
                           effective_min_tier=effective_min_tier, role_floor=role_floor,
                           tier_applicable=tier_applicable)
        if role == 'review':
            roles[role].update(write_family=write_family,
                               write_family_source=write_family_source,
                               excluded_write_family=write_family if blind_spot_applied else None,
                               burn_exempt=True)
        if cfg['mode'] == 'write':
            inspector_override = dict(empty_override, **policy['role_overrides']['review'])
            inspector_override['specialty'] = selected_specialty
            reviewers, _ = build_candidates('review', inspector_override)
            roles[role]['inspector'] = _burn_inspector(
                winner, all_candidates, reviewers, role, override, inspector_override,
                policy, dict(defaults, agent_profiles=resolved_profiles), agents,
                bool(focus_rule is not None and rule_mode == 'only' and not simulate_no_burn),
                simulate_no_burn=simulate_no_burn, cfg=cfg,
                focus_mode=rule_mode if focus_rule is not None else None,
                inspector_min_tier=(fleet_metrics._ALLOCATION_BANDS[tier_filter][0]
                                    if tier_filter == 'L4' else None))
    collected = snap.get('collected_at')
    rules = policy.get('time_windows', [])
    local_dt = datetime.fromtimestamp(cur).astimezone()
    off = local_dt.strftime('%z')
    off_fmt = f'{off[:3]}:{off[3:]}' if len(off) == 5 else off
    tz_abbr = local_dt.tzname() or 'local'
    time_window_status = dict(evaluated_at=round(cur, 3),
                              server_tz=f'{tz_abbr} ({off_fmt})' if off_fmt else tz_abbr,
                              server_local_time=local_dt.strftime('%H:%M'),
                              active_rule_ids=[r['id'] for r in rules if is_time_window_active(r, now=cur)],
                              blocked_agents={}, blocked_pools={})
    for key, targets in (
            ('blocked_agents', ((aid, aid, agent.get('pool', '')) for aid, agent in agents.items())),
            ('blocked_pools', ((pool, '', pool) for pool in sorted({a.get('pool') for a in agents.values() if a.get('pool')})))):
        for target, aid, pool in targets:
            info = evaluate_time_windows(rules, aid, pool, now=cur)
            if info['blocked']:
                time_window_status[key][target] = {k: v for k, v in info.items() if k != 'blocked'}
    proposals_state = load_taxonomy_proposals()
    known_taxonomy = _taxonomy_known(policy)
    taxonomy_proposals = dict(
        pending=[p for p in proposals_state['proposals']
                 if (p['kind'], p['id']) not in known_taxonomy],
        suggested=discover_taxonomy_suggestions(runs, policy, registry, proposals_state))
    result = dict(ok=True, version=1, now=cur, mode=policy['mode'], live_engine=policy['live_engine'],
                  time_window_status=time_window_status, taxonomy_proposals=taxonomy_proposals,
                  policy=policy, policy_version=POLICY_VERSION,
                  simulate_no_burn=simulate_no_burn, role_order=list(roles_cfg), roles=roles,
                  builtin_roles=list(ROLES), builtin_specialties=list(_defaults()['specialty_catalog']),
                  window_days=30, prior_weight=PRIOR_WEIGHT, tier_priors=TIER_PRIORS,
                  latest_write_family=historical_write_family, specialty_catalog=copy.deepcopy(catalog),
                  timeout_model=copy.deepcopy(defaults['timeout_model']),
                  economics=dict(usd_cny_rate=eff_fx, fx_spot_rate=spot_cny, fx_fee_pct=round(fee_pct, 2),
                                 fx_source=fx_source, fx_fetched_at=fx_fetched_at,
                                 fx_manual=manual_fx is not None,
                                 fx_spot_rates=spot_rates, fx_effective_rates=eff_rates,
                                 currencies=list(SUPPORTED_CURRENCIES), pools=pool_econ_map),
                  budget=dict(collected_at=collected if _number(collected) else None,
                              stale=bool(ev.get('stale', True)), focus_pool=focus, focus_rule=focus_rule))
    if tier_filter:
        result['complexity_tier'] = tier_filter
    if prepared.get('validate_json', True):
        json.dumps(result, allow_nan=False)
    return result


_LADDER_TIERS = (
    {'id': 'L1', 'min_tier': 1},
    {'id': 'L2', 'min_tier': 2},
    {'id': 'L3', 'min_tier': 3},
    {'id': 'L4', 'min_tier': 4},
)

# Canonical built-in (tier, role) cells; every cell counts once toward coverage.
_LADDER_CELLS = (
    ('L1', 'scout'), ('L1', 'fast-task'),
    ('L2', 'scout'), ('L2', 'fast-task'), ('L2', 'project-coding'),
    ('L3', 'project-coding'), ('L3', 'review'), ('L3', 'advisor'),
    ('L4', 'project-coding'), ('L4', 'review'), ('L4', 'advisor'),
)

# Each pillar shows exactly one cell: the first listed cell the agent is assessed in.
_LADDER_PILLARS = (
    ('fast', (('L1', 'fast-task'), ('L1', 'scout'), ('L2', 'fast-task'), ('L2', 'scout'))),
    ('code_l2', (('L2', 'project-coding'),)),
    ('code_l3', (('L3', 'project-coding'),)),
    ('review', (('L3', 'review'), ('L3', 'advisor'))),
    ('frontier_l4', (('L4', 'project-coding'), ('L4', 'review'), ('L4', 'advisor'))),
)

_LADDER_DEFAULT_CLASS = 'project-coding'
ESTABLISHED_MIN_RATED = 8
_EVIDENCE_GROUP_ORDER = {'established': 0, 'provisional': 1, 'estimated': 2}

_EC_BREAKDOWN_KEYS = ('quota', 'cash', 'wait', 'timeout', 'rework', 'takeover')


def _evidence_group(local_rated_count):
    """Evidence label from applicable local ratings only; runs and donors never count."""
    if local_rated_count >= ESTABLISHED_MIN_RATED:
        return 'established'
    return 'provisional' if local_rated_count >= 1 else 'estimated'


def _ladder_reliability(candidate):
    """Confidence-adjusted reliability (100 * p_safe) under the class's standard budget.

    The pair's recommended timeout for this class is the standard budget, so a live
    timeout_s override changes dispatch p_rank without moving the reliability display.
    Structurally gated pairs carry no evidence and return None.
    """
    model, p_lower = candidate.get('duration_model'), candidate.get('p_lower')
    if not isinstance(model, dict) or not _finite_number(p_lower):
        return None
    p_safe = (1.0 - _survival(model, candidate['recommended_timeout_s'])) * p_lower
    rated = int(candidate.get('local_rated_count') or 0)
    return dict(pair_id=candidate['pair_id'], agent_id=candidate['agent_id'], thinking=candidate['thinking'],
                tier=candidate['tier'], pool=candidate['pool'], family=candidate.get('family'),
                reliability_score=round(100.0 * p_safe, 1), evidence_group=_evidence_group(rated),
                local_run_count=int(candidate.get('local_run_count') or 0), local_rated_count=rated)


def _reliability_sort_key(entry):
    # Orders by the displayed score so equal-looking rows fall through to rating count.
    return (_EVIDENCE_GROUP_ORDER[entry['evidence_group']], -entry['reliability_score'],
            -entry['local_rated_count'], entry['agent_id'], entry['pair_id'])


def _role_reliability(role_result):
    """One representative variant per agent, in reliability order; evidence is never pooled.

    The variant with the most local evidence represents the agent (then its default effort),
    so an untested higher effort never hides the variant that was actually used and rated.

    Covers every pair with evidence, including quality-excluded or temporarily gated ones:
    reliability describes the pair, not whether it may be dispatched right now.
    """
    best = {}
    for candidate in list(role_result['candidates']) + list(role_result['gated_out']):
        entry = _ladder_reliability(candidate)
        if entry is None:
            continue
        key = (-entry['local_rated_count'], -entry['local_run_count'],
               not candidate.get('default_thinking'), entry['pair_id'])
        if entry['agent_id'] not in best or key < best[entry['agent_id']][0]:
            best[entry['agent_id']] = (key, entry)
    return sorted((entry for _, entry in best.values()), key=_reliability_sort_key)


def _ladder_excluded(role_result):
    """decide() exclusions grouped per agent and reason; never competing ranked entries."""
    detail = {row.get('pair_id'): row for row in role_result['gated_out']}
    groups = {}
    for pair_id, reason in sorted(role_result['decision']['excluded_reasons'].items()):
        row = detail.get(pair_id) or {}
        agent_id = row.get('agent_id') or pair_id.split(':', 1)[0]
        group = groups.setdefault((agent_id, reason), dict(
            agent_id=agent_id, pool=row.get('pool'), reason=reason, pair_ids=[],
            cooldown_hours_left=row.get('cooldown_hours_left')))
        group['pair_ids'].append(pair_id)
    return [groups[key] for key in sorted(groups)]


def build_dispatch_ladder(budget_mod, reg_mod, *, policy=None, simulate_no_burn=False,
                          conv_id=None, now=None, live_fx=None, observed_30d_api_usd=None,
                          observed_30d_main_api_usd=None) -> dict:
    """4-tier x role ladder: evidence-aware reliability plus authoritative EC dispatch order.

    The two views stay separate. Reliability (cell['reliability'], agents, reliability_order)
    is 100 * p_safe under the standard class budget, ordered by evidence group first. Dispatch
    (cell['candidates']) repeats decide().ordered_candidates verbatim. Coverage is a plain
    count of assessed cells and never feeds either ordering.

    Runs the authoritative evaluate_routing engine once per complexity tier under
    identical policy, gate context (conv_id), timestamp and FX/observed-spend inputs.
    Undiscounted pre-burn EC (ec_base) is computed directly per candidate from its own
    non-burn lambda (max(lambda_normal, lambda_pool)), preserving burst-guard and
    CONSERVE penalties >= 1.0 so ec_base >= ec always holds without counterfactual
    cross-candidate escalation spillover. Within each cell decide()'s pair
    ranking selects ONE winning variant per agent_id — variant evidence (n, p_clean,
    durations, EC, loss) is never pooled across thinking levels.
    """
    if type(simulate_no_burn) is not bool:
        raise ValueError('simulate_no_burn must be a boolean')
    cur = time.time() if now is None else now
    if not _number(cur):
        raise ValueError('Invalid now')
    common = dict(policy=policy, conv_id=conv_id, now=cur, live_fx=live_fx,
                  observed_30d_api_usd=observed_30d_api_usd,
                  observed_30d_main_api_usd=observed_30d_main_api_usd)
    # One ledger/registry/budget load serves all tiers; only the final payload is validated.
    prepared = dict(prepare_routing_inputs(budget_mod, reg_mod, **common), validate_json=False)
    live_by_tier = {}
    for t in _LADDER_TIERS:
        tid = t['id']
        live_by_tier[tid] = evaluate_routing(budget_mod, reg_mod, simulate_no_burn=simulate_no_burn,
                                             complexity_tier=tid, _prepared=prepared, **common)

    # Un-sliced evaluation: whole-class evidence behind the row headline.
    pooled_roles = evaluate_routing(budget_mod, reg_mod, simulate_no_burn=simulate_no_burn,
                                    _prepared=prepared, **common)['roles']

    first = live_by_tier['L1']
    live_engine = 'expected_cost'
    effective_policy = first['policy']
    role_overrides = effective_policy.get('role_overrides') or {}
    role_order = list(first['role_order'])

    tiers = [dict(t) for t in _LADDER_TIERS]
    roles = [{'id': rk, 'label': first['roles'][rk]['label'], 'mode': first['roles'][rk]['mode'],
              'min_tier': first['roles'][rk]['min_tier'], 'floor': first['roles'][rk]['role_floor']}
             for rk in role_order]

    grid = {}
    for t in _LADDER_TIERS:
        tid = t['id']
        grid[tid] = {}
        for rk in role_order:
            live_role = live_by_tier[tid]['roles'][rk]
            effective_min_tier = int(live_role['effective_min_tier'])
            role_floor = live_role['role_floor']
            # Built-in ladder applicability follows canonical tier workload bands
            # (L1: scout/fast-task; L2: +project-coding; L3/L4: project-coding/review/
            # advisor at Tier>=3 / Tier 4), while custom roles follow their floor.
            if rk in ROLES:
                applicable = bool(live_role['tier_applicable'] and (tid, rk) in _LADDER_CELLS)
            else:
                applicable = bool(live_role['tier_applicable'])
            override = role_overrides.get(rk) or {}
            pinned = override.get('pin')
            active_winner_pair_id = (live_role.get('winner') or {}).get('pair_id')

            by_pair = {c['pair_id']: c for c in live_role['candidates']}
            # Dispatch Ladder consumes decide().ordered_candidates verbatim (all pairs,
            # no per-agent deduplication); quality exclusions never re-enter.
            decision = live_role['decision']
            ordered_pids = [c['pair_id'] for c in decision['ordered_candidates']]
            decision_rank = {pid: idx + 1 for idx, pid in enumerate(ordered_pids)}
            deduped = [by_pair[pid] for pid in ordered_pids if pid in by_pair]

            # EC already contains applied_lambda exactly once. burn_credit explains the
            # discount and is used only to reconstruct the undiscounted comparison.
            ecs, ec_bases, quota_bases, burn_credits, trial_credits, rank_ecs = ([] for _ in range(6))
            for c in deduped:
                ec_d = c['ec']
                ec_val = float(ec_d['unsubsidized_total'])
                quota_live = float(ec_d['quota'])
                burn_credit = 0.0 if simulate_no_burn else round(float(c.get('burn_credit', 0.0)), 4)
                quota_base = quota_live + burn_credit
                ec_base_val = ec_val + burn_credit
                tc_val = 0.0
                ecs.append(ec_val)
                ec_bases.append(ec_base_val)
                quota_bases.append(quota_base)
                burn_credits.append(burn_credit)
                trial_credits.append(tc_val)
                rank_ecs.append(ec_val)

            winner_ec = ecs[0] if ecs else 0.0
            win_quota_base = quota_bases[0] if quota_bases else 0.0
            win_burn_credit = burn_credits[0] if burn_credits else 0.0
            win_trial_credit = trial_credits[0] if trial_credits else 0.0
            win_rank_ec = rank_ecs[0] if rank_ecs else 0.0

            candidates = []
            for idx, raw_c in enumerate(deduped):
                ec_val, ec_base_val = ecs[idx], ec_bases[idx]
                burn_credit, tc_val, rank_ec_val = burn_credits[idx], trial_credits[idx], rank_ecs[idx]
                rank = idx + 1
                burn_reason = ((raw_c.get('burn_reason') or None)
                               if not simulate_no_burn and burn_credit > 0 else None)
                p_clean = raw_c['p_clean']
                est_dur_s = raw_c['est_dur_s']
                deadline_s = raw_c.get('effective_deadline_s') or live_role['deadline_s']
                reliability = _ladder_reliability(raw_c)
                delta_to_winner = 0.0 if rank == 1 else round(ec_val - winner_ec, 4)
                if rank == 1:
                    vs_winner_delta = None
                else:
                    win_ec_d = deduped[0]['ec']
                    raw_parts = {'quota': quota_bases[idx] - win_quota_base}
                    for key in ('cash', 'wait', 'timeout', 'rework', 'takeover'):
                        raw_parts[key] = raw_c['ec'][key] - win_ec_d[key]
                    # Signed credit deltas: negative of (candidate - winner) so that
                    # larger winner discounts yield positive credit components.
                    raw_parts['burn_credit'] = -(burn_credit - win_burn_credit)
                    vs_winner_delta = {key: round(val, 4) for key, val in raw_parts.items()}
                    net_ec = round(ec_val - winner_ec, 4)
                    # Fold any sub-mill 4-dec rounding residual into the largest term
                    # so the seven cost deltas sum cleanly to net_ec without double-count.
                    resid = round(net_ec - sum(vs_winner_delta.values()), 4)
                    if resid:
                        biggest = max(vs_winner_delta, key=lambda k: abs(vs_winner_delta[k]))
                        vs_winner_delta[biggest] = round(vs_winner_delta[biggest] + resid, 4)
                    trial_d = round(-(tc_val - win_trial_credit), 4)
                    vs_winner_delta['trial_credit'] = trial_d
                    vs_winner_delta['net_ec'] = net_ec
                    vs_winner_delta['net_rank_ec'] = round(net_ec + trial_d, 4)
                candidates.append(dict(
                    pair_id=raw_c['pair_id'], agent_id=raw_c['agent_id'],
                    thinking=raw_c['thinking'], pool=raw_c['pool'], family=raw_c.get('family'),
                    tier=raw_c['tier'], rank=rank, decision_rank=decision_rank[raw_c['pair_id']],
                    n=raw_c['n'], local_run_count=reliability['local_run_count'],
                    local_rated_count=reliability['local_rated_count'],
                    reliability_score=reliability['reliability_score'],
                    evidence_group=reliability['evidence_group'],
                    qualification_status=raw_c['qualification_status'],
                    p_clean=p_clean, est_dur_s=est_dur_s, deadline_s=deadline_s,
                    ec=ec_val, ec_base=ec_base_val, rank_ec=rank_ec_val, quota_base=quota_bases[idx],
                    burn_credit=burn_credit, burn_reason=burn_reason, trial_credit=tc_val,
                    diagnostic_loss=float(raw_c['diagnostic_loss']),
                    pool_state=raw_c.get('pool_state'), burst_guarded=bool(raw_c.get('burst_guarded')),
                    is_burn=bool(burn_credit > 0), lambda_pool=raw_c.get('lambda_pool'),
                    lambda_normal=raw_c.get('lambda_normal'),
                    burn_ineligible_reason=raw_c.get('burn_ineligible_reason'),
                    pricing_source=raw_c.get('pricing_source'),
                    delta_to_winner=delta_to_winner,
                    near_tie=bool(raw_c.get('near_tie')),
                    tie_break_reason=raw_c.get('tie_break_reason'),
                    diff_explanation=(raw_c.get('tie_break_reason') if rank > 1 else None),
                    is_winner=bool(rank == 1),
                    is_pinned=bool(pinned and raw_c['pair_id'] == pinned),
                    is_active=bool(active_winner_pair_id is not None
                                   and raw_c['pair_id'] == active_winner_pair_id),
                    vs_winner_delta=vs_winner_delta,
                    ec_breakdown={key: raw_c['ec'][key] for key in _EC_BREAKDOWN_KEYS + ('trial_credit',)},
                ))
            grid[tid][rk] = dict(
                tier=tid, role=rk, applicable=applicable, effective_min_tier=effective_min_tier,
                role_floor=role_floor, pinned=pinned, active_winner_pair_id=active_winner_pair_id,
                snapshot_id=decision['snapshot_id'], ordered_pair_ids=ordered_pids,
                reliability=_role_reliability(live_role) if applicable else [],
                excluded=_ladder_excluded(live_role) if applicable else [],
                candidates=candidates,
                winner=candidates[0] if candidates else None,
                runner_up=candidates[1] if len(candidates) > 1 else None,
            )

    applicable_cells = [(t['id'], rk) for t in _LADDER_TIERS for rk in role_order
                        if grid[t['id']][rk]['applicable']]
    classes = {rk: _role_reliability(pooled_roles[rk]) for rk in role_order}
    cell_rows = {f'{tid}:{rk}': grid[tid][rk]['reliability'] for tid, rk in applicable_cells}

    agent_meta, class_map, cell_map, dispatch_map = {}, {}, {}, {}
    for target, source in ((class_map, classes), (cell_map, cell_rows)):
        for key, rows in source.items():
            for row in rows:
                aid = row['agent_id']
                meta = agent_meta.setdefault(aid, dict(pool=row['pool'], family=row['family'], max_tier=1))
                if isinstance(row['tier'], int):
                    meta['max_tier'] = max(meta['max_tier'], row['tier'])
                target.setdefault(aid, {})[key] = row
    for tid, rk in applicable_cells:
        for cand in grid[tid][rk]['candidates']:
            dispatch_map.setdefault(cand['agent_id'], {})[f'{tid}:{rk}'] = cand

    # Server-owned orderings per class and per cell; agents without an entry go last.
    reliability_order = {}
    for key, rows in dict(classes, **cell_rows).items():
        assessed = [row['agent_id'] for row in rows]
        reliability_order[key] = assessed + sorted(set(agent_meta) - set(assessed))

    shown = ('pair_id', 'thinking', 'reliability_score', 'evidence_group', 'local_run_count', 'local_rated_count')
    agents = []
    for aid in reliability_order[_LADDER_DEFAULT_CLASS]:
        cells = {key: dict({field: row[field] for field in shown},
                           dispatch_rank=(dispatch_map.get(aid, {}).get(key) or {}).get('rank'))
                 for key, row in cell_map.get(aid, {}).items()}
        pillars = []
        for pid, options in _LADDER_PILLARS:
            drill = next(((tid, rk) for tid, rk in options if f'{tid}:{rk}' in cells), None)
            pillars.append(dict(id=pid, eligible=drill is not None,
                                drill_tier=drill[0] if drill else None, drill_role=drill[1] if drill else None))
        dispatched = list(dispatch_map.get(aid, {}).values())
        agents.append(dict(
            agent_id=aid, **agent_meta[aid],
            classes={key: {field: row[field] for field in shown} for key, row in class_map.get(aid, {}).items()},
            cells=cells, pillars=pillars,
            covered_cells=len(cells), total_cells=len(applicable_cells),
            wins_count=sum(1 for c in dispatched if c['rank'] == 1),
            top2_count=sum(1 for c in dispatched if c['rank'] <= 2),
        ))

    out = {
        'ok': True, 'live_engine': live_engine, 'policy_version': POLICY_VERSION,
        'simulate_no_burn': bool(simulate_no_burn),
        'tiers': tiers, 'roles': roles, 'grid': grid, 'agents': agents,
        'default_class': _LADDER_DEFAULT_CLASS, 'reliability_order': reliability_order, 'generated_at': cur,
    }
    json.dumps(out, allow_nan=False)
    return out


def pick_quota_fallback(budget_mod, reg_mod, *, failed_agent="", failed_pool="", mode="read-only", role="", specialty=None, conv_id=None, allow_unverified_readonly=False, now=None, stateful=False, exclude_pools=None, failed_pools=None, exclude_pool=None, complexity_tier='', simulate_no_burn=False):
    """Pick a healthy fallback agent after a quota/5h hit on any pool.

    Excludes the failed pool/agent and cooled pools, enforces verified
    read-only adapters, respects focus_pool unless every focused pool is
    in cooldown (then focus_relaxed=True), and prefers an explicit role
    cooldown_fallback when healthy. A complexity_tier (L1..L4) re-applies the
    v1 capability floor (L3 -> Tier 3+, L4 -> Tier 4 only) to every replacement,
    including a configured cooldown_fallback; no qualifying pair means handoff.
    """
    tier_arg = complexity_tier or ''
    if tier_arg not in ('', 'all', *fleet_metrics.ALL_COMPLEXITY_TIERS):
        return {"ok": False, "reason": "routing evaluation failed: Invalid complexity_tier", "focus_relaxed": False}
    tier_arg = tier_arg if tier_arg in fleet_metrics.ALL_COMPLEXITY_TIERS else ''
    cur = time.time() if now is None else now
    mode_n = str(mode or "read-only").strip().lower()
    if mode_n not in ("read-only", "write"):
        mode_n = "write" if mode_n == "write" else "read-only"
    # Resolve effective role
    try:
        policy = load_policy(reg_mod)
        table = role_table(policy)
    except Exception:
        table = dict(ROLES)
        policy = {}
    raw_role = str(role or "").strip()
    canon = normalize_role(raw_role)[0]
    if canon and canon in table:
        effective_role = canon
    elif raw_role and raw_role in table:
        effective_role = raw_role
    else:
        effective_role = "project-coding" if mode_n == "write" else "review"
    try:
        catalog = dict(_defaults()['specialty_catalog'], **(policy.get('custom_specialties') or {}))
        if specialty is not None and specialty not in catalog:
            raise ValueError(f'unknown specialty: {specialty}')
        result = evaluate_routing(
            budget_mod, reg_mod, conv_id=conv_id, now=cur, only_roles=[effective_role],
            simulate_no_burn=simulate_no_burn,
            role_overrides={effective_role: {'specialty': specialty}} if specialty else None,
            **({'complexity_tier': tier_arg} if tier_arg else {}))
    except Exception as exc:
        return {"ok": False, "reason": f"routing evaluation failed: {exc}", "focus_relaxed": False}
    role_result = (result.get("roles") or {}).get(effective_role) or {}
    candidates = list((role_result.get("decision") or {}).get("ordered_candidates") or [])
    # Defense in depth: never let a sub-floor pair through, even from an older/patched evaluator.
    tier_gate = 0
    if tier_arg:
        _cfg_min = (table.get(effective_role) or {}).get('min_tier')
        tier_gate = max(_cfg_min if isinstance(_cfg_min, int) and not isinstance(_cfg_min, bool) else 0,
                        fleet_metrics._ALLOCATION_BANDS[tier_arg][0])
        if isinstance(role_result.get('effective_min_tier'), int):
            tier_gate = max(tier_gate, role_result['effective_min_tier'])
        if role_result.get('tier_applicable') is False:
            candidates = []
        candidates = [c for c in candidates if isinstance(c.get('tier'), int) and c['tier'] >= tier_gate]
    # Excluded pools: failed_pool may be comma-separated; also exclude_pools/failed_pools
    _excluded = set()
    for _src in (failed_pool, failed_pools, exclude_pools, exclude_pool):
        if _src is None:
            continue
        if isinstance(_src, (list, tuple, set)):
            for _item in _src:
                for _part in str(_item or "").split(","):
                    if _part.strip():
                        _excluded.add(_part.strip())
        else:
            for _part in str(_src or "").split(","):
                if _part.strip():
                    _excluded.add(_part.strip())
    failed_pool_n = ",".join(sorted(_excluded))
    failed_agent_n = str(failed_agent or "").strip()
    # Exclude failed pool/agent and any cooled pool
    filtered = []
    for c in candidates:
        if c.get("pool") in _excluded:
            continue
        if failed_agent_n and c.get("agent_id") == failed_agent_n:
            continue
        if c.get("pool_state") == "COOLDOWN":
            continue
        filtered.append(c)
    if mode_n == "read-only":
        # Automatic read-only fallback is unconditional: never inherit opt-in.
        filtered = [c for c in filtered if (c.get("capabilities") or {}).get("readonly_verified") is True]
    if stateful:
        _acaps = getattr(reg_mod, 'ADAPTER_CAPABILITIES', getattr(reg_mod, 'ADAPTER_CAPS', {})) or {}
        def _stateful_ok(c):
            caps = _acaps.get(c.get("adapter"), {}) if isinstance(_acaps, dict) else {}
            if not isinstance(caps, dict):
                return False
            v = caps.get('stateful_ok', caps.get('stateful_resume'))
            return v is True
        filtered = [c for c in filtered if _stateful_ok(c)]
    if not filtered:
        tier_note = f" at {tier_arg} (Tier {tier_gate}+ required; handoff required)" if tier_arg else ""
        miss = {"ok": False, "reason": f"no healthy fallback available for role '{effective_role}'{tier_note} (failed pool '{failed_pool_n}' excluded)", "focus_relaxed": bool(role_result.get("focus_pool_exhausted"))}
        if tier_arg:
            miss.update(complexity_tier=tier_arg, min_tier=tier_gate, handoff_required=True)
        return miss
    # Preserve the canonical Decision's qualified ordering; excluded pairs never re-enter.
    chosen = filtered[0]
    reason = f"top ranked eligible candidate for role '{effective_role}' by live engine"
    # Prefer explicit cooldown_fallback if configured and healthy on a different pool
    try:
        cf = ((policy.get("role_overrides") or {}).get(effective_role) or {}).get("cooldown_fallback")
    except Exception:
        cf = None
    if cf:
        cf_match = next((c for c in filtered if c.get("pair_id") == cf or c.get("agent_id") == cf), None)
        if cf_match is not None:
            chosen = cf_match
            reason = f"explicit cooldown_fallback '{cf}' for role '{effective_role}'"
        elif tier_arg:
            reason += f" (cooldown_fallback '{cf}' skipped: below {tier_arg} Tier {tier_gate}+ gate or unhealthy)"
    # focus_relaxed means the hard only/exclude restriction was actually lifted.
    focus_relaxed = bool(role_result.get("focus_pool_exhausted"))
    budget_gate = result.get("budget") or {}
    focus_rule = _normalize_gate_rule(budget_gate.get("focus_rule") or budget_gate.get("focus_pool"))
    if focus_rule:
        chosen_pool = chosen.get("pool") or ""
        try:
            gate_tok = reg_mod.pool_to_gate_backend(chosen_pool)
        except Exception:
            gate_tok = {"gpt-pi": "pi", "gpt-omp": "omp"}.get(chosen_pool, chosen_pool)
        chosen_in_list = chosen_pool in focus_rule['agents'] or gate_tok in focus_rule['agents']
        if focus_rule['mode'] == 'exclude':
            focus_relaxed = bool(chosen_in_list and role_result.get("focus_pool_exhausted"))
        else:
            allowed = focus_rule['agents']
            if not chosen_in_list:
                # Outside focus: relaxed only if all focused pools cooled.
                if role_result.get("focus_pool_exhausted"):
                    focus_relaxed = True
                else:
                    _all_c = list(role_result.get("candidates") or []) + list(role_result.get("gated_out") or [])
                    _pool_states = {}
                    for _cc in _all_c:
                        if _cc.get("pool"):
                            _pool_states.setdefault(_cc.get("pool"), _cc.get("pool_state"))
                    _gate2pool = {"pi": "gpt-pi", "omp": "gpt-omp"}
                    _local_all = bool(allowed) and all(
                        _pool_states.get(_gate2pool.get(str(_a).strip().lower(), str(_a).strip().lower())) == "COOLDOWN"
                        or _pool_states.get(str(_a).strip().lower()) == "COOLDOWN"
                        for _a in allowed)
                    focus_relaxed = bool(_local_all)
            elif not role_result.get("focus_pool_exhausted"):
                focus_relaxed = False
    # Registry lookup for route/model
    route = ""
    model = chosen.get("model_identity") or ""
    try:
        registry = _registry(reg_mod)
        agent_entry = (registry.get("agents") or {}).get(chosen.get("agent_id") or "", {})
        route = agent_entry.get("route") or chosen.get("adapter") or ""
        model = agent_entry.get("model") or model
    except Exception:
        route = chosen.get("adapter") or ""
    return {
        "ok": True,
        "agent_id": chosen.get("agent_id"),
        "pool": chosen.get("pool"),
        "route": route,
        "model": model,
        "thinking": chosen.get("thinking") or "",
        "reason": reason,
        "focus_relaxed": bool(focus_relaxed),
        **({"complexity_tier": tier_arg, "min_tier": tier_gate, "tier": chosen.get("tier")} if tier_arg else {}),
    }


# Canonical fallback name used by callers; retain pick_quota_fallback for compatibility.
select_fallback = pick_quota_fallback


EXPLORE_MAX_EC_DELTA = 0.15
EXPLORE_MAX_N = 3
# Under a specialty-authority preference, an auto-trial-eligible (or user_auto) low-sample
# candidate may be hinted across the wider band so unknown models never starve at n = 0.
EXPLORE_TRIAL_MAX_N = 5
EXPLORE_TRIAL_MAX_EC_DELTA = 0.60


def _finite_number(value):
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value))


def _pick_explore_candidate(selected, winner, *, role, hard_timeout, mode,
                            complexity_tier='', owns_count=None):
    """Advisory rotation hint: the healthiest low-sample cross-pool candidate
    whose EC is close to the winner's. Purely informational; routing unchanged."""
    if not winner or not isinstance(selected.get('candidates'), list):
        return None
    winner_ec = (winner.get('ec') or {}).get('rank_total')
    if not _finite_number(winner_ec):
        winner_ec = (winner.get('ec') or {}).get('total')
    if not _finite_number(winner_ec):
        return None
    winner_ec = float(winner_ec)
    prefer_authority = bool(selected.get('selected_specialty') and selected.get('authority_available'))
    best = None
    for cand in selected['candidates']:
        if not isinstance(cand, dict):
            continue
        if cand.get('pair_id') == winner.get('pair_id') or cand.get('agent_id') == winner.get('agent_id'):
            continue
        pool = cand.get('pool')
        trial_ok = bool(prefer_authority and not cand.get('authority_match')
                        and (cand.get('is_trial') is True or cand.get('baseline_source') == 'user_auto')
                        and not cand.get('degraded'))
        if not pool or (pool == winner.get('pool') and not trial_ok):
            continue
        if (cand.get('focus_allowed') is False or cand.get('time_window_blocked')
                or cand.get('cooldown_hours_left') or cand.get('burst_guarded')
                or cand.get('pool_state') == 'COOLDOWN'):
            continue
        if mode == 'read-only' and (cand.get('capabilities') or {}).get('readonly_verified') is not True:
            continue
        n = cand.get('n')
        if not _finite_number(n) or n >= (EXPLORE_TRIAL_MAX_N if trial_ok else EXPLORE_MAX_N):
            continue
        cand_ec = (cand.get('ec') or {}).get('rank_total')
        if not _finite_number(cand_ec):
            cand_ec = (cand.get('ec') or {}).get('total')
        if not _finite_number(cand_ec) or cand_ec > winner_ec + (
                EXPLORE_TRIAL_MAX_EC_DELTA if trial_ok else EXPLORE_MAX_EC_DELTA) + 1e-12:
            continue
        key = (float(cand_ec), float(n), str(cand.get('pair_id') or ''))
        if best is None or key < best[0]:
            best = (key, cand, float(cand_ec))
    if best is None:
        return None
    _, cand, cand_ec = best
    argv = [_cli_name(), cand['agent_id'], '<label>',
            '--write' if mode == 'write' else '--read-only', '--role', role]
    if complexity_tier:
        argv += ['--complexity-tier', complexity_tier]
    if isinstance(owns_count, int) and not isinstance(owns_count, bool) and owns_count > 0:
        argv += ['--owns-count', str(owns_count)]
    if cand.get('thinking'):
        argv += ['--thinking', cand['thinking']]
    argv += ['-t', str(hard_timeout), '--dynamic-timeout']
    if mode == 'write':
        argv += ['-s', '/tmp/agy-del-<topic>']
    argv += ['--', '<prompt>']
    command = ' '.join(shlex.quote(arg) for arg in argv)
    return {'pair_id': cand.get('pair_id'), 'agent_id': cand.get('agent_id'),
            'thinking': cand.get('thinking'), 'pool': cand.get('pool'),
            'family': cand.get('family'), 'n': int(cand['n']),
            'ec': round(cand_ec, 4), 'ec_delta': round(cand_ec - winner_ec, 4),
            'suggested_cmd': command}


def routing_complexity(policy, role, *, specialty=None, owns_count=None, complexity_tier=''):
    """Resolve a plan's v1 complexity and the tier evaluate_routing must gate on.

    Returns (resolved, eval_tier). eval_tier is the resolved tier only for explicit
    intent or a breadth/damage escalation, so those plans enforce the tier's
    capability floor (L3 -> Tier 3+, L4 -> Tier 4) on tier-isolated evidence; a
    plain role default stays '' (pooled 30-day evidence, legacy gating).
    """
    resolved = fleet_metrics.resolve_complexity(
        role_table(policy).get(role), role=role, specialty=specialty or '',
        owns_count=owns_count, explicit=complexity_tier or None,
        strict_floor=bool(complexity_tier))
    escalated = resolved['source'] in ('derived_owns', 'derived_damage')
    return resolved, (resolved['tier'] if (complexity_tier or escalated) else '')


def estimate_window_usage(candidate):
    """Conservative window percentage forecast; unmeasured/API pools remain unknown."""
    if candidate.get('billing_mode') != 'subscription' or not any(
            _finite_number(candidate.get(key)) for key in ('weekly_eff_rem_pct', 'window_5h_eff_rem_pct')):
        return None
    qw = candidate.get('qw', 1.0)
    qw = float(qw) if _finite_number(qw) else 1.0
    return {'wk_pct': round(min(8.0, max(0.25, 0.5 * qw)), 3),
            'h5_pct': round(min(20.0, max(1.0, 2.0 * qw)), 3)}


def plan_for_role(budget_mod, reg_mod, role, *, specialty=None, simulate_no_burn=False,
                  conv_id=None, now=None, live_fx=None, complexity_tier='', owns_count=None, timeout_budget_s=None):
    """Project one cache-only routing decision; never dispatch or persist state.

    executor is an agent_id:thinking pair; inspector retains its full routing
    contract, including mandatory inspection and cross-focus requirements.
    suggested_cmd is a shell-safe template: replace its label/prompt placeholders.
    Explicit --complexity-tier (or an owns/damage escalation) gates the executor
    to that tier's capability floor; a plain role default keeps pooled evidence.
    """
    role = normalize_role(role)[0]
    policy = load_policy(reg_mod)
    if role not in role_table(policy):
        raise ValueError(f'unknown role: {role}')
    catalog = set(_defaults()['specialty_catalog']) | set(policy['custom_specialties'])
    if specialty is not None and (not isinstance(specialty, str) or specialty not in catalog):
        raise ValueError(f'unknown specialty: {specialty}')
    explicit_tier_arg = complexity_tier or ''
    resolved, eval_tier = routing_complexity(policy, role, specialty=specialty, owns_count=owns_count,
                                             complexity_tier=explicit_tier_arg)
    complexity_tier = resolved['tier']
    routing = evaluate_routing(
        budget_mod, reg_mod, policy=policy, simulate_no_burn=simulate_no_burn,
        role_overrides={role: {'specialty': specialty}} if specialty else None,
        conv_id=conv_id, now=now, live_fx=live_fx, only_roles=[role], complexity_tier=eval_tier,
        timeout_budget_s=timeout_budget_s)
    selected = routing['roles'][role]
    winner = selected['winner']
    executor = winner.get('pair_id')
    inspector = copy.deepcopy(selected.get('inspector'))
    required = bool(inspector and inspector.get('required'))
    ready = bool(executor and (not required or inspector.get('status') == 'ready'))
    reasons = list(inspector.get('reasons', [])) if inspector else []
    if not executor:
        reasons.append('no_eligible_executor')
    if required and inspector.get('status') != 'ready':
        reasons.append(inspector.get('reason') or 'no_independent_inspector')
    if winner.get('pinned_unavailable_reason'):
        reasons.append('pin_unavailable:' + winner['pinned_unavailable_reason'])
    if selected['specialty_fallback']:
        reasons.append('specialty_authority_unavailable')
    recommended = winner.get('recommended_timeout_s')
    checkin, hard_timeout = _derive_execution_timeout(
        winner.get('duration_model') or {}, recommended, complexity_tier)
    if timeout_budget_s is not None:
        hard_timeout = int(timeout_budget_s)
    elif _number(winner.get('effective_timeout_s')) and winner['effective_timeout_s'] > 0:
        hard_timeout = int(math.ceil(winner['effective_timeout_s']))
    else:
        override_timeout = ((policy.get('role_overrides') or {}).get(role) or {}).get('timeout_s')
        if _number(override_timeout) and override_timeout > 0:
            hard_timeout = int(math.ceil(override_timeout))
    command = None
    if ready:
        argv = [_cli_name(), winner['agent_id'], '<label>',
                '--write' if selected['mode'] == 'write' else '--read-only', '--role', role]
        if explicit_tier_arg:
            argv += ['--complexity-tier', complexity_tier]
        if isinstance(owns_count, int) and not isinstance(owns_count, bool) and owns_count > 0:
            argv += ['--owns-count', str(owns_count)]
        if winner.get('thinking'):
            argv += ['--thinking', winner['thinking']]
        argv += ['-t', str(hard_timeout), '--dynamic-timeout']
        if selected['mode'] == 'write':
            argv += ['-s', '/tmp/agy-del-<topic>']
        argv += ['--', '<prompt>']
        command = ' '.join(shlex.quote(arg) for arg in argv)
    # Automatic exploration overrides are frozen off. The canonical Decision is
    # included so execution and admission consume the exact preview snapshot.
    explore = None
    result = dict(ok=True, role=role, specialty=selected['selected_specialty'], mode=selected['mode'],
                  decision=selected['decision'], snapshot_id=selected['snapshot_id'],
                  policy_version=POLICY_VERSION, policy_mode=policy['mode'], winner=winner,
                  complexity_tier=complexity_tier, status='ready' if ready else 'blocked', executor=executor,
                  agent_id=winner.get('agent_id'), thinking=winner.get('thinking'), pool=winner.get('pool'),
                  inspector=inspector, inspection_required=required,
                  focus_exemption_needed=bool(inspector and inspector.get('focus_exemption_needed')),
                  recommended_checkin_s=checkin, hard_timeout_s=hard_timeout,
                  estimated_window_usage=winner.get('estimated_window_usage'),
                  suggested_cmd=command, reasons=list(dict.fromkeys(reasons)),
                  explore_candidate=explore)
    json.dumps(result, allow_nan=False)
    return result


# Convenience alias matching the canonical plan() name.
plan = plan_for_role


def run_self_tests():
    # All state is in temp dirs. Tests below also prohibit collectors/network I/O.
    from contextlib import ExitStack
    from unittest.mock import patch
    from types import SimpleNamespace

    tests = []

    def check(name, condition):
        tests.append((name, bool(condition)))

    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH') or (None if IS_WINDOWS else '/tmp')) as td, ExitStack() as stack:
        stack.enter_context(patch.dict(os.environ, {
            'AGY_FLEET_CLI_NAME': '',
            'AGY_AGENTS_REGISTRY': os.path.join(td, 'agents.json'),
            'AGY_ROUTING_CONFIG': os.path.join(td, 'config', 'routing.json'),
            'AGY_BUDGET_DIR': os.path.join(td, 'budget'),
            'AGY_TAXONOMY_PROPOSALS': os.path.join(td, 'taxonomy', 'proposals.json'),
            'AGY_FLEET_CONFIG': os.path.join(td, 'gate.json'),
            'AGY_PRICES_FILE': os.path.join(SCRIPT_DIR, '..', 'defaults', 'prices.json'),
        }))
        guards = [stack.enter_context(patch(target, side_effect=AssertionError('external I/O forbidden')))
                  for target in ('subprocess.run', 'subprocess.Popen', 'socket.socket.connect',
                                 'urllib.request.OpenerDirector.open')]
        now = 1800000000.0
        stack.enter_context(patch('time.time', return_value=now))
        reg, real_budget = _sibling('agent-registry.py'), _sibling('agent-budget.py')
        agy_ids = {'carbon', 'neon', 'hydrogen', 'agy-opus', 'agy-sonnet'}
        # Keep the legacy regression fixture stable; exercise all five new
        # profiles together in a dedicated dual-pool integration fixture below.
        explicit_new_ids = {'pi-gemini-3-5-flash-lite', 'agy-gemini-helium', 'pi-k3-2-flash'}
        profiles = {aid: profile for aid, profile in _defaults()['agent_profiles'].items()
                    if aid not in agy_ids and aid not in explicit_new_ids}
        registry = dict(version=1, routes={key: {'adapter': key} for key in reg.ADAPTER_CAPABILITIES},
                        agents={}, roster_order=[])
        families = {'gpt': ('pi', 'gpt-pi'), 'claude': ('claude', 'claude'),
                    'kimi': ('pi', 'kimi'), 'muse': ('muse', 'muse'), 'grok': ('grok', 'grok')}
        for aid, profile in profiles.items():
            route, pool = families[profile['family']]
            if aid == 'omp-sol':
                route, pool = 'omp', 'gpt-omp'
            if aid == 'codex':
                route, pool = 'codex', 'codex'
            levels = [] if aid in ('grok', 'codex') else ['low', 'high']
            registry['agents'][aid] = dict(route=route, pool=pool, thinking_levels=levels,
                                           default_thinking='high' if levels else '', model=aid)
        with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
            json.dump(registry, stream)
        snap = dict(collected_at=now, pools={pool: dict(pool=pool, state='NORMAL')
                                          for _, pool in families.values()})
        snap['pools']['gpt-omp'] = dict(pool='gpt-omp', state='NORMAL')
        rows, outcomes = [], {}
        focus = None
        prices = {'pool_billing': {pool: 'subscription' for pool in snap['pools']}}
        calls = []

        def get_snapshot(**kw):
            calls.append(('snapshot', kw))
            return copy.deepcopy(snap)

        def evaluate_budget(snapshot, **kw):
            calls.append(('budget', kw))
            return dict(pools=snapshot['pools'], gate_pool=focus, stale=False)

        def load_runs(**kw):
            calls.append(('runs', kw))
            return copy.deepcopy(rows)

        budget = SimpleNamespace(get_snapshot=get_snapshot, evaluate_budget=evaluate_budget,
                                 load_runs=load_runs, load_outcomes=lambda: outcomes, load_prices=lambda: prices)
        base = load_policy(reg)

        def evaluate(policy=None, **kw):
            return evaluate_routing(budget, reg, now=now, policy=policy or base, **kw)

        def candidate(result, role, pair):
            view = result['roles'][role]
            return next(c for c in list(view['candidates']) + list(view['gated_out'])
                        if c['pair_id'] == pair)

        def blocked(result, role, pair):
            return next(c for c in result['roles'][role]['gated_out'] if c['pair_id'] == pair)

        run_seq = 0

        def run(aid='haiku', thinking='high', **kw):
            nonlocal run_seq
            run_seq += 1
            kw.setdefault('role', 'scout')
            return dict(agent_id=aid, thinking=thinking, ts=now - run_seq,
                        run_id='run' + str(run_seq), **kw)

        # PR4 / v1.0.0 frozen economic-routing fixtures. These are intentionally
        # independent of the larger legacy integration fixture below.
        def decision_candidate(aid, p_rank, ec, loss=0.0, **mods):
            thinking = mods.pop('thinking', 'high')
            item = dict(pair_id=f'{aid}:{thinking}', agent_id=aid, thinking=thinking,
                        p_rank=p_rank, p_safe=p_rank, p_clean=p_rank, expected_cost=ec,
                        diagnostic_loss=loss, pool_lambda=1.0, lambda_pool=1.0,
                        reset_bucket=3.5, degraded=False, recovery_probe=False,
                        conserve=False, authority_match=False)
            item.update(mods)
            item['lambda_pool'] = item['pool_lambda']
            return item

        def economic_decision(items, level='L4', **request):
            min_tier = int(level[1])
            return decide(dict(role='project-coding', complexity_tier=level,
                               effective_min_tier=min_tier, **request),
                          items, policy={'live_engine': 'expected_cost'},
                          snapshot={'fixture': 'pr4', 'reservations': {}})

        r01 = decide(dict(role='project-coding', complexity_tier='L4', effective_min_tier=4), [
            decision_candidate('ec-winner', 0.90, 0.50, 100.0),
            decision_candidate('loss-winner', 0.90, 0.80, 0.0)],
            policy={'live_engine': 'expected_loss'}, snapshot='R01')
        check('R01: EC and Loss intentionally disagree; live routing follows EC even for legacy policy',
              r01['live_engine'] == 'expected_cost'
              and r01['winner']['agent_id'] == 'ec-winner'
              and r01['ordered_candidates'][0]['pair_id'] == r01['winner']['pair_id'])

        r02 = economic_decision([
            decision_candidate('healthy-anchor', 0.90, 2.0, p_safe=0.80),
            decision_candidate('healthy-peer', 0.76, 3.0, p_safe=0.73),
            decision_candidate('conserving-leader', 0.99, 1.0, p_safe=0.95, conserve=True)])
        check('R02: only healthy-anchor p_safe establishes the reference, not predictive rank or conserving quality',
              r02['quality_reference'] == 0.80
              and {c['agent_id'] for c in r02['qualified_candidates']}
              == {'healthy-anchor', 'healthy-peer', 'conserving-leader'})

        r03 = economic_decision([
            decision_candidate('anchor', 0.92, 1.0, p_safe=0.85),
            decision_candidate('boundary', 0.80, 2.0, p_safe=0.65)])
        check('R03: predictive L4 p_rank exactly 0.05 below conservative reference qualifies despite low p_safe',
              math.isclose(0.85 - 0.80, r03['quality_delta'])
              and 'boundary:high' in {c['pair_id'] for c in r03['qualified_candidates']})

        r04 = economic_decision([
            decision_candidate('anchor', 0.92, 1.0, p_safe=0.85),
            decision_candidate('outside', 0.7999, 0.1, p_safe=0.65)])
        check('R04: L4 gap above 0.05 is excluded as quality_envelope and never ranked',
              r04['excluded_reasons']['outside:high'] == 'quality_envelope'
              and 'outside:high' not in {c['pair_id'] for c in r04['ordered_candidates']}
              and 'outside:high' in {c['pair_id'] for c in r04['eligible_candidates']})

        r05 = economic_decision([
            decision_candidate('burn-boundary', 0.90, 0.2, p_safe=0.8000, pool_lambda=0.25)])
        check('R05: L4 p_safe 0.8000 is burn eligible and receives pool lambda',
              r05['winner']['burn_eligible'] and r05['winner']['applied_lambda'] == 0.25)

        r06 = economic_decision([
            decision_candidate('ordinary-economics', 0.90, 0.2, p_safe=0.7999, pool_lambda=0.25)])
        check('R06: L4 p_safe 0.7999 loses only the discount despite predictive p_rank 0.90 and can still win',
              not r06['winner']['burn_eligible'] and r06['winner']['applied_lambda'] == 1.0
              and r06['winner']['pair_id'] == 'ordinary-economics:high')
        for level, safety_floor in (('L1', 0.58), ('L2', 0.68), ('L3', 0.75), ('L4', 0.80)):
            safe_boundary = dict(p_rank=0.99, p_safe=safety_floor, pool_lambda=0.25)
            unsafe_boundary = dict(safe_boundary, p_safe=safety_floor - 0.0001)
            boundary_lambda = _apply_burn_eligibility(safe_boundary, level)
            unsafe_lambda = _apply_burn_eligibility(unsafe_boundary, level)
            check(f'burn safety: {level} retains the exact {safety_floor:.2f} conservative confidence floor',
                  boundary_lambda == 0.25 and safe_boundary['burn_eligible']
                  and unsafe_lambda == 1.0 and not unsafe_boundary['burn_eligible']
                  and safe_boundary['p_rank'] == unsafe_boundary['p_rank'] == 0.99)

        def scored_candidate(p_rank, p_mean, risk, lam):
            return dict(pair_id='newcomer:high', agent_id='newcomer', thinking='high',
                        p_rank=p_rank, p_safe=p_rank, p_clean=p_mean, p_mean=p_mean, p_artifact_clean=p_mean,
                        expected_occupied_s=100.0, billing_mode='subscription', direct_api_usd=0.5,
                        pricing_source='quota_fallback', sub_amortized_usd=None, qw=1.0,
                        degraded=False, recovery_probe=False, pool_lambda=lam, lambda_pool=lam,
                        complexity_tier='L4', effective_min_tier=4, timeout_risk_at_budget=risk,
                        effective_deadline_s=540.0, effective_timeout_s=600.0,
                        duration_model={'a': 9.0, 'b': 260.0})

        newcomer = scored_candidate(0.90 * 0.99, 0.99, 0.10, 1.0)
        newcomer['p_safe'] = 0.60
        _score(newcomer, 'project-coding', {}, 2.0, 0.18, ROLES['project-coding'])
        check('R07: predictive posterior drives EC recovery without charging conservative uncertainty as failure',
              math.isclose(newcomer['outcome_probabilities']['clean'], 0.90 * 0.99)
              and math.isclose(newcomer['outcome_probabilities']['bad_artifact'], 0.90 * 0.01)
              and math.isclose(newcomer['ec']['rework'], 0.90 * 0.01 * 2.0 * (2.0 + 3.0))
              and newcomer['p_safe'] == 0.60 and not newcomer['burn_eligible'])

        partition = scored_candidate(0.60, 2.0 / 3.0, 0.10, 1.0)
        _score(partition, 'project-coding', {}, 2.0, 0.18, ROLES['project-coding'])
        probabilities = partition['outcome_probabilities']
        p_bad = probabilities['bad_artifact']
        check('R08: clean + bad-artifact + timeout sum to one with no double-charged recovery',
              math.isclose(sum(probabilities.values()), 1.0)
              and math.isclose(probabilities['clean'], 0.60)
              and math.isclose(probabilities['bad_artifact'], 0.30)
              and math.isclose(probabilities['timeout'], 0.10)
              and math.isclose(partition['ec']['rework'] + partition['ec']['takeover'],
                               p_bad * 2.0 * partition['bad_outcome_recovery_usd'])
              and math.isclose(partition['ec']['timeout'],
                               probabilities['timeout'] * partition['timeout_recovery_usd'])
              and math.isclose(partition['loss']['quality'], 45.0 * p_bad)
              and math.isclose(partition['loss']['timeout'], 45.0 * probabilities['timeout']))

        credits = scored_candidate(0.85, 0.85, 0.05, 0.50)
        _score(credits, 'project-coding', {}, 2.0, 0.18, ROLES['project-coding'])
        component_sum = sum(credits['ec'][key] for key in
                            ('quota', 'cash', 'wait', 'rework', 'timeout', 'takeover'))
        check('R09: trial_credit is zero and burn_credit is explanatory, never deducted twice',
              credits['ec']['trial_credit'] == credits['loss']['trial_credit'] == credits['trial_credit'] == 0.0
              and math.isclose(credits['burn_credit'], 0.18 * 0.50)
              and math.isclose(credits['ec']['unsubsidized_total'], component_sum)
              and math.isclose(credits['ec']['quota'], 0.18 * 0.50))

        knee_low = scored_candidate(0.85, 0.85, 0.05, 8.0)
        knee_high = scored_candidate(0.85, 0.85, 0.05, 12.0)
        for item in (knee_low, knee_high):
            _score(item, 'project-coding', {}, 2.0, 0.18, ROLES['project-coding'])
        expected_knee_delta = 6.5 * (math.log1p((78.0 - 25.0) / 6.5)
                                     - math.log1p((52.0 - 25.0) / 6.5))
        check('R10: diagnostic quota Loss above 25 retains positive logarithmic lambda sensitivity',
              knee_low['loss']['quota'] > 25.0 and knee_high['loss']['quota'] > knee_low['loss']['quota']
              and math.isclose(knee_high['loss']['quota'] - knee_low['loss']['quota'], expected_knee_delta))

        r11_eval = evaluate(only_roles=['project-coding'])
        r11_plan = plan_for_role(budget, reg, 'project-coding', now=now)
        r11_role = r11_eval['roles']['project-coding']
        check('R11: identical request and snapshot produce identical ID and ordering across decide/plan/evaluate',
              r11_role['snapshot_id'] == r11_plan['snapshot_id'] == r11_plan['decision']['snapshot_id']
              and r11_role['ec']['ranked'] == [c['pair_id'] for c in r11_role['decision']['ordered_candidates']]
              == [c['pair_id'] for c in r11_plan['decision']['ordered_candidates']])

        shuffle_items = [
            decision_candidate('a', 0.90, 0.80, 5.0, reset_bucket=0.0),
            decision_candidate('b', 0.90, 0.81, 1.0, reset_bucket=7.0),
            decision_candidate('c', 0.90, 0.83, 0.5, reset_bucket=0.0),
            decision_candidate('outside', 0.90, 0.90, 0.0, reset_bucket=0.0)]
        import itertools
        shuffled = [economic_decision(list(order)) for order in itertools.permutations(shuffle_items)]
        expected_shuffle_order = [c['pair_id'] for c in shuffled[0]['ordered_candidates']]
        check('near-tie ordering is transitive and shuffle-invariant with a stable snapshot ID',
              expected_shuffle_order == ['c:high', 'a:high', 'b:high', 'outside:high']
              and all([c['pair_id'] for c in item['ordered_candidates']] == expected_shuffle_order
                      and item['snapshot_id'] == shuffled[0]['snapshot_id'] for item in shuffled))

        behind_bucket = real_budget.reset_bucket(1.0, 0.0, 84.0, 40.0)
        soon_bucket = real_budget.reset_bucket(0.5, 0.0, 1.0, 100.0)
        behind = economic_decision([
            decision_candidate('behind-pace', 0.90, 0.80, 0.0, reset_bucket=behind_bucket),
            decision_candidate('soon-reset', 0.90, 0.81, 10.0, reset_bucket=soon_bucket)])
        check('behind-pace pool gets reset_bucket 7 and loses an anchored tie to a soon-reset healthy pool',
              behind['winner']['agent_id'] == 'soon-reset'
              and behind_bucket == 7.0 and soon_bucket == 0.0
              and behind['ordered_candidates'][1]['reset_bucket'] == 7.0
              and behind['winner']['near_tie'] and 'reset horizon / Loss' in behind['winner']['tie_break_reason'])

        effort_tie = economic_decision([
            decision_candidate('same-pool', 0.90, 0.80, 2.0, thinking='high', reset_bucket=1.0),
            decision_candidate('same-pool', 0.90, 0.80, 1.0, thinking='max', reset_bucket=1.0)])
        check('same-day same-pool effort ties resolve by diagnostic Loss before stable effort order',
              effort_tie['winner']['thinking'] == 'max'
              and effort_tie['ordered_candidates'][1]['thinking'] == 'high'
              and effort_tie['winner']['near_tie'])

        timeout_plan = plan_for_role(budget, reg, 'project-coding', now=now, timeout_budget_s=37)
        check('L4 Timeout: enforced budget reaches scoring before selection and equals execution timeout',
              timeout_plan['hard_timeout_s'] == 37
              and all(c['effective_timeout_s'] == 37 and c['risk_budget'] == 37
                      and math.isclose(c['timeout_risk_at_budget'], _survival(c['duration_model'], 37))
                      for c in timeout_plan['decision']['eligible_candidates']))
        short_timeout_plan = plan_for_role(budget, reg, 'project-coding', now=now, timeout_budget_s=5)
        default_timeout_plan = plan_for_role(budget, reg, 'project-coding', now=now)
        default_scored_winner = next(
            c for c in default_timeout_plan['decision']['eligible_candidates']
            if c['pair_id'] == default_timeout_plan['executor'])
        check('P1 Timeout: positive sub-10s CLI budgets bypass only the persisted-policy floor',
              short_timeout_plan['ok'] and short_timeout_plan['hard_timeout_s'] == 5
              and all(c['effective_timeout_s'] == 5 and c['risk_budget'] == 5
                      for c in short_timeout_plan['decision']['eligible_candidates']))
        check('P1 Timeout: default scoring risk budget is exactly the plan execution hard timeout',
              default_scored_winner['effective_timeout_s'] == default_timeout_plan['hard_timeout_s']
              and default_scored_winner['risk_budget'] == default_timeout_plan['hard_timeout_s']
              and math.isclose(default_scored_winner['timeout_risk_at_budget'],
                               _survival(default_scored_winner['duration_model'],
                                         default_timeout_plan['hard_timeout_s'])))
        try:
            _validate_patch({'role_overrides': {'scout': {'timeout_s': 5}}})
            persisted_short_rejected = False
        except ValueError:
            persisted_short_rejected = True
        check('P1 Timeout: persisted policy still rejects timeout_s below ten seconds', persisted_short_rejected)
        routing_cfg_path = os.environ['AGY_ROUTING_CONFIG']
        prior_routing_cfg = open(routing_cfg_path, 'rb').read() if os.path.exists(routing_cfg_path) else None
        try:
            save_policy({'role_overrides': {'project-coding': {'timeout_s': 240}}}, now=now, reg_mod=reg)
            persisted_timeout_plan = plan_for_role(budget, reg, 'project-coding', now=now)
        finally:
            if prior_routing_cfg is None:
                if os.path.exists(routing_cfg_path):
                    os.unlink(routing_cfg_path)
            else:
                with open(routing_cfg_path, 'wb') as stream:
                    stream.write(prior_routing_cfg)
        check('P1 Timeout: persisted role_overrides timeout_s sets hard_timeout_s without a CLI budget',
              persisted_timeout_plan['hard_timeout_s'] == 240
              and persisted_timeout_plan['winner']['effective_timeout_s'] == 240)
        estimate_candidate = dict(billing_mode='subscription', weekly_eff_rem_pct=80, qw=2.0)
        check('L4 P0-4: measured subscription forecasts are conservative, bounded and absent for unknown/API pools',
              estimate_window_usage(estimate_candidate) == {'wk_pct': 1.0, 'h5_pct': 4.0}
              and estimate_window_usage(dict(estimate_candidate, qw=100)) == {'wk_pct': 8.0, 'h5_pct': 20.0}
              and estimate_window_usage(dict(estimate_candidate, qw=0)) == {'wk_pct': 0.25, 'h5_pct': 1.0}
              and estimate_window_usage(dict(estimate_candidate, billing_mode='api_key')) is None
              and estimate_window_usage(dict(billing_mode='subscription', qw=2)) is None)
        fallback_snapshot = copy.deepcopy(r11_eval)
        fallback_role = fallback_snapshot['roles']['project-coding']
        fallback_role['decision']['ordered_candidates'] = []
        with patch(__name__ + '.evaluate_routing', return_value=fallback_snapshot) as fallback_eval:
            excluded_fallback = pick_quota_fallback(
                budget, reg, failed_pool='not-a-pool', mode='write', role='project-coding', now=now,
                simulate_no_burn=True)
        check('L4 Fallback: hard-eligible raw candidates cannot resurrect an empty quality-qualified Decision',
              fallback_role['candidates'] and not excluded_fallback['ok'])
        check('P1 NoBurn: select_fallback forwards simulate_no_burn into evaluate_routing',
              select_fallback is pick_quota_fallback
              and fallback_eval.call_args.kwargs.get('simulate_no_burn') is True)

        # A2: execution success is evidence without pretending to rate artifacts.
        def quality(ok_count, fail_count=0, label=None, *, auto_fail=False):
            observations = [run(exit_class='ok', **({'outcome': label, 'outcome_source': 'user'} if label else {}))
                            for _ in range(ok_count)]
            observations.extend(run(exit_class='error', exit_code=1,
                                    **({'outcome': 'fail', 'outcome_source': 'auto-exit'} if auto_fail else {}))
                                for _ in range(fail_count))
            return _evidence(observations, {}, 2, 120, 0.08)

        q_unrated = quality(98, 2)
        q_more = quality(196, 4)
        q_clean = quality(98, 2, 'clean')
        q_failed = quality(0, 2)
        q_rework = quality(10, label='rework')
        check('A2: 98 unrated OK + 2 failures improve execution without inventing artifact ratings',
              math.isclose(q_unrated['p_exec'], (8 * 0.76 ** 0.35 + 98) / 108)
              and q_unrated['p_artifact_clean'] == q_unrated['p_clean'] == 0.76
              and q_unrated['exec_ok_count'] == 98 and q_unrated['quality_coverage'] == 0
              and q_unrated['rated_n'] == 0 and q_unrated['clean_rate'] is None
              and q_unrated['unrated_bad_count'] == q_unrated['hard_failure_count'] == 2)
        check('A2: doubling unrated OK/failure evidence improves execution without fabricating artifact drift',
              q_more['p_exec'] > q_unrated['p_exec']
              and q_more['p_clean'] == q_unrated['p_clean'] == 0.76
              and q_more['p_artifact_clean'] == q_unrated['p_artifact_clean']
              and q_more['exec_ok_count'] == 196 and q_more['hard_failure_count'] == 4)
        check('A2: rated clean artifacts improve quality beyond unrated successful executions',
              math.isclose(q_clean['p_clean'], (8 * 0.76 + 98) / 106)
              and q_clean['p_clean'] > q_unrated['p_clean']
              and q_clean['p_exec'] == q_unrated['p_exec']
              and q_clean['quality_coverage'] == 1 and q_clean['rated_n'] == 98
              and q_clean['clean_count'] == 98 and q_clean['clean_rate'] == 1)
        check('A2: two hard failures penalize execution without becoming artifact ratings',
              q_failed['p_clean'] == 0.76 and q_failed['p_exec'] < q_unrated['p_exec']
              and q_failed['exec_ok_count'] == 0 and q_failed['quality_coverage'] is None)
        check('E10: unrated execution evidence exposes runs and zero applicable ratings',
              q_unrated['local_run_count'] == 100 and q_unrated['local_rated_count'] == 0
              and q_unrated['unrated_ok_count'] == 98 and q_unrated['exec_ok_count'] == 98
              and q_unrated['n'] == 100 and q_unrated['rated_n'] == 0)
        infra_rows = [run(exit_class='error', exit_code=1, quota_hit=True),
                      run(exit_code=75), run(exit_class='auth', exit_code=1),
                      run(exit_class='install', exit_code=1), run(exit_class='network', exit_code=1),
                      run(exit_class='cancelled', exit_code=1)]
        infra_evidence = _evidence(infra_rows, {}, 2, 120, 0.08)
        check('E02/E03/E04: infrastructure-neutral rows receive zero execution or artifact penalty',
              infra_evidence['p_clean'] == 0.76 and infra_evidence['p_exec'] == 0.76 ** 0.35
              and infra_evidence['exec_ok_count'] == infra_evidence['hard_failure_count'] == 0
              and infra_evidence['local_rated_count'] == infra_evidence['unrated_bad_count'] == 0
              and not infra_evidence['degraded'])
        for label in ('rework', 'fail'):
            q_bad = quality(10, label=label)
            check('A2: successful executions with ten ' + label + ' artifacts penalize artifact quality',
                  math.isclose(q_bad['p_artifact_clean'], 8 * 0.76 / 18)
                  and q_bad['p_clean'] == q_bad['p_artifact_clean']
                  and q_bad['p_clean'] == q_rework['p_clean']
                  and q_bad['exec_ok_count'] == 10 and q_bad['quality_coverage'] == 1
                  and q_bad['bad_rated_count'] == 10 and q_bad['hard_failure_count'] == 0)
        for ok_count, label in ((0, None), (98, None), (98, 'clean')):
            auto = quality(ok_count, 2, label, auto_fail=True)
            plain = quality(ok_count, 2, label)
            check('A2: auto-exit failures count once with ' + str(ok_count) + ' OK / ' + str(label),
                  auto['p_clean'] == plain['p_clean'] and auto['p_exec'] == plain['p_exec']
                  and auto['p_artifact_clean'] == plain['p_artifact_clean']
                  and auto['quality_coverage'] == plain['quality_coverage']
                  and auto['rated_n'] == plain['rated_n'] + 2
                  and auto['unrated_bad_count'] == 0 and auto['hard_failure_count'] == 2)
        for label in (None, 'clean'):
            extended_rows = [run(exit_class='ok_extended', **({'outcome': label, 'outcome_source': 'user'} if label else {}))
                             for _ in range(98)]
            extended_rows.extend(run(exit_class='error', exit_code=1) for _ in range(2))
            extended = _evidence(extended_rows, {}, 2, 120, 0.08)
            timed_rows = [dict(row, exit_class='ok', timing={'timeout_extensions': 1})
                          for row in extended_rows[:98]] + extended_rows[98:]
            timed = _evidence(timed_rows, {}, 2, 120, 0.08)
            ordinary = quality(98, 2, label)
            check('audit #1: literal and timed ok_extended successes match ordinary OK / ' + str(label),
                  extended['exec_ok_count'] == timed['exec_ok_count'] == 98
                  and extended['p_exec'] == timed['p_exec'] == ordinary['p_exec']
                  and extended['p_clean'] == timed['p_clean'] == ordinary['p_clean']
                  and extended['quality_coverage'] == timed['quality_coverage'] == ordinary['quality_coverage'])
        compatible_ratings = [run(exit_class='timeout_working', outcome='clean', outcome_source='user'),
                              run(exit_class='cancelled', outcome='rework', outcome_source='inspector')]
        successful_ratings = [run(exit_class='ok', outcome='clean', outcome_source='user'),
                              run(exit_class='ok_extended')]
        partial_coverage = _evidence(successful_ratings + compatible_ratings, {}, 2, 120, 0.08)
        successful_ratings[1].update(outcome='clean', outcome_source='inspector')
        full_coverage = _evidence(successful_ratings + compatible_ratings, {}, 2, 120, 0.08)
        no_coverage = _evidence(compatible_ratings, {}, 2, 120, 0.08)
        check('E01: clipped/neutral ratings never enter rated_art or OK coverage',
              partial_coverage['quality_coverage'] == 0.5 and full_coverage['quality_coverage'] == 1.0
              and no_coverage['quality_coverage'] is None
              and partial_coverage['exec_ok_count'] == full_coverage['exec_ok_count'] == 2
              and partial_coverage['rated_n'] == 3 and full_coverage['rated_n'] == 4
              and no_coverage['rated_n'] == 2 and no_coverage['local_rated_count'] == 0
              and partial_coverage['local_rated_count'] == 1 and full_coverage['local_rated_count'] == 2
              and math.isclose(partial_coverage['p_artifact_clean'], (8 * 0.76 + 1) / 9)
              and math.isclose(full_coverage['p_artifact_clean'], (8 * 0.76 + 2) / 10)
              and math.isclose(no_coverage['p_artifact_clean'], 0.76))
        ignored_exits = [run(exit_class=diagnosis, exit_code=142, outcome='fail', outcome_source='auto-exit')
                         for diagnosis in ('timeout_working', 'timeout_generating', 'timeout_in_tool',
                                           'cancelled', 'canceled', 'killed', 'quota', 'unknown')]
        for prior in (0.1, 0.35, 0.82, 0.98, 1.0):
            expected_prior = max(0.35, min(0.98, prior))
            empty = _evidence([], {}, 2, 120, 0.08, prior_clean=prior)
            ignored = _evidence(ignored_exits, {}, 2, 120, 0.08, prior_clean=prior)
            unknown = _evidence([run(exit_class='unknown')], {}, 2, 120, 0.08, prior_clean=prior)
            check('A2: zero/active/neutral/unknown evidence preserves exact clamped prior ' + str(prior),
                  empty['p_clean'] == ignored['p_clean'] == unknown['p_clean'] == expected_prior
                  and ignored['exec_ok_count'] == ignored['hard_failure_count'] == ignored['rated_n'] == 0
                  and ignored['quality_coverage'] is None and ignored['unknown_exit_count'] == 1)
        unknown_auto = ignored_exits[-1]
        unknown_override = {unknown_auto['run_id']: {'label': 'fail', 'source': 'auto-exit'}}
        trusted_unknown = _evidence([unknown_auto],
                                    {unknown_auto['run_id']: {'label': 'fail', 'source': 'inspector'}},
                                    2, 120, 0.08)
        check('audit #4: automatic unknown-exit failures are unrated in ledger and overrides, unlike trusted ratings',
              _label(unknown_auto, {}) == _label(dict(unknown_auto, outcome=None), unknown_override) == 'unrated'
              and _evidence([unknown_auto], unknown_override, 2, 120, 0.08)['p_clean'] == 0.76
              and trusted_unknown['rated_n'] == 1 and trusted_unknown['trusted_rated_n'] == 0
              and trusted_unknown['local_rated_count'] == 0 and trusted_unknown['p_clean'] == 0.76
              and trusted_unknown['hard_failure_count'] == 0)

        # A4: isolated overlays exercise shared-account safety and burn calibration.
        def overlay(primary, alias=None, *, focused=False, simulate=False):
            records = {'kimi': dict(primary, shared_aliases=['alias']), 'alias': alias or {}}
            return _pool_overlay('kimi', records, ('global', ['kimi'], None) if focused else None,
                                 simulate, reg, now)

        # A burn fixture needs real telemetry: a state label alone can no longer earn a discount.
        burning = dict(state='EXPIRING_SURPLUS', weekly_rem_pct=95.0, weekly_hours_left=6.0)
        not_burning = dict(state='NORMAL', weekly_rem_pct=None, weekly_hours_left=None)
        pacing = _pacing_math()

        def curve(rem, hrs):
            return round(pacing.weekly_pacing(rem, hrs)['lambda_wk'], 6)

        surplus = dict(state='EXPIRING_SURPLUS', weekly_hours_left=10.0, weekly_rem_pct=80.0)
        large = overlay(dict(surplus, net_surplus_pct=70.0))
        small = overlay(dict(surplus, weekly_rem_pct=12.0, net_surplus_pct=2.0))
        check('A4: large versus small surplus in 10h is priced by the shared weekly curve',
              large['lambda_pool'] == curve(80, 10) < small['lambda_pool'] == curve(12, 10) <= 0.75
              and large['surplus_urgency'] > small['surplus_urgency'] > 0
              and large['net_surplus_pct'] == 70.0 and small['net_surplus_pct'] == 2.0
              and large['burn_reason'] == small['burn_reason'] == 'expiring_surplus')
        unread = overlay(dict(state='EXPIRING_SURPLUS', weekly_hours_left=10.0, net_surplus_pct=70))
        undated = overlay(dict(state='EXPIRING_SURPLUS', weekly_rem_pct=95.0, net_surplus_pct=70))
        check('unknown balance or reset horizon never earns a weekly burn discount, whatever the state label says',
              all(o['lambda_pool'] == 1.0 and not o['is_burn'] and o['surplus_urgency'] is None for o in (unread, undated)))
        negative = overlay(dict(surplus, weekly_rem_pct=5.0, net_surplus_pct=-5.126))
        check('audit #2: a signed negative surplus is reported and never discounted',
              negative['net_surplus_pct'] == -5.13 and negative['lambda_pool'] > 1.0 and not negative['is_burn']
              and negative['weekly_opportunity'] == 'DEFICIT')
        reserved = overlay(dict(surplus, reserved_wk_pct=70.0, in_flight_pool_count=2))
        floored = overlay(dict(surplus, weekly_eff_rem_pct=2.0))
        check('overlay prices reservation-adjusted balances and exposes in-flight work',
              reserved['weekly_eff_rem_pct'] == 10.0 and reserved['in_flight_pool_count'] == 2
              and reserved['lambda_pool'] == curve(10, 10) > large['lambda_pool']
              and floored['pool_state'] == 'COOLDOWN' and not floored['is_burn'])
        low_tank = [overlay(dict(state='NORMAL', weekly_rem_pct=3.0, weekly_hours_left=1.0, extra_reset_hours_left=3), focused=f)
                    for f in (False, True)]
        check('B04: below 4% neither announced resets nor manual focus can apply a burn discount',
              all(o['lambda_pool'] >= 1.0 and not o['is_burn'] for o in low_tank))
        blended = [overlay(dict(surplus, window_5h_rem_pct=r)) for r in (50.0, 49.99, 40.0, 20.01, 20.0)]
        check('B08/B09: 5h blend is continuous at 50% and 20%, conserves at 20% and keeps the opportunity visible',
              abs(blended[0]['lambda_pool'] - blended[1]['lambda_pool']) < 0.001
              and abs(blended[3]['lambda_pool'] - 2.6) < 0.001 and blended[4]['lambda_pool'] == 2.6
              and blended[2]['five_hour_guard'] == 'BURST_GUARDED'
              and all(o['weekly_opportunity'] == 'EXPIRING_SURPLUS' for o in blended)
              and overlay(surplus)['five_hour_guard'] == 'NONE' and overlay(surplus)['five_hour_blend'] == 0.0)
        check('reset bucket follows urgency and demotes guarded pools',
              large['reset_bucket'] == 0.0 and blended[2]['reset_bucket'] == 7.0 and undated['reset_bucket'] == 3.5)
        monthly_tail = overlay(dict(state='EXPIRING_SURPLUS', weekly_rem_pct=25.0,
                                    weekly_hours_left=48.0, weekly_window_hours=720.0))
        check('P1: monthly pool reset bucket and pacing use 720h window instead of 168h default',
              monthly_tail['reset_bucket'] == 2.0
              and monthly_tail['weekly_opportunity'] == 'EXPIRING_SURPLUS'
              and monthly_tail['reset_bucket'] == pacing.reset_bucket(
                  monthly_tail['pool_lambda'], monthly_tail['five_hour_blend'], 48.0, 25.0, window_hours=720.0))
        siblings = {'gpt-pi': dict(state='NORMAL', shared_aliases=['gpt-omp', 'gpt-third']),
                    'gpt-omp': dict(state='COOLDOWN', shared_account_with='gpt-pi', cooldown_until=now + 3600),
                    'gpt-third': dict(state='NORMAL', shared_account_with='gpt-pi')}
        check('B13: a cooled alias blocks sibling aliases that only share its primary',
              all(_pool_overlay(p, siblings, None, False, reg, now)['pool_state'] == 'COOLDOWN' for p in siblings))
        announced = overlay(dict(state='NORMAL', weekly_hours_left=100, extra_reset_hours_left=3))
        check('A4: announced reset in 3h supersedes a 100h weekly horizon',
              announced['is_burn'] and announced['lambda_pool'] == 0.02
              and announced['burn_reason'] == 'announced_reset'
              and announced['burn_hours_left'] == announced['extra_reset_hours_left'] == 3)
        for invalid in (None, 0, -1, True, float('inf'), float('nan')):
            announced_at = overlay(dict(state='NORMAL', weekly_hours_left=100, extra_reset_hours_left=5),
                                   dict(extra_reset_hours_left=invalid, extra_reset_at=now + 3 * 3600))
            check('A4: shared announced timestamp falls back from invalid hours ' + str(invalid),
                  announced_at['extra_reset_hours_left'] == 3
                  and announced_at['burn_reason'] == 'announced_reset'
                  and announced_at['lambda_pool'] == 0.02)
        for reset_at in (now - 1, now):
            expired = overlay(dict(state='NORMAL', weekly_hours_left=100, extra_reset_at=reset_at))
            check('A4: elapsed announced reset does not trigger burn ' + str(reset_at),
                  not expired['is_burn'] and expired['extra_reset_hours_left'] is None)
        for reset_at in (-1, now - 1, now):
            stale_reset = dict(extra_reset_at=reset_at, extra_reset_hours_left=3, announced_reset=True)
            stale_primary = overlay(dict(stale_reset, state='NORMAL', weekly_hours_left=100))
            stale_alias = overlay(dict(state='NORMAL', weekly_hours_left=100), stale_reset)
            check('audit #6: expired timestamp discards positive cached hours and flag on primary/alias ' + str(reset_at),
                  not stale_primary['is_burn'] and not stale_alias['is_burn']
                  and stale_primary['extra_reset_hours_left'] is stale_alias['extra_reset_hours_left'] is None
                  and stale_primary['lambda_pool'] == stale_alias['lambda_pool'] == 1.0)
        future_reset = overlay(dict(state='NORMAL', weekly_hours_left=100,
                                    extra_reset_at=now + 3 * 3600, extra_reset_hours_left=1))
        distant_reset = overlay(dict(state='NORMAL', weekly_hours_left=100,
                                     extra_reset_at=now + 80 * 3600, extra_reset_hours_left=3))
        stale_flag = overlay(dict(state='NORMAL', extra_reset_hours_left=90),
                             dict(extra_reset_at=now - 1, announced_reset=True))
        check('audit #6: future timestamp overrides valid cached hours; stale alias flag cannot activate distant reset',
              future_reset['extra_reset_hours_left'] == future_reset['burn_hours_left'] == 3
              and future_reset['burn_reason'] == 'announced_reset'
              and distant_reset['extra_reset_hours_left'] == 80 and not distant_reset['is_burn']
              and not stale_flag['is_burn'])
        for invalid_at in (True, float('nan'), float('inf'), 'invalid'):
            invalid_reset = overlay(dict(state='NORMAL', extra_reset_at=invalid_at,
                                         extra_reset_hours_left=3, announced_reset=True))
            check('audit #6: invalid timestamp cannot authorize cached announced reset ' + str(invalid_at),
                  not invalid_reset['is_burn'] and invalid_reset['extra_reset_hours_left'] is None)
        null_reset = overlay(dict(state='NORMAL', extra_reset_at=None,
                                  extra_reset_hours_left=90, announced_reset=True))
        check('audit #6: absent timestamp still permits explicit announced-reset metadata',
              null_reset['is_burn'] and null_reset['extra_reset_hours_left'] == 90
              and null_reset['burn_reason'] == 'announced_reset')
        check('A4: announced reset automatic horizon is inclusive at 72h; explicit flags work beyond it',
              overlay(dict(state='NORMAL', extra_reset_hours_left=72))['is_burn']
              and not overlay(dict(state='NORMAL', extra_reset_hours_left=73))['is_burn']
              and overlay(dict(state='NORMAL', extra_reset_hours_left=90),
                          dict(announced_reset=True))['burn_reason'] == 'announced_reset')
        credited = dict(state='NORMAL', weekly_hours_left=100, window_5h_rem_pct=80,
                        reset_credits_count=1, reset_credits_soonest=now + 30 * 3600)
        open_credit = overlay(credited)['lambda_pool']
        for rem, discounted in ((49, True), (40, True), (30, False)):
            guard = dict(window_5h_rem_pct=rem)
            guarded = overlay(credited, dict(guard, window_5h_resets_at=now + 3600))
            focus_guarded = overlay(credited, guard, focused=True)
            elapsed = overlay(credited, dict(guard, window_5h_resets_at=now))
            check('A4: shared guard blends away an expiring-credit discount until focus or its own window expires ' + str(guard),
                  guarded['burst_guarded'] and guarded['five_hour_guard'] == 'BURST_GUARDED'
                  and guarded['is_burn'] == guarded['burn_requested'] == discounted == (guarded['lambda_pool'] < 1.0)
                  and math.isclose(guarded['lambda_pool'], open_credit + (50 - rem) / 30 * (2.6 - open_credit), abs_tol=1e-5)
                  and guarded['window_5h_rem_pct'] == rem
                  and focus_guarded['burst_guarded'] and focus_guarded['is_burn']
                  and focus_guarded['burn_reason'] == 'focus_pool'
                  and elapsed['is_burn'] and not elapsed['burst_guarded']
                  and elapsed['window_5h_rem_pct'] == 80)
        stale_primary = overlay(dict(credited, window_5h_rem_pct=10, burst_guarded=True,
                                     window_5h_resets_at=now - 1),
                                dict(window_5h_rem_pct=30, window_5h_resets_at=now + 3600))
        check('A4: elapsed primary 5h window cannot clear an active shared guard',
              stale_primary['burst_guarded'] and not stale_primary['is_burn']
              and stale_primary['window_5h_rem_pct'] == 30)
        for scope in ('5h', 'both', 'weekly'):
            conserving = dict(credited, state='CONSERVE', conserve_scope=scope)
            conserved = overlay(conserving)
            check('A4: conserve scope ' + scope + ' respects 5h safety and manual focus',
                  conserved['burst_guarded'] == (scope != 'weekly')
                  and conserved['is_burn'] == (scope == 'weekly')
                  and (conserved['lambda_pool'] == 2.6 if scope != 'weekly' else conserved['lambda_pool'] < 0.25)
                  and overlay(conserving, focused=True)['is_burn'])
        for scope in ('5h', 'both'):
            for reset_at in (None, now - 1, now, now + 3600):
                scoped_guard = dict(state='CONSERVE', conserve_scope=scope, window_5h_resets_at=reset_at)
                primary_scope = overlay(dict(credited, **scoped_guard))
                alias_scope = overlay(credited, scoped_guard)
                should_guard = reset_at is None or reset_at > now
                check('audit #7: primary/alias conserve scope expires per record ' + scope + ' / ' + str(reset_at),
                      primary_scope['burst_guarded'] == alias_scope['burst_guarded'] == should_guard
                      and primary_scope['is_burn'] == alias_scope['is_burn'] == (not should_guard)
                      and overlay(credited, scoped_guard, focused=True)['is_burn'])
        priority = overlay(dict(credited, extra_reset_hours_left=3, net_surplus_pct=2))
        weekly_first = overlay(dict(surplus, extra_reset_hours_left=20, net_surplus_pct=2))
        check('A4: credit/focus reason priority keeps time discount; an earlier weekly reset names the weekly surplus',
              priority['burn_reason'] == 'expiring_credit' and priority['lambda_pool'] == 0.02
              and priority['burn_hours_left'] == 3 and priority['surplus_urgency'] is None
              and overlay(dict(surplus, net_surplus_pct=2), focused=True)['lambda_pool'] == 0.02
              and weekly_first['burn_reason'] == 'expiring_surplus' and weekly_first['lambda_pool'] <= curve(80, 10))
        shared_records = {'kimi': dict(surplus), 'alias': dict(shared_account_with='kimi', net_surplus_pct=2)}
        shared_surplus = _pool_overlay('alias', shared_records, None, False, reg, now)
        check('A4: child surplus telemetry falls back when primary lacks the field; price follows the primary balance',
              shared_surplus['net_surplus_pct'] == 2 and shared_surplus['lambda_pool'] == curve(80, 10))
        for invalid_surplus in (None, True, float('nan'), float('inf'), 'invalid'):
            shared_records['kimi']['net_surplus_pct'] = invalid_surplus
            fallback_surplus = _pool_overlay('alias', shared_records, None, False, reg, now)
            check('audit #5: invalid primary surplus falls back to child, including explicit None / ' + str(invalid_surplus),
                  fallback_surplus['net_surplus_pct'] == 2 and fallback_surplus['lambda_pool'] == curve(80, 10))
        for signed_surplus in (0.0, -5.126, 70):
            shared_records['kimi']['net_surplus_pct'] = signed_surplus
            valid_surplus = _pool_overlay('alias', shared_records, None, False, reg, now)
            check('audit #5: valid primary surplus takes precedence over child / ' + str(signed_surplus),
                  valid_surplus['net_surplus_pct'] == round(signed_surplus, 2))
        check('A4: cooldown and simulation never activate announced-reset burn',
              not overlay(dict(state='COOLDOWN', extra_reset_hours_left=3))['is_burn']
              and not overlay(dict(state='CONSERVE', extra_reset_hours_left=3), simulate=True)['is_burn']
              and overlay(dict(state='CONSERVE', extra_reset_hours_left=3), simulate=True)['pool_lambda']
              == overlay(dict(state='CONSERVE', extra_reset_hours_left=3), simulate=True)['lambda_normal'] >= 1)

        # Recurring schedules use fixed UTC instants, never the workstation clock.
        def at(iso):
            return datetime.fromisoformat(iso + '+00:00').timestamp()

        tw_rule = dict(id='peak', target_type='agent', target='opus', mode='block',
                       start='09:00', end='18:00', days=list(DAY_NAMES[:5]), tz='UTC', note=' Peak ')
        for clock, active in (('2026-12-11T08:59:59', False), ('2026-12-11T09:00:00', True),
                              ('2026-12-11T17:59:59', True), ('2026-12-11T18:00:00', False),
                              ('2026-12-12T12:00:00', False)):
            check('same-day schedule boundary ' + clock, is_time_window_active(tw_rule, at(clock)) == active)
        overnight = dict(tw_rule, start='22:00', end='08:00')
        for clock, active in (('2026-12-11T21:59:00', False), ('2026-12-11T22:00:00', True),
                              ('2026-12-12T02:00:00', True), ('2026-12-12T08:00:00', False),
                              ('2026-12-13T02:00:00', False), ('2026-12-14T02:00:00', False)):
            check('overnight start-day boundary ' + clock, is_time_window_active(overnight, at(clock)) == active)
        midday = at('2026-12-11T12:00:00')
        check('timezone conversion uses IANA UTC and Asia/Shanghai',
              is_time_window_active(tw_rule, midday)
              and not is_time_window_active(dict(tw_rule, tz='Asia/Shanghai'), midday))
        with patch.dict(os.environ, {'TZ': 'UTC'}):
            if hasattr(time, 'tzset'):
                time.tzset()
                check('local timezone and empty/omitted days mean daily',
                      is_time_window_active(dict(tw_rule, tz='local', days=[]), midday)
                      and is_time_window_active({k: v for k, v in dict(tw_rule, tz='local').items() if k != 'days'},
                                                at('2026-12-13T12:00:00')))
        if hasattr(time, 'tzset'):
            time.tzset()
        allow_am = dict(tw_rule, id='am', mode='allow', start='09:00', end='10:00')
        allow_pm = dict(tw_rule, id='pm', mode='allow', start='12:00', end='13:00')
        pool_allow = dict(tw_rule, id='pool-hours', target_type='pool', target='claude', mode='allow',
                          start='11:00', end='15:00')
        check('agent allow rules form a union, pool allow remains an independent requirement',
              not evaluate_time_windows([allow_am, allow_pm, pool_allow], 'opus', 'claude', now=midday)['blocked']
              and evaluate_time_windows([allow_am, allow_pm], 'opus', 'claude',
                                        now=at('2026-12-11T11:00:00'))['rule_id'] == 'am'
              and evaluate_time_windows([allow_am, allow_pm, pool_allow], 'opus', 'claude',
                                        now=at('2026-12-11T09:30:00'))['rule_id'] == 'pool-hours')
        check('active block takes precedence over agent/pool allows and preserves first rule order',
              evaluate_time_windows([allow_pm, tw_rule, dict(tw_rule, id='second')], 'opus', 'claude',
                                    now=midday)['rule_id'] == 'peak')
        check('disabled block/allow rules and unrelated targets are ignored',
              evaluate_time_windows([dict(tw_rule, enabled=False), dict(allow_am, enabled=False)],
                                    'opus', 'claude', now=midday)
              == dict(blocked=False, rule_id=None, mode=None, target_type=None, target=None, summary=None)
              and not evaluate_time_windows([tw_rule], 'sonnet', 'claude', now=midday)['blocked'])
        check('summaries are concise, normalized English',
              format_time_window_summary(tw_rule) == 'Blocked 09:00-18:00 mon-fri UTC (Peak)'
              and format_time_window_summary(dict(overnight, mode='allow', days=[], note='', tz='local'))
              == 'Allowed only 22:00-08:00 local')
        invalid_tw = [
            ('equal times', dict(tw_rule, end='09:00')), ('bad hour', dict(tw_rule, start='24:00')),
            ('short hour', dict(tw_rule, start='9:00')), ('bad minutes', dict(tw_rule, end='18:60')),
            ('bad day', dict(tw_rule, days=['Mon'])), ('duplicate day', dict(tw_rule, days=['mon', 'mon'])),
            ('malformed timezone', dict(tw_rule, tz='Not A TZ!!')),
            ('unknown agent', dict(tw_rule, target='retired-agent')),
            ('unknown pool', dict(tw_rule, target_type='pool', target='retired-pool')),
            ('integer enabled', dict(tw_rule, enabled=1)), ('null enabled', dict(tw_rule, enabled=None)),
            ('invalid id', dict(tw_rule, id='Upper')), ('long id', dict(tw_rule, id='a' * 49)),
            ('empty target', dict(tw_rule, target=' ')), ('unknown type', dict(tw_rule, target_type='route')),
            ('unknown mode', dict(tw_rule, mode='deny')), ('unknown key', dict(tw_rule, extra=True)),
            ('long note', dict(tw_rule, note='n' * 81)), ('wrong note', dict(tw_rule, note=1)),
            ('wrong days', dict(tw_rule, days='mon')), ('wrong tz', dict(tw_rule, tz=1)),
        ]
        if bool(zoneinfo.available_timezones()):
            invalid_tw.append(('unknown timezone', dict(tw_rule, tz='Unknown/Nowhere')))
        invalid_tw.extend((f'note control U+{code:04X}', dict(tw_rule, note='Peak' + chr(code) + 'forged'))
                          for code in (*range(32), 127))
        invalid_tw.extend((name, dict(tw_rule, note=note)) for name, note in (
            ('note ANSI escape', '\x1b[2J'), ('note leading newline', '\nPeak'),
            ('note trailing newline', 'Peak\n'), ('note carriage return', 'Peak\rFORGED')))
        for name, rule in invalid_tw:
            try:
                _validate_patch({'time_windows': [rule]}, registry)
                rejected = False
            except ValueError:
                rejected = True
            check('schedule validation rejects ' + name, rejected)
        for name, rules in (('duplicate id', [tw_rule, tw_rule]),
                            ('over 64 entries', [dict(tw_rule, id=f'r{i}') for i in range(65)]),
                            ('non-list', {}), ('non-object rule', ['rule']), ('missing fields', [{'id': 'empty'}])):
            try:
                _validate_patch({'time_windows': rules}, registry)
                rejected = False
            except ValueError:
                rejected = True
            check('schedule validation rejects ' + name, rejected)
        _validate_patch({'time_windows': [dict(tw_rule, target_type='pool', target='claude')]}, registry)
        _validate_patch({'time_windows': [dict(tw_rule, id=f'r{i}') for i in range(64)]}, registry)
        normalized = _merge(base, {'time_windows': [dict(tw_rule, days=['fri', 'mon'])]})
        check('schedule merge replaces and deep-copies rules in canonical weekday order',
              normalized['time_windows'][0]['days'] == ['mon', 'fri']
              and normalized['time_windows'][0]['note'] == 'Peak'
              and normalized['time_windows'][0]['enabled'] is True
              and _merge(normalized, {'time_windows': []})['time_windows'] == []
              and tw_rule['note'] == ' Peak ')
        nested_base = _merge(base, {'pool_economics': {'time_windows': {
            'monthly_usd': 20, 'monthly_cap_api_usd': 200}}})
        nested_patch = {'pool_economics': {'time_windows': {'monthly_usd': 25}},
                        'time_windows': [dict(tw_rule, days=['fri', 'mon'])]}
        _validate_patch(nested_patch, registry, context=nested_base)
        nested_merged = _merge(nested_base, nested_patch)
        check('root-only schedule normalization preserves a pool literally named time_windows',
              nested_merged['pool_economics']['time_windows'] == {'monthly_usd': 25, 'monthly_cap_api_usd': 200}
              and nested_merged['time_windows'][0]['days'] == ['mon', 'fri']
              and nested_base['pool_economics']['time_windows']['monthly_usd'] == 20)
        check('pool economics fragment merges bypass policy-root schedule handling',
              _merge(nested_base['pool_economics'], nested_patch['pool_economics'], _depth=1)
              == nested_merged['pool_economics'])
        tw_saved = save_policy({'time_windows': [tw_rule]}, now=now, reg_mod=reg)
        check('schedule save/load canonical round trip and convenience pool inference',
              load_policy(reg)['time_windows'] == tw_saved['time_windows']
              and check_agent_time_window('opus', now=midday, reg_mod=reg)['rule_id'] == 'peak'
              and check_agent_time_window('sonnet', now=midday, reg_mod=reg) is None
              and check_agent_time_window('opus', now=midday, policy={'time_windows': [pool_allow]},
                                          reg_mod=reg) is None)
        retired = dict(tw_rule, target='retired-agent')
        with open(os.environ['AGY_ROUTING_CONFIG'], 'w') as stream:
            json.dump({'time_windows': [retired, dict(retired, id='retired-pool', target_type='pool',
                                                     target='retired-pool')]}, stream)
        check('retired schedule targets remain readable and do not block registered agents',
              len(load_policy(reg)['time_windows']) == 2
              and check_agent_time_window('opus', now=midday, reg_mod=reg) is None)
        save_policy({'time_windows': []}, now=now, reg_mod=reg)

        # P1-14: missing Windows IANA tzdata must never quarantine a well-formed policy file.
        cfg_path = os.environ['AGY_ROUTING_CONFIG']
        with open(cfg_path, 'w', encoding='utf-8') as stream:
            json.dump({'time_windows': [dict(tw_rule, tz='America/Los_Angeles')]}, stream)
        cfg_bytes_before = open(cfg_path, 'rb').read()
        cfg_dir = os.path.dirname(cfg_path)
        corrupt_before = {n for n in os.listdir(cfg_dir) if '.corrupt-' in n}
        real_zoneinfo = ZoneInfo

        def _missing_tz_zoneinfo(key):
            if key in ('UTC', 'Etc/UTC'):
                return timezone.utc
            raise ZoneInfoNotFoundError(f'No time zone found with key {key}')

        with patch(__name__ + '.IS_WINDOWS', True), \
                patch.object(zoneinfo, 'TZPATH', ()), \
                patch.object(zoneinfo, 'available_timezones', return_value=set()), \
                patch(__name__ + '.ZoneInfo', side_effect=_missing_tz_zoneinfo):
            tz_loaded = load_policy(reg)
            tz_untouched = (os.path.isfile(cfg_path)
                            and open(cfg_path, 'rb').read() == cfg_bytes_before
                            and {n for n in os.listdir(cfg_dir) if '.corrupt-' in n} == corrupt_before)
            malformed_tz_rejected = []
            for bad_tz in ('', 'Not A TZ!!', '../etc'):
                try:
                    _validate_patch({'time_windows': [dict(tw_rule, tz=bad_tz)]}, registry)
                    malformed_tz_rejected.append(False)
                except ValueError:
                    malformed_tz_rejected.append(True)
            tz_fallback_eval_ok = True
            try:
                is_time_window_active(dict(tw_rule, tz='America/Los_Angeles'), midday)
            except Exception:
                tz_fallback_eval_ok = False
        check('P1-14: missing IANA tzdata never quarantines well-formed tz policy and preserves file intact',
              tz_untouched and tz_loaded['time_windows'][0]['tz'] == 'America/Los_Angeles'
              and all(malformed_tz_rejected) and tz_fallback_eval_ok)

        # P1-6: ZoneInfo is authoritative when tzdata exists; syntax only gates tzdata-less hosts.
        def _tz_accepted(name):
            try:
                _validate_patch({'time_windows': [dict(tw_rule, tz=name)]}, registry)
                return True
            except ValueError:
                return False

        if bool(zoneinfo.available_timezones()):
            check('P1-6: existing ZoneInfo aliases GMT/CET/Japan are accepted on tzdata hosts',
                  all(_tz_accepted(name) for name in ('GMT', 'CET', 'Japan', 'UTC', 'Asia/Shanghai')))
            check('P1-6: unknown or malformed timezones are rejected on tzdata hosts',
                  not any(_tz_accepted(name) for name in ('Unknown/Nowhere', 'Not A TZ!!', '../etc', '')))
        with patch.object(zoneinfo, 'available_timezones', return_value=set()), \
                patch(__name__ + '.ZoneInfo', side_effect=_missing_tz_zoneinfo):
            check('P1-6: tzdata-less hosts tolerate well-formed single-segment and Area/Location names only',
                  all(_tz_accepted(name) for name in ('GMT', 'CET', 'Japan', 'Europe/Berlin', 'Etc/GMT+5'))
                  and not any(_tz_accepted(name) for name in ('Not A TZ!!', '../etc', '', '/abs', 'a//b')))
        with patch.object(zoneinfo, 'available_timezones', return_value={'Europe/Berlin'}), \
                patch(__name__ + '.ZoneInfo', side_effect=_missing_tz_zoneinfo):
            check('P1-6: ZoneInfoNotFoundError on a host WITH tzdata always rejects',
                  not _tz_accepted('Unknown/Nowhere') and not _tz_accepted('GMT'))
        save_policy({'time_windows': []}, now=now, reg_mod=reg)
        live_dt = datetime.fromtimestamp(now, tz=timezone.utc)
        start = live_dt.replace(minute=0).strftime('%H:%M')
        end = live_dt.replace(hour=(live_dt.hour + 1) % 24, minute=0).strftime('%H:%M')
        live_rule = dict(tw_rule, start=start, end=end, days=[])
        tw_policy = _merge(base, {'time_windows': [live_rule], 'role_overrides': {
            'project-coding': {'pin': 'opus:high', 'cooldown_fallback': 'sol:high', 'escalate_to': 'opus'}}})
        rows.extend(run(aid='opus', thinking='high', role='project-coding', duration_s=50 + i,
                        exit_class='ok', outcome='clean', outcome_source='user') for i in range(5))
        tw_result = evaluate(tw_policy)
        tw_gated = blocked(tw_result, 'project-coding', 'opus:high')
        check('time-window gating retains historical evidence and runtime budgets',
              tw_gated['reason'] == 'time_window' and tw_gated['n'] == 5
              and tw_gated['time_window_blocked'] is True and tw_gated['time_window_rule_id'] == 'peak'
              and tw_gated['duration_model'] and tw_gated['effective_deadline_s'] > 0
              and tw_gated['time_window_summary'])
        check('pin uses cooldown fallback for a schedule block',
              tw_result['roles']['project-coding']['winner']['source'] == 'pin_fallback_time_window'
              and tw_result['roles']['project-coding']['winner']['pair_id'] == 'sol:high'
              and tw_result['roles']['project-coding']['winner']['pinned_unavailable_reason'] == 'time_window')
        check('schedules exclude executors, inspectors and escalation targets even in no-burn previews',
              all(c['agent_id'] != 'opus' and (c.get('escalate_to') or '').split(':')[0] != 'opus'
                  for role in evaluate(tw_policy, simulate_no_burn=True)['roles'].values() for c in role['candidates'])
              and all(role['winner'].get('agent_id') != 'opus'
                      and (role.get('inspector', {}).get('pair_id') or '').split(':')[0] != 'opus'
                      for role in tw_result['roles'].values()))
        check('time-window status includes active rules and only blocked registered targets',
              tw_result['time_window_status']['evaluated_at'] == now
              and tw_result['time_window_status']['active_rule_ids'] == ['peak']
              and set(tw_result['time_window_status']['blocked_agents']) == {'opus'}
              and tw_result['time_window_status']['blocked_agents']['opus']['target_type'] == 'agent'
              and tw_result['time_window_status']['blocked_pools'] == {})
        pool_result = evaluate(_merge(tw_policy, {'time_windows': [
            dict(live_rule, target_type='pool', target='claude')]}))
        check('pool schedules report blocked pool and all pool members',
              set(pool_result['time_window_status']['blocked_pools']) == {'claude'}
              and {'opus', 'sonnet', 'haiku'} <= set(pool_result['time_window_status']['blocked_agents'])
              and all(c['pool'] != 'claude' for role in pool_result['roles'].values() for c in role['candidates']))
        with patch(__name__ + '.load_policy', return_value=tw_policy):
            fallback = pick_quota_fallback(budget, reg, failed_pool='gpt-pi', mode='write', now=now)
        check('quota failover cannot resurrect time-window blocked agent',
              fallback['ok'] and fallback['agent_id'] != 'opus' and fallback['pool'] != 'gpt-pi')
        snap['pools']['claude'].update(state='COOLDOWN', cooldown_until=now + 3600)
        both_gates = evaluate(tw_policy)
        check('combined schedule/cooldown reasons preserve schedule fallback precedence',
              blocked(both_gates, 'project-coding', 'opus:high')['reasons'] == ['time_window', 'cooldown']
              and both_gates['roles']['project-coding']['winner']['source'] == 'pin_fallback_time_window')
        denied_tw = evaluate(_merge(tw_policy, {'deny_agents': ['opus']}))
        check('structural denial/tier gates precede schedule pin fallback',
              denied_tw['roles']['project-coding']['winner']['source'] == 'pin_blocked_gate'
              and denied_tw['roles']['project-coding']['winner']['pinned_unavailable_reason'] == 'denied'
              and blocked(tw_result, 'scout', 'opus:high')['reason'] == 'tier')
        snap['pools']['claude'] = dict(pool='claude', state='NORMAL')
        rows.clear()

        result = evaluate()
        haiku_prior = candidate(result, 'scout', 'haiku:high')

        # v1.0.0 PR2: deterministic prior, transfer and calibration release fixtures.
        _p01_repeat = evaluate()
        check('P01: fresh installation gives stable predictive ranking and separate conservative safety fields',
              result == _p01_repeat
              and all(role['winner'].get('pair_id') == _p01_repeat['roles'][rid]['winner'].get('pair_id')
                      for rid, role in result['roles'].items())
              and all(c['p_clean'] == c['p_mean'] and 0.0 <= c['p_lower'] <= c['p_mean']
                      and math.isclose(c['p_rank'], (1.0 - c['timeout_risk_at_budget']) * c['p_mean'])
                      and math.isclose(c['p_safe'], (1.0 - c['timeout_risk_at_budget']) * c['p_lower'])
                      and c['risk_budget'] == c['effective_timeout_s']
                      for role in result['roles'].values() for c in role['candidates']))
        _p02_hydrogen = _role_effort_prior(_defaults()['agent_profiles']['hydrogen'], 'project-coding', 'xhigh')
        _p02_unprofiled = _role_effort_prior({}, 'project-coding', 'xhigh')
        _p02_evidence = _evidence([], {}, 3, _p02_unprofiled, 0.16)
        check('P02: missing Hydrogen/unprofiled project-coding role uses 260s * 1.30, never generic 45/55s',
              _p02_hydrogen == _p02_unprofiled == 338.0
              and _p02_evidence['duration_prior_s'] == _p02_evidence['duration_estimate_s'] == 338.0
              and _prior_duration({'prior_dur_s': {'default': 55}}, 'project-coding') == 260.0)

        def _p_run(rid, aid, effort, duration, model='openai-codex/gpt-6.1-sol', **extra):
            return dict(run_id=rid, agent_id=aid, thinking=effort, role='project-coding',
                        ts=now - int(rid.rsplit('-', 1)[-1]) - 1, model=model, adapter='pi',
                        exit_class='ok', exit_code=0, outcome='clean', outcome_source='user',
                        duration_s=duration, **extra)

        _p03_donor = [_p_run(f'p03-{i}', 'sol', 'high', 368.0) for i in range(64)]
        _p03_grouped = {('sol', 'high', 'project-coding', 'openai-codex/gpt-6.1-sol'): _p03_donor}
        _p03_local, _p03_rows, _p03_source = _candidate_evidence_rows(
            _p03_grouped, 'sol', 'max', 'project-coding', 'openai-codex/gpt-6.1-sol',
            registry['agents'], reg, registry)
        _p03 = _evidence(_p03_local, {}, 4, 377.0, 0.45, donor_rows=_p03_rows,
                         donor_source=_p03_source, target_effort='max')
        check('P03: sol:high 368s transfers to sol:max as 464s and blends 16:8 with the immutable 377s prior',
              not _p03_local and _p03_source == 'sibling' and _p03['local_run_count'] == 0
              and _role_effort_prior(_defaults()['agent_profiles']['sol'], 'project-coding', 'max') == 377.0
              and _p03['duration_donor_weight'] == 16.0
              and math.isclose(_p03['duration_donor_target_s'], 368.0 * 1.45 / 1.15)
              and math.isclose(_p03['duration_estimate_s'], (8 * 377.0 + 16 * (368.0 * 1.45 / 1.15)) / 24)
              and 434.9 < _p03['duration_estimate_s'] < 435.1)
        _p04_donor = [_p_run(f'p04-{i}', 'sol', 'high', 368.0) for i in range(32)]
        _p04_grouped = {('sol', 'high', 'project-coding', 'openai-codex/gpt-6.1-sol'): _p04_donor}
        _p04_local, _p04_rows, _p04_source = _candidate_evidence_rows(
            _p04_grouped, 'sol-alias', 'high', 'project-coding', 'openai-codex/gpt-6.1-sol',
            registry['agents'], reg, registry)
        _p04 = _evidence(_p04_local, {}, 4, 299.0, 0.45, donor_rows=_p04_rows,
                         donor_source=_p04_source, target_effort='high')
        check('P04: exact-arm alias pools all artifact evidence and adapts a peer runtime prior without local counts',
              _p04_source == 'exact_arm' and _p04['donor_weight'] == 32.0
              and _p04['donor_rated_count'] == 32 and _p04['local_rated_count'] == 0
              and _p04['local_run_count'] == _p04['rated_n'] == 0
              and math.isclose(_p04['p_mean'], (8 * 0.88 + 32) / 40)
              and math.isclose(_p04['duration_estimate_s'], (8 * 299 + 32 * 368) / 40)
              and _p04['duration_model']['a'] == 9.0)

        # Exact-arm cross-account evidence is global; health, runtime adaptation,
        # workload pricing, and authority remain channel-local.
        exact_model = 'openai-codex/gpt-6.3-astra'
        exact_pi_rows = [dict(
            run_id=f'exact-pi-{i}', agent_id='astra', adapter='pi', model=exact_model,
            thinking='high', role='audit', complexity_tier='L3', ts=now - 1000 - i,
            exit_class='ok', exit_code=0, outcome='clean', outcome_source='user',
            duration_s=180.0, cost_api_eq=0.4, cost_usd=999.0, sub_rate=999.0)
            for i in range(64)]

        def exact_local_rows(count, *, duration=180.0, outcome='clean', exit_class='ok', **extra):
            return [dict(run_id=f'exact-omp-{i}', agent_id='omp-gpt-6-astra', adapter='omp',
                         model=exact_model, thinking='high', role='review', complexity_tier='L3',
                         ts=now - 100 + i, exit_class=exit_class, exit_code=0 if exit_class == 'ok' else 1,
                         outcome=outcome, outcome_source='user', duration_s=duration, **extra)
                    for i in range(count)]

        def exact_evaluate(evidence_rows=None, *, pi_h5=32.0, omp_h5=85.0, shared=False,
                           disabled=False, policy_patch=None, pool_updates=None):
            exact_registry = dict(routes={'pi': {'adapter': 'pi'}, 'omp': {'adapter': 'omp'}},
                agents={aid: dict(route=adapter, pool=pool, model=exact_model, enabled=not (disabled and adapter == 'omp'),
                                  thinking_levels=['high'], default_thinking='high')
                        for aid, adapter, pool in (('astra', 'pi', 'gpt-pi'), ('omp-gpt-6-astra', 'omp', 'gpt-omp'))})
            exact_snapshot = dict(collected_at=now, pools={
                pool: dict(pool=pool, conf='high', fetched_at=now, plan_type='plus',
                           email_hint='shared*' if shared else pool, weekly_rem_pct=70.0,
                           weekly_resets_at=now + 120 * 3600, window_5h_rem_pct=headroom,
                           window_5h_resets_at=now + 3 * 3600, **(pool_updates or {}).get(pool, {}))
                for pool, headroom in (('gpt-pi', pi_h5), ('gpt-omp', omp_h5))})
            exact_policy = _normalize_overrides(_merge(_default_policy(), {
                'blind_spot_review': False,
                'pool_economics': {pool: dict(billing_mode='subscription', monthly_usd=20.0,
                                             monthly_cap_api_usd=200.0)
                                   for pool in ('gpt-pi', 'gpt-omp')}}))
            if shared:
                exact_policy['pool_economics']['gpt-omp'] = {}
            if policy_patch:
                exact_policy = _normalize_overrides(_merge(exact_policy, policy_patch))
            prepared = dict(now=now, reg_data=exact_registry, policy=exact_policy, snapshot=exact_snapshot,
                budget_ev=real_budget.evaluate_all(exact_snapshot, reg_data=exact_registry, now=now),
                runs=exact_pi_rows if evidence_rows is None else evidence_rows, outcomes={},
                prices={'pool_billing': {'gpt-pi': 'subscription', 'gpt-omp': 'subscription'}},
                live_fx=None, observed_30d_api_usd=None, observed_30d_main_api_usd=None, validate_json=True)
            return evaluate_routing(real_budget, reg, now=now, only_roles=['review'],
                                    complexity_tier='L3', _prepared=prepared)

        exact_result = exact_evaluate()
        exact_pi = candidate(exact_result, 'review', 'astra:high')
        exact_omp = candidate(exact_result, 'review', 'omp-gpt-6-astra:high')
        check('exact-arm high: cold OMP qualifies and wins EC over established PI at 32%/85% 5h headroom',
              exact_omp['qualification_status'] == 'qualified'
              and exact_result['roles']['review']['winner']['pair_id'] == 'omp-gpt-6-astra:high'
              and exact_pi['lambda_pool'] == 1.96 and exact_omp['lambda_pool'] == 1.0
              and exact_omp['donor_source'] == 'exact_arm' and exact_omp['donor_weight'] == 64.0
              and math.isclose(exact_pi['p_mean'], exact_omp['p_mean'])
              and math.isclose(exact_pi['quality_sigma_p'], exact_omp['quality_sigma_p'])
              and exact_omp['local_run_count'] == exact_omp['local_rated_count'] == exact_omp['trusted_rated_n'] == 0
              and exact_omp['evidence'] == 'prior' and exact_omp['exec_recent_n'] == exact_omp['qual_recent_n'] == 0
              and math.isclose(exact_omp['p_exec'], 0.88 ** 0.35) and exact_pi['exec_ok_count'] == 64
              and exact_omp['expected_cost'] < exact_pi['expected_cost'])
        reversed_exact = exact_evaluate(pi_h5=85.0, omp_h5=32.0)
        check('exact-arm high: reversing independent 5h headroom makes PI win EC',
              reversed_exact['roles']['review']['winner']['pair_id'] == 'astra:high'
              and candidate(reversed_exact, 'review', 'astra:high')['lambda_pool'] == 1.0
              and candidate(reversed_exact, 'review', 'omp-gpt-6-astra:high')['lambda_pool'] == 1.96)

        for local_kind in ('unrated', 'running'):
            local = exact_local_rows(1, outcome='unrated', exit_class='running' if local_kind == 'running' else 'ok')
            added = candidate(exact_evaluate(exact_pi_rows + local), 'review', 'omp-gpt-6-astra:high')
            check('exact-arm evidence survives one local ' + local_kind + ' row without changing evidence labels/counts',
                  added['donor_source'] == 'exact_arm' and added['donor_weight'] == 64.0
                  and added['local_rated_count'] == added['trusted_rated_n'] == 0
                  and added['local_run_count'] == int(local_kind == 'unrated')
                  and added['in_flight_n'] == int(local_kind == 'running')
                  and added['evidence'] == ('low_n' if local_kind == 'unrated' else 'prior')
                  and math.isclose(added['p_mean'], exact_omp['p_mean'])
                  and added['qualification_status'] == 'qualified')

        for bad_dimension in ('execution', 'artifact'):
            local = exact_local_rows(5, outcome='rework' if bad_dimension == 'artifact' else 'fail',
                                     exit_class='ok' if bad_dimension == 'artifact' else 'error')
            degraded_exact = exact_evaluate(exact_pi_rows + local)
            degraded_omp = candidate(degraded_exact, 'review', 'omp-gpt-6-astra:high')
            check('excellent exact-arm PI ratings never hide local OMP ' + bad_dimension + ' degradation',
                  degraded_exact['roles']['review']['decision']['excluded_reasons']['omp-gpt-6-astra:high'] == 'degraded'
                  and degraded_exact['roles']['review']['winner']['pair_id'] == 'astra:high'
                  and degraded_omp['health_state'] == 'degraded' and degraded_omp['degraded']
                  and degraded_omp['exec_recent_n'] == 5
                  and degraded_omp['local_run_count'] == 5 and not degraded_omp['recovery_probe']
                  and degraded_omp['qual_degraded'] == (bad_dimension == 'artifact')
                  and degraded_omp['hard_failure_count'] == (5 if bad_dimension == 'execution' else 0)
                  and candidate(degraded_exact, 'review', 'astra:high')['health_state'] == 'healthy')

        slow_result = exact_evaluate(exact_pi_rows + exact_local_rows(80, duration=600.0))
        slow_omp = candidate(slow_result, 'review', 'omp-gpt-6-astra:high')
        adapted_pi = candidate(slow_result, 'review', 'astra:high')
        peer_prior = (8 * slow_omp['duration_calibrated_prior_s'] + 64 * 180) / 72
        check('sustained slow OMP execution outweighs 5h quota savings through local Gamma adaptation',
              slow_result['roles']['review']['winner']['pair_id'] == 'astra:high'
              and slow_omp['duration_model']['completed_n'] == 80 and slow_omp['duration_model']['a'] == 89
              and math.isclose(slow_omp['duration_estimate_s'], (8 * peer_prior + 80 * 600) / 88)
              and slow_omp['duration_estimate_s'] > 2 * adapted_pi['duration_estimate_s']
              and not slow_omp['degraded'] and slow_omp['expected_cost'] > adapted_pi['expected_cost'])

        duplicate_exact = exact_evaluate(exact_pi_rows + [dict(row) for row in exact_pi_rows] + exact_local_rows(1))
        pooled_pi = candidate(duplicate_exact, 'review', 'astra:high')
        pooled_omp = candidate(duplicate_exact, 'review', 'omp-gpt-6-astra:high')
        check('exact-arm posterior counts every run once and applies the prior once across both channels',
              pooled_pi['local_run_count'] == 64 and pooled_omp['local_run_count'] == 1
              and pooled_omp['quality_n_eff'] == pooled_pi['quality_n_eff'] == 73
              and math.isclose(pooled_omp['p_mean'], (8 * 0.88 + 65) / 73)
              and math.isclose(pooled_omp['p_lower'], pooled_pi['p_lower'])
              and pooled_omp['local_rated_count'] == pooled_omp['trusted_rated_n'] == 1)

        # P1-14: the first clean exact-arm peer rating must never discard valid local ratings.
        legacy_local = [dict(row, model='', run_id=row['run_id'] + '-legacy') for row in exact_local_rows(4)]
        lone_omp = candidate(exact_evaluate(legacy_local), 'review', 'omp-gpt-6-astra:high')
        peered_omp = candidate(exact_evaluate(legacy_local + exact_pi_rows[:1]), 'review', 'omp-gpt-6-astra:high')
        check('P1-14: adding 1 clean exact-arm peer smoothly maintains/improves quality without discarding local ratings',
              lone_omp['local_rated_count'] == peered_omp['local_rated_count'] == 4
              and lone_omp['quality_n_eff'] == 12 and peered_omp['donor_source'] == 'exact_arm'
              and peered_omp['quality_n_eff'] == 13
              and peered_omp['p_mean'] >= lone_omp['p_mean'] - 1e-12
              and math.isclose(peered_omp['p_mean'], (lone_omp['p_mean'] * 12 + 1) / 13))
        twin_rows = (exact_local_rows(3) + [dict(row, run_id=f'twin-pi-{i}') for i, row in enumerate(exact_pi_rows[:3])]
                     + [dict(row, model='', run_id=row['run_id'] + '-legacy') for row in exact_local_rows(2)]
                     + [dict(row, model='', run_id=f'twin-pi-legacy-{i}') for i, row in enumerate(exact_pi_rows[:2])])
        twin_result = exact_evaluate(twin_rows)
        twin_pi, twin_omp = candidate(twin_result, 'review', 'astra:high'), candidate(twin_result, 'review', 'omp-gpt-6-astra:high')
        check('P1-14: identical-history accounts see identical pooled arm quality evidence',
              twin_pi['quality_n_eff'] == twin_omp['quality_n_eff']
              and math.isclose(twin_pi['p_mean'], twin_omp['p_mean'])
              and twin_pi['donor_source'] == twin_omp['donor_source'] == 'exact_arm')

        for mismatch, change in (
                ('provider', {'model': 'other-provider/gpt-6.3-astra'}),
                ('version', {'model': 'openai-codex/gpt-6-astra'}),
                ('effort', {'thinking': 'xhigh'}),
                ('complexity', {'complexity_tier': 'L4'}),
                ('role', {'role': 'project-coding'}),
                ('model-less', {'model': ''}),
                ('expired', {'ts': now - 31 * 86400}),
                ('future', {'ts': now + 1})):
            mismatch_rows = [dict(row, **change) for row in exact_pi_rows]
            isolated = candidate(exact_evaluate(mismatch_rows), 'review', 'omp-gpt-6-astra:high')
            check('exact-arm transfer isolates ' + mismatch,
                  isolated['donor_source'] != 'exact_arm'
                  and isolated['duration_donor_source'] != 'exact_arm'
                  and isolated['price_donor_source'] != 'exact_arm'
                  and isolated['donor_weight'] <= 8.0 and isolated['local_run_count'] == 0)

        cross_effort = [dict(row, run_id=row['run_id'] + '-sibling', thinking='xhigh',
                             duration_s=900.0, cost_api_eq=9.0, outcome='rework')
                        for row in exact_local_rows(16)]
        precedence = candidate(exact_evaluate(exact_pi_rows + cross_effort), 'review', 'omp-gpt-6-astra:high')
        check('exact peers precede overlapping cross-effort siblings independently for quality, duration, and price',
              precedence['donor_source'] == precedence['duration_donor_source'] == precedence['price_donor_source'] == 'exact_arm'
              and precedence['donor_weight'] == precedence['price_donor_n'] == 64
              and math.isclose(precedence['p_mean'], exact_omp['p_mean'])
              and math.isclose(precedence['duration_estimate_s'], exact_omp['duration_estimate_s'])
              and math.isclose(precedence['base_api_eq_usd'], exact_omp['base_api_eq_usd']))

        bad_siblings = [dict(row, run_id=f'bad-sib-{i}', thinking='xhigh', outcome='rework')
                        for i, row in enumerate(exact_local_rows(64))]
        one_bad_peer = [dict(exact_pi_rows[0], run_id='one-bad-peer', outcome='rework')]
        sib_only = candidate(exact_evaluate(bad_siblings), 'review', 'omp-gpt-6-astra:high')
        sib_plus_one = candidate(exact_evaluate(bad_siblings + one_bad_peer), 'review', 'omp-gpt-6-astra:high')
        check('P1-14: first exact-arm peer rework rating retains residual sibling weight with no upward jump',
              sib_plus_one['donor_source'] == 'exact_arm'
              and math.isclose(sib_plus_one['p_mean'], sib_only['p_mean'], abs_tol=1e-9)
              and sib_plus_one['p_mean'] < 0.35)

        censored_peer = dict(exact_pi_rows[0], run_id='exact-censored', outcome='unrated',
                             exit_class='timeout_working', duration_s=9999.0,
                             timing={'censor_elapsed_s': 300.0})
        censored_result = candidate(exact_evaluate(exact_pi_rows + [censored_peer]), 'review', 'omp-gpt-6-astra:high')
        check('exact peer runtime includes right-censored exposure without fabricated local completions or health failures',
              math.isclose(censored_result['duration_estimate_s'],
                           (8 * censored_result['duration_calibrated_prior_s'] + 64 * 180 + 300) / 72)
              and censored_result['duration_donor_n'] == 64
              and censored_result['duration_model']['completed_n'] == censored_result['duration_model']['censored_n'] == 0
              and censored_result['active_timeout_count'] == censored_result['hard_failure_count'] == 0)

        censored_local = exact_local_rows(1, outcome='unrated', exit_class='timeout_working',
                                         timing={'censor_elapsed_s': 300.0})
        local_censor = candidate(exact_evaluate(exact_pi_rows + censored_local), 'review', 'omp-gpt-6-astra:high')
        check('exact-arm runtime adapts local censor exposure without treating a timeout as a completion or artifact',
              math.isclose(local_censor['duration_estimate_s'], exact_omp['duration_estimate_s'] + 300 / 8)
              and local_censor['duration_model']['a'] == 9 and local_censor['duration_model']['censored_n'] == 1
              and local_censor['duration_n'] == local_censor['local_rated_count'] == 0
              and local_censor['active_timeout_count'] == 1 and not local_censor['degraded'])

        for untrusted_change in (
                {'outcome_source': 'auto-exit'},
                {'outcome_source': 'orchestrator', 'outcome_evidence_kind': 'auto_rework'},
                {'exit_class': 'error', 'exit_code': 1}):
            ineligible = [dict(row, **untrusted_change) for row in exact_pi_rows]
            no_quality_transfer = candidate(exact_evaluate(ineligible), 'review', 'omp-gpt-6-astra:high')
            check('exact artifact transfer rejects untrusted or unsuccessfully executed ratings: ' + str(untrusted_change),
                  no_quality_transfer['donor_source'] != 'exact_arm'
                  and no_quality_transfer['donor_rated_count'] == no_quality_transfer['local_rated_count'] == 0
                  and no_quality_transfer['p_mean'] == 0.88
                  and no_quality_transfer['exec_recent_n'] == 0 and not no_quality_transfer['degraded']
                  and no_quality_transfer['duration_donor_source'] == 'exact_arm')

        local_costs = [dict(row, cost_api_eq=cost) for row, cost in zip(exact_local_rows(3), (2.0, 4.0, 100.0))]
        workload_result = exact_evaluate(exact_pi_rows + local_costs,
            policy_patch={'pool_economics': {'gpt-omp': {'monthly_usd': 40.0}}},
            pool_updates={'gpt-pi': {'reset_credits_count': 1, 'reset_credits_soonest': now + 3600}})
        workload_omp = candidate(workload_result, 'review', 'omp-gpt-6-astra:high')
        workload_prior = (8 * _defaults()['agent_profiles']['astra']['prior_api_eq_usd'] + 64 * 0.4) / 72
        check('exact price prior transfers API-equivalent median workload only, then learns the local median, never billing',
              math.isclose(workload_omp['base_api_eq_usd'], (8 * workload_prior + 3 * 4.0) / 11)
              and workload_omp['api_eq_p50_usd'] == 4.0 and workload_omp['priced_n'] == 3
              and workload_omp['price_donor_n'] == 64 and workload_omp['ec']['cash'] == 0.0
              and workload_result['economics']['pools']['gpt-omp']['monthly_usd'] == 40.0
              and workload_result['economics']['pools']['gpt-omp']['sub_rate'] == 0.2
              and workload_omp['sub_amortized_usd'] == round(workload_omp['direct_api_usd'] * 0.2, 4)
              and workload_omp['reset_credits_count'] == workload_omp['in_flight_pool_count'] == 0)

        shared_result = exact_evaluate(shared=True)
        shared_pi = candidate(shared_result, 'review', 'astra:high')
        shared_omp = candidate(shared_result, 'review', 'omp-gpt-6-astra:high')
        shared_econ = shared_result['economics']['pools']
        check('shared-account harness aliases never gain independent headroom or extra amortized capacity',
              shared_pi['canonical_pool_id'] == shared_omp['canonical_pool_id'] == 'gpt-pi'
              and shared_pi['lambda_pool'] == shared_omp['lambda_pool'] == 1.96
              and shared_pi['window_5h_eff_rem_pct'] == shared_omp['window_5h_eff_rem_pct'] == 32.0
              and shared_econ['gpt-omp']['billing_parent'] == 'gpt-pi'
              and shared_econ['gpt-pi']['billing_members'] == ['gpt-pi', 'gpt-omp']
              and shared_econ['gpt-omp']['billing_members'] == []
              and shared_econ['gpt-pi']['effective_monthly_cap_usd'] == shared_econ['gpt-omp']['effective_monthly_cap_usd'] == 200.0)
        disabled_result = exact_evaluate(disabled=True)
        check('disabled agents are structurally absent from routing pairs, candidates, and economics active-agent counts',
              _pairs({'agents': {'off': {'enabled': False}, 'on': {'enabled': None}}}) == {'on:': ('on', '')}
              and all(c['agent_id'] != 'omp-gpt-6-astra' for c in
                      disabled_result['roles']['review']['candidates'] + disabled_result['roles']['review']['gated_out'])
              and disabled_result['economics']['pools']['gpt-omp']['active_agents_count'] == 0)

        _p05_agents = {
            'donor': {'model': 'vendor/canonical-model', 'route': 'pi'},
            'alias': {'model': 'vendor/canonical-model', 'route': 'restricted'},
        }
        _p05_profiles = {'donor': {
            'family': 'unknown', 'qw': 1.0, 'roles': {'project-coding': 3},
            'capabilities': {'write': True, 'readonly_verified': True, 'no_tools_ok': True,
                             'long_ctx_1m': False, 'web_search': False},
            'specialty_authorities': ['backend-systems', 'audit-fix', 'reverify'],
            'prior_dur_s': dict(ROLE_DURATION_PRIORS), 'prior_api_eq_usd': 0.2,
        }}
        _p05_restricted = _resolve_agent_profile(
            'alias', _p05_agents['alias'], _p05_agents, _p05_profiles, 'restricted',
            {'restricted': {'write': False, 'readonly_verified': False, 'no_tools_ok': True}})
        _p05_compatible = _resolve_agent_profile(
            'alias', _p05_agents['alias'], _p05_agents, _p05_profiles, 'restricted',
            {'restricted': {'write': True, 'readonly_verified': True, 'no_tools_ok': True}})
        check('P05: exact-model specialty inheritance filters unsupported authorities and preserves channel restrictions',
              _p05_restricted['specialty_authorities'] == ['backend-systems']
              and _p05_restricted['specialty_authorities_inherited'] is True
              and _p05_restricted['specialty_authority_donor'] == 'donor'
              and _p05_restricted['capabilities']['write'] is False
              and _p05_restricted['capabilities']['readonly_verified'] is False
              and _p05_compatible['specialty_authorities'] == ['backend-systems', 'audit-fix', 'reverify'])

        # L4: a single local unrated/running/rated row must never erase inherited evidence.
        for local_kind in ('unrated', 'running', 'rated'):
            local_row = _p_run('local-0', 'sol', 'max', 100.0)
            if local_kind == 'unrated':
                local_row.pop('outcome')
                local_row.pop('outcome_source')
            elif local_kind == 'running':
                local_row.update(exit_class='running', exit_code=None, ev='start')
            groups = dict(_p03_grouped)
            groups[('sol', 'max', 'project-coding', 'openai-codex/gpt-6.1-sol')] = [local_row]
            local, donors, source = _candidate_evidence_rows(
                groups, 'sol', 'max', 'project-coding', 'openai-codex/gpt-6.1-sol',
                registry['agents'], reg, registry, dimension='quality', outcomes={})
            blended = _evidence(local, {}, 4, 377.0, 0.45, donor_rows=donors, donor_source=source, target_effort='max')
            count = int(local_kind == 'rated')
            local_duration = 0 if local_kind == 'running' else 1
            check('L4 P03/P04: one ' + local_kind + ' row retains bounded quality and duration donors',
                  blended['local_rated_count'] == count and blended['duration_n'] == local_duration
                  and blended['donor_weight'] == blended['duration_donor_weight'] == 16.0
                  and math.isclose(blended['p_mean'], (8 * 0.88 + 16 + count) / (24 + count))
                  and math.isclose(blended['duration_estimate_s'],
                                   (8 * 377 + 16 * (368 * 1.45 / 1.15) + local_duration * 100) / (24 + local_duration)))
        independent = {
            ('sol', 'max', 'project-coding', 'openai-codex/gpt-6.1-sol'): [local_row],
            ('sol', 'high', 'project-coding', 'openai-codex/gpt-6.1-sol'):
                [dict(row, outcome='unrated') for row in _p03_donor],
            ('sol-alias', 'high', 'project-coding', 'openai-codex/gpt-6.1-sol'): _p04_donor,
        }
        _, quality_donors, quality_source = _candidate_evidence_rows(
            independent, 'sol', 'max', 'project-coding', 'openai-codex/gpt-6.1-sol',
            registry['agents'], reg, registry, dimension='quality', outcomes={})
        _, duration_donors, duration_source = _candidate_evidence_rows(
            independent, 'sol', 'max', 'project-coding', 'openai-codex/gpt-6.1-sol',
            registry['agents'], reg, registry, dimension='duration')
        check('L4 P03/P04: duration-only sibling cannot mask canonical-model artifact evidence',
              quality_source == 'canonical_model' and len(quality_donors) == 32
              and duration_source == 'sibling' and len(duration_donors) == 64)
        for model in ('other/canonical-model', 'vendor/canonical-model-high', 'canonical-model'):
            changed_agents = copy.deepcopy(_p05_agents)
            changed_agents['alias']['model'] = model
            inherited = _resolve_agent_profile(
                'alias', changed_agents['alias'], changed_agents, _p05_profiles, 'pi',
                {'pi': {'write': True, 'readonly_verified': True, 'no_tools_ok': True}})
            check('L4 P05: specialty authority never crosses exact identity ' + model,
                  inherited['specialty_authorities'] == [] and not inherited.get('specialty_authorities_inherited'))
        diagnostic = [dict(_p_run(f'diagnostic-{i}', 'sol', 'high', 20.0),
                           outcome='rework', outcome_source='orchestrator', outcome_evidence_kind='auto_rework')
                      for i in range(10)]
        diagnostic_evidence = _evidence(diagnostic, {}, 4, 260.0, 0.45, now=now)
        check('L4 Artifact: diagnostic auto_rework cannot affect posterior, health or authority rating counts',
              diagnostic_evidence['local_rated_count'] == diagnostic_evidence['trusted_rated_n'] == 0
              and diagnostic_evidence['p_clean'] == 0.88 and not diagnostic_evidence['qual_degraded'])

        _p_cal_agents = {
            'arm-a': {'model': 'vendor/model-a', 'route': 'pi'},
            'arm-b': {'model': 'vendor/model-b', 'route': 'pi'},
            'arm-a-alias': {'model': 'vendor/model-a', 'route': 'pi'},
        }
        _p_cal_profiles = {aid: {'prior_dur_s': dict(ROLE_DURATION_PRIORS)} for aid in _p_cal_agents}
        _p06_rows = [_p_run(f'p06-{i}', 'arm-a' if i % 2 == 0 else 'arm-b', 'high', 20.0,
                            model=_p_cal_agents['arm-a' if i % 2 == 0 else 'arm-b']['model'])
                     for i in range(4)]
        _p06 = _duration_calibration(_p06_rows, 'project-coding', ROLES['project-coding'],
                                     _p_cal_agents, _p_cal_profiles, reg, registry)
        _p06_fast_mature = _duration_calibration(_p06_rows * 3, 'project-coding', ROLES['project-coding'],
                                                _p_cal_agents, _p_cal_profiles, reg, registry)
        check('P06: four fast observations cannot trigger calibration and mature fast history never lowers the prior',
              _p06['g_role'] == 1.0 and _p06['g_role_sample_count'] == 0
              and _p06_fast_mature['g_role'] == 1.0)
        _p07_rows = [_p_run(f'p07-{i}', 'arm-a' if i % 2 == 0 else 'arm-b', 'high', 600.0,
                            model=_p_cal_agents['arm-a' if i % 2 == 0 else 'arm-b']['model'])
                     for i in range(12)]
        _p07 = _duration_calibration(_p07_rows, 'project-coding', ROLES['project-coding'],
                                     _p_cal_agents, _p_cal_profiles, reg, registry)
        _p07_one_arm = _duration_calibration(
            [dict(row, agent_id='arm-a-alias' if i % 2 else 'arm-a', model='vendor/model-a')
             for i, row in enumerate(_p07_rows)],
            'project-coding', ROLES['project-coding'], _p_cal_agents, _p_cal_profiles, reg, registry)
        check('P07: eligible heavy history activates upward bounded g_role; aliases are one canonical arm',
              1.0 < _p07['g_role'] <= 2.5 and _p07['g_role_sample_count'] == 12
              and _p07['g_role_arm_count'] == 2 and _p07_one_arm['g_role'] == 1.0
              and _p07_one_arm['g_role_arm_count'] == 1)
        _p08_calibration = _duration_calibration(_p07_rows, 'project-coding', ROLES['project-coding'],
                                                _p_cal_agents, _p_cal_profiles, reg, registry)
        _p08_first = _evidence([], {}, 4, 299.0, 0.45, **_p07)
        _p08_second = _evidence([], {}, 4, 299.0, 0.45, **_p08_calibration)
        check('P08: repeated evaluation keeps immutable d_0 and has zero recursive calibration drift',
              _p08_calibration == _p07 and _p08_first == _p08_second
              and _p08_first['duration_prior_s'] == 299.0
              and math.isclose(_p08_first['duration_calibrated_prior_s'], 299.0 * _p07['g_role'])
              and math.isclose(_p08_first['duration_estimate_s'], 299.0 * _p07['g_role']))
        _p09 = _evidence([_p_run('p09-0', 'sol', 'high', 368.0)], {}, 4, 299.0, 0.45)
        _p09_candidate = dict(duration_model=_p09['duration_model'], p_mean=_p09['p_mean'], p_lower=_p09['p_lower'])
        _runtime_budget(_p09_candidate, 'project-coding', {'timeout_s': 600}, ROLES['project-coding'])
        check('P09: clean 368s run under a 600s execution budget has no false timeout attribution',
              _p09['active_timeout_count'] == _p09['hard_failure_count'] == 0
              and _p09_candidate['risk_budget'] == _p09_candidate['effective_timeout_s'] == 600
              and _p09_candidate['effective_deadline_s'] == 540
              and math.isclose(_p09_candidate['timeout_risk_at_budget'],
                               _survival(_p09['duration_model'], 600))
              and math.isclose(_p09_candidate['p_rank'],
                               (1.0 - _p09_candidate['timeout_risk_at_budget']) * _p09['p_mean'])
              and math.isclose(_p09_candidate['p_safe'],
                               (1.0 - _p09_candidate['timeout_risk_at_budget']) * _p09['p_lower']))

        # Cold-start admission exercises real posterior/runtime/scoring and tier gates
        # against a 40/40 incumbent, without changing the legacy fixture's ledger.
        admission_agents = {
            aid: dict(route=route, pool=pool, model=model, thinking_levels=efforts, default_thinking='high')
            for aid, route, pool, model, efforts in (
                ('hydrogen', 'agy', 'agy', 'gemini-4-hydrogen', ['high']),
                ('pi-hydrogen', 'pi', 'pi-ultra', 'google-ai-ultra/gemini-4-hydrogen', ['high', 'xhigh']),
                ('neon', 'agy', 'agy', 'gemini-4-neon', ['high']),
                ('pi-neon', 'pi', 'pi-ultra', 'google-ai-ultra/gemini-4-neon', ['high']),
                ('pi-k3-2-flash', 'pi', 'kimi', 'kimi/k3-2-flash', ['high']),
                ('new-tier3', 'pi', 'pi-ultra', 'vendor/new-tier3', ['high']),
                ('new-tier2', 'pi', 'pi-ultra', 'vendor/new-tier2', ['high']),
                ('new-tier1', 'pi', 'pi-ultra', 'vendor/new-tier1', ['high']),
            )}
        admission_pools = {pool: dict(pool=pool, state='NORMAL', reset_credits_count=1,
                                     reset_credits_soonest=now + 3600)
                           for pool in ('agy', 'pi-ultra', 'kimi')}
        admission_policy = _normalize_overrides(_merge(_default_policy(), {'agent_profiles': {
            f'new-tier{tier}': {'baseline_mode': 'preset', 'preset_tier': tier} for tier in (1, 2, 3)}}))

        def admission_run(aid, index, outcome='clean'):
            return dict(_p_run(f'admission-{index}', aid, 'high', 100.0,
                               model=admission_agents[aid]['model'], complexity_tier='L3'), outcome=outcome)

        incumbent_runs = [admission_run('pi-k3-2-flash', i) for i in range(40)]
        admission_inputs = dict(
            now=now, reg_data=dict(version=1, routes=registry['routes'], agents=admission_agents),
            policy=admission_policy, snapshot=dict(collected_at=now, pools=admission_pools),
            budget_ev=dict(pools=admission_pools, gate_pool=None, stale=False),
            runs=incumbent_runs, outcomes={}, prices={'pool_billing': {
                pool: 'subscription' for pool in admission_pools}},
            live_fx=None, observed_30d_api_usd=None, observed_30d_main_api_usd=None, validate_json=True)

        def admission_evaluate(level='L3', newcomer_runs=()):
            return evaluate_routing(budget, reg, complexity_tier=level, only_roles=['project-coding'],
                                    _prepared=dict(admission_inputs, runs=incumbent_runs + list(newcomer_runs)))

        cold_admission = admission_evaluate()
        cold_decision = cold_admission['roles']['project-coding']['decision']
        cold_new = candidate(cold_admission, 'project-coding', 'new-tier3:high')
        cold_incumbent = candidate(cold_admission, 'project-coding', 'pi-k3-2-flash:high')
        check('cold admission: unrated pi-hydrogen high/xhigh qualify alongside seasoned pi-k3-2-flash on L3',
              all(candidate(cold_admission, 'project-coding', pair)['qualification_status'] == 'qualified'
                  and candidate(cold_admission, 'project-coding', pair)['local_rated_count'] == 0
                  and candidate(cold_admission, 'project-coding', pair)['tier'] == 3
                  for pair in ('pi-hydrogen:high', 'pi-hydrogen:xhigh'))
              and cold_incumbent['qualification_status'] == 'qualified'
              and cold_incumbent['local_rated_count'] == cold_incumbent['clean_count'] == 40)
        check('cold admission: default Tier-3 at N=8 qualifies even against a 40/40 incumbent',
              cold_new['quality_n_eff'] == PRIOR_WEIGHT and cold_new['p_mean'] == TIER_PRIORS[3]
              and cold_decision['quality_reference'] == cold_incumbent['p_safe'] > TIER_PRIORS[3]
              and math.isclose(cold_new['quality_admission_reference'], TIER_PRIORS[3])
              and cold_new['qualification_status'] == 'qualified')
        for failure_n in (2, 3):
            failed_admission = admission_evaluate(newcomer_runs=[
                admission_run('new-tier3', 100 + i, 'fail') for i in range(failure_n)])
            failed_new = candidate(failed_admission, 'project-coding', 'new-tier3:high')
            check(f'cold admission: 0/{failure_n} clean rapidly lowers the posterior and excludes by quality_envelope',
                  failed_new['local_rated_count'] == failure_n and failed_new['clean_count'] == 0
                  and not failed_new['degraded']
                  and math.isclose(failed_new['p_mean'], PRIOR_WEIGHT * TIER_PRIORS[3] / (PRIOR_WEIGHT + failure_n))
                  and failed_new['p_rank'] < cold_new['p_rank']
                  and failed_new['p_rank'] < failed_new['quality_admission_reference'] - QUALITY_DELTA['L3']
                  and failed_admission['roles']['project-coding']['decision']['excluded_reasons']['new-tier3:high']
                  == 'quality_envelope')
        clean_admission = admission_evaluate(newcomer_runs=[
            admission_run('new-tier3', 100 + i) for i in range(5)])
        clean_new = candidate(clean_admission, 'project-coding', 'new-tier3:high')
        check('cold admission: 5/5 clean upgrades predictive quality above the Tier-3 prior',
              clean_new['local_rated_count'] == clean_new['clean_count'] == 5
              and math.isclose(clean_new['p_mean'], (PRIOR_WEIGHT * TIER_PRIORS[3] + 5) / (PRIOR_WEIGHT + 5))
              and clean_new['p_rank'] > cold_new['p_rank']
              and clean_new['p_rank'] > TIER_PRIORS[3]
              and clean_new['qualification_status'] == 'qualified')
        l4_admission = admission_evaluate('L4')
        for level, burn_result, pair in (('L3', cold_admission, 'pi-hydrogen:high'),
                                         ('L4', l4_admission, 'pi-neon:high')):
            cold_burn = candidate(burn_result, 'project-coding', pair)
            check(f'cold admission: {level} predictive qualification does not bypass conservative burn floor',
                  cold_burn['qualification_status'] == 'qualified'
                  and cold_burn['p_rank'] > BURN_MIN[level] > cold_burn['p_safe']
                  and cold_burn['pool_lambda'] < 1.0 and cold_burn['applied_lambda'] == 1.0
                  and not cold_burn['burn_eligible'] and cold_burn['burn_credit'] == 0.0
                  and cold_burn['burn_ineligible_reason'] == f'p_safe_below_{level}_{BURN_MIN[level]:.2f}')
        check('cold admission: L4 strictly excludes all Tier-1/2/3 models before quality admission',
              all(blocked(l4_admission, 'project-coding', pair)['reason'] == 'tier'
                  for pair in ('new-tier1:high', 'new-tier2:high', 'new-tier3:high', 'pi-hydrogen:high',
                               'pi-hydrogen:xhigh', 'pi-k3-2-flash:high'))
              and all(c['tier'] == 4 for c in l4_admission['roles']['project-coding']['decision']['qualified_candidates']))

        admission_curve = [economic_decision([
            decision_candidate('anchor', 0.97, 1.0, p_safe=0.94, quality_n_eff=48),
            decision_candidate('new', 0.85, 0.5, p_safe=0.70, quality_n_eff=n_eff)], level='L3')
            for n_eff in (0, 8, 16, 80, 800)]
        curve_new = [next(c for c in d['eligible_candidates'] if c['agent_id'] == 'new') for d in admission_curve]
        check('cold admission: prior ceiling recedes smoothly with effective local/donor evidence',
              all(math.isclose(c['quality_admission_reference'],
                               0.94 - PRIOR_WEIGHT / max(PRIOR_WEIGHT, n_eff) * (0.94 - TIER_PRIORS[3]))
                  for c, n_eff in zip(curve_new, (0, 8, 16, 80, 800)))
              and curve_new[0]['quality_admission_reference'] == curve_new[1]['quality_admission_reference']
              and all(a['quality_admission_reference'] < b['quality_admission_reference']
                      for a, b in zip(curve_new[1:], curve_new[2:]))
              and curve_new[1]['qualification_status'] == 'qualified'
              and curve_new[-1]['exclusion_reason'] == 'quality_envelope')
        changed_safety = economic_decision([
            decision_candidate('anchor', 0.97, 1.0, p_safe=0.93, quality_n_eff=48),
            decision_candidate('new', 0.85, 0.5, p_safe=0.70, quality_n_eff=8)], level='L3')
        check('cold admission: snapshot identity includes conservative quality and effective evidence',
              admission_curve[1]['snapshot_id'] != admission_curve[2]['snapshot_id']
              and admission_curve[1]['snapshot_id'] != changed_safety['snapshot_id'])

        check('ordered action roles and complete legacy, agy and Flash Lite profile coverage',
              list(ROLES) == ['scout', 'fast-task', 'project-coding', 'review', 'advisor']
              and set(_defaults()['agent_profiles']) == set(profiles) | agy_ids | explicit_new_ids
              and list(result['roles']) == list(ROLES))
        check('read-only cache interface and unbounded thirty-day ledger', calls[:3] == [('snapshot', {'refresh': False, 'now': now}), ('budget', {'now': now}), ('runs', {'limit': None, 'days': None, 'now': now})])
        tier_rows_before = list(rows)
        rows[:] = [run(complexity_tier=tier, exit_class='ok', duration_s=i * 10,
                       parent_conv_id=f'tier-{tier}', cost_api_eq=i / 10)
                   for i, tier in enumerate(fleet_metrics.COMPLEXITY_TIERS, 1)]
        tier_unsliced = evaluate(only_roles=['scout'])
        check('routing omitted, empty and all complexity filters preserve the exact legacy response',
              tier_unsliced == evaluate(only_roles=['scout'], complexity_tier='')
              == evaluate(only_roles=['scout'], complexity_tier='all')
              and 'complexity_tier' not in tier_unsliced)
        # Evidence isolation is exercised on a Tier-4 scout override so the same pair stays
        # eligible in every L1..L4 slice; the capability-floor gate is asserted separately.
        flagship_scout = _merge(base, {'agent_profiles': {'haiku': {
            'baseline_mode': 'custom', 'roles': {'scout': 4, 'fast-task': 1}}}})
        for i, tier in enumerate(fleet_metrics.COMPLEXITY_TIERS, 1):
            tier_view = evaluate(flagship_scout, only_roles=['scout'], complexity_tier=tier)
            tier_candidate = candidate(tier_view, 'scout', 'haiku:high')
            check(f'routing complexity_tier={tier} isolates historical evidence before grouping',
                  tier_view['complexity_tier'] == tier and tier_candidate['n'] == 1
                  and tier_candidate['conv_n'] == 1 and tier_candidate['dur_p50_s'] == i * 10
                  and tier_candidate['api_eq_p50_usd'] == i / 10)
        for tier in fleet_metrics.COMPLEXITY_TIERS:
            band_low = fleet_metrics._ALLOCATION_BANDS[tier][0]
            scout_slice = evaluate(only_roles=['scout'], complexity_tier=tier)['roles']['scout']
            haiku_ok = any(c['pair_id'] == 'haiku:high' for c in scout_slice['candidates'])
            haiku_gate = next((c for c in scout_slice['gated_out'] if c['pair_id'] == 'haiku:high'), None)
            check(f'routing complexity_tier={tier} enforces scout Tier >= {band_low} (Tier-1 haiku gated above L1)',
                  scout_slice['effective_min_tier'] == max(1, band_low)
                  and scout_slice['role_floor'] == 'L1' and scout_slice['tier_applicable'] is True
                  and all(c['tier'] >= band_low for c in scout_slice['candidates'])
                  and (haiku_ok if band_low <= 1 else (haiku_gate is not None and haiku_gate['reason'] == 'tier'))
                  and (scout_slice['winner']['pair_id'] is None) == (not scout_slice['candidates']))
        rows[:] = [run(complexity_tier='L4', exit_class='ok', duration_s=40)]
        l4_scout = evaluate(only_roles=['scout'], complexity_tier='L4')['roles']['scout']
        check('explicit L4 scout stays in routing L4, never recomputed into L1',
              candidate(evaluate(flagship_scout, only_roles=['scout'], complexity_tier='L4'), 'scout', 'haiku:high')['n'] == 1
              and candidate(evaluate(flagship_scout, only_roles=['scout'], complexity_tier='L1'), 'scout', 'haiku:high')['n'] == 0)
        check('L4 scout gates Tier-1 haiku on tier and never ranks a sub-flagship winner',
              blocked(dict(roles={'scout': l4_scout}), 'scout', 'haiku:high')['reason'] == 'tier'
              and l4_scout['effective_min_tier'] == 4 and l4_scout['candidates'] == []
              and l4_scout['winner']['pair_id'] is None and l4_scout['ec']['ranked'] == []
              and l4_scout['loss']['winner'] is None)
        for owns_meta, expected_tier in (({'owns_count': 4}, 'L4'),
                                        ({'owns': ['a', 'b', 'c', 'd']}, 'L4'),
                                        ({'owns_count': None, 'owns': ('a', 'b', 'c', 'd')}, 'L4'),
                                        ({'owns_count': 3, 'owns': ['a', 'b', 'c', 'd']}, 'L3'),
                                        ({'owns_count': '4', 'owns': ['a', 'b', 'c', 'd']}, 'L3'),
                                        ({'owns_count': True, 'owns': ['a', 'b', 'c', 'd']}, 'L3')):
            # Tier-4 opus stays eligible in both L3 and L4 slices of a min_tier=3 custom role.
            rows[:] = [run(aid='opus', role='custom-check', specialty='reverify', complexity_tier='invalid',
                           exit_class='ok', duration_s=77, **owns_meta)]
            owns_policy = _merge(base, {
                'blind_spot_review': False,
                'custom_roles': {'custom-check': {
                    'label': 'Custom Check', 'mode': 'read-only', 'min_tier': 3,
                    'deadline_s': 150, 'inherit_from': 'review'}},
            })
            check(f'routing fallback complexity matches usage/scoring owns semantics: {owns_meta!r}',
                  candidate(evaluate(owns_policy, only_roles=['custom-check'], complexity_tier=expected_tier),
                            'custom-check', 'opus:high')['n'] == 1
                  and candidate(evaluate(owns_policy, only_roles=['custom-check'], complexity_tier=
                                         'L3' if expected_tier == 'L4' else 'L4'),
                                'custom-check', 'opus:high')['n'] == 0)
        rows[:] = [run(aid='sonnet', role='write', complexity_tier='invalid', specialty='reverify',
                       exit_class='ok', duration_s=77)]
        derived_tier = fleet_metrics.derive_complexity_tier(role_table(base).get('project-coding'),
                                                          role='project-coding', specialty='reverify')
        pc_l1 = evaluate(only_roles=['project-coding'], complexity_tier='L1')['roles']['project-coding']
        check('routing derives invalid or missing complexity from normalized roles and specialty',
              candidate(evaluate(only_roles=['project-coding'], complexity_tier=derived_tier),
                        'project-coding', 'sonnet:high')['n'] == 1
              and candidate(evaluate(only_roles=['project-coding'], complexity_tier='L3'),
                            'project-coding', 'sonnet:high')['n'] == 0
              and pc_l1['tier_applicable'] is False and pc_l1['candidates'] == []
              and blocked(dict(roles={'project-coding': pc_l1}), 'project-coding', 'sonnet:high')['reason']
                  == 'complexity_floor')
        rows[0].pop('complexity_tier')
        check('routing derives complexity for legacy rows without an explicit tier',
              candidate(evaluate(only_roles=['project-coding'], complexity_tier=derived_tier),
                        'project-coding', 'sonnet:high')['n'] == 1)
        rejected_tiers = 0
        for invalid_tier in ('bogus', 'unknown', 'l1', None, []):
            try:
                evaluate(complexity_tier=invalid_tier)
            except ValueError:
                rejected_tiers += 1
        check('routing rejects invalid complexity tiers', rejected_tiers == 5)
        rows[:] = tier_rows_before
        check('sparse roles are hard gates, never a tier-one fallback', blocked(result, 'review', 'haiku:high')['reason'] == 'tier' and blocked(result, 'advisor', 'codex:')['reason'] == 'tier')
        check('priors retain null observed durations, prices and clean rates', candidate(result, 'scout', 'haiku:high')['evidence'] == 'prior' and all(candidate(result, 'scout', 'haiku:high')[key] is None for key in ('dur_p50_s', 'api_eq_p50_usd', 'clean_rate')))
        check('readonly verification comes from adapter code (omp verified, eligible for review)',
              candidate(result, 'review', 'omp-sol:high')['capabilities']['readonly_verified'] is True
              and blocked(result, 'scout', 'omp-sol:high')['capabilities']['readonly_verified'] is True
              and blocked(result, 'scout', 'omp-sol:high')['reason'] == 'tier')
        # Deliberately spoof JSON capability while granting roles to expose the cap gate on unverified kimi-cli.
        spoofed = _defaults()
        spoofed['agent_profiles']['omp-sol']['roles'].update(scout=2, review=4)
        spoofed['agent_profiles']['kcode']['roles'].update(scout=2, review=4)
        spoofed['agent_profiles']['kcode']['capabilities']['readonly_verified'] = True
        registry['agents']['kcode']['route'] = 'kimi-cli'
        with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
            json.dump(registry, stream)
        with patch(__name__ + '._defaults', return_value=spoofed):
            spoof = evaluate()
        check('kimi-cli cannot spoof readonly_verified in profiles while omp is verified for scout and review',
              blocked(spoof, 'scout', 'kcode:high')['reason'] == 'cap:readonly_verified'
              and blocked(spoof, 'review', 'kcode:high')['reason'] == 'cap:readonly_verified'
              and blocked(spoof, 'review', 'kcode:high')['capabilities']['readonly_verified'] is False
              and candidate(spoof, 'scout', 'omp-sol:high')['capabilities']['readonly_verified'] is True
              and candidate(spoof, 'review', 'omp-sol:high')['capabilities']['readonly_verified'] is True)
        no_caps = copy.deepcopy(spoofed)
        no_caps['agent_profiles']['k3']['capabilities']['write'] = False
        no_caps['agent_profiles']['sol']['capabilities']['no_tools_ok'] = False
        with patch(__name__ + '._defaults', return_value=no_caps):
            cap_result = evaluate()
        check('write and no-tools capability gates apply before scoring', blocked(cap_result, 'project-coding', 'k3:high')['reason'] == 'cap:write' and blocked(cap_result, 'advisor', 'sol:high')['reason'] == 'cap:no_tools_ok')
        registry['agents']['kcode']['route'] = 'pi'
        with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
            json.dump(registry, stream)
        snap['pools']['kimi'].update(burning)
        burn, normal = evaluate(), evaluate(simulate_no_burn=True)
        b, nb = candidate(burn, 'project-coding', 'k3:high'), candidate(normal, 'project-coding', 'k3:high')
        check('burn overlay is orthogonal to quality; only burn-eligible pairs receive its discount',
              b['lambda_pool'] == curve(95, 6) and b['is_burn'] and nb['lambda_pool'] == 1
              and not nb['is_burn'] and b['p_clean'] == nb['p_clean']
              and b['applied_lambda'] == (b['lambda_pool'] if b['burn_eligible'] else 1.0)
              and b['ec']['quota'] == _defaults()['base_quota_usd'] * b['qw'] * b['applied_lambda']
              and (b['ec']['quota'] < nb['ec']['quota'] if b['burn_eligible'] else b['ec']['quota'] == nb['ec']['quota']))
        snap['pools']['claude'].update(burning, weekly_hours_left=60.0)
        timed_burn = evaluate()
        k_soon = candidate(timed_burn, 'project-coding', 'k3:high')
        c_later = candidate(timed_burn, 'project-coding', 'sonnet:high')
        check('burn urgency scales with time to weekly reset', k_soon['lambda_pool'] == curve(95, 6) < c_later['lambda_pool'] == curve(95, 60) < 0.75 and k_soon['weekly_hours_left'] == 6.0)
        for _pk in ('kimi', 'claude'):
            snap['pools'][_pk].update(not_burning)
        focus = ('global', ['kimi'], now + 3600)
        focused, unburned = evaluate(), evaluate(simulate_no_burn=True)
        check('focus gates other pools only in live view', blocked(focused, 'scout', 'haiku:high')['reason'] == 'focus_pool' and candidate(unburned, 'scout', 'haiku:high')['lambda_pool'] == 1)
        snap['pools']['kimi']['state'] = 'CONSERVE'
        check('focused pool burns even when conserving; simulation retains neutral conservation price',
              candidate(evaluate(), 'scout', 'k3:high')['is_burn']
              and candidate(evaluate(simulate_no_burn=True), 'scout', 'k3:high')['pool_lambda']
              == candidate(evaluate(simulate_no_burn=True), 'scout', 'k3:high')['lambda_normal'] >= 1)
        focus = None
        check('conserve quota multiplier is 2.6', candidate(evaluate(), 'scout', 'k3:high')['lambda_pool'] == 2.6)
        snap['pools']['kimi']['state'] = 'NORMAL'
        snap['pools']['claude'].update(state='COOLDOWN', cooldown_until=now + 7200)
        cooled = evaluate(simulate_no_burn=True)
        check('cooldown always gates, including simulations, with time left', blocked(cooled, 'scout', 'haiku:high')['reason'] == 'cooldown' and blocked(cooled, 'scout', 'haiku:high')['cooldown_hours_left'] == 2)
        # Cooldown candidates still carry real historical evidence for read-only insights
        # while remaining strictly excluded from live dispatch.
        _saved_rows = list(rows)
        rows.extend(run(aid='spark', thinking='high', role='scout', duration_s=25 + i,
                        exit_class='ok', outcome='clean', outcome_source='user')
                    for i in range(5))
        _saved_muse = copy.deepcopy(snap['pools'].get('muse'))
        snap['pools']['muse'] = dict(pool='muse', state='COOLDOWN', cooldown_until=now + 7200, fetched_at=now - 5)
        cooled_ev = evaluate(simulate_no_burn=True)
        _spark_gated = blocked(cooled_ev, 'scout', 'spark:high')
        check('cooldown agent with historical runs stays gated but exposes real efficiency evidence',
              _spark_gated['reason'] == 'cooldown'
              and _spark_gated['reasons'] == ['cooldown']
              and _spark_gated['n'] == 5
              and _spark_gated['est_dur_s'] is not None and _spark_gated['est_dur_s'] > 0
              and 0 < _spark_gated['p_clean'] < 1
              and isinstance(_spark_gated['duration_model'], dict)
              and _spark_gated['effective_deadline_s'] is not None
              and not any(c['pair_id'] == 'spark:high' for c in cooled_ev['roles']['scout']['candidates'])
              and cooled_ev['roles']['scout']['winner'].get('pair_id') != 'spark:high')
        rows[:] = _saved_rows
        if _saved_muse is not None:
            snap['pools']['muse'] = _saved_muse
        else:
            snap['pools'].pop('muse', None)
        # Focus-pool exhaustion fallback (universal quota fallback)
        # Undated pool record must NOT relax focus even when aggregate snapshot is fresh
        snap['pools']['claude'].pop('fetched_at', None)
        snap['pools']['claude'].update(state='COOLDOWN', cooldown_until=now + 7200)
        focus = ('global', ['claude'], now + 3600)
        _undated = evaluate()
        check('undated cooldown pool record does NOT relax locked focus_pool',
              _undated['roles']['scout']['focus_pool_exhausted'] is False)
        snap['pools']['claude'].update(state='COOLDOWN', cooldown_until=now + 7200, fetched_at=now - 5)
        _exhausted = evaluate()
        check('locked focus_pool [claude] in cooldown falls back outside with focus_fallback_cooldown',
              _exhausted['roles']['scout']['winner']['source'] == 'focus_fallback_cooldown'
              and _exhausted['roles']['scout']['focus_pool_exhausted'] is True
              and _exhausted['roles']['scout']['winner'].get('pool') not in (None, 'claude'))
        focus = ('global', ['claude', 'muse'], now + 3600)
        _partial = evaluate()
        check('locked focus_pool [claude, muse] with muse healthy stays inside muse',
              _partial['roles']['scout']['winner'].get('pool') == 'muse'
              and _partial['roles']['scout']['winner']['source'] != 'focus_fallback_cooldown'
              and _partial['roles']['scout']['focus_pool_exhausted'] is False)
        # pick_quota_fallback: write excludes failed claude pool; read-only refuses unverified omp
        focus = ('global', ['claude'], now + 3600)
        _fb_relaxed = pick_quota_fallback(budget, reg, failed_agent='sonnet', failed_pool='claude', mode='write', role='project-coding', now=now)
        check('pick_quota_fallback relaxes focus only when all focused pools cooled',
              _fb_relaxed.get('ok') is True and _fb_relaxed.get('pool') != 'claude' and _fb_relaxed.get('focus_relaxed') is True)
        focus = None
        snap['pools']['claude'].update(state='NORMAL')
        snap['pools']['claude'].pop('cooldown_until', None)
        snap['pools']['claude'].pop('fetched_at', None)
        _fb_write = pick_quota_fallback(budget, reg, failed_agent='sonnet', failed_pool='claude', mode='write', role='project-coding', now=now)
        check('pick_quota_fallback write picks healthy fallback excluding claude',
              _fb_write.get('ok') is True and _fb_write.get('pool') != 'claude' and _fb_write.get('agent_id') != 'sonnet')
        _fb_ro_omp = pick_quota_fallback(budget, reg, failed_agent='sol', failed_pool='gpt-pi,claude,kimi,muse,grok,codex', mode='read-only', role='review', now=now)
        check('pick_quota_fallback read-only accepts verified omp-sol for review',
              _fb_ro_omp.get('ok') is True and _fb_ro_omp.get('agent_id') == 'omp-sol' and _fb_ro_omp.get('pool') == 'gpt-omp')
        _saved_kimi_routes = {aid: cfg['route'] for aid, cfg in registry['agents'].items() if cfg.get('pool') == 'kimi'}
        for aid in _saved_kimi_routes:
            registry['agents'][aid]['route'] = 'kimi-cli'
        with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
            json.dump(registry, stream)
        _fb_ro_kimi = pick_quota_fallback(budget, reg, failed_agent='haiku', failed_pool='gpt-pi,claude,muse,grok,gpt-omp', mode='read-only', role='scout', now=now)
        check('pick_quota_fallback read-only refuses unverified kimi-cli',
              _fb_ro_kimi.get('ok') is False)
        # P0.2 strict ALL: [claude, kimi] claude cooled, kimi healthy-but-unverified (kimi-cli) must NOT relax
        snap['pools']['claude'].update(state='COOLDOWN', cooldown_until=now + 7200, fetched_at=now - 5)
        snap['pools']['kimi'].update(state='NORMAL', fetched_at=now - 5)
        snap['pools']['gpt-omp'].update(state='NORMAL', fetched_at=now - 5)
        snap['pools']['gpt-pi'].update(state='NORMAL', fetched_at=now - 5)
        focus = ('global', ['claude', 'kimi'], now + 3600)
        _strict_unv = evaluate()
        check('[claude, kimi-cli] with claude cooled and kimi-cli healthy-unverified does NOT relax focus',
              _strict_unv['roles']['scout']['focus_pool_exhausted'] is False
              and _strict_unv['roles']['scout']['winner'].get('pair_id') is None)
        for aid, rname in _saved_kimi_routes.items():
            registry['agents'][aid]['route'] = rname
        with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
            json.dump(registry, stream)
        snap['pools']['kimi'].pop('fetched_at', None)
        focus = ('global', ['claude', 'omp'], now + 3600)
        _strict = evaluate()
        check('[claude, omp] with claude cooled: scout stays unrelaxed (no omp tier), review picks verified omp-sol',
              _strict['roles']['scout']['focus_pool_exhausted'] is False
              and _strict['roles']['scout']['winner'].get('pair_id') is None
              and _strict['roles']['review']['winner'].get('pair_id') == 'omp-sol:high')
        focus = None
        snap['pools']['claude'].update(state='NORMAL')
        snap['pools']['claude'].pop('cooldown_until', None)
        for _pk in ('claude', 'gpt-omp', 'gpt-pi'):
            snap['pools'][_pk].pop('fetched_at', None)
        _exclude_snap_saved = copy.deepcopy(snap)
        focus = {'scope': 'global', 'mode': 'exclude', 'agents': ['claude'], 'expires_at': now + 3600}
        _excluded = evaluate()
        check('global exclude uses excluded_pool gates and never exposes a legacy focus tuple',
              blocked(_excluded, 'scout', 'haiku:high')['reason'] == 'excluded_pool'
              and blocked(_excluded, 'scout', 'haiku:high')['reasons'] == ['excluded_pool']
              and _excluded['budget']['focus_pool'] is None
              and _excluded['budget']['focus_rule'] == focus
              and candidate(_excluded, 'scout', 'k3:high')['focus_allowed'] is True)
        check('exclude complement receives no artificial focus burn discount',
              candidate(_excluded, 'project-coding', 'k3:high')['lambda_pool'] == 1.0
              and candidate(_excluded, 'project-coding', 'k3:high')['is_burn'] is False
              and candidate(_excluded, 'project-coding', 'k3:high')['burn_reason'] is None
              and all(not c.get('is_burn') for c in _excluded['roles']['project-coding']['candidates']))
        focus = ('session', ['kimi'], now + 3600, 'exclude')
        _session_excluded = evaluate()
        check('session exclude 4-tuple takes the same deny path without affecting global output compatibility',
              blocked(_session_excluded, 'scout', 'k3:high')['reason'] == 'excluded_pool'
              and _session_excluded['budget']['focus_rule']['scope'] == 'session'
              and _session_excluded['budget']['focus_rule']['mode'] == 'exclude'
              and _session_excluded['budget']['focus_pool'] is None)
        _grok_overlay = _pool_overlay(
            'grok', {'grok': {'state': 'NORMAL'}},
            {'scope': 'global', 'mode': 'exclude', 'agents': ['claude']}, False, reg, now)
        check('exclude overlay leaves pools without a 5h window clean and unburned',
              _grok_overlay['window_5h_rem_pct'] is None and _grok_overlay['burst_guarded'] is False
              and _grok_overlay['focus_allowed'] is True and _grok_overlay['is_burn'] is False)
        # With every non-excluded pool cooled, the excluded healthy pool is the
        # universal fallback; a single healthy non-excluded pool forbids relaxation.
        snap['pools'].setdefault('codex', {'pool': 'codex'})
        for _pk, _rec in snap['pools'].items():
            if _pk == 'claude':
                _rec.update(state='NORMAL', fetched_at=now - 5)
                _rec.pop('cooldown_until', None)
            else:
                _rec.update(state='COOLDOWN', cooldown_until=now + 7200, fetched_at=now - 5)
        focus = {'scope': 'global', 'mode': 'exclude', 'agents': ['claude'], 'expires_at': now + 3600}
        _exclude_exhausted = evaluate()
        check('exclude exhaustion recovers excluded_pool candidates only after all non-excluded backends cool',
              _exclude_exhausted['roles']['project-coding']['focus_pool_exhausted'] is True
              and _exclude_exhausted['roles']['project-coding']['winner']['pool'] == 'claude'
              and _exclude_exhausted['roles']['project-coding']['winner']['source'] == 'focus_fallback_cooldown')
        _exclude_fb = pick_quota_fallback(
            budget, reg, mode='write', role='project-coding', now=now)
        check('pick_quota_fallback marks a recovered excluded candidate as focus_relaxed',
              _exclude_fb.get('ok') is True and _exclude_fb.get('pool') == 'claude'
              and _exclude_fb.get('focus_relaxed') is True)
        snap['pools']['kimi'].update(state='NORMAL')
        snap['pools']['kimi'].pop('cooldown_until', None)
        _exclude_partial = evaluate()
        check('one healthy non-excluded backend prevents exclude relaxation and artificial burn',
              _exclude_partial['roles']['project-coding']['focus_pool_exhausted'] is False
              and _exclude_partial['roles']['project-coding']['winner']['pool'] == 'kimi'
              and blocked(_exclude_partial, 'project-coding', 'sonnet:high')['reason'] == 'excluded_pool'
              and candidate(_exclude_partial, 'project-coding', 'k3:high')['lambda_pool'] == 1.0)
        focus = {'scope': 'global', 'mode': 'exclude', 'agents': ['claude'], 'expires_at': now - 1}
        _exclude_expired = evaluate()
        check('expired exclude rules are ignored in memory',
              _exclude_expired['budget']['focus_rule'] is None
              and not any(c.get('reason') == 'excluded_pool'
                          for role in _exclude_expired['roles'].values() for c in role['gated_out']))
        snap = _exclude_snap_saved
        focus = None
        # ---- Audit regression tests (P1 #1-#4, P2 #5, #7) ----
        _audit_snap_saved = copy.deepcopy(snap)
        # P1 #1: classified recovery_unconfirmed / inflated COOLDOWN never relaxes focus; raw snapshot decides.
        _orig_eb = budget.evaluate_budget

        def _inflated_eb(flag):
            def _eb(snapshot, **kw):
                pools_c = copy.deepcopy(snapshot['pools'])
                pools_c['claude'].update(state='COOLDOWN', refresh_pending=True)
                if flag:
                    pools_c['claude']['recovery_unconfirmed'] = True
                return dict(pools=pools_c, gate_pool=focus, stale=False)
            return _eb
        snap['pools']['claude'].update(state='NORMAL', fetched_at=now - 5)
        snap['pools']['claude'].pop('cooldown_until', None)
        focus = ('global', ['claude'], now + 3600)
        budget.evaluate_budget = _inflated_eb(True)
        _uc_flag = evaluate()
        _uc_fb = pick_quota_fallback(budget, reg, failed_agent='sonnet', failed_pool='claude', mode='write',
                                     role='project-coding', now=now)
        budget.evaluate_budget = _inflated_eb(False)
        _uc_noflag = evaluate()
        snap['pools']['claude'].update(state='COOLDOWN', cooldown_until=now + 7200)
        _uc_confirmed = evaluate()
        budget.evaluate_budget = _orig_eb
        check('audit P1#1: recovery_unconfirmed / inflated classified COOLDOWN never relaxes focus; only raw snapshot cooldown does',
              _uc_flag['roles']['scout']['focus_pool_exhausted'] is False
              and _uc_flag['roles']['scout']['winner'].get('pair_id') is None
              and _uc_fb.get('focus_relaxed') is not True and _uc_fb.get('pool') != 'claude'
              and _uc_noflag['roles']['scout']['focus_pool_exhausted'] is False
              and _uc_confirmed['roles']['scout']['focus_pool_exhausted'] is True)
        snap = copy.deepcopy(_audit_snap_saved)
        # P1 #2: exclude fallback universe = registered agent pools (built-ins only for an empty registry).
        check('audit P1#2: exclude fallback backends come from registered pools, built-ins only when registry is empty',
              _exclude_fallback_backends({'a': {'pool': 'gpt-pi'}, 'b': {'pool': 'claude'}, 'c': 'bad',
                                          'd': {'pool': ''}, 'e': {'pool': 'gpt-omp'}}, ['claude'], reg) == ['pi', 'omp']
              and _exclude_fallback_backends({}, ['claude'], reg) == [b for b in _BUILTIN_GATE_BACKENDS if b != 'claude']
              and _exclude_fallback_backends({'a': {'pool': 'claude'}}, ['claude'], reg) == [])
        for _pk, _rec in snap['pools'].items():
            if _pk == 'claude':
                _rec.update(state='NORMAL', fetched_at=now - 5)
            else:
                _rec.update(state='COOLDOWN', cooldown_until=now + 7200, fetched_at=now - 5)
        snap['pools'].pop('codex', None)  # registered codex pool has no telemetry -> not positively cooled
        focus = {'scope': 'global', 'mode': 'exclude', 'agents': ['claude'], 'expires_at': now + 3600}
        _excl_unknown = evaluate()
        snap['pools']['codex'] = dict(pool='codex', state='COOLDOWN', cooldown_until=now + 7200, fetched_at=now - 5)
        _excl_all = evaluate()
        with patch(__name__ + '._exclude_fallback_backends', return_value=[]):
            _excl_empty = evaluate()
        check('audit P1#2: a registered non-excluded backend without positive cooldown blocks exclude relaxation',
              _excl_unknown['roles']['project-coding']['focus_pool_exhausted'] is False
              and _excl_all['roles']['project-coding']['focus_pool_exhausted'] is True
              and _excl_empty['roles']['project-coding']['focus_pool_exhausted'] is False)
        snap = copy.deepcopy(_audit_snap_saved)
        # P1 #3: inspector never resurrects an excluded reviewer; allowlists keep the cross-focus exemption.
        _excl_set = ['claude', 'pi', 'omp', 'muse', 'grok', 'codex']
        focus = {'scope': 'global', 'mode': 'exclude', 'agents': _excl_set, 'expires_at': None}
        _insp_excl = evaluate()
        _ie = _insp_excl['roles']['project-coding'].get('inspector') or {}
        focus = ('global', ['kimi'], None)
        _insp_only = evaluate()
        _io = _insp_only['roles']['project-coding'].get('inspector') or {}
        check('audit P1#3: exclude-mode inspector is never an excluded reviewer; only-mode keeps cross-focus exemption',
              _insp_excl['roles']['project-coding']['winner'].get('pool') == 'kimi'
              and _ie.get('mode') == 'shadow'
              and _ie.get('pair_id') is None and _ie.get('reason') == 'no_independent_inspector'
              and _ie.get('focus_exemption_needed') is not True
              and _insp_only['roles']['project-coding']['winner'].get('pool') == 'kimi'
              and _io.get('pair_id') is not None and _io.get('focus_exemption_needed') is True)
        # P1 #4: --no-burn simulation keeps the deny list hard.
        _ov_ex = _pool_overlay('claude', {'claude': {'state': 'NORMAL'}},
                               {'scope': 'global', 'mode': 'exclude', 'agents': ['claude']}, True, reg, now)
        _ov_only = _pool_overlay('claude', {'claude': {'state': 'NORMAL'}}, ('global', ['kimi'], None), True, reg, now)
        focus = {'scope': 'global', 'mode': 'exclude', 'agents': ['claude'], 'expires_at': None}
        _nb_excl = evaluate(simulate_no_burn=True)
        _nb_plan = plan_for_role(budget, reg, 'scout', simulate_no_burn=True, now=now)
        _claude_ids = {aid for aid, a in registry['agents'].items() if a.get('pool') == 'claude'}
        check('audit P1#4: simulate_no_burn never disables exclude; plan --no-burn never suggests an excluded executor',
              _ov_ex['focus_excluded'] is True and _ov_ex['focus_allowed'] is False
              and _ov_only['focus_excluded'] is False
              and blocked(_nb_excl, 'scout', 'haiku:high')['reason'] == 'excluded_pool'
              and all(c['pool'] != 'claude' for r in _nb_excl['roles'].values() for c in r['candidates'])
              and _nb_plan.get('pool') != 'claude' and _nb_plan.get('agent_id') not in _claude_ids
              and not any((' ' + aid + ' ') in (_nb_plan.get('suggested_cmd') or '') for aid in _claude_ids))
        focus = None
        snap = copy.deepcopy(_audit_snap_saved)
        # P2 #5: legacy gate module without active_gate_rule preserves exclude mode in the read-only view.
        _gate_path = os.environ['AGY_FLEET_CONFIG']
        _gate_prev = open(_gate_path).read() if os.path.exists(_gate_path) else None
        _orig_sibling = _sibling
        _legacy_gate = SimpleNamespace(active_focus_pool=lambda cfg, conv_id=None: ('global', ['legacy'], None))

        def _write_gate(cfg):
            with open(_gate_path, 'w') as stream:
                json.dump(cfg, stream)
        _lv = _LegacyReadOnlyBudget(real_budget, reg, registry)
        _empty_snap = {'collected_at': now, 'pools': {}}
        with patch(__name__ + '._sibling', side_effect=lambda name: _legacy_gate if name == 'fleet-gate.py' else _orig_sibling(name)):
            _write_gate({'only_agents': {'agents': ['claude'], 'expires_at': None, 'mode': 'exclude'},
                         'session_only': {'conv-s': {'agents': ['kimi'], 'expires_at': now + 600, 'mode': 'exclude'},
                                          'conv-e': {'agents': ['muse'], 'expires_at': now - 1, 'mode': 'exclude'}}})
            _lg_g = _lv.evaluate_budget(_empty_snap, now=now)['gate_rule']
            _lg_s = _lv.evaluate_budget(_empty_snap, now=now, conv_id='conv-s')['gate_rule']
            _lg_e = _lv.evaluate_budget(_empty_snap, now=now, conv_id='conv-e')['gate_rule']
            _write_gate({'only_agents': {'agents': ['kimi'], 'expires_at': None}})
            _lg_o = _lv.evaluate_budget(_empty_snap, now=now)['gate_rule']
            _write_gate({})
            _lg_t = _lv.evaluate_budget(_empty_snap, now=now)
        if _gate_prev is None:
            os.unlink(_gate_path)
        else:
            with open(_gate_path, 'w') as stream:
                stream.write(_gate_prev)
        check('audit P2#5: legacy gate fallback keeps exclude mode, session precedence and expiry before the 3-tuple',
              _lg_g == {'scope': 'global', 'mode': 'exclude', 'agents': ['claude'], 'expires_at': None}
              and _lg_s == {'scope': 'session', 'mode': 'exclude', 'agents': ['kimi'], 'expires_at': now + 600}
              and _lg_e == _lg_g
              and _lg_o == {'scope': 'global', 'mode': 'only', 'agents': ['kimi'], 'expires_at': None}
              and _lg_t['gate_rule'] == {'scope': 'global', 'mode': 'only', 'agents': ['legacy'], 'expires_at': None}
              and _lg_t['gate_pool'] == ('global', ['legacy'], None))
        # P2 #7: default CLI path forwards --conv-id / ANTIGRAVITY_CONVERSATION_ID to evaluate_routing.
        import io as _io_mod
        from contextlib import redirect_stdout as _redirect_stdout
        _cli_seen = []

        def _fake_eval(*a, **kw):
            _cli_seen.append(kw.get('conv_id'))
            return {'ok': True}
        with patch(__name__ + '.evaluate_routing', side_effect=_fake_eval), patch.dict(os.environ), \
                _redirect_stdout(_io_mod.StringIO()):
            os.environ['ANTIGRAVITY_CONVERSATION_ID'] = 'conv-env'
            with patch.object(sys, 'argv', ['agent-routing.py']):
                _rc_env = main()
            with patch.object(sys, 'argv', ['agent-routing.py', '--conv-id', 'conv-flag']):
                _rc_flag = main()
            os.environ.pop('ANTIGRAVITY_CONVERSATION_ID', None)
            with patch.object(sys, 'argv', ['agent-routing.py']):
                _rc_none = main()
        check('audit P2#7: default CLI evaluate_routing receives --conv-id or ANTIGRAVITY_CONVERSATION_ID',
              _cli_seen == ['conv-env', 'conv-flag', None] and _rc_env == _rc_flag == _rc_none == 0)
        snap = _audit_snap_saved
        focus = None
        _saved_kimi_routes2 = {aid: cfg['route'] for aid, cfg in registry['agents'].items() if cfg.get('pool') == 'kimi'}
        for aid in _saved_kimi_routes2:
            registry['agents'][aid]['route'] = 'kimi-cli'
        with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
            json.dump(registry, stream)
        _fb_ro_flag = pick_quota_fallback(budget, reg, failed_agent='haiku', failed_pool='gpt-pi,claude,muse,grok,gpt-omp', mode='read-only', role='scout', now=now, allow_unverified_readonly=True)
        for aid, rname in _saved_kimi_routes2.items():
            registry['agents'][aid]['route'] = rname
        with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
            json.dump(registry, stream)
        check('pick_quota_fallback read-only refuses unverified kimi-cli even with opt-in flag',
              _fb_ro_flag.get('ok') is False)
        _fb_stateful = pick_quota_fallback(budget, reg, failed_agent='sonnet', failed_pool='claude', mode='write', role='project-coding', now=now, stateful=True)
        check('pick_quota_fallback --stateful excludes non-stateful adapters',
              _fb_stateful.get('ok') is True and _fb_stateful.get('route') not in ('codex', 'grok', 'kimi-cli'))
        _fb_excl = pick_quota_fallback(budget, reg, failed_agent='sonnet', failed_pool='claude,muse', mode='write', role='project-coding', now=now)
        check('pick_quota_fallback excludes multiple failed pools (comma-separated)',
              _fb_excl.get('ok') is True and _fb_excl.get('pool') not in ('claude', 'muse'))
        snap['pools']['claude']['state'] = 'NORMAL'
        c = candidate(result, 'scout', 'haiku:high')
        fb = 1.0 - c['timeout_risk_at_budget']
        fh = 1.0 - _survival(c['duration_model'], min(c['effective_deadline_s'], c['effective_timeout_s']))
        p_bad = max(0.0, fb - c['p_rank'])
        check('EC has a strict p_rank outcome partition and seven non-overlapping components',
              math.isclose(c['ec']['total'], max(0.01, sum(c['ec'][k] for k in ('quota', 'cash', 'wait', 'rework', 'timeout', 'takeover'))))
              and math.isclose(c['ec']['wait'], c['expected_occupied_s'] / 60 * 0.18)
              and math.isclose(c['ec']['rework'], p_bad * (c['escalation_target_base_cost'] + ROLES['scout']['bad_outcome_usd']))
              and math.isclose(c['ec']['timeout'], (1 - fb) * (c['escalation_target_base_cost'] + ROLES['scout']['bad_outcome_usd'] * 0.5))
              and math.isclose(c['ec']['takeover'], p_bad * (1 - c['p_artifact_clean']) ** 2 * 0.45)
              and math.isclose(sum(c['outcome_probabilities'].values()), 1.0))
        check('diagnostic Loss uses the same disjoint partition and actual-budget timeout risk',
              math.isclose(c['p_clean_by_D'], (c['p_rank'] if c['effective_deadline_s'] >= c['effective_timeout_s']
                                               else c['p_rank'] * fh / fb))
              and math.isclose(c['loss']['quality'], p_bad * 28)
              and math.isclose(c['loss']['timeout'], (1 - fb) * 45)
              and math.isclose(c['loss']['total'], max(0.5, sum(c['loss'][k] for k in ('quality', 'timeout', 'time', 'cash', 'quota')))))
        # P1-15: p_clean_by_D = p_mean * F(min(D, B)); D >= B must equal p_rank (no F(B)^2).
        _dl_long = dict(c, effective_deadline_s=c['effective_timeout_s'] * 3.0)
        _score(_dl_long, 'scout', False, c['escalation_target_base_cost'], 1.0)
        _dl_eq = dict(c, effective_deadline_s=c['effective_timeout_s'])
        _score(_dl_eq, 'scout', False, c['escalation_target_base_cost'], 1.0)
        _dl_short = dict(c, effective_deadline_s=c['effective_timeout_s'] * 0.25)
        _score(_dl_short, 'scout', False, c['escalation_target_base_cost'], 1.0)
        _fb_short = 1.0 - _dl_short['timeout_risk_at_budget']
        _fh_short = 1.0 - _survival(c['duration_model'], _dl_short['effective_deadline_s'])
        check('P1-15: p_clean_by_D equals p_rank when D >= B and p_mean * F(D) when D < B (no double discount)',
              _dl_long['p_clean_by_D'] == _dl_long['p_rank'] and _dl_eq['p_clean_by_D'] == _dl_eq['p_rank']
              and (_fb_short <= 0 or math.isclose(_dl_short['p_clean_by_D'], _dl_short['p_rank'] * _fh_short / _fb_short))
              and _dl_short['p_clean_by_D'] <= _dl_short['p_rank'] + 1e-12
              and (_fb_short >= 1.0 or _dl_long['p_clean_by_D'] > _dl_long['p_rank'] * _fb_short))
        repeated_result = evaluate()
        check('EC ordering is canonical, Loss is diagnostic, and repeated evaluation is deterministic',
              all(r['ec']['ranked'] == [c['pair_id'] for c in r['decision']['ordered_candidates']]
                  and r['winner']['pair_id'] == (r['decision']['ordered_candidates'][0]['pair_id']
                                                if r['decision']['ordered_candidates'] else None)
                  and (not r['loss']['ranked'] or 'largest component delta' in r['loss']['diff_sentence'])
                  for r in result['roles'].values()) and result == repeated_result)
        check('Pareto frontier exactly matches duration/quality dominance', all(c['is_pareto'] == (not any(o['est_dur_s'] <= c['est_dur_s'] and o['p_clean'] >= c['p_clean'] and (o['est_dur_s'] < c['est_dur_s'] or o['p_clean'] > c['p_clean']) for o in r['candidates'])) for r in result['roles'].values() for c in r['candidates']))
        # Economics enriches every focus-eligible pair before focus filtering;
        # the default empty plan map must retain legacy quota accounting.
        base_quota = _defaults()['base_quota_usd']
        check('empty economics defaults preserve legacy quota and loss pricing',
              base['pool_economics'] == {} and base['usd_cny_rate'] is None
              and base['fx_fee_pct'] == DEFAULT_FX_FEE_PCT
              and result['economics']['fx_spot_rate'] == DEFAULT_USD_CNY_RATE
              and result['economics']['usd_cny_rate'] == round(DEFAULT_USD_CNY_RATE * (1.0 + DEFAULT_FX_FEE_PCT / 100.0), 4)
              and result['economics']['fx_source'] == 'fallback'
              and result['economics']['fx_manual'] is False
              and all(c['pricing_source'] == 'quota_fallback' and c['sub_amortized_usd'] is None
                      and c['sub_efficiency_x'] is None and c['direct_api_usd'] == round(c['base_api_eq_usd'], 4)
                      and c['ec']['quota'] == base_quota * c['qw'] * c['applied_lambda']
                      and math.isclose(c['loss']['quota'], (lambda x: x if x <= 25 else 25 + 6.5 * math.log1p((x - 25) / 6.5))(c['qw'] * c['applied_lambda'] * 6.5))
                      for r in result['roles'].values() for c in r['candidates']))
        economics_patch = {'usd_cny_rate': 7.8, 'pool_economics': {
            'claude': {'monthly_usd': 20, 'monthly_cap_api_usd': 200},
            'future-plan': {'billing_mode': 'subscription', 'monthly_usd': 10, 'monthly_cap_api_usd': 40}}}
        plan_policy = _merge(base, economics_patch)
        plan_result = evaluate(plan_policy)
        plan_c = candidate(plan_result, 'scout', 'haiku:high')
        plan_api = haiku_prior['direct_api_usd']
        plan_sub = round(plan_api * 0.1, 4)
        expanded_sub = round(plan_api * 0.05, 4)
        check('subscription economics exposes normalized monthly capacity, efficiency and amortized USD',
              plan_result['economics']['usd_cny_rate'] == 7.8
              and all(plan_result['economics']['pools']['claude'][key] == value for key, value in dict(
                  billing_mode='subscription', monthly_usd=20.0, monthly_currency='USD',
                  effective_monthly_usd=20.0, monthly_cap_api_usd=200.0,
                  resets_per_month=4.33, live_reset_credits=0, effective_monthly_cap_usd=200.0,
                  sub_efficiency_x=10.0, sub_rate=0.1, priced=True, cap_source='manual',
                  observed_30d_api_usd=None, billing_parent=None, billing_parent_source=None,
                  default_billing_parent=None, billing_members=['claude'],
                  active_agents_count=3).items())
              and plan_c['billing_mode'] == 'subscription' and plan_c['pricing_source'] == 'subscription_plan'
              and plan_c['direct_api_usd'] == plan_api and plan_c['sub_amortized_usd'] == plan_sub
              and plan_c['sub_efficiency_x'] == 10.0 and plan_c['ec']['cash'] == 0.0
              and plan_c['ec']['quota'] == plan_sub * plan_c['lambda_pool']
              and math.isclose(plan_c['loss']['quota'], (plan_sub / base_quota) * plan_c['lambda_pool'] * 6.5))
        fx_plan = _merge(base, {'pool_economics': {
            'kimi': {'monthly_usd': 134.4, 'monthly_currency': 'CNY', 'monthly_cap_api_usd': 200}}})
        fx_res = evaluate_routing(budget, reg, policy=fx_plan, now=now,
                                  live_fx={'rates': {'CNY': 6.72, 'HKD': 7.83, 'EUR': 0.92}, 'source': 'test-fx'})
        fx_monthly = round((134.4 / 6.72) * 1.015, 4)
        check('A5: foreign monthly_currency adds fee after spot conversion and preserves display FX map',
              fx_res['economics']['pools']['kimi']['effective_monthly_usd'] == fx_monthly == 20.3
              and fx_monthly > 134.4 / 6.72
              and fx_res['economics']['pools']['kimi']['sub_efficiency_x'] == round(200 / fx_monthly, 2)
              and fx_res['economics']['fx_effective_rates']['USD'] == 1.0
              and fx_res['economics']['fx_effective_rates']['CNY'] == round(6.72 * 1.015, 4)
              and fx_res['economics']['usd_cny_rate'] == round(6.72 * 1.015, 4)
              and fx_res['economics']['fx_effective_rates']['HKD'] == round(7.83 * 1.015, 4)
              and fx_res['economics']['fx_effective_rates']['EUR'] == round(0.92 * 1.015, 4))
        for currency, amount, spot in (('USD', 20.0, 1.0), ('HKD', 156.6, 7.83), ('EUR', 18.4, 0.92)):
            currency_policy = _merge(base, {'pool_economics': {
                'kimi': {'monthly_usd': amount, 'monthly_currency': currency, 'monthly_cap_api_usd': 200}}})
            currency_result = evaluate_routing(budget, reg, policy=currency_policy, now=now,
                                               live_fx={'rates': {currency: spot}, 'source': 'test-fx'})
            check('A5: ' + currency + ' billing converts at spot and charges fees only on foreign bills',
                  currency_result['economics']['pools']['kimi']['effective_monthly_usd']
                  == (20.0 if currency == 'USD' else 20.3))
        manual_result = evaluate_routing(budget, reg, policy=_merge(fx_plan, {'usd_cny_rate': 6.72}),
                                         now=now, live_fx={'rates': {'CNY': 7.0}, 'source': 'test-fx'})
        no_fee_result = evaluate_routing(budget, reg, policy=_merge(fx_plan, {'fx_fee_pct': 0}),
                                         now=now, live_fx={'rates': {'CNY': 6.72}, 'source': 'test-fx'})
        check('A5: manual CNY all-in rate and zero fee preserve spot-only subscription charge',
              manual_result['economics']['pools']['kimi']['effective_monthly_usd'] == 20.0
              and manual_result['economics']['usd_cny_rate'] == 6.72
              and manual_result['economics']['fx_effective_rates']['CNY'] == 6.72
              and no_fee_result['economics']['pools']['kimi']['effective_monthly_usd'] == 20.0)
        # At the finite-ratio boundary, dividing by a fee-marked display rate
        # would incorrectly overflow efficiency and reject this valid plan.
        finite_fx_plan = {'pool_economics': {
            'kimi': {'monthly_usd': 6.68, 'monthly_currency': 'CNY', 'monthly_cap_api_usd': 1.79e308}}}
        fx_cases = (
            ('default fee', {}, {}, True),
            ('omitted fee inherits zero', {}, {'fx_fee_pct': 0}, False),
            ('null fee restores default', {'fx_fee_pct': None}, {'fx_fee_pct': 0}, True),
            ('explicit zero fee overrides saved fee', {'fx_fee_pct': 0}, {'fx_fee_pct': 1.5}, False),
            ('omitted fee inherits markup', {}, {'fx_fee_pct': 1.5}, True),
            ('omitted manual FX inherits all-in rate', {}, {'usd_cny_rate': 6.6, 'fx_fee_pct': 0}, True),
            ('manual FX never adds a fee', {}, {'usd_cny_rate': 6.8, 'fx_fee_pct': 15}, False),
            ('explicit manual FX overrides saved rate', {'usd_cny_rate': 6.6, 'fx_fee_pct': 0},
             {'usd_cny_rate': 6.8}, True),
            ('null manual FX restores spot with zero fee', {'usd_cny_rate': None, 'fx_fee_pct': 0},
             {'usd_cny_rate': 6.6}, False),
            ('null manual FX restores spot with default fee', {'usd_cny_rate': None},
             {'usd_cny_rate': 6.8}, True),
            ('null fee preserves manual all-in rate', {'fx_fee_pct': None},
             {'usd_cny_rate': 6.8, 'fx_fee_pct': 0}, False),
        )
        for description, fx_patch, saved_fx, expected_valid in fx_cases:
            boundary_patch = _merge(finite_fx_plan, fx_patch)
            try:
                _validate_patch(boundary_patch, context=saved_fx)
                validation_valid = True
            except ValueError:
                validation_valid = False
            try:
                boundary_result = evaluate(_merge(_merge(base, saved_fx), boundary_patch), only_roles=['scout'])
                evaluation_valid = True
            except ValueError:
                evaluation_valid = False
            check('audit #8: finite-ratio validation/evaluation agree on ' + description,
                  validation_valid == evaluation_valid == expected_valid)
            if expected_valid:
                economics = boundary_result['economics']['pools']['kimi']
                check('audit #8: accepted boundary plan exposes finite non-overflowing efficiency / ' + description,
                      math.isfinite(economics['sub_efficiency_x'])
                      and economics['effective_monthly_usd'] > 1.79e308 / sys.float_info.max)
        with patch.dict(prices['pool_billing'], {'price-only': 'api_key', 'wrapped': {'billing_mode': 'subscription'}}), \
                patch.dict(snap['pools'], {'budget-only': {'reset_credits_count': 2}}):
            all_pools = evaluate(plan_policy)['economics']['pools']
            expected_pools = ({a.get('pool', '') for a in registry['agents'].values()}
                              | set(snap['pools']) | set(prices['pool_billing']) | set(plan_policy['pool_economics']))
        check('economics includes registry-only, budget-only, price-only and policy-only pools',
              set(all_pools) == expected_pools and all_pools['codex']['billing_mode'] == 'unknown'
              and all_pools['budget-only']['live_reset_credits'] == 2
              and all_pools['price-only']['billing_mode'] == 'api_key'
              and all_pools['wrapped']['billing_mode'] == 'subscription'
              and all_pools['future-plan']['priced'])
        more_resets = evaluate(_merge(plan_policy, {'pool_economics': {'claude': {'resets_per_month': 8.66}}}))
        more_cap = evaluate(_merge(plan_policy, {'pool_economics': {'claude': {'monthly_cap_api_usd': 400}}}))
        check('more monthly resets or baseline capacity lowers subscription cash and raises efficiency',
              all(candidate(r, 'scout', 'haiku:high')['sub_amortized_usd'] == expanded_sub < plan_c['sub_amortized_usd']
                  and r['economics']['pools']['claude']['effective_monthly_cap_usd'] == 400.0
                  and r['economics']['pools']['claude']['sub_efficiency_x'] == 20.0 > plan_c['sub_efficiency_x']
                  for r in (more_resets, more_cap)))
        with patch.dict(snap['pools']['claude'], {'reset_credits_count': 2}):
            credited = evaluate(_merge(plan_policy, {'pool_economics': {'claude': {'resets_per_month': 8.66}}}))
        credit_econ = credited['economics']['pools']['claude']
        check('live reset credits are reported without double-counting configured monthly capacity',
              credit_econ['live_reset_credits'] == 2
              and credit_econ['effective_monthly_cap_usd'] == 400.0
              and credit_econ['sub_efficiency_x'] == 20.0
              and candidate(credited, 'scout', 'haiku:high')['sub_amortized_usd'] == expanded_sub)
        api_policy = _merge(plan_policy, {'pool_economics': {'claude': {'billing_mode': 'api_key'}}})
        api_result = evaluate(api_policy)
        api_c = candidate(api_result, 'scout', 'haiku:high')
        check('pool API-key override moves direct pricing into cash and zeros EC and loss quota',
              api_c['billing_mode'] == api_c['pricing_source'] == 'api_key'
              and api_c['sub_amortized_usd'] == api_c['direct_api_usd'] == api_c['ec']['cash'] == plan_api
              and api_c['ec']['quota'] == api_c['loss']['quota'] == 0.0
              and math.isclose(api_c['loss']['cash'], plan_api * 25) and api_c['sub_efficiency_x'] is None
              and not api_result['economics']['pools']['claude']['priced'])
        agent_billing = copy.deepcopy(registry)
        agent_billing['agents']['haiku']['billing_mode'] = 'api_key'
        with patch.object(reg, 'load_registry', return_value=agent_billing):
            agent_api = candidate(evaluate(plan_policy), 'scout', 'haiku:high')
        agent_billing['agents']['haiku']['billing_mode'] = 'subscription'
        with patch.object(reg, 'load_registry', return_value=agent_billing):
            agent_sub = candidate(evaluate(api_policy), 'scout', 'haiku:high')
        check('agent billing overrides pool policy, which overrides price-list billing',
              agent_api['billing_mode'] == agent_api['pricing_source'] == 'api_key'
              and agent_api['ec']['cash'] == agent_api['direct_api_usd'] and agent_api['ec']['quota'] == 0
              and agent_api['sub_efficiency_x'] == 10.0
              and agent_sub['billing_mode'] == 'subscription' and agent_sub['pricing_source'] == 'quota_fallback'
              and agent_sub['ec']['cash'] == 0 and agent_sub['ec']['quota'] > 0)
        inherited = evaluate(_merge(plan_policy, {'pool_economics': {
            'claude': {'billing_mode': None, 'resets_per_month': None}}}))
        check('null billing and reset fields inherit pool billing and 4.33 monthly resets',
              inherited['economics'] == plan_result['economics']
              and candidate(inherited, 'scout', 'haiku:high') == plan_c)
        unpriced_results = [evaluate(_merge(plan_policy, {'pool_economics': {'claude': fields}}))
                            for fields in ({'monthly_usd': 0}, {'monthly_usd': None})]
        check('zero or missing subscription prices retain legacy quota fallback',
              all(not r['economics']['pools']['claude']['priced']
                  and all(r['economics']['pools']['claude'][key] is None
                          for key in ('effective_monthly_cap_usd', 'sub_efficiency_x', 'sub_rate'))
                  and candidate(r, 'scout', 'haiku:high')['pricing_source'] == 'quota_fallback'
                  and candidate(r, 'scout', 'haiku:high')['sub_amortized_usd'] is None
                  and candidate(r, 'scout', 'haiku:high')['ec'] == c['ec'] for r in unpriced_results))
        auto_est = evaluate(_merge(plan_policy, {'pool_economics': {'claude': {'monthly_cap_api_usd': None}}}))
        auto_obs = evaluate_routing(budget, reg, policy=_merge(plan_policy, {'pool_economics': {'claude': {'monthly_cap_api_usd': None}}}),
                                    now=now, observed_30d_api_usd={'claude': 140.0})
        check('omitted monthly cap auto-activates pricing via 5x floor or higher 30d observed spend',
              auto_est['economics']['pools']['claude']['priced'] is True
              and auto_est['economics']['pools']['claude']['cap_source'] == 'estimated_default'
              and auto_est['economics']['pools']['claude']['effective_monthly_cap_usd'] == 100.0
              and auto_est['economics']['pools']['claude']['sub_efficiency_x'] == DEFAULT_SUB_EFFICIENCY_X
              and auto_obs['economics']['pools']['claude']['priced'] is True
              and auto_obs['economics']['pools']['claude']['cap_source'] == 'observed_30d'
              and auto_obs['economics']['pools']['claude']['effective_monthly_cap_usd'] == 140.0
              and auto_obs['economics']['pools']['claude']['sub_efficiency_x'] == 7.0)
        with patch.dict(snap['pools'], {'agy': {'state': 'NORMAL'}, 'agy-3p': {'state': 'EXPIRING_SURPLUS'},
                                        'gpt-omp': {'state': 'NORMAL', 'shared_account_with': 'gpt-pi'}}):
            shared_plan = evaluate(_merge(base, {'pool_economics': {
                'agy': {'billing_mode': 'subscription', 'monthly_usd': 285, 'monthly_currency': 'CNY'},
                'gpt-pi': {'billing_mode': 'subscription', 'monthly_usd': 20}}}))
        check('agy-3p inherits agy and gpt-omp inherits gpt-pi subscription plan while keeping independent quota',
              shared_plan['economics']['pools']['agy']['priced'] is True
              and 'agy-3p' in shared_plan['economics']['pools']['agy']['billing_members']
              and shared_plan['economics']['pools']['agy-3p']['billing_parent'] == 'agy'
              and shared_plan['economics']['pools']['agy-3p']['priced'] is True
              and shared_plan['economics']['pools']['agy-3p']['sub_rate'] == shared_plan['economics']['pools']['agy']['sub_rate']
              and 'gpt-omp' in shared_plan['economics']['pools']['gpt-pi']['billing_members']
              and shared_plan['economics']['pools']['gpt-omp']['billing_parent'] == 'gpt-pi'
              and shared_plan['economics']['pools']['gpt-omp']['priced'] is True
              and shared_plan['economics']['pools']['gpt-omp']['sub_rate'] == shared_plan['economics']['pools']['gpt-pi']['sub_rate'])
        shared_policy = _merge(base, {'pool_economics': {
            'agy': {'billing_mode': 'subscription', 'monthly_usd': 285, 'monthly_currency': 'CNY'},
            'gpt-pi': {'billing_mode': 'subscription', 'monthly_usd': 20}}})
        shared_spend = {'agy': 120, 'agy-3p': 40, 'pi-ultra': 110, 'google-ai-ultra': 90,
                        'gpt': 100, 'gpt-pi': 20, 'gpt-omp': 30, 'codex': 80}
        with patch.dict(snap['pools'], {
                'agy': {'state': 'CONSERVE', 'reset_credits_count': 1},
                'agy-3p': {'state': 'NORMAL'}, 'google-ai-ultra': {'state': 'NORMAL'},
                'pi-ultra': {'state': 'EXPIRING_SURPLUS', 'reset_credits_count': 2},
                'gpt-omp': {'state': 'NORMAL', 'shared_account_with': 'gpt-pi'}}), \
                patch.dict(prices['pool_billing'], {'agy': 'subscription', 'pi-ultra': 'subscription'}):
            shared_econ = evaluate(shared_policy, observed_30d_api_usd=shared_spend)['economics']['pools']
            agy_econ, pi_econ = shared_econ['agy'], shared_econ['pi-ultra']
            check('pi-ultra defaults to an independent account separate from agy by default',
                  pi_econ['billing_parent'] is None and pi_econ['default_billing_parent'] is None
                  and pi_econ['billing_parent_source'] is None
                  and 'pi-ultra' not in agy_econ['billing_members']
                  and pi_econ['observed_30d_api_usd'] == 110
                  and agy_econ['observed_30d_api_usd'] == 160
                  and shared_econ['google-ai-ultra']['billing_parent'] is None
                  and pi_econ['live_reset_credits'] == 2 and agy_econ['live_reset_credits'] == 1
                  and real_budget.load_prices()['pool_billing']['pi-ultra'] == 'subscription')
            bundled_econ = evaluate(_merge(shared_policy, {'pool_economics': {
                'pi-ultra': {'billing_parent': 'agy'},
                'google-ai-ultra': {'billing_parent': 'agy'}}}), observed_30d_api_usd=shared_spend)['economics']['pools']
            check('explicit user-configured pi-ultra and legacy google-ai-ultra bundling folds spend into agy once',
                  bundled_econ['pi-ultra']['billing_parent'] == 'agy'
                  and bundled_econ['pi-ultra']['default_billing_parent'] is None
                  and bundled_econ['pi-ultra']['billing_parent_source'] == 'explicit'
                  and bundled_econ['agy']['observed_30d_api_usd'] == bundled_econ['pi-ultra']['observed_30d_api_usd'] == 360
                  and bundled_econ['agy']['effective_monthly_cap_usd'] == 360
                  and bundled_econ['agy']['cap_source'] == 'observed_30d'
                  and bundled_econ['google-ai-ultra']['billing_parent'] == 'agy')
            main_spend = {'agy': 1700, 'agy-3p': 67.4, 'pi-ultra': 15, 'google-ai-ultra': 25,
                          'gpt': 30, 'gpt-pi': 10, 'gpt-omp': 5, 'codex': 2}
            display_fields = ('observed_30d_main_api_usd', 'observed_30d_total_api_usd')
            main_econ = evaluate(shared_policy, observed_30d_api_usd=shared_spend,
                                 observed_30d_main_api_usd=main_spend)['economics']['pools']
            check('main-session spend aggregates agy and agy-3p without leaking independent pi-ultra spend',
                  all(main_econ[pool]['observed_30d_main_api_usd'] == 1767.4
                      and main_econ[pool]['observed_30d_total_api_usd'] == 1927.4
                      for pool in ('agy', 'agy-3p'))
                  and main_econ['pi-ultra']['observed_30d_main_api_usd'] == 15
                  and main_econ['pi-ultra']['observed_30d_total_api_usd'] == 125
                  and main_econ['gpt-pi']['observed_30d_main_api_usd'] == 45
                  and main_econ['gpt-omp']['observed_30d_total_api_usd'] == 195)
            main_bundled = evaluate(_merge(shared_policy, {'pool_economics': {
                'pi-ultra': {'billing_parent': 'agy'},
                'google-ai-ultra': {'billing_parent': 'agy'}}}), observed_30d_api_usd=shared_spend,
                observed_30d_main_api_usd=main_spend)['economics']['pools']
            check('bundled main-session totals propagate to every child without counting provider aliases twice',
                  all(main_bundled[pool]['observed_30d_main_api_usd'] == 1807.4
                      and main_bundled[pool]['observed_30d_total_api_usd'] == 2167.4
                      for pool in ('agy', 'agy-3p', 'pi-ultra', 'google-ai-ultra')))
            main_split_policy = _merge(shared_policy, {'pool_economics': {
                pool: {'billing_parent': ''} for pool in ('agy-3p', 'pi-ultra', 'google-ai-ultra', 'gpt-omp')}})
            split_without_main = evaluate(main_split_policy, observed_30d_api_usd=shared_spend)['economics']['pools']
            main_split = evaluate(main_split_policy, observed_30d_api_usd=shared_spend,
                                  observed_30d_main_api_usd=main_spend)['economics']['pools']
            check('standalone pools retain only their own main-session and total spend',
                  all(main_split[pool]['observed_30d_main_api_usd'] == main
                      and main_split[pool]['observed_30d_total_api_usd'] == total
                      for pool, main, total in (('agy', 1700, 1820), ('agy-3p', 67.4, 107.4),
                                                ('pi-ultra', 15, 125), ('google-ai-ultra', 25, 115),
                                                ('gpt-pi', 40, 160), ('gpt-omp', 5, 35), ('codex', 2, 82))))
            main_only_baseline = evaluate(shared_policy)['economics']['pools']
            main_only = evaluate(shared_policy, observed_30d_main_api_usd=main_spend)['economics']['pools']
            check('main-only spend is visible while absent observations remain null',
                  main_only['agy']['observed_30d_api_usd'] is None
                  and main_only['agy']['observed_30d_total_api_usd'] == 1767.4
                  and main_only['claude']['observed_30d_main_api_usd'] is None
                  and main_only['claude']['observed_30d_total_api_usd'] is None
                  and all(pe['observed_30d_main_api_usd'] is None
                          and pe['observed_30d_total_api_usd'] == pe['observed_30d_api_usd']
                          for pe in shared_econ.values()))
            manual_main_policy = _merge(shared_policy, {'pool_economics': {'agy': {'monthly_cap_api_usd': 500}}})
            manual_without_main = evaluate(manual_main_policy, observed_30d_api_usd=shared_spend)['economics']['pools']
            manual_with_main = evaluate(manual_main_policy, observed_30d_api_usd=shared_spend,
                                        observed_30d_main_api_usd=main_spend)['economics']['pools']
            check('main-session observations leave every existing economics field unchanged for default, observed, manual and split caps',
                  all({key: val for key, val in after[pool].items() if key not in display_fields}
                      == {key: val for key, val in before[pool].items() if key not in display_fields}
                      for before, after in ((shared_econ, main_econ), (bundled_econ, main_bundled),
                                            (split_without_main, main_split), (main_only_baseline, main_only),
                                            (manual_without_main, manual_with_main))
                      for pool in before))
            explicit_policy = _merge(shared_policy, {'pool_economics': {'codex': {'billing_parent': 'gpt-pi'}}})
            explicit_econ = evaluate(explicit_policy, observed_30d_api_usd=shared_spend)['economics']['pools']
            check('explicit codex to gpt-pi bundles subscription billing and deduplicated 30d provider spend',
                  explicit_econ['codex']['billing_parent'] == 'gpt-pi'
                  and explicit_econ['codex']['billing_parent_source'] == 'explicit'
                  and explicit_econ['codex']['default_billing_parent'] is None
                  and set(explicit_econ['gpt-pi']['billing_members']) == {'gpt-pi', 'gpt-omp', 'codex'}
                  and explicit_econ['codex']['observed_30d_api_usd'] == 230
                  and explicit_econ['codex']['sub_rate'] == explicit_econ['gpt-pi']['sub_rate'] == 20 / 230)
            split_econ = evaluate(_merge(shared_policy, {'pool_economics': {
                pool: {'billing_parent': ''} for pool in ('gpt-omp', 'pi-ultra')}}),
                observed_30d_api_usd=shared_spend)['economics']['pools']
            check('standalone gpt-omp never duplicates gpt provider spend assigned to gpt-pi',
                  split_econ['gpt-omp']['billing_parent'] is None
                  and split_econ['gpt-omp']['observed_30d_api_usd'] == 30
                  and split_econ['gpt-pi']['observed_30d_api_usd'] == 120
                  and shared_econ['gpt-pi']['observed_30d_api_usd'] == 150)
            check('independent pi-ultra and google-ai-ultra account spend separately without double counting',
                  split_econ['pi-ultra']['billing_parent'] is None
                  and split_econ['pi-ultra']['observed_30d_api_usd'] == 110
                  and split_econ['google-ai-ultra']['billing_parent'] is None
                  and split_econ['google-ai-ultra']['observed_30d_api_usd'] == 90
                  and split_econ['agy']['observed_30d_api_usd'] == 160
                  and sum(pe['observed_30d_api_usd'] or 0 for pe in split_econ.values()
                          if pe['billing_parent'] is None) == sum(shared_spend.values()))
            unbundled_policy = _merge(shared_policy, {'pool_economics': {
                'agy-3p': {'billing_parent': ''}, 'pi-ultra': {'billing_parent': 'agy'}}})
            unbundled = evaluate(unbundled_policy)['economics']['pools']
            restored = evaluate(_merge(unbundled_policy, {'pool_economics': {
                'agy-3p': {'billing_parent': None}}}))['economics']['pools']
            check('empty billing_parent unbundles agy-3p without a standalone fee; null restores auto',
                  all(unbundled[pool]['billing_parent'] is None
                      and unbundled[pool]['billing_parent_source'] is None
                      and unbundled[pool]['default_billing_parent'] == 'agy'
                      and unbundled[pool]['billing_members'] == [pool] and not unbundled[pool]['priced']
                      and pool not in unbundled['agy']['billing_members']
                      and restored[pool]['billing_parent'] == 'agy'
                      and restored[pool]['billing_parent_source'] == 'auto'
                      and pool in restored['agy']['billing_members'] for pool in ('agy-3p',)))
            standalone_results = [evaluate(_merge(shared_policy, {'pool_economics': {'pi-ultra': fields}}))
                                  ['economics']['pools']['pi-ultra'] for fields in (
                                      {'monthly_usd': 10}, {'billing_mode': 'api_key'},
                                      {'billing_parent': 'missing-parent'})]
            check('standalone fees, API keys and unknown explicit parents keep pi-ultra independent',
                  all(pe['billing_parent'] is None and pe['billing_parent_source'] is None
                      and pe['default_billing_parent'] is None for pe in standalone_results))

        without_gpt_pi = dict(registry, agents={aid: agent for aid, agent in registry['agents'].items()
                                                if agent.get('pool') != 'gpt-pi'})
        with patch.object(reg, 'load_registry', return_value=without_gpt_pi), \
                patch.dict(snap['pools'], {pool: rec for pool, rec in snap['pools'].items()
                                           if pool != 'gpt-pi'}, clear=True), \
                patch.dict(prices['pool_billing'], {pool: billing for pool, billing in prices['pool_billing'].items()
                                                   if pool != 'gpt-pi'}, clear=True):
            omp_only = evaluate(observed_30d_api_usd={'gpt': 100, 'gpt-omp': 30})['economics']['pools']
        check('gpt-omp absorbs the gpt provider fallback only when gpt-pi is absent',
              'gpt-pi' not in omp_only and omp_only['gpt-omp']['observed_30d_api_usd'] == 130)
        with patch.dict(snap['pools'], {'agy': {'state': 'NORMAL'}, 'pi-ultra': {'state': 'NORMAL'}}):
            alias_fallback = evaluate(shared_policy, observed_30d_api_usd={
                'pi-ultra': 110, 'google-ai-ultra': 90})['economics']['pools']
            alias_bundled = evaluate(_merge(shared_policy, {'pool_economics': {
                'pi-ultra': {'billing_parent': 'agy'}}}), observed_30d_api_usd={
                    'pi-ultra': 110, 'google-ai-ultra': 90})['economics']['pools']
        check('pi-ultra absorbs legacy google-ai-ultra spend when no separate legacy pool exists',
              'google-ai-ultra' not in alias_fallback
              and alias_fallback['agy']['observed_30d_api_usd'] is None
              and alias_fallback['pi-ultra']['observed_30d_api_usd'] == 200
              and alias_bundled['agy']['observed_30d_api_usd'] == 200
              and alias_bundled['pi-ultra']['observed_30d_api_usd'] == 200)

        # Runtime reads tolerate bad hand-edited graphs; config writes reject them below.
        for graph_name, bad_econ in (
                ('cycle', {'codex': {'billing_parent': 'gpt-pi'}, 'gpt-pi': {'billing_parent': 'codex'}}),
                ('chain', {'codex': {'billing_parent': 'gpt-pi'}, 'gpt-pi': {'billing_parent': 'kimi'}})):
            hand_path = os.path.join(td, 'hand-edited-routing.json')
            with open(hand_path, 'w') as stream:
                json.dump(_merge(base, {'pool_economics': bad_econ}), stream)
            with patch.dict(os.environ, {'AGY_ROUTING_CONFIG': hand_path}):
                guarded = evaluate_routing(budget, reg, now=now)['economics']['pools']
            check(f'hand-edited billing_parent {graph_name} never crashes or produces nested billing groups',
                  all(pe['billing_parent_source'] is None if pe['billing_parent'] is None else
                      guarded[pe['billing_parent']]['billing_parent'] is None for pe in guarded.values())
                  and guarded['codex']['billing_parent'] is None
                  and (guarded['gpt-pi']['billing_parent'] is None if graph_name == 'cycle' else
                       guarded['gpt-pi']['billing_parent'] == 'kimi'))
        with patch.dict(snap['pools'], {
                'gpt-pi': {'state': 'NORMAL', 'shared_account_with': 'gpt-omp'},
                'gpt-omp': {'state': 'NORMAL', 'shared_account_with': 'gpt-pi'},
                'codex': {'state': 'NORMAL', 'shared_account_with': 'gpt-pi'}}):
            guarded = evaluate()['economics']['pools']
        check('cyclic and chained shared_account_with links never create nested or cyclic runtime billing',
              all(guarded[pool]['billing_parent'] is None and guarded[pool]['billing_parent_source'] is None
                  for pool in ('gpt-pi', 'gpt-omp', 'codex')))
        with patch.dict(snap['pools']['claude'], burning):
            plan_burn = candidate(evaluate(plan_policy), 'scout', 'haiku:high')
        check('plan costs honor live lambda but normal base costs never discount future rescue work',
              plan_burn['sub_amortized_usd'] == plan_c['sub_amortized_usd']
              and plan_burn['ec']['quota'] == plan_burn['sub_amortized_usd'] * plan_burn['applied_lambda']
              and math.isclose(_base_cost(plan_burn, 'scout', base_quota),
                               plan_burn['ec']['quota'] + plan_burn['ec']['cash'] + plan_burn['ec']['wait'])
              and _base_cost(plan_burn, 'scout', base_quota, use_normal_lambda=True)
                  == _base_cost(plan_c, 'scout', base_quota, use_normal_lambda=True)
              and _base_cost(api_c, 'scout', base_quota) == api_c['direct_api_usd'] + api_c['ec']['wait'])
        with patch.object(budget, 'load_runs', return_value=[run(cost_api_eq=0.1234567, exit_class='ok')]):
            rounded_api = candidate(evaluate(api_policy), 'scout', 'haiku:high')
        check('direct API cash uses the required four-decimal price rather than unrounded evidence',
              rounded_api['base_api_eq_usd'] != rounded_api['direct_api_usd']
              and rounded_api['ec']['cash'] == rounded_api['sub_amortized_usd']
                  == rounded_api['direct_api_usd'] == round(rounded_api['base_api_eq_usd'], 4))
        trial_plan = evaluate(_merge(plan_policy, {'auto_trial': {'bonus_usd': 10}}))
        basis_candidates = [c for r in (result, plan_result, api_result, trial_plan)
                            for role in r['roles'].values() for c in role['candidates']]
        check('effective EC basis is an exact snapshot of the existing effective scoreboard',
              all(set(c['ec']['basis']) == {'effective', 'sub_cash', 'api_list'}
                  and c['ec']['basis']['effective'] == {key: c['ec'][key] for key in ('quota', 'cash', 'total', 'rank_total')}
                  for c in basis_candidates))
        for basis in ('sub_cash', 'api_list'):
            exact = True
            for item in basis_candidates:
                ec = item['ec']
                sc = (item['direct_api_usd'] if basis == 'api_list' or item['billing_mode'] == 'api_key'
                      else item['sub_amortized_usd'] if item['pricing_source'] == 'subscription_plan'
                      else base_quota * item['qw'])
                rt = sc + ec['wait'] + ec['rework'] + ec['timeout'] + ec['takeover'] - ec['trial_credit']
                exact = exact and ec['basis'][basis] == dict(quota=0.0, cash=sc, total=max(0.01, rt), rank_total=rt)
            check(f'{basis} EC basis has exact cash, overheads and unflattened trial-credit arithmetic', exact)
        check('trial credits are frozen at zero and never create negative EC rank totals',
              all(candidate(trial_plan, 'scout', 'haiku:high')['ec']['trial_credit'] == 0.0
                  and candidate(trial_plan, 'scout', 'haiku:high')['ec']['basis'][basis]['rank_total'] >= 0
                  and candidate(trial_plan, 'scout', 'haiku:high')['ec']['basis'][basis]['total']
                  == max(0.01, candidate(trial_plan, 'scout', 'haiku:high')['ec']['basis'][basis]['rank_total'])
                  for basis in ('effective', 'sub_cash', 'api_list')))
        focus = ('global', ['kimi'], now + 3600)
        plan_focus = evaluate(plan_policy)
        focus = None
        tooltip_fields = ('direct_api_usd', 'sub_amortized_usd', 'sub_efficiency_x', 'pricing_source', 'billing_mode')
        check('focus_pool gated pairs carry complete pricing fields for Pareto tooltips',
              blocked(plan_focus, 'scout', 'haiku:high')['sub_amortized_usd'] == plan_sub
              and all(all(item[key] == candidate(plan_result, role, item['pair_id'])[key] for key in tooltip_fields)
                      for role, view in plan_focus['roles'].items() for item in view['gated_out']
                      if item['reason'] == 'focus_pool'))
        check('all economics, pricing fields and EC bases serialize as strict finite JSON',
              all(bool(json.dumps(r, allow_nan=False)) for r in
                  (plan_result, more_resets, more_cap, credited, api_result, trial_plan, plan_focus)))
        loss_policy = _merge(base, {'live_engine': 'expected_loss'})
        legacy_loss = evaluate(loss_policy)
        check('legacy expected_loss configuration still follows EC while exposing diagnostic Loss',
              legacy_loss['live_engine'] == 'expected_cost'
              and all(r['auto_winner'] == r['ec']['winner'] for r in legacy_loss['roles'].values()))
        # Runtime observations distinguish exact completion from right-censoring.
        rows.extend([run(duration_s=40, exit_class='ok'),
                     run(duration_s=900, exit_class='timeout_generating', exit_code=142,
                         timing={'censor_elapsed_s': 100.0}),
                     run(duration_s=999, exit_class='timeout_in_tool', exit_code=142),
                     run(duration_s=900, exit_class='timeout_stalled', exit_code=142),
                     run(duration_s=900, exit_class='running')])
        survival = candidate(evaluate(), 'scout', 'haiku:high')
        model = survival['duration_model']
        expected_b = haiku_prior['duration_model']['b'] + 140.0
        check('right-censored survival uses exact completions and pre-teardown exposure only',
              model == dict(kind='gamma_exponential', a=10, b=expected_b, completed_n=1, censored_n=1,
                            missing_censor_n=1, exposure_s=140.0, extrapolated=False)
              and survival['active_timeout_count'] == 2 and survival['hard_failure_count'] == 1
              and survival['in_flight_n'] == 1 and math.isclose(survival['est_dur_s'], expected_b / 9))
        check('posterior survival, predictive mean and tail-quantile timeout follow conjugate math',
              _survival(model, 0) == 1 and math.isclose(_survival(model, 80), (expected_b / (expected_b + 80)) ** 10)
              and survival['recommended_timeout_s'] == max(30, math.ceil(expected_b * (0.10 ** (-1 / 10) - 1)))
              and survival['timeout_risk_at_budget'] <= 0.10)
        check('occupied time truncates the predictive mean at the effective timeout budget',
              math.isclose(survival['expected_occupied_s'], (expected_b / 9) * (1 - (expected_b / (expected_b + survival['effective_timeout_s'])) ** 9))
              and 0 < survival['expected_occupied_s'] < min(survival['est_dur_s'], survival['effective_timeout_s']))
        only_censor = _evidence([rows[1]], {}, 1, 20, 0.08)
        check('censor-only posterior is explicitly extrapolated and does not add completion events',
              only_censor['duration_model']['a'] == 9 and only_censor['duration_model']['b'] == 260
              and only_censor['duration_model']['extrapolated'] and only_censor['est_dur_s'] > 20
              and only_censor['dur_p50_s'] is None)
        invalid_censors = [dict(exit_class='timeout_working', duration_s=900, timing={'censor_elapsed_s': value})
                           for value in (None, 0, -1, True, '20', float('nan'), float('inf'), {})]
        missing_censors = _evidence(invalid_censors, {}, 1, 20, 0.08)['duration_model']
        check('invalid or missing censor telemetry never falls back to teardown wall duration',
              missing_censors['missing_censor_n'] == 8 and missing_censors['censored_n'] == 0
              and missing_censors['b'] == 160 and missing_censors['completed_n'] == 0)
        check('recommended timeouts clamp to sane 30..3600 second bounds',
              _runtime_evidence([], 1, _defaults()['timeout_model'])['recommended_timeout_s'] == 30
              and _runtime_evidence([], 100000, _defaults()['timeout_model'])['recommended_timeout_s'] == 3600)
        # Neutral exits (killed/quota/cancelled) carry no completion evidence, even with a shell duration_s.
        _rt_cfg = _defaults()['timeout_model']
        _rt_empty = _runtime_evidence([], 20, _rt_cfg)['duration_model']
        _rt_neutral = [dict(exit_class=_cls, exit_code=_code, duration_s=500)
                       for _cls, _code in (('killed', 137), ('quota', 75), ('cancelled', 130))]
        _rt_neutral_only = _runtime_evidence(_rt_neutral, 20, _rt_cfg)
        _rt_neutral_mixed = _runtime_evidence(_rt_neutral + [dict(exit_class='ok', exit_code=0, duration_s=40)], 20, _rt_cfg)
        check('runtime evidence excludes killed/quota/cancelled neutral exits from completed even when duration_s is present',
              all(fleet_metrics.classify_exit_kind(row) == 'neutral' for row in _rt_neutral)
              and _rt_neutral_only['duration_model'] == _rt_empty and _rt_neutral_only['duration_n'] == 0
              and _rt_neutral_only['duration_model']['completed_n'] == 0
              and _rt_neutral_only['duration_model']['censored_n'] == 0
              and _rt_neutral_only['duration_model']['exposure_s'] == 0 and _rt_neutral_only['dur_p50_s'] is None
              and _rt_neutral_mixed['duration_model']['completed_n'] == 1
              and _rt_neutral_mixed['duration_model']['exposure_s'] == 40 and _rt_neutral_mixed['dur_p50_s'] == 40)
        # execution_elapsed_s (agent execution only) beats shell duration_s; invalid/absent values fall back to duration_s.
        _rt_exec = _runtime_evidence([dict(exit_class='ok', duration_s=100, timing={'execution_elapsed_s': 40.0})], 20, _rt_cfg)
        _rt_legacy = _runtime_evidence([dict(exit_class='ok', duration_s=100)], 20, _rt_cfg)
        _rt_other_timing = _runtime_evidence([dict(exit_class='ok', duration_s=100, timing={'censor_elapsed_s': 5.0})], 20, _rt_cfg)
        check('runtime evidence prefers positive finite timing.execution_elapsed_s over shell duration_s for completed runs',
              _rt_exec['duration_model']['completed_n'] == 1 and _rt_exec['duration_model']['exposure_s'] == 40.0
              and _rt_exec['dur_p50_s'] == 40.0 and _rt_exec['duration_n'] == 1
              and _rt_legacy['duration_model']['exposure_s'] == 100 and _rt_legacy['dur_p50_s'] == 100
              and _rt_other_timing['duration_model']['exposure_s'] == 100
              and _rt_exec['duration_model']['b'] == _rt_empty['b'] + 40.0
              and _rt_legacy['duration_model']['b'] == _rt_empty['b'] + 100)
        _rt_fallback = [
            dict(exit_class='ok', duration_s=70),                                                      # legacy run, no timing
            dict(exit_class='ok', duration_s=60, timing={'execution_elapsed_s': 0}),                   # not positive
            dict(exit_class='ok', duration_s=50, timing={'execution_elapsed_s': -3}),                  # negative
            dict(exit_class='ok', duration_s=30, timing={'execution_elapsed_s': float('nan')}),        # not finite
            dict(exit_class='ok', duration_s=20, timing={'execution_elapsed_s': True}),                # bool is not a number
            dict(exit_class='ok', duration_s=10, timing={'execution_elapsed_s': '5'}),                 # string
            dict(exit_class='ok', duration_s=15, timing={'execution_elapsed_s': float('inf')}),        # infinite
            dict(exit_class='ok', duration_s=25, timing={}),                                           # key absent
            dict(exit_class='ok', duration_s=5, timing='bad')]                                         # timing not a mapping
        _rt_fb = _runtime_evidence(_rt_fallback, 20, _rt_cfg)['duration_model']
        check('runtime evidence falls back to duration_s for legacy rows and absent or invalid execution_elapsed_s',
              _rt_fb['completed_n'] == len(_rt_fallback) and _rt_fb['exposure_s'] == 285 and _rt_fb['censored_n'] == 0)
        short = candidate(evaluate(_merge(base, {'role_overrides': {'scout': {'deadline_s': 120, 'timeout_s': 10}}})), 'scout', 'haiku:high')
        long = candidate(evaluate(_merge(base, {'role_overrides': {'scout': {'deadline_s': 10, 'timeout_s': 120}}})), 'scout', 'haiku:high')
        check('Loss uses actual execution-budget timeout risk and soft deadline only for occupancy cost',
              short['effective_timeout_s'] == 10 and short['effective_deadline_s'] == 120
              and math.isclose(short['loss']['timeout'], 45 * short['timeout_risk_at_budget'])
              and math.isclose(long['loss']['timeout'], 45 * long['timeout_risk_at_budget'])
              and short['ec']['timeout'] > long['ec']['timeout']
              and short['timeout_risk_at_deadline'] < short['timeout_risk_at_budget']
              and math.isclose(short['loss']['time'], 14 * short['expected_occupied_s'] / 120))
        check('base and escalation costs charge expected occupied time rather than unbounded duration',
              math.isclose(_base_cost(short, 'scout', 0.18), short['ec']['cash'] + short['ec']['quota'] + short['ec']['wait']))
        rows.clear()
        for clip in sorted(ACTIVE_CLIPS):
            row = run(exit_class=clip, exit_code=142, outcome='fail')
            rows.append(row)
            outcomes[row['run_id']] = {'label': 'fail', 'source': 'auto-exit'}
        clips = candidate(evaluate(), 'scout', 'haiku:high')
        check('all active timeout classes ignore auto-exit failures and copied ledger labels',
              clips['rated_n'] == 0 and clips['unrated_bad_count'] == 0 and not clips['degraded']
              and clips['recent_n'] == 0 and clips['hard_failure_count'] == 0
              and math.isclose(clips['p_clean'], haiku_prior['p_clean']))
        outcomes[rows[0]['run_id']] = {'label': 'clean', 'source': 'user'}
        outcomes[rows[1]['run_id']] = {'label': 'rework', 'source': 'user'}
        user_clips = candidate(evaluate(), 'scout', 'haiku:high')
        check('E01: rated active clips retain legacy label counts but never become artifact evidence',
              user_clips['rated_n'] == 2 and user_clips['clean_count'] == 0
              and user_clips['local_rated_count'] == 0 and user_clips['recent_n'] == 0
              and user_clips['recent_bad'] == 0 and user_clips['p_clean'] == haiku_prior['p_clean'])
        outcomes[rows[0]['run_id']] = {'label': 'fail'}
        check('sourceless active-clip labels cannot masquerade as user ratings', _label(rows[0], outcomes) == 'unrated')
        # Neutral exits (killed/canceled/cancelled/quota) with nonzero codes never degrade or auto-fail quality labels.
        rows.clear()
        outcomes.clear()
        neutral_specs = (('killed', 137), ('killed', -9), ('canceled', 130), ('canceled', 1), ('cancelled', 143), ('quota', 1))
        for diagnosis, code in neutral_specs:
            row = run(exit_class=diagnosis, exit_code=code, outcome='fail', outcome_source='auto-exit')
            rows.append(row)
            outcomes[row['run_id']] = {'label': 'fail', 'source': 'auto-exit'}
        neutral = candidate(evaluate(), 'scout', 'haiku:high')
        check('killed/canceled/cancelled/quota nonzero exits never auto-fail quality labels or degrade',
              all(_label(row, outcomes) == 'unrated' for row in rows)
              and all(_label(row, {}) == 'unrated' for row in rows)
              and all(not _bad_exit(row) for row in rows)
              and neutral['rated_n'] == 0 and neutral['recent_n'] == 0 and neutral['recent_bad'] == 0
              and not neutral['degraded'] and neutral['hard_failure_count'] == 0 and neutral['unrated_bad_count'] == 0
              and math.isclose(neutral['p_clean'], haiku_prior['p_clean']))
        outcomes[rows[0]['run_id']] = {'label': 'fail', 'source': 'user'}
        outcomes[rows[1]['run_id']] = {'label': 'rework', 'source': 'inspector'}
        check('neutral exits keep explicit trusted user/inspector quality ratings',
              _label(rows[0], outcomes) == 'fail' and _label(rows[1], outcomes) == 'rework'
              and all(_label(row, outcomes) == 'unrated' for row in rows[2:]))
        rows.clear()
        outcomes.clear()
        rows.append(run(exit_class='error', exit_code=1))
        for diagnosis, code in neutral_specs:
            row = run(exit_class=diagnosis, exit_code=code)
            row['ts'] = now  # Newer than the single hard failure: must neither add to nor displace it.
            rows.append(row)
            outcomes[row['run_id']] = {'label': 'fail', 'source': 'auto-exit'}
        one_hard = candidate(evaluate(), 'scout', 'haiku:high')
        check('killed/canceled exits neither pair with nor displace a single hard failure',
              not one_hard['degraded'] and one_hard['recent_n'] == one_hard['recent_bad'] == 1
              and one_hard['hard_failure_count'] == 1)
        rows.clear()
        outcomes.clear()
        rows.extend([run(exit_class='error', exit_code=1), run(exit_class='error', exit_code=1),
                     run(exit_class='timeout_stalled', exit_code=142),
                     run(exit_class='ok'), run(exit_class='ok')])
        for diagnosis in ('timeout_working', 'timeout_in_tool', 'timeout_generating', 'cancelled', 'quota', 'unknown', 'lost', ''):
            row = run(exit_class=diagnosis, exit_code=142 if diagnosis else None)
            row['ts'] = now  # All these neutral/unknown exits are newer than the hard failures.
            rows.append(row)
        degraded = candidate(evaluate(), 'scout', 'haiku:high')
        check('unrated active, cancelled, quota and unknown exits do not enter the execution-health window',
              degraded['degraded'] and degraded['recent_n'] == 5 and degraded['recent_bad'] == 3
              and degraded['hard_failure_count'] == degraded['unrated_bad_count'] == 3
              and degraded['unknown_exit_count'] == 3 and degraded['p_exec'] < haiku_prior['p_exec'])
        check('exit diagnoses take precedence over nonzero wrapper codes; legacy codes still work',
              not _bad_exit(dict(exit_class='quota', exit_code=75))
              and not _bad_exit(dict(exit_class='timeout_generating', exit_code=142))
              and not _bad_exit(dict(exit_class='unknown', exit_code=1))
              and _bad_exit(dict(exit_code=1)) and _bad_exit(dict(exit_code=-15)))
        explicit_bad = [dict(run_id=str(i), exit_class='timeout_working', ts=i) for i in range(2)]
        check('E01: explicit user fail/rework ratings on active clips still cannot degrade artifact quality',
              not _evidence(explicit_bad, {'0': {'label': 'fail', 'source': 'user'},
                                           '1': {'label': 'rework', 'source': 'user'}}, 1, 20, 0.08)['degraded'])
        rows.clear()
        for run_role in ('project-coding', 'write', 'review', 'audit', 'advisor', 'brainstorm', 'unknown', '', None):
            rows.append(run('sol', role=run_role, exit_class='ok', duration_s=40))
        rows.extend([run(role='research', exit_class='ok', duration_s=30),
                     run(role='fast-task', exit_class='error', duration_s=90)])
        scoped = evaluate()
        check('evidence is scoped by agent, thinking and normalized action role',
              all(candidate(scoped, role, 'sol:high')['n'] == 2 for role in ('project-coding', 'review', 'advisor'))
              and all(candidate(scoped, role, 'sol:low')['n'] == 0 for role in ('project-coding', 'review', 'advisor'))
              and candidate(scoped, 'scout', 'haiku:high')['n'] == 1
              and candidate(scoped, 'fast-task', 'haiku:high')['n'] == 1
              and candidate(scoped, 'scout', 'haiku:high')['hard_failure_count'] == 0
              and candidate(scoped, 'fast-task', 'haiku:high')['hard_failure_count'] == 1)
        rows.clear()
        # Authority preference is lexicographic, after every capability/pool gate.
        frontend_policy = _merge(base, {'role_overrides': {'advisor': {'specialty': 'ui-design'}}})
        frontend = evaluate(frontend_policy)['roles']['advisor']
        check('specialty catalogs expose built-in authority metadata alongside immutable timeout defaults',
              result['specialty_catalog'] == {
                  sid: dict(spec, is_custom=False,
                            authority_agents=[aid for aid in registry['agents']
                                              if sid in profiles[aid].get('specialty_authorities', [])])
                  for sid, spec in _defaults()['specialty_catalog'].items()}
              and result['timeout_model'] == _defaults()['timeout_model']
              and not ({'timeout_model', 'specialty_catalog', 'specialty_policy'} & POLICY_KEYS))
        check('specialty authority wins both engines ahead of cheaper generalists',
              frontend['selected_specialty'] == 'ui-design' and frontend['authority_available']
              and not frontend['specialty_fallback'] and frontend['winner']['agent_id'] == 'opus'
              and candidate({'roles': {'advisor': frontend}}, 'advisor', frontend['ec']['winner'])['authority_match']
              and candidate({'roles': {'advisor': frontend}}, 'advisor', frontend['loss']['winner'])['authority_match']
              and frontend['unconstrained_winner'] != frontend['auto_winner'])
        check('unconstrained ranks and authority cost delta retain the engine-only comparison',
              all(sorted(c['unconstrained_' + engine + '_rank'] for c in frontend['candidates']) == list(range(1, len(frontend['candidates']) + 1)) for engine in ('ec', 'loss'))
              and frontend['authority_cost_delta_usd'] == round(frontend['winner']['ec']['total'] - next(c['ec']['total'] for c in frontend['candidates'] if c['pair_id'] == frontend['unconstrained_winner']), 3)
              and frontend['authority_cost_delta_usd'] > 0)
        specialty_loss = evaluate(_merge(frontend_policy, {'live_engine': 'expected_loss'}))['roles']['advisor']
        check('authority preference stays on EC even for legacy expected_loss configuration',
              specialty_loss['auto_winner'] == specialty_loss['ec']['winner']
              and specialty_loss['decision']['live_engine'] == 'expected_cost'
              and next(c for c in specialty_loss['candidates'] if c['pair_id'] == specialty_loss['unconstrained_winner'])['unconstrained_ec_rank'] == 1)
        snap['pools']['claude']['state'] = 'COOLDOWN'
        general = evaluate(frontend_policy)['roles']['advisor']
        check('unavailable specialty authorities fall back cleanly to eligible generalists',
              general['specialty_fallback'] and not general['authority_available']
              and general['winner']['pair_id'] == general['unconstrained_winner']
              and general['authority_cost_delta_usd'] is None and not general['winner']['authority_match'])
        snap['pools']['claude']['state'] = 'NORMAL'
        long_policy = _merge(base, {'role_overrides': {'review': {'specialty': 'long-context-synthesis', 'pin': 'astra:high'}}})
        long_context = evaluate(long_policy)
        check('1M specialty capability gate precedes authority ranking and cannot be bypassed by a pin',
              blocked(long_context, 'review', 'astra:high')['reason'] == 'cap:long_ctx_1m'
              and all(c['capabilities']['long_ctx_1m'] for c in long_context['roles']['review']['candidates'])
              and long_context['roles']['review']['winner']['source'] == 'pin_blocked_gate'
              and long_context['roles']['review']['winner']['authority_match'])
        snap['pools']['kimi']['state'] = 'COOLDOWN'
        long_fallback = evaluate(long_policy)['roles']['review']
        check('1M fallback keeps capability gates even when all 1M authorities are unavailable',
              long_fallback['specialty_fallback'] and not long_fallback['authority_available']
              and long_fallback['candidates'] and all(c['capabilities']['long_ctx_1m'] for c in long_fallback['candidates']))
        snap['pools']['kimi']['state'] = 'NORMAL'
        # Quota fallback must enforce the specialty's `requires`. Only astra (no 1M context) and
        # sol (1M) keep a review tier, so the specialty gate is the sole difference between runs.
        _fb_1m_defaults = _defaults()
        for _fb_aid, _fb_profile in _fb_1m_defaults['agent_profiles'].items():
            if _fb_aid not in ('astra', 'sol'):
                _fb_profile['roles'].pop('review', None)
        with patch(__name__ + '._defaults', return_value=_fb_1m_defaults):
            _fb_plain = pick_quota_fallback(budget, reg, failed_agent='sol', mode='read-only', role='review', now=now)
            _fb_1m = pick_quota_fallback(budget, reg, failed_agent='sol', mode='read-only', role='review',
                                         specialty='long-context-synthesis', now=now)
            _fb_1m_astra = pick_quota_fallback(budget, reg, failed_agent='astra', mode='read-only', role='review',
                                               specialty='long-context-synthesis', now=now)
        check('pick_quota_fallback without a specialty may pick a non-1M review fallback (control for the specialty gate)',
              profiles['astra']['capabilities']['long_ctx_1m'] is False and profiles['sol']['capabilities']['long_ctx_1m'] is True
              and _fb_plain.get('ok') is True and _fb_plain.get('agent_id') == 'astra')
        check('pick_quota_fallback with long-context-synthesis enforces requires long_ctx_1m and refuses the non-1M astra fallback',
              _fb_1m.get('ok') is False and 'astra' not in str(_fb_1m.get('agent_id'))
              and str(_fb_1m.get('reason', '')).startswith("no healthy fallback available for role 'review'"))
        check('pick_quota_fallback with long-context-synthesis still picks a 1M-capable agent when one remains',
              _fb_1m_astra.get('ok') is True and _fb_1m_astra.get('agent_id') == 'sol'
              and profiles[_fb_1m_astra['agent_id']]['capabilities']['long_ctx_1m'] is True)
        requested = evaluate(frontend_policy, role_overrides={'advisor': {'specialty': 'backend-systems'}})['roles']['advisor']
        check('request role overrides select specialty without mutating persisted policy',
              requested['selected_specialty'] == 'backend-systems' and requested['winner']['authority_match']
              and frontend_policy['role_overrides']['advisor']['specialty'] == 'ui-design')
        check('without a selected specialty there is no authority partition or surcharge; near-ties remain EC-anchored',
              all(r['selected_specialty'] is None and not r['authority_available'] and not r['specialty_fallback']
                  and r['auto_winner'] == (r['decision']['ordered_candidates'][0]['pair_id']
                                          if r['decision']['ordered_candidates'] else None)
                  and r['authority_cost_delta_usd'] is None
                  for r in result['roles'].values()))
        rows.extend([run(duration_s=10, exit_class='ok'), run(duration_s=30, exit_class='ok')])
        unrated = candidate(evaluate(), 'scout', 'haiku:high')
        check('unrated successful exits improve execution but are not clean artifact outcomes',
              unrated['n'] == 2 and unrated['rated_n'] == 0 and unrated['clean_rate'] is None
              and unrated['p_clean'] == haiku_prior['p_clean'] and unrated['p_exec'] > haiku_prior['p_exec']
              and unrated['p_artifact_clean'] == haiku_prior['p_clean']
              and unrated['quality_coverage'] == 0)
        check('completed exposure updates Gamma posterior, with empirical median retained',
              unrated['dur_p50_s'] == 20 and unrated['duration_model']['a'] == 11
              and unrated['duration_model']['b'] == haiku_prior['duration_model']['b'] + 40
              and math.isclose(unrated['est_dur_s'], (haiku_prior['duration_model']['b'] + 40) / 10))
        outcomes[rows[0]['run_id']] = {'label': 'clean', 'source': 'user'}
        rated = candidate(evaluate(), 'scout', 'haiku:high')
        check('rated outcomes override ledger and update artifacts separately from execution',
              rated['rated_n'] == 1 and rated['quality_coverage'] == 0.5
              and math.isclose(rated['p_clean'], (8 * haiku_prior['p_clean'] + 1) / 9))
        # Lower thinking effort on T2+ roles must not inherit full default-thinking quality prior.
        sol_hi = candidate(result, 'project-coding', 'sol:high')
        sol_lo = candidate(result, 'project-coding', 'sol:low')
        check('sub-default thinking on T2+ roles lowers quality prior', sol_lo['p_clean'] < sol_hi['p_clean'] and sol_lo['qw'] < sol_hi['qw'])
        rows.clear()
        outcomes.clear()
        rows.extend([run(exit_class='timeout_stalled', exit_code=142),
                     run(exit_class='error'), run(exit_class='error'),
                     run(exit_class='ok'), run(exit_class='ok')])
        bad = candidate(evaluate(), 'scout', 'haiku:high')
        check('three execution failures in five applicable runs demote health and disable exploration',
              bad['degraded'] and bad['exec_degraded'] and not bad['qual_degraded']
              and bad['recent_bad'] == 3 and bad['p_exec'] < c['p_exec'] and not bad['is_trial'])
        check('degraded candidates are hard-excluded before economic ranking; half-open probes remain distinguishable',
              bad['qualification_status'] == 'excluded' and bad['exclusion_reason'] == 'degraded'
              and bad['pair_id'] not in evaluate()['roles']['scout']['ec']['ranked']
              and not bad['recovery_probe'] and not bad['is_trial'])
        rows.clear()
        outcomes.clear()
        # Ineligible scout escalation target ('opus') must be blocked and fall back; eligible higher-cost target ('k3' vs 'sonnet') raises rework cost.
        blocked_esc = candidate(evaluate(_merge(base, {'role_overrides': {'scout': {'escalate_to': 'opus'}}})), 'scout', 'haiku:high')
        check('ineligible escalation target is blocked and falls back to eligible target', blocked_esc['escalate_to_blocked'] == 'opus' and blocked_esc['escalate_to'] != 'opus' and blocked_esc['escalate_to_available'])
        registry['agents']['kcode']['route'] = 'kimi-cli'
        with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
            json.dump(registry, stream)
        blocked_kimi = candidate(evaluate(_merge(base, {'role_overrides': {'scout': {'escalate_to': 'kcode'}}})), 'scout', 'haiku:high')
        registry['agents']['kcode']['route'] = 'pi'
        with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
            json.dump(registry, stream)
        allowed_omp = candidate(evaluate(_merge(base, {'role_overrides': {'review': {'escalate_to': 'omp-sol'}}})), 'review', 'sonnet:high')
        check('escalation cannot bypass readonly_verified gate for kimi-cli while verified omp-sol is allowed',
              blocked_kimi['escalate_to_blocked'] == 'kcode' and blocked_kimi['escalate_to'] != 'kcode'
              and allowed_omp['escalate_to_blocked'] is None and allowed_omp['escalate_to'] == 'omp-sol')
        expensive_pc = evaluate(_merge(base, {'role_overrides': {'project-coding': {'escalate_to': 'opus'}}}))
        cheap_pc = evaluate(_merge(base, {'role_overrides': {'project-coding': {'escalate_to': 'kcode'}}}))
        check('escalation uses target pricing, not failing worker pricing', candidate(expensive_pc, 'project-coding', 'kcode:high')['ec']['rework'] > candidate(cheap_pc, 'project-coding', 'kcode:high')['ec']['rework'])
        # In-progress runs must not skew duration medians or displace failures from degraded window.
        rows.clear()
        outcomes.clear()
        rows.extend([run(exit_class='timeout_stalled', exit_code=142),
                     run(exit_class='error', exit_code=1), run(exit_class='error', exit_code=1),
                     run(exit_class='ok'), run(exit_class='ok')])
        rows.extend([run(duration_s=1.0, exit_class='running') for _ in range(5)])
        with_inflight = candidate(evaluate(), 'scout', 'haiku:high')
        check('running runs excluded from duration medians and degradation window', with_inflight['degraded'] and with_inflight['in_flight_n'] == 5 and with_inflight['dur_p50_s'] is None)
        rows.clear()
        rows.extend(run(outcome='clean', duration_s=None, cost_api_eq=None, exit_class='ok') for _ in range(20))
        established = candidate(evaluate(), 'scout', 'haiku:high')
        check('twenty-run evidence becomes established without inventing telemetry', established['evidence'] == 'established' and established['rated_n'] == 20 and established['dur_p50_s'] is None)
        check('pair statistics never leak into another thinking effort', candidate(evaluate(), 'scout', 'haiku:low')['n'] == 0)
        rows.clear()
        rows.append(run(ts_unused=True, duration_s=float('nan'), cost_api_eq=float('inf')))
        finite = evaluate()
        check('invalid measured telemetry stays unknown with strict finite JSON', candidate(finite, 'scout', 'haiku:high')['dur_p50_s'] is None and bool(json.dumps(finite, allow_nan=False)))
        rows[0]['ts'] = now - 31 * 86400
        check('runs outside the thirty-day window are excluded', candidate(evaluate(), 'scout', 'haiku:high')['n'] == 0)
        rows.clear()
        check('trial credit is disabled everywhere, including legacy trial configuration', not c['is_trial'] and c['ec']['trial_credit'] == c['loss']['trial_credit'] == 0 and not candidate(result, 'scout', 'grok:')['is_trial'])
        excluded = _merge(base, {'auto_trial': {'exclude_agents': ['haiku'], 'max_n': 5}})
        check('explicit exclusion and disabled/max_n=0 trial remove credits', not candidate(evaluate(excluded), 'scout', 'haiku:high')['is_trial'] and not candidate(evaluate(_merge(base, {'auto_trial': {'enabled': False}})), 'scout', 'haiku:high')['is_trial'] and not candidate(evaluate(_merge(base, {'auto_trial': {'max_n': 0}})), 'scout', 'haiku:high')['is_trial'])
        prices['pool_billing']['claude'] = 'api_key'
        cash = candidate(evaluate(), 'scout', 'haiku:high')
        check('API-key cash is charged and subscription quota is zero in both EC and Loss', cash['ec']['quota'] == 0 and cash['loss']['quota'] == 0 and cash['ec']['cash'] == cash['direct_api_usd'] == round(cash['base_api_eq_usd'], 4) and cash['loss']['cash'] > 0)
        prices['pool_billing']['claude'] = 'subscription'
        pin_policy = _merge(base, {'role_overrides': {'scout': {'pin': 'sonnet:high', 'pin_set_at': now - 8 * 86400, 'cooldown_fallback': 'k3:high'}}})
        pinned = evaluate(pin_policy)['roles']['scout']
        check('eligible pin wins with EC regret and stale timestamp', pinned['winner']['source'] == 'pin' and pinned['winner']['pair_id'] == 'sonnet:high' and pinned['winner']['stale_pin'] and pinned['winner']['regret_usd'] == round(pinned['winner']['ec']['total'] - candidate(evaluate(), 'scout', pinned['ec']['winner'])['ec']['total'], 3))
        auto_ignored = evaluate(_merge(pin_policy, {'mode': 'auto'}))['roles']['scout']
        check('auto mode ignores manual pin and uses formula winner', auto_ignored['winner']['source'] == 'auto' and auto_ignored['winner']['pin_ignored_by_auto'] and auto_ignored['winner']['pair_id'] == auto_ignored['auto_winner'])
        manual_res = evaluate(_merge(base, {'mode': 'manual'}))['roles']['scout']
        check('manual mode disables auto-trial exploration bonus', not any(c['is_trial'] for c in manual_res['candidates']))
        # Expiring saved reset credit triggers burn urgency unless paused by 5h burst guard.
        snap['pools']['gpt-pi'].update(state='CONSERVE', weekly_hours_left=156.0, window_5h_rem_pct=62.0,
                                       reset_credits_count=2, reset_credits_soonest=now + 30 * 3600)
        cred_eval = evaluate()
        sol_cred = candidate(cred_eval, 'project-coding', 'sol:high')
        kimi_norm = candidate(cred_eval, 'project-coding', 'k3:high')
        check('expiring reset credit triggers burn discount ahead of normal pools',
              sol_cred['is_burn'] and sol_cred['burn_reason'] == 'expiring_credit'
              and sol_cred['lambda_pool'] < 0.15 < kimi_norm['lambda_pool']
              and sol_cred['reset_credits_count'] == 2 and sol_cred['credit_hours_left'] == 30.0)
        snap['pools']['gpt-pi']['window_5h_rem_pct'] = 30.0
        burst_eval = evaluate()
        sol_burst = candidate(burst_eval, 'project-coding', 'sol:high')
        check('5h burst guard blends an expiring-credit burn into a surcharge by 30%',
              not sol_burst['is_burn'] and sol_burst['burst_guarded'] and 1.0 < sol_burst['lambda_pool'] < 2.6)
        _h5_pool = {'state': 'NORMAL', 'window_5h_rem_pct': 10.0, 'reset_credits_count': 1,
                    'reset_credits_soonest': now + 30 * 3600}
        _h5_elapsed = _pool_overlay('zz', {'zz': dict(_h5_pool, window_5h_resets_at=now - 60, burst_guarded=True)},
                                    None, False, None, now)
        _h5_boundary = _pool_overlay('zz', {'zz': dict(_h5_pool, window_5h_resets_at=now)}, None, False, None, now)
        _h5_active = _pool_overlay('zz', {'zz': dict(_h5_pool, window_5h_resets_at=now + 3600)}, None, False, None, now)
        _h5_absent = _pool_overlay('zz', {'zz': dict(_h5_pool)}, None, False, None, now)
        check('elapsed 5h window never burst-guards from stale pre-reset 5h% (active/absent reset still guards)',
              _h5_elapsed['burst_guarded'] is False and _h5_elapsed['is_burn'] is True
              and _h5_boundary['burst_guarded'] is False
              and _h5_active['burst_guarded'] is True and _h5_active['is_burn'] is False
              and _h5_absent['burst_guarded'] is True and _h5_absent['is_burn'] is False)
        for k in ('weekly_hours_left', 'window_5h_rem_pct', 'reset_credits_count', 'reset_credits_soonest'):
            snap['pools']['gpt-pi'].pop(k, None)
        snap['pools']['gpt-pi']['state'] = 'NORMAL'
        snap['pools']['claude']['state'] = 'COOLDOWN'
        fallback = evaluate(pin_policy)['roles']['scout']['winner']
        check('cooldown pin uses eligible explicit fallback', fallback['source'] == 'pin_fallback_cooldown' and fallback['pair_id'] == 'k3:high' and fallback['pinned_unavailable_reason'] == 'cooldown')
        snap['pools']['kimi']['state'] = 'COOLDOWN'
        fallback = evaluate(pin_policy)['roles']['scout']
        check('gated cooldown fallback cannot bypass gates; use auto', fallback['winner']['pair_id'] == fallback['auto_winner'] and fallback['winner']['source'] == 'pin_fallback_cooldown')
        snap['pools']['claude']['state'] = snap['pools']['kimi']['state'] = 'NORMAL'
        refused = evaluate(_merge(base, {'role_overrides': {'review': {'pin': 'haiku:high'}}}))['roles']['review']['winner']
        check('pin cannot bypass sparse tier eligibility', refused['source'] == 'pin_blocked_gate' and refused['pair_id'] != 'haiku:high')
        registry['agents']['kcode']['route'] = 'kimi-cli'
        with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
            json.dump(registry, stream)
        with patch(__name__ + '._defaults', return_value=spoofed):
            refused = evaluate(_merge(base, {'role_overrides': {'review': {'pin': 'kcode:high'}}}))['roles']['review']['winner']
            omp_pinned = evaluate(_merge(base, {'role_overrides': {'review': {'pin': 'omp-sol:high'}}}))['roles']['review']['winner']
        registry['agents']['kcode']['route'] = 'pi'
        with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
            json.dump(registry, stream)
        check('pin cannot bypass adapter readonly verification (kimi-cli blocked, verified omp-sol allowed)',
              refused['source'] == 'pin_blocked_gate' and refused['pinned_unavailable_reason'] == 'cap:readonly_verified'
              and omp_pinned['source'] == 'pin' and omp_pinned['pair_id'] == 'omp-sol:high')
        rows.append(run('sol', role='project-coding', mode='write'))
        # Planned writer now outranks ledger provenance; pin it explicitly for
        # this legacy blind-spot gate test instead of assuming history wins.
        blind_policy = _merge(base, {'blind_spot_review': True,
                                    'role_overrides': {'project-coding': {'pin': 'sol:high'}}})
        blind = evaluate(blind_policy)
        check('blind-spot review excludes writer family only when alternatives exist', blind['latest_write_family'] == 'gpt' and blocked(blind, 'review', 'astra:high')['reason'] == 'same_family_review' and candidate(blind, 'review', 'opus:high')['family'] == 'claude')
        snap['pools']['claude']['state'] = snap['pools']['kimi']['state'] = 'COOLDOWN'
        same_only = evaluate(blind_policy)
        check('blind-spot review never eliminates all otherwise eligible reviewers', candidate(same_only, 'review', 'astra:high')['family'] == 'gpt')
        snap['pools']['claude']['state'] = snap['pools']['kimi']['state'] = 'NORMAL'
        rows.clear()
        # Phase 1 burn inspection/scoring regressions. Fixtures remain private;
        # restore the same registry/pools before persistence tests below.
        original_registry, original_snap = copy.deepcopy(registry), copy.deepcopy(snap)

        def persist_registry():
            with open(os.environ['AGY_AGENTS_REGISTRY'], 'w') as stream:
                json.dump(registry, stream)

        for aid in ('spark', 'wonder', 'ember'):
            registry['agents'][aid].update(thinking_levels=['off', 'none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max'],
                                          default_thinking='max')
        persist_registry()
        muse = evaluate()
        spark = candidate(muse, 'project-coding', 'spark:max')
        wonder = candidate(muse, 'project-coding', 'wonder:xhigh')
        check('Muse none and off have identical penalties, never max quality',
              THINK_RANK['none'] == THINK_RANK['off'] == 0
              and _thinking_adjust('none', 'max', 1) == _thinking_adjust('off', 'max', 1)
              and _thinking_adjust('none', 'max', 1)[0] == -0.12
              and candidate(muse, 'scout', 'spark:none')['p_clean'] == candidate(muse, 'scout', 'spark:off')['p_clean']
              < candidate(muse, 'scout', 'spark:max')['p_clean'])
        check('L1 Muse effort scales retain a medium reference despite a max default',
              _thinking_adjust('medium', 'max', 1) == (0.0, 1.0, 1.0)
              and _thinking_adjust('minimal', 'max', 1) == (-0.08, 0.8, 0.84))
        for min_tier in (1, 2):
            effort_scales = [_thinking_adjust(effort, '', min_tier)
                             for effort in ('low', 'medium', 'high', 'xhigh')]
            check('empty default preserves ordered effort quality, duration and quota at tier ' + str(min_tier),
                  all(all(left[i] < right[i] for left, right in zip(effort_scales, effort_scales[1:]))
                      for i in range(3)))
        check('L1 low and medium have gentle penalties with high or empty defaults',
              all(_thinking_adjust('low', default, 1) == (-0.015, 0.9, 0.92)
                  and _thinking_adjust('medium', default, 1) == (0.0, 1.0, 1.0)
                  for default in ('high', '')))
        check('explicit low defaults remain the L1 reference and unknown effort stays neutral',
              _thinking_adjust('low', 'low', 1) == (0.0, 1.0, 1.0)
              and _thinking_adjust('medium', 'low', 1) == (0.006, 1.12, 1.1)
              and all(_thinking_adjust(effort, 'high', tier) == (0.0, 1.0, 1.0)
                      for effort in ('', 'unknown') for tier in (1, 2)))
        check('Muse hierarchy is spark T2 then wonder T3, with no review/advisor roles',
              spark['tier'] == 2 < wonder['tier'] == 3 and spark['qw'] < wonder['qw']
              and all(blocked(muse, role, aid + ':max')['reason'] == 'tier'
                      for role in ('review', 'advisor') for aid in ('spark', 'wonder', 'ember'))
              and profiles['ember']['escalate_to'] == 'spark')
        check('spark escalation preserves the exact registered wonder:xhigh pair',
              spark['escalate_to'] == 'wonder:xhigh' and spark['escalate_to_blocked'] is None
              and math.isclose(spark['escalation_target_base_cost'], _base_cost(wonder, 'project-coding', 0.18, True)))
        _validate_patch({'role_overrides': {'project-coding': {'escalate_to': 'wonder:xhigh'}}}, registry)
        check('role escalation overrides accept exact pairs as well as agent IDs',
              candidate(evaluate(_merge(base, {'role_overrides': {'project-coding': {'escalate_to': 'wonder:xhigh'}}})),
                        'project-coding', 'spark:max')['escalate_to'] == 'wonder:xhigh')
        gated_wonder = _defaults()
        gated_wonder['agent_profiles']['wonder']['capabilities']['write'] = False
        with patch(__name__ + '._defaults', return_value=gated_wonder):
            fallback_spark = candidate(evaluate(), 'project-coding', 'spark:max')
        check('exact pair escalation cannot reconstruct a capability-gated target',
              fallback_spark['escalate_to_blocked'] == 'wonder:xhigh'
              and fallback_spark['escalate_to'] not in ('wonder', 'wonder:xhigh')
              and fallback_spark['escalate_to_available'])
        registry['agents']['wonder']['thinking_levels'].remove('xhigh')
        persist_registry()
        check('missing exact effort does not silently resolve another effort of that agent',
              candidate(evaluate(), 'project-coding', 'spark:max')['escalate_to_blocked'] == 'wonder:xhigh')
        registry['agents']['wonder']['thinking_levels'].append('xhigh')
        persist_registry()
        large_trial = evaluate(_merge(base, {'auto_trial': {'bonus_usd': 10, 'bonus_loss': 100}}))
        check('legacy Auto-Trial bonuses cannot alter EC/Loss totals or live ordering',
              all(r['ec']['ranked'] == [c['pair_id'] for c in r['decision']['ordered_candidates']]
                  for r in large_trial['roles'].values())
              and all(candidate(large_trial, 'scout', 'spark:' + effort)['ec']['rank_total']
                      == candidate(large_trial, 'scout', 'spark:' + effort)['ec']['unsubsidized_total']
                      for effort in ('max', 'off', 'none'))
              and all(c['ec']['trial_credit'] == c['loss']['trial_credit'] == 0
                      for r in large_trial['roles'].values() for c in r['candidates']))
        check('both engines expose exact unsubsidized totals minus trial credits without floors',
              all(math.isclose(c[engine]['rank_total'], c[engine]['unsubsidized_total'] - c[engine]['trial_credit'])
                  and math.isclose(c[engine]['unsubsidized_total'], sum(v for k, v in c[engine].items()
                                  if k not in ('trial_credit', 'total', 'rank_total', 'unsubsidized_total', 'basis')))
                  for r in large_trial['roles'].values() for c in r['candidates'] for engine in ('ec', 'loss')))
        rescue_policy = _merge(base, {'role_overrides': {'project-coding': {'escalate_to': 'k3:high'}}})
        rescue_normal = candidate(evaluate(rescue_policy), 'project-coding', 'spark:max')
        snap['pools']['kimi'].update(burning)
        rescue_burn = candidate(evaluate(rescue_policy), 'project-coding', 'spark:max')
        check('burning a rescue pool never discounts rework or timeout segments',
              rescue_normal['escalation_target_base_cost'] == rescue_burn['escalation_target_base_cost']
              and rescue_normal['ec']['rework'] == rescue_burn['ec']['rework']
              and rescue_normal['ec']['timeout'] == rescue_burn['ec']['timeout'])
        review_burn = evaluate(_merge(base, {'auto_trial': {'roles': ['review']}}))['roles']['review']
        check('review is burn-exempt, normally priced, and never receives Auto-Trial even if configured',
              review_burn['burn_exempt'] and any(c['lambda_burn'] < c['lambda_normal'] for c in review_burn['candidates'])
              and all(c['lambda_pool'] == c['lambda_normal'] and not c['is_burn'] and c['burn_reason'] is None
                      and not c['is_trial'] and c['ec']['trial_credit'] == c['loss']['trial_credit'] == 0
                      for c in review_burn['candidates']))
        no_burn = evaluate(simulate_no_burn=True)
        check('L4 NoBurn: simulation and burn-exempt reviews never leak pool lambda discounts into EC',
              all(c['pool_lambda'] >= 1.0 and c['applied_lambda'] >= 1.0 and c['burn_credit'] == 0
                  for view in no_burn['roles'].values() for c in view['candidates'])
              and all(c['pool_lambda'] == c['lambda_pool'] == c['lambda_normal'] >= 1.0
                      and c['burn_credit'] == 0 for c in review_burn['candidates']))
        snap['pools']['kimi'].update(not_burning)
        quality_rows = [dict(run_id='q' + str(i), ts=i, exit_class='ok') for i in range(9)]
        quality_outcomes = {'q0': {'label': 'takeover', 'source': 'inspector'},
                            'q1': {'label': 'rework', 'source': 'user'},
                            'q2': {'label': 'fail', 'source': 'auto-exit'}, 'q3': 'clean',
                            'q4': {'label': 'takeover', 'source': 'auto-exit'}}
        quality = _evidence(quality_rows, quality_outcomes, 2, 40, 0.12, now=8)
        clustered_rows = [dict(exit_class='ok', parent_conv_id=pcid)
                          for pcid in ('conv-a', ' conv-a ', 'conv-b', None, '', '  ', 42)]
        clustered_rows += [dict(exit_class='ok'),
                           dict(exit_class='running', parent_conv_id='in-flight'),
                           dict(exit_class='ok', parent_conv_id='observation', telemetry_only=True)]
        clustered = _evidence(clustered_rows, {}, 2, 40, 0.12)
        check('evidence counts distinct terminal conversations and missing or invalid parent ids',
              clustered['conv_n'] == 2 and clustered['unclustered_n'] == 5
              and clustered['n'] == 8 and clustered['in_flight_n'] == 1)
        empty_evidence = _evidence([], {}, 2, 40, 0.12)
        check('empty evidence has zero conversation and unclustered counts',
              empty_evidence['conv_n'] == empty_evidence['unclustered_n'] == 0)
        check('E06: untrusted ratings cannot degrade quality or inflate artifact failures',
              not quality['degraded'] and not quality['qual_degraded'] and not quality['exec_degraded']
              and quality['hard_failure_count'] == 0 and quality['exec_ok_count'] == 9
              and quality['qual_recent_n'] == 2 and quality['qual_recent_bad'] == 2
              and quality['bad_rated_count'] == 2 and quality['fail_or_rework_count'] == 1)
        check('trusted rated evidence accepts only user and inspector, excluding auto-exit and sourceless legacy strings',
              quality['rated_n'] == 5 and quality['trusted_rated_n'] == 2)
        clip = dict(run_id='clip_inspector', exit_class='timeout_working')
        check('active clips retain raw inspector labels without entering artifact evidence',
              _label(clip, {'clip_inspector': {'label': 'takeover', 'source': 'inspector'}}) == 'takeover'
              and _evidence([clip], {'clip_inspector': {'label': 'takeover', 'source': 'inspector'}}, 2, 40, 0.12)['trusted_rated_n'] == 0)
        hard_rows = [dict(run_id='h' + str(i), ts=i, exit_class='error' if i < 2 else 'ok') for i in range(10)]
        check('E05: unrated OK executions count as successes and displace two old hard failures',
              not _evidence(hard_rows, {}, 2, 40, 0.12)['degraded'])
        focus = ('session', ['muse'], now + 3600)
        # One trusted clean high-effort artifact makes the pin qualify without
        # weakening the envelope; sub-default thinking still triggers inspection.
        rows.append(run('wonder', 'high', role='project-coding', mode='write',
                        exit_class='ok', outcome='clean', outcome_source='user'))
        burn_pin = _merge(base, {'role_overrides': {'project-coding': {'pin': 'wonder:high'}}})
        saved_wonder_levels = list(registry['agents']['wonder']['thinking_levels'])
        registry['agents']['wonder']['thinking_levels'] = ['high']
        persist_registry()
        focused_plan = evaluate(burn_pin)
        inspection = focused_plan['roles']['project-coding']['inspector']
        executor = focused_plan['roles']['project-coding']['winner']
        check('a pin never waives mandatory focus/burn inspection or weak-thinking reasons',
              executor['source'] == 'pin' and inspection['required'] and inspection['status'] == 'ready'
              and 'focus' in inspection['reasons'] and 'weak_thinking' in inspection['reasons']
              and 'low_rated_n' in inspection['reasons'] and 'weak_tier' in inspection['reasons'])
        check('independent inspector can cross focus, with an explicit focus exemption',
              inspection['family'] != executor['family'] and inspection['focus_exemption_needed']
              and inspection['tier'] >= 4 and inspection['lambda_pool'] == inspection['lambda_normal']
              and not inspection['is_burn'] and inspection['trial_credit'] == 0
              and inspection['thinking'] == registry['agents'][inspection['agent_id']]['default_thinking'])
        check('paired cost conservatively adds one full normal-priced inspection to unsubsidized executor EC',
              inspection['estimate_kind'] == 'conservative_one_inspection'
              and inspection['executor_unsubsidized_ec'] == round(executor['ec']['unsubsidized_total'], 4)
              and inspection['paired_total_ec'] == round(inspection['executor_unsubsidized_ec'] + inspection['incremental_ec'], 4)
              and inspection['paired_total_ec'] > executor['ec']['total'])
        check('same-focus neutral reference also pays for its own independent inspection',
              inspection['reference']['pair_id'].split(':')[0] in ('spark', 'wonder')
              and inspection['reference']['required'] and inspection['reference']['inspector_pair_id']
              and inspection['reference']['paired_total_ec'] == round(inspection['reference']['executor_unsubsidized_ec']
                                                                    + inspection['reference']['incremental_ec'], 4)
              and inspection['delta_ec'] == round(inspection['paired_total_ec'] - inspection['reference']['paired_total_ec'], 4)
              and inspection['unfocused_reference']['requires_focus_change']
              and not inspection['unfocused_reference']['required'])
        # False-economy burn: expiring muse spark + mandatory T4 review exceeds
        # neutral no-inspection alternative without auto-switching in shadow mode.
        saved_focus = focus
        focus = None
        snap['pools']['muse'].update(burning)
        # A high-but-valid prior exercises an actual burn discount; the executor
        # still requires independent inspection and is never auto-switched.
        with patch.dict(globals(), {'TIER_PRIORS': {1: 0.68, 2: 0.98, 3: 0.83, 4: 0.88}}):
            warn_plan = evaluate(base)
        warn_role = warn_plan['roles']['project-coding']
        warn_insp = warn_role['inspector']
        check('conservative paired economics warn on false-economy burn, never auto-switch',
              warn_role['winner']['pool'] == 'muse' and warn_insp['required'] and warn_insp['status'] == 'ready'
              and warn_insp['cross_family'] and not warn_insp['focus_exemption_needed']
              and warn_insp['delta_ec'] > 0.01 and warn_insp['economic_warning'])
        snap['pools']['muse'].update(not_burning)
        focus = saved_focus
        counterfactual = evaluate(_merge(burn_pin, {'auto_trial': {'bonus_usd': 100, 'bonus_loss': 100}}))
        check('neutral references are independent of Auto-Trial credits and manual pins',
              counterfactual['roles']['project-coding']['inspector']['reference'] == inspection['reference'])
        registry['agents']['wonder']['thinking_levels'] = saved_wonder_levels
        persist_registry()
        no_burn_view = evaluate(burn_pin, simulate_no_burn=True)['roles']['project-coding']['inspector']
        check('legacy no-burn simulation disables focus and mandatory burn inspection',
              not no_burn_view['required'] and 'unfocused_reference' not in no_burn_view)
        check('off burn guard returns the exact disabled schema',
              evaluate(_merge(burn_pin, {'burn_guard': {'mode': 'off'}}))['roles']['project-coding']['inspector']
              == dict(mode='off', required=False, reasons=[], status='disabled', reason=None, pair_id=None))
        same_families = _defaults()
        for profile in same_families['agent_profiles'].values():
            if profile['roles'].get('review'):
                profile['family'] = 'muse'
        with patch(__name__ + '._defaults', return_value=same_families):
            same_family_inspector = evaluate(burn_pin)['roles']['project-coding']['inspector']
        check('same-family-only inspectors fail closed with no paired cost or economic warning',
              same_family_inspector['required'] and same_family_inspector['status'] == 'blocked'
              and same_family_inspector['reason'] == 'no_independent_inspector'
              and all(same_family_inspector[k] is None for k in ('pair_id', 'paired_total_ec', 'delta_ec'))
              and not same_family_inspector['economic_warning'])
        for unknown_side in ('executor', 'inspector'):
            unknown = _defaults()
            for aid, profile in unknown['agent_profiles'].items():
                if (unknown_side == 'executor' and aid == 'wonder') or (unknown_side == 'inspector' and profile['roles'].get('review')):
                    profile['family'] = None
            with patch(__name__ + '._defaults', return_value=unknown):
                unknown_inspector = evaluate(burn_pin)['roles']['project-coding']['inspector']
            check('unknown ' + unknown_side + ' family fails closed',
                  unknown_inspector['status'] == 'blocked' and unknown_inspector['reason'] == 'no_independent_inspector')
        low_tier = _defaults()
        for profile in low_tier['agent_profiles'].values():
            if profile['roles'].get('review'):
                profile['roles']['review'] = 3
        with patch(__name__ + '._defaults', return_value=low_tier):
            strict_tier = evaluate(burn_pin)['roles']['project-coding']['inspector']
            relaxed_tier = evaluate(_merge(burn_pin, {'burn_guard': {'inspector_min_tier': 3}}))['roles']['project-coding']['inspector']
        check('inspector tier policy is a hard gate, with explicit T3 opt-in',
              strict_tier['status'] == 'blocked' and relaxed_tier['status'] == 'ready' and relaxed_tier['tier'] == 3)
        # Unfocused so a Tier-4 L4 executor exists; the inspector is then resolved for that executor.
        _t3_guard = _merge(base, {'burn_guard': {'inspector_min_tier': 3}})
        _focus_before_insp, focus = focus, None
        try:
            with patch(__name__ + '._defaults', return_value=low_tier):
                l4_t3_insp = evaluate(_t3_guard, complexity_tier='L4')['roles']['project-coding']['inspector']
                l3_t3_insp = evaluate(_t3_guard, complexity_tier='L3')['roles']['project-coding']['inspector']
            l4_default_insp = evaluate(_t3_guard, complexity_tier='L4')['roles']['project-coding']['inspector']
        finally:
            focus = _focus_before_insp
        check('L4 shadow inspector floor is max(inspector_min_tier, 4): a T3 opt-in never admits a T3 inspector on L4 writes',
              l4_t3_insp.get('executor_pair_id') is not None
              and l4_t3_insp['pair_id'] is None and l4_t3_insp.get('tier') is None
              and l4_t3_insp['reason'] == 'no_independent_inspector'
              and l3_t3_insp['pair_id'] is not None and l3_t3_insp['tier'] == 3
              and l4_default_insp['pair_id'] is not None and l4_default_insp['tier'] == 4)
        for pool in ('gpt-pi', 'gpt-omp', 'kimi', 'claude'):
            snap['pools'][pool]['state'] = 'COOLDOWN'
        check('cooldown inspectors are never resurrected by focus exemption',
              evaluate(burn_pin)['roles']['project-coding']['inspector']['status'] == 'blocked')
        snap.clear()
        snap.update(copy.deepcopy(original_snap))
        for aid, profile in profiles.items():
            if profile['roles'].get('review'):
                rows.extend(run(aid, role='review', outcome='takeover' if i < 3 else 'clean',
                                outcome_source='user', exit_class='ok') for i in range(5))
        check('degraded reviewers are not eligible independent inspectors',
              evaluate(burn_pin)['roles']['project-coding']['inspector']['status'] == 'blocked')
        rows.clear()
        for aid, profile in profiles.items():
            if profile['roles'].get('review'):
                registry['agents'][aid]['default_thinking'] = 'max'
        persist_registry()
        check('sub-default-thinking reviewers cannot be independent inspectors',
              evaluate(burn_pin)['roles']['project-coding']['inspector']['status'] == 'blocked')
        registry.clear()
        registry.update(copy.deepcopy(original_registry))
        persist_registry()
        focus = ('session', ['kimi'], now + 3600)
        long_inspection = evaluate(_merge(base, {'role_overrides': {'project-coding': {
            'pin': 'k3:high', 'specialty': 'long-context-synthesis'}}}))['roles']['project-coding']['inspector']
        check('independent inspectors satisfy all selected specialty capabilities across focus',
              long_inspection['status'] == 'ready' and profiles[long_inspection['agent_id']]['capabilities']['long_ctx_1m'])
        focus = ('session', ['muse', 'claude'], now + 3600)
        # Pin a registered Muse executor explicitly: with priced bad outcomes a T4
        # Claude writer can win auto routing, which would make Claude the same family.
        in_focus_insp = evaluate(_merge(base, {'role_overrides': {'project-coding': {'pin': 'wonder:high'}}}))['roles']['project-coding']['inspector']
        check('in-focus independent inspector is preferred before crossing focus',
              in_focus_insp['status'] == 'ready' and in_focus_insp['pool'] == 'claude'
              and not in_focus_insp['focus_exemption_needed'] and in_focus_insp['cross_family'])
        focus = ('global', ['muse'], now + 3600)
        with patch.dict(globals(), {'TIER_PRIORS': {1: 0.68, 2: 0.98, 3: 0.83, 4: 0.88}}):
            specialty_inspection = evaluate(_merge(base, {'burn_guard': {'inspector_min_tier': 3},
                'role_overrides': {'project-coding': {
                    'pin': 'spark:high', 'specialty': 'frontend-ux'}}}))['roles']['project-coding']['inspector']
        check('non-authority executors trigger inspection and eligible engineering authorities rank first',
              'non_authority' in specialty_inspection['reasons'] and specialty_inspection['agent_id'] == 'sonnet')
        focus = None
        rows.append(run('opus', role='project-coding', mode='write'))
        unfiltered_rev = evaluate(_merge(base, {'blind_spot_review': False,
                                                'role_overrides': {'project-coding': {'pin': 'sol:high'}}}))['roles']['review']
        check('review does not claim excluded_write_family when blind_spot_review is off',
              unfiltered_rev['write_family'] == 'gpt'
              and unfiltered_rev['write_family_source'] == 'planned_project_coding'
              and unfiltered_rev['excluded_write_family'] is None)
        planned = evaluate(_merge(base, {'blind_spot_review': True,
                                       'role_overrides': {'project-coding': {'pin': 'sol:high'}}}))
        check('planned project writer family takes precedence over a conflicting historical writer',
              planned['latest_write_family'] == 'claude'
              and planned['roles']['review']['write_family_source'] == 'planned_project_coding'
              and planned['roles']['review']['excluded_write_family'] == 'gpt'
              and blocked(planned, 'review', 'astra:high')['reason'] == 'same_family_review')
        no_project = _defaults()
        for profile in no_project['agent_profiles'].values():
            profile['roles'].pop('project-coding', None)
        with patch(__name__ + '._defaults', return_value=no_project):
            historical = evaluate(_merge(base, {'blind_spot_review': True}))
        check('review falls back to ledger provenance when no planned project writer is eligible',
              historical['roles']['project-coding']['winner']['pair_id'] is None
              and historical['roles']['review']['write_family_source'] == 'historical_ledger'
              and historical['roles']['review']['excluded_write_family'] == 'claude'
              and historical['roles']['project-coding']['inspector']['reason'] == 'no_executor')
        rows.clear()
        snap.clear()
        snap.update(original_snap)
        check('optional inspections do not inflate executor plan costs or emit economic warnings',
              all(not r['inspector']['required'] and r['inspector']['status'] == 'optional'
                  and r['inspector']['paired_total_ec'] == r['inspector']['executor_unsubsidized_ec']
                  and r['inspector']['delta_ec'] is None and not r['inspector']['economic_warning']
                  for r in evaluate()['roles'].values() if 'inspector' in r))
        # Model upgrades must not inherit another model's failures or ratings.
        original_astra_model = registry['agents']['astra']['model']
        registry['agents']['astra']['model'] = 'openai-codex/gpt-6-astra'
        persist_registry()
        rows.extend(run('astra', role='review', model=' OpenAI-Codex / GPT-6-Astra ',
                        exit_class='error', outcome='fail') for _ in range(5))
        old_astra = candidate(evaluate(), 'review', 'astra:high')
        registry['agents']['astra']['model'] = 'openai-codex/gpt-6.3-astra'
        persist_registry()
        upgraded_astra = candidate(evaluate(), 'review', 'astra:high')
        check('upgrading a registered model isolates old failures, ratings and degradation',
              old_astra['n'] == old_astra['rated_n'] == old_astra['hard_failure_count'] == 5 and old_astra['degraded']
              and upgraded_astra['model_identity'] == 'openai-codex/gpt-6.3-astra'
              and upgraded_astra['n'] == upgraded_astra['rated_n'] == upgraded_astra['hard_failure_count'] == 0
              and not upgraded_astra['degraded'] and upgraded_astra['p_clean'] == candidate(result, 'review', 'astra:high')['p_clean'])
        rows.extend([run('astra', role='audit', model=' OPENAI-CODEX / GPT-6.3-ASTRA ', exit_class='ok', outcome='clean'),
                     run('astra', role='review', model='', exit_class='ok'),
                     run('astra', role='review', exit_class='ok'),
                     run('astra', role='review', model='other-provider/gpt-6.3-astra', exit_class='error')])
        matching_astra = candidate(evaluate(), 'review', 'astra:high')
        check('model evidence normalizes provider/case/whitespace while retaining model-less legacy rows',
              matching_astra['n'] == 3 and matching_astra['rated_n'] == 1
              and matching_astra['hard_failure_count'] == 0 and not matching_astra['degraded'])
        registry['agents']['astra']['model'] = ''
        persist_registry()
        check('agents without a declared model retain all legacy evidence',
              candidate(evaluate(), 'review', 'astra:high')['n'] == len(rows))
        registry['agents']['astra']['model'] = original_astra_model
        persist_registry()
        rows.clear()

        denied_ids = ['opus', 'k3', 'k3.1', 'k3.1-hs']
        denied_policy = _merge(base, {'deny_agents': denied_ids, 'role_overrides': {
            'project-coding': {'pin': 'sol:high', 'escalate_to': 'opus'},
            'review': {'pin': 'opus:high', 'cooldown_fallback': 'k3:high'},
            'scout': {'pin': 'haiku:high', 'cooldown_fallback': 'k3:high'}}})
        denied_plan = evaluate(denied_policy)
        check('deny_agents hard-gates every role and all escalation targets',
              all(c['agent_id'] not in denied_ids and (c['escalate_to'] or '').split(':')[0] not in denied_ids
                  for role in denied_plan['roles'].values() for c in role['candidates'])
              and all(blocked(denied_plan, role, aid + ':high')['reason'] == 'denied'
                      for role in ROLES for aid in denied_ids)
              and candidate(denied_plan, 'project-coding', 'sol:high')['escalate_to_blocked'] == 'opus')
        denied_pin = denied_plan['roles']['review']['winner']
        snap['pools']['claude']['state'] = 'COOLDOWN'
        denied_cooled = evaluate(denied_policy)
        check('denied pins fail the hard gate even on cooldown, and denied cooldown fallbacks stay blocked',
              denied_pin['source'] == 'pin_blocked_gate' and denied_pin['pinned_unavailable_reason'] == 'denied'
              and denied_cooled['roles']['review']['winner']['source'] == 'pin_blocked_gate'
              and denied_cooled['roles']['review']['winner']['pinned_unavailable_reason'] == 'denied'
              and denied_cooled['roles']['scout']['winner']['source'] == 'pin_fallback_cooldown'
              and denied_cooled['roles']['scout']['winner']['agent_id'] not in denied_ids)
        snap['pools']['claude']['state'] = 'NORMAL'
        focus = ('global', ['pi'], now + 3600)
        denied_inspection = evaluate(denied_policy)['roles']['project-coding']['inspector']
        check('denied inspectors cannot reenter through focus exemptions or neutral references',
              denied_inspection['required'] and denied_inspection['status'] == 'blocked'
              and denied_inspection['reason'] == 'no_independent_inspector'
              and denied_inspection['reference']['status'] == 'blocked'
              and all(c['agent_id'] not in denied_ids for role in evaluate(denied_policy, simulate_no_burn=True)['roles'].values()
                      for c in role['candidates']))
        focus = None

        # Curated Antigravity candidates share an adapter but not pools/families.
        for aid in sorted(agy_ids):
            pool = 'agy-3p' if aid.startswith('agy-') else 'agy'
            model = {'agy-opus': 'claude-opus-5-5', 'agy-sonnet': 'claude-sonnet-5-5'}.get(aid, 'gemini-4-' + aid)
            registry['agents'][aid] = dict(route='agy', pool=pool, model=model,
                                           thinking_levels=['high'], default_thinking='high')
        persist_registry()
        for pool in ('agy', 'agy-3p'):
            snap['pools'][pool] = real_budget.classify_pool(dict(
                pool=pool, conf='high', weekly_rem_pct=80, weekly_resets_at=now + 24 * 3600,
                window_5h_rem_pct=80, window_5h_resets_at=now + 3600), now=now)
            prices['pool_billing'][pool] = 'subscription'
        agy_plan = evaluate()
        check('all five agy models route with verified readonly and independent expiring subscription pools',
              all(candidate(agy_plan, 'project-coding', aid + ':high')['adapter'] == 'agy'
                  and candidate(agy_plan, 'project-coding', aid + ':high')['is_burn']
                  and candidate(agy_plan, 'project-coding', aid + ':high')['billing_mode'] == 'subscription'
                  and candidate(agy_plan, 'review', aid + ':high')['capabilities']['readonly_verified']
                  and not candidate(agy_plan, 'review', aid + ':high')['is_burn'] for aid in agy_ids)
              and candidate(agy_plan, 'project-coding', 'carbon:high')['pool'] == 'agy'
              and candidate(agy_plan, 'project-coding', 'agy-opus:high')['pool'] == 'agy-3p')
        agy_only_policy = _merge(base, {'deny_agents': list(profiles), 'role_overrides': {
            'project-coding': {'pin': 'carbon:high'}}})
        focus = ('session', ['agy'], now + 3600)
        google_executor = evaluate(agy_only_policy)
        google_inspector = google_executor['roles']['project-coding']['inspector']
        check('agy Google executors can use a cross-focus Claude inspector from agy-3p',
              google_executor['roles']['project-coding']['winner']['agent_id'] == 'carbon'
              and blocked(google_executor, 'project-coding', 'agy-opus:high')['reason'] == 'focus_pool'
              and google_inspector['status'] == 'ready' and google_inspector['agent_id'] == 'agy-opus'
              and google_inspector['family'] == 'claude' and google_inspector['pool'] == 'agy-3p'
              and google_inspector['cross_family'] and google_inspector['focus_exemption_needed'])
        focus = ('session', ['agy-3p'], now + 3600)
        claude_executor = evaluate(_merge(agy_only_policy, {'role_overrides': {'project-coding': {'pin': 'agy-opus:high'}}}))
        claude_inspector = claude_executor['roles']['project-coding']['inspector']
        check('agy-3p Claude executors can use cross-focus Google inspectors from agy',
              claude_executor['roles']['project-coding']['winner']['agent_id'] == 'agy-opus'
              and claude_inspector['status'] == 'ready' and claude_inspector['agent_id'] in ('carbon', 'neon')
              and claude_inspector['family'] == 'google' and claude_inspector['pool'] == 'agy'
              and claude_inspector['cross_family'] and claude_inspector['focus_exemption_needed'])
        focus = ('session', ['agy'], now + 3600)
        denied_agy_inspector = evaluate(_merge(agy_only_policy, {'deny_agents': list(profiles) + ['agy-opus']}))['roles']['project-coding']['inspector']
        check('deny_agents remains a hard inspector gate across the agy pool boundary',
              denied_agy_inspector['required'] and denied_agy_inspector['status'] == 'blocked'
              and denied_agy_inspector['pair_id'] is None)
        focus = None
        registry.clear()
        registry.update(copy.deepcopy(original_registry))
        persist_registry()
        snap.clear()
        snap.update(copy.deepcopy(original_snap))
        for pool in ('agy', 'agy-3p'):
            prices['pool_billing'].pop(pool, None)

        # Newly registered agents absent from profiles: bare-model inheritance
        # (pi-neon -> neon) and dynamic fallback (deepseek-r2).
        def _has_cand(res, role, pair):
            return any(c['pair_id'] == pair for c in res['roles'][role]['candidates'])

        def _gated_reasons(res, role, pair):
            hit = next((c for c in res['roles'][role]['gated_out'] if c['pair_id'] == pair), None)
            return list(hit['reasons']) if hit else []

        def _cand_or_none(res, role, pair):
            return next((c for c in res['roles'][role]['candidates'] if c['pair_id'] == pair), None)

        _saved_registry_new = copy.deepcopy(registry)
        _saved_snap_new = copy.deepcopy(snap)
        for _donor, _model in (('neon', 'gemini-4-neon'), ('carbon', 'gemini-4-carbon'),
                               ('hydrogen', 'gemini-4-hydrogen')):
            registry['agents'][_donor] = dict(route='agy', pool='agy', model=_model,
                                              thinking_levels=['high'], default_thinking='high', burn_weight=1.0)
        snap['pools']['agy'] = dict(pool='agy', state='NORMAL')
        prices['pool_billing']['agy'] = 'subscription'
        registry['agents']['pi-neon'] = dict(route='pi', pool='pi-ultra', model='google-ai-ultra/gemini-4-neon',
                                             thinking_levels=['low', 'high'], default_thinking='high', burn_weight=1.0)
        registry['agents']['pi-carbon'] = dict(route='pi', pool='pi-ultra', model='google-ai-ultra/gemini-4-carbon',
                                               thinking_levels=['low', 'high'], default_thinking='high', burn_weight=1.0)
        registry['agents']['pi-hydrogen'] = dict(route='pi', pool='pi-ultra', model='google-ai-ultra/gemini-4-hydrogen',
                                                 thinking_levels=['low', 'high'], default_thinking='high', burn_weight=1.0)
        snap['pools']['pi-ultra'] = dict(pool='pi-ultra', state='NORMAL')
        prices['pool_billing']['pi-ultra'] = 'subscription'
        persist_registry()
        _donor_before = copy.deepcopy(_defaults()['agent_profiles']['neon'])
        _inherited = _resolve_agent_profile('pi-neon', registry['agents']['pi-neon'], registry['agents'],
                                            _defaults()['agent_profiles'], 'pi',
                                            getattr(reg, 'ADAPTER_CAPABILITIES', {}))
        check('pi-neon inherits curated specialties through the declared Google Ultra identity equivalence',
              _inherited.get('family') == 'google' and _inherited.get('qw') == _donor_before.get('qw')
              and _inherited.get('prior_api_eq_usd') == _donor_before.get('prior_api_eq_usd')
              and _inherited.get('specialty_authorities') == ['frontend-ux', 'long-context-synthesis', 'ui-design']
              and _inherited.get('specialty_authorities_inherited') is True
              and _inherited.get('specialty_authority_donor') == 'neon'
              and _inherited.get('roles') == _donor_before.get('roles')
              and _defaults()['agent_profiles']['neon'] == _donor_before)
        new_plan = evaluate()
        check('Google Ultra pi-neon/pi-hydrogen candidates expose only their curated specialties',
              candidate(new_plan, 'project-coding', 'pi-neon:high')['specialty_authorities']
              == ['frontend-ux', 'long-context-synthesis', 'ui-design']
              and candidate(new_plan, 'project-coding', 'pi-hydrogen:high')['specialty_authorities']
              == ['long-context-synthesis']
              and reg.normalize_model_identity('google-ai-ultra/gemini-4-neon', 'pi')
              != reg.normalize_model_identity('gemini-4-neon', 'agy'))
        check('pi-neon enters only donor roles (project-coding/review) with google family',
              all(_has_cand(new_plan, role, 'pi-neon:high') for role in ('project-coding', 'review'))
              and _gated_reasons(new_plan, 'scout', 'pi-neon:high') == ['tier']
              and _cand_or_none(new_plan, 'project-coding', 'pi-neon:high') is not None
              and _cand_or_none(new_plan, 'project-coding', 'pi-neon:high')['tier'] == 4
              and _cand_or_none(new_plan, 'project-coding', 'pi-neon:high')['family'] == 'google'
              and _cand_or_none(new_plan, 'project-coding', 'pi-neon:high')['capabilities']['write'] is True
              and _cand_or_none(new_plan, 'review', 'pi-neon:high')['capabilities']['readonly_verified'] is True)
        with patch.dict(snap['pools']['agy'], {'state': 'COOLDOWN', 'cooldown_until': now + 7200,
                                               'reset_credits_count': 1}), \
                patch.dict(snap['pools']['pi-ultra'], dict(burning, reset_credits_count=2)):
            pi_priced = evaluate(_merge(base, {'pool_economics': {
                'agy': {'monthly_usd': 30}, 'pi-ultra': {'billing_parent': 'agy'}}}))
        pi_candidate = candidate(pi_priced, 'project-coding', 'pi-neon:high')
        check('explicitly bundled pi-ultra inherits agy pricing while retaining independent burn quota and reset credits',
              pi_candidate['pricing_source'] == 'subscription_plan' and pi_candidate['is_burn']
              and pi_candidate['lambda_pool'] < 1
              and blocked(pi_priced, 'project-coding', 'neon:high')['reason'] == 'cooldown'
              and pi_priced['economics']['pools']['pi-ultra']['sub_rate'] == 0.2
              and pi_priced['economics']['pools']['pi-ultra']['live_reset_credits'] == 2
              and pi_priced['economics']['pools']['agy']['live_reset_credits'] == 1)
        check('pi-carbon and pi-hydrogen also inherit by bare model',
              _has_cand(new_plan, 'project-coding', 'pi-carbon:high')
              and _has_cand(new_plan, 'scout', 'pi-hydrogen:high')
              and _cand_or_none(new_plan, 'project-coding', 'pi-carbon:high')['family'] == 'google')
        _pi_hyd_prof = _resolve_agent_profile('pi-hydrogen', registry['agents']['pi-hydrogen'], registry['agents'],
                                              _defaults()['agent_profiles'], 'pi',
                                              getattr(reg, 'ADAPTER_CAPABILITIES', {}))
        check('pi-hydrogen inherits curated specialties and remaps only registered same-route escalation targets',
              _pi_hyd_prof.get('specialty_authorities') == ['long-context-synthesis']
              and _pi_hyd_prof.get('specialty_authorities_inherited') is True
              and _pi_hyd_prof.get('specialty_authority_donor') == 'hydrogen'
              and _pi_hyd_prof.get('escalate_to', {}).get('scout') == 'pi-neon'
              and _pi_hyd_prof.get('escalate_to', {}).get('project-coding') == 'pi-carbon'
              and _pi_hyd_prof.get('escalate_to', {}).get('default') == 'pi-carbon'
              and _pi_hyd_prof.get('escalate_to', {}).get('review') == 'astra'
              and candidate(new_plan, 'project-coding', 'pi-hydrogen:high')['escalate_to'] == 'pi-carbon'
              and candidate(new_plan, 'scout', 'pi-hydrogen:high')['escalate_to_blocked'] == 'pi-neon')
        for model in ('google-ai-ultra/gemini-4-neon-preview', 'google-ai-ultra/gemini-4-neon-contributor',
                      'google-ai-ultra/gemini-4-neon-full', 'unrelated-provider/gemini-4-neon'):
            variant = _resolve_agent_profile(
                'variant', dict(registry['agents']['pi-neon'], model=model), registry['agents'],
                _defaults()['agent_profiles'], 'pi', getattr(reg, 'ADAPTER_CAPABILITIES', {}))
            check('specialty equivalence rejects fuzzy or unrelated provider identity: ' + model,
                  variant['specialty_authorities'] == [] and not variant.get('specialty_authorities_inherited')
                  and variant.get('specialty_authority_donor') is None)
        for donor_id, model in (('hydrogen', 'gemini-4-hydrogen'), ('neon', 'gemini-4-neon'),
                                ('carbon', 'gemini-4-carbon'), ('agy-gemini-helium', 'gemini-4-helium')):
            mapped_agents = {donor_id: {'route': 'agy', 'model': model},
                             'alias': {'route': 'pi', 'model': 'google-ai-ultra/' + model}}
            mapped = _resolve_agent_profile('alias', mapped_agents['alias'], mapped_agents,
                                            _defaults()['agent_profiles'], 'pi', reg.ADAPTER_CAPABILITIES)
            check('specialty equivalence maps only the declared exact Gemini identity: ' + model,
                  mapped['specialty_authorities'] == _defaults()['agent_profiles'][donor_id]['specialty_authorities']
                  and mapped['specialty_authority_donor'] == donor_id)
        restricted_profiles = copy.deepcopy(_defaults()['agent_profiles'])
        restricted_profiles['neon']['capabilities']['long_ctx_1m'] = False
        restricted_mapped = _resolve_agent_profile(
            'pi-neon', registry['agents']['pi-neon'], registry['agents'], restricted_profiles,
            'pi', reg.ADAPTER_CAPABILITIES)
        overridden_mapped = _resolve_effective_profile(
            'pi-neon', registry['agents']['pi-neon'], registry['agents'], _defaults()['agent_profiles'],
            'pi', reg.ADAPTER_CAPABILITIES, {'pi-neon': {'specialty_authorities': ['backend-systems']}})
        check('specialty equivalence preserves capability filtering and explicit user authority overrides',
              restricted_mapped['specialty_authorities'] == ['frontend-ux', 'ui-design']
              and overridden_mapped['specialty_authorities'] == ['backend-systems'])
        _patched_defaults = copy.deepcopy(_defaults())
        _patched_defaults['agent_profiles']['hydrogen']['escalate_to'] = {'project-coding': None, 'default': 'carbon'}
        with patch(__name__ + '._defaults', return_value=_patched_defaults):
            _default_esc_plan = evaluate(_merge(base, {
                'custom_roles': {'triage': {'label': 'Triage', 'mode': 'read-only', 'min_tier': 2,
                                            'deadline_s': 120, 'inherit_from': 'project-coding'}},
            }), only_roles=['triage'])
        check('dict escalate_to falls back to default key when role and inherit_from have no entry',
              candidate(_default_esc_plan, 'triage', 'hydrogen:high')['escalate_to'] == 'carbon')
        _exact_defaults = copy.deepcopy(_defaults())
        _exact_defaults['agent_profiles']['hydrogen']['escalate_to'] = {'project-coding': 'carbon:xhigh', 'default': 'carbon'}
        _exact_prof = _resolve_agent_profile('pi-hydrogen', registry['agents']['pi-hydrogen'], registry['agents'],
                                             _exact_defaults['agent_profiles'], 'pi',
                                             getattr(reg, 'ADAPTER_CAPABILITIES', {}))
        with patch(__name__ + '._defaults', return_value=_exact_defaults):
            _exact_plan = evaluate()
        check('same-route escalation remapping preserves :<effort> and blocks rather than downgrading when peer lacks that effort',
              _exact_prof.get('escalate_to', {}).get('project-coding') == 'pi-carbon:xhigh'
              and candidate(_exact_plan, 'project-coding', 'pi-hydrogen:high')['escalate_to_blocked'] == 'pi-carbon:xhigh'
              and candidate(_exact_plan, 'project-coding', 'pi-hydrogen:high')['escalate_to'] != 'pi-carbon')
        _saved_agents_exact = copy.deepcopy(registry['agents'])
        _exact_2_defaults = copy.deepcopy(_defaults())
        _exact_2_defaults['agent_profiles']['pi-hydrogen'] = copy.deepcopy(_exact_prof)
        _exact_2_defaults['agent_profiles']['pi-carbon'] = copy.deepcopy(
            _resolve_agent_profile('pi-carbon', _saved_agents_exact['pi-carbon'], _saved_agents_exact,
                                   _defaults()['agent_profiles'], 'pi', getattr(reg, 'ADAPTER_CAPABILITIES', {})))
        try:
            registry['agents'] = {k: copy.deepcopy(_saved_agents_exact[k]) for k in ('pi-hydrogen', 'pi-carbon')}
            persist_registry()
            with patch(__name__ + '._defaults', return_value=_exact_2_defaults):
                _exact_2_plan = evaluate(only_roles=['project-coding'])
            _exact_2_cand = candidate(_exact_2_plan, 'project-coding', 'pi-hydrogen:high')
            check('2-agent restricted registry does not downgrade blocked pi-carbon:xhigh to bare pi-carbon',
                  _exact_2_cand['escalate_to_blocked'] == 'pi-carbon:xhigh'
                  and _exact_2_cand['escalate_to'] is None
                  and _exact_2_cand['escalate_to_available'] is False)
        finally:
            registry['agents'] = _saved_agents_exact
            persist_registry()
        registry['agents'].pop('pi-carbon', None)
        _pi_hyd_no_carbon = _resolve_agent_profile('pi-hydrogen', registry['agents']['pi-hydrogen'], registry['agents'],
                                                   _defaults()['agent_profiles'], 'pi',
                                                   getattr(reg, 'ADAPTER_CAPABILITIES', {}))
        check('pi-hydrogen keeps original escalate_to target when same-route peer is absent',
              _pi_hyd_no_carbon.get('escalate_to', {}).get('project-coding') == 'carbon'
              and _pi_hyd_no_carbon.get('escalate_to', {}).get('default') == 'carbon'
              and _pi_hyd_no_carbon.get('escalate_to', {}).get('scout') == 'pi-neon')
        registry['agents'].pop('pi-hydrogen', None)
        # Astra P1: donor capability inheritance must never bypass adapter no_tools_ok=False.
        _saved_agents_notool = copy.deepcopy(registry['agents'])
        try:
            registry['agents']['sol']['model'] = 'openai-codex/gpt-6.1-sol'
            registry['agents']['codex-sol-donor'] = dict(
                route='codex', pool='codex', model='openai-codex/gpt-6.1-sol',
                thinking_levels=['high'], default_thinking='high', burn_weight=1.0)
            registry['agents']['codex-sol-t3'] = dict(
                route='codex', pool='codex', model='openai-codex/gpt-6.1-sol',
                thinking_levels=['high'], default_thinking='high', burn_weight=1.0)
            persist_registry()
            _donor_notool_prof = _resolve_agent_profile(
                'codex-sol-donor', registry['agents']['codex-sol-donor'], registry['agents'],
                _defaults()['agent_profiles'], 'codex', getattr(reg, 'ADAPTER_CAPABILITIES', {}))
            _donor_notool_defaults = copy.deepcopy(_defaults())
            _donor_notool_defaults['agent_profiles']['codex-sol-t3'] = dict(
                copy.deepcopy(_donor_notool_prof), roles=dict(_donor_notool_prof['roles'], advisor=3))
            with patch(__name__ + '._defaults', return_value=_donor_notool_defaults):
                _donor_notool_t3_plan = evaluate(only_roles=['advisor', 'review'])
            _donor_notool_plan = evaluate(only_roles=['advisor', 'review'])
            check('Astra P1: codex donor-inheriting agent has adapter no_tools_ok=False in profile and candidates',
                  _donor_notool_prof['capabilities']['no_tools_ok'] is False
                  and _donor_notool_prof['roles'].get('advisor', 0) >= 3
                  and _donor_notool_plan['roles']['advisor']['gated_out'])
            check('Astra P1: T3 codex agent inheriting curated pi donor is still blocked from advisor by cap:no_tools_ok',
                  blocked(_donor_notool_t3_plan, 'advisor', 'codex-sol-t3:high').get('reason') == 'cap:no_tools_ok'
                  and blocked(_donor_notool_plan, 'advisor', 'codex-sol-donor:high').get('reason') == 'cap:no_tools_ok')
            # Explicit profile no_tools_ok=False must survive even on an adapter allowing True.
            _explicit_notool_defaults = copy.deepcopy(_defaults())
            _explicit_notool_defaults['agent_profiles']['pi-neon'] = dict(
                copy.deepcopy(_explicit_notool_defaults['agent_profiles']['neon']),
                roles={'advisor': 4}, capabilities=dict(
                    _explicit_notool_defaults['agent_profiles']['neon']['capabilities'], no_tools_ok=False))
            with patch(__name__ + '._defaults', return_value=_explicit_notool_defaults):
                _explicit_notool_plan = evaluate(only_roles=['advisor'])
            check('explicit profile no_tools_ok=False is preserved when pi adapter allows no_tools_ok',
                  _cand_or_none(_explicit_notool_plan, 'advisor', 'pi-neon:high') is None
                  and blocked(_explicit_notool_plan, 'advisor', 'pi-neon:high').get('reason') == 'cap:no_tools_ok')
        finally:
            registry['agents'] = _saved_agents_notool
            persist_registry()
        # pi-neon as quota fallback when claude/muse cooled: cool every other pool.
        def _cool_except(_keep):
            _all = {a.get('pool', '') for a in registry['agents'].values()} | set(snap['pools'])
            for _pool in _all:
                if not _pool or _pool == _keep:
                    continue
                snap['pools'][_pool] = dict(snap['pools'].get(_pool, {'pool': _pool}),
                                            state='COOLDOWN', cooldown_until=now + 7200)

        _cool_except('pi-ultra')
        focus = None
        _fb_pi = pick_quota_fallback(budget, reg, failed_agent='sonnet', failed_pool='claude',
                                     mode='read-only', role='review', now=now)
        check('pick_quota_fallback selects pi-neon when claude/muse are in cooldown',
              _fb_pi.get('ok') is True and _fb_pi.get('agent_id') == 'pi-neon' and _fb_pi.get('pool') == 'pi-ultra')
        snap.clear()
        snap.update(copy.deepcopy(_saved_snap_new))
        snap['pools']['pi-ultra'] = dict(pool='pi-ultra', state='NORMAL')
        _fb_pi_trigger = pick_quota_fallback(budget, reg, failed_agent='pi-neon', failed_pool='pi-ultra',
                                             mode='write', role='project-coding', now=now)
        check('pick_quota_fallback triggered by pi-neon quota hit picks another healthy pool',
              _fb_pi_trigger.get('ok') is True and _fb_pi_trigger.get('agent_id') != 'pi-neon'
              and _fb_pi_trigger.get('pool') != 'pi-ultra')
        # Brand-new model with no donor profile.
        registry['agents']['deepseek-r2'] = dict(route='pi', pool='deepseek', model='deepseek/deepseek-r2',
                                                 thinking_levels=['low', 'high'], default_thinking='high', burn_weight=1.0)
        snap['pools']['deepseek'] = dict(pool='deepseek', state='NORMAL')
        prices['pool_billing']['deepseek'] = 'subscription'
        persist_registry()
        _dyn = _resolve_agent_profile('deepseek-r2', registry['agents']['deepseek-r2'], registry['agents'],
                                      _defaults()['agent_profiles'], 'pi',
                                      getattr(reg, 'ADAPTER_CAPABILITIES', {}))
        check('deepseek-r2 gets a dynamic default profile',
              _dyn.get('family') == 'deepseek' and _dyn.get('prior_api_eq_usd') == 0.25 and _dyn.get('qw') == 1.0
              and _dyn.get('prior_dur_s') == ROLE_DURATION_PRIORS and _dyn.get('capabilities', {}).get('write') is True
              and _dyn.get('roles', {}).get('scout') == 2 and _dyn.get('roles', {}).get('project-coding') == 2)
        dyn_plan = evaluate()
        check('deepseek-r2 enters scout, fast-task and project-coding candidates',
              all(_has_cand(dyn_plan, role, 'deepseek-r2:high') for role in ('scout', 'fast-task', 'project-coding'))
              and _cand_or_none(dyn_plan, 'scout', 'deepseek-r2:high')['family'] == 'deepseek'
              and _cand_or_none(dyn_plan, 'scout', 'deepseek-r2:high')['tier'] == 2)
        _cool_except('deepseek')
        _fb_ds_serve = pick_quota_fallback(budget, reg, failed_agent='sonnet', failed_pool='claude',
                                           mode='write', role='project-coding', now=now)
        check('deepseek-r2 can serve as quota fallback',
              _fb_ds_serve.get('ok') is True and _fb_ds_serve.get('agent_id') == 'deepseek-r2')
        snap.clear()
        snap.update(copy.deepcopy(_saved_snap_new))
        snap['pools']['pi-ultra'] = dict(pool='pi-ultra', state='NORMAL')
        snap['pools']['deepseek'] = dict(pool='deepseek', state='NORMAL')
        _fb_ds_trigger = pick_quota_fallback(budget, reg, failed_agent='deepseek-r2', failed_pool='deepseek',
                                             mode='write', role='project-coding', now=now)
        check('deepseek-r2 quota hit triggers fallback to another healthy pool',
              _fb_ds_trigger.get('ok') is True and _fb_ds_trigger.get('agent_id') != 'deepseek-r2'
              and _fb_ds_trigger.get('pool') != 'deepseek')
        # Unrelated vendor/foo-opus must NOT inherit Opus T4/authorities (exact match only)
        _unrel = _resolve_agent_profile('vendor-foo', {'model': 'vendor/foo-opus', 'burn_weight': 2.0},
                                        registry['agents'], _defaults()['agent_profiles'], 'pi',
                                        getattr(reg, 'ADAPTER_CAPABILITIES', {}))
        check('vendor/foo-opus does NOT inherit Opus T4 or authorities; fallback stays neutral coding T2',
              _unrel.get('specialty_authorities') == [] and _unrel.get('roles') == AUTO_BASELINE_ROLES
              and _unrel.get('roles', {}).get('project-coding') == 2)
        # Gray-test / channel / deployment variants inherit the base model profile
        # by stem (Priority 1), then -full fallback (Priority 2), never across
        # capability-changing suffixes or over an exact/explicit match.
        _saved_wonder_model = registry['agents']['wonder'].get('model')
        registry['agents']['wonder']['model'] = 'muse-wonder-1.0'
        try:
            registry['agents']['muse-wonder-1-0-contributor'] = dict(
                route='muse', pool='muse', model='muse-wonder-1.0-contributor',
                thinking_levels=['low', 'high'], default_thinking='high', burn_weight=1.0)
            registry['agents']['muse-wonder-full-1-0-contributor'] = dict(
                route='muse', pool='muse', model='muse-wonder-full-1.0-contributor',
                thinking_levels=['low', 'high'], default_thinking='high', burn_weight=1.0)
            registry['agents']['hydrogen-tiered-high'] = dict(
                route='agy', pool='agy', model='gemini-4-hydrogen-tiered-high',
                thinking_levels=['low', 'high'], default_thinking='high', burn_weight=1.0)
            persist_registry()
            _contrib_prof = _resolve_agent_profile(
                'muse-wonder-1-0-contributor', registry['agents']['muse-wonder-1-0-contributor'],
                registry['agents'], _defaults()['agent_profiles'], 'muse',
                getattr(reg, 'ADAPTER_CAPABILITIES', {}))
            _contrib_cand = _cand_or_none(evaluate(only_roles=['project-coding']),
                                           'project-coding', 'muse-wonder-1-0-contributor:high')
            check('muse-wonder-1.0-contributor inherits wonder profile (project-coding T3, not hardcoded T2)',
                  _contrib_prof.get('family') == 'muse'
                  and _contrib_prof.get('roles', {}).get('project-coding') == 3
                  and _contrib_prof.get('specialty_authorities') == []
                  and _contrib_cand is not None and _contrib_cand['tier'] == 3)
            _full_contrib_prof = _resolve_agent_profile(
                'muse-wonder-full-1-0-contributor', registry['agents']['muse-wonder-full-1-0-contributor'],
                registry['agents'], _defaults()['agent_profiles'], 'muse',
                getattr(reg, 'ADAPTER_CAPABILITIES', {}))
            _full_contrib_cand = _cand_or_none(evaluate(only_roles=['project-coding']),
                                               'project-coding', 'muse-wonder-full-1-0-contributor:high')
            check('muse-wonder-full-1.0-contributor inherits wonder profile via Priority-2 -full fallback',
                  _full_contrib_prof.get('family') == 'muse'
                  and _full_contrib_prof.get('roles', {}).get('project-coding') == 3
                  and _full_contrib_cand is not None and _full_contrib_cand['tier'] == 3)
            _full_donor_profiles = copy.deepcopy(_defaults()['agent_profiles'])
            _full_donor_profiles['wonder-full'] = dict(_full_donor_profiles['wonder'], qw=1.9)
            _full_p1_prof = _resolve_agent_profile(
                'muse-wonder-full-1-0-contributor', registry['agents']['muse-wonder-full-1-0-contributor'],
                dict(registry['agents'], **{
                    'wonder-full': dict(route='muse', pool='muse', model='muse-wonder-full-1.0',
                                        thinking_levels=['low', 'high'], default_thinking='high')}),
                _full_donor_profiles, 'muse', getattr(reg, 'ADAPTER_CAPABILITIES', {}))
            check('explicit muse-wonder-full-1.0 donor wins Priority-1 stem match over Priority-2 -full fallback',
                  _full_p1_prof.get('qw') == 1.9)
            _hyd_tiered_prof = _resolve_agent_profile(
                'hydrogen-tiered-high', registry['agents']['hydrogen-tiered-high'],
                registry['agents'], _defaults()['agent_profiles'], 'agy',
                getattr(reg, 'ADAPTER_CAPABILITIES', {}))
            _hyd_tiered_cand = _cand_or_none(evaluate(only_roles=['project-coding']),
                                             'project-coding', 'hydrogen-tiered-high:high')
            check('gemini-4-hydrogen-tiered-high inherits hydrogen profile (project-coding T3, not hardcoded T2)',
                  _hyd_tiered_prof.get('family') == 'google'
                  and _hyd_tiered_prof.get('roles', {}).get('project-coding') == 3
                  and _hyd_tiered_cand is not None and _hyd_tiered_cand['tier'] == 3)
            _cap_agents = {
                'gpt6': {'route': 'pi', 'model': 'gpt-6'},
                'gpt6-mini': {'route': 'pi', 'model': 'gpt-6-mini'},
                'gem4': {'route': 'agy', 'model': 'gemini-4'},
                'gem4-flash': {'route': 'agy', 'model': 'gemini-4-flash'},
            }
            _cap_profiles = {
                'gpt6': {'roles': {'project-coding': 4}, 'family': 'gpt'},
                'gem4': {'roles': {'project-coding': 4}, 'family': 'google'},
            }
            _mini_prof = _resolve_agent_profile('gpt6-mini', _cap_agents['gpt6-mini'], _cap_agents,
                                                _cap_profiles, 'pi', {})
            _flash_prof = _resolve_agent_profile('gem4-flash', _cap_agents['gem4-flash'], _cap_agents,
                                                 _cap_profiles, 'agy', {})
            _exact_prof = _resolve_agent_profile(
                'new-contrib', {'route': 'muse', 'model': 'muse-wonder-1.0-contributor'},
                {'wonder': {'route': 'muse', 'model': 'muse-wonder-1.0'},
                 'wonder-contrib': {'route': 'muse', 'model': 'muse-wonder-1.0-contributor'}},
                {'wonder': {'roles': {'project-coding': 3}, 'family': 'muse'},
                 'wonder-contrib': {'roles': {'project-coding': 4}, 'family': 'muse'}}, 'muse', {})
            check('capability-different variants (mini/flash) never inherit base model profiles',
                  _mini_prof.get('roles', {}).get('project-coding') == 2
                  and _flash_prof.get('roles', {}).get('project-coding') == 2)
            check('exact bare-model donor (Priority 0) wins over stem donor (Priority 1)',
                  _exact_prof.get('roles', {}).get('project-coding') == 4)
        finally:
            registry['agents'].pop('muse-wonder-1-0-contributor', None)
            registry['agents'].pop('muse-wonder-full-1-0-contributor', None)
            registry['agents'].pop('hydrogen-tiered-high', None)
            if _saved_wonder_model is None:
                registry['agents']['wonder'].pop('model', None)
            else:
                registry['agents']['wonder']['model'] = _saved_wonder_model
            persist_registry()
        check('pi-neon gets family google matching defaults/routing.json',
              _inherited.get('family') == 'google')
        # Cache-backed 6-pool focus: False inside, True only when ALL 6 cooled
        _six = ['claude', 'kimi', 'muse', 'grok', 'pi', 'omp']
        _six_pools = ['claude', 'kimi', 'muse', 'grok', 'gpt-pi', 'gpt-omp']
        for _p in _six_pools:
            snap['pools'][_p] = dict(pool=_p, state='COOLDOWN', cooldown_until=now + 7200, fetched_at=now - 5)
        snap['pools']['kimi'] = dict(pool='kimi', state='NORMAL', fetched_at=now - 5)
        focus = ('global', _six, now + 3600)
        _six_partial = evaluate()
        snap['pools']['kimi'] = dict(pool='kimi', state='COOLDOWN', cooldown_until=now + 7200, fetched_at=now - 5)
        _six_all = evaluate()
        check('6-pool focus: focus_relaxed=False inside, True only when ALL 6 cooled',
              _six_partial['roles']['scout']['focus_pool_exhausted'] is False
              and _six_partial['roles']['scout']['winner'].get('pool') == 'kimi'
              and _six_all['roles']['scout']['focus_pool_exhausted'] is True
              and _six_all['roles']['scout']['winner'].get('pool') in ('pi-ultra', 'deepseek', 'agy'))
        focus = None
        snap.clear()
        snap.update(copy.deepcopy(_saved_snap_new))
        snap['pools']['pi-ultra'] = dict(pool='pi-ultra', state='NORMAL')
        snap['pools']['deepseek'] = dict(pool='deepseek', state='NORMAL')
        # Explicit profiles remain untouched, including write:false / low tiers.
        _explicit = {'roles': {'scout': 1}, 'family': 'claude', 'qw': 0.3, 'prior_api_eq_usd': 0.08,
                     'prior_dur_s': 35, 'capabilities': {'write': False}, 'specialty_authorities': []}
        _explicit_map = {'haiku': _explicit}
        check('existing explicit profiles remain 100% untouched by the resolver',
              _resolve_agent_profile('haiku', {'model': 'haiku'}, {'haiku': {'model': 'haiku'}},
                                     _explicit_map, 'pi', getattr(reg, 'ADAPTER_CAPABILITIES', {})) is _explicit
              and _explicit['capabilities']['write'] is False and _explicit['roles']['scout'] == 1
              and blocked(new_plan, 'review', 'haiku:high')['reason'] == 'tier')
        registry.clear()
        registry.update(copy.deepcopy(_saved_registry_new))
        persist_registry()
        snap.clear()
        snap.update(copy.deepcopy(_saved_snap_new))
        for _pool in ('pi-ultra', 'deepseek', 'agy'):
            prices['pool_billing'].pop(_pool, None)
        focus = None

        # Exercise the ±15% soft band with exact controlled scores (including
        # negative trial-credit totals), while retaining all real eligibility gates.
        score_candidates = _score_candidates

        def preferred_view(best_ec, preferred_ec, patch_value=None):
            def controlled_score(candidates, role, *args, **kwargs):
                score_candidates(candidates, role, *args, **kwargs)
                if role == 'scout':
                    for item in candidates:
                        controlled = (best_ec if item['pair_id'] == 'haiku:high' else
                                      preferred_ec if item['pair_id'] == 'sonnet:high' else 100)
                        item['ec']['rank_total'] = item['ec']['unsubsidized_total'] = controlled
                        item['expected_cost'] = controlled
            policy = _merge(base, {'prefer_agents': ['sonnet']})
            policy = _merge(policy, patch_value or {})
            with patch(__name__ + '._score_candidates', side_effect=controlled_score):
                return evaluate(policy, only_roles=['scout'])['roles']['scout']

        for best_ec, inside, outside in ((1.0, 1.15, 1.151), (-1.0, -0.85, -0.849)):
            accepted, refused = preferred_view(best_ec, inside), preferred_view(best_ec, outside)
            check(f'prefer_agents cannot override authoritative EC ordering (best={best_ec})',
                  accepted['winner']['pair_id'] == 'haiku:high' and not accepted['winner']['prefer_applied']
                  and refused['winner']['pair_id'] == 'haiku:high' and not refused['prefer_applied'])
        ordered = preferred_view(1, 1.1, {'prefer_agents': ['sonnet', 'haiku']})
        reversed_order = preferred_view(1, 1.1, {'prefer_agents': ['haiku', 'sonnet']})
        better = preferred_view(1, 0.8)
        check('prefer_agents list order is inert; a genuinely cheaper preferred agent still wins',
              ordered['preferred_agent'] is None and reversed_order['preferred_agent'] is None
              and ordered['winner']['agent_id'] == 'haiku' and reversed_order['winner']['agent_id'] == 'haiku'
              and better['winner']['agent_id'] == 'sonnet' and not better['prefer_applied'])
        denied_preferred = preferred_view(1, 1.1, {'deny_agents': ['sonnet']})
        with patch.dict(snap['pools']['claude'], {'state': 'COOLDOWN'}):
            cooled_preferred = preferred_view(1, 1.1)
        check('prefer_agents never resurrects denied or cooldown agents',
              denied_preferred['winner']['agent_id'] != 'sonnet'
              and cooled_preferred['winner']['agent_id'] != 'sonnet')
        pinned_preferred = preferred_view(1, 1.1, {'role_overrides': {'scout': {'pin': 'haiku:high'}}})
        check('explicit guided pins take precedence over soft preferences',
              pinned_preferred['winner']['source'] == 'pin'
              and pinned_preferred['winner']['pair_id'] == 'haiku:high'
              and not pinned_preferred['winner']['prefer_applied'])
        authority_preferred = evaluate(_merge(base, {'prefer_agents': ['sol'],
            'role_overrides': {'advisor': {'specialty': 'ui-design'}}}), only_roles=['advisor'])['roles']['advisor']
        check('prefer_agents cannot bypass specialty authority priority',
              authority_preferred['winner']['authority_match'] and authority_preferred['winner']['agent_id'] == 'opus')

        def tree_fingerprint():
            return {os.path.relpath(os.path.join(root, name), td):
                    (os.stat(os.path.join(root, name)).st_mtime_ns, open(os.path.join(root, name), 'rb').read())
                    for root, _, names in os.walk(td) for name in names}

        before_plan = tree_fingerprint()
        plans = {rid: plan_for_role(budget, reg, rid, now=now) for rid in ROLES}
        plan_keys = {'ok', 'role', 'specialty', 'mode', 'complexity_tier', 'status', 'executor', 'agent_id', 'thinking', 'pool',
                     'decision', 'snapshot_id', 'policy_version', 'policy_mode', 'winner', 'inspector', 'inspection_required',
                     'focus_exemption_needed', 'recommended_checkin_s', 'hard_timeout_s', 'suggested_cmd',
                     'reasons', 'explore_candidate', 'estimated_window_usage'}
        check('plan_for_role projects every built-in role into the strict finite JSON execution contract',
              all(set(plan) == plan_keys and plan['ok'] and plan['status'] == 'ready'
                  and plan['executor'] == plan['agent_id'] + ':' + plan['thinking']
                  and plan['mode'] == ROLES[rid]['mode'] and bool(json.dumps(plan, allow_nan=False))
                  for rid, plan in plans.items()))
        check('plan_for_role canonicalizes every legacy action alias',
              all(plan_for_role(budget, reg, alias, now=now) == plans[rid] for alias, rid in ROLE_ALIASES.items()))
        clean_runs = budget.load_runs()
        malformed_runs = [dict({'ts': now, 'agent_id': 'sol', 'thinking': 'high', 'role': 'scout', 'specialty': ''},
                              **{dimension: []})
                          for dimension in ('agent_id', 'thinking', 'role', 'specialty')]
        with patch.object(budget, 'load_runs', return_value=clean_runs + malformed_runs):
            malformed_plan = plan_for_role(budget, reg, 'scout', now=now)
        check('routing skips malformed ledger dimension rows without changing the selected plan',
              malformed_plan == plans['scout'])
        advisor_plan = plan_for_role(budget, reg, 'advisor', specialty='ui-design', now=now)
        check('plan specialty override selects authority without persisting policy',
              advisor_plan['specialty'] == 'ui-design' and advisor_plan['agent_id'] == 'opus'
              and tree_fingerprint() == before_plan)
        frontend_advisor = evaluate(_merge(base, {'role_overrides': {
            'advisor': {'specialty': 'frontend-ux'}}}))['roles']['advisor']
        check('frontend advisor falls back when its authorities lack advisor roles',
              frontend_advisor['specialty_fallback'] and not frontend_advisor['authority_available']
              and frontend_advisor['auto_winner'] == frontend_advisor['unconstrained_winner'])
        check('plan command preserves role, agent, thinking, mode, dynamic timeout and write-session template',
              all((lambda argv: argv[:3] == ['aw', plan['agent_id'], '<label>']
                   and argv[argv.index('--role') + 1] == rid
                   and argv[argv.index('-t') + 1:argv.index('-t') + 3]
                       == [str(plan['hard_timeout_s']), '--dynamic-timeout']
                   and ('--write' if plan['mode'] == 'write' else '--read-only') in argv
                   and ('-s' in argv) == (plan['mode'] == 'write') and argv[-2:] == ['--', '<prompt>']
                   and (not plan['thinking'] or argv[argv.index('--thinking') + 1] == plan['thinking']))
                  (shlex.split(plan['suggested_cmd'])) for rid, plan in plans.items()))
        for rid, plan in plans.items():
            selected = evaluate(only_roles=[rid])['roles'][rid]
            winner = selected['winner']
            tier = fleet_metrics.derive_complexity_tier(selected, role=rid, specialty=selected['selected_specialty'])
            expected_checkin = min(300, max(60, winner['recommended_timeout_s']))
            expected_hard = max(expected_checkin * 2, 180,
                                math.ceil(_tail_quantile(winner['duration_model'], 0.015)))
            expected_hard = min(1800, max(600, expected_hard)) if tier == 'L4' else min(1200, expected_hard)
            check(f'plan timeouts use clamped check-in and 1.5% predictive survival tail for {rid}',
                  plan['complexity_tier'] == tier and plan['recommended_checkin_s'] == expected_checkin
                  and plan['hard_timeout_s'] == expected_hard)
        projected = evaluate(only_roles=['scout'])
        for recommendation, model, expected in ((None, {}, (90, 180)), (1, {'a': 7, 'b': 1}, (60, 180)),
                                                 (3600, {'a': 7, 'b': 50000}, (300, 1200))):
            projection = copy.deepcopy(projected)
            projection['roles']['scout']['winner'].update(recommended_timeout_s=recommendation, duration_model=model,
                                                          effective_timeout_s=None)
            with patch(__name__ + '.evaluate_routing', return_value=projection):
                bounded = plan_for_role(budget, reg, 'scout', now=now)
            check(f'plan timeout fallback/bounds handle recommendation={recommendation}',
                  (bounded['recommended_checkin_s'], bounded['hard_timeout_s']) == expected)
        for recommendation, model, expected in ((None, {}, (90, 600)),
                                                 (3600, {'a': 7, 'b': 50000}, (300, 1800))):
            projection = copy.deepcopy(projected)
            projection['roles']['scout']['winner'].update(recommended_timeout_s=recommendation, duration_model=model,
                                                          effective_timeout_s=None)
            with patch(__name__ + '.evaluate_routing', return_value=projection):
                l4_plan = plan_for_role(budget, reg, 'scout', complexity_tier='L4', now=now)
                canonical_min_override = plan_for_role(budget, reg, 'scout', now=now)
            check(f'L4 plan uses 600s floor and 1800s ceiling for recommendation={recommendation}',
                  l4_plan['complexity_tier'] == 'L4' and canonical_min_override['complexity_tier'] == 'L1'
                  and (l4_plan['recommended_checkin_s'], l4_plan['hard_timeout_s']) == expected
                  and shlex.split(l4_plan['suggested_cmd'])[-3:] == ['--dynamic-timeout', '--', '<prompt>'])
        focus = ('session', ['muse'], now + 3600)
        focus_plan = plan_for_role(budget, reg, 'project-coding', conv_id='plan-session', now=now)
        simulated_plan = plan_for_role(budget, reg, 'project-coding', simulate_no_burn=True, now=now)
        check('plan forwards conversation focus, mandatory inspector and cross-focus exemption; no-burn stays neutral',
              focus_plan['inspection_required'] and focus_plan['inspector']['status'] == 'ready'
              and focus_plan['focus_exemption_needed'] and focus_plan['status'] == 'ready'
              and not simulated_plan['inspection_required']
              and ('budget', {'now': now, 'conv_id': 'plan-session'}) in calls)
        with patch.object(reg, 'load_registry', return_value=dict(registry, agents={
                aid: agent for aid, agent in registry['agents'].items() if profiles[aid]['family'] == 'muse'})):
            blocked_plan = plan_for_role(budget, reg, 'project-coding', now=now)
        check('plan fails closed when mandatory independent inspection is unavailable',
              blocked_plan['status'] == 'blocked' and blocked_plan['inspection_required']
              and blocked_plan['suggested_cmd'] is None and 'no_independent_inspector' in blocked_plan['reasons'])
        focus = ('session', ['unavailable-pool'], now + 3600)
        no_executor = plan_for_role(budget, reg, 'scout', now=now)
        focus = None
        check('plan reports a blocked executor without inventing an agent or command',
              no_executor['status'] == 'blocked' and no_executor['executor'] is None
              and no_executor['agent_id'] is None and no_executor['suggested_cmd'] is None
              and 'no_eligible_executor' in no_executor['reasons'])
        check('all built-in, specialized, simulated and blocked plans are read-pure', tree_fingerprint() == before_plan)

        explore_projection = evaluate(only_roles=['scout'])
        clean_projection = copy.deepcopy(explore_projection)
        explore_sel = explore_projection['roles']['scout']
        explore_win = explore_sel['winner']
        win_ec = explore_win['ec']['rank_total']
        synth = copy.deepcopy(explore_win)
        synth.update(pair_id='explore-a:high', agent_id='explore-a', pool='explore-pool',
                     family='explore-family', n=0)
        synth['ec'] = dict(synth['ec'], rank_total=win_ec + 0.033, total=win_ec + 0.033)
        explore_sel['candidates'] = [explore_win, synth]
        with patch(__name__ + '.evaluate_routing', return_value=clean_projection):
            base_plan = plan_for_role(budget, reg, 'scout', now=now)
        with patch(__name__ + '.evaluate_routing', return_value=explore_projection):
            explore_plan = plan_for_role(budget, reg, 'scout', now=now)
        explore_hint = explore_plan['explore_candidate']
        for launcher in ('yf', 'custom-cli_1.2', '', 'bad name', 'yf;echo', 'yf\n'):
            with patch.dict(os.environ, {'AGY_FLEET_CLI_NAME': launcher}), \
                    patch(__name__ + '.evaluate_routing', return_value=explore_projection):
                named_plan = plan_for_role(budget, reg, 'scout', now=now)
            expected = launcher if launcher in ('yf', 'custom-cli_1.2') else 'aw'
            check(f'plan command validates active launcher {launcher!r} with exploration disabled',
                  shlex.split(named_plan['suggested_cmd'])[0] == expected
                  and named_plan['explore_candidate'] is None)
        with patch.dict(os.environ):
            os.environ.pop('AGY_FLEET_CLI_NAME', None)
            with patch(__name__ + '.evaluate_routing', return_value=explore_projection):
                default_plan = plan_for_role(budget, reg, 'scout', now=now)
        check('unset launcher defaults plan commands to aw and emits no exploration override',
              shlex.split(default_plan['suggested_cmd'])[0] == 'aw'
              and default_plan['explore_candidate'] is None)
        check('primary routing never substitutes an exploration candidate for the decide winner',
              explore_plan['status'] == base_plan['status'] == 'ready'
              and explore_plan['executor'] == base_plan['executor'] == explore_win['pair_id']
              and explore_plan['suggested_cmd'] == base_plan['suggested_cmd']
              and explore_plan['reasons'] == base_plan['reasons']
              and explore_hint is None
              and explore_plan['decision']['winner']['pair_id'] == explore_plan['decision']['ordered_candidates'][0]['pair_id'])

        with patch(__name__ + '.evaluate_routing', return_value=explore_projection):
            l4_owns_plan = plan_for_role(budget, reg, 'scout', complexity_tier='L4',
                                         owns_count=5, now=now)
        l4_owns_argv = shlex.split(l4_owns_plan['suggested_cmd'])
        derived_only_argv = shlex.split(plan_for_role(budget, reg, 'scout', owns_count=5, now=now)['suggested_cmd'])
        check('plan forwards explicit complexity-tier and positive owns-count without exploration commands',
              l4_owns_plan['explore_candidate'] is None
              and '--complexity-tier' in l4_owns_argv
              and l4_owns_argv[l4_owns_argv.index('--complexity-tier') + 1] == 'L4'
              and '--owns-count' in l4_owns_argv
              and l4_owns_argv[l4_owns_argv.index('--owns-count') + 1] == '5'
              and '--complexity-tier' not in derived_only_argv
              and '--owns-count' in derived_only_argv)

        def explore_variant(**mods):
            variant = copy.deepcopy(synth)
            for key, value in mods.items():
                if key == 'ec':
                    variant['ec'] = dict(variant['ec'], **value)
                else:
                    variant[key] = value
            return _pick_explore_candidate({'candidates': [explore_win, variant]}, explore_win,
                                           role='scout', hard_timeout=600, mode='read-only')

        check('explore candidate excludes same pool/agent, high n, far ec and gated or unverified candidates',
              explore_variant(pool=explore_win['pool']) is None
              and explore_variant(pair_id='explore-a:high', agent_id=explore_win['agent_id']) is None
              and explore_variant(n=3) is None
              and explore_variant(n='many') is None
              and explore_variant(ec={'rank_total': win_ec + 0.151, 'total': win_ec + 0.151}) is None
              and explore_variant(focus_allowed=False) is None
              and explore_variant(time_window_blocked=True) is None
              and explore_variant(cooldown_hours_left=1.5) is None
              and explore_variant(burst_guarded=True) is None
              and explore_variant(pool_state='COOLDOWN') is None
              and explore_variant(capabilities={'readonly_verified': False}) is None
              and explore_variant(ec={'rank_total': win_ec + 0.15, 'total': win_ec + 0.15}) is not None)
        check('explore candidate requires a winner with finite ec, a candidate list and ignores write-mode readonly',
              _pick_explore_candidate({'candidates': [synth]}, None,
                                      role='scout', hard_timeout=600, mode='read-only') is None
              and _pick_explore_candidate({'candidates': 'n/a'}, explore_win,
                                          role='scout', hard_timeout=600, mode='read-only') is None
              and _pick_explore_candidate({'candidates': [synth]}, dict(explore_win, ec=None),
                                          role='scout', hard_timeout=600, mode='read-only') is None
              and _pick_explore_candidate({'candidates': [explore_win, dict(synth, capabilities={'readonly_verified': False})]},
                                          explore_win, role='fast-task', hard_timeout=600, mode='write') is not None)

        path = os.environ['AGY_ROUTING_CONFIG']
        custom_spec = dict(label='Data Audit', mode='read-only', min_tier=3, deadline_s=150, inherit_from='review')
        custom_saved = save_custom_role('data-audit', custom_spec, now=now, reg_mod=reg)
        check('save_custom_role normalizes optional defaults and persists a custom role',
              custom_saved == load_policy(reg) and custom_saved['custom_roles']['data-audit'] ==
              dict(custom_spec, description='', requires=[], wait_usd_per_min=0.25, bad_outcome_usd=2.0)
              and 'data-audit' not in ROLES)
        updated_custom = save_custom_role('data-audit', dict(custom_spec, label='Updated Audit', requires=['web_search']),
                                         now=now, reg_mod=reg)
        check('save_custom_role replaces the full spec and retains the inherited role tier',
              updated_custom['custom_roles']['data-audit']['label'] == 'Updated Audit'
              and role_table(updated_custom)['data-audit']['requires'] == ['readonly_verified', 'web_search'])
        specialty_saved = save_custom_specialty('data-ops', {'label': 'Data Ops', 'authority_agents': ['sol']}, now=now, reg_mod=reg)
        check('save_custom_specialty normalizes requirements and persists explicit authorities',
              specialty_saved == load_policy(reg) and specialty_saved['custom_specialties']['data-ops'] ==
              dict(label='Data Ops', requires=[], authority_agents=['sol']))
        replaced_specialty = save_custom_specialty('data-ops', {'label': 'Data Operations'}, now=now, reg_mod=reg)
        check('save_custom_specialty replaces rather than merges omitted authority fields',
              replaced_specialty['custom_specialties']['data-ops'] == dict(label='Data Operations', requires=[], authority_agents=[]))
        save_custom_specialty('data-ops', {'label': 'Data Ops', 'authority_agents': ['sol'], 'requires': ['web_search']}, now=now, reg_mod=reg)
        save_policy({'role_overrides': {'data-audit': {'specialty': 'frontend-ux'},
                                        'advisor': {'specialty': 'data-ops'}}}, now=now, reg_mod=reg)
        before_custom_plan = tree_fingerprint()
        custom_plan = plan_for_role(budget, reg, 'data-audit', specialty='data-ops', now=now)
        check('custom-role planning inherits tiers and selects a custom specialty authority without writes',
              custom_plan['role'] == 'data-audit' and custom_plan['mode'] == 'read-only'
              and custom_plan['status'] == 'ready' and custom_plan['agent_id'] == 'sol'
              and custom_plan['specialty'] == 'data-ops' and '--role data-audit' in custom_plan['suggested_cmd']
              and tree_fingerprint() == before_custom_plan
              and load_policy(reg)['role_overrides']['data-audit']['specialty'] == 'frontend-ux')
        rejected_custom = []
        for action in (lambda: save_custom_role('scout', custom_spec, reg_mod=reg),
                       lambda: save_custom_role('audit', custom_spec, reg_mod=reg),
                       lambda: save_custom_role('bad-role', dict(custom_spec, min_tier=5), reg_mod=reg),
                       lambda: save_custom_role('bad-role', {'label': 'Missing fields'}, reg_mod=reg),
                       lambda: save_custom_specialty('frontend-ux', {'label': 'Collision'}, reg_mod=reg),
                       lambda: save_custom_specialty('bad-spec', {'label': 'Invalid', 'authority_agents': ['missing']}, reg_mod=reg),
                       lambda: save_policy({'prefer_agents': ['sol', 'sol']}, reg_mod=reg),
                       lambda: save_policy({'prefer_agents': ['missing']}, reg_mod=reg),
                       lambda: delete_custom_role('review', reg_mod=reg),
                       lambda: delete_custom_specialty('backend-systems', reg_mod=reg),
                       lambda: plan_for_role(budget, reg, 'missing-role', now=now),
                       lambda: plan_for_role(budget, reg, 'scout', specialty='missing-spec', now=now)):
            try:
                action()
            except ValueError:
                rejected_custom.append(True)
        check('custom CRUD, preference validation and unknown plan targets reject invalid inputs without writes',
              len(rejected_custom) == 12 and tree_fingerprint() == before_custom_plan)
        deleted_spec = delete_custom_specialty('data-ops', now=now, reg_mod=reg)
        check('delete_custom_specialty prunes every selecting role override and keeps unrelated specialties',
              'data-ops' not in deleted_spec['custom_specialties']
              and deleted_spec['role_overrides']['advisor']['specialty'] is None
              and deleted_spec['role_overrides']['data-audit']['specialty'] == 'frontend-ux')
        deleted_role = delete_custom_role('data-audit', now=now, reg_mod=reg)
        check('delete_custom_role removes both definition and override, preserving built-ins',
              'data-audit' not in deleted_role['custom_roles'] and 'data-audit' not in deleted_role['role_overrides']
              and all(rid in deleted_role['role_overrides'] for rid in ROLES) and load_policy(reg) == deleted_role)
        before_missing = tree_fingerprint()
        missing_deletes = []
        for action in (lambda: delete_custom_role('missing-role', reg_mod=reg),
                       lambda: delete_custom_specialty('missing-spec', reg_mod=reg)):
            try:
                action()
            except PolicyNotFound:
                missing_deletes.append(True)
        check('missing custom deletes raise PolicyNotFound and leave policy and lock metadata untouched',
              missing_deletes == [True, True] and tree_fingerprint() == before_missing)
        save_policy(base, now=now, reg_mod=reg)

        import io
        from contextlib import redirect_stdout, redirect_stderr
        with patch(__name__ + '._sibling', side_effect=lambda filename: budget if filename == 'agent-budget.py' else reg):
            with patch('sys.argv', ['agent-routing.py', 'plan', '--role', 'research', '--json']), redirect_stdout(io.StringIO()) as out:
                cli_code = main()
            cli_plan = json.loads(out.getvalue())
            check('plan CLI emits strict JSON with canonical legacy roles', cli_code == 0 and cli_plan['role'] == 'scout' and set(cli_plan) == plan_keys)
            with patch('sys.argv', ['agent-routing.py', 'plan', '--role', 'scout', '--no-burn', '--conv-id', 'cli-session']), redirect_stdout(io.StringIO()) as out:
                cli_code = main()
            cli_lines = out.getvalue().splitlines()
            check('plan CLI defaults to a three-line human summary without exploration and forwards conversation id',
                  cli_code == 0 and len(cli_lines) == 3
                  and not any(line.startswith('Explore candidate: ') for line in cli_lines)
                  and ('budget', {'now': now, 'conv_id': 'cli-session'}) in calls)
            with patch(__name__ + '.evaluate_routing', return_value=copy.deepcopy(explore_projection)), \
                    patch('sys.argv', ['agent-routing.py', 'plan', '--role', 'scout']), redirect_stdout(io.StringIO()) as out:
                cli_code = main()
            cli_lines = out.getvalue().splitlines()
            check('plan CLI never prints an exploration override even when the legacy helper could hint one',
                  cli_code == 0 and len(cli_lines) == 3
                  and not any(line.startswith('Explore candidate: ') for line in cli_lines))
            no_explore_projection = copy.deepcopy(clean_projection)
            no_explore_sel = no_explore_projection['roles']['scout']
            no_explore_sel['candidates'] = [no_explore_sel['winner']]
            with patch(__name__ + '.evaluate_routing', return_value=no_explore_projection), \
                    patch('sys.argv', ['agent-routing.py', 'plan', '--role', 'scout']), redirect_stdout(io.StringIO()) as out:
                cli_code = main()
            check('plan CLI omits the explore line when no candidate qualifies',
                  cli_code == 0 and len(out.getvalue().splitlines()) == 3
                  and 'Explore candidate:' not in out.getvalue())
            for flags in (['--role', 'missing-role'], ['--role', 'scout', '--specialty', 'missing-spec']):
                with patch('sys.argv', ['agent-routing.py', 'plan', '--json'] + flags), redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()):
                    cli_code = main()
                check('plan CLI returns JSON error and exit 2 for ' + ' '.join(flags), cli_code == 2 and json.loads(out.getvalue())['ok'] is False)

        expected_specialties = {
            'backend-systems': ('Backend / Systems / Concurrency / DB', [],
                                {'carbon', 'sol', 'astra', 'sol2', 'omp-sol', 'pi-k3-2-flash'}),
            'frontend-ux': ('Frontend / WebUI Engineering', [],
                            {'sonnet', 'agy-sonnet', 'neon', 'kcode', 'wonder', 'pi-k3-2-flash'}),
            'long-context-synthesis': ('1M Long-Context Synthesis', ['long_ctx_1m'],
                                       {'carbon', 'neon', 'hydrogen', 'k3', 'k3.1', 'k3.1-hs'}),
            'ui-design': ('UI Design / Interaction & Visual QA', [], {'opus', 'agy-opus', 'neon'}),
            'audit-fix': ('Bounded Post-Review Fix', ['write'], {'sonnet', 'agy-sonnet', 'sol', 'omp-sol', 'kcode', 'wonder'}),
            'test-suite': ('Unit & Regression Test Suite', ['write'], {'spark', 'sonnet', 'kcode', 'sol', 'wonder'}),
            'reverify': ('Round-2 Targeted Re-Verify', ['readonly_verified'], {'astra', 'opus', 'sonnet', 'k3.1'}),
        }
        taxonomy_defaults = _defaults()
        check('Flash Lite has its explicit lightweight profile without inherited authorities',
              taxonomy_defaults['agent_profiles']['pi-gemini-3-5-flash-lite'] == {
                  'specialty_authorities': [], 'family': 'google', 'qw': 0.25,
                  'roles': {'scout': 2, 'fast-task': 2, 'project-coding': 2},
                  'capabilities': {'write': True, 'no_tools_ok': True,
                                   'long_ctx_1m': False, 'web_search': True},
                  'prior_dur_s': {'default': 28, 'scout': 18, 'fast-task': 26, 'project-coding': 260},
                  'prior_api_eq_usd': 0.05, 'escalate_to': 'pi-hydrogen'})
        for _new_aid, _new_family, _new_auth in (('agy-gemini-helium', 'google', []),
                                                 ('pi-k3-2-flash', 'kimi', ['backend-systems', 'frontend-ux'])):
            _new_prof = taxonomy_defaults['agent_profiles'][_new_aid]
            check('explicit Tier-3 long-context profile for ' + _new_aid,
                  _new_prof['specialty_authorities'] == _new_auth and _new_prof['family'] == _new_family
                  and _new_prof['qw'] == 0.6 and _new_prof['roles'].get('project-coding') == 3
                  and _new_prof['roles'].get('review') == 3
                  and _new_prof['capabilities']['long_ctx_1m'] is True)
        check('built-in catalog contains exactly seven atomic specialties',
              set(taxonomy_defaults['specialty_catalog']) == set(expected_specialties))
        for sid, (label, requires, authority_ids) in expected_specialties.items():
            check('built-in specialty spec and exact authorities: ' + sid,
                  taxonomy_defaults['specialty_catalog'][sid] == dict(label=label, requires=requires)
                  and {aid for aid, profile in taxonomy_defaults['agent_profiles'].items()
                       if sid in profile['specialty_authorities']} == authority_ids)

        prop_path = _proposals_path()
        prop_empty = dict(version=1, proposals=[], dismissed=[])
        before_props = tree_fingerprint()
        check('missing proposal store reads empty without creating directories',
              load_taxonomy_proposals() == prop_empty and tree_fingerprint() == before_props)
        with patch.dict(os.environ, {'AGY_TAXONOMY_PROPOSALS': ''}):
            check('proposal path honors budget directory and empty override fallback',
                  _proposals_path(td) == os.path.join(td, 'taxonomy-proposals.json')
                  and _proposals_path() == os.path.join(os.environ['AGY_BUDGET_DIR'], 'taxonomy-proposals.json'))
        pspec = dict(label='ETL Pipeline', requires=[], authority_agents=['sol'])
        first_prop = propose_taxonomy_item('specialty', 'data-pipeline', pspec, reason='Recurring SQL work',
                                          now=now, reg_mod=reg)
        updated_prop = propose_taxonomy_item('specialty', 'data-pipeline', dict(pspec, label='Data / ETL'),
                                            source='dispatch', reason='Repeated migrations', sample_count=6,
                                            now=now + 10, reg_mod=reg)
        check('proposal upsert preserves creation time and replaces normalized evidence',
              first_prop['created_at'] == updated_prop['created_at'] == now
              and updated_prop['updated_at'] == now + 10 and updated_prop['sample_count'] == 6
              and updated_prop['reason'] == 'Repeated migrations' and updated_prop['source'] == 'dispatch'
              and updated_prop['label'] == updated_prop['spec']['label'] == 'Data / ETL'
              and load_taxonomy_proposals()['proposals'] == [updated_prop])
        check('proposal file and lock are private',
              IS_WINDOWS or (os.stat(prop_path).st_mode & 0o777 == 0o600
                             and os.stat(prop_path + '.lock').st_mode & 0o777 == 0o600))

        def proposal_rejected(action):
            try:
                action()
            except ValueError:
                return True
            return False

        proposal_invalid = [
            ('kind', dict(kind='unknown')), ('slug', dict(item_id='BAD')),
            ('role collision', dict(kind='role', item_id='review')),
            ('specialty collision', dict(item_id='ui-design')),
            ('unknown authority', dict(spec=dict(pspec, authority_agents=['missing']))),
            ('duplicate capability', dict(spec=dict(pspec, requires=['write', 'write']))),
            ('empty label', dict(spec=dict(pspec, label=''))),
            ('reason length', dict(reason='a' * 201)), ('reason type', dict(reason=None)),
            ('ASCII control', dict(reason='bad\nreason')), ('DEL', dict(reason='bad\x7f')),
            ('C1 control', dict(reason='bad\u0085')), ('source', dict(source='user')),
            ('zero samples', dict(sample_count=0)), ('too many samples', dict(sample_count=100001)),
            ('bool samples', dict(sample_count=True)), ('float samples', dict(sample_count=1.5)),
            ('bad timestamp', dict(now=float('nan'))),
        ]
        before_invalid = tree_fingerprint()
        for label, changes in proposal_invalid:
            kwargs = dict(kind='specialty', item_id='new-proposal', spec=pspec, reg_mod=reg, now=now)
            kwargs.update(changes)
            check('proposal rejects invalid ' + label, proposal_rejected(lambda: propose_taxonomy_item(**kwargs)))
        check('invalid proposals leave all files untouched', tree_fingerprint() == before_invalid)
        role_prop = propose_taxonomy_item('role', 'data-review', dict(
            label='Data Review', description='Inspect migration safety', mode='read-only', min_tier=3,
            deadline_s=150, inherit_from='review'), reg_mod=reg, now=now)
        saved_prop, approved_prop = approve_taxonomy_proposal('specialty', 'data-pipeline', reg_mod=reg, now=now + 20)
        saved_role_prop, approved_role_prop = approve_taxonomy_proposal('role', 'data-review', reg_mod=reg, now=now + 20)
        check('approval solidifies specialties and roles, preserves descriptions and clears pending',
              saved_prop['custom_specialties']['data-pipeline'] == updated_prop['spec']
              and saved_role_prop['custom_roles']['data-review'] == role_prop['spec']
              and approved_prop['spec'] == updated_prop['spec']
              and approved_role_prop['description'] == 'Inspect migration safety'
              and load_taxonomy_proposals()['proposals'] == [] and load_policy(reg) == saved_role_prop)
        for kind, item_id, spec in (('specialty', 'data-pipeline', pspec), ('role', 'data-review', role_prop['spec'])):
            check('proposal rejects existing custom ' + kind,
                  proposal_rejected(lambda: propose_taxonomy_item(kind, item_id, spec, reg_mod=reg)))
        try:
            approve_taxonomy_proposal('specialty', 'absent-proposal', reg_mod=reg)
            missing_prop = False
        except PolicyNotFound as exc:
            missing_prop = str(exc) == 'taxonomy proposal specialty:absent-proposal not found'
        check('missing approval returns PolicyNotFound', missing_prop)

        # Interleave a direct catalog writer after approval's preflight but
        # before it acquires routing.json.lock; no timing or threads involved.
        real_flock, real_replace = fcntl.flock, os.replace
        for kind, incoming in (('role', role_prop['spec']), ('specialty', pspec)):
            item_id = 'race-' + kind
            collection = 'custom_roles' if kind == 'role' else 'custom_specialties'
            saver = save_custom_role if kind == 'role' else save_custom_specialty
            deleter = delete_custom_role if kind == 'role' else delete_custom_specialty
            normalizer = normalize_custom_role if kind == 'role' else normalize_custom_specialty
            pending_race = propose_taxonomy_item(kind, item_id, incoming, reg_mod=reg)
            competing_spec = dict(incoming, label='Concurrent direct catalog write')
            interleaved = []

            def interleave_catalog_write(fd, operation):
                if (operation == fcntl.LOCK_EX and not interleaved
                        and os.fstat(fd).st_ino == os.stat(os.environ['AGY_ROUTING_CONFIG'] + '.lock').st_ino):
                    interleaved.append(True)
                    saver(item_id, competing_spec, reg_mod=reg)
                return real_flock(fd, operation)

            with patch.object(fcntl, 'flock', side_effect=interleave_catalog_write):
                race_rejected = proposal_rejected(lambda: approve_taxonomy_proposal(kind, item_id, reg_mod=reg))
            check('approval refuses concurrent direct catalog collision under lock: ' + kind,
                  race_rejected and interleaved == [True]
                  and load_policy(reg)[collection][item_id] == normalizer(competing_spec)
                  and pending_race in load_taxonomy_proposals()['proposals'])
            check('create-only refuses even identical existing specs unless explicitly allowed: ' + kind,
                  proposal_rejected(lambda: saver(item_id, competing_spec, create_only=True, reg_mod=reg)))
            identical_policy = saver(item_id, competing_spec, create_only=True, allow_identical=True, reg_mod=reg)
            check('create-only explicitly allows normalized identical specs without replacing them: ' + kind,
                  identical_policy[collection][item_id] == normalizer(competing_spec))
            deleter(item_id, reg_mod=reg)

            def fail_proposal_cleanup(src, dst):
                if os.path.abspath(dst) == os.path.abspath(prop_path):
                    raise OSError('simulated proposal cleanup failure after policy commit')
                return real_replace(src, dst)

            with patch.object(os, 'replace', side_effect=fail_proposal_cleanup):
                try:
                    approve_taxonomy_proposal(kind, item_id, reg_mod=reg)
                    cleanup_failed = False
                except OSError:
                    cleanup_failed = True
            check('failed proposal cleanup retains committed policy and pending retry evidence: ' + kind,
                  cleanup_failed and load_policy(reg)[collection][item_id] == normalizer(incoming)
                  and pending_race in load_taxonomy_proposals()['proposals'])
            retry_policy, retry_record = approve_taxonomy_proposal(kind, item_id, reg_mod=reg)
            check('approval retry after post-commit cleanup failure is idempotent: ' + kind,
                  retry_policy[collection][item_id] == retry_record['spec'] == normalizer(incoming)
                  and pending_race not in load_taxonomy_proposals()['proposals'])
            deleter(item_id, reg_mod=reg)

        legacy_policy = dict(load_policy(reg), custom_specialties={
            **load_policy(reg)['custom_specialties'],
            'ui-design': dict(label='Legacy Design'),
            'test-suite': dict(label='Legacy Tests'),
            'legacy-kept': dict(label='Legacy Kept', authority_agents=['sol'])})
        with open(os.environ['AGY_ROUTING_CONFIG'], 'w') as stream:
            json.dump(legacy_policy, stream)
        before_legacy_read = tree_fingerprint()
        migrated = load_policy(reg)
        migrated_view = evaluate_routing(budget, reg, now=now, only_roles=['review'])
        migrated_preview = evaluate_routing(budget, reg, now=now, only_roles=['review'],
                                            policy=_merge(migrated, {'mode': 'manual'}))
        check('legacy built-in specialty collisions migrate in memory without modifying disk',
              not ({'ui-design', 'test-suite'} & set(migrated['custom_specialties']))
              and 'legacy-kept' in migrated['custom_specialties']
              and migrated_view['specialty_catalog']['ui-design']['is_custom'] is False
              and migrated_preview['mode'] == 'manual' and tree_fingerprint() == before_legacy_read)
        for sid in ('ui-design', 'test-suite'):
            check('legacy migration still rejects explicit new built-in collisions: ' + sid,
                  proposal_rejected(lambda: save_custom_specialty(sid, dict(label='New Collision'), reg_mod=reg))
                  and proposal_rejected(lambda: propose_taxonomy_item(
                      'specialty', sid, dict(label='New Collision'), reg_mod=reg))
                  and proposal_rejected(lambda: save_policy(
                      {'custom_specialties': {sid: dict(label='New Collision')}}, reg_mod=reg)))
        check('rejected migration-era writes leave legacy disk contents untouched',
              tree_fingerprint() == before_legacy_read)
        migrated_save = save_policy({'mode': 'manual'}, reg_mod=reg)
        check('unrelated policy saves succeed and persist migrated specialty catalog',
              migrated_save == load_policy(reg) and migrated_save['mode'] == 'manual'
              and not ({'ui-design', 'test-suite'} & set(migrated_save['custom_specialties']))
              and migrated_save['custom_specialties']['legacy-kept']['label'] == 'Legacy Kept')
        delete_custom_specialty('legacy-kept', reg_mod=reg)
        save_policy(base, now=now, reg_mod=reg)

        legacy_override_path = os.path.join(td, 'legacy-overrides', 'routing.json')
        os.makedirs(os.path.dirname(legacy_override_path))
        with patch.dict(os.environ, {'AGY_ROUTING_CONFIG': legacy_override_path}):
            with open(legacy_override_path, 'w') as stream:
                json.dump({'role_overrides': {'review': {'specialty': 'ui-qa'}}}, stream)
            before_override_read = tree_fingerprint()
            legacy_override = load_policy(reg)
            legacy_override_view = evaluate_routing(budget, reg, now=now, only_roles=['review'])
            check('exact legacy ui-qa override loads and evaluates without writing policy or creating a lock',
                  legacy_override['role_overrides']['review']['specialty'] == 'ui-design'
                  and legacy_override_view['roles']['review']['selected_specialty'] == 'ui-design'
                  and tree_fingerprint() == before_override_read
                  and not os.path.exists(legacy_override_path + '.lock'))
            saved_override = save_policy({'mode': 'manual'}, now=now, reg_mod=reg)
            check('unrelated save persists the migrated legacy override',
                  saved_override['mode'] == 'manual'
                  and _read_json(legacy_override_path, {}) == saved_override
                  and saved_override['role_overrides']['review']['specialty'] == 'ui-design')
            before_new_legacy_reference = tree_fingerprint()
            check('new ui-qa override patches remain invalid after legacy migration',
                  proposal_rejected(lambda: save_policy(
                      {'role_overrides': {'advisor': {'specialty': 'ui-qa'}}}, reg_mod=reg))
                  and proposal_rejected(lambda: save_policy(
                      {'role_overrides': {'review': {'specialty': 'ui-qa'}}}, reg_mod=reg))
                  and tree_fingerprint() == before_new_legacy_reference)

            multi_legacy = {
                'custom_roles': {'visual-review': role_prop['spec']},
                'custom_specialties': {'other-visual': dict(label='Other Visual')},
                'role_overrides': {
                    'review': dict(specialty='ui-qa', deadline_s=180),
                    'advisor': dict(specialty='ui-qa'),
                    'visual-review': dict(specialty='ui-qa', timeout_s=240),
                    'scout': dict(specialty='backend-systems'),
                    'fast-task': dict(specialty='other-visual')}}
            with open(legacy_override_path, 'w') as stream:
                json.dump(multi_legacy, stream)
            before_multi_read = tree_fingerprint()
            multi_loaded = load_policy(reg)
            multi_view = evaluate_routing(budget, reg, now=now,
                                         only_roles=['review', 'advisor', 'visual-review'])
            check('all built-in and custom role legacy overrides migrate while other specialties and fields survive',
                  all(multi_loaded['role_overrides'][rid]['specialty'] == 'ui-design'
                      and multi_view['roles'][rid]['selected_specialty'] == 'ui-design'
                      for rid in ('review', 'advisor', 'visual-review'))
                  and multi_loaded['role_overrides']['review']['deadline_s'] == 180
                  and multi_loaded['role_overrides']['visual-review']['timeout_s'] == 240
                  and multi_loaded['role_overrides']['scout']['specialty'] == 'backend-systems'
                  and multi_loaded['role_overrides']['fast-task']['specialty'] == 'other-visual'
                  and multi_loaded['custom_specialties'] == multi_legacy['custom_specialties']
                  and tree_fingerprint() == before_multi_read)
            locked_override = save_custom_role('extra-review', role_prop['spec'], now=now, reg_mod=reg)
            check('unrelated locked catalog update persists every migrated override',
                  _read_json(legacy_override_path, {}) == locked_override
                  and 'extra-review' in locked_override['custom_roles']
                  and all(locked_override['role_overrides'][rid]['specialty'] == 'ui-design'
                          for rid in ('review', 'advisor', 'visual-review')))

            explicit_ui_qa = copy.deepcopy(multi_legacy)
            explicit_ui_qa['custom_specialties']['ui-qa'] = dict(
                label='Custom UI QA', requires=['readonly_verified'], authority_agents=['sol'])
            with open(legacy_override_path, 'w') as stream:
                json.dump(explicit_ui_qa, stream)
            before_custom_ui_qa = tree_fingerprint()
            custom_ui_qa = load_policy(reg)
            custom_ui_qa_view = evaluate_routing(budget, reg, now=now, only_roles=['review'])
            check('explicit custom ui-qa definitions and every selecting override remain unchanged on read',
                  custom_ui_qa['custom_specialties'] == explicit_ui_qa['custom_specialties']
                  and all(custom_ui_qa['role_overrides'][rid]['specialty'] == 'ui-qa'
                          for rid in ('review', 'advisor', 'visual-review'))
                  and custom_ui_qa_view['roles']['review']['selected_specialty'] == 'ui-qa'
                  and custom_ui_qa_view['specialty_catalog']['ui-qa']['is_custom'] is True
                  and tree_fingerprint() == before_custom_ui_qa)
            saved_custom_ui_qa = save_policy(
                {'mode': 'manual', 'role_overrides': {'scout': {'specialty': 'ui-qa'}}},
                now=now, reg_mod=reg)
            check('explicit custom ui-qa survives save and authorizes new selecting overrides',
                  _read_json(legacy_override_path, {}) == saved_custom_ui_qa
                  and saved_custom_ui_qa['custom_specialties'] == explicit_ui_qa['custom_specialties']
                  and all(saved_custom_ui_qa['role_overrides'][rid]['specialty'] == 'ui-qa'
                          for rid in ('review', 'advisor', 'visual-review', 'scout')))

            malformed_legacy = [
                [], None,
                {'custom_specialties': [], 'role_overrides': {'review': {'specialty': 'ui-qa'}}},
                {'custom_specialties': None, 'role_overrides': {'review': {'specialty': 'ui-qa'}}},
                {'custom_specialties': {'ui-qa': None},
                 'role_overrides': {'review': {'specialty': 'ui-qa'}}},
                {'role_overrides': []}, {'role_overrides': None},
                {'role_overrides': {'review': []}},
                {'role_overrides': {'review': None}},
                {'role_overrides': {'review': {'specialty': 'ui-qa'}, 'advisor': []}},
            ]
            for index, malformed in enumerate(malformed_legacy):
                with open(legacy_override_path, 'w') as stream:
                    json.dump(malformed, stream)
                recovered_policy = load_policy(reg)
                quarantined = [name for name in os.listdir(os.path.dirname(legacy_override_path))
                               if name.startswith('routing.json.corrupt-')]
                repaired_policy = save_policy({'mode': 'manual'}, reg_mod=reg)
                check('malformed routing containers are quarantined and permit subsequent saves: ' + str(index),
                      recovered_policy['role_overrides'] == _default_policy(_defaults())['role_overrides']
                      and len(quarantined) == index + 1 and repaired_policy['mode'] == 'manual')

            with open(legacy_override_path, 'wb') as stream:
                stream.write(b'{broken-json')
            syntax_recovered = load_policy(reg)
            syntax_quarantine = [os.path.join(os.path.dirname(legacy_override_path), name)
                                 for name in os.listdir(os.path.dirname(legacy_override_path))
                                 if name.startswith('routing.json.corrupt-')]
            quarantined_bytes = []
            for quarantine_path in syntax_quarantine:
                with open(quarantine_path, 'rb') as stream:
                    quarantined_bytes.append(stream.read())
            check('corrupt routing JSON is retained verbatim under a timestamped quarantine and defaults load',
                  b'{broken-json' in quarantined_bytes and not os.path.exists(legacy_override_path)
                  and syntax_recovered['role_overrides'] == _default_policy(_defaults())['role_overrides'])

        collision_path = os.path.join(td, 'collision-routing.json')
        with patch('time.time_ns', return_value=123456789):
            for i in range(3):
                with open(collision_path, 'wb') as stream:
                    stream.write(f'corrupt-{i}'.encode('ascii'))
                _quarantine_routing(collision_path)
        collision_bytes = []
        for suffix in ('', '-1', '-2'):
            with open(collision_path + '.corrupt-123456789' + suffix, 'rb') as stream:
                collision_bytes.append(stream.read())
        check('Windows low-resolution time_ns quarantine collisions retain every original backup',
              collision_bytes == [b'corrupt-0', b'corrupt-1', b'corrupt-2']
              and not os.path.lexists(collision_path))
        if not IS_WINDOWS:
            link_base = collision_path + '.corrupt-987654321'
            os.symlink(os.path.join(td, 'missing-quarantine-target'), link_base)
            with open(collision_path, 'wb') as stream:
                stream.write(b'after-dangling-link')
            with patch('time.time_ns', return_value=987654321):
                _quarantine_routing(collision_path)
            with open(link_base + '-1', 'rb') as stream:
                preserved = stream.read()
            check('quarantine suffix probing respects dangling symlinks with lexists',
                  os.path.islink(link_base) and preserved == b'after-dangling-link')
            os.unlink(link_base)

        invalid_text = [chr(cp) for cp in (*range(32), *range(127, 160), 0xd800, 0xdfff)]
        check('text validator rejects every C0/DEL/C1 character and lone surrogate',
              all(not _text('bad' + value, 64) for value in invalid_text)
              and not _text('\ud800\udc00', 64))
        check('text validator retains UTF-8 multilingual labels and empty optional strings',
              _text('设计 / café / 🚀', 64) and _text('', 64, allow_empty=True) and not _text('', 64))
        before_text_rejections = tree_fingerprint()
        for value in ('\ud800', '\udfff', '\ud800\udc00', '\x00', '\x1f', '\x7f', '\x80', '\x9f'):
            text_spec = dict(role_prop['spec'], description='Bad' + value)
            check('proposal and catalog validation reject unsafe text U+' + f'{ord(value[0]):04X}',
                  proposal_rejected(lambda: propose_taxonomy_item(
                      'specialty', 'unsafe-text', dict(label='Bad' + value), reg_mod=reg))
                  and proposal_rejected(lambda: propose_taxonomy_item(
                      'specialty', 'unsafe-text', pspec, reason='Bad' + value, reg_mod=reg))
                  and proposal_rejected(lambda: propose_taxonomy_item(
                      'role', 'unsafe-role', text_spec, reg_mod=reg))
                  and proposal_rejected(lambda: save_custom_role('unsafe-role', text_spec, reg_mod=reg))
                  and proposal_rejected(lambda: save_custom_specialty(
                      'unsafe-text', dict(label='Bad' + value), reg_mod=reg)))
        for field in ('mode', 'inherit_from'):
            for value in ([], {}):
                malformed_role = dict(role_prop['spec'], **{field: value})
                check('non-string custom role field raises ValueError: ' + field + '/' + type(value).__name__,
                      proposal_rejected(lambda: save_custom_role('bad-role-type', malformed_role, reg_mod=reg))
                      and proposal_rejected(lambda: propose_taxonomy_item(
                          'role', 'bad-role-type', malformed_role, reg_mod=reg))
                      and proposal_rejected(lambda: approve_taxonomy_proposal(
                          'role', 'bad-role-type', spec_override=malformed_role, reg_mod=reg)))
        check('unsafe text and role field rejections leave persisted files untouched',
              tree_fingerprint() == before_text_rejections)

        discovery_rows = ([dict(specialty='elastic-work', label='docker')] * 3
                          + [dict(specialty='too-rare')] * 2
                          + [dict(specialty='INVALID')] * 4
                          + [dict(label='docker deploy')] * 5
                          + [dict(task='csrf auth security')] * 6
                          + [dict(label='README guide')] * 7
                          + [dict(label='latency throughput')] * 4
                          + [dict(specialty='ui-design', label='csv dataset')] * 10)
        before_discovery = tree_fingerprint()
        suggestions = discover_taxonomy_suggestions(discovery_rows, base, registry, prop_empty)
        check('discovery sorts and caps deterministic keyword suggestions at three',
              [(p['id'], p['sample_count']) for p in suggestions] ==
              [('docs-authoring', 7), ('security-audit', 6), ('infra-ops', 5)]
              and suggestions[1]['spec']['requires'] == ['readonly_verified']
              and suggestions[2]['spec']['authority_agents'] is None)
        explicit_suggestions = discover_taxonomy_suggestions(discovery_rows[:9], base, registry, prop_empty)
        check('explicit unregistered specialty requires three valid slug runs and wins over labeled keywords',
              len(explicit_suggestions) == 1 and explicit_suggestions[0]['id'] == 'elastic-work'
              and explicit_suggestions[0]['sample_count'] == 3
              and explicit_suggestions[0]['spec']['label'] == 'Elastic Work'
              and explicit_suggestions[0]['reason'] == 'Observed 3 runs using unregistered specialty "elastic-work"')
        check('discovery is read-only and ignores below-threshold or already-labeled clusters',
              tree_fingerprint() == before_discovery
              and not discover_taxonomy_suggestions([dict(label='docker')] * 4, base, registry, prop_empty)
              and not discover_taxonomy_suggestions([dict(specialty='ui-design', task='docker')] * 5,
                                                    base, registry, prop_empty))
        for sid, text in (('perf-profiling', 'benchmark memory'), ('data-pipeline', 'sqlite migration')):
            check('curated keyword cluster: ' + sid,
                  discover_taxonomy_suggestions([dict(task=text)] * 5, base, registry, prop_empty)[0]['id'] == sid)
        dismiss_taxonomy_proposal('specialty', 'infra-ops', now=now)
        suppressed = load_taxonomy_proposals()
        check('dismissing a read-only cluster suppresses rediscovery',
              all(p['id'] != 'infra-ops' for p in discover_taxonomy_suggestions(
                  discovery_rows, base, registry, suppressed))
              and suppressed['dismissed'] == [dict(kind='specialty', id='infra-ops', dismissed_at=now)])
        explicit_prop = propose_taxonomy_item('specialty', 'infra-ops', dict(label='Infra'),
                                              source='agent', reg_mod=reg)
        check('explicit proposal revives dismissed cluster and pending suppresses discovery',
              load_taxonomy_proposals()['dismissed'] == []
              and all(p['id'] != 'infra-ops' for p in discover_taxonomy_suggestions(
                  discovery_rows, base, registry, load_taxonomy_proposals())))
        dismiss_taxonomy_proposal('specialty', 'infra-ops')
        dismiss_taxonomy_proposal('specialty', 'infra-ops', now=now + 1)
        check('dismissal removes pending and deduplicates its suppression timestamp',
              load_taxonomy_proposals()['proposals'] == []
              and load_taxonomy_proposals()['dismissed'] ==
              [dict(kind='specialty', id='infra-ops', dismissed_at=now + 1)])
        propose_taxonomy_item('specialty', 'infra-ops', dict(label='Infra'), source='cluster', reg_mod=reg)
        check('cluster-source proposal updates retain the explicit dismissal marker',
              load_taxonomy_proposals()['dismissed'] ==
              [dict(kind='specialty', id='infra-ops', dismissed_at=now + 1)])
        dismiss_taxonomy_proposal('specialty', 'infra-ops')
        direct_saved, direct_approved = approve_taxonomy_proposal(
            'specialty', 'infra-ops', spec_override=dict(label='Infra / Deployment Ops'), reg_mod=reg)
        check('direct cluster approval accepts spec_override and clears dismissal',
              direct_saved['custom_specialties']['infra-ops'] == direct_approved['spec']
              and load_taxonomy_proposals() == prop_empty)
        check('solidified custom specialties and roles are excluded from discovery',
              not discover_taxonomy_suggestions([dict(specialty='data-pipeline')] * 5,
                                                load_policy(reg), registry, prop_empty))
        # A separately solidified pending record is hidden, not repaired during GET.
        propose_taxonomy_item('specialty', 'already-saved', dict(label='Already Saved'), reg_mod=reg)
        save_custom_specialty('already-saved', dict(label='Already Saved'), reg_mod=reg)
        before_get = tree_fingerprint()
        taxonomy_view = evaluate_routing(budget, reg, now=now)['taxonomy_proposals']
        check('routing evaluation filters already-solidified pending records without disk writes',
              taxonomy_view == dict(pending=[], suggested=[])
              and tree_fingerprint() == before_get)
        for corrupt in ('{broken', '[]', '{"version":1,"proposals":null,"dismissed":[]}',
                        '{"version":1,"proposals":[null,{}],"dismissed":[null,{}]}'):
            with open(prop_path, 'w') as stream:
                stream.write(corrupt)
            before_corrupt_read = tree_fingerprint()
            check('corrupt proposal store reads safely without repair: ' + corrupt[:25],
                  load_taxonomy_proposals() == prop_empty and tree_fingerprint() == before_corrupt_read)
        valid_cache_record = dict(first_prop, id='valid-cache')
        bad_cache_records = [
            dict(first_prop, id='bad-cache', spec=dict(pspec, label='Bad\ud800')),
            dict(first_prop, id='bad-cache', reason='Bad\udfff'),
            dict(first_prop, id='bad-cache', metadata={'surrogate': '\ud800'}),
            dict(first_prop, id='bad-cache', spec=dict(pspec, label='Bad\x9f')),
            dict(role_prop, id='bad-cache', spec=dict(role_prop['spec'], description='Bad\x80')),
            dict(role_prop, id='bad-cache', spec=dict(role_prop['spec'], mode=[])),
            dict(role_prop, id='bad-cache', spec=dict(role_prop['spec'], inherit_from={})),
        ]
        for index, bad_record in enumerate(bad_cache_records):
            with open(prop_path, 'w') as stream:
                json.dump(dict(version=1, proposals=[valid_cache_record, bad_record],
                               dismissed=[dict(kind='specialty', id='bad-dismissal', dismissed_at=now,
                                               metadata='\ud800')]), stream)
            before_cached_get = tree_fingerprint()
            cache_state = load_taxonomy_proposals()
            cache_view = evaluate_routing(budget, reg, now=now, only_roles=['review'])
            check('malformed cached entry is skipped without breaking routing GET or writing: ' + str(index),
                  cache_state == dict(version=1, proposals=[valid_cache_record], dismissed=[])
                  and cache_view['taxonomy_proposals']['pending'] == [valid_cache_record]
                  and tree_fingerprint() == before_cached_get)
        with open(prop_path, 'wb') as stream:
            stream.write(b'\xff')
        before_invalid_utf8_read = tree_fingerprint()
        check('non-UTF-8 proposal cache reads empty without repairing disk',
              load_taxonomy_proposals() == prop_empty
              and evaluate_routing(budget, reg, now=now, only_roles=['review'])['taxonomy_proposals']['pending'] == []
              and tree_fingerprint() == before_invalid_utf8_read)
        with open(prop_path, 'w') as stream:
            json.dump(dict(version=1, proposals=[dict(first_prop, id=f'pending-{i}') for i in range(50)],
                           dismissed=[dict(kind='specialty', id=f'ignored-{i}', dismissed_at=now) for i in range(100)]), stream)
        propose_taxonomy_item('specialty', 'last-proposal', pspec, reg_mod=reg)
        dismiss_taxonomy_proposal('specialty', 'last-dismissal')
        cap_state = load_taxonomy_proposals()
        check('proposal and dismissal histories retain their newest 50 and 100 entries',
              len(cap_state['proposals']) == 50 and cap_state['proposals'][0]['id'] == 'pending-1'
              and cap_state['proposals'][-1]['id'] == 'last-proposal'
              and len(cap_state['dismissed']) == 100 and cap_state['dismissed'][0]['id'] == 'ignored-1'
              and cap_state['dismissed'][-1]['id'] == 'last-dismissal')
        with open(prop_path, 'w') as stream:
            json.dump(prop_empty, stream)
        for sid in ('data-pipeline', 'infra-ops', 'already-saved'):
            delete_custom_specialty(sid, reg_mod=reg)
        delete_custom_role('data-review', reg_mod=reg)
        save_policy(base, now=now, reg_mod=reg)
        with patch(__name__ + '._sibling', side_effect=lambda filename: budget if filename == 'agent-budget.py' else reg):
            def proposal_cli(*flags):
                with patch('sys.argv', ['agent-routing.py', 'propose', '--json', *flags]), redirect_stdout(io.StringIO()) as out:
                    code = main()
                return code, json.loads(out.getvalue())

            c_create, cli_created = proposal_cli('--kind', 'specialty', '--id', 'cli-spec', '--label',
                                                'CLI Spec', '--requires', 'write', '--authority', 'sol',
                                                '--reason', 'Repeated work', '--sample-count', '3')
            c_list, cli_listed = proposal_cli('--list')
            c_approve, cli_approved = proposal_cli('--approve', 'specialty:cli-spec')
            c_dismiss, cli_dismissed = proposal_cli('--dismiss', 'specialty:cli-spec')
            check('propose CLI JSON create/list/approve/dismiss round-trip uses isolated persistent store',
                  c_create == c_list == c_approve == c_dismiss == 0
                  and cli_listed['pending'] == [cli_created['proposal']]
                  and cli_approved['policy']['custom_specialties']['cli-spec'] ==
                  dict(label='CLI Spec', requires=['write'], authority_agents=['sol'])
                  and cli_dismissed['dismissed']['id'] == 'cli-spec')
            c_role, cli_role = proposal_cli('--kind', 'role', '--id', 'cli-role', '--label', 'CLI Role',
                                            '--mode', 'read-only', '--min-tier', '3', '--deadline', '120',
                                            '--inherit-from', 'review', '--description', 'Targeted review')
            c_role_ok, cli_role_ok = proposal_cli('--approve', 'role:cli-role')
            check('propose CLI role fields solidify with normalized description',
                  c_role == c_role_ok == 0 and cli_role_ok['policy']['custom_roles']['cli-role'] ==
                  cli_role['proposal']['spec'])
            for flags in (('--approve', 'missing-colon'), ('--approve', 'specialty:no-such'),
                          ('--kind', 'specialty'), ('--dismiss', 'unknown:id')):
                code, error = proposal_cli(*flags)
                check('propose CLI returns JSON validation error: ' + ' '.join(flags),
                      code == 2 and error['ok'] is False)
            rows.extend(run(label='docker deploy') for _ in range(5))
            c_suggest, cli_suggest = proposal_cli('--list')
            c_cluster, cli_cluster = proposal_cli('--approve', 'specialty:infra-ops')
            check('propose CLI lists and directly approves auto-discovered cluster',
                  c_suggest == c_cluster == 0 and cli_suggest['suggested'][0]['id'] == 'infra-ops'
                  and 'infra-ops' in cli_cluster['policy']['custom_specialties'])
            rows.clear()
        for sid in ('cli-spec', 'infra-ops'):
            delete_custom_specialty(sid, reg_mod=reg)
        delete_custom_role('cli-role', reg_mod=reg)
        with open(prop_path, 'w') as stream:
            json.dump(prop_empty, stream)
        save_policy(base, now=now, reg_mod=reg)

        _cli_gate_mod = _sibling('fleet-gate.py')
        _cli_gate_cfg = {
            'only_agents': {'agents': ['claude'], 'expires_at': None, 'mode': 'only'},
            'session_only': {'conv-test': {'agents': ['kimi'], 'expires_at': now + 3600, 'mode': 'only'}},
        }

        def _cli_eval_budget(snapshot, **kw):
            rule = _cli_gate_mod.active_gate_rule(_cli_gate_cfg, conv_id=kw.get('conv_id'))
            return dict(pools=snapshot['pools'], gate_rule=rule, gate_pool=rule, stale=False)

        _cli_session_budget = SimpleNamespace(
            get_snapshot=get_snapshot, evaluate_budget=_cli_eval_budget,
            load_runs=load_runs, load_outcomes=lambda: outcomes, load_prices=lambda: prices)
        with patch(__name__ + '._sibling', side_effect=lambda filename: _cli_session_budget if filename == 'agent-budget.py' else reg), \
                patch.dict(os.environ):
            os.environ.pop('ANTIGRAVITY_CONVERSATION_ID', None)

            def _run_cli(argv):
                with patch('sys.argv', ['agent-routing.py'] + argv), redirect_stdout(io.StringIO()) as _out:
                    _rc = main()
                return _rc, json.loads(_out.getvalue())

            _p_base_rc, _p_base = _run_cli(['plan', '--role', 'scout', '--json'])
            _p_root_rc, _p_root = _run_cli(['--conv-id', 'conv-test', 'plan', '--role', 'scout', '--json'])
            _p_sub_rc, _p_sub = _run_cli(['plan', '--role', 'scout', '--conv-id', 'conv-test', '--json'])
            _f_base_rc, _f_base = _run_cli(['fallback', '--failed-pool', 'gpt-pi', '--mode', 'write', '--role', 'project-coding', '--json'])
            _f_root_rc, _f_root = _run_cli(['--conv-id', 'conv-test', 'fallback', '--failed-pool', 'gpt-pi', '--mode', 'write', '--role', 'project-coding', '--json'])
            _f_sub_rc, _f_sub = _run_cli(['fallback', '--failed-pool', 'gpt-pi', '--mode', 'write', '--role', 'project-coding', '--conv-id', 'conv-test', '--json'])
            os.environ['ANTIGRAVITY_CONVERSATION_ID'] = 'other-conv'
            _p_ovr_rc, _p_ovr = _run_cli(['--conv-id', 'conv-test', 'plan', '--role', 'scout', '--json'])
            _f_ovr_rc, _f_ovr = _run_cli(['--conv-id', 'conv-test', 'fallback', '--failed-pool', 'gpt-pi', '--mode', 'write', '--role', 'project-coding', '--json'])
            check('audit P2: root and subcommand --conv-id both apply session-scoped rules to plan and fallback',
                  _p_base_rc == _p_root_rc == _p_sub_rc == _p_ovr_rc == 0
                  and _f_base_rc == _f_root_rc == _f_sub_rc == _f_ovr_rc == 0
                  and _p_base.get('pool') == 'claude'
                  and _p_root.get('pool') == 'kimi' and _p_sub.get('pool') == 'kimi' and _p_ovr.get('pool') == 'kimi'
                  and _f_base.get('pool') == 'claude'
                  and _f_root.get('pool') == 'kimi' and _f_sub.get('pool') == 'kimi' and _f_ovr.get('pool') == 'kimi')

        saved = save_policy({'mode': 'auto', 'role_overrides': {'scout': {'pin': 'k3:high'}}}, now=now, reg_mod=reg)
        check('nested policy merge preserves defaults and stamps changed pin', saved['mode'] == 'auto' and saved['role_overrides']['scout']['pin_set_at'] == now and saved['role_overrides']['review'] == base['role_overrides']['review'] and saved == load_policy(reg))
        check('atomic policy save uses private file, lockfile and parent permissions', (IS_WINDOWS or (os.stat(path).st_mode & 0o777 == 0o600 and os.stat(path + '.lock').st_mode & 0o777 == 0o600 and os.stat(os.path.dirname(path)).st_mode & 0o777 == 0o700)) and set(os.listdir(os.path.dirname(path))) == {'routing.json', 'routing.json.lock'})
        # Stale persisted references after registry churn must still load and be repairable via save_policy.
        with open(path, 'w', encoding='utf-8') as stream:
            json.dump(_merge(base, {'role_overrides': {'scout': {'pin': 'retired:high'}}, 'auto_trial': {'exclude_agents': ['retired', 'grok']}, 'deny_agents': ['retired', 'haiku']}), stream)
        stale_loaded = load_policy(reg)
        repaired = save_policy({'role_overrides': {'scout': {'pin': None}}}, now=now + 30, reg_mod=reg)
        check('stale persisted references load cleanly and are repairable via save_policy', stale_loaded['role_overrides']['scout']['pin'] == 'retired:high' and 'retired' not in stale_loaded['auto_trial']['exclude_agents'] and stale_loaded['deny_agents'] == ['haiku'] and repaired['role_overrides']['scout']['pin'] is None)
        denied_saved = save_policy({'deny_agents': ['haiku', 'sol']}, now=now, reg_mod=reg)
        check('deny_agents round-trips through atomic nested policy updates',
              denied_saved['deny_agents'] == ['haiku', 'sol'] and load_policy(reg) == denied_saved)
        save_policy({'deny_agents': []}, now=now, reg_mod=reg)
        save_policy({'mode': 'auto', 'role_overrides': {'scout': {'pin': 'k3:high'}}}, now=now, reg_mod=reg)
        unchanged = save_policy({'role_overrides': {'scout': {'pin': 'k3:high', 'pin_set_at': 0}}}, now=now + 60, reg_mod=reg)
        changed = save_policy({'role_overrides': {'scout': {'pin': 'haiku:high'}}}, now=now + 120, reg_mod=reg)
        cleared = save_policy({'role_overrides': {'scout': {'pin': None}}}, now=now + 180, reg_mod=reg)
        check('pin age changes only on a new pin; unpin clears it', unchanged['role_overrides']['scout']['pin_set_at'] == now and changed['role_overrides']['scout']['pin_set_at'] == now + 120 and cleared['role_overrides']['scout']['pin_set_at'] is None)
        invalid = [[], {'unknown': 1}, {'version': True}, {'mode': 'bogus'}, {'live_engine': 'ec'},
                   {'blind_spot_review': 1}, {'agent_profiles': {'omp-sol': {'readonly_verified': True}}},
                   {'auto_trial': {'enabled': 1}}, {'auto_trial': {'max_n': True}}, {'auto_trial': {'max_n': -1}},
                   {'auto_trial': {'bonus_usd': float('nan')}}, {'auto_trial': {'bonus_loss': float('inf')}},
                   {'auto_trial': {'roles': ['unknown']}}, {'auto_trial': {'roles': ['scout', 'scout']}},
                   {'auto_trial': {'exclude_agents': ['missing']}}, {'auto_trial': {'other': True}},
                   {'role_overrides': {'missing': {}}}, {'role_overrides': {'review': []}},
                   {'role_overrides': {'review': {'pin': 'haiku:ultra'}}},
                   {'role_overrides': {'review': {'pin': 'missing:high'}}},
                   {'role_overrides': {'review': {'cooldown_fallback': 'k3'}}},
                   {'role_overrides': {'review': {'escalate_to': 'missing'}}},
                   {'role_overrides': {'review': {'pin_set_at': float('nan')}}}]
        before = open(path, 'rb').read()
        rejected = 0
        for patch_value in invalid:
            try:
                save_policy(patch_value, now=now, reg_mod=reg)
            except ValueError:
                rejected += 1
        check('strict policy validation rejects all 23 malformed patches without writes', rejected == len(invalid) == 23 and open(path, 'rb').read() == before)
        denied_invalid = [{'deny_agents': value} for value in
                          (None, 'sol', {}, [None], [True], [[]], [''], [' \t '], ['sol', 'sol'], ['missing'])]
        rejected = 0
        for value in denied_invalid:
            try:
                save_policy(value, now=now, reg_mod=reg)
            except ValueError:
                rejected += 1
        _validate_patch({'deny_agents': ['retired']})  # Loading stale IDs is structurally valid.
        check('deny_agents strictly rejects malformed, duplicate, empty and unknown IDs without writes',
              rejected == len(denied_invalid) and open(path, 'rb').read() == before)
        specialty_invalid = [{'role_overrides': {'review': {field: value}}}
                             for field in ('deadline_s', 'timeout_s')
                             for value in (0, 9.99, 3601, True, '60', float('nan'), float('inf'))]
        specialty_invalid += [{'role_overrides': {'review': {'specialty': value}}}
                              for value in ('missing', [], {}, True)]
        specialty_invalid += [{key: _defaults()[key]} for key in ('timeout_model', 'specialty_catalog', 'specialty_policy')]
        rejected = 0
        for value in specialty_invalid:
            try:
                save_policy(value, now=now, reg_mod=reg)
            except ValueError:
                rejected += 1
        check('specialty names, bounded finite timeout fields and server-owned model config are validated without writes',
              rejected == len(specialty_invalid) and open(path, 'rb').read() == before)
        specialty_saved = save_policy({'role_overrides': {'review': {'specialty': 'frontend-ux', 'deadline_s': 10.0, 'timeout_s': 3600}}}, now=now, reg_mod=reg)
        check('specialty and boundary timeout values round-trip in nested policy patches',
              load_policy(reg) == specialty_saved and specialty_saved['role_overrides']['review']['specialty'] == 'frontend-ux'
              and specialty_saved['role_overrides']['review']['deadline_s'] == 10.0
              and specialty_saved['role_overrides']['review']['timeout_s'] == 3600)
        reset = save_policy({'role_overrides': {'review': {'specialty': None, 'deadline_s': None, 'timeout_s': None}}}, now=now, reg_mod=reg)
        check('null specialty and timeout overrides restore general routing defaults',
              all(reset['role_overrides']['review'][key] is None for key in ('specialty', 'deadline_s', 'timeout_s')))
        valid_economics = ([{'usd_cny_rate': rate} for rate in (None, 1, 6.72, 50.0)]
                           + [{'pool_economics': {}}, {'pool_economics': {'new-pool': {}}}]
                           + [{'pool_economics': {'claude': {field: value}}}
                              for field, values in (
                                  ('billing_mode', (None, 'subscription', 'api_key')),
                                  ('billing_parent', (None, '', 'gpt-pi', '订阅账户', 'a' * 64)),
                                  ('monthly_usd', (None, 0, 20.5, 1e100)),
                                  ('monthly_cap_api_usd', (None, 0.01, 200, 1e100)),
                                  ('resets_per_month', (None, 0.5, 4.33, 60.0))) for value in values])
        check('economics validation accepts optional/null fields, finite money and inclusive numeric bounds',
              all(_validate_patch(value, registry) is None for value in valid_economics))

        def rejects_value_error(action):
            try:
                action()
            except ValueError:
                return True
            return False

        with open(path, 'rb') as stream:
            before_economics = (os.stat(path).st_mtime_ns, stream.read())
        invalid_economics = {
            'exchange rates': [{'usd_cny_rate': value} for value in
                               (True, False, 0.99, 50.01, '7.2', [], {}, float('nan'), float('inf'), -float('inf'), 10 ** 1000)],
            'pool/plan objects and unknown fields': [{'pool_economics': value} for value in
                               (None, [], True, 'pool', {'': {}}, {' \t': {}}, {1: {}}, {'claude': None},
                                {'claude': []}, {'claude': True}, {'claude': 20}, {'claude': {'unknown': 1}})],
            'billing modes': [{'pool_economics': {'claude': {'billing_mode': value}}}
                              for value in ('unknown', '', 1, True, [], {})],
            'billing parents': [{'pool_economics': {'claude': {'billing_parent': value}}}
                                for value in (True, False, 1, [], {}, 'claude', ' ', ' gpt-pi', 'gpt-pi ',
                                              'a' * 65, 'gpt\npi', 'gpt\tpi', 'gpt\x00pi', 'gpt\x7fpi', '\ud800')],
            'monthly prices': [{'pool_economics': {'claude': {'monthly_usd': value}}}
                               for value in (-0.01, True, False, '20', [], {}, float('nan'), float('inf'), -float('inf'), 10 ** 1000)],
            'monthly capacities': [{'pool_economics': {'claude': {'monthly_cap_api_usd': value}}}
                                  for value in (0, -1, True, False, '200', [], {}, float('nan'), float('inf'), -float('inf'), 10 ** 1000)],
            'monthly reset bounds': [{'pool_economics': {'claude': {'resets_per_month': value}}}
                                    for value in (0.49, 60.01, True, False, '4.33', [], {}, float('nan'), float('inf'), -float('inf'))],
        }
        for category, invalid_values in invalid_economics.items():
            check(f'economics validation rejects invalid {category} on save and evaluation',
                  all(rejects_value_error(lambda value=value: save_policy(value, now=now, reg_mod=reg))
                      and rejects_value_error(lambda value=value: evaluate(value)) for value in invalid_values))
        with open(path, 'rb') as stream:
            check('invalid economics patches never change persisted policy bytes or modification time',
                  before_economics == (os.stat(path).st_mtime_ns, stream.read()))
        check('unrepresentable rounded capacities or ratios fail with ValueError instead of non-finite JSON',
              all(rejects_value_error(lambda fields=fields: evaluate(_merge(plan_policy, {
                  'pool_economics': {'claude': fields}}))) for fields in (
                      {'monthly_cap_api_usd': 0.000001},
                      {'monthly_cap_api_usd': 1e308, 'resets_per_month': 60},
                      {'monthly_usd': 5e-324},
                      {'monthly_usd': 1e308, 'monthly_cap_api_usd': 0.01})))
        invalid_billing_graphs = {
            'cycle': {'codex': {'billing_parent': 'gpt-pi'}, 'gpt-pi': {'billing_parent': 'codex'}},
            'long cycle': {pool: {'billing_parent': parent} for pool, parent in
                           (('codex', 'gpt-pi'), ('gpt-pi', 'kimi'), ('kimi', 'codex'))},
            '2-hop chain': {'codex': {'billing_parent': 'agy-3p'}},
            'default child chain': {'agy': {'billing_parent': 'claude'}},
            'explicit pi-ultra chain': {'agy': {'billing_parent': 'claude'}, 'agy-3p': {'billing_parent': ''},
                                        'pi-ultra': {'billing_parent': 'agy'}},
            'explicit google-ai-ultra chain': {'agy': {'billing_parent': 'claude'}, 'agy-3p': {'billing_parent': ''},
                                               'google-ai-ultra': {'billing_parent': 'agy'}},
        }
        for graph_name, graph in invalid_billing_graphs.items():
            try:
                _validate_patch({'pool_economics': graph})
                message = ''
            except ValueError as exc:
                message = str(exc)
            check(f'validation rejects {graph_name} with a clear billing graph error',
                  'billing_parent' in message and ('cycle' if 'cycle' in graph_name else '2-hop chain') in message
                  and rejects_value_error(lambda: save_policy({'pool_economics': graph}, now=now, reg_mod=reg)))
        visible_detached = {'agy-3p': {'billing_parent': ''}}
        reparent_econ = dict(visible_detached, agy={'billing_parent': 'claude'})
        billing_registry = dict(registry, agents=dict(registry['agents'], **{
            pool: {'pool': pool} for pool in ('agy', 'agy-3p', 'pi-ultra')}))
        legacy_registry = dict(billing_registry, agents=dict(billing_registry['agents'], **{
            'legacy-ultra': {'pool': 'google-ai-ultra'}}))
        check('detaching only visible agy children permits reparenting when the legacy alias is absent',
              'google-ai-ultra' not in reparent_econ
              and _validate_patch({'pool_economics': reparent_econ}) is None
              and _validate_patch({'pool_economics': reparent_econ}, billing_registry) is None
              and _validate_patch({'pool_economics': {'codex': {'billing_parent': 'pi-ultra'}}}, {'agents': {}}) is None
              and rejects_value_error(lambda: _validate_patch({'pool_economics': {'agy': {'billing_parent': 'claude'}}}, {'agents': {}})))
        check('an explicitly bundled legacy google-ai-ultra child blocks reparenting until explicitly detached',
              _validate_patch({'pool_economics': reparent_econ}, legacy_registry) is None
              and rejects_value_error(lambda: _validate_patch(
                  {'pool_economics': dict(reparent_econ, **{
                      'google-ai-ultra': {'billing_parent': 'agy'}})}, legacy_registry))
              and _validate_patch({'pool_economics': dict(reparent_econ, **{
                  'google-ai-ultra': {'billing_parent': ''}})}, legacy_registry) is None)
        check('an explicit legacy google-ai-ultra parent is honored even without a registered legacy agent',
              all(_validate_patch({'pool_economics': reparent_econ}, reg_value,
                                  context={'pool_economics': {'google-ai-ultra': {}}}) is None
                  and rejects_value_error(lambda reg_value=reg_value: _validate_patch(
                      {'pool_economics': reparent_econ}, reg_value,
                      context={'pool_economics': {'google-ai-ultra': {'billing_parent': 'agy'}}}))
                  and _validate_patch({'pool_economics': dict(reparent_econ, **{
                      'google-ai-ultra': {'billing_parent': ''}})}, reg_value,
                      context={'pool_economics': {'google-ai-ultra': {'billing_parent': 'agy'}}}) is None
                  for reg_value in (None, billing_registry)))
        with patch.dict(os.environ, {'AGY_ROUTING_CONFIG': os.path.join(td, 'billing-activation-routing.json')}), \
                patch.object(reg, 'load_registry', return_value=billing_registry):
            save_policy({'pool_economics': visible_detached}, now=now, reg_mod=reg)
            saved_reparent = save_policy({'pool_economics': {'agy': {'billing_parent': 'claude'}}}, now=now, reg_mod=reg)
            check('saved visible-child unbundling permits agy reparenting without an invisible alias plan',
                  saved_reparent['pool_economics'] == reparent_econ
                  and load_policy(reg) == saved_reparent)
            with patch.object(reg, 'load_registry', return_value=legacy_registry):
                save_policy({'pool_economics': {'agy': {'billing_parent': None}}}, now=now, reg_mod=reg)
                check('explicitly bundled legacy aliases block saved parent graphs until the legacy child is detached',
                      save_policy({'pool_economics': {'google-ai-ultra': {'billing_parent': 'agy'}}},
                                  now=now, reg_mod=reg)['pool_economics']['google-ai-ultra']['billing_parent'] == 'agy'
                      and rejects_value_error(lambda: save_policy({'pool_economics': {'agy': {'billing_parent': 'claude'}}},
                                                                now=now, reg_mod=reg))
                      and save_policy({'pool_economics': {'google-ai-ultra': {'billing_parent': ''},
                                                         'agy': {'billing_parent': 'claude'}}},
                                      now=now, reg_mod=reg)['pool_economics']['agy']['billing_parent'] == 'claude')
        for standalone in ({'monthly_usd': 20}, {'billing_mode': 'api_key'}):
            check(f'explicit parents conflict with standalone pricing across partial merges: {next(iter(standalone))}',
                  rejects_value_error(lambda: _validate_patch({'pool_economics': {'codex': dict(
                      standalone, billing_parent='gpt-pi')}}))
                  and rejects_value_error(lambda: _validate_patch(
                      {'pool_economics': {'codex': {'billing_parent': 'gpt-pi'}}},
                      context={'pool_economics': {'codex': standalone}}))
                  and rejects_value_error(lambda: _validate_patch({'pool_economics': {'codex': standalone}},
                      context={'pool_economics': {'codex': {'billing_parent': 'gpt-pi'}}})))
        check('billing graph validation uses saved parents and permits clearing a fee while bundling',
              rejects_value_error(lambda: _validate_patch({'pool_economics': {'gpt-pi': {'billing_parent': 'kimi'}}},
                  context={'pool_economics': {'codex': {'billing_parent': 'gpt-pi'}}}))
              and _validate_patch({'pool_economics': {'codex': {'billing_parent': 'gpt-pi', 'monthly_usd': None}}},
                  context={'pool_economics': {'codex': {'monthly_usd': 20}}}) is None)
        original_plan = copy.deepcopy(plan_policy)
        merged_plan = _merge(plan_policy, {'pool_economics': {'claude': {'monthly_usd': 25, 'billing_mode': None}}})
        check('economics deep merge preserves other pools/fields, accepts null resets and never mutates inputs',
              merged_plan['pool_economics']['future-plan'] == plan_policy['pool_economics']['future-plan']
              and merged_plan['pool_economics']['claude'] == dict(plan_policy['pool_economics']['claude'], monthly_usd=25, billing_mode=None)
              and plan_policy == original_plan)
        saved_economics = save_policy(economics_patch, now=now, reg_mod=reg)
        check('economics and exchange rate persist and reload with the rest of the policy',
              saved_economics == load_policy(reg) and saved_economics['usd_cny_rate'] == 7.8
              and saved_economics['pool_economics'] == economics_patch['pool_economics'])
        partial_economics = save_policy({'pool_economics': {'claude': {'monthly_usd': 25}}}, now=now, reg_mod=reg)
        check('saved per-pool patches retain sibling pools and omitted capacity fields',
              load_policy(reg) == partial_economics and partial_economics['usd_cny_rate'] == 7.8
              and partial_economics['pool_economics']['claude'] == {'monthly_usd': 25, 'monthly_cap_api_usd': 200}
              and partial_economics['pool_economics']['future-plan'] == saved_economics['pool_economics']['future-plan'])
        cleared_fields = dict.fromkeys(('billing_mode', 'monthly_usd', 'monthly_cap_api_usd', 'resets_per_month'))
        reset_economics = save_policy({'pool_economics': {'claude': cleared_fields}}, now=now, reg_mod=reg)
        loaded_economics = evaluate_routing(budget, reg, now=now)
        check('individual null economics resets persist, inherit billing/default resets and restore quota fallback',
              load_policy(reg) == reset_economics and reset_economics['pool_economics']['claude'] == cleared_fields
              and reset_economics['pool_economics']['future-plan'] == saved_economics['pool_economics']['future-plan']
              and loaded_economics['economics']['pools']['claude']['billing_mode'] == 'subscription'
              and loaded_economics['economics']['pools']['claude']['resets_per_month'] == 4.33
              and not loaded_economics['economics']['pools']['claude']['priced']
              and candidate(loaded_economics, 'scout', 'haiku:high')['pricing_source'] == 'quota_fallback')
        # Verify the actual legacy budget integration with stale/missing cache and
        # expired overrides/focus. All cleanup/collectors must remain uncalled.
        os.makedirs(os.environ['AGY_BUDGET_DIR'])
        for filename, value in (('snapshot.json', {'collected_at': now - 1200, 'pools': {}}),
                                ('overrides.json', {'kimi': {'cooldown_until': now - 1}})):
            with open(os.path.join(os.environ['AGY_BUDGET_DIR'], filename), 'w') as stream:
                json.dump(value, stream)
        with open(os.environ['AGY_FLEET_CONFIG'], 'w') as stream:
            json.dump({'only_agents': {'agents': ['kimi'], 'expires_at': now - 1}}, stream)
        tracked = [os.path.join(os.environ['AGY_BUDGET_DIR'], name) for name in ('snapshot.json', 'overrides.json')] + [os.environ['AGY_FLEET_CONFIG']]
        fingerprints = [(os.stat(p).st_mtime_ns, open(p, 'rb').read()) for p in tracked]
        with patch.object(real_budget, 'collect_live_snapshot', side_effect=AssertionError('collector forbidden')) as collect, \
                patch.object(real_budget, 'get_snapshot', side_effect=AssertionError('legacy refresh API forbidden')):
            legacy = evaluate_routing(real_budget, reg, policy=base, now=now)
            os.unlink(tracked[0])
            missing = evaluate_routing(real_budget, reg, policy=base, now=now)
        check('legacy stale/missing caches never collect or invent a collection timestamp', not collect.called and legacy['budget']['stale'] and missing['budget']['collected_at'] is None and not os.path.exists(tracked[0]))
        check('read-only legacy evaluation leaves expired focus/overrides untouched', fingerprints[1:] == [(os.stat(p).st_mtime_ns, open(p, 'rb').read()) for p in tracked[1:]] and legacy['budget']['focus_pool'] is None)
        with open(os.environ['AGY_FLEET_CONFIG'], 'w') as stream:
            json.dump({
                'only_agents': {'agents': ['claude'], 'expires_at': now + 3600, 'mode': 'exclude'},
                'session_only': {'legacy-exclude': {
                    'agents': ['kimi'], 'expires_at': now + 3600, 'mode': 'exclude'}},
            }, stream)
        _readonly_gate_before = open(os.environ['AGY_FLEET_CONFIG'], 'rb').read()
        with patch.object(real_budget, 'collect_live_snapshot', side_effect=AssertionError('collector forbidden')), \
                patch.object(real_budget, 'get_snapshot', side_effect=AssertionError('legacy refresh API forbidden')):
            _legacy_global_exclude = evaluate_routing(real_budget, reg, policy=base, now=now)
            _legacy_session_exclude = evaluate_routing(
                real_budget, reg, policy=base, now=now, conv_id='legacy-exclude')
        check('legacy read-only budget sanitizes active global/session exclude rules without writing config',
              _legacy_global_exclude['budget']['focus_rule']['scope'] == 'global'
              and _legacy_global_exclude['budget']['focus_rule']['mode'] == 'exclude'
              and _legacy_global_exclude['budget']['focus_pool'] is None
              and _legacy_session_exclude['budget']['focus_rule']['scope'] == 'session'
              and _legacy_session_exclude['budget']['focus_rule']['agents'] == ['kimi']
              and open(os.environ['AGY_FLEET_CONFIG'], 'rb').read() == _readonly_gate_before)
        with open(os.environ['AGY_FLEET_CONFIG'], 'w') as stream:
            json.dump({'only_agents': {'agents': ['kimi'], 'expires_at': now - 1}}, stream)
        before_real_plan = tree_fingerprint()
        with patch.object(real_budget, 'collect_live_snapshot', side_effect=AssertionError('plan collector forbidden')), \
                patch.object(real_budget, 'get_snapshot', side_effect=AssertionError('plan refresh forbidden')):
            real_plan = plan_for_role(real_budget, reg, 'research', now=now)
        check('real legacy budget planning with missing cache leaves ledger, policy, focus and snapshots byte/mtime-identical',
              real_plan['role'] == 'scout' and tree_fingerprint() == before_real_plan)
        # T128 P1 #3: the legacy adapter must retain elapsed raw cooldown evidence.
        p1_raw = {'kimi': {'cooldown_until': now - 1}}
        p1_snap = {'collected_at': now, 'pools': {'kimi': {
            'pool': 'kimi', 'conf': 'high', 'fetched_at': now - 30,
            'weekly_rem_pct': 80.0, 'weekly_resets_at': now + 24 * 3600,
            'window_5h_rem_pct': 90.0, 'window_5h_resets_at': now + 3600}}}
        real_budget._atomic_write_json(real_budget._snapshot_path(), p1_snap)
        real_budget._atomic_write_json(real_budget._overrides_path(), p1_raw)
        p1_before = tree_fingerprint()
        with patch.object(real_budget, 'collect_live_snapshot', side_effect=AssertionError('P1 collector forbidden')) as collect, \
                patch.object(real_budget, 'get_snapshot', side_effect=AssertionError('P1 legacy refresh forbidden')) as refresh:
            p1_pending = evaluate_routing(real_budget, reg, policy=base, now=now)
            p1_kimi_gated = [c for c in p1_pending['roles']['scout']['gated_out'] if c['pool'] == 'kimi']
            check('T128 P1 #3: legacy routing gates elapsed unconfirmed cooldown instead of recommending pending pool',
                  real_budget.pool_refresh_pending('kimi', p1_snap['pools']['kimi'], p1_raw, now=now)
                  and any(c['pair_id'] == 'k3:high' and c['reason'] == 'cooldown' for c in p1_kimi_gated)
                  and all(c['pool'] != 'kimi' for role in p1_pending['roles'].values() for c in role['candidates'])
                  and all(role['winner'].get('pool') != 'kimi' for role in p1_pending['roles'].values())
                  and not collect.called and not refresh.called and tree_fingerprint() == p1_before)
            # Equality at the cooldown deadline confirms recovery, even with raw override retained.
            p1_snap['pools']['kimi']['fetched_at'] = now - 1
            real_budget._atomic_write_json(real_budget._snapshot_path(), p1_snap)
            p1_before = tree_fingerprint()
            p1_recovered = evaluate_routing(real_budget, reg, policy=base, now=now)
            check('T128 P1 #3: legacy routing admits pool after snapshot confirms cooldown recovery',
                  candidate(p1_recovered, 'scout', 'k3:high')['pool_state'] == 'EXPIRING_SURPLUS'
                  and not any(c['reason'] == 'cooldown' for c in p1_recovered['roles']['scout']['gated_out'] if c['pool'] == 'kimi')
                  and not collect.called and not refresh.called and tree_fingerprint() == p1_before)
        # --- agent_profiles: user-editable baselines, previews, earned authority, explore non-starvation ---
        _ap_cfg = os.environ['AGY_ROUTING_CONFIG']
        _ap_saved = open(_ap_cfg, 'rb').read() if os.path.exists(_ap_cfg) else None
        _ap_registry_file = os.environ['AGY_AGENTS_REGISTRY']
        _ap_registry_saved = open(_ap_registry_file, 'rb').read()
        _ap_defaults_before = copy.deepcopy(_defaults()['agent_profiles'])
        _ap_outcome_ids = []

        def _ap_rejects(patch):
            try:
                save_policy(patch, now=now, reg_mod=reg)
            except ValueError:
                return True
            return False

        try:
            check('agent_profiles is a policy key and the default policy has no user overrides',
                  'agent_profiles' in POLICY_KEYS and base['agent_profiles'] == {}
                  and _default_policy(_defaults())['agent_profiles'] == {})
            check('BASELINE_PRESETS matches the 4 role-first tiles and legacy _preset_roles stays 3/3/5 roles',
                  BASELINE_PRESETS == {
                      'light': {'preset_tier': 1, 'roles': {'scout': 1, 'fast-task': 1}},
                      'worker': {'preset_tier': 2, 'roles': {'scout': 2, 'fast-task': 2, 'project-coding': 2}},
                      'senior': {'preset_tier': 3, 'roles': {'scout': 3, 'fast-task': 3, 'project-coding': 3,
                                                            'review': 3, 'advisor': 3}},
                      'reviewer': {'preset_tier': 4, 'roles': {'review': 4, 'advisor': 4}},
                  }
                  and _preset_roles(1) == {'scout': 1, 'fast-task': 1, 'project-coding': 1}
                  and set(_preset_roles(4)) == {'scout', 'fast-task', 'project-coding', 'review', 'advisor'}
                  and BASELINE_PRESETS['reviewer']['roles'] != _preset_roles(4)
                  and BASELINE_PRESETS['light']['roles'] != _preset_roles(1))
            saved_ap = save_policy({'agent_profiles': {
                'newcomer': {}, 'tier-three': {'baseline_mode': 'preset', 'preset_tier': 3},
                'hand-tuned': {'baseline_mode': 'custom', 'roles': {'scout': 1, 'project-coding': 4},
                               'specialty_authorities': ['backend-systems', 'backend-systems']}}},
                now=now, reg_mod=reg)['agent_profiles']
            check('agent_profiles save normalizes auto/preset/custom entries',
                  saved_ap == {'newcomer': {'baseline_mode': 'auto', 'preset_tier': None},
                               'tier-three': {'baseline_mode': 'preset', 'preset_tier': 3},
                               'hand-tuned': {'baseline_mode': 'custom', 'preset_tier': None,
                                              'roles': {'project-coding': 4, 'scout': 1},
                                              'specialty_authorities': ['backend-systems']}}
                  and load_policy(reg)['agent_profiles'] == saved_ap)
            replaced = save_policy({'agent_profiles': {'hand-tuned': {'baseline_mode': 'custom',
                                                                      'roles': {'scout': 2}}}},
                                   now=now, reg_mod=reg)['agent_profiles']
            check('agent_profiles entries replace per agent instead of deep-merging',
                  replaced['hand-tuned'] == {'baseline_mode': 'custom', 'preset_tier': None, 'roles': {'scout': 2}}
                  and set(replaced) == {'newcomer', 'tier-three', 'hand-tuned'})
            before_bad = load_policy(reg)
            check('agent_profiles rejects bad modes, tiers, roles, specialties, ids and shapes',
                  all(_ap_rejects({'agent_profiles': bad}) for bad in (
                      [], {'x': 'auto'}, {'x': {'baseline_mode': 'turbo'}}, {'x': {'extra': 1}},
                      {'x': {'baseline_mode': 'preset'}}, {'x': {'baseline_mode': 'preset', 'preset_tier': 5}},
                      {'x': {'baseline_mode': 'preset', 'preset_tier': 0}},
                      {'x': {'baseline_mode': 'preset', 'preset_tier': True}},
                      {'x': {'baseline_mode': 'preset', 'preset_tier': 2.0}},
                      {'x': {'roles': {'no-such-role': 2}}}, {'x': {'roles': {'scout': 5}}},
                      {'x': {'roles': {'scout': True}}}, {'x': {'roles': {'scout': 2.5}}},
                      {'x': {'roles': ['scout']}}, {'x': {'specialty_authorities': ['no-such-specialty']}},
                      {'x': {'specialty_authorities': 'backend-systems'}},
                      {'../x': {}}, {'': {}}, {'a' * 65: {}}, {'bad id': {}}, {1: {}}))
                  and load_policy(reg) == before_bad)
            check('agent_profiles accepts custom roles and specialties once they exist',
                  _ap_rejects({'agent_profiles': {'x': {'roles': {'ap-role': 3}}}})
                  and not save_custom_role('ap-role', dict(label='AP', mode='write', min_tier=2, deadline_s=120,
                                                           inherit_from='project-coding'), now=now, reg_mod=reg) is None
                  and not _ap_rejects({'agent_profiles': {'x': {'roles': {'ap-role': 3}}}}))
            check('deleting a custom role prunes it from agent_profiles',
                  delete_custom_role('ap-role', now=now, reg_mod=reg)['agent_profiles']['x']['roles'] == {})
            cleared = save_policy({'agent_profiles': {'x': None, 'tier-three': None, 'ghost': None}},
                                  now=now, reg_mod=reg)['agent_profiles']
            check('agent_profiles null entry deletes only that override',
                  set(cleared) == {'newcomer', 'hand-tuned'} and set(load_policy(reg)['agent_profiles']) == set(cleared))
            save_policy({'agent_profiles': {aid: None for aid in cleared}}, now=now, reg_mod=reg)
            check('agent_profiles can be fully cleared and curated defaults are never mutated',
                  load_policy(reg)['agent_profiles'] == {} and _defaults()['agent_profiles'] == _ap_defaults_before)

            check('incoming agent_profiles rejects empty custom roles and explicit empty roles maps',
                  all(_ap_rejects({'agent_profiles': {'empty-rej': spec}}) for spec in (
                      {'baseline_mode': 'custom'},
                      {'baseline_mode': 'custom', 'roles': {}},
                      {'baseline_mode': 'custom', 'roles': None},
                      {'baseline_mode': 'preset', 'preset_tier': 4, 'roles': {}},
                      {'baseline_mode': 'auto', 'roles': {}},
                  )) and load_policy(reg)['agent_profiles'] == {})
            for _norm_bad in ({'baseline_mode': 'custom'}, {'baseline_mode': 'custom', 'roles': {}},
                              {'baseline_mode': 'preset', 'preset_tier': 4, 'roles': {}}):
                try:
                    normalize_agent_profile(_norm_bad)
                    _norm_raised = False
                except ValueError:
                    _norm_raised = True
                check('normalize_agent_profile rejects empty roles: ' + str(_norm_bad), _norm_raised)
            save_custom_role('sole-prune-role', dict(label='Sole', mode='write', min_tier=2,
                                                     deadline_s=120, inherit_from='project-coding'),
                             now=now, reg_mod=reg)
            save_policy({'agent_profiles': {
                'haiku': {'baseline_mode': 'preset', 'preset_tier': 4, 'roles': {'sole-prune-role': 4}},
                'newcomer': {'baseline_mode': 'custom', 'roles': {'sole-prune-role': 3}},
            }}, now=now, reg_mod=reg)
            pruned_policy = delete_custom_role('sole-prune-role', now=now, reg_mod=reg)
            loaded_pruned = load_policy(reg)['agent_profiles']
            haiku_empty = {'baseline_mode': 'preset', 'preset_tier': 4, 'roles': {}}
            custom_empty = {'baseline_mode': 'custom', 'roles': {}}
            pv_pruned = agent_baseline_preview('haiku', reg_mod=reg, registry=registry,
                                               policy={'agent_profiles': {'haiku': haiku_empty}})
            check('post-prune empty roles {} survive storage and grant zero review/advisor/T2 roles',
                  pruned_policy['agent_profiles']['haiku']['roles'] == {}
                  and loaded_pruned.get('haiku', {}).get('roles') == {}
                  and loaded_pruned.get('newcomer', {}).get('roles') == {}
                  and _apply_agent_profile_override(None, haiku_empty)['roles'] == {}
                  and _apply_agent_profile_override(None, custom_empty)['roles'] == {}
                  and pv_pruned['roles'] == {} and pv_pruned['prior_s0_by_role'] == {}
                  and 'review' not in pv_pruned['roles'] and 'advisor' not in pv_pruned['roles'])
            save_policy({'agent_profiles': {'haiku': None, 'newcomer': None}}, now=now, reg_mod=reg)
            check('empty-role prune cleanup leaves stored overrides empty', load_policy(reg)['agent_profiles'] == {})

            fx = dict(registry)
            fx['agents'] = dict(registry['agents'], **{
                'haiku-copy': dict(registry['agents']['haiku'], model=registry['agents']['haiku']['model']),
                'sol-copy': dict(registry['agents']['sol'], model=registry['agents']['sol']['model']),
                'newcomer': dict(route='pi', pool='gpt-pi', thinking_levels=['low', 'high'],
                                 default_thinking='high', model='mystery-x1')})
            _preview = lambda aid, ap=None: agent_baseline_preview(  # noqa: E731
                aid, reg_mod=reg, registry=fx, policy={'agent_profiles': ap or {}})
            tier_preview = {t: _preview('newcomer', {'newcomer': {'baseline_mode': 'preset', 'preset_tier': t}})
                            for t in (1, 2, 3, 4)}
            check('preview: user preset tiers give exact Prior S0 68/76/83/88',
                  all(pv['source'] == 'user' and pv['baseline_mode'] == 'preset' and pv['preset_tier'] == t
                      and pv['has_user_override'] for t, pv in tier_preview.items())
                  and [tier_preview[t]['prior_s0_by_role']['project-coding'] for t in (1, 2, 3, 4)]
                  == [68.0, 76.0, 83.0, 88.0]
                  and set(tier_preview[1]['roles']) == set(tier_preview[2]['roles']) == {'scout', 'fast-task', 'project-coding'}
                  and set(tier_preview[3]['roles']) == set(tier_preview[4]['roles']) == {
                      'scout', 'fast-task', 'project-coding', 'review', 'advisor'}
                  and tier_preview[4]['prior_s0_by_role']['review'] == 88.0)
            explicit_preview = _preview('newcomer', {'newcomer': {'baseline_mode': 'preset', 'preset_tier': 4,
                                                                  'roles': {'review': 3}}})
            custom_preview = _preview('newcomer', {'newcomer': {'baseline_mode': 'custom', 'roles': {'scout': 1, 'review': 4},
                                                                'specialty_authorities': ['frontend-ux']}})
            check('preview: explicit roles are honored for preset and custom baselines',
                  explicit_preview['roles'] == {'review': 3} and explicit_preview['prior_s0_by_role'] == {'review': 83.0}
                  and custom_preview['source'] == 'user' and custom_preview['baseline_mode'] == 'custom'
                  and custom_preview['roles'] == {'scout': 1, 'review': 4}
                  and custom_preview['prior_s0_by_role'] == {'scout': 68.0, 'review': 88.0}
                  and custom_preview['specialty_authorities'] == ['frontend-ux'])
            auto_preview = _preview('newcomer', {'newcomer': {}})
            check('preview: user_auto is the neutral T2 76% baseline',
                  auto_preview['source'] == 'user_auto' and auto_preview['baseline_mode'] == 'auto'
                  and auto_preview['preset_tier'] is None and auto_preview['has_user_override']
                  and auto_preview['roles'] == AUTO_BASELINE_ROLES
                  and set(auto_preview['prior_s0_by_role'].values()) == {76.0}
                  and auto_preview['specialty_authorities'] == []
                  and auto_preview['base_source'] == 'fallback'
                  and auto_preview['base_roles'] == AUTO_BASELINE_ROLES)
            donor_auto = _preview('sol-copy', {'sol-copy': {'baseline_mode': 'auto'}})
            curated_auto = _preview('haiku', {'haiku': {'baseline_mode': 'auto'}})
            donor_auto_roles = dict(_ap_defaults_before['sol']['roles'])
            check('preview: auto preserves curated/donor roles while fallback auto keeps neutral T2',
                  donor_auto['roles'] == donor_auto_roles == {'project-coding': 4, 'review': 3, 'advisor': 4}
                  and donor_auto['source'] == 'user_auto' and donor_auto['has_user_override']
                  and donor_auto['base_source'] == 'donor' and donor_auto['base_roles'] == donor_auto_roles
                  and donor_auto['prior_s0_by_role'] == {'project-coding': 88.0, 'review': 83.0, 'advisor': 88.0}
                  and curated_auto['roles'] == _ap_defaults_before['haiku']['roles']
                  and curated_auto['base_source'] == 'curated'
                  and curated_auto['base_roles'] == _ap_defaults_before['haiku']['roles']
                  and effective_agent_profiles(reg, registry=fx, policy={'agent_profiles': {
                      'sol-copy': {'baseline_mode': 'auto'}}})['sol-copy']['_baseline_source'] == 'user_auto')
            check('_apply_agent_profile_override base_source controls auto role inheritance and never mutates base',
                  _apply_agent_profile_override({'roles': {'review': 4}}, {'baseline_mode': 'auto'},
                                                base_source='donor')['roles'] == {'review': 4}
                  and _apply_agent_profile_override({'roles': {'review': 4}}, {'baseline_mode': 'auto'},
                                                    base_source='fallback')['roles'] == AUTO_BASELINE_ROLES
                  and _apply_agent_profile_override({'roles': {}}, {'baseline_mode': 'auto'},
                                                    base_source='curated')['roles'] == AUTO_BASELINE_ROLES
                  and _apply_agent_profile_override({'roles': {'advisor': 3}}, {'baseline_mode': 'auto'})['roles'] == {'advisor': 3}
                  and _resolve_agent_profile('unknown-x', {'model': 'nobody/unknown-x'}, {}, {}, 'pi', {})['roles'] == AUTO_BASELINE_ROLES)
            curated_preview, donor_preview = _preview('haiku'), _preview('haiku-copy')
            fallback_preview, unregistered_preview = _preview('newcomer'), _preview('not-registered')
            check('preview: curated, donor and fallback sources report honest baselines',
                  curated_preview['source'] == 'curated' and curated_preview['baseline_mode'] == 'curated'
                  and not curated_preview['has_user_override']
                  and curated_preview['base_source'] == 'curated'
                  and curated_preview['base_roles'] == _ap_defaults_before['haiku']['roles']
                  and curated_preview['roles'] == _ap_defaults_before['haiku']['roles']
                  and curated_preview['prior_s0_by_role'] == {
                      rid: round(TIER_PRIORS[t] * 100.0, 1) for rid, t in _ap_defaults_before['haiku']['roles'].items()}
                  and donor_preview['source'] == 'donor' and donor_preview['roles'] == curated_preview['roles']
                  and donor_preview['base_source'] == 'donor' and donor_preview['base_roles'] == curated_preview['roles']
                  and donor_preview['specialty_authorities'] == curated_preview['specialty_authorities']
                  and fallback_preview['source'] == unregistered_preview['source'] == 'fallback'
                  and fallback_preview['base_source'] == 'fallback'
                  and fallback_preview['roles'] == fallback_preview['base_roles'] == AUTO_BASELINE_ROLES
                  and fallback_preview['baseline_mode'] == 'auto' and not fallback_preview['has_user_override']
                  and set(fallback_preview['prior_s0_by_role'].values()) == {76.0})
            user_over_curated = _preview('haiku', {'haiku': {'baseline_mode': 'preset', 'preset_tier': 1}})
            bulk = all_agent_baselines(reg, registry=fx, policy={'agent_profiles': {
                'newcomer': {}, 'proposed-only': {'baseline_mode': 'preset', 'preset_tier': 4}}})
            check('preview: overrides replace curated roles; bulk preview matches single previews and is JSON-safe',
                  user_over_curated['source'] == 'user' and set(user_over_curated['prior_s0_by_role'].values()) == {68.0}
                  and bulk['newcomer'] == auto_preview and bulk['haiku'] == curated_preview
                  and bulk['proposed-only']['source'] == 'user' and set(fx['agents']) <= set(bulk)
                  and json.loads(json.dumps(bulk, allow_nan=False)) == bulk
                  and _defaults()['agent_profiles'] == _ap_defaults_before)
            check('effective_agent_profiles layers overrides without touching curated defaults',
                  effective_agent_profiles(reg, registry=fx, policy={'agent_profiles': {
                      'haiku': {'baseline_mode': 'preset', 'preset_tier': 4}}})['haiku']['_profile_source'] == 'user'
                  and '_profile_source' not in effective_agent_profiles(reg, registry=fx, policy={})['haiku']
                  and _defaults()['agent_profiles'] == _ap_defaults_before)

            with open(_ap_registry_file, 'w') as stream:
                json.dump(fx, stream)
            ap_policy = _merge(base, {'agent_profiles': {
                'newcomer': {}, 'haiku': {'baseline_mode': 'preset', 'preset_tier': 4}}})
            ap_result = evaluate(ap_policy, only_roles=['scout', 'advisor'])
            ap_newcomer, ap_haiku = candidate(ap_result, 'scout', 'newcomer:high'), candidate(ap_result, 'scout', 'haiku:high')
            check('routing resolves user baselines: auto is neutral T2, preset overrides curated tier',
                  ap_newcomer['tier'] == 2 and ap_newcomer['baseline_source'] == 'user_auto'
                  and ap_haiku['tier'] == 4 and ap_haiku['baseline_source'] == 'user'
                  and candidate(evaluate(only_roles=['scout']), 'scout', 'haiku:high')['baseline_source'] is None
                  and candidate(evaluate(only_roles=['scout']), 'scout', 'newcomer:high')['tier'] == 2)

            # Earned specialty promotion on an agent with no static authority.
            def sol_rows(n, clean):
                made = []
                for i in range(n):
                    made.append(run('sol', 'high', role='advisor', exit_class='ok'))
                    outcomes[made[-1]['run_id']] = {'label': 'clean' if i < clean else 'rework', 'source': 'user'}
                    _ap_outcome_ids.append(made[-1]['run_id'])
                return made
            spec_policy = _merge(base, {'role_overrides': {'advisor': {'specialty': 'ui-design'}}})
            no_evidence = candidate(evaluate(spec_policy, only_roles=['advisor']), 'advisor', 'sol:high')
            rows_before = len(rows)
            rows.extend(sol_rows(12, 12))
            earned = evaluate(spec_policy, only_roles=['advisor'])
            earned_sol, earned_opus = candidate(earned, 'advisor', 'sol:high'), candidate(earned, 'advisor', 'opus:high')
            general = candidate(evaluate(only_roles=['advisor']), 'advisor', 'sol:high')
            check('earned authority: n>=10, rated_n>=5, p_clean>=0.88 promotes a non-authority agent under --specialty',
                  not no_evidence['authority_match'] and no_evidence['authority_source'] is None
                  and earned_sol['n'] >= 10 and earned_sol['rated_n'] >= 5 and earned_sol['p_clean'] >= 0.88
                  and earned_sol['authority_match'] and earned_sol['authority_source'] == 'earned'
                  and earned_opus['authority_match'] and earned_opus['authority_source'] == 'static'
                  and not general['authority_match'] and general['authority_source'] is None)
            del rows[rows_before:]
            for weak_rows, why in ((sol_rows(12, 12)[:4], 'too few rows'), (sol_rows(12, 6), 'low p_clean')):
                rows[rows_before:] = weak_rows
                weak = candidate(evaluate(spec_policy, only_roles=['advisor']), 'advisor', 'sol:high')
                check(f'earned authority: {why} stays unpromoted', not weak['authority_match']
                      and weak['authority_source'] is None)
            degraded_rows = sol_rows(12, 12)
            for bad_run in degraded_rows[:3]:  # newest rows (ts = now - seq)
                bad_run['exit_class'], bad_run['exit_code'] = 'error', 1
                outcomes[bad_run['run_id']] = {'label': 'fail', 'source': 'user'}
            rows[rows_before:] = degraded_rows
            degraded_sol = candidate(evaluate(spec_policy, only_roles=['advisor']), 'advisor', 'sol:high')
            check('earned authority: degraded agents are never promoted',
                  degraded_sol['degraded'] and not degraded_sol['authority_match'])
            del rows[rows_before:]

            # Explore non-starvation: the hint reaches an unknown auto_trial agent under --specialty.
            def explore_selected(authority_available, cand_overrides):
                winner = dict(pair_id='w:high', agent_id='w', pool='pool-a', ec=dict(rank_total=1.0, total=1.0))
                cand = dict(pair_id='u:high', agent_id='u', thinking='high', pool='pool-a', family='x', n=0,
                            authority_match=False, is_trial=True, baseline_source='user_auto',
                            ec=dict(rank_total=1.4, total=1.4))
                cand.update(cand_overrides)
                return dict(selected_specialty='backend-systems' if authority_available else None,
                            authority_available=authority_available, candidates=[winner, cand]), winner
            hint_args = dict(role='scout', hard_timeout=180, mode='write')
            sel, win = explore_selected(True, {})
            check('explore hint reaches a same-pool user_auto/auto_trial newcomer when authority is preferred',
                  (_pick_explore_candidate(sel, win, **hint_args) or {}).get('agent_id') == 'u')
            sel, win = explore_selected(False, {})
            check('explore hint keeps legacy cross-pool and EC-band rules without a specialty preference',
                  _pick_explore_candidate(sel, win, **hint_args) is None)
            check('explore hint still rejects degraded, high-n, far-EC and non-trial candidates under authority',
                  all(_pick_explore_candidate(*explore_selected(True, ovr), **hint_args) is None for ovr in (
                      {'degraded': True}, {'n': 5}, {'ec': dict(rank_total=2.0, total=2.0)},
                      {'is_trial': False, 'baseline_source': None})))
            sel, win = explore_selected(True, {'n': 4, 'is_trial': True, 'baseline_source': None})
            check('explore hint admits auto_trial candidates with n<5 under authority preference',
                  (_pick_explore_candidate(sel, win, **hint_args) or {}).get('n') == 4)

            # End to end: a user-declared authority on one agent must not starve the unknown newcomer.
            ap_profiles = {'newcomer': {}, 'haiku': {'baseline_mode': 'preset', 'preset_tier': 3,
                                                       'specialty_authorities': ['backend-systems']}}
            ap_scout_policy = _merge(base, {'agent_profiles': ap_profiles})
            save_policy({'agent_profiles': ap_profiles}, now=now, reg_mod=reg)
            plan_specialty = plan_for_role(budget, reg, 'scout', specialty='backend-systems', now=now)
            spec_scout = evaluate(ap_scout_policy, only_roles=['scout'],
                                  role_overrides={'scout': {'specialty': 'backend-systems'}})['roles']['scout']
            newcomer_c = next(c for c in spec_scout['candidates'] if c['agent_id'] == 'newcomer')
            narrowed = dict(spec_scout, candidates=[c for c in spec_scout['candidates']
                                                    if c['agent_id'] in ('newcomer', spec_scout['winner']['agent_id'])])
            newcomer_hint = _pick_explore_candidate(narrowed, spec_scout['winner'], role='scout', hard_timeout=180,
                                                    mode='read-only')
            check('plan --specialty: declared authority wins; newcomer remains eligible without trial or auto-exploration',
                  spec_scout['authority_available'] and spec_scout['winner']['agent_id'] == 'haiku'
                  and spec_scout['winner']['authority_match'] and spec_scout['winner']['authority_source'] == 'static'
                  and not newcomer_c['authority_match'] and not newcomer_c['is_trial'] and newcomer_c['n'] == 0
                  and newcomer_c['baseline_source'] == 'user_auto'
                  and plan_specialty['agent_id'] == 'haiku' and plan_specialty['explore_candidate'] is None
                  and (newcomer_hint or {}).get('agent_id') == 'newcomer'
                  and bool(json.dumps(plan_specialty, allow_nan=False)))
        finally:
            for _rid in _ap_outcome_ids:
                outcomes.pop(_rid, None)
            with open(_ap_registry_file, 'wb') as stream:
                stream.write(_ap_registry_saved)
            if _ap_saved is None:
                if os.path.exists(_ap_cfg):
                    os.unlink(_ap_cfg)
            else:
                with open(_ap_cfg, 'wb') as stream:
                    stream.write(_ap_saved)
        check('agent_profiles self-tests restored registry and policy state',
              open(_ap_registry_file, 'rb').read() == _ap_registry_saved
              and load_policy(reg)['agent_profiles'] == {})

        _obs_before = evaluate()
        _obs_rows_len, _obs_outcomes = len(rows), copy.deepcopy(outcomes)
        _native_specs = [
            dict(role='scout', adapter='agy-native', exit_class='ok', exit_code=0, duration_s=5, cost_api_eq=0.01),
            dict(role='scout', adapter='agy-native', exit_class='error', exit_code=1, duration_s=5, cost_api_eq=0.01),
            dict(role='scout', adapter='agy-native', exit_class='cancelled', exit_code=130, duration_s=5),
            dict(role='project-coding', mode='write', telemetry_only=True, adapter='pi', exit_class='error', exit_code=1, duration_s=5),
            dict(role='scout', adapter='agy-native', exit_class='ok', exit_code=0, specialty='native-only-spec', label='security token audit'),
        ]
        for _spec in _native_specs:
            _nr = run('haiku', 'high', **_spec)
            rows.append(_nr)
            outcomes[_nr['run_id']] = {'label': 'fail', 'source': 'user'}
        _obs_after = evaluate()
        check('routing output identical after injecting native success/failure/cancelled rows',
              _obs_before == _obs_after
              and json.dumps(_obs_before, sort_keys=True, allow_nan=False) == json.dumps(_obs_after, sort_keys=True, allow_nan=False))
        check('taxonomy discovery ignores observation-only rows',
              discover_taxonomy_suggestions(rows, base, registry, {'proposals': [], 'dismissed': []})
              == discover_taxonomy_suggestions(rows[:_obs_rows_len], base, registry, {'proposals': [], 'dismissed': []}))
        del rows[_obs_rows_len:]
        outcomes.clear()
        outcomes.update(_obs_outcomes)

        # v1 complexity parity across routing, fleet_metrics and agent-budget (with and without role_cfg).
        check('routing plan_for_role and canonical ROLES match budget resolve_auto_workflow across owns/specialty',
              all(plan_for_role(budget, reg, rid, owns_count=owns, now=now)['complexity_tier']
                  == fleet_metrics.derive_complexity_tier(ROLES[rid], role=rid, owns_count=owns)
                  == fleet_metrics.derive_complexity_tier(None, role=rid, owns_count=owns)
                  == real_budget.resolve_auto_workflow(
                      f'conv-rt-par-{rid}-{owns}', role=rid, owns_count=owns, workspace=td,
                      sessions_dir=os.path.join(td, 'no-sessions'), now=now)['complexity_tier']
                  for rid in ROLES for owns in (None, 0, 3, 4, 9)))
        check('canonical roles with vs without ROLES role_cfg identical across specialty variations',
              all(fleet_metrics.derive_complexity_tier(ROLES[rid], role=rid, specialty=spec, owns_count=owns)
                  == fleet_metrics.derive_complexity_tier(None, role=rid, specialty=spec, owns_count=owns)
                  for rid in ROLES for spec in ('', 'reverify', 'audit-fix', 'test-suite', 'backend-systems')
                  for owns in (None, 0, 3, 4)))
        check('routing owns_count >= 4 promotes project-coding to L3 only and explicit L4 stays explicit',
              plan_for_role(budget, reg, 'project-coding', owns_count=3, now=now)['complexity_tier'] == 'L2'
              and plan_for_role(budget, reg, 'project-coding', owns_count=4, now=now)['complexity_tier'] == 'L3'
              and plan_for_role(budget, reg, 'project-coding', owns_count=50, now=now)['complexity_tier'] == 'L3'
              and plan_for_role(budget, reg, 'project-coding', complexity_tier='L4', now=now)['complexity_tier'] == 'L4'
              and plan_for_role(budget, reg, 'review', owns_count=50, now=now)['complexity_tier'] == 'L3'
              and plan_for_role(budget, reg, 'scout', owns_count=50, now=now)['complexity_tier'] == 'L1')

        def _floor_rejected(fn, *args, **kwargs):
            try:
                fn(*args, **kwargs)
            except ValueError:
                return True
            return False

        check('routing plan_for_role enforces strict_floor on review/advisor/project-coding',
              _floor_rejected(plan_for_role, budget, reg, 'review', complexity_tier='L2', now=now)
              and _floor_rejected(plan_for_role, budget, reg, 'review', complexity_tier='L1', now=now)
              and _floor_rejected(plan_for_role, budget, reg, 'advisor', complexity_tier='L2', now=now)
              and _floor_rejected(plan_for_role, budget, reg, 'advisor', complexity_tier='L1', now=now)
              and _floor_rejected(plan_for_role, budget, reg, 'project-coding', complexity_tier='L1', now=now)
              and plan_for_role(budget, reg, 'review', complexity_tier='L3', now=now)['complexity_tier'] == 'L3'
              and plan_for_role(budget, reg, 'review', complexity_tier='L4', now=now)['complexity_tier'] == 'L4')

        # evaluate_routing legacy fallback uses derive_complexity_tier and agrees with canonical derivation.
        rows[:] = [run(aid='sonnet', role='review', specialty='reverify', complexity_tier='invalid',
                       exit_class='ok', duration_s=42),
                   run(aid='sonnet', role='project-coding', complexity_tier='invalid',
                       exit_class='ok', duration_s=43)]
        _legacy_review_l3 = candidate(evaluate(only_roles=['review'], complexity_tier='L3'),
                                      'review', 'sonnet:high')['n']
        _legacy_coding_l2 = candidate(evaluate(only_roles=['project-coding'], complexity_tier='L2'),
                                      'project-coding', 'sonnet:high')['n']
        rows[:] = tier_rows_before
        check('evaluate_routing legacy fallback derives review L3 and project-coding L2 without role_cfg divergence',
              _legacy_review_l3 == 1 and _legacy_coding_l2 == 1)

        # v1 L1..L4 capability floors: L3 -> Tier 3+, L4 -> Tier 4 only, below-floor slices inapplicable.
        _cf_saved_registry, _cf_saved_snap = copy.deepcopy(registry), copy.deepcopy(snap)
        _cf_saved_billing = copy.deepcopy(prices['pool_billing'])
        try:
            for _cf_aid, _cf_model in (('carbon', 'gemini-4-carbon'), ('neon', 'gemini-4-neon'),
                                       ('hydrogen', 'gemini-4-hydrogen')):
                registry['agents'][_cf_aid] = dict(route='agy', pool='agy', model=_cf_model,
                                                   thinking_levels=['high'], default_thinking='high')
            registry['agents']['pi-k3-2-flash'] = dict(route='pi', pool='kimi', model='pi-k3-2-flash',
                                                       thinking_levels=['high'], default_thinking='high')
            snap['pools']['agy'] = dict(pool='agy', state='NORMAL')
            prices['pool_billing']['agy'] = 'subscription'
            persist_registry()

            def _cf_tiers(role_obj):
                return {c['agent_id']: c['tier'] for c in role_obj['candidates']}

            def _cf_gate(role_obj, aid):
                return [g for g in role_obj['gated_out'] if g['agent_id'] == aid]

            _cf_role_keys = {'id', 'candidates', 'gated_out', 'ec', 'loss', 'winner', 'auto_winner',
                             'effective_min_tier', 'role_floor', 'tier_applicable', 'unconstrained_winner'}
            _cf_pooled = evaluate()
            check('unsliced routing keeps legacy gates and reports effective_min_tier/role_floor/tier_applicable',
                  all(r['effective_min_tier'] == ROLES[rid]['min_tier'] and r['tier_applicable'] is True
                      and r['role_floor'] == fleet_metrics._ROLE_COMPLEXITY_FLOORS[rid]
                      for rid, r in _cf_pooled['roles'].items())
                  and 'complexity_tier' not in _cf_pooled
                  and _cf_tiers(_cf_pooled['roles']['project-coding']).get('kcode') == 2)

            _cf_pc3 = evaluate(only_roles=['project-coding'], complexity_tier='L3')['roles']['project-coding']
            check('L3 project-coding gates out Tier-2 kcode/spark and keeps Tier 3-4 (sonnet, hydrogen, opus, carbon)',
                  _cf_pc3['effective_min_tier'] == 3 and _cf_pc3['tier_applicable'] is True
                  and _cf_pc3['role_floor'] == 'L2' and _cf_pc3['candidates']
                  and min(_cf_tiers(_cf_pc3).values()) >= 3
                  and all(_cf_gate(_cf_pc3, aid) and all('tier' in g['reasons'] for g in _cf_gate(_cf_pc3, aid))
                          for aid in ('kcode', 'spark'))
                  and {'sonnet', 'hydrogen', 'pi-k3-2-flash', 'opus', 'carbon'} <= set(_cf_tiers(_cf_pc3))
                  and _cf_pc3['winner']['tier'] >= 3)

            for _cf_role in ('project-coding', 'review'):
                _cf_l4 = evaluate(only_roles=[_cf_role], complexity_tier='L4')['roles'][_cf_role]
                check(f'L4 {_cf_role} gates out Tier-3 sonnet/hydrogen/pi-k3-2-flash and keeps only Tier-4 flagships',
                      _cf_l4['effective_min_tier'] == 4 and _cf_l4['tier_applicable'] is True
                      and _cf_l4['candidates'] and set(_cf_tiers(_cf_l4).values()) == {4}
                      and all(_cf_gate(_cf_l4, aid) and all('tier' in g['reasons'] for g in _cf_gate(_cf_l4, aid))
                              for aid in ('sonnet', 'hydrogen', 'pi-k3-2-flash'))
                      and {'opus', 'carbon', 'neon'} <= set(_cf_tiers(_cf_l4))
                      and _cf_l4['winner']['tier'] == 4
                      and all(pid in {c['pair_id'] for c in _cf_l4['candidates']}
                              for pid in _cf_l4['ec']['ranked'] + _cf_l4['loss']['ranked']))
            _cf_rev4 = evaluate(only_roles=['review'], complexity_tier='L4')['roles']['review']
            check('L4 review admits Tier-4 astra and gates Tier-3 sol/codex (role-specific tiers)',
                  _cf_tiers(_cf_rev4).get('astra') == 4
                  and all('tier' in g['reasons'] for aid in ('sol', 'codex') for g in _cf_gate(_cf_rev4, aid))
                  and _cf_gate(_cf_rev4, 'sol') and _cf_gate(_cf_rev4, 'codex'))

            for _cf_tier in ('L1', 'L2'):
                _cf_low = evaluate(complexity_tier=_cf_tier)
                for _cf_role in ('review', 'advisor'):
                    _cf_r = _cf_low['roles'][_cf_role]
                    check(f'{_cf_tier} {_cf_role} is tier_applicable=False with no winner and a complete role dict',
                          _cf_role_keys <= set(_cf_r) and _cf_r['tier_applicable'] is False
                          and _cf_r['role_floor'] == 'L3' and _cf_r['effective_min_tier'] == 3
                          and _cf_r['candidates'] == [] and _cf_r['gated_out']
                          and all(g['reasons'][0] == 'complexity_floor' for g in _cf_r['gated_out'])
                          and _cf_r['winner']['pair_id'] is None and _cf_r['auto_winner'] is None
                          and _cf_r['ec'] == dict(winner=None, ranked=[], diff_sentence=_cf_r['ec']['diff_sentence'])
                          and _cf_r['loss']['winner'] is None and _cf_r['loss']['ranked'] == [])
                _cf_pc = _cf_low['roles']['project-coding']
                check(f'{_cf_tier} project-coding applicability follows its L2 floor and keeps the inspector key',
                      'inspector' in _cf_pc and _cf_pc['tier_applicable'] is (_cf_tier == 'L2')
                      and ((_cf_pc['winner']['pair_id'] is None and _cf_pc['candidates'] == []
                            and _cf_pc['inspector'].get('reason') in ('no_executor', None))
                           if _cf_tier == 'L1' else
                           (_cf_pc['winner']['pair_id'] is not None and _cf_pc['effective_min_tier'] == 2)))
                check(f'{_cf_tier} scout/fast-task stay applicable at their L1 floor',
                      all(_cf_low['roles'][rid]['tier_applicable'] is True and _cf_low['roles'][rid]['candidates']
                          for rid in ('scout', 'fast-task')))
            json.dumps(evaluate(complexity_tier='L1'), allow_nan=False)

            _cf_manual = _merge(base, {'mode': 'manual', 'role_overrides': {
                'review': {'pin': 'sonnet:high'}, 'advisor': {'pin': 'opus:high'}}})
            _cf_pin4 = evaluate(_cf_manual, only_roles=['review'], complexity_tier='L4')['roles']['review']['winner']
            _cf_pin3 = evaluate(_cf_manual, only_roles=['review'], complexity_tier='L3')['roles']['review']['winner']
            _cf_pin1 = evaluate(_cf_manual, only_roles=['advisor'], complexity_tier='L1')['roles']['advisor']['winner']
            check('pins cannot bypass L3/L4 capability floors or an inapplicable slice',
                  _cf_pin4['source'] == 'pin_blocked_gate' and _cf_pin4['pinned_unavailable_reason'] == 'tier'
                  and _cf_pin4['tier'] == 4
                  and _cf_pin3['source'] == 'pin' and _cf_pin3['pair_id'] == 'sonnet:high'
                  and _cf_pin1['source'] == 'pin_blocked_gate' and _cf_pin1['pair_id'] is None
                  and _cf_pin1['pinned_unavailable_reason'] == 'complexity_floor')

            _cf_real_eval, _cf_seen = evaluate_routing, []

            def _cf_spy(*a, **kw):
                _cf_seen.append(kw.get('complexity_tier'))
                return _cf_real_eval(*a, **kw)
            with patch(__name__ + '.evaluate_routing', side_effect=_cf_spy):
                _cf_plan_rev4 = plan_for_role(budget, reg, 'review', complexity_tier='L4', now=now)
                _cf_plan_owns = plan_for_role(budget, reg, 'project-coding', owns_count=4, now=now)
                _cf_plan_pc4 = plan_for_role(budget, reg, 'project-coding', complexity_tier='L4', now=now)
                _cf_plan_plain = plan_for_role(budget, reg, 'project-coding', now=now)
                _cf_plan_rev_owns = plan_for_role(budget, reg, 'review', owns_count=50, now=now)
                _cf_plan_scout_owns = plan_for_role(budget, reg, 'scout', owns_count=9, now=now)
            _cf_rev4_tiers = {c['pair_id']: c['tier'] for c in _cf_rev4['candidates']}
            _cf_pc_tiers3 = {c['pair_id']: c['tier'] for c in _cf_pc3['candidates']}
            _cf_pc4 = evaluate(only_roles=['project-coding'], complexity_tier='L4')['roles']['project-coding']
            check('plan_for_role(review, L4) picks a Tier-4 executor, never Tier 3',
                  _cf_plan_rev4['complexity_tier'] == 'L4' and _cf_plan_rev4['executor']
                  and _cf_rev4_tiers.get(_cf_plan_rev4['executor']) == 4
                  and '--complexity-tier' in shlex.split(_cf_plan_rev4['suggested_cmd']))
            check('plan_for_role(project-coding, owns_count=4) escalates to L3 and enforces Tier 3+',
                  _cf_plan_owns['complexity_tier'] == 'L3' and _cf_plan_owns['executor']
                  and _cf_pc_tiers3.get(_cf_plan_owns['executor'], 0) >= 3
                  and '--complexity-tier' not in shlex.split(_cf_plan_owns['suggested_cmd'] or '')
                  and _cf_plan_pc4['executor'] in {c['pair_id'] for c in _cf_pc4['candidates']}
                  and {c['pair_id']: c['tier'] for c in _cf_pc4['candidates']}[_cf_plan_pc4['executor']] == 4)
            check('plan_for_role forwards eval tier only for explicit/escalated complexity; plain plans stay pooled',
                  _cf_seen == ['L4', 'L3', 'L4', '', '', '']
                  and _cf_plan_plain['complexity_tier'] == 'L2'
                  and _cf_plan_rev_owns['complexity_tier'] == 'L3'
                  and _cf_plan_scout_owns['complexity_tier'] == 'L1')
            check('routing_complexity resolves eval tier from explicit, owns and damage escalation',
                  routing_complexity(base, 'project-coding')[1] == ''
                  and routing_complexity(base, 'project-coding', owns_count=4)[1] == 'L3'
                  and routing_complexity(base, 'review', complexity_tier='L4')[1] == 'L4'
                  and routing_complexity(base, 'scout', owns_count=9)[1] == ''
                  and routing_complexity(_merge(base, {'custom_roles': {'risky-ops': {
                      'label': 'Risky Ops', 'mode': 'read-only', 'min_tier': 2, 'deadline_s': 120,
                      'inherit_from': 'review', 'bad_outcome_usd': 25.0}}}), 'risky-ops')[0]['source'] == 'derived_damage'
                  and routing_complexity(_merge(base, {'custom_roles': {'risky-ops': {
                      'label': 'Risky Ops', 'mode': 'read-only', 'min_tier': 2, 'deadline_s': 120,
                      'inherit_from': 'review', 'bad_outcome_usd': 25.0}}}), 'risky-ops')[1] == 'L3')

            # Quota fallback honors the same capability floor, including a configured cooldown_fallback.
            _fb_cfg_path = os.environ['AGY_ROUTING_CONFIG']
            _fb_cfg_before = open(_fb_cfg_path, 'rb').read() if os.path.exists(_fb_cfg_path) else None
            try:
                save_policy({'role_overrides': {'project-coding': {'cooldown_fallback': 'sonnet:high'}}},
                            now=now, reg_mod=reg)
                _fb_kw = dict(failed_agent='opus', failed_pool='agy', mode='write', role='project-coding', now=now)
                _fb_pool = pick_quota_fallback(budget, reg, **_fb_kw)
                _fb_l3 = pick_quota_fallback(budget, reg, complexity_tier='L3', **_fb_kw)
                _fb_l4 = pick_quota_fallback(budget, reg, complexity_tier='L4', **_fb_kw)
                _fb_pc_tier = lambda aid: _defaults()['agent_profiles'].get(aid, {}).get('roles', {}).get('project-coding', 0)
                check('pick_quota_fallback honors a Tier-3 cooldown_fallback when pooled or at L3',
                      _fb_pool['ok'] and _fb_pool['agent_id'] == 'sonnet' and 'complexity_tier' not in _fb_pool
                      and _fb_l3['ok'] and _fb_l3['agent_id'] == 'sonnet' and _fb_l3['tier'] == 3
                      and _fb_l3['min_tier'] == 3)
                check('pick_quota_fallback(project-coding, L4) skips the Tier-3 cooldown_fallback for a Tier-4 replacement',
                      _fb_l4['ok'] and _fb_l4['agent_id'] not in ('sonnet', 'opus')
                      and _fb_pc_tier(_fb_l4['agent_id']) == 4 and _fb_l4['tier'] == 4
                      and _fb_l4['min_tier'] == 4 and _fb_l4['complexity_tier'] == 'L4'
                      and "cooldown_fallback 'sonnet:high' skipped" in _fb_l4['reason'])
                _fb_t4_pools = 'gpt-pi,gpt-omp,claude,codex,agy'
                _fb_kw_t4 = dict(_fb_kw, failed_pool=_fb_t4_pools)
                _fb_pool_t3 = pick_quota_fallback(budget, reg, **_fb_kw_t4)
                _fb_l4_none = pick_quota_fallback(budget, reg, complexity_tier='L4', **_fb_kw_t4)
                check('L4 fallback returns handoff (no replacement) when only Tier-3 pairs stay healthy',
                      _fb_pool_t3['ok'] and _fb_pc_tier(_fb_pool_t3['agent_id']) <= 3
                      and _fb_l4_none['ok'] is False and _fb_l4_none['handoff_required'] is True
                      and _fb_l4_none['min_tier'] == 4 and 'agent_id' not in _fb_l4_none
                      and 'Tier 4+ required' in _fb_l4_none['reason'])
                _fb_bad = pick_quota_fallback(budget, reg, complexity_tier='L9', **_fb_kw)
                check('pick_quota_fallback rejects an invalid complexity_tier without picking',
                      _fb_bad['ok'] is False and 'complexity_tier' in _fb_bad['reason'])

                _fb_real, _fb_seen = pick_quota_fallback, []

                def _fb_cli_spy(_b, _r, **kw):
                    _fb_seen.append(kw.get('complexity_tier'))
                    return _fb_real(budget, reg, now=now, **kw)
                import io as _fb_io
                from contextlib import redirect_stdout as _fb_out, redirect_stderr as _fb_err
                _fb_buf = _fb_io.StringIO()
                with patch(__name__ + '.pick_quota_fallback', side_effect=_fb_cli_spy), _fb_out(_fb_buf), \
                        patch.object(sys, 'argv', ['agent-routing.py', 'fallback', '--failed-agent', 'opus',
                                                   '--failed-pool', 'agy', '--mode', 'write', '--role',
                                                   'project-coding', '--complexity-tier', 'L4', '--json']):
                    _fb_cli_rc = main()
                _fb_cli = json.loads(_fb_buf.getvalue().strip().splitlines()[-1])
                _fb_buf_none = _fb_io.StringIO()
                with patch(__name__ + '.pick_quota_fallback', side_effect=_fb_cli_spy), _fb_out(_fb_buf_none), \
                        patch.object(sys, 'argv', ['agent-routing.py', 'fallback', '--failed-agent', 'opus',
                                                   '--failed-pool', _fb_t4_pools, '--mode', 'write', '--role',
                                                   'project-coding', '--complexity-tier', 'L4']):
                    _fb_cli_none_rc = main()
                _fb_cli_bad = None
                with _fb_err(_fb_io.StringIO()), patch.object(sys, 'argv', ['agent-routing.py', 'fallback',
                                                                         '--complexity-tier', 'L5']):
                    try:
                        main()
                    except SystemExit as _fb_exit:
                        _fb_cli_bad = _fb_exit.code
                check('CLI fallback --complexity-tier L4 parses, forwards the tier and enforces the Tier-4 gate',
                      _fb_cli_rc == 0 and _fb_seen[:2] == ['L4', 'L4']
                      and _fb_cli['ok'] and _fb_pc_tier(_fb_cli['agent_id']) == 4 and _fb_cli['tier'] == 4
                      and _fb_cli_none_rc == 3 and _fb_cli_bad == 2)
                _fb_no_burn_seen = []
                def _fb_no_burn_spy(_b, _r, **kw):
                    _fb_no_burn_seen.append(kw.get('simulate_no_burn'))
                    return {'ok': False, 'reason': 'fixture', 'focus_relaxed': False}
                with patch(__name__ + '.pick_quota_fallback', side_effect=_fb_no_burn_spy), \
                        _fb_out(_fb_io.StringIO()), patch.object(
                            sys, 'argv', ['agent-routing.py', 'fallback', '--no-burn', '--json']):
                    _fb_no_burn_rc = main()
                check('P1 NoBurn: fallback CLI forwards --no-burn into evaluate_routing simulation',
                      _fb_no_burn_rc == 3 and _fb_no_burn_seen == [True])
            finally:
                if _fb_cfg_before is None:
                    if os.path.exists(_fb_cfg_path):
                        os.unlink(_fb_cfg_path)
                else:
                    with open(_fb_cfg_path, 'wb') as _fb_stream:
                        _fb_stream.write(_fb_cfg_before)
        finally:
            registry.clear()
            registry.update(_cf_saved_registry)
            snap.clear()
            snap.update(_cf_saved_snap)
            prices['pool_billing'] = _cf_saved_billing
            persist_registry()

        # Evidence-aware reliability + 4x5 Dispatch Ladder tests (isolated fixture).
        ladder_dir = os.path.join(td, 'ladder-selftest')
        os.makedirs(ladder_dir, exist_ok=True)
        l_agents_file = os.path.join(ladder_dir, 'agents.json')
        l_registry = dict(version=1, routes={key: {'adapter': key} for key in reg.ADAPTER_CAPABILITIES},
                          agents={}, roster_order=[])
        l_agent_specs = [
            ('haiku', 'claude', 'p_haiku'),
            ('luna', 'pi', 'p_luna'),
            ('sonnet', 'claude', 'p_sonnet'),
            ('k3.1', 'pi', 'p_k31'),
            ('opus', 'claude', 'p_opus'),
            ('sol2', 'pi', 'p_sol2'),
        ]
        for _aid, _route, _pool in l_agent_specs:
            l_registry['agents'][_aid] = dict(
                route=_route, pool=_pool, model=_aid,
                thinking_levels=['low', 'high'], default_thinking='high')
        with open(l_agents_file, 'w', encoding='utf-8') as _stream:
            json.dump(l_registry, _stream)

        l_snap = dict(collected_at=now, pools={
            _pool: dict(pool=_pool, state='NORMAL') for _, _, _pool in l_agent_specs})
        l_rows = []
        l_dur = {'scout': 22, 'fast-task': 40, 'project-coding': 110, 'review': 80, 'advisor': 55}
        for _aid in ('sonnet', 'opus', 'sol2', 'k3.1'):
            _proles = _defaults()['agent_profiles'][_aid]['roles']
            for _rk, _t in _proles.items():
                for _tier in ('L1', 'L2', 'L3', 'L4'):
                    _floor = fleet_metrics.resolve_complexity(ROLES[_rk], role=_rk)['floor']
                    _eff_min = max(ROLES[_rk]['min_tier'], fleet_metrics._ALLOCATION_BANDS[_tier][0])
                    if fleet_metrics._TIER_RANK[_tier] < fleet_metrics._TIER_RANK[_floor] or _t < _eff_min:
                        continue
                    for _i in range(6):
                        l_rows.append(dict(
                            agent_id=_aid, thinking='high', role=_rk, complexity_tier=_tier,
                            ts=now - 100 - len(l_rows), run_id='lr' + str(len(l_rows)),
                            exit_class='ok', exit_code=0, outcome='clean', outcome_source='user',
                            duration_s=l_dur[_rk] * (1.0 + 0.03 * _i), cost_api_eq=0.12 + 0.05 * _t))

        l_base_pol = {
            'blind_spot_review': False,
            'auto_trial': {'enabled': False},
            'pool_economics': {pool: {'monthly_usd': 30.0, 'monthly_cap_api_usd': 300.0}
                               for pool in l_snap['pools']},
        }
        l_budget = SimpleNamespace(
            get_snapshot=lambda **kw: copy.deepcopy(l_snap),
            evaluate_budget=lambda s, **kw: dict(pools=copy.deepcopy(s['pools']), gate_pool=None, stale=False),
            load_runs=lambda **kw: copy.deepcopy(l_rows),
            load_outcomes=lambda: {},
            load_prices=lambda: {'pool_billing': {pool: 'subscription' for pool in l_snap['pools']}},
        )
        l_env = {
            'AGY_AGENTS_REGISTRY': l_agents_file,
            'AGY_ROUTING_CONFIG': os.path.join(ladder_dir, 'routing.json'),
            'AGY_BUDGET_DIR': os.path.join(ladder_dir, 'budget'),
            'AGY_FLEET_CONFIG': os.path.join(ladder_dir, 'gate.json'),
            'AGY_TAXONOMY_PROPOSALS': os.path.join(ladder_dir, 'proposals.json'),
        }

        def ladder_agent(lad, aid):
            return next(a for a in lad['agents'] if a['agent_id'] == aid)

        with patch.dict(os.environ, l_env, clear=False):
            lad = build_dispatch_ladder(l_budget, reg, policy=l_base_pol, now=now)
            expected_ladder_keys = {'ok', 'live_engine', 'policy_version', 'simulate_no_burn', 'tiers', 'roles',
                                    'grid', 'agents', 'default_class', 'reliability_order', 'generated_at'}
            check('ladder: exact top-level contract, 4 tiers and 4x5 grid axes',
                  lad['ok'] is True and set(lad) == expected_ladder_keys
                  and lad['live_engine'] == 'expected_cost' and lad['simulate_no_burn'] is False
                  and lad['generated_at'] == now and bool(json.dumps(lad, allow_nan=False))
                  and lad['tiers'] == [{'id': 'L1', 'min_tier': 1}, {'id': 'L2', 'min_tier': 2},
                                       {'id': 'L3', 'min_tier': 3}, {'id': 'L4', 'min_tier': 4}]
                  and [r['id'] for r in lad['roles']] == list(ROLES)
                  and all(set(r) == {'id', 'label', 'mode', 'min_tier', 'floor'} for r in lad['roles'])
                  and set(lad['grid']) == {'L1', 'L2', 'L3', 'L4'}
                  and all(set(lad['grid'][t]) == set(ROLES) and len(lad['grid'][t]) == 5
                          for t in ('L1', 'L2', 'L3', 'L4')))

            l4_cells = lad['grid']['L4']
            check('ladder: L1/L2 review applicable=False and canonical cell applicability',
                  lad['grid']['L1']['review']['applicable'] is False
                  and lad['grid']['L2']['review']['applicable'] is False
                  and lad['grid']['L1']['project-coding']['applicable'] is False
                  and lad['grid']['L1']['advisor']['applicable'] is False
                  and lad['grid']['L3']['scout']['applicable'] is False
                  and lad['grid']['L3']['fast-task']['applicable'] is False
                  and all(lad['grid'][t][rk]['applicable'] for t, rk in _LADDER_CELLS))
            check('ladder: L4 strictly Tier-4 only with effective_min_tier=4 and Tier-4 candidates',
                  all(l4_cells[rk]['applicable'] and l4_cells[rk]['effective_min_tier'] == 4
                      and l4_cells[rk]['candidates']
                      and all(c['tier'] == 4 for c in l4_cells[rk]['candidates'])
                      for rk in ('project-coding', 'review', 'advisor'))
                  and all(cell['effective_min_tier'] == 4 for cell in l4_cells.values()))
            composite_keys = {'live_score', 'intrinsic_score', 'cell_score', 'cell_score_intrinsic', 'burn_boost',
                              'burn_score_boost', 'specialist_score', 'coverage_pct', 'confidence', 'weights',
                              'score', 'weight', 'baseline_ec'}

            def all_keys(value):
                if isinstance(value, dict):
                    return set(value).union(*(all_keys(v) for v in value.values()))
                return set().union(*(all_keys(v) for v in value)) if isinstance(value, list) else set()

            check('ladder: no blended composite, coverage weight or shrunken score survives in the payload',
                  not composite_keys & all_keys(lad))

            def order_key(entry, aid):
                return ((0, _EVIDENCE_GROUP_ORDER[entry['evidence_group']], -entry['reliability_score'],
                         -entry['local_rated_count'], aid) if entry else (1, 0, 0.0, 0, aid))

            pillar_ids = [p[0] for p in _LADDER_PILLARS]
            l_agents = {a['agent_id']: a for a in lad['agents']}
            check('ladder: reliability order is evidence group, selected-class score, rating count, agent id',
                  lad['default_class'] == 'project-coding'
                  and [a['agent_id'] for a in lad['agents']] == lad['reliability_order']['project-coding']
                  and set(lad['reliability_order']) == set(ROLES) | {f'{t}:{r}' for t, r in _LADDER_CELLS}
                  and all(ids == sorted(l_agents, key=lambda aid: order_key(
                              l_agents[aid]['cells' if ':' in key else 'classes'].get(key), aid))
                          for key, ids in lad['reliability_order'].items()))
            check('ladder: coverage, dispatch wins and single-cell pillars reconcile with the grid',
                  all(a['covered_cells'] == len(a['cells']) and a['total_cells'] == len(_LADDER_CELLS) == 11
                      and a['wins_count'] == sum(v['dispatch_rank'] == 1 for v in a['cells'].values())
                      and a['top2_count'] == sum(v['dispatch_rank'] in (1, 2) for v in a['cells'].values())
                      and [p['id'] for p in a['pillars']] == pillar_ids
                      and all(p['eligible'] == bool(p['drill_tier']) == (f"{p['drill_tier']}:{p['drill_role']}" in a['cells'])
                              for p in a['pillars'])
                      for a in lad['agents']))
            raw_l2 = evaluate_routing(l_budget, reg, policy=l_base_pol, complexity_tier='L2', now=now)
            raw_l2_pairs = {c['pair_id']: c for c in raw_l2['roles']['project-coding']['candidates']}
            check('ladder: conservative p_safe reliability uses the standard class budget with separate run and rating counts',
                  bool(lad['grid']['L2']['project-coding']['reliability'])
                  and all(row['reliability_score'] == round(
                              100.0 * (1.0 - _survival(
                                  raw_l2_pairs[row['pair_id']]['duration_model'],
                                  raw_l2_pairs[row['pair_id']]['recommended_timeout_s']))
                              * raw_l2_pairs[row['pair_id']].get('p_lower', raw_l2_pairs[row['pair_id']]['p_clean']), 1)
                          and raw_l2_pairs[row['pair_id']]['p_safe'] < raw_l2_pairs[row['pair_id']]['p_rank']
                          and row['local_run_count'] == raw_l2_pairs[row['pair_id']]['local_run_count']
                          and row['local_rated_count'] == raw_l2_pairs[row['pair_id']]['local_rated_count']
                          for row in lad['grid']['L2']['project-coding']['reliability']))
            check('ladder: evidence groups split at zero, one and eight applicable local ratings',
                  [_evidence_group(n) for n in (0, 1, 7, 8, 200)]
                  == ['estimated', 'provisional', 'provisional', 'established', 'established'])
            budget_pol = _merge(l_base_pol, {'role_overrides': {'project-coding': {'timeout_s': 45, 'deadline_s': 60}}})
            lad_timeout = build_dispatch_ladder(l_budget, reg, policy=budget_pol, now=now)
            raw_timeout = evaluate_routing(l_budget, reg, policy=budget_pol, complexity_tier='L2', now=now)
            check('ladder: reliability uses the standard class budget and ignores live timeout overrides',
                  lad_timeout['grid']['L2']['project-coding']['reliability']
                  == lad['grid']['L2']['project-coding']['reliability']
                  and lad_timeout['reliability_order'] == lad['reliability_order']
                  and any(c['p_rank'] < raw_l2_pairs[c['pair_id']]['p_rank'] - 0.05
                          for c in raw_timeout['roles']['project-coding']['candidates']))

            # Consumers render the engine: ladder, routing payload and CLI plan share one Decision.
            with patch.dict(globals(), {'load_policy': lambda *a, **kw: copy.deepcopy(
                    prepare_routing_inputs(l_budget, reg, policy=l_base_pol, now=now)['policy'])}):
                cli_plan = plan_for_role(l_budget, reg, 'project-coding', complexity_tier='L2', now=now)
            l2_cell = lad['grid']['L2']['project-coding']
            l2_decision = raw_l2['roles']['project-coding']['decision']
            check('ladder: Dispatch Now and CLI plan share the decide() snapshot, order and winner',
                  cli_plan['snapshot_id'] == l2_cell['snapshot_id'] == l2_decision['snapshot_id']
                  and cli_plan['executor'] == l2_cell['winner']['pair_id'] == l2_decision['winner']['pair_id']
                  and l2_cell['ordered_pair_ids'] == [c['pair_id'] for c in l2_decision['ordered_candidates']]
                  == [c['pair_id'] for c in cli_plan['decision']['ordered_candidates']]
                  and [c['decision_rank'] for c in l2_cell['candidates']]
                  == sorted(c['decision_rank'] for c in l2_cell['candidates'])
                  and all(c['near_tie'] == live['near_tie']
                          for c, live in zip(l2_cell['candidates'], l2_decision['ordered_candidates'])))
            check('ladder: excluded pairs carry decide() reasons and never appear as ranked candidates',
                  all({pid: row['reason'] for row in cell['excluded'] for pid in row['pair_ids']}
                      == live['excluded_reasons']
                      and not set(live['excluded_reasons']) & set(cell['ordered_pair_ids'])
                      for cell, live in ((l2_cell, l2_decision),)) and bool(l2_cell['excluded']))

            saved_l_rows = list(l_rows)
            try:
                # U01: an untested pair with the cheapest quota keeps its estimate label even when it wins.
                u01_pol = _merge(l_base_pol, {'pool_economics': {
                    'p_haiku': {'monthly_usd': 1.0, 'monthly_cap_api_usd': 100000.0},
                    'p_sonnet': {'monthly_usd': 3000.0, 'monthly_cap_api_usd': 300.0}}})
                lad_u01 = build_dispatch_ladder(l_budget, reg, policy=u01_pol, now=now)
                # U02: a specialist strong in one class but rated nowhere else.
                l_rows[:] = [row for row in saved_l_rows if row['agent_id'] != 'opus']
                for row in range(40):
                    l_rows.append(dict(
                        agent_id='haiku', thinking='high', role='scout', complexity_tier='L1',
                        ts=now - 50 - row, run_id='spec' + str(row), exit_class='ok', exit_code=0,
                        outcome='clean', outcome_source='user', duration_s=20.0, cost_api_eq=0.02))
                l_rows.extend(dict(agent_id='opus', thinking='high', role='review', complexity_tier='L3',
                                   ts=now - 200 - row, run_id='unrated' + str(row), exit_class='ok', exit_code=0,
                                   duration_s=80.0, cost_api_eq=0.3) for row in range(18))
                lad_u02 = build_dispatch_ladder(l_budget, reg, policy=l_base_pol, now=now)
            finally:
                l_rows[:] = saved_l_rows
            u01_cells = [cell for t in lad_u01['grid'].values() for cell in t.values() if cell['applicable']]
            u01_wins = [cell for cell in u01_cells if cell['winner'] and cell['winner']['agent_id'] == 'haiku']
            check('U01 untested model with favorable economics stays visibly estimated, below all rated models',
                  bool(u01_wins)
                  and all(cell['winner']['evidence_group'] == 'estimated' and cell['winner']['local_rated_count'] == 0
                          for cell in u01_wins)
                  and ladder_agent(lad_u01, 'haiku')['classes']['scout']['evidence_group'] == 'estimated'
                  and lad_u01['reliability_order']['scout'].index('haiku')
                  > lad_u01['reliability_order']['scout'].index('sonnet')
                  and all([row['evidence_group'] == 'estimated' for row in cell['reliability']]
                          == sorted(row['evidence_group'] == 'estimated' for row in cell['reliability'])
                          for cell in u01_cells))
            u02_row = ladder_agent(lad_u02, 'haiku')
            u02_scout = u02_row['classes']['scout']
            check('U02 narrow-coverage specialist gets zero blended coverage penalty',
                  u02_row['covered_cells'] == 2 and u02_row['total_cells'] == 11
                  and u02_scout['evidence_group'] == 'established' and u02_scout['local_rated_count'] == 40
                  and lad_u02['reliability_order']['scout'][0] == 'haiku'
                  and u02_scout['reliability_score'] == next(
                      row['reliability_score'] for row in lad_u02['grid']['L1']['scout']['reliability']
                      if row['agent_id'] == 'haiku'))
            unrated = ladder_agent(lad_u02, 'opus')['cells']['L3:review']
            check('ladder: unrated executions stay estimated with run and rating counts apart',
                  unrated['pair_id'] == 'opus:high' and unrated['local_run_count'] == 18 and unrated['local_rated_count'] == 0
                  and unrated['evidence_group'] == 'estimated')

            # Dual burn pricing with expiring-surplus subscription pools.
            l_snap['pools']['p_sonnet'].update(burning)
            l_snap['pools']['p_k31'].update(burning)
            try:
                lad_burn = build_dispatch_ladder(l_budget, reg, policy=l_base_pol, now=now)
            finally:
                l_snap['pools']['p_sonnet'].update(not_burning)
                l_snap['pools']['p_k31'].update(not_burning)
            burn_cands = [
                c for t in lad_burn['grid'].values() for cell in t.values()
                if cell['applicable'] for c in cell['candidates']]
            burning_disc = [c for c in burn_cands if c['burn_reason']]
            check('ladder: dual burn pricing keeps burn_credit>=0 and ec_base>=ec when burning',
                  len(burning_disc) >= 3 and len(burning_disc) < len(burn_cands)
                  and all(isinstance(c['ec'], float) and isinstance(c['ec_base'], float) for c in burn_cands)
                  and all(c['burn_credit'] >= 0.0
                          and c['burn_credit'] == round(max(0.0, c['ec_base'] - c['ec']), 4)
                          for c in burn_cands)
                  and all(c['ec_base'] >= c['ec'] and c['burn_credit'] > 0.0
                          and isinstance(c['burn_reason'], str) for c in burning_disc)
                  and lad_burn['reliability_order'] == lad['reliability_order']
                  and any(c['agent_id'] == 'sonnet' and c['burn_reason'] == 'expiring_surplus' for c in burning_disc))

            lad_sim = build_dispatch_ladder(l_budget, reg, policy=l_base_pol, simulate_no_burn=True, now=now)
            sim_cands = [c for t in lad_sim['grid'].values() for cell in t.values()
                         for c in cell['candidates']]
            check('ladder: simulate_no_burn=True zeroes burn credit and equals intrinsic pricing',
                  lad_sim['simulate_no_burn'] is True
                  and all(c['burn_credit'] == 0.0
                          and c['ec'] == c['ec_base'] and c['burn_reason'] is None for c in sim_cands))

            # Runner-up vs_winner_delta reconciliation on real scores (trial disabled).
            multi_cells = [cell for t in lad['grid'].values() for cell in t.values()
                           if cell['applicable'] and cell['runner_up'] is not None]
            six = ('quota', 'cash', 'wait', 'timeout', 'rework', 'takeover')
            five = ('cash', 'wait', 'timeout', 'rework', 'takeover')
            vws = [c['vs_winner_delta'] for cell in multi_cells for c in cell['candidates'][1:]]
            check('ladder: runner-up vs_winner_delta reconciles cleanly with breakdowns and net_ec',
                  len(multi_cells) >= 5 and len(vws) > 0
                  and all(cell['winner'] is cell['candidates'][0]
                          and cell['runner_up'] is cell['candidates'][1]
                          and cell['winner']['delta_to_winner'] == 0.0
                          and cell['winner']['vs_winner_delta'] is None for cell in multi_cells)
                  and all(set(vd) == {'quota', 'cash', 'wait', 'timeout', 'rework', 'takeover',
                                      'burn_credit', 'trial_credit', 'net_ec', 'net_rank_ec'} for vd in vws)
                  and all(abs(vd['quota'] - round(c['quota_base'] - cell['winner']['quota_base'], 4)) <= 0.0004
                          and vd['net_ec'] == c['delta_to_winner']
                          and vd['net_ec'] == round(c['ec'] - cell['winner']['ec'], 4)
                          and abs(vd['net_rank_ec'] - round(c['rank_ec'] - cell['winner']['rank_ec'], 4)) <= 0.0002
                          and abs(vd['burn_credit'] - round(-(c['burn_credit'] - cell['winner']['burn_credit']), 4)) <= 0.0004
                          and abs(vd['trial_credit'] - round(-(c['trial_credit'] - cell['winner']['trial_credit']), 4)) <= 0.00001
                          and all(abs(vd[k] - round(c['ec_breakdown'][k] - cell['winner']['ec_breakdown'][k], 4)) <= 0.0004
                                  for k in five)
                          and abs(sum(vd[k] for k in six + ('burn_credit',)) - vd['net_ec']) <= 0.00001
                          and abs(vd['net_rank_ec'] - (vd['net_ec'] + vd['trial_credit'])) <= 0.00001
                          for cell in multi_cells for c in cell['candidates'][1:]
                          for vd in [c['vs_winner_delta']]))

            orig_eval_routing = evaluate_routing

            def make_nudge_eval(delta, engine='ec'):
                def _wrapped(*args, **kw):
                    res = orig_eval_routing(*args, **kw)
                    if kw.get('complexity_tier') == 'L2':
                        role_obj = res['roles']['project-coding']
                        ranked = role_obj[engine]['ranked']
                        by_pair = {c['pair_id']: c for c in role_obj['candidates']}
                        w_pid = ranked[0]
                        w_c = by_pair[w_pid]
                        second_pid = next((pid for pid in ranked[1:]
                                           if by_pair[pid]['agent_id'] != w_c['agent_id']), None)
                        if second_pid is not None:
                            ranked.remove(second_pid)
                            ranked.insert(1, second_pid)
                            c2 = by_pair[second_pid]
                            new_ec = w_c['ec']['unsubsidized_total'] + delta
                            c2['ec']['unsubsidized_total'] = new_ec
                            c2['ec']['rank_total'] = new_ec
                            c2['ec']['total'] = max(0.01, new_ec)
                            c2['expected_cost'] = new_ec
                            # Force the original winner to win reset-horizon ties so
                            # positive and slightly-negative delta rendering are exercised.
                            w_c['reset_bucket'], c2['reset_bucket'] = 0.0, 7.0
                            refreshed = decide(
                                role_obj['decision']['request'],
                                role_obj['decision']['eligible_candidates'],
                                policy=res['policy'], snapshot='near-tie-fixture',
                                gated_out=role_obj['decision']['gated_out'])
                            role_obj['decision'] = refreshed
                            role_obj['candidates'] = refreshed['eligible_candidates']
                            role_obj['ec']['ranked'] = [c['pair_id'] for c in refreshed['ordered_candidates']]
                            role_obj['ec']['winner'] = (refreshed['ordered_candidates'][0]['pair_id']
                                                        if refreshed['ordered_candidates'] else None)
                    return res
                return _wrapped

            nt_base = orig_eval_routing(l_budget, reg, policy=l_base_pol,
                                        complexity_tier='L2', now=now)
            nt_band = nt_base['roles']['project-coding']['decision']['near_tie_band']
            nt_results = []
            for _offset in (nt_band, nt_band + 0.0001, -nt_band / 2):
                with patch.dict(globals(), {'evaluate_routing': make_nudge_eval(_offset)}):
                    _lad_nt = build_dispatch_ladder(l_budget, reg, policy=l_base_pol, now=now)
                nt_results.append(_lad_nt['grid']['L2']['project-coding']['candidates'][1])
            check('ladder: anchored EC near-tie band handles boundary, outside and slightly-negative deltas',
                  nt_results[0]['rank'] == 2 and nt_results[0]['delta_to_winner'] == round(nt_band, 4)
                  and nt_results[0]['near_tie'] is True and nt_results[0]['is_winner'] is False
                  and nt_results[0]['vs_winner_delta']['net_ec'] == round(nt_band, 4)
                  and nt_results[1]['near_tie'] is False
                  and nt_results[2]['delta_to_winner'] < 0 and nt_results[2]['near_tie'] is True
                  and 'near-tie EC' in nt_results[2]['diff_explanation'])

            # Regression P2 #1: negative EC delta (-0.20) under expected_loss -> near_tie False.
            loss_pol = _merge(l_base_pol, {'live_engine': 'expected_loss'})
            with patch.dict(globals(), {'evaluate_routing': make_nudge_eval(-0.20, engine='loss')}):
                lad_loss_neg = build_dispatch_ladder(l_budget, reg, policy=loss_pol, now=now)
            neg_cell = lad_loss_neg['grid']['L2']['project-coding']
            neg_cand = neg_cell['candidates'][0]
            check('ladder: legacy expected_loss still lets a 0.20-lower-EC candidate win outright',
                  lad_loss_neg['live_engine'] == 'expected_cost'
                  and neg_cand['rank'] == 1 and neg_cand['is_winner']
                  and neg_cand['ec'] == min(c['ec'] for c in neg_cell['candidates'])
                  and neg_cand['near_tie'] is False)

            # Regression P1 #1: burst-guarded pool (30% left, lambda=2.0667) never inverts ec_base < ec.
            l_snap['pools']['p_sonnet'].update(burst_guarded=True, window_5h_rem_pct=30.0)
            l_snap['pools']['p_k31'].update(burst_guarded=True, window_5h_rem_pct=30.0)
            try:
                lad_burst = build_dispatch_ladder(l_budget, reg, policy=l_base_pol, now=now)
                lad_burst_sim = build_dispatch_ladder(l_budget, reg, policy=l_base_pol,
                                                      simulate_no_burn=True, now=now)
            finally:
                l_snap['pools']['p_sonnet'].pop('burst_guarded', None)
                l_snap['pools']['p_sonnet'].pop('window_5h_rem_pct', None)
                l_snap['pools']['p_k31'].pop('burst_guarded', None)
                l_snap['pools']['p_k31'].pop('window_5h_rem_pct', None)
            burst_cands = [c for t in lad_burst['grid'].values() for cell in t.values()
                           for c in cell['candidates'] if c['pool'] in ('p_sonnet', 'p_k31')
                           and cell['role'] != 'review']
            all_burst_cands = [c for t in lad_burst['grid'].values() for cell in t.values()
                               for c in cell['candidates']]
            burst_sim_cands = [c for t in lad_burst_sim['grid'].values() for cell in t.values()
                               for c in cell['candidates']]
            check('ladder: burst-guarded pool (30% left, lambda=2.0667) keeps ec_base >= ec and zero burn_credit',
                  len(burst_cands) > 0
                  and all(c['lambda_pool'] == c['lambda_normal'] == 2.066667 for c in burst_cands)
                  and all(c['ec_base'] >= c['ec'] and c['ec_base'] == c['ec']
                          and c['burn_credit'] == 0.0
                          for c in burst_cands)
                  and all(c['ec_base'] >= c['ec'] and c['burn_credit'] >= 0.0 for c in all_burst_cands)
                  and all(c['ec_base'] == c['ec'] and c['burn_credit'] == 0.0 for c in burst_sim_cands))

            # Regression P1 #2: asymmetric burn + auto_trial credit reconcile without double-count.
            asym_pol = _merge(l_base_pol, {
                'auto_trial': {'enabled': True, 'roles': ['project-coding', 'scout', 'fast-task'],
                               'max_n': 50, 'bonus_usd': 0.35, 'bonus_loss': 5.0,
                               'exclude_agents': ['opus', 'sol2']},
            })
            l_snap['pools']['p_sonnet'].update(burning)
            try:
                lad_asym = build_dispatch_ladder(l_budget, reg, policy=asym_pol, now=now)
            finally:
                l_snap['pools']['p_sonnet'].update(not_burning)
            asym_cells = [cell for t in lad_asym['grid'].values() for cell in t.values()
                          if cell['applicable'] and cell['candidates']]
            asym_pairs = [(cell, c) for cell in asym_cells for c in cell['candidates'][1:]]
            burn_adv_pairs = [(cell, c) for cell, c in asym_pairs
                              if cell['winner']['burn_credit'] > c['burn_credit']]
            trial_adv_pairs = [(cell, c) for cell, c in asym_pairs
                               if cell['winner']['trial_credit'] > c['trial_credit']]
            trial_cand_pairs = [(cell, c) for cell, c in asym_pairs if c['trial_credit'] > 0]
            check('ladder: asymmetric burn reconciles without trial credit or double subtraction',
                  len(asym_pairs) > 0 and len(burn_adv_pairs) > 0 and not trial_cand_pairs and not trial_adv_pairs
                  and all(abs(vd['quota'] - round(c['quota_base'] - cell['winner']['quota_base'], 4)) <= 0.0004
                          and abs(vd['burn_credit'] - round(-(c['burn_credit'] - cell['winner']['burn_credit']), 4)) <= 0.0004
                          and abs(vd['trial_credit'] - round(-(c['trial_credit'] - cell['winner']['trial_credit']), 4)) <= 0.00001
                          and vd['net_ec'] == round(c['ec'] - cell['winner']['ec'], 4)
                          and abs(vd['net_rank_ec'] - round(c['rank_ec'] - cell['winner']['rank_ec'], 4)) <= 0.0002
                          and abs(sum(vd[k] for k in six + ('burn_credit',)) - vd['net_ec']) <= 0.00001
                          and abs(vd['net_rank_ec'] - (vd['net_ec'] + vd['trial_credit'])) <= 0.00001
                          for cell, c in asym_pairs for vd in [c['vs_winner_delta']])
                  and all(vd['burn_credit'] > 0 for _, c in burn_adv_pairs for vd in [c['vs_winner_delta']])
                  and all(vd['trial_credit'] == 0 for _, c in asym_pairs for vd in [c['vs_winner_delta']])
                  # Pre-burn quota delta excludes live burn discount (no double-subtract).
                  and any(abs(vd['quota'] - round(c['ec_breakdown']['quota'] - cell['winner']['ec_breakdown']['quota'], 4)) > 0.01
                          for cell, c in asym_pairs for vd in [c['vs_winner_delta']] if c['burn_credit'] > 0 or cell['winner']['burn_credit'] > 0))

            # Variant deduplication: never pool n across thinking variants of one agent.
            saved_l_rows = list(l_rows)
            try:
                for _i in range(16):
                    l_rows.append(dict(
                        agent_id='haiku', thinking='low', role='scout', complexity_tier='L1',
                        ts=now - 300 - _i, run_id='hl' + str(_i), exit_class='ok', exit_code=0,
                        outcome='clean', outcome_source='user', duration_s=18.0, cost_api_eq=0.04))
                l_rows.append(dict(
                    agent_id='haiku', thinking='high', role='scout', complexity_tier='L1',
                    ts=now - 10, run_id='hh0', exit_class='ok', exit_code=0,
                    outcome='clean', outcome_source='user', duration_s=95.0, cost_api_eq=0.6))
                lad_var = build_dispatch_ladder(l_budget, reg, policy=l_base_pol, now=now)
                raw_l1 = orig_eval_routing(l_budget, reg, policy=l_base_pol, complexity_tier='L1', now=now)
            finally:
                l_rows[:] = saved_l_rows
            raw_l1_by_pair = {c['pair_id']: c for c in raw_l1['roles']['scout']['candidates']}
            h_entries = [c for c in lad_var['grid']['L1']['scout']['candidates']
                         if c['agent_id'] == 'haiku']
            h_agent = ladder_agent(lad_var, 'haiku')
            check('ladder: preserves all authoritative thinking pairs per agent with exact own n/p_clean/duration',
                  len(h_entries) == 2
                  and {e['thinking'] for e in h_entries} == {'low', 'high'}
                  and all(e['n'] == (16 if e['thinking'] == 'low' else 1) for e in h_entries)
                  and all(e['pair_id'] == 'haiku:' + e['thinking'] for e in h_entries)
                  and all(e['p_clean'] == raw_l1_by_pair[e['pair_id']]['p_clean'] for e in h_entries)
                  and all(e['est_dur_s'] == raw_l1_by_pair[e['pair_id']]['est_dur_s'] for e in h_entries)
                  and h_agent['cells']['L1:scout']['pair_id'] == 'haiku:low'
                  and h_agent['cells']['L1:scout']['local_run_count'] == 16)

            # Manual pin: is_active tracks active dispatch winner separately from rank-1 is_winner.
            pin_pair = lad['grid']['L2']['project-coding']['runner_up']['pair_id']
            pin_pol = _merge(l_base_pol, {'mode': 'manual',
                                          'role_overrides': {'project-coding': {'pin': pin_pair}}})
            lad_pin = build_dispatch_ladder(l_budget, reg, policy=pin_pol, now=now)
            pc_pin_cell = lad_pin['grid']['L2']['project-coding']
            pc_pin_cand = next(c for c in pc_pin_cell['candidates'] if c['pair_id'] == pin_pair)
            check('ladder: pinned, is_pinned and is_active reflect pin separately from rank-1 winner',
                  pc_pin_cell['pinned'] == pin_pair and pc_pin_cell['active_winner_pair_id'] == pin_pair
                  and pc_pin_cand['is_pinned'] is True and pc_pin_cand['is_active'] is True
                  and pc_pin_cand['is_winner'] is False and pc_pin_cand['rank'] > 1
                  and pc_pin_cell['winner']['is_winner'] is True
                  and pc_pin_cell['winner']['is_active'] is False
                  and all((c['is_pinned'] == (c['pair_id'] == pin_pair))
                          for c in pc_pin_cell['candidates']))

            # Custom role weighting plus legacy expected_loss -> authoritative EC migration.
            l_custom_pol = _merge(l_base_pol, {
                'live_engine': 'expected_loss',
                'custom_roles': {'data-audit': {
                    'label': 'Data Audit', 'mode': 'read-only', 'min_tier': 2,
                    'deadline_s': 150, 'inherit_from': 'review'}},
            })
            lad_cust = build_dispatch_ladder(l_budget, reg, policy=l_custom_pol, now=now)
            raw_loss_l1 = orig_eval_routing(l_budget, reg, policy=l_custom_pol,
                                            complexity_tier='L1', now=now)
            expected_ec_pairs = list(raw_loss_l1['roles']['scout']['ec']['ranked'])
            got_loss_pairs = [c['pair_id'] for c in lad_cust['grid']['L1']['scout']['candidates']]
            check('ladder: custom roles join coverage and legacy expected_loss still orders cells by EC',
                  [r['id'] for r in lad_cust['roles']][-1] == 'data-audit'
                  and lad_cust['roles'][-1]['floor'] == 'L2'
                  and lad_cust['live_engine'] == 'expected_cost'
                  and lad_cust['grid']['L1']['data-audit']['applicable'] is False
                  and lad_cust['grid']['L2']['data-audit']['applicable'] is True
                  and 'L2:data-audit' in lad_cust['reliability_order']
                  and 'L1:data-audit' not in lad_cust['reliability_order']
                  and all(a['total_cells'] == 14 for a in lad_cust['agents'])
                  and got_loss_pairs == expected_ec_pairs)

            # Shared prepared inputs: one load, bit-identical output, untouched snapshot.
            def unprepared_eval(*args, _prepared=None, **kw):
                return orig_eval_routing(*args, **kw)

            l_counts = {}

            def counted(name):
                loader = getattr(l_budget, name)

                def load(*args, **kw):
                    l_counts[name] = l_counts.get(name, 0) + 1
                    return loader(*args, **kw)
                return load

            l_loaders = ('get_snapshot', 'evaluate_budget', 'load_runs', 'load_outcomes', 'load_prices')
            l_counting = SimpleNamespace(**{name: counted(name) for name in l_loaders})
            prep_pol = _merge(l_custom_pol, {'mode': 'manual', 'blind_spot_review': True, 'usd_cny_rate': None,
                                             'role_overrides': {'project-coding': {'pin': pin_pair}}})
            prep_inputs = dict(conv_id='prep-conv', now=now, live_fx={'rate': 7.1, 'source': 'fixture'},
                               observed_30d_api_usd={'p_sonnet': 900.0},
                               observed_30d_main_api_usd={'p_opus': 40.0})
            prep_same, prep_counts, eager_counts = [], [], []
            l_snap['pools']['p_sonnet'].update(burning)
            try:
                for _pol, _sim in ((l_base_pol, False), (l_base_pol, True), (prep_pol, False), (asym_pol, False)):
                    l_counts.clear()
                    shared = build_dispatch_ladder(l_counting, reg, policy=_pol, simulate_no_burn=_sim, **prep_inputs)
                    prep_counts.append(dict(l_counts))
                    l_counts.clear()
                    with patch.dict(globals(), {'evaluate_routing': unprepared_eval}):
                        eager = build_dispatch_ladder(l_counting, reg, policy=_pol, simulate_no_burn=_sim, **prep_inputs)
                    eager_counts.append(dict(l_counts))
                    prep_same.append(json.dumps(shared) == json.dumps(eager))
                snapshot_inputs = prepare_routing_inputs(l_budget, reg, policy=prep_pol, **prep_inputs)
                frozen_inputs = copy.deepcopy(snapshot_inputs)
                tier_same = []
                for _tier in ('', 'L1', 'L2', 'L3', 'L4'):
                    for _extra in ({}, {'role_overrides': {'review': {'deadline_s': 77}}}):
                        via_prepared = evaluate_routing(l_budget, reg, complexity_tier=_tier,
                                                        _prepared=snapshot_inputs, **_extra)
                        direct = evaluate_routing(l_budget, reg, policy=prep_pol, complexity_tier=_tier,
                                                  **prep_inputs, **_extra)
                        tier_same.append(json.dumps(via_prepared) == json.dumps(direct))
                        via_prepared['policy']['role_overrides'].clear()
            finally:
                l_snap['pools']['p_sonnet'].update(not_burning)
            check('ladder: shared prepared inputs are bit-identical to loading every tier separately',
                  len(prep_same) == 4 and all(prep_same))
            check('ladder: prepared inputs load ledger, outcomes, prices and budget exactly once for all tiers',
                  all(counts == dict.fromkeys(l_loaders, 1) for counts in prep_counts)
                  and all(counts == dict.fromkeys(l_loaders, 6) for counts in eager_counts))
            check('evaluate_routing: _prepared matches a direct call per tier and never mutates the shared snapshot',
                  len(tier_same) == 10 and all(tier_same) and snapshot_inputs == frozen_inputs)

            with patch.object(json, 'dumps', wraps=json.dumps) as dumps_spy:
                def strict_checks(key):
                    # 'role_order' marks an evaluation payload, 'grid' the finished ladder.
                    return sum(isinstance(c.args[0], dict) and key in c.args[0] and c.kwargs == {'allow_nan': False}
                               for c in dumps_spy.call_args_list)

                evaluate_routing(l_budget, reg, _prepared=dict(snapshot_inputs, validate_json=False))
                skipped = strict_checks('role_order')
                evaluate_routing(l_budget, reg, _prepared=snapshot_inputs)
                validated = strict_checks('role_order')
                dumps_spy.reset_mock()
                build_dispatch_ladder(l_budget, reg, policy=l_base_pol, now=now)
                ladder_checks = strict_checks('role_order'), strict_checks('grid')
            check('ladder: per-tier JSON validation is skipped while the final payload is still checked',
                  skipped == 0 and validated == 1 and ladder_checks == (0, 1))

        # Additive L0 Lookup tier and weak micro_bench prior hints (strictly isolated temp dirs).
        l0_budget_dir = os.path.join(td, 'l0_micro_bench_budget')
        os.makedirs(l0_budget_dir, exist_ok=True)
        l0_bench_path = os.path.join(l0_budget_dir, 'benchmarks.jsonl')
        l0_rows = []
        l0_snap = copy.deepcopy(snap)
        l0_prices = copy.deepcopy(prices)

        def _l0_budget():
            return SimpleNamespace(
                get_snapshot=lambda **kw: copy.deepcopy(l0_snap),
                evaluate_budget=lambda s, **kw: dict(pools=s['pools'], gate_pool=None, stale=False),
                load_runs=lambda **kw: copy.deepcopy(l0_rows),
                load_outcomes=lambda: {},
                load_prices=lambda: copy.deepcopy(l0_prices),
                _budget_dir=lambda: l0_budget_dir)

        def _l0_cand(result, pair):
            view = result['roles']['scout']
            return next(c for c in list(view['candidates']) + list(view['gated_out'])
                        if c['pair_id'] == pair)

        def _l0_scout_eval(bmod):
            return evaluate_routing(bmod, reg, complexity_tier='L0', only_roles=['scout'],
                                    policy=copy.deepcopy(base), now=now)

        def _write_bench(records):
            with open(l0_bench_path, 'w', encoding='utf-8') as _bf:
                for _r in records:
                    _bf.write((_r if isinstance(_r, str) else json.dumps(_r)) + '\n')

        def _bench_rec(aid='haiku', thinking='high', score=0.96, tier='L0', ts=None, pw=2.0):
            return {'ev': 'micro_bench', 'agent_id': aid, 'model': registry['agents'][aid]['model'], 'thinking': thinking,
                    'pack_version': _load_benchmark_pack_version(),
                    'ts': float(now - 10 if ts is None else ts), 'max_tier': 'L1',
                    'recommended_role_tiers': {'scout': 1},
                    'scores_by_tier': {tier: score} if tier is not None else {},
                    'latency_s': {'L0': 2.0}, 'passed': 10, 'total': 10,
                    'prior_weight': pw, 'status': 'calibrated_hint'}

        check('L0 policy tables and defaults/routing.json decision_policy expose L0 without altering L1-L4',
              QUALITY_DELTA.get('L0') is None and BURN_MIN.get('L0') == 0.50
              and BAD_OUTCOME_MULTIPLIER.get('L0') == 0.50
              and QUALITY_DELTA['L1'] is None and BURN_MIN['L1'] == 0.58 and BAD_OUTCOME_MULTIPLIER['L4'] == 2.0
              and fleet_metrics.COMPLEXITY_TIERS == ('L1', 'L2', 'L3', 'L4')
              and fleet_metrics.ALL_COMPLEXITY_TIERS == ('L0', 'L1', 'L2', 'L3', 'L4')
              and _defaults()['decision_policy']['quality_delta']['L0'] is None
              and _defaults()['decision_policy']['burn_min']['L0'] == 0.50
              and _defaults()['decision_policy']['bad_outcome_multiplier']['L0'] == 0.50)

        l0_b = _l0_budget()
        l0_plan = plan_for_role(l0_b, reg, 'scout', complexity_tier='L0', now=now)
        check('L0 scout plan succeeds and prefers lightweight Tier-1 model cleanly',
              l0_plan['ok'] is True and l0_plan['status'] == 'ready'
              and l0_plan['complexity_tier'] == 'L0'
              and l0_plan['winner']['tier'] == 1
              and l0_plan['winner']['micro_bench_score'] is None
              and '--complexity-tier L0' in (l0_plan['suggested_cmd'] or ''))

        def _plan_floor_err(role_name):
            try:
                plan_for_role(l0_b, reg, role_name, complexity_tier='L0', now=now)
            except ValueError as _exc:
                return str(_exc)
            return None

        check('L0 explicit plan/eval rejects non-scout canonical roles under floor',
              _plan_floor_err('project-coding') == "complexity_tier 'L0' is below role 'project-coding' floor 'L2'"
              and _plan_floor_err('review') == "complexity_tier 'L0' is below role 'review' floor 'L3'"
              and _plan_floor_err('fast-task') == "complexity_tier 'L0' is below role 'fast-task' floor 'L1'")
        l0_all_eval = evaluate_routing(l0_b, reg, complexity_tier='L0', policy=copy.deepcopy(base), now=now)
        check('evaluate_routing L0 marks scout applicable and non-scout canonical roles inapplicable',
              l0_all_eval.get('complexity_tier') == 'L0'
              and l0_all_eval['roles']['scout']['tier_applicable'] is True
              and all(l0_all_eval['roles'][r]['tier_applicable'] is False and l0_all_eval['roles'][r]['winner']['pair_id'] is None
                      for r in ('fast-task', 'project-coding', 'review', 'advisor')))

        lad_l0_check = build_dispatch_ladder(l0_b, reg, now=now)
        check('build_dispatch_ladder keeps exact 4x5 L1-L4 grid contract without L0',
              [t['id'] for t in lad_l0_check['tiers']] == ['L1', 'L2', 'L3', 'L4']
              and set(lad_l0_check['grid']) == {'L1', 'L2', 'L3', 'L4'}
              and all(set(lad_l0_check['grid'][t]) == set(ROLES) and len(lad_l0_check['grid'][t]) == 5
                      for t in ('L1', 'L2', 'L3', 'L4')))
        fb_l0 = pick_quota_fallback(l0_b, reg, role='scout', complexity_tier='L0', now=now)
        check('fallback accepts L0 for scout and gates invalid tiers cleanly',
              fb_l0.get('ok') is True and fb_l0.get('complexity_tier') == 'L0'
              and fb_l0.get('min_tier') == 1 and fb_l0.get('tier') == 1
              and pick_quota_fallback(l0_b, reg, role='scout', complexity_tier='L5', now=now).get('ok') is False)
        import io as _l0_io
        from contextlib import redirect_stdout as _l0_redir_out, redirect_stderr as _l0_redir_err
        _l0_cli_buf = _l0_io.StringIO()
        with patch.object(sys, 'argv', ['agent-routing.py', 'plan', '--role', 'scout',
                                        '--complexity-tier', 'L0', '--json']), _l0_redir_out(_l0_cli_buf):
            _l0_cli_rc = main()
        _l0_cli_bad_rc = None
        with patch.object(sys, 'argv', ['agent-routing.py', 'fallback', '--complexity-tier', 'L5']), \
                _l0_redir_out(_l0_io.StringIO()), _l0_redir_err(_l0_io.StringIO()):
            try:
                main()
            except SystemExit as _l0_se:
                _l0_cli_bad_rc = _l0_se.code
        check('CLI plan/fallback --complexity-tier accept L0 and still reject L5',
              _l0_cli_rc == 0 and json.loads(_l0_cli_buf.getvalue())['complexity_tier'] == 'L0'
              and _l0_cli_bad_rc == 2)

        check('micro_bench loader fails open to {} on absent file, missing _budget_dir and malformed file',
              _load_micro_bench_hints(l0_b) == {}
              and _load_micro_bench_hints(budget) == {})
        _base_no_file_c = _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')
        _base_prior_p = _base_no_file_c['p_mean']
        check('absent benchmarks.jsonl keeps exact starter prior and micro_bench_score None',
              _base_no_file_c['micro_bench_score'] is None
              and _base_no_file_c['local_rated_count'] == 0
              and math.isclose(_base_prior_p, TIER_PRIORS[1], rel_tol=0, abs_tol=0.01))
        _write_bench(['{not-valid-json', '{"broken":'])
        check('malformed benchmarks.jsonl fails open to {} and leaves p_mean untouched',
              _load_micro_bench_hints(l0_b) == {}
              and _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')['p_mean'] == _base_prior_p)

        _write_bench([_bench_rec(ts=now - 50, score=0.10), _bench_rec(ts=now - 10, score=0.96),
                      _bench_rec(thinking='low', ts=now - 5, score=0.55)])
        _hints_multi = _load_micro_bench_hints(l0_b)
        _c_up = _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')
        _expected_up = (PRIOR_WEIGHT * _base_prior_p + 2.0 * 0.96) / (PRIOR_WEIGHT + 2.0)
        check('micro_bench loader picks latest exact arm without falling back to a different effort',
              _micro_bench_hint(_hints_multi, 'haiku', registry['agents']['haiku']['model'], 'high')['scores_by_tier']['L0'] == 0.96
              and _micro_bench_hint(_hints_multi, 'haiku', registry['agents']['haiku']['model'], 'medium') is None
              and _micro_bench_hint(_hints_multi, 'haiku', registry['agents']['haiku']['model'], 'low')['scores_by_tier']['L0'] == 0.55)
        check('micro_bench high score nudges unrated starter p_mean up with exact weak blend formula',
              _c_up['micro_bench_score'] == 0.96 and _c_up['p_mean'] > _base_prior_p
              and math.isclose(_c_up['p_mean'], _expected_up, rel_tol=0, abs_tol=1e-12)
              and _c_up['local_rated_count'] == 0 and _c_up['clean_count'] == 0
              and _c_up['evidence_group'] == 'estimated' and _c_up['evidence'] == 'prior'
              and _c_up['quality_n_eff'] == PRIOR_WEIGHT and _c_up['p_lower'] < _c_up['p_mean']
              and _c_up['p_safe'] <= _c_up['p_mean'])

        _write_bench([_bench_rec(score=0.20)])
        _c_dn = _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')
        _expected_dn = (PRIOR_WEIGHT * _base_prior_p + 2.0 * 0.20) / (PRIOR_WEIGHT + 2.0)
        check('micro_bench low score nudges p_mean down with the fixed weak prior weight',
              _c_dn['micro_bench_score'] == 0.20 and _c_dn['p_mean'] < _base_prior_p
              and math.isclose(_c_dn['p_mean'], _expected_dn, rel_tol=0, abs_tol=1e-12)
              and _c_dn['evidence_group'] == 'estimated')
        for _pw in (99.0, 0.05, True, '2.0', None):
            _write_bench([_bench_rec(score=0.20, pw=_pw)])
            _c_pw = _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')
            check(f'micro_bench record with off-contract prior_weight={_pw!r} is rejected',
                  _c_pw['micro_bench_score'] is None and _c_pw['p_mean'] == _base_prior_p)

        for _bad_score in (True, '0.99', -0.1, 1.2, None):
            _write_bench([_bench_rec(score=_bad_score)])
            _c_bad = _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')
            check(f'non-numeric or out-of-range micro_bench score {_bad_score!r} is ignored',
                  _c_bad['micro_bench_score'] is None and _c_bad['p_mean'] == _base_prior_p)
        _write_bench([_bench_rec(score=0.99, tier='L1')])
        check('micro_bench score for a different complexity_tier is not applied',
              _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')['micro_bench_score'] is None
              and _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')['p_mean'] == _base_prior_p)

        _write_bench([_bench_rec(score=0.99)])
        l0_rows.append(dict(run_id='l0-local-rated-1', agent_id='haiku', thinking='high', role='scout',
                           ts=now - 1, exit_class='ok', exit_code=0, outcome='clean',
                           outcome_source='user', duration_s=12, complexity_tier='L0', adapter='claude'))
        _c_rated_with_hint = _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')
        os.unlink(l0_bench_path)
        _c_rated_no_hint = _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')
        check('micro_bench hint stops affecting p_mean once local ratings exist',
              _c_rated_with_hint['local_rated_count'] == 1
              and _c_rated_with_hint['micro_bench_score'] is None
              and math.isclose(_c_rated_with_hint['p_mean'], _c_rated_no_hint['p_mean'], rel_tol=0, abs_tol=1e-12)
              and not math.isclose(_c_rated_with_hint['p_mean'], _base_prior_p, rel_tol=0, abs_tol=1e-6))

        # Round-1 audit: pack/model/arm compatibility and safe snapshot loading.
        l0_rows.clear()
        bench_model = registry['agents']['haiku']['model']
        current_pack = _load_benchmark_pack_version()
        generic = _bench_rec(thinking='default', score=0.25, ts=now)
        exact = dict(_bench_rec(score=0.91, ts=now - 20), model='  ' + bench_model.upper() + '  ')
        _write_bench([generic, exact, '{torn-json', _bench_rec(score=0.12, ts=now - 40),
                      dict(_bench_rec(score=0.01, ts=now + 1), model='other-model'),
                      dict(_bench_rec(score=0.02, ts=now + 2), model=None),
                      dict(_bench_rec(score=0.03, ts=now + 3), pack_version='other-pack'),
                      dict(_bench_rec(score=0.04, ts=now + 4), pack_version=None)])
        compat_hints = _load_micro_bench_hints(l0_b, current_pack)
        check('benchmark exact arm ignores newer default-arm, mismatched model/pack, and malformed lines',
              _micro_bench_hint(compat_hints, 'haiku', bench_model, ' HIGH ')['scores_by_tier']['L0'] == 0.91
              and _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')['micro_bench_score'] == 0.91)
        check('default-arm record never stands in for an unmeasured explicit arm',
              all(_micro_bench_hint(compat_hints, 'haiku', bench_model, arm) is None
                  for arm in ('none', 'low', 'medium', 'xhigh'))
              and _micro_bench_hint(compat_hints, 'haiku', bench_model, 'default')['scores_by_tier']['L0'] == 0.25)
        _write_bench([dict(exact, ts=now), dict(generic, ts=now - 50)])
        check('older default-arm record cannot shadow newer exact arm',
              _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')['micro_bench_score'] == 0.91)
        _write_bench([_bench_rec(thinking='off', score=0.85),
                      _bench_rec(thinking='default', score=0.30, ts=now),
                      {k: v for k, v in _bench_rec(score=0.40, ts=now + 1).items() if k != 'thinking'},
                      _bench_rec(thinking='', score=0.41, ts=now + 1)])
        arm_hints = _load_micro_bench_hints(l0_b, current_pack)
        check('blank/default arm is distinct from the explicit none arm and from explicit efforts',
              all(_micro_bench_hint(arm_hints, 'haiku', bench_model, arm)['scores_by_tier']['L0'] == 0.85
                  for arm in ('none', 'off', ' OFF '))
              and all(_micro_bench_hint(arm_hints, 'haiku', bench_model, arm)['scores_by_tier']['L0'] == 0.30
                      for arm in ('', None, 'default', ' Default '))
              and _micro_bench_hint(arm_hints, 'haiku', bench_model, 'high') is None)
        _write_bench([_bench_rec(thinking='none', score=0.85)])
        check('explicit none record does not leak into the blank/default arm',
              _micro_bench_hint(_load_micro_bench_hints(l0_b, current_pack), 'haiku', bench_model, '') is None)

        # Strict arm isolation, end to end: only the measured arm may move at all.
        os.unlink(l0_bench_path)
        arm_registry = copy.deepcopy(registry)
        arm_registry['agents']['haiku']['thinking_levels'] = ['', 'none', 'low', 'high', 'xhigh']

        def _arm_view():
            with patch.object(reg, 'load_registry', return_value=copy.deepcopy(arm_registry)):
                result = _l0_scout_eval(l0_b)
            return {arm: _l0_cand(result, 'haiku:' + arm) for arm in ('', 'none', 'low', 'high', 'xhigh')}

        def _moved(before, after):
            return {arm for arm in before
                    if (before[arm]['p_mean'], before[arm]['p_safe'], before[arm]['micro_bench_score'])
                    != (after[arm]['p_mean'], after[arm]['p_safe'], after[arm]['micro_bench_score'])}

        arm_base = _arm_view()
        for rec_arm, only_arm in (('xhigh', 'xhigh'), ('default', ''), ('none', 'none'), ('off', 'none')):
            _write_bench([_bench_rec(thinking=rec_arm, score=1.0)])
            check(f'micro_bench {rec_arm}-only pass leaves every other thinking arm numerically unchanged',
                  _moved(arm_base, _arm_view()) == {only_arm})

        def _high_score():
            return _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')['micro_bench_score']

        _write_bench([dict(_bench_rec(), model_resolved='some-newer-model')])
        _c_stale = _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')
        check('stale model_resolved is ignored even when the model alias still matches',
              _c_stale['micro_bench_score'] is None and _c_stale['p_mean'] == _base_prior_p)
        for _resolved in ('  ' + bench_model.upper() + ' ', None):
            _write_bench([dict(_bench_rec(), model_resolved=_resolved)])
            check(f'matching or unrecorded model_resolved={_resolved!r} keeps the hint', _high_score() == 0.96)

        _write_bench([_bench_rec(score=0.50, ts=now - 60), dict(_bench_rec(score=1.0), timed_out_tiers=['L0'])])
        _c_timeout = _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')
        check('timed-out requested tier is never hinted, whatever its recorded score',
              _c_timeout['micro_bench_score'] is None and _c_timeout['p_mean'] == _base_prior_p)
        _write_bench([dict(_bench_rec(), timed_out_tiers=['L3', 'L4'])])
        check('timeouts on other tiers do not hide the measured tier', _high_score() == 0.96)

        # No requested tier: the role anchor decides which score/timeout applies.
        def _anchor_score(record):
            _write_bench([record])
            result = evaluate_routing(l0_b, reg, only_roles=['scout'], policy=copy.deepcopy(base), now=now)
            return _l0_cand(result, 'haiku:high')['micro_bench_score']

        anchor = fleet_metrics.derive_complexity_tier(ROLES['scout'], role='scout', specialty='')
        check('role anchor tier is hinted when measured and excluded when timed out',
              _anchor_score(_bench_rec(score=0.90, tier=anchor)) == 0.90
              and _anchor_score(dict(_bench_rec(score=0.90, tier=anchor), timed_out_tiers=[anchor])) is None)

        external_rows = [
            {'ev': 'external_hint', 'agent_id': 'haiku', 'source': 'artificial_analysis', 'ts': float(now),
             'coding_score': 99.0, 'tps': 500.0, 'ttft_s': 0.1, 'note': f'pack_version={current_pack}',
             'prior_weight': 2.0},
            {'ev': 'external_ref', 'agent_id': 'haiku', 'source': 'swe_bench_pro', 'snapshot_id': 'snap-1',
             'row_key': 'row', 'model_label': bench_model, 'effort': 'high', 'harness': 'h', 'score': 99.0,
             'ci95': None, 'match': 'exact', 'ts': float(now)},
            dict(_bench_rec(score=1.0, ts=now), ev='external_hint'),
            dict(_bench_rec(score=1.0, ts=now), ev='external_ref')]
        os.unlink(l0_bench_path)
        no_external = _l0_scout_eval(l0_b)
        _write_bench(external_rows)
        check('external_hint and external_ref have zero routing effect',
              _load_micro_bench_hints(l0_b, current_pack) == {}
              and _l0_scout_eval(l0_b)['roles'] == no_external['roles'])
        _write_bench([_bench_rec()])
        micro_only = _l0_scout_eval(l0_b)
        _write_bench([_bench_rec(), *external_rows])
        check('external rows do not alter an existing micro_bench hint',
              _l0_scout_eval(l0_b)['roles'] == micro_only['roles'] and _high_score() == 0.96)

        optional = dict(model_resolved=bench_model, adapter='claude', timeout_s=90.0, timed_out_tiers=['L4'],
                        run_ids={'L0': 'run-1'}, cost_api_eq=0.25)
        check('strict micro_bench schema accepts every optional key alone, together, or as null',
              set(optional) == MICRO_OPTIONAL_KEYS and _valid_micro_bench(_bench_rec())
              and _valid_micro_bench(dict(_bench_rec(), **optional))
              and all(_valid_micro_bench(dict(_bench_rec(), **{k: v})) for k, v in optional.items())
              and all(_valid_micro_bench(dict(_bench_rec(), **{k: None}))
                      for k in ('model_resolved', 'adapter', 'timeout_s', 'cost_api_eq')))
        malformed = [dict(_bench_rec(score=0.01, ts=now), **bad) for bad in (
            {'model_resolved': 7}, {'model_resolved': ' '}, {'adapter': []},
            {'timeout_s': 0}, {'timeout_s': True}, {'timeout_s': math.inf}, {'timeout_s': 10 ** 400},
            {'timed_out_tiers': None}, {'timed_out_tiers': 'L0'}, {'timed_out_tiers': ['L9']},
            {'timed_out_tiers': [['L0']]}, {'run_ids': []}, {'run_ids': {'L0': 7}}, {'run_ids': {'L9': 'x'}},
            {'cost_api_eq': -0.1}, {'cost_api_eq': math.nan}, {'cost_api_eq': '1'}, {'unknown_key': 1},
            {'max_tier': 'L5'}, {'max_tier': None}, {'recommended_role_tiers': {'scout': 'L0'}},
            {'recommended_role_tiers': {'scout': 5}}, {'recommended_role_tiers': {'nope': 1}},
            {'scores_by_tier': {}}, {'scores_by_tier': {'L9': 1.0}}, {'scores_by_tier': {'L0': 0.01, 'L1': math.nan}},
            {'latency_s': {'L0': -1.0}}, {'passed': 11}, {'total': 0}, {'status': 'verified'},
            {'ts': str(now)}, {'thinking': None}, {'model': ' '}, {'agent_id': ''})]
        malformed += [{k: v for k, v in _bench_rec(score=0.01, ts=now).items() if k != gone}
                      for gone in sorted(MICRO_REQUIRED_KEYS)]
        _write_bench([dict(_bench_rec(), **optional), *malformed, 'null', '[]'])
        check('newer malformed records are each skipped without erasing the valid row',
              not any(_valid_micro_bench(rec) for rec in malformed)
              and list(_load_micro_bench_hints(l0_b, current_pack)) == [('haiku', _bench_model(bench_model), 'high')]
              and _high_score() == 0.96)
        incompatible_records = [dict(_bench_rec(), pack_version='2026.12-v2'),
                                {k: v for k, v in _bench_rec().items() if k != 'pack_version'}]
        _write_bench(incompatible_records)
        check('known benchmark pack requires exact version and rejects missing pack version',
              _load_micro_bench_hints(l0_b, '2026.12-v1') == {})
        with patch('builtins.open', side_effect=FileNotFoundError):
            check('missing optional benchmark pack fails open to None', _load_benchmark_pack_version() is None)
        _write_bench([dict(_bench_rec(), model='other-model'),
                      {k: v for k, v in _bench_rec().items() if k != 'model'}])
        check('candidate model rejects missing and mismatched benchmark models',
              _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')['micro_bench_score'] is None)
        _write_bench(['{bad-line', _bench_rec(), '{another-bad-line'])
        check('malformed benchmark lines do not discard valid lines',
              _l0_cand(_l0_scout_eval(l0_b), 'haiku:high')['micro_bench_score'] == 0.96)
        with patch(__name__ + '._load_micro_bench_hints', wraps=_load_micro_bench_hints) as hint_reads, \
                patch(__name__ + '._load_benchmark_pack_version', wraps=_load_benchmark_pack_version) as pack_reads:
            build_dispatch_ladder(l0_b, reg, now=now)
            check('dispatch ladder reads benchmark ledger and pack once per prepared snapshot',
                  hint_reads.call_count == pack_reads.call_count == 1)
        prepared_bench = prepare_routing_inputs(l0_b, reg, policy=base, now=now)
        _write_bench([_bench_rec(score=0.10)])
        frozen_bench = evaluate_routing(l0_b, reg, complexity_tier='L0', only_roles=['scout'],
                                        _prepared=prepared_bench)
        check('prepared benchmark snapshot remains immutable after ledger changes',
              prepared_bench['pack_version'] == current_pack
              and _l0_cand(frozen_bench, 'haiku:high')['micro_bench_score'] == 0.96)
        real_bench_path = l0_bench_path + '.real'
        os.rename(l0_bench_path, real_bench_path)
        try:
            os.symlink(real_bench_path, l0_bench_path)
            check('benchmark ledger symlinks are refused', _load_micro_bench_hints(l0_b, current_pack) == {})
        finally:
            if os.path.islink(l0_bench_path):
                os.unlink(l0_bench_path)
            os.rename(real_bench_path, l0_bench_path)
        os.unlink(l0_bench_path)
        lock_path = os.path.join(l0_budget_dir, '.benchmarks.lock')
        _write_bench([_bench_rec()])
        lock_fd = fleet_compat.open_regular_nofollow(lock_path, os.O_RDWR)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            check('benchmark reader respects the writer advisory lock and fails open under contention',
                  _load_micro_bench_hints(l0_b, current_pack) == {})
        finally:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
            os.close(lock_fd)
        os.unlink(l0_bench_path)

        # Both tags are excluded before every aggregation, including rated arms.
        for rated in (False, True):
            ordinary_rows = [dict(run_id='ordinary-' + aid, agent_id=aid, model=registry['agents'][aid]['model'],
                                  thinking='high', role='scout', ts=now - 100, exit_class='ok', exit_code=0,
                                  outcome='clean', outcome_source='user', duration_s=12, cost_api_eq=0.01,
                                  complexity_tier='L0') for aid in ('haiku', 'sonnet')] if rated else []
            l0_rows[:] = ordinary_rows
            ordinary = _l0_scout_eval(l0_b)
            for tag in ({'run_kind': 'micro_bench'}, {'synthetic': True}):
                l0_rows[:] = ordinary_rows + [
                    dict(run_id=f'synthetic-{aid}-{i}', agent_id=aid, model=registry['agents'][aid]['model'],
                         thinking='high', role='scout', ts=now - i, exit_class='ok' if i < 12 else 'error',
                         exit_code=0 if i < 12 else 1, outcome='clean' if i < 12 else 'fail',
                         outcome_source='user', duration_s=10000, cost_api_eq=100,
                         complexity_tier='L0', **tag)
                    for aid in ('haiku', 'sonnet') for i in range(16)]
                with_synthetic = _l0_scout_eval(l0_b)
                check(f'synthetic {tag} does not change p_mean, duration, pricing, or health (rated={rated})',
                      all(_l0_cand(ordinary, aid + ':high') == _l0_cand(with_synthetic, aid + ':high')
                          and _l0_cand(ordinary, aid + ':high')['local_rated_count'] == int(rated)
                          for aid in ('haiku', 'sonnet')))
        l0_rows.clear()
        check('all routing self-tests make zero network/subprocess calls', all(not guard.called for guard in guards))
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    passed = sum(ok for _, ok in tests)
    print(f'Summary: {passed}/{len(tests)} passed')
    return int(passed != len(tests))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--self-test', action='store_true')
    parser.add_argument('--simulate-no-burn', action='store_true')
    parser.add_argument('--conv-id', dest='root_conv_id', default=None,
                        help='Conversation id for session-scoped gate rules (default: $ANTIGRAVITY_CONVERSATION_ID)')
    sub = parser.add_subparsers(dest='cmd')
    propose = sub.add_parser('propose', help='Propose, list, approve or dismiss elastic task types')
    actions = propose.add_mutually_exclusive_group()
    actions.add_argument('--list', action='store_true')
    actions.add_argument('--approve', metavar='KIND:ID')
    actions.add_argument('--dismiss', metavar='KIND:ID')
    propose.add_argument('--kind', choices=('role', 'specialty'))
    propose.add_argument('--id')
    propose.add_argument('--label')
    propose.add_argument('--description')
    propose.add_argument('--mode', choices=tuple(ROLE_MODES))
    propose.add_argument('--min-tier', type=int, choices=range(1, 5))
    propose.add_argument('--deadline', type=float)
    propose.add_argument('--inherit-from', choices=tuple(ROLES))
    propose.add_argument('--requires')
    propose.add_argument('--authority')
    propose.add_argument('--reason', default='')
    propose.add_argument('--sample-count', type=int, default=1)
    propose.add_argument('--json', action='store_true')
    plan = sub.add_parser('plan', help='Read-only execution plan for one action role')
    plan.add_argument('--role', required=True)
    plan.add_argument('--specialty')
    plan.add_argument('--no-burn', action='store_true')
    plan.add_argument('--conv-id')
    plan.add_argument('--complexity-tier', choices=fleet_metrics.ALL_COMPLEXITY_TIERS, default='')
    plan.add_argument('--owns-count', type=int, default=None)
    plan.add_argument('--json', action='store_true')
    fb = sub.add_parser('fallback', help='Pick quota fallback agent excluding failed pool')
    fb.add_argument('--failed-agent', default='')
    fb.add_argument('--failed-pool', default='')
    fb.add_argument('--mode', default='read-only', choices=('read-only', 'write'))
    fb.add_argument('--role', default='')
    fb.add_argument('--specialty', default=None)
    fb.add_argument('--conv-id', default=None)
    fb.add_argument('--allow-unverified-readonly', action='store_true')
    fb.add_argument('--stateful', action='store_true')
    fb.add_argument('--no-burn', action='store_true')
    fb.add_argument('--exclude-pool', action='append', default=[])
    fb.add_argument('--complexity-tier', choices=fleet_metrics.ALL_COMPLEXITY_TIERS, default='')
    fb.add_argument('--json', action='store_true')
    args = parser.parse_args()
    if args.self_test:
        return run_self_tests()
    if args.cmd == 'propose':
        reg_mod = _sibling('agent-registry.py')
        try:
            if args.list:
                result = dict(ok=True, **evaluate_routing(
                    _sibling('agent-budget.py'), reg_mod)['taxonomy_proposals'])
            elif args.approve or args.dismiss:
                target = args.approve or args.dismiss
                if target.count(':') != 1:
                    raise ValueError('proposal target must be kind:id')
                kind, item_id = target.split(':')
                _validate_proposal_key(kind, item_id)
                if args.dismiss:
                    result = dict(ok=True, dismissed=dismiss_taxonomy_proposal(kind, item_id))
                else:
                    override = None
                    state = load_taxonomy_proposals()
                    if not any((p['kind'], p['id']) == (kind, item_id) for p in state['proposals']):
                        suggestions = evaluate_routing(_sibling('agent-budget.py'), reg_mod)['taxonomy_proposals']['suggested']
                        override = next((p['spec'] for p in suggestions
                                         if (p['kind'], p['id']) == (kind, item_id)), None)
                    saved, approved = approve_taxonomy_proposal(kind, item_id, spec_override=override, reg_mod=reg_mod)
                    result = dict(ok=True, approved=approved, policy=saved)
            else:
                if not args.kind or not args.id or not args.label:
                    raise ValueError('creating a proposal requires --kind, --id and --label')
                spec = dict(label=args.label)
                if args.requires is not None:
                    spec['requires'] = [s.strip() for s in args.requires.split(',') if s.strip()]
                if args.kind == 'role':
                    spec.update({key: value for key, value in dict(
                        description=args.description, mode=args.mode, min_tier=args.min_tier,
                        deadline_s=args.deadline, inherit_from=args.inherit_from).items() if value is not None})
                    if args.authority is not None:
                        raise ValueError('--authority is only valid for specialty proposals')
                else:
                    if any(value is not None for value in
                           (args.description, args.mode, args.min_tier, args.deadline, args.inherit_from)):
                        raise ValueError('description, mode, min-tier, deadline and inherit-from are role fields')
                    if args.authority is not None:
                        spec['authority_agents'] = [s.strip() for s in args.authority.split(',') if s.strip()]
                result = dict(ok=True, proposal=propose_taxonomy_item(
                    args.kind, args.id, spec, reason=args.reason, sample_count=args.sample_count, reg_mod=reg_mod))
        except (ValueError, PolicyNotFound) as exc:
            if args.json:
                print(json.dumps(dict(ok=False, error=str(exc)), allow_nan=False))
            else:
                print(f'Proposal error: {exc}', file=sys.stderr)
            return 2
        if args.json:
            print(json.dumps(result, allow_nan=False))
        elif args.list:
            for group in ('pending', 'suggested'):
                print(group.title() + ':')
                for record in result[group]:
                    print(f"  {record['kind']}:{record['id']} — {record['label']} ({record['sample_count']} samples)")
        else:
            action = 'approved' if args.approve else 'dismissed' if args.dismiss else 'proposal'
            record = result[action]
            print(f"{action.title()}: {record['kind']}:{record['id']}")
        return 0
    if args.cmd == 'fallback':
        result = pick_quota_fallback(
            _sibling('agent-budget.py'), _sibling('agent-registry.py'),
            failed_agent=args.failed_agent or '', failed_pool=args.failed_pool or '',
            mode=args.mode, role=args.role or '', specialty=args.specialty,
            conv_id=args.conv_id or args.root_conv_id or os.environ.get('ANTIGRAVITY_CONVERSATION_ID') or None,
            allow_unverified_readonly=bool(args.allow_unverified_readonly),
            stateful=bool(args.stateful), exclude_pools=list(args.exclude_pool or []),
            complexity_tier=args.complexity_tier or '', simulate_no_burn=bool(args.no_burn))
        print(json.dumps(result, allow_nan=False))
        return 0 if result.get('ok') else 3
    if args.cmd == 'plan':
        try:
            result = plan_for_role(
                _sibling('agent-budget.py'), _sibling('agent-registry.py'), args.role,
                specialty=args.specialty, simulate_no_burn=args.no_burn,
                conv_id=args.conv_id or args.root_conv_id or os.environ.get('ANTIGRAVITY_CONVERSATION_ID') or None,
                complexity_tier=args.complexity_tier, owns_count=args.owns_count)
        except ValueError as exc:
            if args.json:
                print(json.dumps({'ok': False, 'error': str(exc)}, allow_nan=False))
            else:
                print(f'Plan error: {exc}', file=sys.stderr)
            return 2
        if args.json:
            print(json.dumps(result, allow_nan=False))
        else:
            print(f"{result['role']}: {result['status']} — {result['executor'] or 'no executor'} ({result['mode']})")
            print(f"Check in: {result['recommended_checkin_s']}s; hard timeout: {result['hard_timeout_s']}s; "
                  f"inspection: {'required' if result['inspection_required'] else 'optional'}")
            print(result['suggested_cmd'] or 'Blocked: ' + ', '.join(result['reasons']))
            ec_cand = result.get('explore_candidate')
            if ec_cand:
                print(f"Explore candidate: {ec_cand['pair_id']} (pool={ec_cand['pool']}, "
                      f"n={ec_cand['n']}, {ec_cand['ec_delta']:+.3f} ec) — {ec_cand['suggested_cmd']}")
        return 0
    result = evaluate_routing(_sibling('agent-budget.py'), _sibling('agent-registry.py'),
                              simulate_no_burn=args.simulate_no_burn,
                              conv_id=args.root_conv_id or os.environ.get('ANTIGRAVITY_CONVERSATION_ID') or None)
    print(json.dumps(result, indent=2, allow_nan=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
