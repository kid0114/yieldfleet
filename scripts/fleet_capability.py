#!/usr/bin/env python3
"""Multi-dimensional Bayesian capability & expectation deviation engine.

Pure Python standard library (Python 3.9+). Calculation functions perform no
disk, ledger, environment, or network reads and never mutate input runs.
``agent-routing.py`` is intentionally NOT imported; profile resolution and
thinking adjustments are reimplemented from pure supplied ``scoring_context``.
"""

from __future__ import annotations

import argparse
import copy
import importlib.util
import json
import math
import os
import sys
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple


def _load_fleet_metrics() -> Any:
    try:
        import fleet_metrics  # type: ignore
        return fleet_metrics
    except ImportError:
        pass
    try:
        from . import fleet_metrics  # type: ignore
        return fleet_metrics
    except (ImportError, ValueError):
        pass
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'fleet_metrics.py')
    spec = importlib.util.spec_from_file_location('fleet_metrics', path)
    if spec is None or spec.loader is None:
        raise ImportError('Cannot locate sibling fleet_metrics.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_fm = _load_fleet_metrics()

CAPABILITY_VERSION = 1

RUN_FACT_STATES = (
    'running', 'ok', 'ok_extended', 'timeout_clipped',
    'timeout_stalled', 'exec_failed', 'neutral', 'unknown_exit',
)
CAPABILITY_ASSESSMENTS = (
    'quality_weak', 'exec_weak', 'timeout_prone', 'deadline_weak', 'mixed',
    'above_expectation', 'meets_target', 'inconclusive', 'insufficient_evidence',
)
ALLOCATION_MODIFIERS = (
    'prior_below_band', 'prior_above_band', 'uncalibrated', 'burn_exempt',
    'cost_efficient', 'cost_heavy', 'overkill_candidate', 'unpriced',
)
TIER_PRIORS = {1: 0.72, 2: 0.82, 3: 0.90, 4: 0.95}
COMPLEXITY_BETA = {'L1': -0.35, 'L2': 0.00, 'L3': 0.45, 'L4': 0.90}
COMPLEXITY_LOW_TIER = {'L1': 1, 'L2': 2, 'L3': 3, 'L4': 4}
COMPLEXITY_HIGH_TIER = {'L1': 2, 'L2': 3, 'L3': 4, 'L4': 4}
# Fixed structural targets also serve as deterministic sparse-peer fallbacks.
# Catalog calibration changes targets only, never an agent's structural p_self.
EXEC_TARGETS = {'L1': 0.78, 'L2': 0.80, 'L3': 0.82, 'L4': 0.85}
QUALITY_TARGETS = {'L1': 0.76, 'L2': 0.80, 'L3': 0.83, 'L4': 0.86}
TIMELINESS_TARGET = 0.75
# With sufficient LOAO support, execution shrinks toward these flatter anchors;
# quality and timeliness retain QUALITY_TARGETS and TIMELINESS_TARGET as anchors.
EXEC_TARGET_ANCHORS = {'L1': 0.78, 'L2': 0.78, 'L3': 0.78, 'L4': 0.84}
EXEC_TARGET_BOUNDS = {'L1': (0.72, 0.86), 'L2': (0.72, 0.86),
                      'L3': (0.74, 0.86), 'L4': (0.76, 0.88)}
QUALITY_TARGET_BOUNDS = {'L1': (0.72, 0.88), 'L2': (0.74, 0.88),
                         'L3': (0.76, 0.90), 'L4': (0.78, 0.92)}
TIMELY_TARGET_BOUNDS = (0.70, 0.82)
TARGET_SHRINK_K = 12.0  # Anchor pseudo-weight in the target's shrinkage mean.
TARGET_PEER_CAP = 12.0  # Maximum evidence weight per distinct peer, tier, axis.
MIN_VIABILITY_FLOOR = 0.72  # Every positive capability verdict requires viability.
HARD_FAIL_CEILING = 0.15
CLIP_CEILING = 0.20
HALF_LIFE_DAYS = 21.0

COMPLEXITY_TIERS = ('L1', 'L2', 'L3', 'L4')
QUALITY_LABELS = ('clean', 'rework', 'takeover', 'fail')
THINK_RANK = {
    'none': 0, 'off': 0, 'minimal': 1, 'low': 2,
    'medium': 3, 'high': 4, 'xhigh': 5, 'max': 6,
}
DEFAULT_DEADLINES_S = {
    'scout': 45.0, 'fast-task': 90.0, 'project-coding': 300.0,
    'review': 240.0, 'advisor': 120.0,
}
DEFAULT_DEADLINE_S = 300.0
CURATED_M_BASE = 6.0
FALLBACK_M_BASE = 2.5
FALLBACK_Q_PRIOR = 0.75
FALLBACK_QW = 1.0
TAU_AGENT_SQ = 0.25
TAU_ROLE_SQ = 0.20
TAU_SLICE_SQ = 0.30
MAX_REPLAY_STEPS = 40
REFERENCE_TIER_MIX = {'L1': 0.25, 'L2': 0.25, 'L3': 0.25, 'L4': 0.25}
DIRICHLET_PRIOR = (3.0, 1.0, 0.5, 0.5)  # clean, rework, takeover, fail
SEVERITY_SCORES = (100.0, 50.0, 15.0, 0.0)
SliceKey = Tuple[str, str, str, str, str, str]


# ---------------------------------------------------------------------------
# Numeric & Incomplete Beta primitives
# ---------------------------------------------------------------------------

def _clip(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def _is_num(value: Any) -> bool:
    try:
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    except OverflowError:
        return False


def _pos_num(value: Any) -> Optional[float]:
    return float(value) if _is_num(value) and value > 0 else None


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, dict) else {}


def _round(value: Optional[float], digits: int = 4) -> Optional[float]:
    return round(value, digits) if value is not None else None


def sigmoid(x: float) -> float:
    """Numerically stable logistic function."""
    if x >= 0.0:
        return 1.0 / (1.0 + math.exp(-x))
    ex = math.exp(x)
    return ex / (1.0 + ex)


def logit(p: float) -> float:
    """Log-odds with p clamped to [1e-6, 1 - 1e-6]."""
    q = _clip(float(p), 1e-6, 1.0 - 1e-6)
    return math.log(q / (1.0 - q))


def betacf(a: float, b: float, x: float) -> float:
    """Modified Lentz continued fraction for the incomplete beta function."""
    max_iter, eps, fpmin = 200, 3e-14, 1e-300
    qab, qap, qam = a + b, a + 1.0, a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < fpmin:
        d = fpmin
    d = 1.0 / d
    h = d
    for m in range(1, max_iter + 1):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        if abs(d) < fpmin:
            d = fpmin
        c = 1.0 + aa / c
        if abs(c) < fpmin:
            c = fpmin
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            break
    return h


def betainc(a: float, b: float, x: float) -> float:
    """Regularized incomplete beta function I_x(a, b)."""
    if a <= 0.0 or b <= 0.0:
        raise ValueError('Beta parameters a and b must be positive')
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    ln_bt = (math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b)
             + a * math.log(x) + b * math.log1p(-x))
    bt = math.exp(ln_bt)
    if x < (a + 1.0) / (a + b + 2.0):
        return bt * betacf(a, b, x) / a
    return 1.0 - bt * betacf(b, a, 1.0 - x) / b


def beta_ppf(a: float, b: float, q: float) -> float:
    """Quantile of Beta(a, b) via 52-iteration bisection on [0, 1]."""
    if q <= 0.0:
        return 0.0
    if q >= 1.0:
        return 1.0
    lo, hi = 0.0, 1.0
    for _ in range(52):
        mid = 0.5 * (lo + hi)
        if betainc(a, b, mid) < q:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def _beta_stats(alpha: float, beta: float) -> Tuple[float, float, float, float]:
    total = alpha + beta
    mean = alpha / total
    var = alpha * beta / (total * total * (total + 1.0))
    lo = beta_ppf(alpha, beta, 0.05)
    hi = beta_ppf(alpha, beta, 0.95)
    return mean, var, lo, hi


def _moment_match_beta(mean: float, var: float) -> Tuple[float, float]:
    mean = _clip(mean, 1e-6, 1.0 - 1e-6)
    max_var = mean * (1.0 - mean) * (1.0 - 1e-9)
    var = _clip(var, 1e-12, max_var)
    kappa = max(mean * (1.0 - mean) / var - 1.0, 1e-6)
    return mean * kappa, (1.0 - mean) * kappa


def _mixture_beta(components: Sequence[Tuple[float, float, float]]) -> Optional[Tuple[float, float]]:
    """Moment-match a weighted mixture of Beta distributions to one Beta."""
    valid = [(w, a, b) for w, a, b in components if w > 0.0 and a > 0.0 and b > 0.0]
    total_w = sum(w for w, _, _ in valid)
    if total_w <= 0.0:
        return None
    means_vars = [(w, *_beta_stats(a, b)[:2]) for w, a, b in valid]
    mean = sum(w * m for w, m, _ in means_vars) / total_w
    var = sum(w * (v + (m - mean) ** 2) for w, m, v in means_vars) / total_w
    return _moment_match_beta(mean, var)


def _linear_beta(components: Sequence[Tuple[float, float, float]]) -> Optional[Tuple[float, float]]:
    """Beta approximation to sum(w_s * P_s), with independent P_s and sum(w)=1."""
    valid = [(w, a, b) for w, a, b in components if w > 0 and a > 0 and b > 0]
    total_w = sum(w for w, _, _ in valid)
    if total_w <= 0:
        return None
    mean = sum((w / total_w) * a / (a + b) for w, a, b in valid)
    var = sum((w / total_w) ** 2 * a * b / ((a + b) ** 2 * (a + b + 1)) for w, a, b in valid)
    return _moment_match_beta(mean, var)


def _median(values: Sequence[float]) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    mid = len(ordered) // 2
    return ordered[mid] if len(ordered) % 2 else 0.5 * (ordered[mid - 1] + ordered[mid])


# ---------------------------------------------------------------------------
# Run fact, thinking & structural prior helpers
# ---------------------------------------------------------------------------

def classify_run_fact(run: Mapping[str, Any]) -> str:
    """Classify one run into a terminal/live execution fact without mutation."""
    return _fm.execution_fact(run)


def thinking_adjust(thinking: Any, default_thinking: Any, role_min_tier: Any) -> Tuple[float, float, float]:
    """Return (quality_logit_delta, duration_scale, quota_weight_scale)."""
    cur_r = THINK_RANK.get(str(thinking or '').strip().lower())
    if cur_r is None:
        return 0.0, 1.0, 1.0
    min_tier = int(role_min_tier) if _is_num(role_min_tier) and role_min_tier >= 1 else 2
    def_r = THINK_RANK.get(str(default_thinking or '').strip().lower())
    if min_tier <= 1:
        ref_r = min(THINK_RANK['medium'], def_r) if def_r is not None else THINK_RANK['medium']
    else:
        ref_r = def_r if def_r is not None else THINK_RANK['high']
    diff = cur_r - ref_r
    if diff == 0:
        return 0.0, 1.0, 1.0
    if min_tier <= 1:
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
        qual_pen = round(min(0.32, steps * 0.075), 6)
        return (-qual_pen, round(max(0.65, 1.0 - steps * 0.06), 6),
                round(max(0.70, 1.0 - steps * 0.05), 6))
    qual_bump = round(min(0.02, diff * 0.01), 6)
    return (qual_bump, round(min(1.35, 1.0 + diff * 0.15), 6),
            round(min(1.30, 1.0 + diff * 0.12), 6))


def _bare_model_key(model: Any) -> str:
    raw = str(model or '').strip().lower()
    bare = raw.split('/')[-1].strip() if raw else ''
    for suffix in ('-low', '-medium', '-high', '-xhigh'):
        if bare.endswith(suffix):
            return bare[:-len(suffix)]
    return bare


def _resolve_profile_entry(scoring_context: Mapping[str, Any], agent_id: str) -> Tuple[Mapping[str, Any], str]:
    """Resolve curated, same-model donor, or fallback profile metadata."""
    profiles = _mapping(scoring_context.get('profiles'))
    agents = _mapping(scoring_context.get('agents'))
    if isinstance(profiles.get(agent_id), dict):
        # User-edited baselines (agent_profiles policy override): an explicit tier
        # choice drives the structured prior like a curated one; an auto baseline
        # stays on the honest neutral/uncalibrated fallback prior.
        marker = profiles[agent_id].get('_profile_source')
        if marker == 'user':
            return profiles[agent_id], 'user'
        if marker == 'user_auto':
            return profiles[agent_id], 'fallback'
        return profiles[agent_id], 'curated'
    target_bare = _bare_model_key(_mapping(agents.get(agent_id)).get('model'))
    if target_bare:
        # User overrides belong only to the agent they were authored for; never
        # donate another agent's user/user_auto profile to an unprofiled sibling.
        donor_profiles = (_mapping(scoring_context.get('curated_profiles'))
                          if 'curated_profiles' in scoring_context else profiles)
        donors = []
        for other_id, other_agent in agents.items():
            donor = donor_profiles.get(other_id)
            if (other_id == agent_id or not isinstance(donor, dict)
                    or not isinstance(other_agent, dict)
                    or donor.get('_profile_source') in ('user', 'user_auto')):
                continue
            donor_bare = _bare_model_key(other_agent.get('model'))
            if donor_bare == target_bare:
                donors.append((0, -len(donor_bare), other_id))
        if donors:
            donors.sort()
            return donor_profiles[donors[0][2]], 'donor'
    return {}, 'fallback'


def _profile_duration(profile: Mapping[str, Any], role: str) -> Optional[float]:
    raw = profile.get('prior_dur_s', profile.get('prior_duration_s'))
    if isinstance(raw, dict):
        return _pos_num(raw.get(role)) or _pos_num(raw.get('default'))
    return _pos_num(raw)


def structural_slice_prior(
    scoring_context: Optional[Mapping[str, Any]],
    agent_id: str,
    thinking: str,
    role: str,
    specialty: str,
    complexity_tier: str,
) -> Dict[str, Any]:
    """Compute fixed structural priors, targets, and allocation band metadata."""
    ctx = _mapping(scoring_context)
    role = _fm.normalize_role(role)[0]
    specialty = _fm.normalize_specialty(specialty)
    tier_key = complexity_tier if complexity_tier in COMPLEXITY_TIERS else 'L2'
    role_cfg = _mapping(_mapping(ctx.get('roles')).get(role))
    role_min_tier = role_cfg.get('min_tier')
    if not (_is_num(role_min_tier) and 1 <= role_min_tier <= 4):
        role_min_tier = 2

    profile, source = _resolve_profile_entry(ctx, agent_id)
    profile_origin = 'user_auto' if source == 'fallback' and profile.get('_profile_source') == 'user_auto' else source
    roles_map = _mapping(profile.get('roles'))
    raw_tier = roles_map.get(role, roles_map.get(role_cfg.get('inherit_from')))
    explicit_context_tier = False
    if not (_is_num(raw_tier) and 1 <= raw_tier <= 4):
        tiers = _mapping(ctx.get('agent_tiers'))
        raw_tier = tiers.get((agent_id, role), tiers.get(agent_id))
        explicit_context_tier = isinstance(raw_tier, int) and not isinstance(raw_tier, bool) and 1 <= raw_tier <= 4
    if isinstance(raw_tier, int) and not isinstance(raw_tier, bool) and 1 <= raw_tier <= 4:
        structural_tier = raw_tier
        # Legacy tier-only callers can supply a curated context prior. With
        # raw profiles/agents present, routing's inferred tiers must not promote
        # an unprofiled registry agent into a curated-strength prior.
        if source == 'fallback' and explicit_context_tier and 'profiles' not in ctx and 'agents' not in ctx:
            source = 'context'
    else:
        structural_tier = 2

    agent_cfg = _mapping(_mapping(ctx.get('agents')).get(agent_id))
    default_thinking = agent_cfg.get('default_thinking', ctx.get('default_thinking'))
    deadline_s = (_pos_num(role_cfg.get('deadline_s'))
                  or _pos_num(ctx.get('default_deadline_s'))
                  or DEFAULT_DEADLINES_S.get(role, DEFAULT_DEADLINE_S))
    q_delta, dur_scale, qw_scale = thinking_adjust(thinking, default_thinking, role_min_tier)

    if source == 'fallback':
        p_self_exec = _clip(TIER_PRIORS[structural_tier], 0.55, 0.85)
        m_base = FALLBACK_M_BASE
        d0 = 0.45 * deadline_s * dur_scale
    else:
        p_self_exec = _clip(sigmoid(logit(TIER_PRIORS[structural_tier])
                                    - COMPLEXITY_BETA[tier_key] + q_delta), 0.35, 0.97)
        m_base = CURATED_M_BASE
        d0 = (_profile_duration(profile, role) or 45.0) * dur_scale

    q_base = FALLBACK_Q_PRIOR if source == 'fallback' else TIER_PRIORS[structural_tier]
    p_self_quality = _clip(sigmoid(logit(q_base) - 0.5 * COMPLEXITY_BETA[tier_key] + q_delta), 0.35, 0.97)
    p_self_timely = _clip(1.0 - ((4.0 * d0) / (4.0 * d0 + deadline_s)) ** 5, 0.50, 0.94)
    authorities = (profile.get('specialty_authorities') or ()) if source in ('curated', 'user') else ()
    is_authority = bool(specialty) and specialty in authorities
    band_low = COMPLEXITY_LOW_TIER[tier_key]
    band_high = COMPLEXITY_HIGH_TIER[tier_key]
    overthink = (tier_key == 'L1' and structural_tier >= 3
                 and str(thinking or '').strip().lower() in ('xhigh', 'max'))
    active_model = str(agent_cfg.get('model') or profile.get('model') or '')

    return {
        'p_self_exec': round(p_self_exec, 6),
        'p_self_timely': round(p_self_timely, 6),
        'p_self_quality': round(p_self_quality, 6),
        'target_exec': EXEC_TARGETS[tier_key],
        'target_timely': TIMELINESS_TARGET,
        'target_quality': QUALITY_TARGETS[tier_key],
        'm_base': m_base,
        'structural_tier': structural_tier,
        'band_low': band_low,
        'band_high': band_high,
        'overthink': overthink,
        'is_authority': is_authority,
        'authority_uplift': 0.0,
        'profile_source': source,
        'profile_origin': profile_origin,
        'active_model': active_model,
        'deadline_s': deadline_s,
        'd0': round(d0, 4),
        'q_delta': q_delta,
        'dur_scale': dur_scale,
    }


# ---------------------------------------------------------------------------
# Slice keys, sufficient statistics & hierarchical empirical Bayes
# ---------------------------------------------------------------------------

def _owns_count(run: Mapping[str, Any]) -> Optional[int]:
    count = run.get('owns_count')
    if count is not None:
        return int(count) if _is_num(count) else None
    owns = run.get('owns')
    return len(owns) if isinstance(owns, (list, tuple)) else None


def _run_complexity(run: Mapping[str, Any], scoring_context: Mapping[str, Any]) -> str:
    explicit = run.get('complexity_tier')
    if isinstance(explicit, str) and explicit in _fm.ALL_COMPLEXITY_TIERS:
        return explicit
    role = _fm.normalize_role(run.get('role'))[0]
    role_cfg = _mapping(_mapping(scoring_context.get('roles')).get(role))
    return _fm.derive_complexity_tier(role_cfg or None, role=role,
                                      specialty=run.get('specialty'), owns_count=_owns_count(run))


def _run_slice_key(run: Mapping[str, Any], scoring_context: Mapping[str, Any]) -> SliceKey:
    # The calibrated capability model retains its four legacy bands. Lookup
    # observations use the lowest band, but annotations retain their actual L0.
    complexity = _run_complexity(run, scoring_context)
    return (
        str(run.get('agent_id') or ''),
        str(run.get('thinking') or '').strip().lower(),
        _fm._dimension(run, 'model').strip().lower(),
        _fm.normalize_role(run.get('role'))[0],
        _fm.normalize_specialty(run.get('specialty')),
        'L1' if complexity == 'L0' else complexity,
    )


def _run_ts(run: Mapping[str, Any]) -> Optional[float]:
    for key in ('ts', 'started_at', 'ended_at'):
        val = run.get(key)
        if _is_num(val):
            return float(val)
    return None


def _recency_weight(run: Mapping[str, Any], now: Any) -> float:
    ts = _run_ts(run)
    if _is_num(now) and ts is not None and ts <= now:
        return _clip(2.0 ** (-(float(now) - ts) / (HALF_LIFE_DAYS * 86400.0)), 0.05, 1.0)
    return 1.0


def _new_axis_acc() -> Dict[str, float]:
    return {'w': 0.0, 'y': 0.0, 'n': 0}


def _empty_slice(key: SliceKey) -> Dict[str, Any]:
    return {
        'key': key,
        'agent_id': key[0], 'thinking': key[1], 'model': key[2],
        'role': key[3], 'specialty': key[4], 'complexity_tier': key[5],
        'exec': _new_axis_acc(),
        'integrity': _new_axis_acc(),
        'clip': _new_axis_acc(),
        'timely': _new_axis_acc(),
        'quality': _new_axis_acc(),
        'dirichlet': [0.0, 0.0, 0.0, 0.0],
        'user_n': 0, 'inspector_n': 0, 'auto_fail_n': 0,
        'terminal_n': 0, 'running_n': 0, 'priced_n': 0, 'priced_ok_n': 0, 'spend': 0.0,
        'burn_n': 0, 'is_burn': False, 'terminal_w': 0.0, 'burn_w': 0.0, 'stalled_n': 0,
        'replay_steps': [],
    }


def _add_axis(acc: Dict[str, float], weight: float, outcome: float) -> None:
    acc['w'] += weight
    acc['y'] += weight * outcome
    acc['n'] += 1


def _ok_duration(run: Mapping[str, Any]) -> Optional[float]:
    timing = _mapping(run.get('timing'))
    elapsed = timing.get('execution_elapsed_s')
    if _is_num(elapsed) and elapsed > 0:
        return float(elapsed)
    duration = run.get('duration_s')
    if _is_num(duration) and duration > 0:
        return float(duration)
    return None


def _replay_step(run: Mapping[str, Any], fact: str, ts: Optional[float],
                 outcomes: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    label, _, _ = _fm.trusted_outcome(run, outcomes)
    eligible = _fm.is_quality_eligible(run, outcomes.get(run.get('run_id')) if outcomes is not None else None)
    duration = _ok_duration(run) if fact in ('ok', 'ok_extended') else None
    return {
        'o': label if eligible else 'unrated',
        'f': _fm.compute_run_exec_score(run),
        'c': float(run['cost_api_eq']) if _is_num(run.get('cost_api_eq')) else None,
        't': duration,
        'q': _fm.QUALITY_LABEL_SCORES[label] if eligible else None,
        'ts': ts,
        'fact': fact,
    }


def _hierarchical_shift(
    p0: float,
    m_base: float,
    leave_slice_r: float,
    leave_slice_i: float,
    agent_not_r_r: float,
    agent_not_r_i: float,
) -> Tuple[float, float]:
    """Two-stage within-agent leave-target-out shrinkage in log-odds space."""
    u_agent = (TAU_AGENT_SQ * agent_not_r_r) / (1.0 + TAU_AGENT_SQ * agent_not_r_i)
    var_agent = TAU_AGENT_SQ / (1.0 + TAU_AGENT_SQ * agent_not_r_i)
    tau_role_eff = TAU_ROLE_SQ + var_agent
    eta_delta = u_agent + (tau_role_eff * (leave_slice_r - leave_slice_i * u_agent)) / (1.0 + tau_role_eff * leave_slice_i)
    var_prior = TAU_SLICE_SQ + tau_role_eff / (1.0 + tau_role_eff * leave_slice_i)
    p_borrowed = sigmoid(_clip(logit(p0) + _clip(eta_delta, -0.85, 0.85), logit(0.25), logit(0.98)))
    m_borrowed = _clip(1.0 / (var_prior * p_borrowed * (1.0 - p_borrowed)), 2.0, m_base)
    return p_borrowed, m_borrowed


def _finalize_axis(acc: Mapping[str, float], p0: float, m_base: float,
                   target: float, borrowed: Optional[Tuple[float, float]] = None) -> Dict[str, Any]:
    w_sum, y_sum = float(acc['w']), float(acc['y'])
    if borrowed is None:
        p_borrowed = p0
        alpha0, beta0 = p0 * m_base, (1.0 - p0) * m_base
    else:
        p_borrowed, m_borrowed = borrowed
        alpha0, beta0 = p_borrowed * m_borrowed, (1.0 - p_borrowed) * m_borrowed
    alpha, beta = alpha0 + y_sum, beta0 + max(0.0, w_sum - y_sum)
    mean, var, lo, hi = _beta_stats(alpha, beta)
    delta_pp = (mean - p0) * 100.0 if w_sum > 0.0 else 0.0
    return {
        'n': int(acc['n']), 'w_sum': round(w_sum, 4), 'y_sum': round(y_sum, 4),
        'p0': round(p0, 6), 'p_borrowed': round(p_borrowed, 6),
        'mean': round(mean, 6), 'delta_pp': round(delta_pp, 3),
        'ci90_pp': [round((lo - p0) * 100.0, 3), round((hi - p0) * 100.0, 3)],
        'lo90': round(lo, 6), 'hi90': round(hi, 6),
        'p_above_target': round(1.0 - betainc(alpha, beta, target), 6),
        'p_above_prior': round(1.0 - betainc(alpha, beta, p0), 6),
        'alpha0': round(alpha0, 6), 'beta0': round(beta0, 6),
        'alpha': round(alpha, 6), 'beta': round(beta, 6),
    }


def _compute_peer_baselines(
    agent_stats: Mapping[str, Mapping[Tuple[str, str], Mapping[str, float]]],
) -> Dict[str, Dict[str, Tuple[float, int]]]:
    """Leave-One-Agent-Out cost-per-OK baseline per 'role|complexity_tier' stratum.

    For each target agent, peer baselines are built strictly from OTHER distinct
    agent_ids (at least 2 peers with ok_n >= 1), so an agent never peers with itself.
    String keys keep the returned catalog directly JSON-serializable.
    """
    result: Dict[str, Dict[str, Tuple[float, int]]] = {}
    for agent_id, strata in agent_stats.items():
        peer_cpos: Dict[Tuple[str, str], List[float]] = {}
        for other_id, other_strata in agent_stats.items():
            if other_id == agent_id:
                continue
            for stratum, stats in other_strata.items():
                if stats['ok_n'] >= 1 and stats['spend'] > 0:
                    peer_cpos.setdefault(stratum, []).append(stats['spend'] / stats['ok_n'])
        baselines: Dict[str, Tuple[float, int]] = {}
        for stratum, cpos in peer_cpos.items():
            if len(cpos) >= 2:
                med = _median(cpos)
                if med is not None and med > 0:
                    baselines[f'{stratum[0]}|{stratum[1]}'] = (med, len(cpos))

        result[agent_id] = baselines
    return result


def _compute_tier_targets(
    slices: Mapping[SliceKey, Mapping[str, Any]],
) -> Dict[Tuple[str, str], Dict[str, float]]:
    """Return pure leave-one-agent-out (LOAO) targets by (agent_id, tier).

    For each axis, pool a peer's recency-weighted successes y and evidence w
    across ALL its slices in the tier (roles, thinking levels, and models).
    Scale both by c = min(1, TARGET_PEER_CAP / w), then exclude the entire
    target agent. Only peers with positive axis evidence count: require at
    least two distinct other agents, sum(c*w) >= 8, and at least 4 capped
    weight outside the largest peer. This prevents a capped superstar plus
    a token peer from dictating the target. Otherwise return the fixed
    EXEC_TARGETS / QUALITY_TARGETS / TIMELINESS_TARGET fallback.

    With sufficient support, target = clip((K*anchor + sum(c*y)) /
    (K + sum(c*w)), axis/tier bounds), where K = TARGET_SHRINK_K. Thus each
    peer has bounded influence, empirical rates temper clean-run anchors, and
    an agent cannot move its own target by changing its evidence or slicing.
    Inputs are raw catalog accumulators; no posterior priors are pooled and
    neither slices nor structural_slice_prior's isolated results are mutated.
    """
    pooled: Dict[str, Dict[str, Dict[str, Dict[str, float]]]] = {}
    for key, sl in slices.items():
        agent_axes = pooled.setdefault(key[5], {}).setdefault(
            key[0], {axis: _new_axis_acc() for axis in ('exec', 'quality', 'timely')})
        for axis, acc in agent_axes.items():
            acc['y'] += sl[axis]['y']
            acc['w'] += sl[axis]['w']

    targets: Dict[Tuple[str, str], Dict[str, float]] = {}
    for tier, agents in pooled.items():
        for agent_id in agents:
            by_axis = targets[(agent_id, tier)] = {}
            for axis, anchor, fallback, bounds in (
                ('exec', EXEC_TARGET_ANCHORS[tier], EXEC_TARGETS[tier], EXEC_TARGET_BOUNDS[tier]),
                ('quality', QUALITY_TARGETS[tier], QUALITY_TARGETS[tier], QUALITY_TARGET_BOUNDS[tier]),
                ('timely', TIMELINESS_TARGET, TIMELINESS_TARGET, TIMELY_TARGET_BOUNDS),
            ):
                peer_y = peer_w = max_peer_w = 0.0
                peer_n = 0
                for other_id, axes in agents.items():
                    acc = axes[axis]
                    if other_id == agent_id or acc['w'] <= 0.0:
                        continue
                    scale = min(1.0, TARGET_PEER_CAP / acc['w'])
                    scaled_w = scale * acc['w']
                    peer_y += scale * acc['y']
                    peer_w += scaled_w
                    max_peer_w = max(max_peer_w, scaled_w)
                    peer_n += 1
                by_axis[axis] = (
                    _clip((TARGET_SHRINK_K * anchor + peer_y) / (TARGET_SHRINK_K + peer_w), *bounds)
                    if peer_n >= 2 and peer_w >= 8.0 and (peer_w - max_peer_w) >= 4.0 else fallback)
    return targets


def _to_json_safe(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(k): _to_json_safe(v) for k, v in value.items()}
    if isinstance(value, (set, frozenset)):
        return sorted(_to_json_safe(v) for v in value)
    if isinstance(value, (list, tuple)):
        return [_to_json_safe(v) for v in value]
    return value


# ---------------------------------------------------------------------------
# Catalog construction
# ---------------------------------------------------------------------------

def build_capability_catalog(
    all_runs: Iterable[Mapping[str, Any]],
    *,
    scoring_context: Optional[Mapping[str, Any]] = None,
    outcomes: Optional[Mapping[str, Any]] = None,
    now: Any = None,
) -> Dict[str, Any]:
    """Build a read-only reference catalog from unfiltered trailing runs.

    Calibrate LOAO tier targets once, before finalizing any axis. Slice tail
    probabilities, severity targets, and group/standardized target blends then
    share this reference; display filters never recalibrate peer expectations.
    """
    ctx = _mapping(scoring_context)
    slices: Dict[SliceKey, Dict[str, Any]] = {}
    merged_strata: Dict[str, Dict[Tuple[str, str], Dict[str, float]]] = {}
    burn_pools = set(ctx.get('burn_pools') or ())

    for run in all_runs:
        if not isinstance(run, dict):
            continue
        if _fm.is_observation_only(run):
            continue
        key = _run_slice_key(run, ctx)
        sl = slices.get(key)
        if sl is None:
            sl = slices[key] = _empty_slice(key)
        fact = classify_run_fact(run)
        weight = _recency_weight(run, now)
        ts = _run_ts(run)
        raw_burn = run.get('is_burn')
        is_burn = raw_burn if isinstance(raw_burn, bool) else (str(run.get('pool') or '') in burn_pools)

        if fact == 'running':
            sl['running_n'] += 1
            continue
        sl['terminal_n'] += 1
        sl['terminal_w'] += weight
        sl['is_burn'] = sl['is_burn'] or is_burn
        if fact == 'timeout_stalled':
            sl['stalled_n'] += 1
        if is_burn:
            sl['burn_n'] += 1
            sl['burn_w'] += weight

        prior = structural_slice_prior(ctx, key[0], key[1], key[3], key[4], key[5])
        deadline_s = prior['deadline_s']

        if fact not in ('neutral', 'unknown_exit'):
            is_ok = 1.0 if fact in ('ok', 'ok_extended') else 0.0
            _add_axis(sl['exec'], weight, is_ok)
            _add_axis(sl['integrity'], weight, 0.0 if fact in ('timeout_stalled', 'exec_failed') else 1.0)
            if fact in ('ok', 'ok_extended', 'timeout_clipped'):
                _add_axis(sl['clip'], weight, 1.0 if fact == 'timeout_clipped' else 0.0)
        if fact in ('ok', 'ok_extended'):
            duration = _ok_duration(run)
            if duration is not None:
                _add_axis(sl['timely'], weight, 1.0 if duration <= deadline_s else 0.0)

        label, source, _ = _fm.trusted_outcome(run, outcomes)
        if _fm.is_quality_eligible(run, outcomes.get(run.get('run_id')) if outcomes is not None else None):
            idx = QUALITY_LABELS.index(label)
            sl['dirichlet'][idx] += weight
            _add_axis(sl['quality'], weight, 1.0 if label == 'clean' else 0.0)
            if source == 'user':
                sl['user_n'] += 1
            elif source == 'inspector':
                sl['inspector_n'] += 1
        elif _fm.is_auto_failure(run, outcomes):
            sl['auto_fail_n'] += 1

        if _is_num(run.get('cost_api_eq')):
            stratum = (key[3], key[5])
            dst = merged_strata.setdefault(key[0], {}).setdefault(
                stratum, {'priced_n': 0, 'ok_n': 0, 'spend': 0.0})
            dst['priced_n'] += 1
            dst['ok_n'] += 1 if fact in ('ok', 'ok_extended') else 0
            dst['spend'] += float(run['cost_api_eq'])
            sl['priced_n'] += 1
            sl['priced_ok_n'] += 1 if fact in ('ok', 'ok_extended') else 0
            sl['spend'] += float(run['cost_api_eq'])

        if fact != 'neutral':
            sl['replay_steps'].append(_replay_step(run, fact, ts, outcomes))

    exec_ar: Dict[Tuple[Tuple[str, str, str], str], List[float]] = {}
    qual_ar: Dict[Tuple[Tuple[str, str, str], str], List[float]] = {}
    priors_by_slice: Dict[SliceKey, Dict[str, Any]] = {}
    for key, sl in slices.items():
        prior = priors_by_slice[key] = structural_slice_prior(ctx, key[0], key[1], key[3], key[4], key[5])
        for axis_name, ar_table in (('exec', exec_ar), ('quality', qual_ar)):
            acc = sl[axis_name]
            if acc['w'] <= 0.0:
                continue
            p0 = prior['p_self_exec'] if axis_name == 'exec' else prior['p_self_quality']
            r_val = acc['y'] - acc['w'] * p0
            i_val = acc['w'] * p0 * (1.0 - p0)
            cfg_id = key[:3]
            ar = ar_table.setdefault((cfg_id, key[3]), [0.0, 0.0])
            ar[0] += r_val
            ar[1] += i_val

    # Freeze calibrated targets into catalog priors before posterior tails are
    # computed. All public views reuse these values, not filtered peer samples.
    tier_targets = _compute_tier_targets(slices)
    for key, prior in priors_by_slice.items():
        for axis, target in tier_targets[(key[0], key[5])].items():
            prior['target_' + axis] = target

    peer_baselines = _compute_peer_baselines(merged_strata)
    finalized: Dict[str, Any] = {}
    for key, sl in slices.items():
        prior = priors_by_slice[key]
        axes = {}
        for axis_name, p0_key, target_key, ar_table in (
            ('exec', 'p_self_exec', 'target_exec', exec_ar),
            ('quality', 'p_self_quality', 'target_quality', qual_ar),
        ):
            acc = sl[axis_name]
            p0 = prior[p0_key]
            cfg_id = key[:3]
            own_ar = ar_table.get((cfg_id, key[3]), [0.0, 0.0])
            agent_not_r = [0.0, 0.0]
            for (other_cfg, rid), vals in ar_table.items():
                if other_cfg == cfg_id and rid != key[3]:
                    agent_not_r[0] += vals[0]
                    agent_not_r[1] += vals[1]
            leave_slice_r = own_ar[0] - (acc['y'] - acc['w'] * p0)
            leave_slice_i = max(0.0, own_ar[1] - acc['w'] * p0 * (1.0 - p0))
            borrowed = None
            if agent_not_r[1] > 0.0 or leave_slice_i > 0.0:
                borrowed = _hierarchical_shift(
                    p0, prior['m_base'], leave_slice_r, leave_slice_i,
                    agent_not_r[0], agent_not_r[1])
            axes[axis_name] = _finalize_axis(acc, p0, prior['m_base'], prior[target_key], borrowed)

        axes['timely'] = _finalize_axis(sl['timely'], prior['p_self_timely'], prior['m_base'], prior['target_timely'])
        axes['integrity'] = _finalize_axis(sl['integrity'], 1.0 - HARD_FAIL_CEILING * 0.5,
                                           prior['m_base'], 1.0 - HARD_FAIL_CEILING)
        axes['clip'] = _finalize_axis(sl['clip'], CLIP_CEILING * 0.5,
                                      max(2.0, prior['m_base'] * 0.5), CLIP_CEILING)

        d_total = sum(DIRICHLET_PRIOR) + sum(sl['dirichlet'])
        severity_mean = (sum((DIRICHLET_PRIOR[i] + sl['dirichlet'][i]) * SEVERITY_SCORES[i]
                             for i in range(4)) / d_total)
        replay = sorted(sl['replay_steps'], key=lambda step: (step['ts'] is None, step['ts'] or 0.0))
        slice_id = '|'.join(key)
        finalized[slice_id] = {
            'slice_id': slice_id,
            'agent_id': key[0], 'thinking': key[1], 'model': key[2],
            'role': key[3], 'specialty': key[4], 'complexity_tier': key[5],
            'prior': prior,
            'axes': axes,
            'quality_severity': round(severity_mean, 3),
            'quality_target_score': round(prior['target_quality'] * 100.0, 2),
            'quality_counts': {
                'trusted_n': sl['quality']['n'], 'user_n': sl['user_n'],
                'inspector_n': sl['inspector_n'], 'auto_fail_n': sl['auto_fail_n'],
            },
            'terminal_n': sl['terminal_n'], 'running_n': sl['running_n'],
            'burn_n': sl['burn_n'], 'is_burn': sl['is_burn'],
            'terminal_w': sl['terminal_w'], 'burn_w': sl['burn_w'], 'stalled_n': sl['stalled_n'],
            'band_flags': {
                'below_band': prior['structural_tier'] < prior['band_low'],
                'above_band': prior['structural_tier'] > prior['band_high'] or prior['overthink'],
                'in_band': prior['band_low'] <= prior['structural_tier'] <= prior['band_high'] and not prior['overthink'],
                'is_burn': sl['is_burn'], 'uncalibrated': prior['profile_source'] == 'fallback',
            },
            'priced_n': sl['priced_n'], 'priced_ok_n': sl['priced_ok_n'], 'spend': round(sl['spend'], 6),
            'replay_steps': replay[-MAX_REPLAY_STEPS:],
        }

    catalog = {
        'version': CAPABILITY_VERSION,
        'scoring_context': _to_json_safe(ctx),
        'slices': finalized,
        'peer_baselines': peer_baselines,
    }
    catalog['economics_by_agent'] = {
        aid: _group_economics(catalog, [sl for sl in finalized.values() if sl['agent_id'] == aid], 0)
        for aid in merged_strata
    }
    return catalog


# ---------------------------------------------------------------------------
# Assessment, findings, modifiers & group aggregation
# ---------------------------------------------------------------------------

def _assess_axes(view: Mapping[str, Any], exec_n: int, quality_n: int,
                 timely_n: int, terminal_n: int) -> Tuple[str, List[str]]:
    """Layer B assessment with negative precedence and non-exclusive findings.

    Weak execution/quality, timeout, and deadline checks always take precedence.
    Above expectation means >=3pp gain over structural p0 with P(p > p0) >= .90,
    adequate evidence, mean >= max(.72, target - .02), and P(p > target) >= .50;
    it does not demand extreme upper-tail superiority to both prior and target.
    Meets target instead means viable credible parity: mean >= max(.72,
    target - .02) and P(p > target - .05) >= .70 (a one-sided 5pp ROPE
    tolerance, not superiority). All positive verdicts require execution mean
    >= max(.72, exec_target - .03), even if quality alone supplies the evidence.
    Each positive axis must pass its own n/weight gate and viability floor.
    Deadline-pressure findings use the calibrated timely target when supplied.
    """
    findings: List[str] = []
    if terminal_n == 0 or (exec_n == 0 and quality_n == 0):
        return 'insufficient_evidence', ['no_terminal_evidence']

    ex, qu, ti, cl = view['exec'], view['quality'], view['timely'], view['clip']
    e_target, q_target = view['exec_target'], view['quality_target']
    t_target = view.get('timely_target', TIMELINESS_TARGET)
    q_weak = quality_n >= 3 and qu['w_sum'] >= 2.0 and (
        qu['p_above_target'] <= 0.10 or (qu['mean'] < q_target - 0.12 and quality_n >= 5)
    )
    e_weak = exec_n >= 5 and ex['w_sum'] >= 3.0 and (
        ex['p_above_target'] <= 0.10
        or (ex['mean'] < e_target - 0.08 and ex['p_above_prior'] <= 0.05)
    )
    if exec_n >= 5 and 1.0 - view['integrity']['mean'] > HARD_FAIL_CEILING and view['integrity']['hi90'] < 0.95:
        e_weak = True
    if e_weak:
        findings.append('exec_below_target')
    if q_weak:
        findings.append('quality_below_target')

    t_prone = cl['n'] >= 5 and cl['w_sum'] >= 3.0 and cl['p_above_target'] >= 0.90
    if cl['n'] >= 3 and cl['mean'] > CLIP_CEILING:
        findings.append('elevated_clip_hazard')
    if view['stalled_n'] >= 2 and view['stalled_n'] / max(1, exec_n) > HARD_FAIL_CEILING:
        t_prone = True
        findings.append('repeated_stalled_timeouts')

    d_weak = timely_n >= 5 and ti['w_sum'] >= 3.0 and ti['p_above_target'] <= 0.10
    if timely_n >= 3 and ti['mean'] < t_target:
        findings.append('deadline_pressure')
    if quality_n == 0 and terminal_n >= 3:
        findings.append('trusted_quality_missing')

    if e_weak or q_weak:
        other_strong = ((q_weak and not e_weak and ex['p_above_prior'] >= 0.80 and exec_n >= 5)
                        or (e_weak and not q_weak and qu['p_above_prior'] >= 0.80 and quality_n >= 3))
        if other_strong:
            findings.append('mixed_axis_signals')
            return 'mixed', findings
        return ('quality_weak' if q_weak else 'exec_weak'), findings
    if t_prone:
        return 'timeout_prone', findings
    if d_weak:
        return 'deadline_weak', findings

    informative = (exec_n >= 5 and ex['w_sum'] >= 3.0) or (quality_n >= 3 and qu['w_sum'] >= 2.0)
    if not informative:
        findings.append('small_sample_wide_ci')
        return 'inconclusive', findings

    # Above-prior gains need viable absolute performance, not .85 target-tail
    # superiority. Quality cannot excuse sub-floor or target-minus-3pp execution.
    exec_above = (exec_n >= 5 and ex['w_sum'] >= 3.0 and (ex['mean'] - ex['p0']) * 100.0 >= 3.0
                  and ex['p_above_prior'] >= 0.90
                  and ex['mean'] >= max(MIN_VIABILITY_FLOOR, e_target - 0.02)
                  and ex['p_above_target'] >= 0.50)
    qual_above = (quality_n >= 3 and qu['w_sum'] >= 2.0 and (qu['mean'] - qu['p0']) * 100.0 >= 3.0
                  and qu['p_above_prior'] >= 0.90
                  and qu['mean'] >= max(MIN_VIABILITY_FLOOR, q_target - 0.02)
                  and qu['p_above_target'] >= 0.50)
    if exec_above or (qual_above and ex['mean'] >= max(MIN_VIABILITY_FLOOR, e_target - 0.03)):
        findings.append('credible_above_prior')
        return 'above_expectation', findings

    # Credible parity allows a 5pp lower-tail ROPE but never waives viability:
    # each qualifying mean must meet the floor and be within 2pp of target.
    p_exec_band = 1.0 - betainc(ex['alpha'], ex['beta'], max(0.05, e_target - 0.05))
    p_qual_band = 1.0 - betainc(qu['alpha'], qu['beta'], max(0.05, q_target - 0.05))
    exec_meets = (exec_n >= 5 and ex['w_sum'] >= 3.0
                  and ex['mean'] >= max(MIN_VIABILITY_FLOOR, e_target - 0.02) and p_exec_band >= 0.70)
    qual_meets = (quality_n >= 3 and qu['w_sum'] >= 2.0
                  and qu['mean'] >= max(MIN_VIABILITY_FLOOR, q_target - 0.02) and p_qual_band >= 0.70)
    if (exec_meets or qual_meets) and ex['mean'] >= max(MIN_VIABILITY_FLOOR, e_target - 0.03):
        findings.append('within_target_band')
        return 'meets_target', findings

    findings.append('ci_straddles_target')
    return 'inconclusive', findings


def _axis_public(axis: Mapping[str, Any], target: float) -> Dict[str, Any]:
    out = dict(axis)
    out['target'] = round(target, 4)
    return out


def _slice_assessment(slice_row: Mapping[str, Any]) -> Tuple[str, List[str]]:
    axes = slice_row['axes']
    view = {
        'exec': axes['exec'], 'quality': axes['quality'], 'timely': axes['timely'],
        'integrity': axes['integrity'], 'clip': axes['clip'],
        'exec_target': slice_row['prior']['target_exec'],
        'quality_target': slice_row['prior']['target_quality'],
        'timely_target': slice_row['prior']['target_timely'],
        'stalled_n': slice_row['stalled_n'],
    }
    return _assess_axes(view, axes['exec']['n'], axes['quality']['n'],
                        axes['timely']['n'], slice_row['terminal_n'])


def _group_modifiers(selected_slices: Sequence[Mapping[str, Any]],
                     econ: Mapping[str, Any]) -> List[str]:
    """Derive one coherent allocation/economics assessment on catalog support."""
    total_w = sum(sl['terminal_w'] for sl in selected_slices)
    def share(flag: str) -> float:
        return sum(sl['terminal_w'] for sl in selected_slices if sl['band_flags'][flag]) / total_w if total_w else 0.0
    below_share, above_share = share('below_band'), share('above_band')
    above_burn_share = (sum(sl['burn_w'] for sl in selected_slices if sl['band_flags']['above_band'])
                        / total_w if total_w else 0.0)
    mods: List[str] = []
    if below_share >= 0.5 and above_share < 0.5:
        mods.append('prior_below_band')
    if above_share >= 0.5 and below_share < 0.5:
        mods.append('prior_above_band')
    if share('uncalibrated') >= 0.5:
        mods.append('uncalibrated')
    if above_share >= 0.5 and above_burn_share >= 0.5:
        mods.append('burn_exempt')
    if econ['reliable'] and econ['priced_runs'] >= 3:
        eff = econ['matched_eff']
        if eff is not None and eff >= 1.15:
            mods.append('cost_efficient')
        elif (eff is not None and eff <= 0.80) or econ['zero_ok_strata'] > 0:
            mods.append('cost_heavy')
    if ('prior_above_band' in mods and 'burn_exempt' not in mods and 'cost_heavy' not in mods):
        mods.append('overkill_candidate')
    if sum(sl['terminal_n'] for sl in selected_slices) > 0 and econ['priced_runs'] == 0:
        mods.append('unpriced')
    return sorted(mods, key=ALLOCATION_MODIFIERS.index)


def _slice_modifiers(slice_row: Mapping[str, Any], econ: Mapping[str, Any]) -> List[str]:
    return _group_modifiers([slice_row], econ)


def _group_slice_weights(
    group_rows: Iterable[Mapping[str, Any]],
    catalog: Mapping[str, Any],
    scoring_context: Mapping[str, Any],
    now: Any,
) -> Tuple[Dict[str, float], Dict[str, int], int, int]:
    """Resolve raw runs or pre-aggregated rows into catalog slice weights."""
    slices = catalog['slices']
    weights: Dict[str, float] = {}
    raw_counts: Dict[str, int] = {}
    terminal_total = 0
    raw_total = 0
    for row in group_rows:
        if not isinstance(row, dict):
            continue
        if _fm.is_observation_only(row):
            continue
        raw_total += 1
        if 'runs' in row and 'exit_class' not in row and 'run_id' not in row:
            role = _fm.normalize_role(row.get('role'))[0]
            tier = row.get('complexity_mode') or _mapping(row.get('scoring')).get('complexity_mode') or 'L2'
            tier = str(tier) if str(tier) in COMPLEXITY_TIERS else 'L2'
            sid = '|'.join((
                str(row.get('agent_id') or ''), str(row.get('thinking') or '').strip().lower(),
                str(row.get('model') or ''), role, _fm.normalize_specialty(row.get('specialty')), tier,
            ))
            if sid in slices:
                n = int(row.get('terminal_runs', row['runs']))
                weights[sid] = weights.get(sid, 0.0) + float(n)
                raw_counts[sid] = raw_counts.get(sid, 0) + n
                terminal_total += n
            continue
        sid = '|'.join(_run_slice_key(row, scoring_context))
        if sid not in slices:
            continue
        if classify_run_fact(row) == 'running':
            continue
        weights[sid] = weights.get(sid, 0.0) + _recency_weight(row, now)
        raw_counts[sid] = raw_counts.get(sid, 0) + 1
        terminal_total += 1
    return weights, raw_counts, terminal_total, raw_total


def _group_economics(catalog: Mapping[str, Any], selected_slices: Sequence[Mapping[str, Any]],
                     terminal_n: int) -> Dict[str, Any]:
    # Both numerator and coverage denominator describe the selected unfiltered
    # slices, not the number of rows left by an outcome/date UI filter.
    del terminal_n
    terminal_n = sum(sl['terminal_n'] for sl in selected_slices)
    strata: Dict[Tuple[str, str, str], Dict[str, float]] = {}
    for sl in selected_slices:
        key = (sl['agent_id'], sl['role'], sl['complexity_tier'])
        dst = strata.setdefault(key, {'priced_n': 0, 'ok_n': 0, 'spend': 0.0})
        dst['priced_n'] += sl['priced_n']
        dst['ok_n'] += sl['priced_ok_n']
        dst['spend'] += sl['spend']
    priced_n = sum(int(s['priced_n']) for s in strata.values())
    priced_ok_n = sum(int(s['ok_n']) for s in strata.values())
    total_spend = sum(s['spend'] for s in strata.values())
    matched_spend = expected_spend = 0.0
    zero_ok = matched_strata = peer_agents = 0
    for (aid, role, tier), stats in strata.items():
        baseline = catalog['peer_baselines'].get(aid, {}).get(f'{role}|{tier}')
        if baseline is None or stats['priced_n'] == 0:
            continue
        baseline_cpo, peers = baseline
        peer_agents = max(peer_agents, peers)
        matched_strata += 1
        matched_spend += stats['spend']
        expected_spend += stats['ok_n'] * baseline_cpo
        if stats['ok_n'] == 0 and stats['spend'] > 0:
            zero_ok += 1
    eff = expected_spend / matched_spend if matched_spend > 0 else None
    return {
        'matched_eff': _round(eff, 4), 'raw_eff': _round(eff, 4),
        'capped_display': _round(_clip(eff, 0.2, 3.0), 2) if eff is not None else None,
        'peer_agents': peer_agents, 'priced_runs': priced_n, 'priced_ok_n': priced_ok_n,
        'total_spend': _round(total_spend, 6), 'matched_spend': _round(matched_spend, 6),
        'expected_spend': _round(expected_spend, 6),
        'matched_spend_pct': _round(matched_spend / total_spend * 100.0, 2) if total_spend > 0 else 0.0,
        'pricing_coverage_pct': _round(priced_n / terminal_n * 100.0, 2) if terminal_n else None,
        'zero_ok_strata': zero_ok, 'reliable': matched_strata > 0,
    }


def _blend_axis(weighted_axes: Sequence[Tuple[float, Mapping[str, Any]]],
                target: float) -> Dict[str, Any]:
    """Moment-match the weighted average of independent slice probabilities."""
    weighted_axes = [(w, ax) for w, ax in weighted_axes if w > 0]
    if len(weighted_axes) == 1:
        return dict(weighted_axes[0][1])
    posterior = _linear_beta([(w, ax['alpha'], ax['beta']) for w, ax in weighted_axes])
    prior = _linear_beta([(w, ax['alpha0'], ax['beta0']) for w, ax in weighted_axes])
    total_w = sum(w for w, _ in weighted_axes)
    if posterior is None or prior is None or total_w <= 0.0:
        return _finalize_axis(_new_axis_acc(), 0.80, 1.0, target)
    a, b = posterior
    a0, b0 = prior
    mean, _, lo, hi = _beta_stats(a, b)
    p0 = sum(w * ax['p0'] for w, ax in weighted_axes) / total_w
    return {
        'n': sum(ax['n'] for _, ax in weighted_axes),
        'w_sum': round(sum(ax['w_sum'] for _, ax in weighted_axes), 4),
        'mean': round(mean, 6), 'lo90': round(lo, 6), 'hi90': round(hi, 6),
        'delta_pp': round((mean - p0) * 100.0, 3),
        'ci90_pp': [round((lo - p0) * 100.0, 3), round((hi - p0) * 100.0, 3)],
        'p0': round(p0, 6),
        'p_above_target': round(1.0 - betainc(a, b, target), 6),
        'p_above_prior': round(1.0 - betainc(a, b, p0), 6),
        'alpha0': round(a0, 6), 'beta0': round(b0, 6),
        'alpha': round(a, 6), 'beta': round(b, 6),
    }


def _dominant(counts: Mapping[str, int]) -> Optional[str]:
    present = [t for t in COMPLEXITY_TIERS if counts.get(t, 0) > 0]
    return max(present, key=lambda t: counts[t]) if present else None


def aggregate_group_capability(
    catalog: Mapping[str, Any],
    group_rows: Iterable[Mapping[str, Any]],
    *,
    outcomes: Optional[Mapping[str, Any]] = None,
    now: Any = None,
) -> Dict[str, Any]:
    """Aggregate catalog slice posteriors over raw runs or pre-aggregated rows."""
    del outcomes  # trusted outcomes are baked into the catalog at build time
    ctx = _mapping(catalog.get('scoring_context'))
    slices = catalog['slices']
    weights, raw_counts, terminal_n, raw_total = _group_slice_weights(group_rows, catalog, ctx, now)
    selected = [(sid, w, slices[sid]) for sid, w in sorted(weights.items()) if w > 0.0]

    tier_counts = {t: 0 for t in COMPLEXITY_TIERS}
    axis_names = ('exec', 'quality', 'timely', 'integrity', 'clip')
    replay_steps: List[Dict[str, Any]] = []
    for sid, w, sl in selected:
        tier = sl['complexity_tier']
        tier_counts[tier] += raw_counts.get(sid, 0)
        replay_steps.extend(sl['replay_steps'])

    group_axes: Dict[str, Any] = {}
    for axis_name in axis_names:
        eligible = [(sl['axes'][axis_name]['w_sum'], sl) for _, _, sl in selected]
        axis_w = sum(w for w, _ in eligible)
        if not axis_w:
            # Missing axis evidence still has catalog priors and calibrated
            # targets. Use the same support weights for both, never generic L2.
            eligible = [(sl['terminal_w'] or 1.0, sl) for _, _, sl in selected]
            axis_w = sum(w for w, _ in eligible)
        default_target = (EXEC_TARGETS['L2'] if axis_name == 'exec' else QUALITY_TARGETS['L2']
                          if axis_name == 'quality' else TIMELINESS_TARGET if axis_name == 'timely'
                          else 1.0 - HARD_FAIL_CEILING if axis_name == 'integrity' else CLIP_CEILING)
        target = (sum(w * sl['prior']['target_' + axis_name] for w, sl in eligible) / axis_w
                  if axis_w and axis_name in ('exec', 'quality', 'timely') else default_target)
        group_axes[axis_name] = (dict(selected[0][2]['axes'][axis_name]) if len(selected) == 1 else
                                 _blend_axis([(w, sl['axes'][axis_name]) for w, sl in eligible], target))
        if axis_name in ('exec', 'quality', 'timely'):
            group_axes[axis_name + '_target'] = target

    exec_n = sum(sl['axes']['exec']['n'] for _, _, sl in selected)
    quality_n = sum(sl['axes']['quality']['n'] for _, _, sl in selected)
    timely_n = sum(sl['axes']['timely']['n'] for _, _, sl in selected)
    group_axes['stalled_n'] = sum(sl['stalled_n'] for _, _, sl in selected)

    support_terminal_n = sum(sl['terminal_n'] for _, _, sl in selected)
    assessment, findings = _assess_axes(group_axes, exec_n, quality_n, timely_n, support_terminal_n)
    if len(selected) >= 2:
        slice_results = [_slice_assessment(sl) for _, _, sl in selected
                         if sl['axes']['exec']['n'] >= 3 or sl['axes']['quality']['n'] >= 3]
        verdicts = {verdict for verdict, _ in slice_results}
        if (verdicts.intersection(('quality_weak', 'exec_weak', 'timeout_prone', 'deadline_weak'))
                and verdicts.intersection(('meets_target', 'above_expectation'))):
            assessment = 'mixed'
            findings = list(dict.fromkeys(findings + [f for _, fs in slice_results for f in fs]
                                          + ['mixed_slice_signals']))

    count_sum = sum(tier_counts.values())
    mode = _dominant(tier_counts)
    significant_tiers = [t for t in COMPLEXITY_TIERS
                         if tier_counts[t] > 0 and (tier_counts[t] >= 0.15 * count_sum or t == mode)]
    low_t, high_t = (significant_tiers[0], significant_tiers[-1]) if significant_tiers else (None, None)
    mixed = ((count_sum - tier_counts[mode]) / count_sum > 0.20) if count_sum > 0 and mode is not None else False
    complexity_summary = {
        'mode': mode, 'min': low_t, 'max': high_t, 'mixed': mixed,
        'label': f'{low_t}-{high_t}' if mixed and low_t != high_t else (mode or 'none'),
        'counts': tier_counts,
    }

    covered = [t for t in COMPLEXITY_TIERS if any(sl['complexity_tier'] == t for _, _, sl in selected)]
    coverage = sum(REFERENCE_TIER_MIX[t] for t in covered)
    reference_counts = {t: sum(sl['terminal_n'] for sl in slices.values()
                               if sl['complexity_tier'] == t) for t in covered}
    if sum(reference_counts.values()) == 0:
        reference_counts = {t: REFERENCE_TIER_MIX[t] for t in covered}
    reference_total = sum(reference_counts.values())
    reference_weights = {t: n / reference_total for t, n in reference_counts.items()} if reference_total else {}
    standardized_axes = {}
    for axis_name in ('exec', 'quality', 'timely'):
        tier_axes = []
        tier_targets = []
        for t in covered:
            tier_slices = [(sl['axes'][axis_name]['w_sum'], sl) for _, _, sl in selected if sl['complexity_tier'] == t]
            tier_w = sum(w for w, _ in tier_slices)
            if not tier_w:
                # An unrated axis contributes its prior, not invented evidence.
                # Weight its target by exactly the same terminal support.
                tier_slices = [(sl['terminal_w'] or 1.0, sl) for _, sl in tier_slices]
                tier_w = sum(w for w, _ in tier_slices)
            tier_structural = (EXEC_TARGETS[t] if axis_name == 'exec' else QUALITY_TARGETS[t]
                               if axis_name == 'quality' else TIMELINESS_TARGET)
            target = (sum(w * sl['prior']['target_' + axis_name] for w, sl in tier_slices) / tier_w
                      if tier_w else tier_structural)
            axis_inputs = [(w, sl['axes'][axis_name]) for w, sl in tier_slices]
            ax = _blend_axis(axis_inputs, target)
            tier_axes.append((reference_weights[t], ax))
            tier_targets.append((reference_weights[t], target))
        target = sum(w * t for w, t in tier_targets) if tier_targets else group_axes[axis_name + '_target']
        standardized_axes[axis_name] = _axis_public(_blend_axis(tier_axes, target), target)
    standardized_mix = {
        'tiers': {t: {'weight': reference_weights.get(t, 0.0), 'covered': t in covered} for t in COMPLEXITY_TIERS},
        'weights': reference_weights,
        'axes': standardized_axes,
        'standardized_p_ok': _round(standardized_axes['exec']['mean'], 4) if covered else None,
    }
    observed_mix = {t: round(tier_counts[t] / count_sum, 4) for t in COMPLEXITY_TIERS} if count_sum else {}

    selected_slices = [sl for _, _, sl in selected]
    econ = _group_economics(catalog, selected_slices, terminal_n)
    modifiers = _group_modifiers(selected_slices, econ)
    replay_steps.sort(key=lambda s: (s['ts'] is None, s['ts'] or 0.0))

    public_axes = {
        k: _axis_public(v, group_axes[k + '_target']) if k in ('exec', 'quality', 'timely') else dict(v)
        for k, v in group_axes.items() if k in ('exec', 'quality', 'timely', 'integrity', 'clip')
    }
    return {
        'version': CAPABILITY_VERSION,
        'assessment': assessment,
        'findings': findings,
        'modifiers': modifiers,
        'runs': raw_total,
        'terminal_runs': terminal_n,
        'evidence': {'exec_n': exec_n, 'quality_n': quality_n, 'timely_n': timely_n,
                     'clip_n': sum(sl['axes']['clip']['n'] for _, _, sl in selected),
                     'stalled_n': group_axes['stalled_n']},
        'axes': public_axes,
        'observed_mix': observed_mix,
        'standardized_mix': standardized_mix,
        'standardized_coverage': round(coverage, 4),
        'complexity_summary': complexity_summary,
        'economics': econ,
        'replay_steps': replay_steps[-MAX_REPLAY_STEPS:],
    }


def annotate_runs_capability(
    runs: Iterable[Mapping[str, Any]],
    catalog: Mapping[str, Any],
    *,
    scoring_context: Optional[Mapping[str, Any]] = None,
    outcomes: Optional[Mapping[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Return shallow copies with slice capability annotations from the catalog."""
    del outcomes
    ctx = _mapping(scoring_context) if scoring_context is not None else _mapping(catalog.get('scoring_context'))
    slices = catalog['slices']
    result: List[Dict[str, Any]] = []
    for run in runs:
        if not isinstance(run, dict):
            continue
        key = _run_slice_key(run, ctx)
        sl = slices.get('|'.join(key))
        fact = classify_run_fact(run)
        if sl is None:
            result.append(dict(run, capability={
                'version': CAPABILITY_VERSION, 'run_fact': fact,
                'slice_assessment': 'insufficient_evidence', 'findings': ['slice_not_in_catalog'],
                'modifiers': ['unpriced'], 'complexity_tier': _run_complexity(run, ctx),
                'at_dispatch_tier': run.get('agent_tier'), 'axes': {},
            }))
            continue
        assessment, findings = _slice_assessment(sl)
        econ = _group_economics(catalog, [sl], sl['terminal_n'])
        dispatch_tier = run.get('agent_tier')
        if not (isinstance(dispatch_tier, int) and not isinstance(dispatch_tier, bool) and dispatch_tier > 0):
            dispatch_tier = sl['prior']['structural_tier']
        axes_view = {
            name: _axis_public(sl['axes'][name], sl['prior'][target])
            for name, target in (('exec', 'target_exec'), ('quality', 'target_quality'),
                                 ('timely', 'target_timely'))
        }
        axes_view['integrity'] = dict(sl['axes']['integrity'])
        axes_view['clip'] = dict(sl['axes']['clip'])
        result.append(dict(run, capability={
            'version': CAPABILITY_VERSION,
            'run_fact': fact,
            'slice_assessment': assessment,
            'findings': findings,
            'modifiers': _slice_modifiers(sl, econ),
            'economics': econ,
            'complexity_tier': _run_complexity(run, ctx),
            'at_dispatch_tier': dispatch_tier,
            'axes': axes_view,
        }))
    return result


# ---------------------------------------------------------------------------
# Self-tests
# ---------------------------------------------------------------------------

def _mk_run(
    rid: str,
    agent: str = 'kcode',
    thinking: str = 'high',
    model: str = 'kimi-k2',
    role: str = 'project-coding',
    specialty: str = 'backend-systems',
    exit_class: str = 'ok',
    cost: Optional[float] = 0.20,
    dur: float = 40.0,
    outcome: Optional[str] = None,
    source: Optional[str] = None,
    pool: str = 'std',
    ts: float = 1_700_000_000.0,
    is_burn: bool = False,
    timing: Optional[Mapping[str, Any]] = None,
    complexity_tier: Optional[str] = None,
) -> Dict[str, Any]:
    run: Dict[str, Any] = {
        'run_id': rid, 'agent_id': agent, 'thinking': thinking, 'model': model,
        'role': role, 'specialty': specialty, 'exit_class': exit_class,
        'duration_s': dur, 'pool': pool, 'ts': ts, 'is_burn': is_burn,
    }
    if complexity_tier is not None:
        run['complexity_tier'] = complexity_tier
    if cost is not None:
        run['cost_api_eq'] = cost
    if outcome is not None:
        run['outcome'] = outcome
        run['outcome_source'] = source
    if timing is not None:
        run['timing'] = dict(timing)
    return run


def _test_context() -> Dict[str, Any]:
    return {
        'roles': {
            'scout': {'min_tier': 1, 'deadline_s': 45},
            'fast-task': {'min_tier': 1, 'deadline_s': 90},
            'project-coding': {'min_tier': 2, 'deadline_s': 300},
            'review': {'min_tier': 3, 'deadline_s': 240},
            'advisor': {'min_tier': 3, 'deadline_s': 120},
        },
        'profiles': {
            'kcode': {'roles': {'project-coding': 2, 'review': 3}, 'qw': 1.0,
                      'prior_dur_s': {'default': 60, 'project-coding': 70}},
            'strong': {'roles': {'project-coding': 4, 'review': 4, 'scout': 4, 'fast-task': 4}, 'qw': 1.4,
                       'specialty_authorities': ['backend-systems']},
            'weak': {'roles': {'project-coding': 1, 'review': 2, 'fast-task': 2}, 'qw': 0.7},
            'peer2': {'roles': {'project-coding': 3}},
        },
        'agents': {
            'kcode': {'model': 'kimi-k2', 'default_thinking': 'high'},
            'strong': {'model': 'claude-opus-4', 'default_thinking': 'high'},
            'weak': {'model': 'gemini-flash', 'default_thinking': 'medium'},
            'peer2': {'model': 'gpt-5-codex', 'default_thinking': 'high'},
            'donor-clone': {'model': 'vendor/kimi-k2-high'},
        },
        'burn_pools': {'burn'},
    }


def run_self_tests() -> List[Tuple[str, bool, str]]:
    tests: List[Tuple[str, bool, str]] = []

    def check(name: str, cond: bool, detail: str = '') -> None:
        tests.append((name, bool(cond), detail))

    check('recorded complexity tiers override role-derived capability slices',
          all(_run_complexity({'role': 'scout', 'complexity_tier': tier}, {}) == tier
              for tier in ('L0', 'L1', 'L2', 'L3', 'L4')))
    l0_run = _mk_run('lookup-provenance', role='scout', complexity_tier='L0')
    l0_catalog = build_capability_catalog([l0_run], scoring_context=_test_context())
    l0_annotated = annotate_runs_capability([l0_run], l0_catalog)[0]
    check('L0 capability annotation preserves persisted provenance with the legacy reference mix',
          l0_annotated['complexity_tier'] == l0_annotated['capability']['complexity_tier'] == 'L0'
          and REFERENCE_TIER_MIX == {'L1': 0.25, 'L2': 0.25, 'L3': 0.25, 'L4': 0.25}
          and 'slice_not_in_catalog' not in l0_annotated['capability']['findings'])
    check('invalid recorded complexity falls back to role-derived tier',
          _run_complexity({'role': 'scout', 'complexity_tier': []}, {})
          == _run_complexity({'role': 'scout'}, {}))

    # 1. Incomplete Beta CDF / PPF accuracy & logit clamping.
    check('betainc(1,1,x) == x', all(abs(betainc(1, 1, x) - x) < 1e-13 for x in (0.0, 0.1, 0.5, 0.9, 1.0)))
    check('betainc(2,2,0.25) exact polynomial', abs(betainc(2, 2, 0.25) - (3 * 0.25 ** 2 - 2 * 0.25 ** 3)) < 1e-12)
    check('betainc symmetry', all(abs(betainc(a, b, x) - (1.0 - betainc(b, a, 1.0 - x))) < 1e-12
                                  for a, b in ((2, 5), (0.5, 0.5), (12, 3)) for x in (0.1, 0.37, 0.8)))
    roundtrip_err = max(abs(betainc(a, b, beta_ppf(a, b, q)) - q)
                        for a, b in ((0.5, 0.5), (2, 5), (9.92, 1.08), (20, 3))
                        for q in (0.01, 0.05, 0.25, 0.5, 0.9, 0.95, 0.99))
    check('beta_ppf roundtrip < 1e-10', roundtrip_err < 1e-10, f'max_err={roundtrip_err:.2e}')
    check('logit clamps endpoints', logit(0.0) == logit(1e-6) and logit(1.0) == logit(1.0 - 1e-6))
    check('sigmoid(logit(p)) roundtrip', all(abs(sigmoid(logit(p)) - p) < 1e-12 for p in (1e-4, 0.25, 0.82, 0.9999)))
    check('sigmoid stable extremes', sigmoid(-1000) == 0.0 and sigmoid(1000) == 1.0)

    # 2. Run facts, thinking semantics, and input immutability.
    facts = {
        'running': _mk_run('r', exit_class='running'),
        'ok': _mk_run('r', exit_class='ok'),
        'ok_extended': _mk_run('r', exit_class='ok', timing={'timeout_extensions': 1}),
        'timeout_clipped': _mk_run('r', exit_class='timeout_working'),
        'timeout_stalled': _mk_run('r', exit_class='timeout_stalled'),
        'exec_failed': _mk_run('r', exit_class='error'),
        'neutral': _mk_run('r', exit_class='cancelled'),
        'unknown_exit': {'run_id': 'r', 'ev': 'end'},
    }
    check('classify_run_fact covers all states',
          {k: classify_run_fact(v) for k, v in facts.items()} == {k: k for k in RUN_FACT_STATES})
    check('thinking_adjust L1 overthink gentle', thinking_adjust('xhigh', 'medium', 1) == (0.012, 1.24, 1.2))
    check('thinking_adjust L3 underthink penalty', thinking_adjust('low', 'high', 3) == (-0.15, 0.88, 0.9))
    check('thinking_adjust unknown neutral', thinking_adjust('turbo', 'high', 2) == (0.0, 1.0, 1.0))

    # 3. Structural slice priors: fallback, donor, authority uplift, timely curve.
    ctx = _test_context()
    fb = structural_slice_prior(ctx, 'unknown-agent', 'high', 'project-coding', '', 'L2')
    check('fallback prior T=2 m=2.5 q=0.75 d0=0.45*deadline',
          fb['profile_source'] == 'fallback' and fb['m_base'] == 2.5 and fb['structural_tier'] == 2
          and abs(fb['p_self_exec'] - 0.82) < 1e-6 and abs(fb['p_self_quality'] - 0.75) < 1e-6
          and abs(fb['d0'] - 0.45 * 300) < 1e-6)
    donor = structural_slice_prior(ctx, 'donor-clone', 'high', 'project-coding', '', 'L2')
    check('donor profile inherits curated m=6.0', donor['profile_source'] == 'donor' and donor['m_base'] == 6.0)
    auth = structural_slice_prior(ctx, 'strong', 'high', 'project-coding', 'backend-systems', 'L4')
    check('authority flag never inflates prior', auth['is_authority'] is True and auth['authority_uplift'] == 0.0)
    d0, dl = fb['d0'], fb['deadline_s']
    expected_timely = _clip(1.0 - ((4 * d0) / (4 * d0 + dl)) ** 5, 0.50, 0.94)
    check('timely closed-form curve', abs(fb['p_self_timely'] - expected_timely) < 1e-6)

    # 4. Leave-target-out zero double counting.
    solo_runs = [_mk_run(f's{i}', agent='solo', exit_class='ok') for i in range(5)]
    solo_cat = build_capability_catalog(solo_runs, scoring_context=ctx)
    solo_sl = next(iter(solo_cat['slices'].values()))
    check('single-slice agent has no self-borrowing',
          abs(solo_sl['axes']['exec']['p_borrowed'] - solo_sl['axes']['exec']['p0']) < 1e-9
          and solo_sl['axes']['exec']['delta_pp'] > 0)

    two_role_runs = (
        [_mk_run(f'rev{i}', agent='kcode', role='review', exit_class='error') for i in range(8)]
        + [_mk_run(f'pc{i}', agent='kcode', role='project-coding', exit_class='ok') for i in range(5)]
    )
    two_role_cat = build_capability_catalog(two_role_runs, scoring_context=ctx)
    pc_slice = two_role_cat['slices']['|'.join(_run_slice_key(two_role_runs[8], ctx))]
    rev_slice = two_role_cat['slices']['|'.join(_run_slice_key(two_role_runs[0], ctx))]
    more_rev_runs = two_role_runs + [_mk_run(f'revx{i}', agent='kcode', role='review', exit_class='error') for i in range(72)]
    more_rev_slice = build_capability_catalog(more_rev_runs, scoring_context=ctx)['slices'][rev_slice['slice_id']]
    check('leave-role-out borrows cross-role signal without target leakage',
          pc_slice['axes']['exec']['p_borrowed'] < pc_slice['axes']['exec']['p0'] - 0.10
          and rev_slice['axes']['exec']['p_borrowed'] > rev_slice['axes']['exec']['p0']
          and more_rev_slice['axes']['exec']['p_borrowed'] == rev_slice['axes']['exec']['p_borrowed'])

    # 5. Simpson's paradox: raw pooled rate reverses within-stratum ranking.
    simpson_runs = (
        [_mk_run(f'a4-{i}', agent='strong', role='review', exit_class='ok' if i < 10 else 'error') for i in range(20)]
        + [_mk_run(f'a1-{i}', agent='strong', role='fast-task', exit_class='ok') for i in range(2)]
        + [_mk_run(f'b4-{i}', agent='weak', role='review', exit_class='ok' if i < 1 else 'error') for i in range(8)]
        + [_mk_run(f'b1-{i}', agent='weak', role='fast-task', exit_class='ok' if i < 19 else 'error') for i in range(22)]
    )
    simp_cat = build_capability_catalog(simpson_runs, scoring_context=ctx)
    simp_group = aggregate_group_capability(simp_cat, simpson_runs)
    raw_a = 12 / 22
    raw_b = 20 / 30
    a_rev = simp_cat['slices']['|'.join(_run_slice_key(simpson_runs[0], ctx))]['axes']['exec']
    b_rev = simp_cat['slices']['|'.join(_run_slice_key(simpson_runs[22], ctx))]['axes']['exec']
    a_fast = simp_cat['slices']['|'.join(_run_slice_key(simpson_runs[20], ctx))]['axes']['exec']
    b_fast = simp_cat['slices']['|'.join(_run_slice_key(simpson_runs[30], ctx))]['axes']['exec']
    check('Simpson raw pooled reversal exists',
          raw_b > raw_a and a_rev['mean'] > b_rev['mean'] and a_fast['mean'] > b_fast['mean'],
          f'raw A={raw_a:.3f} B={raw_b:.3f}, rev A={a_rev["mean"]:.3f} B={b_rev["mean"]:.3f}, '
          f'fast A={a_fast["mean"]:.3f} B={b_fast["mean"]:.3f}')
    std_a = aggregate_group_capability(simp_cat, [r for r in simpson_runs if r['agent_id'] == 'strong'])['standardized_mix']
    std_b = aggregate_group_capability(simp_cat, [r for r in simpson_runs if r['agent_id'] == 'weak'])['standardized_mix']
    check('Simpson standardized ranking reverses the raw pooled ranking on shared fleet weights',
          raw_b > raw_a and std_a['standardized_p_ok'] > std_b['standardized_p_ok']
          and std_a['weights'] == std_b['weights']
          and all(std['standardized_p_ok'] == round(std['axes']['exec']['mean'], 4) for std in (std_a, std_b))
          and 0 < simp_group['standardized_coverage'] <= 1.0 and simp_group['complexity_summary']['mixed'] is True)

    # 6. kcode-like 4/5 -> inconclusive + cost_efficient.
    kcode_runs = (
        [_mk_run(f'k{i}', agent='kcode', exit_class='ok' if i < 4 else 'error', cost=0.10,
                 outcome='clean' if i < 4 else None, source='user' if i < 4 else None) for i in range(5)]
        + [_mk_run(f'p1-{i}', agent='strong', exit_class='ok', cost=0.50) for i in range(5)]
        + [_mk_run(f'p2-{i}', agent='peer2', exit_class='ok', cost=0.60) for i in range(5)]
    )
    kcode_cat = build_capability_catalog(kcode_runs, scoring_context=ctx)
    kcode_group = aggregate_group_capability(kcode_cat, [r for r in kcode_runs if r['agent_id'] == 'kcode'])
    check('kcode 4/5 is inconclusive, not exec_weak', kcode_group['assessment'] == 'inconclusive',
          f'assessment={kcode_group["assessment"]} findings={kcode_group["findings"]}')
    check('kcode 4/5 earns cost_efficient instead of underpowered verdict',
          'cost_efficient' in kcode_group['modifiers'] and kcode_group['assessment'] != 'exec_weak',
          f'mods={kcode_group["modifiers"]} econ={kcode_group["economics"]}')

    # 7. 5/5 strictly positive delta vs fixed p0; n=0 yields 0.0.
    five_runs = [_mk_run(f'f{i}', agent='kcode', exit_class='ok', outcome='clean', source='user') for i in range(5)]
    five_cat = build_capability_catalog(five_runs, scoring_context=ctx)
    five_group = aggregate_group_capability(five_cat, five_runs)
    five_sl = five_cat['slices']['|'.join(_run_slice_key(five_runs[0], ctx))]['axes']['exec']
    check('5/5 delta strictly positive vs fixed p0',
          five_sl['delta_pp'] > 0 and abs(five_sl['delta_pp'] - (five_sl['mean'] - five_sl['p0']) * 100) < 1e-3,
          f'delta={five_sl["delta_pp"]}pp')
    l1_five = [_mk_run(f'l1f{i}', agent='kcode', role='fast-task', exit_class='ok', outcome='clean', source='user') for i in range(5)]
    l1_group = aggregate_group_capability(build_capability_catalog(l1_five, scoring_context=ctx), l1_five)
    check('curated band-matched 5/5 reaches meets_target',
          l1_group['axes']['exec']['delta_pp'] > 0 and l1_group['assessment'] == 'meets_target',
          f'assessment={l1_group["assessment"]}')
    new_agent_runs = [_mk_run(f'na{i}', agent='new-agent', exit_class='ok', outcome='clean', source='user') for i in range(5)]
    new_group = aggregate_group_capability(build_capability_catalog(new_agent_runs, scoring_context=ctx), new_agent_runs)
    check('unprofiled 5/5 (m=2.5) qualifies above_expectation', new_group['assessment'] == 'above_expectation',
          f'assessment={new_group["assessment"]}')
    dragged = pc_slice['axes']['exec']
    check('delta_pp anchored to fixed p0 not dragged borrowed prior',
          dragged['p_borrowed'] < dragged['p0'] - 0.10
          and abs(dragged['delta_pp'] - (dragged['mean'] - dragged['p0']) * 100.0) < 1e-3
          and dragged['mean'] > dragged['p_borrowed'],
          f'p0={dragged["p0"]} borrowed={dragged["p_borrowed"]} delta={dragged["delta_pp"]}')
    neutral_only = build_capability_catalog([_mk_run('n0', exit_class='cancelled')], scoring_context=ctx)
    n0_sl = next(iter(neutral_only['slices'].values()))
    check('n=0 exec delta is 0.0', n0_sl['axes']['exec']['n'] == 0 and n0_sl['axes']['exec']['delta_pp'] == 0.0)

    # 8. Zero-OK cost waste retention.
    waste_runs = (
        [_mk_run(f'w{i}', agent='kcode', exit_class='error', cost=1.0) for i in range(4)]
        + [_mk_run(f'q1-{i}', agent='strong', exit_class='ok', cost=0.5) for i in range(4)]
        + [_mk_run(f'q2-{i}', agent='peer2', exit_class='ok', cost=0.6) for i in range(4)]
    )
    waste_cat = build_capability_catalog(waste_runs, scoring_context=ctx)
    waste_group = aggregate_group_capability(waste_cat, waste_runs[:4])
    we = waste_group['economics']
    check('zero-OK failed spend retained in LOAO economics',
          we['priced_ok_n'] == 0 and we['zero_ok_strata'] == 1 and we['matched_spend_pct'] == 100.0
          and we['matched_eff'] == 0.0 and we['capped_display'] == 0.2 and we['reliable'] is True
          and 'cost_heavy' in waste_group['modifiers'], f'econ={we}')

    # 9. Filter invariance on outcome=fail.
    mixed_outcomes = [
        _mk_run(f'm{i}', outcome='clean' if i % 3 else 'fail', source='user',
                exit_class='ok' if i % 4 else 'error') for i in range(9)
    ]
    full_cat = build_capability_catalog(mixed_outcomes, scoring_context=ctx)
    fail_only = [r for r in mixed_outcomes if r['outcome'] == 'fail']
    full_annot = {r['run_id']: r['capability'] for r in annotate_runs_capability(mixed_outcomes, full_cat)}
    fail_annot = annotate_runs_capability(fail_only, full_cat)
    check('outcome=fail filter invariance against unfiltered catalog',
          all(r['capability'] == full_annot[r['run_id']] for r in fail_annot))

    # 10. n=1 Run Detail parity with single-run group aggregation.
    sample_run = mixed_outcomes[4]
    detail_cap = annotate_runs_capability([sample_run], full_cat)[0]['capability']
    group_cap = aggregate_group_capability(full_cat, [sample_run])
    check('n=1 Run Detail matches Scorecard group axes & assessment',
          detail_cap['slice_assessment'] == group_cap['assessment']
          and detail_cap['findings'] == group_cap['findings']
          and detail_cap['axes']['exec'] == group_cap['axes']['exec']
          and detail_cap['axes']['quality'] == group_cap['axes']['quality'])

    # 11. MNAR guard: untrusted / auto-exit outcomes never enter quality posterior.
    mnar_runs = [
        _mk_run('u0', outcome='clean', source=None),
        _mk_run('u1', outcome='clean', source='auto-exit'),
        _mk_run('u2', exit_class='error', outcome='fail', source='auto-exit'),
        _mk_run('t1', outcome='clean', source='user'),
        _mk_run('t2', outcome='rework', source='inspector'),
    ]
    mnar_cat = build_capability_catalog(mnar_runs, scoring_context=ctx)
    mnar_sl = next(iter(mnar_cat['slices'].values()))
    check('MNAR guard excludes untrusted & auto-exit outcomes',
          mnar_sl['axes']['quality']['n'] == 2 and mnar_sl['quality_counts'] == {
              'trusted_n': 2, 'user_n': 1, 'inspector_n': 1, 'auto_fail_n': 1},
          f'qc={mnar_sl["quality_counts"]}')
    untrusted_cat = build_capability_catalog(mnar_runs[:3], scoring_context=ctx)
    untrusted_sl = next(iter(untrusted_cat['slices'].values()))
    check('all-untrusted quality delta stays 0.0', untrusted_sl['axes']['quality']['n'] == 0
          and untrusted_sl['axes']['quality']['delta_pp'] == 0.0)

    # Execution/operational diagnostics must not enter any quality view, even
    # when historical events claimed trusted orchestrator provenance.
    leaked_runs = [_mk_run('leak-' + fact, exit_class=fact, outcome='takeover', source='orchestrator')
                   for fact in ('error', 'timeout_stalled', 'timeout_working', 'lost', 'cancelled', 'running')]
    leaked_runs += [dict(_mk_run('diag-' + evidence, outcome='rework', source='orchestrator'),
                         outcome_evidence_kind=evidence)
                    for evidence in ('operational_takeover', 'auto_rework')]
    before_leaks = json.dumps(leaked_runs, sort_keys=True)
    leak_cat = build_capability_catalog(leaked_runs, scoring_context=ctx)
    leak_sl = next(iter(leak_cat['slices'].values()))
    empty_quality = next(iter(build_capability_catalog([_mk_run('unrated-baseline')], scoring_context=ctx)['slices'].values()))
    check('execution failures and inferred transitions never leak into quality posterior/counts/severity/replay',
          leak_sl['axes']['quality']['n'] == leak_sl['axes']['quality']['w_sum'] == 0
          and leak_sl['quality_counts'] == dict(trusted_n=0, user_n=0, inspector_n=0, auto_fail_n=0)
          and leak_sl['quality_severity'] == empty_quality['quality_severity']
          and all(step['q'] is None and step['o'] == 'unrated' for step in leak_sl['replay_steps'])
          and json.dumps(leaked_runs, sort_keys=True) == before_leaks)
    explicit_quality = [_mk_run('explicit-' + label + fact + source, exit_class=fact, outcome=label, source=source)
                        for fact in ('ok', 'ok_extended') for label in ('takeover', 'fail')
                        for source in ('user', 'inspector', 'orchestrator')]
    explicit_cat = build_capability_catalog(explicit_quality, scoring_context=ctx)
    explicit_sl = next(iter(explicit_cat['slices'].values()))
    check('explicit takeover/fail assessments remain eligible on OK and extended OK runs',
          explicit_sl['axes']['quality']['n'] == 12 and explicit_sl['quality_counts']['trusted_n'] == 12
          and explicit_sl['quality_counts']['user_n'] == explicit_sl['quality_counts']['inspector_n'] == 4
          and all(step['q'] in (0, 15) and step['o'] in ('takeover', 'fail') for step in explicit_sl['replay_steps']))
    override_run = _mk_run('override-diag', outcome='clean', source='user')
    override = {'override-diag': dict(label='rework', source='orchestrator', evidence_kind='auto_rework')}
    override_sl = next(iter(build_capability_catalog([override_run], outcomes=override, scoring_context=ctx)['slices'].values()))
    check('outcome override evidence gates aggregation and replay identically',
          override_sl['axes']['quality']['n'] == 0 and override_sl['quality_counts']['trusted_n'] == 0
          and override_sl['replay_steps'][0]['q'] is None and override_sl['replay_steps'][0]['o'] == 'unrated')

    # 12. Burn exemption never hides Layer B exec_weak.
    burn_runs = [
        _mk_run(f'b{i}', agent='strong', role='scout', exit_class='ok' if i == 0 else 'error',
                is_burn=True, pool='burn') for i in range(5)
    ]
    burn_cat = build_capability_catalog(burn_runs, scoring_context=ctx)
    burn_group = aggregate_group_capability(burn_cat, burn_runs)
    check('burn_exempt modifier coexists with exec_weak alert',
          burn_group['assessment'] == 'exec_weak' and 'burn_exempt' in burn_group['modifiers']
          and 'prior_above_band' in burn_group['modifiers'], f'mods={burn_group["modifiers"]}')

    # 13. Recency half-life, running exclusion, replay window cap, JSON safety.
    now_ts = 1_700_000_000.0
    rec_runs = [
        _mk_run('fresh', ts=now_ts),
        _mk_run('half', ts=now_ts - 21 * 86400),
        _mk_run('ancient', ts=now_ts - 500 * 86400),
        _mk_run('live', exit_class='running', cost=99.0),
    ]
    rec_cat = build_capability_catalog(rec_runs, scoring_context=ctx, now=now_ts)
    rec_sl = next(iter(rec_cat['slices'].values()))
    check('21-day half-life weight 0.5 and 0.05 floor',
          abs(rec_sl['axes']['exec']['w_sum'] - (1.0 + 0.5 + 0.05)) < 1e-3)
    check('running attempts excluded from posteriors and spend',
          rec_sl['axes']['exec']['n'] == 3 and rec_sl['priced_n'] == 3 and rec_sl['running_n'] == 1)
    many_runs = [_mk_run(f'z{i}', ts=now_ts - i * 60) for i in range(55)]
    many_cat = build_capability_catalog(many_runs, scoring_context=ctx)
    many_sl = next(iter(many_cat['slices'].values()))
    check('replay_steps capped at 40 chronological',
          len(many_sl['replay_steps']) == 40 and many_sl['replay_steps'][-1]['ts'] == now_ts)
    try:
        json.dumps(many_cat)
        json_safe = True
    except (TypeError, ValueError):
        json_safe = False
    check('catalog is JSON-serializable', json_safe)

    # 14. Analytical prior/posterior curves survive every public view.
    curve_keys = ('alpha0', 'beta0', 'alpha', 'beta')
    five_cap = annotate_runs_capability(five_runs, five_cat)[0]['capability']
    check('public slice and single-slice group export exact Beta parameters',
          all(five_cap['axes'][name][key] == five_cat['slices'][five_sl_id]['axes'][name][key] > 0
              for five_sl_id in five_cat['slices'] for name in ('exec', 'quality', 'timely') for key in curve_keys)
          and all(five_group['axes'][name][key] == five_cap['axes'][name][key]
                  for name in ('exec', 'quality', 'timely') for key in curve_keys))
    borrowed_axis = pc_slice['axes']['exec']
    check('exported alpha0 and beta0 represent the borrowed prior at six decimals',
          abs(borrowed_axis['alpha0'] / (borrowed_axis['alpha0'] + borrowed_axis['beta0'])
              - borrowed_axis['p_borrowed']) < 1e-6
          and all(round(borrowed_axis[k], 6) == borrowed_axis[k] for k in curve_keys))
    check('multi-slice group exports moment-matched prior and posterior curves',
          all(simp_group['axes'][name][key] > 0 for name in ('exec', 'quality', 'timely') for key in curve_keys)
          and all(abs(simp_group['axes'][name]['mean']
                      - simp_group['axes'][name]['alpha'] / (simp_group['axes'][name]['alpha']
                                                            + simp_group['axes'][name]['beta'])) < 1e-6
                  for name in ('exec', 'quality', 'timely')))

    # 15. Standardized axes use the whole fleet's counts on covered support.
    std_runs = ([_mk_run(f'std-easy{i}', role='fast-task') for i in range(12)]
                + [_mk_run(f'std-hard{i}', role='project-coding', exit_class='error') for i in range(4)]
                + [_mk_run(f'std-peer{i}', agent='peer2', role='project-coding') for i in range(44)]
                + [_mk_run(f'std-uncovered{i}', agent='strong', role='review') for i in range(20)])
    std_cat = build_capability_catalog(std_runs, scoring_context=ctx)
    std_group = aggregate_group_capability(std_cat, std_runs[:16])
    std_axes = std_group['standardized_mix']['axes']
    std_slices = [sl for sl in std_cat['slices'].values() if sl['agent_id'] == 'kcode']
    std_expected = {name: _linear_beta([(12 if sl['complexity_tier'] == 'L1' else 48,
                                         sl['axes'][name]['alpha'], sl['axes'][name]['beta'])
                                        for sl in std_slices]) for name in ('exec', 'quality', 'timely')}
    schema = {'n', 'w_sum', 'mean', 'lo90', 'hi90', 'delta_pp', 'ci90_pp', 'p0', *curve_keys}
    check('standardized axes have full schema and fleet-count-weighted analytical curves',
          all(schema.issubset(std_axes[name]) and std_axes[name]['n'] == sum(sl['axes'][name]['n'] for sl in std_slices)
              and abs(std_axes[name]['alpha'] - std_expected[name][0]) < 2e-5
              and abs(std_axes[name]['beta'] - std_expected[name][1]) < 2e-5
              for name in std_expected)
          and abs(std_axes['exec']['mean'] - std_group['axes']['exec']['mean']) > 0.1
          and 'tiers' in std_group['standardized_mix'] and 'standardized_p_ok' in std_group['standardized_mix'])
    live_runs = [_mk_run('std-live-easy', role='fast-task', exit_class='running'),
                 _mk_run('std-live-hard', role='project-coding', exit_class='running', complexity_tier='L3')]
    live_cat = build_capability_catalog(live_runs, scoring_context=ctx)
    live_group = aggregate_group_capability(live_cat, live_runs)
    check('running-only groups provide no covered support or evidence',
          live_group['standardized_mix']['weights'] == {} and live_group['terminal_runs'] == 0
          and live_group['assessment'] == 'insufficient_evidence')
    # Exercise the zero-reference-count fallback independently of live exclusion.
    fallback_runs = [dict(r, exit_class='cancelled') for r in live_runs]
    fallback_cat = build_capability_catalog(fallback_runs, scoring_context=ctx)
    for sl in fallback_cat['slices'].values():
        sl['terminal_n'] = 0
    fallback_std = aggregate_group_capability(fallback_cat, fallback_runs)['standardized_mix']
    check('standardized axes fall back to reference tier mix when fleet terminal counts are zero',
          fallback_std['weights'] == {'L1': 0.5, 'L3': 0.5}
          and all(fallback_std['axes'][name]['n'] == 0 and abs(fallback_std['axes'][name]['mean']
              - sum(sl['axes'][name]['mean'] for sl in fallback_cat['slices'].values()) / 2) < 1e-6
              for name in ('exec', 'quality', 'timely')))
    empty_group = aggregate_group_capability(build_capability_catalog([], scoring_context=ctx), [])
    check('empty group standardized axes remain valid with no covered tiers',
          empty_group['assessment'] == 'insufficient_evidence' and empty_group['standardized_coverage'] == 0
          and all(schema.issubset(ax) and ax['n'] == 0 for ax in empty_group['standardized_mix']['axes'].values()))

    # 16. Complexity labels ignore noise; significant conflicting slices do not.
    easy_runs = [_mk_run(f'easy{i}', role='fast-task') for i in range(50)]
    hard_runs = [_mk_run(f'hard{i}', role='project-coding', exit_class='error', complexity_tier='L3') for i in range(12)]
    noise_runs = easy_runs + hard_runs[:1]
    noise_summary = aggregate_group_capability(build_capability_catalog(noise_runs, scoring_context=ctx), noise_runs)['complexity_summary']
    check('one stray L3 among fifty L1 runs does not create a mixed complexity label',
          noise_summary['mode'] == noise_summary['min'] == noise_summary['max'] == noise_summary['label'] == 'L1'
          and noise_summary['mixed'] is False and noise_summary['counts']['L3'] == 1)
    boundary_runs = easy_runs[:40] + hard_runs[:10]
    boundary_cat = build_capability_catalog(boundary_runs, scoring_context=ctx)
    boundary_summary = aggregate_group_capability(boundary_cat, boundary_runs)['complexity_summary']
    over_runs = easy_runs[:39] + hard_runs[:11]
    over_summary = aggregate_group_capability(build_capability_catalog(over_runs, scoring_context=ctx), over_runs)['complexity_summary']
    check('mixed complexity requires strictly more than twenty percent off-mode evidence',
          boundary_summary['mixed'] is False and boundary_summary['label'] == 'L1'
          and boundary_summary['max'] == 'L3' and over_summary['mixed'] is True and over_summary['label'] == 'L1-L3')
    wide_runs = [_mk_run(f'wide{i}', role='review', complexity_tier='L4') for i in range(20)] + easy_runs[:10]
    wide_summary = aggregate_group_capability(build_capability_catalog(wide_runs, scoring_context=ctx), wide_runs)['complexity_summary']
    check('twenty L4 plus ten L1 runs report significant L1-L4 mixed complexity',
          wide_summary['mixed'] is True and wide_summary['label'] == 'L1-L4' and wide_summary['mode'] == 'L4')
    conflict_group = aggregate_group_capability(boundary_cat, boundary_runs)
    verdicts = {_slice_assessment(sl)[0] for sl in boundary_cat['slices'].values()}
    check('strong easy slice cannot hide a significant failing hard slice',
          bool(verdicts.intersection(('meets_target', 'above_expectation')))
          and 'exec_weak' in verdicts and conflict_group['assessment'] == 'mixed'
          and 'mixed_slice_signals' in conflict_group['findings'] and 'exec_below_target' in conflict_group['findings'])
    noise_group = aggregate_group_capability(build_capability_catalog(noise_runs, scoring_context=ctx), noise_runs)
    check('insignificant failing slice does not manufacture a mixed-slice verdict',
          'mixed_slice_signals' not in noise_group['findings'])

    tier_context = dict(ctx, agent_tiers={'unknown-agent': 3})
    raw_fallback = structural_slice_prior(tier_context, 'unknown-agent', 'high', 'project-coding', '', 'L2')
    legacy_context = structural_slice_prior({'agent_tiers': {'unknown-agent': 3}},
                                           'unknown-agent', 'high', 'project-coding', '', 'L2')
    check('raw profile context keeps fallback strength despite routing-inferred tiers; tier-only callers remain compatible',
          raw_fallback['profile_source'] == 'fallback' and raw_fallback['m_base'] == FALLBACK_M_BASE
          and legacy_context['profile_source'] == 'context' and legacy_context['m_base'] == CURATED_M_BASE)

    # 17. Burn exemption replaces, rather than coexists with, overkill advice.
    burn_caps = annotate_runs_capability(burn_runs, burn_cat)
    nonburn_runs = [_mk_run(f'nonburn{i}', agent='strong', role='scout') for i in range(5)]
    nonburn_cat = build_capability_catalog(nonburn_runs, scoring_context=ctx)
    check('burn_exempt excludes overkill_candidate in run and group modifiers',
          'overkill_candidate' not in burn_group['modifiers']
          and all('burn_exempt' in r['capability']['modifiers'] and 'overkill_candidate' not in r['capability']['modifiers']
                  for r in burn_caps)
          and 'overkill_candidate' in annotate_runs_capability(nonburn_runs, nonburn_cat)[0]['capability']['modifiers'])

    # 18. Remaining P1 regressions: JSON serialization with peer baselines, joint burn share,
    # standardized unrated tier target, and filtered n=1 findings parity.
    check('multi-agent catalog with nonempty peer_baselines is JSON-serializable',
          bool(kcode_cat['peer_baselines'].get('kcode')) and bool(json.dumps(kcode_cat)))
    disjoint_burn_runs = (
        [_mk_run(f'db-a{i}', agent='strong', role='scout', is_burn=False) for i in range(5)]
        + [_mk_run(f'db-b{i}', agent='strong', role='review', is_burn=True, pool='burn') for i in range(5)]
    )
    disjoint_cat = build_capability_catalog(disjoint_burn_runs, scoring_context=ctx)
    disjoint_mods = aggregate_group_capability(disjoint_cat, disjoint_burn_runs)['modifiers']
    check('cross-slice in-band burn cannot grant burn_exempt to non-burn above-band runs',
          'prior_above_band' in disjoint_mods and 'burn_exempt' not in disjoint_mods)
    unrated_l1_l4 = (
        [_mk_run(f'ul1-{i}', agent='kcode', role='fast-task', outcome='clean', source='user') for i in range(5)]
        + [_mk_run(f'ul4-{i}', agent='kcode', role='review', complexity_tier='L4') for i in range(5)]
    )
    unrated_l1_l4_cat = build_capability_catalog(unrated_l1_l4, scoring_context=ctx)
    std_qual_target = aggregate_group_capability(unrated_l1_l4_cat, unrated_l1_l4)['standardized_mix']['axes']['quality']['target']
    check('standardized quality target preserves structural target on unrated L4 tier',
          abs(std_qual_target - 0.5 * (QUALITY_TARGETS['L1'] + QUALITY_TARGETS['L4'])) < 1e-4,
          f'target={std_qual_target}')
    unrated_five = [_mk_run(f'uf{i}', agent='kcode', role='project-coding') for i in range(5)]
    unrated_cat = build_capability_catalog(unrated_five, scoring_context=ctx)
    filtered_one_group = aggregate_group_capability(unrated_cat, unrated_five[:1])
    filtered_one_detail = annotate_runs_capability(unrated_five[:1], unrated_cat)[0]['capability']
    check('filtered 1-of-5 group findings and assessment match catalog-backed Run Detail',
          filtered_one_group['assessment'] == filtered_one_detail['slice_assessment']
          and filtered_one_group['findings'] == filtered_one_detail['findings']
          and 'trusted_quality_missing' in filtered_one_group['findings'])

    # 19. LOAO target math: pool slices before capping each distinct peer.
    def target_slice(agent: str, weight: float, rate: float, tier: str = 'L2',
                     thinking: str = 'high') -> Tuple[SliceKey, Dict[str, Any]]:
        key = (agent, thinking, 'test-model', 'project-coding', '', tier)
        sl = _empty_slice(key)
        for axis in ('exec', 'quality', 'timely'):
            sl[axis].update(w=weight, y=weight * rate, n=int(weight))
        return key, sl

    capped_slices = dict([
        target_slice('subject', 30, 0.83),
        target_slice('superstar', 50, 1.0),
        target_slice('superstar', 50, 1.0, thinking='low'),
        target_slice('ordinary-a', 12, 0.65),
        target_slice('ordinary-b', 12, 0.65),
    ])
    before_targets = repr(capped_slices)
    capped_targets = _compute_tier_targets(capped_slices)[('subject', 'L2')]
    peer_rate = (1.0 + 0.65 + 0.65) / 3.0
    anchors = {'exec': EXEC_TARGET_ANCHORS['L2'], 'quality': QUALITY_TARGETS['L2'],
               'timely': TIMELINESS_TARGET}
    check('LOAO targets equal capped-peer shrinkage mean on all three axes',
          all(abs(capped_targets[axis] - (12 * anchor + 36 * peer_rate) / 48) < 1e-12
              and min(anchor, peer_rate) < capped_targets[axis] < max(anchor, peer_rate)
              for axis, anchor in anchors.items()), f'targets={capped_targets}')
    balanced_slices = dict([target_slice('subject', 30, 0.83),
                            target_slice('superstar', 12, 1.0),
                            target_slice('ordinary-a', 12, 0.65),
                            target_slice('ordinary-b', 12, 0.65)])
    check('100-run peer split across configurations has only 12-run influence',
          capped_targets == _compute_tier_targets(balanced_slices)[('subject', 'L2')]
          and abs(capped_targets['exec'] - 0.77) < 1e-12)
    own_changed = dict(capped_slices)
    own_changed.update([target_slice('subject', 1000, 0.0),
                        target_slice('subject', 1000, 1.0, thinking='low')])
    own_changed.update([target_slice('unrelated-tier', 1000, 1.0, tier='L4')])
    check('target excludes all own configurations and other complexity tiers',
          capped_targets == _compute_tier_targets(own_changed)[('subject', 'L2')])
    check('tier target helper is pure and handles empty catalogs',
          repr(capped_slices) == before_targets and _compute_tier_targets({}) == {})

    bounds_ok = True
    for tier in COMPLEXITY_TIERS:
        for endpoint, rate in enumerate((0.0, 1.0)):
            extreme = dict([target_slice('subject', 0, 0, tier),
                            target_slice('peer-a', 100, rate, tier),
                            target_slice('peer-b', 100, rate, tier)])
            targets = _compute_tier_targets(extreme)[('subject', tier)]
            bounds_ok = bounds_ok and all(targets[axis] == bounds[endpoint] for axis, bounds in (
                ('exec', EXEC_TARGET_BOUNDS[tier]), ('quality', QUALITY_TARGET_BOUNDS[tier]),
                ('timely', TIMELY_TARGET_BOUNDS)))
    check('every tier/axis target clips to both configured bounds', bounds_ok)
    fallback_targets = {'exec': EXEC_TARGETS['L2'], 'quality': QUALITY_TARGETS['L2'],
                        'timely': TIMELINESS_TARGET}
    sparse_cases = [
        dict([target_slice('subject', 100, 1.0), target_slice('subject', 100, 0.0, thinking='low')]),
        dict([target_slice('subject', 0, 0), target_slice('peer-a', 50, 1.0),
              target_slice('peer-a', 50, 1.0, thinking='low')]),
        dict([target_slice('subject', 0, 0), target_slice('peer-a', 3, 0.75),
              target_slice('peer-b', 4, 0.75)]),
    ]
    check('zero/one distinct peer or capped weight below eight keeps fixed fallbacks',
          all(_compute_tier_targets(slices)[('subject', 'L2')] == fallback_targets for slices in sparse_cases))
    asymmetric_slices = dict([target_slice('subject', 0, 0), target_slice('superstar', 100, 1.0),
                              target_slice('token-peer', 1, 0.50)])
    check('100-run peer plus one-run peer keeps all fixed target fallbacks',
          _compute_tier_targets(asymmetric_slices)[('subject', 'L2')] == fallback_targets)
    supported_slices = dict([target_slice('subject', 0, 0), target_slice('superstar', 12, 0.80),
                            target_slice('supporting-peer', 4, 0.50)])
    supported_targets = _compute_tier_targets(supported_slices)[('subject', 'L2')]
    check('12-run plus four-run peers calibrate at independent-support boundary',
          all(abs(supported_targets[axis] - (12 * anchor + 12 * 0.80 + 4 * 0.50) / 28) < 1e-12
              for axis, anchor in anchors.items()) and supported_targets != fallback_targets)
    threshold_slices = dict([target_slice('subject', 0, 0), target_slice('peer-a', 4, 0.75),
                             target_slice('peer-b', 4, 0.75)])
    check('two peers with exactly eight weighted observations enable calibration',
          abs(_compute_tier_targets(threshold_slices)[('subject', 'L2')]['exec'] - 0.768) < 1e-12)
    # Distinct-agent count and support are axis-specific, not terminal-run counts.
    threshold_slices[('peer-a', 'high', 'test-model', 'project-coding', '', 'L2')]['quality'] = _new_axis_acc()
    for sl in threshold_slices.values():
        sl['timely'] = _new_axis_acc()
    axis_targets = _compute_tier_targets(threshold_slices)[('subject', 'L2')]
    check('missing trusted quality/timing peers fall back independently of execution',
          axis_targets['exec'] != fallback_targets['exec']
          and axis_targets['quality'] == fallback_targets['quality']
          and axis_targets['timely'] == fallback_targets['timely'])
    check('single-agent catalog and isolated structural priors retain fixed targets',
          all(solo_sl['prior']['target_' + axis] == expected for axis, expected in (
              ('exec', EXEC_TARGETS[solo_sl['complexity_tier']]),
              ('quality', QUALITY_TARGETS[solo_sl['complexity_tier']]), ('timely', TIMELINESS_TARGET)))
          and structural_slice_prior(ctx, 'solo', 'high', 'project-coding', '', 'L2')['target_exec'] == EXEC_TARGETS['L2'])

    # 20. Isolate Layer B positive rules with analytical Beta posteriors.
    def assessment_view(p0: float, mean: float, target: float, axis: str = 'exec',
                        weight: float = 30.0) -> Dict[str, Any]:
        view = {name: _finalize_axis(_new_axis_acc(), base, 6.0, axis_target)
                for name, base, axis_target in (
                    ('exec', 0.80, 0.80), ('quality', 0.80, 0.80),
                    ('timely', 0.90, TIMELINESS_TARGET),
                    ('integrity', 0.98, 1.0 - HARD_FAIL_CEILING), ('clip', 0.02, CLIP_CEILING))}
        view.update(exec_target=0.80, quality_target=0.80, stalled_n=0)
        # Fractional y is valid for recency-weighted sufficient statistics.
        view[axis] = _finalize_axis({'n': int(weight), 'w': weight,
                                     'y': mean * (weight + 6.0) - p0 * 6.0}, p0, 6.0, target)
        view[axis + '_target'] = target
        return view

    def assess_view(view: Mapping[str, Any]) -> Tuple[str, List[str]]:
        return _assess_axes(view, view['exec']['n'], view['quality']['n'], view['timely']['n'],
                            max(view['exec']['n'], view['quality']['n']))

    low_peer_slices = dict([target_slice('subject', 30, 0.83),
                           target_slice('peer-a', 12, 0.72), target_slice('peer-b', 12, 0.72)])
    low_target = _compute_tier_targets(low_peer_slices)[('subject', 'L2')]['exec']
    low_view = assessment_view(0.73, 0.83, low_target)
    check('S0=.73, mean=.83 vs LOAO target=.74 earns above_expectation',
          abs(low_target - 0.74) < 1e-12 and assess_view(low_view)[0] == 'above_expectation',
          f'target={low_target:.3f}, assessment={assess_view(low_view)[0]}')
    moderate_view = assessment_view(0.73, 0.83, 0.82)
    check('above_expectation needs median target support, not an extreme .85 tail',
          0.50 <= moderate_view['exec']['p_above_target'] < 0.85
          and assess_view(moderate_view)[0] == 'above_expectation')
    poor_view = assessment_view(0.50, 0.58, 0.56, weight=100)
    # Deliberately use a sub-floor target to isolate MIN_VIABILITY_FLOOR:
    # all other positive gates pass and negative precedence does not fire.
    check('viability floor keeps S0=.50, mean=.58 inconclusive despite target=.56',
          poor_view['exec']['p_above_prior'] >= 0.90 and poor_view['exec']['p_above_target'] >= 0.50
          and poor_view['exec']['mean'] - poor_view['exec']['p0'] >= 0.03
          and poor_view['exec']['mean'] >= poor_view['exec_target'] - 0.02
          and poor_view['exec']['mean'] < MIN_VIABILITY_FLOOR
          and assess_view(poor_view)[0] == 'inconclusive')
    poor_quality_view = assessment_view(0.50, 0.58, 0.56, axis='quality', weight=100)
    check('quality viability floor also blocks both positive verdicts below .72',
          poor_quality_view['quality']['p_above_prior'] >= 0.90
          and poor_quality_view['quality']['p_above_target'] >= 0.50
          and assess_view(poor_quality_view)[0] == 'inconclusive')
    near_floor_view = assessment_view(0.7068, 0.7068, 0.72, weight=100)
    check('execution mean .7068 cannot earn parity against target=.72',
          1.0 - betainc(near_floor_view['exec']['alpha'], near_floor_view['exec']['beta'], 0.67) >= 0.70
          and assess_view(near_floor_view)[0] == 'inconclusive')
    check('poor performance against real calibrated bounds retains negative precedence',
          assess_view(assessment_view(0.50, 0.58, low_target, weight=100))[0] == 'exec_weak')
    parity_view = assessment_view(0.80, 0.80, 0.80)
    parity_axis = parity_view['exec']
    p_parity_band = 1.0 - betainc(parity_axis['alpha'], parity_axis['beta'], 0.75)
    check('mean matching target earns meets_target via credible five-pp band parity',
          p_parity_band >= 0.70 and parity_axis['p_above_target'] < 0.85
          and assess_view(parity_view) == ('meets_target', ['trusted_quality_missing', 'within_target_band']),
          f'P(>target-5pp)={p_parity_band:.3f}')
    check('quality can independently earn credible target-band parity',
          assess_view(assessment_view(0.80, 0.80, 0.80, axis='quality'))[0] == 'meets_target')
    quality_gain_view = assessment_view(0.73, 0.83, 0.80, axis='quality')
    check('viable quality-only above-prior gain is accepted with adequate execution',
          assess_view(quality_gain_view)[0] == 'above_expectation')
    guarded_views = [quality_gain_view, assessment_view(0.80, 0.80, 0.80, axis='quality')]
    for view in guarded_views:
        view['exec'] = _finalize_axis(_new_axis_acc(), 0.75, 6.0, view['exec_target'])
    check('quality-only above/parity verdicts cannot bypass execution target-minus-three-pp guard',
          all(assess_view(view)[0] == 'inconclusive' for view in guarded_views))
    floor_guard_views = [assessment_view(0.73, 0.83, 0.80, axis='quality'),
                         assessment_view(0.80, 0.80, 0.80, axis='quality')]
    for view in floor_guard_views:
        view['exec_target'] = 0.72
        view['exec'] = _finalize_axis({'n': 30, 'w': 30.0, 'y': 30 * 0.7068}, 0.7068, 6.0, 0.72)
    check('execution .7068 with strong trusted quality stays inconclusive for gain and parity',
          all(assess_view(view)[0] == 'inconclusive' for view in floor_guard_views))
    weight_views = [assessment_view(0.73, 0.83, 0.80), assessment_view(0.80, 0.80, 0.80),
                    assessment_view(0.73, 0.83, 0.80, axis='quality'),
                    assessment_view(0.80, 0.80, 0.80, axis='quality')]
    for view in weight_views:
        axis = 'exec' if view['exec']['n'] else 'quality'
        view[axis]['w_sum'] = 2.9 if axis == 'exec' else 1.9
        # The other axis makes the view informative, but cannot earn a verdict.
        other = 'quality' if axis == 'exec' else 'exec'
        view[other]['n'], view[other]['w_sum'] = 5, 3.0
        view[other]['mean'] = view[other + '_target'] - 0.025
    check('each above/parity axis must pass its own effective-weight gate',
          all(assess_view(view)[0] == 'inconclusive' for view in weight_views))

    # 21. Calibration precedes finalization and survives all catalog-backed views.
    calibrated_own = ([_mk_run(f'cal-own-{think}-{i}', thinking=think, outcome='clean', source='user')
                       for think in ('high', 'low') for i in range(6)])
    calibrated_peers = [_mk_run(f'cal-{agent}-{i}', agent=agent, exit_class='ok' if i < 14 else 'error',
                                outcome='clean' if i < 14 else 'fail', source='user',
                                dur=40 if i < 7 else 400)
                        for agent in ('strong', 'peer2') for i in range(20)]
    calibrated_cat = build_capability_catalog(calibrated_own + calibrated_peers, scoring_context=ctx)
    own_slices = [sl for sl in calibrated_cat['slices'].values() if sl['agent_id'] == 'kcode']
    check('catalog axis tails and quality score use calibrated targets before finalization',
          all(sl['quality_target_score'] == round(sl['prior']['target_quality'] * 100, 2)
              and all(abs(sl['axes'][axis]['p_above_target'] - (1.0 - betainc(
                  sl['axes'][axis]['alpha'], sl['axes'][axis]['beta'], sl['prior']['target_' + axis]))) < 1e-6
                  for axis in ('exec', 'quality', 'timely')) for sl in own_slices)
          and all(own_slices[0]['prior']['target_' + axis] != fallback for axis, fallback in (
              ('exec', EXEC_TARGETS['L3']), ('quality', QUALITY_TARGETS['L3']), ('timely', TIMELINESS_TARGET))))
    calibrated_group = aggregate_group_capability(calibrated_cat, calibrated_own)
    calibrated_filtered = aggregate_group_capability(calibrated_cat, [calibrated_own[0], calibrated_own[6]])
    check('calibrated slice, blended group, and standardized targets stay mutually consistent',
          all(abs(calibrated_group['axes'][axis]['target'] - own_slices[0]['prior']['target_' + axis]) < 1e-4
              and calibrated_group['axes'][axis]['target'] == calibrated_group['standardized_mix']['axes'][axis]['target']
              for axis in ('exec', 'quality', 'timely')))
    check('filtered rows reuse unfiltered calibrated posteriors, targets, and assessment',
          calibrated_group['axes'] == calibrated_filtered['axes']
          and calibrated_group['standardized_mix'] == calibrated_filtered['standardized_mix']
          and calibrated_group['assessment'] == calibrated_filtered['assessment']
          and annotate_runs_capability(calibrated_own[:1], calibrated_cat)[0]['capability']
          == annotate_runs_capability(calibrated_own, calibrated_cat)[0]['capability'])

    # 22. Zero-axis-weight groups blend catalog priors and calibrated targets.
    unrated_configs = [_mk_run(f'unrated-{think}-{i}', thinking=think, complexity_tier='L3')
                       for think, count in (('high', 6), ('low', 18)) for i in range(count)]
    clean_peers = [_mk_run(f'clean-peer-{agent}-{i}', agent=agent, outcome='clean', source='user', complexity_tier='L3')
                   for agent in ('strong', 'peer2') for i in range(12)]
    unrated_configs_cat = build_capability_catalog(unrated_configs + clean_peers, scoring_context=ctx)
    unrated_configs_group = aggregate_group_capability(unrated_configs_cat, unrated_configs)
    single_unrated_group = aggregate_group_capability(unrated_configs_cat, unrated_configs[:1])
    unrated_quality = unrated_configs_group['axes']['quality']
    check('unrated L3 configurations preserve calibrated quality target in every group view',
          unrated_quality['n'] == 0 and unrated_quality['w_sum'] == 0.0
          and unrated_quality['target'] == single_unrated_group['axes']['quality']['target']
          == unrated_configs_group['standardized_mix']['axes']['quality']['target']
          == QUALITY_TARGET_BOUNDS['L3'][1])
    unrated_slices = [sl for sl in unrated_configs_cat['slices'].values() if sl['agent_id'] == 'kcode']
    prior_weight = sum(sl['terminal_w'] or 1.0 for sl in unrated_slices)
    prior_quality_mean = sum((sl['terminal_w'] or 1.0) * sl['axes']['quality']['mean']
                             for sl in unrated_slices) / prior_weight
    check('unrated multi-configuration group blends actual priors rather than a generic .80 Beta',
          abs(unrated_quality['mean'] - prior_quality_mean) < 1e-6
          and abs(unrated_quality['mean'] - unrated_configs_group['standardized_mix']['axes']['quality']['mean']) < 1e-6)
    missing_axis_runs = ([_mk_run(f'missing-l1-{i}', role='fast-task', dur=0) for i in range(6)]
                         + [_mk_run(f'missing-l4-{i}', role='review', dur=0) for i in range(18)])
    missing_axis_cat = build_capability_catalog(missing_axis_runs, scoring_context=ctx)
    missing_axis_group = aggregate_group_capability(missing_axis_cat, missing_axis_runs)
    missing_slices = list(missing_axis_cat['slices'].values())
    check('zero-evidence quality/timely group targets and priors use terminal support weights',
          all(missing_axis_group['axes'][axis]['n'] == 0
              and abs(missing_axis_group['axes'][axis]['target']
                      - sum(sl['terminal_w'] * sl['prior']['target_' + axis] for sl in missing_slices) / 24) < 1e-4
              and abs(missing_axis_group['axes'][axis]['mean']
                      - sum(sl['terminal_w'] * sl['axes'][axis]['mean'] for sl in missing_slices) / 24) < 1e-6
              for axis in ('quality', 'timely')))

    # 23. Deadline pressure follows the calibrated timely target in both callers.
    for mean, target, pressure in ((0.73, 0.70, False), (0.78, 0.82, True)):
        timely_view = assessment_view(0.80, 0.80, 0.80)
        timely_view['timely'] = _finalize_axis({'n': 3, 'w': 3.0, 'y': 3 * mean}, mean, 6.0, target)
        timely_view['timely_target'] = target
        timely_slice = {
            'axes': {name: timely_view[name] for name in ('exec', 'quality', 'timely', 'integrity', 'clip')},
            'prior': {'target_' + name: timely_view[name + '_target'] for name in ('exec', 'quality', 'timely')},
            'stalled_n': 0, 'terminal_n': 30,
        }
        check(f'deadline pressure uses calibrated timely target: mean={mean}, target={target}',
              ('deadline_pressure' in assess_view(timely_view)[1]) == pressure
              and _slice_assessment(timely_slice) == assess_view(timely_view))
        del timely_view['timely_target']
        check(f'legacy assessment without timely target retains .75 fallback: mean={mean}',
              ('deadline_pressure' in assess_view(timely_view)[1]) == (mean < TIMELINESS_TARGET))

    # 24. Observation-only native rows never contaminate catalog / baselines / tiers / group weighting.
    obs_base = (
        [_mk_run(f'obs-k{i}', agent='kcode', exit_class='ok' if i < 4 else 'error', cost=0.10,
                 outcome='clean' if i < 4 else None, source='user' if i < 4 else None) for i in range(5)]
        + [_mk_run(f'obs-p1-{i}', agent='strong', exit_class='ok', cost=0.50) for i in range(5)]
        + [_mk_run(f'obs-p2-{i}', agent='peer2', exit_class='ok', cost=0.60) for i in range(5)]
    )
    obs_native = [
        dict(_mk_run('obs-n1', agent='kcode', exit_class='error', cost=9.99, outcome='fail', source='user'), adapter='agy-native'),
        dict(_mk_run('obs-n2', agent='kcode', exit_class='ok', cost=0.01, outcome='clean', source='user'), adapter='agy-native'),
        dict(_mk_run('obs-n3', agent='strong', exit_class='cancelled', cost=9.99), telemetry_only=True),
        dict(_mk_run('obs-n4', agent='peer2', exit_class='error', cost=9.99, outcome='fail', source='user'), telemetry_only=True),
        dict(_mk_run('obs-n5', agent='kcode', exit_class='killed', cost=9.99), adapter='agy-native'),
    ]
    obs_cat_before = build_capability_catalog(obs_base, scoring_context=ctx)
    obs_cat_after = build_capability_catalog(obs_base + obs_native, scoring_context=ctx)
    check('capability catalog identical after injecting native rows',
          obs_cat_before == obs_cat_after
          and json.dumps(obs_cat_before, sort_keys=True, allow_nan=False) == json.dumps(obs_cat_after, sort_keys=True, allow_nan=False))
    check('capability group weighting identical after injecting native rows',
          aggregate_group_capability(obs_cat_before, obs_base) == aggregate_group_capability(obs_cat_after, obs_base + obs_native))

    # 24. User-edited baselines (agent_profiles override markers) drive Prior S0 transparently.
    user_ctx = copy.deepcopy(ctx)
    for tier in (1, 2, 3, 4):
        user_ctx['profiles'][f'user-t{tier}'] = {
            'roles': {'project-coding': tier}, 'qw': 1.0, 'prior_dur_s': {'default': 60}, '_profile_source': 'user',
            'specialty_authorities': ['backend-systems']}
        user_ctx['profiles'][f'cur-t{tier}'] = {'roles': {'project-coding': tier}, 'qw': 1.0,
                                                'prior_dur_s': {'default': 60}}
    user_ctx['profiles']['auto-new'] = {
        'roles': {'project-coding': 2}, 'qw': 1.0, 'prior_dur_s': {'default': 60},
        '_profile_source': 'user_auto', '_baseline_source': 'user_auto'}
    user_priors = {t: structural_slice_prior(user_ctx, f'user-t{t}', 'high', 'project-coding', '', 'L2')
                   for t in (1, 2, 3, 4)}
    check('user baseline T1/T2/T3/T4 drive Prior S0 72/82/90/95%',
          [round(user_priors[t]['p_self_exec'] * 100, 1) for t in (1, 2, 3, 4)] == [72.0, 82.0, 90.0, 95.0]
          and all(user_priors[t]['profile_source'] == 'user' and user_priors[t]['profile_origin'] == 'user'
                  and user_priors[t]['structural_tier'] == t and user_priors[t]['m_base'] == CURATED_M_BASE
                  for t in (1, 2, 3, 4)))
    check('user baseline priors are identical to a curated profile at the same tier',
          all({k: v for k, v in user_priors[t].items() if k not in ('profile_source', 'profile_origin', 'is_authority')}
              == {k: v for k, v in structural_slice_prior(user_ctx, f'cur-t{t}', 'high', 'project-coding', '',
                                                          'L2').items()
                  if k not in ('profile_source', 'profile_origin', 'is_authority')} for t in (1, 2, 3, 4)))
    check('user baseline keeps its explicit specialty authority',
          structural_slice_prior(user_ctx, 'user-t3', 'high', 'project-coding', 'backend-systems', 'L2')['is_authority']
          is True
          and structural_slice_prior(user_ctx, 'cur-t3', 'high', 'project-coding', 'backend-systems', 'L2')['is_authority']
          is False)
    auto_prior = structural_slice_prior(user_ctx, 'auto-new', 'high', 'project-coding', '', 'L2')
    check('user_auto baseline is the honest neutral T2 fallback prior (uncalibrated)',
          auto_prior['profile_source'] == 'fallback' and auto_prior['profile_origin'] == 'user_auto'
          and auto_prior['m_base'] == FALLBACK_M_BASE and auto_prior['structural_tier'] == 2
          and abs(auto_prior['p_self_exec'] - 0.82) < 1e-6 and abs(auto_prior['p_self_quality'] - 0.75) < 1e-6)
    check('curated and fallback priors report their own origin', 
          structural_slice_prior(user_ctx, 'cur-t3', 'high', 'project-coding', '', 'L2')['profile_origin'] == 'curated'
          and fb['profile_origin'] == 'fallback')
    auto_catalog = build_capability_catalog(
        [_mk_run('ua0', agent='auto-new', exit_class='ok', outcome='clean', source='user')], scoring_context=user_ctx)
    user_catalog = build_capability_catalog(
        [_mk_run('us0', agent='user-t3', exit_class='ok', outcome='clean', source='user')], scoring_context=user_ctx)
    check('capability catalog flags user_auto as uncalibrated and user as calibrated prior',
          bool(auto_catalog['slices']) and bool(user_catalog['slices'])
          and all(sl['band_flags']['uncalibrated'] is True for sl in auto_catalog['slices'].values())
          and all(sl['band_flags']['uncalibrated'] is False for sl in user_catalog['slices'].values()))

    # Curated-only donor resolution: user and user_auto profiles never donate to siblings.
    donor_ctx = {
        'agents': {
            'aaa-user-donor': {'model': 'vendor/shared-model-high'},
            'auto-donor': {'model': 'vendor/shared-model'},
            'cur-donor': {'model': 'shared-model-low'},
            'plain-sibling': {'model': 'shared-model'},
        },
        'profiles': {
            'aaa-user-donor': {'roles': {'project-coding': 4}, '_profile_source': 'user'},
            'auto-donor': {'roles': {'project-coding': 4}, '_profile_source': 'user_auto'},
        },
    }
    sibling_entry, sibling_src = _resolve_profile_entry(donor_ctx, 'plain-sibling')
    user_only_prior = structural_slice_prior(donor_ctx, 'plain-sibling', 'high', 'project-coding', '', 'L2')
    curated_ctx = copy.deepcopy(donor_ctx)
    curated_ctx['curated_profiles'] = {
        'cur-donor': {'roles': {'project-coding': 3}, 'qw': 1.0, 'prior_dur_s': {'default': 90}},
    }
    curated_entry, curated_src = _resolve_profile_entry(curated_ctx, 'plain-sibling')
    empty_curated_ctx = copy.deepcopy(curated_ctx)
    empty_curated_ctx['curated_profiles'] = {}
    _, empty_curated_src = _resolve_profile_entry(empty_curated_ctx, 'plain-sibling')
    check('unprofiled sibling never inherits a user or user_auto donor override',
          sibling_entry == {} and sibling_src == 'fallback'
          and user_only_prior['profile_source'] != 'donor')
    check('donors resolve only from curated_profiles when present and skip empty curated pool',
          curated_src == 'donor' and curated_entry.get('roles') == {'project-coding': 3}
          and empty_curated_src == 'fallback')

    return tests


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--self-test', action='store_true', help='run pure in-memory verification suite')
    args = parser.parse_args(argv)
    if not args.self_test:
        parser.print_help()
        return 0
    results = run_self_tests()
    for name, ok, detail in results:
        status = 'PASS' if ok else 'FAIL'
        suffix = f' ({detail})' if detail and not ok else (f' [{detail}]' if detail else '')
        print(f'[{status}] {name}{suffix}')
    passed = sum(1 for _, ok, _ in results if ok)
    print(f'{passed}/{len(results)} self-tests passed')
    return 0 if passed == len(results) else 1


if __name__ == '__main__':
    sys.exit(main())
