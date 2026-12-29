#!/usr/bin/env python3
"""Zero-token multi-pool quota telemetry, economic evaluator & passive ledger for agy.

Collects live authoritative remaining-% and reset timestamps across all 6 pools
at 0 LLM tokens (omp usage --json, pi wham/usage, claude -p /usage, muse usage --json,
and agy-hud-quota-cache.json), deduplicates shared GPT accounts, classifies each pool
into COOLDOWN / CONSERVE / EXPIRING_SURPLUS / NORMAL, ranks candidate agents using
agents.json burn_weight while obeying /fleet only restrictions, and logs 1-line
passive dispatch telemetry to ~/.cache/agent-budget/ledger.jsonl.

Subcommands:
  status [--refresh] [--markdown] [--brief] [--json] [--conv-id ID]
  pick [--agents a,b,c] [--refresh] [--json] [--conv-id ID]
  record --agent ID --pool POOL --adapter ADAPTER --model M --thinking T
         --preset P --mode MODE --duration S --exit-code RC [--quota-hit] [--cost-usd C]
  set <pool> [--weekly-rem PCT] [--5h-rem PCT] [--reset-hours H] [--cooldown-min M] [--clear]
  --self-test
"""

import argparse
from collections import Counter
from contextlib import contextmanager
import fcntl
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime
import hashlib
import importlib.util
import json
import math
import os
import re
import secrets
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
HOME = os.path.realpath(os.path.expanduser("~"))
PLUGIN_ROOT = os.path.realpath(os.path.join(SCRIPT_DIR, ".."))


def _install_marker_config_dir() -> Optional[str]:
    try:
        with open(os.path.join(PLUGIN_ROOT, ".agy-fleet-install.json"), encoding="utf-8") as stream:
            marker = json.load(stream)
        config_dir = marker.get("config_dir") if isinstance(marker, dict) else None
        if isinstance(config_dir, str) and config_dir.strip():
            return os.path.expanduser(config_dir.strip())
    except (OSError, ValueError):
        pass
    return None


def _own_plugin_data() -> Optional[str]:
    explicit = os.environ.get("AGY_FLEET_DATA")
    if explicit:
        return os.path.expanduser(explicit)
    marker_dir = _install_marker_config_dir()
    if marker_dir:
        return marker_dir
    env_data = os.environ.get("PLUGIN_DATA")
    if not env_data:
        return None
    env_root = os.environ.get("PLUGIN_ROOT")
    if env_root and os.path.realpath(os.path.expanduser(env_root)) != PLUGIN_ROOT:
        return None
    return os.path.expanduser(env_data)


def _config_path(filename: str, override_env: str, *, fallback: bool = False) -> str:
    """Resolve config without moving legacy data or overwriting bundled defaults."""
    override = os.environ.get(override_env)
    if override:
        return os.path.realpath(os.path.expanduser(override))
    data_dir = _own_plugin_data()
    data_path = os.path.join(data_dir, filename) if data_dir else None
    xdg_dir = os.environ.get("XDG_CONFIG_HOME") or os.path.join(HOME, ".config")
    xdg_yield = os.path.join(xdg_dir, "yieldfleet", filename)
    xdg_agy = os.path.join(xdg_dir, "agy-fleet", filename)
    legacy_dir = os.path.join(HOME, ".gemini", "config")
    legacy_path = os.path.join(legacy_dir, filename)
    for path in (data_path, xdg_yield, xdg_agy, legacy_path):
        if path and os.path.isfile(path):
            return os.path.realpath(path)
    if fallback and filename == "agents.json":
        return os.path.join(PLUGIN_ROOT, "defaults", "agents.example.json")
    target = data_path or (
        legacy_path if os.path.isdir(legacy_dir) else (
            xdg_agy if os.path.isdir(os.path.join(xdg_dir, "agy-fleet"))
            and not os.path.isdir(os.path.join(xdg_dir, "yieldfleet")) else xdg_yield
        )
    )
    return os.path.realpath(target)


DEFAULT_BUDGET_DIR = os.path.join(HOME, ".cache", "agent-budget")
DEFAULT_AGY_QUOTA_CACHE = os.path.join(HOME, ".gemini", "antigravity-cli", "agy-hud-quota-cache.json")
DEFAULT_TTL_SEC = 300.0
STALE_WARN_SEC = 900.0
STALE_RESET_LAG_SEC = 60.0  # tolerate brief cache rollover/clock skew, not expired windows
CREDIT_EXPIRING_WINDOW_HOURS = 72.0  # saved reset credits expiring within 72h drive burn-first
BOX_WIDTH = 74

MONTH_MAP = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}


def _budget_dir(budget_dir: Optional[str] = None) -> str:
    raw = budget_dir or os.environ.get("AGY_BUDGET_DIR")
    if not raw:
        xdg_cache = os.environ.get("XDG_CACHE_HOME")
        raw = os.path.join(xdg_cache, "agent-budget") if xdg_cache else DEFAULT_BUDGET_DIR
    return os.path.realpath(os.path.expanduser(raw))


def _snapshot_path() -> str:
    return os.path.join(_budget_dir(), "snapshot.json")


def _overrides_path() -> str:
    return os.path.join(_budget_dir(), "overrides.json")


def _ledger_path(budget_dir: Optional[str] = None) -> str:
    return os.path.join(_budget_dir(budget_dir), "ledger.jsonl")


def _main_outcomes_path() -> str:
    return os.path.join(_budget_dir(), 'main_outcomes.jsonl')


def _workflow_events_path() -> str:
    return os.path.join(_budget_dir(), 'workflow_events.jsonl')


def _atomic_write_json(path: str, payload: Any) -> None:
    parent = os.path.dirname(os.path.realpath(path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".budget.", suffix=".tmp", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(_sanitize_telemetry(payload), f, indent=2, ensure_ascii=False, allow_nan=False)
            f.write("\n")
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _load_json_safe(path: str, default: Any) -> Any:
    if not os.path.isfile(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def _load_sibling_module(filename: str, mod_name: str):
    path = os.path.join(SCRIPT_DIR, filename)
    if not os.path.isfile(path):
        return None
    try:
        spec = importlib.util.spec_from_file_location(mod_name, path)
        if spec is None or spec.loader is None:
            return None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    except Exception:
        return None


fleet_metrics = _load_sibling_module('fleet_metrics.py', 'budget_fleet_metrics')
if fleet_metrics is None:
    raise ImportError('Cannot load sibling fleet_metrics.py')
_fleet_capability = None


def _get_fleet_capability():
    """Load display-only capability code lazily; routing never depends on it."""
    global _fleet_capability
    if _fleet_capability is None:
        module = _load_sibling_module('fleet_capability.py', 'budget_capability')
        if module is None:
            raise ImportError('Cannot load sibling fleet_capability.py')
        _fleet_capability = module
    return _fleet_capability


def _clamp(val: float, lo: float, hi: float) -> float:
    if not math.isfinite(val):
        raise ValueError('cannot clamp a non-finite value')
    return max(lo, min(hi, val))


def _iso_to_epoch(raw: Any) -> Optional[float]:
    if not isinstance(raw, str) or not raw.strip():
        return None
    s = raw.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        ts = dt.timestamp()
        return ts if ts > 86400 else None
    except Exception:
        return None


def _ms_or_sec_to_epoch(raw: Any) -> Optional[float]:
    if not isinstance(raw, (int, float)) or isinstance(raw, bool):
        return None
    v = float(raw)
    if v <= 86400:
        return None
    return v / 1000.0 if v > 1e11 else v


def fmt_duration_compact(seconds: Optional[float]) -> str:
    if seconds is None:
        return "—"
    sec = max(0, int(round(seconds)))
    if sec < 60:
        return f"{sec}s"
    if sec < 3600:
        return f"{sec // 60}m"
    if sec < 86400:
        h, rem = divmod(sec, 3600)
        m = rem // 60
        return f"{h}h{m}m" if m else f"{h}h"
    d, rem = divmod(sec, 86400)
    h = rem // 3600
    return f"{d}d{h}h" if h else f"{d}d"


def fmt_age(seconds: float) -> str:
    sec = max(0, int(round(seconds)))
    if sec < 60:
        return f"{sec}s"
    if sec < 3600:
        return f"{sec // 60}m"
    h, rem = divmod(sec, 3600)
    return f"{h}h{rem // 60}m" if rem >= 60 else f"{h}h"


def _pool_to_gate(pool: str) -> str:
    p = (pool or "").strip().lower()
    if p == "gpt-pi":
        return "pi"
    if p == "gpt-omp":
        return "omp"
    return p


# ---------------------------------------------------------------------------
# Pure Parsers (unit-tested with synthetic fixtures; zero network calls)
# ---------------------------------------------------------------------------

def _codex_candidate_rank(c: Dict[str, Any]) -> Tuple[int, int, float, float]:
    """Rank codex accounts by paid tier, weekly presence, weekly remaining %, then 5h remaining %."""
    p = c.get("plan_type") or ""
    paid = 2 if p in ("pro", "plus", "team", "business", "enterprise") else (0 if p == "free" else 1)
    has_wk = 1 if c.get("weekly_rem_pct") is not None else 0
    wk = c.get("weekly_rem_pct")
    h5 = c.get("window_5h_rem_pct")
    wk_val = float(wk) if isinstance(wk, (int, float)) and not isinstance(wk, bool) else -1.0
    h5_val = float(h5) if isinstance(h5, (int, float)) and not isinstance(h5, bool) else -1.0
    return (paid, has_wk, wk_val, h5_val)


def parse_omp_usage_payload(payload: Dict[str, Any], now: Optional[float] = None) -> Dict[str, Dict[str, Any]]:
    """Parse `omp usage --json --redact` into pool records for kimi, gpt-omp, grok, optional claude."""
    cur = time.time() if now is None else now
    reports = payload.get("reports")
    if not isinstance(reports, list):
        return {}

    out: Dict[str, Dict[str, Any]] = {}
    codex_candidates: List[Dict[str, Any]] = []

    for rep in reports:
        if not isinstance(rep, dict):
            continue
        prov = str(rep.get("provider") or "").lower()
        limits = rep.get("limits") if isinstance(rep.get("limits"), list) else []
        meta = rep.get("metadata") if isinstance(rep.get("metadata"), dict) else {}
        fetched_at = _ms_or_sec_to_epoch(rep.get("fetchedAt")) or cur

        if prov == "kimi-code":
            wk_rem: Optional[float] = None
            wk_reset: Optional[float] = None
            mo_rem: Optional[float] = None
            mo_reset: Optional[float] = None
            h5_rem: Optional[float] = None
            h5_reset: Optional[float] = None
            exhausted = False
            for lim in limits:
                if not isinstance(lim, dict):
                    continue
                lid = str(lim.get("id") or "").lower()
                w = lim.get("window") if isinstance(lim.get("window"), dict) else {}
                wid = str(w.get("id") or "").lower()
                label = str(lim.get("label") or "").lower()
                amt = lim.get("amount") if isinstance(lim.get("amount"), dict) else {}
                rem = _extract_remaining_pct(amt)
                res_at = _ms_or_sec_to_epoch(w.get("resetsAt"))
                if str(lim.get("status") or "").lower() == "exhausted":
                    exhausted = True
                if wid in ("5h", "window") or "5h" in lid:
                    if rem is not None:
                        h5_rem = rem if h5_rem is None else min(h5_rem, rem)
                    if res_at:
                        h5_reset = res_at
                elif wid in ("7d", "limit_7d", "1w") or "weekly" in label:
                    if rem is not None:
                        wk_rem = rem if wk_rem is None else min(wk_rem, rem)
                    if res_at:
                        wk_reset = res_at
                elif wid in ("limit_month_total", "limit_month_code", "30d", "1m", "monthly") or "monthly" in label:
                    if rem is not None:
                        if (mo_rem is None or rem < mo_rem
                                or (rem == mo_rem and res_at is not None
                                    and (mo_reset is None or res_at < mo_reset))):
                            mo_rem, mo_reset = rem, res_at
                    elif mo_rem is None and mo_reset is None:
                        mo_reset = res_at
            # New Kimi plans report a dead 100%-remaining 7d stub alongside real monthly quota;
            # keep 7d only when it is actively metering (or monthly limits are absent).
            if mo_rem is not None and (wk_rem is None or wk_rem >= 99.9):
                eff_wk_rem, eff_wk_reset = round(mo_rem, 1), mo_reset
                weekly_window_hours, quota_period = MONTHLY_WINDOW_HOURS, "monthly"
            else:
                eff_wk_rem, eff_wk_reset = (round(wk_rem, 1) if wk_rem is not None else None), wk_reset
                weekly_window_hours, quota_period = WEEKLY_WINDOW_HOURS, "weekly"
            out["kimi"] = {
                "pool": "kimi",
                "source": "omp usage",
                "fetched_at": fetched_at,
                "conf": "high",
                "weekly_rem_pct": eff_wk_rem,
                "weekly_resets_at": eff_wk_reset,
                "weekly_window_hours": weekly_window_hours,
                "quota_period": quota_period,
                "window_5h_rem_pct": round(h5_rem, 1) if h5_rem is not None else None,
                "window_5h_resets_at": h5_reset,
                "exhausted": exhausted,
            }

        elif prov == "openai-codex":
            plan = str(meta.get("planType") or "").lower()
            email_hint = _redact_hint(meta.get("email"))
            wk_rem = None
            wk_reset = None
            h5_rem = None
            h5_reset = None
            exhausted = bool(meta.get("limitReached"))
            for lim in limits:
                if not isinstance(lim, dict):
                    continue
                w = lim.get("window") if isinstance(lim.get("window"), dict) else {}
                wid = str(w.get("id") or "").lower()
                amt = lim.get("amount") if isinstance(lim.get("amount"), dict) else {}
                rem = _extract_remaining_pct(amt)
                res_at = _ms_or_sec_to_epoch(w.get("resetsAt"))
                if str(lim.get("status") or "").lower() == "exhausted":
                    exhausted = True
                if wid == "5h":
                    h5_rem = rem
                    h5_reset = res_at
                elif wid in ("7d", "1w"):
                    wk_rem = rem
                    wk_reset = res_at
            rc_count, rc_soonest = _parse_reset_credits(rep.get("resetCredits"), cur)
            cred_id = meta.get("credentialId")
            if isinstance(cred_id, bool) or not isinstance(cred_id, (int, str)):
                cred_id = None
            candidate = {
                "pool": "gpt-omp",
                "source": "omp usage",
                "fetched_at": fetched_at,
                "conf": "high",
                "plan_type": plan,
                "email_hint": email_hint,
                "weekly_rem_pct": round(wk_rem, 1) if wk_rem is not None else None,
                "weekly_resets_at": wk_reset,
                "window_5h_rem_pct": round(h5_rem, 1) if h5_rem is not None else None,
                "window_5h_resets_at": h5_reset,
                "reset_credits_count": rc_count,
                "reset_credits_soonest": rc_soonest,
                "exhausted": exhausted,
            }
            if cred_id is not None:
                candidate["credential_id"] = cred_id
            codex_candidates.append(candidate)

        elif prov == "xai-oauth":
            wk_rem = None
            wk_reset = None
            exhausted = False
            for lim in limits:
                if not isinstance(lim, dict):
                    continue
                w = lim.get("window") if isinstance(lim.get("window"), dict) else {}
                amt = lim.get("amount") if isinstance(lim.get("amount"), dict) else {}
                rem = _extract_remaining_pct(amt)
                res_at = _ms_or_sec_to_epoch(w.get("resetsAt"))
                if str(lim.get("status") or "").lower() == "exhausted":
                    exhausted = True
                if rem is not None:
                    wk_rem = rem if wk_rem is None else min(wk_rem, rem)
                if res_at:
                    wk_reset = res_at if wk_reset is None else min(wk_reset, res_at)
            out["grok"] = {
                "pool": "grok",
                "source": "omp usage",
                "fetched_at": fetched_at,
                "conf": "high",
                "weekly_rem_pct": round(wk_rem, 1) if wk_rem is not None else None,
                "weekly_resets_at": wk_reset,
                "window_5h_rem_pct": None,
                "window_5h_resets_at": None,
                "exhausted": exhausted,
            }

    if codex_candidates:
        # Prefer paid (plus/pro/team/business) over free, then healthiest weekly/5h quota.
        codex_candidates.sort(key=_codex_candidate_rank, reverse=True)
        primary = codex_candidates[0]
        free_extra = sum(1 for c in codex_candidates[1:] if c.get("plan_type") == "free")
        if free_extra:
            primary["extra_free_accounts"] = free_extra
        if len(codex_candidates) > 1:
            # Internal scratch list for deduplicate_gpt_pools; stripped before persistence.
            primary["_codex_candidates"] = [dict(c) for c in codex_candidates]
        out["gpt-omp"] = primary

    return out


def _extract_remaining_pct(amt: Dict[str, Any]) -> Optional[float]:
    rf = amt.get("remainingFraction")
    if _finite_num(rf):
        return _clamp(float(rf) * 100.0, 0.0, 100.0)
    uf = amt.get("usedFraction")
    if _finite_num(uf):
        return _clamp((1.0 - float(uf)) * 100.0, 0.0, 100.0)
    rem = amt.get("remaining")
    lim = amt.get("limit")
    if _finite_num(rem) and _finite_num(lim) and lim > 0:
        return _clamp((float(rem) / float(lim)) * 100.0, 0.0, 100.0)
    used = amt.get("used")
    if _finite_num(used) and _finite_num(lim) and lim > 0:
        return _clamp(((float(lim) - float(used)) / float(lim)) * 100.0, 0.0, 100.0)
    return None


def _parse_reset_credits(rc: Any, now: float) -> Tuple[int, Optional[float]]:
    if not isinstance(rc, dict):
        return (0, None)
    credits = rc.get("credits")
    soonest: Optional[float] = None
    avail = 0
    if isinstance(credits, list):
        for c in credits:
            if not isinstance(c, dict):
                continue
            if str(c.get("status") or "").lower() not in ("available", "active", ""):
                continue
            exp = _iso_to_epoch(c.get("expiresAt"))
            if exp is not None and exp <= now:
                continue
            avail += 1
            if exp is not None and (soonest is None or exp < soonest):
                soonest = exp
    if avail == 0 and isinstance(rc.get("availableCount"), int) and rc["availableCount"] > 0:
        avail = rc["availableCount"]
    return (avail, soonest)


def _redact_hint(raw: Any) -> str:
    if not isinstance(raw, str):
        return ""
    s = raw.strip().lower()
    if not s:
        return ""
    clean = s.rstrip("*")
    return (clean[:2] + "*") if len(clean) >= 2 else (clean + "*")


def parse_pi_wham_payload(payload: Dict[str, Any], now: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """Parse ChatGPT backend-api/wham/usage JSON into pool `gpt-pi` (never storing full email)."""
    if not isinstance(payload, dict):
        return None
    cur = time.time() if now is None else now
    rl = payload.get("rate_limit")
    if not isinstance(rl, dict):
        return None
    pw = rl.get("primary_window") if isinstance(rl.get("primary_window"), dict) else {}
    sw = rl.get("secondary_window") if isinstance(rl.get("secondary_window"), dict) else {}

    def _rem(w: Dict[str, Any]) -> Optional[float]:
        up = w.get("used_percent")
        if _finite_num(up):
            return round(_clamp(100.0 - float(up), 0.0, 100.0), 1)
        return None

    h5_rem = _rem(pw)
    h5_reset = _ms_or_sec_to_epoch(pw.get("reset_at"))
    wk_rem = _rem(sw)
    wk_reset = _ms_or_sec_to_epoch(sw.get("reset_at"))
    exhausted = bool(rl.get("limit_reached")) or (h5_rem is not None and h5_rem <= 0) or (wk_rem is not None and wk_rem <= 0)

    return {
        "pool": "gpt-pi",
        "source": "pi wham/usage",
        "fetched_at": cur,
        "conf": "high",
        "plan_type": str(payload.get("plan_type") or "").lower(),
        "email_hint": _redact_hint(payload.get("email")),
        "weekly_rem_pct": wk_rem,
        "weekly_resets_at": wk_reset,
        "window_5h_rem_pct": h5_rem,
        "window_5h_resets_at": h5_reset,
        "exhausted": exhausted,
    }


def _is_same_codex_account(a: Dict[str, Any], b: Dict[str, Any]) -> bool:
    """Match codex accounts by plan type, redacted email hint, and weekly reset timestamp (<=180s)."""
    same_plan = (a.get("plan_type") or "") == (b.get("plan_type") or "") and bool(a.get("plan_type"))
    same_hint = bool(a.get("email_hint")) and a.get("email_hint") == b.get("email_hint")
    r1 = a.get("weekly_resets_at")
    r2 = b.get("weekly_resets_at")
    close_reset = (
        isinstance(r1, (int, float)) and not isinstance(r1, bool)
        and isinstance(r2, (int, float)) and not isinstance(r2, bool)
        and abs(r1 - r2) <= 180.0
    )
    return same_plan and same_hint and close_reset


def _carry_codex_reset_credits(src: Dict[str, Any], dst: Dict[str, Any]) -> None:
    if src.get("reset_credits_count") and not dst.get("reset_credits_count"):
        dst["reset_credits_count"] = src["reset_credits_count"]
        dst["reset_credits_soonest"] = src.get("reset_credits_soonest")


def _carry_extra_reset(src: Dict[str, Any], dst: Dict[str, Any], cur: float) -> None:
    """Keep the soonest valid announcement and its attribution on shared accounts."""
    _clean_extra_reset(dst, cur)
    at = src.get("extra_reset_at")
    if (_finite_num(at) and cur < float(at) <= cur + EXTRA_RESET_MAX_SEC
            and ("extra_reset_at" not in dst or float(at) < dst["extra_reset_at"])):
        dst["extra_reset_at"] = float(at)
        dst["extra_reset_note"] = _extra_reset_note(src.get("extra_reset_note"))


def deduplicate_gpt_pools(pools: Dict[str, Dict[str, Any]], now: Optional[float] = None) -> None:
    """Resolve multi-account gpt-omp against gpt-pi, marking shared or independent pools cleanly."""
    cur = time.time() if now is None else now
    omp_p = pools.get("gpt-omp")
    if not omp_p:
        return
    raw_candidates = omp_p.pop("_codex_candidates", None)
    pi_p = pools.get("gpt-pi")
    if not pi_p:
        return
    candidates = [c for c in raw_candidates if isinstance(c, dict)] if isinstance(raw_candidates, list) else []
    if not candidates:
        candidates = [omp_p]

    if len(candidates) > 1:
        matched = [c for c in candidates if _is_same_codex_account(pi_p, c)]
        for m in matched:
            _carry_codex_reset_credits(m, pi_p)
            m_h5 = m.get("window_5h_rem_pct")
            m_rst = m.get("window_5h_resets_at")
            if _finite_num(m_h5) and not (_finite_num(m_rst) and float(m_rst) <= cur):
                pi_h5 = pi_p.get("window_5h_rem_pct")
                pi_rst = pi_p.get("window_5h_resets_at")
                pi_valid = _finite_num(pi_h5) and not (_finite_num(pi_rst) and float(pi_rst) <= cur)
                if not pi_valid or float(m_h5) < float(pi_h5):
                    pi_p["window_5h_rem_pct"] = float(m_h5)
                    pi_p["window_5h_resets_at"] = m_rst
        distinct_paid = [
            c for c in candidates
            if not _is_same_codex_account(pi_p, c) and (c.get("plan_type") or "") != "free"
        ]
        if distinct_paid:
            best = dict(max(distinct_paid, key=_codex_candidate_rank))
            free_extra = sum(1 for c in candidates if (c.get("plan_type") or "") == "free")
            if free_extra:
                best["extra_free_accounts"] = free_extra
            if matched:
                best["extra_shared_accounts"] = len(matched)
            best.pop("shared_account_with", None)
            best.pop("shared_aliases", None)
            pools["gpt-omp"] = best
            pi_p.pop("shared_aliases", None)
            return

    # Single candidate, or every paid omp candidate shares gpt-pi's account.
    if _is_same_codex_account(pi_p, omp_p):
        omp_p["shared_account_with"] = "gpt-pi"
        pi_p["shared_aliases"] = ["gpt-omp"]
        # Carry reset credits bidirectionally between shared gpt-pi and gpt-omp entries
        _carry_codex_reset_credits(omp_p, pi_p)
        _carry_codex_reset_credits(pi_p, omp_p)
        _carry_extra_reset(omp_p, pi_p, cur)
        _carry_extra_reset(pi_p, omp_p, cur)


CLAUDE_LINE_RE = re.compile(
    r"(?P<label>Current session|Current week(?:\s*\([^)]*\))?)\s*:\s*"
    r"(?P<used>\d+(?:\.\d+)?)%\s*used"
    r"(?:[^\n]*?resets\s+"
    r"(?:(?P<month>[A-Za-z]{3})\s+(?P<day>\d{1,2})(?:,\s*(?P<year>\d{4}))?\s+at\s+)?"
    r"(?P<hour>\d{1,2})(?::(?P<minute>\d{2}))?(?P<ampm>am|pm)\s*\((?P<tz>[^)]+)\))?",
    re.IGNORECASE,
)


def parse_claude_reset_time(
    month_abbr: Optional[str],
    day: Optional[int],
    hour: int,
    minute: int,
    ampm: str,
    tz_name: str,
    ref_epoch: float,
    year: Optional[int] = None,
) -> Optional[float]:
    h24 = hour % 12
    if ampm.lower() == "pm":
        h24 += 12
    try:
        tz = ZoneInfo(tz_name.strip())
    except Exception:
        tz = datetime.timezone.utc
    ref_dt = datetime.datetime.fromtimestamp(ref_epoch, tz=tz)
    candidates: List[datetime.datetime] = []
    if month_abbr is None or day is None:
        base_date = ref_dt.date()
        for offset in (0, 1):
            d = base_date + datetime.timedelta(days=offset)
            candidates.append(datetime.datetime(d.year, d.month, d.day, h24, minute, 0, tzinfo=tz))
    else:
        m = MONTH_MAP.get(month_abbr.strip().lower()[:3])
        if not m:
            return None
        years = (year,) if year is not None else (ref_dt.year - 1, ref_dt.year, ref_dt.year + 1)
        for yr in years:
            try:
                dt = datetime.datetime(yr, m, day, h24, minute, 0, tzinfo=tz)
                candidates.append(dt)
            except ValueError:
                continue
    if not candidates:
        return None
    # Pick closest future timestamp (allowing up to 2h in the past for clock jitter)
    future = [dt for dt in candidates if dt.timestamp() >= ref_epoch - 7200]
    chosen = min(future, key=lambda dt: dt.timestamp()) if future else max(candidates, key=lambda dt: dt.timestamp())
    return chosen.timestamp()


def parse_claude_usage_text(result_text: str, now: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """Parse `claude -p /usage --output-format json` result string into pool `claude`."""
    if not isinstance(result_text, str) or not result_text.strip():
        return None
    cur = time.time() if now is None else now
    h5_rem: Optional[float] = None
    h5_reset: Optional[float] = None
    wk_rem: Optional[float] = None
    wk_reset: Optional[float] = None

    for m in CLAUDE_LINE_RE.finditer(result_text):
        lbl = m.group("label").lower()
        used = float(m.group("used"))
        rem = round(_clamp(100.0 - used, 0.0, 100.0), 1)
        res_at: Optional[float] = None
        if m.group("hour") and m.group("ampm") and m.group("tz"):
            res_at = parse_claude_reset_time(
                m.group("month"),
                int(m.group("day")) if m.group("day") else None,
                int(m.group("hour")),
                int(m.group("minute") or 0),
                m.group("ampm"),
                m.group("tz"),
                cur,
                year=int(m.group("year")) if m.group("year") else None,
            )
        if "session" in lbl:
            h5_rem = rem
            h5_reset = res_at
        elif "week" in lbl:
            wk_rem = rem
            wk_reset = res_at

    if h5_rem is None and wk_rem is None:
        return None
    return {
        "pool": "claude",
        "source": "claude /usage",
        "fetched_at": cur,
        "conf": "high",
        "weekly_rem_pct": wk_rem,
        "weekly_resets_at": wk_reset,
        "window_5h_rem_pct": h5_rem,
        "window_5h_resets_at": h5_reset,
        "exhausted": (h5_rem is not None and h5_rem <= 0) or (wk_rem is not None and wk_rem <= 0),
    }


def parse_muse_usage_payload(payload: Dict[str, Any], now: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """Parse `muse usage --json` payload into pool `muse`."""
    if not isinstance(payload, dict):
        return None
    cur = time.time() if now is None else now
    al = payload.get("allowance")
    if not isinstance(al, dict):
        return None
    win = al.get("window") if isinstance(al.get("window"), dict) else {}
    wk = al.get("weekly") if isinstance(al.get("weekly"), dict) else {}

    def _rem(d: Dict[str, Any]) -> Optional[float]:
        up = d.get("usedPercent")
        if _finite_num(up):
            return round(_clamp(100.0 - float(up), 0.0, 100.0), 1)
        return None

    h5_rem = _rem(win)
    h5_reset = _ms_or_sec_to_epoch(win.get("resetsAtMs"))
    wk_rem = _rem(wk)
    wk_reset = _ms_or_sec_to_epoch(wk.get("resetsAtMs"))
    fetched = _ms_or_sec_to_epoch(al.get("asOfMs")) or cur
    # Upstream may briefly report the exhausted old window after its rollover.
    h5_expired_at_fetch = h5_reset is not None and h5_reset <= fetched
    wk_expired_at_fetch = wk_reset is not None and wk_reset <= fetched

    return {
        "pool": "muse",
        "source": "muse usage",
        "fetched_at": fetched,
        "conf": "high",
        "tier": str(al.get("tier") or ""),
        "weekly_rem_pct": wk_rem,
        "weekly_resets_at": wk_reset,
        "window_5h_rem_pct": h5_rem,
        "window_5h_resets_at": h5_reset,
        "exhausted": (
            (h5_rem is not None and h5_rem <= 0 and not h5_expired_at_fetch)
            or (wk_rem is not None and wk_rem <= 0 and not wk_expired_at_fetch)
        ),
    }


def _finalize_agy_cache_record(rec: Dict[str, Any], payload: Dict[str, Any]) -> Dict[str, Any]:
    """Old reset windows are unconfirmed even when the cache's fetch time is new."""
    fetched = rec["fetched_at"]
    windows = (
        (rec["weekly_rem_pct"], rec["weekly_resets_at"]),
        (rec["window_5h_rem_pct"], rec["window_5h_resets_at"]),
    )
    if any(reset is not None and reset <= fetched - STALE_RESET_LAG_SEC for _, reset in windows):
        rec["conf"] = "low"
        rec["stale_carry_forward"] = True
        rec["stale_at_fetch"] = True
    rec["exhausted"] = any(
        rem is not None and rem <= 0 and (reset is None or reset > fetched)
        for rem, reset in windows
    )
    # Compare only like identities; a cache-key hash is not an email hash.
    for key, field in (("accountEmail", "account_email_hash"), ("cacheKeyHash", "cache_key_hash")):
        identity = payload.get(key)
        if isinstance(identity, str) and identity.strip():
            identity = identity.strip()
            if key == "accountEmail":
                identity = identity.casefold()
            rec[field] = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:16]
    return rec


def parse_agy_cache_payload(payload: Dict[str, Any], now: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """Parse ~/.gemini/antigravity-cli/agy-hud-quota-cache.json into pool `agy` (hub)."""
    if not isinstance(payload, dict):
        return None
    cur = time.time() if now is None else now
    pq = payload.get("providerQuota")
    if not isinstance(pq, dict):
        return None
    g = pq.get("google") if isinstance(pq.get("google"), dict) else {}
    g_wk = g.get("weekly") if isinstance(g.get("weekly"), dict) else {}
    g_5h = g.get("fiveHour") if isinstance(g.get("fiveHour"), dict) else {}

    def _frac_pct(d: Dict[str, Any]) -> Optional[float]:
        rf = d.get("remainingFraction")
        if isinstance(rf, (int, float)) and not isinstance(rf, bool) and math.isfinite(rf):
            return round(_clamp(float(rf) * 100.0, 0.0, 100.0), 1)
        return None

    wk_rem = _frac_pct(g_wk)
    wk_reset = _iso_to_epoch(g_wk.get("resetTime"))
    provider_h5_rem = _frac_pct(g_5h)
    provider_h5_reset = _iso_to_epoch(g_5h.get("resetTime"))
    h5_rem = provider_h5_rem
    h5_reset = provider_h5_reset
    saw_expired_5h = False
    if provider_h5_reset is not None and provider_h5_reset <= cur:
        saw_expired_5h = True
        h5_rem = None
    if h5_rem is None:
        # Google provider 5h is absent or rolled over: fall back to unexpired
        # model-level Gemini 5h windows, never expired fractions or Claude windows.
        candidates: List[Tuple[float, float, Optional[float]]] = []
        entries = payload.get("data")
        for entry in entries if isinstance(entries, list) else []:
            if not isinstance(entry, dict):
                continue
            identity = " ".join(str(entry.get(key) or "").lower()
                                for key in ("modelProvider", "provider", "label", "modelId", "model", "id", "name"))
            if ("google" not in identity and "gemini" not in identity) or (
                "anthropic" in identity or "claude" in identity
            ):
                continue
            win_map = entry.get("windows") if isinstance(entry.get("windows"), dict) else {}
            win = win_map.get("fiveHour")
            if not isinstance(win, dict):
                continue
            rf = _frac_pct(win)
            rt = _iso_to_epoch(win.get("resetTime"))
            if rt is not None and rt <= cur:
                saw_expired_5h = True
                continue
            if rf is not None and (rt is None or rt > cur):
                recency = _ms_or_sec_to_epoch(
                    win.get("updatedAt") or win.get("fetchedAt")
                    or entry.get("updatedAt") or entry.get("fetchedAt")
                ) or rt or 0.0
                candidates.append((recency, rf, rt))
        if candidates:
            _, h5_rem, h5_reset = min(candidates, key=lambda item: (-item[0], item[1]))
    fetched = _ms_or_sec_to_epoch(payload.get("lastRefreshed")) or cur

    c = pq.get("claude") if isinstance(pq.get("claude"), dict) else {}
    c_wk = c.get("weekly") if isinstance(c.get("weekly"), dict) else {}
    agy_claude_wk = _frac_pct(c_wk)

    # Finalize stale-at-fetch / exhaustion provenance against the raw provider window
    # only when no unexpired replacement was selected, so valid model fallback is fresh.
    rec = _finalize_agy_cache_record({
        "pool": "agy",
        "source": "agy-check cache",
        "fetched_at": fetched,
        "conf": "high",
        "tier": str(payload.get("tier") or ""),
        "weekly_rem_pct": wk_rem,
        "weekly_resets_at": wk_reset,
        "window_5h_rem_pct": provider_h5_rem if h5_rem is None else h5_rem,
        "window_5h_resets_at": provider_h5_reset if h5_rem is None else h5_reset,
        "window_5h_status": (
            "awaiting_update" if h5_rem is None and wk_rem is not None and saw_expired_5h else ""
        ),
        "agy_claude_weekly_rem": agy_claude_wk,
    }, payload)
    rec["window_5h_rem_pct"] = h5_rem
    rec["window_5h_resets_at"] = h5_reset
    return rec


def parse_agy_cache_pools(payload: Dict[str, Any], now: Optional[float] = None) -> Dict[str, Dict[str, Any]]:
    """Read independent Google and Claude quota pools, retaining the legacy hub record."""
    google = parse_agy_cache_payload(payload, now=now)
    if google is None:
        return {}
    pools = {"agy": google}
    pq = payload.get("providerQuota") if isinstance(payload.get("providerQuota"), dict) else {}
    claude = pq.get("claude") if isinstance(pq.get("claude"), dict) else {}

    def fraction(window: Any) -> Optional[float]:
        rf = window.get("remainingFraction") if isinstance(window, dict) else None
        if isinstance(rf, (int, float)) and not isinstance(rf, bool) and math.isfinite(rf):
            return round(_clamp(float(rf) * 100.0, 0.0, 100.0), 1)
        return None

    weekly = claude.get("weekly")
    five_hour = claude.get("fiveHour")
    if fraction(five_hour) is None or fraction(weekly) is None:
        # Older or partial caches expose per-model Anthropic quotas only in data[].
        # Use the tightest valid headroom and its own reset, never Google's window.
        entries = payload.get("data")
        wk_windows, h5_windows = [], []
        for entry in entries if isinstance(entries, list) else []:
            if not isinstance(entry, dict):
                continue
            identity = " ".join(str(entry.get(key) or "").lower()
                                for key in ("modelProvider", "provider", "label", "modelId", "model", "id", "name"))
            if "anthropic" not in identity and "claude" not in identity:
                continue
            win_map = entry.get("windows") if isinstance(entry.get("windows"), dict) else {}
            if fraction(weekly) is None and fraction(win_map.get("weekly")) is not None:
                wk_windows.append(win_map["weekly"])
            if fraction(five_hour) is None:
                if fraction(win_map.get("fiveHour")) is not None:
                    h5_windows.append(win_map["fiveHour"])
                else:
                    window = entry.get("quotaInfo") if isinstance(entry.get("quotaInfo"), dict) else entry
                    if fraction(window) is not None:
                        h5_windows.append(window)
        if fraction(weekly) is None and wk_windows:
            weekly = min(wk_windows, key=fraction)
        if fraction(five_hour) is None and h5_windows:
            five_hour = min(h5_windows, key=fraction)
    wk_rem, h5_rem = fraction(weekly), fraction(five_hour)
    if wk_rem is None and h5_rem is None:
        return pools
    pools["agy-3p"] = _finalize_agy_cache_record({
        "pool": "agy-3p",
        "source": "agy-check cache",
        "fetched_at": google["fetched_at"],
        "conf": "high",
        "tier": google["tier"],
        "weekly_rem_pct": wk_rem,
        "weekly_resets_at": _iso_to_epoch(weekly.get("resetTime")) if isinstance(weekly, dict) else None,
        "window_5h_rem_pct": h5_rem,
        "window_5h_resets_at": _iso_to_epoch(five_hour.get("resetTime")) if isinstance(five_hour, dict) else None,
        "window_5h_status": "",
    }, payload)
    return pools


# ---------------------------------------------------------------------------
# Live Parallel Collectors (0 LLM tokens; graceful failure isolation)
# ---------------------------------------------------------------------------

def _collector_output(p, name: str) -> str:
    if p.returncode != 0:
        raise RuntimeError(f"{name} exited with code {p.returncode}")
    if not isinstance(p.stdout, str) or not p.stdout.strip():
        raise RuntimeError(f"{name} returned empty output")
    return p.stdout.strip()


def _collector_json(raw: str, name: str) -> Dict[str, Any]:
    try:
        data = json.loads(raw)
    except (ValueError, TypeError) as exc:
        raise RuntimeError(f"{name} returned invalid JSON") from exc
    if not isinstance(data, dict):
        raise RuntimeError(f"{name} returned invalid structure")
    return data


def _collector_pools(pools: Dict[str, Any], name: str) -> Dict[str, Dict[str, Any]]:
    valid = {
        pk: rec for pk, rec in pools.items()
        if isinstance(rec, dict) and any(
            isinstance(rec.get(key), (int, float)) and not isinstance(rec[key], bool) and math.isfinite(rec[key])
            for key in ("weekly_rem_pct", "window_5h_rem_pct")
        )
    }
    if not valid:
        raise RuntimeError(f"{name} returned no valid quota pools")
    return valid


def _collect_omp() -> Dict[str, Dict[str, Any]]:
    p = subprocess.run(["omp", "usage", "--json", "--redact"], capture_output=True, text=True, timeout=15)
    data = _collector_json(_collector_output(p, "omp"), "omp")
    return _collector_pools(parse_omp_usage_payload(data), "omp")


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "Redirect blocked for bearer safety", headers, fp)


def _collect_pi_wham() -> Dict[str, Dict[str, Any]]:
    tok_p = subprocess.run(
        ["pi", "auth", "print-bearer-token", "--provider", "openai-codex"],
        capture_output=True,
        text=True,
        timeout=8,
    )
    token = _collector_output(tok_p, "pi auth")
    req = urllib.request.Request(
        "https://chatgpt.com/backend-api/wham/usage",
        headers={
            "Authorization": f"Bearer {token}",
            "User-Agent": "codex-cli",
            "Accept": "application/json",
        },
    )
    opener = urllib.request.build_opener(_NoRedirectHandler())
    with opener.open(req, timeout=10) as r:
        data = _collector_json(r.read().decode("utf-8", errors="replace"), "pi wham")
    return _collector_pools({"gpt-pi": parse_pi_wham_payload(data)}, "pi wham")


def _codex_auth_path() -> str:
    codex_home = os.environ.get("CODEX_HOME")
    if codex_home:
        return os.path.join(os.path.expanduser(codex_home), "auth.json")
    return os.path.join(HOME, ".codex", "auth.json")


def _collect_codex_wham(auth_path: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    path = auth_path or _codex_auth_path()
    data = _load_json_safe(path, {})
    if not isinstance(data, dict):
        return {}
    if str(data.get("auth_mode") or "").lower() == "apikey":
        return {}
    tokens = data.get("tokens")
    token = tokens.get("access_token") if isinstance(tokens, dict) else None
    if not isinstance(token, str) or not token.strip():
        return {}
    req = urllib.request.Request(
        "https://chatgpt.com/backend-api/wham/usage",
        headers={
            "Authorization": f"Bearer {token}",
            "User-Agent": "codex-cli",
            "Accept": "application/json",
        },
    )
    opener = urllib.request.build_opener(_NoRedirectHandler())
    with opener.open(req, timeout=10) as r:
        resp_json = _collector_json(r.read().decode("utf-8", errors="replace"), "codex wham")
    rec = parse_pi_wham_payload(resp_json)
    rec["pool"] = "codex"
    rec["source"] = "codex-wham"
    return _collector_pools({"codex": rec}, "codex wham")


def _codex_pool_configured() -> bool:
    registry = _load_json_safe(_config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True), {})
    if not isinstance(registry, dict):
        return False
    agents = registry.get("agents")
    if not isinstance(agents, dict):
        return False
    return any(
        isinstance(agent, dict) and (agent.get("pool") == "codex" or agent.get("route") == "codex")
        for agent in agents.values()
    )


def _collect_claude() -> Dict[str, Dict[str, Any]]:
    p = subprocess.run(
        ["claude", "-p", "/usage", "--output-format", "json", "--no-session-persistence", "--model", "haiku", "--tools", ""],
        capture_output=True,
        text=True,
        timeout=15,
    )
    data = _collector_json(_collector_output(p, "claude"), "claude")
    rec = parse_claude_usage_text(data.get("result"))
    return _collector_pools({"claude": rec}, "claude")


class _CollectorNoDataError(RuntimeError):
    """Upstream answered successfully but reported no usage data (e.g. empty new window)."""

    def __init__(self, reason: Any = None):
        clean = str(reason).strip().lower() if isinstance(reason, str) else ""
        self.error_tag = f"no_usage:{clean}" if re.fullmatch(r"[a-z0-9_-]{1,40}", clean) else "no_usage"
        super().__init__(f"no usage data ({self.error_tag})")


_MUSE_NO_USAGE_REASONS = frozenset({"server_sent_no_usage", "no_allowance"})


def _collect_muse() -> Dict[str, Dict[str, Any]]:
    muse_bin = shutil.which("muse")
    if not muse_bin:
        local_muse = os.path.expanduser("~/.local/bin/muse")
        muse_bin = local_muse if os.path.isfile(local_muse) else "muse"
    for attempt in range(2):
        try:
            p = subprocess.run([muse_bin, "usage", "--json"], capture_output=True, text=True, timeout=20)
            data = _collector_json(_collector_output(p, "muse"), "muse")
            raw_reason = data.get("reason")
            if (data.get("allowance") is None and isinstance(raw_reason, str)
                    and raw_reason.strip().lower() in _MUSE_NO_USAGE_REASONS):
                raise _CollectorNoDataError(raw_reason)
        except _CollectorNoDataError:
            raise
        except (subprocess.TimeoutExpired, subprocess.CalledProcessError, RuntimeError, json.JSONDecodeError):
            if attempt:
                raise
            time.sleep(0.5)
            continue
        # Invalid counters are deterministic; retrying the same response cannot help.
        return _collector_pools({"muse": parse_muse_usage_payload(data)}, "muse")


def _agy_cache_is_stale(
    data: Dict[str, Any], cur: float, *, pools: Optional[Dict[str, Dict[str, Any]]] = None,
) -> bool:
    """Upstream expiry, legacy age, or a rollover not observed by the cache."""
    expires_at = _ms_or_sec_to_epoch(data.get("expiresAt"))
    last_refreshed = _ms_or_sec_to_epoch(data.get("lastRefreshed"))
    expires_at = expires_at if _finite_num(expires_at) else None
    last_refreshed = last_refreshed if _finite_num(last_refreshed) else None
    if expires_at is not None:
        if expires_at <= cur - 60.0:
            return True
    elif last_refreshed is None or cur - last_refreshed > 900.0:
        return True
    quotas = data.get("providerQuota")
    if isinstance(quotas, dict):
        for provider in ("google", "claude"):
            quota = quotas.get(provider)
            if not isinstance(quota, dict):
                continue
            for window in ("fiveHour", "weekly"):
                record = quota.get(window)
                reset_at = _iso_to_epoch(record.get("resetTime")) if isinstance(record, dict) else None
                if (reset_at is not None and reset_at <= cur - 5.0
                        and (last_refreshed is None or last_refreshed < reset_at)):
                    return True
    # Legacy Claude windows may exist only in data[]; use the same effective
    # window selection as the parser so ignored fallback entries cannot poison it.
    effective_pools = parse_agy_cache_pools(data, now=cur) if pools is None else pools
    for rec in effective_pools.values():
        for key in ("window_5h_resets_at", "weekly_resets_at"):
            reset_at = rec.get(key)
            if (_finite_num(reset_at) and reset_at <= cur - 5.0
                    and (last_refreshed is None or last_refreshed < reset_at)):
                return True
    return False


def _agy_cache_missing_5h(data: Dict[str, Any], cur: float) -> bool:
    """Fresh cache whose Google 5h window is absent or awaiting post-reset telemetry.

    Distinct from _agy_cache_is_stale: missing 5h justifies an upstream refresh,
    never rejecting otherwise-valid weekly telemetry as stale.
    """
    initial_pools = parse_agy_cache_pools(data, now=cur)
    for pk, rec in initial_pools.items():
        if rec.get("window_5h_status") == "awaiting_update" or (
            pk == "agy" and rec.get("weekly_rem_pct") is not None and rec.get("window_5h_rem_pct") is None
        ):
            return True
    return False


class _CollectorStaleCacheError(RuntimeError):
    """Historical cache context is available, but is not a successful refresh."""

    error_tag = "stale_cache"

    def __init__(self, fallback_pools: Optional[Dict[str, Dict[str, Any]]] = None):
        # A parser may synthesize fetched_at when lastRefreshed is absent.
        # No stale fallback, including one carried into later snapshots, may use
        # that timestamp to confirm recovery or prune an elapsed cooldown.
        self.fallback_pools = {
            pk: dict(rec, conf="low", stale_carry_forward=True, stale_at_fetch=True)
            for pk, rec in (fallback_pools or {}).items()
        }
        super().__init__(self.error_tag)


def parse_agy_usage_payload(payload: Dict[str, Any], now: Optional[float] = None) -> Dict[str, Dict[str, Any]]:
    """Parse official `agy usage --json` groups/buckets into normalized agy pools."""
    if not isinstance(payload, dict):
        return {}
    status = payload.get("status")
    if status is not None and str(status).strip().upper() != "SUCCESS":
        return {}
    cur = time.time() if now is None else now
    groups: Any = None
    command = payload.get("command")
    if isinstance(command, dict) and isinstance(command.get("data"), dict):
        groups = command["data"].get("groups")
    if groups is None:
        groups = payload.get("groups")
    if not isinstance(groups, list) or not groups:
        return {}

    best: Dict[str, Dict[str, Any]] = {}
    for group in groups:
        if not isinstance(group, dict):
            continue
        gid = str(group.get("id") or "").strip().lower()
        gname = str(group.get("name") or "").strip().lower()
        if "argon" in gid or "argon" in gname:
            continue
        if gid.startswith("gemini-") or "gemini" in gname:
            pk = "agy"
        elif gid.startswith("3p-") or "claude" in gname or "3p" in gname:
            pk = "agy-3p"
        else:
            continue
        buckets = group.get("buckets")
        if not isinstance(buckets, list):
            continue
        slot = best.setdefault(pk, {"saw_expired_5h": False})
        for bucket in buckets:
            if not isinstance(bucket, dict):
                continue
            wid = str(bucket.get("id") or "").lower()
            wwin = str(bucket.get("window") or "").strip().lower()
            if wwin == "weekly" or "weekly" in wid:
                win_type = "weekly"
            elif wwin in ("5h", "fivehour") or "5h" in wid or "fivehour" in wid:
                win_type = "5h"
            else:
                continue
            reset_at = _iso_to_epoch(bucket.get("reset_time") or bucket.get("resetTime"))
            rf_raw = bucket.get("remaining_fraction")
            if rf_raw is None:
                rf_raw = bucket.get("remainingFraction")
            if isinstance(rf_raw, (int, float)) and not isinstance(rf_raw, bool) and math.isfinite(rf_raw):
                rem = round(_clamp(float(rf_raw) * 100.0, 0.0, 100.0), 1)
            elif reset_at is not None:
                # Proto3 omits zero-valued scalar fields in JSON.
                rem = 0.0
            else:
                continue
            if reset_at is not None and reset_at <= cur:
                if win_type == "5h":
                    slot["saw_expired_5h"] = True
                continue
            if win_type == "5h":
                key = "h5"
            else:
                key = "wk"
            prior = slot.get(key)
            if prior is None or rem < prior[0]:
                slot[key] = (rem, reset_at)

    pools: Dict[str, Dict[str, Any]] = {}
    for pk in ("agy", "agy-3p"):
        slot = best.get(pk)
        if not slot:
            continue
        wk = slot.get("wk")
        h5 = slot.get("h5")
        wk_rem, wk_reset = wk if wk is not None else (None, None)
        h5_rem, h5_reset = h5 if h5 is not None else (None, None)
        h5_status = (
            "awaiting_update" if h5_rem is None and wk_rem is not None and slot.get("saw_expired_5h")
            else ""
        )
        if wk_rem is None and h5_rem is None and h5_status != "awaiting_update":
            continue
        pools[pk] = {
            "pool": pk,
            "source": "agy usage",
            "fetched_at": cur,
            "conf": "high",
            "tier": "",
            "weekly_rem_pct": wk_rem,
            "weekly_resets_at": wk_reset,
            "window_5h_rem_pct": h5_rem,
            "window_5h_resets_at": h5_reset,
            "window_5h_status": h5_status,
            "exhausted": bool(
                (wk_rem is not None and wk_rem <= 0.0) or (h5_rem is not None and h5_rem <= 0.0)
            ),
        }
    if "agy" in pools:
        claude_wk = pools["agy-3p"]["weekly_rem_pct"] if "agy-3p" in pools else None
        pools["agy"]["agy_claude_weekly_rem"] = claude_wk
    return pools


def _collect_agy_cli(*, now: Optional[float] = None) -> Dict[str, Dict[str, Any]]:
    """Collect active-account Antigravity quota from official `agy usage --json` CLI."""
    cur = time.time() if now is None else now
    agy_bin = shutil.which("agy")
    if not agy_bin:
        local_bin = os.path.expanduser("~/.local/bin/agy")
        agy_bin = local_bin if os.path.isfile(local_bin) else None
    if not agy_bin:
        return {}
    try:
        p = subprocess.run([agy_bin, "usage", "--json"], capture_output=True, text=True, timeout=15)
        data = _collector_json(_collector_output(p, "agy usage"), "agy usage")
        return parse_agy_usage_payload(data, now=cur)
    except Exception:
        return {}


def _collect_agy_cache(
    cache_path: Optional[str] = None, *, allow_upstream_refresh: bool = True,
    allow_cli_usage: Optional[bool] = None, now: Optional[float] = None,
) -> Dict[str, Dict[str, Any]]:
    cur = time.time() if now is None else now
    use_cli = (cache_path is None) if allow_cli_usage is None else bool(allow_cli_usage)
    resolved_path = os.path.abspath(os.path.expanduser(
        DEFAULT_AGY_QUOTA_CACHE if cache_path is None else cache_path
    ))
    if use_cli:
        cli_pools = _collect_agy_cli(now=cur)
        if cli_pools:
            return cli_pools

    def read_cache() -> Optional[Dict[str, Any]]:
        try:
            with open(resolved_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else None
        except (OSError, ValueError):
            return None

    data = read_cache()
    if (allow_upstream_refresh
            and resolved_path == os.path.abspath(os.path.expanduser(DEFAULT_AGY_QUOTA_CACHE))
            and (data is None or _agy_cache_is_stale(data, cur) or _agy_cache_missing_5h(data, cur))):
        agy_check_bin = shutil.which("agy-check")
        if not agy_check_bin:
            local_bin = os.path.expanduser("~/.local/bin/agy-check")
            agy_check_bin = local_bin if os.path.isfile(local_bin) else None
        if agy_check_bin:
            try:
                subprocess.run([agy_check_bin, "ls", "--refresh", "--limit", "1"],
                               capture_output=True, text=True, timeout=15)
            except Exception:
                pass  # Failed refreshes must not erase history or confirm recovery.
        data = read_cache()
        cur = time.time() if now is None else now
    if data is None:
        return {}  # Missing caches are normal for non-agy users.
    pools = parse_agy_cache_pools(data, now=cur)
    if pools and _agy_cache_is_stale(data, cur, pools=pools):
        raise _CollectorStaleCacheError(fallback_pools=pools)
    return pools


def _merge_agy_cache_record(
    prev_rec: Dict[str, Any], incoming: Dict[str, Any], cur: float,
) -> Optional[Dict[str, Any]]:
    """Reject unconfirmed regressions; preserve still-valid windows in partial updates."""
    for field in ("account_email_hash", "cache_key_hash"):
        if prev_rec.get(field) and incoming.get(field):
            account_changed = prev_rec[field] != incoming[field]
            break
    else:
        account_changed = bool(
            prev_rec.get("tier") and incoming.get("tier") and prev_rec["tier"] != incoming["tier"]
        )

    windows = (("weekly_rem_pct", "weekly_resets_at"), ("window_5h_rem_pct", "window_5h_resets_at"))
    unexpired = any(_finite_num(prev_rec.get(reset)) and prev_rec[reset] > cur for _, reset in windows)
    prior_cooled = (
        _prior_cooled_evidence(str(prev_rec.get("pool") or ""), prev_rec, None, cur)
        or prev_rec.get("recovery_unconfirmed") is True
        or (_finite_num(prev_rec.get("cooldown_until")) and prev_rec["cooldown_until"] > 0)
    )
    if incoming.get("stale_carry_forward") is True and (unexpired or prior_cooled):
        return None
    prev_fetched = prev_rec.get("fetched_at")
    incoming_fetched = incoming.get("fetched_at")
    if (not account_changed and prev_rec.get("stale_at_fetch") is not True
            and _finite_num(prev_fetched) and prev_fetched > 0
            and _finite_num(incoming_fetched) and incoming_fetched > 0
            and incoming_fetched < prev_fetched - (0.0 if unexpired or prior_cooled else 1.0)):
        return None  # Identical reset deadlines do not make an older observation newer.
    if not account_changed and (unexpired or prior_cooled) and not any(
        _finite_num(incoming.get(rem)) for rem, _ in windows
    ):
        return None
    for rem, reset in windows:
        if (
            _finite_num(prev_rec.get(reset)) and prev_rec[reset] > cur
            and _finite_num(incoming.get(rem)) and _finite_num(incoming.get(reset))
            and (incoming[reset] <= cur or (
                not account_changed and incoming[reset] < prev_rec[reset] - STALE_RESET_LAG_SEC
            ))
        ):
            # Even an account switch cannot make an expired window fresher.
            return None

    merged = incoming
    unconfirmed_exhaustion = False
    if not account_changed:
        for rem, reset in windows:
            missing_window = not (_finite_num(incoming.get(rem)) and _finite_num(incoming.get(reset)))
            pre_reset_exhaustion = (
                _finite_num(prev_rec.get(rem)) and prev_rec[rem] <= 0
                and _finite_num(prev_rec.get(reset)) and missing_window
                and (not _finite_num(incoming_fetched) or incoming_fetched < prev_rec[reset])
            )
            if ((missing_window and _finite_num(prev_rec.get(reset)) and prev_rec[reset] > cur)
                    or pre_reset_exhaustion):
                if merged is incoming:
                    merged = dict(incoming)
                merged[rem] = prev_rec.get(rem)
                merged[reset] = prev_rec[reset]
                unconfirmed_exhaustion = unconfirmed_exhaustion or pre_reset_exhaustion
    if merged is not incoming:
        if unconfirmed_exhaustion:
            merged["recovery_unconfirmed"] = True
        merged["exhausted"] = unconfirmed_exhaustion or any(
            _finite_num(merged.get(rem)) and merged[rem] <= 0
            and (not _finite_num(merged.get(reset)) or merged[reset] > cur)
            for rem, reset in windows
        )
    if merged.get("window_5h_rem_pct") is not None and merged.get("window_5h_status"):
        merged = dict(merged)
        merged["window_5h_status"] = ""
    return merged


def collect_live_snapshot(
    prev_snapshot: Optional[Dict[str, Any]] = None,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    cur = time.time() if now is None else now
    pools: Dict[str, Dict[str, Any]] = {}
    errors: Dict[str, str] = {}
    refreshed_pools = set()

    # Seed from previous snapshot at downgraded confidence so transient failures never erase state.
    # Each carried pool keeps its ORIGINAL per-pool fetched_at (never stamped with `cur`) so a
    # failed collector cannot launder pre-reset data as fresh when the aggregate advances.
    if isinstance(prev_snapshot, dict) and isinstance(prev_snapshot.get("pools"), dict):
        prev_at = prev_snapshot.get("collected_at")
        prev_at_ok = _finite_num(prev_at) and 0 < float(prev_at) <= cur + 60.0
        for k, v in prev_snapshot["pools"].items():
            if isinstance(v, dict):
                cp = dict(v)
                cp["conf"] = "low"
                cp.pop("shared_account_with", None)
                cp.pop("shared_aliases", None)
                if k in ("agy", "agy-3p"):
                    cp.pop("account_hash", None)
                if not _finite_num(cp.get("fetched_at")):
                    cp["fetched_at"] = float(prev_at) if prev_at_ok else 0.0
                cp["stale_carry_forward"] = True
                pools[k] = cp

    collectors = {
        "omp": _collect_omp,
        "pi_wham": _collect_pi_wham,
        "claude": _collect_claude,
        "muse": _collect_muse,
        "agy": _collect_agy_cache,
    }
    if _codex_pool_configured():
        collectors["codex_wham"] = _collect_codex_wham
    with ThreadPoolExecutor(max_workers=len(collectors)) as ex:
        futs = {ex.submit(fn): name for name, fn in collectors.items()}
        for fut in as_completed(futs):
            name = futs[fut]
            try:
                res = fut.result()
                if isinstance(res, dict):
                    for pk, pv in res.items():
                        if isinstance(pv, dict):
                            prev_rec = pools.get(pk)
                            if pk in ("agy", "agy-3p") and isinstance(prev_rec, dict):
                                pv = _merge_agy_cache_record(prev_rec, pv, cur)
                                if pv is None:
                                    errors["agy"] = "stale_cache_regressed"
                                    continue
                            pools[pk] = pv
                            if not (pk in ("agy", "agy-3p") and pv.get("stale_carry_forward") is True):
                                refreshed_pools.add(pk)
            except urllib.error.HTTPError as exc:
                errors[name] = f"HTTPError({exc.code})"
            except _CollectorNoDataError as exc:
                errors[name] = exc.error_tag
            except _CollectorStaleCacheError as exc:
                errors[name] = exc.error_tag
                for pk, pv in exc.fallback_pools.items():
                    if pk not in pools:
                        pools[pk] = dict(pv)
            except Exception as exc:
                errors[name] = type(exc).__name__

    if isinstance(pools.get("agy"), dict) and isinstance(pools.get("agy-3p"), dict):
        pools["agy"]["agy_claude_weekly_rem"] = pools["agy-3p"].get("weekly_rem_pct")
    deduplicate_gpt_pools(pools, now=cur)
    collected_at = cur
    if not refreshed_pools:
        old_at = prev_snapshot.get("collected_at") if isinstance(prev_snapshot, dict) else None
        collected_at = old_at if (
            isinstance(old_at, (int, float)) and not isinstance(old_at, bool)
            and math.isfinite(old_at) and 0 <= old_at <= cur + 60.0
        ) else 0.0
    return {
        "version": 1,
        "collected_at": collected_at,
        "pools": pools,
        "errors": errors,
        "refresh_failed": not bool(refreshed_pools),
        "refreshed_pools": sorted(refreshed_pools),
    }


def _snapshot_pool_ts(snap: Dict[str, Any], pool_name: str, collected_at: float, cur: float) -> float:
    """Effective per-pool data timestamp used by the cache policy.

    - pool absent from the snapshot: aggregate collected_at (a collection after the
      event already happened; nothing more to learn -> no refresh spin);
    - pool successfully refreshed by the collection that produced this snapshot
      (`refreshed_pools`): collected_at (anti-spin when an upstream reports an old
      fetchedAt; pool_refresh_pending still exposes the unconfirmed state);
    - otherwise the pool's own fetched_at, capped at collected_at; aggregate
      collected_at only when fetched_at is absent/invalid.
    """
    pools = snap.get("pools") if isinstance(snap.get("pools"), dict) else {}
    rec = pools.get(pool_name)
    if not isinstance(rec, dict):
        rec = None
        for pk, pv in pools.items():
            if _canonical_pool_name(pk) == pool_name and isinstance(pv, dict):
                rec = pv
                break
    if rec is None:
        return collected_at
    refreshed = snap.get("refreshed_pools")
    if isinstance(refreshed, list) and any(_canonical_pool_name(x) == pool_name for x in refreshed):
        return collected_at
    fa = rec.get("fetched_at", rec.get("fetchedAt"))
    if _finite_num(fa) and 0 <= float(fa) <= cur + 60.0:
        return min(float(fa), collected_at)
    return collected_at


def snapshot_needs_refresh(
    snap: Any,
    *,
    ttl_sec: float = DEFAULT_TTL_SEC,
    now: Optional[float] = None,
    reset_grace_sec: float = 5.0,
    raw_overrides: Optional[Dict[str, Any]] = None,
) -> Tuple[bool, str]:
    """Pure cache policy: expire on age, a reset crossed since a pool's own fetch,
    or (when raw_overrides is given) an elapsed reactive cooldown not yet observed."""
    cur = time.time() if now is None else now
    if not isinstance(snap, dict):
        return (True, "missing")
    collected_at = snap.get("collected_at")
    pools = snap.get("pools")
    if (
        not isinstance(collected_at, (int, float))
        or isinstance(collected_at, bool)
        or not math.isfinite(collected_at)
        or not isinstance(pools, dict)
        or not pools
    ):
        return (True, "missing")
    if collected_at > cur + 60.0 or cur - collected_at > ttl_sec:
        return (True, "ttl")
    elapsed = _elapsed_refresh_pools(snap, cur=cur, reset_grace_sec=reset_grace_sec, raw_overrides=raw_overrides)
    if elapsed["reset_elapsed"]:
        return (True, "reset_elapsed")
    if elapsed["cooldown_elapsed"]:
        return (True, "cooldown_elapsed")
    return (False, "fresh")


def _pool_server_sent_no_usage(pool_name: str, errors: Any) -> bool:
    """Match the deterministic no-usage response, including canonical pool aliases."""
    if not isinstance(errors, dict):
        return False
    canon = _canonical_pool_name(pool_name)
    return any(
        tag == "no_usage:server_sent_no_usage" and _canonical_pool_name(key) == canon
        for key, tag in errors.items()
    )


def _pool_no_allowance(pool_name: str, errors: Any) -> bool:
    """No subscription allowance is distinct from a new window without usage."""
    if not isinstance(errors, dict):
        return False
    canon = _canonical_pool_name(pool_name)
    return any(
        tag == "no_usage:no_allowance" and _canonical_pool_name(key) == canon
        for key, tag in errors.items()
    )


def _pool_cache_stale(pool_name: str, rec: Dict[str, Any], errors: Any) -> bool:
    canon = _canonical_pool_name(pool_name)
    return bool(
        canon in ("agy", "agy-3p") and isinstance(errors, dict)
        and (rec.get("stale_carry_forward") is True or rec.get("stale_at_fetch") is True)
        and any(tag == "stale_cache" and _canonical_pool_name(key) in ("agy", canon)
                for key, tag in errors.items())
    )


def _pool_awaiting_first_use(
    pool_name: str, rec: Dict[str, Any], errors: Any, *, cur: float,
    collected_at: Optional[float] = None,
) -> bool:
    """Empty telemetry or a carried window polled after its reset with no usage."""
    if not _pool_server_sent_no_usage(pool_name, errors):
        return False
    empty = rec.get("weekly_rem_pct") is None and rec.get("window_5h_rem_pct") is None
    if empty:
        return True
    if rec.get("stale_carry_forward") is not True or not _finite_num(collected_at):
        return False
    elapsed_resets = [
        float(rec[key]) for key in ("weekly_resets_at", "window_5h_resets_at")
        if _finite_num(rec.get(key)) and float(rec[key]) <= cur
    ]
    return bool(elapsed_resets) and float(collected_at) >= max(elapsed_resets)


def _elapsed_refresh_pools(
    snap: Dict[str, Any],
    *,
    cur: float,
    reset_grace_sec: float = 5.0,
    raw_overrides: Optional[Dict[str, Any]] = None,
) -> Dict[str, set]:
    """Canonical pools with unconfirmed elapsed resets / raw cooldowns (cache policy)."""
    out: Dict[str, set] = {"reset_elapsed": set(), "cooldown_elapsed": set()}
    collected_at = snap.get("collected_at") if isinstance(snap, dict) else None
    pools = snap.get("pools") if isinstance(snap, dict) else None
    if not _finite_num(collected_at) or not isinstance(pools, dict):
        return out
    agg_at = float(collected_at)
    for pk, rec in pools.items():
        if not isinstance(rec, dict):
            continue
        canon = _canonical_pool_name(pk)
        pool_ts = _snapshot_pool_ts(snap, canon, agg_at, cur)
        no_usage = _pool_server_sent_no_usage(canon, snap.get("errors"))
        no_allowance = _pool_no_allowance(canon, snap.get("errors"))
        for key in ("weekly_resets_at", "window_5h_resets_at"):
            res_at = rec.get(key)
            if (
                _finite_num(res_at)
                and not (rec.get("stale_carry_forward") is True
                         and _finite_num(rec.get("fetched_at"))
                         and cur - rec["fetched_at"] > 7 * 86400)
                and res_at <= cur - reset_grace_sec
                # Other failures cannot confirm rollover; deterministic no-usage
                # after reset needs no immediate retry (normal TTL still applies).
                and not ((no_usage or no_allowance) and agg_at >= res_at + reset_grace_sec)
                and (rec.get("stale_carry_forward") is True or pool_ts < res_at + reset_grace_sec)
            ):
                out["reset_elapsed"].add(canon)
    if isinstance(raw_overrides, dict):
        for ok, entry in raw_overrides.items():
            if not isinstance(entry, dict):
                continue
            cd = entry.get("cooldown_until")
            if not _finite_num(cd) or float(cd) > cur - reset_grace_sec:
                continue
            canon = _canonical_pool_name(ok)
            pool_ts = _snapshot_pool_ts(snap, canon, agg_at, cur)
            stale = any(
                _canonical_pool_name(pk) == canon and isinstance(rec, dict)
                and rec.get("stale_carry_forward") is True
                for pk, rec in pools.items()
            )
            if stale or pool_ts < float(cd) + reset_grace_sec:
                out["cooldown_elapsed"].add(canon)
    return out


def _load_raw_overrides(budget_dir: Optional[str] = None) -> Dict[str, Any]:
    """Read-only raw overrides.json (elapsed cooldowns NOT pruned)."""
    bdir = os.path.realpath(os.path.expanduser(budget_dir)) if budget_dir else _budget_dir()
    raw = _load_json_safe(os.path.join(bdir, "overrides.json"), {})
    return raw if isinstance(raw, dict) else {}


def _load_raw_overrides_for_write(budget_dir: Optional[str] = None) -> Dict[str, Any]:
    """Fail closed rather than overwrite unreadable or corrupt override state."""
    try:
        with open(os.path.join(_budget_dir(budget_dir), "overrides.json"), "r", encoding="utf-8") as f:
            raw = json.load(f)
    except FileNotFoundError:
        return {}
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError("invalid overrides.json") from exc
    if not isinstance(raw, dict):
        raise ValueError("overrides.json must contain an object")
    return raw


@contextmanager
def _exclusive_flock(lock_path: str):
    """Cross-process exclusive flock on a sidecar lock file (per open file description)."""
    os.makedirs(os.path.dirname(lock_path), mode=0o700, exist_ok=True)
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except Exception:
                pass
    finally:
        try:
            os.close(fd)
        except Exception:
            pass


REFRESH_BACKOFF_BASE_SEC = 30.0
REFRESH_BACKOFF_MAX_SEC = 300.0


def _refresh_backoff_path() -> str:
    return os.path.join(_budget_dir(), ".refresh-backoff.json")


def _refresh_backoff_delay(failures: int) -> float:
    """Bounded exponential backoff after `failures` consecutive partial refresh failures."""
    if failures <= 0:
        return 0.0
    return min(REFRESH_BACKOFF_MAX_SEC, REFRESH_BACKOFF_BASE_SEC * (2 ** min(failures - 1, 16)))


def _refresh_backoff_active(snap: Any, raw_overrides: Dict[str, Any], *, ttl_sec: float, cur: float) -> bool:
    """True when a non-forced refresh should be skipped: the aggregate snapshot is within TTL,
    every pool still needing refresh already failed in the last attempt, and the bounded
    partial-failure backoff has not elapsed yet."""
    if not isinstance(snap, dict):
        return False
    collected_at = snap.get("collected_at")
    state = _load_json_safe(_refresh_backoff_path(), None)
    if not isinstance(state, dict):
        return False
    failures = state.get("consecutive_partial_failures")
    last = state.get("last_attempt_at")
    if not isinstance(failures, int) or isinstance(failures, bool) or failures <= 0 or not _finite_num(last):
        return False
    if float(last) > cur + 60.0 or cur - float(last) >= _refresh_backoff_delay(failures):
        return False
    if state.get("refresh_failed") is True:
        return True
    if not _finite_num(collected_at) or float(collected_at) > cur + 60.0 or cur - float(collected_at) > ttl_sec:
        return False
    elapsed = _elapsed_refresh_pools(snap, cur=cur, raw_overrides=raw_overrides)
    needing = elapsed["reset_elapsed"] | elapsed["cooldown_elapsed"]
    failed = {_canonical_pool_name(p) for p in (state.get("pending_pools") or []) if isinstance(p, str)}
    return bool(needing) and needing <= failed


def _record_refresh_outcome(snap: Dict[str, Any], *, forced: bool, cur: float) -> None:
    """Best-effort: track consecutive partial failures (pools still pending after collection)."""
    try:
        elapsed = _elapsed_refresh_pools(snap, cur=cur, raw_overrides=_load_raw_overrides())
        pending = sorted(elapsed["reset_elapsed"] | elapsed["cooldown_elapsed"])
        errors = snap.get("errors") if isinstance(snap.get("errors"), dict) else {}
        prev = _load_json_safe(_refresh_backoff_path(), {})
        prev = prev if isinstance(prev, dict) else {}
        if not pending and snap.get("refresh_failed") is not True:
            failures = 0
        else:
            prev_n = prev.get("consecutive_partial_failures") if prev.get("pending_pools") == pending else 0
            prev_n = prev_n if isinstance(prev_n, int) and not isinstance(prev_n, bool) and prev_n > 0 else 0
            failures = prev_n + 1
        _atomic_write_json(_refresh_backoff_path(), {
            "version": 1,
            "last_attempt_at": cur,
            "consecutive_partial_failures": failures,
            "pending_pools": pending,
            "refresh_failed": snap.get("refresh_failed") is True,
            "errors": sorted(str(k) for k in errors),
        })
    except Exception:
        pass


def get_snapshot(
    *,
    refresh: bool = False,
    cached: bool = False,
    ttl_sec: float = DEFAULT_TTL_SEC,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    cur = time.time() if now is None else now
    spath = _snapshot_path()
    cached_snap = _load_json_safe(spath, None)
    if cached:
        return cached_snap if isinstance(cached_snap, dict) else {"collected_at": 0.0, "pools": {}}
    if not refresh and not snapshot_needs_refresh(
        cached_snap, ttl_sec=ttl_sec, now=cur, raw_overrides=_load_raw_overrides()
    )[0]:
        return cached_snap
    # Serialize live collection across processes; re-check after acquiring the lock so
    # concurrent callers reuse a refresh that completed while they waited.
    with _exclusive_flock(os.path.join(_budget_dir(), ".refresh.lock")):
        disk_snap = _load_json_safe(spath, None)
        raw_ov = _load_raw_overrides()
        disk_fresh = not snapshot_needs_refresh(
            disk_snap, raw_overrides=raw_ov, ttl_sec=ttl_sec, now=cur
        )[0]
        if disk_fresh:
            if not refresh:
                return disk_snap
            old_at = cached_snap.get("collected_at") if isinstance(cached_snap, dict) else None
            new_at = disk_snap.get("collected_at") if isinstance(disk_snap, dict) else None
            if _finite_num(new_at) and (not _finite_num(old_at) or float(new_at) > float(old_at)):
                return disk_snap  # forced refresh already performed by a concurrent caller
        if not refresh and _refresh_backoff_active(disk_snap, raw_ov, ttl_sec=ttl_sec, cur=cur):
            return disk_snap  # partial-failure backoff: do not hammer offline collectors
        snap = collect_live_snapshot(prev_snapshot=disk_snap if isinstance(disk_snap, dict) else None, now=cur)
        _atomic_write_json(spath, snap)
        _record_refresh_outcome(snap, forced=bool(refresh), cur=cur)
        return snap


# ---------------------------------------------------------------------------
# Overrides, Classifier & Economic Ranking
# ---------------------------------------------------------------------------

import threading as _threading

_OVERRIDES_FLOCK_GUARD = _threading.RLock()
_OVERRIDES_FLOCK_STATE: Dict[str, Any] = {"depth": 0, "fd": None, "path": None}


@contextmanager
def _overrides_lock(budget_dir: Optional[str] = None):
    """Serialize overrides.json read-modify-write across processes (flock)."""
    bdir = os.path.realpath(os.path.expanduser(budget_dir)) if budget_dir else _budget_dir()
    lock_path = os.path.join(bdir, ".overrides.lock")
    with _OVERRIDES_FLOCK_GUARD:
        if _OVERRIDES_FLOCK_STATE["depth"] > 0 and _OVERRIDES_FLOCK_STATE["path"] == lock_path:
            _OVERRIDES_FLOCK_STATE["depth"] += 1
            try:
                yield
            finally:
                _OVERRIDES_FLOCK_STATE["depth"] -= 1
            return
        os.makedirs(bdir, mode=0o700, exist_ok=True)
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            os.fchmod(fd, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
            _OVERRIDES_FLOCK_STATE["depth"] = 1
            _OVERRIDES_FLOCK_STATE["fd"] = fd
            _OVERRIDES_FLOCK_STATE["path"] = lock_path
            try:
                yield
            finally:
                _OVERRIDES_FLOCK_STATE["depth"] = 0
                _OVERRIDES_FLOCK_STATE["fd"] = None
                _OVERRIDES_FLOCK_STATE["path"] = None
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except Exception:
                    pass
        finally:
            try:
                os.close(fd)
            except Exception:
                pass


_GATE_TOKEN_TO_POOL = {"pi": "gpt-pi", "omp": "gpt-omp"}
_POOL_SHARED_ALIAS = {"gpt-pi": "gpt-omp", "gpt-omp": "gpt-pi"}


def _canonical_pool_name(pool_or_backend: Any) -> str:
    tok = str(pool_or_backend or "").strip().lower()
    return _GATE_TOKEN_TO_POOL.get(tok, tok)


def _finite_num(v: Any) -> bool:
    try:
        return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(float(v))
    except OverflowError:
        return False


def _reset_elapsed(rec: Dict[str, Any], keys: Tuple[str, ...], cur: float) -> bool:
    for k in keys:
        v = rec.get(k)
        if _finite_num(v) and float(v) <= cur:
            return True
    return False


def pool_cooldown_state(pool_or_backend: Any, *, now: Optional[float] = None, budget_dir: Optional[str] = None, snap: Optional[Dict[str, Any]] = None, overrides: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Cache-only cooldown classifier. Never spawns collectors or writes.

    Honors active overrides independently of snapshot freshness. For the
    snapshot, requires aggregate freshness plus per-pool fetched_at freshness
    and treats stale data as unknown (cooled=False).
    """
    cur = time.time() if now is None else float(now)
    canonical = _canonical_pool_name(pool_or_backend)
    result: Dict[str, Any] = {"pool": canonical, "cooled": False, "known": False, "source": "unknown", "reason": "unknown"}
    if not canonical:
        return result
    bdir = os.path.realpath(os.path.expanduser(budget_dir)) if budget_dir else _budget_dir()
    # Snapshot loaded early only to establish shared-account identity.
    snap_raw_early: Any = snap
    if snap_raw_early is None:
        snap_raw_early = _load_json_safe(os.path.join(bdir, "snapshot.json"), None)
    snap_pools_early: Dict[str, Any] = {}
    if isinstance(snap_raw_early, dict) and isinstance(snap_raw_early.get("pools"), dict):
        snap_pools_early = snap_raw_early.get("pools") or {}

    def _rec_for(name: str, pools_dict: Any) -> Optional[Dict[str, Any]]:
        if not isinstance(pools_dict, dict):
            return None
        v = pools_dict.get(name)
        if isinstance(v, dict):
            return v
        for pk, pv in pools_dict.items():
            if str(pk).strip().lower() == name and isinstance(pv, dict):
                return pv
        return None

    def _shared_peer(pools_dict: Any) -> Optional[str]:
        if canonical not in ("gpt-pi", "gpt-omp"):
            return None
        other = "gpt-omp" if canonical == "gpt-pi" else "gpt-pi"
        crec = _rec_for(canonical, pools_dict)
        orec = _rec_for(other, pools_dict)
        if isinstance(crec, dict) and str(crec.get("shared_account_with") or "").strip().lower() == other:
            return other
        if isinstance(orec, dict) and str(orec.get("shared_account_with") or "").strip().lower() == canonical:
            return other
        if isinstance(crec, dict) and other in [str(x).strip().lower() for x in (crec.get("shared_aliases") or [])]:
            return other
        if isinstance(orec, dict) and canonical in [str(x).strip().lower() for x in (orec.get("shared_aliases") or [])]:
            return other
        return None

    shared_peer = _shared_peer(snap_pools_early)
    if shared_peer is None and canonical in ("gpt-pi", "gpt-omp") and snap_pools_early:
        try:
            copied = {str(k): (dict(v) if isinstance(v, dict) else v) for k, v in snap_pools_early.items()}
            deduplicate_gpt_pools(copied, now=cur)
            shared_peer = _shared_peer(copied)
        except Exception:
            shared_peer = None
    # Build candidate pool keys including confirmed shared_account_with / shared_aliases peers
    cand_keys: List[str] = []
    def _add(k: Any) -> None:
        ks = str(k or "").strip().lower()
        if ks and ks not in cand_keys:
            cand_keys.append(ks)
        kc = _canonical_pool_name(ks)
        if kc and kc not in cand_keys:
            cand_keys.append(kc)
    _add(canonical)
    if shared_peer:
        _add(shared_peer)
    _prev_cand_len = -1
    while len(cand_keys) != _prev_cand_len:
        _prev_cand_len = len(cand_keys)
        _known_cands = set(cand_keys)
        for pk, rec in snap_pools_early.items():
            if not isinstance(rec, dict):
                continue
            pkl = str(pk).strip().lower()
            pkc = _canonical_pool_name(pkl)
            saw = str(rec.get("shared_account_with") or "").strip().lower()
            sawc = _canonical_pool_name(saw) if saw else ""
            aliases = [str(a or "").strip().lower() for a in (rec.get("shared_aliases") or []) if str(a or "").strip()]
            alias_set = set(aliases) | {_canonical_pool_name(a) for a in aliases}
            if pkl in _known_cands or pkc in _known_cands:
                if saw:
                    _add(saw)
                for _al in aliases:
                    _add(_al)
            elif (saw and (saw in _known_cands or sawc in _known_cands)) or bool(alias_set & _known_cands):
                _add(pk)
    group_ov_keys: List[str] = []
    for k in cand_keys:
        for ok_ in (k, _canonical_pool_name(k)):
            if ok_ and ok_ not in group_ov_keys:
                group_ov_keys.append(ok_)
    # --- overrides (raw, read-only; do not use load_overrides which may write) ---
    ov_raw: Any = overrides
    if ov_raw is None:
        ov_raw = _load_json_safe(os.path.join(bdir, "overrides.json"), {})
    ov_map: Dict[str, Dict[str, Any]] = {}
    group_ov_entries: List[Dict[str, Any]] = []
    max_group_elapsed_ocd: Optional[float] = None
    if isinstance(ov_raw, dict):
        group_ov_set = set(group_ov_keys)
        # canonical -> entry map (canonicalize keys too)
        for k, v in ov_raw.items():
            if isinstance(v, dict):
                kl = str(k).strip().lower()
                kc = _canonical_pool_name(k)
                ov_map[kc] = v
                ov_map[kl] = v
                if kl in group_ov_set or kc in group_ov_set:
                    group_ov_entries.append(v)
        for entry in group_ov_entries:
            cd = entry.get("cooldown_until")
            if _finite_num(cd):
                f_cd = float(cd)
                if f_cd > cur:
                    return {"pool": canonical, "cooled": True, "known": True, "source": "override", "reason": "cooldown_until active"}
                if max_group_elapsed_ocd is None or f_cd > max_group_elapsed_ocd:
                    max_group_elapsed_ocd = f_cd
            h5 = entry.get("window_5h_rem_pct")
            if _finite_num(h5) and float(h5) <= 2.0 and not _reset_elapsed(entry, ("window_5h_resets_at", "window_5h_reset_at", "reset_at"), cur):
                return {"pool": canonical, "cooled": True, "known": True, "source": "override", "reason": "window_5h_rem_pct <= 2"}
            wk = entry.get("weekly_rem_pct")
            if _finite_num(wk) and float(wk) <= 2.0 and not _reset_elapsed(entry, ("weekly_resets_at", "weekly_reset_at", "reset_at"), cur):
                return {"pool": canonical, "cooled": True, "known": True, "source": "override", "reason": "weekly_rem_pct <= 2"}
    # --- snapshot ---
    snap_raw: Any = snap_raw_early
    if not isinstance(snap_raw, dict):
        return result
    pools = snap_raw.get("pools")
    if not isinstance(pools, dict) or not pools:
        return result
    collected = snap_raw.get("collected_at")
    # Aggregate freshness: missing/invalid/future/stale => unknown
    if not _finite_num(collected) or float(collected) > cur + 60.0 or cur - float(collected) > DEFAULT_TTL_SEC:
        return {"pool": canonical, "cooled": False, "known": False, "source": "snapshot_stale", "reason": "snapshot stale or missing collected_at"}
    for ck in cand_keys:
        rec = pools.get(ck)
        if not isinstance(rec, dict):
            # also try case-insensitive key match
            rec = None
            for pk, pv in pools.items():
                if str(pk).strip().lower() == ck and isinstance(pv, dict):
                    rec = pv
                    break
        if not isinstance(rec, dict):
            continue
        fetched = rec.get("fetched_at", rec.get("fetchedAt"))
        # Require a valid, fresh per-pool timestamp so an undated record carried
        # forward inside a fresh aggregate snapshot never triggers focus relaxation.
        if fetched is None or not _finite_num(fetched) or float(fetched) > cur + 60.0 or cur - float(fetched) > DEFAULT_TTL_SEC:
            continue
        # data fetched before an elapsed reset is stale for this pool
        for rk in ("weekly_resets_at", "window_5h_resets_at", "reset_at", "resets_at"):
            rv = rec.get(rk)
            if _finite_num(rv) and float(rv) <= cur and float(fetched) < float(rv):
                fetched = None
                break
        if fetched is None:
            continue
        # A record fetched before an elapsed raw override cooldown (on this pool or any
        # confirmed shared-account peer) is a stale pre-cooldown snapshot, and
        # recovery_unconfirmed marks evaluate_all's synthetic COOLDOWN: neither is
        # positive exhaustion. Only a still-active cooldown deadline counts.
        unconfirmed = rec.get("recovery_unconfirmed") is True
        if not unconfirmed and max_group_elapsed_ocd is not None and float(fetched) < max_group_elapsed_ocd:
            unconfirmed = True
        if unconfirmed:
            cd_u = rec.get("cooldown_until")
            if _finite_num(cd_u) and float(cd_u) > cur:
                return {"pool": canonical, "cooled": True, "known": True, "source": "snapshot", "reason": "cooldown_until active"}
            if not result.get("known"):
                result = {"pool": canonical, "cooled": False, "known": False, "source": "snapshot_unconfirmed",
                          "reason": "recovery after elapsed cooldown unconfirmed"}
            continue
        if rec.get("exhausted") is True:
            # ignore exhausted if both window resets already elapsed and data predates them
            if not (_reset_elapsed(rec, ("weekly_resets_at",), cur) and _reset_elapsed(rec, ("window_5h_resets_at",), cur)):
                return {"pool": canonical, "cooled": True, "known": True, "source": "snapshot", "reason": "exhausted"}
        if rec.get("state") == "COOLDOWN":
            return {"pool": canonical, "cooled": True, "known": True, "source": "snapshot", "reason": "state COOLDOWN"}
        cd2 = rec.get("cooldown_until")
        if _finite_num(cd2) and float(cd2) > cur:
            return {"pool": canonical, "cooled": True, "known": True, "source": "snapshot", "reason": "cooldown_until active"}
        h5v = rec.get("window_5h_rem_pct")
        if _finite_num(h5v) and float(h5v) <= 2.0 and not _reset_elapsed(rec, ("window_5h_resets_at", "window_5h_reset_at", "reset_at"), cur):
            return {"pool": canonical, "cooled": True, "known": True, "source": "snapshot", "reason": "window_5h_rem_pct <= 2"}
        wkv = rec.get("weekly_rem_pct")
        if _finite_num(wkv) and float(wkv) <= 2.0 and not _reset_elapsed(rec, ("weekly_resets_at", "weekly_reset_at", "reset_at"), cur):
            return {"pool": canonical, "cooled": True, "known": True, "source": "snapshot", "reason": "weekly_rem_pct <= 2"}
        result = {"pool": canonical, "cooled": False, "known": True, "source": "snapshot", "reason": "pool fresh and not exhausted"}
    return result


def all_focus_pools_cooled(allowed_backends: Any, *, now: Optional[float] = None, budget_dir: Optional[str] = None, snap: Optional[Dict[str, Any]] = None, overrides: Optional[Dict[str, Any]] = None) -> bool:
    """True only when allowed is non-empty and EVERY backend is cooled."""
    try:
        lst = [str(a).strip() for a in (allowed_backends or []) if str(a).strip()]
    except Exception:
        return False
    if not lst:
        return False
    cur = time.time() if now is None else float(now)
    return all(pool_cooldown_state(b, now=cur, budget_dir=budget_dir, snap=snap, overrides=overrides).get("cooled") is True for b in lst)


EXTRA_RESET_MAX_SEC = 14 * 86400.0


def _extra_reset_note(note: Any) -> str:
    """Single-line, display-safe announcement attribution (never terminal controls)."""
    return "".join(ch for ch in note if ch.isprintable()).strip()[:80] if isinstance(note, str) else ""


def _clean_extra_reset(entry: Dict[str, Any], cur: float) -> None:
    """Discard expired/invalid announcements and orphan notes without touching manual fields."""
    at = entry.get("extra_reset_at")
    if not _finite_num(at) or not cur < float(at) <= cur + EXTRA_RESET_MAX_SEC:
        entry.pop("extra_reset_at", None)
        entry.pop("extra_reset_note", None)
    else:
        entry["extra_reset_at"] = float(at)
        entry["extra_reset_note"] = _extra_reset_note(entry.get("extra_reset_note"))


def load_overrides(now: Optional[float] = None, budget_dir: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    cur = time.time() if now is None else now
    raw = _load_raw_overrides(budget_dir)
    if not isinstance(raw, dict):
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    for k, v in raw.items():
        if not isinstance(v, dict):
            continue
        entry = dict(v)
        _clean_extra_reset(entry, cur)
        cd = entry.get("cooldown_until")
        if isinstance(cd, (int, float)) and cd <= cur:
            entry.pop("cooldown_until", None)
        if entry:
            out[k] = entry
    return out


OVERRIDE_COOLDOWN_PRUNE_SEC = 86400.0


def _pool_confirmed_fetched_at(snap: Any, pool_name: str) -> Optional[float]:
    """Confirmed per-pool fetched_at, never aggregate time or stale carried data."""
    if not isinstance(snap, dict) or not isinstance(snap.get("pools"), dict):
        return None
    canon = _canonical_pool_name(pool_name)
    for pk, rec in snap["pools"].items():
        if isinstance(rec, dict) and _canonical_pool_name(pk) == canon:
            # A partial update can advance fetched_at without observing the
            # exhausted window; that is not evidence for pruning its cooldown.
            if rec.get("stale_at_fetch") is True or rec.get("recovery_unconfirmed") is True:
                return None
            ts = _pool_fetched_ts(rec, None)
            return ts if ts > 0 else None
    return None


def _load_overrides_for_write(cur: float, budget_dir: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """Raw overrides.json for a read-modify-write (call inside _overrides_lock).

    An elapsed cooldown_until is pruned ONLY when snapshot.json already confirms the pool
    with fetched_at >= cooldown_until, or it is older than 24h. Unconfirmed elapsed
    cooldowns stay so pool_refresh_pending keeps the pool conservative until refresh.
    """
    raw = _load_raw_overrides_for_write(budget_dir)
    snap = _load_json_safe(os.path.join(_budget_dir(budget_dir), "snapshot.json"), None)
    out: Dict[str, Dict[str, Any]] = {}
    for k, v in raw.items():
        if not isinstance(v, dict):
            continue
        entry = dict(v)
        _clean_extra_reset(entry, cur)
        cd = entry.get("cooldown_until")
        if _finite_num(cd) and float(cd) <= cur:
            confirmed = _pool_confirmed_fetched_at(snap, k)
            if cur - float(cd) > OVERRIDE_COOLDOWN_PRUNE_SEC or (confirmed is not None and confirmed >= float(cd)):
                entry.pop("cooldown_until", None)
        if entry:
            out[k] = entry
    return out


def apply_overrides(
    pools: Dict[str, Dict[str, Any]], overrides: Dict[str, Dict[str, Any]], now: Optional[float] = None,
) -> Dict[str, Dict[str, Any]]:
    cur = time.time() if now is None else now
    merged: Dict[str, Dict[str, Any]] = {k: dict(v) for k, v in pools.items()}
    for pk, ov in overrides.items():
        rec = dict(merged.get(pk) or {"pool": pk, "source": "manual", "conf": "med"})
        announcement = dict(ov)
        _clean_extra_reset(announcement, cur)
        if "extra_reset_at" in announcement:
            rec["extra_reset_at"] = announcement["extra_reset_at"]
            rec["extra_reset_note"] = announcement["extra_reset_note"]
        if ov.get("weekly_rem_pct") is not None:
            rec["weekly_rem_pct"] = float(ov["weekly_rem_pct"])
            rec["conf"] = "high"
            rec["source"] = "manual"
            wk_reset = rec.get("weekly_resets_at")
            if ov.get("weekly_resets_at") is None and isinstance(wk_reset, (int, float)) and wk_reset <= cur:
                rec["weekly_resets_at"] = None
        if ov.get("window_5h_rem_pct") is not None:
            rec["window_5h_rem_pct"] = float(ov["window_5h_rem_pct"])
            rec["window_5h_resets_at"] = None
        if ov.get("weekly_resets_at") is not None:
            rec["weekly_resets_at"] = float(ov["weekly_resets_at"])
        if ov.get("cooldown_until") is not None:
            rec["cooldown_until"] = float(ov["cooldown_until"])
        merged[pk] = rec
    return merged


# ---------------------------------------------------------------------------
# Continuous weekly / five-hour pacing (pure policy math, shared with agent-routing.py)
# ---------------------------------------------------------------------------

CONSERVE_LAMBDA = 2.6
HARD_FLOOR_PCT = 2.0  # at or below this effective balance a window is binding: ineligible
NO_BURN_FLOOR_PCT = 4.0  # below this weekly balance no burn discount ever applies
EXPIRING_LAMBDA_MAX = 0.75
WEEKLY_WINDOW_HOURS = 168.0
MONTHLY_WINDOW_HOURS = 720.0


def _pool_window_hours(rec: Any) -> float:
    wh = rec.get("weekly_window_hours") if isinstance(rec, dict) else None
    if _finite_num(wh) and float(wh) > 0:
        return float(wh)
    return WEEKLY_WINDOW_HOURS


def weekly_pacing(eff_wk_rem: Any, wk_h: Any, *, fresh: bool = True, deficit_relief: bool = False,
                  window_hours: float = WEEKLY_WINDOW_HOURS) -> Dict[str, Any]:
    """Coupled bidirectional weekly curve: (effective remaining %, hours to reset) -> economic lambda.

    status: known | low_confidence | unknown_reset | stale_reset | unverified. Only `known`
    telemetry may earn a discount. deficit_relief caps the deficit penalty at 1.0 (saved reset
    credit or redundant family accounts) but never waives low-tank conservation.
    """
    rem = float(eff_wk_rem) if _finite_num(eff_wk_rem) else None
    hours = float(wk_h) if _finite_num(wk_h) else None
    win_h = float(window_hours) if _finite_num(window_hours) and float(window_hours) > 0 else WEEKLY_WINDOW_HOURS
    scale = win_h / WEEKLY_WINDOW_HOURS
    h_equiv = hours / scale if hours is not None else None
    margin = 10.0 * (_clamp(h_equiv / 48.0, 0.0, 1.0) if h_equiv is not None else 1.0)
    pace = 100.0 * h_equiv / WEEKLY_WINDOW_HOURS if h_equiv is not None and h_equiv > 0 else None
    net = rem - pace - margin if rem is not None and pace is not None else None
    h_start_equiv: Optional[float] = None
    if rem is None:
        lam, status = 1.0, "unverified"
    elif hours is None:
        status = "unknown_reset"
        lam = 1.0 + 1.6 * _clamp((30.0 - rem) / 30.0, 0.0, 1.0)
        if rem <= 12.0:
            lam = max(CONSERVE_LAMBDA, lam)
    elif hours <= 0:
        # An elapsed timestamp proves neither the old balance nor a replenished one.
        lam, status = 1.0, "stale_reset"
    else:
        status = "known" if fresh else "low_confidence"
        if rem >= pace:
            s = _clamp(net / min(40.0, max(rem, 1e-6)), 0.0, 1.0) if net > 0 else 0.0
            h_start_equiv = 72.0 + 24.0 * s
            x = _clamp(1.0 - h_equiv / h_start_equiv, 0.0, 1.0)
            tau = _clamp((rem - 2.0) / 3.0, 0.0, 1.0)
            # Early-cycle nudge for being ahead of pace, scaled on the canonical 168h clock.
            early = 0.15 * _clamp((rem - pace) / 25.0, 0.0, 1.0) * _clamp((WEEKLY_WINDOW_HOURS - h_equiv) / 72.0, 0.0, 1.0)
            late = 0.80 * s * (3.0 * x / (1.0 + 2.0 * x))
            lam = 1.0 - (early + late) * tau
            if rem < NO_BURN_FLOOR_PCT or not fresh:
                lam = max(1.0, lam)
        else:
            # Burst grace shrinks from 28pp early in the cycle to 10pp in the final 48h-equivalent.
            grace = (10.0 + 18.0 * _clamp((h_equiv - 48.0) / 96.0, 0.0, 1.0)) * _clamp((rem - 12.0) / 38.0, 0.0, 1.0)
            lam = 1.0 + 1.6 * _clamp((pace - rem - grace) / 25.0, 0.0, 1.0)
            if deficit_relief:
                lam = min(lam, 1.0)
        w = _clamp((15.0 - rem) / 3.0, 0.0, 1.0) * _clamp(1.0 - net / 3.0, 0.0, 1.0)
        lam += w * (CONSERVE_LAMBDA - lam)
    h_start_hours = h_start_equiv * scale if h_start_equiv is not None else None
    if hours is not None and hours > 0 and lam <= EXPIRING_LAMBDA_MAX and rem is not None and rem >= NO_BURN_FLOOR_PCT:
        opportunity = "EXPIRING_SURPLUS"
    else:
        opportunity = "DEFICIT" if lam > 1.0 else "NORMAL"
    return {"lambda_wk": lam, "weekly_status": status, "weekly_opportunity": opportunity,
            "weekly_pace_pct": pace, "weekly_margin_pct": margin, "linear_net_surplus_pct": net,
            "h_start_hours": h_start_hours}


def five_hour_blend(has_window: bool, eff_rem5: Any) -> Tuple[float, str]:
    """(b, guard). A window with missing telemetry is UNVERIFIED, never 'no window'."""
    if not has_window:
        return 0.0, "NONE"
    if not _finite_num(eff_rem5):
        return 0.0, "UNVERIFIED"
    b = _clamp((50.0 - float(eff_rem5)) / 30.0, 0.0, 1.0)
    return b, "CONSERVE" if b >= 1.0 else "BURST_GUARDED" if b > 0.0 else "CLEAR"


def blend_pool_lambda(lambda_wk: float, b: float, guard: str = "") -> float:
    """Linear five-hour blend; only an unverified window (not rem5 < 50%) forbids a discount."""
    lam = lambda_wk + b * (CONSERVE_LAMBDA - lambda_wk)
    return max(1.0, lam) if guard == "UNVERIFIED" else lam


def reset_bucket(pool_lambda: float, b: float, wk_h: Optional[float], eff_wk_rem: Optional[float], *,
                 window_hours: float = WEEKLY_WINDOW_HOURS) -> float:
    """Canonical reset-urgency bucket (lower resets sooner), shared by ranking and display."""
    win_h = float(window_hours) if _finite_num(window_hours) and float(window_hours) > 0 else WEEKLY_WINDOW_HOURS
    if pool_lambda > 1.0 or b > 0.0 or (
            wk_h is not None and eff_wk_rem is not None and eff_wk_rem < 100.0 * wk_h / win_h):
        return 7.0
    if wk_h is None or wk_h <= 0:  # an elapsed reset is unknown, never "most urgent"
        return 3.5
    # Divide-and-conquer 7-day coarse parent tiers beyond 1 week avoid day-level churn.
    if wk_h > 168.0:
        if wk_h <= 336.0:
            return 6.6
        if wk_h <= 504.0:
            return 6.7
        return 6.8
    if wk_h >= 160.0:
        return 6.5
    return float(min(6, int(wk_h // 24.0)))


# ---------------------------------------------------------------------------
# Canonical billing identity & cross-process shared-pool reservations
# ---------------------------------------------------------------------------

RESERVATION_TELEMETRY_LAG_SEC = 600.0
RESERVATION_ORPHAN_GRACE_SEC = 120
RESERVATION_ORPHAN_MAX_SEC = 1800
RESERVATION_RELEASED_KEEP_SEC = 3600.0
MAX_UNKNOWN_USAGE_JOBS = 2


def _billing_parents(pools: Dict[str, Any]) -> Tuple[Dict[str, str], Dict[str, str]]:
    """child -> primary edges from `primary` / `shared_account_with` / `shared_aliases`, plus per-pool errors."""
    parents: Dict[str, str] = {}
    errors: Dict[str, str] = {}

    def link(child: str, parent: str) -> None:
        if parents.setdefault(child, parent) != parent:
            errors[child] = f"conflicting billing primaries for pool '{child}': '{parents[child]}' and '{parent}'"

    for key, rec in pools.items():
        if not isinstance(rec, dict):
            continue
        name = _canonical_pool_name(key)
        for field in ("shared_account_with", "primary"):
            ref = rec.get(field)
            if ref in (None, "", False, True):
                continue
            if not isinstance(ref, str) or not ref.strip():
                errors[name] = f"invalid {field} for pool '{name}': {ref!r}"
            elif field == "shared_account_with" or _canonical_pool_name(ref) != name:
                link(name, _canonical_pool_name(ref))
    explicit = dict(parents)
    for key, rec in pools.items():
        aliases = rec.get("shared_aliases") if isinstance(rec, dict) else None
        for alias in aliases if isinstance(aliases, (list, tuple)) else []:
            child, name = _canonical_pool_name(alias), _canonical_pool_name(key)
            if not child:
                continue
            declared = explicit.get(child)
            if declared is None:
                link(child, name)
            elif name not in (declared, explicit.get(declared)):
                errors[child] = f"conflicting billing primaries for pool '{child}': '{declared}' and '{name}'"
    return parents, errors


def resolve_canonical_pool(pool: Any, pools: Dict[str, Any]) -> str:
    """Canonical billing pool id; cyclic, conflicting or dangling identity links raise ValueError."""
    return _walk_billing_identity(_canonical_pool_name(pool), pools, *_billing_parents(pools))


def _walk_billing_identity(name: str, pools: Dict[str, Any], parents: Dict[str, str], errors: Dict[str, str]) -> str:
    known = {_canonical_pool_name(key) for key in pools}
    chain = [name]
    while True:
        if chain[-1] in errors:
            raise ValueError(errors[chain[-1]])
        parent = parents.get(chain[-1])
        if parent is None:
            return chain[-1]
        if parent in chain:
            raise ValueError("cyclic billing identity: " + " -> ".join(chain + [parent]))
        if parent not in known:
            raise ValueError(f"pool '{chain[-1]}' references unknown billing primary '{parent}'")
        chain.append(parent)


def canonical_billing_map(pools: Dict[str, Any]) -> Tuple[Dict[str, str], Dict[str, str]]:
    """Read-only (canonical ids, errors). An invalid link group still shares ONE id: display degrades, never splits."""
    parents, errors = _billing_parents(pools)
    out: Dict[str, str] = {}
    problems: Dict[str, str] = {}
    for key in pools:
        name = _canonical_pool_name(key)
        try:
            out[name] = _walk_billing_identity(name, pools, parents, errors)
        except ValueError as exc:
            problems[name] = str(exc)
            seen, cursor = [name], name
            while parents.get(cursor) and parents[cursor] not in seen:
                cursor = parents[cursor]
                seen.append(cursor)
            # Everything that enters a cycle converges on the same smallest cycle member.
            loop = seen[seen.index(parents[cursor]):] if parents.get(cursor) in seen else [cursor]
            out[name] = min(loop)
    return out, problems


def _reservations_path(budget_dir: Optional[str] = None) -> str:
    return os.path.join(_budget_dir(budget_dir), "reservations.json")


_RESERVATION_LOCK_STATE = threading.local()


@contextmanager
def _reservations_lock(budget_dir: Optional[str] = None):
    """Reentrant within this thread, serialized across threads and processes."""
    path = os.path.realpath(os.path.join(_budget_dir(budget_dir), ".reservations.lock"))
    held = getattr(_RESERVATION_LOCK_STATE, "held", set())
    if path in held:
        yield
        return
    with _exclusive_flock(path):
        _RESERVATION_LOCK_STATE.held = held | {path}
        try:
            yield
        finally:
            _RESERVATION_LOCK_STATE.held = held


@contextmanager
def reservation_transaction(*, budget_dir: Optional[str] = None, now: Optional[float] = None):
    """Reconcile and expose fresh effective balances before routing, through admission."""
    with _reservations_lock(budget_dir):
        cur = time.time() if now is None else float(now)
        rows = _load_reservations_for_write(budget_dir)
        snap = _load_json_safe(os.path.join(_budget_dir(budget_dir), "snapshot.json"), {})
        _reconcile_reservations(rows, snap.get("pools") or {}, snap.get("collected_at"), cur)
        _save_reservations(rows, budget_dir)
        yield


def load_reservations(budget_dir: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """Lock-free read-only view (writes are atomic replaces); unreadable state reads as empty."""
    raw = _load_json_safe(_reservations_path(budget_dir), {})
    rows = raw.get("reservations") if isinstance(raw, dict) else None
    return {k: v for k, v in rows.items() if isinstance(v, dict)} if isinstance(rows, dict) else {}


def _load_reservations_for_write(budget_dir: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """Fail closed: a corrupt store must never be mistaken for zero outstanding reservations."""
    path = _reservations_path(budget_dir)
    try:
        with open(path, "r", encoding="utf-8") as stream:
            raw = json.load(stream)
    except FileNotFoundError:
        return {}
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"invalid reservation store: {path}") from exc
    rows = raw.get("reservations") if isinstance(raw, dict) else None
    if not isinstance(rows, dict) or not all(isinstance(v, dict) for v in rows.values()):
        raise ValueError(f"invalid reservation store: {path}")
    return rows


def _save_reservations(rows: Dict[str, Dict[str, Any]], budget_dir: Optional[str] = None) -> None:
    _atomic_write_json(_reservations_path(budget_dir), {"version": 1, "reservations": rows})


def _process_identity(pid: Any) -> Tuple[str, Optional[str]]:
    """('live'|'dead'|'unknown', start token). The token distinguishes a reused PID from the original."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 1 or not _pid_alive(pid):
        return "dead", None
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="utf-8", errors="replace") as stream:
            fields = stream.read().rpartition(")")[2].split()
        return ("dead", None) if fields[0] == "Z" else ("live", "proc:" + fields[19])
    except (OSError, IndexError):
        pass
    try:
        # Pin locale and timezone: lstart is rendered text and must compare equal across callers.
        res = subprocess.run(["ps", "-o", "stat=,lstart=", "-p", str(pid)], capture_output=True, text=True,
                             timeout=5, env=dict(os.environ, LC_ALL="C", TZ="UTC"))
    except (OSError, subprocess.SubprocessError):
        return "unknown", None
    parts = res.stdout.split()
    if len(parts) < 2:
        return ("unknown", None) if _pid_alive(pid) else ("dead", None)
    return ("dead", None) if parts[0].startswith("Z") else ("live", "ps:" + " ".join(parts[1:]))


def _reservation_liveness(rec: Dict[str, Any]) -> str:
    """live if the owner OR the spawned worker is confirmed; dead only when neither can still be running."""
    verdicts = []
    for pid_key, start_key in (("owner_pid", "owner_process_start"), ("worker_pid", "worker_process_start")):
        if rec.get(pid_key) is None:
            continue
        status, token = _process_identity(rec[pid_key])
        recorded = rec.get(start_key)
        if status == "live":
            status = "unknown" if not recorded else "live" if token == recorded else "dead"
        verdicts.append(status)
    return "live" if "live" in verdicts else "unknown" if "unknown" in verdicts else "dead"


def _orphan_ttl_s(hard_timeout_s: Any) -> float:
    base = float(hard_timeout_s) if _finite_num(hard_timeout_s) and float(hard_timeout_s) > 0 else RESERVATION_ORPHAN_MAX_SEC
    return float(min(base + RESERVATION_ORPHAN_GRACE_SEC, RESERVATION_ORPHAN_MAX_SEC))


def _usage_estimate(value: Any) -> Dict[str, Optional[float]]:
    value = value if isinstance(value, dict) else {}
    return {key: float(value[key]) if _finite_num(value.get(key)) and float(value[key]) >= 0 else None
            for key in ("wk_pct", "h5_pct")}


def _pool_telemetry_baseline(canonical: str, canon: Dict[str, str], pools: Dict[str, Any]) -> Dict[str, Any]:
    members = [rec for key, rec in pools.items() if isinstance(rec, dict)
               and canon.get(_canonical_pool_name(key), _canonical_pool_name(key)) == canonical]
    result = {}
    for field, source, reduce in (
        ("baseline_wk_rem", "weekly_rem_pct", min), ("baseline_h5_rem", "window_5h_rem_pct", min),
        ("baseline_wk_reset_at", "weekly_resets_at", max),
        ("baseline_h5_reset_at", "window_5h_resets_at", max),
    ):
        values = [float(rec[source]) for rec in members if _finite_num(rec.get(source))]
        result[field] = reduce(values) if values else None
    return result


def _reservation_release_reason(rec: Dict[str, Any], telemetry_at: Optional[float], cur: float,
                                telemetry: Optional[Dict[str, Any]] = None) -> Optional[str]:
    """Why a reservation no longer holds capacity, or None while it must keep being subtracted."""
    state = rec.get("state")
    if state == "settled_pending_telemetry":
        settled = float(rec["settled_at"]) if _finite_num(rec.get("settled_at")) else 0.0
        if telemetry_at is not None and telemetry_at > settled:
            current = telemetry or {}
            for window in ("wk", "h5"):
                baseline, reported = rec.get(f"baseline_{window}_rem"), current.get(f"baseline_{window}_rem")
                before_reset = rec.get(f"baseline_{window}_reset_at")
                after_reset = current.get(f"baseline_{window}_reset_at")
                if ((_finite_num(baseline) and _finite_num(reported) and reported < baseline)
                        or (_finite_num(before_reset) and _finite_num(after_reset) and after_reset > before_reset)):
                    return "telemetry_reflected"
        return "telemetry_lag_elapsed" if cur - settled > RESERVATION_TELEMETRY_LAG_SEC else None
    if state != "active":
        return "released"
    liveness = _reservation_liveness(rec)
    if liveness == "dead":
        return "owner_dead"
    lease = rec.get("lease_until")
    # A confirmed live worker is never reclaimed by TTL; only an unverifiable one is.
    return "lease_expired" if liveness == "unknown" and not (_finite_num(lease) and float(lease) > cur) else None


def _group_telemetry_at(canonical: str, canon: Dict[str, str], pools: Dict[str, Any], collected_at: Any) -> Optional[float]:
    """Newest telemetry for one billing pool. Its own fetch time wins: an aggregate refresh that
    only advanced OTHER collectors has not observed this pool's completed work."""
    stamps, dated = [], False
    for key, rec in pools.items():
        if isinstance(rec, dict) and canon.get(_canonical_pool_name(key)) == canonical:
            fetched = rec.get("fetched_at", rec.get("fetchedAt"))
            if _finite_num(fetched):
                dated = True
                if not rec.get("stale_carry_forward"):
                    stamps.append(float(fetched))
    if stamps:
        return max(stamps)
    return float(collected_at) if not dated and _finite_num(collected_at) else None


def reservation_usage(rows: Optional[Dict[str, Any]], pools: Dict[str, Any], collected_at: Any,
                      now: float) -> Dict[str, Dict[str, Any]]:
    """Unreflected usage and in-flight counts per canonical pool (pure read; reclaims nothing)."""
    out: Dict[str, Dict[str, Any]] = {}
    canon = canonical_billing_map(pools)[0] if rows else {}
    for rec in (rows or {}).values():
        name = _canonical_pool_name(rec.get("canonical_pool_id"))
        name = canon.get(name, name)
        if _reservation_release_reason(rec, _group_telemetry_at(name, canon, pools, collected_at), now,
                                       _pool_telemetry_baseline(name, canon, pools)):
            continue
        entry = out.setdefault(name, {"wk_pct": 0.0, "h5_pct": 0.0, "in_flight": 0, "unknown_in_flight": 0})
        usage = _usage_estimate(rec.get("settled_window_usage") or rec.get("estimated_window_usage"))
        for key in ("wk_pct", "h5_pct"):
            entry[key] += usage[key] or 0.0
        if rec.get("state") == "active":
            entry["in_flight"] += 1
            entry["unknown_in_flight"] += rec.get("usage_known") is False
    return out


def _reconcile_reservations(rows: Dict[str, Dict[str, Any]], pools: Dict[str, Any], collected_at: Any, cur: float) -> None:
    """Release reflected/orphaned entries, renew confirmed live leases, prune old history (lock held)."""
    canon = canonical_billing_map(pools)[0]
    for rid, rec in list(rows.items()):
        if rec.get("state") == "released":
            released = rec.get("released_at")
            if not _finite_num(released) or cur - float(released) > RESERVATION_RELEASED_KEEP_SEC:
                del rows[rid]
            continue
        name = _canonical_pool_name(rec.get("canonical_pool_id"))
        name = canon.get(name, name)
        reason = _reservation_release_reason(rec, _group_telemetry_at(name, canon, pools, collected_at), cur,
                                             _pool_telemetry_baseline(name, canon, pools))
        if reason:
            rec.update(state="released", released_at=cur, release_reason=reason)
        elif rec["state"] == "active" and _finite_num(rec.get("lease_until")) and rec["lease_until"] <= cur:
            rec["lease_until"] = cur + _orphan_ttl_s(rec.get("hard_timeout_s"))


def acquire_pool_admission(
    pool: str, *, agent_id: str = "", hard_timeout_s: Any = 1200, estimated_usage: Optional[Dict[str, Any]] = None,
    allow_overflow: bool = True, metered: bool = False, owner_pid: Optional[int] = None,
    now: Optional[float] = None, budget_dir: Optional[str] = None,
    recovery_probe: bool = False, probe_agent_id: str = "", probe_role: str = "",
) -> Dict[str, Any]:
    """Atomically admit one job onto a canonical billing pool and persist its reservation.

    The cross-process lock covers read -> reconcile -> evaluate -> write only; it is released
    before this returns, so it is never held while an agent runs. Denials carry a `reason`:
    cooldown | quota_floor | projected_headroom | prefer_other_pool | unknown_usage_capacity.
    metered (pay-as-you-go) pools have no subscription window, so only cooldown applies.
    """
    cur = time.time() if now is None else float(now)
    name = _canonical_pool_name(pool)
    if not name:
        raise ValueError("admission requires a pool")
    usage = _usage_estimate(estimated_usage)
    pid = os.getpid() if owner_pid is None else owner_pid
    start_token = _process_identity(pid)[1]
    with _reservations_lock(budget_dir):
        rows = _load_reservations_for_write(budget_dir)
        snap = _load_json_safe(os.path.join(_budget_dir(budget_dir), "snapshot.json"), {})
        snap = snap if isinstance(snap, dict) else {}
        snap_pools = snap.get("pools") if isinstance(snap.get("pools"), dict) else {}
        _reconcile_reservations(rows, snap_pools, snap.get("collected_at"), cur)
        ev = evaluate_all(snap, overrides=load_overrides(now=cur, budget_dir=budget_dir),
                          raw_overrides=_load_raw_overrides(budget_dir), reservations=rows, now=cur)
        pools = ev["pools"]
        canonical = resolve_canonical_pool(name, pools)
        members = [rec for key, rec in pools.items() if rec.get("canonical_pool_id") == canonical]
        held = reservation_usage(rows, pools, ev["collected_at"], cur).get(canonical) or {}
        in_flight, unknown = int(held.get("in_flight") or 0), int(held.get("unknown_in_flight") or 0)

        balances = {}
        for key, eff_key in (("wk_pct", "weekly_eff_rem_pct"), ("h5_pct", "window_5h_eff_rem_pct")):
            known = [float(rec[eff_key]) for rec in members if _finite_num(rec.get(eff_key))]
            balances[key] = min(known) if known else None
        has_h5 = any(rec.get("five_hour_guard") not in (None, "NONE") for rec in members)
        binding = [key for key in ("wk_pct", "h5_pct") if key == "wk_pct" or has_h5]
        usage_known = all(balances[key] is not None and usage[key] is not None for key in binding)

        reason = detail = ""
        floors = [key for key in binding if balances[key] is not None and balances[key] <= HARD_FLOOR_PCT]
        # A merely unconfirmed recovery is not an active cooldown: blocking an explicit pin on it would
        # also block the dispatch whose preflight refresh confirms it. Routing still ranks it ineligible.
        cooled = next((rec for rec in members if rec.get("state") == "COOLDOWN"
                       and not rec.get("recovery_unconfirmed")), None)
        breached = [key for key in binding if balances[key] is not None and usage[key] is not None
                    and balances[key] - usage[key] <= HARD_FLOOR_PCT]
        probe_busy = recovery_probe and any(
            rec.get("state") == "active" and rec.get("recovery_probe")
            and rec.get("probe_agent_id") == (probe_agent_id or agent_id)
            and rec.get("probe_role") == probe_role for rec in rows.values())
        if probe_busy:
            reason, detail = "recovery_probe_active", "a recovery probe is already leased for this agent and role"
        elif cooled is not None and not floors:
            reason, detail = "cooldown", str(cooled.get("reason") or "")
        elif metered:
            pass
        elif floors:
            reason = "quota_floor"
            detail = ", ".join(f"{key} effective balance {balances[key]:.1f}% <= {HARD_FLOOR_PCT:.0f}%" for key in floors)
        elif breached:
            reason = "projected_headroom"
            detail = ", ".join(f"{key} {balances[key]:.1f}% - {usage[key]:.1f}% reserved breaches the "
                               f"{HARD_FLOOR_PCT:.0f}% floor" for key in breached)
        elif not usage_known and unknown >= MAX_UNKNOWN_USAGE_JOBS:
            reason, detail = "unknown_usage_capacity", f"{unknown} unknown-usage jobs already active"
        elif not usage_known and unknown >= 1 and not allow_overflow:
            reason, detail = "prefer_other_pool", "one unknown-usage job already active"

        result = {"admitted": not reason, "reason": reason, "detail": detail, "reservation_id": None,
                  "canonical_pool_id": canonical, "usage_known": usage_known, "in_flight_pool_count": in_flight,
                  "weekly_eff_rem_pct": balances["wk_pct"], "window_5h_eff_rem_pct": balances["h5_pct"],
                  "guard_state": ("CONSERVE" if any(rec.get("state") == "CONSERVE" for rec in members)
                                  else "BURST_GUARDED" if any(float(rec.get("five_hour_blend") or 0) > 0 for rec in members)
                                  else members[0].get("state", "NORMAL") if members else "NORMAL"),
                  "pool_lambda": max((float(rec.get("pool_lambda") or 1.0) for rec in members), default=1.0)}
        if not reason:
            rid = "rsv_" + secrets.token_hex(8)
            rows[rid] = {
                "reservation_id": rid, "canonical_pool_id": canonical, "pool": name, "agent_id": agent_id,
                "owner_pid": pid, "owner_process_start": start_token, "created_at": cur,
                "lease_until": cur + _orphan_ttl_s(hard_timeout_s), "hard_timeout_s": hard_timeout_s,
                "estimated_window_usage": usage, "usage_known": True if metered else usage_known,
                "state": "active", "settled_at": None,
                "recovery_probe": bool(recovery_probe), "probe_agent_id": probe_agent_id or agent_id,
                "probe_role": probe_role,
            }
            result.update(reservation_id=rid, in_flight_pool_count=in_flight + 1)
        _save_reservations(rows, budget_dir)
    return result


def _update_reservation(reservation_id: str, mutate, budget_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Mutate one ACTIVE reservation under the lock; None when it is no longer active."""
    with _reservations_lock(budget_dir):
        rows = _load_reservations_for_write(budget_dir)
        rec = rows.get(reservation_id)
        if rec is None or rec.get("state") != "active":
            return None
        mutate(rec)
        _save_reservations(rows, budget_dir)
        return dict(rec)


def renew_reservation_lease(reservation_id: str, *, now: Optional[float] = None,
                            budget_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
    cur = time.time() if now is None else float(now)
    return _update_reservation(reservation_id, lambda rec: rec.update(
        lease_until=max(float(rec.get("lease_until") or 0.0), cur + _orphan_ttl_s(rec.get("hard_timeout_s")))), budget_dir)


def attach_reservation_worker(reservation_id: str, pid: int, *, budget_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Bind the spawned worker so capacity stays held if only the launcher dies."""
    token = _process_identity(pid)[1]
    if token is None:
        return None
    return _update_reservation(reservation_id, lambda rec: rec.update(
        worker_pid=pid, worker_process_start=token), budget_dir)


def settle_reservation(reservation_id: str, *, actual_usage: Optional[Dict[str, Any]] = None,
                       now: Optional[float] = None, budget_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Finish a dispatched job but keep subtracting its usage until provider telemetry reflects it."""
    cur = time.time() if now is None else float(now)

    def mutate(rec: Dict[str, Any]) -> None:
        actual, estimate = _usage_estimate(actual_usage), _usage_estimate(rec.get("estimated_window_usage"))
        snap = _load_json_safe(os.path.join(_budget_dir(budget_dir), "snapshot.json"), {})
        pools = snap.get("pools") or {}
        canon = canonical_billing_map(pools)[0]
        rec.update(_pool_telemetry_baseline(rec["canonical_pool_id"], canon, pools))
        rec.update(state="settled_pending_telemetry", settled_at=cur, settled_window_usage={
            key: actual[key] if actual[key] is not None else estimate[key] for key in actual})
    return _update_reservation(reservation_id, mutate, budget_dir)


def release_reservation(reservation_id: str, *, now: Optional[float] = None,
                        budget_dir: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Drop a reservation whose worker never started, so it cannot have consumed quota."""
    cur = time.time() if now is None else float(now)
    return _update_reservation(reservation_id, lambda rec: rec.update(
        state="released", released_at=cur, release_reason="not_dispatched"), budget_dir)


CONSERVE_REASON_5H = "5h window low (<=20% left; short-term throttle to preserve review headroom)"
CONSERVE_REASON_WEEKLY_TIGHT = "tight weekly quota pacing"
CONSERVE_REASON_WEEKLY_NEAR_EMPTY = "weekly quota nearly exhausted (<=5% left)"
CONSERVE_REASON_WEEKLY_CRIT = "low weekly quota (<=12% left)"
CONSERVE_REASON_BOTH = "low 5h headroom and tight weekly pacing"


def classify_pool(
    rec: Dict[str, Any], now: Optional[float] = None, *, shared_h5_rem: Optional[float] = None,
    reserved: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Deterministic 4-state classifier: COOLDOWN | CONSERVE | EXPIRING_SURPLUS | NORMAL.

    State is a summary for existing consumers; weekly_opportunity, five_hour_guard and pool_lambda
    are reported independently so a guard never hides the underlying opportunity. `reserved` holds
    in-flight/unreflected usage: every decision uses effective balances, *_rem_pct stay as reported.
    """
    cur = time.time() if now is None else now
    rec = dict(rec)
    _clean_extra_reset(rec, cur)
    extra_reset_at = rec.get("extra_reset_at")
    extra_hours_left = (extra_reset_at - cur) / 3600.0 if extra_reset_at is not None else None
    has_announced_reset = extra_hours_left is not None and extra_hours_left <= CREDIT_EXPIRING_WINDOW_HOURS
    announced_reset = False
    wk_rem = rec.get("weekly_rem_pct")
    h5_rem = rec.get("window_5h_rem_pct")
    wk_reset = rec.get("weekly_resets_at")
    h5_reset = rec.get("window_5h_resets_at")
    wk_expired = isinstance(wk_reset, (int, float)) and wk_reset <= cur
    h5_expired = isinstance(h5_reset, (int, float)) and h5_reset <= cur
    eff_wk_rem = None if wk_expired else wk_rem
    eff_h5_rem = None if h5_expired else h5_rem
    if shared_h5_rem is not None:
        eff_h5_rem = min(eff_h5_rem, shared_h5_rem) if _finite_num(eff_h5_rem) else shared_h5_rem
    reserved = reserved or {}
    if _finite_num(eff_wk_rem):
        eff_wk_rem = max(0.0, float(eff_wk_rem) - float(reserved.get("wk_pct") or 0.0))
    if _finite_num(eff_h5_rem):
        eff_h5_rem = max(0.0, float(eff_h5_rem) - float(reserved.get("h5_pct") or 0.0))
    conf = str(rec.get("conf") or "low").lower()
    exhausted = bool(rec.get("exhausted"))
    cd_until = rec.get("cooldown_until")

    wk_hours_left: Optional[float] = None
    if isinstance(wk_reset, (int, float)):
        wk_hours_left = max(0.0, (wk_reset - cur) / 3600.0)

    h5_hours_left: Optional[float] = None
    if isinstance(h5_reset, (int, float)):
        h5_hours_left = max(0.0, (h5_reset - cur) / 3600.0)

    raw_rc_count = rec.get("reset_credits_count")
    rc_count = raw_rc_count if isinstance(raw_rc_count, int) and not isinstance(raw_rc_count, bool) and raw_rc_count > 0 else 0
    rc_soonest = rec.get("reset_credits_soonest")
    rc_hours_left: Optional[float] = None
    if isinstance(rc_soonest, (int, float)) and not isinstance(rc_soonest, bool) and rc_soonest > cur:
        rc_hours_left = max(0.0, (rc_soonest - cur) / 3600.0)
    has_expiring_credit = (
        rc_count > 0
        and rc_hours_left is not None
        and rc_hours_left <= CREDIT_EXPIRING_WINDOW_HOURS
    )

    win_h = _pool_window_hours(rec)
    net_surplus: Optional[float] = None
    if _finite_num(eff_wk_rem) and wk_hours_left is not None:
        used_pct = _clamp(100.0 - float(eff_wk_rem), 0.0, 100.0)
        elapsed_frac = _clamp((win_h - wk_hours_left) / win_h, 0.15, 0.98)
        rem_frac = _clamp(wk_hours_left / win_h, 0.0, 1.0)
        projected_use = min((used_pct / elapsed_frac) * rem_frac, 100.0)
        net_surplus = round(float(eff_wk_rem) - projected_use - 10.0, 1)

    rc_expired = (
        isinstance(rc_soonest, (int, float)) and not isinstance(rc_soonest, bool)
        and rc_soonest <= cur
    )
    rc_cushion = rc_count >= 1 and not rc_expired

    pace_hours = (wk_reset - cur) / 3600.0 if _finite_num(wk_reset) else None
    pacing = weekly_pacing(eff_wk_rem, pace_hours, fresh=conf in ("high", "med"), deficit_relief=rc_cushion,
                           window_hours=win_h)
    lambda_wk = pacing["lambda_wk"]
    # A rolled-over window is replenished; a live window without a reading stays unverified.
    has_h5 = (_finite_num(h5_rem) or _finite_num(h5_reset) or shared_h5_rem is not None
              or rec.get("window_5h_status") == "awaiting_update")
    h5_blend, h5_guard = five_hour_blend(has_h5, 100.0 if h5_expired and eff_h5_rem is None else eff_h5_rem)
    pool_lambda = blend_pool_lambda(lambda_wk, h5_blend, h5_guard)
    low_h5 = h5_blend >= 1.0
    h5_partial = 0.0 < h5_blend < 1.0
    weekly_conserve = lambda_wk >= CONSERVE_LAMBDA - 1e-9
    near_empty_weekly = weekly_conserve and eff_wk_rem <= 5.0
    low_weekly = weekly_conserve and 5.0 < eff_wk_rem <= 12.0
    crit_weekly = near_empty_weekly or low_weekly
    credit_cushioned = rc_cushion and not weekly_conserve and weekly_pacing(
        eff_wk_rem, pace_hours, window_hours=win_h)["lambda_wk"] >= CONSERVE_LAMBDA - 1e-9
    burnable = eff_wk_rem is None or eff_wk_rem >= NO_BURN_FLOOR_PCT

    state = "NORMAL"
    reason = "within normal budget"
    burst_guarded = False
    weekly_pacing_only = False

    if (
        exhausted
        or (isinstance(cd_until, (int, float)) and cd_until > cur)
        or (isinstance(eff_h5_rem, (int, float)) and eff_h5_rem <= HARD_FLOOR_PCT)
        or (isinstance(eff_wk_rem, (int, float)) and eff_wk_rem <= HARD_FLOOR_PCT)
    ):
        state = "COOLDOWN"
        reason = "quota exhausted or reactive cooldown"
    elif has_expiring_credit and burnable:
        # Saved weekly reset credit expiring soon supersedes weekly pacing CONSERVE:
        # remaining weekly quota should be burned before triggering the expiring reset.
        exp_s = fmt_duration_compact(rc_hours_left * 3600)
        if low_h5:
            state = "CONSERVE"
            reason = f"low 5h headroom ({eff_h5_rem:.0f}% left; +{rc_count} reset expires in {exp_s})"
        elif h5_partial:
            burst_guarded = True
            reason = f"+{rc_count} reset credit(s) expiring in {exp_s}, paused by 5h <50% burst guard ({eff_h5_rem:.0f}% left)"
        elif h5_guard == "UNVERIFIED":
            reason = f"+{rc_count} reset credit(s) expiring in {exp_s}, paused: 5h window unverified"
        else:
            state = "EXPIRING_SURPLUS"
            reason = f"+{rc_count} reset credit(s) expiring in {exp_s} (burn before reset)"
    elif has_announced_reset and burnable:
        # An external reset has the same burn priority as a saved credit, not its UI identity.
        exp_s = fmt_duration_compact(extra_hours_left * 3600)
        if low_h5:
            state = "CONSERVE"
            reason = f"low 5h headroom (announced reset in {exp_s})"
        elif h5_partial:
            burst_guarded = True
            reason = f"announced reset in {exp_s}, paused by 5h <50% burst guard ({eff_h5_rem:.0f}% left)"
        elif h5_guard == "UNVERIFIED":
            reason = f"announced reset in {exp_s}, paused: 5h window unverified"
        else:
            state = "EXPIRING_SURPLUS"
            note = rec.get("extra_reset_note")
            reason = f"announced reset in {exp_s} ({note})" if note else f"announced reset in {exp_s} (burn before reset)"
            announced_reset = True
    elif low_h5:
        state = "CONSERVE"
        reason = "low 5h headroom or tight weekly pacing"
        weekly_pacing_only = False
    elif pacing["weekly_opportunity"] == "EXPIRING_SURPLUS":
        exp_s = fmt_duration_compact(wk_hours_left * 3600)
        if h5_partial:
            burst_guarded = True
            reason = f"resetting in {exp_s}, paused by 5h <50% burst guard ({eff_h5_rem:.0f}% left)"
        elif h5_guard == "UNVERIFIED":
            reason = f"resetting in {exp_s}, paused: 5h window unverified"
        else:
            state = "EXPIRING_SURPLUS"
            reason = f"net surplus {pacing['linear_net_surplus_pct']:.0f}% resetting in {exp_s} (burn first)"
    elif weekly_conserve:
        state = "CONSERVE"
        reason = "low 5h headroom or tight weekly pacing"
        weekly_pacing_only = not crit_weekly

    if state == "NORMAL" and reason == "within normal budget" and credit_cushioned:
        reason = f"within normal budget (+{rc_count} reset credit cushion)"
    if state == "NORMAL" and wk_expired:
        reason = "weekly window elapsed; refresh pending"

    conserve_scope: Optional[str] = None
    if state == "CONSERVE":
        if low_h5 and weekly_conserve:
            conserve_scope = "both"
            reason = CONSERVE_REASON_BOTH
        elif low_h5:
            conserve_scope = "5h"
            reason = CONSERVE_REASON_5H
        else:
            conserve_scope = "weekly"
            if near_empty_weekly:
                reason = CONSERVE_REASON_WEEKLY_NEAR_EMPTY
            elif low_weekly:
                reason = CONSERVE_REASON_WEEKLY_CRIT
            else:
                reason = CONSERVE_REASON_WEEKLY_TIGHT
        weekly_pacing_only = conserve_scope == "weekly" and not crit_weekly

    if state == "COOLDOWN" and isinstance(eff_wk_rem, (int, float)) and eff_wk_rem <= HARD_FLOOR_PCT:
        weekly_reserve_tier: Optional[str] = "exhausted"
    elif near_empty_weekly and state != "EXPIRING_SURPLUS":
        weekly_reserve_tier = "near_empty"
    elif low_weekly and state != "EXPIRING_SURPLUS":
        weekly_reserve_tier = "low"
    elif (not wk_expired and isinstance(eff_wk_rem, (int, float))
          and eff_wk_rem <= 25.0 and state == "NORMAL" and not burst_guarded):
        weekly_reserve_tier = "tight"
    elif not wk_expired and isinstance(eff_wk_rem, (int, float)):
        weekly_reserve_tier = "healthy"
    else:
        weekly_reserve_tier = None

    if (
        state == "NORMAL" and not burst_guarded and not wk_expired
        and conf in ("high", "med")
        and weekly_reserve_tier not in ("tight", "low", "near_empty", "exhausted")
        and wk_hours_left is not None and wk_hours_left <= 48.0
        and net_surplus is not None and net_surplus >= -5.0
        and not h5_partial
    ):
        # Informational only: never change state, routing priority, or scoring.
        weekly_reserve_tier = "tail_headroom"
        reason = f"tail headroom (~{max(0.0, net_surplus + 10.0):.0f}% left at reset in {fmt_duration_compact(wk_hours_left * 3600)})"

    enriched = dict(rec)
    enriched["weekly_window_hours"] = win_h
    enriched["quota_period"] = str(rec.get("quota_period") or "weekly")
    enriched["extra_reset_at"] = extra_reset_at
    enriched["extra_reset_note"] = rec.get("extra_reset_note", "")
    enriched["extra_reset_hours_left"] = round(extra_hours_left, 2) if extra_hours_left is not None else None
    enriched["announced_reset"] = announced_reset
    enriched["weekly_expired"] = wk_expired
    enriched["window_5h_expired"] = h5_expired
    enriched["window_5h_status"] = (
        "awaiting_update"
        if enriched.get("window_5h_rem_pct") is None and rec.get("window_5h_status") == "awaiting_update"
        else ""
    )
    enriched["state"] = state
    enriched["reason"] = reason
    enriched["burst_guarded"] = burst_guarded
    enriched["conserve_scope"] = conserve_scope
    enriched["weekly_reserve_tier"] = weekly_reserve_tier
    enriched["weekly_pacing_only"] = weekly_pacing_only
    enriched["expiring_credit"] = has_expiring_credit
    enriched["credit_hours_left"] = round(rc_hours_left, 2) if rc_hours_left is not None else None
    enriched["weekly_hours_left"] = round(wk_hours_left, 2) if wk_hours_left is not None else None
    enriched["window_5h_hours_left"] = round(h5_hours_left, 2) if h5_hours_left is not None else None
    enriched["net_surplus_pct"] = net_surplus
    linear_net = pacing["linear_net_surplus_pct"]
    enriched.update(
        linear_net_surplus_pct=round(linear_net, 2) if linear_net is not None else None,
        weekly_eff_rem_pct=eff_wk_rem, window_5h_eff_rem_pct=eff_h5_rem,
        weekly_status=pacing["weekly_status"], weekly_opportunity=pacing["weekly_opportunity"],
        five_hour_guard=h5_guard, five_hour_blend=round(h5_blend, 6),
        lambda_wk=round(lambda_wk, 6), pool_lambda=round(pool_lambda, 6), h_start_hours=pacing["h_start_hours"],
        reset_bucket=reset_bucket(pool_lambda, h5_blend, pace_hours, eff_wk_rem, window_hours=win_h),
        reserved_wk_pct=float(reserved.get("wk_pct") or 0.0), reserved_h5_pct=float(reserved.get("h5_pct") or 0.0),
        in_flight_pool_count=int(reserved.get("in_flight") or 0),
    )
    return enriched


def _normalize_gate_rule(gate_pool_or_rule: Any) -> Optional[Dict[str, Any]]:
    """Normalize legacy focus tuples and new only/exclude rule dictionaries."""
    if gate_pool_or_rule is None:
        return None
    scope: Any = "global"
    agents: Any = None
    raw_exp: Any = None
    mode: Any = "only"
    if isinstance(gate_pool_or_rule, dict):
        scope = gate_pool_or_rule.get("scope", "global")
        agents = gate_pool_or_rule.get("agents")
        raw_exp = gate_pool_or_rule.get("expires_at")
        mode = gate_pool_or_rule.get("mode", "only")
    elif isinstance(gate_pool_or_rule, (tuple, list)) and len(gate_pool_or_rule) in (3, 4):
        scope, agents, raw_exp = gate_pool_or_rule[:3]
        if len(gate_pool_or_rule) == 4:
            mode = gate_pool_or_rule[3]
    else:
        return None
    if not isinstance(agents, (list, tuple)):
        return None
    normalized_agents = list(dict.fromkeys(
        str(agent).strip().lower() for agent in agents if str(agent).strip()
    ))
    if not normalized_agents:
        return None
    if raw_exp is not None and not _finite_num(raw_exp):
        return None
    return {
        "scope": str(scope or "global"),
        "mode": "exclude" if mode == "exclude" else "only",
        "agents": normalized_agents,
        "expires_at": float(raw_exp) if raw_exp is not None else None,
    }


def _gate_rule_active_at(gate_pool_or_rule: Any, cur: float) -> Optional[Dict[str, Any]]:
    """Normalized rule, or None when it is absent, malformed, or already expired at `cur`."""
    rule = _normalize_gate_rule(gate_pool_or_rule)
    if rule is None:
        return None
    exp = rule.get("expires_at")
    if exp is not None and (not _finite_num(exp) or float(exp) <= float(cur)):
        return None
    return rule


def _gate_rule_from_cfg(cfg: Any, conv_id: Optional[str] = None, now: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """Mode-preserving rule read straight from gate config (session scope wins).

    Used when a gate module lacks active_gate_rule so a deny list is never
    collapsed into the legacy allowlist 3-tuple.
    """
    if not isinstance(cfg, dict):
        return None
    cur = time.time() if now is None else float(now)

    def _entry_rule(entry: Any, scope: str) -> Optional[Dict[str, Any]]:
        if not isinstance(entry, dict) or not isinstance(entry.get("agents"), list) or not entry["agents"]:
            return None
        return _gate_rule_active_at({"scope": scope, "mode": entry.get("mode", "only"),
                                     "agents": entry["agents"], "expires_at": entry.get("expires_at")}, cur)

    so = cfg.get("session_only")
    if conv_id and isinstance(so, dict):
        rule = _entry_rule(so.get(str(conv_id)), "session")
        if rule is not None:
            return rule
    return _entry_rule(cfg.get("only_agents"), "global")


def _load_agents_and_gate(conv_id: Optional[str] = None) -> Tuple[Dict[str, Any], Any]:
    reg_mod = _load_sibling_module("agent-registry.py", "agy_agent_registry_mod")
    reg_data: Dict[str, Any] = {"agents": {}, "roster_order": []}
    if reg_mod is not None:
        try:
            reg_path = _config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True)
            reg_data = reg_mod.load_registry(reg_path)
        except Exception:
            pass

    gate_rule = None
    gate_mod = _load_sibling_module("fleet-gate.py", "agy_fleet_gate_mod")
    if gate_mod is None:
        gate_mod = _load_sibling_module("english-gate.py", "agy_english_gate_mod")
    if gate_mod is not None:
        try:
            cfg = gate_mod.load_config()
            active_rule = getattr(gate_mod, "active_gate_rule", None)
            if callable(active_rule):
                gate_rule = active_rule(cfg, conv_id=conv_id)
            else:
                gate_rule = _gate_rule_from_cfg(cfg, conv_id=conv_id)
                legacy = getattr(gate_mod, "active_focus_pool", None)
                if gate_rule is None and callable(legacy):
                    gate_rule = legacy(cfg, conv_id=conv_id)
        except Exception:
            pass
    return (reg_data, gate_rule)


def _pool_is_gated(pool_name: str, gate_pool: Any) -> bool:
    rule = _normalize_gate_rule(gate_pool)
    if not rule:
        return False
    in_list = _pool_to_gate(pool_name) in rule["agents"]
    return in_list if rule["mode"] == "exclude" else not in_list


def _pool_suggested_agents(pool_name: str, reg_data: Dict[str, Any], limit: int = 2) -> List[str]:
    agents = reg_data.get("agents") or {}
    order = list(reg_data.get("roster_order") or []) + [k for k in agents if k not in (reg_data.get("roster_order") or [])]
    matched: List[str] = []
    for aid in order:
        acfg = agents.get(aid)
        if not isinstance(acfg, dict):
            continue
        if str(acfg.get("pool") or "").lower() == pool_name:
            matched.append(aid)
            if len(matched) >= limit:
                break
    return matched


def _raw_override_entries(pool_name: str, rec: Dict[str, Any], raw_overrides: Any) -> List[Dict[str, Any]]:
    """Raw override entries for pool_name and its shared_account_with peer (canonical keys)."""
    if not isinstance(raw_overrides, dict):
        return []
    names = {_canonical_pool_name(pool_name)}
    peer = rec.get("shared_account_with") if isinstance(rec, dict) else None
    if peer:
        names.add(_canonical_pool_name(peer))
    return [v for k, v in raw_overrides.items() if isinstance(v, dict) and _canonical_pool_name(k) in names]


def _pool_fetched_ts(rec: Dict[str, Any], fetched_fallback: Optional[float]) -> float:
    fa = rec.get("fetched_at", rec.get("fetchedAt")) if isinstance(rec, dict) else None
    if _finite_num(fa) and float(fa) >= 0:
        return float(fa)
    if _finite_num(fetched_fallback):
        return float(fetched_fallback)
    return 0.0


def _pool_recovery_fallback(pool_name: str, fetched_fallback: Optional[float]) -> Optional[float]:
    """Monitored quota pools require their own fetched_at as recovery evidence;
    never borrow aggregate collected_at from another collector's success."""
    if _canonical_pool_name(pool_name) in _MONITORED_QUOTA_POOLS:
        return None
    return fetched_fallback


def pool_refresh_pending(
    pool_name: str,
    rec: Dict[str, Any],
    raw_overrides: Optional[Dict[str, Any]] = None,
    *,
    now: Optional[float] = None,
    reset_grace_sec: float = 0.0,
    fetched_fallback: Optional[float] = None,
) -> bool:
    """Pure: True when elapsed resets or raw cooldowns lack confirmed live pool data.

    Zero grace by default: an elapsed reset with stale carried data or a pool's
    fetched_at < deadline is pending. load_overrides() drops an elapsed cooldown at
    exactly that instant, so any grace here would open a premature-recovery gap.
    `fetched_fallback` (aggregate collected_at) is used only when rec lacks fetched_at.
    """
    cur = time.time() if now is None else float(now)
    if not isinstance(rec, dict):
        rec = {}
    pool_ts = _pool_fetched_ts(rec, _pool_recovery_fallback(pool_name, fetched_fallback))
    for key in ("weekly_resets_at", "window_5h_resets_at"):
        res_at = rec.get(key)
        if (
            _finite_num(res_at) and float(res_at) <= cur - reset_grace_sec
            and (rec.get("stale_carry_forward") is True or pool_ts < float(res_at) + reset_grace_sec)
        ):
            return True
    for entry in _raw_override_entries(pool_name, rec, raw_overrides):
        cd = entry.get("cooldown_until")
        if (
            _finite_num(cd) and float(cd) <= cur - reset_grace_sec
            and (rec.get("stale_at_fetch") is True or pool_ts < float(cd) + reset_grace_sec)
        ):
            return True
    return False


def _prior_cooled_evidence(pool_name: str, rec: Dict[str, Any], raw_overrides: Any, cur: float,
                           reset_grace_sec: float = 0.0, fetched_fallback: Optional[float] = None) -> bool:
    """Pre-refresh record says the pool was cooled: exhausted, COOLDOWN state,
    pre-reset rem <= 2%, or an elapsed raw override cooldown not yet confirmed by a fetch."""
    if not isinstance(rec, dict):
        return False
    if rec.get("exhausted") is True or rec.get("state") == "COOLDOWN":
        return True
    for key in ("window_5h_rem_pct", "weekly_rem_pct"):
        v = rec.get(key)
        if _finite_num(v) and float(v) <= 2.0:
            return True
    pool_ts = _pool_fetched_ts(rec, _pool_recovery_fallback(pool_name, fetched_fallback))
    for entry in _raw_override_entries(pool_name, rec, raw_overrides):
        cd = entry.get("cooldown_until")
        if (
            _finite_num(cd) and float(cd) <= cur - reset_grace_sec
            and (rec.get("stale_at_fetch") is True or pool_ts < float(cd))
        ):
            return True
    return False


_FAMILY_PREFIXES = ("gpt-", "claude-", "kimi-", "muse-", "grok-")
_FAMILY_EXACT = frozenset(("gpt", "claude", "kimi", "muse", "grok"))


def _normalize_model_family(raw: Any) -> Optional[str]:
    s = str(raw or "").strip().lower()
    if s in _FAMILY_EXACT:
        return s
    for prefix in _FAMILY_PREFIXES:
        if s.startswith(prefix):
            return prefix[:-1]
    if s.startswith("openai-codex") or s.startswith("gpt"):
        return "gpt"
    return None


def _pool_model_family(pool_name: str, reg_data: Optional[Dict[str, Any]]) -> str:
    pk = str(pool_name or "").strip().lower()
    fam = _normalize_model_family(pk)
    if fam:
        return fam
    agents = reg_data.get("agents") if isinstance(reg_data, dict) else None
    if isinstance(agents, dict):
        for acfg in agents.values():
            if not isinstance(acfg, dict) or str(acfg.get("pool") or "").strip().lower() != pk:
                continue
            for field in ("family", "provider", "model"):
                fam = _normalize_model_family(acfg.get(field))
                if fam:
                    return fam
    # Distinct products like agy vs agy-3p (and unknown pools) keep their own family.
    return pk or "unknown"


def _available_reset_credits(pool: Dict[str, Any], now: float) -> int:
    raw = pool.get("reset_credits_count")
    if not isinstance(raw, int) or isinstance(raw, bool) or raw <= 0:
        return 0
    soonest = pool.get("reset_credits_soonest")
    if isinstance(soonest, (int, float)) and not isinstance(soonest, bool) and soonest <= now:
        return 0
    return raw


def _effective_family_surplus(pool: Dict[str, Any], now: float) -> float:
    surplus = pool.get("net_surplus_pct")
    if isinstance(surplus, (int, float)) and not isinstance(surplus, bool) and math.isfinite(surplus):
        return float(surplus) + 100.0 * _available_reset_credits(pool, now)
    rem = pool.get("weekly_rem_pct")
    base = float(rem) if isinstance(rem, (int, float)) and not isinstance(rem, bool) else 50.0
    return base - 50.0


def _is_healthy_family_member(pool: Dict[str, Any]) -> bool:
    return (
        not pool.get("shared_account_with")
        and not pool.get("gated")
        and not pool.get("exhausted")
        and not pool.get("refresh_pending")
        and pool.get("state") != "COOLDOWN"
    )


def _apply_family_redundancy(classified: Dict[str, Dict[str, Any]], reg_data: Optional[Dict[str, Any]], cur: float) -> None:
    """Relax weekly-pacing-only CONSERVE when independent healthy accounts in the same model family provide spare quota."""
    families: Dict[str, List[str]] = {}
    for pk, cp in classified.items():
        families.setdefault(_pool_model_family(pk, reg_data), []).append(pk)

    for members in families.values():
        if len(members) < 2:
            continue
        healthy = [pk for pk in members if _is_healthy_family_member(classified[pk])]
        if len(healthy) < 2:
            continue
        for pk in healthy:
            cp = classified[pk]
            if cp.get("state") != "CONSERVE" or cp.get("conserve_scope") not in ("weekly", "both"):
                continue
            wk_rem = cp.get("weekly_eff_rem_pct", cp.get("weekly_rem_pct"))
            # Weekly CONSERVE at or above 15% can only be a pacing deficit; below it the tank itself is low.
            if not _finite_num(wk_rem) or wk_rem < 15.0:
                continue
            low_h5 = cp.get("conserve_scope") == "both"
            peers = [p for p in healthy if p != pk]
            peer_spare = 0.0
            surpluses = [_effective_family_surplus(cp, cur)]
            for peer_pk in peers:
                pp = classified[peer_pk]
                rem = pp.get("weekly_rem_pct")
                if isinstance(rem, (int, float)) and not isinstance(rem, bool) and math.isfinite(rem):
                    peer_spare += float(rem) + 100.0 * _available_reset_credits(pp, cur)
                surpluses.append(_effective_family_surplus(pp, cur))
            family_avg_surplus = sum(surpluses) / len(surpluses)
            if peer_spare >= 60.0 and family_avg_surplus >= -15.0:
                n = 1 + len(peers)
                cp["family_redundancy_n"] = n
                cp["family_peer_wk_rem_pct"] = round(peer_spare, 1)
                relieved = weekly_pacing(wk_rem, cp.get("weekly_hours_left"), deficit_relief=True,
                                         window_hours=_pool_window_hours(cp))
                blend = cp.get("five_hour_blend") or 0.0
                cp["lambda_wk"] = round(relieved["lambda_wk"], 6)
                cp["weekly_opportunity"] = relieved["weekly_opportunity"]
                cp["pool_lambda"] = round(blend_pool_lambda(relieved["lambda_wk"], blend, cp.get("five_hour_guard") or ""), 6)
                if low_h5:
                    # Weekly pacing is redundant, but the 5h window still needs short-term throttling.
                    cp["conserve_scope"] = "5h"
                    cp["reason"] = CONSERVE_REASON_5H
                else:
                    cp["state"] = "NORMAL"
                    cp["conserve_scope"] = None
                    cp["reason"] = f"within normal budget (family redundancy across {n} accounts)"
                    if (
                        not cp.get("weekly_expired")
                        and not cp.get("burst_guarded")
                        and isinstance(wk_rem, (int, float))
                        and not isinstance(wk_rem, bool)
                        and 12.0 < float(wk_rem) <= 25.0
                    ):
                        cp["weekly_reserve_tier"] = "tight"

    for cp in classified.values():
        cp.pop("weekly_pacing_only", None)


_MONITORED_QUOTA_POOLS = frozenset({
    "agy", "agy-3p", "gpt-pi", "gpt-omp", "kimi", "grok", "claude", "muse", "codex",
})


def _synthesize_registered_pools(
    classified: Dict[str, Dict[str, Any]],
    raw_pools: Dict[str, Any],
    reg_data: Optional[Dict[str, Any]],
    overrides: Optional[Dict[str, Dict[str, Any]]],
    raw_overrides: Optional[Dict[str, Dict[str, Any]]],
    gate_rule: Optional[Dict[str, Any]],
    cur: float,
    fetched_fallback: Optional[float] = None,
    errors: Optional[Dict[str, Any]] = None,
) -> None:
    """Add clean rows for enabled registered pools without a live quota snapshot.

    Permanently API-less pools are labelled ``registry (no quota API)``; normally
    monitored pools missing telemetry are labelled ``registry (quota API missing)``.
    Existing classified entries, pending recovery, and cooldown deadlines are never
    overwritten by synthesis.
    """
    agents = reg_data.get("agents") if isinstance(reg_data, dict) else None
    if not isinstance(agents, dict):
        return
    registered: List[str] = []
    for acfg in agents.values():
        if not isinstance(acfg, dict) or not bool(acfg.get("enabled", True)):
            continue
        pk = str(acfg.get("pool") or "").strip().lower()
        if pk and pk not in registered:
            registered.append(pk)

    for pk in registered:
        existing = classified.get(pk)
        if pk in raw_pools or (
            existing is not None
            and (existing.get("weekly_rem_pct") is not None or existing.get("window_5h_rem_pct") is not None)
        ):
            continue
        ov_rec = (overrides or {}).get(pk)
        merged_rec = dict(existing or {})
        if isinstance(ov_rec, dict):
            merged_rec.update(ov_rec)
        cd_candidates = [merged_rec.get("cooldown_until")]
        raw_entries = _raw_override_entries(pk, merged_rec, raw_overrides)
        for entry in raw_entries:
            cd_candidates.append(entry.get("cooldown_until"))
        active_cd = any(_finite_num(cd) and float(cd) > cur for cd in cd_candidates)
        pool_ts = _pool_fetched_ts(merged_rec, _pool_recovery_fallback(pk, fetched_fallback))
        elapsed_unconfirmed = any(
            _finite_num(entry.get("cooldown_until"))
            and float(entry["cooldown_until"]) <= cur
            and pool_ts < float(entry["cooldown_until"])
            for entry in raw_entries
        )
        prior_pending = bool(existing and (existing.get("refresh_pending") or existing.get("recovery_unconfirmed")))
        recovery_unconfirmed = bool(
            (existing or {}).get("recovery_unconfirmed")
            or (elapsed_unconfirmed and _prior_cooled_evidence(
                pk, merged_rec, raw_overrides, cur, fetched_fallback=fetched_fallback))
        )
        refresh_pending = bool(
            (existing or {}).get("refresh_pending") or recovery_unconfirmed or elapsed_unconfirmed
        )
        keep_cooldown = bool(
            active_cd or recovery_unconfirmed or (existing and existing.get("state") == "COOLDOWN")
        )
        is_api_less = _canonical_pool_name(pk) not in _MONITORED_QUOTA_POOLS
        awaiting_first_use = _pool_awaiting_first_use(
            pk, merged_rec, errors, cur=cur, collected_at=fetched_fallback
        )
        allowance_unavailable = _pool_no_allowance(pk, errors)
        cache_stale = _pool_cache_stale(pk, merged_rec, errors)
        if allowance_unavailable and not _prior_cooled_evidence(
            pk, merged_rec, raw_overrides, cur, fetched_fallback=fetched_fallback
        ):
            refresh_pending = False
        if (
            existing is None and not is_api_less and not keep_cooldown and not prior_pending
            and not _pool_server_sent_no_usage(pk, errors) and not allowance_unavailable
        ):
            # Normally monitored pools need collector or cooldown evidence
            # rather than fabricated API-less NORMAL rows.
            continue
        cooldown_until = max(
            (float(cd) for cd in cd_candidates if _finite_num(cd)), default=None
        )
        source = "registry (no quota API)" if is_api_less else "registry (quota API missing)"
        if recovery_unconfirmed:
            reason = "refresh pending: recovery after cooldown/exhaustion unconfirmed"
        elif active_cd:
            reason = "quota exhausted or reactive cooldown"
        elif awaiting_first_use:
            reason = "new window awaiting first use"
        elif is_api_less:
            reason = "no live quota API (tracks usage & reactive cooldown)"
        else:
            reason = "quota telemetry missing (preserving cooldown & recovery state)"
        if (not keep_cooldown and existing and (
            existing.get("state") in ("EXPIRING_SURPLUS", "CONSERVE") or existing.get("burst_guarded")
        )):
            reason = existing["reason"]
        if allowance_unavailable and not keep_cooldown and not (existing or {}).get("burst_guarded"):
            reason = "no subscription allowance (check account/plan)"
        classified[pk] = dict(
            existing or {},
            pool=pk,
            source=source,
            conf=str((existing or {}).get("conf") or "none"),
            telemetry_unknown=not awaiting_first_use,
            awaiting_first_use=awaiting_first_use,
            allowance_unavailable=allowance_unavailable,
            cache_stale=cache_stale,
            weekly_rem_pct=(existing or {}).get("weekly_rem_pct"),
            window_5h_rem_pct=(existing or {}).get("window_5h_rem_pct"),
            window_5h_status=(
                "awaiting_update"
                if (existing or {}).get("window_5h_rem_pct") is None
                and (existing or {}).get("window_5h_status") == "awaiting_update"
                else ""
            ),
            weekly_resets_at=(existing or {}).get("weekly_resets_at"),
            window_5h_resets_at=(existing or {}).get("window_5h_resets_at"),
            weekly_expired=bool((existing or {}).get("weekly_expired", False)),
            window_5h_expired=bool((existing or {}).get("window_5h_expired", False)),
            weekly_hours_left=(existing or {}).get("weekly_hours_left"),
            window_5h_hours_left=(existing or {}).get("window_5h_hours_left"),
            net_surplus_pct=(existing or {}).get("net_surplus_pct"),
            credit_hours_left=(existing or {}).get("credit_hours_left"),
            reset_credits_count=int((existing or {}).get("reset_credits_count") or 0),
            reset_credits_soonest=(existing or {}).get("reset_credits_soonest"),
            state="COOLDOWN" if keep_cooldown else (existing or {}).get("state", "NORMAL"),
            reason=reason,
            conserve_scope=None if keep_cooldown else (existing or {}).get("conserve_scope"),
            burst_guarded=False if keep_cooldown else bool((existing or {}).get("burst_guarded")),
            expiring_credit=bool((existing or {}).get("expiring_credit")),
            announced_reset=not keep_cooldown and bool((existing or {}).get("announced_reset")),
            gated=_pool_is_gated(pk, gate_rule),
            refresh_pending=refresh_pending,
            recovery_unconfirmed=recovery_unconfirmed,
            cooldown_until=cooldown_until,
        )


def evaluate_all(
    snap: Dict[str, Any],
    *,
    overrides: Optional[Dict[str, Dict[str, Any]]] = None,
    reg_data: Optional[Dict[str, Any]] = None,
    gate_pool: Any = None,
    now: Optional[float] = None,
    raw_overrides: Optional[Dict[str, Any]] = None,
    reservations: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Classify every pool. Pass load_reservations() so balances exclude unreflected in-flight usage."""
    cur = time.time() if now is None else now
    # Expired rules are discarded before any gating or legacy tuple projection.
    gate_rule = _gate_rule_active_at(gate_pool, cur)
    legacy_gate_pool = ((gate_rule["scope"], list(gate_rule["agents"]), gate_rule["expires_at"])
                        if gate_rule and gate_rule["mode"] == "only" else None)
    raw_pools = snap.get("pools") if isinstance(snap.get("pools"), dict) else {}
    merged = apply_overrides(raw_pools, overrides or {}, now=cur)
    deduplicate_gpt_pools(merged, now=cur)
    snap_at = snap.get("collected_at")
    fetched_fallback = float(snap_at) if _finite_num(snap_at) and float(snap_at) > 0 else None

    # Confirmed alias links constrain both ends, even if only one side names its peer.
    shared_h5: Dict[str, float] = {}
    for pk, pv in merged.items():
        for peer_name in [pv.get("shared_account_with")] + list(pv.get("shared_aliases") or []):
            peer = merged.get(peer_name)
            if peer is None:
                continue
            for member in (pv, peer):
                headroom = member.get("window_5h_rem_pct")
                reset_at = member.get("window_5h_resets_at")
                if _finite_num(headroom) and not (_finite_num(reset_at) and reset_at <= cur):
                    for name in (pk, peer_name):
                        shared_h5[name] = min(float(headroom), shared_h5.get(name, float(headroom)))

    errors = snap.get("errors")
    billing_ids, billing_errors = canonical_billing_map(merged)
    reserved_usage = reservation_usage(reservations, merged, snap_at, cur)
    classified: Dict[str, Dict[str, Any]] = {}
    for pk, pv in merged.items():
        billing_id = billing_ids[_canonical_pool_name(pk)]
        cp = classify_pool(pv, now=cur, shared_h5_rem=shared_h5.get(pk), reserved=reserved_usage.get(billing_id))
        cp["canonical_pool_id"] = billing_id
        if _canonical_pool_name(pk) in billing_errors:
            cp["billing_identity_error"] = billing_errors[_canonical_pool_name(pk)]
        cp["gated"] = _pool_is_gated(pk, gate_rule)
        cp["refresh_pending"] = pool_refresh_pending(
            pk, pv, raw_overrides, now=cur, fetched_fallback=fetched_fallback
        )
        cp["awaiting_first_use"] = _pool_awaiting_first_use(
            pk, cp, errors, cur=cur, collected_at=fetched_fallback
        )
        cp["allowance_unavailable"] = _pool_no_allowance(pk, errors)
        cp["cache_stale"] = _pool_cache_stale(pk, pv, errors)
        if cp["allowance_unavailable"]:
            cp["refresh_pending"] = bool(cp["refresh_pending"]) and _prior_cooled_evidence(
                pk, pv, raw_overrides, cur, fetched_fallback=fetched_fallback
            )
            if (cp["state"] != "COOLDOWN" and not cp.get("recovery_unconfirmed")
                    and not cp.get("burst_guarded")):
                cp["reason"] = "no subscription allowance (check account/plan)"
        if cp["awaiting_first_use"]:
            cp["refresh_pending"] = bool(cp["refresh_pending"]) and _prior_cooled_evidence(
                pk, pv, raw_overrides, cur, fetched_fallback=fetched_fallback
            )
            if (
                not cp["refresh_pending"] and cp["state"] == "NORMAL" and not cp.get("burst_guarded")
                and cp.get("reason") in (
                    "within normal budget", "weekly window elapsed; refresh pending",
                    "5h window elapsed; refresh pending",
                )
            ):
                cp["reason"] = "new window awaiting first use"
        classified[pk] = cp
    # A shared account is one quota: pending on either alias means pending on both.
    shared_pending = {
        pk for pk, cp in classified.items()
        if not cp["refresh_pending"] and (
            (classified.get(str(cp.get("shared_account_with") or "")) or {}).get("refresh_pending")
            or any((classified.get(str(a)) or {}).get("refresh_pending") for a in (cp.get("shared_aliases") or []))
        )
    }
    for pk in shared_pending:
        classified[pk]["refresh_pending"] = True
    # Safety invariant: a previously cooled/exhausted pool whose recovery is not yet confirmed
    # by a live fetch stays COOLDOWN, so rank_agents / overview / pick / routing all exclude it.
    for pk, cp in classified.items():
        if (
            cp["refresh_pending"]
            and not (_finite_num(cp.get("cooldown_until")) and cp["cooldown_until"] > cur)
            and _prior_cooled_evidence(pk, merged.get(pk) or {}, raw_overrides, cur,
                                       fetched_fallback=fetched_fallback)
        ):
            cp["state"] = "COOLDOWN"
            cp["conserve_scope"] = None
            cp["burst_guarded"] = False
            cp["recovery_unconfirmed"] = True
            cp["reason"] = "refresh pending: recovery after cooldown/exhaustion unconfirmed"

    # One subscription is one quota: a cooldown on any alias blocks every sibling.
    for pk, cp in classified.items():
        if cp["state"] == "COOLDOWN":
            continue
        source = next((name for name, peer in classified.items()
                       if peer["canonical_pool_id"] == cp["canonical_pool_id"] and peer["state"] == "COOLDOWN"
                       and not peer.get("shared_cooldown_from")), None)
        if source is not None:
            peer = classified[source]
            cp.update(state="COOLDOWN", conserve_scope=None, burst_guarded=False, announced_reset=False,
                      shared_cooldown_from=source, reason=f"shared billing pool cooldown ({source})")
            if peer.get("recovery_unconfirmed"):
                cp["recovery_unconfirmed"] = True
            if _finite_num(peer.get("cooldown_until")):
                cp["cooldown_until"] = peer["cooldown_until"]

    _apply_family_redundancy(classified, reg_data, cur)
    _synthesize_registered_pools(
        classified, raw_pools, reg_data, overrides, raw_overrides, gate_rule, cur,
        fetched_fallback=fetched_fallback, errors=errors,
    )

    for pk, cp in classified.items():
        cp.setdefault("canonical_pool_id", _canonical_pool_name(pk))
        cp["in_flight_pool_count"] = int((reserved_usage.get(cp["canonical_pool_id"]) or {}).get("in_flight") or 0)
        if (cp.get("allowance_unavailable") and cp.get("state") != "COOLDOWN"
                and not cp.get("recovery_unconfirmed") and not cp.get("burst_guarded")):
            # Family pacing annotations cannot replace an account/plan diagnostic.
            cp["reason"] = "no subscription allowance (check account/plan)"

    hub = classified.get("agy")
    hub_conserve = bool(hub and hub.get("state") in ("CONSERVE", "COOLDOWN"))
    raw_collected_at = snap.get("collected_at")
    valid_collected_at = (
        isinstance(raw_collected_at, (int, float)) and not isinstance(raw_collected_at, bool)
        and math.isfinite(raw_collected_at) and raw_collected_at > 0
    )
    collected_at = float(raw_collected_at) if valid_collected_at else 0.0
    age_sec = max(0.0, cur - collected_at)

    return {
        "now": cur,
        "collected_at": collected_at,
        "age_sec": age_sec,
        "stale": not valid_collected_at or collected_at > cur + 60.0 or age_sec > STALE_WARN_SEC,
        "pools": classified,
        "hub_conserve": hub_conserve,
        "gate_pool": legacy_gate_pool,
        "gate_rule": gate_rule,
        "reg_data": reg_data or {"agents": {}, "roster_order": []},
    }


SCORING_MODEL_INFO = {
    'mode': 'phase1_quota_heuristic',
    'title': 'Quota Urgency − Burn Weight (Phase 1)',
    'summary': 'Excludes COOLDOWN and gated pools; ranks eligible candidates by pool urgency and static burn_weight (Phase 2 adds measured speed, quality, and dual Expected Cost / Expected Loss scorers).',
}


def describe_scoring_model(hub_conserve: bool = False) -> Dict[str, Any]:
    return {
        **SCORING_MODEL_INFO,
        'hub_conserve': bool(hub_conserve),
        'rules': [
            'EXPIRING_SURPLUS: 100 + min(surplus / max(hrs, 6) × 10, 50) − 2 × bw',
            'NORMAL: 40 + (weekly_rem% / 100) × 5 − ' + ('2' if hub_conserve else '5') + ' × bw',
            'CONSERVE: 5 − 3 × bw',
        ],
    }


def rank_agents(
    ev: Dict[str, Any],
    candidate_ids: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Rank eligible agents by pool urgency (EXPIRING_SURPLUS >> NORMAL >> CONSERVE) and burn_weight."""
    reg_data = ev["reg_data"]
    agents = reg_data.get("agents") or {}
    pools = ev["pools"]
    gate_rule = ev.get("gate_rule") or ev.get("gate_pool")
    hub_conserve = ev["hub_conserve"]

    if candidate_ids:
        ids = [c.strip().lower() for c in candidate_ids if c.strip()]
    else:
        ids = list(reg_data.get("roster_order") or agents.keys())

    ranked: List[Dict[str, Any]] = []
    for aid in ids:
        acfg = agents.get(aid)
        if not isinstance(acfg, dict):
            continue
        pool_name = str(acfg.get("pool") or "").lower()
        if _pool_is_gated(pool_name, gate_rule):
            continue
        pinfo = pools.get(pool_name)
        own_state = (pinfo or {}).get("state", "NORMAL")
        if pinfo and pinfo.get("shared_account_with"):
            primary_info = pools.get(pinfo["shared_account_with"], pinfo)
            if own_state == "COOLDOWN" or (primary_info or {}).get("state") == "COOLDOWN":
                continue
            pinfo = primary_info
        elif pinfo and pinfo.get("shared_aliases"):
            if any((pools.get(sa) or {}).get("state") == "COOLDOWN" for sa in pinfo["shared_aliases"]):
                continue

        state = (pinfo or {}).get("state", "NORMAL")
        if state == "COOLDOWN":
            continue

        try:
            bw = float(acfg.get("burn_weight") or 1.0)
        except (TypeError, ValueError, OverflowError):
            bw = 1.0
        if not math.isfinite(bw) or bw <= 0:
            bw = 1.0
        surplus = float((pinfo or {}).get("net_surplus_pct") or 0.0)
        if state == "EXPIRING_SURPLUS" and surplus <= 0.0:
            # The burn-rate forecast keeps its flat margin; the linear curve is what qualified a tail surplus.
            surplus = max(surplus, float((pinfo or {}).get("linear_net_surplus_pct") or 0.0))
        hrs = (pinfo or {}).get("weekly_hours_left")
        reset_hrs = (pinfo or {}).get("credit_hours_left") if (pinfo or {}).get("expiring_credit") else None
        extra_hrs = (pinfo or {}).get("extra_reset_hours_left")
        ann_hrs = extra_hrs if (
            (pinfo or {}).get("announced_reset")
            or (state == "EXPIRING_SURPLUS" and _finite_num(extra_hrs) and 0.0 < float(extra_hrs) <= CREDIT_EXPIRING_WINDOW_HOURS)
        ) else None
        if _finite_num(ann_hrs):
            reset_hrs = min(reset_hrs, ann_hrs) if _finite_num(reset_hrs) else ann_hrs
        if _finite_num(reset_hrs):
            surplus = max(surplus, float((pinfo or {}).get("weekly_rem_pct") or 50.0))
            hrs_eff = max(min(float(hrs), float(reset_hrs)) if isinstance(hrs, (int, float)) else float(reset_hrs), 6.0)
        else:
            hrs_eff = max(float(hrs), 6.0) if isinstance(hrs, (int, float)) else 72.0

        if state == "EXPIRING_SURPLUS":
            # Expiring surplus dominates; faster-expiring / higher-surplus + lighter burn_weight leads
            urgency = surplus / hrs_eff
            score = 100.0 + min(urgency * 10.0, 50.0) - (bw * 2.0)
            breakdown = {
                'base': 100.0, 'urgency_bonus': round(min(urgency * 10.0, 50.0), 2),
                'rem_bonus': 0.0, 'burn_penalty': round(-bw * 2.0, 2), 'bw_mult': 2.0,
                'formula_expr': f'100 + {min(urgency * 10.0, 50.0):.1f} urg − {bw * 2.0:.1f} bw = {score:.1f}',
            }
        elif state == "NORMAL":
            rem_bonus = (float((pinfo or {}).get("weekly_rem_pct") or 50.0) / 100.0) * 5.0
            # When hub (agy) is tight, slightly reduce penalty on stronger models to avoid rework
            bw_pen = (bw * 2.0) if hub_conserve else (bw * 5.0)
            score = 40.0 + rem_bonus - bw_pen
            breakdown = {
                'base': 40.0, 'urgency_bonus': 0.0, 'rem_bonus': round(rem_bonus, 2),
                'burn_penalty': round(-bw_pen, 2), 'bw_mult': 2.0 if hub_conserve else 5.0,
                'formula_expr': f'40 + {rem_bonus:.1f} rem − {bw_pen:.1f} bw = {score:.1f}',
            }
        else:  # CONSERVE
            score = 5.0 - (bw * 3.0)
            breakdown = {
                'base': 5.0, 'urgency_bonus': 0.0, 'rem_bonus': 0.0,
                'burn_penalty': round(-bw * 3.0, 2), 'bw_mult': 3.0,
                'formula_expr': f'5 − {bw * 3.0:.1f} bw = {score:.1f}',
            }

        ranked.append({
            "agent_id": aid,
            "pool": pool_name,
            "state": state,
            "burn_weight": bw,
            "score": round(score, 2),
            "breakdown": breakdown,
            "weekly_rem_pct": (pinfo or {}).get("weekly_rem_pct"),
            "weekly_hours_left": hrs,
            "reason": (pinfo or {}).get("reason", ""),
        })

    ranked.sort(key=lambda x: x["score"], reverse=True)
    return ranked


# ---------------------------------------------------------------------------
# Universal candidate view (cache-only) & per-conversation transition notices
# ---------------------------------------------------------------------------

NOTICE_RETENTION_SEC = 7 * 86400.0
_RECOVERED_STATES = ("EXPIRING_SURPLUS", "NORMAL", "CONSERVE")


def candidate_view(
    snap: Any,
    overrides: Optional[Dict[str, Any]],
    reg_data: Optional[Dict[str, Any]],
    gate_pool: Any = None,
    *,
    raw_overrides: Optional[Dict[str, Any]] = None,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    """Pure cache-only projection of ALL pools (zero network / collectors)."""
    cur = time.time() if now is None else float(now)
    snap_d: Dict[str, Any] = snap if isinstance(snap, dict) else {}
    reg = reg_data if isinstance(reg_data, dict) else {"agents": {}, "roster_order": []}
    ev = evaluate_all(snap_d, overrides=overrides, reg_data=reg, gate_pool=gate_pool, now=cur,
                      raw_overrides=raw_overrides)
    gate_rule = _gate_rule_active_at(ev["gate_rule"], cur)
    legacy_gate_pool = ev["gate_pool"] if gate_rule is not None else None
    classified = ev["pools"]
    stale, stale_reason = snapshot_needs_refresh(snap_d if snap_d else None, raw_overrides=raw_overrides, now=cur)
    _snap_at = snap_d.get("collected_at")
    snap_fetched_fallback = float(_snap_at) if _finite_num(_snap_at) and float(_snap_at) > 0 else None

    def _group(pk: str, cp: Dict[str, Any]) -> List[Dict[str, Any]]:
        out = [cp]
        peer = cp.get("shared_account_with")
        if peer and isinstance(classified.get(peer), dict):
            out.append(classified[peer])
        for al in (cp.get("shared_aliases") or []):
            if isinstance(classified.get(al), dict):
                out.append(classified[al])
        return out

    pools_out: Dict[str, Dict[str, Any]] = {}
    for pk in sorted(classified):
        cp = classified[pk]
        group = _group(pk, cp)
        cooled = any(g.get("state") == "COOLDOWN" for g in group)
        if cooled:
            state = "COOLDOWN"
        elif cp.get("shared_account_with") and isinstance(classified.get(cp["shared_account_with"]), dict):
            state = str(classified[cp["shared_account_with"]].get("state") or "NORMAL")
        else:
            state = str(cp.get("state") or "NORMAL")
        pending = bool(cp.get("refresh_pending"))
        focus_allowed = not bool(cp.get("gated"))
        burst_guarded = any(bool(g.get("burst_guarded")) for g in group)
        # CONSERVE / 5h burst guard always win over an expiring credit (never top-tier burn).
        expiring = (
            (state == "EXPIRING_SURPLUS" or bool(cp.get("expiring_credit")))
            and not pending and state not in ("COOLDOWN", "CONSERVE") and not burst_guarded
        )
        own_fa = cp.get("fetched_at", cp.get("fetchedAt"))
        pool_fetched_at = (float(own_fa) if _finite_num(own_fa) and float(own_fa) >= 0
                           else snap_fetched_fallback)
        deadlines: List[float] = []
        for v in (cp.get("cooldown_until"), cp.get("window_5h_resets_at"), cp.get("weekly_resets_at")):
            if _finite_num(v) and float(v) > cur:
                deadlines.append(float(v))
        for entry in _raw_override_entries(pk, cp, raw_overrides):
            cd = entry.get("cooldown_until")
            if _finite_num(cd) and float(cd) > cur:
                deadlines.append(float(cd))
        pools_out[pk] = {
            "state": state,
            "refresh_pending": pending,
            "awaiting_first_use": bool(cp.get("awaiting_first_use")),
            "allowance_unavailable": bool(cp.get("allowance_unavailable")),
            "cache_stale": bool(cp.get("cache_stale")),
            "focus_allowed": focus_allowed,
            "expiring": expiring,
            "cooled": state == "COOLDOWN",
            "weekly_rem_pct": cp.get("weekly_rem_pct"),
            "weekly_hours_left": cp.get("weekly_hours_left"),
            "window_5h_rem_pct": cp.get("window_5h_rem_pct"),
            "window_5h_status": (
                "awaiting_update"
                if cp.get("window_5h_rem_pct") is None and cp.get("window_5h_status") == "awaiting_update"
                else ""
            ),
            "window_5h_hours_left": cp.get("window_5h_hours_left"),
            "shared_account_with": cp.get("shared_account_with"),
            "agents": _pool_suggested_agents(pk, reg, limit=10 ** 6),
            "next_deadline_at": min(deadlines) if deadlines else None,
            "fetched_at": pool_fetched_at,
            "reason": cp.get("reason") or "",
        }

    agents_cfg = reg.get("agents") or {}
    order = list(reg.get("roster_order") or []) + [a for a in agents_cfg if a not in (reg.get("roster_order") or [])]
    tiers: List[Tuple[int, int, str]] = []
    seen = set()
    for idx, aid in enumerate(order):
        acfg = agents_cfg.get(aid)
        if aid in seen or not isinstance(acfg, dict):
            continue
        seen.add(aid)
        pname = str(acfg.get("pool") or "").lower()
        pinfo = pools_out.get(pname)
        if pinfo is None:
            if _pool_is_gated(pname, gate_rule):
                continue
            tiers.append((1, idx, aid))
            continue
        if not pinfo["focus_allowed"] or pinfo["cooled"]:
            continue
        tier = 0 if pinfo["expiring"] else (2 if pinfo["state"] == "CONSERVE" else 1)
        tiers.append((tier, idx, aid))
    tiers.sort()

    all_deadlines = [p["next_deadline_at"] for p in pools_out.values() if p["next_deadline_at"] is not None]
    return {
        "evaluated_at": cur,
        "stale": bool(stale),
        "stale_reason": stale_reason,
        "focus_pool": legacy_gate_pool,
        "focus_rule": gate_rule,
        "pools": pools_out,
        "expiring_pools": sorted(p for p, v in pools_out.items() if v["expiring"] and v["focus_allowed"]),
        "cooled_pools": sorted(p for p, v in pools_out.items() if v["cooled"]),
        "refresh_pending_pools": sorted(p for p, v in pools_out.items() if v["refresh_pending"]),
        "eligible_workers": [aid for _, _, aid in tiers],
        "next_relevant_deadline": min(all_deadlines) if all_deadlines else None,
    }


def _notices_dir(notices_dir: Optional[str] = None) -> str:
    return os.path.realpath(os.path.expanduser(notices_dir)) if notices_dir else os.path.join(_budget_dir(), "candidate-notices")


def _prune_notice_files(ndir: str, keep: Tuple[str, ...]) -> None:
    """Best-effort: drop notice STATE (.json) files untouched for > 7 days (wall clock).

    Never unlinks .lock files: another conversation may currently hold that flock, and
    unlinking it would let a third process lock a fresh inode and break mutual exclusion.
    """
    try:
        cutoff = time.time() - NOTICE_RETENTION_SEC
        for name in os.listdir(ndir):
            if name in keep or not name.endswith(".json"):
                continue
            path = os.path.join(ndir, name)
            try:
                if os.path.isfile(path) and os.path.getmtime(path) < cutoff:
                    os.unlink(path)
            except OSError:
                pass
    except OSError:
        pass


def _format_recovery_notice(pool_name: str, pinfo: Dict[str, Any]) -> str:
    agents = [str(a) for a in (pinfo.get("agents") or [])]
    eligible = ", ".join(agents[:4]) if agents else "—"
    if pinfo.get("state") == "EXPIRING_SURPLUS":
        rem_part = ""
        wk = pinfo.get("weekly_rem_pct")
        hrs = pinfo.get("weekly_hours_left")
        if _finite_num(wk):
            rem_part = f"wk {float(wk):.0f}%"
            if _finite_num(hrs):
                rem_part += f" ↻{fmt_duration_compact(float(hrs) * 3600)}"
            rem_part += " · "
        return f"▲ {pool_name} recovered ({rem_part}eligible: {eligible})"
    return f"✓ {pool_name} recovered (eligible: {eligible})"


def check_candidate_transitions(
    view: Dict[str, Any],
    *,
    conversation_id: str,
    notices_dir: Optional[str] = None,
    now: Optional[float] = None,
) -> List[str]:
    """Emit COOLDOWN -> EXPIRING_SURPLUS/NORMAL recovery notices once per conversation.

    State key is the confirmed semantic state only (no %, countdowns, timestamps).
    refresh_pending pools keep their previous confirmed state and never emit.
    Each confirmed state is stored with the pool's data generation (per-pool fetched_at,
    else the view's evaluated_at); an incoming pool update from an OLDER generation is
    ignored, so an out-of-order stale COOLDOWN view can never overwrite a newer recovered
    state (and thereby re-arm a duplicate recovery notice).
    """
    conv = str(conversation_id or "")
    if not conv.strip() or not isinstance(view, dict):
        return []
    cur = time.time() if now is None else float(now)
    pools = view.get("pools") if isinstance(view.get("pools"), dict) else {}
    view_eval = view.get("evaluated_at")
    view_eval_at: Optional[float] = float(view_eval) if _finite_num(view_eval) else None
    ndir = _notices_dir(notices_dir)
    key = hashlib.sha256(conv.encode("utf-8")).hexdigest()[:16]
    state_path = os.path.join(ndir, f"{key}.json")
    lock_path = os.path.join(ndir, f"{key}.lock")
    notices: List[str] = []
    with _exclusive_flock(lock_path):
        stored = _load_json_safe(state_path, None)
        baseline = not (isinstance(stored, dict) and isinstance(stored.get("states"), dict))
        prev_states: Dict[str, str] = {} if baseline else {str(k): str(v) for k, v in stored["states"].items()}
        raw_meta = stored.get("meta") if isinstance(stored, dict) else None
        prev_meta: Dict[str, Dict[str, Any]] = (
            {str(k): v for k, v in raw_meta.items() if isinstance(v, dict)} if isinstance(raw_meta, dict) else {}
        )
        new_states: Dict[str, str] = dict(prev_states)
        new_meta: Dict[str, Dict[str, Any]] = {k: dict(v) for k, v in prev_meta.items() if k in new_states}
        recovered: List[str] = []
        for pk in sorted(pools):
            pinfo = pools[pk]
            if not isinstance(pinfo, dict) or pinfo.get("refresh_pending"):
                continue  # keep previous confirmed state; never announce unconfirmed recovery
            fa = pinfo.get("fetched_at")
            in_fetched: Optional[float] = float(fa) if _finite_num(fa) and float(fa) > 0 else None
            old = prev_meta.get(pk) or {}
            old_fetched = old.get("fetched_at") if _finite_num(old.get("fetched_at")) else None
            old_eval = old.get("evaluated_at") if _finite_num(old.get("evaluated_at")) else None
            if in_fetched is not None and old_fetched is not None:
                if in_fetched < float(old_fetched):
                    continue  # stale generation (older per-pool data): ignore
                if in_fetched == float(old_fetched) and view_eval_at is not None and old_eval is not None and view_eval_at < float(old_eval):
                    continue  # same snapshot fetch, older override/evaluation: ignore
            elif view_eval_at is not None and old_eval is not None and view_eval_at < float(old_eval):
                continue  # stale generation (older evaluation, no per-pool timestamp): ignore
            cur_state = str(pinfo.get("state") or "NORMAL")
            if not baseline and prev_states.get(pk) == "COOLDOWN" and cur_state in _RECOVERED_STATES \
                    and pinfo.get("focus_allowed"):
                recovered.append(pk)
            new_states[pk] = cur_state
            meta: Dict[str, Any] = {}
            if in_fetched is not None:
                meta["fetched_at"] = in_fetched
            elif old_fetched is not None:
                meta["fetched_at"] = float(old_fetched)
            if view_eval_at is not None:
                meta["evaluated_at"] = max(view_eval_at, float(old_eval)) if old_eval is not None else view_eval_at
            elif old_eval is not None:
                meta["evaluated_at"] = float(old_eval)
            new_meta[pk] = meta
        recovered_set = set(recovered)
        for pk in recovered:
            peer = pools[pk].get("shared_account_with")
            if peer and peer in recovered_set:
                continue  # one shared account -> one notice (primary emits)
            notices.append(_format_recovery_notice(pk, pools[pk]))
        _atomic_write_json(state_path, {"version": 2, "states": new_states, "meta": new_meta, "updated_at": cur})
    _prune_notice_files(ndir, (f"{key}.json", f"{key}.lock"))
    return notices


# ---------------------------------------------------------------------------
# Opus 74-Column Card & 1-Line Brief Renderers (single-width Unicode only)
# ---------------------------------------------------------------------------

def _display_rows(ev: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], int, int]:
    """Build deduplicated display rows sorted: ▲ expiring -> · normal/conserve -> ⊘ cooldown/gated."""
    pools = ev["pools"]
    reg_data = ev["reg_data"]
    total_pools = len(pools)
    rows: List[Dict[str, Any]] = []

    for pk, info in pools.items():
        if info.get("shared_account_with"):
            continue
        shared = info.get("shared_aliases") or []
        if pk == "gpt-pi" and "gpt-omp" in shared:
            name = "gpt pi=omp"
            display_gate_rule = ev.get("gate_rule") or ev.get("gate_pool")
            pi_gated = _pool_is_gated("gpt-pi", display_gate_rule)
            omp_gated = _pool_is_gated("gpt-omp", display_gate_rule)
            gated = pi_gated and omp_gated
            if pi_gated and not omp_gated:
                sugg = _pool_suggested_agents("gpt-omp", reg_data, limit=2)
            else:
                sugg = _pool_suggested_agents("gpt-pi", reg_data, limit=2)
            omp_info = pools.get("gpt-omp") or {}
            if omp_info.get("state") == "COOLDOWN" and info.get("state") != "COOLDOWN":
                info = dict(info, state="COOLDOWN")
        elif pk in ("agy", "agy-3p"):
            sugg = _pool_suggested_agents(pk, reg_data, limit=2)
            name = ("agy google" if sugg else "agy hub") if pk == "agy" else "agy 3p"
            gated = bool(info.get("gated"))
        else:
            name = pk
            sugg = _pool_suggested_agents(pk, reg_data, limit=2)
            gated = bool(info.get("gated"))

        state = info.get("state", "NORMAL")
        effective_glyph = "⊘" if (gated or state == "COOLDOWN") else ("▲" if state == "EXPIRING_SURPLUS" else "·")
        rows.append({
            "pool": pk,
            "label": name,
            "state": state,
            "conserve_scope": info.get("conserve_scope"),
            "weekly_reserve_tier": info.get("weekly_reserve_tier"),
            "gated": gated,
            "glyph": effective_glyph,
            "weekly_rem_pct": info.get("weekly_rem_pct"),
            "weekly_eff_rem_pct": info.get("weekly_eff_rem_pct"),
            "window_5h_eff_rem_pct": info.get("window_5h_eff_rem_pct"),
            "reserved_wk_pct": info.get("reserved_wk_pct") or 0.0,
            "reserved_h5_pct": info.get("reserved_h5_pct") or 0.0,
            "in_flight_pool_count": info.get("in_flight_pool_count") or 0,
            "weekly_opportunity": info.get("weekly_opportunity"),
            "five_hour_guard": info.get("five_hour_guard"),
            "pool_lambda": info.get("pool_lambda"),
            "reset_bucket": info.get("reset_bucket"),
            "weekly_hours_left": info.get("weekly_hours_left"),
            "weekly_window_hours": _pool_window_hours(info),
            "quota_period": str(info.get("quota_period") or "weekly"),
            "weekly_expired": bool(info.get("weekly_expired")),
            "window_5h_expired": bool(info.get("window_5h_expired")),
            "awaiting_first_use": bool(info.get("awaiting_first_use")),
            "allowance_unavailable": bool(info.get("allowance_unavailable")),
            "cache_stale": bool(info.get("cache_stale")),
            "window_5h_rem_pct": info.get("window_5h_rem_pct"),
            "window_5h_status": (
                "awaiting_update"
                if info.get("window_5h_rem_pct") is None and info.get("window_5h_status") == "awaiting_update"
                else ""
            ),
            "window_5h_hours_left": info.get("window_5h_hours_left"),
            "burst_guarded": bool(info.get("burst_guarded")),
            "expiring_credit": bool(info.get("expiring_credit")),
            "credit_hours_left": info.get("credit_hours_left"),
            "extra_reset_at": info.get("extra_reset_at"),
            "extra_reset_note": info.get("extra_reset_note", ""),
            "extra_reset_hours_left": info.get("extra_reset_hours_left"),
            "announced_reset": bool(info.get("announced_reset")),
            "reset_credits_count": info.get("reset_credits_count") or 0,
            "reset_credits_soonest": info.get("reset_credits_soonest"),
            "agents": sugg,
            "is_hub": pk == "agy" and not sugg,
            "telemetry_unknown": bool(info.get("telemetry_unknown")),
            "reason": info.get("reason") or "",
        })

    def _sort_key(r: Dict[str, Any]) -> Tuple[int, int, float, int, str]:
        if r["glyph"] == "▲":
            grp = 0
        elif r["glyph"] == "·":
            grp = 1
        else:
            grp = 2
        hub_tie = 1 if r["is_hub"] else 0
        wk_h = r["weekly_hours_left"] if isinstance(r["weekly_hours_left"], (int, float)) else 9999.0
        cr_h = r["credit_hours_left"] if r["expiring_credit"] and isinstance(r["credit_hours_left"], (int, float)) else 9999.0
        er_h = r["extra_reset_hours_left"] if r["announced_reset"] and isinstance(r["extra_reset_hours_left"], (int, float)) else 9999.0
        hrs = min(wk_h, cr_h, er_h)
        unknown_tie = 1 if r["telemetry_unknown"] else 0
        return (grp, hub_tie, hrs, unknown_tie, r["label"])

    rows.sort(key=_sort_key)
    return (rows, total_pools, len(rows))


def _pad_box_line(inner: str, width: int = BOX_WIDTH) -> str:
    avail = width - 4  # "│ " + inner + " │"
    if len(inner) > avail:
        inner = inner[: avail - 1] + "…"
    return f"│ {inner.ljust(avail)} │"


def render_budget_card(ev: Dict[str, Any], *, markdown: bool = False) -> str:
    rows, total_pools, acct_count = _display_rows(ev)
    now = ev["now"]
    age_s = fmt_age(ev["age_sec"])
    stale = ev["stale"]

    n_exp = sum(1 for r in rows if r["glyph"] == "▲")
    n_cd = sum(1 for r in rows if r["state"] == "COOLDOWN")
    n_gated_exp = [r["label"] if r["pool"] in ("agy", "agy-3p") else r["label"].split()[0]
                   for r in rows if r["gated"] and r["state"] == "EXPIRING_SURPLUS"]

    gate_rule = _normalize_gate_rule(ev.get("gate_rule") or ev.get("gate_pool"))
    if gate_rule:
        mode, agents, exp = gate_rule["mode"], gate_rule["agents"], gate_rule["expires_at"]
        exp_t = f" {fmt_duration_compact(exp - now)}" if isinstance(exp, (int, float)) else ""
        only_tag = f"{mode}: {','.join(agents)}{exp_t}"
    else:
        only_tag = "only: off"

    if stale:
        fresh_hdr = f"⚠ stale {age_s} — /fleet budget refresh"
    else:
        fresh_hdr = f"0-token · cached {age_s} ago"

    summary_parts = [f"▲ {n_exp} reset-soon"]
    if n_cd:
        summary_parts.append(f"⊘ {n_cd} cooldown")
    if ev["hub_conserve"]:
        summary_parts.append("⚠ hub conserve")
    title_line = f"### Agent Budget — {' · '.join(summary_parts)} ({fresh_hdr})"

    top_left = f"╭ budget · {total_pools} pools / {acct_count} accounts "
    top_right = f" {only_tag} ╮"
    dashes = max(1, BOX_WIDTH - len(top_left) - len(top_right))
    top_border = f"{top_left}{'─' * dashes}{top_right}"
    bot_border = f"╰{'─' * (BOX_WIDTH - 2)}╯"

    box_lines = [top_border]
    burn_targets: List[str] = []

    for r in rows:
        # Outstanding reservations are already spent as far as the next dispatch is concerned.
        wk_rem = r["weekly_eff_rem_pct"] if r["reserved_wk_pct"] else r["weekly_rem_pct"]
        wk_hrs = r["weekly_hours_left"]
        h5_rem = r["window_5h_eff_rem_pct"] if r["reserved_h5_pct"] else r["window_5h_rem_pct"]

        wk_s = f"wk{wk_rem:3.0f}%" if isinstance(wk_rem, (int, float)) else "wk  —"
        rst_s = "↻reset" if r.get("weekly_expired") else (
            f"↻{fmt_duration_compact(wk_hrs * 3600)}" if isinstance(wk_hrs, (int, float)) else "↻—"
        )
        h5_s = f"5h{h5_rem:3.0f}%" if isinstance(h5_rem, (int, float)) else ""

        if r["gated"]:
            tail = "  gated"
        elif r["state"] == "COOLDOWN":
            tail = "  cooldown"
        elif r["is_hub"]:
            tail = "  (self)" + (" conserve" if r["state"] == "CONSERVE" else "")
        elif r["glyph"] == "▲":
            ag_s = " · ".join(r["agents"]) if r["agents"] else r["pool"]
            tail = f"→ {ag_s}"
            if r["agents"]:
                burn_targets.append("/".join(r["agents"]))
        else:
            ag_s = " · ".join(r["agents"]) if r["agents"] else ""
            scope_tag = {
                "5h": "[5h throttle]",
                "weekly": "[wk conserve]",
                "both": "[5h+wk]",
            }.get(r.get("conserve_scope"), "[conserve]")
            c_tag = f" {scope_tag}" if r["state"] == "CONSERVE" else ""
            tail = f"  {ag_s}{c_tag}" if ag_s else c_tag

        if r["in_flight_pool_count"]:
            tail = f"{tail}  run:{r['in_flight_pool_count']}"
        rc_cnt = r["reset_credits_count"]
        rc_soon = r["reset_credits_soonest"]
        if rc_cnt > 0 and not r["gated"]:
            rc_exp = f" {fmt_duration_compact(rc_soon - now)}" if isinstance(rc_soon, (int, float)) else ""
            tail = f"{tail}  +{rc_cnt}↺{rc_exp}"

        prefix = f"{r['glyph']} {r['label']:<11} {wk_s:<6} {rst_s:<7} {h5_s:<6} "
        er_h = r["extra_reset_hours_left"]
        if isinstance(er_h, (int, float)) and er_h > 0 and not r["gated"]:
            ann = f" +ann {fmt_duration_compact(er_h * 3600)}"
            tail_room = max(0, BOX_WIDTH - 4 - len(prefix) - len(ann))
            tail = tail[:tail_room].rstrip() + ann
        box_lines.append(_pad_box_line((prefix + tail).rstrip()))

    box_lines.append(bot_border)

    footer_lines: List[str] = []
    if not stale and burn_targets:
        footer_lines.append(f"Burn first: {', '.join(burn_targets)} (before ↻) · /fleet budget refresh")
    elif not stale:
        footer_lines.append("No reset-soon surplus pools right now · /fleet budget refresh")
    if n_gated_exp:
        footer_lines.append(f"▲ {', '.join(n_gated_exp)} reset-soon but gated")

    if markdown:
        out = [title_line, "```text"] + box_lines + ["```"] + footer_lines
        return "\n".join(out)
    return "\n".join([title_line.replace("### ", "")] + box_lines + footer_lines)


def render_budget_brief(ev: Dict[str, Any]) -> str:
    """One-line pool economics, with weekly opportunity independent of admission guards."""
    rows, _, _ = _display_rows(ev)
    age_s = fmt_age(ev["age_sec"])
    stale_prefix = "⚠stale " if ev["stale"] else ""

    def sort_key(r):
        lam = r["pool_lambda"] if _finite_num(r["pool_lambda"]) else 1.0
        bucket = r["reset_bucket"] if _finite_num(r["reset_bucket"]) else 3.5
        hours = r["weekly_hours_left"] if _finite_num(r["weekly_hours_left"]) else 999.0
        rem = r["weekly_eff_rem_pct"]
        if not _finite_num(rem):
            rem = r["weekly_rem_pct"] if _finite_num(r["weekly_rem_pct"]) else 0.0
        unavailable = r["gated"] or r["state"] == "COOLDOWN" or r["allowance_unavailable"]
        return (unavailable, round(lam, 2), bucket, hours, -rem, r["pool"])

    rows.sort(key=sort_key)
    segs: List[str] = []
    for r in rows:
        # Keep canonical display pool ids: collapsing all GPT pools to "gpt" hides independent budgets.
        short_name = r["pool"]
        unavailable = r["gated"] or r["state"] == "COOLDOWN" or r["allowance_unavailable"]
        expiring = r["weekly_opportunity"] == "EXPIRING_SURPLUS" or r["state"] == "EXPIRING_SURPLUS"
        wk_rem = r["weekly_eff_rem_pct"]
        if not _finite_num(wk_rem):
            wk_rem = r["weekly_rem_pct"]
        wk = f"{wk_rem:.0f}%" if _finite_num(wk_rem) else "?"
        hours = r["weekly_hours_left"]
        rst = fmt_duration_compact(hours * 3600) if _finite_num(hours) and hours > 0 else "?"
        h5_rem = r["window_5h_eff_rem_pct"]
        if not _finite_num(h5_rem):
            h5_rem = r["window_5h_rem_pct"]
        h5 = f"{h5_rem:.0f}%" if _finite_num(h5_rem) else "?"
        lam = f"{r['pool_lambda']:.2f}" if _finite_num(r["pool_lambda"]) and not unavailable else "—"

        states = []
        if expiring:
            states.append("EXPIRING")
        elif r["weekly_opportunity"] == "DEFICIT":
            states.append("DEFICIT")
        if not _finite_num(hours) or hours <= 0:
            states.append("RESET_UNKNOWN")
        if r["state"] == "CONSERVE" or r["five_hour_guard"] == "CONSERVE":
            states.append("CONSERVE")
        elif r["burst_guarded"] or r["five_hour_guard"] == "BURST_GUARDED":
            states.append("BURST_GUARDED")
        elif r["five_hour_guard"] == "UNVERIFIED":
            states.append("5H_UNVERIFIED")
        if r["state"] == "COOLDOWN":
            states.append("COOLDOWN")
        if r["allowance_unavailable"]:
            states.append("UNAVAILABLE")
        if r["gated"]:
            states.append("GATED")
        if not states:
            states.append("NORMAL")

        if expiring and not unavailable:
            ag = ",".join(r["agents"]) if r["agents"] else short_name
            rc = f" +{r['reset_credits_count']}↺" if r["reset_credits_count"] > 0 else ""
            ann = f" ann{fmt_duration_compact(r['extra_reset_hours_left'] * 3600)}" if r["announced_reset"] else ""
            head = f"▲{short_name} {wk}↻{rst}{rc}{ann}({ag})"
        else:
            head = f"⊘{short_name}" if unavailable else f"{short_name} ok"
            head += f" {wk}↻{rst}"
        segs.append(f"{head} 5h={h5} λ={lam} {'/'.join(states)}")

    gate_rule = _normalize_gate_rule(ev.get("gate_rule") or ev.get("gate_pool"))
    if gate_rule:
        only_s = f"{gate_rule['mode']}:{','.join(gate_rule['agents'])}"
    else:
        only_s = "only:off"
    segs.append(only_s)
    pending = sorted(pk for pk, info in (ev.get("pools") or {}).items()
                     if isinstance(info, dict) and info.get("refresh_pending"))
    if pending:
        segs.append("↻pending:" + ",".join(pending))
    return f"[budget {stale_prefix}{age_s}] " + " · ".join(segs)


# ---------------------------------------------------------------------------
# Ledger Recording & Manual Overrides
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Phase 1 worker ledger, pricing and outcome telemetry (no ranking feedback).
# ---------------------------------------------------------------------------

RUN_ID_RE = re.compile(r'^[A-Za-z0-9._-]+$')
OUTCOME_LABELS = fleet_metrics.OUTCOME_LABELS
WORKFLOW_ID_RE = re.compile(r'^wf_[A-Za-z0-9][A-Za-z0-9._-]{5,63}$')
WORKFLOW_STAGES = ('execute', 'review', 'fix', 'verify', 'support')
MAIN_OUTCOME_LABELS = ('clean', 'drifted', 'stalled', 'unrated')
WORKFLOW_VERDICTS = ('accepted', 'changes_required', 'rejected', 'inconclusive')
WORKFLOW_CLOSURES = ('accepted', 'abandoned', 'execution_failed', 'cancelled')
WORKFLOW_SOURCES = ('user', 'inspector', 'orchestrator')
WORKFLOW_IDLE_TTL_S = 1800.0
MAX_ACTIVE_WORKFLOWS = 64
_ACTIVE_WORKFLOW_RUN_CAP = 32
_SESSION_THINKING_RE = re.compile(r'^(?P<bare>.+)-(?P<thinking>xhigh|high|medium|low|max|minimal)$', re.IGNORECASE)
_SAFE_SESSION_ID_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$')


def valid_workflow_id(value):
    return isinstance(value, str) and bool(WORKFLOW_ID_RE.fullmatch(value))


def _workflow_metadata(*, workflow_id='', workflow_stage='', workflow_round=None,
                       depends_on=None, retry_of='', complexity_tier='',
                       orchestrator_model='', orchestrator_thinking=''):
    """Validate additive attribution before any ledger writes."""
    result = {}
    for key, value in (('workflow_id', workflow_id), ('workflow_stage', workflow_stage),
                       ('retry_of', retry_of), ('complexity_tier', complexity_tier),
                       ('orchestrator_model', orchestrator_model), ('orchestrator_thinking', orchestrator_thinking)):
        if value is None or value == '':
            continue
        if not isinstance(value, str):
            raise ValueError(f'{key} must be a string')
        result[key] = value
    if 'workflow_id' in result and not valid_workflow_id(workflow_id):
        raise ValueError('Invalid workflow_id')
    if 'workflow_stage' in result and workflow_stage not in WORKFLOW_STAGES:
        raise ValueError('Invalid workflow_stage')
    if 'retry_of' in result and not valid_run_id(retry_of):
        raise ValueError('Invalid retry_of run_id')
    if 'complexity_tier' in result and complexity_tier not in fleet_metrics.COMPLEXITY_TIERS:
        raise ValueError('Invalid complexity_tier')
    if workflow_round is not None:
        if not isinstance(workflow_round, int) or isinstance(workflow_round, bool) or workflow_round < 1:
            raise ValueError('workflow_round must be an integer >= 1')
        result['workflow_round'] = workflow_round
    if depends_on is not None:
        if not isinstance(depends_on, list) or not all(valid_run_id(rid) for rid in depends_on):
            raise ValueError('depends_on must be a list of run_id strings')
        if depends_on:
            result['depends_on'] = list(depends_on)
    return result


def _custom_role_cfg(role, budget_dir=None):
    """Custom role config for complexity floor derivation; {} fast path for canonical roles."""
    norm_role = fleet_metrics.normalize_role(role)[0]
    if not norm_role or norm_role in fleet_metrics.CANONICAL_ROLES:
        return {}
    cfg = {}
    defaults_doc = _load_json_safe(os.path.join(PLUGIN_ROOT, 'defaults', 'routing.json'), {})
    if isinstance(defaults_doc, dict) and isinstance(defaults_doc.get('custom_roles'), dict):
        base_cfg = defaults_doc['custom_roles'].get(norm_role)
        if isinstance(base_cfg, dict):
            cfg.update(base_cfg)
    paths = []
    if budget_dir:
        paths.append(os.path.join(_budget_dir(budget_dir), 'routing.json'))
    paths.append(_config_path('routing.json', 'AGY_ROUTING_CONFIG'))
    seen_paths = set()
    for path in paths:
        if not path or path in seen_paths:
            continue
        seen_paths.add(path)
        doc = _load_json_safe(path, {})
        if isinstance(doc, dict) and isinstance(doc.get('custom_roles'), dict):
            found = doc['custom_roles'].get(norm_role)
            if isinstance(found, dict):
                cfg.update(found)
    return cfg


def _complexity_record_metadata(*, role='', specialty='', complexity_tier='',
                                complexity_scheme='', complexity_source='',
                                owns_count=None, brief_chars=None, budget_dir=None):
    """Validate and build additive v1 complexity/scope provenance before ledger writes."""
    result = {}
    for key, value in (('complexity_scheme', complexity_scheme), ('complexity_source', complexity_source)):
        if value is None:
            continue
        if not isinstance(value, str):
            raise ValueError(f'{key} must be a string')
        if value:
            result[key] = value
    for key, value in (('owns_count', owns_count), ('brief_chars', brief_chars)):
        if value is None:
            continue
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError(f'{key} must be a non-negative integer')
        result[key] = value
    if complexity_tier:
        fleet_metrics.resolve_complexity(
            _custom_role_cfg(role, budget_dir=budget_dir),
            role=role, specialty=specialty, owns_count=result.get('owns_count'),
            explicit=complexity_tier, strict_floor=True)
    return result


def _delegate_depth():
    """Treat missing, malformed, and negative delegation depths as top-level."""
    try:
        return max(0, int(os.environ.get('AGENT_DELEGATE_DEPTH', '0') or 0))
    except (TypeError, ValueError):
        return 0


def valid_run_id(value):
    return isinstance(value, str) and len(value) <= 128 and bool(RUN_ID_RE.fullmatch(value)) and value not in ('.', '..')


def _ensure_budget_dir_writable(budget_dir: Optional[str] = None) -> str:
    parent = _budget_dir(budget_dir)
    os.makedirs(parent, mode=0o700, exist_ok=True)
    st = os.stat(parent)
    if not stat.S_ISDIR(st.st_mode):
        raise NotADirectoryError(f"Budget path is not a directory: {parent}")
    if (st.st_mode & 0o222) == 0 or not os.access(parent, os.R_OK | os.W_OK | os.X_OK):
        raise PermissionError(f"Budget directory is not read/write accessible: {parent}")
    return parent


def _probe_ledger_readable(path: str) -> None:
    flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0)
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        if os.path.lexists(path):
            raise OSError(f"Broken ledger symlink: {path}")
        return
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(f"Ledger path is not a regular file: {path}")
    finally:
        os.close(fd)


@contextmanager
def _defer_term_signals():
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    caught: List[int] = []
    old_handlers: Dict[int, Any] = {}
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            old_handlers[sig] = signal.getsignal(sig)
            signal.signal(sig, lambda s, _f: caught.append(s))
        except (ValueError, OSError):
            pass
    try:
        yield
    finally:
        for sig, prev in old_handlers.items():
            try:
                signal.signal(sig, prev)
            except (ValueError, OSError):
                pass
        if caught:
            os.kill(os.getpid(), caught[0])


@contextmanager
def _ledger_lock(budget_dir: Optional[str] = None):
    parent = _ensure_budget_dir_writable(budget_dir)
    fd = os.open(os.path.join(parent, '.ledger.lock'), os.O_CREAT | os.O_RDWR | getattr(os, 'O_NOFOLLOW', 0), 0o600)
    try:
        os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


_USAGE_COUNTERS = frozenset({'in_uncached', 'in_total', 'cache_read', 'cache_write', 'out', 'reasoning'})


def _sanitize_telemetry(value, key=''):
    """Keep bad counters unknown while preserving flags and signed exit codes."""
    counters = {'in_uncached', 'in_total', 'cache_read', 'cache_write', 'out', 'reasoning',
                'duration_s', 'duration_ms', 'dur_ms', 'at_s', 'boot_ms', 'ttft_ms',
                'model_ms', 'tool_ms', 'wall_ms', 'turns', 'step_count', 'ts',
                'started_at', 'ended_at', 'cost_usd', 'cost_api_eq', 'cost_cash', 'cache_hit_pct',
                'warm_cache_hit_pct', 'min_cache_tokens', 'prefix_tokens',
                'base_timeout_s', 'max_timeout_s', 'timeout_budget_s', 'timeout_extensions',
                'extended_s', 'execution_elapsed_s', 'extra_occupied_s', 'censor_elapsed_s',
                'last_progress_age_s'}
    if key in counters and (key in _USAGE_COUNTERS or not isinstance(value, (list, tuple, dict))):
        return value if _number(value) else None
    if isinstance(value, dict):
        clean = {k: _sanitize_telemetry(v, k) for k, v in value.items()}
        # Preserve why a counter became null; an absent cache counter is billable
        # as zero, but rejected telemetry must never silently become free usage.
        if any(k in _USAGE_COUNTERS and v is not None and not _number(v) for k, v in value.items()):
            clean['invalid_counters'] = True
        return clean
    if isinstance(value, (list, tuple)):
        return [_sanitize_telemetry(v) for v in value]
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            return value if math.isfinite(value) else None
        except OverflowError:
            return None
    return value


def _fsync_parent_dir(path: str) -> None:
    dir_fd = os.open(os.path.dirname(os.path.abspath(path)), os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def _fsync_ledger_path(path: str) -> None:
    """Ensure a previously written record and its directory entry are durable."""
    fd = os.open(path, os.O_RDWR | getattr(os, 'O_NOFOLLOW', 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    _fsync_parent_dir(path)


def _append_event_locked(filename, rec, *, budget_dir: Optional[str] = None):
    """Append and fsync while the caller holds _ledger_lock(); never acquire it recursively."""
    rec = _sanitize_telemetry(rec)
    path = os.path.join(_budget_dir(budget_dir), filename)
    existed = os.path.exists(path)
    _ensure_trailing_newline_locked(path)
    fd = os.open(path, os.O_CREAT | os.O_APPEND | os.O_WRONLY | getattr(os, 'O_NOFOLLOW', 0), 0o600)
    with os.fdopen(fd, 'a', encoding='utf-8') as f:
        os.fchmod(f.fileno(), 0o600)
        f.write(json.dumps(rec, ensure_ascii=False, allow_nan=False) + '\n')
        f.flush()
        os.fsync(f.fileno())
    if not existed:
        _fsync_parent_dir(path)
    return rec


def _append_event(filename, rec):
    with _ledger_lock():
        return _append_event_locked(filename, rec)


def _iter_ledger_lines(stream):
    """Decode each binary JSONL line independently so a torn UTF-8 tail or
    corrupt line is skipped without poisoning the rest of the ledger."""
    for raw_line in stream:
        try:
            value = json.loads(raw_line.decode('utf-8'))
            if isinstance(value, dict):
                yield _sanitize_telemetry(value)
        except (ValueError, TypeError, UnicodeError):
            continue


def _read_events(path, *, max_tail_bytes: Optional[int] = None):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | getattr(os, 'O_NOFOLLOW', 0))
        with os.fdopen(fd, 'rb') as f:
            if not stat.S_ISREG(os.fstat(f.fileno()).st_mode):
                return
            if max_tail_bytes is None:
                yield from _iter_ledger_lines(f)
                return
            f.seek(0, os.SEEK_END)
            start = max(0, f.tell() - max_tail_bytes)
            f.seek(start - 1 if start else 0)
            if start and f.read(1) != b'\n':
                f.readline(max_tail_bytes)
            yield from _iter_ledger_lines(f.read(max_tail_bytes).splitlines())
    except OSError:
        return


def _scan_ledger_records_strict(path: str) -> List[Dict[str, Any]]:
    """Read complete JSONL records, propagating filesystem OSError.

    Each complete line is decoded independently so a truncated multibyte UTF-8
    tail or corrupt line is skipped without poisoning the rest of the ledger.
    """
    records: List[Dict[str, Any]] = []
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
    except FileNotFoundError:
        if os.path.lexists(path):
            raise OSError(f"Broken ledger symlink: {path}")
        return records
    with os.fdopen(fd, 'rb') as f:
        if not stat.S_ISREG(os.fstat(f.fileno()).st_mode):
            raise OSError(f"Ledger path is not a regular file: {path}")
        for raw_line in f:
            if not raw_line.endswith(b'\n'):
                continue
            try:
                value = json.loads(raw_line.decode('utf-8'))
            except (ValueError, UnicodeError):
                continue
            if isinstance(value, dict):
                records.append(_sanitize_telemetry(value))
    return records


def load_prices():
    """Versioned USD/M-token catalog; user override is intentionally dynamic."""
    path = os.environ.get('AGY_PRICES_FILE') or os.environ.get('AGY_PRICES_CATALOG')
    if not path:
        user = _config_path('prices.json', 'AGY_PRICES_FILE')
        path = user if os.path.isfile(user) else os.path.join(PLUGIN_ROOT, 'defaults', 'prices.json')
    return _load_json_safe(os.path.expanduser(path), {'models': {}, 'pool_billing': {}})


def _number(value):
    try:
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0
    except OverflowError:
        return False


def _finite_timestamp(value):
    try:
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    except OverflowError:
        return False


def _billing_mode(pool, mode=None, prices=None):
    if mode is not None:
        return mode
    catalog = load_prices() if prices is None else prices
    configured = (catalog.get('pool_billing') or {}).get(pool)
    return (configured.get('billing_mode') if isinstance(configured, dict) else configured) or ''


def _valid_model_label(value):
    if not isinstance(value, str):
        return ''
    label = value.strip()
    return '' if not label or (label.startswith('<') and label.endswith('>')) else label


def price_usage(usage, model, pool, billing_mode=None, prices=None, at_ts=None):
    """Return (API-equivalent, cash). Subscription equivalents are never cash."""
    if not isinstance(usage, dict) or usage.get('invalid_counters') is True:
        return None, None
    model = _valid_model_label(model)
    catalog = load_prices() if prices is None else prices
    models = catalog.get('models') or {}
    rate = None
    candidates = [f'{pool}/{model}', model] if pool and '/' not in model else [model]
    for candidate in candidates:
        for prefix in sorted(models, key=len, reverse=True):
            # Provider names must not match bare model prefixes (e.g. grok-proxy/...).
            if '/' in candidate and '/' not in prefix:
                continue
            if candidate == prefix or candidate.startswith(prefix + '-') or candidate.startswith(prefix + '.'):
                rate = models[prefix]
                break
        if rate is not None:
            break
    if rate is None:
        base = model.split('/', 1)[-1]
        for prefix in sorted(models, key=lambda p: (len(p.split('/', 1)[-1]), len(p)), reverse=True):
            # Pool-specific discounts must never leak through provider-stripped fallback.
            if prefix.startswith(('agy/', 'agy-3p/')):
                continue
            short = prefix.split('/', 1)[-1]
            if any(base == name or base.startswith(name + '-') or base.startswith(name + '.')
                   for name in (prefix, short)):
                rate = models[prefix]
                break
    if usage.get('coverage') == 'none' or not isinstance(rate, dict):
        return None, None
    effective_ts = time.time() if at_ts is None else at_ts
    if not _finite_timestamp(effective_ts):
        return None, None
    schedule = rate.get('schedule')
    eligible = [entry for entry in schedule if isinstance(entry, dict)
                and _finite_timestamp(entry.get('from')) and entry['from'] <= effective_ts] if isinstance(schedule, list) else []
    if eligible:
        rate = dict(rate, **max(eligible, key=lambda entry: entry['from']))
    if usage.get('in_uncached') is None:
        total = usage.get('in_total')
        read, write = (0 if usage.get(key) is None else usage[key] for key in ('cache_read', 'cache_write'))
        if not all(_number(v) for v in (total, read, write)) or total < read + write:
            return None, None
        usage = dict(usage, in_uncached=total - read - write)
    total = usage.get('in_total')
    inputs = [usage.get('in_uncached')] + [0 if usage.get(k) is None else usage[k]
                                             for k in ('cache_read', 'cache_write')]
    if _finite_timestamp(total) and all(_number(v) for v in inputs) and total < sum(inputs):
        return None, None
    fields = {'in_uncached': 'input', 'out': 'output', 'cache_read': 'cache_read', 'cache_write': 'cache_write'}
    equivalent = 0.0
    for key, rate_key in fields.items():
        tokens = usage.get(key)
        if tokens is None and key in ('cache_read', 'cache_write'):
            tokens = 0
        if not _number(tokens) or not _number(rate.get(rate_key)):
            return None, None
        equivalent += tokens * rate[rate_key] / 1e6
    if not _number(equivalent):
        return None, None
    mode = _billing_mode(pool, billing_mode, catalog)
    return equivalent, equivalent if mode == 'api_key' else None


def _price_usage_by_model(usage_by_model, fallback_model, fallback_pool, billing_mode=None, prices=None, at_ts=None):
    """Price mixed-model runs per model bucket instead of repricing aggregate
    tokens at the final model's rate. Preserves valid precomputed bucket costs."""
    if isinstance(usage_by_model, dict):
        entries = list(usage_by_model.values())
    elif isinstance(usage_by_model, (list, tuple)):
        entries = list(usage_by_model)
    else:
        return None, None
    if not entries or not all(isinstance(entry, dict) for entry in entries):
        return None, None
    catalog = load_prices() if prices is None else prices
    api_total, cash_total, has_cash = 0.0, 0.0, False
    for entry in entries:
        usage = entry.get('usage') if isinstance(entry.get('usage'), dict) else entry
        if usage.get('invalid_counters') is True or (
                _finite_timestamp(usage.get('in_total')) and usage['in_total'] < sum(
                    usage[k] if _number(usage.get(k)) else 0
                    for k in ('in_uncached', 'cache_read', 'cache_write'))):
            return None, None  # Stored costs must never revive rejected usage.
        model = (_valid_model_label(entry.get('model'))
                 or _valid_model_label(usage.get('model')) or fallback_model)
        pool = entry.get('pool') or usage.get('pool') or fallback_pool
        api, cash = price_usage(usage, model, pool, billing_mode, catalog, at_ts=at_ts)
        if _number(entry.get('cost_api_eq')) and (pool not in ('agy', 'agy-3p') or api is None):
            api = float(entry['cost_api_eq'])
            cash = api if _billing_mode(pool, billing_mode, catalog) == 'api_key' else None
        if api is None:
            return None, None
        api_total += api
        if cash is not None:
            has_cash = True
            cash_total += cash
    return api_total, (cash_total if has_cash else None)


def _check_loop_locked(
    session_key: str = "",
    role: str = "",
    loop_key: str = "",
    window_sec: float = 3600.0,
    cur: Optional[float] = None,
) -> Dict[str, Any]:
    _ensure_budget_dir_writable()
    now_ts = time.time() if cur is None else float(cur)
    raw_win = float(window_sec)
    if not math.isfinite(raw_win):
        raise ValueError("window_sec must be finite")
    win = max(0.0, raw_win)
    cutoff = now_ts - win
    skey = str(session_key or "").strip()
    rlow = str(role or "").strip().lower()
    lkey = str(loop_key or "").strip()
    lpath = _ledger_path()
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    n = 0
    try:
        fd = os.open(lpath, flags)
    except FileNotFoundError:
        if os.path.lexists(lpath):
            raise OSError(f"Broken ledger symlink: {lpath}")
        fd = None
    if fd is not None:
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise OSError(f"Ledger path is not a regular file: {lpath}")
        except Exception:
            os.close(fd)
            raise
        with os.fdopen(fd, "r", encoding="utf-8", errors="replace") as f:
            if lkey or (rlow in ("review", "audit") and skey):
                for line in f:
                    try:
                        rec = json.loads(line)
                    except (ValueError, TypeError):
                        continue
                    if not isinstance(rec, dict):
                        continue
                    rec = _sanitize_telemetry(rec)
                    if fleet_metrics.is_observation_only(rec) or rec.get("ev") != "start":
                        continue
                    ts = rec.get("ts")
                    if not _number(ts) or float(ts) < cutoff or float(ts) > now_ts:
                        continue
                    if lkey:
                        if str(rec.get("loop_key") or "").strip() == lkey:
                            n += 1
                    elif str(rec.get("session_key") or "").strip() == skey and str(rec.get("role") or "").strip().lower() in ("review", "audit"):
                        n += 1
            else:
                f.read(1)
    status = "ok" if n < 2 else ("warn" if n == 2 else "block")
    return {
        "count": n,
        "status": status,
        "window_min": int(round(win / 60.0)),
    }


def _auto_grade_orchestrator_transitions_locked(new_rec, cur):
    """Grade only explicit, correlated handoffs while the ledger lock is held."""
    excluded_roles = ('review', 'audit', 'advisor')

    def text(rec, key):
        return str(rec.get(key) or '').strip()

    def role(rec):
        return text(rec, 'role').lower()

    def correlated(a, b):
        if any(text(a, key) and text(a, key) == text(b, key)
               for key in ('session_key', 'loop_key')):
            return True
        if text(a, 'task_id_source') == 'derived' or text(b, 'task_id_source') == 'derived':
            return False
        task = text(a, 'task_id')
        other_task = text(b, 'task_id')
        return bool(text(a, 'parent_conv_id')
                    and text(a, 'parent_conv_id') == text(b, 'parent_conv_id')
                    and task and task == other_task
                    and task != text(a, 'run_id') and other_task != text(b, 'run_id')
                    and not task.startswith('r_'))

    if (fleet_metrics.is_observation_only(new_rec)
            or role(new_rec) in excluded_roles or text(new_rec, 'mode').lower() == 'read-only'):
        return
    # _read_events tolerates a missing/unreadable ledger and partial tail lines.
    starts, ends = {}, {}
    for seq, event in enumerate(_read_events(_ledger_path(), max_tail_bytes=524288)):
        if fleet_metrics.is_observation_only(event):
            continue
        rid, ts = event.get('run_id'), event.get('ts')
        if (not valid_run_id(rid) or rid == new_rec.get('run_id')
                or not _number(ts) or not cur - 7200.0 <= ts <= cur):
            continue
        if event.get('ev') == 'start':
            starts[rid] = event
        elif event.get('ev') == 'end':
            prior = ends.get(rid)
            if prior is None or (ts, seq) >= (prior['ts'], prior['_seq']):
                ends[rid] = dict(event, _seq=seq)
    ended = []
    for rid, end in ends.items():
        prev = dict(starts.get(rid, {}))
        # Empty end placeholders must not erase start-only correlation/taxonomy.
        prev.update({key: value for key, value in end.items()
                     if not _blank_meta(value) or key not in prev})
        if correlated(prev, new_rec):
            prev.setdefault('exit_class', 'quota' if prev.get('quota_hit') else
                            ('ok' if prev.get('exit_code', 0) == 0 else 'error'))
            ended.append(prev)
    ended.sort(key=lambda rec: (rec['ts'], rec['_seq'], rec['run_id']), reverse=True)
    outcomes = load_outcomes()

    def ungraded(prev):
        return outcomes.get(prev['run_id'], {}).get('source') not in ('user', 'inspector', 'orchestrator')

    def grade(prev, label, note, evidence_kind):
        record_outcome(prev['run_id'], label, task_id=prev.get('task_id', ''),
                       source='orchestrator', note=note[:240], evidence_kind=evidence_kind,
                       now=cur, _locked=True)

    prev = next((rec for rec in ended if role(rec) not in excluded_roles), None)
    if prev is not None and ungraded(prev):
        prev_agent = text(prev, 'agent_id') or text(prev, 'agent')
        new_agent = text(new_rec, 'agent_id') or text(new_rec, 'agent')
        if (prev_agent and new_agent and prev_agent != new_agent and not prev.get('quota_hit')
                and prev.get('exit_class') not in ('ok', 'ok_extended', 'quota', 'running')):
            grade(prev, 'takeover', f"Taken over by {new_agent} run {new_rec['run_id']}",
                  'operational_takeover')
            return

    prev = next((rec for rec in ended if role(rec) not in excluded_roles
                 and text(rec, 'mode').lower() == 'write'), None)
    if (prev is not None and ungraded(prev) and not prev.get('quota_hit')
            and prev.get('exit_class') in ('ok', 'ok_extended')):
        reviewed = any(role(rec) in ('review', 'audit') and prev['ts'] < rec['ts'] < cur
                       for rec in ended)
        if (text(new_rec, 'specialty').lower() == 'audit-fix'
                or text(new_rec, 'ack_loop') or reviewed):
            grade(prev, 'rework', f"Follow-up fix run {new_rec['run_id']}", 'auto_rework')


def record_start(*, run_id, task_id='', task_id_source='', pid=None, now=None, specialty='',
                 role_source='', specialty_source='',
                 orchestrator_model='', orchestrator_thinking='', workflow_id=None,
                 workflow_stage='', workflow_round=None, depends_on=None, retry_of='', complexity_tier='',
                 loop_key='', ack_loop='',
                 check_loop=False, window_min=60.0, started_marker='',
                 owns_count=None, brief_chars=None, complexity_scheme='', complexity_source='',
                 session_policy='', session_rotate_reason='',
                 allow_auto_grade: Optional[bool] = None, budget_dir=None, **metadata):
    if allow_auto_grade is None:
        allow_auto_grade = True
    if not valid_run_id(run_id):
        raise ValueError('Invalid run_id')
    workflow = _workflow_metadata(
        workflow_id=os.environ.get('AGY_WORKFLOW_ID', '') if workflow_id is None else workflow_id,
        workflow_stage=workflow_stage, workflow_round=workflow_round, depends_on=depends_on,
        retry_of=retry_of, complexity_tier=complexity_tier,
        orchestrator_model=orchestrator_model, orchestrator_thinking=orchestrator_thinking)
    cx_meta = _complexity_record_metadata(
        role=metadata.get('role', ''), specialty=specialty, complexity_tier=complexity_tier,
        complexity_scheme=complexity_scheme, complexity_source=complexity_source,
        owns_count=owns_count, brief_chars=brief_chars, budget_dir=budget_dir)
    raw_wmin = float(window_min)
    if not math.isfinite(raw_wmin):
        raise ValueError('window_min must be finite')
    win_sec = max(0.0, raw_wmin * 60.0)
    win_min = int(round(win_sec / 60.0))
    lkey = str(loop_key or '').strip()
    aloop = str(ack_loop or '').strip()
    base_rec = dict(metadata, version=2, ev='start', run_id=run_id, task_id=task_id,
                    pid=os.getpid() if pid is None else pid)
    base_rec.update(workflow)
    base_rec.update(cx_meta)
    for key, value in (('specialty', specialty), ('role_source', role_source), ('specialty_source', specialty_source),
                       ('task_id_source', task_id_source), ('orchestrator_model', orchestrator_model),
                       ('loop_key', lkey), ('ack_loop', aloop),
                       ('session_policy', str(session_policy or '').strip()),
                       ('session_rotate_reason', str(session_rotate_reason or '').strip())):
        if value:
            base_rec[key] = value
    if 'agent' in base_rec:
        base_rec['agent_id'] = base_rec.pop('agent')
    base_rec['billing_mode'] = _billing_mode(base_rec.get('pool', ''), base_rec.get('billing_mode') or None)
    marker_path = str(started_marker or '').strip()

    with _ledger_lock():
        cur = time.time() if now is None else float(now)
        rec = _sanitize_telemetry(dict(base_rec, ts=cur))
        if check_loop:
            loop_res = _check_loop_locked(
                session_key=str(rec.get('session_key') or ''),
                role=str(rec.get('role') or ''),
                loop_key=lkey,
                window_sec=win_sec,
                cur=cur,
            )
            count = int(loop_res['count'])
            status = str(loop_res['status'])
            win_min = int(loop_res['window_min'])
            if status == 'block' and not aloop:
                return {'ok': False, 'status': 'block', 'count': count, 'window_min': win_min}
        else:
            _probe_ledger_readable(_ledger_path())
            count = 0
            status = 'ok'

        mtmp = None
        if marker_path:
            real_budget = os.path.realpath(_budget_dir())
            real_marker = os.path.realpath(marker_path)
            real_parent = os.path.realpath(os.path.dirname(marker_path) or '.')
            if (not marker_path.endswith('.started') or os.path.lexists(marker_path)
                    or os.path.commonpath((real_budget, real_marker)) == real_budget
                    or real_parent == real_budget):
                raise ValueError('started_marker must be a new .started file outside the budget directory')
            mfd, mtmp = tempfile.mkstemp(prefix='.started.', suffix='.tmp', dir=real_parent)
            try:
                with os.fdopen(mfd, 'w', encoding='utf-8') as mf:
                    mf.write(f'{run_id}\n')
                    mf.flush()
            except Exception:
                try:
                    os.unlink(mtmp)
                except OSError:
                    pass
                raise

        try:
            with _defer_term_signals():
                _append_event_locked('ledger.jsonl', rec)
                if allow_auto_grade is True:
                    try:
                        _auto_grade_orchestrator_transitions_locked(rec, cur)
                    except (OSError, ValueError) as exc:
                        print(f'agent-budget: auto-grading warning: {exc}', file=sys.stderr)
                try:
                    _track_active_workflow_run_locked(rec, cur, budget_dir=budget_dir)
                except Exception as exc:
                    print(f'agent-budget: active-workflow tracking warning: {exc}', file=sys.stderr)
                if mtmp is not None:
                    os.replace(mtmp, marker_path)
                    mtmp = None
        finally:
            if mtmp is not None:
                try:
                    os.unlink(mtmp)
                except OSError:
                    pass

    return dict(rec, ok=True, status=status, count=count, window_min=win_min)


def check_review_loop(
    session_key: str = "",
    role: str = "",
    loop_key: str = "",
    window_sec: float = 3600.0,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    with _ledger_lock():
        cur = time.time() if now is None else float(now)
        return _check_loop_locked(
            session_key=session_key,
            role=role,
            loop_key=loop_key,
            window_sec=window_sec,
            cur=cur,
        )


def record_outcome(run_id, label, *, task_id='', source='user', note='', now=None,
                   inspector_run_id=None, inspector_agent=None, evidence_kind=None, _locked=False):
    if _delegate_depth() >= 1 and source in ('user', 'inspector'):
        raise PermissionError('Delegated workers cannot submit user or inspector outcomes')
    if not valid_run_id(run_id) or label not in OUTCOME_LABELS:
        raise ValueError('Invalid run_id or outcome label')
    if source not in ('user', 'inspector', 'orchestrator', 'auto-exit') or not isinstance(note, str) or len(note) > 240:
        raise ValueError('Invalid source or note (maximum 240 characters)')
    if source == 'auto-exit' and label != 'fail':
        raise ValueError('Automatic outcomes may only mark failure')
    metadata = {}
    if evidence_kind is not None:
        if evidence_kind not in ('', 'artifact_assessment', 'operational_takeover', 'auto_rework'):
            raise ValueError('Invalid evidence_kind')
        metadata['evidence_kind'] = evidence_kind
    for field, value in (('inspector_run_id', inspector_run_id), ('inspector_agent', inspector_agent)):
        if value is not None:
            if (not isinstance(value, str) or not 1 <= len(value) <= 128
                    or any(ord(ch) < 32 or ord(ch) == 127 for ch in value)):
                raise ValueError(f'{field} must be a nonempty string of at most 128 characters without control characters')
            metadata[field] = value
    append = _append_event_locked if _locked else _append_event
    return append('outcomes.jsonl', dict(metadata, run_id=run_id, task_id=task_id, label=label,
                         source=source, note=note, ts=time.time() if now is None else now))


def load_outcomes():
    latest = {}
    precedence = {'auto-exit': 0, 'orchestrator': 1, 'inspector': 2, 'user': 3}
    for rec in _read_events(os.path.join(_budget_dir(), 'outcomes.jsonl')):
        source, ts = rec.get('source'), rec.get('ts')
        if (not valid_run_id(rec.get('run_id')) or rec.get('label') not in OUTCOME_LABELS
                or not isinstance(source, str) or source not in precedence
                or not _number(ts) or ts < 0
                or (source == 'auto-exit' and rec['label'] != 'fail')):
            continue
        previous = latest.get(rec['run_id'])
        if previous is None or (precedence[source], ts) >= (precedence[previous['source']], previous['ts']):
            # Append order breaks exact timestamp ties, preserving one-tap edits.
            latest[rec['run_id']] = rec
    return latest


def _validate_note(note):
    if not isinstance(note, str) or len(note) > 240:
        raise ValueError('note must be a string of at most 240 characters')


def _event_time(now=None):
    ts = time.time() if now is None else now
    if not _number(ts):
        raise ValueError('timestamp must be finite and nonnegative')
    return ts


def _validate_main_outcome(conversation_id, label, source, rated_through_updated_at, note):
    if (not isinstance(conversation_id, str) or not conversation_id.strip() or len(conversation_id) > 128
            or any(ord(ch) < 32 or ord(ch) == 127 for ch in conversation_id)):
        raise ValueError('Invalid conversation_id')
    if label not in MAIN_OUTCOME_LABELS or source != 'user':
        raise ValueError('Main outcomes require a valid label and source=user')
    if rated_through_updated_at is not None and not _number(rated_through_updated_at):
        raise ValueError('rated_through_updated_at must be finite and nonnegative')
    _validate_note(note)


def record_main_outcome(conversation_id, label, source='user', rated_through_updated_at=None, note=''):
    """Append a human main-session rating, isolated from worker outcomes."""
    if _delegate_depth() >= 1:
        raise ValueError('Child workers cannot record main outcomes (AGENT_DELEGATE_DEPTH >= 1)')
    _validate_main_outcome(conversation_id, label, source, rated_through_updated_at, note)
    ts = _event_time()
    if rated_through_updated_at is None:
        # Snapshot watermarks must be bounded even when history is unavailable.
        # A later conversation update then invalidates this rating naturally.
        rated_through_updated_at = ts
        history = _load_sibling_module('cli-history.py', 'budget_rating_history')
        scan_main = getattr(history, 'scan_agy_main_conversations', None)
        if callable(scan_main):
            from types import SimpleNamespace
            budget = sys.modules.get(__name__) or SimpleNamespace(**globals())
            try:
                conversations = scan_main(budget_mod=budget, now=ts)
                snapshot = conversations.get(conversation_id, {}) if isinstance(conversations, dict) else {}
                updated_at = snapshot.get('updated_at') if isinstance(snapshot, dict) else None
                if _number(updated_at):
                    rated_through_updated_at = updated_at
            except Exception:
                pass  # Optional history failures retain the conservative finite watermark.
    return _append_event('main_outcomes.jsonl', dict(
        conversation_id=conversation_id, label=label, source=source,
        rated_through_updated_at=rated_through_updated_at, note=note, ts=ts))


def load_main_outcomes():
    """Latest valid rating by timestamp, then append order; unrated is a tombstone."""
    latest = {}
    for rec in _read_events(_main_outcomes_path()):
        try:
            _validate_main_outcome(rec.get('conversation_id'), rec.get('label'), rec.get('source'),
                                   rec.get('rated_through_updated_at'), rec.get('note', ''))
            if not _number(rec.get('ts')):
                raise ValueError('Invalid main outcome timestamp')
        except (ValueError, TypeError):
            continue
        previous = latest.get(rec['conversation_id'])
        if previous is None or rec['ts'] >= previous['ts']:
            latest[rec['conversation_id']] = rec
    return latest


def _validate_workflow_event(rec):
    if not valid_workflow_id(rec.get('workflow_id')) or rec.get('source') not in WORKFLOW_SOURCES:
        raise ValueError('Invalid workflow_id or source')
    _validate_note(rec.get('note', ''))
    if rec.get('ev') == 'verdict':
        if rec.get('verdict') not in WORKFLOW_VERDICTS:
            raise ValueError('Invalid workflow verdict')
        review_run_id = rec.get('review_run_id', '')
        if review_run_id != '' and not valid_run_id(review_run_id):
            raise ValueError('Invalid review_run_id')
        artifacts = rec.get('artifact_run_ids')
        if not isinstance(artifacts, list) or not all(valid_run_id(rid) and not rid.startswith('-') for rid in artifacts):
            raise ValueError('artifact_run_ids must be a list of run_id strings')
        round_num = rec.get('round_num')
        if not isinstance(round_num, int) or isinstance(round_num, bool) or round_num < 1:
            raise ValueError('round_num must be an integer >= 1')
    elif rec.get('ev') == 'close':
        if rec.get('closure') not in WORKFLOW_CLOSURES:
            raise ValueError('Invalid workflow closure')
    else:
        raise ValueError('Invalid workflow event type')
    if not _number(rec.get('ts')):
        raise ValueError('Invalid workflow event timestamp')


def _validate_workflow_submission(rec):
    _validate_workflow_event(rec)
    if _delegate_depth() >= 1 and rec['source'] in ('user', 'inspector'):
        raise ValueError('Child workers cannot submit user/inspector workflow events')


def _record_workflow_event(rec):
    _validate_workflow_submission(rec)
    return _append_event('workflow_events.jsonl', rec)


def record_workflow_verdict(workflow_id, review_run_id='', artifact_run_ids=None, round_num=1,
                            verdict='accepted', source='inspector', note=''):
    return _record_workflow_event(dict(
        ev='verdict', workflow_id=workflow_id, review_run_id=review_run_id,
        artifact_run_ids=[] if artifact_run_ids is None else artifact_run_ids,
        round_num=round_num, verdict=verdict, source=source, note=note, ts=_event_time()))


def record_workflow_close(workflow_id, closure='accepted', source='orchestrator', note='', *, budget_dir=None, workspace=''):
    rec = dict(ev='close', workflow_id=workflow_id, closure=closure,
               source=source, note=note, ts=_event_time())
    _validate_workflow_submission(rec)
    norm_ws = _normalize_workflow_workspace(workspace) if workspace else ''
    with _ledger_lock(budget_dir):
        workflows = _load_active_workflows_locked(budget_dir)
        open_matches = [e for e in workflows.values() if e.get('workflow_id') == workflow_id and not e.get('closed')]
        if norm_ws:
            if any((e.get('workspace') or '') != norm_ws for e in open_matches):
                raise ValueError('workflow_id is bound to a different workspace')
        elif len({e.get('workspace') or '' for e in open_matches}) > 1:
            raise ValueError('workflow_id has conflicting open workspace bindings')
        rec = _append_event_locked('workflow_events.jsonl', rec, budget_dir=budget_dir)
        changed = False
        for entry in open_matches:
            entry['closed'] = True
            entry['last_ts'] = rec['ts']
            changed = True
        if changed:
            _save_active_workflows_locked(workflows, budget_dir)
    return rec


def load_workflow_events():
    """Preserve append order and every valid verdict/closure for round replay."""
    events = []
    for rec in _read_events(_workflow_events_path()):
        try:
            _validate_workflow_event(rec)
        except (ValueError, TypeError):
            continue
        events.append(rec)
    return events


def _active_workflows_path(budget_dir: Optional[str] = None) -> str:
    return os.path.join(_budget_dir(budget_dir), 'active-workflows.json')


def _normalize_workflow_workspace(workspace: str) -> str:
    return os.path.realpath(os.path.expanduser(workspace)) if workspace else ''


def _workflow_store_key(parent_conv_id: str, workspace: str = '') -> str:
    norm_ws = _normalize_workflow_workspace(workspace)
    return f'{parent_conv_id}::{norm_ws}' if norm_ws else parent_conv_id


def _load_active_workflows_locked(budget_dir: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """Load active workflow entries while holding _ledger_lock; corrupt/missing -> {}."""
    path = _active_workflows_path(budget_dir)
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
    except FileNotFoundError:
        return {}
    try:
        with os.fdopen(fd, 'r', encoding='utf-8') as f:
            if not stat.S_ISREG(os.fstat(f.fileno()).st_mode):
                return {}
            payload = json.load(f)
    except (OSError, ValueError, UnicodeError):
        return {}
    if not isinstance(payload, dict) or not isinstance(payload.get('workflows'), dict):
        return {}
    return {k: dict(v) for k, v in payload['workflows'].items() if isinstance(k, str) and isinstance(v, dict)}


def _save_active_workflows_locked(workflows: Dict[str, Dict[str, Any]], budget_dir: Optional[str] = None) -> None:
    """Atomically persist active-workflows.json (0600, symlink-safe) under _ledger_lock."""
    parent = _ensure_budget_dir_writable(budget_dir)
    path = os.path.join(parent, 'active-workflows.json')
    if os.path.islink(path):
        raise OSError(f'Refusing to replace symlinked active workflow store: {path}')
    fd, tmp = tempfile.mkstemp(prefix='.active-workflows.', suffix='.tmp', dir=parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            json.dump({'version': 1, 'workflows': workflows}, f, indent=2, ensure_ascii=False, allow_nan=False)
            f.write('\n')
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        _fsync_parent_dir(path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _prune_active_workflows(workflows: Dict[str, Dict[str, Any]], cur: float) -> None:
    if len(workflows) <= MAX_ACTIVE_WORKFLOWS:
        return
    def _ts(item):
        try:
            return float(item[1].get('last_ts') or 0.0)
        except (TypeError, ValueError):
            return 0.0
    removable = sorted(
        (item for item in workflows.items()
         if item[1].get('closed') or (cur - _ts(item)) > WORKFLOW_IDLE_TTL_S),
        key=_ts)
    for key, _ in removable:
        if len(workflows) <= MAX_ACTIVE_WORKFLOWS:
            break
        workflows.pop(key, None)
    if len(workflows) > MAX_ACTIVE_WORKFLOWS:
        for key, _ in sorted(workflows.items(), key=_ts)[:len(workflows) - MAX_ACTIVE_WORKFLOWS]:
            workflows.pop(key, None)


def _infer_orchestrator_from_session(parent_conv_id, *, sessions_dir=None):
    """Extract (bare_model, thinking) from <sessions_dir>/<parent_conv_id>.json without following symlinks."""
    if (not isinstance(parent_conv_id, str) or not _SAFE_SESSION_ID_RE.fullmatch(parent_conv_id)
            or parent_conv_id in ('.', '..')):
        return ('', '')
    raw_dir = os.path.expanduser(sessions_dir or os.path.join(HOME, '.gemini', 'antigravity-cli', 'sessions'))
    try:
        dfd = os.open(raw_dir, os.O_RDONLY | os.O_DIRECTORY | getattr(os, 'O_NOFOLLOW', 0))
    except OSError:
        return ('', '')
    try:
        try:
            fd = os.open(parent_conv_id + '.json', os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0), dir_fd=dfd)
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    return ('', '')
                with os.fdopen(fd, 'r', encoding='utf-8', closefd=False) as f:
                    payload = json.load(f)
            finally:
                os.close(fd)
        except (OSError, ValueError, UnicodeError):
            return ('', '')
    finally:
        os.close(dfd)
    if (not isinstance(payload, dict) or not isinstance(payload.get('conversationId'), str)
            or payload['conversationId'].strip() != parent_conv_id):
        return ('', '')
    raw = payload.get('modelId') or payload.get('model')
    if not isinstance(raw, str) or not raw.strip():
        return ('', '')
    model = raw.strip()
    match = _SESSION_THINKING_RE.fullmatch(model)
    if match:
        return (match.group('bare'), match.group('thinking').lower())
    return (model, '')


def _is_open_active_entry(entry: Any, cur: float, *, enforce_ttl: bool = True) -> bool:
    if not isinstance(entry, dict) or entry.get('closed') or not valid_workflow_id(entry.get('workflow_id')):
        return False
    if not enforce_ttl:
        return True
    last_ts = entry.get('last_ts')
    return _number(last_ts) and (cur - float(last_ts)) <= WORKFLOW_IDLE_TTL_S


def _find_workflow_key(workflows: Dict[str, Dict[str, Any]], workflow_id: str) -> Optional[str]:
    matches = [k for k, v in workflows.items() if v.get('workflow_id') == workflow_id and not v.get('closed')]
    return max(matches, key=lambda k: float(workflows[k].get('last_ts') or 0.0)) if matches else None


def _workflow_matches_cwd(entry: Dict[str, Any], norm_cwd: str) -> bool:
    workspace = entry.get('workspace') or ''
    return bool(norm_cwd and workspace and
                (norm_cwd == workspace or norm_cwd.startswith(workspace.rstrip(os.sep) + os.sep)))


def _resolve_open_entry_key(workflows: Dict[str, Dict[str, Any]], *, parent_conv_id: str,
                            workspace: str, workflow_id: str, cur: float, cwd: str = '') -> Optional[str]:
    # An explicit ID is authoritative, even after the discovery TTL or outside its workspace.
    if workflow_id:
        if not valid_workflow_id(workflow_id):
            raise ValueError('Invalid workflow_id')
        found = _find_workflow_key(workflows, workflow_id)
        if found is None:
            return None
        bound_workspace = workflows[found].get('workspace') or ''
        if workspace and bound_workspace != _normalize_workflow_workspace(workspace):
            raise ValueError('workflow_id is bound to a different workspace')
        if any(v.get('workflow_id') == workflow_id and not v.get('closed')
               and (v.get('workspace') or '') != bound_workspace for v in workflows.values()):
            raise ValueError('workflow_id has conflicting open workspace bindings')
        return found
    if not parent_conv_id:
        return None
    # Explicit workspace selection must never fall through to a different repository.
    if workspace:
        exact_key = _workflow_store_key(parent_conv_id, workspace)
        return exact_key if _is_open_active_entry(workflows.get(exact_key), cur) else None

    norm_cwd = _normalize_workflow_workspace(cwd)
    if norm_cwd:
        exact_key = _workflow_store_key(parent_conv_id, norm_cwd)
        if _is_open_active_entry(workflows.get(exact_key), cur):
            return exact_key
    candidates = [k for k, v in workflows.items()
                  if v.get('parent_conv_id') == parent_conv_id and _is_open_active_entry(v, cur)]
    cwd_matches = [k for k in candidates if _workflow_matches_cwd(workflows[k], norm_cwd)]
    if len(cwd_matches) == 1:
        return cwd_matches[0]
    if len(candidates) > 1:
        choices = '\n'.join(
            f"  {workflows[k]['workflow_id']} ({workflows[k].get('workspace') or ''}) "
            f"{workflows[k].get('last_stage') or '?'}:r{workflows[k].get('round_num', 1)}"
            f" — aw workflow done accepted --workflow {workflows[k]['workflow_id']}"
            for k in candidates)
        raise ValueError('Multiple open workflows; choose --workflow explicitly:\n' + choices)
    return candidates[0] if candidates else None


def _new_active_entry(workflow_id: str, parent_conv_id: str, norm_ws: str, cur: float) -> Dict[str, Any]:
    return {
        'workflow_id': workflow_id, 'parent_conv_id': parent_conv_id, 'workspace': norm_ws,
        'round_num': 1, 'has_review': False, 'has_execute': False, 'last_stage': '', 'awaiting_fix': False,
        'artifact_run_ids': [], 'review_run_ids': [], 'review_run_ids_by_round': {}, 'orchestrator_model': '',
        'orchestrator_thinking': '', 'opened_at': cur, 'last_ts': cur, 'closed': False,
    }


def _lookup_retry_tier(retry_of, entry=None, budget_dir=None):
    """Find an originating run's persisted tier from workflow run_tiers or recent ledger events."""
    if not retry_of or not valid_run_id(retry_of):
        return ''
    run_tiers = (entry or {}).get('run_tiers')
    if isinstance(run_tiers, dict):
        cached = run_tiers.get(retry_of)
        if cached in fleet_metrics.COMPLEXITY_TIERS:
            return cached
    events = list(_read_events(_ledger_path(budget_dir), max_tail_bytes=4 * 1024 * 1024))
    for rec in reversed(events):
        if rec.get('run_id') == retry_of and rec.get('complexity_tier') in fleet_metrics.COMPLEXITY_TIERS:
            return rec['complexity_tier']
    return ''


def _clamped_tier_for_floor(tier, floor):
    if fleet_metrics._TIER_RANK[tier] < fleet_metrics._TIER_RANK[floor]:
        return floor
    return tier


def resolve_auto_workflow(parent_conv_id, *, role='', specialty='', workspace='',
                          orchestrator_model='', orchestrator_thinking='', explicit_workflow_id='',
                          explicit_stage='', explicit_round=None, explicit_tier='',
                          owns_count: Optional[int] = None, retry_of: str = '', run_id: str = '',
                          now=None, sessions_dir=None, budget_dir=None):
    """Resolve or mint the active workflow for (parent_conv_id, workspace) and derive stage/round/tier."""
    if explicit_stage and explicit_stage not in WORKFLOW_STAGES:
        raise ValueError('Invalid workflow_stage')
    if explicit_round is not None and (not isinstance(explicit_round, int) or isinstance(explicit_round, bool)
                                       or explicit_round < 1):
        raise ValueError('explicit_round must be an integer >= 1')
    try:
        norm_role = fleet_metrics.normalize_role(role)[0]
    except Exception:
        norm_role = str(role or '').strip().lower()
    role_cfg = _custom_role_cfg(norm_role, budget_dir=budget_dir)
    explicit_res = None
    if explicit_tier:
        explicit_res = fleet_metrics.resolve_complexity(
            role_cfg, role=norm_role, specialty=specialty, owns_count=owns_count,
            explicit=explicit_tier, strict_floor=True)
    if not parent_conv_id or not isinstance(parent_conv_id, str):
        retry_tier = '' if explicit_tier else _lookup_retry_tier(retry_of, None, budget_dir)
        if retry_tier:
            floor = fleet_metrics.resolve_complexity(role_cfg, role=norm_role)['floor']
            passthrough_tier = _clamped_tier_for_floor(retry_tier, floor)
            passthrough_source = 'retry_inherited'
        else:
            passthrough_tier = explicit_tier or ''
            passthrough_source = 'explicit' if explicit_tier else ''
        if explicit_workflow_id and valid_workflow_id(explicit_workflow_id):
            norm_ws_check = _normalize_workflow_workspace(workspace)
            with _ledger_lock(budget_dir):
                workflows_check = _load_active_workflows_locked(budget_dir)
                if any(v.get('workflow_id') == explicit_workflow_id and (v.get('workspace') or '') != norm_ws_check
                       for v in workflows_check.values()):
                    raise ValueError('workflow_id is already bound to a different workspace')
        return dict(workflow_id=explicit_workflow_id or '', workflow_stage=explicit_stage or '',
                    workflow_round=explicit_round, complexity_tier=passthrough_tier,
                    complexity_source=passthrough_source,
                    complexity_scheme=fleet_metrics.COMPLEXITY_SCHEME,
                    orchestrator_model=orchestrator_model or '', orchestrator_thinking=orchestrator_thinking or '',
                    auto_assigned=False)

    cur = _event_time(now)
    norm_ws = _normalize_workflow_workspace(workspace)
    key = _workflow_store_key(parent_conv_id, norm_ws)

    with _ledger_lock(budget_dir):
        workflows = _load_active_workflows_locked(budget_dir)
        using_explicit = bool(explicit_workflow_id and valid_workflow_id(explicit_workflow_id))
        entry = None
        if using_explicit:
            wf_id = explicit_workflow_id
            if any(v.get('workflow_id') == wf_id and (v.get('workspace') or '') != norm_ws
                   for v in workflows.values()):
                raise ValueError('workflow_id is already bound to a different workspace')
            existing_key = _find_workflow_key(workflows, wf_id)
            if existing_key is not None:
                entry = dict(workflows[existing_key])
        else:
            wf_id = ''
            if _is_open_active_entry(workflows.get(key), cur):
                entry = dict(workflows[key])
                wf_id = entry['workflow_id']
        if entry is None:
            if not wf_id:
                wf_id = 'wf_' + secrets.token_hex(16)
                while _find_workflow_key(workflows, wf_id) is not None:
                    wf_id = 'wf_' + secrets.token_hex(16)
            entry = _new_active_entry(wf_id, parent_conv_id, norm_ws, cur)

        if explicit_stage:
            stage = explicit_stage
        elif norm_role == 'review':
            stage = 'review'
        elif norm_role in ('project-coding', 'fast-task'):
            stage = 'fix' if entry.get('has_review') else 'execute'
        else:
            stage = 'support'

        # Preserve pending review across support runs; tolerate pre-awaiting_fix entries.
        awaiting_fix = bool(entry.get('awaiting_fix', entry.get('last_stage') == 'review'))
        if explicit_round is not None:
            round_num = explicit_round
        else:
            prev_round = entry.get('round_num')
            round_num = prev_round if isinstance(prev_round, int) and not isinstance(prev_round, bool) and prev_round >= 1 else 1
            if stage == 'fix' and awaiting_fix:
                round_num += 1
        if stage == 'review':
            awaiting_fix = True
        elif stage == 'fix':
            awaiting_fix = False

        complexity_scheme = fleet_metrics.COMPLEXITY_SCHEME
        retry_tier = '' if explicit_tier else _lookup_retry_tier(retry_of, entry, budget_dir)
        if explicit_tier:
            tier = explicit_res['tier']
            complexity_source = explicit_res['source']
        elif retry_tier:
            floor_tier = fleet_metrics.resolve_complexity(role_cfg, role=norm_role)['floor']
            tier = _clamped_tier_for_floor(retry_tier, floor_tier)
            complexity_source = 'retry_inherited'
        elif (stage == 'fix' and norm_role == 'project-coding'
              and entry.get('execute_complexity_tier') in fleet_metrics.COMPLEXITY_TIERS):
            inherited = entry['execute_complexity_tier']
            floor_tier = fleet_metrics._ROLE_COMPLEXITY_FLOORS['project-coding']
            if fleet_metrics._TIER_RANK[inherited] < fleet_metrics._TIER_RANK[floor_tier]:
                tier, complexity_source = floor_tier, 'derived_role'
            else:
                tier, complexity_source = inherited, 'workflow_inherited'
        elif norm_role or specialty:
            derived = fleet_metrics.resolve_complexity(
                role_cfg, role=norm_role, specialty=specialty, owns_count=owns_count)
            tier, complexity_source = derived['tier'], derived['source']
            complexity_scheme = derived['scheme']
        else:
            tier, complexity_source = '', ''

        orch_model = orchestrator_model or ''
        orch_thinking = orchestrator_thinking or ''
        if not orch_model:
            inferred_model, inferred_thinking = _infer_orchestrator_from_session(parent_conv_id, sessions_dir=sessions_dir)
            orch_model = inferred_model or entry.get('orchestrator_model', '')
            orch_thinking = orch_thinking or inferred_thinking or entry.get('orchestrator_thinking', '')

        entry.update(
            workflow_id=wf_id, parent_conv_id=parent_conv_id, workspace=norm_ws,
            last_ts=cur, last_stage=stage, round_num=round_num, awaiting_fix=awaiting_fix,
            has_review=bool(entry.get('has_review')) or stage == 'review',
            has_execute=bool(entry.get('has_execute')) or stage in ('execute', 'fix'),
            orchestrator_model=orch_model, orchestrator_thinking=orch_thinking,
            complexity_tier=tier,
        )
        if stage == 'execute' and norm_role == 'project-coding' and tier in fleet_metrics.COMPLEXITY_TIERS:
            prev_exec_tier = entry.get('execute_complexity_tier')
            if (prev_exec_tier in fleet_metrics.COMPLEXITY_TIERS
                    and fleet_metrics._TIER_RANK[prev_exec_tier] > fleet_metrics._TIER_RANK[tier]):
                entry['execute_complexity_tier'] = prev_exec_tier
            else:
                entry['execute_complexity_tier'] = tier
        if run_id and valid_run_id(run_id) and tier in fleet_metrics.COMPLEXITY_TIERS:
            run_tiers_map = dict(entry.get('run_tiers') or {})
            run_tiers_map[run_id] = tier
            entry['run_tiers'] = dict(list(run_tiers_map.items())[-64:])
        workflows[key] = entry
        _prune_active_workflows(workflows, cur)
        _save_active_workflows_locked(workflows, budget_dir)

    return dict(workflow_id=wf_id, workflow_stage=stage, workflow_round=round_num,
                complexity_tier=tier, complexity_source=complexity_source,
                complexity_scheme=complexity_scheme, orchestrator_model=orch_model,
                orchestrator_thinking=orch_thinking, auto_assigned=not bool(explicit_workflow_id))


def _track_active_workflow_run_locked(rec: Dict[str, Any], cur: float,
                                      budget_dir: Optional[str] = None) -> None:
    """Track started run_id on its active workflow; caller must hold _ledger_lock()."""
    wf_id = rec.get('workflow_id')
    stage = rec.get('workflow_stage')
    run_id = rec.get('run_id')
    if not valid_workflow_id(wf_id) or not valid_run_id(run_id) or stage not in ('execute', 'fix', 'review'):
        return
    workflows = _load_active_workflows_locked(budget_dir)
    wf_key = _find_workflow_key(workflows, wf_id)
    if wf_key is None:
        return
    entry = workflows[wf_key]
    tier = rec.get('complexity_tier')
    if tier in fleet_metrics.COMPLEXITY_TIERS:
        run_tiers_map = dict(entry.get('run_tiers') or {})
        run_tiers_map[run_id] = tier
        entry['run_tiers'] = dict(list(run_tiers_map.items())[-64:])
        if (stage == 'execute' and fleet_metrics.normalize_role(rec.get('role'))[0] == 'project-coding'
                and (entry.get('execute_complexity_tier') not in fleet_metrics.COMPLEXITY_TIERS
                     or fleet_metrics._TIER_RANK[tier] > fleet_metrics._TIER_RANK[entry['execute_complexity_tier']])):
            entry['execute_complexity_tier'] = tier
    field = 'review_run_ids' if stage == 'review' else 'artifact_run_ids'
    ids = [rid for rid in entry.get(field, []) if isinstance(rid, str)]
    if run_id not in ids:
        ids.append(run_id)
    entry[field] = ids[-_ACTIVE_WORKFLOW_RUN_CAP:]
    if stage == 'review':
        rn = rec.get('workflow_round')
        if isinstance(rn, int) and not isinstance(rn, bool) and rn >= 1:
            by_round = entry.setdefault('review_run_ids_by_round', {})
            round_ids = [rid for rid in by_round.get(str(rn), []) if isinstance(rid, str)]
            if run_id not in round_ids:
                round_ids.append(run_id)
            by_round[str(rn)] = round_ids[-_ACTIVE_WORKFLOW_RUN_CAP:]
    entry['last_ts'] = cur
    _save_active_workflows_locked(workflows, budget_dir)


def complete_active_workflow(verdict='accepted', *, parent_conv_id='', workspace='', workflow_id='', cwd='',
                             closure='', review_run_id='', artifact_run_ids=None, round_num=None,
                             source='orchestrator', note='', now=None, budget_dir=None):
    """Record a review verdict for an active workflow and close it when terminal."""
    if closure and closure not in WORKFLOW_CLOSURES:
        raise ValueError('Invalid workflow closure')
    cur = _event_time(now)
    with _ledger_lock(budget_dir):
        workflows = _load_active_workflows_locked(budget_dir)
        wf_key = _resolve_open_entry_key(workflows, parent_conv_id=parent_conv_id,
                                         workspace=workspace, workflow_id=workflow_id, cur=cur, cwd=cwd)
        if wf_key is None:
            raise ValueError('No active open workflow found')
        entry = workflows[wf_key]
        wf_id = entry['workflow_id']
        bound_workspace = entry.get('workspace') or ''
        if any(v.get('workflow_id') == wf_id and not v.get('closed')
               and (v.get('workspace') or '') != bound_workspace for v in workflows.values()):
            raise ValueError('workflow_id has conflicting workspace bindings')
        rn = round_num if round_num is not None else entry.get('round_num', 1)
        round_reviews = (entry.get('review_run_ids_by_round') or {}).get(str(rn)) or []
        rev_id = review_run_id or (round_reviews[-1] if round_reviews else '')
        arts = list(entry.get('artifact_run_ids') or []) if artifact_run_ids is None else list(artifact_run_ids)

        verdict_rec = None
        close_rec = None
        if verdict == 'abandoned':
            verdict = ''
            closure = closure or 'abandoned'
        elif verdict not in WORKFLOW_VERDICTS:
            raise ValueError('Invalid workflow verdict')
        elif not (closure and closure != 'accepted' and verdict == 'accepted'):
            verdict_rec = dict(ev='verdict', workflow_id=wf_id, review_run_id=rev_id, artifact_run_ids=arts,
                               round_num=rn, verdict=verdict, source=source, note=note, ts=cur)

        final_closure = closure or ('accepted' if verdict == 'accepted' else 'abandoned' if verdict == 'rejected' else '')
        if final_closure:
            close_rec = dict(ev='close', workflow_id=wf_id, closure=final_closure, source=source, note=note, ts=cur)
        # Validate every event and child permission before any append, under the same lock as lookup/update.
        for rec in (verdict_rec, close_rec):
            if rec is not None:
                _validate_workflow_submission(rec)
        if verdict_rec is not None:
            verdict_rec = _append_event_locked('workflow_events.jsonl', verdict_rec, budget_dir=budget_dir)
        if close_rec is not None:
            close_rec = _append_event_locked('workflow_events.jsonl', close_rec, budget_dir=budget_dir)
            for item in workflows.values():
                if (item.get('workflow_id') == wf_id and not item.get('closed')
                        and (item.get('workspace') or '') == bound_workspace):
                    item['closed'] = True
                    item['last_ts'] = cur
            _save_active_workflows_locked(workflows, budget_dir)

    if not workflow_id and not workspace and not _workflow_matches_cwd(entry, _normalize_workflow_workspace(cwd)):
        print(f'agent-budget: resolved workflow {wf_id} ({bound_workspace})', file=sys.stderr)
    return dict(ok=True, workflow_id=wf_id, round_num=rn, review_run_id=rev_id,
                artifact_run_ids=arts, verdict=verdict_rec, close=close_rec,
                active_remaining=not bool(close_rec))


def get_active_workflow(parent_conv_id='', *, workspace='', workflow_id='', cwd='', now=None, budget_dir=None):
    """Return an open workflow, or None; ambiguous discovery raises ValueError."""
    if not workflow_id and (not parent_conv_id or not isinstance(parent_conv_id, str)):
        return None
    cur = _event_time(now)
    with _ledger_lock(budget_dir):
        workflows = _load_active_workflows_locked(budget_dir)
        wf_key = _resolve_open_entry_key(workflows, parent_conv_id=parent_conv_id,
                                         workspace=workspace, workflow_id=workflow_id, cur=cur, cwd=cwd)
        if wf_key is None:
            return None
        res = dict(workflows[wf_key])
        res.setdefault('workflow_stage', res.get('last_stage', ''))
        return res


def peek_active_workflow_id(parent_conv_id, workspace='', *, now=None, budget_dir=None):
    """Workflow id resolve_auto_workflow() would reuse right now, or '' when it would mint one.

    Strictly read-only: the store is replaced atomically, so no lock file is taken and
    neither the budget directory nor any workflow entry is created or touched.
    """
    if not parent_conv_id or not isinstance(parent_conv_id, str):
        return ''
    entry = _load_active_workflows_locked(budget_dir).get(_workflow_store_key(parent_conv_id, workspace))
    return entry['workflow_id'] if _is_open_active_entry(entry, _event_time(now)) else ''


def _pid_alive(pid):
    if not isinstance(pid, int) or pid <= 1:
        return False
    try:
        os.kill(pid, 0)
        return True
    except PermissionError:
        return True
    except OSError:
        return False


def _warm_hit(usage):
    if not isinstance(usage, dict) or usage.get('coverage') == 'none':
        return None
    total, read = usage.get('in_total'), usage.get('cache_read')
    return read / total * 100.0 if _number(total) and total > 0 and _number(read) and read <= total else None


def _run_artifact(run_id, name):
    if not valid_run_id(run_id):
        return None
    root = os.path.join(_budget_dir(), 'runs')
    run_dir = os.path.join(root, run_id)
    path = os.path.join(run_dir, name)
    if os.path.islink(root) or os.path.islink(run_dir) or os.path.islink(path):
        return None
    real_root, real_run, real_path = map(os.path.realpath, (root, run_dir, path))
    return path if (real_run != real_root and os.path.commonpath((real_root, real_run)) == real_root
                    and real_path != real_run and os.path.commonpath((real_run, real_path)) == real_run) else None


_TAXONOMY_KEYS = ('role', 'role_source', 'specialty', 'specialty_source', 'task_id_source')
_WORKFLOW_KEYS = ('workflow_id', 'workflow_stage', 'workflow_round', 'depends_on', 'retry_of',
                  'complexity_tier', 'parent_conv_id', 'orchestrator_model', 'orchestrator_thinking')
_PRESERVED_META_KEYS = _TAXONOMY_KEYS + _WORKFLOW_KEYS + (
    'complexity_scheme', 'complexity_source', 'owns_count', 'brief_chars',
    'session_policy', 'session_rotate_reason', 'native_kind', 'telemetry_only', 'native_agent_name', 'step_count')
_NATIVE_ORPHAN_CUTOFF_S = 7200.0


def _blank_meta(value):
    return value is None or value == '' or value == []


def _validate_read_workflow_meta(rec):
    """Quarantine malformed historical attribution before downstream hashing."""
    rec = dict(rec)
    corrupt = bool(rec.get('workflow_meta_corrupt'))
    for key in ('agent_id', 'thinking', 'role', 'specialty'):
        # Historical optional nulls mean an absent dimension, not a container.
        if key != 'agent_id' and key in rec and rec[key] is None:
            rec[key] = ''
        if key in rec and not isinstance(rec[key], str):
            rec['_routing_dimensions_corrupt'] = True
    for key in ('workflow_id', 'parent_conv_id'):
        if key in rec and not isinstance(rec[key], str):
            if rec[key] is not None:
                corrupt = True
                if key == 'workflow_id':
                    rec['workflow_id_corrupt'] = True
            rec[key] = ''
    if 'workflow_round' in rec and rec['workflow_round'] is not None:
        value = rec['workflow_round']
        if not isinstance(value, int) or isinstance(value, bool) or value < 1:
            rec['workflow_round'] = None
            corrupt = True
    if 'workflow_meta_conflict_ids' in rec:
        values = rec['workflow_meta_conflict_ids']
        if not isinstance(values, list) or not all(isinstance(value, str) for value in values):
            rec['workflow_meta_conflict_ids'] = []
            corrupt = True
    if corrupt:
        rec['workflow_meta_corrupt'] = True
    return rec


def _validated_usage_by_day(value):
    """Accept only compact, well-formed daily usage; never persist arbitrary payloads."""
    if not isinstance(value, list) or not value:
        return None
    result = []
    counters = ('in_uncached', 'cache_read', 'cache_write', 'in_total', 'out', 'tokens', 'turns')
    for entry in value:
        if not isinstance(entry, dict):
            return None
        try:
            date = datetime.date.fromisoformat(entry.get('date', ''))
        except (ValueError, TypeError):
            return None
        if (date.isoformat() != entry.get('date')
                or not all(isinstance(entry.get(k), str) and entry[k] for k in ('model', 'pool'))
                or not all(_number(entry.get(k)) for k in counters)
                or entry['in_total'] != sum(entry[k] for k in ('in_uncached', 'cache_read', 'cache_write'))
                or entry['tokens'] != entry['in_total'] + entry['out']
                or not isinstance(entry['turns'], int) or isinstance(entry['turns'], bool)):
            return None
        result.append({k: entry[k] for k in ('date', 'model', 'pool') + counters})
    return result


_AGY_CORRECTIONS_VERSION = 1
_AGY_CORRECTIONS_FILE = 'agy-resume-corrections.json'


def _open_budget_evidence(*components, root=None):
    """Pin directories and refuse symlinks/FIFOs at every artifact component."""
    flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, 'O_NOFOLLOW', 0)
    fd = os.open(_budget_dir() if root is None else root, flags)
    try:
        for name in components[:-1]:
            nxt = os.open(name, flags, dir_fd=fd)
            os.close(fd)
            fd = nxt
        leaf = os.open(components[-1], os.O_RDONLY | os.O_NONBLOCK
                       | getattr(os, 'O_NOFOLLOW', 0), dir_fd=fd)
        try:
            if not stat.S_ISREG(os.fstat(leaf).st_mode):
                raise ValueError('non-regular evidence')
            return os.fdopen(leaf, 'rb')
        except BaseException:
            os.close(leaf)
            raise
    finally:
        os.close(fd)


def _load_agy_corrections():
    try:
        with _open_budget_evidence(_AGY_CORRECTIONS_FILE) as stream:
            value = json.load(stream)
        if (isinstance(value, dict) and value.get('version') == _AGY_CORRECTIONS_VERSION
                and isinstance(value.get('runs'), dict)):
            return value['runs']
    except (OSError, ValueError):
        pass
    return {}


def _save_agy_corrections(corrections):
    """Derived-only index: atomic private write, optional on read-only stores."""
    fd, lock, tmp = None, None, '.agy-corrections-' + secrets.token_hex(12) + '.tmp'
    try:
        fd = os.open(_budget_dir(), os.O_RDONLY | os.O_DIRECTORY | getattr(os, 'O_NOFOLLOW', 0))
        lock = os.open('.agy-corrections.lock', os.O_CREAT | os.O_RDWR | os.O_NONBLOCK
                       | getattr(os, 'O_NOFOLLOW', 0), 0o600, dir_fd=fd)
        if not stat.S_ISREG(os.fstat(lock).st_mode):
            raise ValueError('non-regular correction lock')
        fcntl.flock(lock, fcntl.LOCK_EX)
        # Concurrent readers can discover different repairs; preserve both batches.
        corrections = dict(_load_agy_corrections(), **corrections)
        leaf = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, 'O_NOFOLLOW', 0), 0o600, dir_fd=fd)
        with os.fdopen(leaf, 'w') as stream:
            json.dump({'version': _AGY_CORRECTIONS_VERSION, 'runs': corrections}, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, _AGY_CORRECTIONS_FILE, src_dir_fd=fd, dst_dir_fd=fd)
    except (OSError, ValueError):
        pass
    finally:
        if lock is not None:
            os.close(lock)
        if fd is not None:
            try:
                os.unlink(tmp, dir_fd=fd)
            except OSError:
                pass
            os.close(fd)


def _normalize_agy_resume(row, corrections):
    """Repair legacy lifetime summaries from verified invocation-local traces only."""
    if (row.get('adapter') != 'agy' or row.get('session_mode') != 'resume'
            or row.get('usage_semantics') == 'invocation_v1' or not valid_run_id(row.get('run_id'))):
        return False
    keys = ('in_uncached', 'cache_read', 'cache_write', 'out')
    stored = row.get('usage') or {}
    if stored.get('invalid_counters') or not all(_number(stored.get(k)) for k in keys):
        return False
    fingerprint = hashlib.sha256(json.dumps(
        [row.get(k) for k in ('ts', 'turns', 'model', 'pool', 'session_id')] + [stored],
        sort_keys=True).encode()).hexdigest()
    cached = corrections.get(row['run_id'])
    usage = cached.get('usage') if isinstance(cached, dict) and cached.get('fingerprint') == fingerprint else None
    dirty = False
    def valid_delta(u):
        return (isinstance(u, dict) and all(_number(u.get(k)) and u[k] <= stored[k] for k in keys)
                and any(u[k] < stored[k] for k in keys)
                and u.get('in_total') == sum(u[k] for k in keys[:3])
                and _number(stored.get('in_total')) and u['in_total'] <= stored['in_total']
                and (u.get('reasoning') is None or (_number(u['reasoning']) and u['reasoning'] <= u['out']
                     and (not _number(stored.get('reasoning')) or u['reasoning'] <= stored['reasoning'])))
                and u.get('tokens') == u['in_total'] + u['out'])
    if not valid_delta(usage):
        turns = {}
        try:
            with _open_budget_evidence('runs', row['run_id'], 'trace.jsonl') as stream:
                for line in stream:
                    if not line.endswith(b'\n'):
                        return False
                    rec = json.loads(line)
                    if not isinstance(rec, dict):
                        return False
                    idx = rec.get('idx')
                    if rec.get('ev') == 'turn' and isinstance(idx, int) and not isinstance(idx, bool):
                        turns[idx] = rec  # Last snapshot wins, just like _detail_for_run.
        except (OSError, ValueError):
            return False
        turns = {idx: rec for idx, rec in turns.items()
                 if not rec.get('synthetic') and rec.get('usage_source') not in ('agy_result', 'result')}
        if (not turns or len(turns) != row.get('turns')
                or any(idx < 1 for idx in turns)):
            return False
        for rec in turns.values():
            u = rec.get('usage')
            if (rec.get('synthetic') or rec.get('usage_source') in ('agy_result', 'result')
                    or not _valid_model_label(rec.get('model'))
                    or not (_number(rec.get('duration_ms')) or rec.get('usage_source') == 'agy_steps')
                    or not isinstance(u, dict) or u.get('invalid_counters') or u.get('coverage') != 'full'
                    or not all(_number(u.get(k)) for k in keys)
                    or (u.get('reasoning') is not None and not _number(u['reasoning']))
                    or (u.get('reasoning') or 0) > u['out']
                    or u.get('in_total') != sum(u[k] for k in keys[:3])):
                return False
        usage = {k: sum(rec['usage'][k] for rec in turns.values()) for k in keys}
        usage.update(in_total=sum(usage[k] for k in keys[:3]),
                     reasoning=sum(rec['usage'].get('reasoning') or 0 for rec in turns.values()))
        usage['tokens'] = usage['in_total'] + usage['out']
        if not _number(usage['reasoning']) or usage['reasoning'] > usage['out'] or not valid_delta(usage):
            return False
        corrections[row['run_id']] = {'fingerprint': fingerprint, 'usage': usage}
        dirty = True
    row['usage'] = dict(usage, coverage='full')
    row.update(usage_semantics='invocation_v1', usage_source='trace_repair', tokens=usage['tokens'])
    # Any old bucket/day totals describe lifetime usage, not the repaired invocation.
    row.pop('usage_by_model', None)
    row.pop('usage_by_day', None)
    return dirty


_EXPLICIT_1M_RE = re.compile(r'(?:^|[\[\-_:])1m(?:$|[\]\-_:])')
# First match wins; anything unlisted stays unknown instead of getting an invented window.
_CONTEXT_WINDOWS = tuple((re.compile(pattern), window) for pattern, window in (
    (r'gpt-6\.1-sol|gpt-6\.3-astra|gpt-5(?:\.\d+)?-codex', 272000),
    (r'grok-4\.20(?!\d)', 1000000),
    (r'grok-4\.7(?!\d)', 500000),
    (r'k3-256k', 262144),
    (r'k3(?:\.1)?(?:-|$)|k3\.2-flash|kimi-for-coding|muse-wonder|muse-spark|gemini-', 1000000),
    (r'claude-(?:opus|sonnet)-(?:4-[6-9]|5)|(?:opus|sonnet)(?![a-z])', 1000000),
    (r'claude-|haiku(?![a-z])', 200000)))


def resolve_context_window(model_name):
    """Context window in tokens for a model id/alias, or None when it is not known."""
    name = re.sub(r'\s+', '-', _valid_model_label(model_name).lower())
    provider, _, bare = name.rpartition('/')
    window = next((size for pattern, size in _CONTEXT_WINDOWS if pattern.match(bare)), None)
    if window is None and 'openai-codex' in (bare, *provider.split('/')):
        window = 272000
    return 1000000 if window == 200000 and _EXPLICIT_1M_RE.search(bare) else window


_CONTEXT_TOKEN_KEYS = ('first_turn_tokens', 'peak_turn_tokens', 'last_turn_tokens')
_CONTEXT_TRACE_MAX_BYTES = 16 * 1024 * 1024


def _clean_context(value):
    """Keep only the well-formed context contract; None when it carries no evidence."""
    if not isinstance(value, dict):
        return None
    clean = {k: int(value[k]) if _number(value.get(k)) and value[k] > 0 else None for k in _CONTEXT_TOKEN_KEYS}
    first, peak, last = (clean[k] for k in _CONTEXT_TOKEN_KEYS)
    compacted = value.get('compacted') is True
    if peak is None and not compacted:
        return None
    source = value.get('compaction_source')
    clean.update(growth_tokens=last - first if first and last else None, compacted=compacted,
                 compaction_source=source if compacted and source in ('explicit', 'inferred') else None)
    return clean


def _is_ambiguous_run_total(turn, turn_count, run_row):
    """True when a trace's only usage row may be a whole-run total predating ``usage_scope``.

    Claude's result fallback was written only when no request had reported usage, so two
    or more usage rows are always real requests and a lone one needs its own request timing.
    """
    if turn.get('turn_start_ts') is not None or turn.get('turn_end_ts') is not None:
        return False
    usage = run_row.get('usage') if isinstance(run_row.get('usage'), dict) else {}
    run_source = run_row.get('usage_source') or usage.get('usage_source')
    if run_row.get('adapter') == 'claude' or str(run_source or '').endswith('result'):
        return True
    return (turn_count == 1 and _number(run_row.get('turns')) and run_row['turns'] > 1
            and turn['usage']['in_total'] == usage.get('in_total'))


def _context_from_turns(turns, run_row):
    """Mirror of agent-stream.summarize_turn_context for retained traces.

    Older traces lack ``usage_scope``, so run-level totals are recognized by adapter
    (codex/muse), by missing agy step evidence, or by a lone row without request provenance.
    """
    adapter = run_row.get('adapter')
    turns = [turn for turn in turns if not turn.get('synthetic')]
    explicit = any(turn.get('compaction') for turn in turns)
    requests = []
    for turn in turns:
        source = str(turn.get('usage_source') or '')
        if (adapter in ('codex', 'muse') or turn.get('usage_scope') == 'run' or source.endswith('result')
                or (adapter == 'agy' and source != 'agy_steps' and not _number(turn.get('duration_ms')))):
            continue
        usage = turn.get('usage')
        total = usage.get('in_total') if isinstance(usage, dict) else None
        if _number(total) and total > 0:
            requests.append(turn)
    if len(requests) == 1 and _is_ambiguous_run_total(requests[0], len(turns), run_row):
        requests = []
    sizes = [int(turn['usage']['in_total']) for turn in requests]
    inferred = any(prev - cur >= 20000 and cur < prev * 0.70 for prev, cur in zip(sizes, sizes[1:]))
    return _clean_context({
        'first_turn_tokens': sizes[0] if sizes else None, 'peak_turn_tokens': max(sizes, default=None),
        'last_turn_tokens': sizes[-1] if sizes else None, 'compacted': explicit or inferred,
        'compaction_source': 'explicit' if explicit else 'inferred' if inferred else None})


def context_trace_parts(run_row):
    """Budget-relative trace path components for a run, or None when unsafe/unknown."""
    rel = run_row.get('trace_rel')
    if isinstance(rel, str) and rel:
        parts = rel.split('/')
        return None if any(p in ('', '.', '..') or '\0' in p for p in parts) else parts
    rid = run_row.get('run_id')
    return ['runs', rid, 'trace.jsonl'] if valid_run_id(rid) else None


def read_trace_context(run_row, trace_root=None):
    """Derive unenriched context telemetry from one retained trace (bounded read)."""
    parts = context_trace_parts(run_row)
    if not parts:
        return None
    try:
        with _open_budget_evidence(*parts, root=trace_root) as stream:
            raw = stream.read(_CONTEXT_TRACE_MAX_BYTES + 1)
    except (OSError, ValueError):
        return None
    if len(raw) > _CONTEXT_TRACE_MAX_BYTES:
        return None
    turns = {}
    for rec in _iter_ledger_lines(raw.splitlines()):
        idx = rec.get('idx')
        if rec.get('ev') == 'turn' and isinstance(idx, int) and not isinstance(idx, bool):
            turns[idx] = rec  # Last snapshot wins, just like _detail_for_run.
    return _context_from_turns([turns[idx] for idx in sorted(turns)], run_row)


def enrich_context(context, run_row):
    """Attach window utilization and policy state to raw context telemetry."""
    clean = _clean_context(context)
    if clean is None:
        return None
    requested, resolved = (resolve_context_window(run_row.get(k)) for k in ('model', 'model_resolved'))
    # Resolved ids drop the "[1m]" marker that only the requested alias carries.
    window = requested if requested == 1000000 and resolved == 200000 else resolved or requested
    peak = clean['peak_turn_tokens']
    soft = min(120000, int(0.45 * window)) if window else 120000
    high = min(220000, int(0.70 * window)) if window else 220000
    if clean['compacted']:
        tone, state = 'bad', 'compacted'
    elif peak >= high:
        tone, state = 'bad', 'hard_high'
    elif peak >= soft:
        tone, state = 'warn', 'soft_high'
    else:
        tone, state = 'ok', 'healthy'
    clean.update(window_tokens=window, window_pct=round(100.0 * peak / window, 1) if peak and window else None,
                 policy_tone=tone, policy_state=state)
    return clean


def build_context_summary(run_row, trace_root=None):
    """Context contract for one run: persisted telemetry first, retained trace second."""
    if not isinstance(run_row, dict):
        return None
    return enrich_context(_clean_context(run_row.get('context')) or read_trace_context(run_row, trace_root), run_row)


def _is_timeout_run(row):
    return str(row.get('exit_class') or '').startswith('timeout') or row.get('exit_code') in (124, 142)


def _annotate_resumed_after_timeout(rows):
    """Flag resumes whose immediately preceding run on the same STATE_DIR timed out."""
    previous = {}
    for row in rows:  # oldest first
        key = row.get('session_key')
        key = key if isinstance(key, str) else ''
        prior = previous.get(key) if key else None
        row['resumed_after_timeout'] = bool(prior and row.get('session_mode') == 'resume' and _is_timeout_run(prior))
        if key:
            previous[key] = row


def load_runs(limit=200, days=None, now=None, *, max_tail_bytes: Optional[int] = None,
              infer_legacy_roles: bool = False):
    cur = time.time() if now is None else now
    merged, legacy = {}, []
    for idx, rec in enumerate(_read_events(_ledger_path(), max_tail_bytes=max_tail_bytes)):
        rec = _validate_read_workflow_meta(rec)
        if rec.get('_routing_dimensions_corrupt'):
            continue
        rid = rec.get('run_id')
        if valid_run_id(rid):
            item = merged.setdefault(rid, {})
            item['_seq'] = idx
            conflict = bool(item.get('workflow_meta_conflict') or rec.get('workflow_meta_conflict'))
            corrupt = bool(item.get('workflow_meta_corrupt') or rec.get('workflow_meta_corrupt'))
            workflow_id_corrupt = bool(item.get('workflow_id_corrupt') or rec.get('workflow_id_corrupt'))
            conflict_ids = []
            for event in (item, rec):
                for value in event.get('workflow_meta_conflict_ids', []):
                    if isinstance(value, str) and value not in conflict_ids:
                        conflict_ids.append(value)
            for key in ('workflow_id', 'parent_conv_id'):
                if (not _blank_meta(item.get(key)) and not _blank_meta(rec.get(key))
                        and item[key] != rec[key]):
                    conflict = True
                    if key == 'workflow_id':
                        for value in (item[key], rec[key]):
                            if value not in conflict_ids:
                                conflict_ids.append(value)
            if rec.get('ev') == 'start':
                # Do not let a late start erase a previously appended end.
                for key, value in rec.items():
                    item.setdefault(key, value)
                # Late starts fill blank workflow/parent fields without erasing an end.
                for key in _PRESERVED_META_KEYS:
                    if _blank_meta(item.get(key)) and not _blank_meta(rec.get(key)):
                        item[key] = rec[key]
                item['started_at'] = rec.get('ts')
                if 'billing_mode' in rec:
                    item['billing_mode'] = rec['billing_mode']
            else:
                persisted_mode = item.get('billing_mode')
                has_mode = 'billing_mode' in item
                # End placeholders must not erase start-only attribution or timestamps.
                preserved = {key: item[key] for key in _PRESERVED_META_KEYS + ('started_at', 'workflow_meta_conflict')
                             if not _blank_meta(item.get(key))}
                item.update(rec)
                item['ended_at'] = rec.get('ts')
                for key, value in preserved.items():
                    if _blank_meta(item.get(key)):
                        item[key] = value
                if has_mode:
                    item['billing_mode'] = persisted_mode
                item['_closed'] = True
            if conflict:
                item['workflow_meta_conflict'] = True
            if conflict_ids:
                item['workflow_meta_conflict_ids'] = conflict_ids
            if corrupt:
                item['workflow_meta_corrupt'] = True
            if workflow_id_corrupt:
                item['workflow_id_corrupt'] = True
            item.pop('_synthesized_legacy', None)
        else:
            legacy.append(dict(rec, run_id='legacy_' + str(idx + 1), version=1, _closed=True, _seq=idx,
                               ended_at=rec.get('ts'), _synthesized_legacy=True))
    outcomes, prices = load_outcomes(), load_prices()
    corrections, corrections_dirty = _load_agy_corrections(), False
    rows = []
    cutoff_date = datetime.datetime.fromtimestamp(cur).date() - datetime.timedelta(days=max(1, days) - 1) if days is not None else None
    for rec in list(merged.values()) + legacy:
        row = dict(rec)
        ts = row.get('started_at') or row.get('ts') or 0
        if not _number(ts):
            continue
        row['ts'] = ts
        try:
            row['date'] = datetime.datetime.fromtimestamp(ts).date().isoformat()
        except (OverflowError, OSError, ValueError):
            continue
        if ts > cur or (cutoff_date is not None and row['date'] < cutoff_date.isoformat()):
            continue
        closed = row.pop('_closed', False)
        if not closed:
            if row.get('adapter') == 'agy-native' or row.get('telemetry_only') is True:
                # Native subagents run inside the host process (pid=None); never probe PID liveness.
                if cur - ts > _NATIVE_ORPHAN_CUTOFF_S:
                    row['exit_class'] = 'lost'
                    row.setdefault('duration_s', None)
                else:
                    row['exit_class'] = 'running'
                    row.setdefault('duration_s', max(0, cur - ts))
            else:
                alive = _pid_alive(row.get('pid'))
                row['exit_class'] = 'running' if alive else 'lost'
                row.setdefault('duration_s', max(0, cur - ts) if alive else None)
        else:
            row.setdefault('exit_class', 'quota' if row.get('quota_hit') else ('ok' if row.get('exit_code', 0) == 0 else 'error'))
        # Keep the historical row['ts'] contract (start for paired rows, end for
        # end-only/legacy rows); explicit interval fields carry timing provenance.
        start, end = row.get('started_at'), row.get('ended_at')
        row['started_at'] = start if _number(start) else None
        row['ended_at'] = end if _number(end) else None
        row['interval_source'] = None
        if closed and _number(start) and _number(end) and end >= start:
            row['interval_source'] = 'ledger_events'
        elif closed and (not _number(start) or not _number(end)) and _number(row.get('duration_s')):
            duration = row['duration_s']
            if _number(end) and end >= duration:
                row['started_at'] = end - duration
                row['interval_source'] = 'estimated_duration'
            elif _number(start):
                row['ended_at'] = start + duration
                if _number(row['ended_at']):
                    row['interval_source'] = 'estimated_duration'
        row.setdefault('agent_id', row.get('agent', 'unknown'))
        if any(key in row and not isinstance(row[key], str)
               for key in ('agent_id', 'thinking', 'role', 'specialty')):
            continue
        for key in ('task_id', 'pool', 'adapter', 'model', 'thinking', 'preset', 'mode', 'role', 'session_mode', 'label'):
            row.setdefault(key, '')
        raw_role = row['role']
        row['role'], role_source = fleet_metrics.normalize_role(raw_role)
        if (infer_legacy_roles and row.get('_synthesized_legacy') is True and _blank_meta(raw_role)):
            row['role'], role_source = fleet_metrics.infer_legacy_role(row)
        if role_source == 'legacy_alias':
            row['role_raw'] = raw_role
        if role_source in ('legacy_alias', 'legacy_inferred') or not row['role']:
            # Derived and empty-role provenance must override stale recorded metadata.
            row['role_source'] = role_source
        else:
            # Explicit provenance from raw records is kept for non-empty roles.
            row.setdefault('role_source', role_source)
        row.pop('_synthesized_legacy', None)
        row['specialty'] = fleet_metrics.normalize_specialty(row.get('specialty', ''))
        for key in ('duration_s', 'exit_code', 'turns'):
            row.setdefault(key, None)
        row.setdefault('quota_hit', False)
        row.setdefault('usage', dict.fromkeys(('in_uncached', 'in_total', 'cache_read', 'cache_write', 'out', 'reasoning')))
        if not isinstance(row['usage'], dict):
            row['usage'] = {}
        row['usage'].setdefault('coverage', 'none')
        row = _sanitize_telemetry(row)
        corrections_dirty = _normalize_agy_resume(row, corrections) or corrections_dirty
        row['model_resolved'] = _valid_model_label(row.get('model_resolved'))
        row['model'] = _valid_model_label(row.get('model'))
        if 'context' in row:
            row['context'] = enrich_context(row['context'], row)
        row['outcome'] = outcomes.get(row['run_id'], {}).get('label', 'unrated')
        row['outcome_source'] = outcomes.get(row['run_id'], {}).get('source', '')
        row['outcome_evidence_kind'] = outcomes.get(row['run_id'], {}).get('evidence_kind')
        row['cost_api_eq'], row['cost_cash'] = price_usage(row['usage'], row.get('model_resolved') or row['model'], row['pool'], row.get('billing_mode'), prices, at_ts=ts)
        if row.get('usage_by_model'):
            row['cost_api_eq'], row['cost_cash'] = _price_usage_by_model(
                row['usage_by_model'], row.get('model_resolved') or row['model'],
                row['pool'], row.get('billing_mode'), prices, at_ts=ts)
        row['warm_cache_hit_pct'] = _warm_hit(row['usage'])
        path = _run_artifact(row['run_id'], 'trace.jsonl')
        row['has_trace'] = bool(path and os.path.isfile(path))
        rows.append(row)
    if corrections_dirty:
        _save_agy_corrections(corrections)
    rows.sort(key=lambda r: (r['ts'], r.pop('_seq', 0), r['run_id']), reverse=True)
    _annotate_resumed_after_timeout(reversed(rows))
    return rows if limit is None else rows[:max(0, limit)]


def aggregate_main_and_compositions(days=30, tier='all', provenance='explicit', now=None, combo_tier='all'):
    """Build display-only orchestration insights when the optional module exists.

    Import lazily: ledger recording, quota evaluation, and worker scorecards must
    continue to work without orchestration or main-conversation history support.
    """
    orchestration = _load_sibling_module('fleet_orchestration.py', 'budget_fleet_orchestration')
    builder = getattr(orchestration, 'build_main_insights_payload', None)
    if not callable(builder):
        return None
    history = _load_sibling_module('cli-history.py', 'budget_main_history')
    scan_main = getattr(history, 'scan_agy_main_conversations', None)
    runs = load_runs(limit=None)
    # File-based plugin imports need not register this module in sys.modules.
    from types import SimpleNamespace
    budget = sys.modules.get(__name__) or SimpleNamespace(**globals())
    conversations = scan_main(budget_mod=budget, now=now, preloaded_runs=runs) if callable(scan_main) else {}
    main_outcomes = load_main_outcomes()
    workflow_events = load_workflow_events()
    # Capture the watermark after all scans: active snapshots may advance while read.
    cur = _event_time(now)
    return builder(main_conversations=conversations, worker_runs=runs,
                   main_outcomes=main_outcomes, workflow_events=workflow_events,
                   days=days, tier=tier, provenance=provenance, complexity_tier=combo_tier, now=cur)


def load_run_detail(run_id, days=14):
    if not valid_run_id(run_id):
        return None
    cur = time.time()
    days = max(1, min(90, int(days)))
    all_runs = load_runs(limit=None, days=days, now=cur, infer_legacy_roles=True)
    run = next((r for r in all_runs if r['run_id'] == run_id), None)
    if run is None:
        run = next((r for r in load_runs(limit=None, days=None, now=cur, infer_legacy_roles=True)
                    if r['run_id'] == run_id), None)
    if run is None:
        return None
    snap = _load_json_safe(_snapshot_path(), {})
    pools = evaluate_all(snap, overrides=load_overrides(now=cur), now=cur,
                         raw_overrides=_load_raw_overrides())['pools']
    context = _load_scoring_context(dict(snap, pools=pools))
    fleet_capability = _get_fleet_capability()
    cap_catalog = fleet_capability.build_capability_catalog(all_runs, scoring_context=context, now=cur)
    run = fleet_metrics.annotate_runs_scoring([run], scoring_context=context)[0]
    run = fleet_capability.annotate_runs_capability([run], cap_catalog, scoring_context=context)[0]
    return _detail_for_run(run)


_MISS_LEVERS = {
    'telemetry_unknown': 'Enable a token/cache-capable adapter; inspect the retained raw stream.',
    'cold_start': 'Reuse the same session and stable prompt prefix for related work.',
    'below_min_prefix': 'Keep a reusable prefix above the model cache minimum; do not pad blindly.',
    'scope_changed': 'Keep tool schemas, workspace and system scope stable between turns.',
    'cold_resume': 'Resume sooner and verify the provider cache TTL and session routing.',
    'prefix_drift': 'Stabilize the leading prompt and append changes after the shared prefix.',
    'compaction': 'Preserve a stable prefix across compaction and inspect the compacted context.',
    'unexplained': 'Compare adjacent raw requests before attributing this miss to a cause.',
    'legacy_no_trace': 'Historical run predates per-turn trace telemetry; no adapter action needed.',
    'truncated_no_usage': 'Run ended early (timeout/killed/lost) before emitting its final usage frame; use --dynamic-timeout or a larger budget.',
    'running_no_turn_yet': 'Run is still in progress before completing its first turn; refresh after a turn finishes.'}

_TRUNCATED_EXIT_CLASSES = (
    'timeout_in_tool', 'timeout_generating', 'timeout_working', 'timeout_stalled',
    'timeout_active', 'timeout', 'killed', 'lost')
_TRUNCATED_EXIT_CODES = (124, 137, 142, 143)


def _missing_trace_diagnosis(run):
    run = run if isinstance(run, dict) else {}
    if run.get('exit_class') == 'running':
        reason, evidence = 'running_no_turn_yet', 'Run still in progress; first turn has not completed yet'
    elif str(run.get('run_id') or '').startswith('legacy_') and not run.get('has_trace'):
        reason, evidence = 'legacy_no_trace', 'Legacy run recorded before per-turn trace capture'
    elif run.get('exit_class') in _TRUNCATED_EXIT_CLASSES or run.get('exit_code') in _TRUNCATED_EXIT_CODES:
        reason, evidence = 'truncated_no_usage', 'Run ended early before emitting usage summary'
    else:
        reason, evidence = 'telemetry_unknown', 'No completed turn trace'
    return {'reason': reason, 'idx': None, 'evidence': evidence, 'lever': _MISS_LEVERS[reason]}


def _detail_for_run(run):
    path = _run_artifact(run['run_id'], 'trace.jsonl')
    turns, tools = {}, {}
    fallback_model = _valid_model_label(run.get('model_resolved')) or _valid_model_label(run.get('model'))
    for rec in _read_events(path) if path else []:
        dest = turns if rec.get('ev') == 'turn' else tools if rec.get('ev') == 'tool' else None
        if dest is not None and isinstance(rec.get('idx'), int):
            if dest is turns:
                rec = dict(rec, model=_valid_model_label(rec.get('model')) or fallback_model)
            dest[rec['idx']] = rec
    turns = [turns[k] for k in sorted(turns)]
    tools = [tools[k] for k in sorted(tools)]
    diagnoses = []
    levers = _MISS_LEVERS
    missing_reason = _missing_trace_diagnosis(run)['reason']
    if not turns:
        diagnoses.append(_missing_trace_diagnosis(run))
    prev_total = None
    for idx_i, turn in enumerate(turns):
        u = turn.get('usage') or {}
        hit = _warm_hit(u)
        reason = None
        if hit is None:
            no_usage = (not u) or u.get('coverage') == 'none'
            if idx_i == len(turns) - 1 and no_usage and missing_reason in ('truncated_no_usage', 'running_no_turn_yet'):
                reason = missing_reason
            else:
                reason = 'telemetry_unknown'
        elif hit < 100:
            explicit = turn.get('miss_reason')
            if explicit in levers:
                reason = explicit
            elif turn.get('min_cache_tokens') is not None and turn.get('prefix_tokens') is not None and turn['prefix_tokens'] < turn['min_cache_tokens']:
                reason = 'below_min_prefix'
            elif turn.get('scope_changed'):
                reason = 'scope_changed'
            elif turn.get('cold_resume') and run.get('session_mode') == 'resume':
                reason = 'cold_resume'
            elif turn.get('prefix_changed'):
                reason = 'prefix_drift'
            elif turn.get('compaction'):
                reason = 'compaction'
            elif turn['idx'] == 1:
                session_mode = run.get('session_mode')
                if session_mode == 'ephemeral':
                    if hit < 50:
                        reason = 'cold_start'
                elif session_mode == 'resume':
                    if hit == 0:
                        reason = 'cold_resume'
                    elif hit < 50 and (u.get('in_uncached') or 0) > 0:
                        reason = 'unexplained'
                elif (u.get('in_uncached') or 0) > 0:
                    reason = 'unexplained'
            elif (u.get('in_uncached') or 0) > 0:
                cr = u.get('cache_read') or 0
                if not (prev_total and cr > 0 and (cr >= 0.85 * prev_total or cr >= prev_total - 2048)):
                    reason = 'unexplained'
        if reason:
            # Miss cost is incremental uncached-vs-cached input, not all output spend.
            token_usage = {'in_uncached': u.get('in_uncached'), 'cache_read': 0, 'cache_write': 0,
                           'out': 0, 'coverage': u.get('coverage'), 'invalid_counters': u.get('invalid_counters')}
            run_ts = run.get('started_at') or run.get('ts')
            miss, _ = price_usage(token_usage, turn['model'], run['pool'], at_ts=run_ts)
            cached, _ = price_usage(dict(token_usage, in_uncached=0, cache_read=u.get('in_uncached')), turn['model'], run['pool'], at_ts=run_ts)
            diagnoses.append({'reason': reason, 'idx': turn['idx'], 'evidence': {'cache_hit_pct': hit, **{k: turn[k] for k in ('scope_changed', 'prefix_changed', 'compaction', 'cold_resume', 'prefix_tokens', 'min_cache_tokens') if k in turn}},
                              'lever': levers[reason], 'miss_usd': max(0, miss - cached) if miss is not None and cached is not None else None})
        if _number(u.get('in_total')) and u['in_total'] > 0:
            prev_total = u['in_total']
    order = {r: n for n, r in enumerate(levers)}
    diagnoses.sort(key=lambda r: (order[r['reason']], r['idx'] or 0))
    return {'run': run, 'turns': turns, 'tools': tools, 'miss_diagnosis': diagnoses}


def _known_sum(rows, field):
    values = [r[field] for r in rows if _number(r.get(field))]
    return sum(values) if values else None


def _percentile(values, q):
    return fleet_metrics.percentile(values, q)


def _load_scoring_context(snap=None, reg_data=None):
    """Read display-only role/tier priors; never evaluate or persist routing policy."""
    defaults = _load_json_safe(os.path.join(PLUGIN_ROOT, 'defaults', 'routing.json'), {})
    saved = _load_json_safe(_config_path('routing.json', 'AGY_ROUTING_CONFIG'), {})
    defaults = defaults if isinstance(defaults, dict) else {}
    saved = saved if isinstance(saved, dict) else {}
    routing = _load_sibling_module('agent-routing.py', 'budget_scoring_routing')
    roles = {rid: dict(cfg) for rid, cfg in routing.ROLES.items()} if routing else {}
    for source in (defaults, saved):
        customs = source.get('custom_roles')
        if isinstance(customs, dict):
            roles.update((rid, dict(cfg)) for rid, cfg in customs.items()
                         if isinstance(cfg, dict) and rid not in fleet_metrics.CANONICAL_ROLES)
    profiles = defaults.get('agent_profiles')
    profiles = profiles if isinstance(profiles, dict) else {}
    curated_profiles = profiles
    registry = (reg_data if isinstance(reg_data, dict) else
                _load_json_safe(_config_path('agents.json', 'AGY_AGENTS_REGISTRY', fallback=True), {}))
    registry = registry if isinstance(registry, dict) else {}
    agents = registry.get('agents') or {}
    routes = registry.get('routes') or {}
    effective = {}
    if callable(getattr(routing, 'effective_agent_profiles', None)):
        reg_mod = _load_sibling_module('agent-registry.py', 'agy_agent_registry_mod')
        try:
            # Reuse the read-only policy snapshot: load_policy may quarantine a
            # malformed file, which display-only scoring must never do.
            effective = routing.effective_agent_profiles(reg_mod=reg_mod, registry=registry, policy=saved)
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            effective = {}
        # Export explicit overrides, not inferred donors as curated profiles;
        # capability assessment must retain honest donor/fallback provenance.
        profiles = dict(profiles, **{aid: profile for aid, profile in effective.items()
                                    if profile.get('_profile_source') in ('user', 'user_auto')})
    tiers = {}
    for aid in profiles.keys() | agents.keys():
        agent = agents.get(aid) or {}
        profile = effective.get(aid) or profiles.get(aid) or {}
        if routing and aid in agents and aid not in effective:
            adapter = (routes.get(agent.get('route')) or {}).get('adapter', '')
            profile = routing._resolve_agent_profile(aid, agent, agents, profiles, adapter, {})
        role_tiers = profile.get('roles') or {}
        valid_tiers = [tier for tier in role_tiers.values()
                       if isinstance(tier, int) and not isinstance(tier, bool) and tier > 0]
        if valid_tiers:
            tiers[aid] = max(valid_tiers)
        for rid, cfg in roles.items():
            tiers[aid, rid] = role_tiers.get(rid, role_tiers.get(cfg.get('inherit_from'), 0))
    pools = (snap or {}).get('pools') or {}
    burn_pools = {pid for pid, rec in pools.items() if isinstance(rec, dict)
                  and rec.get('is_burn', rec.get('burn', rec.get('state') == 'EXPIRING_SURPLUS')) is True}
    return dict(roles=roles, agent_tiers=tiers, burn_pools=burn_pools,
                profiles=profiles, curated_profiles=curated_profiles, agents=agents)


def aggregate_usage(snap, *, days=14, metric='worker_minutes', pool='', role='', specialty='', mode='', outcome='', agent='', date='', now=None, reg_data=None, complexity_tier=''):
    if complexity_tier not in ('', 'all', *fleet_metrics.COMPLEXITY_TIERS):
        raise ValueError('Invalid complexity_tier')
    tier_filter = complexity_tier if complexity_tier in fleet_metrics.COMPLEXITY_TIERS else ''
    cur = time.time() if now is None else now
    days = max(1, min(90, int(days)))
    if metric not in ('worker_minutes', 'runs', 'api_eq_usd', 'cash_usd'):
        raise ValueError('Invalid metric')
    today = datetime.datetime.fromtimestamp(cur).date()
    dates = [(today - datetime.timedelta(days=i)).isoformat() for i in reversed(range(days))]
    # One complete ledger load supplies cross-window workflow membership; keep
    # the legacy calendar-day slice for capability/scoring and displayed rows.
    membership_runs = load_runs(limit=None, now=cur, infer_legacy_roles=True)
    all_runs = [r for r in membership_runs if dates[0] <= r['date'] <= dates[-1]]
    pools = evaluate_all(snap, overrides=load_overrides(now=cur), reg_data=reg_data, now=cur,
                         raw_overrides=_load_raw_overrides())['pools']
    scoring_context = _load_scoring_context(dict(snap, pools=pools), reg_data)
    fleet_capability = _get_fleet_capability()
    cap_catalog = fleet_capability.build_capability_catalog(all_runs, scoring_context=scoring_context, now=cur)
    role_filter = fleet_metrics.normalize_role_filter(role)
    specialty_filter = fleet_metrics.normalize_specialty(specialty)
    runs = [r for r in all_runs if (role_filter is None or r.get('role', '') == role_filter)
            and (not specialty_filter or r.get('specialty', '') == specialty_filter)
            and all(not value or r.get(key) == value for key, value in
                    (('pool', pool), ('mode', mode), ('outcome', outcome), ('agent_id', agent), ('date', date)))]
    def minutes(rs):
        return sum(max(0, r.get('duration_s') or 0) for r in rs) / 60.0
    def weighted(rs):
        eligible = [r['usage'] for r in rs if _warm_hit(r['usage']) is not None]
        total = sum(u['in_total'] for u in eligible)
        return sum(u['cache_read'] for u in eligible) * 100 / total if total else None
    annotated_runs = fleet_metrics.annotate_runs_scoring(runs, scoring_context=scoring_context)
    # Scoring derives legacy tiers (including owns_count / owns fallback), but
    # explicit dispatch metadata is authoritative for slicing and display.
    for raw, annotated in zip(runs, annotated_runs):
        if raw.get('complexity_tier') in fleet_metrics.COMPLEXITY_TIERS:
            annotated['complexity_tier'] = raw['complexity_tier']
    if tier_filter:
        runs = [raw for raw, annotated in zip(runs, annotated_runs)
                if annotated.get('complexity_tier') == tier_filter]
        annotated_runs = [r for r in annotated_runs if r.get('complexity_tier') == tier_filter]
    # Match the raw filtered rows on the same normalized dimensions used by
    # aggregate_efficiency; do not reconstruct slice membership from display rows.
    group_keys = (('agent_id', 'thinking'), ('agent_id', 'thinking', 'role'), ('role',))
    raw_groups = []
    for keys in group_keys:
        groups = {}
        for run in runs:
            key = tuple(fleet_metrics.normalize_role(run.get(k))[0] if k == 'role'
                        else str(run.get(k) or '') for k in keys)
            groups.setdefault(key, []).append(run)
        raw_groups.append(groups)
    runs = fleet_capability.annotate_runs_capability(annotated_runs, cap_catalog, scoring_context=scoring_context)
    rated = sum(r['outcome'] != 'unrated' for r in runs)
    covered = sum(_warm_hit(r['usage']) is not None for r in runs)
    agent_stats = fleet_metrics.aggregate_efficiency(runs, ('agent_id', 'thinking'), scoring_context=scoring_context)
    agent_role_stats = fleet_metrics.aggregate_efficiency(runs, ('agent_id', 'thinking', 'role'), scoring_context=scoring_context)
    role_stats = fleet_metrics.aggregate_efficiency(runs, ('role',), scoring_context=scoring_context)
    for rows, keys, groups in zip((agent_stats, agent_role_stats, role_stats), group_keys, raw_groups):
        for row in rows:
            key = tuple(str(row.get(k) or '') for k in keys)
            row['capability'] = fleet_capability.aggregate_group_capability(
                cap_catalog, groups.get(key, []), now=cur)
    role_source_counts = dict(Counter(r.get('role_source', 'unlabeled') for r in runs))
    role_facets, specialty_facets = fleet_metrics.build_facets(runs)
    matrix = []
    roster = (reg_data or {}).get('agents') or {}
    groups = {(r['agent_id'], r['pool']) for r in runs}
    for aid, info in roster.items():
        if not isinstance(info, dict):
            continue
        p = info.get('pool', '')
        if not (agent and aid != agent or pool and p != pool or role_filter is not None or specialty_filter or mode or outcome or date or tier_filter):
            groups.add((aid, p))
    for aid, p in sorted(groups):
        rs = [r for r in runs if r['agent_id'] == aid and r['pool'] == p]
        cost_field = 'cost_api_eq' if metric == 'api_eq_usd' else 'cost_cash'
        telemetry = any(_number(r.get(cost_field)) for r in rs) if metric in ('api_eq_usd', 'cash_usd') else any(r['usage'].get('coverage') != 'none' for r in rs)
        cells = []
        for day in dates:
            daily = [r for r in rs if r['date'] == day]
            api, cash = _known_sum(daily, 'cost_api_eq'), _known_sum(daily, 'cost_cash')
            value = minutes(daily) if metric == 'worker_minutes' else len(daily) if metric == 'runs' else api if metric == 'api_eq_usd' else cash
            supported = True if metric in ('worker_minutes', 'runs') else (value is not None if daily else telemetry)
            if not daily:
                value = 0
            cells.append({'date': day, 'value': value, 'supported': supported, 'worker_minutes': minutes(daily), 'runs': len(daily),
                          'api_eq_usd': api, 'cash_usd': cash,
                          'fails': sum(r['exit_class'] not in ('ok', 'quota', 'running') for r in daily),
                          'quota_hits': sum(bool(r.get('quota_hit')) or r.get('exit_class') == 'quota_429' for r in daily),
                          'unpriced_runs': sum(not _number(r.get('cost_api_eq')) for r in daily),
                          'outcomes': {label: sum(r['outcome'] == label for r in daily) for label in OUTCOME_LABELS}})
        values = [c['value'] for c in cells if c['supported'] and c['value'] is not None]
        matrix.append({'agent_id': aid, 'pool': p, 'total': sum(values) if values else None, 'has_telemetry': telemetry, 'cells': cells})
    pool_burn = []
    for name, rec in sorted(pools.items()):
        if rec.get('shared_account_with'):
            continue
        aliases = {name, *rec.get('shared_aliases', [])}
        aliases.update(k for k, v in pools.items() if v.get('shared_account_with') == name)
        rs = [r for r in runs if r['pool'] in aliases]
        rem, left = rec.get('weekly_rem_pct'), rec.get('weekly_hours_left')
        used = 100 - rem if _number(rem) else None
        elapsed = _pool_window_hours(rec) - left if _number(left) else None
        projected = max(0, rem - used / elapsed * left) if _number(rem) and elapsed is not None and elapsed > 0 and not rec['weekly_expired'] else None
        pool_burn.append({'pool': name, 'label': rec.get('label') or name, 'state': rec['state'],
                          'weekly_used_pct': used, 'weekly_rem_pct': rem, 'weekly_hours_left': left,
                          'projected_leftover_pct': projected, 'expired_unused': rem if rec['weekly_expired'] and not rec.get('awaiting_first_use') and not rec.get('allowance_unavailable') and not rec.get('cache_stale') and _number(rem) else None,
                          'folded_pools': sorted(aliases - {name}),
                          'window_5h_rem_pct': rec.get('window_5h_rem_pct'), 'runs_in_range': len(rs),
                          'worker_minutes_in_range': minutes(rs), 'api_eq_in_range': _known_sum(rs, 'cost_api_eq')})
    first_turns, resume_turns, all_turns, miss_counts, unexplained = [], [], [], {}, []
    for run in runs:
        detail = _detail_for_run(run) if run['has_trace'] else None
        if detail:
            for t in detail['turns']:
                all_turns.append(t)
                if t['idx'] == 1:
                    first_turns.append(t)
                    if run['session_mode'] == 'resume' and _warm_hit(t.get('usage')) is not None:
                        resume_turns.append(t)
            for diagnosis in detail['miss_diagnosis']:
                reason = diagnosis['reason']
                miss_counts[reason] = miss_counts.get(reason, 0) + 1
                if reason == 'unexplained' and diagnosis.get('miss_usd') is not None:
                    unexplained.append(diagnosis['miss_usd'])
        elif run['usage'].get('coverage') == 'none':
            reason = _missing_trace_diagnosis(run)['reason']
            miss_counts[reason] = miss_counts.get(reason, 0) + 1
    def turn_weighted(ts):
        eligible = [t['usage'] for t in ts if _warm_hit(t.get('usage')) is not None]
        total = sum(u['in_total'] for u in eligible)
        return 100 * sum(u['cache_read'] for u in eligible) / total if total else None
    requests_coverage = 100 * covered / len(runs) if runs else None
    unexplained_usd = sum(unexplained) if unexplained else None
    cache = {'warm_hit_pct': weighted(runs), 'turn1_prefix_hit_pct': turn_weighted(first_turns),
             'cold_resume_rate_pct': 100 * sum(t['usage']['cache_read'] == 0 for t in resume_turns) / len(resume_turns) if resume_turns else None,
             'coverage_requests_pct': requests_coverage, 'unexplained_miss_usd': unexplained_usd, 'miss_counts': miss_counts}
    # Additive, display-only audit: retain every original outcome and scoring weight.
    grading_audit = None
    try:
        orchestration = _load_sibling_module('fleet_orchestration.py', 'budget_grading_audit')
        if orchestration is not None:
            workflow_events = load_workflow_events()
            grading_audit = orchestration.derive_combined_outcomes(
                membership_runs, workflow_events, now=cur,
                summary_run_ids={r['run_id'] for r in runs})['summary']
    except Exception:
        # Optional audit code/data must never make legacy usage unavailable.
        pass
    return {'dates': dates, 'grading_audit': grading_audit,
            'kpis': {'worker_minutes': minutes(runs), 'runs': len(runs), 'api_eq_usd': _known_sum(runs, 'cost_api_eq'),
            'actual_cash_usd': _known_sum(runs, 'cost_cash'), 'warm_cache_hit_pct': weighted(runs),
            'cache_coverage_pct': requests_coverage, 'rated_count': rated,
            'outcome_coverage_pct': 100 * rated / len(runs) if runs else None, 'unexplained_miss_usd': unexplained_usd},
            'matrix': matrix, 'pool_burn': pool_burn, 'cache_summary': cache, 'runs': runs[:100],
            'agent_stats': agent_stats, 'agent_role_stats': agent_role_stats,
            'role_stats': role_stats, 'role_source_counts': role_source_counts,
            'role_facets': role_facets, 'specialty_facets': specialty_facets}


def build_usage_report(snap, **kwargs) -> Dict[str, Any]:
    """Usage-report entry point."""
    return aggregate_usage(snap, **kwargs)


def record_dispatch(
    *,
    agent_id: str,
    pool: str,
    adapter: str,
    model: str,
    thinking: str,
    preset: str,
    mode: str,
    duration_s: float,
    exit_code: int,
    quota_hit: bool = False,
    cost_usd: Optional[float] = None,
    now: Optional[float] = None,
    run_id: str = '', task_id: str = '', role: str = '', session_mode: str = '', session_id: str = '', label: str = '',
    task_id_source: str = '', specialty: str = '', role_source: str = '', specialty_source: str = '',
    summary_file: Optional[str] = None, trace_rel: str = '', stream_rel: str = '',
    billing_mode: Optional[str] = None,
    exit_class: str = '',
    parent_conv_id: str = '',
    orchestrator_model: str = '',
    orchestrator_thinking: str = '',
    workflow_id: str = '', workflow_stage: str = '', workflow_round: Optional[int] = None,
    depends_on: Optional[List[str]] = None, retry_of: str = '', complexity_tier: str = '',
    loop_key: str = '',
    ack_loop: str = '',
    owns_count: Optional[int] = None, brief_chars: Optional[int] = None,
    complexity_scheme: str = '', complexity_source: str = '',
    budget_dir: Optional[str] = None,
) -> Dict[str, Any]:
    workflow = _workflow_metadata(
        workflow_id=workflow_id, workflow_stage=workflow_stage, workflow_round=workflow_round,
        depends_on=depends_on, retry_of=retry_of, complexity_tier=complexity_tier,
        orchestrator_model=orchestrator_model, orchestrator_thinking=orchestrator_thinking)
    cx_meta = _complexity_record_metadata(
        role=role, specialty=specialty, complexity_tier=complexity_tier,
        complexity_scheme=complexity_scheme, complexity_source=complexity_source,
        owns_count=owns_count, brief_chars=brief_chars, budget_dir=budget_dir)
    cur = time.time() if now is None else now
    rec = {
        "ts": round(cur, 3),
        "agent_id": agent_id,
        "pool": pool,
        "adapter": adapter,
        "model": model,
        "thinking": thinking,
        "preset": preset,
        "mode": mode,
        "duration_s": round(duration_s, 2) if _number(duration_s) else None,
        "exit_code": int(exit_code),
        "quota_hit": bool(quota_hit),
        "cost_usd": cost_usd,
        "billing_mode": _billing_mode(pool, billing_mode or None),
    }
    rec.update(workflow)
    rec.update(cx_meta)
    lkey = str(loop_key or '').strip()
    aloop = str(ack_loop or '').strip()
    # Standalone (run_id-less) records persist the same role/specialty taxonomy as paired start/end events.
    for key, value in (
        ('role', role), ('specialty', specialty), ('role_source', role_source), ('specialty_source', specialty_source),
        ('task_id_source', task_id_source), ('parent_conv_id', parent_conv_id),
        ('orchestrator_model', orchestrator_model), ('loop_key', lkey), ('ack_loop', aloop),
    ):
        if value:
            rec[key] = value
    if run_id:
        if not valid_run_id(run_id):
            raise ValueError('Invalid run_id')
        summary = _load_json_safe(summary_file, {}) if summary_file else {}
        if not isinstance(summary, dict):
            summary = {}
        rec.update({k: summary[k] for k in ('usage', 'turns', 'timing', 'exit_class', 'cost_usd', 'model_resolved', 'step_count', 'usage_semantics', 'usage_source') if k in summary})
        usage_by_day = _validated_usage_by_day(summary.get('usage_by_day'))
        if usage_by_day is not None:
            rec['usage_by_day'] = usage_by_day
        context = _clean_context(summary.get('context'))
        if context is not None:
            rec['context'] = context
        resolved_sid = session_id or (summary.get('session_id') if isinstance(summary.get('session_id'), str) else '')
        rec.update(version=2, ev='end', run_id=run_id, task_id=task_id, role=role,
                   session_mode=session_mode, label=label, trace_rel=trace_rel, stream_rel=stream_rel)
        if resolved_sid:
            rec['session_id'] = resolved_sid
        if exit_class in ('auth', 'auth_error', 'network', 'install', 'missing_cli'):
            rec['exit_class'] = exit_class
        elif rec.get('exit_class') in ('auth', 'auth_error', 'network', 'install', 'missing_cli'):
            pass
        elif exit_class:
            rec['exit_class'] = exit_class
        elif quota_hit:
            rec['exit_class'] = 'quota'
        else:
            rec.setdefault('exit_class', 'ok' if exit_code == 0 else 'error')
    elif exit_class:
        rec['exit_class'] = exit_class
    if exit_code == 127:
        rec['exit_class'] = 'missing_cli'
    rec.setdefault('exit_class', 'ok' if exit_code == 0 else 'error')
    rec['cost_api_eq'], rec['cost_cash'] = price_usage(
        rec.get('usage'), rec.get('model_resolved') or model, pool,
        rec['billing_mode'], at_ts=cur)
    rec = _append_event('ledger.jsonl', rec)
    # Neutral exits (killed/cancelled/canceled/quota) are not quality evidence: never auto-fail them.
    if run_id and exit_code != 0 and not quota_hit and fleet_metrics.classify_exit_kind(rec) != 'neutral':
        record_outcome(run_id, 'fail', task_id=task_id, source='auto-exit', now=cur)

    if quota_hit and pool:
        with _overrides_lock():
            ovs = _load_overrides_for_write(cur)
            entry = dict(ovs.get(pool) or {})
            new_cd = cur + 1800.0  # conservative 30m reactive cooldown
            old_cd = entry.get("cooldown_until")
            if not isinstance(old_cd, (int, float)) or new_cd > old_cd:
                entry["cooldown_until"] = new_cd
            ovs[pool] = entry
            _atomic_write_json(_overrides_path(), ovs)
    return rec


def _ensure_trailing_newline_locked(path: str) -> None:
    """Terminate an interrupted partial JSONL line before appending under _ledger_lock()."""
    try:
        fd = os.open(path, os.O_RDWR | os.O_APPEND | getattr(os, 'O_NOFOLLOW', 0))
    except FileNotFoundError:
        return
    try:
        st = os.fstat(fd)
        if st.st_size > 0 and os.pread(fd, 1, st.st_size - 1) != b'\n':
            os.write(fd, b'\n')
            os.fsync(fd)
    finally:
        os.close(fd)


def record_native_event_once(event: str, run_id: str, payload: Dict[str, Any], *,
                             budget_dir: Optional[str] = None) -> str:
    """Idempotently record an observation-only native AGY subagent start/end pair.

    Unlike record_start/record_dispatch, this never mutates loop counters, pool
    cooldowns, or automatic outcomes; native subagents share the host process PID.
    """
    if event not in ('start', 'end'):
        raise ValueError("event must be 'start' or 'end'")
    if not valid_run_id(run_id):
        raise ValueError('Invalid run_id')
    if not isinstance(payload, dict):
        raise ValueError('payload must be a dict')

    immutable = {'run_id', 'ev', 'version', 'adapter', 'telemetry_only', 'pid',
                 'billing_mode', 'cost_cash'}
    resolved_dir = _budget_dir(budget_dir)
    ledger_path = _ledger_path(resolved_dir)
    with _ledger_lock(resolved_dir):
        _probe_ledger_readable(ledger_path)
        _ensure_trailing_newline_locked(ledger_path)
        has_start = False
        has_end = False
        start_ts = None
        for rec in _scan_ledger_records_strict(ledger_path):
            if rec.get('run_id') != run_id:
                continue
            if rec.get('ev') == 'start':
                has_start = True
                if _number(rec.get('ts')):
                    start_ts = float(rec['ts'])
            elif rec.get('ev') == 'end':
                has_end = True
            if has_start and has_end:
                break

        if event == 'start':
            if has_start or has_end:
                _fsync_ledger_path(ledger_path)
                return 'already_committed'
            cur = time.time()
            ts = payload.get('ts')
            if not _number(ts):
                ts = payload.get('started_at')
            ts = float(ts) if _number(ts) else cur
            rec = {k: v for k, v in payload.items() if k not in immutable}
            rec.update(version=2, ev='start', run_id=run_id, ts=ts,
                       adapter='agy-native', telemetry_only=True, pid=None,
                       billing_mode='subscription')
            _append_event_locked('ledger.jsonl', rec, budget_dir=resolved_dir)
            return 'committed'

        if has_end:
            _fsync_ledger_path(ledger_path)
            return 'already_committed'
        cur = time.time()
        end_ts = payload.get('ts')
        end_ts = float(end_ts) if _number(end_ts) else cur
        if not has_start:
            backfill_ts = payload.get('started_at')
            if not _number(backfill_ts):
                backfill_ts = payload.get('ts')
            if not _number(backfill_ts):
                backfill_ts = end_ts
            start_ts = min(float(backfill_ts), end_ts)
            minimal = {k: v for k, v in payload.items()
                       if k not in immutable | {'usage', 'exit_code', 'ended_at', 'duration_s', 'quota_hit'}}
            minimal.update(version=2, ev='start', run_id=run_id, ts=start_ts,
                           adapter='agy-native', telemetry_only=True, pid=None,
                           billing_mode='subscription')
            _append_event_locked('ledger.jsonl', minimal, budget_dir=resolved_dir)
        rec = {k: v for k, v in payload.items() if k not in immutable}
        rec.update(version=2, ev='end', run_id=run_id, ts=end_ts,
                   adapter='agy-native', telemetry_only=True, pid=None,
                   billing_mode='subscription', cost_cash=None)
        if not isinstance(rec.get('exit_code'), int) or isinstance(rec.get('exit_code'), bool):
            rec['exit_code'] = 0
        if not _number(rec.get('duration_s')) and _number(start_ts) and end_ts >= start_ts:
            rec['duration_s'] = round(end_ts - start_ts, 3)
        _append_event_locked('ledger.jsonl', rec, budget_dir=resolved_dir)
        return 'committed'


def set_extra_reset(
    pool: str, extra_reset_at: float, note: str = "", *,
    budget_dir: Optional[str] = None, now: Optional[float] = None,
) -> Dict[str, Any]:
    """Announce an additional reset without changing quota or cooldown overrides."""
    cur = time.time() if now is None else now
    pk = pool.strip().lower()
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,31}", pk):
        raise ValueError("invalid pool name")
    if not _finite_num(extra_reset_at) or not cur < float(extra_reset_at) <= cur + EXTRA_RESET_MAX_SEC:
        raise ValueError("extra reset must be a finite future timestamp within 14 days")
    with _overrides_lock(budget_dir):
        ovs = _load_overrides_for_write(cur, budget_dir)
        entry = dict(ovs.get(pk) or {})
        entry["extra_reset_at"] = float(extra_reset_at)
        entry["extra_reset_note"] = _extra_reset_note(note)
        ovs[pk] = entry
        _atomic_write_json(os.path.join(_budget_dir(budget_dir), "overrides.json"), ovs)
        return entry


def clear_extra_reset(
    pool: str, *, budget_dir: Optional[str] = None, now: Optional[float] = None,
) -> Dict[str, Any]:
    """Remove only an announcement, retaining manual quota and cooldown fields."""
    cur = time.time() if now is None else now
    pk = pool.strip().lower()
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,31}", pk):
        raise ValueError("invalid pool name")
    with _overrides_lock(budget_dir):
        ovs = _load_overrides_for_write(cur, budget_dir)
        entry = dict(ovs.get(pk) or {})
        entry.pop("extra_reset_at", None)
        entry.pop("extra_reset_note", None)
        if entry:
            ovs[pk] = entry
        else:
            ovs.pop(pk, None)
        _atomic_write_json(os.path.join(_budget_dir(budget_dir), "overrides.json"), ovs)
        return entry


def set_override(
    pool: str,
    *,
    weekly_rem: Optional[float] = None,
    h5_rem: Optional[float] = None,
    reset_hours: Optional[float] = None,
    cooldown_min: Optional[float] = None,
    clear: bool = False,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    cur = time.time() if now is None else now
    pk = pool.strip().lower()
    for value in (weekly_rem, h5_rem, reset_hours, cooldown_min):
        if value is not None and (isinstance(value, bool) or not math.isfinite(float(value))):
            raise ValueError('override values must be finite numbers')
    with _overrides_lock():
        ovs = _load_overrides_for_write(cur)
        if clear:
            ovs.pop(pk, None)
            _atomic_write_json(_overrides_path(), ovs)
            return {}
        entry = dict(ovs.get(pk) or {})
        if weekly_rem is not None:
            entry["weekly_rem_pct"] = _clamp(float(weekly_rem), 0.0, 100.0)
        if h5_rem is not None:
            entry["window_5h_rem_pct"] = _clamp(float(h5_rem), 0.0, 100.0)
        if reset_hours is not None:
            entry["weekly_resets_at"] = cur + max(0.0, float(reset_hours)) * 3600.0
        if cooldown_min is not None:
            entry["cooldown_until"] = cur + max(0.0, float(cooldown_min)) * 60.0
        ovs[pk] = entry
        _atomic_write_json(_overrides_path(), ovs)
        return entry


# ---------------------------------------------------------------------------
# Self-tests (100% offline synthetic fixtures; zero network calls)
# ---------------------------------------------------------------------------

def _run_pacing_tests(tests: List[Tuple[str, bool]], base_now: float) -> None:
    """Frozen fixtures B01-B17: weekly/5h curve boundaries, identity, and reservation races."""
    def check(name: str, ok: Any) -> None:
        tests.append((name, bool(ok)))

    def rec(pool="kimi", wk=80.0, hrs: Optional[float] = 60.0, h5: Optional[float] = 95.0, **extra):
        return dict({"pool": pool, "conf": "high", "exhausted": False, "fetched_at": base_now - 5,
                     "weekly_rem_pct": wk, "weekly_resets_at": base_now + hrs * 3600 if hrs is not None else None,
                     "window_5h_rem_pct": h5,
                     "window_5h_resets_at": base_now + 4 * 3600 if h5 is not None else None}, **extra)

    def classify(**kw):
        return classify_pool(rec(**kw), now=base_now)

    def lam(rem, hours, **kw):
        return weekly_pacing(rem, hours, **kw)["lambda_wk"]

    # --- Weekly curve -----------------------------------------------------------------------
    for rem, hours, expected, tolerance in (
            (100, 168, 1.0, 1e-9), (85, 120, 0.946, 0.001), (85, 96, 0.85, 1e-9), (60, 96, 0.983, 0.001),
            (80, 84, 0.85, 1e-9), (80, 72, 0.63, 0.001), (100, 71.15, 0.4407, 0.0001), (92, 45, 0.232, 0.001),
            (50, 84, 1.0, 1e-9), (65, 144, 1.0, 1e-9), (50, 144, 1.49, 0.005), (35, 144, 2.6, 1e-9),
            (8, 20, 2.6, 1e-9), (10, 3, 0.3505, 0.0001)):
        check(f"pace calibration {rem}% @ {hours}h => {expected}", abs(lam(rem, hours) - expected) <= tolerance)
    check("pace calibration 80% @ 84h starts exactly at H=84h", weekly_pacing(80, 84)["h_start_hours"] == 84.0)

    early = [classify(wk=r, hrs=h) for r, h in ((100.0, 168.0), (100.0, 150.0), (85.0, 120.0), (85.0, 96.0))]
    check("early-week nudge prices a lead without claiming expiry and keeps the ordinary day bucket",
          all(0.85 <= c["pool_lambda"] <= 1.0 and c["state"] == c["weekly_opportunity"] == "NORMAL" for c in early)
          and [c["reset_bucket"] for c in early] == [6.5, 6.0, 5.0, 4.0])

    b01, b02 = classify(wk=100.0, hrs=71.15), classify(wk=10.0, hrs=3.0)
    check("B01: 100% @ 71.15h is discounted with the expiry opportunity visible",
          abs(b01["lambda_wk"] - 0.4407) < 0.0001 and b01["weekly_opportunity"] == b01["state"] == "EXPIRING_SURPLUS")
    check("B02: 10% @ 3h tail surplus (+7.589pp) escapes low-tank conservation",
          b02["linear_net_surplus_pct"] == 7.59 and abs(b02["lambda_wk"] - 0.3505) < 0.0001
          and b02["state"] == "EXPIRING_SURPLUS" and b02["conserve_scope"] is None)
    check("B03: weekly 2% is ineligible at every horizon",
          all(classify(wk=2.0, hrs=h)["state"] == "COOLDOWN" for h in (0.5, 3.0, 100.0, None)))
    check("B04: below 4% no burn discount applies, not even for an expiring credit or announced reset",
          all(lam(r, h) >= 1.0 for r in (2.5, 3.0, 3.99) for h in (0.1, 1.0, 3.0, 48.0, 160.0))
          and lam(4.5, 1.0) < 1.0
          and all(classify(wk=2.5, hrs=1.0, **extra)["state"] != "EXPIRING_SURPLUS" for extra in (
              {}, {"reset_credits_count": 1, "reset_credits_soonest": base_now + 3600},
              {"extra_reset_at": base_now + 3600})))
    check("B05: an unknown weekly reset never earns a discount",
          all(lam(r, None) >= 1.0 for r in range(101)) and lam(100, None) == lam(30, None) == 1.0)
    check("B06: unknown reset protects a low balance (20% -> 1.53, <=12% -> 2.60)",
          abs(lam(20, None) - 1.5333) < 0.001 and abs(lam(15, None) - 1.8) < 1e-9 and lam(12, None) == 2.6
          and classify(wk=12.0, hrs=None)["state"] == "CONSERVE")
    stale = classify(wk=95.0, hrs=-1.0)
    check("nonpositive reset, unknown balance and low-confidence telemetry never burn and are marked",
          lam(95, 0) == lam(95, -5) == lam(None, 10) == 1.0 and weekly_pacing(95, 0)["weekly_status"] == "stale_reset"
          and weekly_pacing(None, 10)["weekly_status"] == "unverified" and lam(95, 10, fresh=False) == 1.0
          and stale["weekly_status"] == "unverified" and stale["pool_lambda"] == 1.0 and stale["reset_bucket"] == 3.5)

    wrong_way, largest = 0, 0.0
    for rem in range(3, 101):
        row = [lam(rem, tenth / 10.0) for tenth in range(1, 1681)]
        wrong_way += sum(b < a - 1e-9 for a, b in zip(row, row[1:]))
        largest = max([largest] + [abs(b - a) for a, b in zip(row, row[1:])])
    for tenth in range(1, 1681):
        col = [lam(rem, tenth / 10.0) for rem in range(0, 101)]
        wrong_way += sum(b > a + 1e-9 for a, b in zip(col, col[1:]))
    check("B07: 0.1h x 1pp sweep never moves lambda the wrong way and has no hourly cliff",
          wrong_way == 0 and largest < 0.1)
    check("B07: 96h, 84h and 72h crossings are continuous for every balance",
          all(abs(lam(r, h - 1e-6) - lam(r, h + 1e-6)) < 1e-4 for r in range(5, 101) for h in (96, 84, 72, 48)))
    check("low-tank conservation is continuous through 12% and 15%",
          all(abs(lam(edge - 1e-6, h) - lam(edge + 1e-6, h)) < 1e-4 for edge in (12, 15) for h in (3, 12, 20, 100)))

    # --- Five-hour blend --------------------------------------------------------------------
    def pool_lam(base, rem5, window=True):
        b, guard = five_hour_blend(window, rem5)
        return blend_pool_lambda(base, b, guard)

    check("B08: crossing 5h 50% and 20% has zero cliff and matches the frozen blend table",
          abs(pool_lam(0.13, 50.0) - 0.13) < 1e-9 and abs(pool_lam(0.13, 49.999) - 0.13) < 1e-3
          and abs(pool_lam(0.13, 40) - 0.953) < 0.001 and abs(pool_lam(0.13, 30) - 1.777) < 0.001
          and abs(pool_lam(1.0, 40) - 1.533) < 0.001 and abs(pool_lam(0.13, 20.001) - 2.6) < 1e-3)
    guarded = classify(wk=95.0, hrs=20.0, h5=40.0)
    check("a burst guard blends price without hiding the weekly opportunity",
          guarded["five_hour_guard"] == "BURST_GUARDED" and guarded["weekly_opportunity"] == "EXPIRING_SURPLUS"
          and guarded["state"] == "NORMAL" and guarded["burst_guarded"]
          and guarded["lambda_wk"] < guarded["pool_lambda"] < 2.6)
    check("B09: 5h at or below 20% conserves at lambda >= 2.60 (2% is ineligible)",
          all(classify(h5=r)["pool_lambda"] >= 2.6 and classify(h5=r)["state"] == "CONSERVE" for r in (20.0, 10.0, 2.1))
          and classify(h5=2.0)["state"] == "COOLDOWN")
    no_window = classify(h5=None)
    unread = classify(h5=None, window_5h_resets_at=base_now + 3600)
    check("B10: no 5h window means b=0; an existing window without a reading is unverified, not absent",
          no_window["five_hour_blend"] == 0.0 and no_window["five_hour_guard"] == "NONE" and no_window["pool_lambda"] < 1.0
          and unread["five_hour_guard"] == "UNVERIFIED" and unread["pool_lambda"] >= 1.0)
    b11 = classify(wk=95.0, hrs=10.0, cooldown_until=base_now + 600)
    check("B11: reactive cooldown wins over an expiring weekly pool",
          b11["state"] == "COOLDOWN" and b11["weekly_opportunity"] == "EXPIRING_SURPLUS")
    check("reset_bucket orders by urgency and demotes deficits, guards and unknown horizons",
          [reset_bucket(0.5, 0.0, h, 100.0) for h in (1.0, 25.0, 143.0, 150.0, 160.0)] == [0.0, 1.0, 5.0, 6.0, 6.5]
          and reset_bucket(1.0, 0.0, None, 80.0) == 3.5 and reset_bucket(1.0, 0.0, 0.0, None) == 3.5
          and reset_bucket(1.2, 0.0, 10.0, 80.0) == reset_bucket(0.5, 0.1, 10.0, 80.0)
          == reset_bucket(1.0, 0.0, 84.0, 40.0) == 7.0)

    # --- Canonical billing identity ---------------------------------------------------------
    linked = {"gpt-pi": rec("gpt-pi", shared_aliases=["gpt-omp"]), "gpt-omp": rec("gpt-omp", shared_account_with="gpt-pi"),
              "third": rec("third", primary="gpt-omp"), "kimi": rec("kimi")}

    def identity_error(pools, pool="a"):
        try:
            resolve_canonical_pool(pool, pools)
        except ValueError as exc:
            return str(exc)
        return ""

    check("billing identity follows primary/shared_account_with chains and keeps unrelated pools apart",
          [resolve_canonical_pool(p, linked) for p in linked] == ["gpt-pi", "gpt-pi", "gpt-pi", "kimi"]
          and resolve_canonical_pool("b", {"a": {"shared_aliases": ["b"]}, "b": {}}) == "a")
    cyclic = {"a": {"shared_account_with": "b"}, "b": {"shared_account_with": "a"}}
    check("cyclic, self, dangling, conflicting and malformed identities raise explicit ValueError",
          "cyclic" in identity_error(cyclic) and "cyclic" in identity_error({"a": {"shared_account_with": "a"}})
          and "unknown billing primary" in identity_error({"a": {"shared_account_with": "gone"}})
          and "conflicting" in identity_error({"a": {"shared_account_with": "b", "primary": "c"}, "b": {}, "c": {}})
          and "conflicting" in identity_error({"a": {}, "b": {"shared_aliases": ["a"]}, "c": {"shared_aliases": ["a"]}})
          and "invalid" in identity_error({"a": {"shared_account_with": ["b"]}}))
    cyclic_ev = evaluate_all({"collected_at": base_now, "pools": {
        "a": rec("a", shared_account_with="b"), "b": rec("b", shared_account_with="a", cooldown_until=base_now + 60)}},
        now=base_now)["pools"]
    check("read-only evaluation reports a cyclic identity without splitting the group's cooldown",
          "cyclic" in cyclic_ev["a"]["billing_identity_error"] and cyclic_ev["a"]["state"] == "COOLDOWN"
          and cyclic_ev["a"]["canonical_pool_id"] == cyclic_ev["b"]["canonical_pool_id"])

    # --- Reservations -----------------------------------------------------------------------
    children: List[subprocess.Popen] = []

    def sleeper():
        children.append(subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"]))
        return children[-1]

    def write_snapshot(td, pools, at=None):
        _atomic_write_json(os.path.join(td, "snapshot.json"),
                           {"version": 1, "collected_at": base_now - 5 if at is None else at, "pools": pools, "errors": {}})

    def pools_view(td, at):
        return evaluate_all(_load_json_safe(os.path.join(td, "snapshot.json"), {}), reservations=load_reservations(td),
                            now=at)["pools"]

    try:
        with tempfile.TemporaryDirectory() as td:
            write_snapshot(td, {k: linked[k] for k in ("gpt-pi", "gpt-omp")})
            racer = (
                "import importlib.util, json, sys\n"
                "spec = importlib.util.spec_from_file_location('racer', sys.argv[1])\n"
                "mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)\n"
                "sys.stdin.readline()\n"
                "res = mod.acquire_pool_admission(sys.argv[3], estimated_usage={'wk_pct': 30, 'h5_pct': 5},\n"
                "    owner_pid=int(sys.argv[4]), now=float(sys.argv[5]), budget_dir=sys.argv[2])\n"
                "print(json.dumps(res))\n")
            racers = [subprocess.Popen(
                [sys.executable, "-c", racer, os.path.realpath(__file__), td, ("gpt-pi", "gpt-omp")[i % 2],
                 str(os.getpid()), repr(base_now)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
                for i in range(4)]
            children.extend(racers)
            for proc in racers:  # release the barrier for all racers before collecting any of them
                proc.stdin.write("\n")
                proc.stdin.flush()
            results = [json.loads(proc.communicate(timeout=60)[0]) for proc in racers]
            view = pools_view(td, base_now)
            check("B12: concurrent processes on shared aliases never overspend the same headroom",
                  sorted(r["admitted"] for r in results) == [False, False, True, True]
                  and {r["reason"] for r in results if not r["admitted"]} == {"projected_headroom"}
                  and {r["canonical_pool_id"] for r in results} == {"gpt-pi"})
            check("both aliases expose the same reservation-adjusted balance and in-flight count",
                  all(view[p]["weekly_eff_rem_pct"] == 20.0 and view[p]["window_5h_eff_rem_pct"] == 85.0
                      and view[p]["weekly_rem_pct"] == 80.0 and view[p]["in_flight_pool_count"] == 2
                      for p in ("gpt-pi", "gpt-omp")))
            card = render_budget_card({**evaluate_all(_load_json_safe(os.path.join(td, "snapshot.json"), {}),
                                                      reservations=load_reservations(td), now=base_now)})
            check("budget card shows effective headroom and running jobs", "wk 20%" in card and "run:2" in card)

        cooled = evaluate_all({"collected_at": base_now, "pools": {k: linked[k] for k in ("gpt-pi", "gpt-omp", "kimi")}},
                              overrides={"gpt-omp": {"cooldown_until": base_now + 900}}, now=base_now)["pools"]
        check("B13: a 429 cooldown on one alias blocks its canonical siblings only",
              cooled["gpt-pi"]["state"] == cooled["gpt-omp"]["state"] == "COOLDOWN"
              and cooled["gpt-pi"]["cooldown_until"] == base_now + 900
              and cooled["gpt-pi"]["shared_cooldown_from"] == "gpt-omp" and cooled["kimi"]["state"] != "COOLDOWN")
        with tempfile.TemporaryDirectory() as td:
            write_snapshot(td, {k: linked[k] for k in ("gpt-pi", "gpt-omp")})
            _atomic_write_json(os.path.join(td, "overrides.json"), {"gpt-omp": {"cooldown_until": base_now + 900}})
            denied = acquire_pool_admission("gpt-pi", now=base_now, budget_dir=td)
            check("B13: admission through a sibling alias is denied during the cooldown",
                  not denied["admitted"] and denied["reason"] == "cooldown" and not load_reservations(td))

        with tempfile.TemporaryDirectory() as td:
            write_snapshot(td, {"kimi": rec()})
            est = {"wk_pct": 50, "h5_pct": 10}

            def admit(at=base_now, **kw):
                return acquire_pool_admission("kimi", hard_timeout_s=300, now=at, budget_dir=td, **kw)

            worker = sleeper()
            held = admit(estimated_usage=est, owner_pid=worker.pid)
            blocked = admit(estimated_usage=est)
            stored = load_reservations(td)[held["reservation_id"]]
            check("a reservation persists its full lifecycle record with an orphan TTL of timeout + 120s",
                  stored["owner_pid"] == worker.pid and stored["owner_process_start"] and stored["state"] == "active"
                  and stored["lease_until"] == base_now + 420 and stored["hard_timeout_s"] == 300
                  and stored["estimated_window_usage"] == {"wk_pct": 50.0, "h5_pct": 10.0}
                  and _orphan_ttl_s(3600) == 1800.0 and blocked["reason"] == "projected_headroom")
            late = base_now + 5000
            write_snapshot(td, {"kimi": rec()}, at=late)
            still = admit(at=late, estimated_usage=est)
            renewed = load_reservations(td)[held["reservation_id"]]
            explicit = renew_reservation_lease(held["reservation_id"], now=late + 100, budget_dir=td)
            check("B15: a live worker past its lease stays protected, auto-renewed and explicitly renewable",
                  not still["admitted"] and renewed["state"] == "active" and renewed["lease_until"] == late + 420
                  and explicit["lease_until"] == late + 520)
            worker.kill()
            worker.wait()
            check("B14: a crashed worker stops holding capacity even for read-only views",
                  pools_view(td, late)["kimi"]["weekly_eff_rem_pct"] == 80.0)
            reclaimed = admit(at=late, estimated_usage=est)
            check("B14: the next admission reclaims the crashed worker's capacity",
                  reclaimed["admitted"] and load_reservations(td)[held["reservation_id"]]["release_reason"] == "owner_dead")

            rows = load_reservations(td)
            rows[reclaimed["reservation_id"]]["owner_process_start"] = "ps:some earlier process"
            _save_reservations(rows, td)
            check("a reused PID is not mistaken for the original owner",
                  _reservation_liveness(rows[reclaimed["reservation_id"]]) == "dead"
                  and admit(at=late, estimated_usage=est)["admitted"])

        with tempfile.TemporaryDirectory() as td:
            write_snapshot(td, {"kimi": rec()})
            launcher, worker = sleeper(), sleeper()
            held = acquire_pool_admission("kimi", estimated_usage={"wk_pct": 50, "h5_pct": 10}, owner_pid=launcher.pid,
                                          now=base_now, budget_dir=td)
            attach_reservation_worker(held["reservation_id"], worker.pid, budget_dir=td)
            launcher.kill()
            launcher.wait()
            orphaned = pools_view(td, base_now)["kimi"]["weekly_eff_rem_pct"]
            unknown = dict(load_reservations(td)[held["reservation_id"]], owner_pid=None, worker_process_start=None)
            check("a surviving worker keeps capacity after its launcher dies; an unverifiable one falls back to its lease",
                  orphaned == 30.0 and _reservation_release_reason(unknown, None, base_now) is None
                  and _reservation_release_reason(unknown, None, base_now + 1801) == "lease_expired")

        with tempfile.TemporaryDirectory() as td:
            write_snapshot(td, {"gpt-pi": linked["gpt-pi"], "gpt-omp": linked["gpt-omp"]})

            def unknown_job(pool, **kw):
                return acquire_pool_admission(pool, now=base_now, budget_dir=td, **kw)

            first, deferred = unknown_job("gpt-pi"), unknown_job("gpt-omp", allow_overflow=False)
            second, third = unknown_job("gpt-omp"), unknown_job("gpt-pi")
            metered = unknown_job("gpt-pi", metered=True)
            settle_reservation(first["reservation_id"], now=base_now, budget_dir=td)
            resumed = unknown_job("gpt-pi")
            check("B16: unknown usage prefers one job, overflows to two, rejects a third and never deadlocks",
                  first["admitted"] and not first["usage_known"] and deferred["reason"] == "prefer_other_pool"
                  and second["admitted"] and third["reason"] == "unknown_usage_capacity" and resumed["admitted"])
            check("metered pay-as-you-go jobs are exempt from subscription concurrency limits", metered["admitted"])
            release_reservation(resumed["reservation_id"], now=base_now, budget_dir=td)
            check("a job that never dispatched frees its slot immediately", unknown_job("gpt-pi")["admitted"])

        with tempfile.TemporaryDirectory() as td:
            write_snapshot(td, {"kimi": rec()})
            est = {"wk_pct": 50, "h5_pct": 10}
            job = acquire_pool_admission("kimi", estimated_usage=est, now=base_now, budget_dir=td)
            settle_reservation(job["reservation_id"], actual_usage={"wk_pct": 60}, now=base_now + 100, budget_dir=td)
            lagging = pools_view(td, base_now + 110)["kimi"]
            double = acquire_pool_admission("kimi", estimated_usage=est, now=base_now + 110, budget_dir=td)
            # Another collector advancing the aggregate has not observed this pool's completed work.
            write_snapshot(td, {"kimi": rec(), "muse": rec("muse", fetched_at=base_now + 120)}, at=base_now + 120)
            unrelated = pools_view(td, base_now + 121)["kimi"]["weekly_eff_rem_pct"]
            write_snapshot(td, {"kimi": rec(wk=20.0, fetched_at=base_now + 120)}, at=base_now + 120)
            reflected = pools_view(td, base_now + 121)["kimi"]["weekly_eff_rem_pct"]
            write_snapshot(td, {"kimi": rec()})
            expired = pools_view(td, base_now + 701)["kimi"]["weekly_eff_rem_pct"]
            check("B17: settled usage keeps being subtracted until this pool's telemetry reflects it",
                  lagging["weekly_eff_rem_pct"] == 20.0 and lagging["window_5h_eff_rem_pct"] == 85.0
                  and lagging["in_flight_pool_count"] == 0 and double["reason"] == "projected_headroom"
                  and unrelated == 20.0 and reflected == 20.0)
            check("B17: telemetry lag protection is bounded at 600s", expired == 80.0)
            # A new fetch timestamp alone is not proof that the provider accounted for work.
            _save_reservations({}, td)
            write_snapshot(td, {"kimi": rec(weekly_resets_at=base_now + 10000)})
            stable = acquire_pool_admission("kimi", estimated_usage=est, now=base_now, budget_dir=td)
            settled = settle_reservation(stable["reservation_id"], now=base_now + 100, budget_dir=td)
            write_snapshot(td, {"kimi": rec(fetched_at=base_now + 102, weekly_resets_at=base_now + 10000)}, at=base_now + 102)
            unchanged = pools_view(td, base_now + 103)["kimi"]["weekly_eff_rem_pct"]
            check("L4 B17: fresh but unchanged telemetry retains estimates and all settlement baselines",
                  unchanged == 30.0 and settled["baseline_wk_rem"] == 80.0
                  and settled["baseline_h5_rem"] == 95.0
                  and settled["baseline_wk_reset_at"] == base_now + 10000
                  and "baseline_h5_reset_at" in settled)
            write_snapshot(td, {"kimi": rec(fetched_at=base_now + 104, weekly_resets_at=base_now + 20000)}, at=base_now + 104)
            check("L4 B17: an advanced reset releases pending usage without waiting for a balance drop",
                  pools_view(td, base_now + 105)["kimi"]["weekly_eff_rem_pct"] == 80.0)
            with open(_reservations_path(td), "w") as stream:
                stream.write("{torn")
            failed_closed = False
            try:
                acquire_pool_admission("kimi", now=base_now, budget_dir=td)
            except ValueError:
                failed_closed = True
            check("a corrupt reservation store fails admission closed but never breaks read-only views",
                  failed_closed and load_reservations(td) == {} and open(_reservations_path(td)).read() == "{torn")
        with tempfile.TemporaryDirectory() as td:
            write_snapshot(td, {k: linked[k] for k in ("gpt-pi", "gpt-omp")})
            probe_racer = racer.replace(
                "owner_pid=int(sys.argv[4])",
                "recovery_probe=True, probe_agent_id='sol', probe_role='review', owner_pid=int(sys.argv[4])")
            racers = [subprocess.Popen(
                [sys.executable, "-c", probe_racer, os.path.realpath(__file__), td, ("gpt-pi", "gpt-omp")[i % 2],
                 str(os.getpid()), repr(base_now)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
                for i in range(4)]
            children.extend(racers)
            for proc in racers:
                proc.stdin.write("\n")
                proc.stdin.flush()
            probe_results = [json.loads(proc.communicate(timeout=10)[0]) for proc in racers]
            leased = [row for row in load_reservations(td).values() if row["state"] == "active"]
            check("L4 E08: cross-process recovery probes have one atomic PID-backed lease across aliases",
                  sum(result["admitted"] for result in probe_results) == 1
                  and {result["reason"] for result in probe_results if not result["admitted"]} == {"recovery_probe_active"}
                  and len(leased) == 1 and leased[0]["recovery_probe"] is True
                  and leased[0]["probe_agent_id"] == "sol" and leased[0]["probe_role"] == "review")
            rows = load_reservations(td)
            rows[leased[0]["reservation_id"]]["owner_process_start"] = "dead-process"
            _save_reservations(rows, td)
            with reservation_transaction(budget_dir=td, now=base_now):
                renewed_probe = acquire_pool_admission(
                    "gpt-omp", estimated_usage={"wk_pct": 30, "h5_pct": 5}, recovery_probe=True,
                    probe_agent_id="sol", probe_role="review", now=base_now, budget_dir=td)
            check("L4 E08: orphan reconciliation frees a lost recovery probe inside a reentrant transaction",
                  renewed_probe["admitted"] and
                  load_reservations(td)[leased[0]["reservation_id"]]["release_reason"] == "owner_dead")

    finally:
        for proc in children:
            if proc.poll() is None:
                proc.kill()
            proc.wait()
            for stream in (proc.stdin, proc.stdout):
                if stream:
                    stream.close()


def run_self_tests() -> int:
    from unittest.mock import Mock, patch
    real_codex_wham = _collect_codex_wham
    # Tests explicitly exercise child permissions inside a top-level fixture.
    # Stub codex network collector so host agent registry / ~/.codex never triggers HTTP in tests.
    with patch.dict(os.environ, {'AGENT_DELEGATE_DEPTH': '0'}), \
            patch.dict(globals(), {'_collect_codex_wham': Mock(return_value={})}):
        return _run_self_tests(real_codex_wham)


def _run_self_tests(real_codex_wham=None) -> int:
    import copy
    import io
    from contextlib import redirect_stderr, redirect_stdout
    from unittest.mock import Mock, patch

    tests: List[Tuple[str, bool]] = []
    base_now = datetime.datetime(2026, 12, 8, 20, 0, 0, tzinfo=ZoneInfo("America/Los_Angeles")).timestamp()

    with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {'AGY_BUDGET_DIR': td}):
        summary_path = os.path.join(td, "infra-summary.json")
        for index, (code, explicit, summary_kind, expected) in enumerate((
            (127, 'error', '', 'missing_cli'), (1, 'auth_error', '', 'auth_error'),
            (1, 'error', 'network', 'network'), (1, 'error', 'auth_error', 'auth_error'),
        )):
            _atomic_write_json(summary_path, {'exit_class': summary_kind} if summary_kind else {})
            observed = record_dispatch(
                agent_id="sol", pool="gpt-pi", adapter="pi", model="model", thinking="high",
                preset="", mode="write", duration_s=1, exit_code=code, exit_class=explicit,
                run_id=f"r_infra_l4_{index}", summary_file=summary_path)
            tests.append((f"L4 E04: rc={code} preserves infra diagnosis {expected}",
                          observed["exit_class"] == expected
                          and fleet_metrics.classify_exit_kind(observed) == "neutral"
                          and f"r_infra_l4_{index}" not in load_outcomes()))
    for bad in (float('nan'), float('inf'), -float('inf')):
        wham = parse_pi_wham_payload({'rate_limit': {'primary_window': {'used_percent': bad}}}, now=base_now)
        muse = parse_muse_usage_payload({'allowance': {'window': {'usedPercent': bad}}}, now=base_now)
        tests.append(('non-finite collector percentages remain unknown: ' + str(bad),
                      wham['window_5h_rem_pct'] is None and muse['window_5h_rem_pct'] is None
                      and _extract_remaining_pct({'remainingFraction': bad}) is None))
    with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {'AGY_BUDGET_DIR': td}):
        rejected = []
        for key in ('weekly_rem', 'h5_rem', 'reset_hours', 'cooldown_min'):
            for bad in (float('nan'), float('inf'), -float('inf')):
                try:
                    set_override('codex', **{key: bad}, now=base_now)
                    rejected.append(False)
                except ValueError:
                    rejected.append(True)
        tests.append(('all non-finite CLI quota and time overrides are rejected before writing',
                      all(rejected) and not os.path.exists(_overrides_path())))
        cold = {'collected_at': 0, 'pools': {}, 'refresh_failed': True}
        for n in range(1, 4):
            _record_refresh_outcome(cold, forced=True, cur=base_now + n)
        backoff = _load_json_safe(_refresh_backoff_path(), {})
        tests.append(('forced cold-start failures accumulate bounded backoff even with zero collected_at',
                      backoff.get('consecutive_partial_failures') == 3
                      and backoff.get('refresh_failed') is True
                      and _refresh_backoff_active(cold, {}, ttl_sec=1, cur=base_now + 4)
                      and not _refresh_backoff_active(cold, {}, ttl_sec=1, cur=base_now + 124)))
        pending = {'collected_at': base_now, 'pools': {'muse': {
            'fetched_at': base_now - 20, 'weekly_resets_at': base_now - 10,
            'stale_carry_forward': True}}}
        for n in range(1, 4):
            _record_refresh_outcome(pending, forced=True, cur=base_now + n)
        tests.append(('changing pending pool set resets backoff, repeated forced retries do not',
                      _load_json_safe(_refresh_backoff_path(), {}).get('consecutive_partial_failures') == 3))
        _record_refresh_outcome({'collected_at': base_now, 'pools': {}}, forced=False, cur=base_now + 4)
        tests.append(('cleared pending pools reset refresh failure state',
                      _load_json_safe(_refresh_backoff_path(), {}).get('consecutive_partial_failures') == 0))
        with open(_ledger_path(), 'w') as stream:
            stream.write('{"torn":')
        good = {'ev': 'end', 'run_id': 'r_tail_regression', 'ts': base_now,
                'agent_id': 'valid', 'thinking': '', 'role': 'scout', 'specialty': ''}
        with _ledger_lock():
            _append_event_locked('ledger.jsonl', good)
        tests.append(('common ledger append preserves the next event after a torn JSONL tail',
                      any(row.get('run_id') == good['run_id'] for row in _read_events(_ledger_path()))))
        with _ledger_lock():
            for key in ('agent_id', 'thinking', 'role', 'specialty'):
                _append_event_locked('ledger.jsonl', dict(good, run_id='r_bad_' + key, **{key: []}))
        tests.append(('malformed routing dimensions quarantine individual ledger events',
                      [row['run_id'] for row in load_runs(limit=None, now=base_now)] == [good['run_id']]))
    ancient = {'collected_at': base_now, 'pools': {'muse': {
        'fetched_at': base_now - 8 * 86400, 'weekly_resets_at': base_now - 20,
        'stale_carry_forward': True}}}
    tests.append(('carried pools older than seven days never trigger immediate reset refreshes',
                  snapshot_needs_refresh(ancient, now=base_now) == (False, 'fresh')))
    codex_raw = {'codex': {'cooldown_until': base_now - 10}}
    tests.append(('Codex cooldown recovery requires its own confirmed fetch, never aggregate freshness',
                  pool_refresh_pending('codex', {}, codex_raw, now=base_now, fetched_fallback=base_now)
                  and not pool_refresh_pending('codex', {'fetched_at': base_now}, codex_raw,
                                               now=base_now, fetched_fallback=base_now)))
    old_run = {'run_id': 'r_old_detail', 'ts': base_now - 30 * 86400}
    capability = Mock()
    capability.annotate_runs_capability.side_effect = lambda rows, *a, **kw: rows
    with patch.dict(globals(), {
            'load_runs': Mock(side_effect=[[], [old_run]]), '_load_json_safe': Mock(return_value={}),
            'load_overrides': Mock(return_value={}), 'evaluate_all': Mock(return_value={'pools': {}}),
            '_load_scoring_context': Mock(return_value={}), '_get_fleet_capability': Mock(return_value=capability),
            '_detail_for_run': Mock(side_effect=lambda row: row)}), \
            patch.object(fleet_metrics, 'annotate_runs_scoring', side_effect=lambda rows, **kw: rows):
        detail = load_run_detail(old_run['run_id'])
        tests.append(('old run detail falls back to the full ledger while capability stats remain windowed',
                      detail == old_run and load_runs.call_args_list[0].kwargs['days'] == 14
                      and load_runs.call_args_list[1].kwargs['days'] is None
                      and capability.build_capability_catalog.call_args.args[0] == []))

    # Exercise the shell's safety gates in isolation, never launching an adapter.
    with open(os.path.join(os.path.dirname(__file__), 'agent-delegate.sh'), encoding='utf-8') as stream:
        delegate_source = stream.read()
    workflow_fn = re.search(r'^resolve_auto_workflow_env\(\) \{\n.*?^\}',
                            delegate_source, re.M | re.S).group(0)
    lock_probe = delegate_source.split('if ! "$PYTHON_BIN" - "$STATE_LOCK" "$$" <<\'PY\'\n', 1)[1].split('\nPY\n', 1)[0]
    with tempfile.TemporaryDirectory() as td:
        fake_budget = os.path.join(td, 'budget-stub.py')
        with open(fake_budget, 'w') as stream:
            stream.write('import sys\nprint("wrong workspace", file=sys.stderr)\nsys.exit(7)\n')
        shell_env = dict(os.environ, PYTHON_BIN=sys.executable, BUDGET_PY=fake_budget,
                         CANON_DIR=td, DIR=td, PARENT_CONV_ID='', WORKFLOW_ID='wf_explicit1',
                         WORKFLOW_ID_EXPLICIT='1', NO_WORKFLOW_FLAG='0')
        wf_script = workflow_fn + '\nresolve_auto_workflow_env || exit $?\nprintf launched'
        explicit_failure = subprocess.run(['bash', '-uc', wf_script], env=shell_env, capture_output=True, text=True)
        tests.append(('explicit shell workflow validation propagates backend errors even without a parent conversation',
                      explicit_failure.returncode == 7 and 'wrong workspace' in explicit_failure.stderr
                      and 'launched' not in explicit_failure.stdout))
        automatic_failure = subprocess.run(['bash', '-uc', wf_script], env=dict(
            shell_env, WORKFLOW_ID='', WORKFLOW_ID_EXPLICIT='0', PARENT_CONV_ID='conv-auto'),
            capture_output=True, text=True)
        tests.append(('optional automatic workflow attribution retains best-effort fallback',
                      automatic_failure.returncode == 0 and automatic_failure.stdout == 'launched'
                      and not automatic_failure.stderr))
        with open(fake_budget, 'w') as stream:
            stream.write('print("invalid TSV")\n')
        invalid_result = subprocess.run(['bash', '-uc', wf_script], env=shell_env, capture_output=True, text=True)
        tests.append(('explicit shell workflow validation rejects malformed successful resolver output',
                      invalid_result.returncode == 2 and 'launched' not in invalid_result.stdout))
        session_lock = os.path.join(td, 'session.lock')
        os.mkdir(session_lock)
        dead_owner = subprocess.Popen([sys.executable, '-c', 'pass'])
        dead_owner.wait()
        with open(os.path.join(session_lock, 'pid'), 'w') as stream:
            stream.write(str(dead_owner.pid))
        acquired = subprocess.run([sys.executable, '-c', lock_probe, session_lock, str(os.getpid())],
                                  capture_output=True, text=True)
        with open(os.path.join(session_lock, 'pid')) as stream:
            acquired_owner = stream.read().strip()
        refused = subprocess.run([sys.executable, '-c', lock_probe, session_lock, str(os.getpid())],
                                 capture_output=True, text=True)
        tests.append(('session lock recovery replaces only proven-dead owners and refuses live owners',
                      acquired.returncode == 0 and acquired_owner == str(os.getpid()) and refused.returncode == 73))
        with open(os.path.join(session_lock, 'pid'), 'w') as stream:
            stream.write('unknown')
        unknown_owner = subprocess.run([sys.executable, '-c', lock_probe, session_lock, str(os.getpid())],
                                      capture_output=True, text=True)
        tests.append(('session lock recovery fails closed for malformed owner metadata',
                      unknown_owner.returncode == 73 and os.path.isdir(session_lock)))
        repo = os.path.join(td, 'unborn')
        subprocess.run(['git', 'init', '-q', repo], check=True)
        preflight = delegate_source.split('WRITE_CLEAN_VERIFIABLE=0\n', 1)[1].split(
            '\n# Snapshot pre-run untracked git files', 1)[0]
        postflight = next(line.strip() for line in delegate_source.splitlines() if 'WRITE_HEAD_NOW=' in line)
        head_check = 'WRITE=1; WRITE_CLEAN_VERIFIABLE=0\n' + preflight + '\n' + postflight + (
            '\n[[ $WRITE_CLEAN_VERIFIABLE -eq 1 && "$WRITE_HEAD_BEFORE" == "$WRITE_HEAD_NOW" ]]')
        unborn = subprocess.run(['bash', '-uc', head_check], env=dict(shell_env, CANON_DIR=repo),
                                capture_output=True, text=True)
        tests.append(('clean unborn Git repositories have matching preflight/postflight HEAD sentinels',
                      unborn.returncode == 0))

    cache_fixture = {"collected_at": base_now - 30, "pools": {"kimi": {"pool": "kimi"}}}
    tests.append((
        "snapshot policy rejects missing/invalid snapshots and collection timestamps",
        all(snapshot_needs_refresh(s, now=base_now) == (True, "missing") for s in (
            None, [], {}, {"pools": {}}, dict(cache_fixture, pools={}),
            dict(cache_fixture, pools=[]), dict(cache_fixture, collected_at="invalid"),
            dict(cache_fixture, collected_at=True), dict(cache_fixture, collected_at=float("nan")),
        )),
    ))
    tests.append(("snapshot policy reuses fresh cache including TTL boundary", all(
        snapshot_needs_refresh(dict(cache_fixture, collected_at=base_now - age), now=base_now) == (False, "fresh")
        for age in (0, 30, DEFAULT_TTL_SEC)
    )))
    tests.append(("snapshot policy expires cache beyond TTL", snapshot_needs_refresh(
        dict(cache_fixture, collected_at=base_now - 301), now=base_now
    ) == (True, "ttl")))
    tests.append(("snapshot policy rejects implausibly future collection timestamps", (
        snapshot_needs_refresh(dict(cache_fixture, collected_at=base_now + 61), now=base_now) == (True, "ttl")
        and snapshot_needs_refresh(dict(cache_fixture, collected_at=base_now + 60), now=base_now) == (False, "fresh")
    )))
    tests.append(("zero/missing/invalid collection timestamps stay stale even with populated pools", all(
        ev["collected_at"] == 0.0 and ev["stale"] is True and ev["age_sec"] == base_now
        for value in (0.0, None, -1, "bad", True, float("nan"))
        for ev in [evaluate_all(dict(cache_fixture, collected_at=value), now=base_now)]
    )))
    for reset_key in ("weekly_resets_at", "window_5h_resets_at"):
        def reset_snap(reset_at, collected_at=base_now - 30):
            return dict(cache_fixture, collected_at=collected_at, pools={"kimi": {reset_key: reset_at}})

        tests.append((f"snapshot policy refreshes crossed {reset_key}", snapshot_needs_refresh(
            reset_snap(base_now - 10), now=base_now
        ) == (True, "reset_elapsed")))
        tests.append((f"snapshot policy honors {reset_key} reset grace boundaries", (
            snapshot_needs_refresh(reset_snap(base_now - 4), now=base_now) == (False, "fresh")
            and snapshot_needs_refresh(reset_snap(base_now - 5), now=base_now) == (True, "reset_elapsed")
            and snapshot_needs_refresh(reset_snap(base_now - 10, base_now - 6), now=base_now) == (True, "reset_elapsed")
        )))
        tests.append((f"snapshot policy does not spin on old {reset_key} after collection", all(
            snapshot_needs_refresh(reset_snap(base_now - 10, collected), now=base_now) == (False, "fresh")
            for collected in (base_now - 5, base_now)
        )))

    # Exact stuck-exhausted forensic fixture: fetched 5.569s after the old reset.
    muse_forensic_now = 1797640319.42
    muse_forensic_snap = {
        "collected_at": muse_forensic_now,
        "pools": {"muse": {
            "fetched_at": 1797522123.569, "window_5h_rem_pct": 0.0,
            "window_5h_resets_at": 1797522118.0, "weekly_rem_pct": 41.0,
            "weekly_resets_at": 1797811200.0, "exhausted": True,
            "stale_carry_forward": True,
        }},
        "errors": {"muse": "TimeoutExpired"},
    }
    tests.append(("muse stale post-reset forensic fixture remains reset_elapsed despite +5.569s fetched_at",
                  _elapsed_refresh_pools(muse_forensic_snap, cur=muse_forensic_now)["reset_elapsed"] == {"muse"}
                  and snapshot_needs_refresh(muse_forensic_snap, now=muse_forensic_now) == (True, "reset_elapsed")))
    tests.append(("muse fresh post-reset +5.569s fetched_at preserves collection anti-spin",
                  all(_elapsed_refresh_pools(s, cur=muse_forensic_now)["reset_elapsed"] == set()
                      and snapshot_needs_refresh(s, now=muse_forensic_now) == (False, "fresh")
                      for marker in ({}, {"stale_carry_forward": False})
                      for s in [dict(muse_forensic_snap, pools={"muse": dict(
                          {k: v for k, v in muse_forensic_snap["pools"]["muse"].items() if k != "stale_carry_forward"},
                          **marker)})])))
    for reset_key in ("window_5h_resets_at", "weekly_resets_at"):
        tests.append((f"stale carry-forward {reset_key} ignores post-reset fetch but honors reset grace",
                      all(("muse" in _elapsed_refresh_pools(s, cur=base_now)["reset_elapsed"]) is expected
                          for age, expected in ((4, False), (5, True))
                          for s in [{"collected_at": base_now, "pools": {"muse": {
                              "fetched_at": base_now - age + 5.569, reset_key: base_now - age,
                              "stale_carry_forward": True}}}])))
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td, \
            patch.dict(os.environ, {"AGY_BUDGET_DIR": td}):
        _atomic_write_json(_refresh_backoff_path(), {
            "last_attempt_at": muse_forensic_now, "consecutive_partial_failures": 0,
            "pending_pools": [], "errors": ["muse"],
        })
        _record_refresh_outcome(muse_forensic_snap, forced=False, cur=muse_forensic_now)
        muse_backoff = _load_json_safe(_refresh_backoff_path(), {})
        tests.append(("muse stale forensic fixture keeps pending pool and bounded partial-failure backoff",
                      muse_backoff.get("pending_pools") == ["muse"]
                      and muse_backoff.get("consecutive_partial_failures") == 1
                      and _refresh_backoff_active(muse_forensic_snap, {}, ttl_sec=DEFAULT_TTL_SEC, cur=muse_forensic_now + 1)
                      and not _refresh_backoff_active(muse_forensic_snap, {}, ttl_sec=DEFAULT_TTL_SEC, cur=muse_forensic_now + 31)))

    no_usage_errors = {"muse": "no_usage:server_sent_no_usage"}
    awaiting_rec = {
        "pool": "muse", "weekly_rem_pct": 41.0, "window_5h_rem_pct": 80.0,
        "weekly_resets_at": base_now - 10, "window_5h_resets_at": base_now + 3600,
        "fetched_at": base_now - 1000, "stale_carry_forward": True, "conf": "low",
    }
    awaiting_snap = {"collected_at": base_now, "pools": {"muse": awaiting_rec}, "errors": no_usage_errors}
    for reset_key in ("weekly_resets_at", "window_5h_resets_at"):
        for offset, expected in ((4.999, True), (5.0, False), (10.0, False)):
            reset = base_now - 20
            rec = dict(awaiting_rec, weekly_resets_at=base_now + 3600, window_5h_resets_at=base_now + 3600)
            rec[reset_key] = reset
            snap = dict(awaiting_snap, collected_at=reset + offset, pools={"muse": rec})
            elapsed = _elapsed_refresh_pools(snap, cur=base_now)
            tests.append((f"no-usage {reset_key} reset poll grace offset {offset}",
                          elapsed["reset_elapsed"] == ({"muse"} if expected else set())
                          and snapshot_needs_refresh(snap, now=base_now)
                          == ((True, "reset_elapsed") if expected else (False, "fresh"))))
    awaiting_cd = {"muse": {"cooldown_until": base_now - 20}}
    tests.append(("no-usage suppresses reset retry but preserves elapsed cooldown and normal TTL",
                  _elapsed_refresh_pools(awaiting_snap, cur=base_now, raw_overrides=awaiting_cd)
                  == {"reset_elapsed": set(), "cooldown_elapsed": {"muse"}}
                  and snapshot_needs_refresh(awaiting_snap, now=base_now, raw_overrides=awaiting_cd)
                  == (True, "cooldown_elapsed")
                  and snapshot_needs_refresh(awaiting_snap, now=base_now + DEFAULT_TTL_SEC + 1) == (True, "ttl")))
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td, \
            patch.dict(os.environ, {"AGY_BUDGET_DIR": td}):
        _record_refresh_outcome(awaiting_snap, forced=False, cur=base_now)
        no_usage_backoff = _load_json_safe(_refresh_backoff_path(), {})
        with patch.dict(globals(), collect_live_snapshot=Mock(return_value=awaiting_snap)):
            live_collector = globals()["collect_live_snapshot"]
            _atomic_write_json(_snapshot_path(), awaiting_snap)
            cached_no_usage = get_snapshot(now=base_now)
            tests.append(("no-usage within TTL reuses cache without collection",
                          cached_no_usage == awaiting_snap and not live_collector.called))
            get_snapshot(refresh=True, now=base_now)
            tests.append(("no-usage still permits forced live refresh", live_collector.call_count == 1))
        tests.append(("no-usage clears partial-refresh backoff without cooldown evidence",
                      no_usage_backoff["pending_pools"] == []
                      and no_usage_backoff["consecutive_partial_failures"] == 0
                      and not _refresh_backoff_active(awaiting_snap, {}, ttl_sec=DEFAULT_TTL_SEC, cur=base_now)))
        awaiting_reg = {"agents": {"wonder": {"pool": "muse"}}, "roster_order": ["wonder"]}
        awaiting_ev = evaluate_all(awaiting_snap, now=base_now, reg_data=awaiting_reg, raw_overrides={})
        awaiting_cp = awaiting_ev["pools"]["muse"]
        awaiting_rows = _display_rows(awaiting_ev)[0]
        awaiting_view = candidate_view(awaiting_snap, {}, awaiting_reg, now=base_now, raw_overrides={})
        tests.append(("healthy no-usage rollover projects awaiting first use without refresh-pending nag",
                      awaiting_cp["awaiting_first_use"] is True and awaiting_cp["refresh_pending"] is False
                      and awaiting_cp["state"] == "NORMAL" and awaiting_cp["reason"] == "new window awaiting first use"
                      and awaiting_rows[0]["awaiting_first_use"] is True
                      and "pending" not in render_budget_brief(awaiting_ev)
                      and awaiting_view["pools"]["muse"]["awaiting_first_use"] is True
                      and awaiting_view["pools"]["muse"]["refresh_pending"] is False
                      and awaiting_view["refresh_pending_pools"] == []
                      and awaiting_view["eligible_workers"] == ["wonder"]))
        awaiting_burn = aggregate_usage(awaiting_snap, now=base_now, reg_data={})["pool_burn"]
        tests.append(("awaiting first use does not report old weekly remaining as expired unused",
                      awaiting_burn[0]["weekly_rem_pct"] == 41.0 and awaiting_burn[0]["expired_unused"] is None))
    for label, rec in (
        ("5h-only rollover", dict(awaiting_rec, weekly_resets_at=base_now + 86400,
                                 window_5h_resets_at=base_now - 10)),
        ("empty telemetry", {}),
    ):
        ev = evaluate_all(dict(awaiting_snap, pools={"muse": rec}), now=base_now, raw_overrides={})
        tests.append((f"{label} awaits first use without pending recovery",
                      ev["pools"]["muse"]["awaiting_first_use"] is True
                      and ev["pools"]["muse"]["refresh_pending"] is False
                      and ev["pools"]["muse"]["reason"] == "new window awaiting first use"))
    for label, prior, raw_cd in (
        ("exhausted", dict(awaiting_rec, exhausted=True), {}),
        ("elapsed cooldown", awaiting_rec, awaiting_cd),
        ("pre-reset zero", dict(awaiting_rec, weekly_rem_pct=0.0), {}),
        ("post-reset stale exhausted", dict(awaiting_rec, exhausted=True, fetched_at=base_now - 1), {}),
    ):
        prior_snap = dict(awaiting_snap, pools={"muse": prior})
        prior_ev = evaluate_all(prior_snap, now=base_now, raw_overrides=raw_cd)
        prior_cp = prior_ev["pools"]["muse"]
        prior_view = candidate_view(prior_snap, {}, awaiting_reg, now=base_now, raw_overrides=raw_cd)
        tests.append((f"awaiting first use preserves {label} recovery safety",
                      _prior_cooled_evidence("muse", prior, raw_cd, base_now)
                      and prior_cp["awaiting_first_use"] is True and prior_cp["refresh_pending"] is True
                      and prior_cp["state"] == "COOLDOWN" and prior_cp["recovery_unconfirmed"] is True
                      and "↻pending:muse" in render_budget_brief(prior_ev)
                      and prior_view["refresh_pending_pools"] == ["muse"]
                      and prior_view["cooled_pools"] == ["muse"] and prior_view["eligible_workers"] == []))
    unexpired_rec = dict(awaiting_rec, weekly_resets_at=base_now + 86400)
    tests.append(("populated no-usage records with no elapsed window are not awaiting first use",
                  evaluate_all(dict(awaiting_snap, pools={"muse": unexpired_rec}), now=base_now)
                  ["pools"]["muse"]["awaiting_first_use"] is False))
    tests.append(("awaiting-first-use helper requires exact error and post-reset collection for populated telemetry",
                  _pool_awaiting_first_use(" MUSE ", awaiting_rec, no_usage_errors,
                                          cur=base_now, collected_at=base_now)
                  and _pool_awaiting_first_use("muse", awaiting_rec, {" MUSE ": "no_usage:server_sent_no_usage"},
                                              cur=base_now, collected_at=base_now)
                  and _pool_awaiting_first_use("muse", {}, no_usage_errors, cur=base_now)
                  and not _pool_awaiting_first_use("muse", dict(unexpired_rec, window_5h_expired=True),
                                                  no_usage_errors, cur=base_now, collected_at=base_now)
                  and not _pool_awaiting_first_use("muse", awaiting_rec, no_usage_errors, cur=base_now)
                  and not _pool_awaiting_first_use("muse", dict(awaiting_rec, stale_carry_forward=False),
                                                  no_usage_errors, cur=base_now, collected_at=base_now)
                  and all(not _pool_awaiting_first_use("muse", awaiting_rec, errs,
                                                      cur=base_now, collected_at=base_now)
                          for errs in (None, [], {}, {"muse": "no_usage"}, {"muse": "TimeoutExpired"},
                                       {"kimi": "no_usage:server_sent_no_usage"}))))

    sequence_reset = base_now - 100
    sequence_rec = dict(awaiting_rec, weekly_resets_at=base_now + 86400,
                        window_5h_resets_at=sequence_reset, window_5h_rem_pct=0.0,
                        fetched_at=sequence_reset + 5.569, exhausted=False)
    sequence_snap = {"collected_at": base_now - 10, "pools": {"muse": sequence_rec}}
    sequence_collectors = {name: Mock(return_value={}) for name in (
        "_collect_omp", "_collect_pi_wham", "_collect_claude", "_collect_agy_cache")}
    sequence_collectors["_collect_omp"] = Mock(return_value={"kimi": {"pool": "kimi"}})
    sequence_fresh = dict(sequence_rec, window_5h_rem_pct=100.0,
                          window_5h_resets_at=base_now + 3600, fetched_at=base_now + 2,
                          stale_carry_forward=False)
    sequence_collectors["_collect_muse"] = Mock(side_effect=[
        _CollectorNoDataError("server_sent_no_usage"), subprocess.TimeoutExpired("muse", 20),
        {"muse": sequence_fresh},
    ])
    with patch.dict(globals(), sequence_collectors):
        for step, label in enumerate(("no_usage", "TimeoutExpired", "fresh fetch")):
            sequence_snap = collect_live_snapshot(sequence_snap, now=base_now + step)
            sequence_ev = evaluate_all(sequence_snap, now=base_now + step, raw_overrides={})
            sequence_cp = sequence_ev["pools"]["muse"]
            sequence_view = candidate_view(sequence_snap, {}, awaiting_reg,
                                           now=base_now + step, raw_overrides={})
            if step < 2:
                tests.append((f"stale reset+5.569s recovery sequence {label} stays cooled and ineligible",
                              sequence_cp["state"] == "COOLDOWN" and sequence_cp["refresh_pending"] is True
                              and sequence_cp["recovery_unconfirmed"] is True
                              and sequence_cp["awaiting_first_use"] is (step == 0)
                              and sequence_snap["pools"]["muse"]["fetched_at"] == sequence_reset + 5.569
                              and sequence_view["cooled_pools"] == ["muse"]
                              and "wonder" not in sequence_view["eligible_workers"]))
            else:
                tests.append(("stale reset+5.569s recovery sequence fresh fetch restores eligibility",
                              sequence_cp["state"] == "NORMAL" and sequence_cp["refresh_pending"] is False
                              and not sequence_cp.get("recovery_unconfirmed")
                              and sequence_cp["awaiting_first_use"] is False
                              and sequence_view["cooled_pools"] == []
                              and sequence_view["eligible_workers"] == ["wonder"]))

    for rec, pending in (({"exhausted": True}, False), (dict(awaiting_rec, exhausted=True), True)):
        future_ev = evaluate_all(
            dict(awaiting_snap, pools={"muse": rec}),
            overrides={"muse": {"cooldown_until": base_now + 3600}},
            now=base_now, raw_overrides={},
        )
        future_cp = future_ev["pools"]["muse"]
        tests.append((f"active future cooldown retains its reason with refresh_pending={pending}",
                      future_cp["state"] == "COOLDOWN" and future_cp["refresh_pending"] is pending
                      and future_cp["awaiting_first_use"] is True
                      and not future_cp.get("recovery_unconfirmed")
                      and future_cp["reason"] == "quota exhausted or reactive cooldown"))

    pre_reset_at = base_now + 10
    pre_reset_rec = dict(awaiting_rec, weekly_resets_at=pre_reset_at)
    pre_reset_snap = dict(awaiting_snap, pools={"muse": pre_reset_rec})
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td, \
            patch.dict(os.environ, {"AGY_BUDGET_DIR": td}):
        for cur, pending, expired_unused in (
            (base_now, False, None), (pre_reset_at, True, 41.0), (pre_reset_at + 1, True, 41.0),
        ):
            pre_reset_cp = evaluate_all(pre_reset_snap, now=cur, raw_overrides={})["pools"]["muse"]
            pre_reset_burn = aggregate_usage(pre_reset_snap, now=cur, reg_data={})["pool_burn"][0]
            tests.append((f"pre-reset no-usage collection cannot confirm rollover at offset {cur - pre_reset_at}",
                          pre_reset_cp["awaiting_first_use"] is False
                          and pre_reset_cp["refresh_pending"] is pending
                          and pre_reset_burn["expired_unused"] == expired_unused))
        post_reset_snap = dict(pre_reset_snap, collected_at=pre_reset_at)
        post_reset_cp = evaluate_all(post_reset_snap, now=pre_reset_at, raw_overrides={})["pools"]["muse"]
        tests.append(("post-reset no-usage collection confirms awaiting-first-use at exact reset boundary",
                      post_reset_cp["awaiting_first_use"] is True and post_reset_cp["refresh_pending"] is False))
        dual_rec = dict(awaiting_rec, window_5h_resets_at=base_now - 30, weekly_resets_at=base_now - 10)
        dual_stale_snap = dict(awaiting_snap, collected_at=base_now - 20, pools={"muse": dual_rec})
        dual_stale_cp = evaluate_all(dual_stale_snap, now=base_now, raw_overrides={})["pools"]["muse"]
        dual_stale_burn = aggregate_usage(dual_stale_snap, now=base_now, reg_data={})["pool_burn"][0]
        dual_fresh_cp = evaluate_all(dict(dual_stale_snap, collected_at=base_now - 10), now=base_now, raw_overrides={})["pools"]["muse"]
        tests.append(("dual-window awaiting requires collection at or after latest elapsed reset",
                      dual_stale_cp["awaiting_first_use"] is False and dual_stale_cp["refresh_pending"] is True
                      and dual_stale_burn["expired_unused"] == 41.0
                      and dual_fresh_cp["awaiting_first_use"] is True and dual_fresh_cp["refresh_pending"] is False))

    cold_snap = {"collected_at": base_now, "pools": {}, "errors": no_usage_errors}
    for label, overrides, raw_cd, cooled, pending in (
        ("healthy", {}, {}, False, False),
        ("active override", {"muse": {"cooldown_until": base_now + 3600}}, {}, True, False),
        ("active raw override", {}, {"muse": {"cooldown_until": base_now + 3600}}, True, False),
        ("elapsed override", {}, {"muse": {"cooldown_until": base_now - 10}}, True, True),
    ):
        cold_ev = evaluate_all(cold_snap, overrides=overrides, raw_overrides=raw_cd,
                               reg_data=awaiting_reg, now=base_now)
        cold_cp = cold_ev["pools"]["muse"]
        cold_row = _display_rows(cold_ev)[0][0]
        cold_view = candidate_view(cold_snap, overrides, awaiting_reg, raw_overrides=raw_cd, now=base_now)
        tests.append((f"cold-start no-usage monitored pool synthesizes safely: {label}",
                      cold_cp["awaiting_first_use"] is True and cold_cp["telemetry_unknown"] is False
                      and cold_row["pool"] == "muse" and cold_row["awaiting_first_use"] is True
                      and cold_row["telemetry_unknown"] is False
                      and cold_cp["state"] == ("COOLDOWN" if cooled else "NORMAL")
                      and cold_cp["refresh_pending"] is pending
                      and bool(cold_cp.get("recovery_unconfirmed")) is pending
                      and cold_view["eligible_workers"] == ([] if cooled else ["wonder"])
                      and (cooled or cold_cp["reason"] == "new window awaiting first use")))
    disabled_ev = evaluate_all(cold_snap, reg_data={"agents": {"wonder": {"pool": "muse", "enabled": False}}},
                               now=base_now, raw_overrides={})
    tests.append(("cold-start no-usage does not synthesize disabled-only monitored pools",
                  "muse" not in disabled_ev["pools"]))

    # A missing subscription allowance is not an unused new window.
    no_allowance_errors = {"muse": "no_usage:no_allowance"}
    no_allowance_snap = dict(awaiting_snap, errors=no_allowance_errors)
    no_allowance_payload = {"schemaVersion": 1, "allowance": None, "reason": "no_allowance", "hint": None}
    with patch("shutil.which", return_value="/synthetic/bin/muse"), \
            patch("subprocess.run", return_value=subprocess.CompletedProcess(
                [], 0, json.dumps(no_allowance_payload), "")) as muse_run, patch("time.sleep") as muse_sleep:
        try:
            _collect_muse()
            allowance_error = None
        except _CollectorNoDataError as exc:
            allowance_error = exc
    tests.append(("muse no_allowance raises its own structured error without retry or sleep",
                  allowance_error is not None and allowance_error.error_tag == "no_usage:no_allowance"
                  and muse_run.call_count == 1 and not muse_sleep.called))
    tests.append(("no-allowance helper canonicalizes names and requires exact error tags",
                  _pool_no_allowance(" MUSE ", no_allowance_errors)
                  and _pool_no_allowance("muse", {" MUSE ": "no_usage:no_allowance"})
                  and all(not _pool_no_allowance("muse", errors) for errors in
                          (None, [], {}, no_usage_errors, {"muse": "no_usage"},
                           {"kimi": "no_usage:no_allowance"}, {"muse": "no_usage:no_allowance_extra"}))))
    for reset_key in ("weekly_resets_at", "window_5h_resets_at"):
        for offset, expected in ((-1, True), (4.999, True), (5.0, False), (10.0, False)):
            reset = base_now - 20
            rec = dict(awaiting_rec, weekly_resets_at=base_now + 3600, window_5h_resets_at=base_now + 3600)
            rec[reset_key] = reset
            snap = dict(no_allowance_snap, collected_at=reset + offset, pools={"muse": rec})
            tests.append((f"no-allowance {reset_key} retry confirmation grace {offset}",
                          _elapsed_refresh_pools(snap, cur=base_now)["reset_elapsed"]
                          == ({"muse"} if expected else set())))
    tests.append(("no-allowance reset anti-spin preserves normal TTL and cooldown checks",
                  snapshot_needs_refresh(no_allowance_snap, now=base_now) == (False, "fresh")
                  and snapshot_needs_refresh(no_allowance_snap, now=base_now + DEFAULT_TTL_SEC + 1) == (True, "ttl")
                  and snapshot_needs_refresh(no_allowance_snap, now=base_now, raw_overrides=awaiting_cd)
                  == (True, "cooldown_elapsed")))
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td, \
            patch.dict(os.environ, {"AGY_BUDGET_DIR": td}):
        _atomic_write_json(_snapshot_path(), no_allowance_snap)
        with patch.dict(globals(), collect_live_snapshot=Mock(return_value=no_allowance_snap)):
            collector = globals()["collect_live_snapshot"]
            get_snapshot(now=base_now)
            cached = not collector.called
            get_snapshot(refresh=True, now=base_now)
            tests.append(("no-allowance within TTL skips collection but still allows manual refresh",
                          cached and collector.call_count == 1))
        for label, rec, overrides, raw_cd, cooled, pending, burst in (
            ("healthy reset", awaiting_rec, {}, {}, False, False, False),
            ("exhausted", dict(awaiting_rec, exhausted=True), {}, {}, True, True, False),
            ("pre-reset zero", dict(awaiting_rec, weekly_rem_pct=0.0), {}, {}, True, True, False),
            ("pre-reset near-zero", dict(awaiting_rec, weekly_rem_pct=2.0), {}, {}, True, True, False),
            ("elapsed cooldown", awaiting_rec, {}, awaiting_cd, True, True, False),
            ("active cooldown", awaiting_rec, {"muse": {"cooldown_until": base_now + 3600}}, {}, True, False, False),
            ("burst guard", dict(awaiting_rec, window_5h_rem_pct=42.0,
                                 reset_credits_count=1, reset_credits_soonest=base_now + 3600),
             {}, {}, False, False, True),
        ):
            snap = dict(no_allowance_snap, pools={"muse": rec})
            ev = evaluate_all(snap, overrides=overrides, raw_overrides=raw_cd, reg_data=awaiting_reg, now=base_now)
            cp = ev["pools"]["muse"]
            row = _display_rows(ev)[0][0]
            view = candidate_view(snap, overrides, awaiting_reg, raw_overrides=raw_cd, now=base_now)["pools"]["muse"]
            tests.append((f"no-allowance warm {label} preserves safety and serializes distinct flags",
                          cp["allowance_unavailable"] is True and cp["awaiting_first_use"] is False
                          and cp["cache_stale"] is False and cp["refresh_pending"] is pending
                          and (cp["state"] == "COOLDOWN") is cooled and bool(cp.get("burst_guarded")) is burst
                          and (cooled or burst or cp["reason"] == "no subscription allowance (check account/plan)")
                          and (not cooled or pending or not cp.get("recovery_unconfirmed"))
                          and all(r["allowance_unavailable"] is True and r["awaiting_first_use"] is False
                                  and r["cache_stale"] is False for r in (row, view))
                          and (pending or "pending:muse" not in render_budget_brief(ev))))
            if cooled and not overrides:
                tests.append((f"no-allowance warm {label} leaves recovery unconfirmed and ineligible",
                              cp["recovery_unconfirmed"] is True
                              and candidate_view(snap, overrides, awaiting_reg, raw_overrides=raw_cd,
                                                 now=base_now)["eligible_workers"] == []))
            tests.append((f"no-allowance warm {label} does not report expired unused quota",
                          aggregate_usage(snap, now=base_now, reg_data={})["pool_burn"][0]["expired_unused"] is None))
        no_allowance_collectors = {name: Mock(return_value={}) for name in (
            "_collect_omp", "_collect_pi_wham", "_collect_claude", "_collect_agy_cache")}
        no_allowance_collectors.update(_collect_muse=Mock(side_effect=allowance_error),
                                      _codex_pool_configured=Mock(return_value=False))
        with patch.dict(globals(), no_allowance_collectors):
            collected_allowance = collect_live_snapshot(now=base_now)
        tests.append(("cold-start no-allowance collector records precise tag without fabricating usage",
                      collected_allowance["errors"] == no_allowance_errors and collected_allowance["pools"] == {}
                      and collected_allowance["refreshed_pools"] == [] and collected_allowance["refresh_failed"]))
        for label, overrides, raw_cd, cooled, pending in (
            ("healthy", {}, {}, False, False),
            ("active override", {"muse": {"cooldown_until": base_now + 3600}}, {}, True, False),
            ("active raw override", {}, {"muse": {"cooldown_until": base_now + 3600}}, True, False),
            ("elapsed override", {}, awaiting_cd, True, True),
        ):
            ev = evaluate_all(collected_allowance, overrides=overrides, raw_overrides=raw_cd,
                              reg_data=awaiting_reg, now=base_now)
            cp = ev["pools"]["muse"]
            row = _display_rows(ev)[0][0]
            view = candidate_view(collected_allowance, overrides, awaiting_reg, raw_overrides=raw_cd, now=base_now)
            tests.append((f"cold-start no-allowance synthesizes distinct account-plan row safely: {label}",
                          cp["allowance_unavailable"] is True and cp["awaiting_first_use"] is False
                          and cp["telemetry_unknown"] is True and cp["refresh_pending"] is pending
                          and (cp["state"] == "COOLDOWN") is cooled
                          and bool(cp.get("recovery_unconfirmed")) is pending
                          and row["allowance_unavailable"] is True and row["cache_stale"] is False
                          and view["pools"]["muse"]["allowance_unavailable"] is True
                          and view["eligible_workers"] == ([] if cooled else ["wonder"])
                          and (cooled or cp["reason"] == "no subscription allowance (check account/plan)")))

    allowance_sequence = {name: Mock(return_value={}) for name in (
        "_collect_omp", "_collect_pi_wham", "_collect_claude", "_collect_agy_cache")}
    allowance_sequence.update(_codex_pool_configured=Mock(return_value=False),
                              _collect_muse=Mock(side_effect=[allowance_error, {"muse": sequence_fresh}]))
    prior_allowance = {"collected_at": base_now - 10, "pools": {"muse": sequence_rec}}
    with patch.dict(globals(), allowance_sequence):
        unconfirmed_allowance = collect_live_snapshot(prior_allowance, now=base_now)
        confirmed_allowance = collect_live_snapshot(unconfirmed_allowance, now=base_now + 2)
    cp = evaluate_all(unconfirmed_allowance, now=base_now, raw_overrides={})["pools"]["muse"]
    tests.append(("warm no-allowance collection preserves timestamp and exhausted recovery safety",
                  unconfirmed_allowance["errors"] == no_allowance_errors
                  and unconfirmed_allowance["refreshed_pools"] == []
                  and unconfirmed_allowance["pools"]["muse"]["fetched_at"] == sequence_rec["fetched_at"]
                  and cp["allowance_unavailable"] and not cp["awaiting_first_use"]
                  and cp["refresh_pending"] and cp["recovery_unconfirmed"] and cp["state"] == "COOLDOWN"))
    cp = evaluate_all(confirmed_allowance, now=base_now + 2, raw_overrides={})["pools"]["muse"]
    tests.append(("fresh quota after no-allowance restores confirmed eligibility and clears diagnostic",
                  confirmed_allowance["errors"] == {} and confirmed_allowance["refreshed_pools"] == ["muse"]
                  and not cp["allowance_unavailable"] and not cp["refresh_pending"]
                  and not cp.get("recovery_unconfirmed") and cp["state"] == "NORMAL"))
    family_allowance_snap = {"collected_at": base_now, "errors": no_allowance_errors, "pools": {
        "muse": dict(awaiting_rec, weekly_rem_pct=45.0, weekly_resets_at=base_now + 160 * 3600),
        "muse-peer": dict(awaiting_rec, pool="muse-peer", weekly_rem_pct=95.0,
                          weekly_resets_at=base_now + 160 * 3600)}}
    tests.append(("family redundancy cannot overwrite the no-allowance account-plan diagnostic",
                  evaluate_all(family_allowance_snap, now=base_now)["pools"]["muse"]["reason"]
                  == "no subscription allowance (check account/plan)"))

    # 1. omp parser extracts kimi, gpt-omp (preferring plus over free), grok, and reset credits
    omp_fixture = {
        "generatedAt": int(base_now * 1000),
        "reports": [
            {
                "provider": "openai-codex",
                "fetchedAt": int(base_now * 1000),
                "metadata": {"planType": "free", "email": "76*", "limitReached": False},
                "limits": [{"id": "openai-codex:primary", "window": {"id": "30d", "resetsAt": int((base_now + 86400 * 30) * 1000)}, "amount": {"remainingFraction": 1.0}, "status": "ok"}],
            },
            {
                "provider": "openai-codex",
                "fetchedAt": int(base_now * 1000),
                "metadata": {"planType": "plus", "email": "zq*", "limitReached": False},
                "limits": [
                    {"id": "openai-codex:primary", "window": {"id": "5h", "resetsAt": int((base_now + 13000) * 1000)}, "amount": {"remainingFraction": 0.88}, "status": "ok"},
                    {"id": "openai-codex:secondary", "window": {"id": "7d", "resetsAt": int((base_now + 46 * 3600) * 1000)}, "amount": {"remainingFraction": 0.79}, "status": "ok"},
                ],
                "resetCredits": {"availableCount": 2, "credits": [{"expiresAt": "2026-12-12T21:40:45Z", "status": "available"}]},
            },
            {
                "provider": "kimi-code",
                "fetchedAt": int(base_now * 1000),
                "limits": [
                    {"id": "kimi-code:0", "label": "Weekly limit", "window": {"id": "7d", "resetsAt": int((base_now + 48 * 3600) * 1000)}, "amount": {"remainingFraction": 0.95}, "status": "ok"},
                    {"id": "kimi-code:1", "label": "5h limit", "window": {"id": "5h", "resetsAt": int((base_now + 1300) * 1000)}, "amount": {"remainingFraction": 0.93}, "status": "ok"},
                    {"id": "kimi-code:2", "label": "limit_7d", "window": {"id": "limit_7d", "resetsAt": int((base_now + 48 * 3600) * 1000)}, "amount": {"remainingFraction": 0.9486}, "status": "ok"},
                ],
            },
            {
                "provider": "xai-oauth",
                "fetchedAt": int(base_now * 1000),
                "limits": [{"id": "xai:1w", "window": {"id": "1w", "resetsAt": int((base_now + 58 * 3600) * 1000)}, "amount": {"remainingFraction": 0.0}, "status": "exhausted"}],
            },
        ],
    }
    p_omp = parse_omp_usage_payload(omp_fixture, now=base_now)
    tests.append((
        "omp parser extracts kimi, plus gpt-omp (with reset credits), and exhausted grok",
        p_omp["kimi"]["weekly_rem_pct"] == 94.9
        and p_omp["gpt-omp"]["plan_type"] == "plus" and p_omp["gpt-omp"]["weekly_rem_pct"] == 79.0
        and p_omp["gpt-omp"]["reset_credits_count"] == 1
        and p_omp["grok"]["exhausted"] is True,
    ))

    def kimi_plan_payload(*, wk_pct=100.0, mo_entries=(), h5_pct=95.0, wk_hrs=48.0):
        lims = []
        if wk_pct is not None:
            lims.append({
                "id": "kimi-code:wk", "label": "Weekly limit",
                "window": {"id": "7d", "resetsAt": int((base_now + wk_hrs * 3600) * 1000)},
                "amount": {"remainingFraction": wk_pct / 100.0}, "status": "ok",
            })
        if h5_pct is not None:
            lims.append({
                "id": "kimi-code:h5", "label": "5h limit",
                "window": {"id": "5h", "resetsAt": int((base_now + 3 * 3600) * 1000)},
                "amount": {"remainingFraction": h5_pct / 100.0}, "status": "ok",
            })
        for idx, (wid, label, pct, hrs) in enumerate(mo_entries):
            lims.append({
                "id": f"kimi-code:mo{idx}", "label": label,
                "window": {"id": wid, "resetsAt": int((base_now + hrs * 3600) * 1000)},
                "amount": {"remainingFraction": pct / 100.0}, "status": "ok",
            })
        return {"reports": [{"provider": "kimi-code", "fetchedAt": int(base_now * 1000), "limits": lims}]}

    km_rec = parse_omp_usage_payload(kimi_plan_payload(
        wk_pct=100.0, h5_pct=52.0,
        mo_entries=[("limit_month_total", "Monthly total", 80.04, 356.0),
                    ("limit_month_code", "Monthly code", 85.12, 368.0)],
    ), now=base_now)["kimi"]
    km_c = classify_pool(km_rec, now=base_now)
    km_brief = render_budget_brief(evaluate_all(
        {"collected_at": base_now, "pools": {"kimi": km_rec}}, now=base_now, reg_data={}))
    tests.append((
        "kimi new-plan monthly pool uses min monthly balance, 30d cycle, NORMAL pacing and clean brief",
        km_rec["weekly_rem_pct"] == 80.0 and km_rec["quota_period"] == "monthly"
        and km_rec["weekly_window_hours"] == 720.0 and km_rec["weekly_window_hours"] != 168.0
        and abs(km_rec["weekly_resets_at"] - (base_now + 356 * 3600)) < 0.01
        and km_rec["window_5h_rem_pct"] == 52.0
        and km_c["state"] == km_c["weekly_opportunity"] == "NORMAL"
        and 0.80 <= km_c["lambda_wk"] <= 0.90 and km_c["reset_bucket"] == 6.7
        and km_c["weekly_window_hours"] == 720.0 and km_c["quota_period"] == "monthly"
        and "80%↻14d20h" in km_brief,
    ))

    km_day1 = classify_pool(parse_omp_usage_payload(kimi_plan_payload(
        wk_pct=100.0, mo_entries=[("limit_month_total", "Monthly total", 100.0, 720.0)],
    ), now=base_now)["kimi"], now=base_now)
    tests.append((
        "kimi monthly day-1 reset (100% @ 30d) is NORMAL lambda=1.0 bucket=6.5",
        km_day1["state"] == "NORMAL" and km_day1["lambda_wk"] == 1.0 and km_day1["reset_bucket"] == 6.8,
    ))

    km_tail = classify_pool(parse_omp_usage_payload(kimi_plan_payload(
        wk_pct=100.0, mo_entries=[("limit_month_total", "Monthly total", 80.0, 48.0)],
    ), now=base_now)["kimi"], now=base_now)
    tests.append((
        "kimi monthly final 48h enters EXPIRING_SURPLUS with bucket 2.0",
        km_tail["state"] == "EXPIRING_SURPLUS" and km_tail["weekly_opportunity"] == "EXPIRING_SURPLUS"
        and km_tail["lambda_wk"] <= 0.75 and km_tail["reset_bucket"] == 2.0,
    ))

    km_def = classify_pool(parse_omp_usage_payload(kimi_plan_payload(
        wk_pct=100.0, mo_entries=[("limit_month_total", "Monthly total", 20.0, 480.0)],
    ), now=base_now)["kimi"], now=base_now)
    tests.append((
        "kimi monthly deficit (20% @ 20d) is paced into DEFICIT/CONSERVE",
        km_def["lambda_wk"] > 1.0 and km_def["weekly_opportunity"] == "DEFICIT"
        and km_def["state"] in ("DEFICIT", "CONSERVE"),
    ))

    km_paired = parse_omp_usage_payload(kimi_plan_payload(
        wk_pct=100.0,
        mo_entries=[("limit_month_total", "Monthly total", 20.0, 480.0),
                    ("limit_month_code", "Monthly code", 95.0, 12.0)],
    ), now=base_now)["kimi"]
    km_paired_c = classify_pool(km_paired, now=base_now)
    tests.append((
        "kimi monthly parser keeps min monthly balance paired with its own reset timestamp",
        km_paired["weekly_rem_pct"] == 20.0
        and abs(km_paired["weekly_resets_at"] - (base_now + 480 * 3600)) < 0.01
        and km_paired_c["state"] in ("DEFICIT", "CONSERVE")
        and km_paired_c["weekly_opportunity"] == "DEFICIT"
        and "EXPIRING_SURPLUS" not in (km_paired_c["state"], km_paired_c["weekly_opportunity"]),
    ))

    km_dual = parse_omp_usage_payload(kimi_plan_payload(
        wk_pct=60.0, mo_entries=[("limit_month_total", "Monthly total", 80.0, 356.0)],
    ), now=base_now)["kimi"]
    km_no7d = parse_omp_usage_payload(kimi_plan_payload(
        wk_pct=None, mo_entries=[("kimi_custom", "Monthly allowance", 75.0, 300.0)],
    ), now=base_now)["kimi"]
    tests.append((
        "kimi active dual-metered 7d stays weekly while missing/label-only monthly is selected without 7d",
        km_dual["weekly_rem_pct"] == 60.0 and km_dual["quota_period"] == "weekly"
        and km_dual["weekly_window_hours"] == 168.0
        and km_no7d["weekly_rem_pct"] == 75.0 and km_no7d["quota_period"] == "monthly"
        and km_no7d["weekly_window_hours"] == 720.0,
    ))
    tests.append((
        "legacy 7d-only kimi parser output stays weekly 168h",
        p_omp["kimi"]["weekly_rem_pct"] == 94.9 and p_omp["kimi"]["quota_period"] == "weekly"
        and p_omp["kimi"]["weekly_window_hours"] == 168.0,
    ))

    dead_collectors = {
        "_collect_omp": Mock(return_value={}), "_collect_pi_wham": Mock(return_value={}),
        "_collect_claude": Mock(return_value={}), "_collect_muse": Mock(return_value={}),
        "_collect_agy_cache": Mock(return_value={}),
    }
    with patch.dict(globals(), dead_collectors):
        km_carried_snap = collect_live_snapshot(
            {"collected_at": base_now - 60, "pools": {"kimi": km_rec}}, now=base_now)
    km_carried_ev = evaluate_all(km_carried_snap, now=base_now, reg_data={})
    tests.append((
        "monthly window_hours and quota_period survive snapshot carry-forward and evaluation merge",
        km_carried_snap["pools"]["kimi"].get("weekly_window_hours") == 720.0
        and km_carried_snap["pools"]["kimi"].get("quota_period") == "monthly"
        and km_carried_ev["pools"]["kimi"]["weekly_window_hours"] == 720.0
        and km_carried_ev["pools"]["kimi"]["quota_period"] == "monthly"
        and _display_rows(km_carried_ev)[0][0]["quota_period"] == "monthly"
        and _pool_window_hours({}) == 168.0
        and _pool_window_hours({"weekly_window_hours": float("nan")}) == 168.0
        and weekly_pacing(80.0, 356.0, window_hours=0)["lambda_wk"] == weekly_pacing(80.0, 356.0)["lambda_wk"],
    ))

    scale_pairs = (
        (100.0, 168.0), (90.0, 150.0), (85.0, 120.0), (85.0, 96.0), (80.0, 84.0),
        (92.0, 45.0), (60.0, 40.0), (50.0, 84.0), (65.0, 144.0), (50.0, 144.0),
        (35.0, 144.0), (8.0, 20.0), (10.0, 3.0),
    )
    scale_ok = True
    for w_hours in (168.0, 336.0, 720.0, 264.0):
        for rem_s, h_s in scale_pairs:
            base_p = weekly_pacing(rem_s, h_s, window_hours=WEEKLY_WINDOW_HOURS)
            scaled_p = weekly_pacing(rem_s, h_s * (w_hours / WEEKLY_WINDOW_HOURS), window_hours=w_hours)
            if abs(scaled_p["lambda_wk"] - base_p["lambda_wk"]) > 1e-9:
                scale_ok = False
            if scaled_p["weekly_opportunity"] != base_p["weekly_opportunity"]:
                scale_ok = False
            if base_p["h_start_hours"] is not None and (
                    scaled_p["h_start_hours"] is None
                    or abs(scaled_p["h_start_hours"] - base_p["h_start_hours"] * (w_hours / WEEKLY_WINDOW_HOURS)) > 1e-9):
                scale_ok = False
    tests.append((
        "weekly_pacing is scale-invariant on normalized h_equiv across 7d/14d/30d/arbitrary windows",
        scale_ok
        and all(weekly_pacing(rem_s, h_s, window_hours=168.0) == weekly_pacing(rem_s, h_s)
                for rem_s, h_s in scale_pairs),
    ))

    hs_14d_raw = [weekly_pacing(rem_s, h_eq * 2.0, window_hours=336.0)["h_start_hours"]
                  for h_eq in (50.0, 70.0, 72.0, 84.0, 90.0) for rem_s in range(10, 101)]
    hs_30d_raw = [weekly_pacing(rem_s, h_eq * (720.0 / 168.0), window_hours=720.0)["h_start_hours"]
                  for h_eq in (50.0, 70.0, 72.0, 84.0, 90.0) for rem_s in range(10, 101)]
    hs_14d_range = [v for v in hs_14d_raw if v is not None]
    hs_30d_range = [v for v in hs_30d_raw if v is not None]
    tests.append((
        "h_start_hours scales proportionally to real wall-clock hours for 14d (144-192h) and 30d (308.6-411.4h)",
        bool(hs_14d_range) and bool(hs_30d_range)
        and all(144.0 <= v <= 192.0 for v in hs_14d_range) and min(hs_14d_range) < 145.0 and max(hs_14d_range) > 191.0
        and all(308.57 - 1e-6 <= v <= 411.43 + 1e-6 for v in hs_30d_range)
        and min(hs_30d_range) < 310.0 and max(hs_30d_range) > 410.0,
    ))

    km_day18 = classify_pool(parse_omp_usage_payload(kimi_plan_payload(
        wk_pct=100.0, mo_entries=[("limit_month_total", "Monthly total", 75.0, 288.0)],
    ), now=base_now)["kimi"], now=base_now)
    km_day15 = classify_pool(parse_omp_usage_payload(kimi_plan_payload(
        wk_pct=100.0, mo_entries=[("limit_month_total", "Monthly total", 80.0, 360.0)],
    ), now=base_now)["kimi"], now=base_now)
    wk_2d_left = classify_pool({
        "pool": "kimi", "conf": "high", "weekly_rem_pct": 80.0,
        "weekly_resets_at": base_now + 48 * 3600, "weekly_window_hours": 168.0, "quota_period": "weekly",
        "window_5h_rem_pct": 95.0,
    }, now=base_now)
    tests.append((
        "kimi monthly proportional expiry: Day 18 burns, Day 15 midpoint stays NORMAL (0.85), wall-clock bucket order",
        km_day18["state"] == km_day18["weekly_opportunity"] == "EXPIRING_SURPLUS"
        and km_day15["state"] == "NORMAL" and abs(km_day15["lambda_wk"] - 0.85) < 1e-12
        and wk_2d_left["reset_bucket"] < km_day18["reset_bucket"]
        and wk_2d_left["reset_bucket"] == 2.0 and km_day18["reset_bucket"] == 6.6,
    ))

    ladder_buckets = [
        reset_bucket(0.5, 0.0, hrs, 100.0, window_hours=max(168.0, hrs))
        for hrs in (1.0, 25.0, 49.0, 73.0, 97.0, 121.0, 145.0, 168.0, 240.0, 384.0, 600.0)
    ] + [reset_bucket(1.2, 0.0, 240.0, 100.0, window_hours=720.0)]
    coarse_16d = reset_bucket(0.5, 0.0, 16 * 24.0, 100.0, window_hours=720.0)
    coarse_19d = reset_bucket(0.5, 0.0, 19 * 24.0, 100.0, window_hours=720.0)
    tests.append((
        "reset_bucket hierarchical divide-and-conquer tiers are monotonic and suppress 7-21d day churn",
        ladder_buckets == [0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 6.5, 6.6, 6.7, 6.8, 7.0]
        and all(a < b for a, b in zip(ladder_buckets, ladder_buckets[1:]))
        and coarse_16d == coarse_19d == 6.7
        and reset_bucket(0.5, 0.0, 200.0, 40.0, window_hours=720.0) == 6.6  # ahead of 720h pace (27.8%)
    ))

    # 2. pi wham/usage parser + account deduplication with gpt-omp
    wham_fixture = {
        "plan_type": "plus",
        "email": "zqy9911@example.com",
        "rate_limit": {
            "primary_window": {"used_percent": 12, "reset_at": base_now + 13000},
            "secondary_window": {"used_percent": 21, "reset_at": base_now + 46 * 3600 + 30},
        },
    }
    p_pi = parse_pi_wham_payload(wham_fixture, now=base_now)
    all_pools = dict(p_omp)
    all_pools["gpt-pi"] = p_pi
    deduplicate_gpt_pools(all_pools)
    tests.append((
        "pi wham/usage redacts email, deduplicates shared account with gpt-omp, and carries reset credits",
        p_pi["email_hint"] == "zq*" and "@" not in str(p_pi)
        and all_pools["gpt-omp"].get("shared_account_with") == "gpt-pi"
        and all_pools["gpt-pi"].get("reset_credits_count") == 1,
    ))

    # 2b. Multi-account omp codex selection against shared gpt-pi account
    def _codex_rep(email, cred_id, plan, h5_pct, wk_pct, *, rc=1, window_id="7d", reset_off=46 * 3600):
        lims = [{"id": "openai-codex:primary", "window": {"id": "5h", "resetsAt": int((base_now + 13000) * 1000)},
                 "amount": {"remainingFraction": h5_pct / 100.0}, "status": "ok"}]
        if window_id == "30d":
            lims.append({"id": "openai-codex:secondary", "window": {"id": "30d", "resetsAt": int((base_now + 86400 * 30) * 1000)},
                         "amount": {"remainingFraction": wk_pct / 100.0}, "status": "ok"})
        else:
            lims.append({"id": "openai-codex:secondary", "window": {"id": "7d", "resetsAt": int((base_now + reset_off) * 1000)},
                         "amount": {"remainingFraction": wk_pct / 100.0}, "status": "ok"})
        return {
            "provider": "openai-codex", "fetchedAt": int(base_now * 1000),
            "metadata": {"planType": plan, "email": email, "credentialId": cred_id, "limitReached": False},
            "limits": lims,
            "resetCredits": {"availableCount": rc, "credits": [
                {"expiresAt": "2026-12-12T21:40:45Z", "status": "available"}
            ]} if rc else {"availableCount": 0, "credits": []},
        }

    zq_plus = _codex_rep("zq*", 1, "plus", 95, 78)
    acc76_plus = _codex_rep("76*", 5, "plus", 99, 100, reset_off=59 * 3600)
    acc76_free = _codex_rep("76*", 2, "free", 100, 100, rc=0, window_id="30d")

    # (a) Two paid omp accounts: zq* matches gpt-pi, 76* is independent -> gpt-omp selects 76*.
    dual_pools = parse_omp_usage_payload({"reports": [zq_plus, acc76_plus]}, now=base_now)
    pi_dual = parse_pi_wham_payload(wham_fixture, now=base_now)  # zq* without reset credits
    dual_pools["gpt-pi"] = pi_dual
    deduplicate_gpt_pools(dual_pools)
    omp_dual = dual_pools["gpt-omp"]
    tests.append((
        "multi-account omp selects distinct paid 76* over pi-shared zq* and carries zq* reset credits to gpt-pi",
        omp_dual["email_hint"] == "76*" and omp_dual.get("credential_id") == 5
        and omp_dual["weekly_rem_pct"] == 100.0 and omp_dual["window_5h_rem_pct"] == 99.0
        and omp_dual["reset_credits_count"] == 1 and omp_dual.get("extra_shared_accounts") == 1
        and "shared_account_with" not in omp_dual and "shared_aliases" not in pi_dual
        and pi_dual["weekly_rem_pct"] == 79.0 and pi_dual.get("reset_credits_count") == 1
        and pi_dual.get("reset_credits_soonest") == _iso_to_epoch("2026-12-12T21:40:45Z")
        and "_codex_candidates" not in omp_dual and "_codex_candidates" not in json.dumps(dual_pools),
    ))

    # Standalone parse without pi picks the healthiest paid account and strips scratch list when deduped.
    standalone = parse_omp_usage_payload({"reports": [zq_plus, acc76_plus]}, now=base_now)
    standalone_has_scratch = standalone["gpt-omp"].get("email_hint") == "76*" and len(standalone["gpt-omp"].get("_codex_candidates", [])) == 2
    deduplicate_gpt_pools(standalone)
    tests.append((
        "standalone omp parser ranks healthiest paid account first and dedup strips _codex_candidates without gpt-pi",
        standalone_has_scratch and standalone["gpt-omp"]["email_hint"] == "76*"
        and "_codex_candidates" not in standalone["gpt-omp"],
    ))

    # (b) One paid (shared with pi) + one free omp account -> keeps shared paid account, never downgrades to free.
    paid_free_pools = parse_omp_usage_payload({"reports": [zq_plus, acc76_free]}, now=base_now)
    pi_pf = parse_pi_wham_payload(wham_fixture, now=base_now)
    paid_free_pools["gpt-pi"] = pi_pf
    deduplicate_gpt_pools(paid_free_pools)
    omp_pf = paid_free_pools["gpt-omp"]
    tests.append((
        "paid omp account shared with gpt-pi is not replaced by a free omp account",
        omp_pf["email_hint"] == "zq*" and omp_pf["plan_type"] == "plus"
        and omp_pf.get("shared_account_with") == "gpt-pi" and pi_pf.get("shared_aliases") == ["gpt-omp"]
        and omp_pf.get("extra_free_accounts") == 1 and pi_pf.get("reset_credits_count") == 1
        and "_codex_candidates" not in omp_pf,
    ))

    # (c) Single paid omp account matching gpt-pi -> existing bidirectional shared behavior preserved.
    single_pools = parse_omp_usage_payload({"reports": [zq_plus]}, now=base_now)
    pi_single = parse_pi_wham_payload(wham_fixture, now=base_now)
    single_pools["gpt-pi"] = pi_single
    deduplicate_gpt_pools(single_pools)
    single_reverse = parse_omp_usage_payload({"reports": [dict(zq_plus, resetCredits={"availableCount": 0, "credits": []})]}, now=base_now)
    pi_rev = dict(parse_pi_wham_payload(wham_fixture, now=base_now), reset_credits_count=1, reset_credits_soonest=base_now + 3600)
    single_reverse["gpt-pi"] = pi_rev
    deduplicate_gpt_pools(single_reverse)
    tests.append((
        "single paid omp account matching gpt-pi preserves shared aliases and bidirectional credit carry",
        single_pools["gpt-omp"].get("shared_account_with") == "gpt-pi"
        and pi_single.get("shared_aliases") == ["gpt-omp"] and pi_single.get("reset_credits_count") == 1
        and "_codex_candidates" not in single_pools["gpt-omp"]
        and single_reverse["gpt-omp"].get("shared_account_with") == "gpt-pi"
        and single_reverse["gpt-omp"].get("reset_credits_count") == 1
        and single_reverse["gpt-omp"].get("reset_credits_soonest") == base_now + 3600,
    ))

    # 3. Claude /usage text parser (including 11:30pm, 1pm, and Dec->Jan rollover)
    claude_txt = (
        "Current session: 40% used · resets Dec 8 at 11:30pm (America/Los_Angeles)\n"
        "Current week (all models): 5% used · resets Dec 14 at 1pm (America/Los_Angeles)\n"
    )
    p_cl = parse_claude_usage_text(claude_txt, now=base_now)
    dec30 = datetime.datetime(2026, 12, 30, 15, 0, 0, tzinfo=ZoneInfo("America/Los_Angeles")).timestamp()
    p_cl_roll = parse_claude_usage_text(
        "Current week (all models): 10% used · resets Jan 2 at 12am (America/Los_Angeles)",
        now=dec30,
    )
    roll_dt = datetime.datetime.fromtimestamp(p_cl_roll["weekly_resets_at"], tz=ZoneInfo("America/Los_Angeles"))
    tests.append((
        "claude /usage parser handles 11:30pm, 1pm, and Dec->Jan year rollover",
        p_cl is not None and p_cl["window_5h_rem_pct"] == 60.0 and p_cl["weekly_rem_pct"] == 95.0
        and abs((p_cl["window_5h_resets_at"] - base_now) - 3.5 * 3600) < 60
        and roll_dt.year == 2027 and roll_dt.month == 1 and roll_dt.day == 2 and roll_dt.hour == 0,
    ))
    p_cl_yr = parse_claude_usage_text(
        "Current session: 25% used · resets 5:30pm (America/Los_Angeles)\n"
        "Current week (all models): 6% used · day 1 of 7 · resets Jan 4, 2027 at 1pm (America/Los_Angeles)\n",
        now=dec30,
    )
    yr_wk_dt = datetime.datetime.fromtimestamp(p_cl_yr["weekly_resets_at"], tz=ZoneInfo("America/Los_Angeles"))
    yr_h5_dt = datetime.datetime.fromtimestamp(p_cl_yr["window_5h_resets_at"], tz=ZoneInfo("America/Los_Angeles"))
    tests.append((
        "claude /usage parser handles explicit ', YYYY' cross-year date and time-only session reset",
        p_cl_yr is not None and p_cl_yr["weekly_rem_pct"] == 94.0 and p_cl_yr["window_5h_rem_pct"] == 75.0
        and yr_wk_dt.year == 2027 and yr_wk_dt.month == 1 and yr_wk_dt.day == 4 and yr_wk_dt.hour == 13
        and yr_h5_dt.year == 2026 and yr_h5_dt.month == 12 and yr_h5_dt.day == 30 and yr_h5_dt.hour == 17 and yr_h5_dt.minute == 30,
    ))

    # 4. Muse & agy cache parsers
    p_muse = parse_muse_usage_payload(
        {"allowance": {"asOfMs": int(base_now * 1000), "tier": "High", "weekly": {"usedPercent": 0, "resetsAtMs": int((base_now + 116 * 3600) * 1000)}, "window": {"usedPercent": 0, "resetsAtMs": int((base_now + 9000) * 1000)}}},
        now=base_now,
    )
    p_agy = parse_agy_cache_payload(
        {"tier": "Ultra", "lastRefreshed": int(base_now * 1000), "providerQuota": {"google": {"weekly": {"remainingFraction": 0.928, "resetTime": "2026-12-12T21:52:27Z"}, "fiveHour": {"remainingFraction": 0.779, "resetTime": "2026-12-09T06:16:11Z"}}, "claude": {"weekly": {"remainingFraction": 0.453}}}},
        now=base_now,
    )
    tests.append((
        "muse and agy-check cache parsers extract weekly/5h remaining % cleanly",
        p_muse["weekly_rem_pct"] == 100.0 and p_agy["weekly_rem_pct"] == 92.8 and p_agy["agy_claude_weekly_rem"] == 45.3,
    ))

    for muse_window, muse_rem_key in (("window", "window_5h_rem_pct"), ("weekly", "weekly_rem_pct")):
        for reset_offset in (-5.569, 0, 1, None):
            muse_window_fixture = {"usedPercent": 100}
            if reset_offset is not None:
                muse_window_fixture["resetsAtMs"] = int((base_now + reset_offset) * 1000)
            muse_rollover = parse_muse_usage_payload({"allowance": {
                "asOfMs": int(base_now * 1000), muse_window: muse_window_fixture,
            }}, now=base_now + 60)
            tests.append((f"muse {muse_window} exhaustion uses fetched timestamp at reset offset {reset_offset}",
                          muse_rollover["exhausted"] is (reset_offset is None or reset_offset > 0)
                          and muse_rollover[muse_rem_key] == 0.0 and muse_rollover["fetched_at"] == base_now))
    tests.append(("muse expired exhausted window never masks exhaustion in another active window",
                  all(parse_muse_usage_payload({"allowance": {
                      "asOfMs": int(base_now * 1000),
                      expired: {"usedPercent": 100, "resetsAtMs": int(base_now * 1000)},
                      active: {"usedPercent": 100, "resetsAtMs": int((base_now + 3600) * 1000)},
                  }}, now=base_now)["exhausted"] is True
                      for expired, active in (("window", "weekly"), ("weekly", "window")))))

    dual_agy_fixture = {
        "tier": "Ultra", "lastRefreshed": int(base_now * 1000),
        "providerQuota": {
            "google": {"weekly": {"remainingFraction": 0.9, "resetTime": "2026-12-10T04:00:00Z"},
                       "fiveHour": {"remainingFraction": 0.8, "resetTime": "2026-12-09T08:00:00Z"}},
            "claude": {"weekly": {"remainingFraction": 0.7, "resetTime": "2026-12-11T04:00:00Z"},
                       "fiveHour": {"remainingFraction": 0.6, "resetTime": "2026-12-09T09:00:00Z"}},
        },
    }
    dual_agy = parse_agy_cache_pools(dual_agy_fixture, now=base_now)
    tests.append(("agy cache exposes independent Google and Claude weekly/5h quota and resets",
                  set(dual_agy) == {"agy", "agy-3p"}
                  and dual_agy["agy"] == parse_agy_cache_payload(dual_agy_fixture, now=base_now)
                  and dual_agy["agy"]["weekly_rem_pct"] == 90.0 and dual_agy["agy"]["window_5h_rem_pct"] == 80.0
                  and dual_agy["agy-3p"]["weekly_rem_pct"] == 70.0 and dual_agy["agy-3p"]["window_5h_rem_pct"] == 60.0
                  and dual_agy["agy-3p"]["weekly_resets_at"] - dual_agy["agy"]["weekly_resets_at"] == 86400
                  and dual_agy["agy-3p"]["window_5h_resets_at"] - dual_agy["agy"]["window_5h_resets_at"] == 3600
                  and dual_agy["agy-3p"]["source"] == "agy-check cache" and dual_agy["agy-3p"]["conf"] == "high"
                  and dual_agy["agy-3p"]["tier"] == "Ultra" and not dual_agy["agy-3p"]["exhausted"]))
    def _agy_iso(ts: float) -> str:
        return datetime.datetime.fromtimestamp(ts, tz=datetime.timezone.utc).isoformat()

    google_model_fallback_fixture = {
        "tier": "Ultra", "lastRefreshed": int(base_now * 1000),
        "providerQuota": {
            "google": {"weekly": {"remainingFraction": 0.84, "resetTime": _agy_iso(base_now + 86400)}},
        },
        "data": [
            {"modelProvider": "MODEL_PROVIDER_GOOGLE", "modelId": "gemini-3-pro",
             "windows": {"fiveHour": {"remainingFraction": 0.5, "resetTime": _agy_iso(base_now + 3600),
                                     "updatedAt": int((base_now - 100) * 1000)}}},
            {"label": "Gemini 3 Flash",
             "windows": {"fiveHour": {"remainingFraction": 0.62, "resetTime": _agy_iso(base_now + 1800),
                                     "updatedAt": int((base_now - 10) * 1000)}}},
            {"provider": "google", "name": "gemini-3-pro-high",
             "windows": {"fiveHour": {"remainingFraction": 0.45, "resetTime": _agy_iso(base_now + 1800),
                                     "fetchedAt": int((base_now - 10) * 1000)}}},
            {"modelId": "gemini-expired", "provider": "google",
             "windows": {"fiveHour": {"remainingFraction": 0.99, "resetTime": _agy_iso(base_now - 4),
                                     "updatedAt": int(base_now * 1000)}}},
            {"modelId": "claude-opus-5-5", "modelProvider": "MODEL_PROVIDER_ANTHROPIC",
             "windows": {"fiveHour": {"remainingFraction": 0.99, "resetTime": _agy_iso(base_now + 3600),
                                     "updatedAt": int(base_now * 1000)}}},
            {"label": "Gemini Claude router",
             "windows": {"fiveHour": {"remainingFraction": 0.98, "resetTime": _agy_iso(base_now + 3600),
                                     "updatedAt": int(base_now * 1000)}}},
        ],
    }
    google_fb_rec = parse_agy_cache_payload(google_model_fallback_fixture, now=base_now)
    tests.append(("agy Google 5h model fallback picks newest unexpired Gemini window with lowest-fraction tie-break and ignores Claude",
                  google_fb_rec["window_5h_rem_pct"] == 45.0
                  and google_fb_rec["window_5h_resets_at"] == base_now + 1800
                  and google_fb_rec["window_5h_status"] == ""))

    google_rollover_fixture = {
        "tier": "Ultra", "lastRefreshed": int(base_now * 1000),
        "providerQuota": {
            "google": {"weekly": {"remainingFraction": 0.84, "resetTime": _agy_iso(base_now + 86400)}},
        },
        "data": [
            {"modelProvider": "MODEL_PROVIDER_GOOGLE", "modelId": "gemini-3-pro",
             "windows": {"fiveHour": {"remainingFraction": 0.743,
                                     "resetTime": _agy_iso(base_now - 4)}}},
            {"modelId": "claude-opus-5-5", "modelProvider": "MODEL_PROVIDER_ANTHROPIC",
             "windows": {"fiveHour": {"remainingFraction": 0.91,
                                     "resetTime": _agy_iso(base_now + 3600)}}},
        ],
    }
    google_rollover_pools = parse_agy_cache_pools(google_rollover_fixture, now=base_now)
    google_rollover_rec = google_rollover_pools["agy"]
    rollover_snap = {"collected_at": base_now, "pools": google_rollover_pools}
    rollover_ev = evaluate_all(rollover_snap, now=base_now)
    rollover_rows, _, _ = _display_rows(rollover_ev)
    rollover_row = next((r for r in rollover_rows if r["pool"] == "agy"), {})
    rollover_view = candidate_view(rollover_snap, {}, {"agents": {}, "roster_order": []}, now=base_now)
    prior_unexpired_5h = dict(google_rollover_rec, window_5h_rem_pct=61.0,
                              window_5h_resets_at=base_now + 1200)
    merged_rollover = _merge_agy_cache_record(prior_unexpired_5h, google_rollover_rec, base_now)
    tests.append(("agy Google 5h rollover gap reports awaiting_update without reusing expired fraction and propagates to pools and rows",
                  google_rollover_rec["window_5h_rem_pct"] is None
                  and google_rollover_rec["window_5h_resets_at"] is None
                  and google_rollover_rec["window_5h_status"] == "awaiting_update"
                  and not google_rollover_rec.get("no_5h_window")
                  and not google_rollover_rec["exhausted"]
                  and rollover_ev["pools"]["agy"]["window_5h_status"] == "awaiting_update"
                  and rollover_ev["pools"]["agy"]["window_5h_rem_pct"] is None
                  and rollover_view["pools"]["agy"]["window_5h_status"] == "awaiting_update"
                  and rollover_row.get("window_5h_status") == "awaiting_update"
                  and rollover_row.get("window_5h_rem_pct") is None
                  and merged_rollover is not None
                  and merged_rollover["window_5h_rem_pct"] == 61.0
                  and merged_rollover["window_5h_status"] == ""
                  and classify_pool(merged_rollover, now=base_now)["window_5h_status"] == ""))

    claude_full_5h_pools = parse_agy_cache_pools({
        "tier": "Ultra", "lastRefreshed": int(base_now * 1000),
        "providerQuota": {
            "google": {"weekly": {"remainingFraction": 0.84, "resetTime": _agy_iso(base_now + 86400)}},
            "claude": {"weekly": {"remainingFraction": 0.9, "resetTime": _agy_iso(base_now + 86400)},
                       "fiveHour": {"remainingFraction": 1, "resetTime": None}},
        },
    }, now=base_now)
    tests.append(("agy Claude 5h remainingFraction 1 with null resetTime stays 100% with no awaiting_update status",
                  claude_full_5h_pools["agy-3p"]["window_5h_rem_pct"] == 100.0
                  and claude_full_5h_pools["agy-3p"]["window_5h_resets_at"] is None
                  and claude_full_5h_pools["agy-3p"]["window_5h_status"] == ""
                  and classify_pool(claude_full_5h_pools["agy-3p"], now=base_now)["window_5h_status"] == ""))
    warm_prior_5h = dict(
        parse_agy_cache_payload({
            "tier": "Ultra", "lastRefreshed": int((base_now - 30) * 1000),
            "providerQuota": {"google": {
                "weekly": {"remainingFraction": 0.84, "resetTime": _agy_iso(base_now + 86400)},
                "fiveHour": {"remainingFraction": 0.5, "resetTime": _agy_iso(base_now + 1800)},
            }},
        }, now=base_now - 30),
        window_5h_status="",
    )
    incoming_model_replacement_fixture = {
        "tier": "Ultra", "lastRefreshed": int(base_now * 1000),
        "providerQuota": {
            "google": {
                "weekly": {"remainingFraction": 0.84, "resetTime": _agy_iso(base_now + 86400)},
                "fiveHour": {"remainingFraction": 0.5, "resetTime": _agy_iso(base_now - 120)},
            },
        },
        "data": [{
            "modelProvider": "MODEL_PROVIDER_GOOGLE", "modelId": "gemini-3-pro",
            "windows": {"fiveHour": {"remainingFraction": 0.0, "resetTime": _agy_iso(base_now + 3600),
                                    "updatedAt": int(base_now * 1000)}},
        }],
    }
    replacement_rec = parse_agy_cache_payload(incoming_model_replacement_fixture, now=base_now)
    merged_replacement = _merge_agy_cache_record(warm_prior_5h, replacement_rec, base_now)
    tests.append(("agy unexpired Gemini model fallback ignores stale provider 5h lag and updates warm snapshot to 0% exhaustion",
                  replacement_rec["conf"] == "high"
                  and replacement_rec.get("stale_carry_forward") is not True
                  and replacement_rec.get("stale_at_fetch") is not True
                  and replacement_rec["window_5h_rem_pct"] == 0.0
                  and replacement_rec["window_5h_resets_at"] == base_now + 3600
                  and replacement_rec["window_5h_status"] == ""
                  and replacement_rec["exhausted"] is True
                  and merged_replacement is not None
                  and merged_replacement["window_5h_rem_pct"] == 0.0
                  and merged_replacement["window_5h_status"] == ""
                  and merged_replacement["exhausted"] is True))
    fallback_agy_fixture = json.loads(json.dumps(dual_agy_fixture))
    del fallback_agy_fixture["providerQuota"]["claude"]["fiveHour"]
    fallback_agy_fixture["data"] = [
        {"provider": "Google", "remainingFraction": 0.0},
        {"provider": "Anthropic", "remainingFraction": 0.5, "resetTime": "2026-12-09T10:00:00Z"},
        {"modelId": "claude-opus-5-5", "quotaInfo": {"remainingFraction": 0.3, "resetTime": "2026-12-09T11:00:00Z"}},
        {"label": "Claude Sonnet", "remainingFraction": "invalid"},
    ]
    fallback_agy = parse_agy_cache_pools(fallback_agy_fixture, now=base_now)["agy-3p"]
    tests.append(("agy Claude 5h falls back to tightest valid Anthropic data entry with its reset",
                  fallback_agy["weekly_rem_pct"] == 70.0 and fallback_agy["window_5h_rem_pct"] == 30.0
                  and fallback_agy["window_5h_resets_at"] == _iso_to_epoch("2026-12-09T11:00:00Z")
                  and parse_agy_cache_pools(dict(dual_agy_fixture, data=fallback_agy_fixture["data"]), now=base_now)["agy-3p"]["window_5h_rem_pct"] == 60.0))
    tests.append(("agy Claude accepts weekly-only or 5h-only quotas, including exhaustion",
                  all(parse_agy_cache_pools({"providerQuota": {"claude": {window: {"remainingFraction": 0}}}}, now=base_now)["agy-3p"]["exhausted"]
                      for window in ("weekly", "fiveHour"))))
    data_only_claude = {
        "tier": "Ultra", "lastRefreshed": int(base_now * 1000),
        "providerQuota": {"google": {"weekly": {"remainingFraction": 0.9}}},
        "data": [{"id": "claude-opus-5-5-high", "modelProvider": "MODEL_PROVIDER_ANTHROPIC",
                  "remainingFraction": 0.0, "resetTime": "2026-12-09T11:00:00Z"}],
    }
    parsed_data_only = parse_agy_cache_pools(data_only_claude, now=base_now)
    tests.append(("agy Claude data[] fallback works even when providerQuota.claude is absent and matches modelProvider",
                  "agy-3p" in parsed_data_only and parsed_data_only["agy-3p"]["exhausted"] is True
                  and parsed_data_only["agy-3p"]["window_5h_rem_pct"] == 0.0))
    tests.append(("agy Claude pool requires valid finite numeric quota; missing cache stays backward compatible",
                  all("agy-3p" not in parse_agy_cache_pools({"providerQuota": {"claude": {"weekly": {"remainingFraction": value}}}}, now=base_now)
                      for value in (None, True, "0.5", float("nan"), float("inf")))
                  and all(parse_agy_cache_pools(value, now=base_now) == {} and parse_agy_cache_payload(value, now=base_now) is None
                          for value in (None, [], {}, {"providerQuota": []}))))
    with tempfile.TemporaryDirectory() as td:
        cache_path = os.path.join(td, "agy-quota.json")
        with open(cache_path, "w", encoding="utf-8") as stream:
            json.dump(dual_agy_fixture, stream)
        collected_agy = _collect_agy_cache(cache_path, allow_upstream_refresh=False, now=base_now)
        with patch.dict(globals(), {name: Mock(return_value={}) for name in
                                   ("_collect_omp", "_collect_pi_wham", "_collect_claude", "_collect_muse")}), \
                patch.dict(globals(), _collect_agy_cache=Mock(return_value=collected_agy)):
            live_agy = collect_live_snapshot(now=base_now)
        tests.append(("agy live collector and snapshot retain both independent quota pools",
                      collected_agy == dual_agy and live_agy["pools"] == dual_agy and not live_agy["refresh_failed"]))

    def agy_reset_fixture(weekly_offset=7 * 86400, five_hour_offset=5 * 3600,
                          remaining=1.0, tier="Ultra", **identity):
        windows = {}
        for window, offset in (("weekly", weekly_offset), ("fiveHour", five_hour_offset)):
            windows[window] = {"remainingFraction": remaining}
            if offset is not None:
                windows[window]["resetTime"] = datetime.datetime.fromtimestamp(
                    base_now + offset, tz=datetime.timezone.utc).isoformat()
        return {
            "tier": tier, "lastRefreshed": int(base_now * 1000),
            "providerQuota": {provider: copy.deepcopy(windows) for provider in ("google", "claude")},
            **identity,
        }

    # Cache freshness uses upstream metadata, not the timestamp of this read.
    fresh_cache = dict(agy_reset_fixture(remaining=0.91), expiresAt=int((base_now + 300) * 1000))
    for field, value, stale in (
        ("expiresAt", base_now - 60.001, True), ("expiresAt", base_now - 60, True),
        ("expiresAt", base_now - 59.999, False), ("expiresAt", base_now + 300, False),
    ):
        for scale in (1, 1000):
            tests.append((f"agy cache expiry boundary {value - base_now:.3f}s scale {scale}",
                          _agy_cache_is_stale(dict(fresh_cache, **{field: value * scale}), base_now) is stale))
    for age, stale in ((900, False), (900.001, True), (34 * 3600, True)):
        legacy_cache = agy_reset_fixture()
        legacy_cache["lastRefreshed"] = base_now - age
        tests.append((f"agy legacy cache age boundary {age}s",
                      _agy_cache_is_stale(legacy_cache, base_now) is stale))
    tests.append(("agy legacy cache missing or invalid timestamps is stale",
                  all(_agy_cache_is_stale({"lastRefreshed": value}, base_now)
                      for value in (None, True, "invalid", float("nan")))))
    for provider in ("google", "claude"):
        for window in ("fiveHour", "weekly"):
            for offset, stale in ((-5.001, True), (-5, True), (-4.999, False), (1, False)):
                fixture = copy.deepcopy(fresh_cache)
                fixture["lastRefreshed"] = int((base_now - 34 * 3600) * 1000)
                fixture["providerQuota"][provider][window]["resetTime"] = datetime.datetime.fromtimestamp(
                    base_now + offset, tz=datetime.timezone.utc).isoformat()
                tests.append((f"agy cache {provider} {window} rollover lag {offset}s",
                              _agy_cache_is_stale(fixture, base_now) is stale))
            for last in (None, base_now - 5, base_now):
                fixture = copy.deepcopy(fresh_cache)
                fixture["lastRefreshed"] = last
                fixture["providerQuota"][provider][window]["resetTime"] = datetime.datetime.fromtimestamp(
                    base_now - 5, tz=datetime.timezone.utc).isoformat()
                tests.append((f"agy cache {provider} {window} rollover observed at {last}",
                              _agy_cache_is_stale(fixture, base_now) is (last is None)))
    tests.append(("agy freshness ignores malformed provider/window/reset metadata",
                  all(not _agy_cache_is_stale(dict(fresh_cache, providerQuota=quota), base_now)
                      for quota in (None, [], {"google": []}, {"claude": {"weekly": None}},
                                    {"google": {"fiveHour": {"resetTime": "invalid"}}}))))
    cache_reader = _collect_agy_cache

    def _collect_agy_cache_test_reader(path):
        return cache_reader(path, allow_upstream_refresh=False, now=base_now)

    cache_other_collectors = {name: Mock(return_value={}) for name in (
        "_collect_omp", "_collect_pi_wham", "_collect_claude", "_collect_muse")}
    cache_other_collectors["_codex_pool_configured"] = Mock(return_value=False)
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td, \
            patch.dict(os.environ, {"AGY_BUDGET_DIR": td}), \
            patch("subprocess.run", side_effect=AssertionError("unexpected live collector")) as cache_run:
        cache_path = os.path.join(td, "cache.json")
        _atomic_write_json(cache_path, fresh_cache)
        fresh_pools = _collect_agy_cache(cache_path, allow_upstream_refresh=False, now=base_now)
        with patch.dict(globals(), dict(cache_other_collectors, _collect_agy_cache=Mock(return_value=fresh_pools))):
            fresh_snap = collect_live_snapshot(now=base_now)
        tests.append(("fresh agy cache collects both high-confidence pools without stale flags",
                      fresh_snap["errors"] == {} and fresh_snap["refreshed_pools"] == ["agy", "agy-3p"]
                      and all(cp["conf"] == "high" and cp["cache_stale"] is False
                              for cp in evaluate_all(fresh_snap, now=base_now)["pools"].values())))
        stale_cache = agy_reset_fixture(weekly_offset=-10, five_hour_offset=-20, remaining=0.91)
        stale_cache.update(lastRefreshed=int((base_now - 34 * 3600) * 1000), expiresAt=int((base_now - 300) * 1000))
        _atomic_write_json(cache_path, stale_cache)
        for label, previous, cooled, raw_cd in (
            ("cold", None, False, {}),
            ("warm healthy", {"collected_at": base_now - 30, "pools": fresh_pools}, False, {}),
            ("warm exhausted", {"collected_at": base_now - 30, "pools": {
                pk: dict(rec, exhausted=True, window_5h_rem_pct=0.0, window_5h_resets_at=base_now - 10)
                for pk, rec in fresh_pools.items()}}, True, {}),
            ("warm elapsed cooldown", {"collected_at": base_now - 30, "pools": {
                pk: dict(rec, fetched_at=base_now - 30) for pk, rec in fresh_pools.items()}}, True,
             {pk: {"cooldown_until": base_now - 20} for pk in fresh_pools}),
            ("warm active cooldown", {"collected_at": base_now - 30, "pools": {
                pk: dict(rec, cooldown_until=base_now + 3600) for pk, rec in fresh_pools.items()}}, True, {}),
        ):
            previous_copy = copy.deepcopy(previous)
            with patch.dict(globals(), dict(cache_other_collectors, _collect_agy_cache=lambda:
                    _collect_agy_cache_test_reader(cache_path))):
                stale_snap = collect_live_snapshot(previous, now=base_now)
            ev = evaluate_all(stale_snap, now=base_now, raw_overrides=raw_cd)
            tests.append((f"stale agy cache {label} is an error, never a successful refresh",
                          stale_snap["errors"] == {"agy": "stale_cache"}
                          and stale_snap["refreshed_pools"] == [] and stale_snap["refresh_failed"] is True
                          and stale_snap["collected_at"] == (previous["collected_at"] if previous else 0.0)
                          and all(cp["cache_stale"] is True and cp["conf"] == "low"
                                  and cp["stale_carry_forward"] is True
                                  and (cp["state"] == "COOLDOWN") is cooled
                                  for cp in ev["pools"].values()) and previous == previous_copy))
            if previous:
                tests.append((f"stale agy cache {label} cannot replace carried windows or fetch timestamps",
                              all(stale_snap["pools"][pk] == dict(rec, conf="low", stale_carry_forward=True)
                                  for pk, rec in previous["pools"].items())))
            if cooled and "active" not in label:
                tests.append((f"stale agy cache {label} preserves unconfirmed recovery",
                              all(cp["refresh_pending"] and cp["recovery_unconfirmed"]
                                  for cp in ev["pools"].values())))
            rows = _display_rows(ev)[0]
            view = candidate_view(stale_snap, {}, {}, now=base_now, raw_overrides=raw_cd)
            tests.append((f"stale agy cache {label} exposes stale flag in rows and pools view",
                          all(row["cache_stale"] is True and row["allowance_unavailable"] is False for row in rows)
                          and all(cp["cache_stale"] is True for cp in view["pools"].values())))
            if previous is None:
                tests.append(("cold stale agy history is not expired-unused confirmed quota",
                              all(row["weekly_rem_pct"] == 91.0 and row["expired_unused"] is None
                                  for row in aggregate_usage(stale_snap, now=base_now, reg_data={})["pool_burn"])))
        with patch.dict(globals(), dict(cache_other_collectors,
                _collect_omp=Mock(return_value={"kimi": {"pool": "kimi", "weekly_rem_pct": 75.0}}),
                _collect_agy_cache=lambda: _collect_agy_cache_test_reader(cache_path))):
            partial_stale_snap = collect_live_snapshot(now=base_now)
        tests.append(("another collector's success cannot launder stale agy cache as refreshed",
                      partial_stale_snap["collected_at"] == base_now
                      and partial_stale_snap["refreshed_pools"] == ["kimi"]
                      and partial_stale_snap["errors"] == {"agy": "stale_cache"}
                      and all(evaluate_all(partial_stale_snap, now=base_now)["pools"][pk]["cache_stale"]
                              for pk in ("agy", "agy-3p"))))
        for label, fixture in (
            ("expiry only", dict(fresh_cache, expiresAt=base_now - 60)),
            ("reset only", dict(stale_cache, expiresAt=base_now + 300)),
            ("legacy age only", dict(agy_reset_fixture(), lastRefreshed=base_now - 901)),
        ):
            _atomic_write_json(cache_path, fixture)
            try:
                cache_reader(cache_path, now=base_now)
                rejected = False
            except _CollectorStaleCacheError as exc:
                rejected = all(rec["conf"] == "low" for rec in exc.fallback_pools.values())
            tests.append((f"agy collector rejects stale {label} with downgraded historical context", rejected))
        tests.append(("explicit cache paths and disabled upstream refresh never run subprocesses", not cache_run.called))

    tests.append(("stale-cache flag requires exact error, agy pool, and unconfirmed record",
                  _pool_cache_stale(" AGY-3P ", {"stale_at_fetch": True}, {" AGY ": "stale_cache"})
                  and _pool_cache_stale("agy-3p", {"stale_carry_forward": True}, {"agy-3p": "stale_cache"})
                  and all(not _pool_cache_stale(pk, rec, errors) for pk, rec, errors in (
                      ("muse", {"stale_carry_forward": True}, {"agy": "stale_cache"}),
                      ("agy", {}, {"agy": "stale_cache"}),
                      ("agy", {"stale_carry_forward": True}, {"agy": "stale_cache_regressed"}),
                      ("agy", {"stale_carry_forward": True}, None),
                      ("agy", {"stale_carry_forward": True}, {"agy-3p": "stale_cache"})))))
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td:
        cache_path = os.path.join(td, "cache.json")
        for contents in (None, "{broken", "[]", "null"):
            if contents is not None:
                with open(cache_path, "w", encoding="utf-8") as stream:
                    stream.write(contents)
            with patch("subprocess.run") as cache_run:
                absent_pools = cache_reader(cache_path, now=base_now)
            tests.append((f"custom missing/invalid agy cache is silent without upstream calls: {contents}",
                          absent_pools == {} and not cache_run.called))
        with patch("builtins.open", side_effect=PermissionError("unreadable")), patch("subprocess.run") as cache_run:
            tests.append(("unreadable custom agy cache is handled without upstream calls",
                          cache_reader(cache_path, now=base_now) == {} and not cache_run.called))
        # A patched default path exercises real collector control flow, with all
        # subprocess calls mocked. A successful command alone is never freshness.
        with patch.dict(globals(), DEFAULT_AGY_QUOTA_CACHE=cache_path):
            for initial in ("stale", "missing", "corrupt"):
                if initial == "stale":
                    _atomic_write_json(cache_path, stale_cache)
                elif initial == "missing":
                    os.unlink(cache_path)
                else:
                    with open(cache_path, "w", encoding="utf-8") as stream:
                        stream.write("{broken")
                def refresh_cache(*args, **kwargs):
                    _atomic_write_json(cache_path, fresh_cache)
                    return subprocess.CompletedProcess(args[0], 0, "", "")
                with patch("shutil.which", return_value="/synthetic/agy-check"), \
                        patch("subprocess.run", side_effect=refresh_cache) as cache_run, \
                        patch("time.time", side_effect=[base_now - 1, base_now]):
                    refreshed_cache = cache_reader(cache_path)
                tests.append((f"default {initial} agy cache refreshes once with bounded command and rereads",
                              refreshed_cache == fresh_pools and cache_run.call_count == 1
                              and cache_run.call_args.args == (["/synthetic/agy-check", "ls", "--refresh", "--limit", "1"],)
                              and cache_run.call_args.kwargs == {"capture_output": True, "text": True, "timeout": 15}))
            for failure in (subprocess.TimeoutExpired("agy-check", 15), RuntimeError("failed"),
                            subprocess.CompletedProcess([], 1, "", "failed")):
                _atomic_write_json(cache_path, stale_cache)
                effect = failure if isinstance(failure, Exception) else lambda *a, **k: failure
                with patch("shutil.which", return_value="/synthetic/agy-check"), \
                        patch("subprocess.run", side_effect=effect) as cache_run:
                    try:
                        cache_reader(cache_path, now=base_now)
                        stale_error = None
                    except _CollectorStaleCacheError as exc:
                        stale_error = exc
                tests.append((f"agy bounded upstream failure {type(failure).__name__} preserves stale fallback",
                              cache_run.call_count == 1 and stale_error is not None
                              and stale_error.error_tag == "stale_cache"
                              and set(stale_error.fallback_pools) == {"agy", "agy-3p"}
                              and all(rec["conf"] == "low" and rec["stale_carry_forward"] is True
                                      for rec in stale_error.fallback_pools.values())))
            local_bin = os.path.expanduser("~/.local/bin/agy-check")
            for exists in (True, False):
                with patch("shutil.which", return_value=None), patch("os.path.isfile", return_value=exists), \
                        patch("subprocess.run", side_effect=refresh_cache) as cache_run:
                    try:
                        cache_reader(cache_path, now=base_now)
                    except _CollectorStaleCacheError:
                        pass
                tests.append((f"agy-check local binary fallback exists={exists}",
                              cache_run.call_count == int(exists)
                              and (not exists or cache_run.call_args.args[0][0] == local_bin)))
                _atomic_write_json(cache_path, stale_cache)
            _atomic_write_json(cache_path, fresh_cache)
            with patch("shutil.which") as cache_which, patch("subprocess.run") as cache_run:
                tests.append(("fresh default agy cache never invokes upstream refresh",
                              cache_reader(cache_path, now=base_now) == fresh_pools
                              and not cache_which.called and not cache_run.called))

            missing_5h_cache = agy_reset_fixture(remaining=0.84)
            del missing_5h_cache["providerQuota"]["google"]["fiveHour"]
            rollover_5h_cache = copy.deepcopy(missing_5h_cache)
            rollover_5h_cache["data"] = [{
                "modelProvider": "MODEL_PROVIDER_GOOGLE", "modelId": "gemini-3-pro",
                "windows": {"fiveHour": {"remainingFraction": 0.743,
                                        "resetTime": _agy_iso(base_now - 4)}},
            }]
            for label, initial_5h_cache in (("missing", missing_5h_cache), ("awaiting_update", rollover_5h_cache)):
                initial_5h_pools = parse_agy_cache_pools(initial_5h_cache, now=base_now)
                _atomic_write_json(cache_path, initial_5h_cache)

                def write_fresh_5h(*args, **kwargs):
                    _atomic_write_json(cache_path, fresh_cache)
                    return subprocess.CompletedProcess(args[0], 0, "", "")

                with patch("shutil.which", return_value="/synthetic/agy-check"), \
                        patch("subprocess.run", side_effect=write_fresh_5h) as cache_run:
                    recovered_5h = cache_reader(cache_path, now=base_now)
                tests.append((f"default agy cache with fresh weekly but {label} 5h refreshes upstream and recovers 5h",
                              _agy_cache_missing_5h(initial_5h_cache, base_now)
                              and not _agy_cache_is_stale(initial_5h_cache, base_now)
                              and initial_5h_pools["agy"]["window_5h_rem_pct"] is None
                              and recovered_5h == fresh_pools
                              and recovered_5h["agy"]["window_5h_rem_pct"] == 91.0
                              and recovered_5h["agy"]["window_5h_status"] == ""
                              and cache_run.call_count == 1
                              and cache_run.call_args.args == (["/synthetic/agy-check", "ls", "--refresh", "--limit", "1"],)))

                # Upstream may still report no new-window 5h after refresh: return weekly cleanly.
                _atomic_write_json(cache_path, initial_5h_cache)
                with patch("shutil.which", return_value="/synthetic/agy-check"), \
                        patch("subprocess.run", return_value=subprocess.CompletedProcess(["agy-check"], 0, "", "")) as cache_run:
                    still_missing_5h = cache_reader(cache_path, now=base_now)
                tests.append((f"default agy cache {label} 5h after upstream refresh returns weekly and status without stale error",
                              cache_run.call_count == 1
                              and still_missing_5h["agy"]["weekly_rem_pct"] == 84.0
                              and still_missing_5h["agy"]["window_5h_rem_pct"] is None
                              and still_missing_5h["agy"]["window_5h_status"] == initial_5h_pools["agy"]["window_5h_status"]
                              and still_missing_5h["agy"]["conf"] == "high"))
            _atomic_write_json(cache_path, fresh_cache)
            _atomic_write_json(cache_path, stale_cache)
            with patch("shutil.which") as cache_which, patch("subprocess.run") as cache_run:
                try:
                    cache_reader(cache_path, allow_upstream_refresh=False, now=base_now)
                except _CollectorStaleCacheError:
                    pass
                tests.append(("disabled default agy auto-refresh does not even locate upstream binary",
                              not cache_which.called and not cache_run.called))
            os.unlink(cache_path)
            with patch("shutil.which", return_value=None), patch("os.path.isfile", return_value=False), \
                    patch("subprocess.run") as cache_run:
                tests.append(("non-agy users with missing default cache get no data or error noise",
                              cache_reader(cache_path, now=base_now) == {} and not cache_run.called))

    agy_usage_cli_fixture = {
        "conversation_id": "",
        "status": "SUCCESS",
        "usage": {"total_tokens": 0},
        "command": {
            "name": "usage",
            "data": {
                "groups": [
                    {"name": "Gemini Models",
                     "buckets": [
                         {"id": "gemini-weekly", "window": "weekly", "remaining_fraction": 0.83446,
                          "reset_time": _agy_iso(base_now + 86400)},
                         {"id": "gemini-5h", "window": "5h", "remaining_fraction": 0.97959,
                          "reset_time": _agy_iso(base_now + 3600)},
                     ]},
                    {"name": "Claude and GPT models",
                     "buckets": [
                         {"id": "3p-weekly", "window": "weekly", "remaining_fraction": 0.17956,
                          "reset_time": _agy_iso(base_now + 86400)},
                         {"id": "3p-5h", "window": "5h", "remaining_fraction": 1},
                     ]},
                    {"name": "Argon Enterprise", "id": "argon-only",
                     "buckets": [{"id": "argon-weekly", "window": "weekly", "remaining_fraction": 1}]},
                ],
            },
        },
    }
    usage_pools = parse_agy_usage_payload(agy_usage_cli_fixture, now=base_now)
    tests.append(("agy usage --json parses Gemini and Claude/GPT groups with tightest buckets, Claude weekly and 100% no-reset 5h",
                  set(usage_pools) == {"agy", "agy-3p"}
                  and usage_pools["agy"]["weekly_rem_pct"] == 83.4
                  and usage_pools["agy"]["window_5h_rem_pct"] == 98.0
                  and usage_pools["agy"]["window_5h_resets_at"] == base_now + 3600
                  and usage_pools["agy"]["agy_claude_weekly_rem"] == 18.0
                  and usage_pools["agy"]["source"] == "agy usage"
                  and usage_pools["agy"]["fetched_at"] == base_now
                  and usage_pools["agy"]["window_5h_status"] == ""
                  and usage_pools["agy-3p"]["weekly_rem_pct"] == 18.0
                  and usage_pools["agy-3p"]["window_5h_rem_pct"] == 100.0
                  and usage_pools["agy-3p"]["window_5h_resets_at"] is None
                  and usage_pools["agy-3p"]["window_5h_status"] == ""
                  and "agy_claude_weekly_rem" not in usage_pools["agy-3p"]
                  and parse_agy_usage_payload(agy_usage_cli_fixture["command"]["data"], now=base_now) == usage_pools
                  and parse_agy_usage_payload(dict(agy_usage_cli_fixture, status="ERROR"), now=base_now) == {}
                  and parse_agy_usage_payload({}, now=base_now) == {}))

    expired_usage_5h = parse_agy_usage_payload({
        "status": "SUCCESS",
        "groups": [{
            "name": "Gemini Models",
            "buckets": [
                {"id": "gemini-weekly", "window": "weekly", "remaining_fraction": 0.84,
                 "reset_time": _agy_iso(base_now + 86400)},
                {"id": "gemini-5h", "window": "5h", "remaining_fraction": 0.743,
                 "reset_time": _agy_iso(base_now - 1)},
            ],
        }],
    }, now=base_now)
    tests.append(("agy usage --json expired 5h bucket never reuses fraction and marks awaiting_update",
                  expired_usage_5h["agy"]["window_5h_rem_pct"] is None
                  and expired_usage_5h["agy"]["window_5h_resets_at"] is None
                  and expired_usage_5h["agy"]["window_5h_status"] == "awaiting_update"
                  and expired_usage_5h["agy"]["weekly_rem_pct"] == 84.0))

    proto_zero_usage = parse_agy_usage_payload({
        "status": "success",
        "command": {"name": "usage", "data": {"groups": [{
            "name": "Gemini Models",
            "buckets": [
                {"id": "gemini-weekly", "window": "weekly", "remainingFraction": 0.5,
                 "resetTime": _agy_iso(base_now + 86400)},
                {"id": "gemini-5h", "window": "5h", "reset_time": _agy_iso(base_now + 3600)},
            ],
        }]}},
    }, now=base_now)
    tests.append(("agy usage --json Proto3 omitted remaining_fraction with future reset is 0% and exhausted",
                  proto_zero_usage["agy"]["window_5h_rem_pct"] == 0.0
                  and proto_zero_usage["agy"]["exhausted"] is True
                  and proto_zero_usage["agy"]["window_5h_status"] == ""))

    expired_weekly_usage = parse_agy_usage_payload({
        "status": "SUCCESS",
        "groups": [{
            "name": "Gemini Models",
            "buckets": [
                {"id": "gemini-weekly", "window": "weekly",
                 "reset_time": _agy_iso(base_now - 1)},
                {"id": "gemini-5h", "window": "5h", "remaining_fraction": 0.95,
                 "reset_time": _agy_iso(base_now + 3600)},
            ],
        }],
    }, now=base_now)
    expired_weekly_ev = classify_pool(expired_weekly_usage["agy"], now=base_now)
    tests.append(("agy usage --json expired Proto3 weekly bucket skipped without false 0% exhaustion or COOLDOWN",
                  expired_weekly_usage["agy"]["weekly_rem_pct"] is None
                  and expired_weekly_usage["agy"]["weekly_resets_at"] is None
                  and expired_weekly_usage["agy"]["window_5h_rem_pct"] == 95.0
                  and expired_weekly_usage["agy"]["exhausted"] is False
                  and expired_weekly_ev["state"] != "COOLDOWN"))

    with patch("shutil.which", return_value="/synthetic/agy"), \
            patch("subprocess.run", return_value=subprocess.CompletedProcess(
                ["agy", "usage", "--json"], 0, json.dumps(agy_usage_cli_fixture), ""
            )) as cli_run:
        direct_cli = _collect_agy_cli(now=base_now)
    tests.append(("_collect_agy_cli runs agy usage --json once with 15s timeout and parses pools",
                  direct_cli == usage_pools
                  and cli_run.call_count == 1
                  and cli_run.call_args.args == (["/synthetic/agy", "usage", "--json"],)
                  and cli_run.call_args.kwargs == {"capture_output": True, "text": True, "timeout": 15}))
    for bad_proc in (subprocess.CompletedProcess(["agy"], 1, json.dumps(agy_usage_cli_fixture), ""),
                     subprocess.CompletedProcess(["agy"], 0, "{not-json", ""),
                     subprocess.TimeoutExpired("agy", 15)):
        effect = bad_proc if isinstance(bad_proc, Exception) else None
        with patch("shutil.which", return_value="/synthetic/agy"), \
                patch("subprocess.run", return_value=None if effect else bad_proc,
                      side_effect=effect) as bad_run:
            bad_cli = _collect_agy_cli(now=base_now)
        tests.append((f"_collect_agy_cli failure ({type(bad_proc).__name__}) returns empty cleanly",
                      bad_cli == {} and bad_run.call_count == 1))

    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as cli_td:
        cli_cache_path = os.path.join(cli_td, "agy-cache.json")
        _atomic_write_json(cli_cache_path, dual_agy_fixture)
        cli_fallback_pools = parse_agy_cache_pools(dual_agy_fixture, now=base_now)
        cli_mock = Mock(return_value=usage_pools)
        cli_empty_mock = Mock(return_value={})
        with patch.dict(globals(), DEFAULT_AGY_QUOTA_CACHE=cli_cache_path), \
                patch.dict(globals(), _collect_agy_cli=cli_mock):
            preferred_cli = _collect_agy_cache(now=base_now)
        with patch.dict(globals(), DEFAULT_AGY_QUOTA_CACHE=cli_cache_path), \
                patch.dict(globals(), _collect_agy_cli=cli_empty_mock):
            cache_fallback = _collect_agy_cache(now=base_now, allow_upstream_refresh=False)
            os.unlink(cli_cache_path)
            with patch("shutil.which", return_value=None), \
                    patch("subprocess.run", side_effect=AssertionError("unexpected subprocess")):
                neither_available = _collect_agy_cache(now=base_now)
        tests.append(("_collect_agy_cache prefers agy usage CLI, falls back to cache when CLI empty, and returns {} when neither exists",
                      preferred_cli == usage_pools and cli_mock.call_count == 1
                      and cache_fallback == cli_fallback_pools and cli_empty_mock.call_count == 2
                      and neither_available == {}))

    warm_agy_check_rec = dict(dual_agy["agy"], fetched_at=base_now - 60,
                              weekly_rem_pct=50.0, window_5h_rem_pct=40.0,
                              tier="Ultra", account_email_hash="a" * 16)
    incoming_cli_rec = dict(usage_pools["agy"], fetched_at=base_now,
                            weekly_rem_pct=75.0, window_5h_rem_pct=60.0,
                            weekly_resets_at=warm_agy_check_rec["weekly_resets_at"],
                            window_5h_resets_at=warm_agy_check_rec["window_5h_resets_at"])
    merged_source_switch = _merge_agy_cache_record(warm_agy_check_rec, incoming_cli_rec, base_now)
    tests.append(("_merge_agy_cache_record accepts fresh agy usage CLI reading over warm agy-check cache snapshot",
                  merged_source_switch is not None
                  and merged_source_switch["source"] == "agy usage"
                  and merged_source_switch["weekly_rem_pct"] == 75.0
                  and merged_source_switch["window_5h_rem_pct"] == 60.0
                  and merged_source_switch["conf"] == "high"))

    # Audit regressions: stale/synthetic timestamps and partial windows must
    # never stand in for confirmed post-cooldown observations.
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td, \
            patch.dict(os.environ, {"AGY_BUDGET_DIR": td}), \
            patch("subprocess.run", side_effect=AssertionError("unexpected subprocess")) as audit_run, \
            patch("urllib.request.build_opener", side_effect=AssertionError("unexpected network")) as audit_network, \
            patch.dict(globals(), cache_other_collectors):
        audit_cache_path = os.path.join(td, "audit-cache.json")
        synthetic_cache = agy_reset_fixture(remaining=0.8)
        del synthetic_cache["lastRefreshed"]  # No expiresAt either: legacy cold start.
        _atomic_write_json(audit_cache_path, synthetic_cache)
        with patch.dict(globals(), _collect_agy_cache=lambda: cache_reader(
                audit_cache_path, allow_upstream_refresh=False, now=base_now)):
            synthetic_snap = collect_live_snapshot(now=base_now)
            carried_synthetic_snap = collect_live_snapshot(synthetic_snap, now=base_now + 1)
        audit_raw_cd = {pk: {"cooldown_until": base_now - 10} for pk in ("agy", "agy-3p")}
        audit_reg = {"agents": {pk + "-worker": {"pool": pk} for pk in audit_raw_cd}}
        for label, snap in (("cold", synthetic_snap), ("carried", carried_synthetic_snap)):
            _atomic_write_json(_snapshot_path(), snap)
            _atomic_write_json(_overrides_path(), audit_raw_cd)
            ev = evaluate_all(snap, overrides=load_overrides(now=base_now), raw_overrides=audit_raw_cd,
                              reg_data=audit_reg, now=base_now)
            view = candidate_view(snap, load_overrides(now=base_now), audit_reg,
                                  raw_overrides=audit_raw_cd, now=base_now)
            for pk in audit_raw_cd:
                rec, cp = snap["pools"][pk], ev["pools"][pk]
                tests.append((f"audit {label} {pk} missing cache timestamps cannot confirm cooldown recovery",
                              rec["fetched_at"] == base_now and rec["stale_at_fetch"] is True
                              and rec["conf"] == "low" and rec["stale_carry_forward"] is True
                              and _pool_confirmed_fetched_at(snap, pk) is None
                              and cp["state"] == "COOLDOWN" and cp["recovery_unconfirmed"] is True
                              and cp["refresh_pending"] is True and cp["cache_stale"] is True
                              and snap["errors"] == {"agy": "stale_cache"}
                              and snap["refreshed_pools"] == [] and snap["refresh_failed"] is True
                              and view["eligible_workers"] == []))
            set_override("kimi", weekly_rem=90.0, now=base_now)
            tests.append((f"audit {label} synthetic agy fallback cannot prune persisted elapsed cooldowns",
                          all(_load_raw_overrides()[pk] == cd for pk, cd in audit_raw_cd.items())))
        pristine_fallback = {"agy": {"fetched_at": base_now, "conf": "high"}}
        fallback_copy = copy.deepcopy(pristine_fallback)
        fallback_error = _CollectorStaleCacheError(fallback_pools=pristine_fallback)
        tests.append(("audit stale-cache exception marks every fallback unconfirmed without mutating input",
                      fallback_error.fallback_pools["agy"]["stale_at_fetch"] is True
                      and fallback_error.fallback_pools["agy"]["stale_carry_forward"] is True
                      and fallback_error.fallback_pools["agy"]["conf"] == "low"
                      and pristine_fallback == fallback_copy and _CollectorStaleCacheError().fallback_pools == {}))

        for pk in ("agy", "agy-3p"):
            confirmed_zero = dict(fresh_pools[pk], window_5h_rem_pct=0.0, exhausted=True,
                                  fetched_at=base_now - 5)
            older_healthy = dict(fresh_pools[pk], window_5h_rem_pct=80.0, exhausted=False,
                                 fetched_at=base_now - 20)
            before = copy.deepcopy((confirmed_zero, older_healthy))
            previous = {"collected_at": base_now - 5, "pools": {pk: confirmed_zero}}
            with patch.dict(globals(), _collect_agy_cache=Mock(return_value={pk: older_healthy})):
                regression_snap = collect_live_snapshot(previous, now=base_now)
            regression_cp = evaluate_all(regression_snap, now=base_now)["pools"][pk]
            tests.append((f"audit {pk} older 80% observation cannot overwrite newer confirmed exhaustion",
                          regression_snap["errors"] == {"agy": "stale_cache_regressed"}
                          and regression_snap["pools"][pk]["fetched_at"] == base_now - 5
                          and regression_snap["pools"][pk]["window_5h_rem_pct"] == 0.0
                          and regression_snap["pools"][pk]["exhausted"] is True
                          and regression_snap["refreshed_pools"] == [] and regression_snap["refresh_failed"]
                          and regression_cp["state"] == "COOLDOWN"
                          and (confirmed_zero, older_healthy) == before))
            for delta, accepted in ((0.0, True), (0.001, False), (1.0, False), (1.001, False)):
                incoming = dict(older_healthy, fetched_at=confirmed_zero["fetched_at"] - delta)
                tests.append((f"audit {pk} cooled fetch regression is strict at {delta}s",
                              (_merge_agy_cache_record(confirmed_zero, incoming, base_now) is not None) is accepted))
            for label, previous_changes, incoming_changes, accepted in (
                ("same-account unexpired", {"exhausted": False, "window_5h_rem_pct": 80.0}, {}, False),
                ("synthetic prior", {"stale_at_fetch": True}, {}, True),
                ("email switch", {"account_email_hash": "account-a"}, {"account_email_hash": "account-b"}, True),
                ("opaque identity switch", {"cache_key_hash": "key-a"}, {"cache_key_hash": "key-b"}, True),
                ("tier switch without identity", {"tier": "Ultra"}, {"tier": "Pro"}, True),
                ("carried confirmed prior", {"stale_carry_forward": True}, {}, False),
            ):
                tests.append((f"audit {pk} older fetch policy: {label}",
                              (_merge_agy_cache_record(dict(confirmed_zero, **previous_changes),
                                  dict(older_healthy, **incoming_changes), base_now) is not None) is accepted))
            expired_healthy = dict(older_healthy, fetched_at=base_now - 5,
                                   weekly_resets_at=base_now - 10, window_5h_resets_at=base_now - 10)
            for delta, accepted in ((0.999, True), (1.0, True), (1.001, False)):
                tests.append((f"audit {pk} non-cooled expired fetch regression tolerance {delta}s",
                              (_merge_agy_cache_record(expired_healthy,
                                  dict(expired_healthy, fetched_at=expired_healthy["fetched_at"] - delta),
                                  base_now) is not None) is accepted))
            for invalid in (None, 0.0, True, float("nan"), float("inf")):
                tests.append((f"audit {pk} fetch regression guard ignores non-positive/non-finite timestamp {invalid}",
                              _merge_agy_cache_record(dict(confirmed_zero, fetched_at=invalid), older_healthy,
                                                      base_now) is not None
                              and _merge_agy_cache_record(confirmed_zero, dict(older_healthy, fetched_at=invalid),
                                                          base_now) is not None))

            for rem, reset, other_rem, other_reset in (
                ("window_5h_rem_pct", "window_5h_resets_at", "weekly_rem_pct", "weekly_resets_at"),
                ("weekly_rem_pct", "weekly_resets_at", "window_5h_rem_pct", "window_5h_resets_at"),
            ):
                prior = dict(fresh_pools[pk], exhausted=True, fetched_at=base_now - 30)
                prior.update({rem: 0.0, reset: base_now - 10})
                for label, fetched, protected in (
                    ("pre-reset", base_now - 20, True), ("missing fetch", None, True),
                    ("at reset", base_now - 10, False), ("post-reset", base_now, False),
                ):
                    partial = dict(fresh_pools[pk], exhausted=False, fetched_at=fetched)
                    partial.update({rem: None, reset: None, other_rem: 80.0})
                    prior_copy, partial_copy = copy.deepcopy(prior), copy.deepcopy(partial)
                    previous = {"collected_at": base_now - 30, "pools": {pk: prior}}
                    with patch.dict(globals(), _collect_agy_cache=Mock(return_value={pk: partial})):
                        partial_snap = collect_live_snapshot(previous, now=base_now)
                    merged = partial_snap["pools"][pk]
                    cp = evaluate_all(partial_snap, now=base_now)["pools"][pk]
                    tests.append((f"audit {pk} omitted exhausted {rem} with {label} observation",
                                  merged[other_rem] == 80.0 and merged[other_reset] == partial[other_reset]
                                  and (merged[rem] == 0.0 and merged[reset] == base_now - 10
                                       and merged["exhausted"] is True
                                       and merged["recovery_unconfirmed"] is True
                                       and merged.get("stale_at_fetch") is not True
                                       and cp["state"] == "COOLDOWN" and cp["refresh_pending"] is True
                                       and cp["recovery_unconfirmed"] is True
                                       and _pool_confirmed_fetched_at(partial_snap, pk) is None
                                       if protected else merged[rem] is None and not merged["exhausted"]
                                       and cp["state"] != "COOLDOWN" and not cp["refresh_pending"])
                                  and prior == prior_copy and partial == partial_copy))
                    if protected:
                        _atomic_write_json(_snapshot_path(), partial_snap)
                        raw_cd = {pk: {"cooldown_until": base_now - 25}}
                        _atomic_write_json(_overrides_path(), raw_cd)
                        set_override("kimi", weekly_rem=90.0, now=base_now)
                        tests.append((f"audit {pk} {label} partial {rem} cannot prune elapsed cooldown evidence",
                                      _load_raw_overrides()[pk] == raw_cd[pk]))
                # Regression #2 must not hide #3: this incoming observation is
                # newer than the prior fetch, but still older than its reset.
                tests.append((f"audit {pk} pre-reset partial {rem} really advances the observation timestamp",
                              base_now - 30 < base_now - 20 < prior[reset]))
                pre_reset_partial = dict(fresh_pools[pk], exhausted=False, fetched_at=base_now - 20)
                pre_reset_partial.update({rem: None, reset: None})
                preserved = _merge_agy_cache_record(prior, pre_reset_partial, base_now)
                older_full = dict(fresh_pools[pk], fetched_at=base_now - 25)
                tests.append((f"audit {pk} preserving partial {rem} does not disable fetch regression protection",
                              preserved["fetched_at"] == base_now - 20
                              and preserved.get("stale_at_fetch") is not True
                              and _merge_agy_cache_record(preserved, older_full, base_now) is None))
                fresh_observation = dict(fresh_pools[pk], fetched_at=base_now)
                with patch.dict(globals(), _collect_agy_cache=Mock(return_value={pk: fresh_observation})):
                    recovered = collect_live_snapshot({"collected_at": base_now - 20,
                                                       "pools": {pk: preserved}}, now=base_now)
                recovered_cp = evaluate_all(recovered, now=base_now)["pools"][pk]
                _atomic_write_json(_snapshot_path(), recovered)
                _atomic_write_json(_overrides_path(), {pk: {"cooldown_until": base_now - 25}})
                set_override("kimi", weekly_rem=90.0, now=base_now)
                tests.append((f"audit {pk} fresh full window confirms recovery after pre-reset partial {rem}",
                              recovered["errors"] == {} and recovered["refreshed_pools"] == [pk]
                              and recovered_cp["state"] == "NORMAL" and not recovered_cp["refresh_pending"]
                              and not recovered_cp.get("recovery_unconfirmed")
                              and not recovered_cp.get("stale_at_fetch")
                              and _pool_confirmed_fetched_at(recovered, pk) == base_now
                              and pk not in _load_raw_overrides()))

        for shape, window in (("flat", "fiveHour"), ("quotaInfo", "fiveHour"),
                              ("windows", "fiveHour"), ("windows", "weekly")):
            for offset, stale in ((-4.999, False), (-5.0, True), (-10.0, True)):
                legacy = dict(agy_reset_fixture(remaining=0.8), expiresAt=base_now + 300,
                              lastRefreshed=base_now - 60)
                del legacy["providerQuota"]["claude"]
                legacy_window = {"remainingFraction": 0.8, "resetTime": datetime.datetime.fromtimestamp(
                    base_now + offset, tz=datetime.timezone.utc).isoformat()}
                entry = {"provider": "Anthropic"}
                if shape == "flat":
                    entry.update(legacy_window)
                elif shape == "quotaInfo":
                    entry["quotaInfo"] = legacy_window
                else:
                    entry["windows"] = {window: legacy_window}
                legacy["data"] = [entry]
                parsed_legacy = parse_agy_cache_pools(legacy, now=base_now)
                tests.append((f"audit legacy Claude {shape} {window} rollover freshness at {offset}s",
                              _agy_cache_is_stale(legacy, base_now) is stale
                              and _agy_cache_is_stale(legacy, base_now, pools=parsed_legacy) is stale
                              and parsed_legacy["agy-3p"]["conf"] == "high"))
                _atomic_write_json(audit_cache_path, legacy)
                with patch.dict(globals(), _collect_agy_cache=lambda: cache_reader(
                        audit_cache_path, allow_upstream_refresh=False, now=base_now)):
                    legacy_snap = collect_live_snapshot(now=base_now)
                tests.append((f"audit legacy Claude {shape} {window} rollover collection at {offset}s",
                              legacy_snap["errors"] == ({"agy": "stale_cache"} if stale else {})
                              and legacy_snap["refreshed_pools"] == ([] if stale else ["agy", "agy-3p"])
                              and all(cp["cache_stale"] is stale
                                      and cp["conf"] == ("low" if stale else "high")
                                      for cp in evaluate_all(legacy_snap, now=base_now)["pools"].values())))
        authoritative = agy_reset_fixture(remaining=0.8)
        authoritative.update(expiresAt=base_now + 300, lastRefreshed=base_now - 60,
                             data=[{"provider": "Anthropic", "remainingFraction": 0.9,
                                    "resetTime": datetime.datetime.fromtimestamp(
                                        base_now - 10, tz=datetime.timezone.utc).isoformat()}])
        tests.append(("audit ignored legacy windows cannot override authoritative providerQuota freshness",
                      not _agy_cache_is_stale(authoritative, base_now)))
        selected_legacy = copy.deepcopy(authoritative)
        del selected_legacy["providerQuota"]["claude"]
        selected_legacy["data"].append({"provider": "Anthropic", "remainingFraction": 0.5,
                                         "resetTime": datetime.datetime.fromtimestamp(
                                             base_now + 3600, tz=datetime.timezone.utc).isoformat()})
        tests.append(("audit only the effective tightest legacy Claude window controls rollover freshness",
                      not _agy_cache_is_stale(selected_legacy, base_now)
                      and parse_agy_cache_pools(selected_legacy, now=base_now)["agy-3p"]["window_5h_rem_pct"] == 50.0))
        # The same legacy rollover must also trigger the bounded upstream path.
        _atomic_write_json(audit_cache_path, legacy)
        with patch.dict(globals(), DEFAULT_AGY_QUOTA_CACHE=audit_cache_path), \
                patch("shutil.which", return_value="/synthetic/agy-check"), \
                patch("subprocess.run", side_effect=lambda *a, **k:
                      _atomic_write_json(audit_cache_path, fresh_cache)) as legacy_run:
            refreshed_legacy = cache_reader(audit_cache_path, now=base_now)
        tests.append(("audit legacy rollover triggers one mocked bounded upstream refresh and reread",
                      legacy_run.call_count == 1 and legacy_run.call_args.kwargs["timeout"] == 15
                      and refreshed_legacy == fresh_pools))
        tests.append(("audit regression tests made zero live subprocess/network calls",
                      not audit_run.called and not audit_network.called))

    agy_other_collectors = {name: Mock(return_value={}) for name in
                            ("_collect_omp", "_collect_pi_wham", "_collect_claude", "_collect_muse")}
    for pk, provider in (("agy", "google"), ("agy-3p", "claude")):
        for window, reset_key in (("weekly", "weekly_resets_at"), ("fiveHour", "window_5h_resets_at")):
            for offset in (-86400, -60, -59.999, 0, 1, None):
                boundary_fixture = agy_reset_fixture()
                boundary_window = {"remainingFraction": 0}
                if offset is not None:
                    boundary_window["resetTime"] = datetime.datetime.fromtimestamp(
                        base_now + offset, tz=datetime.timezone.utc).isoformat()
                boundary_fixture["providerQuota"][provider][window] = boundary_window
                # lastRefreshed, not the reader's clock, defines stale-at-fetch.
                boundary_pools = parse_agy_cache_pools(boundary_fixture, now=base_now + 3600)
                boundary_rec = boundary_pools[pk]
                stale_at_fetch = offset is not None and offset <= -STALE_RESET_LAG_SEC
                tests.append((f"{pk} {window} cache freshness/exhaustion at reset offset {offset}",
                              boundary_rec["conf"] == ("low" if stale_at_fetch else "high")
                              and (boundary_rec.get("stale_carry_forward") is True) == stale_at_fetch
                              and boundary_rec["exhausted"] is (offset is None or offset > 0)
                              and boundary_rec["fetched_at"] == base_now
                              and boundary_pools["agy-3p" if pk == "agy" else "agy"]["conf"] == "high"))

            cold_fixture = agy_reset_fixture(remaining=0.428)
            cold_fixture["providerQuota"][provider][window]["resetTime"] = datetime.datetime.fromtimestamp(
                base_now - 86400, tz=datetime.timezone.utc).isoformat()
            cold_pools = parse_agy_cache_pools(cold_fixture, now=base_now)
            with patch.dict(globals(), dict(agy_other_collectors,
                                           _collect_agy_cache=Mock(return_value=cold_pools))):
                cold_snap = collect_live_snapshot(now=base_now)
            cold_rec = cold_snap["pools"][pk]
            tests.append((f"cold-start {pk} expired {window} cache stays low-confidence and refresh pending",
                          cold_rec["conf"] == "low" and cold_rec["stale_carry_forward"] is True
                          and pk not in cold_snap["refreshed_pools"]
                          and pool_refresh_pending(pk, cold_rec, now=base_now) is True
                          and evaluate_all(cold_snap, now=base_now, raw_overrides={})
                          ["pools"][pk]["refresh_pending"] is True
                          and pk in _elapsed_refresh_pools(cold_snap, cur=base_now)["reset_elapsed"]))

            future_offset = 7 * 86400 if window == "weekly" else 5 * 3600
            merge_cases = (
                ("poisoned expired", -86400, {}, {}, False),
                ("same future window", future_offset, {}, {}, True),
                ("newer rollover", future_offset + 86400, {}, {}, True),
                ("future regression", future_offset - 3600, {}, {}, False),
                ("regression tolerance boundary", future_offset - 60, {}, {}, True),
                ("regression beyond tolerance", future_offset - 61, {}, {}, False),
                ("missing incoming tier", future_offset - 3600, {"tier": ""}, {}, False),
                ("missing previous tier", future_offset - 3600, {}, {"tier": ""}, False),
                ("tier switch with unknown identity", future_offset - 3600,
                 {"tier": "Pro", "accountEmail": None}, {}, True),
                ("same email tier change", future_offset - 3600, {"tier": "Pro"}, {}, False),
                ("same-tier email switch", future_offset - 3600, {"accountEmail": "b@example.test"}, {}, True),
                ("same-tier opaque identity switch", future_offset - 3600,
                 {"cacheKeyHash": "key-b", "accountEmail": None},
                 {"account_email_hash": None, "cache_key_hash": hashlib.sha256(b"key-a").hexdigest()[:16]}, True),
                ("new identity without previous evidence", future_offset - 3600, {},
                 {"account_email_hash": None}, False),
                ("email-only to same email plus cache key", future_offset - 3600,
                 {"cacheKeyHash": "key-b"}, {}, False),
                ("email-only to cache key without email", future_offset - 3600,
                 {"cacheKeyHash": "key-b", "accountEmail": None}, {}, False),
                ("same email overrides changed cache key", future_offset - 3600, {"cacheKeyHash": "key-b"},
                 {"cache_key_hash": hashlib.sha256(b"key-a").hexdigest()[:16]}, False),
                ("changed email overrides same cache key", future_offset - 3600,
                 {"cacheKeyHash": "key-a", "accountEmail": "b@example.test"},
                 {"cache_key_hash": hashlib.sha256(b"key-a").hexdigest()[:16]}, True),
                ("expired tier switch", -86400, {"tier": "Pro"}, {}, False),
                ("expired email switch", -86400, {"accountEmail": "b@example.test"}, {}, False),
                ("expired previous window", 3600, {}, {reset_key: base_now - 1}, True),
            )
            for label, offset, incoming_changes, previous_changes, accepted in merge_cases:
                previous_rec = dict(parse_agy_cache_pools(
                    agy_reset_fixture(accountEmail="a@example.test"), now=base_now)[pk],
                    fetched_at=base_now - 30, **previous_changes)
                previous_snap = {"collected_at": base_now - 30, "pools": {pk: previous_rec}}
                previous_copy = copy.deepcopy(previous_snap)
                incoming_fixture = agy_reset_fixture(remaining=0.95, accountEmail="a@example.test")
                incoming_fixture.update(incoming_changes)
                incoming_fixture["providerQuota"][provider][window]["resetTime"] = datetime.datetime.fromtimestamp(
                    base_now + offset, tz=datetime.timezone.utc).isoformat()
                if label.startswith("poisoned"):
                    incoming_fixture["providerQuota"][provider][window]["remainingFraction"] = 0.428
                incoming_rec = parse_agy_cache_pools(incoming_fixture, now=base_now)[pk]
                with patch.dict(globals(), dict(agy_other_collectors,
                        _collect_agy_cache=Mock(return_value={pk: incoming_rec}))):
                    merged_snap = collect_live_snapshot(previous_snap, now=base_now)
                merged_rec = merged_snap["pools"][pk]
                if accepted:
                    merge_ok = (merged_rec == incoming_rec and merged_rec["conf"] == "high"
                                and merged_snap["refreshed_pools"] == [pk] and merged_snap["errors"] == {}
                                and merged_snap["refresh_failed"] is False)
                else:
                    merge_ok = (merged_rec == dict(previous_rec, conf="low", stale_carry_forward=True)
                                and merged_rec["weekly_rem_pct"] == 100.0
                                and merged_rec["window_5h_rem_pct"] == 100.0
                                and merged_snap["errors"] == {"agy": "stale_cache_regressed"}
                                and pk not in merged_snap["refreshed_pools"]
                                and merged_snap["refresh_failed"] is True
                                and merged_snap["collected_at"] == previous_snap["collected_at"])
                tests.append((f"{pk} {window} merge: {label}", merge_ok and previous_snap == previous_copy))

    for expired_window, active_window in (("weekly", "fiveHour"), ("fiveHour", "weekly")):
        mixed_fixture = agy_reset_fixture(remaining=0.0)
        for provider in ("google", "claude"):
            mixed_fixture["providerQuota"][provider][expired_window]["resetTime"] = datetime.datetime.fromtimestamp(
                base_now, tz=datetime.timezone.utc).isoformat()
        tests.append((f"agy expired {expired_window} cannot mask active {active_window} exhaustion",
                      all(rec["exhausted"] is True for rec in
                          parse_agy_cache_pools(mixed_fixture, now=base_now).values())))

    fallback_stale_fixture = agy_reset_fixture()
    del fallback_stale_fixture["providerQuota"]["claude"]
    fallback_stale_fixture["data"] = [{
        "provider": "Anthropic", "remainingFraction": 0,
        "resetTime": datetime.datetime.fromtimestamp(base_now - 86400, tz=datetime.timezone.utc).isoformat(),
    }]
    fallback_stale_rec = parse_agy_cache_pools(fallback_stale_fixture, now=base_now)["agy-3p"]
    tests.append(("agy Claude data[] fallback applies stale-at-fetch and expired exhaustion safeguards",
                  fallback_stale_rec["conf"] == "low" and fallback_stale_rec["stale_carry_forward"] is True
                  and fallback_stale_rec["exhausted"] is False))

    identity_fixture = agy_reset_fixture(accountEmail=" A@Example.Test ", cacheKeyHash="opaque-key")
    identity_pools = parse_agy_cache_pools(identity_fixture, now=base_now)
    tests.append(("agy email and cache identities are separate normalized opaque hashes, never raw account details",
                  identity_pools["agy"]["account_email_hash"] == identity_pools["agy-3p"]["account_email_hash"]
                  == parse_agy_cache_pools(agy_reset_fixture(accountEmail="a@example.test"),
                                           now=base_now)["agy"]["account_email_hash"]
                  and identity_pools["agy"]["cache_key_hash"] == identity_pools["agy-3p"]["cache_key_hash"]
                  and all(len(identity_pools["agy"][key]) == 16
                          for key in ("account_email_hash", "cache_key_hash"))
                  and "account_hash" not in identity_pools["agy"]
                  and "accountEmail" not in json.dumps(identity_pools)
                  and "opaque-key" not in json.dumps(identity_pools)
                  and "example.test" not in json.dumps(identity_pools).lower()))

    mixed_previous = {"collected_at": base_now - 30,
                      "pools": parse_agy_cache_pools(agy_reset_fixture(), now=base_now)}
    mixed_incoming = agy_reset_fixture(remaining=0.95)
    mixed_incoming["providerQuota"]["google"]["weekly"]["resetTime"] = datetime.datetime.fromtimestamp(
        base_now - 86400, tz=datetime.timezone.utc).isoformat()
    with patch.dict(globals(), dict(agy_other_collectors, _collect_agy_cache=Mock(
            return_value=parse_agy_cache_pools(mixed_incoming, now=base_now)))):
        mixed_snap = collect_live_snapshot(mixed_previous, now=base_now)
    tests.append(("agy regression rejection does not discard a legitimate independent Claude update",
                  mixed_snap["pools"]["agy"]["weekly_rem_pct"] == 100.0
                  and mixed_snap["pools"]["agy-3p"]["weekly_rem_pct"] == 95.0
                  and mixed_snap["pools"]["agy-3p"]["conf"] == "high"
                  and mixed_snap["refreshed_pools"] == ["agy-3p"]
                  and mixed_snap["errors"] == {"agy": "stale_cache_regressed"}
                  and mixed_snap["refresh_failed"] is False and mixed_snap["collected_at"] == base_now))

    reverse_incoming = agy_reset_fixture(remaining=0.95)
    reverse_incoming["providerQuota"]["claude"]["weekly"].update({
        "remainingFraction": 0.428,
        "resetTime": datetime.datetime.fromtimestamp(base_now - 86400, tz=datetime.timezone.utc).isoformat(),
    })
    with patch.dict(globals(), dict(agy_other_collectors, _collect_agy_cache=Mock(
            return_value=parse_agy_cache_pools(reverse_incoming, now=base_now)))):
        reverse_snap = collect_live_snapshot(mixed_previous, now=base_now)
    tests.append(("Google update cannot leak rejected Claude quota through legacy agy weekly telemetry",
                  reverse_snap["pools"]["agy"]["weekly_rem_pct"] == 95.0
                  and reverse_snap["pools"]["agy"]["conf"] == "high"
                  and reverse_snap["pools"]["agy-3p"]["weekly_rem_pct"] == 100.0
                  and reverse_snap["pools"]["agy"]["agy_claude_weekly_rem"] == 100.0
                  and reverse_snap["refreshed_pools"] == ["agy"]
                  and reverse_snap["errors"] == {"agy": "stale_cache_regressed"}))

    for pk, provider in (("agy", "google"), ("agy-3p", "claude")):
        for missing_window, rem_key, reset_key, other_rem in (
            ("fiveHour", "window_5h_rem_pct", "window_5h_resets_at", "weekly_rem_pct"),
            ("weekly", "weekly_rem_pct", "weekly_resets_at", "window_5h_rem_pct"),
        ):
            protected_rec = parse_agy_cache_pools(agy_reset_fixture(), now=base_now)[pk]
            protected_rec.update({rem_key: 0.0, "exhausted": True, "fetched_at": base_now - 30})
            protected_snap = {"collected_at": base_now - 30, "pools": {pk: protected_rec}}
            for malformed in ("missing", "timestamp", "remaining", "none"):
                partial_fixture = agy_reset_fixture(remaining=0.95)
                if malformed == "missing":
                    del partial_fixture["providerQuota"][provider][missing_window]
                elif malformed == "timestamp":
                    partial_fixture["providerQuota"][provider][missing_window]["resetTime"] = "not-a-time"
                elif malformed == "remaining":
                    partial_fixture["providerQuota"][provider][missing_window]["remainingFraction"] = "invalid"
                else:
                    partial_fixture["providerQuota"][provider][missing_window] = None
                with patch.dict(globals(), dict(agy_other_collectors, _collect_agy_cache=Mock(
                        return_value=parse_agy_cache_pools(partial_fixture, now=base_now)))):
                    partial_snap = collect_live_snapshot(protected_snap, now=base_now)
                partial_rec = partial_snap["pools"][pk]
                tests.append((f"{pk} partial {malformed} {missing_window} preserves exhausted unexpired window",
                              partial_rec[rem_key] == 0.0 and partial_rec[reset_key] == protected_rec[reset_key]
                              and partial_rec[other_rem] == 95.0 and partial_rec["exhausted"] is True
                              and evaluate_all(partial_snap, now=base_now)["pools"][pk]["state"] == "COOLDOWN"
                              and pk in partial_snap["refreshed_pools"]))

    claude_only_fixture = agy_reset_fixture(remaining=0.95)
    del claude_only_fixture["providerQuota"]["google"]
    with patch.dict(globals(), dict(agy_other_collectors, _collect_agy_cache=Mock(
            return_value=parse_agy_cache_pools(claude_only_fixture, now=base_now)))):
        claude_only_snap = collect_live_snapshot(mixed_previous, now=base_now)
    tests.append(("Claude-only cache preserves Google windows while accepting independent Claude quota",
                  claude_only_snap["pools"]["agy"]["weekly_rem_pct"] == 100.0
                  and claude_only_snap["pools"]["agy"]["window_5h_rem_pct"] == 100.0
                  and claude_only_snap["pools"]["agy"]["fetched_at"] == mixed_previous["pools"]["agy"]["fetched_at"]
                  and claude_only_snap["pools"]["agy-3p"]["weekly_rem_pct"] == 95.0
                  and claude_only_snap["pools"]["agy"]["agy_claude_weekly_rem"] == 95.0
                  and claude_only_snap["refreshed_pools"] == ["agy-3p"]))

    for pk in ("agy", "agy-3p"):
        recovery_reg = {"agents": {"agy-worker": {"pool": pk}}, "roster_order": ["agy-worker"]}
        exhausted_fixture = agy_reset_fixture(weekly_offset=None, five_hour_offset=-120)
        exhausted_fixture["lastRefreshed"] = int((base_now - 180) * 1000)
        for provider in ("google", "claude"):
            exhausted_fixture["providerQuota"][provider]["fiveHour"]["remainingFraction"] = 0.0
        exhausted_rec = parse_agy_cache_pools(exhausted_fixture, now=base_now - 180)[pk]
        poisoned_fixture = agy_reset_fixture(weekly_offset=None, five_hour_offset=-120, remaining=0.428)
        poisoned_rec = parse_agy_cache_pools(poisoned_fixture, now=base_now)[pk]
        rollover_rec = parse_agy_cache_pools(agy_reset_fixture(), now=base_now)[pk]
        raw_cd = {pk: {"cooldown_until": base_now - 100}}
        with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td, \
                patch.dict(os.environ, {"AGY_BUDGET_DIR": td}), \
                patch.dict(globals(), agy_other_collectors):
            _atomic_write_json(_snapshot_path(), {"collected_at": base_now - 180, "pools": {pk: exhausted_rec}})
            _atomic_write_json(_overrides_path(), raw_cd)
            with patch.dict(globals(), _collect_agy_cache=Mock(return_value={pk: poisoned_rec})):
                poisoned_snap = get_snapshot(refresh=True, now=base_now)
            effective_cd = load_overrides(now=base_now)
            poisoned_ev = evaluate_all(poisoned_snap, overrides=effective_cd, reg_data=recovery_reg,
                                       raw_overrides=_load_raw_overrides(), now=base_now)
            poisoned_view = candidate_view(poisoned_snap, effective_cd, recovery_reg,
                                           raw_overrides=_load_raw_overrides(), now=base_now)
            set_override("kimi", weekly_rem=90.0, now=base_now)
            tests.append((f"{pk} exhausted -> stale-at-fetch keeps recovery pending, worker ineligible, cooldown persisted",
                          poisoned_snap["pools"][pk]["fetched_at"] == base_now - 180
                          and poisoned_snap["pools"][pk]["exhausted"] is True
                          and poisoned_snap["errors"] == {"agy": "stale_cache_regressed"}
                          and pk not in poisoned_snap["refreshed_pools"]
                          and poisoned_ev["pools"][pk]["state"] == "COOLDOWN"
                          and poisoned_ev["pools"][pk]["refresh_pending"] is True
                          and poisoned_view["eligible_workers"] == []
                          and _load_raw_overrides()[pk] == raw_cd[pk]
                          and _pool_confirmed_fetched_at(poisoned_snap, pk) == base_now - 180))

            with patch.dict(globals(), _collect_agy_cache=Mock(return_value={pk: rollover_rec})):
                rollover_snap = get_snapshot(refresh=True, now=base_now)
            rollover_ev = evaluate_all(rollover_snap, overrides=load_overrides(now=base_now),
                                       reg_data=recovery_reg, raw_overrides=_load_raw_overrides(), now=base_now)
            rollover_view = candidate_view(rollover_snap, load_overrides(now=base_now), recovery_reg,
                                           raw_overrides=_load_raw_overrides(), now=base_now)
            set_override("kimi", weekly_rem=90.0, now=base_now)
            tests.append((f"{pk} fresh rollover restores NORMAL and eligibility, confirms elapsed cooldown pruning",
                          rollover_ev["pools"][pk]["state"] == "NORMAL"
                          and rollover_ev["pools"][pk]["refresh_pending"] is False
                          and rollover_view["eligible_workers"] == ["agy-worker"]
                          and rollover_snap["refreshed_pools"] == [pk]
                          and rollover_snap["errors"] == {}
                          and pk not in _load_raw_overrides()))

            # A cold-start stale record may have a new timestamp with no previous
            # exhaustion evidence; the raw reactive cooldown still protects recovery.
            _atomic_write_json(_overrides_path(), raw_cd)
            _atomic_write_json(_snapshot_path(), {"collected_at": base_now, "pools": {pk: poisoned_rec}})
            direct_stale = _load_json_safe(_snapshot_path(), {})
            tests.append((f"{pk} cold-start stale-at-fetch returns None from _pool_confirmed_fetched_at",
                          _pool_confirmed_fetched_at(direct_stale, pk) is None))
            set_override("kimi", weekly_rem=90.0, now=base_now)
            direct_ev = evaluate_all(direct_stale, overrides=load_overrides(now=base_now),
                                     raw_overrides=_load_raw_overrides(), now=base_now)
            tests.append((f"{pk} stale new timestamp alone never confirms or prunes elapsed reactive cooldown",
                          _pool_confirmed_fetched_at(direct_stale, pk) is None
                          and _load_raw_overrides()[pk] == raw_cd[pk]
                          and direct_ev["pools"][pk]["state"] == "COOLDOWN"
                          and direct_ev["pools"][pk]["refresh_pending"] is True
                          and pk in _elapsed_refresh_pools(direct_stale, cur=base_now,
                                                          raw_overrides=raw_cd)["cooldown_elapsed"]))

    # Collector adapters must report failures, never silently return empty success.
    for collector in (_collect_omp, _collect_pi_wham, _collect_claude, _collect_muse):
        rejected = []
        for code, output in ((1, "failure"), (0, ""), (0, " \n")):
            with patch("subprocess.run", return_value=subprocess.CompletedProcess([], code, output, "")), \
                    patch("urllib.request.build_opener", side_effect=AssertionError("unexpected network")):
                try:
                    collector()
                    rejected.append(False)
                except RuntimeError:
                    rejected.append(True)
        invalid_outputs = ("not-json", "[]", "{}", '{"reports":[]}', '{"allowance":{}}', '{"rate_limit":{}}')
        for output in invalid_outputs:
            opener = Mock()
            opener.open.return_value = io.BytesIO(output.encode())
            with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, output, "")), \
                    patch("urllib.request.build_opener", return_value=opener):
                try:
                    collector()
                    rejected.append(False)
                except RuntimeError:
                    rejected.append(True)
        tests.append((f"{collector.__name__} raises RuntimeError for failed/empty/invalid output", all(rejected)))

    muse_success = subprocess.CompletedProcess([], 0, json.dumps({"allowance": {
        "asOfMs": int(base_now * 1000), "window": {"usedPercent": 0}, "weekly": {"usedPercent": 59},
    }}), "")
    muse_bin_fixture = "/synthetic/bin/muse"
    for transient in (
        subprocess.TimeoutExpired("muse", 20), subprocess.CalledProcessError(1, "muse"),
        RuntimeError("transient"), json.JSONDecodeError("invalid JSON", "", 0),
        subprocess.CompletedProcess([], 0, "not-json", ""),
    ):
        with patch("shutil.which", return_value=muse_bin_fixture), \
                patch("subprocess.run", side_effect=[transient, muse_success]) as muse_run, \
                patch("time.sleep") as muse_sleep:
            muse_retried = _collect_muse()
        tests.append((f"muse retries once after transient {type(transient).__name__} and succeeds",
                      muse_run.call_count == 2 and muse_sleep.call_args_list == [((0.5,), {})]
                      and all(c.args == ([muse_bin_fixture, "usage", "--json"],)
                              and c.kwargs == {"capture_output": True, "text": True, "timeout": 20}
                              for c in muse_run.call_args_list)
                      and muse_retried["muse"]["window_5h_rem_pct"] == 100.0
                      and muse_retried["muse"]["weekly_rem_pct"] == 41.0
                      and muse_retried["muse"]["exhausted"] is False))
    with patch("shutil.which", return_value=muse_bin_fixture), \
            patch("subprocess.run", side_effect=subprocess.TimeoutExpired("muse", 20)) as muse_run, \
            patch("time.sleep") as muse_sleep:
        try:
            _collect_muse()
            muse_failed = False
        except subprocess.TimeoutExpired:
            muse_failed = True
    tests.append(("muse propagates persistent failure after exactly two attempts and one backoff",
                  muse_failed and muse_run.call_count == 2 and muse_sleep.call_args_list == [((0.5,), {})]))
    for local_exists, expected_bin in ((True, "/synthetic/home/.local/bin/muse"), (False, "muse")):
        with patch("shutil.which", return_value=None), \
                patch("os.path.expanduser", return_value="/synthetic/home/.local/bin/muse"), \
                patch("os.path.isfile", return_value=local_exists), \
                patch("subprocess.run", return_value=muse_success) as muse_run, patch("time.sleep") as muse_sleep:
            _collect_muse()
        tests.append((f"muse binary resolution falls back to {expected_bin} without retry on success",
                      muse_run.call_count == 1 and muse_run.call_args.args[0] == [expected_bin, "usage", "--json"]
                      and muse_run.call_args.kwargs["timeout"] == 20 and not muse_sleep.called))
    muse_no_usage = subprocess.CompletedProcess([], 0, json.dumps({
        "schemaVersion": 1, "allowance": None, "reason": "server_sent_no_usage",
        "hint": "the server sent no usage data for this subscription"}), "")
    with patch("shutil.which", return_value=muse_bin_fixture), \
            patch("subprocess.run", return_value=muse_no_usage) as muse_run, patch("time.sleep") as muse_sleep:
        try:
            _collect_muse()
            muse_nd = None
        except _CollectorNoDataError as exc:
            muse_nd = exc
    tests.append(("muse server_sent_no_usage raises structured no-data error without retry or sleep",
                  muse_nd is not None and muse_run.call_count == 1 and not muse_sleep.called
                  and muse_nd.error_tag == "no_usage:server_sent_no_usage" and isinstance(muse_nd, RuntimeError)))
    tests.append(("no-data error sanitizes unsafe or oversized reasons to bare no_usage",
                  all(_CollectorNoDataError(r).error_tag == "no_usage"
                      for r in ("bad reason\n<script>", "x" * 50, "", None, 5))))
    muse_temp_err = subprocess.CompletedProcess([], 0, json.dumps({"allowance": None, "reason": "temporary_failure"}), "")
    with patch("shutil.which", return_value=muse_bin_fixture), \
            patch("subprocess.run", side_effect=[muse_temp_err, muse_success]) as muse_run, patch("time.sleep") as muse_sleep:
        try:
            _collect_muse()
            muse_invalid = False
        except RuntimeError:
            muse_invalid = True
    tests.append(("muse invalid quota payload fails without retrying deterministic validation",
                  muse_invalid and muse_run.call_count == 1 and not muse_sleep.called))
    muse_prev = {"collected_at": base_now - 1000, "pools": {"muse": dict(p_muse)}}
    failing_nd = {name: Mock(side_effect=RuntimeError("offline failure"))
                  for name in ("_collect_omp", "_collect_pi_wham", "_collect_claude", "_collect_agy_cache")}
    failing_nd["_collect_muse"] = Mock(side_effect=_CollectorNoDataError("server_sent_no_usage"))
    with patch.dict(globals(), failing_nd):
        nd_snap = collect_live_snapshot(muse_prev, now=base_now)
    tests.append(("collect_live_snapshot records no_usage tag and keeps stale muse pool at low confidence",
                  nd_snap["errors"].get("muse") == "no_usage:server_sent_no_usage"
                  and nd_snap["pools"]["muse"]["conf"] == "low"
                  and nd_snap["pools"]["muse"].get("stale_carry_forward") is True))

    # Standalone OpenAI Codex CLI quota collector: ChatGPT OAuth only, opt-in via registry.
    wham_fixture = {
        "plan_type": "plus",
        "rate_limit": {
            "primary_window": {"used_percent": 25, "reset_at": int(base_now + 3600)},
            "secondary_window": {"used_percent": 40, "reset_at": int(base_now + 5 * 86400)},
        },
    }
    with tempfile.TemporaryDirectory() as td:
        auth_file = os.path.join(td, "auth.json")
        _atomic_write_json(auth_file, {"auth_mode": "chatgpt", "tokens": {"access_token": "codex-tok-xyz"}})
        opener = Mock()
        opener.open.return_value = io.BytesIO(json.dumps(wham_fixture).encode("utf-8"))
        codex_fn = real_codex_wham or _collect_codex_wham
        with patch("urllib.request.build_opener", return_value=opener) as build_opener:
            codex_pools = codex_fn(auth_file)
        codex_rec = codex_pools.get("codex") or {}
        opener_req = opener.open.call_args[0][0]
        tests.append(("codex wham collector parses OAuth auth.json into codex 5h/7d pool with bearer header",
                      codex_rec.get("pool") == "codex"
                      and codex_rec.get("source") == "codex-wham"
                      and codex_rec.get("window_5h_rem_pct") == 75.0
                      and codex_rec.get("weekly_rem_pct") == 60.0
                      and opener.open.call_args.kwargs.get("timeout") == 10
                      and opener_req.get_header("Authorization") == "Bearer codex-tok-xyz"
                      and any(isinstance(h, _NoRedirectHandler) for h in build_opener.call_args[0])))

        _atomic_write_json(auth_file, {"auth_mode": "apikey", "tokens": {"access_token": "sk-api-key"}})
        with patch("urllib.request.build_opener", side_effect=AssertionError("unexpected network")):
            apikey_skipped = codex_fn(auth_file) == {}
            missing_skipped = codex_fn(os.path.join(td, "missing.json")) == {}
        with open(auth_file, "w", encoding="utf-8") as fh:
            fh.write("[not-a-dict]")
        with patch("urllib.request.build_opener", side_effect=AssertionError("unexpected network")):
            non_dict_skipped = codex_fn(auth_file) == {}
        tests.append(("codex wham collector skips missing, apikey, and non-dict auth silently without HTTP",
                      apikey_skipped and missing_skipped and non_dict_skipped))

        codex_home_dir = os.path.join(td, "custom-codex-home")
        with patch.dict(os.environ, {"CODEX_HOME": codex_home_dir}):
            custom_auth_ok = _codex_auth_path() == os.path.join(codex_home_dir, "auth.json")
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("CODEX_HOME", None)
            default_auth_ok = _codex_auth_path() == os.path.join(HOME, ".codex", "auth.json")
        tests.append(("codex auth path honors CODEX_HOME and falls back to ~/.codex/auth.json",
                      custom_auth_ok and default_auth_ok))

        base_collectors = {name: Mock(return_value={}) for name in
                           ("_collect_omp", "_collect_pi_wham", "_collect_claude", "_collect_muse", "_collect_agy_cache")}
        reg_path = os.path.join(td, "agents.json")
        _atomic_write_json(reg_path, {"agents": {"sol": {"pool": "gpt-pi", "route": "pi"}}})
        codex_mock = Mock(return_value={"codex": {"pool": "codex", "window_5h_rem_pct": 80.0}})
        with patch.dict(os.environ, {"AGY_AGENTS_REGISTRY": reg_path}), \
                patch.dict(globals(), dict(base_collectors, _collect_codex_wham=codex_mock)):
            snap_without_codex = collect_live_snapshot(now=base_now)
        tests.append(("collect_live_snapshot skips codex collector when registry has no codex agent",
                      codex_mock.call_count == 0 and "codex" not in snap_without_codex["pools"]))

        _atomic_write_json(reg_path, {"agents": {"cx": {"pool": "codex", "route": "codex"}}})
        codex_mock.reset_mock()
        with patch.dict(os.environ, {"AGY_AGENTS_REGISTRY": reg_path}), \
                patch.dict(globals(), dict(base_collectors, _collect_codex_wham=codex_mock)):
            snap_with_codex = collect_live_snapshot(now=base_now)
        tests.append(("collect_live_snapshot invokes codex collector when registry configures codex agent",
                      codex_mock.call_count == 1 and "codex" in snap_with_codex["pools"]))

    previous = {"collected_at": base_now - 1000, "pools": {"kimi": p_omp["kimi"]}}
    collector_names = ("_collect_omp", "_collect_pi_wham", "_collect_claude", "_collect_muse", "_collect_agy_cache")
    failing = {name: Mock(side_effect=RuntimeError("offline failure")) for name in collector_names}
    with patch.dict(globals(), failing):
        total_failure = collect_live_snapshot(previous, now=base_now)
        initial_failure = collect_live_snapshot(now=base_now)
    tests.append(("total collector failure preserves collection time, fallback pools, and honest errors",
                  total_failure["collected_at"] == previous["collected_at"] and total_failure["refresh_failed"] is True
                  and len(total_failure["errors"]) == 5 and total_failure["pools"]["kimi"]["conf"] == "low"
                  and snapshot_needs_refresh(total_failure, now=base_now) == (True, "ttl")
                  and evaluate_all(total_failure, now=base_now)["stale"] is True
                  and initial_failure["collected_at"] == 0.0 and initial_failure["refresh_failed"] is True))
    with patch.dict(globals(), dict(failing, _collect_muse=Mock(return_value={"muse": p_muse}))):
        partial = collect_live_snapshot(previous, now=base_now)
    tests.append(("partial collector success advances collection time and retains degraded collector errors",
                  partial["collected_at"] == base_now and partial["refresh_failed"] is False
                  and len(partial["errors"]) == 4 and partial["pools"]["muse"] == p_muse
                  and snapshot_needs_refresh(partial, now=base_now) == (False, "fresh")))

    # 5. 4-state classifier + 5h burst guard
    all_pools["claude"] = p_cl
    all_pools["muse"] = p_muse
    all_pools["agy"] = p_agy
    c_kimi = classify_pool(all_pools["kimi"], now=base_now)
    c_pi = classify_pool(all_pools["gpt-pi"], now=base_now)
    c_cl = classify_pool(all_pools["claude"], now=base_now)
    c_grok = classify_pool(all_pools["grok"], now=base_now)
    burst_guarded = classify_pool(dict(all_pools["kimi"], window_5h_rem_pct=42.0), now=base_now)
    tight_conserve = classify_pool(dict(all_pools["claude"], window_5h_rem_pct=15.0), now=base_now)
    tests.append((
        "4-state classifier identifies EXPIRING_SURPLUS, NORMAL, COOLDOWN, CONSERVE, and 5h burst guard",
        c_kimi["state"] == "EXPIRING_SURPLUS" and c_pi["state"] == "EXPIRING_SURPLUS"
        and c_cl["state"] == "NORMAL" and c_grok["state"] == "COOLDOWN"
        and burst_guarded["state"] == "NORMAL" and tight_conserve["state"] == "CONSERVE",
    ))
    tests.append((
        "burst_guarded is true only when the 5h guard alone prevents expiring surplus",
        burst_guarded["burst_guarded"] is True
        and all(not c["burst_guarded"] for c in (c_kimi, c_pi, c_cl, c_grok, tight_conserve))
        and all(
            classify_pool(dict(all_pools["kimi"], window_5h_rem_pct=42.0, **changes), now=base_now)["burst_guarded"] is False
            for changes in (
                {"conf": "low"}, {"exhausted": True},
                {"weekly_resets_at": base_now + 97 * 3600},
                {"weekly_rem_pct": 20.0},
            )
        ),
    ))

    for pool_name in ("agy", "agy-3p"):
        agy_soon = dict(all_pools["kimi"], pool=pool_name, weekly_rem_pct=80.0,
                        weekly_resets_at=base_now + 24 * 3600, window_5h_rem_pct=50.0,
                        window_5h_resets_at=base_now + 3600)
        soon = classify_pool(agy_soon, now=base_now)
        guarded = classify_pool(dict(agy_soon, window_5h_rem_pct=49.0), now=base_now)
        tests.append((f"{pool_name} earns reset-expiry surplus and obeys the 5h burst guard",
                      soon["state"] == "EXPIRING_SURPLUS" and soon["net_surplus_pct"] >= 15.0
                      and not soon["burst_guarded"] and guarded["state"] == "NORMAL" and guarded["burst_guarded"]))
        credit = dict(agy_soon, weekly_rem_pct=66.0, weekly_resets_at=base_now + 142 * 3600,
                      reset_credits_count=1, reset_credits_soonest=base_now + 72 * 3600)
        exp_credit = classify_pool(credit, now=base_now)
        guard_credit = classify_pool(dict(credit, window_5h_rem_pct=49.0), now=base_now)
        tests.append((f"{pool_name} burns expiring reset credit and guards low 5h headroom",
                      exp_credit["state"] == "EXPIRING_SURPLUS" and exp_credit["expiring_credit"]
                      and guard_credit["state"] == "NORMAL" and guard_credit["burst_guarded"]))

    expired_week = dict(all_pools["kimi"], weekly_resets_at=base_now)
    tests.append((
        "elapsed weekly window has no surplus, weekly pacing, or burst guard",
        all(
            c["state"] == "NORMAL" and c["weekly_expired"] is True
            and c["net_surplus_pct"] is None and c["burst_guarded"] is False
            and c["reason"] == "weekly window elapsed; refresh pending"
            for c in (
                classify_pool(dict(expired_week, weekly_rem_pct=rem, window_5h_rem_pct=h5), now=base_now)
                for rem, h5 in ((95, 93), (95, 42), (14, 93))
            )
        ),
    ))
    tests.append(("elapsed weekly 0/1/2 percent cannot cause numeric cooldown", all(
        c["state"] == "NORMAL" and c["weekly_expired"] is True and c["weekly_rem_pct"] == rem
        for rem in (0.0, 1.0, 2.0)
        for c in [classify_pool(dict(expired_week, weekly_rem_pct=rem, exhausted=False), now=base_now)]
    )))
    tests.append((
        "elapsed windows preserve explicit exhaustion and active cooldown until live refresh",
        all(classify_pool(dict(expired_week, window_5h_resets_at=base_now, **flags), now=base_now)["state"] == "COOLDOWN"
            for flags in ({"exhausted": True}, {"cooldown_until": base_now + 60})),
    ))
    tests.append((
        "elapsed 5h headroom cannot cause cooldown, conserve, or burst guard; raw quota remains visible",
        all(
            c["state"] == expected and c["window_5h_expired"] is True
            and c["window_5h_rem_pct"] == rem and c["burst_guarded"] is False
            for rem in (0.0, 2.0, 15.0, 42.0)
            for hours, expected in ((48, "EXPIRING_SURPLUS"), (120, "NORMAL"))
            for c in [classify_pool(dict(all_pools["kimi"], weekly_resets_at=base_now + hours * 3600,
                                         window_5h_resets_at=base_now, window_5h_rem_pct=rem), now=base_now)]
        ),
    ))
    tests.append((
        "elapsed weekly window still respects unexpired low 5h headroom",
        classify_pool(dict(expired_week, window_5h_rem_pct=15), now=base_now)["state"] == "CONSERVE"
        and classify_pool(dict(expired_week, window_5h_rem_pct=0), now=base_now)["state"] == "COOLDOWN",
    ))

    tight_weekly = dict(
        pool="gpt-pi", conf="high", exhausted=False,
        weekly_rem_pct=38.0, weekly_resets_at=base_now + 142 * 3600,
        window_5h_rem_pct=92.0, window_5h_resets_at=base_now + 4 * 3600,
    )
    c_no_cred = classify_pool(tight_weekly, now=base_now)
    c_exp_cred = classify_pool(dict(tight_weekly, reset_credits_count=2, reset_credits_soonest=base_now + 18 * 3600), now=base_now)
    c_exp_cred_guard = classify_pool(dict(tight_weekly, window_5h_rem_pct=40.0, reset_credits_count=2, reset_credits_soonest=base_now + 18 * 3600), now=base_now)
    c_exp_cred_low5h = classify_pool(dict(tight_weekly, window_5h_rem_pct=15.0, reset_credits_count=2, reset_credits_soonest=base_now + 18 * 3600), now=base_now)
    c_far_cred = classify_pool(dict(tight_weekly, reset_credits_count=2, reset_credits_soonest=base_now + 120 * 3600), now=base_now)
    c_old_cred = classify_pool(dict(tight_weekly, reset_credits_count=2, reset_credits_soonest=base_now - 60), now=base_now)
    tests.append((
        "expiring saved reset credit (<=72h) overrides weekly CONSERVE into EXPIRING_SURPLUS while respecting 5h guard/low-5h",
        c_no_cred["state"] == "CONSERVE"
        and c_exp_cred["state"] == "EXPIRING_SURPLUS" and c_exp_cred["expiring_credit"] is True
        and c_exp_cred_guard["state"] == "NORMAL" and c_exp_cred_guard["burst_guarded"] is True
        and c_exp_cred_low5h["state"] == "CONSERVE"
        and c_far_cred["state"] == "NORMAL" and c_far_cred["expiring_credit"] is False
        and c_old_cred["state"] == "CONSERVE" and c_old_cred["expiring_credit"] is False,
    ))

    _run_pacing_tests(tests, base_now)

    # 5b. Reset-credit cushion and N-account family weekly redundancy
    def _pacing_rec(pool_name, wk_rem, *, wk_hrs=126.0, h5=95.0, rc=0, rc_hrs=None, exhausted=False):
        return {
            "pool": pool_name, "source": "test", "fetched_at": base_now, "conf": "high",
            "plan_type": "plus", "email_hint": pool_name[:2] + "*", "exhausted": exhausted,
            "weekly_rem_pct": float(wk_rem), "weekly_resets_at": base_now + wk_hrs * 3600,
            "window_5h_rem_pct": float(h5), "window_5h_resets_at": base_now + 4 * 3600,
            "reset_credits_count": rc,
            "reset_credits_soonest": (base_now + rc_hrs * 3600) if rc_hrs is not None else None,
        }

    # wk_rem=30% with 126h left => used=70%, projected=100%, net_surplus = -80.0%
    tight6 = _pacing_rec("gpt-pi", 30.0)
    c_tight6 = classify_pool(tight6, now=base_now)
    c_tight6_rc = classify_pool(dict(tight6, reset_credits_count=1, reset_credits_soonest=base_now + 96 * 3600), now=base_now)
    c_tight6_rc_low5h = classify_pool(dict(tight6, window_5h_rem_pct=15.0, reset_credits_count=1,
                                           reset_credits_soonest=base_now + 96 * 3600), now=base_now)
    c_crit_wk_rc = classify_pool(dict(tight6, weekly_rem_pct=12.0, reset_credits_count=1,
                                      reset_credits_soonest=base_now + 96 * 3600), now=base_now)
    # Day-1 burst (18h into week => elapsed_frac clamped to 0.15, projected_use=100%, net_surplus=-32%/-26%)
    # with >=50% weekly remaining stays NORMAL on a single account with zero reset credits.
    day1_bursts = [classify_pool(_pacing_rec("gpt-pi", rem, wk_hrs=150.0, h5=95.0), now=base_now) for rem in (78.0, 84.0)]
    day1_drained = classify_pool(_pacing_rec("gpt-pi", 35.0, wk_hrs=150.0, h5=95.0), now=base_now)
    tests.append((
        "reset credit cushion relaxes weekly-pacing-only CONSERVE but never 5h<20% or weekly<15%",
        c_tight6["net_surplus_pct"] == -80.0 and c_tight6["state"] == "CONSERVE" and c_tight6["weekly_pacing_only"] is True
        and c_tight6_rc["state"] == "NORMAL" and "+1 reset credit cushion" in c_tight6_rc["reason"]
        and c_tight6_rc["weekly_pacing_only"] is False
        and c_tight6_rc_low5h["state"] == "CONSERVE" and c_tight6_rc_low5h["weekly_pacing_only"] is False
        and c_crit_wk_rc["state"] == "CONSERVE" and c_crit_wk_rc["weekly_pacing_only"] is False,
    ))
    tests.append((
        "Day-1 bursty usage with >=50% weekly remaining stays NORMAL without reset credits or backup accounts",
        all(c["net_surplus_pct"] < -15.0 and c["state"] == "NORMAL" and not c["weekly_pacing_only"] for c in day1_bursts)
        and day1_drained["net_surplus_pct"] == -75.0 and day1_drained["state"] == "CONSERVE",
    ))

    full_gpt_omp = _pacing_rec("gpt-omp", 100.0, wk_hrs=24.0)
    ev_fam2 = evaluate_all({"collected_at": base_now, "pools": {"gpt-pi": tight6, "gpt-omp": full_gpt_omp}}, now=base_now)
    ev_fam2_low5h = evaluate_all({"collected_at": base_now, "pools": {
        "gpt-pi": dict(tight6, window_5h_rem_pct=15.0), "gpt-omp": full_gpt_omp}}, now=base_now)
    shared_alias_omp = dict(full_gpt_omp, shared_account_with="gpt-pi")
    ev_fam2_shared = evaluate_all({"collected_at": base_now, "pools": {
        "gpt-pi": tight6, "gpt-omp": shared_alias_omp}}, now=base_now)
    ev_fam2_reg = evaluate_all({"collected_at": base_now, "pools": {"gpt-pi": tight6, "gpt-omp": full_gpt_omp}},
                               reg_data={"agents": {"sol": {"pool": "gpt-pi", "route": "pi"},
                                                     "omp-sol": {"pool": "gpt-omp", "route": "omp"}}}, now=base_now)
    ev_agy_distinct = evaluate_all({"collected_at": base_now, "pools": {
        "agy": _pacing_rec("agy", 90.0, wk_hrs=24.0), "agy-3p": _pacing_rec("agy-3p", 30.0)}}, now=base_now)
    tests.append((
        "2-account family redundancy relaxes weekly-pacing CONSERVE, ignoring 5h-low or shared-alias peers",
        ev_fam2["pools"]["gpt-pi"]["state"] == "NORMAL"
        and ev_fam2["pools"]["gpt-pi"].get("family_redundancy_n") == 2
        and ev_fam2["pools"]["gpt-pi"].get("family_peer_wk_rem_pct") == 100.0
        and "family redundancy across 2 accounts" in ev_fam2["pools"]["gpt-pi"]["reason"]
        and "weekly_pacing_only" not in ev_fam2["pools"]["gpt-pi"]
        and ev_fam2["pools"]["gpt-omp"]["weekly_rem_pct"] == 100.0 and "family_redundancy_n" not in ev_fam2["pools"]["gpt-omp"]
        and ev_fam2_reg["pools"]["gpt-pi"].get("family_redundancy_n") == 2
        and ev_fam2_low5h["pools"]["gpt-pi"]["state"] == "CONSERVE"
        and ev_fam2_low5h["pools"]["gpt-pi"].get("conserve_scope") == "5h"
        and ev_fam2_low5h["pools"]["gpt-pi"].get("family_redundancy_n") == 2
        and ev_fam2_shared["pools"]["gpt-pi"]["state"] == "CONSERVE"
        and ev_agy_distinct["pools"]["agy-3p"]["state"] == "CONSERVE",
    ))

    tight_pi3 = _pacing_rec("gpt-pi", 30.0)          # net_surplus = -80.0
    mid_omp3 = _pacing_rec("gpt-omp", 40.0, wk_hrs=60.0)
    full_acc3 = _pacing_rec("gpt-acc3", 85.0, wk_hrs=60.0)
    reg3 = {"agents": {"sol": {"pool": "gpt-pi", "route": "pi"},
                       "omp-sol": {"pool": "gpt-omp", "route": "omp"},
                       "acc3": {"pool": "gpt-acc3", "route": "omp"}}}
    ev_fam3 = evaluate_all({"collected_at": base_now, "pools": {
        "gpt-pi": tight_pi3, "gpt-omp": mid_omp3, "gpt-acc3": full_acc3}}, reg_data=reg3, now=base_now)
    ev_fam3_one_cooled = evaluate_all({"collected_at": base_now, "pools": {
        "gpt-pi": tight_pi3, "gpt-omp": dict(mid_omp3, exhausted=True), "gpt-acc3": full_acc3}}, reg_data=reg3, now=base_now)
    ev_fam3_two_cooled = evaluate_all({"collected_at": base_now, "pools": {
        "gpt-pi": tight_pi3, "gpt-omp": dict(mid_omp3, exhausted=True),
        "gpt-acc3": dict(full_acc3, exhausted=True)}}, reg_data=reg3, now=base_now)
    tests.append((
        "3-account family redundancy generalizes with N=3, counts only healthy independent peers, and keeps stats independent",
        ev_fam3["pools"]["gpt-pi"]["state"] == "NORMAL"
        and ev_fam3["pools"]["gpt-pi"].get("family_redundancy_n") == 3
        and ev_fam3["pools"]["gpt-pi"].get("family_peer_wk_rem_pct") == 125.0
        and ev_fam3["pools"]["gpt-pi"]["weekly_rem_pct"] == 30.0 and ev_fam3["pools"]["gpt-pi"]["net_surplus_pct"] == -80.0
        and ev_fam3["pools"]["gpt-omp"]["weekly_rem_pct"] == 40.0 and ev_fam3["pools"]["gpt-omp"]["state"] == "NORMAL"
        and ev_fam3["pools"]["gpt-acc3"]["weekly_rem_pct"] == 85.0
        and ev_fam3_one_cooled["pools"]["gpt-pi"]["state"] == "NORMAL"
        and ev_fam3_one_cooled["pools"]["gpt-pi"].get("family_redundancy_n") == 2
        and ev_fam3_two_cooled["pools"]["gpt-pi"]["state"] == "CONSERVE",
    ))

    # 5c. Final-48h weekly pacing exemption and explicit conserve_scope ('5h' | 'weekly' | 'both' | None)
    final48 = classify_pool(_pacing_rec("gpt-pi", 28.0, wk_hrs=36.0, h5=95.0), now=base_now)
    final48_burn = classify_pool(_pacing_rec("gpt-pi", 60.0, wk_hrs=36.0, h5=95.0), now=base_now)
    boundary_49h = classify_pool(_pacing_rec("gpt-pi", 22.0, wk_hrs=49.0, h5=95.0), now=base_now)
    boundary_48h = classify_pool(_pacing_rec("gpt-pi", 22.0, wk_hrs=48.0, h5=95.0), now=base_now)
    c_scope_5h = classify_pool(_pacing_rec("gpt-pi", 80.0, wk_hrs=100.0, h5=15.0), now=base_now)
    c_scope_wk = classify_pool(_pacing_rec("gpt-pi", 20.0, wk_hrs=100.0, h5=80.0), now=base_now)
    c_scope_crit = classify_pool(_pacing_rec("gpt-pi", 12.0, wk_hrs=100.0, h5=80.0), now=base_now)
    c_scope_both = classify_pool(_pacing_rec("gpt-pi", 20.0, wk_hrs=100.0, h5=15.0), now=base_now)
    tests.append((
        "weekly pacing crosses the former 48h cliff smoothly: small deficits stay NORMAL on both sides",
        final48["state"] == "NORMAL" and final48["conserve_scope"] is None
        and final48_burn["state"] == "EXPIRING_SURPLUS"
        and boundary_49h["state"] == boundary_48h["state"] == "NORMAL"
        and boundary_49h["weekly_opportunity"] == boundary_48h["weekly_opportunity"] == "DEFICIT"
        and 0 < boundary_49h["pool_lambda"] - boundary_48h["pool_lambda"] < 0.05,
    ))
    tests.append((
        "conserve_scope distinguishes 5h throttle, weekly pacing/critical, and combined 5h+weekly conservation",
        c_scope_5h["state"] == "CONSERVE" and c_scope_5h["conserve_scope"] == "5h"
        and c_scope_5h["reason"] == CONSERVE_REASON_5H
        and c_scope_wk["state"] == "CONSERVE" and c_scope_wk["conserve_scope"] == "weekly"
        and c_scope_wk["reason"] == CONSERVE_REASON_WEEKLY_TIGHT
        and c_scope_crit["state"] == "CONSERVE" and c_scope_crit["conserve_scope"] == "weekly"
        and c_scope_crit["reason"] == CONSERVE_REASON_WEEKLY_CRIT
        and c_scope_both["state"] == "CONSERVE" and c_scope_both["conserve_scope"] == "both"
        and c_scope_both["reason"] == CONSERVE_REASON_BOTH,
    ))

    # Multi-breakpoint weekly reserve tiers anchored at 12% (near_empty <=5%, low <=12%, tight <=25%).
    wk_9_low = classify_pool(_pacing_rec("gpt-pi", 9.0, wk_hrs=12.5, h5=58.0), now=base_now)
    wk_4_near = classify_pool(_pacing_rec("gpt-pi", 4.0, wk_hrs=6.0, h5=80.0), now=base_now)
    wk_12_edge = classify_pool(_pacing_rec("gpt-pi", 12.0, wk_hrs=24.0, h5=80.0), now=base_now)
    wk_12_1 = classify_pool(_pacing_rec("gpt-pi", 12.1, wk_hrs=12.0, h5=80.0), now=base_now)
    wk_20_tight = classify_pool(_pacing_rec("gpt-pi", 20.0, wk_hrs=36.0, h5=80.0), now=base_now)
    wk_26_exp = classify_pool(_pacing_rec("gpt-pi", 26.0, wk_hrs=12.0, h5=80.0), now=base_now)
    wk_26_ok = classify_pool(dict(_pacing_rec("gpt-pi", 26.0, wk_hrs=12.0, h5=80.0), conf="low"), now=base_now)
    wk_9_final2h = [classify_pool(_pacing_rec("gpt-pi", 9.0, wk_hrs=hrs, h5=80.0), now=base_now)
                    for hrs in (2.0, 1.5)]
    wk_exp_surplus = classify_pool(_pacing_rec("agy-3p", 20.0, wk_hrs=6.0, h5=80.0), now=base_now)
    wk_2_exhausted = classify_pool(_pacing_rec("gpt-pi", 2.0, wk_hrs=6.0, h5=80.0), now=base_now)
    wk_disp_row = next(r for r in _display_rows({"pools": {"gpt-pi": wk_9_low}, "reg_data": {}})[0]
                       if r["pool"] == "gpt-pi")
    tests.append((
        "weekly reserve tiers classify <=5% near_empty and <=12% low weekly CONSERVE with >2% cooldown floor",
        wk_9_low["state"] == "CONSERVE" and wk_9_low["conserve_scope"] == "weekly"
        and wk_9_low["reason"] == CONSERVE_REASON_WEEKLY_CRIT and wk_9_low["weekly_reserve_tier"] == "low"
        and wk_disp_row["weekly_reserve_tier"] == "low"
        and wk_4_near["state"] == "CONSERVE" and wk_4_near["conserve_scope"] == "weekly"
        and wk_4_near["reason"] == CONSERVE_REASON_WEEKLY_NEAR_EMPTY and wk_4_near["weekly_reserve_tier"] == "near_empty"
        and wk_2_exhausted["state"] == "COOLDOWN" and wk_2_exhausted["weekly_reserve_tier"] == "exhausted",
    ))
    tests.append((
        "weekly reserve boundary splits low CONSERVE, NORMAL tight, reliable burn, and final-2h tail surplus",
        wk_12_edge["state"] == "CONSERVE" and wk_12_edge["weekly_reserve_tier"] == "low"
        and wk_12_1["state"] == "NORMAL" and wk_12_1["conserve_scope"] is None and wk_12_1["weekly_reserve_tier"] == "tight"
        and wk_20_tight["state"] == "NORMAL" and wk_20_tight["weekly_reserve_tier"] == "tight"
        and wk_26_exp["state"] == "EXPIRING_SURPLUS" and wk_26_exp["weekly_reserve_tier"] == "healthy"
        and wk_26_ok["state"] == "NORMAL" and wk_26_ok["conserve_scope"] is None and wk_26_ok["weekly_reserve_tier"] == "healthy"
        and all(c["state"] == "EXPIRING_SURPLUS" and c["conserve_scope"] is None for c in wk_9_final2h)
        and wk_exp_surplus["state"] == "EXPIRING_SURPLUS" and wk_exp_surplus["conserve_scope"] is None
        and wk_exp_surplus["net_surplus_pct"] >= 5.0 and wk_exp_surplus["weekly_reserve_tier"] == "healthy",
    ))

    # The burn badge follows the continuous curve (lambda_wk <= 0.75), not stepped horizon thresholds.
    for hours in (3.0, 12.0, 24.0, 36.0, 48.0, 60.0, 65.0, 72.0, 90.0, 97.0):
        curve = [classify_pool(_pacing_rec("muse", rem, wk_hrs=hours), now=base_now) for rem in range(5, 101)]
        states = [c["state"] for c in curve]
        tests.append((f"weekly burn at {hours}h is exactly lambda_wk <= 0.75 and never flips back as balance grows",
                      all((c["state"] == "EXPIRING_SURPLUS") == (c["lambda_wk"] <= 0.75) for c in curve)
                      and "NORMAL" not in states[states.index("EXPIRING_SURPLUS"):] if "EXPIRING_SURPLUS" in states
                      else hours >= 90.0))
    tests.append(("weekly burn ends at 96h and requires reliable confidence", all(
        classify_pool(dict(_pacing_rec("muse", 100.0, wk_hrs=hours), conf=conf), now=base_now)["state"] == "NORMAL"
        for hours, conf in ((96.01, "high"), (24.0, "low"), (48.0, "low"), (65.0, "low"))
    )))
    weekly_guard = classify_pool(_pacing_rec("muse", 80.0, wk_hrs=24.0, h5=42.0), now=base_now)
    tests.append(("weekly burn guard reports effective 5h headroom",
                  weekly_guard["burst_guarded"] and "(42% left)" in weekly_guard["reason"]))

    tail_rec = _pacing_rec("muse", 28.0, wk_hrs=36.0, h5=50.0)
    tail = classify_pool(tail_rec, now=base_now)
    tests.append(("tail headroom is NORMAL and exposed with high/med confidence, 50% or unknown 5h", all(
        c["state"] == "NORMAL" and c["weekly_reserve_tier"] == "tail_headroom"
        and _display_rows({"pools": {"muse": c}, "reg_data": {}})[0][0]["weekly_reserve_tier"] == "tail_headroom"
        for conf in ("high", "med")
        for h5 in (50.0, None)
        for c in [classify_pool(dict(tail_rec, conf=conf, window_5h_rem_pct=h5), now=base_now)]
    )))
    tail_score_ev = {
        "reg_data": {"agents": {"test": {"pool": "muse", "burn_weight": 1.0}}},
        "pools": {"muse": tail}, "hub_conserve": False,
    }
    tail_rank = rank_agents(tail_score_ev)[0]
    plain_rank = rank_agents(dict(tail_score_ev, pools={"muse": dict(
        tail, weekly_reserve_tier="healthy", reason="within normal budget")}))[0]
    tests.append(("tail headroom never boosts routing score or scoring breakdown",
                  tail_rank["state"] == "NORMAL" and tail_rank["score"] == plain_rank["score"]
                  and tail_rank["breakdown"] == plain_rank["breakdown"]))
    for label, rec in (
        ("low confidence", dict(tail_rec, conf="low")),
        ("5h below 50%", dict(tail_rec, window_5h_rem_pct=49.0)),
        ("burst guarded", _pacing_rec("muse", 80.0, wk_hrs=24.0, h5=42.0)),
        ("CONSERVE", dict(tail_rec, window_5h_rem_pct=19.0)),
        ("COOLDOWN", dict(tail_rec, cooldown_until=base_now + 60)),
        ("EXPIRING_SURPLUS", _pacing_rec("muse", 80.0, wk_hrs=24.0)),
        ("tight", _pacing_rec("muse", 15.0, wk_hrs=12.0)),
        ("low", _pacing_rec("muse", 9.0, wk_hrs=3.0)),
        ("near_empty", _pacing_rec("muse", 4.0, wk_hrs=3.0)),
        ("exhausted", _pacing_rec("muse", 2.0, wk_hrs=3.0)),
        ("outside final 48h", _pacing_rec("muse", 40.0, wk_hrs=49.0)),
        ("negative surplus below -5%", _pacing_rec("muse", 26.0, wk_hrs=48.0)),
        ("elapsed weekly reset", dict(tail_rec, weekly_resets_at=base_now)),
    ):
        c = classify_pool(rec, now=base_now)
        tests.append((f"tail headroom excludes {label}", c["weekly_reserve_tier"] != "tail_headroom"))

    announced_rec = dict(_pacing_rec("muse", 60.0, wk_hrs=120.0),
                         extra_reset_at=base_now + 72 * 3600, extra_reset_note="provider notice")
    for hours in (1.0, 72.0, 72.01):
        c = classify_pool(dict(announced_rec, extra_reset_at=base_now + hours * 3600), now=base_now)
        row = _display_rows({"pools": {"muse": c}, "reg_data": {}})[0][0]
        active = hours <= 72.0
        tests.append((f"announced reset {hours}h is distinct from saved reset credit and exposed in rows",
                      c["state"] == ("EXPIRING_SURPLUS" if active else "NORMAL")
                      and c["announced_reset"] is active and not c["expiring_credit"]
                      and row["announced_reset"] is active and not row["expiring_credit"]
                      and row["extra_reset_at"] == base_now + hours * 3600
                      and row["extra_reset_hours_left"] == hours and row["extra_reset_note"] == "provider notice"))
    for label, changes, state, guarded in (
        ("cooldown", {"cooldown_until": base_now + 60}, "COOLDOWN", False),
        ("exhausted", {"exhausted": True}, "COOLDOWN", False),
        ("5h exhausted", {"window_5h_rem_pct": 2.0}, "COOLDOWN", False),
        ("weekly exhausted", {"weekly_rem_pct": 2.0}, "COOLDOWN", False),
        ("5h <20%", {"window_5h_rem_pct": 19.0}, "CONSERVE", False),
        ("5h 20%", {"window_5h_rem_pct": 20.0}, "CONSERVE", False),
        ("5h <50%", {"window_5h_rem_pct": 49.0}, "NORMAL", True),
        ("5h 50%", {"window_5h_rem_pct": 50.0}, "EXPIRING_SURPLUS", False),
        ("unread 5h window", {"window_5h_rem_pct": None}, "NORMAL", False),
        ("no 5h window", {"window_5h_rem_pct": None, "window_5h_resets_at": None}, "EXPIRING_SURPLUS", False),
        ("elapsed 5h", {"window_5h_rem_pct": 0.0, "window_5h_resets_at": base_now}, "EXPIRING_SURPLUS", False),
    ):
        c = classify_pool(dict(announced_rec, **changes), now=base_now)
        tests.append((f"announced reset respects {label}",
                      c["state"] == state and c["burst_guarded"] is guarded
                      and c["announced_reset"] is (state == "EXPIRING_SURPLUS") and not c["expiring_credit"]))
    tests.append(("announced reset can supersede weekly conservation without pretending to be a credit",
                  (c := classify_pool(dict(announced_rec, weekly_rem_pct=9.0), now=base_now))["state"] == "EXPIRING_SURPLUS"
                  and c["announced_reset"] and not c["expiring_credit"]))

    with patch("time.time", return_value=base_now):
        ann_ev = evaluate_all({"collected_at": base_now, "pools": {"muse": dict(
            announced_rec, extra_reset_at=base_now + 3600)}}, reg_data={
                "agents": {"long-announcement-agent-name": {"pool": "muse"}}}, now=base_now)
        ann_card = render_budget_card(ann_ev)
        ann_brief = render_budget_brief(ann_ev)
        tests.append(("announced reset card/brief show distinct indicators within the card width",
                      " +ann 1h" in ann_card and " ann1h" in ann_brief
                      and "↺" not in ann_card and "\n" not in ann_brief
                      and all(len(line) == BOX_WIDTH for line in ann_card.splitlines()
                              if line.startswith(("│", "╭", "╰")))))
        gated_ann = evaluate_all({"collected_at": base_now, "pools": {"muse": announced_rec}},
                                 gate_pool=("global", ["claude"], None), now=base_now)
        tests.append(("gated announcements remain hidden from card indicators and brief",
                      "+ann" not in render_budget_card(gated_ann) and "ann3d" not in render_budget_brief(gated_ann)))
        far_ann = evaluate_all({"collected_at": base_now, "pools": {"muse": dict(
            announced_rec, extra_reset_at=base_now + 96 * 3600)}}, now=base_now)
        tests.append(("future announcements show on card without claiming brief burn priority",
                      "+ann 4d" in render_budget_card(far_ann) and " ann" not in render_budget_brief(far_ann)))
        both_ann = evaluate_all({"collected_at": base_now, "pools": {"muse": dict(
            announced_rec, reset_credits_count=1, reset_credits_soonest=base_now + 2 * 3600)}}, now=base_now)
        tests.append(("saved reset credits and announced resets keep distinct card indicators",
                      "+1↺" in render_budget_card(both_ann) and "+ann 3d" in render_budget_card(both_ann)))
        sort_pools = {
            "ann": classify_pool(dict(announced_rec, pool="ann", extra_reset_at=base_now + 3600), now=base_now),
            "weekly": classify_pool(_pacing_rec("weekly", 90.0, wk_hrs=12.0), now=base_now),
            "credit": classify_pool(dict(_pacing_rec("credit", 60.0, wk_hrs=120.0),
                                        reset_credits_count=1, reset_credits_soonest=base_now + 2 * 3600), now=base_now),
        }
        tests.append(("display sorts announced, credit, and weekly burn by soonest effective deadline",
                      [r["pool"] for r in _display_rows({"pools": sort_pools, "reg_data": {}})[0]]
                      == ["ann", "credit", "weekly"]))
        shared_base = dict(_pacing_rec("gpt-pi", 60.0, wk_hrs=120.0), email_hint="sh*")
        for source in ("gpt-pi", "gpt-omp"):
            for other_at in (None, base_now + 7200, base_now - 1, float("nan")):
                shared_pools = {pk: dict(shared_base, pool=pk) for pk in ("gpt-pi", "gpt-omp")}
                other = "gpt-omp" if source == "gpt-pi" else "gpt-pi"
                shared_pools[source].update(extra_reset_at=base_now + 3600, extra_reset_note="soonest")
                if other_at is not None:
                    shared_pools[other].update(extra_reset_at=other_at, extra_reset_note="later or invalid")
                ev_shared_ann = evaluate_all({"collected_at": base_now, "pools": shared_pools}, now=base_now)
                tests.append((f"shared {source} carries soonest valid announcement over {other_at}",
                              all(p["extra_reset_at"] == base_now + 3600 and p["extra_reset_note"] == "soonest"
                                  and p["announced_reset"] for p in ev_shared_ann["pools"].values())
                              and len(_display_rows(ev_shared_ann)[0]) == 1))
        independent = {pk: dict(shared_base, pool=pk, email_hint=pk) for pk in ("gpt-pi", "gpt-omp")}
        independent["gpt-omp"].update(extra_reset_at=base_now + 3600, extra_reset_note="independent")
        deduplicate_gpt_pools(independent)
        tests.append(("independent GPT accounts do not inherit announcements",
                      "extra_reset_at" not in independent["gpt-pi"]))

    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td, \
            patch.dict(os.environ, {"AGY_BUDGET_DIR": td}), patch("time.time", return_value=base_now):
        preserved = {
            "cooldown_until": base_now + 600, "weekly_rem_pct": 37.0,
            "window_5h_rem_pct": 54.0, "weekly_resets_at": base_now + 100 * 3600,
        }
        ov_path = os.path.join(td, "overrides.json")
        _atomic_write_json(ov_path, {"muse": preserved})
        for invalid_at in (True, False, float("nan"), float("inf"), -float("inf"),
                           base_now - 1, base_now, base_now + EXTRA_RESET_MAX_SEC + 1, "tomorrow", None):
            rejected = False
            try:
                set_extra_reset("muse", invalid_at, budget_dir=td, now=base_now)
            except ValueError:
                rejected = True
            tests.append((f"extra reset rejects invalid timestamp {invalid_at!r} without changing overrides",
                          rejected and _load_raw_overrides(td) == {"muse": preserved}))
        for invalid_pool in ("", "../muse", "bad pool", "-muse", "m" * 33, "muse\nbad"):
            for action in (set_extra_reset, clear_extra_reset):
                rejected = False
                try:
                    if action is set_extra_reset:
                        action(invalid_pool, base_now + 3600, budget_dir=td, now=base_now)
                    else:
                        action(invalid_pool, budget_dir=td, now=base_now)
                except ValueError:
                    rejected = True
                tests.append((f"{action.__name__} rejects invalid pool {invalid_pool!r}",
                              rejected and _load_raw_overrides(td) == {"muse": preserved}))
        safe_note = "notice" + "x" * 74
        set_entry = set_extra_reset(" MUSE ", base_now + EXTRA_RESET_MAX_SEC,
                                    note="\n\x1b\t notice" + "x" * 100 + "\x00",
                                    budget_dir=td, now=base_now)
        tests.append(("extra reset accepts inclusive 14d limit, normalizes pool, sanitizes note and preserves quota/cooldown",
                      set_entry == dict(preserved, extra_reset_at=base_now + EXTRA_RESET_MAX_SEC, extra_reset_note=safe_note)
                      and load_overrides(now=base_now, budget_dir=td)["muse"] == set_entry))
        cleared_entry = clear_extra_reset("muse", budget_dir=td, now=base_now)
        tests.append(("clearing extra reset removes only announcement fields",
                      cleared_entry == preserved and _load_raw_overrides(td) == {"muse": preserved}))
        set_extra_reset("new_pool-1", base_now + 3600, budget_dir=td, now=base_now)
        clear_extra_reset("new_pool-1", budget_dir=td, now=base_now)
        tests.append(("clearing announcement-only pool deletes the empty key",
                      "new_pool-1" not in _load_raw_overrides(td)))
        set_extra_reset("muse", base_now + 60, "expired", budget_dir=td, now=base_now)
        set_extra_reset("only-ann", base_now + 60, "expired", budget_dir=td, now=base_now)
        tests.append(("expired announcements auto-prune on load and classification",
                      load_overrides(now=base_now + 60, budget_dir=td) == {"muse": preserved}
                      and (expired_ann := classify_pool(dict(announced_rec, extra_reset_at=base_now), now=base_now))["extra_reset_at"] is None
                      and expired_ann["extra_reset_note"] == "" and not expired_ann["announced_reset"]))
        set_extra_reset("other", base_now + 3600, budget_dir=td, now=base_now + 60)
        tests.append(("override writes prune expired announcement fields and empty entries",
                      _load_raw_overrides(td) == {"muse": preserved, "other": {
                          "extra_reset_at": base_now + 3600, "extra_reset_note": ""}}))
        clear_extra_reset("other", budget_dir=td, now=base_now + 60)
        elapsed_cd = dict(preserved, cooldown_until=base_now - 30)
        _atomic_write_json(ov_path, {"muse": elapsed_cd})
        set_extra_reset("muse", base_now + 3600, budget_dir=td, now=base_now)
        tests.append(("setting extra reset preserves unconfirmed elapsed cooldown",
                      _load_raw_overrides(td)["muse"]["cooldown_until"] == base_now - 30))
        tests.append(("clearing extra reset preserves unconfirmed elapsed cooldown",
                      clear_extra_reset("muse", budget_dir=td, now=base_now) == elapsed_cd))
        _atomic_write_json(ov_path, {"muse": preserved})

        def extra_reset_cli(argv):
            stdout, stderr = io.StringIO(), io.StringIO()
            with redirect_stdout(stdout), redirect_stderr(stderr):
                try:
                    rc = main(["set"] + argv)
                except SystemExit as exc:
                    rc = exc.code
            return rc, stdout.getvalue(), stderr.getvalue()

        rc, out, err = extra_reset_cli(["muse", "--extra-reset-hours", "2", "--extra-reset-note", "CLI notice"])
        tests.append(("CLI announces extra reset and preserves existing overrides",
                      rc == 0 and not err and "Override updated" in out
                      and _load_raw_overrides(td) == {"muse": dict(
                          preserved, extra_reset_at=base_now + 7200, extra_reset_note="CLI notice")}))
        rc, out, err = extra_reset_cli(["muse", "--clear-extra-reset"])
        tests.append(("CLI clears only extra reset",
                      rc == 0 and not err and _load_raw_overrides(td) == {"muse": preserved}))
        for argv in (
            ["muse", "--extra-reset-hours", "nan"], ["muse", "--extra-reset-hours", "inf"],
            ["muse", "--extra-reset-hours", "0"], ["muse", "--extra-reset-hours", "-1"],
            ["muse", "--extra-reset-hours", "337"], ["../muse", "--extra-reset-hours", "1"],
            ["../muse", "--clear-extra-reset"], ["muse", "--extra-reset-note", "orphan"],
            ["muse", "--clear", "--extra-reset-hours", "1"], ["muse", "--clear", "--clear-extra-reset"],
            ["muse", "--clear-extra-reset", "--extra-reset-hours", "1"],
            ["muse", "--extra-reset-hours", "invalid"],
        ):
            rc, out, err = extra_reset_cli(argv)
            tests.append((f"CLI rejects {' '.join(argv)} cleanly without modifying overrides",
                          rc == 2 and not out and bool(err) and "Traceback" not in err
                          and _load_raw_overrides(td) == {"muse": preserved}))
        rc, out, err = extra_reset_cli(["muse", "--extra-reset-hours", "1", "--weekly-rem", "45",
                                      "--5h-rem", "70", "--reset-hours", "96", "--cooldown-min", "20"])
        combined = dict(preserved, weekly_rem_pct=45.0, window_5h_rem_pct=70.0,
                        weekly_resets_at=base_now + 96 * 3600, cooldown_until=base_now + 1200,
                        extra_reset_at=base_now + 3600, extra_reset_note="")
        tests.append(("CLI combines announcement and all existing manual flags",
                      rc == 0 and not err and _load_raw_overrides(td) == {"muse": combined}))
        rc, out, err = extra_reset_cli(["muse", "--clear-extra-reset", "--weekly-rem", "46"])
        combined.pop("extra_reset_at")
        combined.pop("extra_reset_note")
        combined["weekly_rem_pct"] = 46.0
        tests.append(("CLI combines clearing announcement with manual quota update",
                      rc == 0 and not err and _load_raw_overrides(td) == {"muse": combined}))
        rc, out, err = extra_reset_cli(["muse", "--clear"])
        tests.append(("CLI legacy --clear still removes the full override", rc == 0 and not err and _load_raw_overrides(td) == {}))

    # Round-1 audit: shared throttles, strict persistence, synthesis and reset urgency.
    shared_reg = {"agents": {"pi-test": {"pool": "gpt-pi"}, "omp-test": {"pool": "gpt-omp"}}}
    for low_alias in ("gpt-pi", "gpt-omp"):
        for headroom, expected, guarded in (
            (2.0, "COOLDOWN", False), (10.0, "CONSERVE", False),
            (40.0, "NORMAL", True), (50.0, "EXPIRING_SURPLUS", False),
        ):
            shared = {pk: dict(_pacing_rec(pk, 60.0, wk_hrs=120.0, h5=80.0), email_hint="sh*")
                      for pk in ("gpt-pi", "gpt-omp")}
            shared[low_alias]["window_5h_rem_pct"] = headroom
            shared["gpt-omp"]["extra_reset_at"] = base_now + 6 * 3600
            shared_snap = {"collected_at": base_now, "pools": shared}
            shared_ev = evaluate_all(shared_snap, reg_data=shared_reg, now=base_now)
            shared_rank = rank_agents(shared_ev)
            shared_view = candidate_view(shared_snap, overrides=None, reg_data=shared_reg, now=base_now)
            tests.append((f"audit shared {low_alias} 5h={headroom:g}% restricts classification, ranking and candidates",
                          all(p["state"] == expected and p["burst_guarded"] is guarded
                              and p["announced_reset"] is (expected == "EXPIRING_SURPLUS")
                              for p in shared_ev["pools"].values())
                          and (not shared_rank if expected == "COOLDOWN" else
                               len(shared_rank) == 2 and all(r["state"] == expected for r in shared_rank))
                          and all(p["expiring"] is (expected == "EXPIRING_SURPLUS")
                                  for p in shared_view["pools"].values())
                          and shared_ev["pools"][low_alias]["window_5h_rem_pct"] == headroom
                          and shared_snap["pools"][low_alias]["window_5h_rem_pct"] == headroom))
            shared[low_alias]["window_5h_resets_at"] = base_now
            expired_shared_ev = evaluate_all(shared_snap, reg_data=shared_reg, now=base_now)
            tests.append((f"audit elapsed shared {low_alias} 5h={headroom:g}% cannot throttle announcement",
                          all(p["state"] == "EXPIRING_SURPLUS" and not p["burst_guarded"]
                              for p in expired_shared_ev["pools"].values())))
    shared_tight = {pk: dict(_pacing_rec(pk, 38.0, h5=80.0), email_hint="sh*")
                    for pk in ("gpt-pi", "gpt-omp")}
    shared_tight["gpt-omp"].update(window_5h_rem_pct=10.0, extra_reset_at=base_now + 3600)
    shared_tight["gpt-third"] = _pacing_rec("gpt-third", 100.0, wk_hrs=24.0)
    shared_family_ev = evaluate_all({"collected_at": base_now, "pools": shared_tight}, now=base_now)
    tests.append(("audit family redundancy cannot relax a confirmed shared 5h throttle",
                  all(shared_family_ev["pools"][pk]["state"] == "CONSERVE"
                      and shared_family_ev["pools"][pk]["conserve_scope"] in ("5h", "both")
                      for pk in ("gpt-pi", "gpt-omp"))
                  and shared_family_ev["pools"]["gpt-pi"]["conserve_scope"] == "5h"))
    for link in ("shared_account_with", "shared_aliases"):
        one_sided = {pk: _pacing_rec(pk, 60.0, wk_hrs=120.0, h5=80.0)
                     for pk in ("gpt-pi", "gpt-omp")}
        one_sided["gpt-omp"].update(window_5h_rem_pct=10.0, extra_reset_at=base_now + 3600)
        if link == "shared_account_with":
            one_sided["gpt-omp"][link] = "gpt-pi"
        else:
            one_sided["gpt-pi"][link] = ["gpt-omp"]
        one_sided_ev = evaluate_all({"collected_at": base_now, "pools": one_sided},
                                   reg_data=shared_reg, now=base_now)
        tests.append((f"audit one-sided confirmed {link} applies shared throttle bidirectionally",
                      all(p["state"] == "CONSERVE" for p in one_sided_ev["pools"].values())
                      and all(r["state"] == "CONSERVE" for r in rank_agents(one_sided_ev))))
    distinct_pi = dict(_pacing_rec("gpt-pi", 60.0, wk_hrs=120.0, h5=80.0),
                       email_hint="sh*", extra_reset_at=base_now + 3600)
    matching_low = dict(distinct_pi, pool="gpt-omp", window_5h_rem_pct=10.0)
    distinct_omp = dict(distinct_pi, pool="gpt-omp", email_hint="other*")
    distinct_snap = {"collected_at": base_now, "pools": {
        "gpt-pi": distinct_pi,
        "gpt-omp": dict(matching_low, _codex_candidates=[matching_low, distinct_omp]),
    }}
    distinct_ev = evaluate_all(distinct_snap, reg_data=shared_reg, now=base_now)
    tests.append(("audit distinct paid OMP account stays EXPIRING_SURPLUS while matched PI enforces 10% 5h throttle",
                  distinct_ev["pools"]["gpt-pi"]["state"] == "CONSERVE"
                  and distinct_ev["pools"]["gpt-omp"]["state"] == "EXPIRING_SURPLUS"
                  and all(not p.get("shared_account_with") and not p.get("shared_aliases")
                          for p in distinct_ev["pools"].values())
                  and all((r["state"] == "CONSERVE") if r["pool"] == "gpt-pi" else (r["state"] == "EXPIRING_SURPLUS")
                          for r in rank_agents(distinct_ev))))
    dual_dl_ev = evaluate_all({"collected_at": base_now, "pools": {
        "gpt-pi": dict(_pacing_rec("gpt-pi", 40.0, wk_hrs=120.0, h5=90.0),
                       reset_credits_count=1, reset_credits_soonest=base_now + 72 * 3600,
                       extra_reset_at=base_now + 6 * 3600, extra_reset_note="soon reset"),
        "gpt-omp": dict(_pacing_rec("gpt-omp", 40.0, wk_hrs=120.0, h5=90.0),
                        email_hint="ot*", reset_credits_count=1, reset_credits_soonest=base_now + 72 * 3600),
    }}, reg_data={"agents": {"sol": {"route": "pi", "pool": "gpt-pi"}, "omp-sol": {"route": "omp", "pool": "gpt-omp"}}}, now=base_now)
    dual_ranked = {r["agent_id"]: r for r in rank_agents(dual_dl_ev)}
    tests.append(("audit rank_agents uses earlier announced deadline over later saved credit deadline",
                  dual_dl_ev["pools"]["gpt-pi"]["expiring_credit"] is True
                  and dual_dl_ev["pools"]["gpt-pi"]["announced_reset"] is False
                  and dual_ranked["sol"]["score"] > dual_ranked["omp-sol"]["score"]))

    for wall_now in (base_now - 30 * 86400, base_now + 30 * 86400):
        with patch("time.time", return_value=wall_now):
            timed_shared = {pk: dict(distinct_pi, pool=pk) for pk in ("gpt-pi", "gpt-omp")}
            timed_shared["gpt-pi"].pop("extra_reset_at")
            deduplicate_gpt_pools(timed_shared, now=base_now)
            timed_ev = evaluate_all({"collected_at": base_now, "pools": {
                "gpt-pi": dict(distinct_pi, extra_reset_at=None),
                "gpt-omp": dict(distinct_pi, pool="gpt-omp"),
            }}, now=base_now)
        tests.append((f"audit shared dedup/evaluation use supplied time despite wall offset {wall_now - base_now:g}s",
                      all(p["extra_reset_at"] == base_now + 3600 for p in timed_shared.values())
                      and all(p["announced_reset"] and p["extra_reset_at"] == base_now + 3600
                              for p in timed_ev["pools"].values())))

    for pk in ("api-less", "muse"):
        ann_only_reg = {"agents": {"ann-test": {"pool": pk}}}
        ann_only_ov = {pk: {"extra_reset_at": base_now + 12 * 3600, "extra_reset_note": "notice"}}
        ann_only_ev = evaluate_all({"collected_at": base_now, "pools": {}},
                                   overrides=ann_only_ov, reg_data=ann_only_reg, now=base_now)
        ann_only = ann_only_ev["pools"][pk]
        tests.append((f"audit announcement-only registered {pk} preserves EXPIRING_SURPLUS through synthesis",
                      ann_only["state"] == "EXPIRING_SURPLUS" and ann_only["announced_reset"]
                      and not ann_only["expiring_credit"] and ann_only["telemetry_unknown"]
                      and "announced reset" in ann_only["reason"]
                      and rank_agents(ann_only_ev)[0]["breakdown"]["urgency_bonus"] > 0
                      and _display_rows(ann_only_ev)[0][0]["announced_reset"]))
        cooled_ann_only = evaluate_all({"collected_at": base_now, "pools": {}},
                                      overrides=ann_only_ov, reg_data=ann_only_reg, now=base_now,
                                      raw_overrides={pk: {"cooldown_until": base_now + 60}})["pools"][pk]
        tests.append((f"audit synthesized {pk} cooldown still takes precedence over announcement",
                      cooled_ann_only["state"] == "COOLDOWN" and not cooled_ann_only["announced_reset"]))
    for state, scope, guarded in (("CONSERVE", "5h", False), ("NORMAL", None, True)):
        classified_ann = {"api-less": {
            "state": state, "reason": "announced reset held by throttle", "conserve_scope": scope,
            "burst_guarded": guarded, "extra_reset_at": base_now + 3600,
        }}
        _synthesize_registered_pools(classified_ann, {}, {"agents": {"test": {"pool": "api-less"}}},
                                    {}, {}, None, base_now)
        tests.append((f"audit synthesis preserves {state} with burst_guarded={guarded}",
                      classified_ann["api-less"]["state"] == state
                      and classified_ann["api-less"]["conserve_scope"] == scope
                      and classified_ann["api-less"]["burst_guarded"] is guarded
                      and classified_ann["api-less"]["reason"] == "announced reset held by throttle"))

    urgency_reg = {"agents": {"reset-test": {"pool": "muse", "burn_weight": 1.0}}}
    for hours in (1.0, 12.0, 36.0, 72.0):
        negative_week = _pacing_rec("muse", 38.0)
        ann_urgency_ev = evaluate_all({"collected_at": base_now, "pools": {"muse": dict(
            negative_week, extra_reset_at=base_now + hours * 3600)}}, reg_data=urgency_reg, now=base_now)
        credit_urgency_ev = evaluate_all({"collected_at": base_now, "pools": {"muse": dict(
            negative_week, reset_credits_count=1, reset_credits_soonest=base_now + hours * 3600)}},
            reg_data=urgency_reg, now=base_now)
        ann_rank = rank_agents(ann_urgency_ev)[0]
        credit_rank = rank_agents(credit_urgency_ev)[0]
        tests.append((f"audit announced {hours:g}h deadline ranks like credit despite negative weekly surplus",
                      ann_urgency_ev["pools"]["muse"]["net_surplus_pct"] < 0
                      and ann_urgency_ev["pools"]["muse"]["announced_reset"]
                      and not ann_urgency_ev["pools"]["muse"]["expiring_credit"]
                      and credit_urgency_ev["pools"]["muse"]["expiring_credit"]
                      and not credit_urgency_ev["pools"]["muse"]["announced_reset"]
                      and ann_rank["score"] == credit_rank["score"]
                      and ann_rank["breakdown"] == credit_rank["breakdown"]
                      and ann_rank["breakdown"]["urgency_bonus"] == round(min(38.0 / max(hours, 6.0) * 10.0, 50.0), 2)))
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as audit_td, \
            patch.dict(os.environ, {"AGY_BUDGET_DIR": audit_td}):
        audit_ov_path = os.path.join(audit_td, "overrides.json")
        mutations = (
            ("set_extra_reset", lambda: set_extra_reset("muse", base_now + 3600, now=base_now)),
            ("clear_extra_reset", lambda: clear_extra_reset("muse", now=base_now)),
            ("set_override", lambda: set_override("muse", weekly_rem=42.0, now=base_now)),
        )
        tests.append(("audit strict override writer permits a genuinely missing file",
                      _load_raw_overrides_for_write(audit_td) == {}))
        for bad_json in (b'{"muse":{"cooldown_until":9999999999,', b'[]', b'null', b'\xff'):
            for name, mutate in mutations:
                with open(audit_ov_path, "wb") as f:
                    f.write(bad_json)
                rejected = False
                try:
                    mutate()
                except ValueError:
                    rejected = True
                with open(audit_ov_path, "rb") as f:
                    untouched = f.read() == bad_json
                tests.append((f"audit {name} fails closed on corrupt/root-invalid overrides {bad_json!r}",
                              rejected and untouched and load_overrides(now=base_now) == {}))
        valid_overrides = {"muse": {"cooldown_until": base_now + 600, "weekly_rem_pct": 31.0}}
        _atomic_write_json(audit_ov_path, valid_overrides)
        for name, mutate in mutations:
            read_error = PermissionError("synthetic read failure")
            caught_error = None
            with patch("builtins.open", side_effect=read_error):
                try:
                    mutate()
                except OSError as exc:
                    caught_error = exc
            tests.append((f"audit {name} propagates override read OSError without wiping state",
                          caught_error is read_error and _load_raw_overrides(audit_td) == valid_overrides))
        huge_at = 10 ** 400
        oversized = dict(valid_overrides["muse"], extra_reset_at=huge_at, extra_reset_note="invalid")
        _atomic_write_json(audit_ov_path, {"muse": oversized})
        oversized_cp = classify_pool(dict(announced_rec, extra_reset_at=huge_at), now=base_now)
        tests.append(("audit oversized persisted timestamp prunes cleanly in display and classifier",
                      not _finite_num(huge_at) and load_overrides(now=base_now) == valid_overrides
                      and oversized_cp["extra_reset_at"] is None and oversized_cp["extra_reset_note"] == ""
                      and not oversized_cp["announced_reset"]))
        set_override("other", weekly_rem=42.0, now=base_now)
        tests.append(("audit writer prunes oversized announcement without dropping manual quotas/cooldown",
                      _load_raw_overrides(audit_td) == dict(valid_overrides, other={"weekly_rem_pct": 42.0})))
        rejected = False
        try:
            set_extra_reset("muse", huge_at, now=base_now)
        except ValueError:
            rejected = True
        tests.append(("audit oversized timestamp setter rejects with ValueError and preserves overrides",
                      rejected and _load_raw_overrides(audit_td) == dict(valid_overrides, other={"weekly_rem_pct": 42.0})))

    scope_snap = {"collected_at": base_now, "pools": {
        "gpt-pi": _pacing_rec("gpt-pi", 20.0, wk_hrs=100.0, h5=15.0),
        "gpt-omp": _pacing_rec("gpt-omp", 100.0, wk_hrs=110.0, h5=99.0),
    }}
    ev_scope_fam = evaluate_all(scope_snap, now=base_now)
    pi_downgraded = ev_scope_fam["pools"]["gpt-pi"]
    card_5h = render_budget_card(evaluate_all({"collected_at": base_now, "pools": {
        "muse": _pacing_rec("muse", 80.0, wk_hrs=100.0, h5=15.0)}}, now=base_now))
    card_wk = render_budget_card(evaluate_all({"collected_at": base_now, "pools": {
        "muse": _pacing_rec("muse", 20.0, wk_hrs=100.0, h5=80.0)}}, now=base_now))
    card_both = render_budget_card(evaluate_all({"collected_at": base_now, "pools": {
        "muse": _pacing_rec("muse", 20.0, wk_hrs=100.0, h5=15.0)}}, now=base_now))
    tests.append((
        "family redundancy downgrades conserve_scope both -> 5h and CLI renders scope-specific throttle tags",
        pi_downgraded["state"] == "CONSERVE" and pi_downgraded.get("conserve_scope") == "5h"
        and pi_downgraded.get("family_redundancy_n") == 2 and pi_downgraded["reason"] == CONSERVE_REASON_5H
        and ev_scope_fam["pools"]["gpt-omp"]["state"] == "NORMAL"
        and "[5h throttle]" in card_5h and "[wk conserve]" in card_wk and "[5h+wk]" in card_both,
    ))

    expired_both = dict(expired_week, window_5h_resets_at=base_now - 1, window_5h_rem_pct=0)
    overridden = apply_overrides({"kimi": expired_both}, {"kimi": {"weekly_rem_pct": 1, "window_5h_rem_pct": 1}}, now=base_now)
    c_override = classify_pool(overridden["kimi"], now=base_now)
    tests.append(("manual quotas after expiry clear old resets and affect classification immediately",
                  overridden["kimi"]["weekly_resets_at"] is None and overridden["kimi"]["window_5h_resets_at"] is None
                  and not c_override["weekly_expired"] and not c_override["window_5h_expired"]
                  and c_override["state"] == "COOLDOWN" and expired_both["weekly_resets_at"] == base_now))
    explicit_reset = base_now + 3600
    explicit_override = apply_overrides({"kimi": expired_both}, {"kimi": {
        "weekly_rem_pct": 80, "weekly_resets_at": explicit_reset, "window_5h_rem_pct": 80}}, now=base_now)
    future_override = apply_overrides({"kimi": dict(expired_both, weekly_resets_at=explicit_reset)},
                                      {"kimi": {"weekly_rem_pct": 80}}, now=base_now)
    tests.append(("manual weekly overrides preserve explicit or existing future reset timestamps",
                  explicit_override["kimi"]["weekly_resets_at"] == explicit_reset
                  and future_override["kimi"]["weekly_resets_at"] == explicit_reset))
    tests.append(("evaluate_all passes its clock to expiry-aware manual overrides",
                  evaluate_all({"collected_at": base_now, "pools": {"kimi": expired_both}},
                               overrides={"kimi": {"window_5h_rem_pct": 10}}, now=base_now)["pools"]["kimi"]["state"] == "CONSERVE"))

    # 6. Model ranking obeys EXPIRING_SURPLUS > NORMAL, burn_weight tie-break, and /gate only hard block
    reg_mod = _load_sibling_module("agent-registry.py", "agy_reg_test")
    reg_data = reg_mod.load_registry(os.path.join(PLUGIN_ROOT, "defaults", "agents.example.json")) if reg_mod else {"agents": {}, "roster_order": []}
    snap = {"version": 1, "collected_at": base_now - 120, "pools": all_pools, "errors": {}}
    ev_open = evaluate_all(snap, reg_data=reg_data, gate_pool=None, now=base_now)
    ranked_open = rank_agents(ev_open, ["spark", "k3", "k3.1", "sol", "astra", "opus"])
    ev_gated = evaluate_all(snap, reg_data=reg_data, gate_pool=("global", ["claude"], None), now=base_now)
    ranked_gated = rank_agents(ev_gated, ["k3", "sol", "sonnet", "opus"])
    tests.append((
        "ranking prefers EXPIRING_SURPLUS pools, orders lighter burn_weight within tier, and strictly obeys /gate only",
        ranked_open[0]["pool"] in ("kimi", "gpt-pi")
        and [r["agent_id"] for r in ranked_open if r["pool"] == "kimi"] == ["k3", "k3.1"]
        and [r["agent_id"] for r in ranked_gated] == ["sonnet", "opus"],
    ))
    _legacy_rule = _normalize_gate_rule(("session", ["CLAUDE"], 123))
    _exclude_rule = _normalize_gate_rule(("global", ["claude", "grok"], None, "exclude"))
    tests.append((
        "gate rule normalization accepts legacy 3-tuples, 4-tuples and dictionaries",
        _legacy_rule == {"scope": "session", "mode": "only", "agents": ["claude"], "expires_at": 123.0}
        and _exclude_rule == {"scope": "global", "mode": "exclude", "agents": ["claude", "grok"], "expires_at": None}
        and _normalize_gate_rule(dict(_exclude_rule, scope="session"))["scope"] == "session"
        and _pool_is_gated("gpt-pi", {"mode": "exclude", "agents": ["pi"]})
        and not _pool_is_gated("grok", {"mode": "exclude", "agents": ["pi"]}),
    ))
    ev_excluded = evaluate_all(snap, reg_data=reg_data, gate_pool=_exclude_rule, now=base_now)
    ranked_excluded = rank_agents(ev_excluded, ["k3", "sol", "sonnet", "opus"])
    tests.append((
        "exclude evaluation keeps legacy gate_pool None and gates/ranks only denied pools",
        ev_excluded["gate_pool"] is None and ev_excluded["gate_rule"] == _exclude_rule
        and ev_excluded["pools"]["claude"]["gated"] is True
        and ev_excluded["pools"]["grok"]["gated"] is True
        and ev_excluded["pools"]["kimi"]["gated"] is False
        and {row["agent_id"] for row in ranked_excluded} == {"k3", "sol"},
    ))

    agy_registry = {"agents": {aid: {"pool": pool} for aid, pool in
                              (("carbon", "agy"), ("neon", "agy"), ("agy-opus", "agy-3p"), ("agy-sonnet", "agy-3p"))},
                    "roster_order": ["carbon", "neon", "agy-opus", "agy-sonnet"]}
    agy_display_ev = evaluate_all({"collected_at": base_now, "pools": dual_agy}, reg_data=agy_registry, now=base_now)
    agy_rows = {row["pool"]: row for row in _display_rows(agy_display_ev)[0]}
    agy_card = render_budget_card(agy_display_ev)
    tests.append(("agy Google and 3p rows suggest registered agents rather than self",
                  agy_rows["agy"]["label"] == "agy google" and agy_rows["agy"]["agents"] == ["carbon", "neon"]
                  and not agy_rows["agy"]["is_hub"] and "carbon · neon" in agy_card and "(self)" not in agy_card
                  and agy_rows["agy-3p"]["label"] == "agy 3p" and "agy-opus · agy-sonnet" in agy_card
                  and next(row for row in _display_rows(evaluate_all({"pools": dual_agy}, now=base_now))[0]
                           if row["pool"] == "agy")["label"] == "agy hub"))
    tests.append(("explicit focus filters both agy pools independently, including suggested-agent ranking",
                  all(_pool_is_gated(pool, ("global", ["claude"], None)) for pool in dual_agy)
                  and all(not _pool_is_gated(pool, ("global", [pool], None)) for pool in dual_agy)
                  and all([row["agent_id"] for row in rank_agents(evaluate_all(
                      {"collected_at": base_now, "pools": dual_agy}, reg_data=agy_registry,
                      gate_pool=("global", [pool], None), now=base_now))] == expected
                          for pool, expected in (("agy", ["carbon", "neon"]), ("agy-3p", ["agy-opus", "agy-sonnet"])))))

    for conserve in (False, True):
        scoring = describe_scoring_model(conserve)
        tests.append((f'scoring description explains Phase 1 and hub_conserve={conserve}',
                      scoring['mode'] == 'phase1_quota_heuristic' and scoring['hub_conserve'] is conserve
                      and scoring['title'] == 'Quota Urgency − Burn Weight (Phase 1)'
                      and 'Phase 2' in scoring['summary'] and len(scoring['rules']) == 3
                      and scoring['rules'][1].endswith(('2' if conserve else '5') + ' × bw')))
        for state, pool_info, base, urgency_bonus, rem_bonus, multiplier, expected_score, expr in (
            ('EXPIRING_SURPLUS', {'net_surplus_pct': 24, 'weekly_hours_left': 12},
             100.0, 20.0, 0.0, 2.0, 117.5, '100 + 20.0 urg − 2.5 bw = 117.5'),
            ('EXPIRING_SURPLUS', {'net_surplus_pct': 100, 'weekly_hours_left': 1},
             100.0, 50.0, 0.0, 2.0, 147.5, '100 + 50.0 urg − 2.5 bw = 147.5'),
            ('NORMAL', {'weekly_rem_pct': 80}, 40.0, 0.0, 4.0, 2.0 if conserve else 5.0,
             41.5 if conserve else 37.75,
             '40 + 4.0 rem − 2.5 bw = 41.5' if conserve else '40 + 4.0 rem − 6.2 bw = 37.8'),
            ('CONSERVE', {}, 5.0, 0.0, 0.0, 3.0, 1.25, '5 − 3.8 bw = 1.2'),
        ):
            fixture_ev = {'reg_data': {'agents': {'test': {'pool': 'test', 'burn_weight': 1.25}}},
                          'pools': {'test': dict(pool_info, state=state)}, 'gate_pool': None,
                          'hub_conserve': conserve}
            candidate = rank_agents(fixture_ev)[0]
            breakdown = candidate['breakdown']
            tests.append((f'{state} breakdown matches unchanged score {expected_score}, hub_conserve={conserve}',
                          candidate['score'] == expected_score
                          and breakdown == {'base': base, 'urgency_bonus': urgency_bonus,
                                            'rem_bonus': rem_bonus, 'burn_penalty': -1.25 * multiplier,
                                            'bw_mult': multiplier, 'formula_expr': expr}
                          and math.isclose(sum(breakdown[k] for k in ('base', 'urgency_bonus', 'rem_bonus', 'burn_penalty')),
                                           candidate['score'], abs_tol=0.01)))

    ev_guarded = evaluate_all(snap, overrides={"kimi": {"window_5h_rem_pct": 42.0}}, reg_data=reg_data, now=base_now)
    display_rows, _, _ = _display_rows(ev_guarded)
    kimi_row = next(r for r in display_rows if r["pool"] == "kimi")
    tests.append((
        "display rows expose 5h hours left and boolean burst guard metadata",
        bool(display_rows)
        and all("window_5h_hours_left" in r and isinstance(r.get("burst_guarded"), bool)
                and isinstance(r.get("weekly_expired"), bool) and isinstance(r.get("window_5h_expired"), bool)
                for r in display_rows)
        and kimi_row["burst_guarded"] is True
        and kimi_row["window_5h_hours_left"] is None,
    ))

    # 7. Card layout (74-col box, deduped gpt pi=omp, gated tail, stale guard) & 1-line brief
    card_md = render_budget_card(ev_open, markdown=True)
    card_gated = render_budget_card(ev_gated, markdown=True)
    ev_stale = evaluate_all(dict(snap, collected_at=base_now - 2400), reg_data=reg_data, now=base_now)
    card_stale = render_budget_card(ev_stale, markdown=True)
    brief = render_budget_brief(ev_open)
    ev_exclude_render = evaluate_all(
        snap, reg_data=reg_data,
        gate_pool={"scope": "global", "mode": "exclude", "agents": ["pi", "grok"], "expires_at": None},
        now=base_now,
    )
    card_exclude = render_budget_card(ev_exclude_render, markdown=True)
    brief_exclude = render_budget_brief(ev_exclude_render)
    tests.append((
        "exclude card and brief display the deny list while legacy gate_pool stays absent",
        "exclude: pi,grok" in card_exclude and "exclude:pi,grok" in brief_exclude
        and "only: pi,grok" not in card_exclude and ev_exclude_render["gate_pool"] is None,
    ))
    tests.append((
        "card renders deduped gpt pi=omp, +1↺ credits, gated notice, stale guard, and 1-line brief",
        "gpt pi=omp" in card_md and "+1↺" in card_md and "Burn first:" in card_md
        and "reset-soon but gated" in card_gated and "only: claude" in card_gated
        and "⚠ stale" in card_stale and "Burn first:" not in card_stale
        and "\n" not in brief and brief.startswith("[budget 2m]") and "▲kimi" in brief and "⊘grok" in brief,
    ))

    # Brief ordering is economic, not a regrouping by opportunity or guard labels.
    brief_specs = [
        ("cheap", 0.50, 7.0, 90.0, 70.0, "NORMAL"),
        ("bucket-first", 1.001, 1.0, 80.0, 70.0, "NORMAL"),
        ("hours-first", 1.002, 2.0, 60.0, 70.0, "NORMAL"),
        ("more-quota", 1.003, 2.0, 70.0, 90.0, "NORMAL"),
        ("tie-a", 1.004, 2.0, 70.0, 80.0, "NORMAL"),
        ("tie-z", 1.001, 2.0, 70.0, 80.0, "NORMAL"),
        ("unknown", 1.0, 3.5, None, 80.0, "NORMAL"),
        ("guarded", 1.49, 7.0, 44.0, 64.0, "NORMAL"),
        ("conserving", 2.6, 7.0, 44.0, 64.0, "CONSERVE"),
        ("unavailable", 0.1, 0.0, 12.0, 50.0, "NORMAL"),
        ("cooled", 0.2, 0.0, 12.0, 1.0, "COOLDOWN"),
    ]
    brief_pools = {}
    for pk, lam, bucket, hours, rem, state in reversed(brief_specs):
        brief_pools[pk] = {
            "pool_lambda": lam, "reset_bucket": bucket, "weekly_hours_left": hours,
            "weekly_eff_rem_pct": rem, "weekly_rem_pct": 100.0, "state": state,
            "window_5h_eff_rem_pct": 34.0 if pk == "guarded" else 90.0,
            "weekly_opportunity": "EXPIRING_SURPLUS" if pk in ("guarded", "conserving") else "NORMAL",
            "five_hour_guard": "BURST_GUARDED" if pk == "guarded" else "CLEAR",
            "allowance_unavailable": pk == "unavailable",
        }
    brief_ev = dict(ev_open, pools=brief_pools, gate_rule=None, gate_pool=None)
    before_brief = json.dumps(brief_ev, sort_keys=True)
    ordered_brief = render_budget_brief(brief_ev)
    brief_positions = [ordered_brief.index(pk) for pk, *_ in brief_specs]
    tests.append(("brief sorts by rounded lambda, reset bucket, hours, effective quota and pool id; unavailable last",
                  brief_positions == sorted(brief_positions)))
    tests.append(("brief independently shows expiring weekly opportunity under burst and conservation guards",
                  "▲guarded 64%↻" in ordered_brief and "EXPIRING/BURST_GUARDED" in ordered_brief
                  and "▲conserving 64%↻" in ordered_brief and "EXPIRING/CONSERVE" in ordered_brief
                  and "5h=34%" in ordered_brief))
    tests.append(("brief exposes unknown reset and cooldown without mutating machine-readable evaluation",
                  "RESET_UNKNOWN" in ordered_brief and "⊘cooled" in ordered_brief
                  and "COOLDOWN" in ordered_brief and "UNAVAILABLE" in ordered_brief
                  and "\n" not in ordered_brief and json.dumps(brief_ev, sort_keys=True) == before_brief))

    ev_expired = evaluate_all({"collected_at": base_now - 30, "pools": {"kimi": expired_week}}, now=base_now)
    expired_rows, _, _ = _display_rows(ev_expired)
    tests.append((
        "card and rows explicitly mark an elapsed weekly window as reset, not zero seconds",
        expired_rows[0]["weekly_expired"] is True and expired_rows[0]["window_5h_expired"] is False
        and "↻reset" in render_budget_card(ev_expired) and "↻0s" not in render_budget_card(ev_expired),
    ))

    # 8. Passive ledger record + reactive cooldown + manual set/clear + snapshot TTL reuse
    with tempfile.TemporaryDirectory() as td:
        old_env = os.environ.get("AGY_BUDGET_DIR")
        os.environ["AGY_BUDGET_DIR"] = td
        try:
            _atomic_write_json(_snapshot_path(), snap)
            with patch.dict(globals(), collect_live_snapshot=lambda **kw: (_ for _ in ()).throw(AssertionError("live collector called"))):
                reused = get_snapshot(refresh=False, ttl_sec=300.0, now=base_now)
            crossed = {"collected_at": base_now - 30, "pools": {"kimi": dict(expired_week, weekly_resets_at=base_now - 10)}}
            _atomic_write_json(_snapshot_path(), crossed)
            with patch.dict(globals(), collect_live_snapshot=lambda **kw: dict(crossed, collected_at=kw["now"])):
                refreshed = get_snapshot(now=base_now)
            with patch.dict(globals(), collect_live_snapshot=lambda **kw: (_ for _ in ()).throw(AssertionError("reset refresh loop"))):
                after_reset = get_snapshot(now=base_now + 1)
            tests.append(("get_snapshot refreshes reset-crossed cache once, then reuses old-reset result",
                          refreshed["collected_at"] == base_now and after_reset == refreshed))
            record_dispatch(
                agent_id="k3", pool="kimi", adapter="pi", model="kimi-coding/k3",
                thinking="xhigh", preset="quick", mode="read-only", duration_s=9.2,
                exit_code=75, quota_hit=True, now=base_now,
            )
            ovs_after = load_overrides(now=base_now + 60)
            ev_cd = evaluate_all(snap, overrides=ovs_after, reg_data=reg_data, now=base_now + 60)
            set_override("claude", weekly_rem=12.0, reset_hours=96.0, now=base_now)
            ovs_man = load_overrides(now=base_now)
            set_override("claude", clear=True, now=base_now)
            ledger_lines = open(_ledger_path(), "r", encoding="utf-8").read().splitlines()
            tests.append((
                "snapshot TTL cache, ledger append, reactive cooldown, and manual override set/clear work",
                reused["collected_at"] == snap["collected_at"]
                and len(ledger_lines) == 1 and json.loads(ledger_lines[0])["quota_hit"] is True
                and ev_cd["pools"]["kimi"]["state"] == "COOLDOWN"
                and ovs_man["claude"]["weekly_rem_pct"] == 12.0
                and "claude" not in load_overrides(now=base_now),
            ))
        finally:
            if old_env is None:
                os.environ.pop("AGY_BUDGET_DIR", None)
            else:
                os.environ["AGY_BUDGET_DIR"] = old_env

    # Historical quota/error frames must fall back to the dispatched model without
    # rewriting the ledger or contaminating scorecards / Run Detail.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH') or '/tmp') as td, \
         patch.dict(os.environ, {'AGY_BUDGET_DIR': td}), patch('time.time', return_value=base_now):
        synthetic_catalog = _load_json_safe(os.path.join(PLUGIN_ROOT, 'defaults', 'prices.json'), {})
        synthetic_usage = dict(in_uncached=1000, in_total=1000, cache_read=0, cache_write=0,
                               out=50, reasoning=0, coverage='full')
        for idx, placeholder in enumerate(('<synthetic>', ' <SyNtHeTiC> ', '<unknown>')):
            _append_event('ledger.jsonl', dict(version=2, ev='end', run_id=f'r_synthetic_{idx}',
                ts=base_now - 1, agent_id='opus', adapter='claude', pool='claude', model='opus',
                model_resolved=placeholder, thinking='high', turns=1, duration_s=1,
                exit_class='quota', exit_code=1, cost_usd=2.30, usage=synthetic_usage))
        with open(_ledger_path(), 'rb') as stream:
            original_ledger = stream.read()
        expected_cost = price_usage(synthetic_usage, 'opus', 'claude', prices=synthetic_catalog)[0]
        price_spy = Mock(wraps=price_usage)
        with patch.dict(globals(), load_prices=lambda: synthetic_catalog, price_usage=price_spy):
            synthetic_rows = load_runs(limit=None, now=base_now)
        tests.append(('historical synthetic model_resolved clears before pricing the dispatched opus model',
                      len(synthetic_rows) == 3 and price_spy.call_count == 3
                      and all(call.args[1] == 'opus' for call in price_spy.call_args_list)
                      and all(row['model'] == 'opus' and row.get('model_resolved') == ''
                              and math.isclose(row['cost_api_eq'], expected_cost) for row in synthetic_rows)))
        with patch.dict(globals(), load_prices=lambda: synthetic_catalog):
            synthetic_stats = aggregate_usage({'pools': {}}, now=base_now, reg_data={})['agent_stats']
            synthetic_detail = load_run_detail('r_synthetic_0')
        tests.append(('agent scorecard models never include synthetic quota/error placeholders',
                      len(synthetic_stats) == 1 and synthetic_stats[0]['models'] == ['opus']
                      and synthetic_stats[0]['runs'] == 3))
        tests.append(('Run Detail exposes dispatched opus, never synthetic model_resolved',
                      synthetic_detail['run']['model'] == 'opus'
                      and synthetic_detail['run'].get('model_resolved') == ''
                      and '<synthetic>' not in json.dumps(synthetic_detail)))
        trace_path = _run_artifact('r_synthetic_0', 'trace.jsonl')
        os.makedirs(os.path.dirname(trace_path), exist_ok=True)
        with open(trace_path, 'w', encoding='utf-8') as stream:
            stream.write(json.dumps({'ev': 'turn', 'idx': 1, 'model': '<synthetic>',
                                     'usage': dict(synthetic_usage, cache_read=0)}) + '\n')
        with open(trace_path, 'rb') as stream:
            original_trace = stream.read()
        detail_price_spy = Mock(wraps=price_usage)
        with patch.dict(globals(), load_prices=lambda: synthetic_catalog, price_usage=detail_price_spy):
            trace_detail = load_run_detail('r_synthetic_0')
        miss_calls = [call for call in detail_price_spy.call_args_list
                      if isinstance(call.args[0], dict) and call.args[0].get('out') == 0]
        tests.append(('Run Detail trace fixture sanitizes synthetic turn model for display and miss-cost pricing',
                      trace_detail['turns'][0]['model'] == 'opus'
                      and '<synthetic>' not in json.dumps(trace_detail)
                      and len(miss_calls) == 2 and all(call.args[1] == 'opus' for call in miss_calls)
                      and trace_detail['miss_diagnosis'][0]['miss_usd'] is not None))
        with open(trace_path, 'rb') as stream:
            tests.append(('Run Detail synthetic turn cleanup leaves trace.jsonl bytes unchanged',
                          stream.read() == original_trace))
        with open(_ledger_path(), 'rb') as stream:
            tests.append(('historical model cleanup is read-only and leaves ledger bytes intact',
                          stream.read() == original_ledger))
        invalid_cases = [
            ('space-resolved', '   ', 'opus', 'opus'),
            ('bool-resolved', True, 'opus', 'opus'),
            ('int-resolved', 7, 'opus', 'opus'),
            ('dict-resolved', {}, 'opus', 'opus'),
            ('synthetic-primary', '', '<synthetic>', ''),
            ('space-primary', '', '   ', ''),
            ('bool-primary', '', True, ''),
            ('int-primary', '', 7, ''),
            ('dict-primary', '', {}, ''),
        ]
        for name, resolved, primary, _ in invalid_cases:
            _append_event('ledger.jsonl', dict(version=2, ev='end', run_id='r_bad_model_' + name,
                ts=base_now - 1, agent_id='opus', adapter='claude', pool='claude', model=primary,
                model_resolved=resolved, turns=1, duration_s=1, exit_class='quota', exit_code=1,
                cost_usd=2.30, usage=synthetic_usage))
        invalid_price_spy = Mock(wraps=price_usage)
        with patch.dict(globals(), load_prices=lambda: synthetic_catalog, price_usage=invalid_price_spy):
            invalid_rows = load_runs(limit=None, now=base_now)
        invalid_by_id = {row['run_id'].removeprefix('r_bad_model_'): row for row in invalid_rows
                         if row['run_id'].startswith('r_bad_model_')}
        tests.append(('load_runs rejects whitespace/non-string/synthetic resolved and primary models before pricing',
                      len(invalid_by_id) == len(invalid_cases)
                      and all(invalid_by_id[name]['model'] == expected
                              and invalid_by_id[name]['model_resolved'] == ''
                              for name, _, _, expected in invalid_cases)
                      and invalid_price_spy.call_count == len(invalid_rows)
                      and all(call.args[1] in ('', 'opus') for call in invalid_price_spy.call_args_list)
                      and '<synthetic>' not in json.dumps(list(invalid_by_id.values()))))

    # Closed-loop transitions use real start/end appends in isolated stores.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as transition_root:
        def transition_case(name, *, exit_class='ok', quota_hit=False, correlation=None,
                            new_correlation=None, review_role='', new_metadata=None,
                            prev_metadata=None, rating='', subprocess_start=False,
                            end_age=80, review_end_age=40, prev_run_id='r_prev',
                            review_correlation=None, intervening=None, delegate_depth='0'):
            store = os.path.join(transition_root, name)
            cur = time.time() if subprocess_start else base_now
            corr = {'session_key': 'session-exact'} if correlation is None else correlation
            prev = dict(agent_id='agent-a', mode='write', role='project-coding', **corr)
            prev.update(prev_metadata or {})
            follow = dict(agent_id='agent-b', mode='write', role='project-coding',
                          **(corr if new_correlation is None else new_correlation))
            follow.update(new_metadata or {})
            with patch.dict(os.environ, {'AGY_BUDGET_DIR': store}):
                record_start(run_id=prev_run_id, now=cur - end_age - 20, **prev)
                record_dispatch(
                    run_id=prev_run_id, agent_id=prev['agent_id'], pool='', adapter='generic', model='',
                    thinking='', preset='', mode=prev['mode'], role=prev['role'],
                    duration_s=20, exit_code=0 if exit_class in ('ok', 'ok_extended') else 1,
                    exit_class=exit_class, quota_hit=quota_hit, now=cur - end_age)
                if rating:
                    record_outcome(prev_run_id, 'unrated', source=rating, now=cur - 70)
                if review_role:
                    review = dict(corr if review_correlation is None else review_correlation,
                                  mode='read-only', role=review_role, agent_id='reviewer')
                    record_start(run_id='r_review', now=cur - review_end_age - 10, **review)
                    _append_event('ledger.jsonl', dict(ev='end', run_id='r_review',
                                  exit_class='ok', ts=cur - review_end_age))
                if intervening is not None:
                    latest = dict(corr, ev='end', run_id='r_latest', ts=cur - 10,
                                  mode='write', role='project-coding', agent_id='agent-a')
                    latest.update(intervening)
                    _append_event('ledger.jsonl', latest)
                if subprocess_start:
                    # A regression to nested flock must fail within 10s, not hang the suite.
                    command = [sys.executable, os.path.join(SCRIPT_DIR, 'agent-budget.py'),
                               'record-start', '--run-id', 'r_next']
                    for key, value in follow.items():
                        command.extend(['--' + ('agent' if key == 'agent_id' else key.replace('_', '-')), str(value)])
                    proc = subprocess.run(command, env=dict(os.environ, AGENT_DELEGATE_DEPTH=delegate_depth),
                                          capture_output=True, text=True, timeout=10)
                    result = proc.returncode == 0 and json.loads(proc.stdout)['ok']
                    read_now = time.time()
                else:
                    result = record_start(run_id='r_next', now=cur, **follow)['ok']
                    read_now = cur
                outcomes = load_outcomes()
                rows = load_runs(limit=None, now=read_now)
                source = outcomes.get(prev_run_id, {}).get('source', '')
                label = outcomes.get(prev_run_id, {}).get('label', 'unrated')
                return result, label if source == 'orchestrator' else '', source, rows

        for exit_class in ('timeout_stalled', 'timeout_working', 'cancelled', 'canceled', 'killed', 'lost', 'error'):
            result, label, source, rows = transition_case('takeover_' + exit_class, exit_class=exit_class)
            stats = fleet_metrics.aggregate_efficiency(rows, ('agent_id',))
            prior = next(r for r in rows if r['run_id'] == 'r_prev')
            catalog = _get_fleet_capability().build_capability_catalog(rows)
            tests.append(('operational takeover logs without quality leakage for ' + exit_class,
                          result and label == 'takeover' and source == 'orchestrator'
                          and prior['outcome_source'] == 'orchestrator'
                          and prior['outcome_evidence_kind'] == 'operational_takeover'
                          and not fleet_metrics.is_quality_eligible(prior)
                          and sum(s['trusted_rated_count'] for s in stats) == 0
                          and all(sl['axes']['quality']['n'] == 0
                                  and all(step['q'] is None for step in sl['replay_steps'])
                                  for sl in catalog['slices'].values())))
        for name, kwargs in (
            ('quota_class', {'exit_class': 'quota'}),
            ('quota_flag', {'exit_class': 'timeout_stalled', 'quota_hit': True}),
            ('same_agent', {'exit_class': 'cancelled', 'new_metadata': {'agent_id': 'agent-a'}}),
            ('unrelated_session', {'exit_class': 'cancelled', 'new_correlation': {'session_key': 'other'}}),
            ('blank_keys', {'exit_class': 'cancelled', 'correlation': {'session_key': '', 'loop_key': '', 'parent_conv_id': ''}}),
            ('synthetic_run_task', {'exit_class': 'cancelled',
                                    'correlation': {'parent_conv_id': 'parent', 'task_id': 'r_prev'},
                                    'new_correlation': {'parent_conv_id': 'parent', 'task_id': 'r_next'}}),
            ('synthetic_shared_task', {'exit_class': 'cancelled',
                                       'correlation': {'parent_conv_id': 'parent', 'task_id': 'r_synthetic'}}),
            ('task_equals_run', {'exit_class': 'cancelled', 'prev_run_id': 'explicit',
                                 'correlation': {'parent_conv_id': 'parent', 'task_id': 'explicit'}}),
            ('different_parent', {'exit_class': 'cancelled',
                                  'correlation': {'parent_conv_id': 'parent', 'task_id': 'T42'},
                                  'new_correlation': {'parent_conv_id': 'other', 'task_id': 'T42'}}),
            ('parent_only', {'exit_class': 'cancelled', 'correlation': {'parent_conv_id': 'parent'}}),
            ('outside_window', {'exit_class': 'cancelled', 'end_age': 7201}),
            ('normal_continuation', {}),
            ('disabled_auto_grade', {'new_metadata': {'allow_auto_grade': False, 'specialty': 'audit-fix'}}),
            ('same_agent_continuation', {'new_metadata': {'agent_id': 'agent-a'}}),
            ('review_before_write_end', {'review_role': 'review', 'review_end_age': 90}),
            ('review_at_write_end', {'review_role': 'review', 'review_end_age': 80}),
            ('review_at_new_start', {'review_role': 'review', 'review_end_age': 0}),
            ('unrelated_review', {'review_role': 'review', 'review_correlation': {'session_key': 'other'}}),
            ('non_write_predecessor', {'prev_metadata': {'mode': 'read-only'}, 'new_metadata': {'specialty': 'audit-fix'}}),
            ('advisor_predecessor', {'exit_class': 'cancelled', 'prev_metadata': {'role': 'advisor'}}),
            ('quota_success_rework', {'quota_hit': True, 'new_metadata': {'specialty': 'audit-fix'}}),
            ('newer_success_blocks_old_takeover', {'exit_class': 'cancelled', 'intervening': {'exit_class': 'ok'}}),
            ('newer_failure_blocks_old_rework', {'new_metadata': {'agent_id': 'agent-a', 'specialty': 'audit-fix'},
                                                'intervening': {'exit_class': 'cancelled'}}),
        ):
            tests.append(('no automatic grade for ' + name, transition_case(name, **kwargs)[1] == ''))
        for key in ('session_key', 'loop_key'):
            tests.append(('exact ' + key + ' alone correlates takeover', transition_case(
                'correlate_' + key, exit_class='cancelled', correlation={key: 'exact'})[1] == 'takeover'))
        tests.append(('explicit parent+task correlates takeover', transition_case(
            'explicit_task', exit_class='cancelled', correlation={'parent_conv_id': 'parent', 'task_id': 'T42'})[1] == 'takeover'))
        for prev_source, new_source in (('derived', 'explicit'), ('explicit', 'derived'), ('derived', 'derived')):
            for exit_class in ('cancelled', 'ok'):
                result = transition_case(
                    'derived_' + prev_source + new_source + exit_class, exit_class=exit_class,
                    correlation={'parent_conv_id': 'parent', 'task_id': 'same-basename', 'session_key': '/one/shared'},
                    new_correlation={'parent_conv_id': 'parent', 'task_id': 'same-basename', 'session_key': '/two/shared'},
                    prev_metadata={'task_id_source': prev_source},
                    new_metadata={'task_id_source': new_source, 'specialty': 'audit-fix'})
                tests.append((f'derived parent/task never correlates {prev_source}/{new_source} {exit_class}', result[1] == ''))
        for key in ('session_key', 'loop_key'):
            result = transition_case('derived_with_' + key, exit_class='cancelled',
                                     correlation={key: 'exact', 'task_id_source': 'derived'})
            tests.append(('derived task still permits exact ' + key + ' correlation', result[1] == 'takeover'))
        for exit_class in ('cancelled', 'ok'):
            result = transition_case('child_start_' + exit_class, exit_class=exit_class,
                                     new_metadata={'specialty': 'audit-fix'}, subprocess_start=True, delegate_depth='1')
            tests.append(('child CLI start records without grading ' + exit_class,
                          result[0] and result[1] == '' and any(r['run_id'] == 'r_next' for r in result[3])))
        for name, kwargs in (
            ('review_then_fix', {'review_role': 'review'}),
            ('audit_then_fix', {'review_role': 'audit'}),
            ('audit_fix', {'new_metadata': {'specialty': 'audit-fix'}}),
            ('acknowledged_loop', {'new_metadata': {'ack_loop': 'review-pass'}}),
            ('extended_success', {'exit_class': 'ok_extended', 'new_metadata': {'specialty': 'audit-fix'}}),
            ('same_agent_fix', {'review_role': 'review', 'new_metadata': {'agent_id': 'agent-a'}}),
        ):
            result = transition_case(name, **kwargs)
            prior = next(r for r in result[3] if r['run_id'] == 'r_prev')
            catalog = _get_fleet_capability().build_capability_catalog(result[3])
            tests.append(('inferred orchestrator rework logs without quality leakage for ' + name,
                          result[1] == 'rework' and prior['outcome_evidence_kind'] == 'auto_rework'
                          and not fleet_metrics.is_quality_eligible(prior)
                          and sum(s['trusted_rated_count'] for s in fleet_metrics.aggregate_efficiency(result[3], ())) == 0
                          and all(sl['axes']['quality']['n'] == 0
                                  and all(step['q'] is None for step in sl['replay_steps'])
                                  for sl in catalog['slices'].values())))
        for role in ('review', 'audit', 'advisor', 'project-coding'):
            for exit_class in ('ok', 'cancelled'):
                tests.append((f'read-only/reverify {role} cannot grade {exit_class}', transition_case(
                    'readonly_' + role + exit_class, exit_class=exit_class, review_role='review',
                    new_metadata={'role': role, 'mode': 'read-only', 'specialty': 'audit-fix'})[1] == ''))
            if role != 'project-coding':
                tests.append(('non-writing role cannot grade: ' + role, transition_case(
                    'excluded_role_' + role, exit_class='cancelled', new_metadata={'role': role})[1] == ''))
        for source in ('user', 'inspector', 'orchestrator'):
            for exit_class in ('ok', 'cancelled'):
                result = transition_case('protected_' + source + exit_class, exit_class=exit_class,
                                         new_metadata={'specialty': 'audit-fix'}, rating=source)
                tests.append((f'preserve existing {source} outcome on {exit_class}',
                              result[2] == source and next(r for r in result[3] if r['run_id'] == 'r_prev')['outcome'] == 'unrated'))
        result = transition_case('subprocess_no_deadlock', exit_class='cancelled', subprocess_start=True)
        tests.append(('record_start subprocess grades without nested flock deadlock',
                      result[0] and result[1] == 'takeover'
                      and next(r for r in result[3] if r['run_id'] == 'r_prev')['outcome_evidence_kind'] == 'operational_takeover'
                      and sum(s['trusted_rated_count'] for s in fleet_metrics.aggregate_efficiency(result[3], ('agent_id',))) == 0))
        with patch.dict(os.environ, {'AGY_BUDGET_DIR': os.path.join(transition_root, 'missing')}):
            with _ledger_lock():
                _auto_grade_orchestrator_transitions_locked({'run_id': 'r_new', 'mode': 'write'}, base_now)
            tests.append(('absent transition ledger skips gracefully', not load_outcomes()))
        with patch.dict(os.environ, {'AGY_BUDGET_DIR': os.path.join(transition_root, 'unreadable')}):
            with _ledger_lock(), patch('builtins.open', side_effect=PermissionError('unreadable')):
                _auto_grade_orchestrator_transitions_locked({'run_id': 'r_new', 'mode': 'write'}, base_now)
            tests.append(('unreadable transition ledger skips gracefully', not load_outcomes()))
            with _ledger_lock(), patch.dict(globals(), _read_events=Mock(return_value=iter(()))):
                _auto_grade_orchestrator_transitions_locked({'run_id': 'r_new', 'mode': 'write'}, base_now)
                tests.append(('transition scan bounds ledger tail reads',
                              _read_events.call_args_list[0].kwargs == {'max_tail_bytes': 524288}))

    # Audit regressions: worker trust, marker confinement, and task provenance.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as hardening_root, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': os.path.join(hardening_root, 'budget'),
                                    'AGENT_DELEGATE_DEPTH': '0'}):
        for depth, expected in ((None, 0), ('', 0), ('0', 0), ('1', 1), ('2', 2), ('invalid', 0), ('-1', 0)):
            with patch.dict(os.environ):
                os.environ.pop('AGENT_DELEGATE_DEPTH', None)
                if depth is not None:
                    os.environ['AGENT_DELEGATE_DEPTH'] = depth
                tests.append((f'delegation depth safely normalizes {depth!r}', _delegate_depth() == expected))

        _append_event('ledger.jsonl', dict(ev='start', run_id='r_marker_seed', ts=base_now))
        record_outcome('r_marker_seed', 'clean', now=base_now)
        existing_marker = os.path.join(hardening_root, 'existing.started')
        with open(existing_marker, 'w', encoding='utf-8') as f:
            f.write('keep this file\n')
        budget_alias = os.path.join(hardening_root, 'budget-alias')
        os.symlink(_budget_dir(), budget_alias)
        dangling_marker = os.path.join(hardening_root, 'dangling.started')
        os.symlink(os.path.join(hardening_root, 'missing-target'), dangling_marker)
        protected_paths = [_ledger_path(), os.path.join(_budget_dir(), 'outcomes.jsonl'),
                           os.path.join(_budget_dir(), '.ledger.lock'), existing_marker]
        protected_bytes = {path: open(path, 'rb').read() for path in protected_paths}
        marker_targets = protected_paths + [os.path.join(_budget_dir(), 'new.started'),
                          os.path.join(_budget_dir(), 'nested', 'new.started'),
                          os.path.join(budget_alias, 'alias.started'), dangling_marker,
                          os.path.join(hardening_root, 'wrong-suffix')]
        for index, marker in enumerate(marker_targets):
            with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
                rc = main(['record-start', '--run-id', 'r_bad_marker_' + str(index), '--started-marker', marker])
            tests.append(('marker confinement rejects destination ' + os.path.relpath(marker, hardening_root),
                          rc == 2 and not out.getvalue() and bool(err.getvalue())
                          and all(open(path, 'rb').read() == data for path, data in protected_bytes.items())
                          and os.path.islink(dangling_marker)))

        for index, failure in enumerate((OSError('outcomes unavailable'), ValueError('invalid grade'))):
            marker = os.path.join(hardening_root, f'grading-error-{index}.started')
            rid = 'r_grading_error_' + str(index)
            with patch.dict(globals(), _auto_grade_orchestrator_transitions_locked=Mock(side_effect=failure)), \
                    redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
                rc = main(['record-start', '--run-id', rid, '--started-marker', marker])
            tests.append(('non-fatal grading error publishes marker: ' + type(failure).__name__,
                          rc == 0 and json.loads(out.getvalue())['ok']
                          and open(marker, encoding='utf-8').read() == rid + '\n'
                          and 'auto-grading warning' in err.getvalue()
                          and any(event.get('run_id') == rid for event in _read_events(_ledger_path()))
                          and not any(name.startswith('.started.') for name in os.listdir(hardening_root))))

        with patch.dict(os.environ, {'AGENT_DELEGATE_DEPTH': '1'}):
            for setting in (None, True, False):
                with patch.dict(globals(), _auto_grade_orchestrator_transitions_locked=Mock()) as _unused:
                    record_start(run_id='r_direct_grade_' + str(setting), allow_auto_grade=setting, now=base_now)
                    tests.append((f'direct Python auto-grade permission {setting!r} is independent of worker depth',
                                  _auto_grade_orchestrator_transitions_locked.call_count == (0 if setting is False else 1)))
            marker = os.path.join(hardening_root, 'child.started')
            with patch.dict(globals(), _auto_grade_orchestrator_transitions_locked=Mock()) as _unused, \
                    redirect_stdout(io.StringIO()) as out:
                rc = main(['record-start', '--run-id', 'r_child_marker', '--started-marker', marker])
                tests.append(('child CLI start skips grading and still publishes marker',
                              rc == 0 and json.loads(out.getvalue())['ok']
                              and open(marker, encoding='utf-8').read() == 'r_child_marker\n'
                              and _auto_grade_orchestrator_transitions_locked.call_count == 0))
            before = open(os.path.join(_budget_dir(), 'outcomes.jsonl'), 'rb').read()
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                try:
                    main(['record-outcome', '--run-id', 'r_child_marker', '--label', 'clean', '--user'])
                    rejected_user_flag = False
                except SystemExit as exc:
                    rejected_user_flag = exc.code == 2
            tests.append(('child CLI refuses unsupported --user without appending',
                          rejected_user_flag and open(os.path.join(_budget_dir(), 'outcomes.jsonl'), 'rb').read() == before))

        for index, (start_source, end_source) in enumerate((('derived', ''), ('explicit', 'derived'), ('', 'explicit'), ('', ''))):
            rid = 'r_task_provenance_' + str(index)
            with redirect_stdout(io.StringIO()):
                start_rc = main(['record-start', '--run-id', rid, '--task-id', 'basename', '--task-id-source', start_source])
                end_rc = main(['record', '--run-id', rid, '--agent', 'agent-a', '--pool', '', '--adapter', 'generic',
                               '--task-id', 'basename', '--task-id-source', end_source])
            events = [event for event in _read_events(_ledger_path()) if event.get('run_id') == rid]
            row = next(row for row in load_runs(limit=None) if row['run_id'] == rid)
            tests.append((f'CLI start/end persist non-empty task provenance {start_source!r}/{end_source!r}',
                          start_rc == end_rc == 0 and len(events) == 2
                          and events[0].get('task_id_source', '') == start_source
                          and events[1].get('task_id_source', '') == end_source
                          and row.get('task_id_source', '') == (end_source or start_source)
                          and all('task_id_source' not in event for event, source in zip(events, (start_source, end_source)) if not source)))
        for late_start in (False, True):
            rid = 'r_blank_end_source_' + str(late_start)
            end = dict(ev='end', run_id=rid, ts=base_now, exit_class='ok', task_id_source='')
            if late_start:
                _append_event('ledger.jsonl', end)
            record_start(run_id=rid, now=base_now - 10, task_id_source='derived')
            if not late_start:
                _append_event('ledger.jsonl', end)
            row = next(row for row in load_runs(limit=None, now=base_now) if row['run_id'] == rid)
            tests.append((f'load_runs preserves provenance across blank end, late_start={late_start}', row['task_id_source'] == 'derived'))

    # Round-1 audit P1 regressions: malformed buckets/totals/splits and safe ledger IO.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': td}):
        catalog = {'models': {'known': dict(input=1, output=1, cache_read=1, cache_write=1)}}
        usage = dict(in_uncached=10, cache_read=150, cache_write=0, in_total=160, out=2, coverage='full')
        for buckets in (None, [], {}, [None], {'bad': 7}, [dict(usage, model='unknown')]):
            tests.append(('audit P1 invalid or unpriceable model buckets return a pair: ' + repr(buckets),
                          _price_usage_by_model(buckets, 'known', 'agy', prices=catalog) == (None, None)))
        for pool in ('agy', 'agy-3p', 'claude'):
            for nested in (False, True):
                for bad in (dict(usage, invalid_counters=True), dict(usage, in_total=100),
                            dict(usage, in_uncached=None, in_total=100),
                            dict(usage, cache_read=0, cache_write=150, in_total=100)):
                    bucket = dict(model='known', pool=pool, cost_api_eq=999)
                    bucket.update({'usage': bad} if nested else bad)
                    tests.append((f'audit Round2 stored cost cannot revive invalid bucket {pool} nested={nested}: {bad}',
                                  _price_usage_by_model([bucket], 'known', pool, prices=catalog) == (None, None)))
        tests.append(('audit Round2 valid unknown model bucket still supports stored cost fallback',
                      _price_usage_by_model([dict(usage, model='unknown', cost_api_eq=1.25)],
                                            'known', 'agy', prices=catalog) == (1.25, None)))
        _append_event('ledger.jsonl', dict(ev='end', run_id='r_audit_unknown_bucket', ts=base_now,
                                          pool='agy', model='known', usage=usage,
                                          usage_by_model=[dict(usage, model='unknown')]))
        with patch.dict(os.environ, {'AGY_PRICES_FILE': os.path.join(td, 'audit-prices.json')}):
            _atomic_write_json(os.environ['AGY_PRICES_FILE'], catalog)
            row = load_runs(limit=None, now=base_now)[0]
        tests.append(('audit P1 load_runs safely unpacks unknown bucket with no stored cost',
                      row['run_id'] == 'r_audit_unknown_bucket'
                      and row['cost_api_eq'] is None and row['cost_cash'] is None))
        tests.append(('audit P1 empty daily split is not authoritative zero usage',
                      _validated_usage_by_day([]) is None))
        summary_path = os.path.join(td, 'empty-split-summary.json')
        _atomic_write_json(summary_path, dict(usage=usage, usage_by_day=[]))
        dispatch = record_dispatch(agent_id='audit', pool='agy', adapter='agy', model='gemini-4-neon',
                                   thinking='', preset='', mode='', duration_s=1, exit_code=0,
                                   run_id='r_audit_empty_split', summary_file=summary_path, now=base_now)
        tests.append(('audit P1 dispatch omits empty usage_by_day without discarding run usage',
                      'usage_by_day' not in dispatch and dispatch['usage'] == usage))
        for model in ('muse-wonder-1.0', 'muse-wonder-1.0-contributor'):
            prices = {'models': {model: catalog['models']['known']}}
            tests.append(('audit P1 explicit Muse input totals reject oversized cache: ' + model,
                          price_usage(dict(usage, in_total=100), model, 'muse', prices=prices) == (None, None)
                          and price_usage(usage, model, 'muse', prices=prices)[0] is not None
                          and price_usage(dict(usage, in_total=None), model, 'muse', prices=prices)[0] is not None))
        tests.append(('audit P1 explicit total validation includes cache writes and nullable cache buckets',
                      price_usage(dict(usage, cache_read=0, cache_write=150, in_total=100), 'known', '', prices=catalog) == (None, None)
                      and price_usage(dict(usage, cache_read=None, cache_write=None, in_total=10), 'known', '', prices=catalog)[0] is not None))
        target = os.path.join(td, 'ledger-target.jsonl')
        with open(target, 'w') as stream:
            stream.write('{"ev":"end","run_id":"r_symlink_target","ts":1}\n')
        os.unlink(_ledger_path())
        os.symlink(target, _ledger_path())
        tests.append(('audit P1 ledger symlink is rejected for full and bounded reads',
                      list(_read_events(_ledger_path())) == []
                      and list(_read_events(_ledger_path(), max_tail_bytes=4096)) == []
                      and load_runs(limit=None, now=base_now) == []))
        os.unlink(_ledger_path())
        os.mkfifo(_ledger_path(), 0o600)
        # A subprocess deadline makes a blocking-open regression fail, not hang the suite.
        code = ("import importlib.util,json; s=importlib.util.spec_from_file_location('audit_budget', "
                + repr(os.path.abspath(__file__)) + "); b=importlib.util.module_from_spec(s); s.loader.exec_module(b); "
                + "print(json.dumps([list(b._read_events(" + repr(_ledger_path()) + ",max_tail_bytes=n)) for n in (None,4096)]))")
        try:
            fifo_result = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True, timeout=5)
            fifo_safe = fifo_result.returncode == 0 and json.loads(fifo_result.stdout) == [[], []]
        except subprocess.TimeoutExpired:
            fifo_safe = False
        tests.append(('audit P1 FIFO ledger is rejected promptly without a writer', fifo_safe))
        os.unlink(_ledger_path())
        os.mkdir(_ledger_path())
        tests.append(('audit P1 non-regular directory ledger returns no records', list(_read_events(_ledger_path())) == []))

    # Wave 1: pool-isolated scheduled pricing and immutable legacy resume repair.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': td}), patch('time.time', return_value=base_now):
        catalog = _load_json_safe(os.path.join(PLUGIN_ROOT, 'defaults', 'prices.json'), {})
        boundary = datetime.datetime(2026, 12, 1, 8, tzinfo=datetime.timezone.utc).timestamp()
        tests.append(('Wave1 Dec-1 pricing epoch is verified UTC', boundary == 1796112000))
        unit = dict(in_uncached=1_000_000, cache_read=1_000_000, cache_write=1_000_000,
                    in_total=3_000_000, out=1_000_000, coverage='full')
        for pool, model, expected in (
            ('agy', 'gemini-4-neon', 21.15), ('agy', 'gemini-4-hydrogen', 10.575),
            ('agy', 'gemini-4-carbon', 28.2), ('agy', 'gemini-4-argon', 28.2),
            ('agy-3p', 'claude-opus-5-5', 29.2), ('agy-3p', 'claude-sonnet-5-5', 14.6),
            ('claude', 'claude-opus-5-5', 36.75), ('claude', 'claude-sonnet-5-5', 22.05),
            ('claude', 'claude-opus', 36.75), ('claude', 'opus', 36.75),
            ('claude', 'claude-sonnet', 22.05), ('claude', 'sonnet', 22.05),
        ):
            for name in (model, model + '-high'):
                api, cash = price_usage(unit, name, pool, prices=catalog)
                tests.append(('Wave1 pool-isolated subscription rate ' + pool + '/' + name,
                              math.isclose(api, expected) and cash is None))
        for name in ('gemini-4-carbon', 'agy/gemini-4-carbon', 'gemini-4-argon',
                     'agy/gemini-4-argon', 'google-ai-ultra/gemini-4-carbon'):
            for offset in (-1, 0, 1):
                api, cash = price_usage(unit, name, 'agy', prices=catalog, at_ts=boundary + offset)
                tests.append((f'Wave1 scheduled rate {name} boundary {offset:+d}s',
                              math.isclose(api, 14.1 if offset < 0 else 28.2) and cash is None))
        scheduled = {'models': {'test': dict(input=1, output=1, cache_read=1, cache_write=1,
                      schedule=[dict({'from': boundary + 10}, input=3, output=3, cache_read=3, cache_write=3),
                                dict({'from': boundary}, input=2, output=2, cache_read=2, cache_write=2)])}}
        tests.append(('Wave1 schedule selects latest eligible entry, not list order',
                      price_usage(unit, 'test', '', prices=scheduled, at_ts=boundary + 1)[0] == 8
                      and price_usage(unit, 'test', '', prices=scheduled)[0] == 12
                      and price_usage(unit, 'test', '', prices=scheduled, at_ts=-1)[0] == 4))
        partial = dict(in_uncached=None, cache_read=700, cache_write=None, in_total=1000,
                       out=30, coverage='partial')
        for name in ('muse-wonder-1.0', 'muse-wonder-1.0-contributor'):
            api, cash = price_usage(partial, name, 'muse', prices=catalog)
            tests.append(('Wave1 Muse partial inclusive input is billable: ' + name,
                          math.isclose(api, 0.000595) and cash is None and partial['in_uncached'] is None))
        tests.append(('Wave1 Muse impossible inclusive input and missing output are rejected',
                      price_usage(dict(partial, in_total=699), 'muse-wonder-1.0', 'muse', prices=catalog) == (None, None)
                      and price_usage(dict(partial, out=None), 'muse-wonder-1.0', 'muse', prices=catalog) == (None, None)))
        buckets = [dict(unit, model='claude-sonnet-5-5-high', pool='agy-3p', cost_api_eq=999)]
        tests.append(('Wave1 AGY buckets reprice stale stored prices; direct buckets retain stored costs',
                      math.isclose(_price_usage_by_model(buckets, '', '', prices=catalog)[0], 14.6)
                      and _price_usage_by_model([dict(buckets[0], pool='claude')], '', '', prices=catalog)[0] == 999
                      and _price_usage_by_model([dict(buckets[0], model='unknown')], '', '', prices=catalog)[0] == 999
                      and math.isclose(_price_usage_by_model([dict(unit, model='gemini-4-carbon', pool='agy')], '', '',
                                                           prices=catalog, at_ts=boundary - 1)[0], 14.1)))
        rid = 'r_wave1_repair'
        stored = dict(in_uncached=599625, cache_read=8532895, cache_write=0, in_total=9132520,
                      out=90385, reasoning=0, coverage='full')
        rec = dict(version=2, ev='end', run_id=rid, ts=base_now, adapter='agy', session_mode='resume',
                   pool='agy-3p', model='claude-sonnet-5-5-high', turns=9, usage=stored)
        _append_event('ledger.jsonl', rec)
        trace_dir = os.path.join(td, 'runs', rid)
        os.makedirs(trace_dir)
        trace_path = os.path.join(trace_dir, 'trace.jsonl')
        steps = []
        for idx in range(1, 10):
            u = dict(in_uncached=284998 if idx == 1 else 0, cache_read=2238941 if idx == 1 else 0,
                     cache_write=0, out=7687 if idx == 1 else 0, reasoning=0, coverage='full')
            u['in_total'] = u['in_uncached'] + u['cache_read']
            steps.append(dict(ev='turn', idx=idx, duration_ms=10, model=rec['model'], usage=u))
        with open(trace_path, 'w') as stream:
            for step in [dict(steps[0], usage=stored)] + steps:
                stream.write(json.dumps(step) + '\n')
        ledger_before, trace_before = open(_ledger_path(), 'rb').read(), open(trace_path, 'rb').read()
        row = load_runs(limit=None, now=base_now)[0]
        again = load_runs(limit=None, now=base_now)[0]
        tests.append(('Wave1 historical repair deduplicates idx, is idempotent and reprices exact 9-turn delta',
                      row == again and row['tokens'] == 2531626 and row['turns'] == 9
                      and row['usage']['in_uncached'] == 284998 and row['usage']['cache_read'] == 2238941
                      and row['usage']['out'] == 7687 and row['usage']['coverage'] == 'full'
                      and row['usage_semantics'] == 'invocation_v1' and row['usage_source'] == 'trace_repair'
                      and math.isclose(row['cost_api_eq'], 0.8707601) and row['cost_cash'] is None
                      and math.isclose(row['warm_cache_hit_pct'], 2238941 / 2523939 * 100)))
        tests.append(('Wave1 repair leaves ledger and trace bytes immutable, index is private',
                      open(_ledger_path(), 'rb').read() == ledger_before and open(trace_path, 'rb').read() == trace_before
                      and stat.S_IMODE(os.stat(os.path.join(td, _AGY_CORRECTIONS_FILE)).st_mode) == 0o600))
        os.unlink(trace_path)
        survived = load_runs(limit=None, now=base_now)[0]
        tests.append(('Wave1 correction index survives artifact pruning without stale cost or cache hit',
                      survived['usage'] == row['usage'] and survived['cost_api_eq'] == row['cost_api_eq']
                      and survived['warm_cache_hit_pct'] == row['warm_cache_hit_pct'] and not survived['has_trace']))
        # A lone synthetic result has no per-step duration/source proof.
        candidate = dict(rec, run_id='r_wave1_synthetic', turns=1)
        cdir = os.path.join(td, 'runs', candidate['run_id'])
        os.makedirs(cdir)
        with open(os.path.join(cdir, 'trace.jsonl'), 'w') as stream:
            stream.write(json.dumps(dict(steps[0], duration_ms=None)) + '\n')
        before = dict(candidate)
        tests.append(('Wave1 ambiguous synthetic-result traces remain uncorrected',
                      not _normalize_agy_resume(candidate, {}) and candidate == before))
        for bad in (-1, float('nan'), float('inf'), True, '7'):
            candidate = dict(rec, run_id='r_wave1_bad')
            bdir = os.path.join(td, 'runs', candidate['run_id'])
            os.makedirs(bdir, exist_ok=True)
            with open(os.path.join(bdir, 'trace.jsonl'), 'w') as stream:
                for step in steps:
                    stream.write(json.dumps(dict(step, usage=dict(step['usage'], out=bad))) + '\n')
            tests.append(('Wave1 historical invalid step counters rejected ' + repr(bad),
                          not _normalize_agy_resume(candidate, {}) and candidate.get('usage_source') is None))
        for label, changed in (
            ('exceeds stored counters', dict(stored, in_uncached=1, in_total=8532896)),
            ('equals stored counters', dict(in_uncached=284998, cache_read=2238941, cache_write=0,
                                           in_total=2523939, out=7687, reasoning=0, coverage='full')),
            ('invalid stored provenance', dict(stored, invalid_counters=True)),
        ):
            candidate = dict(rec, run_id='r_wave1_bounds', usage=changed)
            bound_dir = os.path.join(td, 'runs', candidate['run_id'])
            os.makedirs(bound_dir, exist_ok=True)
            with open(os.path.join(bound_dir, 'trace.jsonl'), 'wb') as stream:
                stream.write(trace_before)
            tests.append(('Wave1 historical correction rejects ' + label,
                          not _normalize_agy_resume(candidate, {}) and candidate.get('usage_source') is None))
        candidate = dict(rec, run_id='r_wave1_mixed_synthetic')
        mixed_trace_dir = os.path.join(td, 'runs', candidate['run_id'])
        os.makedirs(mixed_trace_dir)
        with open(os.path.join(mixed_trace_dir, 'trace.jsonl'), 'wb') as stream:
            stream.write(trace_before)
            stream.write((json.dumps(dict(steps[0], idx=10, synthetic=True, usage_source='agy_result')) + '\n').encode())
        tests.append(('Wave1 explicit synthetic result is excluded from the genuine step count',
                      _normalize_agy_resume(candidate, {}) and candidate['tokens'] == 2531626))
        os.symlink(os.path.join(cdir, 'trace.jsonl'), trace_path)
        tests.append(('Wave1 historical evidence symlinks are rejected',
                      not _normalize_agy_resume(dict(rec), {})))
        os.unlink(trace_path)
        # Repaired deltas are still returned when derived storage is read-only.
        with open(trace_path, 'wb') as stream:
            stream.write(trace_before)
        with patch('os.open', side_effect=PermissionError):
            _save_agy_corrections({})
        with patch.dict(os.environ, {'AGY_PRICES_FILE': os.path.join(PLUGIN_ROOT, 'defaults', 'prices.json')}):
            summary_path = os.path.join(td, 'wave1-summary.json')
            daily = [dict(unit, date='2026-12-01', model='gemini-4-carbon', pool='agy', tokens=4000000, turns=1, extra='drop')]
            _atomic_write_json(summary_path, dict(usage=unit, turns=1, usage_semantics='invocation_v1',
                                                usage_source='agy_steps', usage_by_day=daily))
            dispatch = record_dispatch(agent_id='agy-carbon', pool='agy', adapter='agy', model='gemini-4-carbon',
                                       thinking='', preset='', mode='', duration_s=1, exit_code=0,
                                       run_id='r_wave1_summary', session_mode='resume', summary_file=summary_path,
                                       now=boundary - 1)
            read = next(r for r in load_runs(limit=None, now=base_now) if r['run_id'] == dispatch['run_id'])
        tests.append(('Wave1 dispatch whitelist preserves semantics and compact validated daily usage, timestamps price consistently',
                      dispatch['usage_semantics'] == 'invocation_v1' and dispatch['usage_source'] == 'agy_steps'
                      and 'extra' not in dispatch['usage_by_day'][0] and 'coverage' not in dispatch['usage_by_day'][0]
                      and math.isclose(dispatch['cost_api_eq'], 14.1) and read['cost_api_eq'] == dispatch['cost_api_eq']))
        with patch.dict(os.environ, {'AGY_PRICES_FILE': os.path.join(PLUGIN_ROOT, 'defaults', 'prices.json')}):
            _append_event('ledger.jsonl', dict(ev='start', run_id='r_wave1_boundary', ts=boundary - 1,
                                              adapter='agy-native', pool='agy', model='gemini-4-carbon'))
            _append_event('ledger.jsonl', dict(ev='end', run_id='r_wave1_boundary', ts=boundary + 1, usage=unit))
            paired = next(r for r in load_runs(limit=None, now=base_now) if r['run_id'] == 'r_wave1_boundary')
        tests.append(('Wave1 paired run uses real started_at across the schedule boundary',
                      paired['ts'] == boundary - 1 and math.isclose(paired['cost_api_eq'], 14.1)))
        tests.append(('Wave1 daily usage rejects invalid dates/counters/arithmetic',
                      _validated_usage_by_day([dict(daily[0], date='2026-02-30')]) is None
                      and _validated_usage_by_day([dict(daily[0], tokens=1)]) is None
                      and _validated_usage_by_day([dict(daily[0], turns=True)]) is None))

    # Phase 1 tests use a private store, never ~/.cache/agent-budget.
    with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {'AGY_BUDGET_DIR': td}), patch('time.time', return_value=base_now):
        catalog = _load_json_safe(os.path.join(PLUGIN_ROOT, 'defaults', 'prices.json'), {})
        u = {'in_uncached': 100, 'cache_read': 700, 'cache_write': 200,
             'in_total': 1000, 'out': 30, 'reasoning': 10, 'coverage': 'full'}
        cost, cash = price_usage(u, 'claude-sonnet-4-5', 'claude', prices=catalog)
        tests.append(('versioned catalog prices known prefix, subscription cash stays null', catalog.get('version') == '2026-12-18' and math.isclose(cost, 0.00171) and cash is None))
        tests.append(('unknown models never masquerade as zero-cost', price_usage(u, 'unknown-model', 'claude', prices=catalog) == (None, None)))
        tests.append(('only explicit api_key billing produces cash', price_usage(u, 'sonnet', 'custom', billing_mode='api_key', prices=catalog) == (cost, cost) and price_usage(u, 'sonnet', 'custom', prices=catalog)[1] is None))
        tests.append(('missing token fields remain unpriced', price_usage({'coverage': 'none'}, 'sonnet', 'claude', prices=catalog) == (None, None)))
        for model, rates in (
            ('google-ai-ultra/gemini-4-carbon', (4, 20, 0.2, 4)),
            ('google-ai-ultra/gemini-4-neon', (3, 15, 0.15, 3)),
            ('google-ai-ultra/gemini-4-hydrogen', (1.5, 7.5, 0.075, 1.5)),
            ('google-ai-ultra/gemini-3.5-flash-lite', (0.1, 0.4, 0.025, 0.1)),
            ('gemini-3.5-flash-lite', (0.1, 0.4, 0.025, 0.1)),
            ('kimi-coding/kimi-for-coding', (0.6, 2.5, 0.1, 0.6)),
            ('kimi-coding/kimi-for-coding-highspeed', (1.2, 5.0, 0.2, 1.2)),
            ('muse-ember-1.1', (0.2, 0.8, 0.05, 0.2)),
            ('muse-spark-1.3', (0.4, 1.6, 0.1, 0.4)),
            ('muse-wonder-1.0', (1.0, 4.0, 0.25, 1.0)),
            ('openai-codex/gpt-5.6-luna', (1.5, 6.0, 0.15, 1.5)),
            ('openai-codex/gpt-6-luna', (2.0, 10.0, 0.2, 2.0)),
        ):
            expected = sum(u[key] * rate for key, rate in zip(
                ('in_uncached', 'out', 'cache_read', 'cache_write'), rates)) / 1e6
            actual = price_usage(u, model, 'custom', prices=catalog)
            tests.append(('complete catalog prices ' + model,
                          math.isclose(actual[0], expected) and actual[1] is None))
        for model, canonical in (
            ('other-provider/muse-spark-1.3', 'muse-spark-1.3'),
            ('other-provider/gpt-6-luna', 'openai-codex/gpt-6-luna'),
            ('grok-proxy/gpt-6-luna', 'openai-codex/gpt-6-luna'),
            ('grok-proxy/gpt-6-luna.preview', 'openai-codex/gpt-6-luna'),
            ('grok-proxy/grok-4', 'grok'),
            ('other-provider/kimi-for-coding-highspeed-20261215', 'kimi-coding/kimi-for-coding-highspeed'),
            ('other-provider/gemini-3.5-flash-lite.preview', 'gemini-3.5-flash-lite'),
            ('gpt-5.6-luna', 'openai-codex/gpt-5.6-luna'),
        ):
            tests.append(('provider-independent most-specific pricing: ' + model,
                          price_usage(u, model, 'custom', prices=catalog)
                          == price_usage(u, canonical, 'custom', prices=catalog)))
        tests.append(('qualified unknown models cannot accidentally use provider-name prices',
                      price_usage(u, 'grok-proxy/unknown-model', 'custom', prices=catalog) == (None, None)))
        qualified_catalog = {'models': {'grok': dict(input=1, output=1, cache_read=1, cache_write=1),
                                        'grok-proxy/gpt-6-luna': dict(input=2, output=2, cache_read=2, cache_write=2),
                                        'gpt-6-luna': dict(input=3, output=3, cache_read=3, cache_write=3)}}
        tests.append(('exact qualified prices retain priority over stripped model fallback',
                      math.isclose(price_usage(u, 'grok-proxy/gpt-6-luna', 'custom', prices=qualified_catalog)[0],
                                   (100 + 700 + 200 + 30) * 2 / 1e6)))
        for field in sorted(_USAGE_COUNTERS):
            rejected = [_sanitize_telemetry({'usage': dict(u, **{field: bad})})['usage']
                        for bad in (-1, float('nan'), float('inf'), True, '7', [], {})]
            tests.append(('sanitized malformed usage retains unbillable provenance: ' + field,
                          all(clean[field] is None and clean['invalid_counters'] is True
                              and _sanitize_telemetry(clean) == clean
                              and price_usage(clean, 'sonnet', 'custom', billing_mode='api_key', prices=catalog) == (None, None)
                              and bool(json.dumps(clean, allow_nan=False)) for clean in rejected)))
        tests.append(('genuinely absent cache counters stay billable after repeated sanitization',
                      price_usage(_sanitize_telemetry(_sanitize_telemetry(dict(u, cache_read=None, cache_write=None))),
                                  'sonnet', 'custom', prices=catalog)
                      == price_usage(dict(u, cache_read=0, cache_write=0), 'sonnet', 'custom', prices=catalog)))
        for field in ('cache_write', 'cache_read'):
            nullable = dict(u, **{field: None})
            tests.append(('missing optional cache counter prices as zero: ' + field,
                          price_usage(nullable, 'sonnet', 'claude', prices=catalog)
                          == price_usage(dict(u, **{field: 0}), 'sonnet', 'claude', prices=catalog)
                          and nullable[field] is None))
        no_cache = dict(u, cache_write=None, cache_read=None)
        tests.append(('both absent cache counters preserve observed input/output cost',
                      math.isclose(price_usage(no_cache, 'sonnet', 'custom', prices=catalog)[0], 0.00075)
                      and price_usage(dict(no_cache, coverage='none'), 'sonnet', 'custom', prices=catalog) == (None, None)))
        for bad in (float('nan'), float('inf'), -1, True, '1'):
            tests.append(('non-None invalid counters and rates never become zero: ' + repr(bad),
                          all(price_usage(dict(u, **{key: bad}), 'sonnet', 'custom', prices=catalog) == (None, None)
                              for key in ('in_uncached', 'out', 'cache_read', 'cache_write'))
                          and all(price_usage(no_cache, 'sonnet', 'custom',
                                              prices={'models': {'sonnet': dict(catalog['models']['sonnet'], **{key: bad})}}) == (None, None)
                                  for key in ('input', 'output', 'cache_read', 'cache_write'))))
        tests.append(('mandatory input/output and every rate remain required with absent cache counters',
                      all(price_usage(dict(no_cache, in_total=None, **{key: None}), 'sonnet', 'custom', prices=catalog) == (None, None)
                          for key in ('in_uncached', 'out'))
                      and all(price_usage(no_cache, 'sonnet', 'custom',
                                          prices={'models': {'sonnet': dict(catalog['models']['sonnet'], **{key: None})}}) == (None, None)
                              for key in ('input', 'output', 'cache_read', 'cache_write'))))
        override = os.path.join(td, 'prices.json')
        _atomic_write_json(override, dict(catalog, version='override'))
        with patch.dict(os.environ, {'AGY_PRICES_FILE': override}):
            tests.append(('pricing user override is loaded dynamically', load_prices()['version'] == 'override'))
        summary_file = os.path.join(td, 'summary.json')
        _atomic_write_json(summary_file, {'usage': u, 'turns': 2, 'timing': {'wall_ms': 120000}, 'exit_class': 'ok', 'model_resolved': 'claude-sonnet-4-5'})
        common = dict(agent_id='sonnet', pool='claude', adapter='claude', model='sonnet', thinking='high', preset='engineering', mode='write')
        record_dispatch(**common, duration_s=60, exit_code=0, now=base_now - 3600)
        record_start(run_id='r_one', task_id='T_fixture', pid=os.getpid(), now=base_now - 120,
                     **common, role='write', specialty=' Backend-Systems ', specialty_source='policy',
                     session_mode='ephemeral', session_key='/tmp/fixture')
        record_dispatch(**common, duration_s=120, exit_code=0, now=base_now, run_id='r_one', task_id='T_fixture',
                        role='write', specialty=' Backend-Systems ', specialty_source='policy',
                        session_mode='ephemeral', summary_file=summary_file, trace_rel='runs/r_one/trace.jsonl')
        with patch.dict(globals(), _pid_alive=lambda pid: False):
            record_start(run_id='r_lost', pid=99999999, now=base_now - 60, **common)
            rows = load_runs(limit=None, now=base_now)
        one = next(r for r in rows if r['run_id'] == 'r_one')
        tests.append(('legacy role aliases canonicalize without losing raw role or provenance',
                      one['role'] == 'project-coding' and one['role_raw'] == 'write'
                      and one['role_source'] == 'legacy_alias'))
        tests.append(('load_runs default leaves valid and synthesized blank roles unlabeled',
                      all(r['role'] == '' and r['role_source'] == 'unlabeled'
                          for r in rows if r['run_id'] != 'r_one')))
        tests.append(('specialty and provenance persist across paired start/end events',
                      one['specialty'] == 'backend-systems' and one['specialty_source'] == 'policy'
                      and all(e['specialty_source'] == 'policy' for e in _read_events(_ledger_path()) if e.get('run_id') == 'r_one')))
        tests.append(('v1 and paired v2 events merge to one row per run', len(rows) == 3 and one['task_id'] == 'T_fixture' and one['duration_s'] == 120 and one['ts'] == base_now - 120))
        tests.append(('unclosed dead PID is lost rather than success', next(r for r in rows if r['run_id'] == 'r_lost')['exit_class'] == 'lost'))
        tests.append(('successful runs never auto-create clean outcomes', not load_outcomes() and all(r['outcome'] == 'unrated' for r in rows)))
        tests.append(('merged runs attach dynamic costs and weighted cache ratio', math.isclose(one['cost_api_eq'], cost) and one['cost_cash'] is None and one['warm_cache_hit_pct'] == 70))
        record_outcome('r_one', 'clean')
        record_outcome('r_one', 'rework', note='needs another pass')
        tests.append(('append-only outcomes latest label wins', load_outcomes()['r_one']['label'] == 'rework' and len(list(_read_events(os.path.join(td, 'outcomes.jsonl')))) == 2))
        record_outcome('r_one', 'unrated')
        tests.append(('unrated clears active user rating', next(r for r in load_runs(now=base_now) if r['run_id'] == 'r_one')['outcome'] == 'unrated'))
        record_dispatch(**common, duration_s=30, exit_code=1, run_id='r_fail', now=base_now - 30)
        record_dispatch(**common, duration_s=10, exit_code=75, run_id='r_quota', quota_hit=True, now=base_now - 10)
        tests.append(('auto-exit records fail for errors, never quota or clean', load_outcomes()['r_fail']['label'] == 'fail' and load_outcomes()['r_fail']['source'] == 'auto-exit' and 'r_quota' not in load_outcomes()))
        try:
            record_outcome('r_one', 'clean', source='auto-exit')
            rejected = False
        except ValueError:
            rejected = True
        tests.append(('automatic clean ratings are rejected', rejected))
        trace = _run_artifact('r_one', 'trace.jsonl')
        os.makedirs(os.path.dirname(trace), exist_ok=True)
        fixtures = [
            {'ev': 'turn', 'idx': 1, 'usage': dict(u, cache_read=0, in_uncached=1000), 'model': 'sonnet'},
            {'ev': 'turn', 'idx': 2, 'usage': dict(u, cache_read=0, in_uncached=1000), 'model': 'sonnet', 'prefix_changed': True},
            {'ev': 'turn', 'idx': 3, 'usage': dict(u, cache_read=0, in_uncached=1000), 'model': 'sonnet'},
            {'ev': 'tool', 'idx': 1, 'category': 'Read', 'tool': 'read', 'target': 'file.py', 'duration_ms': 5, 'is_error': False},
            {'ev': 'turn', 'idx': 3, 'usage': dict(u, cache_read=0, in_uncached=1000), 'model': 'sonnet', 'scope_changed': True},
            {'ev': 'turn', 'idx': 4, 'usage': dict(u, cache_read=0, in_uncached=1000), 'model': 'sonnet'},
            {'ev': 'turn', 'idx': 5, 'usage': {'coverage': 'none'}},
            {'ev': 'turn', 'idx': 6, 'usage': dict(u, cache_read=0, in_uncached=1000), 'model': 'sonnet', 'prefix_tokens': 100, 'min_cache_tokens': 1024},
            {'ev': 'turn', 'idx': 7, 'usage': dict(u, cache_read=0, in_uncached=1000), 'model': 'sonnet', 'compaction': True},
        ]
        with open(trace, 'w') as f:
            for event in fixtures:
                f.write(json.dumps(event) + '\n')
            f.write('{truncated')
        detail = load_run_detail('r_one')
        reasons = [d['reason'] for d in detail['miss_diagnosis']]
        tests.append(('run detail merges turn snapshots and ignores truncated tail', len(detail['turns']) == 7 and len(detail['tools']) == 1 and detail['run']['has_trace']))
        tests.append(('miss diagnosis is evidence-based, ordered and actionable', reasons == ['telemetry_unknown', 'cold_start', 'below_min_prefix', 'scope_changed', 'prefix_drift', 'compaction', 'unexplained'] and all(d['lever'] for d in detail['miss_diagnosis'])))
        tests.append(('run detail rejects traversal and unknown identifiers', load_run_detail('../outside') is None and load_run_detail('missing') is None and _run_artifact('..', 'trace.jsonl') is None))
        record_outcome('r_one', 'clean')
        usage_snap = {'pools': {
            'claude': {'weekly_rem_pct': 80, 'weekly_resets_at': base_now + 24 * 3600, 'conf': 'high'},
            'gpt-pi': {'weekly_rem_pct': 50, 'weekly_resets_at': base_now + 48 * 3600, 'plan_type': 'plus', 'email_hint': 'aa*'},
            'gpt-omp': {'weekly_rem_pct': 50, 'weekly_resets_at': base_now + 48 * 3600, 'plan_type': 'plus', 'email_hint': 'aa*'},
            'expired': {'weekly_rem_pct': 30, 'weekly_resets_at': base_now - 1},
        }}
        usage = aggregate_usage(usage_snap, days=14, now=base_now, reg_data={})
        tests.append(('usage KPI calendar range, minutes, runs and outcomes', len(usage['dates']) == 14 and usage['kpis']['runs'] == 5 and math.isclose(usage['kpis']['worker_minutes'], 220 / 60) and usage['kpis']['rated_count'] == 2 and usage['kpis']['outcome_coverage_pct'] == 40))
        tests.append(('API equivalent remains separate from cash in KPI', math.isclose(usage['kpis']['api_eq_usd'], cost) and usage['kpis']['actual_cash_usd'] is None))
        audit_fixture = [dict(one, run_id='audit-exec', workflow_id='wf_usageaudit', workflow_stage='execute',
                              workflow_round=1, outcome='clean', outcome_source='orchestrator', has_trace=False),
                         dict(one, run_id='audit-review', workflow_id='wf_usageaudit', workflow_stage='review',
                              workflow_round=1, role='review', outcome='unrated', has_trace=False)]
        audit_events = [dict(ev='verdict', workflow_id='wf_usageaudit', round_num=1, verdict='changes_required',
                             review_run_id='audit-review', artifact_run_ids=['audit-exec'], ts=base_now)]
        audit_before = copy.deepcopy((audit_fixture, audit_events))
        with patch.dict(globals(), load_runs=Mock(return_value=audit_fixture),
                        load_workflow_events=Mock(return_value=audit_events)):
            audited_usage = aggregate_usage(usage_snap, now=base_now, reg_data={})
            audit_loader = _load_sibling_module
            with patch.dict(globals(), _load_sibling_module=lambda filename, name:
                            None if filename == 'fleet_orchestration.py' else audit_loader(filename, name)):
                unaudited_usage = aggregate_usage(usage_snap, now=base_now, reg_data={})
            with patch.dict(globals(), load_workflow_events=Mock(side_effect=OSError('unavailable'))):
                unavailable_audit = aggregate_usage(usage_snap, now=base_now, reg_data={})
        usage_audit = audited_usage['grading_audit']
        tests.append(('usage exposes accurate additive grading audit without replacing row outcomes or legacy fields',
                      usage_audit['total_runs'] == 2 and usage_audit['coding_runs_n'] == 1
                      and usage_audit['review_runs_n'] == 1 and usage_audit['reviewed_coding_n'] == 1
                      and usage_audit['orchestrator_overclaim_n'] == 1
                      and usage_audit['orchestrator_overclaim_rate'] == usage_audit['disagreement_rate'] == 1.0
                      and usage_audit['combined_counts']['rework'] == 1
                      and audited_usage['runs'][0]['outcome'] == 'clean'
                      and {k: v for k, v in audited_usage.items() if k != 'grading_audit'}
                      == {k: v for k, v in unaudited_usage.items() if k != 'grading_audit'}
                      and (audit_fixture, audit_events) == audit_before))
        tests.append(('usage grading audit fails safe when sibling or workflow data is unavailable',
                      unaudited_usage['grading_audit'] is None and unavailable_audit == unaudited_usage))
        # The selected R2 fixer needs a reviewer outside the role filter and a
        # cumulative R1 artifact outside the one-day calendar window to validate.
        cohort_date = datetime.datetime.fromtimestamp(base_now).date().isoformat()
        prior_date = datetime.datetime.fromtimestamp(base_now - 2 * 86400).date().isoformat()
        cohort_runs = [dict(audit_fixture[0], run_id='cohort-fix', role='project-coding', workflow_stage='fix',
                            workflow_round=2, date=cohort_date, ts=base_now - 60),
                       dict(audit_fixture[1], workflow_round=2, date=cohort_date, ts=base_now - 30),
                       dict(audit_fixture[0], run_id='cohort-r1', date=prior_date, ts=base_now - 2 * 86400)]
        cohort_events = [dict(audit_events[0], round_num=2, artifact_run_ids=['cohort-r1', 'cohort-fix'])]
        with patch.dict(globals(), load_runs=Mock(return_value=cohort_runs),
                        load_workflow_events=Mock(return_value=cohort_events)), \
                patch.object(_get_fleet_capability(), 'build_capability_catalog',
                             wraps=_get_fleet_capability().build_capability_catalog) as cohort_catalog:
            cohort_usage = aggregate_usage(usage_snap, role='project-coding', days=1, now=base_now, reg_data={})
            tests.append(('filtered usage validates full cross-window membership with exactly one ledger load',
                          load_runs.call_count == cohort_catalog.call_count == 1
                          and load_runs.call_args.kwargs == dict(limit=None, now=base_now, infer_legacy_roles=True)
                          and len(cohort_catalog.call_args.args[0]) == 2
                          and [r['run_id'] for r in cohort_usage['runs']] == ['cohort-fix']
                          and cohort_usage['runs'][0]['outcome'] == 'clean'
                          and cohort_usage['kpis']['runs'] == 1
                          and cohort_usage['grading_audit']['total_runs'] == 1
                          and cohort_usage['grading_audit']['review_runs_n'] == 0
                          and cohort_usage['grading_audit']['quarantined_verdicts_n'] == 0
                          and cohort_usage['grading_audit']['reviewed_coding_n'] == 1
                          and cohort_usage['grading_audit']['combined_counts']['rework'] == 1
                          and cohort_usage['grading_audit']['orchestrator_overclaim_rate'] == 1.0))
        tier_roles = ('tier-one', 'tier-two', 'tier-three', 'tier-four')
        tier_context = dict(roles={r: dict(min_tier=i, deadline_s=120, bad_outcome_usd=0)
                                   for i, r in enumerate(tier_roles, 1)}, agent_tiers={}, burn_pools=set())
        tier_fixture = [dict(one, run_id=f'usage-tier-{i}', role=r, has_trace=False,
                             duration_s=i * 60, cost_api_eq=float(i), cost_cash=i / 2,
                             usage=dict(one['usage'], cache_read=i * 100), outcome='clean')
                        for i, r in enumerate(tier_roles, 1)]
        with patch.dict(globals(), load_runs=Mock(return_value=tier_fixture),
                        _load_scoring_context=Mock(return_value=tier_context)):
            tier_all = aggregate_usage(usage_snap, now=base_now, reg_data={})
            tests.append(('usage empty and all complexity tiers retain the exact unfiltered response',
                          tier_all == aggregate_usage(usage_snap, now=base_now, reg_data={}, complexity_tier='')
                          == aggregate_usage(usage_snap, now=base_now, reg_data={}, complexity_tier='all')))
            for i, tier in enumerate(fleet_metrics.COMPLEXITY_TIERS, 1):
                tier_usage = aggregate_usage(usage_snap, now=base_now, reg_data={}, complexity_tier=tier)
                tests.append((f'usage complexity_tier={tier} slices all KPI, matrix, scorecard and cache aggregates',
                              tier_usage['kpis']['runs'] == 1 and tier_usage['kpis']['worker_minutes'] == i
                              and tier_usage['kpis']['api_eq_usd'] == float(i)
                              and [r['run_id'] for r in tier_usage['runs']] == [f'usage-tier-{i}']
                              and tier_usage['runs'][0]['complexity_tier'] == tier
                              and sum(c['runs'] for row in tier_usage['matrix'] for c in row['cells']) == 1
                              and all(sum(r['runs'] for r in tier_usage[field]) == 1
                                      for field in ('agent_stats', 'agent_role_stats', 'role_stats'))
                              and tier_usage['cache_summary']['warm_hit_pct'] == i * 10
                              and tier_usage['cache_summary']['coverage_requests_pct'] == 100))
            saved_tier_fixture = list(tier_fixture)
            tier_fixture[:] = [dict(saved_tier_fixture[0], complexity_tier='L4')]
            explicit_l4 = aggregate_usage(usage_snap, now=base_now, reg_data={}, complexity_tier='L4')
            explicit_l1 = aggregate_usage(usage_snap, now=base_now, reg_data={}, complexity_tier='L1')
            tests.append(('explicit L4 scout stays in usage L4, never recomputed into L1',
                          explicit_l4['kpis']['runs'] == 1 and explicit_l4['runs'][0]['complexity_tier'] == 'L4'
                          and explicit_l1['kpis']['runs'] == 0
                          and tier_fixture[0]['complexity_tier'] == 'L4'))
            for owns_meta, expected_tier in (({'owns_count': 4}, 'L4'),
                                            ({'owns': ['a', 'b', 'c', 'd']}, 'L4'),
                                            ({'owns_count': None, 'owns': ('a', 'b', 'c', 'd')}, 'L4'),
                                            ({'owns_count': 3, 'owns': ['a', 'b', 'c', 'd']}, 'L3'),
                                            ({'owns_count': '4', 'owns': ['a', 'b', 'c', 'd']}, 'L3'),
                                            ({'owns_count': True, 'owns': ['a', 'b', 'c', 'd']}, 'L3')):
                tier_fixture[:] = [dict(saved_tier_fixture[2], complexity_tier='invalid', **owns_meta)]
                owns_usage = aggregate_usage(usage_snap, now=base_now, reg_data={}, complexity_tier=expected_tier)
                tests.append((f'usage fallback complexity matches scoring owns semantics: {owns_meta!r}',
                              owns_usage['kpis']['runs'] == 1
                              and owns_usage['runs'][0]['complexity_tier'] == expected_tier))
            tier_fixture[:] = saved_tier_fixture
            rejected_tiers = 0
            for invalid_tier in ('bogus', 'unknown', 'l1', None, []):
                try:
                    aggregate_usage(usage_snap, complexity_tier=invalid_tier, now=base_now)
                except ValueError:
                    rejected_tiers += 1
            tests.append(('usage rejects invalid complexity tiers', rejected_tiers == 5))
        priced = aggregate_usage(usage_snap, days=2, metric='api_eq_usd', now=base_now, reg_data={})
        cell = priced['matrix'][0]['cells'][-1]
        tests.append(('matrix token-cost support reflects actual known telemetry', cell['supported'] and math.isclose(cell['value'], cost) and priced['matrix'][0]['has_telemetry']))
        cash_view = aggregate_usage(usage_snap, metric='cash_usd', now=base_now, reg_data={})
        tests.append(('unsupported cash cells stay null, empty cells zero but unsupported', cash_view['matrix'][0]['cells'][-1]['value'] is None and not cash_view['matrix'][0]['cells'][-1]['supported'] and cash_view['matrix'][0]['cells'][0]['value'] == 0 and not cash_view['matrix'][0]['cells'][0]['supported']))
        burn = usage['pool_burn']
        tests.append(('pool burn deduplicates accounts and includes expired unused budget', [r['pool'] for r in burn] == ['claude', 'expired', 'gpt-pi'] and next(r for r in burn if r['pool'] == 'expired')['expired_unused'] == 30))
        cache = usage['cache_summary']
        tests.append(('cache summary includes prefix misses, coverage and incremental miss cost', cache['warm_hit_pct'] == 70 and cache['turn1_prefix_hit_pct'] == 0 and cache['miss_counts']['unexplained'] == 1 and cache['unexplained_miss_usd'] > 0))
        filtered = aggregate_usage(usage_snap, days=14, role='write', outcome='clean', agent='sonnet', mode='write', date=one['date'], now=base_now, reg_data={})
        tests.append(('usage filters apply consistently to runs, matrix, KPI and pool burn', len(filtered['runs']) == 1 and filtered['kpis']['runs'] == 1 and filtered['runs'][0]['run_id'] == 'r_one' and filtered['pool_burn'][0]['runs_in_range'] == 1))
        canonical_filter = aggregate_usage(usage_snap, role='project-coding', now=base_now)
        alias_filter = aggregate_usage(usage_snap, role='write', now=base_now)
        unlabeled_filter = aggregate_usage(usage_snap, role='@unlabeled', now=base_now)
        specialty_filter = aggregate_usage(usage_snap, specialty=' Backend-Systems ', now=base_now)
        tests.append(('canonical and legacy role filters produce identical full responses', canonical_filter == alias_filter and alias_filter['kpis']['runs'] == 2))
        tests.append(('@unlabeled selects only empty historical roles', unlabeled_filter['kpis']['runs'] == 3 and all(r['role'] == '' for r in unlabeled_filter['runs'])))
        tests.append(('specialty filter selects persisted specialty across all calculations', specialty_filter['kpis']['runs'] == 1 and specialty_filter['runs'][0]['run_id'] == 'r_one'
                      and specialty_filter['agent_stats'][0]['specialty_counts'] == {'backend-systems': 1}))
        tests.append(('agent-role scorecards and facets retain labeled and unlabeled groups',
                      [(s['role'], s['runs']) for s in usage['agent_role_stats']] == [('', 3), ('project-coding', 2)]
                      and usage['role_facets'] == [{'role': '', 'runs': 3}, {'role': 'project-coding', 'runs': 2}]
                      and usage['specialty_facets'] == [{'specialty': 'backend-systems', 'runs': 1}]))
        tests.append(('loaded outcomes retain trusted provenance', alias_filter['runs'][0]['outcome_source'] == 'user'))
        tests.append(('JSON payload contains no NaN or unsupported fake zero cost', bool(json.dumps(usage, allow_nan=False))))
        stats = usage['agent_stats'][0]
        tests.append(('agent scorecard aggregates merged ledger runs and excludes missing durations',
                      len(usage['agent_stats']) == 1 and stats['agent_id'] == 'sonnet' and stats['thinking'] == 'high'
                      and stats['runs'] == 5 and stats['dur_p50_s'] == 45 and math.isclose(stats['dur_p90_s'], 102)
                      and stats['priced_runs'] == 1 and stats['api_eq_p50'] == cost
                      and stats['rated_count'] == 2 and stats['clean_rate_pct'] == 50))
        tests.append(('agent scorecard respects all usage filters',
                      len(filtered['agent_stats']) == 1 and filtered['agent_stats'][0]['runs'] == 1
                      and filtered['agent_stats'][0]['dur_p50_s'] == 120
                      and filtered['agent_stats'][0]['rated_count'] == 1
                      and filtered['agent_stats'][0]['clean_rate_pct'] == 100))
        tests.append(('percentiles interpolate sorted nonnegative finite numbers, including zero',
                      _percentile([40, 10, 30, 20], 50) == 25
                      and math.isclose(_percentile([40, 10, 30, 20], 90), 37)
                      and _percentile([0, 10], 50) == 5 and _percentile([7], 90) == 7
                      and _percentile([0, 10], 0) == 0 and _percentile([0, 10], 100) == 10))
        tests.append(('empty and invalid-only percentiles remain unknown',
                      _percentile([], 50) is None
                      and _percentile([None, True, '7', -1, float('nan'), float('inf')], 90) is None))
        measured = []
        for idx, (duration, timing, tokens, api_eq, exit_class, label) in enumerate((
            (10, {'ttft_ms': 100, 'model_ms': 1000},
             {'in_total': 100, 'cache_read': 80, 'out': 20, 'coverage': 'full'}, 0.1, 'ok', 'clean'),
            (20, {'ttft_ms': 300, 'model_ms': 2000},
             {'in_total': 300, 'cache_read': 60, 'out': 120, 'coverage': 'partial'}, 0.3, 'error', 'rework'),
            (30, {'ttft_ms': 500, 'model_ms': 3000},
             {'in_total': 999, 'cache_read': 999, 'out': 0, 'coverage': 'none'}, None, 'killed', 'takeover'),
            (40, {'ttft_ms': None, 'model_ms': 0},
             {'in_total': 0, 'cache_read': 0, 'out': 40, 'coverage': 'full'}, 0, 'lost', 'fail'),
            (None, {'ttft_ms': float('nan'), 'model_ms': 1000},
             {'in_total': float('nan'), 'cache_read': 0, 'out': float('nan'), 'coverage': 'full'},
             float('nan'), 'timeout', 'unrated'),
            (float('nan'), {'ttft_ms': float('inf'), 'model_ms': float('inf')},
             {'in_total': 10, 'cache_read': None, 'out': 40, 'coverage': 'partial'},
             float('inf'), 'timeout_idle', 'unrated'),
            (float('inf'), {'ttft_ms': -1, 'model_ms': 1000},
             {'out': float('inf'), 'coverage': 'none'}, -1, 'quota', 'clean'),
            (-1, {'model_ms': 1}, {'out': 1e308, 'coverage': 'none'}, None, 'ok', 'unrated'),
        )):
            measured.append(dict(one, run_id=f'r_stats_{idx}', ts=base_now - idx,
                                 agent_id='measured', thinking='high', pool='latest' if idx == 0 else 'old',
                                 duration_s=duration, timing=timing, usage=tokens, cost_api_eq=api_eq,
                                 exit_class=exit_class, quota_hit=idx in (6, 7), outcome=label, has_trace=False))
        missing = dict(one, agent_id='measured', thinking=None, duration_s=None, timing=None,
                       usage={'coverage': 'none'}, cost_api_eq=None, exit_class='running',
                       quota_hit=False, outcome='unrated', has_trace=False)
        measured.extend([missing, dict(missing, thinking=''), dict(missing, thinking='low'),
                         dict(missing, agent_id='aaa', thinking='high')])
        with patch.dict(globals(), load_runs=lambda **kw: measured):
            scorecard = aggregate_usage(usage_snap, now=base_now)['agent_stats']
            empty_stats = aggregate_usage(usage_snap, agent='absent', now=base_now)['agent_stats']
        stats, unknown = scorecard[:2]
        tests.append(('agent scorecard groups thinking (including unknown), chooses latest pool and sorts deterministically',
                      [(s['agent_id'], s['thinking'], s['runs']) for s in scorecard]
                      == [('measured', 'high', 8), ('measured', '', 2), ('aaa', 'high', 1), ('measured', 'low', 1)]
                      and stats['pool'] == 'latest' and empty_stats == []))
        tests.append(('agent scorecard computes duration, TTFT and effective throughput percentiles',
                      stats['dur_p50_s'] == 25 and math.isclose(stats['dur_p90_s'], 37)
                      and stats['ttft_p50_ms'] == 300 and stats['tps_p50'] == 40))
        tests.append(('agent scorecard uses token-weighted cache hits and counts priced zero-cost runs',
                      math.isclose(stats['warm_cache_hit_pct'], 35) and stats['cache_runs'] == 2
                      and stats['api_eq_p50'] == 0.1 and stats['priced_runs'] == 3))
        tests.append(('agent scorecard separates exits, timeout prefixes, quota hits and user outcomes',
                      stats['ok_count'] == 1 and stats['fail_count'] == 3 and stats['timeout_count'] == 2
                      and stats['quota_hits'] == 2 and stats['ok_rate_pct'] == 12.5
                      and stats['rated_count'] == 5 and stats['clean_rate_pct'] == 40
                      and stats['outcomes'] == {'clean': 2, 'rework': 1, 'takeover': 1, 'fail': 1, 'unrated': 3}))
        tests.append(('agent scorecard leaves missing metrics null and contains only strict finite JSON',
                      all(unknown[k] is None for k in ('dur_p50_s', 'dur_p90_s', 'ttft_p50_ms', 'tps_p50',
                                                      'warm_cache_hit_pct', 'api_eq_p50', 'clean_rate_pct'))
                      and unknown['cache_runs'] == unknown['priced_runs'] == unknown['rated_count'] == 0
                      and bool(json.dumps(scorecard, allow_nan=False))))
        with patch.dict(globals(), load_runs=lambda **kw: [dict(one, has_trace=False)] * 105):
            untruncated = aggregate_usage(usage_snap, now=base_now)
        tests.append(('agent scorecard uses every filtered run, not just the 100 returned run rows',
                      len(untruncated['runs']) == 100 and untruncated['agent_stats'][0]['runs'] == 105))
        many_rows = [dict(one, run_id=f'r_many_{idx}', role='project-coding' if idx < 101 else '',
                          specialty='backend-systems' if idx < 102 else 'frontend-ux', has_trace=False)
                     for idx in range(125)]
        with patch.dict(globals(), load_runs=lambda **kw: many_rows):
            many_usage = aggregate_usage(usage_snap, now=base_now)
        tests.append(('role and specialty facets and agent-role metrics use all >100 rows',
                      len(many_usage['runs']) == 100
                      and many_usage['role_facets'] == [{'role': 'project-coding', 'runs': 101}, {'role': '', 'runs': 24}]
                      and many_usage['specialty_facets'] == [{'specialty': 'backend-systems', 'runs': 102}, {'specialty': 'frontend-ux', 'runs': 23}]
                      and [(s['role'], s['runs']) for s in many_usage['agent_role_stats']] == [('project-coding', 101), ('', 24)]))
        quality_rows = [dict(one, run_id='q_inspector', has_trace=False, exit_class='ok', outcome='clean', outcome_source='inspector'),
                        dict(one, run_id='q_legacy', has_trace=False, exit_class='ok', outcome='clean', outcome_source=''),
                        dict(one, run_id='q_error', has_trace=False, exit_class='error', outcome='fail', outcome_source='auto-exit'),
                        dict(one, run_id='q_clip', has_trace=False, exit_class='timeout_working', outcome='fail', outcome_source='auto-exit'),
                        dict(one, run_id='q_running', has_trace=False, exit_class='running', outcome='unrated', outcome_source='')]
        with patch.dict(globals(), load_runs=lambda **kw: quality_rows):
            quality = aggregate_usage(usage_snap, now=base_now)['agent_stats'][0]
        tests.append(('trusted quality excludes auto failures and sourceless labels while running attempts stay outside success denominator',
                      quality['runs'] == 5 and quality['terminal_runs'] == 4 and quality['running_count'] == 1
                      and quality['ok_rate_pct'] == 50 and quality['trusted_rated_count'] == quality['trusted_clean_count'] == 1
                      and quality['trusted_clean_rate_pct'] == 100 and quality['auto_failure_count'] == 2
                      and quality['rated_count'] == 4 and quality['clean_rate_pct'] == 50 and quality['active_timeout_count'] == 1))
        tests.append(('timeout telemetry sanitizes invalid counters, retaining zero and positive values',
                      all(_sanitize_telemetry({key: invalid})[key] is None
                          for key in ('base_timeout_s', 'max_timeout_s', 'timeout_budget_s', 'timeout_extensions', 'extended_s',
                                      'execution_elapsed_s', 'extra_occupied_s', 'censor_elapsed_s', 'last_progress_age_s')
                          for invalid in (-1, True, '10', float('nan'), float('inf')))
                      and _sanitize_telemetry({'timeout_extensions': 0, 'execution_elapsed_s': 12.5}) == {'timeout_extensions': 0, 'execution_elapsed_s': 12.5}))
        # Local date windows, not last-N*24h or UTC date arithmetic.
        previous = datetime.datetime.fromtimestamp(base_now).replace(hour=0, minute=0, second=0).timestamp() - 1
        record_dispatch(**common, duration_s=60, exit_code=0, now=previous)
        one_day = aggregate_usage(usage_snap, days=1, now=base_now, reg_data={})
        tests.append(('last calendar-day window excludes yesterday before midnight',
                      one_day['kpis']['runs'] == 5 and one_day['agent_stats'][0]['runs'] == 5))
        for label in ('clean', 'unrated'):
            for user_first in (True, False):
                rid = 'precedence_' + label + str(user_first)
                sources = ('user', 'auto-exit') if user_first else ('auto-exit', 'user')
                for source in sources:
                    record_outcome(rid, label if source == 'user' else 'fail', source=source)
                chosen = load_outcomes()[rid]
                tests.append(('user ' + label + ' overrides auto-exit in order ' + str(sources),
                              chosen['label'] == label and chosen['source'] == 'user'))
        # Provenance outranks timestamps across all four sources, in every order.
        from itertools import permutations
        for sources in (('user', 'inspector', 'orchestrator', 'auto-exit'),
                        ('inspector', 'orchestrator', 'auto-exit'), ('orchestrator', 'auto-exit')):
            for order in permutations(sources):
                rid = 'inspect_order_' + '_'.join(order)
                for index, source in enumerate(order):
                    record_outcome(rid, 'clean' if source != 'auto-exit' else 'fail',
                                   source=source, now=base_now + index)
                chosen = load_outcomes()[rid]
                tests.append((sources[0] + ' wins provenance ordering: ' + str(order),
                              chosen['source'] == sources[0] and chosen['label'] == 'clean'))
        for source in ('user', 'inspector', 'orchestrator', 'auto-exit'):
            rid = 'inspect_timestamp_' + source
            newer = record_outcome(rid, 'clean' if source != 'auto-exit' else 'fail', source=source, now=base_now + 10)
            record_outcome(rid, 'rework' if source != 'auto-exit' else 'fail', source=source, now=base_now)
            tests.append(('timestamp, not append order, wins within ' + source, load_outcomes()[rid] == newer))
        cli_rejected = []
        ledger_before_cli = open(os.path.join(td, 'outcomes.jsonl'), 'rb').read()
        for command in ('record-outcome', 'outcome'):
            with patch('sys.argv', ['agent-budget.py', command, '--run-id', 'cli_inspector',
                                    '--label', 'clean', '--source', 'inspector']), redirect_stderr(io.StringIO()) as err:
                try:
                    main()
                except SystemExit as exc:
                    cli_rejected.append(exc.code == 2 and 'invalid choice' in err.getvalue())
        tests.append(('public outcome CLI refuses inspector provenance without appending outcomes',
                      cli_rejected == [True, True]
                      and open(os.path.join(td, 'outcomes.jsonl'), 'rb').read() == ledger_before_cli))
        cli_accepted = []
        for source, label in (('user', 'clean'), ('auto_exit', 'fail')):
            with patch.dict(os.environ, {'AGENT_DELEGATE_DEPTH': '0'}), \
                    patch('sys.argv', ['agent-budget.py', 'record-outcome', '--run-id', 'cli_' + source,
                                       '--label', label, '--source', source]), redirect_stdout(io.StringIO()) as out:
                cli_accepted.append(main() == 0 and json.loads(out.getvalue())['source'] == source.replace('_', '-'))
        tests.append(('public outcome CLI accepts user and auto_exit with canonical ledger sources', all(cli_accepted)))
        for command in ('record-outcome', 'outcome'):
            for depth in (None, '', '0', '1', '2', 'invalid', '-1'):
                env = dict(os.environ)
                env.pop('AGENT_DELEGATE_DEPTH', None)
                if depth is not None:
                    env['AGENT_DELEGATE_DEPTH'] = depth
                for variant, source_args, source in (
                    ('default', [], 'user'), ('user', ['--source', 'user'], 'user'),
                    ('orchestrator', ['--source', 'orchestrator'], 'orchestrator'),
                    ('auto_exit', ['--source', 'auto_exit'], 'auto-exit'),
                ):
                    rid = 'cli_depth_' + command + '_' + variant + '_' + str(depth)
                    before = open(os.path.join(td, 'outcomes.jsonl'), 'rb').read()
                    proc = subprocess.run(
                        [sys.executable, os.path.join(SCRIPT_DIR, 'agent-budget.py'), command,
                         '--run-id', rid, '--label', 'fail'] + source_args,
                        env=env, capture_output=True, text=True, timeout=10)
                    if depth not in ('1', '2') or source == 'auto-exit':
                        valid = (proc.returncode == 0 and json.loads(proc.stdout)['source'] == source
                                 and load_outcomes()[rid]['source'] == source)
                    else:
                        valid = (proc.returncode == 2 and proc.stderr and not proc.stdout
                                 and open(os.path.join(td, 'outcomes.jsonl'), 'rb').read() == before)
                    tests.append((f'public {command} {variant} depth={depth!r} trust boundary', bool(valid)))
        inspected = record_outcome('inspect_metadata', 'rework', source='inspector',
                                   inspector_run_id='inspector_run', inspector_agent='astra:xhigh')
        tests.append(('inspector provenance round-trips through the append-only ledger',
                      load_outcomes()['inspect_metadata'] == inspected
                      and inspected['inspector_run_id'] == 'inspector_run' and inspected['inspector_agent'] == 'astra:xhigh'
                      and 'inspector_agent' not in record_outcome('no_inspect_metadata', 'clean')))
        rejected = 0
        invalid_metadata = [None, True, 7, [], {}, '', 'x' * 129, 'bad\nagent', 'bad\x00agent', 'bad\x7fagent']
        for field in ('inspector_run_id', 'inspector_agent'):
            for value in invalid_metadata[1:]:  # None means optional metadata is absent.
                try:
                    record_outcome('bad_inspect_metadata', 'clean', source='inspector', **{field: value})
                except ValueError:
                    rejected += 1
        tests.append(('inspector metadata rejects invalid types, control characters and overlong strings without appending',
                      rejected == 2 * (len(invalid_metadata) - 1) and 'bad_inspect_metadata' not in load_outcomes()))
        boundary = record_outcome('inspect_boundary', 'clean', source='inspector', inspector_agent='x' * 128)
        tests.append(('inspector metadata accepts the 128-character boundary', len(boundary['inspector_agent']) == 128))
        malformed = [dict(run_id='bad_inspect_source', label='clean', source=value, ts=base_now)
                     for value in ('robot', None, [], {})]
        malformed += [dict(run_id='bad_inspect_auto', label='clean', source='auto-exit', ts=base_now)]
        malformed += [dict(run_id='bad_inspect_ts', label='clean', source='inspector', ts=value)
                      for value in (None, True, -1, 'now')]
        for event in malformed:
            _append_event('outcomes.jsonl', event)
        tests.append(('outcome loading rejects malformed sources/timestamps and automatic non-fail labels',
                      not any(rid in load_outcomes() for rid in ('bad_inspect_source', 'bad_inspect_auto', 'bad_inspect_ts'))))
        mixed_runs = [dict(one, has_trace=True)] + [dict(one, run_id='unknown_' + str(i), has_trace=False,
                       usage={'coverage': 'none'}) for i in range(10)]
        with patch.dict(globals(), load_runs=lambda **kw: mixed_runs,
                        _detail_for_run=lambda run: {'turns': [{'idx': 1, 'usage': u}], 'miss_diagnosis': []}):
            mixed = aggregate_usage(usage_snap, now=base_now, reg_data={})
        tests.append(('cache coverage counts all runs, including ten without traces',
                      math.isclose(mixed['kpis']['cache_coverage_pct'], 100 / 11)
                      and math.isclose(mixed['cache_summary']['coverage_requests_pct'], 100 / 11)))
        overrides = {'claude': {'weekly_rem_pct': 12, 'window_5h_rem_pct': 1, 'cooldown_until': base_now + 600}}
        with patch.dict(globals(), load_overrides=lambda **kw: overrides):
            effective = aggregate_usage(usage_snap, now=base_now, reg_data={})
        expected_pool = evaluate_all(usage_snap, overrides=overrides, now=base_now)['pools']['claude']
        effective_pool = next(p for p in effective['pool_burn'] if p['pool'] == 'claude')
        tests.append(('pool burn uses the same manual overrides and reactive cooldown as Budget',
                      effective_pool['state'] == expected_pool['state'] == 'COOLDOWN'
                      and effective_pool['weekly_rem_pct'] == 12 and effective_pool['window_5h_rem_pct'] == 1))
        root = os.path.join(td, 'runs')
        os.symlink(os.path.join(root, 'r_one'), os.path.join(root, 'r_alias'))
        alias_rejected = _run_artifact('r_alias', 'trace.jsonl') is None
        os.rename(root, root + '_real')
        os.symlink(root + '_real', root)
        try:
            root_rejected = _run_artifact('r_one', 'trace.jsonl') is None
        finally:
            os.unlink(root)
            os.rename(root + '_real', root)
        tests.append(('artifact access rejects symlinked roots and even in-root run aliases', alias_rejected and root_rejected))
        billing_catalog = dict(catalog, pool_billing={'custom': 'subscription'})
        with patch.dict(globals(), load_prices=lambda: billing_catalog):
            for rid, billing in (('r_subscription', None), ('r_api_key', 'api_key')):
                record_start(run_id=rid, now=base_now - 1, pool='custom', billing_mode=billing)
                record_dispatch(**dict(common, pool='custom'), duration_s=1, exit_code=0, now=base_now,
                                run_id=rid, summary_file=summary_file, billing_mode='api_key')
            billing_catalog['pool_billing']['custom'] = 'api_key'
            billed = {r['run_id']: r for r in load_runs(now=base_now) if r['run_id'].startswith(('r_subscription', 'r_api_key'))}
        tests.append(('historical billing mode is frozen at start despite end/catalog changes',
                      billed['r_subscription']['billing_mode'] == 'subscription' and billed['r_subscription']['cost_cash'] is None
                      and billed['r_api_key']['billing_mode'] == 'api_key' and billed['r_api_key']['cost_cash'] == cost))
        tests.append(('persisted empty billing mode does not inherit later API-key catalog',
                      price_usage(u, 'sonnet', 'custom', billing_mode='', prices=billing_catalog)[1] is None))
        for i, bad in enumerate((float('nan'), float('inf'), -1, True)):
            bad_summary = {'usage': dict.fromkeys(('in_uncached', 'cache_read', 'cache_write', 'in_total', 'out', 'reasoning'), bad),
                           'timing': {'wall_ms': bad, 'model_ms': bad}, 'cost_usd': bad, 'turns': bad}
            with open(summary_file, 'w') as f:
                json.dump(bad_summary, f)  # Deliberately malformed external telemetry.
            rec = record_dispatch(**common, duration_s=bad, exit_code=0, run_id='r_bad_' + str(i),
                                  now=base_now, summary_file=summary_file)
            loaded = next(r for r in load_runs(now=base_now) if r['run_id'] == rec['run_id'])
            tests.append(('invalid counters/timing/prices retain completed end with nulls: ' + repr(bad),
                          rec['ev'] == 'end' and loaded['duration_s'] is None and loaded['cost_usd'] is None
                          and loaded['timing']['wall_ms'] is None and loaded['turns'] is None
                          and all(loaded['usage'][k] is None for k in _USAGE_COUNTERS)
                          and loaded['usage'].get('invalid_counters') is True
                          and loaded['cost_api_eq'] is loaded['cost_cash'] is None
                          and price_usage(u, 'sonnet', 'custom', prices={'models': {'sonnet': dict(input=bad, output=1, cache_read=1, cache_write=1)}}) == (None, None)
                          and bool(json.dumps(loaded, allow_nan=False))))
        with open(_ledger_path()) as f:
            strict_events = [json.loads(line, parse_constant=lambda value: (_ for _ in ()).throw(ValueError(value))) for line in f]
        tests.append(('ledger appends always contain strict JSON, even after malformed summaries', bool(strict_events)))

    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': td}):
        malformed_summary = os.path.join(td, 'summary.json')
        for rid, read in (('bad_cache', -1), ('absent_cache', None)):
            with open(malformed_summary, 'w') as stream:
                json.dump({'usage': dict(u, cache_read=read, cache_write=None)}, stream)
            record_dispatch(agent_id='sonnet', pool='custom', adapter='claude', model='sonnet', thinking='high',
                            preset='quick', mode='write', duration_s=1, exit_code=0, run_id=rid,
                            summary_file=malformed_summary, billing_mode='api_key', now=base_now)
        with patch.dict(globals(), load_prices=lambda: catalog):
            cache_rows = {row['run_id']: row for row in load_runs(now=base_now)}
        invalid_usage = cache_rows['bad_cache']['usage']
        valid_usage = cache_rows['absent_cache']['usage']
        tests.append(('negative cache_read remains explicitly invalid through ledger write/load and cannot price as zero',
                      invalid_usage['cache_read'] is None and invalid_usage.get('invalid_counters') is True
                      and cache_rows['bad_cache']['cost_api_eq'] is cache_rows['bad_cache']['cost_cash'] is None
                      and valid_usage['cache_read'] is valid_usage['cache_write'] is None
                      and 'invalid_counters' not in valid_usage
                      and math.isclose(cache_rows['absent_cache']['cost_api_eq'], 0.00075)
                      and cache_rows['absent_cache']['cost_cash'] == cache_rows['absent_cache']['cost_api_eq']))
        trace = os.path.join(td, 'runs', 'bad_cache', 'trace.jsonl')
        os.makedirs(os.path.dirname(trace))
        with open(trace, 'w') as stream:
            json.dump(dict(ev='turn', idx=1, model='sonnet', usage=dict(u, cache_read=-1)), stream)
            stream.write('\n')
        with patch.dict(globals(), load_prices=lambda: catalog), \
                patch('time.time', return_value=base_now):
            malformed_detail = load_run_detail('bad_cache')
        tests.append(('Run Detail miss-cost pricing cannot discard malformed-counter provenance',
                      malformed_detail['turns'][0]['usage'].get('invalid_counters') is True
                      and malformed_detail['miss_diagnosis'][0]['miss_usd'] is None))

    with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {'AGY_BUDGET_DIR': td}):
        start_cli = ['record-start', '--run-id', 'r_taxonomy_cli', '--agent', 'a', '--role', 'review',
                     '--specialty', 'frontend-ux', '--role-source', 'explicit', '--specialty-source', 'policy']
        end_cli = ['record', '--run-id', 'r_taxonomy_cli', '--agent', 'a', '--pool', 'p', '--adapter', 'pi',
                   '--role', 'review', '--specialty', 'frontend-ux', '--role-source', 'explicit', '--specialty-source', 'policy']
        with patch.object(sys, 'argv', ['agent-budget.py'] + start_cli), redirect_stdout(io.StringIO()):
            start_rc = main()
        with patch.object(sys, 'argv', ['agent-budget.py'] + end_cli):
            end_rc = main()
        events = list(_read_events(_ledger_path()))
        tests.append(('record-start and record CLI accept and persist specialty and source metadata',
                      start_rc == end_rc == 0 and len(events) == 2
                      and all(e.get('role_source') == 'explicit' and e.get('specialty_source') == 'policy'
                              and e.get('specialty') == 'frontend-ux' for e in events)))

    # P1 #1/#5 regressions: neutral exits never auto-fail; role/specialty metadata survives empty end events
    # (in either ledger order) and is persisted on standalone run_id-less records.
    with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {'AGY_BUDGET_DIR': td}):
        meta = dict(agent_id='a', pool='p', adapter='pi', model='m', thinking='high', preset='engineering', mode='write')
        diag_file = os.path.join(td, 'diag.json')
        for rid, diagnosis, code in (('r_killed', 'killed', 137), ('r_canceled', 'canceled', 130), ('r_cancelled', 'cancelled', 143),
                                     ('r_quota_diag', 'quota', 1), ('r_hard_error', 'error', 1)):
            _atomic_write_json(diag_file, {'exit_class': diagnosis})
            record_dispatch(**meta, duration_s=5, exit_code=code, run_id=rid, now=base_now - 100, summary_file=diag_file)
        auto_outcomes = load_outcomes()
        tests.append(('neutral killed/canceled/cancelled/quota exits never write auto-exit fail outcomes',
                      not any(rid in auto_outcomes for rid in ('r_killed', 'r_canceled', 'r_cancelled', 'r_quota_diag'))))
        tests.append(('genuine hard errors still write auto-exit fail outcomes',
                      auto_outcomes.get('r_hard_error', {}).get('label') == 'fail'
                      and auto_outcomes['r_hard_error'].get('source') == 'auto-exit'))

        record_start(run_id='r_meta', now=base_now - 300, pid=os.getpid(), **meta, role='project-coding', role_source='explicit',
                     specialty='backend-systems', specialty_source='policy')
        record_dispatch(**meta, duration_s=5, exit_code=0, run_id='r_meta', now=base_now - 200, role='', specialty='')
        record_start(run_id='r_none', now=base_now - 300, pid=os.getpid(), **meta, role='review', role_source='explicit',
                     specialty='frontend-ux', specialty_source='policy')
        _append_event('ledger.jsonl', dict(version=2, ev='end', run_id='r_none', ts=base_now - 200, agent_id='a', exit_code=0,
                                           exit_class='ok', role=None, role_source=None, specialty=None, specialty_source=None))
        _append_event('ledger.jsonl', dict(version=2, ev='end', run_id='r_late', ts=base_now - 200, agent_id='a', exit_code=0,
                                           exit_class='ok', role='', specialty=None))
        record_start(run_id='r_late', now=base_now - 300, pid=os.getpid(), **meta, role='advisor', role_source='explicit',
                     specialty='data-ops', specialty_source='policy')
        record_dispatch(**meta, duration_s=7, exit_code=0, now=base_now - 90, role='review', role_source='explicit',
                        specialty='frontend-ux', specialty_source='policy')
        record_dispatch(**meta, duration_s=7, exit_code=0, now=base_now - 80, role='write')
        merged_by_id = {r['run_id']: r for r in load_runs(limit=None, now=base_now)}
        standalone_events = [e for e in _read_events(_ledger_path()) if 'run_id' not in e]
        standalone_rows = sorted((r for r in merged_by_id.values() if r['run_id'].startswith('legacy_')), key=lambda r: r['ts'])
        tests.append(('empty end role/specialty never wipes start metadata or leaves contradictory role_source',
                      all(merged_by_id[rid]['role'] == role and merged_by_id[rid]['role_source'] == 'explicit'
                          and merged_by_id[rid]['specialty'] == specialty and merged_by_id[rid]['specialty_source'] == 'policy'
                          for rid, role, specialty in (('r_meta', 'project-coding', 'backend-systems'),
                                                       ('r_none', 'review', 'frontend-ux')))))
        tests.append(('late start fills empty end placeholders without erasing the closed end',
                      merged_by_id['r_late']['role'] == 'advisor' and merged_by_id['r_late']['role_source'] == 'explicit'
                      and merged_by_id['r_late']['specialty'] == 'data-ops' and merged_by_id['r_late']['specialty_source'] == 'policy'
                      and merged_by_id['r_late']['exit_class'] == 'ok' and merged_by_id['r_late']['duration_s'] is None))
        tests.append(('standalone records persist role and role_source like specialty',
                      len(standalone_events) == 2 and standalone_events[0].get('role') == 'review'
                      and standalone_events[0].get('role_source') == 'explicit' and standalone_events[0].get('specialty') == 'frontend-ux'
                      and standalone_events[1].get('role') == 'write' and 'role_source' not in standalone_events[1]
                      and len(standalone_rows) == 2 and standalone_rows[0]['role'] == 'review'
                      and standalone_rows[0]['role_source'] == 'explicit' and standalone_rows[1]['role'] == 'project-coding'
                      and standalone_rows[1]['role_source'] == 'legacy_alias' and standalone_rows[1]['role_raw'] == 'write'))

    # Display-only scoring reads saved custom roles and priors without touching routing state.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': td, 'AGY_ROUTING_CONFIG': os.path.join(td, 'routing.json'),
                                    'AGY_AGENTS_REGISTRY': os.path.join(td, 'agents.json')}):
        policy_file = os.environ['AGY_ROUTING_CONFIG']
        custom_cfg = dict(min_tier=1, deadline_s=45, bad_outcome_usd=0.2,
                          inherit_from='project-coding')
        _atomic_write_json(policy_file, dict(custom_roles={'visual-pass': custom_cfg}))
        registry = dict(agents={'sonnet': dict(route='claude', model='sonnet', pool='claude')},
                        routes={'claude': dict(adapter='claude')})
        _atomic_write_json(os.environ['AGY_AGENTS_REGISTRY'], registry)
        scoring_snap = dict(pools={'claude': dict(is_burn=True)})
        _atomic_write_json(_snapshot_path(), scoring_snap)
        context = _load_scoring_context(scoring_snap, registry)
        tests.append(('display scoring reads custom complexity and inherited role tiers',
                      context['roles']['visual-pass'] == custom_cfg
                      and context['agent_tiers']['sonnet', 'visual-pass'] == 3
                      and context['agent_tiers']['sonnet', 'scout'] == 2
                      and context['burn_pools'] == {'claude'}))
        before_files = {name: (os.stat(os.path.join(td, name)).st_mtime_ns,
                               open(os.path.join(td, name), 'rb').read()) for name in os.listdir(td)}
        scoring_runs = [
            dict(run_id='score_ok', agent_id='sonnet', role='visual-pass', pool='claude', thinking='xhigh',
                 exit_class='ok', timing=dict(timeout_extensions=0), cost_api_eq=0.2,
                 outcome='clean', outcome_source='user'),
            dict(run_id='score_clip', agent_id='sonnet', role='visual-pass', pool='claude', thinking='xhigh',
                 exit_class='timeout_working', cost_api_eq=0.4, outcome='fail', outcome_source='auto-exit'),
            dict(run_id='score_live', agent_id='sonnet', role='visual-pass', pool='claude', thinking='xhigh',
                 exit_class='running', outcome='fail', outcome_source='user'),
        ]
        day = datetime.datetime.fromtimestamp(base_now).date().isoformat()
        for row in scoring_runs:
            row.update(date=day, duration_s=10, quota_hit=False, usage={'coverage': 'none'},
                       has_trace=False, session_mode='', mode='write', specialty='')
        with patch.dict(globals(), load_runs=lambda **kw: scoring_runs):
            display = aggregate_usage(scoring_snap, now=base_now, reg_data=registry)
        display_runs = {r['run_id']: r for r in display['runs']}
        tests.append(('Runs payload exposes per-run complexity, allocation and execution scores without mutating ledger rows',
                      display_runs['score_ok']['complexity_tier'] == 'L1'
                      and display_runs['score_ok']['allocation_fit'] == 'burn_exempt'
                      and display_runs['score_ok']['exec_score'] == 100.0
                      and display_runs['score_clip']['allocation_fit'] == 'timeout_clipped'
                      and display_runs['score_clip']['exec_score'] == 25.0
                      and display_runs['score_live']['exec_score'] is None
                      and all('complexity_tier' not in r for r in scoring_runs)))
        for field in ('agent_stats', 'agent_role_stats', 'role_stats'):
            scoring = display[field][0]['scoring']
            tests.append(('scorecard display scores stay orthogonal to trusted quality: ' + field,
                          scoring['complexity_counts'] == {'L1': 2, 'L2': 0, 'L3': 0, 'L4': 0}
                          and scoring['exec_n'] == 2 and scoring['exec_score'] == 62.5
                          and scoring['reliability_score'] == 60.7
                          and scoring['quality_n'] == 1 and scoring['quality_score'] == 100.0
                          and scoring['allocation_counts']['burn_exempt'] == 1
                          and scoring['allocation_counts']['timeout_clipped'] == 1))
        with patch.dict(globals(), load_runs=lambda **kw: scoring_runs):
            detail = load_run_detail('score_ok')
        tests.append(('Run Detail uses the same read-only custom role, inherited agent tiers and burn snapshot',
                      detail['run']['complexity_tier'] == 'L1'
                      and detail['run']['allocation_fit'] == 'burn_exempt'
                      and detail['run']['exec_score'] == 100.0))
        after_files = {name: (os.stat(os.path.join(td, name)).st_mtime_ns,
                              open(os.path.join(td, name), 'rb').read()) for name in os.listdir(td)}
        tests.append(('scoring aggregation and Run Detail never create or rewrite routing/ledger files',
                      before_files == after_files))
        with patch.dict(globals(), _load_json_safe=lambda *args, **kwargs: {}):
            no_config = _load_scoring_context()
        unknown = fleet_metrics.annotate_runs_scoring(
            [dict(role='custom-role', agent_id='unknown', exit_class='ok')], scoring_context=no_config)[0]
        tests.append(('absent routing and registry configuration leaves display scoring available without writes',
                      unknown['complexity_tier'] == 'L2'
                      and unknown['allocation_fit'] == 'unknown' and unknown['exec_score'] == 90.0
                      and no_config['agent_tiers'] == {}))
        raw_surplus = {'pools': {'claude': {'weekly_rem_pct': 80, 'weekly_resets_at': base_now + 24 * 3600,
                                          'conf': 'high'}}}
        historical_burn = [dict(scoring_runs[0], run_id='auto_burn'),
                           dict(scoring_runs[0], run_id='recorded_no_burn', is_burn=False),
                           dict(scoring_runs[0], run_id='recorded_burn', is_burn=True)]
        with patch.dict(globals(), load_runs=lambda **kw: historical_burn), \
                patch(__name__ + '.evaluate_all', wraps=evaluate_all) as classify_spy:
            surplus_display = aggregate_usage(raw_surplus, now=base_now, reg_data=registry)
        surplus_runs = {r['run_id']: r for r in surplus_display['runs']}
        tests.append(('raw snapshot surplus is classified once and shared by pool-burn and scoring views',
                      'state' not in raw_surplus['pools']['claude'] and classify_spy.call_count == 1
                      and surplus_display['pool_burn'][0]['state'] == 'EXPIRING_SURPLUS'
                      and surplus_runs['auto_burn']['allocation_fit'] == 'burn_exempt'
                      and surplus_runs['recorded_no_burn']['allocation_fit'] == 'overkill'
                      and surplus_runs['recorded_burn']['allocation_fit'] == 'burn_exempt'))
        with patch.dict(globals(), load_runs=lambda **kw: historical_burn,
                        load_overrides=lambda **kw: {'claude': {'window_5h_rem_pct': 1}}):
            paused_display = aggregate_usage(raw_surplus, now=base_now, reg_data=registry)
        paused_runs = {r['run_id']: r for r in paused_display['runs']}
        tests.append(('classified manual cooldown removes inferred burn without overriding recorded run intent',
                      paused_display['pool_burn'][0]['state'] == 'COOLDOWN'
                      and paused_runs['auto_burn']['allocation_fit'] == 'overkill'
                      and paused_runs['recorded_no_burn']['allocation_fit'] == 'overkill'
                      and paused_runs['recorded_burn']['allocation_fit'] == 'burn_exempt'))
        tests.append(('explicit non-burn flag overrides surplus display exemption',
                      _load_scoring_context({'pools': {
                          'paused': {'state': 'EXPIRING_SURPLUS', 'is_burn': False},
                          'surplus': {'state': 'EXPIRING_SURPLUS'}, 'manual': {'burn': True}}}, {})['burn_pools']
                      == {'surplus', 'manual'}))

    # Capability integration: real ledger reads, full-catalog posteriors, no writes.
    import ast
    fleet_capability = _get_fleet_capability()
    grammar_ok = True
    for filename in ('agent-budget.py', 'fleet_capability.py'):
        try:
            with open(os.path.join(SCRIPT_DIR, filename), encoding='utf-8') as source:
                ast.parse(source.read(), filename=filename, feature_version=(3, 9))
        except SyntaxError:
            grammar_ok = False
    tests.append(('capability integration imports and parses with Python 3.9 grammar',
                  grammar_ok and callable(fleet_capability.build_capability_catalog)))

    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': td, 'AGY_ROUTING_CONFIG': os.path.join(td, 'routing.json'),
                                    'AGY_AGENTS_REGISTRY': os.path.join(td, 'agents.json'),
                                    'AGY_PRICES_FILE': os.path.join(td, 'prices.json')}):
        cap_registry = {'agents': {
            'sonnet': dict(model='sonnet', pool='claude'),
            'cap-donor': dict(model='sonnet', pool='claude'),
            'cap-fallback': dict(model='unlisted-capability-model', pool='claude')}, 'routes': {}}
        cap_snap = {'pools': {'claude': {'weekly_rem_pct': 80, 'weekly_resets_at': base_now + 24 * 3600,
                                         'conf': 'high'}}}
        _atomic_write_json(os.environ['AGY_AGENTS_REGISTRY'], cap_registry)
        _atomic_write_json(os.environ['AGY_ROUTING_CONFIG'], {})
        _atomic_write_json(os.environ['AGY_PRICES_FILE'], {'models': {
            'sonnet': dict(input=3, output=15, cache_read=0.3, cache_write=3.75)}})
        _atomic_write_json(_snapshot_path(), cap_snap)
        for aid in cap_registry['agents']:
            for i in range(6):
                rid = 'cap_' + aid + '_' + str(i)
                failed = aid == 'sonnet' and i == 0
                _append_event('ledger.jsonl', dict(version=2, ev='end', run_id=rid,
                    ts=base_now - 120 - i, agent_id=aid, pool='claude', model='sonnet',
                    thinking='high', role='write', specialty='backend-systems', mode='write',
                    duration_s=40, exit_class='error' if failed else 'ok', exit_code=1 if failed else 0,
                    usage=dict(in_total=1000, in_uncached=1000, cache_read=0, cache_write=0,
                               out=100, coverage='full')))
                record_outcome(rid, 'fail' if failed else 'clean', source='user', now=base_now)
        cap_context = _load_scoring_context(cap_snap, cap_registry)
        tests.append(('scoring context retains legacy keys and exports curated profiles plus raw registry agents',
                      {'roles', 'agent_tiers', 'burn_pools'}.issubset(cap_context)
                      and cap_context['agents'] == cap_registry['agents']
                      and cap_context['profiles'] == _load_json_safe(os.path.join(PLUGIN_ROOT, 'defaults', 'routing.json'), {})['agent_profiles']
                      and [fleet_capability.structural_slice_prior(cap_context, aid, 'high', 'project-coding', '', 'L3')['profile_source']
                           for aid in cap_registry['agents']] == ['curated', 'donor', 'fallback']))

        _atomic_write_json(os.environ['AGY_ROUTING_CONFIG'], {'agent_profiles': {
            'cap-fallback': {'baseline_mode': 'preset', 'preset_tier': 3, 'specialty_authorities': ['backend-systems']},
            'sonnet': {'baseline_mode': 'preset', 'preset_tier': 1}}})
        override_before = open(os.environ['AGY_ROUTING_CONFIG'], 'rb').read()
        with patch(__name__ + '._atomic_write_json', side_effect=AssertionError('scoring is read-only')):
            override_context = _load_scoring_context(cap_snap, cap_registry)
        tests.append(('Round-2 scoring context keeps pristine curated donor profiles separate from effective overrides',
                      override_context['curated_profiles'] == cap_context['curated_profiles']
                      and 'cap-fallback' not in override_context['curated_profiles']
                      and override_context['profiles']['cap-fallback']['_profile_source'] == 'user'))
        donor_prior = fleet_capability.structural_slice_prior(
            override_context, 'cap-donor', '', 'project-coding', '', 'L3')
        tests.append(('Round-2 same-model donors use curated priors, never another agent user override',
                      override_context['profiles']['sonnet']['roles']['project-coding'] == 1
                      and donor_prior['profile_source'] == 'donor' and donor_prior['structural_tier'] == 3))
        override_prior = fleet_capability.structural_slice_prior(
            override_context, 'cap-fallback', '', 'project-coding', 'backend-systems', 'L3')
        tests.append(('Wave-1 scoring context exports effective user profiles and role tiers',
                      override_context['profiles']['cap-fallback']['_profile_source'] == 'user'
                      and override_context['agent_tiers']['cap-fallback', 'project-coding'] == 3
                      and override_context['profiles']['cap-fallback']['specialty_authorities'] == ['backend-systems']))
        tests.append(('Wave-1 effective user profile reaches capability structural priors',
                      override_prior['profile_source'] == 'user' and override_prior['structural_tier'] == 3
                      and override_prior['is_authority']))
        tests.append(('Wave-1 scoring profile reads never rewrite policy',
                      open(os.environ['AGY_ROUTING_CONFIG'], 'rb').read() == override_before))
        with patch(__name__ + '._load_sibling_module', return_value=None):
            fallback_context = _load_scoring_context(cap_snap, cap_registry)
        tests.append(('Wave-1 unavailable routing module retains graceful default profiles',
                      fallback_context['profiles'] == _load_json_safe(
                          os.path.join(PLUGIN_ROOT, 'defaults', 'routing.json'), {})['agent_profiles']
                      and fallback_context['agents'] == cap_registry['agents']))
        _atomic_write_json(os.environ['AGY_ROUTING_CONFIG'], {})
        def cap_file_state():
            state = {}
            for root, _, names in os.walk(td):
                for name in names:
                    path = os.path.join(root, name)
                    with open(path, 'rb') as source:
                        state[os.path.relpath(path, td)] = (os.stat(path).st_mtime_ns, source.read())
            return state

        cap_before = cap_file_state()
        with patch('time.time', return_value=base_now), \
                patch(__name__ + '.load_runs', wraps=load_runs) as run_spy, \
                patch.object(fleet_capability, 'build_capability_catalog', wraps=fleet_capability.build_capability_catalog) as cat_spy, \
                patch(__name__ + '._atomic_write_json') as json_write_spy, \
                patch(__name__ + '._append_event') as event_write_spy:
            cap_display = aggregate_usage(cap_snap, now=base_now, reg_data=cap_registry)
            aggregate_once = (run_spy.call_count == cat_spy.call_count == 1
                              and run_spy.call_args.kwargs == dict(limit=None, now=base_now, infer_legacy_roles=True)
                              and len(cat_spy.call_args.args[0]) == 18)
            run_spy.reset_mock()
            cat_spy.reset_mock()
            cap_filtered = aggregate_usage(cap_snap, outcome='fail', now=base_now, reg_data=cap_registry)
            filter_once = run_spy.call_count == cat_spy.call_count == 1 and len(cat_spy.call_args.args[0]) == 18
            run_spy.reset_mock()
            cat_spy.reset_mock()
            cap_detail = load_run_detail('cap_sonnet_0')
            detail_once = (run_spy.call_count == cat_spy.call_count == 1
                           and run_spy.call_args.kwargs == dict(limit=None, days=14, now=base_now, infer_legacy_roles=True)
                           and len(cat_spy.call_args.args[0]) == 18)
            no_write_calls = not json_write_spy.called and not event_write_spy.called
        tests.append(('aggregate_usage and Run Detail load runs and build the unfiltered catalog exactly once',
                      aggregate_once and filter_once and detail_once))
        tests.append(('capability aggregation and detail create or modify zero ledger/config/artifact files',
                      no_write_calls and cap_file_state() == cap_before))

        def valid_cap_axes(axes):
            return all({'n', 'w_sum', 'mean', 'lo90', 'hi90', 'delta_pp', 'ci90_pp', 'p0',
                        'alpha0', 'beta0', 'alpha', 'beta'}.issubset(axes.get(name, {}))
                       and axes[name]['alpha0'] > 0 and axes[name]['beta0'] > 0
                       and axes[name]['alpha'] > 0 and axes[name]['beta'] > 0
                       and axes[name]['lo90'] <= axes[name]['mean'] <= axes[name]['hi90']
                       for name in ('exec', 'quality', 'timely'))

        tests.append(('all Runs and Run Detail payloads include valid capability and legacy scoring fields',
                      len(cap_display['runs']) == 18
                      and all(valid_cap_axes(r['capability']['axes']) and r['capability']['axes']['exec']['n'] == 6
                              and {'complexity_tier', 'allocation_fit', 'exec_score'}.issubset(r)
                              for r in cap_display['runs'])
                      and valid_cap_axes(cap_detail['run']['capability']['axes'])))
        for field, keys in (('agent_stats', ('agent_id', 'thinking')),
                            ('agent_role_stats', ('agent_id', 'thinking', 'role')),
                            ('role_stats', ('role',))):
            legacy_rows = fleet_metrics.aggregate_efficiency(cap_display['runs'], keys, scoring_context=cap_context)
            tests.append(('capability augments valid group axes without changing any legacy scoring keys: ' + field,
                          bool(cap_display[field])
                          and all(row['scoring'] == legacy['scoring']
                                  and valid_cap_axes(row['capability']['axes'])
                                  and valid_cap_axes(row['capability']['standardized_mix']['axes'])
                                  and row['capability']['terminal_runs'] == row['terminal_runs']
                                  and row['capability']['evidence']['exec_n'] == row['terminal_runs']
                                  for row, legacy in zip(cap_display[field], legacy_rows))))
        cap_unfiltered_run = next(r for r in cap_display['runs'] if r['run_id'] == 'cap_sonnet_0')
        tests.append(('outcome=fail filtering preserves the full slice posterior on every run',
                      len(cap_filtered['runs']) == 1
                      and cap_filtered['runs'][0]['capability'] == cap_unfiltered_run['capability']
                      and cap_filtered['runs'][0]['capability']['axes']['exec']['n'] == 6))
        for field in ('agent_stats', 'agent_role_stats'):
            full_row = next(row for row in cap_display[field] if row['agent_id'] == 'sonnet')
            filtered_cap = cap_filtered[field][0]['capability']
            tests.append(('outcome=fail preserves unfiltered slice axes and matched economics: ' + field,
                          filtered_cap['axes'] == full_row['capability']['axes']
                          and full_row['capability']['economics']['matched_eff'] is not None
                          and full_row['capability']['economics']['peer_agents'] >= 2
                          and filtered_cap['economics']['matched_eff'] == full_row['capability']['economics']['matched_eff']))
        tests.append(('Run Detail matches 14d Scorecard posterior and classified expiring surplus, not n=1',
                      cap_display['pool_burn'][0]['state'] == 'EXPIRING_SURPLUS'
                      and cap_detail['run']['capability'] == cap_unfiltered_run['capability']
                      and cap_detail['run']['capability']['axes'] == next(row for row in cap_display['agent_stats']
                          if row['agent_id'] == 'sonnet')['capability']['axes']))
        empty_display = aggregate_usage(cap_snap, role='no-such-role', now=base_now, reg_data=cap_registry)
        tests.append(('empty capability group lookups and missing Run Detail degrade safely',
                      all(empty_display[field] == [] for field in ('runs', 'agent_stats', 'agent_role_stats', 'role_stats'))
                      and load_run_detail('cap_missing') is None))

    # Slice 2A: legacy role backfill from mode/preset, plus role_stats / role_source_counts telemetry.
    with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {'AGY_BUDGET_DIR': td}):
        for idx, (mode, preset, stale) in enumerate((('read-only', 'quick', ''), ('read-only', 'ephemeral', ''),
                                                     ('write', 'engineering', ''), ('write', '', 'explicit'),
                                                     ('read-only', 'engineering', ''))):
            event = dict(version=1, ts=base_now - 500 + idx * 100, agent_id='old', pool='p', adapter='pi',
                         model='m', thinking='low', mode=mode, preset=preset, duration_s=5 + idx, exit_code=0)
            if stale:
                event['role_source'] = stale  # Stale recorded provenance must not survive inference.
            _append_event('ledger.jsonl', event)
        record_start(run_id='r_explicit', now=base_now - 90, pid=os.getpid(), agent_id='a', pool='p', adapter='pi',
                     model='m', thinking='high', preset='quick', mode='read-only', role='scout', role_source='explicit')
        legacy_rows = load_runs(limit=None, now=base_now, infer_legacy_roles=True)
        default_legacy_rows = load_runs(limit=None, now=base_now)
        legacy_only = sorted((r for r in legacy_rows if r['run_id'].startswith('legacy_')), key=lambda r: r['ts'])
        tests.append(('legacy rows backfill deterministic roles from mode and preset',
                      [(r['role'], r['role_source']) for r in legacy_only]
                      == [('scout', 'legacy_inferred'), ('review', 'legacy_inferred'),
                          ('project-coding', 'legacy_inferred'), ('project-coding', 'legacy_inferred'),
                          ('', 'unlabeled')]))
        tests.append(('legacy inference overrides stale recorded role_source but never touches modern explicit rows',
                      next(r for r in legacy_rows if r['run_id'] == 'r_explicit')['role_source'] == 'explicit'))
        tests.append(('default load_runs never infers and synthesized markers never leak',
                      all(r['role'] == '' and r['role_source'] == 'unlabeled' for r in default_legacy_rows
                          if r['run_id'].startswith('legacy_'))
                      and all('_synthesized_legacy' not in r for r in legacy_rows + default_legacy_rows)))
        usage2 = aggregate_usage({'pools': {}}, days=14, now=base_now, reg_data={})
        tests.append(('usage payload exposes per-role scorecards and role_source counts additively',
                      [(s['role'], s['runs']) for s in usage2['role_stats']]
                      == [('project-coding', 2), ('scout', 2), ('', 1), ('review', 1)]
                      and usage2['role_source_counts'] == {'legacy_inferred': 4, 'unlabeled': 1, 'explicit': 1}
                      and all(key in usage2 for key in ('dates', 'kpis', 'matrix', 'pool_burn', 'cache_summary', 'runs',
                                                        'agent_stats', 'agent_role_stats', 'role_facets', 'specialty_facets'))))
        tests.append(('per-role scorecards count legacy_inferred provenance without claiming explicit rows',
                      {s['role']: s['legacy_inferred_count'] for s in usage2['role_stats']}
                      == {'project-coding': 2, 'scout': 1, '': 0, 'review': 1}
                      and bool(json.dumps({'role_stats': usage2['role_stats'],
                                           'role_source_counts': usage2['role_source_counts']}, allow_nan=False))))
        scout_only = aggregate_usage({'pools': {}}, role='scout', days=14, now=base_now, reg_data={})
        tests.append(('inferred legacy roles are addressable through the canonical role filter',
                      scout_only['kpis']['runs'] == 2
                      and scout_only['role_source_counts'] == {'legacy_inferred': 1, 'explicit': 1}))

    with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {'AGY_BUDGET_DIR': td}):
        common = dict(agent_id='a', pool='p', adapter='pi', model='m', thinking='high',
                      preset='quick', mode='read-only', exit_code=0)
        _append_event('ledger.jsonl', dict(version=2, ev='end', run_id='legacy_123', ts=base_now - 300,
                                           role='', _synthesized_legacy=True, **common))
        _append_event('ledger.jsonl', dict(version=1, ts=base_now - 200, role='bad role', **common))
        _append_event('ledger.jsonl', dict(version=1, ts=base_now - 100, role=None, **common))
        inferred_boundary = load_runs(limit=None, now=base_now, infer_legacy_roles=True)
        default_boundary = load_runs(limit=None, now=base_now)
        tests.append(('only synthesized originally blank roles infer; valid legacy IDs and invalid roles stay exact',
                      next(r for r in inferred_boundary if r['run_id'] == 'legacy_123')['role_source'] == 'unlabeled'
                      and any(r['role'] == '' and r['role_source'] == 'invalid' for r in inferred_boundary)
                      and sum(r['role_source'] == 'legacy_inferred' and r['role'] == 'scout'
                              for r in inferred_boundary) == 1
                      and all(r['role_source'] != 'legacy_inferred' for r in default_boundary)))
        tests.append(('synthesized legacy boundary markers never leak into returned rows',
                      all('_synthesized_legacy' not in r for r in inferred_boundary + default_boundary)))

    # Canonical cache-only cooldown helper (P0.2)
    _now2 = base_now
    _fresh_snap = {"collected_at": _now2 - 10, "pools": {
        "claude": {"pool": "claude", "window_5h_rem_pct": 0.0, "fetched_at": _now2 - 5},
        "gpt-pi": {"pool": "gpt-pi", "shared_account_with": "gpt-omp", "window_5h_rem_pct": 90.0, "fetched_at": _now2 - 5},
        "gpt-omp": {"pool": "gpt-omp", "shared_account_with": "gpt-pi", "window_5h_rem_pct": 1.0, "fetched_at": _now2 - 5},
    }}
    _stale_snap = {"collected_at": _now2 - 10000, "pools": {
        "claude": {"pool": "claude", "window_5h_rem_pct": 0.0, "fetched_at": _now2 - 10000},
    }}
    tests.append(('pool_cooldown_state flags fresh exhausted pool and canonicalizes pi->gpt-pi',
                  pool_cooldown_state("claude", now=_now2, snap=_fresh_snap, overrides={}).get("cooled") is True
                  and pool_cooldown_state("pi", now=_now2, snap=_fresh_snap, overrides={}).get("pool") == "gpt-pi"))
    tests.append(('pool_cooldown_state shared GPT alias propagates cooldown',
                  pool_cooldown_state("gpt-pi", now=_now2, snap=_fresh_snap, overrides={}).get("cooled") is True
                  and pool_cooldown_state("omp", now=_now2, snap=_fresh_snap, overrides={}).get("cooled") is True))
    tests.append(('pool_cooldown_state stale snapshot never cools',
                  pool_cooldown_state("claude", now=_now2, snap=_stale_snap, overrides={}).get("cooled") is False))
    tests.append(('pool_cooldown_state override cools independently of stale snapshot',
                  pool_cooldown_state("claude", now=_now2, snap=_stale_snap, overrides={"claude": {"cooldown_until": _now2 + 600}}).get("cooled") is True
                  and pool_cooldown_state("claude", now=_now2, snap=_stale_snap, overrides={"claude": {"window_5h_rem_pct": 1.0}}).get("cooled") is True
                  and pool_cooldown_state("claude", now=_now2, snap=_stale_snap, overrides={"claude": {"weekly_rem_pct": 1.0, "weekly_resets_at": _now2 - 10}}).get("cooled") is False))
    _indep_snap = {"collected_at": _now2 - 10, "pools": {
        "claude": {"pool": "claude", "window_5h_rem_pct": 0.0, "fetched_at": _now2 - 5},
        "gpt-pi": {"pool": "gpt-pi", "window_5h_rem_pct": 1.0, "email_hint": "a@example.com", "plan_type": "plus", "weekly_resets_at": _now2 + 3600, "fetched_at": _now2 - 5},
        "gpt-omp": {"pool": "gpt-omp", "window_5h_rem_pct": 90.0, "email_hint": "b@example.com", "plan_type": "plus", "weekly_resets_at": _now2 + 7200, "fetched_at": _now2 - 5},
    }}
    tests.append(('independent GPT accounts do not propagate cooldown (gpt-pi cooled, gpt-omp healthy)',
                  pool_cooldown_state("gpt-pi", now=_now2, snap=_indep_snap, overrides={}).get("cooled") is True
                  and pool_cooldown_state("gpt-omp", now=_now2, snap=_indep_snap, overrides={}).get("cooled") is False
                  and pool_cooldown_state("omp", now=_now2, snap=_indep_snap, overrides={}).get("cooled") is False
                  and all_focus_pools_cooled(["claude", "omp"], now=_now2, snap=_indep_snap, overrides={}) is False))
    _dedup_snap = {"collected_at": _now2 - 10, "pools": {
        "gpt-pi": {"pool": "gpt-pi", "window_5h_rem_pct": 90.0, "email_hint": "same@example.com", "plan_type": "plus", "weekly_resets_at": _now2 + 3600, "fetched_at": _now2 - 5},
        "gpt-omp": {"pool": "gpt-omp", "window_5h_rem_pct": 1.0, "email_hint": "same@example.com", "plan_type": "plus", "weekly_resets_at": _now2 + 3600, "fetched_at": _now2 - 5},
    }}
    tests.append(('deduplicate-detected shared GPT account propagates cooldown',
                  pool_cooldown_state("gpt-pi", now=_now2, snap=_dedup_snap, overrides={}).get("cooled") is True
                  and pool_cooldown_state("gpt-omp", now=_now2, snap=_dedup_snap, overrides={}).get("cooled") is True
                  and "shared_account_with" not in _dedup_snap["pools"]["gpt-omp"]))
    _undated_snap = {"collected_at": _now2 - 10, "pools": {
        "claude": {"pool": "claude", "exhausted": True},
    }}
    tests.append(('fresh aggregate snapshot with missing per-pool fetched_at never relaxes focus (active override still applies)',
                  pool_cooldown_state("claude", now=_now2, snap=_undated_snap, overrides={}).get("cooled") is False
                  and all_focus_pools_cooled(["claude"], now=_now2, snap=_undated_snap, overrides={}) is False
                  and pool_cooldown_state("claude", now=_now2, snap=_undated_snap, overrides={"claude": {"cooldown_until": _now2 + 600}}).get("cooled") is True))
    tests.append(('all_focus_pools_cooled requires every pool cooled',
                  all_focus_pools_cooled(["claude"], now=_now2, snap=_fresh_snap, overrides={}) is True
                  and all_focus_pools_cooled(["claude", "gpt-pi"], now=_now2, snap={"collected_at": _now2 - 10, "pools": {"claude": {"window_5h_rem_pct": 0.0, "fetched_at": _now2 - 5}, "gpt-pi": {"window_5h_rem_pct": 90.0, "fetched_at": _now2 - 5}, "gpt-omp": {"window_5h_rem_pct": 90.0, "fetched_at": _now2 - 5}}}, overrides={}) is False
                  and all_focus_pools_cooled([], now=_now2, snap=_fresh_snap, overrides={}) is False))

    # T128: per-pool freshness, raw cooldown invalidation, refresh_pending, candidate_view & notices.
    _t = base_now
    _fresh_kimi = lambda ts: {"pool": "kimi", "weekly_rem_pct": 70.0, "weekly_resets_at": _t + 5 * 86400,
                              "window_5h_rem_pct": 90.0, "window_5h_resets_at": _t + 3 * 3600,
                              "fetched_at": ts, "conf": "high"}
    _cv_snap = {"collected_at": _t - 30, "refreshed_pools": ["kimi", "claude", "muse", "grok"], "pools": {
        "kimi": {"pool": "kimi", "weekly_rem_pct": 80.0, "weekly_resets_at": _t + 24 * 3600, "conf": "high", "fetched_at": _t - 30},
        "claude": {"pool": "claude", "window_5h_rem_pct": 0.0, "window_5h_resets_at": _t + 7200, "weekly_rem_pct": 50.0,
                   "weekly_resets_at": _t + 4 * 86400, "conf": "high", "fetched_at": _t - 30},
        "muse": {"pool": "muse", "weekly_rem_pct": 90.0, "weekly_resets_at": _t + 120 * 3600, "conf": "high", "fetched_at": _t - 30},
        "grok": {"pool": "grok", "window_5h_rem_pct": 10.0, "window_5h_resets_at": _t + 3600, "conf": "high", "fetched_at": _t - 30},
    }}
    _cv_reg = {"agents": {"grok-a": {"pool": "grok"}, "opus": {"pool": "claude"}, "muse-a": {"pool": "muse"},
                          "k3": {"pool": "kimi"}, "ghost": {"pool": "kimi-x"}},
               "roster_order": ["grok-a", "opus", "muse-a", "k3"]}
    _cv = candidate_view(_cv_snap, {}, _cv_reg, None, raw_overrides={}, now=_t)
    _cv_focus = candidate_view(_cv_snap, {}, _cv_reg, ("session", ["kimi"], None), raw_overrides={}, now=_t)
    _cv_exclude = candidate_view(
        _cv_snap, {}, _cv_reg, ("session", ["kimi", "grok"], None, "exclude"), raw_overrides={}, now=_t
    )
    tests.append(("candidate_view projects universal expiring/cooled/pending pools, tiered eligible workers and next deadline",
                  _cv["expiring_pools"] == ["kimi"] and _cv["cooled_pools"] == ["claude"]
                  and _cv["refresh_pending_pools"] == [] and _cv["stale"] is False and _cv["stale_reason"] == "fresh"
                  and _cv["eligible_workers"][:3] == ["k3", "muse-a", "ghost"] and _cv["eligible_workers"][-1] == "grok-a"
                  and "opus" not in _cv["eligible_workers"]
                  and _cv["next_relevant_deadline"] == _t + 3600
                  and _cv["pools"]["claude"]["next_deadline_at"] == _t + 7200
                  and _cv["pools"]["claude"]["cooled"] is True and _cv["pools"]["claude"]["agents"] == ["opus"]
                  and _cv["pools"]["grok"]["state"] == "CONSERVE" and _cv["evaluated_at"] == _t
                  and _cv_focus["expiring_pools"] == ["kimi"] and _cv_focus["eligible_workers"] == ["k3"]
                  and _cv_focus["pools"]["muse"]["focus_allowed"] is False
                  and _cv_focus["focus_pool"] == ("session", ["kimi"], None)
                  and json.dumps(_sanitize_telemetry(_cv), allow_nan=False) is not None))
    tests.append((
        "candidate_view session exclude exposes focus_rule, filters eligible workers and keeps unknown pools eligible",
        _cv_exclude["focus_pool"] is None
        and _cv_exclude["focus_rule"] == {"scope": "session", "mode": "exclude", "agents": ["kimi", "grok"], "expires_at": None}
        and _cv_exclude["eligible_workers"] == ["muse-a", "ghost"]
        and _cv_exclude["pools"]["kimi"]["focus_allowed"] is False
        and _cv_exclude["pools"]["grok"]["focus_allowed"] is False
        and _cv_exclude["pools"]["muse"]["focus_allowed"] is True,
    ))
    _pend_snap = {"collected_at": _t - 30, "pools": dict(_cv_snap["pools"], glm={
        "pool": "glm", "weekly_rem_pct": 1.0, "weekly_resets_at": _t - 100, "fetched_at": _t - 1000})}
    _cv_pend = candidate_view(_pend_snap, {}, {"agents": {"g": {"pool": "glm"}}, "roster_order": ["g"]}, None, now=_t)
    tests.append(("per-pool fetched_at before an elapsed reset marks refresh_pending, stale view and ↻pending brief",
                  _cv_pend["refresh_pending_pools"] == ["glm"] and _cv_pend["stale"] is True
                  and _cv_pend["stale_reason"] == "reset_elapsed" and "g" not in _cv_pend["eligible_workers"]
                  and "↻pending:glm" in render_budget_brief(evaluate_all(_pend_snap, now=_t))
                  and "↻pending" not in render_budget_brief(evaluate_all(_cv_snap, now=_t))))

    _cd_snap = {"collected_at": _t - 30, "pools": {"kimi": {"pool": "kimi", "fetched_at": _t - 30},
                                                    "gpt-pi": {"pool": "gpt-pi", "fetched_at": _t - 30}}}
    tests.append(("raw elapsed overrides.json cooldown_until triggers cooldown_elapsed refresh (canonical keys, grace, backward compat)",
                  snapshot_needs_refresh(_cd_snap, now=_t, raw_overrides={"kimi": {"cooldown_until": _t - 10}}) == (True, "cooldown_elapsed")
                  and snapshot_needs_refresh(_cd_snap, now=_t, raw_overrides={"pi": {"cooldown_until": _t - 10}}) == (True, "cooldown_elapsed")
                  and snapshot_needs_refresh(_cd_snap, now=_t) == (False, "fresh")
                  and snapshot_needs_refresh(_cd_snap, now=_t, raw_overrides={"kimi": {"cooldown_until": _t - 4}}) == (False, "fresh")
                  and snapshot_needs_refresh(_cd_snap, now=_t, raw_overrides={"kimi": {"cooldown_until": _t + 600}}) == (False, "fresh")
                  and snapshot_needs_refresh(_cd_snap, now=_t, raw_overrides={"kimi": {"cooldown_until": _t - 40}}) == (False, "fresh")
                  and snapshot_needs_refresh(_cd_snap, now=_t, raw_overrides={"kimi": {"cooldown_until": float("nan")}}) == (False, "fresh")
                  and snapshot_needs_refresh(_cd_snap, now=_t, raw_overrides={"absent": {"cooldown_until": _t - 10}}) == (True, "cooldown_elapsed")
                  and snapshot_needs_refresh(dict(_cd_snap, collected_at=_t - 2), now=_t, raw_overrides={"absent": {"cooldown_until": _t - 10}}) == (False, "fresh")
                  and pool_refresh_pending("kimi", _cd_snap["pools"]["kimi"], {"kimi": {"cooldown_until": _t - 10}}, now=_t) is True
                  and pool_refresh_pending("kimi", _cd_snap["pools"]["kimi"], None, now=_t) is False
                  and pool_refresh_pending("gpt-omp", {"shared_account_with": "gpt-pi", "fetched_at": _t - 30},
                                           {"gpt-pi": {"cooldown_until": _t - 10}}, now=_t) is True))
    _inv_rec = {"pool": "kimi", "window_5h_rem_pct": 90.0, "reset_credits_count": 1, "reset_credits_soonest": _t + 10 * 3600,
                "conf": "high", "fetched_at": _t - 1000}
    _inv_snap = {"collected_at": _t - 30, "pools": {"kimi": _inv_rec}}
    _inv_raw = {"kimi": {"cooldown_until": _t - 100}}
    _inv_ev = evaluate_all(_inv_snap, overrides={}, raw_overrides=_inv_raw, now=_t)
    _inv_cv = candidate_view(_inv_snap, {}, {"agents": {"k3": {"pool": "kimi"}}}, None, raw_overrides=_inv_raw, now=_t)
    tests.append(("refresh_pending after just-elapsed raw cooldown stays COOLDOWN, never EXPIRING_SURPLUS (recovery unconfirmed)",
                  evaluate_all(_inv_snap, overrides={}, now=_t)["pools"]["kimi"]["state"] == "EXPIRING_SURPLUS"
                  and _inv_ev["pools"]["kimi"]["refresh_pending"] is True and _inv_ev["pools"]["kimi"]["state"] == "COOLDOWN"
                  and _inv_ev["pools"]["kimi"]["recovery_unconfirmed"] is True
                  and _inv_cv["expiring_pools"] == [] and _inv_cv["refresh_pending_pools"] == ["kimi"]
                  and _inv_cv["stale_reason"] == "cooldown_elapsed" and _inv_cv["eligible_workers"] == []))

    # --- Audit P1 #1: unconfirmed elapsed cooldowns / stale pre-cooldown snapshots are not exhaustion ---
    _uc_snap = {"collected_at": _t - 10, "pools": {"claude": {"state": "COOLDOWN", "recovery_unconfirmed": True, "fetched_at": _t - 5}}}
    _uc_live = {"collected_at": _t - 10, "pools": {"claude": {"state": "COOLDOWN", "recovery_unconfirmed": True,
                                                            "cooldown_until": _t + 600, "fetched_at": _t - 5}}}
    tests.append(("audit P1#1: recovery_unconfirmed synthetic COOLDOWN is not positive cooldown exhaustion",
                  pool_cooldown_state("claude", now=_t, snap=_uc_snap, overrides={}).get("cooled") is False
                  and pool_cooldown_state("claude", now=_t, snap=_uc_snap, overrides={}).get("source") == "snapshot_unconfirmed"
                  and all_focus_pools_cooled(["claude"], now=_t, snap=_uc_snap, overrides={}) is False
                  and pool_cooldown_state("claude", now=_t, snap=_uc_snap, overrides={"claude": {"cooldown_until": _t + 600}}).get("cooled") is True
                  and pool_cooldown_state("claude", now=_t, snap=_uc_live, overrides={}).get("cooled") is True))
    _pre_snap = {"collected_at": _t - 10, "pools": {"claude": {"exhausted": True, "window_5h_rem_pct": 0.0,
                                                             "window_5h_resets_at": _t + 3600, "fetched_at": _t - 200}}}
    tests.append(("audit P1#1: snapshot fetched before an elapsed raw override cooldown never counts as exhausted",
                  pool_cooldown_state("claude", now=_t, snap=_pre_snap, overrides={}).get("cooled") is True
                  and pool_cooldown_state("claude", now=_t, snap=_pre_snap, overrides={"claude": {"cooldown_until": _t - 60}}).get("cooled") is False
                  and all_focus_pools_cooled(["claude"], now=_t, snap=_pre_snap, overrides={"claude": {"cooldown_until": _t - 60}}) is False
                  and pool_cooldown_state("claude", now=_t, snap=_pre_snap, overrides={"claude": {"cooldown_until": _t - 250}}).get("cooled") is True))
    _ev_uc = evaluate_all({"collected_at": _t - 30, "pools": {"kimi": dict(_inv_rec, window_5h_rem_pct=50.0, fetched_at=_t - 200)}},
                          overrides={}, raw_overrides=_inv_raw, now=_t)
    _ev_uc_forced = {k: {kk: vv for kk, vv in v.items() if kk != "recovery_unconfirmed"} for k, v in _ev_uc["pools"].items()}
    tests.append(("audit P1#1: evaluate_all keeps safety COOLDOWN but its classified pools never relax focus",
                  _ev_uc["pools"]["kimi"]["state"] == "COOLDOWN" and _ev_uc["pools"]["kimi"].get("recovery_unconfirmed") is True
                  and all_focus_pools_cooled(["kimi"], now=_t, snap={"collected_at": _t - 30, "pools": _ev_uc["pools"]},
                                             overrides={}) is False
                  and all_focus_pools_cooled(["kimi"], now=_t, snap={"collected_at": _t - 30, "pools": _ev_uc_forced},
                                             overrides={}) is True))
    _sh_stale_snap = {"collected_at": _t - 5, "pools": {
        "gpt-pi": {"pool": "gpt-pi", "shared_account_with": "gpt-omp", "exhausted": True, "state": "COOLDOWN",
                   "window_5h_rem_pct": 0.0, "window_5h_resets_at": _t + 3600, "fetched_at": _t - 100},
        "gpt-omp": {"pool": "gpt-omp", "shared_account_with": "gpt-pi", "exhausted": True, "state": "COOLDOWN",
                    "window_5h_rem_pct": 0.0, "window_5h_resets_at": _t + 3600, "fetched_at": _t - 100},
    }}
    _sh_dedup_stale_snap = {"collected_at": _t - 5, "pools": {
        "gpt-pi": {"pool": "gpt-pi", "email_hint": "same@example.com", "plan_type": "plus", "weekly_resets_at": _t + 3600,
                   "exhausted": True, "window_5h_rem_pct": 0.0, "window_5h_resets_at": _t + 3600, "fetched_at": _t - 100},
        "gpt-omp": {"pool": "gpt-omp", "email_hint": "same@example.com", "plan_type": "plus", "weekly_resets_at": _t + 3600,
                    "exhausted": True, "window_5h_rem_pct": 0.0, "window_5h_resets_at": _t + 3600, "fetched_at": _t - 100},
    }}
    _sh_recovered_snap = {"collected_at": _t - 2, "pools": {
        "gpt-pi": dict(_sh_stale_snap["pools"]["gpt-pi"]),
        "gpt-omp": {"pool": "gpt-omp", "shared_account_with": "gpt-pi", "exhausted": False,
                    "window_5h_rem_pct": 85.0, "window_5h_resets_at": _t + 3600, "fetched_at": _t - 5},
    }}
    _sh_el_ov = {"gpt-pi": {"cooldown_until": _t - 10}}
    _sh_act_ov = {"gpt-pi": {"cooldown_until": _t + 600}}
    tests.append(("audit R2 P1: shared GPT peer pre-cooldown snapshot never propagates stale exhaustion after elapsed override",
                  pool_cooldown_state("pi", now=_t, snap=_sh_stale_snap, overrides=_sh_el_ov)
                  == {"pool": "gpt-pi", "cooled": False, "known": False, "source": "snapshot_unconfirmed",
                      "reason": "recovery after elapsed cooldown unconfirmed"}
                  and pool_cooldown_state("gpt-omp", now=_t, snap=_sh_stale_snap, overrides=_sh_el_ov)
                  == {"pool": "gpt-omp", "cooled": False, "known": False, "source": "snapshot_unconfirmed",
                      "reason": "recovery after elapsed cooldown unconfirmed"}
                  and all_focus_pools_cooled(["pi"], now=_t, snap=_sh_stale_snap, overrides=_sh_el_ov) is False
                  and all_focus_pools_cooled(["omp"], now=_t, snap=_sh_stale_snap, overrides=_sh_el_ov) is False
                  and pool_cooldown_state("omp", now=_t, snap=_sh_dedup_stale_snap, overrides=_sh_el_ov).get("cooled") is False
                  and pool_cooldown_state("omp", now=_t, snap=_sh_dedup_stale_snap, overrides=_sh_el_ov).get("source") == "snapshot_unconfirmed"
                  and pool_cooldown_state("pi", now=_t, snap=_sh_stale_snap, overrides=_sh_act_ov).get("cooled") is True
                  and pool_cooldown_state("gpt-omp", now=_t, snap=_sh_stale_snap, overrides=_sh_act_ov).get("cooled") is True
                  and pool_cooldown_state("pi", now=_t, snap=_sh_recovered_snap, overrides=_sh_el_ov)
                  == {"pool": "gpt-pi", "cooled": False, "known": True, "source": "snapshot",
                      "reason": "pool fresh and not exhausted"}
                  and pool_cooldown_state("gpt-omp", now=_t, snap=_sh_recovered_snap, overrides=_sh_el_ov)
                  == {"pool": "gpt-omp", "cooled": False, "known": True, "source": "snapshot",
                      "reason": "pool fresh and not exhausted"}))
    _indep_fresh_omp_snap = {"collected_at": _t - 2, "pools": {
        "gpt-pi": {"pool": "gpt-pi", "email_hint": "a@example.com", "plan_type": "plus", "weekly_resets_at": _t + 3600,
                   "exhausted": True, "window_5h_rem_pct": 0.0, "window_5h_resets_at": _t + 3600, "fetched_at": _t - 100},
        "gpt-omp": {"pool": "gpt-omp", "email_hint": "b@example.com", "plan_type": "plus", "weekly_resets_at": _t + 7200,
                    "exhausted": False, "window_5h_rem_pct": 90.0, "window_5h_resets_at": _t + 3600, "fetched_at": _t - 5},
    }}
    _indep_exh_omp_snap = {"collected_at": _t - 5, "pools": {
        "gpt-pi": dict(_indep_fresh_omp_snap["pools"]["gpt-pi"]),
        "gpt-omp": {"pool": "gpt-omp", "email_hint": "b@example.com", "plan_type": "plus", "weekly_resets_at": _t + 7200,
                    "exhausted": True, "window_5h_rem_pct": 0.0, "window_5h_resets_at": _t + 3600, "fetched_at": _t - 100},
    }}
    tests.append(("audit R2 P1: independent non-shared gpt-pi and gpt-omp keep override cooldowns isolated",
                  pool_cooldown_state("pi", now=_t, snap=_indep_fresh_omp_snap, overrides=_sh_el_ov).get("cooled") is False
                  and pool_cooldown_state("pi", now=_t, snap=_indep_fresh_omp_snap, overrides=_sh_el_ov).get("source") == "snapshot_unconfirmed"
                  and pool_cooldown_state("gpt-omp", now=_t, snap=_indep_fresh_omp_snap, overrides=_sh_el_ov)
                  == {"pool": "gpt-omp", "cooled": False, "known": True, "source": "snapshot",
                      "reason": "pool fresh and not exhausted"}
                  and pool_cooldown_state("pi", now=_t, snap=_indep_fresh_omp_snap, overrides=_sh_act_ov).get("cooled") is True
                  and pool_cooldown_state("gpt-omp", now=_t, snap=_indep_fresh_omp_snap, overrides=_sh_act_ov).get("cooled") is False
                  and pool_cooldown_state("pi", now=_t, snap=_indep_exh_omp_snap, overrides=_sh_el_ov).get("cooled") is False
                  and pool_cooldown_state("gpt-omp", now=_t, snap=_indep_exh_omp_snap, overrides=_sh_el_ov).get("cooled") is True))

    # --- Audit P2 #5: legacy gate module fallback preserves exclude mode ---
    from types import SimpleNamespace as _SNS
    _legacy_cfg = {"only_agents": {"agents": ["claude"], "expires_at": None, "mode": "exclude"},
                   "session_only": {"conv-x": {"agents": ["kimi"], "expires_at": _t + 600, "mode": "exclude"},
                                    "conv-old": {"agents": ["muse"], "expires_at": _t - 1, "mode": "exclude"}}}
    _legacy_gate = _SNS(load_config=lambda: _legacy_cfg,
                        active_focus_pool=lambda cfg, conv_id=None: ("global", ["claude"], None))

    def _legacy_loader(fname: str, mod: str) -> Any:
        return _legacy_gate if fname == "fleet-gate.py" else None
    with patch.dict(globals(), _load_sibling_module=_legacy_loader), patch("time.time", return_value=_t):
        _lg_global = _load_agents_and_gate()[1]
        _lg_session = _load_agents_and_gate(conv_id="conv-x")[1]
        _lg_expired_session = _load_agents_and_gate(conv_id="conv-old")[1]
        _legacy_cfg_only = {"only_agents": {"agents": ["kimi"], "expires_at": None}}
        _legacy_gate.load_config = lambda: _legacy_cfg_only
        _lg_only = _load_agents_and_gate()[1]
        _legacy_gate.load_config = lambda: {}
        _lg_tuple = _load_agents_and_gate()[1]
    tests.append(("audit P2#5: gate module without active_gate_rule keeps exclude mode (session precedence, expiry sanitized)",
                  _lg_global == {"scope": "global", "mode": "exclude", "agents": ["claude"], "expires_at": None}
                  and _lg_session == {"scope": "session", "mode": "exclude", "agents": ["kimi"], "expires_at": _t + 600}
                  and _lg_expired_session == _lg_global
                  and _lg_only == {"scope": "global", "mode": "only", "agents": ["kimi"], "expires_at": None}
                  and _lg_tuple == ("global", ["claude"], None)
                  and _pool_is_gated("claude", _lg_global) is True and _pool_is_gated("kimi", _lg_global) is False))

    # --- Audit P2 #6: expired gate rules are discarded in direct evaluate_all / candidate_view calls ---
    _exp_snap = {"collected_at": _t - 10, "pools": {"claude": {"pool": "claude", "fetched_at": _t - 5},
                                                    "kimi": {"pool": "kimi", "fetched_at": _t - 5}}}
    _exp_reg = {"agents": {"sonnet": {"pool": "claude"}, "k3": {"pool": "kimi"}}, "roster_order": ["sonnet", "k3"]}
    _exp_excl = {"scope": "global", "mode": "exclude", "agents": ["claude"], "expires_at": _t - 1}
    _exp_only = ("global", ["kimi"], _t)
    _exp_ev = evaluate_all(_exp_snap, overrides={}, gate_pool=_exp_excl, now=_t)
    _exp_ev2 = evaluate_all(_exp_snap, overrides={}, gate_pool=_exp_only, now=_t)
    _exp_cv = candidate_view(_exp_snap, {}, _exp_reg, _exp_excl, now=_t)
    _live_ev = evaluate_all(_exp_snap, overrides={}, gate_pool=dict(_exp_excl, expires_at=_t + 60), now=_t)
    tests.append(("audit P2#6: expired only/exclude rules never gate pools in evaluate_all or candidate_view",
                  _exp_ev["gate_rule"] is None and _exp_ev["gate_pool"] is None
                  and not any(p["gated"] for p in _exp_ev["pools"].values())
                  and _exp_ev2["gate_rule"] is None and _exp_ev2["gate_pool"] is None
                  and not any(p["gated"] for p in _exp_ev2["pools"].values())
                  and _exp_cv["focus_rule"] is None and _exp_cv["focus_pool"] is None
                  and set(_exp_cv["eligible_workers"]) == {"sonnet", "k3"}
                  and _live_ev["gate_rule"]["mode"] == "exclude" and _live_ev["pools"]["claude"]["gated"] is True))

    with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"AGY_BUDGET_DIR": td}):
        _atomic_write_json(_snapshot_path(), _cd_snap)
        _atomic_write_json(_overrides_path(), {"kimi": {"cooldown_until": _t - 10}})
        _cd_calls: List[float] = []

        def _cd_collect(**kw):
            _cd_calls.append(kw["now"])
            return {"collected_at": kw["now"], "refreshed_pools": ["kimi"],
                    "pools": {"kimi": {"pool": "kimi", "fetched_at": kw["now"]}}}
        with patch.dict(globals(), collect_live_snapshot=_cd_collect):
            _cd_first = get_snapshot(now=_t)
            _cd_second = get_snapshot(now=_t + 1)
        tests.append(("get_snapshot(refresh=False) collects once on an elapsed raw cooldown, then reuses; load_overrides ignores it",
                      _cd_calls == [_t] and _cd_first["collected_at"] == _t and _cd_second == _cd_first
                      and "cooldown_until" not in load_overrides(now=_t).get("kimi", {})
                      and _load_raw_overrides()["kimi"]["cooldown_until"] == _t - 10))
        # Cross-process serialized refresh: concurrent stale callers trigger ONE collection.
        _atomic_write_json(_snapshot_path(), dict(_cd_snap, collected_at=_t - 1000))
        _lock_calls: List[float] = []
        _barrier = _threading.Barrier(6)

        def _slow_collect(**kw):
            _lock_calls.append(kw["now"])
            time.sleep(0.2)
            return {"collected_at": kw["now"], "refreshed_pools": ["kimi"],
                    "pools": {"kimi": {"pool": "kimi", "fetched_at": kw["now"]}}}
        _lock_results: List[Any] = []

        def _lock_worker():
            _barrier.wait()
            _lock_results.append(get_snapshot(now=_t))
        with patch.dict(globals(), collect_live_snapshot=_slow_collect):
            _ths = [_threading.Thread(target=_lock_worker) for _ in range(6)]
            for th in _ths:
                th.start()
            for th in _ths:
                th.join(10)
        tests.append(("refresh lock serializes concurrent stale get_snapshot callers into a single live collection",
                      len(_lock_calls) == 1 and len(_lock_results) == 6
                      and all(r.get("collected_at") == _t for r in _lock_results)
                      and os.path.exists(os.path.join(td, ".refresh.lock"))))

    # Astra end-to-end acceptance: exhausted pool crosses reset while ITS collector fails.
    _collector_for = {"claude": "_collect_claude", "muse": "_collect_muse", "gpt-pi": "_collect_pi_wham"}
    _agent_for = {"claude": "opus", "muse": "muse-a", "gpt-pi": "sol"}
    _acc_reg = {"agents": {"opus": {"pool": "claude"}, "sonnet": {"pool": "claude"}, "muse-a": {"pool": "muse"},
                           "sol": {"pool": "gpt-pi"}, "k3": {"pool": "kimi"}},
                "roster_order": ["opus", "sonnet", "muse-a", "sol", "k3"]}
    _offline = {name: Mock(side_effect=RuntimeError("offline")) for name in
                ("_collect_omp", "_collect_pi_wham", "_collect_claude", "_collect_muse", "_collect_agy_cache")}
    for _pool, _coll in _collector_for.items():
        t0, t1, t2 = _t, _t + 900, _t + 960
        _exh = {"pool": _pool, "exhausted": True, "window_5h_rem_pct": 0.0, "window_5h_resets_at": t0 + 600,
                "weekly_rem_pct": 60.0, "weekly_resets_at": t0 + 5 * 86400, "fetched_at": t0, "conf": "high"}
        _ok = lambda ts: {"pool": _pool, "exhausted": False, "window_5h_rem_pct": 100.0, "window_5h_resets_at": ts + 5 * 3600,
                          "weekly_rem_pct": 60.0, "weekly_resets_at": t0 + 5 * 86400, "fetched_at": ts, "conf": "high"}
        _gate_b = ("session", ["kimi"], None)
        with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {"AGY_BUDGET_DIR": td}):
            with patch.dict(globals(), dict(_offline, _collect_omp=Mock(return_value={"kimi": _fresh_kimi(t0)}),
                                            **{_coll: Mock(return_value={_pool: dict(_exh)})})):
                s1 = collect_live_snapshot(None, now=t0)
            _atomic_write_json(_snapshot_path(), s1)
            v1 = candidate_view(s1, {}, _acc_reg, None, raw_overrides={}, now=t0)
            base_a = check_candidate_transitions(v1, conversation_id="conv-A", now=t0)
            base_b = check_candidate_transitions(candidate_view(s1, {}, _acc_reg, _gate_b, now=t0), conversation_id="conv-B", now=t0)
            with patch.dict(globals(), dict(_offline, _collect_omp=Mock(return_value={"kimi": _fresh_kimi(t1)}))):
                s2 = get_snapshot(now=t1)  # TTL-expired -> partial collection: kimi ok, pool collector fails
            v2 = candidate_view(s2, {}, _acc_reg, None, raw_overrides={}, now=t1)
            n2 = check_candidate_transitions(v2, conversation_id="conv-A", now=t1)
            p2 = s2["pools"][_pool]
            with patch.dict(globals(), dict(_offline, _collect_omp=Mock(return_value={"kimi": _fresh_kimi(t2)}),
                                            **{_coll: Mock(return_value={_pool: _ok(t2)})})):
                s3 = get_snapshot(now=t2)  # still stale via per-pool fetched_at -> refresh even though aggregate is fresh
            v3 = candidate_view(s3, {}, _acc_reg, None, raw_overrides={}, now=t2)
            _par: List[List[str]] = []
            _bar = _threading.Barrier(8)

            def _par_worker(view=v3):
                _bar.wait()
                _par.append(check_candidate_transitions(view, conversation_id="conv-A", now=t2))
            _pths = [_threading.Thread(target=_par_worker) for _ in range(8)]
            for th in _pths:
                th.start()
            for th in _pths:
                th.join(10)
            n_again = check_candidate_transitions(v3, conversation_id="conv-A", now=t2 + 5)
            n_b = check_candidate_transitions(candidate_view(s3, {}, _acc_reg, _gate_b, now=t2), conversation_id="conv-B", now=t2)
            n_blank = check_candidate_transitions(v3, conversation_id="   ", now=t2)
            emitted = [line for res in _par for line in res]
            notice_files = os.listdir(os.path.join(td, "candidate-notices"))
            tests.append((f"[{_pool}] e2e: exhausted -> reset crossed -> own collector fails while kimi succeeds -> refresh_pending, no premature notice",
                          base_a == [] and base_b == [] and v1["pools"][_pool]["cooled"] is True
                          and s2["collected_at"] == t1 and _pool not in s2["refreshed_pools"] and "kimi" in s2["refreshed_pools"]
                          and p2["fetched_at"] == t0 and p2["stale_carry_forward"] is True and p2["conf"] == "low"
                          and snapshot_needs_refresh(s2, now=t1) == (True, "reset_elapsed")
                          and pool_refresh_pending(_pool, p2, None, now=t1) is True
                          and v2["pools"][_pool]["refresh_pending"] is True and _pool in v2["refresh_pending_pools"]
                          and _pool not in v2["expiring_pools"] and _agent_for[_pool] not in v2["eligible_workers"]
                          and n2 == []))
            tests.append((f"[{_pool}] e2e: next collection succeeds -> exactly ONE recovery notice across 8 parallel calls, none leaked to other-focus conv",
                          _pool in s3["refreshed_pools"] and s3["pools"][_pool]["fetched_at"] == t2
                          and "stale_carry_forward" not in s3["pools"][_pool]
                          and snapshot_needs_refresh(s3, now=t2) == (False, "fresh")
                          and v3["pools"][_pool]["refresh_pending"] is False and v3["pools"][_pool]["cooled"] is False
                          and len(_par) == 8 and len(emitted) == 1
                          and emitted[0].startswith(("✓ " + _pool + " recovered", "▲ " + _pool + " recovered"))
                          and "eligible: " in emitted[0]
                          and n_again == [] and n_b == [] and n_blank == []
                          and sum(1 for f in notice_files if f.endswith(".json")) == 2))

    # T128 core P1 regressions: fixed clocks, isolated state, and mocked collectors only.
    _p1_scratch = os.environ.get("AGY_SCRATCH") or "/tmp"
    _p1_reg = {"agents": {"k3": {"pool": "kimi"}, "muse-a": {"pool": "muse"}},
               "roster_order": ["k3", "muse-a"]}
    _p1_snap = {"collected_at": _t - 30, "pools": {
        "kimi": _fresh_kimi(_t - 30), "muse": dict(_fresh_kimi(_t - 30), pool="muse")}}
    _p1_raw = {"kimi": {"cooldown_until": _t}}
    with tempfile.TemporaryDirectory(dir=_p1_scratch) as td, patch.dict(os.environ, {"AGY_BUDGET_DIR": td}):
        _atomic_write_json(_snapshot_path(), _p1_snap)
        _atomic_write_json(_overrides_path(), _p1_raw)
        _p1_baseline = check_candidate_transitions(
            candidate_view(_p1_snap, _p1_raw, _p1_reg, raw_overrides=_p1_raw, now=_t - 1),
            conversation_id="p1-grace", now=_t - 1)
        _p1_ev = evaluate_all(_p1_snap, overrides=load_overrides(now=_t + 1), reg_data=_p1_reg,
                              raw_overrides=_p1_raw, now=_t + 1)
        _p1_view = candidate_view(_p1_snap, load_overrides(now=_t + 1), _p1_reg,
                                  raw_overrides=_p1_raw, now=_t + 1)
        _p1_notices = check_candidate_transitions(_p1_view, conversation_id="p1-grace", now=_t + 1)
        tests.append(("T128 P1 #1: cooldown +1s is pending, stays COOLDOWN, and emits no recovery notice",
                      pool_refresh_pending("kimi", _p1_snap["pools"]["kimi"], _p1_raw, now=_t + 1) is True
                      and _p1_ev["pools"]["kimi"]["state"] == "COOLDOWN"
                      and _p1_ev["pools"]["kimi"]["refresh_pending"] is True
                      and _p1_baseline == [] and _p1_notices == []))
        with patch.dict(globals(), dict(_offline,
                _collect_omp=Mock(return_value={"kimi": _fresh_kimi(_t + 2)}),
                _collect_muse=Mock(return_value={"muse": dict(_fresh_kimi(_t + 2), pool="muse")}))):
            _p1_recovered = get_snapshot(refresh=True, now=_t + 2)
        _p1_recovered_ev = evaluate_all(_p1_recovered, overrides=load_overrides(now=_t + 2),
                                        reg_data=_p1_reg, raw_overrides=_p1_raw, now=_t + 2)
        tests.append(("T128 P1 #3: rank_agents excludes pending cooled pool until live collection confirms recovery",
                      [r["agent_id"] for r in rank_agents(_p1_ev)] == ["muse-a"]
                      and "kimi" in _p1_recovered["refreshed_pools"]
                      and _p1_recovered["pools"]["kimi"]["fetched_at"] == _t + 2
                      and _p1_recovered_ev["pools"]["kimi"]["refresh_pending"] is False
                      and {r["agent_id"] for r in rank_agents(_p1_recovered_ev)} == {"k3", "muse-a"}))

    # Both overrides.json writers must preserve A while updating unrelated pool B.
    for _p1_writer in ("quota hit", "manual override"):
        with tempfile.TemporaryDirectory(dir=_p1_scratch) as td, patch.dict(os.environ, {"AGY_BUDGET_DIR": td}):
            _atomic_write_json(_snapshot_path(), dict(_p1_snap, collected_at=_t + 1))
            _atomic_write_json(_overrides_path(), {"kimi": {"cooldown_until": _t, "weekly_rem_pct": 70.0}})

            def _p1_write_b():
                if _p1_writer == "quota hit":
                    record_dispatch(agent_id="muse-a", pool="muse", adapter="muse", model="muse", thinking="",
                                    preset="engineering", mode="write", duration_s=1, exit_code=75,
                                    quota_hit=True, now=_t + 1)
                else:
                    set_override("muse", weekly_rem=55.0, now=_t + 1)

            _p1_write_b()
            _p1_written = _load_raw_overrides()
            tests.append((f"T128 P1 #2: unrelated {_p1_writer} preserves unconfirmed elapsed cooldown on disk",
                          _p1_written.get("kimi", {}).get("cooldown_until") == _t
                          and bool(_p1_written.get("muse"))
                          and pool_refresh_pending("kimi", _p1_snap["pools"]["kimi"], _p1_written, now=_t + 1)))
            _atomic_write_json(_snapshot_path(), {"collected_at": _t + 1, "pools": {"kimi": _fresh_kimi(_t)}})
            _p1_write_b()
            tests.append((f"T128 P1 #2: unrelated {_p1_writer} prunes cooldown once fetched_at equals deadline",
                          _load_raw_overrides().get("kimi") == {"weekly_rem_pct": 70.0}
                          and bool(_load_raw_overrides().get("muse"))))

    # Keep the aggregate fresh while kimi's collector fails; never sleep for backoff.
    with tempfile.TemporaryDirectory(dir=_p1_scratch) as td, patch.dict(os.environ, {"AGY_BUDGET_DIR": td}), \
            patch("time.time", return_value=_t) as _p1_clock:
        _atomic_write_json(_snapshot_path(), _p1_snap)
        _p1_backoff_raw = {"kimi": {"cooldown_until": _t - 10}}
        _atomic_write_json(_overrides_path(), _p1_backoff_raw)
        _p1_collectors = {name: Mock(side_effect=RuntimeError("offline")) for name in collector_names}
        _p1_collectors["_collect_muse"] = Mock(side_effect=lambda: {
            "muse": dict(_fresh_kimi(time.time()), pool="muse")})
        with patch.dict(globals(), _p1_collectors):
            _p1_partial = get_snapshot(refresh=False, now=_t)
            _p1_backoff = _load_json_safe(_refresh_backoff_path(), {})
            _p1_cached = [get_snapshot(refresh=False, now=_t + dt) for dt in (1, 2)]
            tests.append(("T128 P1 #4: consecutive cached reads back off partial collector failure despite pending pool",
                          _p1_partial["collected_at"] == _t and _p1_partial["refresh_failed"] is False
                          and _p1_partial["refreshed_pools"] == ["muse"] and "omp" in _p1_partial["errors"]
                          and snapshot_needs_refresh(_p1_partial, raw_overrides=_p1_backoff_raw, now=_t) == (True, "cooldown_elapsed")
                          and _p1_backoff.get("pending_pools") == ["kimi"]
                          and _p1_backoff.get("consecutive_partial_failures") == 1
                          and all(s == _p1_partial for s in _p1_cached)
                          and all(c.call_count == 1 for c in _p1_collectors.values())))
            _p1_clock.return_value = _t + 3
            _p1_forced = get_snapshot(refresh=True, now=_t + 3)
            tests.append(("T128 P1 #4: refresh=True retries collectors inside partial-failure backoff",
                          _p1_forced["collected_at"] == _t + 3
                          and all(c.call_count == 2 for c in _p1_collectors.values())))
            _p1_retry_at = _t + 3 + _refresh_backoff_delay(2) + 1
            _p1_still_cached = get_snapshot(refresh=False, now=_p1_retry_at - 2)
            _p1_counts_before_retry = [c.call_count for c in _p1_collectors.values()]
            _p1_clock.return_value = _p1_retry_at
            _p1_retried = get_snapshot(refresh=False, now=_p1_retry_at)
            tests.append(("T128 P1 #4: elapsed backoff retries collectors while aggregate remains within TTL",
                          _p1_retry_at - _p1_forced["collected_at"] < DEFAULT_TTL_SEC
                          and _p1_still_cached == _p1_forced and _p1_counts_before_retry == [2] * len(collector_names)
                          and _p1_retried["collected_at"] == _p1_retry_at
                          and all(c.call_count == 3 for c in _p1_collectors.values())))

    with tempfile.TemporaryDirectory(dir=_p1_scratch) as td:
        _p1_cooled = {"evaluated_at": _t, "pools": {"kimi": {
            "state": "COOLDOWN", "fetched_at": _t - 10, "focus_allowed": True, "agents": ["k3"]}}}
        _p1_recovery = {"evaluated_at": _t + 1, "pools": {"kimi": dict(
            _p1_cooled["pools"]["kimi"], state="NORMAL", fetched_at=_t)}}
        _p1_old = {"evaluated_at": _t + 2, "pools": {"kimi": dict(
            _p1_cooled["pools"]["kimi"], fetched_at=_t - 5)}}
        _p1_base_notice = check_candidate_transitions(_p1_cooled, conversation_id="p1-generation", notices_dir=td, now=_t)
        _p1_recovery_notice = check_candidate_transitions(_p1_recovery, conversation_id="p1-generation", notices_dir=td, now=_t + 1)
        _p1_old_notice = check_candidate_transitions(_p1_old, conversation_id="p1-generation", notices_dir=td, now=_t + 2)
        _p1_key = hashlib.sha256(b"p1-generation").hexdigest()[:16]
        _p1_stored = _load_json_safe(os.path.join(td, _p1_key + ".json"), {})
        _p1_repeat = check_candidate_transitions(dict(_p1_recovery, evaluated_at=_t + 3),
                                                  conversation_id="p1-generation", notices_dir=td, now=_t + 3)
        tests.append(("T128 P1 #5: older COOLDOWN generation cannot overwrite recovery or re-arm a duplicate notice",
                      _p1_base_notice == [] and len(_p1_recovery_notice) == 1
                      and _p1_old_notice == [] and _p1_repeat == []
                      and _p1_stored.get("states") == {"kimi": "NORMAL"}
                      and _p1_stored.get("meta", {}).get("kimi") == {"fetched_at": _t, "evaluated_at": _t + 1}))

    with tempfile.TemporaryDirectory(dir=_p1_scratch) as td, patch("time.time", return_value=_t):
        _p1_old_mtime = _t - NOTICE_RETENTION_SEC - 1
        for name, mtime in (("old.json", _p1_old_mtime), ("kept.json", _p1_old_mtime),
                            ("boundary.json", _t - NOTICE_RETENTION_SEC), ("orphan.lock", _p1_old_mtime)):
            _atomic_write_json(os.path.join(td, name), {})
            os.utime(os.path.join(td, name), (mtime, mtime))
        _p1_held_lock = os.path.join(td, "held.lock")
        with _exclusive_flock(_p1_held_lock):
            os.utime(_p1_held_lock, (_p1_old_mtime, _p1_old_mtime))
            _p1_lock_inodes = {name: os.stat(os.path.join(td, name)).st_ino for name in ("held.lock", "orphan.lock")}
            _prune_notice_files(td, ("kept.json",))
            tests.append(("T128 P1 #5: notice pruning removes only >7d JSON and never unlinks held or orphan lockfiles",
                          set(os.listdir(td)) == {"kept.json", "boundary.json", "held.lock", "orphan.lock"}
                          and all(os.path.exists(os.path.join(td, name))
                                  and os.stat(os.path.join(td, name)).st_ino == inode
                                  for name, inode in _p1_lock_inodes.items())))

    _p1_credit = dict(_fresh_kimi(_t), reset_credits_count=1, reset_credits_soonest=_t + 10 * 3600)
    _p1_credit_snap = {"collected_at": _t, "pools": {
        "kimi": _p1_credit, "muse": dict(_cv_snap["pools"]["kimi"], pool="muse", fetched_at=_t)}}
    _p1_credit_ok = candidate_view(_p1_credit_snap, {}, _p1_reg, now=_t)
    for _p1_h5, _p1_state, _p1_guard in ((10.0, "CONSERVE", False), (40.0, "NORMAL", True)):
        _p1_guarded_snap = dict(_p1_credit_snap, pools=dict(_p1_credit_snap["pools"],
                                                         kimi=dict(_p1_credit, window_5h_rem_pct=_p1_h5)))
        _p1_guarded_pool = evaluate_all(_p1_guarded_snap, now=_t)["pools"]["kimi"]
        _p1_guarded_view = candidate_view(_p1_guarded_snap, {}, _p1_reg, now=_t)
        tests.append((f"T128 P1 #7: {_p1_h5:.0f}% 5h headroom overrides expiring credit in candidate_view",
                      _p1_guarded_pool["expiring_credit"] is True and _p1_guarded_pool["state"] == _p1_state
                      and _p1_guarded_pool["burst_guarded"] is _p1_guard
                      and _p1_guarded_view["pools"]["kimi"]["expiring"] is False
                      and _p1_guarded_view["expiring_pools"] == ["muse"]
                      and _p1_guarded_view["eligible_workers"] == ["muse-a", "k3"]
                      and _p1_credit_ok["pools"]["kimi"]["expiring"] is True
                      and _p1_credit_ok["eligible_workers"] == ["k3", "muse-a"]))

    # Final T128 R2 edge-case regressions (#2 undated pool, #3 healthy pending, #5 equal-fetch eval order)
    _undated_snap = {"collected_at": _t + 50, "pools": {"claude": {"pool": "claude", "weekly_rem_pct": 80.0}}}
    tests.append(("T128 P1 #2: undated pool record never uses aggregate collected_at to confirm cooldown prune",
                  _pool_confirmed_fetched_at(_undated_snap, "claude") is None))
    _healthy_pend_snap = {"collected_at": _t, "pools": {
        "kimi": dict(_fresh_kimi(_t - 100), window_5h_rem_pct=85.0, window_5h_resets_at=_t - 10, fetched_at=_t - 100)}}
    _hp_ev = evaluate_all(_healthy_pend_snap, reg_data=_p1_reg, now=_t)
    _hp_cv = candidate_view(_healthy_pend_snap, {}, _p1_reg, now=_t)
    _hp_ranked = [r["agent_id"] for r in rank_agents(_hp_ev)]
    tests.append(("T128 P1 #3: previously healthy refresh_pending pool stays eligible across candidate_view and rank_agents",
                  _hp_cv["pools"]["kimi"]["refresh_pending"] is True and _hp_cv["pools"]["kimi"]["cooled"] is False
                  and "k3" in _hp_cv["eligible_workers"] and "k3" in _hp_ranked))
    with tempfile.TemporaryDirectory(dir=_p1_scratch) as td:
        _eq_snap_norm = {"collected_at": _t, "pools": {"claude": dict(_fresh_kimi(_t - 20), pool="claude", fetched_at=_t - 20)}}
        _eq_cool_ov = {"claude": {"cooldown_until": _t + 600}}
        _v_newer_cd = candidate_view(_eq_snap_norm, _eq_cool_ov, _p1_reg, raw_overrides=_eq_cool_ov, now=_t + 10)
        _v_older_ok = candidate_view(_eq_snap_norm, {}, _p1_reg, raw_overrides={}, now=_t + 2)
        _n_base = check_candidate_transitions(_v_newer_cd, conversation_id="conv-eq", notices_dir=td, now=_t + 10)
        _n_stale = check_candidate_transitions(_v_older_ok, conversation_id="conv-eq", notices_dir=td, now=_t + 11)
        tests.append(("T128 P1 #5: equal fetched_at rejects older evaluated_at view so stale NORMAL never overrides newer COOLDOWN",
                      _n_base == [] and _n_stale == []))

    # Slice 2A hard safety/telemetry guardrails: check_review_loop, cancelled attribution parity, and --cached
    import io
    from contextlib import redirect_stdout
    with tempfile.TemporaryDirectory(dir=_p1_scratch) as td, patch.dict(os.environ, {"AGY_BUDGET_DIR": td}):
        _s2_common = dict(agent_id="sol", pool="gpt-pi", adapter="pi", model="gpt-6.1-sol",
                          thinking="xhigh", preset="ephemeral", mode="read-only")
        # >60m old start rows and ev='end' rows must be ignored by check_review_loop
        record_start(run_id="r_old_rev", now=_t - 3601, session_key="/tmp/sess-rev", role="review", **_s2_common)
        record_dispatch(run_id="r_old_rev", duration_s=5, exit_code=0, now=_t - 10, role="review", **_s2_common)
        record_start(run_id="r_old_lk", now=_t - 3601, session_key="/tmp/sess-a", role="project-coding",
                     loop_key="PR-99", **_s2_common)
        # Non-review role on same session_key without loop_key must not count toward session review loop
        record_start(run_id="r_code_same", now=_t - 500, session_key="/tmp/sess-rev", role="project-coding", **_s2_common)

        _rl_s0 = check_review_loop(session_key="/tmp/sess-rev", role="review", now=_t)
        record_start(run_id="r_rev_1", now=_t - 300, session_key="/tmp/sess-rev", role="review", **_s2_common)
        record_dispatch(run_id="r_rev_1", duration_s=10, exit_code=0, now=_t - 290, role="review", **_s2_common)
        _rl_s1 = check_review_loop(session_key="/tmp/sess-rev", role="review", now=_t)
        record_start(run_id="r_rev_2", now=_t - 200, session_key="/tmp/sess-rev", role="audit", **_s2_common)
        record_dispatch(run_id="r_rev_2", duration_s=10, exit_code=0, now=_t - 190, role="review", **_s2_common)
        _rl_s2 = check_review_loop(session_key="/tmp/sess-rev", role="review", now=_t)
        record_start(run_id="r_rev_3", now=_t - 100, session_key="/tmp/sess-rev", role="review", **_s2_common)
        _rl_s3 = check_review_loop(session_key="/tmp/sess-rev", role="audit", now=_t)
        tests.append(("Slice 2A: check_review_loop session_key+role=review/audit transitions 0,1->ok, 2->warn, 3->block (ignoring >60m & end rows)",
                      _rl_s0 == {"count": 0, "status": "ok", "window_min": 60}
                      and _rl_s1 == {"count": 1, "status": "ok", "window_min": 60}
                      and _rl_s2 == {"count": 2, "status": "warn", "window_min": 60}
                      and _rl_s3 == {"count": 3, "status": "block", "window_min": 60}))

        _lk_0 = check_review_loop(session_key="", role="project-coding", loop_key="PR-99", now=_t)
        record_start(run_id="r_lk_1", now=_t - 300, session_key="/tmp/sess-1", role="review", loop_key="PR-99", **_s2_common)
        _lk_1 = check_review_loop(loop_key="PR-99", now=_t)
        record_start(run_id="r_lk_2", now=_t - 200, session_key="/tmp/sess-2", role="project-coding", loop_key="PR-99", **_s2_common)
        _lk_2 = check_review_loop(loop_key="PR-99", now=_t)
        record_start(run_id="r_lk_3", now=_t - 100, session_key="", role="scout", loop_key="PR-99", **_s2_common)
        _lk_3 = check_review_loop(loop_key="PR-99", now=_t)
        _cl_buf = io.StringIO()
        with patch("time.time", return_value=_t), redirect_stdout(_cl_buf):
            _cl_rc = main(["check-loop", "--loop-key", "PR-99", "--window-min", "60", "--json"])
        _cl_cli = json.loads(_cl_buf.getvalue())
        tests.append(("Slice 2A: check_review_loop + CLI check-loop counts loop_key across sessions/roles over 60m window",
                      _lk_0 == {"count": 0, "status": "ok", "window_min": 60}
                      and _lk_1 == {"count": 1, "status": "ok", "window_min": 60}
                      and _lk_2 == {"count": 2, "status": "warn", "window_min": 60}
                      and _lk_3 == {"count": 3, "status": "block", "window_min": 60}
                      and _cl_rc == 0 and _cl_cli == _lk_3))

        # Explicit exit_class="cancelled" overrides summary_file exit_class, stores attribution, and never triggers auto-exit fail
        _sum_killed = os.path.join(td, "sum-killed.json")
        _atomic_write_json(_sum_killed, {"exit_class": "error", "step_count": 2})
        _st_cancel = record_start(
            run_id="r_cancel_2a", task_id="T_2a", now=_t - 25, role="review",
            parent_conv_id="conv-parent-1", orchestrator_model="gemini-4-carbon",
            loop_key="LK-2A", ack_loop="scope-frozen", **_s2_common,
        )
        _end_cancel = record_dispatch(
            run_id="r_cancel_2a", task_id="T_2a", duration_s=25.0, exit_code=143, now=_t,
            role="review", summary_file=_sum_killed, exit_class="cancelled",
            parent_conv_id="conv-parent-1", orchestrator_model="gemini-4-carbon",
            loop_key="LK-2A", ack_loop="scope-frozen", **_s2_common,
        )
        _cancel_outcomes = load_outcomes()
        _merged_cancel = next((r for r in load_runs(limit=None, now=_t) if r["run_id"] == "r_cancel_2a"), {})
        tests.append(("Slice 2A: cancelled record_dispatch overrides summary exit_class, preserves start/end attribution, and never writes auto-exit fail",
                      _st_cancel.get("parent_conv_id") == "conv-parent-1"
                      and _st_cancel.get("orchestrator_model") == "gemini-4-carbon"
                      and _st_cancel.get("loop_key") == "LK-2A"
                      and _st_cancel.get("ack_loop") == "scope-frozen"
                      and _end_cancel.get("ev") == "end"
                      and _end_cancel.get("exit_class") == "cancelled"
                      and _end_cancel.get("parent_conv_id") == "conv-parent-1"
                      and _end_cancel.get("orchestrator_model") == "gemini-4-carbon"
                      and _end_cancel.get("loop_key") == "LK-2A"
                      and _end_cancel.get("ack_loop") == "scope-frozen"
                      and _merged_cancel.get("exit_class") == "cancelled"
                      and _merged_cancel.get("orchestrator_model") == "gemini-4-carbon"
                      and "r_cancel_2a" not in _cancel_outcomes))

    # --cached zero-network guarantee on candidates, status, and pick even when snapshot is stale
    with tempfile.TemporaryDirectory(dir=_p1_scratch) as td, patch.dict(os.environ, {"AGY_BUDGET_DIR": td}), \
            patch("time.time", return_value=_t):
        _stale_2a = {"collected_at": _t - 86400, "pools": {"kimi": _fresh_kimi(_t - 86400)}}
        _atomic_write_json(_snapshot_path(), _stale_2a)
        _forbid_collectors = {name: Mock(side_effect=AssertionError(f"{name} forbidden under --cached"))
                              for name in collector_names}
        _forbid_get_snap = Mock(side_effect=AssertionError("get_snapshot forbidden under CLI --cached"))
        with patch.dict(globals(), _forbid_collectors), \
                patch.dict(globals(), {"_load_agents_and_gate": Mock(return_value=(_p1_reg, None)),
                                       "get_snapshot": _forbid_get_snap}):
            _b_cv, _b_st, _b_pk = io.StringIO(), io.StringIO(), io.StringIO()
            with redirect_stdout(_b_cv):
                _rc_cv = main(["candidates", "--conv-id", "c-cached", "--refresh-if-needed", "--cached", "--json"])
            with redirect_stdout(_b_st):
                _rc_st = main(["status", "--refresh", "--cached", "--json"])
            with redirect_stdout(_b_pk):
                _rc_pk = main(["pick", "--refresh", "--cached", "--json"])
            _j_cv = json.loads(_b_cv.getvalue())
            _j_st = json.loads(_b_st.getvalue())
            _j_pk = json.loads(_b_pk.getvalue())
            tests.append(("Slice 2A: candidates/status/pick --cached perform zero network collector calls even when stale",
                          _rc_cv == 0 and _rc_st == 0 and _rc_pk == 0
                          and _j_cv.get("ok") is True and _j_cv["view"]["stale"] is True
                          and _j_st.get("stale") is True
                          and "k3" in [r["agent_id"] for r in _j_pk.get("ranked", [])]
                          and _forbid_get_snap.call_count == 0
                          and all(m.call_count == 0 for m in _forbid_collectors.values())))

    # Round-1 hardening: loop_key whitespace normalization, fail-closed ledger checks, atomic record-start --check-loop, and --started-marker
    from contextlib import redirect_stderr
    with tempfile.TemporaryDirectory(dir=_p1_scratch) as td:
        # 1) Brand-new non-existent budget dir under writable parent bootstraps cleanly (count = 0)
        _fresh_bdir = os.path.join(td, "brand-new-budget")
        with patch.dict(os.environ, {"AGY_BUDGET_DIR": _fresh_bdir}):
            _boot_res = check_review_loop(loop_key="PR-99 ", now=_t)
            _s2_common_r1 = dict(agent_id="sol", pool="gpt-pi", adapter="pi", model="gpt-6.1-sol",
                                 thinking="xhigh", preset="ephemeral", mode="read-only")
            # Trailing/leading spaces normalized in record_start, record_dispatch, and check_review_loop; blank omitted
            _rs_ws1 = record_start(run_id="r_ws_1", now=_t - 200, loop_key="  PR-99  ", ack_loop="   ", **_s2_common_r1)
            _rd_ws1 = record_dispatch(run_id="r_ws_1", duration_s=4.0, exit_code=0, now=_t - 195,
                                      loop_key="PR-99 ", ack_loop="  ", **_s2_common_r1)
            _rs_blank = record_start(run_id="r_ws_blank", now=_t - 190, loop_key="   \t  ", **_s2_common_r1)
            # Legacy unstripped row manually appended in ledger still matches stripped check_review_loop
            with open(_ledger_path(), "a", encoding="utf-8") as _lf:
                _lf.write(json.dumps({"version": 2, "ev": "start", "run_id": "r_ws_legacy", "ts": _t - 100,
                                      "loop_key": "PR-99   "}) + "\n")
            _ws_chk_clean = check_review_loop(loop_key="PR-99", now=_t)
            _ws_chk_padded = check_review_loop(loop_key=" PR-99 ", now=_t)
            tests.append(("Round-1 #2a: loop_key/ack_loop whitespace normalization in record_start, record_dispatch, and check_review_loop",
                          _boot_res == {"count": 0, "status": "ok", "window_min": 60}
                          and _rs_ws1.get("loop_key") == "PR-99"
                          and "ack_loop" not in _rs_ws1
                          and _rd_ws1.get("loop_key") == "PR-99"
                          and "ack_loop" not in _rd_ws1
                          and "loop_key" not in _rs_blank
                          and _ws_chk_clean == {"count": 2, "status": "warn", "window_min": 60}
                          and _ws_chk_padded == {"count": 2, "status": "warn", "window_min": 60}))

        # 2) Fail-closed on inaccessible AGY_BUDGET_DIR (regular file & read-only dir) and unreadable existing ledger.jsonl
        _file_bdir = os.path.join(td, "not-a-dir")
        with open(_file_bdir, "w", encoding="utf-8") as _nf:
            _nf.write("file")
        _ro_bdir = os.path.join(td, "ro-budget")
        os.makedirs(_ro_bdir, mode=0o700)
        # Pre-create .ledger.lock to ensure even an existing lockfile inside a chmod 0500 dir fails closed!
        with open(os.path.join(_ro_bdir, ".ledger.lock"), "w", encoding="utf-8") as _lkf:
            _lkf.write("")
        os.chmod(_ro_bdir, 0o500)
        _unreadable_bdir = os.path.join(td, "unreadable-ledger")
        os.makedirs(_unreadable_bdir, mode=0o700)
        _unreadable_lpath = os.path.join(_unreadable_bdir, "ledger.jsonl")
        with open(_unreadable_lpath, "w", encoding="utf-8") as _ulf:
            _ulf.write(json.dumps({"version": 2, "ev": "start", "run_id": "r_u1", "ts": _t - 10, "loop_key": "K"}) + "\n")
        os.chmod(_unreadable_lpath, 0o000)
        try:
            _fc_results = []
            for _bad_dir in (_file_bdir, _ro_bdir, _unreadable_bdir):
                _bad_marker = os.path.join(td, f"bad-{os.path.basename(_bad_dir)}.started")
                with patch.dict(os.environ, {"AGY_BUDGET_DIR": _bad_dir}):
                    _eb1, _eb2, _ob1, _ob2 = io.StringIO(), io.StringIO(), io.StringIO(), io.StringIO()
                    with redirect_stdout(_ob1), redirect_stderr(_eb1):
                        _rc_cl = main(["check-loop", "--loop-key", "K", "--json"])
                    with redirect_stdout(_ob2), redirect_stderr(_eb2):
                        _rc_rs = main(["record-start", "--run-id", "r_bad_1", "--loop-key", "K",
                                       "--check-loop", "--started-marker", _bad_marker, "--json"])
                    _fc_results.append((_rc_cl, bool(_eb1.getvalue().strip()),
                                        _rc_rs, bool(_eb2.getvalue().strip()),
                                        os.path.exists(_bad_marker)))
            tests.append(("Round-1 #2b: inaccessible AGY_BUDGET_DIR and unreadable ledger.jsonl fail closed on check-loop and record-start",
                          all(rc_cl != 0 and has_e1 and rc_rs == 2 and has_e2 and not m_exists
                              for rc_cl, has_e1, rc_rs, has_e2, m_exists in _fc_results)))
        finally:
            os.chmod(_ro_bdir, 0o700)
            os.chmod(_unreadable_lpath, 0o600)

        # 3) Atomic record-start --check-loop under .ledger.lock + --started-marker iff start written (preventing concurrent Turn-4 races)
        _race_bdir = os.path.join(td, "race-budget")
        with patch.dict(os.environ, {"AGY_BUDGET_DIR": _race_bdir}):
            # Seed 2 start rows using real wall-clock time (Turns 1 & 2) so spawned subprocesses race on Turn 3 (warn) & Turn 4 (block)!
            for _i in (1, 2):
                _m_seed = os.path.join(td, f"seed_{_i}.started")
                _b_seed = io.StringIO()
                with redirect_stdout(_b_seed):
                    _rc_s = main(["record-start", "--run-id", f"r_race_{_i}", "--loop-key", "RACE-99 ",
                                  "--check-loop", "--started-marker", _m_seed, "--json"])
                assert _rc_s == 0 and os.path.isfile(_m_seed)

            # Hold .ledger.lock externally while spawning two concurrent subprocesses calling `record-start --check-loop`
            _lock_path = os.path.join(_budget_dir(), ".ledger.lock")
            _hold_fd = os.open(_lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(_hold_fd, fcntl.LOCK_EX)
            _m_c3 = os.path.join(td, "c3.started")
            _m_c4 = os.path.join(td, "c4.started")
            _m_c5 = os.path.join(td, "c5.started")
            _env_race = dict(os.environ, AGY_BUDGET_DIR=_race_bdir)
            _script_self = os.path.join(SCRIPT_DIR, "agent-budget.py")
            try:
                _p1 = subprocess.Popen(
                    [sys.executable, _script_self, "record-start", "--run-id", "r_race_c1",
                     "--loop-key", "RACE-99", "--check-loop", "--started-marker", _m_c3, "--json"],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=_env_race,
                )
                _p2 = subprocess.Popen(
                    [sys.executable, _script_self, "record-start", "--run-id", "r_race_c2",
                     "--loop-key", "RACE-99 ", "--check-loop", "--started-marker", _m_c4, "--json"],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=_env_race,
                )
                _p3 = subprocess.Popen(
                    [sys.executable, _script_self, "record-start", "--run-id", "r_race_c3",
                     "--loop-key", "RACE-99", "--check-loop", "--started-marker", _m_c5, "--json"],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=_env_race,
                )
                time.sleep(0.15)
            finally:
                fcntl.flock(_hold_fd, fcntl.LOCK_UN)
                os.close(_hold_fd)
            _o1, _e1 = _p1.communicate(timeout=10)
            _o2, _e2 = _p2.communicate(timeout=10)
            _o3, _e3 = _p3.communicate(timeout=10)
            _outcomes = [(_p1.returncode, _o1, os.path.isfile(_m_c3)),
                         (_p2.returncode, _o2, os.path.isfile(_m_c4)),
                         (_p3.returncode, _o3, os.path.isfile(_m_c5))]
            _rcs = sorted(rc for rc, _, _ in _outcomes)
            # Exactly ONE wins Turn 3 (rc=0, status=warn, marker created); TWO hit Turn 4 (rc=4, ok=False, NO marker created)!
            _m_ack = os.path.join(td, "ack.started")
            _b_ack = io.StringIO()
            with redirect_stdout(_b_ack):
                _rc_ack = main(["record-start", "--run-id", "r_race_ack", "--loop-key", "RACE-99",
                                "--ack-loop", "scope-frozen", "--check-loop", "--started-marker", _m_ack, "--json"])
            _j_ack = json.loads(_b_ack.getvalue())
            _race_starts = [e for e in _read_events(_ledger_path()) if e.get("ev") == "start"]
            tests.append(("Round-1 #3: concurrent atomic record-start --check-loop serializes under .ledger.lock and creates --started-marker iff start written",
                          _rcs == [0, 4, 4]
                          and all((rc == 0 and m_ok and json.loads(out).get("status") == "warn")
                                  or (rc == 4 and not m_ok and json.loads(out).get("ok") is False)
                                  for rc, out, m_ok in _outcomes)
                          and _rc_ack == 0 and os.path.isfile(_m_ack)
                          and _j_ack.get("ok") is True and _j_ack.get("status") == "block" and _j_ack.get("count") == 3
                          and len(_race_starts) == 4))

    # Round-1 audit regressions: permissions, watermarks, historical quarantine.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': td, 'AGENT_DELEGATE_DEPTH': '0', 'AGY_WORKFLOW_ID': ''}), \
            patch('time.time', return_value=base_now):
        for depth in ('1', '2'):
            with patch.dict(os.environ, {'AGENT_DELEGATE_DEPTH': depth}):
                for source in ('user', 'inspector'):
                    try:
                        record_outcome('r_child_rating', 'clean', source=source)
                        blocked = False
                    except PermissionError as exc:
                        blocked = str(exc) == 'Delegated workers cannot submit user or inspector outcomes'
                    tests.append((f'P0-1 direct outcome API rejects {source} at depth={depth}',
                                  blocked and not os.path.exists(os.path.join(td, 'outcomes.jsonl'))))
        with patch.dict(os.environ, {'AGENT_DELEGATE_DEPTH': '2'}):
            operational = record_outcome('r_operational', 'takeover', source='orchestrator', evidence_kind='operational_takeover')
            automatic = record_outcome('r_automatic', 'fail', source='auto-exit')
        tests.append(('P0-1 direct child auto-exit and orchestrator diagnostic paths remain usable',
                      operational['evidence_kind'] == 'operational_takeover' and automatic['source'] == 'auto-exit'))
        from types import SimpleNamespace
        scanner = Mock(return_value={'main-watermark': {'updated_at': base_now - 20}})
        with patch.dict(globals(), _load_sibling_module=Mock(return_value=SimpleNamespace(scan_agy_main_conversations=scanner))):
            snapshot_rating = record_main_outcome('main-watermark', 'clean')
            explicit_rating = record_main_outcome('main-explicit', 'clean', rated_through_updated_at=base_now - 50)
        with patch.dict(globals(), _load_sibling_module=Mock(return_value=None)):
            fallback_rating = record_main_outcome('main-fallback', 'clean')
        with patch.dict(globals(), _load_sibling_module=Mock(return_value=SimpleNamespace(
                scan_agy_main_conversations=Mock(side_effect=RuntimeError('unavailable'))))):
            failed_scan_rating = record_main_outcome('main-failed-scan', 'clean')
        tests.append(('P1-5 default main rating persists snapshot watermark or conservative rating timestamp',
                      snapshot_rating['rated_through_updated_at'] == base_now - 20 and scanner.call_count == 1
                      and explicit_rating['rated_through_updated_at'] == base_now - 50
                      and fallback_rating['rated_through_updated_at'] == fallback_rating['ts'] == base_now
                      and failed_scan_rating['rated_through_updated_at'] == base_now
                      and load_main_outcomes()['main-watermark']['rated_through_updated_at'] < base_now))
        for late in (False, True):
            start = dict(ev='start', run_id='r_conflict_' + str(late), ts=base_now - 10, workflow_id='wf_first01')
            end = dict(ev='end', run_id=start['run_id'], ts=base_now, workflow_id='wf_second1', exit_class='ok')
            for event in ((end, start) if late else (start, end)):
                _append_event('ledger.jsonl', event)
            # A later blank placeholder must not erase quarantine membership.
            _append_event('ledger.jsonl', dict(end, workflow_id=''))
            row = next(r for r in load_runs(limit=None, now=base_now) if r['run_id'] == start['run_id'])
            tests.append((f'P1-2 conflicting workflow IDs both survive merge, late_start={late}',
                          row.get('workflow_meta_conflict') is True
                          and sorted(row['workflow_meta_conflict_ids']) == ['wf_first01', 'wf_second1']))
        _append_event('ledger.jsonl', dict(ev='start', run_id='r_conflict_union', ts=base_now - 10,
                                          workflow_id='wf_first01', workflow_meta_conflict=True,
                                          workflow_meta_conflict_ids=['wf_first01', 'wf_second1']))
        _append_event('ledger.jsonl', dict(ev='end', run_id='r_conflict_union', ts=base_now, exit_class='ok',
                                          workflow_id='wf_first01', workflow_meta_conflict=True,
                                          workflow_meta_conflict_ids=['wf_first01', 'wf_third01']))
        union_row = next(r for r in load_runs(limit=None, now=base_now) if r['run_id'] == 'r_conflict_union')
        tests.append(('P1-2 existing and incoming conflict IDs merge as an ordered unique union',
                      union_row['workflow_meta_conflict_ids'] == ['wf_first01', 'wf_second1', 'wf_third01']
                      and union_row['workflow_meta_conflict'] is True))
        for paired in (False, True):
            rid = 'r_corrupt_workflow_id_' + str(paired)
            _append_event('ledger.jsonl', dict(ev='start' if paired else 'end', run_id=rid,
                                              ts=base_now - 10, workflow_id=[]))
            if paired:
                _append_event('ledger.jsonl', dict(ev='end', run_id=rid, ts=base_now, exit_class='ok',
                                                  workflow_id='', workflow_id_corrupt=False))
            corrupt_row = next(r for r in load_runs(limit=None, now=base_now) if r['run_id'] == rid)
            tests.append((f'P1-12 corrupt workflow ID retains its dedicated quarantine flag, paired={paired}',
                          corrupt_row.get('workflow_meta_corrupt') is True
                          and corrupt_row.get('workflow_id_corrupt') is True and corrupt_row['workflow_id'] == ''))
        corrupt_cases = [dict(workflow_id=[]), dict(workflow_id={}), dict(parent_conv_id=['bad']),
                         dict(parent_conv_id={'bad': 1}), dict(workflow_round=True), dict(workflow_round='2'),
                         dict(workflow_round=0), dict(workflow_round=-1), dict(workflow_round=[]),
                         dict(workflow_meta_conflict_ids=None)]
        for index, metadata in enumerate(corrupt_cases):
            rid = 'r_corrupt_' + str(index)
            _append_event('ledger.jsonl', dict(ev='end', run_id=rid, ts=base_now, exit_class='ok', **metadata))
            row = next(r for r in load_runs(limit=None, now=base_now) if r['run_id'] == rid)
            safe = (isinstance(row.get('workflow_id', ''), str) and isinstance(row.get('parent_conv_id', ''), str)
                    and ('workflow_round' not in metadata or row.get('workflow_round') is None))
            tests.append((f'P1-12 malformed historical attribution quarantined without hash/type errors #{index}',
                          row.get('workflow_meta_corrupt') is True and safe))
        bad_artifacts = ('-option', '.', '..', 'x' * 129, 'bad/id', 'bad id', 'bad\n')
        rejected = 0
        for rid in bad_artifacts:
            try:
                record_workflow_verdict('wf_audit01', artifact_run_ids=[rid])
            except ValueError:
                rejected += 1
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                try:
                    rc = main(['record-workflow-verdict', '--workflow-id', 'wf_audit01', '--artifact-run-ids=' + rid])
                except SystemExit as exc:
                    rc = exc.code
            if rc == 2:
                rejected += 1
        tests.append(('P1-11 artifact IDs rejected through direct API and workflow verdict CLI',
                      rejected == 2 * len(bad_artifacts) and not os.path.exists(_workflow_events_path())))

    # T130 ledger contracts: fixed clock, isolated files, no live session scans.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': td, 'AGENT_DELEGATE_DEPTH': '0', 'AGY_WORKFLOW_ID': ''}), \
            patch.dict(globals(), _load_sibling_module=Mock(return_value=None)), \
            patch('time.time', return_value=base_now):
        common = dict(agent_id='ledger-test', pool='', adapter='generic', model='test', thinking='high',
                      preset='engineering', mode='write')
        workflow = dict(workflow_id='wf_ledger1', workflow_stage='execute', workflow_round=2,
                        depends_on=['r_upstream', 'r_review'], retry_of='r_original', complexity_tier='L3',
                        parent_conv_id='main-ledger', orchestrator_model='main-model', orchestrator_thinking='xhigh')
        for late in (False, True):
            rid = 'r_workflow_' + str(late)
            end = dict(ev='end', run_id=rid, ts=base_now - 20, duration_s=500, exit_class='ok',
                       **{key: [] if key == 'depends_on' else None if late else '' for key in workflow})
            if late:
                _append_event('ledger.jsonl', end)
            record_start(run_id=rid, now=base_now - 100, allow_auto_grade=False, **workflow, **common)
            if not late:
                _append_event('ledger.jsonl', end)
            row = next(r for r in load_runs(limit=None, now=base_now) if r['run_id'] == rid)
            tests.append((f'T130 start/end interval and workflow metadata survive blank placeholders, late_start={late}',
                          all(row[key] == value for key, value in workflow.items())
                          and row['ts'] == row['started_at'] == base_now - 100
                          and row['ended_at'] == base_now - 20 and row['interval_source'] == 'ledger_events'
                          and not row.get('workflow_meta_conflict')))
            for conflict_key, conflict_value in (('workflow_id', 'wf_other01'), ('parent_conv_id', 'other-main')):
                conflict_rid = rid + '_' + conflict_key
                conflict_end = dict(end, run_id=conflict_rid, **{conflict_key: conflict_value})
                if late:
                    _append_event('ledger.jsonl', conflict_end)
                record_start(run_id=conflict_rid, now=base_now - 100, allow_auto_grade=False, **workflow, **common)
                if not late:
                    _append_event('ledger.jsonl', conflict_end)
                row = next(r for r in load_runs(limit=None, now=base_now) if r['run_id'] == conflict_rid)
                tests.append((f'T130 flags nonempty {conflict_key} conflict, late_start={late}',
                              row.get('workflow_meta_conflict') is True and row[conflict_key] == conflict_value
                              and row['interval_source'] == 'ledger_events'))

        for rid, event in (
            ('r_estimated', dict(ev='end', ts=base_now - 10, duration_s=30, exit_class='ok')),
            ('r_missing', dict(ev='end', ts=base_now - 10, exit_class='ok')),
            ('r_invalid_duration', dict(ev='end', ts=base_now - 10, duration_s=-1, exit_class='ok')),
            ('r_censored', dict(ev='start', ts=base_now - 10, pid=99999999, duration_s=3)),
            ('r_live_interval', dict(ev='start', ts=base_now - 10, pid=os.getpid())),
        ):
            _append_event('ledger.jsonl', dict(event, run_id=rid))
        _append_event('ledger.jsonl', dict(ts=base_now - 5, duration_s=10, exit_code=0))
        record_start(run_id='r_reversed', now=base_now - 10, allow_auto_grade=False)
        _append_event('ledger.jsonl', dict(ev='end', run_id='r_reversed', ts=base_now - 20, duration_s=10))
        intervals = {r['run_id']: r for r in load_runs(limit=None, now=base_now)}
        estimated = intervals['r_estimated']
        legacy_interval = next(r for r in intervals.values() if r['run_id'].startswith('legacy_'))
        tests.append(('T130 end-only and legacy intervals estimate from duration without changing ts',
                      estimated['ts'] == estimated['ended_at'] == base_now - 10
                      and estimated['started_at'] == base_now - 40 and estimated['interval_source'] == 'estimated_duration'
                      and legacy_interval['ts'] == legacy_interval['ended_at'] == base_now - 5
                      and legacy_interval['started_at'] == base_now - 15
                      and legacy_interval['interval_source'] == 'estimated_duration'))
        tests.append(('T130 missing, invalid, live, censored and reversed intervals are not fabricated',
                      all(intervals[rid]['interval_source'] is None for rid in
                          ('r_missing', 'r_invalid_duration', 'r_censored', 'r_live_interval', 'r_reversed'))
                      and intervals['r_missing']['started_at'] is None
                      and intervals['r_censored']['ended_at'] is None
                      and intervals['r_live_interval']['ended_at'] is None
                      and intervals['r_reversed']['started_at'] > intervals['r_reversed']['ended_at']))

        with patch.dict(os.environ, {'AGY_WORKFLOW_ID': 'wf_env001'}):
            inherited = record_start(run_id='r_env_inherited', allow_auto_grade=False)
            overridden = record_start(run_id='r_env_override', workflow_id='wf_cli001', allow_auto_grade=False)
            disabled = record_start(run_id='r_env_disabled', workflow_id='', allow_auto_grade=False)
        tests.append(('T130 record-start workflow env fallback, explicit precedence and blank opt-out',
                      inherited['workflow_id'] == 'wf_env001' and overridden['workflow_id'] == 'wf_cli001'
                      and 'workflow_id' not in disabled))
        tests.append(('T130 workflow id regex validates exact lower/upper boundaries',
                      all(valid_workflow_id(value) for value in ('wf_a12345', 'wf_' + 'a' * 64, 'wf_A0._-a'))
                      and not any(valid_workflow_id(value) for value in ('wf_a1234', 'wf_' + 'a' * 65, 'wf_-12345',
                                                                         'wf_a12345\n', 'bad', '', None))))
        invalid_workflows = [dict(workflow_id='bad'), dict(workflow_stage='other'), dict(workflow_round=0),
                             dict(workflow_round=True), dict(workflow_round=1.5), dict(workflow_round='2'),
                             dict(depends_on='r_ok'), dict(depends_on=['../bad']), dict(depends_on=[1]),
                             dict(retry_of='../bad'), dict(complexity_tier='L5'), dict(orchestrator_model=1),
                             dict(orchestrator_thinking=[])]
        invalid_writes = 0
        ledger_before = open(_ledger_path(), 'rb').read()
        for invalid in invalid_workflows:
            for recorder, kwargs in ((record_start, {}), (record_dispatch, dict(common, duration_s=1, exit_code=0))):
                try:
                    recorder(run_id='r_bad_workflow', **invalid, **kwargs)
                except ValueError:
                    invalid_writes += 1
        with patch.dict(os.environ, {'AGY_WORKFLOW_ID': 'invalid-env'}):
            try:
                record_start(run_id='r_bad_env')
            except ValueError:
                invalid_writes += 1
        tests.append(('T130 invalid workflow metadata is rejected before either writer appends',
                      invalid_writes == 2 * len(invalid_workflows) + 1
                      and open(_ledger_path(), 'rb').read() == ledger_before))
        flags = ['--workflow-id', 'wf_cli001', '--workflow-stage', 'verify', '--workflow-round', '3',
                 '--depends-on', 'r_dep1', 'r_dep2', '--retry-of', 'r_retry', '--complexity-tier', 'L4',
                 '--orchestrator-model', 'main-cli', '--orchestrator-thinking', 'high', '--parent-conv-id', 'main-cli']
        with redirect_stdout(io.StringIO()):
            start_rc = main(['record-start', '--run-id', 'r_workflow_cli'] + flags)
            end_rc = main(['record', '--run-id', 'r_workflow_cli', '--agent', 'ledger-test', '--pool', '',
                           '--adapter', 'generic', '--duration', '4'] + flags)
        cli_events = [event for event in _read_events(_ledger_path()) if event.get('run_id') == 'r_workflow_cli']
        tests.append(('T130 both CLI writers persist complete additive workflow/orchestrator metadata',
                      start_rc == end_rc == 0 and len(cli_events) == 2
                      and all(event.get('workflow_id') == 'wf_cli001' and event.get('workflow_stage') == 'verify'
                              and event.get('workflow_round') == 3 and event.get('depends_on') == ['r_dep1', 'r_dep2']
                              and event.get('retry_of') == 'r_retry' and event.get('complexity_tier') == 'L4'
                              and event.get('orchestrator_model') == 'main-cli' and event.get('orchestrator_thinking') == 'high'
                              and event.get('parent_conv_id') == 'main-cli' for event in cli_events)))

        worker_ledger_before = open(_ledger_path(), 'rb').read()
        worker_outcomes_before = list(_read_events(os.path.join(td, 'outcomes.jsonl')))
        first = record_main_outcome('main-1', 'clean', rated_through_updated_at=base_now - 2, note='human assessment')
        tie = record_main_outcome('main-1', 'drifted')
        with patch('time.time', return_value=base_now - 1):
            record_main_outcome('main-1', 'stalled')
        tests.append(('T130 main outcomes use latest timestamp then append order and retain watermark/note',
                      load_main_outcomes()['main-1'] == tie and first['rated_through_updated_at'] == base_now - 2
                      and first['note'] == 'human assessment' and first['source'] == 'user'))
        cleared = record_main_outcome('main-1', 'unrated')
        tests.append(('T130 unrated clears main rating while append-only audit trail remains',
                      load_main_outcomes()['main-1'] == cleared and cleared['label'] == 'unrated'
                      and len(list(_read_events(_main_outcomes_path()))) == 4))
        invalid_main = [dict(conversation_id='', label='clean'), dict(conversation_id='bad\n', label='clean'),
                        dict(conversation_id='main-1', label='rework'), dict(conversation_id='main-1', label='clean', source='inspector'),
                        dict(conversation_id='main-1', label='clean', source='orchestrator'),
                        dict(conversation_id='main-1', label='clean', rated_through_updated_at=True),
                        dict(conversation_id='main-1', label='clean', rated_through_updated_at=-1),
                        dict(conversation_id='main-1', label='clean', rated_through_updated_at=float('nan')),
                        dict(conversation_id='main-1', label='clean', note='x' * 241)]
        before = open(_main_outcomes_path(), 'rb').read()
        rejected = 0
        for invalid in invalid_main:
            try:
                record_main_outcome(**invalid)
            except ValueError:
                rejected += 1
        tests.append(('T130 main outcomes reject invalid input without appending',
                      rejected == len(invalid_main) and open(_main_outcomes_path(), 'rb').read() == before))
        for invalid in (dict(cleared, source='orchestrator'), dict(cleared, ts='bad'),
                        dict(cleared, ts=True), dict(cleared, label='rework'),
                        dict(cleared, rated_through_updated_at='bad')):
            _append_event('main_outcomes.jsonl', invalid)
        with open(_main_outcomes_path(), 'a', encoding='utf-8') as stream:
            stream.write('[]\n{truncated\n')
        tests.append(('T130 main outcome loader skips invalid records and truncated tails', load_main_outcomes() == {'main-1': cleared}))

        verdict = record_workflow_verdict('wf_ledger1', review_run_id='r_review', artifact_run_ids=['r_artifact'],
                                           round_num=2, verdict='changes_required', note='fix artifact')
        accepted = record_workflow_verdict('wf_ledger1', round_num=3, source='user')
        closed_event = record_workflow_close('wf_ledger1', note='done')
        tests.append(('T130 workflow events preserve ordered review rounds and closure in a separate ledger',
                      load_workflow_events() == [verdict, accepted, closed_event]
                      and verdict['ev'] == 'verdict' and verdict['verdict'] == 'changes_required'
                      and verdict['artifact_run_ids'] == ['r_artifact'] and verdict['round_num'] == 2
                      and closed_event['ev'] == 'close' and closed_event['closure'] == 'accepted'))
        invalid_verdicts = [dict(workflow_id='bad'), dict(round_num=0), dict(round_num=True), dict(round_num=1.5),
                            dict(verdict='clean'), dict(source='auto-exit'), dict(review_run_id='../bad'),
                            dict(artifact_run_ids='r_artifact'), dict(artifact_run_ids=['../bad']), dict(note='x' * 241)]
        before = open(_workflow_events_path(), 'rb').read()
        rejected = 0
        for invalid in invalid_verdicts:
            try:
                record_workflow_verdict(**dict(dict(workflow_id='wf_ledger1'), **invalid))
            except ValueError:
                rejected += 1
        for invalid in (dict(workflow_id='bad'), dict(closure='clean'), dict(source='auto-exit')):
            try:
                record_workflow_close(**dict(dict(workflow_id='wf_ledger1'), **invalid))
            except ValueError:
                rejected += 1
        tests.append(('T130 workflow event validators reject invalid ids/rounds/labels/source/notes before writing',
                      rejected == len(invalid_verdicts) + 3 and open(_workflow_events_path(), 'rb').read() == before))
        for invalid in (dict(verdict, round_num=True), dict(verdict, verdict='bad'), dict(verdict, ts=None),
                        dict(closed_event, source='auto-exit'), dict(closed_event, ev='bad')):
            _append_event('workflow_events.jsonl', invalid)
        tests.append(('T130 workflow loader skips malformed events without losing the valid audit trail',
                      load_workflow_events() == [verdict, accepted, closed_event]))
        for depth in ('1', '2'):
            with patch.dict(os.environ, {'AGENT_DELEGATE_DEPTH': depth}):
                blocked = 0
                main_before = open(_main_outcomes_path(), 'rb').read()
                flow_before = open(_workflow_events_path(), 'rb').read()
                try:
                    record_main_outcome('main-child', 'clean')
                except ValueError:
                    blocked += 1
                for recorder in (record_workflow_verdict, record_workflow_close):
                    for source in ('user', 'inspector'):
                        try:
                            recorder('wf_ledger1', source=source)
                        except ValueError:
                            blocked += 1
                tests.append((f'T130 direct APIs block child depth={depth} main and user/inspector workflow submissions',
                              blocked == 5 and open(_main_outcomes_path(), 'rb').read() == main_before
                              and open(_workflow_events_path(), 'rb').read() == flow_before))
                diagnostic_verdict = record_workflow_verdict('wf_ledger1', source='orchestrator')
                diagnostic_close = record_workflow_close('wf_ledger1')
                tests.append((f'T130 child depth={depth} can still submit orchestrator workflow diagnostics',
                              load_workflow_events()[-2:] == [diagnostic_verdict, diagnostic_close]))
                with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
                    child_rcs = [main(command) for command in (
                        ['record-main-outcome', '--conv-id', 'main-child', '--label', 'clean'],
                        ['record-workflow-verdict', '--workflow-id', 'wf_ledger1'],
                        ['record-workflow-close', '--workflow-id', 'wf_ledger1', '--source', 'user'])]
                tests.append((f'T130 CLI blocks child depth={depth} without success output',
                              child_rcs == [2, 2, 2] and not out.getvalue() and bool(err.getvalue())))
        with redirect_stdout(io.StringIO()) as out:
            main_rc = main(['record-main-outcome', '--conv-id', 'main-cli', '--label', 'stalled',
                            '--rated-through-updated-at', str(base_now - 5)])
            verdict_rc = main(['record-workflow-verdict', '--workflow-id', 'wf_cli001', '--review-run-id', 'r_review',
                              '--artifact-run-ids', 'r_art1', 'r_art2', '--round-num', '4', '--verdict', 'rejected'])
            close_rc = main(['record-workflow-close', '--workflow-id', 'wf_cli001', '--closure', 'abandoned'])
        outputs = [json.loads(line) for line in out.getvalue().splitlines()]
        tests.append(('T130 isolated main and workflow CLI commands persist structured events',
                      main_rc == verdict_rc == close_rc == 0 and len(outputs) == 3
                      and load_main_outcomes()['main-cli']['label'] == 'stalled'
                      and outputs[1]['artifact_run_ids'] == ['r_art1', 'r_art2'] and outputs[1]['round_num'] == 4
                      and outputs[2]['closure'] == 'abandoned'))
        from types import SimpleNamespace
        fake_builder = Mock(return_value={'main': [], 'compositions': []})
        fake_scan = Mock(return_value={'main-test': {'conversation_id': 'main-test'}})
        def optional_module(filename, _name):
            return {'fleet_orchestration.py': SimpleNamespace(build_main_insights_payload=fake_builder),
                    'cli-history.py': SimpleNamespace(scan_agy_main_conversations=fake_scan)}.get(filename)
        with patch.dict(globals(), _load_sibling_module=Mock(return_value=None)):
            unavailable = aggregate_main_and_compositions(now=base_now)
        with patch.dict(globals(), _load_sibling_module=optional_module):
            insights = aggregate_main_and_compositions(days=7, tier='L3', provenance='explicit', now=base_now)
        builder_args = fake_builder.call_args.kwargs
        tests.append(('T130 main/compositions aggregation imports lazily and forwards isolated ledger inputs',
                      unavailable is None and insights == {'main': [], 'compositions': []}
                      and fake_scan.call_args.kwargs['now'] == base_now
                      and fake_scan.call_args.kwargs['preloaded_runs'] is builder_args['worker_runs']
                      and builder_args['main_conversations'] == fake_scan.return_value
                      and builder_args['main_outcomes'] == load_main_outcomes()
                      and builder_args['workflow_events'] == load_workflow_events()
                      and builder_args['worker_runs'] == load_runs(limit=None, days=7, now=base_now)
                      and (builder_args['days'], builder_args['tier'], builder_args['provenance'], builder_args['now'])
                      == (7, 'L3', 'explicit', base_now)
                      and builder_args['complexity_tier'] == 'all'))
        with patch.dict(globals(), _load_sibling_module=optional_module):
            for combo_tier in ('L1', 'L2', 'L3', 'L4', 'unknown'):
                aggregate_main_and_compositions(now=base_now, combo_tier=combo_tier)
                tests.append((f'composition aggregation forwards combo_tier={combo_tier}',
                              fake_builder.call_args.kwargs['complexity_tier'] == combo_tier))
        completion_spec = importlib.util.spec_from_file_location(
            'budget_completion_test', os.path.join(SCRIPT_DIR, 'fleet_orchestration.py'))
        completion_module = importlib.util.module_from_spec(completion_spec)
        completion_spec.loader.exec_module(completion_module)
        completion_conv = {'conversation_id': 'completion-main', 'id_source': 'conversationId',
                           'provider': 'test', 'model': 'main-model', 'updated_at': base_now,
                           'first_seen_at': base_now - 100, 'cost_usd': 4.0}
        completion_run = {'run_id': 'completion-worker', 'parent_conv_id': 'completion-main',
                          'workflow_id': 'wf_budget3r', 'started_at': base_now - 50,
                          'ended_at': base_now, 'exit_class': 'ok', 'exit_code': 0, 'model': 'worker'}
        completion_events = [
            {'ev': 'verdict', 'workflow_id': 'wf_budget3r', 'verdict': 'accepted', 'round_num': 1, 'ts': base_now - 1},
            {'ev': 'close', 'workflow_id': 'wf_budget3r', 'closure': 'accepted', 'ts': base_now}]
        completion_history = SimpleNamespace(scan_agy_main_conversations=lambda **kw: [completion_conv])
        with patch.dict(globals(),
                        _load_sibling_module=lambda filename, name: completion_module
                            if filename == 'fleet_orchestration.py' else completion_history,
                        load_runs=Mock(return_value=[completion_run]), load_main_outcomes=Mock(return_value={}),
                        load_workflow_events=Mock(return_value=completion_events)):
            completion_payload = aggregate_main_and_compositions(now=base_now)
        completion_row = completion_payload['main']['model_leaderboard'][0]
        tests.append(('main aggregation forwards workflow events through the real bridge for engineering completion',
                      completion_row['cost_per_session_usd'] == 4.0 and completion_row['workflows_closed_n'] == 1
                      and completion_row['accept_3r_pct'] == 100.0 and completion_row['eng_completion_pct'] == 100.0
                      and completion_row['eng_completion_source'] == 'workflow_3r'
                      and completion_payload['compositions']['rows'] == []
                      and completion_payload['compositions']['insufficient_rows'] == []
                      and completion_payload['compositions']['coverage']['excluded_incomplete_workflows_n'] == 1
                      and completion_payload['compositions']['coverage']['excluded_no_reviewer_workflows_n'] == 1))
        scan_order, scan_clock = [], [base_now]
        racing_conv = dict(completion_conv)
        def racing_scan(**kwargs):
            scan_order.append('scan')
            assert kwargs['preloaded_runs'] is racing_runs.return_value
            assert kwargs['now'] is None
            scan_clock[0] = base_now + 5
            racing_conv['updated_at'] = scan_clock[0]
            return [racing_conv]
        def racing_events():
            scan_order.append('events')
            scan_clock[0] = base_now + 10
            return completion_events
        def post_scan_time():
            scan_order.append('watermark')
            return scan_clock[0]
        racing_runs = Mock(return_value=[completion_run])
        racing_runs.side_effect = lambda **kwargs: scan_order.append('runs') or racing_runs.return_value
        with patch.dict(globals(),
                        _load_sibling_module=lambda filename, name: completion_module
                            if filename == 'fleet_orchestration.py' else SimpleNamespace(scan_agy_main_conversations=racing_scan),
                        load_runs=racing_runs, load_main_outcomes=lambda: scan_order.append('outcomes') or {},
                        load_workflow_events=racing_events), patch('time.time', side_effect=post_scan_time):
            racing_payload = aggregate_main_and_compositions()
        tests.append(('main insights load the ledger once, reuse it for scanning, then capture the final watermark',
                      racing_runs.call_count == 1 and racing_runs.call_args.kwargs == {'limit': None}
                      and scan_order == ['runs', 'scan', 'outcomes', 'events', 'watermark']
                      and racing_payload['generated_at'] == base_now + 10))
        tests.append(('conversation updated during scanning survives the post-scan watermark',
                      racing_payload['main']['kpis']['sessions'] == 1
                      and racing_payload['main']['conversations'][0]['updated_at'] == base_now + 5
                      and racing_payload['main']['coverage']['out_of_window_conversations_n'] == 0))
        tests.append(('T130 main and workflow ratings never modify worker ledger or worker outcomes',
                      open(_ledger_path(), 'rb').read() == worker_ledger_before
                      and list(_read_events(os.path.join(td, 'outcomes.jsonl'))) == worker_outcomes_before
                      and os.stat(_main_outcomes_path()).st_mode & 0o777 == 0o600
                      and os.stat(_workflow_events_path()).st_mode & 0o777 == 0o600))

    # Active per-conversation workflow auto-resolution, orchestrator attribution, and completion.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH') or '/tmp') as td:
        wf_budget = os.path.join(td, 'budget')
        wf_sessions = os.path.join(td, 'sessions')
        wf_ws = os.path.join(td, 'workspace')
        os.makedirs(wf_sessions, exist_ok=True)
        os.makedirs(wf_ws, exist_ok=True)
        conv_id = 'conv-auto-1'
        def _raises_value_error(fn, *args, **kwargs):
            try:
                fn(*args, **kwargs)
            except ValueError:
                return True
            return False
        with open(os.path.join(wf_sessions, conv_id + '.json'), 'w', encoding='utf-8') as f:
            json.dump({'conversationId': ' ' + conv_id + ' ', 'modelId': 'claude-opus-4-6-xhigh'}, f)
        with open(os.path.join(wf_sessions, 'conv-model-only.json'), 'w', encoding='utf-8') as f:
            json.dump({'conversationId': 'conv-model-only', 'model': 'gpt-6.1-sol'}, f)
        for session_id, payload in (
            ('conv-no-id', {'modelId': 'claude-opus-4-6-xhigh'}),
            ('conv-wrong-id', {'conversationId': 'another-conversation', 'modelId': 'claude-opus-4-6-xhigh'}),
            ('conv-nonstring-id', {'conversationId': 123, 'modelId': 'claude-opus-4-6-xhigh'}),
        ):
            with open(os.path.join(wf_sessions, session_id + '.json'), 'w', encoding='utf-8') as f:
                json.dump(payload, f)
        linked_sessions = os.path.join(td, 'linked-sessions')
        os.symlink(wf_sessions, linked_sessions)
        with open(os.path.join(wf_sessions, 'conv-bad.json'), 'w', encoding='utf-8') as f:
            f.write('{corrupt')
        os.symlink(os.path.join(wf_sessions, conv_id + '.json'), os.path.join(wf_sessions, 'conv-link.json'))
        os.makedirs(os.path.join(wf_sessions, 'conv-dir.json'))

        with patch.dict(os.environ, {'AGY_BUDGET_DIR': wf_budget, 'AGENT_DELEGATE_DEPTH': '0'}), \
                patch('time.time', return_value=base_now):
            tests.append(('active-workflow session inference extracts modelId and strips trailing thinking suffix',
                          _infer_orchestrator_from_session(conv_id, sessions_dir=wf_sessions) == ('claude-opus-4-6', 'xhigh')
                          and _infer_orchestrator_from_session('conv-model-only', sessions_dir=wf_sessions) == ('gpt-6.1-sol', '')))
            tests.append(('active-workflow session inference rejects symlinked sessions directory',
                          _infer_orchestrator_from_session(conv_id, sessions_dir=linked_sessions) == ('', '')))
            for bad_id in ('conv-no-id', 'conv-wrong-id', 'conv-nonstring-id'):
                tests.append((f'active-workflow session inference rejects missing/mismatched/non-string conversationId: {bad_id}',
                              _infer_orchestrator_from_session(bad_id, sessions_dir=wf_sessions) == ('', '')))
            bad_sessions = ('', '../etc/passwd', 'a/b', 'a\\b', '.', '..', '-bad', 'bad\n', 'missing',
                            'conv-link', 'conv-dir', 'conv-bad')
            tests.append(('active-workflow session inference rejects traversal, symlinks, directories, and corrupt JSON',
                          all(_infer_orchestrator_from_session(bad, sessions_dir=wf_sessions) == ('', '')
                              for bad in bad_sessions)))
            passthrough = resolve_auto_workflow('', explicit_workflow_id='wf_explicit01', explicit_stage='verify',
                                                explicit_round=3, explicit_tier='L4', orchestrator_model='m',
                                                orchestrator_thinking='high', now=base_now)
            tests.append(('active-workflow without parent_conv_id returns explicit passthrough without auto-assignment',
                          passthrough == dict(workflow_id='wf_explicit01', workflow_stage='verify', workflow_round=3,
                                              complexity_tier='L4', complexity_source='explicit', complexity_scheme='v1',
                                              orchestrator_model='m', orchestrator_thinking='high',
                                              auto_assigned=False)
                          and get_active_workflow('', now=base_now) is None))

            r1 = resolve_auto_workflow(conv_id, role='write', specialty='backend', workspace=wf_ws,
                                       now=base_now, sessions_dir=wf_sessions)
            wf_id_1 = r1['workflow_id']
            tests.append(('active-workflow mints fresh workflow with inferred stage/round/tier/orchestrator',
                          r1 == dict(workflow_id=wf_id_1, workflow_stage='execute', workflow_round=1,
                                     complexity_tier='L2', complexity_source='derived_role', complexity_scheme='v1',
                                     orchestrator_model='claude-opus-4-6',
                                     orchestrator_thinking='xhigh', auto_assigned=True)
                          and valid_workflow_id(wf_id_1)))
            common_start = dict(agent_id='coder', pool='gpt-omp', adapter='pi', model='gpt-6.1-sol',
                                parent_conv_id=conv_id, orchestrator_model=r1['orchestrator_model'],
                                orchestrator_thinking=r1['orchestrator_thinking'])
            record_start(run_id='r_auto_exec1', role='project-coding', workflow_id=wf_id_1, workflow_stage='execute',
                         workflow_round=1, complexity_tier='L2', now=base_now + 10, **common_start)
            r2 = resolve_auto_workflow(conv_id, role='review', workspace=wf_ws, now=base_now + 60, sessions_dir=wf_sessions)
            record_start(run_id='r_auto_rev1', role='review', workflow_id=wf_id_1, workflow_stage='review',
                         workflow_round=1, now=base_now + 70, **common_start)
            entry_after_review = get_active_workflow(conv_id, workspace=wf_ws, now=base_now + 71)
            tests.append(('active-workflow reuses open entry within TTL and record_start tracks artifact/review run ids',
                          r2['workflow_id'] == wf_id_1 and r2['workflow_stage'] == 'review' and r2['workflow_round'] == 1
                          and entry_after_review['artifact_run_ids'] == ['r_auto_exec1']
                          and entry_after_review['review_run_ids'] == ['r_auto_rev1']
                          and entry_after_review['review_run_ids_by_round'] == {'1': ['r_auto_rev1']}
                          and entry_after_review['awaiting_fix'] is True
                          and entry_after_review['has_execute'] is True and entry_after_review['has_review'] is True))
            record_start(run_id='r_auto_rev1b', role='review', workflow_id=wf_id_1, workflow_stage='review',
                         workflow_round=1, now=base_now + 75, **common_start)
            latest_review = complete_active_workflow('changes_required', parent_conv_id=conv_id, workspace=wf_ws,
                                                     now=base_now + 80)
            tests.append(('active-workflow completion picks latest reviewer within requested round',
                          latest_review['review_run_id'] == 'r_auto_rev1b'))
            support = resolve_auto_workflow(conv_id, role='research', workspace=wf_ws,
                                            now=base_now + 100, sessions_dir=wf_sessions)
            after_support = get_active_workflow(conv_id, workspace=wf_ws, now=base_now + 101)
            r3 = resolve_auto_workflow(conv_id, role='project-coding', workspace=wf_ws,
                                       now=base_now + 120, sessions_dir=wf_sessions)
            after_fix = get_active_workflow(conv_id, workspace=wf_ws, now=base_now + 121)
            tests.append(('active-workflow review -> support -> fix preserves pending review and advances round to 2',
                          support['workflow_stage'] == 'support' and support['workflow_round'] == 1
                          and after_support['awaiting_fix'] is True and r3['workflow_round'] == 2
                          and after_fix['awaiting_fix'] is False))
            record_start(run_id='r_auto_fix1', role='project-coding', workflow_id=wf_id_1, workflow_stage='fix',
                         workflow_round=2, now=base_now + 130, **common_start)
            no_round_reviewer = complete_active_workflow('changes_required', parent_conv_id=conv_id, workspace=wf_ws,
                                                         now=base_now + 140)
            tests.append(('active-workflow completing round 2 without round-2 reviewer never reuses round-1 reviewer',
                          no_round_reviewer['round_num'] == 2 and no_round_reviewer['review_run_id'] == ''
                          and no_round_reviewer['verdict']['review_run_id'] == ''))
            r4 = resolve_auto_workflow(conv_id, role='review', workspace=wf_ws, now=base_now + 180, sessions_dir=wf_sessions)
            tests.append(('active-workflow auto stage transitions execute->review->fix(round 2)->review(round 2)',
                          (r3['workflow_id'], r3['workflow_stage'], r3['workflow_round']) == (wf_id_1, 'fix', 2)
                          and (r4['workflow_id'], r4['workflow_stage'], r4['workflow_round']) == (wf_id_1, 'review', 2)))
            r_boundary = resolve_auto_workflow(conv_id, role='review', workspace=wf_ws,
                                               now=base_now + 180 + WORKFLOW_IDLE_TTL_S, sessions_dir=wf_sessions)
            r_expired = resolve_auto_workflow(conv_id, role='project-coding', workspace=wf_ws,
                                              now=base_now + 180 + 2 * WORKFLOW_IDLE_TTL_S + 1, sessions_dir=wf_sessions)
            tests.append(('active-workflow reuses at exact TTL boundary and mints fresh workflow after TTL expiry',
                          r_boundary['workflow_id'] == wf_id_1 and r_expired['workflow_id'] != wf_id_1))
            explicit = resolve_auto_workflow(conv_id, role='review', explicit_workflow_id='wf_explicit99',
                                             workspace=wf_ws, now=base_now + 300)
            tests.append(('active-workflow honors valid explicit workflow_id',
                          explicit['workflow_id'] == 'wf_explicit99' and explicit['auto_assigned'] is False))

            with patch.dict(globals(), _save_active_workflows_locked=Mock(side_effect=OSError('simulated full disk'))):
                best_effort = record_start(run_id='r_auto_best_effort', role='project-coding', workflow_id=wf_id_1,
                                           workflow_stage='execute', workflow_round=2, now=base_now + 310, **common_start)
            tests.append(('record_start succeeds even when active-workflows persistence fails',
                          best_effort['ok'] is True and best_effort['run_id'] == 'r_auto_best_effort'))

            with _ledger_lock():
                many = {f'old-{i}': dict(_new_active_entry(f'wf_old{i:04d}', f'old-conv-{i}', '', base_now - 100000 - i))
                        for i in range(MAX_ACTIVE_WORKFLOWS + 10)}
                many.update(_load_active_workflows_locked())
                _save_active_workflows_locked(many)
            resolve_auto_workflow('conv-prune', role='fast-task', workspace=wf_ws, now=base_now + 320)
            with _ledger_lock():
                pruned_count = len(_load_active_workflows_locked())
            tests.append(('active-workflow store prunes oldest closed/expired entries to MAX_ACTIVE_WORKFLOWS',
                          pruned_count == MAX_ACTIVE_WORKFLOWS))

            # End-to-end: changes_required keeps open, accepted closes, next dispatch mints fresh workflow.
            e2e_conv = 'conv-e2e-1'
            with open(os.path.join(wf_sessions, e2e_conv + '.json'), 'w', encoding='utf-8') as f:
                json.dump({'conversationId': e2e_conv, 'modelId': 'claude-opus-4-6-high'}, f)
            e_common = dict(agent_id='coder', pool='gpt-omp', adapter='pi', model='gpt-6.1-sol',
                            parent_conv_id=e2e_conv, orchestrator_model='claude-opus-4-6', orchestrator_thinking='high')

            def _run_stage(rid, role, res, stage, rnd, offset):
                record_start(run_id=rid, role=role, workflow_id=res['workflow_id'], workflow_stage=stage,
                             workflow_round=rnd, now=base_now + offset, **e_common)
                record_dispatch(agent_id='coder', pool='gpt-omp', adapter='pi', model='gpt-6.1-sol',
                                thinking='high', preset='engineering', mode='write',
                                role=role, parent_conv_id=e2e_conv, run_id=rid, workflow_id=res['workflow_id'],
                                workflow_stage=stage, workflow_round=rnd, orchestrator_model='claude-opus-4-6',
                                orchestrator_thinking='high', duration_s=30, exit_code=0, now=base_now + offset + 30)

            e1 = resolve_auto_workflow(e2e_conv, role='project-coding', workspace=wf_ws,
                                       now=base_now, sessions_dir=wf_sessions)
            _run_stage('r_e2e_exec1', 'project-coding', e1, 'execute', 1, 1)
            e2 = resolve_auto_workflow(e2e_conv, role='review', workspace=wf_ws,
                                       now=base_now + 40, sessions_dir=wf_sessions)
            _run_stage('r_e2e_rev1', 'review', e2, 'review', 1, 41)
            d1 = complete_active_workflow('changes_required', parent_conv_id=e2e_conv, workspace=wf_ws,
                                          now=base_now + 80, budget_dir=wf_budget)
            still_open = get_active_workflow(e2e_conv, workspace=wf_ws, now=base_now + 81, budget_dir=wf_budget)
            tests.append(('complete_active_workflow changes_required emits verdict and keeps workflow open',
                          d1['ok'] is True and d1['active_remaining'] is True and d1['close'] is None
                          and d1['verdict']['verdict'] == 'changes_required' and d1['verdict']['round_num'] == 1
                          and d1['review_run_id'] == 'r_e2e_rev1' and d1['artifact_run_ids'] == ['r_e2e_exec1']
                          and still_open is not None and still_open['workflow_id'] == e1['workflow_id']))

            e3 = resolve_auto_workflow(e2e_conv, role='project-coding', workspace=wf_ws,
                                       now=base_now + 90, sessions_dir=wf_sessions)
            _run_stage('r_e2e_fix2', 'project-coding', e3, 'fix', 2, 91)
            e4 = resolve_auto_workflow(e2e_conv, role='review', workspace=wf_ws,
                                       now=base_now + 130, sessions_dir=wf_sessions)
            _run_stage('r_e2e_rev2', 'review', e4, 'review', 2, 131)
            main_before = open(_main_outcomes_path(), 'rb').read() if os.path.exists(_main_outcomes_path()) else b''
            d2 = complete_active_workflow('accepted', parent_conv_id=e2e_conv, workspace=wf_ws,
                                          now=base_now + 170, budget_dir=wf_budget)
            closed_status = get_active_workflow(e2e_conv, workspace=wf_ws, now=base_now + 171, budget_dir=wf_budget)
            e5 = resolve_auto_workflow(e2e_conv, role='project-coding', workspace=wf_ws,
                                       now=base_now + 180, sessions_dir=wf_sessions)
            tests.append(('complete_active_workflow accepted emits verdict+close, closes active workflow, and next dispatch mints fresh id',
                          d2['active_remaining'] is False and d2['close']['closure'] == 'accepted'
                          and d2['round_num'] == 2 and d2['review_run_id'] == 'r_e2e_rev2'
                          and d2['artifact_run_ids'] == ['r_e2e_exec1', 'r_e2e_fix2']
                          and closed_status is None and e5['workflow_id'] != e1['workflow_id']
                          and e5['workflow_stage'] == 'execute' and e5['workflow_round'] == 1))

            e_rej = resolve_auto_workflow('conv-rejected', role='project-coding', workspace=wf_ws, now=base_now + 200)
            d_rej = complete_active_workflow('rejected', parent_conv_id='conv-rejected', workspace=wf_ws,
                                             now=base_now + 210, budget_dir=wf_budget)
            e_ab = resolve_auto_workflow('conv-abandoned', role='project-coding', workspace=wf_ws, now=base_now + 200)
            d_ab = complete_active_workflow('abandoned', parent_conv_id='conv-abandoned', workspace=wf_ws,
                                            now=base_now + 210, budget_dir=wf_budget)
            tests.append(('complete_active_workflow rejected closes as abandoned and abandoned closes without verdict',
                          d_rej['verdict']['verdict'] == 'rejected' and d_rej['close']['closure'] == 'abandoned'
                          and d_ab['verdict'] is None and d_ab['close']['closure'] == 'abandoned'
                          and d_ab['active_remaining'] is False))
            tests.append(('complete_active_workflow raises ValueError when no active workflow exists',
                          _raises_value_error(complete_active_workflow, parent_conv_id='conv-nonexistent',
                                              budget_dir=wf_budget)))
            tests.append(('record_main_outcome anti-self-grading invariant stays strictly source=user',
                          _raises_value_error(record_main_outcome, 'conv-e2e-1', 'clean', source='orchestrator')
                          and (open(_main_outcomes_path(), 'rb').read() if os.path.exists(_main_outcomes_path()) else b'') == main_before))

            # A workspace-qualified done must not fall back to another workspace, including after A closes.
            ws_a, ws_b = os.path.join(td, 'workspace-a'), os.path.join(td, 'workspace-b')
            ws_b_result = resolve_auto_workflow('conv-workspaces', role='project-coding', workspace=ws_b, now=base_now)
            before_ws_done = list(load_workflow_events())
            with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()):
                wrong_workspace_rc = main(['workflow-done', '--parent-conv-id', 'conv-workspaces', '--workspace', ws_a])
            tests.append(('workflow-done --workspace A never closes workflow in workspace B',
                          wrong_workspace_rc == 2 and not out.getvalue() and load_workflow_events() == before_ws_done
                          and get_active_workflow('conv-workspaces', workspace=ws_a) is None
                          and get_active_workflow('conv-workspaces', workspace=ws_b)['workflow_id'] == ws_b_result['workflow_id']
                          and get_active_workflow('conv-workspaces')['workflow_id'] == ws_b_result['workflow_id']))
            ws_a_result = resolve_auto_workflow('conv-workspaces', role='project-coding', workspace=ws_a, now=base_now)
            with redirect_stdout(io.StringIO()) as out:
                normalized_ws_rc = main(['workflow-done', '--parent-conv-id', 'conv-workspaces', '--workspace', ws_a + '/.'])
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                repeat_ws_rc = main(['workflow-done', '--parent-conv-id', 'conv-workspaces', '--workspace', ws_a])
            tests.append(('workflow-done matches normalized workspace exactly and cannot fall through after closure',
                          normalized_ws_rc == 0 and json.loads(out.getvalue())['workflow_id'] == ws_a_result['workflow_id']
                          and repeat_ws_rc == 2 and get_active_workflow('conv-workspaces', workspace=ws_b) is not None))

            # Explicit workflow-id lookup must normalize workspace (the old name raised NameError).
            explicit_ws = resolve_auto_workflow('conv-explicit-workspace', role='project-coding',
                                                workspace=ws_a, now=base_now, budget_dir=wf_budget)
            explicit_before = list(load_workflow_events())
            tests.append(('complete_active_workflow explicit workflow_id rejects mismatched workspace without writes',
                          _raises_value_error(complete_active_workflow, workflow_id=explicit_ws['workflow_id'],
                                              workspace=ws_b, now=base_now, budget_dir=wf_budget)
                          and load_workflow_events() == explicit_before
                          and get_active_workflow('conv-explicit-workspace', workspace=ws_a, now=base_now,
                                                  budget_dir=wf_budget) is not None))
            with _ledger_lock(wf_budget):
                bindings_before = _load_active_workflows_locked(wf_budget)
            tests.append(('explicit workflow ID reuse across workspaces rejects without rebinding or recording events',
                          _raises_value_error(resolve_auto_workflow, 'conv-other-workspace', role='project-coding',
                              workspace=ws_b, explicit_workflow_id=explicit_ws['workflow_id'],
                              now=base_now, budget_dir=wf_budget)
                          and load_workflow_events() == explicit_before
                          and get_active_workflow('conv-explicit-workspace', workspace=ws_a, now=base_now,
                                                 budget_dir=wf_budget)['workflow_id'] == explicit_ws['workflow_id']
                          and get_active_workflow('conv-other-workspace', workspace=ws_b, now=base_now,
                                                 budget_dir=wf_budget) is None))
            with _ledger_lock(wf_budget):
                tests.append(('explicit workflow workspace conflict leaves active store unchanged',
                              _load_active_workflows_locked(wf_budget) == bindings_before))
                # Simulate a conflicting duplicate persisted by the old implementation.
                duplicate_key = _workflow_store_key('conv-other-workspace', ws_b)
                duplicate_bindings = copy.deepcopy(bindings_before)
                duplicate_bindings[duplicate_key] = dict(
                    duplicate_bindings[_workflow_store_key('conv-explicit-workspace', ws_a)],
                    parent_conv_id='conv-other-workspace', workspace=_normalize_workflow_workspace(ws_b))
                _save_active_workflows_locked(duplicate_bindings, wf_budget)
            tests.append(('completion rejects legacy mixed-workspace bindings by ID or parent without cross-closing',
                          _raises_value_error(complete_active_workflow, workflow_id=explicit_ws['workflow_id'],
                                              workspace=ws_a, now=base_now, budget_dir=wf_budget)
                          and _raises_value_error(complete_active_workflow, parent_conv_id='conv-explicit-workspace',
                                                  workspace=ws_a, now=base_now, budget_dir=wf_budget)
                          and load_workflow_events() == explicit_before))
            with _ledger_lock(wf_budget):
                tests.append(('rejected cross-workspace completion preserves both open entries',
                              _load_active_workflows_locked(wf_budget) == duplicate_bindings))
                _save_active_workflows_locked(bindings_before, wf_budget)
            explicit_done = complete_active_workflow(workflow_id=explicit_ws['workflow_id'], workspace=ws_a + '/.',
                                                     now=base_now, budget_dir=wf_budget)
            tests.append(('complete_active_workflow explicit workflow_id and normalized workspace records cleanly',
                          explicit_done['ok'] and explicit_done['workflow_id'] == explicit_ws['workflow_id']
                          and explicit_done['verdict']['verdict'] == 'accepted'
                          and explicit_done['close']['closure'] == 'accepted'
                          and load_workflow_events() == explicit_before + [explicit_done['verdict'], explicit_done['close']]
                          and get_active_workflow('conv-explicit-workspace', workspace=ws_a, now=base_now,
                                                  budget_dir=wf_budget) is None))

            # Discovery treats cwd as a hint, not an explicit workspace binding.
            lookup_budget = os.path.join(td, 'lookup-budget')
            with patch.dict(os.environ, {'AGY_BUDGET_DIR': lookup_budget}):
                explicit_lookup = resolve_auto_workflow('conv-explicit-lookup', role='review',
                                                        workspace=ws_a, now=base_now)
                expired_now = base_now + WORKFLOW_IDLE_TTL_S + 1
                expired_status = get_active_workflow(workflow_id=explicit_lookup['workflow_id'],
                                                     cwd=ws_b, now=expired_now)
                explicit_lookup_done = complete_active_workflow(workflow_id=explicit_lookup['workflow_id'],
                                                               cwd=ws_b, now=expired_now)
                tests.append(('explicit workflow ID ignores unrelated cwd and idle TTL for status and completion',
                              expired_status['workflow_id'] == explicit_lookup['workflow_id']
                              and explicit_lookup_done['workflow_id'] == explicit_lookup['workflow_id']
                              and explicit_lookup_done['active_remaining'] is False))

                single = resolve_auto_workflow('conv-discovery', role='review', workspace=ws_a, now=base_now)
                single_before = open(_active_workflows_path(), 'rb').read()
                single_events_before = open(_workflow_events_path(), 'rb').read()
                tests.append(('implicit discovery requires a parent conversation even when cwd matches',
                              _raises_value_error(complete_active_workflow, cwd=ws_a)
                              and get_active_workflow(cwd=ws_a) is None
                              and open(_active_workflows_path(), 'rb').read() == single_before
                              and open(_workflow_events_path(), 'rb').read() == single_events_before))
                single_status = get_active_workflow('conv-discovery', cwd=ws_b)
                with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
                    single_rc = main(['workflow-done', '--parent-conv-id', 'conv-discovery', '--cwd', ws_b])
                tests.append(('unscoped completion resolves a single workflow in another repo with a brief note',
                              single_rc == 0 and single_status['workflow_id'] == single['workflow_id']
                              and json.loads(out.getvalue())['workflow_id'] == single['workflow_id']
                              and err.getvalue().splitlines() == [
                                  f"agent-budget: resolved workflow {single['workflow_id']} ({os.path.realpath(ws_a)})"]
                              and get_active_workflow('conv-discovery', cwd=ws_b) is None))

                multi_a = resolve_auto_workflow('conv-multi', role='review', workspace=ws_a, now=base_now)
                multi_b = resolve_auto_workflow('conv-multi', role='project-coding', workspace=ws_b, now=base_now + 1)
                store_before = open(_active_workflows_path(), 'rb').read()
                events_before = open(_workflow_events_path(), 'rb').read()
                unrelated_cwd = os.path.join(td, 'unrelated')
                with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
                    multi_rc = main(['workflow-done', '--parent-conv-id', 'conv-multi', '--cwd', unrelated_cwd])
                multi_error = err.getvalue()
                tests.append(('unscoped completion fails closed on multiple other-repo workflows and lists actionable choices',
                              multi_rc == 2 and not out.getvalue()
                              and all(f"aw workflow done accepted --workflow {wf['workflow_id']}" in multi_error
                                      for wf in (multi_a, multi_b))
                              and all(os.path.realpath(ws) in multi_error for ws in (ws_a, ws_b))
                              and 'review:r1' in multi_error and 'execute:r1' in multi_error
                              and open(_active_workflows_path(), 'rb').read() == store_before
                              and open(_workflow_events_path(), 'rb').read() == events_before))
                with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
                    multi_status_rc = main(['workflow-status', '--parent-conv-id', 'conv-multi', '--cwd', unrelated_cwd])
                tests.append(('ambiguous workflow status lists both candidates without mutation',
                              multi_status_rc == 2 and not out.getvalue()
                              and all(wf['workflow_id'] in err.getvalue() for wf in (multi_a, multi_b))
                              and open(_active_workflows_path(), 'rb').read() == store_before
                              and open(_workflow_events_path(), 'rb').read() == events_before))
                tests.append(('cwd discovery selects exact workspace or its subdirectory without prefix collisions',
                              get_active_workflow('conv-multi', cwd=ws_a)['workflow_id'] == multi_a['workflow_id']
                              and get_active_workflow('conv-multi', cwd=os.path.join(ws_b, 'src'))['workflow_id']
                                  == multi_b['workflow_id']
                              and _raises_value_error(get_active_workflow, 'conv-multi', cwd=ws_a + '-sibling')))
                with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
                    cwd_done_rc = main(['workflow-done', '--parent-conv-id', 'conv-multi',
                                        '--cwd', os.path.join(ws_a, 'src')])
                tests.append(('cwd-matched completion closes only its workflow without a fallback note',
                              cwd_done_rc == 0 and not err.getvalue()
                              and json.loads(out.getvalue())['workflow_id'] == multi_a['workflow_id']
                              and get_active_workflow('conv-multi', workspace=ws_a) is None
                              and get_active_workflow('conv-multi', workspace=ws_b)['workflow_id'] == multi_b['workflow_id']))

                nested = resolve_auto_workflow('conv-nested', role='review',
                                                workspace=os.path.join(ws_b, 'src'), now=base_now)
                outer = resolve_auto_workflow('conv-nested', role='review', workspace=ws_b, now=base_now)
                nested_before = open(_active_workflows_path(), 'rb').read()
                nested_events_before = open(_workflow_events_path(), 'rb').read()
                tests.append(('overlapping cwd ancestors fail closed unless cwd exactly matches a workspace',
                              _raises_value_error(complete_active_workflow, parent_conv_id='conv-nested',
                                                  cwd=os.path.join(ws_b, 'src', 'inner'))
                              and get_active_workflow('conv-nested', cwd=os.path.join(ws_b, 'src'))['workflow_id']
                                  == nested['workflow_id']
                              and get_active_workflow('conv-nested', cwd=ws_b)['workflow_id'] == outer['workflow_id']
                              and open(_active_workflows_path(), 'rb').read() == nested_before
                              and open(_workflow_events_path(), 'rb').read() == nested_events_before))

                aw_path = os.path.join(PLUGIN_ROOT, 'bin', 'aw')
                shell_wf = resolve_auto_workflow('conv-shell-lookup', role='review', workspace=ws_a, now=base_now)
                shell_env = dict(os.environ, ANTIGRAVITY_CONVERSATION_ID='')
                for workspace_args in (['--workspace', ws_b], [f'--workspace={ws_b}']):
                    shell_mismatch = subprocess.run(
                        ['bash', aw_path, 'workflow', 'done', 'accepted', '--workflow', shell_wf['workflow_id']]
                        + workspace_args, cwd='/tmp', env=shell_env, capture_output=True, text=True, timeout=5)
                    tests.append((f'aw workflow done keeps explicit workspace rejection: {workspace_args[0]}',
                                  shell_mismatch.returncode == 2 and not shell_mismatch.stdout
                                  and 'different workspace' in shell_mismatch.stderr
                                  and open(_workflow_events_path(), 'rb').read() == nested_events_before))
                for workflow_flag in ('--workflow', '--workflow-id', '--workflow=', '--workflow-id='):
                    shell_status = subprocess.run(
                        ['bash', aw_path, 'workflow', 'status'] +
                        ([workflow_flag + shell_wf['workflow_id']] if workflow_flag.endswith('=')
                         else [workflow_flag, shell_wf['workflow_id']]),
                        cwd='/tmp', env=shell_env, capture_output=True, text=True, timeout=5)
                    tests.append((f'aw workflow status {workflow_flag} resolves an explicit expired ID from /tmp',
                                  shell_status.returncode == 0 and not shell_status.stderr
                                  and json.loads(shell_status.stdout)['workflow_id'] == shell_wf['workflow_id']))
                shell_done = subprocess.run(
                    ['bash', aw_path, 'workflow', 'done', 'accepted', '--workflow', shell_wf['workflow_id']],
                    cwd='/tmp', env=shell_env, capture_output=True, text=True, timeout=5)
                tests.append(('aw workflow done accepted --workflow succeeds from unrelated /tmp cwd',
                              shell_done.returncode == 0 and not shell_done.stderr
                              and json.loads(shell_done.stdout)['workflow_id'] == shell_wf['workflow_id']
                              and get_active_workflow(workflow_id=shell_wf['workflow_id']) is None))

                shell_single = resolve_auto_workflow('conv-shell-single', role='review', workspace=ws_a,
                                                     now=datetime.datetime.now().timestamp())

                def lookup_files():
                    files = {}
                    for root, _, names in os.walk(lookup_budget):
                        for name in names:
                            path = os.path.join(root, name)
                            with open(path, 'rb') as stream:
                                files[path] = (os.stat(path).st_mtime_ns, stream.read())
                    return files

                selector_files_before = lookup_files()
                for subcommand in ('done', 'status'):
                    for flag in ('--workflow', '--workflow-id', '--workspace'):
                        for selector_args in ([flag, ''], [flag + '=']):
                            empty_selector = subprocess.run(
                                ['bash', aw_path, 'workflow', subcommand] + selector_args, cwd=td,
                                env=dict(shell_env, ANTIGRAVITY_CONVERSATION_ID='conv-shell-single'),
                                capture_output=True, text=True, timeout=5)
                            tests.append((f'aw workflow {subcommand} rejects empty {selector_args!r} without writes',
                                          empty_selector.returncode == 2 and not empty_selector.stdout
                                          and f'aw workflow {subcommand}: empty value for {flag}' in empty_selector.stderr
                                          and lookup_files() == selector_files_before))
                    for flag in ('--workflow-id', '--workspace'):
                        for selector_args in ([flag, ''], [flag + '=']):
                            with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
                                empty_cli_rc = main(
                                    ['workflow-' + subcommand, '--parent-conv-id', 'conv-shell-single']
                                    + selector_args)
                            tests.append((f'workflow-{subcommand} CLI rejects empty {selector_args!r} without writes',
                                          empty_cli_rc == 2 and not out.getvalue()
                                          and f'empty value for {flag}' in err.getvalue()
                                          and lookup_files() == selector_files_before))
                shell_implicit = subprocess.run(
                    ['bash', aw_path, 'workflow', 'done', 'accepted'], cwd='/tmp',
                    env=dict(shell_env, ANTIGRAVITY_CONVERSATION_ID='conv-shell-single'),
                    capture_output=True, text=True, timeout=5)
                tests.append(('aw workflow done discovers the conversation single workflow from unrelated /tmp cwd',
                              shell_implicit.returncode == 0
                              and json.loads(shell_implicit.stdout)['workflow_id'] == shell_single['workflow_id']
                              and shell_implicit.stderr.splitlines() == [
                                  f"agent-budget: resolved workflow {shell_single['workflow_id']} ({os.path.realpath(ws_a)})"]))

                warning_events = open(_workflow_events_path(), 'rb').read()
                for index, review_fields in enumerate((
                    {'role': 'review', 'workflow_id': multi_b['workflow_id']},
                    {'role': 'project-coding', 'workflow_stage': 'review', 'workflow_id': multi_b['workflow_id'],
                     'workflow_round': 3},
                    *({'role': 'review', 'workflow_id': multi_b['workflow_id'], 'workflow_round': value}
                      for value in (0, -1, True, '2')),
                    {'role': 'review'},
                    {'role': 'review', 'workflow_id': 'invalid'},
                )):
                    rid = f'r_review_warning_{index}'
                    _append_event('ledger.jsonl', dict(ev='start', run_id=rid, ts=base_now, **review_fields))
                    with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
                        outcome_rc = main(['outcome' if index == 1 else 'record-outcome',
                                           '--run-id', rid, '--label', 'clean'])
                    warning = err.getvalue()
                    wf_id = review_fields.get('workflow_id')
                    round_num = review_fields.get('workflow_round')
                    round_arg = f' --round {round_num}' if type(round_num) is int and round_num > 0 else ''
                    commands = ([f'  aw workflow done {verdict} --workflow {wf_id} --review-run {rid}{round_arg}'
                                 for verdict in ('changes_required', 'accepted')] if valid_workflow_id(wf_id) else [])
                    tests.append((f'review outcome warns without recording a workflow verdict: {review_fields}',
                                  outcome_rc == 0 and json.loads(out.getvalue())['run_id'] == rid
                                  and load_outcomes()[rid]['label'] == 'clean'
                                  and f'{rid} is a review run; aw rate does not record a workflow verdict.' in warning
                                  and warning.splitlines()[1:] == commands
                                  and open(_workflow_events_path(), 'rb').read() == warning_events))
                _append_event('ledger.jsonl', dict(ev='start', run_id='r_execute_warning', role='project-coding',
                                                  workflow_stage='execute', ts=base_now))
                with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as err:
                    execute_outcome_rc = main(['record-outcome', '--run-id', 'r_execute_warning', '--label', 'clean'])
                tests.append(('non-review outcome remains quiet and does not emit workflow events',
                              execute_outcome_rc == 0 and not err.getvalue()
                              and json.loads(out.getvalue())['run_id'] == 'r_execute_warning'
                              and open(_workflow_events_path(), 'rb').read() == warning_events))

            # Assert the complete critical section, with real locking/I/O and an explicit non-default ledger.
            atomic_budget = os.path.join(td, 'atomic-budget')
            original_lock, original_load = _ledger_lock, _load_active_workflows_locked
            original_append, original_save = _append_event_locked, _save_active_workflows_locked
            lock_trace, lock_dirs = [], []
            @contextmanager
            def observed_lock(budget_dir=None):
                with original_lock(budget_dir):
                    lock_dirs.append(budget_dir)
                    lock_trace.append('lock')
                    try:
                        yield
                    finally:
                        lock_trace.append('unlock')
            def observed_load(budget_dir=None):
                lock_trace.append('load')
                return original_load(budget_dir)
            def observed_append(filename, rec, *, budget_dir=None):
                lock_trace.append(rec['ev'])
                return original_append(filename, rec, budget_dir=budget_dir)
            def observed_save(workflows, budget_dir=None):
                lock_trace.append('save')
                return original_save(workflows, budget_dir)
            for i, timestamp in enumerate((None, base_now + 10)):
                atomic_wf = resolve_auto_workflow(f'conv-atomic-{i}', role='project-coding', now=base_now,
                                                 budget_dir=atomic_budget)
                lock_trace.clear()
                lock_dirs.clear()
                with patch.dict(globals(), _ledger_lock=observed_lock, _load_active_workflows_locked=observed_load,
                                _append_event_locked=observed_append, _save_active_workflows_locked=observed_save):
                    atomic_done = complete_active_workflow(workflow_id=atomic_wf['workflow_id'], now=timestamp,
                                                           budget_dir=atomic_budget)
                tests.append((f'active-workflow completion uses one lock for lookup/verdict/close/store (now={timestamp})',
                              lock_trace == ['lock', 'load', 'verdict', 'close', 'save', 'unlock']
                              and lock_dirs == [atomic_budget] and atomic_done['active_remaining'] is False))
            direct_wf = resolve_auto_workflow('conv-direct-close', role='project-coding', now=base_now,
                                             budget_dir=atomic_budget)
            lock_trace.clear()
            lock_dirs.clear()
            with patch.dict(globals(), _ledger_lock=observed_lock, _load_active_workflows_locked=observed_load,
                            _append_event_locked=observed_append, _save_active_workflows_locked=observed_save):
                record_workflow_close(direct_wf['workflow_id'], budget_dir=atomic_budget)
            atomic_events = list(_read_events(os.path.join(atomic_budget, 'workflow_events.jsonl')))
            tests.append(('record_workflow_close uses one lock for lookup/close/store in specified ledger',
                          lock_trace == ['lock', 'load', 'close', 'save', 'unlock'] and lock_dirs == [atomic_budget]
                          and [ev['ev'] for ev in atomic_events] == ['verdict', 'close', 'verdict', 'close', 'close']
                          and get_active_workflow('conv-direct-close', budget_dir=atomic_budget) is None))

            validation_wf = resolve_auto_workflow('conv-complete-validation', role='project-coding', now=base_now,
                                                 budget_dir=atomic_budget)
            validation_rejected = all(_raises_value_error(complete_active_workflow,
                                      workflow_id=validation_wf['workflow_id'], budget_dir=atomic_budget, **bad)
                                      for bad in ({'round_num': True}, {'source': 'auto-exit'}, {'note': 'x' * 241},
                                                  {'review_run_id': '../bad'}, {'artifact_run_ids': ['../bad']}))
            with patch.dict(os.environ, {'AGENT_DELEGATE_DEPTH': '1'}):
                children_rejected = all(_raises_value_error(complete_active_workflow,
                                        workflow_id=validation_wf['workflow_id'], budget_dir=atomic_budget, source=source)
                                        for source in ('user', 'inspector'))
            tests.append(('atomic completion preserves event validation and child-depth checks before any writes',
                          validation_rejected and children_rejected
                          and list(_read_events(os.path.join(atomic_budget, 'workflow_events.jsonl'))) == atomic_events
                          and get_active_workflow('conv-complete-validation', budget_dir=atomic_budget) is not None))

            race_wf = resolve_auto_workflow('conv-complete-race', role='project-coding', now=base_now,
                                           budget_dir=atomic_budget)
            race_barrier, race_results = threading.Barrier(2), []
            def complete_racer():
                try:
                    race_barrier.wait(timeout=5)
                    complete_active_workflow(workflow_id=race_wf['workflow_id'], budget_dir=atomic_budget)
                    race_results.append('closed')
                except ValueError:
                    race_results.append('not-open')
                except Exception as exc:
                    race_results.append(type(exc).__name__)
            racers = [threading.Thread(target=complete_racer, daemon=True) for _ in range(2)]
            for racer in racers:
                racer.start()
            for racer in racers:
                racer.join(timeout=10)
            race_events = [ev for ev in _read_events(os.path.join(atomic_budget, 'workflow_events.jsonl'))
                           if ev.get('workflow_id') == race_wf['workflow_id']]
            tests.append(('concurrent completions emit exactly one verdict and close without double-completing',
                          not any(racer.is_alive() for racer in racers) and sorted(race_results) == ['closed', 'not-open']
                          and [ev['ev'] for ev in race_events] == ['verdict', 'close']))

            # CLI wiring: resolve-auto-workflow (--shell/--tsv), workflow-status, workflow-done.
            with redirect_stdout(io.StringIO()) as out:
                cli_auto_rc = main(['resolve-auto-workflow', '--parent-conv-id', 'conv-cli-wf',
                                    '--role', 'project-coding', '--workspace', wf_ws, '--shell'])
            shell_lines = out.getvalue().splitlines()
            shell_env = dict(line.split('=', 1) for line in shell_lines)
            cli_wf_id = shlex.split(shell_env['export AUTO_WORKFLOW_ID'])[0]
            with redirect_stdout(io.StringIO()) as out:
                cli_status_rc = main(['workflow-status', '--parent-conv-id', 'conv-cli-wf', '--workspace', wf_ws])
            cli_status = json.loads(out.getvalue())
            with redirect_stdout(io.StringIO()) as out:
                cli_done_rc = main(['workflow-done', '--parent-conv-id', 'conv-cli-wf', '--workspace', wf_ws,
                                    '--verdict', 'accepted'])
            cli_done = json.loads(out.getvalue())
            tests.append(('active-workflow CLI subcommands emit safe shlex exports and complete lifecycle',
                          cli_auto_rc == cli_status_rc == cli_done_rc == 0
                          and len(shell_lines) == 6 and valid_workflow_id(cli_wf_id)
                          and cli_status['workflow_id'] == cli_wf_id and cli_status['workflow_stage'] == 'execute'
                          and cli_done['ok'] is True and cli_done['workflow_id'] == cli_wf_id
                          and cli_done['active_remaining'] is False))

            dirty_model = 'model\r\nexport INJECTED=1\t;$(touch nope)\x00\x1b\u2028suffix'
            dirty_thinking = 'hi\tgh\r\nxhigh'
            safe_model = 'modelexport INJECTED=1;$(touch nope)suffix'
            safe_thinking = 'highxhigh'
            safe_fields = ['wf_safeoutput', 'execute', '1', 'L2', safe_model, safe_thinking]
            safe_args = ['resolve-auto-workflow', '--workflow-id', 'wf_safeoutput', '--workflow-stage', 'execute',
                         '--workflow-round', '1', '--complexity-tier', 'L2', '--orchestrator-model', dirty_model,
                         '--orchestrator-thinking', dirty_thinking]
            with redirect_stdout(io.StringIO()) as out:
                tsv_rc = main(safe_args + ['--tsv'])
            tsv_output = out.getvalue()
            with redirect_stdout(io.StringIO()) as out:
                shell_safe_rc = main(safe_args + ['--shell'])
            safe_exports = out.getvalue()
            shell_values = [shlex.split(line.split('=', 1)[1])[0] for line in safe_exports.splitlines()]
            tests.append(('resolve-auto-workflow TSV emits exactly one line with six fields and strips model/thinking controls',
                          tsv_rc == 0 and tsv_output == '\t'.join(safe_fields) + '\n'
                          and tsv_output.count('\n') == 1 and tsv_output.count('\t') == 5))
            tests.append(('resolve-auto-workflow shell exports strip multiline controls and keep shell metacharacters quoted',
                          shell_safe_rc == 0 and len(safe_exports.splitlines()) == 6 and shell_values == safe_fields
                          and not any(ch in safe_exports for ch in '\r\t\x00\x1b\u2028')
                          and shlex.quote(safe_model) in safe_exports))
            with redirect_stdout(io.StringIO()) as out:
                empty_tsv_rc = main(['resolve-auto-workflow', '--tsv'])
            tests.append(('resolve-auto-workflow TSV preserves six empty passthrough fields',
                          empty_tsv_rc == 0 and out.getvalue() == '\t' * 5 + '\n'))

            # End-to-end replay through fleet_orchestration.build_composition_leaderboard in an isolated ledger.
            lb_budget = os.path.join(td, 'leaderboard-budget')
            lb_conv = 'conv-leaderboard-1'
            with open(os.path.join(wf_sessions, lb_conv + '.json'), 'w', encoding='utf-8') as f:
                json.dump({'conversationId': lb_conv, 'modelId': 'claude-opus-4-6-xhigh'}, f)
            with patch.dict(os.environ, {'AGY_BUDGET_DIR': lb_budget}):
                lb_exec = resolve_auto_workflow(lb_conv, role='project-coding', workspace=wf_ws,
                                                now=base_now, sessions_dir=wf_sessions)
                record_start(run_id='r_lb_exec', agent_id='coder', pool='gpt-omp', adapter='pi', model='gpt-6.1-sol',
                             role='project-coding', parent_conv_id=lb_conv, workflow_id=lb_exec['workflow_id'],
                             workflow_stage='execute', workflow_round=1,
                             orchestrator_model=lb_exec['orchestrator_model'],
                             orchestrator_thinking=lb_exec['orchestrator_thinking'], now=base_now + 1)
                record_dispatch(agent_id='coder', pool='gpt-omp', adapter='pi', model='gpt-6.1-sol',
                                thinking='high', preset='engineering', mode='write',
                                role='project-coding', parent_conv_id=lb_conv, run_id='r_lb_exec',
                                workflow_id=lb_exec['workflow_id'], workflow_stage='execute', workflow_round=1,
                                orchestrator_model=lb_exec['orchestrator_model'],
                                orchestrator_thinking=lb_exec['orchestrator_thinking'],
                                duration_s=60, exit_code=0, now=base_now + 61)
                lb_rev = resolve_auto_workflow(lb_conv, role='review', workspace=wf_ws,
                                               now=base_now + 70, sessions_dir=wf_sessions)
                record_start(run_id='r_lb_rev', agent_id='reviewer', pool='gpt-omp', adapter='pi', model='gpt-6.1-sol',
                             role='review', parent_conv_id=lb_conv, workflow_id=lb_rev['workflow_id'],
                             workflow_stage='review', workflow_round=1,
                             orchestrator_model=lb_rev['orchestrator_model'],
                             orchestrator_thinking=lb_rev['orchestrator_thinking'], now=base_now + 71)
                record_dispatch(agent_id='reviewer', pool='gpt-omp', adapter='pi', model='gpt-6.1-sol',
                                thinking='high', preset='ephemeral', mode='read-only',
                                role='review', parent_conv_id=lb_conv, run_id='r_lb_rev',
                                workflow_id=lb_rev['workflow_id'], workflow_stage='review', workflow_round=1,
                                orchestrator_model=lb_rev['orchestrator_model'],
                                orchestrator_thinking=lb_rev['orchestrator_thinking'],
                                duration_s=30, exit_code=0, now=base_now + 101)
                lb_done = complete_active_workflow('accepted', parent_conv_id=lb_conv, workspace=wf_ws,
                                                   now=base_now + 110, source='inspector')
                orch_mod = _load_sibling_module('fleet_orchestration.py', 'test_budget_fleet_orchestration')
                board = orch_mod.build_composition_leaderboard(
                    [{'conversation_id': lb_conv, 'id_source': 'conversationId', 'provider': 'agy-3p',
                      'model': 'claude-opus-4-6', 'thinking': 'xhigh', 'first_seen_at': base_now,
                      'updated_at': base_now + 200}],
                    load_runs(limit=None, days=7, now=base_now + 200),
                    load_workflow_events(), now=base_now + 200)
            comp_row = board['insufficient_rows'][0] if len(board['insufficient_rows']) == 1 else None
            tests.append(('active-workflow end-to-end replay scores valid FPCR=1.0 and FAS=1.0 in composition leaderboard',
                          lb_done['active_remaining'] is False and comp_row is not None
                          and comp_row['episodes_n'] == 1 and comp_row['accepted_n'] == 1
                          and comp_row['fpcr_numerator'] == 1 and comp_row['fpcr_denominator'] == 1
                          and comp_row['fas_numerator'] == 1 and comp_row['fas_denominator'] == 1
                          and comp_row['fpcr'] == 1.0 and comp_row['fas'] == 1.0
                          and comp_row['orchestrator'] == 'claude-opus-4-6'
                          and comp_row['initial_executor'] == 'gpt-6-1-sol' and comp_row['first_reviewer'] == 'gpt-6-1-sol'
                          and board['coverage']['excluded_corrupt_workflows_n'] == 0))

    # Observation-only native AGY subagent ledger events: idempotency, PID-free running, no side effects.
    _native_scratch = os.environ.get("AGY_SCRATCH") or "/tmp"
    with tempfile.TemporaryDirectory(dir=_native_scratch) as td:
        default_dir = os.path.join(td, 'default')
        override_dir = os.path.join(td, 'override')
        with patch.dict(os.environ, {'AGY_BUDGET_DIR': default_dir, 'AGENT_DELEGATE_DEPTH': '0'}), \
             patch.dict(globals(), _auto_grade_orchestrator_transitions_locked=Mock(
                 side_effect=AssertionError('native events must never auto-grade')),
                 _check_loop_locked=Mock(side_effect=AssertionError('native events must never check loops')),
                 record_outcome=Mock(side_effect=AssertionError('native events must never record outcomes'))):
            rejected = 0
            for bad_args in ((None, 'r_bad', {}), ('bad', 'r_bad', {}), ('start', '../bad', {}),
                             ('start', '', {}), ('start', 123, {}), ('start', 'x' * 129, {}),
                             ('start', 'r_bad', None), ('end', 'r_bad', [])):
                try:
                    record_native_event_once(*bad_args)
                except ValueError:
                    rejected += 1
            tests.append(('native events reject invalid event/run_id/payload without writing ledger',
                          rejected == 8 and not os.path.exists(os.path.join(default_dir, 'ledger.jsonl'))
                          and not os.path.exists(os.path.join(override_dir, 'ledger.jsonl'))))

            with patch.dict(os.environ, {'AGY_BUDGET_DIR': ''}):
                os.environ.pop('AGY_BUDGET_DIR', None)
                r_override = record_native_event_once(
                    'start', 'r_override', {'ts': base_now - 10, 'pool': 'agy'}, budget_dir=override_dir)
                env_restored = os.environ.get('AGY_BUDGET_DIR') is None
            with open(os.path.join(override_dir, 'ledger.jsonl'), encoding='utf-8') as stream:
                override_lines = stream.readlines()
            tests.append(('native events honor budget_dir override and restore unset AGY_BUDGET_DIR',
                          r_override == 'committed' and len(override_lines) == 1 and env_restored
                          and os.environ.get('AGY_BUDGET_DIR') == default_dir
                          and not os.path.exists(os.path.join(default_dir, 'ledger.jsonl'))))
            os.environ['AGY_BUDGET_DIR'] = default_dir

            os.makedirs(default_dir, exist_ok=True)
            with open(_overrides_path(), 'w', encoding='utf-8') as stream:
                json.dump({'agy': {'cooldown_until': base_now + 1800.0}}, stream)
            overrides_before = open(_overrides_path(), 'rb').read()
            with open(_ledger_path(), 'w', encoding='utf-8') as stream:
                stream.write('{"ev":"start","run_id":"r_truncated","ts":1')  # interrupted tail without newline
            native_usage = dict(in_uncached=1_000_000, in_total=1_000_000, cache_read=0, cache_write=0,
                                out=100_000, coverage='full')
            start_payload = dict(ts=base_now - 120, pid=os.getpid(), ev='end', telemetry_only=False,
                                 adapter='claude', billing_mode='api_key', agent_id='native-coder', pool='agy',
                                 model='gemini-4-neon', role='write', task_id='T_native', session_id='sess-native',
                                 parent_conv_id='conv-main', native_kind='subagent', native_agent_name='coder',
                                 step_count=2)
            r1 = record_native_event_once('start', 'r_native_pair', start_payload)
            r2 = record_native_event_once('start', 'r_native_pair', start_payload)
            r_backfill = record_native_event_once('end', 'r_native_backfill', dict(
                ts=base_now - 40, started_at=base_now - 90, pool='agy', model='gemini-4-neon',
                agent_id='native-scout', role='scout', session_id='sess-backfill', quota_hit=True,
                native_kind='explore', native_agent_name='scout', step_count=4, usage=native_usage))
            r_backfill_dup = record_native_event_once('end', 'r_native_backfill', dict(ts=base_now - 40))
            r_trunc = record_native_event_once('end', 'r_truncated', dict(
                ts=base_now - 50, started_at=base_now - 80, pool='agy', model='gemini-4-neon', exit_code=0))
            # telemetry_only=True with a non-native adapter must also bypass PID probing.
            _append_event('ledger.jsonl', dict(version=2, ev='start', run_id='r_native_telemetry_only',
                                              ts=base_now - 30, adapter='custom', telemetry_only=True, pid=None))
            no_pid_probe = Mock(side_effect=AssertionError('native/telemetry_only runs must never call _pid_alive'))
            with patch.dict(globals(), _pid_alive=no_pid_probe):
                running_rows = {r['run_id']: r for r in load_runs(limit=None, now=base_now)}
            running_native = running_rows.get('r_native_pair', {})
            tests.append(('native start is idempotent and enforces pid=None/telemetry-only invariants',
                          (r1, r2) == ('committed', 'already_committed')
                          and running_native.get('adapter') == 'agy-native'
                          and running_native.get('pid') is None and running_native.get('telemetry_only') is True
                          and running_native.get('billing_mode') == 'subscription'))
            tests.append(('pid=None native and telemetry_only unclosed runs stay running without _pid_alive probe',
                          running_native.get('exit_class') == 'running'
                          and running_native.get('duration_s') == 120
                          and running_native.get('native_kind') == 'subagent'
                          and running_native.get('native_agent_name') == 'coder'
                          and running_native.get('step_count') == 2
                          and running_rows.get('r_native_telemetry_only', {}).get('exit_class') == 'running'))
            stale_rows = {r['run_id']: r for r in load_runs(limit=None, now=base_now + 7201)}
            tests.append(('unclosed native orphan past 7200s cutoff becomes lost rather than running forever',
                          stale_rows['r_native_pair']['exit_class'] == 'lost'
                          and stale_rows['r_native_pair']['duration_s'] is None))

            r_end1 = record_native_event_once('end', 'r_native_pair', dict(
                ts=base_now, exit_code=0, usage=native_usage, native_kind=None, step_count=None))
            r_end2 = record_native_event_once('end', 'r_native_pair', dict(ts=base_now, exit_code=0))
            r_late_start = record_native_event_once('start', 'r_native_pair', dict(ts=base_now - 120))
            r_no_start_ts = record_native_event_once('end', 'r_native_no_start_ts', dict(
                ts=base_now - 20, pool='agy', model='gemini-4-neon'))
            _append_event('ledger.jsonl', dict(version=2, ev='end', run_id='r_native_telemetry_only',
                                              ts=base_now, duration_s=30, adapter='custom', telemetry_only=True))
            with patch.dict(globals(), _pid_alive=no_pid_probe):
                closed_rows = {r['run_id']: r for r in load_runs(limit=None, now=base_now)}
            pair = closed_rows['r_native_pair']
            backfill = closed_rows['r_native_backfill']
            expected_api = 1_000_000 * 3.0 / 1e6 + 100_000 * 15.0 / 1e6
            tests.append(('duplicate end and late start after end return already_committed',
                          (r_end1, r_end2, r_late_start) == ('committed', 'already_committed', 'already_committed')
                          and [e['ev'] for e in _read_events(_ledger_path()) if e.get('run_id') == 'r_native_pair']
                          == ['start', 'end']))
            tests.append(('closed native pair preserves native metadata, subscription zero-cash and computed duration',
                          pair['exit_class'] == 'ok' and pair['duration_s'] == 120
                          and pair['interval_source'] == 'ledger_events' and pair['native_kind'] == 'subagent'
                          and pair['native_agent_name'] == 'coder' and pair['step_count'] == 2
                          and math.isclose(pair['cost_api_eq'], expected_api) and pair['cost_cash'] is None))
            backfill_events = [e for e in _read_events(_ledger_path()) if e.get('run_id') == 'r_native_backfill']
            tests.append(('end-without-start backfills minimal start then end exactly once with zero cash',
                          (r_backfill, r_backfill_dup) == ('committed', 'already_committed')
                          and [e['ev'] for e in backfill_events] == ['start', 'end']
                          and backfill_events[0]['ts'] == base_now - 90 and backfill['duration_s'] == 50
                          and backfill['exit_class'] == 'quota' and backfill['cost_cash'] is None
                          and backfill['native_kind'] == 'explore' and backfill['step_count'] == 4))
            tests.append(('end-without-start falls back to end ts and tolerates interrupted/malformed tail lines',
                          (r_trunc, r_no_start_ts) == ('committed', 'committed')
                          and closed_rows['r_truncated']['exit_class'] == 'ok'
                          and closed_rows['r_native_no_start_ts']['duration_s'] == 0))
            usage_native = aggregate_usage({'pools': {}}, days=1, now=base_now, reg_data={})
            native_in_usage = [r for r in usage_native['runs'] if r['adapter'] == 'agy-native']
            tests.append(('aggregate_usage counts closed native runs in run, worker-minute and API-equivalent totals',
                          usage_native['kpis']['runs'] == 5 and len(native_in_usage) == 4
                          and math.isclose(usage_native['kpis']['worker_minutes'], (120 + 50 + 30 + 30) / 60.0)
                          and math.isclose(usage_native['kpis']['api_eq_usd'], 2 * expected_api)
                          and usage_native['kpis']['actual_cash_usd'] is None))
            tests.append(('native recording leaves overrides/cooldowns and outcomes untouched with no auto-grade',
                          open(_overrides_path(), 'rb').read() == overrides_before
                          and not os.path.exists(os.path.join(default_dir, 'outcomes.jsonl'))))

    # Audit P1-2 / P1-5 / P2-1 / P2-2: observation-only loop/grade isolation and strict native ledger IO.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as ndir, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': ndir, 'AGENT_DELEGATE_DEPTH': '0'}):
        record_native_event_once('start', 'r_nat_failed_rev', dict(
            ts=base_now - 300, role='review', mode='write', session_key='sess-p12',
            loop_key='loop-p12', parent_conv_id='conv-p12', task_id='T_p12'))
        record_native_event_once('end', 'r_nat_failed_rev', dict(
            ts=base_now - 280, role='review', mode='write', session_key='sess-p12',
            loop_key='loop-p12', parent_conv_id='conv-p12', task_id='T_p12', exit_code=1))
        record_native_event_once('start', 'r_nat_ok_write', dict(
            ts=base_now - 200, role='write', mode='write', session_key='sess-p12',
            loop_key='loop-p12', parent_conv_id='conv-p12', task_id='T_p12'))
        record_native_event_once('end', 'r_nat_ok_write', dict(
            ts=base_now - 180, role='write', mode='write', session_key='sess-p12',
            loop_key='loop-p12', parent_conv_id='conv-p12', task_id='T_p12', exit_code=0))
        loop_before = check_review_loop(session_key='sess-p12', role='review', now=base_now)
        external = record_start(
            run_id='r_ext_audit_fix', ts=base_now - 100, now=base_now - 100, check_loop=True,
            role='project-coding', mode='write', specialty='audit-fix', agent_id='agent-ext',
            session_key='sess-p12', loop_key='loop-p12', parent_conv_id='conv-p12', task_id='T_p12')
        tests.append(('P1-2 native observation runs never increment external loop counts or trigger takeover/rework',
                      loop_before == {'count': 0, 'status': 'ok', 'window_min': 60}
                      and external.get('ok') is True and external.get('count') == 0 and external.get('status') == 'ok'
                      and load_outcomes() == {}))

        # P2-1: explicit budget_dir routes writes without mutating os.environ at any point.
        explicit_dir = os.path.join(ndir, 'explicit')
        env_snapshot = dict(os.environ)
        r_explicit = record_native_event_once(
            'start', 'r_explicit_dir', {'ts': base_now - 50, 'session_id': 'sess-explicit'},
            budget_dir=explicit_dir)
        tests.append(('P2-1 native explicit budget_dir never mutates process-global AGY_BUDGET_DIR',
                      r_explicit == 'committed' and dict(os.environ) == env_snapshot
                      and os.path.isfile(os.path.join(explicit_dir, 'ledger.jsonl'))))

        # P1-5(a): mid-scan OSError must propagate and refuse duplicate appends.
        explicit_ledger = os.path.join(explicit_dir, 'ledger.jsonl')
        lines_before = open(explicit_ledger, 'rb').read()
        real_scan = _scan_ledger_records_strict
        def failing_scan(path):
            for rec in real_scan(path):
                yield rec
            raise OSError('simulated mid-scan EIO')
        scan_error = None
        with patch.dict(globals(), _scan_ledger_records_strict=failing_scan):
            try:
                record_native_event_once('start', 'r_explicit_dir', {'ts': base_now - 50}, budget_dir=explicit_dir)
            except OSError as exc:
                scan_error = str(exc)
        tests.append(('P1-5 mid-scan OSError propagates instead of returning empty scan and duplicating append',
                      scan_error == 'simulated mid-scan EIO'
                      and open(explicit_ledger, 'rb').read() == lines_before))

        # P1-5(b): truncated multibyte UTF-8 tail is repaired with a newline and never blocks writes.
        utf8_dir = os.path.join(ndir, 'utf8-tail')
        os.makedirs(utf8_dir)
        utf8_ledger = os.path.join(utf8_dir, 'ledger.jsonl')
        with open(utf8_ledger, 'wb') as f:
            f.write(b'{"version":2,"ev":"start","run_id":"r_utf8_seed","ts":1}\n')
            f.write(b'{"version":2,"ev":"start","run_id":"r_utf8_torn","ts":2,"note":"\xe4\xb8')
        r_utf8_1 = record_native_event_once('start', 'r_utf8_next', {'ts': base_now - 20}, budget_dir=utf8_dir)
        r_utf8_2 = record_native_event_once('start', 'r_utf8_next2', {'ts': base_now - 10}, budget_dir=utf8_dir)
        utf8_bytes = open(utf8_ledger, 'rb').read()
        utf8_records = _scan_ledger_records_strict(utf8_ledger)
        tests.append(('P1-5 truncated multibyte UTF-8 tail is newline-repaired and does not block future native writes',
                      (r_utf8_1, r_utf8_2) == ('committed', 'committed')
                      and b'\xe4\xb8\n{' in utf8_bytes and utf8_bytes.endswith(b'\n')
                      and [r['run_id'] for r in utf8_records] == ['r_utf8_seed', 'r_utf8_next', 'r_utf8_next2']))

        # P1-5(c): ordinary load_runs() decodes binary lines independently and skips
        # torn multibyte UTF-8 lines (unterminated or newline-terminated) without raising.
        e2e_utf8_dir = os.path.join(ndir, 'utf8-load-runs')
        os.makedirs(e2e_utf8_dir)
        with open(os.path.join(e2e_utf8_dir, 'ledger.jsonl'), 'wb') as f:
            f.write(b'{"version":2,"ev":"start","run_id":"r_u8_before","ts":100,"model":"gemini-4-neon"}\n')
            f.write(b'{"version":2,"ev":"start","run_id":"r_u8_torn_mid","ts":101,"note":"\xe4\xb8"}\n')
            f.write(b'{"version":2,"ev":"end","run_id":"r_u8_after","ts":102,"exit_code":0,"model":"gemini-4-neon"}\n')
            f.write(b'{"version":2,"ev":"start","run_id":"r_u8_tail","ts":103,"note":"\xf0\x9f\x92')
        with patch.dict(os.environ, {'AGY_BUDGET_DIR': e2e_utf8_dir}):
            u8_rows = {r['run_id']: r for r in load_runs(limit=None, now=base_now)}
            u8_tail_rows = {r['run_id']: r for r in load_runs(limit=None, now=base_now, max_tail_bytes=4096)}
        tests.append(('P1-5 load_runs decodes ledger lines independently across torn UTF-8 tails',
                      set(u8_rows) == {'r_u8_before', 'r_u8_after'}
                      and u8_rows['r_u8_after']['exit_class'] == 'ok'
                      and set(u8_tail_rows) == {'r_u8_before', 'r_u8_after'}))

        # P2-2: ledger FD is fsynced before committed is returned.
        synced_fds = []
        utf8_ino = os.stat(utf8_ledger).st_ino
        real_fsync = os.fsync
        def tracking_fsync(fd):
            if os.fstat(fd).st_ino == utf8_ino:
                synced_fds.append(fd)
            return real_fsync(fd)
        with patch('os.fsync', side_effect=tracking_fsync):
            r_synced = record_native_event_once('start', 'r_durable', {'ts': base_now}, budget_dir=utf8_dir)
        tests.append(('P2-2 record_native_event_once fsyncs ledger FD before returning committed',
                      r_synced == 'committed' and len(synced_fds) >= 1))

        # P2-2(b): a failed initial fsync leaves a visible record; retry must fsync
        # the ledger FD before acknowledging already_committed, and initial ledger
        # creation must also fsync the parent directory.
        retry_dir = os.path.join(ndir, 'fsync-retry')
        retry_ledger = os.path.join(retry_dir, 'ledger.jsonl')
        def failing_fsync(fd):
            raise OSError('simulated fsync failure')
        with patch('os.fsync', side_effect=failing_fsync):
            try:
                record_native_event_once('start', 'r_fsync_retry', {'ts': base_now}, budget_dir=retry_dir)
                fsync_raised = False
            except OSError:
                fsync_raised = True
        retry_ino = os.stat(retry_ledger).st_ino
        retry_dir_ino = os.stat(retry_dir).st_ino
        synced_kinds = []
        def tracking_retry_fsync(fd):
            st = os.fstat(fd)
            if st.st_ino == retry_ino:
                synced_kinds.append('file')
            elif st.st_ino == retry_dir_ino:
                synced_kinds.append('dir')
            return real_fsync(fd)
        with patch('os.fsync', side_effect=tracking_retry_fsync):
            r_retry_committed = record_native_event_once('start', 'r_fsync_retry', {'ts': base_now}, budget_dir=retry_dir)
            r_retry_end = record_native_event_once('end', 'r_fsync_retry', {'ts': base_now + 5}, budget_dir=retry_dir)
            r_retry_end_dup = record_native_event_once('end', 'r_fsync_retry', {'ts': base_now + 5}, budget_dir=retry_dir)
        tests.append(('P2-2 retry after failed fsync syncs ledger FD before already_committed and creation syncs parent dir',
                      fsync_raised is True
                      and (r_retry_committed, r_retry_end, r_retry_end_dup) == ('already_committed', 'committed', 'already_committed')
                      and synced_kinds.count('file') >= 2 and 'dir' in synced_kinds))

        # P1-11: mixed-model native runs sum per-model pricing in load_runs() instead
        # of repricing aggregate usage at the final model's rate.
        mixed_dir = os.path.join(ndir, 'mixed-model')
        os.makedirs(mixed_dir)
        mixed_by_model = {
            'gemini-4-neon': dict(in_uncached=1_000_000, cache_read=0, cache_write=100_000, out=100_000,
                                  in_total=1_100_000, tokens=1_200_000, turns=1, coverage='full',
                                  model='gemini-4-neon', pool='agy-3p'),
            'claude-sonnet-5-5': dict(in_uncached=1_000_000, cache_read=1_000_000, cache_write=200_000, out=50_000,
                                      in_total=2_200_000, tokens=2_250_000, turns=2, coverage='full',
                                      model='claude-sonnet-5-5', pool='claude'),
        }
        record_native_event_once('start', 'r_mixed', {'ts': base_now - 60, 'pool': 'agy-3p',
                                                     'model': 'claude-sonnet-5-5'}, budget_dir=mixed_dir)
        record_native_event_once('end', 'r_mixed', {
            'ts': base_now, 'pool': 'agy-3p', 'model': 'claude-sonnet-5-5',
            'usage': {'in_uncached': 2_000_000, 'cache_read': 1_000_000, 'cache_write': 300_000,
                      'out': 150_000, 'in_total': 3_300_000, 'coverage': 'full'},
            'usage_by_model': mixed_by_model}, budget_dir=mixed_dir)
        with patch.dict(os.environ, {'AGY_BUDGET_DIR': mixed_dir}):
            mixed_row = load_runs(limit=None, now=base_now)[0]
        tests.append(('P1-11 load_runs sums per-model pricing for mixed-model usage_by_model runs',
                      math.isclose(mixed_row['cost_api_eq'], 4.8 + 4.8)
                      and mixed_row['cost_cash'] is None))

    # Final-24h EXPIRING_SURPLUS priority & lowered threshold (>=15% raw projected waste)
    final24_3p = _pacing_rec("agy-3p", 30.6, wk_hrs=13.88, h5=100.0)
    c_final24_3p = classify_pool(final24_3p, now=base_now)
    c_final24_low5h = classify_pool(dict(final24_3p, window_5h_rem_pct=15.0), now=base_now)
    c_final24_guard = classify_pool(dict(final24_3p, window_5h_rem_pct=42.0), now=base_now)
    c_final24_lowconf = classify_pool(dict(final24_3p, conf="low"), now=base_now)
    c_final24_cooled = classify_pool(dict(final24_3p, cooldown_until=base_now + 300), now=base_now)
    tests.append((
        "final-24h agy-3p net_surplus=14.3% burns as EXPIRING_SURPLUS while 5h=15% stays CONSERVE 5h throttle",
        c_final24_3p["state"] == "EXPIRING_SURPLUS" and 5.0 <= c_final24_3p["net_surplus_pct"] < 15.0
        and not c_final24_3p["burst_guarded"]
        and c_final24_low5h["state"] == "CONSERVE" and c_final24_low5h["conserve_scope"] == "5h"
        and c_final24_guard["state"] == "NORMAL" and c_final24_guard["burst_guarded"] is True
        and c_final24_lowconf["state"] == "NORMAL" and not c_final24_lowconf["burst_guarded"]
        and c_final24_cooled["state"] == "COOLDOWN",
    ))
    c_25h_mid = classify_pool(_pacing_rec("agy-3p", 28.0, wk_hrs=25.0, h5=95.0), now=base_now)
    c_24h_mid = classify_pool(_pacing_rec("agy-3p", 28.0, wk_hrs=24.0, h5=95.0), now=base_now)
    tests.append((
        "the former 24h surplus threshold is gone: both sides share the badge and nearly the same price",
        c_25h_mid["state"] == c_24h_mid["state"] == "EXPIRING_SURPLUS"
        and 0 < c_25h_mid["lambda_wk"] - c_24h_mid["lambda_wk"] < 0.05,
    ))

    # Dynamic registered-pool synthesis for pools without live quota telemetry
    dyn_reg = {"agents": {
        "pi-neon": {"route": "pi", "pool": "pi-ultra"},
        "colab-a": {"route": "colab", "pool": "colab-g4"},
        "hymt-a": {"route": "local", "pool": "local-hymt2"},
        "retired": {"route": "pi", "pool": "retired-pool", "enabled": False},
        "sol": {"route": "pi", "pool": "gpt-pi"},
    }}
    dyn_snap = {"collected_at": base_now, "pools": {"gpt-pi": _pacing_rec("gpt-pi", 85.0, wk_hrs=80.0)}}
    dyn_ev = evaluate_all(dyn_snap, reg_data=dyn_reg, now=base_now)
    dyn_cooled_ev = evaluate_all(
        dyn_snap, overrides={"pi-ultra": {"cooldown_until": base_now + 600}},
        reg_data=dyn_reg, gate_pool=("global", ["agy"], None), now=base_now)
    dyn_rows, _, _ = _display_rows(dyn_ev)
    dyn_card = render_budget_card(dyn_ev)
    dyn_brief = render_budget_brief(dyn_ev)
    tests.append((
        "evaluate_all synthesizes enabled registered pools without quota APIs and excludes disabled-only pools",
        all(dyn_ev["pools"][pk]["telemetry_unknown"] is True
            and dyn_ev["pools"][pk]["source"] == "registry (no quota API)"
            and dyn_ev["pools"][pk]["conf"] == "none"
            and dyn_ev["pools"][pk]["weekly_rem_pct"] is None
            and dyn_ev["pools"][pk]["window_5h_rem_pct"] is None
            and dyn_ev["pools"][pk]["state"] == "NORMAL"
            and dyn_ev["pools"][pk]["refresh_pending"] is False
            for pk in ("pi-ultra", "colab-g4", "local-hymt2"))
        and "retired-pool" not in dyn_ev["pools"]
        and dyn_ev["pools"]["gpt-pi"].get("telemetry_unknown") is not True
        and [r["pool"] for r in dyn_rows][-3:] == ["colab-g4", "local-hymt2", "pi-ultra"]
        and "pi-ultra" in dyn_card and "pi-ultra ok" in dyn_brief,
    ))
    tests.append((
        "synthesized registered pools honor reactive cooldown overrides and gate rules",
        dyn_cooled_ev["pools"]["pi-ultra"]["state"] == "COOLDOWN"
        and dyn_cooled_ev["pools"]["pi-ultra"]["telemetry_unknown"] is True
        and dyn_cooled_ev["pools"]["pi-ultra"]["gated"] is True
        and dyn_cooled_ev["pools"]["colab-g4"]["state"] == "NORMAL"
        and dyn_cooled_ev["pools"]["colab-g4"]["gated"] is True,
    ))
    # Audit P1-12: registered-pool synthesis must preserve unconfirmed recovery and cooldowns.
    _p112_snap = {"collected_at": base_now - 60, "pools": {}}
    _p112_raw = {"pi-ultra": {"cooldown_until": base_now - 10}}
    _p112_merged = evaluate_all(
        _p112_snap, overrides={"pi-ultra": {"cooldown_until": base_now - 10}},
        raw_overrides=_p112_raw, reg_data=dyn_reg, now=base_now)["pools"]["pi-ultra"]
    _p112_pruned = evaluate_all(
        _p112_snap, overrides={}, raw_overrides=_p112_raw,
        reg_data=dyn_reg, now=base_now)["pools"]["pi-ultra"]
    tests.append((
        "P1-12 elapsed cooldown + missing snapshot + pending recovery keeps registered pool in COOLDOWN",
        all(p["state"] == "COOLDOWN" and p["refresh_pending"] is True
            and p["recovery_unconfirmed"] is True and p["cooldown_until"] == base_now - 10
            for p in (_p112_merged, _p112_pruned))
        and _p112_pruned["source"] == "registry (no quota API)",
    ))
    _p112_monitored = evaluate_all(
        _p112_snap, overrides={}, raw_overrides={"gpt-pi": {"cooldown_until": base_now - 5}},
        reg_data=dyn_reg, now=base_now)["pools"]
    _p112_clean_missing = evaluate_all(_p112_snap, reg_data=dyn_reg, now=base_now)["pools"]
    tests.append((
        "P1-12 monitored pools missing telemetry are distinguished from API-less pools and keep recovery state",
        _p112_monitored["gpt-pi"]["state"] == "COOLDOWN"
        and _p112_monitored["gpt-pi"]["recovery_unconfirmed"] is True
        and _p112_monitored["gpt-pi"]["source"] == "registry (quota API missing)"
        and "gpt-pi" not in _p112_clean_missing,
    ))

    # Round-2 P1-12: a sibling collector's fresh fetch advances aggregate collected_at
    # past the elapsed cooldown, but must never confirm recovery for the missing pool.
    _p112_fresh_sibling = {
        "collected_at": base_now,
        "pools": {"kimi": {"pool": "kimi", "weekly_rem_pct": 80.0, "fetched_at": base_now}},
    }
    _p112_elapsed_raw = {"gpt-pi": {"cooldown_until": base_now - 10}}
    _p112_absent = evaluate_all(
        _p112_fresh_sibling, overrides={}, raw_overrides=_p112_elapsed_raw,
        reg_data=dyn_reg, now=base_now)["pools"]
    _p112_undated = evaluate_all(
        _p112_fresh_sibling, overrides={"gpt-pi": {"weekly_rem_pct": 50.0}},
        raw_overrides=_p112_elapsed_raw, reg_data=dyn_reg, now=base_now)["pools"]
    _p112_api_less_recovered = evaluate_all(
        _p112_fresh_sibling, overrides={},
        raw_overrides={"pi-ultra": {"cooldown_until": base_now - 10}},
        reg_data=dyn_reg, now=base_now)["pools"]["pi-ultra"]
    _p112_own_fresh = evaluate_all(
        {"collected_at": base_now, "pools": dict(_p112_fresh_sibling["pools"],
                                               **{"gpt-pi": {"pool": "gpt-pi", "weekly_rem_pct": 75.0, "fetched_at": base_now}})},
        overrides={}, raw_overrides=_p112_elapsed_raw, reg_data=dyn_reg, now=base_now)["pools"]["gpt-pi"]
    tests.append((
        "P1-12 monitored pool recovery requires its own fresh fetched_at, never sibling collected_at",
        all(p["state"] == "COOLDOWN" and p["refresh_pending"] is True and p["recovery_unconfirmed"] is True
            for p in (_p112_absent["gpt-pi"], _p112_undated["gpt-pi"]))
        and _p112_api_less_recovered["recovery_unconfirmed"] is False
        and _p112_own_fresh["state"] == "NORMAL"
        and _p112_own_fresh["refresh_pending"] is False
        and not _p112_own_fresh.get("recovery_unconfirmed")
    ))

    # Missing-trace cache diagnoses: legacy/truncated/running never masquerade as telemetry_unknown.
    def _diag_case(**overrides):
        case = {'run_id': 'r_diag_plain', 'has_trace': False, 'exit_class': 'ok', 'exit_code': 0}
        case.update(overrides)
        return case
    tests.append(('missing-trace diagnosis: running wins over legacy and truncated signals',
                  _missing_trace_diagnosis(_diag_case(run_id='legacy_1', exit_class='running', exit_code=124))
                  == {'reason': 'running_no_turn_yet', 'idx': None,
                      'evidence': 'Run still in progress; first turn has not completed yet',
                      'lever': 'Run is still in progress before completing its first turn; refresh after a turn finishes.'}))
    tests.append(('missing-trace diagnosis: legacy run predates trace capture',
                  _missing_trace_diagnosis(_diag_case(run_id='legacy_42'))
                  == {'reason': 'legacy_no_trace', 'idx': None,
                      'evidence': 'Legacy run recorded before per-turn trace capture',
                      'lever': 'Historical run predates per-turn trace telemetry; no adapter action needed.'}))
    tests.append(('missing-trace diagnosis: legacy id with a trace is not legacy_no_trace',
                  _missing_trace_diagnosis(_diag_case(run_id='legacy_42', has_trace=True))['reason'] == 'telemetry_unknown'))
    tests.append(('missing-trace diagnosis: truncated exit classes and codes',
                  all(_missing_trace_diagnosis(_diag_case(exit_class=cls))['reason'] == 'truncated_no_usage'
                      for cls in ('timeout_in_tool', 'timeout_generating', 'timeout_working', 'timeout_stalled',
                                  'timeout_active', 'timeout', 'killed', 'lost'))
                  and all(_missing_trace_diagnosis(_diag_case(exit_class='error', exit_code=code))['reason'] == 'truncated_no_usage'
                          for code in (124, 137, 142, 143))
                  and _missing_trace_diagnosis(_diag_case(exit_class='timeout_in_tool', exit_code=124))
                  == {'reason': 'truncated_no_usage', 'idx': None,
                      'evidence': 'Run ended early before emitting usage summary',
                      'lever': 'Run ended early (timeout/killed/lost) before emitting its final usage frame; use --dynamic-timeout or a larger budget.'}))
    tests.append(('missing-trace diagnosis: plain completed run stays telemetry_unknown',
                  _missing_trace_diagnosis(_diag_case(exit_class='error', exit_code=1))
                  == {'reason': 'telemetry_unknown', 'idx': None, 'evidence': 'No completed turn trace',
                      'lever': 'Enable a token/cache-capable adapter; inspect the retained raw stream.'}))
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': td}), patch('time.time', return_value=base_now):
        diag_common = dict(agent_id='sonnet', pool='claude', adapter='claude', model='sonnet',
                           thinking='high', preset='engineering', mode='write')
        record_start(run_id='r_diag_live', pid=os.getpid(), now=base_now - 10, **diag_common)
        record_dispatch(**diag_common, duration_s=5, exit_code=124, exit_class='timeout_in_tool',
                        run_id='r_diag_cut', now=base_now - 5)
        record_dispatch(**diag_common, duration_s=5, exit_code=124, run_id='r_diag_code', now=base_now - 5)
        record_dispatch(**diag_common, duration_s=5, exit_code=1, run_id='r_diag_plain', now=base_now - 5)
        record_dispatch(**diag_common, duration_s=5, exit_code=0, now=base_now - 5)
        diag_rows = {r['run_id']: r for r in load_runs(limit=None, now=base_now)}
        legacy_id = next(rid for rid in diag_rows if rid.startswith('legacy_'))
        diag_expected = {'r_diag_live': 'running_no_turn_yet', legacy_id: 'legacy_no_trace',
                         'r_diag_cut': 'truncated_no_usage', 'r_diag_code': 'truncated_no_usage',
                         'r_diag_plain': 'telemetry_unknown'}
        tests.append(('load_run_detail missing-trace diagnoses cover running/legacy/truncated/unknown',
                      all(load_run_detail(rid)['miss_diagnosis'][0]['reason'] == reason
                          and load_run_detail(rid)['miss_diagnosis'][0]['lever'] == _MISS_LEVERS[reason]
                          for rid, reason in diag_expected.items())))
        tests.append(('_detail_for_run missing-trace diagnoses cover running/legacy/truncated/unknown',
                      all(_detail_for_run(diag_rows[rid])['miss_diagnosis'][0]['reason'] == reason
                          for rid, reason in diag_expected.items())))
        with patch.dict(globals(), load_runs=lambda **kw: list(diag_rows.values())):
            diag_agg = aggregate_usage({'pools': {}}, days=14, now=base_now, reg_data={})
        tests.append(('aggregate_usage cache_summary miss_counts cover running/legacy/truncated/unknown',
                      diag_agg['cache_summary']['miss_counts'] == {'running_no_turn_yet': 1, 'legacy_no_trace': 1,
                                                                   'truncated_no_usage': 2, 'telemetry_unknown': 1}))

    # Per-turn cache diagnoses: healthy warm reuse/growth vs genuine drops and trailing incomplete turns.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': td}):
        def _miss_cases(rid, turn_specs, **run_kw):
            trace_path = os.path.join(td, 'runs', rid, 'trace.jsonl')
            os.makedirs(os.path.dirname(trace_path), exist_ok=True)
            with open(trace_path, 'w', encoding='utf-8') as stream:
                for idx, usage_kw, extra in turn_specs:
                    usage = {'in_uncached': 0, 'cache_read': 0, 'cache_write': 0,
                             'in_total': 10000, 'out': 100, 'coverage': 'full'}
                    usage.update(usage_kw)
                    stream.write(json.dumps({'ev': 'turn', 'idx': idx, 'model': 'sonnet',
                                             'usage': usage, **extra}) + '\n')
            run = {'run_id': rid, 'pool': 'claude', 'model': 'sonnet', 'exit_class': 'ok', 'exit_code': 0}
            run.update(run_kw)
            return [(d['reason'], d['idx']) for d in _detail_for_run(run)['miss_diagnosis']]

        def _turn(idx, total, read, uncached):
            return (idx, {'in_total': total, 'cache_read': read, 'in_uncached': uncached}, {})

        growth = _miss_cases('r_miss_growth', [
            _turn(1, 10000, 8000, 1000), _turn(2, 11200, 10000, 1200), _turn(3, 12400, 11200, 1200)],
            session_mode='ephemeral')
        drop = _miss_cases('r_miss_drop', [
            _turn(1, 10000, 9000, 1000), _turn(2, 11000, 0, 11000), _turn(3, 12000, 2000, 10000)],
            session_mode='ephemeral')
        tests.append(('cache miss diagnosis ignores normal multi-turn incremental growth',
                      growth == []))
        tests.append(('cache miss diagnosis flags mid-run cache drops to zero and below half of prev_total',
                      drop == [('unexplained', 2), ('unexplained', 3)]))
        tests.append(('cache miss diagnosis classifies ephemeral turn 1 partial hit vs warm shared prefix',
                      _miss_cases('r_miss_eph_9', [_turn(1, 10000, 900, 9000)], session_mode='ephemeral') == [('cold_start', 1)]
                      and _miss_cases('r_miss_eph_85', [_turn(1, 10000, 8500, 1000)], session_mode='ephemeral') == []))
        tests.append(('cache miss diagnosis classifies resume turn 1 expired, warm and partial prefix loss',
                      _miss_cases('r_miss_res_0', [_turn(1, 10000, 0, 10000)], session_mode='resume') == [('cold_resume', 1)]
                      and _miss_cases('r_miss_res_95', [_turn(1, 10000, 9500, 500)], session_mode='resume') == []
                      and _miss_cases('r_miss_res_20', [_turn(1, 10000, 2000, 8000)], session_mode='resume') == [('unexplained', 1)]))
        no_usage_tail = [(1, {'coverage': 'none'}, {})]
        tests.append(('cache miss diagnosis labels trailing incomplete turn by run state, not mid-run or ok tails',
                      _miss_cases('r_miss_timeout_tail', [_turn(1, 10000, 9000, 1000), (2, {'coverage': 'none'}, {})],
                                  session_mode='ephemeral', exit_class='timeout_generating', exit_code=124) == [('truncated_no_usage', 2)]
                      and _miss_cases('r_miss_running_tail', no_usage_tail, exit_class='running') == [('running_no_turn_yet', 1)]
                      and _miss_cases('r_miss_ok_mid', [_turn(1, 10000, 9000, 1000), (2, {'coverage': 'none'}, {}),
                                                       _turn(3, 11000, 10000, 1000)], session_mode='ephemeral')
                      == [('telemetry_unknown', 2)]
                      and _miss_cases('r_miss_ok_tail', no_usage_tail) == [('telemetry_unknown', 1)]
                      and _miss_cases('r_miss_partial_tail', [(1, {'coverage': 'partial', 'cache_read': None, 'in_total': 1000, 'in_uncached': 1000}, {})],
                                      exit_class='timeout_generating', exit_code=124) == [('telemetry_unknown', 1)]))
        fam_tight_ev = evaluate_all({"collected_at": base_now, "pools": {
            "gpt-pi": dict(_pacing_rec("gpt-pi", 20.0, wk_hrs=126.0, h5=90.0), email_hint="pi*"),
            "gpt-omp": dict(_pacing_rec("gpt-omp", 100.0, wk_hrs=126.0, h5=99.0), email_hint="omp*"),
        }}, now=base_now)
        tests.append(('family redundancy promotion recomputes weekly_reserve_tier to tight for 12-25% remaining',
                      fam_tight_ev['pools']['gpt-pi']['state'] == 'NORMAL'
                      and fam_tight_ev['pools']['gpt-pi'].get('weekly_reserve_tier') == 'tight'))

    # v1 complexity resolver parity, fix-freeze, floor fail-fast and dispatch provenance persistence.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td_cx, \
            patch.dict(os.environ, {'AGY_BUDGET_DIR': td_cx, 'AGENT_DELEGATE_DEPTH': '0', 'AGY_WORKFLOW_ID': ''}), \
            patch('time.time', return_value=base_now):
        cx_sess = os.path.join(td_cx, 'sessions')
        os.makedirs(cx_sess, exist_ok=True)
        cx_ws = os.path.realpath(os.path.join(td_cx, 'ws'))
        os.makedirs(cx_ws, exist_ok=True)

        def cx_raises(fn, *args, **kwargs):
            try:
                fn(*args, **kwargs)
            except ValueError:
                return True
            return False

        parity_ok = True
        for role in ('scout', 'fast-task', 'project-coding', 'review', 'advisor'):
            for owns in (None, 0, 3, 4):
                got = resolve_auto_workflow(f'conv-cx-par-{role}-{owns}', role=role, owns_count=owns,
                                            workspace=cx_ws, now=base_now, sessions_dir=cx_sess,
                                            budget_dir=td_cx)
                exp = fleet_metrics.resolve_complexity(role=role, owns_count=owns)
                parity_ok = parity_ok and (got['complexity_tier'] == exp['tier']
                                           and got['complexity_source'] == exp['source']
                                           and got['complexity_scheme'] == 'v1')
        tests.append(('resolve_auto_workflow parity with fleet_metrics.resolve_complexity across canonical roles/owns',
                      parity_ok))

        # Round-2 fix freeze from L3 execute (derived via owns_count=4).
        conv_fz = 'conv-cx-freeze'
        ex1 = resolve_auto_workflow(conv_fz, role='project-coding', owns_count=4, workspace=cx_ws,
                                    now=base_now, sessions_dir=cx_sess, budget_dir=td_cx)
        active_ex1 = get_active_workflow(conv_fz, workspace=cx_ws, now=base_now + 1, budget_dir=td_cx)
        rv1 = resolve_auto_workflow(conv_fz, role='review', workspace=cx_ws,
                                    now=base_now + 2, sessions_dir=cx_sess, budget_dir=td_cx)
        fx1 = resolve_auto_workflow(conv_fz, role='project-coding', workspace=cx_ws,
                                    now=base_now + 3, sessions_dir=cx_sess, budget_dir=td_cx)
        tests.append(('round-2 fix freezes L3 project-coding tier with workflow_inherited provenance',
                      ex1['complexity_tier'] == 'L3' and ex1['complexity_source'] == 'derived_owns'
                      and active_ex1.get('execute_complexity_tier') == 'L3'
                      and rv1['complexity_tier'] == 'L3' and rv1['complexity_source'] == 'derived_role'
                      and fx1['workflow_stage'] == 'fix' and fx1['workflow_round'] == 2
                      and fx1['complexity_tier'] == 'L3' and fx1['complexity_source'] == 'workflow_inherited'))

        # Explicit L4 execute freezes into fix; review stays L3 and never inherits execute tier.
        conv_fz4 = 'conv-cx-freeze4'
        ex4 = resolve_auto_workflow(conv_fz4, role='project-coding', explicit_tier='L4', workspace=cx_ws,
                                    now=base_now, sessions_dir=cx_sess, budget_dir=td_cx)
        _ = resolve_auto_workflow(conv_fz4, role='review', workspace=cx_ws,
                                  now=base_now + 1, sessions_dir=cx_sess, budget_dir=td_cx)
        fx4 = resolve_auto_workflow(conv_fz4, role='project-coding', workspace=cx_ws,
                                    now=base_now + 2, sessions_dir=cx_sess, budget_dir=td_cx)
        rv_after = resolve_auto_workflow(conv_fz4, role='review', explicit_tier='L3', workspace=cx_ws,
                                         now=base_now + 3, sessions_dir=cx_sess, budget_dir=td_cx)
        tests.append(('explicit L4 execute freezes into round-2 fix while review stays explicit/derived L3',
                      ex4['complexity_tier'] == 'L4' and fx4['complexity_tier'] == 'L4'
                      and fx4['complexity_source'] == 'workflow_inherited'
                      and rv_after['complexity_tier'] == 'L3'))

        # Corrupt/legacy below-floor stored execute tier can never push a fix below role floor.
        with _ledger_lock(td_cx):
            _wfs = _load_active_workflows_locked(td_cx)
            _wf_key = _find_workflow_key(_wfs, ex1['workflow_id'])
            _wfs[_wf_key]['execute_complexity_tier'] = 'L1'
            _save_active_workflows_locked(_wfs, td_cx)
        _ = resolve_auto_workflow(conv_fz, role='review', workspace=cx_ws,
                                  now=base_now + 4, sessions_dir=cx_sess, budget_dir=td_cx)
        fx_floor = resolve_auto_workflow(conv_fz, role='project-coding', workspace=cx_ws,
                                         now=base_now + 5, sessions_dir=cx_sess, budget_dir=td_cx)
        tests.append(('fix tier freeze never drops below role floor L2 even if stored tier is L1',
                      fx_floor['workflow_stage'] == 'fix' and fx_floor['complexity_tier'] in ('L2', 'L3', 'L4')
                      and fleet_metrics._TIER_RANK[fx_floor['complexity_tier']] >= 2))

        # Strict floor rejections on resolve_auto_workflow (API with and without parent_conv_id, and CLI).
        cli_rej = 0
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            for r_bad, t_bad in (('review', 'L2'), ('review', 'L1'), ('advisor', 'L2'), ('advisor', 'L1')):
                cli_rej += int(main(['resolve-auto-workflow', '--parent-conv-id', 'conv-cx-rej',
                                     '--role', r_bad, '--complexity-tier', t_bad]) == 2)
                cli_rej += int(main(['resolve-auto-workflow',
                                     '--role', r_bad, '--complexity-tier', t_bad, '--tsv']) == 2)
        tests.append(('resolve_auto_workflow rejects below-floor explicit tiers with ValueError',
                      all(cx_raises(resolve_auto_workflow, cid, role=r_bad, explicit_tier=t_bad,
                                    budget_dir=td_cx, sessions_dir=cx_sess)
                          for r_bad, t_bad in (('review', 'L1'), ('review', 'L2'), ('advisor', 'L1'), ('advisor', 'L2'))
                          for cid in ('conv-cx-rej-api', ''))
                      and cx_raises(resolve_auto_workflow, '', explicit_tier='L5', budget_dir=td_cx)
                      and cli_rej == 8))

        # resolve-auto-workflow --owns-count CLI and strict 6-field TSV compatibility.
        with redirect_stdout(io.StringIO()) as out_cx_json:
            rc_cx_json = main(['resolve-auto-workflow', '--parent-conv-id', 'conv-cx-cli-owns',
                               '--role', 'project-coding', '--owns-count', '4', '--workspace', cx_ws])
        with redirect_stdout(io.StringIO()) as out_cx_tsv:
            rc_cx_tsv = main(['resolve-auto-workflow', '--parent-conv-id', 'conv-cx-cli-owns-2',
                              '--role', 'project-coding', '--owns-count', '4', '--workspace', cx_ws, '--tsv'])
        tsv_fields = out_cx_tsv.getvalue().rstrip('\n').split('\t')
        cx_js = json.loads(out_cx_json.getvalue()) if rc_cx_json == 0 else {}
        tests.append(('resolve-auto-workflow CLI --owns-count promotes L3 and keeps TSV at 6 fields',
                      rc_cx_json == 0 and cx_js['complexity_tier'] == 'L3'
                      and cx_js['complexity_source'] == 'derived_owns' and cx_js['complexity_scheme'] == 'v1'
                      and rc_cx_tsv == 0 and len(tsv_fields) == 6 and tsv_fields[3] == 'L3'))

        # Start-event dispatch provenance persists and survives start+end merge and late starts.
        cx_start = record_start(run_id='r_cx_prov', role='project-coding', agent_id='a1', pool='',
                               complexity_tier='L3', complexity_source='derived_owns',
                               complexity_scheme='v1', owns_count=5, brief_chars=1234,
                               now=base_now - 100, allow_auto_grade=False)
        record_dispatch(agent_id='a1', pool='', adapter='generic', model='m', thinking='high',
                        preset='engineering', mode='write', duration_s=5.0, exit_code=0,
                        run_id='r_cx_prov', role='project-coding', now=base_now - 50)
        _append_event('ledger.jsonl', dict(ev='end', run_id='r_cx_late', ts=base_now - 60,
                                          exit_class='ok', duration_s=5))
        record_start(run_id='r_cx_late', role='project-coding', complexity_tier='L4',
                     complexity_source='explicit', complexity_scheme='v1', owns_count=0, brief_chars=0,
                     now=base_now - 100, allow_auto_grade=False)
        record_dispatch(agent_id='a1', pool='', adapter='generic', model='m', thinking='high',
                        preset='ephemeral', mode='read-only', duration_s=3.0, exit_code=0,
                        role='review', complexity_tier='L4', complexity_source='explicit',
                        complexity_scheme='v1', owns_count=2, brief_chars=88, now=base_now - 40)
        record_dispatch(agent_id='a1', pool='', adapter='generic', model='m', thinking='high',
                        preset='engineering', mode='write', duration_s=6.0, exit_code=0,
                        run_id='r_cx_both', role='project-coding', complexity_tier='L2',
                        complexity_source='derived_role', complexity_scheme='v1', owns_count=1,
                        brief_chars=420, now=base_now - 30)
        # Historical v0 record without v1 fields must remain untouched.
        _append_event('ledger.jsonl', dict(version=1, run_id='r_cx_v0', ts=base_now - 20,
                                          agent_id='a1', role='project-coding', exit_code=0, duration_s=4))

        start_events_cx = {e['run_id']: e for e in _read_events(_ledger_path())
                           if e.get('ev') == 'start' and e.get('run_id') in ('r_cx_prov', 'r_cx_late')}
        rows_cx = {r['run_id']: r for r in load_runs(limit=None, now=base_now + 10)}
        merged_cx = rows_cx['r_cx_prov']
        late_cx = rows_cx['r_cx_late']
        v0_cx = rows_cx['r_cx_v0']
        tests.append(('start events persist complexity_scheme/source, owns_count and brief_chars',
                      cx_start['ok'] is True
                      and start_events_cx['r_cx_prov'].get('complexity_scheme') == 'v1'
                      and start_events_cx['r_cx_prov'].get('complexity_source') == 'derived_owns'
                      and start_events_cx['r_cx_prov'].get('owns_count') == 5
                      and start_events_cx['r_cx_prov'].get('brief_chars') == 1234
                      and start_events_cx['r_cx_prov'].get('complexity_tier') == 'L3'))
        tests.append(('load_runs merge preserves start complexity provenance and zero owns_count/brief_chars',
                      merged_cx.get('complexity_scheme') == 'v1'
                      and merged_cx.get('complexity_source') == 'derived_owns'
                      and merged_cx.get('owns_count') == 5 and merged_cx.get('brief_chars') == 1234
                      and merged_cx.get('complexity_tier') == 'L3'
                      and late_cx.get('complexity_scheme') == 'v1'
                      and late_cx.get('complexity_source') == 'explicit'
                      and late_cx.get('owns_count') == 0 and late_cx.get('brief_chars') == 0
                      and late_cx.get('complexity_tier') == 'L4'))
        standalone_cx = [e for e in _read_events(_ledger_path())
                         if 'run_id' not in e and e.get('complexity_scheme') == 'v1']
        standalone_rows_cx = [r for r in rows_cx.values()
                              if r['run_id'].startswith('legacy_') and r.get('complexity_scheme') == 'v1']
        both_cx = rows_cx['r_cx_both']
        tests.append(('standalone and end-event records persist v1 complexity provenance',
                      len(standalone_cx) == 1 and standalone_cx[0].get('owns_count') == 2
                      and standalone_cx[0].get('brief_chars') == 88
                      and len(standalone_rows_cx) == 1 and standalone_rows_cx[0].get('complexity_tier') == 'L4'
                      and both_cx.get('complexity_scheme') == 'v1'
                      and both_cx.get('complexity_source') == 'derived_role'
                      and both_cx.get('owns_count') == 1 and both_cx.get('brief_chars') == 420))
        tests.append(('historical v0 ledger rows remain untouched (no v1 provenance keys added)',
                      all(k not in v0_cx for k in ('complexity_scheme', 'complexity_source',
                                                  'owns_count', 'brief_chars'))))

        # Round-1 audit P1 #2: every new explicit tier write validates the role floor even with empty source.
        cx_ledger_before = open(_ledger_path(), 'rb').read()
        default_source_rej = (
            cx_raises(record_start, run_id='r_cx_ds_bad1', role='review', complexity_tier='L2')
            and cx_raises(record_start, run_id='r_cx_ds_bad2', role='review', complexity_tier='L2',
                          complexity_source='derived_role')
            and cx_raises(record_dispatch, agent_id='a1', pool='', adapter='generic', model='m', thinking='high',
                          preset='', mode='read-only', duration_s=1, exit_code=0,
                          role='review', complexity_tier='L2')
        )
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            rc_ds_cli_start = main(['start', '--run-id', 'r_cx_ds_cli', '--role', 'review',
                                    '--complexity-tier', 'L2'])
            rc_ds_cli_rec = main(['record', '--agent', 'a1', '--pool', '', '--adapter', 'generic',
                                  '--role', 'review', '--complexity-tier', 'L2'])
        tests.append(('record_start/record_dispatch/CLI validate floor with default empty complexity_source',
                      default_source_rej and rc_ds_cli_start == 2 and rc_ds_cli_rec == 2
                      and open(_ledger_path(), 'rb').read() == cx_ledger_before))

        # Round-1 audit P1 #1: custom-role parity (min_tier=3) across routing plan and budget workflow/records.
        custom_rt_path = os.path.join(td_cx, 'routing-custom.json')
        custom_role_full = {
            'label': 'Deep Ops', 'description': '', 'mode': 'write', 'min_tier': 3,
            'deadline_s': 600, 'wait_usd_per_min': 0.25, 'bad_outcome_usd': 2.0,
            'requires': [], 'inherit_from': 'project-coding',
        }
        _atomic_write_json(custom_rt_path, {'custom_roles': {'deep-ops': custom_role_full}})
        with patch.dict(os.environ, {'AGY_ROUTING_CONFIG': custom_rt_path}):
            rt_for_cx = _load_sibling_module('agent-routing.py', 'budget_p1_routing_test')
            reg_for_cx = _load_sibling_module('agent-registry.py', 'budget_p1_reg_test')
            p_c_none = rt_for_cx.plan_for_role(sys.modules[__name__], reg_for_cx, 'deep-ops',
                                               owns_count=None, now=base_now)
            p_c_four = rt_for_cx.plan_for_role(sys.modules[__name__], reg_for_cx, 'deep-ops',
                                               owns_count=4, now=base_now)
            b_c_none = resolve_auto_workflow('conv-c-parity-1', role='deep-ops', owns_count=None,
                                             workspace=cx_ws, sessions_dir=cx_sess, budget_dir=td_cx)
            b_c_four = resolve_auto_workflow('conv-c-parity-2', role='deep-ops', owns_count=4,
                                             workspace=cx_ws, sessions_dir=cx_sess, budget_dir=td_cx)
            custom_floor_ok = (cx_raises(record_start, run_id='r_cx_custom_l2', role='deep-ops',
                                         complexity_tier='L2', budget_dir=td_cx)
                               and cx_raises(resolve_auto_workflow, 'conv-c-parity-bad', role='deep-ops',
                                             explicit_tier='L2', workspace=cx_ws, sessions_dir=cx_sess,
                                             budget_dir=td_cx)
                               and record_start(run_id='r_cx_custom_l3', role='deep-ops',
                                                complexity_tier='L3', now=base_now - 5,
                                                allow_auto_grade=False).get('ok') is True)
        tests.append(('custom role min_tier=3 parity across plan, resolve_auto_workflow and floor checks',
                      p_c_none['complexity_tier'] == b_c_none['complexity_tier'] == 'L3'
                      and p_c_four['complexity_tier'] == b_c_four['complexity_tier'] == 'L4'
                      and custom_floor_ok))

        # Round-1 audit P1 #3/#5: parallel execute max freeze, retry-of freeze, and --tsv/--tsv-v2 shapes.
        conv_par = 'conv-cx-parallel-max'
        resolve_auto_workflow(conv_par, role='project-coding', explicit_tier='L3', workspace=cx_ws,
                              now=base_now, sessions_dir=cx_sess, budget_dir=td_cx)
        ex_l2_par = resolve_auto_workflow(conv_par, role='project-coding', explicit_tier='L2', workspace=cx_ws,
                                          now=base_now + 1, sessions_dir=cx_sess, budget_dir=td_cx)
        resolve_auto_workflow(conv_par, role='review', workspace=cx_ws,
                              now=base_now + 2, sessions_dir=cx_sess, budget_dir=td_cx)
        fx_par = resolve_auto_workflow(conv_par, role='project-coding', workspace=cx_ws,
                                       now=base_now + 3, sessions_dir=cx_sess, budget_dir=td_cx)
        entry_par = get_active_workflow(conv_par, workspace=cx_ws, budget_dir=td_cx)
        tests.append(('parallel L2 execute cannot lower frozen L3 execute_complexity_tier for round-2 fix',
                      ex_l2_par['complexity_tier'] == 'L2'
                      and entry_par.get('execute_complexity_tier') == 'L3'
                      and fx_par['workflow_stage'] == 'fix' and fx_par['complexity_tier'] == 'L3'
                      and fx_par['complexity_source'] == 'workflow_inherited'))

        # Originating L3 run in ledger (no run_tiers cache entry) retried after workflow later had L2 slice.
        record_start(run_id='r_origin_l3_cx', role='project-coding', complexity_tier='L3',
                     workflow_id=ex1['workflow_id'], workflow_stage='execute', workflow_round=1,
                     now=base_now - 40, allow_auto_grade=False)
        conv_retry = 'conv-cx-retry-freeze'
        resolve_auto_workflow(conv_retry, role='project-coding', explicit_tier='L3', workspace=cx_ws,
                              now=base_now, sessions_dir=cx_sess, budget_dir=td_cx)
        resolve_auto_workflow(conv_retry, role='project-coding', explicit_tier='L2', workspace=cx_ws,
                              now=base_now + 1, sessions_dir=cx_sess, budget_dir=td_cx)
        rt_fix = resolve_auto_workflow(conv_retry, role='project-coding', retry_of='r_origin_l3_cx',
                                       workspace=cx_ws, now=base_now + 4, sessions_dir=cx_sess,
                                       budget_dir=td_cx)
        with redirect_stdout(io.StringIO()) as tsv_v1_out:
            rc_tsv_v1 = main(['resolve-auto-workflow', '--parent-conv-id', conv_par, '--role', 'project-coding',
                              '--workflow-stage', 'fix', '--workspace', cx_ws, '--tsv'])
        with redirect_stdout(io.StringIO()) as tsv_v2_out:
            rc_tsv_v2 = main(['resolve-auto-workflow', '--parent-conv-id', conv_par, '--role', 'project-coding',
                              '--workflow-stage', 'fix', '--workspace', cx_ws, '--tsv-v2'])
        with redirect_stdout(io.StringIO()) as tsv_v2_retry_out:
            rc_tsv_v2_retry = main(['resolve-auto-workflow', '--parent-conv-id', conv_retry,
                                    '--role', 'project-coding', '--retry-of', 'r_origin_l3_cx',
                                    '--workflow-stage', 'fix', '--workspace', cx_ws, '--tsv-v2'])
        f_v1 = tsv_v1_out.getvalue().rstrip('\n').split('\t')
        f_v2 = tsv_v2_out.getvalue().rstrip('\n').split('\t')
        f_v2_rt = tsv_v2_retry_out.getvalue().rstrip('\n').split('\t')
        tests.append(('retry_of inherits originating L3 tier with retry_inherited provenance',
                      rt_fix['complexity_tier'] == 'L3' and rt_fix['complexity_source'] == 'retry_inherited'))
        tests.append(('resolve-auto-workflow --tsv stays 6 fields and --tsv-v2 emits 8 with source and v1 scheme',
                      rc_tsv_v1 == 0 and len(f_v1) == 6 and f_v1[3] == 'L3'
                      and rc_tsv_v2 == 0 and len(f_v2) == 8 and f_v2[3] == 'L3'
                      and f_v2[6] == 'workflow_inherited' and f_v2[7] == 'v1'
                      and rc_tsv_v2_retry == 0 and len(f_v2_rt) == 8
                      and f_v2_rt[6] == 'retry_inherited' and f_v2_rt[7] == 'v1'))

        ledger_cx_before = open(_ledger_path(), 'rb').read()
        api_floor_rej = sum(int(x) for x in (
            cx_raises(record_start, run_id='r_cx_bad1', role='review', complexity_tier='L2', complexity_source='explicit'),
            cx_raises(record_start, run_id='r_cx_bad2', role='review', complexity_tier='L1', complexity_source='explicit'),
            cx_raises(record_start, run_id='r_cx_bad3', role='advisor', complexity_tier='L1', complexity_source='explicit'),
            cx_raises(record_dispatch, agent_id='a1', pool='', adapter='generic', model='m', thinking='high',
                      preset='', mode='read-only', duration_s=1, exit_code=0,
                      role='review', complexity_tier='L2', complexity_source='explicit'),
            cx_raises(record_start, run_id='r_cx_bad4', role='project-coding', owns_count=-1),
            cx_raises(record_start, run_id='r_cx_bad5', role='project-coding', brief_chars=-1),
            cx_raises(record_dispatch, agent_id='a1', pool='', adapter='generic', model='m', thinking='high',
                      preset='', mode='read-only', duration_s=1, exit_code=0, owns_count=True),
        ))
        cli_floor_rej = 0
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            cli_floor_rej += int(main(['record-start', '--run-id', 'r_cx_clibad', '--role', 'review',
                                       '--complexity-tier', 'L2', '--complexity-source', 'explicit']) == 2)
            cli_floor_rej += int(main(['record', '--agent', 'a1', '--pool', '', '--adapter', 'generic',
                                       '--role', 'review', '--complexity-tier', 'L2',
                                       '--complexity-source', 'explicit']) == 2)
            cli_floor_rej += int(main(['record-start', '--run-id', 'r_cx_clibad2', '--owns-count', '-2']) == 2)
            cli_floor_rej += int(main(['record-start', '--run-id', 'r_cx_clibad3',
                                       '--brief-chars', '-10']) == 2)
        tests.append(('record_start/record_dispatch and CLI fail fast on explicit floor violation and negative scope counts',
                      api_floor_rej == 7 and cli_floor_rej == 4
                      and open(_ledger_path(), 'rb').read() == ledger_cx_before))

        # Valid start + record CLI flags round-trip through load_runs.
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            rc_ok_start = main(['record-start', '--run-id', 'r_cx_cli_ok', '--role', 'project-coding',
                                '--complexity-tier', 'L3', '--complexity-source', 'derived_owns',
                                '--complexity-scheme', 'v1', '--owns-count', '4', '--brief-chars', '512'])
            rc_ok_end = main(['record', '--agent', 'a1', '--pool', '', '--adapter', 'generic',
                              '--run-id', 'r_cx_cli_ok', '--role', 'project-coding', '--duration', '2'])
        cli_ok_row = next(r for r in load_runs(limit=None, now=base_now + 20) if r['run_id'] == 'r_cx_cli_ok')
        tests.append(('CLI start/record v1 flags round-trip and survive load_runs merge',
                      rc_ok_start == 0 and rc_ok_end == 0
                      and cli_ok_row.get('complexity_scheme') == 'v1'
                      and cli_ok_row.get('complexity_source') == 'derived_owns'
                      and cli_ok_row.get('owns_count') == 4 and cli_ok_row.get('brief_chars') == 512
                      and cli_ok_row.get('complexity_tier') == 'L3'))

    # Per-turn context telemetry: window mapping, persistence, policy tones and trace backfill.
    windows = {
        272000: ('openai-codex', 'openai-codex/gpt-6-astra', 'gpt-6.1-sol', 'openai-codex/gpt-6.3-astra', 'gpt-5.2-codex'),
        500000: ('grok-4.7', 'x-ai/grok-4.7-fast'), 262144: ('kimi-coding/k3-256k', 'k3-256k'),
        1000000: ('grok-4.20', 'k3', 'kimi-coding/k3.1-pro', 'k3.2-flash', 'kimi-for-coding-highspeed', 'muse-wonder-1.0',
                  'muse-spark-1.3', 'google-ai-ultra/gemini-4-carbon', 'sonnet[1m]', 'claude-opus-5-5-1m',
                  'claude-sonnet-5-5-high', 'opus', 'Sonnet', 'Claude Opus 5.5'),
        200000: ('haiku', 'claude-haiku-4-5', 'claude-sonnet-4-5'),
        None: ('', None, 7, '<synthetic>', 'gpt-6.2-sol', 'grok-4.70', 'k30', 'muse-ember-1.0', 'mystery', 'opusculum')}
    tests.append(('context windows resolve known families and leave unknown models unknown',
                  all(resolve_context_window(name) == size for size, names in windows.items() for name in names)))

    def tone(peak, model, **extra):
        ctx = build_context_summary({'model': model, 'context': dict(
            {'first_turn_tokens': 1, 'peak_turn_tokens': peak, 'last_turn_tokens': peak}, **extra)})
        return ctx['policy_tone'], ctx['policy_state'], ctx['window_pct']
    tests.append(('context policy tones follow window-relative soft/high limits and never invent a percentage',
                  [tone(n, 'haiku') for n in (89999, 90000, 139999, 140000)]
                  == [('ok', 'healthy', 45.0), ('warn', 'soft_high', 45.0), ('warn', 'soft_high', 70.0), ('bad', 'hard_high', 70.0)]
                  and [tone(n, 'k3')[1] for n in (119999, 120000, 220000)] == ['healthy', 'soft_high', 'hard_high']
                  and [tone(n, 'mystery') for n in (120000, 220000)] == [('warn', 'soft_high', None), ('bad', 'hard_high', None)]
                  and tone(10, 'k3', compacted=True, compaction_source='explicit')[:2] == ('bad', 'compacted')))
    tests.append(('requested 1m alias widens a resolved claude id while the resolved model otherwise wins',
                  [build_context_summary({'model': m, 'model_resolved': r, 'context': {'peak_turn_tokens': 5}})['window_tokens']
                   for m, r in (('claude-sonnet-4-5[1m]', 'claude-sonnet-4-5'), ('claude-sonnet-4-5', 'claude-sonnet-4-5'),
                                ('opus', 'claude-opus-5-5'), ('k3', 'gpt-6.1-sol'),
                                ('openai-codex/gpt-6-astra', 'gpt-6-astra'))] == [1000000, 200000, 1000000, 272000, 272000]))

    def ctx_turn(idx, total, **extra):
        return dict(extra, ev='turn', idx=idx, usage={'in_total': total, 'coverage': 'full'})

    with tempfile.TemporaryDirectory() as td, patch.dict(os.environ, {'AGY_BUDGET_DIR': td}):
        ctx_common = dict(agent_id='sol', pool='gpt-pi', adapter='pi', model='openai-codex/gpt-6.1-sol', thinking='',
                          preset='', mode='write', duration_s=5)
        ctx_summary = os.path.join(td, 'summary.json')
        for rid, context in (('r_ctx', {'first_turn_tokens': 90000, 'peak_turn_tokens': 136000, 'last_turn_tokens': 60000,
                                        'growth_tokens': 7, 'compacted': True, 'compaction_source': 'inferred', 'junk': 'x'}),
                             ('r_ctx_empty', {'peak_turn_tokens': None, 'compacted': False}), ('r_ctx_bad', ['bad'])):
            _atomic_write_json(ctx_summary, {'turns': 3, 'context': context})
            record_dispatch(**ctx_common, exit_code=0, run_id=rid, summary_file=ctx_summary, now=base_now - 50)
        raw_ctx = {e['run_id']: e.get('context') for e in _read_events(_ledger_path())}
        ctx_rows = {r['run_id']: r for r in load_runs(limit=None, now=base_now)}
        tests.append(('end events persist only clean context telemetry and load_runs enriches it',
                      raw_ctx == {'r_ctx': {'first_turn_tokens': 90000, 'peak_turn_tokens': 136000, 'last_turn_tokens': 60000,
                                            'growth_tokens': -30000, 'compacted': True, 'compaction_source': 'inferred'},
                                  'r_ctx_empty': None, 'r_ctx_bad': None}
                      and ctx_rows['r_ctx']['context'] == dict(raw_ctx['r_ctx'], window_tokens=272000, window_pct=50.0,
                                                               policy_tone='bad', policy_state='compacted')
                      and 'context' not in ctx_rows['r_ctx_empty'] and 'context' not in ctx_rows['r_ctx_bad']))
        ctx_root = os.path.join(td, 'alt')

        def write_ctx_trace(name, records, root=ctx_root):
            os.makedirs(os.path.join(root, 'runs', name))
            with open(os.path.join(root, 'runs', name, 'trace.jsonl'), 'w') as stream:
                stream.write(''.join(json.dumps(r) + '\n' for r in records) + '{"ev": "turn", "idx": 9, "usa')
        write_ctx_trace('r_t', [ctx_turn(2, 5), ctx_turn(1, 40000, duration_ms=5), ctx_turn(2, 150000), ctx_turn(3, 0),
                                ctx_turn(4, 100000, usage_source='agy_steps')])
        write_ctx_trace('r_scope', [ctx_turn(1, 900000, usage_scope='run'), ctx_turn(2, 900000, synthetic=True)])
        traced = build_context_summary({'run_id': 'r_t', 'adapter': 'pi', 'model': 'k3'}, ctx_root)
        tests.append(('trace backfill orders and dedupes turns, skips torn/zero rows and honors trace_root',
                      traced == {'first_turn_tokens': 40000, 'peak_turn_tokens': 150000, 'last_turn_tokens': 100000,
                                 'growth_tokens': 60000, 'compacted': True, 'compaction_source': 'inferred',
                                 'window_tokens': 1000000, 'window_pct': 15.0, 'policy_tone': 'bad', 'policy_state': 'compacted'}
                      and build_context_summary({'run_id': 'r_t', 'adapter': 'pi'}) is None))
        tests.append(('trace backfill never reads run-level totals as request context',
                      build_context_summary({'run_id': 'r_t', 'adapter': 'agy'}, ctx_root)['peak_turn_tokens'] == 100000
                      and all(build_context_summary({'run_id': rid, 'adapter': adapter}, ctx_root) is None
                              for rid, adapter in (('r_t', 'muse'), ('r_t', 'codex'), ('r_scope', 'claude')))))
        timing = {'turn_start_ts': 1.0, 'turn_end_ts': 2.0}
        for rid, records in (('r_fallback', [ctx_turn(1, 900000)]), ('r_fallback_zero', [ctx_turn(1, 0), ctx_turn(2, 900000)]),
                             ('r_timed', [ctx_turn(1, 60000, **timing)]), ('r_old_multi', [ctx_turn(1, 50000), ctx_turn(2, 60000)]),
                             ('r_synth', [ctx_turn(1, 150000, **timing), ctx_turn(2, 20, synthetic=True, compaction=True)])):
            write_ctx_trace(rid, records)

        def legacy_peak(rid, **row):
            ctx = build_context_summary(dict({'run_id': rid, 'adapter': 'claude'}, **row), ctx_root)
            return ctx and (ctx['peak_turn_tokens'], ctx['last_turn_tokens'], ctx['compacted'])
        cumulative = {'turns': 12, 'usage': {'in_total': 900000}}
        tests.append(('ambiguous legacy result-fallback traces stay unknown instead of reporting run totals as a peak',
                      [legacy_peak('r_fallback'), legacy_peak('r_fallback', turns=1, usage={'in_total': 900000}),
                       legacy_peak('r_fallback', **cumulative), legacy_peak('r_fallback_zero', **cumulative),
                       legacy_peak('r_fallback', adapter='pi', **cumulative),
                       legacy_peak('r_fallback', adapter='pi', turns=1, usage_source='result')] == [None] * 6))
        tests.append(('traces with per-request provenance keep their context and ignore synthetic frames',
                      legacy_peak('r_timed', turns=1, usage={'in_total': 60000}) == (60000, 60000, False)
                      and legacy_peak('r_old_multi', turns=2, usage={'in_total': 110000}) == (60000, 60000, False)
                      and legacy_peak('r_synth') == (150000, 150000, False)
                      and legacy_peak('r_fallback', adapter='pi', turns=1, usage={'in_total': 900000}) == (900000, 900000, False)))
        os.symlink(os.path.join(ctx_root, 'runs', 'r_t'), os.path.join(ctx_root, 'runs', 'r_link'))
        tests.append(('trace backfill rejects traversal, absolute and symlinked trace paths',
                      all(build_context_summary({'run_id': 'x', 'trace_rel': rel}, os.path.join(ctx_root, 'runs')) is None
                          for rel in ('../runs/r_t/trace.jsonl', os.path.join(ctx_root, 'runs/r_t/trace.jsonl'), 'r_link/trace.jsonl'))
                      and build_context_summary({'run_id': 'x', 'trace_rel': 'r_t/trace.jsonl'}, os.path.join(ctx_root, 'runs')) is not None))
        stream_mod = _load_sibling_module('agent-stream.py', 'budget_context_stream')
        parity = [[ctx_turn(i + 1, n, **x) for i, (n, x) in enumerate(turns)] for turns in (
            [(10000, {}), (90000, {}), (62000, {})], [(100000, {}), (69999, {})], [(5, {'compaction': True}), (0, {})],
            [(900000, {'usage_scope': 'run'}), (700, {})])]
        tests.append(('live stream and trace backfill derive identical context',
                      all(_clean_context(stream_mod.summarize_turn_context(t)) == _context_from_turns(t, {'adapter': 'pi'}) for t in parity)))
        for offset, rid, key, session_mode, code, klass in (
                (10, 'r_s1', '/s/a', 'ephemeral', 124, 'timeout_working'), (9, 'r_s2', '/s/b', 'resume', 0, 'ok'),
                (8, 'r_s3', '/s/a', 'resume', 0, 'ok'), (7, 'r_s4', '/s/a', 'resume', 0, 'ok'),
                (6, 'r_s5', '', 'resume', 124, 'timeout_stalled'), (5, 'r_s6', '', 'resume', 0, 'ok')):
            record_start(run_id=rid, session_key=key, session_mode=session_mode, agent='sol', now=base_now - offset)
            record_dispatch(**ctx_common, exit_code=code, exit_class=klass, run_id=rid, session_mode=session_mode, now=base_now - offset + .5)
        with patch('sys.stdout', io.StringIO()):
            policy_rcs = [main(['record-start', '--run-id', rid, '--agent', 'sol', '--session-key', '/s/policy', *flags])
                          for rid, flags in (('r_policy', ['--session-policy', 'sticky_rotated', '--session-rotate-reason', 'max_turns']),
                                             ('r_no_policy', []))]
        record_dispatch(**ctx_common, exit_code=0, run_id='r_policy')
        policy_events = {e['run_id']: e for e in _read_events(_ledger_path()) if e.get('ev') == 'start'}
        policy_row = next(r for r in load_runs(limit=None) if r['run_id'] == 'r_policy')
        tests.append(('record-start persists session policy flags, omits blanks and load_runs keeps them after the end event',
                      policy_rcs == [0, 0] and policy_row['exit_code'] == 0
                      and all((src['session_policy'], src['session_rotate_reason']) == ('sticky_rotated', 'max_turns')
                              for src in (policy_events['r_policy'], policy_row))
                      and not {'session_policy', 'session_rotate_reason'} & set(policy_events['r_no_policy'])))
        peek_dir = os.path.join(td, 'peek-missing')
        peek_absent = peek_active_workflow_id('conv', '/ws', budget_dir=peek_dir)
        opened = resolve_auto_workflow('conv', role='project-coding', workspace='/ws', now=base_now)['workflow_id']
        peeked = [peek_active_workflow_id(conv, ws, now=base_now + age) for conv, ws, age in (
            ('conv', '/ws', 5), ('conv', '/other', 5), ('other', '/ws', 5), ('', '/ws', 5), ('conv', '/ws', WORKFLOW_IDLE_TTL_S + 1))]
        complete_active_workflow('accepted', parent_conv_id='conv', workspace='/ws', now=base_now + 6)
        tests.append(('workflow peek mirrors auto-resolution without creating the budget dir or reviving closed/idle entries',
                      peek_absent == '' and not os.path.exists(peek_dir) and peeked == [opened, '', '', '', '']
                      and peek_active_workflow_id('conv', '/ws', now=base_now + 7) == ''))
        tests.append(('resumed_after_timeout marks only the resume directly after a timeout on the same session',
                      [r['run_id'] for r in load_runs(limit=None, now=base_now) if r['resumed_after_timeout']] == ['r_s3']))

    failed = [name for name, ok in tests if not ok]
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    print(f"Summary: {len(tests) - len(failed)}/{len(tests)} passed")
    return 1 if failed else 0


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Zero-token multi-pool quota telemetry & economic budget evaluator.")
    parser.add_argument("--self-test", action="store_true", help="Run offline unit tests")
    sub = parser.add_subparsers(dest="cmd")

    p_st = sub.add_parser("status", help="Show live/cached multi-pool quota & burn status")
    p_st.add_argument("--refresh", action="store_true", help="Force live refresh across all collectors")
    p_st.add_argument("--cached", action="store_true", help="Pure cache-only read (zero network calls even if stale)")
    p_st.add_argument("--markdown", action="store_true", help="Emit Markdown card for /fleet budget")
    p_st.add_argument("--brief", action="store_true", help="Emit 1-line cache-safe summary for agy")
    p_st.add_argument("--json", action="store_true", help="Emit structured JSON")
    p_st.add_argument("--conv-id", default=None, help="Conversation id for /fleet session-only awareness")

    p_pk = sub.add_parser("pick", help="Rank candidate agents economically while obeying /fleet only")
    p_pk.add_argument("--agents", default="", help="Comma-separated candidate agent ids (default: roster_order)")
    p_pk.add_argument("--refresh", action="store_true")
    p_pk.add_argument("--cached", action="store_true", help="Pure cache-only read (zero network calls even if stale)")
    p_pk.add_argument("--json", action="store_true")
    p_pk.add_argument("--conv-id", default=None)

    p_cv = sub.add_parser("candidates", help="Cache-only universal candidate view + per-conversation recovery notices")
    p_cv.add_argument("--conv-id", default=None, help="Conversation id (focus pool + notice state scope)")
    p_cv.add_argument("--json", action="store_true", help="Emit {ok, view, notices} JSON")
    p_cv.add_argument("--refresh-if-needed", action="store_true",
                      help="Live-refresh only when the cache needs it (AGY_BUDGET_AUTOREFRESH=0 disables)")
    p_cv.add_argument("--cached", action="store_true",
                      help="Pure cache-only read (skips --refresh-if-needed even if stale)")
    p_cv.add_argument("--emit-notices", action="store_true", help="Print COOLDOWN->recovered transition notices (quiet otherwise)")

    p_cl = sub.add_parser("check-loop", help="Check review-loop circuit breaker count over recent ledger window")
    p_cl.add_argument("--session-key", default="")
    p_cl.add_argument("--role", default="")
    p_cl.add_argument("--loop-key", default="")
    p_cl.add_argument("--window-min", type=float, default=60.0)
    p_cl.add_argument("--json", action="store_true")

    p_rec = sub.add_parser("record", help="Append 1 passive JSONL telemetry line for a delegate run")
    p_rec.add_argument("--agent", required=True)
    p_rec.add_argument("--pool", required=True)
    p_rec.add_argument("--adapter", required=True)
    p_rec.add_argument("--model", default="")
    p_rec.add_argument("--thinking", default="")
    p_rec.add_argument("--preset", default="")
    p_rec.add_argument("--mode", default="read-only")
    p_rec.add_argument("--duration", type=float, default=0.0)
    p_rec.add_argument("--exit-code", type=int, default=0)
    p_rec.add_argument("--quota-hit", action="store_true")
    p_rec.add_argument("--cost-usd", type=float, default=None)

    for flag in ('run-id', 'task-id', 'task-id-source', 'role', 'specialty', 'role-source', 'specialty-source', 'session-mode', 'session-id', 'label', 'summary-file', 'trace-rel', 'stream-rel', 'exit-class', 'parent-conv-id', 'orchestrator-model', 'loop-key', 'ack-loop'):
        p_rec.add_argument('--' + flag, default='')

    p_rec.add_argument('--billing-mode', default=None)
    p_start = sub.add_parser('record-start', aliases=['start'], help='Append v2 worker start')
    p_start.add_argument('--billing-mode', default=None)
    p_start.add_argument('--run-id', required=True)
    p_start.add_argument('--pid', type=int, default=os.getpid())
    p_start.add_argument('--check-loop', action='store_true', help='Atomically enforce review-loop circuit breaker under ledger lock')
    p_start.add_argument('--window-min', type=float, default=60.0)
    p_start.add_argument('--started-marker', default='', help='File touched atomically under ledger lock iff start row written')
    p_start.add_argument('--json', action='store_true')
    for flag in ('task-id', 'task-id-source', 'agent', 'pool', 'adapter', 'model', 'thinking', 'preset', 'mode', 'role', 'specialty', 'role-source', 'specialty-source', 'session-mode', 'session-key', 'session-policy', 'session-rotate-reason', 'parent-conv-id', 'orchestrator-model', 'loop-key', 'ack-loop', 'label'):
        p_start.add_argument('--' + flag, default='')
    p_out = sub.add_parser('record-outcome', aliases=['outcome'], help='Append a worker outcome; unrated clears the label')
    p_out.add_argument('--run-id', required=True)
    p_out.add_argument('--label', required=True, choices=OUTCOME_LABELS)
    p_out.add_argument('--task-id', default='')
    p_out.add_argument('--source', choices=('user', 'orchestrator', 'auto_exit'), default='user')
    p_out.add_argument('--note', default='')
    p_out.add_argument('--inspector-run-id', default=None)
    p_out.add_argument('--inspector-agent', default=None)
    p_out.add_argument('--evidence-kind', choices=('artifact_assessment',), default=None)

    for command in (p_start, p_rec):
        command.add_argument('--workflow-id', default=None if command is p_start else '')
        command.add_argument('--workflow-stage', choices=WORKFLOW_STAGES, default='')
        command.add_argument('--workflow-round', type=int, default=None)
        command.add_argument('--depends-on', nargs='*', default=None, metavar='RUN_ID')
        command.add_argument('--retry-of', default='')
        command.add_argument('--complexity-tier', choices=fleet_metrics.COMPLEXITY_TIERS, default='')
        command.add_argument('--orchestrator-thinking', default='')
        command.add_argument('--owns-count', type=int, default=None)
        command.add_argument('--brief-chars', type=int, default=None)
        command.add_argument('--complexity-scheme', default='')
        command.add_argument('--complexity-source', default='')

    p_main_out = sub.add_parser('record-main-outcome', help='Append an isolated user main-session rating')
    p_main_out.add_argument('--conversation-id', '--conv-id', dest='conversation_id', required=True)
    p_main_out.add_argument('--label', choices=MAIN_OUTCOME_LABELS, required=True)
    p_main_out.add_argument('--source', choices=('user',), default='user')
    p_main_out.add_argument('--rated-through-updated-at', type=float, default=None)
    p_main_out.add_argument('--note', default='')

    p_verdict = sub.add_parser('record-workflow-verdict', help='Append a workflow artifact review verdict')
    p_verdict.add_argument('--workflow-id', required=True)
    p_verdict.add_argument('--review-run-id', default='')
    p_verdict.add_argument('--artifact-run-ids', nargs='*', default=None, metavar='RUN_ID')
    p_verdict.add_argument('--round-num', '--round', dest='round_num', type=int, default=1)
    p_verdict.add_argument('--verdict', choices=WORKFLOW_VERDICTS, default='accepted')
    p_verdict.add_argument('--source', choices=WORKFLOW_SOURCES, default='inspector')
    p_verdict.add_argument('--note', default='')

    p_close = sub.add_parser('record-workflow-close', help='Append a workflow closure')
    p_close.add_argument('--workflow-id', required=True)
    p_close.add_argument('--closure', choices=WORKFLOW_CLOSURES, default='accepted')
    p_close.add_argument('--source', choices=WORKFLOW_SOURCES, default='orchestrator')
    p_close.add_argument('--note', default='')

    p_auto = sub.add_parser('resolve-auto-workflow', help='Resolve or mint active per-conversation workflow attribution')
    p_auto.add_argument('--parent-conv-id', default='')
    p_auto.add_argument('--role', default='')
    p_auto.add_argument('--specialty', default='')
    p_auto.add_argument('--workspace', default='')
    p_auto.add_argument('--orchestrator-model', default='')
    p_auto.add_argument('--orchestrator-thinking', default='')
    p_auto.add_argument('--workflow-id', default='')
    p_auto.add_argument('--workflow-stage', choices=WORKFLOW_STAGES, default='')
    p_auto.add_argument('--workflow-round', type=int, default=None)
    p_auto.add_argument('--complexity-tier', choices=fleet_metrics.COMPLEXITY_TIERS, default='')
    p_auto.add_argument('--owns-count', type=int, default=None)
    p_auto.add_argument('--retry-of', default='')
    auto_output = p_auto.add_mutually_exclusive_group()
    auto_output.add_argument('--shell', action='store_true', help='Emit shlex-quoted AUTO_* shell exports')
    auto_output.add_argument('--tsv', action='store_true', help='Emit six single-line tab-separated workflow fields')
    auto_output.add_argument('--tsv-v2', action='store_true', help='Emit eight single-line tab-separated workflow fields')

    p_done = sub.add_parser('workflow-done', help='Record verdict and optional closure for an active workflow')
    p_done.add_argument('--verdict', '--action', dest='verdict', choices=WORKFLOW_VERDICTS + ('abandoned', ''), default='accepted')
    p_done.add_argument('--closure', choices=WORKFLOW_CLOSURES, default='')
    p_done.add_argument('--workflow-id', default=None)
    p_done.add_argument('--parent-conv-id', default='')
    p_done.add_argument('--workspace', default=None)
    p_done.add_argument('--cwd', default='')
    p_done.add_argument('--round-num', '--round', dest='round_num', type=int, default=None)
    p_done.add_argument('--review-run-id', default='')
    p_done.add_argument('--artifact-run-ids', nargs='*', default=None, metavar='RUN_ID')
    p_done.add_argument('--source', choices=WORKFLOW_SOURCES, default='orchestrator')
    p_done.add_argument('--note', default='')

    p_wstatus = sub.add_parser('workflow-status', help='Show current open active workflow for a conversation')
    p_wstatus.add_argument('--parent-conv-id', default='')
    p_wstatus.add_argument('--workspace', default=None)
    p_wstatus.add_argument('--workflow-id', default=None)
    p_wstatus.add_argument('--cwd', default='')

    p_set = sub.add_parser("set", help="Set or clear manual pool quota/cooldown override")
    p_set.add_argument("pool")
    p_set.add_argument("--weekly-rem", type=float, default=None)
    p_set.add_argument("--5h-rem", dest="h5_rem", type=float, default=None)
    p_set.add_argument("--reset-hours", type=float, default=None)
    p_set.add_argument("--cooldown-min", type=float, default=None)
    reset_action = p_set.add_mutually_exclusive_group()
    reset_action.add_argument("--clear", action="store_true")
    reset_action.add_argument("--extra-reset-hours", type=float, default=None)
    reset_action.add_argument("--clear-extra-reset", action="store_true")
    p_set.add_argument("--extra-reset-note", default="")

    args = parser.parse_args(argv)
    if args.self_test:
        return run_self_tests()
    if not args.cmd:
        args = parser.parse_args(["status"])

    if args.cmd == "check-loop":
        try:
            res = check_review_loop(
                session_key=args.session_key,
                role=args.role,
                loop_key=args.loop_key,
                window_sec=float(args.window_min) * 60.0,
            )
        except (OSError, ValueError) as exc:
            print(f"agent-budget: check-loop error: {exc}", file=sys.stderr)
            return 2
        if args.json:
            print(json.dumps(res, ensure_ascii=False))
        else:
            print(f"[check-loop] status={res['status']} count={res['count']} window={res['window_min']}m")
        return 0

    if args.cmd in ('record-start', 'start'):
        try:
            res = record_start(allow_auto_grade=(_delegate_depth() == 0),
                               **{k: v for k, v in vars(args).items() if k not in ('cmd', 'self_test', 'json')})
        except (OSError, ValueError) as exc:
            print(f"agent-budget: record-start error: {exc}", file=sys.stderr)
            return 2
        payload = {
            "ok": bool(res.get("ok", True)),
            "status": str(res.get("status") or "ok"),
            "count": int(res.get("count") or 0),
            "window_min": int(res.get("window_min") if res.get("window_min") is not None else round(float(args.window_min))),
        }
        if not payload["ok"]:
            if args.json:
                print(json.dumps(payload, ensure_ascii=False))
            else:
                print(
                    f"agent-budget: LOOP_BREAKER blocked (status={payload['status']} count={payload['count']} window={payload['window_min']}m)",
                    file=sys.stderr,
                )
            return 4
        print(json.dumps(payload, ensure_ascii=False))
        return 0
    if args.cmd in ('record-outcome', 'outcome'):
        try:
            if args.source in ('user', 'orchestrator') and _delegate_depth() >= 1:
                raise ValueError('Child workers cannot record trusted outcomes (AGENT_DELEGATE_DEPTH >= 1)')
            rec = record_outcome(args.run_id, args.label, task_id=args.task_id,
                                 source=args.source.replace('_', '-'), note=args.note,
                                 inspector_run_id=args.inspector_run_id, inspector_agent=args.inspector_agent,
                                 evidence_kind=args.evidence_kind)
        except ValueError as exc:
            parser.error(str(exc))
        is_review = False
        wf_id = ''
        wf_round = None
        for run in _read_events(_ledger_path()):
            if run.get('run_id') == args.run_id:
                is_review = is_review or run.get('workflow_stage') == 'review' or run.get('role') == 'review'
                if valid_workflow_id(run.get('workflow_id')):
                    wf_id = run['workflow_id']
                    round_num = run.get('workflow_round')
                    if type(round_num) is int and round_num > 0:
                        wf_round = round_num
        if is_review:
            print(f'agent-budget: note: {args.run_id} is a review run; aw rate does not record a workflow verdict.',
                  file=sys.stderr)
            if wf_id:
                review_args = f' --review-run {args.run_id}'
                if wf_round is not None:
                    review_args += f' --round {wf_round}'
                print(f'  aw workflow done changes_required --workflow {wf_id}{review_args}', file=sys.stderr)
                print(f'  aw workflow done accepted --workflow {wf_id}{review_args}', file=sys.stderr)
        print(json.dumps(rec))
        return 0
    if args.cmd in ('record-main-outcome', 'record-workflow-verdict', 'record-workflow-close'):
        recorder = {'record-main-outcome': record_main_outcome,
                    'record-workflow-verdict': record_workflow_verdict,
                    'record-workflow-close': record_workflow_close}[args.cmd]
        try:
            rec = recorder(**{key: value for key, value in vars(args).items() if key not in ('cmd', 'self_test')})
        except (OSError, ValueError) as exc:
            print(f'agent-budget: {args.cmd} error: {exc}', file=sys.stderr)
            return 2
        print(json.dumps(rec, ensure_ascii=False, allow_nan=False))
        return 0

    if args.cmd == 'resolve-auto-workflow':
        try:
            res = resolve_auto_workflow(
                args.parent_conv_id, role=args.role, specialty=args.specialty, workspace=args.workspace,
                orchestrator_model=args.orchestrator_model, orchestrator_thinking=args.orchestrator_thinking,
                explicit_workflow_id=args.workflow_id, explicit_stage=args.workflow_stage,
                explicit_round=args.workflow_round, explicit_tier=args.complexity_tier,
                owns_count=args.owns_count, retry_of=args.retry_of)
        except (OSError, ValueError) as exc:
            print(f'agent-budget: resolve-auto-workflow error: {exc}', file=sys.stderr)
            return 2
        if args.shell or args.tsv or args.tsv_v2:
            # Strip controls (including Unicode line separators) before either transport;
            # shlex quoting alone permits literal newlines inside a shell export.
            fields = [(var, ''.join(ch for ch in str(val) if ch.isprintable())) for var, val in (
                ('AUTO_WORKFLOW_ID', res['workflow_id']),
                ('AUTO_WORKFLOW_STAGE', res['workflow_stage']),
                ('AUTO_WORKFLOW_ROUND', '' if res['workflow_round'] is None else str(res['workflow_round'])),
                ('AUTO_COMPLEXITY_TIER', res['complexity_tier']),
                ('AUTO_ORCHESTRATOR_MODEL', res['orchestrator_model']),
                ('AUTO_ORCHESTRATOR_THINKING', res['orchestrator_thinking']),
            )]
            if args.tsv:
                print('\t'.join(val for _, val in fields))
            elif args.tsv_v2:
                extra = [res.get('complexity_source') or '', res.get('complexity_scheme') or '']
                extra = [''.join(ch for ch in str(val) if ch.isprintable()) for val in extra]
                print('\t'.join([val for _, val in fields] + extra))
            else:
                for var, val in fields:
                    print(f'export {var}={shlex.quote(val)}')
        else:
            print(json.dumps(res, ensure_ascii=False, allow_nan=False))
        return 0

    if args.cmd in ('workflow-done', 'workflow-status'):
        try:
            for name in ('workspace', 'workflow_id'):
                if getattr(args, name) == '':
                    raise ValueError(f"empty value for --{name.replace('_', '-')}")
        except ValueError as exc:
            print(f'agent-budget: {args.cmd} error: {exc}', file=sys.stderr)
            return 2

    if args.cmd == 'workflow-done':
        try:
            res = complete_active_workflow(
                verdict=args.verdict, closure=args.closure, workflow_id=args.workflow_id,
                parent_conv_id=args.parent_conv_id, workspace=args.workspace, cwd=args.cwd,
                round_num=args.round_num, review_run_id=args.review_run_id,
                artifact_run_ids=args.artifact_run_ids, source=args.source, note=args.note)
        except (OSError, ValueError) as exc:
            print(f'agent-budget: workflow-done error: {exc}', file=sys.stderr)
            return 2
        print(json.dumps(res, ensure_ascii=False, allow_nan=False))
        return 0

    if args.cmd == 'workflow-status':
        try:
            entry = get_active_workflow(args.parent_conv_id, workspace=args.workspace,
                                        workflow_id=args.workflow_id, cwd=args.cwd)
        except (OSError, ValueError) as exc:
            print(f'agent-budget: workflow-status error: {exc}', file=sys.stderr)
            return 2
        print(json.dumps(entry, ensure_ascii=False, allow_nan=False))
        return 0

    if args.cmd == "record":
        try:
            record_dispatch(
                agent_id=args.agent, pool=args.pool, adapter=args.adapter, model=args.model,
                thinking=args.thinking, preset=args.preset, mode=args.mode,
                duration_s=args.duration, exit_code=args.exit_code, quota_hit=args.quota_hit,
                cost_usd=args.cost_usd, run_id=args.run_id, task_id=args.task_id, task_id_source=args.task_id_source,
                role=args.role, session_mode=args.session_mode, specialty=args.specialty,
                role_source=args.role_source, specialty_source=args.specialty_source,
                session_id=args.session_id, label=args.label, summary_file=args.summary_file,
                trace_rel=args.trace_rel, stream_rel=args.stream_rel, billing_mode=args.billing_mode,
                exit_class=args.exit_class, parent_conv_id=args.parent_conv_id,
                orchestrator_model=args.orchestrator_model, orchestrator_thinking=args.orchestrator_thinking,
                workflow_id=args.workflow_id, workflow_stage=args.workflow_stage, workflow_round=args.workflow_round,
                depends_on=args.depends_on, retry_of=args.retry_of, complexity_tier=args.complexity_tier,
                loop_key=args.loop_key, ack_loop=args.ack_loop,
                owns_count=args.owns_count, brief_chars=args.brief_chars,
                complexity_scheme=args.complexity_scheme, complexity_source=args.complexity_source,
            )
            return 0
        except (OSError, ValueError) as exc:
            print(f'agent-budget: record error: {exc}', file=sys.stderr)
            return 2

    if args.cmd == "set":
        try:
            if args.extra_reset_note and args.extra_reset_hours is None:
                raise ValueError("--extra-reset-note requires --extra-reset-hours")
            cur = time.time()
            with _overrides_lock():
                if args.extra_reset_hours is not None:
                    res = set_extra_reset(args.pool, cur + args.extra_reset_hours * 3600.0,
                                          note=args.extra_reset_note, now=cur)
                elif args.clear_extra_reset:
                    res = clear_extra_reset(args.pool, now=cur)
                if (args.extra_reset_hours is None and not args.clear_extra_reset) or any(
                    v is not None for v in (args.weekly_rem, args.h5_rem, args.reset_hours, args.cooldown_min)
                ):
                    res = set_override(
                        args.pool,
                        weekly_rem=args.weekly_rem,
                        h5_rem=args.h5_rem,
                        reset_hours=args.reset_hours,
                        cooldown_min=args.cooldown_min,
                        clear=args.clear,
                        now=cur,
                    )
        except (OSError, ValueError) as exc:
            print(f"agent-budget: set error: {exc}", file=sys.stderr)
            return 2
        print(f"Override updated for '{args.pool}': {json.dumps(res) if res else 'cleared'}")
        return 0

    conv_id = getattr(args, "conv_id", None) or os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
    reg_data, gate_pool = _load_agents_and_gate(conv_id=conv_id)

    if args.cmd == "candidates":
        cur = time.time()
        raw_ov = _load_raw_overrides()
        snap_c = _load_json_safe(_snapshot_path(), None)
        autorefresh = os.environ.get("AGY_BUDGET_AUTOREFRESH", "1").strip() != "0"
        if (not args.cached and args.refresh_if_needed and autorefresh
                and snapshot_needs_refresh(snap_c, raw_overrides=raw_ov, now=cur)[0]):
            try:
                snap_c = get_snapshot(now=cur)
            except Exception:
                pass  # stay cache-only on refresh failure
            raw_ov = _load_raw_overrides()
        if not isinstance(snap_c, dict):
            snap_c = {"collected_at": 0.0, "pools": {}}
        view = candidate_view(snap_c, load_overrides(now=cur), reg_data, gate_pool,
                              raw_overrides=raw_ov, now=cur)
        notices: List[str] = []
        if args.emit_notices:
            try:
                notices = check_candidate_transitions(view, conversation_id=str(conv_id or ""), now=cur)
            except Exception:
                notices = []
        if args.json:
            print(json.dumps(_sanitize_telemetry({"ok": True, "view": view, "notices": notices}),
                             ensure_ascii=False, allow_nan=False))
        elif args.emit_notices:
            for line in notices:
                print(line)
        else:
            parts = [f"expiring:{','.join(view['expiring_pools']) or '-'}",
                     f"cooled:{','.join(view['cooled_pools']) or '-'}",
                     f"eligible:{','.join(view['eligible_workers'][:6]) or '-'}"]
            if view["refresh_pending_pools"]:
                parts.append("↻pending:" + ",".join(view["refresh_pending_pools"]))
            if view["stale"]:
                parts.append(f"stale:{view['stale_reason']}")
            print("[candidates] " + " · ".join(parts))
        return 0

    if getattr(args, "cached", False):
        snap_raw = _load_json_safe(_snapshot_path(), None)
        snap = snap_raw if isinstance(snap_raw, dict) else {"collected_at": 0.0, "pools": {}}
    else:
        snap = get_snapshot(refresh=bool(getattr(args, "refresh", False)))
    ovs = load_overrides()
    ev = evaluate_all(snap, overrides=ovs, reg_data=reg_data, gate_pool=gate_pool,
                      raw_overrides=_load_raw_overrides(), reservations=load_reservations())

    if args.cmd == "status":
        if args.json:
            out = {
                "collected_at": ev["collected_at"],
                "age_sec": round(ev["age_sec"], 1),
                "stale": ev["stale"],
                "hub_conserve": ev["hub_conserve"],
                "pools": ev["pools"],
                "brief": render_budget_brief(ev),
            }
            print(json.dumps(out, indent=2, ensure_ascii=False))
        elif args.brief:
            print(render_budget_brief(ev))
        else:
            print(render_budget_card(ev, markdown=args.markdown))
        return 0

    if args.cmd == "pick":
        cands = [x for x in args.agents.split(",") if x.strip()] if args.agents else None
        ranked = rank_agents(ev, cands)
        if args.json:
            print(json.dumps({"hub_conserve": ev["hub_conserve"], "ranked": ranked}, indent=2, ensure_ascii=False))
        elif not ranked:
            print("No eligible agents available (all candidates are in COOLDOWN or excluded by /fleet only).")
            return 2
        else:
            top = ranked[0]
            rem_s = f"{top['weekly_rem_pct']:.0f}%" if isinstance(top["weekly_rem_pct"], (int, float)) else "?"
            rst_s = fmt_duration_compact(top["weekly_hours_left"] * 3600) if isinstance(top["weekly_hours_left"], (int, float)) else "?"
            hub_note = " [hub conserve: prefer lower rework]" if ev["hub_conserve"] else ""
            print(f"[budget pick] {top['agent_id']} (pool={top['pool']}, {top['state']}, wk={rem_s} ↻{rst_s}, wt={top['burn_weight']}){hub_note}")
            if len(ranked) > 1:
                alts = ", ".join(f"{r['agent_id']}({r['state']}:{r['score']})" for r in ranked[1:5])
                print(f"  runners-up: {alts}")
        return 0

    return 0


if __name__ == "__main__":
    sys.exit(main())
