#!/usr/bin/env python3
"""Lightweight Phase B2 runtime controller for agy-fleet (`aw run` / `aw inspect`).

Responsibilities:
- Pure ledger-derived 24h degraded auto-exclusion (no mutable circuit-breaker state file).
- `aw run`: live plan -> argv delegate execution -> owned-path artifact patch -> shadow log -> `INSPECT:` cue.
- `aw inspect <executor_run_id>`: ledger-authorized cross-family review -> drift warning (not hard reject)
  -> strict blocking/major verdict parsing -> in-process `source='inspector'` outcome recording.
"""

import argparse
import copy
import hashlib
import importlib.util
import json
import os
import re
import secrets
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)
import fleet_compat

fcntl = fleet_compat.fcntl
IS_WINDOWS = fleet_compat.IS_WINDOWS

DELEGATE_SH = os.path.join(SCRIPT_DIR, "agent-delegate.sh")
DEGRADED_WINDOW_SEC = 86400.0
INSPECT_MAX_AGE_SEC = 86400.0
MAX_PATCH_PROMPT_CHARS = 24000
SHADOW_LOG_NAME = "shadow-plan.jsonl"
BAD_LABELS = frozenset({"fail", "rework", "takeover"})
_FENCE_JSON_RE = re.compile(r"```(?:json)?\s*([\s\S]*?)```", re.IGNORECASE)


def _cli_name() -> str:
    name = os.environ.get("AGY_FLEET_CLI_NAME") or "aw"
    return name if re.fullmatch(r"[A-Za-z0-9._-]+", name) else "aw"


def _load_sibling(filename: str, mod_name: str):
    path = os.path.join(SCRIPT_DIR, filename)
    spec = importlib.util.spec_from_file_location(mod_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load sibling module: {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


fleet_metrics = _load_sibling('fleet_metrics.py', 'runtime_fleet_metrics')
HARD_FAIL_CLASSES = fleet_metrics.HARD_FAILURES | frozenset({'nonzero'})


def format_explicit_pin_notice(
    agent_id: str, canonical_pool_id: str, guard_state: str, pool_lambda: float, *,
    turn: int = 1, json_mode: bool = False, quiet: bool = False,
    fleet_only: bool = False, is_resume: bool = False,
) -> Optional[str]:
    """Format an accepted explicit pin's facts; callers emit it after admission, before execution."""
    if (turn != 1 or json_mode or quiet or fleet_only or is_resume
            or guard_state not in ("CONSERVE", "BURST_GUARDED")):
        return None
    return (f"[fleet] pinned={agent_id} pool={canonical_pool_id} "
            f"state={guard_state} lambda={pool_lambda:.4f}. Running as pinned.")


def cmd_pin_notice(args: argparse.Namespace) -> int:
    if args.state in ("COOLDOWN", "REJECTED", "DENIED", "UNAVAILABLE"):
        print(f"agent-runtime: admission denied for pinned={args.agent} pool={args.pool} "
              f"state={args.state}", file=sys.stderr)
        return 3
    notice = format_explicit_pin_notice(
        args.agent, args.pool, args.state, args.pool_lambda, turn=args.turn,
        json_mode=args.json, quiet=args.quiet, fleet_only=args.fleet_only, is_resume=args.is_resume)
    if notice is not None:
        print(notice, file=sys.stderr)
    return 0


def normalize_role(role: Optional[str]) -> str:
    return fleet_metrics.normalize_role(role)[0]


def _private_dir(path: str) -> None:
    os.makedirs(path, mode=0o700, exist_ok=True)
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass


def _safe_atomic_write_text(path: str, content: str) -> None:
    parent = os.path.dirname(os.path.realpath(path))
    _private_dir(parent)
    if os.path.islink(path):
        raise ValueError(f"refusing symlink target: {path}")
    fd, tmp = tempfile.mkstemp(prefix=".rt.", suffix=".tmp", dir=parent)
    try:
        if not IS_WINDOWS:
            os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            try:
                os.unlink(tmp)
            except OSError:
                pass


def _safe_append_jsonl(path: str, record: Dict[str, Any]) -> None:
    parent = os.path.dirname(os.path.realpath(path))
    _private_dir(parent)
    if os.path.islink(path):
        raise ValueError(f"refusing symlink target: {path}")
    line = json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n"
    flags = os.O_CREAT | os.O_APPEND | os.O_WRONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    try:
        if not IS_WINDOWS:
            os.fchmod(fd, 0o600)
        os.write(fd, line.encode("utf-8"))
    finally:
        os.close(fd)


def _sha256_file(path: str) -> Optional[str]:
    if not os.path.isfile(path) or os.path.islink(path):
        return None
    h = hashlib.sha256()
    try:
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(65536), b""):
                h.update(chunk)
        return h.hexdigest()
    except OSError:
        return None


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", errors="replace")).hexdigest()


# ---------------------------------------------------------------------------
# 1. Pure Ledger-Derived 24h Degraded Auto-Exclusion
# ---------------------------------------------------------------------------

def _runtime_health_rows(runs, agent_id, role, model_identity="", reg_mod=None):
    canon_role = normalize_role(role)
    norm_id = reg_mod.normalize_model_identity if reg_mod and hasattr(reg_mod, "normalize_model_identity") else (
        lambda m, a="": str(m or "").strip().lower()
    )
    target_mid = norm_id(model_identity, "") if model_identity else ""
    scoped = []
    for row in runs:
        if fleet_metrics.is_observation_only(row) or row.get("agent_id") != agent_id:
            continue
        if normalize_role(row.get("role")) != canon_role:
            continue
        if target_mid:
            row_mid = norm_id(row.get("model") or "", row.get("adapter") or "")
            if row_mid and row_mid != target_mid:
                continue
        scoped.append(row)
    return scoped


def has_active_recovery_probe(rows) -> bool:
    """Return whether a matching active run already occupies the half-open probe.

    Rows must be scoped to the same agent/role/model. Any active matching run is
    a probe in HALF_OPEN; delegate ledger rows need no special marker.
    """
    return any((row.get("status") == "running" or row.get("ev") == "start"
                or fleet_metrics.classify_exit_kind(row) == "running")
               and row.get("exit_class") != "lost" and row.get("status") != "lost" for row in rows)


def evaluate_runtime_health(
    runs: List[Dict[str, Any]],
    outcomes: Dict[str, Dict[str, Any]],
    agent_id: str,
    role: str,
    model_identity: str = "",
    *,
    now: Optional[float] = None,
    reg_mod=None,
) -> Dict[str, Any]:
    """Evaluate shared health plus the runtime's single half-open probe guard."""
    scoped = _runtime_health_rows(runs, agent_id, role, model_identity, reg_mod)
    health = fleet_metrics.evaluate_agent_health(
        scoped, outcomes, now=now, window_sec=DEGRADED_WINDOW_SEC,
        trusted_only_quality=True)
    active_probe = health["health_state"] == "half_open" and has_active_recovery_probe(scoped)
    health["recovery_probe_active"] = active_probe
    health["recovery_probe_eligible"] = bool(health["recovery_probe_eligible"] and not active_probe)
    return health


def is_auto_degraded(
    runs: List[Dict[str, Any]],
    outcomes: Dict[str, Dict[str, Any]],
    agent_id: str,
    role: str,
    model_identity: str = "",
    *,
    now: Optional[float] = None,
    reg_mod=None,
) -> Tuple[bool, float]:
    """Backward-compatible tuple view of the shared execution/quality reducer."""
    health = evaluate_runtime_health(
        runs, outcomes, agent_id, role, model_identity, now=now, reg_mod=reg_mod)
    return health["degraded"], health["cooldown_hours_left"]


# ---------------------------------------------------------------------------
# 2. Owned-Path Artifact Snapshot & Drift Check (Warn-Only)
# ---------------------------------------------------------------------------

def _git_out(repo: str, args: List[str]) -> Optional[str]:
    try:
        res = subprocess.run(["git", "-C", repo] + args, capture_output=True, text=True, timeout=10)
        return res.stdout if res.returncode == 0 else None
    except Exception:
        return None


def capture_artifact(
    workspace: str,
    owned_paths: List[str],
    run_id: str,
    budget_mod,
    *,
    meta_extra: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Capture owned-path Git diff/HEAD or file hashes after executor finishes."""
    ws = os.path.realpath(os.path.expanduser(workspace))
    rel_owned = []
    for p in owned_paths or []:
        s = str(p).strip()
        if not s:
            continue
        ap = os.path.realpath(os.path.join(ws, s)) if not os.path.isabs(s) else os.path.realpath(s)
        try:
            rel = os.path.relpath(ap, ws)
        except ValueError:
            rel = s
        if not (rel == ".." or rel.startswith("../") or rel.startswith("..\\")):
            rel_owned.append(rel)

    git_root = _git_out(ws, ["rev-parse", "--show-toplevel"])
    git_root = os.path.realpath(git_root.strip()) if git_root and git_root.strip() else None
    head_sha = (_git_out(git_root, ["rev-parse", "HEAD"]) or "").strip() if git_root else None
    patch_text = ""
    file_hashes: Dict[str, Optional[str]] = {}

    if git_root:
        diff_args = ["diff", "HEAD", "--"] + rel_owned if rel_owned else ["diff", "HEAD"]
        diff_out = _git_out(git_root, diff_args)
        if diff_out is None:
            # Repo with no commits yet: fall back to unstaged + staged diff.
            diff_args = ["diff", "--"] + rel_owned if rel_owned else ["diff"]
            diff_out = _git_out(git_root, diff_args) or ""
        patch_text = diff_out
        ls_args = ["ls-files", "--others", "--exclude-standard", "--"] + rel_owned if rel_owned else ["ls-files", "--others", "--exclude-standard"]
        untracked = [ln.strip() for ln in (_git_out(git_root, ls_args) or "").splitlines() if ln.strip()]
        for u in untracked[:100]:
            file_hashes[u] = _sha256_file(os.path.join(git_root, u))
    for rel in rel_owned:
        full = os.path.join(ws, rel)
        if os.path.isfile(full):
            file_hashes[rel] = _sha256_file(full)

    patch_path = budget_mod._run_artifact(run_id, "artifact.patch")
    meta_path = budget_mod._run_artifact(run_id, "artifact.json")
    _safe_atomic_write_text(patch_path, patch_text)
    meta = {
        "version": 1,
        "run_id": run_id,
        "workspace": ws,
        "git_root": git_root,
        "head_sha": head_sha or None,
        "owned_paths": rel_owned,
        "patch_sha256": _sha256_text(patch_text),
        "patch_bytes": len(patch_text.encode("utf-8", errors="replace")),
        "file_hashes": file_hashes,
        "captured_at": time.time(),
    }
    if isinstance(meta_extra, dict):
        meta.update(meta_extra)
    _safe_atomic_write_text(meta_path, json.dumps(meta, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return meta


def check_artifact_drift(artifact_meta: Dict[str, Any]) -> Tuple[bool, str]:
    """Compare current workspace state against snapshot; returns (drifted, detail)."""
    if not isinstance(artifact_meta, dict):
        return (False, "")
    ws = artifact_meta.get("workspace") or ""
    git_root = artifact_meta.get("git_root")
    owned = artifact_meta.get("owned_paths") or []
    reasons: List[str] = []

    if git_root and os.path.isdir(git_root):
        cur_head = (_git_out(git_root, ["rev-parse", "HEAD"]) or "").strip() or None
        if artifact_meta.get("head_sha") and cur_head != artifact_meta.get("head_sha"):
            reasons.append(f"HEAD moved ({str(artifact_meta['head_sha'])[:8]} -> {str(cur_head)[:8]})")
        diff_args = ["diff", "HEAD", "--"] + owned if owned else ["diff", "HEAD"]
        cur_diff = _git_out(git_root, diff_args)
        if cur_diff is not None and _sha256_text(cur_diff) != artifact_meta.get("patch_sha256"):
            reasons.append("diff changed since executor finished")

    base_dir = git_root or ws
    for rel, old_hash in (artifact_meta.get("file_hashes") or {}).items():
        if not base_dir:
            continue
        cur_hash = _sha256_file(os.path.join(base_dir, rel))
        if cur_hash != old_hash:
            reasons.append(f"file drifted: {rel}")
            break

    return (bool(reasons), "; ".join(reasons))


# ---------------------------------------------------------------------------
# 3. Shadow Plan-vs-Actual Logger & Inspector Verdict Parser
# ---------------------------------------------------------------------------

def append_shadow_log(budget_mod, record: Dict[str, Any]) -> str:
    path = os.path.join(budget_mod._budget_dir(), SHADOW_LOG_NAME)
    payload = dict(record)
    payload.setdefault("ts", time.time())
    _safe_append_jsonl(path, payload)
    return path


def parse_inspector_verdict(text: str) -> Dict[str, Any]:
    """Parse strict final inspector JSON verdict.

    - Takes the LAST fenced JSON block (or trailing JSON object).
    - Malformed/missing JSON -> 'unrated' (never 'clean').
    - Only blocking/major findings WITH a non-empty location trigger 'rework';
      minor-only rework claims downgrade cleanly to 'clean'.
    """
    raw = str(text or "").strip()
    candidate_strs = [m.group(1).strip() for m in _FENCE_JSON_RE.finditer(raw)]
    if not candidate_strs:
        # Fallback: try trailing JSON object on last brace pair.
        end = raw.rfind("}")
        if end >= 0:
            start = raw.rfind("{", 0, end)
            while start >= 0:
                try:
                    obj = json.loads(raw[start:end + 1])
                    if isinstance(obj, dict) and "verdict" in obj:
                        candidate_strs.append(raw[start:end + 1])
                        break
                except Exception:
                    pass
                start = raw.rfind("{", 0, start)

    parsed: Optional[Dict[str, Any]] = None
    for blob in reversed(candidate_strs):
        try:
            obj = json.loads(blob)
            if isinstance(obj, dict) and isinstance(obj.get("verdict"), str):
                parsed = obj
                break
        except Exception:
            continue

    if parsed is None:
        return {"verdict": "unrated", "raw_verdict": None, "findings": [], "blocking_count": 0, "reason": "malformed_or_missing_json"}

    raw_verdict = parsed["verdict"].strip().lower()
    if raw_verdict not in ("clean", "rework", "takeover"):
        return {"verdict": "unrated", "raw_verdict": raw_verdict, "findings": [], "blocking_count": 0, "reason": "unknown_verdict"}

    findings_in = parsed.get("findings")
    findings: List[Dict[str, str]] = []
    blocking_count = 0
    if isinstance(findings_in, list):
        for item in findings_in:
            if isinstance(item, dict):
                sev = str(item.get("severity") or "minor").strip().lower()
                loc = str(item.get("location") or item.get("file") or "").strip()
                summ = str(item.get("summary") or item.get("message") or "").strip()
                findings.append({"severity": sev, "location": loc, "summary": summ})
                if sev in ("blocking", "major", "critical") and loc:
                    blocking_count += 1
            elif isinstance(item, str) and item.strip():
                findings.append({"severity": "minor", "location": "", "summary": item.strip()})

    effective = raw_verdict
    reason = "ok"
    if raw_verdict == "rework" and blocking_count == 0:
        effective = "clean"
        reason = "downgraded_minor_only"

    return {
        "verdict": effective,
        "raw_verdict": raw_verdict,
        "findings": findings,
        "blocking_count": blocking_count,
        "reason": reason,
    }


# ---------------------------------------------------------------------------
# 4. `aw run` & `aw inspect` Commands
# ---------------------------------------------------------------------------

def _read_session_pin(state_dir: Optional[str]) -> Optional[Dict[str, Any]]:
    if not state_dir:
        return None
    meta_path = os.path.join(os.path.realpath(os.path.expanduser(state_dir)), "meta.json")
    if not os.path.isfile(meta_path):
        return None
    try:
        with open(meta_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return None
        if isinstance(data.get("thinking"), str):
            data["thinking"] = data["thinking"].strip()
        return data
    except Exception:
        return None


STICKY_ELIGIBLE_ROLES = frozenset({"project-coding", "fast-task", "scout"})


def _git_head_branch(workspace: str) -> Optional[str]:
    out = _git_out(workspace, ["rev-parse", "--abbrev-ref", "HEAD"])
    br = (out or "").strip()
    return br if br and br != "HEAD" else None


def _derive_module_key(role: str, effective_specialty: Optional[str],
                       owns: Optional[List[str]], explicit_module: Optional[str]) -> str:
    if explicit_module:
        slug = re.sub(r"[^a-z0-9._-]+", "-", str(explicit_module).strip().lower()).strip("-._")[:64]
        return f"mod:{slug or 'default'}"
    if owns:
        prefixes = set()
        for raw in owns:
            s = str(raw or "").strip().replace("\\", "/")
            while s.startswith("./"):
                s = s[2:]
            s = re.sub(r"/+", "/", s)
            parts = [p for p in s.split("/") if p and p != "."]
            if parts and parts[0] != "..":
                prefixes.add(parts[0])
        if prefixes:
            key = "+".join(sorted(prefixes))
            if len(key) > 48:
                key = key[:35] + "-" + hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]
            return f"owns:{key}"
    if effective_specialty:
        return f"spec:{effective_specialty}"
    return f"role:{role}"


def _adapter_supports_sticky(adapter: str, reg_mod) -> bool:
    adapter = str(adapter or "").strip()
    caps = None
    cap_fn = getattr(reg_mod, "adapter_capabilities", None)
    if callable(cap_fn):
        try:
            caps = cap_fn(adapter)
        except Exception:
            caps = None
    if not isinstance(caps, dict):
        all_caps = getattr(reg_mod, "ADAPTER_CAPABILITIES", None) or getattr(reg_mod, "ADAPTER_CAPS", None) or {}
        caps = all_caps.get(adapter)
    if isinstance(caps, dict):
        if "stateful_ok" in caps:
            return bool(caps["stateful_ok"])
        if "stateful_resume" in caps:
            return bool(caps["stateful_resume"])
    return adapter in ("pi", "omp", "claude", "muse", "agy")


def _sticky_adapter_stateful(reg_mod, routes: Dict[str, Any], agents: Dict[str, Any], agent_id: str) -> bool:
    acfg = agents.get(agent_id) or {}
    adapter = acfg.get("adapter") or (routes.get(acfg.get("route")) or {}).get("adapter") or agent_id
    return _adapter_supports_sticky(adapter, reg_mod)


def _sticky_env_int(name: str, default: int) -> int:
    try:
        val = int(str(os.environ.get(name) or "").strip())
        return val if val > 0 else default
    except (TypeError, ValueError):
        return default


def _num_nonneg(val: Any) -> float:
    return float(val) if isinstance(val, (int, float)) and not isinstance(val, bool) and val >= 0 else 0.0


def _explicit_context_tokens(d: Any) -> float:
    if not isinstance(d, dict):
        return 0.0
    for key in ("last_turn_context_tokens", "final_context_tokens", "context_tokens", "tokens_in"):
        val = _num_nonneg(d.get(key))
        if val > 0:
            return val
    return 0.0


def _turn_usage_input_tokens(u: Any) -> float:
    if not isinstance(u, dict):
        return 0.0
    explicit = _explicit_context_tokens(u)
    if explicit > 0:
        return explicit
    in_total = _num_nonneg(u.get("in_total"))
    if in_total > 0:
        return in_total
    if "input_tokens" in u or "cache_read_tokens" in u or "cache_write_tokens" in u:
        return (_num_nonneg(u.get("input_tokens")) + _num_nonneg(u.get("cache_read_tokens"))
                + _num_nonneg(u.get("cache_write_tokens")))
    return (_num_nonneg(u.get("in_uncached")) + _num_nonneg(u.get("cache_read"))
            + _num_nonneg(u.get("cache_write")))


def _trace_last_context_tokens(trace_rel: str, budget_mod) -> float:
    if not trace_rel or budget_mod is None:
        return 0.0
    rel = str(trace_rel).replace("\\", "/").strip("/")
    parts = [p for p in rel.split("/") if p]
    if not parts or any(p in (".", "..") for p in parts) or os.path.isabs(str(trace_rel)):
        return 0.0
    bdir = os.path.realpath(budget_mod._budget_dir())
    full = os.path.realpath(os.path.join(bdir, *parts))
    try:
        if full == bdir or os.path.commonpath([bdir, full]) != bdir:
            return 0.0
    except ValueError:
        return 0.0

    raw = b""
    ev_fn = getattr(budget_mod, "_open_budget_evidence", None)
    try:
        max_bytes = 16 * 1024 * 1024
        if callable(ev_fn):
            with ev_fn(*parts) as fh:
                raw = fh.read(max_bytes + 1)
        else:
            flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(full, flags)
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    return 0.0
                with os.fdopen(fd, "rb") as fh:
                    raw = fh.read(max_bytes + 1)
            except Exception:
                try:
                    os.close(fd)
                except OSError:
                    pass
                raise
        if len(raw) > max_bytes:
            return 0.0
    except Exception:
        return 0.0

    text = raw.decode("utf-8", errors="replace")
    records = None
    explicit_turn_list = False
    try:
        doc = json.loads(text)
        if isinstance(doc, list):
            records = doc
            explicit_turn_list = True
        elif isinstance(doc, dict):
            if isinstance(doc.get("turns"), list):
                records = doc.get("turns")
                explicit_turn_list = True
            else:
                records = [doc]
    except Exception:
        records = None
    if records is None:
        records = []
        for ln in text.splitlines():
            ln = ln.strip()
            if not ln:
                continue
            try:
                obj = json.loads(ln)
                if isinstance(obj, dict):
                    records.append(obj)
            except Exception:
                return 0.0

    def _rec_val(rec: Dict[str, Any]) -> float:
        u = rec.get("usage") if isinstance(rec.get("usage"), dict) else rec
        return _turn_usage_input_tokens(u)

    # Require usable final-turn evidence; if the final turn lacks usage, return 0.0 so caller falls back to aggregate in_total.
    turn_markers = [rec for rec in records if isinstance(rec, dict) and (
        explicit_turn_list or rec.get("ev") in ("turn", "assistant_turn", "message")
        or rec.get("type") in ("turn", "assistant_turn")
        or isinstance(rec.get("usage"), dict)
    )]
    if not turn_markers:
        return 0.0
    real_turns = [rec for rec in turn_markers
                  if not rec.get("synthetic") and rec.get("usage_source") not in ("agy_result", "result")]
    last_turn = real_turns[-1] if real_turns else turn_markers[-1]
    return _rec_val(last_turn)


def _latest_session_context_tokens(row: Optional[Dict[str, Any]], budget_mod=None) -> float:
    """Final-turn context tokens: explicit metric -> last trace turn -> conservative run in_total (never averaged)."""
    if not isinstance(row, dict):
        return 0.0
    u = row.get("usage") if isinstance(row.get("usage"), dict) else {}
    for src in (u, row):
        explicit = _explicit_context_tokens(src)
        if explicit > 0:
            return explicit
    lt = u.get("last_turn") if isinstance(u.get("last_turn"), dict) else None
    if lt and _turn_usage_input_tokens(lt) > 0:
        return _turn_usage_input_tokens(lt)

    from_trace = _trace_last_context_tokens(str(row.get("trace_rel") or ""), budget_mod)
    if from_trace > 0:
        return from_trace

    # Conservative fallback: full cumulative input context on the run, never divided by turns.
    return _turn_usage_input_tokens(u) or _turn_usage_input_tokens(row)


def _session_ledger_runs(runs: List[Dict[str, Any]], gen_dir: str,
                         last_run_id: Optional[str]) -> List[Dict[str, Any]]:
    """Finished ledger runs of one STATE_DIR, oldest first."""
    real_gen = os.path.realpath(gen_dir)
    matches = []
    for r in runs or []:
        if not isinstance(r, dict):
            continue
        skey = str(r.get("session_key") or "")
        key_hit = bool(skey) and os.path.realpath(skey) == real_gen
        rid_hit = bool(last_run_id) and str(r.get("run_id") or "") == str(last_run_id)
        if not (key_hit or rid_hit):
            continue
        if r.get("exit_code") is None and (r.get("status") == "running" or r.get("ev") == "start"):
            continue
        matches.append(r)
    matches.sort(key=lambda r: r.get("ts") if isinstance(r.get("ts"), (int, float)) and not isinstance(r.get("ts"), bool) else 0)
    return matches


SESSION_BLOCKED_EXIT = 79
_TIMEOUT_EXIT_CODES = (124, 142)
# reason -> (blocks an explicit resume under --policy-mode enforce, suggested action).
# Only policy limits and mismatches agent-delegate.sh itself refuses may block an explicit -s.
_SESSION_FINDINGS = {
    "context_limit": (True, "Start a fresh -s STATE_DIR with a short handoff summary; the next run would likely overflow this context."),
    "prior_timeout_repeated": (True, "Stop resuming this session; split the remaining work and start a fresh -s STATE_DIR with a handoff summary."),
    "prior_timeout_stalled": (True, "Inspect the stalled run and workspace, then start a fresh -s STATE_DIR with a handoff summary."),
    "config_changed": (True, "Resume with the pinned workspace and mode, or start a fresh -s STATE_DIR."),
    "cross_conversation": (True, "This session belongs to another conversation; start a fresh -s STATE_DIR or pass --force-resume to share intentionally."),
    "prior_timeout_progressing": (False, "Resume once with a narrowed closing brief (finish, verify, report); do not widen the scope."),
    "compacted": (False, "Restate the key constraints when resuming, or start a fresh -s STATE_DIR with a handoff summary."),
    "soft_context_boundary": (False, "Good point to switch: start a fresh -s STATE_DIR for the new workflow or remaining work."),
    "prior_handoff": (False, "Confirm the pool quota recovered before resuming, or hand off to a fresh -s STATE_DIR."),
    "prior_error": (False, "Inspect the failed run before resuming."),
    "prior_outcome": (False, "The prior run was rated fail/takeover; prefer a fresh -s STATE_DIR."),
    "meta_unhealthy": (False, "The previous turn did not close cleanly; inspect the workspace before trusting its history."),
    "agent_changed": (False, "The session was created by another agent or model; resume with the original one to keep its cache."),
    "max_turns": (False, "Long-lived session; plan a handoff to a fresh -s STATE_DIR."),
    "ttl_expired": (False, "The prompt cache is cold; a fresh -s STATE_DIR may be cheaper."),
    "soft_context_high": (False, "Healthy but large context; keep the next brief focused and plan a handoff at the next boundary."),
}


def _timeout_kind(row: Optional[Dict[str, Any]]) -> Optional[str]:
    """'progressing' | 'stalled' for a timed-out run, else None."""
    row = row or {}
    exit_class = str(row.get("exit_class") or "")
    if exit_class == "timeout_stalled":
        return "stalled"
    if exit_class.startswith("timeout") or row.get("exit_code") in _TIMEOUT_EXIT_CODES:
        return "progressing"
    return None


def _context_limits(window: Optional[int]) -> Tuple[int, int, bool]:
    """(soft_limit, hard_limit, explicit). An explicit env cap is the only tier and compares observed context."""
    cap = _sticky_env_int("AGY_STICKY_MAX_CONTEXT_TOKENS", 0)
    if cap > 0:
        return cap, cap, True
    if window:
        return min(120000, int(0.45 * window)), min(500000, int(0.80 * window)), False
    return 120000, 220000, False


def evaluate_session_policy(*, session_dir: str, meta: Optional[Dict[str, Any]], meta_exists: bool,
                            agent: str, mode: str, workspace: str, model: str, now: float,
                            runs: List[Dict[str, Any]], outcomes: Dict[str, Any], budget_mod=None,
                            slot_info: Optional[Dict[str, Any]] = None, branch: Optional[str] = None,
                            workflow_id: str = "", conv_id: str = "", enforce: bool = False) -> Dict[str, Any]:
    """Shared read-only session-reuse policy.

    With ``slot_info`` (sticky auto-managed session) the first violated rule yields decision ROTATE, or
    FRESH for an unused slot. Without it (explicit ``-s``) nothing is ever rotated: every rule is
    evaluated and the decision is REUSE / REUSE_WITH_WARNING / RESUME_BLOCKED (only when ``enforce``).
    """
    sticky = slot_info is not None
    slot = slot_info or {}
    meta_doc = meta if isinstance(meta, dict) else {}
    session_runs = _session_ledger_runs(runs, session_dir, slot.get("last_run_id"))
    last_row = session_runs[-1] if session_runs else None
    row = last_row or {}
    try:
        turns = int(meta_doc.get("turns") or 0)
    except (TypeError, ValueError):
        turns = 0
    result: Dict[str, Any] = {
        "decision": "REUSE", "reason": None, "reasons": [], "last_ctx": None, "peak_ctx": None,
        "projected_peak": None, "window_tokens": None, "soft_limit": None, "hard_limit": None,
        "dispatches": max(turns, len(session_runs)), "compacted": False, "suggested_action": "Resume this session."}
    ctx_state = {"explicit_cap": False}

    def measure_context() -> None:
        resolve = getattr(budget_mod, "resolve_context_window", None)
        window = None
        if callable(resolve):
            window = next((w for w in (resolve(m) for m in (model, meta_doc.get("model"), row.get("model_resolved"),
                                                            row.get("model"))) if w), None)
        soft, hard, ctx_state["explicit_cap"] = _context_limits(window)
        build = getattr(budget_mod, "build_context_summary", None)
        ctx = (build(row) if callable(build) and row else None) or {}
        # Both surfaces judge the same deduplicated last request, whatever order snapshots were replayed in.
        last = _num_nonneg(ctx.get("last_turn_tokens"))
        if not last and sticky:
            # Unattended reuse stays conservative: the legacy reader may stand in a cumulative run total.
            # An explicit -s never blocks on such a total; unknown context simply stays unknown.
            last = _latest_session_context_tokens(last_row, budget_mod)
        last_ctx = int(last) or None
        growth = _sticky_env_int("AGY_STICKY_EXPECTED_GROWTH", 65000)
        result.update(last_ctx=last_ctx, peak_ctx=ctx.get("peak_turn_tokens") or last_ctx,
                      projected_peak=last_ctx + growth if last_ctx else None, window_tokens=window,
                      soft_limit=soft, hard_limit=hard, compacted=ctx.get("compacted") is True)

    def findings():
        last_exit = slot.get("last_exit_code") if sticky else row.get("exit_code")
        out_rec = outcomes.get(str(row.get("run_id") or slot.get("last_run_id") or "")) if isinstance(outcomes, dict) else None
        out_rec = out_rec if isinstance(out_rec, dict) else {}
        bad_label = out_rec.get("label") in ("fail", "takeover")
        healthy_meta = isinstance(meta, dict) and meta.get("status") in ("ready", "ok", None, "")
        if sticky:
            if slot.get("dirty") or slot.get("failed_over") or last_exit not in (None, 0):
                yield "prior_handoff" if last_exit == 75 else "prior_error"
            if not healthy_meta:
                yield "meta_unhealthy"
            if row.get("exit_code") not in (None, 0) or row.get("quota_hit") is True or bad_label:
                yield "prior_outcome"
        else:
            kind = _timeout_kind(last_row)
            if kind == "stalled":
                yield "prior_timeout_stalled"
            elif kind:
                previous = session_runs[-2] if len(session_runs) > 1 else None
                yield "prior_timeout_repeated" if _timeout_kind(previous) else "prior_timeout_progressing"
            elif meta_doc.get("status") == "handoff_required" or last_exit == 75 or row.get("quota_hit") is True:
                yield "prior_handoff"
            elif last_exit not in (None, 0):
                yield "prior_error"
            # "interrupted" merely mirrors a recorded failure; "in_flight" means a later turn never closed.
            if not healthy_meta and (meta_doc.get("status") == "in_flight" or last_exit in (None, 0)):
                if meta_doc.get("status") != "handoff_required":
                    yield "meta_unhealthy"
            # An automatic fail only restates the exit code already classified above.
            if bad_label and out_rec.get("source") != "auto-exit":
                yield "prior_outcome"

        def differs(key: str, wanted: str) -> bool:
            return bool(meta_doc.get(key) and (wanted or sticky) and meta_doc[key] != wanted)

        other_agent = differs("agent_id", agent) or bool(model and differs("model", model))
        pinned_ws = meta_doc.get("workspace")
        if (differs("mode", mode) or (sticky and other_agent)
                or (pinned_ws and workspace and os.path.realpath(str(pinned_ws)) != os.path.realpath(workspace))):
            yield "config_changed"
        elif other_agent:
            yield "agent_changed"
        if not sticky and conv_id:
            prior_conv = str(row.get("parent_conv_id") or "").strip()
            if prior_conv and prior_conv != conv_id:
                yield "cross_conversation"
        if sticky and turns >= _sticky_env_int("AGY_STICKY_MAX_TURNS", 8):
            yield "max_turns"

        measure_context()
        last_ctx = result["last_ctx"]
        if result["compacted"]:
            yield "compacted"
        if last_ctx and (last_ctx if ctx_state["explicit_cap"] else result["projected_peak"]) >= result["hard_limit"]:
            yield "context_limit"
        soft_high = bool(last_ctx) and last_ctx >= result["soft_limit"]
        if soft_high:
            prior_wf = row.get("workflow_id")
            timing = row.get("timing") if isinstance(row.get("timing"), dict) else {}
            if ((workflow_id and prior_wf and workflow_id != prior_wf)
                    or _num_nonneg(timing.get("timeout_extensions")) >= 2):
                yield "soft_context_boundary"

        last_ts = slot.get("last_ts") if sticky else (row.get("ended_at") or row.get("ts"))
        if (isinstance(last_ts, (int, float)) and not isinstance(last_ts, bool)
                and (now - float(last_ts)) > _sticky_env_int("AGY_STICKY_TTL_SEC", 86400)):
            yield "ttl_expired"
        if sticky and branch and slot.get("branch") and branch != slot["branch"]:
            yield "branch_changed"
        if not sticky and turns >= _sticky_env_int("AGY_STICKY_MAX_TURNS", 8):
            yield "max_turns"
        if soft_high:
            yield "soft_context_high"

    if sticky:
        failed_prior = slot.get("dirty") or slot.get("failed_over") or slot.get("last_exit_code") not in (None, 0)
        if not meta_exists and not failed_prior:
            used = bool(slot.get("last_ts") or slot.get("last_run_id"))
            return dict(result, decision="REUSE" if used else "FRESH")
        reason = next(findings(), None)
        if reason == "soft_context_high":
            # A healthy same-workflow session is never cut just for being large.
            return dict(result, decision="REUSE_WITH_WARNING", reason=reason, reasons=[reason],
                        suggested_action=_SESSION_FINDINGS[reason][1])
        return dict(result, decision="ROTATE", reason=reason, reasons=[reason]) if reason else result

    if not meta_exists:
        return dict(result, reason="fresh_session", suggested_action="No prior session state; this run starts it.")
    reasons = list(findings())
    if not reasons:
        return dict(result, reason="healthy")
    # Blocking findings outrank advisory ones; order inside each class is rule order.
    reason = next((r for r in reasons if _SESSION_FINDINGS[r][0]), reasons[0])
    blocks, action = _SESSION_FINDINGS[reason]
    return dict(result, decision="RESUME_BLOCKED" if blocks and enforce else "REUSE_WITH_WARNING",
                reason=reason, reasons=reasons, suggested_action=action)


def _sticky_rotation_reason(slot_info: Dict[str, Any], meta: Optional[Dict[str, Any]], meta_exists: bool,
                            gen_dir: str, chosen_agent: str, mode: str, workspace: str,
                            model: str, cur_branch: Optional[str], now: float,
                            runs: List[Dict[str, Any]], outcomes: Dict[str, Any],
                            budget_mod=None, workflow_id: str = "") -> Tuple[Optional[str], bool]:
    """Return (rotate_reason, is_fresh). reason None + is_fresh False means reuse current generation."""
    verdict = evaluate_session_policy(
        session_dir=gen_dir, meta=meta, meta_exists=meta_exists, agent=chosen_agent, mode=mode,
        workspace=workspace, model=model, now=now, runs=runs, outcomes=outcomes, budget_mod=budget_mod,
        slot_info=slot_info, branch=cur_branch, workflow_id=workflow_id)
    return (verdict["reason"] if verdict["decision"] == "ROTATE" else None), verdict["decision"] == "FRESH"


# Stands for the id agent-delegate.sh is about to mint; differs from every real workflow id.
UNMINTED_WORKFLOW = "(new workflow)"


def _effective_workflow_id(budget_mod, workspace: str, explicit: Optional[str] = None) -> str:
    """Workflow id the next dispatch will carry, resolved without creating or touching workflow state.

    Order matches agent-delegate.sh: explicit flag ("" opts out), AGY_WORKFLOW_ID, then the conversation's
    active workflow for this workspace. "" means the dispatch stays unlinked or the id is unknown.
    """
    if explicit is not None:
        return explicit
    from_env = os.environ.get("AGY_WORKFLOW_ID") or ""
    conv_id = os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or ""
    peek = getattr(budget_mod, "peek_active_workflow_id", None)
    if from_env or not conv_id or not callable(peek):
        return from_env
    try:
        return peek(conv_id, workspace) or UNMINTED_WORKFLOW
    except Exception:
        return ""


def cmd_session_check(args: argparse.Namespace, *, budget_mod=None) -> int:
    """Read-only reuse verdict for an explicit -s STATE_DIR; never creates, edits or deletes it."""
    session_dir = os.path.realpath(os.path.expanduser(args.state_dir))
    meta_path = os.path.join(session_dir, "meta.json")
    meta_exists = os.path.lexists(meta_path)
    meta = _read_session_pin(session_dir)
    corrupt = meta_exists and meta is None
    runs: List[Dict[str, Any]] = []
    outcomes: Dict[str, Any] = {}
    now = time.time()
    workflow_id = ""
    if meta is not None:
        budget_mod = budget_mod or _load_sibling("agent-budget.py", "rt_budget")
        try:
            runs, outcomes = budget_mod.load_runs(limit=None, now=now), budget_mod.load_outcomes()
        except Exception as exc:
            print(f"agent-runtime: session-check ledger unavailable, judging meta.json only: {exc}", file=sys.stderr)
        workflow_id = _effective_workflow_id(budget_mod, args.workspace or str(meta.get("workspace") or ""), args.workflow_id)
    enforce = args.policy_mode == "enforce"
    verdict = evaluate_session_policy(
        session_dir=session_dir, meta=meta, meta_exists=meta_exists and not corrupt, agent=args.agent, mode=args.mode,
        workspace=args.workspace, model=args.model, now=now, runs=runs, outcomes=outcomes, budget_mod=budget_mod,
        workflow_id=workflow_id, conv_id=str(os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip(),
        enforce=enforce and not args.force_resume)
    rc = 0
    if corrupt:
        rc = 2
        verdict.update(decision="RESUME_BLOCKED", reason="meta_corrupt", reasons=["meta_corrupt"],
                       suggested_action="Inspect meta.json or start a fresh -s STATE_DIR.")
    elif verdict["decision"] == "RESUME_BLOCKED":
        rc = SESSION_BLOCKED_EXIT
    payload = dict(ok=rc == 0, **verdict)
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, allow_nan=False))
    else:
        print(f"SESSION_CHECK: {payload['decision']} reason={payload['reason']} dispatches={payload['dispatches']} "
              f"last_ctx={payload['last_ctx']} projected_peak={payload['projected_peak']} "
              f"hard_limit={payload['hard_limit']} -> {payload['suggested_action']}")
    return rc


def _prepare_sticky_slot(budget_mod, runs: List[Dict[str, Any]], outcomes: Dict[str, Any],
                         workspace: str, role: str, effective_specialty: str, owns: List[str],
                         explicit_module: Optional[str], chosen_agent: str, mode: str,
                         model: str, reg_mod, agents: Dict[str, Any], routes: Dict[str, Any],
                         workflow_id: str = "") -> Dict[str, Any]:
    res = {"policy": "stateless", "module_key": "", "sticky_dir": None, "slot_dir": None,
           "lock_fd": None, "gen": 0, "reason": "", "turns": 0, "age_sec": 0, "branch": _git_head_branch(workspace)}
    if role not in STICKY_ELIGIBLE_ROLES or not _sticky_adapter_stateful(reg_mod, routes, agents, chosen_agent):
        return res

    module_key = _derive_module_key(role, effective_specialty, owns, explicit_module)
    res["module_key"] = module_key
    store_root = os.environ.get("AGY_SESSION_STORE_DIR") or os.path.join(budget_mod._budget_dir(), "sessions")
    scope_mode = str(os.environ.get("AGY_STICKY_SCOPE") or "conversation").strip().lower()
    conv_scope = "" if scope_mode == "workspace" else str(os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip()
    slot_key = (f"{workspace}\0{conv_scope}\0{module_key}\0{role}\0{chosen_agent}"
                if conv_scope else f"{workspace}\0{module_key}\0{role}\0{chosen_agent}")
    slot_hash = hashlib.sha256(slot_key.encode("utf-8")).hexdigest()[:16]
    slot_dir = os.path.join(store_root, slot_hash)
    lock_fd = None
    try:
        _private_dir(store_root)
        _private_dir(slot_dir)
        lock_fd = os.open(os.path.join(slot_dir, "slot.lock"), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            if not IS_WINDOWS:
                os.fchmod(lock_fd, 0o600)
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(lock_fd)
            lock_fd = None
            res.update({"policy": "sticky_busy_stateless", "sticky_dir": None, "slot_dir": None})
            return res

        slot_json_path = os.path.join(slot_dir, "slot.json")
        slot_info: Dict[str, Any] = {}
        if os.path.isfile(slot_json_path):
            try:
                with open(slot_json_path, "r", encoding="utf-8") as sf:
                    loaded = json.load(sf)
                if isinstance(loaded, dict):
                    slot_info = loaded
            except Exception:
                slot_info = {}
        try:
            active_gen = max(1, int(slot_info.get("active_gen") or 1))
        except (TypeError, ValueError):
            active_gen = 1

        now = time.time()
        gen_dir = os.path.join(slot_dir, f"gen_{active_gen}")
        meta_path = os.path.join(gen_dir, "meta.json")
        meta_exists = os.path.isfile(meta_path)
        meta = _read_session_pin(gen_dir) if meta_exists else None
        last_ts = slot_info.get("last_ts")
        res["age_sec"] = max(0, int(now - float(last_ts))) if isinstance(last_ts, (int, float)) else 0
        try:
            res["turns"] = int((meta or {}).get("turns") or 0)
        except (TypeError, ValueError):
            res["turns"] = 0

        reason, is_fresh = (None, True)
        if meta_exists or slot_info:
            reason, is_fresh = _sticky_rotation_reason(
                slot_info, meta, meta_exists, gen_dir, chosen_agent, mode, workspace,
                model, res["branch"], now, runs, outcomes, budget_mod=budget_mod, workflow_id=workflow_id)

        def _fresh_existing_gens() -> List[int]:
            found = []
            try:
                for name in os.listdir(slot_dir):
                    m = re.fullmatch(r"gen_(\d+)", name)
                    if m:
                        found.append(int(m.group(1)))
            except OSError:
                pass
            return found

        def _alloc_unused_gen(start_hint: int) -> Tuple[int, str]:
            cand = max([active_gen, start_hint, *_fresh_existing_gens()]) + 1
            while True:
                cand_path = os.path.join(slot_dir, f"gen_{cand}")
                try:
                    os.makedirs(cand_path, mode=0o700, exist_ok=False)
                    return cand, cand_path
                except FileExistsError:
                    cand += 1

        if reason:
            gen, next_dir = _alloc_unused_gen(active_gen)
            policy = "sticky_rotated"
        elif is_fresh or not meta_exists:
            existing_gens = [int(n[4:]) for n in os.listdir(slot_dir) if re.fullmatch(r"gen_\d+", n)]
            if existing_gens:
                gen, next_dir = _alloc_unused_gen(max(active_gen, max(existing_gens)))
            else:
                next_dir = os.path.join(slot_dir, f"gen_{active_gen}")
                try:
                    os.makedirs(next_dir, mode=0o700, exist_ok=False)
                    gen = active_gen
                except FileExistsError:
                    gen, next_dir = _alloc_unused_gen(active_gen)
            policy = "sticky_fresh"
        else:
            gen = active_gen
            next_dir = gen_dir
            _private_dir(next_dir)
            policy = "sticky_reuse"

        res.update({"policy": policy, "sticky_dir": next_dir, "slot_dir": slot_dir,
                    "lock_fd": lock_fd, "gen": gen, "reason": reason or ""})
        return res
    except Exception:
        if lock_fd is not None:
            try:
                os.close(lock_fd)
            except OSError:
                pass
        res.update({"policy": "stateless", "sticky_dir": None, "slot_dir": None, "lock_fd": None, "reason": ""})
        return res


def _sticky_gen_in_use(gen_path: str) -> bool:
    try:
        lock_p = os.path.join(gen_path, ".lock")
        if os.path.lexists(lock_p):
            if os.path.isdir(lock_p) or os.path.islink(lock_p):
                return True
            fd = os.open(lock_p, os.O_RDWR)
            try:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return True
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
            finally:
                os.close(fd)
        m = _read_session_pin(gen_path)
        if isinstance(m, dict) and m.get("status") == "in_flight":
            return True
        return False
    except Exception:
        return True


def _record_sticky_result(sticky: Dict[str, Any], workspace: str, role: str, model: str,
                          rc: int, run_id: str, chosen_agent: str, failed_over: bool) -> None:
    slot_dir = sticky["slot_dir"]
    gen = sticky["gen"]
    meta = _read_session_pin(sticky["sticky_dir"]) or {}
    cur_branch = _git_head_branch(workspace) or sticky.get("branch") or ""
    doc = {
        "version": 1,
        "active_gen": gen,
        "module_key": sticky["module_key"],
        "workspace": workspace,
        "role": role,
        "agent_id": chosen_agent,
        "conv_id": str(os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip(),
        "model": meta.get("model") or model or "",
        "branch": cur_branch,
        "last_ts": time.time(),
        "last_exit_code": rc,
        "last_run_id": run_id,
        "failed_over": bool(failed_over),
        "dirty": bool(rc != 0 or failed_over),
    }
    _safe_atomic_write_text(os.path.join(slot_dir, "slot.json"),
                            json.dumps(doc, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    try:
        gens = []
        for name in os.listdir(slot_dir):
            if re.fullmatch(r"gen_\d+", name):
                p = os.path.join(slot_dir, name)
                if os.path.isdir(p) and not os.path.islink(p):
                    gens.append((int(name[4:]), p))
        keep = {gen}
        older = sorted([g for g, _ in gens if g < gen], reverse=True)
        if older:
            keep.add(older[0])
        for g, p in gens:
            if g < gen and g not in keep and not _sticky_gen_in_use(p):
                shutil.rmtree(p, ignore_errors=True)
    except Exception:
        pass


RESERVATION_HEARTBEAT_SEC = 60.0


def _resolve_gpt_primary(session_dir: Optional[str] = None) -> str:
    """Resolve dynamic GPT pins exactly like agent-delegate.sh (AGENT_DELEGATE_* env only)."""
    fallback = os.environ.get("AGENT_DELEGATE_GPT_PRIMARY") or "pi"
    meta = _read_session_pin(session_dir)
    pinned = str((meta or {}).get("backend") or "").strip().lower()
    if pinned in ("pi", "omp"):
        return pinned
    conv_id = os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or None
    try:
        gate = _load_sibling("fleet-gate.py", "rt_pin_gate")
        cfg = gate.load_config()
        resolver = getattr(gate, "resolve_gpt_primary", None)
        active_rule = getattr(gate, "active_gate_rule", None)
        if callable(resolver):
            resolved = str(resolver(cfg, conv_id=conv_id) or "").strip().lower()
            if resolved in ("pi", "omp"):
                return resolved
            return fallback
        if callable(active_rule):
            # Older fleet-gate exposes resolve_gpt_backend rather than the primary
            # helper. Apply its rule exactly, retaining the AGENT_DELEGATE_* default.
            rule = active_rule(cfg, conv_id=conv_id)
            if rule:
                agents = rule.get("agents") or []
                if rule.get("mode") == "exclude":
                    if "pi" in agents and "omp" not in agents:
                        return "omp"
                    if "omp" in agents and "pi" not in agents:
                        return "pi"
                else:
                    if "omp" in agents and "pi" not in agents:
                        return "omp"
                    if "pi" in agents and "omp" not in agents:
                        return "pi"
            return fallback
        proc = subprocess.run(
            [sys.executable, os.path.join(SCRIPT_DIR, "fleet-gate.py"), "--resolve-gpt",
             "--conv-id", conv_id or ""],
            capture_output=True, text=True, timeout=10,
            env=dict(os.environ, AGENT_DELEGATE_GPT_PRIMARY=fallback))
        resolved = proc.stdout.strip().lower() if proc.returncode == 0 else ""
        if resolved in ("pi", "omp"):
            return resolved
    except Exception:
        pass
    return fallback


def _resolve_pin(reg_mod, registry, spec, *, model_override=None, session_dir=None):
    gpt_primary = _resolve_gpt_primary(session_dir=session_dir)
    aid, route, acfg, model = reg_mod._lookup_agent(
        registry, spec, model_override=model_override,
        kimi_route=(os.environ.get("AGENT_DELEGATE_KIMI_ROUTE") or "pi"),
        gpt_primary=gpt_primary)
    if acfg.get("enabled", True) is False:
        raise ValueError(f"agent '{aid}' is disabled")
    return aid, acfg, model


def _admit_agent(budget_mod, agents: Dict[str, Any], agent_id: str, timeout_s: Any, *, allow_overflow: bool,
                 estimated_usage: Any = None, policy: Optional[Dict[str, Any]] = None,
                 reg_mod=None, registry=None, recovery_probe=False, role="", owner_pid=None,
                 session_dir=None) -> Dict[str, Any]:
    """Resolve aliases before any billing/admission lookup; unknown identities fail closed."""
    if reg_mod is not None:
        agent_id, acfg, _ = _resolve_pin(reg_mod, registry, agent_id, session_dir=session_dir)
    else:
        acfg = agents.get(agent_id) or {}
    pool = str(acfg.get("pool") or "").strip()
    if not pool:
        raise ValueError(f"no billing pool for agent '{agent_id}'")
    plan_billing = ((policy or {}).get("pool_economics") or {}).get(pool) or {}
    billing = acfg.get("billing_mode") or plan_billing.get("billing_mode") or budget_mod._billing_mode(pool)
    return budget_mod.acquire_pool_admission(
        pool, agent_id=agent_id, hard_timeout_s=timeout_s, estimated_usage=estimated_usage,
        allow_overflow=allow_overflow, metered=billing == "api_key", owner_pid=owner_pid,
        recovery_probe=recovery_probe, probe_agent_id=agent_id, probe_role=role)


def _session_has_prior_turns(session_dir: Optional[str]) -> bool:
    """A new -s directory is Turn 1; only real prior session state suppresses its notice."""
    meta = _read_session_pin(session_dir)
    if not meta:
        return False
    turns = meta.get("turns")
    if isinstance(turns, (int, float)) and not isinstance(turns, bool) and turns >= 1:
        return True
    return any(isinstance(meta.get(key), str) and meta[key].strip()
               for key in ("session_id", "session_file"))


def _active_fleet_only(conv_id: Optional[str] = None) -> bool:
    try:
        gate = _load_sibling("fleet-gate.py", "rt_notice_gate")
        return bool(gate.active_focus_pool(
            gate.load_config(), conv_id=conv_id or os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or None))
    except Exception:
        return False


def _emit_pin_notice(args, agent_id, admission):
    session_dir = getattr(args, "session", None)
    is_resume = bool(getattr(args, "is_resume", False)) or _session_has_prior_turns(session_dir)
    fleet_only = bool(getattr(args, "fleet_only", False)) or _active_fleet_only()
    notice = format_explicit_pin_notice(
        agent_id, admission["canonical_pool_id"], admission.get("guard_state", "NORMAL"),
        admission.get("pool_lambda", 1.0), json_mode=bool(getattr(args, "json", False)),
        quiet=bool(getattr(args, "quiet", False)), fleet_only=fleet_only, is_resume=is_resume)
    if notice:
        print(notice, file=sys.stderr)


def _effective_budget(budget_mod, reg_mod, routing_mod, registry, now, conv_id=None):
    """Use the same cache-only budget adapter as the routing engine."""
    view = (budget_mod if callable(getattr(budget_mod, "evaluate_budget", None))
            else routing_mod._LegacyReadOnlyBudget(budget_mod, reg_mod, registry))
    extra = {"conv_id": conv_id} if conv_id is not None else {}
    return view.evaluate_budget(view.get_snapshot(refresh=False, now=now), now=now, **extra)

def _find_warm_sticky_agent(budget_mod, reg_mod, registry, runs, outcomes, workspace, role,
                            specialty, owns, module, now, workflow_id, policy=None, complexity_tier=""):
    """Find the scoped module's healthy warm identity without first choosing a fresh agent."""
    if role not in STICKY_ELIGIBLE_ROLES:
        return None
    module_key = _derive_module_key(role, specialty, owns, module)
    root = os.environ.get("AGY_SESSION_STORE_DIR") or os.path.join(budget_mod._budget_dir(), "sessions")
    scope = str(os.environ.get("AGY_STICKY_SCOPE") or "conversation").strip().lower()
    raw_conv = str(os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip()
    conv = "" if scope == "workspace" else raw_conv
    agents, routes = registry.get("agents") or {}, registry.get("routes") or {}
    routing = _load_sibling("agent-routing.py", "rt_warm_routing")
    ev = _effective_budget(budget_mod, reg_mod, routing, registry, now, conv_id=raw_conv or None)
    focus_rule = routing._normalize_gate_rule(ev.get("gate_rule") or ev.get("gate_pool"))
    if focus_rule and focus_rule["expires_at"] is not None and focus_rule["expires_at"] <= now:
        focus_rule = None
    policy = policy or {}
    cfg = routing.role_table(policy)[role]
    resolved, eval_tier = routing.routing_complexity(
        policy, role, specialty=specialty or None, owns_count=len(owns) or None,
        complexity_tier=complexity_tier)
    min_tier = max(cfg["min_tier"], fleet_metrics._ALLOCATION_BANDS[eval_tier][0] if eval_tier else 0)
    catalog = dict(routing._defaults()["specialty_catalog"], **(policy.get("custom_specialties") or {}))
    required = list(cfg.get("requires") or []) + list((catalog.get(specialty) or {}).get("requires") or [])
    profiles = routing._defaults()["agent_profiles"]
    adapter_caps = getattr(reg_mod, "ADAPTER_CAPS", getattr(reg_mod, "ADAPTER_CAPABILITIES", {}))
    found = []
    try:
        slots = os.scandir(root)
    except FileNotFoundError:
        return None
    with slots:
        for entry in slots:
            if not entry.is_dir(follow_symlinks=False):
                continue
            try:
                with open(os.path.join(entry.path, "slot.json"), encoding="utf-8") as stream:
                    slot = json.load(stream)
                aid = slot.get("agent_id")
                if (slot.get("workspace") != workspace or slot.get("module_key") != module_key
                        or slot.get("role") != role or aid not in agents
                        or agents[aid].get("enabled", True) is False):
                    continue
                key = (f"{workspace}\0{conv}\0{module_key}\0{role}\0{aid}" if conv
                       else f"{workspace}\0{module_key}\0{role}\0{aid}")
                if entry.name != hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]:
                    continue
                pool_name = agents[aid].get("pool") or ""
                pool = (ev.get("pools") or {}).get(pool_name) or {}
                if focus_rule:
                    backend_fn = getattr(reg_mod, "pool_to_gate_backend", None)
                    backend = backend_fn(pool_name) if callable(backend_fn) else pool_name
                    in_list = pool_name in focus_rule["agents"] or backend in focus_rule["agents"]
                    if ((focus_rule["mode"] == "only" and not in_list)
                            or (focus_rule["mode"] == "exclude" and in_list)):
                        continue
                if aid in (policy.get("deny_agents") or []) or pool.get("state") == "COOLDOWN":
                    continue
                if any(isinstance(pool.get(key), (int, float)) and pool[key] <= budget_mod.HARD_FLOOR_PCT
                       for key in ("weekly_eff_rem_pct", "window_5h_eff_rem_pct")):
                    continue
                adapter = (routes.get(agents[aid].get("route")) or {}).get("adapter", "")
                profile = routing._resolve_effective_profile(
                    aid, agents[aid], agents, profiles, adapter, adapter_caps, policy.get("agent_profiles"))
                tier = (profile.get("roles") or {}).get(role, (profile.get("roles") or {}).get(cfg.get("inherit_from"), 0))
                caps = dict(profile.get("capabilities") or {})
                caps["readonly_verified"] = (adapter_caps.get(adapter) or {}).get("readonly_verified") is True
                if tier < min_tier or any(caps.get(cap) is not True for cap in required):
                    continue
                if routing.evaluate_time_windows(policy.get("time_windows") or [], aid, agents[aid].get("pool"), now=now)["blocked"]:
                    continue
                model = agents[aid].get("model") or ""
                health = evaluate_runtime_health(runs, outcomes, aid, role, model, now=now, reg_mod=reg_mod)
                if health["health_state"] != "healthy" or not _sticky_adapter_stateful(reg_mod, routes, agents, aid):
                    continue
                gen_dir = os.path.join(entry.path, f"gen_{int(slot.get('active_gen') or 1)}")
                meta = _read_session_pin(gen_dir)
                if not meta:
                    continue
                verdict = evaluate_session_policy(
                    session_dir=gen_dir, meta=meta, meta_exists=True, agent=aid,
                    mode="write" if role in ("project-coding", "fast-task") else "read-only",
                    workspace=workspace, model=model, now=now, runs=runs, outcomes=outcomes,
                    budget_mod=budget_mod, slot_info=slot, branch=_git_head_branch(workspace),
                    workflow_id=workflow_id, conv_id=conv)
                if verdict["decision"] in ("REUSE", "REUSE_WITH_WARNING"):
                    found.append((float(slot.get("last_ts") or 0), aid, meta.get("thinking") or ""))
            except (OSError, ValueError, TypeError):
                continue
    return max(found)[1:] if found else None


def cmd_admit_pin(args, *, budget_mod=None, reg_mod=None, routing_mod=None):
    budget_mod = budget_mod or _load_sibling("agent-budget.py", "rt_budget")
    reg_mod = reg_mod or _load_sibling("agent-registry.py", "rt_reg")
    routing_mod = routing_mod or _load_sibling("agent-routing.py", "rt_routing")
    try:
        registry = reg_mod.load_registry(reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True))
        aid, acfg, model = _resolve_pin(
            reg_mod, registry, args.agent, model_override=args.model,
            session_dir=getattr(args, "session", None))
        with budget_mod.reservation_transaction():
            role = normalize_role(args.role)
            now = time.time()
            runs, outcomes = budget_mod.load_runs(limit=None, now=now), budget_mod.load_outcomes()
            health = evaluate_runtime_health(runs, outcomes, aid, role, model, now=now, reg_mod=reg_mod)
            if health.get("recovery_probe_active"):
                raise ValueError("a recovery probe is already active")
            ev = _effective_budget(budget_mod, reg_mod, routing_mod, registry, now)
            rec = (ev.get("pools") or {}).get(acfg["pool"]) or {}
            profiles = routing_mod._defaults()["agent_profiles"]
            route = (registry.get("routes") or {}).get(acfg.get("route")) or {}
            profile = routing_mod._resolve_agent_profile(
                aid, acfg, registry["agents"], profiles, route.get("adapter") or "",
                getattr(reg_mod, "ADAPTER_CAPABILITIES", {}))
            estimated = routing_mod.estimate_window_usage(dict(
                rec, billing_mode=acfg.get("billing_mode") or budget_mod._billing_mode(acfg["pool"]),
                qw=profile.get("qw", 1.0)))
            admission = budget_mod.acquire_pool_admission(
                acfg["pool"], agent_id=aid, hard_timeout_s=args.timeout, estimated_usage=estimated,
                owner_pid=args.owner_pid, metered=(acfg.get("billing_mode") or budget_mod._billing_mode(acfg["pool"])) == "api_key",
                recovery_probe=health["recovery_probe_eligible"], probe_agent_id=aid, probe_role=role)
        if not admission["admitted"]:
            print(f"agent-runtime: admission denied for {_admission_message(aid, admission)}", file=sys.stderr)
            return 3
        _emit_pin_notice(args, aid, admission)
        print(json.dumps(dict(admission, agent_id=aid, estimated_window_usage=estimated)))
        return 0
    except (OSError, ValueError) as exc:
        print(f"agent-runtime: admission denied for pinned={args.agent}: {exc}", file=sys.stderr)
        return 3


def cmd_settle_pin(args):
    budget_mod = _load_sibling("agent-budget.py", "rt_budget")
    usage = json.loads(args.usage) if args.usage else None
    rec = budget_mod.settle_reservation(args.reservation_id, actual_usage=usage)
    print(json.dumps({"reservation_id": args.reservation_id, "settled": rec is not None}))
    return 0


def cmd_release_pin(args):
    budget_mod = _load_sibling("agent-budget.py", "rt_budget")
    rec = budget_mod.release_reservation(args.reservation_id)
    print(json.dumps({"reservation_id": args.reservation_id, "released": rec is not None}))
    return 0


def _admission_message(agent_id: str, admission: Dict[str, Any]) -> str:
    return (f"'{agent_id}' (billing pool {admission.get('canonical_pool_id') or '?'}): "
            f"{admission.get('reason')} — {admission.get('detail') or 'no detail'}")


def _delegate_command(delegate_path: str, args: List[str]) -> List[str]:
    """Build the subprocess argv for a delegate script on POSIX or native Windows."""
    if IS_WINDOWS and delegate_path.lower().endswith(".sh"):
        bash_bin = fleet_compat.find_git_bash()
        if not bash_bin:
            raise RuntimeError(
                f"agent-runtime: Git Bash (bash.exe) is required on Windows to run {delegate_path}. "
                "Install Git for Windows (https://git-scm.com/download/win) or set AGY_GIT_BASH "
                "to the full path of bash.exe."
            )
        return [bash_bin, delegate_path] + list(args)
    if IS_WINDOWS and delegate_path.lower().endswith(".py"):
        return [sys.executable, delegate_path] + list(args)
    return [delegate_path] + list(args)


def _run_admitted(budget_mod, reservation_id: Optional[str], argv: List[str], env: Dict[str, str],
                  *, capture: bool = False, estimated_usage=None) -> subprocess.CompletedProcess:
    """Run a delegate while its reservation is held; settle it on exit, release it if nothing started.

    No admission lock is held here. Reservation upkeep is best effort: a failure leaves the entry to
    orphan reconciliation and never replaces the delegate's own result.
    """
    def upkeep(name: str, *extra, **kwargs) -> None:
        if reservation_id is None:
            return
        try:
            getattr(budget_mod, name)(reservation_id, *extra, **kwargs)
        except (OSError, ValueError) as exc:
            print(f"agent-runtime: WARNING {name} failed for {reservation_id}: {exc}", file=sys.stderr)

    stop = threading.Event()

    def heartbeat() -> None:
        while not stop.wait(RESERVATION_HEARTBEAT_SEC):
            upkeep("renew_reservation_lease")

    pipe = subprocess.PIPE if capture else None
    proc = beat = None
    try:
        if IS_WINDOWS:
            argv = fleet_compat.resolve_windows_command(argv)
        proc = subprocess.Popen(argv, env=env, stdout=pipe, stderr=pipe, text=True if capture else None)
        upkeep("attach_reservation_worker", proc.pid)
        if reservation_id is not None:
            beat = threading.Thread(target=heartbeat, daemon=True)
            beat.start()
        out, err = proc.communicate()
        return subprocess.CompletedProcess(argv, proc.returncode, out, err)
    except BaseException:
        if proc is not None and proc.poll() is None:
            try:
                fleet_compat.kill_process_group(proc.pid, force=True)
            except Exception:
                pass
            if proc.poll() is None:
                try:
                    proc.kill()
                except OSError:
                    pass
            try:
                proc.wait(timeout=10)
            except Exception:
                pass
        raise
    finally:
        stop.set()
        if beat is not None:
            beat.join()
        if proc is None:
            upkeep("release_reservation")
        else:
            upkeep("settle_reservation", actual_usage=estimated_usage)


def cmd_run(
    args: argparse.Namespace,
    *,
    delegate_path: str = DELEGATE_SH,
    budget_mod=None,
    reg_mod=None,
    routing_mod=None,
) -> int:
    # An explicit --timeout must be a positive integer; 0/negative must fail fast instead of being treated as
    # "omitted" (which would silently swap in the planner timeout and append --planner-budget).
    if args.timeout is not None and args.timeout <= 0:
        print("agent-runtime: --timeout must be a positive integer", file=sys.stderr)
        return 2

    complexity_tier = getattr(args, 'complexity_tier', '') or ''
    raw_owns = args.owns or []
    concrete_owns_count = sum(
        1 for target in raw_owns
        if isinstance(target, str) and target and not any(ch in target for ch in ('*', '?', '[')))
    owns_count = concrete_owns_count if (raw_owns and concrete_owns_count > 0) else None
    budget_mod = budget_mod or _load_sibling("agent-budget.py", "rt_budget")
    reg_mod = reg_mod or _load_sibling("agent-registry.py", "rt_reg")
    routing_mod = routing_mod or _load_sibling("agent-routing.py", "rt_routing")

    if complexity_tier:
        try:
            norm_role = normalize_role(args.role)
            policy = routing_mod.load_policy(reg_mod)
            role_cfg = routing_mod.role_table(policy).get(norm_role)
            fleet_metrics.resolve_complexity(
                role_cfg, role=norm_role, specialty=getattr(args, 'specialty', None) or '',
                owns_count=owns_count, explicit=complexity_tier, strict_floor=True)
        except ValueError as exc:
            print(f"agent-runtime: {exc}", file=sys.stderr)
            return 2

    # Reject a malformed id before a sticky slot is allocated for a dispatch the delegate would refuse.
    workflow_flag = getattr(args, "workflow", None)
    if workflow_flag and not budget_mod.valid_workflow_id(workflow_flag):
        print(f"agent-runtime: invalid --workflow '{workflow_flag}'", file=sys.stderr)
        return 2

    prompt = " ".join(args.prompt).strip()
    if prompt.startswith("-- "):
        prompt = prompt[3:].strip()
    if not prompt and not sys.stdin.isatty():
        prompt = sys.stdin.read().strip()
    if not prompt:
        print("agent-runtime: empty prompt", file=sys.stderr)
        return 2

    role = normalize_role(args.role)
    conv_id = os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or None
    workspace = os.path.realpath(os.path.expanduser(args.dir or os.getcwd()))
    reg_data = reg_mod.load_registry(reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True))
    agents, routes = reg_data.get("agents") or {}, reg_data.get("routes") or {}
    pinned_meta = _read_session_pin(args.session)
    degraded_skipped, rerouted_from = [], []
    recovery_probe = False
    warm = None
    try:
        # This is the ONLY routing/admission transaction. Reconciliation, health/session
        # eligibility, scoring and reservation persistence all precede unlocking and spawn.
        with budget_mod.reservation_transaction():
            now = time.time()
            runs, outcomes = budget_mod.load_runs(limit=None, now=now), budget_mod.load_outcomes()
            run_policy = routing_mod.load_policy(reg_mod)
            if role not in routing_mod.role_table(run_policy):
                print(f"agent-runtime: unknown role '{args.role}'", file=sys.stderr)
                return 2
            effective_specialty = args.specialty or (
                (run_policy.get("role_overrides") or {}).get(role) or {}).get("specialty") or ""
            explicit = args.agent or (pinned_meta.get("agent_id") if pinned_meta else None)
            has_policy_pin = (run_policy.get("mode") in ("guided", "manual")
                              and bool(((run_policy.get("role_overrides") or {}).get(role) or {}).get("pin")))
            if not has_policy_pin and not explicit and not args.session and not getattr(args, "fresh", False):
                warm = _find_warm_sticky_agent(
                    budget_mod, reg_mod, reg_data, runs, outcomes, workspace, role, effective_specialty,
                    args.owns or [], getattr(args, "module", None), now,
                    _effective_workflow_id(budget_mod, workspace, workflow_flag), policy=run_policy,
                    complexity_tier=complexity_tier)
                if warm:
                    explicit = warm[0]
            # Warm lookup precedes fresh ranking; the preview remains diagnostic when pinned.
            try:
                plan = routing_mod.plan_for_role(
                    budget_mod, reg_mod, role, specialty=args.specialty or None,
                    simulate_no_burn=bool(args.no_burn), conv_id=conv_id, now=now,
                    complexity_tier=complexity_tier, owns_count=owns_count, timeout_budget_s=args.timeout)
            except ValueError as exc:
                print(f"agent-runtime: {exc}", file=sys.stderr)
                return 2
            effective_specialty = plan.get("specialty") or effective_specialty
            admission_decision = plan.get("decision") or {}
            mode = plan.get("mode") or ("write" if role in ("project-coding", "fast-task") else "read-only")
            hard_timeout = bool(getattr(args, "hard_timeout", False))
            timeout_is_planner = args.timeout is None and not hard_timeout
            timeout_s = int(args.timeout if args.timeout is not None else (plan.get("hard_timeout_s") or 300))
            auto_selected = not explicit
            ordered = list(admission_decision.get("ordered_candidates") or [])
            winner = plan.get("winner") or {}
            if auto_selected and plan.get("policy_mode") in ("guided", "manual"):
                source = winner.get("source")
                if (source == "pin_blocked_gate"
                        or (not winner.get("pair_id") and winner.get("pinned_unavailable_reason"))):
                    reason = winner.get("pinned_unavailable_reason") or "pin_blocked_gate"
                    print(f"agent-runtime: planned pin is unavailable ({reason}); refusing automatic substitution",
                          file=sys.stderr)
                    return 3
                if source in ("pin", "pin_fallback_cooldown", "pin_fallback_time_window") and winner.get("pair_id"):
                    pair_id = winner["pair_id"]
                    selected = next((c for c in ordered if c.get("pair_id") == pair_id), None)
                    if selected is None:
                        print(f"agent-runtime: planned winner '{pair_id}' is absent from the admission decision",
                              file=sys.stderr)
                        return 3
                    ordered = [selected] + [c for c in ordered if c is not selected]
            if explicit:
                aid, acfg, _ = _resolve_pin(reg_mod, reg_data, explicit, session_dir=args.session)
                chosen_agent = aid
                chosen_thinking = args.thinking or (warm[1] if warm else (
                    (pinned_meta or {}).get("thinking"))) or acfg.get("default_thinking") or ""
                chosen = next((c for c in ordered if c["agent_id"] == aid and
                               c.get("thinking", "") == chosen_thinking), None)
                if chosen is None:
                    ev = _effective_budget(budget_mod, reg_mod, routing_mod, reg_data, now)
                    rec = (ev.get("pools") or {}).get(acfg["pool"]) or {}
                    profile = routing_mod._resolve_agent_profile(
                        aid, acfg, agents, routing_mod._defaults()["agent_profiles"],
                        (routes.get(acfg.get("route")) or {}).get("adapter", ""),
                        getattr(reg_mod, "ADAPTER_CAPABILITIES", {}))
                    chosen = dict(rec, agent_id=aid, thinking=chosen_thinking,
                                  billing_mode=acfg.get("billing_mode") or budget_mod._billing_mode(acfg["pool"]),
                                  qw=profile.get("qw", 1.0))
                chosen = dict(chosen, _admission_spec=explicit)
                ordered = [chosen]
            if not ordered:
                print(f"agent-runtime: no eligible executor for role '{role}'", file=sys.stderr)
                return 3

            def admit(candidate, overflow):
                aid = candidate["agent_id"]
                acfg = agents.get(aid) or {}
                health = evaluate_runtime_health(
                    runs, outcomes, aid, role, acfg.get("model") or "", now=now, reg_mod=reg_mod)
                deg, hrs = health["degraded"], health["cooldown_hours_left"]
                if (deg and auto_selected) or health.get("recovery_probe_active"):
                    degraded_skipped.append(aid)
                    return {"admitted": False, "canonical_pool_id": candidate.get("canonical_pool_id", ""),
                            "reason": "degraded" if deg else "recovery_probe_active", "detail": str(hrs),
                            "reservation_id": None}
                probe = bool(health["recovery_probe_eligible"])
                estimate = candidate.get("estimated_window_usage")
                if estimate is None:
                    estimate = routing_mod.estimate_window_usage(candidate)
                trial = _admit_agent(
                    budget_mod, agents, candidate.get("_admission_spec") or aid, timeout_s, allow_overflow=overflow,
                    reg_mod=reg_mod, registry=reg_data,
                    estimated_usage=estimate, policy=run_policy, recovery_probe=probe, role=role,
                    session_dir=args.session)
                trial.update(recovery_probe=probe, estimated_window_usage=estimate)
                return trial

            primary = ordered[0]["agent_id"]
            overflow = []
            admission = None
            for candidate in ordered:
                admission = admit(candidate, not auto_selected)
                if admission["admitted"]:
                    chosen_agent = candidate["agent_id"]
                    chosen_thinking = args.thinking or candidate.get("thinking") or ""
                    break
                if admission["reason"] == "prefer_other_pool":
                    overflow.append(candidate)
            else:
                for candidate in overflow:
                    admission = admit(candidate, True)
                    if admission["admitted"]:
                        chosen_agent, chosen_thinking = candidate["agent_id"], candidate.get("thinking") or ""
                        break
            if not admission or not admission["admitted"]:
                print(f"agent-runtime: admission denied for {_admission_message(primary, admission or {})}"
                      f"{'; 24h-degraded: ' + ', '.join(degraded_skipped) if degraded_skipped else ''}", file=sys.stderr)
                return 3
            recovery_probe = admission.get("recovery_probe", False)
            if auto_selected and chosen_agent != primary:
                rerouted_from.append(primary)
                print(f"POOL_ADMISSION: rerouted to '{chosen_agent}'; deferred '{primary}'", file=sys.stderr)
            if args.agent:
                _emit_pin_notice(args, chosen_agent, admission)
    except (OSError, ValueError) as exc:
        print(f"agent-runtime: shared-pool admission unavailable: {exc}", file=sys.stderr)
        return 3

    run_id = f"r_{int(time.time())}_{secrets.token_hex(6)}"
    model_name = (agents.get(chosen_agent) or {}).get("model") or plan.get("model") or ""
    execution_spec = chosen_agent
    if explicit:
        _, resolved_cfg, model_name = _resolve_pin(reg_mod, reg_data, explicit, session_dir=args.session)
        original = agents.get(chosen_agent) or {}
        if any(resolved_cfg.get(key) != original.get(key) for key in ("route", "pool", "model")):
            execution_spec = explicit
    if args.session:
        sticky = {"policy": "explicit", "module_key": "", "sticky_dir": None, "slot_dir": None,
                  "lock_fd": None, "gen": 0, "reason": "", "turns": 0, "age_sec": 0}
    elif getattr(args, "fresh", False):
        sticky = {"policy": "stateless", "module_key": "", "sticky_dir": None, "slot_dir": None,
                  "lock_fd": None, "gen": 0, "reason": "", "turns": 0, "age_sec": 0}
    else:
        try:
            sticky = _prepare_sticky_slot(
                budget_mod, runs, outcomes, workspace, role, effective_specialty, args.owns or [],
                getattr(args, "module", None), chosen_agent, mode, model_name, reg_mod, agents, routes,
                workflow_id=_effective_workflow_id(budget_mod, workspace, workflow_flag))
        except Exception:
            sticky = {"policy": "stateless", "module_key": "", "sticky_dir": None, "slot_dir": None,
                      "lock_fd": None, "gen": 0, "reason": "", "turns": 0, "age_sec": 0}

    argv = _delegate_command(delegate_path, [
        execution_spec, "--role", role, "--role-source", "explicit",
        "--write" if mode == "write" else "--read-only",
        "-t", str(timeout_s), "-C", workspace,
    ])
    if not auto_selected:
        argv.append("--no-fallback")  # Explicit agents and resumed identities are never substituted.
    if timeout_is_planner:
        argv.append("--planner-budget")
    elif hard_timeout:
        argv.append("--hard-timeout")
    if effective_specialty:
        argv += ["--specialty", effective_specialty,
                 "--specialty-source", "explicit" if args.specialty else "policy"]
    if chosen_thinking:
        argv += ["--thinking", chosen_thinking]
    if args.session:
        argv += ["-s", args.session]
    elif sticky.get("sticky_dir"):
        argv += ["-s", sticky["sticky_dir"]]
    if args.label:
        argv += ["-L", args.label]
    if workflow_flag is not None:
        argv.append(f"--workflow={workflow_flag}")
    if complexity_tier:
        argv += ["--complexity-tier", complexity_tier]
    if owns_count is not None and concrete_owns_count > 0:
        argv += ["--owns-count", str(concrete_owns_count)]
    argv += ["--", prompt]

    child_env = dict(os.environ)
    child_env["AGY_RUN_ID"] = run_id
    child_env["AGY_POOL_RESERVATION_ID"] = admission["reservation_id"]
    if args.no_burn:
        child_env["AGY_NO_BURN"] = "1"
    # Tell the delegate this STATE_DIR was already judged here; never leak an outer run's marker.
    for key in ("AGY_STICKY_MANAGED", "AGY_SESSION_POLICY", "AGY_SESSION_ROTATE_REASON"):
        child_env.pop(key, None)
    if sticky.get("sticky_dir"):
        child_env["AGY_STICKY_MANAGED"] = "1"
        child_env["AGY_SESSION_POLICY"] = sticky["policy"]
        if sticky.get("reason"):
            child_env["AGY_SESSION_ROTATE_REASON"] = sticky["reason"]

    # agent-delegate.sh reports its FINAL identity here (it may fail over to a
    # different agent/run_id mid-flight); bind artifact + shadow + summary to it.
    result_fd, result_file = tempfile.mkstemp(prefix="agy-delegate-res-", suffix=".json")
    os.close(result_fd)
    os.unlink(result_file)
    child_env["AGY_DELEGATE_RESULT_FILE"] = result_file
    if IS_WINDOWS:
        child_env["PYTHONUTF8"] = "1"

    failed_over = False
    try:
        proc = _run_admitted(budget_mod, admission["reservation_id"], argv, child_env,
                             estimated_usage=admission.get("estimated_window_usage"))
        rc = proc.returncode
        try:
            if os.path.isfile(result_file):
                with open(result_file, "r", encoding="utf-8") as rf:
                    res = json.load(rf)
                if isinstance(res, dict):
                    if res.get("run_id"):
                        run_id = str(res["run_id"])
                    if res.get("agent_id"):
                        chosen_agent = str(res["agent_id"])
                    if "thinking" in res and res["thinking"] is not None:
                        chosen_thinking = str(res["thinking"]).strip()
                    failed_over = bool(res.get("failed_over"))
        except Exception:
            pass
        if sticky.get("slot_dir") and sticky.get("lock_fd") is not None and sticky.get("sticky_dir"):
            try:
                _record_sticky_result(sticky, workspace, role, model_name, rc, run_id, chosen_agent, failed_over)
            except Exception:
                pass
    finally:
        if sticky.get("lock_fd") is not None:
            try:
                fcntl.flock(sticky["lock_fd"], fcntl.LOCK_UN)
            except Exception:
                pass
            try:
                os.close(sticky["lock_fd"])
            except OSError:
                pass
            sticky["lock_fd"] = None
        try:
            os.unlink(result_file)
        except OSError:
            pass

    try:
        capture_artifact(
            workspace, args.owns or [], run_id, budget_mod,
            meta_extra={
                "role": role,
                "specialty": effective_specialty,
                "agent_id": chosen_agent,
                "thinking": chosen_thinking,
                "inspection_required": bool(plan.get("inspection_required")),
                "planned_inspector": (plan.get("inspector") or {}).get("pair_id") if isinstance(plan.get("inspector"), dict) else None,
                "label": args.label or "",
                "exit_code": rc,
                "recovery_probe": recovery_probe,
            },
        )
    except Exception:
        pass  # Optional telemetry must never replace the delegate's exit status.
    insp_pair = (plan.get("inspector") or {}).get("pair_id") if isinstance(plan.get("inspector"), dict) else None
    try:
        append_shadow_log(budget_mod, {
            "ev": "run",
            "run_id": run_id,
            "role": role,
            "specialty": effective_specialty,
            "planned_executor": plan.get("executor"),
            "actual_executor": f"{chosen_agent}:{chosen_thinking}",
            "planned_inspector": insp_pair,
            "inspection_required": bool(plan.get("inspection_required")),
            "degraded_skipped": degraded_skipped,
            "recovery_probe": recovery_probe,
            "exit_code": rc,
            "quota_handoff": rc == 75,
            "failed_over": failed_over,
            "outcome": None,
        })
    except Exception:
        pass

    # rc 75 = HANDOFF_REQUIRED from agent-delegate.sh: it already recorded
    # cooldown and attempted its single safe failover (or deliberately
    # refused it). Never double-retry here; surface quota_handoff clearly.
    summary = {
        "ok": rc == 0,
        "run_id": run_id,
        "role": role,
        "specialty": effective_specialty,
        "executor": f"{chosen_agent}:{chosen_thinking}",
        "exit_code": rc,
        "quota_handoff": rc == 75,
        "failed_over": failed_over,
        "recovery_probe": recovery_probe,
        "inspection_required": bool(plan.get("inspection_required")),
        "planned_inspector": insp_pair,
        "artifact_patch": budget_mod._run_artifact(run_id, "artifact.patch"),
        "inspect_cmd": f"{_cli_name()} inspect {run_id}" if (rc == 0 and plan.get("inspection_required")) else None,
        "session_policy": sticky.get("policy") or "stateless",
        "module_key": sticky.get("module_key") or "",
        "policy_version": plan.get("policy_version") or admission_decision.get("policy_version"),
        "decision_snapshot_id": admission_decision.get("snapshot_id") or plan.get("snapshot_id"),
        "planned_decision_snapshot_id": plan.get("snapshot_id"),
    }
    if rerouted_from:
        summary["admission_rerouted_from"] = rerouted_from
    if sticky.get("reason"):
        summary["session_rotate_reason"] = sticky["reason"]
    if str(summary["session_policy"]).startswith("sticky_"):
        sp = summary["session_policy"]
        if sp == "sticky_reuse":
            print(f"STICKY_SESSION: {sp} module={summary['module_key']} (turns={sticky.get('turns', 0)}, age={int(sticky.get('age_sec', 0)) // 60}m)", file=sys.stderr)
        elif sp == "sticky_rotated":
            print(f"STICKY_SESSION: {sp} module={summary['module_key']} reason={summary.get('session_rotate_reason', '')}", file=sys.stderr)
        else:
            print(f"STICKY_SESSION: {sp} module={summary['module_key']}", file=sys.stderr)
    if args.json:
        print(json.dumps(summary, ensure_ascii=False, allow_nan=False))
    else:
        print(f"RUN_ID: {run_id} ({chosen_agent}:{chosen_thinking} · role={role} · rc={rc})", file=sys.stderr)
        if rc == 75:
            print("QUOTA_HANDOFF: delegate exited 75 (HANDOFF_REQUIRED); do not retry — inspect diff/handoff and start a fresh session on the suggested fallback.", file=sys.stderr)
        if rc == 0 and plan.get("inspection_required"):
            print(f"INSPECT: {summary['inspect_cmd']}", file=sys.stderr)
    return rc


def cmd_inspect(
    args: argparse.Namespace,
    *,
    delegate_path: str = DELEGATE_SH,
    budget_mod=None,
    reg_mod=None,
    routing_mod=None,
) -> int:
    budget_mod = budget_mod or _load_sibling("agent-budget.py", "rt_budget")
    reg_mod = reg_mod or _load_sibling("agent-registry.py", "rt_reg")
    routing_mod = routing_mod or _load_sibling("agent-routing.py", "rt_routing")

    target_id = str(args.run_id or "").strip()
    if not budget_mod.valid_run_id(target_id):
        print(f"agent-runtime: invalid run_id '{target_id}'", file=sys.stderr)
        return 2

    now = time.time()
    runs = budget_mod.load_runs(limit=None, now=now)
    target = next((r for r in runs if r.get("run_id") == target_id), None)
    if target is None:
        print(f"agent-runtime: run '{target_id}' not found in ledger", file=sys.stderr)
        return 2
    if fleet_metrics.is_observation_only(target):
        print(f"agent-runtime: run '{target_id}' is observation-only (native telemetry) with no delegated artifact to inspect", file=sys.stderr)
        return 2
    if target.get("status") == "running" or target.get("exit_code") != 0:
        print(f"agent-runtime: run '{target_id}' did not finish cleanly (exit_code={target.get('exit_code')})", file=sys.stderr)
        return 2
    run_ts = target.get("ts")
    if isinstance(run_ts, (int, float)) and (now - run_ts) > INSPECT_MAX_AGE_SEC:
        print(f"agent-runtime: run '{target_id}' is older than 24h and expired for bound inspection", file=sys.stderr)
        return 2

    outcomes = budget_mod.load_outcomes()
    existing_out = outcomes.get(target_id)
    if isinstance(existing_out, dict) and existing_out.get("source") == "inspector":
        print(f"agent-runtime: run '{target_id}' was already inspected ({existing_out.get('label')})", file=sys.stderr)
        return 2

    meta_path = budget_mod._run_artifact(target_id, "artifact.json")
    patch_path = budget_mod._run_artifact(target_id, "artifact.patch")
    artifact_meta: Dict[str, Any] = {}
    if os.path.isfile(meta_path):
        try:
            with open(meta_path, "r", encoding="utf-8") as f:
                artifact_meta = json.load(f)
        except Exception:
            artifact_meta = {}
    drifted, drift_detail = check_artifact_drift(artifact_meta)
    if drifted:
        print(f"agent-runtime: WARNING workspace drifted since executor finished ({drift_detail}); proceeding with saved patch", file=sys.stderr)

    patch_text = ""
    if os.path.isfile(patch_path):
        with open(patch_path, "r", encoding="utf-8", errors="replace") as f:
            patch_text = f.read(MAX_PATCH_PROMPT_CHARS + 1)
        if len(patch_text) > MAX_PATCH_PROMPT_CHARS:
            patch_text = patch_text[:MAX_PATCH_PROMPT_CHARS] + "\n... [patch truncated]"

    # Select cross-family T4 verified-readonly reviewer (excluding executor's family).
    exec_agent = str(target.get("agent_id") or "")
    reg_data = reg_mod.load_registry(reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True))
    agents = reg_data.get("agents") or {}
    routes = reg_data.get("routes") or {}
    defaults = routing_mod._defaults()
    profiles = defaults.get("agent_profiles", {}) or {}
    adapter_caps = getattr(reg_mod, "ADAPTER_CAPS", getattr(reg_mod, "ADAPTER_CAPABILITIES", {})) or {}
    exec_cfg = agents.get(exec_agent) or {}
    exec_adapter = ((routes.get(exec_cfg.get("route")) or {}).get("adapter", ""))
    exec_profile = routing_mod._resolve_agent_profile(
        exec_agent, exec_cfg, agents, profiles, exec_adapter, adapter_caps)
    exec_family = (exec_profile or {}).get("family")
    if not exec_family or exec_family == "unknown":
        print(f"agent-runtime: cannot run cross-family blind-spot inspection: unknown executor family for '{exec_agent}'", file=sys.stderr)
        return 3
    reviewer = admission = None
    try:
        with budget_mod.reservation_transaction():
            now = time.time()
            runs, outcomes = budget_mod.load_runs(limit=None, now=now), budget_mod.load_outcomes()
            ev = routing_mod.evaluate_routing(
                budget_mod, reg_mod, simulate_no_burn=True, now=now, only_roles=["review"], timeout_budget_s=300)
            rev_policy = routing_mod.load_policy(reg_mod)
            reviewers = [c for c in ev["roles"]["review"]["decision"]["ordered_candidates"]
                         if c.get("family") != exec_family and (c.get("tier") or 0) >= 4
                         and (c.get("capabilities") or {}).get("readonly_verified")]
            for overflow in (False, True):
                for c in reviewers:
                    health = evaluate_runtime_health(
                        runs, outcomes, c["agent_id"], "review", c.get("model_identity") or "", now=now, reg_mod=reg_mod)
                    if health["degraded"] or health.get("recovery_probe_active"):
                        continue
                    admission = _admit_agent(
                        budget_mod, agents, c["agent_id"], 300, allow_overflow=overflow, policy=rev_policy,
                        estimated_usage=c.get("estimated_window_usage"),
                        recovery_probe=health["recovery_probe_eligible"], role="review")
                    if admission["admitted"]:
                        reviewer = c
                        break
                if reviewer is not None:
                    break
    except (OSError, ValueError) as exc:
        print(f"agent-runtime: shared-pool admission unavailable: {exc}", file=sys.stderr)
        return 3
    if reviewer is None:
        print(f"agent-runtime: no eligible cross-family T4 inspector admitted (executor family={exec_family})", file=sys.stderr)
        return 3

    ws = artifact_meta.get("workspace") or os.getcwd()
    owned = artifact_meta.get("owned_paths") or []
    review_prompt = (
        f"You are an independent cross-family inspector reviewing executor run `{target_id}` "
        f"(agent `{exec_agent}`, role `{normalize_role(target.get('role'))}`, label `{target.get('label') or ''}`).\n"
        f"Owned paths: {', '.join(owned) if owned else '(workspace diff)'}.\n"
        f"{'NOTE: Workspace has drifted since snapshot (' + drift_detail + '); judge the saved patch below.' if drifted else ''}\n\n"
        f"Saved patch:\n```diff\n{patch_text or '(empty diff)'}\n```\n\n"
        "Threat Model & Non-goals: Inspect ONLY correctness, security, or contract regressions inside the saved patch "
        "against realistic inputs; treat stylistic nits and unrequested speculative edge-case expansion outside the "
        "patch's scope as non-blocking.\n"
        "End your response with ONE fenced JSON verdict block:\n"
        "```json\n"
        "{\"verdict\": \"clean\" | \"rework\" | \"takeover\", "
        "\"findings\": [{\"severity\": \"blocking\" | \"major\" | \"minor\", \"location\": \"path:line\", \"summary\": \"...\"}]}\n"
        "```\n"
    )

    insp_run_id = f"r_{int(time.time())}_{secrets.token_hex(6)}"
    argv = _delegate_command(delegate_path, [
        reviewer["agent_id"], "--read-only", "--stateless", "--no-fallback",
        "--role", "review", "-t", "300", "--dynamic-timeout", "-C", ws, "-L", f"inspect {target_id}",
    ])
    if reviewer.get("thinking"):
        argv += ["--thinking", reviewer["thinking"]]
    argv += ["--", review_prompt]

    child_env = dict(os.environ)
    if IS_WINDOWS:
        child_env["PYTHONUTF8"] = "1"
    child_env["AGY_RUN_ID"] = insp_run_id
    child_env["AGY_POOL_RESERVATION_ID"] = admission["reservation_id"]
    proc = _run_admitted(budget_mod, admission["reservation_id"], argv, child_env, capture=True,
                         estimated_usage=reviewer.get("estimated_window_usage"))
    if proc.returncode != 0:
        if proc.stderr:
            sys.stderr.write(proc.stderr)
        print(f"agent-runtime: inspector failed (rc={proc.returncode}); no verdict recorded", file=sys.stderr)
        return proc.returncode

    parsed = parse_inspector_verdict(proc.stdout)
    verdict = parsed["verdict"]
    if verdict == "unrated":
        print(f"agent-runtime: inspector output lacked valid verdict JSON ({parsed['reason']}); left unrated", file=sys.stderr)
        return 4

    note = f"blocking={parsed['blocking_count']}" + (f"; drift: {drift_detail}" if drifted else "")
    budget_mod.record_outcome(
        target_id, verdict,
        task_id=str(target.get("task_id") or ""),
        source="inspector",
        note=note[:240],
        now=time.time(),
        inspector_run_id=insp_run_id,
        inspector_agent=reviewer["pair_id"],
    )
    append_shadow_log(budget_mod, {
        "ev": "inspect",
        "executor_run_id": target_id,
        "inspector_run_id": insp_run_id,
        "inspector": reviewer["pair_id"],
        "verdict": verdict,
        "raw_verdict": parsed["raw_verdict"],
        "blocking_count": parsed["blocking_count"],
        "drifted": drifted,
    })

    out = {
        "ok": verdict == "clean",
        "executor_run_id": target_id,
        "inspector_run_id": insp_run_id,
        "inspector": reviewer["pair_id"],
        "verdict": verdict,
        "blocking_count": parsed["blocking_count"],
        "findings": parsed["findings"],
        "drifted": drifted,
    }
    if args.json:
        print(json.dumps(out, ensure_ascii=False, allow_nan=False))
    else:
        print(f"VERDICT: {verdict} (inspector={reviewer['pair_id']} · blocking={parsed['blocking_count']}{' · DRIFT_WARN' if drifted else ''})")
        for f in parsed["findings"][:5]:
            print(f"  - [{f['severity']}] {f['location']}: {f['summary']}")
    return 0 if verdict == "clean" else 5


# ---------------------------------------------------------------------------
# Self-Tests (Deterministic, Zero Network / LLM Calls)
# ---------------------------------------------------------------------------

def run_self_tests() -> int:
    from unittest.mock import Mock, patch
    tests: List[Tuple[str, bool]] = []

    def check(name: str, ok: bool) -> None:
        tests.append((name, bool(ok)))

    win_prompt = 'inspect this patch:\n+& | %PATH% ^ "quoted"\n' + "x" * 9000
    original_cmd = ["npm-tool", "--inspect", win_prompt]
    native_cmd = [sys.executable, "-c", "import json, sys; print(json.dumps(sys.argv[1:]))",
                  "--inspect", win_prompt]
    with patch.dict(globals(), {"IS_WINDOWS": True}), \
            patch.object(fleet_compat, "resolve_windows_command", return_value=native_cmd) as resolve_cmd:
        native_result = _run_admitted(None, None, original_cmd, dict(os.environ), capture=True)
    check("Windows admitted spawn preserves the full native Node prefix and arbitrary prompt argv",
          native_result.returncode == 0 and json.loads(native_result.stdout) == original_cmd[1:]
          and native_result.args == native_cmd and resolve_cmd.call_args.args == (original_cmd,))

    now = 1800000000.0
    import io
    for state, lam in (("CONSERVE", 2.6), ("BURST_GUARDED", 1.49123)):
        expected = f"[fleet] pinned=sol pool=gpt-pi state={state} lambda={lam:.4f}. Running as pinned."
        check(f"U04: {state} pin notice is exactly the frozen facts-only line",
              format_explicit_pin_notice("sol", "gpt-pi", state, lam) == expected)
        pin_flags = ["pin-notice", "--agent", "sol", "--pool", "gpt-pi",
                     "--state", state, "--lambda", str(lam)]
        out, err = io.StringIO(), io.StringIO()
        with patch("sys.stdout", out), patch("sys.stderr", err):
            pin_rc = main(pin_flags)
        check(f"U04: {state} CLI emits one pre-run notice to stderr only",
              pin_rc == 0 and out.getvalue() == "" and err.getvalue() == expected + "\n")
        for flag, kwargs in (
            ("--json", {"json_mode": True}), ("--quiet", {"quiet": True}),
            ("--fleet-only", {"fleet_only": True}), ("--is-resume", {"is_resume": True}),
        ):
            out, err = io.StringIO(), io.StringIO()
            with patch("sys.stdout", out), patch("sys.stderr", err):
                suppressed_rc = main([*pin_flags, flag])
            check(f"U05: {state} notice is strictly suppressed under {flag}",
                  format_explicit_pin_notice("sol", "gpt-pi", state, lam, **kwargs) is None
                  and suppressed_rc == 0 and out.getvalue() == err.getvalue() == "")
    for turn in (0, 2, 3):
        check(f"U05: pin notice is absent on turn {turn}",
              format_explicit_pin_notice("sol", "gpt-pi", "CONSERVE", 2.6, turn=turn) is None)
    for state in ("NORMAL", "EXPIRING_SURPLUS", "COOLDOWN", "REJECTED", "DENIED", "UNAVAILABLE"):
        check(f"pin notice never claims acceptance for {state}",
              format_explicit_pin_notice("sol", "gpt-pi", state, 2.6) is None)
    for state in ("COOLDOWN", "REJECTED", "DENIED", "UNAVAILABLE"):
        out, err = io.StringIO(), io.StringIO()
        with patch("sys.stdout", out), patch("sys.stderr", err):
            denied_rc = main(["pin-notice", "--agent", "sol", "--pool", "gpt-pi",
                              "--state", state, "--lambda", "2.6"])
        check(f"rejected {state} pin receives an admission error rather than a successful notice",
              denied_rc == 3 and out.getvalue() == "" and "admission denied" in err.getvalue()
              and "Running as pinned" not in err.getvalue())

    # P0-1A/P1-E08: raw delegate tails survive argparse and infer the same role as the shell delegate.
    def captured_admit(tail, *prefix):
        seen = {}
        def capture(ns):
            seen.update(vars(ns))
            return 0
        with patch(__name__ + ".cmd_admit_pin", side_effect=capture):
            rc = main(["admit-pin", "--agent", "sol", *prefix, "--delegate-args", *tail])
        return rc, seen

    raw_tail = ["--write", "--", "--unknown-flag", "prompt -- --role scout"]
    raw_rc, raw_seen = captured_admit(raw_tail)
    check("P0-1A: admit-pin captures literal --, unknown flags and prompt text verbatim",
          raw_rc == 0 and raw_seen.get("delegate_args") == raw_tail
          and raw_seen.get("role") == "project-coding")
    role_cases = [
        ([], "review"),
        (["--quick"], "scout"),
        (["--write"], "project-coding"),
        (["--eng", "--quick", "--ephemeral"], "fast-task"),
        (["--write", "--read-only", "--quick"], "scout"),
    ]
    inferred_roles = [captured_admit(tail)[1].get("role") for tail, _ in role_cases]
    explicit_role = captured_admit(["--write"], "--role", "review")[1].get("role")
    check("P1-E08: omitted pin role follows write/eng, read-only and quick inference",
          inferred_roles == [expected for _, expected in role_cases] and explicit_role == "review")
    alias_role_cases = [
        (["--engineering", "--stateless"], "project-coding"),
        (["--preset", "engineering"], "project-coding"),
        (["--preset", "quick"], "scout"),
        (["--preset", "quick", "--write"], "fast-task"),
    ]
    check("P1-E08: admit-pin infers engineering/preset roles identically to agent-delegate.sh",
          [captured_admit(tail)[1].get("role") for tail, _ in alias_role_cases]
          == [expected for _, expected in alias_role_cases])

    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or (None if IS_WINDOWS else "/tmp")) as pin_td:
        fresh_dir = os.path.join(pin_td, "fresh")
        resumed_dir = os.path.join(pin_td, "resumed")
        sid_dir = os.path.join(pin_td, "sid")
        os.makedirs(fresh_dir)
        os.makedirs(resumed_dir)
        os.makedirs(sid_dir)
        with open(os.path.join(resumed_dir, "meta.json"), "w", encoding="utf-8") as stream:
            json.dump({"turns": 1}, stream)
        with open(os.path.join(sid_dir, "meta.json"), "w", encoding="utf-8") as stream:
            json.dump({"turns": 0, "session_id": "sid-prior"}, stream)
        resume_results = [captured_admit(["-s", path])[1].get("is_resume")
                          for path in (fresh_dir, resumed_dir, sid_dir)]
        notice_args = argparse.Namespace(
            json=False, quiet=False, fleet_only=False, is_resume=False, session=fresh_dir)
        admission = {"canonical_pool_id": "gpt-pi", "guard_state": "CONSERVE", "pool_lambda": 2.6}
        fresh_err = io.StringIO()
        with patch(__name__ + "._active_fleet_only", return_value=False), patch("sys.stderr", fresh_err):
            _emit_pin_notice(notice_args, "sol", admission)
        focused_err = io.StringIO()
        with patch(__name__ + "._active_fleet_only", return_value=True), patch("sys.stderr", focused_err):
            _emit_pin_notice(notice_args, "sol", admission)
        check("P1-U04: only real prior turns count as resume; a fresh -s still emits its CONSERVE notice",
              resume_results == [False, True, True]
              and fresh_err.getvalue() == format_explicit_pin_notice(
                  "sol", "gpt-pi", "CONSERVE", 2.6) + "\n")
        check("P1-U04: an automatically detected active /fleet only allowlist suppresses the pin notice",
              focused_err.getvalue() == "")

        lookup_calls = []
        def fake_lookup(registry, spec, **kwargs):
            lookup_calls.append(kwargs)
            return "sol", "omp", {"pool": "gpt-omp", "route": "omp"}, "model"
        fake_reg = argparse.Namespace(_lookup_agent=fake_lookup)
        fake_gate = argparse.Namespace(
            load_config=lambda: {},
            active_gate_rule=lambda cfg, conv_id=None: {"mode": "only", "agents": ["omp"]},
            resolve_gpt_primary=lambda cfg, conv_id=None: "omp")
        with patch.dict(os.environ, {"AGENT_DELEGATE_KIMI_ROUTE": "cli", "AGY_KIMI_ROUTE": "pi"}), \
                patch(__name__ + "._load_sibling", return_value=fake_gate):
            _resolve_pin(fake_reg, {}, "gpt")
        session_meta_dir = os.path.join(pin_td, "backend")
        os.makedirs(session_meta_dir)
        with open(os.path.join(session_meta_dir, "meta.json"), "w", encoding="utf-8") as stream:
            json.dump({"backend": "pi"}, stream)
        with patch.dict(os.environ, {"AGENT_DELEGATE_GPT_PRIMARY": "omp"}):
            _resolve_pin(fake_reg, {}, "gpt", session_dir=session_meta_dir)
        with patch.dict(os.environ, {"AGY_GPT_PRIMARY": "omp", "AGY_KIMI_ROUTE": "cli"}) as env:
            env.pop("AGENT_DELEGATE_GPT_PRIMARY", None)
            env.pop("AGENT_DELEGATE_KIMI_ROUTE", None)
            with patch(__name__ + "._load_sibling", side_effect=OSError("gate unavailable")):
                _resolve_pin(fake_reg, {}, "gpt")
        with patch.dict(os.environ, {"AGENT_DELEGATE_GPT_PRIMARY": "omp", "AGENT_DELEGATE_KIMI_ROUTE": "cli"}):
            with patch(__name__ + "._load_sibling", side_effect=OSError("gate unavailable")):
                _resolve_pin(fake_reg, {}, "gpt")
        check("P0-1B: pin routes prefer AGENT_DELEGATE_* and resolve active GPT backend through fleet-gate",
              lookup_calls[0]["kimi_route"] == "cli" and lookup_calls[0]["gpt_primary"] == "omp")
        check("P0-1B: pinned session backend outranks gate/env and legacy AGY_* vars are ignored",
              lookup_calls[1]["gpt_primary"] == "pi" and lookup_calls[2]["gpt_primary"] == "pi"
              and lookup_calls[2]["kimi_route"] == "pi" and lookup_calls[3]["gpt_primary"] == "omp"
              and lookup_calls[3]["kimi_route"] == "cli")

    check("L4 E08: orphaned start rows classified lost never occupy the recovery probe",
          not has_active_recovery_probe([{"ev": "start", "status": "lost", "exit_class": "lost"}])
          and has_active_recovery_probe([{"ev": "start", "status": "running"}]))
    # 1. is_auto_degraded tests
    runs = [
        {"run_id": "r_1", "agent_id": "spark", "role": "write", "model": "muse-spark-1.3", "ts": now - 3600, "exit_code": 0, "exit_class": "ok"},
        {"run_id": "r_2", "agent_id": "spark", "role": "project-coding", "model": "muse-spark-1.3", "ts": now - 1800, "exit_code": 0, "exit_class": "ok"},
        {"run_id": "r_3", "agent_id": "spark", "role": "project-coding", "model": "muse-spark-1.3", "ts": now - 900, "exit_code": 0, "exit_class": "ok"},
        {"run_id": "r_4", "agent_id": "spark", "role": "project-coding", "model": "muse-spark-1.3", "ts": now - 600, "exit_code": 75, "quota_hit": True},
        {"run_id": "r_5", "agent_id": "spark", "role": "project-coding", "model": "muse-spark-1.3", "ts": now - 300, "exit_code": 142, "exit_class": "timeout_active"},
    ]
    outcomes = {
        "r_1": {"label": "rework", "source": "inspector"},
        "r_2": {"label": "fail", "source": "user"},
    }
    deg1, hrs1 = is_auto_degraded(runs, outcomes, "spark", "project-coding", "muse-spark-1.3", now=now)
    deg_old, _ = is_auto_degraded(runs, outcomes, "spark", "project-coding", "muse-spark-1.3", now=now + 90000)
    deg_new_model, _ = is_auto_degraded(runs, outcomes, "spark", "project-coding", "muse-spark-2.0", now=now)
    check("is_auto_degraded requires five applicable rows and three failures; two rated bad artifacts are insufficient",
          deg1 is False and hrs1 == 0.0)
    check("is_auto_degraded remains healthy after 24h and isolates upgraded model identities",
          deg_old is False and deg_new_model is False)

    # 1b. All three real active clip classes are neutral; hard failures still degrade.
    def deg_rows(prefix, classes, code, first_age=300):
        return [{"run_id": f"{prefix}_{i}", "agent_id": "spark", "role": "project-coding", "model": "muse-spark-1.3",
                 "ts": now - first_age - 100 * i, "exit_code": code, "exit_class": cls} for i, cls in enumerate(classes)]

    clip_classes = ["timeout_working", "timeout_generating", "timeout_in_tool"]
    clip_results = {}
    for clip_cls in clip_classes:
        clip_rows = deg_rows(clip_cls, [clip_cls] * 3, 142)
        # A copied ledger auto-exit "fail" label is not a trusted quality rating either.
        clip_outcomes = {r["run_id"]: {"label": "fail", "source": "auto-exit"} for r in clip_rows}
        clip_results[clip_cls] = is_auto_degraded(clip_rows, clip_outcomes, "spark", "project-coding", "muse-spark-1.3", now=now)
    mixed_clip_res = is_auto_degraded(deg_rows("mixed", clip_classes * 2, 142), {}, "spark", "project-coding", "muse-spark-1.3", now=now)
    check("is_auto_degraded treats timeout_working, timeout_generating and timeout_in_tool as neutral (no 24h degradation)",
          set(clip_results) == set(clip_classes) and all(res == (False, 0.0) for res in clip_results.values())
          and mixed_clip_res == (False, 0.0))

    hard_results = {
        hard_cls: is_auto_degraded(deg_rows(hard_cls, [hard_cls] * 2, hard_code), {}, "spark", "project-coding", "muse-spark-1.3", now=now)
        for hard_cls, hard_code in (("timeout_stalled", 142), ("error", 1))
    }
    # Newer neutral clips must neither count as bad nor displace the older hard failures.
    interleaved = (deg_rows("hard_old", ["error"], 1, first_age=3000)
                   + deg_rows("clip_new", clip_classes, 142, first_age=600)
                   + deg_rows("hard_new", ["timeout_stalled"], 142, first_age=300))
    interleaved_res = is_auto_degraded(interleaved, {}, "spark", "project-coding", "muse-spark-1.3", now=now)
    single_hard_res = is_auto_degraded(
        deg_rows("hard_one", ["error"], 1, first_age=3000) + deg_rows("clip_one", clip_classes, 142, first_age=600),
        {}, "spark", "project-coding", "muse-spark-1.3", now=now)
    check("two timeout_stalled/error rows alone cannot degrade; clips remain excluded",
          all(res == (False, 0.0) for res in hard_results.values())
          and interleaved_res == (False, 0.0) and single_hard_res == (False, 0.0))

    # 1c. Neutral exits (killed/canceled/cancelled/quota) with nonzero wrapper codes never degrade an agent,
    # whether or not a copied ledger "auto-exit fail" label is present; trusted user ratings still count.
    neutral_specs = [("killed", 137), ("killed", -9), ("canceled", 130), ("canceled", 1), ("cancelled", 143), ("quota", 1)]
    neutral_rows = [
        {"run_id": f"neutral_{i}", "agent_id": "spark", "role": "project-coding", "model": "muse-spark-1.3",
         "ts": now - 300 - 100 * i, "exit_code": code, "exit_class": cls}
        for i, (cls, code) in enumerate(neutral_specs)
    ]
    neutral_auto = {r["run_id"]: {"label": "fail", "source": "auto-exit"} for r in neutral_rows}
    neutral_labeled = is_auto_degraded(neutral_rows, neutral_auto, "spark", "project-coding", "muse-spark-1.3", now=now)
    neutral_bare = is_auto_degraded(neutral_rows, {}, "spark", "project-coding", "muse-spark-1.3", now=now)
    neutral_kinds = {fleet_metrics.classify_exit_kind(r) for r in neutral_rows}
    old_hard_plus_neutral = is_auto_degraded(
        deg_rows("hard_solo", ["error"], 1, first_age=3000) + neutral_rows,
        neutral_auto, "spark", "project-coding", "muse-spark-1.3", now=now)
    check("is_auto_degraded treats killed/canceled/cancelled/quota nonzero exits as neutral, never 24h-degrading",
          neutral_kinds == {"neutral"} and neutral_labeled == (False, 0.0) and neutral_bare == (False, 0.0)
          and old_hard_plus_neutral == (False, 0.0))
    user_fail_neutral = is_auto_degraded(
        neutral_rows[:2], {r["run_id"]: {"label": "fail", "source": "user"} for r in neutral_rows[:2]},
        "spark", "project-coding", "muse-spark-1.3", now=now)
    check("trusted ratings on neutral exits remain outside artifact-quality health",
          user_fail_neutral == (False, 0.0))

    # 1d. 24h window needs two failures *inside* 24h: a week-old failure plus one fresh failure is not degraded.
    week_old = deg_rows("week_old", ["error"], 1, first_age=7 * 86400)
    fresh_one = deg_rows("fresh_one", ["error"], 1, first_age=3600)
    stale_pair = is_auto_degraded(week_old + fresh_one, {}, "spark", "project-coding", "muse-spark-1.3", now=now)
    trusted_stale_pair = is_auto_degraded(
        deg_rows("t_old", ["ok"], 0, first_age=7 * 86400) + deg_rows("t_new", ["ok"], 0, first_age=3600),
        {"t_old_0": {"label": "fail", "source": "user"}, "t_new_0": {"label": "fail", "source": "inspector"}},
        "spark", "project-coding", "muse-spark-1.3", now=now)
    fresh_pair = is_auto_degraded(week_old + fresh_one + deg_rows("fresh_two", ["error"], 1, first_age=7200),
                                  {}, "spark", "project-coding", "muse-spark-1.3", now=now)
    check("is_auto_degraded ignores 1 failure 7d ago + 1 failure 1h ago (needs 2 failures within 24h)",
          stale_pair == (False, 0.0) and trusted_stale_pair == (False, 0.0))
    check("three total execution failures still do not meet the five-observation minimum",
          fresh_pair == (False, 0.0))

    # 1e. Cooldown remaining tracks the SECOND-most-recent failure: eligibility recovers the moment the older
    # of the two ages out of the 24h window, not when the newest one does.
    spread_rows = (deg_rows("spread_old", ["error"], 1, first_age=23 * 3600)
                   + deg_rows("spread_new", ["error"], 1, first_age=3600))
    spread_res = is_auto_degraded(spread_rows, {}, "spark", "project-coding", "muse-spark-1.3", now=now)
    spread_after = is_auto_degraded(spread_rows, {}, "spark", "project-coding", "muse-spark-1.3", now=now + 3601)
    triple_rows = spread_rows + deg_rows("spread_mid", ["error"], 1, first_age=12 * 3600)
    triple_res = is_auto_degraded(triple_rows, {}, "spark", "project-coding", "muse-spark-1.3", now=now)
    check("two or three failures without five applicable observations never start a cooldown",
          spread_res == (False, 0.0) and spread_after == (False, 0.0)
          and triple_res == (False, 0.0))

    # 1f. Observation-only native rows never degrade, even as hard failures / trusted fails.
    native_bad = [
        {"run_id": "nat_1", "agent_id": "spark", "role": "project-coding", "model": "muse-spark-1.3",
         "adapter": "agy-native", "ts": now - 300, "exit_code": 1, "exit_class": "error"},
        {"run_id": "nat_2", "agent_id": "spark", "role": "project-coding", "model": "muse-spark-1.3",
         "adapter": "agy-native", "ts": now - 400, "exit_code": 1, "exit_class": "error"},
        {"run_id": "nat_3", "agent_id": "spark", "role": "project-coding", "model": "muse-spark-1.3",
         "telemetry_only": True, "ts": now - 500, "exit_code": 1, "exit_class": "error"},
        {"run_id": "nat_4", "agent_id": "spark", "role": "project-coding", "model": "muse-spark-1.3",
         "adapter": "agy-native", "ts": now - 600, "exit_code": 130, "exit_class": "cancelled"},
    ]
    native_outcomes = {r["run_id"]: {"label": "fail", "source": "user"} for r in native_bad}
    check("runtime degradation ignores native failures",
          is_auto_degraded(native_bad, native_outcomes, "spark", "project-coding", "muse-spark-1.3", now=now) == (False, 0.0)
          and is_auto_degraded(runs + native_bad, {**outcomes, **native_outcomes}, "spark", "project-coding", "muse-spark-1.3", now=now) == (deg1, hrs1))

    # 1g. Frozen five-run/three-failure reducer, early healing and HALF_OPEN probes.
    def frozen_rows(prefix, classes):
        return [{"run_id": f"{prefix}_{i}", "agent_id": "spark", "role": "project-coding",
                 "model": "muse-spark-1.3", "ts": now - 1000 + i, "exit_class": cls,
                 "exit_code": 0 if cls == "ok" else 1} for i, cls in enumerate(classes)]

    frozen = frozen_rows("frozen", ["ok", "ok", "error", "error", "error"])
    frozen_health = evaluate_runtime_health(frozen, {}, "spark", "project-coding", "muse-spark-1.3", now=now)
    frozen_repeat = evaluate_runtime_health(frozen, {}, "spark", "project-coding", "muse-spark-1.3", now=now + 3600)
    check("shared runtime reducer triggers only on 3 bad among 5 applicable executions and anchors cooldown",
          frozen_health["exec_degraded"] and not frozen_health["qual_degraded"]
          and frozen_health["exec_recent_n"] == 5 and frozen_health["exec_recent_bad"] == 3
          and 23 < frozen_health["cooldown_hours_left"] <= 24
          and frozen_repeat["cooldown_hours_left"] < frozen_health["cooldown_hours_left"])
    early_rows = frozen + frozen_rows("early", ["ok", "ok"])
    for i, row in enumerate(early_rows[-2:]):
        row["ts"] = now - 100 + i
    check("two consecutive unrated OK executions heal execution degradation early",
          evaluate_runtime_health(early_rows, {}, "spark", "project-coding", "muse-spark-1.3", now=now)["health_state"] == "healthy")
    expired = now + 86401
    half_open = evaluate_runtime_health(frozen, {}, "spark", "project-coding", "muse-spark-1.3", now=expired)
    success_probe = dict(frozen_rows("probe_ok", ["ok"])[0], ts=expired)
    failed_probe = dict(frozen_rows("probe_bad", ["error"])[0], ts=expired)
    neutral_probe = dict(frozen_rows("probe_neutral", ["network"])[0], ts=expired)
    healed = evaluate_runtime_health(frozen + [success_probe], {}, "spark", "project-coding", "muse-spark-1.3", now=expired)
    refailed = evaluate_runtime_health(frozen + [failed_probe], {}, "spark", "project-coding", "muse-spark-1.3", now=expired)
    infra_probe = evaluate_runtime_health(frozen + [neutral_probe], {}, "spark", "project-coding", "muse-spark-1.3", now=expired)
    check("E07: post-expiry runtime health is half_open; success heals, failure re-degrades, infra stays neutral",
          half_open["health_state"] == "half_open" and half_open["recovery_probe_eligible"]
          and not half_open["degraded"] and healed["health_state"] == "healthy"
          and refailed["health_state"] == "degraded" and refailed["cooldown_hours_left"] == 24.0
          and infra_probe["health_state"] == "half_open" and infra_probe["recovery_probe_eligible"])
    active_probe = dict(success_probe, ev="start", exit_class="running", exit_code=None, status="running")
    busy = evaluate_runtime_health(frozen + [active_probe], {}, "spark", "project-coding", "muse-spark-1.3", now=expired)
    check("E08: concurrent HALF_OPEN requests admit at most one active recovery probe",
          half_open["recovery_probe_eligible"] and busy["recovery_probe_active"]
          and not busy["recovery_probe_eligible"]
          and sum((half_open["recovery_probe_eligible"], busy["recovery_probe_eligible"])) == 1)
    quality_rows = frozen_rows("qual", ["ok"] * 5)
    quality_outcomes = {row["run_id"]: {"label": label, "source": "user"}
                        for row, label in zip(quality_rows, ("fail", "rework", "clean", "takeover", "fail"))}
    quality_health = evaluate_runtime_health(quality_rows, quality_outcomes, "spark", "project-coding", "muse-spark-1.3", now=now)
    unrated_new = dict(frozen_rows("unrated_quality_probe", ["ok"])[0], ts=now)
    quality_after_unrated = evaluate_runtime_health(
        quality_rows + [unrated_new], quality_outcomes, "spark", "project-coding", "muse-spark-1.3", now=now)
    check("E06/E09: rated bad OK affects quality only; an unrated OK cannot heal quality or invent a rating",
          quality_health["qual_degraded"] and not quality_health["exec_degraded"]
          and quality_after_unrated["qual_degraded"] and quality_after_unrated["qual_recent_n"] == 5
          and quality_after_unrated["exec_recent_bad"] == 0)

    # 2. parse_inspector_verdict tests
    v_last = parse_inspector_verdict('Example:\n```json\n{"verdict":"rework","findings":[]}\n```\nFinal:\n```json\n{"verdict":"rework","findings":[{"severity":"major","location":"a.py:12","summary":"race"}]}\n```')
    v_minor = parse_inspector_verdict('```json\n{"verdict":"rework","findings":[{"severity":"minor","location":"a.py:1","summary":"nit"}]}\n```')
    v_bad = parse_inspector_verdict("Looks okay to me without JSON")
    v_take = parse_inspector_verdict('```json\n{"verdict":"takeover","findings":[{"severity":"blocking","location":"b.py:9","summary":"broken"}]}\n```')
    check("verdict parser picks last fenced block and counts blocking/major with location",
          v_last["verdict"] == "rework" and v_last["blocking_count"] == 1)
    check("minor-only rework downgrades cleanly to clean",
          v_minor["verdict"] == "clean" and v_minor["reason"] == "downgraded_minor_only")
    check("malformed inspector output returns unrated, never clean",
          v_bad["verdict"] == "unrated" and v_take["verdict"] == "takeover")

    # 3. End-to-end mocked git artifact + drift + cmd_run + cmd_inspect
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or (None if IS_WINDOWS else "/tmp")) as td:
        repo = os.path.join(td, "repo")
        bdir = os.path.join(td, "budget")
        reg_path = os.path.join(td, "agents.json")
        rt_path = os.path.join(td, "routing.json")
        gate_path = os.path.join(td, "gate.json")
        os.makedirs(repo)
        os.makedirs(bdir)
        subprocess.run(["git", "-C", repo, "init", "-q"], check=True)
        subprocess.run(["git", "-C", repo, "config", "user.email", "t@example.com"], check=True)
        subprocess.run(["git", "-C", repo, "config", "user.name", "T"], check=True)
        with open(os.path.join(repo, "app.py"), "w") as f:
            f.write("x = 1\n")
        subprocess.run(["git", "-C", repo, "add", "app.py"], check=True)
        subprocess.run(["git", "-C", repo, "commit", "-q", "-m", "init"], check=True)

        example = os.path.join(SCRIPT_DIR, "..", "defaults", "agents.example.json")
        with open(example) as sf, open(reg_path, "w") as df:
            df.write(sf.read())
        with open(os.path.join(bdir, "snapshot.json"), "w") as f:
            json.dump({
                "version": 1, "collected_at": now - 10,
                "pools": {
                    "gpt-pi": {"pool": "gpt-pi", "conf": "high", "weekly_rem_pct": 80.0, "weekly_resets_at": now + 36000, "window_5h_rem_pct": 90.0, "exhausted": False},
                    "claude": {"pool": "claude", "conf": "high", "weekly_rem_pct": 85.0, "weekly_resets_at": now + 120000, "window_5h_rem_pct": 90.0, "exhausted": False},
                }, "errors": {},
            }, f)

        # Stub delegate script: mutates app.py on --write, emits JSON verdict on --role review
        stub = os.path.join(td, "stub-delegate.py")
        with open(stub, "w") as f:
            f.write(
                "#!/usr/bin/env python3\n"
                "import json, os, sys, time\n"
                "args = sys.argv[1:]\n"
                "bdir = os.environ['AGY_BUDGET_DIR']\n"
                "run_id = os.environ.get('AGY_RUN_ID', 'r_stub')\n"
                "agent = args[0]\n"
                "role = args[args.index('--role') + 1] if '--role' in args else 'project-coding'\n"
                "ws = args[args.index('-C') + 1] if '-C' in args else os.getcwd()\n"
                "if '--write' in args:\n"
                "    with open(os.path.join(ws, 'app.py'), 'w') as fp: fp.write('x = 2\\n')\n"
                "    with open(os.path.join(ws, 'new.txt'), 'w') as fp: fp.write('hello\\n')\n"
                "    rec = {'ev': 'end', 'version': 2, 'run_id': run_id, 'task_id': run_id, 'ts': time.time(),\n"
                "           'agent_id': agent, 'pool': 'gpt-pi', 'adapter': 'pi', 'model': 'openai-codex/gpt-6.1-sol',\n"
                "           'thinking': 'xhigh', 'role': role, 'mode': 'write', 'exit_code': 0, 'exit_class': 'ok', 'duration_s': 12}\n"
                "    with open(os.path.join(bdir, 'ledger.jsonl'), 'a') as lf: lf.write(json.dumps(rec) + '\\n')\n"
                "    print('WROTE_OK')\n"
                "else:\n"
                "    print('Review done.\\n```json\\n{\"verdict\":\"clean\",\"findings\":[]}\\n```')\n"
            )
        os.chmod(stub, 0o755)

        env_patch = {
            "AGY_BUDGET_DIR": bdir, "AGY_AGENTS_REGISTRY": reg_path, 'AGENT_DELEGATE_DEPTH': '0',
            "AGY_ROUTING_CONFIG": rt_path, "AGY_FLEET_CONFIG": gate_path,
            "AGY_PRICES_FILE": os.path.join(SCRIPT_DIR, "..", "defaults", "prices.json"),
        }
        with patch.dict(os.environ, env_patch):
            bmod = _load_sibling("agent-budget.py", "rt_test_budget")
            rmod = _load_sibling("agent-registry.py", "rt_test_reg")
            rtmod = _load_sibling("agent-routing.py", "rt_test_routing")

            # Run cmd_run
            run_ns = argparse.Namespace(
                role="project-coding", specialty="backend-systems", owns=["app.py", "new.txt"],
                agent="sol", thinking="xhigh", session=None, dir=repo, label="test-run",
                timeout=120, no_burn=False, json=True, prompt=["Update", "app.py"],
            )
            import io
            buf = io.StringIO()
            with open(gate_path, "w", encoding="utf-8") as stream:
                json.dump({"only_agents": {"agents": ["pi"], "expires_at": None}}, stream)
            with patch("sys.stdout", buf), patch.dict(os.environ, {"AGY_FLEET_CLI_NAME": "yf"}):
                rc_run = cmd_run(run_ns, delegate_path=stub, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            os.unlink(gate_path)
            run_out = json.loads(buf.getvalue().strip().splitlines()[-1])
            rid = run_out["run_id"]
            check("cmd_run JSON inspection hint uses the active yf launcher",
                  rc_run == 0 and run_out["inspection_required"]
                  and run_out["inspect_cmd"] == f"yf inspect {rid}")
            art_meta = json.load(open(bmod._run_artifact(rid, "artifact.json")))
            art_patch = open(bmod._run_artifact(rid, "artifact.patch")).read()
            check("cmd_run captures owned-path git diff + untracked hash and logs shadow plan",
                  rc_run == 0 and "+x = 2" in art_patch and "new.txt" in art_meta["file_hashes"]
                  and os.path.isfile(os.path.join(bdir, SHADOW_LOG_NAME)))

            def shadow_runs(target_run_id):
                with open(os.path.join(bdir, SHADOW_LOG_NAME), "r", encoding="utf-8") as shadow_fh:
                    records = [json.loads(ln) for ln in shadow_fh.read().splitlines() if ln.strip()]
                return [r for r in records if r.get("ev") == "run" and r.get("run_id") == target_run_id]

            shadow_flag = shadow_runs(rid)
            check("cmd_run persists the --specialty flag as effective_specialty in artifact meta, shadow record and summary",
                  art_meta.get("specialty") == "backend-systems" and run_out.get("specialty") == "backend-systems"
                  and len(shadow_flag) == 1 and shadow_flag[0].get("specialty") == "backend-systems")

            with open(os.path.join(repo, '..notes'), 'w') as stream:
                stream.write('owned hidden file\n')
            hidden_artifact = capture_artifact(repo, ['..notes', '../outside'], 'r_hidden_path', bmod)
            check('artifact ownership retains names beginning with two dots but rejects parent traversal',
                  hidden_artifact['owned_paths'] == ['..notes']
                  and '..notes' in hidden_artifact['file_hashes'])

            # Mutate file to trigger drift warning (must NOT refuse inspection!)
            with open(os.path.join(repo, "app.py"), "w") as f:
                f.write("x = 3\n")
            drifted, detail = check_artifact_drift(art_meta)
            check("check_artifact_drift detects post-run workspace edits cleanly", drifted and bool(detail))

            insp_ns = argparse.Namespace(run_id=rid, json=True)
            buf2 = io.StringIO()
            with patch("sys.stdout", buf2):
                rc_insp = cmd_inspect(insp_ns, delegate_path=stub, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            insp_out = json.loads(buf2.getvalue().strip())
            outs = bmod.load_outcomes()
            check("cmd_inspect warns on drift, records trusted in-process inspector verdict, and succeeds",
                  rc_insp == 0 and insp_out["verdict"] == "clean" and insp_out["drifted"] is True
                  and outs.get(rid, {}).get("source") == "inspector" and outs.get(rid, {}).get("label") == "clean")

            # Duplicate inspection must be rejected
            rc_dup = cmd_inspect(insp_ns, delegate_path=stub, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            check("duplicate cmd_inspect on already-inspected run is refused", rc_dup == 2)

            # Observation-only native runs have no delegated artifact: reject cleanly.
            rid_native = "r_test_native_001"
            with open(os.path.join(bdir, "ledger.jsonl"), "a") as lf:
                lf.write(json.dumps({"ev": "end", "version": 2, "run_id": rid_native, "task_id": rid_native,
                                     "ts": time.time(), "agent_id": "sol", "pool": "gpt-pi", "adapter": "agy-native",
                                     "model": "openai-codex/gpt-6.1-sol", "thinking": "xhigh",
                                     "role": "project-coding", "mode": "write",
                                     "exit_code": 0, "exit_class": "ok", "duration_s": 5}) + "\n")
            rc_native = cmd_inspect(argparse.Namespace(run_id=rid_native, json=True),
                                    delegate_path=stub, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            check("cmd_inspect rejects observation-only native run with no delegated artifact", rc_native == 2)

            # rc 75 quota handoff: summary flags it and delegate is not retried
            stub75 = os.path.join(td, "stub75.py")
            count75 = os.path.join(td, "count75.txt")
            with open(stub75, "w") as f:
                f.write("#!/usr/bin/env python3\nimport os, sys\np=os.path.join(os.path.dirname(os.path.abspath(__file__)), 'count75.txt')\nopen(p, 'a').write('x\\n')\nprint('quota handoff', file=sys.stderr)\nsys.exit(75)\n")
            os.chmod(stub75, 0o755)
            run75_ns = argparse.Namespace(
                role="project-coding", specialty=None, owns=[], agent="sol", thinking="xhigh",
                session=None, dir=repo, label="quota-test", timeout=60, no_burn=False, json=True,
                prompt=["Do", "work"],
            )
            buf75 = io.StringIO()
            with patch("sys.stdout", buf75):
                rc75 = cmd_run(run75_ns, delegate_path=stub75, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            out75 = json.loads(buf75.getvalue().strip().splitlines()[-1])
            n75 = len(open(count75).read().strip().splitlines()) if os.path.isfile(count75) else 0
            check("aw run rc 75 reports quota_handoff true without double-retry",
                  rc75 == 75 and out75.get("quota_handoff") is True and out75.get("exit_code") == 75 and n75 == 1)

            telemetry_buf = io.StringIO()
            with patch('sys.stdout', telemetry_buf), patch.dict(globals(), {
                    'capture_artifact': Mock(side_effect=OSError('disk full')),
                    'append_shadow_log': Mock(side_effect=OSError('disk full'))}):
                telemetry_rc = cmd_run(run75_ns, delegate_path=stub75, budget_mod=bmod,
                                       reg_mod=rmod, routing_mod=rtmod)
                telemetry_called = capture_artifact.called and append_shadow_log.called
            check('artifact and shadow-log failures preserve the delegate exit code and JSON summary',
                  telemetry_called and telemetry_rc == 75
                  and json.loads(telemetry_buf.getvalue().strip().splitlines()[-1])['exit_code'] == 75)

            # Test A: delegate failover result file rebinds artifact + shadow + summary
            stub_fo = os.path.join(td, "stub-failover.py")
            with open(stub_fo, "w") as f:
                f.write(
                    "#!/usr/bin/env python3\n"
                    "import json, os, secrets, sys, time\n"
                    "args = sys.argv[1:]\n"
                    "bdir = os.environ['AGY_BUDGET_DIR']\n"
                    "agent = args[0]\n"
                    "role = args[args.index('--role') + 1] if '--role' in args else 'project-coding'\n"
                    "ws = args[args.index('-C') + 1] if '-C' in args else os.getcwd()\n"
                    "if '--write' in args:\n"
                    "    new_id = 'r_fb_%s' % secrets.token_hex(6)\n"
                    "    with open(os.path.join(ws, 'app.py'), 'w') as fp: fp.write('x = 4\\n')\n"
                    "    rec = {'ev': 'end', 'version': 2, 'run_id': new_id, 'task_id': new_id, 'ts': time.time(),\n"
                    "           'agent_id': 'wonder', 'pool': 'muse', 'adapter': 'muse', 'model': 'muse-wonder-1.0',\n"
                    "           'thinking': 'max', 'role': role, 'mode': 'write', 'exit_code': 0, 'exit_class': 'ok', 'duration_s': 9}\n"
                    "    with open(os.path.join(bdir, 'ledger.jsonl'), 'a') as lf: lf.write(json.dumps(rec) + '\\n')\n"
                    "    res_path = os.environ.get('AGY_DELEGATE_RESULT_FILE')\n"
                    "    if res_path:\n"
                    "        with open(res_path, 'w') as rf:\n"
                    "            json.dump({'run_id': new_id, 'agent_id': 'wonder', 'pool': 'muse',\n"
                    "                       'thinking': 'max', 'model': 'muse-wonder-1.0',\n"
                    "                       'failed_over': True, 'exit_code': 0}, rf)\n"
                    "    print('WROTE_OK_FAILOVER')\n"
                    "else:\n"
                    "    print('Review done.\\n```json\\n{\"verdict\":\"clean\",\"findings\":[]}\\n```')\n"
                )
            os.chmod(stub_fo, 0o755)
            run_fo_ns = argparse.Namespace(
                role="project-coding", specialty=None, owns=["app.py"],
                agent="sol", thinking="xhigh", session=None, dir=repo, label="failover-test",
                timeout=120, no_burn=False, json=True, prompt=["Do", "work"],
            )
            buf_fo = io.StringIO()
            with patch("sys.stdout", buf_fo):
                rc_fo = cmd_run(run_fo_ns, delegate_path=stub_fo, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            out_fo = json.loads(buf_fo.getvalue().strip().splitlines()[-1])
            rid_fo = out_fo.get("run_id") or ""
            art_fo = json.load(open(bmod._run_artifact(rid_fo, "artifact.json"))) if rid_fo else {}
            shadow_fo = [json.loads(ln) for ln in open(os.path.join(bdir, SHADOW_LOG_NAME)).read().splitlines() if ln.strip()]
            shadow_fo = [r for r in shadow_fo if r.get("run_id") == rid_fo]
            insp_fo_ns = argparse.Namespace(run_id=rid_fo, json=True)
            buf_fo2 = io.StringIO()
            with patch("sys.stdout", buf_fo2):
                rc_fo_insp = cmd_inspect(insp_fo_ns, delegate_path=stub_fo, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            insp_fo_out = json.loads(buf_fo2.getvalue().strip())
            check("failover result file rebinds artifact+shadow+summary to final run_id & wonder:max with failed_over, inspect clean",
                  rc_fo == 0 and rid_fo.startswith("r_fb_")
                  and out_fo.get("executor") == "wonder:max" and out_fo.get("failed_over") is True
                  and art_fo.get("run_id") == rid_fo and art_fo.get("agent_id") == "wonder" and art_fo.get("thinking") == "max"
                  and len(shadow_fo) == 1 and shadow_fo[0].get("actual_executor") == "wonder:max"
                  and shadow_fo[0].get("failed_over") is True
                  and rc_fo_insp == 0 and insp_fo_out.get("verdict") == "clean"
                  and insp_fo_out.get("executor_run_id") == rid_fo)

            # Test B: cross-family inspection resolves dynamic pi-neon via routing resolver; ghost returns 3
            reg_doc = json.load(open(reg_path))
            reg_doc["agents"]["pi-neon"] = dict(
                reg_doc["agents"]["sol"],
                model="google-ai-ultra/gemini-4-neon",
                description="test dynamic neon agent",
            )
            with open(reg_path, "w") as f:
                json.dump(reg_doc, f)
            rt_defaults = rtmod._defaults()
            neon_agents = reg_doc["agents"]
            neon_routes = reg_doc.get("routes") or {}
            neon_caps = getattr(rmod, "ADAPTER_CAPS", getattr(rmod, "ADAPTER_CAPABILITIES", {})) or {}
            neon_cfg = neon_agents["pi-neon"]
            neon_adapter = (neon_routes.get(neon_cfg.get("route")) or {}).get("adapter", "")
            neon_family = (rtmod._resolve_agent_profile(
                "pi-neon", neon_cfg, neon_agents,
                rt_defaults["agent_profiles"], neon_adapter, neon_caps) or {}).get("family")
            rid_neon = "r_test_pineon_001"
            with open(os.path.join(bdir, "ledger.jsonl"), "a") as lf:
                lf.write(json.dumps({"ev": "end", "version": 2, "run_id": rid_neon, "task_id": rid_neon,
                                     "ts": time.time(), "agent_id": "pi-neon", "pool": "gpt-pi", "adapter": "pi",
                                     "model": "google-ai-ultra/gemini-4-neon", "thinking": "xhigh",
                                     "role": "project-coding", "mode": "write",
                                     "exit_code": 0, "exit_class": "ok", "duration_s": 5}) + "\n")
            capture_artifact(repo, [], rid_neon, bmod,
                             meta_extra={"role": "project-coding", "agent_id": "pi-neon"})
            stub_rev = os.path.join(td, "stub-review.py")
            rev_seen = os.path.join(td, "reviewer.txt")
            with open(stub_rev, "w") as f:
                f.write(
                    "#!/usr/bin/env python3\n"
                    "import os, sys\n"
                    "open(os.environ['AGY_TEST_REVIEWER_SEEN'], 'w').write(sys.argv[1])\n"
                    "print('Review done.\\n```json\\n{\"verdict\":\"clean\",\"findings\":[]}\\n```')\n"
                )
            os.chmod(stub_rev, 0o755)
            with patch.dict(os.environ, {"AGY_TEST_REVIEWER_SEEN": rev_seen}):
                buf_n = io.StringIO()
                with patch("sys.stdout", buf_n):
                    rc_neon = cmd_inspect(argparse.Namespace(run_id=rid_neon, json=True),
                                          delegate_path=stub_rev, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
                insp_neon_out = json.loads(buf_n.getvalue().strip()) if rc_neon in (0, 5) else {}
            picked = open(rev_seen).read().strip() if os.path.isfile(rev_seen) else ""
            ev_rev = rtmod.evaluate_routing(bmod, rmod, simulate_no_burn=True, now=time.time(), only_roles=["review"])
            by_pid = {c["pair_id"]: c for c in ev_rev["roles"]["review"]["candidates"]}
            picked_cand = by_pid.get(insp_neon_out.get("inspector") or "") or {}
            rid_ghost = "r_test_ghost_001"
            with open(os.path.join(bdir, "ledger.jsonl"), "a") as lf:
                lf.write(json.dumps({"ev": "end", "version": 2, "run_id": rid_ghost, "task_id": rid_ghost,
                                     "ts": time.time(), "agent_id": "ghost-agent", "pool": "gpt-pi", "adapter": "pi",
                                     "model": "", "thinking": "", "role": "project-coding", "mode": "write",
                                     "exit_code": 0, "exit_class": "ok", "duration_s": 5}) + "\n")
            capture_artifact(repo, [], rid_ghost, bmod,
                             meta_extra={"role": "project-coding", "agent_id": "ghost-agent"})
            rc_ghost = cmd_inspect(argparse.Namespace(run_id=rid_ghost, json=True),
                                   delegate_path=stub_rev, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            check("pi-neon resolves google family with non-Google T4 reviewer; unknown-model ghost returns 3",
                  "pi-neon" not in (rt_defaults["agent_profiles"] or {})
                  and neon_family == "google"
                  and rc_neon == 0 and insp_neon_out.get("verdict") == "clean"
                  and picked_cand.get("family") not in (None, "", "unknown", "google")
                  and (picked_cand.get("tier") or 0) >= 4
                  and (picked_cand.get("capabilities") or {}).get("readonly_verified") is True
                  and picked == (insp_neon_out.get("inspector") or "").split(":")[0]
                  and rc_ghost == 3)

            # P1b: bound inspection must pass --no-fallback; empty final thinking wins
            rid_argv = "r_test_inspect_argv_001"
            with open(os.path.join(bdir, "ledger.jsonl"), "a") as lf:
                lf.write(json.dumps({"ev": "end", "version": 2, "run_id": rid_argv, "task_id": rid_argv,
                                     "ts": time.time(), "agent_id": "sol", "pool": "gpt-pi", "adapter": "pi",
                                     "model": "openai-codex/gpt-6.1-sol", "thinking": "xhigh",
                                     "role": "project-coding", "mode": "write",
                                     "exit_code": 0, "exit_class": "ok", "duration_s": 5}) + "\n")
            capture_artifact(repo, [], rid_argv, bmod,
                             meta_extra={"role": "project-coding", "agent_id": "sol"})
            stub_argv = os.path.join(td, "stub-argv.py")
            argv_seen = os.path.join(td, "inspect-argv.txt")
            with open(stub_argv, "w") as f:
                f.write(
                    "#!/usr/bin/env python3\n"
                    "import os, sys\n"
                    "open(os.environ['AGY_TEST_ARGV_SEEN'], 'w').write('\\n'.join(sys.argv[1:]))\n"
                    "print('Review done.\\n```json\\n{\"verdict\":\"clean\",\"findings\":[]}\\n```')\n"
                )
            os.chmod(stub_argv, 0o755)
            with patch.dict(os.environ, {"AGY_TEST_ARGV_SEEN": argv_seen}):
                buf_a = io.StringIO()
                with patch("sys.stdout", buf_a):
                    rc_argv = cmd_inspect(argparse.Namespace(run_id=rid_argv, json=True),
                                          delegate_path=stub_argv, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            argv_text = open(argv_seen).read() if os.path.isfile(argv_seen) else ""
            argv_lines = argv_text.splitlines()
            check("cmd_inspect passes --no-fallback and --dynamic-timeout to delegate argv",
                  rc_argv == 0 and "--no-fallback" in argv_lines and "--dynamic-timeout" in argv_lines)
            check("cmd_inspect review prompt includes Threat Model & Non-goals out-of-scope guardrail",
                  "Threat Model & Non-goals" in argv_text
                  and "Inspect ONLY correctness, security, or contract regressions inside the saved patch against realistic inputs" in argv_text
                  and "treat stylistic nits and unrequested speculative edge-case expansion outside the patch's scope as non-blocking" in argv_text)
            stub_empty = os.path.join(td, "stub-empty-thinking.py")
            with open(stub_empty, "w") as f:
                f.write(
                    "#!/usr/bin/env python3\n"
                    "import json, os, secrets, sys, time\n"
                    "args = sys.argv[1:]\n"
                    "bdir = os.environ['AGY_BUDGET_DIR']\n"
                    "ws = args[args.index('-C') + 1] if '-C' in args else os.getcwd()\n"
                    "new_id = 'r_empty_%s' % secrets.token_hex(6)\n"
                    "with open(os.path.join(ws, 'app.py'), 'w') as fp: fp.write('x = 5\\n')\n"
                    "rec = {'ev': 'end', 'version': 2, 'run_id': new_id, 'task_id': new_id, 'ts': time.time(),\n"
                    "       'agent_id': 'wonder', 'pool': 'muse', 'adapter': 'muse', 'model': 'muse-wonder-1.0',\n"
                    "       'thinking': '', 'role': 'project-coding', 'mode': 'write', 'exit_code': 0, 'exit_class': 'ok', 'duration_s': 3}\n"
                    "with open(os.path.join(bdir, 'ledger.jsonl'), 'a') as lf: lf.write(json.dumps(rec) + '\\n')\n"
                    "res_path = os.environ.get('AGY_DELEGATE_RESULT_FILE')\n"
                    "if res_path:\n"
                    "    with open(res_path, 'w') as rf: json.dump({'run_id': new_id, 'agent_id': 'wonder', 'pool': 'muse', 'thinking': '', 'model': 'muse-wonder-1.0', 'failed_over': True, 'exit_code': 0}, rf)\n"
                    "print('WROTE_EMPTY')\n"
                )
            os.chmod(stub_empty, 0o755)
            run_empty_ns = argparse.Namespace(
                role="project-coding", specialty=None, owns=["app.py"],
                agent="sol", thinking="xhigh", session=None, dir=repo, label="empty-thinking",
                timeout=120, no_burn=False, json=True, prompt=["Do", "work"],
            )
            buf_e = io.StringIO()
            with patch("sys.stdout", buf_e):
                rc_empty = cmd_run(run_empty_ns, delegate_path=stub_empty, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            out_empty = json.loads(buf_e.getvalue().strip().splitlines()[-1]) if buf_e.getvalue().strip() else {}
            rid_empty = out_empty.get("run_id") or ""
            art_empty = json.load(open(bmod._run_artifact(rid_empty, "artifact.json"))) if rid_empty and os.path.isfile(bmod._run_artifact(rid_empty, "artifact.json")) else {}
            check("cmd_run accepts empty final thinking from delegate result file",
                  rc_empty == 0 and art_empty.get("thinking") == "" and out_empty.get("executor") == "wonder:")

            # Policy-selected specialty (no --specialty flag) is resolved by the routing plan and persisted too.
            rtmod.save_policy({"role_overrides": {"project-coding": {"specialty": "frontend-ux"}}},
                              now=time.time(), reg_mod=rmod)
            run_pol_ns = argparse.Namespace(
                role="project-coding", specialty=None, owns=["app.py"],
                agent="sol", thinking="xhigh", session=None, dir=repo, label="policy-specialty",
                timeout=120, no_burn=False, json=True, prompt=["Do", "work"],
            )
            buf_pol = io.StringIO()
            with patch("sys.stdout", buf_pol):
                rc_pol = cmd_run(run_pol_ns, delegate_path=stub, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            out_pol = json.loads(buf_pol.getvalue().strip().splitlines()[-1]) if buf_pol.getvalue().strip() else {}
            rid_pol = out_pol.get("run_id") or ""
            art_pol_path = bmod._run_artifact(rid_pol, "artifact.json") if rid_pol else ""
            art_pol = json.load(open(art_pol_path)) if art_pol_path and os.path.isfile(art_pol_path) else {}
            shadow_pol = shadow_runs(rid_pol) if rid_pol else []
            check("cmd_run persists the routing-plan policy specialty (no --specialty flag) in artifact meta, shadow record and summary",
                  rc_pol == 0 and out_pol.get("specialty") == "frontend-ux" and art_pol.get("specialty") == "frontend-ux"
                  and len(shadow_pol) == 1 and shadow_pol[0].get("specialty") == "frontend-ux")

            # Clearing the policy specialty must not leave a stale value behind in new records.
            rtmod.save_policy({"role_overrides": {"project-coding": {"specialty": None}}}, now=time.time(), reg_mod=rmod)
            buf_none = io.StringIO()
            with patch("sys.stdout", buf_none):
                rc_none = cmd_run(run_pol_ns, delegate_path=stub, budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            out_none = json.loads(buf_none.getvalue().strip().splitlines()[-1]) if buf_none.getvalue().strip() else {}
            rid_none = out_none.get("run_id") or ""
            art_none_path = bmod._run_artifact(rid_none, "artifact.json") if rid_none else ""
            art_none = json.load(open(art_none_path)) if art_none_path and os.path.isfile(art_none_path) else {}
            shadow_none = shadow_runs(rid_none) if rid_none else []
            check("cmd_run persists an empty effective_specialty when neither the flag nor the policy selects one",
                  rc_none == 0 and rid_none and rid_none != rid_pol and out_none.get("specialty") == ""
                  and art_none.get("specialty") == "" and len(shadow_none) == 1 and shadow_none[0].get("specialty") == "")

            # Delegate argv contract: --planner-budget only for planner/default timeouts, --specialty (+source) only
            # when a specialty resolved, --role-source always explicit. Stub records its argv for inspection.
            stub_argv = os.path.join(td, "stub-argv.py")
            argv_log = os.path.join(td, "argv-log.json")
            with open(stub_argv, "w") as f:
                f.write(
                    "#!/usr/bin/env python3\n"
                    "import json, os, sys\n"
                    "p = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'argv-log.json')\n"
                    "with open(p, 'w') as fp: json.dump(sys.argv[1:], fp)\n"
                )
            os.chmod(stub_argv, 0o755)

            def delegate_argv(**overrides):
                bmod._save_reservations({})  # Independent argv cases are not concurrent or unreflected work.
                ns_kwargs = dict(role="project-coding", specialty=None, owns=[], agent="sol", thinking="xhigh",
                                 session=None, dir=repo, label="argv-test", timeout=None, no_burn=False,
                                 json=True, prompt=["Do", "work"])
                ns_kwargs.update(overrides)
                if os.path.exists(argv_log):
                    os.unlink(argv_log)
                with patch("sys.stdout", io.StringIO()):
                    rc_argv = cmd_run(argparse.Namespace(**ns_kwargs), delegate_path=stub_argv,
                                      budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
                got = json.load(open(argv_log)) if os.path.isfile(argv_log) else []
                return rc_argv, got

            rc_pin, pin_argv = delegate_argv(agent="sol", fresh=True)
            check("U03: explicit agent stays exact and disables delegate quota substitution",
                  rc_pin == 0 and pin_argv[0] == "sol" and "--no-fallback" in pin_argv)
            rc_workspace, workspace_argv = delegate_argv(dir=repo, fresh=True)
            check("U07: explicit workspace is preserved even when the invoking working directory differs",
                  rc_workspace == 0 and workspace_argv[workspace_argv.index("-C") + 1] == os.path.realpath(repo))

            with open(gate_path, "w", encoding="utf-8") as stream:
                json.dump({"only_agents": {"agents": ["pi"], "expires_at": None}}, stream)
            for launcher in ("yf", "custom-cli_1.2", "", "bad name", "yf;echo", "yf\n"):
                expected = launcher if launcher in ("yf", "custom-cli_1.2") else "aw"
                hint_out, hint_err = io.StringIO(), io.StringIO()
                hint_ns = argparse.Namespace(**{**vars(run_ns), "json": False, "owns": []})
                with patch.dict(os.environ, {"AGY_FLEET_CLI_NAME": launcher}), \
                        patch("sys.stdout", hint_out), patch("sys.stderr", hint_err):
                    hint_rc = cmd_run(hint_ns, delegate_path=stub_argv,
                                      budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
                check(f"cmd_run text inspection hint validates active launcher {launcher!r}",
                      hint_rc == 0 and re.search(
                          rf"^INSPECT: {re.escape(expected)} inspect r_[A-Za-z0-9_]+$",
                          hint_err.getvalue(), re.MULTILINE) is not None)
            with patch.dict(os.environ):
                os.environ.pop("AGY_FLEET_CLI_NAME", None)
                hint_err = io.StringIO()
                with patch("sys.stdout", io.StringIO()), patch("sys.stderr", hint_err):
                    hint_rc = cmd_run(hint_ns, delegate_path=stub_argv,
                                      budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            check("cmd_run text inspection hint defaults to aw when launcher is unset",
                  hint_rc == 0 and "INSPECT: aw inspect r_" in hint_err.getvalue())
            os.unlink(gate_path)

            # Shared-pool admission around the dispatch lifecycle. The stub records what the store
            # looks like while the worker runs, proving the reservation precedes dispatch and that
            # the admission lock is free for others meanwhile.
            stub_rsv = os.path.join(td, "stub-reservation.py")
            rsv_seen = os.path.join(td, "reservation-seen.json")
            with open(stub_rsv, "w") as f:
                f.write(
                    "#!/usr/bin/env python3\n"
                    + f"import sys; sys.path.insert(0, {SCRIPT_DIR!r})\n"
                    + "import fleet_compat, json, os, sys\n"
                    + "fcntl = fleet_compat.fcntl\n"
                    + "bdir = os.environ['AGY_BUDGET_DIR']\n"
                    "with open(os.path.join(bdir, '.reservations.lock')) as lock:\n"
                    "    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
                    "rows = json.load(open(os.path.join(bdir, 'reservations.json')))['reservations']\n"
                    "out = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'reservation-seen.json')\n"
                    "json.dump({'agent': sys.argv[1], 'argv': sys.argv[1:], 'rows': rows,\n"
                "           'no_burn': os.environ.get('AGY_NO_BURN', '')}, open(out, 'w'))\n"
                )
            os.chmod(stub_rsv, 0o755)

            def admitted_run(delegate=stub_rsv, **overrides):
                ns_kwargs = dict(role="project-coding", specialty=None, owns=[], agent=None, thinking=None,
                                 session=None, dir=repo, label="admission", timeout=120, no_burn=False,
                                 json=True, fresh=True, prompt=["Do", "work"])
                ns_kwargs.update(overrides)
                if os.path.exists(rsv_seen):
                    os.unlink(rsv_seen)
                out, err = io.StringIO(), io.StringIO()
                with patch("sys.stdout", out), patch("sys.stderr", err):
                    code = cmd_run(argparse.Namespace(**ns_kwargs), delegate_path=delegate,
                                   budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
                seen = json.load(open(rsv_seen)) if os.path.isfile(rsv_seen) else None
                return code, seen, err.getvalue(), out.getvalue()

            def active_rows():
                return [r for r in bmod.load_reservations().values() if r["state"] == "active"]

            def reset_store():
                bmod._save_reservations({})

            reset_store()
            rc_rsv, seen_rsv, _, _ = admitted_run(agent="sol")
            held_rows = [r for r in (seen_rsv or {}).get("rows", {}).values() if r["state"] == "active"]
            settled = list(bmod.load_reservations().values())
            check("cmd_run reserves before dispatch, holds no lock while the worker runs, and settles afterwards",
                  rc_rsv == 0 and len(held_rows) == 1 and held_rows[0]["agent_id"] == "sol"
                  and held_rows[0]["canonical_pool_id"] == "gpt-pi" and held_rows[0]["owner_pid"] == os.getpid()
                  and held_rows[0]["lease_until"] - held_rows[0]["created_at"] == 240.0
                  and [r["state"] for r in settled] == ["settled_pending_telemetry"] and settled[0]["worker_pid"] > 1)

            reset_store()
            no_burn_run = admitted_run(no_burn=True)
            check("P1-NoBurn: cmd_run exports AGY_NO_BURN=1 so delegate failover preserves --no-burn",
                  no_burn_run[0] == 0 and no_burn_run[1].get("no_burn") == "1")

            reset_store()
            launch_failed = False
            try:
                admitted_run(delegate=os.path.join(td, "missing-delegate"), agent="sol")
            except OSError:
                launch_failed = True
            check("a delegate that never starts releases its reservation instead of settling usage",
                  launch_failed and [r["release_reason"] for r in bmod.load_reservations().values()] == ["not_dispatched"])

            reset_store()
            # R11: locked automatic admission consumes the same decide() snapshot as
            # the read-only plan and full routing evaluation; no runtime re-sorting.
            with patch('time.time', return_value=now):
                expected_plan = rtmod.plan_for_role(bmod, rmod, 'project-coding', now=now, timeout_budget_s=120)
                expected_eval = rtmod.evaluate_routing(
                    bmod, rmod, now=now, only_roles=['project-coding'], timeout_budget_s=120)
                expected_decision = expected_eval['roles']['project-coding']['decision']
                with patch.object(rtmod, 'decide', wraps=rtmod.decide) as decide_spy:
                    locked_decision = admitted_run()
            locked_summary = json.loads(locked_decision[3])
            check('R11: aw run locked admission matches plan/evaluate decide snapshot and ordered winner',
                  locked_decision[0] == 0 and decide_spy.called
                  and expected_plan['snapshot_id'] == expected_decision['snapshot_id']
                  == locked_summary['decision_snapshot_id']
                  == locked_summary['planned_decision_snapshot_id']
                  and locked_summary['executor'] == expected_decision['ordered_candidates'][0]['pair_id']
                  and locked_decision[1]['agent'] == expected_plan['agent_id'])

            reset_store()
            # Guided/manual dispatch must consume the plan's resolved pin, never raw EC order.
            pin_plan = rtmod.plan_for_role(
                bmod, rmod, 'project-coding', now=time.time(), timeout_budget_s=1200)
            ordered_for_pin = pin_plan['decision']['ordered_candidates']
            pin_candidate = next(c for c in ordered_for_pin[1:]
                                 if c.get('pool') in ('gpt-pi', 'claude'))
            rtmod.save_policy({'mode': 'manual', 'role_overrides': {
                'project-coding': {'pin': pin_candidate['pair_id']}}}, reg_mod=rmod)
            manual_pin_run = admitted_run(timeout=1200)
            manual_argv = (manual_pin_run[1] or {}).get('argv') or []
            manual_thinking = (manual_argv[manual_argv.index('--thinking') + 1]
                               if '--thinking' in manual_argv else '')
            check("P1 Regression #1: guided/manual run admits the exact plan winner pair, not raw ordered_candidates[0]",
                  manual_pin_run[0] == 0 and manual_pin_run[1]['agent'] == pin_candidate['agent_id']
                  and manual_thinking == pin_candidate.get('thinking', ''))
            warm_other_agent = next(c['agent_id'] for c in ordered_for_pin
                                    if c['agent_id'] != pin_candidate['agent_id'])
            policy_pin_warm_results = []
            for pmode in ('guided', 'manual'):
                reset_store()
                rtmod.save_policy({'mode': pmode, 'role_overrides': {
                    'project-coding': {'pin': pin_candidate['pair_id']}}}, reg_mod=rmod)
                with patch(__name__ + '._find_warm_sticky_agent',
                           return_value=(warm_other_agent, 'high')) as warm_pin_mock:
                    pin_vs_warm_run = admitted_run(fresh=False, timeout=1200)
                policy_pin_warm_results.append(
                    pin_vs_warm_run[0] == 0 and not warm_pin_mock.called
                    and pin_vs_warm_run[1] is not None
                    and pin_vs_warm_run[1]['agent'] == pin_candidate['agent_id'])
            check("P1 Regression #1: guided/manual policy pin beats and skips a different warm sticky session",
                  policy_pin_warm_results == [True, True])
            fallback_winner_results = []
            for fallback_source in ('pin_fallback_cooldown', 'pin_fallback_time_window'):
                reset_store()
                fallback_plan = copy.deepcopy(pin_plan)
                fallback_plan['policy_mode'] = 'guided'
                fallback_plan['winner'] = dict(pin_candidate, source=fallback_source)
                with patch.object(rtmod, 'plan_for_role', return_value=fallback_plan):
                    fallback_run = admitted_run(timeout=1200)
                fallback_winner_results.append(
                    fallback_run[0] == 0 and fallback_run[1]['agent'] == pin_candidate['agent_id'])
            check("P1 Regression #1: cooldown/time-window pin fallbacks also dispatch their exact resolved winner",
                  fallback_winner_results == [True, True])
            reset_store()
            rtmod.save_policy({'deny_agents': [pin_candidate['agent_id']]}, reg_mod=rmod)
            blocked_pin_run = admitted_run(timeout=1200)
            check("P1 Regression #1: pin_blocked_gate fails closed with exit 3 and no delegate substitution",
                  blocked_pin_run[0] == 3 and blocked_pin_run[1] is None
                  and 'planned pin is unavailable' in blocked_pin_run[2])
            reset_store()
            explicit_unrelated_run = admitted_run(agent=warm_other_agent, timeout=1200)
            check("P1 Regression #1: explicit --agent override is never vetoed by an unrelated blocked policy pin",
                  explicit_unrelated_run[0] == 0 and explicit_unrelated_run[1] is not None
                  and explicit_unrelated_run[1]['agent'] == warm_other_agent)
            rtmod.save_policy({'mode': 'auto', 'deny_agents': [], 'role_overrides': {
                'project-coding': {'pin': None}}}, reg_mod=rmod)

            reset_store()
            # Deny every configured identity for one provider; even a favorable pool cannot revive it.
            provider_denied = [aid for aid, cfg in neon_agents.items() if cfg.get("pool") == "gpt-pi"]
            rtmod.save_policy({"deny_agents": provider_denied}, reg_mod=rmod)
            denied_provider_run = admitted_run()
            denied_provider = (denied_provider_run[1] or {}).get("agent")
            check("U06: automatic dispatch never selects an identity belonging to a denied provider pool",
                  provider_denied and denied_provider_run[0] == 0 and denied_provider is not None
                  and denied_provider not in provider_denied)
            rtmod.save_policy({"deny_agents": list(neon_agents)}, reg_mod=rmod)
            all_denied_run = admitted_run()
            check("U06: denying every provider refuses automatic dispatch without starting a worker",
                  all_denied_run[0] == 3 and all_denied_run[1] is None and not active_rows())
            rtmod.save_policy({"deny_agents": []}, reg_mod=rmod)

            reset_store()
            admission_snapshot = bmod._load_json_safe(os.path.join(bdir, "snapshot.json"), {})
            bmod._atomic_write_json(os.path.join(bdir, "snapshot.json"),
                                    {"version": 1, "collected_at": time.time(), "pools": {}, "errors": {}})
            # A generous enforced budget keeps multiple pools inside the quality envelope.
            auto_first = admitted_run(timeout=1200)
            auto_agent = (auto_first[1] or {}).get("agent")
            auto_pool = neon_agents[auto_agent]["pool"]
            busy = bmod.acquire_pool_admission(auto_pool)
            rerouted = admitted_run(timeout=1200)
            pinned = admitted_run(agent=auto_agent, timeout=1200)
            bmod.acquire_pool_admission(auto_pool)
            full = admitted_run(agent=auto_agent, timeout=1200)
            check("B16: auto selection prefers an idle qualified pool while an explicit pin keeps its agent",
                  busy["admitted"] and rerouted[0] == 0 and rerouted[1]["agent"] != auto_agent
                  and neon_agents[rerouted[1]["agent"]]["pool"] != auto_pool
                  and json.loads(rerouted[3])["admission_rerouted_from"] == [auto_agent]
                  and pinned[0] == 0 and pinned[1]["agent"] == auto_agent)
            check("B16: a third unknown-usage job is refused explicitly without launching or switching agents",
                  full[0] == 3 and full[1] is None and "unknown_usage_capacity" in full[2] and len(active_rows()) == 2)

            # Every pool holds one job: the best candidate overflows to two, so nothing deadlocks.
            reset_store()
            for pool_name in sorted({a["pool"] for a in neon_agents.values() if a.get("pool")}):
                bmod.acquire_pool_admission(pool_name)
            overflowed = admitted_run(timeout=1200)
            check("B16: when every qualified pool is busy the preferred agent overflows instead of deadlocking",
                  overflowed[0] == 0 and overflowed[1]["agent"] == auto_agent)

            # Warm -s resume: same agent and session, no re-ranking, still reserved and still cooldown-gated.
            reset_store()
            warm_dir = os.path.join(td, "warm-session")
            os.makedirs(warm_dir)
            with open(os.path.join(warm_dir, "meta.json"), "w") as f:
                json.dump({"status": "ready", "turns": 1, "agent_id": "sol", "thinking": "high", "mode": "write"}, f)
            bmod.acquire_pool_admission("gpt-pi")
            with patch.object(rtmod, "evaluate_routing", wraps=rtmod.evaluate_routing) as ranker:
                warm = admitted_run(session=warm_dir)
                plan_only_calls = ranker.call_count
            bmod.set_override("gpt-pi", cooldown_min=30)
            cooled_warm = admitted_run(session=warm_dir)
            cooled_pin = admitted_run(agent="sol")
            bmod.set_override("gpt-pi", clear=True)
            check("warm -s resume keeps its agent without re-ranking while reserving the shared pool",
                  warm[0] == 0 and warm[1]["agent"] == "sol" and warm_dir in warm[1]["argv"] and plan_only_calls == 1
                  and "--no-fallback" in warm[1]["argv"]
                  and sum(r["state"] == "active" for r in warm[1]["rows"].values()) == 2)
            check("U03: warm -s resume and explicit pins reject cooldown without substitution or an accepted-pin notice",
                  all(result[0] == 3 and result[1] is None and "cooldown" in result[2]
                      and "Running as pinned" not in result[2] for result in (cooled_warm, cooled_pin)))

            bmod._atomic_write_json(os.path.join(bdir, "snapshot.json"), admission_snapshot)
            reset_store()
            beats = []
            with patch.dict(globals(), {"RESERVATION_HEARTBEAT_SEC": 0.02}), \
                    patch.object(bmod, "renew_reservation_lease", side_effect=beats.append):
                slow = _run_admitted(bmod, "rsv_beat", [sys.executable, "-c", "import time; time.sleep(0.3)"], dict(os.environ))
            check("B15: a long-running worker's lease is renewed by a heartbeat until it exits",
                  slow.returncode == 0 and len(beats) >= 2 and set(beats) == {"rsv_beat"})
            reset_store()

            # L4 explicit aliases use the same admission path and carry real usage through settlement.
            l4_registry = rmod.load_registry(reg_path)
            l4_registry.setdefault("aliases", {})["l4-pin"] = "sol"
            with open(reg_path, "w", encoding="utf-8") as stream:
                json.dump(l4_registry, stream)
            l4_snapshot = bmod._load_json_safe(os.path.join(bdir, "snapshot.json"), {})
            pin_now = time.time()
            measured = {"version": 1, "collected_at": pin_now, "errors": {}, "pools": {
                "gpt-pi": {"pool": "gpt-pi", "conf": "high", "weekly_rem_pct": 80.0,
                           "weekly_resets_at": pin_now + 100000, "window_5h_rem_pct": 15.0,
                           "window_5h_resets_at": pin_now + 10000, "fetched_at": pin_now},
            }}
            bmod._atomic_write_json(os.path.join(bdir, "snapshot.json"), measured)
            reset_store()
            pinned = admitted_run(agent="l4-pin", json=False)
            live = [row for row in pinned[1]["rows"].values() if row["state"] == "active"]
            finished = list(bmod.load_reservations().values())
            pin_notice = format_explicit_pin_notice("sol", "gpt-pi", "CONSERVE", 2.6)
            check("L4 P0-1/P0-4: alias pin reserves canonical pool with estimates, emits one exact notice and settles usage",
                  pinned[0] == 0 and pinned[1]["agent"] == "sol"
                  and pinned[2].splitlines().count(pin_notice) == 1
                  and live[0]["estimated_window_usage"]["wk_pct"] > 0
                  and live[0]["estimated_window_usage"]["h5_pct"] > 0
                  and finished[0]["settled_window_usage"] == live[0]["estimated_window_usage"])
            bmod.set_override("gpt-pi", cooldown_min=30)
            denied_alias = admitted_run(agent="l4-pin", json=False)
            check("L4 P0-1: explicit alias cannot bypass cooldown or print an accepted pin notice",
                  denied_alias[0] == 3 and denied_alias[1] is None
                  and "cooldown" in denied_alias[2] and "Running as pinned" not in denied_alias[2])
            bmod.set_override("gpt-pi", clear=True)
            for flag in ("json", "quiet", "fleet_only", "is_resume"):
                reset_store()
                suppressed = admitted_run(agent="l4-pin", **{"json": False, flag: True})
                check(f"L4 P0-1: admitted cmd_run pin suppresses notice under {flag}",
                      suppressed[0] == 0 and "Running as pinned" not in suppressed[2])
            reset_store()
            for flag in ("", "--json", "--quiet", "--fleet-only", "--is-resume"):
                reset_store()
                command = [sys.executable, os.path.realpath(__file__), "admit-pin", "--agent", "l4-pin",
                           "--owner-pid", str(os.getpid()), "--timeout", "120"]
                if flag:
                    command.append(flag)
                pin_cli = subprocess.run(command, capture_output=True, text=True)
                doc = json.loads(pin_cli.stdout) if pin_cli.stdout else {}
                cli_rows = bmod.load_reservations()
                check(f"L4 P0-1: admit-pin {flag or 'text'} persists lease and suppresses only the notice",
                      pin_cli.returncode == 0 and doc.get("reservation_id") in cli_rows
                      and doc.get("canonical_pool_id") == "gpt-pi"
                      and pin_cli.stderr == (pin_notice + "\n" if not flag else ""))
                settlement = subprocess.run(
                    [sys.executable, os.path.realpath(__file__), "settle-pin", "--reservation-id", doc["reservation_id"]],
                    capture_output=True, text=True)
                check(f"L4 P0-4: settle-pin {flag or 'text'} retains its real forecast until telemetry catches up",
                      settlement.returncode == 0 and json.loads(settlement.stdout)["settled"]
                      and bmod.load_reservations()[doc["reservation_id"]]["settled_window_usage"] == doc["estimated_window_usage"])
            reset_store()
            fresh_admit = subprocess.run(
                [sys.executable, os.path.realpath(__file__), "admit-pin", "--agent", "l4-pin",
                 "--owner-pid", str(os.getpid()), "--timeout", "120"],
                capture_output=True, text=True)
            fresh_doc = json.loads(fresh_admit.stdout) if fresh_admit.stdout else {}
            fresh_rid = fresh_doc.get("reservation_id")
            release_cli = subprocess.run(
                [sys.executable, os.path.realpath(__file__), "release-pin", "--reservation-id", str(fresh_rid)],
                capture_output=True, text=True)
            released_rec = bmod.load_reservations().get(fresh_rid) or {}
            check("P1-11: release-pin immediately frees an active reservation without retaining phantom quota",
                  fresh_admit.returncode == 0 and release_cli.returncode == 0
                  and json.loads(release_cli.stdout or "{}").get("released") is True
                  and released_rec.get("state") == "released"
                  and released_rec.get("release_reason") == "not_dispatched"
                  and bmod._reservation_release_reason(released_rec, None, time.time()) == "released")
            reset_store()
            bmod.set_override("gpt-pi", weekly_rem=2)
            floor_alias = subprocess.run(
                [sys.executable, os.path.realpath(__file__), "admit-pin", "--agent", "l4-pin"],
                capture_output=True, text=True)
            check("L4 P0-1: admit-pin rejects the hard floor with stderr, rc3 and no stdout/accepted notice",
                  floor_alias.returncode == 3 and floor_alias.stdout == "" and "quota_floor" in floor_alias.stderr
                  and "Running as pinned" not in floor_alias.stderr and not bmod.load_reservations())
            bmod.set_override("gpt-pi", clear=True)
            reset_store()

            # Exercise the real launcher surface in an isolated install, never the real delegate.
            if not IS_WINDOWS:
                launcher_root = os.path.join(td, "launcher")
                os.makedirs(os.path.join(launcher_root, "bin"))
                os.makedirs(os.path.join(launcher_root, "scripts"))
                launcher = os.path.join(launcher_root, "bin", "aw")
                shutil.copy2(os.path.join(SCRIPT_DIR, "..", "bin", "aw"), launcher)
                os.symlink(os.path.realpath(__file__), os.path.join(launcher_root, "scripts", "agent-runtime.py"))
                shutil.copy2(stub_rsv, os.path.join(launcher_root, "scripts", "agent-delegate.sh"))
                launched = subprocess.run(
                    [launcher, "l4-pin", "--json", "--", "--unknown", "prompt with --"],
                    capture_output=True, text=True)
                launcher_seen = json.load(open(os.path.join(launcher_root, "scripts", "reservation-seen.json")))
                launcher_rows = list(bmod.load_reservations().values())
                check("L4 P0-1/P0-1A: aw pins admit before execution, preserves raw prompt argv, and settles after exit",
                      launched.returncode == 0 and launcher_seen["rows"]
                      and launcher_seen["argv"][-3:] == ["--", "--unknown", "prompt with --"]
                      and launcher_rows[0]["state"] == "settled_pending_telemetry")
                reset_store()
                bmod.set_override("gpt-pi", cooldown_min=30)
                os.unlink(os.path.join(launcher_root, "scripts", "reservation-seen.json"))
                refused_launch = subprocess.run([launcher, "l4-pin", "--", "do work"], capture_output=True, text=True)
                check("L4 P0-1: aw refuses cooled alias without launching its worker",
                      refused_launch.returncode == 3 and "Running as pinned" not in refused_launch.stderr
                      and not os.path.exists(os.path.join(launcher_root, "scripts", "reservation-seen.json")))
                bmod.set_override("gpt-pi", clear=True)
                reset_store()
            bmod._atomic_write_json(os.path.join(bdir, "snapshot.json"), l4_snapshot)

            lock_observations = []
            original_plan = rtmod.plan_for_role
            def locked_plan(*pa, **kw):
                fd = os.open(os.path.join(bdir, ".reservations.lock"), os.O_RDWR)
                try:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        lock_observations.append(True)
                    else:
                        lock_observations.append(False)
                finally:
                    os.close(fd)
                return original_plan(*pa, **kw)
            with patch.object(rtmod, "plan_for_role", side_effect=locked_plan):
                transaction_run = admitted_run()
            check("L4 P0-3: production scoring/selection runs under the same cross-process lock as reservation persistence",
                  transaction_run[0] == 0 and lock_observations == [True])

            reset_store()
            warm_root = os.path.join(td, "l4-warm-slots")
            warm_workspace = os.path.realpath(repo)
            with patch.dict(os.environ, {"AGY_SESSION_STORE_DIR": warm_root,
                                         "ANTIGRAVITY_CONVERSATION_ID": "l4-warm-conv"}):
                warm_slot = _prepare_sticky_slot(
                    bmod, [], {}, warm_workspace, "project-coding", "", ["app.py"], "l4-module",
                    "sol", "write", l4_registry["agents"]["sol"]["model"], rmod,
                    l4_registry["agents"], l4_registry["routes"])
                _safe_atomic_write_text(os.path.join(warm_slot["sticky_dir"], "meta.json"), json.dumps({
                    "agent_id": "sol", "status": "ready", "turns": 1, "thinking": "high",
                    "workspace": warm_workspace, "mode": "write", "model": l4_registry["agents"]["sol"]["model"]}))
                _record_sticky_result(warm_slot, warm_workspace, "project-coding", l4_registry["agents"]["sol"]["model"],
                                      0, "r_l4_warm", "sol", False)
                os.close(warm_slot["lock_fd"])
                warm_order = []
                original_warm_lookup = _find_warm_sticky_agent
                def warm_lookup(*pa, **kw):
                    warm_order.append("warm")
                    return original_warm_lookup(*pa, **kw)
                def fresh_rank(*pa, **kw):
                    warm_order.append("plan")
                    plan_doc = original_plan(*pa, **kw)
                    alternatives = [c for c in plan_doc["decision"]["ordered_candidates"] if c["agent_id"] != "sol"]
                    if alternatives:
                        plan_doc["agent_id"] = alternatives[0]["agent_id"]
                    return plan_doc
                with patch(__name__ + "._find_warm_sticky_agent", side_effect=warm_lookup), \
                        patch.object(rtmod, "plan_for_role", side_effect=fresh_rank):
                    preserved = admitted_run(fresh=False, owns=["app.py"], module="l4-module")
                preserved_summary = json.loads(preserved[3])
                check("L4 WarmSession: scoped healthy warm identity is found before EC ranking and directly retained",
                      preserved[0] == 0 and preserved[1]["agent"] == "sol"
                      and preserved_summary["session_policy"] == "sticky_reuse"
                      and warm_slot["sticky_dir"] in preserved[1]["argv"] and warm_order == ["warm", "plan"])
                disabled_registry = copy.deepcopy(l4_registry)
                disabled_registry["agents"]["sol"]["enabled"] = False
                with patch.object(rmod, "load_registry", return_value=disabled_registry):
                    disabled_lookup = original_warm_lookup(
                        bmod, rmod, disabled_registry, [], {}, warm_workspace, "project-coding", "", ["app.py"],
                        "l4-module", time.time(), "", policy=rtmod.load_policy(rmod))
                    reset_store()
                    disabled_auto = admitted_run(fresh=False, owns=["app.py"], module="l4-module")
                    disabled_pins = [
                        admitted_run(agent="sol"),
                        admitted_run(agent="l4-pin"),
                        admitted_run(session=warm_slot["sticky_dir"]),
                    ]
                disabled_summary = json.loads(disabled_auto[3]) if disabled_auto[0] == 0 else {}
                check("disabled warm sticky agent is skipped and automatic dispatch rotates to an enabled identity",
                      disabled_lookup is None and disabled_auto[0] == 0 and disabled_auto[1] is not None
                      and disabled_auto[1]["agent"] != "sol"
                      and disabled_registry["agents"][disabled_auto[1]["agent"]].get("enabled", True) is not False
                      and warm_slot["sticky_dir"] not in disabled_auto[1]["argv"]
                      and disabled_summary.get("session_policy") in ("sticky_fresh", "stateless"))
                check("disabled explicit agent, alias and pinned session fail cleanly without dispatch",
                      all(result[0] == 3 and result[1] is None and "disabled" in result[2]
                          and "Running as pinned" not in result[2] for result in disabled_pins))
                reset_store()
                with patch.dict(os.environ, {"ANTIGRAVITY_CONVERSATION_ID": "other-conversation"}):
                    other_warm = original_warm_lookup(
                        bmod, rmod, l4_registry, [], {}, warm_workspace, "project-coding", "", ["app.py"],
                        "l4-module", time.time(), "", policy=rtmod.load_policy(rmod))
                bmod.set_override("gpt-pi", cooldown_min=30)
                cooled_lookup = original_warm_lookup(
                    bmod, rmod, l4_registry, [], {}, warm_workspace, "project-coding", "", ["app.py"],
                    "l4-module", time.time(), "", policy=rtmod.load_policy(rmod))
                bmod.set_override("gpt-pi", clear=True)
                check("L4 WarmSession: cross-conversation and cooldown sessions are never preserved",
                      other_warm is None and cooled_lookup is None)
                gate_warm_results = []
                try:
                    for gate_rule in (
                            {"only_agents": {"agents": ["claude"], "mode": "only", "expires_at": None}},
                            {"only_agents": {"agents": ["pi"], "mode": "exclude", "expires_at": None}}):
                        with open(gate_path, "w", encoding="utf-8") as stream:
                            json.dump(gate_rule, stream)
                        gate_warm_results.append(original_warm_lookup(
                            bmod, rmod, l4_registry, [], {}, warm_workspace, "project-coding", "", ["app.py"],
                            "l4-module", time.time(), "", policy=rtmod.load_policy(rmod)))
                finally:
                    if os.path.exists(gate_path):
                        os.unlink(gate_path)
                check("P1-WarmSession: active only/exclude gate rules reject an excluded warm sticky identity",
                      gate_warm_results == [None, None])
                ws_warm_root = os.path.join(td, "l4-ws-warm-slots")
                with patch.dict(os.environ, {"AGY_SESSION_STORE_DIR": ws_warm_root,
                                             "ANTIGRAVITY_CONVERSATION_ID": "l4-warm-conv",
                                             "AGY_STICKY_SCOPE": "workspace"}):
                    ws_slot = _prepare_sticky_slot(
                        bmod, [], {}, warm_workspace, "project-coding", "", ["app.py"], "l4-module",
                        "sol", "write", l4_registry["agents"]["sol"]["model"], rmod,
                        l4_registry["agents"], l4_registry["routes"])
                    _safe_atomic_write_text(os.path.join(ws_slot["sticky_dir"], "meta.json"), json.dumps({
                        "agent_id": "sol", "status": "ready", "turns": 1, "thinking": "high",
                        "workspace": warm_workspace, "mode": "write",
                        "model": l4_registry["agents"]["sol"]["model"]}))
                    _record_sticky_result(ws_slot, warm_workspace, "project-coding",
                                          l4_registry["agents"]["sol"]["model"], 0, "r_l4_ws_warm", "sol", False)
                    os.close(ws_slot["lock_fd"])
                    with open(gate_path, "w", encoding="utf-8") as stream:
                        json.dump({"session_only": {"l4-warm-conv": {
                            "agents": ["pi"], "mode": "exclude", "expires_at": None}}}, stream)
                    try:
                        ws_blocked_lookup = original_warm_lookup(
                            bmod, rmod, l4_registry, [], {}, warm_workspace, "project-coding", "", ["app.py"],
                            "l4-module", time.time(), "", policy=rtmod.load_policy(rmod))
                        with patch.dict(os.environ, {"ANTIGRAVITY_CONVERSATION_ID": "other-ws-conv"}):
                            ws_other_lookup = original_warm_lookup(
                                bmod, rmod, l4_registry, [], {}, warm_workspace, "project-coding", "", ["app.py"],
                                "l4-module", time.time(), "", policy=rtmod.load_policy(rmod))
                    finally:
                        if os.path.exists(gate_path):
                            os.unlink(gate_path)
                check("P1-WarmSession: AGY_STICKY_SCOPE=workspace still applies session-scoped gate rules to warm slots",
                      ws_blocked_lookup is None and ws_other_lookup is not None and ws_other_lookup[0] == "sol")
            reset_store()

            rc_hard, argv_hard = delegate_argv(specialty="backend-systems", timeout=120)
            rc_plan, argv_plan = delegate_argv(specialty="backend-systems", timeout=None)
            rc_nospec, argv_nospec = delegate_argv(specialty=None, timeout=90)
            rc_ht_only, argv_ht_only = delegate_argv(specialty="backend-systems", timeout=None, hard_timeout=True)
            rc_ht_explicit, argv_ht_explicit = delegate_argv(specialty="backend-systems", timeout=120, hard_timeout=True)
            parsed_ht = []
            with patch.object(sys.modules[__name__], "cmd_run", side_effect=lambda ns: parsed_ht.append(ns) or 0):
                rc_cli_ht = main(["run", "--role", "project-coding", "--hard-timeout", "--", "Do", "work"])

            def flag_value(argv_list, flag):
                return argv_list[argv_list.index(flag) + 1] if flag in argv_list else None

            check("cmd_run keeps a user --timeout hard (no --planner-budget) and forwards --specialty/--specialty-source/--role-source",
                  rc_hard == 0 and flag_value(argv_hard, "-t") == "120" and "--planner-budget" not in argv_hard
                  and flag_value(argv_hard, "--specialty") == "backend-systems"
                  and flag_value(argv_hard, "--specialty-source") == "explicit"
                  and flag_value(argv_hard, "--role-source") == "explicit")
            check("cmd_run passes --planner-budget with -t when the timeout is planner-derived (no user --timeout)",
                  rc_plan == 0 and "--planner-budget" in argv_plan and (flag_value(argv_plan, "-t") or "").isdigit()
                  and int(flag_value(argv_plan, "-t")) > 0 and flag_value(argv_plan, "--specialty") == "backend-systems")
            check("cmd_run --hard-timeout omits --planner-budget and forwards --hard-timeout with or without -t",
                  rc_ht_only == 0 and "--planner-budget" not in argv_ht_only and "--hard-timeout" in argv_ht_only
                  and (flag_value(argv_ht_only, "-t") or "").isdigit() and int(flag_value(argv_ht_only, "-t")) > 0
                  and rc_ht_explicit == 0 and "--planner-budget" not in argv_ht_explicit
                  and "--hard-timeout" in argv_ht_explicit and flag_value(argv_ht_explicit, "-t") == "120"
                  and rc_cli_ht == 0 and len(parsed_ht) == 1 and getattr(parsed_ht[0], "hard_timeout", False) is True)
            check("cmd_run omits --specialty/--specialty-source when no specialty resolves",
                  rc_nospec == 0 and "--specialty" not in argv_nospec and "--specialty-source" not in argv_nospec
                  and flag_value(argv_nospec, "-t") == "90" and "--planner-budget" not in argv_nospec)

            # --complexity-tier and concrete --owns-count forwarding (wildcards excluded).
            rc_ct_default, argv_ct_default = delegate_argv()
            rc_ct_l4, argv_ct_l4 = delegate_argv(complexity_tier="L4")
            rc_ct_owns, argv_ct_owns = delegate_argv(
                complexity_tier="L3", owns=["src/a.py", "src/**", "tests/*.py", "lib/b.py", "foo[1].py", "x?.py"])
            rc_glob_only, argv_glob_only = delegate_argv(owns=["src/**", "tests/*", "x[0].py", "y?.py"])
            check("cmd_run forwards --complexity-tier only when explicitly provided",
                  rc_ct_default == 0 and "--complexity-tier" not in argv_ct_default
                  and rc_ct_l4 == 0 and flag_value(argv_ct_l4, "--complexity-tier") == "L4")
            check("cmd_run forwards concrete --owns-count ignoring glob/wildcard tokens and forwards --complexity-tier",
                  rc_ct_owns == 0 and flag_value(argv_ct_owns, "--owns-count") == "2"
                  and flag_value(argv_ct_owns, "--complexity-tier") == "L3"
                  and rc_glob_only == 0 and "--owns-count" not in argv_glob_only)

            plan_kwargs_seen = []
            real_plan_for_role = rtmod.plan_for_role
            def _spy_plan(*pa, **pkw):
                plan_kwargs_seen.append(dict(pkw))
                return real_plan_for_role(*pa, **pkw)
            with patch.object(rtmod, "plan_for_role", side_effect=_spy_plan):
                rc_spy, _ = delegate_argv(complexity_tier="L3", owns=["src/a.py", "src/**", "b.py", "c.py"])
            check("cmd_run passes owns_count (concrete count) and complexity_tier to plan_for_role",
                  rc_spy == 0 and len(plan_kwargs_seen) == 1
                  and plan_kwargs_seen[0].get("owns_count") == 3
                  and plan_kwargs_seen[0].get("complexity_tier") == "L3")

            # Floor rejection for review+L2 (and legacy alias audit+L1) before delegate launch.
            floor_rej = []
            for rej_role, rej_tier in (("review", "L2"), ("review", "L1"), ("advisor", "L2"), ("audit", "L2")):
                err_rej = io.StringIO()
                with patch("sys.stderr", err_rej):
                    rc_rej, argv_rej = delegate_argv(role=rej_role, complexity_tier=rej_tier)
                floor_rej.append(rc_rej == 2 and argv_rej == [] and "floor" in err_rej.getvalue())
            check("cmd_run rejects below-floor explicit --complexity-tier with exit 2 before launching delegate",
                  all(floor_rej))

            parsed_cx = []
            with patch.object(sys.modules[__name__], "cmd_run", side_effect=lambda ns: parsed_cx.append(ns) or 0):
                rc_cli_cx = main(["run", "--role", "project-coding", "--complexity-tier", "L4", "--owns", "a.py", "--", "Do"])
            err_cli_floor = io.StringIO()
            with patch("sys.stderr", err_cli_floor):
                rc_cli_floor = main(["run", "--role", "review", "--complexity-tier", "L2", "--", "Do", "work"])
            check("aw run CLI parses --complexity-tier and enforces role floor with exit 2",
                  rc_cli_cx == 0 and len(parsed_cx) == 1 and parsed_cx[0].complexity_tier == "L4"
                  and rc_cli_floor == 2 and "floor 'L3'" in err_cli_floor.getvalue())

            # Additive L0 lookup tier: accepted for scout, floor-rejected for project-coding/review.
            rc_l0_scout, argv_l0_scout = delegate_argv(role='scout', complexity_tier='L0', agent='luna', fresh=True)
            l0_floor_rej = []
            for l0_bad_role, l0_bad_floor in (('project-coding', 'L2'), ('review', 'L3')):
                err_l0 = io.StringIO()
                with patch('sys.stderr', err_l0):
                    rc_l0_bad, argv_l0_bad = delegate_argv(role=l0_bad_role, complexity_tier='L0')
                l0_floor_rej.append(rc_l0_bad == 2 and argv_l0_bad == []
                                    and f"floor '{l0_bad_floor}'" in err_l0.getvalue())
            parsed_l0 = []
            with patch.object(sys.modules[__name__], "cmd_run", side_effect=lambda ns: parsed_l0.append(ns) or 0):
                rc_cli_l0 = main(["run", "--role", "scout", "--complexity-tier", "L0", "--", "Lookup"])
            check("cmd_run accepts explicit L0 for scout (default scout stays L1) and rejects L0 on project-coding/review",
                  rc_l0_scout == 0 and flag_value(argv_l0_scout, "--complexity-tier") == 'L0'
                  and all(l0_floor_rej)
                  and rc_cli_l0 == 0 and len(parsed_l0) == 1 and parsed_l0[0].complexity_tier == 'L0'
                  and fleet_metrics.resolve_complexity(role='scout')['tier'] == 'L1'
                  and fleet_metrics.COMPLEXITY_TIERS == ('L1', 'L2', 'L3', 'L4'))
            b_l0_start = bmod.record_start(run_id='r_rt_l0_scout_start', role='scout', agent_id='luna',
                                           pool='gpt-pi', complexity_tier='L0', now=now)
            b_l0_wf = bmod.resolve_auto_workflow(
                'conv_rt_l0_scout', role='scout', explicit_tier='L0',
                workspace=repo, sessions_dir=os.path.join(td, 'no-sessions'), budget_dir=bdir)
            b_l0_rej = 0
            for l0_b_role in ('project-coding', 'review'):
                try:
                    bmod.record_start(run_id='r_rt_l0_bad_' + l0_b_role.replace('-', '_'),
                                      role=l0_b_role, complexity_tier='L0', now=now)
                except ValueError:
                    b_l0_rej += 1
            check("budget ledger/workflow L0 validation accepts scout and rejects project-coding/review",
                  b_l0_start.get('ok') is True and b_l0_wf['complexity_tier'] == 'L0' and b_l0_rej == 2)

            # Custom-role floor parity across routing plan, budget resolver and early runtime validation.
            custom_role_spec = {
                'label': 'Deep Ops', 'description': '', 'mode': 'write',
                'min_tier': 3, 'deadline_s': 600, 'wait_usd_per_min': 0.25,
                'bad_outcome_usd': 2.0, 'requires': [], 'inherit_from': 'project-coding',
            }
            rt_policy_path = os.environ['AGY_ROUTING_CONFIG']
            prior_rt_policy = open(rt_policy_path, 'rb').read() if os.path.exists(rt_policy_path) else None
            try:
                with open(rt_policy_path, 'w', encoding='utf-8') as rf:
                    json.dump({'custom_roles': {'deep-ops': custom_role_spec}}, rf)
                plan_l3 = rtmod.plan_for_role(bmod, rmod, 'deep-ops', owns_count=None, now=now)
                plan_l4 = rtmod.plan_for_role(bmod, rmod, 'deep-ops', owns_count=4, now=now)
                bud_l3 = bmod.resolve_auto_workflow(
                    'conv-custom-parity', role='deep-ops', owns_count=None,
                    workspace=repo, sessions_dir=os.path.join(td, 'no-sessions'))
                bud_l4 = bmod.resolve_auto_workflow(
                    'conv-custom-parity-2', role='deep-ops', owns_count=4,
                    workspace=repo, sessions_dir=os.path.join(td, 'no-sessions'))
                rc_c_l2, argv_c_l2 = delegate_argv(role='deep-ops', complexity_tier='L2', owns=[])
                rc_c_l3, argv_c_l3 = delegate_argv(role='deep-ops', complexity_tier='L3', owns=[])
                rc_c_l4, argv_c_l4 = delegate_argv(role='deep-ops', complexity_tier='L4', owns=[])
                check("custom role min_tier=3 parity across plan, budget workflow and runtime floor validation",
                      plan_l3['complexity_tier'] == 'L3' and plan_l4['complexity_tier'] == 'L4'
                      and bud_l3['complexity_tier'] == 'L3' and bud_l4['complexity_tier'] == 'L4'
                      and rc_c_l2 == 2 and argv_c_l2 == []
                      and rc_c_l3 == 0 and flag_value(argv_c_l3, '--complexity-tier') == 'L3'
                      and rc_c_l4 == 0 and flag_value(argv_c_l4, '--complexity-tier') == 'L4')
            finally:
                if prior_rt_policy is None:
                    if os.path.exists(rt_policy_path):
                        os.unlink(rt_policy_path)
                else:
                    with open(rt_policy_path, 'wb') as rf:
                        rf.write(prior_rt_policy)

            # Degraded-replacement parity: an auto-routed L4 winner that is 24h-degraded must fall back to another
            # Tier-4 pair only (never Tier 3/2), and exit 3 when no healthy Tier-4 replacement remains.
            rt_profiles = rtmod._defaults()["agent_profiles"]

            def role_tier(aid, role_id):
                return (rt_profiles.get(aid) or {}).get("roles", {}).get(role_id, 0)

            real_eval_routing = rtmod.evaluate_routing
            this_mod = sys.modules[__name__]

            def degraded_run(degraded_ids, **overrides):
                eval_tiers, err_deg = [], io.StringIO()

                def spy_eval(*pa, **pkw):
                    eval_tiers.append(pkw.get("complexity_tier", ""))
                    return real_eval_routing(*pa, **pkw)

                real_health = evaluate_runtime_health
                def fake_health(_runs, _outcomes, aid, *_a, **_kw):
                    result = real_health(_runs, _outcomes, aid, *_a, **_kw)
                    if aid in degraded_ids:
                        result.update(degraded=True, cooldown_hours_left=6.0)
                    return result
                with patch.object(rtmod, "evaluate_routing", side_effect=spy_eval), \
                        patch.object(this_mod, "evaluate_runtime_health", side_effect=fake_health), \
                        patch("sys.stderr", err_deg):
                    rc_d, argv_d = delegate_argv(agent=None, thinking=None, **overrides)
                return rc_d, argv_d, eval_tiers, err_deg.getvalue()

            for deg_role in ("project-coding", "review"):
                l4_plan = rtmod.plan_for_role(bmod, rmod, deg_role, complexity_tier="L4", now=time.time())
                l4_primary = l4_plan["agent_id"]
                rc_d4, argv_d4, tiers_d4, _ = degraded_run({l4_primary}, role=deg_role, complexity_tier="L4")
                replacement_d4 = argv_d4[0] if argv_d4 else None
                check(f"cmd_run degraded L4 {deg_role} winner falls back to another Tier-4 pair only",
                      role_tier(l4_primary, deg_role) == 4 and rc_d4 == 0
                      and replacement_d4 not in (None, l4_primary) and role_tier(replacement_d4, deg_role) == 4
                      and tiers_d4 == ["L4"]
                      and argv_d4[argv_d4.index("--complexity-tier") + 1] == "L4")
                flagships = {aid for aid in rmod.load_registry(reg_path).get("agents", {})
                             if role_tier(aid, deg_role) == 4}
                lower_healthy = {aid for aid in rmod.load_registry(reg_path).get("agents", {})
                                 if role_tier(aid, deg_role) == 3}
                rc_all4, argv_all4, tiers_all4, err_all4 = degraded_run(
                    flagships, role=deg_role, complexity_tier="L4")
                check(f"cmd_run exits 3 when every Tier-4 {deg_role} pair is degraded instead of downgrading to Tier 3",
                      len(flagships) >= 2 and lower_healthy and rc_all4 == 3 and argv_all4 == []
                      and tiers_all4 == ["L4"] and "24h-degraded" in err_all4)

            owns4 = ["src/a.py", "src/b.py", "src/c.py", "src/d.py"]
            l3_plan = rtmod.plan_for_role(bmod, rmod, "project-coding", owns_count=4, now=time.time())
            rc_d3, argv_d3, tiers_d3, _ = degraded_run({l3_plan["agent_id"]}, owns=owns4)
            check("cmd_run degraded owns-escalated L3 winner re-gates the replacement to Tier 3+",
                  l3_plan["complexity_tier"] == "L3" and rc_d3 == 0 and argv_d3
                  and argv_d3[0] != l3_plan["agent_id"] and role_tier(argv_d3[0], "project-coding") >= 3
                  and tiers_d3 == ["L3"] and "--complexity-tier" not in argv_d3
                  and argv_d3[argv_d3.index("--owns-count") + 1] == "4")
            plain_plan = rtmod.plan_for_role(bmod, rmod, "project-coding", now=time.time())
            rc_dp, argv_dp, tiers_dp, _ = degraded_run({plain_plan["agent_id"]})
            check("cmd_run degraded plain winner keeps the pooled legacy replacement (no tier slice)",
                  rc_dp == 0 and argv_dp and argv_dp[0] != plain_plan["agent_id"] and tiers_dp == [""])

            # Non-positive --timeout must fail fast (exit 2) before launching the delegate; it must never be treated
            # as "omitted" (planner timeout substitution + --planner-budget).
            bad_timeout_results = []
            for bad_timeout in (0, -5):
                err_buf = io.StringIO()
                with patch("sys.stderr", err_buf):
                    rc_bad, argv_bad = delegate_argv(specialty="backend-systems", timeout=bad_timeout)
                bad_timeout_results.append((bad_timeout, rc_bad, argv_bad, err_buf.getvalue()))
            check("cmd_run rejects --timeout 0 and --timeout -5 with exit 2 and a clear stderr error, never launching the delegate or appending --planner-budget",
                  all(rc_bad == 2 and argv_bad == [] and "--planner-budget" not in argv_bad
                      and "--timeout must be a positive integer" in err_text
                      for _, rc_bad, argv_bad, err_text in bad_timeout_results))

            # --- Sticky session reuse self-tests ---
            mod_k1 = _derive_module_key("project-coding", "backend-systems", ["./scripts//agent-runtime.py", "scripts/agent-budget.py"], None)
            mod_k2 = _derive_module_key("project-coding", "backend-systems", [], "Auth Core!!")
            mod_k3 = _derive_module_key("project-coding", "backend-systems", [], "!!!")
            mod_k4 = _derive_module_key("scout", "", [], None)
            mod_k5 = _derive_module_key("scout", "backend-systems", None, None)
            mod_klong = _derive_module_key("scout", None, ["a_very_long_top_level_directory_name_over_forty_eight_chars/x.py"], None)
            check("_derive_module_key normalizes module, owns prefixes, specialty, and role fallbacks",
                  mod_k1 == "owns:scripts" and mod_k2 == "mod:auth-core" and mod_k3 == "mod:default"
                  and mod_k4 == "role:scout" and mod_k5 == "spec:backend-systems"
                  and mod_klong.startswith("owns:") and len(mod_klong.split(":", 1)[1]) <= 48)

            stub_sticky = os.path.join(td, "stub-sticky.py")
            with open(stub_sticky, "w") as f:
                f.write(
                    "#!/usr/bin/env python3\n"
                    "import json, os, sys, time\n"
                    "args = sys.argv[1:]\n"
                    "bdir = os.environ['AGY_BUDGET_DIR']\n"
                    "run_id = os.environ.get('AGY_RUN_ID', 'r_sticky')\n"
                    "agent = args[0]\n"
                    "role = args[args.index('--role') + 1] if '--role' in args else 'project-coding'\n"
                    "ws = args[args.index('-C') + 1] if '-C' in args else os.getcwd()\n"
                    "sdir = args[args.index('-s') + 1] if '-s' in args else None\n"
                    "rc = int(os.environ.get('AGY_TEST_STICKY_RC') or '0')\n"
                    "log_path = os.environ.get('AGY_TEST_STICKY_LOG')\n"
                    "if log_path:\n"
                    "    with open(log_path, 'a') as lf:\n"
                    "        env = {k: v for k, v in os.environ.items() if k in ('AGY_STICKY_MANAGED', 'AGY_SESSION_POLICY', 'AGY_SESSION_ROTATE_REASON')}\n"
                    "        lf.write(json.dumps({'argv': args, 's': sdir, 'run_id': run_id, 'env': env}) + '\\n')\n"
                    "model = os.environ.get('AGY_TEST_STICKY_MODEL') or 'openai-codex/gpt-6.1-sol'\n"
                    "if sdir and os.environ.get('AGY_TEST_STICKY_WRITE_META', '1') != '0':\n"
                    "    os.makedirs(sdir, exist_ok=True)\n"
                    "    mp = os.path.join(sdir, 'meta.json')\n"
                    "    turns = 1\n"
                    "    if os.path.isfile(mp):\n"
                    "        try:\n"
                    "            with open(mp) as mf: turns = int(json.load(mf).get('turns') or 0) + 1\n"
                    "        except Exception:\n"
                    "            turns = 1\n"
                    "    if 'AGY_TEST_STICKY_TURNS' in os.environ:\n"
                    "        turns = int(os.environ['AGY_TEST_STICKY_TURNS'])\n"
                    "    meta = {'status': os.environ.get('AGY_TEST_STICKY_STATUS', 'ready' if rc == 0 else 'failed'),\n"
                    "            'turns': turns, 'agent_id': agent,\n"
                    "            'mode': 'write' if '--write' in args else 'read-only',\n"
                    "            'workspace': os.path.realpath(ws), 'model': model}\n"
                    "    with open(mp, 'w') as mf: json.dump(meta, mf)\n"
                    "usage = json.loads(os.environ.get('AGY_TEST_STICKY_USAGE') or '{\"input_tokens\": 100, \"cache_read_tokens\": 20}')\n"
                    "rec = {'ev': 'end', 'version': 2, 'run_id': run_id, 'task_id': run_id, 'ts': time.time(),\n"
                    "       'agent_id': agent, 'pool': 'gpt-pi', 'adapter': 'pi', 'model': model,\n"
                    "       'role': role, 'mode': 'write' if '--write' in args else 'read-only',\n"
                    "       'exit_code': rc, 'exit_class': 'ok' if rc == 0 else 'error',\n"
                    "       'quota_hit': rc == 75, 'usage': usage}\n"
                    "if sdir:\n"
                    "    rec['session_key'] = os.path.realpath(sdir)\n"
                    "if os.environ.get('AGY_TEST_STICKY_LEDGER'):\n"
                    "    rec.update(json.loads(os.environ['AGY_TEST_STICKY_LEDGER']))\n"
                    "if os.environ.get('AGY_TEST_STICKY_TRACE_REL'):\n"
                    "    rec['trace_rel'] = os.environ['AGY_TEST_STICKY_TRACE_REL']\n"
                    "with open(os.path.join(bdir, 'ledger.jsonl'), 'a') as lf:\n"
                    "    lf.write(json.dumps(rec) + '\\n')\n"
                    "sys.exit(rc)\n"
                )
            os.chmod(stub_sticky, 0o755)

            sticky_store_root = os.path.join(td, "sticky-store")
            sticky_case_seq = [0]

            def run_sticky(*, role="project-coding", agent="sol", owns=("scripts/x.py",), specialty=None,
                           module=None, fresh=False, session=None, with_new_flags=False, extra_env=None, store=None):
                bmod._save_reservations({})  # Session cases isolate policy, not cumulative provider consumption.
                sticky_case_seq[0] += 1
                scen_store = store or (extra_env or {}).get("store_dir") or os.path.join(sticky_store_root, f"case_{sticky_case_seq[0]}")
                log_path = os.path.join(td, f"sticky-log-{sticky_case_seq[0]}.jsonl")
                ns_kw = dict(role=role, specialty=specialty, owns=list(owns or []), agent=agent, thinking=None,
                             session=session, dir=repo, label="sticky-test", timeout=60, no_burn=False,
                             json=True, prompt=["Do", "sticky", "work"])
                if with_new_flags or module is not None or fresh:
                    ns_kw["module"] = module
                    ns_kw["fresh"] = fresh
                env_upd = {"AGY_SESSION_STORE_DIR": scen_store, "AGY_TEST_STICKY_LOG": log_path}
                for k, v in (extra_env or {}).items():
                    if k != "store_dir":
                        env_upd[k] = str(v)
                out_b, err_b = io.StringIO(), io.StringIO()
                with patch.dict(os.environ, env_upd), patch("sys.stdout", out_b), patch("sys.stderr", err_b):
                    rc = cmd_run(argparse.Namespace(**ns_kw), delegate_path=stub_sticky,
                                 budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
                out_lines = [ln for ln in out_b.getvalue().splitlines() if ln.strip()]
                summ = json.loads(out_lines[-1]) if out_lines else {}
                logged_s = []
                if os.path.isfile(log_path):
                    for ln in open(log_path).read().splitlines():
                        if ln.strip():
                            logged_s.append(json.loads(ln).get("s"))
                return rc, summ, logged_s, err_b.getvalue(), scen_store

            # 1. Two consecutive calls with same workspace + owns reuse exact gen_1 dir.
            basic_store = os.path.join(sticky_store_root, "basic")
            rc_s1, out_s1, s_s1, err_s1, _ = run_sticky(owns=["scripts/x.py"], store=basic_store)
            rc_s2, out_s2, s_s2, err_s2, _ = run_sticky(owns=["scripts/x.py"], store=basic_store)
            check("sticky session reuses exact same -s .../gen_1 directory across consecutive runs (sticky_fresh -> sticky_reuse)",
                  rc_s1 == 0 and rc_s2 == 0 and out_s1.get("session_policy") == "sticky_fresh"
                  and out_s2.get("session_policy") == "sticky_reuse" and s_s1 and s_s1[0] == s_s2[0]
                  and bool(s_s1[0]) and s_s1[0].endswith("gen_1")
                  and out_s1.get("module_key") == "owns:scripts" and "STICKY_SESSION: sticky_reuse" in err_s2
                  and "session_rotate_reason" not in out_s2)

            # Explicit -s keeps pinned behavior.
            pinned_dir = os.path.join(td, "pinned-state")
            rc_sp, out_sp, s_sp, _, _ = run_sticky(session=pinned_dir, with_new_flags=True)
            check("explicit -s session keeps exact pinned directory and session_policy=explicit",
                  rc_sp == 0 and out_sp.get("session_policy") == "explicit" and s_sp == [pinned_dir])

            # 2. --module groups sessions explicitly across runs (even with different owns/specialty).
            mod_store = os.path.join(sticky_store_root, "mod")
            rc_m1, out_m1, s_m1, _, _ = run_sticky(owns=["app.py"], module="Auth Core", with_new_flags=True, store=mod_store)
            rc_m2, out_m2, s_m2, _, _ = run_sticky(owns=["new.txt"], specialty="backend-systems",
                                                  module="Auth Core", with_new_flags=True, store=mod_store)
            rc_m3, out_m3, s_m3, _, _ = run_sticky(owns=["app.py"], module="OtherMod", with_new_flags=True, store=mod_store)
            check("--module groups sessions across different owns/specialty and separates distinct module slugs",
                  rc_m1 == 0 and rc_m2 == 0 and rc_m3 == 0 and out_m1.get("module_key") == "mod:auth-core"
                  and out_m2.get("session_policy") == "sticky_reuse" and s_m1[0] == s_m2[0]
                  and s_m3[0] != s_m1[0] and out_m3.get("session_policy") == "sticky_fresh")

            # 3. --fresh and legacy Namespace without fresh/module attribute opt out cleanly.
            rc_f, out_f, s_f, _, _ = run_sticky(module="FreshMod", fresh=True)
            rc_legacy, out_legacy, s_legacy, _, _ = run_sticky(owns=["scripts/x.py"], store=os.path.join(sticky_store_root, "legacy"))
            check("--fresh bypasses sticky reuse (stateless, no -s) and bare Namespace stays backwards compatible",
                  rc_f == 0 and out_f.get("session_policy") == "stateless" and s_f == [None]
                  and "-s" not in s_f and rc_legacy == 0 and out_legacy.get("session_policy") in ("sticky_fresh", "sticky_reuse"))

            # 4. review / advisor roles and stateless adapters stay stateless.
            rc_rv, out_rv, s_rv, _, _ = run_sticky(role="review", agent="sol", owns=["app.py"])
            rc_ad, out_ad, s_ad, _, _ = run_sticky(role="advisor", agent="sol", owns=["app.py"])
            rc_gk, out_gk, s_gk, _, _ = run_sticky(role="project-coding", agent="grok", owns=["app.py"])
            check("review and advisor roles and stateless adapter (grok) never auto-sticky",
                  rc_rv == 0 and out_rv.get("session_policy") == "stateless" and s_rv == [None]
                  and rc_ad == 0 and out_ad.get("session_policy") == "stateless" and s_ad == [None]
                  and rc_gk == 0 and out_gk.get("session_policy") == "stateless" and s_gk == [None])

            # 5a. Rotation: max_turns (with reuse up to limit, then rotation + pruning).
            mt_env = {"AGY_STICKY_MAX_TURNS": "2", "store_dir": os.path.join(sticky_store_root, "turns-slot")}
            rc_t1, out_t1, s_t1, _, _ = run_sticky(owns=["scripts/turns.py"], extra_env=mt_env)
            rc_t2, out_t2, s_t2, _, _ = run_sticky(owns=["scripts/turns.py"], extra_env=mt_env)
            rc_t3, out_t3, s_t3, _, _ = run_sticky(owns=["scripts/turns.py"], extra_env=mt_env)
            check("max_turns reuses below limit then rotates gen_1 -> gen_2",
                  out_t1.get("session_policy") == "sticky_fresh" and out_t2.get("session_policy") == "sticky_reuse"
                  and s_t1 == s_t2 and out_t3.get("session_policy") == "sticky_rotated"
                  and out_t3.get("session_rotate_reason") == "max_turns"
                  and s_t3[0] and s_t3[0].endswith("gen_2") and s_t3[0] != s_t1[0])

            # Pruning keeps current gen and at most 1 previous gen.
            prune_env = {"AGY_STICKY_MAX_TURNS": "1", "store_dir": mt_env["store_dir"]}
            run_sticky(owns=["scripts/turns.py"], extra_env=prune_env)
            rc_tp, out_tp, s_tp, _, _ = run_sticky(owns=["scripts/turns.py"], extra_env=prune_env)
            # s_t1[0] is .../slot_hash/gen_1 -> its dirname is slot_dir
            slot_dir_real = os.path.dirname(s_t1[0])
            remaining_gens = sorted(d for d in os.listdir(slot_dir_real) if re.fullmatch(r"gen_\d+", d))
            check("old generation directories are pruned keeping only current and one previous gen",
                  rc_tp == 0 and out_tp.get("session_policy") == "sticky_rotated"
                  and len(remaining_gens) == 2 and os.path.basename(s_tp[0]) in remaining_gens
                  and os.path.basename(s_t3[0]) not in remaining_gens)

            # 5b. Rotation: context_limit.
            ctx_env = {"AGY_STICKY_MAX_CONTEXT_TOKENS": "1000",
                       "AGY_TEST_STICKY_USAGE": json.dumps({"input_tokens": 1500, "cache_read_tokens": 500}),
                       "store_dir": os.path.join(sticky_store_root, "ctx-slot")}
            rc_c1, out_c1, s_c1, _, _ = run_sticky(owns=["scripts/ctx.py"], extra_env=ctx_env)
            rc_c2, out_c2, s_c2, _, _ = run_sticky(owns=["scripts/ctx.py"], extra_env=ctx_env)
            check("context_limit rotation triggers gen_1 -> gen_2 when context tokens exceed threshold",
                  rc_c1 == 0 and out_c1.get("session_policy") == "sticky_fresh"
                  and out_c2.get("session_policy") == "sticky_rotated"
                  and out_c2.get("session_rotate_reason") == "context_limit"
                  and s_c2[0] and s_c2[0].endswith("gen_2"))

            # 5c. Rotation: ttl_expired.
            ttl_store = os.path.join(sticky_store_root, "ttl-slot")
            rc_l1, out_l1, s_l1, _, _ = run_sticky(owns=["scripts/ttl.py"], extra_env={"store_dir": ttl_store})
            slot_dir_ttl = os.path.dirname(s_l1[0])
            slot_doc = json.load(open(os.path.join(slot_dir_ttl, "slot.json")))
            slot_doc["last_ts"] = time.time() - 90000
            with open(os.path.join(slot_dir_ttl, "slot.json"), "w") as sf:
                json.dump(slot_doc, sf)
            rc_l2, out_l2, s_l2, _, _ = run_sticky(owns=["scripts/ttl.py"],
                                                  extra_env={"store_dir": ttl_store, "AGY_STICKY_TTL_SEC": "86400"})
            check("ttl_expired rotation triggers gen_1 -> gen_2 after TTL window",
                  rc_l1 == 0 and out_l2.get("session_policy") == "sticky_rotated"
                  and out_l2.get("session_rotate_reason") == "ttl_expired" and s_l2[0].endswith("gen_2"))

            # 5d. Rotation: rc=75 -> prior_handoff.
            h75_store = os.path.join(sticky_store_root, "h75-slot")
            rc_h1, out_h1, s_h1, _, _ = run_sticky(owns=["scripts/h75.py"],
                                                  extra_env={"store_dir": h75_store, "AGY_TEST_STICKY_RC": "75"})
            rc_h2, out_h2, s_h2, _, _ = run_sticky(owns=["scripts/h75.py"], extra_env={"store_dir": h75_store})
            check("prior rc=75 handoff rotates to a clean generation with reason=prior_handoff",
                  rc_h1 == 75 and out_h1.get("quota_handoff") is True
                  and out_h2.get("session_policy") == "sticky_rotated"
                  and out_h2.get("session_rotate_reason") == "prior_handoff"
                  and s_h2[0].endswith("gen_2") and s_h2[0] != s_h1[0])

            # 5e. Rotation: prior_outcome == fail (clean exit but user-rated fail).
            po_store = os.path.join(sticky_store_root, "po-slot")
            rc_p1, out_p1, s_p1, _, _ = run_sticky(owns=["scripts/po.py"], extra_env={"store_dir": po_store})
            bmod.record_outcome(out_p1["run_id"], "fail", source="user", note="broken output")
            rc_p2, out_p2, s_p2, _, _ = run_sticky(owns=["scripts/po.py"], extra_env={"store_dir": po_store})
            check("prior_outcome rotates gen_1 -> gen_2 when prior run is rated fail",
                  rc_p1 == 0 and out_p1.get("session_policy") == "sticky_fresh"
                  and out_p2.get("session_policy") == "sticky_rotated"
                  and out_p2.get("session_rotate_reason") == "prior_outcome" and s_p2[0].endswith("gen_2"))

            # 5f. Rotation: branch_changed.
            orig_branch = (_git_out(repo, ["rev-parse", "--abbrev-ref", "HEAD"]) or "").strip()
            br_store = os.path.join(sticky_store_root, "br-slot")
            rc_b1, out_b1, s_b1, _, _ = run_sticky(owns=["scripts/br.py"], extra_env={"store_dir": br_store})
            subprocess.run(["git", "-C", repo, "checkout", "-q", "-b", "sticky-test-branch-b"], check=True)
            try:
                rc_b2, out_b2, s_b2, _, _ = run_sticky(owns=["scripts/br.py"], extra_env={"store_dir": br_store})
            finally:
                subprocess.run(["git", "-C", repo, "checkout", "-q", orig_branch], check=True)
            check("branch_changed rotation triggers gen_1 -> gen_2 when git branch switches",
                  rc_b1 == 0 and out_b2.get("session_policy") == "sticky_rotated"
                  and out_b2.get("session_rotate_reason") == "branch_changed" and s_b2[0].endswith("gen_2"))

            # 6. Concurrent slot.lock contention falls back to sticky_busy_stateless without -s.
            lk_store = os.path.join(sticky_store_root, "lock-slot")
            rc_k1, out_k1, s_k1, _, _ = run_sticky(owns=["scripts/lk.py"], extra_env={"store_dir": lk_store})
            slot_dir_lk = os.path.dirname(s_k1[0])
            lock_path_lk = os.path.join(slot_dir_lk, "slot.lock")
            fd_hold = os.open(lock_path_lk, os.O_RDWR)
            fcntl.flock(fd_hold, fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                rc_k2, out_k2, s_k2, err_k2, _ = run_sticky(owns=["scripts/lk.py"], extra_env={"store_dir": lk_store})
            finally:
                fcntl.flock(fd_hold, fcntl.LOCK_UN)
                os.close(fd_hold)
            rc_k3, out_k3, s_k3, _, _ = run_sticky(owns=["scripts/lk.py"], extra_env={"store_dir": lk_store})
            check("active flock contention on slot.lock falls back to sticky_busy_stateless without passing locked STATE_DIR",
                  out_k2.get("session_policy") == "sticky_busy_stateless" and s_k2 == [None]
                  and "sticky_busy_stateless" in err_k2 and rc_k3 == 0 and out_k3.get("session_policy") == "sticky_reuse"
                  and s_k3[0] == s_k1[0])

            # 7. Sticky bookkeeping failures never lose delegate rc or JSON summary.
            fs_out = io.StringIO()
            with patch("sys.stdout", fs_out), patch("sys.stderr", io.StringIO()), \
                    patch.dict(globals(), {"_record_sticky_result": Mock(side_effect=OSError("disk full"))}):
                rc_fs = cmd_run(argparse.Namespace(**dict(role="project-coding", specialty=None, owns=["scripts/fs.py"],
                    agent="sol", thinking=None, session=None, dir=repo, label="fs-test", timeout=60, no_burn=False,
                    json=True, prompt=["Do", "work"])), delegate_path=stub_sticky,
                    budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod)
            fs_summary = json.loads(fs_out.getvalue().strip().splitlines()[-1])
            check("sticky bookkeeping filesystem errors preserve delegate exit code and JSON summary",
                  rc_fs == 0 and fs_summary.get("exit_code") == 0 and fs_summary.get("session_policy") == "sticky_fresh")

            # Regression 1 (P0): real delegate meta.json status "ready" reuses; handoff/failed rotate meta_unhealthy.
            ready_store2 = os.path.join(sticky_store_root, "ready-status-2")
            _, out_r1, s_r1, _, _ = run_sticky(owns=["scripts/rdy2.py"], extra_env={"store_dir": ready_store2})
            with open(os.path.join(s_r1[0], "meta.json")) as mf:
                real_meta_doc = json.load(mf)
            rc_rd2, out_rd2, s_rd2, _, _ = run_sticky(owns=["scripts/rdy2.py"], extra_env={"store_dir": ready_store2})
            status_results = []
            for bad_st in ("handoff", "failed"):
                st_store = os.path.join(sticky_store_root, f"meta-{bad_st}-status")
                run_sticky(owns=["scripts/rdy3.py"], extra_env={"store_dir": st_store, "AGY_TEST_STICKY_STATUS": bad_st})
                _, out_bst, s_bst, _, _ = run_sticky(owns=["scripts/rdy3.py"], extra_env={"store_dir": st_store})
                status_results.append((out_bst.get("session_policy"), out_bst.get("session_rotate_reason"), bool(s_bst and s_bst[0].endswith("gen_2"))))
            check("meta.json status ready reuses cleanly while handoff and failed rotate as meta_unhealthy",
                  real_meta_doc.get("status") == "ready" and out_r1.get("session_policy") == "sticky_fresh"
                  and out_rd2.get("session_policy") == "sticky_reuse" and s_rd2 == s_r1
                  and status_results == [("sticky_rotated", "meta_unhealthy", True)] * 2)

            # Regression 2 (P1): registry stateful_resume=False adapters (codex, grok, kimi-cli) stay stateless.
            rc_cdx, out_cdx, s_cdx, _, _ = run_sticky(role="project-coding", agent="codex", owns=["app.py"])
            check("codex adapter with stateful_resume False stays stateless (no -s passed)",
                  rc_cdx == 0 and out_cdx.get("session_policy") == "stateless" and s_cdx == [None]
                  and _adapter_supports_sticky("codex", rmod) is False
                  and _adapter_supports_sticky("grok", rmod) is False
                  and _adapter_supports_sticky("kimi-cli", rmod) is False
                  and _adapter_supports_sticky("pi", rmod) is True)

            # Regression 3 (P1): orphaned pre-existing gen_2 is skipped and pruned locked gens are skipped.
            orph_store = os.path.join(sticky_store_root, "orph-slot")
            _, _, s_or1, _, _ = run_sticky(owns=["scripts/orph.py"], extra_env={"store_dir": orph_store})
            slot_dir_orph = os.path.dirname(s_or1[0])
            orph_gen2 = os.path.join(slot_dir_orph, "gen_2")
            os.makedirs(orph_gen2)
            with open(os.path.join(orph_gen2, "orphan.txt"), "w") as of:
                of.write("interrupted generation\n")
            rc_or2, out_or2, s_or2, _, _ = run_sticky(
                owns=["scripts/orph.py"],
                extra_env={"store_dir": orph_store, "AGY_STICKY_MAX_TURNS": "1"})

            pr_slot = os.path.join(td, "prune-guard-slot")
            for g in (1, 2, 3, 4):
                os.makedirs(os.path.join(pr_slot, f"gen_{g}"))
            with open(os.path.join(pr_slot, "gen_1", "meta.json"), "w") as mf:
                json.dump({"status": "ready"}, mf)
            with open(os.path.join(pr_slot, "gen_3", "meta.json"), "w") as mf:
                json.dump({"status": "in_flight"}, mf)
            lk1_path = os.path.join(pr_slot, "gen_1", ".lock")
            with open(lk1_path, "w") as lf:
                pass
            fd_lk1 = os.open(lk1_path, os.O_RDWR)
            fcntl.flock(fd_lk1, fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                _record_sticky_result(
                    {"slot_dir": pr_slot, "gen": 4, "module_key": "owns:prune",
                     "sticky_dir": os.path.join(pr_slot, "gen_4"), "branch": None},
                    repo, "project-coding", "", 0, "r_prune_guard_test", "sol", False)
            finally:
                fcntl.flock(fd_lk1, fcntl.LOCK_UN)
                os.close(fd_lk1)
            check("rotation skips orphaned gen_2 to atomically allocate gen_3 and pruning skips locked gens",
                  rc_or2 == 0 and out_or2.get("session_policy") == "sticky_rotated"
                  and s_or2[0] and s_or2[0].endswith("gen_3") and os.path.isfile(os.path.join(orph_gen2, "orphan.txt"))
                  and os.path.isdir(os.path.join(pr_slot, "gen_1"))
                  and not os.path.exists(os.path.join(pr_slot, "gen_2"))
                  and os.path.isdir(os.path.join(pr_slot, "gen_4")))

            # Regression 4 (P1): final-turn context from trace + conservative non-averaged in_total fallback.
            tr_rel = "runs/r_sticky_trace_ctx/trace.jsonl"
            tr_full = os.path.join(bdir, "runs", "r_sticky_trace_ctx", "trace.jsonl")
            os.makedirs(os.path.dirname(tr_full), exist_ok=True)
            with open(tr_full, "w", encoding="utf-8") as tf:
                for in_tok in (20000, 50000, 80000, 120000):
                    tf.write(json.dumps({"ev": "turn", "usage": {"in_total": in_tok, "in_uncached": in_tok // 4,
                                                                      "cache_read": in_tok * 3 // 4, "cache_write": 0}}) + "\n")
            tr_store = os.path.join(sticky_store_root, "trace-ctx-slot")
            run_sticky(owns=["scripts/tc.py"], extra_env={
                "store_dir": tr_store, "AGY_TEST_STICKY_TRACE_REL": tr_rel,
                "AGY_TEST_STICKY_USAGE": json.dumps({"in_total": 30000})})
            rc_tc2, out_tc2, s_tc2, _, _ = run_sticky(
                owns=["scripts/tc.py"],
                extra_env={"store_dir": tr_store, "AGY_STICKY_MAX_CONTEXT_TOKENS": "100000"})

            agg_store = os.path.join(sticky_store_root, "agg-ctx-slot")
            run_sticky(owns=["scripts/agc.py"], extra_env={
                "store_dir": agg_store, "AGY_TEST_STICKY_TURNS": "4",
                "AGY_TEST_STICKY_USAGE": json.dumps({"in_total": 120000, "in_uncached": 20000, "cache_read": 100000})})
            rc_ag2, out_ag2, s_ag2, _, _ = run_sticky(
                owns=["scripts/agc.py"],
                extra_env={"store_dir": agg_store, "AGY_STICKY_MAX_CONTEXT_TOKENS": "100000"})
            ctx_from_trace = _latest_session_context_tokens(
                {"usage": {"in_total": 30000}, "turns": 4, "trace_rel": tr_rel}, bmod)
            ctx_from_agg = _latest_session_context_tokens({"usage": {"in_total": 120000}, "turns": 4}, bmod)
            check("final-turn context check reads last trace turn (120k) and non-averaged in_total to rotate context_limit",
                  ctx_from_trace == 120000 and ctx_from_agg == 120000
                  and out_tc2.get("session_policy") == "sticky_rotated"
                  and out_tc2.get("session_rotate_reason") == "context_limit" and s_tc2[0].endswith("gen_2")
                  and rc_ag2 == 0 and out_ag2.get("session_policy") == "sticky_rotated"
                  and out_ag2.get("session_rotate_reason") == "context_limit" and s_ag2[0].endswith("gen_2"))

            # Automatically bound workflows: the boundary is seen before the delegate resolves or mints an id.
            wf_store_path = bmod._active_workflows_path()

            def wf_state():
                return (os.stat(wf_store_path).st_mtime_ns, open(wf_store_path, "rb").read()) if os.path.exists(wf_store_path) else None

            def last_child():
                with open(os.path.join(td, f"sticky-log-{sticky_case_seq[0]}.jsonl")) as lf:
                    return json.loads(lf.read().splitlines()[-1])

            wf_conv = "conv-sticky-peek"
            wf_first = bmod.resolve_auto_workflow(wf_conv, role="project-coding", workspace=repo)["workflow_id"]
            wf_env = {"store_dir": os.path.join(sticky_store_root, "auto-wf"), "ANTIGRAVITY_CONVERSATION_ID": wf_conv,
                      "AGY_WORKFLOW_ID": "", "AGY_TEST_STICKY_LEDGER": json.dumps({"workflow_id": wf_first, "context": {
                          "first_turn_tokens": 1000, "peak_turn_tokens": 130000, "last_turn_tokens": 130000}})}
            wf_before = wf_state()
            _, wf_o1, _, _, _ = run_sticky(owns=["scripts/wf.py"], extra_env=wf_env)
            wf_child_fresh = last_child()
            _, wf_o2, wf_s2, _, _ = run_sticky(owns=["scripts/wf.py"], extra_env=wf_env)
            wf_child_reuse = last_child()
            wf_untouched = wf_state() == wf_before
            chk_base = ["session-check", "--state-dir", wf_s2[0], "--agent", "sol", "--model", "openai-codex/gpt-6.1-sol",
                        "--mode", "write", "--workspace", repo, "--json"]

            def peeked_check(*flags, **env):
                out = io.StringIO()
                with patch.dict(os.environ, dict({"ANTIGRAVITY_CONVERSATION_ID": wf_conv, "AGY_WORKFLOW_ID": ""}, **env)), \
                        patch("sys.stdout", out):
                    rc = main(chk_base + list(flags))
                return rc, json.loads(out.getvalue())["reason"]

            chk_same = peeked_check()
            bmod.complete_active_workflow("accepted", parent_conv_id=wf_conv, workspace=repo)
            wf_closed = wf_state()
            chk_unminted = peeked_check()
            wf_second = bmod.resolve_auto_workflow(wf_conv, role="project-coding", workspace=repo)["workflow_id"]
            wf_reopened = wf_state()
            chk_results = [chk_same, chk_unminted, peeked_check(), peeked_check("--workflow-id", wf_first),
                           peeked_check("--workflow-id", ""), peeked_check(AGY_WORKFLOW_ID=wf_first),
                           peeked_check(ANTIGRAVITY_CONVERSATION_ID="")]
            chk_untouched = wf_state() == wf_reopened and wf_closed != wf_reopened
            check("session-check peeks the active workflow read-only when --workflow-id is omitted and honors flag, env and opt-out",
                  chk_results == [(0, "soft_context_high"), (0, "soft_context_boundary"), (0, "soft_context_boundary"),
                                  (0, "soft_context_high"), (0, "soft_context_high"), (0, "soft_context_high"), (0, "soft_context_high")]
                  and chk_untouched)
            _, wf_o3, wf_s3, _, _ = run_sticky(owns=["scripts/wf.py"], extra_env=wf_env)
            wf_child_rotated = last_child()
            check("sticky reuse keeps a large session inside its auto-bound workflow and rotates once a new one is active",
                  wf_first != wf_second and wf_o1.get("session_policy") == "sticky_fresh"
                  and wf_o2.get("session_policy") == "sticky_reuse" and wf_untouched
                  and wf_o3.get("session_rotate_reason") == "soft_context_boundary" and wf_s3 != wf_s2
                  and wf_state() == wf_reopened)
            nested_env = {"AGY_STICKY_MANAGED": "1", "AGY_SESSION_POLICY": "sticky_rotated", "AGY_SESSION_ROTATE_REASON": "max_turns"}
            run_sticky(session=os.path.join(td, "pinned-marker"), extra_env=nested_env)
            wf_child_explicit = last_child()
            run_sticky(module="FreshMarker", fresh=True, extra_env=nested_env)
            check("managed sticky dirs hand AGY_STICKY_MANAGED and policy/reason to the delegate; explicit and stateless runs never inherit them",
                  [c["env"] for c in (wf_child_fresh, wf_child_reuse, wf_child_rotated, wf_child_explicit, last_child())]
                  == [{"AGY_STICKY_MANAGED": "1", "AGY_SESSION_POLICY": "sticky_fresh"},
                      {"AGY_STICKY_MANAGED": "1", "AGY_SESSION_POLICY": "sticky_reuse"},
                      {"AGY_STICKY_MANAGED": "1", "AGY_SESSION_POLICY": "sticky_rotated",
                       "AGY_SESSION_ROTATE_REASON": "soft_context_boundary"}, {}, {}])

            # Out-of-order snapshot replay: the physically last record is a stale copy of turn 1.
            replay_dir = os.path.join(bdir, "runs", "r_replay")
            os.makedirs(replay_dir)
            with open(os.path.join(replay_dir, "trace.jsonl"), "w") as tf:
                for idx, total in ((1, 20000), (3, 160000), (2, 90000), (1, 21000)):
                    tf.write(json.dumps({"ev": "turn", "idx": idx, "usage": {"in_total": total, "coverage": "full"}}) + "\n")
            replay_row = {"run_id": "r_replay", "session_key": "/s/replay", "ts": now - 60, "exit_code": 0, "exit_class": "ok",
                          "adapter": "pi", "turns": 3, "model": "openai-codex/gpt-6.1-sol", "usage": {"in_total": 270000}}
            replay = [evaluate_session_policy(
                session_dir="/s/replay", meta={"status": "ready", "turns": 1}, meta_exists=True, agent="sol", mode="write",
                workspace=repo, model="openai-codex/gpt-6.1-sol", now=now, runs=[replay_row], outcomes={}, budget_mod=bmod,
                enforce=True, slot_info=slot) for slot in ({"last_ts": now - 60, "last_exit_code": 0}, None)]
            check("out-of-order snapshot replay gives sticky and explicit sessions the same hard-limit verdict",
                  _latest_session_context_tokens(dict(replay_row, trace_rel="runs/r_replay/trace.jsonl"), bmod) == 21000
                  and [(v["decision"], v["reason"], v["last_ctx"], v["projected_peak"]) for v in replay]
                  == [("ROTATE", "context_limit", 160000, 225000), ("RESUME_BLOCKED", "context_limit", 160000, 225000)])

            cli_wf_args = []
            with patch.object(sys.modules[__name__], "cmd_run", side_effect=lambda ns: cli_wf_args.append(ns.workflow) or 0):
                for flags in ([], ["--workflow", wf_first], ["--workflow="]):
                    main(["run", "--role", "scout", *flags, "--", "Ping"])
            wf_flag_ns = dict(role="project-coding", specialty=None, owns=["scripts/wfflag.py"], agent="sol", thinking=None,
                              session=None, dir=repo, label="", timeout=60, no_burn=False, json=True, prompt=["Do"])
            wf_flag_rcs, wf_flag_log = [], os.path.join(td, "wf-flag.jsonl")
            with patch.dict(os.environ, {"AGY_SESSION_STORE_DIR": os.path.join(sticky_store_root, "wf-flag"), "AGY_TEST_STICKY_LOG": wf_flag_log}), \
                    patch("sys.stdout", io.StringIO()), patch("sys.stderr", io.StringIO()):
                for value in (wf_first, "", "bad id"):
                    wf_flag_rcs.append(cmd_run(argparse.Namespace(**wf_flag_ns, workflow=value), delegate_path=stub_sticky,
                                               budget_mod=bmod, reg_mod=rmod, routing_mod=rtmod))
            with open(wf_flag_log) as lf:
                wf_flag_argv = [json.loads(line)["argv"] for line in lf]
            check("aw run --workflow forwards the id or opt-out to the delegate and rejects malformed ids before dispatch",
                  cli_wf_args == [None, wf_first, ""] and wf_flag_rcs == [0, 0, 2]
                  and [[a for a in argv if a.startswith("--workflow")] for argv in wf_flag_argv] == [[f"--workflow={wf_first}"], ["--workflow="]])

            cli_sticky_args = []
            with patch.object(sys.modules[__name__], "cmd_run", side_effect=lambda ns: cli_sticky_args.append(ns) or 0):
                rc_cli_mod = main(["run", "--role", "scout", "--module", "Infra/Net", "--stateless", "--", "Ping"])
                rc_cli_fresh = main(["run", "--role", "scout", "--fresh", "--", "Ping"])
            check("CLI flags --module, --fresh and --stateless parse onto module and dest=fresh",
                  rc_cli_mod == 0 and rc_cli_fresh == 0 and len(cli_sticky_args) == 2
                  and cli_sticky_args[0].module == "Infra/Net" and cli_sticky_args[0].fresh is True
                  and cli_sticky_args[1].module is None and cli_sticky_args[1].fresh is True)

    # Shared session policy: pure decisions on synthetic ledger rows, sticky and explicit surfaces side by side.
    policy_budget = _load_sibling("agent-budget.py", "rt_policy_budget")
    SOL, K3 = "openai-codex/gpt-6.1-sol", "kimi-coding/k3"

    def session_run(last_ctx, *, ts=now - 60, model=SOL, peak=None, compacted=False, **extra):
        context = {"first_turn_tokens": 1000, "peak_turn_tokens": peak or last_ctx, "last_turn_tokens": last_ctx,
                   "compacted": compacted, "compaction_source": "inferred" if compacted else None}
        return dict({"run_id": f"r_{int(ts)}", "session_key": "/s/one", "ts": ts, "model": model, "exit_code": 0,
                     "exit_class": "ok", "workflow_id": "wf_aaaaaa", "context": context}, **extra)

    def policy(rows, *, sticky=False, model=SOL, env=None, outcomes=None, meta=None, **kw):
        meta_doc = dict({"status": "ready", "turns": 1, "agent_id": "a", "model": model, "mode": "write", "workspace": "/w"}, **(meta or {}))
        if sticky:
            kw["slot_info"] = dict({"last_ts": now - 60, "last_exit_code": rows[-1]["exit_code"] if rows else 0,
                                    "dirty": bool(rows and rows[-1]["exit_code"])}, **kw.pop("slot", {}))
        clean_env = {k: v for k, v in os.environ.items() if not k.startswith("AGY_STICKY_")}
        with patch.dict(os.environ, dict(clean_env, **(env or {})), clear=True):
            return evaluate_session_policy(**dict(dict(
                session_dir="/s/one", meta=meta_doc, meta_exists=True, agent="a", mode="write", workspace="/w",
                model=model, now=now, runs=rows, outcomes=outcomes or {}, budget_mod=policy_budget), **kw))

    def brief(verdict):
        return verdict["decision"], verdict["reason"]

    limit_edge = [brief(policy([session_run(n)], sticky=st, enforce=True)) for st in (True, False) for n in (152599, 152600)]
    check("predictive peak rotates sticky and blocks explicit resume once last_ctx + growth reaches 80% of 272k",
          limit_edge == [("REUSE_WITH_WARNING", "soft_context_high"), ("ROTATE", "context_limit"),
                         ("REUSE_WITH_WARNING", "soft_context_high"), ("RESUME_BLOCKED", "context_limit")])
    big_1m, big_unknown = (policy([session_run(180000, model=m)], model=m, enforce=True) for m in (K3, "mystery-model"))
    check("a 1M window keeps the 180k session that 272k or unknown windows would block",
          brief(big_1m) == ("REUSE_WITH_WARNING", "soft_context_high")
          and (big_1m["window_tokens"], big_1m["soft_limit"], big_1m["hard_limit"], big_1m["projected_peak"]) == (1000000, 120000, 500000, 245000)
          and _context_limits(1000000) == (120000, 500000, False)
          and _context_limits(200000) == (90000, 160000, False)
          and brief(policy([session_run(180000)], enforce=True)) == ("RESUME_BLOCKED", "context_limit")
          and brief(big_unknown) == ("RESUME_BLOCKED", "context_limit")
          and (big_unknown["window_tokens"], big_unknown["hard_limit"]) == (None, 220000)
          and brief(policy([session_run(735000, model=K3)], model=K3, sticky=True)) == ("ROTATE", "context_limit"))
    cap_env, growth_env = {"AGY_STICKY_MAX_CONTEXT_TOKENS": "100000"}, {"AGY_STICKY_EXPECTED_GROWTH": "150000"}
    check("explicit context cap compares observed context while expected growth tunes the dynamic projection",
          [policy([session_run(n)], sticky=True, env=cap_env)["reason"] for n in (99999, 100000)] == [None, "context_limit"]
          and policy([session_run(70000)], sticky=True, env=growth_env)["reason"] == "context_limit"
          and policy([session_run(70000)], sticky=True)["decision"] == "REUSE")
    boundary = [brief(policy([session_run(130000, **row_kw)], sticky=st, workflow_id=wf)) for st in (True, False) for row_kw, wf in (
        ({}, "wf_aaaaaa"), ({}, "wf_bbbbbb"), ({"timing": {"timeout_extensions": 2}}, "wf_aaaaaa"),
        ({"timing": {"timeout_extensions": 1}}, ""))]
    check("soft context only cuts at a workflow change or after repeated extensions, never a healthy same-workflow session",
          boundary == [("REUSE_WITH_WARNING", "soft_context_high"), ("ROTATE", "soft_context_boundary"),
                       ("ROTATE", "soft_context_boundary"), ("REUSE_WITH_WARNING", "soft_context_high"),
                       ("REUSE_WITH_WARNING", "soft_context_high"), ("REUSE_WITH_WARNING", "soft_context_boundary"),
                       ("REUSE_WITH_WARNING", "soft_context_boundary"), ("REUSE_WITH_WARNING", "soft_context_high")]
          and brief(policy([session_run(50000)], sticky=True, workflow_id="wf_bbbbbb")) == ("REUSE", None))
    shrunk = [session_run(40000, peak=150000, compacted=True)]
    check("compaction rotates sticky sessions but only warns on explicit resume",
          brief(policy(shrunk, sticky=True)) == ("ROTATE", "compacted")
          and brief(policy(shrunk, enforce=True)) == ("REUSE_WITH_WARNING", "compacted")
          and policy(shrunk)["compacted"] is True and policy(shrunk)["peak_ctx"] == 150000)

    def timed_out(exit_class, age, **extra):
        return session_run(20000, ts=now - age, exit_code=124, exit_class=exit_class, **extra)
    first_timeout, ok_run = [timed_out("timeout_working", 60)], session_run(20000, ts=now - 120)
    twice = [timed_out("timeout_in_tool", 90), timed_out("timeout_generating", 60)]
    auto_fail = {"r_%d" % (now - 60): {"label": "fail", "source": "auto-exit"}}
    interrupted = {"status": "interrupted"}
    check("first progressing timeout allows one closing resume; a repeated or stalled one blocks only under enforce",
          brief(policy(first_timeout, enforce=True, meta=interrupted, outcomes=auto_fail)) == ("REUSE_WITH_WARNING", "prior_timeout_progressing")
          and policy(first_timeout, meta=interrupted, outcomes=auto_fail)["reasons"] == ["prior_timeout_progressing"]
          and [brief(policy(rows, enforce=enf)) for rows in (twice, [ok_run, timed_out("timeout_stalled", 60)]) for enf in (True, False)]
          == [("RESUME_BLOCKED", "prior_timeout_repeated"), ("REUSE_WITH_WARNING", "prior_timeout_repeated"),
              ("RESUME_BLOCKED", "prior_timeout_stalled"), ("REUSE_WITH_WARNING", "prior_timeout_stalled")]
          and brief(policy([twice[0], dict(ok_run, ts=now - 70), first_timeout[0]], enforce=True))[1] == "prior_timeout_progressing")
    check("sticky sessions still rotate on any timeout and foreign sessions never count toward it",
          brief(policy(first_timeout, sticky=True)) == ("ROTATE", "prior_error")
          and brief(policy([dict(twice[0], session_key="/s/other"), twice[1]], enforce=True))[1] == "prior_timeout_progressing")
    check("a blocking context limit outranks an advisory first timeout and both stay listed",
          (lambda v: brief(v) == ("RESUME_BLOCKED", "context_limit") and v["reasons"][0] == "prior_timeout_progressing")(
              policy([session_run(200000, exit_code=124, exit_class="timeout_working")], enforce=True)))
    check("explicit resume blocks only on mismatches the launcher refuses and warns on the remaining history",
          [brief(policy([ok_run], enforce=True, **kw)) for kw in (
              {}, {"mode": "read-only"}, {"workspace": "/elsewhere"}, {"agent": "b"}, {"meta": {"status": "in_flight"}},
              {"meta": {"status": "handoff_required"}}, {"meta": {"turns": 8}}, {"now": now + 90000})]
          == [("REUSE", "healthy"), ("RESUME_BLOCKED", "config_changed"), ("RESUME_BLOCKED", "config_changed"),
              ("REUSE_WITH_WARNING", "agent_changed"), ("REUSE_WITH_WARNING", "meta_unhealthy"),
              ("REUSE_WITH_WARNING", "prior_handoff"), ("REUSE_WITH_WARNING", "max_turns"), ("REUSE_WITH_WARNING", "ttl_expired")])
    run_total = [session_run(0, adapter="muse", usage={"in_total": 3700000}, context=None)]
    check("a cumulative run total never blocks an explicit resume but keeps sticky reuse conservative",
          brief(policy(run_total, enforce=True)) == ("REUSE", "healthy") and policy(run_total)["last_ctx"] is None
          and brief(policy(run_total, sticky=True)) == ("ROTATE", "context_limit"))

    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or (None if IS_WINDOWS else "/tmp")) as td:
        chk_env = {k: v for k, v in os.environ.items() if not k.startswith("AGY_STICKY_")}
        chk_env["AGY_BUDGET_DIR"] = os.path.join(td, "budget")
        os.makedirs(chk_env["AGY_BUDGET_DIR"])
        state = os.path.realpath(os.path.join(td, "state"))
        os.makedirs(state)

        def tree(path):
            return sorted((os.path.join(d, n), os.stat(os.path.join(d, n)).st_mtime_ns, open(os.path.join(d, n), "rb").read())
                          for d, _, names in os.walk(path) for n in names)

        def write_meta(text):
            with open(os.path.join(state, "meta.json"), "w") as mf:
                mf.write(text)

        def session_check(*flags, state_dir=None):
            out, err = io.StringIO(), io.StringIO()
            with patch.dict(os.environ, chk_env, clear=True), patch("sys.stdout", out), patch("sys.stderr", err):
                rc = main(["session-check", "--state-dir", state_dir or state, "--agent", "a", "--model", SOL,
                           "--mode", "write", "--workspace", td, *flags])
            return rc, (json.loads(out.getvalue()) if "--json" in flags else out.getvalue())

        missing = os.path.join(td, "never-created")
        rc_new, new_doc = session_check("--json", "--policy-mode", "enforce", state_dir=missing)
        write_meta("{broken")
        rc_bad, bad_doc = session_check("--json", "--force-resume")
        write_meta(json.dumps({"status": "interrupted", "turns": 1, "agent_id": "a", "model": SOL, "mode": "write", "workspace": td}))
        wall = time.time()
        with open(os.path.join(chk_env["AGY_BUDGET_DIR"], "ledger.jsonl"), "w") as lf:
            for i in (1, 2):
                base = {"version": 2, "run_id": f"r_chk_{i}", "agent_id": "a", "pool": "gpt-pi", "adapter": "pi", "model": SOL,
                        "thinking": "", "role": "project-coding"}
                lf.write(json.dumps(dict(base, ev="start", ts=wall - 100 + i * 10, session_key=state, pid=1)) + "\n")
                lf.write(json.dumps(dict(base, ev="end", ts=wall - 95 + i * 10, exit_code=124, exit_class="timeout_working",
                                         context={"first_turn_tokens": 9000, "peak_turn_tokens": 45000, "last_turn_tokens": 40000})) + "\n")
        before = tree(state)
        rc_enf, enf_doc = session_check("--json", "--policy-mode", "enforce")
        rc_warn, warn_doc = session_check("--json")
        rc_force, force_doc = session_check("--json", "--policy-mode", "enforce", "--force-resume")
        rc_text, text = session_check("--policy-mode", "enforce")
        check("session-check exits 79 only for enforced blocks, 0 for warn/force and 2 for corrupt meta even when forced",
              (rc_enf, rc_warn, rc_force, rc_text, rc_bad, rc_new) == (79, 0, 0, 79, 2, 0)
              and [(d["ok"], d["decision"], d["reason"]) for d in (enf_doc, warn_doc, force_doc, bad_doc, new_doc)]
              == [(False, "RESUME_BLOCKED", "prior_timeout_repeated"), (True, "REUSE_WITH_WARNING", "prior_timeout_repeated"),
                  (True, "REUSE_WITH_WARNING", "prior_timeout_repeated"), (False, "RESUME_BLOCKED", "meta_corrupt"),
                  (True, "REUSE", "fresh_session")]
              and text.startswith("SESSION_CHECK: RESUME_BLOCKED reason=prior_timeout_repeated"))
        check("session-check JSON carries the full contract and never touches STATE_DIR",
              {k: enf_doc.get(k) for k in ("last_ctx", "peak_ctx", "projected_peak", "window_tokens", "soft_limit", "hard_limit", "dispatches", "compacted")}
              == {"last_ctx": 40000, "peak_ctx": 45000, "projected_peak": 105000, "window_tokens": 272000,
                  "soft_limit": 120000, "hard_limit": 217600, "dispatches": 2, "compacted": False}
              and bool(enf_doc["suggested_action"]) and tree(state) == before and not os.path.exists(missing))

        # Cross-conversation isolation: sticky slots default to per-conversation scope and explicit -s flags collisions.
        conv_budget = argparse.Namespace(_budget_dir=lambda: chk_env["AGY_BUDGET_DIR"])
        conv_agents = {"sol": {"adapter": "pi", "model": SOL}}
        conv_reg = argparse.Namespace(adapter_capabilities=lambda a: {"stateful_ok": True})
        with patch.dict(os.environ, {"AGY_SESSION_STORE_DIR": os.path.join(td, "conv_store"),
                                     "ANTIGRAVITY_CONVERSATION_ID": "conv-aaa", "AGY_STICKY_SCOPE": "conversation"}):
            s_a = _prepare_sticky_slot(conv_budget, [], {}, td, "project-coding", "", ["app.py"], None,
                                       "sol", "write", SOL, conv_reg, conv_agents, {})
            if s_a.get("lock_fd") is not None:
                os.close(s_a["lock_fd"])
        with patch.dict(os.environ, {"AGY_SESSION_STORE_DIR": os.path.join(td, "conv_store"),
                                     "ANTIGRAVITY_CONVERSATION_ID": "conv-bbb", "AGY_STICKY_SCOPE": "conversation"}):
            s_b = _prepare_sticky_slot(conv_budget, [], {}, td, "project-coding", "", ["app.py"], None,
                                       "sol", "write", SOL, conv_reg, conv_agents, {})
            if s_b.get("lock_fd") is not None:
                os.close(s_b["lock_fd"])
        with patch.dict(os.environ, {"AGY_SESSION_STORE_DIR": os.path.join(td, "conv_store"),
                                     "ANTIGRAVITY_CONVERSATION_ID": "conv-bbb", "AGY_STICKY_SCOPE": "workspace"}):
            s_ws_b = _prepare_sticky_slot(conv_budget, [], {}, td, "project-coding", "", ["app.py"], None,
                                          "sol", "write", SOL, conv_reg, conv_agents, {})
            if s_ws_b.get("lock_fd") is not None:
                os.close(s_ws_b["lock_fd"])
        with patch.dict(os.environ, {"AGY_SESSION_STORE_DIR": os.path.join(td, "conv_store"),
                                     "ANTIGRAVITY_CONVERSATION_ID": "conv-aaa", "AGY_STICKY_SCOPE": "workspace"}):
            s_ws_a = _prepare_sticky_slot(conv_budget, [], {}, td, "project-coding", "", ["app.py"], None,
                                          "sol", "write", SOL, conv_reg, conv_agents, {})
            if s_ws_a.get("lock_fd") is not None:
                os.close(s_ws_a["lock_fd"])
        check("sticky sessions isolate different conversations by default and share only under AGY_STICKY_SCOPE=workspace",
              bool(s_a["slot_dir"]) and bool(s_b["slot_dir"]) and s_a["slot_dir"] != s_b["slot_dir"]
              and bool(s_ws_a["slot_dir"]) and s_ws_a["slot_dir"] == s_ws_b["slot_dir"])

        cc_state = os.path.join(td, "cc_state")
        os.makedirs(cc_state, exist_ok=True)
        cc_meta = {"status": "ready", "turns": 1, "agent_id": "a", "model": SOL, "mode": "write", "workspace": td}
        cc_runs = [{"run_id": "r_cc_1", "session_key": cc_state, "parent_conv_id": "conv-aaa",
                    "exit_code": 0, "ts": wall - 10, "context": {"peak_turn_tokens": 20000, "last_turn_tokens": 20000}}]
        v_same = evaluate_session_policy(session_dir=cc_state, meta=cc_meta, meta_exists=True, agent="a", mode="write",
                                         workspace=td, model=SOL, now=wall, runs=cc_runs, outcomes={},
                                         conv_id="conv-aaa", enforce=True)
        v_diff = evaluate_session_policy(session_dir=cc_state, meta=cc_meta, meta_exists=True, agent="a", mode="write",
                                         workspace=td, model=SOL, now=wall, runs=cc_runs, outcomes={},
                                         conv_id="conv-bbb", enforce=True)
        v_diff_warn = evaluate_session_policy(session_dir=cc_state, meta=cc_meta, meta_exists=True, agent="a", mode="write",
                                              workspace=td, model=SOL, now=wall, runs=cc_runs, outcomes={},
                                              conv_id="conv-bbb", enforce=False)
        check("explicit -s flags cross_conversation collisions (blocks under enforce, warns otherwise)",
              v_same["decision"] == "REUSE"
              and v_diff["decision"] == "RESUME_BLOCKED" and v_diff["reason"] == "cross_conversation"
              and v_diff_warn["decision"] == "REUSE_WITH_WARNING" and v_diff_warn["reason"] == "cross_conversation")

    failed =[name for name, ok in tests if not ok]
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    print(f"Summary: {len(tests) - len(failed)}/{len(tests)} passed")
    return 1 if failed else 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Lightweight agy-fleet B2 runtime controller.")
    parser.add_argument("--self-test", action="store_true", help="Run built-in deterministic self-tests")
    sub = parser.add_subparsers(dest="cmd")

    p_run = sub.add_parser("run", help="Plan, execute via agent-delegate.sh, snapshot patch, and log shadow plan")
    p_run.add_argument("--role", required=True)
    p_run.add_argument("--specialty", default=None)
    p_run.add_argument("--owns", action="append", default=[])
    p_run.add_argument("--agent", default=None)
    p_run.add_argument("--thinking", default=None)
    p_run.add_argument("-s", "--session", default=None)
    p_run.add_argument("--module", default=None)
    p_run.add_argument("--fresh", "--stateless", action="store_true", default=False, dest="fresh")
    p_run.add_argument("-C", "--dir", default=None)
    p_run.add_argument("-L", "--label", default="")
    p_run.add_argument("-t", "--timeout", type=int, default=None)
    p_run.add_argument("--hard-timeout", action="store_true",
                       help="Force a fixed non-extendable timeout even without explicit -t")
    p_run.add_argument("--workflow", "--workflow-id", dest="workflow", default=None,
                       help="Explicit workflow id forwarded to the delegate (empty opts out)")
    p_run.add_argument("--no-burn", action="store_true")
    p_run.add_argument("--complexity-tier", choices=fleet_metrics.ALL_COMPLEXITY_TIERS, default='')
    p_run.add_argument("--json", action="store_true")
    p_run.add_argument("--quiet", action="store_true")
    p_run.add_argument("--fleet-only", action="store_true")
    p_run.add_argument("--is-resume", action="store_true")
    p_run.add_argument("prompt", nargs=argparse.REMAINDER)

    p_insp = sub.add_parser("inspect", help="Run ledger-authorized cross-family inspection for an executor run_id")
    p_insp.add_argument("run_id")
    p_insp.add_argument("--json", action="store_true")

    p_pin = sub.add_parser("pin-notice", help="Emit facts for an admitted explicit pin; no dispatch")
    p_pin.add_argument("--agent", required=True)
    p_pin.add_argument("--pool", required=True, help="Canonical billing pool identity")
    p_pin.add_argument("--state", required=True, help="Effective pool guard state after admission")
    p_pin.add_argument("--lambda", dest="pool_lambda", type=float, required=True)
    p_pin.add_argument("--turn", type=int, default=1)
    p_pin.add_argument("--json", action="store_true")
    p_pin.add_argument("--quiet", action="store_true")
    p_pin.add_argument("--fleet-only", action="store_true")
    p_pin.add_argument("--is-resume", "--resume", action="store_true")

    p_admit = sub.add_parser("admit-pin", help="Atomically admit an explicit agent or alias before dispatch")
    p_admit.add_argument("--agent", required=True)
    p_admit.add_argument("--role", default=None)
    p_admit.add_argument("-t", "--timeout", type=int, default=1200)
    p_admit.add_argument("--owner-pid", type=int, default=os.getppid())
    p_admit.add_argument("-m", "--model", default=None)
    p_admit.add_argument("--json", action="store_true")
    p_admit.add_argument("--quiet", action="store_true")
    p_admit.add_argument("--fleet-only", action="store_true")
    p_admit.add_argument("--is-resume", action="store_true")
    p_admit.add_argument("--delegate-args", nargs=argparse.REMAINDER, default=[])

    p_attach = sub.add_parser("attach-pin", help="Bind an admitted pin to its worker process")
    p_attach.add_argument("--reservation-id", required=True)
    p_attach.add_argument("--pid", type=int, required=True)

    p_settle = sub.add_parser("settle-pin", help="Settle a completed explicit pin's reservation")
    p_settle.add_argument("--reservation-id", required=True)
    p_settle.add_argument("--usage", help="Actual or estimated window usage JSON")

    p_release = sub.add_parser("release-pin", help="Release an un-dispatched or failed explicit pin reservation immediately")
    p_release.add_argument("--reservation-id", required=True)

    p_chk = sub.add_parser("session-check", help="Read-only reuse verdict for an explicit -s STATE_DIR "
                           f"(exit 0=resume, 2=corrupt meta.json, {SESSION_BLOCKED_EXIT}=blocked under enforce)")
    p_chk.add_argument("--state-dir", required=True)
    for flag in ("--agent", "--model", "--mode", "--workspace"):
        p_chk.add_argument(flag, default="")
    p_chk.add_argument("--workflow-id", default=None,
                       help="Defaults to AGY_WORKFLOW_ID or a read-only peek at the active workflow; empty disables the peek")
    p_chk.add_argument("--policy-mode", choices=("warn", "enforce"), default="warn")
    p_chk.add_argument("--force-resume", action="store_true", help="Downgrade policy blocks to warnings")
    p_chk.add_argument("--json", action="store_true")

    raw_argv = list(sys.argv[1:] if argv is None else argv)
    captured_delegate_args = None
    commands = {"run", "inspect", "pin-notice", "admit-pin", "attach-pin", "settle-pin", "release-pin", "session-check"}
    command_index = next((i for i, token in enumerate(raw_argv) if token in commands), None)
    if command_index is not None and raw_argv[command_index] == "admit-pin":
        try:
            delegate_index = raw_argv.index("--delegate-args", command_index + 1)
        except ValueError:
            pass
        else:
            # REMAINDER cannot be used here: argparse stops it at a literal `--`.
            # Remove the raw tail before parsing so prompt text and unknown flags stay verbatim.
            captured_delegate_args = raw_argv[delegate_index + 1:]
            raw_argv = raw_argv[:delegate_index]
    args = parser.parse_args(raw_argv)
    if captured_delegate_args is not None:
        args.delegate_args = captured_delegate_args
    if args.self_test:
        return run_self_tests()
    if args.cmd == "pin-notice":
        return cmd_pin_notice(args)
    if args.cmd == "admit-pin":
        if args.delegate_args:
            flags = args.delegate_args
            flags = flags[:flags.index("--")] if "--" in flags else flags
            opts = argparse.ArgumentParser(add_help=False)
            opts.add_argument("-t", "--timeout", type=int)
            opts.add_argument("--role")
            opts.add_argument("-m", "--model")
            opts.add_argument("-s", "--session")
            for flag in ("--json", "--quiet", "--fleet-only", "--is-resume",
                         "--quick", "--ephemeral", "--eng", "--engineering", "--write", "--read-only"):
                opts.add_argument(flag, action="store_true")
            opts.add_argument("--preset", default="")
            forwarded, _ = opts.parse_known_args(flags)
            for field in ("timeout", "role", "model"):
                if getattr(forwarded, field) is not None:
                    setattr(args, field, getattr(forwarded, field))
            for field in ("json", "quiet", "fleet_only", "is_resume"):
                setattr(args, field, getattr(args, field) or getattr(forwarded, field))
            args.session = forwarded.session
            args.is_resume = args.is_resume or _session_has_prior_turns(forwarded.session)
        if args.role is None:
            preset = (forwarded.preset or "").strip().lower() if args.delegate_args else ""
            is_eng = bool(forwarded.eng or forwarded.engineering or preset == "engineering") if args.delegate_args else False
            is_quick = bool(forwarded.quick or preset == "quick") if args.delegate_args else False
            write = bool(args.delegate_args and (forwarded.write or is_eng) and not forwarded.read_only)
            quick = bool(args.delegate_args and is_quick)
            args.role = (("fast-task" if quick else "project-coding") if write
                         else ("scout" if quick else "review"))
        if args.timeout <= 0:
            parser.error("--timeout must be positive")
        return cmd_admit_pin(args)
    if args.cmd == "settle-pin":
        return cmd_settle_pin(args)
    if args.cmd == "release-pin":
        return cmd_release_pin(args)
    if args.cmd == "attach-pin":
        budget_mod = _load_sibling("agent-budget.py", "rt_budget")
        budget_mod.attach_reservation_worker(args.reservation_id, args.pid)
        return 0
    if args.cmd == "session-check":
        return cmd_session_check(args)
    if args.cmd == "run":
        return cmd_run(args)
    if args.cmd == "inspect":
        return cmd_inspect(args)
    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
