#!/usr/bin/env python3
"""Lightweight Phase B2 runtime controller for agy-fleet (`aw run` / `aw inspect`).

Responsibilities:
- Pure ledger-derived 24h degraded auto-exclusion (no mutable circuit-breaker state file).
- `aw run`: live plan -> argv delegate execution -> owned-path artifact patch -> shadow log -> `INSPECT:` cue.
- `aw inspect <executor_run_id>`: ledger-authorized cross-family review -> drift warning (not hard reject)
  -> strict blocking/major verdict parsing -> in-process `source='inspector'` outcome recording.
"""

import argparse
import fcntl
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
import time
from typing import Any, Dict, List, Optional, Tuple

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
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
    """Pure check over ledger + outcomes: >=2 bad in latest 5 informative runs within 24h.

    Never writes state files. Keyed on (agent_id, canonical_role) filtered to current model_identity.
    Returns (degraded: bool, cooldown_hours_left: float).
    """
    cur = time.time() if now is None else float(now)
    canon_role = normalize_role(role)
    norm_id = reg_mod.normalize_model_identity if reg_mod and hasattr(reg_mod, "normalize_model_identity") else (
        lambda m, a="": str(m or "").strip().lower()
    )
    target_mid = norm_id(model_identity, "") if model_identity else ""

    informative: List[Tuple[float, bool]] = []
    for row in runs:
        if fleet_metrics.is_observation_only(row):
            continue
        if row.get("agent_id") != agent_id:
            continue
        if normalize_role(row.get("role")) != canon_role:
            continue
        if row.get("status") == "running" or row.get("ev") == "start":
            continue
        if row.get("quota_hit") or row.get("exit_code") == 75:
            continue
        if target_mid:
            row_mid = norm_id(row.get("model") or "", row.get("adapter") or "")
            if row_mid and row_mid != target_mid:
                continue
        ts = row.get("ts")
        if not isinstance(ts, (int, float)) or isinstance(ts, bool):
            continue
        label, _, trusted = fleet_metrics.trusted_outcome(row, outcomes)
        exit_class = str(row.get("exit_class") or "")
        exit_kind = fleet_metrics.classify_exit_kind(row)

        if trusted:
            informative.append((float(ts), label in BAD_LABELS))
            continue
        # Neutral exits (killed/canceled/cancelled/quota), active clips, in-flight and unknown diagnoses
        # carry no quality evidence even with a nonzero wrapper exit code: never auto-degrade on them.
        if exit_kind in ("active_clip", "neutral", "running", "unknown") and exit_class not in HARD_FAIL_CLASSES:
            continue
        # Genuine hard execution failure is bad; unrated ok exit is neutral (not quality proof).
        if exit_kind == "hard_failure" or exit_class in HARD_FAIL_CLASSES:
            informative.append((float(ts), True))

    informative.sort(key=lambda item: item[0], reverse=True)
    recent = informative[:5]
    # Two failures must both fall inside the 24h window (a week-old failure plus a fresh one is not enough).
    bad_ts = sorted((ts for ts, is_bad in recent if is_bad and (cur - ts) <= DEGRADED_WINDOW_SEC), reverse=True)
    if len(bad_ts) < 2:
        return (False, 0.0)
    age_s = cur - bad_ts[0]
    if age_s < 0 or age_s >= DEGRADED_WINDOW_SEC:
        return (False, 0.0)
    # Eligibility returns as soon as fewer than two bad runs remain inside the 24h window, i.e. when the
    # SECOND-most-recent qualifying failure ages out - not when the newest one does.
    remaining_s = bad_ts[1] + DEGRADED_WINDOW_SEC - cur
    if remaining_s <= 0:
        return (False, 0.0)
    return (True, round(remaining_s / 3600.0, 2))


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
        if not (rel == ".." or rel.startswith("../")):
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


def _latest_sticky_ledger_run(runs: List[Dict[str, Any]], gen_dir: str,
                              last_run_id: Optional[str]) -> Optional[Dict[str, Any]]:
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
    if not matches:
        return None
    matches.sort(key=lambda r: r.get("ts") if isinstance(r.get("ts"), (int, float)) and not isinstance(r.get("ts"), bool) else 0)
    return matches[-1]


def _sticky_rotation_reason(slot_info: Dict[str, Any], meta: Optional[Dict[str, Any]], meta_exists: bool,
                            gen_dir: str, chosen_agent: str, mode: str, workspace: str,
                            model: str, cur_branch: Optional[str], now: float,
                            runs: List[Dict[str, Any]], outcomes: Dict[str, Any],
                            budget_mod=None) -> Tuple[Optional[str], bool]:
    """Return (rotate_reason, is_fresh). reason None + is_fresh False means reuse current generation."""
    last_exit = slot_info.get("last_exit_code")
    had_prior_run = bool(slot_info.get("last_ts") or slot_info.get("last_run_id") or slot_info.get("dirty"))
    if slot_info.get("dirty") or slot_info.get("failed_over") or last_exit not in (None, 0):
        return ("prior_handoff" if last_exit == 75 else "prior_error"), False
    if not meta_exists:
        return None, not had_prior_run
    if not isinstance(meta, dict):
        return "meta_unhealthy", False
    if meta.get("status") not in ("ready", "ok", None, ""):
        return "meta_unhealthy", False

    last_rid = slot_info.get("last_run_id")
    last_row = _latest_sticky_ledger_run(runs, gen_dir, last_rid)
    rid_for_outcome = str((last_row or {}).get("run_id") or last_rid or "")
    out_rec = outcomes.get(rid_for_outcome) if isinstance(outcomes, dict) else None
    out_label = out_rec.get("label") if isinstance(out_rec, dict) else None
    if last_row is not None:
        if last_row.get("exit_code") not in (None, 0) or last_row.get("quota_hit") is True or out_label in ("fail", "takeover"):
            return "prior_outcome", False
    elif out_label in ("fail", "takeover"):
        return "prior_outcome", False

    meta_agent = meta.get("agent_id")
    meta_mode = meta.get("mode")
    meta_ws = meta.get("workspace")
    meta_model = meta.get("model")
    if ((meta_agent and meta_agent != chosen_agent)
            or (meta_mode and meta_mode != mode)
            or (meta_ws and os.path.realpath(str(meta_ws)) != os.path.realpath(workspace))
            or (meta_model and model and meta_model != model)):
        return "config_changed", False

    max_turns = _sticky_env_int("AGY_STICKY_MAX_TURNS", 8)
    try:
        turns = int(meta.get("turns") or 0)
    except (TypeError, ValueError):
        turns = 0
    if turns >= max_turns:
        return "max_turns", False

    max_ctx = _sticky_env_int("AGY_STICKY_MAX_CONTEXT_TOKENS", 100000)
    if last_row is not None and _latest_session_context_tokens(last_row, budget_mod) >= max_ctx:
        return "context_limit", False

    ttl_sec = _sticky_env_int("AGY_STICKY_TTL_SEC", 86400)
    last_ts = slot_info.get("last_ts")
    if isinstance(last_ts, (int, float)) and not isinstance(last_ts, bool) and (now - float(last_ts)) > ttl_sec:
        return "ttl_expired", False

    saved_branch = slot_info.get("branch")
    if cur_branch and saved_branch and cur_branch != saved_branch:
        return "branch_changed", False

    return None, False


def _prepare_sticky_slot(budget_mod, runs: List[Dict[str, Any]], outcomes: Dict[str, Any],
                         workspace: str, role: str, effective_specialty: str, owns: List[str],
                         explicit_module: Optional[str], chosen_agent: str, mode: str,
                         model: str, reg_mod, agents: Dict[str, Any], routes: Dict[str, Any]) -> Dict[str, Any]:
    res = {"policy": "stateless", "module_key": "", "sticky_dir": None, "slot_dir": None,
           "lock_fd": None, "gen": 0, "reason": "", "turns": 0, "age_sec": 0, "branch": _git_head_branch(workspace)}
    if role not in STICKY_ELIGIBLE_ROLES or not _sticky_adapter_stateful(reg_mod, routes, agents, chosen_agent):
        return res

    module_key = _derive_module_key(role, effective_specialty, owns, explicit_module)
    res["module_key"] = module_key
    store_root = os.environ.get("AGY_SESSION_STORE_DIR") or os.path.join(budget_mod._budget_dir(), "sessions")
    slot_hash = hashlib.sha256(f"{workspace}\0{module_key}\0{role}\0{chosen_agent}".encode("utf-8")).hexdigest()[:16]
    slot_dir = os.path.join(store_root, slot_hash)
    lock_fd = None
    try:
        _private_dir(store_root)
        _private_dir(slot_dir)
        lock_fd = os.open(os.path.join(slot_dir, "slot.lock"), os.O_CREAT | os.O_RDWR, 0o600)
        try:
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
                model, res["branch"], now, runs, outcomes, budget_mod=budget_mod)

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

    prompt = " ".join(args.prompt).strip()
    if prompt.startswith("-- "):
        prompt = prompt[3:].strip()
    if not prompt and not sys.stdin.isatty():
        prompt = sys.stdin.read().strip()
    if not prompt:
        print("agent-runtime: empty prompt", file=sys.stderr)
        return 2

    now = time.time()
    role = normalize_role(args.role)
    conv_id = os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or None
    try:
        plan = routing_mod.plan_for_role(
            budget_mod, reg_mod, role,
            specialty=args.specialty or None,
            simulate_no_burn=bool(args.no_burn),
            conv_id=conv_id, now=now,
            complexity_tier=complexity_tier, owns_count=owns_count,
        )
    except ValueError as exc:
        print(f"agent-runtime: {exc}", file=sys.stderr)
        return 2

    effective_specialty = plan.get("specialty") or args.specialty or ""
    runs = budget_mod.load_runs(limit=None, now=now)
    outcomes = budget_mod.load_outcomes()
    reg_data = reg_mod.load_registry(reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True))
    agents = reg_data.get("agents") or {}
    routes = reg_data.get("routes") or {}

    degraded_skipped: List[str] = []
    pinned_meta = _read_session_pin(args.session)
    chosen_agent = args.agent or (pinned_meta.get("agent_id") if pinned_meta else None) or plan.get("agent_id")
    pinned_thinking = (pinned_meta.get("thinking") or None) if (pinned_meta and pinned_meta.get("agent_id")) else None
    chosen_thinking = args.thinking or pinned_thinking or plan.get("thinking") or ""

    if not args.agent and not (pinned_meta and pinned_meta.get("agent_id")) and chosen_agent:
        acfg = agents.get(chosen_agent) or {}
        deg, hrs = is_auto_degraded(runs, outcomes, chosen_agent, role, acfg.get("model") or "", now=now, reg_mod=reg_mod)
        if deg:
            degraded_skipped.append(f"{chosen_agent} ({hrs}h)")
            # Same capability floor as the primary plan: explicit --complexity-tier or an owns/damage
            # escalation re-gates the replacement (L4 -> Tier 4 only), so a degraded flagship never
            # silently downgrades to a lower-tier executor.
            eval_tier = complexity_tier
            resolve_tier = getattr(routing_mod, "routing_complexity", None)
            if callable(resolve_tier):
                try:
                    _, eval_tier = resolve_tier(
                        routing_mod.load_policy(reg_mod), role, specialty=effective_specialty or None,
                        owns_count=owns_count, complexity_tier=complexity_tier)
                except ValueError as exc:
                    print(f"agent-runtime: {exc}", file=sys.stderr)
                    return 2
            ev = routing_mod.evaluate_routing(
                budget_mod, reg_mod, simulate_no_burn=bool(args.no_burn),
                role_overrides={role: {"specialty": effective_specialty}} if effective_specialty else None,
                conv_id=conv_id, now=now, only_roles=[role],
                **({"complexity_tier": eval_tier} if eval_tier else {}),
            )
            r_obj = ev["roles"][role]
            ranked = r_obj["ec"]["ranked"] if ev["live_engine"] == "expected_cost" else r_obj["loss"]["ranked"]
            by_pid = {c["pair_id"]: c for c in r_obj["candidates"]}
            replacement = None
            for pid in ranked:
                c = by_pid.get(pid)
                if not c:
                    continue
                c_deg, c_hrs = is_auto_degraded(runs, outcomes, c["agent_id"], role, c.get("model_identity") or "", now=now, reg_mod=reg_mod)
                if not c_deg:
                    replacement = c
                    break
                if c["agent_id"] != chosen_agent:
                    degraded_skipped.append(f"{c['agent_id']} ({c_hrs}h)")
            if replacement is None:
                print(f"agent-runtime: all eligible executors for '{role}' are 24h-degraded: {', '.join(degraded_skipped)}", file=sys.stderr)
                return 3
            chosen_agent = replacement["agent_id"]
            chosen_thinking = replacement.get("thinking") or ""
    elif chosen_agent:
        acfg = agents.get(chosen_agent) or {}
        deg, hrs = is_auto_degraded(runs, outcomes, chosen_agent, role, acfg.get("model") or "", now=now, reg_mod=reg_mod)
        if deg:
            print(f"agent-runtime: WARNING explicit agent '{chosen_agent}' is 24h-degraded on '{role}' ({hrs}h left)", file=sys.stderr)

    if not chosen_agent:
        print(f"agent-runtime: no eligible executor for role '{role}' ({', '.join(plan.get('reasons') or [])})", file=sys.stderr)
        return 3

    mode = plan.get("mode") or ("write" if role in ("project-coding", "fast-task") else "read-only")
    # A user-supplied --timeout (or --hard-timeout) stays a hard per-attempt limit; a planner-derived (or defaulted)
    # budget without --hard-timeout is only the dynamic BASE, so agent-delegate.sh gets --planner-budget.
    hard_timeout = bool(getattr(args, "hard_timeout", False))
    timeout_is_planner = args.timeout is None and not hard_timeout
    timeout_s = int(args.timeout if args.timeout is not None else (plan.get("hard_timeout_s") or 300))
    run_id = f"r_{int(time.time())}_{secrets.token_hex(6)}"
    workspace = os.path.realpath(os.path.expanduser(args.dir or os.getcwd()))

    model_name = (agents.get(chosen_agent) or {}).get("model") or plan.get("model") or ""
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
                getattr(args, "module", None), chosen_agent, mode, model_name, reg_mod, agents, routes)
        except Exception:
            sticky = {"policy": "stateless", "module_key": "", "sticky_dir": None, "slot_dir": None,
                      "lock_fd": None, "gen": 0, "reason": "", "turns": 0, "age_sec": 0}

    argv = [delegate_path, chosen_agent, "--role", role, "--role-source", "explicit",
            "--write" if mode == "write" else "--read-only",
            "-t", str(timeout_s), "-C", workspace]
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
    if complexity_tier:
        argv += ["--complexity-tier", complexity_tier]
    if owns_count is not None and concrete_owns_count > 0:
        argv += ["--owns-count", str(concrete_owns_count)]
    argv += ["--", prompt]

    child_env = dict(os.environ)
    child_env["AGY_RUN_ID"] = run_id

    # agent-delegate.sh reports its FINAL identity here (it may fail over to a
    # different agent/run_id mid-flight); bind artifact + shadow + summary to it.
    result_fd, result_file = tempfile.mkstemp(prefix="agy-delegate-res-", suffix=".json")
    os.close(result_fd)
    os.unlink(result_file)
    child_env["AGY_DELEGATE_RESULT_FILE"] = result_file

    failed_over = False
    try:
        proc = subprocess.run(argv, env=child_env)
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
        "inspection_required": bool(plan.get("inspection_required")),
        "planned_inspector": insp_pair,
        "artifact_patch": budget_mod._run_artifact(run_id, "artifact.patch"),
        "inspect_cmd": f"{_cli_name()} inspect {run_id}" if (rc == 0 and plan.get("inspection_required")) else None,
        "session_policy": sticky.get("policy") or "stateless",
        "module_key": sticky.get("module_key") or "",
    }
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
    ev = routing_mod.evaluate_routing(budget_mod, reg_mod, simulate_no_burn=True, now=now, only_roles=["review"])
    rev_role = ev["roles"]["review"]
    ranked = rev_role["ec"]["ranked"]
    by_pid = {c["pair_id"]: c for c in rev_role["candidates"]}
    reviewer = None
    for pid in ranked:
        c = by_pid.get(pid)
        if not c:
            continue
        if exec_family and c.get("family") == exec_family:
            continue
        if (c.get("tier") or 0) < 4:
            continue
        if not (c.get("capabilities") or {}).get("readonly_verified"):
            continue
        deg, _ = is_auto_degraded(runs, outcomes, c["agent_id"], "review", c.get("model_identity") or "", now=now, reg_mod=reg_mod)
        if deg:
            continue
        reviewer = c
        break

    if reviewer is None:
        print(f"agent-runtime: no eligible cross-family T4 inspector available (executor family={exec_family})", file=sys.stderr)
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
    argv = [delegate_path, reviewer["agent_id"], "--read-only", "--stateless", "--no-fallback",
            "--role", "review", "-t", "300", "--dynamic-timeout", "-C", ws, "-L", f"inspect {target_id}"]
    if reviewer.get("thinking"):
        argv += ["--thinking", reviewer["thinking"]]
    argv += ["--", review_prompt]

    child_env = dict(os.environ)
    child_env["AGY_RUN_ID"] = insp_run_id
    proc = subprocess.run(argv, env=child_env, capture_output=True, text=True)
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

    now = 1800000000.0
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
    # Bad runs sit at -1h (rework) and -30m (fail): eligibility returns when the OLDER one ages out in 23h.
    check("is_auto_degraded triggers on 2 bad in last 5 within 24h and ignores quota/active-clip/unrated-ok",
          deg1 is True and 22.9 < hrs1 <= 23.1)
    check("is_auto_degraded expires cleanly after 24h and isolates upgraded model identities",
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
    check("is_auto_degraded still degrades on timeout_stalled and error; clips neither count as bad nor displace them",
          all(res[0] is True and 23.0 < res[1] <= 24.0 for res in hard_results.values())
          and interleaved_res[0] is True and 23.0 < interleaved_res[1] <= 24.0
          and single_hard_res == (False, 0.0))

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
    check("is_auto_degraded still honors explicit trusted user fail ratings on neutral exits",
          user_fail_neutral[0] is True and 23.0 < user_fail_neutral[1] <= 24.0)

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
    check("is_auto_degraded still degrades once two failures fall inside 24h despite an older failure",
          fresh_pair[0] is True and 21.9 < fresh_pair[1] <= 22.1)

    # 1e. Cooldown remaining tracks the SECOND-most-recent failure: eligibility recovers the moment the older
    # of the two ages out of the 24h window, not when the newest one does.
    spread_rows = (deg_rows("spread_old", ["error"], 1, first_age=23 * 3600)
                   + deg_rows("spread_new", ["error"], 1, first_age=3600))
    spread_res = is_auto_degraded(spread_rows, {}, "spark", "project-coding", "muse-spark-1.3", now=now)
    spread_after = is_auto_degraded(spread_rows, {}, "spark", "project-coding", "muse-spark-1.3", now=now + 3601)
    triple_rows = spread_rows + deg_rows("spread_mid", ["error"], 1, first_age=12 * 3600)
    triple_res = is_auto_degraded(triple_rows, {}, "spark", "project-coding", "muse-spark-1.3", now=now)
    check("is_auto_degraded reports ~1h cooldown for failures 23h and 1h ago (older failure ages out first), "
          "recovers right after, and keys a third failure off the 2nd-most-recent",
          spread_res[0] is True and 0.9 < spread_res[1] <= 1.1 and spread_after == (False, 0.0)
          and triple_res[0] is True and 11.9 < triple_res[1] <= 12.1)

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
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or "/tmp") as td:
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

                def fake_degraded(_runs, _outcomes, aid, *_a, **_kw):
                    return (aid in degraded_ids, 6.0 if aid in degraded_ids else 0.0)
                with patch.object(rtmod, "evaluate_routing", side_effect=spy_eval), \
                        patch.object(this_mod, "is_auto_degraded", side_effect=fake_degraded), \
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
                      and tiers_d4 == ["L4", "L4"]
                      and argv_d4[argv_d4.index("--complexity-tier") + 1] == "L4")
                flagships = {aid for aid in rmod.load_registry(reg_path).get("agents", {})
                             if role_tier(aid, deg_role) == 4}
                lower_healthy = {aid for aid in rmod.load_registry(reg_path).get("agents", {})
                                 if role_tier(aid, deg_role) == 3}
                rc_all4, argv_all4, tiers_all4, err_all4 = degraded_run(
                    flagships, role=deg_role, complexity_tier="L4")
                check(f"cmd_run exits 3 when every Tier-4 {deg_role} pair is degraded instead of downgrading to Tier 3",
                      len(flagships) >= 2 and lower_healthy and rc_all4 == 3 and argv_all4 == []
                      and tiers_all4 == ["L4", "L4"] and "24h-degraded" in err_all4)

            owns4 = ["src/a.py", "src/b.py", "src/c.py", "src/d.py"]
            l3_plan = rtmod.plan_for_role(bmod, rmod, "project-coding", owns_count=4, now=time.time())
            rc_d3, argv_d3, tiers_d3, _ = degraded_run({l3_plan["agent_id"]}, owns=owns4)
            check("cmd_run degraded owns-escalated L3 winner re-gates the replacement to Tier 3+",
                  l3_plan["complexity_tier"] == "L3" and rc_d3 == 0 and argv_d3
                  and argv_d3[0] != l3_plan["agent_id"] and role_tier(argv_d3[0], "project-coding") >= 3
                  and tiers_d3 == ["L3", "L3"] and "--complexity-tier" not in argv_d3
                  and argv_d3[argv_d3.index("--owns-count") + 1] == "4")
            plain_plan = rtmod.plan_for_role(bmod, rmod, "project-coding", now=time.time())
            rc_dp, argv_dp, tiers_dp, _ = degraded_run({plain_plan["agent_id"]})
            check("cmd_run degraded plain winner keeps the pooled legacy replacement (no tier slice)",
                  rc_dp == 0 and argv_dp and argv_dp[0] != plain_plan["agent_id"] and tiers_dp == ["", ""])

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
                    "        lf.write(json.dumps({'argv': args, 's': sdir, 'run_id': run_id}) + '\\n')\n"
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

            cli_sticky_args = []
            with patch.object(sys.modules[__name__], "cmd_run", side_effect=lambda ns: cli_sticky_args.append(ns) or 0):
                rc_cli_mod = main(["run", "--role", "scout", "--module", "Infra/Net", "--stateless", "--", "Ping"])
                rc_cli_fresh = main(["run", "--role", "scout", "--fresh", "--", "Ping"])
            check("CLI flags --module, --fresh and --stateless parse onto module and dest=fresh",
                  rc_cli_mod == 0 and rc_cli_fresh == 0 and len(cli_sticky_args) == 2
                  and cli_sticky_args[0].module == "Infra/Net" and cli_sticky_args[0].fresh is True
                  and cli_sticky_args[1].module is None and cli_sticky_args[1].fresh is True)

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
    p_run.add_argument("--no-burn", action="store_true")
    p_run.add_argument("--complexity-tier", choices=fleet_metrics.COMPLEXITY_TIERS, default='')
    p_run.add_argument("--json", action="store_true")
    p_run.add_argument("prompt", nargs=argparse.REMAINDER)

    p_insp = sub.add_parser("inspect", help="Run ledger-authorized cross-family inspection for an executor run_id")
    p_insp.add_argument("run_id")
    p_insp.add_argument("--json", action="store_true")

    args = parser.parse_args(argv)
    if args.self_test:
        return run_self_tests()
    if args.cmd == "run":
        return cmd_run(args)
    if args.cmd == "inspect":
        return cmd_inspect(args)
    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
