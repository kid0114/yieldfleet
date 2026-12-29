#!/usr/bin/env python3
"""Opt-in, zero-dependency local capability-boundary micro-benchmarks (`yf benchmark`).

Strictly on-demand: nothing runs on import, routing, or `list`/`status`.
Persists advisory hints (prior_weight 2.0, status "calibrated_hint") to
$AGY_BUDGET_DIR/benchmarks.jsonl (default ~/.cache/agent-budget/benchmarks.jsonl).
"""

from __future__ import annotations

import argparse
import ast
import contextlib
import copy
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from unittest import mock

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import fleet_compat  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
PACK_PATH = ROOT / "defaults" / "benchmark_probes.json"
DELEGATE_SH = ROOT / "scripts" / "agent-delegate.sh"
REGISTRY_PY = ROOT / "scripts" / "agent-registry.py"

TIERS = ("L0", "L1", "L2", "L3", "L4")
ROLES = ("scout", "fast-task", "project-coding", "review", "advisor")
MODES = ("read-only", "write")
TIER_ROLE = {
    "L0": "scout",
    "L1": "fast-task",
    "L2": "project-coding",
    "L3": "project-coding",
    "L4": "review",
}
GRADERS = ("json_facts", "python_tests", "audit_json")
PYTHON_TEST_SENTINEL = "AGY_MICRO_BENCH_ALL_ASSERTIONS_PASSED_V1"
TERMINATION_GRACE_S = 2.5
PRIOR_WEIGHT = 2.0
STATUS_LABEL = "calibrated_hint"
EXPECTED_PACK_VERSION = "2026.12-v1"

AGENT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
PACK_VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
THINKING_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,31}$")

LIVING_KEYS = (
    "artificial_analysis_coding_agent_index",
    "livebench_2_0",
    "swe_bench_pro",
    "terminal_bench",
    "coderouterbench",
)

MICRO_KEYS = frozenset({
    "ev", "agent_id", "model", "thinking", "pack_version", "ts", "max_tier",
    "recommended_role_tiers", "scores_by_tier", "latency_s", "passed", "total",
    "prior_weight", "status",
})
HINT_KEYS = frozenset({
    "ev", "agent_id", "source", "ts", "coding_score", "tps", "ttft_s", "note", "prior_weight",
})


class BenchmarkError(Exception):
    """User-facing benchmark configuration or preflight error."""


# ---------------------------------------------------------------------------
# Small validation helpers
# ---------------------------------------------------------------------------

def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))


def _is_nonneg_float(value: Any) -> bool:
    return _is_number(value) and float(value) >= 0.0


def _nonneg_float_arg(raw: str) -> float:
    try:
        value = float(raw)
    except (TypeError, ValueError):
        raise argparse.ArgumentTypeError("expected a finite non-negative number, got {!r}".format(raw))
    if not math.isfinite(value) or value < 0.0:
        raise argparse.ArgumentTypeError("expected a finite non-negative number, got {!r}".format(raw))
    return float(value)


def validate_agent_id(agent: Any) -> str:
    if not isinstance(agent, str) or not AGENT_ID_RE.fullmatch(agent):
        raise ValueError("invalid agent id: {!r} (expected ^[A-Za-z0-9][A-Za-z0-9._-]{{0,63}}$)".format(agent))
    return agent


def _clean_thinking(thinking: Optional[str]) -> Optional[str]:
    if thinking is None:
        return None
    if not isinstance(thinking, str):
        raise ValueError("thinking level must be a string")
    cleaned = thinking.strip().lower()
    if not cleaned or not THINKING_RE.fullmatch(cleaned):
        raise ValueError("invalid thinking level: {!r}".format(thinking))
    return cleaned


def _clean_timeout(timeout: Optional[float]) -> Optional[float]:
    if timeout is None:
        return None
    if not _is_number(timeout) or float(timeout) <= 0.0 or float(timeout) > 3600.0:
        raise ValueError("timeout must be positive and at most 3600 seconds")
    return float(timeout)


def normalize_tiers(tiers: Any = None) -> List[str]:
    if tiers is None:
        return list(TIERS)
    raw_items: Sequence[Any]
    if isinstance(tiers, str):
        raw_items = tiers.split(",")
    elif isinstance(tiers, (list, tuple)):
        expanded: List[str] = []
        for item in tiers:
            if not isinstance(item, str):
                raise ValueError("--tiers entries must be strings like L0,L2")
            expanded.extend(item.split(","))
        raw_items = expanded
    else:
        raise ValueError("--tiers must be a comma-separated string or list of tiers")
    requested = set()
    for item in raw_items:
        text = str(item).strip().upper()
        if not text or text not in TIERS:
            raise ValueError("unknown tier {!r}; choose from {}".format(item, ",".join(TIERS)))
        requested.add(text)
    if not requested:
        raise ValueError("--tiers must select at least one tier")
    return [tier for tier in TIERS if tier in requested]


def _safe_relparts(rel: Any) -> Tuple[str, ...]:
    if not isinstance(rel, str) or not rel or len(rel) > 200:
        raise ValueError("unsafe relative path: {!r}".format(rel))
    if "\\" in rel or ":" in rel or "\x00" in rel or rel.startswith("/"):
        raise ValueError("unsafe relative path: {!r}".format(rel))
    parts = rel.split("/")
    for part in parts:
        if part in ("", ".", "..") or part.endswith((" ", ".")):
            raise ValueError("unsafe relative path segment in {!r}".format(rel))
    return tuple(parts)


def _value_matches_kind(value: Any, kind: str) -> bool:
    if kind == "str":
        return isinstance(value, str)
    if kind == "int":
        return type(value) is int
    if kind == "list[str]":
        return isinstance(value, list) and all(type(item) is str for item in value)
    return False


def _strict_json_loads(text: str) -> Any:
    if not isinstance(text, str) or not text.strip():
        raise ValueError("empty output")

    def _bad_constant(name: str) -> Any:
        raise ValueError("non-finite JSON constant " + name)

    return json.loads(text.strip(), parse_constant=_bad_constant)


# ---------------------------------------------------------------------------
# Probe pack loading and schema validation
# ---------------------------------------------------------------------------

def validate_pack(pack: Any) -> bool:
    if not isinstance(pack, dict):
        raise ValueError("pack must be a JSON object")
    ver = pack.get("pack_version")
    if not isinstance(ver, str) or not PACK_VERSION_RE.fullmatch(ver):
        raise ValueError("pack_version must be a non-empty version token")
    notes = pack.get("methodology_notes")
    if not isinstance(notes, str) or len(notes) < 120 or "harness" not in notes.lower() or "pack_version" not in notes:
        raise ValueError("methodology_notes must explain worker-first, harness factor, and pack_version rotation")

    living = pack.get("living_benchmarks")
    if not isinstance(living, dict) or not set(LIVING_KEYS).issubset(living.keys()):
        raise ValueError("living_benchmarks missing required benchmark references")
    aa = living["artificial_analysis_coding_agent_index"]
    if not isinstance(aa, dict) or aa.get("version") != "v2.1":
        raise ValueError("Artificial Analysis Coding Agent Index reference must specify v2.1")
    aa_components = aa.get("components") or []
    for comp in ("FrontierCode-AA", "Terminal-Bench", "SWE-Atlas"):
        if comp not in aa_components:
            raise ValueError("AA v2.1 components missing " + comp)
    living_blob = json.dumps(living, sort_keys=True)
    for label in ("LiveBench 2.0", "SWE-bench Pro", "Terminal-Bench", "CodeRouterBench"):
        if label not in living_blob:
            raise ValueError("living_benchmarks missing reference label " + label)

    probes = pack.get("probes")
    if not isinstance(probes, list) or len(probes) != 5:
        raise ValueError("probes must contain exactly 5 probes (L0-L4)")
    tiers_seen = [p.get("tier") for p in probes if isinstance(p, dict)]
    if sorted(tiers_seen) != sorted(TIERS):
        raise ValueError("probes must span each tier L0, L1, L2, L3, L4 exactly once")
    ids_seen = set()

    for probe in probes:
        if not isinstance(probe, dict):
            raise ValueError("each probe must be an object")
        pid = probe.get("id")
        if not isinstance(pid, str) or not AGENT_ID_RE.fullmatch(pid):
            raise ValueError("probe id invalid: {!r}".format(pid))
        if pid in ids_seen:
            raise ValueError("duplicate probe id " + pid)
        ids_seen.add(pid)
        tier = probe.get("tier")
        if tier not in TIERS:
            raise ValueError("probe {} has invalid tier {!r}".format(pid, tier))
        mode = probe.get("mode")
        if mode not in MODES:
            raise ValueError("probe {} has invalid mode {!r}".format(pid, mode))
        grader = probe.get("grader")
        if grader not in GRADERS:
            raise ValueError("probe {} has unknown grader {!r}".format(pid, grader))
        prompt = probe.get("prompt")
        if not isinstance(prompt, str) or not prompt.strip() or not prompt.isascii():
            raise ValueError("probe {} prompt must be non-empty ASCII natural English".format(pid))
        if not _is_number(probe.get("timeout_s")) or not (0 < float(probe["timeout_s"]) <= 3600):
            raise ValueError("probe {} timeout_s must be in (0, 3600]".format(pid))
        threshold = probe.get("pass_threshold")
        if not _is_number(threshold) or not (0.0 < float(threshold) <= 1.0):
            raise ValueError("probe {} pass_threshold must be in (0, 1]".format(pid))

        files = probe.get("files")
        if not isinstance(files, dict) or not files:
            raise ValueError("probe {} files must be a non-empty mapping".format(pid))
        for rel, content in files.items():
            _safe_relparts(rel)
            if not isinstance(content, str):
                raise ValueError("probe {} fixture {} must be text".format(pid, rel))
            if rel.endswith(".py"):
                compile(content, "<fixture:{}>".format(rel), "exec")
        if pid == "L0-lookup":
            if len(files) != 2 or not all(name.endswith(".txt") for name in files):
                raise ValueError("L0-lookup must provide exactly 2 text corpus files")

        ref_files = probe.get("reference_files")
        if not isinstance(ref_files, dict):
            raise ValueError("probe {} reference_files must be an object".format(pid))
        for rel, content in ref_files.items():
            _safe_relparts(rel)
            if not isinstance(content, str) or rel not in files:
                raise ValueError("probe {} reference_files key {} must overlay a fixture".format(pid, rel))
            if rel.endswith(".py"):
                compile(content, "<ref:{}>".format(rel), "exec")
        if not isinstance(probe.get("reference_output"), str):
            raise ValueError("probe {} reference_output must be a string".format(pid))

        gs = probe.get("grader_spec")
        if not isinstance(gs, dict):
            raise ValueError("probe {} grader_spec must be an object".format(pid))
        if grader == "json_facts":
            fields = gs.get("fields")
            expected = gs.get("expected")
            if not isinstance(fields, dict) or not fields or not isinstance(expected, dict):
                raise ValueError("json_facts grader_spec needs fields and expected")
            if set(fields) != set(expected):
                raise ValueError("json_facts fields and expected keys differ")
            for key, kind in fields.items():
                if kind not in ("str", "int", "list[str]") or not _value_matches_kind(expected[key], kind):
                    raise ValueError("json_facts invalid type contract for key " + str(key))
            if _strict_json_loads(probe["reference_output"]) != expected:
                raise ValueError("json_facts reference_output does not match expected facts")
        elif grader == "audit_json":
            exp_ids = gs.get("expected_ids")
            if (not isinstance(exp_ids, list) or not exp_ids or
                    not all(isinstance(x, str) and x.strip() for x in exp_ids) or len(set(exp_ids)) != len(exp_ids)):
                raise ValueError("audit_json expected_ids must be unique non-empty strings")
            expected_lines = gs.get("expected_lines")
            if not isinstance(expected_lines, dict) or set(expected_lines) != set(exp_ids):
                raise ValueError("audit_json expected_lines must exactly cover expected_ids")
            for defect_id, lines in expected_lines.items():
                if (not isinstance(lines, list) or not lines or
                        any(type(line) is not int or line <= 0 for line in lines) or len(set(lines)) != len(lines)):
                    raise ValueError("audit_json acceptable lines must be unique positive integers")
            if not _is_number(gs.get("fp_penalty")) or float(gs["fp_penalty"]) < 0.0:
                raise ValueError("audit_json fp_penalty must be finite and non-negative")
            reference = _strict_json_loads(probe["reference_output"])
            if not isinstance(reference, dict) or set(reference) != {"findings"}:
                raise ValueError("audit_json reference_output must contain only findings")
            findings = reference["findings"]
            if not isinstance(findings, list) or len(findings) != len(exp_ids):
                raise ValueError("audit_json reference findings must exactly cover expected_ids")
            seen_reference = set()
            for item in findings:
                if not isinstance(item, dict) or set(item) != {"id", "line"}:
                    raise ValueError("audit_json reference finding keys must be exactly id and line")
                defect_id = item["id"]
                if defect_id not in expected_lines or defect_id in seen_reference:
                    raise ValueError("audit_json reference contains unknown or duplicate defect id")
                if item["line"] not in expected_lines[defect_id]:
                    raise ValueError("audit_json reference contains an unacceptable defect line")
                seen_reference.add(defect_id)
        elif grader == "python_tests":
            if mode != "write":
                raise ValueError("python_tests probes must use write mode")
            mod_rel = gs.get("module_file")
            _safe_relparts(mod_rel)
            if mod_rel not in files or not mod_rel.endswith(".py") or mod_rel not in ref_files:
                raise ValueError("python_tests module_file {} must be a Python fixture with reference".format(mod_rel))
            funcs = gs.get("functions")
            if not isinstance(funcs, dict) or not funcs:
                raise ValueError("python_tests functions mapping required")
            for fname, args in funcs.items():
                if not isinstance(fname, str) or not isinstance(args, list) or not all(isinstance(a, str) for a in args):
                    raise ValueError("python_tests function signature spec invalid")
            starter_tree = ast.parse(files[mod_rel])
            starter_fns = {n.name: n for n in starter_tree.body if isinstance(n, ast.FunctionDef)}
            for keep in gs.get("preserve_ast", []):
                if keep not in starter_fns:
                    raise ValueError("preserve_ast names unknown starter function " + str(keep))
            test_code = gs.get("test_code")
            if not isinstance(test_code, str) or not test_code.strip():
                raise ValueError("python_tests test_code required")
            compile(test_code, "<hidden-tests:{}>".format(pid), "exec")
            if not _is_number(gs.get("grader_timeout_s", 10)) or float(gs.get("grader_timeout_s", 10)) <= 0:
                raise ValueError("grader_timeout_s must be positive")
    return True


def load_pack(path: Optional[os.PathLike] = None) -> Dict[str, Any]:
    target = Path(path) if path is not None else PACK_PATH
    try:
        raw = target.read_text(encoding="utf-8")
    except OSError as exc:
        raise BenchmarkError("cannot read benchmark pack {}: {}".format(target, exc)) from exc
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise BenchmarkError("benchmark pack {} is not valid JSON: {}".format(target, exc)) from exc
    validate_pack(data)
    return data


# ---------------------------------------------------------------------------
# Budget directory and locked JSONL persistence (fleet_compat locking)
# ---------------------------------------------------------------------------

def budget_dir() -> str:
    raw = os.environ.get("AGY_BUDGET_DIR")
    if raw:
        return os.path.realpath(os.path.expanduser(raw))
    xdg = os.environ.get("XDG_CACHE_HOME")
    if xdg:
        return os.path.realpath(os.path.join(os.path.expanduser(xdg), "agent-budget"))
    return os.path.realpath(os.path.join(os.path.expanduser("~"), ".cache", "agent-budget"))


def benchmarks_path() -> str:
    return os.path.join(budget_dir(), "benchmarks.jsonl")


def _lock_path_for(path: str) -> str:
    return os.path.join(os.path.dirname(path), ".benchmarks.lock")


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        view = view[written:]


def _append_record(record: Dict[str, Any], path: Optional[str] = None) -> str:
    target = path or benchmarks_path()
    directory = os.path.dirname(target)
    os.makedirs(directory, exist_ok=True)
    line = (json.dumps(record, ensure_ascii=True, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")
    lock_fd = fleet_compat.open_regular_nofollow(_lock_path_for(target), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fleet_compat.fcntl.flock(lock_fd, fleet_compat.LOCK_EX)
        try:
            fd = fleet_compat.open_regular_nofollow(
                target, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600,
            )
            try:
                _write_all(fd, line)
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            fleet_compat.fcntl.flock(lock_fd, fleet_compat.LOCK_UN)
    finally:
        os.close(lock_fd)
    return target


def _read_events(path: Optional[str] = None) -> List[Dict[str, Any]]:
    target = path or benchmarks_path()
    if os.path.islink(target) or not os.path.isfile(target):
        return []
    lock_path = _lock_path_for(target)
    lock_fd: Optional[int] = None
    try:
        if os.path.isfile(lock_path) and not os.path.islink(lock_path):
            lock_fd = fleet_compat.open_regular_nofollow(lock_path, os.O_RDWR)
            fleet_compat.fcntl.flock(lock_fd, fleet_compat.LOCK_SH)
        with open(target, "r", encoding="utf-8", errors="replace") as stream:
            lines = stream.readlines()
    finally:
        if lock_fd is not None:
            try:
                fleet_compat.fcntl.flock(lock_fd, fleet_compat.LOCK_UN)
            finally:
                os.close(lock_fd)
    events: List[Dict[str, Any]] = []
    for line in lines:
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict) and obj.get("ev") in ("micro_bench", "external_hint"):
            events.append(obj)
    return events


# ---------------------------------------------------------------------------
# Locked schema validators
# ---------------------------------------------------------------------------

def validate_micro_record(rec: Any) -> bool:
    if not isinstance(rec, dict) or set(rec.keys()) != MICRO_KEYS:
        return False
    if rec["ev"] != "micro_bench":
        return False
    for key in ("agent_id", "model", "thinking", "pack_version"):
        if not isinstance(rec[key], str) or not rec[key]:
            return False
    if type(rec["ts"]) is not float or not math.isfinite(rec["ts"]):
        return False
    if rec["max_tier"] not in TIERS:
        return False
    roles = rec["recommended_role_tiers"]
    if not isinstance(roles, dict) or not set(roles).issubset(set(ROLES)):
        return False
    for value in roles.values():
        if value is not None and (type(value) is not int or not 1 <= value <= 4):
            return False
    scores = rec["scores_by_tier"]
    if not isinstance(scores, dict) or not scores or not set(scores).issubset(set(TIERS)):
        return False
    for value in scores.values():
        if type(value) is not float or not (0.0 <= value <= 1.0):
            return False
    lat = rec["latency_s"]
    if not isinstance(lat, dict) or not set(lat).issubset(set(TIERS)):
        return False
    for value in lat.values():
        if type(value) is not float or value < 0.0:
            return False
    if type(rec["passed"]) is not int or type(rec["total"]) is not int:
        return False
    if not (0 <= rec["passed"] <= rec["total"] and rec["total"] > 0):
        return False
    if type(rec["prior_weight"]) is not float or rec["prior_weight"] != PRIOR_WEIGHT:
        return False
    return rec["status"] == STATUS_LABEL


def validate_hint_record(rec: Any) -> bool:
    if not isinstance(rec, dict) or set(rec.keys()) != HINT_KEYS:
        return False
    if rec["ev"] != "external_hint":
        return False
    if not isinstance(rec["agent_id"], str) or not AGENT_ID_RE.fullmatch(rec["agent_id"]):
        return False
    if not isinstance(rec["source"], str) or not rec["source"]:
        return False
    if type(rec["ts"]) is not float or not math.isfinite(rec["ts"]):
        return False
    for key in ("coding_score", "tps", "ttft_s"):
        if rec[key] is not None and (type(rec[key]) is not float or not _is_nonneg_float(rec[key])):
            return False
    if not isinstance(rec["note"], str) or "pack_version=" not in rec["note"]:
        return False
    if type(rec["prior_weight"]) is not float or rec["prior_weight"] != PRIOR_WEIGHT:
        return False
    return True


# ---------------------------------------------------------------------------
# Worker-first capability boundary math
# ---------------------------------------------------------------------------

def compute_max_tier(tier_passed: Mapping[str, bool]) -> Optional[str]:
    """Highest contiguous passed tier across tested tiers in L0..L4 order (None if none pass).

    Untested tiers are skipped so explicit `--tiers` subsets work, while a failed
    lower tier always stops the boundary (non-contiguous lucky passes do not count).
    """
    best: Optional[str] = None
    for tier in TIERS:
        if tier not in tier_passed:
            continue
        if tier_passed[tier]:
            best = tier
        else:
            break
    return best


def recommended_tier(tier_passed: Mapping[str, bool]) -> Optional[str]:
    """Alias for compute_max_tier (worker-first highest contiguous passed tier)."""
    return compute_max_tier(tier_passed)


compute_recommended_tier = recommended_tier


def compute_recommended_role_tiers(tier_passed: Mapping[str, bool]) -> Dict[str, Optional[int]]:
    """Role-specific advisory model tiers (1..4) compatible with routing profile role maps.

    Returns None for roles whose supporting probe floor was not passed. A model that
    passes only L0/L1/L2 keeps scout/fast-task/project-coding recommendations and is
    never penalized for missing L4.
    """
    l0 = bool(tier_passed.get("L0"))
    l1 = bool(tier_passed.get("L1"))
    l2 = bool(tier_passed.get("L2"))
    l3 = bool(tier_passed.get("L3"))
    l4 = bool(tier_passed.get("L4"))
    return {
        "scout": (2 if l1 else 1) if l0 else None,
        "fast-task": (3 if l3 else 2) if l1 else None,
        "project-coding": (3 if l3 else 2) if l2 else None,
        "review": 4 if l4 else (3 if l3 else None),
        "advisor": 4 if (l3 and l4) else (3 if l3 else None),
    }


def build_micro_record(
    agent_id: str,
    model: str,
    thinking: str,
    pack_version: str,
    tier_passed: Mapping[str, bool],
    scores_by_tier: Mapping[str, float],
    latency_s: Mapping[str, float],
    passed: int,
    total: int,
    ts: Optional[float] = None,
) -> Dict[str, Any]:
    boundary = compute_max_tier(tier_passed)
    record = {
        "ev": "micro_bench",
        "agent_id": str(agent_id),
        "model": str(model or "unknown"),
        "thinking": str(thinking or "default"),
        "pack_version": str(pack_version),
        "ts": float(time.time() if ts is None else ts),
        # Locked schema restricts max_tier to L0..L4; when nothing passes we floor at L0
        # with all recommended_role_tiers=None (compute_max_tier itself returns None).
        "max_tier": boundary if boundary is not None else "L0",
        "recommended_role_tiers": compute_recommended_role_tiers(tier_passed),
        "scores_by_tier": {k: float(round(min(1.0, max(0.0, float(v))), 6)) for k, v in scores_by_tier.items()},
        "latency_s": {k: float(round(max(0.0, float(v)), 3)) for k, v in latency_s.items()},
        "passed": int(passed),
        "total": int(total),
        "prior_weight": PRIOR_WEIGHT,
        "status": STATUS_LABEL,
    }
    if not validate_micro_record(record):
        raise RuntimeError("internal error: constructed micro_bench record failed schema validation")
    return record


# ---------------------------------------------------------------------------
# Deterministic graders (bounded subprocess execution, zero network)
# ---------------------------------------------------------------------------

_TEST_RUNNER_BOOTSTRAP = (
    "import importlib.util\n"
    "import sys\n"
    "_spec = importlib.util.spec_from_file_location('_yf_bench_candidate', sys.argv[1])\n"
    "if _spec is None or _spec.loader is None:\n"
    "    raise SystemExit('cannot load candidate module')\n"
    "_mod = importlib.util.module_from_spec(_spec)\n"
    "sys.modules[_spec.name] = _mod\n"
    "_spec.loader.exec_module(_mod)\n"
    "for _k in dir(_mod):\n"
    "    if not _k.startswith('__'):\n"
    "        globals()[_k] = getattr(_mod, _k)\n"
)


def _temp_parent() -> Optional[str]:
    raw = os.environ.get("AGY_SCRATCH")
    if raw and os.path.isdir(raw):
        return raw
    return None


def _new_temp_dir(prefix: str = "yf-bench-") -> tempfile.TemporaryDirectory:
    return tempfile.TemporaryDirectory(prefix=prefix, dir=_temp_parent())


def _minimal_test_env() -> Dict[str, str]:
    env: Dict[str, str] = {}
    for key in ("PATH", "SYSTEMROOT", "COMSPEC", "PATHEXT", "TEMP", "TMP", "TMPDIR",
                "USERPROFILE", "HOMEDRIVE", "HOMEPATH"):
        if os.environ.get(key):
            env[key] = os.environ[key]
    return env


def _close_process_pipes(proc: subprocess.Popen) -> None:
    for pipe in (proc.stdout, proc.stderr):
        if pipe is not None:
            try:
                pipe.close()
            except OSError:
                pass


def _signal_process_tree(proc: subprocess.Popen, job: Any, *, force: bool) -> None:
    if job is not None:
        try:
            job.terminate()
        except Exception:
            pass
    fleet_compat.kill_process_group(proc.pid, force=force)
    if force and proc.poll() is None:
        try:
            proc.kill()
        except OSError:
            pass


def _reap_after_termination(proc: subprocess.Popen, job: Any) -> Tuple[str, str]:
    """Bounded TERM -> grace -> KILL, also reaping the direct child even on interrupt."""
    out = ""
    err = ""
    try:
        _signal_process_tree(proc, job, force=False)
        try:
            out, err = proc.communicate(timeout=TERMINATION_GRACE_S)
        except subprocess.TimeoutExpired:
            pass
    finally:
        # Force group KILL and bounded direct-child wait even if interrupted during grace.
        _signal_process_tree(proc, job, force=True)
        try:
            final_out, final_err = proc.communicate(timeout=5.0)
            out = final_out or out
            err = final_err or err
        except (subprocess.TimeoutExpired, BaseException):
            pass
        if proc.returncode is None:
            try:
                proc.wait(timeout=1.0)
            except (subprocess.TimeoutExpired, BaseException):
                pass
    return out or "", err or ""


def _exec_bounded(cmd: List[str], cwd: str, env: Dict[str, str], timeout_s: float, *,
                  cancel_event=None) -> Dict[str, Any]:
    start = time.monotonic()
    if cancel_event is not None and cancel_event.is_set():
        return dict(returncode=-1, stdout='', stderr='', timed_out=False, cancelled=True, latency_s=0.0)
    proc = subprocess.Popen(
        cmd,
        cwd=cwd,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        **fleet_compat.process_group_popen_kwargs()
    )
    job = fleet_compat.assign_process_to_job(proc)
    timed_out = False
    cancelled = False
    out = ""
    err = ""
    try:
        try:
            if cancel_event is None:
                out, err = proc.communicate(timeout=max(0.1, float(timeout_s)))
            else:
                deadline = time.monotonic() + max(0.1, float(timeout_s))
                while True:
                    if cancel_event.is_set():
                        cancelled = True
                        out, err = _reap_after_termination(proc, job)
                        break
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise subprocess.TimeoutExpired(cmd, timeout_s)
                    try:
                        out, err = proc.communicate(timeout=min(0.25, remaining))
                        break
                    except subprocess.TimeoutExpired:
                        continue
        except subprocess.TimeoutExpired:
            timed_out = True
            out, err = _reap_after_termination(proc, job)
        except BaseException:
            # KeyboardInterrupt and other exceptions must never orphan the child tree.
            _reap_after_termination(proc, job)
            raise
        else:
            # The leader can exit while its descendants survive. The isolated group/job
            # lets us clean those residuals without signalling the caller's group.
            if not cancelled:
                _signal_process_tree(proc, job, force=True)
    finally:
        _close_process_pipes(proc)
        if job is not None:
            fleet_compat.terminate_job(job)
    if proc.returncode is None:
        try:
            proc.wait(timeout=1.0)
        except subprocess.TimeoutExpired:
            pass
    return {
        "returncode": proc.returncode if proc.returncode is not None else -1,
        "stdout": out or "",
        "stderr": err or "",
        "timed_out": timed_out,
        "cancelled": cancelled,
        "latency_s": round(max(0.0, time.monotonic() - start), 3),
    }


def _run_delegate(cmd: List[str], cwd: str, env: Dict[str, str], timeout_s: float, *,
                  cancel_event=None) -> Dict[str, Any]:
    """Execute agent-delegate under a hard wall timeout and process-tree cleanup."""
    kwargs = {'cancel_event': cancel_event} if cancel_event is not None else {}
    return _exec_bounded(cmd, cwd, env, timeout_s, **kwargs)


def _write_workspace_files(workdir: str, files: Mapping[str, str]) -> None:
    root_abs = os.path.abspath(workdir)
    os.makedirs(root_abs, exist_ok=True)
    root_real = os.path.realpath(root_abs)
    for rel in sorted(files):
        parts = _safe_relparts(rel)
        dest = os.path.join(root_abs, *parts)
        if os.path.commonpath([root_real, os.path.realpath(os.path.dirname(dest))]) != root_real:
            raise ValueError("fixture path escapes workspace: " + rel)
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        with open(dest, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(files[rel])


def _grade_json_facts(probe: Mapping[str, Any], stdout: str) -> Dict[str, Any]:
    gs = probe["grader_spec"]
    fields = gs["fields"]
    expected = gs["expected"]
    try:
        obj = _strict_json_loads(stdout)
    except (ValueError, json.JSONDecodeError):
        return {"score": 0.0, "passed": False, "detail": "strict_json_parse_failed"}
    if not isinstance(obj, dict) or set(obj.keys()) != set(fields.keys()):
        return {"score": 0.0, "passed": False, "detail": "exact_schema_keys_failed"}
    for key, kind in fields.items():
        if not _value_matches_kind(obj[key], kind):
            return {"score": 0.0, "passed": False, "detail": "schema_type_failed:" + key}
        if kind == "list[str]" and len(set(obj[key])) != len(obj[key]):
            return {"score": 0.0, "passed": False, "detail": "duplicate_list_item:" + key}

    def _facts(d: Mapping[str, Any]) -> set:
        items = set()
        for key, kind in fields.items():
            if kind == "list[str]":
                for elem in d[key]:
                    items.add((key, elem))
            else:
                items.add((key, d[key]))
        return items

    pred_items = _facts(obj)
    exp_items = _facts(expected)
    tp = len(pred_items & exp_items)
    precision = tp / len(pred_items) if pred_items else 0.0
    recall = tp / len(exp_items) if exp_items else 0.0
    f1 = (2.0 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0
    score = float(round(min(1.0, max(0.0, f1)), 6))
    return {
        "score": score,
        "passed": bool(score >= float(probe["pass_threshold"])),
        "detail": "f1={:.6f},precision={:.6f},recall={:.6f}".format(f1, precision, recall),
    }


def _grade_audit_json(probe: Mapping[str, Any], stdout: str) -> Dict[str, Any]:
    gs = probe["grader_spec"]
    expected_norm = {str(x) for x in gs["expected_ids"]}
    penalty = float(gs["fp_penalty"])
    try:
        obj = _strict_json_loads(stdout)
    except (ValueError, json.JSONDecodeError):
        return {"score": 0.0, "passed": False, "detail": "strict_json_parse_failed"}
    if not isinstance(obj, dict) or set(obj.keys()) != {"findings"} or not isinstance(obj["findings"], list):
        return {"score": 0.0, "passed": False, "detail": "findings_schema_failed"}
    expected_lines = gs["expected_lines"]
    reported = set()
    for item in obj["findings"]:
        if not isinstance(item, dict) or set(item) != {"id", "line"}:
            return {"score": 0.0, "passed": False, "detail": "finding_item_exact_keys_required"}
        if not isinstance(item.get("id"), str) or not item["id"]:
            return {"score": 0.0, "passed": False, "detail": "finding_item_missing_id"}
        defect_id = item["id"]
        if defect_id in reported:
            return {"score": 0.0, "passed": False, "detail": "duplicate_finding_id:" + defect_id}
        if defect_id not in expected_norm or defect_id not in expected_lines:
            return {"score": 0.0, "passed": False, "detail": "unknown_finding_id:" + defect_id}
        if type(item["line"]) is not int:
            return {"score": 0.0, "passed": False, "detail": "finding_line_not_int"}
        if item["line"] not in expected_lines[defect_id]:
            return {"score": 0.0, "passed": False, "detail": "finding_line_not_acceptable:" + defect_id}
        reported.add(defect_id)
    tp = len(reported & expected_norm)
    fp = len(reported - expected_norm)
    recall = tp / len(expected_norm) if expected_norm else 0.0
    raw_score = recall - penalty * fp
    score = float(round(min(1.0, max(0.0, raw_score)), 6))
    return {
        "score": score,
        "passed": bool(score >= float(probe["pass_threshold"])),
        "detail": "recall={:.4f},fp={},tp={}/{}".format(recall, fp, tp, len(expected_norm)),
    }


def _read_candidate_module(workdir: str, rel_path: str) -> Tuple[str, str]:
    parts = _safe_relparts(rel_path)
    root_abs = os.path.abspath(workdir)
    root_real = os.path.realpath(root_abs)
    cur = root_abs
    for part in parts:
        cur = os.path.join(cur, part)
        if os.path.lexists(cur) and os.path.islink(cur):
            raise ValueError("refusing symlink component in candidate module path")
    if not os.path.isfile(cur):
        raise ValueError("candidate module missing")
    real = os.path.realpath(cur)
    if os.path.commonpath([root_real, real]) != root_real:
        raise ValueError("candidate module escapes workspace")
    if os.path.getsize(cur) > 1024 * 1024:
        raise ValueError("candidate module exceeds size limit")
    with open(cur, "r", encoding="utf-8") as stream:
        return stream.read(), real


def _top_level_functions(tree: ast.Module) -> Dict[str, ast.FunctionDef]:
    return {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}


def _signature_kinds(node: ast.FunctionDef) -> List[Tuple[str, str]]:
    return (
        [(arg.arg, "positional-only") for arg in getattr(node.args, "posonlyargs", [])]
        + [(arg.arg, "positional-or-keyword") for arg in node.args.args]
        + [(arg.arg, "keyword-only") for arg in node.args.kwonlyargs]
    )


def _grade_python_tests(
    probe: Mapping[str, Any],
    workdir: str,
    cancel_event: Optional[threading.Event] = None,
) -> Dict[str, Any]:
    gs = probe["grader_spec"]
    mod_rel = gs["module_file"]
    try:
        source, real_path = _read_candidate_module(workdir, mod_rel)
        tree = ast.parse(source)
        starter_source = probe["files"][mod_rel]
        starter_tree = ast.parse(starter_source)
    except (OSError, SyntaxError, ValueError, UnicodeDecodeError) as exc:
        return {"score": 0.0, "passed": False, "detail": "source_read_or_syntax_failed:" + type(exc).__name__}

    fns = _top_level_functions(tree)
    starter_fns = _top_level_functions(starter_tree)
    reference_tree = ast.parse(probe["reference_files"][mod_rel])
    reference_fns = _top_level_functions(reference_tree)
    for fname, expected_args in gs["functions"].items():
        node = fns.get(fname)
        reference = reference_fns.get(fname)
        if node is None or reference is None:
            return {"score": 0.0, "passed": False, "detail": "missing_function:" + fname}
        got_args = [name for name, _kind in _signature_kinds(node)]
        if (got_args != list(expected_args) or _signature_kinds(node) != _signature_kinds(reference)
                or node.args.vararg is not None or node.args.kwarg is not None
                or node.args.defaults or any(default is not None for default in node.args.kw_defaults)):
            return {"score": 0.0, "passed": False, "detail": "signature_changed:" + fname}
    for keep in gs.get("preserve_ast", []):
        cand = fns.get(keep)
        base = starter_fns.get(keep)
        if cand is None or base is None:
            return {"score": 0.0, "passed": False, "detail": "preserved_function_missing:" + keep}
        if ast.dump(cand, include_attributes=False) != ast.dump(base, include_attributes=False):
            return {"score": 0.0, "passed": False, "detail": "preserved_function_ast_changed:" + keep}
    if gs.get("preserve_docstring"):
        if ast.get_docstring(tree, clean=False) != ast.get_docstring(starter_tree, clean=False):
            return {"score": 0.0, "passed": False, "detail": "module_docstring_changed"}

    grader_timeout = float(gs.get("grader_timeout_s", 10))
    script_body = (
        _TEST_RUNNER_BOOTSTRAP + "\n" + gs["test_code"] + "\n"
        + "print({!r})\n".format(PYTHON_TEST_SENTINEL)
    )
    try:
        with _new_temp_dir(prefix="yf-bench-grader-") as grader_dir:
            script_path = os.path.join(grader_dir, "_run_hidden_tests.py")
            with open(script_path, "w", encoding="utf-8", newline="\n") as stream:
                stream.write(script_body)
            res = _exec_bounded(
                [sys.executable, "-I", "-B", "-X", "utf8", script_path, real_path],
                cwd=grader_dir,
                env=_minimal_test_env(),
                timeout_s=grader_timeout,
                cancel_event=cancel_event,
            )
    except OSError as exc:
        return {"score": 0.0, "passed": False, "infra_error": True,
                "detail": "grader_infrastructure_error:" + type(exc).__name__}
    if res.get("cancelled"):
        return {"score": 0.0, "passed": False, "cancelled": True, "detail": "cancelled"}
    if res["timed_out"]:
        return {"score": 0.0, "passed": False, "detail": "test_harness_timeout"}
    if res["returncode"] != 0:
        tail = (res["stderr"] or res["stdout"] or "").strip().splitlines()
        summary = tail[-1][:160] if tail else "nonzero exit"
        return {"score": 0.0, "passed": False, "detail": "assertion_failed:" + summary}
    output_lines = (res["stdout"] or "").strip().splitlines()
    if not output_lines or output_lines[-1].strip() != PYTHON_TEST_SENTINEL:
        return {"score": 0.0, "passed": False, "detail": "completion_sentinel_missing"}
    return {"score": 1.0, "passed": bool(1.0 >= float(probe["pass_threshold"])), "detail": "all_tests_passed"}


def grade_probe(
    probe: Mapping[str, Any],
    workdir: str,
    stdout: str = "",
    cancel_event: Optional[threading.Event] = None,
) -> Dict[str, Any]:
    grader = probe.get("grader")
    try:
        if grader == "json_facts":
            return _grade_json_facts(probe, stdout)
        if grader == "audit_json":
            return _grade_audit_json(probe, stdout)
        if grader == "python_tests":
            return _grade_python_tests(probe, workdir, cancel_event=cancel_event)
        return {"score": 0.0, "passed": False, "infra_error": True, "detail": "unknown_grader:" + str(grader)}
    except Exception as exc:  # Grader faults are non-measurements, never silent zero scores.
        return {"score": 0.0, "passed": False, "infra_error": True, "detail": "grader_exception:" + type(exc).__name__}


# ---------------------------------------------------------------------------
# Delegate invocation and run orchestration
# ---------------------------------------------------------------------------

def build_delegate_args(
    probe: Mapping[str, Any],
    agent: str,
    workdir: str,
    timeout_s: float,
    thinking: Optional[str] = None,
) -> List[str]:
    args = [
        agent,
        "--stateless",
        "--no-fallback",
        "--no-budget-refresh",
        "--no-workflow",
        "-C", workdir,
        "-t", str(max(1, int(math.ceil(float(timeout_s))))),
        "--hard-timeout",
        "-L", "bench-" + probe["id"],
        "--read-only" if probe["mode"] == "read-only" else "--write",
        "--role", TIER_ROLE[probe["tier"]],
        "--complexity-tier", probe["tier"],
    ]
    if thinking:
        args.extend(["--thinking", thinking])
    args.extend(["--", probe["prompt"]])
    return args


def build_delegate_command(
    probe: Mapping[str, Any],
    agent: str,
    workdir: str,
    timeout_s: float,
    thinking: Optional[str] = None,
) -> List[str]:
    args = build_delegate_args(probe, agent, workdir, timeout_s, thinking)
    if fleet_compat.IS_WINDOWS:
        bash_bin = fleet_compat.find_git_bash()
        if not bash_bin:
            raise BenchmarkError("Git Bash is required to run agent-delegate.sh on Windows")
        script_arg = Path(DELEGATE_SH).as_posix()
        # Normalize -C directory argument to forward slashes for Git Bash cd compatibility.
        for idx, token in enumerate(args):
            if token == "-C" and idx + 1 < len(args):
                args[idx + 1] = Path(args[idx + 1]).as_posix()
        cmd = [bash_bin, script_arg] + args
        return fleet_compat.resolve_windows_command(cmd)
    bash_bin = shutil.which("bash") or "bash"
    return [bash_bin, str(DELEGATE_SH)] + args


def _resolve_agent_metadata(
    agent: str,
    thinking: Optional[str] = None,
    mode: str = "write",
) -> Dict[str, Any]:
    if mode not in MODES:
        raise BenchmarkError("invalid registry preflight mode: {!r}".format(mode))
    cmd = [sys.executable, "-X", "utf8", str(REGISTRY_PY), "resolve", agent,
           "--json", "--stateless", "--read-only" if mode == "read-only" else "--write"]
    if thinking:
        cmd.extend(["--thinking", thinking])
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=20,
            env=dict(os.environ, PYTHONUTF8="1"),
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise BenchmarkError("agent registry preflight failed for {}: {}".format(agent, exc)) from exc
    if proc.returncode != 0:
        msg = (proc.stderr or proc.stdout or "").strip().replace("\n", " ")[:300]
        raise BenchmarkError("agent registry rejected '{}' or its options: {}".format(agent, msg))
    try:
        data = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise BenchmarkError("agent registry returned non-JSON metadata") from exc
    if not isinstance(data, dict):
        raise BenchmarkError("agent registry returned non-object metadata")
    return data


def _non_measurement(agent_id: str, pack_version: str, reason: str, detail: str) -> Dict[str, Any]:
    return {
        "status": "non_measurement",
        "written": False,
        "agent_id": agent_id,
        "pack_version": pack_version,
        "reason": reason,
        "detail": detail,
        "message": "Benchmark was not measured; fix the preflight/infrastructure error and retry. No JSONL record was written.",
    }


def _normalized_resolved_identity(meta: Mapping[str, Any], requested_thinking: Optional[str]) -> Tuple[str, str, str]:
    try:
        canonical = validate_agent_id(meta.get("agent_id"))
    except ValueError as exc:
        raise BenchmarkError("registry returned invalid canonical agent_id") from exc
    raw_model = meta.get("model")
    if not isinstance(raw_model, str) or not raw_model.strip():
        raise BenchmarkError("registry returned no resolved model for {}".format(canonical))
    model = raw_model.strip()
    raw_thinking = meta.get("thinking")
    if raw_thinking is not None and not isinstance(raw_thinking, str):
        raise BenchmarkError("registry returned non-string thinking metadata")
    resolved_thinking = (raw_thinking or "").strip().lower()
    if not resolved_thinking or requested_thinking == "none":
        resolved_thinking = "none"
    try:
        resolved_thinking = _clean_thinking(resolved_thinking) or "none"
    except ValueError as exc:
        raise BenchmarkError("registry returned invalid thinking metadata") from exc
    return canonical, model, resolved_thinking


def _preflight_probe(
    probe: Mapping[str, Any],
    agent: str,
    thinking: Optional[str],
) -> Tuple[Dict[str, Any], Tuple[str, str, str]]:
    meta = _resolve_agent_metadata(agent, thinking=thinking, mode=probe["mode"])
    identity = _normalized_resolved_identity(meta, thinking)
    if meta.get("mode") is not None and meta.get("mode") != probe["mode"]:
        raise BenchmarkError(
            "registry mode mismatch for {}: requested {}, resolved {}".format(
                probe["id"], probe["mode"], meta.get("mode"),
            )
        )
    command = meta.get("command")
    if command is not None:
        if not isinstance(command, list) or not command or not isinstance(command[0], str) or not command[0]:
            raise BenchmarkError("registry returned an invalid CLI command for {}".format(identity[0]))
        executable = command[0]
        if os.path.isabs(executable):
            available = os.path.isfile(executable) and os.access(executable, os.X_OK)
        else:
            available = shutil.which(executable) is not None
        if not available:
            raise BenchmarkError(
                "required CLI binary {!r} for {} is missing or not executable; install it or choose another agent".format(
                    executable, identity[0],
                )
            )
    return meta, identity


def _read_delegate_result(path: str) -> Optional[Dict[str, Any]]:
    if not os.path.isfile(path) or os.path.islink(path):
        return None
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as stream:
            data = json.load(stream)
    except (OSError, ValueError) as exc:
        raise BenchmarkError("delegate result file is unreadable or invalid JSON: {}".format(exc)) from exc
    if not isinstance(data, dict):
        raise BenchmarkError("delegate result file must contain a JSON object")
    return data


def _inner_timeout(result: Optional[Mapping[str, Any]]) -> bool:
    if not result:
        return False
    if result.get("exit_code") == 124 and type(result.get("exit_code")) is int:
        return True
    for key in ("exit_class", "error_class", "status"):
        value = result.get(key)
        if isinstance(value, str) and "timeout" in value.strip().lower():
            return True
    return result.get("timed_out") is True or result.get("timeout") is True


def _delegate_failure_reason(rc: Any, inner_rc: Any, stderr: str) -> str:
    text = (stderr or "").lower()
    if rc in (69, 75) or inner_rc in (69, 75) or "quota" in text or "rate limit" in text:
        return "quota_or_handoff"
    if rc in (126, 127) or inner_rc in (126, 127) or "command not found" in text:
        return "missing_binary"
    if "read-only" in text and ("unsupported" in text or "unverified" in text or "refus" in text):
        return "unsupported_read_only"
    return "delegate_nonzero_exit"


def run_benchmark(
    agent: str,
    tiers: Any = None,
    thinking: Optional[str] = None,
    timeout: Optional[float] = None,
    dry_run: bool = False,
    pack: Optional[Dict[str, Any]] = None,
    *, cancel_event=None,
) -> Dict[str, Any]:
    pack_data = pack if pack is not None else load_pack()
    validate_pack(pack_data)
    agent_clean = validate_agent_id(agent)
    selected = normalize_tiers(tiers)
    think_clean = _clean_thinking(thinking)
    timeout_override = _clean_timeout(timeout)

    chosen_probes = [p for p in pack_data["probes"] if p["tier"] in selected]
    chosen_probes.sort(key=lambda p: (TIERS.index(p["tier"]), p["id"]))

    if dry_run:
        # Pure in-memory preview: zero files, zero directories, zero subprocesses.
        return {
            "dry_run": True,
            "written": False,
            "agent_id": agent_clean,
            "model": "",
            "thinking": think_clean or "",
            "pack_version": pack_data["pack_version"],
            "tiers": list(selected),
            "would_write": benchmarks_path(),
            "probes": [
                {
                    "id": p["id"],
                    "tier": p["tier"],
                    "mode": p["mode"],
                    "grader": p["grader"],
                    "timeout_s": timeout_override if timeout_override is not None else p["timeout_s"],
                    "prompt": p["prompt"],
                    "delegate_args": build_delegate_args(
                        p, agent_clean, "<isolated-temp-dir>",
                        timeout_override if timeout_override is not None else p["timeout_s"],
                        think_clean,
                    ),
                }
                for p in chosen_probes
            ],
        }

    canonical_agent = agent_clean
    canonical_model = ""
    canonical_thinking = ""

    def cancelled_result():
        return _non_measurement(canonical_agent, pack_data['pack_version'], 'cancelled',
                                'benchmark cancelled during shutdown')

    # Resolve every requested mode before executing any probe. This catches unsupported
    # read-only sandboxes, invalid write options, missing CLIs, and identity drift without
    # consuming probe quota or leaving a partial calibration record.
    for probe in chosen_probes:
        if cancel_event is not None and cancel_event.is_set():
            return cancelled_result()
        try:
            _meta, identity = _preflight_probe(probe, agent_clean, think_clean)
        except (BenchmarkError, OSError, ValueError) as exc:
            return _non_measurement(
                canonical_agent, pack_data["pack_version"], "preflight_failed",
                "{} ({} mode): {}".format(probe["id"], probe["mode"], exc),
            )
        if not canonical_model:
            canonical_agent, canonical_model, canonical_thinking = identity
        elif identity != (canonical_agent, canonical_model, canonical_thinking):
            return _non_measurement(
                canonical_agent, pack_data["pack_version"], "inconsistent_resolved_identity",
                "{} resolved to {!r}, expected {!r}; retry with a stable registry configuration".format(
                    probe["id"], identity, (canonical_agent, canonical_model, canonical_thinking),
                ),
            )

    by_tier: Dict[str, List[Tuple[bool, float, float]]] = {}
    passed_total = 0

    for probe in chosen_probes:
        if cancel_event is not None and cancel_event.is_set():
            return cancelled_result()
        effective_tmo = timeout_override if timeout_override is not None else float(probe["timeout_s"])
        with _new_temp_dir(prefix="yf-bench-probe-") as probe_root:
            workdir = os.path.join(probe_root, "work")
            os.makedirs(workdir, exist_ok=True)
            _write_workspace_files(workdir, probe["files"])
            result_file = os.path.join(probe_root, "delegate-result.json")
            cmd = build_delegate_command(probe, canonical_agent, workdir, effective_tmo, think_clean)
            env = dict(
                os.environ,
                PYTHONUTF8="1",
                PYTHONIOENCODING="utf-8",
                AGY_DELEGATE_RESULT_FILE=result_file,
                AGY_SYNTHETIC_RUN_KIND="micro_bench",
            )
            # Give agent-delegate's own hard -t timer a 20s grace period to clean up first.
            try:
                # Preserve existing four-argument delegate integrations when cancellation is unused.
                kwargs = {'cancel_event': cancel_event} if cancel_event is not None else {}
                res = _run_delegate(cmd, workdir, env, effective_tmo + 20.0, **kwargs)
                if res.get('cancelled') or (cancel_event is not None and cancel_event.is_set()):
                    return cancelled_result()
                rdata = _read_delegate_result(result_file)
            except (BenchmarkError, OSError) as exc:
                return _non_measurement(
                    canonical_agent, pack_data["pack_version"], "delegate_infrastructure_failure",
                    "{}: {}".format(probe["id"], exc),
                )

            timed_out = bool(res.get("timed_out"))
            if timed_out:
                return _non_measurement(
                    canonical_agent, pack_data["pack_version"], "outer_watchdog_timeout",
                    "{} exceeded the outer watchdog; no valid measurement was obtained".format(probe["id"]),
                )
            delegate_rc = res.get("returncode")
            inner_rc = rdata.get("exit_code") if rdata is not None else None
            if inner_rc is not None and type(inner_rc) is not int:
                return _non_measurement(
                    canonical_agent, pack_data["pack_version"], "invalid_delegate_result",
                    "{}: result-file exit_code must be an integer".format(probe["id"]),
                )
            if rdata is not None:
                got_aid = rdata.get("agent_id")
                got_model = rdata.get("model")
                got_think = rdata.get("thinking")
                if isinstance(got_aid, str) and got_aid.strip() and got_aid.strip() != canonical_agent:
                    return _non_measurement(
                        canonical_agent, pack_data["pack_version"], "delegate_identity_mismatch",
                        "{}: delegate ran agent {!r}, expected {!r}".format(probe["id"], got_aid, canonical_agent),
                    )
                if isinstance(got_model, str) and got_model.strip() and got_model.strip().lower() != canonical_model.strip().lower():
                    return _non_measurement(
                        canonical_agent, pack_data["pack_version"], "delegate_identity_mismatch",
                        "{}: delegate ran model {!r}, expected {!r}".format(probe["id"], got_model, canonical_model),
                    )
                if isinstance(got_think, str) and got_think.strip():
                    norm_got_think = "none" if got_think.strip().lower() == "none" else got_think.strip().lower()
                    if norm_got_think != canonical_thinking.strip().lower():
                        return _non_measurement(
                            canonical_agent, pack_data["pack_version"], "delegate_identity_mismatch",
                            "{}: delegate ran thinking {!r}, expected {!r}".format(probe["id"], got_think, canonical_thinking),
                        )
            inner_timeout = _inner_timeout(rdata)
            if not inner_timeout and ((type(delegate_rc) is not int or delegate_rc != 0)
                                      or (inner_rc is not None and inner_rc != 0)):
                reason = _delegate_failure_reason(delegate_rc, inner_rc, res.get("stderr", ""))
                return _non_measurement(
                    canonical_agent, pack_data["pack_version"], reason,
                    "{}: delegate rc={!r}, result exit_code={!r}; {}".format(
                        probe["id"], delegate_rc, inner_rc,
                        (res.get("stderr") or "delegate failed before a measurable model result").strip()[-500:],
                    ),
                )

            # Inner CLI timeouts are measured capability failures. Crucially, grade output
            # and edits are never allowed to turn rc/exit_code 124 into a pass.
            grade = (
                grade_probe(probe, workdir, res.get("stdout", ""))
                if cancel_event is None
                else grade_probe(probe, workdir, res.get("stdout", ""), cancel_event=cancel_event)
            )
            if grade.get("cancelled") or (cancel_event is not None and cancel_event.is_set()):
                return cancelled_result()
            if grade.get("infra_error"):
                return _non_measurement(
                    canonical_agent, pack_data["pack_version"], "grader_infrastructure_failure",
                    "{}: {}".format(probe["id"], grade.get("detail", "grader failed")),
                )
            score = 0.0 if inner_timeout else float(grade["score"])
            score = min(1.0, max(0.0, score))
            ok = bool(grade["passed"]) and not inner_timeout
            latency = float(res.get("latency_s") or 0.0)
            if not math.isfinite(latency) or latency < 0.0:
                latency = 0.0
            tier = probe["tier"]
            by_tier.setdefault(tier, []).append((ok, score, latency))
            if ok:
                passed_total += 1

    tier_passed: Dict[str, bool] = {}
    scores_by_tier: Dict[str, float] = {}
    latency_by_tier: Dict[str, float] = {}
    for tier in selected:
        rows = by_tier.get(tier) or []
        if not rows:
            continue
        tier_passed[tier] = all(r[0] for r in rows)
        scores_by_tier[tier] = float(round(sum(r[1] for r in rows) / len(rows), 6))
        latency_by_tier[tier] = float(round(sum(r[2] for r in rows) / len(rows), 3))

    record = build_micro_record(
        agent_id=canonical_agent,
        model=canonical_model,
        thinking=canonical_thinking,
        pack_version=pack_data["pack_version"],
        tier_passed=tier_passed,
        scores_by_tier=scores_by_tier,
        latency_s=latency_by_tier,
        passed=passed_total,
        total=len(chosen_probes),
    )
    if cancel_event is not None and cancel_event.is_set():
        return cancelled_result()
    _append_record(record)
    return record


def run(
    agent: str,
    tiers: Any = None,
    thinking: Optional[str] = None,
    timeout: Optional[float] = None,
    dry_run: bool = False,
    pack: Optional[Dict[str, Any]] = None,
    *, cancel_event=None,
) -> Dict[str, Any]:
    """Programmatic entry point for an opt-in benchmark run (mirrors run_benchmark)."""
    kwargs = {'cancel_event': cancel_event} if cancel_event is not None else {}
    return run_benchmark(agent, tiers=tiers, thinking=thinking, timeout=timeout, dry_run=dry_run, pack=pack, **kwargs)


def record_external_hint(
    agent: str,
    source: str,
    coding_score: Optional[float] = None,
    tps: Optional[float] = None,
    ttft_s: Optional[float] = None,
    note: str = "",
    pack: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    agent_clean = validate_agent_id(agent)
    if not isinstance(source, str):
        raise ValueError("source must be a string")
    src = source.strip()
    if not src or len(src) > 200 or any(ord(ch) < 32 for ch in src):
        raise ValueError("source must be 1..200 printable characters on one line")
    if not isinstance(note, str):
        raise ValueError("note must be a string")

    def _opt(name: str, value: Any) -> Optional[float]:
        if value is None:
            return None
        if type(value) is not float and type(value) is not int:
            raise ValueError("{} must be a finite non-negative number".format(name))
        if not _is_nonneg_float(value):
            raise ValueError("{} must be a finite non-negative number".format(name))
        return float(value)

    clean_cs = _opt("coding-score", coding_score)
    clean_tps = _opt("tps", tps)
    clean_ttft = _opt("ttft-s", ttft_s)
    ver = pack["pack_version"] if pack is not None else load_pack()["pack_version"]
    clean_note = note.strip()
    stamped_note = "pack_version={}".format(ver) + ("; " + clean_note if clean_note else "")

    record = {
        "ev": "external_hint",
        "agent_id": agent_clean,
        "source": src,
        "ts": float(time.time()),
        "coding_score": clean_cs,
        "tps": clean_tps,
        "ttft_s": clean_ttft,
        "note": stamped_note,
        "prior_weight": PRIOR_WEIGHT,
    }
    if not validate_hint_record(record):
        raise RuntimeError("internal error: constructed external_hint failed schema validation")
    _append_record(record)
    return record


# ---------------------------------------------------------------------------
# Status and listing
# ---------------------------------------------------------------------------

def collect_status(agent: Optional[str] = None, path: Optional[str] = None) -> Dict[str, Any]:
    events = _read_events(path)
    latest: Dict[str, Dict[str, Any]] = {}
    for ev in events:
        aid = ev.get("agent_id")
        kind = ev.get("ev")
        if kind == "micro_bench":
            valid = validate_micro_record(ev)
        elif kind == "external_hint":
            valid = validate_hint_record(ev)
        else:
            valid = False
        if not valid or not isinstance(aid, str):
            continue
        slot = latest.setdefault(aid, {"micro_bench": None, "external_hint": None})
        previous = slot[kind]
        if previous is None or (ev["ts"], json.dumps(ev, sort_keys=True)) >= (
                previous["ts"], json.dumps(previous, sort_keys=True)):
            slot[kind] = ev
    if agent is not None:
        slot = latest.get(agent, {"micro_bench": None, "external_hint": None})
        micro = slot["micro_bench"]
        return {
            "agent_id": agent,
            "max_tier": micro.get("max_tier") if isinstance(micro, dict) else None,
            "micro_bench": micro,
            "external_hint": slot["external_hint"],
        }
    ordered = {aid: latest[aid] for aid in sorted(latest)}
    return {"agents": ordered, "total_agents": len(ordered), "path": path or benchmarks_path()}


def list_pack_summary(pack: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    data = pack if pack is not None else load_pack()
    return {
        "pack_version": data["pack_version"],
        "methodology_notes": data["methodology_notes"],
        "living_benchmarks": data["living_benchmarks"],
        "probes": [
            {
                "id": p["id"],
                "tier": p["tier"],
                "title": p["title"],
                "mode": p["mode"],
                "grader": p["grader"],
                "timeout_s": p["timeout_s"],
                "pass_threshold": p["pass_threshold"],
            }
            for p in sorted(data["probes"], key=lambda x: TIERS.index(x["tier"]))
        ],
    }


def _format_micro_brief(rec: Optional[Dict[str, Any]]) -> str:
    if not rec:
        return "  micro_bench: none"
    scores = ",".join("{}={:.2f}".format(k, rec["scores_by_tier"][k]) for k in TIERS if k in rec["scores_by_tier"])
    roles = ",".join("{}={}".format(k, rec["recommended_role_tiers"].get(k)) for k in ROLES
                     if rec["recommended_role_tiers"].get(k) is not None)
    return (
        "  micro_bench: max_tier={} passed={}/{} pack={} model={} thinking={} scores=[{}] roles=[{}]".format(
            rec["max_tier"], rec["passed"], rec["total"], rec["pack_version"],
            rec["model"], rec["thinking"], scores, roles,
        )
    )


def _format_hint_brief(rec: Optional[Dict[str, Any]]) -> str:
    if not rec:
        return "  external_hint: none"
    return (
        "  external_hint: source={} coding_score={} tps={} ttft_s={} note={}".format(
            rec["source"], rec["coding_score"], rec["tps"], rec["ttft_s"], rec["note"],
        )
    )


def _print_status_human(data: Dict[str, Any]) -> None:
    if "agent_id" in data:
        print("agent: {}".format(data["agent_id"]))
        print(_format_micro_brief(data["micro_bench"]))
        print(_format_hint_brief(data["external_hint"]))
        return
    agents = data.get("agents") or {}
    if not agents:
        print("No benchmark records found in {}".format(data.get("path", benchmarks_path())))
        return
    for aid in sorted(agents):
        print("agent: {}".format(aid))
        print(_format_micro_brief(agents[aid]["micro_bench"]))
        print(_format_hint_brief(agents[aid]["external_hint"]))


def _print_list_human(summary: Dict[str, Any]) -> None:
    print("pack_version: " + summary["pack_version"])
    print("Probes (L0-L4):")
    for p in summary["probes"]:
        print("  {} [{}] mode={} grader={} timeout={}s pass_threshold={} - {}".format(
            p["id"], p["tier"], p["mode"], p["grader"], p["timeout_s"], p["pass_threshold"], p["title"]))
    print("Living benchmark references:")
    for key in LIVING_KEYS:
        item = summary["living_benchmarks"][key]
        name = str(item.get("name", key))
        version = str(item.get("version") or "").strip()
        version_in_name = bool(version) and re.search(
            r"(?<![A-Za-z0-9])" + re.escape(version) + r"(?![A-Za-z0-9])", name, re.IGNORECASE,
        )
        extra = " " + version if version and version.lower() != "living" and not version_in_name else ""
        print("  {}: {}{} ({})".format(key, name, extra, item.get("url") or item.get("repo") or ""))


def _emit_json(payload: Dict[str, Any]) -> None:
    print(json.dumps(payload, ensure_ascii=True, indent=2, sort_keys=True))


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="yf benchmark",
        description="Opt-in local capability-boundary micro-benchmarks and external benchmark hints (alias: bench).",
    )
    parser.add_argument("--self-test", action="store_true", help="Run isolated offline self-tests and exit")
    sub = parser.add_subparsers(dest="command")

    p_list = sub.add_parser("list", help="Show pack_version, L0-L4 probes, and living benchmark references")
    p_list.add_argument("--json", action="store_true")

    p_status = sub.add_parser("status", help="Show latest micro_bench and external_hint per agent")
    p_status.add_argument("agent", nargs="?", default=None)
    p_status.add_argument("--json", action="store_true")

    p_run = sub.add_parser("run", help="Run selected probes for one agent via agent-delegate.sh --stateless (strictly opt-in)")
    p_run.add_argument("agent")
    p_run.add_argument("--tiers", default=None, help="Comma-separated subset of L0,L1,L2,L3,L4 (default: all)")
    p_run.add_argument("--thinking", default=None, help="Thinking/reasoning level override validated by agent registry")
    p_run.add_argument("--timeout", type=float, default=None, help="Per-probe hard timeout in seconds")
    p_run.add_argument("--dry-run", action="store_true", help="Preview selected probes and commands; write and run nothing")
    p_run.add_argument("--json", action="store_true")

    p_hint = sub.add_parser("record-hint", help="Record an external living-benchmark reference hint")
    p_hint.add_argument("agent")
    p_hint.add_argument("--source", required=True, help="External benchmark name and version/snapshot")
    p_hint.add_argument("--coding-score", type=_nonneg_float_arg, default=None)
    p_hint.add_argument("--tps", type=_nonneg_float_arg, default=None)
    p_hint.add_argument("--ttft-s", type=_nonneg_float_arg, default=None)
    p_hint.add_argument("--note", default="")
    p_hint.add_argument("--json", action="store_true")

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args_list = list(sys.argv[1:] if argv is None else argv)
    if args_list and args_list[0] == "--self-test" and len(args_list) == 1:
        return self_test()
    parser = build_parser()
    args = parser.parse_args(args_list)
    if args.self_test:
        return self_test()
    if not args.command:
        parser.print_help()
        return 0

    try:
        if args.command == "list":
            summary = list_pack_summary()
            if args.json:
                _emit_json(summary)
            else:
                _print_list_human(summary)
            return 0
        if args.command == "status":
            data = collect_status(agent=args.agent)
            if args.json:
                _emit_json(data)
            else:
                _print_status_human(data)
            return 0
        if args.command == "run":
            result = run_benchmark(
                args.agent,
                tiers=args.tiers,
                thinking=args.thinking,
                timeout=args.timeout,
                dry_run=args.dry_run,
            )
            if args.json:
                _emit_json(result)
            elif result.get("status") == "non_measurement":
                sys.stderr.write("benchmark: non_measurement ({}): {}\n{}\n".format(
                    result["reason"], result["detail"], result["message"],
                ))
            elif result.get("dry_run"):
                print("[dry-run] agent={} pack={} tiers={} (nothing executed or written)".format(
                    result["agent_id"], result["pack_version"], ",".join(result["tiers"])))
                for probe in result["probes"]:
                    print("  would run {} ({}) mode={} timeout={}s".format(
                        probe["id"], probe["tier"], probe["mode"], probe["timeout_s"]))
                print("  would write: {}".format(result["would_write"]))
            else:
                print(_format_micro_brief(result).strip())
                print("  saved to {}".format(benchmarks_path()))
            return 1 if result.get("status") == "non_measurement" else 0
        if args.command == "record-hint":
            rec = record_external_hint(
                args.agent,
                source=args.source,
                coding_score=args.coding_score,
                tps=args.tps,
                ttft_s=args.ttft_s,
                note=args.note,
            )
            if args.json:
                _emit_json(rec)
            else:
                print(_format_hint_brief(rec).strip())
                print("  saved to {}".format(benchmarks_path()))
            return 0
        parser.error("unknown command")
        return 2
    except (ValueError, BenchmarkError) as exc:
        sys.stderr.write("benchmark: {}\n".format(exc))
        return 2
    except OSError as exc:
        sys.stderr.write("benchmark: I/O error: {}\n".format(exc))
        return 1
    except KeyboardInterrupt:
        return 130


# ---------------------------------------------------------------------------
# Offline self-tests (strictly isolated TemporaryDirectory + patched AGY_BUDGET_DIR)
# ---------------------------------------------------------------------------

def _selftest_naive_overlay(probe: Mapping[str, Any]) -> Dict[str, str]:
    pid = probe["id"]
    if pid == "L1-format":
        code = (probe["files"]["config_tools.py"]
                .replace('return " | ".join(parts)', 'return ", ".join(parts)')
                .replace('value = "yes"', 'value = "true"')
                .replace('value = "no"', 'value = "false"'))
        return {"config_tools.py": code}
    if pid == "L2-bugfix":
        code = probe["files"]["intervals.py"].replace("if start < last[1]:", "if start <= last[1] + 1:")
        return {"intervals.py": code}
    if pid == "L3-invariant":
        code = probe["files"]["idempotency_store.py"].replace(
            '        return ("owner", rec["seq"])', '        return ("replay", rec["result"])',
        )
        return {"idempotency_store.py": code}
    return {}


def _selftest_readonly_variant(probe: Mapping[str, Any], variant: str) -> str:
    pid = probe["id"]
    if pid == "L0-lookup":
        exp = probe["grader_spec"]["expected"]
        if variant == "naive":
            wrong = dict(exp, shift_leads=["Mira Voss", "Tomas Iken", "Sera Lin"])
            return json.dumps(wrong)
        if variant == "buggy":
            wrong = dict(exp, active_sensors=11, backup_code="HM-17")
            return json.dumps(wrong)
        if variant == "malformed":
            return '{"station": "Kestrel Ridge Observatory",'
        return ""
    if variant == "naive":
        exp_lines = json.loads(probe["reference_output"])["findings"]
        return json.dumps({"findings": list(exp_lines) + [
            {"id": "clock_skew", "line": 1}, {"id": "unlocked_mapping_read", "line": 2},
        ]})
    if variant == "buggy":
        first = json.loads(probe["reference_output"])["findings"][0]
        return json.dumps({"findings": [first]})
    if variant == "malformed":
        return "Here is the audit:\n```json\n" + probe["reference_output"] + "\n```"
    return ""


def self_test() -> int:
    tests: List[Tuple[str, bool]] = []
    mod = sys.modules[__name__]

    # Fail closed if any code path tries to inspect or open the real budget cache.
    # Unlike the old before/after os.stat signature check, this proves zero access
    # even when a live file does not exist or its contents remain unchanged.
    live_root = os.path.abspath(os.path.expanduser("~/.cache/agent-budget"))
    live_accesses: List[str] = []
    real_stat = os.stat
    real_lstat = os.lstat
    real_open = open
    real_io_open = io.open
    real_os_open = os.open

    def _live_path(path: Any) -> Optional[str]:
        if not isinstance(path, (str, bytes, os.PathLike)):
            return None
        try:
            text = os.fsdecode(os.fspath(path))
            absolute = os.path.abspath(os.path.expanduser(text))
            if os.path.commonpath([live_root, absolute]) == live_root:
                return absolute
        except (TypeError, ValueError, OSError):
            pass
        return None

    def _guard_path(path: Any) -> None:
        live = _live_path(path)
        if live is not None:
            live_accesses.append(live)
            raise AssertionError("live budget filesystem access blocked: " + live)

    def _guarded_stat(path: Any, *args: Any, **kwargs: Any) -> Any:
        _guard_path(path)
        return real_stat(path, *args, **kwargs)

    def _guarded_lstat(path: Any, *args: Any, **kwargs: Any) -> Any:
        _guard_path(path)
        return real_lstat(path, *args, **kwargs)

    def _guarded_open(path: Any, *args: Any, **kwargs: Any) -> Any:
        _guard_path(path)
        return real_open(path, *args, **kwargs)

    def _guarded_io_open(path: Any, *args: Any, **kwargs: Any) -> Any:
        _guard_path(path)
        return real_io_open(path, *args, **kwargs)

    def _guarded_os_open(path: Any, *args: Any, **kwargs: Any) -> Any:
        _guard_path(path)
        return real_os_open(path, *args, **kwargs)

    guard_patchers = [
        mock.patch.object(os, "stat", side_effect=_guarded_stat),
        mock.patch.object(os, "lstat", side_effect=_guarded_lstat),
        mock.patch.object(os, "open", side_effect=_guarded_os_open),
        mock.patch("builtins.open", side_effect=_guarded_open),
        mock.patch.object(io, "open", side_effect=_guarded_io_open),
    ]
    for patcher in guard_patchers:
        patcher.start()

    def check(name: str, fn) -> None:
        try:
            ok = bool(fn())
        except Exception as exc:  # noqa: BLE001
            print("    error in {}: {}: {}".format(name, type(exc).__name__, exc))
            ok = False
        tests.append((name, ok))

    pack = load_pack()

    with _new_temp_dir(prefix="agent-bench-selftest-") as root_td:
        budget_root = os.path.join(root_td, "budget")
        with mock.patch.dict(os.environ, {"AGY_BUDGET_DIR": budget_root}):
            # 1. Pack schema validation (positive + structural mutations).
            check("pack schema validates shipped pack", lambda: validate_pack(pack) is True)
            check("pack version is 2026.12-v1 and five L0-L4 probes in order", lambda: (
                pack["pack_version"] == "2026.12-v1"
                and [p["id"] for p in sorted(pack["probes"], key=lambda x: TIERS.index(x["tier"]))]
                == ["L0-lookup", "L1-format", "L2-bugfix", "L3-invariant", "L4-audit"]
                and [p["tier"] for p in sorted(pack["probes"], key=lambda x: TIERS.index(x["tier"]))]
                == list(TIERS)
            ))
            check("probe modes and graders match contract", lambda: all(
                (p["mode"], p["grader"]) == expected for p, expected in zip(
                    sorted(pack["probes"], key=lambda x: TIERS.index(x["tier"])),
                    [("read-only", "json_facts"), ("write", "python_tests"), ("write", "python_tests"),
                     ("write", "python_tests"), ("read-only", "audit_json")],
                )
            ))

            mutations = []
            m = copy.deepcopy(pack)
            m["pack_version"] = ""
            mutations.append(("empty pack_version rejected", m))
            m = copy.deepcopy(pack)
            m["probes"] = m["probes"][:4]
            mutations.append(("missing L4 probe rejected", m))
            m = copy.deepcopy(pack)
            m["probes"][0]["tier"] = "L9"
            mutations.append(("unknown tier L9 rejected", m))
            m = copy.deepcopy(pack)
            m["probes"][1]["mode"] = "admin"
            mutations.append(("invalid mode rejected", m))
            m = copy.deepcopy(pack)
            m["probes"][2]["grader"] = "shell_exec"
            mutations.append(("unknown grader rejected", m))
            m = copy.deepcopy(pack)
            m["probes"][1]["files"]["../escape.py"] = "x = 1\n"
            mutations.append(("parent-traversal fixture path rejected", m))
            m = copy.deepcopy(pack)
            m["probes"][1]["files"]["C:/escape.py"] = "x = 1\n"
            mutations.append(("Windows drive-colon fixture path rejected", m))
            m = copy.deepcopy(pack)
            m["probes"][1]["grader_spec"]["test_code"] = "assert (\n"
            mutations.append(("syntactically broken hidden tests rejected", m))
            m = copy.deepcopy(pack)
            m["living_benchmarks"] = {}
            mutations.append(("missing living benchmark references rejected", m))

            for name, bad_pack in mutations:
                def _reject(bp=bad_pack) -> bool:
                    try:
                        validate_pack(bp)
                    except (ValueError, SyntaxError):
                        return True
                    return False
                check("pack validation: " + name, _reject)

            # 2. Deterministic graders: golden, naive, buggy, empty, malformed for ALL 5 probes.
            for probe in pack["probes"]:
                pid = probe["id"]

                def _run_case(variant: str, pr=probe) -> Dict[str, Any]:
                    with _new_temp_dir(prefix="selftest-grade-") as td:
                        wdir = os.path.join(td, "work")
                        _write_workspace_files(wdir, pr["files"])
                        stdout = ""
                        if pr["grader"] == "python_tests":
                            overlay = {}
                            if variant == "golden":
                                overlay = pr["reference_files"]
                            elif variant == "naive":
                                overlay = _selftest_naive_overlay(pr)
                            elif variant == "empty":
                                overlay = {pr["grader_spec"]["module_file"]: ""}
                            elif variant == "malformed":
                                overlay = {pr["grader_spec"]["module_file"]: "def broken(:\n"}
                            _write_workspace_files(wdir, overlay)
                        else:
                            if variant == "golden":
                                stdout = pr["reference_output"]
                            else:
                                stdout = _selftest_readonly_variant(pr, variant)
                        result = grade_probe(pr, wdir, stdout)
                        if variant == "golden" and pr["grader"] == "python_tests" and os.path.isdir(os.path.join(wdir, "__pycache__")):
                            result["passed"] = False
                            result["detail"] = "unexpected_pycache_in_workspace"
                        return result

                for variant in ("golden", "naive", "buggy", "empty", "malformed"):
                    def _verify(var=variant, run=_run_case) -> bool:
                        r = run(var)
                        if var == "golden":
                            return r["passed"] is True and r["score"] == 1.0
                        return r["passed"] is False and r["score"] < 1.0
                    check("grader {} {} ({})".format(pid, variant, probe["grader"]), _verify)

            # Extra mathematical and harness-isolation properties.
            def _l0_partial_f1() -> bool:
                p = next(x for x in pack["probes"] if x["id"] == "L0-lookup")
                wrong = dict(p["grader_spec"]["expected"], founded_year=1994)  # class-B year distractor
                with _new_temp_dir(prefix="selftest-f1-") as td:
                    r = grade_probe(p, td, json.dumps(wrong))
                # 6 atomic facts, 1 wrong scalar -> precision=recall=5/6 -> F1 = 5/6.
                return not r["passed"] and abs(r["score"] - (5.0 / 6.0)) < 1e-5 and 0.0 < r["score"] < 1.0
            check("L0 precision/recall F1 partial score matches exact formula (5/6)", _l0_partial_f1)

            def _l4_fp_math() -> bool:
                p = next(x for x in pack["probes"] if x["id"] == "L4-audit")
                base = json.loads(p["reference_output"])
                base["findings"].append({"id": "style_nit", "line": 3})
                with _new_temp_dir(prefix="selftest-audit-") as td:
                    r1 = grade_probe(p, td, json.dumps(base))
                    r2 = grade_probe(p, td, p["reference_output"])
                    r3 = grade_probe(p, td, '{"findings": []}')
                    r4 = grade_probe(p, td, json.dumps({"findings": [{"id": "toctou_stale_check", "line": "x"}]}))
                return (r1["score"] == 0.0 and not r1["passed"] and "unknown_finding_id" in r1["detail"]
                        and r2["score"] == 1.0 and r2["passed"]
                        and not r3["passed"] and r3["score"] == 0.0 and not r4["passed"] and r4["score"] == 0.0)
            check("L4 unknown IDs and line/schema strictness fail closed", _l4_fp_math)

            def _l4_exploit_rejections() -> bool:
                p = next(x for x in pack["probes"] if x["id"] == "L4-audit")
                golden = json.loads(p["reference_output"])["findings"]
                cases = [
                    {"findings": [{"id": "toctou_stale_check"}, {"id": "silent_partial_write"}]},
                    {"findings": [golden[0], golden[0]]},
                    {"findings": [dict(golden[0], confidence="high"), golden[1]]},
                    {"findings": [dict(golden[0], line=29), golden[1]]},
                    {"findings": [dict(golden[0], line=True), golden[1]]},
                    {"findings": [{"id": " TOCTOU_STALE_CHECK ", "line": golden[0]["line"]}, golden[1]]},
                    {"findings": [golden[0], {"id": "SILENT_PARTIAL_WRITE", "line": golden[1]["line"]}]},
                ]
                with _new_temp_dir(prefix="selftest-audit-strict-") as td:
                    results = [grade_probe(p, td, json.dumps(case)) for case in cases]
                return all(not r["passed"] and r["score"] == 0.0 for r in results)
            check("L4 rejects missing line, duplicate IDs, extra keys, and invalid lines", _l4_exploit_rejections)

            def _l0_duplicate_leads_rejected() -> bool:
                p = next(x for x in pack["probes"] if x["id"] == "L0-lookup")
                duplicate = dict(p["grader_spec"]["expected"], shift_leads=["Mira Voss", "Mira Voss", "Tomas Iken"])
                with _new_temp_dir(prefix="selftest-l0-dup-") as td:
                    result = grade_probe(p, td, json.dumps(duplicate))
                return not result["passed"] and result["score"] == 0.0 and "duplicate_list_item" in result["detail"]
            check("L0 rejects duplicate leads before set-based F1 conversion", _l0_duplicate_leads_rejected)

            def _python_completion_sentinel() -> bool:
                p = next(x for x in pack["probes"] if x["id"] == "L1-format")
                cheat = "import sys\nsys.exit(0)\n" + p["reference_files"]["config_tools.py"]
                with _new_temp_dir(prefix="selftest-sentinel-") as td:
                    _write_workspace_files(td, p["files"])
                    _write_workspace_files(td, {"config_tools.py": cheat})
                    result = grade_probe(p, td)
                return not result["passed"] and result["score"] == 0.0
            check("python_tests rejects sys.exit(0) during candidate import", _python_completion_sentinel)

            def _signature_parameter_kinds() -> bool:
                p = next(x for x in pack["probes"] if x["id"] == "L2-bugfix")
                positional_only = p["reference_files"]["intervals.py"].replace(
                    "def merge_windows(intervals):", "def merge_windows(intervals, /):",
                )
                with _new_temp_dir(prefix="selftest-signature-") as td:
                    _write_workspace_files(td, p["files"])
                    _write_workspace_files(td, {"intervals.py": positional_only})
                    result = grade_probe(p, td)
                return not result["passed"] and "signature_changed" in result["detail"]
            check("python_tests compares positional-only versus ordinary parameter kinds", _signature_parameter_kinds)

            def _strengthened_fixture_assertions() -> bool:
                probes = {p["id"]: p for p in pack["probes"]}
                p1 = probes["L1-format"]
                lower_strings = p1["reference_files"]["config_tools.py"].replace(
                    '        parts.append("{}={}".format(key, value))',
                    '        value = value.lower() if isinstance(value, str) else value\n'
                    '        parts.append("{}={}".format(key, value))',
                )
                p2 = probes["L2-bugfix"]
                aliased = p2["reference_files"]["intervals.py"].replace(
                    "    for start, end in items[1:]:", "    for pair in items[1:]:\n        start, end = pair",
                ).replace(
                    "            merged.append([start, end])",
                    "            merged.append(next(original for original in intervals if list(original) == [start, end]))",
                )
                p3 = probes["L3-invariant"]
                empty_cheat = p3["reference_files"]["idempotency_store.py"].replace(
                    '            return ("replay", rec["result"])',
                    '            return ("replay", None if rec["result"] == "" else rec["result"])',
                )
                false_cheat = p3["reference_files"]["idempotency_store.py"].replace(
                    '            return ("replay", rec["result"])',
                    '            return ("replay", 0 if rec["result"] is False else rec["result"])',
                )
                pending_cheat = p3["reference_files"]["idempotency_store.py"].replace(
                    '        return ("in_flight", rec["seq"])',
                    '        records[key] = dict(rec)\n        return ("in_flight", rec["seq"])',
                )
                variants = [
                    (p1, "config_tools.py", lower_strings),
                    (p2, "intervals.py", aliased),
                    (p3, "idempotency_store.py", empty_cheat),
                    (p3, "idempotency_store.py", false_cheat),
                    (p3, "idempotency_store.py", pending_cheat),
                ]
                results = []
                for probe, filename, source in variants:
                    with _new_temp_dir(prefix="selftest-strengthened-") as td:
                        _write_workspace_files(td, probe["files"])
                        _write_workspace_files(td, {filename: source})
                        results.append(grade_probe(probe, td))
                return all(not r["passed"] and r["score"] == 0.0 for r in results)
            check("L1 mixed-case, L2 aliasing, and L3 replay/pending/False exploits fail", _strengthened_fixture_assertions)

            def _l3_naive_overwrite() -> bool:
                p = next(x for x in pack["probes"] if x["id"] == "L3-invariant")
                naive = p["reference_files"]["idempotency_store.py"].replace('rec["status"] != "pending" or ', "")
                with _new_temp_dir(prefix="selftest-l3-") as td:
                    _write_workspace_files(td, p["files"])
                    _write_workspace_files(td, {"idempotency_store.py": naive})
                    r = grade_probe(p, td)
                return not r["passed"]
            check("L3 naive overwrite of completed result fails first-write-wins invariant", _l3_naive_overwrite)

            def _grader_timeout_kills_loop() -> bool:
                p = copy.deepcopy(next(x for x in pack["probes"] if x["id"] == "L1-format"))
                p["grader_spec"]["grader_timeout_s"] = 1.0
                code = p["reference_files"]["config_tools.py"].replace(
                    "    parts = []", "    while True:\n        pass\n    parts = []", 1,
                )
                with _new_temp_dir(prefix="selftest-hang-") as td:
                    _write_workspace_files(td, p["files"])
                    _write_workspace_files(td, {"config_tools.py": code})
                    t0 = time.monotonic()
                    r = grade_probe(p, td)
                    elapsed = time.monotonic() - t0
                return (not r["passed"]) and r["score"] == 0.0 and "timeout" in r["detail"] and elapsed < 10.0
            check("python_tests grader kills runaway infinite loop within timeout", _grader_timeout_kills_loop)

            class _FakeBoundedProcess:
                def __init__(self, behavior: str):
                    self.pid = 424242
                    self.behavior = behavior
                    self.returncode = None
                    self.stdout = io.StringIO()
                    self.stderr = io.StringIO()
                    self.calls = 0
                    self.killed = False

                def communicate(self, timeout=None):  # noqa: ANN001
                    self.calls += 1
                    if self.calls == 1:
                        if self.behavior == "interrupt":
                            raise KeyboardInterrupt()
                        raise subprocess.TimeoutExpired(["fake"], timeout)
                    if self.behavior == "timeout" and self.calls == 2:
                        raise subprocess.TimeoutExpired(["fake"], timeout)
                    self.returncode = -15 if not self.killed else -9
                    return ("", "")

                def poll(self):  # noqa: ANN201
                    return self.returncode

                def kill(self):  # noqa: ANN201
                    self.killed = True
                    self.returncode = -9

                def wait(self, timeout=None):  # noqa: ANN001
                    if self.returncode is None:
                        self.returncode = -15
                    return self.returncode

            def _bounded_term_then_kill() -> bool:
                fake = _FakeBoundedProcess("timeout")
                signals = []
                with mock.patch.object(mod.subprocess, "Popen", return_value=fake), \
                        mock.patch.object(mod.fleet_compat, "assign_process_to_job", return_value=None), \
                        mock.patch.object(mod.fleet_compat, "kill_process_group",
                                          side_effect=lambda pid, force=False: signals.append(force)):
                    result = _exec_bounded(["fake"], ".", {}, 0.1)
                return result["timed_out"] and signals[:2] == [False, True] and fake.returncode is not None
            check("bounded watchdog escalates SIGTERM then SIGKILL and reaps child", _bounded_term_then_kill)

            def _bounded_interrupt_cleanup() -> bool:
                fake = _FakeBoundedProcess("interrupt")
                signals = []
                interrupted = False
                with mock.patch.object(mod.subprocess, "Popen", return_value=fake), \
                        mock.patch.object(mod.fleet_compat, "assign_process_to_job", return_value=None), \
                        mock.patch.object(mod.fleet_compat, "kill_process_group",
                                          side_effect=lambda pid, force=False: signals.append(force)):
                    try:
                        _exec_bounded(["fake"], ".", {}, 1.0)
                    except KeyboardInterrupt:
                        interrupted = True
                return interrupted and signals[:2] == [False, True] and fake.returncode is not None
            check("KeyboardInterrupt during communicate terminates and reaps process tree", _bounded_interrupt_cleanup)

            def _bounded_cancel_cleanup() -> bool:
                event = threading.Event()
                fake = _FakeBoundedProcess('cancel')
                communicate = fake.communicate
                slices = []

                def cancel_during_wait(timeout=None):
                    slices.append(timeout)
                    if not event.is_set():
                        event.set()
                    return communicate(timeout=timeout)

                fake.communicate = cancel_during_wait
                signals = []
                job = mock.Mock()
                with mock.patch.object(mod.subprocess, 'Popen', return_value=fake), \
                        mock.patch.object(mod.fleet_compat, 'assign_process_to_job', return_value=job), \
                        mock.patch.object(mod.fleet_compat, 'kill_process_group',
                                          side_effect=lambda pid, force=False: signals.append((pid, force))), \
                        mock.patch.object(mod.fleet_compat, 'terminate_job') as close_job:
                    result = _run_delegate(['fake'], '.', {}, 60, cancel_event=event)
                return (result['cancelled'] and not result['timed_out']
                        and signals == [(fake.pid, False), (fake.pid, True)]
                        and fake.returncode is not None and fake.stdout.closed and fake.stderr.closed
                        and 0 < slices[0] <= 0.25 and job.terminate.call_count == 2
                        and close_job.call_args.args == (job,))
            check('cancel_event interrupts delegate wait, terminates group/job and reaps child', _bounded_cancel_cleanup)

            def _bounded_already_cancelled() -> bool:
                event = threading.Event()
                event.set()
                with mock.patch.object(mod.subprocess, 'Popen') as popen:
                    result = _exec_bounded(['fake'], '.', {}, 60, cancel_event=event)
                return result['cancelled'] and not result['timed_out'] and not popen.called
            check('already-cancelled bounded execution launches no child', _bounded_already_cancelled)

            def _bounded_cancellable_timeout() -> bool:
                fake = _FakeBoundedProcess('timeout')
                signals = []
                with mock.patch.object(mod.subprocess, 'Popen', return_value=fake), \
                        mock.patch.object(mod.time, 'monotonic', side_effect=[0, 0, 0, 1, 1]), \
                        mock.patch.object(mod.fleet_compat, 'assign_process_to_job', return_value=None), \
                        mock.patch.object(mod.fleet_compat, 'kill_process_group',
                                          side_effect=lambda pid, force=False: signals.append(force)):
                    result = _exec_bounded(['fake'], '.', {}, 0.1, cancel_event=threading.Event())
                return (result['timed_out'] and not result['cancelled']
                        and signals == [False, True] and fake.returncode is not None)
            check('cancellable bounded execution still enforces its wall deadline', _bounded_cancellable_timeout)

            def _real_bounded_cancellation() -> bool:
                event = threading.Event()
                ready = os.path.join(root_td, 'cancel-child-ready')

                def cancel_when_ready():
                    for _ in range(500):
                        if os.path.isfile(ready):
                            event.set()
                            return
                        if event.wait(0.01):
                            return

                watcher = threading.Thread(target=cancel_when_ready, daemon=True)
                watcher.start()
                try:
                    code = "import pathlib,time; pathlib.Path({!r}).write_text('ready'); time.sleep(30)".format(ready)
                    result = _exec_bounded([sys.executable, '-I', '-B', '-c', code], root_td,
                                           _minimal_test_env(), 10, cancel_event=event)
                finally:
                    event.set()
                    watcher.join(timeout=1)
                return (result['cancelled'] and not result['timed_out'] and result['returncode'] != 0
                        and result['latency_s'] < 10 and not watcher.is_alive())
            check('cancel_event stops and reaps a real isolated Python child promptly', _real_bounded_cancellation)

            def _real_cancellable_completion() -> bool:
                result = _exec_bounded([sys.executable, '-I', '-B', '-c', "print('completed')"], root_td,
                                       _minimal_test_env(), 10, cancel_event=threading.Event())
                return (result['returncode'] == 0 and result['stdout'].strip() == 'completed'
                        and not result['cancelled'] and not result['timed_out'])
            check('unset cancel_event preserves successful bounded child output', _real_cancellable_completion)

            def _symlink_refused() -> bool:
                if fleet_compat.IS_WINDOWS:
                    return True
                p = next(x for x in pack["probes"] if x["id"] == "L2-bugfix")
                with _new_temp_dir(prefix="selftest-link-") as td:
                    wdir = os.path.join(td, "work")
                    _write_workspace_files(wdir, p["files"])
                    outside = os.path.join(td, "outside.py")
                    with open(outside, "w", encoding="utf-8") as fh:
                        fh.write(p["reference_files"]["intervals.py"])
                    target = os.path.join(wdir, "intervals.py")
                    os.unlink(target)
                    os.symlink(outside, target)
                    r = grade_probe(p, wdir)
                    return not r["passed"] and r["score"] == 0.0
            check("python_tests grader refuses symlinked candidate module", _symlink_refused)

            # 3. Worker-first recommended tier calculation.
            check("boundary L0+L1 pass -> max_tier L1", lambda: compute_max_tier(
                {"L0": True, "L1": True, "L2": False, "L3": False, "L4": False}) == "L1")
            check("boundary L0 only -> max_tier L0", lambda: compute_max_tier(
                {"L0": True, "L1": False, "L2": False}) == "L0" and compute_max_tier({"L0": True}) == "L0")
            check("boundary all fail -> None", lambda: compute_max_tier(
                {t: False for t in TIERS}) is None and compute_max_tier({}) is None)
            check("boundary non-contiguous L0 fail stops boundary despite L2 pass", lambda: compute_max_tier(
                {"L0": False, "L1": True, "L2": True}) is None)
            check("boundary all L0-L4 pass -> L4", lambda: compute_max_tier({t: True for t in TIERS}) == "L4")
            check("boundary subset untested tiers skipped", lambda: compute_max_tier({"L2": True}) == "L2")

            def _roles_not_penalized_for_missing_l4() -> bool:
                roles = compute_recommended_role_tiers({"L0": True, "L1": True, "L2": True, "L3": False, "L4": False})
                return (roles["scout"] == 2 and roles["fast-task"] == 2 and roles["project-coding"] == 2
                        and roles["review"] is None and roles["advisor"] is None)
            check("recommended_role_tiers never penalize L2 worker for missing L4", _roles_not_penalized_for_missing_l4)
            check("recommended_role_tiers all fail are all None", lambda: all(
                v is None for v in compute_recommended_role_tiers({t: False for t in TIERS}).values()))

            # 4. Mocked end-to-end run() writing valid locked JSONL (no real agent CLIs).
            e2e_budget = os.path.join(root_td, "e2e-budget")
            prompts_to_probe = {p["prompt"]: p for p in pack["probes"]}
            behavior = {"mode": "mixed"}

            def fake_delegate(cmd, cwd, env, timeout_s):  # noqa: ANN001
                assert "--stateless" in cmd and "--no-fallback" in cmd and "--no-budget-refresh" in cmd
                assert ("--read-only" in cmd) or ("--write" in cmd)
                assert env.get("AGY_SYNTHETIC_RUN_KIND") == "micro_bench"
                probe = prompts_to_probe[cmd[-1]]
                role_index = cmd.index("--role") + 1
                tier_index = cmd.index("--complexity-tier") + 1
                assert cmd[role_index] == TIER_ROLE[probe["tier"]]
                assert cmd[tier_index] == probe["tier"]
                assert ("--read-only" in cmd) == (probe["mode"] == "read-only")
                assert ("--write" in cmd) == (probe["mode"] == "write")
                pid = probe["id"]
                result_path = env.get("AGY_DELEGATE_RESULT_FILE")
                if result_path:
                    with open(result_path, "w", encoding="utf-8") as fh:
                        json.dump({"model": "mock-model-7", "thinking": "medium", "exit_code": 0}, fh)
                golden = False
                if behavior["mode"] == "golden":
                    golden = True
                elif behavior["mode"] == "mixed":
                    golden = probe["tier"] in ("L0", "L1", "L2")
                elif behavior["mode"] == "subset":
                    golden = True
                if probe["grader"] == "python_tests":
                    if golden:
                        _write_workspace_files(cwd, probe["reference_files"])
                    return {"returncode": 0, "stdout": "implemented\n", "stderr": "", "timed_out": False, "latency_s": 2.5}
                out = probe["reference_output"] if golden else _selftest_readonly_variant(probe, "buggy")
                return {"returncode": 0, "stdout": out, "stderr": "", "timed_out": False, "latency_s": 2.5}

            with mock.patch.dict(os.environ, {"AGY_BUDGET_DIR": e2e_budget}), \
                    mock.patch.object(fleet_compat, "find_git_bash", return_value="bash"), \
                    mock.patch.object(fleet_compat, "resolve_windows_command", side_effect=lambda c: c), \
                    mock.patch.object(mod, "_resolve_agent_metadata", return_value={
                        "model": "mock-model-7", "thinking": "medium", "agent_id": "mock-agent",
                    }), \
                    mock.patch.object(mod, "_run_delegate", side_effect=fake_delegate) as delegate_mock:
                rec_mixed = run_benchmark("mock-agent")
                check("mocked E2E mixed worker (L0-L2 pass, L3-L4 fail) yields max_tier L2 and valid schema", lambda: (
                    validate_micro_record(rec_mixed) and rec_mixed["max_tier"] == "L2"
                    and rec_mixed["passed"] == 3 and rec_mixed["total"] == 5
                    and rec_mixed["model"] == "mock-model-7" and rec_mixed["thinking"] == "medium"
                    and rec_mixed["recommended_role_tiers"]["project-coding"] == 2
                    and rec_mixed["recommended_role_tiers"]["review"] is None
                    and rec_mixed["latency_s"]["L0"] == 2.5
                    and delegate_mock.call_count == 5
                ))

                behavior["mode"] = "golden"
                rec_all = run_benchmark("mock-agent", thinking="medium")
                check("mocked E2E all-golden yields max_tier L4, 5/5, review tier 4", lambda: (
                    validate_micro_record(rec_all) and rec_all["max_tier"] == "L4"
                    and rec_all["passed"] == 5 and rec_all["scores_by_tier"]["L4"] == 1.0
                    and rec_all["recommended_role_tiers"]["review"] == 4
                ))

                behavior["mode"] = "subset"
                rec_subset = run_benchmark("mock-agent", tiers="L0,L1")
                check("mocked E2E --tiers L0,L1 subset scores only measured tiers", lambda: (
                    rec_subset["total"] == 2 and rec_subset["passed"] == 2 and rec_subset["max_tier"] == "L1"
                    and set(rec_subset["scores_by_tier"].keys()) == {"L0", "L1"}
                ))

                behavior["mode"] = "fail"
                rec_none = run_benchmark("mock-agent")
                check("all-fail mocked run serializes enum-safe max_tier L0 with null roles", lambda: (
                    rec_none["max_tier"] == "L0" and rec_none["passed"] == 0
                    and all(v is None for v in rec_none["recommended_role_tiers"].values())
                    and validate_micro_record(rec_none)
                ))

                e2e_file = os.path.join(e2e_budget, "benchmarks.jsonl")
                with open(e2e_file, "r", encoding="utf-8") as stream:
                    lines = [line for line in stream.read().splitlines() if line.strip()]
                parsed = [json.loads(line) for line in lines]

                def _all_micro_valid() -> bool:
                    return len(parsed) == 4 and all(
                        r.get("ev") == "micro_bench" and set(r.keys()) == MICRO_KEYS and validate_micro_record(r)
                        for r in parsed
                    )
                check("mocked E2E benchmarks.jsonl has 4 valid lines matching locked schema exactly", _all_micro_valid)

                # CLI run --json via mocked delegate.
                out_buf = io.StringIO()
                with contextlib.redirect_stdout(out_buf):
                    rc = main(["run", "mock-agent", "--tiers", "L0", "--json"])
                cli_rec = json.loads(out_buf.getvalue())
                with open(e2e_file, encoding="utf-8") as stream:
                    line_count_after_cli = len([line for line in stream.read().splitlines() if line.strip()])
                check("CLI run --json emits locked micro_bench JSON and appends one record", lambda: (
                    rc == 0 and validate_micro_record(cli_rec) and cli_rec["max_tier"] == "L0" and cli_rec["total"] == 1
                    and line_count_after_cli == 5
                ))

            def _run_delegate_regression(tiers, delegate_behavior, thinking=None):  # noqa: ANN001
                with _new_temp_dir(prefix="selftest-delegate-regression-") as td:
                    budget = os.path.join(td, "budget")
                    resolve_modes = []
                    delegate_calls = []

                    def resolve_fake(agent, thinking=None, mode="write"):  # noqa: ANN001
                        resolve_modes.append(mode)
                        return {
                            "agent_id": "sol", "model": "  Canonical/Model  ",
                            "thinking": "", "mode": mode,
                        }

                    def delegate_fake(cmd, cwd, env, timeout_s):  # noqa: ANN001
                        probe = prompts_to_probe[cmd[-1]]
                        delegate_calls.append((probe, list(cmd), cwd, dict(env)))
                        return delegate_behavior(probe, cmd, cwd, env, timeout_s)

                    with mock.patch.dict(os.environ, {"AGY_BUDGET_DIR": budget}), \
                            mock.patch.object(fleet_compat, "find_git_bash", return_value="bash"), \
                            mock.patch.object(fleet_compat, "resolve_windows_command", side_effect=lambda c: c), \
                            mock.patch.object(mod, "_resolve_agent_metadata", side_effect=resolve_fake), \
                            mock.patch.object(mod, "_run_delegate", side_effect=delegate_fake):
                        result = run_benchmark("pi", tiers=tiers, thinking=thinking)
                    path = os.path.join(budget, "benchmarks.jsonl")
                    return result, os.path.exists(path), resolve_modes, delegate_calls

            def _golden_delegate(probe, cmd, cwd, env, timeout_s, exit_code=0, returncode=0, agent_id="sol"):  # noqa: ANN001
                with open(env["AGY_DELEGATE_RESULT_FILE"], "w", encoding="utf-8") as fh:
                    json.dump({"exit_code": exit_code, "agent_id": agent_id}, fh)
                if probe["grader"] == "python_tests":
                    _write_workspace_files(cwd, probe["reference_files"])
                    stdout = "implemented\n"
                else:
                    stdout = probe["reference_output"]
                return {"returncode": returncode, "stdout": stdout, "stderr": "",
                        "timed_out": False, "latency_s": 0.1}

            def _canonical_alias_and_mode_preflight() -> bool:
                result, written, modes, calls = _run_delegate_regression("L0,L1", _golden_delegate)
                expected = [("L0", "scout", "--read-only"), ("L1", "fast-task", "--write")]
                args_ok = len(calls) == 2 and all(
                    call[0]["tier"] == tier
                    and call[1][call[1].index("--role") + 1] == role
                    and call[1][call[1].index("--complexity-tier") + 1] == tier
                    and mode_flag in call[1]
                    and call[3]["AGY_SYNTHETIC_RUN_KIND"] == "micro_bench"
                    for call, (tier, role, mode_flag) in zip(calls, expected)
                )
                return (written and modes == ["read-only", "write"] and args_ok
                        and result["agent_id"] == "sol" and result["model"] == "Canonical/Model"
                        and result["thinking"] == "none" and result["passed"] == 2)
            check("alias canonicalization, mode preflight, synthetic tag, and explicit role/tier", _canonical_alias_and_mode_preflight)

            def _delegate_identity_mismatch_non_measurement() -> bool:
                result, written, _modes, calls = _run_delegate_regression(
                    "L0", lambda *args: _golden_delegate(*args, agent_id="omp-sol"),
                )
                return (calls[0][1][2] == "sol" and result["status"] == "non_measurement"
                        and result["reason"] == "delegate_identity_mismatch"
                        and result["written"] is False and not written)
            check("dynamic alias identity mismatch is non_measurement and writes no JSONL", _delegate_identity_mismatch_non_measurement)

            def _grader_oserror_non_measurement() -> bool:
                with mock.patch.object(mod, "_exec_bounded", side_effect=OSError("spawn failed")):
                    result, written, _modes, _calls = _run_delegate_regression("L1", _golden_delegate)
                return (result["status"] == "non_measurement"
                        and result["reason"] == "grader_infrastructure_failure"
                        and result["written"] is False and not written)
            check("grader launch OSError is non_measurement and writes no JSONL", _grader_oserror_non_measurement)

            def _grace_interrupt_forces_kill_and_wait() -> bool:
                signals = []
                waits = []
                class FakeProc:
                    returncode = None
                    def communicate(self, timeout=None):  # noqa: ANN001
                        if len(signals) == 1:
                            raise KeyboardInterrupt("ctrl-c during grace")
                        return ("", "")
                    def wait(self, timeout=None):  # noqa: ANN001
                        waits.append(timeout)
                        self.returncode = -9
                        return -9
                with mock.patch.object(mod, "_signal_process_tree", side_effect=lambda _p, _j, force=False: signals.append(force)):
                    raised = False
                    try:
                        _reap_after_termination(FakeProc(), None)
                    except KeyboardInterrupt:
                        raised = True
                return raised and signals == [False, True] and len(waits) == 1
            check("KeyboardInterrupt during grace still runs forced group KILL and wait", _grace_interrupt_forces_kill_and_wait)

            def _nonzero_delegate_after_valid_edit() -> bool:
                result, written, _modes, _calls = _run_delegate_regression(
                    "L1", lambda *args: _golden_delegate(*args, exit_code=0, returncode=1),
                )
                return result["status"] == "non_measurement" and result["written"] is False and not written
            check("nonzero delegate rc after valid edit is non_measurement and writes no JSONL", _nonzero_delegate_after_valid_edit)

            def _inner_timeout_after_valid_edit() -> bool:
                result, written, _modes, _calls = _run_delegate_regression(
                    "L1", lambda *args: _golden_delegate(*args, exit_code=124, returncode=124),
                )
                return (written and validate_micro_record(result) and result["passed"] == 0
                        and result["scores_by_tier"]["L1"] == 0.0 and result["max_tier"] == "L0")
            check("inner exit_code 124 after valid edit can never award a pass", _inner_timeout_after_valid_edit)

            def _quota_is_non_measurement() -> bool:
                def quota_delegate(*args):  # noqa: ANN002
                    result = _golden_delegate(*args, exit_code=69, returncode=69)
                    result["stderr"] = "quota exhausted"
                    return result
                result, written, _modes, _calls = _run_delegate_regression("L0", quota_delegate)
                return (result["status"] == "non_measurement" and result["reason"] == "quota_or_handoff"
                        and not written)
            check("quota failure is actionable non_measurement without bogus zero record", _quota_is_non_measurement)

            def _readonly_preflight_failure() -> bool:
                with _new_temp_dir(prefix="selftest-readonly-preflight-") as td:
                    budget = os.path.join(td, "budget")
                    with mock.patch.dict(os.environ, {"AGY_BUDGET_DIR": budget}), \
                            mock.patch.object(mod, "_resolve_agent_metadata",
                                              side_effect=BenchmarkError("unsupported read-only sandbox")), \
                            mock.patch.object(mod, "_run_delegate") as delegate_mock:
                        result = run_benchmark("pi", tiers="L0")
                    return (result["status"] == "non_measurement" and result["reason"] == "preflight_failed"
                            and not delegate_mock.called and not os.path.exists(os.path.join(budget, "benchmarks.jsonl")))
            check("unsupported read-only preflight fails before delegate and writes nothing", _readonly_preflight_failure)

            def _missing_binary_preflight() -> bool:
                with _new_temp_dir(prefix="selftest-missing-binary-") as td:
                    budget = os.path.join(td, "budget")
                    meta = {"agent_id": "sol", "model": "m", "thinking": "high", "mode": "read-only",
                            "command": ["agy-definitely-missing-benchmark-binary"]}
                    with mock.patch.dict(os.environ, {"AGY_BUDGET_DIR": budget}), \
                            mock.patch.object(mod, "_resolve_agent_metadata", return_value=meta), \
                            mock.patch.object(mod, "_run_delegate") as delegate_mock:
                        result = run_benchmark("sol", tiers="L0")
                    return (result["status"] == "non_measurement" and result["reason"] == "preflight_failed"
                            and not delegate_mock.called and not os.path.exists(budget))
            check("missing CLI binary is preflight non_measurement with zero JSONL writes", _missing_binary_preflight)

            def _bad_run_args_write_nothing() -> bool:
                before = len(_read_events(os.path.join(e2e_budget, "benchmarks.jsonl")))
                with contextlib.redirect_stderr(io.StringIO()):
                    rcs = [
                        main(["run", "mock-agent", "--tiers", "L9"]),
                        main(["run", "bad/agent"]),
                        main(["run", "mock-agent", "--thinking=-evil"]),
                        main(["run", "mock-agent", "--timeout", "-3"]),
                    ]
                after = len(_read_events(os.path.join(e2e_budget, "benchmarks.jsonl")))
                return rcs == [2, 2, 2, 2] and before == after
            check("CLI run rejects invalid tiers, agent ids, thinking, timeout without writes", _bad_run_args_write_nothing)

            def _cancelled_run(stage) -> bool:
                event = threading.Event()
                if stage == 'before':
                    event.set()

                def preflight(probe, agent, thinking):
                    if stage == 'preflight':
                        event.set()
                    return {}, ('mock-agent', 'mock-model', 'none')

                def delegate(cmd, cwd, env, timeout_s, *, cancel_event=None):
                    assert cancel_event is event
                    event.set()
                    return dict(returncode=-15, stdout='', stderr='', timed_out=False, cancelled=True)

                with mock.patch.object(mod, '_preflight_probe', side_effect=preflight) as preflight_mock, \
                        mock.patch.object(mod, '_run_delegate', side_effect=delegate) as delegate_mock, \
                        mock.patch.object(mod, '_read_delegate_result') as read_result, \
                        mock.patch.object(mod, 'grade_probe') as grade, \
                        mock.patch.object(mod, '_append_record') as append, \
                        mock.patch.object(mod, '_new_temp_dir', wraps=_new_temp_dir) as temp_dir, \
                        mock.patch.object(mod, 'build_delegate_command', return_value=['fake']):
                    result = run('mock-agent', tiers=['L0', 'L1'], pack=pack, cancel_event=event)
                return (result['status'] == 'non_measurement' and result['reason'] == 'cancelled'
                        and result['detail'] == 'benchmark cancelled during shutdown'
                        and result['written'] is False and 'ev' not in result
                        and not append.called and not read_result.called and not grade.called
                        and preflight_mock.call_count == (0 if stage == 'before' else (1 if stage == 'preflight' else 2))
                        and delegate_mock.call_count == (1 if stage == 'delegate' else 0)
                        and temp_dir.call_count == (1 if stage == 'delegate' else 0))
            for stage in ('before', 'preflight', 'delegate'):
                check('run cancellation at {} is non_measurement with no grades or JSONL writes'.format(stage),
                      lambda stage=stage: _cancelled_run(stage))

            # 5. --dry-run writes nothing and spawns nothing.
            dry_budget = os.path.join(root_td, "dry-budget-should-not-exist")
            with mock.patch.dict(os.environ, {"AGY_BUDGET_DIR": dry_budget}), \
                    mock.patch.object(mod, "_run_delegate") as d_mock, \
                    mock.patch.object(mod, "_resolve_agent_metadata") as r_mock:
                preview = run_benchmark("mock-agent", tiers=["L0", "L2"], dry_run=True)
                out_buf = io.StringIO()
                with contextlib.redirect_stdout(out_buf):
                    rc1 = main(["run", "mock-agent", "--dry-run", "--json"])
                out_plain = io.StringIO()
                with contextlib.redirect_stdout(out_plain):
                    rc2 = main(["run", "mock-agent", "--tiers", "L1", "--dry-run"])
                cli_preview = json.loads(out_buf.getvalue())
                check("--dry-run API and CLI write zero bytes and invoke zero processes", lambda: (
                    preview["dry_run"] is True and preview["written"] is False
                    and rc1 == 0 and rc2 == 0 and cli_preview["dry_run"] is True
                    and not os.path.exists(dry_budget)
                    and not d_mock.called and not r_mock.called
                ))

            # Threaded concurrent appends serialize cleanly under fleet_compat flock.
            conc_budget = os.path.join(root_td, "conc-budget")
            with mock.patch.dict(os.environ, {"AGY_BUDGET_DIR": conc_budget}):
                conc_file = benchmarks_path()
                errors: List[BaseException] = []

                def _worker_append(offset: int) -> None:
                    try:
                        for i in range(3):
                            idx = offset * 3 + i
                            rec = build_micro_record(
                                "conc-agent", "m", "low", pack["pack_version"],
                                {"L0": True}, {"L0": 1.0}, {"L0": 1.0}, 1, 1, ts=1000.0 + idx,
                            )
                            _append_record(rec, conc_file)
                    except BaseException as exc:  # noqa: BLE001
                        errors.append(exc)

                threads = [threading.Thread(target=_worker_append, args=(t,)) for t in range(4)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=15)
                with open(conc_file, "r", encoding="utf-8") as stream:
                    conc_lines = [json.loads(line) for line in stream if line.strip()]
                check("concurrent locked JSONL appends produce 12 complete unique records", lambda: (
                    not errors and len(threads) == 4 and all(not t.is_alive() for t in threads)
                    and len(conc_lines) == 12 and all(validate_micro_record(r) for r in conc_lines)
                    and len({r["ts"] for r in conc_lines}) == 12
                ))

            # 6. record-hint validation and status retrieval.
            hint_budget = os.path.join(root_td, "hint-budget")
            with mock.patch.dict(os.environ, {"AGY_BUDGET_DIR": hint_budget}):
                h1 = record_external_hint(
                    "agent-alpha", "Artificial Analysis Coding Agent Index v2.1",
                    coding_score=71.5, tps=150.0, ttft_s=1.25, note="harness=cli-a",
                )
                check("record_external_hint writes valid version-stamped locked record", lambda: (
                    validate_hint_record(h1) and set(h1.keys()) == HINT_KEYS
                    and "2026.12-v1" in h1["note"] and "harness=cli-a" in h1["note"]
                    and h1["prior_weight"] == 2.0 and h1["coding_score"] == 71.5
                    and len(_read_events()) == 1
                ))

                bad_calls = [
                    lambda: record_external_hint("agent-alpha", "src", coding_score=-0.1),
                    lambda: record_external_hint("agent-alpha", "src", tps=float("nan")),
                    lambda: record_external_hint("agent-alpha", "src", ttft_s=float("inf")),
                    lambda: record_external_hint("agent-alpha", "src", coding_score="71"),
                    lambda: record_external_hint("", "src"),
                    lambda: record_external_hint("-bad", "src"),
                    lambda: record_external_hint("a/b", "src"),
                    lambda: record_external_hint("a b", "src"),
                    lambda: record_external_hint("a" * 65, "src"),
                    lambda: record_external_hint("ok;id", "src"),
                    lambda: record_external_hint("ok", "   "),
                    lambda: record_external_hint("ok", "line1\nline2"),
                ]

                def _all_bad_rejected() -> bool:
                    for fn in bad_calls:
                        try:
                            fn()
                        except ValueError:
                            continue
                        return False
                    return len(_read_events()) == 1

                check("record-hint rejects negative/NaN/inf values and malformed IDs/sources", _all_bad_rejected)

                out_h = io.StringIO()
                with contextlib.redirect_stdout(out_h):
                    rc_h = main([
                        "record-hint", "agent-beta", "--source", "LiveBench 2.0",
                        "--coding-score", "80", "--tps", "200", "--json",
                    ])
                with contextlib.redirect_stderr(io.StringIO()):
                    rc_bad_cli = main(["record-hint", "bad/id", "--source", "x"])
                    try:
                        rc_nan_cli = main(["record-hint", "agent-beta", "--source", "x", "--tps", "nan"])
                    except SystemExit as exc:
                        rc_nan_cli = int(exc.code or 0)
                hb = json.loads(out_h.getvalue())
                check("record-hint CLI --json works and invalid numeric flags exit 2", lambda: (
                    rc_h == 0 and validate_hint_record(hb) and hb["agent_id"] == "agent-beta"
                    and rc_bad_cli == 2 and rc_nan_cli == 2 and len(_read_events()) == 2
                ))

                # Seed micro_bench records for status retrieval.
                _append_record(build_micro_record(
                    "agent-alpha", "m1", "low", "2026.10-old", {"L0": True, "L1": True}, {"L0": 1.0, "L1": 1.0},
                    {"L0": 1.0, "L1": 2.0}, 2, 2, ts=10.0,
                ))
                newer_micro = build_micro_record(
                    "agent-alpha", "m2", "high", pack["pack_version"],
                    {t: True for t in ("L0", "L1", "L2")}, {"L0": 1.0, "L1": 1.0, "L2": 1.0},
                    {"L0": 1.0, "L1": 1.0, "L2": 1.0}, 3, 3, ts=20.0,
                )
                _append_record(newer_micro)
                # Append an older valid record later in the file: status must order by ts,
                # not by physical JSONL position.
                _append_record(build_micro_record(
                    "agent-alpha", "stale-model", "low", "2026.09-old", {"L0": True}, {"L0": 1.0},
                    {"L0": 1.0}, 1, 1, ts=5.0,
                ))
                h2 = record_external_hint("agent-alpha", "SWE-bench Pro", coding_score=55.0, note="newer")
                status_one = collect_status("agent-alpha")
                status_missing = collect_status("nobody-here")
                check("status retrieves latest micro_bench and external_hint per agent", lambda: (
                    status_one["micro_bench"]["model"] == "m2"
                    and status_one["external_hint"]["note"] == h2["note"]
                    and status_one["external_hint"]["ts"] >= h1["ts"]
                    and status_missing["micro_bench"] is None and status_missing["external_hint"] is None
                    and h2["coding_score"] == 55.0
                ))
                all_status = collect_status()
                check("status without agent returns sorted agent map", lambda: (
                    all_status["total_agents"] == 2 and set(all_status["agents"].keys()) == {"agent-alpha", "agent-beta"}
                ))

                # Malformed and schema-incomplete lines are skipped safely on read,
                # including records with deceptively newer timestamps.
                with open(benchmarks_path(), "a", encoding="utf-8") as stream:
                    stream.write("not json at all\n{broken\n")
                    stream.write(json.dumps({"ev": "micro_bench", "agent_id": "agent-alpha", "ts": 999.0}) + "\n")
                    stream.write(json.dumps({"ev": "external_hint", "agent_id": "agent-alpha", "ts": 999.0}) + "\n")
                    stream.write(json.dumps({"ev": "micro_bench", "agent_id": "incomplete-only"}) + "\n")
                check("status tolerates malformed JSONL and skips schema-incomplete records", lambda: (
                    collect_status("agent-alpha")["micro_bench"] == newer_micro
                    and collect_status("agent-alpha")["external_hint"] == h2
                    and "incomplete-only" not in collect_status()["agents"]
                ))

                # 7. list --json and status --json plus human outputs.
                out_lj = io.StringIO()
                with contextlib.redirect_stdout(out_lj):
                    rc_lj = main(["list", "--json"])
                lj = json.loads(out_lj.getvalue())
                check("list --json exposes pack_version, L0-L4 probes, living benchmarks", lambda: (
                    rc_lj == 0 and lj["pack_version"] == "2026.12-v1" and len(lj["probes"]) == 5
                    and [p["tier"] for p in lj["probes"]] == list(TIERS)
                    and all(k in lj["living_benchmarks"] for k in LIVING_KEYS)
                ))
                out_l = io.StringIO()
                with contextlib.redirect_stdout(out_l):
                    rc_l = main(["list"])
                check("list human output mentions probes and has no duplicate version suffixes", lambda: (
                    rc_l == 0 and "L0-lookup" in out_l.getvalue() and "L4-audit" in out_l.getvalue()
                    and "CodeRouterBench" in out_l.getvalue()
                    and "LiveBench 2.0 2.0" not in out_l.getvalue()
                    and "SWE-bench Pro Pro" not in out_l.getvalue()
                    and "Terminal-Bench living" not in out_l.getvalue()
                    and "LiveBench 2.0 (" in out_l.getvalue()
                    and "SWE-bench Pro (" in out_l.getvalue()
                    and "Terminal-Bench (" in out_l.getvalue()
                ))
                out_sj = io.StringIO()
                with contextlib.redirect_stdout(out_sj):
                    rc_sj = main(["status", "agent-alpha", "--json"])
                sj = json.loads(out_sj.getvalue())
                out_sa = io.StringIO()
                with contextlib.redirect_stdout(out_sa):
                    rc_sa = main(["status", "--json"])
                sa = json.loads(out_sa.getvalue())
                out_sh = io.StringIO()
                with contextlib.redirect_stdout(out_sh):
                    rc_sh = main(["status", "agent-alpha"])
                check("status --json (single and all) and human status return valid payloads", lambda: (
                    rc_sj == 0 and sj["agent_id"] == "agent-alpha" and validate_micro_record(sj["micro_bench"])
                    and validate_hint_record(sj["external_hint"])
                    and rc_sa == 0 and sa["total_agents"] == 2
                    and rc_sh == 0 and "max_tier=" in out_sh.getvalue()
                ))

            # Cancellation during python_tests grading terminates the child promptly.
            def _cancel_during_grading() -> bool:
                ev = threading.Event()
                slow_probe = copy.deepcopy(next(x for x in pack["probes"] if x["id"] == "L1-format"))
                slow_probe["grader_spec"]["grader_timeout_s"] = 30
                slow_probe["grader_spec"]["test_code"] = "import time\ntime.sleep(30)\n"
                with _new_temp_dir(prefix="selftest-grade-cancel-") as td:
                    wdir = os.path.join(td, "work")
                    _write_workspace_files(wdir, slow_probe["files"])
                    _write_workspace_files(wdir, slow_probe["reference_files"])
                    timer = threading.Timer(0.4, ev.set)
                    timer.start()
                    t0 = time.monotonic()
                    try:
                        res_g = grade_probe(slow_probe, wdir, "", cancel_event=ev)
                    finally:
                        timer.cancel()
                    elapsed = time.monotonic() - t0
                    return (res_g.get("cancelled") is True and res_g.get("passed") is False
                            and res_g.get("detail") == "cancelled" and elapsed < 6.0)

            check("cancel_event stops python_tests grader promptly", _cancel_during_grading)

            # Empty missing budget file on status creates nothing.
            missing_budget = os.path.join(root_td, "never-created-budget")
            with mock.patch.dict(os.environ, {"AGY_BUDGET_DIR": missing_budget}):
                st_empty = collect_status()
                out_es = io.StringIO()
                with contextlib.redirect_stdout(out_es):
                    rc_es = main(["status", "--json"])
                check("status on missing budget file returns empty without creating files", lambda: (
                    st_empty["total_agents"] == 0 and rc_es == 0 and json.loads(out_es.getvalue())["total_agents"] == 0
                    and not os.path.exists(missing_budget)
                ))

    for patcher in reversed(guard_patchers):
        patcher.stop()
    check("mocked filesystem guard proves zero live ~/.cache/agent-budget access", lambda: not live_accesses)

    for name, ok in tests:
        print("[{}] {}".format("PASS" if ok else "FAIL", name))
    passed = sum(1 for _, ok in tests if ok)
    print("Summary: {}/{} passed".format(passed, len(tests)))
    return 0 if passed == len(tests) else 1


if __name__ == "__main__":
    sys.exit(main())
