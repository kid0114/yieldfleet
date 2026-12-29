#!/usr/bin/env python3
"""Opt-in frontier-v1 calibration runner (benchmark-only, zero routing weight).

Runs open-ended, execution-graded probes defined in defaults/frontier/manifest.json
inside isolated temporary workspaces containing only starter/ files. Results are
persisted strictly to frontier_benchmarks.jsonl (never benchmarks.jsonl) with
routing_weight=0.0 and no max_tier field.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPT_DIR)
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import fleet_compat  # noqa: E402

FRONTIER_PACK_VERSION = "frontier-v1"
FRONTIER_ROUTING_WEIGHT = 0.0
DEFAULT_TIMEOUT_S = 600.0
DEFAULT_GRADER_TIMEOUT_S = 45.0
MAX_RUNS_PER_AGENT = 30
MAX_CRITICAL_VIOLATIONS = 20

FRONTIER_DIR = os.path.join(REPO_ROOT, "defaults", "frontier")
MANIFEST_PATH = os.path.join(FRONTIER_DIR, "manifest.json")

_PROBE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_DIR_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
_STOP_REASONS = ("self_done", "timeout", "cancelled", "error")
_REQUIRED_GRADER_KEYS = (
    "probe_id",
    "probe_version",
    "baseline_score",
    "raw_score",
    "resolution_pct",
    "fully_resolved",
    "gates",
    "efficiency",
    "invariant_profile",
    "fixed",
    "regressed",
    "preserved",
    "critical_violations",
    "visible_tests_pass",
    "grading_elapsed_s",
    "error",
)


class FrontierError(ValueError):
    """Raised when frontier manifest, configuration, or grader output is invalid."""


def _load_bench_mod() -> Any:
    spec = importlib.util.spec_from_file_location(
        "yf_agent_benchmark_shared", os.path.join(SCRIPT_DIR, "agent-benchmark.py")
    )
    if spec is None or spec.loader is None:
        raise FrontierError("unable to load sibling scripts/agent-benchmark.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


_BENCH_MOD: Any = None


def _bench() -> Any:
    global _BENCH_MOD
    if _BENCH_MOD is None:
        _BENCH_MOD = _load_bench_mod()
    return _BENCH_MOD


def frontier_path() -> str:
    return os.path.join(_bench().budget_dir(), "frontier_benchmarks.jsonl")


def _lock_path_for(path: str) -> str:
    return os.path.join(os.path.dirname(path), ".frontier_benchmarks.lock")


def _is_finite_num(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))


def _check_utf8_clean(value: Any, path: str = "root") -> None:
    if isinstance(value, str):
        try:
            value.encode("utf-8", errors="strict")
        except UnicodeEncodeError as exc:
            raise FrontierError("invalid UTF-8 surrogate at " + path) from exc
    elif isinstance(value, dict):
        for k, v in value.items():
            if not isinstance(k, str):
                raise FrontierError("non-string key at " + path)
            _check_utf8_clean(k, path + ".<key>")
            _check_utf8_clean(v, path + "." + k)
    elif isinstance(value, list):
        for idx, item in enumerate(value):
            _check_utf8_clean(item, "{}[{}]".format(path, idx))


def _safe_relparts(rel_path: str) -> List[str]:
    if not isinstance(rel_path, str) or not rel_path or rel_path.startswith("/") or "\\" in rel_path:
        raise FrontierError("invalid relative path: {!r}".format(rel_path))
    parts = rel_path.split("/")
    if any(p in ("", ".", "..") for p in parts):
        raise FrontierError("unsafe relative path: {!r}".format(rel_path))
    return parts


def _assert_no_symlink_inside(root: str) -> None:
    if os.path.islink(root):
        raise FrontierError("refusing symlink root: " + root)
    for cur, dirs, files in os.walk(root, followlinks=False):
        for name in dirs + files:
            full = os.path.join(cur, name)
            if os.path.islink(full):
                raise FrontierError("refusing symlink inside probe path: " + full)


def _copy_tree_safe(src: str, dst: str) -> None:
    _assert_no_symlink_inside(src)
    src_real = os.path.realpath(src)
    os.makedirs(dst, exist_ok=True)
    for cur, dirs, files in os.walk(src, followlinks=False):
        dirs[:] = [d for d in sorted(dirs) if d != "__pycache__"]
        rel = os.path.relpath(cur, src)
        target_dir = dst if rel == "." else os.path.join(dst, rel)
        os.makedirs(target_dir, exist_ok=True)
        for fname in sorted(files):
            if fname.endswith((".pyc", ".pyo")):
                continue
            sp = os.path.join(cur, fname)
            if os.path.islink(sp):
                raise FrontierError("refusing symlink file: " + sp)
            if os.path.commonpath([src_real, os.path.realpath(sp)]) != src_real:
                raise FrontierError("source file escapes root: " + sp)
            dp = os.path.join(target_dir, fname)
            shutil.copy2(sp, dp)


def load_manifest(manifest_path: Optional[str] = None) -> Dict[str, Any]:
    path = manifest_path or MANIFEST_PATH
    if os.path.islink(path) or not os.path.isfile(path):
        raise FrontierError("frontier manifest missing or symlink: " + path)
    try:
        with open(path, "r", encoding="utf-8") as stream:
            data = json.load(stream)
    except (OSError, ValueError) as exc:
        raise FrontierError("failed to read frontier manifest: {}".format(exc)) from exc
    if not isinstance(data, dict):
        raise FrontierError("frontier manifest must be a JSON object")
    _check_utf8_clean(data, "manifest")
    pv = data.get("pack_version")
    if not isinstance(pv, str) or not pv.strip():
        raise FrontierError("manifest.pack_version must be a non-empty string")
    rw = data.get("routing_weight")
    if not _is_finite_num(rw) or float(rw) != 0.0:
        raise FrontierError("manifest.routing_weight must be exactly 0.0")
    probes = data.get("probes")
    if not isinstance(probes, list) or not probes:
        raise FrontierError("manifest.probes must be a non-empty list")
    seen_ids = set()
    seen_dirs = set()
    root_dir = os.path.realpath(os.path.dirname(path))
    normalized: List[Dict[str, Any]] = []
    for raw in probes:
        if not isinstance(raw, dict):
            raise FrontierError("probe entry must be an object")
        pid = raw.get("id")
        pdir = raw.get("dir")
        if not isinstance(pid, str) or not _PROBE_ID_RE.match(pid):
            raise FrontierError("invalid probe id: {!r}".format(pid))
        if pid in seen_ids:
            raise FrontierError("duplicate probe id: " + pid)
        if not isinstance(pdir, str) or not _DIR_NAME_RE.match(pdir):
            raise FrontierError("invalid probe dir for {}: {!r}".format(pid, pdir))
        if pdir in seen_dirs:
            raise FrontierError("duplicate probe dir: " + pdir)
        joined = os.path.realpath(os.path.join(root_dir, pdir))
        if os.path.commonpath([root_dir, joined]) != root_dir:
            raise FrontierError("probe dir escapes manifest directory: " + pdir)
        timeout_s = raw.get("timeout_s", DEFAULT_TIMEOUT_S)
        grader_tmo = raw.get("grader_timeout_s", DEFAULT_GRADER_TIMEOUT_S)
        if not _is_finite_num(timeout_s) or float(timeout_s) <= 0:
            raise FrontierError("invalid timeout_s for " + pid)
        if not _is_finite_num(grader_tmo) or float(grader_tmo) <= 0:
            raise FrontierError("invalid grader_timeout_s for " + pid)
        locked = raw.get("locked_files") or []
        if not isinstance(locked, list) or any(not isinstance(x, str) for x in locked):
            raise FrontierError("locked_files must be a list of relative paths for " + pid)
        for rel in locked:
            _safe_relparts(rel)
        prompt_short = raw.get("prompt_short")
        if not isinstance(prompt_short, str) or not prompt_short.strip():
            raise FrontierError("prompt_short must be a non-empty string for " + pid)
        mode = raw.get("mode", "write")
        if mode not in ("write", "read-only"):
            raise FrontierError("invalid mode for {}: {!r}".format(pid, mode))
        seen_ids.add(pid)
        seen_dirs.add(pdir)
        normalized.append({
            "id": pid,
            "dir": pdir,
            "abs_dir": os.path.join(os.path.dirname(path), pdir),
            "title": str(raw.get("title") or pid),
            "capability_axis": str(raw.get("capability_axis") or ""),
            "mode": mode,
            "timeout_s": float(timeout_s),
            "grader_timeout_s": float(grader_tmo),
            "editable_glob": str(raw.get("editable_glob") or "src/*.py"),
            "locked_files": list(locked),
            "prompt_short": prompt_short,
        })
    return {
        "pack_version": pv.strip(),
        "routing_weight": 0.0,
        "classification": str(data.get("classification") or "benchmark_only"),
        "notes": str(data.get("notes") or ""),
        "probes": normalized,
    }


def list_probes(manifest_path: Optional[str] = None) -> Dict[str, Any]:
    manifest = load_manifest(manifest_path)
    items = []
    for p in manifest["probes"]:
        pdir = p["abs_dir"]
        ready = (
            os.path.isdir(os.path.join(pdir, "starter"))
            and os.path.isdir(os.path.join(pdir, "reference"))
            and os.path.isfile(os.path.join(pdir, "grader.py"))
            and not os.path.islink(os.path.join(pdir, "grader.py"))
        )
        items.append({
            "id": p["id"],
            "dir": p["dir"],
            "title": p["title"],
            "capability_axis": p["capability_axis"],
            "mode": p["mode"],
            "timeout_s": p["timeout_s"],
            "grader_timeout_s": p["grader_timeout_s"],
            "locked_files": list(p["locked_files"]),
            "ready": bool(ready),
        })
    return {
        "pack_version": manifest["pack_version"],
        "routing_weight": 0.0,
        "classification": manifest["classification"],
        "notes": manifest["notes"],
        "path": frontier_path(),
        "probes": items,
    }


def _build_delegate_command(
    probe: Mapping[str, Any],
    agent_id: str,
    workdir: str,
    timeout_s: float,
    thinking: Optional[str],
) -> List[str]:
    bench = _bench()
    args = [
        agent_id,
        "--stateless",
        "--no-fallback",
        "--no-budget-refresh",
        "--no-workflow",
        "-C", workdir,
        "-t", str(max(1, int(math.ceil(float(timeout_s))))),
        "--hard-timeout",
        "-L", "bench-" + probe["id"],
        "--read-only" if probe["mode"] == "read-only" else "--write",
        "--role", "project-coding",
        "--complexity-tier", "L4",
    ]
    if thinking:
        args.extend(["--thinking", thinking])
    args.extend(["--", probe["prompt_short"]])
    if fleet_compat.IS_WINDOWS:
        bash_bin = fleet_compat.find_git_bash()
        if not bash_bin:
            raise FrontierError("Git Bash is required to run agent-delegate.sh on Windows")
        script_arg = Path(bench.DELEGATE_SH).as_posix()
        for idx, token in enumerate(args):
            if token == "-C" and idx + 1 < len(args):
                args[idx + 1] = Path(args[idx + 1]).as_posix()
        return fleet_compat.resolve_windows_command([bash_bin, script_arg] + args)
    bash_bin = shutil.which("bash") or "bash"
    return [bash_bin, str(bench.DELEGATE_SH)] + args


def _append_frontier_record(record: Dict[str, Any], path: Optional[str] = None) -> str:
    _check_utf8_clean(record, "record")
    if "max_tier" in record:
        raise FrontierError("frontier records must never contain max_tier")
    if record.get("routing_weight") != 0.0:
        raise FrontierError("frontier records must carry routing_weight == 0.0")
    target = path or frontier_path()
    os.makedirs(os.path.dirname(target), exist_ok=True)
    line = (json.dumps(record, ensure_ascii=True, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")
    lock_fd = fleet_compat.open_regular_nofollow(_lock_path_for(target), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fleet_compat.fcntl.flock(lock_fd, fleet_compat.LOCK_EX)
        try:
            fd = fleet_compat.open_regular_nofollow(
                target, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600
            )
            try:
                view = memoryview(line)
                while view:
                    view = view[os.write(fd, view):]
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            fleet_compat.fcntl.flock(lock_fd, fleet_compat.LOCK_UN)
    finally:
        os.close(lock_fd)
    return target


def _read_frontier_events(path: Optional[str] = None) -> List[Dict[str, Any]]:
    target = path or frontier_path()
    if os.path.islink(target) or not os.path.isfile(target):
        return []
    lock_path = _lock_path_for(target)
    lock_fd: Optional[int] = None
    try:
        if os.path.isfile(lock_path) and not os.path.islink(lock_path):
            lock_fd = fleet_compat.open_regular_nofollow(lock_path, os.O_RDONLY, 0o600)
            fleet_compat.fcntl.flock(lock_fd, fleet_compat.LOCK_SH)
        fd = fleet_compat.open_regular_nofollow(target, os.O_RDONLY, 0o600)
        try:
            with os.fdopen(fd, "r", encoding="utf-8", errors="replace") as stream:
                raw_lines = stream.readlines()
        except Exception:
            try:
                os.close(fd)
            except OSError:
                pass
            raise
    except OSError:
        return []
    finally:
        if lock_fd is not None:
            try:
                fleet_compat.fcntl.flock(lock_fd, fleet_compat.LOCK_UN)
            finally:
                os.close(lock_fd)
    events: List[Dict[str, Any]] = []
    for raw in raw_lines:
        line = raw.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except ValueError:
            continue
        if not isinstance(obj, dict) or obj.get("ev") != "frontier_bench":
            continue
        if "max_tier" in obj:
            continue
        try:
            _check_utf8_clean(obj, "event")
        except FrontierError:
            continue
        events.append(obj)
    return events


def _validate_grader_output(data: Any, expected_probe_id: str, expected_version: str) -> Dict[str, Any]:
    if not isinstance(data, dict):
        raise FrontierError("grader output must be a JSON object")
    _check_utf8_clean(data, "grader_output")
    missing = [k for k in _REQUIRED_GRADER_KEYS if k not in data]
    if missing:
        raise FrontierError("grader output missing keys: " + ",".join(missing))
    if str(data["probe_id"]) != expected_probe_id:
        raise FrontierError("grader probe_id mismatch: {!r}".format(data["probe_id"]))
    if str(data["probe_version"]) != expected_version:
        raise FrontierError("grader probe_version mismatch: {!r}".format(data["probe_version"]))
    for key in ("baseline_score", "raw_score", "resolution_pct", "grading_elapsed_s"):
        if not _is_finite_num(data[key]):
            raise FrontierError("grader field {!r} must be a finite number".format(key))
    for key in ("fully_resolved", "visible_tests_pass"):
        if not isinstance(data[key], bool):
            raise FrontierError("grader field {!r} must be boolean".format(key))
    counts: Dict[str, int] = {}
    items_out: Dict[str, List[str]] = {}
    for key in ("fixed", "regressed", "preserved"):
        val = data[key]
        if type(val) is int and val >= 0:
            counts[key] = int(val)
        elif isinstance(val, list) and all(isinstance(x, str) for x in val):
            counts[key] = len(val)
            items_out[key + "_items"] = [str(x)[:120] for x in val[:200]]
        else:
            raise FrontierError("grader field {!r} must be a non-negative int or list of strings".format(key))
    gates = data["gates"]
    if not isinstance(gates, dict) or not all(isinstance(gates.get(k), bool) for k in ("integrity", "parity", "liveness_or_efficiency")):
        raise FrontierError("grader gates must contain boolean integrity, parity, liveness_or_efficiency")
    eff = data["efficiency"]
    if not isinstance(eff, dict):
        raise FrontierError("grader efficiency must be an object")
    clean_eff: Dict[str, Any] = {}
    for k, v in eff.items():
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            if not math.isfinite(float(v)):
                raise FrontierError("non-finite efficiency metric: " + str(k))
            clean_eff[str(k)] = round(float(v), 4)
        elif v is None or isinstance(v, bool) or isinstance(v, str):
            clean_eff[str(k)] = v
    inv_raw = data["invariant_profile"]
    if not isinstance(inv_raw, dict) or not inv_raw:
        raise FrontierError("grader invariant_profile must be a non-empty object")
    clean_inv: Dict[str, Dict[str, Any]] = {}
    for fam, info in inv_raw.items():
        if not isinstance(info, dict):
            raise FrontierError("invalid invariant_profile entry for " + str(fam))
        w, sp, ps, tot = info.get("weight"), info.get("score_pct"), info.get("passed"), info.get("total")
        if not (_is_finite_num(w) and _is_finite_num(sp) and type(ps) is int and type(tot) is int and ps >= 0 and tot >= 0):
            raise FrontierError("invalid invariant_profile metrics for " + str(fam))
        clean_inv[str(fam)] = {
            "weight": float(w),
            "score_pct": round(float(sp), 2),
            "passed": ps,
            "total": tot,
        }
    crit_raw = data["critical_violations"]
    if not isinstance(crit_raw, list):
        raise FrontierError("grader critical_violations must be a list")
    crit = [str(x)[:120] for x in crit_raw[:MAX_CRITICAL_VIOLATIONS]]
    err_str = str(data["error"] or "")[:500]
    return {
        "baseline_score": round(float(data["baseline_score"]), 2),
        "raw_score": round(float(data["raw_score"]), 2),
        "resolution_pct": round(float(data["resolution_pct"]), 2),
        "fully_resolved": bool(data["fully_resolved"]),
        "gates": {
            "integrity": bool(gates["integrity"]),
            "parity": bool(gates["parity"]),
            "liveness_or_efficiency": bool(gates["liveness_or_efficiency"]),
        },
        "efficiency": clean_eff,
        "invariant_profile": clean_inv,
        "fixed": counts["fixed"],
        "regressed": counts["regressed"],
        "preserved": counts["preserved"],
        **items_out,
        "critical_violations": crit,
        "visible_tests_pass": bool(data["visible_tests_pass"]),
        "grading_elapsed_s": round(max(0.0, float(data["grading_elapsed_s"])), 3),
        "error": err_str,
    }


def _non_measurement(agent_id: str, pack_version: str, reason: str, detail: str) -> Dict[str, Any]:
    return {
        "status": "non_measurement",
        "written": False,
        "routing_weight": 0.0,
        "agent_id": agent_id,
        "pack_version": pack_version,
        "reason": reason,
        "detail": str(detail)[:500],
        "message": "Frontier probe was not measured; no JSONL record was written.",
    }


def _run_grader(
    probe: Mapping[str, Any],
    pack_version: str,
    workdir: str,
    cancel_event: Optional[threading.Event] = None,
) -> Dict[str, Any]:
    bench = _bench()
    pdir = probe["abs_dir"]
    grader_path = os.path.join(pdir, "grader.py")
    starter_dir = os.path.join(pdir, "starter")
    ref_dir = os.path.join(pdir, "reference")
    if os.path.islink(grader_path) or not os.path.isfile(grader_path):
        raise FrontierError("grader.py missing or symlink for " + probe["id"])
    if os.path.islink(starter_dir) or not os.path.isdir(starter_dir):
        raise FrontierError("starter dir missing or symlink for " + probe["id"])
    if os.path.islink(ref_dir) or not os.path.isdir(ref_dir):
        raise FrontierError("reference dir missing or symlink for " + probe["id"])
    t0 = time.monotonic()
    with bench._new_temp_dir(prefix="yf-frontier-grade-") as grade_root:
        out_json = os.path.join(grade_root, "grade.json")
        cmd = [
            sys.executable, "-I", "-B", "-X", "utf8",
            grader_path,
            "--workspace", workdir,
            "--reference", ref_dir,
            "--baseline", starter_dir,
            "--out", out_json,
            "--timeout", str(int(math.ceil(probe["grader_timeout_s"]))),
        ]
        res = bench._exec_bounded(
            cmd,
            cwd=grade_root,
            env=bench._minimal_test_env(),
            timeout_s=float(probe["grader_timeout_s"]) + 10.0,
            cancel_event=cancel_event,
        )
        if res.get("cancelled"):
            return {"cancelled": True}
        if res.get("timed_out"):
            raise FrontierError("grader timed out for " + probe["id"])
        if res.get("returncode") != 0:
            tail = ((res.get("stderr") or "") + "\n" + (res.get("stdout") or "")).strip().splitlines()
            raise FrontierError("grader failed ({}): {}".format(res.get("returncode"), tail[-1][:240] if tail else "nonzero exit"))
        if os.path.islink(out_json) or not os.path.isfile(out_json):
            raise FrontierError("grader did not write output JSON for " + probe["id"])
        with open(out_json, "r", encoding="utf-8") as stream:
            raw = json.load(stream)
    validated = _validate_grader_output(raw, probe["id"], pack_version)
    if validated["grading_elapsed_s"] <= 0.0:
        validated["grading_elapsed_s"] = round(max(0.0, time.monotonic() - t0), 3)
    return validated


def run_frontier(
    agent_id: str,
    probe_id: Optional[str] = None,
    thinking: Optional[str] = None,
    timeout: Optional[float] = None,
    dry_run: bool = False,
    cancel_event: Optional[threading.Event] = None,
    *,
    manifest_path: Optional[str] = None,
    runner: Optional[Callable[..., Dict[str, Any]]] = None,
    metadata_resolver: Optional[Callable[..., Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    bench = _bench()
    manifest = load_manifest(manifest_path)
    agent_clean = bench.validate_agent_id(agent_id)
    think_clean = bench._clean_thinking(thinking)
    timeout_override = bench._clean_timeout(timeout)

    if probe_id is None:
        chosen = list(manifest["probes"])
    else:
        pid = str(probe_id).strip()
        chosen = [p for p in manifest["probes"] if p["id"] == pid]
        if not chosen:
            valid = ", ".join(p["id"] for p in manifest["probes"])
            raise FrontierError("unknown frontier probe {!r}; expected one of: {}".format(pid, valid))

    if dry_run:
        return {
            "dry_run": True,
            "written": False,
            "routing_weight": 0.0,
            "agent_id": agent_clean,
            "thinking": think_clean or "",
            "pack_version": manifest["pack_version"],
            "would_write": frontier_path(),
            "probes": [
                {
                    "id": p["id"],
                    "title": p["title"],
                    "mode": p["mode"],
                    "timeout_s": timeout_override if timeout_override is not None else p["timeout_s"],
                    "grader_timeout_s": p["grader_timeout_s"],
                    "locked_files": list(p["locked_files"]),
                    "ready": os.path.isfile(os.path.join(p["abs_dir"], "grader.py")),
                }
                for p in chosen
            ],
        }

    # Preflight metadata once per distinct mode before consuming any quota.
    canonical_agent = agent_clean
    canonical_model = ""
    canonical_thinking = ""
    meta_adapter = ""
    for probe in chosen:
        if cancel_event is not None and cancel_event.is_set():
            return _non_measurement(canonical_agent, manifest["pack_version"], "cancelled", "cancelled before launch")
        try:
            if metadata_resolver is not None:
                meta = metadata_resolver(agent_clean, thinking=think_clean, mode=probe["mode"])
            else:
                meta = bench._resolve_agent_metadata(agent_clean, thinking=think_clean, mode=probe["mode"])
            identity = bench._normalized_resolved_identity(meta, think_clean)
            if metadata_resolver is None:
                command = meta.get("command")
                if command is not None:
                    exe = command[0] if isinstance(command, list) and command else ""
                    avail = (os.path.isfile(exe) and os.access(exe, os.X_OK)) if os.path.isabs(exe) else bool(shutil.which(exe))
                    if not avail:
                        raise FrontierError("CLI binary {!r} missing or not executable".format(exe))
        except Exception as exc:
            return _non_measurement(canonical_agent, manifest["pack_version"], "preflight_failed", str(exc))
        if not canonical_model:
            canonical_agent, canonical_model, canonical_thinking = identity
            if isinstance(meta.get("route"), str):
                meta_adapter = meta["route"].strip()
        elif identity != (canonical_agent, canonical_model, canonical_thinking):
            return _non_measurement(
                canonical_agent, manifest["pack_version"], "inconsistent_resolved_identity",
                "resolved identity changed mid-preflight",
            )

    records: List[Dict[str, Any]] = []

    def _abort(reason: str, detail: str) -> Dict[str, Any]:
        out = _non_measurement(canonical_agent, manifest["pack_version"], reason, detail)
        if records:
            out["written"] = True
            out["runs"] = records
        return out

    for probe in chosen:
        if cancel_event is not None and cancel_event.is_set():
            return _abort("cancelled", "cancelled between probes")
        pdir = probe["abs_dir"]
        starter_dir = os.path.join(pdir, "starter")
        grader_path = os.path.join(pdir, "grader.py")
        if os.path.islink(grader_path) or not os.path.isfile(grader_path):
            return _abort("grader_missing", "grader.py missing or symlink for " + probe["id"])
        if os.path.islink(starter_dir) or not os.path.isdir(starter_dir):
            return _abort("starter_missing", "starter/ missing or symlink for " + probe["id"])
        effective_tmo = float(timeout_override if timeout_override is not None else probe["timeout_s"])
        with bench._new_temp_dir(prefix="yf-frontier-probe-") as probe_root:
            workdir = os.path.join(probe_root, "work")
            try:
                _copy_tree_safe(starter_dir, workdir)
            except (FrontierError, OSError) as exc:
                return _abort("workspace_stage_failed", str(exc))
            result_file = os.path.join(probe_root, "delegate-result.json")
            env = dict(
                os.environ,
                PYTHONUTF8="1",
                PYTHONIOENCODING="utf-8",
                AGY_DELEGATE_RESULT_FILE=result_file,
                AGY_SYNTHETIC_RUN_KIND="micro_bench",
            )
            env.pop("AA_API_KEY", None)
            t_agent = time.monotonic()
            try:
                if runner is not None:
                    res = runner(probe, canonical_agent, workdir, env, effective_tmo, result_file, cancel_event)
                else:
                    cmd = _build_delegate_command(probe, canonical_agent, workdir, effective_tmo, think_clean)
                    kwargs = {"cancel_event": cancel_event} if cancel_event is not None else {}
                    res = bench._run_delegate(cmd, workdir, env, effective_tmo + 25.0, **kwargs)
            except Exception as exc:
                return _abort("delegate_infrastructure_failure", str(exc))
            agent_elapsed = res.get("latency_s")
            if not _is_finite_num(agent_elapsed) or float(agent_elapsed) < 0.0:
                agent_elapsed = time.monotonic() - t_agent
            agent_elapsed = round(max(0.0, float(agent_elapsed)), 3)

            if res.get("cancelled") or (cancel_event is not None and cancel_event.is_set()):
                out = _non_measurement(canonical_agent, manifest["pack_version"], "cancelled", "cancelled during run")
                if records:
                    out["written"] = True
                    out["runs"] = records
                return out

            try:
                rdata = bench._read_delegate_result(result_file)
            except Exception:
                rdata = None

            outer_timeout = bool(res.get("timed_out"))
            inner_timeout = bool(bench._inner_timeout(rdata))
            timed_out = outer_timeout or inner_timeout
            delegate_rc = res.get("returncode")
            inner_rc = rdata.get("exit_code") if isinstance(rdata, dict) else None
            if inner_rc is not None and type(inner_rc) is not int:
                inner_rc = None

            # Only abort ungraded when non-timeout infrastructure/quota failure occurred.
            if not timed_out and ((type(delegate_rc) is not int or delegate_rc != 0) or (inner_rc is not None and inner_rc != 0)):
                reason = bench._delegate_failure_reason(delegate_rc, inner_rc, res.get("stderr", ""))
                if reason in ("quota_or_handoff", "missing_binary", "unsupported_read_only"):
                    out = _non_measurement(
                        canonical_agent, manifest["pack_version"], reason,
                        "{}: delegate rc={!r}, inner rc={!r}".format(probe["id"], delegate_rc, inner_rc),
                    )
                    if records:
                        out["written"] = True
                        out["runs"] = records
                    return out
                stop_reason = "error"
            elif timed_out:
                stop_reason = "timeout"
            else:
                stop_reason = "self_done"

            run_id = ""
            if isinstance(rdata, dict) and isinstance(rdata.get("run_id"), str):
                run_id = rdata["run_id"].strip()
            cost_api_eq = bench._ledger_cost_for_run_ids({probe["id"]: run_id}) if run_id else None

            # Always grade the saved workspace on self_done, timeout, or non-infra error.
            try:
                graded = _run_grader(probe, manifest["pack_version"], workdir, cancel_event=cancel_event)
            except Exception as exc:
                out = _non_measurement(
                    canonical_agent, manifest["pack_version"], "grader_infrastructure_failure",
                    "{}: {}".format(probe["id"], exc),
                )
                if records:
                    out["written"] = True
                    out["runs"] = records
                return out
            if graded.get("cancelled") or (cancel_event is not None and cancel_event.is_set()):
                out = _non_measurement(canonical_agent, manifest["pack_version"], "cancelled", "cancelled during grading")
                if records:
                    out["written"] = True
                    out["runs"] = records
                return out

            record: Dict[str, Any] = {
                "ev": "frontier_bench",
                "pack_version": manifest["pack_version"],
                "probe_id": probe["id"],
                "agent_id": canonical_agent,
                "model": canonical_model,
                "model_resolved": canonical_model,
                "adapter": meta_adapter or None,
                "thinking": canonical_thinking,
                "timeout_s": effective_tmo,
                "timed_out": bool(timed_out),
                "stop_reason": stop_reason,
                "agent_elapsed_s": agent_elapsed,
                "grading_elapsed_s": graded["grading_elapsed_s"],
                "total_latency_s": round(agent_elapsed + graded["grading_elapsed_s"], 3),
                "cost_api_eq": round(float(cost_api_eq), 6) if _is_finite_num(cost_api_eq) else None,
                "run_id": run_id or None,
                "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "routing_weight": 0.0,
                **graded,
            }
            _append_frontier_record(record)
            records.append(record)

    return {
        "ok": True,
        "written": True,
        "routing_weight": 0.0,
        "pack_version": manifest["pack_version"],
        "agent_id": canonical_agent,
        "model": canonical_model,
        "thinking": canonical_thinking,
        "path": frontier_path(),
        "runs": records,
    }


def collect_frontier_status(agent: Optional[str] = None, manifest_path: Optional[str] = None) -> Dict[str, Any]:
    bench = _bench()
    target_agent = bench.validate_agent_id(agent) if agent is not None else None
    manifest_info = list_probes(manifest_path)
    events = _read_frontier_events()
    by_agent: Dict[str, List[Dict[str, Any]]] = {}
    for ev in events:
        aid = ev.get("agent_id")
        if not isinstance(aid, str) or not aid:
            continue
        if target_agent is not None and aid != target_agent:
            continue
        by_agent.setdefault(aid, []).append(ev)
    latest_by_agent: Dict[str, Dict[str, Any]] = {}
    runs_by_agent: Dict[str, List[Dict[str, Any]]] = {}
    for aid, rows in sorted(by_agent.items()):
        newest_first = list(reversed(rows))[:MAX_RUNS_PER_AGENT]
        runs_by_agent[aid] = newest_first
        latest_by_agent[aid] = newest_first[0]
    return {
        "pack_version": manifest_info["pack_version"],
        "routing_weight": 0.0,
        "path": frontier_path(),
        "probes": manifest_info["probes"],
        "latest_by_agent": latest_by_agent,
        "runs_by_agent": runs_by_agent,
    }


def format_frontier_brief(rec: Mapping[str, Any]) -> str:
    cost = rec.get("cost_api_eq")
    cost_txt = "cost=unknown" if cost is None else "cost=${:.3f}".format(float(cost))
    gates = rec.get("gates") or {}
    gtxt = "I={} P={} E={}".format(
        "ok" if gates.get("integrity") else "FAIL",
        "ok" if gates.get("parity") else "FAIL",
        "ok" if gates.get("liveness_or_efficiency") else "FAIL",
    )
    return (
        "  {} [{}] thinking={} raw={:.1f} base={:.1f} res={:.1f}% fixed={} reg={} "
        "gates=[{}] stop={}{} t={:.1f}s {}".format(
            rec.get("probe_id"),
            "PASS" if rec.get("fully_resolved") else "PARTIAL",
            rec.get("thinking"),
            float(rec.get("raw_score", 0.0)),
            float(rec.get("baseline_score", 0.0)),
            float(rec.get("resolution_pct", 0.0)),
            rec.get("fixed", 0),
            rec.get("regressed", 0),
            gtxt,
            rec.get("stop_reason"),
            "(timeout)" if rec.get("timed_out") else "",
            float(rec.get("total_latency_s", 0.0)),
            cost_txt,
        )
    )


def _write_dummy_probe(root: str, pid: str = "Lx-dummy") -> str:
    pdir = os.path.join(root, "dummy")
    os.makedirs(os.path.join(pdir, "starter", "src"), exist_ok=True)
    os.makedirs(os.path.join(pdir, "reference", "src"), exist_ok=True)
    with open(os.path.join(pdir, "starter", "src", "mod.py"), "w", encoding="utf-8") as f:
        f.write("VAL = 1\n")
    with open(os.path.join(pdir, "reference", "src", "mod.py"), "w", encoding="utf-8") as f:
        f.write("VAL = 2\n")
    grader = """
import argparse, json, os, sys
p = argparse.ArgumentParser()
p.add_argument("--workspace", required=True)
p.add_argument("--reference", required=True)
p.add_argument("--baseline", required=True)
p.add_argument("--out", required=True)
p.add_argument("--timeout", default="45")
args = p.parse_args()
txt = open(os.path.join(args.workspace, "src", "mod.py"), encoding="utf-8").read()
ok = "VAL = 2" in txt
partial = "VAL = 3" in txt
raw = 100.0 if ok else (60.0 if partial else 20.0)
base = 20.0
out = {
    "probe_id": "Lx-dummy",
    "probe_version": "frontier-v1",
    "baseline_score": base,
    "raw_score": raw,
    "resolution_pct": round(100.0 * (raw - base) / (100.0 - base), 2),
    "fully_resolved": ok,
    "gates": {"integrity": True, "parity": True, "liveness_or_efficiency": True},
    "efficiency": {"ratio": 1.0},
    "invariant_profile": {"core": {"weight": 100, "score_pct": raw, "passed": 1 if ok else 0, "total": 1}},
    "fixed": 1 if ok else 0,
    "regressed": 0,
    "preserved": 1,
    "critical_violations": [] if ok else ["mismatch"],
    "visible_tests_pass": ok or partial,
    "grading_elapsed_s": 0.01,
    "error": "",
}
with open(args.out, "w", encoding="utf-8") as f:
    json.dump(out, f)
"""
    with open(os.path.join(pdir, "grader.py"), "w", encoding="utf-8") as f:
        f.write(grader)
    manifest = {
        "pack_version": "frontier-v1",
        "routing_weight": 0.0,
        "classification": "benchmark_only",
        "probes": [{
            "id": pid,
            "dir": "dummy",
            "title": "Dummy test probe",
            "mode": "write",
            "timeout_s": 30,
            "grader_timeout_s": 10,
            "locked_files": [],
            "prompt_short": "Fix src/mod.py.",
        }],
    }
    mpath = os.path.join(root, "manifest.json")
    with open(mpath, "w", encoding="utf-8") as f:
        json.dump(manifest, f)
    return mpath


def self_test() -> int:
    passed = 0
    failed = 0

    def check(name: str, fn: Callable[[], bool]) -> None:
        nonlocal passed, failed
        try:
            ok = bool(fn())
        except Exception as exc:
            ok = False
            print("FAIL {}: {}: {}".format(name, type(exc).__name__, exc))
            failed += 1
            return
        if ok:
            passed += 1
            print("PASS " + name)
        else:
            failed += 1
            print("FAIL " + name)

    old_env = os.environ.get("AGY_BUDGET_DIR")
    with tempfile.TemporaryDirectory(prefix="yf-frontier-st-") as td:
        bdir = os.path.join(td, "budget")
        os.makedirs(bdir, exist_ok=True)
        os.environ["AGY_BUDGET_DIR"] = bdir
        try:
            mpath = _write_dummy_probe(td)
            real_manifest = load_manifest()
            check("real defaults/frontier/manifest.json loads with routing_weight 0",
                  lambda: real_manifest["routing_weight"] == 0.0 and len(real_manifest["probes"]) == 3)

            def _bad_weight() -> bool:
                bad_m = os.path.join(td, "bad_manifest.json")
                with open(bad_m, "w", encoding="utf-8") as f:
                    json.dump({"pack_version": "frontier-v1", "routing_weight": 0.5, "probes": []}, f)
                try:
                    load_manifest(bad_m)
                except FrontierError:
                    return True
                return False
            check("manifest rejects nonzero routing_weight", _bad_weight)

            def _meta(_aid: str, thinking: Optional[str] = None, mode: str = "write") -> Dict[str, Any]:
                return {"agent_id": "mock-a", "model": "mock-model", "thinking": thinking or "high", "route": "mock"}

            dry = run_frontier("mock-a", probe_id="Lx-dummy", dry_run=True, manifest_path=mpath)
            check("dry_run writes nothing and returns preview",
                  lambda: dry["dry_run"] is True and not dry["written"] and not os.path.exists(frontier_path()))

            def _runner_ok(_p, _aid, workdir, _env, _tmo, rfile, _ce):
                with open(os.path.join(workdir, "src", "mod.py"), "w", encoding="utf-8") as f:
                    f.write("VAL = 2\n")
                with open(rfile, "w", encoding="utf-8") as f:
                    json.dump({"exit_code": 0, "run_id": "r_mock_1"}, f)
                return {"returncode": 0, "timed_out": False, "latency_s": 1.25, "stdout": "", "stderr": ""}

            res_ok = run_frontier("mock-a", probe_id="Lx-dummy", thinking="high",
                                  manifest_path=mpath, runner=_runner_ok, metadata_resolver=_meta)
            check("normal run persists to frontier_benchmarks.jsonl and never benchmarks.jsonl",
                  lambda: (
                      res_ok["ok"] is True
                      and os.path.isfile(frontier_path())
                      and not os.path.exists(os.path.join(bdir, "benchmarks.jsonl"))
                      and res_ok["runs"][0]["raw_score"] == 100.0
                      and res_ok["runs"][0]["routing_weight"] == 0.0
                      and "max_tier" not in res_ok["runs"][0]
                  ))

            def _runner_tmo(_p, _aid, workdir, _env, _tmo, rfile, _ce):
                with open(os.path.join(workdir, "src", "mod.py"), "w", encoding="utf-8") as f:
                    f.write("VAL = 3\n")
                with open(rfile, "w", encoding="utf-8") as f:
                    json.dump({"exit_code": 124, "timed_out": True}, f)
                return {"returncode": 124, "timed_out": True, "latency_s": 30.0, "stdout": "", "stderr": ""}

            res_tmo = run_frontier("mock-a", probe_id="Lx-dummy", thinking="low",
                                   manifest_path=mpath, runner=_runner_tmo, metadata_resolver=_meta)
            check("timeout still grades saved workspace and records timed_out=True",
                  lambda: (
                      res_tmo["ok"] is True
                      and res_tmo["runs"][0]["timed_out"] is True
                      and res_tmo["runs"][0]["stop_reason"] == "timeout"
                      and res_tmo["runs"][0]["raw_score"] == 60.0
                      and res_tmo["runs"][0]["resolution_pct"] == 50.0
                  ))

            ce = threading.Event()
            ce.set()
            before_count = len(_read_frontier_events())
            res_cancel = run_frontier("mock-a", probe_id="Lx-dummy", cancel_event=ce,
                                      manifest_path=mpath, runner=_runner_ok, metadata_resolver=_meta)
            check("cancel_event aborts without writing",
                  lambda: res_cancel.get("reason") == "cancelled" and len(_read_frontier_events()) == before_count)

            # Corrupt JSONL line + bogus max_tier line must fail open.
            with open(frontier_path(), "a", encoding="utf-8") as f:
                f.write("{corrupt json\n")
                f.write(json.dumps({"ev": "frontier_bench", "agent_id": "mock-a", "max_tier": "L4"}) + "\n")
                f.write(json.dumps({"ev": "micro_bench", "agent_id": "mock-a"}) + "\n")
            st = collect_frontier_status(agent="mock-a", manifest_path=mpath)
            check("collect_frontier_status ignores corrupt, unknown ev, and max_tier rows",
                  lambda: (
                      st["routing_weight"] == 0.0
                      and len(st["runs_by_agent"]["mock-a"]) == 2
                      and st["latest_by_agent"]["mock-a"]["stop_reason"] == "timeout"
                  ))

            # Missing grader returns non_measurement without polluting JSONL.
            os.remove(os.path.join(td, "dummy", "grader.py"))
            res_nogr = run_frontier("mock-a", probe_id="Lx-dummy",
                                    manifest_path=mpath, runner=_runner_ok, metadata_resolver=_meta)
            check("missing grader returns non_measurement cleanly",
                  lambda: res_nogr.get("status") == "non_measurement" and res_nogr.get("reason") == "grader_missing")
        finally:
            if old_env is None:
                os.environ.pop("AGY_BUDGET_DIR", None)
            else:
                os.environ["AGY_BUDGET_DIR"] = old_env

    print("frontier self-test: {}/{} passed".format(passed, passed + failed))
    return 0 if failed == 0 else 1


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="fleet_frontier", description="Opt-in frontier-v1 calibration runner.")
    parser.add_argument("--self-test", action="store_true")
    sub = parser.add_subparsers(dest="command")

    p_list = sub.add_parser("list")
    p_list.add_argument("--json", action="store_true")

    p_status = sub.add_parser("status")
    p_status.add_argument("agent", nargs="?", default=None)
    p_status.add_argument("--json", action="store_true")

    p_run = sub.add_parser("run")
    p_run.add_argument("agent")
    p_run.add_argument("--probe", default=None)
    p_run.add_argument("--thinking", default=None)
    p_run.add_argument("--timeout", type=float, default=None)
    p_run.add_argument("--dry-run", action="store_true")
    p_run.add_argument("--json", action="store_true")

    args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    if args.self_test:
        return self_test()
    if not args.command:
        parser.print_help()
        return 0
    try:
        if args.command == "list":
            data = list_probes()
            if args.json:
                print(json.dumps(data, ensure_ascii=True, indent=2, sort_keys=True))
            else:
                print("pack_version: {} (routing_weight=0.0, benchmark-only)".format(data["pack_version"]))
                for p in data["probes"]:
                    print("  {} [{}] timeout={}s - {}".format(
                        p["id"], "ready" if p["ready"] else "missing", int(p["timeout_s"]), p["title"]))
            return 0
        if args.command == "status":
            data = collect_frontier_status(agent=args.agent)
            if args.json:
                print(json.dumps(data, ensure_ascii=True, indent=2, sort_keys=True))
            else:
                if not data["runs_by_agent"]:
                    print("No frontier records found in " + data["path"])
                for aid, rows in sorted(data["runs_by_agent"].items()):
                    print("agent: " + aid)
                    for row in rows[:10]:
                        print(format_frontier_brief(row))
            return 0
        if args.command == "run":
            res = run_frontier(
                args.agent,
                probe_id=args.probe,
                thinking=args.thinking,
                timeout=args.timeout,
                dry_run=args.dry_run,
            )
            if args.json:
                print(json.dumps(res, ensure_ascii=True, indent=2, sort_keys=True))
                return 1 if res.get("status") == "non_measurement" else 0
            elif res.get("dry_run"):
                print("[dry-run] agent={} pack={} (nothing executed or written)".format(
                    res["agent_id"], res["pack_version"]))
                for p in res["probes"]:
                    print("  would run {} timeout={}s ready={}".format(p["id"], int(p["timeout_s"]), p["ready"]))
            elif res.get("status") == "non_measurement":
                sys.stderr.write("frontier: non_measurement ({}): {}\n".format(res["reason"], res["detail"]))
                return 1
            else:
                for row in res.get("runs") or []:
                    print(format_frontier_brief(row))
                print("  saved to " + res["path"])
            return 0
    except (FrontierError, ValueError) as exc:
        sys.stderr.write("frontier: {}\n".format(exc))
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
