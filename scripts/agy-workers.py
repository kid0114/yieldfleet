#!/usr/bin/env python3
"""Zero-token live progress card dashboard for delegated agy workers.

Reads atomic worker snapshots from ~/.cache/agy-workers/*.json and the
append-only event stream from /tmp/agy-live-workers.log written by
agent-stream.py.

Usage:
  agy-workers.py                  Print rounded-box worker cards
  agy-workers.py --watch [SEC]    Live 1s refreshing terminal card dashboard
  agy-workers.py --tail           Stream /tmp/agy-live-workers.log live
  agy-workers.py --markdown       Render clean Markdown cards (used by /fleet workers)
  agy-workers.py --json           Emit structured JSON (for WebUI / scripts)
  agy-workers.py --self-test      Run built-in unit tests
"""

import argparse
import json
import math
import fleet_compat
import os
import shutil
import sys
import tempfile
import time
from typing import Any, Dict, List, Optional, Tuple

DEFAULT_STATUS_DIR = os.path.expanduser(os.environ.get('AGENT_DELEGATE_STATUS_DIR') or '~/.cache/agy-workers')
DEFAULT_LIVE_LOG = os.path.expanduser(os.environ.get('AGENT_DELEGATE_LIVE_LOG') or (
    os.path.join(tempfile.gettempdir(), 'agy-live-workers.log') if os.name == 'nt' else '/tmp/agy-live-workers.log'))


def _pid_alive(pid: Any) -> bool:
    try:
        return fleet_compat.pid_alive(pid)
    except OverflowError:
        return False


def fmt_dur(sec: float) -> str:
    s = max(0, int(sec))
    m, rem = divmod(s, 60)
    if m < 60:
        return f"{m}:{rem:02d}"
    h, m = divmod(m, 60)
    return f"{h}h{m:02d}m"


def _short_model(model: str) -> str:
    if not model:
        return "?"
    return model.split("/", 1)[1] if "/" in model else model


def _short_ws(ws: str) -> str:
    if not ws:
        return "-"
    ws = ws.rstrip("/\\")
    home = os.path.expanduser("~").rstrip("/\\")
    cmp_ws, cmp_home = (ws.lower(), home.lower()) if os.name == "nt" else (ws, home)
    if cmp_ws == cmp_home:
        return "~"
    if cmp_ws.startswith(cmp_home + "/") or cmp_ws.startswith(cmp_home + "\\"):
        ws = "~/" + ws[len(home) + 1 :].replace("\\", "/")
    elif os.name == "nt":
        ws = ws.replace("\\", "/")
    parts = ws.split("/")
    if len(parts) <= 2:
        return ws
    return "/".join(parts[-2:])


def _clip(text: str, width: int) -> str:
    s = " ".join(str(text or "").split())
    if width <= 3 or len(s) <= width:
        return s[:max(0, width)]
    return s[: width - 1] + "…"


def _nonneg_float(value: Any, default: Optional[float] = None) -> Optional[float]:
    """Finite, non-negative number (bool/NaN/inf/str rejected) or `default`."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return default
    try:
        f = float(value)
    except (OverflowError, ValueError):
        return default
    return f if math.isfinite(f) and f >= 0 else default


def _timeout_badge(w: Dict[str, Any]) -> str:
    """Concise `[ext ×N · +Ss]` badge once a worker's timeout budget has been extended; else ''."""
    n = w.get("timeout_extensions")
    if not isinstance(n, int) or isinstance(n, bool) or n <= 0:
        return ""
    extra = _nonneg_float(w.get("extended_s"), 0.0) or 0.0
    return f"[ext ×{n} · +{int(round(extra))}s]"


def _is_native_snapshot(name: str, rec: Dict[str, Any]) -> bool:
    """Shared native-marker predicate: a snapshot is native if ANY marker matches."""
    return (
        name.startswith("native-")
        or rec.get("adapter") == "agy-native"
        or rec.get("backend") == "agy-native"
        or rec.get("kind") == "native"
        or bool(rec.get("native_kind"))
        or rec.get("telemetry_only") is True
        or str(rec.get("id") or "").startswith("native-")
        or str(rec.get("run_id") or "").startswith("native-")
    )


def load_workers(
    status_dir: str = DEFAULT_STATUS_DIR,
    *,
    now: Optional[float] = None,
    limit: int = 8,
    check_liveness: bool = True,
) -> List[Dict[str, Any]]:
    cur = time.time() if now is None else now
    out: List[Dict[str, Any]] = []
    if not os.path.isdir(status_dir):
        return out
    try:
        names = os.listdir(status_dir)
    except OSError:
        return out

    def worker_item(name, rec):
        state = str(rec.get("state") or "unknown")
        native = _is_native_snapshot(name, rec)
        if native:
            # Native Antigravity subagents have no host PID to probe: never
            # mark them stale for a missing PID and never expose a kill target.
            runner_pid: Optional[int] = None
            pid: Optional[int] = None
            killable = False
        else:
            if state == "running" and check_liveness:
                rpid = rec.get("runner_pid")
                cpid = rec.get("pid")
                if not (_pid_alive(rpid) or _pid_alive(cpid)):
                    state = "stale"
            runner_pid = rec.get("runner_pid")  # type: ignore[assignment]
            pid = rec.get("pid")  # type: ignore[assignment]
            killable = bool(
                state == "running"
                and isinstance(runner_pid, int)
                and not isinstance(runner_pid, bool)
                and runner_pid > 1
                and _pid_alive(runner_pid)
                and rec.get("kind") == "external"
                and rec.get("killable") is True
            )
        started = _nonneg_float(rec.get('started_at'), cur)
        updated = _nonneg_float(rec.get('updated_at'), started)
        if native and state == 'running' and cur - updated > 7200:
            state = 'stale'
        elapsed = max(0.0, (cur - started) if state == "running" else updated - started)
        raw_steps = rec.get("steps")
        steps = [s for s in raw_steps if isinstance(s, dict)] if isinstance(raw_steps, list) else []
        raw_tokens = rec.get("tokens")
        tokens = (
            int(raw_tokens)
            if _nonneg_float(raw_tokens) is not None
            else None
        )
        return {
            "id": str(rec.get("id") or ""),
            "run_id": str(rec.get("run_id") or ""),
            "parent_conv_id": str(rec.get("parent_conv_id") or ""),
            "workflow_id": str(rec.get("workflow_id") or ""),
            "adapter": str(rec.get("adapter") or ""),
            "kind": str(rec.get("kind") or ("native" if native else "external")),
            "native_kind": str(rec.get("native_kind") or ""),
            "telemetry_only": rec.get("telemetry_only") is True,
            "killable": killable,
            "tokens": tokens,
            "cost_api_eq": _nonneg_float(rec.get("cost_api_eq")),
            "thinking": str(rec.get("thinking") or ""),
            "runner_pid": runner_pid,
            "pid": pid,
            "backend": str(rec.get("backend") or "?"),
            "model": _short_model(str(rec.get("model") or "?")),
            "mode": str(rec.get("mode") or ""),
            "workspace": str(rec.get("workspace") or ""),
            "task": str(rec.get("task") or ""),
            "state": state,
            "started_at": started,
            "updated_at": updated,
            "elapsed_sec": elapsed,
            "age_sec": max(0.0, cur - updated),
            "step_count": int(_nonneg_float(rec.get('step_count'), float(len(steps)))),
            "steps": steps,
            "last_activity": str(rec.get("last_activity") or ""),
            "result_preview": str(rec.get("result_preview") or ""),
            "quota": str(rec.get("quota") or ""),
            "cost_usd": rec.get("cost_usd"),
            "exit_code": rec.get("exit_code"),
            # Optional dynamic-timeout telemetry (absent on legacy snapshots).
            "timeout_s": _nonneg_float(rec.get("timeout_s")),
            "base_timeout_s": _nonneg_float(rec.get("base_timeout_s")),
            "max_timeout_s": _nonneg_float(rec.get("max_timeout_s")),
            "timeout_mode": str(rec.get("timeout_mode") or ""),
            "timeout_extensions": int(_nonneg_float(rec.get("timeout_extensions"), 0.0) or 0),
            "extended_s": _nonneg_float(rec.get("extended_s"), 0.0) or 0.0,
        }

    for name in names:
        if not name.endswith('.json'):
            continue
        try:
            with open(os.path.join(status_dir, name), 'r', encoding='utf-8') as stream:
                rec = json.load(stream)
            if isinstance(rec, dict):
                out.append(worker_item(name, rec))
        except Exception:
            continue  # Parse and projection failures are isolated to this file.

    # Running first, then most recently updated
    out.sort(key=lambda r: (0 if r["state"] == "running" else 1, -r["updated_at"]))
    return out[:limit]


def read_live_tail(live_log: str = DEFAULT_LIVE_LOG, lines: int = 6) -> List[str]:
    if not os.path.isfile(live_log):
        return []
    try:
        with open(live_log, "r", encoding="utf-8", errors="replace") as f:
            all_lines = [ln.rstrip("\n") for ln in f if ln.strip()]
        return all_lines[-lines:]
    except OSError:
        return []


def _state_badge(state: str) -> Tuple[str, str]:
    return {
        "running": ("◐ running", "36"),   # cyan
        "done": ("✓ done", "32"),         # green
        "error": ("✗ error", "31"),       # red
        "timeout": ("⏱ timeout", "33"),   # yellow
        "killed": ("⊘ killed", "33"),     # yellow
        "stale": ("⚠ stale", "33"),       # yellow
    }.get(state, (state, "37"))


def _color(text: str, code: str, use_color: bool) -> str:
    if not use_color or not code:
        return text
    return f"\033[{code}m{text}\033[0m"


def _native_badge(w: Dict[str, Any]) -> str:
    if _is_native_snapshot("", w):
        return "[Swarm]" if w.get("native_kind") == "swarm" else "[Native]"
    return ""


def _meta_parts(w: Dict[str, Any]) -> str:
    parts = [fmt_dur(w["elapsed_sec"])]
    badge = _native_badge(w)
    if badge:
        parts.append(badge)
    if isinstance(w.get("tokens"), int):
        parts.append(f"{w['tokens']} tokens")
    if isinstance(w.get("cost_api_eq"), (int, float)):
        parts.append(f"${w['cost_api_eq']:.4f}")
    if w["quota"]:
        parts.append(w["quota"])
    if isinstance(w["cost_usd"], (int, float)):
        parts.append(f"${w['cost_usd']:.3f}")
    if w["exit_code"] not in (None, 0):
        parts.append(f"exit {w['exit_code']}")
    badge = _timeout_badge(w)
    if badge:
        parts.append(badge)
    return " · ".join(parts)


def render_card_plain(w: Dict[str, Any], width: int = 76, use_color: bool = False) -> str:
    inner = max(48, width - 4)
    badge, bcode = _state_badge(w["state"])
    left_hdr = f" {w['backend']} · {w['model']} "
    right_hdr = f" {badge} · {_meta_parts(w)} "
    dash_count = max(2, width - 2 - len(left_hdr) - len(right_hdr))
    top_plain = f"╭{left_hdr}{'─' * dash_count}{right_hdr}╮"
    if use_color:
        top = (
            _color("╭", "90", True)
            + _color(left_hdr, "1", True)
            + _color("─" * dash_count, "90", True)
            + _color(right_hdr, bcode, True)
            + _color("╮", "90", True)
        )
    else:
        top = top_plain

    def row(label: str, body: str, lcode: str = "90", body_code: str = "") -> str:
        prefix = f"{label:<6} "
        avail = max(12, inner - len(prefix))
        clipped = _clip(body, avail)
        pad = " " * max(0, inner - len(prefix) - len(clipped))
        if use_color:
            b = _color("│", "90", True)
            l = _color(prefix, lcode, True)
            t = _color(clipped, body_code, True) if body_code else clipped
            return f"{b} {l}{t}{pad} {b}"
        return f"│ {prefix}{clipped}{pad} │"

    lines = [top]
    if w["task"]:
        lines.append(row("goal", w["task"], lcode="90", body_code="1" if w["state"] == "running" else ""))
    ws_info = f"{_short_ws(w['workspace'])}"
    if w["mode"]:
        ws_info += f" · {w['mode']}"
    ws_info += f" · {w['step_count']} step" + ("" if w["step_count"] == 1 else "s")
    if w["step_count"] > 4:
        ws_info += f" (last 4 shown)"
    lines.append(row("scope", ws_info))

    recent_steps = w["steps"][-4:]
    if recent_steps:
        for st in recent_steps:
            st_state = str(st.get("state") or "done")
            s_icon = "▸" if st_state == "running" else ("✗" if st_state == "error" else "✓")
            s_code = "36" if st_state == "running" else ("31" if st_state == "error" else "32")
            at = fmt_dur(_nonneg_float(st.get('at'), 0.0))
            tool = str(st.get("tool") or "step")
            target = str(st.get("target") or "")
            dur_ms = st.get("dur_ms")
            dur_s = f" ({dur_ms / 1000.0:.1f}s)" if isinstance(dur_ms, (int, float)) and dur_ms >= 1000 else ""
            body = f"+{at}  {tool:<6} {target}{dur_s}".rstrip()
            lines.append(row(f"  {s_icon}", body, lcode=s_code))
    elif w["last_activity"] and w["last_activity"] != "done":
        lines.append(row("  ▸", w["last_activity"], lcode="36"))

    if w["result_preview"]:
        res_code = "31" if w["state"] in ("error", "timeout", "killed") else ""
        lines.append(row("result", w["result_preview"], lcode="90", body_code=res_code))

    bot = f"╰{'─' * (width - 2)}╯"
    lines.append(_color(bot, "90", True) if use_color else bot)
    return "\n".join(lines)


def render_plain(
    status_dir: str = DEFAULT_STATUS_DIR,
    live_log: str = DEFAULT_LIVE_LOG,
    *,
    now: Optional[float] = None,
    limit: int = 6,
    check_liveness: bool = True,
    use_color: bool = False,
    width: Optional[int] = None,
) -> str:
    workers = load_workers(status_dir, now=now, limit=limit, check_liveness=check_liveness)
    running = sum(1 for w in workers if w["state"] == "running")
    term_w = width or min(92, max(64, shutil.get_terminal_size((80, 24)).columns - 2))
    hdr = f"agy-workers · {running} running · {len(workers)} recent  [{time.strftime('%H:%M:%S')}]"
    out = [_color(hdr, "1", use_color)]
    if not workers:
        out.append("  (no active or recent workers — run `aw pi:luna \"check\" -- \"...\"` to start one)")
    else:
        for w in workers:
            out.append(render_card_plain(w, width=term_w, use_color=use_color))
    return "\n".join(out)


def render_markdown(
    status_dir: str = DEFAULT_STATUS_DIR,
    live_log: str = DEFAULT_LIVE_LOG,
    *,
    now: Optional[float] = None,
    limit: int = 6,
    check_liveness: bool = True,
) -> str:
    workers = load_workers(status_dir, now=now, limit=limit, check_liveness=check_liveness)
    running = [w for w in workers if w["state"] == "running"]
    lines = [f"### Delegated Workers — {len(running)} running · {len(workers)} recent (0-token)"]
    if not workers:
        lines.append("No active or recent delegated workers yet.")
        return "\n".join(lines)

    lines.append("```text")
    for idx, w in enumerate(workers):
        if idx > 0:
            lines.append("")
        lines.append(render_card_plain(w, width=74, use_color=False))
    lines.append("```")
    lines.append("_Tip: use `/fleet workers` to refresh these cards at 0 tokens; `agy-workers.py --watch` provides a live terminal view._")
    return "\n".join(lines)


def run_tail(live_log: str) -> int:
    print(f"Tailing {live_log} (Ctrl+C to stop)...")
    pos = 0
    if os.path.isfile(live_log):
        for ln in read_live_tail(live_log, lines=12):
            print(ln)
        pos = os.path.getsize(live_log)
    try:
        while True:
            if os.path.isfile(live_log):
                sz = os.path.getsize(live_log)
                if sz < pos:
                    pos = 0
                if sz > pos:
                    with open(live_log, "r", encoding="utf-8", errors="replace") as f:
                        f.seek(pos)
                        chunk = f.read()
                        pos = f.tell()
                    if chunk:
                        sys.stdout.write(chunk)
                        sys.stdout.flush()
            time.sleep(0.3)
    except KeyboardInterrupt:
        return 0


def run_self_tests() -> int:
    tests: List[Tuple[str, bool]] = []
    with tempfile.TemporaryDirectory() as td:
        st_dir = os.path.join(td, "workers")
        os.makedirs(st_dir)
        live_p = os.path.join(td, "live.log")
        now = 200000.0
        json.dump({
            "runner_pid": os.getpid(),
            "pid": os.getpid(),
            "backend": "claude",
            "model": "claude-opus-5-5",
            "workspace": os.path.join(td, "projects", "demo"),
            "mode": "write",
            "task": "Fix mobile log collapse bug",
            "state": "running",
            "started_at": now - 42,
            "updated_at": now - 2,
            "step_count": 2,
            "steps": [
                {"n": 1, "tool": "Read", "target": "colab-web.py:10720-10750", "at": 3.0, "state": "done", "dur_ms": 12},
                {"n": 2, "tool": "Edit", "target": "colab-web.py", "at": 18.0, "state": "running", "dur_ms": None},
            ],
            "last_activity": "Edit colab-web.py",
            "result_preview": "",
            "quota": "",
            "cost_usd": None,
            "exit_code": None,
        }, open(os.path.join(st_dir, f"{os.getpid()}.json"), "w"))
        json.dump({
            "runner_pid": 999999,
            "pid": 999999,
            "backend": "muse",
            "model": "muse-spark-1.3",
            "workspace": "/tmp",
            "mode": "read-only",
            "task": "Verify unit tests",
            "state": "done",
            "started_at": now - 120,
            "updated_at": now - 100,
            "step_count": 1,
            "steps": [{"n": 1, "tool": "Run", "target": "pytest -q", "at": 4.0, "state": "done", "dur_ms": 2300}],
            "last_activity": "done",
            "result_preview": "All 14 tests passed",
            "quota": "5h=21% wk=13%",
            "cost_usd": None,
            "exit_code": 0,
        }, open(os.path.join(st_dir, "999999.json"), "w"))
        json.dump({
            "runner_pid": 999998,
            "pid": 999998,
            "backend": "pi",
            "model": "openai-codex/gpt-6.1-sol",
            "workspace": "/tmp",
            "mode": "read-only",
            "task": "Dead process check",
            "state": "running",
            "started_at": now - 300,
            "updated_at": now - 290,
            "step_count": 1,
            "steps": [],
            "last_activity": "Read x.py",
            "result_preview": "",
            "quota": "",
            "cost_usd": None,
            "exit_code": None,
        }, open(os.path.join(st_dir, "999998.json"), "w"))

        ws = load_workers(st_dir, now=now)
        tests.append(("running worker sorted first", len(ws) == 3 and ws[0]["backend"] == "claude" and ws[0]["state"] == "running"))
        stale_w = [w for w in ws if w["backend"] == "pi"][0]
        tests.append(("dead running PID marked stale and model prefix stripped", stale_w["state"] == "stale" and stale_w["model"] == "gpt-6.1-sol"))
        md = render_markdown(st_dir, live_p, now=now)
        tests.append((
            "markdown card renders goal, step timeline, quota, and result preview",
            "Fix mobile log collapse bug" in md and "colab-web.py:10720-10750" in md and "5h=21% wk=13%" in md and "All 14 tests passed" in md,
        ))
        pl = render_plain(st_dir, live_p, now=now, use_color=False, width=76)
        tests.append(("plain card box renders cleanly without long home paths", "╭ claude · claude-opus-5-5" in pl and td not in pl))
        tests.append(("legacy snapshots default timeout telemetry to zero extensions and no badge",
                      all(w["timeout_extensions"] == 0 and w["extended_s"] == 0.0 and w["timeout_s"] is None
                          and w["timeout_mode"] == "" for w in ws)
                      and "[ext" not in pl))

        ext_dir = os.path.join(td, "ext-workers")
        os.makedirs(ext_dir)
        json.dump({
            "runner_pid": os.getpid(), "pid": os.getpid(), "backend": "pi", "model": "openai-codex/gpt-6.1-sol",
            "workspace": "/tmp", "mode": "write", "task": "Long refactor", "state": "running",
            "started_at": now - 500, "updated_at": now - 1, "step_count": 0, "steps": [],
            "last_activity": "Edit x.py", "result_preview": "", "quota": "", "cost_usd": None, "exit_code": None,
            "timeout_s": 500, "base_timeout_s": 300, "max_timeout_s": 600, "timeout_mode": "dynamic",
            "timeout_extensions": 2, "extended_s": 200.0,
        }, open(os.path.join(ext_dir, "ext.json"), "w"))
        json.dump({
            "runner_pid": 999997, "pid": 999997, "backend": "pi", "model": "gpt-6-astra",
            "workspace": "/tmp", "mode": "read-only", "task": "Garbage telemetry", "state": "done",
            "started_at": now - 90, "updated_at": now - 60, "step_count": 0, "steps": [],
            "timeout_s": "soon", "base_timeout_s": float("nan"), "max_timeout_s": -5, "timeout_mode": None,
            "timeout_extensions": True, "extended_s": "n/a",
        }, open(os.path.join(ext_dir, "bad.json"), "w"))
        ext_ws = {w["task"]: w for w in load_workers(ext_dir, now=now)}
        ext_w, bad_w = ext_ws["Long refactor"], ext_ws["Garbage telemetry"]
        ext_pl = render_plain(ext_dir, live_p, now=now, use_color=False, width=76)
        tests.append(("worker projection carries dynamic-timeout fields",
                      ext_w["timeout_s"] == 500 and ext_w["base_timeout_s"] == 300 and ext_w["max_timeout_s"] == 600
                      and ext_w["timeout_mode"] == "dynamic" and ext_w["timeout_extensions"] == 2 and ext_w["extended_s"] == 200.0))
        tests.append(("extended worker renders the [ext ×N · +Ss] badge in the card header",
                      "[ext ×2 · +200s]" in ext_pl and "[ext" not in _meta_parts(bad_w)))
        tests.append(("malformed timeout telemetry is ignored (bool/str/NaN/negative -> defaults)",
                      bad_w["timeout_s"] is None and bad_w["base_timeout_s"] is None and bad_w["max_timeout_s"] is None
                      and bad_w["timeout_mode"] == "" and bad_w["timeout_extensions"] == 0 and bad_w["extended_s"] == 0.0))

        native_dir = os.path.join(td, "native-workers")
        os.makedirs(native_dir)
        json.dump({
            "id": "native-child-1", "run_id": "native-child-1", "adapter": "agy-native",
            "backend": "agy-native", "kind": "native", "native_kind": "swarm",
            "killable": True, "runner_pid": 999996, "pid": 999996,
            "model": "gemini-4-carbon", "thinking": "high",
            "workspace": "/tmp", "mode": "", "task": "Native swarm child",
            "state": "running", "started_at": now - 30, "updated_at": now - 1,
            "step_count": 1, "steps": [], "last_activity": "starting",
            "result_preview": "", "quota": "", "cost_usd": None, "exit_code": None,
            "tokens": 1234, "cost_api_eq": 0.0123,
            "parent_conv_id": "conv-parent-123", "workflow_id": "wf_parent_123",
        }, open(os.path.join(native_dir, "native-child-1.json"), "w"))
        json.dump({
            "id": "native-child-2", "run_id": "native-child-2", "adapter": "agy-native",
            "backend": "agy-native", "kind": "native", "native_kind": "subagent",
            "killable": False, "runner_pid": None, "pid": None,
            "model": "gemini-4-carbon", "workspace": "/tmp", "mode": "",
            "task": "Native subagent child", "state": "running",
            "started_at": now - 20, "updated_at": now - 1,
            "step_count": 0, "steps": [], "last_activity": "starting",
            "result_preview": "", "quota": "", "cost_usd": None, "exit_code": None,
            "tokens": 55, "cost_api_eq": None,
        }, open(os.path.join(native_dir, "424242.json"), "w"))
        native_ws = {w["task"]: w for w in load_workers(native_dir, now=now)}
        swarm_w = native_ws["Native swarm child"]
        sub_w = native_ws["Native subagent child"]
        tests.append(("native snapshot with null/forged PIDs stays running and is never killable",
                      swarm_w["state"] == "running" and sub_w["state"] == "running"
                      and swarm_w["killable"] is False and sub_w["killable"] is False
                      and swarm_w["runner_pid"] is None and swarm_w["pid"] is None
                      and sub_w["runner_pid"] is None and sub_w["pid"] is None))
        tests.append(("native snapshot preserves id, run_id, adapter, kind, native_kind, tokens, cost and model",
                      swarm_w["id"] == "native-child-1" and swarm_w["run_id"] == "native-child-1"
                      and swarm_w["adapter"] == "agy-native" and swarm_w["kind"] == "native"
                      and swarm_w["native_kind"] == "swarm" and swarm_w["tokens"] == 1234
                      and swarm_w["cost_api_eq"] == 0.0123 and swarm_w["model"] == "gemini-4-carbon"
                      and swarm_w["thinking"] == "high"))
        aged_native = load_workers(native_dir, now=now + 7201)
        tests.append(('native running snapshots age to stale after two hours without a PID check',
                      all(w['state'] == 'stale' for w in aged_native)))
        malformed_dir = os.path.join(td, 'malformed')
        os.makedirs(malformed_dir)
        with open(os.path.join(malformed_dir, 'broken.json'), 'w') as stream:
            stream.write('{broken')
        with open(os.path.join(malformed_dir, 'numeric.json'), 'w') as stream:
            json.dump({'state': 'running', 'runner_pid': 10 ** 100, 'started_at': [],
                       'updated_at': 'oops', 'tokens': float('inf'), 'step_count': {},
                       'steps': [{'at': [], 'tool': 'Read'}]}, stream)
        malformed_workers = load_workers(malformed_dir, now=now)
        malformed_card = render_card_plain(malformed_workers[0], 100, use_color=False)
        tests.append(('malformed worker files and numeric snapshot fields stay isolated and render safely',
                      len(malformed_workers) == 1 and malformed_workers[0]['tokens'] is None
                      and malformed_workers[0]['step_count'] == 1 and bool(malformed_card)))
        native_md = render_markdown(native_dir, live_p, now=now)
        tests.append(("worker snapshots round-trip parent_conv_id and workflow_id and default legacy records",
                      swarm_w["parent_conv_id"] == "conv-parent-123"
                      and swarm_w["workflow_id"] == "wf_parent_123"
                      and all(w["parent_conv_id"] == "" and w["workflow_id"] == ""
                              for w in load_workers(st_dir, now=now))
                      and sub_w["parent_conv_id"] == "" and sub_w["workflow_id"] == ""))
        tests.append(("native workers render [Swarm]/[Native] badges with tokens and API-eq cost",
                      "[Swarm]" in native_md and "[Native]" in native_md
                      and "1234 tokens" in native_md and "$0.0123" in native_md))
        tests.append(("shared native predicate matches every native marker and rejects external",
                      all(_is_native_snapshot(n, r) for n, r in (
                          ("native-x.json", {}), ("123.json", {"adapter": "agy-native"}),
                          ("123.json", {"backend": "agy-native"}), ("123.json", {"kind": "native"}),
                          ("123.json", {"native_kind": "subagent"}), ("123.json", {"telemetry_only": True}),
                          ("123.json", {"id": "native-x"}), ("123.json", {"run_id": "native-x"})))
                      and not _is_native_snapshot("123.json", {"kind": "external", "killable": True,
                                                               "adapter": "pi", "backend": "pi"})))

    failed = [name for name, ok in tests if not ok]
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    print(f"Summary: {len(tests) - len(failed)}/{len(tests)} passed")
    return 1 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Zero-token live progress card viewer for agy workers.")
    parser.add_argument("--status-dir", default=DEFAULT_STATUS_DIR, help="Worker status JSON directory")
    parser.add_argument("--live-log", default=DEFAULT_LIVE_LOG, help="Live worker event log")
    parser.add_argument("--watch", nargs="?", const=1.0, type=float, default=None, help="Refresh dashboard every N sec")
    parser.add_argument("--tail", action="store_true", help="Tail the live progress log")
    parser.add_argument("--markdown", action="store_true", help="Output Markdown cards")
    parser.add_argument("--json", action="store_true", help="Output structured JSON")
    parser.add_argument("--no-color", action="store_true", help="Disable ANSI colors")
    parser.add_argument("--limit", type=int, default=6, help="Max workers to display")
    parser.add_argument("--self-test", action="store_true", help="Run built-in unit tests")
    args = parser.parse_args()

    if args.self_test:
        return run_self_tests()
    if args.tail:
        return run_tail(args.live_log)
    if args.json:
        print(json.dumps({
            "workers": load_workers(args.status_dir, limit=args.limit),
            "recent_events": read_live_tail(args.live_log, lines=12),
        }, indent=2, ensure_ascii=False))
        return 0
    if args.markdown:
        print(render_markdown(args.status_dir, args.live_log, limit=args.limit))
        return 0

    use_color = (not args.no_color) and (not os.environ.get("NO_COLOR")) and sys.stdout.isatty()
    if args.watch is not None:
        interval = max(0.3, args.watch)
        try:
            while True:
                sys.stdout.write("\033[2J\033[H")
                sys.stdout.write(render_plain(args.status_dir, args.live_log, limit=args.limit, use_color=use_color) + "\n")
                sys.stdout.flush()
                time.sleep(interval)
        except KeyboardInterrupt:
            return 0
    print(render_plain(args.status_dir, args.live_log, limit=args.limit, use_color=use_color))
    return 0


if __name__ == "__main__":
    sys.exit(main())
