#!/usr/bin/env python3
"""Observation-only Antigravity native worker bridge.

Hooks only spool allowlisted metadata. A lazy, flock-serialized reconciler reads
transcripts and writes subscription telemetry; it never launches, controls, or
kills a worker. Ledger acknowledgement precedes terminal snapshot publication.
No hook depends on budget availability. All persistent data excludes prompts,
responses, tool arguments, and error prose.
"""

import argparse
import contextlib
import datetime
import fleet_compat
from fleet_compat import fcntl
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile
import time
import uuid


_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{4,120}$")
_TOOL = re.compile(r"^[A-Za-z_][A-Za-z0-9_.:/-]{0,119}$")
_TERMINAL = {"done", "error", "cancelled", "killed", "lost"}
_TERMINAL_RANK = {"lost": -1, "done": 0, "error": 1, "cancelled": 2, "killed": 3}
_STOP_REASONS = {"NO_TOOL_CALL", "ERROR", "USER_CANCELED", "MAX_INVOCATIONS",
                 "MAX_FORCED_INVOCATIONS", "MAX_TOKEN_BUDGET_EXCEEDED",
                 "TERMINAL_STEP_TYPE", "TERMINAL_CUSTOM_HOOK"}
_LAUNCH_TTL = 1800
_SWARM_SETTLE = 30
_TEMP = re.compile(r"^\.native-[A-Za-z0-9_-]{8,64}$")
_SPOOL = re.compile(r"^(?:(?:intent|post)-[0-9a-f]{32}|(?:stop|intent-child)-[A-Za-z0-9][A-Za-z0-9._-]{4,120})\.json$")
_MARKER = "Created the following subagent:"
_BUDGET = None


def safe_child_id(value):
    return (isinstance(value, str) and bool(_ID.fullmatch(value))
            and ".." not in value)


def _text(value, limit=120):
    """Short display metadata only, with obvious credential patterns redacted."""
    if not isinstance(value, str):
        return ""
    value = re.sub(r"[\x00-\x1f\x7f]", " ", value)
    value = re.sub(r"(?i)(?:bearer\s+\S+|(?:api[_-]?key|token|password|secret)\s*[:=]\s*\S+|sk-[A-Za-z0-9_-]{8,})",
                   "[redacted]", value)
    return " ".join(value.split())[:limit]


def _ts(value, default=0.0):
    try:
        if isinstance(value, str):
            try:
                value = float(value)
            except ValueError:
                value = datetime.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        number = float(value)
        return number if math.isfinite(number) and number >= 0 else default
    except (ValueError, TypeError, OverflowError):
        return default


def _count(value):
    if isinstance(value, bool) or value is None:
        return None
    n = _ts(value, None)
    return int(n) if n is not None else None


class _WindowsDir:
    """Validated directory identity for platforms without directory descriptors."""
    def __init__(self, path):
        self.path = os.path.abspath(path)
        self.info = os.lstat(self.path)
        if not stat.S_ISDIR(self.info.st_mode) or stat.S_ISLNK(self.info.st_mode):
            raise OSError("unsafe directory")

    def __fspath__(self):
        current = os.lstat(self.path)
        if stat.S_ISLNK(current.st_mode) or not os.path.samestat(self.info, current):
            raise OSError("directory changed")
        return self.path


def _close_dir(directory):
    if not fleet_compat.IS_WINDOWS:
        os.close(directory)


def _path_at(directory, name):
    if os.path.basename(name) != name or name in {".", ".."}:
        raise ValueError("not a leaf")
    return os.path.join(os.fspath(directory), name)


def _open_dir(path, *, dir_fd=None, create=False):
    if fleet_compat.IS_WINDOWS:
        full = _path_at(dir_fd, path) if dir_fd is not None else os.fspath(path)
        if create:
            os.makedirs(full, mode=0o700, exist_ok=True)
        return _WindowsDir(full)
    if create:
        if dir_fd is None:
            os.makedirs(path, mode=0o700, exist_ok=True)
        else:
            with contextlib.suppress(FileExistsError):
                os.mkdir(path, mode=0o700, dir_fd=dir_fd)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dir_fd)
    os.fchmod(fd, 0o700)
    return fd


def _private_dir(path):
    _close_dir(_open_dir(path, create=True))


class _At:
    """A leaf beneath a caller-owned, pinned directory descriptor."""
    def __init__(self, fd, name, display):
        if os.path.basename(name) != name or name in {".", ".."}:
            raise ValueError("not a leaf")
        self.fd, self.name, self.display = fd, name, display

    def __str__(self):
        return self.display


@contextlib.contextmanager
def _leaf(path, *, create=False):
    if isinstance(path, _At):
        yield path.fd, path.name
    else:
        path = os.fspath(path)
        fd = _open_dir(os.path.dirname(path) or ".", create=create)
        try:
            yield fd, os.path.basename(path)
        finally:
            _close_dir(fd)


def _atomic(path, value):
    with _leaf(path, create=True) as (directory, name):
        tmp = ".native-" + uuid.uuid4().hex
        if fleet_compat.IS_WINDOWS:
            fd = fleet_compat.open_in_dir_nofollow(
                os.fspath(directory), (tmp,), os.O_WRONLY | os.O_CREAT | os.O_EXCL)
        else:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                         0o600, dir_fd=directory)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(value, stream, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
                stream.flush()
                os.fsync(stream.fileno())
            if fleet_compat.IS_WINDOWS:
                os.replace(_path_at(directory, tmp), _path_at(directory, name))
            else:
                os.replace(tmp, name, src_dir_fd=directory, dst_dir_fd=directory)
                os.fsync(directory)
        finally:
            with contextlib.suppress(FileNotFoundError):
                if fleet_compat.IS_WINDOWS:
                    os.unlink(_path_at(directory, tmp))
                else:
                    os.unlink(tmp, dir_fd=directory)


def _load(path, default=None):
    try:
        with _leaf(path) as (directory, name):
            fd = (fleet_compat.open_in_dir_nofollow(os.fspath(directory), (name,), nonblock=True)
                  if fleet_compat.IS_WINDOWS else
                  os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory))
            with os.fdopen(fd, "rb") as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    return default
                value = json.load(stream)
        return value if isinstance(value, dict) else default
    except (OSError, ValueError, TypeError):
        return default


def _unlink(path):
    with _leaf(path) as (directory, name):
        if not _SPOOL.fullmatch(name):
            raise ValueError("unrecognized spool filename")
        with contextlib.suppress(FileNotFoundError):
            # Never follow or delete a symlink/special file, even with a known name.
            info = (os.lstat(_path_at(directory, name)) if fleet_compat.IS_WINDOWS else
                    os.stat(name, dir_fd=directory, follow_symlinks=False))
            if stat.S_ISREG(info.st_mode):
                if fleet_compat.IS_WINDOWS:
                    os.unlink(_path_at(directory, name))
                else:
                    os.unlink(name, dir_fd=directory)


class _NativeIO:
    def __init__(self, bridge, root, active, state):
        self.bridge, self.root, self.active, self.state = bridge, root, active, state

    def path(self, area, name):
        return _At(getattr(self, area), name, os.path.join(getattr(self.bridge, area), name))


def _reap_temps(directory, now):
    for name in os.listdir(directory):
        if not _TEMP.fullmatch(name):
            continue
        try:
            info = (os.lstat(_path_at(directory, name)) if fleet_compat.IS_WINDOWS else
                    os.stat(name, dir_fd=directory, follow_symlinks=False))
            if stat.S_ISREG(info.st_mode) and now - info.st_mtime > 300:
                if fleet_compat.IS_WINDOWS:
                    os.unlink(_path_at(directory, name))
                else:
                    os.unlink(name, dir_fd=directory)
        except FileNotFoundError:
            pass


def _transcript(brain_root, child_id):
    """Open beneath a pinned directory chain, refusing symlinks and special files."""
    if not safe_child_id(child_id):
        raise ValueError("invalid conversation id")
    if fleet_compat.IS_WINDOWS:
        leaf = fleet_compat.open_in_dir_nofollow(
            brain_root, (child_id, ".system_generated", "logs", "transcript.jsonl"), nonblock=True)
        try:
            if not stat.S_ISREG(os.fstat(leaf).st_mode):
                raise ValueError("non-regular transcript")
            return os.fdopen(leaf, "rb")
        except BaseException:
            os.close(leaf)
            raise
    flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(brain_root, flags)
    try:
        for component in (child_id, ".system_generated", "logs"):
            nxt = os.open(component, flags, dir_fd=fd)
            os.close(fd)
            fd = nxt
        leaf = os.open("transcript.jsonl", os.O_RDONLY | os.O_NONBLOCK
                       | getattr(os, "O_NOFOLLOW", 0), dir_fd=fd)
        try:
            if not stat.S_ISREG(os.fstat(leaf).st_mode):
                raise ValueError("non-regular transcript")
            return os.fdopen(leaf, "rb")
        except BaseException:
            os.close(leaf)
            raise
    finally:
        os.close(fd)


def _read_incremental(brain_root, child_id, old):
    """Return rows, cursor, reset, and an explicit transcript coverage status."""
    try:
        return _read_transcript(brain_root, child_id, old)
    except FileNotFoundError:
        return [], dict(old or {}), False, "unavailable"
    except (OSError, ValueError):
        return [], dict(old or {}), False, "error"


def _read_transcript(brain_root, child_id, old):
    """Return complete JSON rows with offsets and a restart-safe binary cursor.

    A short boundary digest also detects truncate-and-regrow between polls, even
    when the inode and final size did not change. No incomplete line is consumed.
    """
    cursor = dict(old or {})
    rows = []
    with _transcript(brain_root, child_id) as stream:
        info = os.fstat(stream.fileno())
        offset = int(cursor.get("offset", 0))
        reset = (cursor.get("inode") != [info.st_dev, info.st_ino]
                 or info.st_size < offset)
        if not reset and offset:
            stream.seek(max(0, offset - 256))
            reset = hashlib.sha256(stream.read(min(offset, 256))).hexdigest() != cursor.get("anchor")
        if reset:
            offset = 0
            cursor = {"corrupt": False}
        stream.seek(offset)
        status = "complete"
        while True:
            start = stream.tell()
            raw = stream.readline()
            if not raw or not raw.endswith(b"\n"):
                if raw:
                    status = "incomplete_tail"
                stream.seek(start)
                break
            offset = stream.tell()
            try:
                row = json.loads(raw)
                if not isinstance(row, dict):
                    raise ValueError("not an object")
                rows.append((start, row))
            except (ValueError, UnicodeError):
                cursor["corrupt"] = True
        stream.seek(max(0, offset - 256))
        cursor.update(offset=offset, inode=[info.st_dev, info.st_ino],
                      anchor=hashlib.sha256(stream.read(min(offset, 256))).hexdigest())
        after = os.fstat(stream.fileno())
        if (info.st_size, info.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            status = "incomplete_tail"
        if cursor.get("corrupt"):
            status = "error"
    return rows, cursor, reset, status


def _tool_names(calls):
    names = []
    if not isinstance(calls, list):
        return names
    for call in calls:
        if isinstance(call, dict):
            function = call.get("function")
            name = call.get("name") or call.get("toolName") or (function.get("name") if isinstance(function, dict) else None)
        else:
            name = call
        if isinstance(name, str) and _TOOL.fullmatch(name):
            names.append(name)
    return names[-8:]


def model_attribution(model):
    model = _text(model)
    match = re.search(r"-(low|medium|high|xhigh|max)$", model, re.I)
    thinking = match.group(1).lower() if match else ""
    bare = model[:match.start()] if match else model
    low = bare.lower()
    family, pool = "unknown", "agy"
    if "gemini" in low:
        family = next((name for name in ("neon", "hydrogen", "carbon") if name in low), "gemini")
    elif "claude" in low:
        family = next((name for name in ("opus", "sonnet", "haiku") if name in low), "unknown")
        if family != "unknown":
            pool = "agy-3p"
    return {"model": bare, "thinking": thinking, "agent_id": "agy-native-" + family, "pool": pool}


def native_role(role, type_name=""):
    from fleet_metrics import normalize_role
    raw = str(role or "").strip().lower()
    typ = str(type_name or "").strip().lower()
    for candidate in (raw, typ):
        if candidate in {"research", "scout", "review", "audit", "advisor", "fast-task", "project-coding", "write", "brainstorm"}:
            return normalize_role(candidate)[0]
    if re.search(r"\b(coding|coder|code|implement|implementation|executor)\b", raw):
        return normalize_role("project-coding")[0]
    if typ in {"coding", "executor"}:
        return normalize_role("project-coding")[0]
    return ""


def _budget_module():
    global _BUDGET
    if _BUDGET is None:
        spec = importlib.util.spec_from_file_location("fleet_native_budget", Path(__file__).with_name("agent-budget.py"))
        module = importlib.util.module_from_spec(spec)
        # Imported budget code must never leak into a hook protocol stream.
        with open(os.devnull, "w") as null, contextlib.redirect_stdout(null), contextlib.redirect_stderr(null):
            spec.loader.exec_module(module)
        _BUDGET = module
    return _BUDGET


def _parts(payload):
    if not isinstance(payload, dict):
        return {}, {}, "", ""
    tool = payload.get("toolCall") or {}
    if not isinstance(tool, dict):
        tool = {}
    args = tool.get("args") or {}
    if isinstance(args, str):
        try:
            args = json.loads(args)
        except ValueError:
            args = {}
    if not isinstance(args, dict):
        args = {}
    parent = payload.get("parent_conv_id") or payload.get("conversationId") or payload.get("conversation_id") or payload.get("session_id") or ""
    call_id = (tool.get("id") or tool.get("toolCallId") or tool.get("tool_call_id")
               or payload.get("tool_call_id") or payload.get("toolCallId") or "")
    return tool, args, str(parent), str(call_id)


def launch_key(parent_conv_id, tool_call_id):
    return hashlib.sha256((parent_conv_id + "\0" + tool_call_id).encode()).hexdigest()[:32]


def _child_ids(value, depth=0):
    """Inspect structured result fields, never arbitrary prompt/prose/arguments."""
    if depth > 8:
        return []
    result = []
    if isinstance(value, list):
        for item in value:
            result.extend(_child_ids(item, depth + 1))
    elif isinstance(value, dict):
        for key in ("child_id", "childId", "child_conv_id", "conversationId", "conversation_id", "worker_id"):
            child = value.get(key)
            if safe_child_id(child):
                result.append(child)
        for key in ("children", "subagents", "workers", "result", "output", "data", "child_ids"):
            item = value.get(key)
            if key == "child_ids" and isinstance(item, list):
                result.extend(child for child in item if safe_child_id(child))
            elif isinstance(item, (list, dict)):
                result.extend(_child_ids(item, depth + 1))
    return list(dict.fromkeys(result))


def _result_ids(content):
    if not isinstance(content, str) or _MARKER not in content:
        return []
    tail = content.split(_MARKER, 1)[1]
    result = []
    decoder = json.JSONDecoder()
    # JSON may be fenced; tolerate prose around, but only extract structured IDs.
    pos = 0
    while pos < len(tail):
        match = re.search(r"[\[{]", tail[pos:])
        if not match:
            break
        pos += match.start()
        try:
            obj, end = decoder.raw_decode(tail[pos:])
            result.extend(_child_ids(obj))
            pos += end
        except ValueError:
            pos += 1
    return list(dict.fromkeys(result))


def _correlation(row):
    tool = row.get("toolCall") or row.get("tool_call") or {}
    if not isinstance(tool, dict):
        tool = {}
    call_id = row.get("tool_call_id") or row.get("toolCallId") or tool.get("id") or tool.get("toolCallId") or ""
    step = row.get("step_index", row.get("stepIndex"))
    return str(call_id), str(step) if step is not None else ""


def _terminal(reason="", error=False):
    # Called only for trusted Stop hooks or verified delivery envelopes. Never
    # classify free-form transcript prose by substrings such as "fail".
    reason = str(reason or "").upper()
    if reason in {"USER_CANCELED", "CANCELLED", "CANCELED", "KILLED"}:
        return "cancelled"
    if error or reason == "ERROR":
        return "error"
    return "done"


def _terminal_delivery(row):
    """Recognize system-delivered headers, not quoted/progress/chat prose."""
    if row.get("type") != "SYSTEM_MESSAGE":
        return None
    content = row.get("content")
    if not isinstance(content, str):
        return None
    # Antigravity native worker delivery: header occupies the entire first line.
    # The body is deliberately ignored, including words like fail/cancel.
    match = re.match(r"\A\[Subagent (completed|cancelled|canceled|failed)\] sender=([A-Za-z0-9._-]+)(?:\n|\Z)", content)
    if not match or not safe_child_id(match[2]):
        return None
    return match[2], {"completed": "done", "cancelled": "cancelled",
                      "canceled": "cancelled", "failed": "error"}[match[1]]


def _structured_stop(row):
    if row.get("type") not in {"Stop", "STOP"}:
        return None
    reason = row.get("terminationReason") or row.get("termination_reason")
    return _terminal(reason) if reason in _STOP_REASONS else None


def _merge_terminal(child, state, ts, now):
    if state not in _TERMINAL:
        return
    if child.get("terminal_seen") is None:
        child.update(terminal_seen=now, updated_at=now)
    if _TERMINAL_RANK[state] >= _TERMINAL_RANK.get(child.get("terminal_state"), -2):
        child.update(terminal_state=state, terminal_ts=max(child["started_at"], ts or now))


class NativeBridge:
    def __init__(self, *, state_dir=None, status_dir=None, brain_root=None,
                 budget_mod=None, record_event=None, budget_dir=None,
                 drain_seconds=None, orphan_timeout=None, uncertain_after=None, clock=None):
        self.root = os.path.expanduser(state_dir or os.environ.get("AGY_NATIVE_STATE_DIR") or "~/.cache/agy-fleet/native")
        self.active = os.path.join(self.root, "active")
        self.state = os.path.join(self.root, "state")
        self.lock_path = os.path.join(self.root, "reconcile.lock")
        self.status = os.path.expanduser(status_dir or os.environ.get("AGENT_DELEGATE_STATUS_DIR") or "~/.cache/agy-workers")
        self.brain = os.path.expanduser(brain_root or os.environ.get("AGY_BRAIN_DIR") or "~/.gemini/antigravity-cli/brain")
        self.budget_mod, self.record_event, self.budget_dir = budget_mod, record_event, budget_dir
        self.clock = clock or time.time
        self.drain = _ts(os.environ.get("AGY_NATIVE_DRAIN_SECONDS", 2) if drain_seconds is None else drain_seconds, 2)
        self.orphan = _ts(os.environ.get("AGY_NATIVE_ORPHAN_TIMEOUT", 1800) if orphan_timeout is None else orphan_timeout, 1800)
        self.uncertain = _ts(os.environ.get("AGY_NATIVE_UNCERTAIN_AFTER", 600) if uncertain_after is None else uncertain_after, 600)

    @contextlib.contextmanager
    def _io(self, *, create_active=False):
        with contextlib.ExitStack() as stack:
            root = _open_dir(self.root, create=True)
            stack.callback(_close_dir, root)
            active = _open_dir("active", dir_fd=root, create=create_active)
            stack.callback(_close_dir, active)
            state = _open_dir("state", dir_fd=root, create=True)
            stack.callback(_close_dir, state)
            yield _NativeIO(self, root, active, state)

    def _enqueue(self, name, value):
        if not _SPOOL.fullmatch(name):
            raise ValueError("unrecognized spool filename")
        # An empty sentinel may be removed concurrently by the reconciler.
        for _ in range(4):
            try:
                with self._io(create_active=True) as io:
                    _atomic(io.path("active", name), value)
                return
            except FileNotFoundError:
                continue
        raise OSError("active directory race")

    def pre(self, payload):
        tool, args, parent, call_id = _parts(payload)
        name = tool.get("name")
        if name != "invoke_subagent" and not (name == "swarm" and args.get("action") == "add"):
            return
        if not safe_child_id(parent) or not call_id or len(call_id) > 256:
            return
        key = launch_key(parent, call_id)
        with self._io(create_active=True) as io:
            if (_load(io.path("active", "intent-" + key + ".json"))
                    or _load(io.path("state", "launch-" + key + ".json"))):
                return
        offset = None
        try:
            with _transcript(self.brain, parent) as stream:
                offset = os.fstat(stream.fileno()).st_size
        except (OSError, ValueError):
            pass
        _, step = _correlation(payload)
        role = _text(args.get("Role") or args.get("role") or "")
        typ = _text(args.get("TypeName") or args.get("type_name") or args.get("type") or "")
        # Prompt/brief/description are deliberately NOT a task-label fallback.
        label = _text(args.get("label") or args.get("Label") or args.get("task_label") or args.get("title") or role or typ)
        self._enqueue("intent-" + key + ".json", {
            "launch_key": key, "parent_conv_id": parent, "tool_call_id": call_id,
            "started_at": self.clock(), "requested_model": _text(args.get("Model") or args.get("model") or ""),
            "role": role, "type_name": typ, "native_kind": "swarm" if name == "swarm" else "subagent",
            "task": label, "cwd": _text(payload.get("cwd") or args.get("cwd") or os.getcwd(), 1024),
            "step_index": step, "parent_offset": offset})

    def post(self, payload, *, wake=True):
        tool, args, parent, call_id = _parts(payload)
        if tool.get("name") not in {"invoke_subagent", "swarm"}:
            return
        if not safe_child_id(parent) or not call_id or len(call_id) > 256:
            return
        key = launch_key(parent, call_id)
        children = _child_ids({key: payload[key] for key in ("result", "output", "data", "child_id", "childId", "child_ids", "children") if key in payload})
        if args.get("action") in {"cancel", "kill", "remove", "stop"}:
            children += _child_ids(args)
        hint = payload.get("parent_transcript_path") or payload.get("transcript_path") or payload.get("transcriptPath")
        expected = os.path.join(self.brain, parent, ".system_generated", "logs", "transcript.jsonl")
        # Never open an arbitrary hook-supplied path. It is only a validated hint.
        hint = expected if isinstance(hint, str) and os.path.abspath(os.path.expanduser(hint)) == os.path.abspath(expected) else ""
        self._enqueue("post-" + key + ".json", {
            "parent_conv_id": parent, "tool_call_id": call_id, "parent_transcript_path": hint,
            "error": bool(payload.get("error") or payload.get("isError")), "ts": self.clock(),
            "child_ids": list(dict.fromkeys(children)), "action": _text(args.get("action") or ""),
            "native_kind": "swarm" if tool.get("name") == "swarm" else "subagent"})
        if wake:
            self.wake_if_active()

    def stop(self, payload, *, wake=True):
        if not isinstance(payload, dict):
            return
        cid = payload.get("conversation_id") or payload.get("conversationId")
        if not safe_child_id(cid):
            return
        # Unknown Stops live as long as unresolved launches, not worker declarations.
        self._enqueue("stop-" + cid + ".json", {
            "conversation_id": cid,
            "termination_reason": _terminal(payload.get("termination_reason") or payload.get("terminationReason") or payload.get("reason"), bool(payload.get("error"))),
            "error": bool(payload.get("error")), "ts": self.clock(),
            "model_name": _text(payload.get("model_name") or payload.get("modelName") or payload.get("model") or "")})
        if wake:
            self.wake_if_active()

    def _lock(self):
        root = _open_dir(self.root, create=True)
        try:
            fd = (fleet_compat.open_in_dir_nofollow(
                os.fspath(root), ("reconcile.lock",), os.O_CREAT | os.O_RDWR)
                if fleet_compat.IS_WINDOWS else
                os.open("reconcile.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600, dir_fd=root))
        finally:
            _close_dir(root)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise ValueError("unsafe lock")
            if not fleet_compat.IS_WINDOWS:
                os.fchmod(fd, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            os.close(fd)
            raise
        return fd

    def wake_if_active(self):
        # Constant-time: no directory scan and no transcript/budget import.
        if not os.path.exists(self.active):
            return False
        try:
            fd = self._lock()
        except (OSError, ValueError):
            return False
        os.close(fd)
        child_env = dict(os.environ)
        if fleet_compat.IS_WINDOWS:
            child_env["PYTHONUTF8"] = "1"
        child_env.update(AGY_NATIVE_STATE_DIR=self.root, AGENT_DELEGATE_STATUS_DIR=self.status,
                         AGY_BRAIN_DIR=self.brain)
        if self.budget_dir is not None:
            child_env["AGY_BUDGET_DIR"] = self.budget_dir
        subprocess.Popen([sys.executable, os.path.abspath(__file__), "--reconcile-bg"],
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         **fleet_compat.detached_popen_kwargs(), close_fds=True, env=child_env)
        return True

    def _commit(self, event, child):
        payload = self._snapshot(child)
        payload.update(ts=payload["ended_at"] if event == "end" else child["started_at"],
                       session_key=child["parent_conv_id"], session_id=child["child_conv_id"],
                       turns=int(payload["usage"]["turns"]),
                       exit_class={"done": "ok", "error": "error", "cancelled": "cancelled", "lost": "lost"}.get(child.get("terminal_state"), "running"))
        if event == "start":
            payload.update(state="running", ended_at=None, exit_class="running")
        callback = self.record_event
        if callback is None:
            callback = (self.budget_mod or _budget_module()).record_native_event_once
        kwargs = {"budget_dir": self.budget_dir} if self.budget_dir is not None else {}
        result = callback(event, "native-" + child["child_conv_id"], payload, **kwargs)
        if result not in {"committed", "already_committed"}:
            raise RuntimeError("ledger did not acknowledge event")

    def _price(self, usage, model, pool):
        try:
            result = (self.budget_mod or _budget_module()).price_usage(usage, model, pool)
            return result[0] if isinstance(result, (tuple, list)) else result
        except Exception:
            return None

    def _snapshot(self, child):
        steps = child.get("usage_steps", {})
        ordered = sorted(steps.values(), key=lambda row: row["index"])

        def aggregate(rows):
            usage = {}
            for target, source in (("in_uncached", "input"), ("cache_read", "cache"),
                                   ("out", "output"), ("cache_write", "cache_write")):
                values = [row.get(source) for row in rows]
                usage[target] = sum(values) if values and all(v is not None for v in values) else None
            usage["in_total"] = (usage["in_uncached"] + usage["cache_read"]
                                 + (usage["cache_write"] if usage["cache_write"] is not None else 0)
                                 if usage["in_uncached"] is not None and usage["cache_read"] is not None else None)
            usage["tokens"] = (usage["in_total"] + usage["out"]
                               if usage["in_total"] is not None and usage["out"] is not None else None)
            usage["turns"] = len(rows)
            known = any(row.get(key) is not None for row in rows
                        for key in ("input", "cache", "output", "cache_write"))
            usage["coverage"] = ("none" if not known else
                                 "full" if child.get("read_status") == "complete"
                                 and not child.get("usage_partial")
                                 and all(usage[key] is not None for key in
                                         ("in_uncached", "cache_read", "out", "cache_write")) else "partial")
            return usage

        usage = aggregate(ordered)
        groups = {}
        for row in ordered:
            attrs = model_attribution(row.get("model") or child.get("model_name", ""))
            key = (attrs["model"], attrs["pool"])
            groups.setdefault(key, []).append(row)
        usage_by_model = {}
        prices = []
        for (group_model, pool), rows in groups.items():
            group_usage = aggregate(rows)
            price = self._price(group_usage, group_model, pool)
            usage_by_model[group_model] = dict(group_usage, model=group_model, pool=pool, cost_api_eq=price)
            prices.append(price)
        model = next((row["model"] for row in reversed(ordered) if row.get("model")), child.get("model_name", ""))
        attribution = model_attribution(model)
        tools = [name for row in ordered for name in row["tools"]][-8:]
        cid = child["child_conv_id"]
        terminal = child.get("terminal_state") if child.get("committed") else None
        result = dict(id="native-" + cid, run_id="native-" + cid, adapter="agy-native", backend="agy-native",
                      kind="native", native_kind=child["native_kind"], killable=False, runner_pid=None, pid=None,
                      state=terminal or "running", started_at=child["started_at"], updated_at=child["updated_at"],
                      ended_at=child.get("terminal_ts") if terminal else None,
                      last_activity=tools[-1] if tools else ("planner_response" if ordered else "starting"),
                      step_count=len(ordered), steps=[{"name": name, "tool": name} for name in tools],
                      tokens=usage["tokens"], usage=usage, usage_by_model=usage_by_model,
                      turns=int(usage["turns"]), session_id=cid, cost_cash=None, billing_mode="subscription",
                      task=child.get("task", ""), workspace=child.get("cwd", ""),
                      parent_conv_id=child["parent_conv_id"], child_conv_id=cid,
                      native_agent_name=_text(child.get("role") or child.get("type_name") or ""),
                      role=native_role(child.get("role"), child.get("type_name")),
                      uncertain=bool(child.get("uncertain")), corrupt=bool(child.get("cursor", {}).get("corrupt")))
        result.update(attribution)
        result["cost_api_eq"] = sum(prices) if prices and all(p is not None for p in prices) else None
        return result

    def _parent(self, parent, io):
        path = io.path("state", "parent-" + hashlib.sha256(parent.encode()).hexdigest()[:32] + ".json")
        saved = _load(path, {})
        rows, cursor, reset, _ = _read_incremental(self.brain, parent, saved.get("cursor"))
        if reset:
            saved = {}
        creations = saved.setdefault("creations", [])
        completions = saved.setdefault("completions", {})
        call_steps = saved.setdefault("call_steps", {})
        for offset, row in rows:
            call_id, step = _correlation(row)
            if row.get("type") == "PLANNER_RESPONSE":
                calls = row.get("tool_calls") or []
                for call in calls if isinstance(calls, list) else []:
                    if isinstance(call, dict):
                        cid, _ = _correlation({"toolCall": call})
                        if cid:
                            call_steps[cid] = step
            content = row.get("content", "")
            if row.get("type") == "GENERIC":
                children = _result_ids(content)
                if children:
                    creations.append({"children": children, "call_id": call_id, "step": step,
                                      "ts": _ts(row.get("created_at")), "offset": offset})
            else:
                delivery = _terminal_delivery(row)
                if delivery:
                    cid, state = delivery
                    prior = completions.get(cid, {})
                    if _TERMINAL_RANK[state] >= _TERMINAL_RANK.get(prior.get("state"), -2):
                        completions[cid] = {"state": state, "ts": _ts(row.get("created_at"))}
        saved["cursor"] = cursor
        if rows or reset:
            _atomic(path, saved)
        return saved

    def _bind(self, intent, children, now, io):
        key = intent["launch_key"]
        manifest_path = io.path("state", "launch-" + key + ".json")
        manifest = _load(manifest_path, {"children": []})
        for cid in children:
            if not safe_child_id(cid) or cid == intent["parent_conv_id"]:
                continue
            state_path = io.path("state", cid + ".json")
            child = _load(state_path)
            if child and child.get("launch_key") != key:
                continue  # Never steal another launch's worker.
            if child is None:
                child = dict(intent, child_conv_id=cid, usage_steps={}, updated_at=intent["started_at"],
                             last_progress=intent["started_at"], committed=False)
                _atomic(state_path, child)
            if cid not in manifest["children"]:
                manifest["children"].append(cid)
                manifest["last_bound_at"] = now
            manifest.setdefault("first_bound_at", now)
            if not child.get("committed"):
                _atomic(io.path("active", "intent-child-" + cid + ".json"), {"child_conv_id": cid})
        _atomic(manifest_path, manifest)
        return manifest["children"]

    def _advance_child(self, cid, completion, stop, now, io):
        path = io.path("state", cid + ".json")
        child = _load(path)
        if not child:
            return
        if child.get("committed"):
            # Recover crash between private commit and terminal snapshot/cleanup.
            _atomic(os.path.join(self.status, "native-" + cid + ".json"), self._snapshot(child))
            _unlink(io.path("active", "intent-child-" + cid + ".json"))
            _unlink(io.path("active", "stop-" + cid + ".json"))
            return
        old_steps = child.get("usage_steps", {})
        steps = dict(old_steps)
        rows, cursor, reset, read_status = _read_incremental(self.brain, cid, child.get("cursor"))
        if reset:
            steps = {}
        transcript_evidence = []
        for _, row in rows:
            state = _structured_stop(row)
            if state:
                transcript_evidence.append({"state": state, "ts": _ts(row.get("created_at"))})
            if row.get("type") != "PLANNER_RESPONSE":
                continue
            index = row.get("step_index")
            if isinstance(index, bool) or not isinstance(index, int) or index < 0:
                continue
            candidate = {"index": index, "input": _count(row.get("input_tokens")),
                         "cache": _count(row.get("cache_read_tokens")),
                         "cache_write": _count(row.get("cache_write_tokens")),
                         "output": _count(row.get("output_tokens")),
                         "model": _text(row.get("model") or ""),
                         "ts": _ts(row.get("created_at")), "tools": _tool_names(row.get("tool_calls"))}
            prior = steps.get(str(index), {})
            has_usage = any(candidate[key] is not None for key in ("input", "cache", "cache_write", "output"))
            if prior and not has_usage:
                continue  # Empty duplicate cannot erase either usage or attribution.
            for key in ("input", "cache", "cache_write", "output"):
                if candidate[key] is None and prior.get(key) is not None:
                    candidate[key] = prior[key]
            for key in ("model", "tools"):
                if not candidate[key] and prior.get(key):
                    candidate[key] = prior[key]
            steps[str(index)] = candidate
        child.update(cursor=cursor, read_status=read_status)
        if steps != old_steps:
            child.update(usage_steps=steps, updated_at=now, last_progress=now, uncertain=False)
        age = max(0, now - child["last_progress"])
        uncertain = age >= self.uncertain
        if uncertain != bool(child.get("uncertain")):
            child.update(uncertain=uncertain, updated_at=now)
        evidence = transcript_evidence
        if completion:
            evidence.append(completion)
        if stop:
            evidence.append({"state": stop.get("termination_reason", "done"), "ts": stop["ts"]})
            if stop.get("model_name"):
                child["model_name"] = stop["model_name"]
        if evidence:
            for item in evidence:
                _merge_terminal(child, item["state"], item.get("ts"), now)
        elif age >= self.orphan and child.get("terminal_seen") is None:
            _merge_terminal(child, "lost", now, now)
            child.update(uncertain=True, updated_at=now)
        _atomic(path, child)  # Cursor/usage survive a ledger outage.
        try:
            if not child.get("start_committed"):
                self._commit("start", child)
                child["start_committed"] = True
                _atomic(path, child)
            seen = child.get("terminal_seen")
            ready = seen is not None and now >= max(seen, child["last_progress"]) + self.drain
            expired = seen is not None and now >= seen + max(30, self.drain)
            if ready or expired:
                # Re-read at the final cursor: no new rows, a complete tail, and
                # identical identity/boundary establish a stable complete read.
                more, final_cursor, _, final_status = _read_incremental(self.brain, cid, cursor)
                stable = (read_status == final_status == "complete" and not more and final_cursor == cursor)
                if stable or expired:
                    child["usage_partial"] = not stable
                    # End first. Retry is unique on (run_id, ev).
                    terminal_view = dict(child, committed=True)
                    self._commit("end", terminal_view)
                    child.update(committed=True, updated_at=now)
                    _atomic(path, child)
        except Exception:
            # Retry next pass, leaving terminal snapshot and sentinel uncommitted.
            pass
        _atomic(os.path.join(self.status, "native-" + cid + ".json"), self._snapshot(child))
        if child.get("committed"):
            _unlink(io.path("active", "intent-child-" + cid + ".json"))
            _unlink(io.path("active", "stop-" + cid + ".json"))

    def _pass(self):
        try:
            with self._io() as io:
                return self._pass_io(io)
        except FileNotFoundError:
            return False

    def _pass_io(self, io):
        if fleet_compat.IS_WINDOWS:
            try:
                for directory in (io.root, io.active, io.state):
                    os.fspath(directory)
            except OSError:
                return True  # Redirected/replaced state must never authorize deletion.
        now = self.clock()
        for directory in (io.root, io.active, io.state):
            _reap_temps(directory, now)
        names = os.listdir(io.active)
        intents, posts, stops, children = {}, {}, {}, set()
        for name in names:
            if not _SPOOL.fullmatch(name):
                continue
            rec = _load(io.path("active", name))
            if not rec:
                continue  # Failed reads never authorize deletion.
            if name.startswith("intent-child-") and safe_child_id(rec.get("child_conv_id")):
                if name == "intent-child-" + rec["child_conv_id"] + ".json":
                    children.add(rec["child_conv_id"])
            elif name.startswith(("intent-", "post-")):
                parent, call = rec.get("parent_conv_id"), rec.get("tool_call_id")
                if not safe_child_id(parent) or not isinstance(call, str):
                    continue
                key = launch_key(parent, call)
                if name == "intent-" + key + ".json" and rec.get("launch_key") == key:
                    intents[key] = rec
                elif name == "post-" + key + ".json":
                    posts[key] = rec
            elif name.startswith("stop-") and safe_child_id(rec.get("conversation_id")):
                if name == "stop-" + rec["conversation_id"] + ".json":
                    stops[rec["conversation_id"]] = rec
        parents = {rec["parent_conv_id"] for rec in intents.values()}
        for cid in children:
            rec = _load(io.path("state", cid + ".json"), {})
            if rec.get("parent_conv_id"):
                parents.add(rec["parent_conv_id"])
        parent_data = {parent: self._parent(parent, io) for parent in parents}
        bound = set(children)
        for data in parent_data.values():
            for creation in data.get("creations", []):
                # Include all durable bindings (including finished workers).
                for cid in creation["children"]:
                    if _load(io.path("state", cid + ".json")):
                        bound.add(cid)
        for key, intent in sorted(intents.items(), key=lambda pair: (pair[1]["started_at"], pair[0])):
            data = parent_data.get(intent["parent_conv_id"], {})
            post = posts.get(key)
            manifest = _load(io.path("state", "launch-" + key + ".json"), {})
            ids = list(manifest.get("children", []))
            if post:
                ids += post.get("child_ids", [])
            creations = data.get("creations", [])
            exact = [row for row in creations if row["call_id"] == intent["tool_call_id"]]
            step = intent.get("step_index") or data.get("call_steps", {}).get(intent["tool_call_id"])
            if not exact and step:
                same_step = [candidate for candidate in intents.values()
                             if candidate["parent_conv_id"] == intent["parent_conv_id"]
                             and (candidate.get("step_index") or data.get("call_steps", {}).get(candidate["tool_call_id"])) == step]
                if len(same_step) == 1:
                    exact = [row for row in creations if not row["call_id"] and row["step"] == step]
            for row in exact:
                ids += row["children"]
            if not ids or intent.get("native_kind") == "swarm":
                pending = [candidate for candidate in intents.values()
                           if candidate["parent_conv_id"] == intent["parent_conv_id"]]
                # No guessing when parallel launches cannot be disambiguated.
                if len(pending) == 1:
                    for row in creations:
                        fresh = (row["ts"] >= intent["started_at"] - 2 if row["ts"]
                                 else intent.get("parent_offset") is not None and row["offset"] >= intent["parent_offset"])
                        if not row["call_id"] and not row["step"] and fresh and not any(cid in bound for cid in row["children"]):
                            ids += row["children"]
                            if intent.get("native_kind") != "swarm":
                                break
            ids = list(dict.fromkeys(ids))
            if ids:
                ids = self._bind(intent, ids, now, io)
                children.update(ids)
                bound.update(ids)
                manifest = _load(io.path("state", "launch-" + key + ".json"), {})
                settled = (intent.get("native_kind") != "swarm"
                           or now - manifest.get("last_bound_at", now) >= _SWARM_SETTLE
                           or now - intent["started_at"] >= self.orphan)
                finished = all(_load(io.path("state", cid + ".json"), {}).get("committed") for cid in ids)
                if settled and (post or finished):
                    _unlink(io.path("active", "intent-" + key + ".json"))
                    if not post or post.get("action") not in {"cancel", "kill", "remove", "stop"}:
                        _unlink(io.path("active", "post-" + key + ".json"))
            elif (post and post.get("error")) or now - intent["started_at"] >= self.orphan:
                _unlink(io.path("active", "intent-" + key + ".json"))
                if not post or post.get("action") not in {"cancel", "kill", "remove", "stop"}:
                    _unlink(io.path("active", "post-" + key + ".json"))
        for key, post in posts.items():
            cancellation = post.get("action") in {"cancel", "kill", "remove", "stop"}
            unresolved = False
            if cancellation and not post.get("error"):
                for cid in post.get("child_ids", []):
                    if not safe_child_id(cid):
                        continue
                    path = io.path("state", cid + ".json")
                    child = _load(path, {})
                    if not child:
                        unresolved = True  # Binding may arrive in a later pass.
                        continue
                    if (child.get("parent_conv_id") != post["parent_conv_id"]
                            or child.get("native_kind") != post.get("native_kind")
                            or child.get("committed")):
                        continue
                    # This fsynced state write MUST precede post-spool deletion.
                    _merge_terminal(child, "cancelled", post["ts"], now)
                    _atomic(path, child)
                    children.add(cid)
                    _atomic(io.path("active", "intent-child-" + cid + ".json"), {"child_conv_id": cid})
            # Unknown cancellation targets get the same bounded grace as Stops.
            if key not in intents and ((cancellation and not unresolved)
                                       or now - post["ts"] >= max(_LAUNCH_TTL, self.orphan)):
                _unlink(io.path("active", "post-" + key + ".json"))
        for cid in children:
            child = _load(io.path("state", cid + ".json"), {})
            completion = parent_data.get(child.get("parent_conv_id"), {}).get("completions", {}).get(cid)
            try:
                self._advance_child(cid, completion, stops.get(cid), now, io)
            except (OSError, ValueError, KeyError):
                continue
        for cid, stop in stops.items():
            if cid not in children and now - stop["ts"] >= max(_LAUNCH_TTL, self.orphan):
                _unlink(io.path("active", "stop-" + cid + ".json"))
        # Empty-directory existence is the O(1) active-work sentinel. Never rm -r:
        # concurrent producers either prevent rmdir or retry their atomic write.
        try:
            current = (os.lstat(_path_at(io.root, "active")) if fleet_compat.IS_WINDOWS else
                       os.stat("active", dir_fd=io.root, follow_symlinks=False))
            pinned = io.active.info if fleet_compat.IS_WINDOWS else os.fstat(io.active)
            if (current.st_dev, current.st_ino) != (pinned.st_dev, pinned.st_ino):
                return True
            if fleet_compat.IS_WINDOWS:
                os.rmdir(os.fspath(io.active))
            else:
                os.rmdir("active", dir_fd=io.root)
            return False
        except FileNotFoundError:
            return False
        except OSError:
            return True

    def reconcile_once(self):
        if not os.path.exists(self.active):
            return False
        try:
            fd = self._lock()
        except BlockingIOError:
            return True
        try:
            return self._pass()
        finally:
            os.close(fd)

    def reconcile_bg(self):
        try:
            fd = self._lock()
        except BlockingIOError:
            return
        try:
            while self._pass():
                time.sleep(1)
        finally:
            os.close(fd)
        # Producers may recreate active/ after rmdir but before unlock, when
        # their own wake cannot acquire the lock. Recheck only AFTER unlock and
        # normal completion: fatal validation/I/O failures must not respawn us.
        if os.path.exists(self.active):
            self.wake_if_active()


def on_pre_tool_use(payload, **kwargs):
    try:
        NativeBridge(**kwargs).pre(payload)
    except Exception:
        pass


def on_post_tool_use(payload, **kwargs):
    try:
        NativeBridge(**kwargs).post(payload)
    except Exception:
        pass


def on_child_stop(payload, **kwargs):
    try:
        NativeBridge(**kwargs).stop(payload)
    except Exception:
        pass


def wake_if_active(**kwargs):
    try:
        return NativeBridge(**kwargs).wake_if_active()
    except Exception:
        return False


def reconcile_once(**kwargs):
    return NativeBridge(**kwargs).reconcile_once()


def main(argv=None):
    if fleet_compat.IS_WINDOWS:
        for stream in (sys.stdin, sys.stdout):
            if hasattr(stream, "reconfigure"):
                try:
                    stream.reconfigure(encoding="utf-8", errors="replace")
                except (OSError, ValueError):
                    pass
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("post-tool", "stop"))
    parser.add_argument("--reconcile-once", action="store_true")
    parser.add_argument("--reconcile-bg", action="store_true")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(argv)
    if args.self_test:
        return _self_test()
    if args.mode:
        try:
            payload = json.load(sys.stdin)
            (on_post_tool_use if args.mode == "post-tool" else on_child_stop)(payload)
        except Exception:
            pass
        sys.stdout.write("{}\n")
        return 0
    try:
        bridge = NativeBridge()
        if args.reconcile_bg:
            bridge.reconcile_bg()
        elif args.reconcile_once:
            bridge.reconcile_once()
    except Exception:
        # Observation must never interfere with the agent's operation.
        return 0
    return 0


# Tests are intentionally self-contained: no real brain, ledger, or worker access.
def _self_test():
    scratch = os.environ.get("AGY_SCRATCH")
    with contextlib.ExitStack() as stack:
        if not scratch or not os.path.isdir(scratch):
            # Standalone runs (e.g. python3 scripts/fleet_native.py --self-test)
            # fall back to a private system temp directory when AGY_SCRATCH is unset.
            scratch = stack.enter_context(tempfile.TemporaryDirectory(prefix="fleet-native-scratch-"))
        return _run_self_test_suite(scratch)


def _run_self_test_suite(scratch):
    import unittest
    from unittest import mock

    class Budget:
        def __init__(self):
            self.events = {}
            self.attempts = []
            self.fail_end = False

        def record_native_event_once(self, event, run_id, payload, **kwargs):
            self.attempts.append((run_id, event))
            if event == "end" and self.fail_end:
                raise OSError("injected ledger outage")
            key = (run_id, event)
            if key in self.events:
                return "already_committed"
            self.events[key] = dict(payload)
            return "committed"

        def price_usage(self, usage, model, pool):
            if usage["coverage"] == "none":
                return None, None
            return (usage["in_uncached"] * 2 + usage["cache_read"] * .2 + usage["out"] * 5) / 1e6, None

    class Tests(unittest.TestCase):
        def setUp(self):
            self.tmp = tempfile.TemporaryDirectory(prefix="fleet-native-", dir=scratch)
            self.addCleanup(self.tmp.cleanup)
            self.base = Path(self.tmp.name)
            self.now = 1700000000.0
            self.budget = Budget()
            self.bridge = NativeBridge(state_dir=str(self.base / "native"), status_dir=str(self.base / "status"),
                                       brain_root=str(self.base / "brain"), budget_mod=self.budget,
                                       drain_seconds=0, clock=lambda: self.now)
            self.parent = "parent-0001"
            self.write(self.parent, [])

        def write(self, cid, rows, mode="wb"):
            path = self.base / "brain" / cid / ".system_generated/logs/transcript.jsonl"
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open(mode) as stream:
                for row in rows:
                    stream.write(row if isinstance(row, bytes) else (json.dumps(row) + "\n").encode())
            return path

        def payload(self, call="call-1", kind="subagent", **args):
            params = {"Role": "Implement coding", "TypeName": "self", "Prompt": "SECRET RAW PROMPT"}
            params.update(args)
            if kind == "swarm":
                params["action"] = "add"
            return {"conversationId": self.parent, "cwd": str(self.base),
                    "toolCall": {"id": call, "name": "swarm" if kind == "swarm" else "invoke_subagent", "args": params}}

        def creation(self, cid, call="call-1", **extra):
            return dict({"type": "GENERIC", "tool_call_id": call, "created_at": self.now,
                         "content": _MARKER + json.dumps({"conversationId": cid})}, **extra)

        def completion(self, cid, text="completed"):
            state = "cancelled" if text == "was canceled" else "completed"
            return {"type": "SYSTEM_MESSAGE", "created_at": self.now,
                    "content": "[Subagent " + state + "] sender=" + cid + "\n" + text}

        def step(self, index=0, **extra):
            return dict({"type": "PLANNER_RESPONSE", "step_index": index, "created_at": self.now,
                         "model": "gemini-4-neon-high", "input_tokens": 10,
                         "cache_read_tokens": 30, "cache_write_tokens": 0, "output_tokens": 5,
                         "tool_calls": [{"name": "read_file", "args": {"secret": "PRIVATE ARGUMENT"}}]}, **extra)

        def launch(self, cid="child-0001", kind="subagent", call="call-1"):
            payload = self.payload(call, kind)
            self.bridge.pre(payload)
            self.write(cid, [self.step()])
            self.write(self.parent, [self.creation(cid, call)], "ab")
            self.bridge.post(payload, wake=False)
            self.bridge.reconcile_once()
            return payload

        def snap(self, cid="child-0001"):
            return _load(self.base / "status" / ("native-" + cid + ".json"))

        def test_reversed_simultaneous_launches(self):
            a, b = self.payload("call-a", Role="research"), self.payload("call-b", Role="review")
            self.bridge.pre(a)
            self.bridge.pre(b)
            self.write("child-aaaa", [self.step()])
            self.write("child-bbbb", [self.step(model="claude-sonnet-4-high")])
            self.write(self.parent, [self.creation("child-bbbb", "call-b"), self.creation("child-aaaa", "call-a")], "ab")
            self.bridge.post(b, wake=False)
            self.bridge.post(a, wake=False)
            self.bridge.reconcile_once()
            self.assertEqual(self.snap("child-aaaa")["role"], "scout")
            self.assertEqual(self.snap("child-bbbb")["role"], "review")
            self.assertEqual(len(self.budget.events), 2)

        def test_step_correlated_reverse_and_ambiguous_deferral(self):
            a, b = self.payload("call-a"), self.payload("call-b")
            a["step_index"], b["step_index"] = 1, 2
            self.bridge.pre(a)
            self.bridge.pre(b)
            self.write(self.parent, [dict(self.creation("child-bbbb", ""), step_index=2),
                                     dict(self.creation("child-aaaa", ""), step_index=1)], "ab")
            self.bridge.post(b, wake=False)
            self.bridge.post(a, wake=False)
            self.bridge.reconcile_once()
            self.assertEqual(self.snap("child-aaaa")["child_conv_id"], "child-aaaa")
            self.assertEqual(self.snap("child-bbbb")["child_conv_id"], "child-bbbb")

        def test_unknown_parallel_results_are_not_guessed(self):
            for call in ("call-a", "call-b"):
                self.bridge.pre(self.payload(call))
            self.write(self.parent, [self.creation("child-bbbb", ""), self.creation("child-aaaa", "")], "ab")
            self.bridge.reconcile_once()
            self.assertFalse(self.budget.events)

        def test_single_unmatched_fallback(self):
            payload = self.payload()
            self.bridge.pre(payload)
            self.write(self.parent, [self.creation("child-0001", "")], "ab")
            self.bridge.post(payload, wake=False)
            self.bridge.reconcile_once()
            self.assertIsNotNone(self.snap())

        def test_stop_precedes_post_flush(self):
            payload = self.payload()
            self.bridge.pre(payload)
            self.bridge.stop({"conversationId": "child-0001", "termination_reason": "completed"}, wake=False)
            self.bridge.reconcile_once()
            self.assertFalse(self.budget.events)
            self.now += 2
            self.write("child-0001", [self.step()])
            self.write(self.parent, [self.creation("child-0001")], "ab")
            self.bridge.post(payload, wake=False)
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "done")
            self.assertEqual(len(self.budget.events), 2)
            self.assertFalse(os.path.exists(self.bridge.active))

        def test_swarm_completes_without_child_hooks(self):
            self.launch(kind="swarm")
            self.write(self.parent, [self.completion("child-0001")], "ab")
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["native_kind"], "swarm")
            self.assertEqual(self.snap()["state"], "done")
            self.now += _SWARM_SETTLE + 1
            self.bridge.reconcile_once()
            self.assertFalse(os.path.exists(self.bridge.active))

        def test_concurrent_stop_parent_completion_and_replay(self):
            self.launch()
            self.bridge.stop({"conversationId": "child-0001"}, wake=False)
            self.write(self.parent, [self.completion("child-0001")], "ab")
            # Simultaneous reconciler contenders serialize, and repeated evidence
            # cannot create duplicate start/end events.
            import concurrent.futures
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                list(pool.map(lambda _: self.bridge.reconcile_once(), range(4)))
            self.bridge.reconcile_once()
            self.assertEqual(set(self.budget.events), {("native-child-0001", "start"), ("native-child-0001", "end")})
            self.assertFalse(os.path.exists(self.bridge.active))

        def test_partial_corrupt_duplicate_and_truncation(self):
            self.launch()
            path = self.write("child-0001", [b"{broken}\n", b'{"type":'], "ab")
            self.bridge.reconcile_once()
            saved = _load(Path(self.bridge.state) / "child-0001.json")
            self.assertEqual(saved["cursor"]["offset"], path.stat().st_size - len(b'{"type":'))
            self.assertTrue(self.snap()["corrupt"])
            with path.open("ab") as stream:
                stream.write(b'"UNRELATED"}\n')
                stream.write((json.dumps(self.step(input_tokens=20)) + "\n").encode())
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["usage"]["in_total"], 50)
            self.assertEqual(self.snap()["tokens"], 55)
            self.assertEqual(self.snap()["step_count"], 1)
            self.write("child-0001", [self.step(index=3, input_tokens=2, cache_read_tokens=0, output_tokens=1)])
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["tokens"], 3)
            self.assertFalse(self.snap()["corrupt"])
            replacement = path.with_suffix(".replacement")
            replacement.write_bytes((json.dumps(self.step(index=5, output_tokens=1)) + "\n").encode())
            os.replace(replacement, path)
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["step_count"], 1)
            self.assertEqual(self.snap()["tokens"], 41)

        def test_no_polling_activity_and_no_sensitive_content(self):
            self.launch()
            before = self.snap()["updated_at"]
            self.now += 10
            self.bridge.reconcile_once()
            snapshot = self.snap()
            self.assertEqual(before, snapshot["updated_at"])
            self.assertFalse(snapshot["killable"])
            self.assertIsNone(snapshot["pid"])
            self.assertIsNone(snapshot["runner_pid"])
            self.assertEqual(snapshot["billing_mode"], "subscription")
            self.assertIsNone(snapshot["cost_cash"])
            self.assertAlmostEqual(snapshot["cost_api_eq"], .000051)
            for directory in (Path(self.bridge.root), Path(self.bridge.status)):
                for file in directory.rglob("*.json"):
                    text = file.read_text()
                    self.assertNotIn("SECRET RAW PROMPT", text)
                    self.assertNotIn("PRIVATE ARGUMENT", text)

        def test_attribution_and_roles(self):
            for name, family, pool in (("gemini-4-neon-xhigh", "neon", "agy"),
                                       ("gemini-4-hydrogen-low", "hydrogen", "agy"),
                                       ("gemini-4-carbon-medium", "carbon", "agy"),
                                       ("gemini-3-pro-high", "gemini", "agy"),
                                       ("claude-opus-4.6-max", "opus", "agy-3p"),
                                       ("claude-sonnet-4-high", "sonnet", "agy-3p"),
                                       ("claude-haiku-4-low", "haiku", "agy-3p"),
                                       ("", "unknown", "agy")):
                with self.subTest(name=name):
                    attrs = model_attribution(name)
                    self.assertEqual(attrs["agent_id"], "agy-native-" + family)
                    self.assertEqual(attrs["pool"], pool)
                    self.assertNotRegex(attrs["model"], r"-(low|medium|high|xhigh|max)$")
            for raw, typ, expected in (("research", "", "scout"), ("audit", "", "review"),
                                       ("coding", "self", "project-coding"), ("", "self", ""),
                                       ("", "executor", "project-coding"), ("advisor", "", "advisor"),
                                       ("fast-task", "", "fast-task")):
                self.assertEqual(native_role(raw, typ), expected)

        def test_path_traversal_and_symlink_rejection(self):
            for cid in ("../escape", "/etc/passwd", "a/../../foo", "..", "a..bb", "tiny"):
                with self.assertRaises((ValueError, OSError)):
                    _transcript(self.bridge.brain, cid)
            path = self.write("child-link", [self.step()])
            original = path.with_suffix(".real")
            path.rename(original)
            path.symlink_to(original)
            with self.assertRaises((ValueError, OSError)):
                _transcript(self.bridge.brain, "child-link")
            target = self.base / "brain" / "child-link"
            (self.base / "brain" / "child-alias").symlink_to(target, target_is_directory=True)
            with self.assertRaises((ValueError, OSError)):
                _transcript(self.bridge.brain, "child-alias")
            path.unlink()
            if fleet_compat.IS_WINDOWS:
                path.mkdir()
            else:
                os.mkfifo(path)
            with self.assertRaises((ValueError, OSError)):
                _transcript(self.bridge.brain, "child-link")

        def test_end_acknowledged_before_terminal_snapshot(self):
            self.launch()
            self.budget.fail_end = True
            self.write(self.parent, [self.completion("child-0001")], "ab")
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "running")
            self.assertTrue(os.path.isdir(self.bridge.active))
            self.assertFalse(_load(Path(self.bridge.state) / "child-0001.json")["committed"])
            self.budget.fail_end = False
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "done")
            self.assertEqual(len(self.budget.events), 2)

        def test_crash_after_ledger_end_retries_idempotently(self):
            self.launch()
            self.write(self.parent, [self.completion("child-0001")], "ab")
            original = _atomic
            def fail_private_commit(path, value):
                if str(path).endswith("/state/child-0001.json") and value.get("committed"):
                    raise OSError("crash after end write")
                return original(path, value)
            with mock.patch(__name__ + "._atomic", side_effect=fail_private_commit):
                self.bridge.reconcile_once()
            self.bridge.reconcile_once()
            self.assertEqual(len(self.budget.events), 2)
            self.assertEqual(self.snap()["state"], "done")

        def test_orphan_uncertainty_and_lost_not_ok(self):
            self.launch()
            self.now += 601
            self.bridge.reconcile_once()
            self.assertTrue(self.snap()["uncertain"])
            self.assertEqual(self.snap()["state"], "running")
            self.now += 1200
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "lost")
            self.assertEqual(self.budget.events[("native-child-0001", "end")]["exit_class"], "lost")

        def test_parent_stop_is_not_child_termination(self):
            self.launch()
            self.bridge.stop({"conversationId": self.parent}, wake=False)
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "running")
            self.assertEqual(len(self.budget.events), 1)
            self.now += _LAUNCH_TTL + 1
            self.bridge.reconcile_once()
            self.assertFalse(os.path.exists(os.path.join(self.bridge.active, "stop-" + self.parent + ".json")))

        def test_unknown_stop_and_idle_cleanup(self):
            self.bridge.stop({"conversationId": "random-stop"}, wake=False)
            self.bridge.reconcile_once()
            self.assertFalse(self.budget.events)
            self.assertFalse((self.base / "status").exists())
            self.now += _LAUNCH_TTL + 1
            self.assertFalse(self.bridge.reconcile_once())
            self.assertFalse(os.path.exists(self.bridge.active))
            self.assertFalse(self.bridge.wake_if_active())
            _private_dir(self.bridge.active)
            self.assertFalse(self.bridge.reconcile_once())
            self.assertFalse(os.path.exists(self.bridge.active))

        def test_strict_hook_stdout_and_fail_open(self):
            env = dict(os.environ, AGY_NATIVE_STATE_DIR=str(self.base / "cli-native"),
                       AGENT_DELEGATE_STATUS_DIR=str(self.base / "cli-status"), AGY_BRAIN_DIR=self.bridge.brain,
                       AGY_BUDGET_DIR=str(self.base / "cli-budget"))
            # Irrelevant payloads do not start background work.
            for mode in ("post-tool", "stop"):
                for data in ("{}", "invalid json", "[]", '{"error":"secret"}'):
                    proc = subprocess.run([sys.executable, __file__, "--mode", mode], input=data,
                                          text=True, capture_output=True, env=env, timeout=10)
                    self.assertEqual(proc.stdout, "{}\n")
                    self.assertEqual(proc.stderr, "")
                    self.assertEqual(proc.returncode, 0)
            fd = self.bridge._lock()
            try:
                env["AGY_NATIVE_STATE_DIR"] = self.bridge.root
                payload = self.payload()
                self.bridge.pre(payload)
                for mode, data in (("post-tool", payload), ("stop", {"conversationId": "child-0001"})):
                    proc = subprocess.run([sys.executable, __file__, "--mode", mode], input=json.dumps(data),
                                          text=True, capture_output=True, env=env, timeout=10)
                    self.assertEqual((proc.stdout, proc.stderr), ("{}\n", ""))
            finally:
                os.close(fd)

        def test_lock_and_detached_wake(self):
            self.bridge.pre(self.payload())
            inherited_budget = str(self.base / "inherited-budget")
            with mock.patch("subprocess.Popen") as popen, \
                    mock.patch.dict(os.environ, AGY_BUDGET_DIR=inherited_budget):
                self.assertTrue(self.bridge.wake_if_active())
                kw = popen.call_args.kwargs
                for key, value in fleet_compat.detached_popen_kwargs().items():
                    self.assertEqual(kw[key], value)
                self.assertTrue(kw["close_fds"])
                self.assertEqual(kw["stdout"], subprocess.DEVNULL)
                child_env = kw["env"]
                self.assertIsNot(child_env, os.environ)
                if fleet_compat.IS_WINDOWS:
                    self.assertEqual(child_env["PYTHONUTF8"], "1")
                self.assertEqual(child_env["AGY_NATIVE_STATE_DIR"], self.bridge.root)
                self.assertEqual(child_env["AGENT_DELEGATE_STATUS_DIR"], self.bridge.status)
                self.assertEqual(child_env["AGY_BRAIN_DIR"], self.bridge.brain)
                self.assertEqual(child_env["AGY_BUDGET_DIR"], inherited_budget)
                fd = self.bridge._lock()
                try:
                    self.assertFalse(self.bridge.wake_if_active())
                    self.assertTrue(self.bridge.reconcile_once())
                    self.assertEqual(popen.call_count, 1)
                finally:
                    os.close(fd)
                with mock.patch.object(self.bridge, "budget_dir", str(self.base / "wake-budget")):
                    self.assertTrue(self.bridge.wake_if_active())
                    child_env = popen.call_args.kwargs["env"]
                    self.assertEqual(child_env["AGY_NATIVE_STATE_DIR"], self.bridge.root)
                    self.assertEqual(child_env["AGENT_DELEGATE_STATUS_DIR"], self.bridge.status)
                    self.assertEqual(child_env["AGY_BRAIN_DIR"], self.bridge.brain)
                    self.assertEqual(child_env["AGY_BUDGET_DIR"], self.bridge.budget_dir)
                    self.assertEqual(os.environ["AGY_BUDGET_DIR"], inherited_budget)

        def test_permissions_and_swarm_multiple_structured_children(self):
            payload = self.payload(kind="swarm")
            self.bridge.pre(payload)
            payload["result"] = {"workers": [{"conversationId": "child-aaaa"}, {"conversationId": "child-bbbb"}]}
            self.bridge.post(payload, wake=False)
            self.bridge.reconcile_once()
            self.assertIsNotNone(self.snap("child-aaaa"))
            self.assertIsNotNone(self.snap("child-bbbb"))
            for root in (Path(self.bridge.root), Path(self.bridge.status)):
                for item in [root] + list(root.rglob("*")):
                    if not fleet_compat.IS_WINDOWS:
                        self.assertEqual(stat.S_IMODE(item.stat().st_mode), 0o700 if item.is_dir() else 0o600)

        def test_cancel_error_and_final_drain(self):
            self.bridge.drain = 2
            self.launch()
            self.write(self.parent, [self.completion("child-0001", "was canceled")], "ab")
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "running")
            self.now += 1
            self.write("child-0001", [self.step(1)], "ab")
            self.bridge.reconcile_once()
            self.now += 2
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "cancelled")
            self.assertEqual(self.snap()["step_count"], 2)
            self.assertEqual(_terminal("ERROR"), "error")
            self.assertEqual(_terminal("failure or cancellation mentioned in prose"), "done")

        def test_p1_1_ledger_child_session_and_top_level_turns(self):
            self.launch()
            self.write("child-0001", [self.step(1)], "ab")
            self.bridge.stop({"conversationId": "child-0001"}, wake=False)
            self.bridge.reconcile_once()
            for event, turns in (("start", 1), ("end", 2)):
                payload = self.budget.events[("native-child-0001", event)]
                self.assertEqual(payload["session_id"], "child-0001")
                self.assertEqual(payload["child_conv_id"], "child-0001")
                self.assertEqual(payload["parent_conv_id"], self.parent)
                self.assertEqual(payload["turns"], turns)
                self.assertIs(type(payload["turns"]), int)

        def test_p1_4_active_symlink_rejected_without_external_unlink(self):
            external = self.base / "external"
            external.mkdir()
            victim = external / "unrelated.json"
            victim.write_text("not json")
            _private_dir(self.bridge.root)
            Path(self.bridge.active).symlink_to(external, target_is_directory=True)
            with mock.patch("os.unlink", wraps=os.unlink) as unlink:
                for operation in (lambda: self.bridge.pre(self.payload()), self.bridge._pass):
                    with self.assertRaises(OSError):
                        operation()
                self.assertEqual(unlink.call_count, 0)
            self.assertEqual(victim.read_text(), "not json")

        def test_p1_4_pinned_spool_survives_directory_swap_and_preserves_unknowns(self):
            self.bridge.pre(self.payload())
            active = Path(self.bridge.active)
            unknown = active / "unrelated.json"
            unknown.write_text("bad json")
            malformed = active / ("post-" + "a" * 32 + ".json")
            malformed.write_text("bad json")
            external = self.base / "external"
            external.mkdir()
            victim = external / "unrelated.json"
            victim.write_text("external")
            external_info = external.stat()
            original_unlink = os.unlink
            def checked_unlink(name, *, dir_fd=None):
                if fleet_compat.IS_WINDOWS:
                    self.assertNotEqual(Path(name).parent.resolve(), external.resolve())
                    return original_unlink(name)
                self.assertIsNotNone(dir_fd)
                info = os.fstat(dir_fd)
                self.assertNotEqual((info.st_dev, info.st_ino),
                                    (external_info.st_dev, external_info.st_ino))
                return original_unlink(name, dir_fd=dir_fd)
            with self.bridge._io() as io:
                parked = Path(self.bridge.root) / "parked"
                active.rename(parked)
                active.symlink_to(external, target_is_directory=True)
                with mock.patch("os.unlink", side_effect=checked_unlink):
                    self.assertTrue(self.bridge._pass_io(io))
                self.assertTrue((parked / unknown.name).exists())
                self.assertTrue((parked / malformed.name).exists())
            self.assertEqual(victim.read_text(), "external")

        def test_p1_4_stale_native_temps_reaped_but_fresh_and_unknown_preserved(self):
            _private_dir(self.bridge.active)
            stale = Path(self.bridge.active) / ".native-crash123"
            stale.write_text("crash")
            os.utime(stale, (self.now - 301, self.now - 301))
            self.assertFalse(self.bridge.reconcile_once())
            self.assertFalse(Path(self.bridge.active).exists())
            _private_dir(self.bridge.active)
            fresh = Path(self.bridge.active) / ".native-fresh123"
            fresh.write_text("live")
            os.utime(fresh, (self.now, self.now))
            unknown = Path(self.bridge.active) / ".native-not-a-temp.txt"
            unknown.write_text("keep")
            self.bridge.reconcile_once()
            self.assertTrue(fresh.exists())
            self.assertTrue(unknown.exists())

        def test_p1_6_progress_and_free_form_failure_prose_are_not_terminal(self):
            self.launch()
            for content in ("sender=child-0001 progress: fail/cancel checks still running",
                            "worker child-0001 completed a step",
                            "quoted: [Subagent completed] sender=child-0001",
                            "[Subagent progress] sender=child-0001\nfailed test; continuing"):
                self.write(self.parent, [{"type": "SYSTEM_MESSAGE", "content": content}], "ab")
            self.write("child-0001", [{"type": "SYSTEM_MESSAGE", "content": "cancel"},
                                      {"type": "STOP", "terminationReason": "PROGRESS"}], "ab")
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "running")
            self.assertNotIn(("native-child-0001", "end"), self.budget.events)
            self.write("child-0001", [{"type": "Stop", "terminationReason": "NO_TOOL_CALL"}], "ab")
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "done")

        def test_p1_7_cancellation_is_parent_bound_durable_and_monotonic(self):
            self.bridge.drain = 2
            self.launch(kind="swarm")
            def cancel(call, parent, kind):
                payload = self.payload(call, kind)
                payload["conversationId"] = parent
                payload["toolCall"]["args"].update(action="cancel", child_id="child-0001")
                self.bridge.post(payload, wake=False)
                return launch_key(parent, call)
            cancel("wrong-parent", "parent-other", "swarm")
            cancel("wrong-kind", self.parent, "subagent")
            self.bridge.reconcile_once()
            state_path = Path(self.bridge.state) / "child-0001.json"
            self.assertNotIn("terminal_state", _load(state_path))
            key = cancel("good-cancel", self.parent, "swarm")
            original = _unlink
            observed = []
            def check_durable(path):
                if str(path).endswith("post-" + key + ".json"):
                    observed.append(_load(state_path)["terminal_state"])
                return original(path)
            # Simulate a crash after post cleanup but before child advancement.
            with mock.patch(__name__ + "._unlink", side_effect=check_durable), \
                    mock.patch.object(self.bridge, "_advance_child"):
                self.bridge.reconcile_once()
            self.assertEqual(observed, ["cancelled"])
            self.assertFalse((Path(self.bridge.active) / ("post-" + key + ".json")).exists())
            self.write(self.parent, [self.completion("child-0001")], "ab")
            self.bridge.stop({"conversationId": "child-0001", "reason": "done"}, wake=False)
            self.now += 1
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "running")
            self.now += 2
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "cancelled")
            self.assertEqual(self.budget.events[("native-child-0001", "end")]["exit_class"], "cancelled")

        def test_p1_7_pre_bind_cancellation_survives_until_persisted(self):
            payload = self.payload()
            self.bridge.pre(payload)
            cancel = self.payload("cancel-before-bind", action="cancel", child_id="child-0001")
            self.bridge.post(cancel, wake=False)
            post = Path(self.bridge.active) / ("post-" + launch_key(self.parent, "cancel-before-bind") + ".json")
            state = Path(self.bridge.state) / "child-0001.json"
            for delay in (0, 121):
                self.now += delay
                self.bridge.reconcile_once()
                self.assertTrue(post.exists())
                self.assertFalse(state.exists())
            self.write("child-0001", [self.step()])
            self.write(self.parent, [self.creation("child-0001")], "ab")
            self.bridge.post(payload, wake=False)
            # Even a crash before advancement must leave durable cancellation.
            with mock.patch.object(self.bridge, "_advance_child"):
                self.bridge.reconcile_once()
            self.assertEqual(_load(state)["terminal_state"], "cancelled")
            self.assertFalse(post.exists())
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "cancelled")
            self.assertEqual(self.budget.events[("native-child-0001", "end")]["exit_class"], "cancelled")

        def test_p1_7_unresolved_cancellation_expires_with_stop_ttl(self):
            self.bridge.orphan = _LAUNCH_TTL + 120
            cancel = self.payload("unknown-cancel", action="cancel", child_id="child-0001")
            self.bridge.post(cancel, wake=False)
            self.bridge.stop({"conversationId": "child-0001"}, wake=False)
            post = Path(self.bridge.active) / ("post-" + launch_key(self.parent, "unknown-cancel") + ".json")
            stop = Path(self.bridge.active) / "stop-child-0001.json"
            self.now += max(_LAUNCH_TTL, self.bridge.orphan) - 1
            self.bridge.reconcile_once()
            self.assertTrue(post.exists())
            self.assertTrue(stop.exists())
            self.now += 1
            self.assertFalse(self.bridge.reconcile_once())
            self.assertFalse(post.exists())
            self.assertFalse(stop.exists())

        def test_reconcile_bg_symlink_validation_failure_does_not_respawn(self):
            external = self.base / "external"
            external.mkdir()
            for area in ("active", "state"):
                with self.subTest(area=area):
                    bridge = NativeBridge(state_dir=str(self.base / ("native-" + area)))
                    _private_dir(bridge.root)
                    if area == "state":
                        _private_dir(bridge.active)
                    (Path(bridge.root) / area).symlink_to(external, target_is_directory=True)
                    with mock.patch.object(bridge, "wake_if_active", wraps=bridge.wake_if_active) as wake, \
                            mock.patch("subprocess.Popen") as popen:
                        with self.assertRaises(OSError):
                            bridge.reconcile_bg()
                        wake.assert_not_called()
                        popen.assert_not_called()
                    self.assertTrue(Path(bridge.active).exists())
                    fd = bridge._lock()  # Fatal completion still releases the lock.
                    os.close(fd)

        def test_reconcile_bg_other_fatal_failure_does_not_wake(self):
            _private_dir(self.bridge.active)
            with mock.patch.object(self.bridge, "_pass", side_effect=RuntimeError("fatal")), \
                    mock.patch.object(self.bridge, "wake_if_active") as wake:
                with self.assertRaisesRegex(RuntimeError, "fatal"):
                    self.bridge.reconcile_bg()
                wake.assert_not_called()

        def test_p1_8_recreated_sentinel_is_rechecked_after_unlock(self):
            _private_dir(self.bridge.active)
            original = self.bridge._pass
            def recreate_between_rmdir_and_unlock():
                self.assertFalse(original())
                self.assertFalse(os.path.exists(self.bridge.active))
                self.bridge.pre(self.payload())
                self.assertFalse(self.bridge.wake_if_active())  # lock still held
                return False
            def assert_unlocked(*args, **kwargs):
                fd = self.bridge._lock()
                os.close(fd)
            with mock.patch.object(self.bridge, "_pass", side_effect=recreate_between_rmdir_and_unlock), \
                    mock.patch("subprocess.Popen", side_effect=assert_unlocked) as popen:
                self.bridge.reconcile_bg()
                self.assertEqual(popen.call_count, 1)
            self.assertTrue(os.path.exists(self.bridge.active))

        def test_p1_9_staggered_swarm_children_keep_launch_correlation(self):
            payload = self.launch("child-aaaa", kind="swarm")
            key = launch_key(self.parent, "call-1")
            intent = Path(self.bridge.active) / ("intent-" + key + ".json")
            self.assertTrue(intent.exists())
            self.now += 10
            self.write("child-bbbb", [self.step()])
            self.write(self.parent, [self.creation("child-bbbb")], "ab")
            self.bridge.reconcile_once()
            self.assertIsNotNone(self.snap("child-bbbb"))
            self.assertEqual(_load(Path(self.bridge.state) / ("launch-" + key + ".json"))["children"],
                             ["child-aaaa", "child-bbbb"])
            self.now += _SWARM_SETTLE + 1
            self.bridge.reconcile_once()
            self.assertFalse(intent.exists())
            self.assertEqual(len(self.budget.events), 2)

        def test_p1_9_stop_before_post_survives_more_than_sixty_seconds(self):
            payload = self.payload()
            self.bridge.pre(payload)
            self.bridge.stop({"conversationId": "child-0001", "terminationReason": "USER_CANCELED"}, wake=False)
            self.bridge.reconcile_once()
            self.now += 121
            self.bridge.reconcile_once()
            self.assertTrue((Path(self.bridge.active) / "stop-child-0001.json").exists())
            self.write("child-0001", [self.step()])
            self.write(self.parent, [self.creation("child-0001")], "ab")
            self.bridge.post(payload, wake=False)
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "cancelled")

        def test_p1_10_incomplete_tail_waits_then_reports_partial_coverage(self):
            self.launch()
            self.write("child-0001", [b'{"type":"PLANNER_RESPONSE"'], "ab")
            self.bridge.stop({"conversationId": "child-0001"}, wake=False)
            self.bridge.reconcile_once()
            self.assertEqual(self.snap()["state"], "running")
            self.assertNotIn(("native-child-0001", "end"), self.budget.events)
            saved = _load(Path(self.bridge.state) / "child-0001.json")
            self.assertEqual(saved["read_status"], "incomplete_tail")
            self.now += 31
            self.bridge.reconcile_once()
            end = self.budget.events[("native-child-0001", "end")]
            self.assertEqual(end["usage"]["coverage"], "partial")
            self.assertEqual(end["turns"], 1)
            self.assertEqual(self.snap()["state"], "done")

        def test_p1_10_unavailable_transcript_never_claims_full_coverage(self):
            self.launch()
            self.write("child-0001", []).unlink()
            self.bridge.stop({"conversationId": "child-0001"}, wake=False)
            self.bridge.reconcile_once()
            self.assertEqual(_load(Path(self.bridge.state) / "child-0001.json")["read_status"], "unavailable")
            self.now += 31
            self.bridge.reconcile_once()
            self.assertEqual(self.budget.events[("native-child-0001", "end")]["usage"]["coverage"], "partial")

        def test_p1_11_mixed_model_pricing_and_empty_duplicates(self):
            calls = []
            def price(usage, model, pool):
                calls.append((model, pool))
                rate = 2 if pool == "agy" else 10
                return usage["in_uncached"] * rate / 1e6, None
            self.budget.price_usage = price
            self.launch()
            self.write("child-0001", [self.step(1, model="claude-sonnet-4-high", input_tokens=20,
                                                cache_write_tokens=7),
                                      {"type": "PLANNER_RESPONSE", "step_index": 0}], "ab")
            self.bridge.stop({"conversationId": "child-0001"}, wake=False)
            self.bridge.reconcile_once()
            snapshot = self.snap()
            self.assertAlmostEqual(snapshot["cost_api_eq"], .000220)
            self.assertEqual(snapshot["usage"]["cache_write"], 7)
            self.assertEqual(snapshot["usage"]["in_uncached"], 30)
            self.assertEqual(snapshot["usage"]["in_total"], 97)
            self.assertEqual(snapshot["usage"]["tokens"], 107)
            self.assertEqual(snapshot["tokens"], 107)
            for model, cache_write, in_total, tokens in (("gemini-4-neon", 0, 40, 45),
                                                       ("claude-sonnet-4", 7, 57, 62)):
                usage = snapshot["usage_by_model"][model]
                self.assertEqual(usage["cache_write"], cache_write)
                self.assertEqual(usage["in_total"], in_total)
                self.assertEqual(usage["tokens"], tokens)
            self.assertEqual(snapshot["turns"], 2)
            self.assertEqual(snapshot["usage"]["turns"], 2)
            self.assertEqual(set(calls), {("gemini-4-neon", "agy"), ("claude-sonnet-4", "agy-3p")})
            self.assertEqual(set(snapshot["usage_by_model"]), {"gemini-4-neon", "claude-sonnet-4"})

        def test_p1_11_unavailable_cache_write_remains_none(self):
            payload = self.payload()
            self.bridge.pre(payload)
            row = self.step()
            del row["cache_write_tokens"]
            self.write("child-0001", [row, self.step(1, cache_write_tokens=None)])
            self.write(self.parent, [self.creation("child-0001")], "ab")
            self.bridge.post(payload, wake=False)
            self.bridge.reconcile_once()
            snapshot = self.snap()
            for usage in (snapshot["usage"], snapshot["usage_by_model"]["gemini-4-neon"]):
                self.assertIsNone(usage["cache_write"])
                self.assertEqual(usage["in_total"], 80)
                self.assertEqual(usage["tokens"], 90)
                self.assertEqual(usage["coverage"], "partial")
            self.assertEqual(snapshot["tokens"], 90)

        def test_p1_11_missing_counters_remain_unknown(self):
            self.launch()
            self.write("child-0001", [self.step(1, input_tokens=None, cache_read_tokens=None,
                                                cache_write_tokens=None, output_tokens=None)], "ab")
            self.bridge.reconcile_once()
            snapshot = self.snap()
            for key in ("in_uncached", "cache_read", "cache_write", "out", "in_total", "tokens"):
                self.assertIsNone(snapshot["usage"][key])
            self.assertEqual(snapshot["usage"]["coverage"], "partial")
            self.assertEqual(snapshot["turns"], 2)
            self.assertIsNone(_count(True))
            self.assertIsNone(_count(-1))
            self.assertIsNone(_count("not a counter"))
            self.assertEqual(_count(0), 0)

        def test_injectable_callback_and_real_writer_when_available(self):
            self.bridge.record_event = self.budget.record_native_event_once
            self.launch()
            self.assertEqual(len(self.budget.events), 1)
            module = _budget_module()
            if not hasattr(module, "record_native_event_once"):
                return  # Sibling writer may not yet be installed while developing.
            budget_dir = str(self.base / "real-budget")
            cb = module.record_native_event_once
            payload = self.snap()
            self.assertEqual(cb("end", "native-integration", payload, budget_dir=budget_dir), "committed")
            self.assertEqual(cb("end", "native-integration", payload, budget_dir=budget_dir), "already_committed")
            events = []
            for path in Path(budget_dir).rglob("*.jsonl"):
                for line in path.read_text().splitlines():
                    record = json.loads(line)
                    if record.get("run_id") == "native-integration":
                        events.append(record)
            self.assertEqual(sorted(row["ev"] for row in events), ["end", "start"])

    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Tests))
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
