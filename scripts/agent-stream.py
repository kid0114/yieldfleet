#!/usr/bin/env python3
"""Unified live-progress runner & NDJSON stream parser for agy worker CLIs.

Runs a delegated worker command in its own process group with signal-safe
teardown and a hard (or opt-in activity-aware dynamic, see ProgressTracker)
timeout, parses live NDJSON events (claude stream-json,
pi/omp --mode json, muse exec --json, codex exec --json) to emit compact
1-line step progress to stderr in real time, emits a periodic heartbeat on
log silence (showing the last active tool), writes the clean final answer to
--out, captures raw child stderr to --err, and optionally writes session_id
to --sid-out.
"""

import argparse
import collections
import datetime
import gzip
import hashlib
import shutil
import json
import math
import os
import re
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)
import fleet_compat

IS_WINDOWS = fleet_compat.IS_WINDOWS

_QUOTA_ERROR_RE = re.compile(
    r"(?:status(?:\s*code)?\s*[:=]?\s*429|\bhttp\s*429\b|\b429\b[^\n]{0,80}(?:too many|rate|limit|quota)|"
    r"rate[_ -]?limit[_ -]?error|rate[_ -]?limit(?:ed|\s*(?:exceeded|reached|error|hit))|usage[_ -]?limit(?:\s*(?:exceeded|reached))?|"
    r"hit\s+your\s+5[- ]?hour\s+limit|5[- ]?hour\s+limit|5h\s*(?:limit|quota|cap)\s*(?:exceeded|reached|hit)|"
    r"quota\s*(?:exceeded|exhausted|limit|reached)|too many requests|insufficient_quota|"
    r"usage cap\s*(?:exceeded|reached|hit)?|limit reached[^\n]{0,80}(?:try again|reset|hour))",
    re.IGNORECASE,
)

_QUOTA_EXCLUDED_EXIT_CODES = frozenset({124, 130, 137, 143})

_AUTH_ERROR_RE = re.compile(
    r"(?:\b401\b|\bunauthorized\b|invalid[ _-]+api[ _-]+key|authentication[ _-]+failed|"
    r"not[ _-]+logged[ _-]+in|login[ _-]+required|invalid[ _-]+credentials|expired[ _-]+token)",
    re.IGNORECASE,
)
_NETWORK_ERROR_RE = re.compile(
    r"(?:\beconnrefused\b|\beconnreset\b|\betimedout\b|\benotfound\b|\beai_again\b|"
    r"connection[ _-]+refused|connection[ _-]+reset|dns[ _-]+lookup|network[ _-]+error|"
    r"socket[ _-]+hang[ _-]+up|tls[ _-]+handshake|fetch[ _-]+failed)",
    re.IGNORECASE,
)


def _normalize_exit_rc(rc):
    try:
        v = int(rc)
    except Exception:
        return rc
    return 128 + (-v) if v < 0 else v


def _is_quota_error(text: str, rc=None) -> bool:
    if _normalize_exit_rc(rc) in _QUOTA_EXCLUDED_EXIT_CODES:
        return False
    return bool(_QUOTA_ERROR_RE.search(text or ""))


def fmt_elapsed(sec: float) -> str:
    s = max(0, int(sec))
    m, rem = divmod(s, 60)
    return f"+{m}:{rem:02d}"


def _valid_model_name(value) -> str:
    if isinstance(value, str):
        name = value.strip()
        if name and not (name.startswith('<') and name.endswith('>')):
            return name
    return ''


def _is_synthetic_model_name(value) -> bool:
    if not isinstance(value, str):
        return False
    name = value.strip()
    return bool(name) and name.startswith('<') and name.endswith('>')


def _short_model(model: str) -> str:
    if not model:
        return ""
    if "/" in model:
        return model.split("/", 1)[1]
    return model


def _clip(text: Any, limit: int = 68) -> str:
    s = " ".join(str(text or "").split())
    if len(s) <= limit:
        return s
    return s[: limit - 3] + "..."


def _shorten_path(val: str, workspace: str = "") -> str:
    s = val.strip()
    if workspace:
        ws = workspace.rstrip("/")
        if s == ws:
            return "."
        if s.startswith(ws + "/"):
            return s[len(ws) + 1 :]
    home = os.path.expanduser("~").rstrip("/")
    if s.startswith(home + "/"):
        s = "~/" + s[len(home) + 1 :]
    parts = s.split("/")
    if len(parts) > 4:
        return ".../" + "/".join(parts[-2:])
    return s


def _pretty_tool_name(raw: str) -> str:
    low = raw.strip().lower()
    mapping = {
        "read": "Read",
        "read_file": "Read",
        "tool.read_file": "Read",
        "edit": "Edit",
        "edit_file": "Edit",
        "tool.edit_file": "Edit",
        "write": "Write",
        "write_file": "Write",
        "tool.write_file": "Write",
        "bash": "Run",
        "shell": "Run",
        "tool.shell": "Run",
        "run_command": "Run",
        "command_execution": "Run",
        "grep": "Search",
        "search": "Search",
        "tool.search": "Search",
        "glob": "Find",
        "find": "Find",
        "ls": "List",
    }
    if low in mapping:
        return mapping[low]
    if low.startswith("tool."):
        return raw[5:]
    return raw


def summarize_tool_args(args: Any, workspace: str = "") -> str:
    if not isinstance(args, dict):
        return ""
    for key in ("file_path", "path"):
        val = args.get(key)
        if isinstance(val, str) and val.strip():
            short = _shorten_path(val, workspace)
            offset = args.get("offset") or args.get("start_line") or args.get("StartLine")
            limit = args.get("limit")
            end = args.get("end_line") or args.get("EndLine")
            if isinstance(offset, int) and isinstance(limit, int) and offset >= 1 and limit >= 1:
                short = f"{short}:{offset}-{offset + limit - 1}"
            elif isinstance(offset, int) and isinstance(end, int) and end >= offset:
                short = f"{short}:{offset}-{end}"
            elif isinstance(offset, int) and offset >= 1:
                short = f"{short}:{offset}+"
            return _clip(short, 56)
    for key in ("command", "CommandLine", "pattern", "query", "url", "description"):
        val = args.get(key)
        if val:
            return _clip(val, 58)
    for val in args.values():
        if isinstance(val, str) and val.strip():
            return _clip(_shorten_path(val, workspace) if val.startswith("/") else val, 58)
    return ""


CODEX_EVENT_TYPES = {
    "thread.started",
    "turn.started",
    "turn.completed",
    "turn.failed",
    "item.started",
    "item.updated",
    "item.completed",
    "error",
}


# agy --output-format json is a single untyped object
# ({conversation_id, response, status, error, usage?}); stream-json wraps the
# same payload in typed NDJSON events. Exact stream event names may evolve, so
# the agy parser matches these tolerant lowercase buckets.
AGY_FINAL_TYPES = {
    "result", "final", "completed", "complete", "done",
    "message_end", "turn_end", "agent_end", "run_end",
}
AGY_TOOL_START_TYPES = {
    "tool_use", "tool_call", "tool_start", "tool_execution_start",
    "function_call", "task_start",
}
AGY_TOOL_END_TYPES = {
    "tool_result", "tool_end", "tool_execution_end",
    "function_result", "task_end",
}
AGY_SESSION_KEYS = ("conversation_id", "conversationId", "session_id")
AGY_TEXT_KEYS = ("response", "text", "result")


USAGE_KEYS = ('in_uncached', 'cache_read', 'cache_write', 'in_total', 'out', 'reasoning')


def _finite_number(value):
    try:
        return value if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0 else None
    except OverflowError:
        return None


def _json_safe(value):
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            return value if math.isfinite(value) else None
        except OverflowError:
            return None
    return value


def normalize_usage(raw, kind):
    """Normalize adapter counters; missing telemetry is unknown, not free usage.

    Pi's input/cacheRead/cacheWrite are additive; prompt_tokens is inclusive.
    totalTokens is input + output (reasoning is already a subset of output).
    """
    empty = dict.fromkeys(USAGE_KEYS)
    if not isinstance(raw, dict):
        return dict(empty, coverage='none')
    def num(key, source=raw):
        return _finite_number(source.get(key)) if isinstance(source, dict) else None
    if kind == 'claude':
        inp, read, write, out = (num(k) for k in ('input_tokens', 'cache_read_input_tokens', 'cache_creation_input_tokens', 'output_tokens'))
        nested_reasoning = num('thinking_tokens', raw.get('output_tokens_details') or {})
        top_reasoning = num('thinking_tokens')
        if nested_reasoning is None:
            reasoning = top_reasoning
        elif top_reasoning is None:
            reasoning = nested_reasoning
        else:
            reasoning = max(nested_reasoning, top_reasoning)
        inclusive = False
    elif kind == 'agy' and 'prompt_tokens' not in raw and (
        'input_tokens' in raw or 'cache_read_tokens' in raw or 'cache_read_input_tokens' in raw
    ):
        # agy --output-format json reports uncached input_tokens separately from
        # cache_read_tokens (and optional thinking_tokens), additive like Claude.
        inp = num('input_tokens')
        read = num('cache_read_tokens')
        if read is None:
            read = num('cache_read_input_tokens')
        write = num('cache_creation_tokens')
        if write is None:
            write = num('cache_creation_input_tokens')
        if write is None:
            write = num('cache_write_tokens')
        out = num('output_tokens')
        reasoning = num('thinking_tokens')
        if reasoning is None:
            reasoning = num('thinking_tokens', raw.get('output_tokens_details') or {})
        inclusive = False
    elif 'prompt_tokens' in raw or 'input_tokens' in raw:
        inp = num('prompt_tokens') if 'prompt_tokens' in raw else num('input_tokens')
        details = raw.get('prompt_tokens_details') or raw.get('input_tokens_details') or {}
        read = num('cached_input_tokens') if kind == 'codex' else None
        if read is None:
            read = num('cached_tokens')
        if read is None:
            read = num('cached_tokens', details)
        write = num('cache_write_tokens')
        out = num('completion_tokens') if 'completion_tokens' in raw else num('output_tokens')
        reasoning = num('reasoning_tokens')
        if reasoning is None:
            reasoning = num('reasoning_tokens', raw.get('completion_tokens_details') or raw.get('output_tokens_details') or {})
        inclusive = True
    else:
        inp, read, write, out, reasoning = (num(k) for k in ('input', 'cacheRead', 'cacheWrite', 'output', 'reasoning'))
        if reasoning is None:
            reasoning = num('reasoningTokens')
        inclusive = raw.get('input_semantics') == 'inclusive'
    if inp is None and out is None and read is None and write is None:
        return dict(empty, coverage='none')
    # Only native additive schemas guarantee omitted cache buckets are zero.
    # An explicitly invalid counter must remain unknown, not become a zero.
    if not inclusive and kind in ('claude', 'pi', 'omp', 'agy') and (read is not None or write is not None):
        if kind == 'agy':
            read_present = any(k in raw for k in ('cache_read_tokens', 'cache_read_input_tokens'))
            write_present = any(k in raw for k in ('cache_creation_tokens', 'cache_creation_input_tokens', 'cache_write_tokens'))
            read = 0 if read is None and not read_present else read
            write = 0 if write is None and not write_present else write
        else:
            read_key = 'cache_read_input_tokens' if kind == 'claude' else 'cacheRead'
            write_key = 'cache_creation_input_tokens' if kind == 'claude' else 'cacheWrite'
            read = 0 if read is None and read_key not in raw else read
            write = 0 if write is None and write_key not in raw else write
    cache_known = read is not None and write is not None
    total = inp if inclusive else (inp + read + write if inp is not None and cache_known else None)
    uncached = (inp - read - write if inp is not None and cache_known else None) if inclusive else inp
    # A larger declared total does not identify which input bucket is missing.
    declared = num('totalTokens')
    result = dict(zip(USAGE_KEYS, (uncached, read, write, total, out, reasoning)))
    invalid = any(v is not None and v < 0 for v in result.values()) or (reasoning is not None and out is not None and reasoning > out)
    if inclusive and inp is not None and (read or 0) + (write or 0) > inp:
        invalid = True
    if declared is not None and total is not None and out is not None and declared < total + out:
        invalid = True
    if invalid:
        return dict(empty, coverage='none', error='impossible_token_arithmetic', reported=raw)
    result = {k: _finite_number(v) for k, v in result.items()}
    result['coverage'] = 'full' if all(result[k] is not None for k in USAGE_KEYS[:-1]) else 'partial'
    return result


def _has_nonzero_usage(norm: Any) -> bool:
    return (isinstance(norm, dict) and norm.get('coverage') != 'none'
            and any((norm.get(k) or 0) > 0 for k in USAGE_KEYS))


def _agy_tool_has_identity(payload: Any) -> bool:
    if not isinstance(payload, dict):
        return False
    tinfo = payload.get('tool_info') if isinstance(payload.get('tool_info'), dict) else {}
    return bool(payload.get('step_index') is not None
                or payload.get('tool_call_id') or payload.get('id') or payload.get('call_id')
                or payload.get('tool_name') or tinfo.get('name')
                or tinfo.get('parameters') or payload.get('parameters') or payload.get('input'))


def _check_run_parents(path):
    """Reject symlinked runs roots/run directories before touching artifacts."""
    parent = os.path.dirname(os.path.abspath(path))
    child = None
    while parent != os.path.dirname(parent):
        if os.path.basename(parent) == 'runs':
            if os.path.islink(parent) or (child and os.path.islink(child)):
                raise OSError('Symlinked run directory rejected')
            if child and os.path.commonpath((os.path.realpath(parent), os.path.realpath(child))) != os.path.realpath(parent):
                raise OSError('Run directory escapes runs root')
        child, parent = parent, os.path.dirname(parent)


def _close_sink(sink):
    if sink is not None:
        try:
            sink.close()
        except Exception:
            pass


def private_open(path, mode='w'):
    parent = os.path.dirname(os.path.abspath(path))
    _check_run_parents(path)
    os.makedirs(parent, mode=0o700, exist_ok=True)
    _check_run_parents(path)
    os.chmod(parent, 0o700)
    flags = os.O_CREAT | os.O_WRONLY | os.O_TRUNC | getattr(os, 'O_NOFOLLOW', 0)
    fd = os.open(path, flags, 0o600)
    if not IS_WINDOWS:
        os.fchmod(fd, 0o600)
    return os.fdopen(fd, mode)


def prune_runs(stream_path, now=None):
    """Only prune sibling run directories in a directory actually named runs."""
    root = os.path.dirname(os.path.dirname(os.path.abspath(stream_path)))
    if os.path.basename(root) != 'runs' or os.path.islink(root):
        return
    try:
        _check_run_parents(stream_path)
    except OSError:
        return
    real_root = os.path.realpath(root)
    cutoff = (time.time() if now is None else now) - 90 * 86400
    try:
        for entry in os.scandir(root):
            try:
                real_entry = os.path.realpath(entry.path)
                if (not entry.is_symlink() and entry.is_dir(follow_symlinks=False)
                        and real_entry != real_root and os.path.commonpath((real_root, real_entry)) == real_root
                        and entry.path != os.path.dirname(os.path.abspath(stream_path))
                        and entry.stat(follow_symlinks=False).st_mtime < cutoff
                        and not os.path.islink(root) and not os.path.islink(entry.path)):
                    shutil.rmtree(entry.path)
            except OSError:
                pass
    except OSError:
        pass


def _open_agy_evidence(path):
    """Read a regular file through a pinned, symlink-free directory chain."""
    full = os.path.abspath(os.path.expanduser(path))
    if IS_WINDOWS:
        drive, tail = os.path.splitdrive(full)
        cur_dir = drive + os.sep if drive else os.sep
        rel_parts = [p for p in tail.split(os.sep) if p]
        if not rel_parts:
            raise ValueError('non-regular AGY evidence')
        for part in rel_parts[:-1]:
            cur_dir = os.path.join(cur_dir, part)
            if stat.S_ISLNK(os.lstat(cur_dir).st_mode) or not os.path.isdir(cur_dir):
                raise ValueError('non-regular AGY evidence')
        leaf_fd = fleet_compat.open_regular_nofollow(full, os.O_RDONLY, nonblock=True)
        try:
            if not stat.S_ISREG(os.fstat(leaf_fd).st_mode):
                raise ValueError('non-regular AGY evidence')
            return os.fdopen(leaf_fd, 'rb')
        except BaseException:
            os.close(leaf_fd)
            raise
    parts = full.split(os.sep)
    flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, 'O_NOFOLLOW', 0)
    fd = os.open(os.sep, flags)
    try:
        for name in parts[1:-1]:
            nxt = os.open(name, flags, dir_fd=fd)
            os.close(fd)
            fd = nxt
        leaf = os.open(parts[-1], os.O_RDONLY | os.O_NONBLOCK | getattr(os, 'O_NOFOLLOW', 0), dir_fd=fd)
        try:
            if not stat.S_ISREG(os.fstat(leaf).st_mode):
                raise ValueError('non-regular AGY evidence')
            return os.fdopen(leaf, 'rb')
        except BaseException:
            os.close(leaf)
            raise
    finally:
        os.close(fd)


def _agy_cursor(value):
    """v1 cursor: session_id, transcript_path, offset, inode=[dev,ino], anchor.

    Accept a pre-captured dict/inline JSON or a JSON file. No baseline means no
    transcript fallback: never silently read a conversation from offset zero.
    """
    try:
        if isinstance(value, str) and value:
            if value.lstrip().startswith('{'):
                value = json.loads(value)
            else:
                with _open_agy_evidence(value) as stream:
                    value = json.load(stream)
        return dict(value) if isinstance(value, dict) and value.get('version') == 1 else None
    except (OSError, ValueError, TypeError):
        return None


COMPACTION_MIN_DROP_TOKENS = 20000
COMPACTION_MAX_RETAINED = 0.70
# These adapters report one usage total per invocation, never per model request.
RUN_SCOPED_USAGE_KINDS = ('codex', 'muse')


def summarize_turn_context(turns):
    """First/peak/last request context plus compaction evidence (mirrored in agent-budget.py).

    Only per-request usage describes a context window: run-level totals (synthetic
    result rows, ``usage_scope == 'run'``) sum many requests and are ignored, and
    CLI-made synthetic frames never reached the model at all.
    """
    ordered = sorted((t for t in turns if isinstance(t, dict) and not t.get('synthetic')),
                     key=lambda t: t.get('idx') or 0)
    sizes = []
    for turn in ordered:
        if turn.get('usage_scope') == 'run':
            continue
        total = _finite_number((turn.get('usage') or {}).get('in_total'))
        if total:
            sizes.append(int(total))
    source = None
    if any(turn.get('compaction') for turn in ordered):
        source = 'explicit'
    elif any(prev - cur >= COMPACTION_MIN_DROP_TOKENS and cur < prev * COMPACTION_MAX_RETAINED
             for prev, cur in zip(sizes, sizes[1:])):
        source = 'inferred'
    return {'first_turn_tokens': sizes[0] if sizes else None,
            'peak_turn_tokens': max(sizes) if sizes else None,
            'last_turn_tokens': sizes[-1] if sizes else None,
            'growth_tokens': sizes[-1] - sizes[0] if sizes else None,
            'compacted': source is not None, 'compaction_source': source}


class Telemetry:
    """Append/flush completed evidence live; repeated idx records replace snapshots."""
    def __init__(self, kind, start, model='', trace=None, agy_resume=False, expected_sid='', transcript_cursor=None):
        self.kind, self.start, self.model, self.trace = kind, start, _valid_model_name(model), trace
        self.agy_resume, self.expected_sid = bool(agy_resume), expected_sid
        self._agy_cursor = _agy_cursor(transcript_cursor) if agy_resume else None
        self._agy_completed_steps: Set[str] = set()
        self._agy_sid_mismatch = False
        self.turns, self.active, self.tools = {}, {}, []
        self.boot_ms = self.ttft_ms = self.api_ms = self.cost = None
        self.last_ts, self.saw_text, self.streamed_text = start, False, False
        self.result_usage = None
        self._anonymous = 0
        self._codex_turn = 0
        self._last_message = None
        self._real_turn_keys = set()
        self._real_claude_msg_ids: Set[str] = set()
        self._claude_raw_usage: Dict[str, Dict[str, Any]] = {}
        self._active_claude_msg_id: Optional[str] = None
        self._claude_turn_start: Dict[str, float] = {}
        self._claude_turn_end: Dict[str, float] = {}
        self._agy_conversation_id: Optional[str] = None
        self._agy_step_usage_keys: Set[str] = set()
        self._agy_full_usage_keys: Set[str] = set()
        self._agy_step_durations: Dict[str, float] = {}
        self.wall_turn_ms: Optional[float] = None
        self._muse_usage_commands: Set[str] = set()
        # Reader thread (turn/tool records) and watchdog (timeout_extend) share the sink.
        self._emit_lock = threading.Lock()

    def emit(self, rec):
        if self.trace is None:
            return
        with self._emit_lock:
            trace = self.trace
            if trace is None:
                return
            try:
                trace.write(json.dumps(_json_safe(rec), ensure_ascii=False, allow_nan=False) + '\n')
                trace.flush()
            except Exception:
                self.trace = None
                _close_sink(trace)

    def _merge_claude_usage(self, turn_key: str, raw: Any) -> Dict[str, Any]:
        """Merge Claude message_start/assistant/message_delta usage without losing input buckets."""
        merged = dict(self._claude_raw_usage.get(turn_key) or {})
        if isinstance(raw, dict):
            for field in ('input_tokens', 'cache_read_input_tokens', 'cache_creation_input_tokens',
                          'output_tokens', 'thinking_tokens'):
                val = _finite_number(raw.get(field))
                if val is not None:
                    prev = _finite_number(merged.get(field))
                    merged[field] = max(prev, val) if prev is not None else val
            details = raw.get('output_tokens_details')
            if isinstance(details, dict):
                det = dict(merged.get('output_tokens_details') or {})
                think = _finite_number(details.get('thinking_tokens'))
                if think is not None:
                    prev_t = _finite_number(det.get('thinking_tokens'))
                    det['thinking_tokens'] = max(prev_t, think) if prev_t is not None else think
                merged['output_tokens_details'] = det
            for field, val in raw.items():
                if field not in merged:
                    merged[field] = val
        top_think = _finite_number(merged.get('thinking_tokens'))
        nested_think = _finite_number((merged.get('output_tokens_details') or {}).get('thinking_tokens'))
        if top_think is not None and nested_think is not None and top_think != nested_think:
            det = dict(merged.get('output_tokens_details') or {})
            det['thinking_tokens'] = max(top_think, nested_think)
            merged['output_tokens_details'] = det
        self._claude_raw_usage[turn_key] = merged
        return merged

    def _is_synthetic_claude_placeholder(self, msg: Any, turn_key: str) -> bool:
        """Reject synthetic placeholders before mutating active ID or raw usage."""
        if not isinstance(msg, dict) or not _is_synthetic_model_name(msg.get('model')):
            return False
        if turn_key in self._real_turn_keys or turn_key in self._real_claude_msg_ids:
            return True
        norm = normalize_usage(msg.get('usage') or {}, 'claude')
        return not _has_nonzero_usage(norm)

    def turn(self, msg, usage, now, key=None, *, turn_start_ts=None, turn_end_ts=None):
        if not isinstance(msg, dict):
            return
        key = key or msg.get('id') or msg.get('responseId') or msg.get('timestamp')
        if key is None:
            # Adjacent message_end / turn_end without identity still represent one snapshot.
            fingerprint = json.dumps(_json_safe(msg), sort_keys=True, allow_nan=False)
            if self._last_message and self._last_message[0] == fingerprint:
                key = self._last_message[1]
            else:
                self._anonymous += 1
                key = 'anonymous:' + str(self._anonymous)
            self._last_message = (fingerprint, key)
        key = str(key)
        old = self.turns.get(key)
        normalized = normalize_usage(usage, self.kind)
        synthetic = any(_is_synthetic_model_name(msg.get(field)) for field in ('model', 'model_id'))
        display_model = (_valid_model_name(msg.get('model')) or _valid_model_name(msg.get('model_id'))
                         or self.model)
        if old is not None and synthetic and key in self._real_turn_keys:
            return  # Only a real same-ID snapshot is protected from synthetic replacement.
        if synthetic and not any((normalized.get(k) or 0) > 0 for k in USAGE_KEYS):
            return  # Zero/empty quota placeholders are neither billable nor fallback blockers.
        total, read = normalized.get('in_total'), normalized.get('cache_read')
        rec = {'ev': 'turn', 'idx': old['idx'] if old else len(self.turns) + 1,
               'ts': time.time(), 'at_s': round(now - self.start, 4),
               'duration_ms': _finite_number(msg.get('durationMs')), 'ttft_ms': _finite_number(msg.get('ttft_ms')),
               'model': display_model, 'usage': normalized,
               'cache_hit_pct': read / total * 100 if total and read is not None else None,
               'miss_reason': 'telemetry_unknown' if normalized['coverage'] == 'none' else msg.get('miss_reason')}
        if self.kind == 'agy':
            is_step = key.startswith('agy:step:')
            rec.update(usage_semantics='invocation_v1', usage_source='agy_steps' if is_step else 'agy_result', synthetic=not is_step)
        elif self.kind in RUN_SCOPED_USAGE_KINDS or key == 'result-fallback':
            rec['usage_scope'] = 'run'
        if synthetic:
            rec['synthetic'] = True  # Still billed by usage(), but never a model request context.
        prev_start = _finite_number(old.get('turn_start_ts')) if old else None
        start_ts = prev_start if prev_start is not None else _finite_number(turn_start_ts)
        end_ts = _finite_number(turn_end_ts)
        if start_ts is not None:
            rec['turn_start_ts'] = start_ts
        if end_ts is not None:
            rec['turn_end_ts'] = end_ts
        # Preserve explicit diagnostic evidence, never infer a prompt change from a miss.
        for field in ('scope_changed', 'prefix_changed', 'compaction', 'min_cache_tokens', 'prefix_tokens', 'cold_resume'):
            if field in msg:
                rec[field] = _finite_number(msg[field]) if field in ('min_cache_tokens', 'prefix_tokens') else msg[field]
        self.turns[key] = rec
        if synthetic:
            self._real_turn_keys.discard(key)
        else:
            self._real_turn_keys.add(key)
        self.emit(rec)

    def tool_start(self, key, tool, args, now):
        if key in self.active:
            return
        category = _pretty_tool_name(tool)
        if category in ('Find', 'List'):
            category = 'Search'
        if category not in ('Read', 'Search', 'Edit', 'Write', 'Run'):
            category = 'Other'
        self.active[key] = {'ev': 'tool', 'idx': len(self.tools) + len(self.active) + 1,
                            'ts': time.time(), 'at_s': round(now - self.start, 4),
                            'category': category, 'tool': tool, 'target': summarize_tool_args(args),
                            '_start': now}

    def tool_end(self, key, now, error=False, duration=None):
        rec = self.active.pop(key, None)
        if not rec:
            return
        start = rec.pop('_start')
        duration_ms = _finite_number((now - start) * 1000) if duration is None else _finite_number(duration)
        rec.update(duration_ms=duration_ms, is_error=bool(error))
        rec['_interval'] = (start, now)
        self.tools.append(rec)
        self.emit({k: v for k, v in rec.items() if not k.startswith('_')})

    def feed(self, d):
        now = time.monotonic()
        self.last_ts = now
        if self.boot_ms is None:
            self.boot_ms = int((now - self.start) * 1000)
        typ = d.get('type')
        msg = d.get('message') if isinstance(d.get('message'), dict) else {}
        event = d.get('event') if typ == 'stream_event' and isinstance(d.get('event'), dict) else {}
        event_msg = event.get('message') if isinstance(event.get('message'), dict) else {}
        self.model = (_valid_model_name(msg.get('model')) or _valid_model_name(event_msg.get('model'))
                      or _valid_model_name(d.get('model')) or self.model)
        text = (d.get('payload') or {}).get('text') if isinstance(d.get('payload'), dict) else None
        if typ == 'stream_event':
            text = (event.get('delta') or {}).get('text')
        if typ == 'message_update':
            event = d.get('assistantMessageEvent') or {}
            text = event.get('delta') if event.get('type') == 'text_delta' else None
        for block in msg.get('content') or []:
            if isinstance(block, dict) and block.get('type') == 'text' and block.get('text'):
                text = block['text']
        if text is None and self.kind == 'agy' and isinstance(typ, str) and (
                'delta' in typ.lower() or typ.strip().lower() in ('chunk', 'message_update', 'output')):
            delta_val = d.get('delta')
            if isinstance(delta_val, dict):
                for _k in ('text', 'content', 'value'):
                    if isinstance(delta_val.get(_k), str) and delta_val[_k]:
                        text = delta_val[_k]
                        break
            elif isinstance(delta_val, str) and delta_val:
                text = delta_val
            elif isinstance(d.get('text'), str) and d['text']:
                text = d['text']
        if text is None and self.kind == 'agy':
            ev_name = d.get('event')
            sub = d.get(ev_name) if isinstance(ev_name, str) else None
            if isinstance(sub, dict):
                for _k in ('text_delta', 'response', 'text'):
                    if isinstance(sub.get(_k), str) and sub[_k]:
                        text = sub[_k]
                        break
        streamed = bool(text)
        if text is None and self.kind == 'agy':
            resp = d.get('response')
            if isinstance(resp, str) and resp:
                text = resp
        if streamed:
            self.streamed_text = True
        if text or (typ == 'result' and d.get('result')):
            self.saw_text = True
            if self.ttft_ms is None:
                self.ttft_ms = int((now - self.start) * 1000)
        if self.kind == 'claude':
            if typ == 'stream_event' and isinstance(event, dict):
                ev_type = event.get('type')
                if ev_type == 'message_start' and isinstance(event_msg, dict):
                    msg_id = event_msg.get('id')
                    turn_key = str(msg_id) if msg_id else (self._active_claude_msg_id or f'claude:msg:{len(self._claude_raw_usage) + 1}')
                    if not _is_synthetic_model_name(event_msg.get('model')):
                        self._real_claude_msg_ids.add(turn_key)
                    if self._is_synthetic_claude_placeholder(event_msg, turn_key):
                        return
                    self._active_claude_msg_id = turn_key
                    self._claude_turn_start[turn_key] = now
                    self._claude_turn_end[turn_key] = now
                    merged = self._merge_claude_usage(turn_key, event_msg.get('usage'))
                    norm = normalize_usage(merged, 'claude')
                    if _has_nonzero_usage(norm):
                        self.turn(event_msg, merged, now, key=turn_key, turn_start_ts=now, turn_end_ts=now)
                elif ev_type in ('content_block_start', 'content_block_delta', 'message_delta'):
                    turn_key = self._active_claude_msg_id or f'claude:msg:{len(self._claude_raw_usage) + 1}'
                    self._claude_turn_end[turn_key] = now
                    if turn_key in self.turns:
                        self.turns[turn_key]['turn_end_ts'] = now
                    if ev_type == 'message_delta':
                        self._active_claude_msg_id = turn_key
                        merged = self._merge_claude_usage(turn_key, event.get('usage'))
                        if merged:
                            delta_msg = {'id': turn_key}
                            if self.model:
                                delta_msg['model'] = self.model
                            self.turn(delta_msg, merged, now, key=turn_key,
                                      turn_start_ts=self._claude_turn_start.get(turn_key), turn_end_ts=now)
            elif typ == 'assistant':
                msg_id = msg.get('id')
                if msg_id:
                    turn_key = str(msg_id)
                    if not _is_synthetic_model_name(msg.get('model')):
                        self._real_claude_msg_ids.add(turn_key)
                    if not self._is_synthetic_claude_placeholder(msg, turn_key):
                        self._active_claude_msg_id = turn_key
                        self._claude_turn_end[turn_key] = now
                        if isinstance(msg.get('usage'), dict):
                            merged = self._merge_claude_usage(turn_key, msg['usage'])
                            self.turn(msg, merged, now, key=turn_key,
                                      turn_start_ts=self._claude_turn_start.get(turn_key), turn_end_ts=now)
                        elif turn_key in self.turns:
                            self.turns[turn_key]['turn_end_ts'] = now
                elif isinstance(msg.get('usage'), dict):
                    self.turn(msg, msg['usage'], now)
                for b in msg.get('content') or []:
                    if isinstance(b, dict) and b.get('type') == 'tool_use':
                        self.tool_start(b.get('id') or b.get('name'), b.get('name') or 'tool', b.get('input'), now)
            elif typ == 'user':
                for b in msg.get('content') or []:
                    if isinstance(b, dict) and b.get('type') == 'tool_result':
                        self.tool_end(b.get('tool_use_id'), now, b.get('is_error'))
            elif typ == 'result':
                self.result_usage = d.get('usage')
                self.ttft_ms = _finite_number(d.get('ttft_ms', self.ttft_ms))
                self.api_ms = _finite_number(d.get('duration_api_ms'))
                self.cost = _finite_number(d.get('total_cost_usd'))
                if isinstance(self.result_usage, dict) and not any(
                        _has_nonzero_usage(t.get('usage')) for t in self.turns.values()):
                    self.turn({}, self.result_usage, now, key='result-fallback')
        elif self.kind in ('pi', 'omp'):
            if typ in ('turn_start', 'message_start'):
                self._last_message = None
            elif typ in ('message_end', 'turn_end') and msg.get('role') == 'assistant':
                self.turn(msg, msg.get('usage'), now)
            elif typ == 'tool_execution_start':
                self.tool_start(d.get('toolCallId') or d.get('toolName'), d.get('toolName') or 'tool', d.get('args'), now)
            elif typ == 'tool_execution_end':
                self.tool_end(d.get('toolCallId') or d.get('toolName'), now, d.get('isError'), d.get('durationMs'))
        elif self.kind == 'codex' and typ == 'turn.completed':
            self._codex_turn += 1
            self.turn({}, d.get('usage'), now, key='codex:' + str(self._codex_turn))
        elif self.kind == 'agy':
            ev_name = d.get('event')
            payload = d.get(ev_name) if isinstance(ev_name, str) and isinstance(d.get(ev_name), dict) else {}
            for envelope in (d, payload):
                for sid_key in AGY_SESSION_KEYS:
                    sid = envelope.get(sid_key)
                    if isinstance(sid, str) and sid:
                        if self.expected_sid and sid != self.expected_sid:
                            self._agy_sid_mismatch = True
                        self._agy_conversation_id = sid
            if ev_name == 'init' and isinstance(d.get('init'), dict):
                init = d['init']
                self.model = _valid_model_name(init.get('model')) or self.model
                cid = init.get('conversation_id') or d.get('conversation_id')
                if cid:
                    self._agy_conversation_id = str(cid)
            elif ev_name == 'step_update' and isinstance(d.get('step_update'), dict):
                su = d['step_update']
                cid = su.get('conversation_id') or d.get('conversation_id')
                if cid:
                    self._agy_conversation_id = str(cid)
                sidx = su.get('step_index')
                stype = su.get('step_type')
                sstate = str(su.get('state') or '').strip().upper()
                if stype == 'tool':
                    if not _agy_tool_has_identity(su):
                        return
                    tinfo = su.get('tool_info') if isinstance(su.get('tool_info'), dict) else {}
                    tname = str(su.get('tool_name') or tinfo.get('name') or 'tool')
                    tkey = su.get('tool_call_id') or su.get('id') or su.get('call_id') or f'agy-tool:{sidx}'
                    if sstate == 'ACTIVE':
                        self.tool_start(tkey, tname, tinfo.get('parameters') or su.get('parameters') or su.get('input'), now)
                    elif sstate == 'DONE':
                        dur_s = _finite_number(su.get('duration_seconds'))
                        self.tool_end(tkey, now, bool(su.get('is_error') or su.get('isError')),
                                      duration=dur_s * 1000 if dur_s is not None else None)
                elif stype == 'agent_response' and sstate == 'DONE':
                    tkey = f'agy:step:{sidx}'
                    if self.agy_resume and (not isinstance(sidx, int) or isinstance(sidx, bool) or sidx < 0):
                        tkey = f'agy:unkeyed:{len(self._agy_completed_steps)}'
                    self._agy_completed_steps.add(tkey)
                    dur_s = _finite_number(su.get('duration_seconds'))
                    if dur_s is not None:
                        self._agy_step_durations[tkey] = dur_s * 1000
                    norm = normalize_usage(su.get('usage'), 'agy')
                    usable = _has_nonzero_usage(norm) or (self.agy_resume and norm.get('coverage') == 'full')
                    if self.agy_resume and (not tkey.startswith('agy:step:')
                                            or (tkey in self._agy_full_usage_keys and norm.get('coverage') != 'full')):
                        usable = False  # Ambiguous identity or weaker replay cannot replace exact step evidence.
                    if usable:
                        msg = {'model': su.get('model') or self.model}
                        if dur_s is not None:
                            msg['durationMs'] = dur_s * 1000
                        self.turn(msg, su['usage'], now, key=tkey)
                        self._agy_step_usage_keys.add(tkey)
                        if norm.get('coverage') == 'full':
                            self._agy_full_usage_keys.add(tkey)
            elif ev_name == 'result' and isinstance(d.get('result'), dict):
                res = d['result']
                usage = res.get('usage') if isinstance(res.get('usage'), dict) else None
                if usage:
                    self.result_usage = usage
                    if not self.agy_resume and not self._agy_step_usage_keys:
                        key = str(res.get('conversation_id') or d.get('conversation_id') or self._agy_conversation_id or 'agy:final')
                        msg = {'model': self.model}
                        self.turn(msg, usage, now, key=key)
                dur_s = _finite_number(res.get('duration_seconds'))
                if dur_s is not None:
                    self.wall_turn_ms = dur_s * 1000
            else:
                usage = d.get('usage') if isinstance(d.get('usage'), dict) else None
                if usage is None and isinstance(d.get('stats'), dict):
                    usage = d.get('stats')
                etype = d.get('type')
                final = (not isinstance(etype, str)) or etype.strip().lower() in AGY_FINAL_TYPES
                has_text = any(isinstance(d.get(k), str) and d[k] for k in AGY_TEXT_KEYS)
                if self.agy_resume:
                    # Legacy flat final/usage frames are lifetime totals too.
                    if usage is not None:
                        self.result_usage = usage
                    return
                if usage is not None or (final and has_text):
                    key = str(d.get('conversation_id') or d.get('conversationId') or d.get('session_id') or 'agy:final')
                    existing = self.turns.get(key)
                    if usage is None and existing and (existing.get('usage') or {}).get('coverage') != 'none':
                        pass  # Keep previously reported usage; do not overwrite with empty counters.
                    else:
                        self.turn(d, usage or {}, now, key=key)
        elif self.kind == 'muse':
            pt, p = d.get('payload_type'), d.get('payload') or {}
            self.model = _valid_model_name(p.get('model_id')) or self.model
            ev = p.get('event') or {}
            key = p.get('task_id') or ev.get('task_id') or ev.get('id') or ev.get('task_kind')
            cmd_id = str(p.get('command_id') or d.get('command_id') or p.get('run_id') or d.get('run_id') or 'run')
            if pt == 'task.lifecycle.proposed' and str(ev.get('task_kind', '')).startswith('tool.'):
                self.tool_start(key, ev['task_kind'], ev.get('details') or ev.get('args'), now)
            elif pt == 'task.lifecycle.completed':
                self.tool_end(key, now, p.get('is_error'))
            elif pt == 'run.usage':
                models = p.get('models')
                if isinstance(models, list):
                    grouped: Dict[str, Tuple[str, Dict[str, Any]]] = {}
                    for idx, m in enumerate(models):
                        if not isinstance(m, dict):
                            continue
                        m_name = _valid_model_name(m.get('model')) or _valid_model_name(m.get('model_id'))
                        self.model = m_name or self.model
                        raw_u = {k: m[k] for k in ('input_tokens', 'output_tokens', 'cached_tokens', 'reasoning_tokens',
                                                   'cache_write_tokens', 'total_tokens', 'totalTokens') if k in m}
                        if not raw_u:
                            continue
                        mkey = f'muse:{cmd_id}:{m_name or idx}'
                        if mkey in grouped:
                            prev = grouped[mkey][1]
                            for field, val in raw_u.items():
                                fv, pv = _finite_number(val), _finite_number(prev.get(field))
                                if fv is not None and pv is not None:
                                    prev[field] = pv + fv
                                elif fv is not None:
                                    prev[field] = fv
                        else:
                            grouped[mkey] = (m_name, raw_u)
                    if grouped:
                        term_key = f'muse:term:{cmd_id}'
                        if term_key in self.turns:
                            del self.turns[term_key]
                            self._real_turn_keys.discard(term_key)
                        for mkey, (m_name, raw_u) in grouped.items():
                            self.turn({'model': m_name} if m_name else {}, raw_u, now, key=mkey)
                        self._muse_usage_commands.add(cmd_id)
            elif pt == 'run.terminal.completed' and cmd_id not in self._muse_usage_commands:
                self.turn(p, p.get('usage'), now, key=f'muse:term:{cmd_id}')

    def _agy_transcript_usage(self):
        """Use only newly appended, unambiguous PLANNER_RESPONSE records for this SID."""
        cursor = self._agy_cursor
        if not cursor or not self.expected_sid or self._agy_sid_mismatch:
            return None
        sid = self.expected_sid
        path = cursor.get('transcript_path')
        offset = cursor.get('offset')
        norm_path = path.replace('\\', '/') if (IS_WINDOWS and isinstance(path, str)) else path
        if (cursor.get('session_id') != sid or not isinstance(path, str)
                or not re.fullmatch(r'[A-Za-z0-9_-]+', sid)
                or not norm_path.endswith('/' + sid + '/.system_generated/logs/transcript.jsonl')
                or not isinstance(offset, int) or isinstance(offset, bool) or offset < 0):
            return None
        steps = {}
        try:
            with _open_agy_evidence(path) as stream:
                info = os.fstat(stream.fileno())
                if cursor.get('inode') != [info.st_dev, info.st_ino] or info.st_size < offset:
                    return None
                stream.seek(max(0, offset - 256))
                boundary = stream.read(min(offset, 256))
                if (hashlib.sha256(boundary).hexdigest() != cursor.get('anchor')
                        or (offset and not boundary.endswith(b'\n'))):
                    return None
                stream.seek(offset)
                for raw in stream:
                    if not raw.endswith(b'\n'):
                        return None
                    rec = json.loads(raw)
                    if not isinstance(rec, dict):
                        return None
                    if any(rec.get(k) and rec[k] != sid for k in AGY_SESSION_KEYS):
                        return None
                    if rec.get('type') != 'PLANNER_RESPONSE':
                        continue
                    idx = rec.get('step_index')
                    if not isinstance(idx, int) or isinstance(idx, bool) or idx < 0:
                        return None
                    norm = normalize_usage(rec, 'agy')
                    if norm.get('coverage') != 'full':
                        return None
                    steps[f'agy:step:{idx}'] = norm
                after = os.fstat(stream.fileno())
                if (info.st_size, info.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
                    return None
        except (OSError, ValueError, TypeError):
            return None
        if not steps or (self._agy_completed_steps and set(steps) != self._agy_completed_steps):
            return None
        # Reject concurrent/foreign transcript evidence rather than double-counting it.
        for key in self._agy_step_usage_keys:
            if key not in steps or any(self.turns[key]['usage'].get(k) is not None
                                       and self.turns[key]['usage'][k] != steps[key].get(k) for k in USAGE_KEYS[:-1]):
                return None
        result = {k: sum(u[k] for u in steps.values()) if all(u.get(k) is not None for u in steps.values()) else None
                  for k in USAGE_KEYS}
        return dict(result, coverage='full', usage_semantics='invocation_v1', usage_source='agy_transcript', turns=len(steps))

    def usage(self):
        rows = [t['usage'] for t in self.turns.values()]
        result = {}
        for k in USAGE_KEYS:
            observed = [r[k] for r in rows if r.get(k) is not None]
            result[k] = _finite_number(sum(observed)) if observed else None
        if result.get('in_total') is not None:
            comp_sum = sum(result[k] for k in ('in_uncached', 'cache_read', 'cache_write')
                           if result.get(k) is not None)
            result['in_total'] = max(result['in_total'], comp_sum)
        coverages = [r.get('coverage') for r in rows]
        complete_rows = bool(rows) and all(r.get('coverage') == 'full'
                                           and all(r.get(k) is not None for k in USAGE_KEYS[:-1])
                                           for r in rows)
        result['coverage'] = 'full' if complete_rows else ('partial' if any(c != 'none' for c in coverages) else 'none')
        if self.kind == 'claude' and isinstance(self.result_usage, dict):
            # Claude stream-json assistant frames carry exact per-turn input/cache tokens,
            # but often carry tiny placeholder output_tokens (e.g. 4..8) and omit thinking_tokens
            # until the final result.usage event arrives.
            res_norm = normalize_usage(self.result_usage, 'claude')
            if res_norm.get('coverage') != 'none':
                # Assistant frames carry exact per-turn input/cache buckets (keep their
                # sum unless missing), but placeholder out/thinking counters until result.
                for k in ('out', 'reasoning'):
                    rv = res_norm.get(k)
                    cur_v = result.get(k)
                    if rv is not None and (cur_v is None or rv > cur_v):
                        result[k] = rv
                for k in ('in_uncached', 'cache_read', 'cache_write', 'in_total'):
                    if result.get(k) is None and res_norm.get(k) is not None:
                        result[k] = res_norm[k]
                if all(result.get(k) is not None for k in USAGE_KEYS[:-1]):
                    result['coverage'] = 'full'
                elif result['coverage'] == 'none':
                    result['coverage'] = res_norm['coverage']
        if self.kind == 'agy' and not self.agy_resume and self._agy_step_usage_keys and isinstance(self.result_usage, dict):
            # Per-step usage may omit a step; reconcile against cumulative result.usage.
            # The 4 input buckets form one coherent group: never mix schemas by independent max.
            res_norm = normalize_usage(self.result_usage, 'agy')
            if res_norm.get('coverage') != 'none':
                if all(res_norm.get(k) is not None for k in ('in_uncached', 'cache_read', 'cache_write', 'in_total')) and (
                        result.get('in_total') is None or res_norm['in_total'] > result['in_total']):
                    for k in ('in_uncached', 'cache_read', 'cache_write', 'in_total'):
                        result[k] = res_norm[k]
                for k in ('out', 'reasoning'):
                    rv = res_norm.get(k)
                    cur_v = result.get(k)
                    if rv is not None and (cur_v is None or rv > cur_v):
                        result[k] = rv
                if result.get('out') is not None and result.get('reasoning') is not None:
                    result['reasoning'] = min(result['reasoning'], result['out'])
                if all(result.get(k) is not None for k in USAGE_KEYS[:-1]):
                    result['coverage'] = 'full'
                elif result['coverage'] == 'none':
                    result['coverage'] = res_norm['coverage']
        if self.kind == 'agy':
            result.update(usage_semantics='invocation_v1', usage_source='agy_steps' if self._agy_step_usage_keys else 'agy_result')
            if self.agy_resume:
                missing = self._agy_completed_steps - self._agy_full_usage_keys
                if self._agy_step_usage_keys and not missing and not self._agy_sid_mismatch and complete_rows:
                    result['coverage'] = 'full'
                else:
                    repaired = self._agy_transcript_usage()
                    if repaired is not None:
                        result = repaired
                    else:
                        result.update(coverage='partial' if self._agy_step_usage_keys else 'none', usage_source='agy_steps')
        errors = [r['error'] for r in rows if r.get('error')]
        if errors:
            result['errors'] = errors
        return result

    @staticmethod
    def _interval_minus_tools(t0: float, t1: float, intervals: List[Tuple[float, float]]) -> float:
        clipped = sorted((max(a, t0), min(b, t1)) for a, b in intervals if b > t0 and a < t1)
        overlap = 0.0
        cur = t0
        for a, b in clipped:
            if b > cur:
                overlap += b - max(a, cur)
                cur = b
        return max(0.0, (t1 - t0) - overlap)

    def summary(self, rc, parser, now=None):
        rc = _normalize_exit_rc(rc)
        now = time.monotonic() if now is None else now
        wall = max(0, int((now - self.start) * 1000))
        intervals = [r['_interval'] for r in self.tools] + [(r['_start'], now) for r in self.active.values()]
        end, tool_s = self.start, 0.0
        for a, b in sorted(intervals):
            a, b = max(a, self.start), min(b, now)
            tool_s += max(0, b - max(a, end))
            end = max(end, b)
        tool_ms = min(wall, int(tool_s * 1000))
        if self.api_ms is not None:
            model_ms = self.api_ms
        elif self.kind == 'agy' and self._agy_step_durations:
            model_ms = sum(self._agy_step_durations.values())
        elif self.kind == 'agy' and not self._agy_step_usage_keys and self.wall_turn_ms is not None:
            model_ms = max(0.0, self.wall_turn_ms - tool_ms)
        else:
            turn_durations = []
            for r in self.turns.values():
                dur = _finite_number(r.get('duration_ms'))
                if dur is not None:
                    turn_durations.append(dur)
                    continue
                t0, t1 = _finite_number(r.get('turn_start_ts')), _finite_number(r.get('turn_end_ts'))
                if t0 is not None and t1 is not None and t1 >= t0:
                    turn_durations.append(self._interval_minus_tools(t0, t1, intervals) * 1000.0)
                else:
                    turn_durations.append(None)
            if self.kind == 'claude':
                for tkey, t0 in self._claude_turn_start.items():
                    t1 = self._claude_turn_end.get(tkey)
                    if tkey not in self.turns and t1 is not None and t1 > t0:
                        turn_durations.append(self._interval_minus_tools(t0, t1, intervals) * 1000.0)
            model_ms = (_finite_number(sum(turn_durations))
                        if turn_durations and all(_finite_number(x) is not None for x in turn_durations) else None)
        if rc == 142:
            running = bool(self.active) or bool(parser.steps and parser.steps[-1].get('state') == 'running')
            exit_class = 'timeout_in_tool' if running else ('timeout_stalled' if now - self.last_ts > 60 else ('timeout_generating' if self.saw_text else 'timeout_working'))
        elif rc < 0 or rc in (124, 130, 137, 143):
            exit_class = 'killed'
        elif rc and rc not in _QUOTA_EXCLUDED_EXIT_CODES and _QUOTA_ERROR_RE.search(parser.error_detail or ''):
            exit_class = 'quota'
        elif rc and rc != 127 and rc not in _QUOTA_EXCLUDED_EXIT_CODES and _AUTH_ERROR_RE.search(parser.error_detail or ''):
            exit_class = 'auth_error'
        elif rc and rc != 127 and rc not in _QUOTA_EXCLUDED_EXIT_CODES and _NETWORK_ERROR_RE.search(parser.error_detail or ''):
            exit_class = 'network'
        else:
            exit_class = 'ok' if rc == 0 else 'error'
        obs = ADAPTER_OBSERVABILITY.get(self.kind, 'opaque')
        boot_ms = self.boot_ms
        ttft_ms = self.ttft_ms
        if (self.kind == 'agy' and not self.streamed_text and not self._agy_step_usage_keys
                and not self.tools and not self.active and parser.step_count == 0 and len(self.turns) <= 1):
            boot_ms = None
            ttft_ms = None
        summary = {'usage': self.usage(), 'turns': len(self.turns),
                   'context': summarize_turn_context(self.turns.values()),
                   'timing': {'boot_ms': boot_ms, 'ttft_ms': ttft_ms, 'model_ms': model_ms, 'tool_ms': tool_ms, 'wall_ms': wall},
                   'observability': obs,
                   'exit_class': exit_class, 'cost_usd': self.cost if self.cost is not None else _finite_number(parser.cost_usd),
                   'model_resolved': _valid_model_name(self.model) or _valid_model_name(parser.model_name), 'step_count': parser.step_count}
        if self.kind == 'agy':
            summary['usage_semantics'] = summary['usage']['usage_semantics']
            summary['usage_source'] = summary['usage']['usage_source']
            if self.agy_resume:
                summary['turns'] = summary['usage'].get('turns', len(self._agy_completed_steps))
        if isinstance(parser.session_id, str) and parser.session_id:
            summary['session_id'] = parser.session_id
        return summary


# ---------------------------------------------------------------------------
# Activity-aware dynamic timeout
# ---------------------------------------------------------------------------

# Mirror of fleet_metrics.ADAPTER_OBSERVABILITY (kept local so the runner has
# no import-time dependency on the metrics module).
ADAPTER_OBSERVABILITY = {
    'pi': 'structured', 'omp': 'structured', 'claude': 'structured',
    'muse': 'structured', 'codex': 'structured', 'agy': 'structured',
    'grok': 'opaque', 'kimi-cli': 'opaque', 'generic': 'opaque',
}
PROGRESS_KINDS = ('init', 'text_delta', 'reasoning_delta', 'assistant_content',
                  'tool_start', 'tool_update', 'tool_complete', 'stdout_line')
LOOP_REPEAT_THRESHOLD = 3
DONE_MEMORY_CAP = 256  # bounded replay memory for completed Codex items/messages
_CODEX_TOOL_ITEMS = frozenset({'command_execution', 'mcp_tool_call', 'file_change', 'web_search'})
_OPAQUE_NOISE_RE = re.compile(r"^(?:[IWEF]\d{4}\s|\[?(?:debug|trace)\]?[:\s])", re.IGNORECASE)
_OPAQUE_META_KEYS = frozenset({
    'type', 'usage', 'stats', 'model', 'conversation_id', 'conversationId', 'session_id',
    'status', 'timestamp', 'ts', 'id', 'schema_version',
})
_OPAQUE_META_TYPES = frozenset({
    'usage', 'quota', 'init', 'session', 'system', 'rate_limit_event', 'heartbeat',
    'ping', 'status', 'stats',
})


def _sig(value: Any, *, normalize: bool = False, limit: Optional[int] = None) -> str:
    """Bounded 16-hex fingerprint; raw content is hashed, never retained."""
    if isinstance(value, str):
        text = value
    else:
        try:
            text = json.dumps(_json_safe(value), sort_keys=True, ensure_ascii=False, default=str)
        except Exception:
            text = repr(value)
    if limit is not None:
        text = text[:limit]
    if normalize:
        text = re.sub(r"\d+", "#", " ".join(text.split()).lower())
    return hashlib.blake2b(text.encode('utf-8', 'replace'), digest_size=8).hexdigest()


# Structural/envelope keys whose string values are labels, never content.
_SUBSTANCE_META_KEYS = frozenset({
    'type', 'id', 'role', 'status', 'index', 'call_id', 'toolCallId', 'tool_use_id',
    'name', 'kind', 'ev', 'event', 'subtype', 'stop_reason', 'isError', 'is_error',
})


def _has_substance(value: Any, depth: int = 0) -> bool:
    """True only for genuine non-empty content; metadata labels never count."""
    if isinstance(value, str):
        return bool(value.strip())
    if depth >= 6:
        return False
    if isinstance(value, dict):
        return any(_has_substance(v, depth + 1) for k, v in value.items() if k not in _SUBSTANCE_META_KEYS)
    if isinstance(value, (list, tuple)):
        return any(_has_substance(v, depth + 1) for v in value)
    return False


def _content_text(content: Any) -> str:
    """Join non-empty text/thinking of assistant content (transient; never stored)."""
    if isinstance(content, str):
        return content if content.strip() else ""
    parts: List[str] = []
    if isinstance(content, list):
        for block in content:
            if not isinstance(block, dict):
                continue
            btype = block.get('type')
            if btype == 'text':
                val = block.get('text')
            elif btype in ('thinking', 'reasoning'):
                val = block.get('thinking') or block.get('text') or block.get('reasoning')
            else:
                continue
            if isinstance(val, str) and val.strip():
                parts.append(val)
    return "\n".join(parts)


def _opaque_json_substantive(obj: Dict[str, Any]) -> bool:
    typ = str(obj.get('type') or '').strip().lower()
    if typ in _OPAQUE_META_TYPES:
        return False
    return any(_has_substance(v) for k, v in obj.items()
               if k not in _OPAQUE_META_KEYS and k not in _SUBSTANCE_META_KEYS)


class ProgressTracker:
    """Thread-safe semantic-progress ledger driving dynamic timeout extension.

    Fully decoupled from the display heartbeat and Telemetry. Only genuine
    semantic progress advances ``last_progress_ts``/``progress_seq``; init,
    quota/usage-only events, empty deltas, malformed JSON, duplicate lines and
    retries of an identically failing tool call never do. Stores timestamps,
    counters and bounded hashes only — never raw text or reasoning.
    """

    def __init__(self, start_ts: float, backend: str = 'generic', observability: str = ''):
        self._lock = threading.Lock()
        self.start_ts = float(start_ts)
        self.backend = backend or 'generic'
        self.observability = observability or ADAPTER_OBSERVABILITY.get(self.backend, 'opaque')
        self.last_progress_ts = self.start_ts
        self.progress_seq = 0
        self.progress_kind = 'init'
        self.active_tools: Dict[str, Dict[str, Any]] = {}
        self.last_successful_tool_ts: Optional[float] = None
        self.repeated_fail_sig: Optional[str] = None
        self.repeated_fail_count = 0
        self.loop_suspected = False
        self._fail_tool_sig: Optional[str] = None
        self._tool_update_sig: Dict[str, str] = {}
        self._item_sig: Dict[str, str] = {}
        # Bounded memory of completed Codex item ids / message fingerprints so
        # replayed completions never manufacture fresh progress.
        self._done_ids: Deque[str] = collections.deque()
        self._done_id_set: Set[str] = set()
        self._done_fps: Deque[str] = collections.deque()
        self._done_fp_set: Set[str] = set()
        self._last_content_sig: Optional[str] = None
        self._last_plain_sig: Optional[str] = None
        self._synthetic = 0

    # -- internal helpers (caller holds self._lock) -------------------------
    def _mark(self, kind: str, now: float) -> None:
        self.progress_seq += 1
        self.progress_kind = kind
        if now > self.last_progress_ts:
            self.last_progress_ts = now

    @staticmethod
    def _remember_done(order: Deque[str], members: Set[str], key: str) -> None:
        if key in members:
            return
        order.append(key)
        members.add(key)
        while len(order) > DONE_MEMORY_CAP:
            members.discard(order.popleft())

    def _clear_streak(self) -> None:
        self.repeated_fail_sig = None
        self._fail_tool_sig = None
        self.repeated_fail_count = 0
        self.loop_suspected = False

    def _delta(self, kind: str, text: Any, now: float, *, clear_streak: bool = True) -> bool:
        if isinstance(text, str) and text.strip():
            # Streamed tool-call arguments (toolcall_delta / input_json_delta)
            # pass clear_streak=False: re-streaming the args of the next
            # identical failing retry must not defeat loop detection.
            if clear_streak:
                self._clear_streak()
            self._mark(kind, now)
            return True
        return False

    def _content(self, content: Any, now: float) -> bool:
        text = _content_text(content)
        if not text:
            return False
        sig = _sig(text)
        if sig == self._last_content_sig:
            return False
        self._last_content_sig = sig
        self._clear_streak()
        self._mark('assistant_content', now)
        return True

    def _tool_start(self, call_id: Any, name: Any, args: Any, now: float, *, mark: bool = True) -> str:
        norm = str(name or 'tool').strip().lower() or 'tool'
        if call_id is None or call_id == '':
            self._synthetic += 1
            call_id = f'_anon:{self._synthetic}'
        key = str(call_id)
        if key in self.active_tools:
            return key
        args_sig = _sig(args)
        self.active_tools[key] = {'name': norm, 'started_at': now, 'last_update_at': now, 'sig': args_sig}
        # A retry of the exact call that keeps failing is not progress.
        retry = bool(self.repeated_fail_count) and self._fail_tool_sig == _sig(norm + '|' + args_sig)
        if mark and not retry:
            self._mark('tool_start', now)
        return key

    def _tool_update(self, call_id: Any, payload: Any, now: float) -> bool:
        if call_id is None:
            return False
        key = str(call_id)
        rec = self.active_tools.get(key)
        if rec is None or not _has_substance(payload):
            return False
        sig = _sig(payload)
        if self._tool_update_sig.get(key) == sig:
            return False
        self._tool_update_sig[key] = sig
        rec['last_update_at'] = now
        # Substantive output from a *different* call than the one that keeps
        # failing is genuine progress and clears a stale loop flag; output
        # from the identical failing retry does not.
        if self.repeated_fail_count and _sig(rec['name'] + '|' + rec['sig']) != self._fail_tool_sig:
            self._clear_streak()
        self._mark('tool_update', now)
        return True

    def _pop_tool(self, call_id: Any, name: Any = None) -> Optional[Dict[str, Any]]:
        if call_id is not None and call_id != '':
            key = str(call_id)
            if key not in self.active_tools:
                return None
        else:
            norm = str(name or '').strip().lower()
            candidates = [k for k, v in self.active_tools.items() if not norm or v['name'] == norm]
            if not candidates:
                return None
            key = candidates[0]
        self._tool_update_sig.pop(key, None)
        return self.active_tools.pop(key)

    def _tool_end(self, call_id: Any, name: Any, is_error: bool, error_payload: Any, now: float) -> bool:
        rec = self._pop_tool(call_id, name)
        if rec is None:
            return False
        if is_error:
            tool_sig = _sig(rec['name'] + '|' + rec['sig'])
            sig = _sig(tool_sig + '|' + _sig(error_payload, normalize=True, limit=400))
            if sig == self.repeated_fail_sig:
                self.repeated_fail_count += 1
            else:
                self.repeated_fail_sig, self._fail_tool_sig, self.repeated_fail_count = sig, tool_sig, 1
            if self.repeated_fail_count >= LOOP_REPEAT_THRESHOLD:
                self.loop_suspected = True
            return False
        self._clear_streak()
        self.last_successful_tool_ts = now
        self._mark('tool_complete', now)
        return True

    def _plain_mark(self, sig: str, now: float) -> bool:
        if sig == self._last_plain_sig:
            return False
        self._last_plain_sig = sig
        self._mark('stdout_line', now)
        return True

    # -- per-adapter feeds ----------------------------------------------------
    def _feed_pi(self, d: Dict[str, Any], now: float) -> bool:
        typ = d.get('type')
        if typ == 'message_update':
            ev = d.get('assistantMessageEvent')
            if isinstance(ev, dict):
                et = ev.get('type')
                if et == 'thinking_delta':
                    return self._delta('reasoning_delta', ev.get('delta'), now)
                if et == 'text_delta':
                    return self._delta('text_delta', ev.get('delta'), now)
                if et == 'toolcall_delta':
                    return self._delta('text_delta', ev.get('delta'), now, clear_streak=False)
                if isinstance(et, str) and et.endswith('_delta'):
                    return False
            msg = d.get('message')
            if isinstance(msg, dict) and msg.get('role', 'assistant') == 'assistant':
                return self._content(msg.get('content'), now)
            return False
        if typ in ('message_end', 'turn_end'):
            msg = d.get('message')
            if isinstance(msg, dict) and msg.get('role') == 'assistant':
                return self._content(msg.get('content'), now)
            return False
        if typ == 'tool_execution_start':
            self._tool_start(d.get('toolCallId'), d.get('toolName'), d.get('args'), now)
            return True
        if typ == 'tool_execution_update':
            payload = d.get('partialResult') if 'partialResult' in d else d.get('update')
            return self._tool_update(d.get('toolCallId'), payload, now)
        if typ == 'tool_execution_end':
            return self._tool_end(d.get('toolCallId'), d.get('toolName'), bool(d.get('isError')), d.get('result'), now)
        if typ in ('assistant', 'message'):
            msg = d.get('message') if isinstance(d.get('message'), dict) else d
            if msg.get('role', 'assistant') != 'assistant':
                return False
            content = msg.get('content')
            return self._content(msg.get('text') if content is None else content, now)
        return False

    def _feed_claude(self, d: Dict[str, Any], now: float) -> bool:
        typ = d.get('type')
        if typ == 'stream_event':
            ev = d.get('event')
            delta = ev.get('delta') if isinstance(ev, dict) else None
            if not isinstance(delta, dict):
                return False
            dt = delta.get('type')
            if dt == 'thinking_delta':
                return self._delta('reasoning_delta', delta.get('thinking'), now)
            if dt == 'text_delta':
                return self._delta('text_delta', delta.get('text'), now)
            if dt == 'input_json_delta':
                return self._delta('text_delta', delta.get('partial_json'), now, clear_streak=False)
            return False
        msg = d.get('message') if isinstance(d.get('message'), dict) else {}
        blocks = msg.get('content') if isinstance(msg.get('content'), list) else []
        if typ == 'assistant':
            progressed = self._content(blocks, now)
            for b in blocks:
                if isinstance(b, dict) and b.get('type') == 'tool_use':
                    self._tool_start(b.get('id'), b.get('name'), b.get('input'), now)
                    progressed = True
            return progressed
        if typ == 'user':
            progressed = False
            for b in blocks:
                if isinstance(b, dict) and b.get('type') == 'tool_result':
                    if self._tool_end(b.get('tool_use_id'), None, bool(b.get('is_error')), b.get('content'), now):
                        progressed = True
            return progressed
        return False

    def _feed_muse(self, d: Dict[str, Any], now: float) -> bool:
        pt, p = d.get('payload_type'), d.get('payload')
        if not isinstance(pt, str) or not isinstance(p, dict):
            return False
        ev = p.get('event') if isinstance(p.get('event'), dict) else {}
        if pt.endswith('.delta'):
            text = p.get('text') if 'text' in p else p.get('delta')
            kind = 'reasoning_delta' if ('reason' in pt or 'think' in pt) else 'text_delta'
            return self._delta(kind, text, now)
        if pt == 'task.lifecycle.proposed':
            tk = str(ev.get('task_kind') or '')
            # Internal reminder/system/model-turn proposals are not progress.
            if not tk or tk.startswith(('reminder.', 'system.', 'model.')):
                return False
            key = p.get('task_id') or ev.get('task_id') or ev.get('id') or tk
            self._tool_start(key, tk, ev.get('details') or ev.get('input') or ev.get('args'), now)
            return True
        if pt == 'task.lifecycle.completed':
            key = p.get('task_id') or ev.get('task_id') or ev.get('id') or ev.get('task_kind')
            if key is None:
                return False
            status = str(p.get('status') or ev.get('status') or '').strip().lower()
            failed = bool(p.get('is_error') or ev.get('is_error')) or status in ('failed', 'error')
            payload = p.get('error') or ev.get('error') or p.get('result') or ev.get('result')
            return self._tool_end(key, None, failed, payload, now)
        if pt == 'run.terminal.completed':
            return self._content(p.get('text'), now)
        return False

    def _feed_codex(self, d: Dict[str, Any], now: float) -> bool:
        typ = d.get('type')
        if typ not in ('item.started', 'item.updated', 'item.completed'):
            return False
        item = d.get('item')
        if not isinstance(item, dict):
            return False
        itype = str(item.get('type') or '')
        iid = item.get('id')
        done_key = str(iid) if iid is not None and iid != '' else None
        if done_key is not None and done_key in self._done_id_set:
            # Replay of an already-completed item: never fresh progress.
            return False
        if itype in ('agent_message', 'reasoning'):
            text = item.get('text')
            if not (isinstance(text, str) and text.strip()):
                return False
            key = done_key if done_key is not None else '_msg:' + itype
            sig = _sig(text)
            prev = self._item_sig.pop(key, None) if typ == 'item.completed' else self._item_sig.get(key)
            if typ == 'item.completed':
                fp = _sig(itype + '|' + sig)
                replayed = fp in self._done_fp_set
                if done_key is not None:
                    self._remember_done(self._done_ids, self._done_id_set, done_key)
                self._remember_done(self._done_fps, self._done_fp_set, fp)
                if replayed:
                    return False
            if prev == sig:
                return False
            if typ != 'item.completed':
                self._item_sig[key] = sig
            if itype == 'reasoning':
                kind = 'reasoning_delta'
            else:
                kind = 'assistant_content' if typ == 'item.completed' else 'text_delta'
            self._clear_streak()
            self._mark(kind, now)
            return True
        if itype not in _CODEX_TOOL_ITEMS:
            return False
        name = item.get('tool') or itype
        args = {k: item.get(k) for k in ('command', 'server', 'tool', 'arguments', 'query', 'changes') if k in item}
        if typ == 'item.started':
            self._tool_start(iid, name, args, now)
            return True
        if typ == 'item.updated':
            payload = item.get('aggregated_output') or item.get('output') or item.get('result')
            return self._tool_update(iid, payload, now)
        exit_code = item.get('exit_code')
        status = str(item.get('status') or '').strip().lower()
        failed = (status in ('failed', 'error', 'declined')
                  or (isinstance(exit_code, int) and not isinstance(exit_code, bool) and exit_code != 0)
                  or bool(item.get('error')))
        if iid is None or str(iid) not in self.active_tools:
            # Completed-only item: attribute the end without counting a start.
            iid = self._tool_start(iid, name, args, now, mark=False)
        out = item.get('aggregated_output')
        payload = {'exit_code': exit_code, 'error': item.get('error'),
                   'out': out[-400:] if isinstance(out, str) else None}
        if done_key is not None:
            self._remember_done(self._done_ids, self._done_id_set, done_key)
        return self._tool_end(iid, None, failed, payload, now)

    def _feed_agy(self, d: Dict[str, Any], now: float) -> bool:
        ev_name = d.get('event')
        if isinstance(ev_name, str) and ev_name.strip().lower() in ('init', 'step_update', 'result'):
            ev_low = ev_name.strip().lower()
            payload = d.get(ev_low)
            if not isinstance(payload, dict):
                return False
            if ev_low == 'step_update':
                stype = payload.get('step_type')
                sstate = str(payload.get('state') or '').strip().upper()
                if stype == 'tool':
                    tinfo = payload.get('tool_info') if isinstance(payload.get('tool_info'), dict) else {}
                    if not _agy_tool_has_identity(payload):
                        return False  # Empty tool envelope: never manufacture agy-tool:None progress.
                    tname = str(payload.get('tool_name') or tinfo.get('name') or 'tool')
                    tkey = (payload.get('tool_call_id') or payload.get('id') or payload.get('call_id')
                            or f"agy-tool:{payload.get('step_index')}")
                    if sstate == 'ACTIVE':
                        self._tool_start(tkey, tname,
                                         tinfo.get('parameters') or payload.get('parameters') or payload.get('input'), now)
                        return True
                    if sstate == 'DONE':
                        err = (bool(payload.get('is_error') or payload.get('isError'))
                               or str(payload.get('status') or '').strip().upper() in ('ERROR', 'FAILED'))
                        return self._tool_end(tkey, tname, err, payload.get('result') or payload.get('output'), now)
                if stype == 'agent_response':
                    if self._delta('text_delta', payload.get('text_delta'), now):
                        return True
                    if sstate == 'DONE':
                        return self._content(payload.get('text') or payload.get('response'), now)
            # init / result / user_input / system_message carry no fresh assistant progress.
            return False
        typ = d.get('type')
        if isinstance(typ, str):
            low = typ.strip().lower()
            if low in AGY_TOOL_START_TYPES:
                self._tool_start(d.get('id') or d.get('tool_call_id') or d.get('toolCallId') or d.get('name'),
                                 d.get('name') or d.get('tool') or d.get('toolName'),
                                 d.get('input') or d.get('args') or d.get('arguments'), now)
                return True
            if low in AGY_TOOL_END_TYPES:
                return self._tool_end(d.get('id') or d.get('tool_call_id') or d.get('toolCallId') or d.get('name'),
                                      d.get('name') or d.get('tool') or d.get('toolName'),
                                      bool(d.get('is_error') or d.get('isError')),
                                      d.get('result') or d.get('output'), now)
            if 'delta' in low or low in ('chunk', 'message_update', 'output'):
                delta = d.get('delta')
                chunk = ''
                if isinstance(delta, dict):
                    for key in ('text', 'content', 'value'):
                        if isinstance(delta.get(key), str) and delta[key]:
                            chunk = delta[key]
                            break
                elif isinstance(delta, str) and delta:
                    chunk = delta
                elif isinstance(d.get('text'), str) and d['text']:
                    chunk = d['text']
                return self._delta('text_delta', chunk, now)
            if low in AGY_FINAL_TYPES:
                return False
        if not _opaque_json_substantive(d):
            return False
        return self._plain_mark(_sig(d), now)

    # -- public API -----------------------------------------------------------
    def feed_json(self, backend: str, obj: Any, now: Optional[float] = None) -> bool:
        if not isinstance(obj, dict):
            return False
        now = time.monotonic() if now is None else float(now)
        kind = backend or self.backend
        with self._lock:
            if kind in ('pi', 'omp'):
                return self._feed_pi(obj, now)
            if kind == 'claude':
                return self._feed_claude(obj, now)
            if kind == 'muse':
                return self._feed_muse(obj, now)
            if kind == 'codex':
                return self._feed_codex(obj, now)
            if kind == 'agy':
                return self._feed_agy(obj, now)
            if not _opaque_json_substantive(obj):
                return False
            return self._plain_mark(_sig(obj), now)

    def feed_plain(self, line: Any, now: Optional[float] = None) -> bool:
        now = time.monotonic() if now is None else float(now)
        s = str(line or '').strip()
        if not s or _QUOTA_ERROR_RE.search(s) or _OPAQUE_NOISE_RE.match(s):
            return False
        if s.startswith('{'):
            try:
                obj = json.loads(s)
            except Exception:
                return False  # malformed / partial JSON fragment
            if isinstance(obj, dict) and not _opaque_json_substantive(obj):
                return False
        sig = _sig(s)
        with self._lock:
            return self._plain_mark(sig, now)

    def snapshot(self, now: Optional[float] = None) -> Dict[str, Any]:
        with self._lock:
            return {
                'at': time.monotonic() if now is None else float(now),
                'observability': self.observability,
                'last_progress_ts': self.last_progress_ts,
                'progress_seq': self.progress_seq,
                'progress_kind': self.progress_kind,
                'active_tools': {k: dict(v) for k, v in self.active_tools.items()},
                'last_successful_tool_ts': self.last_successful_tool_ts,
                'repeated_fail_sig': self.repeated_fail_sig,
                'repeated_fail_count': self.repeated_fail_count,
                'loop_suspected': self.loop_suspected,
            }


def resolve_stream_timeout_settings(backend: str, *, timeout: int, max_timeout: int = 0, extend_step: int = 0,
                                    active_window_sec: float = 0.0, silent_tool_window_sec: float = 180.0,
                                    timeout_mode: str = '', observability: str = '') -> Dict[str, Any]:
    """Validate and resolve runner timeout settings (raises ValueError)."""
    def num(name, value):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f'{name} must be a number')
        if not math.isfinite(value):
            raise ValueError(f'{name} must be finite')
        return value
    timeout = num('timeout', timeout)
    max_timeout = num('max_timeout', max_timeout)
    extend_step = num('extend_step', extend_step)
    active_window_sec = num('active_window_sec', active_window_sec)
    silent_tool_window_sec = num('silent_tool_window_sec', silent_tool_window_sec)
    if 0 < max_timeout < timeout:
        raise ValueError(f'max_timeout ({max_timeout}) must be >= timeout ({timeout})')
    if extend_step < 0:
        raise ValueError('extend_step must be >= 0 (0 = auto)')
    if active_window_sec < 0:
        raise ValueError('active_window_sec must be >= 0 (0 = auto)')
    if silent_tool_window_sec <= 0:
        raise ValueError('silent_tool_window_sec must be > 0')
    mode = str(timeout_mode or '').strip().lower()
    if mode not in ('', 'hard', 'dynamic'):
        raise ValueError(f'timeout_mode must be hard|dynamic, got {timeout_mode!r}')
    obs = str(observability or '').strip().lower()
    if obs not in ('', 'structured', 'opaque'):
        raise ValueError(f'observability must be structured|opaque, got {observability!r}')
    can_extend = max_timeout > timeout > 0
    if not mode:
        mode = 'dynamic' if can_extend else 'hard'
    base = float(timeout)
    maximum = float(max_timeout) if can_extend else base
    dynamic_enabled = maximum > base > 0 and mode != 'hard'
    if extend_step > 0:
        step = float(extend_step)
    else:
        step = float(max(60, min(180, int(timeout) // 3))) if timeout > 0 else 60.0
    if active_window_sec > 0:
        window = float(active_window_sec)
    else:
        window = min(90.0, base) if timeout > 0 else 90.0
    return {
        'base_timeout_s': base, 'max_timeout_s': maximum, 'dynamic_enabled': dynamic_enabled,
        'timeout_mode': 'dynamic' if dynamic_enabled else 'hard', 'requested_mode': mode,
        'extend_step_s': step, 'active_window_s': window,
        'silent_tool_window_s': float(silent_tool_window_sec),
        'observability': obs or ADAPTER_OBSERVABILITY.get(backend or 'generic', 'opaque'),
    }


def decide_timeout_extension(snap: Dict[str, Any], *, detected_at: float, start_ts: float,
                             deadline: Optional[float], max_deadline: Optional[float],
                             last_grant_progress_seq: int, timeout_extensions: int,
                             observability: str, active_window_sec: float, extend_step: float,
                             silent_tool_window_sec: float) -> Tuple[Optional[float], str]:
    """Return (next_deadline, reason) when an extension is earned, else (None, why_not)."""
    if deadline is None or max_deadline is None or deadline >= max_deadline:
        return None, 'max_cap'
    has_fresh = (snap['progress_seq'] > last_grant_progress_seq
                 and snap['last_progress_ts'] > start_ts
                 and (detected_at - snap['last_progress_ts']) <= active_window_sec)
    horizons = [t['started_at'] + silent_tool_window_sec for t in snap['active_tools'].values()]
    max_tool_horizon = max(horizons) if horizons else None
    credible_tool = max_tool_horizon is not None and detected_at < max_tool_horizon
    if observability == 'opaque':
        # Opaque adapters: only fresh output, and at most one extension step.
        if not has_fresh:
            return None, 'opaque_silent'
        if timeout_extensions >= 1:
            return None, 'opaque_cap'
    else:
        if snap['loop_suspected']:
            return None, 'loop_suspected'
        if not (has_fresh or credible_tool):
            return None, 'stalled'
    next_deadline = min(max_deadline, deadline + extend_step)
    if has_fresh:
        reason = 'progress:' + str(snap['progress_kind'])
    else:
        # A silent tool can never buy time past started_at + silent_tool_window.
        next_deadline = min(next_deadline, max_tool_horizon)
        reason = 'silent_tool'
    if next_deadline <= deadline:
        return None, 'no_headroom'
    return next_deadline, reason


def classify_timeout_exit(snap: Dict[str, Any], detected_at: float, start_ts: float,
                          silent_tool_window_sec: float) -> str:
    """Pre-teardown timeout diagnosis from ProgressTracker evidence."""
    if any(detected_at < t['started_at'] + silent_tool_window_sec for t in snap['active_tools'].values()):
        return 'timeout_in_tool'
    if (snap['last_progress_ts'] > start_ts and (detected_at - snap['last_progress_ts']) <= 60.0
            and not snap['loop_suspected']):
        if snap['progress_kind'] in ('text_delta', 'reasoning_delta', 'assistant_content'):
            return 'timeout_generating'
        return 'timeout_working'
    return 'timeout_stalled'


class StreamParser:
    def __init__(self, backend: str, start_ts: float, emit_fn, workspace: str = "", parser_kind: Optional[str] = None,
                 model_name: str = ""):
        self.backend = backend
        self.parser_kind = parser_kind or backend
        self.start_ts = start_ts
        self.emit = emit_fn
        self.workspace = workspace
        self.saw_json = False
        self.raw_lines: List[str] = []
        self.unparsed_lines: List[str] = []
        self.last_activity = "starting"
        self.last_emit_ts = start_ts
        self.last_activity_ts = start_ts
        self.step_count = 0
        self.steps: List[Dict[str, Any]] = []

        # Extracted final state
        self.final_text: Optional[str] = None
        self.delta_chunks: List[str] = []
        self.session_id: Optional[str] = None
        self.model_name: str = _valid_model_name(model_name)
        self.quota_summary: str = ""
        self.cost_usd: Optional[float] = None
        self.is_error: bool = False
        self.error_detail: str = ""
        self._muse_model_steps = 0
        self._agy_active_steps: Set[str] = set()
        self._step_by_key: Dict[str, Dict[str, Any]] = {}

    def _record_step(self, tool: str, target: str, *, step_key: Optional[str] = None) -> str:
        # Unkeyed steps close the previous running step; keyed (parallel) steps stay independent.
        if step_key is None and self.steps and self.steps[-1].get("state") == "running":
            self.steps[-1]["state"] = "done"
        self.step_count += 1
        pretty = _pretty_tool_name(tool)
        label = f"{pretty} {target}" if target else pretty
        elapsed = round(max(0.0, time.monotonic() - self.start_ts), 1)
        rec = {
            "n": self.step_count,
            "tool": pretty,
            "target": target,
            "at": elapsed,
            "state": "running",
            "dur_ms": None,
        }
        self.steps.append(rec)
        if step_key is not None:
            self._step_by_key[str(step_key)] = rec
        if len(self.steps) > 8:
            dropped = self.steps[:-8]
            self.steps = self.steps[-8:]
            for old in dropped:
                for k, v in list(self._step_by_key.items()):
                    if v is old:
                        del self._step_by_key[k]
        return label

    def _finish_step(self, step_key: str, *, is_error: bool = False, dur_ms: Optional[float] = None) -> None:
        rec = self._step_by_key.pop(str(step_key), None)
        if rec is not None and rec.get("state") == "running":
            rec["state"] = "error" if is_error else "done"
            rec["dur_ms"] = _finite_number(dur_ms)

    def _finish_last_step(self, *, is_error: bool = False, dur_ms: Optional[float] = None) -> None:
        if self.steps and self.steps[-1].get("state") == "running":
            self.steps[-1]["state"] = "error" if is_error else "done"
            self.steps[-1]["dur_ms"] = _finite_number(dur_ms)

    def _note(self, msg: str, activity: Optional[str] = None, *, raw_prefix: bool = False) -> None:
        now = time.monotonic()
        self.last_emit_ts = now
        self.last_activity_ts = now
        if activity:
            self.last_activity = activity
        if raw_prefix:
            self.emit(f"{msg}\n")
        else:
            self.emit(f"  {fmt_elapsed(now - self.start_ts):>6}  {msg}\n")

    def feed_line(self, raw_line: str) -> None:
        self.raw_lines.append(raw_line)
        s = raw_line.strip()
        if not s:
            return
        if not s.startswith("{"):
            self.unparsed_lines.append(raw_line)
            return
        try:
            obj = json.loads(s)
        except Exception:
            self.unparsed_lines.append(raw_line)
            return
        if not isinstance(obj, dict):
            self.unparsed_lines.append(raw_line)
            return

        matched = False
        if self.parser_kind == "claude":
            matched = self._handle_claude(obj)
        elif self.parser_kind in ("pi", "omp"):
            matched = self._handle_pi_omp(obj)
        elif self.parser_kind == "muse":
            matched = self._handle_muse(obj)
        elif self.parser_kind == "codex":
            matched = self._handle_codex(obj)
        elif self.parser_kind == "agy":
            matched = self._handle_agy(obj)
        if not matched:
            self.unparsed_lines.append(raw_line)

    def _handle_claude(self, d: Dict[str, Any]) -> bool:
        etype = d.get("type")
        if etype not in ("system", "assistant", "user", "result", "rate_limit_event", "stream_event"):
            # Single-shot `--output-format json` fallback (e.g. stub CLI)
            if "result" in d and ("session_id" in d or "is_error" in d):
                self.saw_json = True
                if d.get("session_id"):
                    self.session_id = str(d["session_id"]).strip()
                self.final_text = str(d.get("result") or "")
                if d.get("is_error"):
                    self.is_error = True
                    self.error_detail = self.final_text or self._claude_errors(d)
                else:
                    self.is_error = False
                    self.error_detail = ""
                return True
            return False

        self.saw_json = True
        if d.get("session_id") and not self.session_id:
            self.session_id = str(d["session_id"]).strip()

        if etype == "system" and d.get("subtype") == "init":
            self.model_name = _valid_model_name(d.get("model")) or self.model_name or "claude"
            self.last_activity = "thinking"
        elif etype == "assistant":
            msg = d.get("message") or {}
            self.model_name = _valid_model_name(msg.get("model")) or self.model_name
            blocks = msg.get("content") or []
            if isinstance(blocks, list):
                text_parts: List[str] = []
                for b in blocks:
                    if not isinstance(b, dict):
                        continue
                    btype = b.get("type")
                    if btype == "tool_use":
                        tname = str(b.get("name") or "tool")
                        arg_s = summarize_tool_args(b.get("input"), self.workspace)
                        label = self._record_step(tname, arg_s)
                        pretty = _pretty_tool_name(tname)
                        self._note(f"{pretty:<7} {arg_s}" if arg_s else pretty, activity=label)
                    elif btype == "text":
                        txt = b.get("text")
                        if isinstance(txt, str) and txt.strip():
                            text_parts.append(txt)
                if text_parts:
                    self.final_text = "\n".join(text_parts)
        elif etype == "user":
            msg = d.get("message") or {}
            blocks = msg.get("content") or []
            if isinstance(blocks, list):
                had_err = any(isinstance(b, dict) and b.get("is_error") for b in blocks)
                self._finish_last_step(is_error=had_err)
                if had_err:
                    self._note(f"tool error during {self.last_activity}")
        elif etype == "stream_event":
            event = d.get("event")
            nested = event.get("message") if isinstance(event, dict) else None
            if isinstance(nested, dict):
                self.model_name = _valid_model_name(nested.get("model")) or self.model_name
        elif etype == "result":
            if d.get("session_id"):
                self.session_id = str(d["session_id"]).strip()
            res_text = d.get("result")
            if isinstance(res_text, str) and res_text:
                self.final_text = res_text
            if d.get("is_error"):
                self.is_error = True
                err_extra = self._claude_errors(d)
                self.error_detail = str(res_text or err_extra or d.get("subtype") or "claude error")
            else:
                self.is_error = False
                self.error_detail = ""
            cost = _finite_number(d.get("total_cost_usd"))
            self.cost_usd = cost
            cost_s = f" · ${cost:.3f}" if cost is not None else ""
            icon = "✗" if self.is_error else "✓"
            self._note(f"{icon} done · {self.step_count} steps · {fmt_elapsed(time.monotonic() - self.start_ts)[1:]}{cost_s}", activity="done", raw_prefix=True)
        return True

    @staticmethod
    def _claude_errors(d: Dict[str, Any]) -> str:
        errs = d.get("errors")
        if isinstance(errs, list) and errs:
            return "; ".join(str(x) for x in errs if x)
        if isinstance(errs, str) and errs:
            return errs
        return ""

    def _handle_pi_omp(self, d: Dict[str, Any]) -> bool:
        etype = d.get("type")
        if not isinstance(etype, str):
            return False
        if etype not in (
            "session", "agent_start", "turn_start", "message_start", "message_update",
            "message_end", "tool_execution_start", "tool_execution_update",
            "tool_execution_end", "turn_end", "agent_end",
        ):
            return False

        self.saw_json = True
        if etype == "session" and isinstance(d.get("id"), str) and d["id"].strip():
            self.session_id = str(d["id"]).strip()
        elif etype == "tool_execution_start":
            tname = str(d.get("toolName") or "tool")
            arg_s = summarize_tool_args(d.get("args"), self.workspace)
            label = self._record_step(tname, arg_s)
            pretty = _pretty_tool_name(tname)
            self._note(f"{pretty:<7} {arg_s}" if arg_s else pretty, activity=label)
        elif etype == "tool_execution_end":
            tname = _pretty_tool_name(str(d.get("toolName") or "tool"))
            dur_ms = _finite_number(d.get("durationMs"))
            is_err = bool(d.get("isError"))
            self._finish_last_step(is_error=is_err, dur_ms=dur_ms)
            if is_err or (isinstance(dur_ms, (int, float)) and dur_ms >= 3000):
                dur_s = f" {dur_ms / 1000.0:.1f}s" if isinstance(dur_ms, (int, float)) else ""
                err_s = " ERROR" if is_err else ""
                self._note(f"{tname} finished{dur_s}{err_s}", activity="thinking")
            else:
                self.last_activity_ts = time.monotonic()
                self.last_activity = "thinking"
        elif etype in ("message_end", "turn_end"):
            msg = d.get("message") or {}
            if isinstance(msg, dict) and msg.get("role") == "assistant":
                self.model_name = _valid_model_name(msg.get("model")) or self.model_name
                content = msg.get("content") or []
                if isinstance(content, list):
                    texts = [
                        c.get("text")
                        for c in content
                        if isinstance(c, dict) and c.get("type") == "text" and isinstance(c.get("text"), str)
                    ]
                    joined = "".join(texts).strip()
                    if joined:
                        self.final_text = joined
                if msg.get("stopReason") == "error" or msg.get("errorMessage"):
                    self.is_error = True
                    self.error_detail = str(msg.get("errorMessage") or "assistant error")
                else:
                    # Later successful turn clears any prior transient retry error
                    self.is_error = False
                    self.error_detail = ""
        elif etype == "agent_end":
            icon = "✗" if self.is_error else "✓"
            self._note(f"{icon} done · {self.step_count} steps · {fmt_elapsed(time.monotonic() - self.start_ts)[1:]}", activity="done", raw_prefix=True)
        return True

    def _handle_muse(self, d: Dict[str, Any]) -> bool:
        pt = d.get("payload_type")
        p = d.get("payload")
        if not isinstance(pt, str) or not isinstance(p, dict):
            return False
        if "schema_version" not in d and not pt.startswith(("run.", "task.", "turn.", "session.", "runtime.")):
            return False

        self.saw_json = True
        if pt == "run.model.configured":
            self.model_name = _valid_model_name(p.get("model_id")) or self.model_name or "muse"
            self.last_activity = "thinking"
        elif pt == "task.lifecycle.proposed":
            ev = p.get("event") or {}
            tk = str(ev.get("task_kind") or "")
            if tk == "model.meta.response":
                self._muse_model_steps += 1
                self.last_activity = f"thinking (turn #{self._muse_model_steps})"
                self.last_activity_ts = time.monotonic()
            elif tk.startswith("reminder."):
                # Internal Muse reminder agent — ignore in user-facing step timeline
                self.last_activity_ts = time.monotonic()
            elif tk:
                arg_s = summarize_tool_args(ev.get("details") or ev.get("input") or ev.get("args"), self.workspace)
                label = self._record_step(tk, arg_s)
                pretty = _pretty_tool_name(tk)
                self._note(f"{pretty:<7} {arg_s}" if arg_s else pretty, activity=label)
        elif pt == "task.lifecycle.completed":
            self._finish_last_step(is_error=False)
        elif pt == "run.output.delta":
            txt = p.get("text")
            if isinstance(txt, str):
                self.delta_chunks.append(txt)
                # Update activity timestamp only; keep last_emit_ts so silence heartbeat still fires
                self.last_activity_ts = time.monotonic()
        elif pt == "run.usage":
            allow = p.get("allowance") or {}
            w5 = (allow.get("window") or {}).get("used_percent")
            wk = (allow.get("weekly") or {}).get("used_percent")
            if w5 is not None or wk is not None:
                self.quota_summary = f"5h={w5}% wk={wk}%"
        elif pt in ("run.terminal.completed", "run.terminal.failed", "run.terminal.cancelled"):
            txt = p.get("text")
            if isinstance(txt, str) and txt:
                self.final_text = txt
            elif self.delta_chunks:
                self.final_text = "".join(self.delta_chunks)
            term = str(p.get("terminal") or pt.split(".")[-1])
            if term != "completed":
                self.is_error = True
                self.error_detail = str(p.get("reason") or term)
            else:
                self.is_error = False
                self.error_detail = ""
            q_s = f" · {self.quota_summary}" if self.quota_summary else ""
            icon = "✗" if self.is_error else "✓"
            self._note(f"{icon} {term} · {self.step_count} steps · {fmt_elapsed(time.monotonic() - self.start_ts)[1:]}{q_s}", activity="done", raw_prefix=True)
        return True

    def _handle_codex(self, d: Dict[str, Any]) -> bool:
        etype = d.get("type")
        if etype not in CODEX_EVENT_TYPES:
            return False
        self.saw_json = True
        if etype in ("item.started", "item.completed"):
            item = d.get("item") or {}
            if not isinstance(item, dict):
                return True
            itype = str(item.get("type") or "")
            if etype == "item.started" and itype in ("command_execution", "mcp_tool_call", "file_change"):
                detail = _clip(item.get("command") or item.get("tool") or itype, 58)
                label = self._record_step(itype, detail)
                self._note(f"step #{self.step_count}: {label}", activity=label)
            elif etype == "item.completed" and itype in ("command_execution", "mcp_tool_call", "file_change"):
                self._finish_last_step(is_error=False)
            elif etype == "item.completed" and itype == "agent_message":
                txt = item.get("text")
                if isinstance(txt, str) and txt.strip():
                    self.final_text = txt
        elif etype == "error":
            self.is_error = True
            self.error_detail = str(d.get("message") or d.get("error") or "codex error")
        elif etype == "turn.failed":
            err = d.get("error")
            msg = err.get("message") if isinstance(err, dict) else (err or d.get("message"))
            self.is_error = True
            self.error_detail = str(msg or "codex turn failed")
        elif etype == "turn.completed":
            self.is_error = False
            self.error_detail = ""
        return True

    @staticmethod
    def _agy_text(d: Dict[str, Any]) -> str:
        for key in AGY_TEXT_KEYS:
            val = d.get(key)
            if isinstance(val, str) and val.strip():
                return val
        return ""

    @staticmethod
    def _agy_delta_text(d: Dict[str, Any]) -> str:
        delta = d.get("delta")
        if isinstance(delta, dict):
            for key in ("text", "content", "value"):
                val = delta.get(key)
                if isinstance(val, str) and val:
                    return val
        elif isinstance(delta, str) and delta:
            return delta
        val = d.get("text")
        return val if isinstance(val, str) and val else ""

    @staticmethod
    def _agy_error_text(d: Dict[str, Any]) -> str:
        err = d.get("error")
        if isinstance(err, dict):
            msg = err.get("message") or err.get("detail") or err.get("code")
            return str(msg) if msg else json.dumps(err, ensure_ascii=False)[:300]
        if isinstance(err, str) and err.strip():
            return err.strip()
        return ""

    def _agy_apply_status(self, d: Dict[str, Any]) -> None:
        status = d.get("status")
        failed = isinstance(status, str) and status.strip() and status.strip().upper() != "SUCCESS"
        err_text = self._agy_error_text(d)
        if failed or err_text or d.get("is_error"):
            self.is_error = True
            self.error_detail = err_text or self._agy_text(d) or str(status or "agy error")
        else:
            self.is_error = False
            self.error_detail = ""

    def _handle_agy(self, d: Dict[str, Any]) -> bool:
        for key in AGY_SESSION_KEYS:
            val = d.get(key)
            if isinstance(val, str) and val.strip():
                self.session_id = val.strip()
                break
        model = _valid_model_name(d.get("model"))
        if model:
            self.model_name = model
        ev_name = d.get("event")
        if isinstance(ev_name, str) and ev_name.strip().lower() in ("init", "step_update", "result"):
            ev_low = ev_name.strip().lower()
            payload = d.get(ev_low)
            if not isinstance(payload, dict):
                return False
            cid = payload.get("conversation_id")
            if isinstance(cid, str) and cid.strip():
                self.session_id = cid.strip()
            self.saw_json = True
            if ev_low == "init":
                self.model_name = _valid_model_name(payload.get("model")) or self.model_name
                self.last_activity = "thinking"
                self.last_activity_ts = time.monotonic()
                return True
            if ev_low == "step_update":
                self.model_name = _valid_model_name(payload.get("model")) or self.model_name
                stype = payload.get("step_type")
                sstate = str(payload.get("state") or "").strip().upper()
                if stype == "tool":
                    tinfo = payload.get("tool_info") if isinstance(payload.get("tool_info"), dict) else {}
                    if not _agy_tool_has_identity(payload):
                        return True  # Ignore empty tool envelopes; never close an unrelated running step.
                    tname = str(payload.get("tool_name") or tinfo.get("name") or "tool")
                    skey = str(payload.get("step_index") if payload.get("step_index") is not None
                               else payload.get("tool_call_id") or payload.get("id") or payload.get("call_id") or id(payload))
                    if sstate == "ACTIVE":
                        if skey not in self._agy_active_steps:
                            self._agy_active_steps.add(skey)
                            arg_s = summarize_tool_args(
                                tinfo.get("parameters") or payload.get("parameters") or payload.get("input"),
                                self.workspace)
                            label = self._record_step(tname, arg_s, step_key=skey)
                            pretty = _pretty_tool_name(tname)
                            self._note(f"{pretty:<7} {arg_s}" if arg_s else pretty, activity=label)
                        else:
                            self.last_activity_ts = time.monotonic()
                    elif sstate == "DONE":
                        self._agy_active_steps.discard(skey)
                        dur_s = _finite_number(payload.get("duration_seconds"))
                        err = (bool(payload.get("is_error") or payload.get("isError"))
                               or str(payload.get("status") or "").strip().upper() in ("ERROR", "FAILED"))
                        self._finish_step(skey, is_error=err,
                                          dur_ms=dur_s * 1000 if dur_s is not None else None)
                    return True
                if stype == "agent_response":
                    chunk = payload.get("text_delta")
                    if isinstance(chunk, str) and chunk:
                        self.delta_chunks.append(chunk)
                        self.last_activity_ts = time.monotonic()
                        self.last_activity = "responding"
                    if sstate == "DONE":
                        full = payload.get("text") or payload.get("response")
                        if isinstance(full, str) and full.strip():
                            self.final_text = full
                    return True
                # user_input / system_message / other step types: observed session, no assistant output.
                return True
            txt = self._agy_text(payload)
            if txt:
                self.final_text = txt
            elif self.delta_chunks:
                self.final_text = "".join(self.delta_chunks)
            self._finish_last_step(is_error=False)
            merged = dict(d)
            merged.update(payload)
            self._agy_apply_status(merged)
            icon = "✗" if self.is_error else "✓"
            self._note(f"{icon} done · {self.step_count} steps · {fmt_elapsed(time.monotonic() - self.start_ts)[1:]}", activity="done", raw_prefix=True)
            return True
        etype = d.get("type")
        if isinstance(etype, str):
            low = etype.strip().lower()
            if low in AGY_TOOL_START_TYPES:
                self.saw_json = True
                tname = str(d.get("name") or d.get("tool") or d.get("toolName") or "tool")
                arg_s = summarize_tool_args(
                    d.get("input") or d.get("args") or d.get("arguments"), self.workspace)
                label = self._record_step(tname, arg_s)
                pretty = _pretty_tool_name(tname)
                self._note(f"{pretty:<7} {arg_s}" if arg_s else pretty, activity=label)
                return True
            if low in AGY_TOOL_END_TYPES:
                self.saw_json = True
                self._finish_last_step(is_error=bool(d.get("is_error") or d.get("isError")))
                return True
            if "delta" in low or low in ("chunk", "message_update", "output"):
                chunk = self._agy_delta_text(d)
                if chunk:
                    self.saw_json = True
                    self.delta_chunks.append(chunk)
                    self.last_activity_ts = time.monotonic()
                    return True
            if low in AGY_FINAL_TYPES:
                self.saw_json = True
                txt = self._agy_text(d)
                if txt:
                    self.final_text = txt
                elif self.delta_chunks:
                    self.final_text = "".join(self.delta_chunks)
                self._finish_last_step(is_error=False)
                self._agy_apply_status(d)
                icon = "✗" if self.is_error else "✓"
                self._note(f"{icon} done · {self.step_count} steps · {fmt_elapsed(time.monotonic() - self.start_ts)[1:]}", activity="done", raw_prefix=True)
                return True
            # Unknown typed event: only claim it when it carries agy payload.
            if not any(k in d for k in AGY_TEXT_KEYS + AGY_SESSION_KEYS + ("usage", "stats", "status", "error")):
                return False
            self.saw_json = True
            txt = self._agy_text(d)
            if txt:
                self.final_text = txt
            self._agy_apply_status(d)
            return True
        # Untyped single-shot object: agy --output-format json.
        if not any(k in d for k in AGY_TEXT_KEYS + AGY_SESSION_KEYS + ("usage", "stats", "status", "error", "model")):
            return False
        self.saw_json = True
        txt = self._agy_text(d)
        if txt:
            self.final_text = txt
        self._agy_apply_status(d)
        return True

    def finalize_multiline(self) -> Optional[Dict[str, Any]]:
        """Recover pretty-printed or diagnostic-prefixed single-shot JSON from agy."""
        if self.parser_kind != "agy" or self.saw_json or not self.raw_lines:
            return None
        raw = "".join(self.raw_lines).strip()
        start = raw.find("{")
        if start < 0:
            return None
        try:
            obj = json.loads(raw[start:])
        except Exception:
            return None
        if not isinstance(obj, dict):
            return None
        if self._handle_agy(obj):
            self.unparsed_lines.clear()
            return obj
        return None

    def result_text(self) -> str:
        if self.saw_json:
            if self.final_text is not None:
                return self.final_text
            if self.delta_chunks:
                return "".join(self.delta_chunks)
            if self.unparsed_lines:
                return "".join(self.unparsed_lines)
            return ""
        return "".join(self.raw_lines)


def _group_alive(pgid: int) -> bool:
    return fleet_compat.process_group_alive(pgid)


def terminate_process_group(pgid: int, proc: subprocess.Popen, grace_sec: float = 2.0) -> None:
    """Ensure the entire child process group (leader + descendants) is terminated."""
    if _group_alive(pgid):
        try:
            fleet_compat.kill_process_group(pgid, force=False)
        except OSError:
            pass
    deadline = time.monotonic() + grace_sec
    while time.monotonic() < deadline:
        if proc.poll() is not None and not _group_alive(pgid):
            return
        time.sleep(0.05)
    if _group_alive(pgid):
        try:
            fleet_compat.kill_process_group(pgid, force=True)
        except OSError:
            pass
    try:
        proc.wait(timeout=2.0)
    except Exception:
        pass


def _atomic_write_json(path: str, data: Dict[str, Any]) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    _check_run_parents(path)
    os.makedirs(parent, mode=0o700, exist_ok=True)
    _check_run_parents(path)
    fd, tmp = tempfile.mkstemp(prefix=".worker.", suffix=".tmp", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(_json_safe(data), f, ensure_ascii=False, allow_nan=False)
            f.write("\n")
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def _prune_old_status_files(status_dir: str, max_age_sec: float = 6 * 3600.0) -> None:
    now = time.time()
    try:
        entries = os.listdir(status_dir)
    except OSError:
        return
    for name in entries:
        if not name.endswith(".json"):
            continue
        full = os.path.join(status_dir, name)
        try:
            st = os.lstat(full)
            if os.path.islink(full) or not os.path.isfile(full):
                continue
            if (now - st.st_mtime) < max_age_sec:
                continue
            with open(full, "r", encoding="utf-8") as stream:
                raw = json.load(stream)
            if not isinstance(raw, dict):
                continue
            native = (name.startswith('native-') or raw.get('adapter') == 'agy-native'
                      or raw.get('backend') == 'agy-native' or raw.get('kind') == 'native'
                      or bool(raw.get('native_kind')) or raw.get('telemetry_only') is True
                      or str(raw.get('id') or '').startswith('native-')
                      or str(raw.get('run_id') or '').startswith('native-'))
            alive = False
            if raw.get('state') == 'running' and not native:
                for pid in (raw.get('runner_pid'), raw.get('pid')):
                    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 1:
                        continue
                    try:
                        alive = fleet_compat.pid_alive(pid)
                    except (OSError, OverflowError):
                        pass
            if raw.get('state') != 'running' or (not native and not alive):
                os.unlink(full)
        except Exception:
            pass


def _append_live_log(live_log: str, line: str, max_bytes: int = 512 * 1024) -> None:
    try:
        if os.path.isfile(live_log) and os.path.getsize(live_log) > max_bytes:
            with open(live_log, "rb") as f:
                f.seek(-max_bytes // 2, os.SEEK_END)
                f.readline()
                tail = f.read()
            with open(live_log, "wb") as f:
                f.write(tail)
        ts = datetime.datetime.now().strftime("%H:%M:%S")
        with open(live_log, "a", encoding="utf-8") as f:
            f.write(f"{ts} {line}")
            if not line.endswith("\n"):
                f.write("\n")
    except OSError:
        pass


def _result_preview(text: str, max_lines: int = 2, max_chars: int = 160) -> str:
    if not text:
        return ""
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    joined = " | ".join(lines[:max_lines])
    return _clip(joined, max_chars)


def _bounded_attribution(value: Any) -> str:
    if not isinstance(value, str):
        return ''
    return ''.join(ch for ch in value.strip() if ch.isprintable())[:128]


def _status_attribution(run_id: str = '') -> Dict[str, str]:
    """Bounded non-PII run/parent/workflow IDs for live worker status snapshots."""
    parent = (os.environ.get('AGY_PARENT_CONV_ID')
              or os.environ.get('ANTIGRAVITY_CONVERSATION_ID') or '')
    return {
        'run_id': _bounded_attribution(run_id) or _bounded_attribution(os.environ.get('AGY_RUN_ID')),
        'parent_conv_id': _bounded_attribution(parent),
        'workflow_id': _bounded_attribution(os.environ.get('AGY_WORKFLOW_ID')),
    }


def run_streamed(
    backend: str,
    cmd: List[str],
    out_path: str,
    err_path: str,
    *,
    parser_kind: Optional[str] = None,
    sid_out: Optional[str] = None,
    timeout: int = 600,
    heartbeat_sec: float = 45.0,
    status_dir: Optional[str] = None,
    live_log: Optional[str] = None,
    model_label: str = "",
    workspace_label: str = "",
    mode_label: str = "",
    task_label: str = "",
    run_id: str = "",
    trace_out: Optional[str] = None,
    stream_gz: Optional[str] = None,
    summary_out: Optional[str] = None,
    agy_resume: bool = False,
    expected_sid: str = '',
    transcript_cursor=None,
    max_timeout: int = 0,
    extend_step: int = 0,
    active_window_sec: float = 0.0,
    silent_tool_window_sec: float = 180.0,
    timeout_mode: str = "",
    observability: str = "",
) -> int:
    model_label = _valid_model_name(model_label)
    progress_key = parser_kind or backend
    settings = resolve_stream_timeout_settings(
        progress_key, timeout=timeout, max_timeout=max_timeout, extend_step=extend_step,
        active_window_sec=active_window_sec, silent_tool_window_sec=silent_tool_window_sec,
        timeout_mode=timeout_mode, observability=observability,
    )
    start_ts = time.monotonic()
    B = settings['base_timeout_s']
    M = settings['max_timeout_s']
    dynamic_enabled = settings['dynamic_enabled']
    eff_step = settings['extend_step_s']
    eff_active_window = settings['active_window_s']
    eff_silent_tool_window = settings['silent_tool_window_s']
    eff_obs = settings['observability']
    deadline = (start_ts + B) if timeout > 0 else None
    max_deadline = (start_ts + M) if timeout > 0 else None
    last_grant_progress_seq = 0
    timeout_extensions = 0
    extended_s = 0.0
    execution_elapsed_s: Optional[float] = None
    stop_reason = 'completed'
    pre_timeout_snap: Optional[Dict[str, Any]] = None
    pre_timeout_exit_class: Optional[str] = None
    timed_out = False
    progress = ProgressTracker(start_ts, progress_key, eff_obs)
    censor_elapsed_s = None
    started_wall = time.time()
    emit_lock = threading.Lock()
    status_lock = threading.Lock()
    terminal_status_written = [False]
    runner_pid = os.getpid()
    runner_script = os.path.realpath(os.path.abspath(__file__))
    runner_start_token = fleet_compat.process_identity(runner_pid)[1]
    runner_lstart = (runner_start_token[3:]
                     if runner_start_token and runner_start_token.startswith("ps:") else None)
    runner_started_at: Any = runner_lstart if runner_lstart else started_wall
    status_file = os.path.join(os.path.expanduser(status_dir), f"{runner_pid}.json") if status_dir else None
    if status_dir:
        _prune_old_status_files(os.path.expanduser(status_dir))

    child_pid_box: List[Optional[int]] = [None]
    child_start_token_box: List[Optional[str]] = [None]
    parser_box: List[Optional[StreamParser]] = [None]

    def write_status(state: str, exit_code: Optional[int] = None, preview: str = "") -> None:
        if not status_file:
            return
        with status_lock:
            if state == "running" and terminal_status_written[0]:
                return
            if state != "running":
                terminal_status_written[0] = True
            p = parser_box[0]
            steps_copy = list(p.steps) if p else []
            if state != "running" and steps_copy and steps_copy[-1].get("state") == "running":
                steps_copy[-1] = dict(steps_copy[-1], state="done" if state == "done" else "error")
            rec = {
                "runner_pid": runner_pid,
                "pid": runner_pid,
                "process_start_token": runner_start_token,
                "child_pid": child_pid_box[0],
                "child_start_token": child_start_token_box[0],
                "pgid": child_pid_box[0],
                "killable": True,
                "kind": "external",
                "runner_script": runner_script,
                "runner_lstart": runner_lstart,
                "runner_cmd": "agent-stream",
                "runner_started_at": runner_started_at,
                "backend": backend,
                "model": (_valid_model_name(p.model_name) if p else "") or model_label or backend,
                "workspace": workspace_label,
                "mode": mode_label,
                "task": _clip(task_label, 90),
                "state": state,
                "started_at": started_wall,
                "updated_at": time.time(),
                "step_count": p.step_count if p else 0,
                "steps": steps_copy,
                "last_activity": p.last_activity if p else "starting",
                "result_preview": preview,
                "quota": p.quota_summary if p else "",
                "cost_usd": p.cost_usd if p else None,
                "exit_code": exit_code,
                "timeout_s": round(deadline - start_ts, 3) if deadline is not None else None,
                "base_timeout_s": B if timeout > 0 else None,
                "max_timeout_s": M if timeout > 0 else None,
                "timeout_mode": "dynamic" if dynamic_enabled else "hard",
                "timeout_extensions": int(timeout_extensions),
                "extended_s": round(float(extended_s), 3),
                **_status_attribution(run_id),
            }
            try:
                _atomic_write_json(status_file, rec)
            except Exception:
                pass

    def emit(msg: str) -> None:
        with emit_lock:
            try:
                sys.stderr.write(msg)
                sys.stderr.flush()
            except OSError:
                pass
            if live_log:
                _append_live_log(live_log, f"[pid={runner_pid}] {msg}")
            write_status("running")

    parser = StreamParser(backend, start_ts, emit, workspace=workspace_label, parser_kind=parser_kind,
                          model_name=model_label)
    parser_box[0] = parser
    trace = raw_file = raw_gz = None
    if trace_out:
        try:
            trace = private_open(trace_out)
        except Exception:
            pass
    telemetry = Telemetry(parser_kind or backend, start_ts, model_label, trace,
                          agy_resume=agy_resume, expected_sid=expected_sid, transcript_cursor=transcript_cursor)

    def disable_raw():
        nonlocal raw_file, raw_gz
        gz, raw = raw_gz, raw_file
        raw_file = raw_gz = None
        _close_sink(gz)
        _close_sink(raw)

    if stream_gz:
        try:
            raw_file = private_open(stream_gz, 'wb')
            raw_gz = gzip.GzipFile(fileobj=raw_file, mode='wb')
        except Exception:
            disable_raw()
        try:
            prune_runs(stream_gz)
        except Exception:
            pass

    def write_summary(rc):
        if not summary_out:
            return
        try:
            summary = telemetry.summary(rc, parser)
            if timed_out and pre_timeout_exit_class:
                summary['exit_class'] = pre_timeout_exit_class
            final_snap = pre_timeout_snap if pre_timeout_snap is not None else progress.snapshot()
            stop_ts = (start_ts + execution_elapsed_s) if execution_elapsed_s is not None else time.monotonic()
            summary['timing'].update(
                timeout_policy_version=1,
                timeout_mode='dynamic' if dynamic_enabled else 'hard',
                base_timeout_s=float(timeout) if timeout > 0 else None,
                max_timeout_s=float(M) if timeout > 0 else None,
                timeout_budget_s=round(float(deadline - start_ts), 3) if (timeout > 0 and deadline is not None) else None,
                timeout_extensions=int(timeout_extensions),
                extended_s=round(float(extended_s), 3),
                execution_elapsed_s=round(float(execution_elapsed_s), 3) if execution_elapsed_s is not None else None,
                extra_occupied_s=(round(max(0.0, float(execution_elapsed_s) - float(timeout)), 3)
                                  if (execution_elapsed_s is not None and timeout > 0) else 0.0),
                censor_elapsed_s=censor_elapsed_s,
                last_progress_age_s=round(max(0.0, stop_ts - final_snap['last_progress_ts']), 3),
                observability=eff_obs,
                stop_reason=stop_reason,
            )
            if rc and rc != 142 and rc not in _QUOTA_EXCLUDED_EXIT_CODES and summary['exit_class'] != 'killed':
                try:
                    with open(err_path, encoding='utf-8', errors='replace') as ef:
                        error_text = ef.read()
                    if _QUOTA_ERROR_RE.search(error_text):
                        summary['exit_class'] = 'quota'
                    elif rc != 127 and summary['exit_class'] == 'error':
                        if _AUTH_ERROR_RE.search(error_text):
                            summary['exit_class'] = 'auth_error'
                        elif _NETWORK_ERROR_RE.search(error_text):
                            summary['exit_class'] = 'network'
                except Exception:
                    pass
            summary['run_id'] = run_id
            _atomic_write_json(summary_out, summary)
        except Exception:
            pass
    stop_hb = threading.Event()
    # Watchdog -> announcer hand-off. The watchdog only appends here (O(1),
    # lock-free in CPython) and never touches emit_lock, stderr, the trace
    # sink or the status file itself, so a blocked stderr pipe can never
    # delay deadline/max_deadline enforcement.
    # Announcer queue decouples startup & watchdog announcements from stderr/lock I/O.
    announce_q: Deque[Tuple[Optional[Dict[str, Any]], str]] = collections.deque(maxlen=32)
    announce_evt = threading.Event()
    received_sig: List[int] = []
    reader_errors: List[str] = []

    if IS_WINDOWS:
        cmd = fleet_compat.resolve_windows_command(cmd)
    try:
        proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            stdin=subprocess.DEVNULL, **fleet_compat.process_group_popen_kwargs(),
        )
    except OSError as exc:
        disable_raw()
        _close_sink(telemetry.trace)
        with open(err_path, 'w', encoding='utf-8') as ef:
            ef.write(str(exc) + '\n')
        with open(out_path, 'w', encoding='utf-8'):
            pass
        stop_reason = 'spawn_failed'
        write_summary(127)
        write_status('error', exit_code=127)
        return 127
    pgid = proc.pid
    child_pid_box[0] = pgid
    win_job = fleet_compat.assign_process_to_job(proc) if IS_WINDOWS else None
    try:
        child_start_token_box[0] = fleet_compat.process_identity(proc.pid)[1]
    except Exception:
        child_start_token_box[0] = None
    ws_short = _shorten_path(workspace_label) if workspace_label else ""
    m_short = _short_model(model_label) or backend
    goal_s = f'  "{_clip(task_label, 52)}"' if task_label else ""
    mode_s = f" ({mode_label})" if mode_label else ""
    ws_s = f"  {ws_short}" if ws_short else ""
    announce_q.append((None, f"▸ {backend} · {m_short}{mode_s}{ws_s}{goal_s}\n"))
    announce_evt.set()

    has_term = hasattr(signal, 'SIGTERM')
    has_int = hasattr(signal, 'SIGINT')
    prev_term = signal.getsignal(signal.SIGTERM) if has_term else None
    prev_int = signal.getsignal(signal.SIGINT) if has_int else None

    def _on_signal(signum, _frame):
        if not received_sig:
            received_sig.append(signum)
            try:
                fleet_compat.kill_process_group(pgid, force=False)
            except OSError:
                pass

    if has_term:
        signal.signal(signal.SIGTERM, _on_signal)
    if has_int:
        signal.signal(signal.SIGINT, _on_signal)

    def read_stdout() -> None:
        assert proc.stdout is not None
        try:
            for raw in iter(proc.stdout.readline, b""):
                if raw_gz is not None:
                    try:
                        raw_gz.write(raw)
                        raw_gz.flush()
                    except Exception:
                        disable_raw()
                line = raw.decode("utf-8", errors="replace")
                line_ts = time.monotonic()
                telemetry.last_ts = line_ts
                if telemetry.boot_ms is None:
                    telemetry.boot_ms = int((telemetry.last_ts - start_ts) * 1000)
                if line.strip() and not line.lstrip().startswith('{'):
                    telemetry.saw_text = True
                    if telemetry.ttft_ms is None:
                        telemetry.ttft_ms = telemetry.boot_ms
                obj = None
                try:
                    parsed = json.loads(line)
                    if isinstance(parsed, dict):
                        obj = parsed
                        telemetry.feed(obj)
                except Exception as exc:
                    if line.lstrip().startswith('{'):
                        reader_errors.append(f'telemetry parse error: {exc}')
                try:
                    if progress.observability == 'structured':
                        if obj is not None:
                            progress.feed_json(progress_key, obj, line_ts)
                    else:
                        progress.feed_plain(line, line_ts)
                except Exception as exc:
                    reader_errors.append(f'progress tracker error: {exc}')
                try:
                    parser.feed_line(line)
                except Exception as exc:
                    reader_errors.append(f"stdout parse error: {exc}")
        finally:
            try:
                proc.stdout.close()
            except OSError:
                pass

    def read_stderr() -> None:
        assert proc.stderr is not None
        try:
            with open(err_path, "wb") as ef:
                while True:
                    chunk = proc.stderr.read(4096)
                    if not chunk:
                        break
                    ef.write(chunk)
                    ef.flush()
        finally:
            try:
                proc.stderr.close()
            except OSError:
                pass

    def heartbeat_loop() -> None:
        if heartbeat_sec <= 0:
            return
        while not stop_hb.wait(min(5.0, heartbeat_sec)):
            if proc.poll() is not None:
                break
            now = time.monotonic()
            if (now - parser.last_emit_ts) >= heartbeat_sec:
                parser.last_emit_ts = now
                emit(f"  {fmt_elapsed(now - start_ts):>6}  …       {parser.last_activity}\n")

    def announcer_loop() -> None:
        # Runs regardless of heartbeat_sec (self-tests use 0): drains watchdog
        # announcements and performs the potentially blocking trace/stderr/
        # status I/O off the watchdog thread. emit() also refreshes status JSON.
        while True:
            announce_evt.wait()
            announce_evt.clear()
            while True:
                try:
                    rec, msg = announce_q.popleft()
                except IndexError:
                    break
                if rec is not None:
                    try:
                        telemetry.emit(rec)
                    except Exception:
                        pass
                try:
                    emit(msg)
                except Exception:
                    pass
            if stop_hb.is_set() and not announce_q:
                return

    t_out = threading.Thread(target=read_stdout, daemon=True)
    t_err = threading.Thread(target=read_stderr, daemon=True)
    t_hb = threading.Thread(target=heartbeat_loop, daemon=True)
    t_ann = threading.Thread(target=announcer_loop, daemon=True)
    t_out.start()
    t_err.start()
    t_hb.start()
    t_ann.start()

    rc = 1
    try:
        while True:
            if received_sig:
                if execution_elapsed_s is None:
                    execution_elapsed_s = float(time.monotonic() - start_ts)
                stop_reason = 'signal'
                terminate_process_group(pgid, proc, grace_sec=2.0)
                rc = 128 + received_sig[0]
                break
            polled = proc.poll()
            if polled is not None:
                # Natural exit: capture occupancy before teardown/joins.
                execution_elapsed_s = float(time.monotonic() - start_ts)
                rc = _normalize_exit_rc(polled)
                break
            detected_at = time.monotonic()
            if deadline is not None and detected_at >= deadline:
                if dynamic_enabled and deadline < max_deadline:
                    snap = progress.snapshot(detected_at)
                    next_deadline, reason = decide_timeout_extension(
                        snap, detected_at=detected_at, start_ts=start_ts, deadline=deadline,
                        max_deadline=max_deadline, last_grant_progress_seq=last_grant_progress_seq,
                        timeout_extensions=timeout_extensions, observability=eff_obs,
                        active_window_sec=eff_active_window, extend_step=eff_step,
                        silent_tool_window_sec=eff_silent_tool_window,
                    )
                    if next_deadline is not None and next_deadline > deadline:
                        added = next_deadline - deadline
                        deadline = next_deadline
                        last_grant_progress_seq = snap['progress_seq']
                        timeout_extensions += 1
                        extended_s += added
                        # Non-blocking hand-off; announcer_loop does the I/O.
                        announce_q.append((
                            {'ev': 'timeout_extend', 'at_s': round(detected_at - start_ts, 3),
                             'added_s': round(added, 3), 'new_budget_s': round(deadline - start_ts, 3),
                             'ext_num': timeout_extensions, 'reason': reason},
                            f"  {fmt_elapsed(detected_at - start_ts):>6}  ⏱       extended +{int(round(added))}s -> "
                            f"{int(round(deadline - start_ts))}s ({reason}, ext #{timeout_extensions})\n",
                        ))
                        announce_evt.set()
                        continue
                censor_elapsed_s = float(detected_at - start_ts)
                execution_elapsed_s = censor_elapsed_s
                pre_timeout_snap = progress.snapshot(detected_at)
                if not dynamic_enabled:
                    stop_reason = 'timeout_hard'
                elif deadline >= max_deadline:
                    stop_reason = 'timeout_max_cap'
                elif pre_timeout_snap['loop_suspected']:
                    stop_reason = 'timeout_loop_suppressed'
                else:
                    stop_reason = 'timeout_stalled'
                pre_timeout_exit_class = classify_timeout_exit(
                    pre_timeout_snap, detected_at, start_ts, eff_silent_tool_window)
                timed_out = True
                terminate_process_group(pgid, proc, grace_sec=2.0)
                rc = 142
                break
            time.sleep(0.05)
    finally:
        stop_hb.set()
        announce_evt.set()  # wake announcer for its final drain + exit
        # On Windows terminate/close the Job Object so zero descendants survive on
        # timeout, signal, or natural exit, then fall back to group termination.
        if win_job is not None:
            try:
                fleet_compat.terminate_job(win_job)
            except Exception:
                pass
        # Always guarantee no orphaned descendants remain in the child process group
        if _group_alive(pgid):
            terminate_process_group(pgid, proc, grace_sec=2.0)
        if IS_WINDOWS and proc.poll() is None:
            try:
                proc.wait(timeout=5)
            except Exception:
                pass
        t_out.join(timeout=5.0)
        t_err.join(timeout=5.0)
        # Bounded: flush pending announcements (incl. trace records) before the
        # trace sink is closed, but never hang teardown on a stuck stderr pipe.
        t_ann.join(timeout=2.0)
        if has_term:
            signal.signal(signal.SIGTERM, prev_term)
        if has_int:
            signal.signal(signal.SIGINT, prev_int)

    multi_obj = parser.finalize_multiline()
    if multi_obj is not None:
        telemetry.feed(multi_obj)
        reader_errors = [e for e in reader_errors if not e.startswith("telemetry parse error:")]

    text = parser.result_text()
    with open(out_path, "w", encoding="utf-8") as of:
        of.write(text)
        if text and not text.endswith("\n"):
            of.write("\n")

    if sid_out and parser.session_id:
        with open(sid_out, "w", encoding="utf-8") as sf:
            sf.write(parser.session_id)

    if reader_errors:
        with open(err_path, "a", encoding="utf-8") as ef:
            for e in reader_errors[:5]:
                ef.write(f"agent-stream: {e}\n")

    if not timed_out and not received_sig and parser.is_error:
        with open(err_path, "a", encoding="utf-8") as ef:
            ef.write(f"agent-stream: {backend} returned error: {parser.error_detail}\n")
        if rc == 0:
            rc = 1

    disable_raw()
    _close_sink(telemetry.trace)
    write_summary(rc)

    final_state = "done" if rc == 0 else ("timeout" if timed_out else ("killed" if received_sig else "error"))
    preview = _result_preview(text) if rc == 0 else _clip(parser.error_detail or final_state, 120)
    write_status(final_state, exit_code=rc, preview=preview)
    return rc


def run_self_tests(quick: bool = False, pattern: str = "") -> int:
    tests: List[Tuple[str, bool]] = []
    logs: List[str] = []
    skipped_slow = 0
    pat_l = (pattern or "").lower()

    def _need(*names: str, slow: bool = False) -> bool:
        nonlocal skipped_slow
        matched = [n for n in names if not pat_l or pat_l in n.lower()]
        if not matched:
            return False
        if slow and quick:
            skipped_slow += len(matched)
            return False
        return True

    def cap(msg: str) -> None:
        logs.append(msg)

    with tempfile.TemporaryDirectory() as status_dir:
        for name, rec in {
                'dead.json': {'state': 'running', 'runner_pid': 999999999},
                'live.json': {'state': 'running', 'runner_pid': os.getpid()},
                'native-child.json': {'state': 'running', 'kind': 'native'},
                'done.json': {'state': 'done'},
                'fresh.json': {'state': 'running', 'runner_pid': 999999999}}.items():
            path = os.path.join(status_dir, name)
            with open(path, 'w') as stream:
                json.dump(rec, stream)
            if name != 'fresh.json':
                os.utime(path, (time.time() - 7 * 3600,) * 2)
        _prune_old_status_files(status_dir)
        tests.append(('old dead-PID external running snapshots are pruned; live/native/fresh snapshots survive',
                      set(os.listdir(status_dir)) == {'live.json', 'native-child.json', 'fresh.json'}))

    # 1. Claude stream-json + multi-text block + errors extraction
    logs.clear()
    pc = StreamParser("claude", time.monotonic(), cap)
    for ln in [
        json.dumps({"type": "system", "subtype": "init", "session_id": "sid-c1", "model": "claude-opus-5-5"}),
        json.dumps({"type": "assistant", "message": {"content": [{"type": "tool_use", "name": "Edit", "input": {"file_path": "colab-web.py"}}, {"type": "text", "text": "Part A"}, {"type": "text", "text": "Part B"}]}}),
        json.dumps({"type": "result", "subtype": "success", "is_error": False, "session_id": "sid-c1", "result": "FIXED_OK", "total_cost_usd": 0.123}),
    ]:
        pc.feed_line(ln + "\n")
    tests.append((
        "claude stream extracts tool progress, sid, and final text",
        pc.session_id == "sid-c1" and pc.result_text() == "FIXED_OK" and any("Edit" in m and "colab-web.py" in m for m in logs),
    ))

    pc_err = StreamParser("claude", time.monotonic(), cap)
    pc_err.feed_line(json.dumps({"type": "result", "is_error": True, "errors": ["HTTP 429 rate limit exceeded"]}) + "\n")
    tests.append((
        "claude error result extracts errors[] details",
        pc_err.is_error and "429" in pc_err.error_detail,
    ))

    tests.append(('model names reject blank/non-string and angle-bracket placeholders',
                  all(_valid_model_name(value) == '' for value in (
                      None, 42, False, {}, '', '  ', '<synthetic>', ' <SyNtHeTiC> ', '<unknown>'))
                  and _valid_model_name(' claude-opus-5-5 ') == 'claude-opus-5-5'))
    real_frame = dict(type='assistant', message=dict(id='real-model', model='claude-opus-5-5',
        content=[dict(type='text', text='REAL_TURN')], usage=dict(input_tokens=100, output_tokens=10)))
    synthetic_frame = dict(type='assistant', message=dict(id='quota-frame', model='<synthetic>',
        content=[dict(type='text', text="You've hit your 5-hour limit")],
        usage=dict(input_tokens=0, output_tokens=0)))
    quota_result = dict(type='result', is_error=True, result="You've hit your 5-hour limit")
    model_cases = (
        ('real turns then synthetic quota', [real_frame, synthetic_frame, quota_result], '', 'claude-opus-5-5'),
        ('synthetic-only quota', [synthetic_frame, quota_result], '', ''),
        ('synthetic-only with configured fallback', [synthetic_frame, quota_result], 'opus', 'opus'),
    )
    for name, frames, configured, expected in model_cases:
        parser = StreamParser('claude', time.monotonic(), cap)
        telemetry = Telemetry('claude', time.monotonic(), model=configured)
        for frame in frames:
            parser.feed_line(json.dumps(frame) + '\n')
            telemetry.feed(frame)
        summary = telemetry.summary(1, parser)
        tests.append((name + ' preserves real/fallback summary and trace model names',
                      summary['model_resolved'] == expected and summary['exit_class'] == 'quota'
                      and parser.model_name == ('claude-opus-5-5' if frames[0] is real_frame else '')
                      and all(turn['model'] == expected for turn in telemetry.turns.values())))
    configured_parser = StreamParser('claude', time.monotonic(), cap, model_name=' opus ')
    configured_telemetry = Telemetry('claude', time.monotonic(), model=' opus ')
    synthetic_init = dict(type='system', subtype='init', model='<synthetic>')
    configured_parser.feed_line(json.dumps(synthetic_init) + '\n')
    configured_telemetry.feed(synthetic_init)
    tests.append(('configured opus survives synthetic Claude init in parser and summary',
                  configured_parser.model_name == 'opus' and configured_telemetry.model == 'opus'
                  and configured_telemetry.summary(1, configured_parser)['model_resolved'] == 'opus'))
    nested_parser = StreamParser('claude', time.monotonic(), cap, model_name='opus')
    nested_telemetry = Telemetry('claude', time.monotonic(), model='opus')
    message_start = dict(type='stream_event', event=dict(type='message_start',
                         message=dict(model='claude-sonnet-4-5')))
    nested_parser.feed_line(json.dumps(message_start) + '\n')
    nested_telemetry.feed(message_start)
    tests.append(('Claude stream_event message_start captures nested real model evidence',
                  nested_parser.model_name == 'claude-sonnet-4-5'
                  and nested_telemetry.model == 'claude-sonnet-4-5'
                  and nested_telemetry.summary(0, nested_parser)['model_resolved'] == 'claude-sonnet-4-5'))
    invalid_configured = StreamParser('claude', time.monotonic(), cap, model_name=' <synthetic> ')
    tests.append(('configured model labels are trimmed and placeholders rejected at parser entry',
                  invalid_configured.model_name == ''))
    dirty_parser = StreamParser('claude', time.monotonic(), cap)
    dirty_parser.model_name = '<synthetic>'
    dirty_telemetry = Telemetry('claude', time.monotonic(), model='<synthetic>')
    dirty_telemetry.model = '<unknown>'
    tests.append(('summary defensively sanitizes both telemetry and parser model fallbacks',
                  dirty_telemetry.summary(1, dirty_parser)['model_resolved'] == ''))
    for backend, frames in (
            ('muse', [dict(schema_version=1, payload_type='run.model.configured', payload=dict(model_id=model))
                      for model in ('muse-real', ' <SYNTHETIC> ')]),
            ('agy', [dict(model=model, response='OK', status='SUCCESS')
                     for model in ('gemini-4-neon', '<synthetic>')])):
        parser = StreamParser(backend, time.monotonic(), cap)
        telemetry = Telemetry(backend, time.monotonic())
        for frame in frames:
            parser.feed_line(json.dumps(frame) + '\n')
            telemetry.feed(frame)
        expected = 'muse-real' if backend == 'muse' else 'gemini-4-neon'
        tests.append((backend + ' model updates ignore synthetic placeholders',
                      parser.model_name == expected and telemetry.model == expected))
    agy_guard = Telemetry('agy', time.monotonic())
    agy_guard.feed({'conversation_id': 'cid-guard', 'model': 'gemini-4-neon', 'response': 'REAL',
                    'status': 'SUCCESS', 'usage': {'prompt_tokens': 40, 'completion_tokens': 10}})
    agy_guard.feed({'type': 'result', 'conversation_id': 'cid-guard', 'model': '<synthetic>',
                    'response': 'QUOTA', 'status': 'SUCCESS', 'usage': {}})
    agy_empty = Telemetry('agy', time.monotonic())
    agy_empty.feed({'type': 'result', 'conversation_id': 'cid-empty', 'model': '<synthetic>',
                    'response': 'QUOTA', 'status': 'SUCCESS', 'usage': {}})
    tests.append(('AGY raw synthetic result preserves real same-conversation usage and adds no empty turn',
                  len(agy_guard.turns) == 1 and agy_guard.usage()['in_total'] == 40
                  and agy_guard.usage()['out'] == 10
                  and agy_guard.turns['cid-guard']['model'] == 'gemini-4-neon'
                  and not agy_empty.turns))
    muse_guard = Telemetry('muse', time.monotonic())
    muse_guard.feed({'payload_type': 'run.terminal.completed', 'payload': {
        'task_id': 'muse-task', 'model_id': 'muse-real',
        'usage': {'input': 10, 'cacheRead': 0, 'cacheWrite': 0, 'output': 2}}})
    muse_guard.feed({'payload_type': 'run.terminal.completed', 'payload': {
        'task_id': 'muse-task', 'model_id': '<synthetic>',
        'usage': {'input': 20, 'cacheRead': 0, 'cacheWrite': 0, 'output': 4}}})
    muse_empty = Telemetry('muse', time.monotonic())
    muse_empty.feed({'payload_type': 'run.terminal.completed', 'payload': {
        'task_id': 'muse-empty', 'model_id': '<synthetic>',
        'usage': {'input': 0, 'cacheRead': 0, 'cacheWrite': 0, 'output': 0}}})
    tests.append(('Muse task_id-only terminal frames preserve real usage without double-counting',
                  len(muse_guard.turns) == 1 and muse_guard.usage()['in_total'] == 10
                  and muse_guard.usage()['out'] == 2
                  and muse_guard.turns['muse:term:run']['model'] == 'muse-real'
                  and not muse_empty.turns))
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH') or (None if IS_WINDOWS else '/tmp')) as td:
        for idx, (name, frames, configured, expected) in enumerate(model_cases):
            payload = '\n'.join(json.dumps(frame) for frame in frames)
            summary_path = os.path.join(td, f'model-{idx}.summary.json')
            rc = run_streamed('claude',
                [sys.executable, '-c', f'import sys; print({payload!r}, flush=True); sys.exit(1)'],
                os.path.join(td, f'model-{idx}.out'), os.path.join(td, f'model-{idx}.err'),
                timeout=5, heartbeat_sec=0, model_label=configured, summary_out=summary_path)
            with open(summary_path, encoding='utf-8') as stream:
                summary = json.load(stream)
            tests.append((name + ' writes sanitized model_resolved to summary.json',
                          rc == 1 and summary['model_resolved'] == expected and summary['exit_class'] == 'quota'))
        live_dir = os.path.join(td, 'configured-status')
        live_log = os.path.join(td, 'configured-live.log')
        live_summary_path = os.path.join(td, 'configured-summary.json')
        live_payload = '\n'.join(json.dumps(frame) for frame in (synthetic_init, synthetic_frame, quota_result))
        rc = run_streamed('claude',
            [sys.executable, '-c', f'import sys; print({live_payload!r}, flush=True); sys.exit(1)'],
            os.path.join(td, 'configured.out'), os.path.join(td, 'configured.err'),
            timeout=5, heartbeat_sec=0, model_label=' opus ', status_dir=live_dir,
            live_log=live_log, summary_out=live_summary_path)
        live_status = json.load(open(os.path.join(live_dir, os.listdir(live_dir)[0]), encoding='utf-8'))
        live_summary = json.load(open(live_summary_path, encoding='utf-8'))
        live_text = open(live_log, encoding='utf-8').read()
        tests.append(('live status, announcements and summary share sanitized configured opus fallback',
                      rc == 1 and live_status['model'] == 'opus' and live_summary['model_resolved'] == 'opus'
                      and '▸ claude · opus' in live_text and '<synthetic>' not in live_text))
        invalid_dir = os.path.join(td, 'invalid-configured-status')
        invalid_log = os.path.join(td, 'invalid-configured-live.log')
        invalid_summary_path = os.path.join(td, 'invalid-configured-summary.json')
        rc = run_streamed('claude',
            [sys.executable, '-c', f'import sys; print({json.dumps(quota_result)!r}, flush=True); sys.exit(1)'],
            os.path.join(td, 'invalid-configured.out'), os.path.join(td, 'invalid-configured.err'),
            timeout=5, heartbeat_sec=0, model_label=' <synthetic> ', status_dir=invalid_dir,
            live_log=invalid_log, summary_out=invalid_summary_path)
        invalid_status = json.load(open(os.path.join(invalid_dir, os.listdir(invalid_dir)[0]), encoding='utf-8'))
        invalid_summary = json.load(open(invalid_summary_path, encoding='utf-8'))
        invalid_text = open(invalid_log, encoding='utf-8').read()
        tests.append(('invalid configured label never leaks to live status, announcements or summary',
                      rc == 1 and invalid_status['model'] == 'claude' and invalid_summary['model_resolved'] == ''
                      and '<synthetic>' not in invalid_text and '<synthetic>' not in json.dumps(invalid_status)
                      and '<synthetic>' not in json.dumps(invalid_summary)))

    # 2. Pi/OMP json: transient error followed by successful retry clears is_error
    logs.clear()
    pp = StreamParser("pi", time.monotonic(), cap)
    for ln in [
        json.dumps({"type": "session", "id": "s1"}),
        json.dumps({"type": "turn_end", "message": {"role": "assistant", "stopReason": "error", "errorMessage": "transient 502"}}),
        json.dumps({"type": "tool_execution_start", "toolName": "bash", "args": {"command": "pytest tests/test_a.py"}}),
        json.dumps({"type": "turn_end", "message": {"role": "assistant", "stopReason": "stop", "content": [{"type": "text", "text": "PI_RECOVERED"}]}}),
        json.dumps({"type": "agent_end"}),
    ]:
        pp.feed_line(ln + "\n")
    tests.append((
        "pi/omp error followed by successful recovery clears is_error",
        not pp.is_error and pp.result_text() == "PI_RECOVERED" and any("Run" in m and "pytest tests/test_a.py" in m for m in logs),
    ))

    # 3. Muse json: delta does NOT reset last_emit_ts; quota extracted
    logs.clear()
    t0 = time.monotonic() - 100.0
    pm = StreamParser("muse", t0, cap)
    pm.last_emit_ts = t0
    pm.feed_line(json.dumps({"schema_version": 1, "payload_type": "run.output.delta", "payload": {"text": "chunk"}}) + "\n")
    emit_unchanged = pm.last_emit_ts == t0
    pm.feed_line(json.dumps({"schema_version": 1, "payload_type": "task.lifecycle.proposed", "payload": {"event": {"task_kind": "tool.read_file"}}}) + "\n")
    pm.feed_line(json.dumps({"schema_version": 1, "payload_type": "run.usage", "payload": {"calls": 2, "allowance": {"window": {"used_percent": 5}, "weekly": {"used_percent": 12}}}}) + "\n")
    pm.feed_line(json.dumps({"schema_version": 1, "payload_type": "run.terminal.completed", "payload": {"terminal": "completed", "text": "MUSE_FINAL"}}) + "\n")
    tests.append((
        "muse stream preserves heartbeat silence timer on deltas and extracts quota/text",
        emit_unchanged and pm.result_text() == "MUSE_FINAL" and any("5h=5%" in m for m in logs),
    ))

    # 4. Codex turn.failed extracted; unknown JSON does NOT flip saw_json
    pcx = StreamParser("codex", time.monotonic(), cap)
    pcx.feed_line(json.dumps({"type": "unrelated_json", "foo": "bar"}) + "\n")
    strict_ok = not pcx.saw_json
    pcx.feed_line(json.dumps({"type": "turn.failed", "error": {"message": "429 quota exceeded"}}) + "\n")
    tests.append((
        "codex enforces strict event envelope and extracts turn.failed",
        strict_ok and pcx.is_error and "429" in pcx.error_detail,
    ))

    # 5. Plain-text fallback
    pf = StreamParser("pi", time.monotonic(), cap)
    pf.feed_line("PI_OK resumed=foo\n")
    tests.append(("plain-text stdout falls back cleanly", pf.result_text() == "PI_OK resumed=foo\n"))

    # 6. Malformed event shape never deadlocks pipe
    with tempfile.TemporaryDirectory() as td:
        out_p = os.path.join(td, "out.txt")
        err_p = os.path.join(td, "err.txt")
        rc_mal = run_streamed(
            "claude",
            [sys.executable, "-c", 'print(\'{"type":"assistant","message":"not-a-dict"}\'); print(\'{"type":"result","is_error":false,"result":"SURVIVED"}\')'],
            out_p,
            err_p,
            timeout=5,
            heartbeat_sec=0,
        )
        tests.append((
            "malformed JSON event shape does not deadlock or drop result",
            rc_mal == 0 and open(out_p).read().strip() == "SURVIVED",
        ))

        # 7. TERM-resistant descendant is SIGKILLed on timeout (no surviving grandchild)
        if _need("timeout escalates SIGKILL to TERM-resistant descendant", slow=True):
            grand_pid_file = os.path.join(td, "grand.pid")
            rc_to = run_streamed(
                "generic",
                [
                    sys.executable,
                    "-c",
                    f"import os, signal, subprocess, time; "
                    f"p = subprocess.Popen([{sys.executable!r}, '-c', 'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)']); "
                    f"open({grand_pid_file!r}, 'w').write(str(p.pid)); time.sleep(60)",
                ],
                out_p,
                err_p,
                timeout=1,
                heartbeat_sec=0,
            )
            gpid = int(open(grand_pid_file).read().strip()) if os.path.exists(grand_pid_file) else -1
            alive = False
            if gpid > 0:
                alive = fleet_compat.pid_alive(gpid)
            tests.append(("timeout escalates SIGKILL to TERM-resistant descendant", rc_to == 142 and gpid > 0 and not alive))

        # 8. SIGTERM to agent-stream.py kills child process group before exiting
        if not IS_WINDOWS and _need("SIGTERM to runner terminates child process group before exit", slow=True):
            child_pid_file = os.path.join(td, "sigchild.pid")
            runner = subprocess.Popen(
                [
                    sys.executable,
                    os.path.abspath(__file__),
                    "--backend", "generic",
                    "--out", out_p,
                    "--err", err_p,
                    "--timeout", "30",
                    "--heartbeat", "0",
                    "--",
                    sys.executable,
                    "-c",
                    f"import os, time; open({child_pid_file!r}, 'w').write(str(os.getpid())); time.sleep(60)",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            for _ in range(40):
                if os.path.exists(child_pid_file) and os.path.getsize(child_pid_file) > 0:
                    break
                time.sleep(0.05)
            cpid = int(open(child_pid_file).read().strip()) if os.path.exists(child_pid_file) else -1
            runner.terminate()
            runner.wait(timeout=6)
            c_alive = False
            if cpid > 0:
                try:
                    os.kill(cpid, 0)
                    c_alive = True
                except ProcessLookupError:
                    c_alive = False
            tests.append(("SIGTERM to runner terminates child process group before exit", runner.returncode == 143 and cpid > 0 and not c_alive))

        # 9. Live status JSON + live log written cleanly on run
        st_dir = os.path.join(td, "workers")
        live_p = os.path.join(td, "live.log")
        rc_st = run_streamed(
            "claude",
            [sys.executable, "-c", 'print(\'{"type":"system","subtype":"init","model":"claude-opus-5-5"}\'); print(\'{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Read","input":{"file_path":"foo.py"}}]}}\'); print(\'{"type":"result","is_error":false,"result":"OK","total_cost_usd":0.05}\')'],
            out_p,
            err_p,
            timeout=5,
            heartbeat_sec=0,
            status_dir=st_dir,
            live_log=live_p,
            model_label="opus",
            workspace_label="/tmp/demo",
            mode_label="read-only",
        )
        st_files = [f for f in os.listdir(st_dir) if f.endswith(".json")] if os.path.isdir(st_dir) else []
        st_rec = json.load(open(os.path.join(st_dir, st_files[0]))) if st_files else {}
        live_txt = open(live_p).read() if os.path.isfile(live_p) else ""
        tests.append((
            "live status JSON and live log capture model, steps, cost, and done state",
            rc_st == 0 and st_rec.get("state") == "done" and st_rec.get("step_count") == 1
            and st_rec.get("model") == "claude-opus-5-5" and "foo.py" in live_txt
            and len(st_rec.get("steps") or []) == 1 and st_rec.get("result_preview") == "OK",
        ))
        tests.append(("worker status JSON pairs the runner PID with its own process start token",
                      st_rec.get("pid") == st_rec.get("runner_pid") == os.getpid()
                      and st_rec.get("process_start_token") == fleet_compat.process_identity(os.getpid())[1]
                      and bool(st_rec.get("process_start_token"))
                      and st_rec.get("pgid") == st_rec.get("child_pid")
                      and st_rec.get("child_pid") != st_rec.get("pid")))

        # 11. Decoupled display backend vs parser_kind (e.g., kimi routed via pi JSON)
        st_dir2 = os.path.join(td, "status2")
        out_p2 = os.path.join(td, "out2.txt")
        err_p2 = os.path.join(td, "err2.txt")
        kimi_pi_script = (
            "import json; "
            "print(json.dumps({'type':'tool_execution_start','toolName':'read','args':{'path':'/tmp/demo/app.py','offset':1,'limit':20}}), flush=True); "
            "print(json.dumps({'type':'message_end','message':{'role':'assistant','content':[{'type':'text','text':'KIMI_OK'}]}}), flush=True); "
            "print(json.dumps({'type':'turn_end'}), flush=True)"
        )
        rc_kp = run_streamed(
            "kimi",
            [sys.executable, "-c", kimi_pi_script],
            out_p2,
            err_p2,
            parser_kind="pi",
            timeout=5,
            heartbeat_sec=0,
            status_dir=st_dir2,
            model_label="kimi-coding/k3.1-pro",
            workspace_label="/tmp/demo",
            mode_label="read-only",
        )
        kp_files = [f for f in os.listdir(st_dir2) if f.endswith(".json")] if os.path.isdir(st_dir2) else []
        kp_rec = json.load(open(os.path.join(st_dir2, kp_files[0]))) if kp_files else {}
        kp_out = open(out_p2).read().strip() if os.path.isfile(out_p2) else ""
        tests.append((
            "backend=kimi with parser_kind=pi parses pi JSON while displaying backend=kimi",
            rc_kp == 0 and kp_out == "KIMI_OK" and kp_rec.get("backend") == "kimi"
            and kp_rec.get("model") == "kimi-coding/k3.1-pro" and kp_rec.get("step_count") == 1,
        ))

    # Adapter-schema regression fixtures (captured field shapes from the CLI
    # contracts; token values deliberately small and deterministic).
    import io
    from unittest.mock import patch
    from contextlib import ExitStack
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as win_td:
        win_prompt = 'inspect this patch:\n+& | %PATH% ^ "quoted"\n' + 'x' * 9000
        original_cmd = ['npm-tool', '--inspect', win_prompt]
        native_cmd = [sys.executable, '-c', 'import json, sys; print(json.dumps(sys.argv[1:]))',
                      '--inspect', win_prompt]
        snapshots = []
        with patch.dict(globals(), {'IS_WINDOWS': True}), \
                patch.object(fleet_compat, 'resolve_windows_command', return_value=native_cmd) as resolve_cmd, \
                patch.object(fleet_compat, 'process_identity', side_effect=lambda pid: (True, f'start:{pid}')), \
                patch.dict(globals(), {'_atomic_write_json': lambda path, rec: snapshots.append(dict(rec))}):
            win_rc = run_streamed('generic', original_cmd, os.path.join(win_td, 'out'),
                                  os.path.join(win_td, 'err'), timeout=5, heartbeat_sec=0,
                                  status_dir=os.path.join(win_td, 'status'))
        with open(os.path.join(win_td, 'out'), encoding='utf-8') as stream:
            win_args = json.load(stream)
        tests.append(('Windows streamed spawn preserves the full native Node prefix and arbitrary prompt argv',
                      win_rc == 0 and win_args == original_cmd[1:]
                      and resolve_cmd.call_args.args == (original_cmd,)))
        running_snapshots = [rec for rec in snapshots if rec['state'] == 'running']
        tests.append(('live running snapshots pair runner and child PIDs with their respective start tokens',
                      bool(running_snapshots) and all(
                          rec['pid'] == rec['runner_pid'] == os.getpid()
                          and rec['process_start_token'] == f"start:{rec['pid']}"
                          and rec['child_pid'] == rec['pgid'] != rec['pid']
                          and rec['child_start_token'] == f"start:{rec['child_pid']}"
                          for rec in running_snapshots)))
    with patch.dict(os.environ, {'AGY_RUN_ID': 'r_env_attr', 'AGY_PARENT_CONV_ID': '',
                                'ANTIGRAVITY_CONVERSATION_ID': 'conv-env-fallback',
                                'AGY_WORKFLOW_ID': 'wf_attr_test'}, clear=False):
        env_attr = _status_attribution()
        arg_attr = _status_attribution('r_arg_attr')
    with patch.dict(os.environ, {'AGY_PARENT_CONV_ID': '  conv-explicit  ',
                                'AGY_WORKFLOW_ID': 'w' * 160}, clear=False):
        explicit_parent = _status_attribution('')
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH') or (None if IS_WINDOWS else '/tmp')) as attr_td, \
            patch.dict(os.environ, {'AGY_RUN_ID': 'r_live_attr', 'AGY_PARENT_CONV_ID': 'conv-live-attr',
                                   'AGY_WORKFLOW_ID': 'wf_live_attr'}, clear=False):
        attr_status_dir = os.path.join(attr_td, 'status')
        run_streamed('pi', [sys.executable, '-c', 'print("{} ")'],
                     os.path.join(attr_td, 'out'), os.path.join(attr_td, 'err'),
                     timeout=5, heartbeat_sec=0, status_dir=attr_status_dir, run_id='')
        attr_files = os.listdir(attr_status_dir)
        attr_rec = json.load(open(os.path.join(attr_status_dir, attr_files[0]), encoding='utf-8'))
    tests.append(('status snapshots carry bounded run/parent/workflow attribution',
                  env_attr == {'run_id': 'r_env_attr', 'parent_conv_id': 'conv-env-fallback',
                               'workflow_id': 'wf_attr_test'}
                  and arg_attr['run_id'] == 'r_arg_attr'
                  and explicit_parent['parent_conv_id'] == 'conv-explicit'
                  and len(explicit_parent['workflow_id']) == 128
                  and attr_rec['run_id'] == 'r_live_attr'
                  and attr_rec['parent_conv_id'] == 'conv-live-attr'
                  and attr_rec['workflow_id'] == 'wf_live_attr'))
    claude_usage = {'input_tokens': 100, 'cache_creation_input_tokens': 200,
                    'cache_read_input_tokens': 700, 'output_tokens': 30,
                    'output_tokens_details': {'thinking_tokens': 10}}
    same_id = Telemetry('claude', time.monotonic())
    same_id.feed({'type': 'assistant', 'message': {'id': 'opus-a', 'model': 'claude-opus-5-5',
                  'usage': {'input_tokens': 100, 'cache_read_input_tokens': 0,
                            'cache_creation_input_tokens': 0, 'output_tokens': 10}}})
    same_id.feed({'type': 'assistant', 'message': {'id': 'sonnet-b', 'model': 'claude-sonnet-4-5',
                  'usage': {'input_tokens': 40, 'cache_read_input_tokens': 0,
                            'cache_creation_input_tokens': 0, 'output_tokens': 5}}})
    same_id.feed({'type': 'assistant', 'message': {'id': 'opus-a', 'model': '<synthetic>',
                  'usage': {'input_tokens': 0, 'output_tokens': 0}}})
    opus_snapshot = same_id.turns['opus-a']
    tests.append(('same-ID synthetic frame after intervening Sonnet preserves real Opus snapshot/model',
                  opus_snapshot['model'] == 'claude-opus-5-5' and opus_snapshot['usage']['in_total'] == 100
                  and opus_snapshot['usage']['out'] == 10 and same_id.turns['sonnet-b']['model'] == 'claude-sonnet-4-5'
                  and same_id.usage()['in_total'] == 140 and same_id.usage()['out'] == 15))
    real_replace = Telemetry('claude', time.monotonic())
    for tokens in (100, 200):
        real_replace.feed({'type': 'assistant', 'message': {'id': 'real-same', 'model': 'claude-opus-5-5',
            'usage': {'input_tokens': tokens, 'cache_read_input_tokens': 0,
                      'cache_creation_input_tokens': 0, 'output_tokens': tokens // 10}}})
    tests.append(('real-to-real same-ID snapshots still replace normally',
                  len(real_replace.turns) == 1 and real_replace.usage()['in_total'] == 200
                  and real_replace.usage()['out'] == 20))
    synthetic_replace = Telemetry('claude', time.monotonic())
    synthetic_replace.feed({'type': 'assistant', 'message': {'id': 'real-a', 'model': 'claude-opus-5-5',
        'usage': {'input_tokens': 100, 'cache_read_input_tokens': 0,
                  'cache_creation_input_tokens': 0, 'output_tokens': 10}}})
    for tokens in (10, 20):
        synthetic_replace.feed({'type': 'assistant', 'message': {'id': 'synthetic-b', 'model': '<synthetic>',
            'usage': {'input_tokens': tokens, 'cache_read_input_tokens': 0,
                      'cache_creation_input_tokens': 0, 'output_tokens': 0}}})
    protected_real = Telemetry('claude', time.monotonic())
    protected_real.feed({'type': 'assistant', 'message': {'id': 'real-a', 'model': 'claude-opus-5-5',
        'usage': {'input_tokens': 100, 'cache_read_input_tokens': 0,
                  'cache_creation_input_tokens': 0, 'output_tokens': 10}}})
    protected_real.feed({'type': 'assistant', 'message': {'id': 'real-b', 'model': 'claude-opus-5-5',
        'usage': {'input_tokens': 100, 'cache_read_input_tokens': 0,
                  'cache_creation_input_tokens': 0, 'output_tokens': 0}}})
    protected_real.feed({'type': 'assistant', 'message': {'id': 'real-b', 'model': '<synthetic>',
        'usage': {'input_tokens': 20, 'cache_read_input_tokens': 0,
                  'cache_creation_input_tokens': 0, 'output_tokens': 0}}})
    tests.append(('synthetic snapshots replace synthetic provenance but never real same-ID usage',
                  len(synthetic_replace.turns) == 2
                  and synthetic_replace.turns['real-a']['usage']['in_total'] == 100
                  and synthetic_replace.turns['synthetic-b']['usage']['in_total'] == 20
                  and protected_real.turns['real-b']['usage']['in_total'] == 100))
    separate_quota = Telemetry('claude', time.monotonic())
    separate_quota.feed({'type': 'assistant', 'message': {'id': 'real-full', 'model': 'claude-opus-5-5',
                         'usage': claude_usage}})
    separate_quota.feed(synthetic_frame)
    separated_usage = separate_quota.usage()
    tests.append(('different-ID zero synthetic quota frame cannot poison exact aggregate counters',
                  len(separate_quota.turns) == 1 and separated_usage['coverage'] == 'full'
                  and separated_usage['in_uncached'] == 100 and separated_usage['cache_read'] == 700
                  and separated_usage['cache_write'] == 200 and separated_usage['in_total'] == 1000
                  and separated_usage['out'] == 30))
    synthetic_fallback = Telemetry('claude', time.monotonic())
    synthetic_fallback.feed(synthetic_frame)
    synthetic_fallback.feed({'type': 'result', 'usage': claude_usage})
    fallback_usage = synthetic_fallback.usage()
    tests.append(('synthetic-only zero turn does not block exact result-usage fallback',
                  len(synthetic_fallback.turns) == 1 and fallback_usage['coverage'] == 'full'
                  and fallback_usage['in_uncached'] == 100 and fallback_usage['cache_read'] == 700
                  and fallback_usage['cache_write'] == 200 and fallback_usage['in_total'] == 1000
                  and fallback_usage['out'] == 30))
    tr = io.StringIO()
    tc = Telemetry('claude', time.monotonic(), trace=tr)
    for out in (10, 30):
        tc.feed({'type': 'assistant', 'message': {'id': 'msg_real_shape', 'model': 'claude-sonnet-4-5',
                 'usage': dict(claude_usage, output_tokens=out), 'content': []}})
    tc.feed({'type': 'result', 'usage': dict(claude_usage, input_tokens=9999),
             'ttft_ms': 42, 'duration_api_ms': 123, 'total_cost_usd': 0.03})
    u = tc.usage()
    tests.append(('claude message.id replaces snapshots, result usage never double-counts',
                  len(tc.turns) == 1 and u['out'] == 30 and u['in_uncached'] == 100))
    tests.append(('claude additive cache and reasoning subset normalization',
                  u['in_total'] == 1000 and u['cache_read'] == 700 and u['cache_write'] == 200 and u['reasoning'] == 10))
    tests.append(('claude authoritative result TTFT/API duration/cost extraction',
                  tc.ttft_ms == 42 and tc.api_ms == 123 and tc.cost == 0.03))
    tc_ph = Telemetry('claude', time.monotonic())
    tc_ph.feed({'type': 'assistant', 'message': {'id': 'msg_p1', 'model': 'claude-opus-5-5',
                'usage': {'input_tokens': 2, 'cache_creation_input_tokens': 1000, 'cache_read_input_tokens': 5000, 'output_tokens': 8}, 'content': []}})
    tc_ph.feed({'type': 'result', 'usage': {'input_tokens': 2, 'cache_creation_input_tokens': 1000, 'cache_read_input_tokens': 5000, 'output_tokens': 12000, 'output_tokens_details': {'thinking_tokens': 4000}}})
    u_ph = tc_ph.usage()
    tests.append(('claude result reconciles placeholder assistant output_tokens and thinking_tokens',
                  u_ph['in_total'] == 6002 and u_ph['out'] == 12000 and u_ph['reasoning'] == 4000))
    fallback = Telemetry('claude', time.monotonic())
    fallback.feed({'type': 'result', 'usage': claude_usage})
    tests.append(('claude result-only fallback is used once', fallback.usage()['in_total'] == 1000 and len(fallback.turns) == 1))
    pi_msg = {'role': 'assistant', 'timestamp': 1800000000123, 'responseId': 'resp_fixture',
              'model': 'gpt-6.1-sol', 'durationMs': 456,
              'usage': {'input': 50, 'output': 20, 'cacheRead': 900, 'cacheWrite': 50,
                        'reasoning': 5, 'totalTokens': 1020, 'cost': {'total': 0.002}},
              'content': [{'type': 'text', 'text': 'OK'}]}
    for kind in ('pi', 'omp'):
        tp = Telemetry(kind, time.monotonic())
        for typ in ('message_end', 'turn_end'):
            tp.feed({'type': typ, 'message': pi_msg})
        tests.append((kind + ' message_end/turn_end identity dedupe and additive usage',
                      len(tp.turns) == 1 and tp.usage()['in_total'] == 1000 and tp.usage()['out'] == 20 and tp.usage()['reasoning'] == 5))
        tests.append((kind + ' message duration contributes model timing',
                      tp.summary(0, pp)['timing']['model_ms'] == 456))
    for kind in ('pi', 'omp'):
        live_parser = StreamParser(kind, time.monotonic(), cap, model_name='configured-a')
        live_telemetry = Telemetry(kind, time.monotonic(), model='configured-a')
        real_update = {'type': 'message_end', 'message': dict(pi_msg, model='real-model-b')}
        synthetic_update = {'type': 'message_end', 'message': dict(pi_msg, model='<synthetic>')}
        for event in (real_update, synthetic_update):
            live_parser.feed_line(json.dumps(event) + '\n')
            live_telemetry.feed(event)
        synthetic_parser = StreamParser(kind, time.monotonic(), cap, model_name='configured-a')
        synthetic_telemetry = Telemetry(kind, time.monotonic(), model='configured-a')
        synthetic_only = {'type': 'message_end', 'message': dict(pi_msg, responseId='synthetic-only', model='<synthetic>')}
        synthetic_parser.feed_line(json.dumps(synthetic_only) + '\n')
        synthetic_telemetry.feed(synthetic_only)
        tests.append((kind + ' parser live status and summary share real assistant model updates, ignoring synthetic',
                      live_parser.model_name == 'real-model-b'
                      and live_telemetry.summary(0, live_parser)['model_resolved'] == 'real-model-b'
                      and len(live_telemetry.turns) == 1
                      and live_telemetry.turns['resp_fixture']['model'] == 'real-model-b'
                      and synthetic_parser.model_name == 'configured-a'
                      and synthetic_telemetry.summary(0, synthetic_parser)['model_resolved'] == 'configured-a'))
    subset = normalize_usage({'prompt_tokens': 1000, 'completion_tokens': 20,
                             'prompt_tokens_details': {'cached_tokens': 800}, 'cache_write_tokens': 0}, 'pi')
    tests.append(('inclusive prompt_tokens subtracts cached subset', subset['in_uncached'] == 200 and subset['in_total'] == 1000))
    larger = normalize_usage(dict(pi_msg['usage'], totalTokens=1120), 'pi')
    tests.append(('larger declared total never inflates uncached input', larger['in_total'] == 1000 and larger['in_uncached'] == 50))
    impossible = normalize_usage({'prompt_tokens': 10, 'cached_tokens': 20, 'completion_tokens': 2}, 'pi')
    tests.append(('impossible negative cache arithmetic is flagged, never clamped', impossible.get('error') == 'impossible_token_arithmetic' and impossible['in_uncached'] is None))
    codex = Telemetry('codex', time.monotonic())
    for _ in range(2):
        codex.feed({'type': 'turn.completed', 'usage': {'input_tokens': 100, 'cached_input_tokens': 80, 'output_tokens': 10}})
    tests.append(('Codex completed turns have distinct sequence identities and cached input',
                  len(codex.turns) == 2 and codex.usage()['out'] == 20 and codex.usage()['cache_read'] == 160
                  and codex.usage()['cache_write'] is None))
    for kind in ('pi', 'omp'):
        for boundary in ('turn_start', 'message_start'):
            anon = Telemetry(kind, time.monotonic())
            message = {k: v for k, v in pi_msg.items() if k not in ('responseId', 'timestamp')}
            for _ in range(2):
                anon.feed({'type': boundary})
                for typ in ('message_end', 'turn_end'):
                    anon.feed({'type': typ, 'message': message})
            tests.append((kind + ' anonymous dedupe resets at ' + boundary,
                          len(anon.turns) == 2 and anon.usage()['out'] == 40))
    tests.append(('inclusive input without cache breakdown stays unknown, not uncached',
                  normalize_usage({'input_tokens': 100, 'output_tokens': 10}, 'codex')['in_uncached'] is None))
    tests.append(('non-guaranteeing cache buckets never fabricate absent zero writes',
                  all(normalize_usage({'input_tokens': 100, 'cached_tokens': 80, 'output_tokens': 10}, kind)['cache_write'] is None
                      for kind in ('muse', 'codex', 'generic'))))
    for bad in (float('nan'), float('inf'), -1, True):
        normalized = normalize_usage({'input': bad, 'output': bad, 'cacheRead': bad, 'cacheWrite': bad, 'reasoning': bad}, 'pi')
        invalid = Telemetry('pi', time.monotonic(), trace=io.StringIO())
        invalid.feed({'type': 'message_end', 'message': dict(pi_msg, durationMs=bad, ttft_ms=bad, usage={'input': bad, 'output': bad})})
        invalid.tool_start('t', 'read', {}, time.monotonic())
        invalid.tool_end('t', time.monotonic(), duration=bad)
        invalid_summary = invalid.summary(0, pp)
        bad_claude = Telemetry('claude', time.monotonic())
        bad_claude.feed({'type': 'result', 'ttft_ms': bad, 'duration_api_ms': bad, 'total_cost_usd': bad})
        tests.append(('invalid numeric counters/timings/prices are null: ' + repr(bad),
                      all(normalized[k] is None for k in USAGE_KEYS) and invalid_summary['timing']['model_ms'] is None
                      and invalid.tools[0]['duration_ms'] is None and next(iter(invalid.turns.values()))['ttft_ms'] is None
                      and bad_claude.ttft_ms is None and bad_claude.api_ms is None and bad_claude.cost is None
                      and bool(json.dumps(invalid_summary, allow_nan=False))))
    for kind in ('muse', 'codex', 'generic'):
        unknown = Telemetry(kind, time.monotonic()).usage()
        tests.append((kind + ' absent usage stays null with no coverage', unknown['coverage'] == 'none' and all(unknown[k] is None for k in USAGE_KEYS)))
    with tempfile.TemporaryDirectory() as td:
        trace_path = os.path.join(td, 'run', 'trace.jsonl')
        with private_open(trace_path) as trace:
            live = Telemetry('pi', time.monotonic(), trace=trace)
            live.feed({'type': 'message_end', 'message': pi_msg})
            with open(trace_path) as f:
                visible = json.loads(f.readline())
            tests.append(('trace is readable immediately before close (live flush)', visible['ev'] == 'turn' and visible['idx'] == 1))
        gz = os.path.join(td, 'runs', 'r_test', 'stream.ndjson.gz')
        summary_path = os.path.join(td, 'summary.json')
        out_p, err_p = os.path.join(td, 'out'), os.path.join(td, 'err')
        payload = json.dumps({'type': 'message_end', 'message': pi_msg}) + '\nplain line\n'
        rc = run_streamed('pi', [sys.executable, '-c', 'import sys; sys.stdout.buffer.write(' + repr(payload.encode('utf-8')) + ')'],
                          out_p, err_p, timeout=5, heartbeat_sec=0, run_id='r_test', stream_gz=gz,
                          trace_out=trace_path, summary_out=summary_path)
        with gzip.open(gz, 'rb') as f:
            retained = f.read()
        with open(summary_path) as f:
            summary = json.load(f)
        tests.append(('gzip retains every stdout byte with private file and directory modes',
                      rc == 0 and retained == payload.encode() and (IS_WINDOWS or (os.stat(gz).st_mode & 0o777 == 0o600 and os.stat(os.path.dirname(gz)).st_mode & 0o777 == 0o700))))
        tests.append(('final summary JSON carries single-turn context telemetry', summary['context'] == {
            'first_turn_tokens': 1000, 'peak_turn_tokens': 1000, 'last_turn_tokens': 1000, 'growth_tokens': 0,
            'compacted': False, 'compaction_source': None}))
        tests.append(('atomic final summary carries normalized usage and identity', summary['run_id'] == 'r_test' and summary['usage']['in_total'] == 1000 and summary['turns'] == 1 and summary['exit_class'] == 'ok'))
        old = os.path.join(td, 'runs', 'r_old')
        os.mkdir(old)
        os.utime(old, (0, 0))
        prune_runs(gz)
        tests.append(('90-day run pruning preserves current run', not os.path.exists(old) and os.path.isfile(gz)))
        # A killed/timed out run still has completed evidence and a valid gzip.
        if _need("timeout retains partial trace, usage and generating diagnosis",
                 "timeout budget and pre-teardown censor elapsed are recorded only when applicable", slow=True):
            rc = run_streamed('pi', [sys.executable, '-c', 'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print(' + repr(payload.splitlines()[0]) + ', flush=True); time.sleep(10)'],
                              out_p, err_p, timeout=1, heartbeat_sec=0, stream_gz=gz, trace_out=trace_path, summary_out=summary_path)
            with open(summary_path) as f:
                partial = json.load(f)
            tests.append(('timeout retains partial trace, usage and generating diagnosis', rc == 142 and partial['exit_class'] == 'timeout_generating' and partial['turns'] == 1 and os.path.getsize(trace_path) > 0))
            tests.append(('timeout budget and pre-teardown censor elapsed are recorded only when applicable',
                          partial['timing']['timeout_budget_s'] == 1.0
                          and isinstance(partial['timing']['censor_elapsed_s'], float)
                          and 1.0 <= partial['timing']['censor_elapsed_s']
                          and partial['timing']['wall_ms'] / 1000 - partial['timing']['censor_elapsed_s'] >= 1.5
                          and summary['timing']['timeout_budget_s'] == 5.0
                          and summary['timing']['censor_elapsed_s'] is None))
    with tempfile.TemporaryDirectory() as td:
        out_p, err_p = os.path.join(td, 'out'), os.path.join(td, 'err')
        trace_path = os.path.join(td, 'runs', 'r_safe', 'trace.jsonl')
        gz = os.path.join(td, 'runs', 'r_safe', 'stream.ndjson.gz')
        summary_path = os.path.join(td, 'runs', 'r_safe', 'summary.json')
        final = {'type': 'message_end', 'message': dict(pi_msg, content=[{'type': 'text', 'text': 'COMPLETE_STDOUT'}])}
        payload = json.dumps(final) + '\n' + 'drain every stdout byte\n' * 8000 + json.dumps(final) + '\n'
        first_line = (json.dumps(final) + '\n').encode('utf-8')
        command = [sys.executable, '-c', 'import sys;line=' + repr(first_line) + ';sys.stdout.buffer.write(line);sys.stdout.buffer.write(b"drain every stdout byte\\n"*8000);sys.stdout.buffer.write(line)']
        original_open, original_gzip, original_feed = private_open, gzip.GzipFile, StreamParser.feed_line

        class FaultSink:
            def __init__(self, sink, fault):
                self.sink, self.fault = sink, fault
            def write(self, data):
                if self.fault == 'write':
                    raise OSError('injected disk full')
                return self.sink.write(data)
            def flush(self):
                if self.fault == 'flush':
                    raise OSError('injected flush failure')
                return self.sink.flush()
            def close(self):
                self.sink.close()
                if self.fault == 'close':
                    raise OSError('injected close failure')

        blocked = os.path.join(td, 'blocked')
        with open(blocked, 'w') as f:
            f.write('not a directory')
        for fault in ('unwritable', 'write', 'flush', 'close', 'gzip-init', 'prune', 'summary'):
            captured = []
            def capture(parser, line):
                captured.append(line)
                return original_feed(parser, line)
            with ExitStack() as stack:
                stack.enter_context(patch.object(StreamParser, 'feed_line', capture))
                if fault in ('write', 'flush', 'close'):
                    stack.enter_context(patch.dict(globals(), private_open=lambda *a, **kw: FaultSink(original_open(*a, **kw), fault)))
                    stack.enter_context(patch.object(gzip, 'GzipFile', side_effect=lambda **kw: FaultSink(original_gzip(**kw), fault)))
                elif fault == 'gzip-init':
                    stack.enter_context(patch.object(gzip, 'GzipFile', side_effect=OSError('gzip init failed')))
                elif fault == 'prune':
                    stack.enter_context(patch.dict(globals(), prune_runs=lambda *a: (_ for _ in ()).throw(OSError('prune failed'))))
                elif fault == 'summary':
                    stack.enter_context(patch.dict(globals(), _atomic_write_json=lambda *a: (_ for _ in ()).throw(OSError('summary failed'))))
                rc = run_streamed('pi', command, out_p, err_p, timeout=5, heartbeat_sec=0,
                                  trace_out=blocked + '/trace' if fault == 'unwritable' else trace_path,
                                  stream_gz=blocked + '/stream.gz' if fault == 'unwritable' else gz,
                                  summary_out=blocked + '/summary' if fault == 'unwritable' else summary_path)
            with open(out_p) as f:
                complete = f.read() == 'COMPLETE_STDOUT\n'
            tests.append(('telemetry ' + fault + ' failure cannot interrupt launch/stdout/exit', rc == 0 and complete and ''.join(captured) == payload))
        with patch.dict(globals(), private_open=lambda *a, **kw: FaultSink(original_open(*a, **kw), 'close')):
            rc = run_streamed('pi', command[:-1] + [command[-1] + '; sys.exit(7)'], out_p, err_p,
                              timeout=5, heartbeat_sec=0, trace_out=trace_path, stream_gz=gz, summary_out=summary_path)
        tests.append(('telemetry close failure preserves nonzero worker exit', rc == 7))
        outside = os.path.join(td, 'outside')
        os.mkdir(outside)
        victim = os.path.join(outside, 'r_victim')
        os.mkdir(victim)
        os.utime(victim, (0, 0))
        if not IS_WINDOWS:
            linked = os.path.join(td, 'linked')
            os.mkdir(linked)
            os.symlink(outside, os.path.join(linked, 'runs'))
            linked_path = os.path.join(linked, 'runs', 'r_victim', 'trace.jsonl')
            try:
                private_open(linked_path)
                root_rejected = False
            except OSError:
                root_rejected = True
            prune_runs(os.path.join(linked, 'runs', 'r_current', 'stream.gz'))
            os.symlink(outside, os.path.join(td, 'runs', 'r_link'))
            try:
                private_open(os.path.join(td, 'runs', 'r_link', 'trace.jsonl'))
                run_rejected = False
            except OSError:
                run_rejected = True
            prune_runs(gz)
            tests.append(('symlinked runs roots and run dirs are never opened/pruned',
                          root_rejected and run_rejected and os.path.isdir(victim)
                          and not os.path.exists(os.path.join(outside, 'trace.jsonl'))
                          and not os.path.exists(os.path.join(victim, 'trace.jsonl'))))
    base = 100.0
    dummy = StreamParser('generic', base, cap)
    for expected, active, text, last in (
        ('timeout_in_tool', True, True, base), ('timeout_stalled', False, True, base),
        ('timeout_generating', False, True, base + 90), ('timeout_working', False, False, base + 90)):
        tm = Telemetry('pi', base)
        tm.last_ts, tm.saw_text = last, text
        if active:
            tm.tool_start('a', 'bash', {}, base + 1)
        tests.append((expected + ' diagnosis', tm.summary(142, dummy, now=base + 100)['exit_class'] == expected))
    tm = Telemetry('pi', base)
    tm.tool_start('a', 'bash', {}, base + 1)
    tm.tool_start('b', 'read', {}, base + 2)
    tm.tool_end('a', base + 4)
    tm.tool_end('b', base + 5)
    tests.append(('parallel tool timing is unioned and capped to wall time', tm.summary(0, dummy, now=base + 6)['timing']['tool_ms'] == 4000))

    # agy parser: single-shot --output-format json -------------------------
    logs.clear()
    pa = StreamParser("agy", time.monotonic(), cap)
    pa.feed_line(json.dumps({"conversation_id": "cid-9", "status": "SUCCESS",
                             "response": "AGY_OK", "model": "gemini-4-carbon",
                             "usage": {"prompt_tokens": 100, "completion_tokens": 20}}) + "\n")
    tests.append((
        "agy single-shot json captures conversation_id, text, and model",
        pa.session_id == "cid-9" and pa.result_text() == "AGY_OK"
        and pa.model_name == "gemini-4-carbon" and not pa.is_error,
    ))

    pa_err = StreamParser("agy", time.monotonic(), cap)
    pa_err.feed_line(json.dumps({"conversation_id": "cid-e", "status": "FAILED",
                                 "error": {"message": "quota exceeded"}}) + "\n")
    tests.append((
        "agy single-shot error status sets is_error with detail",
        pa_err.session_id == "cid-e" and pa_err.is_error
        and "quota exceeded" in pa_err.error_detail,
    ))

    pa_keys = StreamParser("agy", time.monotonic(), cap)
    pa_keys.feed_line(json.dumps({"session_id": "sid-x", "text": "TEXT_OK"}) + "\n")
    pa_res = StreamParser("agy", time.monotonic(), cap)
    pa_res.feed_line(json.dumps({"result": "RESULT_OK"}) + "\n")
    tests.append((
        "agy accepts text/result/session_id fallback keys",
        pa_keys.result_text() == "TEXT_OK" and pa_keys.session_id == "sid-x"
        and pa_res.result_text() == "RESULT_OK",
    ))

    # agy parser: stream-json NDJSON events ---------------------------------
    logs.clear()
    ps = StreamParser("agy", time.monotonic(), cap)
    for ln in [
        json.dumps({"type": "tool_use", "conversation_id": "cid-s", "name": "read",
                    "input": {"file_path": "app.py"}}),
        json.dumps({"type": "tool_result", "conversation_id": "cid-s"}),
        json.dumps({"type": "text_delta", "conversation_id": "cid-s",
                    "delta": {"text": "Hello "}}),
        json.dumps({"type": "text_delta", "conversation_id": "cid-s", "delta": {"text": "world"}}),
        json.dumps({"type": "result", "conversation_id": "cid-s", "status": "SUCCESS",
                    "usage": {"prompt_tokens": 50, "completion_tokens": 10}}),
    ]:
        ps.feed_line(ln + "\n")
    tests.append((
        "agy stream-json tracks tool steps and joins delta chunks on final",
        ps.session_id == "cid-s" and ps.result_text() == "Hello world"
        and ps.step_count == 1 and any("Read" in m and "app.py" in m for m in logs)
        and any("done" in m for m in logs) and not ps.is_error,
    ))

    pu = StreamParser("agy", time.monotonic(), cap)
    pu.feed_line(json.dumps({"type": "unrelated_json", "foo": "bar"}) + "\n")
    tests.append((
        "agy ignores unrelated typed JSON without claiming it",
        not pu.saw_json and pu.session_id is None and pu.final_text is None,
    ))

    # agy telemetry: turns + usage without fabricated zeros ------------------
    ta = Telemetry("agy", time.monotonic())
    ta.feed({"conversation_id": "cid-9", "response": "AGY_OK",
             "usage": {"prompt_tokens": 100, "completion_tokens": 20}})
    ua = ta.usage()
    tests.append((
        "agy single-shot usage normalizes without fabricating cache zeros",
        len(ta.turns) == 1 and ua["in_total"] == 100 and ua["out"] == 20
        and ua["cache_read"] is None and ua["cache_write"] is None
        and ua["in_uncached"] is None and ta.ttft_ms is not None,
    ))
    ta_cache = Telemetry("agy", time.monotonic())
    ta_cache.feed({
        "conversation_id": "cid-cache", "status": "SUCCESS", "response": "OK",
        "usage": {
            "input_tokens": 56987, "output_tokens": 7722, "thinking_tokens": 0,
            "cache_read_tokens": 286245, "total_tokens": 64709,
        },
    })
    u_cache = ta_cache.usage()
    tests.append((
        "agy native additive usage parses cache_read_tokens and thinking_tokens with full coverage",
        u_cache["coverage"] == "full" and u_cache["in_uncached"] == 56987
        and u_cache["cache_read"] == 286245 and u_cache["cache_write"] == 0
        and u_cache["in_total"] == 343232 and u_cache["out"] == 7722
        and u_cache["reasoning"] == 0,
    ))
    ta2 = Telemetry("agy", time.monotonic())
    ta2.feed({"type": "text_delta", "conversation_id": "cid-s", "delta": {"text": "x"}})
    ta2.feed({"type": "result", "conversation_id": "cid-s", "response": "DONE"})
    u2 = ta2.usage()
    ta3 = Telemetry("agy", time.monotonic())
    ta3.feed({"type": "usage", "conversation_id": "cid-keep", "usage": {"prompt_tokens": 40, "completion_tokens": 10}})
    ta3.feed({"type": "result", "conversation_id": "cid-keep", "response": "DONE"})
    u3 = ta3.usage()
    dummy_agy = StreamParser("agy", time.monotonic(), cap)
    tests.append((
        "agy stream deltas never fake turns; usage-less final stays null and preserves earlier usage",
        len(ta2.turns) == 1 and u2["coverage"] == "none"
        and all(u2[k] is None for k in USAGE_KEYS)
        and ta2.summary(0, dummy_agy)["exit_class"] == "ok"
        and len(ta3.turns) == 1 and u3["in_total"] == 40 and u3["out"] == 10,
    ))
    _ta_op = Telemetry("agy", 100.0)
    _ta_op.boot_ms = 12
    _ta_op.feed({"conversation_id": "cid-op", "status": "SUCCESS", "response": "Done.",
                 "usage": {"prompt_tokens": 10, "completion_tokens": 5}})
    _pa_op = StreamParser("agy", 100.0, cap)
    _sum_op = _ta_op.summary(0, _pa_op, now=100.5)
    with patch.dict(ADAPTER_OBSERVABILITY, {"agy": "opaque"}):
        _ta_gen = Telemetry("agy", 100.0)
        _ta_gen.boot_ms = 12
        _ta_gen.ttft_ms = 20
        _ta_gen.feed({"conversation_id": "cid-op", "status": "SUCCESS", "response": "Done."})
        _sum_gen = _ta_gen.summary(0, StreamParser("agy", 100.0, cap), now=100.5)
    _sum_pi = Telemetry("pi", 100.0).summary(0, StreamParser("pi", 100.0, cap), now=100.5)
    _pa_step = StreamParser("agy", 100.0, cap)
    _pa_step.feed_line(json.dumps({"type": "tool_use", "name": "read", "input": {"file_path": "x.py"}}) + "\n")
    _sum_step = _ta_op.summary(0, _pa_step, now=100.5)
    _ta_stream = Telemetry("agy", 100.0)
    _ta_stream.boot_ms = 15
    _ta_stream.feed({"type": "text_delta", "conversation_id": "cid-sd", "delta": {"text": "hi"}})
    _sum_stream = _ta_stream.summary(0, StreamParser("agy", 100.0, cap), now=100.5)
    tests.append((
        "Telemetry.summary reports structured agy suppressing single-shot boot/ttft while preserving wall_ms, step and streamed timings",
        _sum_op["observability"] == "structured"
        and _sum_op["timing"]["boot_ms"] is None and _sum_op["timing"]["ttft_ms"] is None
        and _sum_op["timing"]["wall_ms"] == 500
        and _sum_gen["observability"] == "opaque"
        and _sum_gen["timing"]["boot_ms"] is None and _sum_gen["timing"]["ttft_ms"] is None
        and _sum_pi["observability"] == "structured"
        and _sum_step["timing"]["boot_ms"] == 12
        and _sum_stream["timing"]["boot_ms"] == 15 and _sum_stream["timing"]["ttft_ms"] is not None,
    ))

    # agy end-to-end: conversation_id survives with or without --sid-out.
    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH') or (None if IS_WINDOWS else '/tmp')) as td:
        out_p = os.path.join(td, "agy.out")
        err_p = os.path.join(td, "agy.err")
        sid_p = os.path.join(td, "agy.sid")
        sum_p = os.path.join(td, "agy.summary.json")
        payload = json.dumps({"conversation_id": "cid-live", "status": "SUCCESS",
                              "response": "AGY_LIVE",
                              "usage": {"prompt_tokens": 7, "completion_tokens": 3}})
        rc_agy = run_streamed(
            "agy",
            [sys.executable, "-c", f"print({payload!r}, flush=True)"],
            out_p, err_p, timeout=5, heartbeat_sec=0,
            sid_out=sid_p, summary_out=sum_p,
        )
        sid_txt = open(sid_p).read() if os.path.isfile(sid_p) else ""
        out_txt = open(out_p).read().strip() if os.path.isfile(out_p) else ""
        summary = json.load(open(sum_p)) if os.path.isfile(sum_p) else {}
        tests.append((
            "agy run writes conversation_id to --sid-out with clean text+summary",
            rc_agy == 0 and sid_txt == "cid-live" and out_txt == "AGY_LIVE"
            and summary.get("turns") == 1
            and (summary.get("usage") or {}).get("out") == 3
            and summary.get("exit_class") == "ok"
            and summary.get("observability") == "structured"
            and (summary.get("timing") or {}).get("boot_ms") is None
            and (summary.get("timing") or {}).get("ttft_ms") is None
            and isinstance((summary.get("timing") or {}).get("wall_ms"), int)
            and (summary.get("timing") or {}).get("wall_ms") >= 0,
        ))

        stateless_summary = os.path.join(td, "agy-stateless.summary.json")
        rc_stateless = run_streamed(
            "agy",
            [sys.executable, "-c", f"print({payload!r}, flush=True)"],
            os.path.join(td, "agy-stateless.out"), os.path.join(td, "agy-stateless.err"),
            timeout=5, heartbeat_sec=0, sid_out=None, summary_out=stateless_summary,
        )
        with open(stateless_summary, encoding="utf-8") as stream:
            stateless = json.load(stream)
        tests.append((
            "stateless agy persists stdout conversation_id in summary without sid_out",
            rc_stateless == 0 and stateless.get("session_id") == "cid-live"
            and stateless.get("exit_class") == "ok",
        ))

        out_m = os.path.join(td, "agy-multi.out")
        err_m = os.path.join(td, "agy-multi.err")
        sid_m = os.path.join(td, "agy-multi.sid")
        sum_m = os.path.join(td, "agy-multi.summary.json")
        pretty = "I1211 starting\n" + json.dumps({
            "conversation_id": "cid-pretty", "status": "SUCCESS",
            "response": "AGY_PRETTY",
            "usage": {"prompt_tokens": 11, "completion_tokens": 4},
        }, indent=2)
        rc_multi = run_streamed(
            "agy",
            [sys.executable, "-c", f"print({pretty!r}, flush=True)"],
            out_m, err_m, timeout=5, heartbeat_sec=0,
            sid_out=sid_m, summary_out=sum_m,
        )
        sid_m_txt = open(sid_m).read() if os.path.isfile(sid_m) else ""
        out_m_txt = open(out_m).read().strip() if os.path.isfile(out_m) else ""
        err_m_txt = open(err_m).read().strip() if os.path.isfile(err_m) else ""
        sum_m_obj = json.load(open(sum_m)) if os.path.isfile(sum_m) else {}
        tests.append((
            "agy pretty-printed multi-line JSON with leading log line parses cleanly",
            rc_multi == 0 and sid_m_txt == "cid-pretty" and out_m_txt == "AGY_PRETTY"
            and err_m_txt == "" and sum_m_obj.get("turns") == 1
            and (sum_m_obj.get("usage") or {}).get("out") == 4,
        ))

    # Quota alignment: Claude 5-hour limit via parser error_detail (Telemetry path)
    _pq = StreamParser("claude", time.monotonic(), cap)
    _pq.error_detail = "You've hit your 5-hour limit · resets 1:20am"
    _tq = Telemetry("claude", time.monotonic())
    tests.append((
        "claude 5-hour limit sets exit_class=quota",
        _tq.summary(1, _pq)["exit_class"] == "quota"
        and bool(_QUOTA_ERROR_RE.search("You've hit your 5-hour limit · resets 1:20am")),
    ))
    # Quota alignment via stderr file (run_streamed summary path)
    with tempfile.TemporaryDirectory() as _td:
        _o = os.path.join(_td, "o.txt")
        _e = os.path.join(_td, "e.txt")
        _s = os.path.join(_td, "s.json")
        _rc = run_streamed(
            "claude",
            [sys.executable, "-c", "import sys; sys.stderr.write(\"You've hit your 5-hour limit · resets 1:20am\\n\"); sys.exit(1)"],
            _o, _e, timeout=5, heartbeat_sec=0, summary_out=_s,
        )
        _summ = json.load(open(_s)) if os.path.isfile(_s) else {}
        tests.append((
            "claude 5-hour limit in stderr sets summary exit_class=quota",
            _rc == 1 and _summ.get("exit_class") == "quota",
        ))

    # P1-E04: auth/network failures are distinct, while quota and terminal signals retain precedence.
    for _label, _detail, _expected in (
            ('auth', 'HTTP 401: invalid api key', 'auth_error'),
            ('network', 'fetch failed: ECONNRESET during TLS handshake', 'network'),
            ('quota precedence', '401 unauthorized; quota exceeded', 'quota')):
        _ep = StreamParser('claude', time.monotonic(), cap)
        _ep.error_detail = _detail
        _et = Telemetry('claude', time.monotonic())
        tests.append((f'P1-E04 {_label} error_detail classifies as {_expected}',
                      _et.summary(1, _ep)['exit_class'] == _expected))
    _ep_terminal = StreamParser('claude', time.monotonic(), cap)
    _ep_terminal.error_detail = '401 unauthorized; connection refused'
    _et_terminal = Telemetry('claude', time.monotonic())
    tests.append(('P1-E04 timeout/killed/spawn exits are not relabelled auth or network',
                  _et_terminal.summary(142, _ep_terminal)['exit_class'].startswith('timeout_')
                  and _et_terminal.summary(137, _ep_terminal)['exit_class'] == 'killed'
                  and _et_terminal.summary(127, _ep_terminal)['exit_class'] == 'error'))
    for _label, _message, _expected in (
            ('auth', 'authentication failed: login required', 'auth_error'),
            ('network', 'dns lookup failed: ENOTFOUND api.example', 'network'),
            ('quota precedence', '401 unauthorized; rate limit exceeded', 'quota')):
        with tempfile.TemporaryDirectory() as _error_td:
            _eo = os.path.join(_error_td, 'o.txt')
            _ee = os.path.join(_error_td, 'e.txt')
            _es = os.path.join(_error_td, 's.json')
            _erc = run_streamed(
                'claude',
                [sys.executable, '-c',
                 f'import sys; sys.stderr.write({_message!r} + "\\n"); sys.exit(1)'],
                _eo, _ee, timeout=5, heartbeat_sec=0, summary_out=_es)
            _esum = json.load(open(_es)) if os.path.isfile(_es) else {}
            tests.append((f'P1-E04 {_label} stderr post-check classifies as {_expected}',
                          _erc == 1 and _esum.get('exit_class') == _expected))

    # Tightened quota detection: killed/timeout exits and benign prose are not quota
    _pq2 = StreamParser("claude", time.monotonic(), cap)
    _pq2.error_detail = "You've hit your 5-hour limit · resets 1:20am"
    _tq2 = Telemetry("claude", time.monotonic())
    tests.append((
        "killed/timeout exits (124,130,137,143) do not classify as quota",
        all(_tq2.summary(_rc2, _pq2)["exit_class"] == "killed" for _rc2 in (124, 130, 137, 143))
        and all(not _is_quota_error("quota exceeded", _rc2) for _rc2 in (124, 130, 137, 143)),
    ))
    tests.append((
        "benign prose mentioning 5-hour or rate limit alone does not classify as quota",
        not _QUOTA_ERROR_RE.search("We discussed the 5-hour window and the general rate limit concept.")
        and not _QUOTA_ERROR_RE.search("rate limit")
        and _QUOTA_ERROR_RE.search("rate limit exceeded") is not None
        and _QUOTA_ERROR_RE.search("status code: 429") is not None,
    ))
    # Negative signal normalization + rate_limit_error (P1d)
    _pq3 = StreamParser("claude", time.monotonic(), cap)
    _pq3.error_detail = "quota exceeded"
    _tq3 = Telemetry("claude", time.monotonic())
    tests.append((
        "negative signal rc -9 normalizes to 137 and is not quota, rate_limit_error is quota",
        _normalize_exit_rc(-9) == 137 and _normalize_exit_rc(-15) == 143 and _normalize_exit_rc(0) == 0
        and not _is_quota_error("quota exceeded", -9)
        and _tq3.summary(-9, _pq3)["exit_class"] == "killed"
        and bool(_QUOTA_ERROR_RE.search("rate_limit_error"))
        and _is_quota_error("rate_limit_error", 1) is True,
    ))
    with tempfile.TemporaryDirectory() as _td2:
        _o2 = os.path.join(_td2, "o.txt")
        _e2 = os.path.join(_td2, "e.txt")
        _s2 = os.path.join(_td2, "s.json")
        if not IS_WINDOWS:
            _rc_kill = run_streamed(
                "claude",
                [sys.executable, "-c", "import os, signal; os.kill(os.getpid(), signal.SIGKILL)"],
                _o2, _e2, timeout=5, heartbeat_sec=0, summary_out=_s2,
            )
            _summ_kill = json.load(open(_s2)) if os.path.isfile(_s2) else {}
            tests.append((
                "SIGKILL child returns 137 (not 247) with killed exit_class",
                _rc_kill == 137 and _summ_kill.get("exit_class") == "killed",
            ))

    # Activity-aware dynamic timeout: live end-to-end runs ---------------------
    def _pi_delta_child(count: int, interval: float, final_text: Optional[str] = None) -> List[str]:
        lines = [
            "import json, time",
            f"for i in range({int(count)}):",
            "    print(json.dumps({'type': 'message_update', 'assistantMessageEvent': {'type': 'text_delta', 'delta': 'tok%d ' % i}}), flush=True)",
            f"    time.sleep({float(interval)!r})",
        ]
        if final_text is not None:
            lines.append(
                "print(json.dumps({'type': 'message_end', 'message': {'role': 'assistant', 'stopReason': 'stop', "
                "'content': [{'type': 'text', 'text': %r}]}}), flush=True)" % final_text
            )
        return [sys.executable, "-c", "\n".join(lines)]

    def _load_json(path: str) -> Dict[str, Any]:
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}

    def _trace_events(path: str) -> List[Dict[str, Any]]:
        recs: List[Dict[str, Any]] = []
        try:
            with open(path, encoding="utf-8") as f:
                for ln in f:
                    try:
                        obj = json.loads(ln)
                    except Exception:
                        continue
                    if isinstance(obj, dict):
                        recs.append(obj)
        except Exception:
            pass
        return recs

    with tempfile.TemporaryDirectory() as _td3:
        # 1. Live active structured pi child extends past timeout=1 and completes.
        if _need("dynamic timeout: live active pi child extends past timeout=1 and completes cleanly", slow=True):
            _a_out, _a_err = os.path.join(_td3, "active.out"), os.path.join(_td3, "active.err")
            _a_trace, _a_sum = os.path.join(_td3, "active.trace.jsonl"), os.path.join(_td3, "active.summary.json")
            _rc_active = run_streamed(
                "pi", _pi_delta_child(9, 0.25, "DYN_OK"), _a_out, _a_err,
                timeout=1, heartbeat_sec=0, max_timeout=4, extend_step=1, active_window_sec=2.0,
                trace_out=_a_trace, summary_out=_a_sum,
            )
            _a_timing = _load_json(_a_sum).get("timing") or {}
            _a_out_txt = open(_a_out).read().strip() if os.path.isfile(_a_out) else ""
            _a_extend = [r for r in _trace_events(_a_trace) if r.get("ev") == "timeout_extend"]
            tests.append((
                "dynamic timeout: live active pi child extends past timeout=1 and completes cleanly",
                _rc_active == 0 and _a_out_txt == "DYN_OK"
                and (_a_timing.get("timeout_extensions") or 0) >= 1
                and (_a_timing.get("extra_occupied_s") or 0) > 0
                and _a_timing.get("timeout_mode") == "dynamic"
                and _a_timing.get("stop_reason") == "completed"
                and len(_a_extend) >= 1,
            ))

        # 2. Live silent/stalled child is NOT extended even with max_timeout=5.
        if _need("dynamic timeout: live silent child is not extended and exits 142 timeout_stalled", slow=True):
            _s_out, _s_err = os.path.join(_td3, "silent.out"), os.path.join(_td3, "silent.err")
            _s_sum = os.path.join(_td3, "silent.summary.json")
            _rc_silent = run_streamed(
                "pi", [sys.executable, "-c", "import time; time.sleep(10)"], _s_out, _s_err,
                timeout=1, heartbeat_sec=0, max_timeout=5, summary_out=_s_sum,
            )
            _s_summary = _load_json(_s_sum)
            _s_timing = _s_summary.get("timing") or {}
            tests.append((
                "dynamic timeout: live silent child is not extended and exits 142 timeout_stalled",
                _rc_silent == 142 and _s_summary.get("exit_class") == "timeout_stalled"
                and _s_timing.get("timeout_extensions") == 0
                and _s_timing.get("stop_reason") == "timeout_stalled",
            ))

        # 3. Live continuously active child stops at the max_timeout=2 cap.
        if _need("dynamic timeout: live continuously active child stops at max_timeout cap", slow=True):
            _c_out, _c_err = os.path.join(_td3, "cap.out"), os.path.join(_td3, "cap.err")
            _c_sum = os.path.join(_td3, "cap.summary.json")
            _rc_cap = run_streamed(
                "pi", _pi_delta_child(50, 0.2), _c_out, _c_err,
                timeout=1, heartbeat_sec=0, max_timeout=2, extend_step=1, active_window_sec=2.0,
                summary_out=_c_sum,
            )
            _c_timing = _load_json(_c_sum).get("timing") or {}
            _c_censor = _c_timing.get("censor_elapsed_s")
            tests.append((
                "dynamic timeout: live continuously active child stops at max_timeout cap",
                _rc_cap == 142 and _c_timing.get("stop_reason") == "timeout_max_cap"
                and isinstance(_c_censor, (int, float)) and _c_censor >= 2.0,
            ))

    # Activity-aware dynamic timeout: fast ProgressTracker / extension units ----
    def _pi_delta(text: str) -> Dict[str, Any]:
        return {"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": text}}

    def _pi_tool(phase: str, call_id: str, args: Any = None, is_error: bool = False, result: Any = None) -> Dict[str, Any]:
        if phase == "start":
            return {"type": "tool_execution_start", "toolCallId": call_id, "toolName": "bash", "args": args}
        return {"type": "tool_execution_end", "toolCallId": call_id, "toolName": "bash",
                "isError": is_error, "result": result}

    def _decide(snap: Dict[str, Any], **overrides: Any) -> Tuple[Optional[float], str]:
        kw: Dict[str, Any] = dict(
            detected_at=101.0, start_ts=100.0, deadline=101.0, max_deadline=110.0,
            last_grant_progress_seq=0, timeout_extensions=0, observability="structured",
            active_window_sec=2.0, extend_step=1.0, silent_tool_window_sec=180.0,
        )
        kw.update(overrides)
        return decide_timeout_extension(snap, **kw)

    # Same progress_seq cannot grant two extensions.
    pt_seq = ProgressTracker(100.0, "pi")
    pt_seq.feed_json("pi", _pi_delta("hello"), now=100.5)
    snap_seq = pt_seq.snapshot(101.0)
    seq_nd1, seq_reason1 = _decide(snap_seq)
    seq_nd2, seq_reason2 = _decide(
        snap_seq, detected_at=102.0, deadline=102.0,
        last_grant_progress_seq=snap_seq["progress_seq"], timeout_extensions=1,
    )
    tests.append((
        "progress tracker: same progress_seq cannot grant two extensions",
        snap_seq["progress_seq"] == 1 and seq_nd1 == 102.0 and seq_reason1 == "progress:text_delta"
        and seq_nd2 is None and seq_reason2 == "stalled",
    ))

    # Repeated identical failed tool calls -> loop_suspected; success resets.
    pt_loop = ProgressTracker(100.0, "pi")
    for i in range(LOOP_REPEAT_THRESHOLD):
        t_i = 100.1 + 0.2 * i
        pt_loop.feed_json("pi", _pi_tool("start", f"fail{i}", {"command": "make test"}), now=t_i)
        pt_loop.feed_json("pi", _pi_tool("end", f"fail{i}", is_error=True, result={"error": "exit 2: boom"}), now=t_i + 0.1)
    snap_loop = pt_loop.snapshot(101.0)
    loop_nd, loop_reason = _decide(snap_loop)
    pt_loop.feed_json("pi", _pi_tool("start", "ok1", {"command": "make fix"}), now=100.8)
    pt_loop.feed_json("pi", _pi_tool("end", "ok1", result={"output": "fixed"}), now=100.9)
    snap_reset = pt_loop.snapshot(101.0)
    reset_nd, reset_reason = _decide(snap_reset, last_grant_progress_seq=snap_loop["progress_seq"])
    tests.append((
        "progress tracker: repeated identical failed tool calls suppress extension; success resets",
        snap_loop["loop_suspected"] is True
        and snap_loop["repeated_fail_count"] >= LOOP_REPEAT_THRESHOLD
        and snap_loop["progress_seq"] == 1
        and loop_nd is None and loop_reason == "loop_suspected"
        and snap_reset["loop_suspected"] is False and snap_reset["repeated_fail_count"] == 0
        and snap_reset["last_successful_tool_ts"] == 100.9
        and reset_nd == 102.0 and reset_reason == "progress:tool_complete",
    ))

    # Concurrent tool calls tracked by tool_call_id.
    pt_conc = ProgressTracker(100.0, "pi")
    pt_conc.feed_json("pi", _pi_tool("start", "A", {"command": "sleep 5"}), now=100.1)
    pt_conc.feed_json("pi", _pi_tool("start", "B", {"command": "sleep 9"}), now=100.2)
    pt_conc.feed_json("pi", _pi_tool("end", "A", result={"output": "a"}), now=100.3)
    conc_tools = pt_conc.snapshot(100.4)["active_tools"]
    tests.append((
        "progress tracker: ending tool A does not end still-running concurrent tool B",
        list(conc_tools) == ["B"] and conc_tools["B"]["started_at"] == 100.2,
    ))

    # Silent-tool horizon cap.
    pt_tool = ProgressTracker(100.0, "pi")
    pt_tool.feed_json("pi", _pi_tool("start", "slow", {"command": "long build"}), now=100.5)
    snap_tool = pt_tool.snapshot(108.0)
    tool_nd, tool_reason = _decide(
        snap_tool, detected_at=108.0, deadline=108.0, max_deadline=1000.0,
        extend_step=60.0, silent_tool_window_sec=10.0,
    )
    past_nd, past_reason = _decide(
        snap_tool, detected_at=111.0, deadline=111.0, max_deadline=1000.0,
        extend_step=60.0, silent_tool_window_sec=10.0,
    )
    tests.append((
        "extension: silent tool cannot buy time past started_at + silent_tool_window_sec",
        tool_reason == "silent_tool" and tool_nd == 110.5 and tool_nd < 108.0 + 60.0
        and past_nd is None and past_reason == "stalled",
    ))

    # Opaque adapter: one step max, silence rejected.
    pt_opq = ProgressTracker(100.0, "generic")
    pt_opq.feed_plain("working on step one", now=100.5)
    snap_opq1 = pt_opq.snapshot(101.0)
    opq_nd1, opq_reason1 = _decide(snap_opq1, observability="opaque")
    pt_opq.feed_plain("working on step two", now=101.5)
    snap_opq2 = pt_opq.snapshot(102.0)
    opq_nd2, opq_reason2 = _decide(
        snap_opq2, observability="opaque", detected_at=102.0, deadline=102.0,
        last_grant_progress_seq=snap_opq1["progress_seq"], timeout_extensions=1,
    )
    silent_opq = ProgressTracker(100.0, "generic").snapshot(101.0)
    opq_nd3, opq_reason3 = _decide(silent_opq, observability="opaque")
    tests.append((
        "extension: opaque adapter caps at one step and rejects silence",
        pt_opq.observability == "opaque"
        and opq_nd1 == 102.0 and opq_reason1.startswith("progress:")
        and opq_nd2 is None and opq_reason2 == "opaque_cap"
        and opq_nd3 is None and opq_reason3 == "opaque_silent",
    ))

    # Settings validation.
    def _rejects(**kw: Any) -> bool:
        try:
            resolve_stream_timeout_settings("pi", **kw)
        except ValueError:
            return True
        return False

    ok_settings = resolve_stream_timeout_settings("pi", timeout=1, max_timeout=4, extend_step=1, active_window_sec=2.0)
    tests.append((
        "timeout settings validation rejects invalid max_timeout/extend_step/windows",
        _rejects(timeout=10, max_timeout=5)
        and _rejects(timeout=10, extend_step=-1)
        and _rejects(timeout=10, active_window_sec=-0.5)
        and _rejects(timeout=10, silent_tool_window_sec=0)
        and _rejects(timeout=10, silent_tool_window_sec=-1.0)
        and not _rejects(timeout=10, max_timeout=0)
        and ok_settings["dynamic_enabled"] is True and ok_settings["timeout_mode"] == "dynamic"
        and ok_settings["extend_step_s"] == 1.0 and ok_settings["active_window_s"] == 2.0,
    ))

    # P1 #1: streamed tool-call args must not defeat loop detection ------------
    pt_args = ProgressTracker(100.0, "pi")
    for i in range(LOOP_REPEAT_THRESHOLD):
        t_i = 100.1 + 0.2 * i
        pt_args.feed_json("pi", {"type": "message_update", "assistantMessageEvent": {
            "type": "toolcall_delta", "delta": '{"command": "make test"}'}}, now=t_i)
        pt_args.feed_json("pi", _pi_tool("start", f"argfail{i}", {"command": "make test"}), now=t_i + 0.05)
        pt_args.feed_json("pi", _pi_tool("end", f"argfail{i}", is_error=True, result={"error": "exit 2: boom"}), now=t_i + 0.1)
    snap_args = pt_args.snapshot(101.0)
    args_nd, args_reason = _decide(snap_args)
    # Output from the identical failing retry must not clear the flag ...
    pt_args.feed_json("pi", _pi_tool("start", "argfail_retry", {"command": "make test"}), now=100.75)
    pt_args.feed_json("pi", {"type": "tool_execution_update", "toolCallId": "argfail_retry",
                             "partialResult": {"output": "running tests"}}, now=100.76)
    snap_same = pt_args.snapshot(100.77)
    # ... but substantive output from a genuinely different tool call does.
    pt_args.feed_json("pi", _pi_tool("start", "other", {"command": "git status"}), now=100.8)
    pt_args.feed_json("pi", {"type": "tool_execution_update", "toolCallId": "other",
                             "partialResult": {"content": [{"type": "text", "text": "On branch main"}]}}, now=100.85)
    snap_other = pt_args.snapshot(101.0)
    tests.append((
        "loop detection: pi toolcall_delta between identical failing retries keeps loop_suspected",
        snap_args["loop_suspected"] is True
        and snap_args["repeated_fail_count"] >= LOOP_REPEAT_THRESHOLD
        and args_nd is None and args_reason == "loop_suspected"
        and snap_same["loop_suspected"] is True
        and snap_other["loop_suspected"] is False and snap_other["repeated_fail_count"] == 0,
    ))

    pt_cl = ProgressTracker(100.0, "claude")
    for i in range(LOOP_REPEAT_THRESHOLD):
        t_i = 100.1 + 0.2 * i
        pt_cl.feed_json("claude", {"type": "stream_event", "event": {"type": "content_block_delta", "delta": {
            "type": "input_json_delta", "partial_json": '{"command": "make test"}'}}}, now=t_i)
        pt_cl.feed_json("claude", {"type": "assistant", "message": {"content": [
            {"type": "tool_use", "id": f"tu{i}", "name": "Bash", "input": {"command": "make test"}}]}}, now=t_i + 0.05)
        pt_cl.feed_json("claude", {"type": "user", "message": {"content": [
            {"type": "tool_result", "tool_use_id": f"tu{i}", "is_error": True, "content": "exit 2: boom"}]}}, now=t_i + 0.1)
    snap_cl = pt_cl.snapshot(101.0)
    cl_nd, cl_reason = _decide(snap_cl)
    tests.append((
        "loop detection: claude input_json_delta between identical failing retries keeps loop_suspected",
        snap_cl["loop_suspected"] is True
        and snap_cl["repeated_fail_count"] >= LOOP_REPEAT_THRESHOLD
        and cl_nd is None and cl_reason == "loop_suspected",
    ))

    # P1 #3: metadata labels are never content ---------------------------------
    tests.append((
        "_has_substance ignores structural metadata such as type:text",
        not _has_substance({"type": "text_delta", "delta": {"type": "text_delta", "text": ""}})
        and not _has_substance([{"type": "text", "text": ""}])
        and not _has_substance({"type": "tool_result", "id": "x1", "status": "ok", "toolCallId": "c1", "name": "bash"})
        and _has_substance({"type": "text", "text": "real output"})
        and _has_substance([{"type": "text", "text": "x"}]),
    ))
    pt_meta = ProgressTracker(100.0, "pi")
    pt_meta.feed_json("pi", _pi_tool("start", "m1", {"command": "ls"}), now=100.1)
    meta_seq_before = pt_meta.snapshot(100.15)["progress_seq"]
    meta_upd1 = pt_meta.feed_json("pi", {"type": "tool_execution_update", "toolCallId": "m1",
                                         "partialResult": [{"type": "text", "text": ""}]}, now=100.2)
    meta_upd2 = pt_meta.feed_json("pi", {"type": "tool_execution_update", "toolCallId": "m1",
                                         "partialResult": {"type": "text_delta", "delta": {"type": "text_delta", "text": ""}}}, now=100.3)
    meta_seq_after = pt_meta.snapshot(100.4)["progress_seq"]
    opq_meta = ProgressTracker(100.0, "agy")
    meta_plain = opq_meta.feed_plain(json.dumps({"type": "text_delta", "delta": {"type": "text_delta", "text": ""}}), now=100.2)
    meta_json = opq_meta.feed_json("agy", {"type": "message", "content": [{"type": "text", "text": ""}]}, now=100.3)
    meta_root = opq_meta.feed_json("agy", {"type": "text_delta", "role": "assistant", "text": ""}, now=100.35)
    tests.append((
        "metadata-only tool updates / opaque JSON do not advance progress_seq",
        meta_seq_before == 1 and not meta_upd1 and not meta_upd2 and meta_seq_after == 1
        and not meta_plain and not meta_json and not meta_root
        and not _opaque_json_substantive({"type": "text_delta", "role": "assistant", "text": ""})
        and opq_meta.snapshot(100.4)["progress_seq"] == 0,
    ))

    # P1 #4: replayed Codex completions never manufacture progress -------------
    pt_cx = ProgressTracker(100.0, "codex")
    cx_msg = {"type": "item.completed", "item": {"id": "item_1", "type": "agent_message", "text": "All tests pass."}}
    cx_msg_first = pt_cx.feed_json("codex", cx_msg, now=100.1)
    cx_seq_msg = pt_cx.snapshot(100.1)["progress_seq"]
    cx_msg_replay = pt_cx.feed_json("codex", cx_msg, now=100.2)
    cx_msg_replay_newid = pt_cx.feed_json("codex", {"type": "item.completed", "item": {
        "id": "item_9", "type": "agent_message", "text": "All tests pass."}}, now=100.25)
    pt_cx.feed_json("codex", {"type": "item.started", "item": {
        "id": "item_2", "type": "command_execution", "command": "pytest"}}, now=100.3)
    cx_tool = {"type": "item.completed", "item": {"id": "item_2", "type": "command_execution", "command": "pytest",
                                                  "aggregated_output": "ok", "exit_code": 0, "status": "completed"}}
    cx_tool_first = pt_cx.feed_json("codex", cx_tool, now=100.4)
    cx_seq_tool = pt_cx.snapshot(100.4)["progress_seq"]
    cx_tool_replay = pt_cx.feed_json("codex", cx_tool, now=100.5)
    cx_only = {"type": "item.completed", "item": {"id": "item_3", "type": "command_execution", "command": "ls",
                                                  "aggregated_output": "a.py", "exit_code": 0, "status": "completed"}}
    cx_only_first = pt_cx.feed_json("codex", cx_only, now=100.6)
    cx_seq_only = pt_cx.snapshot(100.6)["progress_seq"]
    cx_only_replay = pt_cx.feed_json("codex", cx_only, now=100.7)
    snap_cx = pt_cx.snapshot(100.8)
    tests.append((
        "codex replayed item.completed (message and tool) never increments progress_seq",
        cx_msg_first and cx_seq_msg == 1 and not cx_msg_replay and not cx_msg_replay_newid
        and cx_tool_first and cx_seq_tool == 3 and not cx_tool_replay
        and cx_only_first and cx_seq_only == 4 and not cx_only_replay
        and snap_cx["progress_seq"] == 4 and snap_cx["active_tools"] == {}
        and snap_cx["last_successful_tool_ts"] == 100.6,
    ))

    # P1 #2: blocked stderr (including startup banner) cannot stall the watchdog
    # or let a late announcer overwrite terminal worker status -----------------
    class _BlockingStderr:
        def __init__(self) -> None:
            self.gate = threading.Event()
            self.blocked = threading.Event()

        def write(self, s: str) -> int:
            self.blocked.set()
            self.gate.wait(15.0)
            return len(s)

        def flush(self) -> None:
            pass

    if _need("watchdog enforces max_timeout while stderr blocks from startup and late announcer cannot overwrite terminal status", slow=True):
        _blk = _BlockingStderr()
        with tempfile.TemporaryDirectory() as _td4:
            _b_sum = os.path.join(_td4, "blocked.summary.json")
            _b_status_dir = os.path.join(_td4, "status")
            try:
                with patch.object(sys, "stderr", _blk):
                    _rc_blk = run_streamed(
                        "pi", _pi_delta_child(50, 0.2), os.path.join(_td4, "b.out"), os.path.join(_td4, "b.err"),
                        timeout=1, heartbeat_sec=0, max_timeout=2, extend_step=1, active_window_sec=2.0,
                        status_dir=_b_status_dir, summary_out=_b_sum,
                    )
            finally:
                _blk.gate.set()
            time.sleep(0.1)
            _b_status = _load_json(os.path.join(_b_status_dir, f"{os.getpid()}.json"))
            _b_timing = _load_json(_b_sum).get("timing") or {}
            _b_censor = _b_timing.get("censor_elapsed_s")
            tests.append((
                "watchdog enforces max_timeout while stderr blocks from startup and late announcer cannot overwrite terminal status",
                _blk.blocked.is_set() and _rc_blk == 142
                and _b_timing.get("stop_reason") == "timeout_max_cap"
                and (_b_timing.get("timeout_extensions") or 0) >= 1
                and isinstance(_b_censor, (int, float)) and 2.0 <= _b_censor < 2.6
                and _b_status.get("state") == "timeout",
            ))

    # Track 1A #1: Claude stream_event merge + timed-out fallback model_ms ----
    _clk = [100.0]
    _c_parser = StreamParser("claude", 100.0, cap)
    _c_tel = Telemetry("claude", 100.0)
    with patch("time.monotonic", side_effect=lambda: _clk[0]):
        for _t, _frame in [
            (100.0, {"type": "stream_event", "event": {"type": "message_start", "message": {
                "id": "msg_1", "model": "claude-sonnet-4-5",
                "usage": {"input_tokens": 10, "cache_creation_input_tokens": 200,
                          "cache_read_input_tokens": 5000, "output_tokens": 1}}}}),
            (100.2, {"type": "assistant", "message": {
                "id": "msg_1", "model": "claude-sonnet-4-5",
                "usage": {"input_tokens": 10, "cache_creation_input_tokens": 200,
                          "cache_read_input_tokens": 5000, "output_tokens": 4},
                "content": [{"type": "tool_use", "id": "tu_1", "name": "Bash", "input": {"command": "pytest"}}]}}),
            (101.7, {"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": "tu_1", "is_error": False, "content": "ok"}]}}),
            (102.0, {"type": "stream_event", "event": {"type": "message_delta", "usage": {
                "output_tokens": 120, "output_tokens_details": {"thinking_tokens": 40}}}}),
        ]:
            _clk[0] = _t
            _c_tel.feed(_frame)
            _c_parser.feed_line(json.dumps(_frame) + "\n")
    _c_sum = _c_tel.summary(142, _c_parser, now=102.5)
    _cu = _c_tel.usage()
    tests.append((
        "claude stream_event message_start/delta merge without id on delta preserves usage and timed-out model_ms excludes tools",
        len(_c_tel.turns) == 1 and _cu["in_total"] == 5210 and _cu["out"] == 120 and _cu["reasoning"] == 40
        and _c_tel.turns["msg_1"]["turn_start_ts"] == 100.0 and _c_tel.turns["msg_1"]["turn_end_ts"] == 102.0
        and _c_sum["exit_class"] == "timeout_working" and _c_sum["timing"]["model_ms"] == 500
        and _c_sum["timing"]["tool_ms"] == 1500,
    ))
    _clk2 = [200.0]
    _c2_tel = Telemetry("claude", 200.0)
    with patch("time.monotonic", side_effect=lambda: _clk2[0]):
        for _t, _frame in [
            (200.0, {"type": "stream_event", "event": {"type": "message_start", "message": {
                "id": "msg_2", "model": "claude-opus-5-5",
                "usage": {"input_tokens": 50, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0, "output_tokens": 1}}}}),
            (200.5, {"type": "stream_event", "event": {"type": "message_delta", "usage": {
                "output_tokens": 80, "thinking_tokens": 15}}}),
            (201.0, {"type": "assistant", "message": {
                "id": "msg_2", "model": "claude-opus-5-5",
                "usage": {"input_tokens": 50, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0, "output_tokens": 4},
                "content": []}}),
        ]:
            _clk2[0] = _t
            _c2_tel.feed(_frame)
    _c2_sum = _c2_tel.summary(142, StreamParser("claude", 200.0, cap), now=201.5)
    _c2_tel.feed({"type": "result", "duration_api_ms": 777, "usage": {"input_tokens": 50, "cache_read_input_tokens": 0,
                                                                     "cache_creation_input_tokens": 0, "output_tokens": 80}})
    tests.append((
        "claude late assistant placeholder never shrinks message_delta output and result duration_api_ms wins",
        _c2_tel.usage()["out"] == 80 and _c2_tel.usage()["reasoning"] == 15
        and _c2_sum["timing"]["model_ms"] == 1000 and _c2_tel.summary(0, StreamParser("claude", 200.0, cap))["timing"]["model_ms"] == 777,
    ))

    # Track 1A #2: Muse run.usage capture + top-level reasoning_tokens --------
    _mu_norm = normalize_usage({"input_tokens": 491775, "cached_tokens": 358724, "output_tokens": 2886,
                                "reasoning_tokens": 855, "completion_tokens_details": {"reasoning_tokens": 999}}, "muse")
    _muse_run = {"schema_version": 1, "payload_type": "run.usage", "payload": {
        "command_id": "cmd-1", "models": [
            {"model": "muse-wonder-1.0", "calls": 6, "input_tokens": 491775,
             "cached_tokens": 358724, "output_tokens": 2886, "reasoning_tokens": 855},
            {"model": "muse-wonder-1.0-mini", "calls": 1, "input_tokens": 100,
             "cached_tokens": 0, "output_tokens": 14, "reasoning_tokens": 4},
        ]}}
    _mu_tel = Telemetry("muse", time.monotonic())
    _mu_tel.feed(_muse_run)
    _mu_tel.feed(_muse_run)  # repeated cumulative snapshot must not double count
    _mu_tel.feed({"schema_version": 1, "payload_type": "run.terminal.completed", "payload": {
        "command_id": "cmd-1", "terminal": "completed", "text": "done", "usage": {"input": 999, "output": 999}}})
    _mu_fb = Telemetry("muse", time.monotonic())
    _mu_fb.feed({"schema_version": 1, "payload_type": "run.terminal.completed", "payload": {
        "task_id": "t-fb", "usage": {"input": 30, "cacheRead": 0, "cacheWrite": 0, "output": 5}}})
    _mu_u = _mu_tel.usage()
    tests.append((
        "muse top-level reasoning_tokens preferred, run.usage dedupes repeated frames and suppresses terminal double-count with fallback intact",
        _mu_norm["reasoning"] == 855 and _mu_norm["cache_write"] is None and _mu_norm["in_total"] == 491775
        and len(_mu_tel.turns) == 2 and _mu_tel.turns["muse:cmd-1:muse-wonder-1.0"]["model"] == "muse-wonder-1.0"
        and _mu_u["in_total"] == 491875 and _mu_u["out"] == 2900 and _mu_u["reasoning"] == 859
        and len(_mu_fb.turns) == 1 and _mu_fb.usage()["out"] == 5,
    ))

    # Track 1A #3: OMP reasoningTokens fallback -------------------------------
    _omp_n = normalize_usage({"input": 100, "cacheRead": 20, "cacheWrite": 10, "output": 30, "reasoningTokens": 12}, "omp")
    _omp_tel = Telemetry("omp", time.monotonic())
    _omp_tel.feed({"type": "message_end", "message": {"role": "assistant", "responseId": "r1",
                  "usage": {"input": 50, "output": 20, "cacheRead": 0, "cacheWrite": 0, "reasoningTokens": 7}}})
    tests.append((
        "omp reasoningTokens fallback populates reasoning when reasoning absent",
        _omp_n["reasoning"] == 12 and _omp_tel.usage()["reasoning"] == 7
        and normalize_usage({"input": 1, "output": 20, "reasoning": 3, "reasoningTokens": 9}, "omp")["reasoning"] == 3,
    ))

    # Track 1A #4: Headless agy stream-json observability, steps & usage ------
    _agy_frames = [
        {"event": "init", "conversation_id": "conv-agy-1", "init": {"model": "gemini-4-pro", "cwd": "/tmp", "tools": ["read_file"]}},
        {"event": "step_update", "step_update": {"conversation_id": "conv-agy-1", "step_index": 0,
                                                  "state": "DONE", "step_type": "user_input"}},
        {"event": "step_update", "step_update": {"conversation_id": "conv-agy-1", "step_index": 2,
                                                  "state": "ACTIVE", "step_type": "agent_response", "text_delta": ""}},
        {"event": "step_update", "step_update": {"conversation_id": "conv-agy-1", "step_index": 1, "state": "ACTIVE",
                                                  "step_type": "tool", "tool_name": "read_file",
                                                  "tool_info": {"name": "read_file", "parameters": {"file_path": "app.py"}}}},
        {"event": "step_update", "step_update": {"conversation_id": "conv-agy-1", "step_index": 1, "state": "DONE",
                                                  "step_type": "tool", "tool_name": "read_file", "duration_seconds": 0.25}},
        {"event": "step_update", "step_update": {"conversation_id": "conv-agy-1", "step_index": 2, "state": "ACTIVE",
                                                  "step_type": "agent_response", "text_delta": "Hello "}},
        {"event": "step_update", "step_update": {"conversation_id": "conv-agy-1", "step_index": 2, "state": "DONE",
                                                  "step_type": "agent_response", "duration_seconds": 1.2,
                                                  "usage": {"input_tokens": 100, "output_tokens": 40, "thinking_tokens": 10,
                                                            "cache_read_tokens": 200, "total_tokens": 350}}},
        {"event": "result", "result": {"conversation_id": "conv-agy-1", "status": "SUCCESS", "response": "Hello world",
                                        "duration_seconds": 2.5, "num_turns": 1,
                                        "usage": {"input_tokens": 300, "output_tokens": 120, "cache_read_tokens": 400}}},
    ]
    _agy_clk = [100.0]
    _ap = StreamParser("agy", 100.0, cap)
    _at = Telemetry("agy", 100.0)
    _apt = ProgressTracker(100.0, "agy")
    _seqs = []
    with patch("time.monotonic", side_effect=lambda: _agy_clk[0]):
        for _i, (_t, _fr) in enumerate(zip((100.0, 100.1, 100.2, 100.3, 100.55, 101.0, 101.5, 102.0), _agy_frames)):
            _agy_clk[0] = _t
            _ap.feed_line(json.dumps(_fr) + "\n")
            _at.feed(_fr)
            _apt.feed_json("agy", _fr, now=_agy_clk[0])
            _seqs.append(_apt.snapshot(_agy_clk[0])["progress_seq"])
        _at.feed(_agy_frames[-2])  # repeated DONE step_update must not double count
        _asum = _at.summary(0, _ap, now=105.0)
    _au = _at.usage()
    tests.append((
        "agy stream-json captures conversation_id, live tool durationMs, per-step usage without result double-count, model_ms and boot/ttft",
        _ap.session_id == "conv-agy-1" and _ap.model_name == "gemini-4-pro" and _ap.result_text() == "Hello world"
        and _ap.step_count == 1 and _ap.steps[0]["dur_ms"] == 250 and not _ap.is_error
        and list(_at.turns) == ["agy:step:2"] and _au["in_total"] == 700 and _au["out"] == 120 and _au["reasoning"] == 10
        and _at.tools[0]["duration_ms"] == 250 and _asum["observability"] == "structured"
        and _asum["timing"]["model_ms"] == 1200 and _asum["timing"]["tool_ms"] == 250
        and _asum["timing"]["boot_ms"] is not None and _asum["timing"]["ttft_ms"] is not None,
    ))
    tests.append((
        "agy stream-json ProgressTracker advances only on live tool/text_delta steps and ignores empty metadata/result",
        _seqs == [0, 0, 0, 1, 2, 3, 3, 3] and _apt.observability == "structured",
    ))
    _at_res = Telemetry("agy", 100.0)
    _at_res.feed(_agy_frames[0])
    _at_res.feed(_agy_frames[-1])
    _ap_init = StreamParser("agy", 100.0, cap)
    _ap_init.feed_line(json.dumps(_agy_frames[0]) + "\n")
    tests.append((
        "agy result.usage fallback recorded when no per-step usage exists and init alone survives timeout with session_id",
        len(_at_res.turns) == 1 and _at_res.usage()["out"] == 120 and _ap_init.session_id == "conv-agy-1",
    ))

    # Wave 1: resumed result.usage is conversation-lifetime, never invocation-local.
    def wave1_step(idx, inp, cache, out):
        return {'event': 'step_update', 'step_update': {
            'conversation_id': 'wave1-session', 'step_index': idx, 'state': 'DONE',
            'step_type': 'agent_response', 'duration_seconds': 0.1,
            'usage': dict(input_tokens=inp, cache_read_tokens=cache, cache_write_tokens=0, output_tokens=out, thinking_tokens=0)}}
    lifetime = dict(input_tokens=599625, cache_read_tokens=8532895, cache_write_tokens=0,
                    output_tokens=90385, thinking_tokens=0)
    prior = Telemetry('agy', 100.0)
    for idx in range(37):
        prior.feed(wave1_step(idx, 8503 + (idx < 16), 170106 + (idx < 32), 2235 + (idx < 3)))
    resumed_frames = [wave1_step(37 + idx, 31666 if idx < 8 else 31670,
                               248771 if idx < 8 else 248773, 854 if idx < 8 else 855) for idx in range(9)]
    resume_trace = io.StringIO()
    resumed = Telemetry('agy', 100.0, trace=resume_trace, agy_resume=True, expected_sid='wave1-session')
    for frame in resumed_frames:
        resumed.feed(frame)
    resumed.feed(resumed_frames[-1])  # repeated DONE must replace, not add.
    cumulative_result = {'event': 'result', 'result': {'conversation_id': 'wave1-session', 'usage': lifetime}}
    resumed.feed(cumulative_result)
    delta = resumed.usage()
    resume_summary = resumed.summary(0, StreamParser('agy', 100.0, cap), now=101)
    tests.append(('Wave1 37+9 resume uses exact 2531626 invocation delta, never 9222905 lifetime tokens',
                  len(prior.turns) == 37 and len(resumed.turns) == 9
                  and prior.usage()['in_total'] + prior.usage()['out'] == 6691279
                  and delta['in_uncached'] == 284998 and delta['cache_read'] == 2238941 and delta['out'] == 7687
                  and delta['in_total'] + delta['out'] == 2531626 and delta['coverage'] == 'full'
                  and delta['usage_source'] == 'agy_steps' and delta['usage_semantics'] == 'invocation_v1'
                  and resume_summary['turns'] == 9 and resume_summary['usage_source'] == 'agy_steps'
                  and resume_summary['usage_semantics'] == 'invocation_v1'
                  and all(json.loads(line)['usage']['out'] < lifetime['output_tokens'] for line in resume_trace.getvalue().splitlines())))
    third = Telemetry('agy', 100.0, agy_resume=True, expected_sid='wave1-session')
    third.feed(wave1_step(46, 123, 456, 7))
    third.feed({'event': 'result', 'result': {'usage': dict(lifetime, input_tokens=599748,
                                                           cache_read_tokens=8533351, output_tokens=90392)}})
    tests.append(('Wave1 third resume remains invocation-local without previous invocation baseline',
                  third.usage()['in_total'] + third.usage()['out'] == 586 and third.usage()['coverage'] == 'full'))
    for frame in (cumulative_result, {'type': 'result', 'usage': lifetime}, {'type': 'usage', 'usage': lifetime}, {'usage': lifetime}):
        sink = io.StringIO()
        only_result = Telemetry('agy', 100.0, trace=sink, agy_resume=True)
        only_result.feed(frame)
        tests.append(('Wave1 resumed result-only without cursor is unbillable: ' + str(frame.get('event') or frame.get('type') or 'flat'),
                      only_result.usage()['coverage'] == 'none' and only_result.usage()['in_total'] is None
                      and not only_result.turns and sink.getvalue() == ''))
    incomplete = Telemetry('agy', 100.0, agy_resume=True, expected_sid='wave1-session')
    for frame in resumed_frames[:-1]:
        incomplete.feed(frame)
    missing_step = {'event': 'step_update', 'step_update': dict(resumed_frames[-1]['step_update'], usage={})}
    incomplete.feed(missing_step)
    incomplete.feed(cumulative_result)
    tests.append(('Wave1 missing response usage yields partial observed step sums, never reconciles result',
                  incomplete.usage()['coverage'] == 'partial' and incomplete.usage()['out'] == 6832
                  and incomplete.summary(0, StreamParser('agy', 100.0, cap), now=101)['turns'] == 9))
    partial_step = Telemetry('agy', 100.0, agy_resume=True)
    partial_step.feed({'event': 'step_update', 'step_update': {'step_index': 1, 'step_type': 'agent_response',
                       'state': 'DONE', 'usage': {'input_tokens': 12, 'output_tokens': 3}}})
    partial_step.feed(cumulative_result)
    zero_step = Telemetry('agy', 100.0, agy_resume=True)
    zero_step.feed(wave1_step(1, 0, 0, 0))
    tests.append(('Wave1 partial counters remain observed and explicit all-zero complete steps are valid',
                  partial_step.usage()['coverage'] == 'partial' and partial_step.usage()['in_uncached'] == 12
                  and partial_step.usage()['out'] == 3 and zero_step.usage()['coverage'] == 'full'
                  and zero_step.usage()['in_total'] == 0))
    audit_partial = Telemetry('agy', 100.0, agy_resume=True, expected_sid='wave1-session')
    audit_partial.feed(wave1_step(1, 10, 100000, 2))
    audit_partial.feed({'event': 'step_update', 'step_update': {'conversation_id': 'wave1-session',
                       'step_index': 2, 'step_type': 'agent_response', 'state': 'DONE',
                       'usage': {'input_tokens': 12, 'output_tokens': 3}}})
    audit_partial.feed(cumulative_result)
    with patch.object(audit_partial, '_agy_transcript_usage', return_value=None) as fallback:
        audit_usage = audit_partial.usage()
    tests.append(('audit P1 partial resumed step preserves complete step cache counters and triggers fallback',
                  audit_usage['cache_read'] == 100000 and audit_usage['in_uncached'] == 22
                  and audit_usage['in_total'] == 100022 and audit_usage['out'] == 5
                  and audit_usage['coverage'] == 'partial' and fallback.call_count == 1))
    import importlib.util
    budget_spec = importlib.util.spec_from_file_location('stream_audit_budget',
                                                        os.path.join(os.path.dirname(__file__), 'agent-budget.py'))
    budget_module = importlib.util.module_from_spec(budget_spec)
    budget_spec.loader.exec_module(budget_module)
    audit_api, audit_cash = budget_module.price_usage(
        audit_usage, 'claude-sonnet-5-5', 'agy-3p', prices={'models': {
            'claude-sonnet-5-5': dict(input=2, output=10, cache_read=0.1, cache_write=2.5)}})
    tests.append(('audit Round2 partial aggregate remains billable with consistent observed input totals',
                  audit_api is not None and math.isclose(audit_api, 0.010094) and audit_cash is None))
    for missing_key in USAGE_KEYS:
        audit_sum = Telemetry('pi', 100.0)
        known = dict(in_uncached=10, cache_read=0, cache_write=0, in_total=10, out=2, reasoning=1, coverage='full')
        later = dict(known, **{missing_key: None}, coverage='partial')
        audit_sum.turns = {'first': {'usage': known}, 'later': {'usage': later}}
        summed = audit_sum.usage()
        tests.append(('audit P1 usage sums observed counters without erasing known ' + missing_key,
                      summed[missing_key] == (20 if missing_key == 'in_total' else known[missing_key])
                      and summed['coverage'] == 'partial'
                      and all(summed[k] == 2 * known[k] for k in USAGE_KEYS if k != missing_key)))
    audit_missing = Telemetry('pi', 100.0)
    audit_missing.turns = {'partial': {'usage': dict.fromkeys(USAGE_KEYS, None) | {'coverage': 'full'}}}
    tests.append(('audit P1 no observed counters stay unknown and malformed full rows cannot claim full coverage',
                  all(audit_missing.usage()[k] is None for k in USAGE_KEYS)
                  and audit_missing.usage()['coverage'] == 'partial'))
    tests.append(('Wave1 non-resume reconciliation is unchanged and marked invocation_v1',
                  _at.usage()['in_total'] == 700 and _at_res.usage()['out'] == 120
                  and _at.usage()['usage_semantics'] == 'invocation_v1'
                  and _at.summary(0, _ap, now=105)['usage_source'] == 'agy_steps'))

    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td:
        td = os.path.realpath(td)
        logdir = os.path.join(td, 'wave1-session', '.system_generated', 'logs')
        os.makedirs(logdir)
        transcript_path = os.path.join(logdir, 'transcript.jsonl')
        baseline = b'{"type":"PLANNER_RESPONSE","step_index":1,"input_tokens":99999999}\n'
        with open(transcript_path, 'wb') as stream:
            stream.write(baseline)
        info = os.stat(transcript_path)
        cursor = dict(version=1, session_id='wave1-session', transcript_path=transcript_path,
                      offset=len(baseline), inode=[info.st_dev, info.st_ino],
                      anchor=hashlib.sha256(baseline).hexdigest())
        cursor_file = os.path.join(td, 'cursor.json')
        with open(cursor_file, 'w') as stream:
            json.dump(cursor, stream)
        recovered = Telemetry('agy', 100.0, agy_resume=True, expected_sid='wave1-session', transcript_cursor=cursor_file)
        for frame in resumed_frames[:-1]:
            recovered.feed(frame)
        recovered.feed(missing_step)
        recovered.feed(cumulative_result)
        with open(transcript_path, 'ab') as stream:
            for frame in resumed_frames:
                step = frame['step_update']
                stream.write((json.dumps(dict(step['usage'], type='PLANNER_RESPONSE', step_index=step['step_index'],
                                              conversation_id='wave1-session')) + '\n').encode())
        transcript_before = open(transcript_path, 'rb').read()
        ru = recovered.usage()
        tests.append(('Wave1 safe transcript cursor repairs incomplete steps using only newly appended planner responses',
                      ru['coverage'] == 'full' and ru['usage_source'] == 'agy_transcript'
                      and ru['in_total'] + ru['out'] == 2531626
                      and recovered.summary(0, StreamParser('agy', 100.0, cap), now=101)['turns'] == 9
                      and open(transcript_path, 'rb').read() == transcript_before))
        for spec in (cursor, json.dumps(cursor)):
            result_cursor = Telemetry('agy', 100.0, agy_resume=True, expected_sid='wave1-session', transcript_cursor=spec)
            result_cursor.feed(cumulative_result)
            tests.append(('Wave1 result-only resume with pre-captured cursor recovers invocation, not lifetime ' + type(spec).__name__,
                          result_cursor.usage()['coverage'] == 'full'
                          and result_cursor.usage()['in_total'] + result_cursor.usage()['out'] == 2531626))
        for label, bad in (
            ('SID', dict(cursor, session_id='another-session')),
            ('anchor', dict(cursor, anchor='bad')),
            ('inode', dict(cursor, inode=[0, 0])),
            ('offset', dict(cursor, offset=-1)),
            ('version', dict(cursor, version=0)),
        ):
            invalid = Telemetry('agy', 100.0, agy_resume=True, expected_sid='wave1-session', transcript_cursor=bad)
            invalid.feed(resumed_frames[0])
            invalid.feed(missing_step)
            invalid.feed(cumulative_result)
            tests.append(('Wave1 invalid transcript cursor falls back to partial observed usage: ' + label,
                          invalid.usage()['coverage'] == 'partial' and invalid.usage()['out'] == 854))
        mismatched = Telemetry('agy', 100.0, agy_resume=True, expected_sid='other-session', transcript_cursor=cursor)
        mismatched.feed(resumed_frames[0])
        mismatched.feed(cumulative_result)
        tests.append(('Wave1 observed SID mismatch cannot claim full coverage or use transcript fallback',
                      mismatched.usage()['coverage'] == 'partial' and mismatched.usage()['out'] == 854))
        if not IS_WINDOWS:
            os.rename(transcript_path, transcript_path + '.real')
            os.symlink(transcript_path + '.real', transcript_path)
            tests.append(('Wave1 transcript leaf symlink is rejected', recovered.usage()['coverage'] == 'partial'))
            os.unlink(transcript_path)
            os.rename(transcript_path + '.real', transcript_path)
        for extra in (b'{"type":"PLANNER_RESPONSE"', b'{"type":"PLANNER_RESPONSE","step_index":99}\n',
                      b'{"type":"GENERIC","conversation_id":"foreign-session"}\n'):
            with open(transcript_path, 'wb') as stream:
                stream.write(transcript_before + extra)
            tests.append(('Wave1 incomplete or ambiguous transcript append is never charged as complete ' + repr(extra[:35]),
                          recovered.usage()['coverage'] == 'partial' and recovered.usage()['out'] == 6832))

    with tempfile.TemporaryDirectory(dir=os.environ.get('AGY_SCRATCH')) as td:
        raw = ''.join(json.dumps(frame) + '\n' for frame in resumed_frames + [cumulative_result])
        out, err, summary_path, trace_path, raw_path = [os.path.join(td, name) for name in ('out', 'err', 'summary.json', 'trace.jsonl', 'raw.gz')]
        proc = subprocess.run([sys.executable, os.path.abspath(__file__), '--backend', 'agy', '--agy-resume',
                               '--expected-sid', 'wave1-session', '--out', out, '--err', err,
                               '--summary-out', summary_path, '--trace-out', trace_path, '--stream-gz', raw_path,
                               '--', sys.executable, '-c', 'import sys;sys.stdout.buffer.write(' + repr(raw.encode('utf-8')) + ')'],
                              capture_output=True, timeout=15)
        with open(summary_path) as stream:
            saved = json.load(stream)
        with gzip.open(raw_path, 'rt') as stream:
            retained = stream.read()
        tests.append(('Wave1 CLI resume flags propagate to summary, while gzip retains exact cumulative raw stream',
                      proc.returncode == 0 and retained == raw and saved['turns'] == 9
                      and saved['usage']['in_total'] + saved['usage']['out'] == 2531626
                      and saved['usage_semantics'] == 'invocation_v1' and saved['usage_source'] == 'agy_steps'))

    # Round-1 audit regression tests ------------------------------------------
    # Fix 1: synthetic placeholders rejected before active-id / raw-usage mutation.
    _g_clk = [50.0]
    _g_tel = Telemetry("claude", 50.0)
    with patch("time.monotonic", side_effect=lambda: _g_clk[0]):
        _g_tel.feed({"type": "assistant", "message": {"id": "real-1", "model": "claude-opus-5-5",
                      "usage": {"input_tokens": 100, "cache_read_input_tokens": 0,
                                "cache_creation_input_tokens": 0, "output_tokens": 10}}})
        _g_clk[0] = 51.0
        _g_tel.feed({"type": "stream_event", "event": {"type": "message_start", "message": {
            "id": "real-1", "model": "<synthetic>",
            "usage": {"input_tokens": 999, "output_tokens": 999}}}})
        _g_tel.feed({"type": "stream_event", "event": {"type": "message_start", "message": {
            "id": "syn-empty", "model": "<synthetic>", "usage": {}}}})
        _g_tel.feed({"type": "stream_event", "event": {"type": "message_delta",
                      "usage": {"output_tokens": 40}}})
    _g_u = _g_tel.usage()
    tests.append((
        "Round1 claude synthetic guard rejects placeholders before active-id and raw-usage mutation",
        _g_tel._active_claude_msg_id == "real-1"
        and "syn-empty" not in _g_tel._claude_raw_usage and "syn-empty" not in _g_tel.turns
        and len(_g_tel.turns) == 1 and _g_u["in_total"] == 100 and _g_u["out"] == 40,
    ))

    # Fix 2: empty message_start defers turn creation; result.usage reconciles missing buckets.
    _ph_clk = [60.0]
    _ph_tel = Telemetry("claude", 60.0)
    with patch("time.monotonic", side_effect=lambda: _ph_clk[0]):
        _ph_tel.feed({"type": "stream_event", "event": {"type": "message_start", "message": {
            "id": "msg-empty", "model": "claude-opus-5-5"}}})
        _ph_no_turn = "msg-empty" not in _ph_tel.turns
        _ph_clk[0] = 62.0
        _ph_tel.feed({"type": "result", "usage": {
            "input_tokens": 120, "cache_read_input_tokens": 80, "cache_creation_input_tokens": 0,
            "output_tokens": 30, "thinking_tokens": 12}})
    _ph_u = _ph_tel.usage()
    _pc_tel = Telemetry("claude", 60.0)
    _pc_tel.feed({"type": "stream_event", "event": {"type": "message_start", "message": {
        "id": "msg-part", "model": "claude-opus-5-5",
        "usage": {"input_tokens": 100, "output_tokens": 2}}}})
    _pc_tel.feed({"type": "result", "usage": {
        "input_tokens": 100, "cache_read_input_tokens": 50, "cache_creation_input_tokens": 25,
        "output_tokens": 40, "output_tokens_details": {"thinking_tokens": 15}}})
    _pc_u = _pc_tel.usage()
    tests.append((
        "Round1 claude empty message_start defers turn creation and result.usage fills missing buckets",
        _ph_no_turn and "result-fallback" in _ph_tel.turns
        and _ph_u["coverage"] == "full" and _ph_u["in_total"] == 200 and _ph_u["out"] == 30 and _ph_u["reasoning"] == 12
        and list(_pc_tel.turns) == ["msg-part"] and _pc_u["coverage"] == "full"
        and _pc_u["in_uncached"] == 100 and _pc_u["cache_read"] == 50 and _pc_u["cache_write"] == 25
        and _pc_u["in_total"] == 175 and _pc_u["out"] == 40 and _pc_u["reasoning"] == 15,
    ))

    # Fix 3: mid-generation content_block deltas advance turn_end_ts for timeout model_ms.
    _md_clk = [300.0]
    _md_tel = Telemetry("claude", 300.0)
    _md_parser = StreamParser("claude", 300.0, cap)
    with patch("time.monotonic", side_effect=lambda: _md_clk[0]):
        for _t, _fr in [
            (300.0, {"type": "stream_event", "event": {"type": "message_start", "message": {
                "id": "msg-live", "model": "claude-opus-5-5",
                "usage": {"input_tokens": 10, "cache_read_input_tokens": 0,
                          "cache_creation_input_tokens": 0, "output_tokens": 1}}}}),
            (300.2, {"type": "stream_event", "event": {"type": "content_block_start", "index": 0,
                                                       "content_block": {"type": "text", "text": ""}}}),
            (301.0, {"type": "assistant", "message": {"id": "msg-live", "model": "claude-opus-5-5",
                "content": [{"type": "tool_use", "id": "tu_md", "name": "Bash", "input": {"command": "ls"}}]}}),
            (302.0, {"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": "tu_md", "is_error": False}]}}),
            (310.0, {"type": "stream_event", "event": {"type": "content_block_delta", "index": 0,
                                                       "delta": {"type": "text_delta", "text": "Hello"}}}),
        ]:
            _md_clk[0] = _t
            _md_tel.feed(_fr)
            _md_parser.feed_line(json.dumps(_fr) + "\n")
    _md_sum = _md_tel.summary(142, _md_parser, now=330.0)
    tests.append((
        "Round1 claude mid-generation content_block_delta advances turn_end_ts for timeout model_ms minus tools",
        _md_tel.turns["msg-live"]["turn_end_ts"] == 310.0
        and _md_sum["exit_class"] == "timeout_generating"
        and _md_sum["timing"]["model_ms"] == 9000 and _md_sum["timing"]["tool_ms"] == 1000,
    ))

    # Fix 4: mixed nested/top-level thinking_tokens schemas take max across non-None values.
    _mix_norm = normalize_usage({"input_tokens": 100, "output_tokens": 50, "thinking_tokens": 40,
                                 "output_tokens_details": {"thinking_tokens": 0}}, "claude")
    _mix_tel = Telemetry("claude", 70.0)
    _mix_tel.feed({"type": "stream_event", "event": {"type": "message_start", "message": {
        "id": "msg-mix", "model": "claude-opus-5-5",
        "usage": {"input_tokens": 100, "output_tokens": 1, "thinking_tokens": 40,
                  "output_tokens_details": {"thinking_tokens": 0}}}}})
    _mix_tel.feed({"type": "stream_event", "event": {"type": "message_delta", "usage": {
        "output_tokens": 50, "output_tokens_details": {"thinking_tokens": 0}}}})
    tests.append((
        "Round1 claude mixed nested/top-level thinking_tokens takes max so nested zero never hides 40",
        _mix_norm["reasoning"] == 40
        and normalize_usage({"input_tokens": 1, "output_tokens": 50, "thinking_tokens": 0,
                             "output_tokens_details": {"thinking_tokens": 25}}, "claude")["reasoning"] == 25
        and _mix_tel.usage()["reasoning"] == 40 and _mix_tel.usage()["out"] == 50,
    ))

    # Fix 5: order-independent Muse run.usage keys and terminal-first dedupe.
    _ord_tel = Telemetry("muse", 80.0)
    _ord_tel.feed({"payload_type": "run.terminal.completed", "payload": {
        "command_id": "cmd-ord", "terminal": "completed", "text": "done",
        "usage": {"input": 170, "cacheRead": 0, "cacheWrite": 0, "output": 17}}})
    _ord_term_before = "muse:term:cmd-ord" in _ord_tel.turns
    for _models in (
        [{"model": "muse-A", "input_tokens": 100, "output_tokens": 10},
         {"model": "muse-B", "input_tokens": 20, "output_tokens": 2},
         {"model": "muse-A", "input_tokens": 50, "output_tokens": 5}],
        [{"model": "muse-B", "input_tokens": 20, "output_tokens": 2},
         {"model": "muse-A", "input_tokens": 150, "output_tokens": 15}],
    ):
        _ord_tel.feed({"payload_type": "run.usage", "payload": {"command_id": "cmd-ord", "models": _models}})
    _ord_u = _ord_tel.usage()
    tests.append((
        "Round1 muse run.usage aggregates duplicate model entries and replaces terminal-first fallback order-independently",
        _ord_term_before and "muse:term:cmd-ord" not in _ord_tel.turns
        and "muse:term:cmd-ord" not in _ord_tel._real_turn_keys
        and set(_ord_tel.turns) == {"muse:cmd-ord:muse-A", "muse:cmd-ord:muse-B"}
        and len(_ord_tel.turns) == 2 and _ord_u["in_total"] == 170 and _ord_u["out"] == 17,
    ))

    # Fix 6: AGY placeholder step usage, cumulative reconciliation, wall-turn minus tool_ms.
    _ap_clk = [400.0]
    _ap_tel = Telemetry("agy", 400.0)
    _ap_parser = StreamParser("agy", 400.0, cap)
    with patch("time.monotonic", side_effect=lambda: _ap_clk[0]):
        for _t, _fr in [
            (400.0, {"event": "step_update", "step_update": {"step_index": 0, "state": "DONE",
                      "step_type": "agent_response", "duration_seconds": 0.5, "usage": {}}}),
            (400.5, {"event": "step_update", "step_update": {"step_index": 1, "state": "DONE",
                      "step_type": "agent_response", "duration_seconds": 0.5,
                      "usage": {"input_tokens": 0, "output_tokens": 0}}}),
            (401.0, {"event": "step_update", "step_update": {"step_index": 2, "state": "ACTIVE",
                      "step_type": "tool", "tool_name": "read_file",
                      "tool_info": {"name": "read_file", "parameters": {"file_path": "a.py"}}}}),
            (402.0, {"event": "step_update", "step_update": {"step_index": 2, "state": "DONE",
                      "step_type": "tool", "tool_name": "read_file", "duration_seconds": 1.0}}),
            (403.0, {"event": "result", "result": {"conversation_id": "cid-res", "status": "SUCCESS",
                      "response": "ok", "duration_seconds": 3.0,
                      "usage": {"input_tokens": 100, "output_tokens": 30, "cache_read_tokens": 50}}}),
        ]:
            _ap_clk[0] = _t
            _ap_tel.feed(_fr)
            _ap_parser.feed_line(json.dumps(_fr) + "\n")
    _ap_sum = _ap_tel.summary(0, _ap_parser, now=405.0)
    _ar_tel = Telemetry("agy", 400.0)
    _ar_tel.feed({"event": "step_update", "step_update": {"step_index": 0, "state": "DONE",
                   "step_type": "agent_response", "duration_seconds": 1.2,
                   "usage": {"input_tokens": 100, "output_tokens": 40, "cache_read_tokens": 200}}})
    _ar_tel.feed({"event": "step_update", "step_update": {"step_index": 1, "state": "DONE",
                   "step_type": "agent_response", "duration_seconds": 0.8, "usage": {}}})
    _ar_tel.feed({"event": "result", "result": {"conversation_id": "cid-rec", "status": "SUCCESS",
                   "duration_seconds": 2.5,
                   "usage": {"input_tokens": 300, "output_tokens": 120, "cache_read_tokens": 400}}})
    _ar_sum = _ar_tel.summary(0, StreamParser("agy", 400.0, cap), now=403.0)
    tests.append((
        "Round1 agy placeholder step usage ignored, cumulative residual reconciled, and step durations preserved",
        not _ap_tel._agy_step_usage_keys and _ap_tel.wall_turn_ms == 3000.0
        and _ap_sum["timing"]["model_ms"] == 1000 and _ap_sum["timing"]["tool_ms"] == 1000
        and _ar_tel._agy_step_usage_keys == {"agy:step:0"}
        and _ar_tel.usage()["in_uncached"] == 300 and _ar_tel.usage()["cache_read"] == 400
        and _ar_tel.usage()["out"] == 120 and _ar_tel.usage()["coverage"] == "full"
        and _ar_sum["timing"]["model_ms"] == 2000,
    ))

    # Fix 7: AGY parallel keyed steps, empty tool envelope guards, legacy single-shot timing.
    logs.clear()
    _par_parser = StreamParser("agy", 100.0, cap)
    _par_prog = ProgressTracker(100.0, "agy")
    _empty_tool = {"event": "step_update", "step_update": {"step_type": "tool", "state": "ACTIVE"}}
    _par_parser.feed_line(json.dumps(_empty_tool) + "\n")
    _par_prog.feed_json("agy", _empty_tool, now=100.0)
    _par_prog.feed_json("agy", {"event": "step_update", "step_update": {"step_type": "tool", "state": "DONE"}}, now=100.1)
    _empty_logs = list(logs)
    _empty_seq = _par_prog.snapshot(100.1)["progress_seq"]
    for _t, _fr in [
        (100.2, {"event": "step_update", "step_update": {"step_index": 1, "state": "ACTIVE",
                  "step_type": "tool", "tool_name": "read_file"}}),
        (100.3, {"event": "step_update", "step_update": {"step_index": 2, "state": "ACTIVE",
                  "step_type": "tool", "tool_name": "read_file"}}),
        (100.9, {"event": "step_update", "step_update": {"step_index": 2, "state": "DONE",
                  "step_type": "tool", "tool_name": "read_file", "duration_seconds": 0.6}}),
        (101.1, {"event": "step_update", "step_update": {"step_index": 1, "state": "DONE",
                  "step_type": "tool", "tool_name": "read_file", "duration_seconds": 0.9}}),
    ]:
        with patch("time.monotonic", return_value=_t):
            _par_parser.feed_line(json.dumps(_fr) + "\n")
    _ss_tel = Telemetry("agy", 100.0)
    _ss_tel.boot_ms = 12
    _ss_tel.ttft_ms = 20
    _ss_tel.feed({"conversation_id": "cid-ss", "response": "ok", "usage": {"prompt_tokens": 10, "completion_tokens": 2}})
    _ss_sum = _ss_tel.summary(0, StreamParser("agy", 100.0, cap), now=100.5)
    tests.append((
        "Round1 agy parallel keyed tool steps finish independently, empty envelopes ignored, single-shot boot/ttft suppressed",
        _par_parser.step_count == 2 and not _empty_logs
        and _empty_seq == 0 and not _par_prog.active_tools
        and _par_parser.steps[0]["state"] == "done" and _par_parser.steps[0]["dur_ms"] == 900
        and _par_parser.steps[1]["state"] == "done" and _par_parser.steps[1]["dur_ms"] == 600
        and _ss_sum["timing"]["boot_ms"] is None and _ss_sum["timing"]["ttft_ms"] is None,
    ))

    # Round-2 audit regression tests ------------------------------------------
    # M1: real empty message_start / assistant protect their msg_id from synthetic frames.
    _m1_tel = Telemetry("claude", 100.0)
    _m1_tel.feed({"type": "stream_event", "event": {"type": "message_start", "message": {
        "id": "m1-empty", "model": "claude-opus-5-5"}}})
    _m1_deferred = "m1-empty" not in _m1_tel.turns and "m1-empty" in _m1_tel._real_claude_msg_ids
    for _syn_frame in (
        {"type": "stream_event", "event": {"type": "message_start", "message": {
            "id": "m1-empty", "model": "<synthetic>",
            "usage": {"input_tokens": 999, "output_tokens": 999}}}},
        {"type": "assistant", "message": {
            "id": "m1-empty", "model": "<synthetic>",
            "usage": {"input_tokens": 999, "output_tokens": 999}}},
    ):
        _m1_tel.feed(_syn_frame)
    _m1_tel.feed({"type": "stream_event", "event": {"type": "message_delta",
                  "usage": {"output_tokens": 20}}})
    _m1_tel.feed({"type": "assistant", "message": {
        "id": "m1-asst", "model": "claude-sonnet-4-5"}})
    _m1_tel.feed({"type": "stream_event", "event": {"type": "message_start", "message": {
        "id": "m1-asst", "model": "<synthetic>",
        "usage": {"input_tokens": 888, "output_tokens": 888}}}})
    _m1_u = _m1_tel.usage()
    tests.append((
        "Round2 M1 claude real empty message_start and assistant protect msg_id from synthetic frames",
        _m1_deferred and _m1_tel._active_claude_msg_id == "m1-asst"
        and _m1_tel._claude_raw_usage.get("m1-empty", {}).get("input_tokens") is None
        and set(_m1_tel.turns) == {"m1-empty"}
        and _m1_u["out"] == 20 and _m1_u["in_total"] is None,
    ))

    # M2: explicit all-zero message_start records timing/raw usage without creating a turn;
    # zero-only turns do not block result-fallback.
    _m2_tel = Telemetry("claude", 100.0)
    with patch("time.monotonic", return_value=100.0):
        _m2_tel.feed({"type": "stream_event", "event": {"type": "message_start", "message": {
            "id": "m2-zero", "model": "claude-opus-5-5",
            "usage": {"input_tokens": 0, "cache_read_input_tokens": 0,
                      "cache_creation_input_tokens": 0, "output_tokens": 0}}}})
        _m2_no_turn = ("m2-zero" not in _m2_tel.turns
                       and _m2_tel._claude_turn_start.get("m2-zero") == 100.0
                       and _m2_tel._claude_raw_usage.get("m2-zero", {}).get("output_tokens") == 0)
        _m2_tel.feed({"type": "assistant", "message": {
            "id": "m2-zero-asst", "model": "claude-opus-5-5",
            "usage": {"input_tokens": 0, "output_tokens": 0}}})
        _m2_tel.feed({"type": "result", "usage": {
            "input_tokens": 120, "cache_read_input_tokens": 80, "cache_creation_input_tokens": 0,
            "output_tokens": 30, "thinking_tokens": 12}})
    _m2_u = _m2_tel.usage()
    tests.append((
        "Round2 M2 claude explicit all-zero message_start skips turn and result-fallback fills buckets",
        _m2_no_turn and "m2-zero" not in _m2_tel.turns and "result-fallback" in _m2_tel.turns
        and _m2_u["coverage"] == "full" and _m2_u["in_uncached"] == 120
        and _m2_u["cache_read"] == 80 and _m2_u["in_total"] == 200
        and _m2_u["out"] == 30 and _m2_u["reasoning"] == 12,
    ))

    # M3: unmaterialized zero-usage Claude turn with streaming deltas contributes timeout model_ms.
    _m3_clk = [200.0]
    _m3_tel = Telemetry("claude", 200.0)
    _m3_parser = StreamParser("claude", 200.0, cap)
    with patch("time.monotonic", side_effect=lambda: _m3_clk[0]):
        for _t, _fr in [
            (200.0, {"type": "stream_event", "event": {"type": "message_start", "message": {
                "id": "m3-live", "model": "claude-opus-5-5",
                "usage": {"input_tokens": 0, "cache_read_input_tokens": 0,
                          "cache_creation_input_tokens": 0, "output_tokens": 0}}}}),
            (200.5, {"type": "stream_event", "event": {"type": "content_block_start", "index": 0,
                                                       "content_block": {"type": "text", "text": ""}}}),
            (201.0, {"type": "assistant", "message": {"id": "m3-live", "model": "claude-opus-5-5",
                "content": [{"type": "tool_use", "id": "tu_m3", "name": "Bash", "input": {"command": "ls"}}]}}),
            (202.0, {"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": "tu_m3", "is_error": False}]}}),
            (206.0, {"type": "stream_event", "event": {"type": "content_block_delta", "index": 0,
                                                       "delta": {"type": "text_delta", "text": "Hi"}}}),
        ]:
            _m3_clk[0] = _t
            _m3_tel.feed(_fr)
            _m3_parser.feed_line(json.dumps(_fr) + "\n")
    _m3_sum = _m3_tel.summary(142, _m3_parser, now=210.0)
    tests.append((
        "Round2 M3 claude unmaterialized zero message_start turn computes timeout model_ms minus tools",
        "m3-live" not in _m3_tel.turns
        and _m3_sum["exit_class"] == "timeout_generating"
        and _m3_sum["timing"]["model_ms"] == 5000 and _m3_sum["timing"]["tool_ms"] == 1000,
    ))

    # Reg 4: Telemetry.feed ignores empty AGY tool envelopes just like parser/progress tracker.
    _r4_tel = Telemetry("agy", 100.0)
    for _empty_state in ("ACTIVE", "DONE"):
        _r4_tel.feed({"event": "step_update", "step_update": {
            "step_type": "tool", "state": _empty_state, "duration_seconds": 1.5}})
    _r4_tel.feed({"event": "step_update", "step_update": {
        "step_index": 3, "step_type": "tool", "state": "ACTIVE", "tool_name": "read_file"}})
    tests.append((
        "Round2 Reg4 Telemetry.feed rejects empty AGY tool envelopes across ACTIVE and DONE",
        not _r4_tel.tools and set(_r4_tel.active) == {"agy-tool:3"}
        and not _agy_tool_has_identity({"step_type": "tool", "state": "ACTIVE"})
        and _agy_tool_has_identity({"step_index": 0, "step_type": "tool"}),
    ))

    # Reg 3: placeholder AGY response steps retain exact durations in _agy_step_durations.
    tests.append((
        "Round2 Reg3 agy placeholder response steps preserve durations and sum model_ms == 2000",
        _ar_tel._agy_step_durations == {"agy:step:0": 1200.0, "agy:step:1": 800.0}
        and _ap_tel._agy_step_durations == {"agy:step:0": 500.0, "agy:step:1": 500.0}
        and _ar_sum["timing"]["model_ms"] == 2000,
    ))

    # Reg 2: coherent 4-bucket input reconciliation, safe out/reasoning, recomputed coverage.
    _r2a = Telemetry("agy", 100.0)
    _r2a.feed({"event": "step_update", "step_update": {
        "step_index": 0, "step_type": "agent_response", "state": "DONE",
        "usage": {"input_tokens": 100, "cache_read_tokens": 500, "output_tokens": 20, "thinking_tokens": 10}}})
    _r2a.feed({"event": "result", "result": {"conversation_id": "cid-r2a", "usage": {
        "prompt_tokens": 400, "cached_tokens": 200, "completion_tokens": 30, "reasoning_tokens": 15}}})
    _r2a_u = _r2a.usage()
    _r2b = Telemetry("agy", 100.0)
    _r2b.feed({"event": "step_update", "step_update": {
        "step_index": 0, "step_type": "agent_response", "state": "DONE",
        "usage": {"input_tokens": 100, "output_tokens": 10}}})
    _r2b.feed({"event": "result", "result": {"conversation_id": "cid-r2b", "usage": {
        "input_tokens": 200, "cache_read_tokens": 300, "cache_creation_tokens": 50,
        "output_tokens": 80, "thinking_tokens": 20}}})
    _r2b_u = _r2b.usage()
    _r2c = Telemetry("agy", 100.0)
    _r2c.feed({"event": "step_update", "step_update": {
        "step_index": 0, "step_type": "agent_response", "state": "DONE",
        "usage": {"input_tokens": 100, "cache_read_tokens": 200, "output_tokens": 40, "thinking_tokens": 10}}})
    _r2c.feed({"event": "result", "result": {"conversation_id": "cid-r2c", "usage": {
        "prompt_tokens": 500, "completion_tokens": 60}}})
    _r2c_u = _r2c.usage()
    tests.append((
        "Round2 Reg2 agy reconciles 4 input buckets as one coherent group and keeps reasoning <= out",
        (_r2a_u["in_uncached"], _r2a_u["cache_read"], _r2a_u["cache_write"], _r2a_u["in_total"]) == (100, 500, 0, 600)
        and _r2a_u["out"] == 30 and _r2a_u["reasoning"] == 15 and _r2a_u["coverage"] == "full"
        and (_r2b_u["in_uncached"], _r2b_u["cache_read"], _r2b_u["cache_write"], _r2b_u["in_total"]) == (200, 300, 50, 550)
        and _r2b_u["out"] == 80 and _r2b_u["reasoning"] == 20 and _r2b_u["coverage"] == "full"
        and (_r2c_u["in_uncached"], _r2c_u["cache_read"], _r2c_u["in_total"]) == (100, 200, 300)
        and _r2c_u["out"] == 60 and _r2c_u["reasoning"] == 10 and _r2c_u["coverage"] == "full",
    ))

    # Track 1A #5: pi/omp session.id capture ----------------------------------
    for _bk in ("pi", "omp"):
        _sp = StreamParser(_bk, time.monotonic(), cap)
        for _bad_id in ("", "   ", 42):
            _sp.feed_line(json.dumps({"type": "session", "id": _bad_id}) + "\n")
        _none_before = _sp.session_id is None
        _sp.feed_line(json.dumps({"type": "session", "id": "  sess-xyz  "}) + "\n")
        tests.append((
            f"{_bk} session.id captured trimmed and blank/non-string rejected",
            _none_before and _sp.session_id == "sess-xyz",
        ))

    def context_of(kind, frames):
        tel = Telemetry(kind, time.monotonic())
        for frame in frames:
            tel.feed(frame)
        return tel.summary(0, StreamParser(kind, time.time(), cap))['context']

    def pi_turn(rid, uncached, cached=0, **extra):
        return {'type': 'message_end', 'message': dict(extra, role='assistant', responseId=rid, usage={
            'input': uncached, 'cacheRead': cached, 'cacheWrite': 0, 'output': 5})}

    empty_context = {'first_turn_tokens': None, 'peak_turn_tokens': None, 'last_turn_tokens': None,
                     'growth_tokens': None, 'compacted': False, 'compaction_source': None}
    tests.append(('context peak/growth use additive cache totals, dedupe replays and ignore zero-usage turns',
                  context_of('pi', [pi_turn('a', 10000), pi_turn('b', 1000, 59000), pi_turn('b', 1000, 89000),
                                    pi_turn('zero', 0), pi_turn('c', 500, 79500)])
                  == {'first_turn_tokens': 10000, 'peak_turn_tokens': 90000, 'last_turn_tokens': 80000,
                      'growth_tokens': 70000, 'compacted': False, 'compaction_source': None}))
    tests.append(('context compaction is inferred only for a >30% drop of at least 20,000 tokens',
                  [context_of('pi', [pi_turn('a', a), pi_turn('b', b)])['compaction_source'] for a, b in (
                      (100000, 69999), (100000, 70000), (50000, 30001), (50000, 30000), (28000, 8001), (28000, 8000))]
                  == ['inferred', None, None, 'inferred', None, 'inferred']))
    explicit_context = context_of('pi', [pi_turn('a', 100000), pi_turn('b', 40000, compaction=True)])
    tests.append(('explicit compaction evidence wins over inference and shrinking context has negative growth',
                  explicit_context['compacted'] is True and explicit_context['compaction_source'] == 'explicit'
                  and explicit_context['growth_tokens'] == -60000
                  and context_of('pi', [pi_turn('a', 100, compaction=False)])['compacted'] is False))
    def claude_turn(mid, model, total, **extra):
        return {'type': 'assistant', 'message': dict(extra, id=mid, model=model, usage={
            'input_tokens': total, 'cache_read_input_tokens': 0, 'cache_creation_input_tokens': 0, 'output_tokens': 1})}
    synthetic_trace = io.StringIO()
    synthetic_tel = Telemetry('claude', time.monotonic(), trace=synthetic_trace)
    for frame in (claude_turn('m1', 'claude-opus-5-5', 140000), claude_turn('m2', 'claude-opus-5-5', 150000),
                  claude_turn('m3', '<synthetic>', 20, compaction=True)):
        synthetic_tel.feed(frame)
    synthetic_rows = [json.loads(line) for line in synthetic_trace.getvalue().splitlines()]
    synthetic_summary = synthetic_tel.summary(0, StreamParser('claude', time.time(), cap))
    tests.append(('nonzero synthetic frame is marked in the trace and never fakes a compaction or the last context',
                  [row.get('synthetic') for row in synthetic_rows] == [None, None, True]
                  and synthetic_summary['context'] == {
                      'first_turn_tokens': 140000, 'peak_turn_tokens': 150000, 'last_turn_tokens': 150000,
                      'growth_tokens': 10000, 'compacted': False, 'compaction_source': None}
                  and synthetic_summary['usage']['in_total'] == 290020 and synthetic_summary['turns'] == 3))
    codex_totals = [{'type': 'turn.completed', 'usage': {'input_tokens': n, 'cached_input_tokens': 0, 'output_tokens': 5}}
                    for n in (900000, 100000)]
    tests.append(('run-level usage totals never masquerade as a request context or a compaction',
                  context_of('pi', []) == empty_context and context_of('codex', codex_totals) == empty_context
                  and context_of('claude', [{'type': 'result', 'usage': {'input_tokens': 900000, 'output_tokens': 5}}]) == empty_context
                  and context_of('agy', [{'event': 'result', 'result': {'conversation_id': 'c', 'usage': {
                      'input_tokens': 900000, 'output_tokens': 5}}}]) == empty_context))

    if pat_l:
        tests = [(name, ok) for name, ok in tests if pat_l in name.lower()]
    failed = [name for name, ok in tests if not ok]
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    suffix = f" (quick; skipped {skipped_slow} slow tests)" if quick and skipped_slow else ""
    print(f"Summary: {len(tests) - len(failed)}/{len(tests)} passed{suffix}")
    return 1 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Live NDJSON progress runner for agy worker CLIs.")
    parser.add_argument("--self-test", action="store_true", help="Run built-in self-tests")
    parser.add_argument("--quick", action="store_true", help="Skip slow multi-second sleep/timeout tests during --self-test")
    parser.add_argument("-k", "--filter", dest="test_pattern", default="", help="Case-insensitive substring filter for --self-test names")
    parser.add_argument("--backend", default="generic", help="Display backend label (claude|pi|omp|muse|codex|kimi|grok|agy|generic)")
    parser.add_argument("--parser", default=None, help="Stream JSON parser override (claude|pi|omp|muse|codex|agy|generic; defaults to --backend)")
    parser.add_argument("--out", help="Output file path for clean final answer")
    parser.add_argument("--err", help="Output file path for raw child stderr")
    parser.add_argument("--sid-out", default=None, help="Optional file path to write extracted session_id")
    parser.add_argument('--run-id', default='')
    parser.add_argument('--trace-out')
    parser.add_argument('--stream-gz')
    parser.add_argument('--summary-out')
    parser.add_argument('--agy-resume', action='store_true', help='AGY result usage is lifetime cumulative; charge invocation evidence only')
    parser.add_argument('--expected-sid', default='', help='Expected resumed AGY conversation ID')
    parser.add_argument('--transcript-cursor', default=None, help='Pre-captured v1 cursor JSON file or inline JSON for optional resume fallback')
    parser.add_argument("--timeout", type=int, default=600, help="Base timeout in seconds (hard unless --max-timeout > --timeout)")
    parser.add_argument("--max-timeout", type=int, default=0, help="Dynamic extension ceiling in seconds (0=disabled/hard)")
    parser.add_argument("--extend-step", type=int, default=0, help="Seconds added per earned extension (0=auto)")
    parser.add_argument("--active-window", type=float, default=0.0, help="Max progress age (s) that counts as fresh (0=auto)")
    parser.add_argument("--silent-tool-window", type=float, default=180.0, help="Seconds a silent running tool stays credible")
    parser.add_argument("--timeout-mode", default="", choices=["", "hard", "dynamic"], help="Force hard/dynamic (default: dynamic iff max>timeout>0)")
    parser.add_argument("--observability", default="", choices=["", "structured", "opaque"], help="Override adapter observability class")
    parser.add_argument("--heartbeat", type=float, default=45.0, help="Silence heartbeat interval in seconds (0=off)")
    parser.add_argument("--status-dir", default=None, help="Directory for atomic per-worker live status JSON files")
    parser.add_argument("--live-log", default=None, help="Append-only live progress log file for 0-token tailing")
    parser.add_argument("--model-label", default="", help="Fallback model label for live status")
    parser.add_argument("--workspace-label", default="", help="Workspace path label for live status")
    parser.add_argument("--mode-label", default="", help="Mode label (read-only|write) for live status")
    parser.add_argument("--task-label", default="", help="Short task goal label for live status")
    parser.add_argument("cmd", nargs=argparse.REMAINDER, help="Command to execute (after --)")
    args = parser.parse_args()

    if args.self_test:
        return run_self_tests(quick=args.quick, pattern=args.test_pattern)

    timeout_kw = dict(
        max_timeout=args.max_timeout, extend_step=args.extend_step,
        active_window_sec=args.active_window, silent_tool_window_sec=args.silent_tool_window,
        timeout_mode=args.timeout_mode, observability=args.observability,
    )
    try:
        resolve_stream_timeout_settings(args.parser or args.backend, timeout=args.timeout, **timeout_kw)
    except ValueError as exc:
        print(f"agent-stream: invalid timeout settings: {exc}", file=sys.stderr)
        return 2

    cmd = list(args.cmd)
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd or not args.out or not args.err:
        parser.error("--out, --err, and command after -- are required")

    return run_streamed(
        args.backend,
        cmd,
        args.out,
        args.err,
        parser_kind=args.parser,
        sid_out=args.sid_out,
        timeout=args.timeout,
        heartbeat_sec=args.heartbeat,
        status_dir=args.status_dir,
        live_log=args.live_log,
        model_label=args.model_label,
        workspace_label=args.workspace_label,
        mode_label=args.mode_label,
        task_label=args.task_label,
        run_id=args.run_id, trace_out=args.trace_out, stream_gz=args.stream_gz, summary_out=args.summary_out,
        agy_resume=args.agy_resume, expected_sid=args.expected_sid, transcript_cursor=args.transcript_cursor,
        **timeout_kw,
    )


if __name__ == "__main__":
    sys.exit(main())
