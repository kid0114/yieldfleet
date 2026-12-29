#!/usr/bin/env python3
"""Universal temp/artifact hygiene for agy worker wrappers (all CLIs).

Subcommands:
  reap [--tmp-dir DIR] [--ttl-hours N] [--scratch-ttl-hours N]
       [--max-total-mb N] [--dry-run] [--json]
      Reclaim expired sessions, scratch directories and orphaned temp files.
      Under size pressure, evict unlocked directories idle for over an hour.
  snapshot --repo DIR --out FILE
      Record pre-run untracked git paths (relative to repo root) as JSON.
  reconcile --repo DIR --before FILE [--report-only]
      Compare post-run untracked git paths against pre-run snapshot:
      - Auto-remove ONLY newly created unambiguous temp/backup junk (*.bak, *.orig,
        *.tmp, *~, *.swp, *.swo, *.rej) unless --report-only is set.
      - Report (never delete) any other newly created untracked files on stderr.
  has-other-writers --repo DIR --self-pid PID [--marker-dir DIR]
      Exit 0 if another live writer marker exists for the same repo, else 1.
  --self-test
      Run built-in unit tests and exit 0 on pass.
"""

import argparse
import hashlib
import fleet_compat
import json
import math
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from typing import List, Optional, Set, Tuple

DEFAULT_TTL_HOURS = 48.0
DEFAULT_SCRATCH_TTL_HOURS = 6.0
DEFAULT_MAX_TOTAL_MB = 256.0
SESSION_DIR_PREFIXES = ("agy-del-", "agy-brainstorm-", "agy-bs-", "agy-rev-", "yf-del-", "yf-rev-")
SCRATCH_DIR_PREFIXES = ("agy-scratch-", "agy-delegate-priv-", "yf-scratch-", "yieldfleet-selftest.")
REAP_DIR_PREFIXES = SESSION_DIR_PREFIXES + SCRATCH_DIR_PREFIXES
REAP_FILE_PREFIXES = ("agent-delegate-", "agy-bs-", "agy-writer-")

# Unambiguous editor/backup/temp junk extensions safe to auto-remove ONLY when newly created in a run.
JUNK_NAME_RE = re.compile(
    r"(?:"
    r"\.(?:bak|orig|tmp|swp|swo|rej)$"
    r"|\.(?:bak|tmp)\.[A-Za-z0-9_.-]+$"
    r"|~$"
    r")",
    re.IGNORECASE,
)


def repo_root(path: str) -> str:
    res = subprocess.run(
        ["git", "-C", path, "rev-parse", "--show-toplevel"],
        capture_output=True,
        text=True,
    )
    if res.returncode != 0:
        return ""
    return os.path.realpath(res.stdout.strip())


def repo_key(root: str) -> str:
    return hashlib.sha256(os.path.realpath(root).encode("utf-8")).hexdigest()[:12]


def list_untracked(root: str) -> List[str]:
    res = subprocess.run(
        ["git", "-C", root, "status", "--porcelain", "-z", "--untracked-files=all"],
        capture_output=True,
    )
    if res.returncode != 0:
        return []
    out: List[str] = []
    for entry in res.stdout.split(b"\x00"):
        if not entry:
            continue
        if entry.startswith(b"?? "):
            rel = entry[3:].decode("utf-8", errors="surrogateescape")
            out.append(rel)
    return sorted(set(out))


@contextmanager
def _owned_fd(path: str, *, directory: bool, parent_fd=None):
    if fleet_compat.IS_WINDOWS:
        full = os.path.join(parent_fd, path) if parent_fd is not None else os.fspath(path)
        if directory:
            st = os.lstat(full)
            if not stat.S_ISDIR(st.st_mode) or stat.S_ISLNK(st.st_mode):
                raise OSError("unsafe directory")
            yield full, st
            return
        fd = (fleet_compat.open_in_dir_nofollow(parent_fd, (path,), nonblock=True)
              if parent_fd is not None else fleet_compat.open_regular_nofollow(full, nonblock=True))
    else:
        flags = os.O_RDONLY | os.O_NOFOLLOW | (os.O_DIRECTORY if directory else os.O_NONBLOCK)
        fd = os.open(path, flags, dir_fd=parent_fd)
    try:
        st = os.fstat(fd)
        uid = fleet_compat.current_uid()
        if (uid is not None and st.st_uid != uid) or (not directory and not stat.S_ISREG(st.st_mode)):
            raise OSError("unsafe entry")
        yield fd, st
    finally:
        os.close(fd)


def _tree_stats(path: str, root: os.stat_result, claimed: str = "", *, allow_payload_symlinks: bool = False) -> Tuple[float, int]:
    """Newest payload mtime and logical bytes. Reject unsafe or incomplete trees."""
    newest, size = root.st_mtime, 0  # mkdir/rename of .lock changes the root mtime
    uid = fleet_compat.current_uid()

    def visit(name, parent_fd, expected, metadata=False):
        nonlocal newest, size
        with _owned_fd(name, directory=True, parent_fd=parent_fd) as (fd, opened):
            if not os.path.samestat(expected, opened):
                raise OSError("directory changed during scan")
            with os.scandir(fd) as entries:
                for entry in entries:
                    st = os.lstat(entry.path) if fleet_compat.IS_WINDOWS else entry.stat(follow_symlinks=False)
                    if uid is not None and st.st_uid != uid:
                        raise OSError("foreign entry")
                    lock = metadata or (parent_fd is None and entry.name in (".lock", claimed))
                    if not lock:
                        newest = max(newest, st.st_mtime)
                    if stat.S_ISDIR(st.st_mode):
                        visit(entry.name, fd, st, lock)
                    elif stat.S_ISREG(st.st_mode):
                        size += st.st_size
                    elif allow_payload_symlinks and not lock and stat.S_ISLNK(st.st_mode):
                        # Scratch dirs often hold test symlinks; never follow them.
                        continue
                    else:
                        raise OSError("symlink or special file")

    visit(path, None, root)
    return newest, size


def _read_marker(path: str, parent_fd=None) -> bytes:
    with _owned_fd(path, directory=False, parent_fd=parent_fd) as (fd, st):
        raw = os.read(fd, 4097)
        if len(raw) > 4096 or len(raw) != st.st_size:
            raise OSError("invalid or changing marker")
        return raw.strip()


def _writer_alive(path: str) -> bool:
    # The wrapper uses agy-writer-<repo hash>-<pid>; also honor a PID in the file.
    tokens = re.split(r"[-_.]", os.path.basename(path))
    if any(_pid_alive(int(token)) for token in tokens if token.isascii() and token.isdigit()):
        return True
    return any(_pid_alive(int(pid)) for pid in re.findall(rb"[0-9]+", _read_marker(path)))


def _stale_lock(lock_dir: str, cutoff: float) -> Optional[os.stat_result]:
    lock_st = os.lstat(lock_dir)
    uid = fleet_compat.current_uid()
    if (uid is not None and lock_st.st_uid != uid) or not stat.S_ISDIR(lock_st.st_mode):
        return None
    with _owned_fd(lock_dir, directory=True) as (fd, opened):
        if not os.path.samestat(lock_st, opened):
            return None
        try:
            raw = _read_marker("pid", fd)
        except FileNotFoundError:
            # Only an empty legacy lock can be judged on age alone.
            if lock_st.st_mtime > cutoff or os.listdir(fd):
                return None
        else:
            pid = int(raw) if raw.isdigit() and len(raw) <= 10 else 0
            if not 0 < pid <= 2**31 - 1 or _pid_alive(pid):
                return None
    return lock_st


def _remove_dir(full: str, root: os.stat_result, cutoff: float, dry_run: bool,
                *, allow_stale: bool, allow_payload_symlinks: bool = False) -> Optional[bool]:
    """Called only after a qualifying scan. Return stale-lock flag, or None on skip."""
    lock_dir = os.path.join(full, ".lock")
    current = os.lstat(full)
    if not os.path.samestat(root, current) or current.st_ctime_ns != root.st_ctime_ns:
        return None
    if dry_run:
        try:
            os.lstat(lock_dir)
        except FileNotFoundError:
            return False
        return True if allow_stale and _stale_lock(lock_dir, cutoff) else None

    claimed = ""
    try:
        os.mkdir(lock_dir)
    except FileExistsError:
        if not allow_stale:
            return None
        stale = _stale_lock(lock_dir, cutoff)
        if stale is None:
            return None
        claimed = f"{lock_dir}.reaping.{os.getpid()}"
        if os.path.lexists(claimed):
            return None
        os.rename(lock_dir, claimed)  # failure means another reaper may have won
        # Renaming opens a window for a new worker. Never remove its lock or data.
        os.mkdir(lock_dir)

    ours = os.lstat(lock_dir)
    removed = False
    try:
        if claimed:
            check = _stale_lock(claimed, cutoff)
            if check is None or not os.path.samestat(stale, check):
                return None
        latest, _ = _tree_stats(full, root, os.path.basename(claimed),
                                allow_payload_symlinks=allow_payload_symlinks)
        if latest > cutoff or not os.path.samestat(root, os.lstat(full)):
            return None
        with _owned_fd(lock_dir, directory=True) as (fd, check):
            if not os.path.samestat(ours, check) or os.listdir(fd):
                return None
        shutil.rmtree(full)
        removed = True
        return bool(claimed)
    finally:
        if not removed and os.path.samestat(ours, os.lstat(lock_dir)):
            if claimed and os.path.lexists(claimed):
                if fleet_compat.IS_WINDOWS:
                    os.rmdir(lock_dir)
                os.rename(claimed, lock_dir)
            else:
                os.rmdir(lock_dir)


def reap_tmp_detailed(
    tmp_dir: str = "/tmp",
    ttl_hours: float = DEFAULT_TTL_HOURS,
    now: float = 0.0,
    *,
    scratch_ttl_hours: float = DEFAULT_SCRATCH_TTL_HOURS,
    max_total_mb: float = DEFAULT_MAX_TOTAL_MB,
    dry_run: bool = False,
) -> dict:
    cur = time.time() if now <= 0 else now
    session_cutoff = cur - ttl_hours * 3600
    scratch_cutoff = cur - scratch_ttl_hours * 3600
    grace_cutoff = cur - 3600
    limit = max_total_mb * 1024 * 1024
    uid = fleet_compat.current_uid()
    result = dict(dirs_removed=0, files_removed=0, bytes_freed=0,
                  stale_locks_reclaimed=0, lru_evicted=0, dry_run=dry_run)
    total = 0
    candidates = []
    try:
        entries = os.listdir(tmp_dir)
    except OSError:
        return result

    for name in entries:
        if not name.startswith(REAP_DIR_PREFIXES + REAP_FILE_PREFIXES):
            continue
        full = os.path.join(tmp_dir, name)
        try:
            st = os.lstat(full)
            if uid is not None and st.st_uid != uid:
                continue
            if stat.S_ISREG(st.st_mode) and name.startswith(REAP_FILE_PREFIXES):
                if st.st_mtime > scratch_cutoff:
                    continue
                if name.startswith("agy-writer-") and _writer_alive(full):
                    continue
                check = os.lstat(full)
                if not os.path.samestat(st, check) or st.st_ctime_ns != check.st_ctime_ns:
                    continue
                if not dry_run:
                    os.unlink(full)
                result["files_removed"] += 1
                result["bytes_freed"] += st.st_size
                continue
            if not stat.S_ISDIR(st.st_mode) or not name.startswith(REAP_DIR_PREFIXES):
                continue
            is_scratch = name.startswith(SCRATCH_DIR_PREFIXES)
            cutoff = scratch_cutoff if is_scratch else session_cutoff
            if not limit and st.st_mtime > cutoff:
                continue
            latest, size = _tree_stats(full, st, allow_payload_symlinks=is_scratch)
            if latest <= cutoff:
                stale = _remove_dir(full, st, cutoff, dry_run, allow_stale=True,
                                    allow_payload_symlinks=is_scratch)
                if stale is not None:
                    result["dirs_removed"] += 1
                    result["bytes_freed"] += size
                    result["stale_locks_reclaimed"] += int(stale)
                    continue
            # Count all survivors against the cap, including protected ones. Only
            # unlocked, idle trees may be evicted, never by breaking a lock early.
            if limit:
                total += size
                if latest < grace_cutoff and not os.path.lexists(os.path.join(full, ".lock")):
                    candidates.append((latest, full, st, size, is_scratch))
        except (OSError, RecursionError):
            continue

    for latest, full, st, size, is_scratch in sorted(candidates):
        if total <= limit:
            break
        try:
            if _remove_dir(full, st, latest, dry_run, allow_stale=False,
                           allow_payload_symlinks=is_scratch) is None:
                continue
        except (OSError, RecursionError):
            continue
        total -= size
        result["dirs_removed"] += 1
        result["lru_evicted"] += 1
        result["bytes_freed"] += size
    return result


def default_tmp_dirs() -> List[str]:
    """Return deduplicated default temp directories (/tmp + TMPDIR when distinct)."""
    dirs: List[str] = []
    seen: Set[str] = set()
    defaults = ((tempfile.gettempdir(), os.environ.get("TMPDIR", "")) if fleet_compat.IS_WINDOWS
                else ("/tmp", os.environ.get("TMPDIR", "")))
    for raw in defaults:
        if not raw or not os.path.isdir(raw):
            continue
        canon = os.path.realpath(raw)
        if canon not in seen:
            seen.add(canon)
            dirs.append(raw)
    return dirs or ["/tmp"]


def reap_tmp(
    tmp_dir: str = "/tmp",
    ttl_hours: float = DEFAULT_TTL_HOURS,
    now: float = 0.0,
) -> Tuple[int, int]:
    """Compatibility API: return only the directory and file counts."""
    result = reap_tmp_detailed(tmp_dir, ttl_hours, now)
    return result["dirs_removed"], result["files_removed"]


def _pid_alive(pid: int) -> bool:
    if not 0 < pid <= 2**31 - 1:
        return False
    if fleet_compat.IS_WINDOWS:
        return fleet_compat.pid_alive(pid)
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except OSError:
        return True  # Permission denied or inconclusive: never assume the owner is dead.


def default_writer_markers_dir() -> str:
    override = os.environ.get("AGY_WRITER_MARKERS_DIR")
    if override:
        return os.path.expanduser(override)
    if not fleet_compat.IS_WINDOWS:
        return "/tmp"
    return os.path.join(tempfile.gettempdir(), "agy-writer-markers")


def has_other_live_writers(root: str, self_pid: int, marker_dir: Optional[str] = None) -> bool:
    if marker_dir is None:
        marker_dir = default_writer_markers_dir()
    prefix = f"agy-writer-{repo_key(root)}-"
    uid = fleet_compat.current_uid()
    try:
        entries = os.listdir(marker_dir)
    except OSError:
        return False

    for name in entries:
        if not name.startswith(prefix):
            continue
        full = os.path.join(marker_dir, name)
        try:
            st = os.lstat(full)
        except OSError:
            continue
        if (uid is not None and st.st_uid != uid) or not stat.S_ISREG(st.st_mode):
            continue
        suffix = name[len(prefix):]
        if not suffix.isascii() or not suffix.isdigit():
            continue
        pid = int(suffix)
        if pid == self_pid:
            continue
        # Reap dead PID markers opportunistically, honoring content PIDs too.
        try:
            if _writer_alive(full):
                return True
            check = os.lstat(full)
            if os.path.samestat(st, check) and st.st_ctime_ns == check.st_ctime_ns:
                os.unlink(full)
        except OSError:
            pass
    return False


def is_unambiguous_junk(rel_path: str) -> bool:
    base = os.path.basename(rel_path)
    return bool(JUNK_NAME_RE.search(base))


def reconcile_untracked(
    root: str,
    before_paths: Set[str],
    *,
    report_only: bool = False,
) -> Tuple[List[str], List[str]]:
    """Compute new untracked files; clean unambiguous junk unless report_only. Returns (cleaned, flagged)."""
    after = list_untracked(root)
    new_files = [p for p in after if p not in before_paths]
    cleaned: List[str] = []
    flagged: List[str] = []
    real_root = os.path.realpath(root)

    for rel in new_files:
        if not report_only and is_unambiguous_junk(rel):
            full = os.path.join(real_root, rel)
            try:
                if (
                    not os.path.islink(full)
                    and os.path.isfile(full)
                    and os.path.realpath(full).startswith(real_root + os.sep)
                ):
                    os.unlink(full)
                    cleaned.append(rel)
                    continue
            except OSError:
                pass
        flagged.append(rel)

    return (cleaned, flagged)


def run_self_tests() -> int:
    from pathlib import Path
    from unittest.mock import patch

    tests: List[Tuple[str, bool]] = []
    now = 1_600_000_000.0
    live, dead = str(os.getpid()), str(2**31 - 1)

    def age(path, hours):
        ts = now - hours * 3600
        os.utime(path, (ts, ts))
        return path

    def artifact(path, hours, content="data"):
        path.write_text(content)
        return age(path, hours)

    def tree(path, hours, pid=None):
        path.mkdir(parents=True)
        artifact(path / "data", hours)
        if pid is not None:
            lock = path / ".lock"
            lock.mkdir()
            if pid:
                artifact(lock / "pid", hours, pid)
            age(lock, hours)
        return age(path, hours)

    with tempfile.TemporaryDirectory(dir=os.getenv("AGY_SCRATCH") or None) as td:
        base = Path(td)
        expired = tree(base / "agy-del-expired", 50)
        fresh = tree(base / "agy-brainstorm-active-inner", 50)
        age(fresh / "data", 1)
        orphan = artifact(base / "agent-delegate-out.stale", 7)
        counts = reap_tmp(td, ttl_hours=48.0, now=now)
        tests.append(("compatibility API removes expired unlocked dir", counts == (1, 1) and not expired.exists()))
        tests.append(("fresh inner file protects old root", fresh.is_dir()))
        tests.append(("orphaned temp file uses scratch TTL", not orphan.exists()))

        locks = base / "locks"
        zombie = tree(locks / "agy-del-dead", 50, dead)
        active = tree(locks / "agy-del-live", 50, live)
        legacy = tree(locks / "agy-del-legacy", 50, "")
        new_lock = tree(locks / "agy-del-new-lock", 50, "")
        age(new_lock / ".lock", 2)
        malformed = tree(locks / "agy-del-malformed", 50, "not a pid")
        busy = tree(locks / "agy-del-busy", 50, dead)
        age(busy / "data", 1)
        result = reap_tmp_detailed(locks, now=now)
        tests.append(("dead PID lock reclaimed", not zombie.exists()))
        tests.append(("live PID lock protected", (active / ".lock/pid").read_text() == live))
        tests.append(("expired legacy lock reclaimed", not legacy.exists()))
        tests.append(("fresh legacy lock protected", (new_lock / ".lock").is_dir()))
        tests.append(("invalid PID fails closed", malformed.is_dir()))
        tests.append(("fresh payload protects dead lock", (busy / ".lock/pid").is_file()))
        tests.append(("only two stale locks counted", result["stale_locks_reclaimed"] == result["dirs_removed"] == 2))

        tiers = base / "tiers"
        sessions = [tree(tiers / (prefix + "session"), 7) for prefix in SESSION_DIR_PREFIXES]
        scratch = [tree(tiers / (prefix + "scratch"), 7) for prefix in SCRATCH_DIR_PREFIXES]
        young = tree(tiers / "agy-scratch-young", 5)
        bs_file = artifact(tiers / "agy-bs-orphan", 7)
        log = artifact(tiers / "agy-live-workers.log", 100)
        reap_tmp(tiers, now=now)
        tests.append(("both scratch prefixes expire at 6h", young.exists() and not any(p.exists() for p in scratch)))
        tests.append(("all sessions survive 7h; agy-bs- files do not", all(p.exists() for p in sessions) and not bs_file.exists()))
        reap_tmp(tiers, now=now + 41 * 3600)
        tests.append(("sessions expire at 48h; unrelated log preserved", not any(p.exists() for p in sessions) and log.exists()))

        writers = base / "writers"
        writers.mkdir()
        by_name = artifact(writers / ("agy-writer-repo-" + live), 7, "")
        by_content = artifact(writers / ("agy-writer-repo-" + dead), 7, live)
        gone = artifact(writers / ("agy-writer-other-" + dead), 7, dead)
        recent = artifact(writers / ("agy-writer-new-" + dead), 5, "")
        counts = reap_tmp(writers, now=now)
        tests.append(("writer protected by either live PID", by_name.exists() and by_content.exists()))
        tests.append(("only expired dead marker removed", counts == (0, 1) and not gone.exists() and recent.exists()))

        lru = base / "lru"
        oldest = tree(lru / "agy-del-oldest", 4)
        newer = tree(lru / "agy-scratch-newer", 3)
        locked = tree(lru / "agy-del-active", 50, live)
        recent_dir = tree(lru / "agy-bs-recent", 10)
        age(recent_dir / "data", 0.5)
        plan = dict(now=now, max_total_mb=(12 + len(live)) / 1024**2)
        tests.append(("zero disables cap", reap_tmp_detailed(lru, now=now, max_total_mb=0)["dirs_removed"] == 0))
        result = reap_tmp_detailed(lru, **plan)
        tests.append(("LRU counts protected bytes and stops at cap", result["lru_evicted"] == 1
                      and not oldest.exists() and newer.exists() and result["bytes_freed"] == 4))
        result = reap_tmp_detailed(lru, now=now, max_total_mb=1 / 1024**2)
        tests.append(("LRU protects active and recent even over cap", result["lru_evicted"] == 1
                      and not newer.exists() and locked.exists() and recent_dir.exists()))

        dry = base / "dry"
        tree(dry / "agy-del-expired", 50, dead)
        tree(dry / "agy-del-lru", 3)
        artifact(dry / "agent-delegate-orphan", 7)

        def snapshot():
            return {p: (p.stat().st_ctime_ns, p.stat().st_mtime_ns, p.read_bytes() if p.is_file() else None)
                    for p in [dry, *dry.rglob("*")]}

        before_dry = snapshot()
        preview = reap_tmp_detailed(dry, now=now, max_total_mb=1 / 1024**2, dry_run=True)
        tests.append(("dry run leaves contents and metadata unchanged", before_dry == snapshot()))
        tests.append(("dry run accounts for TTL, stale lock and LRU exactly once", preview == dict(
            dirs_removed=2, files_removed=1, stale_locks_reclaimed=1, lru_evicted=1,
            bytes_freed=12 + len(dead), dry_run=True)))
        actual = reap_tmp_detailed(dry, now=now, max_total_mb=1 / 1024**2)
        tests.append(("dry run matches real removal", actual == dict(preview, dry_run=False) and not list(dry.iterdir())))

        safety = base / "safety"
        target = tree(safety / "unrelated", 50)
        linked = safety / "agy-del-link"
        nested = tree(safety / "agy-del-nested", 50)
        symlinks_ok = True
        try:
            linked.symlink_to(target)
            (nested / ".lock").symlink_to(target)
        except OSError:
            symlinks_ok = False
        age(nested, 50)
        if symlinks_ok:
            tests.append(("never remove symlinks or their targets", reap_tmp(safety, now=now) == (0, 0)
                          and linked.is_symlink() and (nested / ".lock").is_symlink() and target.exists()))

        scratch_sym = tree(safety / "agy-scratch-with-link", 7)
        if symlinks_ok:
            try:
                (scratch_sym / "link").symlink_to(target)
            except OSError:
                symlinks_ok = False
        if symlinks_ok and os.utime in os.supports_follow_symlinks:
            os.utime(scratch_sym / "link", (now - 7 * 3600, now - 7 * 3600), follow_symlinks=False)
            age(scratch_sym, 7)
            tests.append(("scratch dir with payload symlink is reaped without touching target",
                          reap_tmp(safety, now=now) == (1, 0) and not scratch_sym.exists() and target.exists()))

        tmpdir_case = base / "custom-tmpdir"
        tmpdir_case.mkdir()
        artifact(tmpdir_case / "agent-delegate-tmpdir.stale", 7)
        env_td = dict(os.environ, TMPDIR=str(tmpdir_case), AGY_TMP_TTL_HOURS="10000000", AGY_SCRATCH_TTL_HOURS="6", AGY_TMP_MAX_MB="0")
        td_summary = json.loads(subprocess.check_output(
            [sys.executable, __file__, "reap", "--dry-run", "--json"], env=env_td))
        tests.append(("default reap CLI scans TMPDIR when --tmp-dir omitted",
                      td_summary["files_removed"] >= 1 and (tmpdir_case / "agent-delegate-tmpdir.stale").exists()))

        race = tree(base / "race/agy-del-race", 50, dead)
        rename = os.rename
        with patch.object(os, "rename", side_effect=FileNotFoundError):
            counts = reap_tmp(race.parent, now=now)
        tests.append(("failed stale claim leaves tree intact", counts == (0, 0) and (race / ".lock/pid").exists()))

        def concurrent_write(src, dst):
            rename(src, dst)
            age(race / "data", 0)

        with patch.object(os, "rename", concurrent_write):
            counts = reap_tmp(race.parent, now=now)
        tests.append(("post-claim scan catches fresh inner write", counts == (0, 0)
                      and (race / "data").exists() and (race / ".lock/pid").read_text() == dead))
        age(race / "data", 50)
        age(race, 50)

        def competing_worker(src, dst):
            rename(src, dst)
            os.mkdir(src)
            artifact(Path(src) / "pid", 0, live)

        with patch.object(os, "rename", competing_worker):
            counts = reap_tmp(race.parent, now=now)
        tests.append(("worker acquiring lock after rename wins", counts == (0, 0) and (race / ".lock/pid").read_text() == live))

        cli = base / "cli"
        tree(cli / "agy-del-session", 7)
        tree(cli / "agy-scratch-tmp", 7)
        cmd = [sys.executable, __file__, "reap", "--tmp-dir", str(cli), "--dry-run", "--json"]
        env = dict(os.environ, AGY_TMP_TTL_HOURS="10000000", AGY_SCRATCH_TTL_HOURS="0", AGY_TMP_MAX_MB="0")
        summary = json.loads(subprocess.check_output(cmd, env=env))
        tests.append(("CLI JSON honors environment defaults", summary["dry_run"] and summary["dirs_removed"] == 1))
        summary = json.loads(subprocess.check_output(cmd + ["--scratch-ttl-hours", "10000000", "--max-total-mb", "0.000001"], env=env))
        tests.append(("CLI overrides environment and previews LRU", summary["lru_evicted"] == 2 and len(list(cli.iterdir())) == 2))

        # 2. Git untracked delta tests
        repo = os.path.join(td, "repo")
        os.makedirs(repo)
        subprocess.run(["git", "-C", repo, "init", "-q"], check=True)
        # Pre-existing user files (including a user .bak!) must never be touched
        open(os.path.join(repo, "user_keep.bak"), "w").write("keep")
        open(os.path.join(repo, "existing.py"), "w").write("print(1)\n")
        before = set(list_untracked(repo))

        # Worker creates junk + a real new script
        open(os.path.join(repo, "app.py.bak"), "w").write("backup")
        open(os.path.join(repo, "scratch.tmp"), "w").write("tmp")
        open(os.path.join(repo, "debug_probe.py"), "w").write("print(2)\n")

        # Report-only mode (simulating sibling parallel writer) deletes nothing
        c_ro, f_ro = reconcile_untracked(repo, before, report_only=True)
        tests.append((
            "report-only preserves all new files while flagging them",
            c_ro == [] and len(f_ro) == 3 and os.path.exists(os.path.join(repo, "app.py.bak")),
        ))

        # Full reconcile cleans ONLY new junk, keeps pre-existing .bak & new .py
        c_full, f_full = reconcile_untracked(repo, before, report_only=False)
        tests.append((
            "reconcile auto-cleans new .bak/.tmp only",
            set(c_full) == {"app.py.bak", "scratch.tmp"}
            and not os.path.exists(os.path.join(repo, "app.py.bak"))
            and not os.path.exists(os.path.join(repo, "scratch.tmp")),
        ))
        tests.append((
            "reconcile preserves pre-existing user .bak",
            os.path.exists(os.path.join(repo, "user_keep.bak")),
        ))
        tests.append((
            "reconcile flags (does not delete) new non-junk untracked file",
            f_full == ["debug_probe.py"] and os.path.exists(os.path.join(repo, "debug_probe.py")),
        ))

        # 3. Parallel writer marker detection
        mdir = os.path.join(td, "markers")
        os.makedirs(mdir)
        rk = repo_key(repo)
        # Self marker + dead PID marker -> no other live writers
        open(os.path.join(mdir, f"agy-writer-{rk}-{os.getpid()}"), "w").close()
        open(os.path.join(mdir, f"agy-writer-{rk}-{dead}"), "w").close()
        tests.append(("dead sibling marker ignored & reaped", not has_other_live_writers(repo, os.getpid(), mdir)))
        # Live parent PID marker -> detects active sibling writer
        ppid = os.getppid()
        open(os.path.join(mdir, f"agy-writer-{rk}-{ppid}"), "w").close()
        tests.append(("live sibling writer detected", has_other_live_writers(repo, os.getpid(), mdir)))
        with patch.dict(os.environ, AGY_WRITER_MARKERS_DIR=mdir):
            for windows in (False, True):
                with patch.object(fleet_compat, "IS_WINDOWS", windows):
                    tests.append((f"writer marker environment override wins on {'Windows' if windows else 'POSIX'}",
                                  default_writer_markers_dir() == mdir))
            tests.append(("writer marker environment override finds live siblings",
                          has_other_live_writers(repo, os.getpid())))
            with patch.object(fleet_compat, "IS_WINDOWS", True), \
                    patch.object(fleet_compat, "current_uid", return_value=None), \
                    patch.object(fleet_compat, "pid_alive", return_value=False), \
                    patch("os.kill", side_effect=AssertionError("Windows must not probe with os.kill")):
                tests.append(("Windows prunes dead writer markers without signalling PIDs",
                              not has_other_live_writers(repo, os.getpid())
                              and not os.path.exists(os.path.join(mdir, f"agy-writer-{rk}-{ppid}"))))
        with patch.dict(os.environ, AGY_WRITER_MARKERS_DIR=""):
            with patch.object(fleet_compat, "IS_WINDOWS", True), \
                    patch.object(tempfile, "gettempdir", return_value=td):
                tests.append(("Windows writer markers default to the native temp directory",
                              default_writer_markers_dir() == os.path.join(td, "agy-writer-markers")))
            with patch.object(fleet_compat, "IS_WINDOWS", False):
                tests.append(("POSIX writer markers match the delegate's historic /tmp location",
                              default_writer_markers_dir() == "/tmp"))

    failed = [name for name, ok in tests if not ok]
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    print(f"Summary: {len(tests) - len(failed)}/{len(tests)} passed")
    return 1 if failed else 0


def _nonnegative(value: str) -> float:
    number = float(value)
    if number < 0 or not math.isfinite(number):
        raise argparse.ArgumentTypeError("expected a finite non-negative number")
    return number


def main() -> int:
    parser = argparse.ArgumentParser(description="Universal artifact & /tmp hygiene helper for agy wrappers.")
    parser.add_argument("--self-test", action="store_true", help="Run built-in unit tests")
    sub = parser.add_subparsers(dest="cmd")

    p_reap = sub.add_parser("reap")
    p_reap.add_argument("--tmp-dir", default=None,
                        help="single temp dir to scan (default: /tmp and $TMPDIR)")
    p_reap.add_argument("--ttl-hours", type=_nonnegative,
                        default=os.getenv("AGY_TMP_TTL_HOURS", DEFAULT_TTL_HOURS))
    p_reap.add_argument("--scratch-ttl-hours", type=_nonnegative,
                        default=os.getenv("AGY_SCRATCH_TTL_HOURS", DEFAULT_SCRATCH_TTL_HOURS))
    p_reap.add_argument("--max-total-mb", type=_nonnegative,
                        default=os.getenv("AGY_TMP_MAX_MB", DEFAULT_MAX_TOTAL_MB),
                        help="directory size cap in MiB (0 disables eviction)")
    p_reap.add_argument("--dry-run", action="store_true", help="report without changing files")
    p_reap.add_argument("--json", action="store_true", help="print a JSON summary")

    p_snap = sub.add_parser("snapshot")
    p_snap.add_argument("--repo", required=True)
    p_snap.add_argument("--out", required=True)

    p_rec = sub.add_parser("reconcile")
    p_rec.add_argument("--repo", required=True)
    p_rec.add_argument("--before", required=True)
    p_rec.add_argument("--report-only", action="store_true")

    p_w = sub.add_parser("has-other-writers")
    p_w.add_argument("--repo", required=True)
    p_w.add_argument("--self-pid", type=int, required=True)
    p_w.add_argument("--marker-dir", default=default_writer_markers_dir())

    p_rk = sub.add_parser("repo-key")
    p_rk.add_argument("--repo", required=True)

    args = parser.parse_args()
    if args.self_test:
        return run_self_tests()

    if args.cmd == "reap":
        targets = [args.tmp_dir] if args.tmp_dir else default_tmp_dirs()
        result = dict(dirs_removed=0, files_removed=0, bytes_freed=0,
                      stale_locks_reclaimed=0, lru_evicted=0, dry_run=args.dry_run)
        for tdir in targets:
            part = reap_tmp_detailed(tdir, args.ttl_hours,
                                     scratch_ttl_hours=args.scratch_ttl_hours,
                                     max_total_mb=args.max_total_mb, dry_run=args.dry_run)
            for k in ("dirs_removed", "files_removed", "bytes_freed",
                      "stale_locks_reclaimed", "lru_evicted"):
                result[k] += part[k]
        if args.json:
            print(json.dumps(result))
        elif args.dry_run:
            print("Would remove {dirs_removed} dirs and {files_removed} files "
                  "({bytes_freed} bytes; {stale_locks_reclaimed} stale locks, "
                  "{lru_evicted} LRU evictions)".format(**result))
        return 0

    if args.cmd == "repo-key":
        r = repo_root(args.repo)
        if r:
            print(f"{repo_key(r)} {r}")
        return 0

    if args.cmd == "snapshot":
        r = repo_root(args.repo)
        data = {"root": r, "untracked": list_untracked(r) if r else []}
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(data, f)
        return 0

    if args.cmd == "reconcile":
        try:
            data = json.load(open(args.before, "r", encoding="utf-8"))
        except Exception:
            return 0
        r = data.get("root") or repo_root(args.repo)
        if not r:
            return 0
        before_set = set(data.get("untracked") or [])
        cleaned, flagged = reconcile_untracked(r, before_set, report_only=args.report_only)
        if cleaned:
            sys.stderr.write("agent-delegate: auto-cleaned worker temp/backup files: " + ", ".join(cleaned) + "\n")
        if flagged:
            prefix = (
                "agent-delegate: NEW untracked files (sibling writer active, skipped auto-clean): "
                if args.report_only
                else "agent-delegate: NEW untracked files from run (verify/remove if scratch): "
            )
            sys.stderr.write(prefix + ", ".join(flagged) + "\n")
        return 0

    if args.cmd == "has-other-writers":
        r = repo_root(args.repo)
        if not r:
            return 1
        return 0 if has_other_live_writers(r, args.self_pid, args.marker_dir) else 1

    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
