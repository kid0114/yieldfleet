#!/usr/bin/env python3
"""Cross-platform OS primitives (POSIX + native Windows) using Python stdlib only.

POSIX behavior is preserved verbatim (real `fcntl.flock`, `os.killpg`,
`start_new_session`, `dir_fd`, `O_NOFOLLOW`, `O_NONBLOCK`, `ps -o lstart=`).
On native Windows (`os.name == "nt"`), equivalent Win32 primitives are provided
via `ctypes.windll.kernel32` (`LockFileEx`/`UnlockFileEx`, `OpenProcess` +
`GetExitCodeProcess` + `GetProcessTimes`, `CREATE_NEW_PROCESS_GROUP` +
`taskkill /T`, symlink-checked path containment, and `os.startfile`).
"""

from __future__ import annotations

import errno
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from typing import Any, Dict, List, Optional, Tuple

IS_WINDOWS = os.name == "nt"

if not IS_WINDOWS:
    import fcntl as _real_fcntl  # type: ignore[import-not-found]

    LOCK_SH = _real_fcntl.LOCK_SH
    LOCK_EX = _real_fcntl.LOCK_EX
    LOCK_NB = _real_fcntl.LOCK_NB
    LOCK_UN = _real_fcntl.LOCK_UN

    def flock(fd: Any, operation: int) -> None:
        _real_fcntl.flock(fd, operation)

    fcntl = _real_fcntl
else:
    import ctypes
    from ctypes import wintypes
    import msvcrt

    LOCK_SH = 1
    LOCK_EX = 2
    LOCK_NB = 4
    LOCK_UN = 8

    _LOCKFILE_FAIL_IMMEDIATELY = 0x00000001
    _LOCKFILE_EXCLUSIVE_LOCK = 0x00000002
    _ERROR_LOCK_VIOLATION = 33
    _ERROR_IO_PENDING = 997
    _ERROR_NOT_LOCKED = 158

    class _OVERLAPPED(ctypes.Structure):
        _fields_ = [
            ("Internal", ctypes.c_void_p),
            ("InternalHigh", ctypes.c_void_p),
            ("Offset", wintypes.DWORD),
            ("OffsetHigh", wintypes.DWORD),
            ("hEvent", wintypes.HANDLE),
        ]

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _kernel32.LockFileEx.argtypes = [
        wintypes.HANDLE,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.POINTER(_OVERLAPPED),
    ]
    _kernel32.LockFileEx.restype = wintypes.BOOL
    _kernel32.UnlockFileEx.argtypes = [
        wintypes.HANDLE,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.POINTER(_OVERLAPPED),
    ]
    _kernel32.UnlockFileEx.restype = wintypes.BOOL

    def _fd_to_handle(fd: Any) -> int:
        fileno = fd.fileno() if hasattr(fd, "fileno") else int(fd)
        return int(msvcrt.get_osfhandle(fileno))

    def flock(fd: Any, operation: int) -> None:
        """POSIX-compatible flock(2) emulation backed by Win32 LockFileEx/UnlockFileEx."""
        handle = _fd_to_handle(fd)
        ov = _OVERLAPPED()
        ov.Offset = 0
        ov.OffsetHigh = 0
        # Lock a 1-byte sentinel at offset 0 (sufficient for advisory whole-file locks).
        if operation & LOCK_UN:
            ok = _kernel32.UnlockFileEx(handle, 0, 1, 0, ctypes.byref(ov))
            if not ok:
                err = ctypes.get_last_error()
                if err != _ERROR_NOT_LOCKED:
                    raise OSError(errno.EIO, f"UnlockFileEx failed (winerr={err})")
            return
        flags = 0
        if operation & LOCK_EX:
            flags |= _LOCKFILE_EXCLUSIVE_LOCK
        if operation & LOCK_NB:
            flags |= _LOCKFILE_FAIL_IMMEDIATELY
        ok = _kernel32.LockFileEx(handle, flags, 0, 1, 0, ctypes.byref(ov))
        if not ok:
            err = ctypes.get_last_error()
            if err in (_ERROR_LOCK_VIOLATION, _ERROR_IO_PENDING):
                raise BlockingIOError(errno.EAGAIN, "Resource temporarily unavailable")
            raise OSError(errno.EIO, f"LockFileEx failed (winerr={err})")

    class _WinFcntlModule:
        LOCK_SH = LOCK_SH
        LOCK_EX = LOCK_EX
        LOCK_NB = LOCK_NB
        LOCK_UN = LOCK_UN

        @staticmethod
        def flock(fd: Any, operation: int) -> None:
            flock(fd, operation)

    fcntl = _WinFcntlModule()  # type: ignore[assignment]


# ---------------------------------------------------------------------------
# Process liveness, identity (PID-reuse guard), and process-group control
# ---------------------------------------------------------------------------

def detached_popen_kwargs(*, new_console_group: bool = True) -> Dict[str, Any]:
    """Return subprocess.Popen kwargs to detach a background daemon cleanly."""
    if not IS_WINDOWS:
        return {"start_new_session": True}
    flags = 0
    if new_console_group:
        flags |= getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)
    flags |= getattr(subprocess, "DETACHED_PROCESS", 0x00000008)
    flags |= getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
    return {"creationflags": flags}


def process_group_popen_kwargs() -> Dict[str, Any]:
    """Return subprocess.Popen kwargs placing a child in its own killable group."""
    if not IS_WINDOWS:
        return {"start_new_session": True}
    return {"creationflags": getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)}


def pid_alive(pid: int) -> bool:
    """Return True iff process `pid` currently exists and has not exited."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    if not IS_WINDOWS:
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError:
            return False
    return process_identity(pid)[0]


def process_identity(pid: Any) -> Tuple[bool, Optional[str]]:
    """Return (alive, stable_start_token) so recycled PIDs never masquerade as old owners."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return (False, None)
    if not IS_WINDOWS:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return (False, None)
        except PermissionError:
            pass
        except OSError:
            return (False, None)
        try:
            proc = subprocess.run(
                ["ps", "-o", "lstart=", "-p", str(pid)],
                capture_output=True, text=True, timeout=2,
            )
            token = " ".join((proc.stdout or "").split())
            if proc.returncode == 0 and token:
                return (True, f"ps:{token}")
        except Exception:
            pass
        return (True, None)

    import ctypes
    from ctypes import wintypes

    PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
    STILL_ACTIVE = 259
    ERROR_ACCESS_DENIED = 5

    class _FILETIME(ctypes.Structure):
        _fields_ = [("dwLowDateTime", wintypes.DWORD), ("dwHighDateTime", wintypes.DWORD)]

    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    k32.OpenProcess.restype = wintypes.HANDLE
    k32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    k32.GetExitCodeProcess.restype = wintypes.BOOL
    k32.GetProcessTimes.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
    ]
    k32.GetProcessTimes.restype = wintypes.BOOL
    k32.CloseHandle.argtypes = [wintypes.HANDLE]
    k32.CloseHandle.restype = wintypes.BOOL

    handle = k32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
    if not handle:
        err = ctypes.get_last_error()
        if err == ERROR_ACCESS_DENIED:
            return (True, None)
        return (False, None)
    try:
        exit_code = wintypes.DWORD(0)
        if not k32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
            return (False, None)
        if exit_code.value != STILL_ACTIVE:
            return (False, None)
        ct, et, kt, ut = _FILETIME(), _FILETIME(), _FILETIME(), _FILETIME()
        if k32.GetProcessTimes(handle, ctypes.byref(ct), ctypes.byref(et), ctypes.byref(kt), ctypes.byref(ut)):
            ft64 = (int(ct.dwHighDateTime) << 32) | int(ct.dwLowDateTime)
            return (True, f"win32:{ft64}")
        return (True, None)
    finally:
        k32.CloseHandle(handle)


def kill_process_group(pid: int, *, force: bool = False) -> None:
    """Terminate a child process and its descendants cleanly on POSIX or Windows."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return
    if not IS_WINDOWS:
        sig = signal.SIGKILL if force else signal.SIGTERM
        try:
            os.killpg(pid, sig)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                os.kill(pid, sig)
            except (ProcessLookupError, PermissionError, OSError):
                pass
        return
    # Windows: taskkill /T terminates the entire child process tree.
    cmd = ["taskkill", "/T", "/PID", str(pid)]
    if force:
        cmd.insert(1, "/F")
    try:
        subprocess.run(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000),
        )
    except Exception:
        try:
            os.kill(pid, signal.SIGTERM)
        except Exception:
            pass


def process_group_alive(pgid: int) -> bool:
    """Return True if a process group (POSIX) or root process (Windows) still exists."""
    if not isinstance(pgid, int) or isinstance(pgid, bool) or pgid <= 0:
        return False
    if not IS_WINDOWS:
        try:
            os.killpg(pgid, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError:
            return False
    return pid_alive(pgid)


# ---------------------------------------------------------------------------
# Symlink-safe / containment-checked file & directory operations
# ---------------------------------------------------------------------------

def nofollow_flags(base_flags: int = 0) -> int:
    """Attach O_NOFOLLOW when available on the platform."""
    return base_flags | getattr(os, "O_NOFOLLOW", 0)


def nonblock_flags(base_flags: int = 0) -> int:
    """Attach O_NONBLOCK when available on the platform."""
    return base_flags | getattr(os, "O_NONBLOCK", 0)


def _check_not_symlink(path: str) -> None:
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(st.st_mode):
        raise OSError(errno.ELOOP, f"Refusing symlink: {path}")


def _check_contained(root_dir: str, leaf_path: str) -> str:
    real_root = os.path.realpath(root_dir)
    real_leaf = os.path.realpath(leaf_path)
    if real_leaf != real_root and not real_leaf.startswith(real_root + os.sep):
        raise OSError(errno.EACCES, f"Path escapes root directory: {leaf_path}")
    return real_leaf


def open_regular_nofollow(path: str, flags: int = os.O_RDONLY, mode: int = 0o600, *, nonblock: bool = False) -> int:
    """Open a regular file without following symlinks (POSIX O_NOFOLLOW; Windows lstat guard)."""
    if not IS_WINDOWS:
        eff = flags | getattr(os, "O_NOFOLLOW", 0)
        if nonblock:
            eff |= getattr(os, "O_NONBLOCK", 0)
        fd = os.open(path, eff, mode)
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise OSError(errno.EINVAL, f"Not a regular file: {path}")
        except Exception:
            os.close(fd)
            raise
        return fd
    _check_not_symlink(path)
    fd = os.open(path, flags, mode)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(errno.EINVAL, f"Not a regular file: {path}")
    except Exception:
        os.close(fd)
        raise
    return fd


def open_in_dir_nofollow(root_dir: str, rel_parts: Tuple[str, ...], flags: int = os.O_RDONLY,
                         mode: int = 0o600, *, nonblock: bool = False) -> int:
    """Walk `rel_parts` under `root_dir` refusing symlinks at every hop, then open the leaf."""
    if not rel_parts:
        raise ValueError("rel_parts must be non-empty")
    if not IS_WINDOWS:
        dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
        cur_fd = os.open(root_dir, dir_flags)
        try:
            for part in rel_parts[:-1]:
                nxt = os.open(part, dir_flags, dir_fd=cur_fd)
                os.close(cur_fd)
                cur_fd = nxt
            leaf_flags = flags | getattr(os, "O_NOFOLLOW", 0)
            if nonblock:
                leaf_flags |= getattr(os, "O_NONBLOCK", 0)
            return os.open(rel_parts[-1], leaf_flags, mode, dir_fd=cur_fd)
        finally:
            os.close(cur_fd)
    # Windows: validate every component against symlinks and containment.
    _check_not_symlink(root_dir)
    if not os.path.isdir(root_dir):
        raise NotADirectoryError(errno.ENOTDIR, f"Not a directory: {root_dir}")
    cur = root_dir
    for part in rel_parts[:-1]:
        if os.path.isabs(part) or part in ("", ".", "..") or "/" in part or "\\" in part:
            raise OSError(errno.EINVAL, f"Unsafe path segment: {part!r}")
        cur = os.path.join(cur, part)
        _check_not_symlink(cur)
        if not os.path.isdir(cur):
            raise NotADirectoryError(errno.ENOTDIR, f"Not a directory: {cur}")
    leaf_name = rel_parts[-1]
    if os.path.isabs(leaf_name) or leaf_name in ("", ".", "..") or "/" in leaf_name or "\\" in leaf_name:
        raise OSError(errno.EINVAL, f"Unsafe path segment: {leaf_name!r}")
    leaf = os.path.join(cur, leaf_name)
    _check_not_symlink(leaf)
    _check_contained(root_dir, leaf)
    return os.open(leaf, flags, mode)


def current_uid() -> Optional[int]:
    """Return POSIX effective/real UID, or None on Windows."""
    if hasattr(os, "getuid"):
        return int(os.getuid())  # type: ignore[attr-defined]
    return None


def atomic_replace(src: str, dst: str, *, retries: int = 8, delay_s: float = 0.025) -> None:
    """Atomically replace `dst` with `src`, retrying transient Windows sharing violations."""
    if not IS_WINDOWS:
        os.replace(src, dst)
        return
    max_retries = max(0, int(retries))
    last_exc: Optional[OSError] = None
    for attempt in range(max_retries + 1):
        try:
            os.replace(src, dst)
            return
        except OSError as exc:
            last_exc = exc
            if attempt >= max_retries:
                break
            time.sleep(delay_s * (2 ** min(attempt, 4)))
    if last_exc is not None:
        raise last_exc


def _npm_node_command(shim: str) -> Optional[List[str]]:
    """Recognize npm's Node launcher without interpreting any batch commands."""
    try:
        with open(shim, encoding="utf-8-sig", errors="replace") as stream:
            body = stream.read()
    except OSError:
        return None
    node = r'(?:%(?:dp0%|~dp0)[\\/]?node(?:\.exe)?|node(?:\.exe)?)'
    launchers = rf'(?:"{node}"|node(?:\.exe)?)'
    if re.search(rf'^\s*@?set\s+"?_prog={node}"?\s*$', body, re.IGNORECASE | re.MULTILINE):
        launchers += r'|"%_prog%"'
    entries = re.findall(
        rf'(?<![\w.\\/-])(?:{launchers})\s+"%(?:dp0%|~dp0)[\\/]?([^"\r\n%]+\.(?:[cm]?js))"\s+%\*',
        body, re.IGNORECASE,
    )
    if not entries or any(entry != entries[0] for entry in entries):
        return None
    shim_dir = os.path.dirname(os.path.abspath(shim))
    entry = os.path.abspath(os.path.join(shim_dir, entries[0].replace("\\", os.sep)))
    if not os.path.isfile(entry):
        return None
    node_exe = os.path.join(shim_dir, "node.exe")
    if not os.path.isfile(node_exe):
        node_exe = shutil.which("node.exe") or shutil.which("node") or ""
    if os.path.splitext(node_exe)[1].lower() not in (".exe", ".com") or not os.path.isfile(node_exe):
        return None
    return [node_exe, entry]


def resolve_windows_command(cmd: List[str]) -> List[str]:
    """Resolve Windows launchers, bypassing cmd.exe for standard npm Node shims."""
    result = list(cmd)
    if not IS_WINDOWS or not result:
        return result
    exe = str(result[0])
    ext = os.path.splitext(exe)[1].lower()
    if ext in (".cmd", ".bat"):
        result[0] = shutil.which(exe) or exe
    elif ext not in (".exe", ".com") and os.path.isfile(exe):
        try:
            with open(exe, "rb") as stream:
                is_shebang_shim = stream.read(2) == b"#!"
        except OSError:
            is_shebang_shim = False
        if is_shebang_shim:
            for shim_ext in (".cmd", ".exe"):
                sibling = exe + shim_ext
                if os.path.isfile(sibling):
                    result[0] = sibling
                    break
            else:
                bash_bin = find_git_bash()
                if bash_bin:
                    return [bash_bin, exe] + result[1:]
    elif not ext:
        found = shutil.which(exe)
        if found and os.path.splitext(found)[1].lower() in (".exe", ".com", ".cmd", ".bat"):
            result[0] = found
    if str(result[0]).lower().endswith(".cmd"):
        native = _npm_node_command(str(result[0]))
        if native:
            return native + result[1:]
    return result


# ---------------------------------------------------------------------------
# Windows Job Objects (kill entire delegated process trees on close/terminate)
# ---------------------------------------------------------------------------

_JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000
_JobObjectExtendedLimitInformation = 9


class WinJobObject:
    """Windows Job Object with KILL_ON_JOB_CLOSE; a no-op on POSIX."""

    def __init__(self) -> None:
        self.handle: Optional[int] = None
        if not IS_WINDOWS:
            return
        import ctypes
        from ctypes import wintypes

        class _BASIC_LIMIT(ctypes.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", ctypes.c_longlong),
                ("PerJobUserTimeLimit", ctypes.c_longlong),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            ]

        class _IO_COUNTERS(ctypes.Structure):
            _fields_ = [(name, ctypes.c_ulonglong) for name in (
                "ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
                "ReadTransferCount", "WriteTransferCount", "OtherTransferCount")]

        class _EXT_LIMIT(ctypes.Structure):
            _fields_ = [
                ("BasicLimitInformation", _BASIC_LIMIT),
                ("IoInfo", _IO_COUNTERS),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            ]

        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
        k32.CreateJobObjectW.restype = wintypes.HANDLE
        k32.SetInformationJobObject.argtypes = [
            wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD,
        ]
        k32.SetInformationJobObject.restype = wintypes.BOOL
        k32.CloseHandle.argtypes = [wintypes.HANDLE]
        k32.CloseHandle.restype = wintypes.BOOL

        raw_handle = k32.CreateJobObjectW(None, None)
        if not raw_handle:
            raise ctypes.WinError(ctypes.get_last_error())
        info = _EXT_LIMIT()
        info.BasicLimitInformation.LimitFlags = _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        ok = k32.SetInformationJobObject(
            raw_handle, _JobObjectExtendedLimitInformation, ctypes.byref(info), ctypes.sizeof(info),
        )
        if not ok:
            err = ctypes.get_last_error()
            k32.CloseHandle(raw_handle)
            raise ctypes.WinError(err)
        self.handle = int(raw_handle)

    def assign(self, proc: Any) -> bool:
        if not IS_WINDOWS or not self.handle:
            return False
        import ctypes
        from ctypes import wintypes

        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        k32.AssignProcessToJobObject.restype = wintypes.BOOL
        k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        k32.OpenProcess.restype = wintypes.HANDLE
        k32.CloseHandle.argtypes = [wintypes.HANDLE]
        k32.CloseHandle.restype = wintypes.BOOL

        h_proc = None if isinstance(proc, int) else getattr(proc, "_handle", None)
        close_after = False
        if not h_proc:
            pid = proc if isinstance(proc, int) else getattr(proc, "pid", None)
            if not isinstance(pid, int) or pid <= 0:
                return False
            # PROCESS_SET_QUOTA (0x0100) | PROCESS_TERMINATE (0x0001)
            h_proc = k32.OpenProcess(0x0101, False, pid)
            close_after = True
        try:
            if not h_proc:
                return False
            return bool(k32.AssignProcessToJobObject(self.handle, h_proc))
        finally:
            if close_after and h_proc:
                k32.CloseHandle(h_proc)

    def terminate(self, exit_code: int = 1) -> bool:
        if not IS_WINDOWS or not self.handle:
            return False
        import ctypes
        from ctypes import wintypes

        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
        k32.TerminateJobObject.restype = wintypes.BOOL
        return bool(k32.TerminateJobObject(self.handle, exit_code))

    def close(self) -> None:
        handle, self.handle = self.handle, None
        if IS_WINDOWS and handle:
            import ctypes
            from ctypes import wintypes

            k32 = ctypes.WinDLL("kernel32", use_last_error=True)
            k32.CloseHandle.argtypes = [wintypes.HANDLE]
            k32.CloseHandle.restype = wintypes.BOOL
            k32.CloseHandle(handle)


def assign_process_to_job(proc: Any) -> Optional[WinJobObject]:
    """Attach a spawned process to a KILL_ON_JOB_CLOSE job, or None if unsupported."""
    if not IS_WINDOWS:
        return None
    job: Optional[WinJobObject] = None
    try:
        job = WinJobObject()
        if job.assign(proc):
            return job
    except Exception:
        pass
    if job is not None:
        try:
            job.close()
        except Exception:
            pass
    return None


def terminate_job(job: Optional[WinJobObject]) -> None:
    """Terminate all processes in `job` and close the job handle (no-op for None/POSIX)."""
    if job is None:
        return
    try:
        job.terminate()
    except Exception:
        pass
    try:
        job.close()
    except Exception:
        pass


def open_browser_url(url: str) -> bool:
    """Open a local dashboard URL in the OS default browser without blocking."""
    try:
        if sys.platform == "darwin":
            subprocess.Popen(["open", url], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                             **detached_popen_kwargs())
            return True
        if IS_WINDOWS:
            os.startfile(url)  # type: ignore[attr-defined]
            return True
        if shutil.which("xdg-open"):
            subprocess.Popen(["xdg-open", url], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                             **detached_popen_kwargs())
            return True
    except Exception:
        pass
    return False


def find_git_bash() -> Optional[str]:
    """Locate Git Bash (`bash.exe`) on Windows for running POSIX helper scripts."""
    if not IS_WINDOWS:
        return shutil.which("bash") or "/bin/bash"
    env_override = os.environ.get("AGY_GIT_BASH") or os.environ.get("FLEET_GIT_BASH")
    if env_override and os.path.isfile(env_override):
        return env_override
    candidates: List[str] = []
    git_bin = shutil.which("git")
    if git_bin:
        git_root = os.path.dirname(os.path.dirname(os.path.realpath(git_bin)))
        candidates.extend([
            os.path.join(git_root, "bin", "bash.exe"),
            os.path.join(git_root, "usr", "bin", "bash.exe"),
        ])
    for pf in (os.environ.get("ProgramFiles", r"C:\Program Files"),
               os.environ.get("ProgramFiles(x86)", r"C:\Program Files (x86)"),
               os.path.join(os.environ.get("LOCALAPPDATA", ""), "Programs")):
        if pf:
            candidates.extend([
                os.path.join(pf, "Git", "bin", "bash.exe"),
                os.path.join(pf, "Git", "usr", "bin", "bash.exe"),
            ])
    bash_in_path = shutil.which("bash")
    if bash_in_path and "system32" not in bash_in_path.lower():
        candidates.append(bash_in_path)
    for cand in candidates:
        if cand and os.path.isfile(cand):
            return cand
    return None


def _run_self_tests() -> int:
    tests: List[Tuple[str, bool]] = []
    with tempfile.TemporaryDirectory() as td:
        lock_path = os.path.join(td, "test.lock")
        fd1 = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        fd2 = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd1, fcntl.LOCK_EX | fcntl.LOCK_NB)
            blocked = False
            try:
                fcntl.flock(fd2, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                blocked = True
            fcntl.flock(fd1, fcntl.LOCK_UN)
            fcntl.flock(fd2, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(fd2, fcntl.LOCK_UN)
            tests.append(("flock exclusive non-blocking contention and release", blocked))
        finally:
            os.close(fd1)
            os.close(fd2)

        sub = os.path.join(td, "sub")
        os.makedirs(sub)
        leaf = os.path.join(sub, "data.txt")
        with open(leaf, "w", encoding="utf-8") as f:
            f.write("hello")
        fd_leaf = open_in_dir_nofollow(td, ("sub", "data.txt"), os.O_RDONLY)
        with os.fdopen(fd_leaf, "r", encoding="utf-8") as f:
            content = f.read()
        tests.append(("open_in_dir_nofollow reads regular file safely", content == "hello"))

        if not IS_WINDOWS:
            link_path = os.path.join(sub, "link.txt")
            os.symlink(leaf, link_path)
            refused = False
            try:
                fd_bad = open_in_dir_nofollow(td, ("sub", "link.txt"), os.O_RDONLY)
                os.close(fd_bad)
            except OSError:
                refused = True
            tests.append(("open_in_dir_nofollow refuses symlink leaf", refused))

        # atomic_replace: real atomic replacement plus simulated Windows retries.
        dst_path = os.path.join(sub, "atomic_dst.json")
        src_path = os.path.join(sub, "atomic_src.json")
        with open(dst_path, "w", encoding="utf-8") as stream:
            stream.write('{"old": true}')
        with open(src_path, "w", encoding="utf-8") as stream:
            stream.write('{"new": true}')
        atomic_replace(src_path, dst_path)
        with open(dst_path, encoding="utf-8") as stream:
            replaced_body = stream.read()
        tests.append(("atomic_replace swaps file contents atomically",
                      replaced_body == '{"new": true}' and not os.path.exists(src_path)))

        from unittest import mock
        with mock.patch.object(sys.modules[__name__], "IS_WINDOWS", True), \
                mock.patch.object(os, "replace", side_effect=[PermissionError("winerr 5"), OSError("winerr 32"), None]) as m_rep, \
                mock.patch.object(time, "sleep"):
            atomic_replace("s.tmp", "d.json", retries=4)
            tests.append(("atomic_replace retries transient Windows PermissionError/sharing errors", m_rep.call_count == 3))

        with mock.patch.object(sys.modules[__name__], "IS_WINDOWS", True), \
                mock.patch.object(os, "replace", side_effect=PermissionError("winerr 5")) as m_fail, \
                mock.patch.object(time, "sleep"):
            raised_perm = False
            try:
                atomic_replace("s.tmp", "d.json", retries=2)
            except PermissionError:
                raised_perm = True
            tests.append(("atomic_replace raises after exhausting Windows retries", raised_perm and m_fail.call_count == 3))

        # resolve_windows_command: POSIX passthrough and Windows npm shim cases.
        cmd_in = ["pi", "--version"]
        cmd_out = resolve_windows_command(cmd_in)
        tests.append(("resolve_windows_command returns a POSIX list copy unchanged",
                      cmd_out == cmd_in and cmd_out is not cmd_in))

        shim1 = os.path.join(sub, "npm-shim")
        shim2 = os.path.join(sub, "node-shim")
        plain = os.path.join(sub, "plain-shim")
        for path, body in ((shim1, b"#!/usr/bin/env node\n"), (shim2, b"#!/bin/sh\nexec node \"$0.js\"\n"),
                           (plain, b"plain text without shebang\n")):
            with open(path, "wb") as stream:
                stream.write(body)
        with open(shim1 + ".cmd", "w", encoding="utf-8") as stream:
            stream.write("@node shim.js %*\n")

        npm_dir = os.path.join(td, "npm tools")
        os.makedirs(npm_dir)
        node_exe = os.path.join(npm_dir, "node.exe")
        entry_js = os.path.join(npm_dir, "node_modules", "test-cli", "bin", "cli.js")
        os.makedirs(os.path.dirname(entry_js))
        for path in (node_exe, entry_js):
            with open(path, "w", encoding="utf-8") as stream:
                stream.write("")
        npm_shim = os.path.join(npm_dir, "tool.cmd")
        npm_launcher = npm_shim[:-4]
        with open(npm_launcher, "w", encoding="utf-8") as stream:
            stream.write("#!/bin/sh\n")
        npm_body = (
            '@ECHO off\nGOTO start\n:find_dp0\nSET dp0=%~dp0\nEXIT /b\n'
            ':start\nSETLOCAL\nCALL :find_dp0\nIF EXIST "%dp0%\\node.exe" (\n'
            '  SET "_prog=%dp0%\\node.exe"\n) ELSE (\n  SET "_prog=node"\n'
            '  SET PATHEXT=%PATHEXT:;.JS;=;%\n)\n'
            'endLocal & goto #_undefined_# 2>NUL || title %COMSPEC% & '
            '"%_prog%" "%dp0%\\node_modules\\test-cli\\bin\\cli.js" %*\n'
        )
        old_npm_body = (
            '@IF EXIST "%~dp0\\node.exe" (\n'
            '  "%~dp0\\node.exe" "%~dp0\\node_modules\\test-cli\\bin\\cli.js" %*\n'
            ') ELSE (\n  @node "%~dp0\\node_modules\\test-cli\\bin\\cli.js" %*\n)\n'
        )
        prompt_args = ["--inspect", 'line one\n--- a/app.py\n+++ b/app.py\n+& | %PATH% ^ "quoted"\n',
                       "&", "|", "%", "^", "", "x" * 9000]
        with mock.patch.object(sys.modules[__name__], "IS_WINDOWS", True):
            for label, body in (("modern %dp0%", npm_body), ("legacy %~dp0", old_npm_body)):
                with open(npm_shim, "w", encoding="utf-8") as stream:
                    stream.write(body)
                for launcher in (npm_shim, npm_launcher):
                    original = [launcher] + prompt_args
                    resolved = resolve_windows_command(original)
                    tests.append((f"npm {label} {os.path.splitext(launcher)[1] or 'extensionless'} shim uses native Node and preserves multiline/metacharacter/long argv",
                                  resolved == [node_exe, entry_js] + prompt_args
                                  and original == [launcher] + prompt_args))
            with mock.patch.object(shutil, "which", side_effect=lambda name: npm_shim if name == "tool" else None):
                tests.append(("npm shim found through PATH bypasses cmd.exe",
                              resolve_windows_command(["tool"] + prompt_args) == [node_exe, entry_js] + prompt_args))
            os.unlink(node_exe)
            path_node = os.path.join(sub, "node.exe")
            with open(path_node, "w", encoding="utf-8") as stream:
                stream.write("")
            with mock.patch.object(shutil, "which", side_effect=lambda name: path_node if name == "node" else None):
                tests.append(("npm shim falls back to native Node from PATH",
                              resolve_windows_command([npm_shim] + prompt_args) == [path_node, entry_js] + prompt_args))
            with mock.patch.object(shutil, "which", return_value=None):
                tests.append(("npm shim without native Node is not rewritten",
                              resolve_windows_command([npm_shim] + prompt_args) == [npm_shim] + prompt_args))
            with mock.patch.object(shutil, "which", side_effect=lambda name: path_node if name == "node.exe" else None):
                with open(npm_shim, "w", encoding="utf-8") as stream:
                    stream.write(npm_body.replace("bin\\cli.js", "bin\\missing.js"))
                tests.append(("npm shim with missing entrypoint is not rewritten",
                              resolve_windows_command([npm_shim] + prompt_args) == [npm_shim] + prompt_args))
                for body in (
                        '@echo "%dp0%\\node_modules\\test-cli\\bin\\cli.js" %*\n',
                        '@notnode "%dp0%\\node_modules\\test-cli\\bin\\cli.js" %*\n',
                        'SET "_prog=other.exe"\n"%_prog%" "%dp0%\\node_modules\\test-cli\\bin\\cli.js" %*\n'):
                    with open(npm_shim, "w", encoding="utf-8") as stream:
                        stream.write(body)
                    tests.append(("non-Node batch commands are never mistaken for npm Node shims",
                                  resolve_windows_command([npm_shim] + prompt_args) == [npm_shim] + prompt_args))
                relative_shim = os.path.join(npm_dir, "bin", "relative.cmd")
                os.makedirs(os.path.dirname(relative_shim))
                with open(relative_shim, "w", encoding="utf-8") as stream:
                    stream.write('@node "%~dp0\\..\\node_modules\\test-cli\\bin\\cli.js" %*\n')
                tests.append(("npm entrypoints are anchored to the shim directory, including parent-relative paths",
                              resolve_windows_command([relative_shim] + prompt_args) == [path_node, entry_js] + prompt_args))

        with mock.patch.object(sys.modules[__name__], "IS_WINDOWS", True):
            resolved_sibling = resolve_windows_command([shim1, "--json"])
            tests.append(("resolve_windows_command prefers sibling .cmd for npm extensionless shim",
                          resolved_sibling == [shim1 + ".cmd", "--json"]))
            with mock.patch.object(sys.modules[__name__], "find_git_bash", return_value="bash-test.exe"):
                resolved_bash = resolve_windows_command([shim2, "-p", "hi"])
            tests.append(("resolve_windows_command wraps extensionless #! shim with Git Bash when no sibling exe/cmd",
                          resolved_bash == ["bash-test.exe", shim2, "-p", "hi"]))
            plain_resolved = resolve_windows_command([plain])
            tests.append(("resolve_windows_command leaves non-shebang extensionless file unchanged",
                          plain_resolved == [plain]))
            with mock.patch.object(shutil, "which", return_value=os.path.join(sub, "npm", "tool.cmd")):
                resolved_cmd = resolve_windows_command(["tool.cmd", "run"])
            tests.append(("resolve_windows_command uses shutil.which resolution for .cmd/.bat names",
                          resolved_cmd == [os.path.join(sub, "npm", "tool.cmd"), "run"]))

    if IS_WINDOWS:
        noop_job = WinJobObject()
        tests.append(("WinJobObject instantiates with KILL_ON_JOB_CLOSE handle", bool(noop_job.handle)))
        terminate_job(noop_job)
        tests.append(("WinJobObject closes cleanly via terminate_job", noop_job.handle is None))
    else:
        tests.append(("WinJobObject is a POSIX no-op", WinJobObject().handle is None and assign_process_to_job(None) is None))

    alive, tok = process_identity(os.getpid())
    tests.append(("process_identity detects current process alive with stable token", alive and bool(tok)))
    dead_alive, dead_tok = process_identity(99999999)
    tests.append(("process_identity detects nonexistent PID dead", (not dead_alive) and dead_tok is None))

    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        **process_group_popen_kwargs(),
    )
    try:
        tests.append(("pid_alive true for running child", pid_alive(proc.pid)))
        kill_process_group(proc.pid, force=True)
        proc.wait(timeout=5)
        tests.append(("kill_process_group terminates child cleanly", proc.returncode is not None))
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    passed = sum(1 for _, ok in tests if ok)
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    print(f"Summary: {passed}/{len(tests)} passed")
    return 0 if passed == len(tests) else 1


if __name__ == "__main__":
    if "--self-test" in sys.argv:
        sys.exit(_run_self_tests())
    print(f"fleet_compat: platform={sys.platform} is_windows={IS_WINDOWS} git_bash={find_git_bash()}")
