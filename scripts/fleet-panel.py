#!/usr/bin/env python3
"""Standalone local WebUI daemon & REST API for the agy-fleet plugin.

Binds loopback by default; optional --lan serves physical LAN and saved IPv4
networks with one-time pairing and 30-day HttpOnly sessions. Identity-verified
via /api/health and Origin-checked on all mutating requests. Reads/writes the 4 standard local JSON contracts so
it stays zero-coupled from agy-check today and easy to merge later.

Subcommands:
  serve [--port 18920] [--lan]
  ensure [--port 18920] [--lan] [--networks CIDRs|none] [--restart] [--open] [--json]
  pair [--port 18920] [--json]
  revoke [--port 18920] [--json]
  stop [--json]
  --self-test
"""

import argparse
from collections import OrderedDict
import copy
from contextlib import contextmanager, nullcontext
import datetime
import gzip
import shlex
import fleet_compat
from fleet_compat import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import inspect
import hashlib
import hmac
import html
import ipaddress
import json
import math
import os
import platform
import re
import secrets
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Dict, List, Optional, Tuple

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
PLUGIN_ROOT = os.path.realpath(os.path.join(SCRIPT_DIR, ".."))
HOME = os.path.realpath(os.path.expanduser("~"))
APP_ID = "agy-fleet"
try:
    with open(os.path.join(PLUGIN_ROOT, 'plugin.json'), encoding='utf-8') as _version_file:
        APP_VERSION = str(json.load(_version_file).get('version') or '1.0.0')
except (OSError, ValueError, AttributeError):
    APP_VERSION = '1.0.0'
DEFAULT_PORT = 18920
PORT_SCAN_SPAN = 16
SESSION_COOKIE = 'agy_fleet_session'
PAIRING_CODE_TTL_SEC = 600.0
PAIRING_MAX_ATTEMPTS = 5
DEVICE_ACCESS_SEC = 30 * 86400.0
MAX_PAIRED_DEVICES = 16
FX_TTL_SEC = 6 * 3600.0
NATIVE_STALE_SEC = 7200.0
GZIP_MIN_BYTES = 1024
RESPONSE_TTL_SEC = 15.0
OVERVIEW_TTL_SEC = 1.5
# POST endpoints that evaluate drafts without persisting anything; every other
# POST/PUT/DELETE drops the response cache before its reply is written.
READ_ONLY_POSTS = frozenset(('/api/routing', '/api/routing/preview', '/api/routing/ladder'))
_INTERFACE_CACHE: Optional[Tuple[float, List[Tuple[str, str]]]] = None
_INTERFACE_LOCK = threading.Lock()


def _fx_cache_path() -> str:
    return os.path.join(_panel_dir(), "fx-cache.json")


FX_CURRENCIES = ("USD", "CNY", "HKD", "EUR", "GBP", "JPY", "SGD", "TWD")


_HOST_PILL_LABELS = {
    "agy": ("Antigravity", "AGY"),
    "pi": ("Pi", "Pi"),
    "claude": ("Claude", "Claude"),
    "codex": ("Codex", "Codex"),
    "omp": ("OMP", "OMP"),
    "standalone": ("", ""),
}


def _brand_info(brand: str, host: str) -> Dict[str, str]:
    if host == "custom":
        label, short = "", ""
    elif host in _HOST_PILL_LABELS:
        label, short = _HOST_PILL_LABELS[host]
    else:
        label = host.upper() if len(host) <= 4 else host.capitalize()
        short = host[:6].upper() if len(host) <= 4 else host[:6].capitalize()
    return {"brand": brand, "host": host, "host_label": label, "host_short": short}


def resolve_panel_brand(env=None, plugin_root=None) -> Dict[str, str]:
    """Resolve the primary brand and host badge without touching APP_ID or storage keys."""
    env_map = os.environ if env is None else env
    raw_app_name = str(env_map.get("FLEET_APP_NAME") or "").strip()
    if raw_app_name:
        printable = "".join(ch for ch in raw_app_name if ch.isprintable()).strip()[:32].strip()
        if printable:
            return _brand_info(printable, "custom")

    fleet_host = str(env_map.get("FLEET_HOST") or "").strip().lower()
    if fleet_host:
        if fleet_host in ("standalone", "cli", "none", "yieldfleet"):
            return _brand_info("YieldFleet", "standalone")
        match = re.match(r"^[a-z0-9][a-z0-9_-]{0,11}", fleet_host)
        if match and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,11}", match.group(0)):
            return _brand_info("YieldFleet", match.group(0))

    root = str(plugin_root if plugin_root is not None else PLUGIN_ROOT or "")
    norm_root = root.replace("\\", "/").rstrip("/") + "/"
    norm_root_lower = norm_root.lower()
    if env_map.get("PI_AGENT_DIR") or env_map.get("PI_CODING_AGENT") or "/.pi/" in norm_root_lower:
        return _brand_info("YieldFleet", "pi")

    agy_marker = False
    if root:
        try:
            with open(os.path.join(root, ".agy-fleet-install.json"), encoding="utf-8") as marker_file:
                marker = json.load(marker_file)
            agy_marker = isinstance(marker, dict) and marker.get("mode") == "agy-plugin"
        except (OSError, ValueError):
            agy_marker = False
    if (env_map.get("ANTIGRAVITY_CONVERSATION_ID") or env_map.get("ANTIGRAVITY_CLI_ALIAS")
            or "/.gemini/config/plugins/" in norm_root_lower or agy_marker):
        return _brand_info("YieldFleet", "agy")
    if env_map.get("CLAUDECODE") or env_map.get("CLAUDE_CODE"):
        return _brand_info("YieldFleet", "claude")
    if env_map.get("CODEX_HOME") or env_map.get("CODEX_CLI"):
        return _brand_info("YieldFleet", "codex")
    return _brand_info("YieldFleet", "standalone")


def _render_branded_html(raw_html: str, brand: str, host_label: str = "", host_short: str = "") -> str:
    """Inject the display brand and host pill into static HTML safely before first paint."""
    safe_brand = html.escape(str(brand or "YieldFleet"), quote=True)
    safe_label = html.escape(str(host_label or ""), quote=True)
    safe_short = html.escape(str(host_short or ""), quote=True)

    raw_html = re.sub(
        r'(<span\b[^>]*?(?<![-\w])class\s*=\s*["\'][^"\']*\bbrand-name\b[^"\']*["\'][^>]*>)(.*?)(</span>)',
        lambda m: m.group(1) + safe_brand + m.group(3),
        raw_html, flags=re.I | re.S,
    )

    if host_label:
        pill_html = (f'<span id="brandHost" class="brand-host" title="Running in {safe_label}">'
                     f'<span class="brand-host-full">{safe_label}</span>'
                     f'<span class="brand-host-short" aria-hidden="true">{safe_short}</span></span>')
    else:
        pill_html = ('<span id="brandHost" class="brand-host" hidden>'
                     '<span class="brand-host-full"></span>'
                     '<span class="brand-host-short" aria-hidden="true"></span></span>')
    pill_pattern = (
        r'<span\b[^>]*\bid\s*=\s*["\']brandHost["\'][^>]*>\s*'
        r'<span\b[^>]*>.*?</span>\s*<span\b[^>]*>.*?</span>\s*</span>'
    )
    if re.search(pill_pattern, raw_html, flags=re.I | re.S):
        raw_html = re.sub(pill_pattern, lambda _m: pill_html, raw_html, count=1, flags=re.I | re.S)
    else:
        raw_html = re.sub(
            r'(<span\b[^>]*?(?<![-\w])class\s*=\s*["\'][^"\']*\bbrand-name\b[^"\']*["\'][^>]*>.*?</span>)',
            lambda m: m.group(1) + "\n        " + pill_html,
            raw_html, count=1, flags=re.I | re.S,
        )
    meta_name_first = (
        r'(<meta\b[^>]*?(?<![-\w])name\s*=\s*["\']apple-mobile-web-app-title["\']'
        r'[^>]*?(?<![-\w])content\s*=\s*["\'])[^"\']*(["\'][^>]*>)'
    )
    meta_content_first = (
        r'(<meta\b[^>]*?(?<![-\w])content\s*=\s*["\'])[^"\']*(["\'][^>]*?'
        r'(?<![-\w])name\s*=\s*["\']apple-mobile-web-app-title["\'][^>]*>)'
    )
    for pattern in (meta_name_first, meta_content_first):
        raw_html = re.sub(
            pattern, lambda m: m.group(1) + safe_brand + m.group(2),
            raw_html, flags=re.I,
        )

    def _title_repl(match):
        open_tag = re.sub(r'\s+data-i18n\s*=\s*(["\']).*?\1', "", match.group(1))
        inner = match.group(2)
        suffix = " ·" + inner.split("·", 1)[1] if "·" in inner else ""
        return f"{open_tag}{safe_brand}{suffix}{match.group(3)}"

    raw_html = re.sub(r"(<title\b[^>]*>)(.*?)(</title>)", _title_repl, raw_html, flags=re.I | re.S)
    raw_html = re.sub(
        r'(<html\b[^>]*?(?<![-\w])data-brand\s*=\s*["\'])[^"\']*(["\'])',
        lambda m: m.group(1) + safe_brand + m.group(2),
        raw_html, flags=re.I,
    )
    return raw_html


def _fetch_live_usd_cny(timeout: float = 4.0) -> Dict[str, Any]:
    """Fetch live USD->multi-currency spot rates from keyless public endpoints."""
    sources = (
        ("open.er-api", "https://open.er-api.com/v6/latest/USD",
         lambda d: d.get("rates") if isinstance(d.get("rates"), dict) else {}),
        ("jsdelivr-fx", "https://cdn.jsdelivr.net/npm/@fawazahmed0/currency-api@latest/v1/currencies/usd.json",
         lambda d: {k.upper(): v for k, v in (d.get("usd") or {}).items()} if isinstance(d.get("usd"), dict) else {}),
        ("frankfurter.dev", "https://api.frankfurter.dev/v1/latest?base=USD",
         lambda d: d.get("rates") if isinstance(d.get("rates"), dict) else {}),
    )
    last_err = "no FX sources configured"
    for name, url, extract in sources:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": f"{APP_ID}/{APP_VERSION}"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            raw = extract(data)
            rates: Dict[str, float] = {"USD": 1.0}
            for code in FX_CURRENCIES:
                if code == "USD":
                    continue
                val = raw.get(code)
                if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val) and 0 < val <= 10000.0:
                    rates[code] = round(float(val), 4)
            cny = rates.get("CNY")
            if cny is not None and 1.0 <= cny <= 50.0 and len(rates) >= 5:
                return {"rate": cny, "rates": rates, "source": name, "fetched_at": time.time()}
            last_err = f"{name} returned incomplete rates ({len(rates)})"
        except Exception as exc:
            last_err = f"{name}: {exc}"
    raise RuntimeError(f"Live FX fetch failed ({last_err})")


def _panel_dir() -> str:
    return os.path.realpath(
        os.path.expanduser(os.environ.get("AGY_FLEET_PANEL_DIR") or os.path.join(HOME, ".cache", "agy-fleet"))
    )


@contextmanager
def _file_lock(lock_name):
    """Serialize cross-process updates using a stable, private lock inode."""
    if fcntl is None:
        yield
        return
    parent = _panel_dir()
    os.makedirs(parent, mode=0o700, exist_ok=True)
    os.chmod(parent, 0o700)
    fd = os.open(os.path.join(parent, lock_name), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        if not fleet_compat.IS_WINDOWS:
            os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def _panel_state_path() -> str:
    return os.path.join(_panel_dir(), "panel.json")


def _panel_log_path() -> str:
    return os.path.join(_panel_dir(), "panel.log")


def _workers_dir() -> str:
    return os.path.realpath(
        os.path.expanduser(os.environ.get("AGENT_DELEGATE_STATUS_DIR") or os.path.join(HOME, ".cache", "agy-workers"))
    )


def _atomic_write_json(path: str, payload: Any) -> None:
    parent = os.path.dirname(os.path.realpath(path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".panel.", suffix=".tmp", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
            f.write("\n")
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _atomic_write_bytes(path: str, payload: bytes, mode: int = 0o600) -> None:
    """Restore exact pre-transaction bytes with atomic replacement."""
    parent = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(prefix='.panel-rollback.', dir=parent)
    try:
        with os.fdopen(fd, 'wb') as stream:
            if not fleet_compat.IS_WINDOWS:
                os.fchmod(stream.fileno(), mode)
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def _merge_policy_patch(routing_mod, policy, patch):
    """Preview the same per-agent replacement/deletion semantics as save_policy."""
    merged = routing_mod._merge(policy, {k: v for k, v in patch.items() if k != 'agent_profiles'})
    if 'agent_profiles' in patch:
        merge_profiles = getattr(routing_mod, '_merge_agent_profiles', None)
        if callable(merge_profiles):
            merged['agent_profiles'] = merge_profiles(policy.get('agent_profiles'), patch['agent_profiles'])
        else:
            profiles = dict(policy.get('agent_profiles') or {})
            for aid, profile in patch['agent_profiles'].items():
                if profile is None:
                    profiles.pop(aid, None)
                else:
                    profiles[aid] = dict(profile)
            merged['agent_profiles'] = profiles
    return merged


def _load_json_safe(path: str, default: Any) -> Any:
    if not os.path.isfile(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def _budget_raw_overrides(budget_mod) -> Dict[str, Any]:
    """Unpruned overrides.json (elapsed cooldown deadlines included); {} when unavailable."""
    loader = getattr(budget_mod, "_load_raw_overrides", None)
    if loader is None:
        return {}
    try:
        raw = loader()
    except Exception:
        return {}
    return raw if isinstance(raw, dict) else {}


def _evaluate_all_compat(budget_mod, snap: Dict[str, Any], *, overrides: Any, reg_data: Any,
                         gate_pool: Any, now: float) -> Dict[str, Any]:
    """budget_mod.evaluate_all with raw_overrides so elapsed cooldowns surface as refresh_pending.

    Also passes outstanding reservations, so displayed balances match what the next dispatch
    can actually spend. Tolerates a legacy evaluate_all that predates either keyword.
    """
    kwargs: Dict[str, Any] = {"overrides": overrides, "reg_data": reg_data, "gate_pool": gate_pool, "now": now}
    try:
        params = inspect.signature(budget_mod.evaluate_all).parameters
        takes_raw = "raw_overrides" in params or any(p.kind is p.VAR_KEYWORD for p in params.values())
        takes_reservations = "reservations" in params
    except (TypeError, ValueError):
        takes_raw = takes_reservations = False
    if takes_raw:
        kwargs["raw_overrides"] = _budget_raw_overrides(budget_mod)
    if takes_reservations and callable(getattr(budget_mod, "load_reservations", None)):
        kwargs["reservations"] = budget_mod.load_reservations()
    return budget_mod.evaluate_all(snap, **kwargs)


def _sane_expiry(value: Any) -> Optional[float]:
    """Mirror of fleet-gate.sane_expiry for module-level use before a server exists.

    Returns a finite, non-boolean POSIX timestamp, or None for None / bool / NaN / +/-inf /
    non-numeric / overflowing values (guards OverflowError from e.g. 10**400).
    """
    if value is None or isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        ts = float(value)
    except (OverflowError, ValueError):
        return None
    return ts if math.isfinite(ts) else None


def _read_only_gate_config(cfg_path: str, now: float) -> Dict[str, Any]:
    """Focus-pool view of english-gate.json for GET handlers: never writes the file.

    gate_mod.load_config persists expired-entry cleanup back to disk, which a GET must not do.
    This reads the file as-is and drops expired only_agents / session_only entries in memory only,
    using the same expiry rule as load_config. Locks whose expires_at is present but malformed
    (bool/NaN/inf/oversized) are dropped too, matching load_config.
    """
    cfg: Dict[str, Any] = {"only_agents": None, "session_only": {}}
    raw = _load_json_safe(cfg_path, {})
    if not isinstance(raw, dict):
        return cfg
    oa = raw.get("only_agents")
    if isinstance(oa, dict):
        raw_exp = oa.get("expires_at")
        exp = _sane_expiry(raw_exp)
        if raw_exp is None or (exp is not None and now < exp):
            cfg["only_agents"] = dict(oa)  # preserves optional 'mode' ('only'|'exclude')
    so = raw.get("session_only")
    if isinstance(so, dict):
        kept: Dict[str, Any] = {}
        for cid, entry in so.items():
            if not isinstance(entry, dict):
                continue
            raw_exp = entry.get("expires_at")
            exp = _sane_expiry(raw_exp)
            if raw_exp is not None and exp is None:
                continue  # malformed expiry never surfaces as an active lock
            if exp is not None and now >= exp:
                continue
            kept[str(cid)] = dict(entry)  # preserves optional 'mode' ('only'|'exclude')
        cfg["session_only"] = kept
    return cfg


def _cfg_gate_rule(cfg: Dict[str, Any], conv_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Sanitized session-then-global rule read directly from cfg, preserving 'mode'."""
    def entry_rule(entry: Any, scope: str) -> Optional[Dict[str, Any]]:
        if not isinstance(entry, dict) or not isinstance(entry.get("agents"), list) or not entry["agents"]:
            return None
        return {
            "scope": scope,
            "mode": "exclude" if entry.get("mode") == "exclude" else "only",
            "agents": [str(agent) for agent in entry["agents"]],
            "expires_at": entry.get("expires_at"),
        }

    so = cfg.get("session_only") if isinstance(cfg, dict) else None
    if conv_id and isinstance(so, dict):
        rule = entry_rule(so.get(str(conv_id)), "session")
        if rule is not None:
            return rule
    return entry_rule(cfg.get("only_agents") if isinstance(cfg, dict) else None, "global")


def _active_gate_rule(gate_mod, cfg: Dict[str, Any], conv_id: Optional[str] = None) -> Any:
    """active_gate_rule(cfg, conv_id=...) when supported, else legacy active_focus_pool tuple.

    Lets the panel pass exclude-mode rules through to budget/routing while staying
    compatible with older or mocked gate modules that only expose active_focus_pool.
    """
    rule_fn = getattr(gate_mod, "active_gate_rule", None)
    if callable(rule_fn):
        return rule_fn(cfg, conv_id=conv_id) if conv_id is not None else rule_fn(cfg)
    # Legacy gate module: resolve the rule straight from cfg so exclude-mode survives the
    # 3-tuple active_focus_pool, which can only represent allowlists.
    direct = _cfg_gate_rule(cfg, conv_id)
    if direct is not None:
        return direct
    if conv_id is not None:
        return gate_mod.active_focus_pool(cfg, conv_id=conv_id)
    return gate_mod.active_focus_pool(cfg)


def _ipv4_networks(networks) -> List[str]:
    if not isinstance(networks, (list, tuple)):
        raise ValueError("networks must be a list of IPv4 CIDRs")
    result = []
    for value in networks:
        try:
            if not isinstance(value, str) or not value.strip():
                raise ValueError()
            net = ipaddress.ip_network(value.strip(), strict=False)
            if net.version != 4:
                raise ValueError()
        except ValueError:
            raise ValueError(f"Invalid network {value!r} (expected IPv4 CIDR such as 10.66.0.0/24)") from None
        if str(net) not in result:
            result.append(str(net))
    return result


def read_lan_settings(now: Optional[float] = None) -> Dict[str, Any]:
    cur = time.time() if now is None else now
    raw = _load_json_safe(os.path.join(_panel_dir(), "panel-lan.json"), {})
    if not isinstance(raw, dict):
        raw = {}
    networks = []
    for value in raw.get("networks", []) if isinstance(raw.get("networks"), list) else []:
        try:
            networks.extend(n for n in _ipv4_networks([value]) if n not in networks)
        except ValueError:
            pass
    devices = []
    for dev in raw.get("devices", []) if isinstance(raw.get("devices"), list) else []:
        if not isinstance(dev, dict) or not re.fullmatch(r"[0-9a-f]{64}", str(dev.get("hash", ""))):
            continue
        if not all(isinstance(dev.get(key), (int, float)) and not isinstance(dev[key], bool)
                   and math.isfinite(dev[key]) for key in ("paired_at", "expires_at")):
            continue
        if dev["expires_at"] <= cur or not isinstance(dev.get("agent"), str):
            continue
        devices.append({key: dev[key] for key in ("hash", "agent", "paired_at", "expires_at")})
    return {"networks": networks, "devices": devices[-MAX_PAIRED_DEVICES:]}


def write_lan_settings(settings: Dict[str, Any]) -> None:
    parent = _panel_dir()
    os.makedirs(parent, mode=0o700, exist_ok=True)
    os.chmod(parent, 0o700)
    fd, tmp = tempfile.mkstemp(prefix=".panel-lan.", suffix=".tmp", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            if not fleet_compat.IS_WINDOWS:
                os.fchmod(f.fileno(), 0o600)
            json.dump(settings, f, indent=2)
            f.write("\n")
        os.replace(tmp, os.path.join(parent, "panel-lan.json"))
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def set_lan_networks(networks) -> List[str]:
    validated = _ipv4_networks(networks)
    with _file_lock('panel-lan.lock'):
        settings = read_lan_settings()
        settings["networks"] = validated
        write_lan_settings(settings)
    return validated


def _parse_interfaces(output: str, *, ip_command: bool = False) -> List[Tuple[str, str]]:
    entries = []
    name = None
    for line in output.splitlines():
        if ip_command:
            match = re.match(r"\d+:\s+(\S+)\s+inet\s+(\d+\.\d+\.\d+\.\d+)/", line)
            if match:
                entries.append((match[1].split("@", 1)[0], match[2]))
            continue
        match = re.match(r"^(\S+?)(?::|\s)", line)
        if match:
            name = match[1]
        inet = re.search(r"\binet\s+(?:addr:)?(\d+\.\d+\.\d+\.\d+)\b", line)
        if name and inet:
            entries.append((name, inet[1]))
    return entries


def _decode_console_output(raw: Any) -> str:
    """Decode console bytes (UTF-8, OEM/ANSI codepage, then lossy) without ever raising."""
    if isinstance(raw, str):
        return raw
    if not isinstance(raw, (bytes, bytearray)):
        return ""
    encodings = ["utf-8"]
    try:
        import ctypes
        oem = int(ctypes.windll.kernel32.GetOEMCP())  # type: ignore[attr-defined]
        if oem:
            encodings.append(f"cp{oem}")
    except Exception:
        pass
    try:
        import locale
        encodings.append(locale.getpreferredencoding(False))
    except Exception:
        pass
    for enc in encodings:
        try:
            return bytes(raw).decode(enc)
        except (UnicodeDecodeError, LookupError):
            continue
    return bytes(raw).decode("utf-8", errors="replace")


_IPCONFIG_BAD_LABEL = re.compile(r"gateway|subnet|mask|dns|dhcp|wins|\u7f51\u5173|\u5b50\u7f51|\u63a9\u7801", re.IGNORECASE)


def _parse_windows_ipconfig(output: str) -> List[Tuple[str, str]]:
    """Parse (localized) `ipconfig` output into (adapter header name, IPv4) pairs.

    Adapter headers are the unindented lines ending in a colon (any language); address rows
    are indented `<label> . . . : a.b.c.d` lines whose label names IPv4 / IP Address.
    """
    entries: List[Tuple[str, str]] = []
    name = ""
    for line in (output or "").splitlines():
        if not line.strip():
            continue
        if not line[0].isspace():
            stripped = line.strip()
            if stripped.endswith((":", "\uff1a")):
                name = stripped.rstrip(":\uff1a").strip()
            continue
        label, sep, value = line.partition(":")
        if not sep or not name:
            continue
        if not re.search(r"IPv4|IP[ -]?Address|IP[ -]?Adresse", label, re.IGNORECASE) or _IPCONFIG_BAD_LABEL.search(label):
            continue
        match = re.search(r"(?<![\d.])(\d{1,3}(?:\.\d{1,3}){3})(?![\d.])", value)
        if match:
            entries.append((name, match[1]))
    return entries


_VIRTUAL_INTERFACE_RE = re.compile(
    r"wireguard|(?<![a-z])wg\d|(?<![a-z])tap(?![a-z])|(?<![a-z])u?tun(?![a-z])|wintun|vethernet|wsl|"
    r"tailscale|zerotier|hamachi|loopback|hyper-v|vmware|virtualbox|vbox|docker|openvpn|vpn|npcap|"
    r"bluetooth|isatap|teredo|clash|sing-?box|virtual|pseudo|(?<![a-z])veth|(?<![a-z])virbr|(?<![a-z])br-",
    re.IGNORECASE)
_PHYSICAL_UNIX_RE = re.compile(r"^(en\d+|en[opsx]|eth|wlan|wl)")
_PHYSICAL_WINDOWS_RE = re.compile(
    r"ethernet|wi-?fi|wlan|wireless|local area connection|\blan\b|"
    r"\u4ee5\u592a\u7f51|\u65e0\u7ebf|\u672c\u5730\u8fde\u63a5|\u7121\u7dda|\u30a4\u30fc\u30b5\u30cd\u30c3\u30c8", re.IGNORECASE)


def _is_physical_interface(name: str) -> bool:
    """True for physical Ethernet/Wi-Fi adapters; tunnels/virtual adapters need explicit --networks."""
    name = str(name or "").strip()
    if not name or _VIRTUAL_INTERFACE_RE.search(name):
        return False
    return bool(_PHYSICAL_UNIX_RE.match(name) or _PHYSICAL_WINDOWS_RE.search(name))


def _read_interfaces(*, force: bool = False) -> List[Tuple[str, str]]:
    global _INTERFACE_CACHE
    with _INTERFACE_LOCK:
        now = time.monotonic()
        if not force and _INTERFACE_CACHE is not None and now - _INTERFACE_CACHE[0] < 5.0:
            return list(_INTERFACE_CACHE[1])
        commands = ([(["ipconfig"], False)] if fleet_compat.IS_WINDOWS else
                    [(["/sbin/ifconfig"], False)] if platform.system() == "Darwin" else [
                        (["ip", "-o", "-4", "addr", "show"], True), (["ifconfig"], False),
                    ])
        entries = []
        for command, ip_command in commands:
            try:
                if fleet_compat.IS_WINDOWS:
                    result = subprocess.run(command, capture_output=True, timeout=2)
                    if result.returncode == 0:
                        entries = _parse_windows_ipconfig(_decode_console_output(result.stdout))
                        break
                    continue
                result = subprocess.run(command, capture_output=True, text=True, timeout=2)
                if result.returncode == 0:
                    entries = _parse_interfaces(result.stdout, ip_command=ip_command)
                    break
            except (OSError, subprocess.TimeoutExpired):
                continue
        if fleet_compat.IS_WINDOWS and not entries:
            try:
                entries = [("windows", item[4][0]) for item in
                           socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET)]
            except OSError:
                pass
        _INTERFACE_CACHE = (now, entries)
        return list(entries)


def get_lan_addresses(networks, interfaces=None) -> List[str]:
    nets = [ipaddress.ip_network(n) for n in _ipv4_networks(networks)]
    entries = []
    for name, address in _read_interfaces() if interfaces is None else interfaces:
        try:
            ip = ipaddress.ip_address(address)
        except ValueError:
            continue
        if ip.version != 4 or ip.is_loopback or ip.is_unspecified:
            continue
        physical = _is_physical_interface(name)
        if physical or any(ip in net for net in nets):
            entries.append((0 if physical else 1, str(ip)))
    return list(dict.fromkeys(address for _, address in sorted(entries, key=lambda row: row[0])))


def get_lan_urls(port, networks, interfaces=None) -> List[str]:
    return [f"http://{address}:{port}/" for address in get_lan_addresses(networks, interfaces)]


def _strip_ipv6_mapped(ip: str) -> str:
    return ip[7:] if ip.lower().startswith("::ffff:") else ip


def _is_loopback_addr(ip: str) -> bool:
    return ip in ("127.0.0.1", "::1", "::ffff:127.0.0.1")


def _parse_host(value: Optional[str]) -> Optional[Tuple[str, Optional[int]]]:
    if not isinstance(value, str):
        return None
    host = value.strip().lower()
    if host == "::1":  # Retain the existing bare IPv6 loopback Host support.
        return (host, None)
    match = re.fullmatch(r"(\[[0-9a-f:]+\]|[a-z0-9.-]+)(?::([0-9]+))?", host)
    if not match:
        return None
    hostname = match[1]
    if hostname.startswith("["):
        try:
            hostname = str(ipaddress.IPv6Address(hostname[1:-1]))
        except ValueError:
            return None
    port = int(match[2]) if match[2] else None
    if port is not None and not 1 <= port <= 65535:
        return None
    return hostname, port


def _is_loopback_host(host_header: Optional[str]) -> bool:
    parsed = _parse_host(host_header)
    return parsed is not None and parsed[0] in ("127.0.0.1", "localhost", "::1")


def _has_forwarded_proxy_headers(headers) -> bool:
    return any(name in headers for name in ("X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto",
                                           "Forwarded", "CF-Connecting-IP", "X-Real-IP"))


def _load_sibling(filename: str, mod_name: str):
    path = os.path.join(SCRIPT_DIR, filename)
    spec = importlib.util.spec_from_file_location(mod_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Cannot load sibling module: {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _direct_opener():
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))


def probe_health(port: int, timeout: float = 1.2) -> Optional[Dict[str, Any]]:
    url = f"http://127.0.0.1:{port}/api/health"
    try:
        with _direct_opener().open(url, timeout=timeout) as r:
            if r.status != 200:
                return None
            data = json.loads(r.read().decode("utf-8", errors="replace"))
        if isinstance(data, dict) and data.get("ok") is True and data.get("app") == APP_ID:
            return data
    except Exception:
        return None
    return None


def _pid_alive(pid: Any) -> bool:
    if not isinstance(pid, int) or pid <= 1:
        return False
    if fleet_compat.IS_WINDOWS:
        return fleet_compat.pid_alive(pid)
    try:
        os.kill(pid, 0)
        return True
    except PermissionError:
        return True
    except (OSError, OverflowError):
        return False


def _short_model(model: str) -> str:
    if not model:
        return ""
    return model.split("/", 1)[1] if "/" in model else model


def _is_native_snapshot(name: str, rec: Dict[str, Any]) -> bool:
    """Shared native-marker predicate (mirrors agy-workers.py): native if ANY marker matches."""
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


_EXTERNAL_RUNNER_MARKERS = ("agent-delegate", "agent-stream", "pi", "omp", "claude", "muse", "kimi", "codex", "grok")

_RUNNER_START_TOLERANCE_SEC = 5.0
_LSTART_FORMATS = ("%a %b %d %H:%M:%S %Y", "%a %b %d %H:%M:%S %y")


def _parse_lstart_epoch(value: Any) -> Optional[float]:
    """Parse an OS `lstart` string (local time) to epoch seconds, or None."""
    if not isinstance(value, str):
        return None
    text = " ".join(value.strip().split())
    if not text:
        return None
    for fmt in _LSTART_FORMATS:
        try:
            parsed = datetime.datetime.strptime(text, fmt)
        except (ValueError, TypeError):
            continue
        try:
            return parsed.timestamp()
        except Exception:
            return None
    return None


def _parse_recorded_started_epoch(rec: Dict[str, Any]) -> Optional[float]:
    """Epoch for rec's runner_started_at/started_at, or None if missing/invalid."""
    for key in ("runner_started_at", "started_at"):
        if key not in rec:
            continue
        value = rec.get(key)
        if isinstance(value, bool):
            continue
        if isinstance(value, (int, float)):
            try:
                epoch = float(value)
            except (TypeError, ValueError):
                continue
            if math.isfinite(epoch) and epoch > 0:
                return epoch
            continue
        if isinstance(value, str) and value.strip():
            text = value.strip()
            try:
                epoch = float(text)
                if math.isfinite(epoch) and epoch > 0:
                    return epoch
                continue
            except (TypeError, ValueError):
                pass
            epoch = _parse_lstart_epoch(text)
            if epoch is not None:
                return epoch
            try:
                iso = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
                if iso.tzinfo is None:
                    iso = iso.replace(tzinfo=datetime.timezone.utc)
                return iso.timestamp()
            except Exception:
                continue
    return None


def _token_matches_runner_script(token: str, recorded: str, recorded_base: str) -> bool:
    clean = str(token or "").strip().strip("'\"").rstrip(",;:")
    if not clean or not recorded:
        return False
    if clean == recorded:
        return True
    if recorded_base and os.path.basename(clean) == recorded_base:
        return True
    if "/" in clean and "/" in recorded:
        try:
            if os.path.realpath(clean) == os.path.realpath(recorded):
                return True
        except Exception:
            pass
    return False


def _runner_argv_matches(argv: List[str], runner_script: str) -> bool:
    """Exact argv[0]/argv[1] identity check; later prompt args never match."""
    if not argv or not runner_script:
        return False
    recorded = runner_script.strip()
    recorded_base = os.path.basename(recorded)
    if not recorded_base:
        return False
    head = [str(argv[0]).lower(), str(argv[1]).lower() if len(argv) > 1 else ""]
    if any("antigravity" in tok or "agy-native" in tok for tok in head):
        return False
    if _token_matches_runner_script(argv[0], recorded, recorded_base):
        return True
    if len(argv) > 1 and _token_matches_runner_script(argv[1], recorded, recorded_base):
        base0 = os.path.basename(str(argv[0])).lower()
        return base0.startswith("python") or base0.startswith("pypy") or base0 in ("python", "python3", "py")
    return False


def _verify_external_runner_process(pid: Any, rec: Dict[str, Any]) -> bool:
    """Fail-closed live identity check for an external runner PID.

    Requires recorded runner identity metadata, then confirms via
    `ps -o uid=,lstart=,args=` that the live process belongs to the current
    uid, its argv[0]/argv[1] exactly identify the recorded runner script,
    and its birth time matches the recorded start within 5 seconds.
    A recycled PID whose prompt merely mentions a backend name never passes.
    """
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 1:
        return False
    if not isinstance(rec, dict):
        return False
    # (a) Recorded identity metadata is mandatory: fail closed when missing.
    rec_pid = rec.get("runner_pid")
    if not isinstance(rec_pid, int) or isinstance(rec_pid, bool) or rec_pid != pid:
        return False
    if fleet_compat.IS_WINDOWS:
        token = rec.get("process_start_token")
        if not isinstance(token, str) or not token.strip():
            return False
        try:
            alive, live_token = fleet_compat.process_identity(pid)
        except Exception:
            return False
        return alive and isinstance(live_token, str) and live_token == token
    runner_script = rec.get("runner_script")
    if not isinstance(runner_script, str) or not runner_script.strip():
        return False
    recorded_epoch = _parse_recorded_started_epoch(rec)
    if recorded_epoch is None:
        return False
    try:
        result = subprocess.run(["ps", "-p", str(pid), "-o", "uid=,lstart=,args="],
                                capture_output=True, text=True, timeout=2)
    except Exception:
        return False
    if getattr(result, "returncode", 1) != 0:
        return False
    out = (getattr(result, "stdout", "") or "").strip()
    if not out:
        return False
    line = out.splitlines()[0].strip()
    # uid + 5-field lstart (weekday month day time year) + args remainder.
    parts = line.split(None, 6)
    if len(parts) != 7:
        return False
    try:
        uid = int(parts[0])
    except (TypeError, ValueError):
        return False
    my_uid = fleet_compat.current_uid()
    if my_uid is not None and uid != my_uid:
        return False
    # (d) Live birth time must match the recorded start tightly.
    live_epoch = _parse_lstart_epoch(" ".join(parts[1:6]))
    if live_epoch is None:
        return False
    if abs(live_epoch - recorded_epoch) > _RUNNER_START_TOLERANCE_SEC:
        return False
    # (c) Exact argv[0]/argv[1] script identity, never a substring search.
    args_str = parts[6].strip()
    if not args_str:
        return False
    try:
        argv = shlex.split(args_str)
    except Exception:
        argv = args_str.split()
    if not argv:
        return False
    return _runner_argv_matches(argv, runner_script.strip())


def _read_workers(now: Optional[float] = None) -> List[Dict[str, Any]]:
    cur = time.time() if now is None else now
    wdir = _workers_dir()
    if not os.path.isdir(wdir):
        return []
    items: List[Dict[str, Any]] = []

    def worker_item(name, rec):
        state = str(rec.get("state") or "done")
        native = _is_native_snapshot(name, rec)
        item = dict(rec)
        started = _snapshot_num(rec.get("started_at"))
        started = cur if started is None else started
        updated = _snapshot_num(rec.get("updated_at"))
        updated = started if updated is None else updated
        item['started_at'], item['updated_at'] = started, updated
        if native:
            # Native subagents have no host PID: age their snapshots, not their
            # missing PIDs, and never expose a kill target.
            item["killable"] = False
            item["runner_pid"] = None
            item["pid"] = None
            item["kind"] = str(rec.get("kind") or "native")
            item["adapter"] = str(rec.get("adapter") or "agy-native")
            if state == "running" and cur - updated > NATIVE_STALE_SEC:
                state = "stale"
        else:
            rpid = rec.get("runner_pid")
            if state == "running" and not _pid_alive(rpid):
                state = "stale"
            item["killable"] = bool(
                state == "running"
                and isinstance(rpid, int)
                and not isinstance(rpid, bool)
                and rpid > 1
                and _pid_alive(rpid)
                and rec.get("kind") == "external"
                and rec.get("killable") is True
            )
        elapsed = max(0.0, (cur - started) if state == "running" else (updated - started))
        item["state"] = state
        item["elapsed_sec"] = round(elapsed, 1)
        item["model_short"] = _short_model(str(rec.get("model") or rec.get("backend") or ""))
        return item

    try:
        names = os.listdir(wdir)
    except OSError:
        return []
    for name in names:
        if not name.endswith('.json'):
            continue
        try:
            rec = _load_json_safe(os.path.join(wdir, name), None)
            if isinstance(rec, dict):
                items.append(worker_item(name, rec))
        except Exception:
            continue  # One corrupt worker snapshot must not break the overview.
    items.sort(key=lambda r: (0 if r["state"] == "running" else 1, -float(r.get("updated_at") or 0.0)))
    return items[:25]


_TRANSCRIPT_TAIL_BYTES = 32768
_EMAIL_PATTERN = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_PATH_PATTERN = re.compile(
    r"(?:[A-Za-z][A-Za-z0-9+.-]*://\S+|[A-Za-z]:[\\/]\S+|/\S+|~[\\/]\S+|\.{1,2}[\\/]\S+|"
    r"[\w.@~-]+(?:[\\/][\w.@~-]+)+)"
)
_AUTH_HEADER_PATTERN = re.compile(r"Authorization:\s*(?:Bearer|Basic|Token)\s+\S+", re.IGNORECASE)
_BEARER_PATTERN = re.compile(r"\bBearer\s+[A-Za-z0-9._~+/=-]{6,}", re.IGNORECASE)
_TOKEN_PREFIX_PATTERN = re.compile(r"\b(?:sk|pk|AIza|ghp|gho|ghu|ghs|glpat|xox[abp])[A-Za-z0-9_.-]{10,}\b")
_KV_SECRET_PATTERN = re.compile(
    r"\b(?:api[_-]?key|access[_-]?token|refresh[_-]?token|auth[_-]?token|id[_-]?token|"
    r"token|secret|password|passwd|credential)\s*[:=]\s*[\"']?[^\s\"']+[\"']?",
    re.IGNORECASE,
)
_OPAQUE_TOKEN_PATTERN = re.compile(
    r"(?<![A-Za-z0-9_./~:-])(?!\.\.?/)[A-Za-z0-9_+/=-]{32,}(?![A-Za-z0-9_])"
)
_PARTIAL_REDACTION_PATTERN = re.compile(r"\[(?:r|re|red|reda|redac|redact|redacte|redacted)?$")


def _sanitize_tool_summary(value: Any) -> str:
    """Return a short printable toolSummary label with paths, emails and secrets stripped."""
    if not isinstance(value, str):
        return ""
    text = " ".join(value.split())
    if not text:
        return ""
    text = "".join(ch for ch in text if ch.isprintable())
    for pattern in (_AUTH_HEADER_PATTERN, _BEARER_PATTERN, _TOKEN_PREFIX_PATTERN, _KV_SECRET_PATTERN):
        text = pattern.sub("[redacted]", text)
    text = _EMAIL_PATTERN.sub("[email]", text)
    text = _OPAQUE_TOKEN_PATTERN.sub("[redacted]", text)
    text = _PATH_PATTERN.sub("[path]", text)
    text = " ".join(text.split())
    if len(text) >= 2 and text[0] == text[-1] and text[0] in "\"'`":
        text = text[1:-1].strip()
    clipped = text[:48].rstrip()
    if "[redacted]" in text and len(text) > 48:
        clipped = _PARTIAL_REDACTION_PATTERN.sub("", clipped).rstrip()
    return clipped


def _parse_iso_epoch(value: Any) -> Optional[float]:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=datetime.timezone.utc)
        epoch = parsed.timestamp()
    except (ValueError, OverflowError, OSError):
        return None
    return epoch if math.isfinite(epoch) else None


def _step_elapsed(created_at: Any, started_at: Any) -> Optional[float]:
    epoch = _parse_iso_epoch(created_at)
    start = _sane_expiry(started_at)
    if start is None and isinstance(started_at, str):
        start = _parse_iso_epoch(started_at)
    if epoch is None or start is None:
        return None
    return round(max(0.0, epoch - start), 1)


def _tool_call_id(rec: Dict[str, Any]) -> str:
    for key in ("call_id", "tool_call_id", "id"):
        value = rec.get(key)
        if isinstance(value, str) and value:
            return value
    return ""


def _build_tail_steps(rows: List[Dict[str, Any]], started_at: Any, max_steps: int) -> List[Dict[str, Any]]:
    """Build a zero-PII chronological step list from validated transcript rows."""
    if max_steps <= 0:
        return []
    tool_steps: List[Dict[str, Any]] = []
    open_steps: List[Dict[str, Any]] = []
    open_by_id: Dict[str, Dict[str, Any]] = {}
    closed_ids: set = set()

    def close_turn() -> None:
        for pending in open_steps:
            if pending["state"] != "error":
                pending["state"] = "done"
        open_steps.clear()
        open_by_id.clear()

    for rec in rows:
        kind = rec.get("type")
        if kind == "PLANNER_RESPONSE":
            calls = rec.get("tool_calls")
            if not isinstance(calls, list) or not calls:
                continue
            at = _step_elapsed(rec.get("created_at"), started_at)
            new_steps: List[Tuple[str, Dict[str, Any]]] = []
            for tc in calls:
                if not isinstance(tc, dict):
                    continue
                name = tc.get("name")
                if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", name):
                    continue
                args = tc.get("args")
                if not isinstance(args, dict):
                    args = tc.get("arguments") if isinstance(tc.get("arguments"), dict) else {}
                step = {
                    "state": "running",
                    "at": at,
                    "tool": name,
                    "target": _sanitize_tool_summary(args.get("toolSummary")),
                }
                new_steps.append((_tool_call_id(tc), step))
            if not new_steps:
                continue
            close_turn()
            for call_id, step in new_steps:
                tool_steps.append(step)
                open_steps.append(step)
                if call_id:
                    open_by_id[call_id] = step
        elif kind == "GENERIC":
            exit_code = rec.get("exit_code")
            failed = (
                isinstance(exit_code, (int, float)) and not isinstance(exit_code, bool)
                and math.isfinite(exit_code) and exit_code != 0
            ) or rec.get("status") == "ERROR"
            status = rec.get("status")
            call_id = _tool_call_id(rec)
            if call_id and call_id in open_by_id:
                step = open_by_id[call_id]
            elif call_id and call_id in closed_ids:
                continue
            else:
                step = next((s for s in open_steps if s["state"] != "error"), None)
            if step is None:
                continue
            if failed:
                step["state"] = "error"
            elif status == "DONE":
                if step["state"] != "error":
                    step["state"] = "done"
            elif status == "RUNNING" and step["state"] != "error":
                step["state"] = "running"
                continue
            else:
                continue
            if step in open_steps:
                open_steps.remove(step)
            for key, mapped in list(open_by_id.items()):
                if mapped is step:
                    closed_ids.add(key)
                    del open_by_id[key]
            if call_id:
                closed_ids.add(call_id)
        elif kind == "USER_INPUT":
            close_turn()
    if tool_steps:
        return tool_steps[-max_steps:]
    turn_steps: List[Dict[str, Any]] = []
    for index, rec in enumerate(rows):
        if rec.get("type") == "USER_INPUT":
            turn_steps.append({
                "state": "running" if index == len(rows) - 1 else "done",
                "at": _step_elapsed(rec.get("created_at"), started_at),
                "tool": "turn",
                "target": "user prompt",
            })
    return turn_steps[-max_steps:]


def _inspect_transcript_tail(
    brain_dir, conv_id, *, started_at=None, max_steps=5,
) -> Tuple[bool, str, List[Dict[str, Any]]]:
    """Inspect bounded status metadata and safe recent steps without following links."""
    if (not brain_dir or not isinstance(conv_id, str) or not conv_id
            or conv_id in (".", "..") or "/" in conv_id or "\\" in conv_id
            or "\0" in conv_id):
        return False, "", []
    step_limit = max_steps if isinstance(max_steps, int) and not isinstance(max_steps, bool) else 5
    fd = None
    try:
        if fleet_compat.IS_WINDOWS:
            leaf = fleet_compat.open_in_dir_nofollow(
                brain_dir, (conv_id, ".system_generated", "logs", "transcript.jsonl"), nonblock=True)
        else:
            flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            fd = os.open(brain_dir, flags)
            for component in (conv_id, ".system_generated", "logs"):
                child_fd = os.open(component, flags, dir_fd=fd)
                os.close(fd)
                fd = child_fd
            leaf = os.open("transcript.jsonl", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                           dir_fd=fd)
        try:
            st = os.fstat(leaf)
            if not stat.S_ISREG(st.st_mode):
                return False, "", []
            start = max(0, st.st_size - _TRANSCRIPT_TAIL_BYTES)
            os.lseek(leaf, start, os.SEEK_SET)
            tail = os.read(leaf, _TRANSCRIPT_TAIL_BYTES)
        finally:
            os.close(leaf)
        # Discard the possibly cut first line and any unterminated final append.
        lines = tail.split(b"\n")
        complete = lines[1:-1] if start else lines[:-1]
        rows: List[Dict[str, Any]] = []
        for line in complete:
            try:
                rec = json.loads(line)
            except (ValueError, UnicodeError, RecursionError):
                continue
            if isinstance(rec, dict):
                rows.append(rec)
        steps = _build_tail_steps(rows, started_at, step_limit)
        if not rows:
            return False, "", steps
        last_rec = rows[-1]
        kind = last_rec.get("type")
        if kind == "USER_INPUT":
            return True, "thinking", steps
        if kind == "PLANNER_RESPONSE":
            calls = last_rec.get("tool_calls")
            if not calls:
                return False, "waiting for user", steps
            names = []
            for tc in calls if isinstance(calls, list) else ():
                name = tc.get("name") if isinstance(tc, dict) else None
                if isinstance(name, str) and re.fullmatch(r"[A-Za-z0-9_.-]+", name):
                    names.append(name)
                    if len(names) == 2:
                        break
            return True, f"tool: {', '.join(names)}", steps
        if kind == "GENERIC":
            if last_rec.get("status") == "DONE":
                return False, "tool done", steps
            return True, "running command", steps
        return False, "", steps
    except (OSError, ValueError):
        pass
    finally:
        if fd is not None:
            os.close(fd)
    return False, "", []



def _main_score_summary(items) -> Dict[str, Any]:
    summary = dict.fromkeys((
        "total_n", "running_n", "stalled_n", "idle_n", "rated_n", "clean_n",
        "drifted_n", "stalled_rated_n", "stale_n", "unrated_n",
    ), 0)
    score_sum = 0
    for item in items:
        summary["total_n"] += 1
        if item["state"] in ("running", "stalled", "idle"):
            summary[item["state"] + "_n"] += 1
        summary["stale_n"] += int(item["rating_stale"])
        if item["score_points"] is None:
            # Stale ratings are a subset of effectively unrated sessions.
            summary["unrated_n"] += 1
        else:
            summary["rated_n"] += 1
            summary["stalled_rated_n" if item["outcome"] == "stalled" else item["outcome"] + "_n"] += 1
            score_sum += item["score_points"]
    rated_n = summary["rated_n"]
    summary["clean_pct"] = round(summary["clean_n"] / rated_n * 100.0, 2) if rated_n else None
    summary["avg_score_points"] = round(score_sum / rated_n, 1) if rated_n else None
    return summary


def _snapshot_num(value: Any) -> Optional[float]:
    num = _sane_expiry(value)
    return num if num is not None and num >= 0 else None


def _snapshot_int(value: Any) -> Optional[int]:
    num = _snapshot_num(value)
    return int(num) if num is not None else None


def _snapshot_pct(value: Any) -> Optional[float]:
    num = _sane_expiry(value)
    return round(min(100.0, max(0.0, num)), 1) if num is not None else None


def _safe_context_window(value: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(value, dict):
        return None
    size = _snapshot_int(value.get("contextWindowSize"))
    input_tokens = _snapshot_int(value.get("totalInputTokens"))
    output_tokens = _snapshot_int(value.get("totalOutputTokens"))
    used_pct = _snapshot_pct(value.get("usedPercentage"))
    if size is None and input_tokens is None and output_tokens is None and used_pct is None:
        return None
    return {
        "used_pct": used_pct,
        "size": size,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
    }


def _safe_cache_snapshot(value: Any, include_turns: bool = False) -> Optional[Dict[str, Any]]:
    if not isinstance(value, dict):
        return None
    result: Dict[str, Any] = {
        "available": bool(value.get("available")),
        "hit_pct": _snapshot_pct(value.get("hitRate")),
        "cache_read": _snapshot_int(value.get("cacheRead")),
        "cache_write": _snapshot_int(value.get("cacheWrite")),
        "uncached_input": _snapshot_int(value.get("uncachedInput")),
        "total_prompt": _snapshot_int(value.get("totalPrompt")),
    }
    if include_turns:
        result["turns"] = _snapshot_int(value.get("turns"))
    return result


def _safe_tool_time(value: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(value, dict):
        return None
    total = _snapshot_num(value.get("totalMs"))
    last = _snapshot_num(value.get("lastMs"))
    if total is None and last is None:
        return None
    return {
        "total_ms": round(total, 1) if total is not None else None,
        "last_ms": round(last, 1) if last is not None else None,
    }


def _safe_plan_tier(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    text = " ".join(value.split())
    text = "".join(ch for ch in text if ch.isprintable())
    text = " ".join(tok for tok in text.split() if "@" not in tok)
    return text[:32].rstrip()


def _read_main_sessions(
    budget_mod, history_mod, agy_sessions_dir=None, *, now=None, limit=20,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """Read isolated main-session snapshots into a strict, non-PII display allowlist."""
    cur = time.time() if now is None else now
    source = agy_sessions_dir
    if agy_sessions_dir is history_mod._DEFAULT_AGY_SESSIONS:
        agy_sessions_dir = history_mod.default_agy_sessions_dir()
    fd = None
    if agy_sessions_dir and os.path.isdir(agy_sessions_dir) and not os.path.islink(agy_sessions_dir):
        try:
            fd = (agy_sessions_dir if fleet_compat.IS_WINDOWS else
                  os.open(agy_sessions_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW))
        except OSError:
            pass
    brain_dir = history_mod._agy_brain_dir(source)
    has_brain = bool(brain_dir and os.path.isdir(brain_dir) and not os.path.islink(brain_dir))
    if fd is None and not has_brain:
        return [], _main_score_summary(())
    sessions = {}
    try:
        skip_ids = history_mod._fleet_agy_session_ids(budget_mod, cur)
        with (os.scandir(fd) if fd is not None else nullcontext(())) as entries:
            for entry in entries:
                if not entry.name.endswith(".json"):
                    continue
                try:
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    leaf = (fleet_compat.open_in_dir_nofollow(
                        agy_sessions_dir, (entry.name,), nonblock=True) if fleet_compat.IS_WINDOWS else
                        os.open(entry.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd))
                    with os.fdopen(leaf, encoding="utf-8") as stream:
                        st = os.fstat(stream.fileno())
                        if not stat.S_ISREG(st.st_mode):
                            continue
                        rec = json.load(stream)
                    if not isinstance(rec, dict):
                        continue
                    cid = history_mod._safe_agy_conversation_id(rec.get("conversationId"))
                    if not cid:
                        cid = history_mod._safe_agy_conversation_id(entry.name[:-5])
                    if not cid or cid in skip_ids:
                        continue
                    first_seen = history_mod._agy_snapshot_timestamp(rec.get("firstSeenAt"))
                    updated = history_mod._agy_snapshot_timestamp(rec.get("updatedAt"))
                    updated = updated or first_seen or st.st_mtime
                    if cur - updated > 7 * 86400:
                        continue
                    rank = (updated, st.st_mtime_ns, entry.name)
                    if cid not in sessions or rank > sessions[cid][0]:
                        sessions[cid] = (rank, rec, first_seen)
                except (OSError, ValueError, TypeError, UnicodeError, RecursionError, OverflowError):
                    continue
    except OSError:
        pass
    finally:
        if fd is not None and not fleet_compat.IS_WINDOWS:
            os.close(fd)

    outcomes = budget_mod.load_main_outcomes()
    prices = budget_mod.load_prices()
    points = {"clean": 100, "drifted": 50, "stalled": 0}
    items = []
    for cid, (rank, rec, first_seen) in sessions.items():
        updated = rank[0]
        started = first_seen or updated
        idle = max(0.0, cur - updated)
        pid = rec.get("agyPid")
        alive = isinstance(pid, int) and not isinstance(pid, bool) and pid > 1 and _pid_alive(pid)
        mid_turn, activity, steps = _inspect_transcript_tail(brain_dir, cid, started_at=started)
        if not alive:
            state = "done"
        elif mid_turn and idle >= 120.0:
            state = "stalled"
        elif mid_turn or idle < 20.0:
            state = "running"
        else:
            state = "idle"

        raw_model = rec.get("modelDisplayName") or rec.get("modelId")
        raw_model = raw_model if isinstance(raw_model, str) else ""
        bare_model, thinking = history_mod._strip_agy_thinking(raw_model)
        provider, model = history_mod._normalize_agy_main_model(bare_model)
        sc = rec.get("sessionCache")
        sc = sc if isinstance(sc, dict) else {}
        usage, has_usage = history_mod._agy_snapshot_usage(sc)
        cw = rec.get("contextWindow")
        cw = cw if isinstance(cw, dict) else {}
        out = 0
        for source_usage in (sc, cw):
            for key in ("outputTokens", "totalOutput", "output", "out", "output_tokens"):
                value = _sane_expiry(source_usage.get(key))
                if value is not None and value >= 0:
                    out = int(value)
                    break
            else:
                continue
            break
        usage["out"] = out
        turns = _sane_expiry(sc.get("turns"))
        speed_obj = rec.get("speed") if isinstance(rec.get("speed"), dict) else {}
        speed = None
        for candidate in (
                speed_obj.get("visibleSpeed"), speed_obj.get("totalSpeed"),
                rec.get("visibleSpeed"), rec.get("totalSpeed")):
            speed = _sane_expiry(candidate)
            if speed is not None and speed > 0:
                break
        else:
            speed = None
        raw_cost = _sane_expiry(rec.get("costUsd"))
        reported = raw_cost if raw_cost is not None and raw_cost > 0 else None
        cost, _ = history_mod._agy_snapshot_cost(
            budget_mod, prices, usage, model, provider, raw_cost, reported,
            has_usage=has_usage, at_ts=updated,
        )
        cwd = rec.get("cwd") or rec.get("currentDir")
        project = os.path.basename(cwd.rstrip("/"))[:48] if isinstance(cwd, str) else ""
        branch = rec.get("branch") or rec.get("gitBranch")
        branch = re.sub(r"[^A-Za-z0-9_./-]", "", branch)[:48] if isinstance(branch, str) else ""
        rating = outcomes.get(cid, {})
        rec_ts = _sane_expiry(rating.get("ts"))
        rated_through = _sane_expiry(rating.get("rated_through_updated_at"))
        stale = bool(rec_ts and rated_through and updated > rated_through + 1.0)
        label = rating.get("label", "unrated")
        outcome = label if label in points and not stale else "unrated"
        step_count = rec.get("steps")
        speed_total = None
        for speed_candidate in (speed_obj.get("totalSpeed"), rec.get("totalSpeed")):
            speed_total_val = _sane_expiry(speed_candidate)
            if speed_total_val is not None and speed_total_val > 0:
                speed_total = round(speed_total_val, 1)
                break
        items.append({
            "id": f"main-{cid[:8]}",
            "conversation_id": cid,
            "kind": "main", "adapter": "agy-main", "backend": "agy-main", "killable": False,
            "source": "hud", "state": state, "pid_alive": alive,
            "started_at": started, "updated_at": updated,
            "elapsed_sec": round(max(0.0, (cur if alive else updated) - started), 1),
            "idle_sec": round(idle, 1),
            "model": raw_model, "model_short": _short_model(model), "thinking": thinking,
            "project": project, "branch": branch,
            "last_activity": activity or ("done" if state == "done" else "idle"),
            "steps": steps,
            "step_count": step_count if isinstance(step_count, int) and not isinstance(step_count, bool) else 0,
            "turns": int(turns) if turns is not None and turns >= 0 else None,
            "usage": usage, "tokens": (usage["in_total"] or 0) + out,
            "warm_cache_hit_pct": history_mod._agy_warm_cache_hit_pct(sc, usage),
            "speed_tok_s": round(speed, 1) if speed is not None and speed >= 0 else None,
            "context_window": _safe_context_window(rec.get("contextWindow")),
            "turn_cache": _safe_cache_snapshot(rec.get("turnCache"), include_turns=False),
            "session_cache": _safe_cache_snapshot(rec.get("sessionCache"), include_turns=True),
            "speed_total_tok_s": speed_total,
            "tool_time_ms": _safe_tool_time(rec.get("toolTime")),
            "account_drift": bool(rec.get("accountDrift")),
            "plan_tier": _safe_plan_tier(rec.get("planTier")),
            "cost_api_eq": cost,
            "outcome": outcome, "rating_label": label,
            "rating_stale": stale, "score_points": points.get(outcome),
        })
    scanner = getattr(history_mod, 'scan_brain_main_session_summaries', None)
    if callable(scanner) and has_brain:
        summaries = scanner(brain_dir, skip_session_ids=skip_ids, cur=cur, budget=budget_mod,
                            prices=prices, max_age_sec=7 * 86400, limit=max(limit * 3, 60))
        by_cid = {item['conversation_id']: item for item in items}
        for cid, transcript in summaries.items():
            if not any((_snapshot_int(transcript.get(key)) or 0) > 0 for key in ('turns', 'step_count')):
                continue
            item = by_cid.get(cid)
            updated = transcript['updated_at']
            if item is not None and updated <= item['updated_at'] + 5.0:
                continue
            started = item['started_at'] if item is not None else transcript['started_at']
            idle = max(0.0, cur - updated)
            mid_turn, activity, steps = _inspect_transcript_tail(brain_dir, cid, started_at=started)
            state = ('stalled' if mid_turn and idle >= 120.0 else
                     'running' if mid_turn or idle < 30.0 else 'idle' if idle < 1800.0 else 'done')
            alive = state in ('running', 'stalled', 'idle')
            had_hud = item is not None
            if item is None:
                item = dict(id=f'main-{cid[:8]}', conversation_id=cid, kind='main', adapter='agy-main',
                            backend='agy-main', killable=False, started_at=started, source='transcript',
                            project='', branch='', model='', model_short='', thinking='',
                            speed_tok_s=None, context_window=None, turn_cache=None, session_cache=None,
                            speed_total_tok_s=None, tool_time_ms=None, account_drift=False, plan_tier='')
                items.append(item)
            else:
                item['source'] = 'hud+transcript'
            merge_fields = dict(updated_at=updated, idle_sec=round(idle, 1), state=state, pid_alive=alive,
                                elapsed_sec=round(max(0.0, (cur if alive else updated) - started), 1),
                                last_activity=activity or ('done' if state == 'done' else 'idle'), steps=steps,
                                step_count=transcript['step_count'])
            t_usage = transcript.get('usage') or {}
            has_planner_usage = (
                (transcript.get('turns') or 0) > 0
                or (_snapshot_int(transcript.get('tokens')) or 0) > 0
                or any((_snapshot_int(t_usage.get(k)) or 0) > 0 for k in ('in_total', 'out', 'tokens')))
            if not had_hud or (not transcript.get('usage_partial') and has_planner_usage):
                merge_fields.update(turns=transcript['turns'], usage=transcript['usage'],
                                    tokens=transcript['tokens'],
                                    warm_cache_hit_pct=transcript['warm_cache_hit_pct'],
                                    cost_api_eq=transcript['cost_api_eq'])
            item.update(**merge_fields)
            for key, value in (('model', transcript.get('raw_model')),
                               ('model_short', _short_model(transcript.get('model') or '')),
                               ('thinking', transcript.get('thinking'))):
                if value:
                    item[key] = value
            rating = outcomes.get(cid, {})
            rated_through = _sane_expiry(rating.get('rated_through_updated_at'))
            stale = bool(_sane_expiry(rating.get('ts')) and rated_through and updated > rated_through + 1.0)
            label = rating.get('label', 'unrated')
            outcome = label if label in points and not stale else 'unrated'
            item.update(outcome=outcome, rating_label=label, rating_stale=stale, score_points=points.get(outcome))
    summary = _main_score_summary(items)
    order = {"stalled": 0, "running": 1, "idle": 2, "done": 3}
    items.sort(key=lambda item: (order[item["state"]], -item["updated_at"]))
    return items[:max(0, limit)], summary


def _read_ledger(budget_mod, limit: int = 30) -> List[Dict[str, Any]]:
    return budget_mod.load_runs(limit=max(1, min(limit, 200)), max_tail_bytes=262144)


class _TraceContextCache:
    """Bounded LRU of trace-derived context; polls cost one lstat until the trace changes."""

    def __init__(self, max_entries: int = 1024) -> None:
        self.max_entries = max_entries
        self._entries: "OrderedDict[Tuple[str, int, int, str], Optional[Dict[str, Any]]]" = OrderedDict()
        self._lock = threading.Lock()

    def get(self, budget_mod, run: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        parts = budget_mod.context_trace_parts(run)
        if not parts:
            return None
        try:
            info = os.lstat(os.path.join(budget_mod._budget_dir(), *parts))
        except (OSError, ValueError):
            return None
        if not stat.S_ISREG(info.st_mode):
            return None
        # Run totals help judge ambiguous traces and can land after the last trace write.
        usage = run.get("usage") if isinstance(run.get("usage"), dict) else {}
        evidence = repr((run.get("adapter"), run.get("turns"), run.get("usage_source"), usage.get("in_total")))
        key = (str(run.get("run_id") or ""), info.st_mtime_ns, info.st_size, evidence)
        with self._lock:
            if key in self._entries:
                self._entries.move_to_end(key)
                return self._entries[key]
        context = budget_mod.read_trace_context(run)  # Parsed outside the lock; duplicate work is harmless.
        with self._lock:
            self._entries[key] = context
            while len(self._entries) > self.max_entries:
                self._entries.popitem(last=False)
        return context


_TRACE_CONTEXT_CACHE = _TraceContextCache()


def _with_run_context(budget_mod, runs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Copies of run rows whose missing context telemetry is backfilled from retained traces."""
    result = []
    for run in runs:
        context = run.get("context")
        if not isinstance(context, dict):
            context = budget_mod.enrich_context(_TRACE_CONTEXT_CACHE.get(budget_mod, run), run)
        result.append(dict(run, context=context, resumed_after_timeout=run.get("resumed_after_timeout") is True))
    return result


def _file_revision(path: Any) -> Tuple[int, int]:
    try:
        info = os.stat(path)
    except (OSError, ValueError, TypeError):
        return (0, 0)
    return (info.st_mtime_ns, info.st_size)


def _data_revision(budget_mod, reg_mod, gate_mod) -> Tuple[Tuple[str, int, int], ...]:
    """Cheap stat-only token that changes whenever any file behind the cached GETs changes.

    Paths are part of the token, so re-pointed config/budget directories never share entries.
    """
    budget_dir = budget_mod._budget_dir()
    prices = os.environ.get('AGY_PRICES_FILE') or os.environ.get('AGY_PRICES_CATALOG')
    paths = (
        budget_mod._ledger_path(),
        os.path.join(budget_dir, 'outcomes.jsonl'),
        os.path.join(budget_dir, 'main_outcomes.jsonl'),
        budget_mod._overrides_path(),
        budget_mod._snapshot_path(),
        os.path.join(budget_dir, 'reservations.json'),
        os.path.join(budget_dir, 'cli-history-cache.json'),
        os.environ.get('AGY_TAXONOMY_PROPOSALS') or os.path.join(budget_dir, 'taxonomy-proposals.json'),
        os.path.expanduser(prices) if prices else budget_mod._config_path('prices.json', 'AGY_PRICES_FILE'),
        reg_mod._config_path('agents.json', 'AGY_AGENTS_REGISTRY', fallback=True),
        reg_mod._config_path('routing.json', 'AGY_ROUTING_CONFIG', fallback=False),
        gate_mod._config_path('english-gate.json', 'AGY_FLEET_CONFIG'),
    )
    return tuple((path, *_file_revision(path)) for path in paths)


def _workers_revision() -> Tuple[int, int]:
    """(count, digest) over worker status files; any write, add or removal changes it."""
    found = []
    try:
        with os.scandir(_workers_dir()) as entries:
            for entry in entries:
                if entry.name.endswith('.json'):
                    try:
                        info = entry.stat()
                    except OSError:
                        continue
                    found.append((entry.name, info.st_mtime_ns, info.st_size))
    except OSError:
        return (0, 0)
    return (len(found), hash(tuple(sorted(found))))


class _CachedBody:
    """Serialized response bytes plus their lazily compressed twin."""

    def __init__(self, raw: bytes) -> None:
        self.raw = raw
        self.stored_at = 0.0
        self.ttl = 0.0
        self._gzipped: Optional[bytes] = None

    def gzipped(self) -> bytes:
        if self._gzipped is None:  # A racing duplicate compression is harmless.
            self._gzipped = _gzip_bytes(self.raw)
        return self._gzipped


class _Flight:
    def __init__(self) -> None:
        self.done = threading.Event()
        self.body: Optional[_CachedBody] = None
        self.error: Optional[BaseException] = None


class _ResponseCache:
    """Bounded TTL cache of response bytes with one computation per concurrently requested key."""

    WAIT_SEC = 60.0

    def __init__(self, max_entries: int = 24) -> None:
        self.max_entries = max_entries
        self._lock = threading.Lock()
        self._generation = 0
        self._entries: "OrderedDict[Any, _CachedBody]" = OrderedDict()
        self._flights: Dict[Any, _Flight] = {}

    def clear(self) -> None:
        """Forget everything, including results still being computed from pre-clear state."""
        with self._lock:
            self._generation += 1
            self._entries.clear()
            self._flights.clear()

    def get(self, key: Any, ttl: float, compute: Callable[[], bytes]) -> _CachedBody:
        with self._lock:
            entry = self._entries.get(key)
            # A wall clock stepped backwards counts as expired rather than extending the TTL.
            if entry is not None and 0 <= time.time() - entry.stored_at < entry.ttl:
                self._entries.move_to_end(key)
                return entry
            flight = self._flights.get(key)
            leader = flight is None
            if leader:
                flight = self._flights[key] = _Flight()
            generation = self._generation
        if not leader:
            if not flight.done.wait(self.WAIT_SEC):
                return _CachedBody(compute())  # Never let one stuck leader wedge its followers.
            if flight.error is not None:
                raise flight.error
            return flight.body
        try:
            body = _CachedBody(compute())
            body.stored_at, body.ttl = time.time(), ttl
            flight.body = body
        except BaseException as exc:
            flight.error = exc if isinstance(exc, Exception) else RuntimeError('response computation aborted')
            raise
        finally:
            with self._lock:
                if self._flights.get(key) is flight:
                    del self._flights[key]
                if flight.body is not None and generation == self._generation:
                    self._store(key, flight.body)
            flight.done.set()
        return body

    def _store(self, key: Any, body: _CachedBody) -> None:
        # Caller holds _lock. Superseded revisions expire here instead of piling up.
        now = time.time()
        for old in [k for k, e in self._entries.items() if not 0 <= now - e.stored_at < e.ttl]:
            del self._entries[old]
        self._entries[key] = body
        self._entries.move_to_end(key)
        while len(self._entries) > self.max_entries:
            self._entries.popitem(last=False)


def _gzip_bytes(raw: bytes) -> bytes:
    return gzip.compress(raw, compresslevel=5, mtime=0)


def _evaluate_budget_payload(
    budget_mod,
    reg_data: Dict[str, Any],
    gate_pool: Any,
    *,
    refresh: bool = False,
    snapshot: Optional[Dict[str, Any]] = None,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    now = time.time() if now is None else now
    if refresh:
        snap = budget_mod.get_snapshot(refresh=True, now=now)
    else:
        snap = snapshot if snapshot is not None else _load_json_safe(budget_mod._snapshot_path(), None)
        if not isinstance(snap, dict) or not isinstance(snap.get("pools"), dict):
            snap = {"version": 1, "collected_at": 0.0, "pools": {}, "errors": {}}
        elif budget_mod.snapshot_needs_refresh(snap, now=now)[1] == "missing":
            snap = dict(snap, collected_at=0.0)
    ovs = budget_mod.load_overrides(now=now)
    ev = _evaluate_all_compat(budget_mod, snap, overrides=ovs, reg_data=reg_data, gate_pool=gate_pool, now=now)
    rows, total_pools, acct_count = budget_mod._display_rows(ev)
    for row in rows:
        info = ev["pools"].get(row.get("pool")) or {}
        src = str(info.get("source") or "")
        row["source"] = src
        row["telemetry_unknown"] = bool(info.get("telemetry_unknown")) or (
            row.get("weekly_rem_pct") is None
            and row.get("window_5h_rem_pct") is None
            and "no quota API" in src
        )
        # Forward authoritative pacing + agent-availability metadata for panel status/burn projection.
        row["enabled_agent_count"] = info.get("enabled_agent_count", row.get("enabled_agent_count"))
        has_enabled = info.get("has_enabled_agents", row.get("has_enabled_agents"))
        row["has_enabled_agents"] = True if has_enabled is None else bool(has_enabled)
        row["five_hour_guard"] = info.get("five_hour_guard") or row.get("five_hour_guard") or "NONE"
        row["five_hour_blend"] = info.get("five_hour_blend", row.get("five_hour_blend"))
        row["weekly_opportunity"] = info.get("weekly_opportunity") or row.get("weekly_opportunity") or row.get("state")
        row["burst_guarded"] = bool(info.get("burst_guarded", row.get("burst_guarded")))
        row["pool_lambda"] = info.get("pool_lambda", row.get("pool_lambda"))
        # AGY clock-start state (awaiting_clock) rides alongside awaiting_first_use for the wake button.
        row["awaiting_first_use"] = bool(row.get("awaiting_first_use", info.get("awaiting_first_use")))
        row["awaiting_clock"] = bool(info.get("awaiting_clock", row.get("awaiting_clock")))
    return {
        "now": ev["now"],
        "collected_at": ev["collected_at"],
        "age_sec": round(ev["age_sec"], 1),
        "stale": ev["stale"] or not bool(ev["pools"]),
        "refreshing": False,
        "hub_conserve": ev["hub_conserve"],
        "total_pools": total_pools,
        "account_count": acct_count,
        "brief": budget_mod.render_budget_brief(ev) if ev["pools"] else "[budget] no snapshot yet",
        "rows": rows,
        "pools": ev["pools"],
        "errors": snap.get("errors") or {},
    }


def _gate_payload(gate_mod, cfg: Dict[str, Any], now: Optional[float] = None) -> Dict[str, Any]:
    cur = time.time() if now is None else now
    focus = None
    rule_fn = getattr(gate_mod, "active_gate_rule", None)
    rule = rule_fn(cfg) if callable(rule_fn) else None
    if isinstance(rule, dict):
        scope = str(rule.get("scope") or "global")
        mode = "exclude" if rule.get("mode") == "exclude" else "only"
        allowed = rule.get("agents")
        raw_exp = rule.get("expires_at")
    else:
        # Fallback when active_gate_rule is unavailable (or returned None): read only_agents
        # directly so exclude-mode global rules still surface even via legacy gate modules.
        oa = cfg.get("only_agents")
        oa = oa if isinstance(oa, dict) else {}
        scope = "global"
        mode = "exclude" if oa.get("mode") == "exclude" else "only"
        allowed = oa.get("agents")
        raw_exp = oa.get("expires_at")
    if isinstance(allowed, list) and allowed:
        exp = gate_mod.sane_expiry(raw_exp)
        # A present-but-malformed expires_at (bool/NaN/inf/overflow) or elapsed expiry never surfaces.
        if (raw_exp is None or exp is not None) and (exp is None or exp > cur):
            focus = {
                "scope": scope,
                "mode": mode,
                "agents": [str(agent) for agent in allowed],
                "expires_at": exp,
                "expires_in_sec": max(0.0, exp - cur) if exp is not None else None,
            }
    # Active (non-expired) per-session focus locks, sorted by conv_id. Malformed entries,
    # empty agent lists, malformed expiries and elapsed expiries are skipped defensively;
    # callers never write back.
    session_locks: List[Dict[str, Any]] = []
    session_only = cfg.get("session_only")
    if isinstance(session_only, dict):
        for cid in sorted(session_only, key=str):
            entry = session_only[cid]
            if not isinstance(entry, dict):
                continue
            agents = entry.get("agents")
            if not isinstance(agents, list) or not agents:
                continue
            raw_exp = entry.get("expires_at")
            exp = gate_mod.sane_expiry(raw_exp)
            if raw_exp is not None and exp is None:
                continue
            if exp is not None and exp <= cur:
                continue
            session_locks.append({
                "conv_id": str(cid),
                "mode": "exclude" if entry.get("mode") == "exclude" else "only",
                "agents": [str(agent) for agent in agents],
                "expires_at": exp,
                "expires_in_sec": max(0.0, exp - cur) if exp is not None else None,
            })
    return {"config": cfg, "active_focus": focus, "session_locks": session_locks}


def build_overview(
    budget_mod, reg_mod, gate_mod, *, refresh_budget: bool = False,
    snapshot: Optional[Dict[str, Any]] = None, now: Optional[float] = None,
    history_mod=None, agy_sessions_dir=None, routing_mod=None,
) -> Dict[str, Any]:
    now = time.time() if now is None else now
    reg_path = reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True)
    reg_data = reg_mod.load_registry(reg_path)
    gate_cfg_path = gate_mod._config_path("english-gate.json", "AGY_FLEET_CONFIG")
    # Read-only GET path: drop expired entries in memory only; persisting cleanup here could
    # overwrite a concurrent clear written by a POST handler holding write_lock.
    gate_cfg = gate_mod.load_config(gate_cfg_path, now=now, persist=False)
    gate_pool = _active_gate_rule(gate_mod, gate_cfg)
    agents = reg_data.get("agents") or {}
    roster_order = reg_data.get("roster_order") or []
    # Servers pass their already-loaded module; direct callers retain compatibility.
    if routing_mod is None:
        try:
            routing_mod = _load_sibling('agent-routing.py', 'fleet_panel_routing')
        except (ImportError, OSError, RuntimeError):
            pass
    available_pools = set()
    for agent in agents.values():
        if not isinstance(agent, dict) or agent.get("enabled") is False:
            continue
        pool = str(agent.get("pool") or "").strip().lower()
        if pool:
            available_pools.add(gate_mod.pool_to_gate_backend(pool))
    gate = _gate_payload(gate_mod, gate_cfg, now=now)
    # Keep currently focused/excluded pools visible so the user can always clear them.
    active_focus = gate.get("active_focus") or {}
    for item in active_focus.get("agents") or []:
        if isinstance(item, str) and item.strip():
            available_pools.add(gate_mod.pool_to_gate_backend(item.strip().lower()))
    if not available_pools:
        available_pools = {"agy", "agy-3p", "claude", "kimi", "muse", "omp", "pi"}
    gate["available_pools"] = sorted(available_pools)
    main_sessions, main_score_summary = (
        _read_main_sessions(budget_mod, history_mod, agy_sessions_dir, now=now)
        if history_mod is not None else ([], _main_score_summary(()))
    )
    brand_info = resolve_panel_brand()
    return {
        "ok": True,
        "app": APP_ID,
        "brand": brand_info["brand"],
        "host": brand_info["host"],
        "host_label": brand_info["host_label"],
        "host_short": brand_info["host_short"],
        "version": APP_VERSION,
        "budget": _evaluate_budget_payload(budget_mod, reg_data, gate_pool, refresh=refresh_budget, snapshot=snapshot, now=now),
        "gate": gate,
        "agents": {
            "registry": reg_data,
            "adapter_capabilities": reg_mod.ADAPTER_CAPABILITIES,
            "baselines": routing_mod.all_agent_baselines(reg_mod, registry=reg_data) if routing_mod else {},
            "baseline_presets": copy.deepcopy(getattr(routing_mod, "BASELINE_PRESETS", {})) if routing_mod else {},
            "tier_priors": {str(k): v for k, v in routing_mod.TIER_PRIORS.items()} if routing_mod else {},
            "builtin_roles": list(routing_mod.ROLES) if routing_mod else [],
            "builtin_specialties": list(routing_mod._defaults().get('specialty_catalog', {})) if routing_mod else [],
            "default_pick_agents": [aid for aid in roster_order if aid in agents and aid not in ("codex", "grok", "omp-sol")][:8],
        },
        "workers": _read_workers(now=now),
        "ledger": budget_mod.load_runs(limit=30, now=now),
        "main_sessions": main_sessions,
        "main_score_summary": main_score_summary,
    }


def _ledger_cost_entries(
    budget_mod, history_mod, row: Dict[str, Any], cutoff: str, now_ts: float,
    aggregate_cost: Optional[float],
) -> List[Tuple[str, float]]:
    """Expand a ledger row into in-window (canonical_pool, cost) entries.

    Mirrors cli-history._ledger_buckets: validated usage_by_day replaces the
    aggregate run cost and prices each day at its own noon timestamp; non-empty
    usage_by_model preserves per-model pool attribution without adding the
    parent aggregate cost a second time.
    """
    canon_pool_fn = getattr(budget_mod, '_canonical_pool_name', None)
    norm_provider_fn = getattr(history_mod, 'normalize_provider', None)

    def _canon(pool: Any, model: Any = "") -> str:
        raw = str(pool or "").strip()
        if not raw and callable(norm_provider_fn):
            try:
                raw = norm_provider_fn("", str(model or ""))
            except Exception:
                raw = ""
        if not raw or raw == "unknown":
            return ""
        if callable(canon_pool_fn):
            try:
                return canon_pool_fn(raw) or raw.lower()
            except Exception:
                pass
        return raw.lower()

    def _finite_cost(value: Any) -> Optional[float]:
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            try:
                num = float(value)
            except (OverflowError, ValueError):
                return None
            if math.isfinite(num) and num > 0:
                return num
        return None

    def _day_ts(day: Any) -> Optional[float]:
        if not isinstance(day, str) or len(day) != 10:
            return None
        try:
            if datetime.date.fromisoformat(day).isoformat() != day:
                return None
            return datetime.datetime.fromisoformat(day + 'T12:00:00').timestamp()
        except (ValueError, TypeError, OverflowError, OSError):
            return None

    prices_box: List[Any] = []

    def _priced(usage: Any, model: Any, pool: Any, at_ts: float) -> Optional[float]:
        price_fn = getattr(budget_mod, 'price_usage', None)
        if not callable(price_fn) or not isinstance(usage, dict) or not model:
            return None
        try:
            if not prices_box:
                prices_box.append(budget_mod.load_prices())
            api, _cash = price_fn(usage, model, pool, prices=prices_box[0], at_ts=at_ts)
            return _finite_cost(api)
        except Exception:
            return None

    def _split_costs(container: Dict[str, Any], fallback_model: Any, fallback_pool: Any,
                     at_ts: float, *, allow_stored_cost: bool) -> List[Tuple[str, float]]:
        raw_ubm = container.get('usage_by_model')
        entries = (list(raw_ubm.values()) if isinstance(raw_ubm, dict)
                   else list(raw_ubm) if isinstance(raw_ubm, (list, tuple)) else [])
        entries = [e for e in entries if isinstance(e, dict)]
        out: List[Tuple[str, float]] = []
        for entry in entries:
            entry_usage = entry.get('usage') if isinstance(entry.get('usage'), dict) else entry
            model = entry.get('model') or entry_usage.get('model') or fallback_model
            pool = entry.get('pool') or entry_usage.get('pool') or fallback_pool
            cost = (_finite_cost(entry.get('cost_api_eq'))
                    or _finite_cost(entry_usage.get('cost_api_eq'))
                    or (_finite_cost(entry.get('cost')) if allow_stored_cost else None))
            if cost is None:
                cost = _priced(entry_usage, model, pool, at_ts)
            key = _canon(pool, model)
            if cost is not None and key:
                out.append((key, cost))
        return out

    raw_daily = row.get('usage_by_day')
    validate_days = getattr(budget_mod, '_validated_usage_by_day', None)
    daily = validate_days(raw_daily) if callable(validate_days) else None
    if daily:
        out = []
        for entry in daily:
            ts = _day_ts(entry.get('date'))
            if ts is None or entry['date'] < cutoff:
                continue
            model = entry.get('model') or row.get('model')
            pool = entry.get('pool') or row.get('pool')
            cost = _priced(entry, model, pool, ts)
            key = _canon(pool, model)
            if cost is not None and key:
                out.append((key, cost))
        return out
    if isinstance(raw_daily, dict) and raw_daily:
        out = []
        saw_valid_day = False
        for day, entry in raw_daily.items():
            ts = _day_ts(day)
            if ts is None:
                continue
            saw_valid_day = True
            if day < cutoff:
                continue
            if isinstance(entry, dict):
                model = entry.get('model') or row.get('model')
                pool = entry.get('pool') or row.get('pool')
                split_costs = _split_costs(entry, model, pool, ts, allow_stored_cost=True)
                if split_costs:
                    out.extend(split_costs)
                    continue
                cost = (_finite_cost(entry.get('cost_api_eq'))
                        or _finite_cost(entry.get('cost'))
                        or _priced(entry.get('usage') if isinstance(entry.get('usage'), dict) else entry,
                                   model, pool, ts))
                key = _canon(pool, model)
            else:
                cost = _finite_cost(entry)
                key = _canon(row.get('pool'), row.get('model'))
            if cost is not None and key:
                out.append((key, cost))
        if out or saw_valid_day:
            return out

    ts_fn = getattr(history_mod, '_agy_snapshot_timestamp', None)
    try:
        at_ts = (ts_fn(row.get('started_at') or row.get('ts')) if callable(ts_fn) else None) or now_ts
    except Exception:
        at_ts = now_ts
    day = row.get('date') if isinstance(row.get('date'), str) else time.strftime('%Y-%m-%d', time.localtime(at_ts))
    if day < cutoff:
        return []
    split_costs = _split_costs(row, row.get('model_resolved') or row.get('model'),
                               row.get('pool'), at_ts, allow_stored_cost=False)
    if split_costs:
        return split_costs
    if aggregate_cost is None:
        return []
    key = _canon(row.get('pool'), row.get('model'))
    return [(key, aggregate_cost)] if key else []


def _combo_slice_values(qs: Dict[str, List[str]], key: str) -> List[str]:
    """Bound and canonicalize repeated/comma-separated model-label filters."""
    raw_values = qs.get(key) or []
    if sum(len(value) for value in raw_values) > 8192:
        raise ValueError(f'Invalid {key}')
    values = {part.strip() for value in raw_values for part in value.split(',') if part.strip()}
    if len(values) > 20 or any(
            len(value) > 200 or (
                not (key == 'combo_orch' and value == '(mixed_orchestrator)')
                and not re.fullmatch(r'[A-Za-z0-9*][A-Za-z0-9_.:/+@() *-]*', value)
            )
            for value in values):
        raise ValueError(f'Invalid {key}')
    return sorted(values)


class FleetHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self, server_address, RequestHandlerClass, *, auto_refresh: bool = True,
        refresh_fn: Optional[Callable[[float], Dict[str, Any]]] = None,
        auto_refresh_backoff: Tuple[float, ...] = (30.0, 60.0, 180.0, 300.0),
        bind_and_activate: bool = True, lan: bool = False,
        interfaces_fn: Optional[Callable[[], List[Tuple[str, str]]]] = None,
        history_roots: Optional[Dict[str, str]] = None,
        agy_sessions_dir: Optional[str] = None,
        discover_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        fx_fetch_fn: Optional[Callable[[], Dict[str, Any]]] = _fetch_live_usd_cny,
        auto_refresh_poll_sec: float = 30.0,
        bench_run_fn: Optional[Callable[..., Dict[str, Any]]] = None,
        bench_hint_fn: Optional[Callable[..., Dict[str, Any]]] = None,
        bench_fetch_fn: Optional[Callable[..., Dict[str, Any]]] = None,
        bench_ref_fn: Optional[Callable[..., Dict[str, Any]]] = None,
        frontier_run_fn: Optional[Callable[..., Dict[str, Any]]] = None,
    ):
        self.lan = bool(lan)
        self.interfaces_fn = interfaces_fn
        self.lan_lock = threading.Lock()
        settings = read_lan_settings()
        self.lan_networks = settings["networks"]
        self.devices = settings["devices"]
        self.pairing: Optional[Dict[str, Any]] = None
        self.pairing_gen = 0
        if not auto_refresh_backoff or any(delay < 0 for delay in auto_refresh_backoff):
            raise ValueError("auto_refresh_backoff must contain nonnegative delays")
        try:
            poll_sec = float(auto_refresh_poll_sec)
        except (TypeError, ValueError):
            raise ValueError("auto_refresh_poll_sec must be a number") from None
        if not math.isfinite(poll_sec) or poll_sec < 0:
            raise ValueError("auto_refresh_poll_sec must be a nonnegative finite number")
        # Upper bound of the autonomous scheduler's sleep; 0 disables the scheduler thread
        # (demand-driven refresh from /api/overview only).
        self.auto_refresh_poll_sec = poll_sec
        self.budget_mod = _load_sibling("agent-budget.py", "fleet_panel_budget")
        self.reg_mod = _load_sibling("agent-registry.py", "fleet_panel_registry")
        self.gate_mod = _load_sibling("fleet-gate.py", "fleet_panel_gate")
        self.routing_mod = _load_sibling('agent-routing.py', 'fleet_panel_routing')
        self.history_mod = _load_sibling("cli-history.py", "fleet_panel_history")
        self.discover_mod = _load_sibling("agent-discover.py", "fleet_panel_discover")
        self.bench_mod = _load_sibling('agent-benchmark.py', 'fleet_panel_benchmark')
        self.feeds_mod = _load_sibling('fleet_bench_feeds.py', 'fleet_panel_bench_feeds')
        self.bench_run_fn = bench_run_fn if bench_run_fn is not None else self.bench_mod.run_benchmark
        self.bench_hint_fn = bench_hint_fn if bench_hint_fn is not None else self.bench_mod.record_external_hint
        self.bench_fetch_fn = bench_fetch_fn if bench_fetch_fn is not None else self.feeds_mod.refresh_source
        self.bench_ref_fn = (bench_ref_fn if bench_ref_fn is not None else
                             getattr(self.bench_mod, 'record_external_ref', None))
        self.bench_lock = threading.Lock()
        self._bench_jobs: Dict[str, Dict[str, Any]] = {}
        self._bench_threads: List[threading.Thread] = []
        # Opt-in frontier-v1 calibration: separate storage, zero routing weight.
        self.frontier_mod = _load_sibling('fleet_frontier.py', 'fleet_panel_frontier')
        self.frontier_run_fn = (frontier_run_fn if frontier_run_fn is not None
                                else self.frontier_mod.run_frontier)
        self.frontier_lock = threading.Lock()
        self._frontier_jobs: Dict[str, Dict[str, Any]] = {}
        self._frontier_threads: List[threading.Thread] = []
        self.discover_fn = discover_fn
        self.discover_lock = threading.Lock()
        self.discover_probe_lock = threading.Lock()
        self._discover_raw: Optional[Dict[str, Any]] = None
        self._discover_scanned_at: Optional[float] = None
        self.fx_fetch_fn = fx_fetch_fn
        self.fx_lock = threading.Lock()
        self._fx_cache: Optional[Dict[str, Any]] = None
        self._fx_in_flight = False
        self._fx_next_retry_mono = 0.0
        self._fx_thread: Optional[threading.Thread] = None
        self.history_roots = history_roots
        # Preserve the default sentinel so scan_history honors AGY_BRAIN_DIR.
        # Injected CLI roots still disable implicit host AGY discovery.
        self.agy_sessions_dir = (self.history_mod._DEFAULT_AGY_SESSIONS
                                 if agy_sessions_dir is None and history_roots is None else agy_sessions_dir)
        self.heatmap_lock = threading.Lock()
        self._heatmap_buckets = None
        self._fleet_heatmap_buckets = None
        self._heatmap_expires = 0.0
        self._heatmap_day = None
        self._heatmap_responses = {}
        self._heatmap_rev = 0  # Bumped per completed scan; part of the routing cache key.
        self._heatmap_refresh_lock = threading.Lock()
        self._heatmap_refresh_in_flight = False
        self._heatmap_retry_mono = 0.0
        self._heatmap_thread: Optional[threading.Thread] = None
        self.response_cache = _ResponseCache()
        self.write_lock = threading.Lock()
        self.refresh_lock = threading.Lock()
        self.refresh_state_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.auto_refresh = auto_refresh
        # An injected collector persists its snapshot just like get_snapshot does.
        # Default collector accepts force: scheduled refreshes pass force=False so the
        # collectors honor the 6h allowance_unavailable backoff; manual refresh forces.
        self.refresh_fn = refresh_fn if refresh_fn is not None else (
            lambda now, force=True: self.budget_mod.get_snapshot(refresh=bool(force), now=now)
        )
        self.auto_refresh_backoff = auto_refresh_backoff
        self.refresh_in_flight = False
        self.next_auto_refresh_at = 0.0
        self.auto_refresh_failures = 0
        self.last_auto_refresh_error: Optional[str] = None
        self._refresh_jobs = 0
        self._auto_refresh_thread: Optional[threading.Thread] = None
        # A partially successful refresh can leave one pool still pending; throttle re-collection
        # of that pool without poisoning the healthy ones with failure backoff.
        self._partial_retry_mono = 0.0
        self._partial_failures = 0
        self._scheduler_thread: Optional[threading.Thread] = None
        self.scheduler_ticks = 0
        self._feeds_lock = threading.Lock()
        self._feeds_in_flight = False
        self._feeds_thread: Optional[threading.Thread] = None
        self._feeds_last_check_mono = 0.0
        self._feeds_retry_after: Dict[str, float] = {}
        super().__init__(server_address, RequestHandlerClass, bind_and_activate=bind_and_activate)
        # Start only after a successful bind so a failed port probe never leaks a thread.
        if self.auto_refresh and self.auto_refresh_poll_sec > 0:
            self._scheduler_thread = threading.Thread(
                target=self._budget_scheduler_loop, name="fleet-budget-scheduler", daemon=True)
            self._scheduler_thread.start()

    def benchmark_jobs_snapshot(self, agent_id=None) -> Dict[str, Dict[str, Any]]:
        with self.bench_lock:
            jobs = self._bench_jobs if agent_id is None else {
                aid: job for aid, job in self._bench_jobs.items() if aid == agent_id}
            return copy.deepcopy(jobs)

    def benchmarks_payload(self, agent_id=None) -> Dict[str, Any]:
        # Listing and polling never launch probes or create benchmark storage.
        summary = self.bench_mod.list_pack_summary()
        return dict(ok=True, pack_version=summary['pack_version'],
                    living_benchmarks=summary['living_benchmarks'], probes=summary['probes'],
                    status=self.bench_mod.collect_status(agent=agent_id),
                    jobs=self.benchmark_jobs_snapshot(agent_id), feeds=self.feeds_mod.feeds_summary(),
                    new_model_matches=self.feeds_mod.load_new_model_matches())

    def match_unrated_feeds(self, sources=None) -> Dict[str, Any]:
        """Best-effort unrated-only auto-match against cached leaderboards; never raises."""
        try:
            registry = self.reg_mod.load_registry(
                self.reg_mod._config_path('agents.json', 'AGY_AGENTS_REGISTRY', fallback=True))
            local_agents = registry.get('agents') if isinstance(registry, dict) else None
            runs = self.budget_mod.load_runs(limit=None, days=None)
            outcomes = self.budget_mod.load_outcomes()
            fm = getattr(self.routing_mod, 'fleet_metrics', None)
            if fm is None or not hasattr(fm, 'local_rated_counts'):
                fm = _load_sibling('fleet_metrics.py', 'fleet_panel_metrics')
            rated_counts = fm.local_rated_counts(runs, outcomes)
            return self.feeds_mod.match_unrated_agents(
                local_agents if isinstance(local_agents, dict) else {}, rated_counts,
                sources=sources, bench_status=self.bench_mod.collect_status().get('agents'),
                baselines=self.routing_mod.all_agent_baselines(self.reg_mod, registry=registry),
                persist=True)
        except Exception:
            return {}

    def benchmark_position_payload(self, source, agent_id=None, model=None, row_key=None) -> Dict[str, Any]:
        """Cache-only leaderboard position; raises LookupError for an unregistered agent without a model."""
        snapshot = self.feeds_mod.load_current_snapshot(source)
        if snapshot is None:
            return dict(ok=True, available=False, source=source, snapshot=None, edition_changed=False,
                        prev_edition=None, candidates=[], selected_row_key=None, position=None)
        registry = self.reg_mod.load_registry(
            self.reg_mod._config_path('agents.json', 'AGY_AGENTS_REGISTRY', fallback=True))
        agents = registry.get('agents') or {}
        query = model
        if not query and agent_id is not None:
            if agent_id not in agents:
                raise LookupError('Agent not found')
            query = agents[agent_id].get('model')
        rows = snapshot['rows']
        candidates = self.feeds_mod.match_candidates(query or '', rows)
        row = next((r for r in rows if r['row_key'] == row_key), None) if row_key else None
        if row is None:
            # Fuzzy suggestions always need an explicit row_key from the user.
            certain = [c for c in candidates if c['match_kind'] in ('exact', 'alias')]
            if len(certain) == 1:
                row = next(r for r in rows if r['row_key'] == certain[0]['row_key'])
        position = None
        if row is not None:
            position = self.feeds_mod.compute_relative_position(
                row, snapshot, agents, bench_status=self.bench_mod.collect_status().get('agents'),
                baselines=self.routing_mod.all_agent_baselines(self.reg_mod, registry=registry),
                target_agent_id=agent_id)
        manifest, prev = snapshot['manifest'], snapshot['prev_manifest'] or {}
        return dict(ok=True, available=True, source=source, snapshot=manifest,
                    edition_changed=bool(prev) and prev.get('edition') != manifest.get('edition'),
                    prev_edition=prev.get('edition'), candidates=candidates,
                    selected_row_key=row['row_key'] if row else None, position=position)

    def start_benchmark_job(self, agent_id, tiers, thinking=None, timeout=None,
                            thinkings=None) -> Tuple[int, Dict[str, Any]]:
        """Run one arm, or a sweep of `thinkings` arms in order, in a single background worker."""
        tiers = list(tiers)
        arms = list(thinkings) if thinkings else [thinking]
        if len(arms) > 1 and timeout is None:
            timeout = 180.0  # One limit for every arm keeps the thinking levels comparable.

        def safe_error(exc):
            first_line = str(exc).splitlines()[:1]
            return ''.join(ch for ch in (first_line[0] if first_line else type(exc).__name__)
                           if ch.isprintable())[:240] or type(exc).__name__

        def cancelled_result():
            return self.bench_mod._non_measurement(
                agent_id, self.bench_mod.list_pack_summary()['pack_version'], 'cancelled',
                'benchmark cancelled during shutdown')

        def run_arm(arm):
            kwargs = dict(tiers=list(tiers), thinking=arm, timeout=timeout, dry_run=False)
            # Real runners support cancellation; keep older five-argument test injections compatible.
            try:
                params = inspect.signature(self.bench_run_fn).parameters
            except (TypeError, ValueError):
                params = {}
            if 'cancel_event' in params:
                kwargs['cancel_event'] = self.stop_event
            return self.bench_run_fn(agent_id, **kwargs)

        def run_job():
            job_error = None
            try:
                for arm in arms:
                    result = error = None
                    # Startup and shutdown snapshots share this lock; no probe runs under it.
                    with self.bench_lock:
                        stopping = self.stop_event.is_set()
                        if not stopping:
                            job['thinking_current'] = arm
                    try:
                        result = cancelled_result() if stopping else run_arm(arm)
                        if not isinstance(result, dict):
                            result, error = None, 'Invalid benchmark result'
                    except Exception as exc:
                        error = safe_error(exc)
                    cancelled = stopping or (result or {}).get('reason') == 'cancelled'
                    if error is not None and job_error is None:
                        job_error = error if len(arms) == 1 else f'{arm}: {error}'
                    with self.bench_lock:
                        job['last_result'] = copy.deepcopy(result)
                        if not cancelled:
                            job['arm_results'].append(dict(
                                {'thinking': arm, 'error': error}, **copy.deepcopy(result or {})))
                            job['completed_runs'] += 1
                        # Publish measured arms only after dependent responses are invalidated.
                        if result is not None and result.get('ev') == 'micro_bench':
                            self.clear_response_cache()
                    if cancelled:
                        break
            except Exception as exc:
                job_error = job_error or safe_error(exc)
            finally:
                with self.bench_lock:
                    job.update(running=False, finished_at=time.time(), thinking_current=None, error=job_error)

        with self.bench_lock:
            self._bench_threads = [t for t in self._bench_threads if t.is_alive()]
            if self.stop_event.is_set():
                return 503, {'ok': False, 'error': 'Server is shutting down'}
            if self._bench_jobs.get(agent_id, {}).get('running'):
                return 409, {'ok': False, 'error': 'A benchmark is already running for this agent'}
            if sum(bool(j.get('running')) for j in self._bench_jobs.values()) >= 2:
                return 429, {'ok': False, 'error': 'At most two benchmarks may run concurrently'}
            job = dict(running=True, started_at=time.time(), finished_at=None,
                       tiers=list(tiers), thinking=arms[0] if len(arms) == 1 else None,
                       thinkings=[arm for arm in arms if arm is not None], thinking_current=None,
                       completed_runs=0, total_runs=len(arms), arm_results=[], last_result=None, error=None)
            self._bench_jobs[agent_id] = job
            accepted = copy.deepcopy(job)
            worker = threading.Thread(target=run_job, name=f'fleet-benchmark-{agent_id}', daemon=True)
            self._bench_threads.append(worker)
            try:
                # Register and start atomically so shutdown never misses or joins an unstarted worker.
                worker.start()
            except Exception as exc:
                self._bench_threads.remove(worker)
                job.update(running=False, finished_at=time.time(), error=safe_error(exc))
                return 500, {'ok': False, 'error': 'Could not start benchmark worker'}
        return 202, dict(ok=True, accepted=True, agent_id=agent_id, job=accepted)

    def frontier_jobs_snapshot(self, agent_id=None) -> Dict[str, Dict[str, Any]]:
        with self.frontier_lock:
            jobs = self._frontier_jobs if agent_id is None else {
                aid: job for aid, job in self._frontier_jobs.items() if aid == agent_id}
            return copy.deepcopy(jobs)

    def frontier_payload(self, agent_id=None) -> Dict[str, Any]:
        # Read-only: never launches probes or touches benchmarks.jsonl.
        fm = self.frontier_mod
        listing = fm.list_probes()
        return dict(ok=True, pack_version=listing['pack_version'], routing_weight=0.0,
                    probes=listing['probes'], status=fm.collect_frontier_status(agent=agent_id),
                    jobs=self.frontier_jobs_snapshot(agent_id))

    def start_frontier_job(self, agent_id, probe_ids, thinking=None, timeout=None,
                           thinkings=None) -> Tuple[int, Dict[str, Any]]:
        """Run (arms x probe_ids) sequentially in one background worker; results go to frontier storage only."""
        probe_ids = list(probe_ids)
        arms = list(thinkings) if thinkings else [thinking]
        if len(arms) > 1 and timeout is None:
            timeout = self.frontier_mod.DEFAULT_TIMEOUT_S  # One limit keeps the arms comparable.

        def safe_error(exc):
            first_line = str(exc).splitlines()[:1]
            return ''.join(ch for ch in (first_line[0] if first_line else type(exc).__name__)
                           if ch.isprintable())[:240] or type(exc).__name__

        def cancelled_result():
            return self.frontier_mod._non_measurement(
                agent_id, self.frontier_mod.FRONTIER_PACK_VERSION, 'cancelled',
                'frontier run cancelled during shutdown')

        def run_one(arm, probe_id):
            kwargs = dict(probe_id=probe_id, thinking=arm, timeout=timeout, dry_run=False)
            try:
                params = inspect.signature(self.frontier_run_fn).parameters
            except (TypeError, ValueError):
                params = {}
            if 'cancel_event' in params:
                kwargs['cancel_event'] = self.stop_event
            return self.frontier_run_fn(agent_id, **kwargs)

        def run_job():
            job_error = None
            try:
                for arm in arms:
                    for probe_id in probe_ids:
                        result = error = None
                        with self.frontier_lock:
                            stopping = self.stop_event.is_set()
                            if not stopping:
                                job['thinking_current'] = arm
                                job['probe_current'] = probe_id
                        try:
                            result = cancelled_result() if stopping else run_one(arm, probe_id)
                            if not isinstance(result, dict):
                                result, error = None, 'Invalid frontier result'
                        except Exception as exc:
                            error = safe_error(exc)
                        cancelled = stopping or (result or {}).get('reason') == 'cancelled'
                        if error is not None and job_error is None:
                            job_error = error if len(arms) == 1 else f'{arm}: {error}'
                        with self.frontier_lock:
                            job['last_result'] = copy.deepcopy(result)
                            if not cancelled:
                                job['arm_results'].append(dict(
                                    {'thinking': arm, 'probe_id': probe_id, 'error': error},
                                    **copy.deepcopy(result or {})))
                                job['completed_runs'] += 1
                        if cancelled:
                            return
            except Exception as exc:
                job_error = job_error or safe_error(exc)
            finally:
                with self.frontier_lock:
                    job.update(running=False, finished_at=time.time(), thinking_current=None,
                               probe_current=None, error=job_error)

        with self.frontier_lock:
            self._frontier_threads = [t for t in self._frontier_threads if t.is_alive()]
            if self.stop_event.is_set():
                return 503, {'ok': False, 'error': 'Server is shutting down'}
            if self._frontier_jobs.get(agent_id, {}).get('running'):
                return 409, {'ok': False, 'error': 'A frontier run is already running for this agent'}
            if sum(bool(j.get('running')) for j in self._frontier_jobs.values()) >= 2:
                return 429, {'ok': False, 'error': 'At most two frontier runs may run concurrently'}
            job = dict(running=True, started_at=time.time(), finished_at=None,
                       probe_ids=list(probe_ids), thinking=arms[0] if len(arms) == 1 else None,
                       thinkings=[arm for arm in arms if arm is not None], thinking_current=None,
                       probe_current=None, completed_runs=0, total_runs=len(arms) * len(probe_ids),
                       arm_results=[], last_result=None, error=None)
            self._frontier_jobs[agent_id] = job
            accepted = copy.deepcopy(job)
            worker = threading.Thread(target=run_job, name=f'fleet-frontier-{agent_id}', daemon=True)
            self._frontier_threads.append(worker)
            try:
                worker.start()
            except Exception as exc:
                self._frontier_threads.remove(worker)
                job.update(running=False, finished_at=time.time(), error=safe_error(exc))
                return 500, {'ok': False, 'error': 'Could not start frontier worker'}
        return 202, dict(ok=True, accepted=True, agent_id=agent_id, job=accepted)

    def main_insights_payload(self, *, days, tier, provenance, combo_tier='all',
                              slice_orch=None, slice_exec=None, slice_exec_mode='any', slice_rev=None):
        # Insights has no response cache: each request replays its own full filter.
        # In particular, never reuse a heatmap/history response for a user slice.
        if not (slice_orch or slice_exec or slice_rev or slice_exec_mode != 'any'):
            aggregator = getattr(self.budget_mod, 'aggregate_main_and_compositions', None)
            kwargs = {'combo_tier': combo_tier} if combo_tier != 'all' else {}
            return aggregator(days=days, tier=tier, provenance=provenance, **kwargs) if callable(aggregator) else None

        # The legacy budget wrapper has no slice kwargs. Bridge to the optional
        # builder here, preserving the wrapper's preloaded inputs and watermark.
        orchestration = _load_sibling('fleet_orchestration.py', 'fleet_panel_orchestration')
        builder = getattr(orchestration, 'build_main_insights_payload', None)
        if not callable(builder):
            return None
        runs = self.budget_mod.load_runs(limit=None)
        scan = getattr(self.history_mod, 'scan_agy_main_conversations', None)
        conversations = scan(budget_mod=self.budget_mod, now=None, preloaded_runs=runs) if callable(scan) else {}
        outcomes = self.budget_mod.load_main_outcomes()
        events = self.budget_mod.load_workflow_events()
        return builder(
            main_conversations=conversations, worker_runs=runs, main_outcomes=outcomes,
            workflow_events=events, days=days, tier=tier, provenance=provenance,
            complexity_tier=combo_tier, now=time.time(), slice_orch=slice_orch,
            slice_exec=slice_exec, slice_exec_mode=slice_exec_mode, slice_rev=slice_rev)

    def _ensure_heatmap_buckets(self, now):
        day = time.strftime('%Y-%m-%d', time.localtime(now))
        if (self._heatmap_buckets is None or self._fleet_heatmap_buckets is None
                or time.monotonic() >= self._heatmap_expires or day != self._heatmap_day):
            all_buckets = self.history_mod.scan_history(
                self.budget_mod, roots=self.history_roots, now=now, agy_scope='all', history_scope='all',
                agy_sessions_dir=self.agy_sessions_dir)
            fleet_buckets = self.history_mod.scan_fleet_history(self.budget_mod, now=now, agy_scope='delegated')
            self._heatmap_buckets = all_buckets
            self._fleet_heatmap_buckets = fleet_buckets
            self._heatmap_responses.clear()
            self._heatmap_day = day
            self._heatmap_expires = time.monotonic() + 30.0
            self._heatmap_rev += 1  # Last, so a reader of the new revision also sees the new buckets.
        return self._heatmap_buckets

    def maybe_refresh_heatmap_async(self, now: Optional[float] = None) -> bool:
        """Start one background history scan if the buckets are missing or expired; never blocks.

        Routing prices observed spend from these buckets, so its polls must keep them fresh
        even while no client requests /api/heatmap. Returns True only when a scan was started.
        """
        if not self.auto_refresh:
            return False
        cur = time.time() if now is None else now
        day = time.strftime('%Y-%m-%d', time.localtime(cur))
        mono = time.monotonic()
        if self._heatmap_buckets is None:
            if self.history_roots is not None and not self.history_roots:
                return False  # Explicitly empty roots: there is no history to warm up.
        elif mono < self._heatmap_expires and day == self._heatmap_day:
            return False
        with self._heatmap_refresh_lock:
            if self.stop_event.is_set() or self._heatmap_refresh_in_flight or mono < self._heatmap_retry_mono:
                return False
            self._heatmap_refresh_in_flight = True
            worker = threading.Thread(target=self._bg_refresh_heatmap, name="fleet-heatmap-refresh", daemon=True)
            self._heatmap_thread = worker
            try:
                worker.start()
            except Exception:
                self._heatmap_refresh_in_flight = False
                self._heatmap_thread = None
                return False
        return True

    def _bg_refresh_heatmap(self) -> None:
        try:
            with self.heatmap_lock:
                if not self.stop_event.is_set():
                    self._ensure_heatmap_buckets(time.time())
        except Exception:
            # Keep serving the last buckets; without a delay every poll would rescan.
            with self._heatmap_refresh_lock:
                self._heatmap_retry_mono = time.monotonic() + 30.0
        finally:
            with self._heatmap_refresh_lock:
                self._heatmap_refresh_in_flight = False

    def heatmap_json(self, *, weeks=16, metric='tokens', provider='', model='', source='',
                     include_agy=False, agy_scope=None, history_scope='all') -> bytes:
        """One locked cache refresh per 30s across scopes/filters; warm replies are bytes."""
        history = self.history_mod
        if metric not in history.METRICS:
            raise ValueError('Invalid metric')
        weeks = history.clamp_weeks(weeks)
        hscope = history.normalize_history_scope(history_scope)
        scope = history.normalize_agy_scope(agy_scope, include_agy)
        if hscope == 'fleet' and scope == 'all':
            scope = 'delegated'
        key = ('heatmap', weeks, metric, provider, model, source, hscope, scope)
        with self.heatmap_lock:
            now = time.time()
            self._ensure_heatmap_buckets(now)
            buckets = self._fleet_heatmap_buckets if hscope == 'fleet' else self._heatmap_buckets
            if key not in self._heatmap_responses:
                payload = history.build_heatmap(weeks=weeks, metric=metric, provider=provider,
                                                model=model, source=source, now=now,
                                                buckets=buckets, agy_scope=scope, history_scope=hscope)
                raw = json.dumps(payload, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode('utf-8')
                # Bound arbitrary filter combinations from paired clients.
                if len(self._heatmap_responses) >= 128:
                    self._heatmap_responses.clear()
                self._heatmap_responses[key] = raw
            return self._heatmap_responses[key]

    def matrix_json(self, *, days=112, metric='tokens', provider='', max_rows=12,
                    include_agy=False, agy_scope=None, history_scope='all') -> bytes:
        """Model x CLI Source cross-tab sharing the 30s locked scan cache."""
        history = self.history_mod
        if metric not in history.METRICS:
            raise ValueError('Invalid metric')
        days = history.clamp_days(days)
        try:
            max_rows = max(1, min(40, int(max_rows)))
        except (ValueError, TypeError, OverflowError):
            max_rows = 12
        hscope = history.normalize_history_scope(history_scope)
        scope = history.normalize_agy_scope(agy_scope, include_agy)
        if hscope == 'fleet' and scope == 'all':
            scope = 'delegated'
        key = ('matrix', days, metric, provider, max_rows, hscope, scope)
        with self.heatmap_lock:
            now = time.time()
            self._ensure_heatmap_buckets(now)
            buckets = self._fleet_heatmap_buckets if hscope == 'fleet' else self._heatmap_buckets
            if key not in self._heatmap_responses:
                payload = history.build_matrix(days=days, metric=metric, provider=provider,
                                               max_rows=max_rows, now=now, buckets=buckets,
                                               agy_scope=scope, history_scope=hscope)
                raw = json.dumps(payload, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode('utf-8')
                if len(self._heatmap_responses) >= 128:
                    self._heatmap_responses.clear()
                self._heatmap_responses[key] = raw
            return self._heatmap_responses[key]

    def observed_30d_api_eq(self, now: Optional[float] = None) -> Dict[str, float]:
        """Fast 30-day API-eq spend per pool without triggering a heatmap scan."""
        now_ts = time.time() if now is None else now
        cutoff = time.strftime('%Y-%m-%d', time.localtime(now_ts - 29 * 86400))
        by_key: Dict[str, float] = {}

        def _attr_key(provider: str, source: str) -> str:
            if provider == 'gpt':
                if source == 'pi':
                    return 'gpt-pi'
                if source == 'omp':
                    return 'gpt-omp'
                if source == 'codex':
                    return 'codex'
            return provider

        try:
            # Scans replace this list and never mutate it, so no lock is needed; taking it would
            # drop to the coarser disk cache for as long as a background scan runs.
            cached = self._heatmap_buckets
            buckets = list(cached) if cached is not None else None
            warm = buckets is not None
            if buckets is None:
                buckets = []
            try:
                loaded = self.budget_mod.load_runs(limit=None, now=now_ts)
                rows = loaded if isinstance(loaded, list) else []
            except Exception:
                rows = []
            candidates = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                if row.get('telemetry_only') is True:
                    continue
                adapter = str(row.get('adapter') or '').strip()
                if adapter in ('agy-native', 'agy-main') or row.get('exit_class') == 'running':
                    continue
                pool = row.get('pool')
                if not isinstance(pool, str) or not pool.strip():
                    continue
                cost = row.get('cost_api_eq')
                aggregate = (float(cost) if isinstance(cost, (int, float)) and not isinstance(cost, bool)
                             and math.isfinite(cost) and cost > 0 else None)
                entries = _ledger_cost_entries(self.budget_mod, self.history_mod, row, cutoff, now_ts, aggregate)
                if not entries:
                    continue
                candidates.append((row, adapter, entries))
            ext_sessions: Dict[str, set] = {}
            if not warm or candidates:
                try:
                    # Read the on-disk history cache read-only so /api/routing stays fast
                    # and never perturbs the heatmap scan TTL/cache state.
                    cache_path = os.path.join(self.budget_mod._budget_dir(), 'cli-history-cache.json')
                    cached_files = self.history_mod._read_cache(cache_path)
                except Exception:
                    cached_files = {}
                if not isinstance(cached_files, dict):
                    cached_files = {}
                if not warm:
                    buckets.extend(b for entry in cached_files.values() if isinstance(entry, dict)
                                   for b in (entry.get('buckets') or []) if isinstance(b, dict))
                native_ids_fn = getattr(self.history_mod, '_native_session_ids', None)
                for entry in cached_files.values():
                    if not isinstance(entry, dict):
                        continue
                    entry_buckets = [b for b in (entry.get('buckets') or []) if isinstance(b, dict)]
                    if not any(isinstance(b.get('tokens'), (int, float)) and not isinstance(b.get('tokens'), bool)
                               and b['tokens'] > 0 for b in entry_buckets):
                        continue
                    sid = entry.get('session_id')
                    if not isinstance(sid, str) or not sid:
                        continue
                    sources = {b['source'] for b in entry_buckets
                               if isinstance(b.get('source'), str) and b['source']}
                    if not sources and isinstance(entry.get('source'), str) and entry['source']:
                        sources = {entry['source']}
                    for src in sources:
                        ids = native_ids_fn(src, sid) if callable(native_ids_fn) else {sid}
                        ext_sessions.setdefault(src, set()).update(ids)
            ledger_adds: Dict[str, float] = {}
            has_agy_ledger = False
            recover_sid_fn = getattr(self.history_mod, '_stream_session_id', None)
            for row, adapter, entries in candidates:
                has_claude = adapter == 'claude' or any(key == 'claude' for key, _ in entries)
                sid = row.get('session_id')
                sid = sid.strip() if isinstance(sid, str) else ''
                if not sid and has_claude and row.get('run_id') and callable(recover_sid_fn):
                    try:
                        recovered = recover_sid_fn(self.budget_mod, row['run_id'])
                    except Exception:
                        recovered = ''
                    if isinstance(recovered, str):
                        sid = recovered.strip()
                dedup_sources = {adapter} if adapter else set()
                if has_claude:
                    dedup_sources.add('claude')
                if sid and any(sid in ext_sessions.get(src, ()) for src in dedup_sources):
                    continue
                for pool_key, entry_cost in entries:
                    if pool_key in ('agy', 'agy-3p') or adapter in ('agy', 'agy-3p'):
                        has_agy_ledger = True
                    ledger_adds[pool_key] = ledger_adds.get(pool_key, 0.0) + entry_cost
            for b in buckets:
                if b.get('telemetry_only') is True:
                    continue  # Telemetry-only records never count as routing economics.
                src = b.get('source') or ''
                if src in ('agy-main', 'agy-native'):
                    continue  # Coarse/native AGY spend must not skew pricing efficiency or routing economics.
                if warm and rows:
                    # Warm scan_history buckets already merged ledger spend under coarse
                    # 'fleet'/'agy' sources; prefer exact per-pool load_runs() attribution.
                    if src == 'fleet':
                        continue
                    if src in ('agy', 'agy-3p') and has_agy_ledger:
                        continue
                cost = b.get('cost')
                if (b.get('date', '') >= cutoff and isinstance(cost, (int, float))
                        and not isinstance(cost, bool) and math.isfinite(cost) and cost > 0):
                    prov = b.get('provider') or ''
                    if prov:
                        key = _attr_key(prov, src)
                        by_key[key] = by_key.get(key, 0.0) + float(cost)
            for pool_key, cost in ledger_adds.items():
                by_key[pool_key] = by_key.get(pool_key, 0.0) + cost
        except Exception:
            return {}
        return {k: round(v, 2) for k, v in by_key.items() if v > 0}

    def observed_30d_main_api_eq(self, now: Optional[float] = None) -> Dict[str, float]:
        """Read-only 30-day main-session API-eq spend for display, never routing caps."""
        now_ts = time.time() if now is None else now
        cutoff = time.strftime('%Y-%m-%d', time.localtime(now_ts - 29 * 86400))
        by_provider: Dict[str, float] = {}
        try:
            # Scans replace this list and never mutate it, so no lock is needed; taking it would
            # drop to the coarser disk cache for as long as a background scan runs.
            cached = self._heatmap_buckets
            buckets = list(cached) if cached is not None else None
            if buckets is None:
                cache_path = os.path.join(self.budget_mod._budget_dir(), 'cli-history-cache.json')
                cached_files = self.history_mod._read_cache(cache_path)
                buckets = [b for entry in cached_files.values() if isinstance(entry, dict)
                           for b in (entry.get('buckets') or []) if isinstance(b, dict)]
            for b in buckets:
                if b.get('telemetry_only') is True or b.get('source') != 'agy-main':
                    continue
                if b.get('date', '') >= cutoff and isinstance(b.get('cost'), (int, float)) and b['cost'] > 0:
                    prov = b.get('provider') or ''
                    if prov:
                        by_provider[prov] = by_provider.get(prov, 0.0) + float(b['cost'])
        except Exception:
            return {}
        return {k: round(v, 2) for k, v in by_provider.items() if v > 0}

    def allowed_lan_addresses(self, local_ip: Optional[str] = None) -> List[str]:
        interfaces = self.interfaces_fn() if self.interfaces_fn is not None else _read_interfaces()
        # A newly connected tunnel may have appeared since the five-second cache fill.
        if local_ip and self.interfaces_fn is None and local_ip not in [ip for _, ip in interfaces]:
            interfaces = _read_interfaces(force=True)
        return get_lan_addresses(self.lan_networks, interfaces)

    def lan_urls(self) -> List[str]:
        return [f"http://{address}:{self.server_address[1]}/" for address in self.allowed_lan_addresses()]

    def _active_devices(self) -> List[Dict[str, Any]]:
        # Caller holds lan_lock.
        self.devices = [dev for dev in self.devices if dev["expires_at"] > time.time()]
        return self.devices

    def device_count(self) -> int:
        with self.lan_lock:
            return len(self._active_devices())

    def _save_devices(self) -> None:
        with _file_lock('panel-lan.lock'):
            settings = read_lan_settings()
            settings["devices"] = self.devices
            write_lan_settings(settings)

    def find_device(self, token: Optional[str]) -> Optional[Dict[str, Any]]:
        if not token:
            return None
        digest = hashlib.sha256(token.encode("utf-8")).hexdigest()
        with self.lan_lock:
            for dev in self._active_devices():
                if hmac.compare_digest(digest, dev["hash"]):
                    return dict(dev)
        return None

    def pairing_status(self) -> Dict[str, Any]:
        with self.lan_lock:
            if self.pairing is not None and self.pairing["expires_at"] <= time.time():
                self.pairing = None
            return {"active": self.pairing is not None, "gen": self.pairing_gen,
                    "expires_at": float(self.pairing["expires_at"]) if self.pairing is not None else None}

    def issue_pairing_code(self) -> Dict[str, Any]:
        with self.lan_lock:
            self.pairing_gen += 1
            self.pairing = {"code": f"{secrets.randbelow(1_000_000):06d}",
                            "expires_at": time.time() + PAIRING_CODE_TTL_SEC, "attempts": 0}
            result = {"ok": True, "code": self.pairing["code"], "expires_at": self.pairing["expires_at"],
                      "gen": self.pairing_gen, "devices": len(self._active_devices())}
        result["urls"] = self.lan_urls()
        return result

    def redeem_pairing_code(self, code: Any, user_agent: str) -> Dict[str, Any]:
        with self.lan_lock:
            now = time.time()
            if self.pairing is None or self.pairing["expires_at"] <= now:
                self.pairing = None
                return {"ok": False, "error": "No active pairing code. Get one on the host with /fleet lan."}
            if not hmac.compare_digest(str(code or "").strip().encode("utf-8"), self.pairing["code"].encode("ascii")):
                self.pairing["attempts"] += 1
                if self.pairing["attempts"] >= PAIRING_MAX_ATTEMPTS:
                    self.pairing = None
                    return {"ok": False, "error": "Too many wrong codes. Get a new one with /fleet lan."}
                return {"ok": False, "error": "Wrong code."}
            self.pairing = None
            token = secrets.token_urlsafe(32)
            agent = next((name for name in ("iPhone", "iPad", "Android") if name in user_agent), "Browser")
            expires_at = now + DEVICE_ACCESS_SEC
            self.devices = (self._active_devices() + [{"hash": hashlib.sha256(token.encode("ascii")).hexdigest(),
                            "agent": agent, "paired_at": now, "expires_at": expires_at}])[-MAX_PAIRED_DEVICES:]
            self._save_devices()
            return {"ok": True, "token": token, "expires_at": expires_at}

    def revoke_devices(self) -> int:
        with self.lan_lock:
            count = len(self._active_devices())
            self.devices = []
            self.pairing = None
            self._save_devices()
            return count

    def _stop_auto_refresh(self) -> None:
        with self.refresh_state_lock:
            self.stop_event.set()  # also wakes the scheduler out of its stop_event.wait()
            worker = self._auto_refresh_thread
            scheduler = self._scheduler_thread
        with self.fx_lock:
            fx_worker = self._fx_thread
        with self._heatmap_refresh_lock:
            heatmap_worker = self._heatmap_thread
        with self.bench_lock:
            self._bench_threads = [t for t in self._bench_threads if t.is_alive()]
            bench_workers = list(self._bench_threads)
        with self.frontier_lock:
            self._frontier_threads = [t for t in self._frontier_threads if t.is_alive()]
            frontier_workers = list(self._frontier_threads)
        with self._feeds_lock:
            feeds_worker = self._feeds_thread
        # Never hold the state/job locks while a worker's finally block drains.
        for bench_worker in bench_workers + frontier_workers:
            if bench_worker is not threading.current_thread():
                bench_worker.join(timeout=5.0)
        with self.bench_lock:
            self._bench_threads = [t for t in self._bench_threads if t.is_alive()]
        with self.frontier_lock:
            self._frontier_threads = [t for t in self._frontier_threads if t.is_alive()]
        if scheduler and scheduler is not threading.current_thread() and scheduler.is_alive():
            scheduler.join(timeout=2.0)
        if worker and worker is not threading.current_thread() and worker.is_alive():
            worker.join(timeout=2.0)
        if fx_worker and fx_worker is not threading.current_thread() and fx_worker.is_alive():
            fx_worker.join(timeout=2.0)
        if heatmap_worker and heatmap_worker is not threading.current_thread() and heatmap_worker.is_alive():
            heatmap_worker.join(timeout=2.0)
        if feeds_worker and feeds_worker is not threading.current_thread() and feeds_worker.is_alive():
            feeds_worker.join(timeout=2.0)

    def _valid_fx_rec(self, rec: Any) -> Optional[Dict[str, Any]]:
        if not isinstance(rec, dict):
            return None
        rates_out: Dict[str, float] = {"USD": 1.0}
        raw_rates = rec.get("rates")
        if isinstance(raw_rates, dict):
            for code in FX_CURRENCIES:
                if code == "USD":
                    continue
                val = raw_rates.get(code)
                if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val) and 0 < val <= 10000.0:
                    rates_out[code] = round(float(val), 4)
        rate = rec.get("rate")
        if not isinstance(rate, (int, float)) or isinstance(rate, bool) or not math.isfinite(rate) or not (1.0 <= rate <= 50.0):
            rate = rates_out.get("CNY")
        if rate is None or not (1.0 <= rate <= 50.0):
            return None
        rates_out.setdefault("CNY", round(float(rate), 4))
        fetched = rec.get("fetched_at")
        fetched_f = float(fetched) if isinstance(fetched, (int, float)) and not isinstance(fetched, bool) and math.isfinite(fetched) else None
        return {"rate": round(float(rate), 4), "rates": rates_out,
                "source": str(rec.get("source") or "live"), "fetched_at": fetched_f}

    def _bg_refresh_fx(self) -> None:
        try:
            self.get_live_fx(refresh=True)
        except Exception:
            with self.fx_lock:
                self._fx_next_retry_mono = time.monotonic() + 60.0
        finally:
            with self.fx_lock:
                self._fx_in_flight = False

    def get_live_fx(self, *, refresh: bool = False) -> Optional[Dict[str, Any]]:
        """Return cached live USD->CNY rate; optionally refresh synchronously or trigger async refresh."""
        now = time.time()
        if refresh:
            if self.fx_fetch_fn is None:
                raise RuntimeError("Live FX fetching is disabled")
            rec = self._valid_fx_rec(self.fx_fetch_fn())
            if rec is None:
                raise RuntimeError("Live FX fetcher returned invalid rate")
            with self.fx_lock:
                self._fx_cache = rec
                self._fx_next_retry_mono = 0.0
            try:
                _atomic_write_json(_fx_cache_path(), rec)
            except Exception:
                pass
            return dict(rec)
        with self.fx_lock:
            cached = self._fx_cache
            if cached is None:
                cached = self._valid_fx_rec(_load_json_safe(_fx_cache_path(), None))
                self._fx_cache = cached
            stale = (cached is None or cached.get("fetched_at") is None
                     or (now - cached["fetched_at"]) >= FX_TTL_SEC)
            if (stale and self.auto_refresh and self.fx_fetch_fn is not None
                    and not self.stop_event.is_set() and not self._fx_in_flight
                    and time.monotonic() >= self._fx_next_retry_mono):
                self._fx_in_flight = True
                t = threading.Thread(target=self._bg_refresh_fx, name="fleet-fx-refresh", daemon=True)
                self._fx_thread = t
                try:
                    t.start()
                except Exception:
                    self._fx_in_flight = False
                    self._fx_thread = None
            return dict(cached) if cached is not None else None

    def shutdown(self) -> None:
        self._stop_auto_refresh()
        super().shutdown()

    def server_close(self) -> None:
        self._stop_auto_refresh()
        super().server_close()

    @staticmethod
    def _serialize_discover(raw: Dict[str, Any]) -> Dict[str, Any]:
        h_raw = raw.get("harnesses")
        if isinstance(h_raw, dict):
            order = ["pi", "omp", "agy", "grok", "muse"]
            ordered_names = [n for n in order if n in h_raw] + [n for n in h_raw if n not in order]
            harnesses = [{"harness": name, **(h_raw[name] if isinstance(h_raw[name], dict) else {})}
                         for name in ordered_names]
        elif isinstance(h_raw, list):
            harnesses = list(h_raw)
        else:
            harnesses = []
        return {
            "ok": True,
            "scanned_at": raw.get("scanned_at"),
            "harnesses": harnesses,
            "registered_status": list(raw.get("registered_status") or []),
            "stale_agents": list(raw.get("stale_agents") or []),
            "upgrades": list(raw.get("upgrades") or []),
            "new_models": list(raw.get("new_models") or []),
            "new_providers": list(raw.get("new_providers") or []),
            "inactive_pools": list(raw.get("inactive_pools") or []),
            "reactivated_pools": list(raw.get("reactivated_pools") or []),
        }

    def _recheck_disabled_pool_lists(self) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """Explicit user-triggered disabled-pool probe + read-only inactive/reactivated scan."""
        snap = None
        collect_fn = getattr(self.budget_mod, "collect_snapshot", None)
        if callable(collect_fn):
            kwargs: Dict[str, Any] = {"force": True}
            try:
                params = inspect.signature(collect_fn).parameters
                if "include_disabled" in params or any(p.kind is p.VAR_KEYWORD for p in params.values()):
                    kwargs["include_disabled"] = True
            except (TypeError, ValueError):
                kwargs["include_disabled"] = True
            try:
                with self.refresh_lock:
                    candidate = collect_fn(**kwargs)
                if isinstance(candidate, dict):
                    snap = candidate
            except Exception:
                snap = None
        if snap is None:
            snap = self._cached_snapshot()
        reg_path = self.reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True)
        registry = self.reg_mod.load_registry(reg_path)
        return (
            self.discover_mod.scan_inactive_pools(registry, snap),
            self.discover_mod.scan_disabled_pools(registry, snap),
        )

    def discover_payload(self, *, refresh: bool = False,
                         harnesses: Optional[List[str]] = None,
                         recheck_disabled: bool = False) -> Dict[str, Any]:
        """Return cached or freshly probed discovery diff for authenticated viewers."""
        valid = {"pi", "omp", "agy", "grok", "muse"}
        selected = [str(h).strip().lower() for h in (harnesses or []) if str(h).strip().lower() in valid]
        if refresh:
            with self.discover_probe_lock:
                if self.discover_fn is not None:
                    probed = self.discover_fn()
                    if selected and isinstance(probed, dict):
                        probed = {k: v for k, v in probed.items() if k in selected}
                elif selected:
                    probed = self.discover_mod.collect_probes(harnesses=selected)
                else:
                    probed = self.discover_mod.collect_probes()
                scanned_at = time.time()
                if selected and isinstance(self._discover_raw, dict):
                    merged = dict(self._discover_raw)
                    merged.update(probed)
                    if ("pi" in selected or "omp" in selected) and "muse" in merged and "muse" not in selected:
                        merged["muse"] = self.discover_mod._safe_probe("muse", self.discover_mod.probe_muse, merged, None)
                    raw_probes = merged
                else:
                    raw_probes = probed
                with self.discover_lock:
                    self._discover_raw = raw_probes
                    self._discover_scanned_at = scanned_at
        else:
            with self.discover_lock:
                raw_probes = self._discover_raw
                scanned_at = self._discover_scanned_at
        if raw_probes is None:
            result = {
                "ok": True,
                "scanned_at": None,
                "harnesses": [],
                "registered_status": [],
                "stale_agents": [],
                "upgrades": [],
                "new_models": [],
                "new_providers": [],
                "inactive_pools": [],
                "reactivated_pools": [],
            }
        else:
            diff = self.discover_mod.diff_probes(raw_probes, reg_mod=self.reg_mod, scanned_at=scanned_at)
            result = self._serialize_discover(diff)
        if recheck_disabled:
            inactive, reactivated = self._recheck_disabled_pool_lists()
            result["inactive_pools"] = inactive
            result["reactivated_pools"] = reactivated
        return result

    def _cached_snapshot(self):
        return _load_json_safe(self.budget_mod._snapshot_path(), None)

    def _finish_refresh_job(self) -> None:
        with self.refresh_state_lock:
            self._refresh_jobs -= 1
            self.refresh_in_flight = self._refresh_jobs > 0

    def _raw_overrides(self) -> Dict[str, Any]:
        """Unpruned overrides.json (elapsed cooldown deadlines included); {} when unavailable."""
        return _budget_raw_overrides(self.budget_mod)

    def _snapshot_needs_refresh(self, snap: Any, *, now: float,
                                raw_overrides: Optional[Dict[str, Any]] = None) -> Tuple[bool, str]:
        """snapshot_needs_refresh with elapsed reactive cooldowns; tolerates a legacy signature."""
        fn = self.budget_mod.snapshot_needs_refresh
        try:
            params = inspect.signature(fn).parameters
            takes_raw = "raw_overrides" in params or any(p.kind is p.VAR_KEYWORD for p in params.values())
        except (TypeError, ValueError):
            takes_raw = False
        if not takes_raw:
            return fn(snap, now=now)
        return fn(snap, now=now, raw_overrides=self._raw_overrides() if raw_overrides is None else raw_overrides)

    def _check_refresh_result(self, candidate: Any, old_at: Any, *, now: float) -> None:
        """A refresh is usable once collected_at advanced over non-empty valid pools.

        A single pool whose collector still fails (refresh_pending / reset_elapsed) must not
        reject the healthy pools; only total failure (refresh_failed, stale or stuck
        collected_at, no pools) feeds the failure backoff.
        """
        if not isinstance(candidate, dict):
            raise RuntimeError("refresh did not produce a fresh snapshot")
        pools = candidate.get("pools")
        collected_at = candidate.get("collected_at")
        if (not isinstance(pools, dict) or not pools or isinstance(collected_at, bool)
                or not isinstance(collected_at, (int, float)) or not math.isfinite(collected_at)):
            raise RuntimeError("refresh did not produce a fresh snapshot")
        if candidate.get("refresh_failed"):
            raise RuntimeError("refresh failed for every collector")
        ttl = getattr(self.budget_mod, "DEFAULT_TTL_SEC", 300.0)
        if collected_at > now + 60.0 or now - collected_at > ttl:
            raise RuntimeError("refresh did not produce a fresh snapshot")
        if not all(isinstance(rec, dict) and rec for rec in pools.values()):
            raise RuntimeError("refresh returned invalid quota pools")
        if isinstance(old_at, (int, float)) and collected_at <= old_at:
            raise RuntimeError("refresh did not advance collected_at")

    def _call_refresh_fn(self, now: float, force: bool) -> Dict[str, Any]:
        """Forced refreshes keep the legacy one-argument call; scheduled ones add force=False
        only when the injected collector can accept it."""
        if force:
            return self.refresh_fn(now)
        try:
            params = inspect.signature(self.refresh_fn).parameters
            takes_force = "force" in params or any(p.kind is p.VAR_KEYWORD for p in params.values())
        except (TypeError, ValueError):
            takes_force = False
        return self.refresh_fn(now, force=False) if takes_force else self.refresh_fn(now)

    def _perform_refresh(self, now: float, *, force: bool = True) -> Dict[str, Any]:
        """Called with refresh_lock held; partial success still advances usable data."""
        before = self._cached_snapshot()
        persisted: Any = None
        try:
            snap = self._call_refresh_fn(now, force)
            persisted = self._cached_snapshot()
            old_at = before.get("collected_at") if isinstance(before, dict) else None
            for candidate in (snap, persisted):
                self._check_refresh_result(candidate, old_at, now=time.time())
        except Exception as exc:
            with self.refresh_state_lock:
                self.auto_refresh_failures += 1
                delay = self.auto_refresh_backoff[min(self.auto_refresh_failures - 1, len(self.auto_refresh_backoff) - 1)]
                self.next_auto_refresh_at = time.monotonic() + delay
                self.last_auto_refresh_error = f"{type(exc).__name__}: {exc}"
            raise
        try:
            still_pending = self._snapshot_needs_refresh(persisted, now=time.time())[0]
        except Exception:
            still_pending = True  # Unknown is not confirmation that pending pools cleared.
        with self.refresh_state_lock:
            self.auto_refresh_failures = 0
            self.next_auto_refresh_at = 0.0
            self.last_auto_refresh_error = None
            if still_pending:
                delay = self.auto_refresh_backoff[min(self._partial_failures, len(self.auto_refresh_backoff) - 1)]
                self._partial_retry_mono = time.monotonic() + delay
                self._partial_failures += 1
            else:
                self._partial_retry_mono = 0.0
                self._partial_failures = 0
        return snap

    def _scheduler_wait_seconds(self, snap: Any, raw_overrides: Any, *, now: float) -> float:
        """Sleep until the next reset/cooldown (+5.5s grace) or TTL expiry, within [1s, poll]."""
        lo = 1.0
        hi = max(lo, self.auto_refresh_poll_sec)
        with self.refresh_state_lock:
            backoff_left = self.next_auto_refresh_at - time.monotonic()
        if backoff_left > 0:
            # Capped at the poll interval so a manual refresh clearing the backoff is noticed.
            return min(hi, max(lo, backoff_left))

        def _num(value: Any) -> Optional[float]:
            ok = isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
            return float(value) if ok else None

        deadlines: List[float] = []
        if isinstance(raw_overrides, dict):
            for entry in raw_overrides.values():
                cd = _num(entry.get("cooldown_until")) if isinstance(entry, dict) else None
                if cd is not None and cd > now:
                    deadlines.append(cd)
        pools = snap.get("pools") if isinstance(snap, dict) else None
        if isinstance(pools, dict):
            for rec in pools.values():
                if not isinstance(rec, dict):
                    continue
                for key in ("window_5h_resets_at", "weekly_resets_at", "cooldown_until"):
                    at = _num(rec.get(key))
                    if at is not None and at > now:
                        deadlines.append(at)
        wait = hi
        if deadlines:
            wait = min(wait, min(deadlines) + 5.5 - now)
        collected_at = _num(snap.get("collected_at")) if isinstance(snap, dict) else None
        if collected_at is not None:
            ttl = float(getattr(self.budget_mod, "DEFAULT_TTL_SEC", 300.0))
            wait = min(wait, collected_at + ttl - now)
        return max(lo, min(hi, wait))

    def _budget_scheduler_loop(self) -> None:
        """Browser-independent budget refresh: wake on TTL / reset / cooldown deadlines."""
        while not self.stop_event.is_set():
            wait_s = max(1.0, self.auto_refresh_poll_sec)
            try:
                now = time.time()
                snap = self._cached_snapshot()
                self.maybe_auto_refresh(snap, now=now)
                wait_s = self._scheduler_wait_seconds(snap, self._raw_overrides(), now=now)
            except Exception:
                pass  # the loop must outlive a corrupt snapshot or a collector failure
            try:
                self.maybe_auto_refresh_feeds(now=time.time())
            except Exception:
                pass  # leaderboard auto-refresh never disturbs budget scheduling
            except Exception:
                pass  # the loop must outlive a corrupt snapshot or a collector failure
            self.scheduler_ticks += 1
            self.stop_event.wait(wait_s)  # set by shutdown/server_close -> wakes instantly

    def maybe_auto_refresh_feeds(self, *, now: float) -> bool:
        """Refresh already-cached stale leaderboard snapshots in a background thread.

        Opt-in only: never fetches un-fetched sources, skips demand-driven servers, and
        backs off failing sources for 1h (checks at most every 300s).
        """
        if not self.auto_refresh or self.auto_refresh_poll_sec <= 0 or self.stop_event.is_set():
            return False
        with self._feeds_lock:
            if self._feeds_in_flight:
                return False
            mono = time.monotonic()
            if self._feeds_last_check_mono > 0 and mono - self._feeds_last_check_mono < 300.0:
                return False
            self._feeds_last_check_mono = mono
            summary = self.feeds_mod.feeds_summary()
            stale = tuple(
                s for s in self.feeds_mod.SOURCES
                if isinstance(summary.get(s), dict)
                and summary[s].get('available') is True
                and summary[s].get('age_s') is not None
                and summary[s]['age_s'] >= self.feeds_mod.TTL_S
                and mono >= self._feeds_retry_after.get(s, 0.0)
            )
            if not stale:
                return False
            self._feeds_in_flight = True
            worker = threading.Thread(target=self._feeds_refresh_worker, args=(stale,),
                                      name="fleet-feeds-refresh", daemon=True)
            self._feeds_thread = worker
            try:
                worker.start()
            except Exception:
                self._feeds_in_flight = False
                return False
            return True

    def _feeds_refresh_worker(self, sources: Tuple[str, ...]) -> None:
        ok_sources = []
        try:
            for source in sources:
                if self.stop_event.is_set():
                    break
                try:
                    result = self.bench_fetch_fn(source, force=False)
                except Exception:
                    result = None
                with self._feeds_lock:
                    if isinstance(result, dict) and result.get('ok'):
                        ok_sources.append(source)
                        self._feeds_retry_after.pop(source, None)
                    else:
                        self._feeds_retry_after[source] = time.monotonic() + 3600.0
            if ok_sources and not self.stop_event.is_set():
                self.match_unrated_feeds(sources=tuple(ok_sources))
        finally:
            with self._feeds_lock:
                self._feeds_in_flight = False

    def maybe_auto_refresh(self, snap: Any, *, now: float) -> None:
        if not self.auto_refresh or not self._snapshot_needs_refresh(snap, now=now)[0]:
            return
        with self.refresh_state_lock:
            mono = time.monotonic()
            if (self.stop_event.is_set() or self.refresh_in_flight
                    or mono < self.next_auto_refresh_at or mono < self._partial_retry_mono):
                return
            self._refresh_jobs += 1
            self.refresh_in_flight = True
            worker = threading.Thread(target=self._auto_refresh, name="fleet-budget-refresh", daemon=True)
            self._auto_refresh_thread = worker
            try:
                worker.start()
            except Exception:
                self._refresh_jobs -= 1
                self.refresh_in_flight = self._refresh_jobs > 0
                raise

    def _auto_refresh(self) -> None:
        try:
            with self.refresh_lock:
                now = time.time()
                if self.stop_event.is_set():
                    return
                # A manual refresh may have updated disk while this job was queued.
                if self._snapshot_needs_refresh(self._cached_snapshot(), now=now)[0]:
                    self._perform_refresh(now, force=False)
        except Exception:
            pass  # _perform_refresh records the error and retry deadline.
        finally:
            self._finish_refresh_job()

    def refresh_budget(self) -> None:
        with self.refresh_state_lock:
            if self.stop_event.is_set():
                raise RuntimeError("server shutting down")
            self._refresh_jobs += 1
            self.refresh_in_flight = True
        try:
            with self.refresh_lock:
                if self.stop_event.is_set():
                    raise RuntimeError("server shutting down")
                self._perform_refresh(time.time())
        finally:
            self._finish_refresh_job()

    def clear_response_cache(self) -> None:
        self.response_cache.clear()

    def encode_json(self, payload: Any) -> bytes:
        safe = self.budget_mod._sanitize_telemetry(payload)
        return json.dumps(safe, ensure_ascii=False, allow_nan=False).encode("utf-8")

    def cached_json(self, name: str, params: Any, compute: Callable[[], Any], *,
                    ttl: float = RESPONSE_TTL_SEC) -> _CachedBody:
        """Serialized compute() result, shared while the data revision and params are unchanged."""
        history_rev = None
        if name.startswith('/api/routing'):
            # Routing consumes scanned history: keep it fresh and miss as soon as a scan lands.
            self.maybe_refresh_heatmap_async()
            history_rev = self._heatmap_rev
        key = (name, id(self.budget_mod), _data_revision(self.budget_mod, self.reg_mod, self.gate_mod),
               history_rev, params)
        return self.response_cache.get(key, ttl, lambda: self.encode_json(compute()))

    def observed_spend_kwargs(self) -> Dict[str, Any]:
        """Observed-spend arguments shared by the cached routing GETs."""
        return dict(observed_30d_api_usd=self.observed_30d_api_eq(),
                    observed_30d_main_api_usd=self.observed_30d_main_api_eq())

    def _overview_payload(self, snap: Any, now: float) -> Dict[str, Any]:
        return build_overview(
            self.budget_mod, self.reg_mod, self.gate_mod, snapshot=snap, now=now,
            history_mod=self.history_mod, agy_sessions_dir=self.agy_sessions_dir, routing_mod=self.routing_mod,
        )

    def overview(self) -> Dict[str, Any]:
        now = time.time()
        snap = self._cached_snapshot()
        self.maybe_auto_refresh(snap, now=now)
        ov = self._overview_payload(snap, now)
        with self.refresh_state_lock:
            ov["budget"]["refreshing"] = self.refresh_in_flight
        return ov

    def overview_body(self) -> _CachedBody:
        """Viewer-independent overview bytes; every poll still drives the auto-refresh check."""
        # Read revisions before the data: a write in between then costs a miss, never a stale hit.
        workers = _workers_revision()
        revision = _data_revision(self.budget_mod, self.reg_mod, self.gate_mod)
        now = time.time()
        snap = self._cached_snapshot()
        self.maybe_auto_refresh(snap, now=now)
        with self.refresh_state_lock:
            refreshing = self.refresh_in_flight

        def compute() -> bytes:
            ov = self._overview_payload(snap, now)
            ov["budget"]["refreshing"] = refreshing
            return self.encode_json(ov)

        key = ('overview', id(self.budget_mod), revision, workers, refreshing,
               tuple(sorted(resolve_panel_brand().items())))
        return self.response_cache.get(key, OVERVIEW_TTL_SEC, compute)


def _json_errors(method):
    """Keep unexpected backend failures from dropping an HTTP connection."""
    def guarded(self):
        self._responded = False
        try:
            return method(self)
        except Exception:
            if not self._responded:
                self._send_json_bytes(500, b'{"ok":false,"error":"Internal server error"}')
            else:
                self.close_connection = True
    return guarded


class FleetHandler(BaseHTTPRequestHandler):
    def end_headers(self) -> None:
        self._responded = True
        super().end_headers()

    timeout = 10.0
    server: FleetHTTPServer  # type: ignore[assignment]
    _mutating = False  # Set per authorized write; its reply drops the response cache.

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def _send_json(self, code: int, payload: Any, headers: Optional[Dict[str, str]] = None) -> None:
        self._send_json_bytes(code, self.server.encode_json(payload), headers)

    def _send_raw_json(self, code: int, payload: Any) -> None:
        """Benchmark schemas use arbitrary agent keys, not telemetry usage-counter keys."""
        try:
            raw = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode('utf-8')
        except (ValueError, UnicodeEncodeError):
            self._send_json_bytes(500, b'{"ok":false,"error":"Invalid benchmark response"}')
            return
        self._send_json_bytes(code, raw)

    def _send_json_bytes(self, code: int, raw: bytes, headers: Optional[Dict[str, str]] = None) -> None:
        self._send_body(code, "application/json; charset=utf-8", raw, headers)

    def _send_cached_json(self, body: _CachedBody) -> None:
        self._send_body(200, "application/json; charset=utf-8", body.raw, compress=body.gzipped)

    def _send_html(self, code: int, html: str) -> None:
        self._send_body(code, "text/html; charset=utf-8", html.encode("utf-8"))

    def _accepts_gzip(self) -> bool:
        for part in ",".join(self.headers.get_all("Accept-Encoding") or ()).split(","):
            coding, _, params = part.partition(";")
            if coding.strip().lower() == "gzip":
                return re.fullmatch(r"\s*q\s*=\s*0(?:\.0*)?\s*", params, flags=re.I) is None
        return False

    def _send_body(self, code: int, content_type: str, raw: bytes, headers: Optional[Dict[str, str]] = None, *,
                   cache_control: str = "no-store", compress: Optional[Callable[[], bytes]] = None) -> None:
        """Write one text response, gzip-encoded when the client accepts it and the size justifies it."""
        if self._mutating:
            # Before the reply, so the client's next GET can never see pre-write bytes.
            self.server.clear_response_cache()
        compressible = len(raw) >= GZIP_MIN_BYTES
        encoded = compressible and self.command != "HEAD" and self._accepts_gzip()
        body = (compress() if compress is not None else _gzip_bytes(raw)) if encoded else raw
        self._responded = True
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        if compressible:
            self.send_header("Vary", "Accept-Encoding")
        if encoded:
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", cache_control)
        self.end_headers()
        self.wfile.write(body)

    def _send_static(self, path: str, content_type: str, *, variant: str = "",
                     render: Optional[Callable[[bytes], bytes]] = None) -> None:
        """Serve a file with a revalidating ETag; variant covers inputs other than the file itself."""
        with open(path, "rb") as f:
            # Stat before reading: a concurrent edit yields a stale tag, so the next load refetches.
            info = os.fstat(f.fileno())
            tag = f"{info.st_mtime_ns:x}-{info.st_size:x}"
            if variant:
                tag += "-" + hashlib.sha256(variant.encode("utf-8")).hexdigest()[:12]
            # Weak: identity and gzip bodies share one validator.
            etag = f'W/"{tag}"'
            if self._etag_matches(etag):
                self.send_response(304)
                self.send_header("ETag", etag)
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Vary", "Accept-Encoding")
                self.end_headers()
                return
            raw = f.read()
        self._send_body(200, content_type, render(raw) if render is not None else raw,
                        {"ETag": etag}, cache_control="no-cache")

    def _etag_matches(self, etag: str) -> bool:
        def opaque(tag: str) -> str:
            tag = tag.strip()
            return tag[2:] if tag.startswith("W/") else tag

        wanted = self.headers.get("If-None-Match")
        return wanted is not None and any(
            tag.strip() == "*" or opaque(tag) == opaque(etag) for tag in wanted.split(","))

    def read_cookie(self, name: str) -> Optional[str]:
        for part in (self.headers.get("Cookie") or "").split(";"):
            key, sep, value = part.strip().partition("=")
            if key == name and sep:
                return value
        return None

    def _check_host(self) -> bool:
        host = self.headers.get("Host")
        if host is not None and not _is_loopback_host(host):
            self._send_json(403, {"ok": False, "error": "Non-loopback Host rejected"})
            return False
        return True

    def _check_origin(self, *, remote: bool = False) -> bool:
        origin = self.headers.get("Origin")
        valid = not remote and not origin
        if origin:
            try:
                parsed = urllib.parse.urlsplit(origin)
                host = _parse_host(self.headers.get("Host"))
                valid = (parsed.scheme == "http" and parsed.username is None and parsed.password is None
                         and parsed.path in ("", "/") and not parsed.query and not parsed.fragment
                         and host is not None and parsed.hostname == host[0]
                         and (parsed.port or 80) == (host[1] or 80)
                         and (remote or _is_loopback_host(self.headers.get("Host"))))
            except ValueError:
                valid = False
        if not valid:
            self._send_json(403, {"ok": False, "error": "Cross-origin request rejected"})
        return valid

    def _serve_pairing_page(self) -> None:
        brand_info = resolve_panel_brand()
        path = os.path.join(PLUGIN_ROOT, "static", "pair.html")
        if os.path.isfile(path):
            with open(path, encoding="utf-8") as f:
                self._send_html(200, _render_branded_html(
                    f.read(), brand_info["brand"], brand_info["host_label"], brand_info["host_short"]))
        else:
            fallback = ('<!doctype html><meta name="viewport" content="width=device-width">'
                        '<title>agy-fleet pairing</title><h1>Pair this device</h1>'
                        '<p>Enter the six-digit code from /fleet lan.</p>'
                        '<form><input name="code" inputmode="numeric" pattern="[0-9]{6}" maxlength="6" required>'
                        '<button>Pair</button></form><p id="status"></p><script>'
                        'document.querySelector("form").onsubmit=async e=>{e.preventDefault();'
                        'try{const r=await fetch("/api/pair",{method:"POST",headers:{"Content-Type":"application/json"},'
                        'body:JSON.stringify({code:e.target.code.value})});const d=await r.json();'
                        'if(d.ok)location.reload();else document.getElementById("status").textContent=d.error;'
                        '}catch{document.getElementById("status").textContent="Pairing failed. Try again."}};</script>')
            self._send_html(200, _render_branded_html(
                fallback, brand_info["brand"], brand_info["host_label"], brand_info["host_short"]))

    def _authorize(self, path: str) -> bool:
        if _has_forwarded_proxy_headers(self.headers):
            self._send_json(403, {"ok": False, "error": "Forwarded proxy headers rejected"})
            return False
        if len(self.headers.get_all("Host", [])) > 1 or len(self.headers.get_all("Origin", [])) > 1:
            self._send_json(403, {"ok": False, "error": "Ambiguous Host or Origin rejected"})
            return False
        self.is_local_client = (_is_loopback_addr(self.client_address[0])
                                and _is_loopback_host(self.headers.get("Host")))
        token = self.read_cookie(SESSION_COOKIE)
        self.is_trusted_local = (self.is_local_client and not _has_forwarded_proxy_headers(self.headers) and not token)
        self.device = None
        if not self.server.lan:
            if not self._check_host():
                return False
        elif not self.is_local_client:
            try:
                local_ip = self.connection.getsockname()[0]
            except (AttributeError, OSError):
                local_ip = getattr(self.connection, "local_address", "") or ""
                if isinstance(local_ip, tuple):
                    local_ip = local_ip[0]
            local_ip = _strip_ipv6_mapped(local_ip)
            if _is_loopback_addr(local_ip) or local_ip not in self.server.allowed_lan_addresses(local_ip):
                raw = b"agy-fleet: not served on this network.\n"
                self.send_response(403)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(raw)
                return False
            host = _parse_host(self.headers.get("Host"))
            if host is None or host[0] != local_ip or (host[1] or 80) != self.server.server_address[1]:
                self._send_json(403, {"ok": False, "error": "Host does not match the served address"})
                return False
            self.device = self.server.find_device(token)
            if self.device is None:
                if self.command == "GET" and path in ("/", "/index.html"):
                    self._serve_pairing_page()
                elif self.command == "POST" and path == "/api/pair":
                    if not self._check_origin(remote=True):
                        return False
                    body = self._read_json_body(max_bytes=1024)
                    if body is None:
                        return False
                    result = self.server.redeem_pairing_code(body.get("code"), self.headers.get("User-Agent") or "")
                    if not result["ok"]:
                        self._send_json(400, result)
                    else:
                        cookie = (f"{SESSION_COOKIE}={result['token']}; Path=/; Max-Age={int(DEVICE_ACCESS_SEC)}; "
                                  "HttpOnly; SameSite=Strict")
                        self._send_json(200, {"ok": True, "expires_at": result["expires_at"]}, {"Set-Cookie": cookie})
                else:
                    self._send_json(401, {"ok": False, "error": "This device is not paired. Open the panel address and enter the code from /fleet lan."})
                return False

        if self.command in ("POST", "PUT", "DELETE"):
            if not self._check_origin(remote=self.server.lan and not self.is_local_client):
                return False
            routing_edit = ((self.command == "POST" and path in (
                "/api/routing/roles", "/api/routing/specialties", "/api/routing/proposals",
                "/api/routing/proposals/approve", "/api/routing/proposals/dismiss"))
                            or (self.command == "DELETE" and path.startswith(("/api/routing/roles/", "/api/routing/specialties/"))))
            pairing_admin = self.command == "POST" and path in ("/api/pair/code", "/api/pair/revoke")
            if (routing_edit or pairing_admin) and not self.is_trusted_local:
                error = ("Routing catalog management is only available on the local host." if routing_edit else
                         "Pairing is only available on the local host.")
                self._send_json(403, {"ok": False, "error": error})
                return False
        if self.server.lan and not self.is_local_client:
            allowed = {"GET": ("/", "/index.html", "/static/panel.css", "/static/panel.js", "/api/health",
                               "/api/overview", "/api/budget/pick", "/api/candidates", "/api/ledger", "/api/usage",
                               "/api/heatmap", "/api/matrix", "/api/routing", "/api/routing/preview",
                               "/api/routing/ladder", "/api/insights/main",
                               "/api/agents/discover", "/api/discover", "/api/benchmarks",
                               "/api/benchmarks/position", "/api/benchmarks/compare",
                               "/api/benchmarks/frontier"),
                       "POST": ("/api/pair", "/api/budget/refresh", "/api/budget/wake", "/api/budget/extra-reset", "/api/budget/window-mode", "/api/fx/refresh", "/api/gate", "/api/workers/kill", "/api/outcomes",
                                "/api/main-outcomes", "/api/workflows/verdict", "/api/workflows/close",
                                "/api/routing/config", "/api/routing/preview", "/api/routing",
                                "/api/routing/ladder", "/api/agents/discover", "/api/discover", "/api/agents/disable-pool", "/api/agents/enable-pool", "/api/agents",
                                "/api/benchmarks/hint", "/api/benchmarks/run",
                                "/api/benchmarks/fetch", "/api/benchmarks/ref",
                                "/api/benchmarks/frontier/run")}
            run_detail_get = self.command == 'GET' and path.startswith('/api/runs/')
            agent_delete = self.command == "DELETE" and re.fullmatch(r"/api/agents/[^/]+", path) is not None
            if path not in allowed.get(self.command, ()) and not run_detail_get and not agent_delete:
                self._send_json(403, {"ok": False, "error": "This action is only available on the local host."})
                return False
        return True

    def _recheck_paired_session(self) -> bool:
        if self.device is not None:
            self.device = self.server.find_device(self.read_cookie(SESSION_COOKIE))
            if self.device is None:
                self._send_json(401, {"ok": False, "error": "This device is not paired. Open the panel address and enter the code from /fleet lan."})
                return False
        return True

    def _read_json_body(self, max_bytes: int = 256 * 1024) -> Optional[Dict[str, Any]]:
        try:
            n = int(self.headers.get("Content-Length") or "0")
        except ValueError:
            self._send_json(400, {"ok": False, "error": "Invalid Content-Length"})
            return None
        if n < 0 or self.headers.get("Transfer-Encoding"):
            self._send_json(400, {"ok": False, "error": "Invalid request body framing"})
            return None
        if n > max_bytes:
            self._send_json(413, {"ok": False, "error": "Request body too large"})
            return None
        raw = self.rfile.read(n) if n > 0 else b"{}"
        try:
            obj = json.loads(raw.decode("utf-8") or "{}")
            if not isinstance(obj, dict):
                raise ValueError("JSON body must be an object")
            return obj
        except Exception as exc:
            self._send_json(400, {"ok": False, "error": f"Invalid JSON: {exc}"})
            return None

    @_json_errors
    def do_GET(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        if not self._authorize(path):
            return
        qs = urllib.parse.parse_qs(parsed.query)

        if path in ("/", "/index.html"):
            html_path = os.path.join(PLUGIN_ROOT, "static", "panel.html")
            if os.path.isfile(html_path):
                brand_info = resolve_panel_brand()
                self._send_static(
                    html_path, "text/html; charset=utf-8",
                    variant=json.dumps([APP_VERSION, brand_info], sort_keys=True),
                    render=lambda raw: _render_branded_html(
                        raw.decode("utf-8"), brand_info["brand"], brand_info["host_label"],
                        brand_info["host_short"]).encode("utf-8"))
            else:
                self._send_html(200, "<!doctype html><title>agy-fleet</title><h1>agy-fleet panel</h1>")
            return

        if path in ("/static/panel.css", "/static/panel.js"):
            fname = os.path.basename(path)
            fpath = os.path.join(PLUGIN_ROOT, "static", fname)
            if not os.path.isfile(fpath):
                self._send_json(404, {"ok": False, "error": f"Static asset not found: {fname}"})
                return
            ctype = "text/css; charset=utf-8" if fname.endswith(".css") else "application/javascript; charset=utf-8"
            self._send_static(fpath, ctype)
            return

        if path == "/api/health":
            brand_info = resolve_panel_brand()
            self._send_json(200, {
                "ok": True,
                "app": APP_ID,
                "brand": brand_info["brand"],
                "host": brand_info["host"],
                "host_label": brand_info["host_label"],
                "host_short": brand_info["host_short"],
                "version": APP_VERSION,
                "pid": os.getpid(),
                "port": self.server.server_address[1],
                "lan": bool(self.server.lan),
            })
            return

        if path == "/api/overview":
            try:
                base = self.server.overview_body().raw
                # Viewer and pairing state differ per request, so they never enter the shared bytes.
                personal: Dict[str, Any] = {"viewer": {
                    "local": self.is_local_client, "trusted_local": self.is_trusted_local,
                    "can_manage_agents": bool(self.is_trusted_local or self.device is not None)}}
                if self.device is not None:
                    personal["viewer"]["access_expires_at"] = self.device["expires_at"]
                if self.is_trusted_local:
                    personal["lan"] = {"enabled": bool(self.server.lan),
                                       "urls": self.server.lan_urls() if self.server.lan else [],
                                       "networks": (list(self.server.lan_networks) if self.server.lan
                                                    else read_lan_settings()["networks"]),
                                       "devices": self.server.device_count(),
                                       "pairing": self.server.pairing_status()}
                self._send_json_bytes(200, base[:-1] + b", " + self.server.encode_json(personal)[1:])
            except Exception as exc:
                self._send_json(500, {"ok": False, "error": str(exc)})
            return

        if path in ('/api/routing', '/api/routing/preview'):
            complexity_tier = (qs.get('complexity_tier') or [''])[0]
            if complexity_tier not in ('', 'all', 'L1', 'L2', 'L3', 'L4'):
                self._send_json(400, {'ok': False, 'error': 'Invalid complexity_tier'})
                return
            tier_kwargs = {'complexity_tier': complexity_tier} if complexity_tier in ('L1', 'L2', 'L3', 'L4') else {}
            sim = (qs.get('simulate_no_burn') or [''])[0] in ('1', 'true')
            conv_id = (qs.get('conv_id') or [''])[0].strip()[:200]
            try:
                live_fx = self.server.get_live_fx()

                def compute_routing():
                    payload = self.server.routing_mod.evaluate_routing(
                        self.server.budget_mod, self.server.reg_mod,
                        simulate_no_burn=sim, conv_id=conv_id or None, live_fx=live_fx,
                        **self.server.observed_spend_kwargs(), **tier_kwargs)
                    return {'ok': True, 'routing': payload} if path.endswith('/preview') else payload

                self._send_cached_json(self.server.cached_json(
                    path, (sim, conv_id, tier_kwargs.get('complexity_tier', ''), repr(live_fx)), compute_routing))
            except Exception as exc:
                self._send_json(500, {'ok': False, 'error': str(exc)})
            return

        if path == '/api/routing/ladder':
            sim = (qs.get('simulate_no_burn') or [''])[0] in ('1', 'true')
            conv_id = (qs.get('conv_id') or [''])[0].strip()[:200]
            try:
                live_fx = self.server.get_live_fx()
                self._send_cached_json(self.server.cached_json(
                    path, (sim, conv_id, repr(live_fx)),
                    lambda: self.server.routing_mod.build_dispatch_ladder(
                        self.server.budget_mod, self.server.reg_mod, simulate_no_burn=sim,
                        conv_id=conv_id or None, live_fx=live_fx, **self.server.observed_spend_kwargs())))
            except ValueError as exc:
                self._send_json(400, {'ok': False, 'error': str(exc)})
            except Exception as exc:
                self._send_json(500, {'ok': False, 'error': str(exc)})
            return

        if path == "/api/candidates":
            # Pure cache read: never collects. Freshness is the scheduler's / dispatch's job.
            try:
                now = time.time()
                reg_mod = self.server.reg_mod
                gate_mod = self.server.gate_mod
                budget_mod = self.server.budget_mod
                conv_id = (qs.get("conv_id") or [""])[0].strip()[:200]
                reg_data = reg_mod.load_registry(reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True))
                # Read-only: gate_mod.load_config would persist expired-entry cleanup to english-gate.json.
                gate_cfg = _read_only_gate_config(gate_mod._config_path("english-gate.json", "AGY_FLEET_CONFIG"), now)
                gate_pool = _active_gate_rule(gate_mod, gate_cfg, conv_id=conv_id or None)
                snap = self.server._cached_snapshot()
                if not isinstance(snap, dict):
                    snap = {"version": 1, "collected_at": 0.0, "pools": {}, "errors": {}}
                raw_ov = self.server._raw_overrides()
                view = budget_mod.candidate_view(
                    snap, budget_mod.load_overrides(now=now), reg_data, gate_pool, raw_overrides=raw_ov, now=now)
                self._send_json(200, {"ok": True, **view})
            except Exception as exc:
                self._send_json(500, {"ok": False, "error": str(exc)})
            return

        if path == "/api/budget/pick":
            try:
                now = time.time()
                reg_mod = self.server.reg_mod
                gate_mod = self.server.gate_mod
                budget_mod = self.server.budget_mod
                reg_data = reg_mod.load_registry(reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True))
                conv_id = (qs.get("conv_id") or [""])[0].strip()[:200]
                gate_cfg = _read_only_gate_config(gate_mod._config_path("english-gate.json", "AGY_FLEET_CONFIG"), now)
                gate_pool = _active_gate_rule(gate_mod, gate_cfg, conv_id=conv_id or None)
                snap = _load_json_safe(budget_mod._snapshot_path(), {"version": 1, "collected_at": 0.0, "pools": {}, "errors": {}})
                ev = _evaluate_all_compat(budget_mod, snap, overrides=budget_mod.load_overrides(now=now),
                                          reg_data=reg_data, gate_pool=gate_pool, now=now)
                raw_agents = (qs.get("agents") or [""])[0]
                cands = [x.strip() for x in raw_agents.split(",") if x.strip()] or None
                ranked = budget_mod.rank_agents(ev, cands)
                self._send_json(200, {
                    "ok": True,
                    "hub_conserve": ev["hub_conserve"],
                    "scoring_model": budget_mod.describe_scoring_model(ev["hub_conserve"]),
                    "ranked": ranked,
                })
            except Exception as exc:
                self._send_json(500, {"ok": False, "error": str(exc)})
            return

        if path == '/api/heatmap':
            metric = (qs.get('metric') or ['tokens'])[0]
            if metric not in ('tokens', 'cost', 'turns'):
                self._send_json(400, {'ok': False, 'error': 'Invalid metric'})
                return
            filters = {key: (qs.get(key) or [''])[0] for key in ('provider', 'model', 'source')}
            include_agy = (qs.get('include_agy') or [''])[0].strip().lower() in ('1', 'true', 'yes')
            try:
                raw = self.server.heatmap_json(weeks=(qs.get('weeks') or ['16'])[0], metric=metric,
                                               include_agy=include_agy,
                                               agy_scope=(qs.get('agy_scope') or [None])[0],
                                               history_scope=(qs.get('history_scope') or ['all'])[0], **filters)
                self._send_json_bytes(200, raw)
            except ValueError as exc:
                self._send_json(400, {'ok': False, 'error': str(exc)})
            except Exception as exc:
                self._send_json(500, {'ok': False, 'error': str(exc)})
            return

        if path == '/api/matrix':
            metric = (qs.get('metric') or ['tokens'])[0]
            if metric not in ('tokens', 'cost', 'turns'):
                self._send_json(400, {'ok': False, 'error': 'Invalid metric'})
                return
            include_agy = (qs.get('include_agy') or [''])[0].strip().lower() in ('1', 'true', 'yes')
            try:
                raw = self.server.matrix_json(
                    days=(qs.get('days') or ['112'])[0],
                    metric=metric,
                    provider=(qs.get('provider') or [''])[0],
                    max_rows=(qs.get('max_rows') or ['12'])[0],
                    include_agy=include_agy,
                    agy_scope=(qs.get('agy_scope') or [None])[0],
                    history_scope=(qs.get('history_scope') or ['all'])[0],
                )
                self._send_json_bytes(200, raw)
            except ValueError as exc:
                self._send_json(400, {'ok': False, 'error': str(exc)})
            except Exception as exc:
                self._send_json(500, {'ok': False, 'error': str(exc)})
            return

        if path == '/api/usage':
            try:
                try:
                    days = max(1, min(90, int((qs.get('days') or ['14'])[0])))
                except ValueError:
                    days = 14
                metric = (qs.get('metric') or ['worker_minutes'])[0]
                if metric not in ('worker_minutes', 'runs', 'api_eq_usd', 'cash_usd'):
                    self._send_json(400, {'ok': False, 'error': 'Invalid metric'})
                    return
                complexity_tier = (qs.get('complexity_tier') or [''])[0]
                if complexity_tier not in ('', 'all', 'L1', 'L2', 'L3', 'L4'):
                    self._send_json(400, {'ok': False, 'error': 'Invalid complexity_tier'})
                    return
                filters = {k: (qs.get(k) or [''])[0] for k in ('pool', 'role', 'specialty', 'mode', 'outcome', 'agent', 'date')}
                if complexity_tier in ('L1', 'L2', 'L3', 'L4'):
                    filters['complexity_tier'] = complexity_tier

                def compute_usage():
                    reg = self.server.reg_mod
                    reg_data = reg.load_registry(reg._config_path('agents.json', 'AGY_AGENTS_REGISTRY', fallback=True))
                    budget = self.server.budget_mod
                    snap = _load_json_safe(budget._snapshot_path(), {'pools': {}})
                    payload = budget.build_usage_report(snap, days=days, metric=metric, reg_data=reg_data,
                                                        now=time.time(), **filters)
                    payload['runs'] = _with_run_context(budget, payload.get('runs') or [])
                    payload.setdefault('ok', True)
                    return payload

                self._send_cached_json(self.server.cached_json(
                    path, (days, metric, tuple(sorted(filters.items()))), compute_usage))
            except Exception as exc:
                self._send_json(500, {'ok': False, 'error': str(exc)})
            return

        if path == '/api/insights/main':
            try:
                try:
                    days = max(1, min(90, int((qs.get('days') or ['30'])[0])))
                except (ValueError, TypeError, OverflowError):
                    days = 30
                tier = (qs.get('tier') or ['all'])[0]
                if tier not in ('all', 'multi_agent', 'solo'):
                    self._send_json(400, {'ok': False, 'error': 'Invalid tier'})
                    return
                provenance = (qs.get('provenance') or ['explicit'])[0]
                if provenance not in ('explicit', 'explicit_plus_inferred'):
                    self._send_json(400, {'ok': False, 'error': 'Invalid provenance'})
                    return
                combo_tier = (qs.get('combo_tier') or ['all'])[0]
                if combo_tier not in ('all', 'L1', 'L2', 'L3', 'L4', 'unknown'):
                    self._send_json(400, {'ok': False, 'error': 'Invalid combo_tier'})
                    return
                raw_exec_modes = qs.get('combo_exec_mode') or ['any']
                if any(m not in ('any', 'solo', 'exact') for m in raw_exec_modes) or len(set(raw_exec_modes)) > 1:
                    self._send_json(400, {'ok': False, 'error': 'Invalid combo_exec_mode'})
                    return
                combo_exec_mode = raw_exec_modes[0]
                try:
                    combo_orch = _combo_slice_values(qs, 'combo_orch')
                    combo_exec = _combo_slice_values(qs, 'combo_exec')
                    combo_rev = _combo_slice_values(qs, 'combo_rev')
                except ValueError as exc:
                    self._send_json(400, {'ok': False, 'error': str(exc)})
                    return
                payload = self.server.main_insights_payload(
                    days=days, tier=tier, provenance=provenance, combo_tier=combo_tier,
                    slice_orch=combo_orch, slice_exec=combo_exec,
                    slice_exec_mode=combo_exec_mode, slice_rev=combo_rev)
                if payload is None:
                    self._send_json(200, {'ok': True, 'available': False, 'days': days, 'tier': tier,
                                          'provenance': provenance, 'kpis': {}, 'models': [],
                                          'composition': {'rows': [], 'insufficient_rows': [],
                                                          'exploratory_inferred': [], 'unlinked_runs': 0}})
                    return
                if not isinstance(payload, dict):
                    self._send_json(500, {'ok': False, 'error': 'Invalid insights payload'})
                    return
                self._send_json(200, dict(ok=True, available=True, **payload))
            except Exception as exc:
                self._send_json(500, {'ok': False, 'error': str(exc)})
            return

        if path.startswith('/api/runs/'):
            run_id = urllib.parse.unquote(path[len('/api/runs/'):])
            budget = self.server.budget_mod
            if not budget.valid_run_id(run_id):
                self._send_json(400, {'ok': False, 'error': 'Invalid run_id'})
                return
            detail = budget.load_run_detail(run_id)
            if detail:
                detail = dict(detail, run=_with_run_context(budget, [detail['run']])[0])
            self._send_json(200 if detail else 404, dict(ok=True, **detail) if detail else {'ok': False, 'error': 'Run not found'})
            return

        if path in ("/api/agents/discover", "/api/discover"):
            try:
                # GET is strictly cache-only (no live collection, CSRF-safe); disabled-pool
                # re-checks require the Origin-checked POST {"recheck_disabled": true}.
                self._send_json(200, self.server.discover_payload(refresh=False))
            except Exception as exc:
                self._send_json(500, {"ok": False, "error": str(exc)})
            return

        if path == '/api/benchmarks':
            try:
                # Preserve an explicitly empty agent query so validation rejects it.
                agent_qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
                aid = (self.server.bench_mod.validate_agent_id(agent_qs['agent'][0])
                       if 'agent' in agent_qs else None)
            except ValueError as exc:
                self._send_raw_json(400, {'ok': False, 'error': str(exc)})
                return
            self._send_raw_json(200, self.server.benchmarks_payload(aid))
            return

        if path in ('/api/benchmarks/position', '/api/benchmarks/compare'):
            self._handle_benchmark_get(path, parsed.query)
            return

        if path == '/api/benchmarks/frontier':
            try:
                agent_qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
                aid = (self.server.bench_mod.validate_agent_id(agent_qs['agent'][0])
                       if 'agent' in agent_qs else None)
            except ValueError as exc:
                self._send_raw_json(400, {'ok': False, 'error': str(exc)})
                return
            self._send_raw_json(200, self.server.frontier_payload(aid))
            return

        if path == "/api/ledger":
            try:
                limit = int((qs.get("limit") or ["30"])[0])
            except ValueError:
                limit = 30
            self._send_json(200, {"ok": True, "entries": _read_ledger(self.server.budget_mod, limit=limit)})
            return

        self._send_json(404, {"ok": False, "error": f"Unknown endpoint: {path}"})

    @_json_errors
    def do_POST(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        if not self._authorize(path):
            return
        self._mutating = path not in READ_ONLY_POSTS
        if path in ("/api/pair/code", "/api/pair/revoke"):
            if not self.server.lan:
                self._send_json(409, {"ok": False, "error": "Phone access is off. Start it with /fleet lan."})
            elif path == "/api/pair/code":
                self._send_json(200, self.server.issue_pairing_code())
            else:
                self._send_json(200, {"ok": True, "revoked": self.server.revoke_devices()})
            return
        max_bytes = (8192 if path in ('/api/benchmarks/hint', '/api/benchmarks/run', '/api/benchmarks/ref',
                                      '/api/benchmarks/frontier/run') else
                     1024 if path == '/api/pair' else 4096 if path in (
                         '/api/outcomes', '/api/main-outcomes', '/api/workflows/verdict', '/api/workflows/close',
                         '/api/benchmarks/fetch')
                     else 256 * 1024)
        body = self._read_json_body(max_bytes=max_bytes)
        if body is None or not self._recheck_paired_session():
            return
        if path == "/api/pair" and self.device is not None:
            self._send_json(200, {"ok": True, "already_paired": True, "expires_at": self.device["expires_at"]})
            return

        if path in ('/api/benchmarks/hint', '/api/benchmarks/run', '/api/benchmarks/fetch', '/api/benchmarks/ref'):
            if not self._check_origin(remote=True) or not self._recheck_paired_session():
                return
            self._handle_benchmark_post(path, body)
            return

        if path == '/api/benchmarks/frontier/run':
            if not self._check_origin(remote=True) or not self._recheck_paired_session():
                return
            self._handle_frontier_run_post(body)
            return

        if path in ('/api/routing/roles', '/api/routing/specialties'):
            collection = path.rsplit('/', 1)[1]
            self._handle_routing_catalog(collection, body.get('id'),
                                         {key: value for key, value in body.items() if key != 'id'})
            return

        if path in ('/api/routing/proposals', '/api/routing/proposals/approve', '/api/routing/proposals/dismiss'):
            self._handle_taxonomy_proposal(path, body)
            return

        if path == '/api/routing/config':
            with self.server.write_lock:
                # Recheck after body parsing and any wait for another writer.
                if not self._recheck_paired_session():
                    return
                if not self.is_trusted_local and 'agent_profiles' in body:
                    self._send_json(403, {'ok': False, 'error': 'Agent baseline editing is only available on the local host'})
                    return
                if not self.is_trusted_local and ('custom_roles' in body or 'custom_specialties' in body):
                    self._send_json(403, {'ok': False, 'error': 'Routing catalog management is only available on the local host.'})
                    return
                try:
                    # Routing owns nested validation/persistence, including pool
                    # economics, exchange rates and role overrides; do not filter
                    # those fields at HTTP ingress.
                    saved = self.server.routing_mod.save_policy(body, reg_mod=self.server.reg_mod)
                except ValueError as exc:
                    self._send_json(400, {'ok': False, 'error': str(exc)})
                    return
                try:
                    routing = self.server.routing_mod.evaluate_routing(
                        self.server.budget_mod, self.server.reg_mod, live_fx=self.server.get_live_fx(),
                        observed_30d_api_usd=self.server.observed_30d_api_eq(),
                        observed_30d_main_api_usd=self.server.observed_30d_main_api_eq())
                    self._send_json(200, {'ok': True, 'policy': saved, 'routing': routing})
                except Exception as exc:
                    self._send_json(500, {'ok': False, 'error': str(exc)})
            return

        if path in ('/api/routing', '/api/routing/preview'):
            complexity_tier = body.get('complexity_tier', '')
            if complexity_tier not in ('', 'all', 'L1', 'L2', 'L3', 'L4'):
                self._send_json(400, {'ok': False, 'error': 'Invalid complexity_tier'})
                return
            tier_kwargs = {'complexity_tier': complexity_tier} if complexity_tier in ('L1', 'L2', 'L3', 'L4') else {}
            policy_draft = body.get('policy')
            sim = bool(body.get('simulate_no_burn'))
            if policy_draft is not None and not isinstance(policy_draft, dict):
                self._send_json(400, {'ok': False, 'error': 'policy must be a JSON object'})
                return
            try:
                effective_policy = None
                if policy_draft is not None:
                    registry = self.server.routing_mod._registry(self.server.reg_mod)
                    saved_policy = self.server.routing_mod.load_policy(self.server.reg_mod, registry=registry)
                    self.server.routing_mod._validate_patch(policy_draft, registry, context=saved_policy)
                    effective_policy = _merge_policy_patch(self.server.routing_mod, saved_policy, policy_draft)
                    # The registry-aware draft pass checked the merged billing graph;
                    # keep full-policy structural checks tolerant of retired references.
                    self.server.routing_mod._validate_patch(effective_policy, check_billing_graph=False)
                routing = self.server.routing_mod.evaluate_routing(
                    self.server.budget_mod, self.server.reg_mod,
                    simulate_no_burn=sim, policy=effective_policy,
                    live_fx=self.server.get_live_fx(),
                    observed_30d_api_usd=self.server.observed_30d_api_eq(),
                    observed_30d_main_api_usd=self.server.observed_30d_main_api_eq(), **tier_kwargs,
                )
                self._send_json(200, {'ok': True, 'routing': routing} if path.endswith('/preview') else routing)
            except ValueError as exc:
                self._send_json(400, {'ok': False, 'error': str(exc)})
            except Exception as exc:
                self._send_json(500, {'ok': False, 'error': str(exc)})
            return

        if path == '/api/routing/ladder':
            policy_draft = body.get('policy')
            sim = bool(body.get('simulate_no_burn'))
            raw_conv_id = body.get('conv_id', '')
            if raw_conv_id is not None and not isinstance(raw_conv_id, str):
                self._send_json(400, {'ok': False, 'error': 'conv_id must be a string'})
                return
            conv_id = (raw_conv_id or '').strip()[:200]
            if policy_draft is not None and not isinstance(policy_draft, dict):
                self._send_json(400, {'ok': False, 'error': 'policy must be a JSON object'})
                return
            try:
                effective_policy = None
                if policy_draft is not None:
                    registry = self.server.routing_mod._registry(self.server.reg_mod)
                    saved_policy = self.server.routing_mod.load_policy(self.server.reg_mod, registry=registry)
                    self.server.routing_mod._validate_patch(policy_draft, registry, context=saved_policy)
                    effective_policy = _merge_policy_patch(self.server.routing_mod, saved_policy, policy_draft)
                    # Reuse preview's exact merged draft validation contract.
                    self.server.routing_mod._validate_patch(effective_policy, check_billing_graph=False)
                ladder = self.server.routing_mod.build_dispatch_ladder(
                    self.server.budget_mod, self.server.reg_mod,
                    simulate_no_burn=sim, policy=effective_policy, conv_id=conv_id or None,
                    live_fx=self.server.get_live_fx(),
                    observed_30d_api_usd=self.server.observed_30d_api_eq(),
                    observed_30d_main_api_usd=self.server.observed_30d_main_api_eq(),
                )
                self._send_json(200, ladder)
            except ValueError as exc:
                self._send_json(400, {'ok': False, 'error': str(exc)})
            except Exception as exc:
                self._send_json(500, {'ok': False, 'error': str(exc)})
            return

        if path == '/api/outcomes':
            # Unlike host CLI administration, this user rating always needs Origin.
            if not self._check_origin(remote=True):
                return
            budget = self.server.budget_mod
            run_id, label, note = body.get('run_id'), body.get('label'), body.get('note', '')
            if (set(body) - {'run_id', 'label', 'note'} or not budget.valid_run_id(run_id)
                    or len(run_id) > 128 or label not in budget.OUTCOME_LABELS
                    or not isinstance(note, str) or len(note) > 240):
                self._send_json(400, {'ok': False, 'error': 'Invalid run_id, label, note or unexpected keys'})
                return
            run = next((r for r in budget.load_runs(limit=None) if r['run_id'] == run_id), None)
            if run is None:
                self._send_json(404, {'ok': False, 'error': 'Run not found'})
                return
            try:
                budget.record_outcome(run_id, label, task_id=run.get('task_id', ''), source='user', note=note)
                self._send_json(200, {'ok': True, 'run_id': run_id, 'outcome': label})
            except ValueError as exc:
                self._send_json(400, {'ok': False, 'error': str(exc)})
            return

        if path == '/api/main-outcomes':
            if not self._check_origin(remote=True):
                return
            budget = self.server.budget_mod
            conversation_id = body.get('conversation_id')
            label = body.get('label')
            note = body.get('note', '')
            rated_through = body.get('rated_through_updated_at')
            main_labels = getattr(budget, 'MAIN_OUTCOME_LABELS', ('clean', 'drifted', 'stalled', 'unrated'))
            rated_ok = True
            if rated_through is not None:
                if isinstance(rated_through, bool) or not isinstance(rated_through, (int, float)):
                    rated_ok = False
                else:
                    try:
                        rated_ok = bool(math.isfinite(rated_through)) and rated_through >= 0
                    except (OverflowError, TypeError, ValueError):
                        rated_ok = False
            if (set(body) - {'conversation_id', 'label', 'rated_through_updated_at', 'note', 'source'}
                    or not isinstance(conversation_id, str) or not conversation_id.strip()
                    or len(conversation_id) > 128 or '/' in conversation_id or '\\' in conversation_id
                    or any(ord(ch) < 32 or ord(ch) == 127 for ch in conversation_id)
                    or label not in main_labels
                    or not isinstance(note, str) or len(note) > 240
                    or not rated_ok):
                self._send_json(400, {'ok': False, 'error': 'Invalid conversation_id, label, rated_through_updated_at, note or unexpected keys'})
                return
            with self.server.write_lock:
                if not self._recheck_paired_session():
                    return
                try:
                    rec = budget.record_main_outcome(conversation_id, label, source='user',
                                                     rated_through_updated_at=rated_through, note=note)
                except PermissionError as exc:
                    self._send_json(403, {'ok': False, 'error': str(exc)})
                    return
                except ValueError as exc:
                    self._send_json(400, {'ok': False, 'error': str(exc)})
                    return
                except Exception as exc:
                    self._send_json(500, {'ok': False, 'error': str(exc)})
                    return
                self._send_json(200, {'ok': True, 'conversation_id': conversation_id, 'outcome': label, 'record': rec})
            return

        if path == '/api/workflows/verdict':
            if not self._check_origin(remote=True):
                return
            budget = self.server.budget_mod
            workflow_id = body.get('workflow_id')
            verdict = body.get('verdict')
            note = body.get('note', '')
            round_num = body.get('round_num', 1)
            review_run_id = body.get('review_run_id', '')
            artifact_run_ids = body.get('artifact_run_ids')
            if artifact_run_ids is None:
                artifact_run_ids = []
            workflow_verdicts = getattr(budget, 'WORKFLOW_VERDICTS', ('accepted', 'changes_required', 'rejected', 'inconclusive'))
            valid_wf = getattr(budget, 'valid_workflow_id', None)
            valid_rid = getattr(budget, 'valid_run_id', None)
            if (set(body) - {'workflow_id', 'round_num', 'review_run_id', 'artifact_run_ids', 'verdict', 'note', 'source'}
                    or not (callable(valid_wf) and valid_wf(workflow_id))
                    or verdict not in workflow_verdicts
                    or not isinstance(note, str) or len(note) > 240
                    or not isinstance(round_num, int) or isinstance(round_num, bool) or round_num < 1
                    or not isinstance(review_run_id, str)
                    or (review_run_id != '' and not (callable(valid_rid) and valid_rid(review_run_id)))
                    or not isinstance(artifact_run_ids, list)
                    or not all(callable(valid_rid) and valid_rid(rid) for rid in artifact_run_ids)):
                self._send_json(400, {'ok': False, 'error': 'Invalid workflow_id, round_num, review_run_id, artifact_run_ids, verdict, note or unexpected keys'})
                return
            if self.is_trusted_local:
                source = body.get('source', 'user')
                workflow_sources = getattr(budget, 'WORKFLOW_SOURCES', ('user', 'inspector', 'orchestrator'))
                if source not in workflow_sources:
                    self._send_json(400, {'ok': False, 'error': 'Invalid source'})
                    return
            else:
                source = 'user'
            with self.server.write_lock:
                if not self._recheck_paired_session():
                    return
                try:
                    rec = budget.record_workflow_verdict(workflow_id, review_run_id=review_run_id,
                                                         artifact_run_ids=list(artifact_run_ids), round_num=round_num,
                                                         verdict=verdict, source=source, note=note)
                except PermissionError as exc:
                    self._send_json(403, {'ok': False, 'error': str(exc)})
                    return
                except ValueError as exc:
                    self._send_json(400, {'ok': False, 'error': str(exc)})
                    return
                except Exception as exc:
                    self._send_json(500, {'ok': False, 'error': str(exc)})
                    return
                self._send_json(200, {'ok': True, 'workflow_id': workflow_id, 'verdict': verdict, 'record': rec})
            return

        if path == '/api/workflows/close':
            if not self._check_origin(remote=True):
                return
            budget = self.server.budget_mod
            workflow_id = body.get('workflow_id')
            closure = body.get('closure')
            note = body.get('note', '')
            workflow_closures = getattr(budget, 'WORKFLOW_CLOSURES', ('accepted', 'abandoned', 'execution_failed', 'cancelled'))
            valid_wf = getattr(budget, 'valid_workflow_id', None)
            if (set(body) - {'workflow_id', 'closure', 'note', 'source'}
                    or not (callable(valid_wf) and valid_wf(workflow_id))
                    or closure not in workflow_closures
                    or not isinstance(note, str) or len(note) > 240):
                self._send_json(400, {'ok': False, 'error': 'Invalid workflow_id, closure, note or unexpected keys'})
                return
            if self.is_trusted_local:
                source = body.get('source', 'user')
                workflow_sources = getattr(budget, 'WORKFLOW_SOURCES', ('user', 'inspector', 'orchestrator'))
                if source not in workflow_sources:
                    self._send_json(400, {'ok': False, 'error': 'Invalid source'})
                    return
            else:
                source = 'user'
            with self.server.write_lock:
                if not self._recheck_paired_session():
                    return
                try:
                    rec = budget.record_workflow_close(workflow_id, closure=closure, source=source, note=note)
                except PermissionError as exc:
                    self._send_json(403, {'ok': False, 'error': str(exc)})
                    return
                except ValueError as exc:
                    self._send_json(400, {'ok': False, 'error': str(exc)})
                    return
                except Exception as exc:
                    self._send_json(500, {'ok': False, 'error': str(exc)})
                    return
                self._send_json(200, {'ok': True, 'workflow_id': workflow_id, 'closure': closure, 'record': rec})
            return

        if path == "/api/fx/refresh":
            try:
                fx = self.server.get_live_fx(refresh=True)
                self._send_json(200, {"ok": True, "fx": fx})
            except Exception as exc:
                self._send_json(502, {"ok": False, "error": str(exc)})
            return

        if path == "/api/budget/wake":
            pool = body.get("pool") if isinstance(body, dict) else None
            if set(body) - {"pool"} or pool not in ("agy", "agy-3p"):
                self._send_json(400, {"ok": False, "error": "pool must be 'agy' or 'agy-3p'"})
                return
            wake_fn = getattr(self.server.budget_mod, "wake_agy_pool", None)
            if not callable(wake_fn):
                self._send_json(501, {"ok": False, "error": "Budget wake support is unavailable"})
                return
            try:
                with self.server.refresh_lock:
                    result = wake_fn(pool)
                if not isinstance(result, dict) or not result.get("ok"):
                    self.server.clear_response_cache()
                    self._send_json(400, result if isinstance(result, dict)
                                    else {"ok": False, "error": "Budget wake failed"})
                    return
                self.server.clear_response_cache()
                ov = self.server.overview()
                self._send_json(200, dict(result, budget=ov.get("budget"), wake=result))
            except Exception as exc:
                self._send_json(500, {"ok": False, "error": str(exc)})
            return

        if path == "/api/budget/refresh":
            try:
                self.server.refresh_budget()
                ov = self.server.overview()
                self._send_json(200, {"ok": True, "budget": ov["budget"]})
            except Exception as exc:
                self._send_json(500, {"ok": False, "error": str(exc)})
            return

        if path == "/api/budget/extra-reset":
            pool = body.get("pool")
            action = body.get("action", "set")
            if (set(body) - {"pool", "action", "hours", "extra_reset_at", "note"}
                    or not isinstance(pool, str)
                    or re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,31}", pool) is None
                    or action not in ("set", "clear")):
                self._send_json(400, {"ok": False, "error": "Invalid pool, action or unexpected keys"})
                return
            reset_at, note = None, ""
            if action == "set":
                now = time.time()
                if ("hours" in body) == ("extra_reset_at" in body):
                    self._send_json(400, {"ok": False, "error": "Provide exactly one of hours or extra_reset_at"})
                    return
                value = body.get("hours") if "hours" in body else body["extra_reset_at"]
                lower, upper = (0, 336) if "hours" in body else (now, now + 14 * 86400)
                if (isinstance(value, bool) or not isinstance(value, (int, float))
                        or not lower < value <= upper or not math.isfinite(value)):
                    self._send_json(400, {"ok": False, "error": "Reset must be in the future and within 14 days"})
                    return
                reset_at = now + value * 3600 if "hours" in body else value
                note = body.get("note", "")
                if not isinstance(note, str) or len(note) > 80:
                    self._send_json(400, {"ok": False, "error": "note must be a string of at most 80 characters"})
                    return
                note = "".join(ch for ch in note if ch.isprintable()).strip()[:80]
            elif set(body) - {"pool", "action"}:
                self._send_json(400, {"ok": False, "error": "clear accepts only pool and action"})
                return
            method = "set_extra_reset" if action == "set" else "clear_extra_reset"
            if not callable(getattr(self.server.budget_mod, method, None)):
                self._send_json(501, {"ok": False, "error": "Extra reset support is unavailable"})
                return
            with self.server.write_lock:
                if not self._recheck_paired_session():
                    return
                try:
                    if action == "set":
                        saved = self.server.budget_mod.set_extra_reset(pool, reset_at, note=note)
                        if isinstance(saved, dict) and isinstance(saved.get("extra_reset_note"), str):
                            note = saved["extra_reset_note"]
                    else:
                        self.server.budget_mod.clear_extra_reset(pool)
                    self._send_json(200, {"ok": True, "pool": pool, "extra_reset_at": reset_at,
                                          "extra_reset_note": note, "budget": self.server.overview()["budget"]})
                except PermissionError as exc:
                    self._send_json(403, {"ok": False, "error": str(exc)})
                except ValueError as exc:
                    self._send_json(400, {"ok": False, "error": str(exc)})
                except Exception as exc:
                    self._send_json(500, {"ok": False, "error": str(exc)})
            return

        if path == "/api/budget/window-mode":
            pool = body.get("pool") if isinstance(body, dict) else None
            if (not isinstance(body, dict) or set(body) != {"pool", "no_5h_window"}
                    or not isinstance(pool, str)
                    or re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,31}", pool) is None
                    or not isinstance(body.get("no_5h_window"), bool)):
                self._send_json(400, {"ok": False, "error": "Expected pool and boolean no_5h_window"})
                return
            with self.server.write_lock:
                if not self._recheck_paired_session():
                    return
                try:
                    self.server.budget_mod.set_override(pool, no_5h_window=body["no_5h_window"])
                    self._send_json(200, {"ok": True, "pool": pool,
                                          "no_5h_window": body["no_5h_window"],
                                          "budget": self.server.overview()["budget"]})
                except PermissionError as exc:
                    self._send_json(403, {"ok": False, "error": str(exc)})
                except ValueError as exc:
                    self._send_json(400, {"ok": False, "error": str(exc)})
                except Exception as exc:
                    self._send_json(500, {"ok": False, "error": str(exc)})
            return

        if path == "/api/gate":
            self._handle_post_gate(body)
            return

        if path in ("/api/agents/discover", "/api/discover"):
            try:
                raw_harnesses = body.get("harnesses") if isinstance(body, dict) else None
                if raw_harnesses is not None and not isinstance(raw_harnesses, list):
                    self._send_json(400, {"ok": False, "error": "harnesses must be a list of harness names"})
                    return
                recheck = bool(body.get("recheck_disabled")) if isinstance(body, dict) else False
                # The live disabled-pool probe is browser-reachable, so it always needs an Origin.
                if recheck and not self._check_origin(remote=True):
                    return
                self._send_json(200, self.server.discover_payload(
                    refresh=True, harnesses=raw_harnesses, recheck_disabled=recheck))
            except Exception as exc:
                self._send_json(500, {"ok": False, "error": str(exc)})
            return

        if path in ("/api/agents/disable-pool", "/api/agents/enable-pool"):
            enabling = path == "/api/agents/enable-pool"
            pool = body.get("pool") if isinstance(body, dict) else None
            if (set(body) - {"pool"} or not isinstance(pool, str)
                    or re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", pool) is None):
                self._send_json(400, {"ok": False, "error": "Invalid pool"})
                return
            if not (self.is_local_client or self.device is not None):
                self._send_json(403, {"ok": False, "error": "Agent pool management requires a local or paired session"})
                return
            reg_mod = self.server.reg_mod
            with self.server.write_lock:
                if not self._recheck_paired_session():
                    return
                write_path = reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY")
                read_path = reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True)
                try:
                    data = copy.deepcopy(reg_mod.load_registry(read_path))
                except Exception as exc:
                    self._send_json(400, {"ok": False, "error": f"Cannot load registry: {exc}"})
                    return
                agents = data.get("agents") if isinstance(data, dict) else None
                matched = [
                    aid for aid, spec in (agents.items() if isinstance(agents, dict) else [])
                    if isinstance(spec, dict) and str(spec.get("pool") or "").strip().lower() == pool
                ]
                if not matched:
                    self._send_json(404, {"ok": False, "error": f"Pool '{pool}' has no registered agents"})
                    return
                for aid in matched:
                    agents[aid]["enabled"] = enabling
                try:
                    reg_mod.save_registry(data, write_path)
                except Exception as exc:
                    self._send_json(500, {"ok": False, "error": f"Cannot save registry: {exc}"})
                    return
            self.server.clear_response_cache()
            self._send_json(200, {
                "ok": True,
                "pool": pool,
                ("enabled" if enabling else "disabled"): sorted(matched),
                ("enabled_count" if enabling else "disabled_count"): len(matched),
            })
            return

        if self.command == 'PUT' and path.startswith('/api/agents/'):
            aid = urllib.parse.unquote(path[len('/api/agents/'):]).strip().lower()
            if 'id' in body and body['id'] != aid:
                self._send_json(400, {'ok': False, 'error': 'Agent id must match the URL'})
                return
            self._handle_post_agent(dict(body, id=aid))
            return
        if path == "/api/agents":
            self._handle_post_agent(body)
            return

        if path == "/api/workers/kill":
            self._handle_kill_worker(body)
            return

        self._send_json(404, {"ok": False, "error": f"Unknown endpoint: {path}"})

    do_PUT = do_POST

    @_json_errors
    def do_DELETE(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        if not self._authorize(path):
            return
        self._mutating = True
        for collection in ('roles', 'specialties'):
            prefix = '/api/routing/' + collection + '/'
            if path.startswith(prefix):
                self._handle_routing_catalog(collection, urllib.parse.unquote(path[len(prefix):]))
                return
        if path.startswith("/api/agents/"):
            aid = urllib.parse.unquote(path[len("/api/agents/"):]).strip().lower()
            self._handle_delete_agent(aid)
            return
        self._send_json(404, {"ok": False, "error": f"Unknown endpoint: {path}"})

    def _handle_benchmark_get(self, path: str, query: str) -> None:
        """Cache-only leaderboard position and same-thinking comparison; never touches the network."""
        bench = self.server.bench_mod
        try:
            # Strict decoding: invalid UTF-8 raises instead of turning into replacement characters.
            qs = urllib.parse.parse_qs(query, keep_blank_values=True, errors='strict')

            def text(key):
                value = qs[key][0] if key in qs else None
                if value is not None and len(value) > 200:
                    raise ValueError(f'{key} must be at most 200 characters')
                return value

            if path == '/api/benchmarks/compare':
                thinking = bench._clean_thinking(text('thinking'))
                if thinking is None:
                    raise ValueError('thinking is required')
                pack_version = text('pack_version') or None
                compare = getattr(bench, 'compare_same_thinking', None)
                if not callable(compare):
                    payload = dict(ok=True, available=False, thinking=thinking, rows=[])
                else:
                    result = compare(thinking, pack_version=pack_version)
                    result = result if isinstance(result, dict) else {'rows': result}
                    payload = dict({'available': True, 'thinking': thinking}, **dict(result, ok=True))
            else:
                source = qs['source'][0] if 'source' in qs else 'tbench'
                if source not in self.server.feeds_mod.SOURCES:
                    raise ValueError('source must be one of: ' + ', '.join(self.server.feeds_mod.SOURCES))
                aid = bench.validate_agent_id(qs['agent'][0]) if 'agent' in qs else None
                payload = self.server.benchmark_position_payload(
                    source, agent_id=aid, model=text('model'), row_key=text('row_key'))
        except LookupError as exc:
            self._send_raw_json(404, {'ok': False, 'error': str(exc)})
            return
        except ValueError as exc:
            self._send_raw_json(400, {'ok': False, 'error': str(exc)})
            return
        self._send_raw_json(200, payload)

    def _validate_canonical_agent(self, body: Dict[str, Any]) -> Optional[str]:
        """Registered canonical agent id; None after replying 404, ValueError for any alias or case mismatch."""
        aid = self.server.bench_mod.validate_agent_id(body.get('agent_id'))
        reg = self.server.reg_mod
        data = reg.load_registry(reg._config_path('agents.json', 'AGY_AGENTS_REGISTRY', fallback=True))
        agents = data.get('agents') or {}
        if aid not in agents:
            if aid.lower() in agents:
                raise ValueError('Agent id resolves to a different canonical agent')
            self._send_raw_json(404, {'ok': False, 'error': 'Agent not found'})
            return None
        # Use the registry's pure lookup (including dynamic gpt/kimi aliases), not CLI preflight.
        try:
            canonical = reg._lookup_agent(data, aid)[0]
        except reg.RegistryError as exc:
            raise ValueError('Cannot resolve canonical agent id') from exc
        if canonical != aid:
            raise ValueError('Agent id resolves to a different canonical agent')
        return aid

    def _benchmark_ref_fields(self, body: Dict[str, Any]) -> Dict[str, Any]:
        """Validated leaderboard-row binding (everything except agent_id)."""
        feeds = self.server.feeds_mod
        fields = {}
        for key in ('source', 'snapshot_id', 'row_key', 'model_label', 'effort', 'harness'):
            value = body.get(key)
            if not isinstance(value, str):
                raise ValueError(f'{key} must be a string')
            try:
                value.encode('utf-8')
            except UnicodeEncodeError as exc:
                raise ValueError(f'{key} must be valid UTF-8') from exc
            if not value.strip() or len(value) > 200 or not value.isprintable():
                raise ValueError(f'{key} must be 1..200 printable characters on one line')
            fields[key] = value
        if fields['source'] not in feeds.SOURCES:
            raise ValueError('source must be one of: ' + ', '.join(feeds.SOURCES))
        if not feeds._valid_snapshot_id(fields['snapshot_id'], fields['source']):
            raise ValueError('snapshot_id is not a valid snapshot of this source')
        for key, optional, upper in (('score', False, 100.0), ('ci95', True, math.inf)):
            value = body.get(key)
            if optional and (value is None or value == ''):
                fields[key] = None
            elif (isinstance(value, bool) or not isinstance(value, (int, float))
                  or not math.isfinite(value) or not 0 <= value <= upper):
                raise ValueError(f'{key} must be a finite number' + (' from 0 to 100' if key == 'score' else ' >= 0'))
            else:
                fields[key] = float(value)
        if body.get('match') not in ('exact', 'alias', 'confirmed'):
            raise ValueError('match must be exact, alias or confirmed')
        fields['match'] = body['match']
        return fields

    def _handle_benchmark_post(self, path: str, body: Dict[str, Any]) -> None:
        kind = path.rsplit('/', 1)[1]
        hint = kind == 'hint'
        allowed = {'hint': {'agent_id', 'source', 'coding_score', 'tps', 'ttft_s', 'note'},
                   'run': {'agent_id', 'tiers', 'thinking', 'thinkings', 'timeout'},
                   'fetch': {'source', 'force'},
                   'ref': {'agent_id', 'source', 'snapshot_id', 'row_key', 'model_label', 'effort', 'harness',
                           'score', 'ci95', 'match'}}[kind]
        bench = self.server.bench_mod
        try:
            if set(body) - allowed:
                raise ValueError('Unknown benchmark fields')
            if kind == 'fetch':
                source, force = body.get('source', 'all'), body.get('force', False)
                valid_sources = self.server.feeds_mod.SOURCES + ('all',)
                if source not in valid_sources:
                    raise ValueError('source must be one of: ' + ', '.join(valid_sources))
                if not isinstance(force, bool):
                    raise ValueError('force must be a boolean')
                # Slow external HTTP: hold no server lock; the feed cache does its own locking.
                result = self.server.bench_fetch_fn(source, force=force)
                matched = self.server.match_unrated_feeds(sources=None if source == 'all' else (source,))
                self._send_raw_json(200, dict(ok=bool(result.get('ok')), source=source, result=result,
                                              feeds=self.server.feeds_mod.feeds_summary(),
                                              new_model_matches=matched))
                return
            aid = self._validate_canonical_agent(body)
            if aid is None:
                return
            if kind == 'ref':
                fields = self._benchmark_ref_fields(body)
                if not callable(self.server.bench_ref_fn):
                    self._send_raw_json(501, {'ok': False, 'error': 'Benchmark reference support is unavailable'})
                    return
                rec = self.server.bench_ref_fn(aid, **fields)
                self.server.clear_response_cache()
                self._send_raw_json(200, dict(ok=True, record=rec, status=bench.collect_status(agent=aid)))
                return
            if hint:
                source, note = body.get('source'), body.get('note', '')
                if not isinstance(source, str) or not isinstance(note, str):
                    raise ValueError('source and note must be strings')
                try:
                    source.encode('utf-8')
                    note.encode('utf-8')
                except UnicodeEncodeError as exc:
                    raise ValueError('source and note must be valid UTF-8') from exc
                if not source.strip() or len(source.strip()) > 200 or any(ord(ch) < 32 for ch in source.strip()):
                    raise ValueError('source must be 1..200 printable characters on one line')
                values = {}
                for key in ('coding_score', 'tps', 'ttft_s'):
                    value = body.get(key)
                    if value is None or value == '':
                        values[key] = None
                    elif (isinstance(value, bool) or not isinstance(value, (int, float))
                          or not math.isfinite(value) or value < 0):
                        raise ValueError(f'{key} must be a finite non-negative number')
                    else:
                        values[key] = float(value)
                rec = self.server.bench_hint_fn(aid, source=source, note=note, **values)
                self.server.clear_response_cache()
                self._send_raw_json(200, dict(ok=True, record=rec, status=bench.collect_status(agent=aid)))
            else:
                tiers = body.get('tiers')
                selected = bench.normalize_tiers(tiers if tiers is not None else ['L0', 'L1', 'L2'])
                thinking = body.get('thinking')
                thinking = None if thinking is None or thinking == '' else bench._clean_thinking(thinking)
                thinkings = body.get('thinkings')
                if thinkings is not None:
                    if thinking is not None:
                        raise ValueError('Use either thinking or thinkings, not both')
                    if (not isinstance(thinkings, list) or not 1 <= len(thinkings) <= 3
                            or not all(isinstance(level, str) for level in thinkings)):
                        raise ValueError('thinkings must be a list of 1 to 3 thinking levels')
                    thinkings = [bench._clean_thinking(level) for level in thinkings]
                    if len(set(thinkings)) != len(thinkings):
                        raise ValueError('thinkings must be unique')
                timeout = body.get('timeout')
                if isinstance(timeout, bool):
                    raise ValueError('timeout must be a number')
                timeout = None if timeout is None or timeout == '' else bench._clean_timeout(timeout)
                code, payload = self.server.start_benchmark_job(
                    aid, selected, thinking=thinking, timeout=timeout, thinkings=thinkings)
                self._send_raw_json(code, payload)
        except (ValueError, OverflowError) as exc:
            self._send_raw_json(400, {'ok': False, 'error': str(exc)})

    def _handle_frontier_run_post(self, body: Dict[str, Any]) -> None:
        bench = self.server.bench_mod
        try:
            if set(body) - {'agent_id', 'probe_ids', 'thinking', 'thinkings', 'timeout'}:
                raise ValueError('Unknown frontier fields')
            aid = self._validate_canonical_agent(body)
            if aid is None:
                return
            probe_ids = body.get('probe_ids')
            if (not isinstance(probe_ids, list) or not probe_ids
                    or not all(isinstance(pid, str) for pid in probe_ids)):
                raise ValueError('probe_ids must be a non-empty list of probe ids')
            if len(set(probe_ids)) != len(probe_ids):
                raise ValueError('probe_ids must be unique')
            valid = {p['id'] for p in self.server.frontier_mod.list_probes()['probes']}
            if any(pid not in valid for pid in probe_ids):
                raise ValueError('Unknown frontier probe; expected one of: ' + ', '.join(sorted(valid)))
            thinking = body.get('thinking')
            thinking = None if thinking is None or thinking == '' else bench._clean_thinking(thinking)
            thinkings = body.get('thinkings')
            if thinkings is not None:
                if thinking is not None:
                    raise ValueError('Use either thinking or thinkings, not both')
                if (not isinstance(thinkings, list) or not 1 <= len(thinkings) <= 3
                        or not all(isinstance(level, str) for level in thinkings)):
                    raise ValueError('thinkings must be a list of 1 to 3 thinking levels')
                thinkings = [bench._clean_thinking(level) for level in thinkings]
                if len(set(thinkings)) != len(thinkings):
                    raise ValueError('thinkings must be unique')
            timeout = body.get('timeout')
            if timeout is not None and timeout != '':
                if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
                        or not math.isfinite(timeout) or not 30 <= timeout <= 1200):
                    raise ValueError('timeout must be a finite number between 30 and 1200 seconds')
                timeout = float(timeout)
            else:
                timeout = None
            code, payload = self.server.start_frontier_job(
                aid, probe_ids, thinking=thinking, timeout=timeout, thinkings=thinkings)
            self._send_raw_json(code, payload)
        except (ValueError, OverflowError) as exc:
            self._send_raw_json(400, {'ok': False, 'error': str(exc)})

    def _handle_routing_catalog(self, collection: str, item_id: str, spec=None) -> None:
        routing_mod = self.server.routing_mod
        kind = 'role' if collection == 'roles' else 'specialty'
        deleting = self.command == 'DELETE'
        with self.server.write_lock:
            try:
                if deleting:
                    saved = getattr(routing_mod, 'delete_custom_' + kind)(item_id, reg_mod=self.server.reg_mod)
                else:
                    saved = getattr(routing_mod, 'save_custom_' + kind)(item_id, spec, reg_mod=self.server.reg_mod)
            except routing_mod.PolicyNotFound as exc:
                self._send_json(404, {'ok': False, 'error': str(exc)})
                return
            except ValueError as exc:
                self._send_json(400, {'ok': False, 'error': str(exc)})
                return
            try:
                routing = routing_mod.evaluate_routing(
                    self.server.budget_mod, self.server.reg_mod, live_fx=self.server.get_live_fx(),
                    observed_30d_api_usd=self.server.observed_30d_api_eq(),
                    observed_30d_main_api_usd=self.server.observed_30d_main_api_eq())
                key = 'deleted' if deleting else kind + '_id'
                self._send_json(200, {'ok': True, key: item_id, 'policy': saved, 'routing': routing})
            except Exception as exc:
                self._send_json(500, {'ok': False, 'error': str(exc)})

    def _handle_taxonomy_proposal(self, path: str, body: Dict[str, Any]) -> None:
        routing_mod = self.server.routing_mod
        kind, item_id = body.get('kind'), body.get('id')
        with self.server.write_lock:
            if not self._recheck_paired_session():
                return
            try:
                if path.endswith('/approve'):
                    saved, approved = routing_mod.approve_taxonomy_proposal(
                        kind, item_id, spec_override=body.get('spec'), reg_mod=self.server.reg_mod)
                    response = dict(ok=True, approved=approved, policy=saved)
                elif path.endswith('/dismiss'):
                    response = dict(ok=True, dismissed=routing_mod.dismiss_taxonomy_proposal(kind, item_id))
                else:
                    proposal = routing_mod.propose_taxonomy_item(
                        kind, item_id, body.get('spec'), reason=body.get('reason', ''),
                        source=body.get('source', 'agent'), sample_count=body.get('sample_count', 1),
                        reg_mod=self.server.reg_mod)
                    response = dict(ok=True, proposal=proposal)
            except routing_mod.PolicyNotFound as exc:
                self._send_json(404, dict(ok=False, error=str(exc)))
                return
            except ValueError as exc:
                self._send_json(400, dict(ok=False, error=str(exc)))
                return
            try:
                response['routing'] = routing_mod.evaluate_routing(
                    self.server.budget_mod, self.server.reg_mod, live_fx=self.server.get_live_fx(),
                    observed_30d_api_usd=self.server.observed_30d_api_eq(),
                    observed_30d_main_api_usd=self.server.observed_30d_main_api_eq())
                self._send_json(200, response)
            except Exception as exc:
                self._send_json(500, dict(ok=False, error=str(exc)))

    def _handle_post_gate(self, body: Dict[str, Any]) -> None:
        gate_mod = self.server.gate_mod
        action = str(body.get("action") or "").strip().lower()
        cfg_path = gate_mod._config_path("english-gate.json", "AGY_FLEET_CONFIG")
        now = time.time()

        with self.server.write_lock:
            # Recheck after any wait for another writer; a paired device may have been revoked.
            if not self._recheck_paired_session():
                return
            cfg = gate_mod.load_config(cfg_path, now=now)
            if action == "set_gate":
                if isinstance(body.get("enabled"), bool):
                    cfg["enabled"] = body["enabled"]
                    cfg["override"] = None
                if isinstance(body.get("doc_enabled"), bool):
                    cfg["doc_enabled"] = body["doc_enabled"]
                if isinstance(body.get("agent_enabled"), bool):
                    cfg["agent_enabled"] = body["agent_enabled"]
                if body.get("cjk_policy") in ("ask", "auto", "deny"):
                    cfg["cjk_policy"] = body["cjk_policy"]
                    cfg["override"] = None
                gate_mod.save_config(cfg, cfg_path)
                self._send_json(200, {"ok": True, "gate": _gate_payload(gate_mod, cfg, now=now)})
                return

            if action == "set_check":
                raw = body.get("interval")
                if raw in ("default", None, ""):
                    cfg["check_interval_sec"] = None
                elif raw in ("off", 0, "0"):
                    cfg["check_interval_sec"] = 0
                else:
                    try:
                        val = int(raw)
                    except (TypeError, ValueError):
                        self._send_json(400, {"ok": False, "error": "interval must be default, off, or integer 10..600"})
                        return
                    if val < 10 or val > 600:
                        self._send_json(400, {"ok": False, "error": "interval must be between 10 and 600 seconds"})
                        return
                    cfg["check_interval_sec"] = val
                gate_mod.save_config(cfg, cfg_path)
                self._send_json(200, {"ok": True, "gate": _gate_payload(gate_mod, cfg, now=now)})
                return

            if action == "set_only":
                clear_sessions = body.get("clear_sessions", False)
                if not isinstance(clear_sessions, bool):
                    self._send_json(400, {"ok": False, "error": "clear_sessions must be a boolean"})
                    return
                raw_mode = body.get("mode")
                if raw_mode is None:
                    mode_val = "only"
                elif isinstance(raw_mode, str) and raw_mode in ("only", "exclude"):
                    mode_val = raw_mode
                else:
                    self._send_json(400, {"ok": False, "error": "mode must be 'only' or 'exclude'"})
                    return
                raw_agents = body.get("agents")
                if not raw_agents or raw_agents == "off":
                    cfg["only_agents"] = None
                else:
                    toks = [str(x) for x in raw_agents] if isinstance(raw_agents, list) else [str(raw_agents)]
                    valid, unknown = gate_mod.normalize_agent_list(toks)
                    if unknown or not valid:
                        self._send_json(400, {"ok": False, "error": f"Unknown agent/pool: {', '.join(unknown) or 'empty'}"})
                        return
                    dur_s = str(body.get("duration") or "").strip()
                    exp: Optional[float] = None
                    if dur_s:
                        exp = gate_mod.parse_expiry_timestamp(dur_s, now)
                        if exp is None:
                            self._send_json(400, {"ok": False, "error": f"Invalid duration '{dur_s}'"})
                            return
                    cfg["only_agents"] = {"agents": valid, "expires_at": exp, "mode": mode_val}
                if clear_sessions:
                    cfg["session_only"] = {}
                gate_mod.save_config(cfg, cfg_path)
                self._send_json(200, {"ok": True, "gate": _gate_payload(gate_mod, cfg, now=now)})
                return

            if action == "clear_session_only":
                raw_all = body.get("all", False)
                raw_conv = body.get("conv_id")
                if not isinstance(raw_all, bool):
                    self._send_json(400, {"ok": False, "error": "'all' must be a boolean"})
                    return
                if raw_conv is not None and not isinstance(raw_conv, str):
                    self._send_json(400, {"ok": False, "error": "'conv_id' must be a string"})
                    return
                conv_id = raw_conv.strip() if isinstance(raw_conv, str) else ""
                if raw_all and raw_conv is not None:
                    self._send_json(400, {"ok": False, "error": "Pass either 'all' or 'conv_id', not both"})
                    return
                if raw_all:
                    cfg["session_only"] = {}
                elif conv_id:
                    session_only = cfg.setdefault("session_only", {})
                    if not isinstance(session_only, dict):
                        session_only = {}
                        cfg["session_only"] = session_only
                    # Exact key wins (preserves intentionally padded ids); else fall back to the trimmed id.
                    if raw_conv in session_only:
                        session_only.pop(raw_conv, None)
                    else:
                        session_only.pop(conv_id, None)
                else:
                    self._send_json(400, {"ok": False, "error": "Pass 'all': true or a non-empty 'conv_id'"})
                    return
                gate_mod.save_config(cfg, cfg_path)
                self._send_json(200, {"ok": True, "gate": _gate_payload(gate_mod, cfg, now=now)})
                return

        self._send_json(400, {"ok": False, "error": f"Unknown gate action '{action}'"})

    def _handle_post_agent(self, body: Dict[str, Any]) -> None:
        reg_mod = self.server.reg_mod
        routing_mod = self.server.routing_mod
        has_profile = 'profile' in body
        if has_profile and not self.is_trusted_local:
            self._send_json(403, {'ok': False, 'error': 'Agent baseline editing is only available on the local host.'})
            return
        aid = str(body.get("id") or "").strip().lower()
        if not aid or any(ch.isspace() or ch in "/:\\" for ch in aid):
            self._send_json(400, {"ok": False, "error": "Invalid agent id"})
            return

        levels = body.get("thinking_levels")
        if isinstance(levels, str):
            levels = [x.strip().lower() for x in levels.split(",") if x.strip()]
        elif isinstance(levels, list):
            levels = [str(x).strip().lower() for x in levels if str(x).strip()]
        else:
            levels = []

        aliases_in = body.get("aliases")
        if isinstance(aliases_in, str):
            aliases_list = [x.strip().lower() for x in aliases_in.split(",") if x.strip()]
        elif isinstance(aliases_in, list):
            aliases_list = [str(x).strip().lower() for x in aliases_in if str(x).strip()]
        else:
            aliases_list = []

        try:
            bw = float(body.get("burn_weight", 1.0))
        except (TypeError, ValueError, OverflowError):
            bw = float('nan')
        if not math.isfinite(bw) or bw <= 0:
            self._send_json(400, {"ok": False, "error": "burn_weight must be a positive number"})
            return
        if not isinstance(body.get('in_roster', True), bool):
            self._send_json(400, {"ok": False, "error": "in_roster must be a boolean"})
            return

        entry = {
            "route": str(body.get("route") or "").strip(),
            "model": str(body.get("model") or "").strip(),
            "pool": str(body.get("pool") or "").strip().lower(),
            "thinking_levels": levels,
            "default_thinking": str(body.get("default_thinking") or "").strip().lower(),
            "fast_thinking": str(body.get("fast_thinking") or "").strip().lower(),
            "burn_weight": bw,
            "description": str(body.get("description") or "").strip(),
        }

        with self.server.write_lock:
            if not self._recheck_paired_session():
                return
            write_path = reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY")
            read_path = reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True)
            data = json.loads(json.dumps(reg_mod.load_registry(read_path)))
            pre_data = copy.deepcopy(data)
            if has_profile:
                try:
                    policy = routing_mod.load_policy(reg_mod, registry=data)
                    # normalize_agent_profile canonicalizes; the policy validator
                    # supplies strict types, tier ranges and contextual taxonomy checks.
                    routing_mod._validate_patch({'agent_profiles': {aid: body['profile']}}, data, context=policy)
                    profile = routing_mod.normalize_agent_profile(body['profile']) if body['profile'] is not None else None
                except (ValueError, TypeError) as exc:
                    self._send_json(400, {'ok': False, 'error': str(exc)})
                    return
            prev_entry = data.setdefault("agents", {}).get(aid)
            # An unrelated edit must never silently re-enable a disabled agent.
            if isinstance(body.get("enabled"), bool):
                entry["enabled"] = body["enabled"]
            elif isinstance(prev_entry, dict) and "enabled" in prev_entry:
                entry["enabled"] = prev_entry["enabled"]
            data["agents"][aid] = entry

            # Replace aliases previously owned by aid, then apply new list
            amap = data.setdefault("aliases", {})
            for k in [k for k, v in amap.items() if v == aid]:
                del amap[k]
            for al in aliases_list:
                if al != aid:
                    amap[al] = aid

            roster = data.setdefault("roster_order", [])
            in_roster = body.get("in_roster", True)
            if in_roster and aid not in roster:
                roster.append(aid)
            elif not in_roster and aid in roster:
                roster.remove(aid)

            errs = reg_mod.validate_registry(data, check_english=True)
            if errs:
                self._send_json(400, {"ok": False, "errors": errs, "error": "; ".join(errs)})
                return

            try:
                policy = routing_mod.load_policy(reg_mod, registry=data)
                prospective = _merge_policy_patch(routing_mod, policy,
                    {'agent_profiles': {aid: profile}} if has_profile else {})
                # The request's own profile was strictly checked above. Like save_policy's
                # full-policy pass, tolerate other agents' persisted taxonomy-churn roles {}.
                try:
                    routing_mod._validate_patch(prospective, data, context=policy, allow_empty_roles=True)
                except (ValueError, TypeError) as exc:
                    # Pre-existing stale references (pins/time windows of deleted agents)
                    # must not block unrelated agent CRUD: reject only new errors.
                    # Validate the baseline against pre_data so removing a pinned level
                    # or target is a NEW error, never mistaken for pre-existing churn.
                    baseline_error = None
                    try:
                        routing_mod._validate_patch(policy, registry=pre_data, context=policy, allow_empty_roles=True)
                    except (ValueError, TypeError) as base_exc:
                        baseline_error = str(base_exc)
                    if baseline_error is None or str(exc) != baseline_error:
                        raise
            except (ValueError, TypeError) as exc:
                self._send_json(400, {'ok': False, 'error': str(exc)})
                return
            original, original_mode = None, 0o600
            if has_profile:
                try:
                    with open(write_path, 'rb') as stream:
                        original = stream.read()
                        original_mode = stat.S_IMODE(os.fstat(stream.fileno()).st_mode)
                except FileNotFoundError:
                    pass
            reg_mod.save_registry(data, write_path)
            baseline = None
            if has_profile:
                try:
                    routing_mod.save_policy({'agent_profiles': {aid: profile}}, reg_mod=reg_mod)
                except Exception as exc:
                    if original is None:
                        os.unlink(write_path)
                    else:
                        _atomic_write_bytes(write_path, original, original_mode)
                    self._send_json(400 if isinstance(exc, ValueError) else 500,
                                    {'ok': False, 'error': 'Agent profile save failed; registry changes rolled back.'})
                    return
                baseline = routing_mod.agent_baseline_preview(aid, reg_mod=reg_mod)
            synced = False
            try:
                rules_md = os.path.join(PLUGIN_ROOT, "rules", "AGENTS.md")
                if os.path.isfile(rules_md):
                    reg_mod.sync_gemini_md(data, rules_md)
                    synced = True
            except Exception:
                synced = False

        response = {"ok": True, "agent_id": aid, "synced": synced}
        if has_profile:
            response['baseline'] = baseline
        self._send_json(200, response)

    def _handle_delete_agent(self, aid: str) -> None:
        if not aid or aid in (".", "..") or any(ch.isspace() or ch in "/:\\" for ch in aid):
            self._send_json(400, {"ok": False, "error": "Invalid agent id"})
            return
        reg_mod = self.server.reg_mod
        with self.server.write_lock:
            if not self._recheck_paired_session():
                return
            write_path = reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY")
            read_path = reg_mod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True)
            data = json.loads(json.dumps(reg_mod.load_registry(read_path)))
            agents = data.get("agents") or {}
            if aid not in agents:
                self._send_json(404, {"ok": False, "error": f"Agent '{aid}' not found"})
                return
            if len(agents) <= 1:
                self._send_json(400, {"ok": False, "error": "Cannot delete the last remaining agent"})
                return
            del agents[aid]
            amap = data.get("aliases") or {}
            for k in [k for k, v in amap.items() if v == aid]:
                del amap[k]
            roster = data.get("roster_order") or []
            if aid in roster:
                roster.remove(aid)
            errs = reg_mod.validate_registry(data, check_english=True)
            if errs:
                self._send_json(400, {"ok": False, "errors": errs, "error": "; ".join(errs)})
                return
            remove_policy_profile = False
            if self.is_trusted_local:
                policy = self.server.routing_mod.load_policy(reg_mod)
                remove_policy_profile = aid in (policy.get('agent_profiles') or {})
            original, original_mode = None, 0o600
            if remove_policy_profile:
                try:
                    with open(write_path, 'rb') as stream:
                        original = stream.read()
                        original_mode = stat.S_IMODE(os.fstat(stream.fileno()).st_mode)
                except FileNotFoundError:
                    pass
            reg_mod.save_registry(data, write_path)
            if remove_policy_profile:
                try:
                    self.server.routing_mod.save_policy({'agent_profiles': {aid: None}}, reg_mod=reg_mod)
                except Exception:
                    if original is None:
                        if os.path.exists(write_path):
                            os.unlink(write_path)
                    else:
                        _atomic_write_bytes(write_path, original, original_mode)
                    self._send_json(500, {'ok': False, 'error': 'Agent policy cleanup failed; registry deletion rolled back.'})
                    return
            synced = False
            try:
                rules_md = os.path.join(PLUGIN_ROOT, "rules", "AGENTS.md")
                if os.path.isfile(rules_md):
                    reg_mod.sync_gemini_md(data, rules_md)
                    synced = True
            except Exception:
                synced = False
        self._send_json(200, {"ok": True, "deleted": aid, "synced": synced})

    def _handle_kill_worker(self, body: Dict[str, Any]) -> None:
        raw_pid = body.get("runner_pid")
        if not isinstance(raw_pid, int) or isinstance(raw_pid, bool) or raw_pid <= 1:
            self._send_json(400, {"ok": False, "error": "Valid integer runner_pid required"})
            return
        status_dir = _workers_dir()
        st_file = os.path.join(status_dir, f"{raw_pid}.json")
        if os.path.dirname(os.path.realpath(st_file)) != os.path.realpath(status_dir):
            self._send_json(400, {"ok": False, "error": "Worker snapshot is outside the status directory"})
            return
        # Open via O_NOFOLLOW so a symlink cannot escape the status dir.
        try:
            snap_fd = (fleet_compat.open_regular_nofollow(st_file, nonblock=True)
                       if fleet_compat.IS_WINDOWS else
                       os.open(st_file, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)))
        except FileNotFoundError:
            self._send_json(404, {"ok": False, "error": f"No active worker snapshot for PID {raw_pid}"})
            return
        except OSError:
            self._send_json(400, {"ok": False, "error": "Worker snapshot is not a regular file"})
            return
        try:
            if not stat.S_ISREG(os.fstat(snap_fd).st_mode):
                self._send_json(400, {"ok": False, "error": "Worker snapshot is not a regular file"})
                return
            with os.fdopen(snap_fd, "r", encoding="utf-8") as snap_f:
                snap_fd = -1  # type: ignore[assignment]
                try:
                    rec = json.load(snap_f)
                except Exception:
                    rec = {}
        finally:
            if isinstance(snap_fd, int) and snap_fd >= 0:
                try:
                    os.close(snap_fd)
                except OSError:
                    pass
        if not isinstance(rec, dict):
            self._send_json(409, {"ok": False, "error": f"Worker PID {raw_pid} is not in running state"})
            return
        # Fail closed: native Antigravity workers can never be signalled from
        # the panel, even when a forged numeric snapshot carries a real host PID.
        # Minimal legacy snapshots lacking kind=="external"/killable==True
        # never authorize killing a PID either.
        if (
            _is_native_snapshot(os.path.basename(st_file), rec)
            or rec.get("kind") != "external"
            or rec.get("killable") is not True
        ):
            self._send_json(403, {"ok": False, "error": "Native or unverified workers cannot be stopped from the panel"})
            return
        if rec.get("state") != "running" or rec.get("runner_pid") != raw_pid:
            self._send_json(409, {"ok": False, "error": f"Worker PID {raw_pid} is not in running state"})
            return
        if not _verify_external_runner_process(raw_pid, rec):
            self._send_json(403, {"ok": False, "error": "Worker PID does not match a verified external runner process"})
            return
        try:
            if fleet_compat.IS_WINDOWS:
                fleet_compat.kill_process_group(raw_pid, force=True)
            else:
                os.kill(raw_pid, signal.SIGTERM)
        except OSError as exc:
            self._send_json(409, {"ok": False, "error": f"Could not signal PID {raw_pid}: {exc}"})
            return
        self._send_json(200, {"ok": True, "signaled": raw_pid})


def _bind_server(preferred_port: int, *, lan: bool = False) -> Tuple[FleetHTTPServer, int]:
    host = "0.0.0.0" if lan else "127.0.0.1"
    if preferred_port == 0:
        srv = FleetHTTPServer((host, 0), FleetHandler, lan=lan)
        return (srv, int(srv.server_address[1]))
    last_err: Optional[Exception] = None
    for port in range(preferred_port, preferred_port + PORT_SCAN_SPAN):
        try:
            srv = FleetHTTPServer((host, port), FleetHandler, lan=lan)
            return (srv, port)
        except OSError as exc:
            last_err = exc
            continue
    raise RuntimeError(f"Could not bind {host} in {preferred_port}..{preferred_port + PORT_SCAN_SPAN - 1}: {last_err}")


def _try_acquire_serve_lock() -> Tuple[Optional[int], bool]:
    """Nonblocking singleton lock for one panel state dir.

    Returns (fd, True) when this process owns the serve lock, or (None, False)
    when another live serve process already holds it. When fcntl is unavailable
    the caller proceeds unlocked with (None, True).
    """
    if fcntl is None:
        return None, True
    panel_dir = _panel_dir()
    os.makedirs(panel_dir, mode=0o700, exist_ok=True)
    fd = os.open(os.path.join(panel_dir, "panel-serve.lock"), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        if not fleet_compat.IS_WINDOWS:
            os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None, False
    return fd, True


def _wait_for_serve_lock_release(timeout_s: float = 3.0, poll_s: float = 0.05) -> bool:
    """Boundedly wait until panel-serve.lock can be acquired nonblocking.

    Polls every ~0.05s for up to ~3s, acquiring and immediately releasing
    the lock as proof the previous serve process has fully released it.
    """
    attempts = max(1, int(round(max(0.0, timeout_s) / max(0.01, poll_s))) + 1)
    for attempt in range(attempts):
        lock_fd, lock_ok = _try_acquire_serve_lock()
        if lock_ok:
            if lock_fd is not None:
                try:
                    if fcntl is not None:
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                except Exception:
                    pass
                try:
                    os.close(lock_fd)
                except OSError:
                    pass
            return True
        if attempt + 1 < attempts:
            time.sleep(max(0.01, poll_s))
    return False


def cmd_serve(port: int, *, lan: bool = False) -> int:
    lock_fd, lock_ok = _try_acquire_serve_lock()
    if not lock_ok:
        sys.stderr.write(
            "Another fleet-panel server is already running for this state dir "
            f"({_panel_dir()}); refusing to start a duplicate.\n"
        )
        return 1
    try:
        return _cmd_serve_locked(port, lan=lan)
    finally:
        if lock_fd is not None:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            except Exception:
                pass
            os.close(lock_fd)


def _cmd_serve_locked(port: int, *, lan: bool = False) -> int:
    srv, bound_port = _bind_server(port, lan=lan)
    state_file = _panel_state_path()
    info = {
        "app": APP_ID,
        "version": APP_VERSION,
        "pid": os.getpid(),
        "port": bound_port,
        "url": f"http://127.0.0.1:{bound_port}",
        "lan": bool(lan),
        "started_at": round(time.time(), 3),
    }
    _atomic_write_json(state_file, info)

    stop_flag = threading.Event()

    def _on_sig(_signum, _frame):
        stop_flag.set()
        threading.Thread(target=srv.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _on_sig)
    signal.signal(signal.SIGINT, _on_sig)

    try:
        srv.serve_forever(poll_interval=0.25)
    finally:
        srv.server_close()
        cur = _load_json_safe(state_file, {})
        if isinstance(cur, dict) and cur.get("pid") == os.getpid():
            try:
                os.unlink(state_file)
            except OSError:
                pass
    return 0


def _open_browser(url: str) -> None:
    fleet_compat.open_browser_url(url)


def _cli_error(message: str, as_json: bool) -> int:
    if as_json:
        print(json.dumps({"ok": False, "error": message}))
    else:
        sys.stderr.write(message + "\n")
    return 1


def cmd_ensure(port: int, *, open_browser: bool = False, as_json: bool = False,
               lan: bool = False, networks: Optional[str] = None, restart: bool = False) -> int:
    with _file_lock('panel-lifecycle.lock'):
        return _cmd_ensure_locked(port, open_browser=open_browser, as_json=as_json,
                                  lan=lan, networks=networks, restart=restart)


def _cmd_ensure_locked(port: int, *, open_browser: bool = False, as_json: bool = False,
                       lan: bool = False, networks: Optional[str] = None, restart: bool = False) -> int:
    if networks is not None:
        try:
            set_lan_networks([] if networks.strip().lower() == "none" else networks.split(","))
        except ValueError as exc:
            return _cli_error(str(exc), as_json)
    state_file = _panel_state_path()
    saved = _load_json_safe(state_file, None)
    h = None
    if isinstance(saved, dict) and isinstance(saved.get("port"), int):
        h = probe_health(saved["port"])
    if not h:
        h = probe_health(port)

    def report(health, already_running):
        url = f"http://127.0.0.1:{health['port']}"
        enabled = health.get("lan") is True
        settings = read_lan_settings()
        result = {"ok": True, "url": url, "port": health["port"], "pid": health["pid"],
                  "already_running": already_running, "lan": enabled,
                  "lan_urls": get_lan_urls(health["port"], settings["networks"]) if enabled else [],
                  "networks": settings["networks"]}
        if open_browser:
            _open_browser(url)
        state = "already running" if already_running else "started"
        print(json.dumps(result) if as_json else f"agy-fleet panel {state} at {url} (PID {health['pid']})")
        return 0

    if h:
        restart = restart or networks is not None
        if not restart and (not lan or h.get("lan") is True):
            _atomic_write_json(state_file, dict(h, url=f"http://127.0.0.1:{h['port']}"))
            return report(h, True)
        # Identity-verified state lets stop handle even a recovered/stale record.
        _atomic_write_json(state_file, dict(h))
        from contextlib import redirect_stdout
        import io
        with redirect_stdout(io.StringIO()):
            stopped = _cmd_stop_locked(as_json=True)
        if stopped:
            return _cli_error("Could not stop the existing panel for restart", as_json)
        if not _wait_for_serve_lock_release():
            return _cli_error("Existing panel serve lock was not released in time for restart", as_json)
        port = h["port"]
        lan = lan or h.get("lan") is True

    os.makedirs(_panel_dir(), mode=0o700, exist_ok=True)
    command = [sys.executable, os.path.realpath(__file__), "serve", "--port", str(port)]
    if lan:
        command.append("--lan")
    log_f = open(_panel_log_path(), "a", encoding="utf-8")
    try:
        proc = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=log_f, stderr=log_f,
                                **fleet_compat.detached_popen_kwargs(), close_fds=True)
    finally:
        log_f.close()

    deadline = time.monotonic() + 4.5
    while time.monotonic() < deadline:
        cur = _load_json_safe(state_file, None)
        if isinstance(cur, dict) and cur.get("pid") == proc.pid and isinstance(cur.get("port"), int):
            health = probe_health(cur["port"], timeout=0.6)
            if health and health.get("pid") == proc.pid:
                return report(health, False)
        if proc.poll() is not None:
            break
        time.sleep(0.1)
    return _cli_error("Panel server failed to start within timeout", as_json)


def cmd_pair(port: Optional[int] = None, *, as_json: bool = False, revoke: bool = False) -> int:
    if port is None:
        saved = _load_json_safe(_panel_state_path(), {})
        port = saved.get("port", DEFAULT_PORT) if isinstance(saved, dict) else DEFAULT_PORT
    health = probe_health(port)
    if not health:
        return _cli_error("Panel is not running. Start phone access with /fleet lan.", as_json)
    endpoint = "/api/pair/revoke" if revoke else "/api/pair/code"
    request = urllib.request.Request(f"http://127.0.0.1:{health['port']}{endpoint}", data=b"{}",
                                     headers={"Content-Type": "application/json"}, method="POST")
    try:
        try:
            response = _direct_opener().open(request, timeout=3)
        except urllib.error.HTTPError as exc:
            response = exc
        with response:
            result = json.loads(response.read().decode("utf-8"))
        if not isinstance(result, dict) or result.get("ok") is not True:
            return _cli_error(result.get("error", "Pairing request failed") if isinstance(result, dict)
                              else "Invalid panel response", as_json)
    except Exception as exc:
        return _cli_error(f"Pairing request failed: {exc}", as_json)
    if as_json:
        print(json.dumps(result))
    elif revoke:
        print(f"Signed out {result.get('revoked', 0)} paired device(s). Pair again with /fleet lan.")
    else:
        print("\n".join(result.get("urls") or ["No Wi-Fi/Ethernet or saved network address is up."]))
        print(f"Pairing code: {result['code']} (valid 10 minutes, one use; device stays signed in 30 days).")
    return 0


def cmd_stop(*, as_json: bool = False) -> int:
    with _file_lock('panel-lifecycle.lock'):
        return _cmd_stop_locked(as_json=as_json)


def _cmd_stop_locked(*, as_json: bool = False) -> int:
    state_file = _panel_state_path()
    saved = _load_json_safe(state_file, None)
    if not isinstance(saved, dict) or not isinstance(saved.get("port"), int) or not isinstance(saved.get("pid"), int):
        res = {"ok": True, "stopped": False, "pid": None}
        print(json.dumps(res) if as_json else "No running agy-fleet panel found.")
        return 0

    pid = saved["pid"]
    port = saved["port"]
    h = probe_health(port, timeout=1.0)
    if not h or h.get("pid") != pid:
        try:
            os.unlink(state_file)
        except OSError:
            pass
        res = {"ok": True, "stopped": False, "pid": None}
        print(json.dumps(res) if as_json else "Stale panel state cleared; no running agy-fleet panel found.")
        return 0

    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        pass

    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        if not _pid_alive(pid) or probe_health(port, timeout=0.2) is None:
            break
        time.sleep(0.08)
    remaining = probe_health(port, timeout=0.2)
    if remaining and remaining.get("pid") == pid:
        return _cli_error("Panel did not stop within timeout", as_json)

    try:
        os.unlink(state_file)
    except OSError:
        pass
    res = {"ok": True, "stopped": True, "pid": pid}
    print(json.dumps(res) if as_json else f"Stopped agy-fleet panel (PID {pid}).")
    return 0


# ---------------------------------------------------------------------------
# Offline Integration Self-Tests (deterministic HTTP + real loopback, isolated data)
# ---------------------------------------------------------------------------

def _audit_hook_source(script_path: str, violation_path: str, *, platform: Optional[str] = None) -> str:
    """sitecustomize.py source guarding the detached CLI self-test lifecycle against external I/O."""
    plat = sys.platform if platform is None else platform
    script_norm = os.path.normcase(os.path.realpath(script_path))
    if plat == "win32":
        # On Windows subprocess.Popen audit passes args[0]=executable and args[1]=command-line str
        # (or list/tuple). stop --json also invokes taskkill via fleet_compat.terminate_process_tree.
        return "\n".join([
            "import os, sys, shlex",
            f"_SCRIPT = {script_norm!r}",
            f"_VIOLATION = {violation_path!r}",
            "def _norm(p):",
            "    try: return os.path.normcase(os.path.realpath(str(p)))",
            "    except Exception: return ''",
            "def _tokens(argv):",
            "    if isinstance(argv, (list, tuple)): return [str(x) for x in argv]",
            "    if isinstance(argv, str): return [t.strip('\"') for t in shlex.split(argv, posix=False) if t.strip('\"')]",
            "    return []",
            "def guard(event, args):",
            "    forbidden = False",
            "    if event == 'subprocess.Popen':",
            "        exe = args[0] if len(args) > 0 else None",
            "        argv = args[1] if len(args) > 1 else None",
            "        toks = _tokens(argv)",
            "        py_exe = _norm(sys.executable)",
            "        ok_serve = False",
            "        if toks and (_norm(toks[0]) == py_exe or (exe is not None and _norm(exe) == py_exe)):",
            "            for i in range(len(toks) - 1):",
            "                if _norm(toks[i]) == _SCRIPT and toks[i + 1] == 'serve':",
            "                    ok_serve = True",
            "                    break",
            "        names = {str(p).replace('\\\\', '/').rsplit('/', 1)[-1].lower() for p in (([exe] if exe else []) + toks[:1])}",
            "        forbidden = not (ok_serve or bool(names & {'taskkill', 'taskkill.exe'}))",
            "    elif event in ('socket.connect', 'socket.bind'):",
            "        address = args[1]",
            "        forbidden = not (isinstance(address, tuple) and address[0] in ('127.0.0.1', '::1', 'localhost'))",
            "    elif event == 'socket.getaddrinfo':",
            "        forbidden = args[0] not in ('127.0.0.1', '::1', 'localhost')",
            "    if forbidden:",
            f"        with open({violation_path!r}, 'a') as f: f.write(event + '\\n')",
            "        raise RuntimeError('external I/O forbidden in fleet self-test')",
            "sys.addaudithook(guard)",
            "",
        ])
    return (
        "import os, sys\n"
        "def guard(event, args):\n"
        "    forbidden = False\n"
        "    if event == 'subprocess.Popen':\n"
        "        argv = args[1]\n"
        f"        forbidden = not (isinstance(argv, (list, tuple)) and len(argv) >= 3 and os.path.realpath(argv[0]) == os.path.realpath(sys.executable) and os.path.realpath(argv[1]) == {script_path!r} and argv[2] == 'serve')\n"
        "    elif event in ('socket.connect', 'socket.bind'):\n"
        "        address = args[1]\n"
        "        forbidden = not (isinstance(address, tuple) and address[0] in ('127.0.0.1', '::1', 'localhost'))\n"
        "    elif event == 'socket.getaddrinfo':\n"
        "        forbidden = args[0] not in ('127.0.0.1', '::1', 'localhost')\n"
        "    if forbidden:\n"
        f"        with open({violation_path!r}, 'a') as f: f.write(event + '\\n')\n"
        "        raise RuntimeError('external I/O forbidden in fleet self-test')\n"
        "sys.addaudithook(guard)\n"
    )


def run_self_tests() -> int:
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import ExitStack, redirect_stdout
    import io
    from unittest.mock import Mock, patch

    tests: List[Tuple[str, bool]] = []
    rules_path = os.path.join(PLUGIN_ROOT, "rules", "AGENTS.md")

    def rules_fingerprint():
        if not os.path.exists(rules_path):
            return None
        st = os.stat(rules_path)
        with open(rules_path, "rb") as f:
            return (st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns, f.read())

    rules_before = rules_fingerprint()

    memory_timeouts = []

    class MemoryConnection:
        def __init__(self, raw, local_address=None):
            self.raw = raw
            self.local_address = local_address
            self.output = bytearray()

        def settimeout(self, timeout):
            self.timeout = timeout
            memory_timeouts.append(timeout)

        def makefile(self, *_args, **_kwargs):
            return io.BytesIO(self.raw)

        def sendall(self, raw):
            self.output.extend(raw)

    def wire_req(url: str, method: str = "GET", body: Any = None, headers: Optional[Dict[str, str]] = None,
                 *, server=None, client_ip="127.0.0.1", local_ip=None):
        """(status, headers, undecoded body) of one in-memory request."""
        parsed = urllib.parse.urlsplit(url)
        hdrs = dict(headers or {})
        hdrs.setdefault("Host", parsed.netloc)
        raw = b"" if body is None else json.dumps(body).encode("utf-8")
        if body is not None:
            hdrs.setdefault("Content-Type", "application/json")
            hdrs["Content-Length"] = str(len(raw))
        path = parsed.path + (f"?{parsed.query}" if parsed.query else "")
        head = f"{method} {path} HTTP/1.0\r\n" + "".join(f"{k}: {v}\r\n" for k, v in hdrs.items()) + "\r\n"
        conn = MemoryConnection(head.encode("ascii") + raw, local_address=local_ip)
        FleetHandler(conn, (client_ip, 12345), srv if server is None else server)
        response_head, payload = bytes(conn.output).split(b"\r\n\r\n", 1)
        status = int(response_head.split(b" ", 2)[1])
        return status, dict(line.decode("latin-1").split(": ", 1) for line in response_head.split(b"\r\n")[1:]), payload

    def http_req(*args, with_headers=False, **kwargs):
        status, response_headers, payload = wire_req(*args, **kwargs)
        txt = payload.decode("utf-8")
        result = (status, json.loads(txt) if "application/json" in response_headers.get("Content-Type", "") else txt)
        return (*result, response_headers) if with_headers else result

    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or tempfile.gettempdir()) as raw_td, ExitStack() as offline:
        deterministic = offline.enter_context(ExitStack())
        guards = [deterministic.enter_context(patch(target, side_effect=AssertionError(f"live I/O forbidden: {target}")))
                  for target in ("subprocess.run", "subprocess.Popen", "socket.socket.connect",
                                 "socket.socket.bind", "socket.socket.listen", "urllib.request.OpenerDirector.open")]
        fixed_now = 1800000000.0
        clock = deterministic.enter_context(patch("time.time", return_value=fixed_now))
        fixed_mono = 1000.0
        mono_clock = deterministic.enter_context(patch("time.monotonic", return_value=fixed_mono))
        td = os.path.realpath(raw_td)
        reg_path = os.path.join(td, "agents.json")
        cfg_path = os.path.join(td, "english-gate.json")
        routing_path = os.path.join(td, "routing", "routing.json")
        bdir = os.path.join(td, "budget")
        wdir = os.path.join(td, "workers")
        pdir = os.path.join(td, "panel")
        os.makedirs(bdir, exist_ok=True)
        os.makedirs(wdir, exist_ok=True)
        os.makedirs(pdir, exist_ok=True)
        temp_rules = os.path.join(td, "AGENTS.md")
        with open(temp_rules, "wb") as f:
            f.write(rules_before[-1] if rules_before else b"<!-- AGENT-ROSTER:BEGIN -->\n<!-- AGENT-ROSTER:END -->\n")

        def isolate_rules(server):
            original_sync = server.reg_mod.sync_gemini_md

            def sync_temp_rules(data, _path, **kwargs):
                return original_sync(data, temp_rules, **kwargs)

            return offline.enter_context(patch.object(server.reg_mod, "sync_gemini_md", side_effect=sync_temp_rules))

        # Copy bundled default registry into isolated temp dir
        example = os.path.join(PLUGIN_ROOT, "defaults", "agents.example.json")
        with open(example, "r", encoding="utf-8") as sf, open(reg_path, "w", encoding="utf-8") as df:
            df.write(sf.read())
        _atomic_write_json(os.path.join(bdir, "snapshot.json"), {
            "version": 1,
            "collected_at": time.time() - 30,
            "pools": {
                "kimi": {"pool": "kimi", "conf": "high", "weekly_rem_pct": 92.0, "weekly_resets_at": time.time() + 45 * 3600, "window_5h_rem_pct": 88.0, "window_5h_resets_at": time.time() + 2 * 3600, "exhausted": False},
                "agy": {"pool": "agy", "conf": "high", "weekly_rem_pct": 90.0, "window_5h_rem_pct": 85.0, "exhausted": False},
            },
            "errors": {},
        })

        env_backup = {k: os.environ.get(k) for k in ("AGY_AGENTS_REGISTRY", "AGY_FLEET_CONFIG", "AGY_ROUTING_CONFIG", "AGY_BUDGET_DIR", "AGY_TAXONOMY_PROPOSALS", "AGENT_DELEGATE_STATUS_DIR", "AGY_FLEET_PANEL_DIR", "AGENT_DELEGATE_DEPTH")}
        os.environ["AGENT_DELEGATE_DEPTH"] = "0"
        os.environ["AGY_AGENTS_REGISTRY"] = reg_path
        os.environ["AGY_FLEET_CONFIG"] = cfg_path
        os.environ["AGY_ROUTING_CONFIG"] = routing_path
        os.environ["AGY_BUDGET_DIR"] = bdir
        os.environ["AGY_TAXONOMY_PROPOSALS"] = os.path.join(td, "taxonomy-proposals.json")
        os.environ["AGENT_DELEGATE_STATUS_DIR"] = wdir
        os.environ["AGY_FLEET_PANEL_DIR"] = pdir

        calls: List[float] = []
        started = threading.Event()
        release = threading.Event()
        release.set()
        collector_mode = "success"

        def fake_refresh(now):
            calls.append(now)
            started.set()
            if not release.wait(3):
                raise RuntimeError("test collector was not released")
            if collector_mode == "exception":
                raise RuntimeError("offline collector failure")
            before = _load_json_safe(os.path.join(bdir, "snapshot.json"), {})
            if collector_mode == "unchanged":
                return before
            result = dict(before, collected_at=before["collected_at"] if collector_mode == "total_failure" else now)
            result["pools"] = {k: dict(v, weekly_rem_pct=44.0) for k, v in before["pools"].items()}
            if collector_mode == "empty":
                result["pools"] = {}
            elif collector_mode == "invalid":
                result["pools"] = {"kimi": None}
            result["errors"] = {"fake": "failed"} if collector_mode in ("errors", "total_failure") else {}
            result["refresh_failed"] = collector_mode == "total_failure"
            _atomic_write_json(os.path.join(bdir, "snapshot.json"), result)
            return result

        history_roots = {name: os.path.join(td, 'history', name)
                         for name in ('claude', 'pi', 'omp', 'codex', 'kimi-code')}
        os.makedirs(history_roots['pi'])
        with open(os.path.join(history_roots['pi'], 'session.jsonl'), 'w') as stream:
            stream.write(json.dumps({'type': 'message', 'message': {'role': 'assistant',
                'timestamp': fixed_now * 1000, 'provider': 'openai-codex', 'model': 'gpt-6.1-sol',
                'usage': {'input': 3, 'cacheRead': 7, 'output': 2}}}) + '\n')
        offline.enter_context(patch.dict(os.environ, {'AGY_PRICES_FILE': os.path.join(PLUGIN_ROOT, 'defaults', 'prices.json')}))
        # Inject benchmark writers/runners: only isolated fixture JSONL, never a real probe.
        bench_release = threading.Event()
        bench_release.set()
        bench_started = {}
        bench_mode = ['micro_bench']
        bench_server = []
        bench_unlocked = []

        def fake_bench_run(aid, *, tiers, thinking, timeout, dry_run):
            server = bench_server[0]
            for lock in (server.write_lock, server.bench_lock):
                unlocked = lock.acquire(blocking=False)
                bench_unlocked.append(unlocked)
                if unlocked:
                    lock.release()
            bench_started.setdefault(aid, threading.Event()).set()
            if not bench_release.wait(3):
                raise RuntimeError('test benchmark was not released')
            if bench_mode[0] == 'exception':
                raise RuntimeError('safe failure\x1b\nTraceback: must not be exposed' + 'x' * 500)
            if bench_mode[0] == 'non_measurement':
                return server.bench_mod._non_measurement(
                    aid, server.bench_mod.list_pack_summary()['pack_version'], 'preflight_failed',
                    'offline preflight fixture')
            bench = server.bench_mod
            rec = bench.build_micro_record(
                aid, 'offline-model', thinking or 'default', bench.list_pack_summary()['pack_version'],
                {tier: True for tier in tiers}, {tier: 1.0 for tier in tiers},
                {tier: 0.01 for tier in tiers}, len(tiers), len(tiers))
            bench._append_record(rec)
            return rec

        bench_run = Mock(side_effect=fake_bench_run)
        bench_hint = Mock(side_effect=lambda *args, **kwargs:
                          bench_server[0].bench_mod.record_external_hint(*args, **kwargs))
        bench_fetch = Mock(side_effect=lambda source, *, force=False: {
            'ok': True, 'source': source,
            'locked': bench_server[0].write_lock.locked() or bench_server[0].bench_lock.locked()})
        bench_ref = Mock(side_effect=lambda aid, **kwargs: dict(kwargs, ev='external_ref', agent_id=aid))

        frontier_gate = threading.Event()
        frontier_calls = []

        def fake_frontier_run(agent_id, probe_id=None, thinking=None, timeout=None, dry_run=False,
                              cancel_event=None):
            frontier_calls.append(dict(agent_id=agent_id, probe_id=probe_id, thinking=thinking,
                                       timeout=timeout, dry_run=dry_run, cancel=cancel_event is not None))
            frontier_gate.wait(2)
            return {'ok': True, 'written': False, 'routing_weight': 0.0, 'agent_id': agent_id,
                    'runs': [{'probe_id': probe_id, 'thinking': thinking}]}

        frontier_run = fake_frontier_run  # Plain function: its signature advertises cancel_event.

        def await_benchmarks(server):
            for _ in range(600):
                if not any(job['running'] for job in server.benchmark_jobs_snapshot().values()):
                    return True
                threading.Event().wait(0.005)
            return False

        # auto_refresh_poll_sec=0: keep this server demand-driven; the scheduler has its own tests.
        srv = FleetHTTPServer(("127.0.0.1", DEFAULT_PORT), FleetHandler, refresh_fn=fake_refresh,
                              auto_refresh_backoff=(0.25, 0.5, 1.0), bind_and_activate=False,
                              auto_refresh_poll_sec=0,
                              history_roots=history_roots, bench_run_fn=bench_run, bench_hint_fn=bench_hint,
                              bench_fetch_fn=bench_fetch, bench_ref_fn=bench_ref, frontier_run_fn=frontier_run,
                              fx_fetch_fn=lambda: {"rate": 6.6806, "source": "mock-fx", "fetched_at": fixed_now})
        bench_server[:] = [srv]
        rules_sync = isolate_rules(srv)
        # Routing requests would otherwise scan in the background under unrelated patches;
        # section 7f exercises the real helper on its own server.
        offline.enter_context(patch.object(srv, "maybe_refresh_heatmap_async", return_value=False))
        port = srv.server_address[1]
        base = f"http://127.0.0.1:{port}"
        try:
            # 1. Health & HTML root
            c_h, d_h = http_req(f"{base}/api/health")
            c_r, d_r = http_req(f"{base}/")
            tests.append((
                "health endpoint verifies agy-fleet identity and root serves HTML",
                c_h == 200 and d_h.get("app") == APP_ID and d_h.get("port") == port and c_r == 200 and "agy-fleet" in str(d_r),
            ))

            # Brand resolution & pre-paint HTML branding
            marker_root = os.path.join(td, "marker-plugin")
            os.makedirs(marker_root, exist_ok=True)
            _atomic_write_json(os.path.join(marker_root, ".agy-fleet-install.json"), {"mode": "agy-plugin"})
            plain_root = os.path.join(td, "plain-plugin")
            os.makedirs(plain_root, exist_ok=True)
            tests.append((
                "resolve_panel_brand yields YieldFleet plus Antigravity badge for path, env, and install marker",
                resolve_panel_brand(env={}, plugin_root="/opt/demo/.gemini/config/plugins/agy-fleet") == {"brand": "YieldFleet", "host": "agy", "host_label": "Antigravity", "host_short": "AGY"}
                and resolve_panel_brand(env={}, plugin_root=r"C:\opt\demo\.gemini\config\plugins\agy-fleet") == {"brand": "YieldFleet", "host": "agy", "host_label": "Antigravity", "host_short": "AGY"}
                and resolve_panel_brand(env={"ANTIGRAVITY_CLI_ALIAS": "agy"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "agy", "host_label": "Antigravity", "host_short": "AGY"}
                and resolve_panel_brand(env={}, plugin_root=marker_root) == {"brand": "YieldFleet", "host": "agy", "host_label": "Antigravity", "host_short": "AGY"},
            ))
            tests.append((
                "resolve_panel_brand detects Pi badge via env and path with priority over agy",
                resolve_panel_brand(env={"PI_CODING_AGENT": "1"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "pi", "host_label": "Pi", "host_short": "Pi"}
                and resolve_panel_brand(env={"PI_AGENT_DIR": "/opt/demo/pi"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "pi", "host_label": "Pi", "host_short": "Pi"}
                and resolve_panel_brand(env={}, plugin_root="/opt/demo/.pi/agent/extensions") == {"brand": "YieldFleet", "host": "pi", "host_label": "Pi", "host_short": "Pi"}
                and resolve_panel_brand(env={"PI_CODING_AGENT": "1", "ANTIGRAVITY_CONVERSATION_ID": "c"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "pi", "host_label": "Pi", "host_short": "Pi"},
            ))
            tests.append((
                "resolve_panel_brand handles standalone fallback, FLEET_HOST slugs/badges and aliases",
                resolve_panel_brand(env={}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "standalone", "host_label": "", "host_short": ""}
                and resolve_panel_brand(env={"FLEET_HOST": "claude"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "claude", "host_label": "Claude", "host_short": "Claude"}
                and resolve_panel_brand(env={"FLEET_HOST": "codex"}, plugin_root=marker_root) == {"brand": "YieldFleet", "host": "codex", "host_label": "Codex", "host_short": "Codex"}
                and resolve_panel_brand(env={"FLEET_HOST": "agy"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "agy", "host_label": "Antigravity", "host_short": "AGY"}
                and resolve_panel_brand(env={"FLEET_HOST": " OMP "}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "omp", "host_label": "OMP", "host_short": "OMP"}
                and resolve_panel_brand(env={"FLEET_HOST": "gemini"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "gemini", "host_label": "Gemini", "host_short": "Gemini"}
                and resolve_panel_brand(env={"FLEET_HOST": "foo"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "foo", "host_label": "FOO", "host_short": "FOO"}
                and all(resolve_panel_brand(env={"FLEET_HOST": alias}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "standalone", "host_label": "", "host_short": ""}
                        for alias in ("standalone", "cli", "none", "yieldfleet"))
                and resolve_panel_brand(env={"FLEET_HOST": "!!"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "standalone", "host_label": "", "host_short": ""}
                and resolve_panel_brand(env={"CLAUDECODE": "1"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "claude", "host_label": "Claude", "host_short": "Claude"}
                and resolve_panel_brand(env={"CODEX_HOME": "/opt/demo/codex"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "codex", "host_label": "Codex", "host_short": "Codex"},
            ))
            long_name = "X" * 40
            tests.append((
                "resolve_panel_brand honors sanitized FLEET_APP_NAME override with hidden host badge",
                resolve_panel_brand(env={"FLEET_APP_NAME": "  Custom Fleet  ", "FLEET_HOST": "pi"}, plugin_root=plain_root) == {"brand": "Custom Fleet", "host": "custom", "host_label": "", "host_short": ""}
                and resolve_panel_brand(env={"FLEET_APP_NAME": "Line1\nLine2\t\x00\r"}, plugin_root=plain_root) == {"brand": "Line1Line2", "host": "custom", "host_label": "", "host_short": ""}
                and resolve_panel_brand(env={"FLEET_APP_NAME": long_name}, plugin_root=plain_root) == {"brand": "X" * 32, "host": "custom", "host_label": "", "host_short": ""}
                and resolve_panel_brand(env={"FLEET_APP_NAME": "\n\x00\t", "FLEET_HOST": "omp"}, plugin_root=plain_root) == {"brand": "YieldFleet", "host": "omp", "host_label": "OMP", "host_short": "OMP"},
            ))
            with open(os.path.join(PLUGIN_ROOT, "static", "panel.html"), encoding="utf-8") as brand_html_file:
                raw_panel_html = brand_html_file.read()
            xss_brand = '"><script>alert("xss")</script>'
            branded_xss = _render_branded_html(raw_panel_html, xss_brand, '<i>"agy"</i>', '<b>"AG"</b>')
            agy_html = _render_branded_html(raw_panel_html, "YieldFleet", "Antigravity", "AGY")
            hidden_pill_html = _render_branded_html(raw_panel_html, "YieldFleet", "", "")
            tests.append((
                "_render_branded_html escapes XSS, updates brand placeholders, and renders visible/hidden host pill",
                "<script>alert(\"xss\")</script>" not in branded_xss
                and "&lt;script&gt;" in branded_xss and "&quot;&gt;" in branded_xss
                and "<i>" not in branded_xss and "<b>\"AG" not in branded_xss
                and "&lt;i&gt;&quot;agy&quot;&lt;/i&gt;" in branded_xss and "&lt;b&gt;&quot;AG&quot;&lt;/b&gt;" in branded_xss
                and '<span id="brandName" class="brand-name">YieldFleet</span>' in agy_html
                and '<span id="brandHost" class="brand-host" title="Running in Antigravity"><span class="brand-host-full">Antigravity</span><span class="brand-host-short" aria-hidden="true">AGY</span></span>' in agy_html
                and hidden_pill_html.count('id="brandHost"') == 1
                and '<span id="brandHost" class="brand-host" hidden><span class="brand-host-full"></span><span class="brand-host-short" aria-hidden="true"></span></span>' in hidden_pill_html
                and 'data-brand="YieldFleet"' in agy_html
                and '<meta name="apple-mobile-web-app-title" content="YieldFleet">' in agy_html
                and "<title>YieldFleet · Local control panel</title>" in agy_html,
            ))
            with patch.dict(os.environ, {"FLEET_HOST": "claude", "FLEET_APP_NAME": ""}, clear=False):
                cb_h, db_h = http_req(f"{base}/api/health")
                cb_o, db_o = http_req(f"{base}/api/overview")
                cb_r, db_r = http_req(f"{base}/")
            with patch.dict(os.environ, {"FLEET_APP_NAME": "Custom <Brand>", "FLEET_HOST": "pi"}, clear=False):
                cc_h, dc_h = http_req(f"{base}/api/health")
                cc_r, dc_r = http_req(f"{base}/index.html")
            tests.append((
                "/api/health, /api/overview, and server-rendered HTML expose YieldFleet brand + host labels with APP_ID unchanged",
                cb_h == 200 and db_h.get("app") == APP_ID and db_h.get("brand") == "YieldFleet" and db_h.get("host") == "claude"
                and db_h.get("host_label") == "Claude" and db_h.get("host_short") == "Claude"
                and cb_o == 200 and db_o.get("app") == APP_ID and db_o.get("brand") == "YieldFleet" and db_o.get("host") == "claude"
                and db_o.get("host_label") == "Claude" and db_o.get("host_short") == "Claude"
                and cb_r == 200 and 'data-brand="YieldFleet"' in db_r and "YieldFleet · Local control panel" in db_r
                and 'title="Running in Claude"' in db_r and "agy-fleet-theme" in db_r
                and cc_h == 200 and dc_h.get("brand") == "Custom <Brand>" and dc_h.get("host") == "custom"
                and dc_h.get("host_label") == "" and dc_h.get("host_short") == ""
                and cc_r == 200 and "Custom &lt;Brand&gt;" in dc_r and "Custom <Brand>" not in dc_r
                and '<span id="brandHost" class="brand-host" hidden>' in dc_r,
            ))


            c_host, d_host = http_req(f"{base}/api/health", headers={"Host": "evil.example:18920"})
            tests.append((
                "non-loopback GET Host rejected with HTTP 403 JSON",
                c_host == 403 and d_host == {"ok": False, "error": "Non-loopback Host rejected"},
            ))
            tests.append((
                "non-loopback POST and DELETE Hosts rejected before request handling",
                all(
                    http_req(f"{base}/api/health", method=method, headers={"Host": "evil.example:18920"})
                    == (403, {"ok": False, "error": "Non-loopback Host rejected"})
                    for method in ("POST", "DELETE")
                ),
            ))
            tests.append((
                "loopback Host names and IPv6 literals accepted with or without ports",
                all(
                    http_req(f"{base}/api/health", headers={"Host": host})[0] == 200
                    for host in ("127.0.0.1", f"localhost:{port}", "LOCALHOST", "::1", "[::1]", f"[::1]:{port}")
                ),
            ))
            tests.append((
                "empty, malformed, and loopback-lookalike Host headers rejected",
                all(
                    http_req(f"{base}/api/health", headers={"Host": host})[0] == 403
                    for host in ("", "127.0.0.1.evil.example:18920", "[::1].evil.example:18920", "[::1]:bad", "[::1", "::1:18920")
                ),
            ))

            awaiting_snapshot = {
                "collected_at": fixed_now, "errors": {"muse": "no_usage:server_sent_no_usage"},
                "pools": {"muse": {
                    "weekly_rem_pct": 41.0, "weekly_resets_at": fixed_now - 10,
                    "window_5h_rem_pct": 80.0, "window_5h_resets_at": fixed_now + 3600,
                    "stale_carry_forward": True, "fetched_at": fixed_now - 1000,
                }},
            }
            awaiting_payload = _evaluate_budget_payload(
                srv.budget_mod, {}, None, snapshot=awaiting_snapshot, now=fixed_now,
            )
            tests.append(("budget payload preserves awaiting-first-use rows and removes pending brief",
                          awaiting_payload["rows"][0]["awaiting_first_use"] is True
                          and awaiting_payload["pools"]["muse"]["refresh_pending"] is False
                          and awaiting_payload["rows"][0]["reason"] == "new window awaiting first use"
                          and "pending" not in awaiting_payload["brief"]
                          and awaiting_payload["errors"] == awaiting_snapshot["errors"]))

            burst5_snapshot = {
                "collected_at": fixed_now, "errors": {},
                "pools": {"kimi": {
                    "pool": "kimi", "conf": "high",
                    "weekly_rem_pct": 60.0, "weekly_resets_at": fixed_now + 140 * 3600,
                    "window_5h_rem_pct": 32.0, "window_5h_resets_at": fixed_now + 2 * 3600,
                    "exhausted": False,
                }},
            }
            burst5_payload = _evaluate_budget_payload(
                srv.budget_mod, {}, None, snapshot=burst5_snapshot, now=fixed_now,
            )
            burst5_row = burst5_payload["rows"][0]
            tests.append(("budget payload surfaces 5h BURST_GUARDED with weekly NORMAL and burst_guarded=False",
                          burst5_row["five_hour_guard"] == "BURST_GUARDED"
                          and burst5_row["weekly_opportunity"] == "NORMAL"
                          and burst5_row["burst_guarded"] is False
                          and burst5_row["five_hour_blend"] is not None
                          and burst5_row["pool_lambda"] > 1.0))

            class _MetaBudgetStub:
                _snapshot_path = staticmethod(lambda: os.path.join(td, "nonexistent-snapshot.json"))

                @staticmethod
                def load_overrides(now=None):
                    return {}

                @staticmethod
                def snapshot_needs_refresh(snap, now=None):
                    return False, "fresh"

                @staticmethod
                def evaluate_all(snap, overrides=None, reg_data=None, gate_pool=None, now=None):
                    return {
                        "now": now, "collected_at": snap["collected_at"], "age_sec": 0.0,
                        "stale": False, "hub_conserve": False, "gate_rule": None,
                        "reg_data": reg_data or {},
                        "pools": {
                            "kimi": {"pool": "kimi", "state": "EXPIRING_SURPLUS", "five_hour_guard": "BURST_GUARDED",
                                     "five_hour_blend": 0.6, "weekly_opportunity": "EXPIRING_SURPLUS",
                                     "burst_guarded": False, "pool_lambda": 1.96,
                                     "enabled_agent_count": 0, "has_enabled_agents": False},
                            "claude": {"pool": "claude", "state": "NORMAL", "five_hour_guard": "NONE",
                                       "weekly_opportunity": "NORMAL", "enabled_agent_count": 3,
                                       "has_enabled_agents": True},
                            "omp": {"pool": "omp", "state": "NORMAL", "five_hour_guard": "UNVERIFIED"},
                        },
                    }

                @staticmethod
                def _display_rows(ev):
                    rows = [{"pool": pk, "label": pk, "state": info["state"], "glyph": "▲"}
                            for pk, info in ev["pools"].items()]
                    return rows, len(rows), len(rows)

                @staticmethod
                def render_budget_brief(ev):
                    return "[budget] stub"

            meta_payload = _evaluate_budget_payload(
                _MetaBudgetStub, {}, None, snapshot={"collected_at": fixed_now, "pools": {"kimi": {}, "claude": {}, "omp": {}}},
                now=fixed_now,
            )
            meta_by_pool = {r["pool"]: r for r in meta_payload["rows"]}
            tests.append(("budget payload forwards zero-enabled-agent metadata and 5h guard fields",
                          meta_by_pool["kimi"]["enabled_agent_count"] == 0
                          and meta_by_pool["kimi"]["has_enabled_agents"] is False
                          and meta_by_pool["kimi"]["five_hour_guard"] == "BURST_GUARDED"
                          and meta_by_pool["kimi"]["five_hour_blend"] == 0.6
                          and meta_by_pool["kimi"]["weekly_opportunity"] == "EXPIRING_SURPLUS"
                          and meta_by_pool["kimi"]["burst_guarded"] is False
                          and meta_by_pool["kimi"]["pool_lambda"] == 1.96
                          and meta_by_pool["claude"]["enabled_agent_count"] == 3
                          and meta_by_pool["claude"]["has_enabled_agents"] is True
                          and meta_by_pool["omp"]["enabled_agent_count"] is None
                          and meta_by_pool["omp"]["has_enabled_agents"] is True
                          and meta_by_pool["omp"]["five_hour_guard"] == "UNVERIFIED"))

            for method in ('GET', 'POST', 'PUT', 'DELETE'):
                with patch.object(FleetHandler, '_authorize', side_effect=RuntimeError('backend exploded')):
                    error_code, error_body = http_req(base + '/api/health', method=method)
                tests.append((method + ' unexpected backend failures return clean JSON 500',
                              error_code == 500 and error_body == {'ok': False, 'error': 'Internal server error'}))
            responded_handler = Mock()
            def fail_after_response(handler):
                handler._responded = True
                raise RuntimeError('after response')
            _json_errors(fail_after_response)(responded_handler)
            tests.append(('unexpected errors after a committed response never send a second HTTP response',
                          not responded_handler._send_json_bytes.called and responded_handler.close_connection is True))
            probe_swap_lock_available = []
            def probe_without_swap_lock():
                acquired = srv.discover_lock.acquire(blocking=False)
                probe_swap_lock_available.append(acquired)
                if acquired:
                    srv.discover_lock.release()
                return {}
            saved_discovery = srv._discover_raw, srv._discover_scanned_at
            try:
                with patch.object(srv, 'discover_fn', new=probe_without_swap_lock), \
                        patch.object(srv.discover_mod, 'diff_probes', return_value={}):
                    srv.discover_payload(refresh=True)
            finally:
                srv._discover_raw, srv._discover_scanned_at = saved_discovery
            tests.append(('discovery probes never hold the short-lived cached-result swap lock',
                          probe_swap_lock_available == [True]))
            with patch('os.kill', side_effect=PermissionError), (
                    patch.object(fleet_compat, "pid_alive", return_value=True)
                    if fleet_compat.IS_WINDOWS else nullcontext()):
                tests.append(('EPERM means an existing PID is alive, not stale', _pid_alive(515151)))
            malformed_worker_path = os.path.join(wdir, 'malformed-numbers.json')
            _atomic_write_json(malformed_worker_path, {'state': 'running', 'kind': 'native',
                                                       'started_at': [], 'updated_at': 'not-a-number'})
            workers_with_bad_numbers = _read_workers(now=fixed_now)
            os.unlink(malformed_worker_path)
            tests.append(('malformed worker timestamps do not break snapshot reads or sorting',
                          any(row['started_at'] == fixed_now and row['updated_at'] == fixed_now
                              for row in workers_with_bad_numbers)))
            split_row = {'ts': fixed_now, 'pool': 'muse', 'model': 'unknown',
                         'usage_by_model': [{'model': 'unknown', 'pool': 'muse', 'usage': {}}]}
            with patch.object(srv.budget_mod, 'price_usage', return_value=(2.0, None)) as split_pricer:
                split_entries = _ledger_cost_entries(srv.budget_mod, srv.history_mod, split_row, '2000-01-01', fixed_now, 9.0)
            tests.append(('uncosted per-model entries are repriced, never treated as boolean zero',
                          split_pricer.called and split_entries == [('muse', 2.0)]))
            with patch.object(srv.budget_mod, 'price_usage', return_value=(None, None)):
                fallback_entries = _ledger_cost_entries(srv.budget_mod, srv.history_mod, split_row, '2000-01-01', fixed_now, 9.0)
            tests.append(('unpriceable model splits retain the aggregate cost fallback',
                          fallback_entries == [('muse', 9.0)]))
            srv.heatmap_lock.acquire()
            try:
                nonblocking_spend = srv.observed_30d_api_eq(now=fixed_now)
                nonblocking_main_spend = srv.observed_30d_main_api_eq(now=fixed_now)
            finally:
                srv.heatmap_lock.release()
            tests.append(('observed spend does not wait on an active heatmap scan',
                          isinstance(nonblocking_spend, dict) and isinstance(nonblocking_main_spend, dict)))

            # 2. Overview returns cached budget, gate, agents, workers, ledger quickly
            c_ov, d_ov = http_req(f"{base}/api/overview")
            tests.append((
                "overview returns cached budget rows, gate config, and agent registry",
                c_ov == 200 and d_ov.get("ok") is True and len(d_ov["budget"]["rows"]) >= 2 and "k3" in d_ov["agents"]["registry"]["agents"],
            ))
            tests.append(("fresh snapshot never starts background collectors",
                          not calls and d_ov["budget"]["refreshing"] is False))

            # Main sessions are a separate, read-only overview cohort, never worker rows.
            main_root = os.path.join(td, "main-overview")
            main_dir = os.path.join(main_root, "sessions")
            brain_dir = os.path.join(main_root, "brain")
            os.makedirs(main_dir)
            private_cwd = "/private/people/secret-account/private-project"
            private_email = "secret-account@example.invalid"
            private_prompt = "PRIVATE PROMPT AND TOOL ARGUMENTS"
            private_transcript = os.path.join(brain_dir, "private-transcript.jsonl")

            def main_fixture(cid, age, *, pid=4242, event=None, **extra):
                rec = dict(
                    conversationId=cid, agyPid=pid, firstSeenAt=(fixed_now - 600) * 1000,
                    updatedAt=(fixed_now - age) * 1000, modelDisplayName="Claude Opus 5.5 (High)",
                    cwd=private_cwd, branch="feature/safe\nbranch",
                    accountEmail=private_email, sessionAccountEmail=private_email,
                    transcriptPath=private_transcript, prompt=private_prompt,
                )
                rec.update(extra)
                _atomic_write_json(os.path.join(main_dir, cid + ".json"), rec)
                if event is not None:
                    logs = os.path.join(brain_dir, cid, ".system_generated", "logs")
                    os.makedirs(logs, exist_ok=True)
                    transcript = os.path.join(logs, 'transcript.jsonl')
                    with open(transcript, "w", encoding="utf-8") as stream:
                        stream.write(json.dumps(event) + "\n")
                    os.utime(transcript, (fixed_now - age, fixed_now - age))
                return rec

            running_rec = main_fixture("main-running", 1, steps=7, costUsd=1.25,
                speed=dict(visibleSpeed=12.34, totalSpeed=45.67), visibleSpeed=99.99,
                contextWindow=dict(contextWindowSize=1048576, totalInputTokens=210805,
                                   totalOutputTokens=618175, usedPercentage=26.350625),
                turnCache=dict(available=True, cacheRead=199490, cacheWrite=0, uncachedInput=2792,
                               totalPrompt=202282, hitRate=98.61974866770153),
                sessionCache=dict(totalPrompt=100, cacheRead=60, cacheWrite=10, uncachedInput=30,
                                  outputTokens=25, turns=4, available=True, hitRate=60.0),
                toolTime=dict(totalMs=1982266, lastMs=608),
                accountDrift=dict(drifted_account=private_email), planTier="Google AI Ultra",
                event=dict(type="PLANNER_RESPONSE", content=private_prompt, thinking=private_prompt,
                    created_at=datetime.datetime.fromtimestamp(fixed_now - 550, tz=datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    tool_calls=[
                        dict(name="read_file", args=dict(Path="/private/secret.txt", CommandLine=private_prompt)),
                        dict(name="shell.exec", arguments=dict(toolSummary="Run checks in /private/project " + private_email,
                                                               CommandLine=private_prompt, Prompt=private_prompt)),
                        dict(name="bad name " + private_email, args=dict(toolSummary=private_prompt))]))
            main_fixture("main-stalled", 120, event=dict(type="USER_INPUT", text=private_prompt))
            main_fixture("main-idle", 20, event=dict(type="PLANNER_RESPONSE", tool_calls=[]))
            main_fixture("main-done", 2, pid=99, event=dict(type="GENERIC", status="DONE"))
            main_fixture("main-stale", 3, event=dict(type="GENERIC", status="RUNNING"))
            main_fixture("main-unrated", 4, pid=True, contextWindow=dict(outputTokens=9), totalSpeed=8.88)
            main_fixture("fleet-child", 0.5)
            main_fixture("old-session", 7 * 86400 + 1)
            _atomic_write_json(os.path.join(main_dir, "duplicate.json"),
                               dict(running_rec, updatedAt=(fixed_now - 8) * 1000, steps=999))
            os.symlink(os.path.join(main_dir, "main-running.json"), os.path.join(main_dir, "linked.json"))
            os.mkdir(os.path.join(main_dir, "directory.json"))
            if not fleet_compat.IS_WINDOWS:
                os.mkfifo(os.path.join(main_dir, "pipe.json"))
            with open(os.path.join(main_dir, "broken.json"), "w") as stream:
                stream.write('{"partial":')
            main_ratings = {
                cid: dict(label=label, ts=fixed_now, rated_through_updated_at=fixed_now)
                for cid, label in (("main-running", "clean"), ("main-idle", "drifted"),
                                   ("main-stalled", "stalled"))
            }
            main_ratings["main-stale"] = dict(label="clean", ts=fixed_now - 10,
                                              rated_through_updated_at=fixed_now - 5)
            child_ledger = [dict(run_id="child-run", adapter="agy-native", child_conv_id="fleet-child")]
            with patch(__name__ + "._pid_alive", side_effect=lambda pid: pid == 4242), \
                 patch.object(srv.budget_mod, "load_runs", return_value=child_ledger), \
                 patch.object(srv.budget_mod, "load_main_outcomes", return_value=main_ratings):
                mains, scores = _read_main_sessions(srv.budget_mod, srv.history_mod, main_dir, now=fixed_now)
                by_cid = {item["conversation_id"]: item for item in mains}
                tests.append(("main session running: alive PID with fresh tool calls exposes safe names only",
                              by_cid["main-running"]["state"] == "running"
                              and by_cid["main-running"]["last_activity"] == "tool: read_file, shell.exec"
                              and by_cid["main-running"]["pid_alive"] is True
                              and by_cid["main-running"]["steps"] == [
                                  dict(state="running", at=50.0, tool="read_file", target=""),
                                  dict(state="running", at=50.0, tool="shell.exec", target="Run checks in [path] [email]")]))
                tests.append(("main session stalled: alive mid-turn PID at the 120s boundary",
                              by_cid["main-stalled"]["state"] == "stalled"
                              and by_cid["main-stalled"]["last_activity"] == "thinking"
                              and by_cid["main-stalled"]["steps"] == [
                                  dict(state="running", at=None, tool="turn", target="user prompt")]))
                tests.append(("main session idle: completed planner response at the 20s boundary",
                              by_cid["main-idle"]["state"] == "idle"
                              and by_cid["main-idle"]["last_activity"] == "waiting for user"))
                tests.append(("main session done: dead or boolean PID is never a live kill target",
                              by_cid["main-done"]["state"] == by_cid["main-unrated"]["state"] == "done"
                              and not by_cid["main-unrated"]["pid_alive"]
                              and all(item["killable"] is False for item in mains)))
                tests.append(("main sessions exclude Fleet children, old snapshots, symlinks and nonregular files",
                              set(by_cid) == {"main-running", "main-stalled", "main-idle", "main-done",
                                              "main-stale", "main-unrated"}
                              and by_cid["main-running"]["step_count"] == 7))
                tests.append(("main sessions sort stalled, running, idle, done then newest timestamp",
                              [item["conversation_id"] for item in mains] ==
                              ["main-stalled", "main-running", "main-stale", "main-idle", "main-done", "main-unrated"]))
                encoded_mains = json.dumps(mains, allow_nan=False)
                tests.append(("main sessions serialize a zero-PII allowlist without prompts or full paths",
                              all(secret not in encoded_mains for secret in
                                  ("accountEmail", "sessionAccountEmail", "transcriptPath", private_cwd,
                                   private_email, private_prompt, private_transcript, "bad name", "secret.txt",
                                   "CommandLine", "tool_calls", "arguments", "/private/project"))
                              and by_cid["main-running"]["project"] == "private-project"
                              and by_cid["main-running"]["branch"] == "feature/safebranch"))
                live = by_cid["main-running"]
                tests.append(("main session model, counters, speed and positive reported cost are normalized",
                              live["model"] == "Claude Opus 5.5 (High)"
                              and live["model_short"] == "claude-opus-5-5" and live["thinking"] == "high"
                              and live["usage"] == dict(in_total=100, in_uncached=30, cache_read=60,
                                                        cache_write=10, out=25)
                              and live["tokens"] == 125 and live["warm_cache_hit_pct"] == 60.0
                              and live["turns"] == 4 and live["speed_tok_s"] == 12.3 and live["cost_api_eq"] == 1.25
                              and live["elapsed_sec"] == 600.0 and live["idle_sec"] == 1.0))
                tests.append(("main session snapshot populates context, caches, speed, tool time, drift and plan tier",
                              live["context_window"] == dict(used_pct=26.4, size=1048576,
                                                             input_tokens=210805, output_tokens=618175)
                              and live["turn_cache"] == dict(available=True, hit_pct=98.6, cache_read=199490,
                                                             cache_write=0, uncached_input=2792, total_prompt=202282)
                              and live["session_cache"] == dict(available=True, hit_pct=60.0, cache_read=60,
                                                                cache_write=10, uncached_input=30, total_prompt=100,
                                                                turns=4)
                              and live["speed_total_tok_s"] == 45.7 and live["speed_tok_s"] == 12.3
                              and live["tool_time_ms"] == dict(total_ms=1982266.0, last_ms=608.0)
                              and live["account_drift"] is True and live["plan_tier"] == "Google AI Ultra"))
                tests.append(("main session unknown input usage still safely reports available context output",
                              by_cid["main-unrated"]["usage"]["out"] == by_cid["main-unrated"]["tokens"] == 9
                              and by_cid["main-unrated"]["turns"] is None
                              and by_cid["main-unrated"]["speed_tok_s"] == 8.9
                              and by_cid["main-done"]["usage"]["out"] == 0))
                tests.append(("main scoring uses clean=100 drifted=50 stalled=0 and excludes stale ratings",
                              scores == dict(total_n=6, running_n=2, stalled_n=1, idle_n=1, rated_n=3,
                                             clean_n=1, drifted_n=1, stalled_rated_n=1, stale_n=1,
                                             unrated_n=3, clean_pct=33.33, avg_score_points=50.0)
                              and [by_cid[cid]["score_points"] for cid in
                                   ("main-running", "main-idle", "main-stalled", "main-stale")] == [100, 50, 0, None]
                              and by_cid["main-stale"]["outcome"] == "unrated"
                              and by_cid["main-stale"]["rating_label"] == "clean"))
                # Neither construction without history nor the HTTP integration may change these cohorts.
                baseline = build_overview(srv.budget_mod, srv.reg_mod, srv.gate_mod, now=fixed_now)
                snapshot_files = [os.path.join(main_dir, name) for name in os.listdir(main_dir)
                                  if name.endswith(".json") and os.path.isfile(os.path.join(main_dir, name))
                                  and not os.path.islink(os.path.join(main_dir, name))]
                before_main = {path: (os.stat(path).st_mtime_ns, _load_json_safe(path, None))
                               for path in snapshot_files}
                srv.clear_response_cache()  # Session files are bounded by the TTL, and this clock is frozen.
                with patch.object(srv, "agy_sessions_dir", main_dir):
                    c_main_ov, main_ov = http_req(base + "/api/overview")
                tests.append(("GET overview adds main sessions and score summary without changing workers or ledger",
                              c_main_ov == 200 and main_ov["main_sessions"] == mains
                              and main_ov["main_score_summary"] == scores
                              and main_ov["workers"] == baseline["workers"]
                              and main_ov["ledger"] == baseline["ledger"] == child_ledger
                              and baseline["main_sessions"] == []
                              and baseline["main_score_summary"]["avg_score_points"] is None))
                tests.append(("main overview snapshot inspection never writes session records",
                              before_main == {path: (os.stat(path).st_mtime_ns, _load_json_safe(path, None))
                                              for path in snapshot_files}))
                for i in range(21):
                    main_fixture(f"extra-{i:02}", 1000 + i, pid=99)
                main_ratings["extra-20"] = dict(label="clean", ts=fixed_now, rated_through_updated_at=fixed_now)
                main_fixture("seven-day-boundary", 7 * 86400, pid=99)
                capped, full_summary = _read_main_sessions(srv.budget_mod, srv.history_mod, main_dir, now=fixed_now)
                top_two, short_summary = _read_main_sessions(srv.budget_mod, srv.history_mod, main_dir,
                                                            now=fixed_now, limit=2)
                tests.append(("main display cap never truncates seven-day deduplicated scoring totals",
                              len(capped) == 20 and top_two == capped[:2] and short_summary == full_summary
                              and full_summary["total_n"] == 28 and full_summary["rated_n"] == 4
                              and full_summary["clean_n"] == 2 and full_summary["avg_score_points"] == 62.5))
                main_fixture("near-idle", 19.9, event=dict(type="PLANNER_RESPONSE", tool_calls=[]))
                main_fixture("near-stalled", 119.9, event=dict(type="USER_INPUT"))
                main_fixture("future-snapshot", -5)
                main_fixture("invalid-counters", 500, pid=99, steps=True, cwd=None,
                             currentDir="/private/" + "p" * 60, branch="b" * 60 + "\n@",
                             visibleSpeed=float("nan"), totalSpeed=float("inf"), costUsd=float("nan"),
                             sessionCache=dict(totalPrompt=0, turns=True, outputTokens=True),
                             contextWindow=dict(outputTokens=float("nan"), output_tokens=7))
                edge_mains, _ = _read_main_sessions(srv.budget_mod, srv.history_mod, main_dir,
                                                    now=fixed_now, limit=100)
                edges = {item["conversation_id"]: item for item in edge_mains}
                tests.append(("main state thresholds remain running just below 20s and 120s and clamp future idle",
                              edges["near-idle"]["state"] == edges["near-stalled"]["state"]
                                  == edges["future-snapshot"]["state"] == "running"
                              and edges["future-snapshot"]["idle_sec"] == 0.0))
                invalid = edges["invalid-counters"]
                tests.append(("main counters reject booleans and nonfinite numbers and cap project and branch labels",
                              invalid["usage"]["out"] == invalid["tokens"] == 7
                              and invalid["step_count"] == 0 and invalid["turns"] is None
                              and invalid["speed_tok_s"] is None and invalid["cost_api_eq"] is None
                              and invalid["project"] == "p" * 48 and invalid["branch"] == "b" * 48
                              and bool(json.dumps(invalid, allow_nan=False))))
                main_ratings["main-running"]["rated_through_updated_at"] = fixed_now - 2
                tolerance_rows, _ = _read_main_sessions(srv.budget_mod, srv.history_mod, main_dir, now=fixed_now)
                tolerance_rating = next(item for item in tolerance_rows if item["conversation_id"] == "main-running")
                main_ratings["main-running"]["rated_through_updated_at"] = fixed_now - 2.01
                resumed_rows, _ = _read_main_sessions(srv.budget_mod, srv.history_mod, main_dir, now=fixed_now)
                resumed_rating = next(item for item in resumed_rows if item["conversation_id"] == "main-running")
                tests.append(("main rating watermark allows one second of tolerance then invalidates a resumed rating",
                              tolerance_rating["score_points"] == 100 and not tolerance_rating["rating_stale"]
                              and resumed_rating["score_points"] is None and resumed_rating["rating_stale"]))
                main_ratings["main-running"]["rated_through_updated_at"] = fixed_now
                with patch.object(srv.budget_mod, "load_main_outcomes", return_value={}):
                    _, unrated_scores = _read_main_sessions(srv.budget_mod, srv.history_mod, main_dir, now=fixed_now)
                tests.append(("main scoring leaves percentages and average null without current ratings",
                              unrated_scores["rated_n"] == 0 and unrated_scores["clean_pct"] is None
                              and unrated_scores["avg_score_points"] is None))
                # A default sentinel keeps AGY_BRAIN_DIR; explicit roots ignore that host override.
                alternate_brain = os.path.join(main_root, "alternate-brain")
                alternate_logs = os.path.join(alternate_brain, "main-running", ".system_generated", "logs")
                os.makedirs(alternate_logs)
                with open(os.path.join(alternate_logs, "transcript.jsonl"), "w") as stream:
                    stream.write('{"type":"USER_INPUT"}\n')
                with patch.dict(os.environ, AGY_MAIN_SESSIONS_DIR=main_dir, AGY_BRAIN_DIR=alternate_brain):
                    defaults, _ = _read_main_sessions(srv.budget_mod, srv.history_mod,
                                                      srv.history_mod._DEFAULT_AGY_SESSIONS, now=fixed_now)
                    explicit, _ = _read_main_sessions(srv.budget_mod, srv.history_mod, main_dir, now=fixed_now)
                tests.append(("main default sentinel honors brain override while explicit paths stay isolated",
                              next(item for item in defaults if item["conversation_id"] == "main-running")["last_activity"] == "thinking"
                              and next(item for item in explicit if item["conversation_id"] == "main-running")["last_activity"]
                                  == "tool: read_file, shell.exec"))
                main_fixture("snapshot-malformed", 10, pid=99,
                             contextWindow=dict(contextWindowSize=-1, totalInputTokens="x",
                                                totalOutputTokens=True, usedPercentage=float("inf")),
                             turnCache=dict(available=False, cacheRead=-5, cacheWrite="x",
                                            hitRate=float("nan"), totalPrompt=None, uncachedInput=True),
                             sessionCache=dict(available=True, cacheRead=float("inf"), cacheWrite=-1,
                                               hitRate="high", totalPrompt={}, uncachedInput=-2, turns="many"),
                             speed=dict(totalSpeed=-4), totalSpeed=float("nan"),
                             toolTime=dict(totalMs=-1, lastMs="soon"),
                             accountDrift=None, planTier="  " + private_email + "  Ultra\n\tPlan  ")
                main_fixture("snapshot-clamped", 11, pid=99,
                             contextWindow=dict(usedPercentage=150.44),
                             turnCache=dict(hitRate=250.0), sessionCache=dict(hitRate=-3.0),
                             toolTime=dict(totalMs=12.34))
                snap_rows, _ = _read_main_sessions(srv.budget_mod, srv.history_mod, main_dir,
                                                   now=fixed_now, limit=100)
                snap_by_cid = {item["conversation_id"]: item for item in snap_rows}
                bad = snap_by_cid["snapshot-malformed"]
                absent = snap_by_cid["main-done"]
                clamped = snap_by_cid["snapshot-clamped"]
                tests.append(("main session absent and malformed snapshot values degrade without raising",
                              bad["context_window"] is None
                              and bad["turn_cache"] == dict(available=False, hit_pct=None, cache_read=None,
                                                            cache_write=None, uncached_input=None, total_prompt=None)
                              and bad["session_cache"] == dict(available=True, hit_pct=None, cache_read=None,
                                                               cache_write=None, uncached_input=None,
                                                               total_prompt=None, turns=None)
                              and bad["speed_total_tok_s"] is None and bad["tool_time_ms"] is None
                              and bad["account_drift"] is False and bad["plan_tier"] == "Ultra Plan"
                              and absent["context_window"] is None and absent["turn_cache"] is None
                              and absent["session_cache"] is None and absent["speed_total_tok_s"] is None
                              and absent["tool_time_ms"] is None and absent["account_drift"] is False
                              and absent["plan_tier"] == ""
                              and clamped["context_window"] == dict(used_pct=100.0, size=None,
                                                                    input_tokens=None, output_tokens=None)
                              and clamped["turn_cache"]["hit_pct"] == 100.0
                              and clamped["session_cache"]["hit_pct"] == 0.0
                              and clamped["tool_time_ms"] == dict(total_ms=12.3, last_ms=None)
                              and bool(json.dumps(snap_rows, allow_nan=False))))
                tests.append(("main session snapshot serialization contains no PII keys, drift email, cwd or transcript path",
                              all(secret not in json.dumps(snap_rows, allow_nan=False) for secret in
                                  ("accountEmail", "sessionAccountEmail", private_email, "cwd",
                                   "transcriptPath", private_cwd, private_transcript))
                              and snap_by_cid["main-running"]["account_drift"] is True))

            invalid_main_root = os.path.join(td, 'invalid-main-root')
            os.makedirs(invalid_main_root)
            linked_main_dir = os.path.join(invalid_main_root, "linked-sessions")
            os.symlink(main_dir, linked_main_dir)
            with patch.object(srv.history_mod, "default_agy_sessions_dir",
                              side_effect=AssertionError("implicit host session discovery")), \
                 patch.object(srv.budget_mod, "load_runs", side_effect=AssertionError("invalid session root read ledger")):
                empty_results = [_read_main_sessions(srv.budget_mod, srv.history_mod, root, now=fixed_now)
                                 for root in (None, "", os.path.join(invalid_main_root, "missing"), linked_main_dir,
                                              os.path.join(main_dir, "main-running.json"))]
            tests.append(("main absent, empty, missing, symlink and file roots are isolated empty cohorts",
                          all(rows == [] and score["total_n"] == 0 and score["avg_score_points"] is None
                              for rows, score in empty_results)))

            # HUD-independent transcripts use their explicit sibling root even
            # when sessions/ is absent; never consult the host brain override.
            hudless_root = os.path.join(td, 'hudless-main')
            hudless_sessions = os.path.join(hudless_root, 'sessions')
            hudless_brain = os.path.join(hudless_root, 'brain')

            def brain_fixture(cid, age, mid_turn=False):
                logs = os.path.join(hudless_brain, cid, '.system_generated', 'logs')
                os.makedirs(logs)
                updated = fixed_now - age
                events = [dict(type='PLANNER_RESPONSE', created_at=updated - 2,
                               model='Claude Opus 5.5 (High)', input_tokens=100, output_tokens=10,
                               content=private_prompt, tool_calls=[]),
                          dict(type='PLANNER_RESPONSE', created_at=updated,
                               model='Claude Opus 5.5 (High)', input_tokens=200, cache_read_tokens=800,
                               output_tokens=20, content=private_prompt, tool_calls=[])]
                if mid_turn:
                    events.append(dict(type='USER_INPUT', created_at=updated, text=private_prompt))
                path = os.path.join(logs, 'transcript.jsonl')
                with open(path, 'w', encoding='utf-8') as stream:
                    stream.write(''.join(json.dumps(event) + '\n' for event in events))
                os.utime(path, (updated, updated))
                return path

            brain_paths = [brain_fixture(cid, age, mid) for cid, age, mid in (
                ('brain-running', 29.9, False), ('brain-idle', 30, False),
                ('brain-stalled', 120, True), ('brain-turn', 119.9, True),
                ('brain-done', 1800, False), ('brain-idle-end', 1799.9, False),
                ('brain-child', 1, False), ('brain-old', 7 * 86400 + 1, False))]
            brain_outcomes = {'brain-running': dict(label='clean', ts=fixed_now - 100,
                                                    rated_through_updated_at=fixed_now - 90)}
            with patch.object(srv.budget_mod, 'load_runs', return_value=[dict(adapter='agy-native', child_conv_id='brain-child')]), \
                 patch.object(srv.budget_mod, 'load_main_outcomes', return_value=brain_outcomes), \
                 patch.object(srv.budget_mod, 'price_usage', return_value=(0.25, None)), \
                 patch.dict(os.environ, AGY_BRAIN_DIR=os.path.join(td, 'forbidden-host-brain')):
                transcript_rows, transcript_scores = _read_main_sessions(
                    srv.budget_mod, srv.history_mod, hudless_sessions, now=fixed_now)
                transcript_by_id = {r['conversation_id']: r for r in transcript_rows}
                tests.append(('Wave-1 HUD-less main sessions scan brain without a sessions directory',
                              not os.path.exists(hudless_sessions) and len(transcript_rows) == 6
                              and all(r['source'] == 'transcript' for r in transcript_rows)
                              and transcript_scores['total_n'] == 6))
                tests.append(('Wave-1 transcript-only state boundaries and liveness are empirical',
                              {cid: r['state'] for cid, r in transcript_by_id.items()} == {
                                  'brain-running': 'running', 'brain-idle': 'idle', 'brain-stalled': 'stalled',
                                  'brain-turn': 'running', 'brain-done': 'done', 'brain-idle-end': 'idle'}
                              and all(r['pid_alive'] == (r['state'] != 'done') and not r['killable'] for r in transcript_rows)))
                transcript_live = transcript_by_id['brain-running']
                tests.append(('Wave-1 transcript-only model, counters, warm cache and price are complete',
                              transcript_live['turns'] == transcript_live['step_count'] == 2
                              and transcript_live['tokens'] == 1130 and transcript_live['usage']['out'] == 30
                              and transcript_live['warm_cache_hit_pct'] == 80 and transcript_live['cost_api_eq'] == 0.5
                              and transcript_live['model'] == 'Claude Opus 5.5 (High)'
                              and transcript_live['model_short'] == 'claude-opus-5-5' and transcript_live['thinking'] == 'high'))
                tests.append(('Wave-1 transcript-only sessions honor rating watermarks and child isolation',
                              transcript_live['rating_stale'] and transcript_live['outcome'] == 'unrated'
                              and transcript_live['rating_label'] == 'clean' and transcript_live['score_points'] is None
                              and 'brain-child' not in transcript_by_id and 'brain-old' not in transcript_by_id))
                tests.append(('Wave-1 transcript session JSON contains no prompts, emails or local paths',
                              all(secret not in json.dumps(transcript_rows) for secret in
                                  (private_prompt, private_email, hudless_root, 'transcript.jsonl', 'created_at', 'content'))))
                os.makedirs(hudless_sessions)
                for cid, age in (('brain-running', 90), ('brain-idle', 35), ('brain-done', 0), ('hud-only', 1)):
                    _atomic_write_json(os.path.join(hudless_sessions, cid + '.json'), dict(
                        conversationId=cid, firstSeenAt=fixed_now - 600, updatedAt=fixed_now - age,
                        agyPid=99, cwd='/private/demo-project', branch='feature/retained',
                        modelDisplayName='HUD model', speed=dict(visibleSpeed=12),
                        contextWindow=dict(contextWindowSize=1000), sessionCache=dict(totalPrompt=5, turns=1)))
                before_hudless = {path: os.stat(path).st_mtime_ns for path in brain_paths}
                merged_rows, _ = _read_main_sessions(srv.budget_mod, srv.history_mod, hudless_sessions, now=fixed_now)
                merged = {r['conversation_id']: r for r in merged_rows}
                merged_live = merged['brain-running']
                tests.append(('Wave-1 newer transcript replaces stale HUD usage and re-evaluates dead-PID state',
                              merged_live['source'] == 'hud+transcript' and merged_live['state'] == 'running'
                              and merged_live['pid_alive'] and merged_live['updated_at'] == fixed_now - 29.9
                              and merged_live['tokens'] == 1130 and merged_live['turns'] == 2
                              and merged_live['rating_stale'] and merged_live['model'] == transcript_live['model']))
                tests.append(('Wave-1 merged transcript preserves HUD project, branch, speed and context window',
                              merged_live['project'] == 'demo-project' and merged_live['branch'] == 'feature/retained'
                              and merged_live['speed_tok_s'] == 12 and merged_live['context_window']['size'] == 1000))
                tests.append(('Wave-1 equal five-second delta and older transcripts do not replace HUD snapshots',
                              merged['brain-idle']['source'] == merged['brain-done']['source'] == merged['hud-only']['source'] == 'hud'
                              and merged['brain-idle']['turns'] == 1 and merged['brain-done']['tokens'] == 5))
                tests.append(('Wave-1 main transcript reads do not modify source files',
                              before_hudless == {path: os.stat(path).st_mtime_ns for path in brain_paths}))
                srv.clear_response_cache()
                with patch.object(srv, 'agy_sessions_dir', hudless_sessions):
                    c_hudless, hudless_ov = http_req(base + '/api/overview')
                tests.append(('Wave-1 overview exposes merged transcript main sessions', c_hudless == 200
                              and hudless_ov['main_sessions'] == merged_rows))
                _atomic_write_json(os.path.join(hudless_sessions, 'brain-stalled.json'), dict(
                    conversationId='brain-stalled', firstSeenAt=fixed_now - 700, updatedAt=fixed_now - 600,
                    agyPid=99, sessionCache=dict(totalPrompt=999, turns=9)))
                top_main, _ = _read_main_sessions(srv.budget_mod, srv.history_mod, hudless_sessions,
                                                  now=fixed_now, limit=1)
                tests.append(('Round-2 transcript reconciliation precedes state-priority pagination',
                              len(top_main) == 1 and top_main[0]['conversation_id'] == 'brain-stalled'
                              and top_main[0]['source'] == 'hud+transcript' and top_main[0]['state'] == 'stalled'))
                for cid, text in (('empty-main', ''), ('malformed-main', '{broken\n[]\n42\n'), ('empty-only', '')):
                    path = brain_fixture(cid, 0)
                    with open(path, 'w', encoding='utf-8') as stream:
                        stream.write(text)
                    os.utime(path, (fixed_now, fixed_now))
                    if cid != 'empty-only':
                        _atomic_write_json(os.path.join(hudless_sessions, cid + '.json'), dict(
                            conversationId=cid, updatedAt=fixed_now - 10, agyPid=99,
                            sessionCache=dict(totalPrompt=100, turns=5)))
                        brain_outcomes[cid] = dict(label='clean', ts=fixed_now, rated_through_updated_at=fixed_now - 10)
                guarded_mains, _ = _read_main_sessions(srv.budget_mod, srv.history_mod, hudless_sessions, now=fixed_now)
                guarded_by_id = {r['conversation_id']: r for r in guarded_mains}
                tests.append(('Round-2 empty or malformed transcripts never erase HUD counters or advance ratings',
                              all(guarded_by_id[cid]['source'] == 'hud' and guarded_by_id[cid]['tokens'] == 100
                                  and guarded_by_id[cid]['turns'] == 5 and guarded_by_id[cid]['updated_at'] == fixed_now - 10
                                  and not guarded_by_id[cid]['rating_stale'] and guarded_by_id[cid]['score_points'] == 100
                                  for cid in ('empty-main', 'malformed-main'))))
                tests.append(('Round-2 empty transcript-only files are not phantom main sessions', 'empty-only' not in guarded_by_id))

            # Astra P2 #3/#4: empty-object and partial transcripts preserve complete HUD usage.
            for cid, payload in (('hud-empty-obj', '{}\n'), ('hud-unexpected-obj', '{"unexpected": true}\n')):
                path = brain_fixture(cid, 0)
                with open(path, 'w', encoding='utf-8') as stream:
                    stream.write(payload)
                os.utime(path, (fixed_now, fixed_now))
                _atomic_write_json(os.path.join(hudless_sessions, cid + '.json'), dict(
                    conversationId=cid, updatedAt=fixed_now - 60, agyPid=99,
                    sessionCache=dict(totalPrompt=640, outputTokens=25, turns=7)))
            baseline_hud = {r['conversation_id']: r for r in _read_main_sessions(
                srv.budget_mod, srv.history_mod, hudless_sessions, now=fixed_now)[0]}
            guarded_obj_mains, _ = _read_main_sessions(
                srv.budget_mod, srv.history_mod, hudless_sessions, now=fixed_now)
            guarded_obj = {r['conversation_id']: r for r in guarded_obj_mains}
            tests.append(('Astra P2 #3: {} and unexpected-key transcripts do not wipe valid HUD usage',
                          all(guarded_obj[cid]['source'] == 'hud'
                              and guarded_obj[cid]['tokens'] == baseline_hud[cid]['tokens'] == 665
                              and guarded_obj[cid]['usage'] == baseline_hud[cid]['usage']
                              and guarded_obj[cid]['turns'] == 7
                              and guarded_obj[cid]['cost_api_eq'] == baseline_hud[cid]['cost_api_eq']
                              and guarded_obj[cid]['updated_at'] == fixed_now - 60
                              for cid in ('hud-empty-obj', 'hud-unexpected-obj'))))
            # A real non-planner event (turns=0, zero tokens) merges state but keeps HUD usage counters.
            path = brain_fixture('hud-user-only', 0)
            with open(path, 'w', encoding='utf-8') as stream:
                stream.write(json.dumps(dict(type='USER_INPUT', created_at=fixed_now - 1, text=private_prompt)) + '\n')
            os.utime(path, (fixed_now, fixed_now))
            _atomic_write_json(os.path.join(hudless_sessions, 'hud-user-only.json'), dict(
                conversationId='hud-user-only', updatedAt=fixed_now - 60, agyPid=99,
                sessionCache=dict(totalPrompt=640, outputTokens=25, turns=7)))
            user_only_rows, _ = _read_main_sessions(
                srv.budget_mod, srv.history_mod, hudless_sessions, now=fixed_now)
            user_only = {r['conversation_id']: r for r in user_only_rows}['hud-user-only']
            tests.append(('Astra P2 #3: zero-planner-usage summary merges metadata without zeroing HUD usage',
                          user_only['source'] == 'hud+transcript' and user_only['updated_at'] >= fixed_now - 1
                          and user_only['tokens'] == 665 and user_only['turns'] == 7
                          and user_only['usage']['in_total'] == 640))

            bounded_cid = 'hud-partial-bounded'
            _atomic_write_json(os.path.join(hudless_sessions, bounded_cid + '.json'), dict(
                conversationId=bounded_cid, updatedAt=fixed_now - 60, agyPid=99,
                sessionCache=dict(totalPrompt=555, outputTokens=15, turns=4)))
            before_bounded = {r['conversation_id']: r for r in _read_main_sessions(
                srv.budget_mod, srv.history_mod, hudless_sessions, now=fixed_now)[0]}[bounded_cid]
            bounded_tpath = brain_fixture(bounded_cid, 5)
            with open(bounded_tpath, 'a', encoding='utf-8') as stream:
                stream.write(json.dumps(dict(type='GENERIC', pad='p' * 4000)) + '\n')
            os.utime(bounded_tpath, (fixed_now, fixed_now))
            srv.history_mod._BRAIN_SUMMARY_CACHE.clear()
            with patch.object(srv.history_mod, '_BRAIN_SUMMARY_MAX_BYTES', 1024):
                partial_rows, _ = _read_main_sessions(
                    srv.budget_mod, srv.history_mod, hudless_sessions, now=fixed_now)
            srv.history_mod._BRAIN_SUMMARY_CACHE.clear()
            partial_row = {r['conversation_id']: r for r in partial_rows}[bounded_cid]
            print('DBG_PARTIAL', before_bounded, partial_row)
            tests.append(('Astra P2 #4: usage_partial=True summary keeps HUD usage and refreshes metadata',
                          before_bounded['tokens'] == 570
                          and partial_row['source'] == 'hud+transcript'
                          and partial_row['updated_at'] > before_bounded['updated_at']
                          and partial_row['tokens'] == before_bounded['tokens'] == 570
                          and partial_row['usage'] == before_bounded['usage']
                          and partial_row['cost_api_eq'] == before_bounded['cost_api_eq']
                          and partial_row['turns'] == 4 and partial_row['idle_sec'] >= 0))

            tail_logs = os.path.join(brain_dir, "tail-cases", ".system_generated", "logs")
            os.makedirs(tail_logs)
            tail_path = os.path.join(tail_logs, "transcript.jsonl")
            for event, expected in (
                    (dict(type="USER_INPUT", prompt=private_prompt),
                     (True, "thinking", [dict(state="running", at=None, tool="turn", target="user prompt")])),
                    (dict(type="PLANNER_RESPONSE", tool_calls=[]), (False, "waiting for user", [])),
                    (dict(type="GENERIC", status="RUNNING", command=private_prompt),
                     (True, "running command", [])),
                    (dict(type="GENERIC", status="DONE"), (False, "tool done", [])),
                    (dict(type="PLANNER_RESPONSE", tool_calls=[dict(name=private_email), dict(name="safe-tool")]),
                     (True, "tool: safe-tool", [dict(state="running", at=None, tool="safe-tool", target="")]))):
                with open(tail_path, "w") as stream:
                    stream.write(json.dumps(event) + "\n")
                tests.append((f"transcript tail reports safe metadata {expected!r}",
                              _inspect_transcript_tail(brain_dir, "tail-cases") == expected))
            with open(tail_path, "wb") as stream:
                stream.write(b"x" * 40000 + b'\n{"type":"USER_INPUT"}\nnot json\n{"type":"GENERIC"}')
            with patch.object(os, "read", wraps=os.read) as tail_reads:
                bounded_tail = _inspect_transcript_tail(brain_dir, "tail-cases")
            tests.append(("transcript tail reads at most 32768 bytes and ignores malformed and partial lines",
                          bounded_tail == (True, "thinking", [
                              dict(state="running", at=None, tool="turn", target="user prompt")])
                          and tail_reads.call_count == 1
                          and tail_reads.call_args.args[1] == 32768))

            # Multi-turn tail: chronological last-5 tool steps, safe toolSummary, states and timestamps.
            def trow(offset, **fields):
                return dict(created_at=datetime.datetime.fromtimestamp(
                    fixed_now - 600 + offset, tz=datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    **fields)

            multi_rows = [
                trow(10, type="USER_INPUT", content=private_prompt),
                trow(20, type="PLANNER_RESPONSE", thinking=private_prompt, tool_calls=[
                    dict(name="read_file", args=dict(Path="/private/a.py")),
                    dict(name="run_command", args=dict(
                        toolSummary="  Verify\n/private/secret-dir/build.py for " + private_email + "\x00 ",
                        CommandLine="curl -H 'Authorization: Bearer super-secret-token' https://example.invalid",
                        Prompt=private_prompt, Replacement=private_prompt))]),
                trow(30, type="GENERIC", status="DONE", exit_code=0, content=private_prompt),
                trow(35, type="GENERIC", status="DONE", exit_code=0),
                trow(40, type="PLANNER_RESPONSE", tool_calls=[
                    dict(name="edit_file", args=dict(toolSummary="Edit \"config\"", Replacement=private_prompt)),
                    dict(name="run_command", args=dict(toolSummary="Check panel file " * 5)),
                    dict(name="read_file", args=dict(toolSummary={"Path": "/private/raw"})),
                    dict(name="list_files", args=dict(toolSummary="List [path]"))]),
                trow(45, type="GENERIC", status="DONE", exit_code=0),
                trow(50, type="GENERIC", status="DONE", exit_code=0),
                trow(55, type="GENERIC", status="DONE", exit_code=0),
                trow(58, type="GENERIC", status="RUNNING", exit_code=0),
            ]
            with open(tail_path, "w", encoding="utf-8") as stream:
                for row in multi_rows:
                    stream.write(json.dumps(row) + "\n")
                stream.write('{"type":"USER_INPUT","content":"unterminated append')
            mid_multi, act_multi, steps_multi = _inspect_transcript_tail(
                brain_dir, "tail-cases", started_at=fixed_now - 600)
            encoded_steps = json.dumps(steps_multi, allow_nan=False)
            tests.append(("transcript steps keep last 5 chronological tool calls with safe targets and states",
                          mid_multi is True and act_multi == "running command"
                          and [s["tool"] for s in steps_multi] == ["run_command", "edit_file", "run_command",
                                                                   "read_file", "list_files"]
                          and [s["state"] for s in steps_multi] == ["done", "done", "done", "done", "running"]
                          and [s["at"] for s in steps_multi] == [20.0, 40.0, 40.0, 40.0, 40.0]
                          and steps_multi[0]["target"] == "Verify [path] for [email]"
                          and steps_multi[1]["target"] == "Edit \"config\""
                          and steps_multi[2]["target"] == "Check panel file Check panel file Check panel fi"
                          and steps_multi[3]["target"] == ""))
            with open(tail_path, "w", encoding="utf-8") as stream:
                for row in multi_rows[:2]:
                    stream.write(json.dumps(row) + "\n")
            _, _, batch_steps = _inspect_transcript_tail(brain_dir, "tail-cases", started_at=fixed_now - 600)
            encoded_batch = json.dumps(batch_steps, allow_nan=False)
            tests.append(("transcript steps sanitize paths, emails, control chars and never leak raw args or secrets",
                          [s["target"] for s in batch_steps] == ["", "Verify [path] for [email]"]
                          and [s["at"] for s in batch_steps] == [20.0, 20.0]
                          and all(secret not in encoded_steps + encoded_batch for secret in
                                  (private_prompt, "super-secret-token", "private", "example.invalid", "/build.py"))))
            secret_cases = [
                ("Authorization: Bearer demo-token-123", ("demo-token-123", "Authorization")),
                ("Use Bearer abcdef1234567890 now", ("abcdef1234567890",)),
                ("api_key=sk_live_1234567890abcdef password: 'hunter2-secret'", ("sk_live_1234567890abcdef", "hunter2-secret")),
                ("ghp_1234567890abcdefghij and AIza1234567890abcdefghij", ("ghp_1234567890abcdefghij", "AIza1234567890abcdefghij")),
                ("Digest 0123456789abcdef0123456789abcdef", ("0123456789abcdef0123456789abcdef",)),
            ]
            sanitized_cases = [(text, _sanitize_tool_summary(text)) for text, _ in secret_cases]
            tests.append(("toolSummary sanitizer redacts auth headers, token prefixes, key-value and opaque secrets",
                          _sanitize_tool_summary("Check panel tests") == "Check panel tests"
                          and all("[redacted]" in clean and all(tok not in clean for tok in forbidden)
                                  for (_, clean), (_, forbidden) in zip(sanitized_cases, secret_cases))))
            with open(tail_path, "w", encoding="utf-8") as stream:
                stream.write(json.dumps(dict(type="PLANNER_RESPONSE", tool_calls=[dict(
                    name="run_command", args=dict(toolSummary="Authorization: Bearer demo-token-123"))])) + "\n")
            tests.append(("transcript steps apply toolSummary secret redaction end-to-end",
                          "[redacted]" in json.dumps(_inspect_transcript_tail(brain_dir, "tail-cases")[2])
                          and "demo-token-123" not in json.dumps(_inspect_transcript_tail(brain_dir, "tail-cases")[2])))
            tests.append(("transcript steps honor max_steps and reject negative or invalid limits cleanly",
                          len(_inspect_transcript_tail(brain_dir, "tail-cases", started_at=fixed_now - 600,
                                                       max_steps=1)[2]) == 1
                          and _inspect_transcript_tail(brain_dir, "tail-cases", max_steps=0)[2] == []
                          and _inspect_transcript_tail(brain_dir, "tail-cases", max_steps=-3)[2] == []))
            state_results = []
            for final_row, expected_state in (
                    (dict(type="GENERIC", status="RUNNING"), "running"),
                    (dict(type="GENERIC", status="DONE", exit_code=2), "error"),
                    (dict(type="GENERIC", status="DONE", exit_code=0), "done")):
                with open(tail_path, "w", encoding="utf-8") as stream:
                    stream.write(json.dumps(trow(100, type="PLANNER_RESPONSE",
                                                 tool_calls=[dict(name="run_command")])) + "\n")
                    stream.write(json.dumps(trow(110, **final_row)) + "\n")
                state_results.append(_inspect_transcript_tail(brain_dir, "tail-cases")[2][-1]["state"] == expected_state)
            with open(tail_path, "w", encoding="utf-8") as stream:
                stream.write(json.dumps(trow(100, type="PLANNER_RESPONSE",
                                             tool_calls=[dict(name="run_command")])) + "\n")
            state_results.append(_inspect_transcript_tail(brain_dir, "tail-cases")[2][-1]["state"] == "running")
            with open(tail_path, "w", encoding="utf-8") as stream:
                stream.write(json.dumps(dict(type="PLANNER_RESPONSE", created_at="not-a-time",
                                             tool_calls=[dict(name="run_command")])) + "\n")
            state_results.append(_inspect_transcript_tail(brain_dir, "tail-cases", started_at=fixed_now)[2][0]["at"] is None)
            tests.append(("transcript steps reflect running, error and done states plus invalid timestamps",
                          all(state_results)))

            correlated_rows = [
                dict(type="PLANNER_RESPONSE", tool_calls=[
                    dict(id="call-1", name="read_file"),
                    dict(call_id="call-2", name="run_command"),
                    dict(tool_call_id="call-3", name="list_files")]),
                dict(type="GENERIC", tool_call_id="call-2", status="ERROR", exit_code=1),
                dict(type="GENERIC", call_id="call-1", status="RUNNING"),
                dict(type="GENERIC", call_id="call-1", status="DONE", exit_code=0),
                dict(type="GENERIC", id="call-2", status="RUNNING"),
            ]
            corr_steps = _build_tail_steps(correlated_rows, None, 5)
            unmatched_steps = _build_tail_steps([
                dict(type="PLANNER_RESPONSE", tool_calls=[dict(name="read_file"), dict(name="list_files")]),
                dict(type="GENERIC", status="DONE", exit_code=0),
            ], None, 5)
            tests.append(("transcript steps correlate call IDs, keep RUNNING in place and preserve non-final errors",
                          [s["tool"] for s in corr_steps] == ["read_file", "run_command", "list_files"]
                          and [s["state"] for s in corr_steps] == ["done", "error", "running"]
                          and [s["state"] for s in unmatched_steps] == ["done", "running"]))

            os.unlink(tail_path)
            os.symlink(os.path.join(alternate_logs, "transcript.jsonl"), tail_path)
            tests.append(("transcript tail rejects symlink leaves, missing transcripts and traversal IDs",
                          all(_inspect_transcript_tail(brain_dir, cid) == (False, "", [])
                              for cid in ("tail-cases", "missing", "../main-running"))))
            os.unlink(tail_path)
            os.rmdir(tail_logs)
            os.symlink(alternate_logs, tail_logs)
            tests.append(("transcript tail never follows symlink directory components",
                          _inspect_transcript_tail(brain_dir, "tail-cases") == (False, "", [])))

            def evaluated(saved_policy):
                """Saved policy as routing evaluates it: a legacy live_engine never changes the EC ranker."""
                return dict(saved_policy, live_engine='expected_cost')

            # Phase 2 routing reads only cached files, even with stale/missing telemetry.
            snapshot_path = os.path.join(bdir, 'snapshot.json')
            routing_snapshot = _load_json_safe(snapshot_path, {})
            with patch.object(srv.budget_mod, 'collect_live_snapshot', side_effect=AssertionError('routing started collectors')) as collectors, \
                    patch.object(srv, 'maybe_auto_refresh', side_effect=AssertionError('routing scheduled refresh')) as schedule, \
                    patch.object(srv, 'refresh_budget', side_effect=AssertionError('routing refreshed budget')) as refresh:
                c_routing, routing = http_req(base + '/api/routing')
                tests.append(('GET routing returns five roles with candidates, gated-out pairs and both scoreboards',
                              c_routing == 200 and routing['ok'] and routing['simulate_no_burn'] is False
                              and set(routing['roles']) == {'scout', 'fast-task', 'project-coding', 'review', 'advisor'}
                              and routing['role_order'] == list(srv.routing_mod.ROLES)
                              and routing['live_engine'] == 'expected_cost'
                              # Qualified pairs are ranked; quality-excluded ones stay visible only as exclusions.
                              and all(role['candidates'] and role['gated_out']
                                      and role['ec']['ranked'] == [c['pair_id'] for c in role['decision']['ordered_candidates']]
                                      and {c['pair_id'] for c in role['candidates']} - set(role['ec']['ranked'])
                                      == {c['pair_id'] for c in role['gated_out'] if c['reason'] == 'quality_envelope'}
                                      and all(set(role[engine]['ranked']) == {c['pair_id'] for c in role['candidates']
                                                                              if c['qualification_status'] == 'qualified'}
                                              and role[engine]['winner'] in role[engine]['ranked']
                                              and role[engine]['diff_sentence'] for engine in ('ec', 'loss'))
                                      and all('total' in c['ec'] and 'total' in c['loss'] for c in role['candidates'])
                                      for role in routing['roles'].values())
                              and bool(json.dumps(routing, allow_nan=False))))
                tests.append(('GET routing exposes specialty authority metadata and censored timeout survival fields',
                              c_routing == 200 and 'long-context-synthesis' in routing['specialty_catalog']
                              and routing['specialty_catalog']['long-context-synthesis']['requires'] == ['long_ctx_1m']
                              and routing['timeout_model']['kind'] == 'gamma_exponential'
                              and all(role['selected_specialty'] is None and not role['authority_available']
                                      and not role['specialty_fallback']
                                      # A near-tie winner may cost slightly more than the raw EC minimum.
                                      and 0 <= min(c['expected_cost'] for c in role['candidates']
                                                   if c['pair_id'] == role['auto_winner'])
                                      - min(c['expected_cost'] for c in role['candidates']
                                            if c['pair_id'] == role['unconstrained_winner'])
                                      <= role['decision']['near_tie_band'] + 1e-9
                                      and all(isinstance(c['specialty_authorities'], list) and not c['authority_match']
                                              and c['duration_model']['kind'] == 'gamma_exponential'
                                              and c['effective_deadline_s'] == role['deadline_s']
                                              and c['effective_timeout_s'] == srv.routing_mod._derive_execution_timeout(
                                                  c['duration_model'], c['recommended_timeout_s'],
                                                  role.get('complexity_tier') or '')[1]
                                              and 0 < c['timeout_risk_at_budget'] < 1
                                              and 0 < c['expected_occupied_s'] < c['est_dur_s']
                                              and 'timeout' in c['ec'] and 'timeout' in c['loss']
                                              for c in role['candidates']) for role in routing['roles'].values())))
                c_sim, simulated = http_req(base + '/api/routing?simulate_no_burn=1')
                normal_pairs = {c['pair_id']: c for role in routing['roles'].values() for c in role['candidates']}
                sim_pairs = {c['pair_id']: c for role in simulated['roles'].values() for c in role['candidates']}
                tests.append(('GET simulate_no_burn=1 disables the burn overlay without changing policy',
                              c_sim == 200 and simulated['simulate_no_burn'] is True
                              and simulated['policy'] == routing['policy']
                              and any(c['is_burn'] and 0.02 <= c['lambda_pool'] <= 0.25
                                      and sim_pairs[pair]['lambda_pool'] == 1.0 for pair, c in normal_pairs.items())
                              and all(not c['is_burn'] for c in sim_pairs.values())))
                tests.append(('GET routing parses only literal 1 and true as simulate_no_burn',
                              all(http_req(base + '/api/routing?simulate_no_burn=' + value)[1]['simulate_no_burn']
                                  is (value in ('1', 'true'))
                                  for value in ('1', 'true', '0', 'false', 'True', 'TRUE', 'yes', '2', '-1', ''))))
                try:
                    _atomic_write_json(snapshot_path, dict(routing_snapshot, collected_at=fixed_now - 3600))
                    c_stale, stale_routing = http_req(base + '/api/routing')
                    os.unlink(snapshot_path)
                    c_missing, missing_routing = http_req(base + '/api/routing')
                finally:
                    _atomic_write_json(snapshot_path, routing_snapshot)
                tests.append(('GET routing with stale or missing snapshots never refreshes or creates policy',
                              c_stale == c_missing == 200 and stale_routing['budget']['stale']
                              and missing_routing['budget']['stale'] and missing_routing['budget']['collected_at'] is None
                              and not collectors.called and not schedule.called and not refresh.called
                              and not calls and not os.path.exists(routing_path)))

            # Complexity slicing must preserve legacy kwargs for empty/all on every read-only route.
            with patch.object(srv.routing_mod, 'evaluate_routing', return_value={'ok': True, 'roles': {}}) as tier_routing, \
                    patch.object(srv.budget_mod, 'aggregate_usage', return_value={'kpis': {}, 'runs': []}) as tier_usage:
                for endpoint, method in (('/api/usage', 'GET'), ('/api/routing', 'GET'),
                                         ('/api/routing/preview', 'GET'), ('/api/routing', 'POST'),
                                         ('/api/routing/preview', 'POST')):
                    spy = tier_usage if endpoint == '/api/usage' else tier_routing
                    default_kwargs = None
                    for value in ('', 'all', 'L1', 'L2', 'L3', 'L4'):
                        spy.reset_mock()
                        srv.clear_response_cache()  # '' and 'all' normalize to one cached reply.
                        if method == 'GET':
                            status, _ = http_req(base + endpoint + '?complexity_tier=' + value)
                        else:
                            status, _ = http_req(base + endpoint, 'POST', {'complexity_tier': value}, {'Origin': base})
                        forwarded = spy.call_args_list[0].kwargs
                        if value == '':
                            default_kwargs = dict(forwarded)
                        tests.append((f'{method} {endpoint} complexity_tier={value!r} forwards only active slices',
                                      status == 200 and (forwarded == default_kwargs and 'complexity_tier' not in forwarded
                                          if value in ('', 'all') else forwarded.get('complexity_tier') == value)))
                    spy.reset_mock()
                    bad_replies = []
                    for value in ('bogus', 'unknown', 'l1'):
                        if method == 'GET':
                            bad_replies.append(http_req(base + endpoint + '?complexity_tier=' + value))
                        else:
                            bad_replies.append(http_req(base + endpoint, 'POST', {'complexity_tier': value}, {'Origin': base}))
                    if method == 'POST':
                        bad_replies.extend(http_req(base + endpoint, 'POST', {'complexity_tier': value}, {'Origin': base})
                                           for value in (None, [], {}, 1))
                    tests.append((f'{method} {endpoint} rejects invalid complexity tiers before evaluation',
                                  all(status == 400 and reply == {'ok': False, 'error': 'Invalid complexity_tier'}
                                      for status, reply in bad_replies) and not spy.called))
            srv.clear_response_cache()  # Drop replies computed by the spies above.

            # Comprehensive dispatch ladder HTTP API (GET/POST /api/routing/ladder).
            with patch.object(srv.budget_mod, 'collect_live_snapshot',
                              side_effect=AssertionError('ladder started collectors')), \
                    patch.object(srv, 'maybe_auto_refresh',
                                 side_effect=AssertionError('ladder scheduled refresh')):
                c_lad, lad_get = http_req(base + '/api/routing/ladder')
                tests.append(('GET /api/routing/ladder returns 200 evidence-aware 4x5 ladder without collectors',
                              c_lad == 200 and lad_get['ok'] is True and lad_get['simulate_no_burn'] is False
                              and [t['id'] for t in lad_get['tiers']] == ['L1', 'L2', 'L3', 'L4']
                              and set(lad_get['grid']) == {'L1', 'L2', 'L3', 'L4'}
                              and all(set(lad_get['grid'][t]) >= {'scout', 'fast-task', 'project-coding', 'review', 'advisor'}
                                      for t in ('L1', 'L2', 'L3', 'L4'))
                              and lad_get['grid']['L1']['review']['applicable'] is False
                              and lad_get['grid']['L2']['review']['applicable'] is False
                              and all(a['total_cells'] == 11 and 'live_score' not in a for a in lad_get['agents'])
                              and len(lad_get['agents']) > 0
                              and bool(json.dumps(lad_get, allow_nan=False))))
                equal_cells = []
                for tier_id, role_id in (('L1', 'scout'), ('L2', 'project-coding'), ('L3', 'review'), ('L4', 'advisor')):
                    cli_plan = srv.routing_mod.plan_for_role(
                        srv.budget_mod, srv.reg_mod, role_id, complexity_tier=tier_id, live_fx=srv.get_live_fx())
                    cell = lad_get['grid'][tier_id][role_id]
                    sliced = http_req(base + '/api/routing?complexity_tier=' + tier_id)[1]['roles'][role_id]
                    cli_order = [c['pair_id'] for c in cli_plan['decision']['ordered_candidates']]
                    equal_cells.append(bool(cli_order) and cell['ordered_pair_ids'] == cli_order == sliced['ec']['ranked']
                                       and cell['winner']['pair_id'] == cli_order[0]
                                       and [c['pair_id'] for c in cell['candidates']] == cli_order
                                       and [c['decision_rank'] for c in cell['candidates']] == list(range(1, len(cli_order) + 1))
                                       and not set(cli_order) & {pid for row in cell['excluded'] for pid in row['pair_ids']}
                                       and {pid: row['reason'] for row in cell['excluded'] for pid in row['pair_ids']}
                                       == cli_plan['decision']['excluded_reasons'])
                tests.append(('Dispatch Now, EC Breakdown and the CLI plan agree on order, winner and exclusions',
                              len(equal_cells) == 4 and all(equal_cells)))
                tests.append(('U01/U02 unrated agents are marked estimated below rated ones and coverage stays a plain count',
                              all(row['evidence_group'] == 'estimated' or row['local_rated_count'] > 0
                                  for a in lad_get['agents'] for row in a['cells'].values())
                              and all([row['evidence_group'] == 'estimated' for row in cell['reliability']]
                                      == sorted(row['evidence_group'] == 'estimated' for row in cell['reliability'])
                                      for tier_cells in lad_get['grid'].values() for cell in tier_cells.values())
                              and all(a['covered_cells'] == len(a['cells']) for a in lad_get['agents'])
                              and [a['agent_id'] for a in lad_get['agents']]
                              == lad_get['reliability_order']['project-coding']))
                c_lad_sim, lad_sim = http_req(base + '/api/routing/ladder?simulate_no_burn=1&conv_id=ladder-conv-1')
                c_lad_0, lad_0 = http_req(base + '/api/routing/ladder?simulate_no_burn=0')
                tests.append(('GET /api/routing/ladder honors simulate_no_burn=1 and =0',
                              c_lad_sim == 200 and lad_sim['simulate_no_burn'] is True
                              and c_lad_0 == 200 and lad_0['simulate_no_burn'] is False
                              and all(c['burn_credit'] == 0.0 and c['ec'] == c['ec_base']
                                      for cell_t in lad_sim['grid'].values() for cell in cell_t.values()
                                      for c in cell['candidates'])))

                with patch.object(srv.routing_mod, 'build_dispatch_ladder',
                                  return_value={'ok': True, 'ladder_spy': True}) as ladder_spy:
                    c_spy, body_spy = http_req(base + '/api/routing/ladder?simulate_no_burn=1&conv_id=%20conv-abc%20')
                    spy_kw = ladder_spy.call_args.kwargs
                    tests.append(('GET /api/routing/ladder forwards simulate_no_burn, conv_id, live_fx and observed spend',
                                  c_spy == 200 and body_spy == {'ok': True, 'ladder_spy': True}
                                  and spy_kw['simulate_no_burn'] is True and spy_kw['conv_id'] == 'conv-abc'
                                  and spy_kw['live_fx'] == srv.get_live_fx()
                                  and spy_kw['observed_30d_api_usd'] == srv.observed_30d_api_eq()
                                  and spy_kw['observed_30d_main_api_usd'] == srv.observed_30d_main_api_eq()))

                c_lad_post, lad_post = http_req(base + '/api/routing/ladder', 'POST', {}, {'Origin': base})
                c_lad_post_draft, lad_post_draft = http_req(
                    base + '/api/routing/ladder', 'POST',
                    {'policy': {'live_engine': 'expected_loss', 'blind_spot_review': False},
                     'simulate_no_burn': True, 'conv_id': 'conv-post-lad'}, {'Origin': base})
                tests.append(('POST /api/routing/ladder returns 200 for empty body and valid draft policy',
                              c_lad_post == 200 and lad_post['ok'] is True and lad_post['simulate_no_burn'] is False
                              and c_lad_post_draft == 200 and lad_post_draft['ok'] is True
                              and lad_post_draft['live_engine'] == 'expected_cost'  # legacy drafts cannot switch the ranker
                              and lad_post_draft['simulate_no_burn'] is True))

                preview_body = {'policy': {'auto_trial': {'bonus_usd': 0.4}, 'burn_guard': {'mode': 'off'}}}
                with patch.object(srv.routing_mod, 'evaluate_routing',
                                  return_value={'ok': True, 'roles': {}}) as prev_spy, \
                        patch.object(srv.routing_mod, 'build_dispatch_ladder',
                                     return_value={'ok': True}) as lad_spy:
                    c_prev_cmp, _ = http_req(base + '/api/routing/preview', 'POST', preview_body, {'Origin': base})
                    c_lad_cmp, _ = http_req(base + '/api/routing/ladder', 'POST', preview_body, {'Origin': base})
                    tests.append(('POST /api/routing/ladder merges draft policy identically to routing preview',
                                  c_prev_cmp == 200 and c_lad_cmp == 200
                                  and prev_spy.call_args.kwargs.get('policy')
                                  == lad_spy.call_args.kwargs.get('policy')
                                  and lad_spy.call_args.kwargs.get('policy') is not None))

                with patch.object(srv.routing_mod, 'build_dispatch_ladder',
                                  return_value={'ok': True}) as bad_lad_spy:
                    bad_ladder_replies = [
                        http_req(base + '/api/routing/ladder', 'POST', body, {'Origin': base})
                        for body in (
                            {'policy': 'not-a-dict'},
                            {'policy': []},
                            {'policy': {'unknown_policy_key': 1}},
                            {'policy': {'live_engine': 'bogus-engine'}},
                            {'policy': {'mode': 'not-a-mode'}},
                            {'policy': {'role_overrides': {'project-coding': {'pin': 'missing-agent:high'}}}},
                            {'policy': {'deny_agents': 'not-a-list'}},
                            {'conv_id': 123},
                        )
                    ]
                    tests.append(('POST /api/routing/ladder rejects invalid policy drafts with 400 before evaluation',
                                  all(status == 400 and reply.get('ok') is False and 'error' in reply
                                      for status, reply in bad_ladder_replies)
                                  and not bad_lad_spy.called))
            tests.append(('ladder HTTP reads and draft previews never persist or mutate saved routing policy',
                          not os.path.exists(routing_path)))

            routing_patch = {'mode': 'manual', 'live_engine': 'expected_loss', 'blind_spot_review': True,
                             'auto_trial': {'enabled': False, 'roles': ['fast-task'], 'max_n': 3,
                                            'bonus_usd': 0.2, 'bonus_loss': 4.0, 'exclude_agents': ['codex']},
                             'role_overrides': {'project-coding': {'pin': 'sol2:max', 'escalate_to': 'sol',
                                                                  'specialty': 'backend-systems',
                                                                  'deadline_s': 180.0, 'timeout_s': 240.0}}}
            with patch.object(srv.budget_mod, 'collect_live_snapshot', side_effect=AssertionError('routing POST started collectors')) as collectors:
                c_saved, saved_routing = http_req(base + '/api/routing/config', 'POST', routing_patch, {'Origin': base})
            policy = saved_routing.get('policy', {})
            tests.append(('POST routing config persists the valid patch as a private isolated policy',
                          c_saved == 200 and set(saved_routing) == {'ok', 'policy', 'routing'} and saved_routing['ok']
                          and policy['mode'] == 'manual' and policy['live_engine'] == 'expected_loss'
                          and policy['blind_spot_review'] is True and policy['auto_trial'] == routing_patch['auto_trial']
                          and policy['role_overrides']['project-coding'] == {'pin': 'sol2:max', 'pin_set_at': fixed_now,
                                                                            'escalate_to': 'sol', 'cooldown_fallback': None,
                                                                            'specialty': 'backend-systems',
                                                                            'deadline_s': 180.0, 'timeout_s': 240.0}
                          and _load_json_safe(routing_path, None) == policy
                          and (fleet_compat.IS_WINDOWS or os.stat(routing_path).st_mode & 0o777 == 0o600)))
            tests.append(('POST routing config returns updated routing and pinned resolution without collectors',
                          c_saved == 200 and saved_routing['routing']['policy'] == evaluated(policy)
                          and saved_routing['routing']['mode'] == 'manual'
                          and saved_routing['routing']['live_engine'] == 'expected_cost'
                          and saved_routing['routing']['roles']['project-coding']['winner']['pair_id'] == 'sol2:max'
                          and saved_routing['routing']['roles']['project-coding']['auto_winner'] != 'sol2:max'
                          and saved_routing['routing']['roles']['project-coding']['winner']['source'] == 'pin'
                          and not collectors.called and bool(json.dumps(saved_routing, allow_nan=False))))
            c_roundtrip, routing_roundtrip = http_req(base + '/api/routing')
            post_role = saved_routing['routing']['roles']['project-coding']
            tests.append(('POST routing config persists specialty and timeout overrides, reflected in subsequent GET authority routing',
                          c_saved == c_roundtrip == 200 and routing_roundtrip['policy'] == evaluated(policy)
                          and routing_roundtrip['roles']['project-coding'] == post_role
                          and post_role['selected_specialty'] == 'backend-systems'
                          and post_role['authority_available'] and not post_role['specialty_fallback']
                          and post_role['winner']['authority_match']
                          and all(c['effective_deadline_s'] == 180.0 and c['effective_timeout_s'] == 240.0
                                  for c in post_role['candidates'])
                          and all(next(c for c in post_role['candidates'] if c['pair_id'] == post_role[engine]['winner'])['authority_match']
                                  for engine in ('ec', 'loss'))))
            c_blocked, blocked_pin = http_req(base + '/api/routing/preview', 'POST', {'policy': {'role_overrides': {
                'review': {'pin': 'k3:low', 'specialty': 'long-context-synthesis'}}}}, {'Origin': base})
            blocked_role = blocked_pin['routing']['roles']['review']
            tests.append(('pin outside the quality envelope is reported as blocked with its reason, never silently ranked',
                          c_blocked == 200 and blocked_role['winner']['source'] == 'pin_blocked_gate'
                          and blocked_role['winner']['pinned_pair_id'] == 'k3:low'
                          and blocked_role['winner']['pinned_unavailable_reason'] == 'quality_envelope'
                          and 'k3:low' not in blocked_role['ec']['ranked']
                          and all(c['capabilities']['long_ctx_1m'] for c in blocked_role['candidates'])
                          and _load_json_safe(routing_path, None) == policy))
            catalog_before = _load_json_safe(routing_path, None)
            custom_role_body = dict(id='data-audit', label='Data Audit', description='Read-only data review',
                                    mode='read-only', min_tier=3, deadline_s=150, inherit_from='review')
            custom_specialty_body = dict(id='data-ops', label='Data Ops', requires=['web_search'], authority_agents=['sol'])
            with patch.object(srv.budget_mod, 'collect_live_snapshot', side_effect=AssertionError('catalog started collectors')) as catalog_collect:
                c_role, role_saved = http_req(base + '/api/routing/roles', 'POST', custom_role_body, {'Origin': base})
                tests.append(('POST routing roles saves a normalized custom role and returns its live routing under the write lock',
                              c_role == 200 and set(role_saved) == {'ok', 'role_id', 'policy', 'routing'}
                              and role_saved['ok'] and role_saved['role_id'] == 'data-audit'
                              and evaluated(role_saved['policy']) == role_saved['routing']['policy']
                              and role_saved['policy'] == _load_json_safe(routing_path, None)
                              and role_saved['policy']['custom_roles']['data-audit']['wait_usd_per_min'] == 0.25
                              and role_saved['policy']['custom_roles']['data-audit']['bad_outcome_usd'] == 2.0
                              and role_saved['routing']['roles']['data-audit']['is_custom']
                              and role_saved['routing']['roles']['data-audit']['inherit_from'] == 'review'))
                c_spec, spec_saved = http_req(base + '/api/routing/specialties', 'POST', custom_specialty_body, {'Origin': base})
                tests.append(('POST routing specialties saves explicit authorities and exposes the custom catalog entry',
                              c_spec == 200 and set(spec_saved) == {'ok', 'specialty_id', 'policy', 'routing'}
                              and spec_saved['ok'] and spec_saved['specialty_id'] == 'data-ops'
                              and evaluated(spec_saved['policy']) == spec_saved['routing']['policy']
                              and spec_saved['policy'] == _load_json_safe(routing_path, None)
                              and spec_saved['routing']['specialty_catalog']['data-ops'] ==
                              dict(label='Data Ops', requires=['web_search'], authority_agents=['sol'], is_custom=True)))
                c_update, updated_role = http_req(base + '/api/routing/roles', 'POST',
                                                  dict(custom_role_body, label='Updated Audit'), {'Origin': base})
                c_spec_update, updated_spec = http_req(base + '/api/routing/specialties', 'POST',
                                                       dict(custom_specialty_body, label='Updated Ops'), {'Origin': base})
                tests.append(('routing catalog POSTs update existing custom definitions without clearing sibling policy',
                              c_update == c_spec_update == 200
                              and updated_role['policy']['custom_roles']['data-audit']['label'] == 'Updated Audit'
                              and updated_spec['routing']['specialty_catalog']['data-ops']['label'] == 'Updated Ops'
                              and updated_spec['policy']['custom_roles']['data-audit']['label'] == 'Updated Audit'
                              and updated_spec['policy']['role_overrides'] == catalog_before['role_overrides']))
                http_req(base + '/api/routing/config', 'POST', {'role_overrides': {
                    'data-audit': {'specialty': 'data-ops'}, 'advisor': {'specialty': 'data-ops'}}}, {'Origin': base})
                c_spec_del, spec_deleted = http_req(base + '/api/routing/specialties/data-ops', 'DELETE', headers={'Origin': base})
                tests.append(('DELETE routing specialties round-trips and clears every selecting role override',
                              c_spec_del == 200 and set(spec_deleted) == {'ok', 'deleted', 'policy', 'routing'}
                              and spec_deleted['ok'] and spec_deleted['deleted'] == 'data-ops'
                              and 'data-ops' not in spec_deleted['policy']['custom_specialties']
                              and 'data-ops' not in spec_deleted['routing']['specialty_catalog']
                              and all(spec_deleted['policy']['role_overrides'][rid]['specialty'] is None
                                      for rid in ('data-audit', 'advisor'))))
                c_role_del, role_deleted = http_req(base + '/api/routing/roles/data-audit', 'DELETE', headers={'Origin': base})
                tests.append(('DELETE routing roles round-trips and prunes its override without changing built-ins',
                              c_role_del == 200 and set(role_deleted) == {'ok', 'deleted', 'policy', 'routing'}
                              and role_deleted['ok'] and role_deleted['deleted'] == 'data-audit'
                              and 'data-audit' not in role_deleted['policy']['custom_roles']
                              and 'data-audit' not in role_deleted['policy']['role_overrides']
                              and 'data-audit' not in role_deleted['routing']['roles']
                              and role_deleted['policy'] == catalog_before
                              and role_deleted['routing']['policy'] == evaluated(catalog_before)
                              and not catalog_collect.called))
            proposal_url = base + '/api/routing/proposals'
            proposal_body = dict(kind='specialty', id='etl-work', spec=dict(
                label='ETL Work', requires=['write'], authority_agents=['sol']), reason='Repeated ETL tasks')
            proposal_path = os.environ['AGY_TAXONOMY_PROPOSALS']
            c_empty, empty_proposals = http_req(base + '/api/routing')
            tests.append(('GET routing exposes empty proposal contract without creating its store',
                          c_empty == 200 and empty_proposals['taxonomy_proposals'] == dict(pending=[], suggested=[])
                          and not os.path.exists(proposal_path) and not os.path.exists(proposal_path + '.lock')))
            c_prop, prop_reply = http_req(proposal_url, 'POST', proposal_body, {'Origin': base})
            tests.append(('POST routing proposals persists normalized pending item without solidifying',
                          c_prop == 200 and set(prop_reply) == {'ok', 'proposal', 'routing'}
                          and prop_reply['proposal']['id'] == 'etl-work'
                          and prop_reply['routing']['taxonomy_proposals']['pending'] == [prop_reply['proposal']]
                          and 'etl-work' not in prop_reply['routing']['specialty_catalog']
                          and _load_json_safe(routing_path, None) == catalog_before))
            c_prop_update, prop_update = http_req(proposal_url, 'POST', dict(
                proposal_body, reason='Six migrations', sample_count=6,
                spec=dict(proposal_body['spec'], label='ETL / SQL')), {'Origin': base})
            c_prop_approve, prop_approve = http_req(proposal_url + '/approve', 'POST', dict(
                kind='specialty', id='etl-work'), {'Origin': base})
            c_prop_get, prop_get = http_req(base + '/api/routing')
            tests.append(('proposal update and approval persist custom specialty in routing.json and subsequent GET',
                          c_prop_update == c_prop_approve == c_prop_get == 200
                          and prop_update['proposal']['created_at'] == prop_reply['proposal']['created_at']
                          and prop_update['proposal']['sample_count'] == 6
                          and set(prop_approve) == {'ok', 'approved', 'policy', 'routing'}
                          and prop_approve['approved']['spec'] == prop_update['proposal']['spec']
                          and prop_approve['policy'] == _load_json_safe(routing_path, None)
                          and prop_get['policy'] == evaluated(prop_approve['policy'])
                          and prop_get['specialty_catalog']['etl-work']['label'] == 'ETL / SQL'
                          and prop_get['taxonomy_proposals']['pending'] == []))
            role_proposal = dict(kind='role', id='etl-review', spec=dict(
                label='ETL Review', mode='read-only', min_tier=3, deadline_s=120, inherit_from='review'))
            c_pr, role_pending = http_req(proposal_url, 'POST', role_proposal, {'Origin': base})
            c_pa, role_approved = http_req(proposal_url + '/approve', 'POST', dict(
                kind='role', id='etl-review', spec=dict(role_proposal['spec'], label='SQL Review')), {'Origin': base})
            tests.append(('proposal role approval accepts edited spec and exposes solidified role',
                          c_pr == c_pa == 200 and role_pending['proposal']['spec']['wait_usd_per_min'] == 0.25
                          and role_approved['policy']['custom_roles']['etl-review']['label'] == 'SQL Review'
                          and role_approved['routing']['roles']['etl-review']['is_custom']))
            http_req(proposal_url, 'POST', dict(proposal_body, id='etl-dismiss'), {'Origin': base})
            c_pd, prop_dismiss = http_req(proposal_url + '/dismiss', 'POST', dict(
                kind='specialty', id='etl-dismiss'), {'Origin': base})
            tests.append(('proposal dismissal removes persisted pending item and records suppression',
                          c_pd == 200 and set(prop_dismiss) == {'ok', 'dismissed', 'routing'}
                          and prop_dismiss['dismissed'] == dict(kind='specialty', id='etl-dismiss', dismissed_at=fixed_now)
                          and prop_dismiss['routing']['taxonomy_proposals']['pending'] == []
                          and _load_json_safe(proposal_path, {})['dismissed'] == [prop_dismiss['dismissed']]))
            cluster_rows = [dict(ts=fixed_now - i, label='docker deploy', role='', agent_id='sol')
                            for i in range(5)]
            with patch.object(srv.budget_mod, 'load_runs', return_value=cluster_rows):
                proposal_fingerprint = (os.stat(proposal_path).st_mtime_ns, open(proposal_path, 'rb').read())
                c_cluster_get, cluster_get = http_req(base + '/api/routing')
                tests.append(('GET routing discovers keyword clusters without writing the proposal cache',
                              c_cluster_get == 200 and cluster_get['taxonomy_proposals']['suggested'][0]['id'] == 'infra-ops'
                              and proposal_fingerprint ==
                              (os.stat(proposal_path).st_mtime_ns, open(proposal_path, 'rb').read())))
                c_cluster_dismiss, cluster_dismiss = http_req(proposal_url + '/dismiss', 'POST', dict(
                    kind='specialty', id='infra-ops'), {'Origin': base})
                tests.append(('HTTP dismissal suppresses read-only auto-discovery without a pending record',
                              c_cluster_dismiss == 200 and cluster_dismiss['routing']['taxonomy_proposals']['suggested'] == []))
                c_cluster_approve, cluster_approve = http_req(proposal_url + '/approve', 'POST', dict(
                    kind='specialty', id='infra-ops',
                    spec=cluster_get['taxonomy_proposals']['suggested'][0]['spec']), {'Origin': base})
                tests.append(('HTTP direct approval solidifies an auto-suggested cluster and clears suppression',
                              c_cluster_approve == 200 and 'infra-ops' in cluster_approve['policy']['custom_specialties']
                              and cluster_approve['routing']['taxonomy_proposals']['suggested'] == []
                              and all(p['id'] != 'infra-ops' for p in _load_json_safe(proposal_path, {})['dismissed'])))
            invalid_proposals = [
                ('', {}), ('', dict(proposal_body, kind='invalid')),
                ('', dict(proposal_body, id='ui-design')),
                ('', dict(proposal_body, id='etl-work')),
                ('', dict(proposal_body, reason='bad\u0085reason')),
                ('', dict(proposal_body, sample_count=True)),
                ('', dict(proposal_body, id='new-invalid', spec=dict(label='Invalid', authority_agents=['missing']))),
                ('/approve', dict(kind='specialty', id='new-invalid', spec={})),
                ('/approve', dict(kind='role', id='review', spec=role_proposal['spec'])),
                ('/dismiss', dict(kind='invalid', id='etl-dismiss')),
                ('/dismiss', dict(kind='specialty', id='BAD')),
            ]
            before_invalid_props = (open(routing_path, 'rb').read(), open(proposal_path, 'rb').read())
            tests.append(('proposal endpoints reject malformed inputs, collisions and unknown authorities with 400',
                          all(http_req(proposal_url + suffix, 'POST', body, {'Origin': base})[0] == 400
                              for suffix, body in invalid_proposals)))
            c_no_prop, no_prop = http_req(proposal_url + '/approve', 'POST', dict(
                kind='specialty', id='missing-proposal'), {'Origin': base})
            tests.append(('approval of missing proposal returns 404 and failed requests preserve stores',
                          c_no_prop == 404 and no_prop['ok'] is False
                          and before_invalid_props == (open(routing_path, 'rb').read(), open(proposal_path, 'rb').read())))
            for kind, incoming in (('role', role_proposal['spec']), ('specialty', proposal_body['spec'])):
                retry_id = 'http-retry-' + kind
                collection = 'roles' if kind == 'role' else 'specialties'
                policy_key = 'custom_roles' if kind == 'role' else 'custom_specialties'
                _, retry_pending = http_req(proposal_url, 'POST', dict(
                    kind=kind, id=retry_id, spec=incoming), {'Origin': base})
                _, direct_write = http_req(base + '/api/routing/' + collection, 'POST', dict(
                    incoming, id=retry_id, label='Direct catalog version'), {'Origin': base})
                before_conflict = (open(routing_path, 'rb').read(), open(proposal_path, 'rb').read())
                c_conflict, conflict_reply = http_req(proposal_url + '/approve', 'POST', dict(
                    kind=kind, id=retry_id), {'Origin': base})
                tests.append(('HTTP approval never overwrites a conflicting direct catalog entry: ' + kind,
                              c_conflict == 400 and conflict_reply['error'] == f'custom {kind} {retry_id!r} already exists'
                              and direct_write['policy'][policy_key][retry_id]['label'] == 'Direct catalog version'
                              and before_conflict == (open(routing_path, 'rb').read(), open(proposal_path, 'rb').read())))
                # Recreate the state after policy commit but before successful
                # proposal cleanup, then exercise the identical retry via HTTP.
                http_req(base + '/api/routing/' + collection, 'POST', dict(incoming, id=retry_id), {'Origin': base})
                c_retry, retry_reply = http_req(proposal_url + '/approve', 'POST', dict(
                    kind=kind, id=retry_id), {'Origin': base})
                tests.append(('HTTP approval cleans up an already-committed identical proposal: ' + kind,
                              c_retry == 200 and retry_reply['approved']['spec'] == retry_pending['proposal']['spec']
                              and retry_reply['policy'][policy_key][retry_id] == retry_pending['proposal']['spec']
                              and all(p['id'] != retry_id for p in retry_reply['routing']['taxonomy_proposals']['pending'])))
                http_req(base + '/api/routing/' + collection + '/' + retry_id, 'DELETE', headers={'Origin': base})

            before_migration_policy = _load_json_safe(routing_path, {})
            legacy_http_policy = dict(before_migration_policy, custom_specialties=dict(
                before_migration_policy['custom_specialties'],
                **{'ui-design': dict(label='Legacy UI Design'), 'test-suite': dict(label='Legacy Tests')}))
            _atomic_write_json(routing_path, legacy_http_policy)
            legacy_http_fingerprint = (os.stat(routing_path).st_mtime_ns, open(routing_path, 'rb').read())
            c_migrated_get, migrated_get = http_req(base + '/api/routing')
            c_migrated_preview, migrated_preview = http_req(base + '/api/routing/preview', 'POST',
                                                            dict(policy={'mode': 'manual'}), {'Origin': base})
            tests.append(('HTTP routing GET and preview tolerate legacy specialty collisions without disk repair',
                          c_migrated_get == c_migrated_preview == 200
                          and migrated_get['specialty_catalog']['ui-design']['is_custom'] is False
                          and migrated_get['specialty_catalog']['test-suite']['is_custom'] is False
                          and migrated_get['policy']['custom_specialties'] == before_migration_policy['custom_specialties']
                          and migrated_preview['routing']['mode'] == 'manual'
                          and legacy_http_fingerprint ==
                          (os.stat(routing_path).st_mtime_ns, open(routing_path, 'rb').read())))
            tests.append(('HTTP routing config strictly rejects explicit built-in specialty collisions after migration',
                          all(http_req(base + '/api/routing/config', 'POST', dict(
                              custom_specialties={sid: dict(label='New collision')}), {'Origin': base})[0] == 400
                              for sid in ('ui-design', 'test-suite'))
                          and legacy_http_fingerprint ==
                          (os.stat(routing_path).st_mtime_ns, open(routing_path, 'rb').read())))
            c_migrated_save, migrated_save = http_req(base + '/api/routing/config', 'POST',
                                                      dict(mode=before_migration_policy['mode']), {'Origin': base})
            tests.append(('HTTP unrelated policy save succeeds and persists the migrated specialty definitions',
                          c_migrated_save == 200 and migrated_save['policy'] == before_migration_policy
                          and _load_json_safe(routing_path, {}) == before_migration_policy))

            unsafe_http_before = (os.stat(routing_path).st_mtime_ns, open(routing_path, 'rb').read(),
                                  os.stat(proposal_path).st_mtime_ns, open(proposal_path, 'rb').read())
            for value in ('\x00', '\x1f', '\x7f', '\x80', '\x9f', '\ud800', '\udfff', '\udc00\ud800'):
                unsafe_requests = [
                    ('/api/routing/roles', dict(role_proposal['spec'], id='unsafe-role', label='Bad' + value)),
                    ('/api/routing/roles', dict(role_proposal['spec'], id='unsafe-role', description='Bad' + value)),
                    ('/api/routing/specialties', dict(id='unsafe-specialty', label='Bad' + value)),
                    ('/api/routing/proposals', dict(kind='specialty', id='unsafe-proposal',
                                                   spec=dict(label='Bad' + value))),
                    ('/api/routing/proposals', dict(kind='specialty', id='unsafe-proposal',
                                                   spec=dict(label='Valid'), reason='Bad' + value)),
                    ('/api/routing/proposals', dict(kind='role', id='unsafe-proposal',
                                                   spec=dict(role_proposal['spec'], description='Bad' + value))),
                    ('/api/routing/proposals/approve', dict(kind='specialty', id='unsafe-proposal',
                                                           spec=dict(label='Bad' + value))),
                ]
                tests.append(('HTTP rejects non-UTF-8 and control text with 400: U+' + f'{ord(value[0]):04X}',
                              all(http_req(base + path, 'POST', body, {'Origin': base})[0] == 400
                                  for path, body in unsafe_requests)))
            for field in ('mode', 'inherit_from'):
                for value in ([], {}):
                    malformed_spec = dict(role_proposal['spec'], **{field: value})
                    malformed_requests = [
                        ('/api/routing/roles', dict(malformed_spec, id='bad-role-type')),
                        ('/api/routing/proposals', dict(kind='role', id='bad-role-type', spec=malformed_spec)),
                        ('/api/routing/proposals/approve', dict(kind='role', id='bad-role-type', spec=malformed_spec)),
                        ('/api/routing/config', dict(custom_roles={'bad-role-type': malformed_spec})),
                        ('/api/routing/preview', dict(policy=dict(custom_roles={'bad-role-type': malformed_spec}))),
                    ]
                    tests.append(('HTTP custom role non-string field returns 400 instead of 500: '
                                  + field + '/' + type(value).__name__,
                                  all(http_req(base + path, 'POST', body, {'Origin': base})[0] == 400
                                      for path, body in malformed_requests)))
            tests.append(('HTTP malformed text and role fields leave both stores byte/mtime-identical',
                          unsafe_http_before == (os.stat(routing_path).st_mtime_ns, open(routing_path, 'rb').read(),
                                                 os.stat(proposal_path).st_mtime_ns, open(proposal_path, 'rb').read())))
            original_cache = _load_json_safe(proposal_path, {})
            good_http_cache = dict(kind='specialty', id='valid-http-cache', label='Valid Cache', description='',
                                   spec=dict(label='Valid Cache', requires=[], authority_agents=[]),
                                   reason='', source='agent', sample_count=1, created_at=fixed_now, updated_at=fixed_now)
            corrupt_http_cache = [
                dict(good_http_cache, id='bad-http-cache', spec=dict(label='Bad\ud800')),
                dict(good_http_cache, id='bad-http-cache', reason='Bad\udfff'),
                dict(good_http_cache, id='bad-http-cache', metadata={'invalid': '\ud800'}),
                dict(good_http_cache, id='bad-http-cache', spec=dict(label='Bad\x9f')),
                dict(good_http_cache, id='bad-http-cache', kind='role', spec=dict(role_proposal['spec'], mode=[])),
                dict(good_http_cache, id='bad-http-cache', kind='role', spec=dict(role_proposal['spec'], inherit_from={})),
            ]
            with open(proposal_path, 'w', encoding='ascii') as stream:
                json.dump(dict(version=1, proposals=[good_http_cache, *corrupt_http_cache], dismissed=[]),
                          stream, ensure_ascii=True)
            bad_http_cache_before = (os.stat(proposal_path).st_mtime_ns, open(proposal_path, 'rb').read())
            c_bad_cache, bad_cache_get = http_req(base + '/api/routing')
            tests.append(('GET routing skips corrupt cached entries while retaining valid proposals without disk writes',
                          c_bad_cache == 200 and bad_cache_get['taxonomy_proposals']['pending'] == [good_http_cache]
                          and bad_http_cache_before == (os.stat(proposal_path).st_mtime_ns, open(proposal_path, 'rb').read())))
            with open(proposal_path, 'wb') as stream:
                stream.write(b'\xff')
            raw_cache_before = (os.stat(proposal_path).st_mtime_ns, open(proposal_path, 'rb').read())
            c_raw_cache, raw_cache_get = http_req(base + '/api/routing')
            tests.append(('GET routing ignores non-UTF-8 proposal files without disk repair',
                          c_raw_cache == 200 and raw_cache_get['taxonomy_proposals']['pending'] == []
                          and raw_cache_before == (os.stat(proposal_path).st_mtime_ns, open(proposal_path, 'rb').read())))
            _atomic_write_json(proposal_path, original_cache)
            for collection, item_id in (('specialties', 'etl-work'), ('specialties', 'infra-ops'), ('roles', 'etl-review')):
                http_req(base + '/api/routing/' + collection + '/' + item_id, 'DELETE', headers={'Origin': base})
            tests.append(('proposal HTTP self-tests restore the prior routing policy',
                          _load_json_safe(routing_path, None) == catalog_before))
            catalog_fingerprint = (os.stat(routing_path).st_mtime_ns, open(routing_path, 'rb').read())
            for collection, builtin in (('roles', 'review'), ('specialties', 'frontend-ux')):
                c_builtin, builtin_reply = http_req(base + '/api/routing/' + collection + '/' + builtin,
                                                   'DELETE', headers={'Origin': base})
                c_missing, missing_reply = http_req(base + '/api/routing/' + collection + '/missing-id',
                                                   'DELETE', headers={'Origin': base})
                tests.append((f'routing {collection} DELETE refuses built-ins with 400 and reports missing IDs with 404',
                              c_builtin == 400 and c_missing == 404 and builtin_reply['ok'] is False
                              and missing_reply['ok'] is False and builtin_reply['error'] and missing_reply['error']))
            invalid_catalog = [('/api/routing/roles', {}), ('/api/routing/roles', dict(custom_role_body, min_tier=5)),
                               ('/api/routing/roles', dict(custom_role_body, id='review')),
                               ('/api/routing/roles', dict(custom_role_body, unexpected=True)),
                               ('/api/routing/specialties', []), ('/api/routing/specialties', {'id': 'bad-spec'}),
                               ('/api/routing/specialties', dict(custom_specialty_body, authority_agents=['missing']))]
            tests.append(('routing catalog POSTs reject invalid bodies, built-in collisions and unknown authorities with 400',
                          all(http_req(base + path, 'POST', body, {'Origin': base})[0] == 400
                              for path, body in invalid_catalog)))
            routing_catalog_mutations = [('/api/routing/roles', 'POST'), ('/api/routing/roles/data-audit', 'DELETE'),
                                         ('/api/routing/specialties', 'POST'), ('/api/routing/specialties/data-ops', 'DELETE'),
                                         ('/api/routing/proposals', 'POST'), ('/api/routing/proposals/approve', 'POST'),
                                         ('/api/routing/proposals/dismiss', 'POST')]
            tests.append(('all routing catalog mutations reject foreign CSRF Origins with 403 before writing',
                          all(http_req(base + path, method, {}, {'Origin': 'http://evil.example'})[0] == 403
                              for path, method in routing_catalog_mutations)))
            tests.append(('invalid or forbidden routing catalog mutations never change policy bytes or mtime',
                          catalog_fingerprint == (os.stat(routing_path).st_mtime_ns, open(routing_path, 'rb').read())))

            c_patch, patched = http_req(base + '/api/routing/config', 'POST',
                                       {'role_overrides': {'project-coding': {'escalate_to': 'astra'}},
                                        'auto_trial': {'enabled': True}}, {'Origin': base})
            tests.append(('POST routing config merges nested patches without clearing pins or trial settings',
                          c_patch == 200 and patched['policy']['role_overrides']['project-coding']['pin'] == 'sol2:max'
                          and patched['policy']['role_overrides']['project-coding']['pin_set_at'] == fixed_now
                          and patched['policy']['role_overrides']['project-coding']['escalate_to'] == 'astra'
                          and patched['policy']['auto_trial'] == dict(routing_patch['auto_trial'], enabled=True)))
            c_prev, prev_off = http_req(base + '/api/routing/preview', 'POST', {'policy': {'burn_guard': {'mode': 'off'}}}, {'Origin': base})
            c_bg, bg_saved = http_req(base + '/api/routing/config', 'POST',
                                      {'burn_guard': {'mode': 'shadow', 'inspector_min_tier': 4, 'min_trusted_rated_n': 15}},
                                      {'Origin': base})
            tests.append(('POST routing preview and config handle burn_guard and inspector shadow output without leaking writes',
                          c_prev == 200 and prev_off['routing']['roles']['project-coding']['inspector']['status'] == 'disabled'
                          and prev_off['routing']['roles']['review']['burn_exempt'] is True
                          and _load_json_safe(routing_path, {})['burn_guard']['mode'] == 'shadow'
                          and c_bg == 200 and bg_saved['policy']['burn_guard']['min_trusted_rated_n'] == 15
                          and bg_saved['routing']['roles']['project-coding']['inspector']['mode'] == 'shadow'))
            # Exercise real HTTP handlers against isolated policy storage.
            tw_hour = time.gmtime(fixed_now).tm_hour
            tw_rule = dict(id='weekday-peak', target_type='agent', target='opus', mode='block',
                           start=f'{tw_hour:02d}:00', end=f'{(tw_hour + 1) % 24:02d}:00',
                           tz='UTC', days=[], note=' Peak ')
            tw_before = _load_json_safe(routing_path, {})
            c_tw_prev, tw_prev = http_req(base + '/api/routing/preview', 'POST',
                                         {'policy': {'time_windows': [tw_rule]}}, {'Origin': base})
            tests.append(('POST routing preview applies valid time windows without persistence',
                          c_tw_prev == 200
                          and tw_prev['routing']['time_window_status']['blocked_agents']['opus']['rule_id'] == 'weekday-peak'
                          and tw_prev['routing']['time_window_status']['active_rule_ids'] == ['weekday-peak']
                          and all(c['agent_id'] != 'opus' for r in tw_prev['routing']['roles'].values() for c in r['candidates'])
                          and _load_json_safe(routing_path, {}) == tw_before))
            c_tw_cfg, tw_cfg = http_req(base + '/api/routing/config', 'POST',
                                       {'time_windows': [tw_rule]}, {'Origin': base})
            tests.append(('POST routing config persists normalized schedules and returns their enforced status',
                          c_tw_cfg == 200 and tw_cfg['policy']['time_windows'][0]['enabled'] is True
                          and tw_cfg['policy']['time_windows'][0]['note'] == 'Peak'
                          and _load_json_safe(routing_path, {})['time_windows'] == tw_cfg['policy']['time_windows']
                          and tw_cfg['routing']['time_window_status'] == tw_prev['routing']['time_window_status']))
            c_tw_get, tw_get = http_req(base + '/api/routing')
            tests.append(('GET routing reflects the saved schedule and time-window diagnostics',
                          c_tw_get == 200 and tw_get['time_window_status'] == tw_cfg['routing']['time_window_status']))
            tw_invalid_before = _load_json_safe(routing_path, {})
            for label, rules in (
                    ('equal times', [dict(tw_rule, end=tw_rule['start'])]),
                    ('invalid HH:MM', [dict(tw_rule, start='24:00')]),
                    ('unknown agent', [dict(tw_rule, target='unknown-agent')]),
                    ('unknown pool', [dict(tw_rule, target_type='pool', target='unknown-pool')]),
                    ('duplicate IDs', [tw_rule, tw_rule])):
                replies = [
                    http_req(base + '/api/routing/config', 'POST', {'time_windows': rules}, {'Origin': base}),
                    http_req(base + '/api/routing/preview', 'POST', {'policy': {'time_windows': rules}}, {'Origin': base}),
                ]
                tests.append(('routing config/preview reject schedule ' + label + ' with HTTP 400',
                              all(code == 400 and payload['ok'] is False and payload['error'] for code, payload in replies)
                              and _load_json_safe(routing_path, {}) == tw_invalid_before))
            c_tw_pool, tw_pool = http_req(base + '/api/routing/preview', 'POST', {'policy': {
                'time_windows': [dict(tw_rule, target_type='pool', target='claude')]}}, {'Origin': base})
            tests.append(('HTTP preview enforces pool-scoped schedules across all pool members',
                          c_tw_pool == 200 and 'claude' in tw_pool['routing']['time_window_status']['blocked_pools']
                          and {'opus', 'sonnet', 'haiku'} <= set(tw_pool['routing']['time_window_status']['blocked_agents'])
                          and all(c['pool'] != 'claude' for r in tw_pool['routing']['roles'].values() for c in r['candidates'])))
            c_tw_clear, tw_clear = http_req(base + '/api/routing/config', 'POST',
                                           {'time_windows': []}, {'Origin': base})
            tests.append(('HTTP schedule clear replaces rules and unblocks scheduled agents',
                          c_tw_clear == 200 and tw_clear['policy']['time_windows'] == []
                          and tw_clear['routing']['time_window_status']['blocked_agents'] == {}
                          and tw_clear['routing']['time_window_status']['active_rule_ids'] == []))

            with open(routing_path, 'rb') as stream:
                policy_before_invalid = (os.stat(routing_path).st_mtime_ns, stream.read())
            invalid_policies = ([], 'policy', 1, True, {'unexpected': True}, {'mode': 'bogus'}, {'mode': []},
                                {'live_engine': 'bogus'}, {'blind_spot_review': 1}, {'auto_trial': {'enabled': 'yes'}},
                                {'auto_trial': {'roles': ['unknown']}}, {'auto_trial': {'max_n': -1}},
                                {'auto_trial': {'bonus_usd': float('nan')}}, {'auto_trial': {'bonus_loss': float('inf')}},
                                {'burn_guard': 'shadow'}, {'burn_guard': {'mode': 'enforce'}},
                                {'burn_guard': {'inspector_min_tier': 2}}, {'burn_guard': {'inspector_min_tier': True}},
                                {'burn_guard': {'min_trusted_rated_n': -1}}, {'burn_guard': {'economic_action': 'block'}},
                                {'burn_guard': {'unknown': 1}},
                                {'role_overrides': {'unknown': {}}}, {'role_overrides': {'scout': {'pin': 'unknown:high'}}},
                                {'role_overrides': {'review': {'escalate_to': 'unknown'}}},
                                {'role_overrides': {'review': {'specialty': 'unknown'}}},
                                {'role_overrides': {'review': {'deadline_s': 9}}},
                                {'role_overrides': {'review': {'timeout_s': float('inf')}}},
                                {'deny_agents': 'sol2'}, {'deny_agents': [123]})
            invalid_replies = [http_req(base + '/api/routing/config', 'POST', body, {'Origin': base})
                               for body in invalid_policies]
            tests.append(('POST routing config rejects non-objects and invalid policies with HTTP 400 JSON',
                          all(status == 400 and set(payload) == {'ok', 'error'} and payload['ok'] is False
                              and isinstance(payload['error'], str) and payload['error']
                              for status, payload in invalid_replies)))
            malformed_rejected = []
            for raw in (b'null', b'{not-json}'):
                head = (f'POST /api/routing/config HTTP/1.0\r\nHost: 127.0.0.1:{port}\r\n'
                        f'Origin: {base}\r\nContent-Length: {len(raw)}\r\n\r\n').encode('ascii')
                conn = MemoryConnection(head + raw)
                FleetHandler(conn, ('127.0.0.1', 12345), srv)
                response_head, payload = bytes(conn.output).split(b'\r\n\r\n', 1)
                malformed_rejected.append(response_head.startswith(b'HTTP/1.0 400 ') and json.loads(payload)['ok'] is False)
            tests.append(('POST routing config rejects JSON null and malformed JSON without changing policy',
                          all(malformed_rejected) and http_req(base + '/api/routing/config', 'POST', {},
                                                              {'Origin': 'http://evil.example'})[0] == 403))
            with open(routing_path, 'rb') as stream:
                tests.append(('invalid routing config requests leave the saved policy content and metadata unchanged',
                              policy_before_invalid == (os.stat(routing_path).st_mtime_ns, stream.read())))
            c_deny_prev, deny_prev = http_req(base + '/api/routing/preview', 'POST',
                                              {'policy': {'deny_agents': ['sol2']}}, {'Origin': base})
            c_deny_cfg, deny_cfg = http_req(base + '/api/routing/config', 'POST',
                                            {'deny_agents': ['sol2']}, {'Origin': base})
            deny_pc = deny_cfg['routing']['roles']['project-coding']
            tests.append(('POST routing preview and config enforce deny_agents cleanly',
                          c_deny_prev == 200 and all(c['agent_id'] != 'sol2' for c in deny_prev['routing']['roles']['project-coding']['candidates'])
                          and c_deny_cfg == 200 and deny_cfg['policy']['deny_agents'] == ['sol2']
                          and all(c['agent_id'] != 'sol2' for c in deny_pc['candidates'])
                          and any(x['agent_id'] == 'sol2' and x['reason'] == 'denied' for x in deny_pc['gated_out'])))

            economics_before = _load_json_safe(routing_path, {})
            economics_patch = {'usd_cny_rate': 7.6, 'pool_economics': {
                'kimi': {'billing_mode': 'subscription', 'monthly_usd': 20,
                         'monthly_cap_api_usd': 200, 'resets_per_month': 8.66},
                'gpt-pi': {'billing_mode': 'api_key'},
                'future-pool': {'billing_mode': None, 'monthly_usd': None}}}
            try:
                with open(routing_path, 'rb') as stream:
                    economics_fingerprint = (os.stat(routing_path).st_mtime_ns, stream.read())
                c_econ_prev, econ_prev = http_req(base + '/api/routing/preview', 'POST',
                                                {'policy': economics_patch}, {'Origin': base})
                prev_routing = econ_prev['routing']
                prev_kimi = [c for role in prev_routing['roles'].values() for c in role['candidates'] if c['pool'] == 'kimi']
                tests.append(('POST routing preview accepts pool economics and exchange rates and exposes all EC bases',
                              c_econ_prev == 200 and prev_routing['policy']['pool_economics'] == economics_patch['pool_economics']
                              and prev_routing['economics']['usd_cny_rate'] == 7.6
                              and prev_routing['economics']['pools']['kimi']['effective_monthly_cap_usd'] == 400.0
                              and prev_routing['economics']['pools']['kimi']['sub_efficiency_x'] == 20.0
                              and 'future-pool' in prev_routing['economics']['pools'] and bool(prev_kimi)
                              and all(c['pricing_source'] == 'subscription_plan'
                                      and c['sub_amortized_usd'] == round(c['direct_api_usd'] * 0.05, 4)
                                      for c in prev_kimi)
                              and all(set(c['ec']['basis']) == {'effective', 'sub_cash', 'api_list'}
                                      and c['ec']['basis']['effective'] == {k: c['ec'][k] for k in ('quota', 'cash', 'total', 'rank_total')}
                                      for role in prev_routing['roles'].values() for c in role['candidates'])
                              and bool(json.dumps(econ_prev, allow_nan=False))))
                boundary_previews = [http_req(base + '/api/routing/preview', 'POST', {'policy': {
                    'usd_cny_rate': rate, 'pool_economics': {'kimi': {
                        'billing_mode': None, 'monthly_usd': 0, 'monthly_cap_api_usd': None,
                        'resets_per_month': resets}}}}, {'Origin': base})
                    for rate, resets in ((1.0, 0.5), (50.0, 60.0), (7.2, None))]
                with open(routing_path, 'rb') as stream:
                    tests.append(('POST economics previews accept inclusive bounds and null inheritance without policy writes',
                                  all(status == 200 and not payload['routing']['economics']['pools']['kimi']['priced']
                                      and payload['routing']['economics']['pools']['kimi']['billing_mode'] == 'subscription'
                                      for status, payload in boundary_previews)
                                  and economics_fingerprint == (os.stat(routing_path).st_mtime_ns, stream.read())))
                c_econ_save, econ_save = http_req(base + '/api/routing/config', 'POST', economics_patch, {'Origin': base})
                saved_econ = econ_save['routing']['economics']
                tests.append(('POST routing config persists economics and returns pricing plus EC basis readouts',
                              c_econ_save == 200 and econ_save['policy']['usd_cny_rate'] == 7.6
                              and econ_save['policy']['pool_economics'] == economics_patch['pool_economics']
                              and _load_json_safe(routing_path, {}) == econ_save['policy']
                              and (fleet_compat.IS_WINDOWS or os.stat(routing_path).st_mode & 0o777 == 0o600)
                              and saved_econ == prev_routing['economics']
                              and all(set(c['ec']['basis']) == {'effective', 'sub_cash', 'api_list'}
                                      for role in econ_save['routing']['roles'].values() for c in role['candidates'])
                              and bool(json.dumps(econ_save, allow_nan=False))))
                c_econ_patch, econ_patched = http_req(base + '/api/routing/config', 'POST',
                    {'pool_economics': {'kimi': {'monthly_usd': 25, 'resets_per_month': 4.33}}}, {'Origin': base})
                c_econ_get, econ_get = http_req(base + '/api/routing')
                tests.append(('POST economics per-pool patches deep-merge other pools and fields and round-trip through GET',
                              c_econ_patch == c_econ_get == 200 and econ_get['policy'] == evaluated(econ_patched['policy'])
                              and econ_get['economics'] == econ_patched['routing']['economics']
                              and econ_get['policy']['usd_cny_rate'] == 7.6
                              and econ_get['policy']['pool_economics']['kimi'] == dict(
                                  economics_patch['pool_economics']['kimi'], monthly_usd=25, resets_per_month=4.33)
                              and econ_get['policy']['pool_economics']['gpt-pi'] == {'billing_mode': 'api_key'}
                              and econ_get['economics']['pools']['kimi']['sub_efficiency_x'] == 8.0))
                c_econ_api, econ_api = http_req(base + '/api/routing/config', 'POST',
                    {'pool_economics': {'kimi': {'billing_mode': 'api_key'}}}, {'Origin': base})
                kimi_api = [c for role in econ_api['routing']['roles'].values() for c in role['candidates'] if c['pool'] == 'kimi']
                tests.append(('POST economics API-key billing switch zeros quota and charges direct API cash',
                              c_econ_api == 200 and bool(kimi_api)
                              and all(c['billing_mode'] == c['pricing_source'] == 'api_key'
                                      and c['ec']['cash'] == c['direct_api_usd'] == c['sub_amortized_usd']
                                      and c['ec']['quota'] == c['loss']['quota'] == 0.0
                                      and c['ec']['basis']['api_list']['cash'] == c['direct_api_usd']
                                      for c in kimi_api)))
                null_fields = dict.fromkeys(('billing_mode', 'monthly_usd', 'monthly_cap_api_usd', 'resets_per_month'))
                c_econ_null, econ_null = http_req(base + '/api/routing/config', 'POST',
                    {'pool_economics': {'kimi': null_fields}}, {'Origin': base})
                null_econ = econ_null['routing']['economics']['pools']['kimi']
                tests.append(('POST economics null fields persist resets and restore inherited billing with legacy quota fallback',
                              c_econ_null == 200 and econ_null['policy']['pool_economics']['kimi'] == null_fields
                              and _load_json_safe(routing_path, {}) == econ_null['policy']
                              and null_econ['billing_mode'] == 'subscription' and null_econ['resets_per_month'] == 4.33
                              and not null_econ['priced'] and null_econ['sub_rate'] is None
                              and all(c['pricing_source'] == 'quota_fallback' and c['sub_amortized_usd'] is None
                                      for role in econ_null['routing']['roles'].values() for c in role['candidates'] if c['pool'] == 'kimi')))
                invalid_economics = ([{'usd_cny_rate': value} for value in
                                     (True, 0.99, 50.01, '7.2', float('nan'), float('inf'))]
                                    + [{'pool_economics': value} for value in
                                       (None, [], True, {'': {}}, {'kimi': None}, {'kimi': []}, {'kimi': {'unknown': 1}})]
                                    + [{'pool_economics': {'kimi': {field: value}}}
                                       for field, values in (
                                           ('billing_mode', ('unknown', True, [])),
                                           ('monthly_usd', (-1, True, '20', float('nan'), float('inf'))),
                                           ('monthly_cap_api_usd', (0, -1, True, float('nan'), float('inf'))),
                                           ('resets_per_month', (0.49, 60.01, True, '4.33', float('nan'), float('inf'))))
                                       for value in values])
                with open(routing_path, 'rb') as stream:
                    invalid_econ_fingerprint = (os.stat(routing_path).st_mtime_ns, stream.read())
                for endpoint in ('config', 'preview'):
                    replies = [http_req(base + '/api/routing/' + endpoint, 'POST',
                                        {'policy': value} if endpoint == 'preview' else value, {'Origin': base})
                               for value in invalid_economics]
                    tests.append((f'POST routing {endpoint} rejects invalid pool economics and exchange rates with HTTP 400',
                                  all(status == 400 and payload['ok'] is False and isinstance(payload.get('error'), str)
                                      and payload['error'] for status, payload in replies)))
                with open(routing_path, 'rb') as stream:
                    tests.append(('invalid economics config and preview requests preserve saved policy content and metadata',
                                  invalid_econ_fingerprint == (os.stat(routing_path).st_mtime_ns, stream.read())))
                c_fx_ref, d_fx_ref = http_req(base + '/api/fx/refresh', 'POST', {}, {'Origin': base})
                c_fx_null, d_fx_null = http_req(base + '/api/routing/config', 'POST', {'usd_cny_rate': None, 'fx_fee_pct': 1.5}, {'Origin': base})
                tests.append(('POST /api/fx/refresh updates cached live USD/CNY rate and applies FX fee markup',
                              c_fx_ref == 200 and d_fx_ref['fx']['rate'] == 6.6806
                              and c_fx_null == 200 and d_fx_null['policy']['usd_cny_rate'] is None
                              and d_fx_null['routing']['economics']['fx_spot_rate'] == 6.6806
                              and d_fx_null['routing']['economics']['usd_cny_rate'] == round(6.6806 * 1.015, 4)
                              and d_fx_null['routing']['economics']['fx_source'] == 'mock-fx'
                              and d_fx_null['routing']['economics']['fx_manual'] is False))
            finally:
                _atomic_write_json(routing_path, economics_before)

            billing_before = _load_json_safe(routing_path, {})
            try:
                with patch.object(srv, 'observed_30d_api_eq', return_value={
                        'gpt': 90, 'codex': 60, 'agy': 100, 'agy-3p': 20,
                        'pi-ultra': 80, 'google-ai-ultra': 70}), \
                     patch.object(srv, 'observed_30d_main_api_eq', return_value={'agy': 1700, 'agy-3p': 67.4}):
                    c_bundle, bundle = http_req(base + '/api/routing/config', 'POST', {'pool_economics': {
                        'codex': {'billing_parent': 'gpt-pi'}, 'gpt-pi': {'monthly_usd': 20},
                        'agy': {'monthly_usd': 30}}}, {'Origin': base})
                    bundled = bundle['routing']['economics']['pools']
                    tests.append(('POST routing config bundles an explicit billing parent and 30d spend with provenance',
                                  c_bundle == 200 and bundle['policy']['pool_economics']['codex']['billing_parent'] == 'gpt-pi'
                                  and bundled['codex']['billing_parent'] == 'gpt-pi'
                                  and bundled['codex']['billing_parent_source'] == 'explicit'
                                  and bundled['codex']['default_billing_parent'] is None
                                  and 'codex' in bundled['gpt-pi']['billing_members']
                                  and bundled['codex']['billing_members'] == []
                                  and bundled['codex']['monthly_usd'] == 20
                                  and bundled['codex']['observed_30d_api_usd'] == 150
                                  and bundled['codex']['sub_rate'] == bundled['gpt-pi']['sub_rate'] == 20 / 150))
                    tests.append(('POST routing config bundles agy-3p automatically under agy while pi-ultra stays independent',
                                  c_bundle == 200 and bundled['agy-3p']['billing_parent'] == 'agy'
                                  and bundled['agy-3p']['billing_parent_source'] == 'auto'
                                  and bundled['agy-3p']['default_billing_parent'] == 'agy'
                                  and 'agy-3p' in bundled['agy']['billing_members']
                                  and bundled['agy-3p']['monthly_usd'] == 30
                                  and bundled['agy-3p']['observed_30d_api_usd'] == 120
                                  and bundled['agy']['observed_30d_api_usd'] == 120
                                  and bundled['pi-ultra']['billing_parent'] is None
                                  and bundled['pi-ultra']['billing_parent_source'] is None
                                  and bundled['pi-ultra']['default_billing_parent'] is None
                                  and 'pi-ultra' not in bundled['agy']['billing_members']
                                  and bundled['pi-ultra']['billing_members'] == ['pi-ultra']
                                  and bundled['pi-ultra']['observed_30d_api_usd'] == 150))
                    c_explicit_ultra, explicit_ultra = http_req(base + '/api/routing/config', 'POST', {'pool_economics': {
                        'pi-ultra': {'billing_parent': 'agy'}}}, {'Origin': base})
                    explicit_pools = explicit_ultra['routing']['economics']['pools']
                    tests.append(('POST routing config bundles pi-ultra under agy only when explicitly configured',
                                  c_explicit_ultra == 200
                                  and explicit_pools['pi-ultra']['billing_parent'] == 'agy'
                                  and explicit_pools['pi-ultra']['billing_parent_source'] == 'explicit'
                                  and explicit_pools['pi-ultra']['default_billing_parent'] is None
                                  and 'pi-ultra' in explicit_pools['agy']['billing_members']
                                  and explicit_pools['pi-ultra']['observed_30d_api_usd'] == 270
                                  and explicit_pools['agy']['observed_30d_api_usd'] == 270))
                    tests.append(('POST routing config exposes grouped main-session totals without changing routing caps',
                                  all(explicit_pools[pool]['observed_30d_main_api_usd'] == 1767.4
                                      and explicit_pools[pool]['observed_30d_total_api_usd'] == 2037.4
                                      and explicit_pools[pool]['effective_monthly_cap_usd'] == 270
                                      and explicit_pools[pool]['cap_source'] == 'observed_30d'
                                      and explicit_pools[pool]['sub_efficiency_x'] == 9
                                      and explicit_pools[pool]['sub_rate'] == 30 / 270
                                      for pool in ('agy', 'agy-3p', 'pi-ultra'))))
                    c_unbundle, unbundle = http_req(base + '/api/routing/config', 'POST', {'pool_economics': {
                        pool: {'billing_parent': ''} for pool in ('codex', 'pi-ultra', 'agy-3p')}}, {'Origin': base})
                    unbundled = unbundle['routing']['economics']['pools']
                    tests.append(('POST routing config accepts empty parents to unbundle explicit and automatic billing',
                                  c_unbundle == 200 and all(
                                      unbundle['policy']['pool_economics'][pool]['billing_parent'] == ''
                                      and unbundled[pool]['billing_parent'] is None
                                      and unbundled[pool]['billing_parent_source'] is None
                                      and unbundled[pool]['default_billing_parent'] == default
                                      and unbundled[pool]['billing_members'] == [pool]
                                      and pool not in unbundled[parent]['billing_members']
                                      and not unbundled[pool]['priced'] for pool, default, parent in (
                                          ('codex', None, 'gpt-pi'), ('pi-ultra', None, 'agy'), ('agy-3p', 'agy', 'agy')))))
                    c_restore, restore = http_req(base + '/api/routing/config', 'POST', {'pool_economics': {
                        'codex': {'billing_parent': 'gpt-pi'}, 'pi-ultra': {'billing_parent': None},
                        'agy-3p': {'billing_parent': None}}}, {'Origin': base})
                    restored = restore['routing']['economics']['pools']
                    tests.append(('POST routing config null parents restore automatic agy-3p billing, keep pi-ultra independent and round-trip through GET',
                                  c_restore == 200
                                  and restored['agy-3p']['billing_parent'] == 'agy'
                                  and restored['agy-3p']['billing_parent_source'] == 'auto'
                                  and restored['agy-3p']['default_billing_parent'] == 'agy'
                                  and 'agy-3p' in restored['agy']['billing_members']
                                  and restored['codex']['billing_parent'] == 'gpt-pi'
                                  and restored['codex']['billing_parent_source'] == 'explicit'
                                  and restored['codex']['default_billing_parent'] is None
                                  and restored['pi-ultra']['billing_parent'] is None
                                  and restored['pi-ultra']['billing_parent_source'] is None
                                  and restored['pi-ultra']['default_billing_parent'] is None
                                  and 'pi-ultra' not in restored['agy']['billing_members']
                                  and restored['pi-ultra']['billing_members'] == ['pi-ultra']
                                  and http_req(base + '/api/routing')[1]['economics']['pools'] == restored))
                    invalid_billing = [
                        {'pool_economics': {'codex': {'billing_parent': 'codex'}}},
                        {'pool_economics': {'gpt-pi': {'billing_parent': 'codex', 'monthly_usd': None}}},
                        {'pool_economics': {'codex': {'monthly_usd': 10}}},
                        {'pool_economics': {'codex': {'billing_mode': 'api_key'}}},
                        {'pool_economics': {'gpt-pi': {'billing_parent': 'kimi', 'monthly_usd': None}}},
                        {'pool_economics': {'agy': {'billing_parent': 'claude', 'monthly_usd': None}}},
                    ]
                    with open(routing_path, 'rb') as stream:
                        billing_fingerprint = (os.stat(routing_path).st_mtime_ns, stream.read())
                    for endpoint in ('config', 'preview'):
                        replies = [http_req(base + '/api/routing/' + endpoint, 'POST',
                            {'policy': value} if endpoint == 'preview' else value, {'Origin': base})
                            for value in invalid_billing]
                        tests.append((f'POST routing {endpoint} rejects self-parent, cycles, chains and merged standalone conflicts',
                                      all(status == 400 and payload['ok'] is False and payload.get('error')
                                          for status, payload in replies)))
                    with open(routing_path, 'rb') as stream:
                        tests.append(('invalid billing config and preview patches never write policy bytes or metadata',
                                      billing_fingerprint == (os.stat(routing_path).st_mtime_ns, stream.read())))
                    c_detach, detached_reply = http_req(base + '/api/routing/config', 'POST', {'pool_economics': {
                        pool: {'billing_parent': ''} for pool in ('agy-3p', 'pi-ultra')}}, {'Origin': base})
                    detached_policy = detached_reply['policy']
                    billing_registry = srv.routing_mod._registry(srv.reg_mod)
                    reparent_patch = {'pool_economics': {'agy': {'billing_parent': 'kimi', 'monthly_usd': None}}}
                    with open(routing_path, 'rb') as stream:
                        detached_fingerprint = (os.stat(routing_path).st_mtime_ns, stream.read())
                    c_reparent, reparent = http_req(base + '/api/routing/preview', 'POST',
                                                   {'policy': reparent_patch}, {'Origin': base})
                    with open(routing_path, 'rb') as stream:
                        tests.append(('billing preview allows agy reparenting after only visible children detach with no legacy alias',
                                      c_detach == c_reparent == 200
                                      and 'google-ai-ultra' not in detached_policy['pool_economics']
                                      and 'google-ai-ultra' not in {a.get('pool') for a in billing_registry['agents'].values()}
                                      and reparent['routing']['economics']['pools']['agy']['billing_parent'] == 'kimi'
                                      and reparent['routing']['economics']['pools']['agy']['billing_parent_source'] == 'explicit'
                                      and detached_fingerprint == (os.stat(routing_path).st_mtime_ns, stream.read())))
                    c_saved_parent, saved_parent = http_req(base + '/api/routing/config', 'POST',
                                                           reparent_patch, {'Origin': base})
                    tests.append(('billing config persists agy reparenting after only visible children detach',
                                  c_saved_parent == 200
                                  and saved_parent['routing']['economics']['pools']['agy']['billing_parent'] == 'kimi'
                                  and 'agy' in saved_parent['routing']['economics']['pools']['kimi']['billing_members']
                                  and 'google-ai-ultra' not in saved_parent['policy']['pool_economics']))
                    for legacy_source in ('registry', 'policy'):
                        _atomic_write_json(routing_path, detached_policy)
                        legacy_registry = billing_registry
                        if legacy_source == 'registry':
                            legacy_registry = dict(billing_registry, agents=dict(billing_registry['agents'], **{
                                'legacy-ultra': dict(billing_registry['agents']['k3'], pool='google-ai-ultra')}))
                            c_legacy, _ = http_req(base + '/api/routing/config', 'POST',
                                {'pool_economics': {'google-ai-ultra': {'billing_parent': 'agy'}}}, {'Origin': base})
                            tests.append(('billing config accepts an explicitly bundled legacy alias in registry', c_legacy == 200))
                        else:
                            c_legacy, _ = http_req(base + '/api/routing/config', 'POST',
                                {'pool_economics': {'google-ai-ultra': {'billing_parent': 'agy'}}}, {'Origin': base})
                            tests.append(('billing config accepts an active legacy alias plan', c_legacy == 200))
                        with patch.object(srv.reg_mod, 'load_registry', return_value=legacy_registry):
                            with open(routing_path, 'rb') as stream:
                                legacy_fingerprint = (os.stat(routing_path).st_mtime_ns, stream.read())
                            rejected = [http_req(base + '/api/routing/' + endpoint, 'POST',
                                {'policy': reparent_patch} if endpoint == 'preview' else reparent_patch, {'Origin': base})
                                for endpoint in ('config', 'preview')]
                            with open(routing_path, 'rb') as stream:
                                tests.append((f'bundled legacy alias in {legacy_source} blocks agy reparenting without policy writes',
                                              all(status == 400 and payload['ok'] is False
                                                  and 'google-ai-ultra' in payload['error'] for status, payload in rejected)
                                              and legacy_fingerprint == (os.stat(routing_path).st_mtime_ns, stream.read())))
                            c_legacy_detach, _ = http_req(base + '/api/routing/config', 'POST',
                                {'pool_economics': {'google-ai-ultra': {'billing_parent': ''}}}, {'Origin': base})
                            accepted = [http_req(base + '/api/routing/' + endpoint, 'POST',
                                {'policy': reparent_patch} if endpoint == 'preview' else reparent_patch, {'Origin': base})
                                for endpoint in ('preview', 'config')]
                            tests.append((f'detaching the legacy alias in {legacy_source} permits agy reparenting',
                                          c_legacy_detach == 200 and all(status == 200
                                              and payload['routing']['economics']['pools']['agy']['billing_parent'] == 'kimi'
                                              and payload['routing']['economics']['pools']['google-ai-ultra']['billing_parent'] is None
                                              for status, payload in accepted)))
            finally:
                _atomic_write_json(routing_path, billing_before)

            # Phase 1 APIs use only this test's isolated ledger and cache.
            budget = srv.budget_mod
            budget.record_start(run_id='r_http', task_id='T_http', pid=os.getpid(), agent_id='k3', pool='kimi', adapter='pi', model='kimi-coding/k3', now=fixed_now - 30)
            summary = os.path.join(td, 'http-summary.json')
            _atomic_write_json(summary, {'usage': {'in_uncached': 20, 'cache_read': 80, 'cache_write': 0, 'in_total': 100, 'out': 10, 'reasoning': 2, 'coverage': 'full'}, 'turns': 1, 'exit_class': 'ok'})
            budget.record_dispatch(agent_id='k3', pool='kimi', adapter='pi', model='kimi-coding/k3', thinking='high', preset='quick', mode='read-only', duration_s=30, exit_code=0, run_id='r_http', summary_file=summary)
            trace = budget._run_artifact('r_http', 'trace.jsonl')
            os.makedirs(os.path.dirname(trace), exist_ok=True)
            with open(trace, 'w') as f:
                f.write(json.dumps({'ev': 'turn', 'idx': 1, 'usage': {'coverage': 'none'}}) + '\n')
            with patch.object(srv.budget_mod, 'get_snapshot', side_effect=AssertionError('usage must not collect quota')), \
                 patch.object(srv, 'get_live_fx', side_effect=AssertionError('usage must not start FX refresh')):
                c_usage, usage = http_req(base + '/api/usage?days=999&agent=k3')
            tests.append(('v1.0 loopback usage omits deferred subscription hygiene and never runs live collectors',
                          c_usage == 200 and not [key for key in usage if 'hygiene' in key]))
            for query in ('days=7&pool=kimi&agent=k3&role=scout&outcome=fail', 'days=14', 'days=30',
                          'days=30&complexity_tier=L1', 'days=30&complexity_tier=all'):
                srv.clear_response_cache()
                with patch.object(srv.budget_mod, 'get_snapshot', side_effect=AssertionError('no collectors')), \
                     patch.object(srv.routing_mod, 'evaluate_routing', side_effect=AssertionError('usage must not evaluate routing')), \
                     patch.object(srv.budget_mod, 'build_usage_report', wraps=srv.budget_mod.build_usage_report) as report_spy:
                    c_plain, plain_usage = http_req(base + '/api/usage?' + query)
                tests.append(('v1.0 usage builds a single report without deferred hygiene keys: ' + query,
                              c_plain == 200 and report_spy.call_count == 1
                              and not [key for key in plain_usage if 'hygiene' in key]))
            tests.append(('GET usage is local, cache-only and clamps calendar range to 90', c_usage == 200 and len(usage['dates']) == 90 and usage['kpis']['runs'] == 1 and len(usage.get('agent_stats') or []) == 1 and not calls))
            tests.append(('GET usage rejects unsupported metric and clamps minimum day count', http_req(base + '/api/usage?metric=bogus')[0] == 400 and len(http_req(base + '/api/usage?days=0')[1]['dates']) == 1))
            c_detail, detail = http_req(base + '/api/runs/r_http')
            tests.append(('GET run detail returns run, turns, tools and diagnoses', c_detail == 200 and detail['ok'] and detail['run']['run_id'] == 'r_http' and len(detail['turns']) == 1 and 'tools' in detail and 'miss_diagnosis' in detail))
            tests.append(('GET run detail rejects encoded and plain path traversal', all(http_req(base + '/api/runs/' + attack)[0] == 400 for attack in ('../outside', '%2e%2e%2foutside', '..', '%2fetc%2fpasswd', 'bad%00id')) and http_req(base + '/api/runs/missing')[0] == 404))
            local_outcome = {'run_id': 'r_http', 'label': 'clean', 'note': 'reviewed'}
            c_out, outcome = http_req(base + '/api/outcomes', 'POST', local_outcome, {'Origin': base})
            tests.append(('POST outcome accepts same-origin local one-tap rating', c_out == 200 and outcome == {'ok': True, 'run_id': 'r_http', 'outcome': 'clean'} and budget.load_outcomes()['r_http']['source'] == 'user'))
            tests.append(('POST outcome requires Origin even for loopback', http_req(base + '/api/outcomes', 'POST', local_outcome)[0] == 403 and http_req(base + '/api/outcomes', 'POST', local_outcome, {'Origin': 'http://evil.example'})[0] == 403))
            tests.append(('POST outcome validates label, run id and note length', all(http_req(base + '/api/outcomes', 'POST', body, {'Origin': base})[0] == 400 for body in ({'run_id': 'r_http', 'label': 'good'}, {'run_id': '../bad', 'label': 'fail'}, {'run_id': 'r_http', 'label': 'clean', 'note': 'x' * 241}))))
            _, enriched = http_req(base + '/api/overview')
            tests.append(('overview ledger enriches v2 telemetry without duplicate start/end rows', len(enriched['ledger']) == 1 and enriched['ledger'][0]['run_id'] == 'r_http' and enriched['ledger'][0]['outcome'] == 'clean' and enriched['ledger'][0]['exit_class'] == 'ok' and enriched['ledger'][0]['warm_cache_hit_pct'] == 80 and enriched['ledger'][0]['cost_api_eq'] is not None))
            calls_before_insights = len(calls)
            main_before_insights = budget.load_main_outcomes()
            c_ins0, ins0 = http_req(base + '/api/insights/main?days=7&tier=solo&provenance=explicit_plus_inferred')
            tests.append(('GET main insights is loopback read-only without refresh or writes', c_ins0 == 200 and ins0['ok'] is True and 'available' in ins0 and len(calls) == calls_before_insights and budget.load_main_outcomes() == main_before_insights))
            with patch.object(budget, 'aggregate_main_and_compositions', return_value=None) as agg_none:
                c_unavail, unavail = http_req(base + '/api/insights/main?days=999&tier=multi_agent')
                tests.append(('GET main insights unavailable fallback echoes clamped query', c_unavail == 200 and unavail == {'ok': True, 'available': False, 'days': 90, 'tier': 'multi_agent', 'provenance': 'explicit', 'kpis': {}, 'models': [], 'composition': {'rows': [], 'insufficient_rows': [], 'exploratory_inferred': [], 'unlinked_runs': 0}} and agg_none.call_args.kwargs == {'days': 90, 'tier': 'multi_agent', 'provenance': 'explicit'}))
                http_req(base + '/api/insights/main?days=0')
                clamped_min = agg_none.call_args.kwargs['days'] == 1
                http_req(base + '/api/insights/main?days=bogus')
                fallback_days = agg_none.call_args.kwargs['days'] == 30
                http_req(base + '/api/insights/main')
                default_days = agg_none.call_args.kwargs == {'days': 30, 'tier': 'all', 'provenance': 'explicit'}
            tests.append(('GET main insights clamps days and defaults bogus days to 30', clamped_min and fallback_days and default_days))
            fake_insights = {'kpis': {'runs': 2}, 'models': [{'model': 'm1'}], 'composition': {'rows': [{'id': 1}], 'insufficient_rows': [], 'exploratory_inferred': [], 'unlinked_runs': 3}, 'days': 5}
            with patch.object(budget, 'aggregate_main_and_compositions', return_value=fake_insights) as agg_ok:
                c_avail, avail = http_req(base + '/api/insights/main?days=5&tier=all&provenance=explicit')
                tests.append(('GET main insights available payload merges ok and available flags', c_avail == 200 and avail == dict(ok=True, available=True, **fake_insights) and agg_ok.call_args.kwargs == {'days': 5, 'tier': 'all', 'provenance': 'explicit'}))
                c_combo_all, _ = http_req(base + '/api/insights/main?days=5&combo_tier=all')
                tests.append(('GET main insights explicit combo_tier=all preserves legacy kwargs',
                              c_combo_all == 200 and agg_ok.call_args.kwargs ==
                              {'days': 5, 'tier': 'all', 'provenance': 'explicit'}))
                for combo_tier in ('L3', 'unknown'):
                    c_combo, combo_payload = http_req(base + '/api/insights/main?days=5&combo_tier=' + combo_tier)
                    tests.append((f'GET main insights forwards combo_tier={combo_tier}',
                                  c_combo == 200 and combo_payload == dict(ok=True, available=True, **fake_insights)
                                  and agg_ok.call_args.kwargs == {'days': 5, 'tier': 'all',
                                                                 'provenance': 'explicit', 'combo_tier': combo_tier}))
                agg_ok.reset_mock()
                c_bad_combo, bad_combo = http_req(base + '/api/insights/main?combo_tier=bogus')
                tests.append(('GET main insights rejects invalid combo_tier before aggregation',
                              c_bad_combo == 400 and bad_combo == {'ok': False, 'error': 'Invalid combo_tier'}
                              and not agg_ok.called))
                invalid_insights = [http_req(base + '/api/insights/main?tier=bogus')[0], http_req(base + '/api/insights/main?tier=ALL')[0],
                                    http_req(base + '/api/insights/main?provenance=bogus')[0], http_req(base + '/api/insights/main?provenance=inferred')[0]]
            tests.append(('GET main insights rejects invalid tier and provenance with 400', invalid_insights == [400, 400, 400, 400] and not agg_ok.called and len(calls) == calls_before_insights))
            # Exercise the real slice builder through HTTP, with only local inputs.
            combo_runs = []
            for i, (models, orch, reviewer) in enumerate((
                    (['exec-a'], 'orch-x', 'rev-a'),
                    (['exec-b'], 'orch-y', 'rev-b'),
                    (['exec-a', 'exec-b'], 'orch-x', 'rev-a'))):
                for j, model in enumerate(models):
                    combo_runs.append({
                        'run_id': f'httpcombo{i}e{j}', 'workflow_id': f'wf_httpcombo{i:03d}',
                        'parent_conv_id': f'httpcombo{i}', 'workflow_stage': 'execute',
                        'model': model, 'model_resolved': model, 'orchestrator_model': orch,
                        'started_at': fixed_now - 100, 'duration_s': 10, 'exit_class': 'ok',
                        'exit_code': 0, 'cost_api_eq': .1})
                combo_runs.append({
                    'run_id': f'httpcombo{i}r', 'workflow_id': f'wf_httpcombo{i:03d}',
                    'parent_conv_id': f'httpcombo{i}', 'workflow_stage': 'review', 'role': 'review',
                    'model': reviewer, 'model_resolved': reviewer, 'orchestrator_model': orch,
                    'started_at': fixed_now - 80, 'duration_s': 10, 'exit_class': 'ok',
                    'exit_code': 0, 'cost_api_eq': .1})
            with patch.object(budget, 'load_runs', return_value=combo_runs), \
                    patch.object(budget, 'load_main_outcomes', return_value={}), \
                    patch.object(budget, 'load_workflow_events', return_value=[]), \
                    patch.object(srv.history_mod, 'scan_agy_main_conversations', return_value={}) as combo_scan:
                query = urllib.parse.urlencode([
                    ('combo_orch', ' orch-x,orch-x, '), ('combo_exec', 'exec-b, exec-a'),
                    ('combo_exec', 'exec-a,, '), ('combo_exec_mode', 'exact'),
                    ('combo_rev', ' rev-a, '), ('combo_rev', 'rev-a')])
                c_slice, slice_payload = http_req(base + '/api/insights/main?' + query)
                returned_slice = slice_payload.get('compositions', {}).get('slice', {})
                tests.append(('GET main insights valid repeated/comma slice params reach real compositions.slice',
                              c_slice == 200 and returned_slice.get('episodes_n') == 1
                              and returned_slice.get('rank') is None and returned_slice.get('is_user_slice') is True
                              and returned_slice.get('filter') == {'orch': ['orch-x'], 'exec': ['exec-a', 'exec-b'],
                                                                   'exec_mode': 'exact', 'rev': ['rev-a']}
                              and combo_scan.call_args.kwargs['preloaded_runs'] is combo_runs))
                slice_queries = [
                    ('combo_exec=exec-a', 2, {'orch': [], 'exec': ['exec-a'], 'exec_mode': 'any', 'rev': []}),
                    ('combo_exec=exec-b', 2, {'orch': [], 'exec': ['exec-b'], 'exec_mode': 'any', 'rev': []}),
                    ('combo_exec=exec-a&combo_exec_mode=solo', 1,
                     {'orch': [], 'exec': ['exec-a'], 'exec_mode': 'solo', 'rev': []}),
                    ('combo_exec_mode=exact', 1, {'orch': [], 'exec': [], 'exec_mode': 'exact', 'rev': []}),
                    ('combo_orch=orch-y', 1, {'orch': ['orch-y'], 'exec': [], 'exec_mode': 'any', 'rev': []}),
                    ('combo_rev=rev-b', 1, {'orch': [], 'exec': [], 'exec_mode': 'any', 'rev': ['rev-b']}),
                    ('combo_exec=missing', 0, {'orch': [], 'exec': ['missing'], 'exec_mode': 'any', 'rev': []}),
                ]
                isolation_ok = True
                # Repeat in reverse order to catch stale results or incomplete cache keys.
                for query, expected_n, expected_filter in slice_queries + list(reversed(slice_queries)):
                    status, payload = http_req(base + '/api/insights/main?' + query)
                    summary = payload.get('compositions', {}).get('slice', {})
                    isolation_ok &= (status == 200 and summary.get('episodes_n') == expected_n
                                     and summary.get('filter') == expected_filter and summary.get('rank') is None)
                tests.append(('GET main insights isolates all four slice parameters across repeated requests', isolation_ok))
                c_union, union_payload = http_req(base + '/api/insights/main?combo_exec=exec-a,exec-b')
                union_summary = union_payload.get('compositions', {}).get('slice', {})
                tests.append(('GET main insights slice executor union does not double count parallel workflows',
                              c_union == 200 and union_summary.get('episodes_n') == 3
                              and union_summary.get('solo_exec_n') == 2 and union_summary.get('multi_exec_n') == 1))
                with patch.object(budget, 'aggregate_main_and_compositions', return_value=fake_insights) as legacy_agg:
                    status, payload = http_req(base + '/api/insights/main?combo_exec_mode=any&combo_exec=,%20,')
                    tests.append(('GET main insights default/blank slice params preserve unsliced legacy response',
                                  status == 200 and payload == dict(ok=True, available=True, **fake_insights)
                                  and legacy_agg.call_args.kwargs == {'days': 30, 'tier': 'all', 'provenance': 'explicit'}))
                    status, payload = http_req(base + '/api/insights/main?combo_exec=exec-a')
                    tests.append(('GET main insights sliced request after unsliced response remains isolated',
                                  status == 200 and payload.get('compositions', {}).get('slice', {}).get('episodes_n') == 2
                                  and legacy_agg.call_count == 1))
                max_query = urllib.parse.urlencode({'combo_exec': ','.join(f'model-{i}' for i in range(20))})
                status, payload = http_req(base + '/api/insights/main?' + max_query)
                tests.append(('GET main insights accepts up to 20 normalized model labels',
                              status == 200 and len(payload.get('compositions', {}).get('slice', {}).get('filter', {}).get('exec', [])) == 20))
                status_mix, payload_mix = http_req(base + '/api/insights/main?' + urllib.parse.urlencode({'combo_orch': '(mixed_orchestrator)'}))
                tests.append(('GET main insights accepts (mixed_orchestrator) sentinel in combo_orch',
                              status_mix == 200 and payload_mix.get('compositions', {}).get('slice', {}).get('filter', {}).get('orch') == ['(mixed_orchestrator)']))
            with patch.object(srv, 'main_insights_payload') as slice_agg:
                for bad_qs in ('combo_exec_mode=bogus', 'combo_exec_mode=ANY', 'combo_exec_mode=exactly',
                               'combo_exec_mode=solo&combo_exec_mode=bogus', 'combo_exec_mode=solo&combo_exec_mode=exact'):
                    status, payload = http_req(base + '/api/insights/main?' + bad_qs)
                    tests.append((f'GET main insights rejects invalid {bad_qs} before aggregation',
                                  status == 400 and payload == {'ok': False, 'error': 'Invalid combo_exec_mode'}
                                  and not slice_agg.called))
                for key in ('combo_orch', 'combo_exec', 'combo_rev'):
                    invalid_queries = [
                        [(key, 'x' * 201)], [(key, 'x' * 8193)], [(key, 'bad\x00model')],
                        [(key, '<script>')], [(key, ','.join(f'model-{i}' for i in range(21)))],
                        [(key, f'model-{i}') for i in range(21)],
                    ]
                    results = [http_req(base + '/api/insights/main?' + urllib.parse.urlencode(q))
                               for q in invalid_queries]
                    tests.append((f'GET main insights validates bounds and model-label characters for {key}',
                                  all(status == 400 and payload == {'ok': False, 'error': f'Invalid {key}'}
                                      for status, payload in results) and not slice_agg.called))
            main_body = {'conversation_id': 'main-http-1', 'label': 'clean', 'rated_through_updated_at': fixed_now, 'note': 'looks good'}
            c_main, main_resp = http_req(base + '/api/main-outcomes', 'POST', main_body, {'Origin': base})
            tests.append(('POST main outcome persists same-origin loopback rating', c_main == 200 and main_resp['ok'] is True and main_resp['conversation_id'] == 'main-http-1' and main_resp['outcome'] == 'clean' and main_resp['record']['source'] == 'user' and main_resp['record']['label'] == 'clean' and budget.load_main_outcomes()['main-http-1']['source'] == 'user' and budget.load_main_outcomes()['main-http-1']['rated_through_updated_at'] == fixed_now))
            tests.append(('POST main outcome requires Origin even for loopback', http_req(base + '/api/main-outcomes', 'POST', main_body)[0] == 403 and http_req(base + '/api/main-outcomes', 'POST', main_body, {'Origin': 'http://evil.example'})[0] == 403))
            invalid_main = [{'conversation_id': 'main-http-1', 'label': 'good'}, {'conversation_id': '', 'label': 'clean'},
                            {'conversation_id': '   ', 'label': 'clean'}, {'conversation_id': 'a/b', 'label': 'clean'},
                            {'conversation_id': 'a\\b', 'label': 'clean'}, {'conversation_id': 'bad\x01id', 'label': 'clean'},
                            {'conversation_id': 'x' * 256, 'label': 'clean'}, {'conversation_id': 123, 'label': 'clean'},
                            {'conversation_id': 'main-http-1', 'label': 'clean', 'note': 'x' * 281},
                            {'conversation_id': 'main-http-1', 'label': 'clean', 'note': 123},
                            {'conversation_id': 'main-http-1', 'label': 'clean', 'rated_through_updated_at': 'soon'},
                            {'conversation_id': 'main-http-1', 'label': 'clean', 'rated_through_updated_at': True},
                            {'conversation_id': 'main-http-1', 'label': 'clean', 'rated_through_updated_at': -1},
                            {'conversation_id': 'main-http-1', 'label': 'clean', 'unexpected': 1},
                            {'label': 'clean'}, {'conversation_id': 'main-http-1'}]
            tests.append(('POST main outcome validates conversation, label, note and rated-through with 400', all(http_req(base + '/api/main-outcomes', 'POST', body, {'Origin': base})[0] == 400 for body in invalid_main)))
            tests.append(('POST main outcome rejects oversized bodies with 413', http_req(base + '/api/main-outcomes', 'POST', {'conversation_id': 'main-http-big', 'label': 'clean', 'note': 'x' * 5000}, {'Origin': base})[0] == 413))
            c_src, src_resp = http_req(base + '/api/main-outcomes', 'POST', {'conversation_id': 'main-http-src', 'label': 'drifted', 'source': 'inspector'}, {'Origin': base})
            tests.append(('POST main outcome never trusts client source and forces user', c_src == 200 and src_resp['record']['source'] == 'user' and budget.load_main_outcomes()['main-http-src']['source'] == 'user'))
            http_req(base + '/api/main-outcomes', 'POST', {'conversation_id': 'main-http-retract', 'label': 'clean'}, {'Origin': base})
            c_retract, retract_resp = http_req(base + '/api/main-outcomes', 'POST', {'conversation_id': 'main-http-retract', 'label': 'unrated'}, {'Origin': base})
            tests.append(('POST main outcome unrated retracts the prior rating', c_retract == 200 and retract_resp['outcome'] == 'unrated' and budget.load_main_outcomes()['main-http-retract']['label'] == 'unrated'))
            with patch.object(budget, 'record_main_outcome', side_effect=ValueError('bad rating')):
                c_mock_val = http_req(base + '/api/main-outcomes', 'POST', main_body, {'Origin': base})[0]
            with patch.object(budget, 'record_main_outcome', side_effect=PermissionError('read-only store')):
                c_mock_perm, mock_perm = http_req(base + '/api/main-outcomes', 'POST', main_body, {'Origin': base})
            tests.append(('POST main outcome maps ValueError to 400 and PermissionError to 403', c_mock_val == 400 and c_mock_perm == 403 and mock_perm['ok'] is False))
            verdict_body = {'workflow_id': 'wf_panel01', 'round_num': 2, 'review_run_id': 'r_http', 'artifact_run_ids': ['r_http'], 'verdict': 'changes_required', 'note': 'fix it'}
            c_verdict, verdict_resp = http_req(base + '/api/workflows/verdict', 'POST', verdict_body, {'Origin': base})
            verdict_events = [e for e in budget.load_workflow_events() if e.get('workflow_id') == 'wf_panel01' and e.get('ev') == 'verdict']
            tests.append(('POST workflow verdict persists loopback review with default user source', c_verdict == 200 and verdict_resp['ok'] is True and verdict_resp['workflow_id'] == 'wf_panel01' and verdict_resp['verdict'] == 'changes_required' and verdict_resp['record']['source'] == 'user' and bool(verdict_events) and verdict_events[-1]['round_num'] == 2 and verdict_events[-1]['review_run_id'] == 'r_http' and verdict_events[-1]['artifact_run_ids'] == ['r_http']))
            c_insp, insp_resp = http_req(base + '/api/workflows/verdict', 'POST', dict(verdict_body, workflow_id='wf_panel02', verdict='accepted', source='inspector'), {'Origin': base})
            tests.append(('POST workflow verdict allows inspector source only for trusted local', c_insp == 200 and insp_resp['record']['source'] == 'inspector' and [e for e in budget.load_workflow_events() if e.get('workflow_id') == 'wf_panel02'][-1]['source'] == 'inspector'))
            tests.append(('POST workflow verdict and close require Origin even for loopback', http_req(base + '/api/workflows/verdict', 'POST', verdict_body)[0] == 403 and http_req(base + '/api/workflows/verdict', 'POST', verdict_body, {'Origin': 'http://evil.example'})[0] == 403 and http_req(base + '/api/workflows/close', 'POST', {'workflow_id': 'wf_panel01', 'closure': 'accepted'})[0] == 403 and http_req(base + '/api/workflows/close', 'POST', {'workflow_id': 'wf_panel01', 'closure': 'accepted'}, {'Origin': 'http://evil.example'})[0] == 403))
            invalid_verdicts = [dict(verdict_body, workflow_id='bad-id'), dict(verdict_body, workflow_id='wf_a1234'),
                                dict(verdict_body, verdict='bogus'), {k: v for k, v in verdict_body.items() if k != 'verdict'},
                                dict(verdict_body, round_num=0), dict(verdict_body, round_num=-1), dict(verdict_body, round_num=1.5),
                                dict(verdict_body, round_num='2'), dict(verdict_body, round_num=True),
                                dict(verdict_body, review_run_id='../bad'), dict(verdict_body, review_run_id=123),
                                dict(verdict_body, artifact_run_ids='r_http'), dict(verdict_body, artifact_run_ids=['../bad']),
                                dict(verdict_body, artifact_run_ids=[123]), dict(verdict_body, note='x' * 281),
                                dict(verdict_body, note=123), dict(verdict_body, unexpected=1), dict(verdict_body, source='bogus')]
            tests.append(('POST workflow verdict validates ids, round, verdict and note with 400', all(http_req(base + '/api/workflows/verdict', 'POST', body, {'Origin': base})[0] == 400 for body in invalid_verdicts)))
            close_body = {'workflow_id': 'wf_panel01', 'closure': 'accepted', 'note': 'done'}
            c_close, close_resp = http_req(base + '/api/workflows/close', 'POST', close_body, {'Origin': base})
            close_events = [e for e in budget.load_workflow_events() if e.get('workflow_id') == 'wf_panel01' and e.get('ev') == 'close']
            tests.append(('POST workflow close persists loopback closure with default user source', c_close == 200 and close_resp['ok'] is True and close_resp['closure'] == 'accepted' and close_resp['record']['source'] == 'user' and bool(close_events) and close_events[-1]['closure'] == 'accepted'))
            c_orch, orch_resp = http_req(base + '/api/workflows/close', 'POST', {'workflow_id': 'wf_panel03', 'closure': 'abandoned', 'source': 'orchestrator'}, {'Origin': base})
            tests.append(('POST workflow close allows orchestrator source only for trusted local', c_orch == 200 and orch_resp['record']['source'] == 'orchestrator'))
            invalid_closes = [dict(close_body, workflow_id='bad-id'), dict(close_body, closure='bogus'),
                              {k: v for k, v in close_body.items() if k != 'closure'}, dict(close_body, note='x' * 281),
                              dict(close_body, note=123), dict(close_body, unexpected=1), dict(close_body, source='bogus')]
            tests.append(('POST workflow close validates workflow, closure and note with 400', all(http_req(base + '/api/workflows/close', 'POST', body, {'Origin': base})[0] == 400 for body in invalid_closes)))
            tests.append(('POST workflow verdict and close reject oversized bodies with 413', http_req(base + '/api/workflows/verdict', 'POST', dict(verdict_body, note='x' * 5000), {'Origin': base})[0] == 413 and http_req(base + '/api/workflows/close', 'POST', dict(close_body, note='x' * 5000), {'Origin': base})[0] == 413))
            with patch.object(budget, 'record_workflow_verdict', side_effect=PermissionError('read-only store')):
                c_wf_perm = http_req(base + '/api/workflows/verdict', 'POST', verdict_body, {'Origin': base})[0]
            with patch.object(budget, 'record_workflow_close', side_effect=ValueError('bad close')):
                c_wf_val = http_req(base + '/api/workflows/close', 'POST', close_body, {'Origin': base})[0]
            tests.append(('POST workflow endpoints map PermissionError to 403 and ValueError to 400', c_wf_perm == 403 and c_wf_val == 400))

            with patch.object(srv.history_mod, 'scan_history', wraps=srv.history_mod.scan_history) as scans:
                c_heat, heat = http_req(base + '/api/heatmap')
                tests.append(('GET heatmap returns the locked 16-week contract across CLI and fleet',
                              c_heat == 200 and heat['ok'] and heat['weeks'] == 16 and heat['metric'] == 'tokens'
                              and heat['sources'] == ['fleet', 'pi'] and heat['totals']['tokens'] == 122
                              and set(heat) == {'ok', 'weeks', 'metric', 'agy_scope', 'history_scope', 'start_date', 'end_date', 'providers', 'models', 'sources', 'totals', 'days'}))
                tests.append(('GET heatmap invalid metric is HTTP 400 without rescanning',
                              http_req(base + '/api/heatmap?metric=bogus')[0] == 400 and scans.call_count == 1))
                _, filtered = http_req(base + '/api/heatmap?weeks=0&metric=cost&provider=gpt&source=pi&model=gpt-6.1-sol')
                tests.append(('GET heatmap clamps weeks and forwards all filters', filtered['weeks'] == 1
                              and filtered['metric'] == 'cost' and filtered['totals']['tokens'] == 12
                              and http_req(base + '/api/heatmap?weeks=999')[1]['weeks'] == 52
                              and http_req(base + '/api/heatmap?weeks=bad')[1]['weeks'] == 16 and scans.call_count == 1))
                tick = time.perf_counter()
                replies = [http_req(base + '/api/heatmap') for _ in range(50)]
                average = (time.perf_counter() - tick) / 50
                tests.append(('warm heatmap GETs reuse serialized responses below 3ms average',
                              all(reply == (200, heat) for reply in replies) and scans.call_count == 1 and average < 0.003))
                mono_clock.return_value = fixed_mono + 30
                with ThreadPoolExecutor(max_workers=8) as executor:
                    replies = list(executor.map(lambda _: http_req(base + '/api/heatmap'), range(16)))
                tests.append(('30s heatmap TTL expiry coalesces concurrent scans under one lock',
                              scans.call_count == 2 and all(reply == (200, heat) for reply in replies)))
                clock.return_value = fixed_now + 86400
                http_req(base + '/api/heatmap')
                tests.append(('heatmap grid refreshes at local date rollover even within TTL', scans.call_count == 3))
                clock.return_value = fixed_now
                mono_clock.return_value = fixed_mono
                c_mat, mat = http_req(base + '/api/matrix?days=112&metric=tokens')
                tests.append(('GET matrix shares the locked scan cache and returns Model x CLI rows',
                              c_mat == 200 and mat['ok'] and mat['totals']['tokens'] == 122
                              and set(mat['sources']) == {'fleet', 'pi'} and len(mat['rows']) >= 1
                              and http_req(base + '/api/matrix?metric=bad')[0] == 400))

            # Scope integration uses isolated snapshots, per-turn transcripts and ledger rows.
            tests.append(('explicit history roots isolate default main AGY snapshots', srv.agy_sessions_dir is None))
            main_sessions = os.path.join(td, 'main-sessions')
            os.makedirs(main_sessions)
            main_rec = dict(conversationId='main-http', modelId='Claude Opus 5.5 (High)',
                            updatedAt=fixed_now * 1000, costUsd=3.25,
                            sessionCache=dict(totalPrompt=80, cacheRead=50, cacheWrite=10,
                                              uncachedInput=20, turns=4))
            _atomic_write_json(os.path.join(main_sessions, 'main.json'), main_rec)
            _atomic_write_json(os.path.join(main_sessions, 'overlap.json'),
                               dict(main_rec, conversationId='delegated-http', costUsd=9999))
            for cid, inp in (('main-http', 5), ('delegated-http', 9999)):
                logs = os.path.join(td, 'brain', cid, '.system_generated', 'logs')
                os.makedirs(logs, exist_ok=True)
                with open(os.path.join(logs, 'transcript.jsonl'), 'w', encoding='utf-8') as stream:
                    for turn_index in range(4):
                        turn_ts = fixed_now - 86400 if turn_index == 0 else fixed_now
                        stream.write(json.dumps(dict(
                            type='PLANNER_RESPONSE', model='claude-opus-5-5', input_tokens=inp,
                            cache_read_tokens=10, cache_creation_input_tokens=5, output_tokens=5,
                            created_at=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(turn_ts)))) + '\n')
            scope_runs = budget.load_runs(limit=None, now=fixed_now) + [dict(
                run_id='r_scope_agy', adapter='agy', session_id='delegated-http', pool='agy',
                model='gemini-4-neon', ts=fixed_now, exit_class='ok', turns=2,
                usage=dict(in_uncached=10, cache_read=20, cache_write=0, in_total=30, out=5))]
            # Default production construction must retain AGY_BRAIN_DIR, while
            # injected roots/session paths remain strictly isolated from it.
            env_sessions = os.path.join(td, 'brain-env-default', 'sessions')
            injected_sessions = os.path.join(td, 'brain-env-injected', 'sessions')
            env_brain = os.path.join(td, 'brain-env-override')
            for root, inp in ((env_brain, 17),
                              (os.path.join(os.path.dirname(env_sessions), 'brain'), 91),
                              (os.path.join(os.path.dirname(injected_sessions), 'brain'), 37)):
                logs = os.path.join(root, 'env-conversation', '.system_generated', 'logs')
                os.makedirs(logs)
                with open(os.path.join(logs, 'transcript.jsonl'), 'w', encoding='utf-8') as stream:
                    stream.write(json.dumps(dict(type='PLANNER_RESPONSE', model='gemini-4-neon',
                        input_tokens=inp, output_tokens=3,
                        created_at=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(fixed_now)))) + '\n')
            with patch.dict(os.environ, AGY_MAIN_SESSIONS_DIR=env_sessions, AGY_BRAIN_DIR=env_brain):
                for label, kwargs, expected_tokens in (
                        ('default env brain', {}, 20),
                        ('explicit sibling brain', dict(history_roots={}, agy_sessions_dir=injected_sessions), 40),
                        ('injected CLI roots only', dict(history_roots={}), 0)):
                    env_srv = FleetHTTPServer(("127.0.0.1", DEFAULT_PORT), FleetHandler,
                                              auto_refresh=False, bind_and_activate=False,
                                              fx_fetch_fn=None, **kwargs)
                    try:
                        with patch.object(env_srv.history_mod, 'default_roots', return_value={}), \
                             patch.object(env_srv.budget_mod, 'load_runs', return_value=[]):
                            for endpoint in ('heatmap', 'matrix'):
                                code, payload = http_req(base + f'/api/{endpoint}?agy_scope=all', server=env_srv)
                                tests.append((f'P1 GET {endpoint} resolves {label} without scanning host roots',
                                              code == 200 and payload['totals']['tokens'] == expected_tokens
                                              and set(payload['sources']) == ({'agy-main'} if expected_tokens else set())))
                        if label == 'default env brain':
                            tests.append(('P1 default panel preserves history sentinel for AGY_BRAIN_DIR resolution',
                                          env_srv.agy_sessions_dir is env_srv.history_mod._DEFAULT_AGY_SESSIONS))
                    finally:
                        env_srv.server_close()
            with patch.object(srv, 'agy_sessions_dir', main_sessions), \
                 patch.object(srv, '_heatmap_buckets', None), \
                 patch.object(srv, '_fleet_heatmap_buckets', None), \
                 patch.object(srv, '_heatmap_expires', 0), \
                 patch.object(srv, '_heatmap_day', None), \
                 patch.object(srv, '_heatmap_responses', {}), \
                 patch.object(budget, 'load_runs', return_value=scope_runs), \
                 patch.object(srv.history_mod, 'scan_history', wraps=srv.history_mod.scan_history) as scans:
                for endpoint in ('heatmap', 'matrix'):
                    scoped_payloads = {}
                    for scope, expected_sources, expected_tokens in (
                            ('none', {'fleet', 'pi'}, 122),
                            ('delegated', {'fleet', 'pi', 'agy'}, 157),
                            ('all', {'fleet', 'pi', 'agy', 'agy-main'}, 257)):
                        code, payload = http_req(base + f'/api/{endpoint}?agy_scope={scope}')
                        scoped_payloads[scope] = payload
                        tests.append((f'GET {endpoint} scope={scope} filters usage and facets',
                                      code == 200 and payload['agy_scope'] == scope
                                      and set(payload['sources']) == expected_sources
                                      and payload['totals']['tokens'] == expected_tokens))
                    tests.append((f'GET {endpoint} main transcripts deduplicate delegated session IDs',
                                  scoped_payloads['all']['totals']['turns']
                                      == scoped_payloads['delegated']['totals']['turns'] + 4
                                  and abs(scoped_payloads['all']['totals']['cost']
                                          - scoped_payloads['delegated']['totals']['cost'] - 0.000588) < 1e-10))
                    if endpoint == 'heatmap':
                        today_key = time.strftime('%Y-%m-%d', time.localtime(fixed_now))
                        yesterday_key = time.strftime('%Y-%m-%d', time.localtime(fixed_now - 86400))
                        daily = {d['date']: d for d in scoped_payloads['all']['days']}
                        delegated_days = {d['date']: d for d in scoped_payloads['delegated']['days']}
                        tests.append(('GET heatmap main turns split across transcript dates including output',
                                      daily[today_key]['tokens'] - delegated_days[today_key]['tokens'] == 75
                                      and daily[yesterday_key]['tokens'] - delegated_days[yesterday_key]['tokens'] == 25
                                      and daily[today_key]['out'] - delegated_days[today_key]['out'] == 15
                                      and daily[yesterday_key]['out'] - delegated_days[yesterday_key]['out'] == 5))
                    tests.append((f'GET {endpoint} legacy include_agy still maps to delegated',
                                  http_req(base + f'/api/{endpoint}?include_agy=1')[1] == scoped_payloads['delegated']
                                  and http_req(base + f'/api/{endpoint}?include_agy=0')[1] == scoped_payloads['none']))
                    tests.append((f'GET {endpoint} explicit scope overrides include_agy and aliases work',
                                  http_req(base + f'/api/{endpoint}?agy_scope=none&include_agy=1')[1] == scoped_payloads['none']
                                  and http_req(base + f'/api/{endpoint}?agy_scope=main')[1] == scoped_payloads['all']))
                    tests.append((f'GET {endpoint} invalid AGY scope is HTTP 400',
                                  http_req(base + f'/api/{endpoint}?agy_scope=bogus')
                                      == (400, {'ok': False, 'error': 'Invalid agy_scope'})))
                tests.append(('all three heatmap/matrix scopes share one all-scope locked scan',
                              scans.call_count == 1 and scans.call_args.kwargs['agy_scope'] == 'all'
                              and scans.call_args.kwargs['agy_sessions_dir'] == main_sessions))
                observed = srv.observed_30d_api_eq(now=fixed_now)
                without_main = [b for b in srv._heatmap_buckets if b['source'] != 'agy-main']
                with patch.object(srv, '_heatmap_buckets', without_main):
                    tests.append(('observed 30d API-eq ignores coarse main AGY cached buckets',
                                  observed == srv.observed_30d_api_eq(now=fixed_now)
                                  and 'agy-3p' not in observed and scans.call_count == 1))
                with patch.object(srv, '_heatmap_buckets', None), \
                     patch.object(budget, 'load_runs', return_value=[]), \
                     patch.object(srv.history_mod, '_read_cache', return_value={'fixture': {'buckets': [
                         dict(source='agy-main', provider='agy-3p', date=time.strftime('%Y-%m-%d'), cost=9999),
                         dict(source='pi', provider='gpt', date=time.strftime('%Y-%m-%d', time.localtime(fixed_now)), cost=1.5)]}}):
                    tests.append(('observed 30d API-eq ignores main snapshots in read-only disk fallback',
                                  srv.observed_30d_api_eq(now=fixed_now) == {'gpt-pi': 1.5} and scans.call_count == 1))
                today = time.strftime('%Y-%m-%d', time.localtime(fixed_now))
                cutoff_date = time.strftime('%Y-%m-%d', time.localtime(fixed_now - 29 * 86400))
                old_date = time.strftime('%Y-%m-%d', time.localtime(fixed_now - 30 * 86400))
                main_session_buckets = [
                    dict(source='agy-main', provider='agy', date=today, cost=1200.125),
                    dict(source='agy-main', provider='agy', date=cutoff_date, cost=499.875),
                    dict(source='agy-main', provider='agy-3p', date=today, cost=67.404, telemetry_only=False),
                    dict(source='agy-main', provider='agy', date=today, cost=55555, telemetry_only=True),
                    dict(source='agy-native', provider='agy-3p', date=today, cost=99999),
                    dict(source='agy-main', provider='agy', date=old_date, cost=77777),
                    dict(source='agy-main', provider='agy', date=today, cost=0),
                    dict(source='agy-main', provider='agy', date=today, cost=-1),
                    dict(source='agy-main', provider='agy', date=today, cost='999'),
                    dict(source='agy-main', provider='', date=today, cost=999),
                    dict(source='agy', provider='agy', date=today, cost=40),
                    dict(source='pi', provider='gpt', date=today, cost=27.3)]
                with patch.object(srv, '_heatmap_buckets', main_session_buckets), \
                     patch.object(budget, 'load_runs', return_value=[]):
                    tests.append(('observed main-session API-eq includes cutoff day and rounds providers, excluding native and telemetry',
                                  srv.observed_30d_main_api_eq(now=fixed_now) == {'agy': 1700.0, 'agy-3p': 67.4}
                                  and srv.observed_30d_api_eq(now=fixed_now) == {'agy': 40.0, 'gpt-pi': 27.3}
                                  and scans.call_count == 1))
                with patch.object(srv, '_heatmap_buckets', None), \
                     patch.object(budget, 'load_runs', return_value=[]), \
                     patch.object(srv.history_mod, '_read_cache',
                                  return_value={'fixture': {'buckets': main_session_buckets}}):
                    tests.append(('observed main-session API-eq disk fallback stays read-only and leaves delegated spend unchanged',
                                  srv.observed_30d_main_api_eq(now=fixed_now) == {'agy': 1700.0, 'agy-3p': 67.4}
                                  and srv.observed_30d_api_eq(now=fixed_now) == {'agy': 40.0, 'gpt-pi': 27.3}
                                  and srv._heatmap_buckets is None and scans.call_count == 1))
                # P1-3: warming the heatmap with heavy agy-native spend must not
                # change observed economics or routing evaluation at all.
                native_heavy = list(srv._heatmap_buckets or []) + [
                    dict(source='agy-native', provider='agy-3p', date=time.strftime('%Y-%m-%d', time.localtime(fixed_now)), cost=99999),
                    dict(source='agy-native', provider='gpt', date=time.strftime('%Y-%m-%d', time.localtime(fixed_now)), cost=88888),
                    dict(source='agy-native', provider='claude', date=time.strftime('%Y-%m-%d', time.localtime(fixed_now)), cost=77777)]
                observed_before_native = srv.observed_30d_api_eq(now=fixed_now)
                routing_before_native = http_req(base + '/api/routing')[1]
                with patch.object(srv, '_heatmap_buckets', native_heavy):
                    observed_after_native = srv.observed_30d_api_eq(now=fixed_now)
                    srv.clear_response_cache()  # Force a real re-evaluation against the patched buckets.
                    routing_after_native = http_req(base + '/api/routing')[1]
                tests.append(('agy-native heatmap spend never leaks into observed_30d_api_eq or routing economics',
                              observed_after_native == observed_before_native
                              and json.dumps(routing_after_native, sort_keys=True, allow_nan=False)
                              == json.dumps(routing_before_native, sort_keys=True, allow_nan=False)))
                # P1-3 part 2: telemetry_only buckets are excluded regardless of source/adapter.
                telemetry_buckets = [
                    dict(source='claude', provider='claude', date=time.strftime('%Y-%m-%d', time.localtime(fixed_now)), cost=55555, telemetry_only=True),
                    dict(source='pi', provider='gpt', date=time.strftime('%Y-%m-%d', time.localtime(fixed_now)), cost=1.5)]
                with patch.object(srv, '_heatmap_buckets', telemetry_buckets), \
                     patch.object(budget, 'load_runs', return_value=[]):
                    telemetry_observed = srv.observed_30d_api_eq(now=fixed_now)
                with patch.object(srv, '_heatmap_buckets', None), \
                     patch.object(budget, 'load_runs', return_value=[]), \
                     patch.object(srv.history_mod, '_read_cache', return_value={'fixture': {'buckets': [
                         dict(source='claude', provider='claude', date=time.strftime('%Y-%m-%d', time.localtime(fixed_now)), cost=44444, telemetry_only=True),
                         dict(source='pi', provider='gpt', date=time.strftime('%Y-%m-%d', time.localtime(fixed_now)), cost=2.5)]}}):
                    telemetry_disk_observed = srv.observed_30d_api_eq(now=fixed_now)
                tests.append(('telemetry_only bucket with source=claude is excluded from observed_30d_api_eq',
                              telemetry_observed == {'gpt-pi': 1.5} and telemetry_disk_observed == {'gpt-pi': 2.5}
                              and 'claude' not in telemetry_observed and 'claude' not in telemetry_disk_observed))
            gpt_cache = {
                '/pi/shared.jsonl': {
                    'session_id': '2027-01-14T10-00-00-000Z_shared-pi',
                    'buckets': [dict(source='pi', provider='gpt', date=today, cost=1.0, tokens=100)]},
                '/omp/native.jsonl': {
                    'session_id': 'native-omp',
                    'buckets': [dict(source='omp', provider='gpt', date=today, cost=2.0, tokens=200)]},
                '/codex/native.jsonl': {
                    'session_id': 'native-codex',
                    'buckets': [dict(source='codex', provider='gpt', date=today, cost=4.0, tokens=300)]}}
            gpt_runs = [
                dict(run_id='r_gpt_pi', adapter='pi', session_id='ledger-pi', pool='gpt-pi',
                     model='gpt-6.1-sol', date=today, exit_class='ok', cost_api_eq=8.0),
                dict(run_id='r_gpt_omp', adapter='omp', session_id='ledger-omp', pool='gpt-omp',
                     model='gpt-6.1-sol', date=today, exit_class='ok', cost_api_eq=16.0),
                dict(run_id='r_gpt_dup', adapter='pi', session_id='shared-pi', pool='gpt-pi',
                     model='gpt-6.1-sol', date=today, exit_class='ok', cost_api_eq=100.0)]
            gpt_warm_buckets = [
                dict(source='pi', provider='gpt', date=today, cost=1.0),
                dict(source='omp', provider='gpt', date=today, cost=2.0),
                dict(source='codex', provider='gpt', date=today, cost=4.0),
                dict(source='fleet', provider='gpt', date=today, cost=24.0)]
            with patch.object(budget, 'load_runs', return_value=gpt_runs), \
                 patch.object(srv.history_mod, '_read_cache', return_value=gpt_cache), \
                 patch.object(srv, '_heatmap_buckets', None):
                gpt_cold = srv.observed_30d_api_eq(now=fixed_now)
            with patch.object(budget, 'load_runs', return_value=gpt_runs), \
                 patch.object(srv.history_mod, '_read_cache', return_value=gpt_cache), \
                 patch.object(srv, '_heatmap_buckets', gpt_warm_buckets):
                gpt_warm = srv.observed_30d_api_eq(now=fixed_now)
            tests.append(('observed 30d API-eq splits GPT pools and dedupes fleet ledger against CLI session IDs',
                          gpt_cold == gpt_warm == {'gpt-pi': 9.0, 'gpt-omp': 18.0, 'codex': 4.0}
                          and scans.call_count == 1))
            delegated_cache = {
                '/pi/native.jsonl': {
                    'session_id': 'native-pi',
                    'buckets': [dict(source='pi', provider='gpt', date=today, cost=1.25, tokens=50)]},
                '/agy-main/main.json': {
                    'session_id': 'main-agy',
                    'buckets': [dict(source='agy-main', provider='agy', date=today, cost=999.0, tokens=10)]}}
            delegated_runs = [
                dict(run_id='r_agy', adapter='agy', session_id='child-agy', pool='agy',
                     model='gemini-4-neon', date=today, exit_class='ok', cost_api_eq=3.5),
                dict(run_id='r_agy_3p', adapter='agy', session_id='child-agy-3p', pool='agy-3p',
                     model='claude-opus-5-5', date=today, exit_class='ok', cost_api_eq=7.25),
                dict(run_id='r_ultra', adapter='pi', session_id='child-ultra', pool='pi-ultra',
                     model='gemini-4-pro', date=today, exit_class='ok', cost_api_eq=2.5),
                dict(run_id='r_child_pi', adapter='pi', session_id='child-pi', pool='gpt-pi',
                     model='gpt-6.1-sol', date=today, exit_class='ok', cost_api_eq=6.0),
                dict(run_id='r_child_omp', adapter='omp', session_id='child-omp', pool='gpt-omp',
                     model='gpt-6.1-sol', date=today, exit_class='ok', cost_api_eq=9.0),
                dict(run_id='r_running', adapter='agy', session_id='running', pool='agy',
                     date=today, exit_class='running', cost_api_eq=500.0),
                dict(run_id='r_native', adapter='agy-native', session_id='native', pool='agy',
                     date=today, exit_class='ok', cost_api_eq=500.0),
                dict(run_id='r_telemetry', adapter='pi', session_id='telemetry', pool='gpt-pi',
                     date=today, exit_class='ok', telemetry_only=True, cost_api_eq=500.0),
                dict(run_id='r_nan', adapter='pi', session_id='nan', pool='gpt-pi',
                     date=today, exit_class='ok', cost_api_eq=float('nan'))]
            delegated_warm_buckets = [
                dict(source='pi', provider='gpt', date=today, cost=1.25),
                dict(source='agy-main', provider='agy', date=today, cost=999.0),
                dict(source='agy', provider='agy', date=today, cost=3.5),
                dict(source='agy', provider='agy-3p', date=today, cost=7.25),
                dict(source='fleet', provider='pi-ultra', date=today, cost=2.5),
                dict(source='fleet', provider='gpt', date=today, cost=15.0)]
            expected_delegated = {'gpt-pi': 7.25, 'gpt-omp': 9.0, 'agy': 3.5, 'agy-3p': 7.25, 'pi-ultra': 2.5}
            with patch.object(budget, 'load_runs', return_value=delegated_runs), \
                 patch.object(srv.history_mod, '_read_cache', return_value=delegated_cache), \
                 patch.object(srv, '_heatmap_buckets', None):
                delegated_cold = srv.observed_30d_api_eq(now=fixed_now)
                cold_stays_unwarmed = srv._heatmap_buckets is None
            with patch.object(budget, 'load_runs', return_value=delegated_runs), \
                 patch.object(srv.history_mod, '_read_cache', return_value=delegated_cache), \
                 patch.object(srv, '_heatmap_buckets', delegated_warm_buckets):
                delegated_warm = srv.observed_30d_api_eq(now=fixed_now)
            tests.append(('observed 30d API-eq cold start includes delegated load_runs spend with warm parity',
                          delegated_cold == delegated_warm == expected_delegated
                          and cold_stays_unwarmed and scans.call_count == 1))

            old_day = (datetime.date.fromtimestamp(fixed_now) - datetime.timedelta(days=35)).isoformat()
            in_day = (datetime.date.fromtimestamp(fixed_now) - datetime.timedelta(days=2)).isoformat()
            unit_usage = dict(in_uncached=1_000_000, cache_read=0, cache_write=0,
                              in_total=1_000_000, out=0, tokens=1_000_000, turns=1)
            daily_rows = [
                dict(run_id='r_daily_valid', adapter='agy', pool='agy', model='gemini-4-neon',
                     date=old_day, ts=fixed_now - 35 * 86400, exit_class='ok', cost_api_eq=999.0,
                     usage_by_day=[
                         dict(unit_usage, date=old_day, model='gemini-4-neon', pool='agy'),
                         dict(unit_usage, date=in_day, model='gemini-4-neon', pool='agy')]),
                dict(run_id='r_daily_map', adapter='agy', pool='agy', model='gemini-4-neon',
                     date=old_day, ts=fixed_now - 35 * 86400, exit_class='ok', cost_api_eq=888.0,
                     usage_by_day={old_day: dict(cost_api_eq=50.0), in_day: dict(cost_api_eq=2.5)}),
                dict(run_id='r_daily_all_old', adapter='agy', pool='agy', model='gemini-4-neon',
                     date=old_day, ts=fixed_now - 35 * 86400, exit_class='ok', cost_api_eq=777.0,
                     usage_by_day=[dict(unit_usage, date=old_day, model='gemini-4-neon', pool='agy')]),
                dict(run_id='r_mixed_models', adapter='agy', pool='agy-3p', model='gemini-4-neon',
                     date=today, ts=fixed_now, exit_class='ok', cost_api_eq=555.0,
                     usage_by_model={
                         'gemini-4-neon': dict(cost_api_eq=4.8, model='gemini-4-neon', pool='agy-3p'),
                         'claude-sonnet-5-5': dict(cost_api_eq=3.2, model='claude-sonnet-5-5', pool='claude'),
                     }),
            ]
            day_in_ts = datetime.datetime.fromisoformat(in_day + 'T12:00:00').timestamp()
            expected_in_day_cost = budget.price_usage(unit_usage, 'gemini-4-neon', 'agy', at_ts=day_in_ts)[0]
            with patch.object(budget, 'load_runs', return_value=daily_rows), \
                 patch.object(srv.history_mod, '_read_cache', return_value={}), \
                 patch.object(srv, '_heatmap_buckets', []):
                split_observed = srv.observed_30d_api_eq(now=fixed_now)
            tests.append(('observed 30d API-eq expands usage_by_day against cutoff and splits usage_by_model without double counting',
                          math.isclose(split_observed.get('agy', 0.0), round(expected_in_day_cost + 2.5, 2), abs_tol=1e-9)
                          and math.isclose(split_observed.get('agy-3p', 0.0), 4.8, abs_tol=1e-9)
                          and math.isclose(split_observed.get('claude', 0.0), 3.2, abs_tol=1e-9)
                          and sum(split_observed.values()) < 20.0))

            claude_cache = {
                '/claude/recovered.jsonl': {
                    'session_id': 'sess-claude-recovered',
                    'buckets': [dict(source='claude', provider='claude', date=today, cost=2.5, tokens=100)]}}
            claude_runs = [dict(run_id='r_claude_recover', adapter='claude', pool='claude',
                                model='claude-sonnet-5-5', date=today, ts=fixed_now,
                                exit_class='ok', cost_api_eq=2.5)]
            def fake_recover(budget_arg, run_id):
                return 'sess-claude-recovered' if (budget_arg is budget and run_id == 'r_claude_recover') else ''
            with patch.object(budget, 'load_runs', return_value=claude_runs), \
                 patch.object(srv.history_mod, '_read_cache', return_value=claude_cache), \
                 patch.object(srv.history_mod, '_stream_session_id', side_effect=fake_recover) as recover_mock, \
                 patch.object(srv, '_heatmap_buckets', [dict(source='claude', provider='claude', date=today, cost=2.5)]):
                claude_observed = srv.observed_30d_api_eq(now=fixed_now)
            tests.append(('observed 30d API-eq recovers missing Claude session_id via _stream_session_id before dedup',
                          recover_mock.call_count == 1 and claude_observed == {'claude': 2.5}))

            # History scope has its own cache/ledger fixtures: native Claude overlaps
            # a dispatch SID, but fleet-only must retain the dispatch, not native totals.
            dispatch_roots = dict(history_roots, claude=os.path.join(td, 'fleet-scope-claude'))
            os.makedirs(dispatch_roots['claude'])
            with open(os.path.join(dispatch_roots['claude'], 'shared-claude.jsonl'), 'w') as stream:
                stream.write(json.dumps(dict(type='assistant', timestamp=fixed_now * 1000,
                    message=dict(id='native-claude', model='claude-sonnet-4-5',
                                 usage=dict(input_tokens=1000000, output_tokens=10)))) + '\n')
            dispatch_runs = scope_runs + [dict(
                run_id='r_scope_claude', adapter='claude', session_id='shared-claude', pool='claude',
                model='claude-opus-5-5', ts=fixed_now, exit_class='ok', turns=1,
                usage=dict(in_uncached=60, in_total=60, out=10)), dict(
                run_id='r_scope_running', adapter='claude', session_id='running', pool='claude',
                model='claude-opus-5-5', ts=fixed_now, exit_class='running', tokens=999999)]
            with patch.object(srv, 'history_roots', dispatch_roots), \
                 patch.object(srv, 'agy_sessions_dir', main_sessions), \
                 patch.object(srv, '_heatmap_buckets', None), \
                 patch.object(srv, '_fleet_heatmap_buckets', None), \
                 patch.object(srv, '_heatmap_expires', 0), \
                 patch.object(srv, '_heatmap_day', None), \
                 patch.object(srv, '_heatmap_responses', {}), \
                 patch.object(budget, '_budget_dir', return_value=os.path.join(td, 'history-scope-budget')), \
                 patch.object(budget, 'load_runs', return_value=dispatch_runs), \
                 patch.object(srv.history_mod, 'scan_history', wraps=srv.history_mod.scan_history) as scans, \
                 patch.object(srv.history_mod, 'scan_fleet_history', wraps=srv.history_mod.scan_fleet_history) as fleet_scans:
                observed_full = None
                for endpoint in ('heatmap', 'matrix'):
                    fleet_payloads = {}
                    for agy, expected_tokens in (('none', 180), ('delegated', 215), ('all', 215)):
                        code, payload = http_req(base + f'/api/{endpoint}?history_scope=fleet&agy_scope={agy}')
                        fleet_payloads[agy] = payload
                        tests.append((f'GET {endpoint} fleet/{agy} uses only ledger dispatches including overlapping Claude',
                                      code == 200 and payload['history_scope'] == 'fleet'
                                      and payload['agy_scope'] == ('delegated' if agy == 'all' else agy)
                                      and payload['totals']['tokens'] == expected_tokens
                                      and set(payload['sources']) == ({'pi', 'claude'} if agy == 'none'
                                                                      else {'pi', 'claude', 'agy'})))
                        if observed_full is None:
                            observed_full = srv.observed_30d_api_eq(now=fixed_now)
                            all_buckets = srv._heatmap_buckets
                    _, all_payload = http_req(base + f'/api/{endpoint}?history_scope=all&agy_scope=all')
                    tests.append((f'GET {endpoint} All CLIs preserves native history and main AGY totals',
                                  all_payload['history_scope'] == 'all' and all_payload['agy_scope'] == 'all'
                                  and all_payload['totals']['tokens'] == 1000267
                                  and set(all_payload['sources']) == {'claude', 'pi', 'fleet', 'agy', 'agy-main'}))
                    tests.append((f'GET {endpoint} history aliases/defaults and fleet all-AGY clamp share replies',
                                  fleet_payloads['all'] == fleet_payloads['delegated']
                                  and http_req(base + f'/api/{endpoint}?history_scope=dispatched')[1] == fleet_payloads['none']
                                  and http_req(base + f'/api/{endpoint}?agy_scope=all')[1] == all_payload
                                  and http_req(base + f'/api/{endpoint}?history_scope=local&agy_scope=all')[1] == all_payload))
                    tests.append((f'GET {endpoint} invalid history_scope returns HTTP 400 without scan',
                                  http_req(base + f'/api/{endpoint}?history_scope=bogus')
                                      == (400, {'ok': False, 'error': 'Invalid history_scope'})))
                    if endpoint == 'matrix':
                        tests.append(('fleet matrix exposes dispatched Claude model in Claude column only',
                                      any(r['label'] == 'claude-opus-5-5' and r['cells']['claude']['tokens'] == 70
                                          for r in fleet_payloads['none']['rows'])
                                      and not any(r['label'] == 'claude-sonnet-4-5'
                                                  for r in fleet_payloads['none']['rows'])))
                tests.append(('both history scopes share one locked 30s cache generation',
                              scans.call_count == fleet_scans.call_count == 1
                              and scans.call_args.kwargs['history_scope'] == 'all'
                              and fleet_scans.call_args.kwargs['agy_scope'] == 'delegated'))
                tests.append(('Fleet only leaves full-history 30d subscription efficiency unchanged',
                              srv._heatmap_buckets is all_buckets
                              and srv.observed_30d_api_eq(now=fixed_now) == observed_full
                              and observed_full.get('claude', 0) > 1))
                mono_clock.return_value = fixed_mono + 30
                with ThreadPoolExecutor(max_workers=8) as executor:
                    replies = list(executor.map(lambda idx: http_req(base + '/api/'
                        + ('heatmap?history_scope=fleet' if idx % 2 else 'matrix?history_scope=all')), range(16)))
                tests.append(('30s expiry refreshes both history caches once across concurrent scope requests',
                              scans.call_count == fleet_scans.call_count == 2
                              and all(code == 200 for code, _ in replies)
                              and srv.observed_30d_api_eq(now=fixed_now) == observed_full))
                clock.return_value = fixed_now + 86400
                http_req(base + '/api/matrix?history_scope=fleet')
                tests.append(('date rollover refreshes full and fleet caches together within TTL',
                              scans.call_count == fleet_scans.call_count == 3))
                clock.return_value = fixed_now
                mono_clock.return_value = fixed_mono

            # /api/usage role/specialty facets and filters. Uses its own ledger directory so the shared
            # single-run fixture above and the later routing/overview checks keep their exact run counts.
            usage_dir = os.path.join(td, 'usage-facets')
            os.makedirs(usage_dir, mode=0o700, exist_ok=True)
            _atomic_write_json(os.path.join(usage_dir, 'snapshot.json'),
                               _load_json_safe(os.path.join(bdir, 'snapshot.json'), {'pools': {}}))
            with patch.dict(os.environ, {'AGY_BUDGET_DIR': usage_dir}):
                for facet_run in (('r_facet_write', 'k3', 'kimi', 'kimi-coding/k3', 'write', '', 400),
                                  ('r_facet_canon', 'k3', 'kimi', 'kimi-coding/k3', 'project-coding', 'long-context-synthesis', 300),
                                  ('r_facet_blank', 'k3', 'kimi', 'kimi-coding/k3', '', '', 200),
                                  ('r_facet_review', 'sol', 'gpt-pi', 'openai-codex/gpt-6.1-sol', 'review', 'backend-systems', 100)):
                    facet_id, facet_agent, facet_pool, facet_model, facet_role, facet_specialty, facet_age = facet_run
                    budget.record_dispatch(agent_id=facet_agent, pool=facet_pool, adapter='pi', model=facet_model,
                                           thinking='high', preset='quick', mode='read-only', duration_s=30, exit_code=0,
                                           run_id=facet_id, role=facet_role, specialty=facet_specialty, now=fixed_now - facet_age)
                c_facets, facets_all = http_req(base + '/api/usage')
                c_by_write, by_write = http_req(base + '/api/usage?role=write')
                c_by_canon, by_canon = http_req(base + '/api/usage?role=project-coding')
                c_by_blank, by_blank = http_req(base + '/api/usage?role=@unlabeled')
                c_by_spec, by_spec = http_req(base + '/api/usage?specialty=long-context-synthesis')
                c_by_both, by_both = http_req(base + '/api/usage?role=write&specialty=long-context-synthesis')

            context_dir = os.path.join(td, 'usage-context')
            os.makedirs(context_dir, mode=0o700)
            _atomic_write_json(os.path.join(context_dir, 'snapshot.json'), {'pools': {}})
            context_summary = os.path.join(context_dir, 'summary.json')
            context_common = dict(agent_id='sol', pool='gpt-pi', adapter='pi', model='openai-codex/gpt-6.1-sol', thinking='',
                                  preset='', mode='write', duration_s=5)

            def write_context_trace(run_id, totals):
                path = os.path.join(context_dir, 'runs', run_id, 'trace.jsonl')
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, 'w') as stream:
                    for idx, total in enumerate(totals, 1):
                        stream.write(json.dumps({'ev': 'turn', 'idx': idx, 'usage': {'in_total': total, 'coverage': 'full'}}) + '\n')

            with patch.dict(os.environ, {'AGY_BUDGET_DIR': context_dir}):
                _atomic_write_json(context_summary, {'turns': 1, 'context': {
                    'first_turn_tokens': 5, 'peak_turn_tokens': 27200, 'last_turn_tokens': 5}})
                for age, run_id, code, extra in ((50, 'r_cx_old', 124, {'exit_class': 'timeout_working'}),
                                                 (40, 'r_cx_new', 0, {'summary_file': context_summary}), (30, 'r_cx_none', 0, {})):
                    budget.record_start(run_id=run_id, session_key='/s/ctx' if run_id != 'r_cx_none' else '', session_mode='resume',
                                        agent='sol', now=fixed_now - age, **({'session_policy': 'sticky_rotated', 'session_rotate_reason': 'compacted'}
                                                                            if run_id == 'r_cx_new' else {}))
                    budget.record_dispatch(**context_common, exit_code=code, run_id=run_id, session_mode='resume',
                                           trace_rel=f'runs/{run_id}/trace.jsonl', now=fixed_now - age + 5, **extra)
                write_context_trace('r_cx_old', (20000, 136000, 60000))
                write_context_trace('r_cx_new', (999999,))
                with patch.object(budget, 'read_trace_context', wraps=budget.read_trace_context) as trace_reads:
                    context_polls = [http_req(base + '/api/usage')[1] for _ in range(3)]
                    c_ctx_detail, ctx_detail = http_req(base + '/api/runs/r_cx_old')
                    reads_when_warm = trace_reads.call_count
                    write_context_trace('r_cx_old', (20000, 30000))
                    _, ctx_changed = http_req(base + '/api/runs/r_cx_old')
                    reads_after_change = trace_reads.call_count
            context_rows = {r['run_id']: r for r in context_polls[0]['runs']}
            tests.append(('usage and run detail lazily backfill historical context from traces with policy fields',
                          c_ctx_detail == 200 and context_rows['r_cx_old']['context'] == ctx_detail['run']['context'] == {
                              'first_turn_tokens': 20000, 'peak_turn_tokens': 136000, 'last_turn_tokens': 60000, 'growth_tokens': 40000,
                              'window_tokens': 272000, 'window_pct': 50.0, 'compacted': True, 'compaction_source': 'inferred',
                              'policy_tone': 'bad', 'policy_state': 'compacted'}
                          and context_rows['r_cx_none']['context'] is None))
            tests.append(('persisted context wins over the trace and session policy fields pass through usage rows',
                          context_rows['r_cx_new']['context']['peak_turn_tokens'] == 27200
                          and context_rows['r_cx_new']['context']['window_pct'] == 10.0
                          and context_rows['r_cx_new']['session_policy'] == 'sticky_rotated'
                          and context_rows['r_cx_new']['session_rotate_reason'] == 'compacted'
                          and {rid: r['resumed_after_timeout'] for rid, r in context_rows.items()}
                          == {'r_cx_old': False, 'r_cx_new': True, 'r_cx_none': False}))
            tests.append(('repeated polls reuse the cached trace context until the trace file changes',
                          context_polls[0]['runs'] == context_polls[2]['runs'] and reads_when_warm == 1 and reads_after_change == 2
                          and ctx_changed['run']['context']['peak_turn_tokens'] == 30000))
            small_cache = _TraceContextCache(max_entries=2)
            with patch.dict(os.environ, {'AGY_BUDGET_DIR': context_dir}):
                for run_id in ('r_lru_1', 'r_lru_2', 'r_lru_3'):
                    write_context_trace(run_id, (7,))
                    small_cache.get(budget, {'run_id': run_id})
                late_total = [small_cache.get(budget, {'run_id': 'r_lru_3', 'adapter': 'pi', 'turns': n, 'usage': {'in_total': 7}})
                              for n in (None, 4)]
                small_cache.get(budget, {'run_id': 'r_lru_2'})
                small_cache.get(budget, {'run_id': 'r_lru_3'})
                unsafe_context = small_cache.get(budget, {'run_id': 'x', 'trace_rel': '../usage-context/runs/r_lru_1/trace.jsonl'})
            tests.append(('trace context cache re-judges an unchanged trace once run totals arrive',
                          late_total[0]['peak_turn_tokens'] == 7 and late_total[1] is None))
            tests.append(('trace context cache stays bounded, evicts oldest and rejects traversal',
                          [key[0] for key in small_cache._entries] == ['r_lru_2', 'r_lru_3'] and unsafe_context is None))

            def usage_run_ids(payload):
                return {r['run_id'] for r in payload['runs']}

            tests.append(('GET usage returns agent_role_stats, role_facets and specialty_facets with aliases folded into canonical roles',
                          c_facets == 200 and facets_all['kpis']['runs'] == 4
                          and usage_run_ids(facets_all) == {'r_facet_write', 'r_facet_canon', 'r_facet_blank', 'r_facet_review'}
                          and {(s['agent_id'], s['role']): s['runs'] for s in facets_all['agent_role_stats']}
                          == {('k3', 'project-coding'): 2, ('k3', ''): 1, ('sol', 'review'): 1}
                          and {f['role']: f['runs'] for f in facets_all['role_facets']}
                          == {'project-coding': 2, '': 1, 'review': 1}
                          and {f['specialty']: f['runs'] for f in facets_all['specialty_facets']}
                          == {'long-context-synthesis': 1, 'backend-systems': 1}))
            tests.append(('GET usage role=write is equivalent to role=project-coding (same runs, kpis and role stats)',
                          c_by_write == c_by_canon == 200
                          and usage_run_ids(by_write) == usage_run_ids(by_canon) == {'r_facet_write', 'r_facet_canon'}
                          and by_write['kpis']['runs'] == 2 and by_write['kpis'] == by_canon['kpis']
                          and by_write['runs'] == by_canon['runs']
                          and by_write['agent_role_stats'] == by_canon['agent_role_stats']
                          and all(r['role'] == 'project-coding' for r in by_write['runs'])
                          and {r['run_id']: r.get('role_raw') for r in by_write['runs']}
                          == {'r_facet_write': 'write', 'r_facet_canon': None}))
            tests.append(('GET usage role=@unlabeled returns only the unlabeled run',
                          c_by_blank == 200 and usage_run_ids(by_blank) == {'r_facet_blank'}
                          and by_blank['kpis']['runs'] == 1 and all(r['role'] == '' for r in by_blank['runs'])
                          and [(s['agent_id'], s['role'], s['runs']) for s in by_blank['agent_role_stats']] == [('k3', '', 1)]))
            tests.append(('GET usage specialty filter returns only matching runs, alone and combined with a role alias',
                          c_by_spec == c_by_both == 200
                          and usage_run_ids(by_spec) == usage_run_ids(by_both) == {'r_facet_canon'}
                          and by_spec['kpis']['runs'] == 1
                          and all(r['specialty'] == 'long-context-synthesis' for r in by_spec['runs'])
                          and [(s['agent_id'], s['role'], s['runs']) for s in by_spec['agent_role_stats']] == [('k3', 'project-coding', 1)]))

            available_pools = d_ov["gate"]["available_pools"]
            registry = d_ov["agents"]["registry"]
            default_picks = d_ov["agents"]["default_pick_agents"]
            expected_pools = sorted({
                srv.gate_mod.pool_to_gate_backend(str(a.get("pool") or "").strip().lower())
                for a in registry["agents"].values()
                if isinstance(a, dict) and a.get("enabled") is not False and str(a.get("pool") or "").strip()
            } | {
                srv.gate_mod.pool_to_gate_backend(str(p).strip().lower())
                for p in ((d_ov["gate"].get("active_focus") or {}).get("agents") or [])
                if isinstance(p, str) and p.strip()
            })
            tests.append((
                "overview exposes canonical available pools and registry-backed default picks",
                available_pools == sorted(set(available_pools))
                and available_pools == expected_pools
                and not {"gpt-pi", "gpt-omp"}.intersection(available_pools)
                and bool(default_picks)
                and default_picks == [aid for aid in registry["roster_order"] if aid in registry["agents"] and aid not in ("codex", "grok", "omp-sol")][:8],
            ))
            first_row = d_ov["budget"]["rows"][0]
            tests.append((
                "overview budget rows expose 5h hours left and boolean burst guard metadata",
                "window_5h_hours_left" in first_row and isinstance(first_row.get("burst_guarded"), bool)
                and isinstance(first_row.get("weekly_expired"), bool) and isinstance(first_row.get("window_5h_expired"), bool)
                and 1.9 < first_row["window_5h_hours_left"] <= 2.0 and first_row["burst_guarded"] is False,
            ))

            # Oversized first record crosses the tail boundary; keep only complete recent lines.
            with open(srv.budget_mod._ledger_path(), "w", encoding="utf-8") as ledger:
                ledger.write(json.dumps({"index": -1, "padding": "x" * (2 * 262144)}) + "\n")
                ledger.write("not-json\n[]\n\n")
                for index in range(40):
                    ledger.write(json.dumps({"index": index, "note": "dispatch ✓"}, ensure_ascii=False) + "\n")
            tests.append((
                "ledger tail-read skips partial and invalid lines and preserves newest-first limits",
                [entry["index"] for entry in _read_ledger(srv.budget_mod, limit=200)] == list(range(39, -1, -1))
                and [entry["index"] for entry in _read_ledger(srv.budget_mod)] == list(range(39, 9, -1))
                and [entry["index"] for entry in _read_ledger(srv.budget_mod, limit=5)] == list(range(39, 34, -1))
                and [entry["index"] for entry in _read_ledger(srv.budget_mod, limit=0)] == [39],
            ))

            # 3. CSRF Origin check blocks foreign origins on POST/DELETE
            c_csrf, _ = http_req(f"{base}/api/gate", method="POST", body={"action": "set_check", "interval": 45}, headers={"Origin": "https://evil.example"})
            tests.append(("cross-origin POST rejected with HTTP 403", c_csrf == 403))

            # 4. Gate controls (set_only + set_check + set_gate)
            c_g1, d_g1 = http_req(f"{base}/api/gate", method="POST", body={"action": "set_only", "agents": ["kimi"], "duration": "24h"}, headers={"Origin": base})
            c_g2, d_g2 = http_req(f"{base}/api/gate", method="POST", body={"action": "set_check", "interval": 45}, headers={"Origin": base})
            tests.append((
                "POST /api/gate updates focus pool and check_interval_sec atomically",
                c_g1 == 200 and d_g1["gate"]["active_focus"]["agents"] == ["kimi"]
                and c_g2 == 200 and d_g2["gate"]["config"]["check_interval_sec"] == 45,
            ))

            # 4b. Session-scoped focus locks: payload surfacing + dedicated clearing actions.
            unit_cfg = {
                "only_agents": None,
                "session_only": {
                    "conv-bbb": {"agents": ["muse"], "expires_at": fixed_now + 600},
                    "conv-aaa": {"agents": ["kimi", "pi"], "expires_at": None},
                    "conv-expired": {"agents": ["claude"], "expires_at": fixed_now - 5},
                    "conv-empty": {"agents": [], "expires_at": None},
                    "conv-bad": "not-a-dict",
                },
            }
            unit_payload = _gate_payload(srv.gate_mod, unit_cfg, now=fixed_now)
            tests.append((
                "_gate_payload lists active session locks sorted by conv_id and skips expired or malformed entries",
                unit_payload["session_locks"] == [
                    {"conv_id": "conv-aaa", "mode": "only", "agents": ["kimi", "pi"], "expires_at": None, "expires_in_sec": None},
                    {"conv_id": "conv-bbb", "mode": "only", "agents": ["muse"], "expires_at": fixed_now + 600, "expires_in_sec": 600.0},
                ],
            ))

            # Scheme A exclusion mode: _gate_payload exposes mode on active_focus and session_locks.
            excl_cfg = {
                "only_agents": {"agents": ["grok", "muse"], "expires_at": fixed_now + 1800, "mode": "exclude"},
                "session_only": {
                    "conv-excl": {"agents": ["agy"], "expires_at": fixed_now + 900, "mode": "exclude"},
                    "conv-only": {"agents": ["kimi"], "expires_at": None},
                },
            }
            excl_payload = _gate_payload(srv.gate_mod, excl_cfg, now=fixed_now)
            legacy_gate = Mock(spec=["active_focus_pool", "sane_expiry"])
            legacy_gate.sane_expiry.side_effect = _sane_expiry
            legacy_payload = _gate_payload(legacy_gate, excl_cfg, now=fixed_now)
            rule_gate = Mock(spec=["active_gate_rule", "sane_expiry"])
            rule_gate.sane_expiry.side_effect = _sane_expiry
            rule_gate.active_gate_rule.return_value = {
                "scope": "global", "mode": "exclude", "agents": ["grok", "muse"], "expires_at": fixed_now + 1800,
            }
            ruled_payload = _gate_payload(rule_gate, excl_cfg, now=fixed_now)
            rule_gate.active_gate_rule.assert_called_once_with(excl_cfg)
            excl_path = os.path.join(td, "english-gate-excl.json")
            _atomic_write_json(excl_path, excl_cfg)
            ro_excl = _read_only_gate_config(excl_path, fixed_now)
            expected_locks = [
                {"conv_id": "conv-excl", "mode": "exclude", "agents": ["agy"], "expires_at": fixed_now + 900, "expires_in_sec": 900.0},
                {"conv_id": "conv-only", "mode": "only", "agents": ["kimi"], "expires_at": None, "expires_in_sec": None},
            ]
            tests.append((
                "_gate_payload and _read_only_gate_config surface mode='exclude' on active_focus and session_locks",
                all(p["active_focus"] == {
                    "scope": "global", "mode": "exclude", "agents": ["grok", "muse"],
                    "expires_at": fixed_now + 1800, "expires_in_sec": 1800.0,
                } for p in (excl_payload, legacy_payload, ruled_payload))
                and excl_payload["session_locks"] == expected_locks
                and ruled_payload["session_locks"] == expected_locks
                and ro_excl["only_agents"] == excl_cfg["only_agents"]
                and ro_excl["session_only"] == excl_cfg["session_only"],
            ))

            def seed_session_locks():
                _atomic_write_json(cfg_path, {
                    "session_only": {
                        "conv-aaa": {"agents": ["kimi"], "expires_at": fixed_now + 3600},
                        "conv-bbb": {"agents": ["muse"], "expires_at": None},
                    },
                })

            seed_session_locks()
            c_s1, d_s1 = http_req(f"{base}/api/gate", method="POST", body={"action": "set_only", "agents": []}, headers={"Origin": base})
            seed_session_locks()
            c_s2, d_s2 = http_req(f"{base}/api/gate", method="POST", body={"action": "set_only", "agents": [], "clear_sessions": True}, headers={"Origin": base})
            c_s3, _ = http_req(f"{base}/api/gate", method="POST", body={"action": "set_only", "agents": [], "clear_sessions": "yes"}, headers={"Origin": base})
            tests.append((
                "POST /api/gate set_only keeps session locks by default, clears them with clear_sessions=true, rejects non-bool clear_sessions",
                c_s1 == 200 and sorted(d_s1["gate"]["config"]["session_only"]) == ["conv-aaa", "conv-bbb"]
                and len(d_s1["gate"]["session_locks"]) == 2
                and c_s2 == 200 and d_s2["gate"]["config"]["session_only"] == {} and d_s2["gate"]["session_locks"] == []
                and c_s3 == 400,
            ))

            # POST /api/gate set_only with mode='exclude', invalid modes, clear_sessions, and default 'only'.
            seed_session_locks()
            c_ex1, d_ex1 = http_req(f"{base}/api/gate", method="POST", body={
                "action": "set_only", "agents": ["muse", "agy"], "mode": "exclude", "duration": "24h",
            }, headers={"Origin": base})
            saved_ex = _load_json_safe(cfg_path, {}).get("only_agents")
            bad_mode_codes = [
                http_req(f"{base}/api/gate", method="POST", body={
                    "action": "set_only", "agents": ["kimi"], "mode": bad_mode,
                }, headers={"Origin": base})[0]
                for bad_mode in ("all", "", "EXCLUDE", 1, True, ["exclude"], {"mode": "exclude"})
            ]
            after_bad_mode = _load_json_safe(cfg_path, {}).get("only_agents")
            c_ex2, d_ex2 = http_req(f"{base}/api/gate", method="POST", body={
                "action": "set_only", "agents": ["claude"], "mode": "exclude", "clear_sessions": True,
            }, headers={"Origin": base})
            c_ex3, d_ex3 = http_req(f"{base}/api/gate", method="POST", body={
                "action": "set_only", "agents": ["kimi"], "duration": "12h",
            }, headers={"Origin": base})
            c_ex4, d_ex4 = http_req(f"{base}/api/gate", method="POST", body={
                "action": "set_only", "agents": [], "mode": "exclude",
            }, headers={"Origin": base})
            tests.append((
                "POST /api/gate set_only supports mode='exclude', rejects invalid modes with 400, clears locks, defaults to 'only'",
                c_ex1 == 200
                and d_ex1["gate"]["config"]["only_agents"] == {"agents": ["muse", "agy"], "expires_at": fixed_now + 86400, "mode": "exclude"}
                and saved_ex == d_ex1["gate"]["config"]["only_agents"]
                and d_ex1["gate"]["active_focus"]["mode"] == "exclude"
                and d_ex1["gate"]["active_focus"]["agents"] == ["muse", "agy"]
                and sorted(d_ex1["gate"]["config"]["session_only"]) == ["conv-aaa", "conv-bbb"]
                and all(code == 400 for code in bad_mode_codes)
                and after_bad_mode == saved_ex
                and c_ex2 == 200 and d_ex2["gate"]["config"]["only_agents"] == {"agents": ["claude"], "expires_at": None, "mode": "exclude"}
                and d_ex2["gate"]["config"]["session_only"] == {} and d_ex2["gate"]["session_locks"] == []
                and c_ex3 == 200 and d_ex3["gate"]["config"]["only_agents"] == {"agents": ["kimi"], "expires_at": fixed_now + 43200, "mode": "only"}
                and d_ex3["gate"]["active_focus"]["mode"] == "only"
                and c_ex4 == 200 and d_ex4["gate"]["config"]["only_agents"] is None and d_ex4["gate"]["active_focus"] is None,
            ))

            # build_overview, /api/candidates and /api/budget/pick forward active_gate_rule(...) to budget_mod.
            _atomic_write_json(cfg_path, excl_cfg)
            real_eval_all = srv.budget_mod.evaluate_all
            forwarded_rules: List[Any] = []

            def fake_active_gate_rule(cfg, conv_id=None):
                so = cfg.get("session_only") or {}
                if conv_id and conv_id in so:
                    entry = so[conv_id]
                    return {"scope": "session", "mode": entry.get("mode", "only"),
                            "agents": list(entry.get("agents") or []), "expires_at": entry.get("expires_at")}
                oa = cfg.get("only_agents")
                if isinstance(oa, dict) and oa.get("agents"):
                    return {"scope": "global", "mode": oa.get("mode", "only"),
                            "agents": list(oa["agents"]), "expires_at": oa.get("expires_at")}
                return None

            def spy_eval_all(snap, **kwargs):
                gp = kwargs.get("gate_pool")
                forwarded_rules.append(gp)
                legacy_gp = None
                if isinstance(gp, dict) and gp.get("agents"):
                    if gp.get("mode") != "exclude":
                        legacy_gp = (gp.get("scope") or "global", list(gp["agents"]), gp.get("expires_at"))
                elif isinstance(gp, tuple):
                    legacy_gp = gp
                return real_eval_all(snap, **{**kwargs, "gate_pool": legacy_gp})

            with patch.object(srv.gate_mod, "active_gate_rule", fake_active_gate_rule, create=True), \
                 patch.object(srv.budget_mod, "evaluate_all", side_effect=spy_eval_all), \
                 patch.object(srv.budget_mod, "candidate_view", wraps=srv.budget_mod.candidate_view) as cand_spy, \
                 patch.object(srv.budget_mod, "rank_agents", wraps=srv.budget_mod.rank_agents) as rank_spy:
                ov_ex = build_overview(srv.budget_mod, srv.reg_mod, srv.gate_mod, now=fixed_now)
                c_ce, d_ce = http_req(f"{base}/api/candidates?conv_id=conv-excl")
                c_pe, d_pe = http_req(f"{base}/api/budget/pick?agents=k3")
            tests.append((
                "build_overview, GET /api/candidates and GET /api/budget/pick pass active_gate_rule into budget evaluation",
                ov_ex["gate"]["active_focus"]["mode"] == "exclude"
                and c_ce == 200 and d_ce.get("ok") is True
                and c_pe == 200 and d_pe.get("ok") is True
                and forwarded_rules == [
                    {"scope": "global", "mode": "exclude", "agents": ["grok", "muse"], "expires_at": fixed_now + 1800},
                    {"scope": "session", "mode": "exclude", "agents": ["agy"], "expires_at": fixed_now + 900},
                    {"scope": "global", "mode": "exclude", "agents": ["grok", "muse"], "expires_at": fixed_now + 1800},
                ]
                and cand_spy.call_args.args[3] == forwarded_rules[1]
                and rank_spy.called,
            ))

            # Audit regressions: legacy gate-module fallback keeps mode; conv_id reaches routing and pick.
            legacy_mod = Mock(spec=["active_focus_pool", "sane_expiry"])
            legacy_mod.active_focus_pool.return_value = ("global", ["legacy-tuple"], None)
            legacy_cfg = {
                "only_agents": {"agents": ["grok", "muse"], "expires_at": None, "mode": "exclude"},
                "session_only": {
                    "conv-x": {"agents": ["agy", 7], "expires_at": fixed_now + 60, "mode": "exclude"},
                    "conv-bad": {"agents": [], "mode": "exclude"},
                    "conv-y": {"agents": ["kimi"]},
                },
            }
            legacy_session = _active_gate_rule(legacy_mod, legacy_cfg, conv_id="conv-x")
            legacy_default = _active_gate_rule(legacy_mod, legacy_cfg, conv_id="conv-y")
            legacy_global = _active_gate_rule(legacy_mod, legacy_cfg)
            legacy_fallback = _active_gate_rule(legacy_mod, {"only_agents": None, "session_only": {}}, conv_id="conv-x")
            tests.append((
                "_active_gate_rule legacy-module fallback preserves mode/scope from cfg before the 3-tuple active_focus_pool",
                legacy_session == {"scope": "session", "mode": "exclude", "agents": ["agy", "7"], "expires_at": fixed_now + 60}
                and legacy_default == {"scope": "session", "mode": "only", "agents": ["kimi"], "expires_at": None}
                and legacy_global == {"scope": "global", "mode": "exclude", "agents": ["grok", "muse"], "expires_at": None}
                and _active_gate_rule(legacy_mod, legacy_cfg, conv_id="conv-bad") == legacy_global
                and legacy_fallback == ("global", ["legacy-tuple"], None)
                and legacy_mod.active_focus_pool.call_count == 1,
            ))
            routing_spy_result = {"ok": True, "roles": {}}
            forwarded_rules.clear()
            with patch.object(srv.gate_mod, "active_gate_rule", fake_active_gate_rule, create=True), \
                 patch.object(srv.budget_mod, "evaluate_all", side_effect=spy_eval_all), \
                 patch.object(srv.routing_mod, "evaluate_routing", return_value=routing_spy_result) as routing_spy:
                c_rc, _ = http_req(f"{base}/api/routing?conv_id=%20conv-excl%20&simulate_no_burn=1")
                c_rn, _ = http_req(f"{base}/api/routing")
                c_rl, _ = http_req(f"{base}/api/routing?conv_id=" + "z" * 300)
                c_pc, d_pc = http_req(f"{base}/api/budget/pick?agents=k3&conv_id=conv-excl")
                c_pn, d_pn = http_req(f"{base}/api/budget/pick?agents=k3")
            tests.append((
                "GET /api/routing forwards a trimmed optional conv_id (None when absent, capped at 200 chars)",
                c_rc == c_rn == c_rl == 200
                and [call.kwargs.get("conv_id") for call in routing_spy.call_args_list] == ["conv-excl", None, "z" * 200]
                and routing_spy.call_args_list[0].kwargs.get("simulate_no_burn") is True,
            ))
            tests.append((
                "GET /api/budget/pick forwards optional conv_id into the active gate rule",
                c_pc == c_pn == 200 and d_pc.get("ok") is True and d_pn.get("ok") is True
                and forwarded_rules == [
                    {"scope": "session", "mode": "exclude", "agents": ["agy"], "expires_at": fixed_now + 900},
                    {"scope": "global", "mode": "exclude", "agents": ["grok", "muse"], "expires_at": fixed_now + 1800},
                ],
            ))

            seed_session_locks()
            c_c1, d_c1 = http_req(f"{base}/api/gate", method="POST", body={"action": "clear_session_only", "conv_id": "conv-aaa"}, headers={"Origin": base})
            c_c2, d_c2 = http_req(f"{base}/api/gate", method="POST", body={"action": "clear_session_only", "all": True}, headers={"Origin": base})
            bad_codes = [
                http_req(f"{base}/api/gate", method="POST", body=payload, headers={"Origin": base})[0]
                for payload in (
                    {"action": "clear_session_only"},
                    {"action": "clear_session_only", "all": "yes"},
                    {"action": "clear_session_only", "conv_id": 123},
                    {"action": "clear_session_only", "all": True, "conv_id": "conv-bbb"},
                    {"action": "clear_session_only", "conv_id": "   "},
                )
            ]
            seed_session_locks()
            c_c3, _ = http_req(f"{base}/api/gate", method="POST", body={"action": "clear_session_only", "all": True}, headers={"Origin": "https://evil.example"})
            saved_so = _load_json_safe(cfg_path, {}).get("session_only")
            tests.append((
                "POST /api/gate clear_session_only clears one conv or all, rejects invalid payloads with 400 and foreign Origin with 403",
                c_c1 == 200 and sorted(d_c1["gate"]["config"]["session_only"]) == ["conv-bbb"]
                and [lock["conv_id"] for lock in d_c1["gate"]["session_locks"]] == ["conv-bbb"]
                and c_c2 == 200 and d_c2["gate"]["config"]["session_only"] == {} and d_c2["gate"]["session_locks"] == []
                and all(code == 400 for code in bad_codes)
                and c_c3 == 403 and isinstance(saved_so, dict) and sorted(saved_so) == ["conv-aaa", "conv-bbb"],
            ))

            # Whitespace-padded conv_id: exact stored key wins; otherwise the trimmed key is popped.
            _atomic_write_json(cfg_path, {"session_only": {
                " conv-pad ": {"agents": ["muse"], "expires_at": None},
                "conv-keep": {"agents": ["kimi"], "expires_at": None},
            }})
            c_w1, d_w1 = http_req(f"{base}/api/gate", method="POST", body={"action": "clear_session_only", "conv_id": " conv-pad "}, headers={"Origin": base})
            _atomic_write_json(cfg_path, {"session_only": {
                "conv-aaa": {"agents": ["muse"], "expires_at": None},
            }})
            c_w2, d_w2 = http_req(f"{base}/api/gate", method="POST", body={"action": "clear_session_only", "conv_id": " conv-aaa "}, headers={"Origin": base})
            tests.append((
                "POST /api/gate clear_session_only pops the exact padded key first and falls back to the trimmed key",
                c_w1 == 200 and sorted(d_w1["gate"]["config"]["session_only"]) == ["conv-keep"]
                and c_w2 == 200 and d_w2["gate"]["config"]["session_only"] == {},
            ))

            # 4c. Malformed expiry values (bool/NaN/+inf/-inf/oversized int) never surface as active locks.
            tests.append((
                "_sane_expiry accepts None/finite numbers and rejects bool/NaN/inf/overflow/non-numeric",
                _sane_expiry(None) is None and _sane_expiry(60) == 60.0 and _sane_expiry(2.5) == 2.5
                and all(_sane_expiry(bad) is None for bad in (True, False, float("nan"), float("inf"), float("-inf"), 10 ** 400, "soon")),
            ))
            bad_cfg = {
                "only_agents": {"agents": ["kimi"], "expires_at": float("nan")},
                "session_only": {
                    "conv-bool": {"agents": ["muse"], "expires_at": True},
                    "conv-nan": {"agents": ["pi"], "expires_at": float("nan")},
                    "conv-inf": {"agents": ["claude"], "expires_at": float("inf")},
                    "conv-ninf": {"agents": ["muse"], "expires_at": float("-inf")},
                    "conv-big": {"agents": ["agy"], "expires_at": 10 ** 400},
                    "conv-live": {"agents": ["kimi"], "expires_at": fixed_now + 3600},
                    "conv-open": {"agents": ["muse"], "expires_at": None},
                },
            }
            bad_payload = _gate_payload(srv.gate_mod, bad_cfg, now=fixed_now)
            tests.append((
                "_gate_payload hides locks with malformed expires_at and never crashes on NaN/inf/bool/10**400",
                bad_payload["active_focus"] is None
                and [(lock["conv_id"], lock["expires_at"], lock["expires_in_sec"]) for lock in bad_payload["session_locks"]]
                == [("conv-live", fixed_now + 3600, 3600.0), ("conv-open", None, None)],
            ))
            malformed_path = os.path.join(td, "english-gate-malformed.json")
            _atomic_write_json(malformed_path, bad_cfg)
            ro_cfg = _read_only_gate_config(malformed_path, fixed_now)
            tests.append((
                "_read_only_gate_config drops malformed-expiry locks in memory",
                ro_cfg["only_agents"] is None and sorted(ro_cfg["session_only"]) == ["conv-live", "conv-open"],
            ))

            # Restore the kimi global focus that the downstream pick tests rely on.
            c_s4, d_s4 = http_req(f"{base}/api/gate", method="POST", body={"action": "set_only", "agents": ["kimi"], "duration": "24h", "clear_sessions": True}, headers={"Origin": base})
            tests.append((
                "POST /api/gate set_only restores global focus while leaving cleared session locks empty",
                c_s4 == 200 and d_s4["gate"]["active_focus"]["agents"] == ["kimi"]
                and d_s4["gate"]["config"]["session_only"] == {} and d_s4["gate"]["session_locks"] == [],
            ))

            # 5. Agent onboarding rejects CJK, accepts clean English, and supports DELETE
            c_bad, d_bad = http_req(f"{base}/api/agents", method="POST", body={
                "id": "ds-bad", "route": "pi", "pool": "deepseek", "model": "deepseek/r2",
                "thinking_levels": ["low", "high"], "default_thinking": "high", "fast_thinking": "low",
                "description": "中文描述应该被拦截",
            }, headers={"Origin": base})
            for method in ('POST', 'PUT'):
                for invalid in ({'burn_weight': 'NaN'}, {'burn_weight': 'Infinity'}, {'burn_weight': 0},
                                {'burn_weight': -1}, {'in_roster': 'false'}, {'in_roster': 1}):
                    bad_agent_code, _ = http_req(base + '/api/agents', method=method,
                                                 body=dict(invalid, id='invalid-regression'))
                    tests.append((method + ' rejects invalid agent numeric/boolean fields: ' + str(invalid),
                                  bad_agent_code == 400))
            c_add, d_add = http_req(f"{base}/api/agents", method="POST", body={
                "id": "ds-test", "route": "pi", "pool": "deepseek", "model": "deepseek/r2",
                "thinking_levels": ["low", "high"], "default_thinking": "high", "fast_thinking": "low",
                "aliases": ["ds"], "in_roster": False,
                "description": "Test DeepSeek worker for long-context analysis.",
            }, headers={"Origin": base})
            c_added_ov, added_ov = http_req(f"{base}/api/overview")
            tests.append((
                "available gate pools include newly registered non-roster pools",
                c_added_ov == 200 and "deepseek" in added_ov["gate"]["available_pools"]
                and "ds-test" not in added_ov["agents"]["default_pick_agents"],
            ))
            c_del, d_del = http_req(f"{base}/api/agents/ds-test", method="DELETE", headers={"Origin": base})
            tests.append((
                "POST/DELETE /api/agents enforces English gate and round-trips cleanly",
                c_bad == 400 and not d_bad.get("ok") and c_add == 200 and d_add.get("ok") is True and c_del == 200 and d_del.get("deleted") == "ds-test",
            ))
            tests.append((
                "agent POST/DELETE sync only temporary rules, never the live plugin roster",
                rules_sync.call_count == 2 and d_add["synced"] and d_del["synced"]
                and rules_fingerprint() == rules_before,
            ))
            # An unrelated edit of a disabled agent must keep enabled=False; explicit enabled still wins.
            off_agent = {
                "id": "ds-off", "route": "pi", "pool": "deepseek", "model": "deepseek/r2",
                "thinking_levels": ["low", "high"], "default_thinking": "high", "fast_thinking": "low",
                "in_roster": False, "description": "Disabled worker for enabled-flag preservation.",
            }
            c_off_add, _ = http_req(f"{base}/api/agents", method="POST", body=dict(off_agent, enabled=False),
                                    headers={"Origin": base})
            c_off_edit, _ = http_req(f"{base}/api/agents", method="POST",
                                     body=dict(off_agent, description="Edited description only, still disabled."),
                                     headers={"Origin": base})
            off_after_edit = srv.reg_mod.load_registry(reg_path)["agents"].get("ds-off", {})
            c_off_on, _ = http_req(f"{base}/api/agents", method="POST", body=dict(off_agent, enabled=True),
                                   headers={"Origin": base})
            off_after_enable = srv.reg_mod.load_registry(reg_path)["agents"].get("ds-off", {})
            http_req(f"{base}/api/agents/ds-off", method="DELETE", headers={"Origin": base})
            tests.append((
                "editing a disabled agent description preserves enabled=False unless enabled is explicit",
                c_off_add == c_off_edit == c_off_on == 200
                and off_after_edit.get("enabled") is False
                and "Edited description" in off_after_edit.get("description", "")
                and off_after_enable.get("enabled") is True,
            ))

            # Wave-1 baseline CRUD is local-only and validated before registry writes.
            profile_agent = dict(id='baseline-wave1', route='pi', pool='deepseek', model='deepseek/r2',
                                 thinking_levels=['low', 'high'], default_thinking='high', fast_thinking='low',
                                 description='Synthetic baseline integration worker.', in_roster=False)
            profile_spec = dict(baseline_mode='preset', preset_tier=3, specialty_authorities=['backend-systems'])
            c_profile, added_profile = http_req(base + '/api/agents', method='POST',
                                               body=dict(profile_agent, profile=profile_spec), headers={'Origin': base})
            c_profile_ov, profile_ov = http_req(base + '/api/overview')
            profile_baseline = profile_ov['agents']['baselines'].get('baseline-wave1', {})
            tests.append(('Wave-1 POST agent profile persists a user tier-3 Prior S0 baseline', c_profile == c_profile_ov == 200
                          and added_profile['baseline'] == profile_baseline and profile_baseline['source'] == 'user'
                          and profile_baseline['prior_s0_by_role']['project-coding'] == 83.0
                          and profile_baseline['specialty_authorities'] == ['backend-systems']))
            tests.append(('Wave-1 overview exposes tier priors and builtin role/specialty catalogs',
                          profile_ov['agents']['tier_priors'] == {str(k): v for k, v in srv.routing_mod.TIER_PRIORS.items()}
                          and profile_ov['agents']['builtin_roles'] == list(srv.routing_mod.ROLES)
                          and 'backend-systems' in profile_ov['agents']['builtin_specialties']))
            before_profile_registry = open(reg_path, 'rb').read()
            before_profile_policy = open(routing_path, 'rb').read()
            for invalid in ([], 'preset', {'baseline_mode': 'invalid'}, {'baseline_mode': 'preset'},
                            {'baseline_mode': 'preset', 'preset_tier': 5}, {'preset_tier': True},
                            {'roles': {'missing-role': 3}}, {'specialty_authorities': ['missing-specialty']},
                            {'unknown_key': True}):
                c_invalid_profile, _ = http_req(base + '/api/agents', method='POST',
                    body=dict(profile_agent, model='changed-model', profile=invalid), headers={'Origin': base})
                tests.append(('Wave-1 invalid profile is rejected without half-writing agents or policy: ' + str(invalid),
                              c_invalid_profile == 400 and open(reg_path, 'rb').read() == before_profile_registry
                              and open(routing_path, 'rb').read() == before_profile_policy))
            c_invalid_put, _ = http_req(base + '/api/agents/baseline-wave1', method='PUT',
                                       body=dict(profile_agent, profile={'preset_tier': 0}), headers={'Origin': base})
            tests.append(('Wave-1 invalid PUT profile is rejected before registry mutation', c_invalid_put == 400
                          and open(reg_path, 'rb').read() == before_profile_registry))
            for method, endpoint, headers in (
                    ('PUT', '/api/agents/baseline-wave1', {'Origin': 'http://evil.example'}),
                    ('POST', '/api/agents', {'Origin': base, 'X-Forwarded-For': '192.0.2.9'}),
                    ('PUT', '/api/agents/baseline-wave1', {'Origin': base, 'X-Forwarded-For': '192.0.2.9'})):
                c_blocked_profile, _ = http_req(base + endpoint, method=method,
                                                body=dict(profile_agent, profile=profile_spec), headers=headers)
                tests.append(('Wave-1 agent profile preserves CSRF/proxy protections: ' + method + str(headers),
                              c_blocked_profile == 403 and open(reg_path, 'rb').read() == before_profile_registry))
            # Preview replacement must match persistence, including clearing stale roles/authorities.
            preview_before = open(routing_path, 'rb').read()
            with patch.object(srv.routing_mod, 'evaluate_routing', return_value={}) as preview_spy:
                c_profile_preview, _ = http_req(base + '/api/routing/preview', method='POST', body={
                    'policy': {'agent_profiles': {'baseline-wave1': {'baseline_mode': 'custom', 'roles': {'review': 2}}}}},
                    headers={'Origin': base})
                preview_spec = preview_spy.call_args.kwargs['policy']['agent_profiles']['baseline-wave1']
                c_delete_preview, _ = http_req(base + '/api/routing/preview', method='POST',
                    body={'policy': {'agent_profiles': {'baseline-wave1': None}}}, headers={'Origin': base})
                preview_deleted = 'baseline-wave1' not in preview_spy.call_args.kwargs['policy']['agent_profiles']
            tests.append(('Round-2 routing preview replaces an agent profile instead of deep-merging it',
                          c_profile_preview == 200 and preview_spec == dict(baseline_mode='custom', preset_tier=None, roles={'review': 2})
                          and open(routing_path, 'rb').read() == preview_before))
            tests.append(('Round-2 routing preview null removes a profile without persisting',
                          c_delete_preview == 200 and preview_deleted and open(routing_path, 'rb').read() == preview_before))
            with patch.object(srv.routing_mod, '_merge_agent_profiles', None):
                fallback_preview = _merge_policy_patch(srv.routing_mod,
                    {'agent_profiles': {'a': {'roles': {'scout': 4}}, 'b': {'preset_tier': 3}}},
                    {'agent_profiles': {'a': {'roles': {'review': 2}}, 'b': None}})
            tests.append(('Round-2 preview fallback preserves per-agent replacement and deletion semantics',
                          fallback_preview['agent_profiles'] == {'a': {'roles': {'review': 2}}}))
            real_validate = srv.routing_mod._validate_patch
            def reject_prospective(patch_data, *args, **kwargs):
                if 'role_overrides' in patch_data and args:
                    raise ValueError('Synthetic prospective-policy conflict')
                return real_validate(patch_data, *args, **kwargs)
            rollback_registry = open(reg_path, 'rb').read()
            rollback_mode = stat.S_IMODE(os.stat(reg_path).st_mode)
            rollback_policy = open(routing_path, 'rb').read()
            with patch.object(srv.routing_mod, '_validate_patch', side_effect=reject_prospective), \
                 patch.object(srv.reg_mod, 'save_registry', wraps=srv.reg_mod.save_registry) as prospective_write:
                c_prospective, _ = http_req(base + '/api/agents', method='POST',
                    body=dict(profile_agent, profile=profile_spec), headers={'Origin': base})
            tests.append(('Round-2 full prospective policy is validated before any registry write',
                          c_prospective == 400 and not prospective_write.called and open(reg_path, 'rb').read() == rollback_registry))
            for error, status in ((ValueError('Synthetic policy rejection'), 400), (OSError('Synthetic save failure'), 500)):
                with patch.object(srv.routing_mod, 'save_policy', side_effect=error):
                    c_rollback, _ = http_req(base + '/api/agents/baseline-wave1', method='PUT',
                        body=dict(profile_agent, model='deepseek/changed-model', profile=profile_spec), headers={'Origin': base})
                tests.append(('Round-2 failed profile persistence rolls back exact registry bytes and mode: ' + type(error).__name__,
                              c_rollback == status and open(reg_path, 'rb').read() == rollback_registry
                              and stat.S_IMODE(os.stat(reg_path).st_mode) == rollback_mode
                              and open(routing_path, 'rb').read() == rollback_policy))
            absent_registry = os.path.join(td, 'new-registry-rollback.json')
            real_config_path = srv.reg_mod._config_path
            def absent_config_path(filename, env, *, fallback=False):
                if filename == 'agents.json':
                    return reg_path if fallback else absent_registry
                return real_config_path(filename, env, fallback=fallback)
            with patch.object(srv.reg_mod, '_config_path', side_effect=absent_config_path), \
                 patch.object(srv.reg_mod, 'save_registry', wraps=srv.reg_mod.save_registry) as initial_write, \
                 patch.object(srv.routing_mod, 'save_policy', side_effect=OSError('Synthetic initial save failure')):
                c_absent_rollback, _ = http_req(base + '/api/agents', method='POST',
                    body=dict(profile_agent, profile=profile_spec), headers={'Origin': base})
            tests.append(('Round-2 first-time registry rollback restores file absence',
                          c_absent_rollback == 500 and initial_write.called and not os.path.exists(absent_registry)))

            c_profile_put, profile_put = http_req(base + '/api/agents/baseline-wave1', method='PUT',
                body=dict(profile_agent, profile=dict(profile_spec, preset_tier=4)), headers={'Origin': base})
            tests.append(('Wave-1 PUT agent profile replaces the baseline', c_profile_put == 200
                          and profile_put['baseline']['prior_s0_by_role']['project-coding'] == 88.0))
            c_no_profile, _ = http_req(base + '/api/agents', method='POST', body=profile_agent, headers={'Origin': base})
            tests.append(('Wave-1 omitted profile leaves the existing override unchanged', c_no_profile == 200
                          and srv.routing_mod.load_policy(srv.reg_mod)['agent_profiles']['baseline-wave1']['preset_tier'] == 4))
            c_reset_profile, reset_profile = http_req(base + '/api/agents/baseline-wave1', method='PUT',
                body=dict(profile_agent, profile=None), headers={'Origin': base})
            tests.append(('Wave-1 explicit null profile resets to the automatic baseline', c_reset_profile == 200
                          and not reset_profile['baseline']['has_user_override']
                          and 'baseline-wave1' not in srv.routing_mod.load_policy(srv.reg_mod)['agent_profiles']))
            http_req(base + '/api/agents', method='POST', body=dict(profile_agent, profile=profile_spec), headers={'Origin': base})
            c_delete_profile, _ = http_req(base + '/api/agents/baseline-wave1', method='DELETE', headers={'Origin': base})
            tests.append(('Wave-1 DELETE agent prunes its user baseline override', c_delete_profile == 200
                          and 'baseline-wave1' not in srv.routing_mod.load_policy(srv.reg_mod)['agent_profiles']
                          and 'baseline-wave1' not in srv.reg_mod.load_registry(reg_path)['agents']))

            # Astra P2 #1: DELETE rolls back agents.json bytes and mode when save_policy fails.
            del_rb_agent = dict(profile_agent, id='del-rb-check')
            c_del_rb_seed, _ = http_req(base + '/api/agents', method='POST', body=dict(del_rb_agent, profile=profile_spec), headers={'Origin': base})
            del_rb_reg_before = open(reg_path, 'rb').read()
            del_rb_mode_before = stat.S_IMODE(os.stat(reg_path).st_mode)
            del_rb_pol_before = open(routing_path, 'rb').read()
            with patch.object(srv.routing_mod, 'save_policy', side_effect=OSError('Synthetic DELETE policy failure')):
                c_del_rb_fail, del_rb_reply = http_req(base + '/api/agents/del-rb-check', method='DELETE', headers={'Origin': base})
            del_rb_rolled_back = (
                open(reg_path, 'rb').read() == del_rb_reg_before
                and stat.S_IMODE(os.stat(reg_path).st_mode) == del_rb_mode_before
                and open(routing_path, 'rb').read() == del_rb_pol_before
                and 'del-rb-check' in srv.reg_mod.load_registry(reg_path)['agents'])
            c_del_rb_cleanup, _ = http_req(base + '/api/agents/del-rb-check', method='DELETE', headers={'Origin': base})
            tests.append(('Astra P2 #1: failed save_policy during DELETE restores exact agents.json bytes and mode',
                          c_del_rb_seed == 200 and c_del_rb_fail == 500 and del_rb_reply.get('ok') is False
                          and del_rb_rolled_back and c_del_rb_cleanup == 200))

            # Astra P2 #2: pre-existing stale pin/time-window refs do not block unrelated CRUD.
            stale_pol_saved = open(routing_path, 'rb').read()
            stale_pol_mode = stat.S_IMODE(os.stat(routing_path).st_mode)
            stale_pol_doc = json.loads(stale_pol_saved.decode('utf-8'))
            stale_pol_doc.setdefault('role_overrides', {}).setdefault('scout', {})['pin'] = 'deleted-ghost-agent:high'
            stale_pol_doc['time_windows'] = [dict(id='stale-ghost-window', target_type='agent',
                                                 target='deleted-ghost-agent', mode='block',
                                                 days=['mon'], start='09:00', end='10:00', tz='local', enabled=True)]
            _atomic_write_json(routing_path, stale_pol_doc)
            stale_new_body = dict(id='stale-crud-new', route='pi', pool='deepseek', model='deepseek/stale-new',
                                  thinking_levels=['low', 'high'], default_thinking='high', fast_thinking='low',
                                  description='Synthetic stale policy CRUD check.', in_roster=True,
                                  profile=dict(baseline_mode='preset', preset_tier=2))
            c_stale_post, _ = http_req(base + '/api/agents', method='POST', body=stale_new_body, headers={'Origin': base})
            c_stale_put, _ = http_req(base + '/api/agents/stale-crud-new', method='PUT',
                                     body=dict(stale_new_body, profile=dict(baseline_mode='preset', preset_tier=3)),
                                     headers={'Origin': base})
            c_stale_bad, _ = http_req(base + '/api/agents', method='POST',
                                     body=dict(stale_new_body, id='stale-crud-bad', profile={'preset_tier': 0}),
                                     headers={'Origin': base})
            c_stale_del, _ = http_req(base + '/api/agents/stale-crud-new', method='DELETE', headers={'Origin': base})
            _atomic_write_bytes(routing_path, stale_pol_saved, stale_pol_mode)
            tests.append(('Astra P2 #2: pre-existing stale pin and time-window refs do not block unrelated agent CRUD',
                          c_stale_post == 200 and c_stale_put == 200 and c_stale_del == 200
                          and c_stale_bad == 400 and 'stale-crud-bad' not in srv.reg_mod.load_registry(reg_path)['agents']
                          and 'stale-crud-new' not in srv.reg_mod.load_registry(reg_path)['agents']
                          and open(routing_path, 'rb').read() == stale_pol_saved))

            # Removing a thinking level pinned by routing policy is a NEW error, not pre-existing churn.
            pin_guard_body = dict(id='pin-level-guard', route='pi', pool='deepseek', model='deepseek/pin-guard',
                                  thinking_levels=['low', 'high'], default_thinking='high', fast_thinking='low',
                                  description='Synthetic pinned thinking level guard.', in_roster=True)
            c_pin_add, _ = http_req(base + '/api/agents', method='POST', body=pin_guard_body, headers={'Origin': base})
            pin_guard_pol_before = open(routing_path, 'rb').read()
            pin_guard_pol_mode = stat.S_IMODE(os.stat(routing_path).st_mode)
            pin_guard_doc = json.loads(pin_guard_pol_before.decode('utf-8'))
            pin_guard_doc.setdefault('role_overrides', {}).setdefault('project-coding', {})['pin'] = 'pin-level-guard:high'
            _atomic_write_json(routing_path, pin_guard_doc)
            c_pin_keep, _ = http_req(base + '/api/agents/pin-level-guard', method='PUT',
                                    body=pin_guard_body, headers={'Origin': base})
            pin_guard_reg_before = open(reg_path, 'rb').read()
            c_pin_remove, pin_remove_reply = http_req(
                base + '/api/agents/pin-level-guard', method='PUT',
                body=dict(pin_guard_body, thinking_levels=['low'], default_thinking='low'),
                headers={'Origin': base})
            pin_guard_reg_after = open(reg_path, 'rb').read()
            c_pin_del, _ = http_req(base + '/api/agents/pin-level-guard', method='DELETE', headers={'Origin': base})
            _atomic_write_bytes(routing_path, pin_guard_pol_before, pin_guard_pol_mode)
            tests.append(('Astra regression: PUT removing a pinned thinking level returns 400 and leaves agents.json byte-identical',
                          c_pin_add == 200 and c_pin_keep == 200 and c_pin_remove == 400 and c_pin_del == 200
                          and pin_remove_reply.get('ok') is False
                          and pin_guard_reg_after == pin_guard_reg_before
                          and 'pin-level-guard' not in srv.reg_mod.load_registry(reg_path)['agents']
                          and open(routing_path, 'rb').read() == pin_guard_pol_before))

            # E2E register-to-route: a newly registered model must reach agents.json,
            # resolve as an executable registry agent, and be neither starved by
            # routing (including specialty requests) nor leaked into review/advisor.
            from types import SimpleNamespace
            e2e_dir = os.path.join(td, 'e2e-register-to-route')
            os.makedirs(e2e_dir, exist_ok=True)
            e2e_reg_path = os.path.join(e2e_dir, 'agents.json')
            e2e_policy_path = os.path.join(e2e_dir, 'routing.json')
            e2e_roles = ('scout', 'fast-task', 'project-coding', 'review', 'advisor')
            e2e_matrix = (('scout', None), ('fast-task', None), ('project-coding', None),
                          ('project-coding', 'backend-systems'), ('project-coding', 'frontend-ux'),
                          ('review', None), ('review', 'backend-systems'), ('advisor', None))
            e2e_coding_matrix = e2e_matrix[:5]
            e2e_upper_matrix = e2e_matrix[5:]
            e2e_specs = {
                'e2e-auto': dict(baseline_mode='auto'),
                'e2e-t1': dict(baseline_mode='preset', preset_tier=1),
                'e2e-t2': dict(baseline_mode='preset', preset_tier=2),
                'e2e-t3': dict(baseline_mode='preset', preset_tier=3),
                'e2e-t4': dict(baseline_mode='preset', preset_tier=4),
                'e2e-custom-code': dict(baseline_mode='custom', roles={'project-coding': 2}),
            }
            e2e_expected_roles = {
                'e2e-auto': {'scout': 2, 'fast-task': 2, 'project-coding': 2},
                'e2e-t1': {'scout': 1, 'fast-task': 1, 'project-coding': 1},
                'e2e-t2': {'scout': 2, 'fast-task': 2, 'project-coding': 2},
                'e2e-t3': {role: 3 for role in e2e_roles},
                'e2e-t4': {role: 4 for role in e2e_roles},
                'e2e-custom-code': {'project-coding': 2},
                'e2e-custom-empty': {},
            }

            def e2e_agent(aid):
                return dict(id=aid, route='pi', pool=aid + '-pool', model='e2elab/' + aid + '-model',
                            thinking_levels=['low', 'high'], default_thinking='high', fast_thinking='low',
                            description='Synthetic end-to-end register-to-route worker.', in_roster=True)

            def e2e_isolate(aids, donors=()):
                """Copy only these agents and their persisted profiles out of the live server files.

                donors stay in the registry for curated donor-model inheritance but are
                hard-denied from routing so the tested agent competes alone.
                """
                live_registry = srv.reg_mod.load_registry(reg_path)
                live_policy = _load_json_safe(routing_path, {}) or {}
                ids = list(dict.fromkeys(list(aids) + [d for d in donors if d]))
                agents = {aid: live_registry['agents'][aid] for aid in ids}
                _atomic_write_json(e2e_reg_path, dict(version=live_registry.get('version', 1),
                                                      routes=live_registry['routes'], agents=agents,
                                                      aliases={}, roster_order=list(aids)))
                _atomic_write_json(e2e_policy_path, {
                    'agent_profiles': {
                        aid: spec for aid, spec in (live_policy.get('agent_profiles') or {}).items() if aid in aids},
                    'deny_agents': list(donors)})
                pools = sorted({agent['pool'] for agent in agents.values()})
                snap = dict(collected_at=fixed_now, pools={p: dict(pool=p, state='NORMAL') for p in pools})
                return SimpleNamespace(
                    get_snapshot=lambda **_kw: json.loads(json.dumps(snap)),
                    evaluate_budget=lambda s, **_kw: dict(pools=s['pools'], gate_pool=None, stale=False),
                    load_runs=lambda **_kw: [], load_outcomes=lambda: {},
                    load_prices=lambda: {'pool_billing': {p: 'subscription' for p in pools}})

            @contextmanager
            def e2e_env():
                # Only file isolation and a collector guard; adapter capabilities are the real bundled facts.
                with patch.dict(os.environ, {'AGY_AGENTS_REGISTRY': e2e_reg_path, 'AGY_ROUTING_CONFIG': e2e_policy_path}), \
                     patch.object(srv.budget_mod, 'get_snapshot', side_effect=AssertionError('e2e routing must not collect quota')):
                    yield

            def e2e_plans(aids, matrix=e2e_matrix, donors=()):
                budget_view = e2e_isolate(aids, donors=donors)
                with e2e_env():
                    return {(role, sp): srv.routing_mod.plan_for_role(budget_view, srv.reg_mod, role, specialty=sp, now=fixed_now)
                            for role, sp in matrix}

            def e2e_routing(aids, roles, donors=()):
                budget_view = e2e_isolate(aids, donors=donors)
                with e2e_env():
                    return srv.routing_mod.evaluate_routing(budget_view, srv.reg_mod, now=fixed_now, only_roles=list(roles))

            def e2e_selects(plan, aid):
                return (plan['status'] == 'ready' and plan['agent_id'] == aid
                        and str(plan['executor']).startswith(aid + ':') and aid in (plan['suggested_cmd'] or ''))

            def e2e_ineligible(plan):
                return plan['status'] != 'ready' and plan['agent_id'] is None and 'no_eligible_executor' in plan['reasons']

            def e2e_fingerprint():
                return open(reg_path, 'rb').read(), open(routing_path, 'rb').read()

            # 1. Register every baseline preset through the real local HTTP API.
            e2e_registered = {}
            for aid, spec in e2e_specs.items():
                code, reply = http_req(base + '/api/agents', method='POST', body=dict(e2e_agent(aid), profile=spec),
                                       headers={'Origin': base})
                e2e_registered[aid] = (code, reply)
            e2e_live_registry = srv.reg_mod.load_registry(reg_path)
            e2e_live_profiles = (_load_json_safe(routing_path, {}) or {}).get('agent_profiles') or {}
            for aid, spec in e2e_specs.items():
                code, reply = e2e_registered[aid]
                baseline = reply.get('baseline') or {}
                tier = spec.get('preset_tier') or 2
                tests.append(('E2E register-to-route: POST /api/agents persists ' + aid + ' to agents.json and routing policy',
                              code == 200 and reply.get('ok') is True and reply.get('agent_id') == aid
                              and e2e_live_registry['agents'].get(aid, {}).get('model') == 'e2elab/' + aid + '-model'
                              and aid in e2e_live_registry.get('roster_order', [])
                              and e2e_live_profiles.get(aid) == srv.routing_mod.normalize_agent_profile(spec)))
                tests.append(('E2E register-to-route: ' + aid + ' baseline resolves to the requested preset with honest Prior S0',
                              baseline.get('roles') == e2e_expected_roles[aid]
                              and baseline.get('source') == ('user_auto' if spec['baseline_mode'] == 'auto' else 'user')
                              and baseline.get('has_user_override') is True
                              and all(math.isclose(baseline['prior_s0_by_role'][role], srv.routing_mod.TIER_PRIORS[t] * 100)
                                      for role, t in e2e_expected_roles[aid].items())
                              and (aid == 'e2e-custom-code' or math.isclose(
                                  baseline['prior_s0_by_role']['scout'], {1: 68.0, 2: 76.0, 3: 83.0, 4: 88.0}[tier]))))

            # Custom with explicit empty roles: the API refuses to create it outright ...
            e2e_before_empty = e2e_fingerprint()
            c_empty_direct, empty_direct = http_req(base + '/api/agents', method='POST',
                body=dict(e2e_agent('e2e-custom-empty'), profile=dict(baseline_mode='custom', roles={})), headers={'Origin': base})
            tests.append(('E2E register-to-route: custom roles {} is rejected by POST without half-writing agents/policy',
                          c_empty_direct == 400 and empty_direct.get('ok') is False
                          and e2e_fingerprint() == e2e_before_empty))
            # ... but taxonomy churn (deleting its only custom role) can legitimately persist roles {}.
            e2e_scratch_role = dict(id='e2e-scratch-role', label='E2E Scratch Role', description='Synthetic E2E role',
                                    mode='read-only', min_tier=1, deadline_s=60, inherit_from='scout')
            c_scratch_role, _ = http_req(base + '/api/routing/roles', 'POST', e2e_scratch_role, {'Origin': base})
            c_empty_add, empty_add = http_req(base + '/api/agents', method='POST',
                body=dict(e2e_agent('e2e-custom-empty'), profile=dict(baseline_mode='custom', roles={'e2e-scratch-role': 2})),
                headers={'Origin': base})
            c_scratch_delete, _ = http_req(base + '/api/routing/roles/e2e-scratch-role', 'DELETE', headers={'Origin': base})
            e2e_empty_profile = ((_load_json_safe(routing_path, {}) or {}).get('agent_profiles') or {}).get('e2e-custom-empty')
            e2e_empty_baseline = srv.routing_mod.agent_baseline_preview('e2e-custom-empty', reg_mod=srv.reg_mod)
            tests.append(('E2E register-to-route: e2e-custom-empty persists explicit roles {} after its only custom role is deleted',
                          c_scratch_role == c_empty_add == c_scratch_delete == 200
                          and 'e2e-custom-empty' in srv.reg_mod.load_registry(reg_path)['agents']
                          and isinstance(e2e_empty_profile, dict) and e2e_empty_profile.get('baseline_mode') == 'custom'
                          and e2e_empty_profile.get('roles') == {}
                          and e2e_empty_baseline['roles'] == {} and e2e_empty_baseline['prior_s0_by_role'] == {}
                          and e2e_empty_baseline['source'] == 'user'))
            e2e_all = list(e2e_specs) + ['e2e-custom-empty']

            # 2. Registry / CLI executability: each new agent resolves into a runnable invocation.
            e2e_live_registry = srv.reg_mod.load_registry(reg_path)
            for aid in e2e_all:
                try:
                    found_aid, found_route, found_cfg, found_model = srv.reg_mod._lookup_agent(e2e_live_registry, aid)
                    read_only = srv.reg_mod.resolve_invocation(e2e_live_registry, aid)
                    write = srv.reg_mod.resolve_invocation(e2e_live_registry, aid, explicit_write=True)
                    resolved_ok = (found_aid == read_only['agent_id'] == write['agent_id'] == aid and found_route == 'pi'
                                   and found_model == read_only['model'] == 'e2elab/' + aid + '-model'
                                   and found_cfg.get('pool') == read_only['pool'] == aid + '-pool'
                                   and read_only['adapter'] == 'pi' and read_only['command']
                                   and read_only['thinking'] == write['thinking'] == 'high'
                                   and read_only['mode'] == 'read-only' and read_only['readonly_verified'] is True
                                   and write['mode'] == 'write' and write['write'] is True)
                except Exception:
                    resolved_ok = False
                tests.append(('E2E register-to-route: agent-registry resolves ' + aid + ' with backend, model, pool and default thinking',
                              resolved_ok))

            # 3a. Zero starvation: isolated coding agents win every coding role and specialty.
            for aid in ('e2e-auto', 'e2e-t2'):
                plans = e2e_plans([aid], e2e_coding_matrix)
                for (role, sp), plan in plans.items():
                    tests.append(('E2E zero-starvation: ' + aid + ' is selected for ' + role + (' + ' + sp if sp else ''),
                                  e2e_selects(plan, aid)))
            custom_code_plans = e2e_plans(['e2e-custom-code'], e2e_coding_matrix)
            for (role, sp), plan in custom_code_plans.items():
                expect_selected = role == 'project-coding'
                tests.append(('E2E zero-starvation: e2e-custom-code ' + ('is selected for ' if expect_selected else 'stays ineligible for ')
                              + role + (' + ' + sp if sp else ''),
                              e2e_selects(plan, 'e2e-custom-code') if expect_selected else e2e_ineligible(plan)))
            t1_plans = e2e_plans(['e2e-t1'], e2e_coding_matrix)
            tests.append(('E2E zero-starvation: Light T1 serves scout/fast-task but never project-coding (min tier 2)',
                          all(e2e_selects(t1_plans[(role, None)], 'e2e-t1') for role in ('scout', 'fast-task'))
                          and all(e2e_ineligible(plan) for (role, _sp), plan in t1_plans.items() if role == 'project-coding')))

            # 3b. Zero role leakage: pi really declares no_tools_ok=True, so only the role
            # tier can keep sole-agent auto/T1/T2/custom out of review/advisor.
            tests.append(('E2E capability facts: bundled pi adapter declares no_tools_ok and readonly_verified (unpatched)',
                          srv.reg_mod.ADAPTER_CAPABILITIES['pi'].get('no_tools_ok') is True
                          and srv.reg_mod.ADAPTER_CAPABILITIES['pi'].get('readonly_verified') is True))
            for aid in ('e2e-auto', 'e2e-t1', 'e2e-t2', 'e2e-custom-code'):
                plans = e2e_plans([aid], e2e_upper_matrix)
                tests.append(('E2E zero-leakage: sole agent ' + aid + ' is never selected for review/advisor on a no-tools-capable adapter',
                              all(e2e_ineligible(plan) for plan in plans.values())))
                gated = e2e_routing([aid], ('review', 'advisor'))
                tests.append(('E2E zero-leakage: ' + aid + ' is gated out of review/advisor strictly by role tier (reason=tier), never by a capability',
                              all(not gated['roles'][role]['candidates']
                                  and gated['roles'][role]['gated_out']
                                  and all(c['agent_id'] == aid and c.get('reason') == 'tier'
                                          for c in gated['roles'][role]['gated_out'])
                                  for role in ('review', 'advisor'))))

            # 3c. Senior/Flagship elevation: T3/T4 win review/advisor at Prior S0 0.83/0.88,
            # out of the box on pi with no capability monkeypatching.
            for aid, prior in (('e2e-t3', 0.83), ('e2e-t4', 0.88)):
                plans = e2e_plans([aid])
                tests.append(('E2E elevation: ' + aid + ' is selected for every role/specialty incl. review and advisor',
                              all(e2e_selects(plan, aid) for plan in plans.values())))
                elevated = e2e_routing([aid], ('review', 'advisor'))
                tests.append(('E2E elevation: ' + aid + ' review/advisor winner carries Prior S0 ' + str(prior),
                              all(elevated['roles'][role]['winner'].get('agent_id') == aid
                                  and elevated['roles'][role]['winner'].get('evidence') == 'prior'
                                  and elevated['roles'][role]['winner'].get('tier') == int(aid[-1])
                                  and math.isclose(elevated['roles'][role]['winner']['p_clean'], prior)
                                  for role in ('review', 'advisor'))))
            # Negative capability check: a Senior T3 on codex (no_tools_ok=False) keeps its advisor
            # tier and wins review, but is gated out of advisor strictly by cap:no_tools_ok.
            codex_t3 = dict(e2e_agent('e2e-t3-codex'), route='codex')
            c_codex_t3, codex_t3_reply = http_req(base + '/api/agents', method='POST',
                body=dict(codex_t3, profile=dict(baseline_mode='preset', preset_tier=3)), headers={'Origin': base})
            codex_plans = e2e_plans(['e2e-t3-codex'], e2e_upper_matrix)
            codex_routing = e2e_routing(['e2e-t3-codex'], ('advisor',))
            tests.append(('E2E capability gate: Senior T3 on codex keeps advisor tier and wins review',
                          c_codex_t3 == 200 and srv.reg_mod.ADAPTER_CAPABILITIES['codex'].get('no_tools_ok') is False
                          and codex_t3_reply['baseline']['roles'].get('advisor') == 3
                          and math.isclose(codex_t3_reply['baseline']['prior_s0_by_role']['advisor'], 83.0)
                          and e2e_selects(codex_plans[('review', None)], 'e2e-t3-codex')
                          and e2e_selects(codex_plans[('review', 'backend-systems')], 'e2e-t3-codex')))
            tests.append(('E2E capability gate: Senior T3 on codex is excluded from advisor strictly by cap:no_tools_ok',
                          e2e_ineligible(codex_plans[('advisor', None)])
                          and not codex_routing['roles']['advisor']['candidates']
                          and codex_routing['roles']['advisor']['gated_out']
                          and {c.get('reason') for c in codex_routing['roles']['advisor']['gated_out']} == {'cap:no_tools_ok'}))
            mixed = e2e_routing(e2e_all, ('review', 'advisor'))
            tests.append(('E2E zero-leakage: with all presets competing, only T3/T4 are scored for review/advisor',
                          all({c['agent_id'] for c in mixed['roles'][role]['candidates']} == {'e2e-t3', 'e2e-t4'}
                              and mixed['roles'][role]['winner'].get('agent_id') in ('e2e-t3', 'e2e-t4')
                              for role in ('review', 'advisor'))))

            # 3d. Empty custom roles are preserved: ineligible everywhere, never expanded to T2/T4.
            empty_plans = e2e_plans(['e2e-custom-empty'])
            empty_routing = e2e_routing(['e2e-custom-empty'], e2e_roles)
            tests.append(('E2E empty custom roles: e2e-custom-empty is ineligible across all 5 roles and specialties',
                          all(e2e_ineligible(plan) for plan in empty_plans.values())
                          and all(not empty_routing['roles'][role]['candidates'] for role in e2e_roles)))

            # Regression: another agent's persisted roles {} must not brick later profile writes,
            # while a request that itself asks for roles {} is still refused.
            e2e_before_regression = e2e_fingerprint()
            c_empty_again, _ = http_req(base + '/api/agents', method='POST',
                body=dict(e2e_agent('e2e-t1'), profile=dict(baseline_mode='custom', roles={})), headers={'Origin': base})
            c_sibling_put, sibling_put = http_req(base + '/api/agents/e2e-t1', method='PUT',
                body=dict(e2e_agent('e2e-t1'), profile=e2e_specs['e2e-t1']), headers={'Origin': base})
            tests.append(('E2E regression: persisted roles {} on e2e-custom-empty does not block sibling profile writes',
                          c_empty_again == 400 and c_sibling_put == 200
                          and sibling_put['baseline']['roles'] == e2e_expected_roles['e2e-t1']
                          and e2e_fingerprint()[1] == e2e_before_regression[1]
                          and ((_load_json_safe(routing_path, {}) or {}).get('agent_profiles') or {}).get(
                              'e2e-custom-empty', {}).get('roles') == {}))

            # 3e. Live upgrade and delete round-trip through the HTTP API.
            c_upgrade, upgraded = http_req(base + '/api/agents/e2e-t2', method='PUT',
                body=dict(e2e_agent('e2e-t2'), profile=dict(baseline_mode='preset', preset_tier=3)), headers={'Origin': base})
            upgrade_plans = e2e_plans(['e2e-t2'], e2e_upper_matrix)
            tests.append(('E2E upgrade: PUT e2e-t2 to Senior T3 immediately unlocks review and advisor',
                          c_upgrade == 200 and upgraded['baseline']['roles'] == e2e_expected_roles['e2e-t3']
                          and all(e2e_selects(plan, 'e2e-t2') for plan in upgrade_plans.values())))
            c_e2e_delete, e2e_deleted = http_req(base + '/api/agents/e2e-t2', method='DELETE', headers={'Origin': base})
            e2e_after_delete_registry = srv.reg_mod.load_registry(reg_path)
            e2e_after_delete_policy = _load_json_safe(routing_path, {}) or {}
            remaining = [aid for aid in e2e_all if aid != 'e2e-t2']
            ghost_routing = e2e_routing(remaining, e2e_roles)
            c_ghost_ov, ghost_ov = http_req(base + '/api/overview')
            tests.append(('E2E delete: DELETE e2e-t2 removes it from agents.json and routing policy agent_profiles',
                          c_e2e_delete == 200 and e2e_deleted.get('deleted') == 'e2e-t2'
                          and 'e2e-t2' not in e2e_after_delete_registry['agents']
                          and 'e2e-t2' not in e2e_after_delete_registry.get('roster_order', [])
                          and 'e2e-t2' not in (e2e_after_delete_policy.get('agent_profiles') or {})))
            tests.append(('E2E delete: no orphan baseline or ghost routing candidate remains for e2e-t2',
                          c_ghost_ov == 200 and 'e2e-t2' not in ghost_ov['agents']['baselines']
                          and 'e2e-t2' not in srv.routing_mod.all_agent_baselines(srv.reg_mod)
                          and all(c['agent_id'] != 'e2e-t2'
                                  for role in e2e_roles
                                  for c in ghost_routing['roles'][role]['candidates'] + ghost_routing['roles'][role]['gated_out'])))

            # Leave the shared fixture exactly as later tests expect it.
            e2e_cleanup = [http_req(base + '/api/agents/' + aid, method='DELETE', headers={'Origin': base})[0]
                           for aid in remaining + ['e2e-t3-codex']]
            e2e_final_registry = srv.reg_mod.load_registry(reg_path)
            e2e_final_profiles = (_load_json_safe(routing_path, {}) or {}).get('agent_profiles') or {}
            tests.append(('E2E cleanup: deleting every e2e agent prunes all registry entries and baseline overrides',
                          all(code == 200 for code in e2e_cleanup)
                          and not [aid for aid in e2e_final_registry['agents'] if aid.startswith('e2e-')]
                          and not [aid for aid in e2e_final_profiles if aid.startswith('e2e-')]))

            # 4. Role-first tiles: explicit roles narrow legacy preset tiers without schema churn.
            rf_tile_by_id = {'e2e-light': 'light', 'e2e-worker': 'worker',
                             'e2e-senior': 'senior', 'e2e-reviewer': 'reviewer'}
            rf_specs = {aid: dict(srv.routing_mod.BASELINE_PRESETS[tile], baseline_mode='preset')
                        for aid, tile in rf_tile_by_id.items()}
            rf_post = {aid: http_req(base + '/api/agents', method='POST',
                                    body=dict(e2e_agent(aid), profile=spec), headers={'Origin': base})
                       for aid, spec in rf_specs.items()}
            rf_stored = (_load_json_safe(routing_path, {}) or {}).get('agent_profiles') or {}
            tests.append(('E2E role-first tiles: POST persists explicit roles on preset_tier with unchanged shape',
                          all(code == 200 for code, _reply in rf_post.values())
                          and rf_stored.get('e2e-light') == {
                              'baseline_mode': 'preset', 'preset_tier': 1, 'roles': {'scout': 1, 'fast-task': 1}}
                          and rf_stored.get('e2e-reviewer') == {
                              'baseline_mode': 'preset', 'preset_tier': 4, 'roles': {'review': 4, 'advisor': 4}}))

            light_plans = e2e_plans(['e2e-light'], e2e_matrix)
            light_rt = e2e_routing(['e2e-light'], e2e_roles)
            tests.append(('E2E light tile: wins scout/fast-task and is strictly tier-blocked from coding T2/review/advisor',
                          rf_post['e2e-light'][1]['baseline']['prior_s0_by_role'] == {'scout': 68.0, 'fast-task': 68.0}
                          and all(e2e_selects(light_plans[(role, None)], 'e2e-light')
                                  for role in ('scout', 'fast-task'))
                          and all(e2e_ineligible(light_plans[key]) for key in e2e_matrix
                                  if key[0] not in ('scout', 'fast-task'))
                          and all(not light_rt['roles'][role]['candidates']
                                  and {c.get('reason') for c in light_rt['roles'][role]['gated_out']} == {'tier'}
                                  for role in ('project-coding', 'review', 'advisor'))))

            worker_plans = e2e_plans(['e2e-worker'], e2e_matrix)
            worker_rt = e2e_routing(['e2e-worker'], e2e_roles)
            tests.append(('E2E worker tile: wins scout/fast-task/project-coding (incl. specialties) and never review/advisor',
                          all(e2e_selects(worker_plans[key], 'e2e-worker') for key in e2e_coding_matrix)
                          and all(e2e_ineligible(worker_plans[key]) for key in e2e_upper_matrix)
                          and all({c.get('reason') for c in worker_rt['roles'][role]['gated_out']} == {'tier'}
                                  for role in ('review', 'advisor'))))

            senior_plans = e2e_plans(['e2e-senior'], e2e_matrix)
            senior_rt = e2e_routing(['e2e-senior'], e2e_roles)
            tests.append(('E2E senior tile: wins all 5 roles and specialties at Prior S0 0.83',
                          all(e2e_selects(plan, 'e2e-senior') for plan in senior_plans.values())
                          and set(rf_post['e2e-senior'][1]['baseline']['prior_s0_by_role']) == set(e2e_roles)
                          and set(rf_post['e2e-senior'][1]['baseline']['prior_s0_by_role'].values()) == {83.0}
                          and all(senior_rt['roles'][role]['winner'].get('agent_id') == 'e2e-senior'
                                  and senior_rt['roles'][role]['winner'].get('tier') == 3
                                  for role in e2e_roles)
                          and all(senior_rt['roles'][role]['winner'].get('evidence') == 'prior'
                                  and math.isclose(senior_rt['roles'][role]['winner']['p_clean'], 0.83)
                                  for role in ('review', 'advisor'))))

            reviewer_plans = e2e_plans(['e2e-reviewer'], e2e_matrix)
            reviewer_rt = e2e_routing(['e2e-reviewer'], e2e_roles)
            tests.append(('E2E reviewer tile: wins review/advisor at Prior S0 0.88 with zero coding leakage',
                          all(e2e_selects(plan, 'e2e-reviewer') for key, plan in reviewer_plans.items()
                              if key[0] in ('review', 'advisor'))
                          and all(e2e_ineligible(reviewer_plans[key]) for key in e2e_coding_matrix)
                          and all(reviewer_rt['roles'][role]['winner'].get('agent_id') == 'e2e-reviewer'
                                  and math.isclose(reviewer_rt['roles'][role]['winner']['p_clean'], 0.88)
                                  for role in ('review', 'advisor'))
                          and all(not reviewer_rt['roles'][role]['candidates']
                                  and {c.get('reason') for c in reviewer_rt['roles'][role]['gated_out']} == {'tier'}
                                  for role in ('scout', 'fast-task', 'project-coding'))))

            legacy_t4_spec = dict(baseline_mode='preset', preset_tier=4)
            c_leg4, leg4_post = http_req(base + '/api/agents', method='POST',
                body=dict(e2e_agent('e2e-legacy-t4'), profile=legacy_t4_spec), headers={'Origin': base})
            leg4_rt = e2e_routing(['e2e-legacy-t4'], e2e_roles)
            tests.append(('E2E legacy preset_tier=4 without explicit roles keeps all 5 roles at Prior S0 0.88',
                          c_leg4 == 200 and set(leg4_post['baseline']['roles']) == set(e2e_roles)
                          and set(leg4_post['baseline']['prior_s0_by_role']) == set(e2e_roles)
                          and set(leg4_post['baseline']['prior_s0_by_role'].values()) == {88.0}
                          and all(leg4_rt['roles'][role]['winner'].get('agent_id') == 'e2e-legacy-t4'
                                  and leg4_rt['roles'][role]['winner'].get('tier') == 4
                                  for role in e2e_roles)
                          and all(leg4_rt['roles'][role]['winner'].get('evidence') == 'prior'
                                  and math.isclose(leg4_rt['roles'][role]['winner']['p_clean'], 0.88)
                                  for role in ('review', 'advisor'))))

            # Curated donor Auto inheritance: same-model pi donor (sol) supplies roles before override.
            live_reg_for_donor = srv.reg_mod.load_registry(reg_path)
            profiles_table = srv.routing_mod._defaults()['agent_profiles']
            donor_aid = next((aid for aid, ag in live_reg_for_donor.get('agents', {}).items()
                              if aid in profiles_table and ag.get('model') == 'openai-codex/gpt-6.1-sol'
                              and ag.get('route') == 'pi'), None)
            expected_donor_roles = dict(profiles_table[donor_aid]['roles']) if donor_aid else {}
            c_auto_donor, auto_donor_post = http_req(
                base + '/api/agents', method='POST',
                body=dict(e2e_agent('e2e-auto-donor'), model='openai-codex/gpt-6.1-sol',
                          profile={'baseline_mode': 'auto'}), headers={'Origin': base})
            donor_base_roles = {'project-coding': 4, 'review': 3, 'advisor': 4}
            auto_donor_plans = e2e_plans(['e2e-auto-donor'], e2e_matrix,
                                         donors=(donor_aid,) if donor_aid else ()) if donor_aid else {}
            auto_donor_rt = (e2e_routing(['e2e-auto-donor'], e2e_roles, donors=(donor_aid,))
                             if donor_aid else {'roles': {}})
            tests.append(('E2E auto donor: brand-new pi agent on gpt-6.1-sol Auto inherits donor roles not T2',
                          c_auto_donor == 200 and donor_aid is not None
                          and expected_donor_roles == donor_base_roles
                          and auto_donor_post['baseline']['roles'] == donor_base_roles
                          and auto_donor_post['baseline']['base_source'] == 'donor'
                          and auto_donor_post['baseline']['base_roles'] == donor_base_roles
                          and auto_donor_post['baseline']['has_user_override'] is True
                          and auto_donor_plans
                          and all(e2e_selects(auto_donor_plans[key], 'e2e-auto-donor')
                                  for key in (('project-coding', None), ('project-coding', 'backend-systems'),
                                             ('review', None), ('advisor', None)))
                          and all(e2e_ineligible(auto_donor_plans[key])
                                  for key in (('scout', None), ('fast-task', None)))
                          and auto_donor_rt['roles']['project-coding']['winner'].get('tier') == 4
                          and math.isclose(auto_donor_rt['roles']['project-coding']['winner']['p_clean'], 0.88)))

            codex_rev_spec = dict(srv.routing_mod.BASELINE_PRESETS['reviewer'], baseline_mode='preset')
            c_rev_codex, rev_codex_post = http_req(
                base + '/api/agents', method='POST',
                body=dict(e2e_agent('e2e-reviewer-codex'), route='codex', profile=codex_rev_spec),
                headers={'Origin': base})
            rev_codex_plans = e2e_plans(['e2e-reviewer-codex'], e2e_matrix)
            rev_codex_rt = e2e_routing(['e2e-reviewer-codex'], e2e_roles)
            tests.append(('E2E reviewer tile on codex: wins review at 88%, advisor cap:no_tools_ok, project-coding tier',
                          c_rev_codex == 200
                          and e2e_selects(rev_codex_plans[('review', None)], 'e2e-reviewer-codex')
                          and rev_codex_rt['roles']['review']['winner'].get('agent_id') == 'e2e-reviewer-codex'
                          and math.isclose(rev_codex_rt['roles']['review']['winner']['p_clean'], 0.88)
                          and all(e2e_ineligible(rev_codex_plans[key]) for key in e2e_matrix
                                  if key[0] != 'review')
                          and not rev_codex_rt['roles']['advisor']['candidates']
                          and {c.get('reason') for c in rev_codex_rt['roles']['advisor']['gated_out']} == {'cap:no_tools_ok'}
                          and not rev_codex_rt['roles']['project-coding']['candidates']
                          and {c.get('reason') for c in rev_codex_rt['roles']['project-coding']['gated_out']} == {'tier'}))

            c_rf_ov, rf_ov = http_req(base + '/api/overview')
            rf_ov_agents = rf_ov.get('agents') or {}
            rf_ov_baselines = rf_ov_agents.get('baselines') or {}
            tests.append(('E2E /api/overview exposes baseline_presets and per-baseline base_source/base_roles',
                          c_rf_ov == 200
                          and set(rf_ov_agents.get('baseline_presets') or {}) == {'light', 'worker', 'senior', 'reviewer'}
                          and rf_ov_agents.get('baseline_presets') == srv.routing_mod.BASELINE_PRESETS
                          and all(isinstance(row.get('base_roles'), dict)
                                  and row.get('base_source') in ('curated', 'donor', 'fallback')
                                  for row in rf_ov_baselines.values())
                          and rf_ov_baselines.get('e2e-auto-donor', {}).get('base_source') == 'donor'
                          and rf_ov_baselines.get('e2e-reviewer', {}).get('roles') == {'review': 4, 'advisor': 4}))

            rf_all_ids = list(rf_specs) + ['e2e-legacy-t4', 'e2e-auto-donor', 'e2e-reviewer-codex']
            rf_cleanup = [http_req(base + '/api/agents/' + aid, method='DELETE', headers={'Origin': base})[0]
                          for aid in rf_all_ids]
            rf_final_reg = srv.reg_mod.load_registry(reg_path)
            rf_final_prof = (_load_json_safe(routing_path, {}) or {}).get('agent_profiles') or {}
            tests.append(('E2E role-first cleanup: removes every role-first fixture agent and override',
                          all(code == 200 for code in rf_cleanup)
                          and not [aid for aid in rf_final_reg['agents'] if aid.startswith('e2e-')]
                          and not [aid for aid in rf_final_prof if aid.startswith('e2e-')]))

            # 5b. Benchmark references/hints are idle; probes are strictly explicit and asynchronous.
            bench_ids = list(srv.reg_mod.load_registry(reg_path)['agents'])[:3]
            aid, second_aid, third_aid = bench_ids
            bench_path = os.path.join(bdir, 'benchmarks.jsonl')
            c_b_all, b_all = http_req(base + '/api/benchmarks')
            c_b_one, b_one = http_req(base + '/api/benchmarks?agent=' + aid)
            tests.append(('benchmarks GET lists living references and probes without writes, jobs or LLM calls',
                          c_b_all == c_b_one == 200 and b_all['ok'] and b_all['pack_version']
                          and len(b_all['living_benchmarks']) == len(srv.bench_mod.LIVING_KEYS)
                          and {p['tier'] for p in b_all['probes']} == set(srv.bench_mod.TIERS)
                          and b_all['jobs'] == b_one['jobs'] == {}
                          and b_one['status']['agent_id'] == aid and b_one['status']['micro_bench'] is None
                          and not os.path.exists(bench_path) and not bench_run.called and not bench_hint.called))
            tests.append(('benchmarks GET rejects invalid and explicitly empty agent filters',
                          all(http_req(base + '/api/benchmarks?agent=' + bad)[0] == 400
                              for bad in ('../outside', '', 'bad%20id'))))

            def benchmark_post(kind, payload, headers=None):
                return http_req(base + '/api/benchmarks/' + kind, method='POST', body=payload,
                                headers={'Origin': base} if headers is None else headers)

            hint_body = dict(agent_id=aid, source='artificial_analysis_coding_agent_index',
                             coding_score=42.5, tps=100, ttft_s=0.5, note='offline fixture')
            with patch.object(srv, 'clear_response_cache', wraps=srv.clear_response_cache) as clear:
                c_hint, saved_hint = benchmark_post('hint', hint_body)
            tests.append(('benchmark hint saves an external hint and refreshes status/cache in isolated budget dir',
                          c_hint == 200 and saved_hint['ok'] and clear.called
                          and saved_hint['record']['ev'] == 'external_hint'
                          and saved_hint['status']['external_hint'] == saved_hint['record']
                          and bench_hint.call_args.args == (aid,)
                          and bench_hint.call_args.kwargs == dict(source=hint_body['source'], coding_score=42.5,
                              tps=100.0, ttft_s=0.5, note='offline fixture')
                          and os.path.isfile(bench_path)))
            c_empty_hint, empty_hint = benchmark_post('hint', dict(hint_body, coding_score='', tps='', ttft_s=''))
            tests.append(('benchmark hint treats empty numeric inputs as None',
                          c_empty_hint == 200 and all(empty_hint['record'][key] is None
                                                     for key in ('coding_score', 'tps', 'ttft_s'))))
            invalid_hints = [(f'{key}={value!r}', dict(hint_body, **{key: value}))
                             for key in ('coding_score', 'tps', 'ttft_s')
                             for value in (True, -1, float('nan'), float('inf'), '12', [], 10 ** 400)]
            invalid_hints += [('unknown key', dict(hint_body, surprise=True)),
                             ('invalid agent', dict(hint_body, agent_id='../bad')),
                             ('non-string source', dict(hint_body, source=3)),
                             ('non-string note', dict(hint_body, note=None)),
                             ('lone surrogate source', dict(hint_body, source='bad\ud800')),
                             ('lone surrogate note', dict(hint_body, note='bad\ud800'))]
            hint_calls_before = bench_hint.call_count
            for label, payload in invalid_hints:
                tests.append(('benchmark hint rejects ' + label,
                              benchmark_post('hint', payload)[0] == 400
                              and bench_hint.call_count == hint_calls_before))
            tests.append(('benchmark hint rejects unknown agents and missing/foreign Origin without saving',
                          benchmark_post('hint', dict(hint_body, agent_id='missing-benchmark-agent'))[0] == 404
                          and benchmark_post('hint', hint_body, {})[0] == 403
                          and benchmark_post('hint', hint_body, {'Origin': 'http://evil.example'})[0] == 403
                          and bench_hint.call_count == hint_calls_before))
            invalid_runs = [('invalid tier', {'tiers': ['L5']}), ('empty tiers', {'tiers': []}),
                            ('unknown key', {'dry_run': True}), ('invalid agent', {'agent_id': '../bad'}),
                            ('boolean timeout', {'timeout': True}), ('negative timeout', {'timeout': -1}),
                            ('nonfinite timeout', {'timeout': float('nan')}), ('huge timeout', {'timeout': 10 ** 400}),
                            ('non-string thinking', {'thinking': True}), ('bad thinking', {'thinking': 'bad level'})]
            for label, payload in invalid_runs:
                tests.append(('benchmark run rejects ' + label,
                              benchmark_post('run', dict({'agent_id': aid}, **payload))[0] == 400
                              and not bench_run.called))
            tests.append(('benchmark run rejects unknown agent and missing/foreign Origin before launching',
                          benchmark_post('run', {'agent_id': 'missing-benchmark-agent'})[0] == 404
                          and benchmark_post('run', {'agent_id': aid}, {})[0] == 403
                          and benchmark_post('run', {'agent_id': aid}, {'Origin': 'http://evil.example'})[0] == 403
                          and not bench_run.called))
            for kind in ('hint', 'run'):
                tests.append(('benchmark ' + kind + ' enforces the 8192-byte body limit',
                              benchmark_post(kind, {'padding': 'x' * 8192})[0] == 413))
            bench_release.clear()
            try:
                with patch.object(srv, 'clear_response_cache', wraps=srv.clear_response_cache) as clear:
                    c_run, accepted = benchmark_post('run', {'agent_id': aid})
                    first_started = bench_started.setdefault(aid, threading.Event()).wait(1)
                    c_duplicate, _ = benchmark_post('run', {'agent_id': aid})
                    c_second, _ = benchmark_post('run', {'agent_id': second_aid, 'tiers': list(srv.bench_mod.TIERS),
                                                               'thinking': ' HIGH ', 'timeout': 12})
                    second_started = bench_started.setdefault(second_aid, threading.Event()).wait(1)
                    c_cap, _ = benchmark_post('run', {'agent_id': third_aid})
                    c_poll, poll = http_req(base + '/api/benchmarks?agent=' + aid)
                    snapshot = srv.benchmark_jobs_snapshot(aid)
                    snapshot[aid]['tiers'].append('bad')
                    tests.append(('benchmark run returns 202 immediately with default tiers and running status',
                                  c_run == 202 and accepted['ok'] and accepted['accepted'] and first_started
                                  and accepted['job']['running'] and accepted['job']['finished_at'] is None
                                  and accepted['job']['tiers'] == ['L0', 'L1', 'L2']
                                  and bench_run.call_args_list[0].kwargs == dict(tiers=['L0', 'L1', 'L2'],
                                      thinking=None, timeout=None, dry_run=False)
                                  and c_poll == 200 and set(poll['jobs']) == {aid} and poll['jobs'][aid]['running']
                                  and 'bad' not in srv.benchmark_jobs_snapshot(aid)[aid]['tiers']))
                    tests.append(('benchmark jobs reject duplicate agents (409) and a third concurrent job (429)',
                                  c_duplicate == 409 and c_second == 202 and second_started and c_cap == 429
                                  and bench_run.call_count == 2 and all(bench_unlocked)
                                  and bench_run.call_args_list[1].kwargs == dict(tiers=['L0', 'L1', 'L2', 'L3', 'L4'],
                                      thinking='high', timeout=12.0, dry_run=False)))
                    clear.reset_mock()
                    bench_release.set()
                    completed = await_benchmarks(srv)
                c_done, done = http_req(base + '/api/benchmarks?agent=' + second_aid)
                finished = done['jobs'][second_aid]
                tests.append(('benchmark completion exposes measured tiers/recommendations and invalidates cache',
                              completed and clear.call_count == 2 and c_done == 200 and not finished['running']
                              and isinstance(finished['finished_at'], float) and finished['error'] is None
                              and finished['last_result']['ev'] == 'micro_bench'
                              and done['status']['max_tier'] == 'L4'
                              and done['status']['micro_bench']['recommended_role_tiers']['review'] == 4))
                finished['last_result']['scores_by_tier']['L0'] = -1
                tests.append(('benchmark job snapshots isolate nested result dictionaries',
                              srv.benchmark_jobs_snapshot(second_aid)[second_aid]['last_result']['scores_by_tier']['L0'] == 1.0))
                bench_mode[0] = 'non_measurement'
                measured_before_non = srv.bench_mod.collect_status(agent=aid)['micro_bench']
                with patch.object(srv, 'clear_response_cache', wraps=srv.clear_response_cache) as non_clear:
                    c_non, _ = benchmark_post('run', {'agent_id': aid, 'thinking': '', 'timeout': ''})
                    non_done = await_benchmarks(srv)
                non_job = srv.benchmark_jobs_snapshot(aid)[aid]
                tests.append(('benchmark non_measurement completes cleanly without replacing measured status',
                              c_non == 202 and non_done and non_clear.call_count == 1
                              and not non_job['running'] and non_job['error'] is None
                              and non_job['last_result']['status'] == 'non_measurement'
                              and 'ev' not in non_job['last_result']
                              and srv.bench_mod.collect_status(agent=aid)['micro_bench'] == measured_before_non))
                bench_mode[0] = 'exception'
                c_error, _ = benchmark_post('run', {'agent_id': aid})
                error_done = await_benchmarks(srv)
                error_job = srv.benchmark_jobs_snapshot(aid)[aid]
                tests.append(('benchmark worker exceptions finish with short sanitized errors, never tracebacks',
                              c_error == 202 and error_done and error_job['error'] == 'safe failure'
                              and error_job['last_result'] is None and not error_job['running']))
                with patch.object(threading.Thread, 'start', side_effect=RuntimeError('worker unavailable')):
                    c_start_fail, _ = benchmark_post('run', {'agent_id': aid})
                failed_start_job = srv.benchmark_jobs_snapshot(aid)[aid]
                tests.append(('benchmark thread launch failure releases its running slot cleanly',
                              c_start_fail == 500 and not failed_start_job['running']
                              and failed_start_job['error'] == 'worker unavailable'
                              and failed_start_job['finished_at'] is not None))
                c_jobs_all, jobs_all = http_req(base + '/api/benchmarks')
                c_jobs_none, jobs_none = http_req(base + '/api/benchmarks?agent=' + third_aid)
                tests.append(('benchmark polling returns all tracked jobs or an empty untracked agent selection',
                              c_jobs_all == c_jobs_none == 200 and set(jobs_all['jobs']) == {aid, second_aid}
                              and jobs_none['jobs'] == {} and jobs_all['status']['total_agents'] == 2))
            finally:
                bench_release.set()
                await_benchmarks(srv)
                bench_mode[0] = 'micro_bench'

            # Canonical identity must match the requested registry key, including dynamic aliases.
            bench_registry = srv.reg_mod.load_registry(reg_path)
            alias_registry = copy.deepcopy(bench_registry)
            alias_registry['agents']['gpt'] = dict(alias_registry['agents']['sol'])
            calls_before_alias = (bench_run.call_count, bench_hint.call_count)
            with patch.object(srv.reg_mod, 'load_registry', return_value=alias_registry):
                for kind in ('hint', 'run'):
                    for conflict in ('gpt', aid.upper()):
                        payload = dict(hint_body, agent_id=conflict) if kind == 'hint' else {'agent_id': conflict}
                        c_alias, alias_error = benchmark_post(kind, payload)
                        tests.append((f'benchmark {kind} rejects canonical identity conflict {conflict}',
                                      c_alias == 400 and alias_error['error'] ==
                                      'Agent id resolves to a different canonical agent'
                                      and calls_before_alias == (bench_run.call_count, bench_hint.call_count)))

            # 5c. Opt-in frontier-v1 endpoints: read-only GET, async POST, zero routing weight, mocked runner.
            def frontier_post(payload, headers=None):
                return http_req(base + '/api/benchmarks/frontier/run', method='POST', body=payload,
                                headers={'Origin': base} if headers is None else headers)

            def await_frontier(server):
                for _ in range(600):
                    if not any(j['running'] for j in server.frontier_jobs_snapshot().values()):
                        return True
                    threading.Event().wait(0.005)
                return False

            bench_bytes_before = open(bench_path, 'rb').read() if os.path.exists(bench_path) else None
            frontier_store = srv.frontier_mod.frontier_path()
            fr_ids = [p['id'] for p in srv.frontier_mod.list_probes()['probes']]
            c_fr_all, fr_all = http_req(base + '/api/benchmarks/frontier')
            c_fr_one, fr_one = http_req(base + '/api/benchmarks/frontier?agent=' + aid)
            tests.append(('frontier GET lists probes read-only with zero routing weight and no jobs or files',
                          c_fr_all == c_fr_one == 200 and fr_all['ok'] and fr_all['routing_weight'] == 0.0
                          and fr_all['pack_version'] == srv.frontier_mod.FRONTIER_PACK_VERSION
                          and [p['id'] for p in fr_all['probes']] == fr_ids
                          and fr_all['status']['routing_weight'] == 0.0 and fr_all['jobs'] == fr_one['jobs'] == {}
                          and not frontier_calls and not os.path.exists(frontier_store)))
            tests.append(('frontier GET rejects invalid and explicitly empty agent filters',
                          all(http_req(base + '/api/benchmarks/frontier?agent=' + bad)[0] == 400
                              for bad in ('../outside', '', 'bad%20id'))))
            fr_probe = fr_ids[0]
            fr_invalid = [('unknown probe', {'probe_ids': ['nope']}), ('missing probes', {}),
                          ('empty probes', {'probe_ids': []}), ('duplicate probes', {'probe_ids': [fr_probe] * 2}),
                          ('non-string probe', {'probe_ids': [3]}), ('unknown field', {'probe_ids': [fr_probe], 'tiers': ['L0']}),
                          ('invalid agent', {'agent_id': '../bad', 'probe_ids': [fr_probe]}),
                          ('short timeout', {'probe_ids': [fr_probe], 'timeout': 29}),
                          ('long timeout', {'probe_ids': [fr_probe], 'timeout': 1201}),
                          ('boolean timeout', {'probe_ids': [fr_probe], 'timeout': True}),
                          ('nonfinite timeout', {'probe_ids': [fr_probe], 'timeout': float('nan')}),
                          ('huge timeout', {'probe_ids': [fr_probe], 'timeout': 10 ** 400}),
                          ('bad thinking', {'probe_ids': [fr_probe], 'thinking': 'bad level'}),
                          ('thinking and thinkings', {'probe_ids': [fr_probe], 'thinking': 'high', 'thinkings': ['low']}),
                          ('duplicate thinkings', {'probe_ids': [fr_probe], 'thinkings': ['low', ' LOW ']}),
                          ('too many thinkings', {'probe_ids': [fr_probe], 'thinkings': ['a', 'b', 'c', 'd']})]
            tests.append(('frontier run rejects invalid payloads with 400 before launching: ' + ', '.join(l for l, _ in fr_invalid),
                          all(frontier_post(dict({'agent_id': aid}, **payload))[0] == 400 for _, payload in fr_invalid)
                          and not frontier_calls))
            tests.append(('frontier run rejects unknown agent, alias conflicts and missing/foreign Origin',
                          frontier_post({'agent_id': 'missing-benchmark-agent', 'probe_ids': [fr_probe]})[0] == 404
                          and frontier_post({'agent_id': aid.upper(), 'probe_ids': [fr_probe]})[0] in (400, 404)
                          and frontier_post({'agent_id': aid, 'probe_ids': [fr_probe]}, {})[0] == 403
                          and frontier_post({'agent_id': aid, 'probe_ids': [fr_probe]},
                                            {'Origin': 'http://evil.example'})[0] == 403
                          and frontier_post({'agent_id': aid, 'padding': 'x' * 8192})[0] == 413
                          and not frontier_calls))
            frontier_gate.clear()
            try:
                c_fr_run, fr_acc = frontier_post({'agent_id': aid, 'probe_ids': fr_ids[:2], 'thinking': ' HIGH ',
                                                  'timeout': 45})
                c_fr_dup, _ = frontier_post({'agent_id': aid, 'probe_ids': [fr_probe]})
                c_fr_second, _ = frontier_post({'agent_id': second_aid, 'probe_ids': [fr_probe],
                                                'thinkings': ['low', 'high']})
                c_fr_cap, _ = frontier_post({'agent_id': third_aid, 'probe_ids': [fr_probe]})
                c_fr_poll, fr_poll = http_req(base + '/api/benchmarks/frontier?agent=' + aid)
                tests.append(('frontier run returns 202 with a running job; busy agent 409, third job 429',
                              c_fr_run == 202 and fr_acc['ok'] and fr_acc['accepted'] and fr_acc['agent_id'] == aid
                              and fr_acc['job']['running'] and fr_acc['job']['total_runs'] == 2
                              and fr_acc['job']['probe_ids'] == fr_ids[:2] and fr_acc['job']['thinking'] == 'high'
                              and c_fr_dup == 409 and c_fr_second == 202 and c_fr_cap == 429
                              and c_fr_poll == 200 and set(fr_poll['jobs']) == {aid} and fr_poll['jobs'][aid]['running']))
                frontier_gate.set()
                fr_done_ok = await_frontier(srv)
            finally:
                frontier_gate.set()
                await_frontier(srv)
            c_fr_done, fr_done = http_req(base + '/api/benchmarks/frontier')
            fr_job, fr_job2 = fr_done['jobs'][aid], fr_done['jobs'][second_aid]
            fr_calls = {(c['agent_id'], c['probe_id'], c['thinking']): c for c in frontier_calls}
            tests.append(('frontier run executes (arms x probes) sequentially with cancel event and finishes cleanly',
                          fr_done_ok and c_fr_done == 200 and not fr_job['running'] and fr_job['error'] is None
                          and fr_job['completed_runs'] == fr_job['total_runs'] == 2
                          and [r['probe_id'] for r in fr_job['arm_results']] == fr_ids[:2]
                          and fr_job['finished_at'] is not None and fr_job['probe_current'] is None
                          and fr_job2['total_runs'] == 2 and fr_job2['completed_runs'] == 2
                          and [r['thinking'] for r in fr_job2['arm_results']] == ['low', 'high']
                          and fr_calls[(aid, fr_ids[0], 'high')]['timeout'] == 45.0
                          and fr_calls[(aid, fr_ids[0], 'high')]['cancel'] and not fr_calls[(aid, fr_ids[0], 'high')]['dry_run']
                          and fr_calls[(second_aid, fr_probe, 'low')]['timeout'] == srv.frontier_mod.DEFAULT_TIMEOUT_S
                          and len(frontier_calls) == 4))
            tests.append(('frontier run never writes benchmarks.jsonl or frontier storage when the runner is mocked',
                          (open(bench_path, 'rb').read() if os.path.exists(bench_path) else None) == bench_bytes_before
                          and not os.path.exists(frontier_store)))

            # External leaderboard feeds: cached snapshots come from the real parser via a mock fetcher.
            feeds = srv.feeds_mod
            feed_root = feeds.cache_root()
            c_nofeed, nofeed = http_req(base + '/api/benchmarks/position?agent=' + aid)
            tests.append(('benchmarks GET includes the feeds summary without creating a feed cache',
                          set(b_all['feeds']) == set(feeds.SOURCES)
                          and not any(feed['available'] for feed in b_all['feeds'].values())
                          and feed_root.startswith(os.path.realpath(bdir)) and not os.path.exists(feed_root)))
            tests.append(('benchmark position reports an unavailable snapshot cleanly',
                          c_nofeed == 200 and nofeed == dict(
                              ok=True, available=False, source='tbench', snapshot=None, edition_changed=False,
                              prev_edition=None, candidates=[], selected_row_key=None, position=None)))

            c_fetch, fetched = benchmark_post('fetch', {})
            tests.append(('benchmark fetch defaults to an unforced refresh of all sources outside server locks',
                          c_fetch == 200 and fetched['ok'] and fetched['source'] == 'all'
                          and bench_fetch.call_args.args == ('all',) and bench_fetch.call_args.kwargs == {'force': False}
                          and fetched['result'] == {'ok': True, 'source': 'all', 'locked': False}
                          and set(fetched['feeds']) == set(feeds.SOURCES)))
            c_fetch, fetched = benchmark_post('fetch', {'source': 'aa', 'force': True})
            tests.append(('benchmark fetch passes source and force through',
                          c_fetch == 200 and fetched['source'] == 'aa'
                          and bench_fetch.call_args.args == ('aa',) and bench_fetch.call_args.kwargs == {'force': True}))
            with patch.object(srv, 'bench_fetch_fn', return_value={'ok': False, 'error': 'offline'}):
                c_fetch, fetched = benchmark_post('fetch', {'source': 'tbench'})
            tests.append(('benchmark fetch reports a failed refresh as 200 with ok=false',
                          c_fetch == 200 and fetched['ok'] is False and fetched['result']['error'] == 'offline'))

            with patch.object(srv, 'match_unrated_feeds', return_value={'aa': {'matched_count': 1}}) as mm:
                c_mm_one, mm_one = benchmark_post('fetch', {'source': 'aa', 'force': True})
                one_sources = mm.call_args.kwargs.get('sources')
                c_mm_all, mm_all = benchmark_post('fetch', {})
                all_sources = mm.call_args.kwargs.get('sources')
            tests.append(('benchmark fetch returns top-level new_model_matches and keeps feeds keys intact',
                          c_mm_one == 200 and mm_one['new_model_matches'] == {'aa': {'matched_count': 1}}
                          and one_sources == ('aa',) and c_mm_all == 200
                          and mm_all['new_model_matches'] == {'aa': {'matched_count': 1}} and all_sources is None
                          and set(mm_one['feeds']) == set(feeds.SOURCES)
                          and 'new_model_matches' not in mm_one['feeds']))
            with patch.object(feeds, 'load_new_model_matches', return_value={'aa': {'cached': True}}):
                _, bpayload = http_req(base + '/api/benchmarks')
            tests.append(('benchmarks_payload exposes cached new_model_matches without changing feeds keys',
                          bpayload.get('new_model_matches') == {'aa': {'cached': True}}
                          and set(bpayload['feeds']) == set(feeds.SOURCES)))

            def _auto_refresh_feeds_behavior() -> bool:
                ttl = feeds.TTL_S
                orig_poll = srv.auto_refresh_poll_sec
                orig_auto = srv.auto_refresh
                saved_retry = dict(srv._feeds_retry_after)
                saved_last = srv._feeds_last_check_mono
                try:
                    summary_mixed = {
                        'tbench': {'available': False, 'age_s': None},
                        'aa': {'available': True, 'age_s': 10.0},
                        'livebench': {'available': True, 'age_s': ttl + 10.0},
                    }
                    # Demand-driven server (poll=0) never auto-refreshes feeds.
                    srv.auto_refresh = True
                    srv.auto_refresh_poll_sec = 0
                    with patch.object(srv, 'bench_fetch_fn', return_value={'ok': True}) as bf0:
                        poll0_ok = srv.maybe_auto_refresh_feeds(now=time.time()) is False and not bf0.called

                    srv.auto_refresh_poll_sec = 30.0
                    srv._feeds_last_check_mono = 0.0
                    srv._feeds_retry_after.clear()
                    with patch.object(feeds, 'feeds_summary', return_value=summary_mixed), \
                            patch.object(srv, 'bench_fetch_fn', return_value={'ok': True}) as bf1, \
                            patch.object(srv, 'match_unrated_feeds', return_value={}) as mf1:
                        started = srv.maybe_auto_refresh_feeds(now=time.time())
                        if srv._feeds_thread is not None:
                            srv._feeds_thread.join(timeout=5.0)
                        once_ok = (started and not srv._feeds_in_flight and bf1.call_count == 1
                                   and bf1.call_args.args == ('livebench',)
                                   and bf1.call_args.kwargs == {'force': False}
                                   and mf1.call_count == 1
                                   and mf1.call_args.kwargs.get('sources') == ('livebench',))
                        # 300s check interval throttles an immediate second trigger.
                        srv._feeds_last_check_mono = time.monotonic()
                        throttled = not srv.maybe_auto_refresh_feeds(now=time.time()) and bf1.call_count == 1

                    # Failure records a 3600s per-source backoff and skips match_unrated_feeds.
                    summary_fail = dict(summary_mixed, aa={'available': True, 'age_s': ttl + 50.0},
                                        livebench={'available': True, 'age_s': 1.0})
                    srv._feeds_last_check_mono = 0.0
                    with patch.object(feeds, 'feeds_summary', return_value=summary_fail), \
                            patch.object(srv, 'bench_fetch_fn', return_value={'ok': False, 'error': 'down'}) as bf_fail, \
                            patch.object(srv, 'match_unrated_feeds', return_value={}) as mf_fail:
                        started_fail = srv.maybe_auto_refresh_feeds(now=time.time())
                        if srv._feeds_thread is not None:
                            srv._feeds_thread.join(timeout=5.0)
                        fail_ok = (started_fail and bf_fail.call_count == 1
                                   and bf_fail.call_args.args == ('aa',) and mf_fail.call_count == 0
                                   and srv._feeds_retry_after.get('aa', 0.0) > time.monotonic())
                    srv._feeds_last_check_mono = 0.0
                    with patch.object(feeds, 'feeds_summary', return_value=summary_fail), \
                            patch.object(srv, 'bench_fetch_fn', return_value={'ok': True}) as bf_backoff:
                        backed_off = not srv.maybe_auto_refresh_feeds(now=time.time()) and not bf_backoff.called

                    # Missing/corrupt registry never raises out of match_unrated_feeds.
                    with patch.object(srv.reg_mod, 'load_registry', side_effect=ValueError('corrupt')):
                        corrupt_ok = srv.match_unrated_feeds() == {}
                    return (poll0_ok and once_ok and throttled and fail_ok and backed_off and corrupt_ok)
                finally:
                    srv.auto_refresh_poll_sec = orig_poll
                    srv.auto_refresh = orig_auto
                    srv._feeds_retry_after.clear()
                    srv._feeds_retry_after.update(saved_retry)
                    srv._feeds_last_check_mono = saved_last
            tests.append(('maybe_auto_refresh_feeds skips unfetched/fresh, refreshes stale once, backs off failures',
                          _auto_refresh_feeds_behavior()))
            fetches_before = bench_fetch.call_count
            for label, payload in (('unknown source', {'source': 'other'}), ('list source', {'source': ['tbench']}),
                                   ('null source', {'source': None}), ('non-boolean force', {'force': 1}),
                                   ('unknown key', {'url': 'https://evil.example/'})):
                tests.append(('benchmark fetch rejects ' + label,
                              benchmark_post('fetch', payload)[0] == 400 and bench_fetch.call_count == fetches_before))
            tests.append(('benchmark fetch rejects missing/foreign Origin and bodies over 4096 bytes',
                          benchmark_post('fetch', {}, {})[0] == 403
                          and benchmark_post('fetch', {}, {'Origin': 'http://evil.example'})[0] == 403
                          and benchmark_post('fetch', {'padding': 'x' * 4096})[0] == 413
                          and bench_fetch.call_count == fetches_before))

            feed_agent = next(a for a, cfg in bench_registry['agents'].items() if cfg.get('model', '').endswith('gpt-6.1-sol'))
            feed_page = [feeds._fx_tbench('4.1'), feeds._fx_tbench('4.2')]
            for page in feed_page:
                assert feeds.refresh_source('tbench', force=True, fetcher=lambda _u, _h, page=page: (200, page, {}))['ok']

            def feed_position(**params):
                return http_req(base + '/api/benchmarks/position?' + urllib.parse.urlencode(params))

            with patch.object(feeds, 'refresh_source', side_effect=AssertionError('position must be cache-only')):
                c_exact, exact = feed_position(agent=feed_agent)
                c_fuzzy, fuzzy = feed_position(model='gpt-6.1-luna')
                fuzzy_key = fuzzy['candidates'][0]['row_key']
                c_picked, picked = feed_position(model='gpt-6.1-luna', row_key=fuzzy_key, source='tbench')
                c_stale_key, stale_key = feed_position(agent=feed_agent, row_key='gone|max|codex')
            tests.append(('benchmark position auto-selects the single exact match and reports the edition change',
                          c_exact == 200 and exact['available'] and exact['candidates'][0]['match_kind'] == 'exact'
                          and exact['selected_row_key'] == exact['candidates'][0]['row_key']
                          and exact['position']['advisory_only'] is True and exact['position']['board_rank'] == 1
                          and exact['snapshot']['edition'] == '4.2' and exact['edition_changed']
                          and exact['prev_edition'] == '4.1'
                          and feed_agent not in [a for side in ('above', 'below', 'tied')
                                                 for e in exact['position'][side] for a in e['agent_ids']]))
            tests.append(('benchmark position never auto-selects fuzzy suggestions',
                          c_fuzzy == 200 and {c['match_kind'] for c in fuzzy['candidates']} == {'fuzzy_suggest'}
                          and fuzzy['selected_row_key'] is None and fuzzy['position'] is None))
            tests.append(('benchmark position computes for an explicit row_key',
                          c_picked == 200 and picked['selected_row_key'] == fuzzy_key
                          and picked['position']['board_n'] == 12))
            tests.append(('benchmark position falls back to the exact match when row_key left the board',
                          c_stale_key == 200 and stale_key['selected_row_key'] == exact['selected_row_key']))
            two_efforts = copy.deepcopy(feeds.load_current_snapshot('tbench'))
            two_efforts['rows'].append(dict(two_efforts['rows'][0], row_key='second', effort='low'))
            with patch.object(feeds, 'load_current_snapshot', return_value=two_efforts):
                _, ambiguous = feed_position(model=two_efforts['rows'][0]['canonical_model'])
            tests.append(('benchmark position leaves several exact efforts for the user to choose',
                          [c['match_kind'] for c in ambiguous['candidates']][:2] == ['exact', 'exact']
                          and ambiguous['selected_row_key'] is None and ambiguous['position'] is None))
            tests.append(('benchmark position rejects invalid source, agent, oversized and non-UTF-8 parameters',
                          all(http_req(base + '/api/benchmarks/position?' + bad)[0] == 400 for bad in (
                              'source=all', 'source=', 'agent=', 'agent=../x', 'model=' + 'x' * 201,
                              'row_key=' + 'x' * 201, 'model=%FF'))
                          and feed_position(agent='missing-benchmark-agent')[0] == 404))

            ref_body = dict(agent_id=feed_agent, source='tbench', snapshot_id=exact['snapshot']['snapshot_id'],
                            row_key=exact['selected_row_key'], model_label='GPT-6.1 Sol', effort='max',
                            harness='Codex', score=70, ci95='', match='exact')
            with patch.object(srv, 'clear_response_cache', wraps=srv.clear_response_cache) as clear:
                c_ref, saved_ref = benchmark_post('ref', ref_body)
            tests.append(('benchmark ref saves a validated leaderboard binding and returns agent status',
                          c_ref == 200 and saved_ref['ok'] and clear.called
                          and saved_ref['status']['agent_id'] == feed_agent
                          and bench_ref.call_args.args == (feed_agent,)
                          and bench_ref.call_args.kwargs == {k: v for k, v in dict(ref_body, score=70.0, ci95=None).items()
                                                             if k != 'agent_id'}
                          and saved_ref['record']['ev'] == 'external_ref'))
            refs_before = bench_ref.call_count
            invalid_refs = [(f'{key}={value!r}', {key: value}) for key, values in (
                ('score', (True, None, '70', -1, 100.5, float('nan'), 10 ** 400)), ('ci95', (True, -1, float('inf'), '2')),
                ('match', ('fuzzy_suggest', None, ['exact'])), ('source', ('all', 3)),
                ('model_label', ('bad\ud800', '', 'two\nlines', 'x' * 201)), ('row_key', (None,)),
                ('snapshot_id', ('../../x', 'aa@2026-01-01#0123456789ab')), ('agent_id', ('../bad',)),
                ('surprise', (True,))) for value in values]
            for label, change in invalid_refs:
                tests.append(('benchmark ref rejects ' + label[:60], benchmark_post('ref', dict(ref_body, **change))[0] == 400
                              and bench_ref.call_count == refs_before))
            with patch.object(srv.reg_mod, 'load_registry', return_value=alias_registry):
                alias_refs = [benchmark_post('ref', dict(ref_body, agent_id=conflict))
                              for conflict in ('gpt', feed_agent.upper())]
            tests.append(('benchmark ref rejects canonical identity conflicts, unknown agents and bad Origin',
                          all(code == 400 and reply['error'] == 'Agent id resolves to a different canonical agent'
                              for code, reply in alias_refs)
                          and benchmark_post('ref', dict(ref_body, agent_id='missing-benchmark-agent'))[0] == 404
                          and benchmark_post('ref', ref_body, {})[0] == 403
                          and benchmark_post('ref', ref_body, {'Origin': 'http://evil.example'})[0] == 403
                          and benchmark_post('ref', {'padding': 'x' * 8192})[0] == 413
                          and bench_ref.call_count == refs_before))
            with patch.object(srv, 'bench_ref_fn', None):
                tests.append(('benchmark ref returns 501 when the recorder is unavailable',
                              benchmark_post('ref', ref_body)[0] == 501))

            compare_url = base + '/api/benchmarks/compare'
            with patch.object(srv.bench_mod, 'compare_same_thinking', None, create=True):
                c_nocmp, nocmp = http_req(compare_url + '?thinking=HIGH')
            tests.append(('benchmark compare handles a missing helper cleanly',
                          c_nocmp == 200 and nocmp == dict(ok=True, available=False, thinking='high', rows=[])))
            with patch.object(srv.bench_mod, 'compare_same_thinking', create=True,
                              return_value={'thinking': 'high', 'rows': [{'agent_id': aid}]}) as compare:
                c_cmp, cmp_payload = http_req(compare_url + '?thinking=high&pack_version=v1')
            tests.append(('benchmark compare forwards cleaned parameters to the helper',
                          c_cmp == 200 and cmp_payload['ok'] and cmp_payload['available']
                          and cmp_payload['rows'] == [{'agent_id': aid}]
                          and compare.call_args.args == ('high',) and compare.call_args.kwargs == {'pack_version': 'v1'}))
            tests.append(('benchmark compare requires a valid thinking level',
                          all(http_req(compare_url + bad)[0] == 400 for bad in ('', '?thinking=', '?thinking=bad%20level'))))

            # Multi-thinking sweeps: one worker, sequential arms, uniform timeout.
            sweep_bytes = open(bench_path, 'rb').read()
            sweep_jobs = srv.benchmark_jobs_snapshot()
            sweep_calls = bench_run.call_count
            try:
                for label, payload in (('more than three thinkings', {'thinkings': ['low', 'medium', 'high', 'max']}),
                                       ('empty thinkings', {'thinkings': []}), ('string thinkings', {'thinkings': 'low'}),
                                       ('duplicate thinkings', {'thinkings': ['low', ' LOW ']}),
                                       ('non-string thinkings', {'thinkings': ['low', None]}),
                                       ('invalid thinkings', {'thinkings': ['bad level']}),
                                       ('thinking with thinkings', {'thinking': 'low', 'thinkings': ['high']})):
                    tests.append(('benchmark run rejects ' + label,
                                  benchmark_post('run', dict(payload, agent_id=aid))[0] == 400
                                  and bench_run.call_count == sweep_calls))
                bench_release.clear()
                bench_started.pop(aid, None)
                with patch.object(srv, 'clear_response_cache', wraps=srv.clear_response_cache) as clear:
                    c_sweep, sweep = benchmark_post('run', {'agent_id': aid, 'tiers': ['L0'], 'thinking': '',
                                                            'thinkings': ['low', ' HIGH ']})
                    bench_started.setdefault(aid, threading.Event()).wait(1)
                    mid_sweep = srv.benchmark_jobs_snapshot(aid)[aid]
                    clear.reset_mock()
                    bench_release.set()
                    sweep_done = await_benchmarks(srv)
                swept = srv.benchmark_jobs_snapshot(aid)[aid]
                tests.append(('benchmark sweep runs arms in order with a uniform 180s default timeout',
                              c_sweep == 202 and sweep_done and [
                                  (c.kwargs['thinking'], c.kwargs['timeout'])
                                  for c in bench_run.call_args_list[sweep_calls:]] == [('low', 180.0), ('high', 180.0)]))
                tests.append(('benchmark sweep tracks per-arm progress and results',
                              sweep['job']['thinkings'] == ['low', 'high'] and sweep['job']['total_runs'] == 2
                              and mid_sweep['running'] and mid_sweep['thinking_current'] == 'low'
                              and mid_sweep['completed_runs'] == 0 and swept['completed_runs'] == 2
                              and [(r['thinking'], r['ev'], r['error']) for r in swept['arm_results']]
                              == [('low', 'micro_bench', None), ('high', 'micro_bench', None)]
                              and swept['thinking_current'] is None and not swept['running']
                              and swept['error'] is None and swept['last_result']['thinking'] == 'high'
                              and clear.call_count == 2))
                sweep_calls = bench_run.call_count
                benchmark_post('run', {'agent_id': aid, 'thinkings': ['low', 'high'], 'timeout': 30})
                await_benchmarks(srv)
                benchmark_post('run', {'agent_id': aid, 'thinkings': ['max']})
                await_benchmarks(srv)
                single = srv.benchmark_jobs_snapshot(aid)[aid]
                tests.append(('benchmark sweep honors an explicit timeout and a one-arm list keeps the probe default',
                              [c.kwargs['timeout'] for c in bench_run.call_args_list[sweep_calls:]] == [30.0, 30.0, None]
                              and single['thinking'] == 'max' and single['total_runs'] == single['completed_runs'] == 1))
                bench_mode[0] = 'exception'
                benchmark_post('run', {'agent_id': aid, 'thinkings': ['low', 'high']})
                await_benchmarks(srv)
                broken = srv.benchmark_jobs_snapshot(aid)[aid]
                tests.append(('benchmark sweep records failing arms and still runs the rest',
                              [r['error'] for r in broken['arm_results']] == ['safe failure'] * 2
                              and broken['completed_runs'] == 2 and broken['error'] == 'low: safe failure'
                              and not broken['running']))
            finally:
                bench_release.set()
                await_benchmarks(srv)
                bench_mode[0] = 'micro_bench'
                _atomic_write_bytes(bench_path, sweep_bytes, 0o600)
                with srv.bench_lock:
                    srv._bench_jobs = sweep_jobs

            # Counter-like agent IDs are schema keys, not telemetry usage fields.
            counter_registry = copy.deepcopy(bench_registry)
            for counter_aid in ('reasoning', 'out'):
                counter_registry['agents'][counter_aid] = dict(counter_registry['agents']['sol'])
            bench_bytes_before = open(bench_path, 'rb').read()
            jobs_before_counters = srv.benchmark_jobs_snapshot()
            try:
                with patch.object(srv.reg_mod, 'load_registry', return_value=counter_registry), \
                        patch.object(srv.budget_mod, '_sanitize_telemetry',
                                     side_effect=AssertionError('benchmark responses must bypass telemetry sanitizer')):
                    for counter_aid in ('reasoning', 'out'):
                        c_counter_hint, counter_hint = benchmark_post('hint', dict(hint_body, agent_id=counter_aid))
                        c_counter_run, counter_run = benchmark_post('run', {'agent_id': counter_aid, 'tiers': ['L0']})
                        counters_done = await_benchmarks(srv)
                        c_counter_one, counter_one = http_req(base + '/api/benchmarks?agent=' + counter_aid)
                        tests.append((f'benchmark raw JSON preserves {counter_aid} agent in POST and filtered GET',
                                      c_counter_hint == c_counter_one == 200 and c_counter_run == 202
                                      and counter_hint['record']['agent_id'] == counter_aid
                                      and counter_run['job']['tiers'] == ['L0'] and counters_done
                                      and counter_one['status']['agent_id'] == counter_aid
                                      and counter_one['jobs'][counter_aid]['last_result']['agent_id'] == counter_aid))
                    c_counter_all, counter_all = http_req(base + '/api/benchmarks')
                    tests.append(('benchmark raw JSON preserves reasoning/out keys in all-agent jobs and status',
                                  c_counter_all == 200 and all(
                                      isinstance(counter_all['jobs'][key], dict)
                                      and counter_all['status']['agents'][key]['micro_bench']['agent_id'] == key
                                      for key in ('reasoning', 'out'))))
                    for malformed in (float('nan'), '\ud800'):
                        with patch.object(srv, 'benchmarks_payload', return_value={'invalid': malformed}):
                            c_bad_json, bad_json = http_req(base + '/api/benchmarks')
                        tests.append(('benchmark raw JSON rejects invalid UTF-8/nonfinite output cleanly: ' + repr(malformed),
                                      c_bad_json == 500 and bad_json == {'ok': False, 'error': 'Invalid benchmark response'}))
            finally:
                await_benchmarks(srv)
                _atomic_write_bytes(bench_path, bench_bytes_before, 0o600)
                with srv.bench_lock:
                    srv._bench_jobs = jobs_before_counters

            # A cancellation-aware runner is joined outside bench_lock on shutdown.
            shutdown_started = [threading.Event(), threading.Event()]
            shutdown_unlocked = []
            shutdown_events = []

            def shutdown_benchmark(aid, *, tiers, thinking, timeout, dry_run, cancel_event=None):
                shutdown_events.append(cancel_event)
                shutdown_started[int(aid[-1])].set()
                if not cancel_event.wait(3):
                    raise RuntimeError('shutdown did not cancel benchmark')
                unlocked = shutdown_srv.bench_lock.acquire(blocking=False)
                shutdown_unlocked.append(unlocked)
                if unlocked:
                    shutdown_srv.bench_lock.release()
                return shutdown_srv.bench_mod._non_measurement(
                    aid, shutdown_srv.bench_mod.list_pack_summary()['pack_version'], 'cancelled',
                    'benchmark cancelled during shutdown')

            shutdown_srv = FleetHTTPServer(('127.0.0.1', DEFAULT_PORT), FleetHandler,
                                           auto_refresh=False, bind_and_activate=False,
                                           history_roots={}, fx_fetch_fn=None, bench_run_fn=shutdown_benchmark,
                                           bench_hint_fn=Mock())
            try:
                shutdown_codes = [shutdown_srv.start_benchmark_job('cancel-' + str(i), ['L0'])[0] for i in range(2)]
                shutdown_ready = all(event.wait(1) for event in shutdown_started)
                with shutdown_srv.bench_lock:
                    shutdown_threads = list(shutdown_srv._bench_threads)
                shutdown_srv.server_close()
                shutdown_jobs = shutdown_srv.benchmark_jobs_snapshot()
                tests.append(('benchmark shutdown cancels and joins tracked workers without holding bench_lock',
                              shutdown_codes == [202, 202] and shutdown_ready and len(shutdown_threads) == 2
                              and all(not t.is_alive() for t in shutdown_threads)
                              and shutdown_events == [shutdown_srv.stop_event] * 2
                              and shutdown_unlocked == [True, True] and shutdown_srv._bench_threads == []
                              and all(not j['running'] and j['last_result']['reason'] == 'cancelled'
                                      for j in shutdown_jobs.values())))
                c_stopped, stopped = http_req(base + '/api/benchmarks/run', method='POST',
                                             body={'agent_id': aid}, headers={'Origin': base}, server=shutdown_srv)
                tests.append(('benchmark launches return 503 after stop_event is set',
                              c_stopped == 503 and not stopped['ok']
                              and shutdown_srv.start_benchmark_job('cancel-0', ['L0'])[0] == 503
                              and len(shutdown_events) == 2))
            finally:
                shutdown_srv.server_close()

            # Shutdown while a sweep is running: finished arms survive and later arms never start.
            for stop_during in ('between', 'mid-arm'):
                sweep_arms = []

                def stopping_benchmark(aid, *, tiers, thinking, timeout, dry_run, cancel_event=None):
                    sweep_arms.append(thinking)
                    if stop_during == 'mid-arm' and thinking == 'medium':
                        cancel_event.set()
                        return sweep_srv.bench_mod._non_measurement(aid, 'v1', 'cancelled', 'cancelled')
                    if stop_during == 'between':
                        cancel_event.set()
                    return {'ev': 'micro_bench', 'thinking': thinking}

                sweep_srv = FleetHTTPServer(('127.0.0.1', DEFAULT_PORT), FleetHandler, auto_refresh=False,
                                            bind_and_activate=False, history_roots={}, fx_fetch_fn=None,
                                            bench_run_fn=stopping_benchmark, bench_hint_fn=Mock(),
                                            bench_fetch_fn=Mock(), bench_ref_fn=Mock())
                try:
                    sweep_srv.start_benchmark_job('sweep', ['L0'], thinkings=['low', 'medium', 'high'])
                    await_benchmarks(sweep_srv)
                    stopped_job = sweep_srv.benchmark_jobs_snapshot()['sweep']
                    tests.append((f'benchmark sweep cancelled {stop_during} keeps completed arms and starts no more',
                                  sweep_arms == (['low'] if stop_during == 'between' else ['low', 'medium'])
                                  and [r['thinking'] for r in stopped_job['arm_results']] == ['low']
                                  and stopped_job['completed_runs'] == 1 and stopped_job['total_runs'] == 3
                                  and not stopped_job['running'] and stopped_job['thinking_current'] is None
                                  and stopped_job['last_result']['reason'] == 'cancelled'))
                finally:
                    sweep_srv.server_close()

            # 5c. Model discovery: empty before scan, mocked POST scan, cached re-diff
            disc_calls = [0]
            def fake_discover():
                disc_calls[0] += 1
                return srv.discover_mod.collect_probes(probes={
                    "pi": (
                        "provider       model          context  max-out  thinking  images\n"
                        "openai-codex   gpt-6-astra    272K     128K     yes       yes\n"
                        "openai-codex   gpt-6.3-astra  272K     128K     yes       yes\n"
                        "openai-codex   gpt-6.4-astra  272K     128K     yes       yes\n"
                        "openai-codex   gpt-6.1-sol    500K     128K     yes       yes\n"
                    ),
                    "omp": "",
                    "agy": {"cache": {"expiresAt": int((fixed_now + 3600) * 1000), "data": [
                        {"id": "gemini-4-carbon-high", "modelProvider": "MODEL_PROVIDER_GOOGLE"},
                        {"id": "claude-opus-5-5-high", "modelProvider": "MODEL_PROVIDER_ANTHROPIC"},
                    ]}, "now": fixed_now},
                    "grok": "",
                    "muse_exists": True,
                })
            srv.discover_fn = fake_discover
            c_d0, d_d0 = http_req(f"{base}/api/agents/discover?refresh=1")
            calls_before = disc_calls[0]
            c_d_csrf, _ = http_req(f"{base}/api/agents/discover", method="POST", body={}, headers={"Origin": "http://evil.example"})
            c_d1, d_d1 = http_req(f"{base}/api/agents/discover", method="POST", body={}, headers={"Origin": base})
            c_d2, d_d2 = http_req(f"{base}/api/agents/discover")
            tests.append((
                "U08: GET/POST /api/agents/discover stays idle until POST scan, enforces Origin, and returns UI schema",
                c_d0 == 200 and d_d0["scanned_at"] is None and d_d0["harnesses"] == [] and calls_before == 0
                and c_d_csrf == 403
                and isinstance(d_d1.get("inactive_pools"), list)
                and c_d1 == 200 and isinstance(d_d1["harnesses"], list) and len(d_d1["harnesses"]) == 5
                and isinstance(d_d1["scanned_at"], (int, float))
                and any(u["agent_id"] == "astra" and u["suggested_model"] == "openai-codex/gpt-6.4-astra" for u in d_d1["upgrades"])
                and any(m["model"] == "gemini-4-carbon" and m["suggested_pool"] == "agy" for m in d_d1["new_models"])
                and any(m["model"] == "claude-opus-5-5" and m["suggested_pool"] == "agy-3p" for m in d_d1["new_models"])
                and c_d2 == 200 and disc_calls[0] == 1 and len(d_d2["upgrades"]) == len(d_d1["upgrades"]),
            ))

            reg_bytes_before_pool_disable = open(reg_path, "rb").read()
            c_dis_csrf, _ = http_req(f"{base}/api/agents/disable-pool", method="POST",
                                     body={"pool": "muse"}, headers={"Origin": "http://evil.example"})
            c_dis, d_dis = http_req(f"{base}/api/agents/disable-pool", method="POST",
                                    body={"pool": "muse"}, headers={"Origin": base})
            disabled_reg = srv.reg_mod.load_registry(reg_path)
            muse_after_disable = [spec for spec in disabled_reg["agents"].values() if spec.get("pool") == "muse"]
            _atomic_write_bytes(reg_path, reg_bytes_before_pool_disable, 0o600)
            tests.append(("POST /api/agents/disable-pool disables only target pool fields safely with CSRF check",
                          c_dis_csrf == 403 and c_dis == 200 and muse_after_disable
                          and all(spec.get("enabled") is False for spec in muse_after_disable)
                          and all(spec.get("route") == "muse" for spec in muse_after_disable)))

            import shutil as _shutil
            orig_reg_before_enable = reg_bytes_before_pool_disable
            reg_before_enable = json.loads(orig_reg_before_enable.decode("utf-8"))
            try:
                c_dis2, _ = http_req(f"{base}/api/agents/disable-pool", method="POST",
                                     body={"pool": "muse"}, headers={"Origin": base})
                c_en_csrf, _ = http_req(f"{base}/api/agents/enable-pool", method="POST",
                                        body={"pool": "muse"}, headers={"Origin": "http://evil.example"})
                c_en_bad, _ = http_req(f"{base}/api/agents/enable-pool", method="POST",
                                       body={"pool": "Bad Pool!"}, headers={"Origin": base})
                c_en_404, _ = http_req(f"{base}/api/agents/enable-pool", method="POST",
                                       body={"pool": "nonexistent-pool"}, headers={"Origin": base})
                muse_still_disabled = all(
                    spec.get("enabled") is False
                    for spec in srv.reg_mod.load_registry(reg_path)["agents"].values()
                    if spec.get("pool") == "muse"
                )

                recheck_calls = []
                def fake_recheck_collect(*, force=False, include_disabled=False):
                    recheck_calls.append({"force": force, "include_disabled": include_disabled})
                    return {"collected_at": fixed_now, "errors": {},
                            "pools": {"muse": {"pool": "muse", "allowance_unavailable": False, "weekly_rem_pct": 50.0}}}

                real_which = _shutil.which
                with patch.object(srv.budget_mod, "collect_snapshot", side_effect=fake_recheck_collect), \
                        patch("shutil.which", side_effect=lambda name: "/usr/bin/muse" if name == "muse" else real_which(name)):
                    c_rc_get, d_rc_get = http_req(f"{base}/api/discover?recheck_disabled=1")
                    calls_after_get = len(recheck_calls)
                    c_rc_csrf, _ = http_req(f"{base}/api/discover", method="POST",
                                            body={"recheck_disabled": True}, headers={"Origin": "http://evil.example"})
                    c_rc_noorigin, _ = http_req(f"{base}/api/agents/discover", method="POST",
                                                body={"recheck_disabled": True})
                    calls_after_csrf = len(recheck_calls)
                    c_rc_post, d_rc_post = http_req(f"{base}/api/discover", method="POST",
                                                    body={"recheck_disabled": True}, headers={"Origin": base})

                c_en, d_en = http_req(f"{base}/api/agents/enable-pool", method="POST",
                                      body={"pool": "muse"}, headers={"Origin": base})
                reg_after_enable = srv.reg_mod.load_registry(reg_path)
                reg_expected_non_muse = {
                    aid: spec for aid, spec in reg_before_enable["agents"].items() if spec.get("pool") != "muse"
                }
                reg_actual_non_muse = {
                    aid: spec for aid, spec in reg_after_enable["agents"].items() if spec.get("pool") != "muse"
                }
                expected_muse = {
                    aid: dict(spec, enabled=True) for aid, spec in reg_before_enable["agents"].items()
                    if spec.get("pool") == "muse"
                }
                actual_muse = {
                    aid: spec for aid, spec in reg_after_enable["agents"].items() if spec.get("pool") == "muse"
                }
            finally:
                _atomic_write_bytes(reg_path, orig_reg_before_enable, 0o600)
                srv.clear_response_cache()

            reactivated_names_get = [r["pool"] for r in d_rc_get.get("reactivated_pools", [])]
            reactivated_names_post = [r["pool"] for r in d_rc_post.get("reactivated_pools", [])]
            tests.append(("POST /api/agents/enable-pool restores only target pool enabled=True preserving fields with CSRF check",
                          c_dis2 == 200 and c_en_csrf == 403 and c_en_bad == 400 and c_en_404 == 404 and muse_still_disabled
                          and c_en == 200 and d_en.get("enabled_count") == len(expected_muse) > 0
                          and actual_muse == expected_muse and reg_actual_non_muse == reg_expected_non_muse))
            tests.append(("GET ?recheck_disabled=1 stays cache-only; Origin-checked POST recheck_disabled runs collect_snapshot(force=True, include_disabled=True)",
                          c_rc_get == 200 and c_rc_post == 200
                          and "muse" in reactivated_names_post
                          and calls_after_get == 0 and calls_after_csrf == 0 and len(recheck_calls) == 1
                          and all(c == {"force": True, "include_disabled": True} for c in recheck_calls)
                          and c_rc_csrf == 403 and c_rc_noorigin == 403))

            orig_wake_fn = getattr(srv.budget_mod, "wake_agy_pool", None)
            wake_calls = []
            def fake_wake(target_pool):
                wake_calls.append(target_pool)
                return {"ok": True, "pool": target_pool, "agent": "test-wake-agent",
                        "weekly_resets_at": fixed_now + 86400, "window_5h_resets_at": fixed_now + 3600,
                        "weekly_rem_pct": 99.0}
            try:
                srv.budget_mod.wake_agy_pool = fake_wake
                c_w_bad, _ = http_req(f"{base}/api/budget/wake", method="POST",
                                      body={"pool": "muse"}, headers={"Origin": base})
                c_w_csrf, _ = http_req(f"{base}/api/budget/wake", method="POST",
                                       body={"pool": "agy"}, headers={"Origin": "http://evil.example"})
                c_w_ok, d_w_ok = http_req(f"{base}/api/budget/wake", method="POST",
                                          body={"pool": "agy"}, headers={"Origin": base})
            finally:
                if orig_wake_fn is None:
                    delattr(srv.budget_mod, "wake_agy_pool")
                else:
                    srv.budget_mod.wake_agy_pool = orig_wake_fn
            tests.append(("POST /api/budget/wake validates pool, enforces CSRF, and returns refreshed budget",
                          c_w_bad == 400 and c_w_csrf == 403 and c_w_ok == 200
                          and d_w_ok.get("weekly_resets_at") == fixed_now + 86400
                          and isinstance(d_w_ok.get("budget"), dict) and wake_calls == ["agy"]))

            # 6. Worker kill rejects unknown arbitrary PIDs safely
            c_k, _ = http_req(f"{base}/api/workers/kill", method="POST", body={"runner_pid": 999999}, headers={"Origin": base})
            tests.append(("POST /api/workers/kill rejects unknown PID with HTTP 404", c_k == 404))

            # 6b. Fresh native snapshots stay running; old ones age out without becoming killable.
            native_snap = os.path.join(wdir, "native-child-9.json")
            _atomic_write_json(native_snap, {
                "id": "native-child-9", "run_id": "native-child-9", "adapter": "agy-native",
                "backend": "agy-native", "kind": "native", "native_kind": "subagent",
                "killable": False, "runner_pid": None, "pid": None, "model": "gemini-4-carbon",
                "thinking": "high", "state": "running", "started_at": fixed_now - 30,
                "updated_at": fixed_now - 1, "tokens": 777, "cost_api_eq": 0.0042,
                "task": "Native overview child", "workspace": "/tmp", "steps": [], "step_count": 0,
            })
            try:
                native_items = [w for w in _read_workers(now=fixed_now) if w.get("id") == "native-child-9"]
                tests.append(("native snapshot with null PIDs stays running and unkillable in overview",
                              len(native_items) == 1 and native_items[0]["state"] == "running"
                              and native_items[0]["killable"] is False
                              and native_items[0]["runner_pid"] is None and native_items[0]["pid"] is None
                              and native_items[0]["tokens"] == 777 and native_items[0]["cost_api_eq"] == 0.0042
                              and native_items[0]["model"] == "gemini-4-carbon"
                              and native_items[0]["thinking"] == "high"
                              and native_items[0]["native_kind"] == "subagent"))
                aged_native = []
                for age in (60, 7200, 7201):
                    _atomic_write_json(native_snap, dict(
                        id="native-child-9", kind="native", state="running", killable=True,
                        runner_pid=4242, pid=4242, started_at=fixed_now - 8000, updated_at=fixed_now - age))
                    aged_native.append(next(w for w in _read_workers(now=fixed_now)
                                            if w.get("id") == "native-child-9"))
                tests.append(("native snapshots become stale only after two hours and remain unkillable without deletion",
                              [w["state"] for w in aged_native] == ["running", "running", "stale"]
                              and all(w["killable"] is False and w["runner_pid"] is None and w["pid"] is None
                                      for w in aged_native)
                              and os.path.exists(native_snap)))
            finally:
                try:
                    os.unlink(native_snap)
                except OSError:
                    pass

            # 6c. Forged numeric snapshots carrying native markers are rejected with zero os.kill calls.
            forged_ok = True
            forged_paths = []
            try:
                for forged_pid, marker in ((515152, {"kind": "native"}),
                                           (515153, {"adapter": "agy-native"}),
                                           (515154, {"killable": False})):
                    forged_path = os.path.join(wdir, f"{forged_pid}.json")
                    forged_paths.append(forged_path)
                    _atomic_write_json(forged_path, dict(
                        {"runner_pid": forged_pid, "pid": forged_pid, "state": "running",
                         "started_at": fixed_now - 5, "updated_at": fixed_now - 1}, **marker))
                    with patch("os.kill") as forged_kill:
                        c_forged, _ = http_req(f"{base}/api/workers/kill", method="POST",
                                               body={"runner_pid": forged_pid}, headers={"Origin": base})
                    forged_ok = forged_ok and c_forged in (400, 403) and not forged_kill.called
                with patch("os.kill") as forged_kill:
                    c_bool, _ = http_req(f"{base}/api/workers/kill", method="POST",
                                         body={"runner_pid": True}, headers={"Origin": base})
                    c_small, _ = http_req(f"{base}/api/workers/kill", method="POST",
                                          body={"runner_pid": 1}, headers={"Origin": base})
                forged_ok = forged_ok and c_bool == 400 and c_small == 400 and not forged_kill.called
                link_path = os.path.join(wdir, "515155.json")
                forged_paths.append(link_path)
                try:
                    os.symlink(forged_paths[0], link_path)
                    with patch("os.kill") as forged_kill:
                        c_link, _ = http_req(f"{base}/api/workers/kill", method="POST",
                                             body={"runner_pid": 515155}, headers={"Origin": base})
                    forged_ok = forged_ok and c_link in (400, 403) and not forged_kill.called
                except (OSError, NotImplementedError):
                    pass
            finally:
                for forged_path in forged_paths:
                    try:
                        os.unlink(forged_path)
                    except OSError:
                        pass
            tests.append(("forged native/killable=false snapshots are rejected by kill handler with zero os.kill calls",
                          forged_ok))

            # 6c2. Minimal legacy, every forged native marker, and recycled-PID
            # snapshots are all fail-closed (403, zero os.kill calls).
            strict_ok = True
            strict_paths = []
            try:
                strict_cases = [
                    (515160, {"runner_pid": 515160, "state": "running"}),
                    (515161, {"runner_pid": 515161, "state": "running", "kind": "external", "killable": True, "backend": "agy-native"}),
                    (515162, {"runner_pid": 515162, "state": "running", "kind": "external", "killable": True, "telemetry_only": True}),
                    (515163, {"runner_pid": 515163, "state": "running", "kind": "external", "killable": True, "native_kind": "subagent"}),
                    (515164, {"runner_pid": 515164, "state": "running", "kind": "external", "killable": True, "id": "native-x"}),
                    (515165, {"runner_pid": 515165, "state": "running", "kind": "external", "killable": True, "run_id": "native-x"}),
                    (515166, {"runner_pid": 515166, "state": "running", "kind": "external", "killable": True, "adapter": "agy-native"}),
                ]
                for strict_pid, strict_rec in strict_cases:
                    strict_path = os.path.join(wdir, f"{strict_pid}.json")
                    strict_paths.append(strict_path)
                    _atomic_write_json(strict_path, dict(strict_rec, pid=strict_pid,
                                                         started_at=fixed_now - 5, updated_at=fixed_now - 1))
                    with patch("os.kill") as strict_kill, \
                            patch.dict(globals(), {"_verify_external_runner_process": Mock(return_value=True)}):
                        c_strict, _ = http_req(f"{base}/api/workers/kill", method="POST",
                                               body={"runner_pid": strict_pid}, headers={"Origin": base})
                    strict_ok = strict_ok and c_strict == 403 and not strict_kill.called
                # Recycled PID: valid external snapshot, but live process is unrelated/host.
                recycled_path = os.path.join(wdir, "515167.json")
                strict_paths.append(recycled_path)
                _atomic_write_json(recycled_path, {"runner_pid": 515167, "pid": 515167, "state": "running",
                                                   "kind": "external", "killable": True,
                                                   "started_at": fixed_now - 5, "updated_at": fixed_now - 1})
                with patch("os.kill") as strict_kill, \
                        patch.dict(globals(), {"_verify_external_runner_process": Mock(return_value=False)}):
                    c_recycled, _ = http_req(f"{base}/api/workers/kill", method="POST",
                                             body={"runner_pid": 515167}, headers={"Origin": base})
                strict_ok = strict_ok and c_recycled == 403 and not strict_kill.called
            finally:
                for strict_path in strict_paths:
                    try:
                        os.unlink(strict_path)
                    except OSError:
                        pass
            tests.append(("minimal/forged-native/recycled-PID snapshots are rejected by kill handler with 403 and zero os.kill calls",
                          strict_ok))

            windows_pid = 515201
            windows_path = os.path.join(wdir, f"{windows_pid}.json")
            try:
                for case, saved_token, live_identity, expected in (
                        ("matching token", "win32:123", (True, "win32:123"), 200),
                        ("missing token", None, (True, "win32:123"), 403),
                        ("empty token", "", (True, "win32:123"), 403),
                        ("recycled PID", "win32:123", (True, "win32:456"), 403),
                        ("dead PID", "win32:123", (False, None), 403),
                        ("unavailable identity", "win32:123", (True, None), 403)):
                    windows_rec = dict(runner_pid=windows_pid, pid=windows_pid, state="running",
                                       kind="external", killable=True)
                    if saved_token is not None:
                        windows_rec["process_start_token"] = saved_token
                    _atomic_write_json(windows_path, windows_rec)
                    with patch.object(fleet_compat, "IS_WINDOWS", True), \
                            patch.object(fleet_compat, "process_identity", return_value=live_identity), \
                            patch.object(fleet_compat, "kill_process_group") as tree_kill, \
                            patch("os.kill", side_effect=AssertionError("Windows must not signal directly")), \
                            patch("subprocess.run", side_effect=AssertionError("Windows must not run ps")):
                        status, _ = http_req(f"{base}/api/workers/kill", method="POST",
                                             body={"runner_pid": windows_pid}, headers={"Origin": base})
                    tests.append(("Windows worker stop: " + case,
                                  status == expected and (tree_kill.call_args == ((windows_pid,), {"force": True})
                                                          if expected == 200 else not tree_kill.called)))
            finally:
                os.unlink(windows_path)

            # Exercise the original POSIX ps verifier on every host.
            def verify_posix_runner(pid, rec):
                with patch.object(fleet_compat, "IS_WINDOWS", False):
                    return _verify_external_runner_process(pid, rec)

            # P0-1: _verify_external_runner_process is exercised directly here;
            # only subprocess.run (the ps call) is mocked, never the verifier.
            verify_uid = fleet_compat.current_uid() or 0
            verify_pid = 515200
            verify_script = os.path.join(SCRIPT_DIR, "agent-stream.py")
            verify_lstart = time.strftime("%a %b %d %H:%M:%S %Y", time.localtime(fixed_now))
            verify_rec = {"runner_pid": verify_pid, "pid": verify_pid, "state": "running",
                          "kind": "external", "killable": True, "runner_script": verify_script,
                          "runner_started_at": fixed_now, "started_at": fixed_now}

            def _fake_ps(stdout_text):
                return Mock(return_value=Mock(returncode=0, stdout=stdout_text))

            genuine_cmd = f"{verify_uid} {verify_lstart} {shlex.quote(sys.executable)} {shlex.quote(verify_script)} --backend codex -- run task"
            with patch("subprocess.run", _fake_ps(genuine_cmd)):
                verify_genuine = verify_posix_runner(verify_pid, dict(verify_rec))
            direct_cmd = f"{verify_uid} {verify_lstart} {shlex.quote(verify_script)} --backend claude -- run task"
            with patch("subprocess.run", _fake_ps(direct_cmd)):
                verify_direct = verify_posix_runner(verify_pid, dict(verify_rec))
            # Recorded start may itself be an lstart string (as agent-stream now writes).
            with patch("subprocess.run", _fake_ps(genuine_cmd)):
                verify_lstart_rec = verify_posix_runner(
                    verify_pid, dict(verify_rec, runner_started_at=verify_lstart))
            tests.append(("_verify_external_runner_process accepts exact argv+lstart via mocked ps",
                          verify_genuine is True and verify_direct is True and verify_lstart_rec is True))
            recycled_cmd = f"{verify_uid} {verify_lstart} /usr/local/bin/agy --prompt please-use-codex-and-agent-stream.py-for-this"
            with patch("subprocess.run", _fake_ps(recycled_cmd)):
                verify_recycled = verify_posix_runner(verify_pid, dict(verify_rec))
            unrelated_cmd = f"{verify_uid} {verify_lstart} {sys.executable} /tmp/unrelated.py codex agent-stream.py"
            with patch("subprocess.run", _fake_ps(unrelated_cmd)):
                verify_unrelated = verify_posix_runner(verify_pid, dict(verify_rec))
            tests.append(("_verify_external_runner_process rejects recycled PID with codex only in prompt/unrelated args",
                          verify_recycled is False and verify_unrelated is False))
            stale_lstart = time.strftime("%a %b %d %H:%M:%S %Y", time.localtime(fixed_now + 3600))
            stale_cmd = f"{verify_uid} {stale_lstart} {shlex.quote(sys.executable)} {shlex.quote(verify_script)} --backend codex -- run task"
            with patch("subprocess.run", _fake_ps(stale_cmd)):
                verify_stale = verify_posix_runner(verify_pid, dict(verify_rec))
            early_lstart = time.strftime("%a %b %d %H:%M:%S %Y", time.localtime(fixed_now - 3600))
            early_cmd = f"{verify_uid} {early_lstart} {shlex.quote(sys.executable)} {shlex.quote(verify_script)} --backend codex -- run task"
            with patch("subprocess.run", _fake_ps(early_cmd)):
                verify_early = verify_posix_runner(verify_pid, dict(verify_rec))
            tests.append(("_verify_external_runner_process rejects mismatched lstart (recycled PID)",
                          verify_stale is False and verify_early is False))
            missing_ok = True
            for missing_rec in (
                    {k: v for k, v in verify_rec.items() if k != "runner_script"},
                    dict(verify_rec, runner_script=""),
                    {k: v for k, v in verify_rec.items() if k not in ("runner_started_at", "started_at")},
                    {k: v for k, v in verify_rec.items() if k != "runner_pid"},
                    dict(verify_rec, runner_pid=verify_pid + 1)):
                with patch("subprocess.run", _fake_ps(genuine_cmd)):
                    missing_ok = missing_ok and verify_posix_runner(verify_pid, missing_rec) is False
            wrong_uid_cmd = f"{verify_uid + 1} {verify_lstart} {shlex.quote(sys.executable)} {shlex.quote(verify_script)} --backend codex -- run task"
            with patch("subprocess.run", _fake_ps(wrong_uid_cmd)):
                verify_wrong_uid = verify_posix_runner(verify_pid, dict(verify_rec))
            tests.append(("_verify_external_runner_process fails closed on missing identity metadata and wrong uid",
                          missing_ok is True and (fleet_compat.IS_WINDOWS or verify_wrong_uid is False)))

            # 6d. The panel serve singleton lock blocks a second holder on the
            # same state dir while allowing isolated state dirs.
            lock_dir_a = os.path.join(td, "panel-lock-a")
            lock_dir_b = os.path.join(td, "panel-lock-b")
            held_fds = []
            try:
                with patch.dict(os.environ, {"AGY_FLEET_PANEL_DIR": lock_dir_a}):
                    fd_a, ok_a = _try_acquire_serve_lock()
                    fd_a2, ok_a2 = _try_acquire_serve_lock()
                with patch.dict(os.environ, {"AGY_FLEET_PANEL_DIR": lock_dir_b}):
                    fd_b, ok_b = _try_acquire_serve_lock()
                for fd in (fd_a, fd_b):
                    if fd is not None:
                        held_fds.append(fd)
                singleton_ok = bool(ok_a and fd_a is not None and not ok_a2 and fd_a2 is None
                                    and ok_b and fd_b is not None)
                for fd in held_fds:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_UN)
                    except Exception:
                        pass
                    os.close(fd)
                held_fds = []
                with patch.dict(os.environ, {"AGY_FLEET_PANEL_DIR": lock_dir_a}):
                    fd_a3, ok_a3 = _try_acquire_serve_lock()
                singleton_ok = singleton_ok and ok_a3 and fd_a3 is not None
                if fd_a3 is not None:
                    held_fds.append(fd_a3)
            finally:
                for fd in held_fds:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_UN)
                    except Exception:
                        pass
                    try:
                        os.close(fd)
                    except OSError:
                        pass
            tests.append(("singleton panel-serve.lock blocks a second serve on the same state dir and allows isolated dirs",
                          singleton_ok))

            # 6e. Bounded serve-lock release wait: free lock passes, held lock times out, released lock passes.
            lock_wait_ok = False
            held_fd = None
            try:
                with patch.dict(os.environ, {"AGY_FLEET_PANEL_DIR": lock_dir_a}):
                    free_ok = _wait_for_serve_lock_release(timeout_s=0.5)
                    held_fd, held_ok = _try_acquire_serve_lock()
                    held_wait_ok = held_ok and not _wait_for_serve_lock_release(timeout_s=0.2)
                    if held_fd is not None:
                        try:
                            fcntl.flock(held_fd, fcntl.LOCK_UN)
                        except Exception:
                            pass
                        os.close(held_fd)
                        held_fd = None
                    released_ok = _wait_for_serve_lock_release(timeout_s=0.5)
                lock_wait_ok = bool(free_ok and held_wait_ok and released_ok)
            finally:
                if held_fd is not None:
                    try:
                        os.close(held_fd)
                    except OSError:
                        pass
            tests.append(("bounded panel-serve.lock release wait succeeds when free/released and times out when held",
                          lock_wait_ok))

            # 7. Pick endpoint obeys active /gate only
            c_pk, d_pk = http_req(f"{base}/api/budget/pick?agents=k3,sol")
            tests.append((
                "GET /api/budget/pick returns kimi candidate with scoring_model and formula breakdown",
                c_pk == 200 and [r["agent_id"] for r in d_pk["ranked"]] == ["k3"]
                and bool(d_pk.get("scoring_model", {}).get("rules"))
                and bool(d_pk["ranked"][0].get("breakdown", {}).get("formula_expr")),
            ))
            # 7b. /api/candidates is a pure cache read of the universal candidate view.
            calls_before_cand = len(calls)
            with patch.object(srv.budget_mod, "collect_live_snapshot",
                              side_effect=AssertionError("collectors forbidden")) as cand_collectors:
                c_cand, d_cand = http_req(f"{base}/api/candidates?conv_id=conv-test")
                c_cand0, d_cand0 = http_req(f"{base}/api/candidates")
            tests.append((
                "GET /api/candidates returns pools/expiring/cooled/eligible_workers from cache with zero collector calls",
                c_cand == 200 and c_cand0 == 200 and d_cand.get("ok") is True and d_cand0.get("ok") is True
                and all(key in d_cand for key in ("pools", "expiring_pools", "cooled_pools", "eligible_workers"))
                and len(calls) == calls_before_cand and cand_collectors.call_count == 0,
            ))
            # 7c. GET /api/candidates (and /api/budget/pick) are strictly read-only: expired focus entries are
            # dropped in memory only; english-gate.json stays byte-for-byte and mtime identical.
            with open(cfg_path, "rb") as gf:
                gate_bytes_saved = gf.read()
            try:
                _atomic_write_json(cfg_path, {
                    "only_agents": {"agents": ["claude"], "expires_at": fixed_now - 60},
                    "session_only": {
                        "conv-exp": {"agents": ["muse"], "expires_at": fixed_now - 60},
                        "conv-live": {"agents": ["kimi"], "expires_at": fixed_now + 3600},
                    },
                })
                os.utime(cfg_path, ns=(1_600_000_000_000_000_000, 1_600_000_000_000_000_000))
                with open(cfg_path, "rb") as gf:
                    gate_bytes_before = gf.read()
                gate_mtime_before = os.stat(cfg_path).st_mtime_ns
                c_live, d_live = http_req(f"{base}/api/candidates?conv_id=conv-live")
                c_exp, d_exp = http_req(f"{base}/api/candidates?conv_id=conv-exp")
                c_glob, d_glob = http_req(f"{base}/api/candidates")
                c_pk_ro, d_pk_ro = http_req(f"{base}/api/budget/pick?agents=k3")
                with open(cfg_path, "rb") as gf:
                    gate_bytes_after = gf.read()
                gate_mtime_after = os.stat(cfg_path).st_mtime_ns
                live_focus = d_live.get("focus_pool")
                tests.append((
                    "GET /api/candidates reports the live session focus, ignores expired session/global focus, and never rewrites english-gate.json",
                    c_live == 200 and c_exp == 200 and c_glob == 200 and c_pk_ro == 200 and d_pk_ro.get("ok") is True
                    and ((isinstance(live_focus, list) and live_focus[0] == "session" and live_focus[1] == ["kimi"])
                         or (isinstance(live_focus, dict) and live_focus.get("scope") == "session" and live_focus.get("agents") == ["kimi"]))
                    and d_exp.get("focus_pool") is None and d_glob.get("focus_pool") is None
                    and gate_bytes_after == gate_bytes_before and gate_mtime_after == gate_mtime_before,
                ))
            finally:
                with open(cfg_path, "wb") as gf:
                    gf.write(gate_bytes_saved)

            # 7d. GET /api/overview is strictly read-only for gate config: expired session locks are
            # dropped in memory via load_config(persist=False); english-gate.json stays untouched.
            with open(cfg_path, "rb") as gf:
                gate_bytes_saved_ov = gf.read()
            try:
                _atomic_write_json(cfg_path, {
                    "only_agents": {"agents": ["claude"], "expires_at": fixed_now - 60},
                    "session_only": {
                        "conv-exp": {"agents": ["muse"], "expires_at": fixed_now - 60},
                        "conv-live": {"agents": ["kimi"], "expires_at": fixed_now + 3600},
                    },
                })
                os.utime(cfg_path, ns=(1_600_000_000_000_000_000, 1_600_000_000_000_000_000))
                with open(cfg_path, "rb") as gf:
                    gate_bytes_before_ov = gf.read()
                gate_mtime_before_ov = os.stat(cfg_path).st_mtime_ns
                c_ov_ro, d_ov_ro = http_req(f"{base}/api/overview")
                with open(cfg_path, "rb") as gf:
                    gate_bytes_after_ov = gf.read()
                gate_mtime_after_ov = os.stat(cfg_path).st_mtime_ns
                tests.append((
                    "GET /api/overview drops expired session locks in memory only and never rewrites english-gate.json",
                    c_ov_ro == 200
                    and [lock["conv_id"] for lock in d_ov_ro["gate"]["session_locks"]] == ["conv-live"]
                    and d_ov_ro["gate"]["active_focus"] is None
                    and d_ov_ro["gate"]["config"]["session_only"] == {"conv-live": {"agents": ["kimi"], "expires_at": fixed_now + 3600}}
                    and gate_bytes_after_ov == gate_bytes_before_ov and gate_mtime_after_ov == gate_mtime_before_ov,
                ))
            finally:
                with open(cfg_path, "wb") as gf:
                    gf.write(gate_bytes_saved_ov)

            # 7e. Transport: gzip, validators, and the revision-keyed single-flight response cache.
            gz_hdr = {"Accept-Encoding": "br, gzip;q=0.8, deflate"}
            gz_ok = []
            for gz_path in ("/api/routing", "/api/overview", "/", "/static/panel.js", "/static/panel.css"):
                c_id, h_id, b_id = wire_req(base + gz_path)
                c_gz, h_gz, b_gz = wire_req(base + gz_path, headers=gz_hdr)
                gz_ok.append(c_id == c_gz == 200 and "Content-Encoding" not in h_id
                             and h_gz.get("Content-Encoding") == "gzip"
                             and h_id.get("Vary") == h_gz.get("Vary") == "Accept-Encoding"
                             and int(h_id["Content-Length"]) == len(b_id) >= GZIP_MIN_BYTES
                             and int(h_gz["Content-Length"]) == len(b_gz) < len(b_id)
                             and gzip.decompress(b_gz) == b_id)
            tests.append(("gzip replies carry Content-Encoding, Vary and exact compressed Content-Length", all(gz_ok)))
            c_tiny, h_tiny, b_tiny = wire_req(base + "/api/health", headers=gz_hdr)
            refused = [wire_req(base + "/api/routing", headers={"Accept-Encoding": value})[1]
                       for value in ("gzip;q=0", "gzip; Q=0.000", "identity", "br", "")]
            tests.append(("tiny replies and clients refusing gzip stay uncompressed",
                          c_tiny == 200 and len(b_tiny) < GZIP_MIN_BYTES and "Content-Encoding" not in h_tiny
                          and json.loads(b_tiny)["app"] == APP_ID
                          and all("Content-Encoding" not in h for h in refused)))

            etag_ok = []
            for asset in ("/", "/index.html", "/static/panel.js", "/static/panel.css"):
                _, h_full, b_full = wire_req(base + asset)
                tag = h_full.get("ETag", "")
                fresh = [wire_req(base + asset, headers={"If-None-Match": value, **gz_hdr})
                         for value in (tag, tag[2:], '"other", ' + tag, "*")]
                c_diff, _, b_diff = wire_req(base + asset, headers={"If-None-Match": 'W/"other"'})
                etag_ok.append(tag.startswith('W/"') and h_full["Cache-Control"] == "no-cache" and b_full
                               and all(c == 304 and b == b"" and h["ETag"] == tag and h["Cache-Control"] == "no-cache"
                                       for c, h, b in fresh)
                               and c_diff == 200 and b_diff == b_full)
            tests.append(("static assets and panel HTML revalidate with ETag and 304 Not Modified", all(etag_ok)))
            with patch.dict(os.environ, {"FLEET_APP_NAME": "Etag Brand"}):
                c_brand, _, b_brand = wire_req(base + "/", headers={"If-None-Match": wire_req(base + "/")[1]["ETag"]})
            c_rebrand, _, b_rebrand = wire_req(base + "/", headers={"If-None-Match": 'W/"stale"'})
            with patch.dict(os.environ, {"FLEET_APP_NAME": "Etag Brand"}):
                brand_tag = wire_req(base + "/")[1]["ETag"]
            asset_root = os.path.join(td, "etag-root")
            os.makedirs(os.path.join(asset_root, "static"))
            asset_file = os.path.join(asset_root, "static", "panel.js")
            with patch(__name__ + ".PLUGIN_ROOT", asset_root):
                with open(asset_file, "w", encoding="utf-8") as stream:
                    stream.write("let v = 1;")
                os.utime(asset_file, ns=(10**18, 10**18))
                old_tag = wire_req(base + "/static/panel.js")[1]["ETag"]
                with open(asset_file, "w", encoding="utf-8") as stream:
                    stream.write("let v = 2;")
                os.utime(asset_file, ns=(10**18 + 1000, 10**18 + 1000))
                c_edit, h_edit, b_edit = wire_req(base + "/static/panel.js", headers={"If-None-Match": old_tag})
            tests.append(("ETags change immediately with file edits and with the rendered brand",
                          c_brand == 304 and b_brand == b"" and c_rebrand == 200 and b"Etag Brand" not in b_rebrand
                          and brand_tag != wire_req(base + "/")[1]["ETag"]
                          and c_edit == 200 and b_edit == b"let v = 2;" and h_edit["ETag"] != old_tag))

            cache_targets = (
                ("/api/routing", srv.routing_mod, "evaluate_routing"),
                ("/api/routing/preview", srv.routing_mod, "evaluate_routing"),
                ("/api/routing/ladder", srv.routing_mod, "build_dispatch_ladder"),
                ("/api/usage", srv.budget_mod, "build_usage_report"),
                ("/api/overview", sys.modules[__name__], "build_overview"),
            )
            ledger_file = srv.budget_mod._ledger_path()
            ledger_saved = None
            if os.path.isfile(ledger_file):
                with open(ledger_file, "rb") as stream:
                    ledger_saved = stream.read()
            files_saved = {}
            for state_file in (cfg_path, routing_path):
                files_saved[state_file] = None
                if os.path.isfile(state_file):
                    with open(state_file, "rb") as stream:
                        files_saved[state_file] = stream.read()
            auto_saved, srv.auto_refresh = srv.auto_refresh, False
            try:
                for target, owner, func in cache_targets:
                    ttl = OVERVIEW_TTL_SEC if target == "/api/overview" else RESPONSE_TTL_SEC
                    srv.clear_response_cache()
                    clock.return_value = fixed_now
                    with patch.object(owner, func, wraps=getattr(owner, func)) as computed, \
                            patch.object(srv.budget_mod, "_sanitize_telemetry",
                                         wraps=srv.budget_mod._sanitize_telemetry) as sanitized:
                        first = wire_req(base + target)
                        sanitized.reset_mock()
                        repeats = [wire_req(base + target) for _ in range(3)]
                        after_repeats, sanitized_big = computed.call_count, sum(
                            len(c.args) == 1 and isinstance(c.args[0], dict) and "ok" in c.args[0]
                            for c in sanitized.call_args_list)
                        clock.return_value = fixed_now + ttl - 0.1
                        wire_req(base + target)
                        before_expiry = computed.call_count
                        clock.return_value = fixed_now + ttl
                        wire_req(base + target)
                        after_expiry = computed.call_count
                        with open(ledger_file, "ab") as stream:
                            stream.write(b"\n")
                        wire_req(base + target)
                        after_write = computed.call_count
                    tests.append((f"GET {target} reuses serialized bytes until its TTL or the data revision changes",
                                  first[0] == 200 and all(r[0] == 200 and r[2] == first[2] for r in repeats)
                                  and after_repeats == before_expiry == 1 and sanitized_big == 0
                                  and after_expiry == 2 and after_write == 3))
                clock.return_value = fixed_now
                srv.clear_response_cache()
                with patch.object(srv.routing_mod, "evaluate_routing",
                                  wraps=srv.routing_mod.evaluate_routing) as computed:
                    variants = ["", "?simulate_no_burn=1", "?complexity_tier=L2", "?conv_id=cache-a", "?conv_id=cache-b"]
                    for _ in range(2):
                        for query in variants + ["?complexity_tier=all", "?simulate_no_burn=0"]:
                            wire_req(base + "/api/routing" + query)
                    distinct = computed.call_count
                    with patch.object(srv, "get_live_fx", return_value={"rate": 9.0, "source": "moved"}):
                        moved = http_req(base + "/api/routing")[1]
                tests.append(("response cache separates every query parameter and FX rate but shares equivalent ones",
                              distinct == len(variants) and moved["economics"]["fx_spot_rate"] == 9.0))

                srv.clear_response_cache()
                shared_overview = json.loads(srv.overview_body().raw)
                _, viewer_ov = http_req(base + "/api/overview")
                worker_file = os.path.join(wdir, "cache-probe.json")
                try:
                    _atomic_write_json(worker_file, {"state": "done", "kind": "external", "label": "cache-probe"})
                    _, worker_ov = http_req(base + "/api/overview")
                finally:
                    os.unlink(worker_file)
                tests.append(("overview shares only viewer-independent bytes and reflects worker writes at once",
                              not {"viewer", "lan"} & set(shared_overview) and viewer_ov["viewer"]["trusted_local"] is True
                              and "pairing" in viewer_ov["lan"]
                              and {k: v for k, v in viewer_ov.items() if k not in ("viewer", "lan")} == shared_overview
                              and any(w.get("label") == "cache-probe" for w in worker_ov["workers"])
                              and not any(w.get("label") == "cache-probe" for w in viewer_ov["workers"])))

                # Another process reserving quota must show up without waiting for the overview TTL.
                kimi_before = next(r for r in viewer_ov["budget"]["rows"] if r["pool"] == "kimi")
                holder = {"canonical_pool_id": "kimi", "pool": "kimi", "agent_id": "k3", "state": "active",
                          "created_at": clock.return_value, "usage_known": True,
                          "estimated_window_usage": {"wk_pct": 7.0, "h5_pct": 11.0}}
                reservations_file = os.path.join(bdir, "reservations.json")
                try:
                    with patch.object(srv.budget_mod, "_reservation_release_reason", return_value=None):
                        _atomic_write_json(reservations_file, {"version": 1, "reservations": {"probe": holder}})
                        _, reserved_ov = http_req(base + "/api/overview")
                finally:
                    os.unlink(reservations_file)
                kimi_held = next(r for r in reserved_ov["budget"]["rows"] if r["pool"] == "kimi")
                tests.append(("overview reports reservation-adjusted remaining quota next to the provider reading",
                              kimi_before["reserved_wk_pct"] == 0.0 and kimi_held["reserved_wk_pct"] == 7.0
                              and kimi_held["weekly_rem_pct"] == kimi_before["weekly_rem_pct"]
                              and kimi_held["weekly_eff_rem_pct"] == kimi_before["weekly_rem_pct"] - 7.0
                              and kimi_held["window_5h_eff_rem_pct"] == kimi_before["window_5h_rem_pct"] - 11.0
                              and kimi_held["in_flight_pool_count"] == 1))

                # A frozen revision proves the explicit clear, not the file stat, exposes each edit.
                with patch(__name__ + "._data_revision", return_value=()):
                    srv.clear_response_cache()
                    _, gate_before = http_req(base + "/api/overview")
                    http_req(base + "/api/gate", "POST", {"action": "set_only", "agents": ["muse"], "duration": "24h"},
                             {"Origin": base})
                    _, gate_after = http_req(base + "/api/overview")
                    routing_before = http_req(base + "/api/routing")[1]
                    ladder_before = http_req(base + "/api/routing/ladder")[1]
                    denied_aid = ladder_before["agents"][0]["agent_id"]
                    c_config, _ = http_req(base + "/api/routing/config", "POST", {
                        "live_engine": "expected_loss",
                        "deny_agents": [*routing_before["policy"]["deny_agents"], denied_aid]}, {"Origin": base})
                    routing_after = http_req(base + "/api/routing")[1]
                    ladder_after = http_req(base + "/api/routing/ladder")[1]
                    kept = len(srv.response_cache._entries)
                    http_req(base + "/api/routing/preview", "POST", {"policy": {"deny_agents": []}}, {"Origin": base})
                    http_req(base + "/api/routing/config", "POST", {}, {"Origin": "https://evil.example"})
                    kept_after_reads = len(srv.response_cache._entries)
                    cleared = []
                    for method, target, body in (
                            ("POST", "/api/budget/refresh", {}), ("POST", "/api/fx/refresh", {}),
                            ("POST", "/api/outcomes", {"run_id": "missing", "label": "clean"}),
                            ("PUT", "/api/agents/k3", {"id": "mismatch"}), ("DELETE", "/api/agents/cache-missing", None),
                            ("DELETE", "/api/routing/roles/cache-missing", None)):
                        wire_req(base + "/api/routing")
                        warm_entries = len(srv.response_cache._entries)
                        wire_req(base + target, method, body, {"Origin": base})
                        cleared.append(warm_entries > 0 and not srv.response_cache._entries)
                tests.append(("mutating endpoints clear the response cache before replying",
                              (gate_before["gate"]["active_focus"] or {}).get("agents") != ["muse"]
                              and gate_after["gate"]["active_focus"]["agents"] == ["muse"]
                              and c_config == 200 and denied_aid not in routing_before["policy"]["deny_agents"]
                              and denied_aid in routing_after["policy"]["deny_agents"]
                              and denied_aid not in {a["agent_id"] for a in ladder_after["agents"]}
                              # Saving a legacy engine preference never switches the authoritative ranker.
                              and routing_after["live_engine"] == ladder_after["live_engine"] == "expected_cost"
                              and len(cleared) == 6 and all(cleared)))
                tests.append(("draft previews and rejected cross-origin writes keep the response cache warm",
                              kept_after_reads == kept > 0))
            finally:
                srv.auto_refresh = auto_saved
                clock.return_value = fixed_now
                for state_file, saved_bytes in {**files_saved, ledger_file: ledger_saved}.items():
                    if saved_bytes is not None:
                        with open(state_file, "wb") as stream:
                            stream.write(saved_bytes)
                    elif os.path.exists(state_file):
                        os.unlink(state_file)
                srv.clear_response_cache()

            # Single flight: followers are observed waiting before the leader is released.
            def run_flight(cache, compute, followers=3, before_release=None):
                entered, gate_open, waiting = threading.Event(), threading.Event(), threading.Semaphore(0)
                results = []

                def leader_compute():
                    entered.set()
                    assert gate_open.wait(5), "flight leader was not released"
                    return compute()

                def request(fn):
                    try:
                        results.append(cache.get("k", 60.0, fn))
                    except Exception as exc:
                        results.append(exc)

                threads = [threading.Thread(target=request, args=(leader_compute,))]
                threads[0].start()
                assert entered.wait(5), "flight leader never started"
                done = cache._flights["k"].done
                real_wait = done.wait

                def observed_wait(timeout=None):
                    waiting.release()
                    return real_wait(timeout)

                done.wait = observed_wait
                extra_calls = []
                for _ in range(followers):
                    threads.append(threading.Thread(target=request, args=(lambda: extra_calls.append(1) or b"dup",)))
                    threads[-1].start()
                joined = all(waiting.acquire(timeout=5) for _ in range(followers))
                if before_release:
                    before_release()
                gate_open.set()
                for thread in threads:
                    thread.join(5)
                return joined and not extra_calls, results

            flight_cache = _ResponseCache(max_entries=2)
            waited, shared_bodies = run_flight(flight_cache, lambda: b"payload")
            hit = flight_cache.get("k", 60.0, lambda: b"recomputed")
            tests.append(("concurrent requests for one uncached key share a single computation",
                          waited and len(shared_bodies) == 4 and all(b is hit for b in shared_bodies)
                          and hit.raw == b"payload" and not flight_cache._flights))
            flight_cache.clear()

            def flight_failure():
                raise ValueError("bad draft")

            waited, failures = run_flight(flight_cache, flight_failure)
            tests.append(("a failed shared computation reaches every waiter and is never cached",
                          waited and len(failures) == 4 and all(isinstance(e, ValueError) for e in failures)
                          and flight_cache.get("k", 60.0, lambda: b"recovered").raw == b"recovered"))
            flight_cache.clear()
            during = []

            def clear_mid_flight():
                flight_cache.clear()
                during.append(flight_cache.get("k", 60.0, lambda: b"post-write").raw)

            waited, stale_bodies = run_flight(flight_cache, lambda: b"pre-write", before_release=clear_mid_flight)
            tests.append(("invalidation during a computation prevents its pre-write result from being cached",
                          waited and all(b.raw == b"pre-write" for b in stale_bodies) and during == [b"post-write"]
                          and flight_cache.get("k", 60.0, lambda: b"wrong").raw == b"post-write"))
            for extra_key in ("a", "b", "c"):
                flight_cache.get(extra_key, 60.0, lambda: b"x")
            clock.return_value = fixed_now - 5
            backwards = flight_cache.get("c", 60.0, lambda: b"y").raw
            clock.return_value = fixed_now
            tests.append(("response cache stays bounded and treats a backwards clock as expired",
                          len(flight_cache._entries) <= 2 and backwards == b"y"))

            # 7f. Routing keeps its history-derived spend fresh without any /api/heatmap traffic.
            hist_dir = os.path.join(td, "history-budget")
            os.makedirs(hist_dir)
            hist_srv = FleetHTTPServer(("127.0.0.1", DEFAULT_PORT), FleetHandler, bind_and_activate=False,
                                       auto_refresh_poll_sec=0, history_roots=history_roots, fx_fetch_fn=None)
            hist_day = time.strftime('%Y-%m-%d', time.localtime(fixed_now))
            hist_cost = [10.0]
            hist_entered, hist_release = threading.Event(), threading.Event()
            hist_release.set()

            def hist_scan(*_args, **_kwargs):
                hist_entered.set()
                assert hist_release.wait(5), "history scan was not released"
                if hist_cost[0] is None:
                    raise OSError("history unavailable")
                return [dict(source='kimi-code', provider='kimi', date=hist_day, cost=hist_cost[0]),
                        dict(source='agy-main', provider='agy', date=hist_day, cost=hist_cost[0] * 2)]

            def hist_spend():
                status, reply = http_req(base + "/api/routing", server=hist_srv)
                pools = reply["economics"]["pools"]
                return status, pools["kimi"]["observed_30d_api_usd"], pools["agy"]["observed_30d_main_api_usd"]

            try:
                with patch.dict(os.environ, {"AGY_BUDGET_DIR": hist_dir}), \
                        patch.object(hist_srv.history_mod, "scan_history", side_effect=hist_scan) as hist_scans, \
                        patch.object(hist_srv.history_mod, "scan_fleet_history", return_value=[]):
                    with patch.object(hist_srv, "maybe_refresh_heatmap_async", return_value=False), \
                            patch.object(hist_srv.routing_mod, "evaluate_routing",
                                         wraps=hist_srv.routing_mod.evaluate_routing) as hist_eval, \
                            patch.object(hist_srv.budget_mod, "build_usage_report",
                                         wraps=hist_srv.budget_mod.build_usage_report) as hist_usage:
                        def hist_counts():
                            wire_req(base + "/api/routing", server=hist_srv)
                            wire_req(base + "/api/usage", server=hist_srv)
                            return hist_eval.call_count, hist_usage.call_count

                        rev_counts = [hist_counts(), hist_counts()]
                        hist_srv._heatmap_rev += 1
                        rev_counts += [hist_counts(), hist_counts()]
                        _atomic_write_json(os.path.join(hist_dir, "cli-history-cache.json"), {})
                        rev_counts += [hist_counts(), hist_counts()]
                    tests.append(("routing cache misses on a new heatmap revision or a changed cli-history-cache.json",
                                  rev_counts == [(1, 1), (1, 1), (2, 1), (2, 1), (3, 2), (3, 2)]))

                    with hist_srv.heatmap_lock:
                        hist_srv._ensure_heatmap_buckets(fixed_now)
                    warm_rev = hist_srv._heatmap_rev
                    warm_spend = hist_spend()
                    warm_scans = hist_scans.call_count
                    hist_cost[0] = 20.0
                    hist_entered.clear()
                    hist_release.clear()
                    mono_clock.return_value = fixed_mono + 30.0
                    during_spend = hist_spend()  # Returns although the scan it started cannot finish yet.
                    hist_worker = hist_srv._heatmap_thread
                    assert hist_entered.wait(5), "routing never started the history scan"
                    hist_srv.clear_response_cache()
                    mid_scan_spend = hist_spend()  # Recomputed while the scan holds heatmap_lock.
                    blocked = hist_worker.is_alive() and not hist_release.is_set()
                    coalesced = hist_srv._heatmap_thread is hist_worker and hist_srv._heatmap_rev == warm_rev
                    hist_release.set()
                    hist_worker.join(5)
                    fresh_spend = hist_spend()
                    tests.append(("expired heatmap buckets refresh behind routing polls and reach the next request",
                                  warm_spend == (200, 10.0, 20.0) and warm_scans == 1
                                  and during_spend == mid_scan_spend == warm_spend and blocked and coalesced
                                  and fresh_spend == (200, 20.0, 40.0) and hist_scans.call_count == 2
                                  and hist_srv._heatmap_rev == warm_rev + 1
                                  and not hist_srv._heatmap_refresh_in_flight))

                    hist_cost[0] = None
                    mono_clock.return_value = fixed_mono + 60.0
                    failed_started = hist_srv.maybe_refresh_heatmap_async()
                    hist_srv._heatmap_thread.join(5)
                    backed_off = not hist_srv.maybe_refresh_heatmap_async() and hist_spend() == fresh_spend
                    mono_clock.return_value = fixed_mono + 90.0
                    hist_release.clear()
                    retried = hist_srv.maybe_refresh_heatmap_async()
                    last_worker = hist_srv._heatmap_thread
                    hist_srv.stop_event.set()
                    refused = not hist_srv.maybe_refresh_heatmap_async()
                    hist_release.set()
                    hist_srv.server_close()
                    tests.append(("failed history scans keep old spend and back off, and shutdown joins the scan thread",
                                  failed_started and backed_off and retried and refused and not last_worker.is_alive()
                                  and not hist_srv._heatmap_refresh_in_flight
                                  and not hist_srv.maybe_refresh_heatmap_async()))
            finally:
                hist_release.set()
                hist_srv.server_close()
                mono_clock.return_value = fixed_mono

            # 8. Demand-driven refresh: fixed clock and gated collectors, no sleeps or live I/O.
            fixture = _load_json_safe(os.path.join(bdir, "snapshot.json"), {})

            def wait_refresh():
                worker = srv._auto_refresh_thread
                if worker:
                    worker.join(3)
                    assert not worker.is_alive(), "background refresh failed to finish"

            def rearm(snapshot, *, mode="success", blocked=False):
                nonlocal collector_mode
                wait_refresh()
                clock.return_value = fixed_now
                mono_clock.return_value = fixed_mono
                collector_mode = mode
                calls.clear()
                started.clear()
                release.clear() if blocked else release.set()
                with srv.refresh_state_lock:
                    assert not srv.refresh_in_flight
                    srv.auto_refresh_failures = 0
                    srv.next_auto_refresh_at = 0.0
                    srv._partial_retry_mono = 0.0
                    srv.last_auto_refresh_error = None
                _atomic_write_json(os.path.join(bdir, "snapshot.json"), snapshot)

            expired = dict(fixture, collected_at=fixed_now - 301)
            rearm(expired, blocked=True)
            c_old, d_old = http_req(f"{base}/api/overview")
            assert started.wait(3), "TTL refresh never started"
            tests.append((
                "TTL-expired overview returns cached data without waiting for blocked collector",
                c_old == 200 and d_old["budget"]["collected_at"] == fixed_now - 301
                and d_old["budget"]["refreshing"] is True and not release.is_set(),
            ))
            with ThreadPoolExecutor(max_workers=8) as executor:
                polls = list(executor.map(lambda _: http_req(f"{base}/api/overview"), range(16)))
            tests.append(("concurrent overview polls coalesce into one background refresh",
                          len(calls) == 1 and all(c == 200 and d["budget"]["refreshing"] for c, d in polls)))
            release.set()
            wait_refresh()
            c_new, d_new = http_req(f"{base}/api/overview")
            tests.append(("poll after async refresh returns fresh data and clears refreshing",
                          c_new == 200 and d_new["budget"]["collected_at"] == fixed_now
                          and d_new["budget"]["pools"]["kimi"]["weekly_rem_pct"] == 44.0
                          and d_new["budget"]["refreshing"] is False and len(calls) == 1))

            for key in ("weekly_resets_at", "window_5h_resets_at"):
                crossed = dict(fixture, collected_at=fixed_now - 30,
                               pools={"kimi": dict(fixture["pools"]["kimi"], **{key: fixed_now - 10})})
                rearm(crossed)
                http_req(f"{base}/api/overview")
                wait_refresh()
                for _ in range(5):
                    c_reset, d_reset = http_req(f"{base}/api/overview")
                tests.append((f"crossed {key} refreshes once without spinning on old reset timestamps",
                              c_reset == 200 and len(calls) == 1 and d_reset["budget"]["collected_at"] == fixed_now
                              and d_reset["budget"]["refreshing"] is False))

            for mode in ("exception", "unchanged", "total_failure"):
                rearm(expired, mode=mode)
                http_req(f"{base}/api/overview")
                wait_refresh()
                for _ in range(5):
                    http_req(f"{base}/api/overview")
                with srv.refresh_state_lock:
                    deadline = srv.next_auto_refresh_at
                    backed_off = (srv.auto_refresh_failures == 1 and bool(srv.last_auto_refresh_error)
                                  and not srv.refresh_in_flight and deadline == fixed_mono + 0.25)
                mono_clock.return_value = deadline - 0.001
                # Moving wall time in either direction must not affect the retry deadline.
                for skew in (-3600, 86400):
                    clock.return_value = fixed_now + skew
                    http_req(f"{base}/api/overview")
                tests.append((f"{mode} refresh backs off despite wall-clock skew", backed_off and len(calls) == 1))
                clock.return_value = fixed_now
                mono_clock.return_value = deadline
                http_req(f"{base}/api/overview")
                wait_refresh()
                tests.append((f"{mode} retry uses the next configured backoff step",
                              len(calls) == 2 and srv.auto_refresh_failures == 2
                              and srv.next_auto_refresh_at == deadline + 0.5))
                collector_mode = "success"
                c_manual, d_manual = http_req(f"{base}/api/budget/refresh", method="POST", body={}, headers={"Origin": base})
                tests.append((f"manual success clears {mode} backoff",
                              c_manual == 200 and d_manual["budget"]["refreshing"] is False
                              and srv.auto_refresh_failures == 0 and srv.next_auto_refresh_at == 0.0
                              and srv.last_auto_refresh_error is None and len(calls) == 3))

            rearm(expired, mode="errors")
            http_req(f"{base}/api/overview")
            wait_refresh()
            _, d_partial = http_req(f"{base}/api/overview")
            tests.append(("partial auto refresh succeeds and exposes collector errors without retrying",
                          srv.auto_refresh_failures == 0 and srv.next_auto_refresh_at == 0.0
                          and srv.last_auto_refresh_error is None and len(calls) == 1
                          and d_partial["budget"]["errors"] == {"fake": "failed"}))
            rearm(expired, mode="errors")
            with srv.refresh_state_lock:
                srv.auto_refresh_failures = 2
                srv.next_auto_refresh_at = fixed_mono + 100
                srv.last_auto_refresh_error = "previous failure"
            c_partial, d_partial = http_req(f"{base}/api/budget/refresh", method="POST", body={})
            tests.append(("manual partial success returns HTTP 200, reports errors, and clears backoff",
                          c_partial == 200 and d_partial["budget"]["errors"] == {"fake": "failed"}
                          and srv.auto_refresh_failures == 0 and srv.next_auto_refresh_at == 0.0
                          and srv.last_auto_refresh_error is None and not srv.refresh_in_flight))
            for mode in ("empty", "invalid", "total_failure"):
                rearm(expired, mode=mode)
                c_invalid, _ = http_req(f"{base}/api/budget/refresh", method="POST", body={})
                tests.append((f"manual {mode} refresh returns HTTP 500 and backs off",
                              c_invalid == 500 and srv.auto_refresh_failures == 1
                              and not srv.refresh_in_flight and srv.next_auto_refresh_at == fixed_mono + 0.25))

            rearm(expired, mode="exception")
            c_fail, _ = http_req(f"{base}/api/budget/refresh", method="POST", body={})
            tests.append(("manual exceptions clear in-flight state and retain failure backoff",
                          c_fail == 500 and not srv.refresh_in_flight and srv.auto_refresh_failures == 1))

            rearm(expired, blocked=True)
            manual_result = []
            manual = threading.Thread(target=lambda: manual_result.append(http_req(
                f"{base}/api/budget/refresh", method="POST", body={})))
            manual.start()
            assert started.wait(3), "manual refresh never started"
            _, during_manual = http_req(f"{base}/api/overview")
            release.set()
            manual.join(3)
            assert not manual.is_alive(), "manual refresh failed to finish"
            tests.append(("manual refresh and overview share one in-flight collector",
                          during_manual["budget"]["refreshing"] is True and len(calls) == 1
                          and manual_result[0][0] == 200 and not srv.refresh_in_flight))

            rearm(expired)
            with srv.refresh_lock:
                http_req(f"{base}/api/overview")
                # Simulate a manual refresh finishing before the queued auto job gets the lock.
                _atomic_write_json(os.path.join(bdir, "snapshot.json"), dict(fixture, collected_at=fixed_now))
            wait_refresh()
            tests.append(("queued auto refresh rechecks disk and skips a completed manual refresh",
                          not calls and not srv.refresh_in_flight))

            rearm(expired)
            srv.auto_refresh = False
            http_req(f"{base}/api/overview")
            tests.append(("auto-refresh can be disabled without touching collectors", not calls))
            srv.auto_refresh = True
            with patch.object(ThreadingHTTPServer, "shutdown") as shutdown:
                with srv.refresh_lock:
                    http_req(f"{base}/api/overview")
                    stopper = threading.Thread(target=srv.shutdown)
                    stopper.start()
                    assert srv.stop_event.wait(3), "shutdown never set stop_event"
                stopper.join(3)
                assert not stopper.is_alive() and shutdown.call_count == 1
            wait_refresh()
            http_req(f"{base}/api/overview")
            tests.append(("shutdown cancels queued auto refresh and prevents new jobs",
                          srv.stop_event.is_set() and not calls and not srv.refresh_in_flight))
        finally:
            release.set()
            if srv._auto_refresh_thread:
                srv._auto_refresh_thread.join(3)
            srv.server_close()
        tests.append(("server_close marks the server stopped", srv.stop_event.is_set()))

        # 8b. Autonomous budget scheduler: refreshes on elapsed deadlines with zero HTTP traffic.
        sched_path = os.path.join(bdir, "snapshot.json")
        sched_saved = _load_json_safe(sched_path, {})
        sched_kimi = dict(fixture["pools"]["kimi"])
        sched_calls: List[float] = []
        sched_refreshed = threading.Event()

        def sched_snapshot(collected_at, **pool_overrides):
            return {"version": 1, "collected_at": collected_at, "errors": {}, "refresh_failed": False,
                    "pools": {"kimi": dict(sched_kimi, **pool_overrides)}}

        def sched_refresh(now):
            sched_calls.append(now)
            result = sched_snapshot(now, weekly_resets_at=now + 48 * 3600, window_5h_resets_at=now + 3600)
            _atomic_write_json(sched_path, result)
            sched_refreshed.set()
            return result

        def wait_ticks(server, target, timeout=5.0):
            end = time.perf_counter() + timeout  # perf_counter is not patched by the fixed clocks
            while server.scheduler_ticks < target and time.perf_counter() < end:
                threading.Event().wait(0.01)
            return server.scheduler_ticks >= target

        def scheduler_server(poll, fn=sched_refresh, **kwargs):
            return FleetHTTPServer(("127.0.0.1", DEFAULT_PORT), FleetHandler, refresh_fn=fn,
                                   auto_refresh_poll_sec=poll, bind_and_activate=False,
                                   history_roots=history_roots, fx_fetch_fn=None, **kwargs)

        clock.return_value = fixed_now
        mono_clock.return_value = fixed_mono
        _atomic_write_json(sched_path, sched_snapshot(
            fixed_now - 30, window_5h_resets_at=fixed_now + 100, weekly_resets_at=fixed_now + 48 * 3600))
        sched_srv = scheduler_server(1.0)
        sched_thread = sched_srv._scheduler_thread
        try:
            with patch.object(sched_srv, "overview", wraps=sched_srv.overview) as overview_spy:
                idle_ok = wait_ticks(sched_srv, 1) and not sched_calls
                clock.return_value = fixed_now + 200  # the 5h window reset elapsed; nobody polls HTTP
                fired = sched_refreshed.wait(5)
                refresh_worker = sched_srv._auto_refresh_thread
                if refresh_worker:
                    refresh_worker.join(3)
                settled = wait_ticks(sched_srv, sched_srv.scheduler_ticks + 1)
                disk = _load_json_safe(sched_path, {})
                tests.append(("autonomous scheduler refreshes an elapsed reset with zero /api/overview requests",
                              idle_ok and fired and settled and sched_calls == [fixed_now + 200]
                              and disk.get("collected_at") == fixed_now + 200 and overview_spy.call_count == 0
                              and not sched_srv.refresh_in_flight))
        finally:
            sched_srv.server_close()
        tests.append(("server_close stops and joins the scheduler thread",
                      sched_thread is not None and not sched_thread.is_alive() and sched_srv.stop_event.is_set()))

        idle_srv = scheduler_server(3600.0)
        idle_thread = idle_srv._scheduler_thread
        try:
            wait_ticks(idle_srv, 1)
            closing_since = time.perf_counter()
        finally:
            idle_srv.server_close()
        tests.append(("scheduler sleeping on a long deadline wakes instantly on server_close",
                      time.perf_counter() - closing_since < 1.5 and not idle_thread.is_alive()))
        off_srv = scheduler_server(0)
        manual_srv = scheduler_server(30.0, auto_refresh=False)
        tests.append(("auto_refresh_poll_sec=0 and auto_refresh=False start no scheduler thread",
                      off_srv._scheduler_thread is None and manual_srv._scheduler_thread is None))
        off_srv.server_close()
        manual_srv.server_close()
        clock.return_value = fixed_now

        # Smart sleep: earliest future reset/cooldown + 5.5s grace, else TTL remaining, within [1s, poll].
        sched_srv.auto_refresh_poll_sec = 30.0
        sched_srv.next_auto_refresh_at = 0.0
        wait_for = sched_srv._scheduler_wait_seconds
        T = fixed_now
        cooldown = {"claude": {"cooldown_until": T + 20}}
        sched_srv.next_auto_refresh_at = fixed_mono + 12
        in_backoff = wait_for({"collected_at": T, "pools": {}}, {}, now=T)
        sched_srv.next_auto_refresh_at = fixed_mono + 0.25
        backoff_floor = wait_for({"collected_at": T, "pools": {}}, {}, now=T)
        sched_srv.next_auto_refresh_at = fixed_mono + 500
        backoff_cap = wait_for({"collected_at": T, "pools": {}}, {}, now=T)
        sched_srv.next_auto_refresh_at = 0.0
        tests.append(("scheduler sleep targets cooldown/reset deadlines plus grace, TTL expiry, and backoff within [1s, poll]",
                      wait_for({"collected_at": T, "pools": {}}, {}, now=T) == 30.0
                      and wait_for({"collected_at": T, "pools": {}}, cooldown, now=T) == 25.5
                      and wait_for({"collected_at": T, "pools": {"kimi": {"weekly_resets_at": T + 10}}}, cooldown, now=T) == 15.5
                      and wait_for({"collected_at": T, "pools": {"kimi": {"window_5h_resets_at": T + 3}}}, {}, now=T) == 8.5
                      and wait_for({"collected_at": T, "pools": {"kimi": {"window_5h_resets_at": T - 50}}},
                                   {"claude": {"cooldown_until": T - 5}}, now=T) == 30.0
                      and wait_for({"collected_at": T - 290, "pools": {}}, {}, now=T) == 10.0
                      and wait_for({"collected_at": T - 299.5, "pools": {}}, {}, now=T) == 1.0
                      and wait_for(None, None, now=T) == 30.0
                      and in_backoff == 12.0 and backoff_floor == 1.0 and backoff_cap == 30.0))

        # raw_overrides is forwarded only to snapshot_needs_refresh implementations that accept it.
        seen_raw: List[Any] = []

        def legacy_needs(snap, *, now, ttl_sec=300.0):
            return (True, "legacy")

        def modern_needs(snap, *, now, raw_overrides=None):
            seen_raw.append(raw_overrides)
            return (False, "fresh")

        with patch.object(sched_srv.budget_mod, "snapshot_needs_refresh", new=legacy_needs):
            legacy_result = sched_srv._snapshot_needs_refresh({}, now=T, raw_overrides={"x": {}})
        with patch.object(sched_srv.budget_mod, "snapshot_needs_refresh", new=modern_needs):
            modern_result = sched_srv._snapshot_needs_refresh({}, now=T, raw_overrides={"x": {"cooldown_until": T - 1}})
            sched_srv._snapshot_needs_refresh({}, now=T)
        tests.append(("snapshot_needs_refresh gets raw cooldown overrides when supported and stays legacy-compatible",
                      legacy_result == (True, "legacy") and modern_result == (False, "fresh")
                      and seen_raw == [{"x": {"cooldown_until": T - 1}}, sched_srv._raw_overrides()]))

        # Partial collection (one pool still pending) is accepted; only total failure backs off.
        partial_calls: List[float] = []
        partial_mode = "partial"

        def partial_refresh(now):
            partial_calls.append(now)
            result = {"version": 1, "collected_at": now, "pools": {"kimi": dict(sched_kimi, weekly_rem_pct=44.0),
                      "stuck": dict(sched_kimi, window_5h_resets_at=T - 50)},
                      "errors": {"stuck": "collector failed"}, "refresh_failed": partial_mode == "total"}
            _atomic_write_json(sched_path, result)
            return result

        def still_pending(snap, *, now, raw_overrides=None):
            return (True, "reset_elapsed")

        _atomic_write_json(sched_path, sched_snapshot(T - 100))
        part_srv = scheduler_server(0, partial_refresh, auto_refresh_backoff=(0.25, 0.5))
        try:
            with patch.object(part_srv.budget_mod, "snapshot_needs_refresh", new=still_pending):
                with part_srv.refresh_lock:
                    part_snap = part_srv._perform_refresh(T)
                accepted = (part_snap["errors"] == {"stuck": "collector failed"} and part_srv.auto_refresh_failures == 0
                            and part_srv.next_auto_refresh_at == 0.0 and part_srv.last_auto_refresh_error is None)
                part_srv.maybe_auto_refresh(part_snap, now=T)
                throttled = len(partial_calls) == 1 and part_srv._auto_refresh_thread is None
                mono_clock.return_value = fixed_mono + 0.3
                clock.return_value = T + 1  # a real retry happens later, so collected_at advances
                part_srv.maybe_auto_refresh(part_snap, now=T + 1)
                if part_srv._auto_refresh_thread:
                    part_srv._auto_refresh_thread.join(3)
                retried = len(partial_calls) == 2 and part_srv.auto_refresh_failures == 0
                clock.return_value = fixed_now
            tests.append(("partial refresh with one pool still pending is accepted without failure backoff",
                          accepted and part_srv.auto_refresh_failures == 0))
            tests.append(("a still-pending pool is retried after the first backoff step, not on every poll",
                          throttled and retried))
            tests.append(('repeated permanently pending panel pools advance to the next backoff step',
                          part_srv._partial_failures == 2
                          and part_srv._partial_retry_mono == fixed_mono + 0.3 + 0.5))
            clock.return_value = T + 2
            with patch.object(part_srv.budget_mod, 'snapshot_needs_refresh', return_value=(False, 'fresh')):
                with part_srv.refresh_lock:
                    part_srv._perform_refresh(T + 2)
            tests.append(('panel partial failure state resets only after pending pools clear',
                          part_srv._partial_failures == 0 and part_srv._partial_retry_mono == 0.0))
            clock.return_value = fixed_now
            mono_clock.return_value = fixed_mono
            partial_mode = "total"
            _atomic_write_json(sched_path, sched_snapshot(T - 100))
            with patch.object(part_srv.budget_mod, "snapshot_needs_refresh", new=still_pending):
                with part_srv.refresh_lock:
                    try:
                        part_srv._perform_refresh(T)
                        total_rejected = False
                    except RuntimeError:
                        total_rejected = True
            tests.append(("total collector failure (refresh_failed) still backs off",
                          total_rejected and part_srv.auto_refresh_failures == 1
                          and part_srv.next_auto_refresh_at == fixed_mono + 0.25))
        finally:
            mono_clock.return_value = fixed_mono
            part_srv.server_close()
            clock.return_value = fixed_now
            _atomic_write_json(sched_path, sched_saved)

        # LAN settings and pairing stay entirely in the temporary panel directory.
        force_calls: List[Any] = []

        def force_aware_refresh(now, force=True):
            force_calls.append(force)
            result = {"version": 1, "collected_at": now, "pools": {"kimi": dict(sched_kimi, weekly_rem_pct=44.0)},
                      "errors": {}}
            _atomic_write_json(sched_path, result)
            return result

        _atomic_write_json(sched_path, sched_snapshot(T - 100))
        force_srv = scheduler_server(0, force_aware_refresh)
        try:
            with force_srv.refresh_lock:
                force_srv._perform_refresh(T, force=False)
            clock.return_value = T + 1
            with force_srv.refresh_lock:
                force_srv._perform_refresh(T + 1)
            default_srv = scheduler_server(0, None)
            try:
                with patch.object(default_srv.budget_mod, "get_snapshot", return_value={}) as gs_default:
                    default_srv.refresh_fn(T, force=False)
                    default_srv.refresh_fn(T)
            finally:
                default_srv.server_close()
            tests.append(("scheduled refresh passes force=False while manual refresh stays forced",
                          force_calls == [False, True]
                          and [c.kwargs.get("refresh") for c in gs_default.call_args_list] == [False, True]))
        finally:
            force_srv.server_close()
            clock.return_value = fixed_now
            _atomic_write_json(sched_path, sched_saved)

        # LAN settings and pairing stay entirely in the temporary panel directory.
        clock.return_value = fixed_now
        mono_clock.return_value = fixed_mono
        interfaces = [("lo0", "127.0.0.1"), ("bridge0", "192.168.64.1"), ("utun8", "10.77.0.1"),
                      ("utun7", "10.66.0.2"), ("en0", "192.168.5.10"), ("eth0", "192.168.6.10"),
                      ("wlan0", "192.168.7.10"), ("en1", "::1"), ("en2", "bad")]
        tests.append(("interface parsers support Darwin ifconfig and Linux ip/ifconfig without spawning commands",
                      _parse_interfaces("en0: flags=UP\n    inet 192.168.5.10 netmask 0xffffff00\nutun7: flags=UP\n    inet 10.66.0.2\n")
                      == [("en0", "192.168.5.10"), ("utun7", "10.66.0.2")]
                      and _parse_interfaces("2: eth0@if3    inet 192.168.6.10/24 scope global eth0\n", ip_command=True)
                      == [("eth0", "192.168.6.10")]
                      and _parse_interfaces("eth0 Link encap:Ethernet\n    inet addr:192.168.6.10 Mask:255.255.255.0\n")
                      == [("eth0", "192.168.6.10")]))
        tests.append(("CIDRs normalize IPv4 networks and physical addresses rank before saved TUN overlays",
                      set_lan_networks(["10.66.0.2/24", "10.66.0.0/24"]) == ["10.66.0.0/24"]
                      and get_lan_addresses(["10.66.0.0/24"], interfaces)
                      == ["192.168.5.10", "192.168.6.10", "192.168.7.10", "10.66.0.2"]
                      and get_lan_urls(port, [], interfaces) == [f"http://{ip}:{port}/" for ip in
                                                               ("192.168.5.10", "192.168.6.10", "192.168.7.10")]))
        predictable_nics = [(name, f"192.168.10.{index}") for index, name in enumerate(
            ("enp3s0", "ens5", "eno1", "enx001122334455"), 1)]
        tests.append(("Linux predictable Ethernet names are physical interfaces without a saved CIDR",
                      get_lan_addresses([], predictable_nics + [("bridge0", "192.168.64.1"), ("utun0", "10.66.0.2")])
                      == [ip for _, ip in predictable_nics]))
        win_en = ("Windows IP Configuration\r\n\r\nEthernet adapter Ethernet:\r\n\r\n"
                  "   Connection-specific DNS Suffix  . : lan\r\n"
                  "   IPv4 Address. . . . . . . . . . . : 192.168.1.20(Preferred)\r\n"
                  "   Subnet Mask . . . . . . . . . . . : 255.255.255.0\r\n"
                  "   Default Gateway . . . . . . . . . : 192.168.1.1\r\n\r\n"
                  "Wireless LAN adapter Wi-Fi:\r\n\r\n"
                  "   IPv4 Address. . . . . . . . . . . : 192.168.2.30\r\n\r\n"
                  "Unknown adapter WireGuard Tunnel:\r\n\r\n"
                  "   IPv4 Address. . . . . . . . . . . : 10.66.0.2\r\n\r\n"
                  "Ethernet adapter vEthernet (WSL):\r\n\r\n"
                  "   IPv4 Address. . . . . . . . . . . : 172.20.0.1\r\n\r\n"
                  "Ethernet adapter Tailscale:\r\n\r\n"
                  "   IPv4 Address. . . . . . . . . . . : 100.64.0.9\r\n\r\n"
                  "Ethernet adapter TAP-Windows Adapter V9:\r\n\r\n"
                  "   IPv4 Address. . . . . . . . . . . : 10.8.0.2\r\n")
        win_loc = ("Windows-IP-Konfiguration\r\n\r\nEthernet-Adapter Ethernet:\r\n\r\n"
                   "   IPv4-Adresse  . . . . . . . . . . : 192.168.3.40\r\n"
                   "   Standardgateway . . . . . . . . . : 192.168.3.1\r\n\r\n"
                   "Drahtlos-LAN-Adapter WLAN:\r\n\r\n"
                   "   IPv4-Adresse  . . . . . . . . . . : 192.168.4.50\r\n\r\n"
                   "\u4ee5\u592a\u7f51\u9002\u914d\u5668 \u4ee5\u592a\u7f51:\r\n\r\n"
                   "   IPv4 \u5730\u5740 . . . . . . . . . . . . : 192.168.9.60\r\n\r\n"
                   "\u4ee5\u592a\u7f51\u9002\u914d\u5668 vEthernet (Default Switch):\r\n\r\n"
                   "   IPv4 \u5730\u5740 . . . . . . . . . . . . : 172.30.0.1\r\n")
        win_en_entries = _parse_windows_ipconfig(win_en)
        win_loc_entries = _parse_windows_ipconfig(win_loc)
        tests.append(("Windows ipconfig parser preserves English and localized adapter names",
                      [ip for _, ip in win_en_entries] == ["192.168.1.20", "192.168.2.30", "10.66.0.2", "172.20.0.1",
                                                             "100.64.0.9", "10.8.0.2"]
                      and win_en_entries[0][0] == "Ethernet adapter Ethernet"
                      and [ip for _, ip in win_loc_entries] == ["192.168.3.40", "192.168.4.50", "192.168.9.60", "172.30.0.1"]))
        tests.append(("Windows Ethernet/Wi-Fi are physical by default while WireGuard/TAP/vEthernet/WSL/Tailscale need --networks",
                      get_lan_addresses([], win_en_entries) == ["192.168.1.20", "192.168.2.30"]
                      and get_lan_addresses([], win_loc_entries) == ["192.168.3.40", "192.168.4.50", "192.168.9.60"]
                      and get_lan_addresses(["10.66.0.0/24"], win_en_entries)
                      == ["192.168.1.20", "192.168.2.30", "10.66.0.2"]
                      and get_lan_addresses([], [("windows", "192.168.1.20")]) == []))
        tests.append(("Windows console output decodes OEM/UTF-8 bytes lossy-safely",
                      _decode_console_output("IPv4 \u5730\u5740".encode("utf-8")) == "IPv4 \u5730\u5740"
                      and isinstance(_decode_console_output(b"IPv4 Address . : 192.168.1.5\r\n\xff\xfe\x81"), str)
                      and _parse_windows_ipconfig(_decode_console_output(
                          b"Ethernet adapter Ethernet:\r\n   IPv4 Address. . : 192.168.1.5\r\n\xff\xfe\x81")) ==
                      [("Ethernet adapter Ethernet", "192.168.1.5")]))
        saved_iface_cache = globals().get("_INTERFACE_CACHE")
        fake_ipconfig = type("R", (), {"returncode": 0, "stdout": win_en.encode("utf-8")})()
        try:
            with patch.object(fleet_compat, "IS_WINDOWS", True), \
                    patch(__name__ + ".subprocess.run", return_value=fake_ipconfig):
                win_read = _read_interfaces(force=True)
        finally:
            globals()["_INTERFACE_CACHE"] = saved_iface_cache  # drop the simulated Windows cache entry
        tests.append(("Windows _read_interfaces keeps adapter names from raw ipconfig bytes",
                      win_read == win_en_entries))
        for invalid in (["::/0"], ["bad"], ["10.0.0.1/33"], [""], [123], "10.66.0.0/24"):
            try:
                set_lan_networks(invalid)
                rejected = False
            except ValueError:
                rejected = read_lan_settings()["networks"] == ["10.66.0.0/24"]
            tests.append((f"invalid network input rejected without changing saved settings: {invalid!r}", rejected))
        real_replace = os.replace
        private_before_replace = []

        def inspect_replace(source, target):
            private_before_replace.append(fleet_compat.IS_WINDOWS or os.stat(source).st_mode & 0o777 == 0o600)
            return real_replace(source, target)

        malformed = {"networks": ["10.66.0.1/24", "::/0", "bad"], "devices": [
            {"hash": "a" * 64, "agent": "iPhone", "paired_at": fixed_now - 60, "expires_at": fixed_now - 1},
            {"hash": "not-a-hash", "agent": "Browser", "paired_at": fixed_now, "expires_at": fixed_now + 60}]}
        with patch("os.replace", side_effect=inspect_replace):
            write_lan_settings(malformed)
        tests.append(("LAN settings prune invalid networks/devices and are private before atomic replace",
                      read_lan_settings(now=fixed_now) == {"networks": ["10.66.0.0/24"], "devices": []}
                      and private_before_replace == [True]
                      and (fleet_compat.IS_WINDOWS or os.stat(pdir).st_mode & 0o777 == 0o700)
                      and (fleet_compat.IS_WINDOWS or os.stat(os.path.join(pdir, "panel-lan.json")).st_mode & 0o777 == 0o600)))
        with patch(__name__ + ".fcntl", None), \
                patch(__name__ + "._panel_dir", side_effect=AssertionError("no-op lock must not touch disk")):
            fallback_entered = False
            with _file_lock("unused.lock"):
                fallback_entered = True
        tests.append(("file locking gracefully becomes a no-op when fcntl is unavailable", fallback_entered))
        if fcntl is not None:
            with patch.object(fcntl, "flock", wraps=fcntl.flock) as flock:
                try:
                    with _file_lock("self-test.lock"):
                        private_lock = fleet_compat.IS_WINDOWS or os.stat(os.path.join(pdir, "self-test.lock")).st_mode & 0o777 == 0o600
                        raise RuntimeError("exercise lock release")
                except RuntimeError:
                    pass
            tests.append(("private lock files use LOCK_EX and release the lock even on exceptions",
                          private_lock and [call.args[1] for call in flock.call_args_list] == [fcntl.LOCK_EX, fcntl.LOCK_UN]))

            def child_lock_probe():
                if not hasattr(os, 'fork'):
                    # Win32 LockFileEx excludes distinct open handles even in one process.
                    fd = os.open(os.path.join(pdir, 'panel-lifecycle.lock'), os.O_RDWR)
                    try:
                        try:
                            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except (BlockingIOError, OSError):
                            outcome = b"blocked"
                        else:
                            fcntl.flock(fd, fcntl.LOCK_UN)
                            outcome = b"acquired"
                    finally:
                        os.close(fd)
                    return (outcome, 0)
                # A forked child independently opens the inode: no exec, network or live data.
                read_fd, write_fd = os.pipe()
                pid = os.fork()
                if pid == 0:
                    os.close(read_fd)
                    try:
                        fd = os.open(os.path.join(pdir, "panel-lifecycle.lock"), os.O_RDWR)
                        try:
                            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            outcome = b"acquired"
                        except BlockingIOError:
                            outcome = b"blocked"
                        os.close(fd)
                        os.write(write_fd, outcome)
                        os._exit(0)
                    except BaseException:
                        os._exit(1)
                os.close(write_fd)
                try:
                    outcome = os.read(read_fd, 32)
                    _, status = os.waitpid(pid, 0)
                    return outcome, status
                finally:
                    os.close(read_fd)

            with _file_lock("panel-lifecycle.lock"):
                blocked = child_lock_probe()
            acquired = child_lock_probe()
            tests.append(("file locks exclude another process until the lifecycle lock is released",
                          blocked == (b"blocked", 0) and acquired == (b"acquired", 0)))
        set_lan_networks(["10.66.0.0/24"])
        lan_srv = FleetHTTPServer(("0.0.0.0", port), FleetHandler, lan=True, auto_refresh=False,
                                  refresh_fn=fake_refresh, interfaces_fn=lambda: interfaces, bind_and_activate=False,
                                  history_roots=history_roots, bench_run_fn=bench_run, bench_hint_fn=bench_hint,
                              bench_fetch_fn=bench_fetch, bench_ref_fn=bench_ref)
        bench_server[:] = [lan_srv]
        isolate_rules(lan_srv)
        phone_ip = "192.168.5.10"
        phone_base = f"http://{phone_ip}:{port}"

        def phone(path, method="GET", body=None, headers=None, *, cookie=None, origin=True, local_ip=phone_ip,
                  host=None, with_headers=False):
            hdrs = dict(headers or {})
            if cookie:
                hdrs["Cookie"] = cookie
            if origin and method in ("POST", "DELETE"):
                hdrs.setdefault("Origin", f"http://{local_ip}:{port}")
            if host:
                hdrs["Host"] = host
            return http_req(f"http://{local_ip}:{port}{path}", method, body, hdrs, server=lan_srv,
                            client_ip="192.168.5.99", local_ip=local_ip, with_headers=with_headers)

        def host_request(path, method="POST", headers=None, body=None):
            return http_req(base + path, method, body, headers, server=lan_srv)

        try:
            tests.append(("pairing status starts inactive at generation zero without exposing a code",
                          lan_srv.pairing_status() == {"active": False, "gen": 0, "expires_at": None}))
            with patch(__name__ + ".PLUGIN_ROOT", td):
                c_pair_page, pair_page = phone("/")
            tests.append(("unpaired phone gets standalone pairing HTML (including a clean missing-static fallback)",
                          c_pair_page == 200 and "Pair this device" in pair_page
                          and phone("/index.html")[0] == 200 and phone("/api/health")[0] == 401
                          and phone("/api/overview")[0] == 401 and phone("/api/heatmap")[0] == 401
                          and phone("/static/panel.js")[0] == 401))
            tests.append(('unpaired phones cannot read routing or write routing config',
                          phone('/api/routing')[0] == 401
                          and phone('/api/routing/config', 'POST', {'mode': 'auto'})[0] == 401))
            agent_endpoints = [("/api/agents/discover", "GET"), ("/api/agents/discover", "POST"),
                               ("/api/agents", "POST"), ("/api/agents/phone-test", "DELETE")]
            tests.append(("unpaired phones cannot discover or manage agents",
                          all(phone(path, method, {} if method == "POST" else None)[0] == 401
                              for path, method in agent_endpoints)))
            for denied_ip in ("192.168.64.1", "10.77.0.1", "127.0.0.1"):
                tests.append((f"unlisted bridge/tunnel/loopback destination {denied_ip} is denied before pairing",
                              phone("/", local_ip=denied_ip) == (403, "agy-fleet: not served on this network.\n")))
            tests.append(("listed TUN overlay is served alongside physical interfaces",
                          phone("/", local_ip="10.66.0.2")[0] == 200))
            # Cache hits do not run a command, and a newly live local address refreshes just once.
            cached = [("en0", phone_ip)]
            refreshed = cached + [("utun7", "10.66.0.2")]
            with patch.object(lan_srv, "interfaces_fn", None), \
                    patch(__name__ + "._read_interfaces", side_effect=[cached, cached, refreshed]) as reader:
                first = lan_srv.allowed_lan_addresses(phone_ip)
                second = lan_srv.allowed_lan_addresses("10.66.0.2")
                tests.append(("live cache miss refreshes interface discovery once; injectable interfaces never spawn ifconfig",
                              first == [phone_ip] and second == [phone_ip, "10.66.0.2"]
                              and reader.call_count == 3 and reader.call_args.kwargs == {"force": True}))
            with patch("secrets.randbelow", return_value=42):
                c_issue, issue = host_request("/api/pair/code")
            tests.append(("trusted local CLI issues zero-padded six-digit codes without Origin",
                          c_issue == 200 and issue["code"] == "000042" and issue["expires_at"] == fixed_now + 600
                          and issue["gen"] == 1 and issue["devices"] == 0 and f"http://10.66.0.2:{port}/" in issue["urls"]))
            _, pairing_overview = host_request("/api/overview", "GET")
            tests.append(("trusted-local overview exposes opaque active pairing generation and expiry only",
                          pairing_overview["lan"]["pairing"] == {"active": True, "gen": 1, "expires_at": fixed_now + 600}
                          and "code" not in pairing_overview["lan"]["pairing"]))
            wrong = [phone("/api/pair", "POST", {"code": "wrong"}) for _ in range(5)]
            tests.append(("five wrong codes burn the one-time code; even the correct code then fails",
                          all(status == 400 for status, _ in wrong) and "Too many" in wrong[-1][1]["error"]
                          and phone("/api/pair", "POST", {"code": issue["code"]})[0] == 400))
            tests.append(("burnt codes become inactive without changing their opaque generation",
                          lan_srv.pairing_status() == {"active": False, "gen": 1, "expires_at": None}))
            _, issue = host_request("/api/pair/code")
            clock.return_value = fixed_now + 600
            tests.append(("pairing code expires exactly at its ten-minute TTL and status prunes it without exposing the code",
                          issue["gen"] == 2 and lan_srv.pairing_status() == {"active": False, "gen": 2, "expires_at": None}
                          and lan_srv.pairing is None and phone("/api/pair", "POST", {"code": issue["code"]})[0] == 400))
            clock.return_value = fixed_now
            _, issue = host_request("/api/pair/code")
            tests.append(("unpaired code exchange rejects missing/foreign Origin and oversized bodies",
                          phone("/api/pair", "POST", {"code": issue["code"]}, origin=False)[0] == 403
                          and phone("/api/pair", "POST", {"code": issue["code"]}, headers={"Origin": "https://evil.example"})[0] == 403
                          and phone("/api/pair", "POST", {"code": issue["code"], "padding": "x" * 1024})[0] == 413))
            c_pair, paired, pair_headers = phone("/api/pair", "POST", {"code": issue["code"]},
                                                  headers={"User-Agent": "Mobile iPhone"}, with_headers=True)
            cookie_header = pair_headers.get("Set-Cookie", "")
            cookie = cookie_header.split(";", 1)[0]
            token = cookie.partition("=")[2]
            saved_devices = read_lan_settings()["devices"]
            tests.append(("valid code is single-use and creates a hashed 30-day HttpOnly SameSite=Strict session",
                          c_pair == 200 and paired == {"ok": True, "expires_at": fixed_now + DEVICE_ACCESS_SEC}
                          and cookie_header.startswith(SESSION_COOKIE + "=")
                          and "; Path=/; Max-Age=2592000; HttpOnly; SameSite=Strict" in cookie_header
                          and len(saved_devices) == 1 and saved_devices[0]["agent"] == "iPhone"
                          and saved_devices[0]["hash"] == hashlib.sha256(token.encode()).hexdigest()
                          and token not in json.dumps(saved_devices)
                          and phone("/api/pair", "POST", {"code": issue["code"]})[0] == 400))
            # Benchmark API auth parity: same endpoints and Origin rules on a paired phone.
            phone_bench_aid = next(iter(lan_srv.reg_mod.load_registry(reg_path)['agents']))
            phone_hint_body = dict(agent_id=phone_bench_aid, source='livebench_2_0', coding_score=50)
            bench_endpoints = [('/api/benchmarks', 'GET', None),
                               ('/api/benchmarks/hint', 'POST', phone_hint_body),
                               ('/api/benchmarks/run', 'POST', {'agent_id': phone_bench_aid}),
                               ('/api/benchmarks/position', 'GET', None),
                               ('/api/benchmarks/compare?thinking=high', 'GET', None),
                               ('/api/benchmarks/fetch', 'POST', {'source': 'tbench'}),
                               ('/api/benchmarks/ref', 'POST', dict(ref_body, agent_id=phone_bench_aid))]
            for endpoint, method, payload in bench_endpoints:
                tests.append(('benchmark phone auth rejects unpaired ' + endpoint,
                              phone(endpoint, method, payload)[0] == 401))
                if method == 'POST':
                    bench_mocks = (bench_run, bench_hint, bench_fetch, bench_ref)
                    before_calls = [mock.call_count for mock in bench_mocks]
                    tests.append(('benchmark phone rejects missing/foreign Origin for ' + endpoint,
                                  phone(endpoint, method, payload, cookie=cookie, origin=False)[0] == 403
                                  and phone(endpoint, method, payload, cookie=cookie,
                                            headers={'Origin': 'http://evil.example'})[0] == 403
                                  and before_calls == [mock.call_count for mock in bench_mocks]))
            tests.append(('paired phones can fetch feeds, read positions and comparisons, and save references',
                          all(phone(endpoint, method, payload, cookie=cookie)[0] == 200
                              for endpoint, method, payload in bench_endpoints[3:])))
            c_phone_bench, phone_bench = phone('/api/benchmarks?agent=' + phone_bench_aid, cookie=cookie)
            c_phone_hint, phone_hint = phone('/api/benchmarks/hint', 'POST', phone_hint_body, cookie=cookie)
            c_phone_run, phone_run = phone('/api/benchmarks/run', 'POST', {'agent_id': phone_bench_aid}, cookie=cookie)
            phone_bench_done = await_benchmarks(lan_srv)
            c_phone_status, phone_status = phone('/api/benchmarks?agent=' + phone_bench_aid, cookie=cookie)
            tests.append(('paired phones can list references, save hints, start and poll async benchmarks',
                          c_phone_bench == c_phone_hint == c_phone_status == 200 and c_phone_run == 202
                          and phone_bench['ok'] and phone_hint['record']['ev'] == 'external_hint'
                          and phone_run['accepted'] and phone_bench_done
                          and not phone_status['jobs'][phone_bench_aid]['running']
                          and phone_status['status']['micro_bench']['max_tier'] == 'L2'))
            _, outstanding = host_request("/api/pair/code")
            pairing_before_repeat = dict(lan_srv.pairing)
            repeat_responses = [phone("/api/pair", "POST", body, cookie=cookie) for body in ({}, {"code": "wrong"})]
            tests.append(("already-paired sessions can redeem stale pairing tabs idempotently without consuming the active code",
                          all(result == (200, {"ok": True, "already_paired": True, "expires_at": paired["expires_at"]})
                              for result in repeat_responses)
                          and lan_srv.pairing == pairing_before_repeat
                          and lan_srv.pairing_status()["gen"] == outstanding["gen"]
                          and phone("/api/pair", "POST", {}, cookie=cookie, origin=False)[0] == 403
                          and phone("/api/pair", "POST", {}, cookie=cookie, headers={"Origin": "http://evil.example"})[0] == 403))
            _atomic_write_json(os.path.join(bdir, "snapshot.json"), dict(fixture, collected_at=fixed_now - 30))
            c_phone, ov_phone = phone("/api/overview", cookie=cookie)
            _, ov_host = host_request("/api/overview", "GET")
            tests.append(("paired overview exposes remote viewer expiry but no host LAN settings",
                          c_phone == 200 and ov_phone["viewer"] == {"local": False, "trusted_local": False,
                                                                   "can_manage_agents": True,
                                                                   "access_expires_at": fixed_now + DEVICE_ACCESS_SEC}
                          and "lan" not in ov_phone and ov_host["viewer"] == {"local": True, "trusted_local": True,
                                                                            "can_manage_agents": True}
                          and ov_host["lan"]["enabled"] is True and ov_host["lan"]["devices"] == 1
                          and ov_host["lan"]["networks"] == ["10.66.0.0/24"]))
            set_lan_networks(["10.77.0.0/24"])
            _, active_networks = host_request("/api/overview", "GET")
            _, disabled_networks = http_req(base + "/api/overview", server=srv)
            tests.append(("LAN overview reports running networks, while loopback-only overview reports saved networks",
                          active_networks["lan"]["networks"] == ["10.66.0.0/24"]
                          and disabled_networks["lan"]["networks"] == ["10.77.0.0/24"]
                          and active_networks["lan"]["pairing"]["gen"] == outstanding["gen"]
                          and "code" not in active_networks["lan"]["pairing"]))
            set_lan_networks(["10.66.0.0/24"])
            tests.append(("paired phones can read only the explicit GET allowlist",
                          all(phone(path, cookie=cookie)[0] == 200 for path in
                              ("/", "/index.html", "/api/health", "/api/budget/pick", "/api/ledger"))
                          and phone("/api/unknown", cookie=cookie)[0] == 403))
            c_phone_cand, d_phone_cand = phone("/api/candidates", cookie=cookie)
            tests.append(("paired phones may GET /api/candidates (read-only allowlist)",
                          c_phone_cand == 200 and d_phone_cand.get("ok") is True and "eligible_workers" in d_phone_cand))
            c_phone_routing, phone_routing = phone('/api/routing?simulate_no_burn=1', cookie=cookie)
            c_phone_config, phone_config = phone('/api/routing/config', 'POST',
                                                {'mode': 'auto', 'live_engine': 'expected_cost', 'blind_spot_review': False},
                                                cookie=cookie)
            tests.append(('paired phone may GET routing and POST a same-origin config patch',
                          c_phone_routing == c_phone_config == 200 and phone_routing['simulate_no_burn'] is True
                          and len(phone_routing['roles']) == 5
                          and set(phone_config) == {'ok', 'policy', 'routing'} and phone_config['ok']
                          and phone_config['policy']['mode'] == phone_config['routing']['mode'] == 'auto'
                          and phone_config['policy']['live_engine'] == phone_config['routing']['live_engine'] == 'expected_cost'
                          and phone_config['policy']['blind_spot_review'] is False
                          and _load_json_safe(routing_path, None) == phone_config['policy']))
            tests.append(('paired routing config rejects invalid policies and missing or foreign Origin',
                          phone('/api/routing/config', 'POST', {'mode': 'bogus'}, cookie=cookie)[0] == 400
                          and phone('/api/routing/config', 'POST', [], cookie=cookie)[0] == 400
                          and phone('/api/routing/config', 'POST', {}, cookie=cookie, origin=False)[0] == 403
                          and phone('/api/routing/config', 'POST', {}, cookie=cookie,
                                    headers={'Origin': 'http://evil.example'})[0] == 403
                          and _load_json_safe(routing_path, None) == phone_config['policy']))
            paired_catalog_before = (os.stat(routing_path).st_mtime_ns, open(routing_path, 'rb').read())
            forbidden_catalog_patches = [
                dict(custom_roles={}), dict(custom_specialties={}),
                dict(custom_roles={'phone-role': role_proposal['spec']}),
                dict(custom_specialties={'phone-specialty': dict(label='Phone Specialty')}),
                dict(custom_roles=None), dict(custom_specialties=None),
                dict(phone_config['policy'], mode='manual'),
            ]
            for index, catalog_patch in enumerate(forbidden_catalog_patches):
                remote_catalog_response = phone('/api/routing/config', 'POST', catalog_patch, cookie=cookie)
                loopback_catalog_responses = [http_req(base + '/api/routing/config', 'POST', catalog_patch,
                                                       {'Cookie': cookie, 'Origin': base}, server=server)
                                              for server in (srv, lan_srv)]
                expected_catalog_denial = (403, dict(ok=False, error=(
                    'Agent baseline editing is only available on the local host' if 'agent_profiles' in catalog_patch else
                    'Routing catalog management is only available on the local host.')))
                tests.append(('paired remote/loopback config rejects catalog keys including unchanged full drafts: ' + str(index),
                              remote_catalog_response == expected_catalog_denial
                              and all(response == expected_catalog_denial for response in loopback_catalog_responses)
                              and paired_catalog_before ==
                              (os.stat(routing_path).st_mtime_ns, open(routing_path, 'rb').read())))
            tests.append(('paired phone may GET heatmap and receives 400 for invalid metrics',
                          phone('/api/heatmap?source=pi', cookie=cookie)[0] == 200
                          and phone('/api/heatmap?source=pi', cookie=cookie)[1]['totals']['tokens'] == 12
                          and phone('/api/heatmap?metric=bogus', cookie=cookie)[0] == 400))
            lan_srv.budget_mod.record_start(run_id='r_phone', agent_id='k3', pid=os.getpid(), pool='kimi', now=fixed_now - 1)
            c_phone_usage, phone_usage = phone('/api/usage?days=2', cookie=cookie)
            tests.append(('paired phone may GET usage and validated run detail', c_phone_usage == 200 and phone('/api/runs/r_phone', cookie=cookie)[0] == 200 and phone('/api/runs/%2e%2e%2foutside', cookie=cookie)[0] == 400))
            tests.append(('v1.0 paired-phone usage omits deferred subscription hygiene keys',
                          c_phone_usage == 200 and not [key for key in phone_usage if 'hygiene' in key]))
            phone_profile = dict(id='forbidden-phone-profile', route='pi', pool='deepseek', model='deepseek/r2',
                                 description='Must not persist.', profile={'baseline_mode': 'preset', 'preset_tier': 3})
            phone_registry_before = open(reg_path, 'rb').read()
            baseline_policy_before = open(routing_path, 'rb').read()
            for patch_profiles in ({'agent_profiles': {}}, {'agent_profiles': {'k3': None}},
                                   {'agent_profiles': {'k3': {'baseline_mode': 'preset', 'preset_tier': 4}}}):
                for method in ('POST', 'PUT'):
                    code, reply = phone('/api/routing/config', method, patch_profiles, cookie=cookie)
                    tests.append(('Round-2 paired routing config cannot bypass host-only baselines: ' + method + str(patch_profiles),
                                  code == 403 and open(routing_path, 'rb').read() == baseline_policy_before))
            for method in ('POST', 'PUT'):
                for server in (srv, lan_srv):
                    code, reply = http_req(base + '/api/routing/config', method=method, body={'agent_profiles': {'k3': None}},
                                          headers={'Origin': base, 'Cookie': cookie}, server=server)
                    tests.append(('Round-2 paired loopback routing config enforces host-only baseline editing: ' + method,
                                  code == 403 and reply['error'] == 'Agent baseline editing is only available on the local host'
                                  and open(routing_path, 'rb').read() == baseline_policy_before))
            paired_override_agent = dict(phone_profile, id='phone-preserve-profile')
            c_host_override, _ = http_req(base + '/api/agents', method='POST', body=paired_override_agent, headers={'Origin': base})
            preserve_policy = open(routing_path, 'rb').read()
            with patch.object(lan_srv.routing_mod, 'save_policy') as paired_prune:
                c_paired_override_delete, _ = phone('/api/agents/phone-preserve-profile', 'DELETE', cookie=cookie)
            tests.append(('Round-2 paired agent deletion leaves host-only profile overrides untouched',
                          c_host_override == c_paired_override_delete == 200 and not paired_prune.called
                          and open(routing_path, 'rb').read() == preserve_policy))
            srv.routing_mod.save_policy({'agent_profiles': {'phone-preserve-profile': None}}, reg_mod=srv.reg_mod)
            phone_registry_before = open(reg_path, 'rb').read()
            tests.append(('Wave-1 paired phones cannot edit agent baselines',
                          phone('/api/agents', 'POST', phone_profile, cookie=cookie)[0] == 403
                          and open(reg_path, 'rb').read() == phone_registry_before))
            phone_rating = {'run_id': 'r_phone', 'label': 'rework'}
            tests.append(('paired phone may POST same-origin outcomes and invalid labels return 400', phone('/api/outcomes', 'POST', phone_rating, cookie=cookie) == (200, {'ok': True, 'run_id': 'r_phone', 'outcome': 'rework'}) and phone('/api/outcomes', 'POST', dict(phone_rating, label='bad'), cookie=cookie)[0] == 400))
            tests.append(('paired outcome POST rejects absent or foreign Origin', phone('/api/outcomes', 'POST', phone_rating, cookie=cookie, origin=False)[0] == 403 and phone('/api/outcomes', 'POST', phone_rating, cookie=cookie, headers={'Origin': 'http://evil.example'})[0] == 403))
            c_phone_ins, phone_ins = phone('/api/insights/main?days=3&tier=all', cookie=cookie)
            tests.append(('paired phone may GET main insights and invalid filters return 400', c_phone_ins == 200 and phone_ins['ok'] is True and 'available' in phone_ins and phone('/api/insights/main?tier=bogus', cookie=cookie)[0] == 400 and phone('/api/insights/main?provenance=bogus', cookie=cookie)[0] == 400 and phone('/api/insights/main')[0] == 401))
            phone_main = {'conversation_id': 'main-phone-1', 'label': 'stalled', 'note': 'from phone'}
            c_phone_main, phone_main_resp = phone('/api/main-outcomes', 'POST', phone_main, cookie=cookie)
            tests.append(('paired phone may POST main outcomes and invalid labels return 400', c_phone_main == 200 and phone_main_resp['ok'] is True and phone_main_resp['conversation_id'] == 'main-phone-1' and phone_main_resp['outcome'] == 'stalled' and phone_main_resp['record']['source'] == 'user' and lan_srv.budget_mod.load_main_outcomes()['main-phone-1']['label'] == 'stalled' and phone('/api/main-outcomes', 'POST', dict(phone_main, label='bad'), cookie=cookie)[0] == 400 and phone('/api/main-outcomes', 'POST', dict(phone_main, conversation_id='a/b'), cookie=cookie)[0] == 400))
            tests.append(('paired main outcome POST rejects absent or foreign Origin', phone('/api/main-outcomes', 'POST', phone_main, cookie=cookie, origin=False)[0] == 403 and phone('/api/main-outcomes', 'POST', phone_main, cookie=cookie, headers={'Origin': 'http://evil.example'})[0] == 403))
            c_phone_src, phone_src_resp = phone('/api/main-outcomes', 'POST', {'conversation_id': 'main-phone-src', 'label': 'clean', 'source': 'inspector'}, cookie=cookie)
            tests.append(('paired main outcome forces source to user', c_phone_src == 200 and phone_src_resp['record']['source'] == 'user' and lan_srv.budget_mod.load_main_outcomes()['main-phone-src']['source'] == 'user'))
            phone('/api/main-outcomes', 'POST', {'conversation_id': 'main-phone-retract', 'label': 'clean'}, cookie=cookie)
            c_phone_retract, _ = phone('/api/main-outcomes', 'POST', {'conversation_id': 'main-phone-retract', 'label': 'unrated'}, cookie=cookie)
            tests.append(('paired main outcome unrated retracts the prior rating', c_phone_retract == 200 and lan_srv.budget_mod.load_main_outcomes()['main-phone-retract']['label'] == 'unrated'))
            phone_verdict = {'workflow_id': 'wf_phone01', 'round_num': 1, 'review_run_id': 'r_phone', 'artifact_run_ids': ['r_phone'], 'verdict': 'accepted', 'note': 'ship'}
            c_phone_verdict, phone_verdict_resp = phone('/api/workflows/verdict', 'POST', dict(phone_verdict, source='inspector'), cookie=cookie)
            phone_verdict_events = [e for e in lan_srv.budget_mod.load_workflow_events() if e.get('workflow_id') == 'wf_phone01' and e.get('ev') == 'verdict']
            tests.append(('paired phone may POST workflow verdict with source forced to user', c_phone_verdict == 200 and phone_verdict_resp['ok'] is True and phone_verdict_resp['record']['source'] == 'user' and bool(phone_verdict_events) and phone_verdict_events[-1]['source'] == 'user' and phone_verdict_events[-1]['verdict'] == 'accepted'))
            tests.append(('paired workflow verdict validates input and rejects bad Origins', phone('/api/workflows/verdict', 'POST', dict(phone_verdict, verdict='bogus'), cookie=cookie)[0] == 400 and phone('/api/workflows/verdict', 'POST', dict(phone_verdict, workflow_id='bad-id'), cookie=cookie)[0] == 400 and phone('/api/workflows/verdict', 'POST', dict(phone_verdict, round_num=0), cookie=cookie)[0] == 400 and phone('/api/workflows/verdict', 'POST', phone_verdict, cookie=cookie, origin=False)[0] == 403 and phone('/api/workflows/verdict', 'POST', phone_verdict, cookie=cookie, headers={'Origin': 'http://evil.example'})[0] == 403))
            c_phone_close, phone_close_resp = phone('/api/workflows/close', 'POST', {'workflow_id': 'wf_phone01', 'closure': 'accepted', 'source': 'orchestrator'}, cookie=cookie)
            phone_close_events = [e for e in lan_srv.budget_mod.load_workflow_events() if e.get('workflow_id') == 'wf_phone01' and e.get('ev') == 'close']
            tests.append(('paired phone may POST workflow close with source forced to user', c_phone_close == 200 and phone_close_resp['ok'] is True and phone_close_resp['record']['source'] == 'user' and bool(phone_close_events) and phone_close_events[-1]['source'] == 'user' and phone_close_events[-1]['closure'] == 'accepted'))
            tests.append(('paired workflow close validates input and rejects bad Origins', phone('/api/workflows/close', 'POST', {'workflow_id': 'wf_phone01', 'closure': 'bogus'}, cookie=cookie)[0] == 400 and phone('/api/workflows/close', 'POST', {'workflow_id': 'bad-id', 'closure': 'accepted'}, cookie=cookie)[0] == 400 and phone('/api/workflows/close', 'POST', {'workflow_id': 'wf_phone01', 'closure': 'accepted'}, cookie=cookie, origin=False)[0] == 403 and phone('/api/workflows/close', 'POST', {'workflow_id': 'wf_phone01', 'closure': 'accepted'}, cookie=cookie, headers={'Origin': 'http://evil.example'})[0] == 403))
            c_cookie_verdict, cookie_verdict_resp = http_req(base + '/api/workflows/verdict', 'POST', dict(phone_verdict, workflow_id='wf_phone02', source='inspector'), {'Cookie': cookie, 'Origin': base}, server=lan_srv)
            tests.append(('paired cookie on loopback forces workflow source to user', c_cookie_verdict == 200 and cookie_verdict_resp['record']['source'] == 'user'))
            extra_reset_path = "/api/budget/extra-reset"
            extra_reset_body = {"pool": "agy", "hours": 18, "note": "tibo X post"}
            with patch.object(lan_srv.budget_mod, "set_extra_reset", create=True) as set_extra, \
                    patch.object(lan_srv.budget_mod, "clear_extra_reset", create=True) as clear_extra, \
                    patch.object(lan_srv, "overview", return_value={"budget": {"extra_reset_updated": True}}):
                reset_at = fixed_now + 18 * 3600
                expected_reset = {"ok": True, "pool": "agy", "extra_reset_at": reset_at,
                                  "extra_reset_note": "tibo X post", "budget": {"extra_reset_updated": True}}
                tests.append(("unpaired LAN caller cannot announce an extra reset",
                              phone(extra_reset_path, "POST", extra_reset_body)[0] == 401
                              and not set_extra.called))
                tests.append(("extra reset rejects foreign local Origin and missing/foreign phone Origins",
                              host_request(extra_reset_path, headers={"Origin": "http://evil.example"},
                                           body=extra_reset_body)[0] == 403
                              and phone(extra_reset_path, "POST", extra_reset_body, cookie=cookie, origin=False)[0] == 403
                              and phone(extra_reset_path, "POST", extra_reset_body, cookie=cookie,
                                        headers={"Origin": "http://evil.example"})[0] == 403
                              and not set_extra.called))
                local_set = host_request(extra_reset_path, body=extra_reset_body)
                tests.append(("local extra reset accepts hours and returns a clean updated budget",
                              local_set == (200, expected_reset) and set_extra.call_count == 1
                              and set_extra.call_args.args == ("agy", reset_at)
                              and set_extra.call_args.kwargs == {"note": "tibo X post"}))
                set_extra.reset_mock()
                invalid_resets = [
                    ("zero hours", dict(extra_reset_body, hours=0)),
                    ("too many hours", dict(extra_reset_body, hours=500)),
                    ("boolean hours", dict(extra_reset_body, hours=True)),
                    ("string hours", dict(extra_reset_body, hours="18")),
                    ("nonfinite hours", dict(extra_reset_body, hours=float("inf"))),
                    ("NaN hours", dict(extra_reset_body, hours=float("nan"))),
                    ("huge hours", dict(extra_reset_body, hours=10 ** 400)),
                    ("past epoch", {"pool": "agy", "extra_reset_at": fixed_now - 1}),
                    ("present epoch", {"pool": "agy", "extra_reset_at": fixed_now}),
                    ("too distant epoch", {"pool": "agy", "extra_reset_at": fixed_now + 14 * 86400 + 1}),
                    ("boolean epoch", {"pool": "agy", "extra_reset_at": True}),
                    ("nonfinite epoch", {"pool": "agy", "extra_reset_at": float("inf")}),
                    ("NaN epoch", {"pool": "agy", "extra_reset_at": float("nan")}),
                    ("missing pool", {"hours": 18}),
                    ("bad pool", dict(extra_reset_body, pool="../agy")),
                    ("empty pool", dict(extra_reset_body, pool="")),
                    ("non-string pool", dict(extra_reset_body, pool=True)),
                    ("noncanonical pool", dict(extra_reset_body, pool="AGY")),
                    ("long pool", dict(extra_reset_body, pool="x" * 33)),
                    ("long note", dict(extra_reset_body, note="x" * 81)),
                    ("non-string note", dict(extra_reset_body, note=None)),
                    ("bad action", dict(extra_reset_body, action="remove")),
                    ("missing time", {"pool": "agy"}),
                    ("ambiguous time", dict(extra_reset_body, extra_reset_at=reset_at)),
                    ("unexpected key", dict(extra_reset_body, source="user")),
                    ("clear with time", dict(extra_reset_body, action="clear")),
                ]
                for invalid_name, invalid_body in invalid_resets:
                    invalid_response = host_request(extra_reset_path, body=invalid_body)
                    tests.append(("extra reset rejects " + invalid_name,
                                  invalid_response[0] == 400 and invalid_response[1]["ok"] is False
                                  and not set_extra.called and not clear_extra.called))
                epoch_set = host_request(extra_reset_path, body={"pool": "agy", "extra_reset_at": reset_at,
                                                               "note": "tibo\n X\x00 post\x7f\x85\u202e"})
                tests.append(("extra reset accepts epoch seconds and strips note control characters",
                              epoch_set == (200, expected_reset) and set_extra.call_args.args == ("agy", reset_at)
                              and set_extra.call_args.kwargs == {"note": "tibo X post"}))
                set_extra.return_value = {"extra_reset_note": "backend note"}
                backend_note_resp = host_request(extra_reset_path, body={"pool": "agy", "hours": 18, "note": "raw"})
                set_extra.return_value = None
                tests.append(("extra reset returns backend-sanitized note when provided",
                              backend_note_resp[0] == 200 and backend_note_resp[1]["extra_reset_note"] == "backend note"))
                boundary_set = host_request(extra_reset_path, body={"pool": "new-pool_1", "hours": 336,
                                                                  "note": "x" * 80})
                tests.append(("extra reset accepts canonical new pools and the hours/note limits",
                              boundary_set[0] == 200 and boundary_set[1]["extra_reset_at"] == fixed_now + 14 * 86400
                              and set_extra.call_args.args == ("new-pool_1", fixed_now + 14 * 86400)
                              and set_extra.call_args.kwargs == {"note": "x" * 80}))
                epoch_boundary = host_request(extra_reset_path, body={"pool": "agy",
                                                                     "extra_reset_at": fixed_now + 14 * 86400})
                tests.append(("extra reset accepts the epoch upper limit and defaults note to empty",
                              epoch_boundary[0] == 200
                              and set_extra.call_args.args == ("agy", fixed_now + 14 * 86400)
                              and set_extra.call_args.kwargs == {"note": ""}))
                local_clear = host_request(extra_reset_path, body={"pool": "agy", "action": "clear"})
                expected_clear = dict(expected_reset, extra_reset_at=None, extra_reset_note="")
                tests.append(("local extra reset clear calls backend and returns cleared fields",
                              local_clear == (200, expected_clear) and clear_extra.call_count == 1
                              and clear_extra.call_args.args == ("agy",) and clear_extra.call_args.kwargs == {}))
                set_extra.reset_mock()
                clear_extra.reset_mock()
                phone_set = phone(extra_reset_path, "POST", extra_reset_body, cookie=cookie)
                phone_clear = phone(extra_reset_path, "POST", {"pool": "agy", "action": "clear"}, cookie=cookie)
                tests.append(("paired phone can set and clear an extra reset with matching Origin",
                              phone_set == (200, expected_reset) and phone_clear == (200, expected_clear)
                              and set_extra.call_count == clear_extra.call_count == 1
                              and set_extra.call_args.args == ("agy", reset_at)
                              and set_extra.call_args.kwargs == {"note": "tibo X post"}
                              and clear_extra.call_args.args == ("agy",)))
            for action, method in (("set", "set_extra_reset"), ("clear", "clear_extra_reset")):
                with patch.object(lan_srv.budget_mod, method, None, create=True):
                    unavailable = host_request(extra_reset_path, body=extra_reset_body if action == "set"
                                               else {"pool": "agy", "action": "clear"})
                tests.append(("extra reset " + action + " returns 501 without backend support",
                              unavailable[0] == 501 and unavailable[1]["ok"] is False))
            c_refresh, _ = phone("/api/budget/refresh", "POST", {}, cookie=cookie)
            c_gate, _ = phone("/api/gate", "POST", {"action": "set_check", "interval": 60}, cookie=cookie)
            _atomic_write_json(os.path.join(wdir, "515151.json"), {"runner_pid": 515151, "state": "running", "kind": "external", "killable": True})
            with patch("os.kill") as kill, \
                    patch.object(fleet_compat, "kill_process_group") as tree_kill, \
                    patch.dict(globals(), {"_verify_external_runner_process": Mock(return_value=True)}):
                c_kill, _ = phone("/api/workers/kill", "POST", {"runner_pid": 515151}, cookie=cookie)
                tests.append(("paired phones can refresh quota, change gate and stop workers with same-origin POSTs",
                              c_refresh == c_gate == c_kill == 200
                              and (tree_kill.call_args == ((515151,), {"force": True}) if fleet_compat.IS_WINDOWS
                                   else kill.call_args.args == (515151, signal.SIGTERM))))
            class RevokingWriteLock:
                def __enter__(self):
                    lan_srv.revoke_devices()

                def __exit__(self, *_args):
                    return False

            with patch.object(lan_srv, "write_lock", RevokingWriteLock()), \
                    patch.object(lan_srv.budget_mod, "set_extra_reset", create=True) as set_extra:
                revoked_reset = phone(extra_reset_path, "POST", extra_reset_body, cookie=cookie)
            tests.append(("extra reset rechecks paired sessions inside the write lock before saving",
                          revoked_reset[0] == 401 and not set_extra.called))
            with lan_srv.lan_lock:
                lan_srv.devices = list(saved_devices)
                lan_srv._save_devices()

            window_mode_path = "/api/budget/window-mode"
            window_mode_body = {"pool": "pi-ultra", "no_5h_window": True}
            with patch.object(lan_srv.budget_mod, "set_override", create=True) as set_wm, \
                    patch.object(lan_srv, "overview", return_value={"budget": {"window_mode_updated": True}}):
                expected_wm = {"ok": True, "pool": "pi-ultra", "no_5h_window": True,
                               "budget": {"window_mode_updated": True}}
                tests.append(("window-mode unpaired LAN caller gets 401 before touching overrides",
                              phone(window_mode_path, "POST", window_mode_body)[0] == 401 and not set_wm.called))
                tests.append(("window-mode rejects foreign local Origin and missing/foreign phone Origins",
                              host_request(window_mode_path, headers={"Origin": "http://evil.example"},
                                           body=window_mode_body)[0] == 403
                              and phone(window_mode_path, "POST", window_mode_body, cookie=cookie, origin=False)[0] == 403
                              and phone(window_mode_path, "POST", window_mode_body, cookie=cookie,
                                        headers={"Origin": "http://evil.example"})[0] == 403
                              and not set_wm.called))
                local_wm = host_request(window_mode_path, body=window_mode_body)
                tests.append(("local window-mode POST returns 200 with exact response shape",
                              local_wm == (200, expected_wm) and set_wm.call_count == 1
                              and set_wm.call_args.args == ("pi-ultra",)
                              and set_wm.call_args.kwargs == {"no_5h_window": True}))
                set_wm.reset_mock()
                invalid_wm = [
                    {},
                    {"pool": "pi-ultra"},
                    {"no_5h_window": True},
                    dict(window_mode_body, note="extra"),
                    dict(window_mode_body, pool="../pi-ultra"),
                    dict(window_mode_body, pool=""),
                    dict(window_mode_body, pool=True),
                    dict(window_mode_body, pool="PI-ULTRA"),
                    dict(window_mode_body, pool="x" * 33),
                    dict(window_mode_body, no_5h_window=1),
                    dict(window_mode_body, no_5h_window="true"),
                    dict(window_mode_body, no_5h_window=None),
                ]
                wm_bad_results = [host_request(window_mode_path, body=b) for b in invalid_wm]
                tests.append(("window-mode rejects malformed bodies with 400 and no write",
                              all(code == 400 and payload.get("ok") is False for code, payload in wm_bad_results)
                              and not set_wm.called))
                for exc_cls, expected_status in ((PermissionError, 403), (ValueError, 400), (RuntimeError, 500)):
                    set_wm.side_effect = exc_cls("synthetic failure")
                    wm_err = host_request(window_mode_path, body=window_mode_body)
                    tests.append((f"window-mode maps {exc_cls.__name__} to {expected_status}",
                                  wm_err[0] == expected_status and wm_err[1]["ok"] is False))
                set_wm.side_effect = None
                set_wm.reset_mock()
                phone_wm_set = phone(window_mode_path, "POST", window_mode_body, cookie=cookie)
                phone_wm_clear = phone(window_mode_path, "POST", {"pool": "pi-ultra", "no_5h_window": False}, cookie=cookie)
                tests.append(("paired phone can set and clear window-mode through LAN POST allowlist",
                              phone_wm_set == (200, expected_wm)
                              and phone_wm_clear[0] == 200
                              and phone_wm_clear[1]["no_5h_window"] is False
                              and set_wm.call_count == 2
                              and set_wm.call_args_list[0].kwargs == {"no_5h_window": True}
                              and set_wm.call_args_list[1].kwargs == {"no_5h_window": False}))

            with patch.object(lan_srv, "write_lock", RevokingWriteLock()), \
                    patch.object(lan_srv.budget_mod, "set_override", create=True) as set_wm_revoked:
                revoked_wm = phone(window_mode_path, "POST", window_mode_body, cookie=cookie)
            tests.append(("window-mode rechecks paired sessions inside the write lock before saving",
                          revoked_wm[0] == 401 and not set_wm_revoked.called))
            with lan_srv.lan_lock:
                lan_srv.devices = list(saved_devices)
                lan_srv._save_devices()

            try:
                lan_srv.budget_mod.set_override("pi-ultra", weekly_rem=88.0, reset_hours=72.0)
                wm_rt_set = phone(window_mode_path, "POST", {"pool": "pi-ultra", "no_5h_window": True}, cookie=cookie)
                wm_set_row = next((r for r in (wm_rt_set[1].get("budget", {}).get("rows") or [])
                                   if r.get("pool") == "pi-ultra"), {})
                saved_wm_on = _load_json_safe(os.path.join(bdir, "overrides.json"), {}).get("pi-ultra") or {}
                wm_rt_clear = host_request(window_mode_path, body={"pool": "pi-ultra", "no_5h_window": False})
                wm_clear_row = next((r for r in (wm_rt_clear[1].get("budget", {}).get("rows") or [])
                                     if r.get("pool") == "pi-ultra"), {})
                saved_wm_off = _load_json_safe(os.path.join(bdir, "overrides.json"), {}).get("pi-ultra") or {}
                tests.append(("window-mode real override round-trip preserves weekly fields and updates budget rows",
                              wm_rt_set[0] == wm_rt_clear[0] == 200
                              and set(wm_rt_set[1]) == {"ok", "pool", "no_5h_window", "budget"}
                              and saved_wm_on.get("no_5h_window") is True
                              and saved_wm_on.get("weekly_rem_pct") == 88.0
                              and wm_set_row.get("no_5h_window") is True
                              and wm_set_row.get("no_5h_manual") is True
                              and "no_5h_window" not in saved_wm_off
                              and saved_wm_off.get("weekly_rem_pct") == 88.0
                              and wm_clear_row.get("no_5h_window") is False))
            finally:
                lan_srv.budget_mod.set_override("pi-ultra", clear=True)
            with patch.object(lan_srv, 'write_lock', RevokingWriteLock()), \
                    patch.object(lan_srv.routing_mod, 'save_policy') as save:
                c_revoked, revoked_routing = phone('/api/routing/config', 'POST', {'mode': 'manual'}, cookie=cookie)
            tests.append(('routing config rechecks paired sessions inside the write lock before saving',
                          c_revoked == 401 and revoked_routing['ok'] is False and not save.called
                          and _load_json_safe(routing_path, None) == phone_config['policy']))
            with lan_srv.lan_lock:
                lan_srv.devices = list(saved_devices)
                lan_srv._save_devices()
            with patch.object(lan_srv, 'write_lock', RevokingWriteLock()), \
                    patch.object(lan_srv.gate_mod, 'load_config') as gate_load:
                c_revoked_gate, revoked_gate = phone('/api/gate', 'POST', {'action': 'clear_session_only', 'all': True}, cookie=cookie)
            tests.append(('gate POST rechecks paired sessions inside the write lock before mutating',
                          c_revoked_gate == 401 and revoked_gate['ok'] is False and not gate_load.called))
            with lan_srv.lan_lock:
                lan_srv.devices = list(saved_devices)
                lan_srv._save_devices()
            with patch.object(lan_srv, 'write_lock', RevokingWriteLock()), \
                    patch.object(lan_srv.budget_mod, 'record_main_outcome') as rec_main:
                c_revoked_main, revoked_main = phone('/api/main-outcomes', 'POST', {'conversation_id': 'main-revoked', 'label': 'clean'}, cookie=cookie)
            tests.append(('main outcome rechecks paired sessions inside the write lock before saving',
                          c_revoked_main == 401 and revoked_main['ok'] is False and not rec_main.called))
            with lan_srv.lan_lock:
                lan_srv.devices = list(saved_devices)
                lan_srv._save_devices()
            with patch.object(lan_srv, 'write_lock', RevokingWriteLock()), \
                    patch.object(lan_srv.budget_mod, 'record_workflow_verdict') as rec_verdict:
                c_revoked_verdict, revoked_verdict = phone('/api/workflows/verdict', 'POST', {'workflow_id': 'wf_phone09', 'verdict': 'accepted'}, cookie=cookie)
            tests.append(('workflow verdict rechecks paired sessions inside the write lock before saving',
                          c_revoked_verdict == 401 and revoked_verdict['ok'] is False and not rec_verdict.called))
            with lan_srv.lan_lock:
                lan_srv.devices = list(saved_devices)
                lan_srv._save_devices()
            with patch.object(lan_srv, 'write_lock', RevokingWriteLock()), \
                    patch.object(lan_srv.budget_mod, 'record_workflow_close') as rec_close:
                c_revoked_close, revoked_close = phone('/api/workflows/close', 'POST', {'workflow_id': 'wf_phone09', 'closure': 'accepted'}, cookie=cookie)
            tests.append(('workflow close rechecks paired sessions inside the write lock before saving',
                          c_revoked_close == 401 and revoked_close['ok'] is False and not rec_close.called))
            with lan_srv.lan_lock:
                lan_srv.devices = list(saved_devices)
                lan_srv._save_devices()
            read_body = FleetHandler._read_json_body

            def revoke_during_body(handler, *args, **kwargs):
                body = read_body(handler, *args, **kwargs)
                lan_srv.revoke_devices()
                return body

            for endpoint in ("/api/budget/refresh", "/api/budget/extra-reset", "/api/gate", "/api/workers/kill", "/api/pair", "/api/outcomes",
                             "/api/routing/config", "/api/agents", "/api/agents/discover",
                             "/api/benchmarks/hint", "/api/benchmarks/run",
                             "/api/benchmarks/fetch", "/api/benchmarks/ref"):
                with lan_srv.lan_lock:
                    lan_srv.devices = list(saved_devices)
                    lan_srv._save_devices()
                with patch.object(FleetHandler, "_read_json_body", new=revoke_during_body), \
                        patch.object(lan_srv, "refresh_budget") as refresh, \
                        patch.object(FleetHandler, "_handle_post_gate") as gate, \
                        patch.object(FleetHandler, "_handle_kill_worker") as kill, \
                        patch.object(lan_srv.routing_mod, 'save_policy') as save, \
                        patch.object(lan_srv, 'bench_run_fn') as run_bench, \
                        patch.object(lan_srv, 'bench_hint_fn') as hint_bench, \
                        patch.object(lan_srv, 'bench_fetch_fn') as fetch_bench, \
                        patch.object(lan_srv, 'bench_ref_fn') as ref_bench:
                    response = phone(endpoint, "POST", {}, cookie=cookie)
                tests.append((endpoint + " rechecks the session after body parsing and rejects mid-body revocation",
                              response == (401, {"ok": False, "error": "This device is not paired. Open the panel address and enter the code from /fleet lan."})
                              and not refresh.called and not gate.called and not kill.called and not save.called
                              and not run_bench.called and not hint_bench.called
                              and not fetch_bench.called and not ref_bench.called))
            for endpoint, payload, recorder in (
                    ("/api/main-outcomes", {'conversation_id': 'main-midbody', 'label': 'clean'}, 'record_main_outcome'),
                    ("/api/workflows/verdict", {'workflow_id': 'wf_phone09', 'verdict': 'accepted'}, 'record_workflow_verdict'),
                    ("/api/workflows/close", {'workflow_id': 'wf_phone09', 'closure': 'accepted'}, 'record_workflow_close')):
                with lan_srv.lan_lock:
                    lan_srv.devices = list(saved_devices)
                    lan_srv._save_devices()
                with patch.object(FleetHandler, "_read_json_body", new=revoke_during_body), \
                        patch.object(lan_srv.budget_mod, recorder) as record_fn:
                    response = phone(endpoint, "POST", payload, cookie=cookie)
                tests.append((endpoint + " rechecks the session after body parsing and rejects mid-body revocation",
                              response == (401, {"ok": False, "error": "This device is not paired. Open the panel address and enter the code from /fleet lan."})
                              and not record_fn.called))
            with lan_srv.lan_lock:
                lan_srv.devices = list(saved_devices)
                lan_srv._save_devices()
            host_only = [("/api/pair/code", "POST"), ("/api/pair/revoke", "POST")] + routing_catalog_mutations
            tests.append(("paired phones cannot edit routing catalogs or issue/revoke pairings",
                          all(phone(path, method, {}, cookie=cookie)[0] == 403 for path, method in host_only)))
            agent_mutations = [(path, method) for path, method in agent_endpoints if method != "GET"]
            registry_before_denials = (os.stat(reg_path).st_mtime_ns, open(reg_path, "rb").read())
            with patch.object(lan_srv, "discover_payload") as discover:
                tests.append(("paired phone agent mutations reject missing, foreign, wrong-port and non-http Origins",
                              all(phone(path, method, {}, cookie=cookie, origin=False)[0] == 403
                                  for path, method in agent_mutations)
                              and all(phone(path, method, {}, cookie=cookie, headers={"Origin": origin})[0] == 403
                                      for path, method in agent_mutations
                                      for origin in ("http://evil.example", f"https://{phone_ip}:{port}",
                                                     f"http://{phone_ip}:{port + 1}", phone_base + "/path"))
                              and not discover.called))
            tests.append(("paired phone agent deletion rejects empty IDs and path traversal",
                          all(phone("/api/agents/" + aid, "DELETE", cookie=cookie)[0] in (400, 403)
                              for aid in ("", ".", "..", "%2e%2e", "%2e%2e%2foutside",
                                          "phone-test/child", "%2fphone-test", "%5coutside", "%20"))))
            phone_agent = {
                "id": "phone-test", "route": "pi", "pool": "deepseek", "model": "deepseek/r2",
                "thinking_levels": ["low", "high"], "default_thinking": "high", "fast_thinking": "low",
                "aliases": ["phone-alias"], "in_roster": False,
                "description": "Phone registered worker for long-context analysis.",
            }
            tests.append(("paired phone registration still validates agent IDs, routes and pools",
                          all(phone("/api/agents", "POST", dict(phone_agent, **invalid), cookie=cookie)[0] == 400
                              for invalid in ({"id": ""}, {"id": "../outside"}, {"id": "bad\\id"},
                                              {"route": "pi;echo injected"}, {"pool": ""}))
                          and registry_before_denials ==
                          (os.stat(reg_path).st_mtime_ns, open(reg_path, "rb").read())))
            lan_srv.discover_fn = fake_discover
            calls_before_phone_scan = disc_calls[0]
            c_cached, cached_discovery = phone("/api/agents/discover", cookie=cookie)
            calls_after_cached_get = disc_calls[0]
            c_scan, phone_discovery = phone("/api/agents/discover", "POST", {}, cookie=cookie)
            c_cached_scan, cached_scan = phone("/api/agents/discover", cookie=cookie)
            tests.append(("paired phones may read cached discovery and scan models with same-origin POST",
                          c_cached == c_scan == c_cached_scan == 200
                          and cached_discovery["scanned_at"] is None
                          and calls_after_cached_get == calls_before_phone_scan
                          and disc_calls[0] == calls_before_phone_scan + 1
                          and phone_discovery["ok"] is True and len(phone_discovery["harnesses"]) == 5
                          and cached_scan == phone_discovery))
            c_phone_add, phone_add = phone("/api/agents", "POST", phone_agent, cookie=cookie)
            c_phone_edit, phone_edit = phone("/api/agents", "POST",
                                              dict(phone_agent, model="deepseek/r3", aliases=["phone-updated"]),
                                              cookie=cookie)
            edited_registry = _load_json_safe(reg_path, {})
            c_phone_delete, phone_delete = phone("/api/agents/phone-test", "DELETE", cookie=cookie)
            deleted_registry = _load_json_safe(reg_path, {})
            tests.append(("paired phones may register, edit and delete agents with alias cleanup",
                          c_phone_add == c_phone_edit == c_phone_delete == 200
                          and phone_add.get("agent_id") == phone_edit.get("agent_id") == "phone-test"
                          and edited_registry["agents"]["phone-test"]["model"] == "deepseek/r3"
                          and edited_registry["aliases"].get("phone-updated") == "phone-test"
                          and "phone-alias" not in edited_registry["aliases"]
                          and phone_delete.get("deleted") == "phone-test"
                          and "phone-test" not in deleted_registry["agents"]
                          and "phone-updated" not in deleted_registry["aliases"]
                          and rules_fingerprint() == rules_before))
            for path, method, payload, handler in (
                    ("/api/agents", "POST", phone_agent, "_handle_post_agent"),
                    ("/api/agents/phone-test", "DELETE", None, "_handle_delete_agent")):
                with patch.object(lan_srv, "write_lock", RevokingWriteLock()), \
                        patch.object(lan_srv.reg_mod, "save_registry") as save:
                    response = phone(path, method, payload, cookie=cookie)
                tests.append((handler + " rechecks paired sessions inside the write lock before saving",
                              response[0] == 401 and not save.called))
                with lan_srv.lan_lock:
                    lan_srv.devices = list(saved_devices)
                    lan_srv._save_devices()
            tests.append(("all phone mutations reject missing, foreign, wrong-port and non-http Origins",
                          all(phone(path, method, {}, cookie=cookie, origin=False)[0] == 403
                              for path, method in [("/api/gate", "POST"), ("/api/budget/refresh", "POST"),
                                                   ("/api/workers/kill", "POST"), ("/api/agents/test", "DELETE")])
                          and all(phone("/api/gate", "POST", {}, cookie=cookie, headers={"Origin": origin})[0] == 403
                                  for origin in ("http://evil.example", f"https://{phone_ip}:{port}",
                                                 f"http://{phone_ip}:{port + 1}", phone_base + "/path"))))
            tests.append(("DNS rebinding, malformed Host and incorrect Host port are rejected even with a valid cookie",
                          all(phone("/api/overview", cookie=cookie, host=host)[0] == 403 for host in
                              (f"evil.example:{port}", f"127.0.0.1:{port}", f"{phone_ip}:{port + 1}",
                               f"{phone_ip}:{port}@evil.example", f"{phone_ip}:{port}/", "localhost.evil", phone_ip))))
            with patch.object(lan_srv, "server_address", ("0.0.0.0", 80)):
                tests.append(("portless LAN Host is accepted only on HTTP port 80",
                              phone("/api/overview", cookie=cookie, host=phone_ip)[0] == 200))
            proxy_headers = ("X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto", "Forwarded", "CF-Connecting-IP", "X-Real-IP")
            tests.append(("remote requests reject every forwarded proxy header, including empty values",
                          all(phone("/api/overview", cookie=cookie, headers={name: value})[0] == 403
                              for name in proxy_headers for value in ("", "127.0.0.1"))))
            for server in (srv, lan_srv):
                for method, path in (("GET", "/"), ("GET", "/api/health"), ("GET", "/api/overview"),
                                     ("POST", "/api/gate"), ("POST", "/api/pair/code"), ("DELETE", "/api/agents/test")):
                    tests.append((f"loopback {method} {path} rejects all proxy headers in lan={server.lan} mode",
                                  all(http_req(base + path, method, {}, {name: value}, server=server)
                                      == (403, {"ok": False, "error": "Forwarded proxy headers rejected"})
                                      for name in proxy_headers for value in ("", "192.168.5.99"))))
            local_headers = {"Cookie": cookie}
            _, untrusted_ov = host_request("/api/overview", "GET", local_headers)
            tests.append(("paired cookie on loopback loses host-only endpoints and LAN metadata",
                          all(host_request(path, method, local_headers, {})[0] == 403 for path, method in host_only)
                          and untrusted_ov["viewer"] == {"local": True, "trusted_local": False, "can_manage_agents": False}
                          and "lan" not in untrusted_ov))
            tests.append(('routing catalogs remain host-only with a paired cookie on loopback in both server modes',
                          all(http_req(base + path, method, {}, {'Cookie': cookie, 'Origin': base}, server=server)[0] == 403
                              for server in (srv, lan_srv) for path, method in routing_catalog_mutations)))
            tests.append(("local CSRF permits missing Origin but requires Host-exact loopback origins when supplied",
                          host_request("/api/pair/code", headers={"Origin": base})[0] == 200
                          and all(host_request("/api/pair/code", headers={"Origin": origin})[0] == 403
                                  for origin in (f"http://localhost:{port}", f"http://127.0.0.1:{port + 1}", "https://evil.example"))
                          and http_req(base + "/api/pair/code", "POST", {}, server=srv)[0] == 409))
            restored = FleetHTTPServer(("0.0.0.0", port), FleetHandler, lan=True, auto_refresh=False,
                                       interfaces_fn=lambda: interfaces, bind_and_activate=False)
            try:
                tests.append(("hashed phone sessions survive server recreation without storing raw tokens",
                              restored.find_device(token) is not None and restored.pairing is None))
            finally:
                restored.server_close()
            clock.return_value = fixed_now + DEVICE_ACCESS_SEC
            tests.append(("expired phone cookie is rejected at the 30-day boundary", phone("/api/overview", cookie=cookie)[0] == 401))
            clock.return_value = fixed_now
            # Recreate active state after the expiry test pruned it in memory.
            lan_srv.devices = saved_devices
            c_revoke, revoked = host_request("/api/pair/revoke")
            tests.append(("revoke immediately signs out phones, clears outstanding code and persists an empty device list",
                          c_revoke == 200 and revoked == {"ok": True, "revoked": 1}
                          and phone("/api/overview", cookie=cookie)[0] == 401 and lan_srv.pairing is None
                          and lan_srv.pairing_status()["active"] is False and read_lan_settings()["devices"] == []))
            for _ in range(MAX_PAIRED_DEVICES + 1):
                code = lan_srv.issue_pairing_code()["code"]
                assert lan_srv.redeem_pairing_code(code, "Browser")["ok"]
            tests.append(("paired device storage is capped at sixteen hashed sessions",
                          lan_srv.device_count() == MAX_PAIRED_DEVICES and len(read_lan_settings()["devices"]) == MAX_PAIRED_DEVICES))
            lan_srv.revoke_devices()
            _atomic_write_json(_panel_state_path(), {"port": port, "pid": 424242})
            local_requests = []

            def local_open(request, **_kwargs):
                local_requests.append(request)
                _, payload = http_req(request.full_url, request.get_method(), json.loads(request.data), server=lan_srv)
                return io.BytesIO(json.dumps(payload).encode())

            cli_results = []
            with patch(__name__ + ".probe_health", return_value={"port": port, "pid": 424242}), \
                    patch(__name__ + "._direct_opener") as opener:
                opener.return_value.open.side_effect = local_open
                for revoke in (False, True):
                    output = io.StringIO()
                    with redirect_stdout(output):
                        rc = cmd_pair(as_json=True, revoke=revoke)
                    cli_results.append((rc, json.loads(output.getvalue())))
            tests.append(("pair/revoke CLI use the saved port and Origin-free local POSTs with clean JSON output",
                          all(rc == 0 and result["ok"] for rc, result in cli_results)
                          and re.fullmatch(r"[0-9]{6}", cli_results[0][1]["code"]) is not None
                          and cli_results[1][1]["revoked"] == 0
                          and all(req.get_method() == "POST" and req.get_header("Origin") is None
                                  and req.full_url.startswith(base) for req in local_requests)))
            if fcntl is not None:
                real_read_settings = read_lan_settings
                real_file_lock = _file_lock
                for first_key in ("networks", "devices"):
                    set_lan_networks(["10.66.0.0/24"])
                    with lan_srv.lan_lock:
                        lan_srv.devices = list(saved_devices)
                        lan_srv._save_devices()
                    snapshot_read = threading.Event()
                    release_writer = threading.Event()
                    other_attempted = threading.Event()
                    writer_errors = []
                    first_name = "settings-" + first_key

                    def paused_read(*args, **kwargs):
                        settings = real_read_settings(*args, **kwargs)
                        if threading.current_thread().name == first_name and not snapshot_read.is_set():
                            snapshot_read.set()
                            if not release_writer.wait(3):
                                raise RuntimeError("settings writer was not released")
                        return settings

                    @contextmanager
                    def observed_lock(name):
                        if name == "panel-lan.lock" and threading.current_thread().name != first_name:
                            other_attempted.set()
                        with real_file_lock(name):
                            yield

                    def settings_writer(key):
                        try:
                            if key == "networks":
                                set_lan_networks(["10.77.0.0/24"])
                            else:
                                lan_srv.revoke_devices()
                        except Exception as exc:
                            writer_errors.append(exc)

                    second_key = "devices" if first_key == "networks" else "networks"
                    first_writer = threading.Thread(target=settings_writer, args=(first_key,), name=first_name)
                    second_writer = threading.Thread(target=settings_writer, args=(second_key,), name="settings-" + second_key)
                    with patch(__name__ + ".read_lan_settings", side_effect=paused_read), \
                            patch(__name__ + "._file_lock", new=observed_lock):
                        try:
                            first_writer.start()
                            assert snapshot_read.wait(3), "first settings writer never read under its lock"
                            second_writer.start()
                            assert other_attempted.wait(3), "second settings writer never attempted its lock"
                        finally:
                            release_writer.set()
                            first_writer.join(3)
                            if second_writer.ident is not None:
                                second_writer.join(3)
                    tests.append((f"concurrent networks/revoke updates preserve both keys without resurrecting devices ({first_key} first)",
                                  not writer_errors and not first_writer.is_alive() and not second_writer.is_alive()
                                  and read_lan_settings() == {"networks": ["10.77.0.0/24"], "devices": []}
                                  and (fleet_compat.IS_WINDOWS or os.stat(os.path.join(pdir, "panel-lan.json")).st_mode & 0o777 == 0o600)))
                set_lan_networks(["10.66.0.0/24"])
        finally:
            lan_srv.server_close()

        # 9. Lifecycle control flow with fake process/health/signal contracts only.
        daemon_alive = False
        daemon_lan = False
        fake_pid = 424242
        proc = Mock(pid=fake_pid)
        proc.poll.return_value = None

        def fake_spawn(command, **_kwargs):
            nonlocal daemon_alive, daemon_lan
            daemon_alive = True
            daemon_lan = "--lan" in command
            _atomic_write_json(_panel_state_path(), {"port": DEFAULT_PORT, "pid": fake_pid, "lan": daemon_lan})
            return proc

        def fake_health(port, **_kwargs):
            return {"ok": True, "app": APP_ID, "port": port, "pid": fake_pid, "lan": daemon_lan} if daemon_alive else None

        def fake_kill(pid, sig):
            nonlocal daemon_alive
            assert (pid, sig) == (fake_pid, signal.SIGTERM)
            daemon_alive = False

        with patch("subprocess.Popen", side_effect=fake_spawn) as spawn, \
                patch(__name__ + ".probe_health", side_effect=fake_health), \
                patch(__name__ + "._pid_alive", side_effect=lambda pid: daemon_alive), \
                patch("os.kill", side_effect=fake_kill):
            results = []
            for command in (lambda: cmd_ensure(DEFAULT_PORT, as_json=True),
                            lambda: cmd_ensure(DEFAULT_PORT, as_json=True), lambda: cmd_stop(as_json=True)):
                out = io.StringIO()
                with redirect_stdout(out):
                    rc = command()
                results.append((rc, json.loads(out.getvalue())))
            j1, j2, j3 = [d for _, d in results]
            tests.append(("mocked daemon ensure -> reuse -> stop lifecycle works without launching processes",
                          all(rc == 0 for rc, _ in results) and j1["already_running"] is False
                          and j2["already_running"] is True and j1["pid"] == j2["pid"]
                          and j3["stopped"] is True and spawn.call_count == 1 and not daemon_alive
                          and all(spawn.call_args.kwargs.get(key) == value
                                  for key, value in fleet_compat.detached_popen_kwargs().items())))
            with patch(__name__ + "._read_interfaces", return_value=interfaces):
                upgrade_results = []
                for command in (lambda: cmd_ensure(DEFAULT_PORT, as_json=True),
                                lambda: cmd_ensure(DEFAULT_PORT, as_json=True, lan=True),
                                lambda: cmd_ensure(DEFAULT_PORT, as_json=True),
                                lambda: cmd_ensure(DEFAULT_PORT, as_json=True, networks="10.66.0.0/24"),
                                lambda: cmd_ensure(DEFAULT_PORT, as_json=True, networks="none"),
                                lambda: cmd_ensure(DEFAULT_PORT, as_json=True, lan=True, restart=True)):
                    output = io.StringIO()
                    with redirect_stdout(output):
                        rc = command()
                    upgrade_results.append((rc, json.loads(output.getvalue())))
                u1, u2, u3, u4, u5, u6 = [data for _, data in upgrade_results]
                tests.append(("ensure --lan upgrades loopback daemons; plain ensure preserves a running LAN daemon",
                              all(rc == 0 for rc, _ in upgrade_results) and u1["lan"] is False and u1["lan_urls"] == []
                              and u2["lan"] is True and not u2["already_running"]
                              and u3["already_running"] and u3["lan"] and bool(u3["lan_urls"])))
                tests.append(("ensure --networks restarts cleanly, preserves LAN mode and supports none/--restart",
                              not u4["already_running"] and u4["networks"] == ["10.66.0.0/24"]
                              and f"http://10.66.0.2:{DEFAULT_PORT}/" in u4["lan_urls"]
                              and not u5["already_running"] and u5["networks"] == [] and u5["lan"] is True
                              and f"http://10.66.0.2:{DEFAULT_PORT}/" not in u5["lan_urls"]
                              and not u6["already_running"] and spawn.call_count == 6))
                output = io.StringIO()
                with redirect_stdout(output):
                    invalid_rc = cmd_ensure(DEFAULT_PORT, networks="::/0", as_json=True, lan=True)
                tests.append(("invalid ensure --networks returns JSON failure without stopping the daemon",
                              invalid_rc == 1 and json.loads(output.getvalue())["ok"] is False
                              and daemon_alive and spawn.call_count == 6))
                with redirect_stdout(io.StringIO()):
                    cmd_stop(as_json=True)
                if fcntl is not None:
                    spawn_entered = threading.Event()
                    release_spawn = threading.Event()
                    second_attempted = threading.Event()
                    concurrent_results = []
                    concurrent_errors = []
                    concurrent_output = []
                    real_lifecycle_lock = _file_lock
                    spawns_before = spawn.call_count

                    def blocked_spawn(command, **kwargs):
                        spawn_entered.set()
                        if not release_spawn.wait(3):
                            raise RuntimeError("mock daemon spawn was not released")
                        return fake_spawn(command, **kwargs)

                    @contextmanager
                    def observed_lifecycle_lock(name):
                        if name == "panel-lifecycle.lock" and threading.current_thread().name == "ensure-second":
                            second_attempted.set()
                        with real_lifecycle_lock(name):
                            yield

                    def ensure_concurrently():
                        try:
                            concurrent_results.append(cmd_ensure(DEFAULT_PORT, lan=True, as_json=True))
                        except Exception as exc:
                            concurrent_errors.append(exc)

                    spawn.side_effect = blocked_spawn
                    first_ensure = threading.Thread(target=ensure_concurrently, name="ensure-first")
                    second_ensure = threading.Thread(target=ensure_concurrently, name="ensure-second")
                    with patch(__name__ + "._file_lock", new=observed_lifecycle_lock), \
                            patch("builtins.print", side_effect=lambda value: concurrent_output.append(json.loads(value))):
                        try:
                            first_ensure.start()
                            assert spawn_entered.wait(3), "first ensure never began its spawn"
                            second_ensure.start()
                            assert second_attempted.wait(3), "second ensure never attempted its lifecycle lock"
                        finally:
                            release_spawn.set()
                            first_ensure.join(3)
                            if second_ensure.ident is not None:
                                second_ensure.join(3)
                    tests.append(("concurrent ensure --lan calls serialize and spawn exactly one daemon",
                                  not concurrent_errors and concurrent_results == [0, 0]
                                  and not first_ensure.is_alive() and not second_ensure.is_alive()
                                  and spawn.call_count == spawns_before + 1 and len(concurrent_output) == 2
                                  and sorted(info["already_running"] for info in concurrent_output) == [False, True]
                                  and all(info["lan"] is True and info["pid"] == fake_pid for info in concurrent_output)))
                    with redirect_stdout(io.StringIO()):
                        cmd_stop(as_json=True)
        # A stalled header/body exits through BaseHTTPRequestHandler's timeout handler.
        class StalledStream(io.BytesIO):
            def __init__(self, raw, stall_headers):
                super().__init__(raw)
                self.stall_headers = stall_headers

            def readline(self, *args):
                if self.stall_headers:
                    raise socket.timeout("offline stalled headers")
                return super().readline(*args)

            def read(self, *args):
                raise socket.timeout("offline stalled body")

        class StalledConnection(MemoryConnection):
            def __init__(self, raw, stall_headers):
                super().__init__(raw)
                self.stall_headers = stall_headers

            def makefile(self, *_args, **_kwargs):
                return StalledStream(self.raw, self.stall_headers)

        for stall_headers in (True, False):
            stalled = StalledConnection((f"POST /api/gate HTTP/1.0\r\nHost: 127.0.0.1:{port}\r\n"
                                         "Content-Length: 2\r\n\r\n").encode(), stall_headers)
            with patch.object(FleetHandler, "_handle_post_gate") as mutation:
                FleetHandler(stalled, ("127.0.0.1", 12345), srv)
            tests.append(("stalled " + ("headers" if stall_headers else "body") + " time out without executing a mutation",
                          stalled.timeout == 10.0 and not mutation.called
                          and (not stalled.output if stall_headers else b'500' in stalled.output)))
        tests.append(("every HTTP connection receives the ten-second socket read timeout",
                      bool(memory_timeouts) and set(memory_timeouts) == {10.0}))
        tests.append(("deterministic tests make zero live subprocess or network calls", all(g.call_count == 0 for g in guards)))
        deterministic.close()
        # 10. Real loopback HTTP, still with injected collectors and redirected rules.
        real_now = time.time()
        real_fixture = dict(fixture, collected_at=real_now, pools={
            "kimi": dict(fixture["pools"]["kimi"], weekly_resets_at=real_now + 48 * 3600,
                         window_5h_resets_at=real_now + 3600),
        })
        snapshot_path = os.path.join(bdir, "snapshot.json")
        _atomic_write_json(snapshot_path, real_fixture)
        loop_started = threading.Event()
        loop_release = threading.Event()

        def loop_refresh(now):
            loop_started.set()
            if not loop_release.wait(3):
                raise RuntimeError("shutdown test collector was not released")
            result = dict(real_fixture, collected_at=now)
            _atomic_write_json(snapshot_path, result)
            return result

        def live_req(url, *, method="GET", body=None):
            raw = None if body is None else json.dumps(body).encode("utf-8")
            req = urllib.request.Request(url, data=raw, method=method,
                                         headers={"Content-Type": "application/json"})
            with _direct_opener().open(req, timeout=5) as response:
                return response.status, json.loads(response.read())

        loop_srv = FleetHTTPServer(("127.0.0.1", 0), FleetHandler, refresh_fn=loop_refresh,
                                   auto_refresh_poll_sec=0)
        loop_rules = isolate_rules(loop_srv)
        loop_thread = threading.Thread(target=loop_srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        loop_thread.start()
        loop_base = f"http://127.0.0.1:{loop_srv.server_address[1]}"
        stopper = None
        try:
            with patch.object(loop_srv.budget_mod, "collect_live_snapshot", side_effect=AssertionError("live collectors forbidden")) as collectors:
                c_health, health = live_req(f"{loop_base}/api/health")
                c_overview, overview = live_req(f"{loop_base}/api/overview")
                tests.append(("real 127.0.0.1:0 HTTP serves health and fresh cached overview without live collectors",
                              c_health == c_overview == 200 and health["app"] == APP_ID
                              and health["port"] == loop_srv.server_address[1]
                              and overview["budget"]["collected_at"] == real_now
                              and not loop_started.is_set() and collectors.call_count == 0))
                agent_body = dict(registry["agents"]["k3"], id="loop-test", aliases=[], in_roster=True)
                c_add, added = live_req(f"{loop_base}/api/agents", method="POST", body=agent_body)
                with open(temp_rules, encoding="utf-8") as f:
                    added_to_temp_rules = "loop-test" in f.read()
                c_delete, deleted = live_req(f"{loop_base}/api/agents/loop-test", method="DELETE")
                tests.append(("real loopback agent CRUD syncs only the temporary roster",
                              c_add == c_delete == 200 and added["synced"] and deleted["synced"]
                              and added_to_temp_rules and loop_rules.call_count == 2
                              and rules_fingerprint() == rules_before))

                _atomic_write_json(snapshot_path, dict(real_fixture, collected_at=time.time() - 301))
                live_req(f"{loop_base}/api/overview")
                assert loop_started.wait(3), "loopback collector never started"
                worker = loop_srv._auto_refresh_thread
                join_started = threading.Event()
                drain_done = threading.Event()
                real_join = worker.join

                def observed_join(timeout=None):
                    join_started.set()
                    return real_join(timeout=timeout)

                def drain_shutdown():
                    loop_srv.shutdown()
                    drain_done.set()

                with patch.object(worker, "join", side_effect=observed_join) as join:
                    stopper = threading.Thread(target=drain_shutdown)
                    stopper.start()
                    assert join_started.wait(3), "shutdown never joined its active collector"
                    waited_for_collector = not drain_done.is_set() and worker.is_alive()
                    loop_release.set()
                    stopper.join(4)
                    loop_thread.join(3)
                    tests.append(("real HTTP shutdown drains active collector with a bounded 2-second join",
                                  waited_for_collector and drain_done.is_set() and not worker.is_alive()
                                  and not loop_srv.refresh_in_flight and loop_srv.stop_event.is_set()
                                  and join.call_args.kwargs == {"timeout": 2.0} and collectors.call_count == 0))
        finally:
            loop_release.set()
            if stopper:
                stopper.join(4)
            if loop_thread.is_alive():
                loop_srv.shutdown()
            loop_srv.server_close()
            loop_thread.join(3)

        # Closing a server without serve_forever must drain active work as well.
        loop_started.clear()
        loop_release.clear()
        stale_fixture = dict(real_fixture, collected_at=time.time() - 301)
        _atomic_write_json(snapshot_path, stale_fixture)
        close_srv = FleetHTTPServer(("127.0.0.1", 0), FleetHandler, refresh_fn=loop_refresh, bind_and_activate=False,
                                    auto_refresh_poll_sec=0)
        close_done = threading.Event()
        closer = None
        try:
            close_srv.maybe_auto_refresh(stale_fixture, now=time.time())
            assert loop_started.wait(3), "close test collector never started"
            worker = close_srv._auto_refresh_thread
            join_started.clear()
            real_join = worker.join

            def drain_close():
                close_srv.server_close()
                close_done.set()

            with patch.object(worker, "join", side_effect=observed_join) as join:
                closer = threading.Thread(target=drain_close)
                closer.start()
                assert join_started.wait(3), "server_close never joined its active collector"
                waited_for_collector = not close_done.is_set() and worker.is_alive()
                loop_release.set()
                closer.join(4)
                tests.append(("server_close drains active collector without holding the state lock",
                              waited_for_collector and close_done.is_set() and not worker.is_alive()
                              and not close_srv.refresh_in_flight and join.call_args.kwargs == {"timeout": 2.0}))
        finally:
            loop_release.set()
            if closer:
                closer.join(4)
            close_srv.server_close()

        # 11. Real detached CLI lifecycle. Audit hooks forbid collector subprocesses
        # and non-loopback networking in both the CLI child and its detached daemon.
        audit_dir = os.path.join(td, "audit")
        os.makedirs(audit_dir)
        violation_path = os.path.join(audit_dir, "forbidden-io.log")
        script_path = os.path.realpath(__file__)
        audit_source = _audit_hook_source(script_path, violation_path)

        def _sim_audit_guard(source):
            import builtins as _builtins
            written = []

            class _FakeFile:
                def write(self, text):
                    written.append(text)

                def __enter__(self):
                    return self

                def __exit__(self, *_exc):
                    return False

            body = "\n".join(line for line in source.splitlines() if not line.startswith("sys.addaudithook("))
            ns = {"__builtins__": {**vars(_builtins), "open": lambda *_a, **_k: _FakeFile()}}
            exec(body, ns)
            guard = ns["guard"]

            def blocked(event, args):
                try:
                    guard(event, args)
                    return False
                except RuntimeError:
                    return True
            return blocked, written

        win_guard, win_written = _sim_audit_guard(_audit_hook_source(script_path, violation_path, platform="win32"))
        win_allowed = (
            not win_guard("subprocess.Popen", (sys.executable, f'"{sys.executable}" "{script_path}" serve --port 0', None, None))
            and not win_guard("subprocess.Popen", (None, f'{sys.executable} "{script_path}" serve', None, None))
            and not win_guard("subprocess.Popen", (sys.executable, [sys.executable, script_path, "serve", "--port", "0"], None, None))
            and not win_guard("subprocess.Popen", (None, "taskkill /T /F /PID 4321", None, None))
            and not win_guard("subprocess.Popen", ("C:\\Windows\\System32\\taskkill.exe", '"C:\\Windows\\System32\\taskkill.exe" /PID 4321', None, None))
        )
        win_blocked = (
            win_guard("subprocess.Popen", (sys.executable, f'"{sys.executable}" "{script_path}" stop --json', None, None))
            and win_guard("subprocess.Popen", (sys.executable, [sys.executable, script_path, "stop"], None, None))
            and win_guard("subprocess.Popen", (None, "curl https://example.com", None, None))
            and len(win_written) == 3
        )
        posix_guard, _ = _sim_audit_guard(_audit_hook_source(script_path, violation_path, platform="darwin"))
        posix_ok = (
            not posix_guard("subprocess.Popen", (sys.executable, [sys.executable, script_path, "serve"], None, None))
            and posix_guard("subprocess.Popen", (sys.executable, f"{sys.executable} {script_path} serve", None, None))
            and posix_guard("subprocess.Popen", ("taskkill", ["taskkill", "/PID", "1"], None, None))
        )
        tests.append(("audit hook allows Windows str/list serve + taskkill stop, blocks others and stays strict on POSIX",
                      win_allowed and win_blocked and posix_ok))
        with open(os.path.join(audit_dir, "sitecustomize.py"), "w", encoding="utf-8") as f:
            f.write(audit_source)
        _atomic_write_json(snapshot_path, dict(real_fixture, collected_at=time.time()))
        with open(snapshot_path, "rb") as f:
            daemon_snapshot_before = (os.stat(snapshot_path).st_mtime_ns, f.read())
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            free_port = sock.getsockname()[1]
        sub_env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", PYTHONNOUSERSITE="1",
                       PYTHONPATH=audit_dir + (os.pathsep + os.environ["PYTHONPATH"] if os.environ.get("PYTHONPATH") else ""))
        lifecycle = []
        daemon_overview = None
        try:
            for command in (("ensure", "--port", str(free_port), "--json"),
                            ("ensure", "--port", str(free_port), "--json"), ("stop", "--json")):
                result = subprocess.run([sys.executable, script_path, *command], capture_output=True,
                                        text=True, env=sub_env, timeout=15)
                lifecycle.append((result.returncode, json.loads(result.stdout)))
                if len(lifecycle) == 1 and lifecycle[0][1].get("ok"):
                    _, daemon_overview = live_req(f"http://127.0.0.1:{free_port}/api/overview")
            j1, j2, j3 = [data for _, data in lifecycle]
            tests.append(("real detached daemon ensure -> reuse -> stop lifecycle on isolated free port",
                          all(rc == 0 for rc, _ in lifecycle) and j1["already_running"] is False
                          and j2["already_running"] is True and j1["pid"] == j2["pid"]
                          and j1["port"] == free_port and j3["stopped"] is True
                          and daemon_overview is not None and not daemon_overview["budget"]["refreshing"]
                          and probe_health(free_port, timeout=0.4) is None))
        finally:
            # Never signal or stop anything except the daemon recorded in this temp panel dir.
            if os.path.exists(_panel_state_path()):
                subprocess.run([sys.executable, script_path, "stop", "--json"], capture_output=True,
                               text=True, env=sub_env, timeout=15)
        with open(snapshot_path, "rb") as f:
            daemon_snapshot_after = (os.stat(snapshot_path).st_mtime_ns, f.read())
        tests.append(("real daemon tests run no external collectors or internet calls",
                      not os.path.exists(violation_path) and daemon_snapshot_after == daemon_snapshot_before))
        tests.append(("full self-test leaves live rules/AGENTS.md content and metadata untouched",
                      rules_fingerprint() == rules_before))
        assert rules_fingerprint() == rules_before, "self-test modified live rules/AGENTS.md"

        for k, v in env_backup.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    failed = [name for name, ok in tests if not ok]
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    print(f"Summary: {len(tests) - len(failed)}/{len(tests)} passed")
    return 1 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Standalone local WebUI server for agy-fleet.")
    parser.add_argument("--self-test", action="store_true", help="Run offline HTTP & daemon integration tests")
    sub = parser.add_subparsers(dest="cmd")

    p_sv = sub.add_parser("serve", help="Run foreground HTTP server")
    p_sv.add_argument("--port", type=int, default=DEFAULT_PORT)
    p_sv.add_argument("--lan", action="store_true")

    p_en = sub.add_parser("ensure", help="Ensure background daemon is running and optionally open browser")
    p_en.add_argument("--port", type=int, default=DEFAULT_PORT)
    p_en.add_argument("--open", action="store_true")
    p_en.add_argument("--json", action="store_true")
    p_en.add_argument("--lan", action="store_true")
    p_en.add_argument("--networks", help="Comma-separated extra IPv4 CIDRs, or none")
    p_en.add_argument("--restart", action="store_true")

    for name in ("pair", "revoke"):
        p_pair = sub.add_parser(name, help="Issue a one-time pairing code" if name == "pair" else "Sign out paired devices")
        p_pair.add_argument("--port", type=int, default=None, help="Defaults to the saved panel port")
        p_pair.add_argument("--json", action="store_true")

    p_st = sub.add_parser("stop", help="Stop running background panel daemon")
    p_st.add_argument("--json", action="store_true")

    args = parser.parse_args()
    if args.self_test:
        return run_self_tests()
    if args.cmd == "serve":
        return cmd_serve(args.port, lan=args.lan)
    if args.cmd == "ensure":
        return cmd_ensure(args.port, open_browser=args.open, as_json=args.json,
                          lan=args.lan, networks=args.networks, restart=args.restart)
    if args.cmd in ("pair", "revoke"):
        return cmd_pair(args.port, as_json=args.json, revoke=args.cmd == "revoke")
    if args.cmd == "stop":
        return cmd_stop(as_json=args.json)
    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
