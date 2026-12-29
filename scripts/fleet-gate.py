#!/usr/bin/env python3
"""Deterministic fleet controller and English-only gate for agy.

Modes:
  --mode agent [--text TEXT]      Validate an outgoing prompt to another agent (stdin if --text omitted).
  --mode doc --path PATH [--cwd DIR]
                                  Validate text being written to PATH (stdin if --text omitted).
  --mode hook                     Antigravity PreToolUse hook (stdin JSON -> stdout JSON).
  --mode slash                    PreInvocation hook for `/fleet ...` and legacy `/gate ...` (zero-token).
  --cmd "ARGS"                    Run a fleet subcommand directly (e.g. --cmd "gate auto 30m").
  --self-test                     Run built-in unit tests and exit 0 on pass.

Config file (hot-reloaded on every run, no restart needed):
  ~/.config/yieldfleet/english-gate.json (AGY_FLEET_CONFIG overrides; legacy configs supported)
Agent/pool discovery (AGY_AGENTS_REGISTRY overrides the default):
  ~/.config/yieldfleet/agents.json (bundled example used when no registry exists)

Exit codes (CLI modes):
  0  Allowed / command succeeded
  2  Blocked (violation printed to stderr)

THREAT_MODEL:
  - PreToolUse shell parsing is a fast, fail-open cooperative nudge
    (`main()` catches exceptions -> `_allow()`).
  - Authoritative hard pool enforcement runs after resolution inside
    `scripts/agent-delegate.sh --check-backend` (L557) and quota failover (L1121).
  - Shell parser scope is FROZEN: do NOT add further Bash byte/eval edge-case
    parsing rounds (`eval`, `bash -c`, interpreter subcommands are non-goals).
"""

import argparse
import contextlib
import datetime
import fleet_compat
import difflib
import importlib.util
import json
import math
import os
import re
import shlex
import sys
import tempfile
import time
from typing import Any, Dict, List, Optional, Tuple

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
HOME = os.path.realpath(os.path.expanduser("~"))
PLUGIN_ROOT = os.path.realpath(os.path.join(SCRIPT_DIR, ".."))


def _install_marker_config_dir() -> Optional[str]:
    try:
        with open(os.path.join(PLUGIN_ROOT, ".agy-fleet-install.json"), encoding="utf-8") as stream:
            marker = json.load(stream)
        config_dir = marker.get("config_dir") if isinstance(marker, dict) else None
        if isinstance(config_dir, str) and config_dir.strip():
            return os.path.expanduser(config_dir.strip())
    except (OSError, ValueError):
        pass
    return None


def _own_plugin_data() -> Optional[str]:
    explicit = os.environ.get("AGY_FLEET_DATA")
    if explicit:
        return os.path.expanduser(explicit)
    marker_dir = _install_marker_config_dir()
    if marker_dir:
        return marker_dir
    env_data = os.environ.get("PLUGIN_DATA")
    if not env_data:
        return None
    env_root = os.environ.get("PLUGIN_ROOT")
    if env_root and os.path.realpath(os.path.expanduser(env_root)) != PLUGIN_ROOT:
        return None
    return os.path.expanduser(env_data)


def _config_path(filename: str, override_env: str, *, fallback: bool = False) -> str:
    """Resolve config without moving legacy data or overwriting bundled defaults."""
    override = os.environ.get(override_env)
    if override:
        return os.path.realpath(os.path.expanduser(override))
    data_dir = _own_plugin_data()
    data_path = os.path.join(data_dir, filename) if data_dir else None
    xdg_dir = os.environ.get("XDG_CONFIG_HOME") or os.path.join(HOME, ".config")
    xdg_yield = os.path.join(xdg_dir, "yieldfleet", filename)
    xdg_agy = os.path.join(xdg_dir, "agy-fleet", filename)
    legacy_dir = os.path.join(HOME, ".gemini", "config")
    legacy_path = os.path.join(legacy_dir, filename)
    for path in (data_path, xdg_yield, xdg_agy, legacy_path):
        if path and os.path.isfile(path):
            return os.path.realpath(path)
    if fallback and filename == "agents.json":
        return os.path.join(PLUGIN_ROOT, "defaults", "agents.example.json")
    target = data_path or (
        legacy_path if os.path.isdir(legacy_dir) else (
            xdg_agy if os.path.isdir(os.path.join(xdg_dir, "agy-fleet"))
            and not os.path.isdir(os.path.join(xdg_dir, "yieldfleet")) else xdg_yield
        )
    )
    return os.path.realpath(target)


# Keep the historical filename for seamless continuity with existing installations.
CONFIG_PATH = _config_path("english-gate.json", "AGY_FLEET_CONFIG")

VALID_BACKENDS = ("claude", "pi", "omp", "muse", "codex", "grok", "kimi", "agy", "agy-3p")
BACKEND_ALIASES: Dict[str, Tuple[str, ...]] = {
    "gpt": ("pi", "omp"),
    "sol": ("pi", "omp"),
    "astra": ("pi", "omp"),
    "opus": ("claude",),
    "sonnet": ("claude",),
    "spark": ("muse",),
    "wonder": ("muse",),
    "musecode": ("muse",),
    "k3": ("kimi",),
    "k3.1": ("kimi",),
    "k3.1-pro": ("kimi",),
    "carbon": ("agy",),
    "neon": ("agy",),
    "hydrogen": ("agy",),
    "agy-opus": ("agy-3p",),
    "agy-sonnet": ("agy-3p",),
    "agy3p": ("agy-3p",),
}

DEFAULT_CONFIG: Dict[str, Any] = {
    "enabled": False,
    "doc_enabled": True,
    "agent_enabled": True,
    "cjk_policy": "ask",  # "ask" (force_ask) | "auto" (allow) | "deny" (block)
    "override": None,     # {"field": "cjk_policy"|"enabled", "revert_to": ..., "expires_at": float}
    "only_agents": None,  # {"agents": ["claude", "pi"], "expires_at": float|None}
    "session_only": {},   # {conv_id: {"agents": [...], "expires_at": float|None}}
    "check_interval_sec": None,  # None=default (70-100s), 0=off, int>=10=override NotificationTimeoutSeconds
    "enforced_md_dirs": [],
    "enforced_exact_files": [],
}

# Explicitly localized markdown files are always exempt.
LOCALIZED_MD_RE = re.compile(r"(?:^|[._-])(?:zh|cn)(?:[._-][a-z]+)?\.md$", re.IGNORECASE)

# CJK Unified Ideographs + Extension A + Compatibility Ideographs.
CJK_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]+")

# Stilted forced-English boilerplate rejected when the optional gate is enabled.
BOILERPLATE_RE = re.compile(
    r"\b(?:"
    r"(?:think|report|reply|respond|answer|communicate)"
    r"(?:[,\s]+(?:and\s+)?(?:think|report|reply|respond|answer|communicate))*"
    r"\s+strictly\s+in\s+english"
    r"|(?:reply|respond|answer)\s+(?:strictly|only)\s+in\s+english"
    r"|must\s+(?:reply|respond|answer|think)\s+(?:strictly\s+)?in\s+english"
    r")\b",
    re.IGNORECASE,
)

# Shell command detectors for PreToolUse(run_command).
WRAPPER_SCRIPT_RE = re.compile(r"(?:^|[\s/'\"])(?:fleet-gate\.py|agent-delegate\.sh|aw|yf)(?:$|[\s'\"])")
ALLOW_CJK_FLAG_RE = re.compile(r"(?:^|\s)--allow-cjk(?:\s|$)")

# Direct headless CLI invocations bypassing the fleet launcher.
_RAW_CMD_PFX = r"(?:^|[;&|(\n])\s*(?:[A-Za-z_][A-Za-z0-9_]*=(?:'[^']*'|\"[^\"]*\"|\S*)\s+)*(?:env\b[^;&|\n]*\s+)?"
RAW_AGENT_CLI_RE = re.compile(
    _RAW_CMD_PFX
    + r"(?:"
    r"(?:[\w./~$-]+/)?claude\b[^\n;&|]*(?:\s-p\b|\s--print\b)"
    r"|(?:[\w./~$-]+/)?muse\s+exec\b"
    r"|(?:[\w./~$-]+/)?(?:pi|omp)\b[^\n;&|]*(?:\s-p\b|\s--print\b)"
    r"|(?:[\w./~$-]+/)?codex\s+exec\b"
    r"|(?:[\w./~$-]+/)?grok\b[^\n;&|]*\s-p\b"
    r"|(?:[\w./~$-]+/)?kimi\b[^\n;&|]*\s-p\b"
    r"|(?:[\w./~$-]+/)?agy\b[^\n;&|]*(?:\s-p\b|\s--print\b|\s--print=)"
    r")",
    re.MULTILINE,
)

FENCE_OPEN_RE = re.compile(r"^[ \t]*(`{3,}|~{3,})")
DURATION_RE = re.compile(r"^(\d+)([smhd])$", re.IGNORECASE)
USER_REQUEST_RE = re.compile(r"^<USER_REQUEST>\s*([\s\S]*?)\s*</USER_REQUEST>", re.IGNORECASE)
GATE_CMD_RE = re.compile(r"^/(?:agy-fleet:)?(?:fleet|gate)(?:[ \t]+(.*))?$", re.IGNORECASE)
SKILL_TAG_RE = re.compile(r"^<SKILL(?:\s|>)", re.IGNORECASE)


# ---------------------------------------------------------------------------
# Hot-reloaded config helpers
# ---------------------------------------------------------------------------

def _default_cfg_copy() -> Dict[str, Any]:
    return {
        "enabled": bool(DEFAULT_CONFIG["enabled"]),
        "doc_enabled": bool(DEFAULT_CONFIG["doc_enabled"]),
        "agent_enabled": bool(DEFAULT_CONFIG["agent_enabled"]),
        "cjk_policy": str(DEFAULT_CONFIG["cjk_policy"]),
        "override": None,
        "only_agents": None,
        "session_only": {},
        "check_interval_sec": None,
        "enforced_md_dirs": list(DEFAULT_CONFIG["enforced_md_dirs"]),
        "enforced_exact_files": list(DEFAULT_CONFIG["enforced_exact_files"]),
    }


def save_config(cfg: Dict[str, Any], config_path: str = CONFIG_PATH) -> None:
    parent = os.path.dirname(config_path)
    os.makedirs(parent, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".fleet-gate.", suffix=".tmp", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=2, ensure_ascii=False)
            f.write("\n")
        os.replace(tmp, config_path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def sane_expiry(value: Any) -> Optional[float]:
    """Return a finite, non-boolean POSIX timestamp, or None for absent/malformed values.

    Accepts only None (no expiry) or an int/float that survives float() conversion;
    bool, NaN, +/-inf, non-numeric and overflowing values (e.g. 10**400) all return
    None so they can never surface as a valid expiry or crash downstream consumers.
    """
    if value is None or isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        ts = float(value)
    except (OverflowError, ValueError):
        return None
    return ts if math.isfinite(ts) else None


def load_config(config_path: str = CONFIG_PATH, now: Optional[float] = None, persist: bool = True) -> Dict[str, Any]:
    cfg = _default_cfg_copy()
    if os.path.isfile(config_path):
        try:
            with open(config_path, "r", encoding="utf-8") as f:
                raw = json.load(f)
            if isinstance(raw, dict):
                if isinstance(raw.get("enabled"), bool):
                    cfg["enabled"] = raw["enabled"]
                if isinstance(raw.get("doc_enabled"), bool):
                    cfg["doc_enabled"] = raw["doc_enabled"]
                if isinstance(raw.get("agent_enabled"), bool):
                    cfg["agent_enabled"] = raw["agent_enabled"]
                if raw.get("cjk_policy") in ("ask", "auto", "deny"):
                    cfg["cjk_policy"] = raw["cjk_policy"]
                if isinstance(raw.get("override"), dict):
                    cfg["override"] = raw["override"]
                if isinstance(raw.get("only_agents"), dict):
                    cfg["only_agents"] = raw["only_agents"]
                if isinstance(raw.get("session_only"), dict):
                    cfg["session_only"] = dict(raw["session_only"])
                ci = raw.get("check_interval_sec")
                if isinstance(ci, int) and not isinstance(ci, bool) and ci >= 0:
                    cfg["check_interval_sec"] = ci
                if isinstance(raw.get("enforced_md_dirs"), list):
                    cfg["enforced_md_dirs"] = [str(x) for x in raw["enforced_md_dirs"] if isinstance(x, str)]
                if isinstance(raw.get("enforced_exact_files"), list):
                    cfg["enforced_exact_files"] = [str(x) for x in raw["enforced_exact_files"] if isinstance(x, str)]
        except Exception:
            pass

    cur = time.time() if now is None else now
    dirty = False

    # Auto-revert expired temporary overrides.
    ov = cfg.get("override")
    if isinstance(ov, dict):
        exp = ov.get("expires_at")
        field = ov.get("field")
        revert_to = ov.get("revert_to")
        if isinstance(exp, (int, float)) and cur >= exp:
            if field == "cjk_policy" and revert_to in ("ask", "auto", "deny"):
                cfg["cjk_policy"] = revert_to
            elif field == "enabled" and isinstance(revert_to, bool):
                cfg["enabled"] = revert_to
            cfg["override"] = None
            dirty = True

    # Auto-expire global only_agents focus/burn pool; malformed non-None expires_at drops the lock.
    oa = cfg.get("only_agents")
    if isinstance(oa, dict):
        raw_exp = oa.get("expires_at")
        exp = sane_expiry(raw_exp)
        if raw_exp is not None and exp is None:
            cfg["only_agents"] = None
            dirty = True
        elif exp is not None and cur >= exp:
            cfg["only_agents"] = None
            dirty = True

    # Auto-expire per-session only_agents entries (same malformed-expiry rule).
    so = cfg.get("session_only")
    if isinstance(so, dict) and so:
        kept: Dict[str, Any] = {}
        for cid, entry in so.items():
            if not isinstance(entry, dict):
                dirty = True
                continue
            raw_exp = entry.get("expires_at")
            exp = sane_expiry(raw_exp)
            if raw_exp is not None and exp is None:
                dirty = True
                continue
            if exp is not None and cur >= exp:
                dirty = True
                continue
            kept[str(cid)] = entry
        if len(kept) != len(so):
            cfg["session_only"] = kept

    # persist=False: read-only callers (e.g. the panel's GET handlers) drop expired
    # entries in memory only and never rewrite english-gate.json behind a writer.
    if dirty and persist:
        try:
            save_config(cfg, config_path)
        except Exception:
            pass
    return cfg


def parse_duration_seconds(token: str) -> Optional[int]:
    m = DURATION_RE.match(token.strip())
    if not m:
        return None
    val = int(m.group(1))
    unit = m.group(2).lower()
    if val <= 0:
        return None
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400}[unit]
    return val * mult


def parse_expiry_timestamp(token: str, cur: float) -> Optional[float]:
    low = token.strip().lower()
    if low == "today":
        dt = datetime.datetime.fromtimestamp(cur)
        end = dt.replace(hour=23, minute=59, second=59, microsecond=0)
        ts = end.timestamp()
        return ts if ts > cur else cur + 3600.0
    dur = parse_duration_seconds(low)
    if dur is None:
        return None
    return cur + dur


def load_agent_registry() -> Dict[str, Any]:
    """Read a small, defensive catalog snapshot; hooks retain built-ins on any failure."""
    path = _config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True)
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict) or not isinstance(data.get("agents"), dict):
            return {}
        aliases = data.get("aliases", {})
        routes = data.get("routes", {})
        if not isinstance(aliases, dict) or not isinstance(routes, dict):
            return {}
        agents = {}
        for aid, entry in data["agents"].items():
            if not isinstance(entry, dict):
                continue
            pool, route, model = entry.get("pool"), entry.get("route"), entry.get("model", "")
            if not all(isinstance(v, str) for v in (pool, route, model)) or not pool.strip() or not route.strip():
                continue
            agents[aid.strip().lower()] = {"pool": pool.strip().lower(), "route": route.strip().lower(), "model": model.strip().lower()}
        if not agents:
            return {}
        return {
            "agents": agents,
            "aliases": {alias.strip().lower(): target.strip().lower() for alias, target in aliases.items()
                        if isinstance(target, str) and target.strip().lower() in agents},
            "routes": {route.strip().lower(): entry for route, entry in routes.items()},
        }
    except Exception:
        return {}


def pool_to_gate_backend(pool: str) -> str:
    """Match agent-registry.py's logical-pool -> gate-token mapping."""
    pool = pool.strip().lower()
    return {"gpt-pi": "pi", "gpt-omp": "omp"}.get(pool, pool)


_GATE_TO_POOL = {"pi": "gpt-pi", "omp": "gpt-omp"}


def _budget_dir(budget_dir: Optional[str] = None) -> str:
    if budget_dir:
        return os.path.expanduser(budget_dir)
    env = os.environ.get("AGY_BUDGET_DIR")
    if env:
        return os.path.realpath(os.path.expanduser(env))
    xdg_cache = os.environ.get("XDG_CACHE_HOME")
    if xdg_cache:
        return os.path.join(os.path.expanduser(xdg_cache), "agent-budget")
    return os.path.join(HOME, ".cache", "agent-budget")


_BUDGET_HELPER_CACHE = None


def _budget_helper():
    global _BUDGET_HELPER_CACHE
    if _BUDGET_HELPER_CACHE is not None:
        return _BUDGET_HELPER_CACHE
    try:
        path = os.path.join(SCRIPT_DIR, "agent-budget.py")
        if not os.path.isfile(path):
            return None
        spec = importlib.util.spec_from_file_location("fleet_gate_budget_helper", path)
        if spec is None or spec.loader is None:
            return None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        if callable(getattr(mod, "pool_cooldown_state", None)):
            _BUDGET_HELPER_CACHE = mod
            return mod
    except Exception:
        return None
    return None


def _pool_in_cooldown(backend: str, now: Optional[float] = None, budget_dir: Optional[str] = None) -> bool:
    """Read-only check via canonical agent-budget helper. Fail-safe False."""
    try:
        be = str(backend or "").strip().lower()
        if not be:
            return False
        cur = time.time() if now is None else float(now)
        bdir = _budget_dir(budget_dir)
        helper = _budget_helper()
        if helper is None:
            return False
        state = helper.pool_cooldown_state(be, now=cur, budget_dir=bdir)
        return bool(isinstance(state, dict) and state.get("cooled") is True)
    except Exception:
        return False


def focus_pool_all_cooled_down(allowed, now: Optional[float] = None, budget_dir: Optional[str] = None) -> bool:
    """True iff allowed is non-empty and every backend in it is in cooldown."""
    try:
        lst = [str(a).strip() for a in (allowed or []) if str(a).strip()]
        if not lst:
            return False
        cur = time.time() if now is None else float(now)
        bdir = _budget_dir(budget_dir)
        helper = _budget_helper()
        if helper is not None and callable(getattr(helper, "all_focus_pools_cooled", None)):
            return bool(helper.all_focus_pools_cooled(lst, now=cur, budget_dir=bdir))
        return all(_pool_in_cooldown(b, cur, budget_dir=budget_dir) for b in lst)
    except Exception:
        return False


def _gate_agent_names(registry: Dict[str, Any]) -> Dict[str, Tuple[str, ...]]:
    names = dict(BACKEND_ALIASES)
    agents = registry.get("agents", {})
    for alias, aid in registry.get("aliases", {}).items():
        names[alias] = (pool_to_gate_backend(agents[aid]["pool"]),)
    for aid, entry in agents.items():
        names[aid] = (pool_to_gate_backend(entry["pool"]),)
    for entry in agents.values():
        backend = pool_to_gate_backend(entry["pool"])
        names[entry["pool"]] = (backend,)
        names[backend] = (backend,)
    # Explicit gate pool tokens must not be narrowed by launcher aliases (e.g. gpt -> sol).
    names.update({backend: (backend,) for backend in VALID_BACKENDS})
    names.update({"gpt-pi": ("pi",), "gpt-omp": ("omp",), "gpt": ("pi", "omp")})
    return names


def registered_gate_backends(registry: Optional[Dict[str, Any]] = None) -> List[str]:
    """Canonical gate tokens for registered agents' pools (built-ins only when no registry)."""
    registry = load_agent_registry() if registry is None else registry
    agents = registry.get("agents") if isinstance(registry, dict) else None
    out: List[str] = []
    if isinstance(agents, dict) and agents:
        for entry in agents.values():
            if isinstance(entry, dict) and isinstance(entry.get("pool"), str) and entry["pool"].strip():
                backend = pool_to_gate_backend(entry["pool"])
                if backend not in out:
                    out.append(backend)
    return out or list(VALID_BACKENDS)


def normalize_agent_list(tokens: List[str]) -> Tuple[List[str], List[str]]:
    """Expand comma/space-separated agent names/aliases into canonical backends. Returns (valid, unknown)."""
    names = _gate_agent_names(load_agent_registry())
    out: List[str] = []
    unknown: List[str] = []
    for raw in tokens:
        for part in raw.split(","):
            name = part.strip().lower()
            if not name:
                continue
            if name in names:
                for backend in names[name]:
                    if backend not in out:
                        out.append(backend)
            else:
                unknown.append(name)
    return (out, unknown)


def gate_entry_mode(entry: Any) -> str:
    """Return the rule mode; legacy entries without `mode` are allowlists."""
    return "exclude" if isinstance(entry, dict) and entry.get("mode") == "exclude" else "only"


def active_gate_rule(
    cfg: Dict[str, Any],
    conv_id: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Return the active session/global rule, with session scope taking precedence."""
    so = cfg.get("session_only")
    if conv_id and isinstance(so, dict):
        entry = so.get(str(conv_id))
        if isinstance(entry, dict) and isinstance(entry.get("agents"), list) and entry["agents"]:
            return {
                "scope": "session",
                "mode": gate_entry_mode(entry),
                "agents": list(entry["agents"]),
                "expires_at": entry.get("expires_at"),
            }
    oa = cfg.get("only_agents")
    if isinstance(oa, dict) and isinstance(oa.get("agents"), list) and oa["agents"]:
        return {
            "scope": "global",
            "mode": gate_entry_mode(oa),
            "agents": list(oa["agents"]),
            "expires_at": oa.get("expires_at"),
        }
    return None


def active_focus_pool(
    cfg: Dict[str, Any],
    conv_id: Optional[str] = None,
) -> Optional[Tuple[str, List[str], Optional[float]]]:
    """Return the legacy 3-tuple for allowlists only, never for deny lists."""
    rule = active_gate_rule(cfg, conv_id=conv_id)
    if rule is None or rule["mode"] != "only":
        return None
    return (rule["scope"], list(rule["agents"]), rule["expires_at"])


def _command_model(tokens: List[str]) -> Optional[str]:
    model = None
    for i, token in enumerate(tokens):
        if token == "--":
            break
        if token in ("-m", "--model") and i + 1 < len(tokens):
            model = tokens[i + 1]
        elif token.startswith("--model="):
            model = token.split("=", 1)[1]
    return model


def _command_spec_targets(spec: str, model: Optional[str], registry: Dict[str, Any]) -> List[Tuple[Optional[str], str]]:
    """Resolve exact registered identity and its transport together."""
    spec = spec.strip().lower()
    route, colon, suffix = spec.partition(":")
    agents, aliases = registry.get("agents", {}), registry.get("aliases", {})
    names = _gate_agent_names(registry)

    def lookup(name: str) -> Optional[Dict[str, str]]:
        return agents.get(name) or agents.get(aliases.get(name))

    def targets(backends):
        return [(None, be) for be in backends]

    def backend(entry: Dict[str, str]) -> List[Tuple[Optional[str], str]]:
        be = pool_to_gate_backend(entry["pool"])
        if route == "omp" and be == "pi":
            be = "omp"
            entry = next((peer for peer in agents.values()
                          if peer["model"] == entry["model"] and peer["route"] == "omp"), entry)
        elif route == "gpt" and be in ("pi", "omp"):
            be = "gpt"  # The launcher chooses the account; recheck after resolution.
        aid = next((aid for aid, agent in agents.items() if agent is entry), None)
        return [(aid, be)]

    entry = lookup(spec)
    known_route = route in registry.get("routes", {}) or route in VALID_BACKENDS or route == "gpt"
    inline_model = None
    if entry is None and colon and known_route:
        entry = lookup(suffix)
        if entry is None:
            inline_model = suffix
    base_route = route if known_route else (entry["route"] if entry else "")
    effective_model = (model or inline_model or "").strip().lower()
    if effective_model:
        matches = [agent for agent in agents.values() if agent["model"] == effective_model]
        if not matches and base_route == "agy":
            m_base = effective_model
            for effort in ("-low", "-medium", "-high", "-xhigh"):
                if m_base.endswith(effort):
                    m_base = m_base[: -len(effort)]
                    break
            if m_base != effective_model:
                matches = [agent for agent in agents.values() if agent["model"] == m_base and agent["route"] == "agy"]
        if matches:
            matched = next((agent for agent in matches if agent["route"] == base_route), matches[0])
            return backend(matched)
        if route == "kimi":
            short_entry = lookup(f"kimi:{effective_model}") or lookup(effective_model)
            if short_entry:
                return backend(short_entry)
        if inline_model and not model and suffix in names:
            return targets(names[suffix])
        if base_route == "agy":
            return targets(["agy-3p"] if effective_model.startswith("claude-") else ["agy"])
        if base_route == "pi":
            if effective_model.startswith("kimi-coding/"):
                return targets(["kimi"])
            if effective_model.startswith("openai-codex/"):
                return targets(["pi"])
            if registry:
                return targets([f"unregistered-model:{effective_model}"])
        # An unregistered model override must not inherit the default agent's identity.
        if entry:
            return [(None, be) for _, be in backend(entry)]
    if entry:
        return backend(entry)
    resolved = names.get(spec) or (names.get(suffix) if colon and known_route else None)
    if resolved:
        return targets(["gpt"] if resolved == ("pi", "omp") else resolved)
    return targets([route]) if known_route else []


# THREAT_MODEL:
#   - PreToolUse shell parsing is a fast, fail-open cooperative nudge
#     (`main()` catches exceptions -> `_allow()`).
#   - Authoritative hard pool enforcement runs after resolution inside
#     `scripts/agent-delegate.sh --check-backend` (L557) and quota failover (L1121).
#   - Shell parser scope is FROZEN: do NOT add further Bash byte/eval edge-case
#     parsing rounds (`eval`, `bash -c`, interpreter subcommands are non-goals).
def _scan_backtick_subst(s: str, start: int, in_dquote: bool) -> Tuple[str, Optional[int]]:
    """Return (unescaped_inner_cmd, closing_backtick_index) or ('', None) if unclosed."""
    i, n = start, len(s)
    buf: List[str] = []
    while i < n:
        ch = s[i]
        if ch == "\\":
            if i + 1 < n:
                nxt = s[i + 1]
                if nxt in ("\\", "`", "$") or (in_dquote and nxt == '"'):
                    buf.append(nxt)
                elif nxt == "\n":
                    pass
                else:
                    buf.append("\\")
                    buf.append(nxt)
                i += 2
            else:
                buf.append("\\")
                i += 1
        elif ch == "`":
            return "".join(buf), i
        else:
            buf.append(ch)
            i += 1
    return "", None


_ANSI_C_SIMPLE_ESCAPES: Dict[str, bytes] = {
    "'": b"'",
    '"': b'"',
    "\\": b"\\",
    "?": b"?",
    "a": b"\a",
    "b": b"\b",
    "e": b"\x1b",
    "E": b"\x1b",
    "f": b"\f",
    "n": b"\n",
    "r": b"\r",
    "t": b"\t",
    "v": b"\v",
}


def _scan_ansi_c_quote(s: str, start: int, decode: bool = False) -> Tuple[bytes, Optional[int]]:
    """Scan a Bash ANSI-C $'...' string starting after $' (s[start:]).

    Returns (decoded_bytes_truncated_at_nul_or_empty, closing_quote_index) or (b'', None) if unclosed.
    """
    i, n = start, len(s)
    out = bytearray()
    while i < n:
        ch = s[i]
        if ch == "'":
            if not decode:
                return b"", i
            nul = out.find(0)
            return (bytes(out[:nul]) if nul != -1 else bytes(out)), i
        if ch == "\\":
            if i + 1 >= n:
                return b"", None
            nxt = s[i + 1]
            if not decode:
                i += 2
                continue
            simple = _ANSI_C_SIMPLE_ESCAPES.get(nxt)
            if simple is not None:
                out.extend(simple)
                i += 2
            elif "0" <= nxt <= "7":
                end = min(n, i + 4)
                k = i + 2
                while k < end and "0" <= s[k] <= "7":
                    k += 1
                out.append(int(s[i + 1 : k], 8) & 0xFF)
                i = k
            elif nxt in ("x", "u", "U"):
                max_digits = 2 if nxt == "x" else (4 if nxt == "u" else 8)
                end = min(n, i + 2 + max_digits)
                k = i + 2
                while k < end and s[k] in "0123456789abcdefABCDEF":
                    k += 1
                if k == i + 2:
                    out.append(0x5C)
                    out.extend(nxt.encode("utf-8", errors="surrogatepass"))
                    i += 2
                else:
                    code = int(s[i + 2 : k], 16)
                    if nxt == "x":
                        out.append(code & 0xFF)
                    elif code <= 0x10FFFF:
                        out.extend(chr(code).encode("utf-8", errors="surrogatepass"))
                    i = k
            elif nxt == "c" and i + 2 < n and s[i + 2] != "'":
                ctrl_ch = s[i + 2]
                if ctrl_ch == "\\" and i + 3 < n and s[i + 3] == "\\":
                    out.append(0x1C)
                    i += 4
                elif ctrl_ch == "\\" and i + 3 < n and s[i + 3] == "'":
                    out.extend(b"\x1c'")
                    i += 4
                else:
                    raw = ctrl_ch.encode("utf-8", errors="surrogatepass")
                    b0 = raw[0]
                    out.append(0x7F if b0 == 0x3F else (b0 & 0x1F))
                    if len(raw) > 1:
                        out.extend(raw[1:])
                    i += 3
            else:
                out.append(0x5C)
                out.extend(nxt.encode("utf-8", errors="surrogatepass"))
                i += 2
        else:
            if decode:
                out.extend(ch.encode("utf-8", errors="surrogatepass"))
            i += 1
    return b"", None


def _scan_brace_param(s: str, start: int) -> Optional[int]:
    """Return index of the matching unquoted, unescaped '}' for a ${...} parameter expansion."""
    i, n = start, len(s)
    quote = ""
    while i < n:
        ch = s[i]
        if quote == "'":
            if ch == "'":
                quote = ""
            i += 1
        elif quote == '"':
            if ch == "\\":
                i += 2
            elif ch == '"':
                quote = ""
                i += 1
            elif s[i : i + 2] == "$(":
                end, _ = _scan_dollar_paren(s, i)
                if end is None:
                    return None
                i = end + 1
            elif s[i : i + 2] == "${":
                end = _scan_brace_param(s, i + 2)
                if end is None:
                    return None
                i = end + 1
            elif ch == "`":
                _, end = _scan_backtick_subst(s, i + 1, in_dquote=True)
                if end is None:
                    return None
                i = end + 1
            else:
                i += 1
        else:
            if ch == "\\":
                i += 2
            elif s[i : i + 2] == "$'":
                _, end = _scan_ansi_c_quote(s, i + 2)
                if end is None:
                    return None
                i = end + 1
            elif ch in ("'", '"'):
                quote = ch
                i += 1
            elif s[i : i + 2] == "$(":
                end, _ = _scan_dollar_paren(s, i)
                if end is None:
                    return None
                i = end + 1
            elif s[i : i + 2] == "${":
                end = _scan_brace_param(s, i + 2)
                if end is None:
                    return None
                i = end + 1
            elif ch == "`":
                _, end = _scan_backtick_subst(s, i + 1, in_dquote=False)
                if end is None:
                    return None
                i = end + 1
            elif ch == "}":
                return i
            else:
                i += 1
    return None


def _scan_dollar_paren(s: str, i: int) -> Tuple[Optional[int], bool]:
    """Return (closing_paren_index, is_arith) for a $(...) or $((...)) span starting at s[i] == '$'."""
    if s[i : i + 3] == "$((":
        inner_end = _scan_paren_subst(s, i + 3, _allow_heredocs=False)
        if inner_end is not None and inner_end + 1 < len(s) and s[inner_end + 1] == ")":
            return inner_end + 1, True
    return _scan_paren_subst(s, i + 2), False


def _scan_paren_subst(s: str, start: int, _allow_heredocs: bool = True) -> Optional[int]:
    """Return index of the matching unquoted, unescaped ')' for a $(...), <(...), or >(...) span."""
    i, n = start, len(s)
    depth = 1
    quote = ""
    at_token_start = True
    pending_heredocs: List[Tuple[str, bool, bool]] = []
    while i < n:
        ch = s[i]
        if quote == "'":
            if ch == "'":
                quote = ""
            i += 1
        elif quote == '"':
            if ch == "\\":
                i += 2
            elif ch == '"':
                quote = ""
                i += 1
            elif s[i : i + 2] == "$(":
                end, _ = _scan_dollar_paren(s, i)
                if end is None:
                    return None
                i = end + 1
            elif s[i : i + 2] == "${":
                end = _scan_brace_param(s, i + 2)
                if end is None:
                    return None
                i = end + 1
            elif ch == "`":
                _, end = _scan_backtick_subst(s, i + 1, in_dquote=True)
                if end is None:
                    return None
                i = end + 1
            else:
                i += 1
        else:
            if ch == "\\":
                if i + 1 < n and s[i + 1] != "\n":
                    at_token_start = False
                i += 2
            elif ch in ("'", '"'):
                quote = ch
                at_token_start = False
                i += 1
            elif ch == "#" and at_token_start:
                while i < n and s[i] != "\n":
                    i += 1
                if i >= n:
                    return None
                continue  # handle the terminating `\n` (and any pending heredocs) below
            elif ch == "\n":
                at_token_start = True
                i += 1
                if pending_heredocs:
                    i = _consume_heredocs(s, i, pending_heredocs)
                    pending_heredocs.clear()
            elif s[i : i + 2] == "$(":
                end, _ = _scan_dollar_paren(s, i)
                if end is None:
                    return None
                at_token_start = False
                i = end + 1
            elif s[i : i + 2] in ("<(", ">("):
                end = _scan_paren_subst(s, i + 2)
                if end is None:
                    return None
                at_token_start = False
                i = end + 1
            elif s[i : i + 2] == "${":
                end = _scan_brace_param(s, i + 2)
                if end is None:
                    return None
                at_token_start = False
                i = end + 1
            elif s[i : i + 2] == "$'":
                _, end = _scan_ansi_c_quote(s, i + 2)
                if end is None:
                    return None
                at_token_start = False
                i = end + 1
            elif ch == "`":
                _, end = _scan_backtick_subst(s, i + 1, in_dquote=False)
                if end is None:
                    return None
                at_token_start = False
                i = end + 1
            elif at_token_start and s[i : i + 2] == "((":
                inner_end = _scan_paren_subst(s, i + 2, _allow_heredocs=False)
                if inner_end is not None and inner_end + 1 < n and s[inner_end + 1] == ")":
                    at_token_start = False
                    i = inner_end + 2
                else:
                    depth += 1
                    at_token_start = True
                    i += 1
            elif ch == "(":
                depth += 1
                at_token_start = True
                i += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return i
                at_token_start = False
                i += 1
            else:
                op_len = _match_redir_op(s, i, allow_amp=True)
                if op_len:
                    op = s[i : i + op_len]
                    at_token_start = False
                    i += op_len
                    if _allow_heredocs and op in ("<<", "<<-"):
                        parsed = _parse_heredoc_delim(s, i)
                        if parsed is not None:
                            delim, quoted = parsed
                            pending_heredocs.append((delim, op == "<<-", quoted))
                else:
                    at_token_start = ch.isspace() or ch in (";", "|", "&", "(")
                    i += 1
    return None


def _parse_heredoc_delim(cmd: str, start: int) -> Optional[Tuple[str, bool]]:
    """Parse a heredoc delimiter immediately after << or <<-; return (delim, quoted) or None."""
    j, n = start, len(cmd)
    while j < n:
        if cmd[j] in (" ", "\t"):
            j += 1
        elif cmd.startswith("\\\n", j):
            j += 2
        else:
            break
    if j >= n or cmd[j] == "#":
        return None
    delim_buf = bytearray()
    quoted = False
    quote = ""
    while j < n:
        ch = cmd[j]
        if quote == "'":
            if ch == "\n":
                return None  # unclosed quote on heredoc line; do not consume newline
            if ch == "'":
                quote = ""
            else:
                delim_buf.extend(ch.encode("utf-8", errors="surrogatepass"))
            j += 1
        elif quote == '"':
            if ch == "\n":
                return None  # unclosed quote on heredoc line; do not consume newline
            if ch == '"':
                quote = ""
                j += 1
            elif ch == "\\" and j + 1 < n:
                nxt = cmd[j + 1]
                if nxt == "\n":
                    j += 2
                elif nxt in ('"', "\\", "$", "`"):
                    delim_buf.extend(nxt.encode("utf-8", errors="surrogatepass"))
                    j += 2
                else:
                    delim_buf.append(0x5C)
                    delim_buf.extend(nxt.encode("utf-8", errors="surrogatepass"))
                    j += 2
            else:
                delim_buf.extend(ch.encode("utf-8", errors="surrogatepass"))
                j += 1
        else:
            if ch.isspace() or ch in (";", "|", "&", "<", ">", "(", ")"):
                break
            if ch == "\\":
                if j + 1 < n and cmd[j + 1] == "\n":
                    j += 2  # line continuation inside unquoted delimiter does not quote it
                elif j + 1 < n:
                    quoted = True
                    delim_buf.extend(cmd[j + 1].encode("utf-8", errors="surrogatepass"))
                    j += 2
                else:
                    break
            elif cmd[j : j + 2] == "$'":
                decoded, end = _scan_ansi_c_quote(cmd, j + 2, decode=True)
                if end is None or "\n" in cmd[j + 2 : end]:
                    return None
                quoted = True
                delim_buf.extend(decoded)
                j = end + 1
            elif cmd[j : j + 2] == '$"':
                quoted = True
                quote = '"'
                j += 2
            elif ch in ("'", '"'):
                quoted = True
                quote = ch
                j += 1
            else:
                delim_buf.extend(ch.encode("utf-8", errors="surrogatepass"))
                j += 1
    if quote:
        return None
    delim = delim_buf.decode("utf-8", errors="replace")
    if not delim and not quoted:
        return None
    return delim, quoted


def _extract_heredoc_substitutions(body: str) -> List[str]:
    r"""Extract unescaped $(...) and `...` spans from an unquoted heredoc body.

    In POSIX/bash unquoted heredocs, single and double quotes are literal text and do not
    suppress command substitution; only backslash escapes (\\, \$, \`, and \<newline>) apply.
    """
    spans: List[str] = []
    j, m = 0, len(body)
    while j < m:
        ch = body[j]
        if ch == "\\":
            if j + 1 < m and body[j + 1] in ("\\", "$", "`", "\n"):
                j += 2
            else:
                j += 1
        elif ch == "$":
            k = j + 1
            while body.startswith("\\\n", k):
                k += 2
            if k < m and body[k] == "(":
                if k == j + 1:
                    end, _ = _scan_dollar_paren(body, j)
                    if end is not None:
                        spans.append(body[j : end + 1])
                        j = end + 1
                        continue
                else:
                    end = _scan_paren_subst(body, k + 1)
                    if end is not None:
                        spans.append("$(" + body[k + 1 : end + 1])
                        j = end + 1
                        continue
            j += 1
        elif ch == "`":
            _, end = _scan_backtick_subst(body, j + 1, in_dquote=False)
            if end is not None:
                spans.append(body[j : end + 1])
                j = end + 1
                continue
            j += 1
        else:
            j += 1
    return spans


def _consume_heredocs(
    cmd: str,
    start: int,
    pending: List[Tuple[str, bool, bool]],
    segments: Optional[List[str]] = None,
) -> int:
    """Consume pending heredoc bodies starting at cmd[start:].

    In unquoted heredocs, physical lines ending in an unescaped trailing `\\` (odd trailing
    backslash count before `\\n`) are joined as line continuations before delimiter matching.
    When `segments` is provided, unescaped substitutions from unquoted bodies are emitted.
    """
    pos, n = start, len(cmd)
    for delim, strip_tabs, quoted in pending:
        body_lines: List[str] = []
        while pos < n:
            if quoted:
                nl = cmd.find("\n", pos)
                if nl == -1:
                    raw_line = cmd[pos:]
                    pos = n
                else:
                    raw_line = cmd[pos:nl]
                    pos = nl + 1
            else:
                parts: List[str] = []
                while pos < n:
                    nl = cmd.find("\n", pos)
                    if nl == -1:
                        parts.append(cmd[pos:])
                        pos = n
                        break
                    seg = cmd[pos:nl]
                    pos = nl + 1
                    bs = len(seg) - len(seg.rstrip("\\"))
                    if bs % 2 == 1:
                        parts.append(seg[:-1])
                        if pos >= n:
                            break
                    else:
                        parts.append(seg)
                        break
                raw_line = "".join(parts)
            cmp_line = raw_line[:-1] if raw_line.endswith("\r") else raw_line
            check_line = cmp_line.lstrip("\t") if strip_tabs else cmp_line
            if check_line == delim:
                break
            if segments is not None and not quoted:
                body_lines.append(check_line)
        if segments is not None and not quoted and body_lines:
            body = "\n".join(body_lines)
            for span in _extract_heredoc_substitutions(body):
                segments.append(f": {span}")
    return pos


def _split_shell_segments(cmd: str) -> List[str]:
    """Split on top-level `;`, `&&`, `||`, `|`, `&` and newlines, never inside quotes or substitutions."""
    segments: List[str] = []
    buf: List[str] = []
    pending_heredocs: List[Tuple[str, bool, bool]] = []
    quote = ""
    at_token_start = True  # `#` opens a comment only at the start of an unquoted, unescaped word
    i, n = 0, len(cmd)
    while i < n:
        ch = cmd[i]
        if quote:
            if quote == '"' and cmd[i : i + 2] == "$(":
                end, _ = _scan_dollar_paren(cmd, i)
                if end is not None:
                    buf.append(cmd[i : end + 1])
                    i = end + 1
                    continue
            if quote == '"' and cmd[i : i + 2] == "${":
                end = _scan_brace_param(cmd, i + 2)
                if end is not None:
                    buf.append(cmd[i : end + 1])
                    i = end + 1
                    continue
            if quote == '"' and ch == "`":
                _, end = _scan_backtick_subst(cmd, i + 1, in_dquote=True)
                if end is not None:
                    buf.append(cmd[i : end + 1])
                    i = end + 1
                    continue
            buf.append(ch)
            if ch == "\\" and quote == '"' and i + 1 < n:
                buf.append(cmd[i + 1])
                i += 1
            elif ch == quote:
                quote = ""
        elif ch == "\\" and i + 1 < n:
            buf.append(ch)
            buf.append(cmd[i + 1])
            i += 1
            if cmd[i] != "\n":  # backslash-newline is a line continuation, not word text
                at_token_start = False
        elif ch in ("'", '"'):
            quote = ch
            buf.append(ch)
            at_token_start = False
        elif ch == "#" and at_token_start:
            while i < n and cmd[i] != "\n":
                i += 1
            if i >= n:
                break
            continue  # handle the terminating `\n` (and any pending heredocs) below
        elif cmd[i : i + 2] in ("$(", "<(", ">("):
            end = _scan_dollar_paren(cmd, i)[0] if cmd[i] == "$" else _scan_paren_subst(cmd, i + 2)
            if end is not None:
                buf.append(cmd[i : end + 1])
                i = end + 1
                at_token_start = False
                continue
            buf.append(ch)
            at_token_start = False
        elif cmd[i : i + 2] == "${":
            end = _scan_brace_param(cmd, i + 2)
            if end is not None:
                buf.append(cmd[i : end + 1])
                i = end + 1
                at_token_start = False
                continue
            buf.append(ch)
            at_token_start = False
        elif cmd[i : i + 2] == "$'":
            _, end = _scan_ansi_c_quote(cmd, i + 2)
            if end is not None:
                buf.append(cmd[i : end + 1])
                i = end + 1
                at_token_start = False
                continue
            buf.append(ch)
            at_token_start = False
        elif at_token_start and cmd[i : i + 2] == "((":
            inner_end = _scan_paren_subst(cmd, i + 2, _allow_heredocs=False)
            if inner_end is not None and inner_end + 1 < n and cmd[inner_end + 1] == ")":
                buf.append(cmd[i : inner_end + 2])
                i = inner_end + 2
                at_token_start = False
                continue
            buf.append(ch)
            at_token_start = True
        elif ch == "`":
            _, end = _scan_backtick_subst(cmd, i + 1, in_dquote=False)
            if end is not None:
                buf.append(cmd[i : end + 1])
                i = end + 1
                at_token_start = False
                continue
            buf.append(ch)
            at_token_start = False
        else:
            op_len = _match_redir_op(cmd, i, allow_amp=True)
            if op_len:
                op = cmd[i : i + op_len]
                buf.append(op)
                i += op_len
                at_token_start = False
                if op in ("<<", "<<-"):
                    parsed = _parse_heredoc_delim(cmd, i)
                    if parsed is not None:
                        delim, quoted = parsed
                        pending_heredocs.append((delim, op == "<<-", quoted))
                continue
            if ch in (";", "\n", "|", "&"):
                segments.append("".join(buf))
                buf = []
                at_token_start = True
                if ch == "\n":
                    i += 1
                    if pending_heredocs:
                        i = _consume_heredocs(cmd, i, pending_heredocs, segments)
                        pending_heredocs.clear()
                    continue
                while i + 1 < n and cmd[i + 1] in ("&", "|") and ch in ("&", "|"):
                    i += 1  # collapse &&, ||, |&
            else:
                buf.append(ch)
                at_token_start = ch.isspace() or ch == "("
        i += 1
    segments.append("".join(buf))
    return [seg for seg in segments if seg.strip()]


_ENV_ASSIGN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
# Shell keywords/grouping words that may precede a command without being the command.
_SHELL_KEYWORD_PREFIXES = frozenset(("!", "{", "if", "then", "elif", "else", "do", "while", "until"))
# prefix command -> (flags that consume the next token, regex of standalone/attached flags, positional args)
_PREFIX_COMMANDS: Dict[str, Tuple[frozenset, "re.Pattern[str]", int]] = {
    "env": (frozenset(("-u", "--unset")),
            re.compile(r"^(?:-[i0v]+|--ignore-environment|--null|--debug|--unset=.+|-u.+)$"), 0),
    "command": (frozenset(), re.compile(r"^-p$"), 0),
    "exec": (frozenset(("-a",)), re.compile(r"^-[cl]+$"), 0),
    "nohup": (frozenset(), re.compile(r"(?!)"), 0),
    "time": (frozenset(), re.compile(r"^-p$"), 0),
    "nice": (frozenset(("-n", "--adjustment")), re.compile(r"^(?:-\d+|--adjustment=.+|-n.+)$"), 0),
    "timeout": (frozenset(("-k", "--kill-after", "-s", "--signal")),
                re.compile(r"^(?:--(?:foreground|preserve-status|verbose|kill-after=.+|signal=.+)|-v|-[ks].+)$"), 1),
    "stdbuf": (frozenset(("-i", "-o", "-e", "--input", "--output", "--error")),
               re.compile(r"^(?:-[ioe].+|--(?:input|output|error)=.+)$"), 0),
}


_REDIR_OP_ONLY_RE = re.compile(r"^(?:\d*(?:>>?|<<-?|<<<|<&|>&|<>|>\|)|&>>?)$")
_REDIR_SINGLE_RE = re.compile(r"^(?:\d*(?:>>?|<<-?|<<<|<&|>&|<>|>\|)|&>>?).+$")
_CODEX_VALUE_FLAGS = frozenset((
    "-m", "--model", "-p", "--profile", "-c", "--config",
    "-i", "--image", "-s", "--sandbox", "-a", "--ask-for-approval",
    "-C", "--cd", "--add-dir",
))


def _redir_token_count(toks: List[str], i: int) -> int:
    """Return how many tokens a leading/inline shell redirection occupies (1, 2, or 0)."""
    tok = toks[i].lstrip("(")
    if _REDIR_OP_ONLY_RE.match(tok):
        return 2 if i + 1 < len(toks) else 1
    if _REDIR_SINGLE_RE.match(tok):
        return 1
    return 0


def _wrapper_command_index(toks: List[str]) -> Optional[int]:
    """Index of the executable token after leading env assignments, redirections, grouping and prefix commands."""
    i, n = 0, len(toks)
    while i < n:
        step = _redir_token_count(toks, i)
        if step:
            i += step
            continue
        tok = toks[i].lstrip("(")  # `(aw ...)` subshell grouping may be glued to the first word
        if not tok or tok in _SHELL_KEYWORD_PREFIXES or _ENV_ASSIGN_RE.match(tok):
            i += 1
            continue
        spec = _PREFIX_COMMANDS.get(os.path.basename(tok))
        if spec is None:
            return i
        value_flags, flag_re, positionals = spec
        i += 1
        while i < n:
            step = _redir_token_count(toks, i)
            if step:
                i += step
                continue
            if not toks[i].startswith("-"):
                break
            if toks[i] == "--":
                i += 1
                break
            if toks[i] in value_flags:
                i += 2
            elif flag_re.match(toks[i]):
                i += 1
            else:
                return i  # unknown option: cannot locate the real command, so treat it as non-wrapper
        rem = positionals
        while i < n and rem > 0:
            step = _redir_token_count(toks, i)
            if step:
                i += step
                continue
            i += 1
            rem -= 1
    return None


def _wrapper_segment_targets(
    toks: List[str],
    registry: Dict[str, Any],
    cmd_idx: Optional[int] = None,
) -> Optional[List[Tuple[Optional[str], str]]]:
    """Resolve one shell segment's wrapper invocation; None when its command is not a wrapper.

    Only the executable position is inspected (after env assignments / prefix commands), so
    prompt text, redirects and arguments that merely contain `aw` can never be mistaken for it.
    """
    i = _wrapper_command_index(toks) if cmd_idx is None else cmd_idx
    if i is not None and i < len(toks):
        base = os.path.basename(toks[i].lstrip("("))
        if base in ("agent-delegate.sh", "aw", "yf"):
            wrapper_toks = toks[i:]
            if "--" in wrapper_toks:
                wrapper_toks = wrapper_toks[: wrapper_toks.index("--")]
            if len(wrapper_toks) > 1:
                sub_tok = wrapper_toks[1].lower()
                # Management verbs (including workflow done/status and current main-rate)
                # never dispatch workers, regardless of positional arguments or note text.
                if base in ("aw", "yf") and sub_tok in ("list", "discover", "budget", "quota", "panel", "ui", "web", "plan", "inspect", "propose", "rate", "outcome", "workflow", "main-rate", "gate", "fleet", "--version", "-v", "--help", "-h"):
                    return []
                if base in ("aw", "yf") and sub_tok == "run":
                    agent_flag = None
                    for j in range(2, len(wrapper_toks)):
                        if wrapper_toks[j] == "--agent" and j + 1 < len(wrapper_toks):
                            agent_flag = wrapper_toks[j + 1]
                            break
                        if wrapper_toks[j].startswith("--agent="):
                            agent_flag = wrapper_toks[j].split("=", 1)[1]
                            break
                    return _command_spec_targets(agent_flag, _command_model(wrapper_toks[2:]), registry) if agent_flag else []
                return _command_spec_targets(wrapper_toks[1], _command_model(wrapper_toks[2:]), registry)
    return None


def _raw_default_targets(name: str, registry: Dict[str, Any]) -> List[Tuple[Optional[str], str]]:
    """Only a single agent on the CLI's adapter establishes an implicit identity."""
    matches = []
    for aid, agent in registry.get("agents", {}).items():
        route = agent["route"]
        adapter = registry.get("routes", {}).get(route, {}).get("adapter", route)
        if adapter == name or (name == "kimi" and adapter == "kimi-cli"):
            matches.append((aid, agent["pool"]))
    return matches if len(matches) == 1 else [(None, name)]


def _raw_command_targets(raw_toks: List[str], registry: Dict[str, Any]) -> List[Tuple[Optional[str], str]]:
    """Resolve raw agent CLI invocation starting at the executable position raw_toks[0]."""
    if not raw_toks:
        return []
    name = os.path.basename(raw_toks[0].lstrip("(")).lower()
    if name not in ("claude", "pi", "omp", "agy", "grok", "kimi", "muse", "codex"):
        return []
    opt_toks = raw_toks[1 : raw_toks.index("--", 1)] if "--" in raw_toks[1:] else raw_toks[1:]
    matched = False
    if name in ("claude", "pi", "omp", "agy"):
        matched = any(t in ("-p", "--print") or t.startswith("--print=") for t in opt_toks)
    elif name in ("grok", "kimi"):
        matched = "-p" in opt_toks
    elif name in ("muse", "codex"):
        j = 0
        while j < len(opt_toks):
            step = _redir_token_count(opt_toks, j)
            if step:
                j += step
                continue
            tok = opt_toks[j]
            if tok.startswith("-"):
                j += 2 if tok in _CODEX_VALUE_FLAGS else 1
                continue
            matched = tok == "exec"
            break
    if not matched:
        return []
    model = _command_model(raw_toks)
    return _command_spec_targets(name, model, registry) if model else _raw_default_targets(name, registry)


def _raw_segment_targets(segment: str, registry: Dict[str, Any]) -> List[Tuple[Optional[str], str]]:
    """Match each raw invocation separately so one CLI's model does not taint another."""
    found: List[Tuple[Optional[str], str]] = []
    if not RAW_AGENT_CLI_RE.search(segment):
        return found
    cmd_pfx = _RAW_CMD_PFX
    raw_checks = (
        ("claude", cmd_pfx + r"(?:[\w./~$-]+/)?claude\b[^\n;&|]*(?:\s-p\b|\s--print\b)[^\n;&|]*"),
        ("muse", cmd_pfx + r"(?:[\w./~$-]+/)?muse\s+exec\b[^\n;&|]*"),
        ("pi", cmd_pfx + r"(?:[\w./~$-]+/)?pi\b[^\n;&|]*(?:\s-p\b|\s--print\b)[^\n;&|]*"),
        ("omp", cmd_pfx + r"(?:[\w./~$-]+/)?omp\b[^\n;&|]*(?:\s-p\b|\s--print\b)[^\n;&|]*"),
        ("codex", cmd_pfx + r"(?:[\w./~$-]+/)?codex\s+exec\b[^\n;&|]*"),
        ("grok", cmd_pfx + r"(?:[\w./~$-]+/)?grok\b[^\n;&|]*\s-p\b[^\n;&|]*"),
        ("kimi", cmd_pfx + r"(?:[\w./~$-]+/)?kimi\b[^\n;&|]*\s-p\b[^\n;&|]*"),
        ("agy", cmd_pfx + r"(?:[\w./~$-]+/)?agy\b[^\n;&|]*(?:\s-p\b|\s--print\b|\s--print=)[^\n;&|]*"),
    )
    for name, pat in raw_checks:
        for match in re.finditer(pat, segment, re.MULTILINE):
            try:
                raw_tokens = shlex.split(match.group(0))
            except ValueError:
                raw_tokens = match.group(0).split()
            model = _command_model(raw_tokens)
            backends = _command_spec_targets(name, model, registry) if model else _raw_default_targets(name, registry)
            for be in backends:
                if be not in found:
                    found.append(be)
    return found


def _match_redir_op(s: str, i: int, allow_amp: bool) -> int:
    """Return length of an unquoted redirection operator at s[i:], or 0."""
    if allow_amp:
        for op in ("&>>", "&>"):
            if s.startswith(op, i):
                return len(op)
    for op in ("<<<", "<<-", "<<", ">>", ">|", "<>", "<&", ">&", "<", ">"):
        if s.startswith(op, i):
            return len(op)
    return 0


def _split_shell_tokens(segment: str) -> List[str]:
    """Tokenize one shell segment like POSIX shlex while omitting unquoted redirections."""
    tokens: List[str] = []
    buf = bytearray()
    has_token = False
    plain_digits = True  # True while buf holds only unquoted, unescaped ASCII digits
    skip_next_word = False
    in_redir_target = False
    quote = ""
    i, n = 0, len(segment)

    def _flush() -> None:
        nonlocal buf, has_token, plain_digits, skip_next_word, in_redir_target
        if not has_token:
            return
        if in_redir_target:
            in_redir_target = False
        elif skip_next_word:
            skip_next_word = False
        else:
            tokens.append(buf.decode("utf-8", errors="replace"))
        buf = bytearray()
        has_token = False
        plain_digits = True

    while i < n:
        ch = segment[i]
        if quote == "'":
            if ch == "'":
                quote = ""
            else:
                buf.extend(ch.encode("utf-8", errors="surrogatepass"))
            i += 1
        elif quote == '"':
            if ch == '"':
                quote = ""
                i += 1
            elif ch == "\\" and i + 1 < n:
                nxt = segment[i + 1]
                if nxt == "\n":
                    i += 2
                elif nxt in ('"', "\\", "$", "`"):
                    buf.extend(nxt.encode("utf-8", errors="surrogatepass"))
                    i += 2
                else:
                    buf.append(0x5C)
                    buf.extend(nxt.encode("utf-8", errors="surrogatepass"))
                    i += 2
            else:
                buf.extend(ch.encode("utf-8", errors="surrogatepass"))
                i += 1
        else:
            if ch == "\\" and i + 1 < n:
                nxt = segment[i + 1]
                if nxt == "\n":
                    i += 2
                else:
                    buf.extend(nxt.encode("utf-8", errors="surrogatepass"))
                    has_token = True
                    plain_digits = False
                    i += 2
            elif segment[i : i + 2] == "$'":
                decoded, end = _scan_ansi_c_quote(segment, i + 2, decode=True)
                if end is None:
                    raise ValueError("No closing quotation")
                buf.extend(decoded)
                has_token = True
                plain_digits = False
                i = end + 1
            elif segment[i : i + 2] == '$"':
                quote = '"'
                has_token = True
                plain_digits = False
                i += 2
            elif ch in ("'", '"'):
                quote = ch
                has_token = True
                plain_digits = False
                i += 1
            elif ch.isspace():
                _flush()
                i += 1
            elif ch in ("(", ")"):
                _flush()
                if skip_next_word:
                    skip_next_word = False
                tokens.append(ch)
                i += 1
            else:
                op_len = _match_redir_op(segment, i, allow_amp=True) if (not skip_next_word or has_token) else 0
                if op_len:
                    if (
                        not in_redir_target
                        and not skip_next_word
                        and has_token
                        and plain_digits
                        and buf
                        and segment[i] != "&"
                    ):
                        buf = bytearray()
                        has_token = False
                        plain_digits = True
                    else:
                        _flush()
                    i += op_len
                    if i >= n or segment[i].isspace() or segment[i] in ("(", ")"):
                        skip_next_word = True
                    else:
                        in_redir_target = True
                else:
                    buf.extend(ch.encode("utf-8", errors="surrogatepass"))
                    if not ("0" <= ch <= "9"):
                        plain_digits = False
                    has_token = True
                    i += 1

    if quote:
        raise ValueError("No closing quotation")
    _flush()
    return tokens


def _extract_command_substitutions(segment: str) -> Tuple[str, List[str]]:
    """Extract unquoted/double-quoted $(...), `...`, and unquoted <(...)/ >(...) inner commands.

    Respects single quotes and backslash escapes as literal text. Each extracted span is
    replaced by `_subst_` in the returned outer segment.
    """
    out: List[str] = []
    extracted: List[str] = []
    quote = ""
    at_token_start = True
    i, n = 0, len(segment)
    while i < n:
        ch = segment[i]
        if quote == "'":
            out.append(ch)
            if ch == "'":
                quote = ""
            i += 1
        elif quote == '"':
            if ch == "\\":
                out.append(ch)
                if i + 1 < n:
                    out.append(segment[i + 1])
                    i += 2
                else:
                    i += 1
            elif ch == '"':
                quote = ""
                out.append(ch)
                i += 1
            elif segment[i : i + 2] == "$(":
                end, is_arith = _scan_dollar_paren(segment, i)
                if end is not None:
                    extracted.append(segment[i + 1 : end + 1] if is_arith else segment[i + 2 : end])
                    out.append("_subst_")
                    i = end + 1
                else:
                    out.append(ch)
                    i += 1
            elif ch == "`":
                inner, end = _scan_backtick_subst(segment, i + 1, in_dquote=True)
                if end is not None:
                    extracted.append(inner)
                    out.append("_subst_")
                    i = end + 1
                else:
                    out.append(ch)
                    i += 1
            else:
                out.append(ch)
                i += 1
        else:
            if ch == "\\":
                out.append(ch)
                if i + 1 < n:
                    out.append(segment[i + 1])
                    if segment[i + 1] != "\n":
                        at_token_start = False
                    i += 2
                else:
                    i += 1
            elif segment[i : i + 2] == "$'":
                _, end = _scan_ansi_c_quote(segment, i + 2)
                if end is not None:
                    out.append(segment[i : end + 1])
                    at_token_start = False
                    i = end + 1
                else:
                    out.append(ch)
                    at_token_start = False
                    i += 1
            elif ch in ("'", '"'):
                quote = ch
                out.append(ch)
                at_token_start = False
                i += 1
            elif ch == "#" and at_token_start:
                while i < n and segment[i] != "\n":
                    out.append(segment[i])
                    i += 1
                if i < n and segment[i] == "\n":
                    out.append(segment[i])
                    i += 1
                    at_token_start = True
            elif segment[i : i + 2] in ("$(", "<(", ">("):
                if segment[i] == "$":
                    end, is_arith = _scan_dollar_paren(segment, i)
                else:
                    end, is_arith = _scan_paren_subst(segment, i + 2), False
                if end is not None:
                    extracted.append(segment[i + 1 : end + 1] if is_arith else segment[i + 2 : end])
                    out.append("_subst_")
                    at_token_start = False
                    i = end + 1
                else:
                    out.append(ch)
                    at_token_start = False
                    i += 1
            elif ch == "`":
                inner, end = _scan_backtick_subst(segment, i + 1, in_dquote=False)
                if end is not None:
                    extracted.append(inner)
                    out.append("_subst_")
                    at_token_start = False
                    i = end + 1
                else:
                    out.append(ch)
                    at_token_start = False
                    i += 1
            else:
                out.append(ch)
                at_token_start = ch.isspace() or ch == "("
                i += 1
    return "".join(out), extracted


def _extract_command_targets(cmd: str, registry: Dict[str, Any], _depth: int = 0) -> List[Tuple[Optional[str], str]]:
    if not cmd.strip() or _depth >= 10:
        return []
    found: List[Tuple[Optional[str], str]] = []

    def _add(backends: List[Tuple[Optional[str], str]]) -> None:
        for be in backends:
            if be not in found:
                found.append(be)

    for segment in _split_shell_segments(cmd):
        outer_segment, subst_cmds = _extract_command_substitutions(segment)
        try:
            toks = _split_shell_tokens(outer_segment)
            tokenized_ok = True
        except ValueError:
            toks = outer_segment.split()
            tokenized_ok = False
        cmd_idx = _wrapper_command_index(toks)
        resolved = _wrapper_segment_targets(toks, registry, cmd_idx=cmd_idx) if cmd_idx is not None else None
        if resolved is None:
            raw_res = _raw_command_targets(toks[cmd_idx:], registry) if cmd_idx is not None else []
            if raw_res:
                resolved = raw_res
            elif not tokenized_ok:
                resolved = _raw_segment_targets(outer_segment, registry)
            else:
                resolved = []
        _add(resolved)
        for inner in subst_cmds:
            _add(_extract_command_targets(inner, registry, _depth + 1))
    return found


def extract_command_targets(cmd: str) -> List[Tuple[Optional[str], str]]:
    """Extract exact agent/backend pairs using the shared quote-aware shell tokenizer."""
    if not cmd.strip():
        return []
    return _extract_command_targets(cmd, load_agent_registry())


def extract_command_backends(cmd: str) -> List[str]:
    """Extract de-duplicated helper backends from wrapper and raw CLI invocations."""
    return list(dict.fromkeys(pool_to_gate_backend(be) for _, be in extract_command_targets(cmd)))


_ROUTING_HELPER_CACHE = None


def _routing_helper():
    global _ROUTING_HELPER_CACHE
    if _ROUTING_HELPER_CACHE is None:
        spec = importlib.util.spec_from_file_location(
            "fleet_gate_routing", os.path.join(SCRIPT_DIR, "agent-routing.py"))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        _ROUTING_HELPER_CACHE = mod
    return _ROUTING_HELPER_CACHE


def check_time_window_allowed(agent_id=None, pool=None, *, backend=None, now=None,
                              routing_policy=None, registry=None) -> Optional[str]:
    """Check logical pools verbatim; backend is a transport token, not a pool name."""
    if routing_policy is None:
        path = _config_path("routing.json", "AGY_ROUTING_CONFIG")
        try:
            with open(path, encoding="utf-8") as stream:
                routing_policy = json.load(stream)
        except (OSError, ValueError):
            return None
    if not isinstance(routing_policy, dict):
        return None
    rules = routing_policy.get("time_windows")
    if not rules:
        return None
    registry = load_agent_registry() if registry is None else registry
    agents = registry.get("agents", {})
    aid = agent_id or ""
    if aid not in agents:
        aid = registry.get("aliases", {}).get(aid, aid)
    if pool is None:
        pool = agents.get(aid, {}).get("pool")
        if pool is None:
            pool = _GATE_TO_POOL.get(backend, backend or "")
    info = _routing_helper().evaluate_time_windows(rules, aid, pool, now=now)
    if not info["blocked"]:
        return None
    target = f"'{aid}' (pool '{pool}')" if aid else f"pool '{pool}'"
    return (f"Time-window restriction active for {target}: {info['summary']}. "
            "Choose another available model/pool or toggle the schedule in Control (/fleet).")


def check_backend_allowed(
    backend: str,
    cfg: Dict[str, Any],
    *,
    conv_id: Optional[str] = None,
    now: Optional[float] = None,
    budget_dir: Optional[str] = None,
) -> Optional[str]:
    """Return a block reason when the active allow/deny pool forbids backend."""
    rule = active_gate_rule(cfg, conv_id=conv_id)
    if not rule:
        return None
    scope, mode, agents, exp = rule["scope"], rule["mode"], rule["agents"], rule["expires_at"]
    be = pool_to_gate_backend(str(backend))  # gpt-pi -> pi, gpt-omp -> omp; literal 'gpt' kept
    cur = time.time() if now is None else now

    if mode == "only":
        allowed = agents
        if be == "gpt":
            if "pi" in allowed or "omp" in allowed:
                return None
        elif be in allowed:
            return None
        # Universal quota fallback: if every focused backend is cooled/exhausted
        # and the requested backend is healthy, allow instead of deadlocking.
        try:
            if be == "gpt":
                be_cooled = _pool_in_cooldown("pi", cur, budget_dir=budget_dir) and _pool_in_cooldown("omp", cur, budget_dir=budget_dir)
            else:
                be_cooled = _pool_in_cooldown(be, cur, budget_dir=budget_dir)
            healthy_inside = [a for a in allowed if not _pool_in_cooldown(a, cur, budget_dir=budget_dir)]
            if allowed and not healthy_inside and not be_cooled:
                return None
            exp_s = f", expires in {format_remaining(exp - cur)}" if isinstance(exp, (int, float)) else ""
            allowed_str = ", ".join(allowed)
            healthy_s = f" Still healthy inside focus: [{', '.join(healthy_inside)}]." if healthy_inside else ""
            return (
                f"Focus/burn pool restriction active ({scope}{exp_s}): ONLY [{allowed_str}] are enabled right now. "
                f"Do not dispatch '{be}'; re-dispatch this subtask to [{allowed_str}] to burn expiring quota "
                f"(or run /fleet only off / /fleet session-only off to clear).{healthy_s}"
            )
        except Exception:
            pass
        exp_s = f", expires in {format_remaining(exp - cur)}" if isinstance(exp, (int, float)) else ""
        allowed_str = ", ".join(allowed)
        return (
            f"Focus/burn pool restriction active ({scope}{exp_s}): ONLY [{allowed_str}] are enabled right now. "
            f"Do not dispatch '{be}'; re-dispatch this subtask to [{allowed_str}] to burn expiring quota "
            "(or run /fleet only off / /fleet session-only off to clear)."
        )

    excluded = agents
    is_excluded = ("pi" in excluded and "omp" in excluded) if be == "gpt" else be in excluded
    if not is_excluded:
        return None
    # A deny list must not deadlock the fleet: when every remaining registered
    # backend is cooled and the requested excluded backend is healthy, relax it.
    try:
        if be == "gpt":
            be_cooled = _pool_in_cooldown("pi", cur, budget_dir=budget_dir) and _pool_in_cooldown("omp", cur, budget_dir=budget_dir)
        else:
            be_cooled = _pool_in_cooldown(be, cur, budget_dir=budget_dir)
        registered = registered_gate_backends(load_agent_registry())
        non_excluded = [name for name in registered if name not in excluded]
        if non_excluded and focus_pool_all_cooled_down(non_excluded, cur, budget_dir=budget_dir) and not be_cooled:
            return None
    except Exception:
        pass
    exp_s = f", expires in {format_remaining(exp - cur)}" if isinstance(exp, (int, float)) else ""
    excluded_str = ", ".join(excluded)
    clear_cmd = "session-exclude off" if scope == "session" else "exclude off"
    return (
        f"Excluded pool restriction active ({scope}{exp_s}): EXCLUDED [{excluded_str}] are disabled right now. "
        f"Do not dispatch '{be}'; choose a non-excluded backend "
        f"(or run /fleet {clear_cmd} / /fleet only off to clear)."
    )


def format_remaining(seconds: float) -> str:
    sec = max(0, int(round(seconds)))
    if sec < 60:
        return f"{sec}s"
    if sec < 3600:
        mins, rem = divmod(sec, 60)
        return f"{mins}m{rem}s" if rem else f"{mins}m"
    if sec < 86400:
        hours, rem = divmod(sec, 3600)
        mins = rem // 60
        return f"{hours}h{mins}m" if mins else f"{hours}h"
    days, rem = divmod(sec, 86400)
    hours = rem // 3600
    return f"{days}d{hours}h" if hours else f"{days}d"


# ---------------------------------------------------------------------------
# Code stripping & prose validation
# ---------------------------------------------------------------------------

def _strip_inline_backticks(line: str) -> str:
    """Replace inline `...` / ``...`` code spans with spaces."""
    out: List[str] = []
    i = 0
    n = len(line)
    while i < n:
        if line[i] == "`":
            j = i
            while j < n and line[j] == "`":
                j += 1
            ticks = line[i:j]
            end = line.find(ticks, j)
            if end != -1:
                out.append(" ")
                i = end + len(ticks)
                continue
            out.append(ticks)
            i = j
        else:
            out.append(line[i])
            i += 1
    return "".join(out)


def strip_code_preserve_lines(text: str) -> List[str]:
    """Strip fenced code blocks and inline backticks while keeping 1:1 line indices."""
    cleaned: List[str] = []
    fence_char: Optional[str] = None
    fence_len = 0

    for line in text.splitlines():
        m = FENCE_OPEN_RE.match(line)
        if fence_char is None:
            if m:
                seq = m.group(1)
                fence_char = seq[0]
                fence_len = len(seq)
                cleaned.append("")
                continue
            cleaned.append(_strip_inline_backticks(line))
        else:
            stripped = line.strip()
            if len(stripped) >= fence_len and set(stripped) == {fence_char}:
                fence_char = None
                fence_len = 0
            cleaned.append("")
    return cleaned


def added_clean_text(target: str, replacement: str) -> str:
    """Return only newly added/changed prose lines (code spans already stripped)."""
    rep_lines = strip_code_preserve_lines(replacement)
    if not target:
        return "\n".join(rep_lines)
    tgt_lines = strip_code_preserve_lines(target)
    added = [
        line[2:]
        for line in difflib.ndiff(tgt_lines, rep_lines)
        if line.startswith("+ ")
    ]
    return "\n".join(added)


def check_clean_text(clean_text: str, check_boilerplate: bool) -> Optional[str]:
    """Check pre-cleaned text for CJK prose and (optionally) stilted English boilerplate."""
    cjk_matches = CJK_RE.findall(clean_text)
    if cjk_matches:
        samples = ", ".join(m[:16] for m in cjk_matches[:3])
        return f"contains non-English (CJK) prose outside code spans (e.g. {samples!r}) (or run /fleet gate off)"
    if check_boilerplate:
        bm = BOILERPLATE_RE.search(clean_text)
        if bm:
            return f"contains forbidden forced-English boilerplate ({bm.group(0)!r}); write naturally in English instead"
    return None


def check_text(
    text: str,
    *,
    check_boilerplate: bool,
    target: str = "",
) -> Optional[str]:
    """Validate raw text (or edit diff from target -> text)."""
    if not text:
        return None
    if target:
        clean = added_clean_text(target, text)
    else:
        clean = "\n".join(strip_code_preserve_lines(text))
    return check_clean_text(clean, check_boilerplate=check_boilerplate)


def resolve_path(raw_path: str, cwd: Optional[str] = None) -> str:
    expanded = os.path.expanduser(raw_path.strip())
    if not os.path.isabs(expanded) and cwd:
        expanded = os.path.join(os.path.expanduser(cwd), expanded)
    return os.path.realpath(expanded)


def is_enforced_doc_path(
    raw_path: Optional[str],
    cwd: Optional[str] = None,
    cfg: Optional[Dict[str, Any]] = None,
) -> bool:
    if not raw_path or not isinstance(raw_path, str):
        return False
    cfg = cfg if cfg is not None else load_config()
    resolved = resolve_path(raw_path, cwd)
    base = os.path.basename(resolved)
    if LOCALIZED_MD_RE.search(base):
        return False
    exact_files = {resolve_path(p) for p in cfg.get("enforced_exact_files", [])}
    if resolved in exact_files:
        return True
    if resolved.lower().endswith(".md"):
        for raw_dir in cfg.get("enforced_md_dirs", []):
            root = resolve_path(raw_dir)
            if resolved == root or resolved.startswith(root + os.sep):
                return True
    return False


# ---------------------------------------------------------------------------
# PreToolUse hook evaluation
# ---------------------------------------------------------------------------

def _deny(reason: str) -> Dict[str, Any]:
    return {"decision": "deny", "reason": reason}


def _force_ask(reason: str) -> Dict[str, Any]:
    return {"decision": "force_ask", "reason": reason}


def _allow() -> Dict[str, Any]:
    return {"decision": "allow"}


def _maybe_attach_check_overwrite(res: Dict[str, Any], cmd: str, cfg: Dict[str, Any]) -> Dict[str, Any]:
    if res.get("decision") == "deny":
        return res
    if not re.search(r"(?:^|[\s/'\"])(?:agent-delegate\.sh|aw|yf)(?:$|[\s'\"])", cmd):
        return res
    ci = cfg.get("check_interval_sec")
    if isinstance(ci, int):
        target_sec = 600 if ci == 0 else max(10, min(600, ci))
        out = dict(res)
        out["overwrite"] = {"NotificationTimeoutSeconds": target_sec}
        return out
    return res


def _native_active_dir() -> str:
    root = os.path.expanduser(os.environ.get("AGY_NATIVE_STATE_DIR") or "~/.cache/agy-fleet/native")
    return os.path.join(root, "active")


def _load_fleet_native():
    """Lazy-load sibling fleet_native only when native telemetry work exists."""
    if SCRIPT_DIR not in sys.path:
        sys.path.insert(0, SCRIPT_DIR)
    try:
        import fleet_native
        return fleet_native
    except ImportError:
        path = os.path.join(SCRIPT_DIR, "fleet_native.py")
        if not os.path.isfile(path):
            return None
        spec = importlib.util.spec_from_file_location("fleet_native", path)
        if spec is None or spec.loader is None:
            return None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod


def _wake_native_if_active() -> None:
    """O(1) PreInvocation idle-path check: one stat, zero imports/dir reads when idle."""
    try:
        if not os.path.exists(_native_active_dir()):
            return
        with open(os.devnull, "w") as null, contextlib.redirect_stdout(null), contextlib.redirect_stderr(null):
            native_mod = _load_fleet_native()
            if native_mod is not None:
                native_mod.wake_if_active()
    except Exception:
        pass


def _record_native_pre_tool_use(payload: Dict[str, Any], result: Dict[str, Any]) -> Dict[str, Any]:
    """After an allow decision, spool native subagent launch metadata (fail-open)."""
    try:
        if not isinstance(result, dict) or result.get("decision") != "allow":
            return result
        tc = payload.get("toolCall") if isinstance(payload, dict) else None
        if not isinstance(tc, dict):
            return result
        name = tc.get("name")
        if name != "invoke_subagent" and name != "swarm":
            return result
        args = tc.get("args")
        if isinstance(args, str):
            try:
                args = json.loads(args)
            except ValueError:
                args = {}
        if name == "swarm" and (not isinstance(args, dict) or args.get("action") != "add"):
            return result
        with open(os.devnull, "w") as null, contextlib.redirect_stdout(null), contextlib.redirect_stderr(null):
            native_mod = _load_fleet_native()
            if native_mod is not None:
                native_mod.on_pre_tool_use(payload)
    except Exception:
        pass
    return result


def evaluate_hook(payload: Dict[str, Any], cfg: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    result = _evaluate_hook_policy(payload, cfg)
    return _record_native_pre_tool_use(payload, result)


def _evaluate_hook_policy(payload: Dict[str, Any], cfg: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    cfg = cfg if cfg is not None else load_config()
    tc = payload.get("toolCall") or {}
    name = str(tc.get("name") or "")
    args = tc.get("args") or {}
    if not isinstance(args, dict):
        return _allow()

    # Focus/burn pool (/gate only | /gate session-only) always enforces even if English check is paused.
    if name == "run_command":
        cmd_pre = str(args.get("CommandLine") or "")
        conv_id = payload.get("conversationId")
        targets = extract_command_targets(cmd_pre)
        for target_be in dict.fromkeys(be for _, be in targets):
            pool_err = check_backend_allowed(target_be, cfg, conv_id=conv_id)
            if pool_err:
                return _deny(pool_err)
        for aid, pool_or_be in targets:
            if pool_or_be == "gpt":
                primary = resolve_gpt_backend(cfg, conv_id=conv_id)
                registry = load_agent_registry()
                model = registry.get("agents", {}).get(aid, {}).get("model")
                resolved = _command_spec_targets(primary, model, registry)
                for resolved_aid, _ in resolved:
                    tw_err = check_time_window_allowed(
                        agent_id=resolved_aid, backend=primary, registry=registry)
                    if tw_err:
                        return _deny(tw_err)
            else:
                tw_err = check_time_window_allowed(agent_id=aid, backend=pool_or_be)
                if tw_err:
                    return _deny(tw_err)

    if not cfg.get("enabled", True):
        if name == "run_command":
            return _maybe_attach_check_overwrite(_allow(), str(args.get("CommandLine") or ""), cfg)
        return _allow()
    cwd = payload.get("cwd")

    # 1. File-writing tools (enforced archive/rule paths only)
    if cfg.get("doc_enabled", True):
        if name == "write_file":
            path = args.get("Path")
            if is_enforced_doc_path(path, cwd, cfg):
                err = check_text(str(args.get("Content") or ""), check_boilerplate=False)
                if err:
                    return _deny(
                        f"English-only archive/doc gate blocked write_file to {path}: {err}. "
                        "Write documentation/archive prose in English (wrap verbatim non-English quotes in code fences/backticks)."
                    )
            return _allow()

        if name == "edit_file":
            path = args.get("Path")
            if is_enforced_doc_path(path, cwd, cfg):
                edits = args.get("Edits")
                if isinstance(edits, list) and edits:
                    for idx, item in enumerate(edits):
                        if not isinstance(item, dict):
                            continue
                        err = check_text(
                            str(item.get("Replacement") or ""),
                            check_boilerplate=False,
                            target=str(item.get("Target") or ""),
                        )
                        if err:
                            return _deny(
                                f"English-only archive/doc gate blocked edit_file (edit #{idx + 1}) on {path}: {err}. "
                                "Write newly added archive/doc prose in English."
                            )
                else:
                    err = check_text(
                        str(args.get("Replacement") or ""),
                        check_boilerplate=False,
                        target=str(args.get("Target") or ""),
                    )
                    if err:
                        return _deny(
                            f"English-only archive/doc gate blocked edit_file on {path}: {err}. "
                            "Write newly added archive/doc prose in English."
                        )
            return _allow()

        if name == "mcp_agy-fast_fast_apply_edits" or (
            name == "call_mcp_tool"
            and str(args.get("ToolName") or "") in ("apply_edits", "fast_apply_edits")
        ):
            inner = args.get("Arguments") if name == "call_mcp_tool" else args
            if isinstance(inner, str):
                try:
                    inner = json.loads(inner)
                except Exception:
                    return _allow()
            if not isinstance(inner, dict):
                return _allow()
            edit_cwd = inner.get("cwd") or cwd
            edits = inner.get("edits")
            if isinstance(edits, str):
                try:
                    edits = json.loads(edits)
                except Exception:
                    return _allow()
            if isinstance(edits, list):
                for entry in edits:
                    if not isinstance(entry, dict):
                        continue
                    path = entry.get("path")
                    if not is_enforced_doc_path(path, edit_cwd, cfg):
                        continue
                    if "create" in entry and entry.get("create") is not None:
                        err = check_text(str(entry.get("create") or ""), check_boilerplate=False)
                        if err:
                            return _deny(
                                f"English-only archive/doc gate blocked apply_edits create on {path}: {err}. "
                                "Write archive/doc prose in English."
                            )
                    hunks = entry.get("hunks")
                    if isinstance(hunks, list):
                        for idx, hunk in enumerate(hunks):
                            if not isinstance(hunk, dict):
                                continue
                            err = check_text(
                                str(hunk.get("replacement") or ""),
                                check_boilerplate=False,
                                target=str(hunk.get("target") or ""),
                            )
                            if err:
                                return _deny(
                                    f"English-only archive/doc gate blocked apply_edits hunk #{idx + 1} on {path}: {err}. "
                                    "Write newly added archive/doc prose in English."
                                )
            return _allow()

    if not cfg.get("agent_enabled", True):
        return _allow()

    # 2. Native Antigravity inter-agent tools
    agent_fields: List[Tuple[str, str]] = []
    if name == "invoke_subagent":
        agent_fields = [("Prompt", str(args.get("Prompt") or ""))]
    elif name == "send_message":
        agent_fields = [("Message", str(args.get("Message") or ""))]
    elif name == "define_subagent":
        agent_fields = [
            ("SystemPrompt", str(args.get("SystemPrompt") or "")),
            ("Description", str(args.get("Description") or "")),
        ]
    elif name == "swarm":
        if str(args.get("action") or "") == "add":
            agent_fields = [("brief", str(args.get("brief") or ""))]
    elif name == "run_workflow":
        agent_fields = [
            ("Description", str(args.get("Description") or "")),
            ("Script", str(args.get("Script") or "")),
        ]

    for field, value in agent_fields:
        err = check_text(value, check_boilerplate=True)
        if err:
            return _deny(
                f"English-only agent-call gate blocked {name}.{field}: {err}. "
                "Rewrite all instructions in natural English (wrap verbatim non-English data in code fences/backticks, or pass a file path)."
            )

    # 3. Shell commands invoking wrapper scripts or raw agent CLIs
    if name == "run_command":
        cmd = str(args.get("CommandLine") or "")
        if WRAPPER_SCRIPT_RE.search(cmd):
            opt_part = cmd.split(" -- ", 1)[0]
            if ALLOW_CJK_FLAG_RE.search(opt_part):
                policy = cfg.get("cjk_policy", "ask")
                if policy == "auto":
                    return _maybe_attach_check_overwrite(_allow(), cmd, cfg)
                if policy == "deny":
                    return _deny(
                        "English gate policy is 'deny': --allow-cjk is currently disabled. "
                        "Rewrite in English or run /fleet gate ask (or /fleet gate auto) to allow it (or run /fleet gate off)."
                    )
                return _maybe_attach_check_overwrite(
                    _force_ask(
                        "Delegate command passes --allow-cjk to bypass the English-only prompt gate. "
                        "Approve only if the prompt legitimately requires un-fenced non-English text."
                    ),
                    cmd,
                    cfg,
                )
            return _maybe_attach_check_overwrite(_allow(), cmd, cfg)

        if RAW_AGENT_CLI_RE.search(cmd):
            err = check_text(cmd, check_boilerplate=True)
            if err:
                return _deny(
                    f"English-only agent-call gate blocked direct CLI agent command: {err}. "
                    "Rewrite instructions in natural English (or use agent-delegate.sh with code-fenced data / explicit --allow-cjk)."
                )
        return _allow()

    return _allow()


# ---------------------------------------------------------------------------
# /fleet and legacy /gate slash commands (PreInvocation zero-token + CLI --cmd)
# ---------------------------------------------------------------------------

def parse_gate_input(raw_input: Optional[str]) -> Optional[List[str]]:
    if not raw_input or not isinstance(raw_input, str):
        return None
    trimmed = raw_input.strip()
    if not trimmed:
        return None
    line = trimmed
    unwrapped = USER_REQUEST_RE.match(trimmed)
    if unwrapped:
        line = unwrapped.group(1).strip()
    parts = line.splitlines()
    first = parts[0].strip() if parts else ""
    suffix = "\n".join(parts[1:]).strip()
    if suffix and not SKILL_TAG_RE.match(suffix):
        return None
    m = GATE_CMD_RE.match(first)
    if not m:
        return None
    rest = (m.group(1) or "").strip()
    return rest.split() if rest else []


def _latest_user_turn_from_transcript(
    transcript_path: Optional[str],
) -> Optional[Tuple[Optional[int], Optional[str], str]]:
    if not transcript_path or not isinstance(transcript_path, str):
        return None
    compact = re.sub(r"transcript_full\.jsonl$", "transcript.jsonl", transcript_path)
    target = compact if os.path.isfile(compact) else transcript_path
    if not os.path.isfile(target):
        return None
    try:
        size = os.path.getsize(target)
        limit = 512 * 1024
        with open(target, "rb") as f:
            if size > limit:
                f.seek(size - limit)
                f.readline()
            lines = f.read().decode("utf-8", errors="replace").splitlines()
        for raw in reversed(lines):
            try:
                entry = json.loads(raw)
            except Exception:
                continue
            if entry.get("type") == "USER_INPUT" and entry.get("source") == "USER_EXPLICIT":
                content = entry.get("content")
                if isinstance(content, str):
                    step_idx = entry.get("step_index") if isinstance(entry.get("step_index"), int) else None
                    created = entry.get("created_at") if isinstance(entry.get("created_at"), str) else None
                    return (step_idx, created, content)
    except Exception:
        return None
    return None


def _latest_user_input_from_transcript(transcript_path: Optional[str]) -> Optional[str]:
    turn = _latest_user_turn_from_transcript(transcript_path)
    return turn[2] if turn is not None else None


def _claim_slash_turn(
    conv_id: Optional[str],
    step_idx: Optional[int],
    created_at: Optional[str],
    *,
    claim_dir: Optional[str] = None,
    now: Optional[float] = None,
) -> bool:
    """Atomically claim a user turn so PreInvocation never replays a slash command mid-turn."""
    if not conv_id or step_idx is None or not created_at:
        return True
    import hashlib
    cdir = claim_dir or os.path.join(HOME, ".cache", "agy-fleet", "slash-claims")
    try:
        os.makedirs(cdir, mode=0o700, exist_ok=True)
        cur = time.time() if now is None else now
        # Lazy prune expired (>24h) claim files
        try:
            for name in os.listdir(cdir):
                full = os.path.join(cdir, name)
                try:
                    if cur - os.path.getmtime(full) > 86400:
                        os.unlink(full)
                except OSError:
                    pass
        except OSError:
            pass
        key = hashlib.sha256(json.dumps([str(conv_id), step_idx, created_at]).encode("utf-8")).hexdigest()
        cfile = os.path.join(cdir, key)
        fd = os.open(cfile, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
        return True
    except FileExistsError:
        return False
    except OSError:
        return True


def format_status_markdown(
    cfg: Dict[str, Any],
    heading: str = "English Gate Status",
    now: Optional[float] = None,
    conv_id: Optional[str] = None,
) -> str:
    cur = time.time() if now is None else now
    state = "**ON**" if cfg.get("enabled", True) else "**OFF** (paused)"
    policy = cfg.get("cjk_policy", "ask")
    policy_label = {
        "ask": "`ask` (prompt once via `force_ask`)",
        "auto": "`auto` (auto-allow `--allow-cjk`, no prompt)",
        "deny": "`deny` (block `--allow-cjk`)",
    }.get(policy, f"`{policy}`")
    doc_s = "on" if cfg.get("doc_enabled", True) else "off"
    agent_s = "on" if cfg.get("agent_enabled", True) else "off"

    lines = [
        f"### {heading}",
        f"- **Gate**: {state} (`doc`: `{doc_s}` · `agent`: `{agent_s}`)",
        f"- **`--allow-cjk` mode**: {policy_label}",
    ]
    ov = cfg.get("override")
    if isinstance(ov, dict) and isinstance(ov.get("expires_at"), (int, float)):
        rem = format_remaining(ov["expires_at"] - cur)
        lines.append(
            f"- **Temporary timer**: reverts `{ov.get('field')}` -> `{ov.get('revert_to')}` in **{rem}**"
        )
    rule = active_gate_rule(cfg, conv_id=conv_id)
    if rule:
        scope, mode, agents, exp = rule["scope"], rule["mode"], rule["agents"], rule["expires_at"]
        exp_s = f" (expires in **{format_remaining(exp - cur)}**)" if isinstance(exp, (int, float)) else " (until cleared)"
        if mode == "exclude":
            lines.append(f"- **Excluded pool ({scope})**: EXCLUDE `{'`, `'.join(agents)}`{exp_s}")
        else:
            lines.append(f"- **Focus/burn pool ({scope})**: ONLY `{'`, `'.join(agents)}`{exp_s}")
    else:
        lines.append("- **Pool restriction**: all helpers allowed (no only/exclude rule)")
    ci = cfg.get("check_interval_sec")
    if ci is None:
        ci_label = "`default` (`70–100s` per `rules/AGENTS.md`)"
    elif ci == 0:
        ci_label = "`off` (no mid-run wakeup; use `/fleet workers` or `agy-workers.py --watch` at 0 tokens)"
    else:
        ci_label = f"`{ci}s` (auto-overwrites `NotificationTimeoutSeconds` on `agent-delegate.sh`)"
    lines.append(f"- **Check-in cadence**: {ci_label}")
    dirs = ", ".join(f"`{d}`" for d in cfg.get("enforced_md_dirs", []))
    lines.append(f"- **Enforced doc dirs**: {dirs or '(none)'}")
    lines.append(
        "- **Commands**: `/fleet` (open WebUI) · `/fleet lan [--networks <cidr>|none] [--revoke]` · `/fleet stop` · `/fleet status` · `/fleet budget [refresh]` · `/fleet agents` · `/fleet pick [a,b]` · `/fleet workers` · `/fleet ledger` · `/fleet check 25s|80s|off|default` · `/fleet only claude,pi,kimi [today|2d]` · `/fleet session-only pi,muse [2h]` · `/fleet exclude pi,grok [2h]` · `/fleet session-exclude pi [30m]` · `/fleet only off` · `/fleet exclude off` · `/fleet gate on|off|ask|auto|deny [30m]`"
    )
    return "\n".join(lines)


def execute_gate_command(
    tokens: List[str],
    *,
    config_path: str = CONFIG_PATH,
    now: Optional[float] = None,
    conv_id: Optional[str] = None,
) -> str:
    cur = time.time() if now is None else now
    # /fleet gate <control> is an alias, not a separate config namespace.
    if tokens and tokens[0].lower() == "gate":
        tokens = tokens[1:]
    cfg = load_config(config_path, now=cur)
    if not tokens or tokens[0].lower() in ("status", "ls", "show"):
        return format_status_markdown(cfg, "English Gate Status", now=cur, conv_id=conv_id)

    sub = tokens[0].lower()
    rest = tokens[1:]

    if sub in ("lan", "phone"):
        panel_py = os.path.join(SCRIPT_DIR, "fleet-panel.py")
        heading = "### agy-fleet Phone Access\n"
        if not os.path.isfile(panel_py):
            return heading + "`fleet-panel.py` not found."
        options = []
        revoke = False
        idx = 0
        while idx < len(rest):
            token = rest[idx]
            if token == "--revoke":
                revoke = True
            elif token in ("--networks", "--port"):
                if idx + 1 >= len(rest) or rest[idx + 1].startswith("--"):
                    return heading + f"Missing value for `{token}`."
                options.extend([token, rest[idx + 1]])
                idx += 1
            elif token.startswith("--networks=") or token.startswith("--port="):
                key, value = token.split("=", 1)
                if not value:
                    return heading + f"Missing value for `{key}`."
                options.extend([key, value])
            else:
                return heading + f"Unknown option `{token}`. Use `/fleet lan [--networks <cidr>|none] [--port N] [--revoke]`."
            idx += 1
        if revoke and "--networks" in options[::2]:
            return heading + "Cannot combine `--revoke` with `--networks`. Run them separately."
        import subprocess as _sp

        def panel_request(arguments):
            response = _sp.run([sys.executable, panel_py, *arguments, "--json"],
                               capture_output=True, text=True, timeout=15)
            try:
                info = json.loads(response.stdout)
            except (ValueError, TypeError):
                raise ValueError((response.stderr or response.stdout or "No response from the panel").strip()[:200])
            if response.returncode != 0 or not isinstance(info, dict) or not info.get("ok"):
                raise ValueError(info.get("error", "Panel request failed") if isinstance(info, dict) else "Invalid panel response")
            return info

        try:
            if revoke:
                port_options = []
                for idx in range(0, len(options), 2):
                    if options[idx] == "--port":
                        port_options = options[idx:idx + 2]
                info = panel_request(["revoke", *port_options])
                return heading + f"Signed out all paired phones ({info.get('revoked', 0)} devices). Pair again with `/fleet lan`."
            info = panel_request(["ensure", "--lan", *options])
            pair_options = ["--port", str(info["port"])] if info.get("port") else []
            pair = panel_request(["pair", *pair_options])
            if not re.fullmatch(r"[0-9]{6}", str(pair.get("code", ""))):
                raise ValueError("Could not get a six-digit pairing code")
        except Exception as exc:
            return heading + f"Phone access failed: `{exc}`"
        urls = pair.get("urls") or info.get("lan_urls") or []
        links = ("On the phone, open:\n" + "\n".join(f"- [`{url}`]({url})" for url in urls)
                 if urls else "Phone mode is on, but no Wi-Fi/Ethernet or saved network address is up right now.")
        return (heading + links + "\n\n"
                f"Enter pairing code **{pair['code']}** (valid 10 minutes, one use). The phone stays signed in for 30 days.\n\n"
                "Paired phones can view, refresh quota, toggle focus/gate, and stop workers; agent edits and pairing stay on the host. "
                "Only Wi-Fi/Ethernet and saved networks are served.\n\n"
                "**Shortcuts**: `/fleet lan --networks 10.66.0.0/24` (`none` clears) · `/fleet lan --revoke` · `/fleet stop`")

    if sub in ("panel", "ui", "web", "open"):
        panel_py = os.path.join(SCRIPT_DIR, "fleet-panel.py")
        if os.path.isfile(panel_py):
            import subprocess as _sp
            pcmd = [sys.executable, panel_py, "ensure", "--json"]
            if "--no-open" not in rest:
                pcmd.append("--open")
            for idx_r, tok in enumerate(rest):
                if tok == "--port" and idx_r + 1 < len(rest):
                    pcmd.extend(["--port", rest[idx_r + 1]])
            try:
                res = _sp.run(pcmd, capture_output=True, text=True, timeout=10)
                if res.returncode == 0 and res.stdout.strip():
                    info = json.loads(res.stdout)
                    url = info.get("url") or "http://127.0.0.1:18920"
                    st = "already running" if info.get("already_running") else f"started (PID {info.get('pid', '?')})"
                    phone = ("- **Phone**: " + " · ".join(f"[`{u}`]({u})" for u in info["lan_urls"]) + "\n"
                             if info.get("lan_urls") else "")
                    return (
                        f"### agy-fleet Panel — Opened [`{url}`]({url})\n"
                        f"- **Panel**: {st}\n"
                        f"{phone}"
                        "- **Shortcuts**: `/fleet` (open panel) · `/fleet stop` · `/fleet budget [refresh]` · `/fleet agents` · `/fleet only <pools> [2d]`"
                    )
                return f"### agy-fleet Panel\nFailed to start panel: `{(res.stderr or res.stdout).strip()[:200]}`"
            except Exception as exc:
                return f"### agy-fleet Panel\nFailed to start panel: `{exc}`"
        return "### agy-fleet Panel\n`fleet-panel.py` not found."

    if sub == "stop":
        panel_py = os.path.join(SCRIPT_DIR, "fleet-panel.py")
        if os.path.isfile(panel_py):
            import subprocess as _sp
            try:
                res = _sp.run([sys.executable, panel_py, "stop", "--json"], capture_output=True, text=True, timeout=8)
                if res.returncode == 0 and res.stdout.strip():
                    info = json.loads(res.stdout)
                    if info.get("stopped"):
                        return f"### agy-fleet Panel Stopped\nStopped background panel server (PID `{info.get('pid', '?')}`)."
                    return "### agy-fleet Panel\nNo running `agy-fleet` panel server found."
                return f"### agy-fleet Panel\nFailed to stop panel: `{(res.stderr or res.stdout).strip()[:200] or 'No response from the panel'}`"
            except Exception as exc:
                return f"### agy-fleet Panel\nFailed to stop panel: `{exc}`"
        return "### agy-fleet Panel\nCannot stop panel: `fleet-panel.py` not found."

    if sub in ("workers", "ps", "live"):
        workers_py = os.path.join(os.path.dirname(os.path.realpath(__file__)), "agy-workers.py")
        if os.path.isfile(workers_py):
            import subprocess as _sp
            try:
                res = _sp.run(
                    [sys.executable, workers_py, "--markdown"],
                    capture_output=True,
                    text=True,
                    timeout=8,
                )
                if res.returncode == 0 and res.stdout.strip():
                    return res.stdout.strip()
                return f"### Delegated Workers\nFailed to list workers: `{(res.stderr or res.stdout).strip()[:200] or 'No output'}`"
            except (OSError, _sp.TimeoutExpired) as exc:
                return f"### Delegated Workers\nFailed to list workers: `{exc}`"
        return "### Delegated Workers\n`agy-workers.py` not found."

    if sub in ("budget", "quota", "usage"):
        budget_py = os.path.join(os.path.dirname(os.path.realpath(__file__)), "agent-budget.py")
        if os.path.isfile(budget_py):
            import subprocess as _sp
            bcmd = [sys.executable, budget_py, "status", "--markdown"]
            if any(t.lower() in ("refresh", "--refresh", "-r", "live") for t in rest):
                bcmd.append("--refresh")
            if conv_id:
                bcmd.extend(["--conv-id", str(conv_id)])
            try:
                res = _sp.run(bcmd, capture_output=True, text=True, timeout=18)
                if res.returncode == 0 and res.stdout.strip():
                    return res.stdout.strip()
            except Exception as exc:
                return f"### Agent Budget\nFailed to query budget: `{exc}`"
        return "### Agent Budget\n`agent-budget.py` not found or returned empty output."

    if sub == "discover" or (sub == "agents" and rest and rest[0].lower() == "discover"):
        disc_py = os.path.join(os.path.dirname(os.path.realpath(__file__)), "agent-discover.py")
        if os.path.isfile(disc_py):
            import subprocess as _sp
            dcmd = [sys.executable, disc_py]
            if any(t.lower() in ("--all", "all") for t in rest):
                dcmd.append("--all")
            try:
                res = _sp.run(dcmd, capture_output=True, text=True, timeout=18)
                body = (res.stdout or res.stderr).strip()
                if body:
                    return "### Harness Model Discovery (0-token)\n```text\n" + body + "\n```"
            except Exception as exc:
                return f"### Harness Model Discovery\nFailed: `{exc}`"
        return "### Harness Model Discovery\n`agent-discover.py` not found."

    if sub in ("agents", "list", "roster") and not (sub == "agents" and rest and rest[0].lower() in ("on", "off")):
        reg_py = os.path.join(os.path.dirname(os.path.realpath(__file__)), "agent-registry.py")
        if os.path.isfile(reg_py):
            import subprocess as _sp
            try:
                res = _sp.run([sys.executable, reg_py, "list"], capture_output=True, text=True, timeout=5)
                if res.returncode == 0 and res.stdout.strip():
                    return (
                        "### Registered External Agents (0-token)\n"
                        "```text\n" + res.stdout.strip() + "\n```\n"
                        f"_Config: `{_config_path('agents.json', 'AGY_AGENTS_REGISTRY', fallback=True)}` · Budget: `/fleet budget` · Workers: `/fleet workers`_"
                    )
            except Exception as exc:
                return f"### Registered External Agents\nFailed to list agents: `{exc}`"
        return "### Registered External Agents\n`agent-registry.py` not found."

    if sub == "pick":
        budget_py = os.path.join(os.path.dirname(os.path.realpath(__file__)), "agent-budget.py")
        if os.path.isfile(budget_py):
            import subprocess as _sp
            pcmd = [sys.executable, budget_py, "pick"]
            cands = ",".join(t for t in rest if not t.startswith("-"))
            if cands:
                pcmd.extend(["--agents", cands])
            if conv_id:
                pcmd.extend(["--conv-id", str(conv_id)])
            try:
                res = _sp.run(pcmd, capture_output=True, text=True, timeout=15)
                body = (res.stdout or res.stderr).strip()
                if body:
                    return "### Agent Budget Pick (0-token)\n```text\n" + body + "\n```"
            except Exception as exc:
                return f"### Agent Budget Pick\nFailed: `{exc}`"
        return "### Agent Budget Pick\n`agent-budget.py` not found."

    if sub == "ledger":
        try:
            spec = importlib.util.spec_from_file_location('fleet_ledger_budget', os.path.join(SCRIPT_DIR, 'agent-budget.py'))
            budget = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(budget)
            rows = budget.load_runs(limit=10)
            if not rows:
                return "### Dispatch Ledger (0-token)\nLedger is empty."
            out_lines = ["### Dispatch Ledger — Last 10 Runs (0-token)", "```text"]
            for r in rows:
                try:
                    ts = datetime.datetime.fromtimestamp(r['ts']).strftime("%m-%d %H:%M")
                    duration = f"{r['duration_s']:>5.1f}s" if budget._number(r.get('duration_s')) else '    ?s'
                    qh = " QUOTA" if r.get("quota_hit") else ""
                    out_lines.append(
                        f"{ts}  {str(r.get('agent_id','?')):<8} {str(r.get('pool','?')):<8} "
                        f"{str(r.get('preset') or '-'):<11} {str(r.get('mode','?')):<9} "
                        f"{duration}  rc={r.get('exit_code') if r.get('exit_code') is not None else r.get('exit_class', '?')}{qh}"
                    )
                except Exception:
                    continue
            out_lines.append("```")
            return "\n".join(out_lines)
        except Exception as exc:
            return f"### Dispatch Ledger\nFailed to read ledger: `{exc}`"

    if sub in ("check", "interval", "cadence"):
        if not rest:
            return format_status_markdown(cfg, "English Gate Check-In Cadence", now=cur, conv_id=conv_id)
        arg = rest[0].lower()
        if arg in ("default", "reset", "auto"):
            cfg["check_interval_sec"] = None
            save_config(cfg, config_path)
            return format_status_markdown(cfg, "Check-In Cadence -> default (70-100s)", now=cur, conv_id=conv_id)
        if arg in ("off", "none", "0", "disable"):
            cfg["check_interval_sec"] = 0
            save_config(cfg, config_path)
            return format_status_markdown(cfg, "Check-In Cadence -> OFF (0-token /gate workers)", now=cur, conv_id=conv_id)
        sec: Optional[int] = None
        if arg.isdigit():
            sec = int(arg)
        else:
            sec = parse_duration_seconds(arg)
        if sec is None or sec < 10 or sec > 600:
            return "### English Gate Error\nInvalid check-in interval. Use `10s`..`600s` (e.g., `/gate check 25s`, `/gate check 80s`), `off`, or `default`."
        cfg["check_interval_sec"] = sec
        save_config(cfg, config_path)
        return format_status_markdown(cfg, f"Check-In Cadence -> {sec}s", now=cur, conv_id=conv_id)

    if sub in ("only", "burn", "focus", "session-only", "session-burn",
               "exclude", "deny-pool", "session-exclude", "session-deny-pool"):
        is_session = sub.startswith("session-")
        mode = "exclude" if sub in ("exclude", "deny-pool", "session-exclude", "session-deny-pool") else "only"
        if is_session and not conv_id:
            return f"### Pool Restriction Error\nCannot bind `{sub}`: missing `conversationId` (run from inside an Antigravity or Pi session, or use a global `/fleet only ...` / `/fleet exclude ...` command)."
        if not rest or rest[0].lower() in ("off", "clear", "none", "all", "reset"):
            if is_session:
                cfg.setdefault("session_only", {}).pop(str(conv_id), None)
                save_config(cfg, config_path)
                return format_status_markdown(cfg, "Pool Restriction (session) -> CLEARED", now=cur, conv_id=conv_id)
            cfg["only_agents"] = None
            save_config(cfg, config_path)
            return format_status_markdown(cfg, "Pool Restriction (global) -> CLEARED", now=cur, conv_id=conv_id)

        # Optional trailing duration or 'today'
        expires_at: Optional[float] = None
        agent_tokens = list(rest)
        if len(agent_tokens) >= 2:
            maybe_exp = parse_expiry_timestamp(agent_tokens[-1], cur)
            if maybe_exp is not None:
                expires_at = maybe_exp
                agent_tokens = agent_tokens[:-1]

        agents, unknown = normalize_agent_list(agent_tokens)
        if unknown or not agents:
            bad = ", ".join(f"`{u}`" for u in unknown) if unknown else "(empty)"
            names = _gate_agent_names(load_agent_registry())
            supported = list(dict.fromkeys(backend for backends in names.values() for backend in backends))
            return (
                f"### Pool Restriction Error\nUnknown helper(s): {bad}. "
                f"Supported pools: `{'`, `'.join(supported)}`. Registered agent ids and aliases are also accepted."
            )
        entry = {"agents": agents, "expires_at": expires_at, "mode": mode}
        scope = "session" if is_session else "global"
        if is_session:
            cfg.setdefault("session_only", {})[str(conv_id)] = entry
        else:
            # The single only_agents slot makes global only/exclude mutually exclusive.
            cfg["only_agents"] = entry
        title_kind = "Excluded Pool" if mode == "exclude" else "Focus/Burn Pool"
        title = f"{title_kind} ({scope}) -> {mode}: {', '.join(agents)}"
        save_config(cfg, config_path)
        return format_status_markdown(cfg, title, now=cur, conv_id=conv_id)

    if sub == "ask" and rest and rest[0].lower() in ("on", "off", "auto", "allow", "deny", "block"):
        arg = rest[0].lower()
        tail = rest[1:]
        if arg == "on":
            return execute_gate_command(["ask"] + tail, config_path=config_path, now=cur, conv_id=conv_id)
        if arg in ("off", "auto", "allow"):
            return execute_gate_command(["auto"] + tail, config_path=config_path, now=cur, conv_id=conv_id)
        return execute_gate_command(["deny"] + tail, config_path=config_path, now=cur, conv_id=conv_id)

    if sub in ("ask", "auto", "allow", "deny", "block"):
        normalized = {"allow": "auto", "block": "deny"}.get(sub, sub)
        prev = cfg.get("cjk_policy", "ask")
        cfg["enabled"] = True
        cfg["cjk_policy"] = normalized
        cfg["override"] = None
        if rest:
            dur = parse_duration_seconds(rest[0])
            if dur is None:
                return f"### English Gate Error\nInvalid duration `{rest[0]}`. Use e.g. `15m`, `30m`, `1h`."
            revert_target = "ask" if normalized != "ask" else prev
            cfg["override"] = {
                "field": "cjk_policy",
                "revert_to": revert_target,
                "expires_at": cur + dur,
            }
        save_config(cfg, config_path)
        return format_status_markdown(cfg, f"English Gate -> `{normalized}`", now=cur, conv_id=conv_id)

    if sub == "cjk" and rest:
        return execute_gate_command(rest, config_path=config_path, now=cur, conv_id=conv_id)

    if sub in ("on", "enable"):
        cfg["enabled"] = True
        if isinstance(cfg.get("override"), dict) and cfg["override"].get("field") == "enabled":
            cfg["override"] = None
        save_config(cfg, config_path)
        return format_status_markdown(cfg, "English Gate -> ON", now=cur, conv_id=conv_id)

    if sub in ("off", "disable", "pause"):
        cfg["enabled"] = False
        cfg["override"] = None
        if rest:
            dur = parse_duration_seconds(rest[0])
            if dur is None:
                return f"### English Gate Error\nInvalid duration `{rest[0]}`. Use e.g. `15m`, `30m`, `1h`."
            cfg["override"] = {
                "field": "enabled",
                "revert_to": True,
                "expires_at": cur + dur,
            }
        save_config(cfg, config_path)
        return format_status_markdown(cfg, "English Gate -> OFF", now=cur, conv_id=conv_id)

    if sub in ("doc", "docs") and rest and rest[0].lower() in ("on", "off"):
        cfg["doc_enabled"] = rest[0].lower() == "on"
        save_config(cfg, config_path)
        return format_status_markdown(cfg, f"English Gate doc -> {rest[0].lower()}", now=cur, conv_id=conv_id)

    if sub in ("agent", "agents") and rest and rest[0].lower() in ("on", "off"):
        cfg["agent_enabled"] = rest[0].lower() == "on"
        save_config(cfg, config_path)
        return format_status_markdown(cfg, f"English Gate agent -> {rest[0].lower()}", now=cur, conv_id=conv_id)

    if sub == "add-dir" and rest:
        raw_dir = " ".join(rest).strip()
        target = resolve_path(raw_dir)
        existing = [resolve_path(d) for d in cfg.get("enforced_md_dirs", [])]
        if target not in existing:
            cfg.setdefault("enforced_md_dirs", []).append(raw_dir)
            save_config(cfg, config_path)
        return format_status_markdown(cfg, f"English Gate added dir `{raw_dir}`", now=cur, conv_id=conv_id)

    if sub in ("rm-dir", "remove-dir") and rest:
        raw_dir = " ".join(rest).strip()
        target = resolve_path(raw_dir)
        cfg["enforced_md_dirs"] = [
            d for d in cfg.get("enforced_md_dirs", []) if resolve_path(d) != target
        ]
        save_config(cfg, config_path)
        return format_status_markdown(cfg, f"English Gate removed dir `{raw_dir}`", now=cur, conv_id=conv_id)

    return (
        "### English Gate — Unknown Command\n"
        f"Unrecognized arguments: `{' '.join(tokens)}`.\n\n"
        + format_status_markdown(cfg, "Current Status", now=cur, conv_id=conv_id)
    )


def _is_bare_fleet_command(raw_input: Optional[str]) -> bool:
    if not raw_input or not isinstance(raw_input, str):
        return False
    line = raw_input.strip()
    m = USER_REQUEST_RE.match(line)
    if m:
        line = m.group(1).strip()
    first = (line.splitlines()[0].strip() if line.splitlines() else "").lower()
    return first in ("/fleet", "/agy-fleet:fleet")


def evaluate_slash_hook(
    payload: Dict[str, Any],
    *,
    config_path: str = CONFIG_PATH,
    now: Optional[float] = None,
    claim_dir: Optional[str] = None,
) -> Dict[str, Any]:
    _wake_native_if_active()
    if payload.get("hookEventName") and payload.get("hookEventName") != "PreInvocation":
        return {}
    inv_num = payload.get("invocationNum")
    if isinstance(inv_num, int) and inv_num > 1:
        return {}
    raw_last = payload.get("lastUserInput")
    tokens = parse_gate_input(raw_last)
    if tokens is None:
        return {}
    # Verify against transcript when available so a stale lastUserInput never fires on a normal message.
    turn = _latest_user_turn_from_transcript(payload.get("transcriptPath"))
    if turn is not None:
        step_idx, created_at, latest = turn
        live_tokens = parse_gate_input(latest)
        if live_tokens is None or live_tokens != tokens:
            return {}
        if not _claim_slash_turn(
            payload.get("conversationId"), step_idx, created_at, claim_dir=claim_dir, now=now
        ):
            return {}
        tokens = live_tokens
        raw_last = latest
    if not tokens and _is_bare_fleet_command(raw_last):
        tokens = ["panel"]
    md = execute_gate_command(tokens, config_path=config_path, now=now, conv_id=payload.get("conversationId"))
    return {
        "injectSteps": [
            {
                "systemMessage": {
                    "systemMessage": md,
                }
            }
        ],
        "terminationBehavior": "terminate",
    }


# ---------------------------------------------------------------------------
# Built-in self-tests
# ---------------------------------------------------------------------------

def run_self_tests() -> int:
    from unittest.mock import patch

    # Existing hook regressions must not inherit the user's live schedules or native sentinels.
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or tempfile.gettempdir()) as td, \
            patch.dict(os.environ, {"AGY_ROUTING_CONFIG": os.path.join(td, "routing.json"),
                                    "AGY_NATIVE_STATE_DIR": os.path.join(td, "native")}):
        return _run_self_tests()


def _run_self_tests() -> int:
    from unittest.mock import patch

    tests: List[Tuple[str, bool]] = []
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td, \
            patch.dict(globals(), {"PLUGIN_ROOT": os.path.realpath(td)}), \
            patch.dict(os.environ, {"HOME": td, "USERPROFILE": td, "PLUGIN_DATA": os.path.join(td, "plugin-data"),
                                    "PLUGIN_ROOT": td}, clear=True):
        marker_path = os.path.join(td, ".agy-fleet-install.json")
        for dirname in ("custom-config", "plugin-data"):
            os.makedirs(os.path.join(td, dirname))
            with open(os.path.join(td, dirname, "english-gate.json"), "w", encoding="utf-8") as stream:
                json.dump({}, stream)
        with open(marker_path, "w", encoding="utf-8") as stream:
            json.dump({"config_dir": "  ~/custom-config  "}, stream)
        tests.append(("install marker config_dir overrides PLUGIN_DATA for direct hooks",
                      _config_path("english-gate.json", "AGY_FLEET_CONFIG")
                      == os.path.realpath(os.path.join(td, "custom-config", "english-gate.json"))))
        with patch.dict(os.environ, {"AGY_FLEET_DATA": os.path.join(td, "explicit-data")}):
            tests.append(("AGY_FLEET_DATA overrides install marker config_dir",
                          _own_plugin_data() == os.path.join(td, "explicit-data")))
        for marker in ({}, {"config_dir": " "}, {"config_dir": 123}, [], "invalid JSON"):
            with open(marker_path, "w", encoding="utf-8") as stream:
                stream.write(marker if isinstance(marker, str) else json.dumps(marker))
            tests.append((f"unusable install marker falls back to PLUGIN_DATA: {marker!r}",
                          _own_plugin_data() == os.path.join(td, "plugin-data")))
        os.unlink(marker_path)
        with patch.dict(os.environ, {"PLUGIN_ROOT": os.path.join(td, "other-plugin")}):
            tests.append(("foreign PLUGIN_DATA remains guarded without an install marker",
                          _own_plugin_data() is None))

    default_cfg = {
        **_default_cfg_copy(),
        "enabled": True,
        "enforced_md_dirs": [os.path.join(HOME, "fleet-fixture-docs")],
        "enforced_exact_files": [
            os.path.join(HOME, "fleet-fixture-data", "tasks.json"),
            os.path.join(HOME, "fleet-fixture-rules", "AGENTS.md"),
        ],
    }

    # 1-4: Agent prose & boilerplate checks
    tests.append((
        "agent blocks Chinese prose",
        check_text("请帮我检查这个 bug", check_boilerplate=True) is not None,
    ))
    html_prompt = (
        "Review this bilingual modal for accessibility issues:\n"
        "```html\n<button>确认提交</button>\n```\n"
        "Check focus trapping and aria labels."
    )
    tests.append((
        "agent allows Chinese inside fenced code block",
        check_text(html_prompt, check_boilerplate=True) is None,
    ))
    tests.append((
        "agent allows Chinese inside inline backticks",
        check_text("Verify the `确认提交` button label alignment.", check_boilerplate=True) is None,
    ))
    tests.append((
        "agent blocks stilted boilerplate",
        check_text("Review this diff. Think, report, and reply strictly in English.", check_boilerplate=True) is not None,
    ))

    # 5-10: Doc path whitelist & exemptions
    tests.append(("configured markdown directory enforced", is_enforced_doc_path(os.path.join(HOME, "fleet-fixture-docs", "T99", "test.md"), cfg=default_cfg)))
    tests.append(("configured tasks.json enforced", is_enforced_doc_path(os.path.join(HOME, "fleet-fixture-data", "tasks.json"), cfg=default_cfg)))
    tests.append(("configured rules file enforced", is_enforced_doc_path(os.path.join(HOME, "fleet-fixture-rules", "AGENTS.md"), cfg=default_cfg)))
    tests.append(("localized README_zh.md exempt", not is_enforced_doc_path(os.path.join(HOME, "fleet-fixture-docs", "T99", "README_zh.md"), cfg=default_cfg)))
    tests.append(("web project HTML exempt", not is_enforced_doc_path("/tmp/webapp/src/index.html", cfg=default_cfg)))
    tests.append(("web project markdown exempt", not is_enforced_doc_path("/tmp/webapp/README.md", cfg=default_cfg)))

    # 11-16: Edit diff, apply_edits, subagent
    tests.append((
        "edit_file ignores untouched historical Chinese",
        evaluate_hook({
            "toolCall": {
                "name": "edit_file",
                "args": {
                    "Path": os.path.join(HOME, "fleet-fixture-docs", "T99", "old.md"),
                    "Target": "历史中文条目\nOld line",
                    "Replacement": "历史中文条目\nOld line\nNew English observation.",
                },
            }
        }, cfg=default_cfg)["decision"] == "allow",
    ))
    tests.append((
        "edit_file blocks newly added Chinese in configured docs",
        evaluate_hook({
            "toolCall": {
                "name": "edit_file",
                "args": {
                    "Path": os.path.join(HOME, "fleet-fixture-docs", "T99", "old.md"),
                    "Target": "Old line",
                    "Replacement": "Old line\n新增中文结论",
                },
            }
        }, cfg=default_cfg)["decision"] == "deny",
    ))
    tests.append((
        "apply_edits blocks Chinese in configured docs",
        evaluate_hook({
            "cwd": HOME,
            "toolCall": {
                "name": "mcp_agy-fast_fast_apply_edits",
                "args": {"cwd": HOME, "edits": [{"path": "fleet-fixture-docs/new.md", "create": "# 标题\n内容"}]},
            },
        }, cfg=default_cfg)["decision"] == "deny",
    ))
    tests.append((
        "apply_edits allows Chinese in web HTML",
        evaluate_hook({
            "cwd": "/tmp/webapp",
            "toolCall": {
                "name": "mcp_agy-fast_fast_apply_edits",
                "args": {"cwd": "/tmp/webapp", "edits": [{"path": "index.html", "create": "<h1>欢迎使用</h1>"}]},
            },
        }, cfg=default_cfg)["decision"] == "allow",
    ))
    tests.append((
        "invoke_subagent blocks Chinese prompt",
        evaluate_hook({
            "toolCall": {
                "name": "invoke_subagent",
                "args": {"TypeName": "research", "Role": "Test", "Prompt": "帮我查一下日志"},
            }
        }, cfg=default_cfg)["decision"] == "deny",
    ))
    tests.append((
        "invoke_subagent allows English + fenced Chinese",
        evaluate_hook({
            "toolCall": {
                "name": "invoke_subagent",
                "args": {"TypeName": "research", "Role": "Test", "Prompt": html_prompt},
            }
        }, cfg=default_cfg)["decision"] == "allow",
    ))

    # 17-20: run_command checks
    allow_cjk_call = {
        "toolCall": {
            "name": "run_command",
            "args": {"CommandLine": "/opt/agy-fleet/scripts/agent-delegate.sh muse --allow-cjk -- 'Quote: 你好'"},
        }
    }
    tests.append(("run_command --allow-cjk in ask mode -> force_ask", evaluate_hook(allow_cjk_call, cfg=default_cfg)["decision"] == "force_ask"))
    tests.append((
        "run_command wrapper mentioning --allow-cjk inside English prompt allowed",
        evaluate_hook({
            "toolCall": {
                "name": "run_command",
                "args": {"CommandLine": "/opt/agy-fleet/scripts/agent-delegate.sh muse -- 'Explain the --allow-cjk flag'"},
            }
        }, cfg=default_cfg)["decision"] == "allow",
    ))
    tests.append((
        "run_command raw muse exec Chinese triggers deny",
        evaluate_hook({
            "toolCall": {
                "name": "run_command",
                "args": {"CommandLine": "muse exec --model muse-spark-1.3 '请帮我改代码'"},
            }
        }, cfg=default_cfg)["decision"] == "deny",
    ))
    tests.append((
        "run_command normal echo Chinese allowed",
        evaluate_hook({
            "toolCall": {"name": "run_command", "args": {"CommandLine": "echo '测试输出'"}}
        }, cfg=default_cfg)["decision"] == "allow",
    ))

    # 21-26: Hot-reloaded config, /gate auto/ask/off, and temporary timer auto-revert
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or tempfile.gettempdir()) as td, patch.dict(os.environ, {"AGY_BUDGET_DIR": os.path.join(td, "isolated-budget")}):
        tmp_cfg = os.path.join(td, "english-gate.json")
        res_auto = evaluate_slash_hook(
            {"hookEventName": "PreInvocation", "invocationNum": 1, "lastUserInput": "<USER_REQUEST>\n/gate auto 30m\n</USER_REQUEST>"},
            config_path=tmp_cfg,
            now=1000.0,
        )
        tests.append(("/gate auto 30m returns terminate", res_auto.get("terminationBehavior") == "terminate"))
        cfg_1 = load_config(tmp_cfg, now=1500.0)
        tests.append(("/gate auto 30m sets cjk_policy=auto before expiry", cfg_1["cjk_policy"] == "auto"))
        tests.append(("allow-cjk in auto mode -> allow", evaluate_hook(allow_cjk_call, cfg=cfg_1)["decision"] == "allow"))
        cfg_2 = load_config(tmp_cfg, now=2900.0)
        tests.append(("/gate auto 30m auto-reverts to ask after expiry", cfg_2["cjk_policy"] == "ask" and cfg_2["override"] is None))
        execute_gate_command(["off", "10m"], config_path=tmp_cfg, now=3000.0)
        cfg_off = load_config(tmp_cfg, now=3100.0)
        tests.append(("/gate off pauses gate immediately", evaluate_hook({
            "toolCall": {"name": "invoke_subagent", "args": {"Prompt": "中文测试"}}
        }, cfg=cfg_off)["decision"] == "allow"))
        cfg_back = load_config(tmp_cfg, now=3700.0)
        tests.append(("/gate off 10m auto-reverts to on after expiry", cfg_back["enabled"] is True))
        tests.append((
            "normal message passes through slash hook untouched",
            evaluate_slash_hook(
                {"hookEventName": "PreInvocation", "invocationNum": 1, "lastUserInput": "Please fix the bug"},
                config_path=tmp_cfg,
            ) == {},
        ))
        execute_gate_command(["ask", "auto", "15m"], config_path=tmp_cfg, now=4000.0)
        cfg_aa = load_config(tmp_cfg, now=4100.0)
        tests.append(("/gate ask auto 15m sets cjk_policy=auto with revert to ask", cfg_aa["cjk_policy"] == "auto" and cfg_aa["override"]["revert_to"] == "ask"))
        execute_gate_command(["ask", "on"], config_path=tmp_cfg, now=4200.0)
        cfg_ao = load_config(tmp_cfg, now=4200.0)
        tests.append(("/gate ask on restores cjk_policy=ask", cfg_ao["cjk_policy"] == "ask" and cfg_ao["override"] is None))

        # Focus/burn pool tests (global + session-only + expiry + alias expansion)
        from unittest.mock import patch as _patch
        with _patch.dict(os.environ, {"AGY_BUDGET_DIR": os.path.join(td, "isolated-budget")}):
            execute_gate_command(["only", "opus,pi", "2d"], config_path=tmp_cfg, now=5000.0)
            cfg_only = load_config(tmp_cfg, now=5100.0)
            tests.append(("/gate only opus,pi 2d normalizes to [claude, pi]", cfg_only["only_agents"]["agents"] == ["claude", "pi"]))
            tests.append((
                "global focus pool blocks muse and allows claude",
                evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "/opt/agy-fleet/scripts/agent-delegate.sh muse -- 'Write tests'"}}}, cfg=cfg_only)["decision"] == "deny"
                and evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "/opt/agy-fleet/scripts/agent-delegate.sh claude -- 'Write tests'"}}}, cfg=cfg_only)["decision"] == "allow",
            ))
            execute_gate_command(["session-only", "muse", "1h"], config_path=tmp_cfg, now=5200.0, conv_id="conv-A")
            cfg_sess = load_config(tmp_cfg, now=5300.0)
            tests.append((
                "session-only overrides global for conv-A without affecting conv-B",
                evaluate_hook({"conversationId": "conv-A", "toolCall": {"name": "run_command", "args": {"CommandLine": "/opt/agy-fleet/scripts/agent-delegate.sh muse -- 'Test'"}}}, cfg=cfg_sess)["decision"] == "allow"
                and evaluate_hook({"conversationId": "conv-A", "toolCall": {"name": "run_command", "args": {"CommandLine": "/opt/agy-fleet/scripts/agent-delegate.sh claude -- 'Test'"}}}, cfg=cfg_sess)["decision"] == "deny"
                and evaluate_hook({"conversationId": "conv-B", "toolCall": {"name": "run_command", "args": {"CommandLine": "/opt/agy-fleet/scripts/agent-delegate.sh claude -- 'Test'"}}}, cfg=cfg_sess)["decision"] == "allow",
            ))
            cfg_exp = load_config(tmp_cfg, now=5000.0 + 3 * 86400.0)
            tests.append(("expired global and session focus pools auto-clear", cfg_exp["only_agents"] is None and cfg_exp["session_only"] == {}))

        # Malformed expiry values (bool/NaN/+inf/-inf/oversized int) never become active locks.
        tests.append((
            "sane_expiry accepts None/finite numbers and rejects bool/NaN/inf/overflow/non-numeric",
            sane_expiry(None) is None and sane_expiry(123) == 123.0 and sane_expiry(2.5) == 2.5
            and all(sane_expiry(bad) is None for bad in (True, False, float("nan"), float("inf"), float("-inf"), 10 ** 400, "soon")),
        ))
        tmp_bad = os.path.join(td, "english-gate-malformed.json")
        save_config({
            "only_agents": {"agents": ["kimi"], "expires_at": True},
            "session_only": {
                "conv-nan": {"agents": ["muse"], "expires_at": float("nan")},
                "conv-inf": {"agents": ["pi"], "expires_at": float("inf")},
                "conv-ninf": {"agents": ["claude"], "expires_at": float("-inf")},
                "conv-big": {"agents": ["agy"], "expires_at": 10 ** 400},
                "conv-live": {"agents": ["kimi"], "expires_at": 6000.0 + 3600},
                "conv-open": {"agents": ["muse"], "expires_at": None},
            },
        }, tmp_bad)
        cfg_bad_ro = load_config(tmp_bad, now=6000.0, persist=False)
        with open(tmp_bad, "r", encoding="utf-8") as f:
            still_malformed = json.load(f)
        tests.append((
            "load_config(persist=False) drops malformed/expired locks in memory only and never writes the file",
            cfg_bad_ro["only_agents"] is None and sorted(cfg_bad_ro["session_only"]) == ["conv-live", "conv-open"]
            and sorted(still_malformed["session_only"]) == ["conv-big", "conv-inf", "conv-live", "conv-nan", "conv-ninf", "conv-open"]
            and still_malformed["only_agents"] == {"agents": ["kimi"], "expires_at": True},
        ))
        cfg_bad = load_config(tmp_bad, now=6000.0)
        with open(tmp_bad, "r", encoding="utf-8") as f:
            cleaned = json.load(f)
        tests.append((
            "load_config drops malformed-expiry locks and persists the cleanup by default",
            cfg_bad["only_agents"] is None and sorted(cfg_bad["session_only"]) == ["conv-live", "conv-open"]
            and cleaned["session_only"] == cfg_bad["session_only"] and cleaned["only_agents"] is None,
        ))

        # Check-in cadence overwrite tests (/gate check 80s | off | default)
        execute_gate_command(["check", "80s"], config_path=tmp_cfg, now=6000.0)
        cfg_ci = load_config(tmp_cfg, now=6000.0)
        res_ci = evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "/opt/agy-fleet/scripts/agent-delegate.sh pi -- 'Check'"}}}, cfg=cfg_ci)
        tests.append(("/gate check 80s overwrites NotificationTimeoutSeconds=80", res_ci.get("overwrite") == {"NotificationTimeoutSeconds": 80}))
        execute_gate_command(["check", "off"], config_path=tmp_cfg, now=6010.0)
        cfg_cioff = load_config(tmp_cfg, now=6010.0)
        res_cioff = evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "/opt/agy-fleet/scripts/agent-delegate.sh pi -- 'Check'"}}}, cfg=cfg_cioff)
        tests.append(("/gate check off sets NotificationTimeoutSeconds=600", res_cioff.get("overwrite") == {"NotificationTimeoutSeconds": 600}))
        execute_gate_command(["check", "default"], config_path=tmp_cfg, now=6020.0)
        cfg_cidef = load_config(tmp_cfg, now=6020.0)
        res_cidef = evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "/opt/agy-fleet/scripts/agent-delegate.sh pi -- 'Check'"}}}, cfg=cfg_cidef)
        tests.append(("/gate check default removes overwrite", "overwrite" not in res_cidef))
        res_aw_ci = evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "aw pi:luna 'quick check' -- 'Read file'"}}}, cfg=cfg_ci)
        res_aw_blk = evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "aw muse:spark 'tests' -- 'Write tests'"}}}, cfg=cfg_only)
        tests.append(("short `aw` wrapper obeys /gate check overwrite and /gate only pool", res_aw_ci.get("overwrite") == {"NotificationTimeoutSeconds": 80} and res_aw_blk["decision"] == "deny"))
        for wrapper in ("aw", "yf", "/opt/bin/yf", "agent-delegate.sh"):
            def wrapper_hook(arguments, config):
                return evaluate_hook({"toolCall": {"name": "run_command", "args": {
                    "CommandLine": f"{wrapper} {arguments}"}}}, cfg=config)

            tests.append((f"{wrapper} obeys cadence and pool restrictions",
                          wrapper_hook("pi:luna -- 'Read file'", cfg_ci).get("overwrite") == {"NotificationTimeoutSeconds": 80}
                          and wrapper_hook("muse:spark -- 'Write tests'", cfg_only)["decision"] == "deny"))
            for policy, decision in (("ask", "force_ask"), ("auto", "allow"), ("deny", "deny")):
                result = wrapper_hook("muse --allow-cjk -- '你好'",
                                      dict(default_cfg, cjk_policy=policy, check_interval_sec=80))
                tests.append((f"{wrapper} --allow-cjk obeys {policy}",
                              result["decision"] == decision
                              and (decision == "deny" or result.get("overwrite") == {"NotificationTimeoutSeconds": 80})
                              and (decision != "deny" or "(or run /fleet gate off)" in result["reason"])))
            if os.path.basename(wrapper) in ("aw", "yf"):
                for arguments in ("gate off", "fleet status", "--version", "-V", "list --json"):
                    tests.append((f"{wrapper} {arguments} is management, not a worker",
                                  extract_command_targets(f"{wrapper} {arguments}") == []))

        # Kimi-via-pi pool isolation tests (/gate only k3,k3.1 vs /gate only gpt)
        execute_gate_command(["only", "k3,k3.1", "1d"], config_path=tmp_cfg, now=6100.0)
        cfg_kimi = load_config(tmp_cfg, now=6100.0)
        tests.append(("/gate only k3,k3.1 normalizes to [kimi]", cfg_kimi["only_agents"]["agents"] == ["kimi"]))
        tests.append((
            "kimi-via-pi aliases and -m kimi-coding/* obey /gate only kimi and stay isolated from pi/gpt",
            evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "aw kimi:k3.1 'audit' -- 'Read file'"}}}, cfg=cfg_kimi)["decision"] == "allow"
            and evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "aw pi:k3 'audit' -- 'Read file'"}}}, cfg=cfg_kimi)["decision"] == "allow"
            and evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "/opt/agy-fleet/scripts/agent-delegate.sh pi -m kimi-coding/k3.1-pro -- 'Read file'"}}}, cfg=cfg_kimi)["decision"] == "allow"
            and evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "aw pi:sol 'audit' -- 'Read file'"}}}, cfg=cfg_kimi)["decision"] == "deny"
            and evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": "aw pi:k3.1 'audit' -- 'Read file'"}}}, cfg=cfg_only)["decision"] == "deny",
        ))

        # Registry tests use an isolated fixture, independent of the user's catalog/override.
        tmp_registry = os.path.join(td, "agents.json")
        registry = {
            "routes": {name: {"adapter": name} for name in ("pi", "omp", "muse", "claude")},
            "agents": {
                "sol": {"route": "pi", "model": "openai-codex/gpt-6.1-sol", "pool": "gpt-pi"},
                "astra": {"route": "pi", "model": "openai-codex/gpt-6-astra", "pool": "gpt-pi"},
                "sol2": {"route": "pi", "model": "openai-codex/gpt-6.2-sol", "pool": "gpt-pi"},
                "omp-sol": {"route": "omp", "model": "openai-codex/gpt-6.1-sol", "pool": "gpt-omp"},
                "k3": {"route": "pi", "model": "kimi-coding/k3", "pool": "kimi"},
                "k3.1": {"route": "pi", "model": "kimi-coding/k3.1-pro", "pool": "kimi"},
                "spark": {"route": "muse", "model": "muse-spark-1.3", "pool": "muse"},
                "sonnet": {"route": "claude", "model": "sonnet", "pool": "claude"},
                "opus": {"route": "claude", "model": "opus", "pool": "claude"},
            },
            "aliases": {
                "gpt": "sol", "pi": "sol", "omp": "omp-sol", "pi:6.2": "sol2",
                "pi:k3": "k3", "kimi:k3.1": "k3.1", "audit-kimi": "k3",
            },
        }

        def write_test_registry() -> None:
            with open(tmp_registry, "w", encoding="utf-8") as f:
                json.dump(registry, f)

        def command_decision(command: str, cfg: Dict[str, Any], conv_id: Optional[str] = None) -> str:
            return evaluate_hook({
                "conversationId": conv_id,
                "toolCall": {"name": "run_command", "args": {"CommandLine": command}},
            }, cfg=cfg)["decision"]

        write_test_registry()
        with patch.dict(os.environ, {"AGY_AGENTS_REGISTRY": tmp_registry}):
            for aid, expected in (("k3", "kimi"), ("sol", "pi"), ("astra", "pi"), ("spark", "muse"),
                                  ("opus", "claude"), ("sonnet", "claude"), ("k3.1", "kimi"), ("omp-sol", "omp")):
                tests.append((f"bare aw {aid} resolves exactly to {expected}",
                              extract_command_backends(f"aw {aid} 'check' -- 'Review file'") == [expected]))
            tests.append(("registered sol/astra normalize to pi only", normalize_agent_list(["sol,astra"]) == (["pi"], [])))
            tests.append(("all built-in backend tokens remain accepted", normalize_agent_list(list(VALID_BACKENDS)) == (list(VALID_BACKENDS), [])))
            tests.append(("gpt pool stays pi+omp despite the registry's gpt alias", normalize_agent_list(["gpt"]) == (["pi", "omp"], [])))
            tests.append(("gpt-pi and gpt-omp pool names normalize cleanly", normalize_agent_list(["gpt-pi,gpt-omp"]) == (["pi", "omp"], [])))
            tests.append(("registry-only aliases normalize case-insensitively", normalize_agent_list(["AUDIT-KIMI,pi:6.2"]) == (["kimi", "pi"], [])))
            tests.append(("unknown names are still rejected", normalize_agent_list(["not-a-worker"]) == ([], ["not-a-worker"])))
            for spec, expected in (("pi:k3", "kimi"), ("kimi:k3.1", "kimi"), ("pi:astra", "pi"),
                                   ("omp:sol", "omp"), ("pi:6.2", "pi"), ("pi:audit-kimi", "kimi")):
                tests.append((f"route:alias aw {spec} resolves to {expected}",
                              extract_command_backends(f"aw {spec} 'check' -- 'Review file'") == [expected]))
            model_cases = (
                ("agent-delegate.sh pi -m kimi-coding/k3.1-pro -- 'Review'", "kimi"),
                ("agent-delegate.sh pi --model=KIMI-CODING/K3 -- 'Review'", "kimi"),
                ("aw pi:sol 'check' -m kimi-coding/k3 -- 'Review'", "kimi"),
                ("aw pi:k3 'check' -m openai-codex/gpt-6-astra -- 'Review'", "pi"),
                ("agent-delegate.sh omp -m openai-codex/gpt-6.1-sol -- 'Review'", "omp"),
                ("agent-delegate.sh omp -m openai-codex/gpt-6-astra -- 'Review'", "omp"),
                ("aw pi:kimi-coding/k3.1-pro 'check' -- 'Review'", "kimi"),
                ("pi -m kimi-coding/k3.1-pro -p 'Review'", "kimi"),
                ("pi -p 'Review' --model kimi-coding/k3", "kimi"),
                ("omp --model=openai-codex/gpt-6.1-sol -p 'Review'", "omp"),
            )
            for command, expected in model_cases:
                tests.append((f"registered model takes precedence: {command}", extract_command_backends(command) == [expected]))
            for command, expected in (("claude -p 'Review'", "claude"), ("muse exec 'Review'", "muse"),
                                      ("pi -p 'Review'", "pi"), ("omp -p 'Review'", "omp"),
                                      ("codex exec 'Review'", "codex"), ("grok -p 'Review'", "grok"),
                                      ("kimi -p 'Review'", "kimi"), ("agy --print='Review'", "agy"),
                                      ("agy --model gemini-4-carbon-high --print='Review'", "agy"),
                                      ("agy --model claude-opus-5-5-high --print='Review'", "agy-3p"),
                                      ("FOO=1 BAR='x y' agy --model claude-opus-5-5-high --print='Review'", "agy-3p"),
                                      ("DEBUG=1 claude -p 'Review'", "claude")):
                tests.append((f"raw CLI detection preserved: {expected} ({command})", extract_command_backends(command) == [expected]))
            tests.append(("agy and agy-3p normalize as distinct gate pools",
                          normalize_agent_list(["agy,agy-3p"]) == (["agy", "agy-3p"], [])
                          and normalize_agent_list(["agy3p,agy-opus"]) == (["agy-3p"], [])
                          and normalize_agent_list(["carbon,neon"]) == (["agy"], [])))
            tests.append(("separate raw commands keep their own model identity", extract_command_backends(
                "pi -m kimi-coding/k3 -p 'Review'; pi -m openai-codex/gpt-6.1-sol -p 'Review'"
            ) == ["kimi", "pi"]))
            tests.append(("deepseek is unknown before registry onboarding", normalize_agent_list(["deepseek"]) == ([], ["deepseek"])))

            # Add a new pi-hosted quota pool without changing gate code or restarting it.
            registry["agents"]["deepseek"] = {"route": "pi", "model": "deepseek/r2", "pool": "deepseek"}
            registry["agents"]["ds-preview"] = {"route": "pi", "model": "vendor/new-model", "pool": "deepseek"}
            registry["agents"]["quota-probe"] = {"route": "pi", "model": "vendor/probe", "pool": "Custom-Quota"}
            registry["aliases"].update({"ds-r2": "deepseek", "pi:deepseek": "deepseek"})
            write_test_registry()
            tests.append(("new registry pool, ids and aliases are discovered immediately", normalize_agent_list(
                ["deepseek,ds-preview,ds-r2,pi:deepseek"]
            ) == (["deepseek"], [])))
            tests.append(("custom pool names need not equal an agent id", normalize_agent_list(["CUSTOM-QUOTA"]) == (["custom-quota"], [])))
            tests.append(("custom pools map to lowercase canonical gate tokens", pool_to_gate_backend(" Custom-Quota ") == "custom-quota"))
            slash = evaluate_slash_hook({"hookEventName": "PreInvocation", "lastUserInput": "/gate only deepseek"}, config_path=tmp_cfg)
            cfg_ds = load_config(tmp_cfg)
            tests.append(("/gate only deepseek succeeds after zero-code onboarding",
                          slash.get("terminationBehavior") == "terminate" and cfg_ds["only_agents"]["agents"] == ["deepseek"]))
            execute_gate_command(["only", "pi"], config_path=tmp_cfg)
            cfg_pi = load_config(tmp_cfg)
            deepseek_commands = (
                "aw deepseek 'check' -- 'Review'",
                "aw ds-r2 'check' -- 'Review'",
                "aw pi:ds-r2 'check' -- 'Review'",
                "aw pi:deepseek 'check' -- 'Review'",
                "agent-delegate.sh pi -m deepseek/r2 -- 'Review'",
                "agent-delegate.sh pi --model=deepseek/r2 -- 'Review'",
                "agent-delegate.sh pi -m vendor/new-model -- 'Review'",
                "aw pi:vendor/new-model 'check' -- 'Review'",
                "aw pi:sol 'check' -m deepseek/r2 -- 'Review'",
                "pi -m deepseek/r2 -p 'Review'",
                "env TEST=1 /usr/local/bin/pi --model=vendor/new-model -p 'Review'",
            )
            for command in deepseek_commands:
                tests.append((f"deepseek command allowed only in its own pool: {command}",
                              extract_command_backends(command) == ["deepseek"]
                              and command_decision(command, cfg_ds) == "allow"
                              and command_decision(command, cfg_pi) == "deny"))
            tests.append(("deepseek focus blocks GPT even though both use pi",
                          command_decision("aw sol 'check' -- 'Review'", cfg_ds) == "deny"))
            tests.append(("unknown pi model never silently inherits GPT pool", command_decision(
                "agent-delegate.sh pi -m vendor/unregistered -- 'Review'", cfg_pi
            ) == "deny"))
            tests.append(("unregistered OpenAI model retains known GPT pool", extract_command_backends(
                "aw pi:k3 'check' -m openai-codex/new-gpt -- 'Review'"
            ) == ["pi"]))
            tests.append(("prompt text cannot override a wrapper's model", extract_command_backends(
                "aw sol 'check' -- 'Explain -m deepseek/r2'"
            ) == ["pi"]))
            cfg_paused = dict(cfg_pi, enabled=False)
            tests.append(("dynamic focus restrictions still apply with English checks paused",
                          command_decision(deepseek_commands[0], cfg_paused) == "deny"))
            session_slash = evaluate_slash_hook({
                "hookEventName": "PreInvocation", "lastUserInput": "/gate session-only ds-r2",
                "conversationId": "conv-ds",
            }, config_path=tmp_cfg)
            cfg_ds_session = load_config(tmp_cfg)
            tests.append(("/gate session-only accepts registry aliases and preserves global pi focus",
                          session_slash.get("terminationBehavior") == "terminate"
                          and cfg_ds_session["session_only"]["conv-ds"]["agents"] == ["deepseek"]
                          and cfg_ds_session["only_agents"]["agents"] == ["pi"]))
            tests.append(("dynamic session-only allows deepseek and blocks GPT only in its session",
                          all(command_decision(command, cfg_ds_session, "conv-ds") == "allow"
                              and command_decision(command, cfg_ds_session, "conv-other") == "deny"
                              for command in deepseek_commands)
                          and command_decision("aw sol 'check' -- 'Review'", cfg_ds_session, "conv-ds") == "deny"))
            error = execute_gate_command(["only", "not-a-worker"], config_path=tmp_cfg)
            tests.append(("unknown-helper diagnostic lists dynamically discovered pools", "`deepseek`" in error and "`custom-quota`" in error))

        # Missing files, bad JSON, wrong shapes and malformed entries must not crash hooks.
        fallback_cases = (
            ("missing registry", None),
            ("invalid JSON", "{not-json"),
            ("invalid registry root", "[]"),
            ("invalid agents shape", '{"agents": []}'),
            ("invalid aliases shape", '{"agents": {}, "aliases": []}'),
            ("invalid agent fields", '{"agents": {"bad": {"route": [], "pool": 1}}}'),
        )
        for label, content in fallback_cases:
            fallback_path = os.path.join(td, label.replace(" ", "-") + ".json")
            if content is not None:
                with open(fallback_path, "w", encoding="utf-8") as f:
                    f.write(content)
            with patch.dict(os.environ, {"AGY_AGENTS_REGISTRY": fallback_path}):
                tests.append((f"{label} falls back to built-in backends/aliases",
                              load_agent_registry() == {}
                              and normalize_agent_list(["sol,astra,opus,k3,k3.1"]) == (["pi", "omp", "claude", "kimi"], [])
                              and normalize_agent_list(["deepseek"]) == ([], ["deepseek"])))
                execute_gate_command(["only", "opus,pi"], config_path=tmp_cfg)
                cfg_fallback = load_config(tmp_cfg)
                tests.append((f"{label} preserves slash command and hook enforcement",
                              cfg_fallback["only_agents"]["agents"] == ["claude", "pi"]
                              and command_decision("aw opus 'check' -- 'Review'", cfg_fallback) == "allow"
                              and command_decision("aw k3 'check' -- 'Review'", cfg_fallback) == "deny"
                              and extract_command_backends("pi -m kimi-coding/k3 -p 'Review'") == ["kimi"]))

    # Native /fleet dispatch, nested gate controls, and legacy compatibility.
    # Mock subprocess output: self-tests must never query real accounts or quotas.
    import subprocess
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or tempfile.gettempdir()) as td, patch.dict(os.environ, {"AGY_BUDGET_DIR": os.path.join(td, "isolated-budget")}):
        tmp_cfg = os.path.join(td, "english-gate.json")

        def slash(command: str) -> Dict[str, Any]:
            return evaluate_slash_hook({
                "hookEventName": "PreInvocation", "lastUserInput": command,
                "conversationId": "fleet-test",
            }, config_path=tmp_cfg, now=1000.0)

        fresh_cfg = load_config(tmp_cfg)
        tests.append(("fresh install leaves English gate off with no enforced personal paths",
                      fresh_cfg["enabled"] is False and fresh_cfg["agent_enabled"] is True
                      and fresh_cfg["enforced_md_dirs"] == [] and fresh_cfg["enforced_exact_files"] == []
                      and evaluate_hook({"toolCall": {"name": "invoke_subagent", "args": {"Prompt": "中文测试"}}},
                                        cfg=fresh_cfg)["decision"] == "allow"))
        save_config({"enabled": True}, tmp_cfg)
        tests.append(("existing enabled config still checks agent prompts",
                      load_config(tmp_cfg)["enabled"] is True
                      and evaluate_hook({"toolCall": {"name": "invoke_subagent", "args": {"Prompt": "中文测试"}}},
                                        cfg=load_config(tmp_cfg))["decision"] == "deny"))
        for command, script, body in (
            ("/fleet budget", "agent-budget.py", "### Agent Budget\nFixture quota card"),
            ("/fleet agents", "agent-registry.py", "ID POOL\nk3 kimi"),
        ):
            with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, body, "")) as runner:
                result = slash(command)
                rendered = result.get("injectSteps", [{}])[0].get("systemMessage", {}).get("systemMessage", "")
                tests.append((command + " uses verified zero-token response and sibling script",
                              result == {"injectSteps": [{"systemMessage": {"systemMessage": rendered}}],
                                         "terminationBehavior": "terminate"}
                              and body in rendered
                              and runner.call_args[0][0][1] == os.path.join(SCRIPT_DIR, script)))
        for error in (OSError("workers unavailable"), subprocess.TimeoutExpired("workers", 8)):
            with patch("subprocess.run", side_effect=error) as runner:
                result = slash("/fleet workers")
                rendered = result["injectSteps"][0]["systemMessage"]["systemMessage"]
                tests.append((f"/fleet workers reports {type(error).__name__} without failing open",
                              result.get("terminationBehavior") == "terminate"
                              and "Failed to list workers" in rendered
                              and runner.call_args.kwargs["timeout"] == 8))
        with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, "### Workers\nFixture worker", "")):
            tests.append(("/fleet workers returns worker output",
                          "Fixture worker" in slash("/fleet workers")["injectSteps"][0]["systemMessage"]["systemMessage"]))
        with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 1, "", "worker failure")):
            tests.append(("/fleet workers reports nonzero subprocess output",
                          "worker failure" in slash("/fleet workers")["injectSteps"][0]["systemMessage"]["systemMessage"]))
        with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 1, "", "stop failed")):
            tests.append(("/fleet stop identifies a failed stop, not a missing script",
                          "Failed to stop panel: `stop failed`" in slash("/fleet stop")["injectSteps"][0]["systemMessage"]["systemMessage"]))
        with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, "Fixture discovery", "")) as runner:
            slash("/fleet discover")
            tests.append(("/fleet discover completes within the slash hook deadline",
                          runner.call_args.kwargs["timeout"] <= 18))
        for command in ("/fleet session-only pi", "/fleet only nonexistent-fixture-pool"):
            result = evaluate_slash_hook({"lastUserInput": command}, config_path=tmp_cfg, now=1000.0)
            tests.append((command + " reports a pool error, not an English gate error",
                          "### Pool Restriction Error" in result["injectSteps"][0]["systemMessage"]["systemMessage"]))
        panel_info = {"ok": True, "port": 18927, "url": "http://127.0.0.1:18927", "lan": True,
                      "lan_urls": ["http://192.168.5.10:18927/"], "already_running": True}
        pair_info = {"ok": True, "code": "000042", "expires_at": 1600.0, "devices": 0,
                     "urls": ["http://192.168.5.10:18927/", "http://10.66.0.2:18927/"]}
        for command, expected_options in (
            ("/fleet lan", []),
            ("/fleet lan --networks 10.66.0.0/24", ["--networks", "10.66.0.0/24"]),
            ("/fleet phone --networks=none --port 18927", ["--networks", "none", "--port", "18927"]),
        ):
            responses = [subprocess.CompletedProcess([], 0, json.dumps(info), "") for info in (panel_info, pair_info)]
            with patch("subprocess.run", side_effect=responses) as runner:
                result = slash(command)
                rendered = result["injectSteps"][0]["systemMessage"]["systemMessage"]
                commands = [call.args[0] for call in runner.call_args_list]
                tests.append((command + " ensures LAN mode then pairs using the actual daemon port",
                              result.get("terminationBehavior") == "terminate"
                              and commands[0][1:] == [os.path.join(SCRIPT_DIR, "fleet-panel.py"), "ensure", "--lan", *expected_options, "--json"]
                              and commands[1][2:] == ["pair", "--port", "18927", "--json"]
                              and "**000042**" in rendered and "valid 10 minutes, one use" in rendered
                              and "30 days" in rendered and "agent edits and pairing stay on the host" in rendered
                              and "[`http://10.66.0.2:18927/`](http://10.66.0.2:18927/)" in rendered))
        with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, '{"ok":true,"revoked":2}', "")) as runner:
            result = slash("/fleet lan --revoke")
            rendered = result["injectSteps"][0]["systemMessage"]["systemMessage"]
            tests.append(("/fleet lan --revoke signs out phones without ensuring or issuing a new code",
                          runner.call_count == 1 and runner.call_args.args[0][2:] == ["revoke", "--json"]
                          and "Signed out all paired phones (2 devices)" in rendered))
        for command in ("/fleet lan --revoke --networks 10.66.0.0/24",
                        "/fleet lan --networks=none --revoke"):
            with patch("subprocess.run") as runner:
                result = slash(command)
                rendered = result["injectSteps"][0]["systemMessage"]["systemMessage"]
                tests.append((command + " refuses incompatible options without running any subprocess",
                              "Cannot combine `--revoke` with `--networks`" in rendered and runner.call_count == 0))
        with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 1, '{"ok":false,"error":"Invalid network"}', "")) as runner:
            result = slash("/fleet lan --networks invalid")
            tests.append(("/fleet lan reports ensure failure without requesting a code",
                          runner.call_count == 1 and "Invalid network" in result["injectSteps"][0]["systemMessage"]["systemMessage"]))
        with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, json.dumps(panel_info), "")):
            result = slash("/fleet panel --no-open")
            tests.append(("/fleet panel includes clickable phone addresses when LAN mode is already running",
                          "- **Phone**: [`http://192.168.5.10:18927/`](http://192.168.5.10:18927/)"
                          in result["injectSteps"][0]["systemMessage"]["systemMessage"]))
        with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, "Budget refreshed", "")) as runner:
            slash("/fleet budget refresh")
            tests.append(("/fleet budget refresh forwards --refresh", "--refresh" in runner.call_args[0][0]))
        result = slash("/fleet gate off")
        tests.append(("/fleet gate off pauses the same gate config",
                      result.get("terminationBehavior") == "terminate" and load_config(tmp_cfg, now=1000.0)["enabled"] is False))
        result = slash("/fleet only k3 1d")
        focus = load_config(tmp_cfg, now=1000.0)["only_agents"]
        tests.append(("/fleet only k3 1d normalizes kimi and preserves a one-day timer",
                      result.get("terminationBehavior") == "terminate"
                      and focus == {"agents": ["kimi"], "expires_at": 87400.0, "mode": "only"}))
        result = slash("/gate status")
        tests.append(("/gate status remains a zero-token compatibility command",
                      result.get("terminationBehavior") == "terminate"
                      and "English Gate Status" in result["injectSteps"][0]["systemMessage"]["systemMessage"]))
        for control, field, expected in (
            ("on", "enabled", True), ("ask", "cjk_policy", "ask"),
            ("auto", "cjk_policy", "auto"), ("deny", "cjk_policy", "deny"),
            ("doc off", "doc_enabled", False), ("agent off", "agent_enabled", False),
            ("agents on", "agent_enabled", True),
        ):
            slash("/fleet gate " + control)
            tests.append(("/fleet gate " + control + " updates gate control",
                          load_config(tmp_cfg, now=1000.0)[field] == expected))
        slash("/fleet gate add-dir /tmp/fleet-extra-docs")
        added = "/tmp/fleet-extra-docs" in load_config(tmp_cfg, now=1000.0)["enforced_md_dirs"]
        slash("/fleet gate rm-dir /tmp/fleet-extra-docs")
        tests.append(("/fleet gate add-dir and rm-dir share the doc path controls",
                      added and "/tmp/fleet-extra-docs" not in load_config(tmp_cfg, now=1000.0)["enforced_md_dirs"]))
        tests.append(("fleet-gate.py, agent-delegate.sh, aw and yf match the wrapper detector",
                      all(WRAPPER_SCRIPT_RE.search(command) for command in (
                          "python3 /opt/agy-fleet/scripts/fleet-gate.py --mode agent",
                          "/opt/agy-fleet/scripts/agent-delegate.sh sol -- 'Review'",
                          "aw sol -- 'Review'", "yf sol -- 'Review'", "/opt/bin/yf sol -- 'Review'"))))
        tests.append(("fleet parsing is case-insensitive and does not consume ordinary messages",
                      parse_gate_input("<USER_REQUEST>\n/FLEET gate ask\n</USER_REQUEST>") == ["gate", "ask"]
                      and parse_gate_input("/fleeting status") is None
                      and parse_gate_input("/fleet status\nPlease also edit a file") is None))
        tests.append(("/fleet is ignored outside PreInvocation",
                      evaluate_slash_hook({"hookEventName": "PreToolUse", "lastUserInput": "/fleet off"}, config_path=tmp_cfg) == {}))
        tests.append(("/agy-fleet:fleet namespace prefix parses identically to /fleet",
                      parse_gate_input("/agy-fleet:fleet budget") == ["budget"]
                      and parse_gate_input("<USER_REQUEST>\n/agy-fleet:fleet agents\n</USER_REQUEST>") == ["agents"]))
        tr_file = os.path.join(td, "transcript.jsonl")
        claim_d = os.path.join(td, "claims")
        with open(tr_file, "w", encoding="utf-8") as tf:
            tf.write(json.dumps({
                "step_index": 7, "created_at": "2026-12-09T06:00:00Z",
                "type": "USER_INPUT", "source": "USER_EXPLICIT",
                "content": "<USER_REQUEST>\n/agy-fleet:fleet status\n</USER_REQUEST>",
            }) + "\n")
        p_turn = {
            "hookEventName": "PreInvocation", "invocationNum": 0,
            "conversationId": "conv-claim-1", "lastUserInput": "/agy-fleet:fleet status",
            "transcriptPath": tr_file,
        }
        first_hit = evaluate_slash_hook(p_turn, config_path=tmp_cfg, now=1000.0, claim_dir=claim_d)
        replay_hit = evaluate_slash_hook(p_turn, config_path=tmp_cfg, now=1001.0, claim_dir=claim_d)
        mid_turn = evaluate_slash_hook(dict(p_turn, invocationNum=2, transcriptPath=None), config_path=tmp_cfg, now=1001.0)
        tests.append(("slash turn-claim prevents duplicate replay and invocationNum>1 ignores mid-turn followups",
                      first_hit.get("terminationBehavior") == "terminate" and replay_hit == {} and mid_turn == {}))

    # Focus-pool cooldown relaxation (universal quota fallback, read-only helper)
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or tempfile.gettempdir()) as _td:
        _bdir = os.path.join(_td, "budget")
        os.makedirs(_bdir)
        _now = 1800000000.0
        with open(os.path.join(_bdir, "overrides.json"), "w", encoding="utf-8") as _f:
            json.dump({"claude": {"cooldown_until": _now + 7200}}, _f)
        _cfg_claude = _default_cfg_copy()
        _cfg_claude["only_agents"] = {"agents": ["claude"], "expires_at": None}
        _cfg_claude["session_only"] = {}
        tests.append((
            "only [claude] with claude in cooldown allows muse/pi fallback",
            check_backend_allowed("muse", _cfg_claude, now=_now, budget_dir=_bdir) is None
            and check_backend_allowed("pi", _cfg_claude, now=_now, budget_dir=_bdir) is None
            and _pool_in_cooldown("claude", _now, budget_dir=_bdir) is True
            and focus_pool_all_cooled_down(["claude"], _now, budget_dir=_bdir) is True,
        ))
        _cfg_both = _default_cfg_copy()
        _cfg_both["only_agents"] = {"agents": ["claude", "muse"], "expires_at": None}
        _cfg_both["session_only"] = {}
        _deny_kimi = check_backend_allowed("kimi", _cfg_both, now=_now, budget_dir=_bdir)
        tests.append((
            "only [claude, muse] with claude cooled and muse healthy still denies kimi, allows muse",
            _deny_kimi is not None and "muse" in _deny_kimi
            and check_backend_allowed("muse", _cfg_both, now=_now, budget_dir=_bdir) is None
            and focus_pool_all_cooled_down(["claude", "muse"], _now, budget_dir=_bdir) is False,
        ))
        _empty_bdir = os.path.join(_td, "empty-budget")
        os.makedirs(_empty_bdir)
        tests.append((
            "only [claude] with no cooldown still denies muse",
            check_backend_allowed("muse", _cfg_claude, now=_now, budget_dir=_empty_bdir) is not None
            and _pool_in_cooldown("claude", _now, budget_dir=_empty_bdir) is False,
        ))
        # Stale snapshot 0% must NOT relax; active override DOES when all cooled
        _stale_bdir = os.path.join(_td, "stale-budget")
        os.makedirs(_stale_bdir)
        with open(os.path.join(_stale_bdir, "snapshot.json"), "w", encoding="utf-8") as _f:
            json.dump({"collected_at": _now - 10000, "pools": {"claude": {"pool": "claude", "window_5h_rem_pct": 0.0, "fetched_at": _now - 10000}}}, _f)
        with open(os.path.join(_stale_bdir, "overrides.json"), "w", encoding="utf-8") as _f:
            json.dump({}, _f)
        tests.append((
            "stale snapshot with 0% does NOT relax focus pool",
            _pool_in_cooldown("claude", _now, budget_dir=_stale_bdir) is False
            and focus_pool_all_cooled_down(["claude"], _now, budget_dir=_stale_bdir) is False
            and check_backend_allowed("muse", _cfg_claude, now=_now, budget_dir=_stale_bdir) is not None,
        ))
        with open(os.path.join(_stale_bdir, "overrides.json"), "w", encoding="utf-8") as _f:
            json.dump({"claude": {"cooldown_until": _now + 7200}}, _f)
        tests.append((
            "active overrides.json cooldown DOES relax when all focused pools cooled",
            _pool_in_cooldown("claude", _now, budget_dir=_stale_bdir) is True
            and focus_pool_all_cooled_down(["claude"], _now, budget_dir=_stale_bdir) is True
            and check_backend_allowed("muse", _cfg_claude, now=_now, budget_dir=_stale_bdir) is None,
        ))
        # Shared GPT account alias propagates
        _alias_bdir = os.path.join(_td, "alias-budget")
        os.makedirs(_alias_bdir)
        with open(os.path.join(_alias_bdir, "snapshot.json"), "w", encoding="utf-8") as _f:
            json.dump({"collected_at": _now - 10, "pools": {
                "gpt-pi": {"pool": "gpt-pi", "shared_account_with": "gpt-omp", "window_5h_rem_pct": 90.0, "fetched_at": _now - 5},
                "gpt-omp": {"pool": "gpt-omp", "shared_account_with": "gpt-pi", "window_5h_rem_pct": 1.0, "fetched_at": _now - 5},
            }}, _f)
        with open(os.path.join(_alias_bdir, "overrides.json"), "w", encoding="utf-8") as _f:
            json.dump({}, _f)
        tests.append((
            "shared GPT account alias (gpt-pi/gpt-omp) cooldown propagates consistently",
            _pool_in_cooldown("pi", _now, budget_dir=_alias_bdir) is True
            and _pool_in_cooldown("omp", _now, budget_dir=_alias_bdir) is True
            and focus_pool_all_cooled_down(["pi", "omp"], _now, budget_dir=_alias_bdir) is True,
        ))
        # Independent GPT accounts must NOT propagate (P0.2 negative regression)
        _indep_bdir = os.path.join(_td, "indep-budget")
        os.makedirs(_indep_bdir)
        with open(os.path.join(_indep_bdir, "snapshot.json"), "w", encoding="utf-8") as _f:
            json.dump({"collected_at": _now - 10, "pools": {
                "claude": {"pool": "claude", "window_5h_rem_pct": 0.0, "fetched_at": _now - 5},
                "gpt-pi": {"pool": "gpt-pi", "window_5h_rem_pct": 1.0, "email_hint": "a@example.com", "plan_type": "plus", "weekly_resets_at": _now + 3600, "fetched_at": _now - 5},
                "gpt-omp": {"pool": "gpt-omp", "window_5h_rem_pct": 90.0, "email_hint": "b@example.com", "plan_type": "plus", "weekly_resets_at": _now + 7200, "fetched_at": _now - 5},
            }}, _f)
        with open(os.path.join(_indep_bdir, "overrides.json"), "w", encoding="utf-8") as _f:
            json.dump({}, _f)
        _cfg_indep = _default_cfg_copy()
        _cfg_indep["only_agents"] = {"agents": ["claude", "omp"], "expires_at": None}
        _cfg_indep["session_only"] = {}
        _helper_indep = _budget_helper()
        tests.append((
            "independent GPT accounts: [claude, omp] with claude+gpt-pi cooled, gpt-omp healthy does not relax, kimi denied",
            _pool_in_cooldown("pi", _now, budget_dir=_indep_bdir) is True
            and _pool_in_cooldown("omp", _now, budget_dir=_indep_bdir) is False
            and focus_pool_all_cooled_down(["claude", "omp"], _now, budget_dir=_indep_bdir) is False
            and (_helper_indep.all_focus_pools_cooled(["claude", "omp"], now=_now, budget_dir=_indep_bdir) is False if _helper_indep is not None and callable(getattr(_helper_indep, "all_focus_pools_cooled", None)) else False)
            and check_backend_allowed("kimi", _cfg_indep, now=_now, budget_dir=_indep_bdir) is not None,
        ))

    # Scheme A only/exclude rules: legacy entries, scope precedence, GPT transport and CLI output.
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or tempfile.gettempdir()) as _rule_td, \
            patch.dict(os.environ, {"AGY_BUDGET_DIR": os.path.join(_rule_td, "empty-budget")}):
        _rule_cfg_path = os.path.join(_rule_td, "english-gate.json")
        _legacy_cfg = _default_cfg_copy()
        _legacy_cfg["only_agents"] = {"agents": ["claude"], "expires_at": None}
        tests.append((
            "legacy entries without mode remain only allowlists and return the 3-tuple",
            gate_entry_mode(_legacy_cfg["only_agents"]) == "only"
            and active_gate_rule(_legacy_cfg) == {"scope": "global", "mode": "only", "agents": ["claude"], "expires_at": None}
            and active_focus_pool(_legacy_cfg) == ("global", ["claude"], None),
        ))
        execute_gate_command(["exclude", "pi,grok", "1h"], config_path=_rule_cfg_path, now=7000.0)
        _exclude_cfg = load_config(_rule_cfg_path, now=7100.0)
        _exclude_err = check_backend_allowed("pi", _exclude_cfg, now=7100.0)
        tests.append((
            "global exclude normalizes agents, suppresses legacy tuple and blocks only listed backends",
            _exclude_cfg["only_agents"] == {"agents": ["pi", "grok"], "expires_at": 10600.0, "mode": "exclude"}
            and active_focus_pool(_exclude_cfg) is None
            and check_backend_allowed("claude", _exclude_cfg, now=7100.0) is None
            and check_backend_allowed("gpt", _exclude_cfg, now=7100.0) is None
            and _exclude_err is not None and "Excluded pool restriction" in _exclude_err
            and "global" in _exclude_err and "pi, grok" in _exclude_err
            and "/fleet exclude off" in _exclude_err and "/fleet only off" in _exclude_err,
        ))
        _exclude_status = execute_gate_command(["status"], config_path=_rule_cfg_path, now=7100.0)
        tests.append((
            "exclude status and help expose mode, expiry and clearing commands",
            "Excluded pool (global)" in _exclude_status and "EXCLUDE `pi`, `grok`" in _exclude_status
            and "expires in **" in _exclude_status and "/fleet session-exclude" in _exclude_status,
        ))
        with patch.dict(os.environ, {"AGENT_DELEGATE_GPT_PRIMARY": "pi"}):
            _gpt_pi_excluded = _default_cfg_copy()
            _gpt_pi_excluded["only_agents"] = {"agents": ["pi"], "expires_at": None, "mode": "exclude"}
            _gpt_omp_excluded = _default_cfg_copy()
            _gpt_omp_excluded["only_agents"] = {"agents": ["omp"], "expires_at": None, "mode": "exclude"}
            _gpt_both_excluded = _default_cfg_copy()
            _gpt_both_excluded["only_agents"] = {"agents": ["pi", "omp"], "expires_at": None, "mode": "exclude"}
            tests.append((
                "exclude GPT resolution selects the non-excluded transport without inverting both exclusions",
                resolve_gpt_backend(_gpt_pi_excluded) == "omp"
                and resolve_gpt_backend(_gpt_omp_excluded) == "pi"
                and resolve_gpt_backend(_gpt_both_excluded) == "pi",
            ))
        execute_gate_command(["only", "claude"], config_path=_rule_cfg_path, now=7200.0)
        execute_gate_command(["session-deny-pool", "claude"], config_path=_rule_cfg_path, now=7200.0, conv_id="conv-exclude")
        _session_exclude_cfg = load_config(_rule_cfg_path, now=7200.0)
        tests.append((
            "session exclude overrides global only independently for other conversations",
            active_gate_rule(_session_exclude_cfg, conv_id="conv-exclude")["scope"] == "session"
            and active_gate_rule(_session_exclude_cfg, conv_id="conv-exclude")["mode"] == "exclude"
            and check_backend_allowed("claude", _session_exclude_cfg, conv_id="conv-exclude", now=7200.0) is not None
            and check_backend_allowed("pi", _session_exclude_cfg, conv_id="conv-exclude", now=7200.0) is None
            and check_backend_allowed("pi", _session_exclude_cfg, conv_id="conv-other", now=7200.0) is not None,
        ))
        execute_gate_command(["deny-pool", "grok"], config_path=_rule_cfg_path, now=7300.0)
        execute_gate_command(["only", "kimi"], config_path=_rule_cfg_path, now=7300.0)
        _replaced_only = load_config(_rule_cfg_path, now=7300.0)
        execute_gate_command(["exclude", "muse"], config_path=_rule_cfg_path, now=7400.0)
        execute_gate_command(["only", "off"], config_path=_rule_cfg_path, now=7400.0)
        execute_gate_command(["session-only", "clear"], config_path=_rule_cfg_path, now=7400.0, conv_id="conv-exclude")
        _cleared_rules = load_config(_rule_cfg_path, now=7400.0)
        tests.append((
            "only/exclude replace each scope and either clear command removes the previous mode",
            _replaced_only["only_agents"]["mode"] == "only" and _replaced_only["only_agents"]["agents"] == ["kimi"]
            and _cleared_rules["only_agents"] is None and _cleared_rules["session_only"] == {},
        ))
        _fallback_cfg = _default_cfg_copy()
        _fallback_cfg["only_agents"] = {"agents": ["muse"], "expires_at": None, "mode": "exclude"}
        _module = sys.modules[__name__]
        with patch.object(_module, "load_agent_registry", return_value={}), \
                patch.object(_module, "_pool_in_cooldown", return_value=False), \
                patch.object(_module, "focus_pool_all_cooled_down", return_value=True) as _all_remaining_cooled:
            _fallback_allowed = check_backend_allowed("muse", _fallback_cfg, now=7500.0)
        tests.append((
            "exclude cooldown deadlock fallback checks every distinct non-excluded registered backend",
            _fallback_allowed is None and _all_remaining_cooled.called
            and set(_all_remaining_cooled.call_args.args[0]) == set(VALID_BACKENDS) - {"muse"},
        ))
        with patch.object(_module, "load_agent_registry", return_value={}), \
                patch.object(_module, "_pool_in_cooldown", return_value=False), \
                patch.object(_module, "focus_pool_all_cooled_down", return_value=False):
            _fallback_denied = check_backend_allowed("muse", _fallback_cfg, now=7500.0)
        tests.append(("exclude stays enforced while any non-excluded backend remains healthy", _fallback_denied is not None))

        # Audit regressions: registered-backend universe, canonical backend, compound commands, conv_id.
        _reduced_registry = {"agents": {
            "sol": {"pool": "gpt-pi", "route": "pi", "model": "m1"},
            "k3": {"pool": "kimi", "route": "pi", "model": "m2"},
        }}
        tests.append(("registered_gate_backends maps reduced registry pools to gate tokens only",
                      registered_gate_backends(_reduced_registry) == ["pi", "kimi"]))
        tests.append(("registered_gate_backends falls back to built-ins only for missing/empty registry",
                      registered_gate_backends({}) == list(VALID_BACKENDS)
                      and registered_gate_backends({"agents": {}}) == list(VALID_BACKENDS)))
        _reduced_cfg = _default_cfg_copy()
        _reduced_cfg["only_agents"] = {"agents": ["kimi"], "expires_at": None, "mode": "exclude"}
        with patch.object(_module, "load_agent_registry", return_value=_reduced_registry), \
                patch.object(_module, "_pool_in_cooldown", return_value=False), \
                patch.object(_module, "focus_pool_all_cooled_down", return_value=True) as _reduced_cooled:
            _reduced_allowed = check_backend_allowed("kimi", _reduced_cfg, now=7600.0)
        tests.append(("exclude fallback universe follows the reduced registry, not built-in aliases",
                      _reduced_allowed is None and _reduced_cooled.called
                      and list(_reduced_cooled.call_args.args[0]) == ["pi"]))
        _canon_cfg = _default_cfg_copy()
        _canon_cfg["only_agents"] = {"agents": ["pi"], "expires_at": None, "mode": "exclude"}
        with patch.object(_module, "_pool_in_cooldown", return_value=False):
            tests.append(("gpt-pi cannot bypass exclude pi", check_backend_allowed("gpt-pi", _canon_cfg, now=7700.0) is not None))
            tests.append(("gpt-omp canonicalizes to omp under exclude pi", check_backend_allowed("gpt-omp", _canon_cfg, now=7700.0) is None))
            _canon_cfg["only_agents"] = {"agents": ["pi", "omp"], "expires_at": None, "mode": "exclude"}
            tests.append(("literal gpt still requires both pi and omp excluded", check_backend_allowed("gpt", _canon_cfg, now=7700.0) is not None))
            _canon_cfg["only_agents"] = {"agents": ["omp"], "expires_at": None, "mode": "only"}
            tests.append(("gpt-omp matches only omp and gpt-pi is rejected by it",
                          check_backend_allowed("gpt-omp", _canon_cfg, now=7700.0) is None
                          and check_backend_allowed(" GPT-PI ", _canon_cfg, now=7700.0) is not None))
        with patch.object(_module, "load_agent_registry", return_value={}):
            tests.append(("chained wrappers with prompt separators resolve every segment",
                          extract_command_backends("aw k3 'x' -- 'Read'; aw grok 'y' -- 'Search'") == ["kimi", "grok"]))
            tests.append(("chained wrappers across && || | and newlines resolve every segment",
                          extract_command_backends("aw k3 'x' && aw grok 'y' || aw sol 'z' | cat\naw opus 'w'")
                          == ["kimi", "grok", "gpt", "claude"]))
            tests.append(("shell separators inside quotes do not create segments",
                          extract_command_backends("aw k3 'a; aw grok b' -- \"c && aw muse d\"") == ["kimi"]))
            tests.append(("aw run reads a trailing --agent=value and --agent value",
                          extract_command_backends("aw run task --agent=grok") == ["grok"]
                          and extract_command_backends("aw run task --agent grok") == ["grok"]
                          and extract_command_backends("aw run task --agent") == []))
            for command in ("aw propose --kind specialty --id infra-ops --label 'Infra Ops' --authority sol",
                            "aw propose --approve specialty:infra-ops", "aw propose --list --json"):
                tests.append(("aw propose is not an agent or backend: " + command,
                              extract_command_targets(command) == [] and extract_command_backends(command) == []))
            for command in ("aw rate r_12345_abcdef clean --note 'tests pass'",
                            "aw outcome r_12345_abcdef rework"):
                tests.append(("aw rate/outcome is not an agent or backend: " + command,
                              extract_command_targets(command) == [] and extract_command_backends(command) == []))
            _only_kimi_cfg = {**_default_cfg_copy(), "only_agents": {"agents": ["kimi"], "expires_at": None, "mode": "only"}}
            for command in (
                "aw workflow new",
                "aw workflow done accepted --note '验证通过'",
                "aw workflow status",
                "aw main-rate clean --note '说明'",
                "aw workflow verdict wf_123456 accepted --round 2 --review-run r_rev1 --artifacts r_art1,r_art2 --source inspector --note 'tests pass'",
                "aw workflow close wf_123456 accepted --source orchestrator --note '验证通过'",
                "aw main-rate conv-12345 clean --rated-through 1700000000 --note 'solid session'",
                "aw main-rate conv-12345 drifted --note '说明'",
            ):
                tests.append(("aw workflow/main-rate is a management subcommand allowed by gate: " + command,
                              extract_command_targets(command) == []
                              and extract_command_backends(command) == []
                              and evaluate_hook(
                                  {"conversationId": None, "toolCall": {"name": "run_command", "args": {"CommandLine": command}}},
                                  cfg=_only_kimi_cfg,
                              )["decision"] == "allow"))
            _wf_worker_cmd = (
                "aw sol 'impl slice' --workflow wf_123456 --workflow-stage execute --workflow-round 1 "
                "--depends-on r_dep1,r_dep2 --retry-of r_prev1 --complexity-tier L3 "
                "--orchestrator-model claude/opus --orchestrator-thinking high -- 'Implement the feature'"
            )
            tests.append(("aw worker with --workflow and --orchestrator-model flags resolves worker backend cleanly",
                          extract_command_backends(_wf_worker_cmd) == ["gpt"]
                          and evaluate_hook(
                              {"conversationId": None, "toolCall": {"name": "run_command", "args": {"CommandLine": _wf_worker_cmd}}},
                              cfg=_only_kimi_cfg,
                          )["decision"] == "deny"
                          and evaluate_hook(
                              {"conversationId": None, "toolCall": {"name": "run_command", "args": {"CommandLine": _wf_worker_cmd}}},
                              cfg=_default_cfg_copy(),
                          )["decision"] == "allow"))
            tests.append(("wrapper segment plus raw CLI segment accumulate without duplicates",
                          extract_command_backends("aw k3 'x' -- 'Read'; grok -p 'y'; aw k3 'z'") == ["kimi", "grok"]))
            tests.append(("later chained wrapper cannot hide behind an allowed first wrapper",
                          evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                              "CommandLine": "aw k3 'x' -- 'Read'; aw grok 'y' -- 'Search'"}}},
                              cfg={**_default_cfg_copy(), "only_agents": {"agents": ["kimi"], "expires_at": None, "mode": "only"}}
                          )["decision"] == "deny"))
            tests.append(("redirect ampersand and prompt text do not split or leak backends",
                          extract_command_backends("aw sol 'c' 2>&1 -- 'Explain -m deepseek/r2; aw grok x'") == ["gpt"]))
            tests.append(("unquoted shell comment apostrophe cannot swallow newline to hide second command",
                          extract_command_backends("aw list # don't retry\naw grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("aw list # don't\ngrok -p 'find'") == ["grok"]
                          and extract_command_backends("grok -p 'find' # claude -p 'ignored'") == ["grok"]))
            with patch.object(_module, "_pool_in_cooldown", return_value=False), \
                    patch.object(_module, "focus_pool_all_cooled_down", return_value=False):
                tests.append(("exclude grok denies command hidden after shell comment apostrophe",
                              evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "aw list # don't retry\naw grok 'find' -- 'Search'"}}},
                                  cfg={**_default_cfg_copy(), "only_agents": {"agents": ["grok"], "expires_at": None, "mode": "exclude"}}
                              )["decision"] == "deny"))
            tests.append(("quoted hash and non-boundary hash behave normally without comment stripping",
                          _split_shell_segments("echo 'foo#bar'") == ["echo 'foo#bar'"]
                          and _split_shell_segments("echo foo#bar; aw grok 'y'") == ["echo foo#bar", " aw grok 'y'"]
                          and _split_shell_segments("echo foo#don't") == ["echo foo#don't"]
                          and extract_command_backends("aw k3 \"echo foo#don't\naw grok 'y'\"") == ["kimi"]
                          and extract_command_backends("aw k3 foo#bar -- 'x'") == ["kimi"]))
            tests.append(("escaped space or empty quotes before hash keep it literal and cannot hide a second command",
                          extract_command_backends("echo file\\ #1; grok -p 'Search'") == ["grok"]
                          and extract_command_backends("echo \"\"#1; grok -p 'Search'") == ["grok"]
                          and extract_command_backends("echo ''#1; grok -p 'Search'") == ["grok"]
                          and _split_shell_segments("echo foo\\ #bar; x") == ["echo foo\\ #bar", " x"]))
            tests.append(("hash after escaped backslash plus real whitespace is still a comment",
                          extract_command_backends("echo foo\\\\ # real comment\ngrok -p 'Search'") == ["grok"]
                          and extract_command_backends("echo foo\\\\ # grok -p 'Search'") == []
                          and extract_command_backends("echo foo # grok -p 'Search'") == []
                          and extract_command_backends("echo foo; # grok -p 'Search'") == []
                          and extract_command_backends("echo foo\\\n# grok -p 'Search'") == []))
            with patch.object(_module, "_pool_in_cooldown", return_value=False), \
                    patch.object(_module, "focus_pool_all_cooled_down", return_value=False):
                tests.append(("exclude grok denies command hidden after escaped-space hash",
                              evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "echo file\\ #1; grok -p 'Search'"}}},
                                  cfg={**_default_cfg_copy(), "only_agents": {"agents": ["grok"], "expires_at": None, "mode": "exclude"}}
                              )["decision"] == "deny"))
            tests.append(("raw CLI prompt mentioning aw path is not mistaken for an aw wrapper invocation",
                          extract_command_backends("grok -p 'Review /usr/local/bin/aw' 2>&1") == ["grok"]
                          and extract_command_backends("echo aw grok 'x' -- 'y'") == []))
            tests.append(("env assignment value naming aw does not mask the raw CLI that follows",
                          extract_command_backends("env VAR=/usr/local/bin/aw grok -p 'Search'") == ["grok"]
                          and extract_command_backends("VAR=/usr/local/bin/aw grok -p 'Search'") == ["grok"]))
            tests.append(("wrapper resolves at command position behind env assignments and prefix commands",
                          extract_command_backends("FOO=1 env -u BAR aw grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("env FOO=1 aw sol -- 'hi'") == ["gpt"]
                          and extract_command_backends("timeout 30 /opt/x/agent-delegate.sh sol 'c' -- 'hi'") == ["gpt"]
                          and extract_command_backends("nice -n 5 nohup command -p aw grok 'f' -- 'x'") == ["grok"]
                          and extract_command_backends("exec -a name stdbuf -o L aw sol 'c' -- 'x'") == ["gpt"]
                          and extract_command_backends("(aw grok 'f' -- 'x')") == ["grok"]
                          and extract_command_backends("{ aw grok 'f' -- 'x'; }") == ["grok"]))
            tests.append(("aw prompt text after the separator never taints the wrapper's own backend",
                          extract_command_backends("aw sol 'c' -- 'Review /usr/local/bin/aw'") == ["gpt"]
                          and extract_command_backends("aw sol 'c' 2>&1 -- 'x'; aw") == ["gpt"]))
            tests.append(("leading redirections and prefix -- terminators resolve wrappers",
                          extract_command_backends("2>/dev/null aw grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("2> /dev/null >/tmp/out aw grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("env -- aw grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("env -u BAR -- FOO=1 2>/dev/null aw grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("timeout -- 30s aw grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("2>/dev/null 1>>out <<EOF aw grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("> /tmp/out env -- aw grok 'find' -- 'Search'") == ["grok"]))
            tests.append(("raw CLIs resolve at command position behind prefix commands and redirections",
                          extract_command_backends("timeout 30 grok -p 'Search'") == ["grok"]
                          and extract_command_backends("command grok -p 'Search'") == ["grok"]
                          and extract_command_backends("env -- grok -p 'Search'") == ["grok"]
                          and extract_command_backends("2>/dev/null command -p pi -m kimi-coding/k3.1-pro -p 'Review'") == ["kimi"]
                          and extract_command_backends("nice -n 5 nohup grok -p 'Review /usr/local/bin/aw'") == ["grok"]
                          and extract_command_backends("grok -p 'Review claude -p x'") == ["grok"]
                          and extract_command_backends("codex --profile x exec 'Review'") == ["codex"]
                          and extract_command_backends("codex resume exec") == []))
            with patch.object(_module, "_pool_in_cooldown", return_value=False), \
                    patch.object(_module, "focus_pool_all_cooled_down", return_value=False):
                _excl_grok_cfg = {**_default_cfg_copy(), "only_agents": {"agents": ["grok"], "expires_at": None, "mode": "exclude"}}
                tests.append(("exclude grok denies wrappers and raw CLIs behind leading redirections or prefix commands",
                              all(
                                  evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                      "CommandLine": cmd_str}}}, cfg=_excl_grok_cfg)["decision"] == "deny"
                                  for cmd_str in (
                                      "2>/dev/null aw grok 'find' -- 'Search'",
                                      "env -- aw grok 'find' -- 'Search'",
                                      "timeout 30 grok -p 'Search'",
                                      "command grok -p 'Search'",
                                  )
                              )))
            tests.append(("inline redirections after executable are stripped while quoted redirection strings remain intact",
                          extract_command_backends("aw 2>/dev/null grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("aw>/dev/null 2>&1 grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("aw 2> /dev/null run task >/tmp/log --agent=grok") == ["grok"]
                          and extract_command_backends("grok >/dev/null -p '2>/dev/null'") == ["grok"]
                          and extract_command_backends("grok -p '2>/dev/null'") == ["grok"]
                          and extract_command_backends("yf 2>/dev/null grok -- 'Search'") == ["grok"]))
            tests.append(("command and process substitutions resolve recursively while single-quoted or escaped forms stay literal",
                          extract_command_backends("grok -p \"$(claude -p 'Review')\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p '`claude -p Review`'") == ["grok"]
                          and extract_command_backends("grok -p \"\\`claude -p 'Review'\\`\"") == ["grok"]
                          and extract_command_backends("grok -p \"`claude -p 'Review'`\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p \"\\$(claude -p 'Review')\"") == ["grok"]
                          and extract_command_backends("grok -p '$(claude -p \"Review\")'") == ["grok"]
                          and extract_command_backends("aw sol 'c' -- \"$(claude -p 'Review')\"") == ["gpt", "claude"]
                          and extract_command_backends("aw sol 'c' -- '$(claude -p \"Review\")'") == ["gpt"]
                          and extract_command_backends("echo $(pi -m kimi-coding/k3.1-pro -p \"$(claude -p 'Nested')\")") == ["kimi", "claude"]
                          and extract_command_backends("cat <(grok -p 'Search')") == ["grok"]
                          and extract_command_backends("echo $(echo hi | claude -p 'Review')") == ["claude"]))
            with patch.object(_module, "_pool_in_cooldown", return_value=False), \
                    patch.object(_module, "focus_pool_all_cooled_down", return_value=False):
                _excl_grok_cfg2 = {**_default_cfg_copy(), "only_agents": {"agents": ["grok"], "expires_at": None, "mode": "exclude"}}
                _excl_claude_cfg = {**_default_cfg_copy(), "only_agents": {"agents": ["claude"], "expires_at": None, "mode": "exclude"}}
                tests.append(("exclude grok denies inline-redirection wrapper and exclude claude respects quote context for substitutions",
                              evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "aw 2>/dev/null grok 'find' -- 'Search'"}}}, cfg=_excl_grok_cfg2)["decision"] == "deny"
                              and evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "grok -p \"$(claude -p 'Review')\""}}}, cfg=_excl_claude_cfg)["decision"] == "deny"
                              and evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "grok -p '$(claude -p \"Review\")'"}}}, cfg=_excl_claude_cfg)["decision"] == "allow"))
            tests.append(("clobber >| and glued &>/&>> redirections preserve segments and tokenize cleanly",
                          extract_command_backends("aw >|/dev/null grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("aw&>/dev/null grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("aw&>>/tmp/log grok 'find' -- 'Search'") == ["grok"]
                          and extract_command_backends("aw >|/dev/null sol 'c' -- 'x' | cat") == ["gpt"]
                          and extract_command_backends("timeout 30&>/dev/null grok -p 'Search'") == ["grok"]
                          and _split_shell_segments("cmd1 >| out | cmd2") == ["cmd1 >| out ", " cmd2"]
                          and _split_shell_segments("cmd1 & cmd2") == ["cmd1 ", " cmd2"]
                          and _split_shell_segments("aw&>/dev/null grok 'find' -- 'Search'") == ["aw&>/dev/null grok 'find' -- 'Search'"]
                          and _split_shell_tokens("2>/dev/null") == []
                          and _split_shell_tokens("2>&1") == []
                          and _split_shell_tokens("1>&2") == []
                          and _split_shell_tokens("aw 2>&1 grok") == ["aw", "grok"]
                          and _split_shell_tokens("aw >|/dev/null grok") == ["aw", "grok"]
                          and _split_shell_tokens("aw&>/dev/null grok") == ["aw", "grok"]
                          and _split_shell_tokens("'aw&>/dev/null'") == ["aw&>/dev/null"]))
            tests.append(("paren substitution scanner respects comment boundaries after shell operators",
                          extract_command_backends("grok -p \"$(echo hi;# don't\nclaude -p Review)\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p \"$(echo hi|cat;# don't\nclaude -p Review)\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p \"$(echo hi >|/dev/null |# don't\nclaude -p Review)\"") == ["grok", "claude"]))
            tests.append(("quoted heredocs ignore body while unquoted heredocs extract only unescaped substitutions",
                          extract_command_backends("cat <<'EOF'\n$(claude -p Review)\ngrok -p Search\nEOF") == []
                          and extract_command_backends("cat <<\"END\"\n$(claude -p Review)\nEND") == []
                          and extract_command_backends("cat <<\\EOF\n$(claude -p Review)\nEOF") == []
                          and extract_command_backends("cat <<-'EOF'\n\t$(claude -p Review)\n\tEOF\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<-\"END\"\n\t$(claude -p Review)\n\tEND") == []
                          and extract_command_backends("aw sol 'x' <<'EOF'\ngrok -p Search\nEOF") == ["gpt"]
                          and extract_command_backends("cat <<'EOF' # don't\n$(claude -p Review)\nEOF\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<EOF\ngrok -p Search\nEOF") == []
                          and extract_command_backends("cat <<EOF\n$(claude -p Review)\nEOF") == ["claude"]
                          and extract_command_backends("cat <<EOF\n'$(claude -p Review)'\nEOF") == ["claude"]
                          and extract_command_backends("cat <<EOF\n\\$(claude -p Review)\nEOF") == []
                          and extract_command_backends("cat <<EOF\n\\\\$(claude -p Review)\nEOF") == ["claude"]
                          and extract_command_backends("cat <<EOF\n`claude -p Review`\nEOF") == ["claude"]
                          and extract_command_backends("cat <<EOF\n\\`claude -p Review\\`\nEOF") == []
                          and extract_command_backends("cat <<<'EOF'\nclaude -p Review") == ["claude"]
                          and extract_command_backends("echo ${x:-<<EOF}\ngrok -p Search") == ["grok"]
                          and extract_command_backends("echo ${x:-$(claude -p Review)}") == ["claude"]
                          and extract_command_backends("(( x = 1 << 2 ))\ngrok -p Search") == ["grok"]
                          and extract_command_backends("((echo hi); (grok -p Search))") == ["grok"]
                          and extract_command_backends("for (( i = 0; i < 1 << 3; i++ )); do grok -p Search; done") == ["grok"]
                          and extract_command_backends("2>/dev/null 1>>out <<EOF aw grok 'find' -- 'Search'") == ["grok"]))
            with patch.object(_module, "_pool_in_cooldown", return_value=False), \
                    patch.object(_module, "focus_pool_all_cooled_down", return_value=False):
                _excl_grok_cfg3 = {**_default_cfg_copy(), "only_agents": {"agents": ["grok"], "expires_at": None, "mode": "exclude"}}
                _excl_claude_cfg3 = {**_default_cfg_copy(), "only_agents": {"agents": ["claude"], "expires_at": None, "mode": "exclude"}}
                tests.append(("evaluate_hook enforces exclude across clobber, glued &>, paren comments, and quoted heredocs",
                              evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "cat <<'EOF'\n$(claude -p Review)\nEOF"}}}, cfg=_excl_claude_cfg3)["decision"] == "allow"
                              and evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "grok -p \"$(echo hi;# don't\nclaude -p Review)\""}}}, cfg=_excl_claude_cfg3)["decision"] == "deny"
                              and evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "aw >|/dev/null grok 'find' -- 'Search'"}}}, cfg=_excl_grok_cfg3)["decision"] == "deny"
                              and evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "aw&>/dev/null grok 'find' -- 'Search'"}}}, cfg=_excl_grok_cfg3)["decision"] == "deny"))
            tests.append(("paren substitution scanner consumes nested heredoc bodies and handles arithmetic << safely",
                          extract_command_backends("grok -p \"$(cat <<'EOF'\ndon't\nEOF\nclaude -p Review\n)\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p \"$(cat <<EOF\n)\nEOF\nclaude -p Review\n)\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p \"$(cat <<EOF # c\ndon't\nEOF\nclaude -p Review\n)\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p \"$(cat <<EOF\nE\\\nOF\nclaude -p Review\n)\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p \"$( (cat <<'EOF'\ndon't\nEOF\n); claude -p Review )\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p \"$( echo $(( 1 << 2 ))\nclaude -p Review )\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p \"$( (( x = 1 << 2 ))\nclaude -p Review )\"") == ["grok", "claude"]
                          and extract_command_backends("echo $(( \n 1 << 2 \n + $(claude -p Review) ))\ngrok -p Search") == ["claude", "grok"]))
            tests.append(("unquoted heredocs join backslash-newline continuations before delimiter matching while quoted heredocs do not",
                          extract_command_backends("cat <<EOF\nE\\\nOF\ngrok -p Search\n") == ["grok"]
                          and extract_command_backends("cat <<EOF\nE\\\\\nOF\ngrok -p Search\nEOF\n") == []
                          and extract_command_backends("cat <<EOF\nE\\\\\\\nOF\ngrok -p Search\nEOF\n") == []
                          and extract_command_backends("cat <<'EOF'\nE\\\nOF\ngrok -p Search\nEOF\n") == []
                          and extract_command_backends("cat <<-EOF\n\tE\\\nOF\ngrok -p Search\n") == ["grok"]
                          and extract_command_backends("cat <<-EOF\n\tE\\\n\tOF\ngrok -p Search\nEOF\n") == []
                          and extract_command_backends("cat <<E\\\nOF\n$(claude -p Review)\nEOF\ngrok -p Search\n") == ["claude", "grok"]
                          and extract_command_backends("cat <<EOF\n$\n(claude -p Review)\nEOF\n") == []
                          and extract_command_backends("cat <<EOF\n$\\\n(claude -p Review)\nEOF\n") == ["claude"]
                          and extract_command_backends("cat <<EOF\n$\\\\\n(claude -p Review)\nEOF\n") == []
                          and extract_command_backends("cat <<EOF\n\\\\\n$(claude -p Review)\nEOF\n") == ["claude"]))
            with patch.object(_module, "_pool_in_cooldown", return_value=False), \
                    patch.object(_module, "focus_pool_all_cooled_down", return_value=False):
                _excl_grok_cfg4 = {**_default_cfg_copy(), "only_agents": {"agents": ["grok"], "expires_at": None, "mode": "exclude"}}
                _excl_claude_cfg4 = {**_default_cfg_copy(), "only_agents": {"agents": ["claude"], "expires_at": None, "mode": "exclude"}}
                tests.append(("evaluate_hook denies excluded commands behind nested paren heredocs and continued unquoted delimiters",
                              evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "grok -p \"$(cat <<'EOF'\ndon't\nEOF\nclaude -p Review\n)\""}}}, cfg=_excl_claude_cfg4)["decision"] == "deny"
                              and evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "cat <<EOF\nE\\\nOF\ngrok -p Search\n"}}}, cfg=_excl_grok_cfg4)["decision"] == "deny"))
            tests.append(("ANSI-C $'...' and localized $\"...\" heredoc delimiters and quotes scan and decode accurately",
                          extract_command_backends("cat <<$'EOF'\ntext\nEOF\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<$\"EOF\"\n$(claude -p Review)\nEOF\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<$'EOF'\n$(claude -p Review)\nEOF") == []
                          and extract_command_backends("cat <<$'E\\'F'\n$(claude -p Review)\nE'F\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<$'E\\x4fF'\nhello\nEOF\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<$'E\\117F'\nhello\nEOF\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<$'E\\tF'\nhello\nE\tF\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<-$'EOF'\n\t$(claude -p Review)\n\tEOF\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<'x'$'EOF'\n$(claude -p Review)\nxEOF\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<$''\n$(claude -p Review)\n\ngrok -p Search") == ["grok"]
                          and extract_command_backends("grok -p $'don\\'t'; claude -p Review") == ["grok", "claude"]
                          and extract_command_backends("grok -p \"$(echo $'don\\'t'; claude -p Review)\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p $'don\\'t' \"$(claude -p Review)\"") == ["grok", "claude"]
                          and extract_command_backends("grok -p $'$(claude -p Review)'") == ["grok"]
                          and extract_command_backends("grok -p $\"$(claude -p Review)\"") == ["grok", "claude"]
                          and extract_command_backends("$'aw' $'gr\\x6fk' 'find' -- 'Search'") == ["grok"]))
            with patch.object(_module, "_pool_in_cooldown", return_value=False), \
                    patch.object(_module, "focus_pool_all_cooled_down", return_value=False):
                _excl_grok_cfg5 = {**_default_cfg_copy(), "only_agents": {"agents": ["grok"], "expires_at": None, "mode": "exclude"}}
                _excl_claude_cfg5 = {**_default_cfg_copy(), "only_agents": {"agents": ["claude"], "expires_at": None, "mode": "exclude"}}
                tests.append(("evaluate_hook enforces exclude across ANSI-C $'...' heredocs",
                              evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "cat <<$'EOF'\ntext\nEOF\ngrok -p Search"}}}, cfg=_excl_grok_cfg5)["decision"] == "deny"
                              and evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "cat <<$'EOF'\n$(claude -p Review)\nEOF"}}}, cfg=_excl_claude_cfg5)["decision"] == "allow"))
            tests.append(("ANSI-C byte-level UTF-8 decoding, NUL truncation, and Unicode \\c escapes match Bash safely",
                          extract_command_backends("$'grok\\x00suffix' -p 'Search'") == ["grok"]
                          and extract_command_backends("grok$'\\x00suffix' -p 'Search'") == ["grok"]
                          and extract_command_backends("$'\\x00'grok -p 'Search'") == ["grok"]
                          and extract_command_backends("$'grok\\0suffix' -p 'Search'") == ["grok"]
                          and extract_command_backends("$'grok\\u0000suffix' -p 'Search'") == ["grok"]
                          and extract_command_backends("$'grok\\c@suffix' -p 'Search'") == ["grok"]
                          and extract_command_backends("cat <<$'\\xc3\\xa9'\nhello\né\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<$'\\303\\251'\nhello\né\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<$'\\xc3'$'\\xa9'\nhello\né\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<$'EOF\\x00SUFFIX'\n$(claude -p Review)\nEOF\ngrok -p Search") == ["grok"]
                          and extract_command_backends("cat <<$'EOF\\x00'SUFFIX\n$(claude -p Review)\nEOFSUFFIX\ngrok -p Search") == ["grok"]
                          and extract_command_backends("grok -p $'\\cß'; claude -p Review") == ["grok", "claude"]
                          and extract_command_backends("grok -p $'\\cİ'; claude -p Review") == ["grok", "claude"]
                          and extract_command_backends("grok -p $'\\c😀'; claude -p Review") == ["grok", "claude"]
                          and extract_command_backends("grok -p $'\\ud800'; claude -p Review") == ["grok", "claude"]))
            with patch.object(_module, "_pool_in_cooldown", return_value=False), \
                    patch.object(_module, "focus_pool_all_cooled_down", return_value=False):
                _excl_grok_cfg6 = {**_default_cfg_copy(), "only_agents": {"agents": ["grok"], "expires_at": None, "mode": "exclude"}}
                _excl_claude_cfg6 = {**_default_cfg_copy(), "only_agents": {"agents": ["claude"], "expires_at": None, "mode": "exclude"}}
                tests.append(("evaluate_hook enforces exclude without fail-open across Unicode \\c, NUL truncation, and UTF-8 ANSI-C heredocs",
                              evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "grok -p $'\\cß'; claude -p Review"}}}, cfg=_excl_claude_cfg6)["decision"] == "deny"
                              and evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "$'grok\\x00suffix' -p 'Search'"}}}, cfg=_excl_grok_cfg6)["decision"] == "deny"
                              and evaluate_hook({"conversationId": None, "toolCall": {"name": "run_command", "args": {
                                  "CommandLine": "cat <<$'\\xc3\\xa9'\nhello\né\ngrok -p Search"}}}, cfg=_excl_grok_cfg6)["decision"] == "deny"))
        with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or tempfile.gettempdir()) as _cid_td:
            _cid_cfg = os.path.join(_cid_td, "english-gate.json")
            execute_gate_command(["session-only", "pi"], config_path=_cid_cfg, now=7800.0, conv_id="conv-cid")
            _cid_commands = (["ask", "on"], ["ask", "off"], ["ask", "deny"], ["cjk", "auto"], ["auto"], ["deny"],
                             ["on"], ["off"], ["doc", "on"], ["agent", "on"], ["add-dir", _cid_td],
                             ["rm-dir", _cid_td], ["bogus-subcommand"])
            _cid_missing = [
                " ".join(command) for command in _cid_commands
                if "Focus/burn pool (session)" not in execute_gate_command(
                    command, config_path=_cid_cfg, now=7800.0, conv_id="conv-cid")
            ]
            tests.append(("every execute_gate_command branch forwards conv_id to the status view", not _cid_missing))
            tests.append(("status without conv_id does not show another session's rule",
                          "Focus/burn pool (session)" not in execute_gate_command(["on"], config_path=_cid_cfg, now=7800.0)))

    # Recurring restrictions share routing's evaluator, even with prose gating paused.
    from contextlib import redirect_stderr
    import io

    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or tempfile.gettempdir()) as tw_td:
        tw_registry = {
            "agents": {
                "opus": {"pool": "claude", "route": "claude", "model": "opus"},
                "sonnet": {"pool": "claude", "route": "claude", "model": "sonnet"},
                "sol": {"pool": "gpt-pi", "route": "pi", "model": "openai-codex/sol"},
                "omp-sol": {"pool": "gpt-omp", "route": "omp", "model": "openai-codex/sol"},
            },
            "aliases": {"claude": "sonnet", "pi": "sol", "omp": "omp-sol", "audit": "opus"},
            "routes": {"claude": {"adapter": "claude"}, "pi": {"adapter": "pi"}, "omp": {"adapter": "omp"}},
        }
        tw_now = datetime.datetime(2026, 12, 11, 12, tzinfo=datetime.timezone.utc).timestamp()
        tw_rule = dict(id="peak", target_type="agent", target="opus", mode="block",
                       start="09:00", end="18:00", tz="UTC", days=["fri"], note="Weekday peak")
        tw_policy = {"time_windows": [tw_rule]}
        tw_paths = {key: os.path.join(tw_td, filename) for key, filename in (
            ("AGY_ROUTING_CONFIG", "routing.json"), ("AGY_AGENTS_REGISTRY", "agents.json"),
            ("AGY_FLEET_CONFIG", "english-gate.json"), ("AGY_BUDGET_DIR", "budget"))}
        with patch.dict(os.environ, tw_paths), patch("time.time", return_value=tw_now):
            with open(tw_paths["AGY_AGENTS_REGISTRY"], "w") as stream:
                json.dump(tw_registry, stream)
            with open(tw_paths["AGY_FLEET_CONFIG"], "w") as stream:
                json.dump({"enabled": False}, stream)

            def write_tw(rules):
                with open(tw_paths["AGY_ROUTING_CONFIG"], "w") as stream:
                    json.dump({"time_windows": rules}, stream)

            def tw_hook(command):
                return evaluate_hook({"toolCall": {"name": "run_command", "args": {"CommandLine": command}}},
                                     cfg=dict(_default_cfg_copy(), enabled=False))

            with patch(__name__ + "._routing_helper", side_effect=AssertionError("unnecessary import")):
                tests.append(("empty schedules avoid routing import and registry I/O",
                              check_time_window_allowed("opus", routing_policy={}) is None))
            for invalid_policy in ([], "not a policy", 42):
                tests.append((f"non-object routing config {invalid_policy!r} is ignored",
                              check_time_window_allowed("opus", routing_policy=invalid_policy) is None))
            for raw_policy in ("{invalid", "[]"):
                with open(tw_paths["AGY_ROUTING_CONFIG"], "w") as stream:
                    stream.write(raw_policy)
                tests.append((f"malformed routing file {raw_policy!r} is ignored",
                              check_time_window_allowed("opus") is None))
            with patch("builtins.open", side_effect=PermissionError("unreadable routing config")):
                tests.append(("unreadable routing config is ignored", check_time_window_allowed("opus") is None))
            tw_err = check_time_window_allowed("opus", now=tw_now, routing_policy=tw_policy, registry=tw_registry)
            tests.append(("schedule helper infers pool and returns actionable English refusal",
                          tw_err is not None and "'opus' (pool 'claude')" in tw_err
                          and "Blocked 09:00-18:00 fri UTC (Weekday peak)" in tw_err and "Control (/fleet)" in tw_err))
            tests.append(("agent schedules allow a sibling in the same pool and ignore disabled/outside rules",
                          check_time_window_allowed("sonnet", now=tw_now, routing_policy=tw_policy, registry=tw_registry) is None
                          and check_time_window_allowed("opus", now=tw_now + 7 * 3600,
                                                        routing_policy=tw_policy, registry=tw_registry) is None
                          and check_time_window_allowed("opus", now=tw_now,
                                                        routing_policy={"time_windows": [dict(tw_rule, enabled=False)]},
                                                        registry=tw_registry) is None))
            pool_rules = [dict(tw_rule, target_type="pool", target="gpt-pi")]
            tests.append(("backend aliases normalize to logical pools",
                          check_time_window_allowed(backend="pi", now=tw_now,
                                                    routing_policy={"time_windows": pool_rules}, registry=tw_registry) is not None
                          and check_time_window_allowed(backend="omp", now=tw_now,
                                                        routing_policy={"time_windows": pool_rules}, registry=tw_registry) is None))
            colliding_registry = dict(tw_registry, aliases=dict(tw_registry["aliases"], opus="sonnet", reviewer="opus"))
            tests.append(("canonical agent IDs take precedence over colliding aliases in schedule checks",
                          check_time_window_allowed("opus", now=tw_now, routing_policy=tw_policy,
                                                    registry=colliding_registry) is not None
                          and check_time_window_allowed("reviewer", now=tw_now, routing_policy=tw_policy,
                                                        registry=colliding_registry) is not None
                          and check_time_window_allowed("sonnet", now=tw_now, routing_policy=tw_policy,
                                                        registry=colliding_registry) is None))
            for logical_pool, agent in (("pi", "literal-pi"), ("omp", "literal-omp")):
                literal_registry = dict(tw_registry, agents=dict(tw_registry["agents"], **{
                    agent: {"route": logical_pool, "pool": logical_pool, "model": agent}}))
                literal_policy = {"time_windows": [dict(tw_rule, target_type="pool", target=logical_pool)]}
                tests.append((f"explicit and inferred logical pool {logical_pool} remains literal",
                              check_time_window_allowed(pool=logical_pool, now=tw_now,
                                                        routing_policy=literal_policy, registry=literal_registry) is not None
                              and check_time_window_allowed(agent, now=tw_now,
                                                            routing_policy=literal_policy, registry=literal_registry) is not None
                              and check_time_window_allowed(backend=logical_pool, now=tw_now,
                                                            routing_policy=literal_policy, registry=literal_registry) is None
                              and check_time_window_allowed(pool=logical_pool, now=tw_now,
                                                            routing_policy=literal_policy, registry=tw_registry) is not None))
            for command, expected in (
                    ("aw opus -- 'Review'", [("opus", "claude")]),
                    ("aw run --agent sol -- 'Review'", [("sol", "pi")]),
                    ("aw run --agent=sonnet -- 'Review'", [("sonnet", "claude")]),
                    ("agent-delegate.sh sol -- 'Review'", [("sol", "pi")]),
                    ("env X=1 agent-delegate.sh audit -- 'Review'", [("opus", "claude")]),
                    ("yf claude -- 'Review'", [("sonnet", "claude")]),
                    ("yf claude -- 'Review'; yf pi -- 'Review'", [("sonnet", "claude"), ("sol", "pi")]),
                    ("aw omp:sol -- 'Review'", [("omp-sol", "omp")]),
                    ("aw pi --model sonnet -- 'Review'", [("sonnet", "claude")]),
                    ("echo \"$(aw opus -- 'Review')\"; aw sonnet -- 'Review'", [("opus", "claude"), ("sonnet", "claude")]),
                    ("echo 'aw opus'; cat >aw", []),
                    ("claude -p --model opus 'Review'", [("opus", "claude")]),
                    ("claude -p 'Review'", [(None, "claude")])):
                tests.append(("command target identity: " + command, extract_command_targets(command) == expected))
            write_tw([tw_rule])
            tests.append(("PreToolUse enforces agent schedules while English gating is paused",
                          tw_hook("aw opus -- 'Review'")["decision"] == "deny"
                          and tw_hook("yf opus -- 'Review'")["decision"] == "deny"
                          and tw_hook("aw sonnet -- 'Review'")["decision"] == "allow"
                          and tw_hook("yf sonnet -- 'Review'")["decision"] == "allow"
                          and tw_hook("aw run --agent=opus -- 'Review'")["decision"] == "deny"
                          and tw_hook("yf run --agent=opus -- 'Review'")["decision"] == "deny"))
            write_tw([dict(tw_rule, target_type="pool", target="claude")])
            tests.append(("PreToolUse pool schedule blocks all pool agents and raw pool-only invocations",
                          all(tw_hook(command)["decision"] == "deny" for command in (
                              "aw opus -- 'Review'", "aw sonnet -- 'Review'", "claude -p 'Review'",
                              "yf claude -- 'Review'; yf pi -- 'Review'"))
                          and tw_hook("aw sol -- 'Review'")["decision"] == "allow"))
            write_tw([dict(tw_rule, mode="allow", start="13:00", end="14:00")])
            tests.append(("gate enforces allowed-only hours outside active windows",
                          tw_hook("aw opus -- 'Review'")["decision"] == "deny"
                          and tw_hook("aw sonnet -- 'Review'")["decision"] == "allow"))
            write_tw([tw_rule])
            for agent, expected_code in (("opus", 2), ("sonnet", 0)):
                stderr = io.StringIO()
                with patch.object(sys, "argv", [__file__, "--check-backend", "claude", "--agent", agent,
                                               "--pool", "claude"]), redirect_stderr(stderr):
                    code = main()
                tests.append((f"--check-backend --agent {agent} --pool claude returns {expected_code}",
                              code == expected_code
                              and (stderr.getvalue().startswith("fleet-gate: BLOCKED (Time-window") if code else not stderr.getvalue())))
            write_tw([dict(tw_rule, target_type="pool", target="gpt-pi")])
            stderr = io.StringIO()
            with patch.object(sys, "argv", [__file__, "--check-backend", "pi"]), redirect_stderr(stderr):
                code = main()
            tests.append(("--check-backend without agent still enforces pool schedules", code == 2))
            for token in ("pi", "omp"):
                write_tw([dict(tw_rule, target_type="pool", target=token)])
                for explicit, expected_code in ((True, 2), (False, 0)):
                    argv = [__file__, "--check-backend", token]
                    if explicit:
                        argv += ["--pool", token]
                    stderr = io.StringIO()
                    with patch.object(sys, "argv", argv), redirect_stderr(stderr):
                        code = main()
                    tests.append((f"CLI preserves explicit --pool {token}, backend fallback explicit={explicit}",
                                  code == expected_code))

            raw_registry = dict(tw_registry, agents=dict(tw_registry["agents"], **{
                "raw-grok": {"route": "search-route", "pool": "search-quota", "model": "grok-model"},
                "raw-codex": {"route": "codex", "pool": "codex-quota", "model": "codex-model"},
            }), routes=dict(tw_registry["routes"], **{
                "search-route": {"adapter": "grok"}, "codex": {"adapter": "codex"}}))
            with open(tw_paths["AGY_AGENTS_REGISTRY"], "w") as stream:
                json.dump(raw_registry, stream)
            for command, aid, logical_pool in (("grok -p 'Search'", "raw-grok", "search-quota"),
                                                ("codex exec 'Review'", "raw-codex", "codex-quota")):
                write_tw([dict(tw_rule, target=aid)])
                tests.append(("unambiguous raw CLI identity enforces agent schedule: " + command,
                              extract_command_targets(command) == [(aid, logical_pool)]
                              and tw_hook(command)["decision"] == "deny"))
                with patch(__name__ + "._split_shell_tokens", side_effect=ValueError("fallback tokenizer")), \
                        patch(__name__ + "._raw_command_targets", return_value=[]):
                    tests.append(("raw fallback extraction preserves unambiguous agent identity: " + command,
                                  extract_command_targets(command) == [(aid, logical_pool)]
                                  and tw_hook(command)["decision"] == "deny"))
                write_tw([dict(tw_rule, target_type="pool", target=logical_pool)])
                tests.append(("unambiguous raw CLI preserves registered logical pool: " + command,
                              tw_hook(command)["decision"] == "deny"))
            ambiguous_registry = dict(raw_registry, agents=dict(raw_registry["agents"], **{
                "second-grok": {"route": "search-route", "pool": "search-quota", "model": "other-grok"}}))
            with open(tw_paths["AGY_AGENTS_REGISTRY"], "w") as stream:
                json.dump(ambiguous_registry, stream)
            write_tw([dict(tw_rule, target="raw-grok")])
            tests.append(("ambiguous raw route does not pretend a default alias identifies its agent",
                          extract_command_targets("grok -p 'Search'") == [(None, "grok")]
                          and extract_command_targets("claude -p 'Review'") == [(None, "claude")]
                          and tw_hook("grok -p 'Search'")["decision"] == "allow"))

            dynamic_registry = dict(tw_registry, aliases=dict(tw_registry["aliases"], gpt="sol"))
            with open(tw_paths["AGY_AGENTS_REGISTRY"], "w") as stream:
                json.dump(dynamic_registry, stream)
            write_tw([dict(tw_rule, target_type="pool", target="gpt-pi")])
            for primary, expected in (("omp", "allow"), ("pi", "deny")):
                with patch.dict(os.environ, {"AGENT_DELEGATE_GPT_PRIMARY": primary}):
                    tests.append((f"dynamic GPT hook selects {primary} primary before schedule enforcement",
                                  all(tw_hook(command)["decision"] == expected for command in (
                                      "aw gpt -- 'Review'", "agent-delegate.sh gpt -- 'Review'"))
                                  and tw_hook("aw sol -- 'Review'")["decision"] == "deny"
                                  and tw_hook("aw omp-sol -- 'Review'")["decision"] == "allow"))
            write_tw([dict(tw_rule, target="sol")])
            with patch.dict(os.environ, {"AGENT_DELEGATE_GPT_PRIMARY": "omp"}):
                tests.append(("dynamic GPT resolves the omp peer's canonical agent identity",
                              tw_hook("aw gpt -- 'Review'")["decision"] == "allow"))
                write_tw([dict(tw_rule, target="omp-sol")])
                tests.append(("dynamic GPT cannot bypass its selected peer's agent-scoped schedule",
                              tw_hook("aw gpt -- 'Review'")["decision"] == "deny"))
            literal_gpt_reg = dict(
                dynamic_registry,
                agents=dict(dynamic_registry["agents"], sol=dict(dynamic_registry["agents"]["sol"], pool="pi")),
            )
            with open(tw_paths["AGY_AGENTS_REGISTRY"], "w") as stream:
                json.dump(literal_gpt_reg, stream)
            write_tw([dict(tw_rule, target_type="pool", target="pi")])
            with patch.dict(os.environ, {"AGENT_DELEGATE_GPT_PRIMARY": "pi"}):
                tests.append(("dynamic GPT preserves registered literal pi logical pool",
                              tw_hook("aw gpt -- 'Review'")["decision"] == "deny"))
            with open(tw_paths["AGY_AGENTS_REGISTRY"], "w") as stream:
                json.dump(dynamic_registry, stream)
            write_tw([dict(tw_rule, target_type="pool", target="gpt-pi")])
            for mode, allowed in (("only", ["omp"]), ("exclude", ["pi"])):
                cfg = dict(_default_cfg_copy(), enabled=False,
                           only_agents={"agents": allowed, "mode": mode, "expires_at": None})
                with patch.dict(os.environ, {"AGENT_DELEGATE_GPT_PRIMARY": "pi"}):
                    result = evaluate_hook({"toolCall": {"name": "run_command", "args": {
                        "CommandLine": "aw gpt -- 'Review'"}}}, cfg=cfg)
                tests.append((f"dynamic GPT honors active {mode} rule when selecting its primary",
                              result["decision"] == "allow"))
            session_cfg = dict(_default_cfg_copy(), enabled=False,
                               session_only={"tw-conversation": {"agents": ["omp"], "expires_at": None}})
            with patch.dict(os.environ, {"AGENT_DELEGATE_GPT_PRIMARY": "pi"}):
                result = evaluate_hook({"conversationId": "tw-conversation", "toolCall": {
                    "name": "run_command", "args": {"CommandLine": "agent-delegate.sh gpt -- 'Review'"}}},
                    cfg=session_cfg)
            tests.append(("dynamic GPT hook forwards conversation ID for session-specific primary",
                          result["decision"] == "allow"))

    # Native worker telemetry bridge: O(1) idle PreInvocation + fail-open PreToolUse spool
    import subprocess as _subprocess
    with patch(__name__ + "._load_fleet_native") as load_native:
        with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or tempfile.gettempdir()) as native_td:
            native_state = os.path.join(native_td, "native")
            with patch.dict(os.environ, {"AGY_NATIVE_STATE_DIR": native_state}):
                t0 = time.perf_counter()
                idle_res = evaluate_slash_hook({"hookEventName": "PreInvocation", "invocationNum": 1,
                                                "lastUserInput": "ordinary message"})
                idle_elapsed = time.perf_counter() - t0
                tests.append((
                    "idle PreInvocation does zero native imports and stays fast",
                    idle_res == {} and not load_native.called and idle_elapsed < 0.05,
                ))
                os.makedirs(os.path.join(native_state, "active"), mode=0o700)
                load_native.return_value.wake_if_active.return_value = True
                evaluate_slash_hook({"hookEventName": "PreInvocation", "invocationNum": 1,
                                     "lastUserInput": "ordinary message"})
                tests.append((
                    "active native sentinel lazily calls wake_if_active once",
                    load_native.call_count == 1
                    and load_native.return_value.wake_if_active.call_count == 1,
                ))

                native_payload = {"conversationId": "conv-native-1",
                                  "toolCall": {"id": "call-1", "name": "invoke_subagent",
                                               "args": {"TypeName": "research", "Role": "Scout", "Prompt": "Check logs"}}}
                allowed_res = evaluate_hook(native_payload, cfg=default_cfg)
                tests.append((
                    "allowed invoke_subagent spools native pre-tool metadata",
                    allowed_res == _allow()
                    and load_native.return_value.on_pre_tool_use.call_count == 1,
                ))
                swarm_payload = dict(native_payload, toolCall={"id": "call-2", "name": "swarm",
                                                               "args": {"action": "add", "brief": "Review diff"}})
                evaluate_hook(swarm_payload, cfg=default_cfg)
                evaluate_hook(dict(native_payload, toolCall={"id": "call-3", "name": "swarm",
                                                             "args": {"action": "cancel"}}), cfg=default_cfg)
                denied_res = evaluate_hook(dict(native_payload, toolCall={
                    "id": "call-4", "name": "invoke_subagent",
                    "args": {"TypeName": "research", "Role": "Scout", "Prompt": "帮我查一下日志"}}), cfg=default_cfg)
                tests.append((
                    "swarm add spools once, swarm cancel and denied prompts never spool",
                    denied_res["decision"] == "deny"
                    and load_native.return_value.on_pre_tool_use.call_count == 2,
                ))
                load_native.side_effect = RuntimeError("injected telemetry outage")
                tests.append((
                    "telemetry exception never alters allow/deny decisions",
                    evaluate_hook(native_payload, cfg=default_cfg) == _allow()
                    and evaluate_hook(dict(native_payload, toolCall={
                        "id": "call-5", "name": "invoke_subagent",
                        "args": {"Prompt": "帮我查一下日志"}}), cfg=default_cfg)["decision"] == "deny",
                ))

    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH") or tempfile.gettempdir()) as native_td:
        blocker = os.path.join(native_td, "blocked")
        with open(blocker, "w", encoding="utf-8") as fh:
            fh.write("not a dir")
        cli_env = dict(os.environ, AGY_NATIVE_STATE_DIR=os.path.join(blocker, "native"))
        proc = _subprocess.run([sys.executable, os.path.abspath(__file__), "--mode", "hook"],
                               input=json.dumps(native_payload), text=True, capture_output=True,
                               env=cli_env, timeout=10)
        try:
            cli_decision = json.loads(proc.stdout)
        except ValueError:
            cli_decision = {}
        tests.append((
            "CLI --mode hook stays fail-open with clean stdout when native state dir is unwritable",
            proc.returncode == 0 and cli_decision == {"decision": "allow"} and proc.stderr == "",
        ))

    failed = [label for label, ok in tests if not ok]
    for label, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {label}")
    print(f"Summary: {len(tests) - len(failed)}/{len(tests)} passed")
    return 1 if failed else 0


def resolve_gpt_backend(cfg: Dict[str, Any], conv_id: Optional[str] = None) -> str:
    """Resolve the GPT transport without treating an exclude list as an allowlist."""
    rule = active_gate_rule(cfg, conv_id=conv_id)
    if rule:
        agents, mode = rule["agents"], rule["mode"]
        if mode == "exclude":
            if "pi" in agents and "omp" not in agents:
                return "omp"
            if "omp" in agents and "pi" not in agents:
                return "pi"
        else:
            if "omp" in agents and "pi" not in agents:
                return "omp"
            if "pi" in agents and "omp" not in agents:
                return "pi"
    return os.environ.get("AGENT_DELEGATE_GPT_PRIMARY", "pi")


def main() -> int:
    if fleet_compat.IS_WINDOWS:
        for stream in (sys.stdin, sys.stdout):
            if hasattr(stream, "reconfigure"):
                try:
                    stream.reconfigure(encoding="utf-8", errors="replace")
                except (OSError, ValueError):
                    pass
    parser = argparse.ArgumentParser(description="Fleet controller and English-only gate for agy (/fleet; legacy /gate).")
    parser.add_argument("--mode", choices=("agent", "doc", "hook", "slash"), help="Execution mode")
    parser.add_argument("--text", default=None, help="Text to validate (reads stdin if omitted)")
    parser.add_argument("--path", default=None, help="Target file path (--mode doc)")
    parser.add_argument("--cwd", default=None, help="Base working directory (--mode doc)")
    parser.add_argument("--cmd", default=None, help="Run a fleet subcommand directly (e.g. 'status', 'gate auto 30m', 'only claude,pi 2d')")
    parser.add_argument("--check-backend", default=None, help="Verify focus/burn pool and recurring schedule restrictions (exit 2 if blocked)")
    parser.add_argument("--agent", default=None, help="Resolved agent ID for --check-backend schedule enforcement")
    parser.add_argument("--pool", default=None, help="Resolved logical pool for --check-backend schedule enforcement")
    parser.add_argument("--resolve-gpt", action="store_true", help="Print preferred GPT backend (pi or omp) respecting active focus pool")
    parser.add_argument("--check-interval", action="store_true", help="Print configured check_interval_sec (or empty if default)")
    parser.add_argument("--conv-id", default=None, help="Optional conversationId for session-scoped focus pool checks")
    parser.add_argument("--self-test", action="store_true", help="Run built-in unit tests")
    args = parser.parse_args()

    if args.self_test:
        return run_self_tests()

    if args.check_interval:
        cfg = load_config()
        ci = cfg.get("check_interval_sec")
        if isinstance(ci, int):
            print(ci)
        return 0

    if args.resolve_gpt:
        cfg = load_config()
        print(resolve_gpt_backend(
            cfg,
            conv_id=args.conv_id or os.environ.get("ANTIGRAVITY_CONVERSATION_ID"),
        ))
        return 0

    if args.check_backend:
        cfg = load_config()
        err = check_backend_allowed(
            args.check_backend,
            cfg,
            conv_id=args.conv_id or os.environ.get("ANTIGRAVITY_CONVERSATION_ID"),
        )
        if not err:
            err = check_time_window_allowed(agent_id=args.agent, pool=args.pool, backend=args.check_backend)
        if err:
            sys.stderr.write(f"fleet-gate: BLOCKED ({err})\n")
            return 2
        return 0

    if args.cmd is not None:
        tokens = args.cmd.strip().split() if args.cmd.strip() else []
        sys.stdout.write(
            execute_gate_command(
                tokens,
                conv_id=args.conv_id or os.environ.get("ANTIGRAVITY_CONVERSATION_ID"),
            ) + "\n"
        )
        return 0

    if not args.mode:
        parser.error("--mode, --cmd, or --self-test is required")

    if args.mode == "hook":
        try:
            raw = sys.stdin.read()
            payload = json.loads(raw) if raw.strip() else {}
            result = evaluate_hook(payload)
        except Exception as exc:
            sys.stderr.write(f"fleet-gate hook fail-open error: {exc}\n")
            result = _allow()
        sys.stdout.write(json.dumps(result) + "\n")
        return 0

    if args.mode == "slash":
        try:
            raw = sys.stdin.read()
            payload = json.loads(raw) if raw.strip() else {}
            result = evaluate_slash_hook(payload)
        except Exception as exc:
            sys.stderr.write(f"fleet-gate slash fail-open error: {exc}\n")
            result = {}
        sys.stdout.write(json.dumps(result) + "\n")
        return 0

    cfg = load_config()
    if not cfg.get("enabled", True):
        return 0

    text = args.text if args.text is not None else sys.stdin.read()
    if args.mode == "agent":
        if not cfg.get("agent_enabled", True):
            return 0
        err = check_text(text, check_boilerplate=True)
        if err:
            sys.stderr.write(
                f"fleet-gate: BLOCKED outgoing agent prompt ({err}).\n"
                "Rewrite instructions in natural English. Wrap verbatim non-English data in code fences/backticks "
                "or pass a file path; only use --allow-cjk for unavoidable un-fenced non-English data.\n"
            )
            return 2
        return 0

    if args.mode == "doc":
        if not cfg.get("doc_enabled", True):
            return 0
        if args.path and not is_enforced_doc_path(args.path, args.cwd, cfg):
            return 0
        err = check_text(text, check_boilerplate=False)
        if err:
            sys.stderr.write(
                f"fleet-gate: BLOCKED archive/doc write ({err}).\n"
                "Write documentation/archive prose in English.\n"
            )
            return 2
        return 0

    return 0


if __name__ == "__main__":
    sys.exit(main())
