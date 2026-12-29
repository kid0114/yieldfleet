#!/usr/bin/env python3
"""Declarative external agent catalog & resolver for agy.

Keeps ~/.config/yieldfleet/agents.json as a clean catalog of routes, agents, pools,
aliases, thinking depths, and short natural-English starting-point descriptions,
while adapter isolation facts and composable runtime presets live in code.

Subcommands:
  list [--json]
  resolve <spec> [--model M] [--thinking T] [--preset quick|ephemeral|engineering]
                 [--write|--read-only] [--session DIR|--stateless] [--timeout N]
                 [--kimi-route pi|cli] [--gpt-primary pi|omp] [--json|--sh]
  validate [--path PATH]
  add <id> --route R --model M --pool P --description "..." [options] [--sync]
  sync-rules [--rules-md PATH] [--dry-run] (sync-gemini / --gemini-md remain aliases)
  --self-test
"""

import argparse
import json
import math
import os
import shlex
import sys
import tempfile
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


DEFAULT_REGISTRY_PATH = _config_path("agents.json", "AGY_AGENTS_REGISTRY")
DEFAULT_RULES_MD = os.path.join(PLUGIN_ROOT, "rules", "AGENTS.md")
GEMINI_MD_MAX_BYTES = 24000

ROSTER_BEGIN = "<!-- BEGIN AGENT ROSTER -->"
ROSTER_END = "<!-- END AGENT ROSTER -->"

# Adapter-owned isolation & protocol facts (code-verified; NEVER asserted by JSON).
ADAPTER_CAPABILITIES: Dict[str, Dict[str, Any]] = {
    "pi": {
        "no_tools_ok": True,
        "readonly_verified": True,
        "stateful_resume": True,
        "stream_parser": "pi",
        "supports_system_prompt": True,
    },
    "omp": {
        "no_tools_ok": True,
        "readonly_verified": True,
        "stateful_resume": True,
        "stream_parser": "omp",
        "supports_system_prompt": True,
    },
    "claude": {
        "no_tools_ok": True,
        "readonly_verified": True,
        "stateful_resume": True,
        "stream_parser": "claude",
        "supports_system_prompt": True,
    },
    "muse": {
        "no_tools_ok": True,
        "readonly_verified": True,
        "stateful_resume": True,
        "stream_parser": "muse",
        "supports_system_prompt": False,
    },
    "agy": {
        "no_tools_ok": True,
        "readonly_verified": True,
        "stateful_resume": True,
        "stream_parser": "agy",
        "supports_system_prompt": False,
    },
    "codex": {
        "no_tools_ok": False,
        "readonly_verified": True,
        "stateful_resume": False,
        "stream_parser": "codex",
        "supports_system_prompt": False,
    },
    "grok": {
        "no_tools_ok": True,
        "readonly_verified": True,
        "stateful_resume": False,
        "stream_parser": "generic",
        "supports_system_prompt": False,
    },
    "kimi-cli": {
        "no_tools_ok": False,
        "readonly_verified": False,
        "stateful_resume": False,
        "stream_parser": "generic",
        "supports_system_prompt": False,
    },
}

# Logical pool -> canonical gate backend token (keeps `/gate only pi|omp|gpt|kimi|claude|muse` compatible).
POOL_TO_GATE_BACKEND: Dict[str, str] = {
    "gpt-pi": "pi",
    "gpt-omp": "omp",
    "kimi": "kimi",
    "claude": "claude",
    "muse": "muse",
    "codex": "codex",
    "grok": "grok",
    "agy": "agy",
    "agy-3p": "agy-3p",
}

PRESET_ALIASES: Dict[str, str] = {
    "quick": "quick",
    "ephemeral": "ephemeral",
    "oneshot": "ephemeral",
    "one-shot": "ephemeral",
    "engineering": "engineering",
    "eng": "engineering",
}


class RegistryError(ValueError):
    """Validation or resolution error with clear human-readable diagnostics."""


def _import_english_gate():
    if SCRIPT_DIR not in sys.path:
        sys.path.insert(0, SCRIPT_DIR)
    try:
        import importlib.util
        gate_path = os.path.join(SCRIPT_DIR, "fleet-gate.py")
        if not os.path.isfile(gate_path):
            gate_path = os.path.join(SCRIPT_DIR, "english-gate.py")
        if not os.path.isfile(gate_path):
            return None
        spec = importlib.util.spec_from_file_location("agy_fleet_gate", gate_path)
        if spec is None or spec.loader is None:
            return None
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    except Exception:
        return None


def normalize_model_identity(model: str, adapter: str = "") -> str:
    """Canonical model identity; preserve provider prefixes and exact versions.

    Adapter is reserved for adapter-specific normalization, not provider inference:
    an unqualified model must never silently alias a provider-qualified identity.
    """
    return "/".join(part.strip().lower() for part in str(model or "").strip().split("/"))


def pool_to_gate_backend(pool: str) -> str:
    p = (pool or "").strip().lower()
    if p in POOL_TO_GATE_BACKEND:
        return POOL_TO_GATE_BACKEND[p]
    return p


def pool_to_display_backend(pool: str, adapter: str) -> str:
    p = (pool or "").strip().lower()
    if p == "gpt-pi":
        return "pi"
    if p == "gpt-omp":
        return "omp"
    if p:
        return p
    return adapter


def load_registry(path: str = DEFAULT_REGISTRY_PATH) -> Dict[str, Any]:
    if not os.path.isfile(path) and path == DEFAULT_REGISTRY_PATH and not os.environ.get("AGY_AGENTS_REGISTRY"):
        path = _config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True)
    if not os.path.isfile(path):
        raise RegistryError(f"Agent registry not found: {path}")
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception as exc:
        raise RegistryError(f"Failed to parse agent registry '{path}': {exc}") from exc
    if not isinstance(data, dict):
        raise RegistryError("Agent registry root must be a JSON object")
    return data


def save_registry(data: Dict[str, Any], path: str = DEFAULT_REGISTRY_PATH) -> None:
    parent = os.path.dirname(os.path.realpath(path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".agents.", suffix=".tmp", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False, allow_nan=False)
            f.write("\n")
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def validate_registry(data: Dict[str, Any], *, check_english: bool = True) -> List[str]:
    errors: List[str] = []
    if data.get("version") != 1:
        errors.append("version must be 1")

    routes = data.get("routes")
    if not isinstance(routes, dict) or not routes:
        errors.append("routes must be a non-empty object")
        routes = {}
    else:
        for rname, rcfg in routes.items():
            if not isinstance(rcfg, dict):
                errors.append(f"route '{rname}' must be an object")
                continue
            adapter = rcfg.get("adapter")
            if adapter not in ADAPTER_CAPABILITIES:
                errors.append(
                    f"route '{rname}' uses unknown adapter '{adapter}' "
                    f"(known: {', '.join(sorted(ADAPTER_CAPABILITIES))})"
                )
            cmd = rcfg.get("command")
            if not isinstance(cmd, list) or not cmd or not all(isinstance(x, str) and x for x in cmd):
                errors.append(f"route '{rname}' command must be a non-empty list of strings")

    agents = data.get("agents")
    if not isinstance(agents, dict) or not agents:
        errors.append("agents must be a non-empty object")
        agents = {}

    gate_mod = _import_english_gate() if check_english else None
    if check_english and gate_mod is None:
        errors.append("fleet-gate.py not found; fail-closed validation cannot verify English descriptions")

    for aid, acfg in agents.items():
        if not isinstance(acfg, dict):
            errors.append(f"agent '{aid}' must be an object")
            continue
        route = acfg.get("route")
        if route not in routes:
            errors.append(f"agent '{aid}' references unknown route '{route}'")
        pool = acfg.get("pool")
        if not isinstance(pool, str) or not pool.strip():
            errors.append(f"agent '{aid}' must declare a non-empty pool")
        model = acfg.get("model")
        if not isinstance(model, str):
            errors.append(f"agent '{aid}' model must be a string")
        levels = acfg.get("thinking_levels")
        if not isinstance(levels, list) or not all(isinstance(x, str) for x in levels):
            errors.append(f"agent '{aid}' thinking_levels must be a list of strings")
            levels = []
        dth = acfg.get("default_thinking", "")
        if dth and levels and dth not in levels:
            errors.append(f"agent '{aid}' default_thinking '{dth}' is not in thinking_levels {levels}")
        fth = acfg.get("fast_thinking", "")
        if fth and levels and fth not in levels:
            errors.append(f"agent '{aid}' fast_thinking '{fth}' is not in thinking_levels {levels}")
        bw = acfg.get("burn_weight")
        if bw is not None and (not isinstance(bw, (int, float)) or isinstance(bw, bool) or not math.isfinite(bw) or bw <= 0):
            errors.append(f"agent '{aid}' burn_weight must be a positive finite number")
        desc = acfg.get("description")
        if not isinstance(desc, str) or not desc.strip():
            errors.append(f"agent '{aid}' must have a non-empty English description")
        elif gate_mod is not None:
            err = gate_mod.check_text(desc, check_boilerplate=True)
            if err:
                errors.append(f"agent '{aid}' description failed English gate: {err}")

    aliases = data.get("aliases")
    if aliases is not None:
        if not isinstance(aliases, dict):
            errors.append("aliases must be an object")
        else:
            for al, target in aliases.items():
                if target not in agents:
                    errors.append(f"alias '{al}' points to unknown agent '{target}'")

    order = data.get("roster_order")
    if order is not None:
        if not isinstance(order, list) or not all(isinstance(x, str) for x in order):
            errors.append("roster_order must be a list of agent ids")
        else:
            for item in order:
                if item not in agents:
                    errors.append(f"roster_order entry '{item}' is not in agents")

    return errors


def build_prompt_clause(preset: Optional[str], write_mode: bool, agent_id: str) -> str:
    """Compose clean, natural-English runtime instructions without rigid boilerplate."""
    parts = [
        "You are a delegated worker invoked headlessly by agy.",
        "Do not call agy back or invoke nested external agents.",
        "Put any temporary or scratch files strictly inside $AGY_SCRATCH (never bare /tmp or the workspace) so they stay permitted and auto-clean on exit.",
    ]
    if not write_mode:
        parts.append("Read-only mode: inspect files only; do not modify files or run mutating commands.")
    if preset == "quick":
        parts.append("Keep the response concise and grounded in targeted reads; avoid broad repo exploration.")
    elif write_mode and (preset == "engineering" or agent_id == "sonnet"):
        parts.append(
            "Scope edits to the target files and objective in the prompt. "
            "You may read direct dependencies when needed to verify contracts, "
            "but avoid open-ended exploration or speculative refactoring. "
            "Stop once the acceptance check passes."
        )
    elif agent_id == "sonnet":
        parts.append(
            "Focus on the target files and objective; read direct dependencies when needed to verify contracts, "
            "and avoid open-ended repo wandering."
        )
    if agent_id in ("astra", "omp-gpt-6-astra") or (not write_mode and "astra" in agent_id):
        parts.append(
            "Calibrate findings to a single-user local CLI threat model (do not invent multi-tenant or hostile-caller "
            "defenses that hurt normal local ergonomics), and avoid repetitive sha256 or throwaway smoke-test loops "
            "— run targeted checks once and report actionable findings concisely."
        )
    return " ".join(parts)


def _find_agent_by_model(
    data: Dict[str, Any],
    model: str,
    preferred_route: Optional[str] = None,
) -> Optional[Tuple[str, Dict[str, Any]]]:
    agents = data.get("agents") or {}
    m_low = model.strip().lower()
    m_base = m_low
    for suffix in ("-low", "-medium", "-high", "-xhigh"):
        if m_base.endswith(suffix):
            m_base = m_base[: -len(suffix)]
            break
    exact_matches: List[Tuple[str, Dict[str, Any]]] = []
    base_matches: List[Tuple[str, Dict[str, Any]]] = []
    for aid, acfg in agents.items():
        am = str(acfg.get("model") or "").strip().lower()
        if am == m_low:
            exact_matches.append((aid, acfg))
        elif m_base != m_low and am == m_base and acfg.get("route") == "agy":
            base_matches.append((aid, acfg))
    for matches in (exact_matches, base_matches):
        if preferred_route:
            for aid, acfg in matches:
                if acfg.get("route") == preferred_route:
                    return (aid, acfg)
        if matches:
            return matches[0]
    return None


def _lookup_agent(
    data: Dict[str, Any],
    spec: str,
    *,
    model_override: Optional[str] = None,
    kimi_route: str = "pi",
    gpt_primary: str = "pi",
) -> Tuple[str, str, Dict[str, Any], str]:
    """Return (agent_id, route_name, agent_cfg, effective_model).

    Never allows a raw -m override on a multi-pool route (like pi) to silently inherit
    another pool's identity (e.g. kimi-coding/* always maps to kimi pool, never gpt-pi).
    """
    routes = data.get("routes") or {}
    agents = data.get("agents") or {}
    aliases = data.get("aliases") or {}

    raw_spec = spec.strip()
    low = raw_spec.lower()

    # Dynamic GPT primary resolution (`gpt` / `gpt:<alias>` — restricted to GPT-pool agents).
    if low == "gpt" or low.startswith("gpt:"):
        sub = low.split(":", 1)[1] if ":" in low else "sol"
        cand_id = sub if sub in agents else aliases.get(sub) or aliases.get(f"pi:{sub}")
        if not cand_id or cand_id not in agents or agents[cand_id].get("pool") not in ("gpt-pi", "gpt-omp"):
            raise RegistryError(f"'{raw_spec}' is not a GPT-pool agent (use the agent's own name or pool prefix).")
        low = f"{gpt_primary}:{sub}"

    # Optional kimi-cli secondary route override (applies to kimi, k3*, k3.1* as well).
    kimi_targets = {"kimi", "k3", "k3-256k", "k3.1", "k3.1-hs"}
    if kimi_route == "cli" and (low in kimi_targets or low.startswith("kimi:")):
        if model_override:
            sub_model = model_override
        elif low in agents and agents[low].get("pool") == "kimi":
            sub_model = str(agents[low].get("model") or "")
        elif ":" in raw_spec:
            aliased = aliases.get(low)
            sub_model = str(agents[aliased].get("model") or "") if aliased in agents else raw_spec.split(":", 1)[1]
        else:
            sub_model = str((agents.get("k3") or {}).get("model") or "")
        if sub_model.startswith("kimi-coding/"):
            sub_model = sub_model.split("/", 1)[1]
        return (
            "kimi-cli",
            "kimi-cli",
            {
                "route": "kimi-cli",
                "model": sub_model,
                "pool": "kimi",
                "thinking_levels": [],
                "default_thinking": "",
                "fast_thinking": "",
                "burn_weight": 1.0,
                "description": "Kimi Code CLI secondary route.",
            },
            sub_model,
        )

    agent_id: Optional[str] = None
    route_override: Optional[str] = None
    explicit_inline_model: Optional[str] = None

    if low in agents:
        agent_id = low
    elif low in aliases:
        agent_id = aliases[low]
    elif ":" in low:
        r_part, m_part = low.split(":", 1)
        if r_part in routes:
            route_override = r_part
            if m_part in agents:
                agent_id = m_part
            elif m_part in aliases:
                agent_id = aliases[m_part]
            else:
                # Could be `<route>:<raw-model-id>` like `claude:claude-opus-5-5` or `agy:gemini-4-carbon-medium`
                inline_raw = raw_spec.split(":", 1)[1]
                found = _find_agent_by_model(data, inline_raw, preferred_route=r_part)
                if found:
                    agent_id = found[0]
                    explicit_inline_model = inline_raw
                else:
                    explicit_inline_model = inline_raw

    # Check if raw `-m` model override points to a different registered agent (e.g., `pi -m kimi-coding/k3`).
    base_agent_route = agents[agent_id]["route"] if agent_id in agents else None
    is_omp_intent = route_override == "omp" or low == "omp" or base_agent_route == "omp"
    eff_model_override = model_override or explicit_inline_model
    if eff_model_override:
        found = _find_agent_by_model(data, eff_model_override, preferred_route=route_override or base_agent_route)
        if found:
            matched_id, matched_cfg = found
            # Preserve explicit omp route for omp / omp-sol / omp:sol with GPT models
            if is_omp_intent and matched_cfg.get("pool") in ("gpt-pi", "gpt-omp"):
                acfg = dict(matched_cfg)
                acfg["route"] = "omp"
                acfg["pool"] = "gpt-omp"
                return (matched_id, "omp", acfg, eff_model_override)
            # If caller ran `pi -m kimi-coding/k3`, switch cleanly to the matched kimi agent & pool!
            return (matched_id, matched_cfg["route"], dict(matched_cfg), eff_model_override)

        # Bare kimi short model like `kimi -m k3` or `kimi -m k3.1-pro`
        if low == "kimi":
            short_key = f"kimi:{eff_model_override.lower()}"
            if short_key in aliases:
                aid = aliases[short_key]
                acfg = dict(agents[aid])
                return (aid, acfg["route"], acfg, acfg["model"])

        # Unregistered raw `-m`: never allow `pi` to silently inherit GPT's pool for non-GPT models!
        base_route = route_override or (agents[agent_id]["route"] if agent_id else (low if low in routes else None))
        if base_route is None:
            raise RegistryError(f"Unknown agent or route '{spec}'")

        if base_route == "pi":
            if eff_model_override.startswith("kimi-coding/"):
                return (
                    f"kimi:{eff_model_override}",
                    "pi",
                    {
                        "route": "pi",
                        "model": eff_model_override,
                        "pool": "kimi",
                        "thinking_levels": ["low", "high", "max"],
                        "default_thinking": "high",
                        "fast_thinking": "low",
                        "burn_weight": 1.0,
                    },
                    eff_model_override,
                )
            if eff_model_override.startswith("openai-codex/"):
                return (
                    agent_id or "sol",
                    "pi",
                    {
                        "route": "pi",
                        "model": eff_model_override,
                        "pool": "gpt-pi",
                        "thinking_levels": ["off", "minimal", "low", "medium", "high", "xhigh", "max"],
                        "default_thinking": "xhigh",
                        "fast_thinking": "low",
                        "burn_weight": 1.5,
                    },
                    eff_model_override,
                )
            raise RegistryError(
                f"Unregistered model '{eff_model_override}' on multi-pool route 'pi': "
                "register it in agents.json (AGY_AGENTS_REGISTRY) so its quota pool is explicit "
                "(never inheriting GPT's pool automatically)."
            )

        if agent_id is not None:
            acfg = dict(agents[agent_id])
            if route_override:
                acfg["route"] = route_override
                if route_override == "omp" and acfg.get("pool") == "gpt-pi":
                    acfg["pool"] = "gpt-omp"
            if acfg.get("route") == "agy":
                acfg["pool"] = "agy-3p" if eff_model_override.strip().lower().startswith("claude-") else "agy"
            return (agent_id, acfg["route"], acfg, eff_model_override)

        # Single-pool routes (claude, muse, omp, codex, grok) + dual-pool agy allow explicit raw model override
        if base_route == "agy":
            inferred_pool = "agy-3p" if eff_model_override.strip().lower().startswith("claude-") else "agy"
        elif base_route == "omp":
            inferred_pool = "gpt-omp"
        else:
            inferred_pool = base_route
        return (
            f"{base_route}:{eff_model_override}",
            base_route,
            {
                "route": base_route,
                "model": eff_model_override,
                "pool": inferred_pool,
                "thinking_levels": [],
                "default_thinking": "",
                "fast_thinking": "",
                "burn_weight": 1.0,
            },
            eff_model_override,
        )

    if agent_id is None:
        raise RegistryError(
            f"Unknown agent or alias '{spec}'. Run `agent-registry.py list` to see registered workers."
        )

    acfg = dict(agents[agent_id])
    route_name = route_override or acfg["route"]
    if route_override == "omp" and acfg.get("pool") == "gpt-pi":
        acfg["pool"] = "gpt-omp"
    return (agent_id, route_name, acfg, acfg.get("model") or "")


def resolve_invocation(
    data: Dict[str, Any],
    spec: str,
    *,
    model_override: Optional[str] = None,
    thinking_override: Optional[str] = None,
    preset: Optional[str] = None,
    explicit_write: bool = False,
    explicit_readonly: bool = False,
    session_dir: Optional[str] = None,
    explicit_stateless: bool = False,
    allow_unverified_readonly: bool = False,
    timeout_override: Optional[int] = None,
    kimi_route: str = "pi",
    gpt_primary: str = "pi",
) -> Dict[str, Any]:
    """Resolve effective execution plan with strict precedence and invariant validation.

    Precedence (lowest -> highest):
      runtime defaults -> agent defaults -> selected preset -> explicit flags -> invariant checks
    """
    if explicit_write and explicit_readonly:
        raise RegistryError("Conflicting options: --write and --read-only cannot be combined")
    if session_dir and explicit_stateless:
        raise RegistryError("Conflicting options: -s/--session and --stateless cannot be combined")

    canon_preset: Optional[str] = None
    if preset:
        canon_preset = PRESET_ALIASES.get(preset.strip().lower())
        if not canon_preset:
            raise RegistryError(
                f"Unknown preset '{preset}' (supported: quick, ephemeral, engineering|eng)"
            )

    agent_id, route_name, acfg, eff_model = _lookup_agent(
        data,
        spec,
        model_override=model_override,
        kimi_route=kimi_route,
        gpt_primary=gpt_primary,
    )
    routes = data.get("routes") or {}
    rcfg = routes.get(route_name)
    if not isinstance(rcfg, dict):
        raise RegistryError(f"Route '{route_name}' is not defined in agents.json")

    adapter = rcfg["adapter"]
    caps = ADAPTER_CAPABILITIES.get(adapter)
    if not caps:
        raise RegistryError(f"Adapter '{adapter}' has no verified capability entry")

    # Normalize explicit AGY effort suffixes (e.g., gemini-4-carbon-medium -> base + medium)
    # before applying defaults/overrides so wire ID composition and ledger telemetry stay consistent.
    model_suffix_thinking = ""
    if adapter == "agy" and eff_model:
        low_m = eff_model.strip().lower()
        for suffix in ("-low", "-medium", "-high", "-xhigh"):
            if low_m.endswith(suffix):
                eff_model = eff_model.strip()[: -len(suffix)]
                model_suffix_thinking = suffix[1:]
                break

    # 1. Runtime defaults
    eff_timeout = 600
    eff_write = False
    require_session = False

    # 2. Agent defaults
    eff_thinking = str(acfg.get("default_thinking") or "")

    # 3. Selected preset
    if canon_preset == "quick":
        eff_thinking = str(acfg.get("fast_thinking") or ("low" if acfg.get("thinking_levels") else ""))
        eff_timeout = 90
        eff_write = False
    elif canon_preset == "ephemeral":
        eff_timeout = 300
        eff_write = False
    elif canon_preset == "engineering":
        eff_timeout = 600
        eff_write = True
        require_session = True

    # 4. Explicit invocation flags (explicit --thinking wins over suffixed model effort)
    if thinking_override is not None and thinking_override != "":
        eff_thinking = thinking_override.strip().lower()
    elif model_suffix_thinking:
        eff_thinking = model_suffix_thinking
    if timeout_override is not None:
        if timeout_override <= 0:
            raise RegistryError(f"Timeout must be positive (got {timeout_override})")
        eff_timeout = timeout_override
    if explicit_write:
        eff_write = True
    elif explicit_readonly:
        eff_write = False
    if explicit_stateless:
        require_session = False

    # 5. Invariant validation
    levels = [str(x).lower() for x in (acfg.get("thinking_levels") or [])]
    if thinking_override is not None and thinking_override != "":
        if not levels:
            raise RegistryError(
                f"Agent '{agent_id}' (adapter '{adapter}') does not support --thinking overrides."
            )
        if eff_thinking.lower() not in levels:
            raise RegistryError(
                f"Unsupported thinking level '{eff_thinking}' for agent '{agent_id}' "
                f"(model '{eff_model}'); supported levels: {', '.join(levels)}"
            )
    elif eff_thinking and levels and eff_thinking.lower() not in levels:
        raise RegistryError(
            f"Unsupported thinking level '{eff_thinking}' for agent '{agent_id}' "
            f"(model '{eff_model}'); supported levels: {', '.join(levels)}"
        )

    if require_session and not session_dir:
        raise RegistryError(
            "The 'engineering' preset requires a reusable session (-s /tmp/agy-del-<topic>-<role>). "
            "Pass -s DIR for multi-turn continuity, or pass --stateless explicitly for an authorized one-shot writer."
        )

    if session_dir and not caps["stateful_resume"]:
        raise RegistryError(
            f"Adapter '{adapter}' (agent '{agent_id}') does not support stateful -s STATE_DIR resume."
        )

    if not eff_write and not caps["readonly_verified"] and not allow_unverified_readonly:
        raise RegistryError(
            f"Adapter '{adapter}' (agent '{agent_id}') has no verified read-only sandbox. "
            "Refusing unverified read-only run by default; use a verified read-only worker (e.g. sol/k3/spark/opus), "
            "pass --write if authorized, "
            "or pass --allow-unverified-readonly explicitly."
        )

    pool = str(acfg.get("pool") or adapter)
    gate_backend = pool_to_gate_backend(pool)
    display_backend = pool_to_display_backend(pool, adapter)
    prompt_clause = build_prompt_clause(canon_preset, eff_write, agent_id)

    return {
        "agent_id": agent_id,
        "route": route_name,
        "adapter": adapter,
        "command": list(rcfg.get("command") or [adapter]),
        "model": eff_model,
        "pool": pool,
        "gate_backend": gate_backend,
        "display_backend": display_backend,
        "stream_parser": caps["stream_parser"],
        "thinking": eff_thinking,
        "timeout": eff_timeout,
        "mode": "write" if eff_write else "read-only",
        "write": eff_write,
        "preset": canon_preset or "",
        "readonly_verified": bool(caps["readonly_verified"]),
        "stateful_resume": bool(caps["stateful_resume"]),
        "supports_system_prompt": bool(caps["supports_system_prompt"]),
        "burn_weight": acfg.get("burn_weight", 1.0),
        "prompt_clause": prompt_clause,
    }


def render_roster_markdown(data: Dict[str, Any]) -> str:
    """Render a deterministic, natural-English starting-point roster for plugin rules."""
    agents = data.get("agents") or {}
    order = data.get("roster_order") or list(agents.keys())
    lines: List[str] = [
        ROSTER_BEGIN,
        "Launcher: `yf` (default CLI symlink; `aw` is the backward-compatible alias) dispatches workers from the agy-fleet agent registry. Inspect workers with `/fleet agents` or `yf list`, budgets with `/fleet budget` or `yf budget --brief`, and live progress with `/fleet workers`.",
        '`yf <agent> "<short label>" [--quick|--ephemeral|--eng] --role <role> [--specialty <spec>] [-s STATE_DIR] [-C DIR] [--thinking LEVEL] [-t SEC] [--write|--read-only] [--stateless] -- "<natural English brief>"`',
        "",
        "Available workers (starting points, not rigid routing rules):",
    ]
    seen = set()
    for aid in order:
        if aid not in agents or aid in seen:
            continue
        seen.add(aid)
        acfg = agents[aid]
        pool = acfg.get("pool", "")
        dth = acfg.get("default_thinking") or "default"
        desc = str(acfg.get("description") or "").strip()
        lines.append(f"- `{aid}` (pool `{pool}`, default `{dth}`): {desc}")

    extras = [k for k in agents if k not in seen]
    if extras:
        extra_s = ", ".join(f"`{k}`" for k in extras)
        lines.append(f"- Also available via `yf list` (or `aw list`): {extra_s}. Users can add their own local agents to `agents.json` and run `scripts/agent-registry.py sync-rules` to refresh this marked roster block.")

    lines.extend([
        "",
        "- **Orchestrator freedom & composable presets:** Pick workers, supported thinking levels, timeouts, and session modes to fit the task; combine independent workers in parallel when useful. Optional presets (`--quick`: fast low-thinking read-only `90s`, no session required; `--ephemeral`: default-thinking read-only `300s`, no session required; `--eng`: default-thinking write `600s`, requires `-s DIR`) can be overridden per call with explicit flags (`--thinking`, `-t`, `--read-only`, `--write`, `--stateless`, `-s`). Unsupported thinking levels fail fast.",
        "- **Hard launcher guardrails & hygiene:** Adapter-verified read-only isolation (unverified adapters like `kimi-cli` reject read-only runs unless `--allow-unverified-readonly` is passed), anti-recursion, `$AGY_SCRATCH`, git untracked-delta cleanup, and active `/fleet only` pool checks are enforced by the launcher. Natural-English prompt validation is optional (`/fleet gate on|off`).",
        ROSTER_END,
    ])
    return "\n".join(lines)


def sync_gemini_md(
    data: Dict[str, Any],
    gemini_md_path: str = DEFAULT_RULES_MD,
    *,
    dry_run: bool = False,
) -> Tuple[bool, int, str]:
    """Sync the marked roster block in plugin rules (legacy API name retained)."""
    errs = validate_registry(data, check_english=True)
    if errs:
        raise RegistryError("Registry validation failed:\n- " + "\n- ".join(errs))

    if not os.path.isfile(gemini_md_path):
        raise RegistryError(f"Rules file not found: {gemini_md_path}")

    with open(gemini_md_path, "r", encoding="utf-8") as f:
        original = f.read()

    b_idx = original.find(ROSTER_BEGIN)
    e_idx = original.find(ROSTER_END)
    if b_idx == -1 or e_idx == -1 or e_idx < b_idx:
        raise RegistryError(
            f"Missing '{ROSTER_BEGIN}' / '{ROSTER_END}' markers in {gemini_md_path}"
        )

    block = render_roster_markdown(data)
    gate_mod = _import_english_gate()
    if gate_mod is None:
        raise RegistryError("fleet-gate.py not found; refusing to sync rules unvalidated")
    g_err = gate_mod.check_text(block, check_boilerplate=True)
    if g_err:
        raise RegistryError(f"Rendered roster failed English gate: {g_err}")

    updated = original[:b_idx] + block + original[e_idx + len(ROSTER_END):]
    new_bytes = len(updated.encode("utf-8"))
    if new_bytes > GEMINI_MD_MAX_BYTES:
        raise RegistryError(
            f"Updated rules file would be {new_bytes} bytes (exceeds {GEMINI_MD_MAX_BYTES} byte cap)"
        )

    changed = updated != original
    if changed and not dry_run:
        parent = os.path.dirname(os.path.realpath(gemini_md_path))
        fd, tmp = tempfile.mkstemp(prefix=".fleet-rules.", suffix=".tmp", dir=parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(updated)
            os.replace(tmp, gemini_md_path)
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
    return (changed, new_bytes, block)


def format_shell_exports(resolved: Dict[str, Any]) -> str:
    pairs = {
        "REG_AGENT_ID": resolved["agent_id"],
        "REG_ROUTE": resolved["route"],
        "REG_ADAPTER": resolved["adapter"],
        "REG_CMD_BIN": resolved["command"][0],
        "REG_MODEL": resolved["model"],
        "REG_POOL": resolved["pool"],
        "REG_GATE_BACKEND": resolved["gate_backend"],
        "REG_DISPLAY_BACKEND": resolved["display_backend"],
        "REG_STREAM_PARSER": resolved["stream_parser"],
        "REG_THINKING": resolved["thinking"],
        "REG_TIMEOUT": str(resolved["timeout"]),
        "REG_MODE": resolved["mode"],
        "REG_WRITE": "1" if resolved["write"] else "0",
        "REG_PRESET": resolved["preset"],
        "REG_READONLY_VERIFIED": "1" if resolved["readonly_verified"] else "0",
        "REG_STATEFUL_RESUME": "1" if resolved["stateful_resume"] else "0",
        "REG_SUPPORTS_SYS_PROMPT": "1" if resolved["supports_system_prompt"] else "0",
        "REG_PROMPT_CLAUSE": resolved["prompt_clause"],
    }
    return "\n".join(f"{k}={shlex.quote(v)}" for k, v in pairs.items()) + "\n"


def format_list_table(data: Dict[str, Any]) -> str:
    routes = data.get("routes") or {}
    agents = data.get("agents") or {}
    aliases = data.get("aliases") or {}
    by_target: Dict[str, List[str]] = {}
    for al, tgt in aliases.items():
        by_target.setdefault(tgt, []).append(al)
    order: List[str] = []
    for k in list(data.get("roster_order") or []) + list(agents.keys()):
        if k in agents and k not in order:
            order.append(k)
    header = f"{'ID':<10} {'POOL':<8} {'ROUTE':<8} {'DEF/FAST':<11} {'WT':>4} {'RO/S':<5} {'MODEL':<30} ALIASES"
    lines = [header, "-" * len(header)]
    for aid in order:
        acfg = agents[aid]
        rname = acfg.get("route", "")
        adapter = (routes.get(rname) or {}).get("adapter", rname)
        caps = ADAPTER_CAPABILITIES.get(adapter, {})
        ro = "Y" if caps.get("readonly_verified") else "N"
        st = "Y" if caps.get("stateful_resume") else "N"
        th = f"{acfg.get('default_thinking') or '-'}/{acfg.get('fast_thinking') or '-'}"
        bw = acfg.get("burn_weight", 1.0)
        al_s = ", ".join(sorted(by_target.get(aid, []))[:4])
        lines.append(
            f"{aid:<10} {acfg.get('pool',''):<8} {rname:<8} {th:<11} {bw:>4.1f} {ro}/{st:<3} {(acfg.get('model') or '(default)'):<30} {al_s}"
        )
    return "\n".join(lines)


def run_self_tests() -> int:
    from unittest.mock import patch

    tests: List[Tuple[str, bool]] = []
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td, \
            patch.dict(globals(), {"PLUGIN_ROOT": os.path.realpath(td)}), \
            patch.dict(os.environ, {"HOME": td, "USERPROFILE": td, "PLUGIN_DATA": os.path.join(td, "plugin-data"),
                                    "PLUGIN_ROOT": td}, clear=True):
        marker_path = os.path.join(td, ".agy-fleet-install.json")
        for dirname in ("custom-config", "plugin-data"):
            os.makedirs(os.path.join(td, dirname))
            with open(os.path.join(td, dirname, "agents.json"), "w", encoding="utf-8") as stream:
                json.dump({}, stream)
        with open(marker_path, "w", encoding="utf-8") as stream:
            json.dump({"config_dir": "  ~/custom-config  "}, stream)
        tests.append(("install marker config_dir overrides PLUGIN_DATA for direct hooks",
                      _config_path("agents.json", "AGY_AGENTS_REGISTRY")
                      == os.path.realpath(os.path.join(td, "custom-config", "agents.json"))))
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

    data = load_registry(os.path.join(PLUGIN_ROOT, "defaults", "agents.example.json"))

    # 1. Bundled registry validates cleanly (including English gate)
    errs = validate_registry(data, check_english=True)
    tests.append(("default agents.json validates cleanly including English gate", errs == []))

    agy_data = json.loads(json.dumps(data))
    agy_data["routes"]["agy"] = {"adapter": "agy", "command": ["agy"]}
    agy_data["agents"]["carbon"] = dict(data["agents"]["sol"], route="agy", pool="agy", model="gemini-4-carbon")
    agy_plan = resolve_invocation(agy_data, "carbon", session_dir="/tmp/agy-registry-test")
    tests.append((
        "agy adapter supports verified read-only, stateful resume and its stream parser without system prompts",
        agy_plan["readonly_verified"] is True and agy_plan["stateful_resume"] is True
        and agy_plan["stream_parser"] == "agy" and agy_plan["supports_system_prompt"] is False,
    ))
    tests.append(("agy quota pools retain independent gate backend tokens",
                  pool_to_gate_backend(" AGY ") == "agy" and pool_to_gate_backend(" AGY-3P ") == "agy-3p"))
    tests.append((
        "model identities normalize case and surrounding whitespace without merging providers or upgrades",
        normalize_model_identity(" OpenAI-Codex / GPT-6.3-Astra ", "pi") == "openai-codex/gpt-6.3-astra"
        and normalize_model_identity(" GEMINI-4-CARBON ", "agy") == "gemini-4-carbon"
        and normalize_model_identity(" \t ") == ""
        and normalize_model_identity("openai-codex/gpt-6-astra") != normalize_model_identity("openai-codex/gpt-6.3-astra")
        and normalize_model_identity("provider-a/model") != normalize_model_identity("provider-b/model")
        and normalize_model_identity("model", "pi") != normalize_model_identity("openai-codex/model", "pi"),
    ))

    # 2. Kimi default resolves to k3 xhigh via pi adapter with pool=kimi, display=kimi, parser=pi
    rk = resolve_invocation(data, "kimi")
    tests.append((
        "kimi resolves to k3/xhigh via pi adapter with kimi pool & display",
        rk["agent_id"] == "k3" and rk["adapter"] == "pi" and rk["model"] == "kimi-coding/k3"
        and rk["thinking"] == "xhigh" and rk["pool"] == "kimi" and rk["gate_backend"] == "kimi"
        and rk["display_backend"] == "kimi" and rk["stream_parser"] == "pi",
    ))

    # 3. pi -m kimi-coding/k3.1-pro resolves to kimi pool (never gpt-pi)
    rk2 = resolve_invocation(data, "pi", model_override="kimi-coding/k3.1-pro")
    tests.append((
        "pi -m kimi-coding/k3.1-pro maps to kimi pool, not gpt-pi",
        rk2["agent_id"] == "k3.1" and rk2["pool"] == "kimi" and rk2["gate_backend"] == "kimi",
    ))

    # 4. Unregistered model on multi-pool pi fails clearly instead of inheriting GPT pool
    unreg_err = False
    try:
        resolve_invocation(data, "pi", model_override="vendor-x/unknown-model")
    except RegistryError:
        unreg_err = True
    tests.append(("unregistered model on multi-pool pi fails closed", unreg_err))

    # 5. Unsupported thinking level fails fast (muse ultra, astra xhigh)
    ultra_blocked = False
    astra_xhigh_blocked = False
    try:
        resolve_invocation(data, "muse:spark", thinking_override="ultra")
    except RegistryError:
        ultra_blocked = True
    astra_max_blocked = False
    try:
        resolve_invocation(data, "pi:astra", thinking_override="max")
    except RegistryError:
        astra_max_blocked = True
    astra_xhigh_ok = resolve_invocation(data, "pi:astra", thinking_override="xhigh")["thinking"] == "xhigh"
    tests.append(("unsupported thinking levels (muse ultra, astra max) fail fast while astra xhigh resolves",
                  ultra_blocked and astra_max_blocked and astra_xhigh_ok))

    # 6. Composable preset precedence: quick -> low/90s/read-only, overrideable by explicit flags
    rq1 = resolve_invocation(data, "kimi:k3", preset="quick")
    rq2 = resolve_invocation(data, "kimi:k3", preset="quick", thinking_override="high", timeout_override=240, session_dir="/tmp/s1")
    tests.append((
        "quick preset defaults to low/90s/ro and allows explicit thinking/timeout/session overrides",
        rq1["thinking"] == "low" and rq1["timeout"] == 90 and rq1["mode"] == "read-only"
        and rq2["thinking"] == "high" and rq2["timeout"] == 240 and rq2["mode"] == "read-only",
    ))

    # 7. engineering preset requires -s unless --stateless; --read-only flips to iterative review
    eng_needs_s = False
    try:
        resolve_invocation(data, "sol", preset="engineering")
    except RegistryError:
        eng_needs_s = True
    eng_ro = resolve_invocation(data, "sol", preset="engineering", explicit_readonly=True, session_dir="/tmp/s2")
    eng_stateless = resolve_invocation(data, "sol", preset="engineering", explicit_stateless=True)
    tests.append((
        "engineering requires -s unless --stateless; --read-only flips to read-only review",
        eng_needs_s and eng_ro["mode"] == "read-only" and eng_stateless["mode"] == "write",
    ))

    # 8. Verified read-only omp resolves cleanly; unverified kimi-cli still fails closed unless opted in
    omp_ro = resolve_invocation(data, "omp")
    omp_model_keeps_route = resolve_invocation(data, "omp-sol", model_override="openai-codex/gpt-6-astra", explicit_write=True)
    tests.append((
        "omp resolves verified read-only cleanly; omp-sol -m preserves omp route",
        omp_ro["adapter"] == "omp" and omp_ro["route"] == "omp" and omp_ro["pool"] == "gpt-omp"
        and omp_ro["mode"] == "read-only" and omp_ro["readonly_verified"] is True
        and omp_model_keeps_route["route"] == "omp" and omp_model_keeps_route["pool"] == "gpt-omp",
    ))
    kimi_cli_ro_blocked = False
    try:
        resolve_invocation(data, "kimi", kimi_route="cli")
    except RegistryError:
        kimi_cli_ro_blocked = True
    kimi_cli_ro_optin = resolve_invocation(data, "kimi", kimi_route="cli", allow_unverified_readonly=True)
    tests.append((
        "unverified read-only adapter (kimi-cli) fails closed unless opted in",
        kimi_cli_ro_blocked and kimi_cli_ro_optin["adapter"] == "kimi-cli"
        and kimi_cli_ro_optin["readonly_verified"] is False,
    ))

    # 8b. Contradictory prompt clause absent on --eng --read-only; codex --thinking rejected; gpt:k3 rejected
    eng_ro_clean = "Scope edits" not in eng_ro["prompt_clause"] and "Read-only mode" in eng_ro["prompt_clause"]
    codex_th_err = False
    try:
        resolve_invocation(data, "codex", thinking_override="banana")
    except RegistryError:
        codex_th_err = True
    gpt_k3_err = False
    try:
        resolve_invocation(data, "gpt:k3")
    except RegistryError:
        gpt_k3_err = True
    tests.append((
        "eng --read-only avoids edit instructions; codex rejects --thinking; gpt:k3 rejected",
        eng_ro_clean and codex_th_err and gpt_k3_err,
    ))

    astra_clause = (
        "Calibrate findings to a single-user local CLI threat model (do not invent multi-tenant or hostile-caller "
        "defenses that hurt normal local ergonomics), and avoid repetitive sha256 or throwaway smoke-test loops "
        "— run targeted checks once and report actionable findings concisely."
    )
    tests.append((
        "headless Astra calibrates local-CLI reviews and avoids repetitive checks without affecting other agents",
        all(astra_clause in build_prompt_clause(None, write_mode, agent_id)
            for agent_id in ("astra", "omp-gpt-6-astra") for write_mode in (False, True))
        and astra_clause in build_prompt_clause(None, False, "omp-gpt-6.3-astra")
        and astra_clause not in build_prompt_clause(None, True, "omp-gpt-6.3-astra")
        and astra_clause not in build_prompt_clause(None, False, "sol"),
    ))

    # 9. Conflicting explicit flags error clearly
    conflict_wr = False
    conflict_ss = False
    try:
        resolve_invocation(data, "sol", explicit_write=True, explicit_readonly=True)
    except RegistryError:
        conflict_wr = True
    try:
        resolve_invocation(data, "sol", session_dir="/tmp/s3", explicit_stateless=True)
    except RegistryError:
        conflict_ss = True
    tests.append(("conflicting --write/--read-only and -s/--stateless fail cleanly", conflict_wr and conflict_ss))

    # 10. English validation rejects CJK & boilerplate in descriptions
    bad_cjk = json.loads(json.dumps(data))
    bad_cjk["agents"]["k3"]["description"] = "这是一个中文描述"
    bad_bp = json.loads(json.dumps(data))
    bad_bp["agents"]["k3"]["description"] = "Good coder. Always reply strictly in English."
    tests.append((
        "validate_registry rejects CJK and forced-English boilerplate in descriptions",
        bool(validate_registry(bad_cjk, check_english=True)) and bool(validate_registry(bad_bp, check_english=True)),
    ))

    roster = render_roster_markdown(data)
    tests.append((
        "roster uses public launcher names and opt-in prompt validation",
        "Launcher: `yf`" in roster and "`aw` is the backward-compatible alias" in roster
        and "scripts/agent-registry.py sync-rules" in roster
        and "Natural-English prompt validation is optional" in roster
        and not any(token in roster for token in (
            "META" + "_API_KEY", "pi-muse" + "-code", "agent" + "-brainstorm",
            "~/" + "notes", "~/" + "TODO" + "-idea", "~/" + "issue" + "base",
            "muse-wonder" + "-1-0-contributor",
        )),
    ))

    # 11. sync_gemini_md updates only marked block and is idempotent
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as td:
        gmd = os.path.join(td, "AGENTS.md")
        with open(gmd, "w", encoding="utf-8") as f:
            f.write(f"# Top\n{ROSTER_BEGIN}\nold\n{ROSTER_END}\n# Bottom\n")
        ch1, _, blk = sync_gemini_md(data, gmd)
        ch2, _, _ = sync_gemini_md(data, gmd)
        content = open(gmd, "r", encoding="utf-8").read()
        tests.append((
            "sync_gemini_md replaces only marked block and is idempotent on second run",
            ch1 is True and ch2 is False and "# Top\n" in content and "# Bottom\n" in content and "`k3`" in blk,
        ))
        import subprocess
        for command in ("sync-rules", "sync-gemini"):
            for flag in ("--rules-md", "--gemini-md"):
                result = subprocess.run([
                    sys.executable, os.path.realpath(__file__), "--registry",
                    os.path.join(PLUGIN_ROOT, "defaults", "agents.example.json"),
                    command, flag, gmd, "--dry-run",
                ], capture_output=True, text=True, timeout=5)
                tests.append((f"{command} accepts {flag} without changing the target",
                              result.returncode == 0 and ROSTER_BEGIN in result.stdout
                              and open(gmd, encoding="utf-8").read() == content))

    # Portable configuration precedence and safe first-run fallback.
    with tempfile.TemporaryDirectory(dir=os.environ.get("AGY_SCRATCH")) as raw_td, patch.dict(os.environ, {}, clear=True):
        td = os.path.realpath(raw_td)
        home = os.path.join(td, "home")
        pdata = os.path.join(td, "data")
        legacy = os.path.join(home, ".gemini", "config", "agents.json")
        plugin = os.path.join(pdata, "agents.json")
        example = os.path.join(PLUGIN_ROOT, "defaults", "agents.example.json")
        with patch.dict(globals(), {"HOME": home}):
            xdg_cfg = os.path.join(home, ".config", "yieldfleet", "agents.json")
            xdg_agy_cfg = os.path.join(home, ".config", "agy-fleet", "agents.json")
            tests.append(("fresh config without legacy dir or PLUGIN_DATA targets YieldFleet XDG location",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY") == xdg_cfg))
            os.makedirs(os.path.dirname(xdg_agy_cfg))
            tests.append(("existing agy-fleet XDG directory retains its default write target",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY") == xdg_agy_cfg))
            os.makedirs(os.path.dirname(xdg_cfg))
            tests.append(("YieldFleet XDG directory takes the default write target when both XDG directories exist",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY") == xdg_cfg))
            os.makedirs(os.path.join(home, ".gemini", "config"), exist_ok=True)
            tests.append(("fresh config with legacy config dir targets the legacy location",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY") == legacy))
            os.environ["PLUGIN_DATA"] = pdata
            tests.append(("fresh config with PLUGIN_DATA targets plugin data",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY") == plugin))
            tests.append(("fresh roster reads bundled defaults without changing the write target",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True) == example))
            save_registry(data, legacy)
            tests.append(("existing legacy config wins over empty PLUGIN_DATA",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True) == legacy))
            save_registry(data, xdg_agy_cfg)
            tests.append(("existing agy-fleet XDG config remains compatible and wins over legacy config",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True) == xdg_agy_cfg))
            save_registry(data, xdg_cfg)
            tests.append(("existing YieldFleet XDG config wins over agy-fleet XDG and legacy config",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True) == xdg_cfg))
            save_registry(data, plugin)
            tests.append(("existing plugin data wins over YieldFleet XDG, agy-fleet XDG and legacy config",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True) == plugin))
            os.environ["AGY_AGENTS_REGISTRY"] = legacy
            tests.append(("explicit config override wins over plugin data",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True) == legacy))
            explicit_missing = os.path.join(td, "explicit-missing.json")
            os.environ["AGY_AGENTS_REGISTRY"] = explicit_missing
            tests.append(("missing explicit config override is not silently replaced by defaults",
                          _config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True) == explicit_missing))
            os.environ.pop("AGY_AGENTS_REGISTRY")
            os.environ["PLUGIN_DATA"] = os.path.join(td, "new-data")
            writable = os.path.join(os.environ["PLUGIN_DATA"], "agents.json")
            with patch.dict(globals(), {"HOME": os.path.join(td, "new-home"), "DEFAULT_REGISTRY_PATH": writable}):
                before = open(example, encoding="utf-8").read()
                initial = load_registry(writable)
                save_registry(initial, writable)
                tests.append(("first-run load and save never mutate the bundled example",
                              initial == data and os.path.isfile(writable)
                              and open(example, encoding="utf-8").read() == before))

    # AGY dual-pool override safety + effort-suffix normalization
    agy_data = json.loads(json.dumps(data))
    agy_data["agents"]["carbon"] = {
        "route": "agy", "model": "gemini-4-carbon", "pool": "agy",
        "thinking_levels": ["low", "medium", "high"], "default_thinking": "high",
        "fast_thinking": "low", "burn_weight": 2.2, "description": "Google Carbon.",
    }
    r_xpool = resolve_invocation(agy_data, "carbon", model_override="claude-opus-5-5-preview")
    r_suf = resolve_invocation(agy_data, "agy:gemini-4-carbon-medium")
    r_win = resolve_invocation(agy_data, "carbon", model_override="gemini-4-carbon-medium", thinking_override="low")
    tests.append(("AGY cross-pool override reclassifies claude-* to agy-3p",
                  r_xpool["pool"] == "agy-3p" and r_xpool["gate_backend"] == "agy-3p"))
    tests.append(("AGY effort suffix normalizes to base model + effort and explicit --thinking wins",
                  r_suf["model"] == "gemini-4-carbon" and r_suf["thinking"] == "medium"
                  and r_win["model"] == "gemini-4-carbon" and r_win["thinking"] == "low"))

    # Advisor (no-tools) eligibility for unknown models comes only from these adapter facts.
    expected_no_tools = {"pi": True, "omp": True, "claude": True, "muse": True, "agy": True,
                         "grok": True, "codex": False, "kimi-cli": False}
    tests.append(("every bundled adapter explicitly declares boolean no_tools_ok (codex/kimi-cli false)",
                  {a: caps.get("no_tools_ok") for a, caps in ADAPTER_CAPABILITIES.items()} == expected_no_tools
                  and all(type(caps["no_tools_ok"]) is bool for caps in ADAPTER_CAPABILITIES.values())))

    failed = [name for name, ok in tests if not ok]
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    print(f"Summary: {len(tests) - len(failed)}/{len(tests)} passed")
    return 1 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Declarative external agent catalog & resolver.")
    parser.add_argument("--registry", default=DEFAULT_REGISTRY_PATH, help="Path to agents.json")
    parser.add_argument("--self-test", action="store_true", help="Run built-in self-tests")
    sub = parser.add_subparsers(dest="cmd")

    p_ls = sub.add_parser("list", help="List registered agents")
    p_ls.add_argument("--json", action="store_true")

    p_val = sub.add_parser("validate", help="Validate agents.json schema and English descriptions")
    p_val.add_argument("--no-english", action="store_true")

    p_res = sub.add_parser("resolve", help="Resolve an invocation spec + flags into an execution plan")
    p_res.add_argument("spec", help="Agent id, alias, or route:alias")
    p_res.add_argument("--model", default=None)
    p_res.add_argument("--thinking", default=None)
    p_res.add_argument("--preset", default=None)
    p_res.add_argument("--write", action="store_true")
    p_res.add_argument("--read-only", action="store_true")
    p_res.add_argument("--session", default=None)
    p_res.add_argument("--stateless", action="store_true")
    p_res.add_argument("--allow-unverified-readonly", action="store_true")
    p_res.add_argument("--timeout", type=int, default=None)
    p_res.add_argument("--kimi-route", default="pi")
    p_res.add_argument("--gpt-primary", default="pi")
    p_res.add_argument("--json", action="store_true")
    p_res.add_argument("--sh", action="store_true")

    p_add = sub.add_parser("add", help="Add or update an agent entry in agents.json")
    p_add.add_argument("id", help="Short agent id (e.g. deepseek-r2)")
    p_add.add_argument("--route", required=True)
    p_add.add_argument("--model", required=True)
    p_add.add_argument("--pool", required=True)
    p_add.add_argument("--thinking-levels", default="", help="Comma-separated supported thinking levels")
    p_add.add_argument("--default-thinking", default="")
    p_add.add_argument("--fast-thinking", default="")
    p_add.add_argument("--burn-weight", type=float, default=1.0)
    p_add.add_argument("--aliases", default="", help="Comma-separated aliases")
    p_add.add_argument("--description", required=True, help="Short natural-English starting-point description")
    p_add.add_argument("--roster", action="store_true", help="Include in plugin rules roster_order")
    p_add.add_argument("--sync", action="store_true", help="Also run sync-rules after saving")

    p_sync = sub.add_parser("sync-rules", aliases=["sync-gemini"], help="Sync marked roster block inside plugin rules")
    p_sync.add_argument("--rules-md", "--gemini-md", dest="rules_md", default=DEFAULT_RULES_MD)
    p_sync.add_argument("--dry-run", action="store_true")

    args = parser.parse_args()
    if args.self_test:
        return run_self_tests()
    if not args.cmd:
        parser.print_help()
        return 2

    try:
        data = load_registry(args.registry)
        if args.cmd == "list":
            if args.json:
                print(json.dumps(data, indent=2, ensure_ascii=False))
            else:
                print(format_list_table(data))
            return 0

        if args.cmd == "validate":
            errs = validate_registry(data, check_english=not args.no_english)
            if errs:
                for e in errs:
                    sys.stderr.write(f"agent-registry: INVALID: {e}\n")
                return 2
            print(f"OK: {len(data.get('agents') or {})} agents, {len(data.get('aliases') or {})} aliases validated.")
            return 0

        if args.cmd == "resolve":
            res = resolve_invocation(
                data,
                args.spec,
                model_override=args.model,
                thinking_override=args.thinking,
                preset=args.preset,
                explicit_write=args.write,
                explicit_readonly=args.read_only,
                session_dir=args.session,
                explicit_stateless=args.stateless,
                allow_unverified_readonly=args.allow_unverified_readonly,
                timeout_override=args.timeout,
                kimi_route=args.kimi_route,
                gpt_primary=args.gpt_primary,
            )
            if args.sh:
                sys.stdout.write(format_shell_exports(res))
            else:
                print(json.dumps(res, indent=2, ensure_ascii=False))
            return 0

        if args.cmd == "add":
            aid = args.id.strip().lower()
            levels = [x.strip().lower() for x in args.thinking_levels.split(",") if x.strip()]
            entry = {
                "route": args.route.strip(),
                "model": args.model.strip(),
                "pool": args.pool.strip().lower(),
                "thinking_levels": levels,
                "default_thinking": args.default_thinking.strip().lower(),
                "fast_thinking": args.fast_thinking.strip().lower(),
                "burn_weight": args.burn_weight,
                "description": args.description.strip(),
            }
            updated = json.loads(json.dumps(data))
            updated.setdefault("agents", {})[aid] = entry
            for al in [x.strip().lower() for x in args.aliases.split(",") if x.strip()]:
                updated.setdefault("aliases", {})[al] = aid
            if args.roster and aid not in updated.setdefault("roster_order", []):
                updated["roster_order"].append(aid)
            errs = validate_registry(updated, check_english=True)
            if errs:
                for e in errs:
                    sys.stderr.write(f"agent-registry: INVALID: {e}\n")
                return 2
            save_registry(updated, args.registry)
            print(f"Saved agent '{aid}' to {args.registry}.")
            if args.sync:
                changed, nbytes, _ = sync_gemini_md(updated)
                print(f"sync-rules: {'updated' if changed else 'unchanged'} ({nbytes} bytes).")
            return 0

        if args.cmd in ("sync-rules", "sync-gemini"):
            changed, nbytes, block = sync_gemini_md(data, args.rules_md, dry_run=args.dry_run)
            if args.dry_run:
                print(block)
                sys.stderr.write(f"dry-run: {'would update' if changed else 'unchanged'} ({nbytes} bytes)\n")
            else:
                print(f"{args.cmd}: {'updated' if changed else 'unchanged'} ({nbytes} bytes).")
            return 0

    except RegistryError as exc:
        sys.stderr.write(f"agent-registry: {exc}\n")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
