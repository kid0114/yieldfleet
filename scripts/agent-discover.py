#!/usr/bin/env python3
"""Read-only multi-harness model & provider discovery + diff against agents.json.

Probes installed harnesses (pi, omp, agy, grok, muse) for locally available
models and compares them against the agent registry (agents.json).

This module NEVER mutates agents.json, routing.json, or any harness files:
every probe is read-only (list-models style commands and cache reads only).

Public API:
    discover_all(reg_mod=None, *, timeout_s=8.0, probes=None) -> dict

CLI:
    agent-discover.py [--json] [--all] [--harness NAME]   # human table by default
    agent-discover.py --self-test        # deterministic mocked unit tests
"""

import argparse
import concurrent.futures
import json
import os
import re
import shutil
import subprocess
import sys
import time
import unittest.mock
from typing import Any, Dict, Iterable, List, Optional, Tuple

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)
import fleet_compat  # noqa: E402

DEFAULT_TIMEOUT_S = 8.0
AGY_CACHE_PATH = os.path.join(
    os.path.realpath(os.path.expanduser("~")),
    ".gemini", "antigravity-cli", "agy-hud-quota-cache.json",
)
AGY_CACHE_MAX_AGE_S = 24 * 3600.0

EFFORT_SUFFIXES = ("-low", "-medium", "-high", "-xhigh")
EFFORT_ORDER = ("minimal", "low", "medium", "high", "xhigh", "max")
IMPLICIT_CLAUDE_MODELS = frozenset({"opus", "sonnet", "haiku"})

# Substrings (lowercased) marking a model/provider as UI-hideable noise.
NOISE_SUBSTRINGS = (
    "-contributor",
    "-image-",
    "-image",
    "-transcribe-",
    "transcribe",
    "assetgen-",
    "local-",
    "mtplx",
    "colab-",
    "-tiered",
    "orchestrator",
)

PROVIDER_NOISE_PREFIXES = ("local-", "local_", "mtplx", "colab-")

_ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07]*\x07|\x1b[()][AB0]")
_NUM_RUN_RE = re.compile(r"\d+(?:\.\d+)*")
_OMP_SECTION_RE = re.compile(r"^(?![│|┌┐└┘├┤┬┴┼─╭╮╰╯+\-=])(.+?)\s*\(\d+\)\s*$")
_OMP_BOX_CHARS = frozenset("│|┌┐└┘├┤┬┴┼─╭╮╰╯")
_OMP_PROVIDER_SLUG_RE = re.compile(r"^[A-Za-z0-9._+-]+$")
_OMP_PROVIDER_ALIASES = {
    "openai codex": "openai-codex",
    "xai grok oauth": "xai-oauth",
}
_OMP_PROVIDER_PREFIXES = (
    ("kimi code", "kimi-code"),
    ("muse code", "muse-code"),
)
_GLOG_RE = re.compile(r"^[IWEF]\d{4}\s")


def _strip_ansi(text: str) -> str:
    return _ANSI_RE.sub("", text or "")


def _clean_env() -> Dict[str, str]:
    """Copy os.environ with every ANTIGRAVITY_* variable removed.

    Spawning `agy` with a parent session's ANTIGRAVITY_* vars leaks that
    session's identity into the child, so discovery must strip them first.
    """
    return {k: v for k, v in os.environ.items() if not k.startswith("ANTIGRAVITY_")}


def _run(cmd: List[str], timeout_s: float, env: Optional[Dict[str, str]] = None) -> str:
    """Run a read-only probe command; raise RuntimeError on any failure.

    The command list goes through fleet_compat.resolve_windows_command so npm
    `.cmd` shims (pi/omp/agy/grok...) launch under Win32 CreateProcess; the
    resolver is a no-op on POSIX.
    """
    cmd = list(cmd)
    resolved = fleet_compat.resolve_windows_command(cmd)
    try:
        proc = subprocess.run(
            resolved, capture_output=True, text=True, timeout=timeout_s, env=env,
        )
    except FileNotFoundError as exc:
        raise RuntimeError(f"binary not found: {cmd[0]}") from exc
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"timed out after {timeout_s:g}s: {' '.join(cmd)}") from exc
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip().splitlines()
        raise RuntimeError(f"{' '.join(cmd)} exited {proc.returncode}: {detail[0][:160] if detail else 'no output'}")
    if not (proc.stdout or "").strip():
        raise RuntimeError(f"{' '.join(cmd)} returned empty output")
    return proc.stdout


def _load_registry_mod():
    """Import sibling agent-registry.py read-only (never executed as main)."""
    import importlib.util

    path = os.path.join(SCRIPT_DIR, "agent-registry.py")
    spec = importlib.util.spec_from_file_location("agy_agent_registry_ro", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load sibling module: {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _parse_thinking_cell(cell: str) -> Tuple[List[str], Optional[bool]]:
    """Return (thinking_levels, thinking_flag) for a thinking column cell."""
    text = (cell or "").strip().lower()
    if text in ("", "-", "none", "n/a"):
        return [], None
    if text in ("no", "false"):
        return [], False
    if text in ("yes", "true"):
        return [], True
    levels = [p.strip().lower() for p in re.split(r"[,/|\s]+", text) if p.strip().lower()]
    levels = [lv for lv in levels if lv not in ("-", "none")]
    order = {name: idx for idx, name in enumerate(EFFORT_ORDER)}
    levels.sort(key=lambda lv: order.get(lv, 99))
    return levels, True if levels else None


def _parse_bool_cell(cell: str) -> Optional[bool]:
    text = (cell or "").strip().lower()
    if text in ("yes", "true", "y"):
        return True
    if text in ("no", "false", "n"):
        return False
    return None


def _default_thinking(levels: List[str]) -> str:
    if not levels:
        return ""
    for preferred in ("xhigh", "high", "medium", "low", "max", "minimal"):
        if preferred in levels:
            return preferred
    return levels[-1]


def _pi_supported_thinking_levels(model_def: Dict[str, Any]) -> List[str]:
    """Mirror pi-ai models.js getSupportedThinkingLevels() for a catalog model.

    Levels whose thinkingLevelMap entry is explicitly null are unsupported;
    'xhigh'/'max' additionally require an explicit (non-absent) map entry.
    """
    if not isinstance(model_def, dict) or not model_def.get("reasoning"):
        return []
    tmap = model_def.get("thinkingLevelMap")
    tmap = tmap if isinstance(tmap, dict) else {}
    levels: List[str] = []
    for lv in ("off", "minimal", "low", "medium", "high", "xhigh", "max"):
        if lv in tmap and tmap[lv] is None:
            continue
        if lv in ("xhigh", "max") and lv not in tmap:
            continue
        levels.append(lv)
    return levels


def _load_pi_catalog_thinking_levels(pi_bin: Optional[str] = None) -> Dict[str, List[str]]:
    """Map ``provider/id`` -> native thinking levels from the pi-ai catalog.

    Resolves the real pi binary path, then reads
    ``@earendil-works/pi-ai/dist/providers/data/*.json`` from the newest
    ``install/releases/<semver>`` (falling back to a top-level
    ``node_modules``). Read-only: never touches auth/settings/session files.
    """
    def _parse_data_dir(data_dir: str) -> Dict[str, List[str]]:
        levels: Dict[str, List[str]] = {}
        try:
            names = sorted(os.listdir(data_dir))
        except OSError:
            return levels
        for name in names:
            if not name.endswith(".json"):
                continue
            try:
                with open(os.path.join(data_dir, name), "r", encoding="utf-8") as handle:
                    payload = json.load(handle)
            except Exception:
                continue
            if not isinstance(payload, dict):
                continue
            for group in payload.values():
                if not isinstance(group, dict):
                    continue
                for model_def in group.values():
                    if not isinstance(model_def, dict):
                        continue
                    provider = model_def.get("provider")
                    model_id = model_def.get("id")
                    if not provider or not model_id:
                        continue
                    levels[f"{provider}/{model_id}"] = _pi_supported_thinking_levels(model_def)
        return levels

    try:
        binary = pi_bin or shutil.which("pi")
        if not binary:
            return {}
        base = os.path.dirname(os.path.dirname(os.path.realpath(binary)))
        releases_dir = os.path.join(base, "install", "releases")
        candidates: List[str] = []
        try:
            releases = [r for r in os.listdir(releases_dir) if _NUM_RUN_RE.fullmatch(r)]
        except OSError:
            releases = []
        if releases:
            releases.sort(
                key=lambda r: tuple(int(p) for p in r.split(".")), reverse=True)
            candidates.append(os.path.join(
                releases_dir, releases[0], "node_modules",
                "@earendil-works", "pi-ai", "dist", "providers", "data"))
        candidates.append(os.path.join(
            base, "node_modules",
            "@earendil-works", "pi-ai", "dist", "providers", "data"))
        for data_dir in candidates:
            if os.path.isdir(data_dir):
                return _parse_data_dir(data_dir)
    except Exception:
        pass
    return {}


# ---------------------------------------------------------------------------
# Output parsers (pure functions: raw text in, model records out)
# ---------------------------------------------------------------------------

def parse_pi_list_models(text: str) -> List[Dict[str, Any]]:
    """Parse `pi --list-models` tabular output.

    Expected columns: provider, model, context, max-out, thinking, images.
    Tolerates ANSI escapes, separator lines, and missing/empty providers.
    """
    models: List[Dict[str, Any]] = []
    header_seen = False
    for raw_line in _strip_ansi(text).splitlines():
        line = raw_line.rstrip()
        if not line.strip():
            continue
        cells = [c.strip() for c in re.split(r"\s{2,}|\t", line.strip())]
        if len(cells) < 2:
            continue
        lowered = [c.lower() for c in cells]
        if "provider" in lowered and "model" in lowered:
            header_seen = True
            continue
        if set(line.strip()) <= set("-=~:. "):
            continue
        if line.strip()[0] in "│┌├└┬┴┼┤+":
            continue
        provider = cells[0] if len(cells) >= 2 else ""
        model = cells[1] if len(cells) >= 2 else ""
        if not model or model.lower() in ("model", "provider"):
            continue
        context = cells[2] if len(cells) > 2 else ""
        max_out = cells[3] if len(cells) > 3 else ""
        levels, thinking = _parse_thinking_cell(cells[4] if len(cells) > 4 else "")
        images = _parse_bool_cell(cells[5] if len(cells) > 5 else "")
        wire = f"{provider}/{model}" if provider else model
        models.append({
            "harness": "pi", "provider": provider, "bare": model, "wire": wire,
            "thinking_levels": levels, "thinking": thinking,
            "default_thinking": _default_thinking(levels),
            "context": context, "max_out": max_out, "images": images,
        })
    if not header_seen and not models:
        return []
    return models


def _split_table_row(line: str) -> Optional[List[str]]:
    """Split a `│`/`|` box-table row into cells; None for borders/headers."""
    s = line.strip()
    if not s or s[0] not in "│|":
        return None
    if set(s) <= set("│|─┌┐└┘├┤┬┴┼+-= "):
        return None
    cells = [c.strip() for c in re.split(r"[│|]", s.strip().strip("│|"))]
    if not cells or all(set(c) <= set("-=~:. ") for c in cells):
        return None
    return cells


def _normalize_omp_provider(title: str) -> str:
    """Map an `omp models` display section title to a canonical provider slug."""
    clean = (title or "").strip()
    low = clean.lower()
    if low in _OMP_PROVIDER_ALIASES:
        return _OMP_PROVIDER_ALIASES[low]
    for prefix, slug in _OMP_PROVIDER_PREFIXES:
        if low.startswith(prefix):
            return slug
    if _OMP_PROVIDER_SLUG_RE.match(clean):
        return clean
    return re.sub(r"[^a-z0-9]+", "-", low).strip("-")


def _is_omp_box_line(stripped: str) -> bool:
    """Return True for box-drawing borders/rows or ASCII separator lines."""
    if not stripped:
        return False
    if stripped[0] in _OMP_BOX_CHARS:
        return True
    return len(stripped) >= 3 and stripped[0] in "+-=" and set(stripped) <= set("+-= ")


def _format_omp_token_count(value: Any) -> str:
    """Format a JSON token count to match omp's compact table style (1M/272K/512)."""
    if value is None or isinstance(value, bool):
        return ""
    if isinstance(value, str):
        text = value.strip()
        if not text or text in ("-", "?"):
            return ""
        if re.search(r"[A-Za-z]", text):
            return text
        try:
            num = float(text)
        except ValueError:
            return ""
    elif isinstance(value, (int, float)):
        num = float(value)
    else:
        return ""
    if num <= 0:
        return ""
    if num >= 1_000_000:
        return f"{round(num / 1_000_000)}M"
    if num >= 1_000:
        return f"{round(num / 1_000)}K"
    return str(int(num))


def _normalize_omp_thinking_levels(raw_thinking: Any) -> List[str]:
    if isinstance(raw_thinking, list):
        items = raw_thinking
    elif isinstance(raw_thinking, str) and raw_thinking.strip():
        items = re.split(r"[,/|\s]+", raw_thinking)
    else:
        return []
    rank = {name: idx for idx, name in enumerate(EFFORT_ORDER)}
    levels: List[str] = []
    for item in items:
        lv = str(item or "").strip().lower()
        if not lv or lv in ("-", "none", "n/a") or lv in levels:
            continue
        levels.append(lv)
    levels.sort(key=lambda lv: rank.get(lv, len(EFFORT_ORDER)))
    return levels


def parse_omp_models_json(text: str) -> Optional[List[Dict[str, Any]]]:
    """Parse `omp models --json` output; None if not a valid models payload."""
    try:
        payload = json.loads(text)
    except (ValueError, TypeError):
        return None
    if not isinstance(payload, dict):
        return None
    items = payload.get("models")
    if not isinstance(items, list):
        return None

    models: List[Dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        provider = str(item.get("provider") or "").strip()
        bare = str(item.get("id") or "").strip()
        if not provider or not bare:
            continue
        levels = _normalize_omp_thinking_levels(item.get("thinking"))
        reasoning = item.get("reasoning")
        if levels or reasoning is True:
            thinking: Optional[bool] = True
        elif reasoning is False:
            thinking = False
        else:
            thinking = None
        inp = item.get("input")
        images = ("image" in [str(x).lower() for x in inp]) if isinstance(inp, list) else None
        models.append({
            "harness": "omp", "provider": provider, "bare": bare,
            "wire": f"{provider}/{bare}",
            "thinking_levels": levels, "thinking": thinking,
            "default_thinking": _default_thinking(levels),
            "context": _format_omp_token_count(item.get("contextWindow")),
            "max_out": _format_omp_token_count(item.get("maxTokens")),
            "images": images,
        })
    return models


def parse_omp_models(text: str) -> List[Dict[str, Any]]:
    """Parse `omp models` sectioned box-table output.

    Section headers look like `openai-codex (9)` or display titles such as
    `OpenAI Codex (9)` / `Kimi Code (China) (6)`; rows are
    `│ model │ context │ max-out │ thinking │ images │` (ANSI-tolerant,
    `|`-separated rows accepted too). Unattributed box tables never inherit
    the previous section's provider.
    """
    models: List[Dict[str, Any]] = []
    provider = ""
    col_index: Dict[str, int] = {}
    in_box_run = False
    block_invalid = True
    for raw_line in _strip_ansi(text).splitlines():
        line = raw_line.rstrip()
        stripped = line.strip()
        if not stripped:
            if in_box_run:
                block_invalid = True
            in_box_run = False
            continue
        section = _OMP_SECTION_RE.match(stripped)
        if section:
            provider = _normalize_omp_provider(section.group(1))
            col_index = {}
            in_box_run = False
            block_invalid = not provider
            continue
        if _is_omp_box_line(stripped):
            if not in_box_run:
                in_box_run = True
                if block_invalid:
                    provider = ""
                    col_index = {}
        else:
            # Unmatched non-table text (e.g. an unrecognized section header)
            # invalidates the previous provider before any following table.
            provider = ""
            col_index = {}
            in_box_run = False
            block_invalid = True
            continue
        cells = _split_table_row(line)
        if cells is None:
            continue
        lowered = [c.lower() for c in cells]
        if "model" in lowered:
            col_index = {name: idx for idx, name in enumerate(lowered)}
            continue
        if not provider:
            continue

        def cell(*names: str) -> str:
            for name in names:
                if name in col_index and col_index[name] < len(cells):
                    return cells[col_index[name]]
            return ""

        model = cell("model") or (cells[0] if cells else "")
        if not model:
            continue
        context = cell("context")
        max_out = cell("max-out", "maxout", "max_out")
        levels, thinking = _parse_thinking_cell(cell("thinking", "thinking_levels"))
        images = _parse_bool_cell(cell("images"))
        wire = f"{provider}/{model}"
        models.append({
            "harness": "omp", "provider": provider, "bare": model, "wire": wire,
            "thinking_levels": levels, "thinking": thinking,
            "default_thinking": _default_thinking(levels),
            "context": context, "max_out": max_out, "images": images,
        })
    return models


_AGY_PROVIDER_MAP = {
    "MODEL_PROVIDER_GOOGLE": "google",
    "MODEL_PROVIDER_ANTHROPIC": "anthropic",
    "MODEL_PROVIDER_OPENAI": "openai",
    "MODEL_PROVIDER_XAI": "xai",
}


def _agy_provider_name(raw: Any, model_id: str = "") -> str:
    if isinstance(raw, str) and raw:
        if raw in _AGY_PROVIDER_MAP:
            return _AGY_PROVIDER_MAP[raw]
        token = raw.lower()
        for known in ("google", "anthropic", "openai", "xai"):
            if known in token:
                return known
    low = (model_id or "").lower()
    if low.startswith("gemini-"):
        return "google"
    if low.startswith("claude-"):
        return "anthropic"
    if low.startswith("gpt-"):
        return "openai"
    if low.startswith("grok-"):
        return "xai"
    return ""


def _collapse_agy_ids(entries: List[Tuple[str, str]]) -> List[Dict[str, Any]]:
    """Collapse `-low/-medium/-high/-xhigh` effort variants onto base IDs.

    Internal `-tiered` and `gemini-pro-orchestrator*` entries are kept but
    flagged noise:true (never collapsed, never upgrade candidates).
    """
    levels_by_base: Dict[str, set] = {}
    provider_by_base: Dict[str, str] = {}
    noise_ids: Dict[str, str] = {}
    order: List[str] = []
    for model_id, provider in entries:
        mid = (model_id or "").strip()
        if not mid:
            continue
        low = mid.lower()
        if "-tiered" in low or "orchestrator" in low:
            noise_ids.setdefault(mid, provider)
            continue
        base, level = mid, ""
        for suffix in EFFORT_SUFFIXES:
            if low.endswith(suffix):
                base, level = mid[: -len(suffix)], suffix[1:]
                break
        if base not in levels_by_base:
            levels_by_base[base] = set()
            order.append(base)
        if level:
            levels_by_base[base].add(level)
        if provider and not provider_by_base.get(base):
            provider_by_base[base] = provider
    order_rank = {name: idx for idx, name in enumerate(EFFORT_ORDER)}
    collapsed: List[Dict[str, Any]] = []
    for base in order:
        levels = sorted(levels_by_base[base], key=lambda lv: order_rank.get(lv, 99))
        provider = provider_by_base.get(base, "")
        pool = "agy-3p" if provider == "anthropic" else "agy"
        collapsed.append({
            "harness": "agy", "provider": provider, "bare": base, "wire": base,
            "thinking_levels": levels, "thinking": bool(levels) or None,
            "default_thinking": _default_thinking(levels),
            "context": "", "max_out": "", "images": None,
            "suggested_pool": pool,
        })
    for mid, provider in noise_ids.items():
        collapsed.append({
            "harness": "agy", "provider": provider, "bare": mid, "wire": mid,
            "thinking_levels": [], "thinking": None, "default_thinking": "",
            "context": "", "max_out": "", "images": None,
            "suggested_pool": "agy-3p" if provider == "anthropic" else "agy",
        })
    return collapsed


def _agy_cache_fresh(payload: Dict[str, Any], now: Optional[float] = None) -> bool:
    """A cache is fresh when expiresAt is in the future or lastRefreshed < 24h."""
    if not isinstance(payload, dict):
        return False
    cur = time.time() if now is None else now

    def _to_sec(value: Any) -> Optional[float]:
        if isinstance(value, bool):
            return None
        if isinstance(value, (int, float)):
            return value / 1000.0 if value > 1e12 else float(value)
        return None

    expires = _to_sec(payload.get("expiresAt"))
    if expires is not None:
        return expires > cur
    refreshed = _to_sec(payload.get("lastRefreshed"))
    if refreshed is not None:
        return (cur - refreshed) < AGY_CACHE_MAX_AGE_S
    return False


def parse_agy_cache(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Parse agy-hud-quota-cache.json `data[]` ({id, modelProvider}) entries."""
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, list):
        return []
    entries: List[Tuple[str, str]] = []
    for item in data:
        if not isinstance(item, dict):
            continue
        mid = item.get("id") or item.get("model") or ""
        if isinstance(mid, str) and mid.strip():
            entries.append((mid.strip(), _agy_provider_name(item.get("modelProvider"), mid)))
    return _collapse_agy_ids(entries)


_AGY_SKIP_TOKENS = frozenset({
    "model", "models", "provider", "id", "name", "list", "available",
    "usage:", "flags:", "flags", "show", "help",
})
_AGY_ID_RE = re.compile(r"^[A-Za-z][\w.+-]*$")


def parse_agy_models(text: str) -> List[Dict[str, Any]]:
    """Parse `agy models` stdout tolerantly (exact table shape may vary).

    Skips glog diagnostics (I/W/E/F prefixes), stack traces, and usage text,
    then treats the first id-like token per line as a model id, with an
    optional second token / `provider/id` form as the provider.
    """
    entries: List[Tuple[str, str]] = []
    for raw_line in _strip_ansi(text).splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if _GLOG_RE.match(line):
            continue
        low = line.lower()
        if low.startswith(("error", "failed", "wraps:", "error types:", "usage:",
                            "flags:", "-- stack", "| ", "(1)", "(2)", "(3)", "(4)")):
            continue
        if line.startswith(("|", "│", "┌", "├", "└", "─", "+")):
            cells = [c.strip() for c in re.split(r"[│|]", line.strip().strip("│|")) if c.strip()]
            tokens = cells
        else:
            tokens = [t.strip().strip(",") for t in line.split() if t.strip().strip(",")]
        if not tokens:
            continue
        first = tokens[0]
        provider = ""
        if "/" in first and _AGY_ID_RE.match(first.split("/", 1)[1]):
            maybe_prov, first = first.split("/", 1)
            provider = _agy_provider_name(maybe_prov, first)
        if not _AGY_ID_RE.match(first) or len(first) < 3:
            continue
        if first.lower() in _AGY_SKIP_TOKENS:
            continue
        if not re.search(r"[0-9-]", first):
            continue
        if len(tokens) > 1 and not provider:
            provider = _agy_provider_name(tokens[1], first)
        entries.append((first, provider or _agy_provider_name("", first)))
    return _collapse_agy_ids(entries)


_GROK_LINE_RE = re.compile(r"^\s*[*\-]\s+(\S+)")


def parse_grok_models(text: str) -> List[Dict[str, Any]]:
    """Parse `grok models` (`* <model> (default)` / `- <model>` lines)."""
    models: List[Dict[str, Any]] = []
    for raw_line in _strip_ansi(text).splitlines():
        match = _GROK_LINE_RE.match(raw_line)
        if not match:
            continue
        model = match.group(1).strip()
        if not model or model.startswith("("):
            continue
        default = "(default)" in raw_line.lower()
        models.append({
            "harness": "grok", "provider": "grok", "bare": model, "wire": model,
            "thinking_levels": [], "thinking": None, "default_thinking": "",
            "context": "", "max_out": "", "images": None, "default": default,
        })
    return models


# ---------------------------------------------------------------------------
# Version comparison, noise classification, pool suggestion
# ---------------------------------------------------------------------------

def version_key(bare: str) -> Tuple[str, Tuple[int, ...]]:
    """Split a bare model id into (family_stem, version_tuple).

    Every numeric run becomes part of the version tuple and a `#` in the
    stem, so `gpt-6.3-astra` -> (`gpt-#-astra`, (6, 3)) and
    `muse-ember-1.0` -> (`muse-ember-#`, (1, 0)). IDs without digits get an
    empty version tuple and are never upgrade-comparable.
    """
    nums: List[int] = []
    for match in _NUM_RUN_RE.finditer(bare or ""):
        nums.extend(int(part) for part in match.group(0).split("."))
    stem = _NUM_RUN_RE.sub("#", bare or "")
    return stem, tuple(nums)


def compare_versions(left: Tuple[int, ...], right: Tuple[int, ...]) -> int:
    """Compare numeric version tuples with zero padding: 6.3 > 6.2 > 6."""
    width = max(len(left), len(right))
    lhs = tuple(left) + (0,) * (width - len(left))
    rhs = tuple(right) + (0,) * (width - len(right))
    return (lhs > rhs) - (lhs < rhs)


def is_noise(provider: str, bare: str, wire: str = "") -> bool:
    """True when a model or provider is UI-hideable noise."""
    blob = f"{provider} {bare} {wire}".lower()
    if any(sub in blob for sub in NOISE_SUBSTRINGS):
        return True
    prov = (provider or "").lower()
    return prov.startswith(PROVIDER_NOISE_PREFIXES)


def _is_noise_excluding_tiered(provider: str, bare: str, wire: str = "") -> bool:
    blob = f"{provider} {bare} {wire}".lower()
    if any(sub in blob for sub in NOISE_SUBSTRINGS if sub != "-tiered"):
        return True
    prov = (provider or "").lower()
    return prov.startswith(PROVIDER_NOISE_PREFIXES)


def _tiered_stem(bare: str) -> str:
    low = (bare or "").lower()
    idx = low.find("-tiered")
    prefix = low[:idx] if idx >= 0 else low
    return version_key(prefix)[0]


def _apply_tiered_sibling_rule(models: List[Dict[str, Any]]) -> None:
    """Pi/Omp only: -tiered is noise only with a non-tiered sibling.

    A sibling shares the same provider and stem (version stem of the
    part before ``-tiered``). Sole -tiered entries stay visible unless
    another noise substring/provider prefix also marks them.
    """
    non_tiered: set = set()
    for entry in models:
        bare = entry.get("bare", "") or ""
        if "-tiered" in bare.lower():
            continue
        prov = (entry.get("provider", "") or "").lower()
        non_tiered.add((prov, version_key(bare)[0]))
        non_tiered.add((prov, bare.lower()))
    for entry in models:
        bare = entry.get("bare", "") or ""
        if "-tiered" not in bare.lower():
            continue
        prov = (entry.get("provider", "") or "").lower()
        prefix = bare.lower().split("-tiered", 1)[0]
        has_sibling = (
            (prov, _tiered_stem(bare)) in non_tiered
            or (prov, prefix) in non_tiered
            or (prov, version_key(bare.lower().replace("-tiered", ""))[0]) in non_tiered
        )
        if has_sibling:
            entry["noise"] = True
        elif _is_noise_excluding_tiered(
                entry.get("provider", ""), bare, entry.get("wire", "")):
            entry["noise"] = True
        else:
            entry["noise"] = False


def _is_noise_provider(provider: str) -> bool:
    prov = (provider or "").lower()
    if not prov:
        return True
    if prov.startswith(PROVIDER_NOISE_PREFIXES):
        return True
    return any(sub in prov for sub in NOISE_SUBSTRINGS)


def suggested_pool(harness: str, provider: str) -> str:
    """Suggest a registry pool name for a discovered model."""
    prov = (provider or "").lower()
    if harness == "agy":
        return "agy-3p" if prov == "anthropic" else "agy"
    if prov in ("antigravity", "google-antigravity"):
        return "agy"
    if prov == "google-ai-ultra":
        return "pi-ultra"
    if harness == "grok":
        return "grok"
    if harness == "muse":
        return "muse"
    if "openai-codex" in prov or prov == "openai":
        return "gpt-pi" if harness == "pi" else "gpt-omp"
    if "kimi" in prov:
        return "kimi"
    if "muse" in prov:
        return "muse"
    if "claude" in prov:
        return "claude"
    if "codex" in prov:
        return "codex"
    return provider or harness


def suggested_id(bare: str, taken: set, *, pool: str = "", harness: str = "") -> str:
    """Derive a concise, source-clear agent id slug from a bare model id and pool."""
    raw_slug = re.sub(r"[^a-z0-9]+", "-", (bare or "").lower()).strip("-") or "model"
    pool_low = (pool or "").strip().lower()
    harness_low = (harness or "").strip().lower()
    short = raw_slug
    m_g4 = re.match(r"^gemini-4-(neon|carbon|hydrogen|argon)(?:-|$)", raw_slug)
    if m_g4 and pool_low == "pi-ultra":
        short = raw_slug[len("gemini-4-"):]
    prefix = ""
    if pool_low == "pi-ultra":
        prefix = "pi"
    elif pool_low == "gpt-omp":
        prefix = "omp"
    elif pool_low == "agy-3p":
        prefix = "agy"
    elif pool_low and pool_low not in ("agy", "gpt-pi", "claude", "grok", "muse", "kimi", "codex"):
        prefix = re.sub(r"[^a-z0-9]+", "-", pool_low).strip("-")
    elif not pool_low and harness_low in ("omp",):
        prefix = harness_low
    if prefix and short != prefix and not short.startswith(f"{prefix}-"):
        slug = f"{prefix}-{short}"
    else:
        slug = short
    if slug not in taken:
        return slug
    for variant in (f"{slug}-2", f"{slug}-3", f"{slug}-4"):
        if variant not in taken:
            return variant
    return f"{slug}-x"


# ---------------------------------------------------------------------------
# Probes (each returns {"ok", "error", "models", ...}; never raises outward)
# ---------------------------------------------------------------------------

def _probe_result(models: List[Dict[str, Any]], **extra: Any) -> Dict[str, Any]:
    rec = {"ok": True, "error": "", "models": models}
    rec.update(extra)
    return rec


def _probe_failure(message: str) -> Dict[str, Any]:
    return {"ok": False, "error": message, "models": []}


def probe_pi(timeout_s: float = DEFAULT_TIMEOUT_S,
             raw: Any = None,
             pi_catalog: Optional[Dict[str, List[str]]] = None) -> Dict[str, Any]:
    """Probe `pi --list-models` (or parse injected `raw` stdout).

    Enriches reasoning models whose levels the table cannot show with native
    thinking levels from the pi-ai provider catalog. The catalog is loaded
    from disk only for live probes; injected `raw` tests stay deterministic
    unless they pass `pi_catalog` explicitly.
    """
    if isinstance(raw, Exception):
        raise raw
    try:
        catalog = pi_catalog
        if isinstance(raw, str):
            text = raw
        else:
            text = _run(["pi", "--list-models"], timeout_s)
            if catalog is None:
                catalog = _load_pi_catalog_thinking_levels()
        models = parse_pi_list_models(text)
        if catalog:
            for model in models:
                if model.get("thinking") is True and not model.get("thinking_levels"):
                    levels = catalog.get(model.get("wire") or "")
                    if levels:
                        model["thinking_levels"] = list(levels)
                        model["default_thinking"] = _default_thinking(model["thinking_levels"])
        for model in models:
            model["noise"] = is_noise(model["provider"], model["bare"], model["wire"])
        _apply_tiered_sibling_rule(models)
        return _probe_result(models)
    except Exception as exc:
        return _probe_failure(str(exc))


def probe_omp(timeout_s: float = DEFAULT_TIMEOUT_S,
              raw: Any = None) -> Dict[str, Any]:
    """Probe `omp models --json` (falling back to `omp models`), or parse injected `raw`."""
    if isinstance(raw, Exception):
        raise raw
    try:
        models: Optional[List[Dict[str, Any]]] = None
        if isinstance(raw, str):
            if raw.lstrip().startswith("{"):
                models = parse_omp_models_json(raw)
            if models is None:
                models = parse_omp_models(raw)
                source = "table"
            else:
                source = "json"
        else:
            json_text = ""
            try:
                json_text = _run(["omp", "models", "--json"], timeout_s)
            except Exception:
                pass
            if json_text.lstrip().startswith("{"):
                models = parse_omp_models_json(json_text)
            if models is None:
                models = parse_omp_models(_run(["omp", "models"], timeout_s))
                source = "table"
            else:
                source = "json"
        for model in models:
            model["noise"] = is_noise(model["provider"], model["bare"], model["wire"])
        _apply_tiered_sibling_rule(models)
        return _probe_result(models, source=source)
    except Exception as exc:
        return _probe_failure(str(exc))


def _read_agy_cache(path: str = AGY_CACHE_PATH) -> Optional[Dict[str, Any]]:
    if not os.path.isfile(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except Exception:
        return None
    return payload if isinstance(payload, dict) else None


def _union_agy_models(
        cache_models: List[Dict[str, Any]],
        cli_models: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    merged: Dict[str, Dict[str, Any]] = {}
    order: List[str] = []
    rank = {name: idx for idx, name in enumerate(EFFORT_ORDER)}
    for model in list(cache_models) + list(cli_models):
        wire = model.get("wire") or model.get("bare") or ""
        if not wire:
            continue
        if wire not in merged:
            merged[wire] = dict(model)
            merged[wire]["thinking_levels"] = list(model.get("thinking_levels") or [])
            order.append(wire)
            continue
        existing = merged[wire]
        levels = sorted(
            set(existing.get("thinking_levels") or [])
            | set(model.get("thinking_levels") or []),
            key=lambda lv: rank.get(lv, 99))
        existing["thinking_levels"] = levels
        existing["thinking"] = bool(levels) or existing.get("thinking")
        existing["default_thinking"] = (
            _default_thinking(levels) or existing.get("default_thinking") or "")
        if not existing.get("provider") and model.get("provider"):
            existing["provider"] = model["provider"]
            existing["suggested_pool"] = model.get("suggested_pool") or existing.get("suggested_pool")
    return [merged[wire] for wire in order]


def probe_agy(timeout_s: float = DEFAULT_TIMEOUT_S,
              raw: Any = None, now: Optional[float] = None) -> Dict[str, Any]:
    """Probe agy models: always union cache with `agy models` (env-scrubbed).

    Injected `raw` may be a `{"cache": payload, "output": str, "now": t}`
    dict or a plain `agy models` stdout string. CLI failures keep cache.
    """
    if isinstance(raw, Exception):
        raise raw
    cache: Optional[Dict[str, Any]] = None
    injected_output: Any = None
    is_real = raw is None
    has_output_key = False
    if isinstance(raw, dict):
        has_output_key = "output" in raw
        cache = raw.get("cache") if isinstance(raw.get("cache"), dict) else None
        injected_output = raw.get("output")
        now = raw.get("now", now)
    elif isinstance(raw, str):
        injected_output = raw
        has_output_key = True
    elif raw is not None:
        return _probe_failure(f"unsupported injected agy probe: {type(raw).__name__}")
    if is_real:
        cache = _read_agy_cache()
    cache_models = parse_agy_cache(cache) if cache is not None else []
    cli_models: Optional[List[Dict[str, Any]]] = None
    cli_error: Optional[Exception] = None
    cli_attempted = False
    if isinstance(injected_output, Exception):
        cli_attempted = True
        cli_error = injected_output
    elif isinstance(injected_output, str):
        cli_attempted = True
        cli_models = parse_agy_models(injected_output)
    elif is_real:
        cli_attempted = True
        try:
            text = _run(["agy", "models"], timeout_s, env=_clean_env())
            cli_models = parse_agy_models(text)
        except Exception as exc:  # noqa: BLE001 - graceful cache fallback
            cli_error = exc
    elif has_output_key and injected_output is not None:
        cli_attempted = True
        cli_error = RuntimeError(
            f"unsupported injected agy output: {type(injected_output).__name__}")
    if cli_attempted and cli_error is not None:
        if cache_models:
            for model in cache_models:
                model["noise"] = is_noise(model["provider"], model["bare"], model["wire"])
            if cache is not None and _agy_cache_fresh(cache, now):
                return _probe_result(cache_models, source="cache")
            return _probe_result(
                cache_models, source="cache(stale)", authoritative=False,
                note=f"agy models failed ({cli_error}); used stale cache")
        return _probe_failure(str(cli_error))
    if cli_attempted and cli_models is not None:
        models = _union_agy_models(cache_models, cli_models)
        for model in models:
            model["noise"] = is_noise(model["provider"], model["bare"], model["wire"])
        if cache_models and cli_models:
            source = "cache+models"
        elif cli_models:
            source = "models"
        elif cache_models:
            source = "cache"
        else:
            source = "models"
        return _probe_result(models, source=source)
    if cache is not None:
        for model in cache_models:
            model["noise"] = is_noise(model["provider"], model["bare"], model["wire"])
        return _probe_result(cache_models, source="cache")
    return _probe_failure("agy probe: no cache and no models output")


def probe_grok(timeout_s: float = DEFAULT_TIMEOUT_S,
               raw: Any = None) -> Dict[str, Any]:
    """Probe `~/.grok/bin/grok models` (fallback: `grok models`)."""
    if isinstance(raw, Exception):
        raise raw
    try:
        if isinstance(raw, str):
            text = raw
        else:
            primary = os.path.expanduser("~/.grok/bin/grok")
            cmd = [primary, "models"] if os.path.isfile(primary) else ["grok", "models"]
            try:
                text = _run(cmd, timeout_s)
            except RuntimeError:
                if cmd[0] == primary:
                    text = _run(["grok", "models"], timeout_s)
                else:
                    raise
        models = parse_grok_models(text)
        for model in models:
            model["noise"] = is_noise(model["provider"], model["bare"], model["wire"])
        return _probe_result(models)
    except Exception as exc:
        return _probe_failure(str(exc))


def probe_muse(harness_results: Dict[str, Dict[str, Any]],
               binary_exists: Optional[bool] = None) -> Dict[str, Any]:
    """Derive muse models from pi/omp `muse-code` entries (no paid calls).

    Never runs a paid API call: it only re-tags already-observed entries
    with route/pool `muse` and records whether the `muse` binary exists.
    """
    if isinstance(binary_exists, Exception):
        raise binary_exists
    exists = shutil.which("muse") is not None if binary_exists is None else bool(binary_exists)
    derived: List[Dict[str, Any]] = []
    by_bare: Dict[str, Dict[str, Any]] = {}
    order: List[str] = []
    for name in ("omp", "pi"):
        for model in (harness_results.get(name) or {}).get("models", []):
            if model.get("provider") != "muse-code":
                continue
            bare = model.get("bare", "")
            if not bare:
                continue
            if bare not in by_bare:
                entry = {
                    "harness": "muse", "provider": "muse-code", "bare": bare,
                    "wire": bare, "thinking_levels": list(model.get("thinking_levels") or []),
                    "thinking": model.get("thinking"),
                    "default_thinking": model.get("default_thinking") or "",
                    "context": model.get("context") or "",
                    "max_out": model.get("max_out") or "",
                    "images": model.get("images"),
                    "noise": is_noise("muse-code", bare, bare),
                    "source_harness": name,
                }
                by_bare[bare] = entry
                order.append(bare)
            else:
                # Never let an empty pi thinking_levels=[] shadow richer levels
                # another harness (typically omp) already reported.
                entry = by_bare[bare]
                levels = list(model.get("thinking_levels") or [])
                if levels and not entry["thinking_levels"]:
                    entry["thinking_levels"] = levels
                    entry["default_thinking"] = (
                        model.get("default_thinking") or _default_thinking(levels))
                    if entry.get("thinking") in (None, False):
                        entry["thinking"] = model.get("thinking")
    derived = [by_bare[bare] for bare in order]
    if not derived and not exists:
        return {"ok": False, "error": "muse binary not found and no muse-code entries observed",
                "models": [], "binary": False}
    return {"ok": True, "error": "", "models": derived, "binary": exists}


_ROUTE_HARNESS = {
    "pi": ("pi",),
    "omp": ("omp",),
    "muse": ("muse",),
    "grok": ("grok",),
    "agy": ("agy",),
    "kimi-cli": ("pi", "omp"),
}


def _split_wire(model: str) -> Tuple[str, str]:
    if "/" in (model or ""):
        provider, _, bare = model.partition("/")
        return provider.strip(), bare.strip()
    return "", (model or "").strip()


# ---------------------------------------------------------------------------
# Discovery + registry diff
# ---------------------------------------------------------------------------

def _safe_probe(name: str, func, *args: Any) -> Dict[str, Any]:
    try:
        rec = func(*args)
        return rec if isinstance(rec, dict) else _probe_failure(f"{name} returned invalid result")
    except Exception as exc:
        return _probe_failure(f"{name} probe failed: {exc}")


def _healthy_nonempty(results: Dict[str, Dict[str, Any]], harnesses: Tuple[str, ...]) -> bool:
    return any((results.get(h) or {}).get("ok")
               and (results.get(h) or {}).get("authoritative", True)
               and (results.get(h) or {}).get("models")
               for h in harnesses)


def _present_on(model: str, results: Dict[str, Dict[str, Any]],
                harnesses: Tuple[str, ...]) -> bool:
    provider, bare = _split_wire(model)
    for harness in harnesses:
        for entry in (results.get(harness) or {}).get("models", []):
            if provider:
                if model == entry.get("wire"):
                    return True
                if provider == entry.get("provider") and bare == entry.get("bare"):
                    return True
            else:
                if model == entry.get("wire") or model == entry.get("bare"):
                    return True
    return False


def _cached_budget_snapshot() -> Optional[Dict[str, Any]]:
    budget_dir = os.environ.get("AGY_BUDGET_DIR")
    if not budget_dir:
        xdg = os.environ.get("XDG_CACHE_HOME") or os.path.join(os.path.expanduser("~"), ".cache")
        budget_dir = os.path.join(xdg, "agent-budget")
    path = os.path.join(os.path.expanduser(budget_dir), "snapshot.json")
    try:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def _member_cli_binary(spec: Dict[str, Any], routes: Dict[str, Any]) -> str:
    route = str(spec.get("route") or "")
    rcfg = routes.get(route) if isinstance(routes.get(route), dict) else {}
    command = rcfg.get("command")
    binary = (str(command[0]) if isinstance(command, list) and command
              and isinstance(command[0], str) and command[0].strip() else "")
    if not binary:
        agent_cmd = spec.get("command")
        if isinstance(agent_cmd, list) and agent_cmd and isinstance(agent_cmd[0], str):
            binary = agent_cmd[0].strip()
    if not binary and isinstance(spec.get("binary"), str):
        binary = spec["binary"].strip()
    return binary


def scan_inactive_pools(
    registry: Optional[Dict[str, Any]],
    budget_snapshot: Optional[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Classify enabled-agent pools with no allowance or missing CLI binaries.

    Purely read-only: never mutates registry or persists changes to agents.json.
    """
    agents = registry.get("agents") if isinstance(registry, dict) else None
    if not isinstance(agents, dict):
        return []
    routes = registry.get("routes") if isinstance(registry.get("routes"), dict) else {}
    snap_pools = budget_snapshot.get("pools") if isinstance(budget_snapshot, dict) else None
    snap_pools = snap_pools if isinstance(snap_pools, dict) else {}
    snap_errors = budget_snapshot.get("errors") if isinstance(budget_snapshot, dict) else None
    snap_errors = snap_errors if isinstance(snap_errors, dict) else {}

    grouped: Dict[str, List[Tuple[str, Dict[str, Any]]]] = {}
    for aid, spec in agents.items():
        if not isinstance(spec, dict) or spec.get("enabled", True) is False:
            continue
        pool = str(spec.get("pool") or spec.get("route") or "").strip().lower()
        if pool:
            grouped.setdefault(pool, []).append((str(aid), spec))

    inactive: List[Dict[str, Any]] = []
    for pool in sorted(grouped):
        members = grouped[pool]
        ids = sorted(aid for aid, _ in members)
        pool_rec = snap_pools.get(pool)
        if not isinstance(pool_rec, dict):
            pool_rec = next((rec for key, rec in snap_pools.items()
                             if str(key).lower() == pool and isinstance(rec, dict)), {})
        no_allowance = pool_rec.get("allowance_unavailable") is True or any(
            str(key).lower() == pool and tag == "no_usage:no_allowance"
            for key, tag in snap_errors.items()
        )
        if no_allowance:
            inactive.append({
                "pool": pool,
                "reason": "no_subscription_allowance",
                "agents": ids,
                "detail": "Budget reports no subscription allowance for this pool.",
            })
            continue

        binaries: List[str] = []
        for _, spec in members:
            binary = _member_cli_binary(spec, routes)
            if not binary:
                binaries = []
                break
            binaries.append(binary)
        if binaries and all(shutil.which(binary) is None for binary in binaries):
            missing = sorted(set(binaries))
            inactive.append({
                "pool": pool,
                "reason": "cli_missing",
                "agents": ids,
                "detail": "CLI binary not found on PATH: " + ", ".join(missing),
            })
    return inactive


def scan_disabled_pools(
    registry: Optional[Dict[str, Any]],
    budget_snapshot: Optional[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Find fully disabled pools whose CLI route is back on PATH and allowance is not blocked.

    A pool counts as currently disabled when it has >=1 agents and every member has
    enabled is False. Reactivated means every member's CLI binary exists on PATH and
    budget_snapshot does not report allowance_unavailable/no_allowance (or the pool has
    positive remaining quota). Purely read-only: never mutates registry or writes files.
    """
    agents = registry.get("agents") if isinstance(registry, dict) else None
    if not isinstance(agents, dict):
        return []
    routes = registry.get("routes") if isinstance(registry.get("routes"), dict) else {}
    snap_pools = budget_snapshot.get("pools") if isinstance(budget_snapshot, dict) else None
    snap_pools = snap_pools if isinstance(snap_pools, dict) else {}
    snap_errors = budget_snapshot.get("errors") if isinstance(budget_snapshot, dict) else None
    snap_errors = snap_errors if isinstance(snap_errors, dict) else {}

    grouped: Dict[str, List[Tuple[str, Dict[str, Any]]]] = {}
    for aid, spec in agents.items():
        if not isinstance(spec, dict):
            continue
        pool = str(spec.get("pool") or spec.get("route") or "").strip().lower()
        if pool:
            grouped.setdefault(pool, []).append((str(aid), spec))

    reactivated: List[Dict[str, Any]] = []
    for pool in sorted(grouped):
        members = grouped[pool]
        if not members or any(spec.get("enabled", True) is not False for _, spec in members):
            continue
        binaries = [_member_cli_binary(spec, routes) for _, spec in members]
        if not all(binaries) or not all(shutil.which(b) is not None for b in binaries):
            continue
        pool_rec = snap_pools.get(pool)
        if not isinstance(pool_rec, dict):
            pool_rec = next((rec for key, rec in snap_pools.items()
                             if str(key).lower() == pool and isinstance(rec, dict)), {})
        no_allowance = pool_rec.get("allowance_unavailable") is True or any(
            str(key).lower() == pool and tag == "no_usage:no_allowance"
            for key, tag in snap_errors.items()
        )
        if no_allowance:
            continue
        reactivated.append({
            "pool": pool,
            "reason": "reactivated",
            "agents": sorted(aid for aid, _ in members),
            "detail": "CLI route is on PATH and subscription allowance is not blocked.",
        })
    return reactivated


def diff_probes(
    results: Dict[str, Dict[str, Any]],
    reg_mod=None,
    *,
    scanned_at: Optional[float] = None,
    budget_snapshot: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Diff previously collected harness probe results against current agents.json."""
    rmod = reg_mod or _load_registry_mod()
    if hasattr(rmod, "_config_path"):
        registry = rmod.load_registry(rmod._config_path("agents.json", "AGY_AGENTS_REGISTRY", fallback=True))
    else:
        registry = rmod.load_registry()
    agents = registry.get("agents", {}) if isinstance(registry, dict) else {}

    harnesses = {}
    for name, rec in results.items():
        harnesses[name] = {
            "ok": bool(rec.get("ok")), "error": rec.get("error") or "",
            "count": len(rec.get("models", [])),
            **({"source": rec["source"]} if rec.get("source") else {}),
            **({"binary": rec["binary"]} if "binary" in rec else {}),
        }

    for _hname, _rec in results.items():
        if _hname in ("pi", "omp"):
            _models = (_rec or {}).get("models", [])
            if _models:
                _apply_tiered_sibling_rule(_models)

    registered_ids = set(agents)
    wire_pools: Dict[Tuple[str, str], set] = {}
    bare_pools: Dict[str, set] = {}
    for spec in agents.values():
        spec = spec or {}
        model = spec.get("model") or ""
        if not model:
            continue
        pool = spec.get("pool") or ""
        prov, bare = _split_wire(model)
        if prov:
            # Provider-qualified registrations only suppress the exact wire
            # model on harnesses served by the agent's own route, so the same
            # bare model/pool on a different harness still surfaces.
            route = spec.get("route") or ""
            for h in (_ROUTE_HARNESS.get(route)
                      or ((route,) if route else ("",))):
                wire_pools.setdefault((h, model), set()).add(pool)
        elif bare:
            # Bare native-route registrations keep suppressing same-pool
            # cross-harness proxy duplicates (muse-code/*, antigravity/*).
            bare_pools.setdefault(bare, set()).add(pool)

    def _entry_pool(entry: Dict[str, Any]) -> str:
        return entry.get("suggested_pool") or suggested_pool(
            entry.get("harness", ""), entry.get("provider", ""))

    def _pool_registered(pools: Optional[set], pool: str) -> bool:
        if not pools:
            return False
        return not pool or "" in pools or pool in pools

    # Backfill native thinking levels onto pi entries (whose table only shows
    # yes/no) from a matching omp entry sharing the same (pool, bare) model.
    # Caller dicts are left untouched: enriched entries are shallow copies.
    pi_rec = results.get("pi") or {}
    pi_models = pi_rec.get("models", [])
    omp_models = (results.get("omp") or {}).get("models", [])
    if pi_models and omp_models:
        omp_levels: Dict[Tuple[str, str], Tuple[List[str], str]] = {}
        for entry in omp_models:
            levels = entry.get("thinking_levels") or []
            if not levels:
                continue
            key = (_entry_pool(entry), entry.get("bare") or "")
            if key not in omp_levels:
                omp_levels[key] = (list(levels), entry.get("default_thinking") or "")
        enriched_pi: Optional[List[Dict[str, Any]]] = None
        for idx, entry in enumerate(pi_models):
            if entry.get("thinking") is True and not entry.get("thinking_levels"):
                match = omp_levels.get((_entry_pool(entry), entry.get("bare") or ""))
                if match:
                    if enriched_pi is None:
                        enriched_pi = list(pi_models)
                    copied = dict(entry)
                    copied["thinking_levels"] = list(match[0])
                    copied["default_thinking"] = match[1] or _default_thinking(match[0])
                    enriched_pi[idx] = copied
        if enriched_pi is not None:
            results = dict(results)
            results["pi"] = dict(pi_rec)
            results["pi"]["models"] = enriched_pi

    def _entry_registered(entry: Dict[str, Any],
                          pool: Optional[str] = None) -> bool:
        entry_pool = _entry_pool(entry) if pool is None else pool
        wire = entry.get("wire") or ""
        harness = entry.get("harness") or ""
        if _pool_registered(wire_pools.get((harness, wire)), entry_pool):
            return True
        bare = entry.get("bare") or ""
        return _pool_registered(bare_pools.get(bare), entry_pool)

    registered_status: List[Dict[str, Any]] = []
    stale_agents: List[Dict[str, Any]] = []
    for agent_id, spec in agents.items():
        spec = spec or {}
        route, pool_name, model = spec.get("route", ""), spec.get("pool", ""), spec.get("model") or ""
        harnesses_for_route = _ROUTE_HARNESS.get(route, ())
        if not model or not harnesses_for_route:
            present: Any = "implicit"
        elif route == "claude" and (model in IMPLICIT_CLAUDE_MODELS or "/" not in model):
            present = "implicit"
        else:
            present = _present_on(model, results, harnesses_for_route)
        registered_status.append({
            "agent_id": agent_id, "route": route, "pool": pool_name,
            "model": model, "present": present,
        })
        if present is False and _healthy_nonempty(results, harnesses_for_route):
            stale_agents.append({"agent_id": agent_id, "route": route, "model": model})

    # Group non-noise discovered models by (provider, stem) for upgrades.
    families: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for rec in results.values():
        for entry in rec.get("models", []):
            if entry.get("noise"):
                continue
            stem, ver = version_key(entry.get("bare", ""))
            if not ver:
                continue
            families.setdefault((entry.get("provider", ""), stem), []).append(entry)
    upgrades: List[Dict[str, Any]] = []
    for agent_id, spec in agents.items():
        spec = spec or {}
        model = spec.get("model") or ""
        if not model:
            continue
        reg_prov, reg_bare = _split_wire(model)
        reg_stem, reg_ver = version_key(reg_bare)
        if not reg_ver:
            continue
        route_harnesses = set(_ROUTE_HARNESS.get(spec.get("route", ""), ()))
        candidates: List[Dict[str, Any]] = []
        for (prov, stem), entries in families.items():
            if stem != reg_stem:
                continue
            if reg_prov and prov and reg_prov != prov:
                continue
            candidates.extend(entries)
        # Prefer the agent's own route harness, then highest version.
        width = 0
        for entry in candidates:
            width = max(width, len(version_key(entry.get("bare", ""))[1]))

        def _cand_key(entry: Dict[str, Any]):
            ver = version_key(entry.get("bare", ""))[1]
            padded = ver + (0,) * (width - len(ver))
            return (entry.get("harness") not in route_harnesses,
                    tuple(-n for n in padded))

        candidates.sort(key=_cand_key)
        agent_pool = spec.get("pool") or ""
        best: Optional[Dict[str, Any]] = None
        best_ver: Tuple[int, ...] = reg_ver
        for entry in candidates:
            if agent_pool and _entry_pool(entry) != agent_pool:
                continue
            if _entry_registered(entry, pool=agent_pool or None):
                continue
            cand_ver = version_key(entry.get("bare", ""))[1]
            if compare_versions(cand_ver, best_ver) > 0:
                best, best_ver = entry, cand_ver
                if entry.get("harness") in route_harnesses:
                    break
        if best is not None:
            suggested_model = best.get("wire") or best.get("bare")
            from_v = ".".join(map(str, reg_ver))
            to_v = ".".join(map(str, best_ver))
            src_h = best.get("harness", "")
            upgrades.append({
                "agent_id": agent_id, "route": spec.get("route", ""),
                "current": model, "suggested": suggested_model,
                "current_model": model, "suggested_model": suggested_model,
                "from_version": from_v, "to_version": to_v,
                "source_harness": src_h,
                "thinking_levels": list(best.get("thinking_levels") or []),
                "default_thinking": best.get("default_thinking") or "",
                "context": best.get("context") or "",
                "reason": f"{from_v} -> {to_v} via {src_h}" if src_h else f"{from_v} -> {to_v}",
            })
    upgrades.sort(key=lambda u: u["agent_id"])

    taken = set(registered_ids)
    new_models: List[Dict[str, Any]] = []
    for rec in results.values():
        for entry in rec.get("models", []):
            if _entry_registered(entry):
                continue
            harness = entry.get("harness", "")
            provider = entry.get("provider", "")
            pool = entry.get("suggested_pool") or suggested_pool(harness, provider)
            slug = suggested_id(entry.get("bare", ""), taken, pool=pool, harness=harness)
            taken.add(slug)
            new_models.append({
                "harness": harness, "provider": provider,
                "model": entry.get("wire") or entry.get("bare"),
                "suggested_id": slug, "suggested_route": harness,
                "suggested_pool": pool,
                "thinking_levels": list(entry.get("thinking_levels") or []),
                "default_thinking": entry.get("default_thinking") or "",
                "context": entry.get("context") or "",
                "images": entry.get("images"),
                "noise": bool(entry.get("noise")),
            })
    new_models.sort(key=lambda m: (m["noise"], m["harness"], m["model"]))

    known_tokens: set = set()
    for spec in agents.values():
        spec = spec or {}
        if spec.get("pool"):
            known_tokens.add(str(spec["pool"]).lower())
        if spec.get("route"):
            known_tokens.add(str(spec["route"]).lower())
        model = spec.get("model") or ""
        if "/" in model:
            known_tokens.add(_split_wire(model)[0].lower())
    new_providers: List[str] = []
    for name in ("pi", "omp"):
        for entry in (results.get(name) or {}).get("models", []):
            provider = entry.get("provider", "")
            if not provider or _is_noise_provider(provider):
                continue
            low = provider.lower()
            if any(low == tok or low.startswith(tok) or tok.startswith(low) for tok in known_tokens):
                continue
            if provider not in new_providers:
                new_providers.append(provider)
    new_providers.sort()

    # Flag registered agents whose configured thinking_levels contain levels
    # the native harness catalog does not support. Intentional safety caps
    # (configured is a strict subset of native) never appear here.
    thinking_mismatches: List[Dict[str, Any]] = []
    for agent_id, spec in agents.items():
        spec = spec or {}
        configured = [str(lv) for lv in (spec.get("thinking_levels") or []) if str(lv).strip()]
        if not configured:
            continue
        route = spec.get("route") or ""
        model = spec.get("model") or ""
        harnesses_for_route = _ROUTE_HARNESS.get(route, ())
        if not model or not harnesses_for_route:
            continue
        provider, bare = _split_wire(model)
        native: Optional[List[str]] = None
        for harness in harnesses_for_route:
            rec = results.get(harness) or {}
            if not (rec.get("ok") and rec.get("authoritative", True)):
                continue
            for entry in rec.get("models", []):
                levels = entry.get("thinking_levels") or []
                if not levels:
                    continue
                if provider:
                    matched = (model == entry.get("wire")) or (
                        provider == entry.get("provider") and bare == entry.get("bare"))
                else:
                    matched = model in (entry.get("wire"), entry.get("bare"))
                if matched:
                    native = list(levels)
                    break
            if native:
                break
        if not native:
            continue
        native_set = {lv.lower() for lv in native}
        unsupported = [lv for lv in configured if lv.lower() not in native_set]
        if unsupported:
            thinking_mismatches.append({
                "agent_id": agent_id, "route": route, "model": model,
                "configured": configured, "native": native,
                "unsupported": unsupported,
            })
    thinking_mismatches.sort(key=lambda m: m["agent_id"])

    return {
        "scanned_at": time.time() if scanned_at is None else float(scanned_at),
        "harnesses": harnesses,
        "registered_status": registered_status,
        "stale_agents": stale_agents,
        "upgrades": upgrades,
        "new_models": new_models,
        "new_providers": new_providers,
        "thinking_mismatches": thinking_mismatches,
        "inactive_pools": scan_inactive_pools(
            registry,
            budget_snapshot if budget_snapshot is not None else _cached_budget_snapshot(),
        ),
        "reactivated_pools": scan_disabled_pools(
            registry,
            budget_snapshot if budget_snapshot is not None else _cached_budget_snapshot(),
        ),
    }


ALL_HARNESSES = ("pi", "omp", "agy", "grok", "muse")


def collect_probes(*, timeout_s: float = DEFAULT_TIMEOUT_S,
                   probes: Optional[Dict[str, Any]] = None,
                   harnesses: Optional[Iterable[str]] = None) -> Dict[str, Dict[str, Any]]:
    """Run read-only harness probes concurrently and return raw per-harness results.

    When `harnesses` is provided (non-empty), only the requested harnesses are
    probed (`muse` derives from `pi`/`omp`, so requesting `muse` alone probes
    `pi` and `omp` to derive it without returning unrequested harnesses unless
    also requested).
    """
    injected = dict(probes or {})
    if harnesses is not None:
        wanted = {str(h).strip().lower() for h in harnesses if str(h).strip().lower() in ALL_HARNESSES}
    else:
        wanted = set(ALL_HARNESSES)
    if not wanted:
        wanted = set(ALL_HARNESSES)

    run_set = set(wanted) - {"muse"}
    if "muse" in wanted and "pi" not in run_set and "omp" not in run_set:
        run_set.update(("pi", "omp"))

    probe_fns = {
        "pi": probe_pi,
        "omp": probe_omp,
        "agy": probe_agy,
        "grok": probe_grok,
    }
    raw_results: Dict[str, Dict[str, Any]] = {}
    if run_set:
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(4, len(run_set))) as pool:
            futures = {
                name: pool.submit(_safe_probe, name, probe_fns[name], timeout_s, injected.get(name))
                for name in ("pi", "omp", "agy", "grok") if name in run_set
            }
            raw_results = {name: fut.result() for name, fut in futures.items()}
    results = {name: raw_results[name] for name in ("pi", "omp", "agy", "grok") if name in wanted and name in raw_results}
    if "muse" in wanted:
        results["muse"] = _safe_probe(
            "muse", probe_muse, raw_results, injected.get("muse_exists"))
    return results


def discover_all(reg_mod=None, *, timeout_s: float = DEFAULT_TIMEOUT_S,
                 probes: Optional[Dict[str, Any]] = None,
                 harnesses: Optional[Iterable[str]] = None,
                 budget_snapshot: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Probe harnesses concurrently (all by default) and diff against the registry.

    `probes` maps harness names to injected raw outputs for deterministic
    tests: `pi`/`omp`/`grok` take stdout strings (or an Exception to
    simulate failure), `agy` takes {"cache", "output", "now"} or a stdout
    string, and `muse_exists` takes a bool for binary presence.
    """
    results = collect_probes(timeout_s=timeout_s, probes=probes, harnesses=harnesses)
    return diff_probes(results, reg_mod=reg_mod, scanned_at=time.time(),
                       budget_snapshot=budget_snapshot)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _render_human(result: Dict[str, Any], show_noise: bool = False) -> str:
    lines: List[str] = []
    lines.append("harness  ok     count  note")
    for name in ("pi", "omp", "agy", "grok", "muse"):
        if name not in result["harnesses"]:
            continue
        rec = result["harnesses"].get(name, {})
        ok = "yes" if rec.get("ok") else "NO"
        note = rec.get("source", "") or (rec.get("error", "")[:60] if not rec.get("ok") else "")
        if "binary" in rec:
            note = (note + " " if note else "") + f"muse-bin={'yes' if rec['binary'] else 'no'}"
        lines.append(f"{name:<8} {ok:<6} {rec.get('count', 0):<6} {note}")
    lines.append("")
    lines.append("registered agents (present: yes / NO / implicit)")
    for row in result["registered_status"]:
        present = row["present"]
        flag = "implicit" if present == "implicit" else ("yes" if present else "NO")
        lines.append(f"  {row['agent_id']:<10} {row['route']:<6} {row['model'] or '(implicit model)':<32} {flag}")
    if result["stale_agents"]:
        lines.append("")
        lines.append("STALE (explicit model missing on a healthy harness):")
        for row in result["stale_agents"]:
            lines.append(f"  ! {row['agent_id']} route={row['route']} model={row['model']}")
    if result.get("thinking_mismatches"):
        lines.append("")
        lines.append("THINKING MISMATCHES (configured levels unsupported natively):")
        for row in result["thinking_mismatches"]:
            lines.append(
                f"  ! {row['agent_id']} route={row['route']} model={row['model']} "
                f"unsupported={','.join(row['unsupported'])} "
                f"(configured: {','.join(row['configured'])}; native: {','.join(row['native'])})")
    if result["upgrades"]:
        lines.append("")
        lines.append("UPGRADES (newer numeric version in the same family):")
        for row in result["upgrades"]:
            lines.append(f"  ^ {row['agent_id']}: {row['current']} -> {row['suggested']} "
                         f"({row['from_version']} -> {row['to_version']} via {row['source_harness']})")
    fresh = [m for m in result["new_models"] if show_noise or not m["noise"]]
    hidden = len(result["new_models"]) - len(fresh)
    lines.append("")
    lines.append(f"new models ({len(fresh)} shown{'' if show_noise else f', {hidden} noise hidden -- use --all'})")
    for model in fresh:
        levels = ",".join(model["thinking_levels"]) or "-"
        noise = " [noise]" if model["noise"] else ""
        lines.append(f"  + {model['harness']:<5} {model['model']:<36} "
                     f"id={model['suggested_id']} pool={model['suggested_pool']} think={levels}{noise}")
    if result["new_providers"]:
        lines.append("")
        lines.append("new providers: " + ", ".join(result["new_providers"]))
    if result.get("inactive_pools"):
        lines.append("")
        lines.append("INACTIVE / UNSUBSCRIBED POOLS:")
        for row in result["inactive_pools"]:
            lines.append(f"  ! {row['pool']} ({row['reason']}): {', '.join(row['agents'])}")
    return "\n".join(lines) + "\n"


def run_self_tests() -> int:
    global _run
    tests: List[Tuple[str, bool]] = []

    def check(name: str, ok: bool) -> None:
        tests.append((name, bool(ok)))

    # -- pi parser ------------------------------------------------------
    pi_text = (
        "provider       model            context   max-out   thinking   images\n"
        "openai-codex   gpt-6.1-sol      500K      128K      yes        yes\n"
        "openai-codex   gpt-6-astra      272K      128K      yes        yes\n"
        "kimi-coding    k3               1M        131K      no         yes\n"
    )
    pi_models = parse_pi_list_models(pi_text)
    check("pi parser reads provider/model/context/max-out/thinking/images columns",
          len(pi_models) == 3
          and pi_models[0]["wire"] == "openai-codex/gpt-6.1-sol"
          and pi_models[0]["thinking"] is True and pi_models[0]["images"] is True
          and pi_models[2]["wire"] == "kimi-coding/k3"
          and pi_models[2]["thinking"] is False)
    ansi_pi = "\x1b[32mopenai-codex\x1b[0m   gpt-6-sol      272K      128K      yes        yes\n"
    ansi_models = parse_pi_list_models(
        "provider  model  context  max-out  thinking  images\n" + ansi_pi)
    check("pi parser strips ANSI escapes",
          len(ansi_models) == 1 and ansi_models[0]["wire"] == "openai-codex/gpt-6-sol")

    # -- omp parser -----------------------------------------------------
    omp_text = (
        "openai-codex (2)\n"
        "│ model       │ context │ max-out │ thinking                │ images │\n"
        "│ gpt-6-astra │ 272K    │ 128K    │ low,medium,high,xhigh   │ yes    │\n"
        "│ gpt-6.3-astra │ 272K  │ 128K    │ low,medium,high,xhigh,max │ yes  │\n"
        "\n"
        "muse-code (1)\n"
        "| model | context | max-out | thinking | images |\n"
        "| muse-ember-1.1 | 1M | 128K | minimal,low,medium,high | no |\n"
    )
    omp_models = parse_omp_models(omp_text)
    check("omp parser reads section headers and box-table rows",
          len(omp_models) == 3
          and omp_models[0]["wire"] == "openai-codex/gpt-6-astra"
          and omp_models[0]["thinking_levels"] == ["low", "medium", "high", "xhigh"]
          and omp_models[0]["images"] is True)
    check("omp parser accepts pipe-separated rows too",
          omp_models[2]["wire"] == "muse-code/muse-ember-1.1"
          and omp_models[2]["thinking_levels"] == ["minimal", "low", "medium", "high"]
          and omp_models[2]["images"] is False)
    dash_models = parse_omp_models(
        "xai (1)\n│ model │ context │ max-out │ thinking │ images │\n"
        "│ grok-4.6 │ 500K │ 500K │ - │ yes │\n")
    check("omp dash thinking cell means unknown levels, not an error",
          len(dash_models) == 1 and dash_models[0]["thinking_levels"] == []
          and dash_models[0]["thinking"] is None)

    # -- omp JSON parser + provider-bleed regressions ---------------------
    omp_json_payload = {
        "models": [
            {"provider": "colab-g4", "kind": "chat", "id": "qwen38-abl",
             "selector": "colab-g4/qwen38-abl", "contextWindow": 200000,
             "maxTokens": 32768, "reasoning": True,
             "thinking": ["minimal", "low", "medium", "high"], "input": ["text"]},
            {"provider": "kimi-code", "kind": "chat", "id": "k3",
             "selector": "kimi-code/k3", "contextWindow": 1048576,
             "maxTokens": 131072, "reasoning": True,
             "thinking": ["max", "low", "high", "low"], "input": ["text", "image"]},
            {"provider": "local-hymt2", "kind": "chat",
             "id": "/models/mlx-community/Hy-MT2-7B-8bit",
             "selector": "local-hymt2/Hy-MT2-7B-8bit", "contextWindow": 262144,
             "maxTokens": 16384, "reasoning": False, "thinking": None,
             "input": ["text"]},
            {"provider": "muse-code", "kind": "chat", "id": "muse-spark-1.3",
             "selector": "muse-code/muse-spark-1.3", "contextWindow": 1000000,
             "maxTokens": 128000, "reasoning": True,
             "thinking": ["xhigh", "minimal", "low", "medium", "high", "max"],
             "input": ["text"]},
            {"provider": "openai-codex", "kind": "chat", "id": "gpt-6.3-astra",
             "selector": "openai-codex/gpt-6.3-astra", "contextWindow": 272000,
             "maxTokens": 128000, "reasoning": True,
             "thinking": ["low", "medium", "high", "xhigh", "max", "persistent"],
             "input": ["text", "image"]},
            {"provider": "xai-oauth", "kind": "chat", "id": "grok-4.7",
             "selector": "xai-oauth/grok-4.7", "contextWindow": 500000,
             "maxTokens": 500000, "reasoning": True,
             "thinking": ["minimal", "low", "medium", "high", "xhigh"],
             "input": ["text", "image"]},
            {"provider": "xai-oauth", "kind": "chat", "id": "grok-4.20-0309-reasoning",
             "selector": "xai-oauth/grok-4.20-0309-reasoning", "contextWindow": 1000000,
             "maxTokens": 1000000, "reasoning": True, "thinking": None,
             "input": ["text", "image"]},
            {"provider": "openai-codex", "kind": "chat", "id": "small-ctx",
             "selector": "openai-codex/small-ctx", "contextWindow": 512,
             "maxTokens": None, "reasoning": None, "thinking": None,
             "input": None},
            {"provider": "", "id": "missing-provider"},
            {"provider": "openai-codex", "id": "   "},
            "not-a-dict",
        ]
    }
    omp_json_text = json.dumps(omp_json_payload)
    omp_json_models = parse_omp_models_json(omp_json_text)
    json_by_wire = {m["wire"]: m for m in (omp_json_models or [])}
    check("omp JSON parser reads all 6 providers and skips invalid entries",
          omp_json_models is not None and len(omp_json_models) == 8
          and json_by_wire["colab-g4/qwen38-abl"]["context"] == "200K"
          and json_by_wire["kimi-code/k3"]["context"] == "1M"
          and json_by_wire["kimi-code/k3"]["max_out"] == "131K"
          and json_by_wire["openai-codex/gpt-6.3-astra"]["context"] == "272K"
          and json_by_wire["openai-codex/gpt-6.3-astra"]["max_out"] == "128K"
          and json_by_wire["local-hymt2//models/mlx-community/Hy-MT2-7B-8bit"]["max_out"] == "16K"
          and json_by_wire["openai-codex/small-ctx"]["context"] == "512"
          and json_by_wire["openai-codex/small-ctx"]["max_out"] == "")
    check("omp JSON parser normalizes thinking levels, default, and images",
          json_by_wire["kimi-code/k3"]["thinking_levels"] == ["low", "high", "max"]
          and json_by_wire["kimi-code/k3"]["default_thinking"] == "high"
          and json_by_wire["kimi-code/k3"]["images"] is True
          and json_by_wire["openai-codex/gpt-6.3-astra"]["thinking_levels"] == [
              "low", "medium", "high", "xhigh", "max", "persistent"]
          and json_by_wire["openai-codex/gpt-6.3-astra"]["default_thinking"] == "xhigh"
          and json_by_wire["xai-oauth/grok-4.20-0309-reasoning"]["thinking"] is True
          and json_by_wire["xai-oauth/grok-4.20-0309-reasoning"]["thinking_levels"] == []
          and json_by_wire["local-hymt2//models/mlx-community/Hy-MT2-7B-8bit"]["thinking"] is False
          and json_by_wire["local-hymt2//models/mlx-community/Hy-MT2-7B-8bit"]["images"] is False
          and json_by_wire["openai-codex/small-ctx"]["thinking"] is None
          and json_by_wire["openai-codex/small-ctx"]["images"] is None)
    check("omp JSON parser rejects non-JSON and non-models payloads",
          parse_omp_models_json("not json") is None
          and parse_omp_models_json("[]") is None
          and parse_omp_models_json('{"models": {}}') is None
          and parse_omp_models_json("{}") is None)

    display_sections = [
        ("colab-g4 (1)", "colab-g4", [("qwen38-abl", "200K", "33K", "minimal,low,medium,high", "no")]),
        ("Kimi Code (China) (6)", "kimi-code", [
            ("k3", "1M", "131K", "low,high,max", "yes"),
            ("k3-256k", "262K", "131K", "low,high,max", "yes"),
            ("k3.1-pro", "1M", "131K", "low,high,max", "yes"),
            ("k3.1-pro-highspeed", "1M", "131K", "low,high,max", "yes"),
            ("kimi-for-coding", "1M", "33K", "low,high,max", "yes"),
            ("kimi-for-coding-highspeed", "262K", "33K", "yes", "yes"),
        ]),
        ("local-hymt2 (1)", "local-hymt2", [
            ("/models/mlx-community/Hy-MT2-7B-8bit", "262K", "16K", "-", "no"),
        ]),
        ("Muse Code (Subscription) (15)", "muse-code", [
            (f"muse-spark-1.{i}", "1M", "128K", "minimal,low,medium,high", "no")
            for i in range(15)
        ]),
        ("OpenAI Codex (9)", "openai-codex", [
            ("gpt-6.3-astra", "272K", "128K", "low,medium,high,xhigh,max,persistent", "yes"),
            ("gpt-6.1-sol", "500K", "128K", "low,medium,high,xhigh,max", "yes"),
        ]),
        ("xAI Grok OAuth (11)", "xai-oauth", [
            ("grok-4.7", "500K", "500K", "minimal,low,medium,high,xhigh", "yes"),
            ("grok-4.5", "500K", "500K", "minimal,low,medium,high", "yes"),
        ]),
    ]
    display_table_lines: List[str] = []
    for header, _slug, rows in display_sections:
        display_table_lines.append(header)
        display_table_lines.append("┌──────┬─────────┬─────────┬──────────┬────────┐")
        display_table_lines.append("│ model │ context │ max-out │ thinking │ images │")
        display_table_lines.append("├──────┼─────────┼─────────┼──────────┼────────┤")
        for bare, ctx, mx, think, img in rows:
            display_table_lines.append(f"│ {bare} │ {ctx} │ {mx} │ {think} │ {img} │")
        display_table_lines.append("└──────┴─────────┴─────────┴──────────┴────────┘")
        display_table_lines.append("")
    display_table = "\n".join(display_table_lines)
    display_models = parse_omp_models(display_table)
    display_wires = {m["wire"] for m in display_models}
    display_counts = {
        slug: sum(1 for m in display_models if m["provider"] == slug)
        for _h, slug, rows in display_sections for _ in [len(rows)]
    }
    check("omp display section headers normalize to canonical slugs with zero provider bleed",
          len(display_models) == 1 + 6 + 1 + 15 + 2 + 2
          and display_counts == {
              "colab-g4": 1, "kimi-code": 6, "local-hymt2": 1,
              "muse-code": 15, "openai-codex": 2, "xai-oauth": 2,
          }
          and "kimi-code/k3" in display_wires
          and "colab-g4/k3" not in display_wires
          and "openai-codex/gpt-6.3-astra" in display_wires
          and "local-hymt2/gpt-6.3-astra" not in display_wires
          and "xai-oauth/grok-4.7" in display_wires)

    bleed_table = (
        "OpenAI Codex (9)\n"
        "┌──────┬─────────┐\n"
        "│ model │ context │\n"
        "├──────┼─────────┤\n"
        "│ gpt-6.3-astra │ 272K │\n"
        "└──────┴─────────┘\n"
        "\n"
        "Mystery Provider Header\n"
        "┌──────┬─────────┐\n"
        "│ model │ context │\n"
        "├──────┼─────────┤\n"
        "│ leaked-a │ 1M │\n"
        "└──────┴─────────┘\n"
        "\n"
        "┌──────┬─────────┐\n"
        "│ model │ context │\n"
        "├──────┼─────────┤\n"
        "│ leaked-b │ 1M │\n"
        "└──────┴─────────┘\n"
        "\n"
        "Custom Vendor (2)\n"
        "| model | context |\n"
        "| custom-1 | 512K |\n"
    )
    bleed_models = parse_omp_models(bleed_table)
    check("omp unknown or missing section headers never inherit previous provider",
          [m["wire"] for m in bleed_models] == [
              "openai-codex/gpt-6.3-astra", "custom-vendor/custom-1"])

    json_probe = probe_omp(raw=omp_json_text)
    table_probe = probe_omp(raw=display_table)
    check("probe_omp accepts JSON and table raw payloads",
          json_probe["ok"] and json_probe.get("source") == "json"
          and len(json_probe["models"]) == 8
          and table_probe["ok"] and table_probe.get("source") == "table"
          and any(m["wire"] == "openai-codex/gpt-6.3-astra" and not m["noise"]
                  for m in table_probe["models"]))

    orig_run = _run
    run_calls: List[List[str]] = []
    try:
        def _fake_run_json_ok(cmd: List[str], timeout_s: float, env: Any = None) -> str:
            run_calls.append(cmd)
            return omp_json_text

        _run = _fake_run_json_ok
        live_json = probe_omp(raw=None)
        json_calls = list(run_calls)

        run_calls.clear()

        def _fake_run_fallback(cmd: List[str], timeout_s: float, env: Any = None) -> str:
            run_calls.append(cmd)
            if cmd[-1] == "--json":
                raise RuntimeError("older omp without --json")
            return display_table

        _run = _fake_run_fallback
        fallback_probe = probe_omp(raw=None)
        fallback_calls = list(run_calls)
    finally:
        _run = orig_run
    check("probe_omp prefers --json and falls back to table on --json failure",
          live_json["ok"] and live_json.get("source") == "json"
          and json_calls == [["omp", "models", "--json"]]
          and fallback_probe["ok"] and fallback_probe.get("source") == "table"
          and len(fallback_probe["models"]) == len(display_models)
          and fallback_calls == [["omp", "models", "--json"], ["omp", "models"]])

    # -- agy cache collapse ---------------------------------------------
    now = time.time()
    cache = {
        "expiresAt": int((now + 3600) * 1000),
        "data": [
            {"id": "gemini-4-carbon-high", "modelProvider": "MODEL_PROVIDER_GOOGLE"},
            {"id": "gemini-4-carbon-medium", "modelProvider": "MODEL_PROVIDER_GOOGLE"},
            {"id": "gemini-4-carbon-low", "modelProvider": "MODEL_PROVIDER_GOOGLE"},
            {"id": "claude-opus-5-5-high", "modelProvider": "MODEL_PROVIDER_ANTHROPIC"},
            {"id": "claude-opus-5-5-medium", "modelProvider": "MODEL_PROVIDER_ANTHROPIC"},
            {"id": "claude-opus-5-5-low", "modelProvider": "MODEL_PROVIDER_ANTHROPIC"},
            {"id": "gemini-4-hydrogen-tiered-high", "modelProvider": "MODEL_PROVIDER_GOOGLE"},
            {"id": "gemini-pro-orchestrator", "modelProvider": "MODEL_PROVIDER_GOOGLE"},
        ],
    }
    agy_models = parse_agy_cache(cache)
    by_wire = {m["wire"]: m for m in agy_models}
    check("agy cache collapses effort suffixes onto base ids",
          by_wire["gemini-4-carbon"]["thinking_levels"] == ["low", "medium", "high"]
          and by_wire["gemini-4-carbon"]["provider"] == "google"
          and by_wire["gemini-4-carbon"]["suggested_pool"] == "agy"
          and by_wire["claude-opus-5-5"]["thinking_levels"] == ["low", "medium", "high"]
          and by_wire["claude-opus-5-5"]["provider"] == "anthropic"
          and by_wire["claude-opus-5-5"]["suggested_pool"] == "agy-3p")
    check("agy cache flags -tiered and orchestrator entries as noise",
          is_noise("", "gemini-4-hydrogen-tiered-high")
          and is_noise("", "gemini-pro-orchestrator")
          and "gemini-4-hydrogen-tiered-high" in by_wire
          and "gemini-pro-orchestrator" in by_wire)
    stale_cache = {"lastRefreshed": int((now - 48 * 3600) * 1000), "data": []}
    check("agy cache freshness honors expiresAt/lastRefreshed",
          _agy_cache_fresh(cache, now) and not _agy_cache_fresh(stale_cache, now)
          and not _agy_cache_fresh({}, now))
    agy_probe = probe_agy(raw={"cache": stale_cache,
                               "output": "gemini-4-neon-high\ngemini-4-neon-low\n",
                               "now": now})
    check("agy probe falls back to models output when cache is stale",
          agy_probe["ok"] and agy_probe.get("source") == "models"
          and agy_probe["models"][0]["wire"] == "gemini-4-neon"
          and agy_probe["models"][0]["thinking_levels"] == ["low", "high"])

    # -- agy models output ----------------------------------------------
    agy_text = (
        "I1211 19:44:51.603461 server.go:3345] Starting language server\n"
        "ERROR: logging before init\n"
        "gemini-4-carbon-high\n"
        "claude-sonnet-5-5-medium\n"
        "List available models\n"
    )
    parsed_agy = parse_agy_models(agy_text)
    check("agy models parser skips glog noise and infers providers",
          {m["wire"] for m in parsed_agy} == {"gemini-4-carbon", "claude-sonnet-5-5"}
          and parsed_agy[0]["provider"] == "google"
          and parsed_agy[1]["provider"] == "anthropic")

    # -- grok parser ----------------------------------------------------
    grok_text = (
        "You are logged in with grok.com.\n\nDefault model: grok-4.7\n\n"
        "Available models:\n  * grok-4.7 (default)\n  - grok-4.6\n"
        "  - local-qwen38\n"
    )
    grok_models = parse_grok_models(grok_text)
    check("grok parser reads * default and - lines",
          len(grok_models) == 3 and grok_models[0]["wire"] == "grok-4.7"
          and grok_models[0]["default"] is True and grok_models[1]["default"] is False)

    # -- muse derivation ------------------------------------------------
    muse_rec = probe_muse({"pi": {"models": []},
                           "omp": {"models": [
                               {"provider": "muse-code", "bare": "muse-spark-1.3",
                                "wire": "muse-code/muse-spark-1.3", "thinking_levels": ["max"],
                                "thinking": True, "default_thinking": "max",
                                "context": "1M", "max_out": "128K", "images": False}]}},
                          binary_exists=True)
    check("muse probe re-tags muse-code entries with route/pool muse",
          muse_rec["ok"] and muse_rec["binary"] is True
          and len(muse_rec["models"]) == 1
          and muse_rec["models"][0]["harness"] == "muse"
          and muse_rec["models"][0]["wire"] == "muse-spark-1.3"
          and suggested_pool("muse", "muse-code") == "muse")
    muse_missing = probe_muse({"pi": {"models": []}, "omp": {"models": []}},
                              binary_exists=False)
    check("muse probe fails gracefully with no binary and no entries",
          not muse_missing["ok"] and muse_missing["models"] == [])

    # -- pi-ai catalog thinking levels ------------------------------------
    kimi_def = {"reasoning": True, "thinkingLevelMap": {
        "off": None, "minimal": None, "low": "low", "medium": None,
        "high": "high", "xhigh": None, "max": "max"}}
    carbon_def = {"reasoning": True, "thinkingLevelMap": {
        "off": None, "minimal": None, "low": "low", "medium": "medium",
        "high": "high", "xhigh": None, "max": None}}
    lite_def = {"reasoning": True, "thinkingLevelMap": {
        "off": None, "minimal": "minimal", "low": "low", "medium": "medium",
        "high": "high", "xhigh": None, "max": None}}
    check("_pi_supported_thinking_levels mirrors pi-ai getSupportedThinkingLevels",
          _pi_supported_thinking_levels(kimi_def) == ["low", "high", "max"]
          and _pi_supported_thinking_levels(carbon_def) == ["low", "medium", "high"]
          and _pi_supported_thinking_levels(lite_def) == ["minimal", "low", "medium", "high"]
          and _pi_supported_thinking_levels(
              {"reasoning": False, "thinkingLevelMap": kimi_def["thinkingLevelMap"]}) == []
          and _pi_supported_thinking_levels({}) == [])
    pi_cat_probe = probe_pi(raw=(
        "provider       model   context   max-out   thinking   images\n"
        "kimi-coding    k3      1M        131K      yes        yes\n"
    ), pi_catalog={"kimi-coding/k3": ["low", "high", "max"]})
    check("probe_pi enriches thinking_levels and default_thinking from the pi-ai catalog",
          pi_cat_probe["ok"]
          and pi_cat_probe["models"][0]["thinking_levels"] == ["low", "high", "max"]
          and pi_cat_probe["models"][0]["default_thinking"] == "high")
    plain_pi_probe = probe_pi(raw=(
        "provider       model   context   max-out   thinking   images\n"
        "kimi-coding    k3      1M        131K      yes        yes\n"
    ))
    check("probe_pi with injected raw and no catalog never reads the host filesystem",
          plain_pi_probe["ok"] and plain_pi_probe["models"][0]["thinking_levels"] == []
          and plain_pi_probe["models"][0]["default_thinking"] == "")
    muse_pref = probe_muse({
        "pi": {"models": [
            {"provider": "muse-code", "bare": "muse-spark-1.3",
             "wire": "muse-code/muse-spark-1.3", "thinking_levels": [],
             "thinking": True, "default_thinking": "",
             "context": "1M", "max_out": "128K", "images": False}]},
        "omp": {"models": [
            {"provider": "muse-code", "bare": "muse-spark-1.3",
             "wire": "muse-code/muse-spark-1.3",
             "thinking_levels": ["minimal", "low", "medium", "high"],
             "thinking": True, "default_thinking": "high",
             "context": "1M", "max_out": "128K", "images": False}]}},
        binary_exists=True)
    check("muse probe keeps omp thinking_levels when pi lists the same model with []",
          muse_pref["ok"] and len(muse_pref["models"]) == 1
          and muse_pref["models"][0]["thinking_levels"] == ["minimal", "low", "medium", "high"]
          and muse_pref["models"][0]["default_thinking"] == "high")

    # -- versions -------------------------------------------------------
    check("version tuples order 6.3 > 6.2 > 6.1 > 6",
          compare_versions((6, 3), (6, 2)) > 0
          and compare_versions((6, 2), (6, 1)) > 0
          and compare_versions((6, 1), (6,)) > 0
          and compare_versions((6,), (6, 0)) == 0)
    check("version stems group families and reject downgrades",
          version_key("gpt-6.3-astra")[0] == version_key("gpt-6-astra")[0]
          and version_key("gpt-6-sol")[0] != version_key("gpt-6-astra")[0]
          and version_key("muse-ember-1.1") == ("muse-ember-#", (1, 1))
          and compare_versions((1, 0), (1, 1)) < 0)

    # -- noise ----------------------------------------------------------
    check("noise classifier flags contributor/image/transcribe/assetgen/local/mtplx/colab/tiered/orchestrator",
          all(is_noise("muse-code", name) for name in (
              "muse-spark-1.3-contributor", "muse-image-1.0",
              "grok-voice-transcribe-2.0", "assetgen-nano-1.0"))
          and is_noise("mtplx", "mtplx-qwen38-27b-optimized-speed")
          and is_noise("colab-a100", "qwen38-abl")
          and is_noise("x", "local-qwen38")
          and is_noise("", "gemini-4-hydrogen-tiered-high")
          and is_noise("", "gemini-pro-orchestrator")
          and not is_noise("openai-codex", "gpt-6.1-sol")
          and not is_noise("muse-code", "muse-ember-1.0"))

    # -- end-to-end diff with fake registry ------------------------------
    class _FakeReg:
        @staticmethod
        def load_registry(path=None):
            return {"agents": {
                "astra": {"route": "pi", "pool": "gpt-pi",
                          "model": "openai-codex/gpt-6-astra"},
                "omp-astra": {"route": "omp", "pool": "gpt-omp",
                              "model": "openai-codex/gpt-6-astra"},
                "sol": {"route": "pi", "pool": "gpt-pi",
                        "model": "openai-codex/gpt-6.1-sol"},
                "gone": {"route": "pi", "pool": "gpt-pi",
                         "model": "openai-codex/gpt-9-gone"},
                "ember": {"route": "muse", "pool": "muse",
                          "model": "muse-ember-1.0"},
                "opus": {"route": "claude", "pool": "claude", "model": "opus"},
                "codex": {"route": "codex", "pool": "codex", "model": ""},
                "grok": {"route": "grok", "pool": "grok", "model": ""},
            }}

    omp_fixture = (
        "openai-codex (4)\n"
        "│ model         │ context │ max-out │ thinking                │ images │\n"
        "│ gpt-6-astra   │ 272K    │ 128K    │ low,medium,high         │ yes    │\n"
        "│ gpt-6.2-astra │ 272K    │ 128K    │ low,medium,high         │ yes    │\n"
        "│ gpt-6.3-astra │ 272K    │ 128K    │ low,medium,high         │ yes    │\n"
        "│ gpt-6.1-sol   │ 500K    │ 128K    │ low,medium,high         │ yes    │\n"
        "muse-code (2)\n"
        "│ model               │ context │ max-out │ thinking │ images │\n"
        "│ muse-ember-1.0      │ 1M      │ 128K    │ high     │ no     │\n"
        "│ muse-ember-1.1      │ 1M      │ 128K    │ high     │ no     │\n"
        "antigravity (1)\n"
        "│ model           │ context │ max-out │ thinking │ images │\n"
        "│ gemini-4-carbon │ 1M      │ 66K     │ high     │ yes    │\n"
    )
    pi_fixture = (
        "provider       model          context   max-out   thinking   images\n"
        "openai-codex   gpt-6-astra    272K      128K      yes        yes\n"
        "openai-codex   gpt-6.2-astra  272K      128K      yes        yes\n"
        "openai-codex   gpt-6.3-astra  272K      128K      yes        yes\n"
        "openai-codex   gpt-6.1-sol    500K      128K      yes        yes\n"
    )
    result = discover_all(_FakeReg, probes={
        "pi": pi_fixture, "omp": omp_fixture,
        "agy": {"cache": cache, "now": now},
        "grok": grok_text, "muse_exists": True,
    })
    status = {row["agent_id"]: row["present"] for row in result["registered_status"]}
    check("registered_status marks found, missing, and implicit agents",
          status.get("astra") is True and status.get("sol") is True
          and status.get("ember") is True and status.get("gone") is False
          and status.get("opus") == "implicit"
          and status.get("codex") == "implicit"
          and status.get("grok") == "implicit")
    check("stale detection flags only explicit misses on healthy harnesses",
          [row["agent_id"] for row in result["stale_agents"]] == ["gone"])
    upgrades = {row["agent_id"]: row for row in result["upgrades"]}
    check("upgrade detection suggests 6.3 over 6.2 over 6 for astra",
          upgrades.get("astra", {}).get("suggested") == "openai-codex/gpt-6.3-astra"
          and upgrades.get("astra", {}).get("from_version") == "6"
          and upgrades.get("astra", {}).get("to_version") == "6.3"
          and upgrades.get("astra", {}).get("source_harness") == "pi")
    check("upgrade detection suggests ember 1.0 -> 1.1 and never downgrades sol",
          upgrades.get("ember", {}).get("suggested") == "muse-ember-1.1"
          and "sol" not in upgrades and "opus" not in upgrades)
    fresh = [m for m in result["new_models"] if not m["noise"]]
    noisy = [m for m in result["new_models"] if m["noise"]]
    check("new_models excludes registered models and carries suggestions",
          all(m["model"] not in ("openai-codex/gpt-6-astra", "muse-ember-1.0")
              for m in result["new_models"])
          and any(m["model"] == "openai-codex/gpt-6.3-astra"
                  and m["suggested_route"] == "omp"
                  and m["suggested_pool"] == "gpt-omp"
                  and m["default_thinking"] == "high" for m in fresh)
          and any(m["model"] == "gemini-4-carbon"
                  and m["suggested_pool"] == "agy"
                  and m["thinking_levels"] == ["low", "medium", "high"] for m in fresh))
    check("new_models flags noise instead of dropping it",
          any("tiered" in m["model"] for m in noisy)
          and any("local-qwen38" in m["model"] for m in noisy))
    check("new_providers reports antigravity but not registered/noise pools",
          result["new_providers"] == ["antigravity"])
    check("harness summary records ok/count/source per probe",
          result["harnesses"]["pi"]["ok"] and result["harnesses"]["pi"]["count"] == 4
          and result["harnesses"]["agy"].get("source") == "cache"
          and result["harnesses"]["muse"]["count"] == 2)

    # -- failure isolation -----------------------------------------------
    broken = discover_all(_FakeReg, probes={
        "pi": RuntimeError("pi binary not found"),
        "omp": omp_fixture,
        "agy": {"cache": cache, "now": now},
        "grok": grok_text, "muse_exists": True,
    })
    check("a failing harness degrades to ok:false without breaking others",
          not broken["harnesses"]["pi"]["ok"]
          and "not found" in broken["harnesses"]["pi"]["error"]
          and broken["harnesses"]["omp"]["ok"]
          and broken["harnesses"]["muse"]["ok"])
    check("stale detection stays silent when the owning harness is down",
          all(row["agent_id"] != "astra" for row in broken["stale_agents"]))

    # -- provider qualification & stale-cache non-authoritative ----------
    cross_prov = discover_all(_FakeReg, probes={
        "pi": (
            "provider       model          context   max-out   thinking   images\n"
            "other-vendor   gpt-6-astra    272K      128K      yes        yes\n"
            "openai-codex   gpt-6.1-sol    500K      128K      yes        yes\n"
        ),
        "omp": "", "agy": {"cache": stale_cache, "output": RuntimeError("agy offline"), "now": now},
        "grok": "", "muse_exists": False,
    })
    cp_status = {row["agent_id"]: row["present"] for row in cross_prov["registered_status"]}
    check("provider-qualified models do not match another provider with the same bare id",
          cp_status.get("astra") is False
          and any(m["model"] == "other-vendor/gpt-6-astra" for m in cross_prov["new_models"]))

    # -- pool-scoped bare-name registration ------------------------------
    check("suggested_pool maps antigravity/google-antigravity to agy and google-ai-ultra to pi-ultra",
          suggested_pool("pi", "antigravity") == "agy"
          and suggested_pool("omp", "google-antigravity") == "agy"
          and suggested_pool("pi", "google-ai-ultra") == "pi-ultra"
          and suggested_pool("omp", "google-ai-ultra") == "pi-ultra")

    class _PoolReg:
        @staticmethod
        def load_registry(path=None):
            return {"agents": {
                "carbon-agy": {"route": "agy", "pool": "agy", "model": "gemini-4-carbon"},
                "neon-agy": {"route": "agy", "pool": "agy", "model": "gemini-4-neon"},
                "hydrogen-agy": {"route": "agy", "pool": "agy", "model": "gemini-4-hydrogen"},
            }}

    empty_agy = {"cache": {"expiresAt": int((now + 3600) * 1000), "data": []}, "now": now}
    ultra_pi = (
        "provider          model                  context   max-out   thinking   images\n"
        "google-ai-ultra   gemini-4-carbon        1M        66K       yes        yes\n"
        "google-ai-ultra   gemini-4-neon          1M        66K       yes        yes\n"
        "google-ai-ultra   gemini-4-hydrogen      1M        66K       yes        yes\n"
        "google-ai-ultra   gemini-3.5-flash-lite  1M        66K       yes        yes\n"
    )
    ultra_result = discover_all(_PoolReg, probes={
        "pi": ultra_pi, "omp": "", "agy": empty_agy, "grok": "", "muse_exists": False})
    ultra_new = {m["model"] for m in ultra_result["new_models"]}
    check("bare agy gemini-4-carbon/neon/hydrogen do not suppress google-ai-ultra new models",
          {"google-ai-ultra/gemini-4-carbon", "google-ai-ultra/gemini-4-neon",
           "google-ai-ultra/gemini-4-hydrogen", "google-ai-ultra/gemini-3.5-flash-lite"} <= ultra_new
          and all(m["suggested_pool"] == "pi-ultra"
                  for m in ultra_result["new_models"]
                  if m["model"].startswith("google-ai-ultra/"))
          and {m["suggested_id"] for m in ultra_result["new_models"]
               if m["model"] in ("google-ai-ultra/gemini-4-carbon", "google-ai-ultra/gemini-4-neon", "google-ai-ultra/gemini-4-hydrogen")}
              == {"pi-carbon", "pi-neon", "pi-hydrogen"})

    class _MusePoolReg:
        @staticmethod
        def load_registry(path=None):
            return {"agents": {
                "spark": {"route": "muse", "pool": "muse", "model": "muse-spark-1.3"},
            }}

    muse_omp = (
        "muse-code (1)\n"
        "│ model          │ context │ max-out │ thinking │ images │\n"
        "│ muse-spark-1.3 │ 1M      │ 128K    │ high     │ no     │\n"
    )
    muse_result = discover_all(_MusePoolReg, probes={
        "pi": "", "omp": muse_omp, "agy": empty_agy, "grok": "", "muse_exists": True})
    check("muse-code/muse-spark-1.3 stays suppressed against bare muse-spark-1.3 (pool muse)",
          not any("muse-spark-1.3" in m["model"] for m in muse_result["new_models"]))

    antigrav_omp = (
        "antigravity (1)\n"
        "│ model           │ context │ max-out │ thinking │ images │\n"
        "│ gemini-4-carbon │ 1M      │ 66K     │ high     │ yes    │\n"
    )
    antigrav_result = discover_all(_PoolReg, probes={
        "pi": "", "omp": antigrav_omp, "agy": empty_agy, "grok": "", "muse_exists": False})
    check("antigravity/gemini-4-carbon stays suppressed against bare gemini-4-carbon (pool agy)",
          not any(m["model"] == "antigravity/gemini-4-carbon"
                  for m in antigrav_result["new_models"]))

    # -- pool-scoped wire registration (gpt-pi vs gpt-omp) -----------------
    class _CrossPoolReg:
        @staticmethod
        def load_registry(path=None):
            return {"agents": {
                "astra": {"route": "pi", "pool": "gpt-pi",
                          "model": "openai-codex/gpt-6.3-astra"},
                "omp-gpt-6-astra": {"route": "omp", "pool": "gpt-omp",
                                    "model": "openai-codex/gpt-6-astra"},
            }}

    cross_pool_pi = (
        "provider       model          context   max-out   thinking   images\n"
        "openai-codex   gpt-6.3-astra  272K      128K      yes        yes\n"
    )
    cross_pool_omp = (
        "OpenAI Codex (3)\n"
        "│ model         │ context │ max-out │ thinking              │ images │\n"
        "│ gpt-6-astra   │ 272K    │ 128K    │ low,medium,high,xhigh │ yes    │\n"
        "│ gpt-6.2-astra │ 272K    │ 128K    │ low,medium,high,xhigh │ yes    │\n"
        "│ gpt-6.3-astra │ 272K    │ 128K    │ low,medium,high,xhigh │ yes    │\n"
    )
    cross_pool_result = discover_all(_CrossPoolReg, probes={
        "pi": cross_pool_pi, "omp": cross_pool_omp, "agy": empty_agy,
        "grok": "", "muse_exists": False})
    cp_upgrades = {u["agent_id"]: u for u in cross_pool_result["upgrades"]}
    cp_new = cross_pool_result["new_models"]
    check("omp gpt-omp pool upgrades 6 -> 6.3 despite pi gpt-pi registering 6.3 wire",
          cp_upgrades.get("omp-gpt-6-astra", {}).get("suggested") == "openai-codex/gpt-6.3-astra"
          and cp_upgrades.get("omp-gpt-6-astra", {}).get("from_version") == "6"
          and cp_upgrades.get("omp-gpt-6-astra", {}).get("to_version") == "6.3"
          and cp_upgrades.get("omp-gpt-6-astra", {}).get("source_harness") == "omp"
          and "astra" not in cp_upgrades)
    check("omp gpt-omp pool lists openai-codex/gpt-6.3-astra in new_models while pi gpt-pi stays hidden",
          any(m["model"] == "openai-codex/gpt-6.3-astra"
              and m["harness"] == "omp"
              and m["suggested_pool"] == "gpt-omp"
              and not m["noise"] for m in cp_new)
          and not any(m["model"] == "openai-codex/gpt-6.3-astra"
                      and m["harness"] == "pi" for m in cp_new)
          and not any("gpt-6-astra" in m["model"] and "6.2" not in m["model"]
                      and "6.3" not in m["model"] for m in cp_new))

    cross_pool_pi_only = discover_all(_CrossPoolReg, probes={
        "pi": cross_pool_pi, "omp": "", "agy": empty_agy,
        "grok": "", "muse_exists": False})
    cross_pool_omp_only = discover_all(_CrossPoolReg, probes={
        "pi": "", "omp": cross_pool_omp, "agy": empty_agy,
        "grok": "", "muse_exists": False})
    check("upgrade candidates never cross distinct account pools in either direction",
          not any(u["agent_id"] == "astra" for u in cross_pool_omp_only["upgrades"])
          and not any(u["agent_id"] == "omp-gpt-6-astra" for u in cross_pool_pi_only["upgrades"]))

    class _SamePoolCrossHarnessReg:
        @staticmethod
        def load_registry(path=None):
            return {"agents": {
                "k3": {"route": "pi", "pool": "kimi", "model": "kimi-coding/k3"},
                "k32-flash-omp": {"route": "omp", "pool": "kimi",
                                  "model": "kimi-code/k3.2-flash"},
                "spark": {"route": "muse", "pool": "muse", "model": "muse-spark-1.3"},
            }}

    same_pool_pi = (
        "provider       model             context   max-out   thinking   images\n"
        "kimi-coding    k3                1M        131K      yes        yes\n"
        "kimi-coding    k3.2-flash        1M        131K      yes        yes\n"
        "muse-code      muse-spark-1.3    1M        128K      yes        no\n"
    )
    same_pool_omp = (
        "Kimi Code (China) (2)\n"
        "│ model      │ context │ max-out │ thinking     │ images │\n"
        "│ k3         │ 1M      │ 131K    │ low,high,max │ yes    │\n"
        "│ k3.2-flash │ 1M      │ 131K    │ low,high,max │ yes    │\n"
        "Muse Code (Subscription) (1)\n"
        "│ model          │ context │ max-out │ thinking │ images │\n"
        "│ muse-spark-1.3 │ 1M      │ 128K    │ high     │ no     │\n"
    )
    same_pool_result = discover_all(_SamePoolCrossHarnessReg, probes={
        "pi": same_pool_pi, "omp": same_pool_omp, "agy": empty_agy,
        "grok": "", "muse_exists": True})
    sp_new = same_pool_result["new_models"]
    check("provider-qualified registration is harness-scoped while bare native routes stay global",
          same_pool_result["harnesses"]["omp"]["ok"]
          and same_pool_result["harnesses"]["muse"]["count"] == 1
          # kimi-coding/k3 on pi does NOT suppress kimi-code/k3 on omp
          and any(m["model"] == "kimi-code/k3" and m["harness"] == "omp"
                  and m["suggested_pool"] == "kimi" for m in sp_new)
          # ...while kimi-coding/k3 on pi stays suppressed
          and not any(m["model"] == "kimi-coding/k3" for m in sp_new)
          # kimi-code/k3.2-flash on omp does NOT suppress kimi-coding/k3.2-flash on pi
          and any(m["model"] == "kimi-coding/k3.2-flash" and m["harness"] == "pi"
                  and m["suggested_pool"] == "kimi" for m in sp_new)
          # ...while kimi-code/k3.2-flash on omp stays suppressed
          and not any(m["model"] == "kimi-code/k3.2-flash" for m in sp_new)
          # bare native-route muse-spark-1.3 still suppresses muse-code/* everywhere
          and not any("muse-spark-1.3" in m["model"] for m in sp_new))
    check("diff_probes backfills pi thinking_levels from the same-pool omp model",
          any(m["model"] == "kimi-coding/k3.2-flash" and m["harness"] == "pi"
              and m["thinking_levels"] == ["low", "high", "max"]
              and m["default_thinking"] == "high" for m in sp_new))

    class _ThinkingReg:
        @staticmethod
        def load_registry(path=None):
            return {"agents": {
                "k3": {"route": "pi", "pool": "kimi",
                       "model": "kimi-coding/k3",
                       "thinking_levels": ["low", "medium", "high", "xhigh"]},
                "astra": {"route": "omp", "pool": "gpt-omp",
                          "model": "openai-codex/gpt-6-astra",
                          "thinking_levels": ["low", "medium", "high"]},
            }}

    think_pi = (
        "provider       model   context   max-out   thinking   images\n"
        "kimi-coding    k3      1M        131K      yes        yes\n"
    )
    think_omp = (
        "Kimi Code (China) (1)\n"
        "│ model │ context │ max-out │ thinking     │ images │\n"
        "│ k3    │ 1M      │ 131K    │ low,high,max │ yes    │\n"
        "OpenAI Codex (1)\n"
        "│ model       │ context │ max-out │ thinking                          │ images │\n"
        "│ gpt-6-astra │ 272K    │ 128K    │ minimal,low,medium,high,xhigh,max │ yes    │\n"
    )
    think_result = discover_all(_ThinkingReg, probes={
        "pi": think_pi, "omp": think_omp, "agy": empty_agy, "grok": "",
        "muse_exists": False})
    mismatches = {m["agent_id"]: m for m in think_result["thinking_mismatches"]}
    check("diff_probes flags unsupported configured levels but never safety-cap subsets",
          mismatches.get("k3", {}).get("unsupported") == ["medium", "xhigh"]
          and mismatches.get("k3", {}).get("native") == ["low", "high", "max"]
          and mismatches.get("k3", {}).get("route") == "pi"
          and "astra" not in mismatches)

    ultra5_pi = (
        "provider          model             context   max-out   thinking   images\n"
        "google-ai-ultra   gemini-5-carbon   1M        66K       yes        yes\n"
    )
    ultra5_result = discover_all(_PoolReg, probes={
        "pi": ultra5_pi, "omp": "", "agy": empty_agy, "grok": "", "muse_exists": False})
    check("upgrade loop does not cross pools: google-ai-ultra/gemini-5-carbon vs agy bare gemini-4-carbon",
          not any(u["agent_id"] == "carbon-agy" for u in ultra5_result["upgrades"]))
    antigrav5_omp = (
        "antigravity (1)\n"
        "│ model           │ context │ max-out │ thinking │ images │\n"
        "│ gemini-5-carbon │ 1M      │ 66K     │ high     │ yes    │\n"
    )
    antigrav5_result = discover_all(_PoolReg, probes={
        "pi": "", "omp": antigrav5_omp, "agy": empty_agy, "grok": "", "muse_exists": False})
    check("upgrade loop allows same-pool antigravity/gemini-5-carbon for agy bare gemini-4-carbon",
          any(u["agent_id"] == "carbon-agy"
              and u["suggested"] == "antigravity/gemini-5-carbon"
              for u in antigrav5_result["upgrades"]))

    # -- pi/omp -tiered sibling rule --------------------------------------
    tiered_pi_text = (
        "provider   model              context   max-out   thinking   images\n"
        "vend       solo-1.0-tiered    272K      128K      yes        yes\n"
        "vend       duo-1.0-tiered     272K      128K      yes        yes\n"
        "vend       duo-1.0            272K      128K      yes        yes\n"
    )
    tiered_pi = probe_pi(raw=tiered_pi_text)
    pi_noise = {m["bare"]: m["noise"] for m in tiered_pi["models"]}
    check("pi sole -tiered stays visible while -tiered with plain sibling is noise",
          tiered_pi["ok"] and pi_noise.get("solo-1.0-tiered") is False
          and pi_noise.get("duo-1.0-tiered") is True
          and pi_noise.get("duo-1.0") is False)
    tiered_omp_text = (
        "vend (3)\n"
        "│ model           │ context │ max-out │ thinking │ images │\n"
        "│ solo-1.0-tiered │ 272K    │ 128K    │ high     │ yes    │\n"
        "│ duo-1.0-tiered  │ 272K    │ 128K    │ high     │ yes    │\n"
        "│ duo-1.0         │ 272K    │ 128K    │ high     │ yes    │\n"
    )
    tiered_omp = probe_omp(raw=tiered_omp_text)
    omp_noise = {m["bare"]: m["noise"] for m in tiered_omp["models"]}
    check("omp sole -tiered stays visible while -tiered with plain sibling is noise",
          tiered_omp["ok"] and omp_noise.get("solo-1.0-tiered") is False
          and omp_noise.get("duo-1.0-tiered") is True
          and omp_noise.get("duo-1.0") is False)
    agy_tiered_probe = probe_agy(raw={"cache": {
        "expiresAt": int((now + 3600) * 1000),
        "data": [{"id": "gemini-4-hydrogen-tiered-high",
                  "modelProvider": "MODEL_PROVIDER_GOOGLE"}]}, "now": now})
    check("agy -tiered behavior unchanged (still noise)",
          is_noise("", "gemini-4-hydrogen-tiered-high")
          and agy_tiered_probe["ok"]
          and any(m["wire"] == "gemini-4-hydrogen-tiered-high" and m["noise"]
                  for m in agy_tiered_probe["models"]))

    # -- probe_agy cache+CLI union ----------------------------------------
    union_cache = {
        "expiresAt": int((now + 3600) * 1000),
        "data": [
            {"id": "gemini-4-carbon-high", "modelProvider": "MODEL_PROVIDER_GOOGLE"},
            {"id": "gemini-4-carbon-low", "modelProvider": "MODEL_PROVIDER_GOOGLE"},
        ],
    }
    union_probe = probe_agy(raw={"cache": union_cache,
                                 "output": "gemini-4-neon-high\ngemini-4-carbon-medium\n",
                                 "now": now})
    union_wires = {m["wire"]: m for m in union_probe["models"]}
    check("probe_agy unions fresh cache entries and CLI entries",
          union_probe["ok"] and "gemini-4-carbon" in union_wires
          and "gemini-4-neon" in union_wires
          and union_wires["gemini-4-carbon"]["thinking_levels"] == ["low", "medium", "high"])
    union_fail = probe_agy(raw={"cache": union_cache,
                                "output": RuntimeError("agy offline"), "now": now})
    check("probe_agy keeps cache entries when CLI fails",
          union_fail["ok"]
          and {m["wire"] for m in union_fail["models"]} == {"gemini-4-carbon"})

    sel_pi = collect_probes(harnesses=["pi"], probes={
        "pi": "provider   model   context   max-out   thinking   images\ngoogle-ai-ultra   gemini-4-neon   1M   65K   yes   yes\n",
    })
    sel_muse = collect_probes(harnesses=["muse"], probes={
        "pi": "provider   model   context   max-out   thinking   images\nmuse-code   muse-spark-1.3   200K   16K   yes   no\n",
        "omp": "",
        "muse_exists": True,
    })
    check("collect_probes supports selective harnesses=['pi'] and ['muse']",
          set(sel_pi.keys()) == {"pi"}
          and any(m["wire"] == "google-ai-ultra/gemini-4-neon" for m in sel_pi["pi"]["models"])
          and set(sel_muse.keys()) == {"muse"}
          and any(m["bare"] == "muse-spark-1.3" for m in sel_muse["muse"]["models"]))

    # -- env hygiene + strict JSON ----------------------------------------
    os.environ["ANTIGRAVITY_CONVERSATION_ID"] = "self-test-secret"
    try:
        scrubbed = _clean_env()
    finally:
        del os.environ["ANTIGRAVITY_CONVERSATION_ID"]
    check("agy spawn env strips every ANTIGRAVITY_* variable",
          "ANTIGRAVITY_CONVERSATION_ID" not in scrubbed and "PATH" in scrubbed)
    try:
        payload = json.dumps(result, ensure_ascii=False, allow_nan=False)
        strict_ok = bool(json.loads(payload))
    except (ValueError, TypeError):
        strict_ok = False
    check("full result serializes as strict allow_nan=False JSON", strict_ok)
    inactive_fixture_reg = {
        "routes": {
            "gone-cli": {"adapter": "pi", "command": ["__definitely_missing_agy_cli__"]},
            "present-cli": {"adapter": "pi", "command": ["python3"]},
        },
        "agents": {
            "unsub-a": {"pool": "unsub", "route": "present-cli", "enabled": True},
            "unsub-off": {"pool": "unsub", "route": "present-cli", "enabled": False},
            "gone-a": {"pool": "gone", "route": "gone-cli", "enabled": True},
            "mixed-a": {"pool": "mixed", "route": "gone-cli", "enabled": True},
            "mixed-b": {"pool": "mixed", "route": "present-cli", "enabled": True},
            "off-only": {"pool": "offpool", "route": "gone-cli", "enabled": False},
        },
    }
    inactive_before = json.loads(json.dumps(inactive_fixture_reg))
    with unittest.mock.patch("shutil.which", side_effect=lambda name: sys.executable if name == "python3" else None):
        inactive_rows = scan_inactive_pools(inactive_fixture_reg, {
            "pools": {"unsub": {"allowance_unavailable": True}},
        })
    check("scan_inactive_pools flags allowance and all-missing CLI pools read-only",
          inactive_fixture_reg == inactive_before
          and [(r["pool"], r["reason"], r["agents"]) for r in inactive_rows] == [
              ("gone", "cli_missing", ["gone-a"]),
              ("unsub", "no_subscription_allowance", ["unsub-a"]),
          ])

    disabled_fixture_reg = {
        "routes": {
            "muse": {"command": ["muse"]},
            "claude": {"command": ["claude"]},
            "gone-cli": {"command": ["__missing_cli__"]},
        },
        "agents": {
            "m-off1": {"pool": "muse", "route": "muse", "enabled": False, "model": "muse-1"},
            "m-off2": {"pool": "muse", "route": "muse", "enabled": False, "model": "muse-2"},
            "c-off1": {"pool": "claude", "route": "claude", "enabled": False},
            "g-off1": {"pool": "gonepool", "route": "gone-cli", "enabled": False},
            "mix-off": {"pool": "mixedp", "route": "muse", "enabled": False},
            "mix-on": {"pool": "mixedp", "route": "muse", "enabled": True},
        },
    }
    disabled_snap = {
        "pools": {"claude": {"allowance_unavailable": True}, "muse": {"allowance_unavailable": False, "weekly_rem_pct": 42.0}},
        "errors": {},
    }
    disabled_reg_before = json.loads(json.dumps(disabled_fixture_reg))
    snap_before = json.loads(json.dumps(disabled_snap))
    with unittest.mock.patch("shutil.which", side_effect=lambda name: f"/usr/bin/{name}" if name in ("muse", "claude") else None):
        reactivated_rows = scan_disabled_pools(disabled_fixture_reg, disabled_snap)
    check("scan_disabled_pools finds only fully-disabled pools with CLI on PATH and allowance available, read-only",
          disabled_fixture_reg == disabled_reg_before and disabled_snap == snap_before
          and reactivated_rows == [{
              "pool": "muse", "reason": "reactivated", "agents": ["m-off1", "m-off2"],
              "detail": "CLI route is on PATH and subscription allowance is not blocked.",
          }])

    # -- Windows command resolution for discovery probes (P1-5) ----------
    resolved_seen: List[List[str]] = []
    spawned_seen: List[List[str]] = []

    def _fake_resolve(cmd_in: List[str]) -> List[str]:
        resolved_seen.append(list(cmd_in))
        return ["C:\\npm\\" + str(cmd_in[0]) + ".cmd"] + list(cmd_in[1:])

    def _fake_subprocess_run(cmd_in, **_kw):
        spawned_seen.append(list(cmd_in))
        return subprocess.CompletedProcess(cmd_in, 0, stdout=pi_text, stderr="")

    with unittest.mock.patch.object(fleet_compat, "resolve_windows_command", side_effect=_fake_resolve), \
            unittest.mock.patch.object(subprocess, "run", side_effect=_fake_subprocess_run), \
            unittest.mock.patch.dict(globals(), {"_load_pi_catalog_thinking_levels": lambda: {}}):
        win_pi = probe_pi(timeout_s=1.0)
        win_omp_out = None
        try:
            win_omp_out = _run(["omp", "models"], 1.0)
        except Exception:
            win_omp_out = None
    check("discovery probes resolve Windows .cmd shims via fleet_compat before spawning",
          ["pi", "--list-models"] in resolved_seen and ["omp", "models"] in resolved_seen
          and ["C:\\npm\\pi.cmd", "--list-models"] in spawned_seen
          and ["C:\\npm\\omp.cmd", "models"] in spawned_seen
          and win_pi.get("ok", True) is not False and win_omp_out == pi_text)
    check("fleet_compat.resolve_windows_command is a no-op on POSIX",
          fleet_compat.IS_WINDOWS or fleet_compat.resolve_windows_command(["pi", "--list-models"]) == ["pi", "--list-models"])

    human = _render_human(result)
    check("human rendering shows upgrades, stale, and hides noise by default",
          "astra" in human and "gone" in human and "tiered" not in human
          and "tiered" in _render_human(result, show_noise=True))

    failed = [name for name, ok in tests if not ok]
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    print(f"Summary: {len(tests) - len(failed)}/{len(tests)} passed")
    return 1 if failed else 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Read-only multi-harness model discovery + agents.json diff.")
    parser.add_argument("--json", action="store_true", help="Emit strict JSON")
    parser.add_argument("--all", action="store_true", help="Include noise models in human output")
    parser.add_argument("--harness", action="append", choices=ALL_HARNESSES,
                        help="Probe only this harness (repeatable; default: all)")
    parser.add_argument("--self-test", action="store_true", help="Run built-in self-tests")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_S,
                        help="Per-command probe timeout in seconds (default 8)")
    args = parser.parse_args(argv)

    if args.self_test:
        return run_self_tests()

    timeout_s = min(max(float(args.timeout or DEFAULT_TIMEOUT_S), 1.0), 8.0)
    try:
        result = discover_all(timeout_s=timeout_s, harnesses=args.harness)
    except Exception as exc:
        print(f"agent-discover: {exc}", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))
    else:
        print(_render_human(result, show_noise=args.all), end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
