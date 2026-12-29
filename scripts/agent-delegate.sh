#!/usr/bin/env bash
# agent-delegate.sh - run another agent CLI headlessly and return its answer on stdout.
# Intended to be called by an agy model through run_command (agy = orchestrator).
# Resolves agents, aliases, pools, thinking depths, and presets via ~/.gemini/config/agents.json (agent-registry.py).
#
# Usage:
#   agent-delegate.sh <agent|alias|route:alias> [options] -- "prompt"
#   echo "prompt" | agent-delegate.sh sol [options]
#
# Presets (optional, composable with explicit flags; precedence: defaults -> agent -> preset -> explicit -> invariants):
#   --quick             Fast read-only lookup (agent fast_thinking, 90s timeout, no session required)
#   --ephemeral         One-shot run (agent default_thinking, 300s timeout, read-only, no session required)
#   --eng, --engineering Multi-turn engineering run (default_thinking, 600s, write, requires -s DIR unless --stateless)
#   --preset NAME       Explicit preset name (quick|ephemeral|engineering|eng)
#
# Options:
#   -C DIR              Working directory for the delegate (default: current dir)
#   -s, --session DIR   Stateful multi-turn mode (persists meta.json & native session under DIR)
#   --stateless         Explicitly opt out of session requirement (e.g. --eng --stateless; conflicts with -s)
#   -L, --label TEXT    Short human-readable task label for live logs & status cards
#   -t, --timeout SEC   Base timeout per attempt in seconds (default: preset/600). An explicit -t stays a HARD limit
#                       unless --dynamic-timeout, --max-timeout or --planner-budget opts into dynamic extension
#   --max-timeout SEC   Dynamic ceiling: an actively working run may be extended past -t up to SEC (must be >= -t;
#                       clamped to the 3600s admin maximum). Env default: AGY_MAX_TIMEOUT
#   --extend-step SEC   Extension granted per renewal (default max(60, min(180, base/3))). Env: AGY_TIMEOUT_EXTEND_STEP
#   --active-window SEC Recent-activity window that qualifies a run for renewal (default min(90, base)). Env: AGY_TIMEOUT_ACTIVE_WINDOW
#   --dynamic-timeout   Opt an explicit -t into dynamic extension (conflicts with --hard-timeout)
#   --hard-timeout      Force one fixed hard timeout, never extended (conflicts with --dynamic-timeout)
#   --planner-budget    Mark -t as a planner-derived budget (aw run): it stays the dynamic BASE instead of a hard limit
#                       (AGY_DYNAMIC_TIMEOUT=0 disables dynamic extension globally; default 1)
#   -m, --model MODEL   Model override (multi-pool routes require registered model/pool)
#   --thinking LEVEL    Thinking/reasoning level (validated against agent's thinking_levels; unsupported fails fast)
#   --role ROLE         Work role: scout|fast-task|project-coding|review|advisor, legacy write|audit|brainstorm|research,
#                       or a custom slug (default follows write mode)
#   --role-source SRC   Provenance of --role recorded in the ledger (default: explicit, legacy_alias, or inferred)
#   --specialty SLUG    Routing specialty recorded in the ledger and honored by quota failover (e.g. backend-systems)
#   --specialty-source SRC Provenance of --specialty (default: explicit; aw run passes explicit|policy)
#   --loop-key KEY      Explicit target key for the 60m review-loop circuit breaker (Env: AGY_LOOP_KEY)
#   --ack-loop REASON   Explicit override reason when LOOP_BREAKER blocks a 4th+ round (Env: AGY_ACK_LOOP)
#   --workflow ID       Explicit workflow id (^wf_[A-Za-z0-9][A-Za-z0-9._-]{5,63}$; Env: AGY_WORKFLOW_ID)
#   --workflow-id ID    Alias for --workflow
#   --workflow-stage ST Workflow stage: execute|review|fix|verify|support
#   --workflow-round N  Workflow round number (positive integer >= 1)
#   --depends-on IDS    Upstream run_id(s) (comma-separated or repeated)
#   --retry-of RUN_ID   Prior run_id that this run retries
#   --complexity-tier T Task complexity tier: L0|L1|L2|L3|L4 (L0 for scout/min_tier=1; validated against role floor)
#   --owns-count N    Non-negative integer count of concrete owned targets (for v1 complexity derivation)
#   --owns PATH       Repeatable owned path; concrete non-glob paths increment derived owns count
#   --orchestrator-model M    Orchestrator model override (Env: AGY_ORCHESTRATOR_MODEL)
#   --orchestrator-thinking T Orchestrator thinking override (Env: AGY_ORCHESTRATOR_THINKING)
#   --contributor M     muse only: on|off (passes --contributor-mode; omit to inherit muse setting/env)
#   --write             Allow the delegate to edit files (conflicts with --read-only)
#   --read-only         Force read-only mode (overrides --eng write default; conflicts with --write)
#   --allow-unverified-readonly Explicitly opt in to read-only runs on adapters without a verified sandbox (kimi-cli)
#   --disable-sandbox   muse --write only: explicitly allow host-level shell access for browser/GUI jobs
#   --allow-cjk         Allow un-fenced non-English prose in the prompt (bypasses English gate; triggers hook force_ask)
#   --no-fallback       Disable automatic quota/5h-limit failover
#   --no-budget-refresh Skip the non-fatal startup budget preflight (agent-budget.py candidates --refresh-if-needed
#                       --emit-notices). Env: AGY_BUDGET_AUTOREFRESH=0 disables it globally (default 1)
#   -h, --help          Show this help
#
# Safety & Failover Rules:
#   - Read-only isolation is adapter-verified in code (never asserted by JSON); unverified adapters fail closed unless opted in.
#   - Outgoing prompts pass through fleet-gate.py (fails closed if missing) unless --allow-cjk is set.
#   - Safe quota failover (max 1 retry, ALL pools):
#       * Any pool hitting a confirmed CLI stderr quota/5h error records reactive cooldown immediately.
#       * Safe Turn-1 (read-only, or --write with verified zero file changes) auto-fails over once via agent-routing fallback.
#       * Read-only never fails over to unverified kimi-cli; Turn 2+ or dirty --write exits 75 (HANDOFF_REQUIRED).
#   - Exit codes: 0=ok, 2=usage/gate/registry/mismatch error, 3=nested delegation blocked, 4=LOOP_BREAKER blocked,
#                 73=STATE_DIR locked, 75=HANDOFF_REQUIRED (quota exhausted without safe auto-failover),
#                 124=timeout, 127=binary missing, 130/143=cancelled (SIGINT/SIGTERM).
set -uo pipefail

IS_MSYS=0
case "${OSTYPE:-}" in msys*|cygwin*|win32*) IS_MSYS=1;; esac
if [[ $IS_MSYS -eq 1 ]]; then
  export PYTHONUTF8=1
fi
PYTHON_BIN="${AGY_FLEET_PYTHON:-$(command -v python3 || command -v python || echo /usr/bin/python3)}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OWNER_PID="$$"
if [[ $IS_MSYS -eq 1 ]]; then
  _win_pid=""
  if [[ -r "/proc/$$/winpid" ]]; then
    IFS= read -r _win_pid < "/proc/$$/winpid" || true
  fi
  if [[ -z "$_win_pid" ]]; then
    # Direct simple command (no || true compound list) avoids an extra subshell whose transient PID would be returned.
    _win_pid="$("$PYTHON_BIN" -c 'import os; print(os.getppid())' 2>/dev/null)" || _win_pid=""
  fi
  _win_pid="${_win_pid//$'\r'/}"
  [[ "$_win_pid" =~ ^[0-9]+$ ]] && OWNER_PID="$_win_pid"
  unset _win_pid
fi

# Print the leading comment block (everything between the shebang and the first non-comment line).
usage() { sed -n '2,/^[^#]/{/^#/p;}' "$0" | sed 's/^# \{0,1\}//'; }

[[ $# -ge 1 ]] || { usage; exit 2; }
case "$1" in
  -h|--help) usage; exit 0;;
  -*) echo "agent-delegate: first argument must be an agent id or alias (got '$1'); put flags after the agent name" >&2; exit 2;;
esac

CLI="$1"; shift
DIR="$PWD"; STATE_DIR=""; LABEL=""; TMO_EXPLICIT=""; MODEL=""; THINKING=""; CONTRIBUTOR=""; PRESET=""; ROLE=""
EXPLICIT_WRITE=0; EXPLICIT_READONLY=0; EXPLICIT_STATELESS=0; FORCE_RESUME=0; ALLOW_UNVERIFIED_RO=0; DISABLE_SANDBOX=0; ALLOW_CJK=0; NO_FALLBACK=0; PROMPT=""
MAX_TMO_EXPLICIT=""; EXTEND_STEP_EXPLICIT=""; ACTIVE_WIN_EXPLICIT=""
DYNAMIC_TMO_FLAG=0; HARD_TMO_FLAG=0; PLANNER_BUDGET_FLAG=0
SPECIALTY=""; ROLE_SOURCE=""; SPECIALTY_SOURCE=""
LOOP_KEY="${AGY_LOOP_KEY:-}"; ACK_LOOP="${AGY_ACK_LOOP:-}"
WORKFLOW_ID="${AGY_WORKFLOW_ID:-}"; WORKFLOW_ID_EXPLICIT=0; NO_WORKFLOW_FLAG=0
WORKFLOW_STAGE=""; WORKFLOW_ROUND=""; RETRY_OF=""; COMPLEXITY_TIER=""; USER_COMPLEXITY_TIER=""
COMPLEXITY_SOURCE=""; COMPLEXITY_SCHEME=""; DERIVED_COMPLEXITY_TIER=""
OWNS_COUNT=""; OWNS_COUNT_EXPLICIT=0; OWNS_PATH_CONCRETE=0; BRIEF_CHARS=0
DEPENDS_ON_IDS=()
ORCHESTRATOR_MODEL="${AGY_ORCHESTRATOR_MODEL:-${ANTIGRAVITY_MODEL:-}}"
ORCHESTRATOR_THINKING="${AGY_ORCHESTRATOR_THINKING:-}"
PARENT_CONV_ID="${ANTIGRAVITY_CONVERSATION_ID:-}"
NO_BUDGET_REFRESH=0
NO_BURN=0
[[ "${AGY_NO_BURN:-0}" == "1" || "${AGY_NO_BURN:-}" == "true" ]] && NO_BURN=1

set_preset() {
  local p="$1"
  if [[ -n "$PRESET" ]]; then
    echo "agent-delegate: conflicting presets '$PRESET' and '$p' (choose at most one)" >&2
    exit 2
  fi
  PRESET="$p"
}

add_depends_on() {
  local raw="$1"
  [[ -n "$raw" ]] || return 0
  if [[ "$raw" == *$'\n'* || "$raw" == ,* || "$raw" == *, || "$raw" == *,,* ]]; then
    echo "agent-delegate: invalid --depends-on '$raw' (malformed run_id list)" >&2
    exit 2
  fi
  local old_ifs="$IFS"
  local -a parts=()
  IFS=',' read -r -a parts <<< "$raw"
  IFS="$old_ifs"
  local item=""
  for item in "${parts[@]}"; do
    item="${item#"${item%%[![:space:]]*}"}"
    item="${item%"${item##*[![:space:]]}"}"
    if [[ -z "$item" ]]; then
      echo "agent-delegate: invalid --depends-on '$raw' (empty run_id entry)" >&2
      exit 2
    fi
    DEPENDS_ON_IDS+=("$item")
  done
}

add_owns_path() {
  local p="$1"
  [[ -n "$p" ]] || return 0
  case "$p" in
    *\**|*\?*|*\[*) return 0;;
    *) OWNS_PATH_CONCRETE=$((OWNS_PATH_CONCRETE + 1));;
  esac
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -C) [[ $# -ge 2 ]] || { echo "agent-delegate: -C requires a directory" >&2; exit 2; }; DIR="$2"; shift 2;;
    -s|--session) [[ $# -ge 2 ]] || { echo "agent-delegate: $1 requires a STATE_DIR" >&2; exit 2; }; STATE_DIR="$2"; shift 2;;
    --stateless) EXPLICIT_STATELESS=1; shift;;
    --force-resume) FORCE_RESUME=1; shift;;
    -L|--label) [[ $# -ge 2 ]] || { echo "agent-delegate: $1 requires a label" >&2; exit 2; }; LABEL="$2"; shift 2;;
    -t|--timeout) [[ $# -ge 2 ]] || { echo "agent-delegate: $1 requires seconds" >&2; exit 2; }; TMO_EXPLICIT="$2"; shift 2;;
    --max-timeout) [[ $# -ge 2 ]] || { echo "agent-delegate: --max-timeout requires seconds" >&2; exit 2; }; MAX_TMO_EXPLICIT="$2"; shift 2;;
    --extend-step) [[ $# -ge 2 ]] || { echo "agent-delegate: --extend-step requires seconds" >&2; exit 2; }; EXTEND_STEP_EXPLICIT="$2"; shift 2;;
    --active-window) [[ $# -ge 2 ]] || { echo "agent-delegate: --active-window requires seconds" >&2; exit 2; }; ACTIVE_WIN_EXPLICIT="$2"; shift 2;;
    --dynamic-timeout) DYNAMIC_TMO_FLAG=1; shift;;
    --hard-timeout) HARD_TMO_FLAG=1; shift;;
    --planner-budget) PLANNER_BUDGET_FLAG=1; shift;;
    --specialty) [[ $# -ge 2 ]] || { echo "agent-delegate: --specialty requires a slug" >&2; exit 2; }; SPECIALTY="$2"; shift 2;;
    --role-source) [[ $# -ge 2 ]] || { echo "agent-delegate: --role-source requires a source label" >&2; exit 2; }; ROLE_SOURCE="$2"; shift 2;;
    --specialty-source) [[ $# -ge 2 ]] || { echo "agent-delegate: --specialty-source requires a source label" >&2; exit 2; }; SPECIALTY_SOURCE="$2"; shift 2;;
    --loop-key) [[ $# -ge 2 && "$2" != -* ]] || { echo "agent-delegate: $1 requires a non-option value" >&2; exit 2; }; LOOP_KEY="$2"; shift 2;;
    --ack-loop) [[ $# -ge 2 && "$2" != -* ]] || { echo "agent-delegate: $1 requires a non-option value" >&2; exit 2; }; ACK_LOOP="$2"; shift 2;;
    --workflow|--workflow-id) [[ $# -ge 2 ]] || { echo "agent-delegate: $1 requires a workflow id" >&2; exit 2; }; WORKFLOW_ID="$2"; WORKFLOW_ID_EXPLICIT=1; shift 2;;
    --workflow=*|--workflow-id=*) WORKFLOW_ID="${1#*=}"; WORKFLOW_ID_EXPLICIT=1; shift;;
    --no-workflow) NO_WORKFLOW_FLAG=1; WORKFLOW_ID=""; WORKFLOW_ID_EXPLICIT=1; shift;;
    --workflow-stage) [[ $# -ge 2 ]] || { echo "agent-delegate: --workflow-stage requires execute|review|fix|verify|support" >&2; exit 2; }; WORKFLOW_STAGE="$2"; shift 2;;
    --workflow-stage=*) WORKFLOW_STAGE="${1#*=}"; shift;;
    --workflow-round) [[ $# -ge 2 ]] || { echo "agent-delegate: --workflow-round requires a positive integer" >&2; exit 2; }; WORKFLOW_ROUND="$2"; shift 2;;
    --workflow-round=*) WORKFLOW_ROUND="${1#*=}"; shift;;
    --depends-on) [[ $# -ge 2 ]] || { echo "agent-delegate: --depends-on requires run_id(s)" >&2; exit 2; }; add_depends_on "$2"; shift 2;;
    --depends-on=*) add_depends_on "${1#*=}"; shift;;
    --retry-of) [[ $# -ge 2 ]] || { echo "agent-delegate: --retry-of requires a run_id" >&2; exit 2; }; RETRY_OF="$2"; shift 2;;
    --retry-of=*) RETRY_OF="${1#*=}"; shift;;
    --complexity-tier) [[ $# -ge 2 ]] || { echo "agent-delegate: --complexity-tier requires L0|L1|L2|L3|L4" >&2; exit 2; }; COMPLEXITY_TIER="$2"; USER_COMPLEXITY_TIER="$2"; shift 2;;
    --complexity-tier=*) COMPLEXITY_TIER="${1#*=}"; USER_COMPLEXITY_TIER="${1#*=}"; shift;;
    --owns-count) [[ $# -ge 2 ]] || { echo "agent-delegate: --owns-count requires a non-negative integer" >&2; exit 2; }; OWNS_COUNT="$2"; OWNS_COUNT_EXPLICIT=1; shift 2;;
    --owns-count=*) OWNS_COUNT="${1#*=}"; OWNS_COUNT_EXPLICIT=1; shift;;
    --owns) [[ $# -ge 2 ]] || { echo "agent-delegate: --owns requires a path" >&2; exit 2; }; add_owns_path "$2"; shift 2;;
    --owns=*) add_owns_path "${1#*=}"; shift;;
    --orchestrator-model) [[ $# -ge 2 ]] || { echo "agent-delegate: --orchestrator-model requires a model" >&2; exit 2; }; ORCHESTRATOR_MODEL="$2"; shift 2;;
    --orchestrator-model=*) ORCHESTRATOR_MODEL="${1#*=}"; shift;;
    --orchestrator-thinking) [[ $# -ge 2 ]] || { echo "agent-delegate: --orchestrator-thinking requires a thinking level" >&2; exit 2; }; ORCHESTRATOR_THINKING="$2"; shift 2;;
    --orchestrator-thinking=*) ORCHESTRATOR_THINKING="${1#*=}"; shift;;
    -m|--model) [[ $# -ge 2 ]] || { echo "agent-delegate: $1 requires a model" >&2; exit 2; }; MODEL="$2"; shift 2;;
    --role) [[ $# -ge 2 ]] || { echo "agent-delegate: --role requires write|audit|brainstorm|research" >&2; exit 2; }; ROLE="$2"; shift 2;;
    --thinking) [[ $# -ge 2 ]] || { echo "agent-delegate: --thinking requires a level" >&2; exit 2; }; THINKING="$2"; shift 2;;
    --contributor) [[ $# -ge 2 ]] || { echo "agent-delegate: --contributor requires on|off" >&2; exit 2; }; CONTRIBUTOR="$2"; shift 2;;
    --write) EXPLICIT_WRITE=1; shift;;
    --read-only) EXPLICIT_READONLY=1; shift;;
    --allow-unverified-readonly) ALLOW_UNVERIFIED_RO=1; shift;;
    --quick) set_preset "quick"; shift;;
    --ephemeral) set_preset "ephemeral"; shift;;
    --eng|--engineering) set_preset "engineering"; shift;;
    --preset) [[ $# -ge 2 ]] || { echo "agent-delegate: --preset requires a preset name" >&2; exit 2; }; set_preset "$2"; shift 2;;
    --disable-sandbox) DISABLE_SANDBOX=1; shift;;
    --allow-cjk) ALLOW_CJK=1; shift;;
    --no-fallback) NO_FALLBACK=1; shift;;
    --no-budget-refresh) NO_BUDGET_REFRESH=1; shift;;
    --no-burn) NO_BURN=1; shift;;
    -h|--help) usage; exit 0;;
    --) shift; PROMPT="$*"; break;;
    -*)
      echo "agent-delegate: unknown option '$1' (pass -- before a prompt starting with '-')" >&2
      exit 2
      ;;
    *)
      # Allow a bare trailing prompt ONLY if no later `--` exists (otherwise a loose arg before `--` was likely misplaced)
      for rem in "${@:2}"; do
        if [[ "$rem" == "--" ]]; then
          echo "agent-delegate: unexpected positional argument '$1' before '--' (use -L \"$1\" for a label, or put the label right after the agent name in aw)" >&2
          exit 2
        fi
      done
      PROMPT="$*"
      break
      ;;
  esac
done

if [[ $DYNAMIC_TMO_FLAG -eq 1 && $HARD_TMO_FLAG -eq 1 ]]; then
  echo "agent-delegate: conflicting options: --dynamic-timeout and --hard-timeout cannot be combined" >&2
  exit 2
fi

[[ -n "${LOOP_KEY//[[:space:]]/}" ]] || LOOP_KEY=""
[[ -n "${ACK_LOOP//[[:space:]]/}" ]] || ACK_LOOP=""

# Normalize canonical 5 roles + legacy aliases + custom role slugs (`^[a-z0-9][a-z0-9-]{1,31}$`).
# ROLE_SOURCE records provenance: an explicit --role-source wins; otherwise explicit, or legacy_alias when
# the caller used write|audit|research|brainstorm. A role defaulted from mode/preset is marked "inferred" below.
ROLE_AUTO_SOURCE="explicit"
if [[ -n "$ROLE" ]]; then
  case "$ROLE" in
    write) ROLE="project-coding"; ROLE_AUTO_SOURCE="legacy_alias" ;;
    audit) ROLE="review"; ROLE_AUTO_SOURCE="legacy_alias" ;;
    research) ROLE="scout"; ROLE_AUTO_SOURCE="legacy_alias" ;;
    brainstorm) ROLE="advisor"; ROLE_AUTO_SOURCE="legacy_alias" ;;
    scout|fast-task|project-coding|review|advisor) ;;
    *)
      if [[ ! "$ROLE" =~ ^[a-z0-9][a-z0-9-]{1,31}$ ]]; then
        echo "agent-delegate: invalid --role '$ROLE' (expected scout|fast-task|project-coding|review|advisor or custom slug)" >&2
        exit 2
      fi
      ;;
  esac
  [[ -n "$ROLE_SOURCE" ]] || ROLE_SOURCE="$ROLE_AUTO_SOURCE"
fi

if [[ -n "$ROLE_SOURCE" && ! "$ROLE_SOURCE" =~ ^[a-z][a-z0-9_-]{0,31}$ ]]; then
  echo "agent-delegate: invalid --role-source '$ROLE_SOURCE' (expected a short lowercase label such as explicit|policy|inferred)" >&2
  exit 2
fi
if [[ -n "$SPECIALTY" ]]; then
  SPECIALTY="$(printf '%s' "$SPECIALTY" | tr '[:upper:]' '[:lower:]')"
  if [[ ! "$SPECIALTY" =~ ^[a-z0-9][a-z0-9-]{1,39}$ ]]; then
    echo "agent-delegate: invalid --specialty '$SPECIALTY' (expected a lowercase slug like backend-systems)" >&2
    exit 2
  fi
  [[ -n "$SPECIALTY_SOURCE" ]] || SPECIALTY_SOURCE="explicit"
else
  SPECIALTY_SOURCE=""
fi
if [[ -n "$SPECIALTY_SOURCE" && ! "$SPECIALTY_SOURCE" =~ ^[a-z][a-z0-9_-]{0,31}$ ]]; then
  echo "agent-delegate: invalid --specialty-source '$SPECIALTY_SOURCE' (expected a short lowercase label such as explicit|policy)" >&2
  exit 2
fi

_WF_ID_RE='^wf_[A-Za-z0-9][A-Za-z0-9._-]{5,63}$'
_RUN_ID_RE='^[A-Za-z0-9._-]+$'
if [[ -n "$WORKFLOW_ID" ]]; then
  if [[ "$WORKFLOW_ID" == *$'\n'* || ! "$WORKFLOW_ID" =~ $_WF_ID_RE ]]; then
    echo "agent-delegate: invalid --workflow/--workflow-id '$WORKFLOW_ID' (expected ^wf_[A-Za-z0-9][A-Za-z0-9._-]{5,63}\$)" >&2
    exit 2
  fi
fi
if [[ -n "$WORKFLOW_STAGE" ]]; then
  case "$WORKFLOW_STAGE" in
    execute|review|fix|verify|support) ;;
    *)
      echo "agent-delegate: invalid --workflow-stage '$WORKFLOW_STAGE' (expected execute|review|fix|verify|support)" >&2
      exit 2
      ;;
  esac
fi
if [[ -n "$WORKFLOW_ROUND" ]]; then
  if [[ "$WORKFLOW_ROUND" == *$'\n'* || ! "$WORKFLOW_ROUND" =~ ^[1-9][0-9]*$ ]]; then
    echo "agent-delegate: invalid --workflow-round '$WORKFLOW_ROUND' (expected integer >= 1)" >&2
    exit 2
  fi
fi
if [[ -n "$COMPLEXITY_TIER" ]]; then
  case "$COMPLEXITY_TIER" in
    L0|L1|L2|L3|L4) ;;
    *)
      echo "agent-delegate: invalid --complexity-tier '$COMPLEXITY_TIER' (expected L0|L1|L2|L3|L4)" >&2
      exit 2
      ;;
  esac
fi
if [[ ${OWNS_COUNT_EXPLICIT:-0} -eq 1 || -n "$OWNS_COUNT" ]]; then
  if [[ -z "$OWNS_COUNT" || "$OWNS_COUNT" == *$'\n'* || ! "$OWNS_COUNT" =~ ^[0-9]+$ ]]; then
    echo "agent-delegate: invalid --owns-count '$OWNS_COUNT' (expected non-negative integer)" >&2
    exit 2
  fi
fi
if [[ ${OWNS_COUNT_EXPLICIT:-0} -eq 0 && ${OWNS_PATH_CONCRETE:-0} -gt 0 ]]; then
  OWNS_COUNT="$OWNS_PATH_CONCRETE"
fi
load_custom_role_complexity_args() {
  CUSTOM_ROLE_CX_ARGS=()
  local r="${ROLE:-}"
  case "$r" in
    ""|scout|fast-task|project-coding|review|advisor|write|audit|brainstorm|research) return 0;;
  esac
  [[ -f "$SCRIPT_DIR/agent-budget.py" ]] || return 0
  local _rc_out=""
  _rc_out="$("$PYTHON_BIN" - "$SCRIPT_DIR/agent-budget.py" "$r" 2>/dev/null <<'PY'
import importlib.util, sys
spec = importlib.util.spec_from_file_location('_ab_rc', sys.argv[1])
mod = importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
cfg = mod._custom_role_cfg(sys.argv[2])
mt = cfg.get('min_tier') if isinstance(cfg, dict) else None
bo = cfg.get('bad_outcome_usd') if isinstance(cfg, dict) else None
mt_s = str(mt) if isinstance(mt, int) and not isinstance(mt, bool) and 1 <= mt <= 4 else ''
bo_s = str(bo) if isinstance(bo, (int, float)) and not isinstance(bo, bool) and bo >= 0 else ''
print(f'{mt_s}\t{bo_s}')
PY
  )" || return 0
  local _mt="" _bo="" _tab=$'\t'
  if [[ -n "$_rc_out" && "$_rc_out" != *$'\n'* && "$_rc_out" == *"$_tab"* ]]; then
    _mt="${_rc_out%%"$_tab"*}"
    _bo="${_rc_out#*"$_tab"}"
    [[ -n "$_mt" ]] && CUSTOM_ROLE_CX_ARGS+=(--role-min-tier "$_mt")
    [[ -n "$_bo" ]] && CUSTOM_ROLE_CX_ARGS+=(--role-bad-outcome-usd "$_bo")
  fi
}
if [[ -n "$COMPLEXITY_TIER" && -n "$ROLE" ]]; then
  if [[ ! -f "$SCRIPT_DIR/fleet_metrics.py" ]]; then
    echo "agent-delegate: fleet_metrics.py missing; cannot validate --complexity-tier" >&2
    exit 2
  fi
  load_custom_role_complexity_args
  early_cx_args=(resolve-complexity --role "$ROLE" --specialty "$SPECIALTY" --explicit "$COMPLEXITY_TIER" --strict-floor --format tsv)
  [[ ${#CUSTOM_ROLE_CX_ARGS[@]} -gt 0 ]] && early_cx_args+=("${CUSTOM_ROLE_CX_ARGS[@]}")
  if ! "$PYTHON_BIN" "$SCRIPT_DIR/fleet_metrics.py" "${early_cx_args[@]}" >/dev/null; then
    echo "agent-delegate: invalid --complexity-tier '$COMPLEXITY_TIER' for role '$ROLE' (below role safety floor)" >&2
    exit 2
  fi
fi
if [[ -n "$RETRY_OF" ]]; then
  if [[ "$RETRY_OF" == *$'\n'* || ${#RETRY_OF} -gt 128 || "$RETRY_OF" == "." || "$RETRY_OF" == ".." || "$RETRY_OF" == -* || ! "$RETRY_OF" =~ $_RUN_ID_RE ]]; then
    echo "agent-delegate: invalid --retry-of '$RETRY_OF' (expected valid run_id)" >&2
    exit 2
  fi
fi
if [[ ${#DEPENDS_ON_IDS[@]} -gt 0 ]]; then
  for _dep_id in "${DEPENDS_ON_IDS[@]}"; do
    if [[ "$_dep_id" == *$'\n'* || ${#_dep_id} -gt 128 || "$_dep_id" == "." || "$_dep_id" == ".." || "$_dep_id" == -* || ! "$_dep_id" =~ $_RUN_ID_RE ]]; then
      echo "agent-delegate: invalid --depends-on run_id '$_dep_id'" >&2
      exit 2
    fi
  done
fi

if [[ -n "$CONTRIBUTOR" && "$CONTRIBUTOR" != "on" && "$CONTRIBUTOR" != "off" ]]; then
  echo "agent-delegate: --contributor must be 'on' or 'off' (got '$CONTRIBUTOR')" >&2; exit 2
fi

if [[ -z "$PROMPT" && ! -t 0 ]]; then PROMPT="$(cat)"; fi
[[ -n "$PROMPT" ]] || { echo "agent-delegate: empty prompt" >&2; exit 2; }
BRIEF_CHARS=${#PROMPT}
[[ -d "$DIR" ]] || { echo "agent-delegate: no such directory: $DIR" >&2; exit 2; }

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GATE_PY="$SCRIPT_DIR/fleet-gate.py"
# Compatibility with an older script bundle; never bypass a missing gate.
[[ -f "$GATE_PY" ]] || GATE_PY="$SCRIPT_DIR/english-gate.py"
REG_PY="$SCRIPT_DIR/agent-registry.py"
ROUTING_PY="$SCRIPT_DIR/agent-routing.py"
BUDGET_PY="$SCRIPT_DIR/agent-budget.py"
RUNTIME_PY="$SCRIPT_DIR/agent-runtime.py"
HYGIENE_PY="$SCRIPT_DIR/agent-hygiene.py"
STREAM_PY="$SCRIPT_DIR/agent-stream.py"
METRICS_PY="$SCRIPT_DIR/fleet_metrics.py"

# Fail-closed English gate validation unless explicitly bypassed with --allow-cjk
if [[ $ALLOW_CJK -eq 0 ]]; then
  if [[ ! -f "$GATE_PY" ]]; then
    echo "agent-delegate: fleet-gate.py missing at '$GATE_PY'; failing closed" >&2; exit 2
  fi
  printf '%s' "$PROMPT" | "$PYTHON_BIN" "$GATE_PY" --mode agent || exit $?
fi

if [[ ! -f "$REG_PY" ]]; then
  echo "agent-delegate: agent-registry.py missing at '$REG_PY'; failing closed" >&2; exit 2
fi

DEPTH="${AGENT_DELEGATE_DEPTH:-0}"
if [[ "$DEPTH" -ge 1 ]]; then
  echo "agent-delegate: refusing nested delegation (depth=$DEPTH)" >&2; exit 3
fi
CHILD_DELEGATE_DEPTH=$((DEPTH + 1))

CANON_DIR="$("$PYTHON_BIN" -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$DIR")"
CANON_DIR="${CANON_DIR%$'\r'}"

GPT_PRIMARY="${AGENT_DELEGATE_GPT_PRIMARY:-pi}"
if [[ "$GPT_PRIMARY" != "pi" && "$GPT_PRIMARY" != "omp" ]]; then
  echo "agent-delegate: invalid AGENT_DELEGATE_GPT_PRIMARY='$GPT_PRIMARY' (must be pi or omp)" >&2; exit 2
fi
KIMI_ROUTE="${AGENT_DELEGATE_KIMI_ROUTE:-pi}"
if [[ "$KIMI_ROUTE" != "pi" && "$KIMI_ROUTE" != "cli" ]]; then
  echo "agent-delegate: invalid AGENT_DELEGATE_KIMI_ROUTE='$KIMI_ROUTE' (must be pi or cli)" >&2; exit 2
fi

STATE_LOCK=""
LOCK_OWNED=0
OUT_BUF=""
ERR_BUF=""
AGY_SCRATCH_DIR=""
AGY_PRIVATE_DIR=""
WRITER_MARKER=""
GIT_SNAP_FILE=""
STREAM_PID=""
STARTED_MARKER=""
RECORDED_END=0
META_IN_FLIGHT=0
CLEANUP_FILES=()

cleanup() {
  local f
  declare -F settle_delegate_reservations >/dev/null 2>&1 && settle_delegate_reservations
  if [[ -n "$WRITER_MARKER" && -e "$WRITER_MARKER" ]]; then
    rm -f "$WRITER_MARKER" 2>/dev/null || true
  fi
  if [[ -n "$GIT_SNAP_FILE" && -f "$GIT_SNAP_FILE" && -f "$HYGIENE_PY" ]]; then
    if "$PYTHON_BIN" "$HYGIENE_PY" has-other-writers --repo "$CANON_DIR" --self-pid "$OWNER_PID" 2>/dev/null; then
      "$PYTHON_BIN" "$HYGIENE_PY" reconcile --repo "$CANON_DIR" --before "$GIT_SNAP_FILE" --report-only || true
    else
      "$PYTHON_BIN" "$HYGIENE_PY" reconcile --repo "$CANON_DIR" --before "$GIT_SNAP_FILE" || true
    fi
  fi
  for f in ${CLEANUP_FILES[@]+"${CLEANUP_FILES[@]}"}; do
    [[ -n "$f" && -e "$f" ]] && rm -f "$f"
  done
  if [[ -n "$AGY_SCRATCH_DIR" && -d "$AGY_SCRATCH_DIR" ]]; then
    rm -rf "$AGY_SCRATCH_DIR" 2>/dev/null || true
  fi
  if [[ -n "$AGY_PRIVATE_DIR" && -d "$AGY_PRIVATE_DIR" ]]; then
    rm -rf "$AGY_PRIVATE_DIR" 2>/dev/null || true
  fi
  if [[ $LOCK_OWNED -eq 1 && -n "$STATE_LOCK" && -d "$STATE_LOCK" ]]; then
    rm -f "$STATE_LOCK/pid" 2>/dev/null || true
    rmdir "$STATE_LOCK" 2>/dev/null || true
  fi
}
trap cleanup EXIT

meta_read() {
  local meta_file="$1" key="$2" _val=""
  _val="$("$PYTHON_BIN" - "$meta_file" "$key" <<'PY'
import json, sys
try:
    data = json.load(open(sys.argv[1], "r", encoding="utf-8"))
    val = data.get(sys.argv[2], "")
    print("" if val is None else val)
except Exception:
    print("")
PY
)"
  printf '%s' "${_val%$'\r'}"
}

meta_write() {
  local meta_file="$1" backend="$2" workspace="$3" mode="$4" sid="$5" sfile="$6" turns="$7" status="$8" agent_id="${9:-}" model="${10:-}" thinking="${11:-}"
  "$PYTHON_BIN" - "$meta_file" "$backend" "$workspace" "$mode" "$sid" "$sfile" "$turns" "$status" "$agent_id" "$model" "$thinking" <<'PY'
import json, os, sys, tempfile
meta_file, backend, workspace, mode, sid, sfile, turns, status, agent_id, model = sys.argv[1:11]
thinking = sys.argv[11] if len(sys.argv) > 11 else ""
data = {
    "backend": backend,
    "agent_id": agent_id or None,
    "model": model or None,
    "thinking": thinking or None,
    "workspace": workspace,
    "mode": mode,
    "session_id": sid or None,
    "session_file": sfile or None,
    "turns": int(turns),
    "status": status,
}
parent = os.path.dirname(meta_file)
os.makedirs(parent, exist_ok=True)
fd, tmp = tempfile.mkstemp(prefix=".meta.", suffix=".tmp", dir=parent)
with os.fdopen(fd, "w", encoding="utf-8") as f:
    json.dump(data, f, indent=2)
    f.write("\n")
os.replace(tmp, meta_file)
PY
}

# Pre-read existing STATE_DIR manifest so `gpt` resumes stay pinned to Turn 1's backend.
IS_RESUME=0
LOCK_OWNED=0
PRIOR_TURNS=0
SAVED_SID=""
SAVED_SFILE=""
META_FILE=""
PINNED_BACKEND=""
PINNED_AGENT=""
PINNED_MODEL=""
PINNED_WS=""
PINNED_MODE=""
PRIOR_STATUS=""

if [[ -n "$STATE_DIR" ]]; then
  if [[ $EXPLICIT_STATELESS -eq 1 ]]; then
    echo "agent-delegate: conflicting options: -s/--session and --stateless cannot be combined" >&2
    exit 2
  fi
  mkdir -p "$STATE_DIR"
  STATE_DIR="$("$PYTHON_BIN" -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$STATE_DIR")"
  STATE_DIR="${STATE_DIR%$'\r'}"
  STATE_LOCK="$STATE_DIR/.lock"
  # Serialize both stale-owner recovery and acquisition: a second contender must
  # never remove a lock that the first contender just acquired.
  if ! "$PYTHON_BIN" - "$STATE_LOCK" "$OWNER_PID" "$SCRIPT_DIR" <<'PY'
import os, sys
lock, owner, script_dir = sys.argv[1], sys.argv[2], sys.argv[3]
if script_dir and script_dir not in sys.path:
    sys.path.insert(0, script_dir)
import fleet_compat
fcntl = fleet_compat.fcntl
with open(lock + '.guard', 'a') as guard:
    fcntl.flock(guard, fcntl.LOCK_EX)
    try:
        if os.path.lexists(lock):
            if os.path.islink(lock):
                sys.exit(73)
            try:
                with open(os.path.join(lock, 'pid')) as stream:
                    pid = int(stream.read().strip())
                if pid <= 1:
                    sys.exit(73)
                if fleet_compat.IS_WINDOWS:
                    alive = fleet_compat.pid_alive(pid)
                    if alive:
                        sys.exit(73)
                else:
                    os.kill(pid, 0)
            except ProcessLookupError:
                # Only ESRCH proves the owner dead; EPERM/unknown owners fail closed.
                os.unlink(os.path.join(lock, 'pid'))
                os.rmdir(lock)
            except (OSError, ValueError, OverflowError):
                sys.exit(73)
            else:
                if fleet_compat.IS_WINDOWS:
                    os.unlink(os.path.join(lock, 'pid'))
                    os.rmdir(lock)
                else:
                    sys.exit(73)
        os.mkdir(lock)
        with open(os.path.join(lock, 'pid'), 'w') as stream:
            stream.write(owner + '\n')
    finally:
        fcntl.flock(guard, fcntl.LOCK_UN)
PY
  then
    echo "agent-delegate: STATE_DIR is locked by another active invocation: $STATE_DIR" >&2
    exit 73
  fi
  LOCK_OWNED=1
  META_FILE="$STATE_DIR/meta.json"
  if [[ -f "$META_FILE" ]]; then
    if ! "$PYTHON_BIN" -c 'import json,sys; d=json.load(open(sys.argv[1],"r",encoding="utf-8")); assert isinstance(d,dict)' "$META_FILE" 2>/dev/null; then
      echo "agent-delegate: corrupt session manifest '$META_FILE'; inspect or start a fresh STATE_DIR" >&2
      exit 2
    fi
    PINNED_BACKEND="$(meta_read "$META_FILE" backend)"
    PINNED_AGENT="$(meta_read "$META_FILE" agent_id)"
    PINNED_MODEL="$(meta_read "$META_FILE" model)"
    PINNED_WS="$(meta_read "$META_FILE" workspace)"
    PINNED_MODE="$(meta_read "$META_FILE" mode)"
    SAVED_SID="$(meta_read "$META_FILE" session_id)"
    SAVED_SFILE="$(meta_read "$META_FILE" session_file)"
    PRIOR_TURNS="$(meta_read "$META_FILE" turns)"
    PRIOR_STATUS="$(meta_read "$META_FILE" status)"
    [[ -n "$PRIOR_TURNS" ]] || PRIOR_TURNS=0
    if [[ "$PRIOR_TURNS" -ge 1 || -n "$SAVED_SID" || -n "$SAVED_SFILE" ]]; then
      IS_RESUME=1
    fi
  fi
fi

# Resolve preferred GPT backend (`pi` vs `omp`), respecting pinned session or active /gate only pool
EFF_GPT_PRIMARY="$GPT_PRIMARY"
if [[ -n "$PINNED_BACKEND" && ( "$PINNED_BACKEND" == "pi" || "$PINNED_BACKEND" == "omp" ) ]]; then
  EFF_GPT_PRIMARY="$PINNED_BACKEND"
elif [[ -f "$GATE_PY" ]]; then
  EFF_GPT_PRIMARY="$("$PYTHON_BIN" "$GATE_PY" --resolve-gpt --conv-id="${ANTIGRAVITY_CONVERSATION_ID:-}" 2>/dev/null || echo "$GPT_PRIMARY")"
  EFF_GPT_PRIMARY="${EFF_GPT_PRIMARY%$'\r'}"
fi

# Universal dynamic-timeout policy. Variables (all set together by resolve_timeout_vars):
#   TMO_BASE / TMO_MAX   initial budget and the ceiling an actively working run may be extended to
#   TMO_STEP             seconds granted per extension; TMO_ACTIVE_WIN / TMO_SILENT_TOOL_WIN activity windows
#   TMO_MODE             "dynamic" or "hard"; TMO_OBS adapter observability (structured|opaque)
#   TMO_CHILD            timeout handed to children with their own wall clock (agy --print-timeout) = ceiling
set_hard_timeout_vars() {
  TMO_BASE="$TMO"; TMO_MAX="$TMO"; TMO_STEP="60"; TMO_ACTIVE_WIN="90"; TMO_SILENT_TOOL_WIN="180"
  TMO_MODE="hard"; TMO_CHILD="$TMO"; TMO_OBS="opaque"
}

# Re-run after any change to ADAPTER/TMO (initial registry resolve and quota failover). Returns 2 with the
# fleet_metrics diagnostics forwarded on stderr for a contradictory/invalid policy (TMO_* untouched then).
resolve_timeout_vars() {
  if [[ ! -f "$METRICS_PY" ]]; then
    set_hard_timeout_vars
    return 0
  fi
  local tp_args=(timeout-policy --shell --adapter "${ADAPTER:-}" --preset "${PRESET:-}" --env-dynamic "${AGY_DYNAMIC_TIMEOUT:-1}")
  if [[ -n "$TMO" ]]; then
    if [[ -n "$TMO_EXPLICIT" && $PLANNER_BUDGET_FLAG -eq 0 ]]; then
      tp_args+=(--explicit-timeout "$TMO")
    else
      # Registry/preset defaults and planner budgets are only the dynamic BASE; they are never a user hard limit.
      tp_args+=(--planner-budget "$TMO")
    fi
  fi
  local mx="$MAX_TMO_EXPLICIT" step="${EXTEND_STEP_EXPLICIT:-${AGY_TIMEOUT_EXTEND_STEP:-}}" win="${ACTIVE_WIN_EXPLICIT:-${AGY_TIMEOUT_ACTIVE_WINDOW:-}}"
  if [[ -z "$mx" && -n "${AGY_MAX_TIMEOUT:-}" ]]; then
    mx="$AGY_MAX_TIMEOUT"
    # A global ceiling below this run's base must not turn a long run into a usage error: clamp to the base (= no extension).
    if [[ "$mx" =~ ^[0-9]+$ && "$TMO" =~ ^[0-9]+$ ]] && (( 10#$mx < 10#$TMO )); then mx="$TMO"; fi
  fi
  [[ -n "$mx" ]] && tp_args+=(--max-timeout "$mx")
  [[ -n "$step" ]] && tp_args+=(--extend-step "$step")
  [[ -n "$win" ]] && tp_args+=(--active-window "$win")
  [[ $DYNAMIC_TMO_FLAG -eq 1 ]] && tp_args+=(--dynamic-timeout)
  [[ $HARD_TMO_FLAG -eq 1 ]] && tp_args+=(--hard-timeout)

  local tp_out="" tp_rc=0
  tp_out="$("$PYTHON_BIN" "$METRICS_PY" "${tp_args[@]}" 2>&1)" || tp_rc=$?
  if [[ $tp_rc -ne 0 ]]; then
    printf '%s\n' "$tp_out" >&2
    echo "agent-delegate: invalid timeout policy (fleet_metrics timeout-policy exited $tp_rc)" >&2
    return 2
  fi
  # Whitelist + strip `export ` so the values stay shell-local instead of leaking into adapter environments.
  local tp_env
  tp_env="$(printf '%s\n' "$tp_out" | sed -E -n 's/^export ((TIMEOUT_POLICY_VERSION|TIMEOUT_MODE|BASE_TIMEOUT_S|MAX_TIMEOUT_S|EXTEND_STEP_S|ACTIVE_WINDOW_S|SILENT_TOOL_WINDOW_S|CHILD_TIMEOUT_S|OBSERVABILITY|RECOMMENDED_TIMEOUT_S)=.*)$/\1/p')"
  local TIMEOUT_POLICY_VERSION="" TIMEOUT_MODE="" BASE_TIMEOUT_S="" MAX_TIMEOUT_S="" EXTEND_STEP_S="" ACTIVE_WINDOW_S=""
  local SILENT_TOOL_WINDOW_S="" CHILD_TIMEOUT_S="" OBSERVABILITY="" RECOMMENDED_TIMEOUT_S=""
  eval "$tp_env"
  if [[ ! "$BASE_TIMEOUT_S" =~ ^[0-9]+$ || ! "$MAX_TIMEOUT_S" =~ ^[0-9]+$ || ! "$CHILD_TIMEOUT_S" =~ ^[0-9]+$ \
        || ! "$EXTEND_STEP_S" =~ ^[0-9]+$ || -z "$ACTIVE_WINDOW_S" || -z "$SILENT_TOOL_WINDOW_S" || -z "$TIMEOUT_MODE" ]]; then
    echo "agent-delegate: WARNING timeout-policy output incomplete; falling back to a hard ${TMO}s timeout" >&2
    set_hard_timeout_vars
    return 0
  fi
  TMO_BASE="$BASE_TIMEOUT_S"; TMO_MAX="$MAX_TIMEOUT_S"; TMO_STEP="$EXTEND_STEP_S"; TMO_ACTIVE_WIN="$ACTIVE_WINDOW_S"
  TMO_SILENT_TOOL_WIN="$SILENT_TOOL_WINDOW_S"; TMO_MODE="$TIMEOUT_MODE"; TMO_CHILD="$CHILD_TIMEOUT_S"; TMO_OBS="${OBSERVABILITY:-opaque}"
  return 0
}

# One-line TIMEOUT report (exit 142 -> 124). Prefers the stream summary (budget actually in force, extensions
# granted, stop reason); falls back to the resolved base timeout when no summary was written.
timeout_report_line() {
  "$PYTHON_BIN" - "${SUMMARY_FILE:-}" "${TMO_BASE:-${TMO:-0}}" <<'PY' 2>/dev/null
import json, math, sys

path, base_arg = sys.argv[1], sys.argv[2]


def num(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) and value >= 0 else None


def fmt(value):
    return str(int(value)) if float(value).is_integer() else "%.1f" % value


try:
    data = json.load(open(path, "r", encoding="utf-8"))
    if not isinstance(data, dict):
        data = {}
except Exception:
    data = {}
timing = data.get("timing") if isinstance(data.get("timing"), dict) else {}


def get(key):
    return timing[key] if timing.get(key) is not None else data.get(key)


try:
    base_default = float(base_arg)
except ValueError:
    base_default = 0.0
budget, base = num(get("timeout_budget_s")), num(get("base_timeout_s"))
ext_n, ext_s = int(num(get("timeout_extensions")) or 0), num(get("extended_s")) or 0.0
reason = str(get("stop_reason") or data.get("exit_class") or "")
if ext_n > 0:
    base = base if base is not None else (max(0.0, budget - ext_s) if budget is not None else base_default)
    total = budget if budget is not None else base + ext_s
    parts = ["base %ss" % fmt(base), "extended +%ss x%d" % (fmt(ext_s), ext_n)]
    if reason:
        parts.append("reason: %s" % reason)
    print("agent-delegate: TIMEOUT after %ss (%s)" % (fmt(total), ", ".join(parts)))
else:
    print("agent-delegate: TIMEOUT after %ss" % fmt(budget if budget else base_default))
PY
}

# Resolve agent, route, adapter, pool, thinking, timeout, mode, and prompt clause via shared registry
RES_ARGS=(resolve --kimi-route "$KIMI_ROUTE" --gpt-primary "$EFF_GPT_PRIMARY" --sh)
[[ -n "$MODEL" ]] && RES_ARGS+=(--model "$MODEL")
[[ -n "$THINKING" ]] && RES_ARGS+=(--thinking "$THINKING")
[[ -n "$PRESET" ]] && RES_ARGS+=(--preset "$PRESET")
[[ $EXPLICIT_WRITE -eq 1 ]] && RES_ARGS+=(--write)
[[ $EXPLICIT_READONLY -eq 1 ]] && RES_ARGS+=(--read-only)
[[ -n "$STATE_DIR" ]] && RES_ARGS+=(--session "$STATE_DIR")
[[ $EXPLICIT_STATELESS -eq 1 ]] && RES_ARGS+=(--stateless)
[[ $ALLOW_UNVERIFIED_RO -eq 1 ]] && RES_ARGS+=(--allow-unverified-readonly)
[[ -n "$TMO_EXPLICIT" ]] && RES_ARGS+=(--timeout "$TMO_EXPLICIT")
RES_ARGS+=(-- "$CLI")

RES_OUT=""
if ! RES_OUT="$("$PYTHON_BIN" "$REG_PY" "${RES_ARGS[@]}")"; then
  exit 2
fi
RES_OUT="${RES_OUT//$'\r'/}"
eval "$RES_OUT"

AGENT_ID="$REG_AGENT_ID"
CMD_BIN="$REG_CMD_BIN"
ADAPTER="$REG_ADAPTER"
MODEL="$REG_MODEL"
THINKING="$REG_THINKING"
TMO="$REG_TIMEOUT"
WRITE="$REG_WRITE"
MODE="$REG_MODE"
POOL="$REG_POOL"
GATE_BACKEND="$REG_GATE_BACKEND"
DISPLAY_BACKEND="$REG_DISPLAY_BACKEND"
STREAM_PARSER="$REG_STREAM_PARSER"
BILLING_MODE=""
if [[ "$ADAPTER" == "muse" && -n "${META_API_KEY:-}" ]]; then
  BILLING_MODE="api_key"
fi
SUPPORTS_SYS_PROMPT="$REG_SUPPORTS_SYS_PROMPT"
PROMPT_CLAUSE="$REG_PROMPT_CLAUSE"

# Fail fast (exit 2, fleet_metrics stderr forwarded) on a contradictory policy such as --max-timeout < -t.
TMO_BASE=""; TMO_MAX=""; TMO_STEP=""; TMO_ACTIVE_WIN=""; TMO_SILENT_TOOL_WIN=""; TMO_MODE=""; TMO_CHILD=""; TMO_OBS=""
resolve_timeout_vars || exit 2

if [[ $DISABLE_SANDBOX -eq 1 && ( "$ADAPTER" != "muse" || $WRITE -ne 1 ) ]]; then
  echo "agent-delegate: --disable-sandbox requires the muse adapter and --write" >&2; exit 2
fi

# Enforce STATE_DIR pinning invariants against resolved backend/workspace/mode
if [[ -n "$STATE_DIR" && -f "$META_FILE" ]]; then
  if [[ -n "$PINNED_BACKEND" && "$DISPLAY_BACKEND" != "$PINNED_BACKEND" ]]; then
    echo "agent-delegate: STATE_DIR '$STATE_DIR' is pinned to backend '$PINNED_BACKEND' (resolved '$DISPLAY_BACKEND'). Start a fresh STATE_DIR with a handoff summary to switch backends." >&2
    exit 2
  fi
  if [[ -n "$PINNED_WS" && "$PINNED_WS" != "$CANON_DIR" ]]; then
    echo "agent-delegate: STATE_DIR '$STATE_DIR' is pinned to workspace '$PINNED_WS' (got '$CANON_DIR')." >&2
    exit 2
  fi
  if [[ -n "$PINNED_MODE" && "$PINNED_MODE" != "$MODE" ]]; then
    if [[ "$PINNED_MODE" == "write" && "$MODE" == "read-only" ]]; then
      echo "agent-delegate: STATE_DIR '$STATE_DIR' is pinned to mode 'write' (got 'read-only'). Pass --write or --eng again to resume, or start a fresh STATE_DIR for read-only work." >&2
    else
      echo "agent-delegate: STATE_DIR '$STATE_DIR' is pinned to mode '$PINNED_MODE' (got '$MODE'). Start a fresh STATE_DIR to change permissions." >&2
    fi
    exit 2
  fi
  if [[ -n "$PINNED_MODEL" && -n "$MODEL" && "$PINNED_MODEL" != "$MODEL" ]]; then
    echo "agent-delegate: NOTE resuming '$STATE_DIR' with model '$MODEL' (Turn 1 used '$PINNED_MODEL')" >&2
  fi
  if [[ "$PRIOR_STATUS" == "in_flight" ]]; then
    echo "agent-delegate: WARNING previous turn in '$STATE_DIR' ended in_flight; inspect workspace state before trusting history." >&2
  fi
fi

# Assign canonical role from effective mode x preset BEFORE focus/gate check when omitted.
if [[ -z "$ROLE" ]]; then
  if [[ $WRITE -eq 1 ]]; then
    if [[ "$PRESET" == "quick" ]]; then ROLE="fast-task"; else ROLE="project-coding"; fi
  else
    if [[ "$PRESET" == "quick" ]]; then ROLE="scout"; else ROLE="review"; fi
  fi
  ROLE_SOURCE="inferred"
fi

# Resolve and validate complexity once (v1 scheme) before any worker spawns; frozen across failover.
COMPLEXITY_SCHEME="v1"
COMPLEXITY_SOURCE="derived_role"
[[ -n "${USER_COMPLEXITY_TIER:-}" ]] && COMPLEXITY_SOURCE="explicit"
if [[ ! -f "$METRICS_PY" ]]; then
  echo "agent-delegate: fleet_metrics.py missing; failing closed" >&2
  exit 2
fi
load_custom_role_complexity_args
cx_args=(resolve-complexity --format tsv --role "${ROLE:-}" --specialty "${SPECIALTY:-}")
[[ -n "${OWNS_COUNT:-}" ]] && cx_args+=(--owns-count "$OWNS_COUNT")
if [[ -n "${USER_COMPLEXITY_TIER:-}" ]]; then
  cx_args+=(--explicit "$USER_COMPLEXITY_TIER" --strict-floor)
fi
[[ ${#CUSTOM_ROLE_CX_ARGS[@]} -gt 0 ]] && cx_args+=("${CUSTOM_ROLE_CX_ARGS[@]}")
cx_out="" cx_rc=0
cx_out="$("$PYTHON_BIN" "$METRICS_PY" "${cx_args[@]}")" || cx_rc=$?
if [[ $cx_rc -ne 0 ]]; then
  echo "agent-delegate: complexity resolution failed (exit $cx_rc)" >&2
  exit 2
fi
[[ $IS_MSYS -eq 1 ]] && cx_out="${cx_out%$'\r'}"
if [[ -z "$cx_out" || "$cx_out" == *$'\n'* || "$cx_out" == *$'\r'* ]]; then
  echo "agent-delegate: malformed complexity resolver output" >&2
  exit 2
fi
_cx_rest="$cx_out" _cx_tab=$'\t'
[[ "$_cx_rest" == *"$_cx_tab"* ]] || { echo "agent-delegate: malformed complexity resolver output" >&2; exit 2; }
COMPLEXITY_TIER="${_cx_rest%%"$_cx_tab"*}"; _cx_rest="${_cx_rest#*"$_cx_tab"}"
[[ "$_cx_rest" == *"$_cx_tab"* ]] || { echo "agent-delegate: malformed complexity resolver output" >&2; exit 2; }
COMPLEXITY_SOURCE="${_cx_rest%%"$_cx_tab"*}"; _cx_rest="${_cx_rest#*"$_cx_tab"}"
[[ "$_cx_rest" == *"$_cx_tab"* ]] || { echo "agent-delegate: malformed complexity resolver output" >&2; exit 2; }
COMPLEXITY_SCHEME="${_cx_rest%%"$_cx_tab"*}"; _cx_floor="${_cx_rest#*"$_cx_tab"}"
[[ "$_cx_floor" != *"$_cx_tab"* ]] || { echo "agent-delegate: malformed complexity resolver output" >&2; exit 2; }
case "$COMPLEXITY_TIER" in
  L0|L1|L2|L3|L4) ;;
  *) echo "agent-delegate: malformed complexity tier '$COMPLEXITY_TIER'" >&2; exit 2;;
esac
DERIVED_COMPLEXITY_TIER="$COMPLEXITY_TIER"

# Enforce active global/session focus-burn pool and time-window schedules after final pool resolution
if [[ -f "$GATE_PY" ]]; then
  "$PYTHON_BIN" "$GATE_PY" --check-backend "$GATE_BACKEND" --agent "$AGENT_ID" --pool "$POOL" --conv-id="${ANTIGRAVITY_CONVERSATION_ID:-}" || exit $?
else
  echo "agent-delegate: fleet-gate.py missing; failing closed" >&2; exit 2
fi

# Non-fatal budget preflight: refresh the quota snapshot only when the cache needs it and surface any
# COOLDOWN->recovered transition notices on stderr. Never blocks or fails the delegation.
if [[ $NO_BUDGET_REFRESH -eq 0 && "${AGY_BUDGET_AUTOREFRESH:-1}" != "0" && -f "$BUDGET_PY" ]]; then
  BUDGET_NOTICES="$("$PYTHON_BIN" "$BUDGET_PY" candidates --conv-id="${ANTIGRAVITY_CONVERSATION_ID:-}" --refresh-if-needed --emit-notices 2>/dev/null || true)"
  if [[ -n "$BUDGET_NOTICES" ]]; then
    while IFS= read -r _notice_line; do
      [[ -n "$_notice_line" ]] && echo "agent-delegate: $_notice_line" >&2
    done <<< "$BUDGET_NOTICES"
  fi
  unset BUDGET_NOTICES _notice_line
fi

# Enforce shared-pool admission & facts-only Turn-1 pin notice when agent-delegate.sh is
# invoked directly without an upstream reservation from bin/aw or agent-runtime.py.
DELEGATE_OWNED_RESERVATION_ID=""
DELEGATE_FAILOVER_RESERVATION_ID=""
settle_delegate_reservations() {
  local _rid
  for _rid in "$DELEGATE_FAILOVER_RESERVATION_ID" "$DELEGATE_OWNED_RESERVATION_ID"; do
    if [[ -n "$_rid" && -f "$SCRIPT_DIR/agent-runtime.py" ]]; then
      "$PYTHON_BIN" "$SCRIPT_DIR/agent-runtime.py" settle-pin --reservation-id "$_rid" >/dev/null 2>&1 || true
    fi
  done
  DELEGATE_FAILOVER_RESERVATION_ID=""
  DELEGATE_OWNED_RESERVATION_ID=""
}
if [[ -z "${AGY_POOL_RESERVATION_ID:-}" && -z "${AGY_RUN_ID:-}" && -f "$SCRIPT_DIR/agent-runtime.py" ]]; then
  _ADMIT_ARGS=(admit-pin --agent "$AGENT_ID" --owner-pid "$OWNER_PID" --timeout "$TMO")
  [[ -n "${ROLE:-}" ]] && _ADMIT_ARGS+=(--role "$ROLE")
  [[ $IS_RESUME -eq 1 ]] && _ADMIT_ARGS+=(--is-resume)
  [[ "${QUIET:-0}" -eq 1 ]] && _ADMIT_ARGS+=(--quiet)
  [[ "${JSON_OUTPUT:-0}" -eq 1 ]] && _ADMIT_ARGS+=(--json)
  _ADMIT_JSON="$("$PYTHON_BIN" "$SCRIPT_DIR/agent-runtime.py" "${_ADMIT_ARGS[@]}")" || exit "$?"
  DELEGATE_OWNED_RESERVATION_ID="$(printf '%s' "$_ADMIT_JSON" | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin).get("reservation_id",""))' 2>/dev/null || true)"
  DELEGATE_OWNED_RESERVATION_ID="${DELEGATE_OWNED_RESERVATION_ID%$'\r'}"
  if [[ -n "$DELEGATE_OWNED_RESERVATION_ID" ]]; then
    export AGY_POOL_RESERVATION_ID="$DELEGATE_OWNED_RESERVATION_ID"
  fi
  unset _ADMIT_ARGS _ADMIT_JSON
fi

# Lazily reap expired (>48h inactive, lock-verified) /tmp/agy-* artifacts on startup
if [[ -f "$HYGIENE_PY" ]]; then
  "$PYTHON_BIN" "$HYGIENE_PY" reap 2>/dev/null || true
fi

AGY_SCRATCH_DIR="$(mktemp -d /tmp/agy-scratch-XXXXXX)"
AGY_PRIVATE_DIR="$(mktemp -d /tmp/agy-delegate-priv-XXXXXX)"
export AGY_SCRATCH="$AGY_SCRATCH_DIR"

SESSION_MODE="$([[ $IS_RESUME -eq 1 ]] && echo resume || echo ephemeral)"
BUDGET_DIR="${AGY_BUDGET_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/agent-budget}"
TASK_ID="${AGY_TASK_ID:-}"
TASK_ID_SOURCE="$([[ -n "$TASK_ID" ]] && echo explicit || echo derived)"
PRESET_RUN_ID="${AGY_RUN_ID:-}"
RUN_ID=""; TRACE_REL=""; STREAM_REL=""; SUMMARY_FILE=""; LAST_RECORDED_AGENT=""; LAST_RECORDED_THINKING=""

# Append role/specialty/attribution metadata to the named args array (bash 3.2 safe: no namerefs, so eval on the array name).
# --role itself is passed by the callers; only the optional flags are added here, and only when non-empty.
taxonomy_args() {
  local _tx_arr="$1"
  [[ -n "${ROLE_SOURCE:-}" ]] && eval "$_tx_arr"'+=(--role-source="$ROLE_SOURCE")'
  [[ -n "${SPECIALTY:-}" ]] && eval "$_tx_arr"'+=(--specialty="$SPECIALTY")'
  [[ -n "${SPECIALTY_SOURCE:-}" ]] && eval "$_tx_arr"'+=(--specialty-source="$SPECIALTY_SOURCE")'
  [[ -n "${ORCHESTRATOR_MODEL:-}" ]] && eval "$_tx_arr"'+=(--orchestrator-model="$ORCHESTRATOR_MODEL")'
  [[ -n "${ORCHESTRATOR_THINKING:-}" ]] && eval "$_tx_arr"'+=(--orchestrator-thinking="$ORCHESTRATOR_THINKING")'
  if [[ -n "${WORKFLOW_ID:-}" ]]; then
    eval "$_tx_arr"'+=(--workflow-id="$WORKFLOW_ID")'
  elif [[ ${WORKFLOW_ID_EXPLICIT:-0} -eq 1 ]]; then
    eval "$_tx_arr"'+=(--workflow-id=)'
  fi
  [[ -n "${WORKFLOW_STAGE:-}" ]] && eval "$_tx_arr"'+=(--workflow-stage="$WORKFLOW_STAGE")'
  [[ -n "${WORKFLOW_ROUND:-}" ]] && eval "$_tx_arr"'+=(--workflow-round="$WORKFLOW_ROUND")'
  [[ -n "${RETRY_OF:-}" ]] && eval "$_tx_arr"'+=(--retry-of="$RETRY_OF")'
  [[ -n "${COMPLEXITY_TIER:-}" ]] && eval "$_tx_arr"'+=(--complexity-tier="$COMPLEXITY_TIER")'
  [[ -n "${COMPLEXITY_SCHEME:-}" ]] && eval "$_tx_arr"'+=(--complexity-scheme="$COMPLEXITY_SCHEME")'
  [[ -n "${COMPLEXITY_SOURCE:-}" ]] && eval "$_tx_arr"'+=(--complexity-source="$COMPLEXITY_SOURCE")'
  [[ -n "${OWNS_COUNT:-}" ]] && eval "$_tx_arr"'+=(--owns-count="$OWNS_COUNT")'
  eval "$_tx_arr"'+=(--brief-chars="${BRIEF_CHARS:-0}")'
  [[ -n "${LOOP_KEY:-}" ]] && eval "$_tx_arr"'+=(--loop-key="$LOOP_KEY")'
  [[ -n "${ACK_LOOP:-}" ]] && eval "$_tx_arr"'+=(--ack-loop="$ACK_LOOP")'
  if [[ ${#DEPENDS_ON_IDS[@]} -gt 0 ]]; then
    eval "$_tx_arr"'+=(--depends-on "${DEPENDS_ON_IDS[@]}")'
  fi
  return 0
}
start_budget_run() {
  STARTED_MARKER=""
  RECORDED_END=0
  if [[ -n "$PRESET_RUN_ID" && "$PRESET_RUN_ID" =~ ^r_[0-9]+_[a-f0-9]+$ ]]; then
    RUN_ID="$PRESET_RUN_ID"
    PRESET_RUN_ID=""
  else
    RUN_ID="$("$PYTHON_BIN" -c 'import time,secrets; print("r_%d_%s" % (time.time(), secrets.token_hex(6)))')"
    RUN_ID="${RUN_ID%$'\r'}"
  fi
  if [[ -z "$TASK_ID" ]]; then
    TASK_ID="${STATE_DIR##*/}"
    [[ -n "$TASK_ID" ]] || TASK_ID="$RUN_ID"
  fi
  TRACE_REL="runs/$RUN_ID/trace.jsonl"
  STREAM_REL="runs/$RUN_ID/stream.ndjson.gz"
  SUMMARY_FILE="$AGY_SCRATCH_DIR/$RUN_ID-summary.json"
  STARTED_MARKER="$AGY_PRIVATE_DIR/$RUN_ID.started"
  rm -f "$STARTED_MARKER"

  local NEED_LOOP_CHECK=0
  if [[ ${FAILED_OVER:-0} -eq 0 ]] && { [[ -n "$LOOP_KEY" ]] || { [[ $IS_RESUME -eq 1 ]] && [[ "$ROLE" == "review" || "$ROLE" == "audit" ]]; }; }; then
    NEED_LOOP_CHECK=1
  fi

  # agent-stream creates artifacts only after symlink-safe parent checks.
  if [[ ! -f "$BUDGET_PY" ]]; then
    if [[ $NEED_LOOP_CHECK -eq 1 ]]; then
      echo "agent-delegate: LOOP_BREAKER/ledger unavailable (agent-budget.py missing); refusing unrecorded launch" >&2
      exit 2
    fi
    return 0
  fi

  local bs_args=(record-start --run-id "$RUN_ID" --task-id="$TASK_ID" --task-id-source="$TASK_ID_SOURCE" --pid "$OWNER_PID"
    --agent "$AGENT_ID" --pool "$POOL" --adapter "$ADAPTER" --model="${MODEL:-}" --billing-mode="$BILLING_MODE"
    --thinking="${THINKING:-}" --preset="${PRESET:-}" --mode "$MODE" --role "$ROLE"
    --session-mode "$SESSION_MODE" --session-key="$STATE_DIR"
    --parent-conv-id="$PARENT_CONV_ID" --label="$LABEL"
    --started-marker="$STARTED_MARKER")
  [[ -n "${AGY_SESSION_POLICY:-}" ]] && bs_args+=(--session-policy="$AGY_SESSION_POLICY")
  [[ -n "${AGY_SESSION_ROTATE_REASON:-}" ]] && bs_args+=(--session-rotate-reason="$AGY_SESSION_ROTATE_REASON")
  [[ "${AGY_SYNTHETIC_RUN_KIND:-}" == "micro_bench" ]] && bs_args+=(--run-kind micro_bench)
  [[ $NEED_LOOP_CHECK -eq 1 ]] && bs_args+=(--check-loop --json)
  taxonomy_args bs_args

  local _rs_json="" _rs_rc=0
  _rs_json="$("$PYTHON_BIN" "$BUDGET_PY" "${bs_args[@]}")" || _rs_rc=$?

  if [[ $_rs_rc -ne 0 && $_rs_rc -ne 4 ]]; then
    if [[ $NEED_LOOP_CHECK -eq 1 ]]; then
      echo "agent-delegate: LOOP_BREAKER/ledger unavailable (rc=$_rs_rc); refusing unrecorded launch" >&2
      exit 2
    fi
    echo "agent-delegate: WARNING failed to record budget start for run '$RUN_ID' (rc=$_rs_rc)" >&2
    return 0
  fi

  if [[ $NEED_LOOP_CHECK -eq 1 || $_rs_rc -eq 4 ]]; then
    local _lb_status="ok" _lb_count=0 _lb_win=60 _lb_parsed=""
    if [[ -n "$_rs_json" ]]; then
      _lb_parsed="$(printf '%s' "$_rs_json" | "$PYTHON_BIN" -c '
import json, shlex, sys
try:
    d = json.load(sys.stdin)
except Exception:
    d = {}
st = str(d.get("status") or "ok")
if st not in ("ok", "warn", "block"):
    st = "ok"
try:
    cnt = int(d.get("count") or 0)
except Exception:
    cnt = 0
try:
    win = int(d.get("window_min") or 60)
except Exception:
    win = 60
print("_lb_status=" + shlex.quote(st))
print("_lb_count=" + str(cnt))
print("_lb_win=" + str(win))
' 2>/dev/null || true)"
      [[ -n "$_lb_parsed" ]] && eval "$_lb_parsed"
    fi
    if [[ $_rs_rc -eq 4 ]]; then
      (( _lb_count < 3 )) && _lb_count=3
      echo "agent-delegate: LOOP_BREAKER BLOCKED: round $((_lb_count + 1)) on same review target in last ${_lb_win}m. Triage findings, freeze threat-model scope, or pass --ack-loop \"<reason>\" to override." >&2
      exit 4
    fi
    if [[ "$_lb_status" == "warn" ]]; then
      echo "agent-delegate: LOOP_BREAKER WARNING: round $((_lb_count + 1)) on same review target in last ${_lb_win}m; triage findings or freeze scope before continuing." >&2
    elif [[ "$_lb_status" == "block" ]]; then
      echo "agent-delegate: LOOP_BREAKER OVERRIDE (--ack-loop): round $((_lb_count + 1)) on same review target in last ${_lb_win}m ($ACK_LOOP)" >&2
    fi
  fi
}

run_streamed() {
  local backend="$1" parser_kind="$2" out_buf="$3" err_buf="$4" sid_out="$5"
  shift 5
  local hb=20
  if [[ -f "$GATE_PY" ]]; then
    local ci
    ci="$("$PYTHON_BIN" "$GATE_PY" --check-interval 2>/dev/null || true)"
    ci="${ci%$'\r'}"
    if [[ -n "$ci" && "$ci" =~ ^[0-9]+$ && "$ci" -gt 0 ]]; then
      hb="$ci"
      (( hb > 30 )) && hb=30
      (( hb < 15 )) && hb=15
    fi
  fi
  local mlabel="${MODEL:-$backend}"
  local task_label="$LABEL"
  if [[ -z "$task_label" ]]; then
    task_label="$(printf '%s' "$PROMPT" | tr '\r\n' '  ' | sed 's/  */ /g' | cut -c1-90)"
  fi
  local sargs=(
    --backend "$backend"
    --parser "$parser_kind"
    --out "$out_buf"
    --err "$err_buf"
    --timeout "${TMO_BASE:-$TMO}"
    --max-timeout "${TMO_MAX:-${TMO_BASE:-$TMO}}"
    --extend-step "${TMO_STEP:-0}"
    --active-window "${TMO_ACTIVE_WIN:-0}"
    --silent-tool-window "${TMO_SILENT_TOOL_WIN:-180}"
    --timeout-mode "${TMO_MODE:-}"
    --observability "${TMO_OBS:-}"
    --heartbeat "$hb"
    --status-dir "${AGENT_DELEGATE_STATUS_DIR:-$HOME/.cache/agy-workers}"
    --live-log "${AGENT_DELEGATE_LIVE_LOG:-/tmp/agy-live-workers.log}"
    --model-label "$mlabel"
    --workspace-label "$CANON_DIR"
    --mode-label "$MODE"
    --task-label "$task_label"
    --run-id "$RUN_ID"
    --trace-out "$BUDGET_DIR/$TRACE_REL"
    --stream-gz "$BUDGET_DIR/$STREAM_REL"
    --summary-out "$SUMMARY_FILE"
  )
  [[ -n "$sid_out" ]] && sargs+=(--sid-out "$sid_out")
  [[ "${ACTIVE_AGY_RESUME:-0}" -eq 1 ]] && sargs+=(--agy-resume)
  [[ -n "${ACTIVE_EXPECTED_SID:-}" ]] && sargs+=(--expected-sid "$ACTIVE_EXPECTED_SID")
  [[ -n "${ACTIVE_TRANSCRIPT_CURSOR:-}" ]] && sargs+=(--transcript-cursor "$ACTIVE_TRANSCRIPT_CURSOR")
  STREAM_PID=""
  AGENT_DELEGATE_DEPTH="$CHILD_DELEGATE_DEPTH" \
  AGY_WORKFLOW_ID="${WORKFLOW_ID:-}" \
  AGY_PARENT_CONV_ID="${PARENT_CONV_ID:-${AGY_PARENT_CONV_ID:-${ANTIGRAVITY_CONVERSATION_ID:-}}}" \
  AGY_RUN_ID="${RUN_ID:-}" \
  "$PYTHON_BIN" "$STREAM_PY" "${sargs[@]}" -- "$@" &
  STREAM_PID=$!
  local _stream_rc=0
  wait "$STREAM_PID" || _stream_rc=$?
  STREAM_PID=""
  return "$_stream_rc"
}

is_quota_stderr() {
  local err_file="$1" rc="$2"
  [[ $rc -eq 0 || $rc -eq 142 || $rc -eq 127 || $rc -eq 2 || $rc -eq 124 || $rc -eq 130 || $rc -eq 137 || $rc -eq 143 ]] && return 1
  [[ -s "$err_file" ]] || return 1
  "$PYTHON_BIN" - "$err_file" <<'PY'
import re, sys
text = open(sys.argv[1], "r", encoding="utf-8", errors="replace").read()
pat = re.compile(
    r"(?:status(?:\s*code)?\s*[:=]?\s*429|\bhttp\s*429\b|\b429\b[^\n]{0,80}(?:too many|rate|limit|quota)|rate[_ -]?limit[_ -]?error|rate[_ -]?limit(?:ed|\s*(?:exceeded|reached|error|hit))|usage[_ -]?limit(?:\s*(?:exceeded|reached))?|hit\s+your\s+5[- ]?hour\s+limit|5[- ]?hour\s+limit|5h\s*(?:limit|quota|cap)\s*(?:exceeded|reached|hit)|quota\s*(?:exceeded|exhausted|limit|reached)|too many requests|insufficient_quota|usage cap\s*(?:exceeded|reached|hit)?|limit reached[^\n]{0,80}(?:try again|reset|hour))",
    re.IGNORECASE,
)
sys.exit(0 if pat.search(text) else 1)
PY
}

classify_infra_stderr() {
  local err_file="$1" rc="$2"
  [[ $rc -eq 0 || $rc -eq 142 || $rc -eq 127 || $rc -eq 2 || $rc -eq 124 || $rc -eq 130 || $rc -eq 137 || $rc -eq 143 ]] && return 0
  [[ -s "$err_file" ]] || return 0
  "$PYTHON_BIN" - "$err_file" <<'PY' 2>/dev/null || true
import re, sys
text = open(sys.argv[1], "r", encoding="utf-8", errors="replace").read()
auth_re = re.compile(
    r"(?:status(?:\s*code)?\s*[:=]?\s*401|\bhttp\s*401\b|\bunauthorized\b|invalid[ _-]?api[ _-]?key|authentication\s+failed|not\s+logged\s+in|login\s+required|invalid\s+credentials|expired\s+token)",
    re.IGNORECASE,
)
net_re = re.compile(
    r"(?:\beconnrefused\b|\beconnreset\b|\betimedout\b|\benotfound\b|\beai_again\b|connection\s+refused|connection\s+reset|dns\s+lookup|network\s+error|socket\s+hang\s+up|tls\s+handshake|fetch\s+failed)",
    re.IGNORECASE,
)
if auth_re.search(text):
    print("auth_error")
elif net_re.search(text):
    print("network")
PY
}

# Resolve binaries (env overrides allow deterministic stub testing)
resolve_bin() {
  local env_val="$1" cmd_name="$2" fallback="$3"
  if [[ -n "$env_val" ]]; then
    echo "$env_val"
    return 0
  fi
  command -v "$cmd_name" || echo "$fallback"
}

cd "$CANON_DIR" || exit 2

LAST_SID=""
LAST_SFILE=""
ACTIVE_SID_TMP=""
ACTIVE_SESS_SUB=""
ACTIVE_BEFORE_SFILES=""

# Refresh global session pointers after a streamed run (or a SIGTERM that caught it).
# - Reads ACTIVE_SID_TMP for claude/agy session ids.
# - Discovers newly created/updated .jsonl in STATE_DIR/ACTIVE_SESS_SUB for pi/omp,
#   using ACTIVE_BEFORE_SFILES snapshot (if any) to ignore pre-existing orphans.
# Prefer a new/modified .jsonl whose first "session"."id" matches LAST_SID.
snapshot_before_sfiles() {
  local sess_dir="$1" out_file="$2"
  [[ -d "$sess_dir" && -n "$out_file" ]] || return 1
  "$PYTHON_BIN" - "$sess_dir" "$out_file" <<'PY'
import json, os, sys
sess_dir, out = sys.argv[1], sys.argv[2]
recs = []
for fn in sorted(os.listdir(sess_dir)):
    if not fn.endswith(".jsonl"):
        continue
    p = os.path.join(sess_dir, fn)
    if not os.path.isfile(p):
        continue
    st = os.stat(p)
    recs.append({"name": p, "inode": st.st_ino, "mtime_ns": st.st_mtime_ns, "size": st.st_size})
with open(out, "w", encoding="utf-8") as f:
    json.dump(recs, f)
PY
}

refresh_last_session_pointers() {
  if [[ -n "${ACTIVE_SID_TMP:-}" && -f "$ACTIVE_SID_TMP" ]]; then
    local _sid=""
    _sid="$(cat "$ACTIVE_SID_TMP")"
    if [[ -n "$_sid" && "$_sid" != "null" ]]; then
      LAST_SID="$_sid"
    fi
  fi
  if [[ -z "${LAST_SFILE:-}" && $IS_RESUME -eq 0 && -n "${ACTIVE_SESS_SUB:-}" && -n "${STATE_DIR:-}" ]]; then
    local sess_dir="$STATE_DIR/$ACTIVE_SESS_SUB"
    if [[ -d "$sess_dir" ]]; then
      local chosen=""
      chosen="$("$PYTHON_BIN" - "$sess_dir" "${ACTIVE_BEFORE_SFILES:-}" "${LAST_SID:-}" <<'PY'
import json, os, sys
sess_dir = sys.argv[1]
before_file = sys.argv[2] or None
last_sid = sys.argv[3] or None

if not before_file or not os.path.isfile(before_file):
    sys.exit(0)
try:
    with open(before_file, "r", encoding="utf-8") as f:
        before_list = json.load(f)
    if not isinstance(before_list, list):
        sys.exit(0)
    before = {item["name"]: item for item in before_list}
except Exception:
    sys.exit(0)

def file_key(p):
    st = os.stat(p)
    return (st.st_ino, st.st_mtime_ns, st.st_size)

def read_first_session_id(p):
    try:
        with open(p, "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except Exception:
                    continue
                sess = obj.get("session") if isinstance(obj, dict) else None
                if isinstance(sess, dict):
                    sid = sess.get("id")
                    if sid:
                        return str(sid)
    except Exception:
        pass
    return None

candidates = []
for fn in sorted(os.listdir(sess_dir)):
    if not fn.endswith(".jsonl"):
        continue
    p = os.path.join(sess_dir, fn)
    if not os.path.isfile(p):
        continue
    rec = before.get(p)
    cur_ino, cur_mtime, cur_size = file_key(p)
    if rec is None:
        candidates.append(p)
    elif rec["inode"] != cur_ino or rec["mtime_ns"] != cur_mtime or rec["size"] != cur_size:
        candidates.append(p)

if last_sid and candidates:
    for p in candidates:
        if read_first_session_id(p) == last_sid:
            print(p)
            sys.exit(0)
if candidates:
    # Most recently touched file wins.
    candidates.sort(key=lambda p: (-os.stat(p).st_mtime_ns, p))
    print(candidates[0])
PY
)"
      if [[ -n "$chosen" && -f "$chosen" ]]; then
        LAST_SFILE="$chosen"
      fi
    fi
  fi
}

run_adapter_once() {
  local adapter="$1" display_be="$2" parser_kind="$3" out_buf="$4" err_buf="$5"
  LAST_SID="$SAVED_SID"
  LAST_SFILE="$SAVED_SFILE"
  local rc=0

  case "$adapter" in
    claude)
      local bin
      bin="$(resolve_bin "${AGENT_DELEGATE_CLAUDE_BIN:-}" "${CMD_BIN:-claude}" claude)"
      command -v "$bin" >/dev/null 2>&1 || [[ -x "$bin" ]] || { echo "agent-delegate: claude binary not found" >&2; return 127; }
      local claude_perm_mode="plan"
      if [[ $WRITE -eq 1 ]]; then
        claude_perm_mode="${AGENT_DELEGATE_CLAUDE_WRITE_PERM_MODE:-auto}"
        case "$claude_perm_mode" in
          auto|acceptEdits|dontAsk|manual) ;;
          *)
            echo "agent-delegate: invalid AGENT_DELEGATE_CLAUDE_WRITE_PERM_MODE '$claude_perm_mode' (allowed: auto, acceptEdits, dontAsk, manual)" >&2
            return 2
            ;;
        esac
      fi
      local args=(-p --output-format stream-json --verbose --include-partial-messages --strict-mcp-config --disable-slash-commands --setting-sources "" --permission-mode "$claude_perm_mode")
      [[ $WRITE -eq 1 && -n "$AGY_SCRATCH_DIR" ]] && args+=(--add-dir "$AGY_SCRATCH_DIR")
      [[ -n "$MODEL" ]] && args+=(--model "$MODEL")
      [[ -n "$THINKING" ]] && args+=(--effort "$THINKING")
      [[ -n "$PROMPT_CLAUSE" ]] && args+=(--append-system-prompt "$PROMPT_CLAUSE")
      local sid_tmp=""
      if [[ -n "$STATE_DIR" ]]; then
        if [[ $IS_RESUME -eq 1 ]]; then
          [[ -n "$SAVED_SID" ]] || { echo "agent-delegate: missing claude session_id in $META_FILE" >&2; return 2; }
          args+=(--resume "$SAVED_SID")
        fi
        sid_tmp="$(mktemp "${TMPDIR:-/tmp}/agent-delegate-claude-sid.XXXXXX")"
        CLEANUP_FILES+=("$sid_tmp")
      else
        args+=(--no-session-persistence)
      fi
      ACTIVE_SID_TMP="$sid_tmp"
      ACTIVE_SESS_SUB=""
      ACTIVE_BEFORE_SFILES=""
      run_streamed "$display_be" "$parser_kind" "$out_buf" "$err_buf" "$sid_tmp" "$bin" "${args[@]}" "$PROMPT" || rc=$?
      refresh_last_session_pointers
      ACTIVE_SID_TMP=""; ACTIVE_SESS_SUB=""; ACTIVE_BEFORE_SFILES=""
      return "$rc"
      ;;

    pi)
      local bin
      bin="$(resolve_bin "${AGENT_DELEGATE_PI_BIN:-}" "${CMD_BIN:-pi}" "$HOME/.local/bin/pi")"
      [[ -x "$bin" ]] || command -v "$bin" >/dev/null 2>&1 || { echo "agent-delegate: pi binary not found" >&2; return 127; }
      local args=(--mode json --no-extensions --no-mcp --no-skills --no-prompt-templates --no-context-files --no-themes --model "$MODEL")
      [[ -n "$THINKING" ]] && args+=(--thinking "$THINKING")
      if [[ $WRITE -eq 0 ]]; then
        args+=(--tools read,grep,find,ls)
      fi
      local sess_sub="pi-sessions"
      [[ "$display_be" == "kimi" ]] && sess_sub="kimi-pi-sessions"
      if [[ -n "$STATE_DIR" ]]; then
        local sess_dir="$STATE_DIR/$sess_sub"
        mkdir -p "$sess_dir"
        args+=(--session-dir "$sess_dir")
        if [[ $IS_RESUME -eq 1 ]]; then
          [[ -n "$SAVED_SFILE" && -f "$SAVED_SFILE" ]] || { echo "agent-delegate: missing $display_be session file '$SAVED_SFILE'" >&2; return 2; }
          args+=(--session "$SAVED_SFILE")
        fi
      else
        args+=(--no-session)
      fi
      [[ -n "$PROMPT_CLAUSE" ]] && args+=(--append-system-prompt "$PROMPT_CLAUSE")
      ACTIVE_SID_TMP=""
      ACTIVE_SESS_SUB="$sess_sub"
      ACTIVE_BEFORE_SFILES=""
      if [[ $IS_RESUME -eq 0 && -n "$STATE_DIR" ]]; then
        local before_sfiles_tmp="$AGY_PRIVATE_DIR/${RUN_ID:-pre}-pi-before-sfiles.json"
        if snapshot_before_sfiles "$sess_dir" "$before_sfiles_tmp"; then
          ACTIVE_BEFORE_SFILES="$before_sfiles_tmp"
        fi
      fi
      run_streamed "$display_be" "$parser_kind" "$out_buf" "$err_buf" "" "$bin" "${args[@]}" -p "$PROMPT" || rc=$?
      refresh_last_session_pointers
      ACTIVE_SID_TMP=""; ACTIVE_SESS_SUB=""; ACTIVE_BEFORE_SFILES=""
      return "$rc"
      ;;

    omp)
      local bin
      bin="$(resolve_bin "${AGENT_DELEGATE_OMP_BIN:-}" "${CMD_BIN:-omp}" omp)"
      command -v "$bin" >/dev/null 2>&1 || [[ -x "$bin" ]] || { echo "agent-delegate: omp binary not found" >&2; return 127; }
      local args=(--mode json --allow-home --no-extensions --no-prewalk --no-lsp --no-skills --no-rules --no-context-files --model "$MODEL")
      if [[ $WRITE -eq 0 ]]; then
        args+=(--no-tools --tools=read,grep,glob)
      fi
      [[ -n "$THINKING" ]] && args+=(--thinking "$THINKING")
      [[ -n "$PROMPT_CLAUSE" ]] && args+=(--append-system-prompt "$PROMPT_CLAUSE")
      if [[ -n "$STATE_DIR" ]]; then
        local sess_dir="$STATE_DIR/omp-sessions"
        mkdir -p "$sess_dir"
        args+=(--session-dir "$sess_dir")
        if [[ $IS_RESUME -eq 1 ]]; then
          [[ -n "$SAVED_SFILE" && -f "$SAVED_SFILE" ]] || { echo "agent-delegate: missing omp session file '$SAVED_SFILE'" >&2; return 2; }
          args+=(--resume "$SAVED_SFILE")
        fi
      else
        args+=(--no-session)
      fi
      ACTIVE_SID_TMP=""
      ACTIVE_SESS_SUB="omp-sessions"
      ACTIVE_BEFORE_SFILES=""
      if [[ $IS_RESUME -eq 0 && -n "$STATE_DIR" ]]; then
        local before_sfiles_tmp="$AGY_PRIVATE_DIR/${RUN_ID:-pre}-omp-before-sfiles.json"
        if snapshot_before_sfiles "$sess_dir" "$before_sfiles_tmp"; then
          ACTIVE_BEFORE_SFILES="$before_sfiles_tmp"
        fi
      fi
      run_streamed "$display_be" "$parser_kind" "$out_buf" "$err_buf" "" "$bin" "${args[@]}" -p "$PROMPT" || rc=$?
      refresh_last_session_pointers
      ACTIVE_SID_TMP=""; ACTIVE_SESS_SUB=""; ACTIVE_BEFORE_SFILES=""
      return "$rc"
      ;;

    muse)
      local bin
      bin="$(resolve_bin "${AGENT_DELEGATE_MUSE_BIN:-}" "${CMD_BIN:-muse}" "$HOME/.local/bin/muse")"
      [[ -x "$bin" ]] || command -v "$bin" >/dev/null 2>&1 || { echo "agent-delegate: muse binary not found" >&2; return 127; }
      local args=(exec --json --workspace "$CANON_DIR" --disable-request-user-input --no-foreign-personal-context --disable-reminders)
      if [[ -n "$STATE_DIR" ]]; then
        if [[ $IS_RESUME -eq 1 ]]; then
          [[ -n "$SAVED_SID" ]] || { echo "agent-delegate: missing muse session_id in $META_FILE" >&2; return 2; }
          LAST_SID="$SAVED_SID"
        else
          LAST_SID="$("$PYTHON_BIN" -c 'import uuid; print(uuid.uuid4())')"
          LAST_SID="${LAST_SID%$'\r'}"
        fi
        args+=(--session-id "$LAST_SID")
      else
        args+=(--no-session-log)
      fi
      if [[ $WRITE -eq 1 ]]; then
        args+=(--disable-approval)
      else
        args+=(--disable-write --disable-shell --approval-mode never)
      fi
      if [[ $DISABLE_SANDBOX -eq 1 ]]; then
        echo "agent-delegate: WARNING Muse shell sandbox explicitly disabled for this run; host-level filesystem/network access is allowed" >&2
        args+=(--disable-sandbox)
      fi
      args+=(--model "$MODEL")
      local effort="${THINKING:-max}"
      [[ "$effort" == "off" ]] && effort="none"
      args+=(--reasoning-effort "$effort")
      [[ -n "$CONTRIBUTOR" ]] && args+=(--contributor-mode "$CONTRIBUTOR")
      [[ -n "${META_API_KEY:-}" ]] && echo "agent-delegate: NOTE META_API_KEY is set; muse exec will bill pay-as-you-go API instead of subscription" >&2
      local prompt="$PROMPT"
      if [[ -n "$PROMPT_CLAUSE" ]]; then
        prompt="$PROMPT_CLAUSE"$'\n\n'"$prompt"
      fi
      if [[ $WRITE -eq 1 && $DISABLE_SANDBOX -eq 0 && "$OSTYPE" == darwin* ]]; then
        prompt+=$'\n\nmacOS execution boundary: your shell is OS-sandboxed. Do not launch Chrome, Chromium, Playwright, Puppeteer, or other GUI apps, even in headless mode: Launch Services and WindowServer access is blocked and they may crash. Write any browser automation script, then return its exact command for the orchestrating host to execute outside this sandbox. Do not retry browser launches, reinstall browsers, alter real browser profiles, or disable sandbox protections.'
      fi
      run_streamed "$display_be" "$parser_kind" "$out_buf" "$err_buf" "" "$bin" "${args[@]}" "$prompt" || rc=$?
      return "$rc"
      ;;

    agy)
      local bin
      bin="$(resolve_bin "${AGENT_DELEGATE_AGY_BIN:-}" "${CMD_BIN:-agy}" "$HOME/.local/bin/agy")"
      [[ -x "$bin" ]] || command -v "$bin" >/dev/null 2>&1 || { echo "agent-delegate: agy binary not found" >&2; return 127; }
      local agy_model="$MODEL"
      if [[ -n "$agy_model" && -n "$THINKING" ]]; then
        case "$agy_model" in
          *-low|*-medium|*-high|*-xhigh|*-minimal|*-max) ;;
          *) agy_model="${agy_model}-${THINKING}" ;;
        esac
      fi
      local args=(--mode "$([[ $WRITE -eq 1 ]] && echo accept-edits || echo plan)"
                  --disable-slash-commands --output-format stream-json --print-timeout "${TMO_CHILD:-$TMO}s")
      [[ -n "$agy_model" ]] && args+=(--model "$agy_model")
      local sid_tmp="" cursor_json=""
      ACTIVE_AGY_RESUME=0
      ACTIVE_EXPECTED_SID=""
      ACTIVE_TRANSCRIPT_CURSOR=""
      if [[ -n "$STATE_DIR" ]]; then
        if [[ $IS_RESUME -eq 1 ]]; then
          [[ -n "$SAVED_SID" ]] || { echo "agent-delegate: missing agy conversation_id in $META_FILE" >&2; return 2; }
          args+=(--resume "$SAVED_SID")
          ACTIVE_AGY_RESUME=1
          ACTIVE_EXPECTED_SID="$SAVED_SID"
          if cursor_json="$("$PYTHON_BIN" - "$SAVED_SID" "${AGY_BRAIN_DIR:-$HOME/.gemini/antigravity-cli/brain}" <<'PY' 2>/dev/null
import hashlib, json, os, re, stat, sys
sid, brain_dir = sys.argv[1], os.path.abspath(os.path.expanduser(sys.argv[2]))
if not re.fullmatch(r'[A-Za-z0-9_-]+', sid):
    sys.exit(1)
tpath = os.path.join(brain_dir, sid, '.system_generated', 'logs', 'transcript.jsonl')
flags = os.O_RDONLY | os.O_DIRECTORY | getattr(os, 'O_NOFOLLOW', 0)
fd = os.open(os.sep, flags)
try:
    parts = tpath.split(os.sep)
    for name in parts[1:-1]:
        nxt = os.open(name, flags, dir_fd=fd)
        os.close(fd)
        fd = nxt
    leaf = os.open(parts[-1], os.O_RDONLY | os.O_NONBLOCK | getattr(os, 'O_NOFOLLOW', 0), dir_fd=fd)
finally:
    os.close(fd)
with os.fdopen(leaf, 'rb') as f:
    st = os.fstat(f.fileno())
    if not stat.S_ISREG(st.st_mode):
        sys.exit(1)
    size = st.st_size
    if size > 0:
        # Refuse cursor capture on an incomplete trailing record instead of rewinding.
        f.seek(size - 1)
        if f.read(1) != b'\n':
            sys.exit(1)
    offset = size
    f.seek(max(0, offset - 256))
    boundary = f.read(min(offset, 256))
    st2 = os.fstat(f.fileno())
    if (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns) != (st2.st_dev, st2.st_ino, st2.st_size, st2.st_mtime_ns):
        sys.exit(1)
    cursor = {
        'version': 1, 'session_id': sid, 'transcript_path': tpath,
        'offset': offset, 'inode': [st.st_dev, st.st_ino],
        'anchor': hashlib.sha256(boundary).hexdigest(),
    }
sys.stdout.write(json.dumps(cursor, separators=(',', ':')))
PY
          )" && [[ -n "$cursor_json" ]]; then
            ACTIVE_TRANSCRIPT_CURSOR="$cursor_json"
          fi
        fi
      fi
      sid_tmp="$(mktemp "${TMPDIR:-/tmp}/agent-delegate-agy-sid.XXXXXX")"
      CLEANUP_FILES+=("$sid_tmp")
      local prompt="$PROMPT"
      [[ -n "$PROMPT_CLAUSE" ]] && prompt="$prompt"$'\n\n'"$PROMPT_CLAUSE"
      args+=(--print="$prompt")
      local unset_args=() _agy_var=""
      while IFS= read -r _agy_var; do
        [[ -n "$_agy_var" ]] && unset_args+=(-u "$_agy_var")
      done < <(compgen -v ANTIGRAVITY_ || true)
      ACTIVE_SID_TMP="$sid_tmp"
      ACTIVE_SESS_SUB=""
      ACTIVE_BEFORE_SFILES=""
      run_streamed "$display_be" "$parser_kind" "$out_buf" "$err_buf" "$sid_tmp" \
        env ${unset_args[@]+"${unset_args[@]}"} "$bin" "${args[@]}" || rc=$?
      refresh_last_session_pointers
      ACTIVE_SID_TMP=""; ACTIVE_SESS_SUB=""; ACTIVE_BEFORE_SFILES=""
      ACTIVE_AGY_RESUME=0; ACTIVE_EXPECTED_SID=""; ACTIVE_TRANSCRIPT_CURSOR=""
      # Auto-archive and label headless agy worker conversations (transcripts stay preserved in Archive).
      if [[ -n "$LAST_SID" && "${AGY_DELEGATE_KEEP_UNARCHIVED:-0}" != "1" \
            && -n "${ANTIGRAVITY_LS_ADDRESS:-}" && -n "${ANTIGRAVITY_CSRF_TOKEN:-}" ]]; then
        "$PYTHON_BIN" - "$LAST_SID" "${AGENT_ID:-agy}" "${LABEL:-}" "$PROMPT" <<'PY' >/dev/null 2>&1 || true
import json, os, re, sys, urllib.request
sid, agent_id, label, prompt = sys.argv[1:5]
addr = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "").strip()
csrf = os.environ.get("ANTIGRAVITY_CSRF_TOKEN", "").strip()
if not (sid and addr and csrf):
    sys.exit(0)
title_src = label.strip() if label.strip() else re.sub(r"\s+", " ", prompt).strip()
title = f"[fleet:{agent_id}] {title_src[:64]}" if title_src else f"[fleet:{agent_id}] delegated worker"
payload = json.dumps({
    "conversationId": sid,
    "annotations": {
        "title": title,
        "archived": True,
        "tags": ["yieldfleet", "delegated"],
    },
}).encode("utf-8")
req = urllib.request.Request(
    f"http://{addr}/product.v1.ConversationService/UpdateConversation",
    data=payload,
    headers={
        "Content-Type": "application/json",
        "Connect-Protocol-Version": "1",
        "x-antigravity-csrf-token": csrf,
    },
    method="POST",
)
urllib.request.urlopen(req, timeout=2.5).read()
PY
      fi
      if [[ $rc -eq 0 && -n "$STATE_DIR" && -z "$LAST_SID" ]]; then
        echo "agent-delegate: agy completed stateful turn without returning a conversation_id" >&2
        return 1
      fi
      return "$rc"
      ;;

    codex)
      local bin
      bin="$(resolve_bin "${AGENT_DELEGATE_CODEX_BIN:-}" "${CMD_BIN:-codex}" codex)"
      command -v "$bin" >/dev/null 2>&1 || [[ -x "$bin" ]] || { echo "agent-delegate: codex binary not found" >&2; return 127; }
      local args=(exec --json -s "$([[ $WRITE -eq 1 ]] && echo workspace-write || echo read-only)"
                  -C "$CANON_DIR" --skip-git-repo-check --ephemeral)
      [[ -n "$MODEL" ]] && args+=(-m "$MODEL")
      [[ -n "$THINKING" ]] && args+=(-c "model_reasoning_effort=$THINKING")
      local prompt="$PROMPT"
      [[ -n "$PROMPT_CLAUSE" ]] && prompt="$PROMPT_CLAUSE"$'\n\n'"$prompt"
      run_streamed "$display_be" "$parser_kind" "$out_buf" "$err_buf" "" "$bin" "${args[@]}" "$prompt" || rc=$?
      return "$rc"
      ;;

    grok)
      local bin
      bin="$(resolve_bin "${AGENT_DELEGATE_GROK_BIN:-}" "${CMD_BIN:-grok}" "$HOME/.grok/bin/grok")"
      [[ -x "$bin" ]] || command -v "$bin" >/dev/null 2>&1 || { echo "agent-delegate: grok binary not found" >&2; return 127; }
      local args=(--cwd "$CANON_DIR" --permission-mode "$([[ $WRITE -eq 1 ]] && echo acceptEdits || echo plan)")
      [[ -n "$MODEL" ]] && args+=(--model "$MODEL")
      local prompt="$PROMPT"
      [[ -n "$PROMPT_CLAUSE" ]] && prompt="$PROMPT_CLAUSE"$'\n\n'"$prompt"
      run_streamed "$display_be" "$parser_kind" "$out_buf" "$err_buf" "" "$bin" "${args[@]}" -p "$prompt" || rc=$?
      return "$rc"
      ;;

    kimi-cli)
      local bin
      bin="$(resolve_bin "${AGENT_DELEGATE_KIMI_BIN:-}" "${CMD_BIN:-kimi}" "$HOME/.kimi-code/bin/kimi")"
      [[ -x "$bin" ]] || command -v "$bin" >/dev/null 2>&1 || { echo "agent-delegate: kimi binary not found" >&2; return 127; }
      [[ $WRITE -eq 0 ]] && echo "agent-delegate: WARNING kimi cli route has no verified read-only sandbox wired yet; it may edit files" >&2
      local args=()
      [[ -n "$MODEL" ]] && args+=(-m "$MODEL")
      local prompt="$PROMPT"
      [[ -n "$PROMPT_CLAUSE" ]] && prompt="$PROMPT_CLAUSE"$'\n\n'"$prompt"
      run_streamed "$display_be" "$parser_kind" "$out_buf" "$err_buf" "" "$bin" "${args[@]}" -p "$prompt" || rc=$?
      return "$rc"
      ;;

    *)
      echo "agent-delegate: unsupported adapter '$adapter'" >&2
      return 2
      ;;
  esac
}

OUT_BUF="$(mktemp "${TMPDIR:-/tmp}/agent-delegate-out.XXXXXX")"
ERR_BUF="$(mktemp "${TMPDIR:-/tmp}/agent-delegate-err.XXXXXX")"
CLEANUP_FILES+=("$OUT_BUF" "$ERR_BUF")

# Strict workspace cleanliness for --write quota failover safety (P0.1):
# verifiable only when git succeeds AND pre-run status is completely empty.
WRITE_CLEAN_VERIFIABLE=0
WRITE_STATUS_BEFORE=""
WRITE_HEAD_BEFORE=""
if [[ $WRITE -eq 1 ]]; then
  _wt_out=""
  _write_git_ok=1
  if _wt_out="$(git -C "$CANON_DIR" rev-parse --is-inside-work-tree 2>/dev/null)" && [[ "$_wt_out" == "true" ]]; then
    if WRITE_HEAD_BEFORE="$(git -C "$CANON_DIR" rev-parse --verify HEAD 2>/dev/null)"; then
      :
    elif git -C "$CANON_DIR" rev-parse --verify HEAD >/dev/null 2>&1; then
      WRITE_HEAD_BEFORE=""
      _write_git_ok=0
    else
      # Use the same sentinel in the preflight and postflight checks.
      WRITE_HEAD_BEFORE="__UNBORN__"
    fi
    if WRITE_STATUS_BEFORE="$(git -C "$CANON_DIR" status --porcelain --untracked-files=all 2>/dev/null)"; then
      if [[ -z "$WRITE_STATUS_BEFORE" && $_write_git_ok -eq 1 ]]; then
        WRITE_CLEAN_VERIFIABLE=1
      else
        WRITE_CLEAN_VERIFIABLE=0
      fi
    else
      WRITE_CLEAN_VERIFIABLE=0
      WRITE_STATUS_BEFORE=""
    fi
  else
    WRITE_CLEAN_VERIFIABLE=0
  fi
fi

# Snapshot pre-run untracked git files for --write runs (universal across all workers)
if [[ $WRITE -eq 1 && -f "$HYGIENE_PY" ]]; then
  RK_LINE="$("$PYTHON_BIN" "$HYGIENE_PY" repo-key --repo "$CANON_DIR" 2>/dev/null || true)"
  RK_LINE="${RK_LINE%$'\r'}"
  if [[ -n "$RK_LINE" ]]; then
    REPO_KEY="${RK_LINE%% *}"
    _marker_dir="${AGY_WRITER_MARKERS_DIR:-/tmp}"
    if [[ $IS_MSYS -eq 1 ]]; then
      _win_mdir="$("$PYTHON_BIN" -c 'import os,tempfile; d=os.environ.get("AGY_WRITER_MARKERS_DIR") or os.path.join(tempfile.gettempdir(),"agy-writer-markers"); os.makedirs(d,exist_ok=True); print(d)' 2>/dev/null || true)"
      _win_mdir="${_win_mdir%$'\r'}"
      if [[ -n "$_win_mdir" ]]; then
        export AGY_WRITER_MARKERS_DIR="$_win_mdir"
        if command -v cygpath >/dev/null 2>&1; then
          _marker_dir="$(cygpath -u "$_win_mdir")"
        else
          _marker_dir="$_win_mdir"
        fi
      fi
      unset _win_mdir
    elif [[ -n "${AGY_WRITER_MARKERS_DIR:-}" ]]; then
      mkdir -p "$_marker_dir" 2>/dev/null || true
    fi
    WRITER_MARKER="${_marker_dir}/agy-writer-${REPO_KEY}-${OWNER_PID}"
    : >"$WRITER_MARKER" 2>/dev/null || WRITER_MARKER=""
    unset _marker_dir
    GIT_SNAP_FILE="$(mktemp "${TMPDIR:-/tmp}/agent-delegate-snap.XXXXXX")"
    CLEANUP_FILES+=("$GIT_SNAP_FILE")
    "$PYTHON_BIN" "$HYGIENE_PY" snapshot --repo "$CANON_DIR" --out "$GIT_SNAP_FILE" 2>/dev/null || true
  fi
fi

RUN_START_S="$SECONDS"
FAILED_OVER=0
write_delegate_result() {
  local ec="${1:-0}" fo="${2:-$FAILED_OVER}"
  [[ -n "${AGY_DELEGATE_RESULT_FILE:-}" ]] || return 0
  local fo_json="false"; [[ "$fo" == "1" || "$fo" == "true" ]] && fo_json="true"
  "$PYTHON_BIN" - "$AGY_DELEGATE_RESULT_FILE" "${RUN_ID:-}" "${AGENT_ID:-}" "${POOL:-}" "${THINKING:-}" "${MODEL:-}" "$fo_json" "$ec" <<'PY' || true
import json, os, sys, tempfile
path, run_id, agent_id, pool, thinking, model, fo, ec = sys.argv[1:9]
data = {"run_id": run_id, "agent_id": agent_id, "pool": pool, "thinking": thinking, "model": model, "failed_over": fo == "true", "exit_code": int(ec)}
parent = os.path.dirname(os.path.realpath(path)) or "."
os.makedirs(parent, exist_ok=True)
fd, tmp = tempfile.mkstemp(prefix=".delegate-result.", suffix=".tmp", dir=parent)
with os.fdopen(fd, "w", encoding="utf-8") as f:
    json.dump(data, f, ensure_ascii=False, allow_nan=False)
    f.write("\n")
os.replace(tmp, path)
PY
}
record_budget_ledger() {
  local rec_rc="$1" rec_quota="${2:-0}" rec_exit_class="${3:-}"
  [[ -n "${STARTED_MARKER:-}" && -f "$STARTED_MARKER" ]] && [[ ${RECORDED_END:-0} -eq 0 ]] || return 0
  RECORDED_END=1
  LAST_RECORDED_AGENT="${AGENT_ID:-$DISPLAY_BACKEND}"
  LAST_RECORDED_THINKING="${THINKING:-default}"
  [[ -f "$BUDGET_PY" ]] || return 0
  local dur=$((SECONDS - RUN_START_S))
  local bargs=(record --agent "$LAST_RECORDED_AGENT" --pool "${POOL:-$DISPLAY_BACKEND}" --adapter "$ADAPTER" --model="${MODEL:-}" --thinking="${THINKING:-}" --preset="${PRESET:-}" --mode "$MODE" --duration "$dur" --exit-code "$rec_rc")
  bargs+=(--run-id "$RUN_ID" --task-id="$TASK_ID" --task-id-source="$TASK_ID_SOURCE" --role "$ROLE" --session-mode "$SESSION_MODE" --session-id="${LAST_SID:-$SAVED_SID}" --label="$LABEL"
    --summary-file="$SUMMARY_FILE" --trace-rel "$TRACE_REL" --stream-rel "$STREAM_REL" --billing-mode="$BILLING_MODE")
  [[ -n "${PARENT_CONV_ID:-}" ]] && bargs+=(--parent-conv-id="$PARENT_CONV_ID")
  [[ -n "$rec_exit_class" ]] && bargs+=(--exit-class "$rec_exit_class")
  [[ "${AGY_SYNTHETIC_RUN_KIND:-}" == "micro_bench" ]] && bargs+=(--run-kind micro_bench)
  taxonomy_args bargs
  [[ "$rec_quota" -eq 1 ]] && bargs+=(--quota-hit)
  if ! "$PYTHON_BIN" "$BUDGET_PY" "${bargs[@]}" >/dev/null 2>&1; then
    echo "agent-delegate: WARNING failed to record budget ledger/cooldown for pool '${POOL:-}' (exit $rec_rc); cooldown may not be persisted" >&2
    return 1
  fi
  return 0
}
emit_run_id_banner() {
  local rc="$1" quota="${2:-0}"
  [[ -n "${RUN_ID:-}" && ${RECORDED_END:-0} -eq 1 ]] || return 0
  local aid="${LAST_RECORDED_AGENT:-${AGENT_ID:-$DISPLAY_BACKEND}}"
  local th="${LAST_RECORDED_THINKING:-${THINKING:-default}}"
  local hint="" wf_tag=""
  local cli_bin="${AGY_FLEET_CLI_NAME:-aw}"
  [[ "$cli_bin" =~ ^[A-Za-z0-9._-]+$ ]] || cli_bin="aw"
  [[ -n "${WORKFLOW_ID:-}" ]] && wf_tag=" · wf=${WORKFLOW_ID}(${WORKFLOW_STAGE:-?}:r${WORKFLOW_ROUND:-1})"
  if [[ ${DEPTH:-0} -eq 0 && ( "${ROLE:-}" == "review" || "${WORKFLOW_STAGE:-}" == "review" ) ]]; then
    [[ $rc -ne 0 || $quota -ne 0 ]] && hint=" · review incomplete (no verdict expected; re-run review)"
    [[ -z "${WORKFLOW_ID:-}" ]] && hint+=" · untracked review"
    echo "RUN_ID: $RUN_ID ($aid:$th · role=${ROLE:-} · rc=$rc)$wf_tag$hint" >&2
    if [[ $rc -eq 0 && $quota -eq 0 && -n "${WORKFLOW_ID:-}" ]]; then
      local wf_rev_args="--workflow $WORKFLOW_ID --review-run $RUN_ID"
      [[ "${WORKFLOW_ROUND:-}" =~ ^[1-9][0-9]*$ ]] && wf_rev_args+=" --round $WORKFLOW_ROUND"
      echo "  -> changes needed: $cli_bin workflow done changes_required $wf_rev_args" >&2
      echo "  -> task complete:  $cli_bin workflow done accepted $wf_rev_args" >&2
    fi
  else
    [[ ${DEPTH:-0} -eq 0 && $quota -eq 0 ]] && hint=" · $cli_bin rate $RUN_ID clean|rework|takeover"
    echo "RUN_ID: $RUN_ID ($aid:$th · role=${ROLE:-} · rc=$rc)$wf_tag$hint" >&2
  fi
}
on_signal() {
  local sig="$1"
  trap - INT TERM
  local SIGNAL_RC=143
  [[ "$sig" == "INT" ]] && SIGNAL_RC=130
  if [[ -n "${STREAM_PID:-}" ]]; then
    kill -TERM "$STREAM_PID" 2>/dev/null || true
    wait "$STREAM_PID" 2>/dev/null || true
    STREAM_PID=""
  fi
  refresh_last_session_pointers
  if [[ -n "$STATE_DIR" && ${META_IN_FLIGHT:-0} -eq 1 ]]; then
    meta_write "$META_FILE" "$DISPLAY_BACKEND" "$CANON_DIR" "$MODE" "${LAST_SID:-$SAVED_SID}" "${LAST_SFILE:-$SAVED_SFILE}" "$PRIOR_TURNS" "interrupted" "$AGENT_ID" "$MODEL" "$THINKING"
  fi
  if [[ -n "${STARTED_MARKER:-}" && -f "$STARTED_MARKER" ]] && [[ ${RECORDED_END:-0} -eq 0 ]]; then
    record_budget_ledger "$SIGNAL_RC" 0 "cancelled" || true
  fi
  emit_run_id_banner "$SIGNAL_RC" 0
  write_delegate_result "$SIGNAL_RC" "$FAILED_OVER"
  exit "$SIGNAL_RC"
}
trap 'on_signal INT' INT
trap 'on_signal TERM' TERM

resolve_auto_workflow_env() {
  [[ ${NO_WORKFLOW_FLAG:-0} -eq 0 ]] || return 0
  local wf_required=0
  [[ ${WORKFLOW_ID_EXPLICIT:-0} -eq 1 && -n "${WORKFLOW_ID:-}" ]] && wf_required=1
  if [[ ! -f "$BUDGET_PY" ]]; then
    [[ $wf_required -eq 0 ]] && return 0
    echo "agent-delegate: cannot validate explicit workflow: agent-budget.py unavailable" >&2
    return 2
  fi
  [[ -n "${PARENT_CONV_ID:-}" || $wf_required -eq 1 || -n "${RETRY_OF:-}" ]] || return 0
  # Explicit empty --workflow="" opts out of auto-assignment.
  if [[ ${WORKFLOW_ID_EXPLICIT:-0} -eq 1 && -z "${WORKFLOW_ID:-}" ]]; then
    return 0
  fi
  local wf_args=(resolve-auto-workflow --tsv-v2 --parent-conv-id="$PARENT_CONV_ID" --workspace="${CANON_DIR:-$DIR}")
  [[ -n "${ROLE:-}" ]] && wf_args+=(--role="$ROLE")
  [[ -n "${SPECIALTY:-}" ]] && wf_args+=(--specialty="$SPECIALTY")
  [[ -n "${OWNS_COUNT:-}" ]] && wf_args+=(--owns-count="$OWNS_COUNT")
  [[ -n "${RETRY_OF:-}" ]] && wf_args+=(--retry-of="$RETRY_OF")
  [[ -n "${WORKFLOW_ID:-}" ]] && wf_args+=(--workflow-id="$WORKFLOW_ID")
  [[ -n "${WORKFLOW_STAGE:-}" ]] && wf_args+=(--workflow-stage="$WORKFLOW_STAGE")
  [[ -n "${WORKFLOW_ROUND:-}" ]] && wf_args+=(--workflow-round="$WORKFLOW_ROUND")
  [[ -n "${USER_COMPLEXITY_TIER:-}" ]] && wf_args+=(--complexity-tier="$USER_COMPLEXITY_TIER")
  [[ -n "${ORCHESTRATOR_MODEL:-}" ]] && wf_args+=(--orchestrator-model="$ORCHESTRATOR_MODEL")
  [[ -n "${ORCHESTRATOR_THINKING:-}" ]] && wf_args+=(--orchestrator-thinking="$ORCHESTRATOR_THINKING")
  local wf_out="" wf_rc=0
  if [[ $wf_required -eq 1 ]]; then
    wf_out="$("$PYTHON_BIN" "$BUDGET_PY" "${wf_args[@]}")" || wf_rc=$?
    [[ $wf_rc -eq 0 ]] || return "$wf_rc"
  else
    wf_out="$("$PYTHON_BIN" "$BUDGET_PY" "${wf_args[@]}" 2>/dev/null)" || return 0
  fi
  # Parse strictly single-line 8-field TSV-v2 with zero eval and no empty-field collapse.
  # On MSYS/Windows Python emits CRLF; strip only one trailing CR while still rejecting embedded CRs.
  [[ ${IS_MSYS:-0} -eq 1 ]] && wf_out="${wf_out%$'\r'}"
  local wf_invalid_rc=0
  [[ $wf_required -eq 1 ]] && wf_invalid_rc=2
  [[ -n "$wf_out" && "$wf_out" != *$'\n'* && "$wf_out" != *$'\r'* ]] || return "$wf_invalid_rc"
  local _wf_rest="$wf_out" _tab=$'\t'
  local AUTO_WORKFLOW_ID="" AUTO_WORKFLOW_STAGE="" AUTO_WORKFLOW_ROUND="" AUTO_COMPLEXITY_TIER="" AUTO_ORCHESTRATOR_MODEL="" AUTO_ORCHESTRATOR_THINKING="" AUTO_COMPLEXITY_SOURCE="" AUTO_COMPLEXITY_SCHEME=""
  [[ "$_wf_rest" == *"$_tab"* ]] || return "$wf_invalid_rc"; AUTO_WORKFLOW_ID="${_wf_rest%%"$_tab"*}"; _wf_rest="${_wf_rest#*"$_tab"}"
  [[ "$_wf_rest" == *"$_tab"* ]] || return "$wf_invalid_rc"; AUTO_WORKFLOW_STAGE="${_wf_rest%%"$_tab"*}"; _wf_rest="${_wf_rest#*"$_tab"}"
  [[ "$_wf_rest" == *"$_tab"* ]] || return "$wf_invalid_rc"; AUTO_WORKFLOW_ROUND="${_wf_rest%%"$_tab"*}"; _wf_rest="${_wf_rest#*"$_tab"}"
  [[ "$_wf_rest" == *"$_tab"* ]] || return "$wf_invalid_rc"; AUTO_COMPLEXITY_TIER="${_wf_rest%%"$_tab"*}"; _wf_rest="${_wf_rest#*"$_tab"}"
  [[ "$_wf_rest" == *"$_tab"* ]] || return "$wf_invalid_rc"; AUTO_ORCHESTRATOR_MODEL="${_wf_rest%%"$_tab"*}"; _wf_rest="${_wf_rest#*"$_tab"}"
  [[ "$_wf_rest" == *"$_tab"* ]] || return "$wf_invalid_rc"; AUTO_ORCHESTRATOR_THINKING="${_wf_rest%%"$_tab"*}"; _wf_rest="${_wf_rest#*"$_tab"}"
  [[ "$_wf_rest" == *"$_tab"* ]] || return "$wf_invalid_rc"; AUTO_COMPLEXITY_SOURCE="${_wf_rest%%"$_tab"*}"; _wf_rest="${_wf_rest#*"$_tab"}"
  [[ "$_wf_rest" != *"$_tab"* ]] || return "$wf_invalid_rc"
  AUTO_COMPLEXITY_SCHEME="$_wf_rest"
  if [[ $wf_required -eq 1 && "$AUTO_WORKFLOW_ID" != "$WORKFLOW_ID" ]]; then
    echo "agent-delegate: explicit workflow validation returned a different workflow id" >&2
    return 2
  fi
  [[ -z "${WORKFLOW_ID:-}" && -n "$AUTO_WORKFLOW_ID" ]] && WORKFLOW_ID="$AUTO_WORKFLOW_ID"
  [[ -z "${WORKFLOW_STAGE:-}" && -n "$AUTO_WORKFLOW_STAGE" ]] && WORKFLOW_STAGE="$AUTO_WORKFLOW_STAGE"
  [[ -z "${WORKFLOW_ROUND:-}" && -n "$AUTO_WORKFLOW_ROUND" ]] && WORKFLOW_ROUND="$AUTO_WORKFLOW_ROUND"
  if [[ -n "$AUTO_COMPLEXITY_TIER" ]]; then
    COMPLEXITY_TIER="$AUTO_COMPLEXITY_TIER"
  fi
  if [[ -n "$AUTO_COMPLEXITY_SOURCE" ]]; then
    COMPLEXITY_SOURCE="$AUTO_COMPLEXITY_SOURCE"
  elif [[ -n "${USER_COMPLEXITY_TIER:-}" ]]; then
    COMPLEXITY_SOURCE="explicit"
  fi
  if [[ -n "$AUTO_COMPLEXITY_SCHEME" ]]; then
    COMPLEXITY_SCHEME="$AUTO_COMPLEXITY_SCHEME"
  elif [[ -z "${COMPLEXITY_SCHEME:-}" ]]; then
    COMPLEXITY_SCHEME="v1"
  fi
  [[ -z "${ORCHESTRATOR_MODEL:-}" && -n "$AUTO_ORCHESTRATOR_MODEL" ]] && ORCHESTRATOR_MODEL="$AUTO_ORCHESTRATOR_MODEL"
  [[ -z "${ORCHESTRATOR_THINKING:-}" && -n "$AUTO_ORCHESTRATOR_THINKING" ]] && ORCHESTRATOR_THINKING="$AUTO_ORCHESTRATOR_THINKING"
  return 0
}

RC=0
QUOTA_HIT=0
# Run explicit -s preflight BEFORE resolve_auto_workflow_env so a blocked exit 79 never mutates workflow state.
if [[ $IS_RESUME -eq 1 && -n "$STATE_DIR" && -f "$RUNTIME_PY" && "${AGY_STICKY_MANAGED:-0}" != "1" ]]; then
  _sp_mode="${AGY_EXPLICIT_SESSION_POLICY:-warn}"
  [[ "$_sp_mode" == "enforce" || "$_sp_mode" == "warn" ]] || _sp_mode="warn"
  _sp_args=(session-check --state-dir "$STATE_DIR" --agent "$AGENT_ID" --model "$MODEL" --mode "$MODE" --workspace "$CANON_DIR" --policy-mode "$_sp_mode" --json)
  if [[ ${WORKFLOW_ID_EXPLICIT:-0} -eq 1 ]]; then
    _sp_args+=(--workflow-id="${WORKFLOW_ID:-}")
  fi
  [[ $FORCE_RESUME -eq 1 ]] && _sp_args+=(--force-resume)
  _sp_out=""; _sp_rc=0; _sp_err_file="$AGY_PRIVATE_DIR/session-check.err"
  _sp_out="$("$PYTHON_BIN" "$RUNTIME_PY" "${_sp_args[@]}" 2>"$_sp_err_file")" || _sp_rc=$?
  _sp_err=""; [[ -f "$_sp_err_file" ]] && _sp_err="$(cat "$_sp_err_file" 2>/dev/null || true)"
  if [[ $_sp_rc -eq 79 ]]; then
    echo "agent-delegate: SESSION_RESUME_BLOCKED ${_sp_out:-$_sp_err}" >&2
    exit 79
  elif [[ $_sp_rc -eq 2 ]]; then
    echo "agent-delegate: session preflight failed: ${_sp_err:-$_sp_out}" >&2
    exit 2
  elif [[ $_sp_rc -ne 0 ]]; then
    if [[ "$_sp_mode" == "enforce" ]]; then
      echo "agent-delegate: session preflight unexpected failure (rc=$_sp_rc); failing closed under enforce: ${_sp_err:-$_sp_out}" >&2
      exit 2
    fi
    echo "agent-delegate: WARNING session preflight exited rc=$_sp_rc (continuing under warn): ${_sp_err:-$_sp_out}" >&2
  elif [[ -n "$_sp_out" ]]; then
    _sp_warn="$(printf '%s' "$_sp_out" | "$PYTHON_BIN" -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    sys.exit(0)
if d.get("decision") == "REUSE_WITH_WARNING":
    print("reason={0} last_ctx={1} projected={2} window={3} suggested={4}".format(
        d.get("reason") or "", d.get("last_ctx"), d.get("projected_peak"),
        d.get("window_tokens"), d.get("suggested_action") or ""))
' 2>/dev/null || true)"
    [[ -n "$_sp_warn" ]] && echo "agent-delegate: SESSION_POLICY_WARN $_sp_warn" >&2
  fi
  unset _sp_mode _sp_args _sp_out _sp_rc _sp_err_file _sp_err _sp_warn
fi
resolve_auto_workflow_env || exit $?
start_budget_run
if [[ -n "$STATE_DIR" ]]; then
  meta_write "$META_FILE" "$DISPLAY_BACKEND" "$CANON_DIR" "$MODE" "$SAVED_SID" "$SAVED_SFILE" "$PRIOR_TURNS" "in_flight" "$AGENT_ID" "$MODEL"
  META_IN_FLIGHT=1
fi
run_adapter_once "$ADAPTER" "$DISPLAY_BACKEND" "$STREAM_PARSER" "$OUT_BUF" "$ERR_BUF" || RC=$?

# Handle confirmed quota/5h errors with strict safety invariants (ALL pools)
if [[ $RC -ne 0 ]] && is_quota_stderr "$ERR_BUF" "$RC"; then
  QUOTA_HIT=1
  ORIG_AGENT_ID="$AGENT_ID"; ORIG_POOL="$POOL"; ORIG_DISPLAY="$DISPLAY_BACKEND"; ORIG_MODEL="$MODEL"; ORIG_THINKING="$THINKING"
  if ! record_budget_ledger "$RC" 1; then
    echo "agent-delegate: WARNING first-attempt quota ledger record failed (failover evaluation continues)" >&2
  fi
  # Discover recommended fallback via canonical routing picker
  FB_AGENT=""; FB_POOL=""; FB_THINKING=""; FB_FOCUS_RELAXED="false"; FB_OK=0; FB_REASON=""
  if [[ -f "$ROUTING_PY" ]]; then
    FB_ARGS=(fallback --failed-agent "$AGENT_ID" --failed-pool "$POOL" --mode "$MODE" --role "${ROLE:-}" --conv-id="${ANTIGRAVITY_CONVERSATION_ID:-}" --json)
    # P0.3: automatic failover never inherits --allow-unverified-readonly (read-only
    # fallback is unconditionally verified-only inside agent-routing.py).
    [[ -n "$SPECIALTY" ]] && FB_ARGS+=(--specialty "$SPECIALTY")
    [[ -n "$STATE_DIR" ]] && FB_ARGS+=(--stateful)
    [[ $NO_BURN -eq 1 ]] && FB_ARGS+=(--no-burn)
    if [[ -n "${COMPLEXITY_TIER:-}" && ( -n "${USER_COMPLEXITY_TIER:-}" || "${COMPLEXITY_SOURCE:-}" == "derived_owns" || "${COMPLEXITY_SOURCE:-}" == "derived_damage" || "${COMPLEXITY_SOURCE:-}" == "retry_inherited" || "${COMPLEXITY_SOURCE:-}" == "workflow_inherited" ) ]]; then
      FB_ARGS+=(--complexity-tier "$COMPLEXITY_TIER")
    fi
    FB_JSON="$("$PYTHON_BIN" "$ROUTING_PY" "${FB_ARGS[@]}" 2>/dev/null || true)"
    if [[ -n "$FB_JSON" ]]; then
      FB_PARSED="$(printf '%s' "$FB_JSON" | "$PYTHON_BIN" -c '
import json, shlex, sys
try:
    d = json.load(sys.stdin)
except Exception:
    d = {}
print("FB_OK=" + ("1" if d.get("ok") else "0"))
print("FB_AGENT=" + shlex.quote(str(d.get("agent_id") or "")))
print("FB_POOL=" + shlex.quote(str(d.get("pool") or "")))
print("FB_THINKING=" + shlex.quote(str(d.get("thinking") or "")))
print("FB_FOCUS_RELAXED=" + shlex.quote("true" if d.get("focus_relaxed") else "false"))
print("FB_REASON=" + shlex.quote(str(d.get("reason") or "")))
' 2>/dev/null || true)"
      [[ -n "$FB_PARSED" ]] && eval "$FB_PARSED"
    fi
  fi
  SUGGESTED_LINE=""
  if [[ $FB_OK -eq 1 && -n "$FB_AGENT" ]]; then
    SUGGESTED_LINE="Suggested fallback: $FB_AGENT ($FB_POOL)"
  elif [[ -n "$FB_REASON" ]]; then
    SUGGESTED_LINE="Suggested fallback: none ($FB_REASON)"
  fi
  DO_FAILOVER=1; HANDOFF_STATUS="handoff_required"; HANDOFF_MSG=""
  if [[ $IS_RESUME -eq 1 ]]; then
    DO_FAILOVER=0; HANDOFF_STATUS="handoff_required"
    HANDOFF_MSG="$ORIG_DISPLAY hit quota/5h limit on Turn $((PRIOR_TURNS + 1)) of stateful session '${STATE_DIR:-}'. Do not silently switch backends; inspect git status/diff, summarize progress, and start a fresh -s STATE_DIR on the alternate backend."
  elif [[ $WRITE -eq 1 ]]; then
    WRITE_CHANGED=0
    if [[ $WRITE_CLEAN_VERIFIABLE -eq 0 ]]; then
      WRITE_CHANGED=1
    else
      # P0.1: strict post-run cleanliness — any git failure or any status/HEAD
      # change (vs the verifiably-empty pre-run state) blocks auto-retry.
      WRITE_STATUS_NOW=""
      if WRITE_STATUS_NOW="$(git -C "$CANON_DIR" status --porcelain --untracked-files=all 2>/dev/null)"; then
        [[ -n "$WRITE_STATUS_NOW" ]] && WRITE_CHANGED=1
      else
        WRITE_CHANGED=1
      fi
      WRITE_HEAD_NOW="$(git -C "$CANON_DIR" rev-parse --verify HEAD 2>/dev/null || echo "__UNBORN__")"
      [[ "$WRITE_HEAD_NOW" != "$WRITE_HEAD_BEFORE" ]] && WRITE_CHANGED=1
    fi
    if [[ $WRITE_CHANGED -eq 1 ]]; then
      DO_FAILOVER=0; HANDOFF_STATUS="interrupted"
      HANDOFF_MSG="$ORIG_DISPLAY hit quota/5h limit during --write run; NOT auto-retrying because partial edits may exist (or workspace cleanliness is unverifiable). Inspect git status/diff before re-running on the alternate backend."
    fi
  fi
  if [[ $DO_FAILOVER -eq 1 && $NO_FALLBACK -eq 1 ]]; then
    DO_FAILOVER=0; HANDOFF_STATUS="handoff_required"
    HANDOFF_MSG="$ORIG_DISPLAY hit quota/5h limit; automatic failover disabled by --no-fallback."
  fi
  if [[ $DO_FAILOVER -eq 1 && $FB_OK -ne 1 ]]; then
    DO_FAILOVER=0; HANDOFF_STATUS="handoff_required"
    HANDOFF_MSG="$ORIG_DISPLAY hit quota/5h limit; no healthy fallback available. ${FB_REASON:-}"
  fi
  if [[ $DO_FAILOVER -eq 0 ]]; then
    [[ -s "$ERR_BUF" ]] && cat "$ERR_BUF" >&2
    echo "agent-delegate: HANDOFF_REQUIRED — $HANDOFF_MSG" >&2
    [[ -n "$SUGGESTED_LINE" ]] && echo "agent-delegate: $SUGGESTED_LINE" >&2
    [[ -n "$STATE_DIR" ]] && meta_write "$META_FILE" "$ORIG_DISPLAY" "$CANON_DIR" "$MODE" "${LAST_SID:-$SAVED_SID}" "${LAST_SFILE:-$SAVED_SFILE}" "$PRIOR_TURNS" "$HANDOFF_STATUS" "$ORIG_AGENT_ID" "$ORIG_MODEL" "$ORIG_THINKING"
    emit_run_id_banner "75" "1"
    write_delegate_result "75" "$FAILED_OVER"
    exit 75
  fi
  # Safe Turn-1 failover: re-resolve fallback agent (never leak old --model)
  FB_RES_ARGS=(resolve --kimi-route "$KIMI_ROUTE" --gpt-primary "$EFF_GPT_PRIMARY" --sh)
  [[ -n "$FB_THINKING" ]] && FB_RES_ARGS+=(--thinking "$FB_THINKING")
  if [[ $WRITE -eq 1 ]]; then FB_RES_ARGS+=(--write); else FB_RES_ARGS+=(--read-only); fi
  [[ -n "$STATE_DIR" ]] && FB_RES_ARGS+=(--session "$STATE_DIR")
  [[ $EXPLICIT_STATELESS -eq 1 ]] && FB_RES_ARGS+=(--stateless)
  # P0.3: never propagate --allow-unverified-readonly to the failover resolve;
  # read-only failover targets must be adapter-verified (checked below).
  [[ -n "$TMO" ]] && FB_RES_ARGS+=(--timeout "$TMO")
  FB_RES_ARGS+=(-- "$FB_AGENT")
  FB_RES_OUT=""
  if ! FB_RES_OUT="$("$PYTHON_BIN" "$REG_PY" "${FB_RES_ARGS[@]}" 2>/dev/null)"; then
    [[ -s "$ERR_BUF" ]] && cat "$ERR_BUF" >&2
    echo "agent-delegate: HANDOFF_REQUIRED — $ORIG_DISPLAY hit quota/5h limit; fallback '$FB_AGENT' could not be resolved." >&2
    [[ -n "$SUGGESTED_LINE" ]] && echo "agent-delegate: $SUGGESTED_LINE" >&2
    [[ -n "$STATE_DIR" ]] && meta_write "$META_FILE" "$ORIG_DISPLAY" "$CANON_DIR" "$MODE" "${LAST_SID:-$SAVED_SID}" "${LAST_SFILE:-$SAVED_SFILE}" "$PRIOR_TURNS" "handoff_required" "$ORIG_AGENT_ID" "$ORIG_MODEL" "$ORIG_THINKING"
    emit_run_id_banner "75" "1"
    write_delegate_result "75" "$FAILED_OVER"
    exit 75
  fi
  FB_RES_OUT="${FB_RES_OUT//$'\r'/}"
  eval "$FB_RES_OUT"
  # P0.3/P1c: validate fallback BEFORE committing its identity; on refusal the
  # delegate result must still carry the original agent/pool/run.
  # REG_READONLY_VERIFIED is emitted by `agent-registry.py resolve --sh` ("1"/"0").
  if [[ "${REG_WRITE:-$WRITE}" -eq 0 && "${REG_READONLY_VERIFIED:-0}" != "1" && "${REG_READONLY_VERIFIED:-0}" != "true" ]]; then
    [[ -s "$ERR_BUF" ]] && cat "$ERR_BUF" >&2
    echo "agent-delegate: HANDOFF_REQUIRED — $ORIG_DISPLAY hit quota/5h limit; fallback '$FB_AGENT ($FB_POOL)' has no verified read-only sandbox, refusing auto-retry." >&2
    [[ -n "$SUGGESTED_LINE" ]] && echo "agent-delegate: $SUGGESTED_LINE" >&2
    [[ -n "$STATE_DIR" ]] && meta_write "$META_FILE" "$ORIG_DISPLAY" "$CANON_DIR" "$MODE" "${LAST_SID:-$SAVED_SID}" "${LAST_SFILE:-$SAVED_SFILE}" "$PRIOR_TURNS" "handoff_required" "$ORIG_AGENT_ID" "$ORIG_MODEL" "$ORIG_THINKING"
    emit_run_id_banner "75" "1"
    write_delegate_result "75" "0"
    exit 75
  fi
  if [[ -f "$GATE_PY" ]] && ! "$PYTHON_BIN" "$GATE_PY" --check-backend "$REG_GATE_BACKEND" --agent "$REG_AGENT_ID" --pool "$REG_POOL" --conv-id="${ANTIGRAVITY_CONVERSATION_ID:-}" 2>/dev/null; then
    [[ -s "$ERR_BUF" ]] && cat "$ERR_BUF" >&2
    echo "agent-delegate: HANDOFF_REQUIRED — $ORIG_DISPLAY hit quota/5h limit and failover target '$FB_AGENT ($FB_POOL)' is excluded by active focus/burn pool or time-window restriction." >&2
    [[ -n "$SUGGESTED_LINE" ]] && echo "agent-delegate: $SUGGESTED_LINE" >&2
    [[ -n "$STATE_DIR" ]] && meta_write "$META_FILE" "$ORIG_DISPLAY" "$CANON_DIR" "$MODE" "${LAST_SID:-$SAVED_SID}" "${LAST_SFILE:-$SAVED_SFILE}" "$PRIOR_TURNS" "handoff_required" "$ORIG_AGENT_ID" "$ORIG_MODEL" "$ORIG_THINKING"
    emit_run_id_banner "75" "1"
    write_delegate_result "75" "0"
    exit 75
  fi
  # Acquire atomic shared-pool admission for the failover pool BEFORE committing
  # the replacement identity or spawning it (P0-2 / P1-failover-reject).
  if [[ -n "$DELEGATE_OWNED_RESERVATION_ID" && -f "$SCRIPT_DIR/agent-runtime.py" ]]; then
    "$PYTHON_BIN" "$SCRIPT_DIR/agent-runtime.py" settle-pin --reservation-id "$DELEGATE_OWNED_RESERVATION_ID" >/dev/null 2>&1 || true
    DELEGATE_OWNED_RESERVATION_ID=""
  fi
  if [[ -f "$SCRIPT_DIR/agent-runtime.py" ]]; then
    _FB_ADMIT_ARGS=(admit-pin --agent "$REG_AGENT_ID" --owner-pid "$OWNER_PID" --timeout "${REG_TIMEOUT:-$TMO}" --quiet)
    [[ -n "${ROLE:-}" ]] && _FB_ADMIT_ARGS+=(--role "$ROLE")
    _FB_ADMIT_JSON="$("$PYTHON_BIN" "$SCRIPT_DIR/agent-runtime.py" "${_FB_ADMIT_ARGS[@]}")" || {
      [[ -s "$ERR_BUF" ]] && cat "$ERR_BUF" >&2
      echo "agent-delegate: HANDOFF_REQUIRED — failover candidate $REG_AGENT_ID ($REG_POOL) rejected by pool admission." >&2
      [[ -n "$SUGGESTED_LINE" ]] && echo "agent-delegate: $SUGGESTED_LINE" >&2
      [[ -n "$STATE_DIR" ]] && meta_write "$META_FILE" "$ORIG_DISPLAY" "$CANON_DIR" "$MODE" "${LAST_SID:-$SAVED_SID}" "${LAST_SFILE:-$SAVED_SFILE}" "$PRIOR_TURNS" "handoff_required" "$ORIG_AGENT_ID" "$ORIG_MODEL" "$ORIG_THINKING"
      emit_run_id_banner "75" "1"
      write_delegate_result "75" "0"
      exit 75
    }
    DELEGATE_FAILOVER_RESERVATION_ID="$(printf '%s' "$_FB_ADMIT_JSON" | "$PYTHON_BIN" -c 'import json,sys; print(json.load(sys.stdin).get("reservation_id",""))' 2>/dev/null || true)"
    DELEGATE_FAILOVER_RESERVATION_ID="${DELEGATE_FAILOVER_RESERVATION_ID%$'\r'}"
    unset _FB_ADMIT_ARGS _FB_ADMIT_JSON
  fi
  SAVED_SID=""; SAVED_SFILE=""; LAST_SID=""; LAST_SFILE=""; ACTIVE_SID_TMP=""; ACTIVE_SESS_SUB=""; ACTIVE_BEFORE_SFILES=""
  AGENT_ID="$REG_AGENT_ID"; CMD_BIN="$REG_CMD_BIN"; ADAPTER="$REG_ADAPTER"; MODEL="$REG_MODEL"; THINKING="$REG_THINKING"; TMO="$REG_TIMEOUT"; WRITE="$REG_WRITE"; MODE="$REG_MODE"; POOL="$REG_POOL"; GATE_BACKEND="$REG_GATE_BACKEND"; DISPLAY_BACKEND="$REG_DISPLAY_BACKEND"; STREAM_PARSER="$REG_STREAM_PARSER"; SUPPORTS_SYS_PROMPT="$REG_SUPPORTS_SYS_PROMPT"; PROMPT_CLAUSE="$REG_PROMPT_CLAUSE"
  # The fallback adapter changes observability/child-timeout semantics: recompute the whole policy for it. A policy
  # failure here must not discard the one-shot failover, so degrade to a hard TMO-second limit instead of exiting.
  if ! resolve_timeout_vars; then
    echo "agent-delegate: WARNING timeout policy re-resolve failed for failover adapter '$ADAPTER'; using a hard ${TMO}s timeout" >&2
    set_hard_timeout_vars
  fi
  FAILED_OVER=1
  BILLING_MODE=""; [[ "$ADAPTER" == "muse" && -n "${META_API_KEY:-}" ]] && BILLING_MODE="api_key"
  RELAX_NOTE=""; [[ "$FB_FOCUS_RELAXED" == "true" ]] && RELAX_NOTE=" (focus pool relaxed: all focused pools exhausted)"
  echo "agent-delegate: $ORIG_AGENT_ID ($ORIG_POOL) hit quota/5h limit -> auto-failing over once to $FB_AGENT ($FB_POOL)...$RELAX_NOTE" >&2
  : >"$OUT_BUF"; : >"$ERR_BUF"
  SAVED_SID=""; SAVED_SFILE=""; LAST_SID=""; LAST_SFILE=""
  RUN_START_S="$SECONDS"; QUOTA_HIT=0; STARTED_MARKER=""
  RC=0
  start_budget_run
  [[ -n "$STATE_DIR" ]] && meta_write "$META_FILE" "$DISPLAY_BACKEND" "$CANON_DIR" "$MODE" "" "" "$PRIOR_TURNS" "in_flight" "$AGENT_ID" "$MODEL" "$THINKING"
  run_adapter_once "$ADAPTER" "$DISPLAY_BACKEND" "$STREAM_PARSER" "$OUT_BUF" "$ERR_BUF" || RC=$?
  if [[ -n "$DELEGATE_FAILOVER_RESERVATION_ID" && -f "$SCRIPT_DIR/agent-runtime.py" ]]; then
    "$PYTHON_BIN" "$SCRIPT_DIR/agent-runtime.py" settle-pin --reservation-id "$DELEGATE_FAILOVER_RESERVATION_ID" >/dev/null 2>&1 || true
    DELEGATE_FAILOVER_RESERVATION_ID=""
  fi
  if [[ $RC -ne 0 ]] && is_quota_stderr "$ERR_BUF" "$RC"; then
    record_budget_ledger 75 1
    SUGGESTED_LINE=""
    # P2: both pools failed — recompute the suggestion excluding BOTH so it never
    # recommends the pool that just failed.
    if [[ -f "$ROUTING_PY" ]]; then
      _FB2_ARGS=(fallback --failed-agent "$AGENT_ID" --failed-pool "$ORIG_POOL,$POOL" --mode "$MODE" --role "${ROLE:-}" --conv-id="${ANTIGRAVITY_CONVERSATION_ID:-}" --json)
      [[ -n "$SPECIALTY" ]] && _FB2_ARGS+=(--specialty "$SPECIALTY")
      [[ -n "$STATE_DIR" ]] && _FB2_ARGS+=(--stateful)
      [[ $NO_BURN -eq 1 ]] && _FB2_ARGS+=(--no-burn)
      _FB2_JSON="$("$PYTHON_BIN" "$ROUTING_PY" "${_FB2_ARGS[@]}" 2>/dev/null || true)"
      if [[ -n "$_FB2_JSON" ]]; then
        _FB2_LINE="$(printf '%s' "$_FB2_JSON" | "$PYTHON_BIN" -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    d = {}
if d.get("ok") and d.get("agent_id"):
    print("Suggested fallback: %s (%s)" % (d.get("agent_id"), d.get("pool")))
elif d.get("reason"):
    print("Suggested fallback: none (%s)" % d.get("reason"))
' 2>/dev/null || true)"
        [[ -n "$_FB2_LINE" ]] && SUGGESTED_LINE="$_FB2_LINE"
      fi
    fi
    [[ -s "$ERR_BUF" ]] && cat "$ERR_BUF" >&2
    echo "agent-delegate: HANDOFF_REQUIRED — failover backend $DISPLAY_BACKEND also hit quota/5h limit." >&2
    [[ -n "$SUGGESTED_LINE" ]] && echo "agent-delegate: $SUGGESTED_LINE" >&2
    [[ -n "$STATE_DIR" ]] && meta_write "$META_FILE" "$DISPLAY_BACKEND" "$CANON_DIR" "$MODE" "${LAST_SID:-$SAVED_SID}" "${LAST_SFILE:-$SAVED_SFILE}" "$PRIOR_TURNS" "handoff_required" "$AGENT_ID" "$MODEL" "$THINKING"
    emit_run_id_banner "75" "1"
    write_delegate_result "75" "1"
    exit 75
  fi
  if [[ $RC -ne 0 ]]; then
    QUOTA_HIT=0
  fi
fi

# Emit outputs & update manifest (suppress known harmless startup chatter ONLY on RC=0)
if [[ $RC -eq 0 ]]; then
  if [[ -s "$ERR_BUF" ]]; then
    "$PYTHON_BIN" - "$ERR_BUF" <<'PY' >&2
import re, sys
NOISE_RE = re.compile(
    r"^(?:"
    r"muse: local session messaging disabled:"
    r"|muse: workspace root:"
    r"|muse: Agent delegation: auto unavailable:"
    r"|muse: warning: project MCP servers from \.mcp\.json"
    r")"
)
kept = []
hidden = 0
with open(sys.argv[1], "r", encoding="utf-8", errors="replace") as f:
    for line in f:
        if NOISE_RE.search(line.strip()):
            hidden += 1
        else:
            kept.append(line)
for ln in kept:
    sys.stderr.write(ln)
if hidden:
    sys.stderr.write(f"  ({hidden} harmless startup notice(s) hidden)\n")
PY
  fi
  [[ -s "$OUT_BUF" ]] && cat "$OUT_BUF"
  if [[ -n "$STATE_DIR" ]]; then
    meta_write "$META_FILE" "$DISPLAY_BACKEND" "$CANON_DIR" "$MODE" "$LAST_SID" "$LAST_SFILE" "$((PRIOR_TURNS + 1))" "ready" "$AGENT_ID" "$MODEL" "$THINKING"
  fi
else
  [[ -s "$ERR_BUF" ]] && cat "$ERR_BUF" >&2
  if [[ $RC -eq 142 ]]; then
    TMO_LINE="$(timeout_report_line)"
    [[ -n "$TMO_LINE" ]] || TMO_LINE="agent-delegate: TIMEOUT after ${TMO_BASE:-$TMO}s"
    echo "$TMO_LINE" >&2
    RC=124
  fi
  if [[ -n "$STATE_DIR" ]]; then
    meta_write "$META_FILE" "$DISPLAY_BACKEND" "$CANON_DIR" "$MODE" "${LAST_SID:-$SAVED_SID}" "${LAST_SFILE:-$SAVED_SFILE}" "$PRIOR_TURNS" "interrupted" "$AGENT_ID" "$MODEL" "$THINKING"
  fi
fi

FINAL_EXIT_CLASS=""
if [[ $RC -ne 0 && $QUOTA_HIT -eq 0 ]]; then
  FINAL_EXIT_CLASS="$(classify_infra_stderr "$ERR_BUF" "$RC")"
fi
record_budget_ledger "$RC" "$QUOTA_HIT" "$FINAL_EXIT_CLASS"
emit_run_id_banner "$RC" "$QUOTA_HIT"
write_delegate_result "$RC" "$FAILED_OVER"
exit "$RC"
