#!/usr/bin/env bash
# Branding header: edit here or override via FLEET_* env vars to rebrand.
APP_NAME="${FLEET_APP_NAME:-yieldfleet}"
PLUGIN_NAME="${FLEET_PLUGIN_NAME:-agy-fleet}"
CLI_NAME="${FLEET_CLI_NAME:-yf}"
# Unlike the other defaults, an explicitly empty value disables this alias.
CLI_COMPAT_ALIAS="${FLEET_CLI_COMPAT_ALIAS-aw}"
SKILL_NAME="${FLEET_SKILL_NAME:-fleet}"

set -euo pipefail

PYTHON_BIN="${AGY_FLEET_PYTHON:-$(command -v python3 || echo /usr/bin/python3)}"
MARKER_NAME=".agy-fleet-install.json"

MODE="auto"
BIN_DIR=""
DATA_DIR=""
CONFIG_DIR=""
PLUGIN_DIR=""
DRY_RUN=0
FORCE=0
UNINSTALL=0
PURGE=0
SELF_TEST=0

usage() {
  cat <<EOF
Usage: install.sh [options]

Modes:
  --mode auto|standalone|agy-plugin
                        Install mode (default: auto -> agy-plugin if agy is on PATH
                        or \$HOME/.gemini/config/plugins exists, otherwise standalone).

Paths:
  --bin-dir DIR         Symlink directory for CLI (default: \$HOME/.local/bin)
  --data-dir DIR        Standalone install dir
                        (default: \${XDG_DATA_HOME:-\$HOME/.local/share}/$APP_NAME)
  --config-dir DIR      Config dir (default: \${XDG_CONFIG_HOME:-\$HOME/.config}/$APP_NAME
                        for standalone; \$HOME/.gemini/config for agy-plugin)
  --plugin-dir DIR      Plugin install dir
                        (default: \$HOME/.gemini/config/plugins/$PLUGIN_NAME)

Actions & behavior:
  --dry-run             Print planned actions without mutating anything
  --force               Overwrite existing user config files, unmanaged CLI
                        executables, or unmanaged skill files (never CLI dirs)
  --uninstall           Remove owned CLI symlinks and target copy
  --purge               With --uninstall, also remove config files that were
                        seeded by install.sh (tracked in ownership marker)
  --self-test           Run isolated self-tests in a temporary directory
  -h, --help            Show this help message

Branding overrides (env): FLEET_APP_NAME, FLEET_PLUGIN_NAME, FLEET_CLI_NAME,
                         FLEET_CLI_COMPAT_ALIAS, FLEET_SKILL_NAME
                         (empty FLEET_CLI_COMPAT_ALIAS disables the aw alias)
Python override (env):    AGY_FLEET_PYTHON
EOF
}

log() {
  printf '%s\n' "$*"
}

die_usage() {
  echo "install.sh: $*" >&2
  exit 2
}

"$PYTHON_BIN" -c 'import sys; sys.exit(sys.version_info < (3,9))' || die_usage "Python 3.9+ required"

abs_path_of() {
  "$PYTHON_BIN" -c 'import os,sys; print(os.path.abspath(os.path.expanduser(sys.argv[1])))' "$1"
}

realpath_of() {
  "$PYTHON_BIN" -c 'import os,sys; print(os.path.realpath(os.path.expanduser(sys.argv[1])))' "$1"
}

# Same file check: os.path.samefile when both exist (catches symlinks and
# case-insensitive filesystem aliases), otherwise realpath comparison.
paths_same() {
  "$PYTHON_BIN" - "$1" "$2" <<'PY'
import os, sys
a, b = sys.argv[1], sys.argv[2]
if os.path.exists(a) and os.path.exists(b):
    try:
        sys.exit(0 if os.path.samefile(a, b) else 1)
    except OSError:
        pass
sys.exit(0 if os.path.realpath(a) == os.path.realpath(b) else 1)
PY
}

# Exit 0 if TARGET is a strict ancestor of SRC (so SRC lives inside TARGET).
is_ancestor_of_src() {
  "$PYTHON_BIN" - "$1" "$2" <<'PY'
import os, sys
t, s = os.path.expanduser(sys.argv[1]), os.path.expanduser(sys.argv[2])
rt = os.path.realpath(t)
rs = os.path.realpath(s)
if os.path.exists(t) and os.path.exists(s):
    cur = rs
    while True:
        parent = os.path.dirname(cur)
        if parent == cur:
            break
        cur = parent
        try:
            if os.path.samefile(cur, t):
                sys.exit(0)
        except OSError:
            pass
try:
    common = os.path.commonpath([rs, rt])
except ValueError:
    sys.exit(1)
sys.exit(0 if (common == rt and rt != rs) else 1)
PY
}

dir_nonempty() {
  "$PYTHON_BIN" - "$1" <<'PY'
import os, sys
p = sys.argv[1]
if not os.path.isdir(p):
    sys.exit(1)
try:
    sys.exit(0 if bool(os.listdir(p)) else 1)
except OSError:
    # Fail closed: treat unreadable directory as non-empty so it is never silently wiped.
    sys.exit(0)
PY
}

SRC="$("$PYTHON_BIN" -c 'import os,sys; print(os.path.dirname(os.path.realpath(sys.argv[1])))' "${BASH_SOURCE[0]}")"
SELF="$SRC/install.sh"

require_value() {
  local flag="$1"
  local has_eq="$2"
  local value="$3"
  if [[ "$has_eq" -eq 1 ]]; then
    if [[ -z "$value" || "$value" == -* ]]; then
      die_usage "$flag= requires a non-empty non-flag value (got '$value')"
    fi
  else
    if [[ "$value" == "__MISSING__" || -z "$value" || "$value" == -* ]]; then
      die_usage "$flag requires a non-empty non-flag value argument (got '$value')"
    fi
  fi
}

# Parse CLI arguments (supports both "--flag VALUE" and "--flag=VALUE").
while [[ $# -gt 0 ]]; do
  raw="$1"
  arg="$raw"
  val=""
  has_eq=0
  case "$raw" in
    --mode=*|--bin-dir=*|--data-dir=*|--config-dir=*|--plugin-dir=*)
      val="${raw#*=}"
      arg="${raw%%=*}"
      has_eq=1
      ;;
    --*=*)
      echo "install.sh: unknown argument '$raw'" >&2
      exit 2
      ;;
  esac

  case "$arg" in
    --mode|--bin-dir|--data-dir|--config-dir|--plugin-dir)
      if [[ "$has_eq" -eq 0 ]]; then
        if [[ $# -lt 2 ]]; then
          die_usage "$arg requires a value argument"
        fi
        val="$2"
        require_value "$arg" 0 "$val"
        shift 2
      else
        require_value "$arg" 1 "$val"
        shift
      fi
      case "$arg" in
        --mode)
          case "$val" in
            auto|standalone|agy-plugin) MODE="$val" ;;
            *) die_usage "invalid --mode '$val' (expected auto, standalone, or agy-plugin)" ;;
          esac
          ;;
        --bin-dir) BIN_DIR="$val" ;;
        --data-dir) DATA_DIR="$val" ;;
        --config-dir) CONFIG_DIR="$val" ;;
        --plugin-dir) PLUGIN_DIR="$val" ;;
      esac
      continue
      ;;
    --dry-run) DRY_RUN=1 ;;
    --force) FORCE=1 ;;
    --uninstall) UNINSTALL=1 ;;
    --purge) PURGE=1 ;;
    --self-test) SELF_TEST=1 ;;
    -h|--help) usage; exit 0 ;;
    *)
      echo "install.sh: unknown argument '$raw'" >&2
      usage >&2
      exit 2
      ;;
  esac
  shift
done

if [[ "$PURGE" -eq 1 && "$UNINSTALL" -eq 0 && "$SELF_TEST" -eq 0 ]]; then
  die_usage "--purge is only valid together with --uninstall"
fi

run_cmd() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf 'DRY-RUN:'
    printf ' %q' "$@"
    printf '\n'
  else
    "$@"
  fi
}

is_protected_path() {
  local p="$1" home_abs c
  home_abs="$(abs_path_of "$HOME")"
  local candidates=(
    "/"
    "$home_abs"
    "$home_abs/.config"
    "$home_abs/.local"
    "$home_abs/.local/share"
    "$home_abs/.gemini"
    "$home_abs/.gemini/config"
    "$home_abs/.gemini/config/plugins"
  )
  for c in "${candidates[@]}"; do
    if paths_same "$p" "$c"; then
      return 0
    fi
  done
  return 1
}

# Read existing marker (before any refresh replaces TARGET).
load_existing_marker() {
  SEEDED_CONFIGS=()
  MANAGED_SKILL=""
  MANAGED_CLI=""
  MANAGED_CLI_ALIAS=""
  local marker="$TARGET_ABS/$MARKER_NAME"
  if [[ -f "$marker" ]]; then
    local line
    while IFS= read -r line; do
      [[ -n "$line" ]] && SEEDED_CONFIGS+=("$line")
    done < <("$PYTHON_BIN" - "$marker" <<'PY'
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as fh:
        data = json.load(fh)
except Exception:
    sys.exit(0)
for item in data.get("seeded_configs") or []:
    if isinstance(item, str):
        print(item)
PY
)
    MANAGED_SKILL="$("$PYTHON_BIN" - "$marker" <<'PY'
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as fh:
        data = json.load(fh)
except Exception:
    sys.exit(0)
val = data.get("managed_skill")
print(val if isinstance(val, str) else "")
PY
)"
    local cli_record=0
    while IFS= read -r line; do
      if [[ "$cli_record" -eq 0 ]]; then
        MANAGED_CLI="$line"
      else
        MANAGED_CLI_ALIAS="$line"
      fi
      cli_record=$((cli_record + 1))
    done < <("$PYTHON_BIN" - "$marker" <<'PY'
import json, sys
try:
    with open(sys.argv[1], encoding="utf-8") as fh:
        data = json.load(fh)
except Exception:
    sys.exit(0)
for key in ("cli", "cli_alias"):
    path = data.get(key + "_path")
    print(path if data.get(key + "_installed") and isinstance(path, str) else "")
PY
)
  fi
}

add_seeded_config() {
  local dest="$1" existing
  for existing in ${SEEDED_CONFIGS[@]+"${SEEDED_CONFIGS[@]}"}; do
    [[ "$existing" == "$dest" ]] && return 0
  done
  SEEDED_CONFIGS+=("$dest")
}

write_marker() {
  local marker="$TARGET_ABS/$MARKER_NAME"
  local skill_val="null"
  if [[ -n "$MANAGED_SKILL" ]]; then
    skill_val="$MANAGED_SKILL"
  fi
  if [[ "$DRY_RUN" -eq 1 ]]; then
    log "DRY-RUN: write ownership marker $marker"
    return 0
  fi
  "$PYTHON_BIN" - "$marker" "$APP_NAME" "$MODE_RESOLVED" "$skill_val" "$BIN_LINK" "$BIN_ALIAS_LINK" "$CONFIG_DIR_ABS" ${SEEDED_CONFIGS[@]+"${SEEDED_CONFIGS[@]}"} <<'PY'
import json, os, sys, tempfile
marker, app, mode, skill, cli, cli_alias, config_dir = sys.argv[1:8]
seeded = sys.argv[8:]
managed_skill = None if skill in ("null", "") else skill
payload = {
    "app": app,
    "mode": mode,
    "config_dir": config_dir,
    "seeded_configs": seeded,
    "managed_skill": managed_skill,
    "cli_path": cli,
    "cli_installed": True,
    "cli_alias_path": cli_alias or None,
    "cli_alias_installed": bool(cli_alias),
}
parent = os.path.dirname(marker)
fd, tmp = tempfile.mkstemp(prefix=".marker-", dir=parent)
try:
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)
        fh.write("\n")
    os.replace(tmp, marker)
finally:
    if os.path.exists(tmp):
        os.unlink(tmp)
PY
}

# Resolve effective mode and absolute canonical directories.
resolve_paths() {
  local home="${HOME:?install.sh: HOME must be set}"
  if [[ "$MODE" == "auto" ]]; then
    if command -v agy >/dev/null 2>&1 || [[ -d "$home/.gemini/config/plugins" ]]; then MODE_RESOLVED="agy-plugin"; else MODE_RESOLVED="standalone"; fi
  else
    MODE_RESOLVED="$MODE"
  fi

  BIN_DIR_ABS="$(realpath_of "${BIN_DIR:-$home/.local/bin}")"
  if [[ "$MODE_RESOLVED" == "agy-plugin" ]]; then
    PLUGIN_DIR_ABS="$(realpath_of "${PLUGIN_DIR:-$home/.gemini/config/plugins/$PLUGIN_NAME}")"
    TARGET_ABS="$PLUGIN_DIR_ABS"
    CONFIG_DIR_ABS="$(realpath_of "${CONFIG_DIR:-$home/.gemini/config}")"
  else
    DATA_DIR_ABS="$(realpath_of "${DATA_DIR:-${XDG_DATA_HOME:-$home/.local/share}/$APP_NAME}")"
    TARGET_ABS="$DATA_DIR_ABS"
    CONFIG_DIR_ABS="$(realpath_of "${CONFIG_DIR:-${XDG_CONFIG_HOME:-$home/.config}/$APP_NAME}")"
  fi
  BIN_LINK="$BIN_DIR_ABS/$CLI_NAME"
  BIN_ALIAS_LINK=""
  CLI_LINKS=("$BIN_LINK")
  if [[ -n "$CLI_COMPAT_ALIAS" && "$CLI_COMPAT_ALIAS" != "$CLI_NAME" ]]; then
    BIN_ALIAS_LINK="$BIN_DIR_ABS/$CLI_COMPAT_ALIAS"
    CLI_LINKS+=("$BIN_ALIAS_LINK")
  fi
  SRC_ABS="$(realpath_of "$SRC")"
  SRC_REAL="$(realpath_of "$SRC")"
  TARGET_REAL="$(realpath_of "$TARGET_ABS")"
  if paths_same "$TARGET_ABS" "$SRC_ABS"; then
    IS_SELF_TARGET=1
  else
    IS_SELF_TARGET=0
  fi
  load_existing_marker
}

check_target_safety() {
  if is_protected_path "$TARGET_ABS"; then
    echo "install.sh: refusing to operate on protected path TARGET='$TARGET_ABS'" >&2
    exit 2
  fi
  if is_ancestor_of_src "$TARGET_ABS" "$SRC_REAL"; then
    echo "install.sh: refusing TARGET='$TARGET_ABS' because it is an ancestor of source '$SRC_REAL' (would wipe the source repo)" >&2
    exit 2
  fi
  if [[ -e "$TARGET_ABS" && ! -d "$TARGET_ABS" ]]; then
    echo "install.sh: refusing TARGET='$TARGET_ABS' because it exists and is not a directory" >&2
    exit 2
  fi
  if [[ "$IS_SELF_TARGET" -eq 0 ]] && dir_nonempty "$TARGET_ABS" && [[ ! -f "$TARGET_ABS/$MARKER_NAME" ]]; then
    echo "install.sh: refusing to delete or replace unmanaged non-empty directory TARGET='$TARGET_ABS' (missing $MARKER_NAME ownership marker)" >&2
    exit 2
  fi
}

check_bin_link_conflict() {
  local link="$1"
  if [[ -d "$link" && ! -L "$link" ]]; then
    echo "install.sh: refusing to replace CLI directory '$link' (even with --force)" >&2
    exit 2
  fi
  if [[ -e "$link" || -L "$link" ]]; then
    local allowed=0
    if [[ -L "$link" ]]; then
      local link_real
      link_real="$(realpath_of "$link")"
      if [[ "$link_real" == "$(realpath_of "$TARGET_ABS/bin/aw")" || "$link_real" == "$SRC_REAL/bin/aw" ]] \
        || "$PYTHON_BIN" - "$link_real" "$MARKER_NAME" <<'PY'
from pathlib import Path
import sys
sys.exit(not any((parent / sys.argv[2]).is_file() for parent in Path(sys.argv[1]).parents))
PY
      then
        allowed=1
      fi
    fi
    if [[ "$allowed" -ne 1 && "$FORCE" -ne 1 ]]; then
      echo "install.sh: refusing to overwrite existing unmanaged CLI path '$link' (pass --force to replace it)" >&2
      exit 2
    fi
  fi
}

# A launcher belongs to this operation only while it points to the selected runtime.
remove_target_cli_link() {
  local link="$1" link_real
  if [[ -L "$link" ]]; then
    link_real="$(realpath_of "$link")"
    if [[ "$link_real" == "$(realpath_of "$TARGET_ABS/bin/aw")" ]]; then
      run_cmd rm -f "$link"
      log "Removed CLI symlink: $link"
    else
      log "Skipped CLI symlink $link (points elsewhere: $link_real)"
    fi
  elif [[ -e "$link" ]]; then
    log "Skipped $link (not a symlink; leaving untouched)"
  fi
}

# Compare the directory entries, not their shared launcher target.
cli_links_same() {
  "$PYTHON_BIN" - "$1" "$2" <<'PY'
import os, sys
a, b = sys.argv[1], sys.argv[2]
try:
    sa, sb = os.lstat(a), os.lstat(b)
except OSError:
    same = a == b
else:
    same = (sa.st_dev, sa.st_ino) == (sb.st_dev, sb.st_ino)
sys.exit(0 if same else 1)
PY
}

reconcile_cli_links() {
  local recorded link retained
  for recorded in "$MANAGED_CLI" "$MANAGED_CLI_ALIAS"; do
    [[ -n "$recorded" ]] || continue
    retained=0
    for link in "${CLI_LINKS[@]}"; do
      if cli_links_same "$link" "$recorded"; then
        retained=1
        break
      fi
    done
    if [[ "$retained" -eq 0 ]]; then
      remove_target_cli_link "$recorded"
    fi
  done
}

skill_source_path() {
  if [[ -f "$TARGET_ABS/skill-templates/$SKILL_NAME/SKILL.md" ]]; then
    printf '%s\n' "$TARGET_ABS/skill-templates/$SKILL_NAME/SKILL.md"
  else
    printf '%s\n' "$SRC/skill-templates/$SKILL_NAME/SKILL.md"
  fi
}

SKILL_DEST=""
check_skill_conflict() {
  [[ "$MODE_RESOLVED" == "agy-plugin" ]] || return 0
  SKILL_DEST="$(abs_path_of "$HOME/.gemini/config/skills/$SKILL_NAME/SKILL.md")"
  local src
  src="$(skill_source_path)"
  [[ -f "$src" ]] || return 0
  if [[ -e "$SKILL_DEST" ]]; then
    local managed=0
    if [[ -n "$MANAGED_SKILL" ]] && paths_same "$MANAGED_SKILL" "$SKILL_DEST"; then
      managed=1
    fi
    if [[ "$managed" -eq 0 ]] && ! cmp -s "$src" "$SKILL_DEST"; then
      if [[ "$FORCE" -ne 1 ]]; then
        echo "install.sh: refusing to overwrite unmanaged skill file '$SKILL_DEST' (pass --force to replace it)" >&2
        exit 2
      fi
    fi
  fi
}

stop_panel() {
  if [[ -f "$TARGET_ABS/scripts/fleet-panel.py" ]]; then
    run_cmd "$PYTHON_BIN" "$TARGET_ABS/scripts/fleet-panel.py" stop --json || true
  fi
}

copy_runtime_tree() {
  # Clean refresh of runtime files only; never touches .git, __pycache__, or *.pyc.
  local stage backup item parent_dir
  parent_dir="$(dirname "$TARGET_ABS")"
  run_cmd mkdir -p "$parent_dir"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    log "DRY-RUN: refresh runtime files from $SRC into $TARGET_ABS (excluding .git, __pycache__, *.pyc)"
    return 0
  fi
  stage="$(mktemp -d "$parent_dir/.${APP_NAME}-stage.XXXXXX")"
  for item in bin defaults scripts static docs rules skill-templates hooks.json plugin.json install.sh LICENSE; do
    if [[ -e "$SRC/$item" ]]; then
      cp -R "$SRC/$item" "$stage/"
    fi
  done
  find "$stage" -depth -type d -name __pycache__ -exec rm -rf {} +
  find "$stage" -type f -name '*.pyc' -exec rm -f {} +
  chmod +x "$stage/install.sh"
  if [[ -f "$stage/bin/aw" ]]; then chmod +x "$stage/bin/aw"; fi
  if [[ -d "$stage/scripts" ]]; then
    find "$stage/scripts" -type f \( -name '*.sh' -o -name '*.py' \) -exec chmod +x {} +
  fi

  if [[ -f "$TARGET_ABS/$MARKER_NAME" ]]; then
    cp "$TARGET_ABS/$MARKER_NAME" "$stage/$MARKER_NAME"
  fi
  stop_panel
  backup="$parent_dir/.${APP_NAME}-old.$$"
  rm -rf "$backup"
  if [[ -e "$TARGET_ABS" || -L "$TARGET_ABS" ]]; then
    mv "$TARGET_ABS" "$backup"
  fi
  mv "$stage" "$TARGET_ABS"
  rm -rf "$backup"
}

seed_agents_config() {
  local dest="$CONFIG_DIR_ABS/agents.json"
  local src="$SRC/defaults/agents.example.json"
  if [[ ! -f "$src" ]]; then
    log "WARN: defaults/agents.example.json not found at $src; skipping agents.json seed"
    return 0
  fi
  local existed=0
  if [[ -e "$dest" || -L "$dest" ]]; then
    existed=1
  fi
  if [[ "$existed" -eq 1 && "$FORCE" -ne 1 ]]; then
    log "Preserved existing config: $dest (use --force to overwrite)"
    return 0
  fi
  local legacy_xdg="${XDG_CONFIG_HOME:-$HOME/.config}/agy-fleet/agents.json"
  if [[ "$MODE_RESOLVED" == "standalone" && -z "$CONFIG_DIR" \
      && "$existed" -eq 0 && "$FORCE" -ne 1 && -f "$legacy_xdg" ]]; then
    log "Preserved existing legacy XDG registry: $legacy_xdg; skipped seeding $dest (use --config-dir or --force to seed explicitly)"
    return 0
  fi
  run_cmd mkdir -p "$CONFIG_DIR_ABS"
  if [[ "$existed" -eq 1 && "$FORCE" -eq 1 ]]; then
    run_cmd cp "$dest" "$dest.bak.$(date +%s)"
  fi
  run_cmd cp "$src" "$dest"
  if [[ "$existed" -eq 0 ]]; then
    add_seeded_config "$dest"
  fi
  log "Seeded config: $dest"
}

install_skill() {
  local src="$1"
  [[ -f "$src" ]] || return 0
  if [[ -e "$SKILL_DEST" ]]; then
    local managed=0
    if [[ -n "$MANAGED_SKILL" ]] && paths_same "$MANAGED_SKILL" "$SKILL_DEST"; then
      managed=1
    fi
    if [[ "$managed" -eq 0 && "$FORCE" -ne 1 ]]; then
      log "Preserved existing unmanaged skill: $SKILL_DEST"
      return 0
    fi
  fi
  run_cmd mkdir -p "$(dirname "$SKILL_DEST")"
  run_cmd cp "$src" "$SKILL_DEST"
  MANAGED_SKILL="$SKILL_DEST"
  log "Installed skill: $SKILL_DEST"
}

print_next_steps() {
  log ""
  log "==> $APP_NAME installed ($MODE_RESOLVED)"
  log "  Target dir:   $TARGET_ABS"
  local link
  for link in "${CLI_LINKS[@]}"; do
    log "  CLI symlink:  $link -> $TARGET_ABS/bin/aw"
  done
  log "  Config dir:   $CONFIG_DIR_ABS"
  case ":$PATH:" in
    *":$BIN_DIR_ABS:"*)
      log "  Next steps:   $CLI_NAME list"
      ;;
    *)
      log "  PATH hint:    $BIN_DIR_ABS is not on PATH. Add it with:"
      log "                export PATH=\"$BIN_DIR_ABS:\$PATH\""
      log "  Next steps:   $BIN_LINK list"
      ;;
  esac
}

do_install() {
  resolve_paths
  # All safety preflight checks run before any filesystem mutation.
  check_target_safety
  if [[ -e "$BIN_DIR_ABS" && ! -d "$BIN_DIR_ABS" ]]; then
    echo "install.sh: --bin-dir exists and is not a directory: $BIN_DIR_ABS" >&2
    exit 1
  fi
  local link
  for link in "${CLI_LINKS[@]}"; do
    check_bin_link_conflict "$link"
  done
  check_skill_conflict

  log "Installing $APP_NAME (mode=$MODE_RESOLVED, dry-run=$DRY_RUN)"
  if [[ "$IS_SELF_TARGET" -eq 0 ]]; then
    copy_runtime_tree
  else
    log "Source and target are identical ($TARGET_ABS); skipping runtime copy and preserving source."
  fi

  run_cmd mkdir -p "$BIN_DIR_ABS"
  if [[ "$DRY_RUN" -eq 0 ]]; then
    chmod +x "$TARGET_ABS/bin/aw" 2>/dev/null || true
  fi
  for link in "${CLI_LINKS[@]}"; do
    run_cmd ln -sfn "$TARGET_ABS/bin/aw" "$link"
    log "Linked CLI: $link -> $TARGET_ABS/bin/aw"
  done
  # Remove obsolete marker launcher links only after replacement links exist.
  reconcile_cli_links

  seed_agents_config
  if [[ "$MODE_RESOLVED" == "agy-plugin" ]]; then
    install_skill "$(skill_source_path)"
  fi

  if [[ "$IS_SELF_TARGET" -eq 0 ]]; then
    write_marker
  fi

  if [[ "$DRY_RUN" -eq 0 ]]; then
    print_next_steps
  else
    log "DRY-RUN: install plan complete (no changes made)."
  fi
}

do_uninstall() {
  resolve_paths
  # Safety preflight before removing symlink or target.
  check_target_safety

  log "Uninstalling $APP_NAME (mode=$MODE_RESOLVED, purge=$PURGE, dry-run=$DRY_RUN)"

  # Capture seeded list from marker before removing TARGET (which holds marker).
  local seeded_to_purge=()
  if [[ ${#SEEDED_CONFIGS[@]} -gt 0 ]]; then
    seeded_to_purge=("${SEEDED_CONFIGS[@]}")
  fi

  # Prefer recorded ownership; never sweep current branding paths from another install.
  local link
  local removal_links=()
  if [[ -n "$MANAGED_CLI" || -n "$MANAGED_CLI_ALIAS" ]]; then
    [[ -z "$MANAGED_CLI" ]] || removal_links+=("$MANAGED_CLI")
    if [[ -n "$MANAGED_CLI_ALIAS" && "$MANAGED_CLI_ALIAS" != "$MANAGED_CLI" ]]; then
      removal_links+=("$MANAGED_CLI_ALIAS")
    fi
  elif [[ "$IS_SELF_TARGET" -eq 1 || ! -f "$TARGET_ABS/$MARKER_NAME" ]]; then
    # Self-target checkouts and markerless legacy links still require a target match.
    removal_links=("${CLI_LINKS[@]}")
  fi
  for link in ${removal_links[@]+"${removal_links[@]}"}; do
    remove_target_cli_link "$link"
  done

  stop_panel
  if [[ "$MODE_RESOLVED" == "agy-plugin" ]]; then
    SKILL_DEST="$(abs_path_of "$HOME/.gemini/config/skills/$SKILL_NAME/SKILL.md")"
    if [[ -n "$MANAGED_SKILL" ]] && paths_same "$MANAGED_SKILL" "$SKILL_DEST"; then
      run_cmd rm -f "$SKILL_DEST"
      if [[ "$DRY_RUN" -eq 1 ]]; then
        log "DRY-RUN: rmdir $(dirname "$SKILL_DEST") (if empty)"
      else
        rmdir "$(dirname "$SKILL_DEST")" 2>/dev/null || true
      fi
    fi
  fi

  if [[ "$IS_SELF_TARGET" -eq 0 ]]; then
    if [[ -d "$TARGET_ABS" || -L "$TARGET_ABS" ]]; then
      run_cmd rm -rf "$TARGET_ABS"
      log "Removed installed target: $TARGET_ABS"
    fi
  else
    log "Source and target are identical ($TARGET_ABS); refusing to delete source tree."
  fi

  if [[ "$PURGE" -eq 1 ]]; then
    local f
    for f in ${seeded_to_purge[@]+"${seeded_to_purge[@]}"}; do
      [[ -n "$f" ]] || continue
      if [[ -f "$f" || -L "$f" ]]; then
        run_cmd rm -f "$f"
        log "Removed seeded config file: $f"
      fi
    done
    if [[ -d "$CONFIG_DIR_ABS" ]] && ! is_protected_path "$CONFIG_DIR_ABS"; then
      if [[ "$DRY_RUN" -eq 1 ]]; then
        log "DRY-RUN: rmdir $CONFIG_DIR_ABS (if empty)"
      else
        rmdir "$CONFIG_DIR_ABS" 2>/dev/null || log "Kept non-empty config dir: $CONFIG_DIR_ABS"
      fi
    else
      log "Kept protected or missing config dir: $CONFIG_DIR_ABS"
    fi
  else
    log "User configs preserved in $CONFIG_DIR_ABS (pass --purge to remove seeded configs)."
  fi
}

SELF_TEST_ROOT=""

cleanup_self_test() {
  if [[ -n "${SELF_TEST_ROOT:-}" ]]; then
    rm -rf "$SELF_TEST_ROOT"
  fi
}

run_self_test() {
  local scratch_base="${AGY_SCRATCH:-${TMPDIR:-/tmp}}"
  mkdir -p "$scratch_base"
  local root
  root="$(mktemp -d "$scratch_base/${APP_NAME}-selftest.XXXXXX")"
  root="$(realpath_of "$root")"
  SELF_TEST_ROOT="$root"
  trap cleanup_self_test EXIT

  local passes=0 fails=0
  ok() { passes=$((passes + 1)); printf '[PASS] %s\n' "$1"; }
  fail() { fails=$((fails + 1)); printf '[FAIL] %s\n' "$1" >&2; }

  # Isolated environment: fake HOME, no inherited XDG or registry overrides.
  run_isolated() {
    local fake_home="$1"
    shift
    env -i \
      HOME="$fake_home" \
      PATH="$PATH" \
      TMPDIR="${TMPDIR:-/tmp}" \
      AGY_SCRATCH="$scratch_base" \
      AGY_FLEET_PYTHON="$PYTHON_BIN" \
      "$@"
  }

  # run_rc VARNAME fake_home args... -> runs isolated and stores exit code in VARNAME
  run_rc() {
    local __var="$1" __home="$2" __rc
    shift 2
    if run_isolated "$__home" "$@" >/dev/null 2>&1; then __rc=0; else __rc=$?; fi
    printf -v "$__var" '%s' "$__rc"
  }

  log "Self-test scratch root: $root"

  # --- Test 1: standalone install, both launchers, idempotent re-install ---
  local t1_home="$root/t1/home"
  mkdir -p "$t1_home"
  if run_isolated "$t1_home" "$BASH" "$SELF" --mode standalone >/dev/null 2>&1 \
    && [[ -L "$t1_home/.local/bin/yf" && -x "$t1_home/.local/bin/yf" ]] \
    && [[ -L "$t1_home/.local/bin/aw" && -x "$t1_home/.local/bin/aw" ]] \
    && [[ "$(readlink "$t1_home/.local/bin/yf")" == "$t1_home/.local/share/yieldfleet/bin/aw" ]] \
    && [[ "$(readlink "$t1_home/.local/bin/aw")" == "$t1_home/.local/share/yieldfleet/bin/aw" ]] \
    && [[ -d "$t1_home/.local/share/yieldfleet" ]] \
    && [[ -f "$t1_home/.config/yieldfleet/agents.json" ]] \
    && cmp -s "$SRC/LICENSE" "$t1_home/.local/share/yieldfleet/LICENSE" \
    && [[ ! -e "$t1_home/.gemini" ]]; then
    if run_isolated "$t1_home" "$t1_home/.local/bin/yf" list >/dev/null 2>&1 \
      && run_isolated "$t1_home" "$t1_home/.local/bin/aw" list >/dev/null 2>&1 \
      && [[ "$(run_isolated "$t1_home" "$t1_home/.local/bin/yf" --version)" == "1.0.0" ]] \
      && [[ "$(run_isolated "$t1_home" "$t1_home/.local/bin/yf" -V)" == "1.0.0" ]] \
      && [[ "$(run_isolated "$t1_home" "$t1_home/.local/bin/yf")" == "$(run_isolated "$t1_home" "$t1_home/.local/bin/yf" --help)" ]] \
      && [[ "$(run_isolated "$t1_home" "$t1_home/.local/bin/yf" -h)" == "$(run_isolated "$t1_home" "$t1_home/.local/bin/yf" --help)" ]] \
      && [[ "$(run_isolated "$t1_home" "$t1_home/.local/bin/yf" fleet status)" == *"OFF"* ]] \
      && [[ "$(run_isolated "$t1_home" "$t1_home/.local/bin/yf" gate on)" == *"ON"* ]] \
      && [[ "$(run_isolated "$t1_home" "$t1_home/.local/bin/yf" gate off)" == *"OFF"* ]] \
      && "$PYTHON_BIN" - "$t1_home" "$MARKER_NAME" <<'PY'
import json, os, sys
home, marker = sys.argv[1:]
with open(os.path.join(home, ".local", "share", "yieldfleet", marker), encoding="utf-8") as fh:
    data = json.load(fh)
assert data["app"] == "yieldfleet"
assert data["config_dir"] == os.path.join(home, ".config", "yieldfleet")
assert data["cli_path"] == os.path.join(home, ".local", "bin", "yf")
assert data["cli_installed"] is True
assert data["cli_alias_path"] == os.path.join(home, ".local", "bin", "aw")
assert data["cli_alias_installed"] is True
PY
    then
      local agents_file="$t1_home/.config/yieldfleet/agents.json"
      "$PYTHON_BIN" - "$agents_file" <<'PY'
import json, sys
p = sys.argv[1]
with open(p, encoding="utf-8") as fh:
    data = json.load(fh)
data["self_test_custom_marker"] = "keep-me-12345"
with open(p, "w", encoding="utf-8") as fh:
    json.dump(data, fh)
PY
      if run_isolated "$t1_home" "$BASH" "$SELF" --mode standalone >/dev/null 2>&1 \
        && grep -q "keep-me-12345" "$agents_file"; then
        ok "Test 1: canonical yf + aw symlinks, both list commands, ownership marker, preserved agents.json"
      else
        fail "Test 1: re-install did not preserve custom agents.json edit"
      fi
    else
      fail "Test 1: yf/aw list or ownership marker assertions failed"
    fi
  else
    fail "Test 1: standalone install layout incorrect or ~/.gemini was created"
  fi

  # --- Test 2: agy-plugin auto-mode install, skill, symlink, preserve agents.json ---
  local t2_home="$root/t2/home"
  mkdir -p "$t2_home/.gemini/config/plugins"
  cp "$SRC/defaults/agents.example.json" "$t2_home/.gemini/config/agents.json"
  "$PYTHON_BIN" - "$t2_home/.gemini/config/agents.json" <<'PY'
import json, sys
p = sys.argv[1]
with open(p, encoding="utf-8") as fh:
    data = json.load(fh)
data["plugin_existing_marker"] = "preserve-existing-67890"
with open(p, "w", encoding="utf-8") as fh:
    json.dump(data, fh)
PY
  if run_isolated "$t2_home" "$BASH" "$SELF" >/dev/null 2>&1 \
    && [[ -f "$t2_home/.gemini/config/plugins/agy-fleet/plugin.json" ]] \
    && [[ -x "$t2_home/.gemini/config/plugins/agy-fleet/bin/aw" ]] \
    && [[ -L "$t2_home/.local/bin/yf" && -L "$t2_home/.local/bin/aw" ]] \
    && [[ -f "$t2_home/.gemini/config/skills/fleet/SKILL.md" ]] \
    && cmp -s "$SRC/skill-templates/fleet/SKILL.md" "$t2_home/.gemini/config/skills/fleet/SKILL.md" \
    && grep -q "preserve-existing-67890" "$t2_home/.gemini/config/agents.json"; then
    ok "Test 2: agy-plugin slug preserved, skill + both symlinks installed, agents.json preserved"
  else
    fail "Test 2: agy-plugin install assertions failed"
  fi

  local gemini_home="$root/t2-gemini/home"
  mkdir -p "$gemini_home/.gemini"
  run_rc rc "$gemini_home" env PATH=/usr/bin:/bin "$BASH" "$SELF"
  if [[ "$rc" -eq 0 && -f "$gemini_home/.local/share/yieldfleet/plugin.json" && ! -d "$gemini_home/.gemini/config/plugins" ]]; then
    ok "Test 2b: Gemini-only HOME without agy selects standalone mode"
  else
    fail "Test 2b: Gemini-only HOME incorrectly selected agy-plugin mode"
  fi

  # --- Test 3: uninstall keeps configs; uninstall --purge removes seeded config dir ---
  local t3_home="$root/t3/home"
  mkdir -p "$t3_home"
  run_isolated "$t3_home" "$BASH" "$SELF" --mode standalone >/dev/null 2>&1
  if run_isolated "$t3_home" "$BASH" "$SELF" --mode standalone --uninstall >/dev/null 2>&1 \
    && [[ ! -e "$t3_home/.local/bin/yf" && ! -L "$t3_home/.local/bin/yf" ]] \
    && [[ ! -e "$t3_home/.local/bin/aw" && ! -L "$t3_home/.local/bin/aw" ]] \
    && [[ ! -e "$t3_home/.local/share/yieldfleet" ]] \
    && [[ -f "$t3_home/.config/yieldfleet/agents.json" ]]; then
    rm -f "$t3_home/.config/yieldfleet/agents.json"
    run_isolated "$t3_home" "$BASH" "$SELF" --mode standalone >/dev/null 2>&1
    if run_isolated "$t3_home" "$BASH" "$SELF" --mode standalone --uninstall --purge >/dev/null 2>&1 \
      && [[ ! -e "$t3_home/.local/bin/yf" && ! -L "$t3_home/.local/bin/yf" ]] \
      && [[ ! -e "$t3_home/.local/bin/aw" && ! -L "$t3_home/.local/bin/aw" ]] \
      && [[ ! -e "$t3_home/.local/share/yieldfleet" ]] \
      && [[ ! -e "$t3_home/.config/yieldfleet" ]]; then
      ok "Test 3: --uninstall keeps configs; --uninstall --purge removes seeded config dir"
    else
      fail "Test 3: --uninstall --purge did not remove config dir"
    fi
  else
    fail "Test 3: --uninstall did not remove bin symlink/target or deleted agents.json"
  fi

  # --- Test 4: --dry-run makes zero filesystem changes ---
  local t4_home="$root/t4/home"
  mkdir -p "$t4_home"
  local before after
  before="$("$PYTHON_BIN" - "$t4_home" <<'PY'
import os, sys
root = sys.argv[1]
entries = []
for dirpath, dirnames, filenames in os.walk(root):
    for name in sorted(dirnames + filenames):
        p = os.path.join(dirpath, name)
        entries.append((p, os.lstat(p).st_mtime_ns, os.lstat(p).st_mode))
print(repr(sorted(entries)))
PY
)"
  local dry_output
  dry_output="$(run_isolated "$t4_home" "$BASH" "$SELF" --mode standalone --dry-run)"
  run_isolated "$t4_home" "$BASH" "$SELF" --mode agy-plugin --dry-run >/dev/null 2>&1
  after="$("$PYTHON_BIN" - "$t4_home" <<'PY'
import os, sys
root = sys.argv[1]
entries = []
for dirpath, dirnames, filenames in os.walk(root):
    for name in sorted(dirnames + filenames):
        p = os.path.join(dirpath, name)
        entries.append((p, os.lstat(p).st_mtime_ns, os.lstat(p).st_mode))
print(repr(sorted(entries)))
PY
)"
  if [[ "$before" == "$after" ]] && [[ ! -e "$t4_home/.gemini" ]] \
    && [[ "$dry_output" == *"DRY-RUN: ln -sfn "*" $t4_home/.local/bin/yf"* ]] \
    && [[ "$dry_output" == *"DRY-RUN: ln -sfn "*" $t4_home/.local/bin/aw"* ]]; then
    ok "Test 4: --dry-run reports both symlinks and makes zero filesystem changes"
  else
    fail "Test 4: --dry-run mutated filesystem"
  fi

  # --- Test 5: self-target protection on install and uninstall ---
  local t5_root="$root/t5" t5_src="$root/t5/src"
  mkdir -p "$t5_src"
  cp "$SELF" "$t5_src/install.sh"
  cp -R "$SRC/bin" "$t5_src/bin"
  cp -R "$SRC/defaults" "$t5_src/defaults"
  if run_isolated "$t5_root/home" "$BASH" "$t5_src/install.sh" --mode standalone \
      --data-dir "$t5_src" --bin-dir "$t5_root/bin" --config-dir "$t5_root/cfg" >/dev/null 2>&1 \
    && [[ -f "$t5_src/install.sh" ]] \
    && [[ -x "$t5_src/bin/aw" ]] \
    && [[ -L "$t5_root/bin/yf" && -L "$t5_root/bin/aw" ]] \
    && run_isolated "$t5_root/home" "$BASH" "$t5_src/install.sh" --mode standalone \
      --data-dir "$t5_src" --bin-dir "$t5_root/bin" --config-dir "$t5_root/cfg" --uninstall >/dev/null 2>&1 \
    && [[ -f "$t5_src/install.sh" ]] \
    && [[ -x "$t5_src/bin/aw" ]] \
    && [[ ! -e "$t5_root/bin/yf" && ! -L "$t5_root/bin/yf" ]] \
    && [[ ! -e "$t5_root/bin/aw" && ! -L "$t5_root/bin/aw" ]]; then
    ok "Test 5: self-target install/uninstall never deletes SRC tree"
  else
    fail "Test 5: self-target protection failed"
  fi

  # --- Test 6 (Fix 1): protected paths, ancestor of SRC, unmanaged non-empty dirs ---
  local t6_home="$root/t6/home" rc
  mkdir -p "$t6_home"
  local t6_ok=1
  run_rc rc "$t6_home" "$BASH" "$SELF" --mode standalone --data-dir "$t6_home"
  [[ "$rc" -eq 2 ]] || { t6_ok=0; echo "expected rc=2 for --data-dir HOME, got $rc" >&2; }
  run_rc rc "$t6_home" "$BASH" "$SELF" --mode standalone --data-dir "$t6_home/.local/share"
  [[ "$rc" -eq 2 ]] || { t6_ok=0; echo "expected rc=2 for protected XDG data root, got $rc" >&2; }
  run_rc rc "$t6_home" "$BASH" "$SELF" --mode standalone --uninstall --data-dir "$t6_home"
  [[ "$rc" -eq 2 ]] || { t6_ok=0; echo "expected rc=2 for uninstall on HOME, got $rc" >&2; }
  ln -s "$t6_home" "$root/t6/home-alias"
  run_rc rc "$t6_home" "$BASH" "$SELF" --mode standalone --data-dir "$root/t6/home-alias"
  [[ "$rc" -eq 2 ]] || { t6_ok=0; echo "expected rc=2 for symlink alias of HOME, got $rc" >&2; }

  # Ancestor of SRC using an isolated source copy.
  local t6_anc="$root/t6/anc" t6_src="$root/t6/anc/src-copy"
  mkdir -p "$t6_src"
  cp "$SELF" "$t6_src/install.sh"
  cp -R "$SRC/bin" "$t6_src/bin"
  cp -R "$SRC/defaults" "$t6_src/defaults"
  run_rc rc "$t6_home" "$BASH" "$t6_src/install.sh" --mode standalone --data-dir "$t6_anc"
  [[ "$rc" -eq 2 ]] || { t6_ok=0; echo "expected rc=2 for ancestor of SRC, got $rc" >&2; }
  [[ -f "$t6_src/install.sh" && -f "$t6_src/bin/aw" ]] || { t6_ok=0; echo "ancestor check allowed SRC damage" >&2; }

  # Unmanaged non-empty directory rejected on install and uninstall.
  local t6_unm="$root/t6/unmanaged"
  mkdir -p "$t6_unm"
  echo "do not delete" > "$t6_unm/user-data.txt"
  run_rc rc "$t6_home" "$BASH" "$SELF" --mode standalone --data-dir "$t6_unm"
  [[ "$rc" -eq 2 ]] || { t6_ok=0; echo "expected rc=2 for unmanaged non-empty install target, got $rc" >&2; }
  run_rc rc "$t6_home" "$BASH" "$SELF" --mode standalone --uninstall --data-dir "$t6_unm"
  [[ "$rc" -eq 2 ]] || { t6_ok=0; echo "expected rc=2 for unmanaged non-empty uninstall target, got $rc" >&2; }
  [[ -f "$t6_unm/user-data.txt" && ! -e "$t6_unm/bin" ]] || { t6_ok=0; echo "unmanaged dir was modified" >&2; }
  [[ ! -e "$t6_home/.local/share/yieldfleet" ]] || t6_ok=0

  if [[ "$t6_ok" -eq 1 ]]; then
    ok "Test 6 (Fix 1): protected paths, ancestor of SRC, samefile alias & unmanaged dirs rejected (exit 2)"
  else
    fail "Test 6 (Fix 1): target protection checks failed"
  fi

  # --- Test 7 (Fix 2): --purge removes only seeded configs, never pre-existing ones ---
  local t7_ok=1
  local t7a_home="$root/t7a/home"
  mkdir -p "$t7a_home/.gemini/config"
  echo '{"preexisting": true, "owner": "user-a"}' > "$t7a_home/.gemini/config/agents.json"
  echo '{"routes": {"user": true}}' > "$t7a_home/.gemini/config/routing.json"
  run_isolated "$t7a_home" "$BASH" "$SELF" --mode agy-plugin >/dev/null 2>&1 || t7_ok=0
  run_isolated "$t7a_home" "$BASH" "$SELF" --mode agy-plugin --uninstall --purge >/dev/null 2>&1 || t7_ok=0
  grep -q '"owner": "user-a"' "$t7a_home/.gemini/config/agents.json" || { t7_ok=0; echo "purge deleted pre-existing agents.json" >&2; }
  [[ -f "$t7a_home/.gemini/config/routing.json" ]] || { t7_ok=0; echo "purge deleted pre-existing routing.json" >&2; }
  [[ -d "$t7a_home/.gemini/config" ]] || { t7_ok=0; echo "purge removed protected ~/.gemini/config dir" >&2; }
  [[ ! -e "$t7a_home/.gemini/config/plugins/agy-fleet" ]] || { t7_ok=0; echo "uninstall did not remove plugin target" >&2; }
  [[ ! -e "$t7a_home/.gemini/config/skills/fleet/SKILL.md" && ! -d "$t7a_home/.gemini/config/skills/fleet" ]] || { t7_ok=0; echo "uninstall did not remove managed skill and empty parent" >&2; }

  # Case B: agents.json WAS seeded by install.sh -> purged; pre-existing routing.json kept.
  local t7b_home="$root/t7b/home"
  mkdir -p "$t7b_home/.gemini/config"
  echo '{"routes": {"keep": 1}}' > "$t7b_home/.gemini/config/routing.json"
  run_isolated "$t7b_home" "$BASH" "$SELF" --mode agy-plugin >/dev/null 2>&1 || t7_ok=0
  [[ -f "$t7b_home/.gemini/config/agents.json" ]] || t7_ok=0
  run_isolated "$t7b_home" "$BASH" "$SELF" --mode agy-plugin --uninstall --purge >/dev/null 2>&1 || t7_ok=0
  [[ ! -e "$t7b_home/.gemini/config/agents.json" ]] || { t7_ok=0; echo "purge failed to remove seeded agents.json" >&2; }
  [[ -f "$t7b_home/.gemini/config/routing.json" ]] || { t7_ok=0; echo "purge deleted pre-existing routing.json (case B)" >&2; }
  [[ ! -e "$t7b_home/.gemini/config/skills/fleet/SKILL.md" ]] || { t7_ok=0; echo "uninstall did not remove seeded skill" >&2; }
  if [[ "$t7_ok" -eq 1 ]]; then
    ok "Test 7 (Fix 2): --purge removes only seeded configs and preserves pre-existing configs/dirs"
  else
    fail "Test 7 (Fix 2): --purge seeded-only tracking failed"
  fi

  # --- Test 8 (Fix 3): strict CLI flag parsing ---
  local t8_ok=1 t8_cwd="$root/t8" t8_home
  t8_home="$t8_cwd/home"
  mkdir -p "$t8_home"
  local bad_args=(
    "--config-dir="
    "--data-dir="
    "--bin-dir="
    "--mode="
    "--config-dir"
    "--data-dir"
    "--mode"
    "--config-dir --dry-run"
    "--bin-dir --force"
    "--data-dir --uninstall"
  )
  local spec
  for spec in "${bad_args[@]}"; do
    # Split intentional two-word test specs on space.
    if [[ "$spec" == *" "* ]]; then
      run_rc rc "$t8_home" "$BASH" "$SELF" ${spec%% *} ${spec#* }
    else
      run_rc rc "$t8_home" "$BASH" "$SELF" "$spec"
    fi
    [[ "$rc" -eq 2 ]] || { t8_ok=0; echo "expected rc=2 for [$spec], got $rc" >&2; }
  done
  # Confirm '--config-dir --dry-run' did not create a literal --dry-run directory.
  [[ ! -e "$root/--dry-run" && ! -e "$t8_cwd/--dry-run" && ! -e "--dry-run" ]] || t8_ok=0
  if [[ "$t8_ok" -eq 1 ]]; then
    ok "Test 8 (Fix 3): strict flag parsing rejects empty/missing/swallowed flag values with exit 2"
  else
    fail "Test 8 (Fix 3): strict CLI flag parsing failed"
  fi

  # --- Test 9 (Fix 4): unmanaged CLI executable & SKILL.md need --force ---
  local t9_ok=1
  local t9_home cli
  for cli in yf aw; do
    t9_home="$root/t9-$cli/home"
    mkdir -p "$t9_home/.local/bin"
    printf '#!/bin/sh\necho original-user-binary\n' > "$t9_home/.local/bin/$cli"
    chmod +x "$t9_home/.local/bin/$cli"
    run_rc rc "$t9_home" "$BASH" "$SELF" --mode standalone
    [[ "$rc" -eq 2 ]] || { t9_ok=0; echo "expected rc=2 for unmanaged bin/$cli, got $rc" >&2; }
    grep -q "original-user-binary" "$t9_home/.local/bin/$cli" || { t9_ok=0; echo "unmanaged bin/$cli was overwritten without --force" >&2; }
    [[ ! -e "$t9_home/.local/share/yieldfleet" ]] || { t9_ok=0; echo "CLI conflict mutated runtime before rejection" >&2; }
    run_rc rc "$t9_home" "$BASH" "$SELF" --mode standalone --dry-run --force
    [[ "$rc" -eq 0 && ! -L "$t9_home/.local/bin/$cli" ]] || { t9_ok=0; echo "forced dry-run modified bin/$cli or failed" >&2; }
    run_rc rc "$t9_home" "$BASH" "$SELF" --mode standalone --force
    [[ "$rc" -eq 0 ]] || { t9_ok=0; echo "--force failed to replace unmanaged bin/$cli (rc=$rc)" >&2; }
    [[ -L "$t9_home/.local/bin/$cli" ]] || { t9_ok=0; echo "bin/$cli is not a symlink after --force" >&2; }
  done

  local t9b_home="$root/t9b/home" t9b_skill
  mkdir -p "$t9b_home/.gemini/config/skills/fleet"
  t9b_skill="$t9b_home/.gemini/config/skills/fleet/SKILL.md"
  printf 'CUSTOM USER SKILL - DO NOT OVERWRITE\n' > "$t9b_skill"
  run_rc rc "$t9b_home" "$BASH" "$SELF" --mode agy-plugin
  [[ "$rc" -eq 2 ]] || { t9_ok=0; echo "expected rc=2 for unmanaged SKILL.md, got $rc" >&2; }
  grep -q "CUSTOM USER SKILL - DO NOT OVERWRITE" "$t9b_skill" || { t9_ok=0; echo "unmanaged SKILL.md overwritten without --force" >&2; }
  run_rc rc "$t9b_home" "$BASH" "$SELF" --mode agy-plugin --force
  [[ "$rc" -eq 0 ]] || { t9_ok=0; echo "--force failed to replace unmanaged SKILL.md (rc=$rc)" >&2; }
  cmp -s "$SRC/skill-templates/fleet/SKILL.md" "$t9b_skill" || { t9_ok=0; echo "SKILL.md content mismatch after --force" >&2; }
  # Re-install without --force must now succeed because SKILL.md is recorded as managed.
  run_rc rc "$t9b_home" "$BASH" "$SELF" --mode agy-plugin
  [[ "$rc" -eq 0 ]] || { t9_ok=0; echo "managed SKILL.md re-install failed without --force (rc=$rc)" >&2; }
  if [[ "$t9_ok" -eq 1 ]]; then
    ok "Test 9 (Fix 4): unmanaged yf, aw and SKILL.md require --force; dry-run preserves executables"
  else
    fail "Test 9 (Fix 4): unmanaged CLI/skill protection failed"
  fi

  # --- Test 10 (Fix 5): relative --data-dir yields absolute working symlink ---
  local t10_root="$root/t10" t10_home="$root/t10/home" t10_cwd="$root/t10/work"
  mkdir -p "$t10_home" "$t10_cwd"
  if (cd "$t10_cwd" && run_isolated "$t10_home" "$BASH" "$SELF" --mode standalone --data-dir rel-data --bin-dir "$t10_root/bin" --config-dir "$t10_root/cfg" >/dev/null 2>&1); then rc=0; else rc=$?; fi
  local t10_ok=1 link_target
  [[ "$rc" -eq 0 ]] || { t10_ok=0; echo "relative --data-dir install failed (rc=$rc)" >&2; }
  for cli in yf aw; do
    link_target="$(readlink "$t10_root/bin/$cli" 2>/dev/null || true)"
    if [[ "$link_target" != /* ]] || ! paths_same "$link_target" "$t10_cwd/rel-data/bin/aw"; then
      t10_ok=0
      echo "$cli symlink target '$link_target' is not canonical absolute path" >&2
    fi
    if ! run_isolated "$t10_home" "$t10_root/bin/$cli" list >/dev/null 2>&1; then
      t10_ok=0
      echo "relative --data-dir symlinked CLI did not run ($cli list failed)" >&2
    fi
  done
  if [[ "$t10_ok" -eq 1 ]]; then
    ok "Test 10 (Fix 5): relative --data-dir creates working absolute symlink to CLI"
  else
    fail "Test 10 (Fix 5): absolute symlink target check failed"
  fi

  # --- Test 11: explicit empty compatibility alias leaves an existing aw alone ---
  local t11_home="$root/t11/home" t11_ok=1
  mkdir -p "$t11_home/.local/bin"
  printf '#!/bin/sh\necho original-user-alias\n' > "$t11_home/.local/bin/aw"
  chmod +x "$t11_home/.local/bin/aw"
  run_rc rc "$t11_home" env FLEET_CLI_COMPAT_ALIAS= "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 && -L "$t11_home/.local/bin/yf" && ! -L "$t11_home/.local/bin/aw" ]] || t11_ok=0
  if ! "$PYTHON_BIN" - "$t11_home/.local/share/yieldfleet/$MARKER_NAME" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as fh:
    data = json.load(fh)
assert data["cli_alias_path"] is None
assert data["cli_alias_installed"] is False
PY
  then
    t11_ok=0
  fi
  run_rc rc "$t11_home" env FLEET_CLI_COMPAT_ALIAS= "$BASH" "$SELF" --mode standalone --uninstall
  [[ "$rc" -eq 0 && ! -e "$t11_home/.local/bin/yf" && ! -L "$t11_home/.local/bin/yf" ]] || t11_ok=0
  grep -q original-user-alias "$t11_home/.local/bin/aw" || t11_ok=0
  if [[ "$t11_ok" -eq 1 ]]; then
    ok "Test 11: empty FLEET_CLI_COMPAT_ALIAS opts out and preserves unmanaged aw"
  else
    fail "Test 11: empty compatibility alias opt-out failed"
  fi

  # --- Test 12: uninstall never deletes replaced CLI files or foreign symlinks ---
  local t12_home="$root/t12/home" t12_ok=1
  mkdir -p "$t12_home"
  run_rc rc "$t12_home" "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 ]] || t12_ok=0
  rm -f "$t12_home/.local/bin/yf" "$t12_home/.local/bin/aw"
  printf '#!/bin/sh\necho user-replacement\n' > "$t12_home/.local/bin/yf"
  printf '#!/bin/sh\necho foreign-alias\n' > "$root/t12/foreign"
  ln -s "$root/t12/foreign" "$t12_home/.local/bin/aw"
  run_rc rc "$t12_home" "$BASH" "$SELF" --mode standalone --uninstall
  [[ "$rc" -eq 0 && ! -d "$t12_home/.local/share/yieldfleet" ]] || t12_ok=0
  grep -q user-replacement "$t12_home/.local/bin/yf" || t12_ok=0
  [[ "$(readlink "$t12_home/.local/bin/aw")" == "$root/t12/foreign" ]] || t12_ok=0
  if [[ "$t12_ok" -eq 1 ]]; then
    ok "Test 12: uninstall preserves unmanaged primary file and foreign alias symlink"
  else
    fail "Test 12: uninstall removed an unmanaged CLI path"
  fi

  # --- Test 13: recorded custom CLI paths survive changed branding on uninstall ---
  local t13_home="$root/t13/home" t13_ok=1
  mkdir -p "$t13_home"
  run_rc rc "$t13_home" env FLEET_CLI_NAME=custom-yf FLEET_CLI_COMPAT_ALIAS=custom-aw "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 && -L "$t13_home/.local/bin/custom-yf" && -L "$t13_home/.local/bin/custom-aw" ]] || t13_ok=0
  dry_output="$(run_isolated "$t13_home" env FLEET_CLI_COMPAT_ALIAS= "$BASH" "$SELF" --mode standalone --uninstall --dry-run)"
  [[ "$dry_output" == *"DRY-RUN: rm -f $t13_home/.local/bin/custom-yf"* ]] || t13_ok=0
  [[ "$dry_output" == *"DRY-RUN: rm -f $t13_home/.local/bin/custom-aw"* ]] || t13_ok=0
  [[ -L "$t13_home/.local/bin/custom-yf" && -L "$t13_home/.local/bin/custom-aw" ]] || t13_ok=0
  run_rc rc "$t13_home" env FLEET_CLI_COMPAT_ALIAS= "$BASH" "$SELF" --mode standalone --uninstall
  [[ "$rc" -eq 0 && ! -L "$t13_home/.local/bin/custom-yf" && ! -L "$t13_home/.local/bin/custom-aw" ]] || t13_ok=0
  if [[ "$t13_ok" -eq 1 ]]; then
    ok "Test 13: ownership marker tracks custom CLI paths for dry-run and uninstall"
  else
    fail "Test 13: recorded custom CLI cleanup failed"
  fi

  # --- Test 14: alias equal to primary installs one link, XDG/app overrides work ---
  local t14_home="$root/t14/home" t14_ok=1 config_file
  mkdir -p "$t14_home"
  run_rc rc "$t14_home" env FLEET_APP_NAME=custom-fleet FLEET_CLI_COMPAT_ALIAS=yf \
    XDG_DATA_HOME="$t14_home/data" XDG_CONFIG_HOME="$t14_home/config" "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 && -L "$t14_home/.local/bin/yf" ]] || t14_ok=0
  [[ ! -e "$t14_home/.local/bin/aw" && ! -L "$t14_home/.local/bin/aw" ]] || t14_ok=0
  [[ -f "$t14_home/config/custom-fleet/agents.json" && -d "$t14_home/data/custom-fleet" ]] || t14_ok=0
  config_file="$t14_home/config/custom-fleet/agents.json"
  "$PYTHON_BIN" - "$config_file" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as stream:
    data = json.load(stream)
data["installer_regression_marker"] = "custom-app-config"
with open(sys.argv[1], "w", encoding="utf-8") as stream:
    json.dump(data, stream)
PY
  run_isolated "$t14_home" "$t14_home/.local/bin/yf" list --json \
    | "$PYTHON_BIN" -c 'import json,sys; assert json.load(sys.stdin)["installer_regression_marker"] == "custom-app-config"' || t14_ok=0
  "$PYTHON_BIN" - "$t14_home/data/custom-fleet/$MARKER_NAME" "$t14_home/config/custom-fleet" <<'PY' || t14_ok=0
import json, sys
with open(sys.argv[1], encoding="utf-8") as stream:
    assert json.load(stream)["config_dir"] == sys.argv[2]
PY
  run_rc rc "$t14_home" env FLEET_APP_NAME=custom-fleet FLEET_CLI_COMPAT_ALIAS=yf \
    XDG_DATA_HOME="$t14_home/data" XDG_CONFIG_HOME="$t14_home/config" "$BASH" "$SELF" --mode standalone \
    --config-dir "$t14_home/explicit-config"
  [[ "$rc" -eq 0 ]] || t14_ok=0
  "$PYTHON_BIN" - "$t14_home/explicit-config/agents.json" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as stream:
    data = json.load(stream)
data["installer_regression_marker"] = "explicit-config"
with open(sys.argv[1], "w", encoding="utf-8") as stream:
    json.dump(data, stream)
PY
  run_isolated "$t14_home" "$t14_home/.local/bin/yf" list --json \
    | "$PYTHON_BIN" -c 'import json,sys; assert json.load(sys.stdin)["installer_regression_marker"] == "explicit-config"' || t14_ok=0
  run_isolated "$t14_home" env AGY_FLEET_DATA="$t14_home/config/custom-fleet" "$t14_home/.local/bin/yf" list --json \
    | "$PYTHON_BIN" -c 'import json,sys; assert json.load(sys.stdin)["installer_regression_marker"] == "custom-app-config"' || t14_ok=0
  run_rc rc "$t14_home" env FLEET_APP_NAME=custom-fleet FLEET_CLI_COMPAT_ALIAS=yf \
    XDG_DATA_HOME="$t14_home/data" XDG_CONFIG_HOME="$t14_home/config" "$BASH" "$SELF" --mode standalone --uninstall --purge
  [[ "$rc" -eq 0 && ! -L "$t14_home/.local/bin/yf" && ! -e "$t14_home/data/custom-fleet" && ! -e "$t14_home/config/custom-fleet" ]] || t14_ok=0
  if [[ "$t14_ok" -eq 1 ]]; then
    ok "Test 14: duplicate alias skipped; custom app/config-dir works at runtime; explicit AGY_FLEET_DATA wins"
  else
    fail "Test 14: duplicate alias or branding/XDG overrides failed"
  fi

  # Registry fixtures must differ from bundled defaults so fallback cannot pass silently.
  make_registry_fixture() {
    "$PYTHON_BIN" - "$SRC/defaults/agents.example.json" "$1" "$2" <<'PY'
import json, os, sys
source, dest, marker = sys.argv[1:]
with open(source, encoding="utf-8") as fh:
    data = json.load(fh)
data["installer_regression_marker"] = marker
os.makedirs(os.path.dirname(dest), exist_ok=True)
with open(dest, "w", encoding="utf-8") as fh:
    json.dump(data, fh)
PY
  }

  # --- Test 15 (Round 1 #1): preserve legacy XDG config; explicit seeding still works ---
  local t15_ok=1 t15_home t15_xdg scenario legacy_sum output
  local t15_env=()
  for scenario in default custom-xdg; do
    t15_home="$root/t15-$scenario/home"
    t15_xdg="$t15_home/.config"
    t15_env=()
    if [[ "$scenario" == "custom-xdg" ]]; then
      t15_xdg="$root/t15-$scenario/xdg"
      t15_env=("XDG_CONFIG_HOME=$t15_xdg")
    fi
    make_registry_fixture "$t15_xdg/agy-fleet/agents.json" legacy-custom
    legacy_sum="$(cksum "$t15_xdg/agy-fleet/agents.json")"
    output="$(run_isolated "$t15_home" env ${t15_env[@]+"${t15_env[@]}"} "$BASH" "$SELF" --mode standalone --dry-run)"
    [[ "$output" == *"Preserved existing legacy XDG registry:"* && ! -e "$t15_home/.local" ]] || t15_ok=0
    run_rc rc "$t15_home" env ${t15_env[@]+"${t15_env[@]}"} "$BASH" "$SELF" --mode standalone
    [[ "$rc" -eq 0 && ! -e "$t15_xdg/yieldfleet/agents.json" && ! -L "$t15_xdg/yieldfleet/agents.json" ]] || t15_ok=0
    run_isolated "$t15_home" env ${t15_env[@]+"${t15_env[@]}"} "$t15_home/.local/bin/yf" list --json \
      | "$PYTHON_BIN" -c 'import json,sys; assert json.load(sys.stdin).get("installer_regression_marker") == "legacy-custom"' || t15_ok=0

    make_registry_fixture "$t15_xdg/yieldfleet/agents.json" modern-custom
    run_rc rc "$t15_home" env ${t15_env[@]+"${t15_env[@]}"} "$BASH" "$SELF" --mode standalone
    [[ "$rc" -eq 0 ]] || t15_ok=0
    grep -q modern-custom "$t15_xdg/yieldfleet/agents.json" || t15_ok=0
    rm -f "$t15_xdg/yieldfleet/agents.json"
    run_rc rc "$t15_home" env ${t15_env[@]+"${t15_env[@]}"} "$BASH" "$SELF" --mode standalone --config-dir "$t15_xdg/yieldfleet"
    [[ "$rc" -eq 0 ]] || t15_ok=0
    cmp -s "$SRC/defaults/agents.example.json" "$t15_xdg/yieldfleet/agents.json" || t15_ok=0
    if [[ "$scenario" == "default" ]]; then
      rm -f "$t15_xdg/yieldfleet/agents.json"
    else
      make_registry_fixture "$t15_xdg/yieldfleet/agents.json" force-overwrite
    fi
    run_rc rc "$t15_home" env ${t15_env[@]+"${t15_env[@]}"} "$BASH" "$SELF" --mode standalone --force
    [[ "$rc" -eq 0 ]] || t15_ok=0
    cmp -s "$SRC/defaults/agents.example.json" "$t15_xdg/yieldfleet/agents.json" || t15_ok=0
    run_rc rc "$t15_home" env ${t15_env[@]+"${t15_env[@]}"} "$BASH" "$SELF" --mode standalone --uninstall --purge
    [[ "$rc" -eq 0 && ! -e "$t15_xdg/yieldfleet/agents.json" ]] || t15_ok=0
    [[ "$(cksum "$t15_xdg/agy-fleet/agents.json")" == "$legacy_sum" ]] || t15_ok=0
  done
  if [[ "$t15_ok" -eq 1 ]]; then
    ok "Test 15 (Round 1 #1): legacy HOME/XDG registries preserved; dry-run, existing config, explicit config and force covered"
  else
    fail "Test 15 (Round 1 #1): legacy XDG preservation or explicit seeding failed"
  fi

  # --- Test 16 (Round 1 #2): real CLI directories are never replaceable ---
  local t16_ok=1 t16_home occupancy
  for cli in yf aw; do
    for occupancy in empty populated; do
      t16_home="$root/t16-$cli-$occupancy/home"
      mkdir -p "$t16_home/.local/bin/$cli"
      if [[ "$occupancy" == "populated" ]]; then
        echo keep-directory-content > "$t16_home/.local/bin/$cli/user-file"
      fi
      if output="$(run_isolated "$t16_home" "$BASH" "$SELF" --mode standalone --force 2>&1)"; then rc=0; else rc=$?; fi
      [[ "$rc" -eq 2 && "$output" == *"refusing to replace CLI directory"* ]] || t16_ok=0
      run_rc rc "$t16_home" "$BASH" "$SELF" --mode standalone --force --dry-run
      [[ "$rc" -eq 2 && -d "$t16_home/.local/bin/$cli" && ! -L "$t16_home/.local/bin/$cli/aw" ]] || t16_ok=0
      [[ ! -e "$t16_home/.local/share" ]] || t16_ok=0
      if [[ "$occupancy" == "populated" ]]; then
        grep -q keep-directory-content "$t16_home/.local/bin/$cli/user-file" || t16_ok=0
      fi
    done
  done
  if [[ "$t16_ok" -eq 1 ]]; then
    ok "Test 16 (Round 1 #2): --force and dry-run reject empty/populated yf and aw directories before mutation"
  else
    fail "Test 16 (Round 1 #2): CLI directory protection failed"
  fi

  # --- Test 17 (Round 1 #3): opt-out and renaming reconcile old ownership paths ---
  local t17_home="$root/t17/home" t17_ok=1 marker_sum
  mkdir -p "$t17_home"
  run_rc rc "$t17_home" "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 ]] || t17_ok=0
  marker_sum="$(cksum "$t17_home/.local/share/yieldfleet/$MARKER_NAME")"
  dry_output="$(run_isolated "$t17_home" env FLEET_CLI_COMPAT_ALIAS= "$BASH" "$SELF" --mode standalone --dry-run)"
  [[ "$dry_output" == *"DRY-RUN: rm -f $t17_home/.local/bin/aw"* && -L "$t17_home/.local/bin/aw" ]] || t17_ok=0
  [[ "$(cksum "$t17_home/.local/share/yieldfleet/$MARKER_NAME")" == "$marker_sum" ]] || t17_ok=0
  run_rc rc "$t17_home" env FLEET_CLI_COMPAT_ALIAS= "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 && -L "$t17_home/.local/bin/yf" && ! -e "$t17_home/.local/bin/aw" && ! -L "$t17_home/.local/bin/aw" ]] || t17_ok=0
  run_isolated "$t17_home" "$t17_home/.local/bin/yf" list >/dev/null 2>&1 || t17_ok=0
  run_rc rc "$t17_home" env FLEET_CLI_NAME=renamed-yf FLEET_CLI_COMPAT_ALIAS=renamed-aw "$BASH" "$SELF" --mode standalone --bin-dir "$t17_home/new-bin"
  [[ "$rc" -eq 0 && ! -e "$t17_home/.local/bin/yf" && ! -L "$t17_home/.local/bin/yf" ]] || t17_ok=0
  [[ -L "$t17_home/new-bin/renamed-yf" && -L "$t17_home/new-bin/renamed-aw" ]] || t17_ok=0
  run_isolated "$t17_home" "$t17_home/new-bin/renamed-yf" list >/dev/null 2>&1 || t17_ok=0
  run_rc rc "$t17_home" env FLEET_CLI_NAME=renamed-yf FLEET_CLI_COMPAT_ALIAS=final-aw "$BASH" "$SELF" --mode standalone --bin-dir "$t17_home/new-bin"
  [[ "$rc" -eq 0 && ! -e "$t17_home/new-bin/renamed-aw" && ! -L "$t17_home/new-bin/renamed-aw" && -L "$t17_home/new-bin/final-aw" ]] || t17_ok=0
  run_rc rc "$t17_home" "$BASH" "$SELF" --mode standalone --uninstall
  [[ "$rc" -eq 0 && ! -L "$t17_home/new-bin/renamed-yf" && ! -L "$t17_home/new-bin/final-aw" ]] || t17_ok=0
  if [[ "$t17_ok" -eq 1 ]]; then
    ok "Test 17 (Round 1 #3): dry-run opt-out is inert; reinstall removes old alias and renamed/moved launchers"
  else
    fail "Test 17 (Round 1 #3): launcher reconciliation failed"
  fi

  # --- Test 18 (Round 1 #3): old marker paths replaced by user files stay untouched ---
  local t18_home="$root/t18/home" t18_ok=1
  mkdir -p "$t18_home"
  run_rc rc "$t18_home" "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 ]] || t18_ok=0
  rm -f "$t18_home/.local/bin/yf" "$t18_home/.local/bin/aw"
  printf '#!/bin/sh\necho keep-user-launcher\n' > "$t18_home/.local/bin/yf"
  ln -s "$SRC/bin/aw" "$t18_home/.local/bin/aw"
  run_rc rc "$t18_home" env FLEET_CLI_NAME=new-yf FLEET_CLI_COMPAT_ALIAS=new-aw "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 && -L "$t18_home/.local/bin/new-yf" && -L "$t18_home/.local/bin/new-aw" ]] || t18_ok=0
  grep -q keep-user-launcher "$t18_home/.local/bin/yf" || t18_ok=0
  [[ "$(readlink "$t18_home/.local/bin/aw")" == "$SRC/bin/aw" ]] || t18_ok=0
  if [[ "$t18_ok" -eq 1 ]]; then
    ok "Test 18 (Round 1 #3): reconciliation preserves user files and launchers pointing at the source checkout"
  else
    fail "Test 18 (Round 1 #3): reconciliation removed an unowned launcher"
  fi

  # --- Test 19 (Round 1 #4): active self-target plugin survives standalone uninstall ---
  local t19_home="$root/t19/home" t19_plugin t19_ok=1
  t19_plugin="$t19_home/.gemini/config/plugins/agy-fleet"
  mkdir -p "$t19_home"
  run_rc rc "$t19_home" "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 ]] || t19_ok=0
  mkdir -p "$(dirname "$t19_plugin")"
  cp -R "$t19_home/.local/share/yieldfleet" "$t19_plugin"
  rm -f "$t19_plugin/$MARKER_NAME"
  run_rc rc "$t19_home" "$BASH" "$t19_plugin/install.sh" --mode agy-plugin --force
  [[ "$rc" -eq 0 ]] || t19_ok=0
  dry_output="$(run_isolated "$t19_home" "$BASH" "$t19_plugin/install.sh" --mode standalone --uninstall --dry-run)"
  [[ "$dry_output" != *"Removed CLI symlink:"* && -d "$t19_home/.local/share/yieldfleet" ]] || t19_ok=0
  run_rc rc "$t19_home" "$BASH" "$t19_plugin/install.sh" --mode standalone --uninstall
  [[ "$rc" -eq 0 && ! -e "$t19_home/.local/share/yieldfleet" ]] || t19_ok=0
  for cli in yf aw; do
    [[ "$(readlink "$t19_home/.local/bin/$cli")" == "$t19_plugin/bin/aw" && -x "$t19_home/.local/bin/$cli" ]] || t19_ok=0
    run_isolated "$t19_home" "$t19_home/.local/bin/$cli" list >/dev/null 2>&1 || t19_ok=0
  done
  run_rc rc "$t19_home" "$BASH" "$t19_plugin/install.sh" --mode agy-plugin --uninstall
  [[ "$rc" -eq 0 && -f "$t19_plugin/install.sh" && ! -L "$t19_home/.local/bin/yf" && ! -L "$t19_home/.local/bin/aw" ]] || t19_ok=0
  if [[ "$t19_ok" -eq 1 ]]; then
    ok "Test 19 (Round 1 #4): standalone uninstall preserves active plugin launchers; self-target uninstall still works"
  else
    fail "Test 19 (Round 1 #4): selected-runtime uninstall isolation failed"
  fi

  # --- Test 20 (Round 1 #4): recorded ownership takes priority over default names ---
  local t20_home="$root/t20/home" t20_ok=1
  mkdir -p "$t20_home"
  run_rc rc "$t20_home" env FLEET_CLI_NAME=owned-yf FLEET_CLI_COMPAT_ALIAS=owned-aw "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 ]] || t20_ok=0
  for cli in yf aw; do
    ln -s "$t20_home/.local/share/yieldfleet/bin/aw" "$t20_home/.local/bin/$cli"
  done
  run_rc rc "$t20_home" "$BASH" "$SELF" --mode standalone --uninstall
  [[ "$rc" -eq 0 && ! -L "$t20_home/.local/bin/owned-yf" && ! -L "$t20_home/.local/bin/owned-aw" ]] || t20_ok=0
  [[ -L "$t20_home/.local/bin/yf" && -L "$t20_home/.local/bin/aw" ]] || t20_ok=0
  if [[ "$t20_ok" -eq 1 ]]; then
    ok "Test 20 (Round 1 #4): marker-owned custom paths removed without sweeping unrecorded default paths"
  else
    fail "Test 20 (Round 1 #4): uninstall ignored recorded launcher ownership"
  fi

  # --- Test 21 (Round 1 #4): markerless legacy links match only the selected target ---
  local t21_home="$root/t21/home" t21_ok=1
  mkdir -p "$t21_home/.local/bin"
  ln -s "$t21_home/.local/share/yieldfleet/bin/aw" "$t21_home/.local/bin/yf"
  ln -s "$SRC/bin/aw" "$t21_home/.local/bin/aw"
  run_rc rc "$t21_home" "$BASH" "$SELF" --mode standalone --uninstall
  [[ "$rc" -eq 0 && ! -L "$t21_home/.local/bin/yf" ]] || t21_ok=0
  [[ "$(readlink "$t21_home/.local/bin/aw")" == "$SRC/bin/aw" ]] || t21_ok=0
  if [[ "$t21_ok" -eq 1 ]]; then
    ok "Test 21 (Round 1 #4): markerless cleanup removes selected-runtime legacy links only"
  else
    fail "Test 21 (Round 1 #4): markerless selected-runtime cleanup failed"
  fi

  # --- Test 22 (Round 1 #4): old markers without launcher records never sweep defaults ---
  local t22_home="$root/t22/home" t22_ok=1
  mkdir -p "$t22_home/.local/share/yieldfleet" "$t22_home/.local/bin"
  printf '{"seeded_configs":[]}\n' > "$t22_home/.local/share/yieldfleet/$MARKER_NAME"
  ln -s "$SRC/bin/aw" "$t22_home/.local/bin/yf"
  ln -s "$SRC/bin/aw" "$t22_home/.local/bin/aw"
  run_rc rc "$t22_home" "$BASH" "$SELF" --mode standalone --uninstall
  [[ "$rc" -eq 0 && ! -e "$t22_home/.local/share/yieldfleet" ]] || t22_ok=0
  [[ -L "$t22_home/.local/bin/yf" && -L "$t22_home/.local/bin/aw" ]] || t22_ok=0
  if [[ "$t22_ok" -eq 1 ]]; then
    ok "Test 22 (Round 1 #4): old markers with no launcher records keep active checkout links; empty arrays are Bash 3.2 safe"
  else
    fail "Test 22 (Round 1 #4): unrecorded launchers were swept or empty-array uninstall failed"
  fi

  # --- Test 23: --force preserves a backup before replacing a custom registry ---
  local t23_home="$root/t23/home" t23_ok=1
  mkdir -p "$t23_home/.config/yieldfleet"
  printf '{"user_custom_config":true}\n' > "$t23_home/.config/yieldfleet/agents.json"
  run_rc rc "$t23_home" "$BASH" "$SELF" --mode standalone --force
  [[ "$rc" -eq 0 ]] || t23_ok=0
  cmp -s "$SRC/defaults/agents.example.json" "$t23_home/.config/yieldfleet/agents.json" || t23_ok=0
  "$PYTHON_BIN" - "$t23_home/.config/yieldfleet" <<'PY' || t23_ok=0
import json, pathlib, sys
backups = list(pathlib.Path(sys.argv[1]).glob("agents.json.bak.*"))
assert len(backups) == 1
assert json.loads(backups[0].read_text()) == {"user_custom_config": True}
PY
  if [[ "$t23_ok" -eq 1 ]]; then
    ok "Test 23: --force backs up an existing registry before overwriting"
  else
    fail "Test 23: --force backup missing or incorrect"
  fi

  # --- Test 24: old branding launcher links migrate without --force ---
  local t24_home="$root/t24/home" t24_ok=1 old_runtime
  old_runtime="$t24_home/.local/share/agy-fleet"
  mkdir -p "$old_runtime/bin" "$t24_home/.local/bin"
  printf '{"app":"agy-fleet"}\n' > "$old_runtime/$MARKER_NAME"
  printf '#!/bin/sh\nexit 0\n' > "$old_runtime/bin/aw"
  for cli in yf aw; do
    ln -s "$old_runtime/bin/aw" "$t24_home/.local/bin/$cli"
  done
  run_rc rc "$t24_home" "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 && -f "$old_runtime/$MARKER_NAME" ]] || t24_ok=0
  for cli in yf aw; do
    [[ "$(readlink "$t24_home/.local/bin/$cli")" == "$t24_home/.local/share/yieldfleet/bin/aw" ]] || t24_ok=0
    run_isolated "$t24_home" "$t24_home/.local/bin/$cli" list --json >/dev/null 2>&1 || t24_ok=0
  done
  if [[ "$t24_ok" -eq 1 ]]; then
    ok "Test 24: managed old-brand symlinks upgrade smoothly without deleting the old runtime"
  else
    fail "Test 24: managed old-brand launcher upgrade failed"
  fi

  # --- Test 25: stop panel while the old runtime exists, before upgrade/uninstall ---
  local t25_home="$root/t25/home" t25_ok=1 t25_target
  t25_target="$t25_home/.local/share/yieldfleet"
  mkdir -p "$t25_home"
  run_rc rc "$t25_home" "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 ]] || t25_ok=0
  for spec in upgrade uninstall; do
    cat > "$t25_target/scripts/fleet-panel.py" <<'PY'
import os, pathlib, sys
assert sys.argv[1:] == ["stop", "--json"]
root = pathlib.Path(__file__).resolve().parents[1]
assert (root / ".agy-fleet-install.json").is_file()
assert (root / "panel-stop-sentinel").is_file()
with open(os.path.join(os.environ["HOME"], "panel-stop-events"), "a") as stream:
    stream.write("stopped\n")
PY
    touch "$t25_target/panel-stop-sentinel"
    if [[ "$spec" == "upgrade" ]]; then
      run_rc rc "$t25_home" "$BASH" "$SELF" --mode standalone
      [[ ! -e "$t25_target/panel-stop-sentinel" ]] || t25_ok=0
    else
      run_rc rc "$t25_home" "$BASH" "$SELF" --mode standalone --uninstall
      [[ ! -e "$t25_target" ]] || t25_ok=0
    fi
    [[ "$rc" -eq 0 ]] || t25_ok=0
  done
  [[ "$(wc -l < "$t25_home/panel-stop-events" | tr -d ' ')" == 2 ]] || t25_ok=0
  if [[ "$t25_ok" -eq 1 ]]; then
    ok "Test 25: upgrade and uninstall stop the daemon before replacing/removing its runtime"
  else
    fail "Test 25: panel shutdown ordering failed"
  fi

  # --- Test 26: unsupported Python fails before installation creates any paths ---
  local t26_home="$root/t26/home" t26_python="$root/t26/unsupported-python" t26_ok=1
  mkdir -p "$t26_home"
  printf '#!/bin/sh\nexit 1\n' > "$t26_python"
  chmod +x "$t26_python"
  if output="$(run_isolated "$t26_home" env AGY_FLEET_PYTHON="$t26_python" "$BASH" "$SELF" --mode standalone 2>&1)"; then rc=0; else rc=$?; fi
  [[ "$rc" -eq 2 && "$output" == *"Python 3.9+ required"* && ! -e "$t26_home/.local" ]] || t26_ok=0
  if [[ "$t26_ok" -eq 1 ]]; then
    ok "Test 26: Python 3.9+ preflight rejects unsupported interpreters before mutation"
  else
    fail "Test 26: Python version preflight failed"
  fi

  # --- Test 27: case-only launcher renames retain the new link on either filesystem ---
  local t27_home="$root/t27/home" t27_ok=1
  mkdir -p "$t27_home"
  run_rc rc "$t27_home" "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 ]] || t27_ok=0
  run_rc rc "$t27_home" env FLEET_CLI_NAME=YF "$BASH" "$SELF" --mode standalone
  [[ "$rc" -eq 0 && -L "$t27_home/.local/bin/YF" && -L "$t27_home/.local/bin/aw" ]] || t27_ok=0
  # Distinct symlinks to the same target must not count as the same entry.
  if cli_links_same "$t27_home/.local/bin/YF" "$t27_home/.local/bin/aw"; then
    t27_ok=0
  fi
  if [[ -L "$t27_home/.local/bin/yf" ]] \
    && ! cli_links_same "$t27_home/.local/bin/yf" "$t27_home/.local/bin/YF"; then
    t27_ok=0
  fi
  run_isolated "$t27_home" "$t27_home/.local/bin/YF" list --json >/dev/null 2>&1 || t27_ok=0
  if [[ "$t27_ok" -eq 1 ]]; then
    ok "Test 27 (Round 2): case-only launcher rename keeps the active symlink and distinct compatibility alias"
  else
    fail "Test 27 (Round 2): symlink identity reconciliation failed"
  fi

  log ""
  log "Self-test summary: $passes passed, $fails failures"
  [[ "$fails" -eq 0 ]]
}

if [[ "$SELF_TEST" -eq 1 ]]; then
  run_self_test
  exit $?
elif [[ "$UNINSTALL" -eq 1 ]]; then
  do_uninstall
else
  do_install
fi
