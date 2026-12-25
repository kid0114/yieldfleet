#!/usr/bin/env bash
set -euo pipefail

IMAGE="${FLEET_DOCKER_IMAGE:-python:3.11-slim}"
skip_pull=false

usage() {
  cat <<'USAGE'
Usage: test-clean-docker.sh [--image IMAGE] [--skip-pull] [--help]

Run offline clean-install and legacy-upgrade checks in a fresh Linux container.
The checkout is mounted read-only; no host home or cache is mounted.

  --image IMAGE  Container image (default: FLEET_DOCKER_IMAGE or python:3.11-slim)
  --skip-pull    Use an already-local image without pulling
  --help        Show this help
USAGE
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --image)
      if [[ $# -lt 2 || -z "${2:-}" || "${2:-}" == --* ]]; then
        echo 'test-clean-docker: --image requires an image name' >&2
        exit 2
      fi
      IMAGE="$2"
      shift 2
      ;;
    --skip-pull)
      skip_pull=true
      shift
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      printf 'test-clean-docker: unknown argument: %s\n' "$1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

PYTHON_BIN="${AGY_FLEET_PYTHON:-$(command -v python3 || echo /usr/bin/python3)}"
FLEET_ROOT="$("$PYTHON_BIN" -c 'import os,sys; print(os.path.dirname(os.path.dirname(os.path.realpath(sys.argv[1]))))' "${BASH_SOURCE[0]}")"

if ! command -v docker >/dev/null 2>&1; then
  echo 'test-clean-docker: docker is not installed or not on PATH' >&2
  exit 1
fi
if ! docker info >/dev/null 2>&1; then
  echo 'test-clean-docker: Docker daemon is unavailable; start Docker and check access' >&2
  exit 1
fi
if ! "$skip_pull"; then
  docker pull "$IMAGE"
fi

docker run --rm --pull=never --network=none \
  -v "$FLEET_ROOT:/src:ro" \
  -e HOME=/tmp/clean-home \
  -e PATH=/tmp/clean-home/.local/bin:/usr/local/bin:/usr/bin:/bin \
  "$IMAGE" bash -euo pipefail -c '
step="Linux, GNU mktemp, and fresh empty HOME"
trap "printf \"[FAIL] %s (line %s)\\n\" \"\$step\" \"\$LINENO\" >&2" ERR
passes=0
pass() { passes=$((passes + 1)); printf "[PASS] %s\n" "$step"; }
export PYTHONDONTWRITEBYTECODE=1

[[ "$(uname -s)" == Linux ]]
[[ "$(mktemp --version)" == *"GNU coreutils"* ]]
[[ "$HOME" == /tmp/clean-home ]]
[[ ! -e "$HOME" && ! -L "$HOME" ]]
mkdir -p "$HOME"
[[ -z "$(ls -A "$HOME")" ]]
pass

step="OSS hygiene gate"
python3 /src/scripts/check-oss-hygiene.py --root /src
pass

step="Clean standalone install"
/src/install.sh --mode standalone
pass

step="YieldFleet launchers and XDG registry, without .gemini"
[[ ! -e "$HOME/.gemini" && ! -L "$HOME/.gemini" ]]
[[ -L "$HOME/.local/bin/yf" && -x "$HOME/.local/bin/yf" ]]
[[ -L "$HOME/.local/bin/aw" && -x "$HOME/.local/bin/aw" ]]
[[ "$(readlink "$HOME/.local/bin/yf")" == "$HOME/.local/share/yieldfleet/bin/aw" ]]
[[ "$(readlink "$HOME/.local/bin/aw")" == "$HOME/.local/share/yieldfleet/bin/aw" ]]
[[ -f "$HOME/.config/yieldfleet/agents.json" ]]
pass

step="yf list reads the seeded YieldFleet XDG registry"
python3 -c "import json, os; from pathlib import Path; p = Path(os.environ[\"HOME\"]) / \".config/yieldfleet/agents.json\"; data = json.loads(p.read_text()); data[\"clean_install_registry_marker\"] = \"yieldfleet-seeded-registry\"; p.write_text(json.dumps(data))"
yf list --json | python3 -c "import json, os, sys; from pathlib import Path; actual = json.load(sys.stdin); seeded = json.loads((Path(os.environ[\"HOME\"]) / \".config/yieldfleet/agents.json\").read_text()); assert actual.get(\"clean_install_registry_marker\") == \"yieldfleet-seeded-registry\", \"yf list did not load the seeded YieldFleet registry\"; assert actual == seeded, \"yf list differs from the seeded YieldFleet registry\""
yf list
pass

step="aw list remains backward-compatible"
aw list
pass

step="yf plan routes project-coding offline"
yf plan --role project-coding
pass

step="yf discover degrades gracefully and emits valid JSON"
yf discover --json | python3 -m json.tool
pass

step="yf budget status uses only the XDG budget cache"
yf budget status
[[ -d "$HOME/.cache/agent-budget" ]]
[[ ! -e "$HOME/.gemini" && ! -L "$HOME/.gemini" ]]
python3 -c "import os; from pathlib import Path; cache = Path(os.environ[\"HOME\"]) / \".cache\"; assert sorted(p.name for p in cache.iterdir()) == [\"agent-budget\"], \"unexpected cache outside agent-budget\""
pass

step="Linux installer ownership and upgrade self-tests"
/src/install.sh --self-test
pass

step="Linux sandbox self-test and fail-closed guard"
/src/scripts/fleet-sandbox.sh --self-test
pass

step="Standalone uninstall preserves user config"
/src/install.sh --mode standalone --uninstall
[[ ! -e "$HOME/.local/bin/yf" && ! -L "$HOME/.local/bin/yf" ]]
[[ ! -e "$HOME/.local/bin/aw" && ! -L "$HOME/.local/bin/aw" ]]
[[ ! -e "$HOME/.local/share/yieldfleet" && ! -L "$HOME/.local/share/yieldfleet" ]]
[[ -f "$HOME/.config/yieldfleet/agents.json" ]]
pass

step="No .gemini created at any point"
[[ ! -e "$HOME/.gemini" && ! -L "$HOME/.gemini" ]]
pass

step="Isolated legacy XDG upgrade fixture"
export HOME=/tmp/upgrade-home
export PATH="$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin"
[[ ! -e "$HOME" && ! -L "$HOME" ]]
mkdir -p "$HOME/.config/agy-fleet"
python3 -c "import json, os; from pathlib import Path; data = json.loads(Path(\"/src/defaults/agents.example.json\").read_text()); data[\"upgrade_registry_marker\"] = \"legacy-yieldfleet-upgrade\"; (Path(os.environ[\"HOME\"]) / \".config/agy-fleet/agents.json\").write_text(json.dumps(data))"
legacy_sum="$(cksum "$HOME/.config/agy-fleet/agents.json")"
pass

step="Standalone upgrade preserves and reads customized legacy XDG registry"
/src/install.sh --mode standalone
[[ -L "$HOME/.local/bin/yf" && -x "$HOME/.local/bin/yf" ]]
[[ -L "$HOME/.local/bin/aw" && -x "$HOME/.local/bin/aw" ]]
[[ ! -e "$HOME/.config/yieldfleet/agents.json" && ! -L "$HOME/.config/yieldfleet/agents.json" ]]
[[ "$(cksum "$HOME/.config/agy-fleet/agents.json")" == "$legacy_sum" ]]
yf list --json | python3 -c "import json, os, sys; from pathlib import Path; actual = json.load(sys.stdin); legacy = json.loads((Path(os.environ[\"HOME\"]) / \".config/agy-fleet/agents.json\").read_text()); assert actual.get(\"upgrade_registry_marker\") == \"legacy-yieldfleet-upgrade\"; assert actual == legacy"
pass

step="Reinstall with compatibility opt-out reconciles aw and preserves yf"
FLEET_CLI_COMPAT_ALIAS="" /src/install.sh --mode standalone
[[ ! -e "$HOME/.local/bin/aw" && ! -L "$HOME/.local/bin/aw" ]]
[[ -L "$HOME/.local/bin/yf" && -x "$HOME/.local/bin/yf" ]]
[[ ! -e "$HOME/.config/yieldfleet/agents.json" && ! -L "$HOME/.config/yieldfleet/agents.json" ]]
yf list --json | python3 -c "import json, sys; assert json.load(sys.stdin).get(\"upgrade_registry_marker\") == \"legacy-yieldfleet-upgrade\""
python3 -c "import json, os; from pathlib import Path; marker = json.loads((Path(os.environ[\"HOME\"]) / \".local/share/yieldfleet/.agy-fleet-install.json\").read_text()); assert marker[\"cli_alias_path\"] is None; assert marker[\"cli_alias_installed\"] is False"
pass

step="Upgrade uninstall leaves no launcher symlinks and preserves legacy config"
/src/install.sh --mode standalone --uninstall
[[ ! -e "$HOME/.local/bin/yf" && ! -L "$HOME/.local/bin/yf" ]]
[[ ! -e "$HOME/.local/bin/aw" && ! -L "$HOME/.local/bin/aw" ]]
[[ ! -e "$HOME/.local/share/yieldfleet" && ! -L "$HOME/.local/share/yieldfleet" ]]
[[ "$(cksum "$HOME/.config/agy-fleet/agents.json")" == "$legacy_sum" ]]
[[ ! -e "$HOME/.gemini" && ! -L "$HOME/.gemini" ]]
python3 -c "import os; from pathlib import Path; assert not any(p.is_symlink() for p in (Path(os.environ[\"HOME\"]) / \".local/bin\").iterdir()), \"launcher symlinks remain after upgrade uninstall\""
pass
printf "Docker acceptance summary: %s passed, 0 failures\n" "$passes"
'
