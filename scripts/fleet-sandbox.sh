#!/usr/bin/env bash
# Environment isolation for trusted fleet tests, not an OS security boundary.
# Explicit absolute writes by the command require an external OS sandbox.
set -euo pipefail

PYTHON_BIN="${AGY_FLEET_PYTHON:-$(command -v python3 || echo /usr/bin/python3)}"
FLEET_ROOT="$("$PYTHON_BIN" -c 'import os,sys; print(os.path.dirname(os.path.dirname(os.path.realpath(sys.argv[1]))))' "${BASH_SOURCE[0]}")"
SELF="$FLEET_ROOT/scripts/fleet-sandbox.sh"
ORIGINAL_HOME="${HOME:?fleet-sandbox: HOME must be set}"

usage() {
  echo 'Usage: fleet-sandbox.sh [--dir DIR] [--keep] [--self-test] -- <command...>'
}

# Check before mkdir, seeding, exports or command execution. realpath catches
# symlinked ancestors as well as existing symlinked config files/directories.
guard_paths() {
  "$PYTHON_BIN" - "$ORIGINAL_HOME" "$@" <<'PY'
import os
import stat
import sys

home = os.path.realpath(sys.argv[1])
protected = [os.path.realpath(os.path.join(home, suffix))
             for suffix in ('.cache/agent-budget', '.gemini')]
# Also retain lexical roots if an existing protected directory is a symlink.
protected += [os.path.join(home, suffix) for suffix in ('.cache/agent-budget', '.gemini')]


def inside(path, parent):
    return os.path.commonpath((path, parent)) == parent


def reject(message):
    print('fleet-sandbox: unsafe path: ' + message, file=sys.stderr)
    raise SystemExit(2)


paths = [os.path.realpath(path) for path in sys.argv[2:]]
for path in paths:
    if path == home or any(inside(path, parent) for parent in protected):
        reject(path + ' resolves to HOME or a protected fleet directory')
root = paths[0]
if inside(home, root) or any(inside(parent, root) for parent in protected):
    reject(root + ' contains HOME or a protected fleet directory')
for path in paths[1:]:
    if not inside(path, root):
        reject(path + ' escapes the sandbox')
# Existing directory contents must not smuggle an escape into a later write.
# Do not follow directory symlinks while inspecting the tree.
if os.path.isdir(root):
    for directory, dirs, files in os.walk(root, followlinks=False):
        for name in dirs + files:
            path = os.path.join(directory, name)
            resolved = os.path.realpath(path)
            if not inside(resolved, root):
                reject(path + ' is a symlink escape')
            info = os.lstat(path)
            if stat.S_ISREG(info.st_mode) and info.st_nlink > 1:
                reject(path + ' is a multiply-linked file')
PY
}

run_self_test() {
  guard_paths "${AGY_SCRATCH:-${TMPDIR:-/tmp}}/agy-fleet-self-test"
  "$PYTHON_BIN" - "$SELF" "$FLEET_ROOT" <<'PY'
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

runner, fleet = sys.argv[1:]
results = []


def record(name, passed):
    results.append(passed)
    print(f"[{'PASS' if passed else 'FAIL'}] {name}")


with tempfile.TemporaryDirectory(prefix='agy-fleet-self-test-', dir=os.environ.get('AGY_SCRATCH')) as temporary:
    base = Path(temporary).resolve()
    # A synthetic HOME makes every accidental legacy write observable without
    # ever putting the user's real credentials or budget state at risk.
    home = base / 'original-home'
    budget = home / '.cache' / 'agent-budget'
    gemini = home / '.gemini'
    for path in (budget, gemini):
        path.mkdir(parents=True)
        (path / 'sentinel').write_text('untouched', encoding='utf-8')
    env = dict(os.environ, HOME=str(home), TMPDIR=str(base), PYTHONDONTWRITEBYTECODE='1')

    def snapshot(root):
        return [(str(path.relative_to(root)), path.lstat().st_mode,
                 path.lstat().st_size, path.lstat().st_mtime_ns,
                 path.read_bytes() if path.is_file() else None)
                for path in [root, *sorted(root.rglob('*'))]]

    before = (snapshot(budget), snapshot(gemini))

    def run(*args):
        return subprocess.run([runner, *map(str, args)], env=env, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=15)

    sandbox = base / 'sandbox'
    listed = run('--dir', sandbox, '--', 'aw', 'list', '--json')
    expected = json.loads((Path(fleet) / 'defaults' / 'agents.example.json').read_text())
    try:
        listed_agents = json.loads(listed.stdout)
    except json.JSONDecodeError:
        listed_agents = None
    record('sandboxed aw list uses example agents', listed.returncode == 0
           and listed_agents == expected
           and (sandbox / 'config' / 'agents.json').read_bytes()
           == (Path(fleet) / 'defaults' / 'agents.example.json').read_bytes())
    if listed.returncode:
        print(listed.stderr, file=sys.stderr)
    exported = run('--dir', sandbox, '--', sys.executable, '-c',
                   'import json,os; print(json.dumps(dict(os.environ)))')
    actual_env = json.loads(exported.stdout) if exported.returncode == 0 else {}
    expected_env = {
        'AGY_BUDGET_DIR': 'budget', 'AGY_FLEET_DATA': 'config',
        'AGY_AGENTS_REGISTRY': 'config/agents.json',
        'AGY_ROUTING_CONFIG': 'config/routing.json',
        'AGY_PRICES_FILE': 'config/prices.json',
        'AGY_FLEET_CONFIG': 'config/english-gate.json',
        'XDG_CONFIG_HOME': 'xdg-config', 'XDG_CACHE_HOME': 'xdg-cache',
        'HOME': 'home', 'TMPDIR': 'tmp',
        'AGY_TAXONOMY_PROPOSALS': 'budget/taxonomy-proposals.json',
        'AGY_FLEET_PANEL_DIR': 'panel', 'AGY_NATIVE_STATE_DIR': 'native',
    }
    record('every exported write target is sandboxed',
           all(actual_env.get(key) == str(sandbox / relative) for key, relative in expected_env.items())
           and actual_env.get('PATH', '').startswith(str(Path(fleet) / 'bin') + os.pathsep))
    record('routing and prices are seeded from defaults',
           all((sandbox / 'config' / name).read_bytes() == (Path(fleet) / 'defaults' / name).read_bytes()
               for name in ('routing.json', 'prices.json')))
    record('legacy HOME trees have zero writes', before == (snapshot(budget), snapshot(gemini)))
    external = base / 'external-targets'
    preset_env = dict(env, AGY_TAXONOMY_PROPOSALS=str(external / 'proposals.json'),
                      AGY_FLEET_PANEL_DIR=str(external / 'panel'),
                      AGY_NATIVE_STATE_DIR=str(external / 'native'))
    preset = subprocess.run(
        [runner, '--dir', str(sandbox), '--', sys.executable, '-c',
         'import json,os; print(json.dumps(dict(os.environ)))'],
        env=preset_env, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=15)
    preset_env_all = json.loads(preset.stdout) if preset.returncode == 0 else {}
    keys = ('AGY_TAXONOMY_PROPOSALS', 'AGY_FLEET_PANEL_DIR', 'AGY_NATIVE_STATE_DIR')
    preset_values = {key: preset_env_all.get(key) for key in keys}
    record('pre-set external write targets overridden inside sandbox',
           preset_values == {
               'AGY_TAXONOMY_PROPOSALS': str(sandbox / 'budget' / 'taxonomy-proposals.json'),
               'AGY_FLEET_PANEL_DIR': str(sandbox / 'panel'),
               'AGY_NATIVE_STATE_DIR': str(sandbox / 'native'),
           } and not external.exists())
    record('created files stay in sandbox',
           set(base.iterdir()) == {home, sandbox}
           and all(path.resolve().is_relative_to(sandbox.resolve()) for path in sandbox.rglob('*')))

    for label, target in [('budget directory', budget), ('Gemini config', gemini / 'config'), ('HOME', home)]:
        result = run('--dir', target, '--', 'sh', '-c', 'exit 99')
        record('reject ' + label + ' before command or writes', result.returncode == 2
               and 'unsafe path' in result.stderr
               and before == (snapshot(budget), snapshot(gemini)))

    inherited = dict(env, TMPDIR=str(gemini))
    rejected_temp = subprocess.run([runner, '--', 'true'], env=inherited, text=True,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=15)
    record('reject protected temporary parent before mktemp', rejected_temp.returncode == 2
           and before == (snapshot(budget), snapshot(gemini)))
    link = base / 'linked-sandbox'
    link.symlink_to(gemini, target_is_directory=True)
    record('reject symlinked sandbox', run('--dir', link, '--', 'true').returncode == 2)
    for relative in ('config', 'budget', 'xdg-config', 'xdg-cache', 'home', 'tmp',
                     'config/agents.json', 'config/routing.json', 'config/prices.json', 'config/english-gate.json'):
        target = base / ('escape-' + relative.replace('/', '-'))
        target.mkdir()
        linked = target / relative
        linked.parent.mkdir(parents=True, exist_ok=True)
        linked.symlink_to(gemini, target_is_directory=True)
        result = run('--dir', target, '--', 'true')
        record('reject exported target escape: ' + relative, result.returncode == 2)

    shared = base / 'hardlinked-sandbox'
    (shared / 'config').mkdir(parents=True)
    os.link(budget / 'sentinel', shared / 'config' / 'agents.json')
    # Creating the test hardlink changes link count, but never content/mtime.
    record('reject hardlinked config', run('--dir', shared, '--', 'true').returncode == 2)
    seed = sandbox / 'config' / 'routing.json'
    seed.write_text('{"preserved": true}\n', encoding='utf-8')
    result = run('--dir', sandbox, '--', 'sh', '-c', 'exit 7')
    record('preserve existing config and command exit status', result.returncode == 7
           and seed.read_text() == '{"preserved": true}\n' and sandbox.is_dir())
    automatic = run('--', 'sh', '-c', 'printf "%s" "$AGY_FLEET_DATA"')
    record('automatic sandbox is cleaned', automatic.returncode == 0
           and not Path(automatic.stdout).parent.exists())
    kept = run('--keep', '--', 'sh', '-c', 'printf "%s" "$AGY_FLEET_DATA"')
    record('--keep retains automatic sandbox', kept.returncode == 0 and Path(kept.stdout).is_dir())
    record('protected directories remain unchanged after all cases', before == (snapshot(budget), snapshot(gemini)))

failures = sum(not result for result in results)
print(f'{failures} failures')
raise SystemExit(bool(failures))
PY
}

sandbox=''
explicit_dir=false
keep=false
self_test=false
separator=false
while [[ $# -gt 0 ]]; do
  case "$1" in
    --dir)
      [[ $# -ge 2 && -n "$2" ]] || { usage >&2; exit 2; }
      sandbox="$2"
      explicit_dir=true
      shift 2
      ;;
    --keep) keep=true; shift ;;
    --self-test) self_test=true; shift ;;
    --) separator=true; shift; break ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done
if "$self_test"; then
  [[ $# -eq 0 && "$explicit_dir" == false && "$keep" == false ]] || { usage >&2; exit 2; }
  run_self_test
  exit $?
fi
[[ "$separator" == true && $# -gt 0 ]] || { usage >&2; exit 2; }

if "$explicit_dir"; then
  # Canonicalize even non-existent paths, before mkdir can follow any symlinks.
  sandbox="$("$PYTHON_BIN" -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$sandbox")"
else
  template="${TMPDIR:-/tmp}/agy-fleet-sandbox.XXXXXX"
  guard_paths "$template"
  sandbox="$(mktemp -d "$template")"
  sandbox="$("$PYTHON_BIN" -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$sandbox")"
  if ! "$keep"; then
    trap 'rm -rf -- "$sandbox"' EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
  fi
fi

guard_paths "$sandbox" "$sandbox/budget" "$sandbox/config" \
  "$sandbox/config/agents.json" "$sandbox/config/routing.json" \
  "$sandbox/config/prices.json" "$sandbox/config/english-gate.json" \
  "$sandbox/budget/taxonomy-proposals.json" "$sandbox/panel" "$sandbox/native" \
  "$sandbox/xdg-config" "$sandbox/xdg-cache" "$sandbox/home" "$sandbox/tmp"

mkdir -p -- "$sandbox/config" "$sandbox/budget" "$sandbox/xdg-config" \
  "$sandbox/xdg-cache" "$sandbox/home" "$sandbox/tmp" \
  "$sandbox/panel" "$sandbox/native"
for name in agents routing prices; do
  source="$FLEET_ROOT/defaults/$name.json"
  [[ "$name" != agents ]] || source="$FLEET_ROOT/defaults/agents.example.json"
  if [[ ! -e "$sandbox/config/$name.json" ]]; then
    cp -- "$source" "$sandbox/config/$name.json"
  fi
done

export AGY_BUDGET_DIR="$sandbox/budget"
export AGY_FLEET_DATA="$sandbox/config"
export AGY_AGENTS_REGISTRY="$sandbox/config/agents.json"
export AGY_ROUTING_CONFIG="$sandbox/config/routing.json"
export AGY_PRICES_FILE="$sandbox/config/prices.json"
export AGY_FLEET_CONFIG="$sandbox/config/english-gate.json"
export XDG_CONFIG_HOME="$sandbox/xdg-config"
export XDG_CACHE_HOME="$sandbox/xdg-cache"
export AGY_TAXONOMY_PROPOSALS="$sandbox/budget/taxonomy-proposals.json"
export AGY_FLEET_PANEL_DIR="$sandbox/panel"
export AGY_NATIVE_STATE_DIR="$sandbox/native"
# Catch conventional HOME/temp fallbacks and prevent bytecode writes beside the
# source checkout. Required explicit fleet variables still take precedence.
export HOME="$sandbox/home"
export TMPDIR="$sandbox/tmp"
export PYTHONDONTWRITEBYTECODE=1
export PATH="$FLEET_ROOT/bin:$PATH"
"$@"
