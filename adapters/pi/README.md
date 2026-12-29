# YieldFleet Pi Adapter

Thin cross-platform Pi package (`adapters/pi/yieldfleet.ts` + `yieldfleet` skill) over YieldFleet's `scripts/`, `bin/aw`, and `scripts/yf_win.py` — zero core duplication, zero external npm runtime dependencies.

## Prerequisite

- **macOS / Linux:** Run `./install.sh --mode standalone` so `yf` / `aw` and `scripts/` are installed (or use a repo checkout directly with `python3` on `PATH`).
- **Windows:** Run `.\install.ps1 -Mode standalone` (requires Python 3.9+; `Git Bash` is only needed for `yf run` worker delegation). The Pi extension resolves `py -3` / `python` and calls `scripts/yf_win.py` natively.

## (a) Try locally (1 command)

From the repository root:

```bash
pi -e adapters/pi/yieldfleet.ts --skill adapters/pi/skills/fleet
```

Or load extension + skill together via the root manifest: `pi -e .`

## (b) Install from Git (1 command)

```bash
pi install https://github.com/kid0114/yieldfleet
```

Pi reads the root `package.json` `"pi"` manifest and auto-loads the extension and skill.

## Commands, Guardrail Hook & Skill

- `/fleet [subcommand]` — zero-token control via `scripts/fleet-gate.py --mode slash` (bare `/fleet` opens WebUI; `/fleet status`, `budget`, `workers`, `only`, `session-only`, `exclude`, `gate ...`).
- `/yf <budget|quota [--brief|--cached|--json|--markdown|--refresh] | plan ... | list | discover [--json|--all|--harness <h>] | benchmark <list|status|compare|frontier-list|frontier-status> [args] | inspect <run_id> [--json] | workers | status | workflow status>` — read-only passthrough (`bench` alias supported; `--complexity-tier L0..L4` works on `plan`; mutating `yf budget set <pool> --no-5h-window|--has-5h-window` runs in shell or via the WebUI).
- **`tool_call` guardrail hook** — intercepts Pi `bash` / `powershell` tool calls via `scripts/fleet-gate.py --mode hook` (fail-open, 5s timeout) to enforce focus-pool rules, per-pool/per-model scheduled time windows, and the optional English inter-agent prompt gate (`ask` shows an interactive confirm dialog when UI is available).
- `/skill:yieldfleet` — guides the agent on dynamic economic routing, `L0–L4` tiers, `yf benchmark` (plus `yf benchmark refresh` for 3 live zero-key feeds with 24h auto-refresh, `compare`, and opt-in `frontier` Lx probes), disjoint `yf run` workers, `yf inspect`, and `yf workflow done`.

## Session Propagation

The extension exports Pi's session ID as `ANTIGRAVITY_CONVERSATION_ID` into Pi's process environment on `session_start` / `before_agent_start` (and sets `FLEET_HOST=pi`), so `yf` / `aw` invoked from Pi's shell tool inherit it for `/fleet session-only`, workflow auto-binding, and WebUI Runs session grouping (`parent_conv_id`). An externally supplied `ANTIGRAVITY_CONVERSATION_ID` is never overwritten; the extension clears only the value it set itself on `session_shutdown`.
