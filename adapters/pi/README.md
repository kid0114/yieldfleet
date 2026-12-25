# YieldFleet Pi Adapter

Thin Pi package (`adapters/pi/yieldfleet.ts` + `yieldfleet` skill) over YieldFleet's `scripts/` and `bin/aw` — zero core duplication, zero external npm runtime dependencies.

## Prerequisite

Run `./install.sh --mode standalone` so `bin/aw` and `scripts/` are configured (or use a repo checkout directly with `python3` on `PATH`).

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

## Commands & skill

- `/fleet [subcommand]` — zero-token control via `scripts/fleet-gate.py --mode slash` (bare `/fleet` opens WebUI; `/fleet status`, `budget`, `workers`, `gate ...`, etc.).
- `/yf <budget [--brief] | plan ... | list | workers | status | workflow status>` — read-only `bin/aw` passthrough (argv-array spawn, 30s timeout, metacharacters rejected; `workers`/`status` use `/fleet`).
- `/skill:yieldfleet` — guides the agent on budget checks, `aw plan`, disjoint `aw run` workers, `aw inspect`, and `aw workflow done`.

## Session propagation

The extension exports Pi's session ID as `ANTIGRAVITY_CONVERSATION_ID` into Pi's process environment on `session_start` / `before_agent_start`, so `aw` / `yf` (the default CLI names) invoked from Pi's bash tool inherit it. This makes `/fleet session-only` / `session-exclude`, workflow auto-binding, and WebUI Runs session grouping (`parent_conv_id`) work from Pi. An `ANTIGRAVITY_CONVERSATION_ID` already set by an outer host (e.g. Pi launched inside an Antigravity session) is never overwritten; the extension only clears the value it set itself on `session_shutdown`.
