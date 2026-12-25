---
name: yieldfleet
description: >-
  YieldFleet (agy-fleet) multi-subscription routing and worker dispatch for Pi: check pool budgets,
  plan role/specialty assignments, dispatch disjoint parallel workers, inspect runs, close workflows,
  and operate the zero-token /fleet control panel and local WebUI.
---

# YieldFleet in Pi

Use the Pi-native `/fleet` and `/yf` extension commands for zero-token interactive control, and the `aw` CLI (`agy-fleet`'s short launcher) from bash when orchestrating workers yourself.

## Zero-token slash commands (Pi extension)

- `/fleet` or `/fleet panel`: start/reuse the local WebUI (`http://127.0.0.1:18920`) and show its link. Run `/fleet stop` to stop the daemon.
- `/fleet status`, `/fleet budget [refresh]`, `/fleet agents`, `/fleet workers`, `/fleet ledger`: pool, roster, and worker status.
- `/fleet only <agents> [2d]` (or `/fleet only off`), `/fleet session-only <agents> [2h]`: temporarily restrict helper pools to burn expiring quota.
- `/fleet gate <on|off|ask|auto|deny>`: adjust the English gate mode.
- `/yf budget --brief`, `/yf plan --role <role> --specialty <spec>`, `/yf list`, `/yf workers`, `/yf status`, `/yf workflow status`: fast read-only `aw` / gate shortcuts.

Output is shown via `ctx.ui.notify` and never consumes model tokens. Slash commands have a 30-second execution timeout and pass Pi's current session ID as `conversationId`, so `/fleet session-only` applies to the current Pi session. An externally provided `ANTIGRAVITY_CONVERSATION_ID` (e.g. Pi launched inside an Antigravity session) takes precedence for both `/fleet` commands and bash `aw`/`yf` calls.

## Orchestrating workers with `aw`

Resolve `aw` as `aw` on `PATH` (installed via `./install.sh --mode standalone`), or as `bin/aw` from the package root (four directories above this skill's directory). Never hardcode a user's home path.

The extension exports Pi's session ID as `ANTIGRAVITY_CONVERSATION_ID` into the environment of Pi's bash tool, so plain `aw ...` / `yf ...` calls (both default CLI names) are bound to the current Pi session: `/fleet session-only` / `session-exclude` restrictions apply, workflows auto-bind, and runs group under this session in the WebUI Runs view. If `ANTIGRAVITY_CONVERSATION_ID` was already set externally, that value wins for both bash `aw`/`yf` calls and `/fleet` commands. Don't override or unset this variable yourself.

1. **Check budget first:** `aw budget --brief` — pick pools with surplus or expiring quota instead of exhausted ones.
2. **Plan routing:** `aw plan --role <role> --specialty <specialty>` (add `--json` for structured output) to choose an economic candidate without manual guessing. Inspect the roster with `aw list`.
3. **Dispatch disjoint workers in parallel:** give each concurrent worker a **non-overlapping ownership scope** and a self-contained prompt:
   - Role-based runtime dispatch (built-in roles: `scout`, `fast-task`, `project-coding`, `review`, `advisor`): `aw run --role project-coding --owns src/api -- "<task spec, files owned, expected verification>"`
   - Specific agent/alias dispatch: `aw <agent-or-alias> "short label" -- "<task spec>"`
   - Never assign overlapping `--owns` paths to concurrent workers; keep shared integration edits in the main agent.
4. **Inspect results:** `aw inspect <run_id>` (or `--json`) once a worker finishes; review diffs and run tests in the main session before accepting.
5. **Close workflows:** `aw workflow status` to see open workflows, then `aw workflow done accepted --note "<summary>"` (or `changes_required` / `rejected` with concrete reasons). Rate worker outcomes with `aw rate <run_id> <clean|rework|takeover|fail> --note "<why>"` when useful.

Never edit registry, budget, or ledger state files by hand — always go through `aw` or `/fleet`.
