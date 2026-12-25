---
name: fleet
description: >-
  Zero-token fleet control panel & local WebUI (127.0.0.1:18920) for agy multi-agent dispatch:
  open WebUI (/fleet), stop daemon (/fleet stop), pool budgets, agent roster, candidate picks,
  live workers, dispatch ledger, burn-pool restrictions, and English gate controls
  (/fleet [panel|lan|stop|status|budget [refresh]|agents|discover [--all]|pick [a,b]|workers|ledger|only <agents> [2d]|session-only <agents>|exclude <agents> [2h]|session-exclude <agents> [30m]|check <Ns|off|default>|gate <on|off|ask|auto|deny>]).
---

# /fleet — Fleet WebUI Panel, Budget, Workers & Gate

When invoked via `/fleet` inside Antigravity CLI, the `agy-fleet` plugin's `PreInvocation` hook intercepts the command directly — **zero model tokens** — launches/reuses the standalone local WebUI panel at `http://127.0.0.1:18920` (default `/fleet`), or runs subcommands with immediate hot-reload across all open `agy` windows. The `/gate` alias works identically for gate controls.

## Subcommands

- `/fleet` or `/fleet panel`: ensure the background `agy-fleet` WebUI daemon (`127.0.0.1:18920`) is running and open it in the browser.
- `/fleet lan [--networks <cidr,...>|none] [--revoke]`: enable phone/LAN/TUN access and print reachable URLs plus a 10-minute 6-digit pairing code (paired phones stay signed in for 30 days; `--revoke` signs out all paired devices).
- `/fleet stop`: stop the background `agy-fleet` WebUI daemon.
- `/fleet status`: gate mode, active pool restrictions, check-in cadence.
- `/fleet budget [refresh]` (aliases: `quota`, `usage`): multi-pool remaining quota plus the expiring-surplus burn card.
- `/fleet agents` (aliases: `list`, `roster`): registered agents, pools, thinking tiers, and `burn_weight`.
- `/fleet discover [--all]`: discover locally available harnesses and models.
- `/fleet pick [a,b,c]`: economic candidate ranking for the described task, obeying any active `/fleet only` restriction.
- `/fleet workers` (aliases: `ps`, `live`): running and recent workers plus a live event tail.
- `/fleet ledger`: last 10 recorded dispatches.
- `/fleet only <agents> [today|2d|48h]` (or `only off`): restrict all windows to the listed helpers (e.g. `/fleet only claude,pi 2d` to burn expiring quota).
- `/fleet session-only <agents> [today|2h]` (or `session-only off`): restrict ONLY the current conversation.
- `/fleet exclude <agents> [2h]` (or `exclude off`): exclude listed pools across all windows.
- `/fleet session-exclude <agents> [30m]` (or `session-exclude off`): exclude listed pools only in the current conversation.
- `/fleet check <Ns|off|default>`: override the mid-run worker check-in seconds applied via `PreToolUse` (e.g. `/fleet check 25s`, `/fleet check off`, `/fleet check default`; default is the 70–100s band).
- `/fleet gate <on|off|ask|auto|deny>`: set the English-gate mode (`auto`/`off` accept an optional duration such as `30m`).

## Fallback when hooks are disabled

If hooks are disabled and this skill runs via the agent instead, run the matching command from `agy-fleet`'s `scripts/` directory (`fleet-gate.py`, `agent-budget.py`, `agent-registry.py`, `agy-workers.py` — also reachable through `aw` subcommands) and return its output concisely without editing repository files:

- status / gate modes: `python3 "$PLUGIN_ROOT/scripts/fleet-gate.py" --cmd "status|on|off|ask|auto|deny ..."`
- budget / pick: `aw budget [--brief|--refresh]` or `aw budget pick ...`
- agents / roster: `aw list` (or `python3 "$PLUGIN_ROOT/scripts/agent-registry.py" list`)
- workers: `python3 "$PLUGIN_ROOT/scripts/agy-workers.py" --markdown`
- ledger: tail the dispatch ledger under `~/.cache/agent-budget/ledger.jsonl`
- `only`, `session-only`, `exclude`, `session-exclude`, `discover`, `check`: pass the arguments through to `fleet-gate.py --cmd "..."`

Never modify registry or ledger files by hand; the scripts above are the single writers.
