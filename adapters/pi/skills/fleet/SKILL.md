---
name: yieldfleet
description: >-
  YieldFleet (agy-fleet) plugin-level dynamic economic multi-agent routing for Pi: check rolling
  5h/7d/14d/30d pool budgets, plan L0-L4 role/specialty assignments, run opt-in yf benchmark
  probes, enforce scheduled time windows and optional English gate rules, dispatch disjoint
  parallel workers, inspect runs, close workflows, and operate the zero-token /fleet control panel.
---

# YieldFleet in Pi

Use the Pi-native `/fleet` and `/yf` extension commands for zero-token interactive control, and the `yf` / `aw` CLI from Pi's shell tool when orchestrating workers yourself.

## Zero-token slash commands (Pi extension)

- `/fleet` or `/fleet panel`: start/reuse the local WebUI (`http://127.0.0.1:18920`) and show its link. Run `/fleet stop` to stop the daemon.
- `/fleet status`, `/fleet budget [refresh]`, `/fleet agents`, `/fleet workers`, `/fleet ledger`: pool, roster, and worker status.
- `/fleet only <agents> [2d]` (or `/fleet only off`), `/fleet session-only <agents> [2h]`, `/fleet exclude <agents> [2h]`: temporarily restrict helper pools to burn expiring quota or pause a pool.
- `/fleet gate <on|off|ask|auto|deny>`: toggle the optional zero-token English inter-agent prompt gate.
- `/yf budget --brief`, `/yf quota --brief` (also accepts `--cached`, `--json`, `--markdown`, `--refresh`; mutating `set` runs via shell e.g. `yf budget set <pool> --no-5h-window|--has-5h-window` for weekly-only pools), `/yf plan --role <role> [--specialty <spec>] [--complexity-tier L0..L4]`, `/yf list`, `/yf discover [--json|--all|--harness <h>]`, `/yf benchmark <list|status|compare|frontier-list|frontier-status> [agent|--thinking <lvl>] [--json]`, `/yf inspect <run_id> [--json]`, `/yf workers`, `/yf status`, `/yf workflow status`: fast read-only shortcuts (`bench` alias also accepted).

Output is shown via `ctx.ui.notify` and never consumes model tokens. Slash commands have a 30-second execution timeout and pass Pi's current session ID as `conversationId`, so `/fleet session-only` applies to the current Pi session. On Windows, the extension resolves `py -3` / `python` and routes `/yf` natively through `scripts/yf_win.py`.

## Automatic `tool_call` guardrail hook

Before Pi runs a `bash` or `powershell` tool call, the extension invokes `scripts/fleet-gate.py --mode hook` (fail-open, 5s timeout) so all three guardrails match Antigravity:
1. Active focus/burn pool rules (`/fleet only`, `/fleet session-only`, `/fleet exclude`).
2. Per-pool / per-model scheduled time windows configured in the Control tab.
3. Optional English inter-agent prompt gate (`/fleet gate on`, with `ask` confirmation dialog in interactive Pi UI).

## Orchestrating workers with `yf` / `aw`

On POSIX use `yf` / `aw` on `PATH` (or `bin/aw` four directories above this skill); on Windows use `yf.cmd` / `aw.cmd` (or `scripts/yf_win.py`). Never hardcode a user's home path.

The extension exports Pi's session ID as `ANTIGRAVITY_CONVERSATION_ID` into Pi's shell environment (without clobbering an externally set ID), so `/fleet session-only`, workflows, and WebUI Runs grouping bind to this Pi session automatically.

1. **Check budget first:** `yf budget --brief` — pick pools with surplus or expiring quota (scale-invariant across 7d/14d/30d cycles).
2. **Plan routing (`L0–L4`):** `yf plan --role <role> --specialty <specialty>` (add `--complexity-tier L0` for pure lookup/doc search on `scout`; `--json` for structured output). Dynamic economic routing updates `p_rank`, rolling-window `λ`, and latency calibration (`g_role`) automatically.
3. **Optional capability calibration:** `yf benchmark list`, `yf benchmark status [agent]`, `yf benchmark run <agent> --tiers L0,L1,L2` (opt-in, zero background tokens), or `yf benchmark record-hint <agent> --source "..."`. Refresh external benchmarks with `yf benchmark refresh [--source tbench|aa|livebench|all]` (3 zero-key living leaderboards: Terminal-Bench, AA Coding, LiveBench 2.0; 24h auto-refresh for fetched sources and unrated-new-model-only auto-matching; 0 routing weight) and compare with `yf benchmark compare --thinking <lvl>`. Opt-in Lx frontier probes: `yf benchmark frontier-list`, `yf benchmark frontier-status [agent]`, `yf benchmark frontier <agent> --probe ...` (0 routing weight).
4. **Dispatch disjoint workers in parallel:** give each concurrent worker exclusive `--owns` paths:
   - Role-based runtime dispatch (`scout`, `fast-task`, `project-coding`, `review`, `advisor`): `yf run --role project-coding --owns src/api -- "<task spec, files owned, expected verification>"`
   - Explicit pin override: `yf <agent> "short label" -- "<task spec>"`
   - Never assign overlapping `--owns` paths to concurrent workers.
5. **Inspect results:** `yf inspect <run_id>` (or `--json`); review diffs and run tests before accepting.
6. **Close workflows:** `yf workflow status`, then `yf workflow done accepted --note "<summary>"` (or `changes_required` / `rejected`). Rate execute/fix runs with `yf rate <run_id> <clean|rework|takeover|fail> --note "<why>"`.

Never edit registry, budget, or ledger state files by hand — always go through `yf` / `aw` or `/fleet`.
