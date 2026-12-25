# YieldFleet — Dynamic Multi-Agent Router

[English](README.md) | [简体中文](README_zh.md)

[![MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25654099.svg)](https://doi.org/10.5281/zenodo.25654099)
[![Python 3.9+ stdlib](https://img.shields.io/badge/Python-3.9%2B%20stdlib-blue.svg)](#quickstart)
[![macOS & Linux](https://img.shields.io/badge/Platforms-macOS%20%26%20Linux-lightgrey.svg)](#quickstart)
[![Zero External Deps](https://img.shields.io/badge/Dependencies-Zero%20External-brightgreen.svg)](#features)

YieldFleet is a local coding agent router and multi-agent orchestrator for Claude Code, OpenAI Codex CLI, Kimi, OMP, Muse, Pi, and Google Antigravity. It dynamically tracks which models and multi-agent workflows (`orchestrator → executor → reviewer`) perform best per task type on quality, latency, and cost, updating routing from real outcomes so you do not have to maintain a static model table.

It also schedules work around your rolling 5-hour and weekly subscription usage limits so paid capacity gets used before reset while conserving top-tier model quota. Additional built-ins include warm session reuse for KV/prompt caching, cross-model code review, activity-aware dynamic timeouts, and a live local WebUI accessible from desktop and mobile browsers.

Run YieldFleet as a Google Antigravity plugin (`agy-fleet`), a Pi Package (`yieldfleet`), or a standalone CLI (`yf` / `aw`). It calls the official CLIs already installed on your machine using Python 3.9+ standard library only—no pip dependencies, no Node or Electron runtime, and no proxy server.

![YieldFleet multi-pool 5h/7d quota overview and live KPI dashboard](docs/images/budget-en.png)
*Local WebUI overview: live 5-hour and 7-day subscription windows, expiring-allowance priority badges, focus-pool status, and active worker KPIs.*

## Why "YieldFleet"?

- **Yield & Fleet** — *Yield* refers to **yield management** (the airline/hotel concept of perishable capacity, unrelated to financial or DeFi yield): unused weekly subscription quota expires at reset with no carryover, so routing focuses on turning time-limited subscription capacity into completed engineering work before reset rather than optimizing metered per-token prices. *Fleet* refers to the mix of local coding-agent CLIs coordinated together.
- **Pareto frontier, marginal utility & combo tracking** — YieldFleet tracks a **dynamic economic Pareto frontier** across flat-rate subscriptions, balancing quality, latency, effective quota cost, and expiring capacity so top-tier models stay reserved where their marginal return is highest. It monitors marginal quality gains and updates `orchestrator-executor-reviewer` combinations online from local run history (WebUI `Pareto` and `Combos` views), shifting work to lighter or expiring pools whenever they perform comparably.

## Features

- **Dynamic optimal model & combo tracking (Pareto frontier)**
  Monitors marginal quality per latency and quota cost across roles/specialties and `orchestrator-executor-reviewer` combinations in the local ledger (shown in the WebUI `Pareto` and `Combos` views), adapting online from starter priors and auto-trial starting on Run #1 across any two or more pools (or a single Antigravity environment).
  Tracking combinatorial fit avoids spending high-tier model quota where a lighter or expiring pool reaches comparable quality on the frontier, conserving overall model usage without manual per-task tuning.

  ![Role x Specialty Pareto efficiency frontier](docs/images/pareto-en.png)
  *Single-model Role × Specialty Pareto frontier comparing quality, latency, and quota cost across roles.*

  ![Multi-agent workflow branching flow](docs/images/combos-en.png)
  *Three-stage `Orchestrator → Worker → Reviewer` combination flow tracked online from local run history.*

  <details>
  <summary>View 2D Multi-Agent Combos Pareto scatter &amp; 95% credible intervals</summary>

  ![Multi-agent combos 2D Pareto scatter plot](docs/images/combos-scatter-en.png)

  </details>

- **Rolling 5h/7d quota window tracking (`yf plan`)**
  Tracks 5-hour burst headroom, 7-day expiring allowances, reset credits, and shared-account aliases across pools, shifting work toward quota nearing reset and stepping across pools before 5-hour cooldown limits.

  ![Automatic routing recommendations, burn-pool focus, and English gate controls](docs/images/control-en.png)
  *Live automatic routing recommendations by role and specialty, burn-pool focus controls, and optional English prompt gate.*

- **Multi-provider flexibility**
  Most tools assume a single provider, model, and client harness. YieldFleet lets you keep Google Antigravity / Gemini for day-to-day conversation and planning while routing coding and review tasks across Claude Code, OpenAI Codex CLI, Kimi, OMP, Muse, and Pi so usage stays balanced across the subscriptions you already hold.

- **Lightweight footprint, real-time state sync & native Antigravity integration**
  Unlike standalone Electron or desktop worktree applications (such as Orca or T3 Code), it adds no desktop shell or external runtime dependencies; and unlike tools where models are configured or assigned manually per agent or worktree (such as `omp`, T3 Code, and largely Orca), candidate selection adapts automatically without requiring static model pinning.
  Developed, tested, and used daily on Google Antigravity, it keeps active worker run states, heartbeats, observation-only native `invoke_subagent` and `/swarm` telemetry, and 5h/7d pool windows synchronized in real time into the local ledger and WebUI (alongside zero-token `/fleet` hooks, pure-XDG standalone CLI mode without `~/.gemini`, and native Pi Package support).

- **Warm KV-cache affinity & write-safety guards (`--owns`, exit `75`)**
  Reuses warm pools and sessions when possible (91.7% median warm cache hit in personal logs); `yf run` automatically maintains per-module sticky sessions (`--module` or inferred from `--owns`, opt out with `--fresh`) with 24h semantic reuse and automatic rotation on 8 turns, 100k context, branch switches, errors, or concurrent lock contention. Supports `--owns PATH` to scope write tasks in repositories; retries once on safe Turn-1 quota errors, and exits with code `75` (`HANDOFF_REQUIRED`) if files were modified or the run is past Turn 1.

- **Cross-family review with a 2-round cap**
  Routes code review to a different model family than the executor and caps audit-fix loops at 2 rounds (22.6% of self-claimed-clean reviewed runs were downgraded in personal logs).

- **Activity-aware dynamic timeouts (`--dynamic-timeout`)**
  Acts as a runtime safeguard that extends timeouts while streamed output or tool calls continue progressing and stops silent stalls earlier than a blanket long timeout (in personal logs, timeout rate went from 20.4% to 1.2%, with 41 runs finishing after crossing the base limit).

  ![Live running worker streaming steps, dynamic timeout renewal, and session-grouped run ledger](docs/images/runs-en.png)
  *Real-time worker step stream with activity-aware timeout extensions, session-grouped runs, warm cache rates, and outcome rating.*

- **Local WebUI & optional hooks (`yf panel`, `/fleet gate`)**
  Includes a standard-library dashboard at `http://127.0.0.1:18920` (with `Pareto` frontier, `Combos`, live budgets, and run ledger views), optional phone LAN pairing (`yf panel pair`), native thinking-level discovery (`yf discover`), and an optional zero-token English inter-agent prompt gate (`/fleet gate on|off`, off by default).

  ![16-week multi-CLI token and API-equivalent usage heatmap](docs/images/heatmap-en.png)
  *Multi-CLI usage heatmap across Antigravity, Claude Code, Codex CLI, Kimi, and Pi with daily model/source breakdowns and cache hit rate.*

## Quickstart

Requires Python 3.9+ on macOS or Linux, plus whichever supported coding-agent CLIs you use signed in to your own subscriptions.

```bash
git clone https://github.com/kid0114/yieldfleet.git
cd yieldfleet
```

### Track A: Google Antigravity Plugin

```bash
./install.sh --mode agy-plugin --dry-run
./install.sh --mode agy-plugin
```

In Antigravity, run `/fleet` to open the local WebUI or `/fleet budget` to view pool allowances. Native `invoke_subagent` and `/swarm` telemetry syncs in observation-only mode; the bridge does not start or stop workers and stores no prompts, responses, or diffs.

### Track B: Standalone CLI (`yf` / `aw`)

```bash
./install.sh --mode standalone --dry-run
./install.sh --mode standalone
yf budget --brief
```

Add `~/.local/bin` to `PATH` (`aw` is installed as a short alias for `yf`). Standalone mode uses XDG directories (`~/.config/yieldfleet`) and does not create `~/.gemini`.

YieldFleet runs 100% standalone with zero external dependencies: it queries Antigravity 5h/7d quota bars natively on demand via the official `agy usage --json` CLI command (single active account, zero LLM tokens, no background polling, and no companion tool required), and never probes private OAuth tokens.

Optional clean-container check (verifies offline commands, XDG paths, and uninstall in Docker):

```bash
bash scripts/test-clean-docker.sh
```

To uninstall: `./install.sh --mode standalone --uninstall` (pass `--purge` to also remove installer-seeded config).

### Track C: Native Pi Package

```bash
pi -e .
pi install https://github.com/kid0114/yieldfleet.git
```

Requires `python3` on `PATH` and has no external npm runtime dependencies. Inside Pi, `/fleet` provides local panel and pool controls, `/yf` runs CLI queries, and `/skill:yieldfleet` loads the delegation workflow.

**Initial configuration:** Run `yf discover --json` to detect installed CLIs and native thinking levels, then edit `agents.json` down to the subscriptions you hold.
Starter priors and auto-trial apply from the first run and update as local run outcomes are recorded.

![Role-first 6-tile agent registration drawer with expected baseline preview](docs/images/agents-drawer-en.png)
*Role-first agent registration drawer (`Auto`, `Light`, `Worker`, `Senior`, `Reviewer`, `Custom`) with Prior S0 baseline preview and CLI discovery.*

## Everyday Commands

`yf` and `aw` accept the same arguments; status commands read local state unless `--refresh` is passed.

| Command | Purpose |
|---|---|
| `yf budget --brief` | Show 5h/7d headroom, cooldowns, and expiring allowance (`--refresh` polls fresh telemetry) |
| `yf plan --role project-coding --specialty backend-systems` | List candidate pools for a task without starting a run |
| `yf run --role scout -- "Summarize the test layout."` | Select a pool and run a read-only scout task |
| `yf run --role project-coding --owns scripts/ -- "Handle Turn-1 quota retry."` | Run a write task scoped to an explicit path with automatic per-module sticky session reuse (`--module`, `--fresh` to opt out) |
| `yf <agent> --dynamic-timeout -- "Review recent changes in adapters/."` | Run a chosen pool with activity-aware timeout renewal |
| `yf inspect <run_id>` | View timing, exit class, cache statistics, and outcome details |
| `yf rate <run_id> clean --user` | Record a user rating (`clean`, `rework`, `takeover`, or `fail`) |
| `yf workflow status` / `yf workflow done accepted` | Check review workflow state or mark a reviewed workflow complete |
| `yf panel` / `yf panel pair` | Open `http://127.0.0.1:18920` locally or pair a phone over LAN |
| `yf discover --json` | Detect installed agent CLIs and supported native thinking levels |
| `/fleet gate on` / `/fleet gate off` | Toggle the optional English inter-agent prompt gate |

Built-in roles: `scout` (read-only), `fast-task` and `project-coding` (write), `review` (read-only), and `advisor` (no tools).

### Mobile & Remote WebUI Access (LAN & TUN)

By default, `yf panel` binds strictly to `127.0.0.1:18920` (loopback only).

- **Same Wi-Fi (no server required):** Run `/fleet lan` (or `yf panel --lan && yf panel pair`). Physical LAN interfaces (`en*`, `eth*`, `wlan*`) are detected automatically; open the printed LAN URL on your phone and enter the 10-minute 6-digit pairing code (paired devices stay signed in for 30 days and can be signed out anytime with `--revoke`).
- **Remote access over TUN (with or without your own server):** Virtual TUN interfaces are blocked by default until explicitly allowed with `--networks <cidr>`.
  - *No VPS / server:* Install **Tailscale** (free personal tier) on your computer and phone, then allow its private range: `/fleet lan --networks 100.64.0.0/10` (or `yf panel --lan --networks 100.64.0.0/10 && yf panel pair`).
  - *Self-hosted WireGuard / ZeroTier:* Allow your private TUN subnet the same way (for example `--networks 10.66.0.0/24`). Never expose port `18920` directly to the public internet.
- **Temporary SSH access (no overlay network):** Keep loopback-only mode and forward the port over SSH: `ssh -L 18920:127.0.0.1:18920 <host>`.

![YieldFleet mobile WebUI over LAN and TUN showing multi-pool quota and multi-agent combos](docs/images/mobile-en.png)
*Responsive mobile WebUI paired over LAN or Tailscale/WireGuard TUN: live pool quotas (left) and multi-agent combo analytics (right).*

## How It Works

```mermaid
flowchart LR
    A[User / Orchestrator] --> B[yf plan: 5h/7d windows + Pareto/combo fit]
    B --> C[Warm pool / session]
    C --> D[Supervised CLI run]
    D --> E[Cross-family review]
    E --> F[Local ledger + WebUI Pareto/Combos]
    F -. online priors & combo stats .-> B
```

- **Check quota windows & eligibility** — Exclude pools in cooldown, out of 5h/7d allowance, missing required tool support, or constrained by a shared-account alias.
- **Rank along the Pareto frontier** — Combine expiring 7-day quota and reset timing with online per-role priors, orchestrator-executor-reviewer combo history, and warm session state.
- **Monitor execution** — Reuse warm sessions when available, extend timeouts only while output or tool events continue, fail over once on clean Turn-1 quota errors, and exit `75` (`HANDOFF_REQUIRED`) if files or multi-turn state were already touched.
- **Review and update online** — Route review to a different model family with a 2-round cap, then store outcomes and user ratings in the local ledger to update Pareto rankings and `Combos` views.

## Comparison with Related Tools

| Aspect | YieldFleet | API Gateways (LiteLLM / OpenRouter) | Worktree GUIs (T3 Code / Orca) |
|---|---|---|---|
| Footprint | Python 3.9+ stdlib CLI + local WebUI (no Electron, Node, or pip deps) | Local or hosted HTTP proxy service | Electron / desktop GUI application |
| Main role | Track Pareto/combo fit and balance rolling 5h/7d subscription pools | Route metered HTTP API requests | Manage Git worktrees and interactive coding sessions |
| Model assignment & state | Online selection without manual pinning; real-time sync of worker heartbeats, native `/swarm` & subagent state, and 5h/7d windows | Caller-specified model IDs or static routing rules | Primarily manual model assignment per session, agent, or worktree (as in T3 Code, Orca, or CLI harnesses like `omp`) |
| Budget unit | Rolling 5h/7d windows, expiring allowances, reset credits | Per-token API spend | Session and workspace organization |
| Context reuse | Warm pool and session KV-cache affinity | Provider-level prompt caching | Persistent branch and worktree state |
| Run control | Turn-1 quota failover (`--owns`, exit `75`) and activity-aware timeouts | Request-level timeouts and retries | Interactive UI session controls |
| Review | Cross-family review with a 2-round limit | Provided by the calling application | Human diff review and app-specific workflows |

These tools operate at different layers and can be used together: gateways route metered API traffic, desktop GUIs manage workspaces and worktrees, and YieldFleet tracks model/workflow combinations across flat-rate subscriptions, balances quota windows, and coordinates review.

## Personal Logs & Technical Report

Summary observations from 719 runs across 8 subscription pools in personal daily use, plus offline replay on CodeRouterBench:

| Metric | Observation | Source |
|---|---|---|
| Rolling-window & offline replay | CodeRouterBench (3,095 tasks, 20 paired seeds, no live API calls): expiring surplus use 7.7% → 85.9% (`ood176`), 15.5% → 94.5% (`id_test`); `fleet-sim` Utility 71.94 vs 60.51 (price-greedy), single-pool stall 81.28% | Offline simulator and benchmark dataset |
| Warm cache affinity | 91.7% median warm KV-cache hit rate | Session cache telemetry |
| Cross-family review | 22.6% of self-claimed-clean reviewed runs downgraded (14 / 62) | Cross-family review logs |
| Dynamic timeouts | 20.4% → 1.2% timeout rate (41 runs finished after crossing the base limit) | Before/after personal run logs |

Production figures come from a single user's daily workload rather than a randomized trial, and reviewer downgrades measure disagreement between model families rather than a ground-truth test suite. Methods, statistical bounds, ablations, negative results, and offline verification scripts are available in [`kid0114/agy-fleet-paper`](https://github.com/kid0114/agy-fleet-paper) (DOI: [10.5281/zenodo.25654099](https://doi.org/10.5281/zenodo.25654099)):

```bash
git clone https://github.com/kid0114/agy-fleet-paper.git
cd agy-fleet-paper
./reproduce.sh --verify-only
```

## Scope, Local Execution & License

YieldFleet runs locally by invoking installed official CLIs and reading native Antigravity hooks in observation-only mode. It does not proxy network traffic, alter authentication headers, bypass quotas, or scrape private endpoints. Use it only with subscriptions you legitimately pay for and are authorized to run, in compliance with each provider's rate limits, cooldowns, and terms of service.

`scripts/fleet-sandbox.sh` isolates environment variables and temporary directories for trusted test runs; it is not an OS kernel sandbox for untrusted code.

[MIT License](LICENSE).
