<div align="center">

# YieldFleet — Plugin-Level Dynamic Economic Multi-Agent Router

**Keep your CLIs. Route every task smarter.**
Set it once — routing adapts itself, with no static tables or constant retuning.

Your coding subscriptions run on rolling 5-hour/weekly/biweekly/monthly quota limits — unused headroom vanishes at reset, and hard tasks too often land on weak models. YieldFleet drops into Google Antigravity (`agy`), Pi (`pi-package`), Claude Code, OpenAI Codex CLI, Kimi, OMP, and Muse on macOS, Linux, and Windows 11 with pure Python 3.9+ stdlib, zero client fork, and zero API proxy. It combines dynamic economic routing (`p_rank`, `EC`), warm KV-cache sticky sessions, cross-family review, `L0–L4` + opt-in `Lx` capability probing, live zero-key leaderboards (`Terminal-Bench`, `AA Coding`, `LiveBench 2.0`), and a LAN/TUN mobile WebUI so every task goes to the right model before quota expires.

<sub>Plugin-Level &amp; Non-Invasive &nbsp;|&nbsp; Zero Reverse Proxy &nbsp;|&nbsp; Dynamic Economic Routing &nbsp;|&nbsp; Antigravity Plugin · Pi Package · Standalone CLI &nbsp;|&nbsp; macOS · Linux · Windows 11</sub>

<p>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-yellow.svg" alt="MIT License" /></a>
  <a href="https://doi.org/10.5281/zenodo.25654099"><img src="https://zenodo.org/badge/DOI/10.5281/zenodo.25654099.svg" alt="DOI" /></a>
  <img src="https://img.shields.io/badge/Python-3.9%2B%20stdlib-blue.svg" alt="Python 3.9+ stdlib" />
  <img src="https://img.shields.io/badge/Platforms-macOS%2C%20Linux%20%26%20Windows-lightgrey.svg" alt="macOS, Linux & Windows" />
  <img src="https://img.shields.io/badge/Dependencies-Zero%20External-brightgreen.svg" alt="Zero External Deps" />
  <a href="https://linux.do"><img src="https://img.shields.io/badge/LINUX-DO-e5a00d?style=flat-square" alt="LINUX DO" /></a>
  <a href="docs/QQ-GROUP.md"><img src="https://img.shields.io/badge/QQ%20Group-1055633829-12B7F5" alt="QQ Group 1055633829" /></a>
</p>

<p>
  <b>English</b> · <a href="README_zh.md">简体中文</a> · <a href="docs/README.md">Docs &amp; Screenshots Index</a> · <a href="docs/METRICS_AND_CHARTS.md">Metrics Spec</a> · <a href="https://github.com/kid0114/agy-fleet-paper">Technical Report</a> · <a href="docs/QQ-GROUP.md">QQ Group 1055633829</a>
</p>

<p>
  <a href="#quickstart">Quickstart</a> ·
  <a href="#why-yieldfleet">Why YieldFleet</a> ·
  <a href="#screenshots">Screenshots</a> ·
  <a href="#how-it-compares">How It Compares</a> ·
  <a href="#deep-engineering-reference">Deep Engineering</a> ·
  <a href="#technical-report--field-notes">Paper &amp; Metrics</a>
</p>

<br />

<a href="docs/images/budget-en.png"><img src="docs/images/budget-en.png" alt="YieldFleet multi-pool 5h/7d quota overview and live KPI dashboard" width="100%" /></a>
<br /><sub><i>Live WebUI quota overview: rolling 5h/7d/monthly bars, <code>5h guard</code> / <code>No enabled agents</code> badges, <code>~X% left at reset</code> projections, and active worker KPIs.</i></sub>

</div>

---

> **Primary reference runtime:** Most day-to-day testing and live experiments run inside **Google Antigravity** (`agy` CLI / Desktop / Remote Control), where all plugin hooks (`PreInvocation`, `PreToolUse` check-in timeout override & English gate, `PostToolUse`, and `Stop` native telemetry sync) are active end-to-end. Pi (`adapters/pi/yieldfleet.ts`) and standalone CLI modes are supported adapters; Pi's synchronous `tool_call` hook enforces focus-pool, time-window, and language gates, without Antigravity's async `NotificationTimeoutSeconds` timer override.

## Quickstart

Requires **Python 3.9+** on **macOS, Linux, or Windows 11**, plus whichever supported coding-agent CLIs you already hold subscriptions for.

```bash
git clone https://github.com/kid0114/yieldfleet.git
cd yieldfleet
```

### Track A: Google Antigravity Plugin

```bash
# macOS / Linux
./install.sh --mode agy-plugin --dry-run
./install.sh --mode agy-plugin
```

```powershell
# Windows PowerShell
.\install.ps1 -Mode agy-plugin -DryRun
.\install.ps1 -Mode agy-plugin
```

Inside Antigravity, run `/fleet` to open the local WebUI or `/fleet budget` to inspect pools. Native `invoke_subagent` and `/swarm` telemetry syncs in observation-only mode (no prompts, responses, or diffs persisted).

### Track B: Standalone CLI (`yf` / `aw`)

```bash
# macOS / Linux (XDG dirs; does not create ~/.gemini)
./install.sh --mode standalone --dry-run
./install.sh --mode standalone
yf budget --brief
```

```powershell
# Windows 11 PowerShell (native shims yf.cmd / aw.cmd; Git Bash required only for yf run)
.\install.ps1 -Mode standalone -DryRun
.\install.ps1 -Mode standalone
yf.cmd budget --brief
```

Add `~/.local/bin` (`%USERPROFILE%\.local\bin` on Windows) to `PATH`. Optional offline container check (POSIX): `bash scripts/test-clean-docker.sh`. Uninstall: `./install.sh --mode standalone --uninstall` (or `.\install.ps1 -Mode standalone -Uninstall`).

### Track C: Native Pi Package

```bash
pi -e .
pi install https://github.com/kid0114/yieldfleet.git
```

Inside Pi, use `/fleet`, `/yf`, and `/skill:yieldfleet`.

**First-time setup:** Run `yf discover --json` to detect installed CLIs and native thinking levels, then keep only the subscriptions you hold in `agents.json` (or manage them from the WebUI **Agents** tab).

**Start with automatic routing** (`yf` and `aw` are interchangeable):

```bash
yf run --role project-coding --owns scripts/ -- "Implement feature X."
yf run --role review -- "Review the current changes."
yf plan --role project-coding
yf budget --brief
```

`run` selects and executes; `plan` previews the exact same decision policy without spawning a worker. Explicit pins such as `yf sol -- "Implement feature X."` are overrides: they keep the requested agent or return an admission error — never silently substitute another model.

## Why YieldFleet

- **Set it once — routing adapts itself** — No static model tables, no hand-tuned YAML workflows, and no constant manual switching. As quotas, speeds, real outcomes, and new models move, routing adjusts automatically.
- **No reverse proxy — official CLIs, authorized use only** — YieldFleet never proxies traffic, relays API keys, pools shared accounts, or forks clients. It invokes your own logged-in official CLIs directly and reads official usage commands or local single-read quota snapshots (automation remains subject to each provider's terms of service).
- **See what’s expiring before it vanishes** — Rolling `5h/7d/14d/30d` headroom drives a continuous pacing curve (`λ`, `h_equiv`) that blends 5h scarcity (`50% → 20%`) into a `5h guard` separate from weekly `EXPIRING` surplus, so expiring quota gets used without burning burst limits.
- **Matched depth instead of one flagship for everything** — YieldFleet spreads work across all your subscriptions, model tiers, and thinking depths (`low` through `xhigh` / `max`). Routine lookups go to lighter, faster tiers; hard invariants and reviews get deeper reasoning. The healthy-anchor quality gate enforces absolute `p_rank` burn floors for expiring-quota discounts (`L1 0.58`, `L2 0.68`, `L3 0.75`, `L4 0.80`; `L0` lookup stays separate). Explicit pins run the agent you named or return an admission error, never a silent substitute, with a one-line facts-only notice on guarded pins.
- **Learns from your runs, not benchmark tweets** — Bayesian `p_rank` updates online from real outcomes, latency, and timeouts, with `Established · Provisional · Est.` evidence labels and sample counts shown separately; workload latency calibration (`g_role ∈ [1.0, 2.5]`) and `--dynamic-timeout` adapt to how long your tasks actually take.
- **Evaluate combos, not just models** — Lean harnesses for fast slices, full toolboxes for complete work, and charts that show where each one stops. The same model performs differently depending on the harness running it and the role it plays. YieldFleet evaluates both model and harness combinations across the `orchestrator → executor → reviewer` workflow, so you can keep the CLIs you already use and compare new ones without migrating: **Pi** keeps runtime overhead low for fast, focused slices; **Claude Code** and **Codex** offer a fuller toolbox for high-completeness work, at higher runtime cost. The 4×5 ladder, Pareto planes, combo scatter, and EC breakdowns show where each model and model–harness pair performs well and where it falls short.
- **Live leaderboards anchor new models (`0` routing weight)** — Zero-key snapshots from `Terminal-Bench`, `AA Coding`, and `LiveBench 2.0` auto-fetch with `24h` conditional refresh (`ETag`) and unrated-only matching, alongside opt-in `L0–L4` local probes and frontier `Lx` capability probes.
- **Warm caches, safe writes & 2-round cross-family review** — 24h sticky sessions reuse warm KV caches under a `min(500k, 80%)` context cap and rotate safely on branch switches, errors, or lock contention; clean Turn-1 quota errors fail over once, while touched files or Turn 2+ exit `75` (`HANDOFF_REQUIRED`) and reviews go to a different model family (2-round cap).
- **Guardrails you control** — Per-pool and per-model scheduled time windows, an optional zero-token `/fleet gate` English check for inter-agent briefs, and pool lifecycle hygiene (`No enabled agents` demotion, `Inactive / Unsubscribed` cleanup, `awaiting_clock` clock activation).
- **Leave your desk, keep watching the fleet** — A loopback-first WebUI with time-limited pairing codes for LAN / `TUN` mobile access, running natively on macOS, Linux, and Windows 11 with zero external dependencies.

## Screenshots

See the [**full 16-pair EN/ZH gallery & docs index (`docs/README.md`)**](docs/README.md) for every view including Expected Cost breakdowns, Bayesian replay, Combos flow/scatter, Usage Heatmap, and Agent Registration Drawer.

### 4×5 Dispatch Ladder (`100 × p_safe`)

<a href="docs/images/ladder-desktop-en.png"><img src="docs/images/ladder-desktop-en.png" alt="4x5 L1-L4 Dispatch Ladder Grid" width="100%" /></a>

### Per-Tier Model Capability Cards (`Fast · L2 · L3 · Review · L4`)

<a href="docs/images/overall-score-en.png"><img src="docs/images/overall-score-en.png" alt="Per-Tier Model Capability Cards" width="100%" /></a>

### Expected Cost (EC) Breakdown

<a href="docs/images/ec-breakdown-en.png"><img src="docs/images/ec-breakdown-en.png" alt="5-Component Expected Cost Breakdown" width="100%" /></a>

### Pareto Frontier (Speed × Quality)

<a href="docs/images/pareto-en.png"><img src="docs/images/pareto-en.png" alt="Role x Specialty Pareto Frontier" width="100%" /></a>

### Bayesian Prior → Posterior &amp; Expectation Δ

<a href="docs/images/insights-bayesian-en.png"><img src="docs/images/insights-bayesian-en.png" alt="Bayesian Prior to Posterior Replay and 3-Axis Expectation Delta" width="100%" /></a>

### Live Runs & Dynamic Timeouts

<a href="docs/images/runs-en.png"><img src="docs/images/runs-en.png" alt="Live Worker Runs and Dynamic Timeouts" width="100%" /></a>

### Multi-Agent Combos Flow

<a href="docs/images/combos-en.png"><img src="docs/images/combos-en.png" alt="Multi-Agent Combos Flow" width="100%" /></a>

### Multi-Agent Combos 2D Pareto Scatter

<a href="docs/images/combos-scatter-en.png"><img src="docs/images/combos-scatter-en.png" alt="Multi-Agent Combos 2D Pareto Scatter" width="100%" /></a>

### Execution Reliability &amp; Speed / Reasoning Depth

<a href="docs/images/insights-reliability-en.png"><img src="docs/images/insights-reliability-en.png" alt="Execution Reliability and Speed / Reasoning Depth" width="100%" /></a>

### 16-Week Multi-CLI Usage Heatmap

<a href="docs/images/heatmap-en.png"><img src="docs/images/heatmap-en.png" alt="16-Week Multi-CLI Usage Heatmap" width="100%" /></a>

### Time Windows & English Gate

<a href="docs/images/guardrails-en.png"><img src="docs/images/guardrails-en.png" alt="Scheduled Time Windows and English Gate" width="100%" /></a>

### Role-First Agent Drawer

<p align="center">
  <a href="docs/images/agents-drawer-en.png"><img src="docs/images/agents-drawer-en.png" alt="Role-First Agent Registration Drawer" width="50%" /></a>
</p>

### Mobile Views (LAN / `TUN`, `390px`)

<p align="center">
  <a href="docs/images/mobile-budget-en.png"><img src="docs/images/mobile-budget-en.png" alt="Mobile Quota View" width="44%" /></a>
  &nbsp;&nbsp;
  <a href="docs/images/ladder-mobile-en.png"><img src="docs/images/ladder-mobile-en.png" alt="Mobile Dispatch Ladder Bands" width="44%" /></a>
</p>

> **Environment & branding note:** Screenshots are uniform light-mode captures combining sanitized live-panel views from daily dogfooding with Google Antigravity (`agy-yfleet` header, adapting automatically to `pi-yfleet`, `<host>-yfleet`, or `YieldFleet`; real historical model records kept on data charts) and the static-JSON demo view for `Live Runs` so no private session IDs, usernames, paths, or prompts are shown.

## How It Compares

YieldFleet, desktop multi-CLI workbenches, and API gateways solve complementary layers of the stack — YieldFleet plugs in cleanly alongside any of them:

| Aspect | YieldFleet | Multi-CLI Workbenches | API Gateways |
|---|---|---|---|
| Layer & footprint | Plugin-level dynamic economic scheduler + Python 3.9+ stdlib CLI and local WebUI (no Electron, no pip deps) | Desktop and mobile workspace apps (macOS, Windows, Linux, mobile & web clients) | Local or hosted HTTP proxy services (multi-account subscription proxies or metered gateways) |
| Core question answered | *Which subscription pool and model should run this task right now?* | *Where do I launch, watch, and steer all my agent sessions side by side?* | *Which account, key, or upstream provider should this HTTP request go to?* |
| Model & pool assignment | Automatic online selection (`p_rank` + live rolling-window pacing `λ` + burn floors) across 5h/7d/14d/30d subscription pools | Primarily chosen by you per session or workspace; works alongside agent CLIs and routing plugins | Caller-specified model, or gateway-side account pooling, price, and fallback routing rules |
| Invocation path | Invokes official authenticated CLIs locally — zero client fork, zero API proxy | Manages local CLI processes, terminals, and workspaces/sessions | Intercepts and forwards HTTP API traffic through a proxy base URL |
| Context & cache reuse | 24h sticky warm sessions (`min(500k, 80%)` cap) + KV-cache affinity | Session and workspace continuity per CLI session | Provider prompt caching and session affinity depend on the upstream/gateway |
| Safety & review | Turn-1 failover, `--owns` scope, exit `75` (`HANDOFF_REQUIRED`), 2-round cross-family review | Interactive approvals, diff/terminal views, human-in-the-loop steering | Request retries, timeouts, rate limits, and key/account quotas |

They compose naturally: use any workbench or terminal you like as your daily window, let YieldFleet schedule subscription-backed delegation underneath without touching API traffic, and pair an API gateway whenever you need metered or multi-account HTTP routing.

## Deep Engineering Reference

<details><summary><b>Deep Dive: What "Plugin-Level Dynamic Economics" Means &amp; Routing Math</b></summary>

- **Plugin-level (non-invasive drop-in):** Not an Electron desktop app, not an IDE fork, and not an HTTP proxy. YieldFleet installs directly as a lightweight **plugin** inside Google Antigravity (`agy-fleet`), a native Pi Package (`yieldfleet`), or a standalone CLI (`yf` / `aw`) invoking the official CLIs already authenticated on your machine — zero runtime bloat, zero traffic forwarding.
- **What "Dynamic" means (four live axes, zero static tables):**
  1. **Dynamic capability (`p_rank`):** Starts from calibrated priors and updates online via Bayesian posteriors from real outcomes (`clean` / `rework` / `takeover` / `fail`), latency, and timeout rates — stronger arms earn more work; degrading ones step back automatically.
  2. **Dynamic economics (rolling window `λ`):** Each pool's effective cost continuously adjusts with live headroom — tightening as 5h burst drops (`50% → 20%`) and relaxing as expiring weekly/biweekly/monthly surplus nears reset (`h_equiv`), rather than chasing static per-token API list prices.
  3. **Dynamic latency & timeout calibration:** Estimated duration and wait-time cost update from observed completion times, while workload-level calibration (`g_role ∈ [1.0, 2.5]`) raises expected latency automatically when real tasks consistently run longer than prior estimates; at runtime, `--dynamic-timeout` extends while steps progress and cuts silent stalls early.
  4. **Adaptive model &amp; harness combinations:** YieldFleet uses outcomes from your run ledger to re-rank `orchestrator → executor → reviewer` pairings (including cross-family review) as new results arrive, rather than relying on a fixed table. Check the combo scatter and Pareto planes to see the observed capability limits of each model and model–harness pair before sending it a task.
- **Core design: fixed guardrails, adaptive scheduling.** There are no hard-coded model chains. Routing adapts as quotas, execution speeds, observed outcomes, and available models change, while quality floors and explicit-pin guarantees stay fixed. Each task is placed by subscription, model tier, and thinking depth (`low` / `medium` / `high` / `xhigh` / `max`).

### Routing Economics &amp; Safety

```mermaid
flowchart LR
    A[User / Orchestrator] --> B[yf plan: 5h/7d/30d pacing + p_rank]
    B --> C[Warm sticky session]
    C --> D[Supervised CLI run]
    D --> E[Cross-family review]
    E --> F[Local ledger + WebUI]
    F -. online posterior updates .-> B
```

- **Modeled EC, not billing:** Expected Cost (EC) combines quota-equivalent cost, time, timeout risk, rework/escalation, and takeover assumptions. It is a risk-adjusted routing estimate, not an invoice or guaranteed saving.
- **Scale-invariant pacing (`h_equiv`):** Weekly (`168h`), biweekly (`336h`), and monthly (`720h`) windows scale proportionally onto a canonical 168h clock (`h_equiv = hours / (window_hours / 168)`). The stronger expiry curve ramps between **72h–96h-equivalent** (**84h midpoint**) with a gentle **Day 1–3** ahead-of-pace nudge; reset buckets stay daily (`0–6`) within 7 days and switch to divide-and-conquer 7-day parent tiers (`6.6 / 6.7 / 6.8`) beyond 7 days.
- **Continuous 5h blend:** Five-hour headroom continuously blends weekly lambda toward conservation between **50% and 20%** remaining (zero reset-imminence relief), surfacing `5h guard` / `5h throttle` pills independently of weekly `EXPIRING` opportunity.
- **Healthy-anchor quality gate & burn floors:** Conserving pools cannot exclude healthy alternatives by setting the quality anchor. Burn eligibility requires absolute `p_rank` floors: `L1 0.58`, `L2 0.68`, `L3 0.75`, `L4 0.80`.
- **Shared-pool atomic reservations:** Workers reserve estimated usage under a cross-process lock keyed by canonical billing identity so linked aliases share headroom and concurrent workers cannot double-spend known quota.
- **Explicit pin notices:** Accepted conserving or burst-guarded pins emit one facts-only stderr line on Turn 1 of a new session (suppressed under JSON, quiet, `/fleet only`, and resumes); rejected/cooldown pins return an admission error.

### Detailed Evaluation, Pooling &amp; Guardrail Notes

- **Multi-dimensional evaluation (no opaque black-box score):** View every model across three 2D Pareto planes, per-tier capability cards, Expected Cost (EC) breakdowns, and Bayesian prior → posterior drift — with sample count and tier coverage shown separately. The selected-class headline is unblended `100 × p_rank` (uncertainty-adjusted reliability), alongside **`Established · Provisional · Est.`** evidence markers (8+ rated · 1–7 rated · 0 rated).
- **Zero cold-start lockout (`p_rank` vs `p_safe`) & exact-arm cross-account pooling:** Newly registered unrated models start from calibrated role/tier priors (`p_rank`) instead of being scored as zero or locked behind conservative bounds (`p_safe`). Identical model/thinking arms across linked accounts share empirical quality evidence while preserving harness-local health and duration adaptation.
- **Scale-invariant pacing across 7d, 14d, and 30d cycles:** Weekly, biweekly (`336h`), and monthly (`720h`) subscription clocks normalize onto a canonical `168h` equivalent curve (`h_equiv`), paired with divide-and-conquer reset buckets (`0–6` day buckets inside 7 days; coarse `6.6 / 6.7 / 6.8` weekly tiers beyond 7 days) so distant monthly resets never churn day by day.
- **Additive `L0` Lookup tier & opt-in `yf benchmark`:** Separate pure lookup, doc/book search, and log summarization (`L0`) from coding and review floors (`L1–L4`), and optionally probe new models with a deterministic local micro-benchmark pack grounded in `agy-fleet-paper` and rolling living benchmarks.
- **Native Windows 11, macOS & Linux:** Full native Windows support via `install.ps1`, `bin/yf.cmd` / `bin/aw.cmd`, Win32 `LockFileEx`, `WinJobObject` / `taskkill /T`, physical-vs-tunnel `ipconfig` classification, and direct Node shim execution — alongside POSIX `install.sh` and pure XDG standalone isolation (no `~/.gemini` created in standalone mode).
- **Lifecycle hygiene & pool controls:** Automatic zero-enabled-agent pool demotion (shows `No enabled agents`, preserves raw telemetry, drops `EXPIRING` priority), Discover `Inactive / Unsubscribed` detection with `Disable pool`, `Re-check disabled`, and `Re-enable pool` actions, `awaiting_clock` / `Start clock` trigger for untouched Antigravity pools, and 6-hour `allowance_unavailable` backoff for unsubscribed CLIs.
- **Warm KV-cache affinity, write safety & 500k context cap:** Per-module sticky sessions (`--module` or inferred from `--owns`, opt out with `--fresh`) reuse warm caches for 24h and auto-rotate on 8 turns, **`min(500k, 80% window)` hard context cap** (120k soft limit on large-window models), branch switches, errors, or lock contention. Safe Turn-1 quota errors fail over once automatically; touched files or Turn 2+ exit **`75` (`HANDOFF_REQUIRED`)**.
- **Cross-family review, dynamic timeouts & headless auto-archiving:** Reviews route to a different model family with a 2-round cap. Activity-aware `--dynamic-timeout` extends while output/tool steps advance and terminates silent stalls early. Headless `agy` worker conversations auto-label and auto-archive (transcripts preserved in Archive) so your main chat sidebar stays clean.
- **Scheduled time windows per pool or model:** Assign weekday, clock-time, and timezone rules to specific quota pools or individual models directly from the Control tab — either **block during window** or **allow only in window** (live `Blocked now` badges appear on the quota overview when restricted).
- **Optional enforced-English inter-agent gate (`/fleet gate`):** Off by default; enable with `/fleet gate on` (policies: `ask`, `auto`, or `deny`) to enforce natural English strictly on agent-to-agent briefs at **zero model tokens**, while keeping your own chat in any preferred language. Reduces non-ASCII token overhead and keeps instructions consistent across English-dominant models (an ergonomic and consistency setting, not a vendor-policy guarantee).

</details>

<details><summary><b>CLI Quota Collection Matrix</b></summary>

Quota collection runs on demand with **zero background polling and zero third-party proxy**. Credentials are never forwarded to any third-party server or persisted in ledgers.

| Pool / CLI | Collection Path | Reset / Edge-State Handling |
|---|---|---|
| `agy` / `agy-3p` (`Antigravity`) | Official `agy usage --json` CLI (single active account, 0 LLM tokens) | Untouched pools with no reset timestamp show **`awaiting_clock`** with an explicit **`Start clock`** action |
| `claude` (`Claude Code`) | Official `claude -p /usage --output-format json --no-session-persistence --model haiku --tools ""` | Supports `5h` and weekly windows; optional scheduled time windows |
| `omp` (`OMP`) | Official `omp usage --json --redact` CLI | Reports provider windows including monthly/biweekly cycle durations when returned |
| `muse` (`Muse`) | Official `muse usage --json` CLI | Structured `no_allowance` / `server_sent_no_usage` sets **`allowance_unavailable`** with 6h collector backoff |
| `gpt-pi` (`Pi` / `openai-codex`) | `pi auth print-bearer-token --provider openai-codex` → direct HTTPS `wham/usage` (redirects blocked) | Separate billing pool from `gpt-omp` unless explicitly linked |
| `codex` (`Codex CLI`) | Local `$CODEX_HOME/auth.json` (`~/.codex/auth.json`) `access_token` → direct HTTPS `wham/usage` (redirects blocked) | Skips `auth_mode == "apikey"` automatically |
| Pools with missing reset / disabled agents | Local state + `RESET_UNKNOWN` / `No enabled agents` guards | `RESET_UNKNOWN` earns zero expiry discount; zero-enabled-agent pools keep telemetry but demote to last |

Automated usage remains subject to each provider's terms of service.

</details>

<details><summary><b>Capability Testing (L0–L4, opt-in Lx &amp; Living Leaderboards)</b></summary>

- **Additive `L0` Lookup / Search rung:** Keeps `L1–L4` contracts and the `4×5` Dispatch Ladder untouched while letting `scout` (and custom `min_tier=1` roles) explicitly tag trivial doc/book lookup, extraction, and summarization as `--complexity-tier L0` — strictly rejected on `fast-task`, `project-coding`, `review`, and `advisor` floors.
- **Opt-in local micro-benchmark (`yf benchmark` / `yf bench`):** Zero background token spend. Runs 5 compact, deterministic, zero-network probes (`L0-lookup`, `L1-format`, `L2-bugfix`, `L3-invariant`, `L4-audit`) defined in [`defaults/benchmark_probes.json`](defaults/benchmark_probes.json) inside isolated temp dirs in `--stateless` mode, computing worker-first capability boundaries without penalizing fast `L0/L1/L2` models for missing `L4`.
- **Weak decaying hint, never a permanent override:** Stored in `$AGY_BUDGET_DIR/benchmarks.jsonl` (`ev: "micro_bench"`). Only **compatible `micro_bench` records** nudge **unrated (`local_rated_count == 0`)** starter priors with clamped weight `k_bench ∈ [0.5, 3.0]` on exact matching thinking arms (never extrapolating `xhigh` to `low` or leaking generic records; stale alias shifts and timed-out tiers are excluded) while staying labeled `Est.` — local production ratings take over immediately once observed.
- **Auto-fetched living leaderboards & relative anchor positioning (0 routing weight):** Opt-in `Fetch` pulls zero-key snapshots from **`tbench.ai` (Terminal-Bench)**, **Artificial Analysis Coding Agent Index**, and **LiveBench 2.0** (`livebench.ai`) into `$AGY_BUDGET_DIR/benchmark-cache/<source>/` (latest 2 snapshots retained, atomic swap, `24h` TTL / `ETag`, zero `eval`). Confirmed `external_ref` and manual `external_hint` records have **zero effective routing weight** — they only position a model **relative to your own registered anchors** within the same snapshot/cohort (CI-aware ties, Kendall $\tau_b$ rank agreement, no fractional `L2.7` interpolation).
- **Same-thinking & multi-thinking sweeps:** Run up to 3 thinking levels sequentially in one job (uniform `180s` default timeout per probe for sweeps, separate `✓ / ✕ / ⏱` display, per-arm `arms[]` preserved without overwriting `default_thinking` Baseline).
- **24h conditional refresh & unrated-only matching:** Running `yf benchmark refresh` (or the WebUI `Fetch` button) conditionally revalidates zero-key snapshots from **`Terminal-Bench` (`tbench.ai`)**, **`AA Coding` (Artificial Analysis Coding Agent Index)**, and **`LiveBench 2.0` (`livebench.ai`)** under a `24h` TTL / `ETag` policy (`--source` selects `tbench`, `aa`, `livebench`, or `all`; `--force` bypasses cache). After a successful refresh, automatic matching applies to **unrated models only** (`local_rated_count == 0`): single exact/alias matches (or multi-effort candidates uniquely resolved by `default_thinking`) bind automatically, while fuzzy-only or ambiguous matches stay `needs_confirm` — all with **`0` routing weight**.
- **Opt-in `Lx` frontier probes (`0` routing weight):** Beyond `L0–L4`, three open-ended, execution-graded calibration probes — `Lx-recovery` (transactional store crash recovery), `Lx-schema` (JSON Schema Draft 2020-12 evaluator repair), and `Lx-protocol` (replicated state-machine protocol repair) — are defined in [`defaults/frontier/manifest.json`](defaults/frontier/manifest.json) (`frontier-v1`). List them with `yf benchmark frontier-list` and run them explicitly with `yf benchmark frontier <agent>`; they are benchmark-only (`routing_weight: 0.0`) and never touch `L0–L4` tiers, `max_tier`, `benchmarks.jsonl`, or routing priors.

</details>

<details><summary><b>Everyday Commands Reference</b></summary>

| Command | Purpose |
|---|---|
| `yf run --role project-coding --owns scripts/ -- "..."` | Route and execute a scoped write task with warm sticky sessions |
| `yf run --role review -- "..."` | Route a read-only cross-family review |
| `yf plan --role scout --complexity-tier L0` | Preview lookup/search routing on the additive `L0` tier |
| `yf plan --role project-coding --specialty backend-systems` | Preview the live decision policy without spawning a worker |
| `yf budget --brief` | Inspect pool economics, weekly opportunity, and 5h/reset guards (`--refresh` polls CLIs) |
| `yf benchmark list` / `yf benchmark status` | Inspect `L0–L4` probes, living benchmarks, and recorded agent boundaries |
| `yf benchmark run <agent> --tiers L0,L1,L2` | Opt-in capability-boundary probe run (`--dry-run` previews without writing) |
| `yf benchmark record-hint <agent> --source "..."` | Store a version-stamped external benchmark hint (`--coding-score`, `--tps`, `--ttft-s`) |
| `yf benchmark refresh` | Refresh `Terminal-Bench`, `AA Coding`, and `LiveBench 2.0` snapshots with `24h` TTL / `ETag` conditional requests (`--source` selects one feed, `--force` bypasses cache) and auto-match unrated models |
| `yf benchmark compare --thinking <lvl>` | Compare agents on the exact same thinking arm (`<lvl>`) from recorded benchmark runs |
| `yf benchmark frontier-list` | List the opt-in `frontier-v1` `Lx` probes (`Lx-recovery`, `Lx-schema`, `Lx-protocol`); run them with `yf benchmark frontier <agent>` (`0` routing weight) |
| `yf discover --json` | Detect installed CLIs, native thinking levels, and inactive/disabled pools |
| `yf inspect <run_id>` / `yf rate <run_id> clean --user` | Inspect telemetry or record ground-truth rating (`clean`, `rework`, `takeover`, `fail`) |
| `yf workflow status` / `yf workflow done accepted` | Track review rounds and close workflows |
| `yf panel` / `yf panel pair` | Open `http://127.0.0.1:18920` locally or pair a phone over LAN / TUN |
| `/fleet gate on` / `/fleet gate off` | Toggle the optional zero-token English inter-agent prompt gate |

</details>

> **Tip — User rules vs. plugin rule:** Copy [`defaults/AGENTS.example.md`](defaults/AGENTS.example.md) into your own global or project instruction file (e.g. `~/.gemini/config/GEMINI.md` or `<repo>/AGENTS.md`) to add optional language and review-gating rules; it is separate from the auto-loaded plugin rule [`rules/AGENTS.md`](rules/AGENTS.md), whose roster block is refreshed via `scripts/agent-registry.py sync-rules`.

<details><summary><b>Mobile &amp; Remote Access (LAN &amp; TUN)</b></summary>

By default, `yf panel` binds strictly to `127.0.0.1:18920`.

- **Same Wi-Fi (no server):** `/fleet lan` (or `yf panel --lan && yf panel pair`). Detects physical adapters automatically on macOS/Linux (`en*`, `eth*`, `wlan*`) and Windows (`ipconfig` physical vs tunnel classification). Open the printed URL on your phone and enter the 10-minute 6-digit pairing code (30-day session, revoke anytime with `--revoke`).
- **Remote access over TUN:** Virtual TUN adapters are blocked by default until allowed explicitly with `--networks <cidr>`:
  - *Tailscale:* `/fleet lan --networks 100.64.0.0/10`
  - *Self-hosted WireGuard / ZeroTier:* `/fleet lan --networks 10.66.0.0/24` (replace with your subnet). Never expose port `18920` directly to the public internet.
- **Temporary SSH tunnel:** `ssh -L 18920:127.0.0.1:18920 <host>`.

</details>

## Technical Report & Field Notes

Observations from **719 personal daily runs** across 8 subscription pools, plus offline replay on `CodeRouterBench` (single-user workload, not a randomized trial):

| Metric | Observation | Source |
|---|---|---|
| Rolling-window replay | `CodeRouterBench` (3,095 tasks, 20 paired seeds): expiring surplus use `7.7% → 85.9%` (`ood176`), `15.5% → 94.5%` (`id_test`); `fleet-sim` Utility `71.94` vs `60.51` (price-greedy), single-pool stall `81.28%` | Offline simulator |
| Warm cache affinity | `91.7%` median warm KV-cache hit rate | Session cache telemetry |
| Cross-family review | `22.6%` of self-claimed-clean reviewed runs downgraded (`14 / 62`) | Cross-family review logs |
| Dynamic timeouts | `20.4% → 1.2%` timeout rate (`41` runs finished past base limit) | Before/after personal logs |

Full methods, bounds, ablations, negative results, and offline verification scripts: [`kid0114/agy-fleet-paper`](https://github.com/kid0114/agy-fleet-paper) · DOI [10.5281/zenodo.25654099](https://doi.org/10.5281/zenodo.25654099).

```bash
git clone https://github.com/kid0114/agy-fleet-paper.git
cd agy-fleet-paper
./reproduce.sh --verify-only
```

## Roadmap

- **Subscription overlap and redundancy (planned):** Use historical runs to distinguish overlapping coverage, underused subscriptions, and potentially redundant plans by task type and complexity tier (`L0–L4`).

## Community, Scope & License

Join the community for setup help, routing configs, and release notes: QQ Group 1055633829 — see [docs/QQ-GROUP.md](docs/QQ-GROUP.md).

YieldFleet invokes your installed official CLIs directly with zero API proxy or traffic forwarding, and syncs native Antigravity hooks in observation-only mode. It does not modify auth headers or bypass quotas. `scripts/fleet-sandbox.sh` isolates env vars and temp dirs for trusted tests — it is not an OS kernel sandbox for untrusted code. Use only with subscriptions you are authorized to run, subject to each provider's terms of service.

[MIT License](LICENSE).
