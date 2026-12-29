<div align="center">

# YieldFleet — Plugin-Level Dynamic Economic Multi-Agent Router

**Drop-in plugin for flat-rate coding subscriptions — zero client fork, zero API proxy**

A **plugin-level** coding agent orchestrator and **dynamic economic** router for Claude Code, OpenAI Codex CLI, Kimi, OMP, Muse, Pi, and Google Antigravity. Instead of static model tables or metered proxy servers, it plugs directly into the official CLIs you already use — dynamically balancing rolling 5-hour and weekly/biweekly/monthly quota limits, live Bayesian quality (`p_rank`), warm KV-cache sticky sessions, cross-family code review, `L0–L4` capability-boundary probing, and a desktop/mobile WebUI. Pure Python 3.9+ standard library, zero external dependencies.

<sub>Plugin-Level &amp; Non-Invasive &nbsp;|&nbsp; Dynamic Economic Routing &nbsp;|&nbsp; Antigravity Plugin · Pi Package · Standalone CLI &nbsp;|&nbsp; macOS · Linux · Windows 11</sub>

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
  <a href="#highlights">Highlights</a> ·
  <a href="#screenshots">Screenshots</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="#cli-quota-collection-matrix">Quota Matrix</a> ·
  <a href="#routing-economics--safety">Economics</a> ·
  <a href="#capability-testing-l0--yf-benchmark">Benchmarks</a> ·
  <a href="#mobile--remote-webui">Mobile &amp; TUN</a> ·
  <a href="#technical-report">Paper</a>
</p>

<br />

<a href="docs/images/budget-en.png"><img src="docs/images/budget-en.png" alt="YieldFleet multi-pool 5h/7d quota overview and live KPI dashboard" width="100%" /></a>
<br /><sub><i>Live WebUI quota overview: rolling 5h/7d/monthly bars, <code>5h guard</code> / <code>No enabled agents</code> badges, <code>~X% left at reset</code> projections, and active worker KPIs.</i></sub>

</div>

---

> **Primary reference runtime:** Most day-to-day testing and live experiments run inside **Google Antigravity** (`agy` CLI / Desktop / Remote Control), where all plugin hooks (`PreInvocation`, `PreToolUse` check-in timeout override & English gate, `PostToolUse`, and `Stop` native telemetry sync) are active end-to-end. Pi (`adapters/pi/yieldfleet.ts`) and standalone CLI modes are supported adapters; Pi's synchronous `tool_call` hook enforces focus-pool, time-window, and language gates, without Antigravity's async `NotificationTimeoutSeconds` timer override.

**Start with automatic routing** (`yf` and `aw` are interchangeable):

```bash
yf run --role project-coding --owns scripts/ -- "Implement feature X."
yf run --role review -- "Review the current changes."
yf plan --role project-coding
yf budget --brief
```

`run` selects and executes; `plan` previews the exact same decision policy without spawning a worker. Explicit pins such as `yf sol -- "Implement feature X."` are overrides: they keep the requested agent or return an admission error — never silently substitute another model.

## What "Plugin-Level Dynamic Economics" Means

- **Plugin-level (non-invasive drop-in):** Not an Electron desktop app, not an IDE fork, and not an HTTP proxy. YieldFleet installs directly as a lightweight **plugin** inside Google Antigravity (`agy-fleet`), a native Pi Package (`yieldfleet`), or a standalone CLI (`yf` / `aw`) invoking the official CLIs already authenticated on your machine — zero runtime bloat, zero traffic forwarding.
- **What "Dynamic" means (four live axes, zero static tables):**
  1. **Dynamic capability (`p_rank`):** Starts from calibrated priors and updates online via Bayesian posteriors from real outcomes (`clean` / `rework` / `takeover` / `fail`), latency, and timeout rates — stronger arms earn more work; degrading ones step back automatically.
  2. **Dynamic economics (rolling window `λ`):** Each pool's effective cost continuously adjusts with live headroom — tightening as 5h burst drops (`50% → 20%`) and relaxing as expiring weekly/biweekly/monthly surplus nears reset (`h_equiv`), rather than chasing static per-token API list prices.
  3. **Dynamic latency & timeout calibration:** Estimated duration and wait-time cost update from observed completion times, while workload-level calibration (`g_role ∈ [1.0, 2.5]`) raises expected latency automatically when real tasks consistently run longer than prior estimates; at runtime, `--dynamic-timeout` extends while steps progress and cuts silent stalls early.
  4. **Dynamic workflow combos:** Cross-family review and `orchestrator → executor → reviewer` combinations adapt online from your actual ledger instead of hard-coding one model pair forever.
- **Why "YieldFleet" (yield management, not DeFi):** Unused subscription quota expires at reset with zero carryover. *Yield* means airline/hotel-style perishable-capacity management — turning paid subscription time windows into finished engineering work before reset — and *Fleet* is the mix of local coding-agent CLIs coordinated together.

## Highlights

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

## Screenshots

See the [**full 16-pair EN/ZH gallery & docs index (`docs/README.md`)**](docs/README.md) for every view including Expected Cost breakdowns, Bayesian replay, Combos flow/scatter, Usage Heatmap, and Agent Registration Drawer.

<table>
  <tr>
    <td width="33.3%" align="center" valign="top">
      <a href="docs/images/ladder-desktop-en.png"><img src="docs/images/ladder-desktop-en.png" alt="4x5 L1-L4 Dispatch Ladder Grid" width="100%" /></a>
      <br /><sub><b>4×5 Dispatch Ladder (<code>100 × p_safe</code>)</b></sub>
    </td>
    <td width="33.3%" align="center" valign="top">
      <a href="docs/images/ladder-mobile-en.png"><img src="docs/images/ladder-mobile-en.png" alt="Mobile Dispatch Ladder Bands" width="100%" /></a>
      <br /><sub><b>Mobile Dispatch Ladder (<code>390px</code>)</b></sub>
    </td>
    <td width="33.3%" align="center" valign="top">
      <a href="docs/images/pareto-en.png"><img src="docs/images/pareto-en.png" alt="Role x Specialty Pareto Frontier" width="100%" /></a>
      <br /><sub><b>Pareto Frontier (Speed × Quality)</b></sub>
    </td>
  </tr>
  <tr>
    <td width="33.3%" align="center" valign="top">
      <a href="docs/images/runs-en.png"><img src="docs/images/runs-en.png" alt="Live Worker Runs and Dynamic Timeouts" width="100%" /></a>
      <br /><sub><b>Live Runs &amp; Dynamic Timeouts</b></sub>
    </td>
    <td width="33.3%" align="center" valign="top">
      <a href="docs/images/combos-en.png"><img src="docs/images/combos-en.png" alt="Multi-Agent Combos Flow" width="100%" /></a>
      <br /><sub><b>Multi-Agent Combos Flow</b></sub>
    </td>
    <td width="33.3%" align="center" valign="top">
      <a href="docs/images/mobile-budget-en.png"><img src="docs/images/mobile-budget-en.png" alt="Mobile Quota View" width="100%" /></a>
      <br /><sub><b>Mobile Quota View (LAN / TUN)</b></sub>
    </td>
  </tr>
  <tr>
    <td width="33.3%" align="center" valign="top">
      <a href="docs/images/guardrails-en.png"><img src="docs/images/guardrails-en.png" alt="Scheduled Time Windows and English Gate" width="100%" /></a>
      <br /><sub><b>Time Windows &amp; English Gate</b></sub>
    </td>
    <td width="33.3%" align="center" valign="top">
      <a href="docs/images/ec-breakdown-en.png"><img src="docs/images/ec-breakdown-en.png" alt="5-Component Expected Cost Breakdown" width="100%" /></a>
      <br /><sub><b>Expected Cost (EC) Breakdown</b></sub>
    </td>
    <td width="33.3%" align="center" valign="top">
      <a href="docs/images/agents-drawer-en.png"><img src="docs/images/agents-drawer-en.png" alt="Role-First Agent Registration Drawer" width="100%" /></a>
      <br /><sub><b>Role-First Agent Drawer</b></sub>
    </td>
  </tr>
</table>

> **Environment & branding note:** Screenshots come from daily dogfooding with Google Antigravity as the main orchestrator, so the top-left brand displays `agy-yfleet`. It adapts automatically to your host: `pi-yfleet` under Pi, `<host>-yfleet` via `FLEET_HOST`, or `YieldFleet` in standalone CLI mode.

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

## CLI Quota Collection Matrix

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

## Routing Economics & Safety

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

## Capability Testing (`L0` + `yf benchmark`)

- **Additive `L0` Lookup / Search rung:** Keeps `L1–L4` contracts and the `4×5` Dispatch Ladder untouched while letting `scout` (and custom `min_tier=1` roles) explicitly tag trivial doc/book lookup, extraction, and summarization as `--complexity-tier L0` — strictly rejected on `fast-task`, `project-coding`, `review`, and `advisor` floors.
- **Opt-in local micro-benchmark (`yf benchmark` / `yf bench`):** Zero background token spend. Runs 5 compact, deterministic, zero-network probes (`L0-lookup`, `L1-format`, `L2-bugfix`, `L3-invariant`, `L4-audit`) defined in [`defaults/benchmark_probes.json`](defaults/benchmark_probes.json) inside isolated temp dirs in `--stateless` mode, computing worker-first capability boundaries without penalizing fast `L0/L1/L2` models for missing `L4`.
- **Weak decaying hint, never a permanent override:** Stored in `$AGY_BUDGET_DIR/benchmarks.jsonl` (`ev: "micro_bench"`). Only **compatible `micro_bench` records** nudge **unrated (`local_rated_count == 0`)** starter priors with clamped weight `k_bench ∈ [0.5, 3.0]` on exact matching thinking arms (never extrapolating `xhigh` to `low` or leaking generic records; stale alias shifts and timed-out tiers are excluded) while staying labeled `Est.` — local production ratings take over immediately once observed.
- **Auto-fetched living leaderboards & relative anchor positioning (0 routing weight):** Opt-in `Fetch` pulls zero-key snapshots from **`tbench.ai` (Terminal-Bench)**, **Artificial Analysis Coding Agent Index**, and **LiveBench 2.0** (`livebench.ai`) into `$AGY_BUDGET_DIR/benchmark-cache/<source>/` (latest 2 snapshots retained, atomic swap, `24h` TTL / `ETag`, zero `eval`). Confirmed `external_ref` and manual `external_hint` records have **zero effective routing weight** — they only position a model **relative to your own registered anchors** within the same snapshot/cohort (CI-aware ties, Kendall $\tau_b$ rank agreement, no fractional `L2.7` interpolation).
- **Same-thinking & multi-thinking sweeps:** Run up to 3 thinking levels sequentially in one job (uniform `180s` default timeout per probe for sweeps, separate `✓ / ✕ / ⏱` display, per-arm `arms[]` preserved without overwriting `default_thinking` Baseline).

## Everyday Commands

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
| `yf discover --json` | Detect installed CLIs, native thinking levels, and inactive/disabled pools |
| `yf inspect <run_id>` / `yf rate <run_id> clean --user` | Inspect telemetry or record ground-truth rating (`clean`, `rework`, `takeover`, `fail`) |
| `yf workflow status` / `yf workflow done accepted` | Track review rounds and close workflows |
| `yf panel` / `yf panel pair` | Open `http://127.0.0.1:18920` locally or pair a phone over LAN / TUN |
| `/fleet gate on` / `/fleet gate off` | Toggle the optional zero-token English inter-agent prompt gate |

## Mobile & Remote WebUI

By default, `yf panel` binds strictly to `127.0.0.1:18920`.

- **Same Wi-Fi (no server):** `/fleet lan` (or `yf panel --lan && yf panel pair`). Detects physical adapters automatically on macOS/Linux (`en*`, `eth*`, `wlan*`) and Windows (`ipconfig` physical vs tunnel classification). Open the printed URL on your phone and enter the 10-minute 6-digit pairing code (30-day session, revoke anytime with `--revoke`).
- **Remote access over TUN:** Virtual TUN adapters are blocked by default until allowed explicitly with `--networks <cidr>`:
  - *Tailscale:* `/fleet lan --networks 100.64.0.0/10`
  - *Self-hosted WireGuard / ZeroTier:* `/fleet lan --networks 10.66.0.0/24` (replace with your subnet). Never expose port `18920` directly to the public internet.
- **Temporary SSH tunnel:** `ssh -L 18920:127.0.0.1:18920 <host>`.

## Comparison with Related Tools

| Aspect | YieldFleet | API Gateways (LiteLLM / OpenRouter) | Worktree GUIs (T3 Code / Orca) |
|---|---|---|---|
| Footprint | Python 3.9+ stdlib CLI + local WebUI (no Electron/Node/pip) | Local or hosted HTTP proxy | Electron / desktop GUI |
| Main role | Outcome-adaptive routing across rolling 5h/7d/30d subscription pools | Metered HTTP API routing | Git worktree & interactive session UI |
| Model assignment | Dynamic online selection (`p_rank` + live pacing) | Caller-specified or static fallback | Primarily manual per session/worktree |
| Context reuse | 24h sticky warm sessions (500k cap) + KV-cache affinity | Provider prompt caching | Branch / worktree state |
| Safety & review | Turn-1 failover, `--owns`, exit `75`, 2-round cross-family review | Request retries/timeouts | Human diff review |

## Technical Report & Personal Logs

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

## Scope, Local Execution & License

YieldFleet invokes your installed official CLIs directly with zero API proxy or traffic forwarding, and syncs native Antigravity hooks in observation-only mode. It does not modify auth headers or bypass quotas. `scripts/fleet-sandbox.sh` isolates env vars and temp dirs for trusted tests — it is not an OS kernel sandbox for untrusted code. Use only with subscriptions you are authorized to run, subject to each provider's terms of service.

[MIT License](LICENSE).
