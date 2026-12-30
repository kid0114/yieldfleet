# YieldFleet Documentation & Screenshot Index

[Back to English README](../README.md) · [返回简体中文 README](../README_zh.md) · [Technical Report (`agy-fleet-paper`)](https://github.com/kid0114/agy-fleet-paper)

This index organizes YieldFleet's technical references, architecture notes, and complete bilingual (`EN` / `ZH`) WebUI screenshot library so the top-level READMEs stay concise and scannable.

---

## Documentation Map

| File | Scope |
|---|---|
| [`../README.md`](../README.md) | English overview, Quickstart (`macOS / Linux / Windows`), CLI quota matrix, routing economics, `L0` + `yf benchmark`, and launch benchmarks |
| [`../README_zh.md`](../README_zh.md) | Simplified Chinese overview mirroring `README.md` |
| [`METRICS_AND_CHARTS.md`](METRICS_AND_CHARTS.md) | Complete specification of Expected Cost (EC), Pareto planes, Bayesian capability posteriors, Execution Reliability, and WebUI chart calculations |
| [`QQ-GROUP.md`](QQ-GROUP.md) | Community QQ group (`1055633829`) and QR code |
| [`../defaults/benchmark_probes.json`](../defaults/benchmark_probes.json) | Versioned `L0–L4` capability-boundary micro-benchmark probe pack, scoring rules, and living-benchmark references (`AA Coding Agent Index v2.1`, `LiveBench 2.0`, `SWE-bench Pro`, `Terminal-Bench`) |
| [`../defaults/routing.json`](../defaults/routing.json) | Default routing policy parameters, `L0–L4` tier bands, burn floors, and role/specialty settings |
| [`../defaults/AGENTS.example.md`](../defaults/AGENTS.example.md) | Optional, sanitized user-level rules template to copy into your own global or project instruction file (`GEMINI.md` / `AGENTS.md` / `CLAUDE.md`) — never auto-loaded and safe to customize |
| [`../rules/AGENTS.md`](../rules/AGENTS.md) | Auto-loaded YieldFleet plugin rule (dispatch policy, worker briefs, review gates, `/fleet gate`); its agent roster block is refreshed via `scripts/agent-registry.py sync-rules` — do not overwrite with your user rules |
| [`../install.sh`](../install.sh) | POSIX installer (`--mode standalone` / `--mode agy-plugin`, `--dry-run`, `--uninstall`, `--purge`) |
| [`../install.ps1`](../install.ps1) | Native Windows installer (`-Mode standalone` / `-Mode agy-plugin`, `-DryRun`, `-Uninstall`, `-CliName`) |
| [`../scripts/check-oss-hygiene.py`](../scripts/check-oss-hygiene.py) | Repository hygiene verifier (ensures zero leaked local paths, emails, IPs, or secrets) |

---

## Complete WebUI Screenshot Gallery

All screenshots are captured from live local runs with sanitized identifiers (zero emails, local paths, IP addresses, session IDs, or tokens). Click any thumbnail to open the full-resolution PNG.

### 1. Quota Overview, Mobile & Control Plane

| View | English (`EN`) | Simplified Chinese (`ZH`) |
|---|---|---|
| **Multi-Pool 5h/7d Quota Overview** (live `5h guard`, `No enabled agents`, `~X% left at reset`, pricing bar) | [![Budget EN](images/budget-en.png)](images/budget-en.png) | [![Budget ZH](images/budget-zh.png)](images/budget-zh.png) |
| **Control & Dispatch Ladder** (burn-pool focus, English gate, policy controls, routing roles) | [![Control EN](images/control-en.png)](images/control-en.png) | [![Control ZH](images/control-zh.png)](images/control-zh.png) |
| **Dispatch Ladder Grid — Desktop** (`4×5` `L1–L4` matrix, `100 × p_safe`, uniform `●/◐/○` evidence rings) | [![Ladder Desktop EN](images/ladder-desktop-en.png)](images/ladder-desktop-en.png) | [![Ladder Desktop ZH](images/ladder-desktop-zh.png)](images/ladder-desktop-zh.png) |
| **Dispatch Ladder Bands — Mobile** (`390px` flattened layout, single-line accordions, straight `3px` tier rails) | [![Ladder Mobile EN](images/ladder-mobile-en.png)](images/ladder-mobile-en.png) | [![Ladder Mobile ZH](images/ladder-mobile-zh.png)](images/ladder-mobile-zh.png) |
| **Mobile Quota View** (paired over LAN / TUN, zero horizontal overflow) | [![Mobile Budget EN](images/mobile-budget-en.png)](images/mobile-budget-en.png) | [![Mobile Budget ZH](images/mobile-budget-zh.png)](images/mobile-budget-zh.png) |
| **Twin-Phone Overview & Scoring Cards** (quota bars + model scoring cards) | [![Mobile Twin EN](images/mobile-en.png)](images/mobile-en.png) | [![Mobile Twin ZH](images/mobile-zh.png)](images/mobile-zh.png) |
| **Guardrails & Time Windows** (weekday/timezone block-or-allow rules, English gate, check-in cadence) | [![Guardrails EN](images/guardrails-en.png)](images/guardrails-en.png) | [![Guardrails ZH](images/guardrails-zh.png)](images/guardrails-zh.png) |

### 2. Multi-Dimensional Evaluation, Economics & Combos

| View | English (`EN`) | Simplified Chinese (`ZH`) |
|---|---|---|
| **Role × Specialty Pareto Frontier** (Speed × Quality, Cost × Quality, Cost × Speed planes with `1.0×` deadline cutoffs) | [![Pareto EN](images/pareto-en.png)](images/pareto-en.png) | [![Pareto ZH](images/pareto-zh.png)](images/pareto-zh.png) |
| **Per-Tier Model Capability Cards** (per-tier score, rank, `n`, evidence markers, coverage) | [![Overall Score EN](images/overall-score-en.png)](images/overall-score-en.png) | [![Overall Score ZH](images/overall-score-zh.png)](images/overall-score-zh.png) |
| **5-Component Expected Cost (EC) Breakdown** (quota-eq, wait, timeout clip, rework/escalation, takeover + #1 vs #2 rationale) | [![EC Breakdown EN](images/ec-breakdown-en.png)](images/ec-breakdown-en.png) | [![EC Breakdown ZH](images/ec-breakdown-zh.png)](images/ec-breakdown-zh.png) |
| **Bayesian Prior → Posterior & Expectation Δ** (interactive replay + 3-axis deviation with 90% CI) | [![Bayesian EN](images/insights-bayesian-en.png)](images/insights-bayesian-en.png) | [![Bayesian ZH](images/insights-bayesian-zh.png)](images/insights-bayesian-zh.png) |
| **Multi-Agent Combos Branching Flow** (`Orchestrator → Worker → Reviewer` online flow) | [![Combos EN](images/combos-en.png)](images/combos-en.png) | [![Combos ZH](images/combos-zh.png)](images/combos-zh.png) |
| **Multi-Agent Combos 2D Pareto Scatter** (with 95% credible intervals) | [![Combos Scatter EN](images/combos-scatter-en.png)](images/combos-scatter-en.png) | [![Combos Scatter ZH](images/combos-scatter-zh.png)](images/combos-scatter-zh.png) |
| **Main Orchestrator Scorecard** (Workflow Engineering Utility v2 & distinct-session leverage) | [![Main Orchestrator EN](images/insights-main-en.png)](images/insights-main-en.png) | [![Main Orchestrator ZH](images/insights-main-zh.png)](images/insights-main-zh.png) |

### 3. Execution Telemetry, Discovery & Usage History

| View | English (`EN`) | Simplified Chinese (`ZH`) |
|---|---|---|
| **Live Runs & Dynamic Timeouts** (streaming worker steps, timeout extensions, session-grouped ledger) | [![Runs EN](images/runs-en.png)](images/runs-en.png) | [![Runs ZH](images/runs-zh.png)](images/runs-zh.png) |
| **Execution Reliability & Speed/Depth** (on-time vs renewed vs stalled, net TPS p50, TTFT p50, thinking ratio) | [![Reliability EN](images/insights-reliability-en.png)](images/insights-reliability-en.png) | [![Reliability ZH](images/insights-reliability-zh.png)](images/insights-reliability-zh.png) |
| **Role-First Agent Registration Drawer** (`Auto / Light / Worker / Senior / Reviewer / Custom` with Prior S0 preview) | [![Agents Drawer EN](images/agents-drawer-en.png)](images/agents-drawer-en.png) | [![Agents Drawer ZH](images/agents-drawer-zh.png)](images/agents-drawer-zh.png) |
| **16-Week Multi-CLI Usage Heatmap** (daily model/source breakdown & cache hit rate) | [![Heatmap EN](images/heatmap-en.png)](images/heatmap-en.png) | [![Heatmap ZH](images/heatmap-zh.png)](images/heatmap-zh.png) |
| **Social Preview Card** | [![Social Preview](images/social-preview.png)](images/social-preview.png) | — |
