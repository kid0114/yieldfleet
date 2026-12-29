# Metrics and Charts Reference

Quick developer reference for the `agy-fleet` local control panel. All definitions are grounded in `scripts/fleet_metrics.py`, `scripts/agent-budget.py`, `scripts/agent-routing.py`, and `static/panel.html`.

---

## 1. 5 Tabs at a Glance

| Tab | Internal name | Answers the question |
|-----|---------------|----------------------|
| **Budget** | `budget` | What quota do I have right now, which pools are in burn/conserve/cooldown, and what did usage look like over the last 5–16 weeks? |
| **Control** | `control` | What are the active routing policy levers — focus pool, burn guard, auto-trial, cross-family review, scoring engine, custom roles/specialties? |
| **Insights** | `insights` | How efficient, reliable, fast, and cheap is each agent/thinking/role variant in practice? |
| **Agents** | `agents` | What agents are registered, what pools/routes/thinking levels do they use, and are there newly discovered models to add? |
| **Runs** | `workers` | What is currently running and what do the recent dispatch ledger rows look like? |

---

## 2. Charts & Widgets Reading Guide

### Daily Usage Heatmap

Located in **Budget → Usage heatmap**.

| Control | Options | Effect |
|---------|---------|--------|
| Scope | `All CLIs` / `Fleet only` | Count all local CLI histories (`claude`, `omp`, `pi`, `codex`, `kimi-code`) plus `agy-fleet` ledger runs, or only ledger-dispatched runs. |
| AGY filter | `No AGY` / `+ Delegated AGY` / `+ Main AGY` | Exclude Antigravity; include delegated `agy`/`agy-3p` ledger runs; or also add coarse main-agent Antigravity session totals deduplicated by session ID. |
| Metric | `Tokens` / `Cost` / `Turns` | Daily aggregate: `in_total`+`out` tokens, `cost_api_eq`, or number of ledger turns/runs. |
| Window | `5w` / `16w` | Number of weeks shown in the calendar column. |
| Matrix view | `7d` / `30d` / `16w` / `All` | Model × CLI matrix with the same color bucketing. |

Colors use five fixed quantile buckets (`lv1`–`lv4`) from the daily minimum to maximum. Empty days are blank, not zero. Cost cells without any priced runs show `supported=false` and are not counted in the row total.

### Role × Specialty Efficiency Frontier (Pareto)

Located in **Insights → Role × Specialty Efficiency Frontier**. Each dot is an `(agent_id, thinking)` candidate scored by `scripts/agent-routing.py` and rendered by `static/panel.js`.

| Element | Meaning |
|---------|---------|
| **X-axis** | `est_dur_s / effective_deadline_s`. `1.0x` is the vertical guide line; values > 1 predict the mean landing past the role deadline. |
| **Y-axis** | `Modeled clean (%)` = `p_clean` from `_evidence()`; Bayesian blend of trusted clean outcomes with a tier prior (`TIER_PRIORS`). |
| **Winner halo** | Active recommended pair from the live routing evaluation. |
| **Measured frontier** | Non-dominated dots passing the active frontier gate (see below), connected by a dashed line; below-gate candidates stay as hollow/dashed reference dots. |
| **Prior dots** | `n = 0`: untried, scored from priors; hidden unless **Show priors** is enabled. |
| **Unavailable squares** | Hollow squares for gated-out `cooldown` and `time_window` models (e.g. a pool blocked outside its 09:00–23:30 schedule): hover reads **Cooldown (unavailable)** vs **Outside time window (unavailable)**; toggled by **Show unavailable (cooldown/schedule)**; never on the frontier or the winner. Off-focus diamonds likewise cover both `focus_pool` and `excluded_pool` gating. |
| **Censored-only strip** | Dots with active clips but zero completions (`censored_n > 0`, `completed_n = 0`); duration is extrapolated (`est_dur_s*`) and they are excluded from the measured frontier. |
| **Facets vs Overlay** | `Facets`: one SVG per selected role. `Overlay`: all selected roles normalized to the same deadline. |
| **Label modes** | `Smart` = winner + pinned + frontier endpoints + non-overlapping measured dots; `All` = every dot; `Winner` = winner + all Pareto-optimal frontier points + pinned dots (guaranteed top-priority placement so frontier labels remain visible even if the routing winner is hidden). |
| **Filters** | Synchronized with the Dashboard role pills, specialty dropdown, **Complexity** segmented filter (`All / L1 / L2 / L3 / L4` — also mirrored inline as `.rt-pareto-tier-seg` inside the Insights Pareto toolbar with bidirectional sync), and (for routing preview) role/agent/thinking filters in **Control**. When a worker complexity tier (`L1`–`L4`) is selected in **Insights → Workers**, `complexity_tier=<tier>` is passed to `/api/usage` slices and `/api/routing/preview` (isolated from the **Control** tab routing state), and an active-tier badge pill appears on the Pareto toolbar. |

**Multi-Axis Pareto (persisted: `agy-fleet-pareto-axes`, default `speed_quality`).** Top-left is always the Pareto-optimal corner across all three views:

| Axis view | X (lower = left = better) | Y | Notes |
|-----------|---------------------------|---|-------|
| `speed_quality` — **Speed × Quality** | Duration, or ratio to deadline in Facets/Overlay | Modeled clean % (higher = top) | Keeps the deadline vertical line |
| `cost_quality` — **Cost × Quality** | Active unit cost | Modeled clean % (higher = top) | No deadline line; `$x.xx` ticks |
| `cost_speed` — **Cost × Speed** | Active unit cost | Est. duration, **inverted so faster is at the top** (lower duration dominates; `scale.yHigherBetter === false`) | No deadline line |

Active unit cost = `sub_amortized_usd` when `pricing_source === 'subscription_plan'` and finite, else `direct_api_usd`. Hover cards show `conv_n` and the active unit cost alongside duration, deadline ratio, and modeled clean %. An always-visible X-axis **Log / Linear** toggle controls the scale across all three axes: Cost axes persist to `agy-fleet-pareto-cost-scale` (default `log`, transforming X via `log1p(max(0, x) / 0.05)` with non-overlapping dollar ticks) while **Speed × Quality** persists to `agy-fleet-pareto-speed-scale` (default `linear`; `log` transforms ratio via `log1p(x / 0.25)` or seconds via `log1p(x / 30)` and maps the deadline line through the same `xOf`). `paretoFrontierSet()` always compares raw values (strictly monotonic, identical dominance). A subtle top-left sweet-spot shading rect (`.rt-pareto-sweet-zone`) highlights the optimal corner (`Y >= 90%` and `X <= deadline` / left 40% on Quality views; top 35% & left 40% on `cost_speed`).

**Color-By stratification (persisted: `agy-fleet-pareto-color-by`, default `frontier`).** In single-role and Facets views, measured dots can be colored by **Frontier** (`frontier`), **Family** (`family`: Claude / GPT / Kimi / Muse / Gemini / Other), **Provider** (`provider`: pool/provider — `agy`, `agy-3p`, `pi-ultra`, `claude`, `gpt-pi`, `gpt-omp`, `kimi`, `muse`, `grok`, `codex`, Other), **Thinking** (`thinking`: low/minimal / medium / high / xhigh / max / default), or **Tier** (`tier`: T1–T4) while preserving frontier solid-fill, below-gate hollow-dashed, winner halo, and unavailable square semantics; a dynamic legend swatch row lists only categories present in the plotted dots. Overlay mode remains role-colored.

**Frontier gate presets & inline thresholds (persisted: `agy-fleet-pareto-min-n`, default `20`, range `1..500`; `agy-fleet-pareto-min-convs`, default `10`, range `0..500`; backward-compatible fallback from legacy `agy-fleet-pareto-gate`).** Quick-preset buttons set **Strict** (`n >= 20`, `convs >= 10`) or **Relaxed** (`n >= 10`, `convs >= 0`), while the adjacent inline numeric inputs (`n ≥` and `convs ≥`) plus an explicit **Apply** button (`应用`) let you set any custom threshold directly (Enter or blur also applies immediately; setting `convs >= 0` disables the conversation filter, and when `conv_n` is absent on cached payloads the gate falls back gracefully to `n >= paretoMinN`). A preset button highlights only when `(paretoMinN, paretoMinConvs)` matches `(20, 10)` or `(10, 0)`. Only `frontierPool` members under the active gate can join the dashed frontier.

The note "role-level pooled" means that while specialty gates required capabilities and authority agents, historical duration and clean-rate evidence is currently pooled at the parent role level (and custom roles inherit their `inherit_from` base role's duration prior).

### Execution Reliability

Located in **Insights → Execution Reliability**. Bars are 100% stacked SVGs over terminal runs per variant. If the backend returns the additive counts, the exact buckets are used; otherwise a legacy fallback is shown.

| Bucket | Code source | Color |
|--------|-------------|-------|
| `On time` | `ok_on_time_count` — `exit_class == 'ok'` with `timeout_extensions == 0` | green (`ok`) |
| `Post-extension OK` | `post_ext_ok_count` — `ok` with `timeout_extensions > 0` | green-ext (`ok-ext`) |
| `OK (ext. unknown)` | `ok_ext_unknown_count` — `ok` but extension telemetry missing | green-unk (`ok-unk`) |
| `Active timeout` | `active_timeout_count` — `classify_exit_kind() == 'active_clip'` | yellow (`warn`) |
| `Stalled timeout` | `stalled_timeout_count` — `exit_class == 'timeout_stalled'` | red-stalled (`bad-stalled`) |
| `Other hard failure` | `hard_fail_other_count` — `classify_exit_kind() == 'hard_failure'` not stalled | red (`bad`) |
| `Neutral` | `neutral_count` — `killed`, `cancelled`, `canceled`, `quota` | blue (`info`) |
| `Unknown` | `unknown_count` — everything else | grey (`muted`) |

The eight additive buckets sum to `terminal_runs` (non-running runs). `running_count` is shown separately in scorecard/tooltip text.

### Pool Status Colors & Signals

In **Budget → Multi-pool quota**, each row’s pill and reason text come from `classify_pool()`/`evaluate_all()`:

| State | Color meaning | Typical reason text |
|-------|---------------|---------------------|
| `NORMAL` | Green / no accent | Within normal budget; weekly window elapsed if refresh pending. |
| `CONSERVE` | Yellow | **5h throttle**: `h5_rem < 20%` (short-term per-pool burst throttle that keeps review headroom available; never blocks high-priority reviews like `astra`/`opus`—only `COOLDOWN` blocks). **Weekly conserve** (mid-week pacing): `wk_rem < 50% && wk_hours_left > 48h && net_surplus < -15%`, ONLY when `reset_credits_count == 0` (no unexpired reset credit) AND no healthy N-account same-family redundancy (`peer_spare_wk_pct >= 60%` & `family_avg_surplus >= -15%`). See the `weekly_reserve_tier` ladder below for the Near empty / Low remaining tiers. |
| `EXPIRING_SURPLUS` | Orange / burn | Burn priority with a 3-step net-surplus ladder: `net_surplus >= 0%` when `wk_hours_left <= 24h` (precedes weekly `CONSERVE`); `>= 10%` when `24h < wk_hours_left <= 48h`; `>= 15%` when `48h < wk_hours_left <= 65h` (the 24-65h steps need `conf in {high, med}` and (`h5_rem >= 50%` or `None`)); or a reset credit expiring within 72h; or an announced ad-hoc extra reset (`extra_reset_at`) within 72h (`announced_reset = true`, logged via `POST /api/budget/extra-reset` / the Budget "Extra reset" control; shown as "announced reset in …", distinct from saved reset credits `↺`). |
| `COOLDOWN` | Red | Exhausted, reactive cooldown, or pre-reset remaining `<=2%`. |
| `burst_guarded` | Dotted / muted burn | Burn is paused because 5h headroom `<50%` even though surplus is expiring. |

**`weekly_reserve_tier` ladder** (recomputed from the weekly window; lower tiers win):

- **exhausted / `COOLDOWN`**: `wk_rem <= 2%`.
- **Near empty** (`conserve_scope = 'weekly'`/`'both'`, `weekly_reserve_tier = 'near_empty'`): `2% < wk_rem <= 5%` and `wk_hours_left > 1h`.
- **Low remaining** (`conserve_scope = 'weekly'`/`'both'`, `weekly_reserve_tier = 'low'`): `5% < wk_rem <= 12%` and `wk_hours_left > 2h`.
- **Tight reserve** (`state = 'NORMAL'`, `weekly_reserve_tier = 'tight'`): `12% < wk_rem <= 25%` — a calm UI hint with no routing penalty; recomputed if family redundancy promotes a pool from `CONSERVE` to `NORMAL`.
- **Tail headroom** (`state = 'NORMAL'`, not `burst_guarded`, `weekly_reserve_tier = 'tail_headroom'`): `wk_hours_left <= 48h`, `net_surplus >= -5%`, and `h5 >= 50%` or `None` — a soft outline hint (no routing penalty) for pools coasting into their weekly reset.
- **Announced extra reset** (`extra_reset_at`, `extra_reset_hours_left`, `extra_reset_note`, `announced_reset`): an ad-hoc external reset logged with `POST /api/budget/extra-reset` (`{pool, action:"set", hours (0,336], note?}` or `{pool, action:"clear"}`; works on the local host and authenticated paired phones). Within 72h it drives `EXPIRING_SURPLUS` (`announced_reset = true`); the Budget row shows `Extra reset {dur}` with a × clear button and the weekly note reads `announced reset in {dur}`.
- **Weekly conserve** (mid-week pacing): `wk_rem < 50% && wk_hours_left > 48h && net_surplus < -15%`, gated by `reset_credits == 0` and healthy N-account same-family redundancy.

`refresh_pending` is shown when the pool’s data predates an elapsed reset or override cooldown; the state may temporarily flip to `COOLDOWN` until a live fetch confirms recovery.

**`conserve_scope` (`5h` vs `weekly` vs `both`):** When `state == 'CONSERVE'`, `conserve_scope` reports which window(s) triggered it (`'both'` when both `h5_rem < 20%` and a weekly term hold). The final 48h before weekly reset skips weekly-pacing conservation (`wk_hours_left > 48h`) so quota is not wasted. Any unexpired reset credit (`reset_credits_count >= 1` and not expired) cushions tight weekly pacing; a reset credit expiring within 72h (`CREDIT_EXPIRING_WINDOW_HOURS`) overrides weekly-pacing `CONSERVE` to burn first, though 5h throttle (`h5_rem < 20%`) still wins. In `_apply_family_redundancy()`, if ≥2 independent healthy same-family accounts exist (not shared-account, gated, exhausted, refresh-pending, or `COOLDOWN`), tight weekly pacing (`wk_rem < 50%`, `net_surplus < -15%`, `wk_hours_left > 48h`—never critically low `wk_rem < 15%`) is relaxed when peers hold `peer_spare_wk_pct >= 60%` (summed `wk_rem + 100 * reset_credits` across peers) and `family_avg_surplus >= -15%` (mean of `net_surplus + 100 * reset_credits` across the pool and its peers). Redundancy downgrades `both` to `'5h'` and clears `'weekly'` to `NORMAL`; when it promotes a pool to `NORMAL`, `weekly_reserve_tier` is recomputed so a `12% < wk_rem <= 25%` pool surfaces only as the Tight reserve hint (no routing penalty). Likewise, final-24h `EXPIRING_SURPLUS` (net surplus `>= 5%` with `wk_hours_left <= 24h`) precedes weekly `CONSERVE` so expiring quota is burned rather than conserved.

### Speed & Reasoning Depth

Located in **Insights → Speed & Reasoning Depth**.

| Metric | Definition | Empty behavior |
|--------|------------|----------------|
| **Visible Net TPS** | `(out - reasoning) / model_ms * 1000` where `0 <= reasoning <= out` and both are finite. | p25/p50/p75 are `None` if no qualifying sample; the widget falls back to raw `tps_p50` only when Net TPS p50 is missing and raw TPS p50 exists. |
| **TTFT p50** | `ttft_ms` median across rows with finite telemetry. | `—` if no samples. |
| **Thinking p50** | `reasoning / out * 100%` median for qualifying rows. | `—` if no samples. |

The track bar shows the p25–p75 range with a median tick, scaled to the largest p75 across displayed rows.

### Agent Performance Scorecard

Located in **Insights → Agent performance scorecard**. Group with **By agent** (`agent_id, thinking`) or **By task type** (`agent_id, thinking, role`).

| Column | Source | Notes |
|--------|--------|-------|
| **Runs** | `terminal_runs` + `running_count` | Terminal runs are shown bold; running runs are subscript. |
| **OK / Runs** | `ok_count / terminal_runs` | Tone: `muted` if < 5 terminal, `ok` >= 85%, `warn` 60–84%, `bad` < 60%. Subscript lists timeouts, fails, quota hits, and extensions. |
| **Duration p50/p90** | `dur_ok_p50_s` / `dur_ok_p90_s` | **Successful runs only**, using `execution_elapsed_s` when valid, else `duration_s`. If no successful timing, shows `—`, never 0. |
| **TTFT / tok/s** | `ttft_p50_ms` and `tps_p50` | Raw TPS; Net TPS is shown in the additive subline. |
| **Cache hit** | `warm_cache_hit_pct` | Tone: `muted` if < 5 cache runs, `ok` >= 80%, `warn` 50–79%, `bad` < 50%. `—` if no cache telemetry. |
| **Est. $/run** | `api_eq_p50` | Median API-equivalent cost of all priced runs. `—` if unpriced. |
| **Trusted quality** | `trusted_clean_rate_pct` | Only `outcome_source in {user, inspector}` and label in `{clean, rework, takeover, fail}`. Shows `0/N` when there are zero trusted ratings. `auto-fail` count is shown separately below the cell. |
| **API-eq $/OK** | `api_eq_per_ok_usd` | Terminal-priced spend / priced OK count. `—` if no priced OKs. |
| **$/clean** | `api_eq_per_clean_usd` | Terminal-priced spend / priced clean count; requires every priced terminal run to be evaluated (trusted clean or auto-fail). `—` otherwise. |
| **Sample tier** | `sample_tier` | `insufficient` if `terminal_runs < 5`; `low_n` if `5 <= terminal_runs < 20`; `established` if `>=20`. Shown as a "Small sample" pill on `low_n`. |

### Reading the Control Routing Bars

The **Control → Routing policy** bar chart is driven by `_score()` in `agent-routing.py`. Each bar segment corresponds to one component of the selected engine:

| Engine | Segment | Formula | Interpretation |
|--------|---------|---------|----------------|
| **EC ($)** | `quota` | `sub_unit * lambda_pool` (0 for API-key agents) | Subscription quota-equivalent consumed, adjusted by pool urgency. |
| | `cash` | `direct_api_usd` | Real cash outlay (API-key / pay-as-you-go). |
| | `wait` | `expected_occupied_s / 60 * wait_usd_per_min` | User-wait cost from predicted occupied time. |
| | `rework` | `(1 - p_clean) * (escalation_base_cost + bad_outcome_usd)` × 1.5 if degraded | Expected cost of a bad result plus rescue. |
| | `timeout` | `timeout_risk_at_budget * (escalation_base_cost + bad_outcome_usd * 0.5)` | Expected cost of hitting the timeout. |
| | `takeover` | `0.45 * (1 - p_clean * finished_budget) ** 2` | Small penalty for uncertain outcomes that need hand-off. |
| | `trial_credit` | `-bonus_usd` if `is_trial` | Exploration subsidy; subtracted from rank total. |
| **Loss (L)** | `quality` | `weight * finished_horizon * (1 - p_clean)` × 1.35 if degraded | Quality risk scaled by role weight (`45` for tier 3+, else `28`). |
| | `timeout` | `weight * timeout_risk_at_budget` | Deadline-miss risk. |
| | `time` | `min(30, 14 * occupied / deadline)` | Latency loss. |
| | `cash` / `quota` | Scaled dollar/quota exposure | Mirrors EC cash/quota in loss points. |

The final bar height is `rank_total` (unsubsidized total minus trial credit). The winner is the candidate with the lowest rank total.

### Provider Slow-Window Heatmap

Located in **Insights → Provider Slow-Window Heatmap**. This is a readiness gate, not a daily chart.

| State | Rule | UI message |
|-------|------|------------|
| **Track 4 threshold not met** | Fewer than `>=8 runs/window` or fewer than `>=2w baseline` | "Baseline threshold not met" |
| **Track 4 ready** | Both gates satisfied | "Threshold met · {count} provider windows" |

Missing provider windows are not filled or interpolated; the gate reports only on observed windows.

### T130 Insights Scopes: Main Orchestrator Scorecard & Multi-Agent Composition Quality

Located in **Insights → Main orchestrator** and **Insights → Multi-agent combos**. Both scopes are strictly observational over the selected 7/14/30/90-day window and independent of Worker Role/Specialty filters.

- **Main conversation ingestion (`scan_agy_main_conversations`)**: reads Antigravity main-session JSON snapshots read-only (pinned directory fd, `O_NOFOLLOW`, no symlink traversal), deduplicates by `conversationId`, and excludes session IDs that belong to delegated fleet `agy`/`agy-3p` runs so worker executions never pseudoreplicate main sessions.
- **Full-ledger cohort separation**: conversations are split by `parent_conv_id` links against full worker-ledger coverage—not windowed links—into `multi_agent_orchestrated` (≥1 linked child worker run), `solo_routine` (no linked child runs and first seen after ledger coverage began), and `unknown_scope` (predates ledger coverage; never assumed solo).
- **Union-merged orchestration gap (`orch_gap_s`)**: completed child ledger intervals (`interval_source == 'ledger_events'`) are union-merged per conversation. Consecutive positive gaps `0 < gap <= DEFAULT_GAP_TAU_S` (`600s`) count as active orchestration transitions; gaps `> 600s` are excluded as idle time, and open/estimated bridges are censored. The UI reports the **per-transition median** (plus p90 and transition count), returning `—` (`None`) rather than `0` when there are zero measurable transitions.
- **Explicit `workflow_id` FPCR vs FAS**: `[Main] → [Initial Executor] → [First Reviewer]` trios come from `--workflow <id>` dispatches plus `aw workflow verdict`/`close` events. **FPCR** requires a delivered initial executor run and a conclusive round-1 verdict; a success needs round-1 `accepted`, zero negative round-1 or pre-acceptance verdicts, and terminal closure `accepted`. **FAS** (First-Accept Speed) is stricter: all initial executor runs delivered, accept round = 1, no retry or round > 1 run anywhere in the workflow, and closure `accepted`. Display ranking uses Beta(1,1) 95% credible-interval lower bounds with conversation-cluster honesty gates (`Adequate` requires ≥20 eligible episodes, ≥10 conversations, zero unclustered episodes, max conversation share ≤ 50%, |pooled − cluster-weighted FPCR| ≤ 15 pp, CI width ≤ 0.20, and complete pricing). Trios falling short of those gates are `Descriptive only` and **unranked** (`rank = None`); per-metric gates evaluate each metric against its own eligible denominator.
- **Main Orchestrator 3-view visual chart (`Main Orchestrator Visual Chart`)**:
  - **Engineering (≤3r) vs $/Session** (default): X = `cost_per_session_usd` (fallback `total_cost_usd` / `known_cost_usd` divided by `priced_conversations_n` when `> 0`) on a `log1p(x)` scale with readable dollar ticks (lower = left = cheaper); Y = `eng_completion_pct` (0–100%, higher = top = better). `eng_completion_pct` is kept strictly for true ≤3-round workflow convergence (`workflow_3r` = `accept_3r_pct` over closed workflows, else `None`). Solid filled bubbles denote `workflow_3r`. The child no-rework proxy (`100 - rework_cancel_pct` over linked child runs) is exposed separately as `child_no_rework_pct` and drawn as a dashed translucent ring (`child_rework_proxy`, labeled `Child no-rework proxy` / `子任务无返工代理`) when `eng_completion_pct` is null; legacy cached payloads fall back to `100 - rework_cancel_pct` when `child_runs_n > 0`. Models with neither metric (e.g. solo-only models with 0 child runs and 0 closed workflows) are listed in a muted note below rather than plotted at 0%.
  - **$/Session (Log) vs Sessions**: `log1p`-scaled X axis with an inline **Per-session $/conv** (default) vs **Total $** toggle so models spanning $0.05–$160 spread cleanly without bottom-left pileup.
  - **Cache Hit vs Orchestration %**: warm cache hit % vs orchestrated sessions %.
  - Bubble labels flip left automatically when `cx` passes 60% of plot width; bubble size encodes `sessions_n`. The selected-bubble detail strip and leaderboard rows also display `cost_per_session_usd` (`$/session`), `accept_3r_pct` (`≤3r`), and `workflows_accepted_n / workflows_closed_n` when present.
- **Convergence rounds**: honors the `accept_round` lower bound — `1` if accepted at round 1 without any disqualifying negative verdict, else `max(2, 1 + distinct_negative_rounds)` before acceptance (never below `accept_round`); `None` for unaccepted workflows and for close-only workflows without an acceptance verdict. Across both Main & Combos, `accept_1r_pct`, `accept_2r_pct`, and `accept_3r_pct` share the **unified closed-workflow denominator** (`accepted within ≤k rounds / closed workflows`), while the conditional `convergence_given_acceptance_3r_pct` divides by `accepted_with_known_round_n` — accepted workflows with a known `convergence_rounds`, excluding close-only accepted workflows whose round is unknown — and is reported separately. Combo rows also surface observed multi-round rework as a muted `Observed rework` / `实测返工` note (`observed_rework_pct`, `observed_rework_n / episodes_n`) in the Rounds cell alongside strict FPCR.
- **Cost separation & `0%`-weight inferred candidates**: delegated API-equivalent spend counts worker runs only and is never double-counted into main conversation lifetime `cost_usd`. With *+ Diagnostic inferred*, unlinked runs in the same conversation separated by ≤600s gaps are grouped into candidate traces with `scoring_weight = 0.0` and `fpcr = fas = rounds = null` (hatched amber bars only).
- **Complete compositions only (Multi-Agent Combos)**: Combos evaluates Executor + independent Reviewer compositions only. Unreviewed (`no_reviewer`) and review-only (`no_executor`) workflows are excluded from Combos rows/charts and counted in `coverage.excluded_incomplete_workflows_n`. The separate `excluded_no_reviewer_workflows_n` and `excluded_no_executor_workflows_n` coverage counts may overlap; a workflow missing both is counted once in the incomplete total. `in_window_workflows_n` still includes all in-window explicit workflows matching the complexity filter. Main Orchestrator Scorecard accounting is unchanged.
- **Multi-Agent 2D Uncertainty Scatter (default Combos chart tab)**: X = `wall_time_s_median`, or via the X sub-toggle (**Wall time** / **API-eq cost**) `known_cost_per_episode_usd` falling back to `known_cost_api_eq / episodes_n`; Y = `fpcr_posterior_mean * 100` (0–100%). Every plotted trio draws a vertical 95% CI whisker from `fpcr_ci_low * 100` to `fpcr_ci_high * 100`. Qualified trios (`episodes_n >= 3`) are solid filled circles joined by a dashed Pareto frontier polyline (top-left optimal); small-sample trios (`episodes_n < 3`, from `insufficient_rows`) are hollow/dashed with dashed whiskers and **never** join the frontier. Each point is a focusable `<g tabindex='0' role='img'>` whose label/title carries the full trio name, FPCR [95% CI], FAS, episodes/conversations, wall time, cost/episode, and `complexity_mode`. The **FPCR 95% CI Forest Plot** and **Diagnostic (0% weight)** tabs remain available. The scatter empty state notes that workflows bind automatically when worker runs share a workflow id, pointing at `aw workflow status` and `aw workflow done accepted`.
- **Complexity filter (L1–L4 / Unknown)**: the **Complexity** segmented control in the Combos controls sends `&combo_tier=<all|L1|L2|L3|L4|unknown>` on `/api/insights/main` when the tier is not `all`, and the tier is part of the fetch cache key so switching tiers fetches cleanly; **Reset filters** restores `all`. Leaderboard rows show a compact complexity pill (L1–L4, or Unknown for any other present value) when `row.complexity_mode` is present.
- **Zero-routing-feedback invariant**: neither scope ever mutates routing weights, role overrides, focus pools, or `_score()` rankings.
- **Execution-to-quality anti-leakage (`is_quality_eligible`)**: a run contributes to quality posteriors only if `execution_fact(run) in ('ok', 'ok_extended')`, it carries a trusted assessment (`user`, `inspector`, or manual orchestrator; legacy explicit user/inspector strings allowed when evidence kind is absent), and `evidence_kind in ('artifact_assessment', '', None)`. Non-OK executions, active clips, and `auto-exit` failures are excluded from quality credit.
- **Verified read-only sandboxing (`omp`)**: `omp` now enforces verified read-only sandboxing via `--no-tools --tools=read,grep,glob` on read-only dispatches (only `--no-tools` reviews were previously warning-only).

#### Step 2: Engineering Utility v2 index (0–100), customizable gate & weights

The backend emits, on every Composition row (`compositions.rows` and `insufficient_rows`) and every Main row (`main.model_leaderboard`, `main.mixed_or_changed`), an `engineering_utility` summary (`metric_version: "v2"`, `score`, `components`, `pooled_score`, `ci_low`/`ci_high`/`ci_width`, `eligible_n`, `total_workflows_n`, `closed_n`, `conv_n`, `unclustered_n`, `max_conv_share`, `closure_coverage_pct`, `eligible_coverage_pct`, `cost_complete_n`, `excluded_unknown_round_n`, `round_counts`, `gate`) plus the unchanged compact per-episode list `utility_episodes` (`{c, o, t, usd, cc, tier}`, with `utility_episodes_truncated`). Shared `utility_config` (top-level, `compositions`, `main`) carries the metric version, frozen global scales, default weights, thresholds and compatibility baseline metadata. The UI recomputes the score **live in the browser** from `utility_episodes`, so gate and weight changes need no refetch.

- **Bounded, quality-dominant per-episode formula**: `outcome_pts = 100 · Q`, `time_deduct = outcome_pts · α · T / (T + T_0)`, `cost_deduct = outcome_pts · β · C / (C + C_0)`, and `U = clamp(outcome_pts − time_deduct − cost_deduct, 0, 100)`. This is an engineering utility index, not a school grade.
  - `Q` (outcome quality by review round): R1 `1.00`, R2 `0.85`, R3 `0.70`, R4+ `0.40`, failed `0`. Episodes with outcome `accepted_unknown_round` or `incomplete` are **excluded** (counted separately as `excluded_unknown_round_n` / `round_counts`), never guessed.
  - `T` = elapsed workflow time (s), including idle gaps and closure lag, not summed worker occupancy; `C` = total delegated API-equivalent episode cost (USD). Eligibility requires finite `T >= 0`, finite `C >= 0`, and complete cost (`cc === true`). Missing, nonfinite, negative or incompletely priced episodes are **excluded**, lowering `eligible_n` and `eligible_coverage_pct` (`eligible_n / total_workflows_n × 100`); observed zero time/cost remains eligible.
  - **Frozen tier-free scales**: `T_0 = 600 s` (`t_scale_s`, 10 min), `C_0 = $5.00` (`c_scale_usd`). These are half-saturation references, not budgets or live medians: at either scale, half of that dimension's maximum discount applies. Invalid/nonpositive scales fall back to `600 s` / `$5.00`. Every tier (`L1`–`L4`, `unknown`) has the same compatibility `utility_config.baselines` entry: `t_ref_s: 600.0`, `c_ref_usd: 5.0`, `source: "frozen"`, plus descriptive `sample_n` (closed, known-outcome, completely priced positive time/cost pairs). Counts never change the scales or scoring; there is no ten-sample switch, moving denominator, or classification bonus.
  - Defaults `α = alpha_time = 0.09`, `β = beta_cost = 0.06`: maximum quality-scaled discounts of 9% and 6%. Their total `0.15 = min(1 − Q_next / Q_current)` is the largest compatible with adjacent-round quality dominance, split 60:40 between time and cost.
  - **Default bounds**: R1 `[85, 100]`, R2 `[72.25, 85]`, R3 `[59.5, 70]`, R4+ `[34, 40]`, failed `0` (lower bounds approached as time/cost grow). Even very slow/expensive R1 never falls below fast/free R2; R2 stays above R3. Custom weights may forfeit this dominance guarantee. Examples: R1 at `537 s / $3.50` → `93.278752`, R1 at `732 s / $4.52` → `92.205315`, R2 at `547 s / $0.68` → `80.741180`; free/instant R1 → `100`, R1 at `600 s / $5.00` → `92.5`.
- **Aggregation & uncertainty**: `score` is the **conversation-clustered mean** (mean of per-conversation mean utilities). Unclustered workflows (`c == null` or empty) are **excluded** from conversation clusters, `conv_n` and the cluster score, increment `unclustered_n`, and force `insufficient_evidence` (never treated as singleton clusters); `pooled_score` is the plain episode mean. `components` contains `outcome_pts`, `time_deduct_pts`, `cost_deduct_pts`, each using exactly the same equal-conversation weighting as `score` and rounded to six decimals. Their difference reconstructs an unclamped score within rounding precision. Components retain raw **pre-clamp** values under custom weights, so they need not reconstruct scores clamped to 0 or 100; `components` is `null` when `conv_n == 0`, including unclustered-only data. The 95% CI remains a Student-t interval over cluster means (`df = k − 1`; exact lookup table for `df 1..30`, 3-term Cornish-Fisher expansion for `df > 30`), clipped to `[0, 100]`; it is unavailable with fewer than 2 clusters.
- **Strict gate vs custom gate**:
  - **Strict 20/10** (default): `adequate` requires ≥20 eligible workflows, ≥10 distinct conversations, eligible coverage ≥ 90% (`eligible_n / total_workflows_n`), `unclustered_n === 0`, max single-conversation share ≤ 25%, and 95% CI width ≤ 20 pts (`utility_config`: `min_workflows`, `min_convs`, `min_closure_coverage`, `max_conv_share`, `max_ci_width_pts`).
  - **Presets** in *Insights → Multi-Agent Combos*: `Strict 20/10`, `Exploratory 5/3`, `All 1/1`, plus inline **Workflows ≥** / **Convs ≥** inputs (1–500). Inputs commit **only on Apply or Enter** (never on blur), matching the Pareto custom gate UX.
  - A row that meets the user's *relaxed* thresholds **and** all quality/CI/coverage checks, but not strict 20/10, is labelled **`custom_adequate`** (`Custom-gated` / `自定义达标`) — never `Adequate` — so exploratory thresholds are never confused with strict statistical adequacy. Other gates: `descriptive_only` (`仅描述`, quality/CI/coverage fail), `insufficient_evidence` (`证据不足`, below the user's counts), `unavailable` (`暂无`).
  - With a relaxed `Workflows ≥ < 3`, qualifying trios from `insufficient_rows` join the live leaderboard with a distinct **`Custom threshold` / `自定义阈值纳入`** inclusion badge (not `Custom-gated`, which is reserved for rows whose Utility gate is `custom_adequate`); the default strict layout is unchanged.
  - Active **custom indicator badges** (`Custom gate (≥W / ≥C)`, `Custom weights`) appear whenever a non-default gate or weight is active; they are clickable (gate badge restores 20/10, weights badge opens the editor).
- **Weights popover (`⚙ Weights`)**: opaque (solid) popover with `Q_R1`, `Q_R2`, `Q_R3`, `Q_R4+` (clamped to `[0, 1]`), `α`, `β` (clamped to `[0, 1]`), the formula preview, **Apply weights** and **Reset defaults**; closes on Escape or outside click and stays inside the viewport at 375/390 px.
- **Persistence & reset**: gate + weights persist locally in the browser. **Reset filters** (Combos) restores all combo filters, the strict 20/10 gate and the default weights.
- **Where it renders**:
  - *Combo Leaderboard* cards: a prominent **Eng. Utility / 工程效用分** cell (`XX.X / 100`, 95% cluster CI `[lo–hi]`, round breakdown such as `R1:3 R2:1 R3:0`, and the utility gate pill).
  - *Combo 2D Scatter*: a **Y axis toggle** `FPCR %` | `Utility (0–100)`. In Utility mode Y = live Engineering Utility with 95% cluster-CI whiskers; the dashed Pareto frontier (top-left optimal, NaN-guarded) joins only gated points (`adequate` / `custom_adequate`), while descriptive / insufficient points are hollow. Point tooltips always show **both** FPCR and Engineering Utility.
  - *Main Orchestrator Scorecard*: a dedicated **Utility / 效用分** column (11 columns total) showing the Main model's workflow Engineering Utility (`XX.X / 100` + closed-workflow count, `—` when none), recomputed with the same gate/weights.
- **Main orchestrator 3-axis separation**: Main reports three independent axes side by side and **never blends them into one rank** — (1) *Human quality* (`Clean %`, `rated_n`, Rate rubric), (2) *Workflow convergence* (`accept_3r_pct` over closed workflows), (3) *Engineering Utility* (workflow `engineering_utility`, strictly independent of Human Ratings: it never reads `rated_n`/Clean %, and human ratings never feed it). When no session has been rated yet and unrated sessions exist, a **Rate sessions (N pending)** / **去人工打分 (N 待评)** shortcut in the scorecard toolbar expands the top model's rubric and scrolls it into view.
- **Fallback honesty**: when `utility_episodes` is empty or `utility_episodes_truncated` is true, the UI keeps the backend's default-configuration `engineering_utility` (a muted note explains truncated rows ignore custom config); when the config equals the backend default the server value is displayed as-is.

---

## 3. Core Economic, Routing & Policy Parameters Glossary

| Term / Label | Meaning | Formula / Rule | Where it appears |
|--------------|---------|----------------|------------------|
| **EC ($)** | Expected Cost ranking engine | `ec['rank_total'] = quota + cash + wait + rework + timeout + takeover - trial_credit` | **Control** routing policy, Pareto bar preview |
| **Loss (L)** | Expected Loss ranking engine | `loss['rank_total'] = quality + timeout + time + cash + quota - trial_credit` | **Control** routing policy |
| **Effective** cost basis | Blended router basis: subscription quota-equivalent + real cash | `_base_cost()` for the active `lambda_pool` | **Control** cost-basis toggle, scoring bars |
| **Sub. real** | Real cash outlay at amortized subscription price | `sub_amortized_usd` | **Control** cost-basis toggle |
| **API list** | Direct pay-as-you-go API list price | `direct_api_usd` | **Control** cost-basis toggle |
| **Burn** | Use expiring quota or focus-pool discount before it resets | `is_burn = burn_candidate && !burst_paused` in `_pool_overlay()` | **Budget** KPI, **Control** `Burn: Live` toggle |
| **5h guard** | Pause burn when 5h headroom < 50% | `burst_guarded` if `h5_rem < 50%` | Pool reason text, `_pool_overlay()` |
| **lambda_pool** | Pool urgency multiplier applied to quota cost | `lambda_burn` when burning, `lambda_normal` otherwise (`1.0` default, `1.8` burst-guarded, `2.6` conserve) | `_pool_overlay()`, `_base_cost()`, `_score()` |
| **BURN / NORMAL / CONSERVE / COOLDOWN** | Four classified pool states | `classify_pool()` + `_apply_family_redundancy()` in `agent-budget.py`: COOLDOWN if exhausted/h5<=2%/wk<=2%/cooldown; CONSERVE if h5<20% or Near empty/Low remaining (see `weekly_reserve_tier`) or Weekly conserve (mid-week pacing: wk<50% & wk_hrs>48 & net_surplus<-15%), gated by unexpired reset credit (`rc==0`) and healthy same-family N-account redundancy (`peer_spare_wk_pct>=60%` & `family_avg_surplus>=-15%`); EXPIRING_SURPLUS by a 3-step ladder — net surplus >=0% when wk_hours_left<=24h (precedes weekly CONSERVE), >=10% for 24-48h, >=15% for 48-65h (24-65h steps need conf in {high, med} and (h5>=50% or None)) — or reset credit expiring within 72h, or an announced extra reset (`extra_reset_at`) within 72h (`announced_reset`); else NORMAL | **Budget** pool status table |
| **conserve_scope** | Sub-scope of a `CONSERVE` pool | `'5h'` (5h throttle only), `'weekly'` (weekly conserve / Near empty / Low remaining), or `'both'`; family redundancy can downgrade `'both'` → `'5h'` or relax `'weekly'` → `NORMAL` | **Budget** pool pill (`5h throttle` / `Weekly conserve` / `5h + Weekly` / Near empty / Low remaining) |
| **weekly_reserve_tier** | Tiered weekly reserve label | `near_empty`: 2% < wk_rem <= 5% & wk_hours_left > 1h (CONSERVE `weekly`/`both`); `low`: 5% < wk_rem <= 12% & wk_hours_left > 2h (CONSERVE `weekly`/`both`); `tight`: 12% < wk_rem <= 25% (`NORMAL` calm hint, no routing penalty; recomputed if family redundancy promotes CONSERVE → NORMAL); `tail_headroom`: `state == NORMAL`, not `burst_guarded`, `wk_hours_left <= 48h`, `net_surplus >= -5%` and (`h5 >= 50%` or `None`) — a non-routing calm hint for the final-48h tail; exhausted/COOLDOWN at wk_rem <= 2% | **Budget** pool pill (`Near empty` / `Low remaining` / `Tight reserve` / `Tail headroom`) |
| **Auto-Trial** | Subsidize exploration of low-sample agents on scout/fast-task | `is_trial` when `trial.enabled`, role in `trial.roles`, `n < max_n`, not degraded/excluded; subtracts `bonus_usd`/`bonus_loss` from rank total | **Control** routing policy, `_score()` |
| **Cross-family review** | Shadow-only inspection by a different model family before a risky burn/focus pick | `_burn_inspector()` selects `tier >= inspector_min_tier`, `readonly_verified`, different `family`, normal (non-burn) pricing | **Control** checkbox, burn-guard banner |
| **Burn guard** | Shadow inspector that warns when burn or focus shifts the pick away from the neutral winner | `mode = 'shadow'` or `'off'`; triggers when `focus_active || (burn_requested && (shifted || weak))` | **Control** `Burn guard` segment |
| **Preferred agents (±15%)** | Agents that are allowed to win even if their EC/Loss is up to 15% worse than the best | `PREFER_BAND = 0.15` | `prefer_agents` policy field, routing tie-break |
| **pin** | Force a specific `agent_id:thinking` pair for a role | Stored in `role_overrides[role].pin` with `pin_set_at` server-owned timestamp | **Control** routing table |
| **escalate_to** | Rescue target when the primary pick fails | Exact pair preferred, else agent match; blocked if target is gated/unavailable | **Control** routing table, `_score_candidates()` |
| **cooldown_fallback** | Alternative pair when the primary pick’s pool is on cooldown | Stored in `role_overrides[role].cooldown_fallback` | **Control** routing table |
| **deadline_s / timeout_s** | Role-level override of the deadline and recommended timeout | Stored in `role_overrides[role].deadline_s` / `timeout_s`; clamped to `10..3600` | **Control** routing table, `_runtime_budget()` |
| **specialty** | Role-level task specialty | Stored in `role_overrides[role].specialty`; gates `authority_match` and required capabilities | **Control** routing table, specialty catalog |
| **Warm hit** | Cache-read share of total input tokens per run | `cache_read / in_total * 100` when `coverage != 'none'` and `in_total > 0` | Scorecard, **Runs** cache summary |
| **Turn-1 prefix** | Cache hit rate on the first turn | Turn-weighted `cache_read / in_total` for `idx == 1` | **Runs** cache summary |
| **Cold resume** | Share of resumed-session first turns with zero cache read | `cache_read == 0` on `idx == 1` in `resume` session mode | **Runs** cache summary |
| **Unexplained miss** | Cache miss with no diagnosed lever, after exclusions | `reason == 'unexplained'` in `_detail_for_run()`; cost is incremental uncached-vs-cached input. Excludes healthy multi-turn incremental growth (Turn 2+ where `cache_read > 0` and `cache_read >= 0.85 * prev_total` or `>= prev_total - 2048`), Turn-1 warm shared prefix / warm resume (`hit >= 50%`), Turn-1 ephemeral cold start (`hit < 50%` → `cold_start`), and Turn-1 expired resume (`hit == 0` → `cold_resume`) | **Runs** cache summary |
| **Benign miss info** | Non-alarming missing-telemetry diagnoses, kept separate from genuine `telemetry_unknown` | `legacy_no_trace` (pre-trace `legacy_*` runs), `truncated_no_usage` (timeout/killed/lost runs cut off before emitting usage, including empty-usage trailing turns), `running_no_turn_yet` (in-progress runs before Turn 1 completes); rendered as neutral info badges/cards, not unexplained misses | **Runs** cache diagnostics |
| **Dynamic timeout (L3/L4)** | Level-scaled dynamic timeout policy | `resolve_timeout_policy()` / `plan_task()`: L3 dynamic floor `>= 300s` (1800s cap); L4 dynamic floor `>= 600s` and dynamic cap up to 2400s (strictly rejecting bases `> 3600s` `HARD_ADMIN_MAX_S`); `aw plan` `suggested_cmd` appends `--dynamic-timeout` | `aw plan`, dispatch timeout |
| **legacy_inferred** | Display-only back-filled role for old synthetic ledger rows | `infer_legacy_role()` maps `(mode, preset)` to `scout`/`review`/`project-coding` only when `role` was blank and `_synthesized_legacy` is true | Scorecard role mix, `role_source_counts`; **never** used by live routing |

> **Cache diagnostics & timeout note:** In Runs cache diagnostics, healthy multi-turn growth, warm Turn-1 hits, and the benign non-telemetry info diagnoses above (`legacy_no_trace` / `truncated_no_usage` / `running_no_turn_yet`, neutral info styling) are excluded from Unexplained miss and kept separate from genuine `telemetry_unknown`. For timeouts, `resolve_timeout_policy()` / `plan_task()` scale dynamically — L3 floor `>= 300s` (1800s cap), L4 floor `>= 600s` with cap up to 2400s and bases `> 3600s` (`HARD_ADMIN_MAX_S`) strictly rejected — and `aw plan` appends `--dynamic-timeout` to its `suggested_cmd`.

---

## 4. Data Honesty & "Why does it show —?" Reference

| Situation | What the code does | Why it matters |
|-----------|--------------------|----------------|
| **Missing telemetry vs. 0** | Missing finite values propagate as `None`/`null`. Widgets render `—`; they do not coerce to `0`. Examples: Net TPS, thinking ratio, TTFT, cache hit, duration when no successful runs. | `0` would imply a measured zero; `—` means "not enough data." |
| **Trusted quality `0/N`** | The `Trusted quality` column counts only `outcome_source in {user, inspector}`. A row can have many rated runs (`rated_count > 0`) but zero trusted ratings, so it shows `0/{terminal_runs}` not `0%`. | Separates user/inspector verdicts from auto-exit labels and legacy string overrides. |
| **auto-exit fail** | When a run exits non-zero and is not `quota`/`killed`/`canceled`, `record_dispatch()` writes `source='auto-exit'`, label `fail`. It is counted in `auto_failure_count` and in `$clean` evaluation, but it does **not** count toward trusted clean rate. | Auto-failures are execution events, not trusted quality evidence. |
| **legacy_inferred isolation** | Legacy inference only fills blank roles for synthetic legacy rows and only affects display aggregates (`role_counts`, `role_source_counts`, scorecard role mix). | Live routing in `agent-routing.py` uses the registry/agent profile roles, never inferred legacy roles. |
| **Unpriced models** | If a run has no `cost_api_eq`, it is excluded from `priced_runs` and cannot borrow spend from other runs. `api_eq_per_ok_usd` and `api_eq_per_clean_usd` stay `None` unless all required priced terminal runs exist. | Prevents unpriced successes from appearing free by averaging in priced failures. |
| **Censored-only extrapolation** | Active-clip runs with `censor_elapsed_s > 0` contribute exposure to the Gamma-exponential duration model but zero completions. Their `est_dur_s` is marked with `*` and they are excluded from the measured Pareto frontier. | Lets the model predict without pretending a timed-out run was a successful completion. |

---

## Quick Constants

| Constant | Value | File |
|----------|-------|------|
| `TIER_PRIORS` | `{1: 0.72, 2: 0.82, 3: 0.90, 4: 0.95}` | `agent-routing.py` |
| `PREFER_BAND` | `0.15` | `agent-routing.py` |
| `K0` (quality prior weight) | `6` | `agent-routing.py` |
| `DEFAULT_TTL_SEC` | `300` | `agent-budget.py` |
| `STALE_WARN_SEC` | `900` | `agent-budget.py` |
| `EXPIRING_WINDOW_HOURS` | Adaptive `72–96h` eq. (`84h` midpoint, scaled by `window_hours / 168`) | `agent-budget.py` |
| `CREDIT_EXPIRING_WINDOW_HOURS` | `72` | `agent-budget.py` |
| `CANONICAL_ROLES` | `scout, fast-task, project-coding, review, advisor` | `fleet_metrics.py` |
| `OUTCOME_LABELS` | `clean, rework, takeover, fail, unrated` | `fleet_metrics.py` |

---

## 5. v1.0 Additions (Scale-Invariant Pacing, `p_rank` vs `p_safe`, `g_role`, `L0` & `yf benchmark`)

- **Scale-invariant pacing (`h_equiv`) & divide-and-conquer reset buckets (`agent-budget.py`):**
  - Weekly (`168h`), biweekly (`336h`), and monthly (`720h`) windows normalize via `h_equiv = h_rem / (window_hours / 168.0)`.
  - Reset buckets stay daily inside 7 days (`0..6`, `>= 160h -> 6.5`) and collapse to coarse 7-day parent tiers beyond 7 days (`6.6` `<=336h`, `6.7` `<=504h`, `6.8` `>504h`).
  - Continuous 5h blend moves weekly lambda smoothly toward conservation across `50% -> 20%` remaining (`5h guard` / `5h throttle` badges).
- **Zero-cold-start ranking (`p_rank`) vs conservative reliability (`p_safe`) (`agent-routing.py`):**
  - EC ranking and burn eligibility floors (`L1 0.58`, `L2 0.68`, `L3 0.75`, `L4 0.80`, `L0 0.50`) use `p_rank = F * p_mean`, preventing newly registered unrated models from being locked out as zero.
  - The WebUI **Reliability** view (model cards with the 5-pillar rising staircase and the Reliability mode of the **Dispatch Ladder**) displays conservative `100 * p_safe = 100 * F * p_lower`.
  - Evidence groups: `● Established` (`>= 8` local ratings), `◐ Provisional` (`1–7`), and `○ Est.` (`0`).
- **Exact-arm cross-account pooling & upward latency calibration (`g_role`) (`agent-routing.py`):**
  - Linked accounts running the exact same normalized `(model, thinking)` arm share empirical quality evidence while preserving harness-local health and duration adaptation.
  - `_duration_calibration()` computes upward-only `g_role ∈ [1.0, 2.5]` once `>= 2` canonical model arms and `>= 10` completed samples exist.
- **Additive `L0` Lookup tier & opt-in `yf benchmark` (`fleet_metrics.py`, `agent-benchmark.py`, `defaults/benchmark_probes.json`):**
  - `L0` is allowed exclusively on `scout` and custom `min_tier == 1` roles (`resolve_complexity`, `timeout-policy`, `agent-delegate.sh`), leaving `L1–L4` and the `4×5` Dispatch Ladder untouched.
  - `yf benchmark` writes `ev: "micro_bench"` and `"external_hint"` rows to `$AGY_BUDGET_DIR/benchmarks.jsonl`, nudging only unrated starter priors (`local_rated_count == 0`, clamped `k_bench ∈ [0.5, 3.0]`, exact `pack_version` + normalized `model` + arm matching). Benchmark runs carry `--run-kind micro_bench` so ordinary routing evidence, pricing, duration, and health stay uncontaminated.
- **Lifecycle states & sticky-session context cap (`agent-budget.py`, `agent-runtime.py`):**
  - Pools with zero enabled agents keep telemetry but display `No enabled agents` and demote last without `EXPIRING`.
  - Untouched Antigravity pools with missing reset timestamps display `awaiting_clock` (`Start clock`).
  - Unsubscribed CLIs reporting `no_allowance` / `server_sent_no_usage` set `allowance_unavailable` with 6h collector backoff.
  - Per-module sticky sessions rotate at 8 turns or `min(500000, int(0.80 * window))` tokens (120k soft cap on large-window models).
