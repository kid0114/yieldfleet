# YieldFleet User Rules Template (Example)

This is an **optional user-level rules template** for pairing your own agent instructions with YieldFleet.
It is **not** the plugin's auto-loaded rule file: [`rules/AGENTS.md`](../rules/AGENTS.md) ships with the plugin, is loaded automatically by supported integrations, and has its agent roster block refreshed via `python3 scripts/agent-registry.py sync-rules`. Do not paste this template over `rules/AGENTS.md` — copy the sections you want into your own instruction file below and adapt them.

## Where to install

| Target | Where to copy / include this template |
|---|---|
| Antigravity global user rules | `~/.gemini/config/GEMINI.md` |
| Codex / Pi / OpenCode / project-level rules | `~/.codex/AGENTS.md` (user-level) or `<repo>/AGENTS.md` (project-level) |
| Claude Code | Copy or `@import` the relevant sections into `~/.claude/CLAUDE.md` |
| Generic harnesses | Adapt the rules into your tool's always-on instruction / system-rules file |

> Tip: Keep rules modular. Copy Section 1 on its own if you only want the language convention, or combine Sections 1–2 and delete any gating rules you do not need.

---

## Section 1 — Global Language Rule: Natural English for Documents & All Agent Calls (Default-On)

- **Core invariant:** Write technical docs, specs, and archives in natural English by default, and invoke **all** subagents and CLI workers in clear, natural English **regardless of the user's chat language**. Always reply to the user in the user's preferred chat language.
- **Docs & archives convention:**
  - Store English docs, research notes, and task records under generic locations such as `<your-docs-dir>/`, `<your-notes-dir>/`, and `<your-task-tracker>/` (replace with your own paths in Section 3).
  - **Exemptions:** Explicitly localized targets (for example `README_zh.md` or any `*_zh.md` file) and explicit user requests to write in another language are exempt — honor those directly.
- **Inter-agent calls & prompt hygiene:**
  - Write plain, direct English briefs (Goal, context, owned paths, DONE WHEN). Avoid stilted language-instruction boilerplate such as forced "you must speak English" wrappers.
  - Wrap verbatim non-English strings (UI labels, logs, user quotes) in backticks or fenced code blocks, or pass file paths for workers to read directly, instead of mixing raw non-English instructions into dispatch prompts.
- **Optional zero-token local enforcement:** YieldFleet's local hook can check outbound worker prompts at zero model-token cost. Toggle modes with `/fleet gate on|ask|auto|deny|off` (see [`rules/AGENTS.md`](../rules/AGENTS.md) Section 5, *Optional Natural-English Inter-Agent Prompt Rule*).

## Section 2 — Recommended YieldFleet Role, Specialty & Review Gating (Optional)

- **Use `yf` and dynamic routing:**
  - Use the `yf` launcher (not legacy aliases).
  - Never hardcode model names, pool names, or fixed fallback chains in your rules. Let live routing choose among healthy, authorized workers from your own registry.
- **Always pass role + specialty after checking `yf plan`:**
  - Preview routing with `yf plan --role <role> [--specialty <spec>]` before dispatching, then run with `yf run --role <role> --specialty <spec> -- ...`.
  - Always pass `--role` (`scout`, `fast-task`, `project-coding`, `review`, `advisor`, or a custom role) and a matching `--specialty` (`frontend-ux`, `backend-systems`, `long-context-synthesis`, or a custom specialty) whenever a domain applies.
- **Troubleshooting / root-cause inspection:**
  - For complex backend, state, concurrency, or networking bugs, dispatch a read-only `yf run --role advisor --specialty backend-systems` up front to analyze root causes before editing.
- **Backend / systems final audit:**
  - For nontrivial changes (`>=2` files, `>~50` changed LOC, or changes touching persistence, auth, or accounting invariants), run an independent read-only `yf run --role review --specialty backend-systems` audit (cross-family reviewer preferred).
  - Enforce a **2-round audit circuit breaker**: Round 1 discovery, Round 2 targeted re-verification, then escalate unresolved blockers to the user instead of looping.
- **WebUI / frontend gate:**
  - Verify desktop and mobile viewports (`375px` and `390px` widths, target locales as applicable), with `0` console/page errors and `0` horizontal overflow.
  - Run an independent `yf run --role review --specialty frontend-ux` pass and resolve all P0/P1 blockers before reporting completion (2-round cap).
- **Blind second opinions (optional):**
  - When seeking independent design or metric trade-off critiques, frame your proposal neutrally in the **first person** ("I propose X because...") without attributing ideas to another model.
  - Run parallel read-only `yf run --role advisor` checks from distinct model families for major architecture or metric trade-offs.

## Section 3 — Customize for Your Own Environment

<!-- Uncomment and fill in ONLY inside your own copy. Keep placeholders generic in shared repos.

### Local Environment & Workflow Overrides

- **Docs & archive directories:** Replace `<your-docs-dir>/`, `<your-notes-dir>/`, and `<your-task-tracker>/` with your preferred local relative or home-relative paths.
- **Repository conventions:** Add your own build, test, lint, or branch-naming rules here (for example: `<your-test-command>` before requesting review).
- **Publishing / release rules:** State where and when release notes, changelogs, or deploy steps should run — keep credentials and machine-specific paths out of shared rule files.

-->
