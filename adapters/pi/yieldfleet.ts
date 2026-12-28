import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { ExtensionAPI, ExtensionCommandContext } from "@earendil-works/pi-coding-agent";

interface RunResult {
	ok: boolean;
	out: string;
	err: string;
}

/** Read-only extra tokens accepted after `/yf budget`; anything else (set, record, ...) is rejected. */
const BUDGET_RO_FLAGS = new Set(["--brief", "--json", "--refresh", "--no-refresh", "status"]);

const YF_USAGE = "Usage: /yf <budget [--brief] | plan --role <r> [--specialty <s>] | list | workers | status | workflow status>";

/** Spawn argv without a shell; bounded by Node's built-in child timeout. */
function run(cmd: string, args: string[], input?: string, timeoutMs = 30_000, env?: NodeJS.ProcessEnv): Promise<RunResult> {
	return new Promise((resolveRun) => {
		const child = spawn(cmd, args, {
			shell: false, stdio: ["pipe", "pipe", "pipe"], timeout: timeoutMs,
			...(env ? { env: { ...process.env, ...env } } : {}),
		});
		let out = "";
		let err = "";
		child.stdout.setEncoding("utf8").on("data", (chunk: string) => { if (out.length < 1_000_000) out += chunk; });
		child.stderr.setEncoding("utf8").on("data", (chunk: string) => { if (err.length < 64_000) err += chunk; });
		child.on("error", (error) => resolveRun({ ok: false, out: "", err: error.message }));
		child.on("close", (code, signal) => resolveRun({
			ok: code === 0,
			out: out.trim(),
			err: err.trim() || (signal ? `timed out or terminated (${signal})` : `exit ${code}`),
		}));
		child.stdin.on("error", () => {});
		child.stdin.end(input ?? "");
	});
}

type SessionCtx = { sessionManager?: { getSessionId?: () => string | undefined } };

/** True when an outer host (e.g. Antigravity) already supplied the conversation ID; never clobber it. */
const externalConvId = Boolean(process.env.ANTIGRAVITY_CONVERSATION_ID);
/** Conversation ID this extension exported into process.env (inherited by Pi's bash tool). */
let ownedConvId: string | null = null;

/** Export the Pi session ID so `aw` calls from Pi's bash tool see ANTIGRAVITY_CONVERSATION_ID. */
function syncSessionEnv(ctx?: SessionCtx): void {
	if (externalConvId) return;
	const sid = ctx?.sessionManager?.getSessionId?.() || "";
	if (sid) {
		process.env.ANTIGRAVITY_CONVERSATION_ID = sid;
		ownedConvId = sid;
	}
}

function sessionEnv(ctx?: SessionCtx): NodeJS.ProcessEnv {
	const fleetHost = process.env.FLEET_HOST || "pi";
	if (externalConvId) return { ANTIGRAVITY_CONVERSATION_ID: process.env.ANTIGRAVITY_CONVERSATION_ID, FLEET_HOST: fleetHost };
	return { ANTIGRAVITY_CONVERSATION_ID: ctx?.sessionManager?.getSessionId?.() || ownedConvId || "", FLEET_HOST: fleetHost };
}

/** Extract markdown from fleet-gate.py --mode slash JSON output. */
function slashMarkdown(raw: string): string {
	try {
		const data = JSON.parse(raw) as { injectSteps?: Array<{ systemMessage?: { systemMessage?: unknown } }> };
		const text = (data.injectSteps ?? [])
			.map((step) => step.systemMessage?.systemMessage)
			.filter((part): part is string => typeof part === "string" && part.length > 0)
			.join("\n\n");
		return text || raw;
	} catch {
		return raw;
	}
}

function show(ctx: ExtensionCommandContext, text: string, level: "info" | "warning" | "error" = "info"): void {
	const clean = text.trim() || "YieldFleet: command completed (no output).";
	ctx.ui.notify(clean.length > 6000 ? `${clean.slice(0, 6000)}\n… (truncated)` : clean, level);
}

export default function yieldfleet(pi: ExtensionAPI): void {
	const repoRoot = process.env.YIELDFLEET_ROOT
		|| resolve(dirname(fileURLToPath(import.meta.url)), "..", "..");
	const gateScript = join(repoRoot, "scripts", "fleet-gate.py");
	const awBin = join(repoRoot, "bin", "aw");
	let budgetHint = "";

	const runSlash = async (prompt: string, ctx: ExtensionCommandContext): Promise<RunResult> => {
		if (!existsSync(gateScript)) return { ok: false, out: "", err: `Missing ${gateScript}` };
		const payload = JSON.stringify({
			lastUserInput: prompt, hookEventName: "PreInvocation", invocationNum: 1,
			conversationId: sessionEnv(ctx).ANTIGRAVITY_CONVERSATION_ID || "",
		});
		const res = await run("python3", [gateScript, "--mode", "slash"], payload, 30_000, { ...sessionEnv(ctx), FLEET_HOST: process.env.FLEET_HOST || "pi" });
		return res.ok && res.out ? { ...res, out: slashMarkdown(res.out) } : res;
	};

	const refreshBudgetCache = async (ctx?: SessionCtx): Promise<void> => {
		if (!existsSync(awBin)) return;
		const res = await run(awBin, ["budget", "--brief"], undefined, 4_000, sessionEnv(ctx));
		if (res.ok && res.out) budgetHint = res.out.split("\n")[0].trim().slice(0, 240);
	};

	pi.registerCommand("fleet", {
		description: "YieldFleet control panel & zero-token fleet commands (e.g. /fleet status, budget, workers)",
		handler: async (args, ctx) => {
			const trimmed = args.trim();
			const res = await runSlash("/fleet" + (trimmed ? ` ${trimmed}` : ""), ctx);
			if (res.ok) show(ctx, res.out, "info");
			else show(ctx, `YieldFleet /fleet failed: ${res.err || res.out}`, "error");
		},
	});

	pi.registerCommand("yf", {
		description: "YieldFleet quick passthrough (budget, plan, list, workers, status, workflow status)",
		handler: async (args, ctx) => {
			const trimmed = args.trim();
			if (!trimmed) return show(ctx, YF_USAGE, "warning");
			if (/[;&|`$()<>\\'"\n\r]/.test(trimmed)) {
				return show(ctx, "Rejected: shell metacharacters are not allowed in /yf.", "warning");
			}
			const tokens = trimmed.split(/\s+/);
			if (tokens.some((t) => !/^[A-Za-z0-9_./:=+,-]+$/.test(t))) {
				return show(ctx, `Rejected: unsupported argument characters. ${YF_USAGE}`, "warning");
			}
			const sub = tokens[0];
			if (sub === "workers" || sub === "status") {
				const res = await runSlash(`/fleet ${sub}`, ctx);
				return show(ctx, res.ok ? res.out : `YieldFleet failed: ${res.err || res.out}`, res.ok ? "info" : "error");
			}
			const isWorkflowStatus = sub === "workflow" && tokens.length === 2 && tokens[1] === "status";
			if (sub !== "budget" && sub !== "plan" && sub !== "list" && !isWorkflowStatus) {
				return show(ctx, YF_USAGE, "warning");
			}
			if (sub === "budget" && tokens.slice(1).some((t) => !BUDGET_RO_FLAGS.has(t))) {
				return show(ctx, `Rejected: /yf budget is read-only. ${YF_USAGE}`, "warning");
			}
			if (!existsSync(awBin)) {
				return show(ctx, `Missing ${awBin}; run ./install.sh --mode standalone or check repo root.`, "error");
			}
			const argv = sub === "budget" && tokens.length === 1 ? ["budget", "--brief"] : tokens;
			const res = await run(awBin, argv, undefined, 30_000, sessionEnv(ctx));
			if (res.ok && sub === "budget" && res.out) budgetHint = res.out.split("\n")[0].trim().slice(0, 240);
			show(ctx, res.ok ? (res.out || "(ok)") : (res.err || res.out), res.ok ? "info" : "error");
		},
	});

	// Pi has no session_switch event: switching (new/resume/fork) emits session_shutdown then
	// session_start, so session_start re-exports the new session ID and refreshes the budget cache.
	// The budget refresh is a non-blocking background snapshot; it never stalls startup or turns.
	pi.on("session_start", (_event, ctx) => {
		syncSessionEnv(ctx);
		budgetHint = "";
		void refreshBudgetCache(ctx);
	});
	pi.on("before_agent_start", (event, ctx) => {
		syncSessionEnv(ctx);
		const sections = event?.systemPromptOptions?.sections;
		if (budgetHint && sections) sections.yieldfleet = `YieldFleet budget snapshot: ${budgetHint}`;
	});
	pi.on("session_shutdown", () => {
		if (!externalConvId && ownedConvId && process.env.ANTIGRAVITY_CONVERSATION_ID === ownedConvId) {
			delete process.env.ANTIGRAVITY_CONVERSATION_ID;
			ownedConvId = null;
		}
	});
}
