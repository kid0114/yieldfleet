import { spawn, spawnSync } from "node:child_process";
import { existsSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { ExtensionAPI, ExtensionCommandContext, ExtensionContext } from "@earendil-works/pi-coding-agent";

interface RunResult {
	ok: boolean;
	out: string;
	err: string;
}

/** Read-only extra tokens accepted after `/yf budget`; anything else (set, record, ...) is rejected. */
const BUDGET_RO_FLAGS = new Set(["--brief", "--json", "--refresh", "--cached", "--markdown", "status"]);

/** Read-only subcommands accepted after `/yf benchmark` / `/yf bench`. */
const BENCH_RO_SUBS = new Set(["list", "status", "compare", "frontier-list", "frontier-status"]);

const YF_USAGE =
	"Usage: /yf <budget|quota [--brief] | plan --role <r> [--specialty <s>] [--complexity-tier L0..L4] | list | discover [--json|--all|--harness <h>] | benchmark <list|status|compare|frontier-list|frontier-status> [args] | inspect <run_id> [--json] | workers | status | workflow status>";

const IS_WIN = process.platform === "win32";
const SHELL_META_RE = /[;&|`$()<>\\'"\n\r]/;
const TOKEN_OK_RE = /^[A-Za-z0-9_./:=+,-]+$/;

let cachedPython: string[] | null | undefined;

/** Resolve a working Python 3.9+ command prefix, avoiding Windows' Microsoft Store alias. */
function findPython(): string[] | null {
	if (cachedPython !== undefined) return cachedPython;
	const candidates: string[][] = IS_WIN
		? [["py", "-3"], ["python"], ["python3"]]
		: [["python3"], ["python"]];
	for (const cmd of candidates) {
		try {
			const res = spawnSync(
				cmd[0],
				[...cmd.slice(1), "-c", "import sys; sys.exit(0 if sys.version_info >= (3, 9) else 1)"],
				{ shell: false, stdio: "ignore", timeout: 4_000 },
			);
			if (res.status === 0) {
				cachedPython = cmd;
				return cmd;
			}
		} catch {
			// try next candidate
		}
	}
	cachedPython = null;
	return null;
}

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
/** Conversation ID this extension exported into process.env (inherited by Pi's bash/powershell tool). */
let ownedConvId: string | null = null;

/** Export the Pi session ID so `aw`/`yf` calls from Pi's shell tool see ANTIGRAVITY_CONVERSATION_ID. */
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

/** Parse fleet-gate.py --mode hook decision JSON; fail open on malformed output. */
function parseHookDecision(raw: string): { decision: string; reason: string } {
	try {
		const data = JSON.parse(raw) as { decision?: unknown; reason?: unknown };
		return {
			decision: typeof data.decision === "string" ? data.decision : "allow",
			reason: typeof data.reason === "string" ? data.reason : "Blocked by YieldFleet gate.",
		};
	} catch {
		return { decision: "allow", reason: "" };
	}
}

export default function yieldfleet(pi: ExtensionAPI): void {
	const repoRoot = process.env.YIELDFLEET_ROOT
		|| resolve(dirname(fileURLToPath(import.meta.url)), "..", "..");
	const gateScript = join(repoRoot, "scripts", "fleet-gate.py");
	const yfWinScript = join(repoRoot, "scripts", "yf_win.py");
	const awBin = join(repoRoot, "bin", "aw");
	let budgetHint = "";

	const runPythonScript = async (
		scriptPath: string,
		args: string[],
		input?: string,
		timeoutMs = 30_000,
		env?: NodeJS.ProcessEnv,
	): Promise<RunResult> => {
		const py = findPython();
		if (!py) return { ok: false, out: "", err: "Python 3.9+ not found on PATH." };
		if (!existsSync(scriptPath)) return { ok: false, out: "", err: `Missing ${scriptPath}` };
		return run(py[0], [...py.slice(1), "-B", "-X", "utf8", scriptPath, ...args], input, timeoutMs, env);
	};

	const runYfCli = async (argv: string[], timeoutMs = 30_000, env?: NodeJS.ProcessEnv): Promise<RunResult> => {
		if (!IS_WIN && existsSync(awBin)) {
			return run(awBin, argv, undefined, timeoutMs, env);
		}
		if (existsSync(yfWinScript)) {
			return runPythonScript(yfWinScript, argv, undefined, timeoutMs, env);
		}
		return { ok: false, out: "", err: `Missing ${IS_WIN ? yfWinScript : awBin}; run install script or check repo root.` };
	};

	const runSlash = async (prompt: string, ctx: ExtensionCommandContext): Promise<RunResult> => {
		const payload = JSON.stringify({
			lastUserInput: prompt,
			hookEventName: "PreInvocation",
			invocationNum: 1,
			conversationId: sessionEnv(ctx).ANTIGRAVITY_CONVERSATION_ID || "",
		});
		const res = await runPythonScript(gateScript, ["--mode", "slash"], payload, 30_000, sessionEnv(ctx));
		return res.ok && res.out ? { ...res, out: slashMarkdown(res.out) } : res;
	};

	const refreshBudgetCache = async (ctx?: SessionCtx): Promise<void> => {
		if (!existsSync(awBin) && !existsSync(yfWinScript)) return;
		const res = await runYfCli(["budget", "--brief"], 4_000, sessionEnv(ctx));
		if (res.ok && res.out) budgetHint = res.out.split("\n")[0].trim().slice(0, 240);
	};

	pi.registerCommand("fleet", {
		description: "YieldFleet control panel & zero-token fleet commands (e.g. /fleet status, budget, workers, gate on|off)",
		handler: async (args, ctx) => {
			const trimmed = args.trim();
			const res = await runSlash("/fleet" + (trimmed ? ` ${trimmed}` : ""), ctx);
			if (res.ok) show(ctx, res.out, "info");
			else show(ctx, `YieldFleet /fleet failed: ${res.err || res.out}`, "error");
		},
	});

	pi.registerCommand("yf", {
		description: "YieldFleet quick passthrough (budget/quota, plan, list, discover, benchmark list|status|compare|frontier-list|frontier-status, inspect, workers, status, workflow status)",
		handler: async (args, ctx) => {
			const trimmed = args.trim();
			if (!trimmed) return show(ctx, YF_USAGE, "warning");
			if (SHELL_META_RE.test(trimmed)) {
				return show(ctx, "Rejected: shell metacharacters are not allowed in /yf.", "warning");
			}
			const tokens = trimmed.split(/\s+/);
			if (tokens.some((t) => !TOKEN_OK_RE.test(t))) {
				return show(ctx, `Rejected: unsupported argument characters. ${YF_USAGE}`, "warning");
			}
			const sub = tokens[0];
			if (sub === "workers" || sub === "status") {
				const res = await runSlash(`/fleet ${sub}`, ctx);
				return show(ctx, res.ok ? res.out : `YieldFleet failed: ${res.err || res.out}`, res.ok ? "info" : "error");
			}
			const isBudget = sub === "budget" || sub === "quota";
			const isWorkflowStatus = sub === "workflow" && tokens.length === 2 && tokens[1] === "status";
			const isBench = sub === "benchmark" || sub === "bench";
			const isDiscover = sub === "discover";
			const isInspect = sub === "inspect";
			if (!isBudget && sub !== "plan" && sub !== "list" && !isDiscover && !isInspect && !isWorkflowStatus && !isBench) {
				return show(ctx, YF_USAGE, "warning");
			}
			if (isBudget && tokens.slice(1).some((t) => !BUDGET_RO_FLAGS.has(t))) {
				return show(ctx, `Rejected: /yf budget is read-only. ${YF_USAGE}`, "warning");
			}
			if (isDiscover && tokens.includes("--self-test")) {
				return show(ctx, "Rejected: --self-test is not allowed in /yf discover.", "warning");
			}
			if (isBench) {
				const benchSub = tokens[1] ?? "list";
				if (!BENCH_RO_SUBS.has(benchSub)) {
					return show(ctx, "Rejected: /yf benchmark is read-only (use `run`, `refresh`, `record-hint`, `record-ref`, or `frontier` via `yf benchmark ...` in shell). " + YF_USAGE, "warning");
				}
			}
			const argv = isBudget && tokens.length === 1
				? ["budget", "--brief"]
				: isBench && tokens.length === 1
					? ["benchmark", "list"]
					: tokens;
			const res = await runYfCli(argv, 30_000, sessionEnv(ctx));
			if (res.ok && isBudget && res.out) budgetHint = res.out.split("\n")[0].trim().slice(0, 240);
			show(ctx, res.ok ? (res.out || "(ok)") : (res.err || res.out), res.ok ? "info" : "error");
		},
	});

	// Enforce focus-pool rules, scheduled time windows, and optional English inter-agent gate
	// on outbound shell tool calls (matches Antigravity's PreToolUse hook; strictly fail-open).
	pi.on("tool_call", async (event, ctx: ExtensionContext) => {
		if (event.toolName !== "bash" && event.toolName !== "powershell") return undefined;
		const cmd = typeof event.input?.command === "string" ? event.input.command : "";
		if (!cmd.trim()) return undefined;
		if (!existsSync(gateScript) || !findPython()) return undefined;
		try {
			const payload = JSON.stringify({
				toolCall: { name: "run_command", args: { CommandLine: cmd } },
				conversationId: sessionEnv(ctx).ANTIGRAVITY_CONVERSATION_ID || "",
				cwd: process.cwd(),
			});
			const res = await runPythonScript(gateScript, ["--mode", "hook"], payload, 5_000, sessionEnv(ctx));
			if (!res.ok || !res.out) return undefined;
			const { decision, reason } = parseHookDecision(res.out);
			if (decision === "deny") {
				return { block: true, reason: reason || "Blocked by YieldFleet gate." };
			}
			if (decision === "force_ask") {
				if (ctx?.hasUI && typeof ctx.ui?.confirm === "function") {
					const approved = await ctx.ui.confirm("YieldFleet Gate", reason || "Allow this command?");
					if (approved) return undefined;
				}
				return { block: true, reason: reason || "Declined or requires confirmation under YieldFleet gate." };
			}
		} catch {
			// Fail open on unexpected hook error so Pi remains usable.
		}
		return undefined;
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
