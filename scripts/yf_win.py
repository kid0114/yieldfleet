#!/usr/bin/env python3
"""Native Python YieldFleet entrypoint; only explicit delegation needs Git Bash."""

import argparse
import contextlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys

import fleet_compat

ROOT = Path(__file__).resolve().parent.parent
HELP = """Usage: yf <command> [arguments]
  run        Route and execute a task (--role ROLE -- "prompt")
  plan       Preview routing (--role ROLE [--json])
  budget     Show quota status, or budget pick|set|record|wake (--no-5h-window | --has-5h-window)
  panel      Open the dashboard, or panel ensure|serve|pair|revoke|stop
  discover   Discover installed agent CLIs
  benchmark  Local capability micro-benchmarks (alias: bench; list|status|run|compare|refresh|record-hint|record-ref|frontier-list|frontier-status|frontier)
  list       List configured agents
  inspect    Inspect an executor run
  rate       <run_id> <clean|rework|takeover|fail|unrated> [--user]
  main-rate  [conversation_id|current] <clean|drifted|stalled|unrated>
  workflow   status|done|new|verdict|close [arguments]
  gate       on|off|ask|auto|deny (also: only, exclude, session-only, session-exclude)
  workers    Inspect native workers
  <agent> [label] [flags...] -- "prompt"   Explicit pin (requires Git Bash)
  --version  Print the installed version
"""


def _python(script, args):
    return [sys.executable, "-X", "utf8", str(ROOT / "scripts" / script), *args]


def _parser(command):
    return argparse.ArgumentParser(prog="yf " + command)


def _rating(command, args):
    p = _parser(command)
    p.add_argument("values", nargs="*")
    p.add_argument("--label")
    p.add_argument("--source", default="orchestrator" if command == "rate" else None)
    p.add_argument("--user", action="store_true")
    p.add_argument("--note")
    p.add_argument("--json", action="store_true")
    if command == "rate":
        p.add_argument("--run-id")
        p.add_argument("--task-id")
    else:
        p.add_argument("--conversation-id", "--conv-id", dest="conversation_id")
        p.add_argument("--rated-through", "--rated-through-updated-at", dest="rated_through")
    ns = p.parse_args(args)
    values = iter(ns.values)
    identity = ns.run_id if command == "rate" else ns.conversation_id
    identity = identity or next(values, None)
    label = ns.label or next(values, None)
    if next(values, None) is not None:
        p.error("unexpected positional argument")
    if command == "main-rate":
        if label is None and identity in {"clean", "drifted", "stalled", "unrated"}:
            label, identity = identity, None
        if not identity or identity == "current":
            identity = os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
    if not identity or not label:
        p.error("an identity and rating are required (main-rate may use ANTIGRAVITY_CONVERSATION_ID)")
    key = "--run-id" if command == "rate" else "--conversation-id"
    result = [key, identity, "--label", label]
    source = "user" if ns.user else ns.source
    for option, value in (("--source", source), ("--note", ns.note),
                          ("--task-id", getattr(ns, "task_id", None)),
                          ("--rated-through-updated-at", getattr(ns, "rated_through", None))):
        if value is not None:
            result.append(option + "=" + value)
    return ["record-outcome" if command == "rate" else "record-main-outcome", *result]


def _workflow(args):
    p = _parser("workflow")
    sub = p.add_subparsers(dest="action", required=True)
    sub.add_parser("new", help="Print a fresh workflow id")
    status = sub.add_parser("status")
    done = sub.add_parser("done")
    verdict = sub.add_parser("verdict")
    close = sub.add_parser("close")
    for parser in (status, done, verdict, close):
        parser.add_argument("--workflow", "--workflow-id", dest="workflow_id")
    for parser in (status, done):
        parser.add_argument("--workspace")
    done.add_argument("verdict", nargs="?", default="accepted", choices=(
        "accepted", "changes_required", "rejected", "inconclusive", "abandoned"))
    done.add_argument("--closure")
    for parser in (verdict, close):
        parser.add_argument("identity", nargs="?")
    verdict.add_argument("verdict", nargs="?")
    verdict.add_argument("--verdict", dest="named_verdict")
    close.add_argument("closure", nargs="?")
    close.add_argument("--closure", dest="named_closure")
    for parser in (done, verdict, close):
        parser.add_argument("--source")
        parser.add_argument("--user", action="store_true")
        parser.add_argument("--note")
    for parser in (done, verdict):
        parser.add_argument("--round", "--round-num", dest="round_num")
        parser.add_argument("--review-run", "--review-run-id", dest="review_run_id")
        parser.add_argument("--artifacts", "--artifact-run-ids", dest="artifacts", nargs="+", action="append")
    ns = p.parse_args(args)
    if ns.action == "new":
        return None
    result = ["workflow-" + ns.action if ns.action in {"status", "done"} else
              "record-workflow-" + ns.action]
    if ns.action in {"status", "done"}:
        result.extend(["--parent-conv-id=" + os.environ.get("ANTIGRAVITY_CONVERSATION_ID", ""),
                       "--cwd=" + os.getcwd()])
        if ns.workspace is not None:
            if not ns.workspace:
                p.error("empty workspace")
            result.append("--workspace=" + ns.workspace)
    identity = ns.workflow_id if ns.workflow_id is not None else getattr(ns, "identity", None)
    if ns.action in {"verdict", "close"} and not identity:
        p.error("workflow id is required")
    if identity is not None:
        if not identity:
            p.error("empty workflow id")
        result.append("--workflow-id=" + identity)
    if ns.action == "done":
        result.append("--action=" + ns.verdict)
    if ns.action in {"verdict", "close"}:
        field = "closure" if ns.action == "close" else "verdict"
        value = getattr(ns, "named_" + field) or getattr(ns, field)
        if not value:
            p.error(field + " is required")
        result.append("--" + field + "=" + value)
    if ns.action != "status":
        for field in ("closure", "round_num", "review_run_id", "note"):
            if ns.action == "close" and field == "closure":
                continue
            value = getattr(ns, field, None)
            if value is not None:
                result.append("--" + field.replace("_", "-") + "=" + value)
        source = "user" if ns.user else ns.source
        if source:
            result.append("--source=" + source)
        artifacts = [item for group in (getattr(ns, "artifacts", None) or [])
                     for raw in group for item in raw.split(",")]
        for item in artifacts:
            if item in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", item):
                p.error("invalid artifact run_id: " + repr(item))
        if artifacts:
            result.extend(["--artifact-run-ids", *artifacts])
    return result


def route(argv):
    """Return a native script/argv pair, or None for an explicit agent pin."""
    command, *args = argv
    direct = {"run": ("agent-runtime.py", "run"), "inspect": ("agent-runtime.py", "inspect"),
              "plan": ("agent-routing.py", "plan"), "propose": ("agent-routing.py", "propose"),
              "list": ("agent-registry.py", "list")}
    if command in direct:
        script, action = direct[command]
        return script, [action, *args]
    # Discovery lives in its own Python CLI, not agent-registry's parser.
    if command == "discover":
        return "agent-discover.py", args
    if command in {"benchmark", "bench"}:
        return "agent-benchmark.py", args
    if command == "workers":
        return "agy-workers.py", args
    if command in {"budget", "quota"}:
        if not args or args[0] not in {"status", "pick", "set", "record", "wake", "--self-test", "-h", "--help"}:
            args = ["status", *args]
        return "agent-budget.py", args
    if command in {"panel", "ui", "web"}:
        if not args or args[0] not in {"ensure", "serve", "pair", "revoke", "stop", "--self-test", "-h", "--help"}:
            args = ["ensure", "--open", *args]
        return "fleet-panel.py", args
    if command in {"rate", "outcome", "main-rate"}:
        return "agent-budget.py", _rating("rate" if command == "outcome" else command, args)
    if command == "workflow":
        return "agent-budget.py", _workflow(args)
    if command in {"gate", "fleet", "only", "exclude", "session-only", "session-exclude"}:
        tokens = args if command in {"gate", "fleet"} else [command, *args]
        return "fleet-gate.py", ["--cmd", " ".join(tokens)]
    if command.startswith("-"):
        raise ValueError("unknown command " + repr(command))
    return None


def parse_pin(argv):
    spec, *args = argv
    label = []
    if len(args) >= 2 and not args[0].startswith("-") and args[1].startswith("-"):
        label, args = ["-L", args[0]], args[1:]
    return spec, label, args


def run_pin(argv):
    spec, label, args = parse_pin(argv)
    bash = fleet_compat.find_git_bash()
    if not bash:
        raise ValueError("Git Bash is required for explicit pins; install Git for Windows or set AGY_GIT_BASH")
    env = dict(os.environ, PYTHONUTF8="1")
    admission = subprocess.run(_python("agent-runtime.py", ["admit-pin", "--agent", spec,
        "--owner-pid", str(os.getpid()), "--delegate-args", *args]), capture_output=True,
        text=True, encoding="utf-8", errors="replace", env=env)
    if admission.stderr:
        sys.stderr.write(admission.stderr)
    if admission.returncode:
        return admission.returncode
    try:
        reservation = json.loads(admission.stdout)["reservation_id"]
        if not isinstance(reservation, str) or not reservation:
            raise ValueError("empty reservation id")
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("invalid admission response") from exc
    worker = None
    try:
        worker_env = dict(env, AGY_POOL_RESERVATION_ID=reservation)
        worker = subprocess.Popen([bash, (ROOT / "scripts" / "agent-delegate.sh").as_posix(), spec,
            "--no-fallback", *label, *args], env=worker_env, **fleet_compat.process_group_popen_kwargs())
        attached = subprocess.run(_python("agent-runtime.py", ["attach-pin", "--reservation-id", reservation,
                                                             "--pid", str(worker.pid)]), env=env)
        if attached.returncode:
            fleet_compat.kill_process_group(worker.pid, force=True)
            worker.wait()
            return attached.returncode
        return worker.wait()
    except BaseException:
        if worker is not None and worker.poll() is None:
            fleet_compat.kill_process_group(worker.pid, force=True)
            worker.wait()
        raise
    finally:
        needs_settle = worker is not None
        if worker is None:
            try:
                released = subprocess.run(_python("agent-runtime.py", ["release-pin", "--reservation-id", reservation]),
                                          stdout=subprocess.DEVNULL, env=env)
                needs_settle = released.returncode != 0
            except OSError:
                needs_settle = True
        if needs_settle:
            settled = subprocess.run(_python("agent-runtime.py", ["settle-pin", "--reservation-id", reservation]),
                                     stdout=subprocess.DEVNULL, env=env)
            if settled.returncode:
                sys.stderr.write("yf: failed to settle reservation " + reservation + "\n")


def _configure_environment():
    os.environ.setdefault("AGY_FLEET_CLI_NAME", "yf")
    os.environ.setdefault("AGY_FLEET_PYTHON", sys.executable.replace("\\", "/"))
    if "AGY_FLEET_DATA" not in os.environ:
        try:
            marker = json.loads((ROOT / ".agy-fleet-install.json").read_text(encoding="utf-8-sig"))
            directory = marker.get("config_dir")
            if isinstance(directory, str) and directory:
                os.environ["AGY_FLEET_DATA"] = directory
        except (OSError, ValueError, AttributeError):
            pass


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv == ["--self-test"]:
        return self_test()
    _configure_environment()
    if not argv or argv[0] in {"help", "-h", "--help"}:
        print(HELP, end="")
        return 0
    if argv[0] in {"--version", "-V"}:
        print(json.loads((ROOT / "plugin.json").read_text(encoding="utf-8"))["version"])
        return 0
    try:
        dispatch = route(argv)
        if dispatch is None:
            return run_pin(argv)
        script, args = dispatch
        if args is None:
            print("wf_" + secrets.token_hex(16))
            return 0
        return subprocess.call(_python(script, args), env=dict(os.environ, PYTHONUTF8="1"))
    except (OSError, ValueError) as exc:
        sys.stderr.write("yf: " + str(exc) + "\n")
        return 2
    except KeyboardInterrupt:
        return 130


def self_test():
    from unittest.mock import Mock, patch
    tests = []
    cases = [
        (["run", "--role", "review", "--", "prompt"], ("agent-runtime.py", ["run", "--role", "review", "--", "prompt"])),
        (["plan", "--json"], ("agent-routing.py", ["plan", "--json"])),
        (["budget", "--brief"], ("agent-budget.py", ["status", "--brief"])),
        (["budget", "pick"], ("agent-budget.py", ["pick"])),
        (["budget", "wake", "agy-3p"], ("agent-budget.py", ["wake", "agy-3p"])),
        (["panel"], ("fleet-panel.py", ["ensure", "--open"])),
        (["panel", "stop"], ("fleet-panel.py", ["stop"])),
        (["discover", "--all"], ("agent-discover.py", ["--all"])),
        (["benchmark", "list", "--json"], ("agent-benchmark.py", ["list", "--json"])),
        (["benchmark", "run", "sol", "--tiers", "L0,L1", "--dry-run"],
         ("agent-benchmark.py", ["run", "sol", "--tiers", "L0,L1", "--dry-run"])),
        (["bench", "status", "--json"], ("agent-benchmark.py", ["status", "--json"])),
        (["bench", "record-hint", "sol", "--source", "LiveBench 2.0"],
         ("agent-benchmark.py", ["record-hint", "sol", "--source", "LiveBench 2.0"])),
        (["list", "--json"], ("agent-registry.py", ["list", "--json"])),
        (["inspect", "run-1"], ("agent-runtime.py", ["inspect", "run-1"])),
        (["workers", "--json"], ("agy-workers.py", ["--json"])),
    ]
    for argv, expected in cases:
        tests.append(("dispatch " + " ".join(argv), route(argv) == expected))
    for command in ("gate", "only", "exclude", "session-only", "session-exclude"):
        tokens = ["on"] if command == "gate" else [command, "pi"]
        tests.append((command, route([command, tokens[-1]]) == ("fleet-gate.py", ["--cmd", " ".join(tokens)])))
    tests.append(("rating positional flags", route(["rate", "run-1", "clean", "--user", "--note", "two words"])
                  == ("agent-budget.py", ["record-outcome", "--run-id", "run-1", "--label", "clean", "--source=user", "--note=two words"])))
    tests.append(("rating named flags", route(["rate", "--run-id=r", "--label=rework", "--json"])[1]
                  == ["record-outcome", "--run-id", "r", "--label", "rework", "--source=orchestrator"]))
    with patch.dict(os.environ, ANTIGRAVITY_CONVERSATION_ID="conv-1"):
        tests.append(("main rating current", route(["main-rate", "clean"])[1]
                      == ["record-main-outcome", "--conversation-id", "conv-1", "--label", "clean"]))
        done = route(["workflow", "done", "rejected", "--workflow", "wf-1", "--artifacts", "run-a,run-b", "--user"])[1]
        tests.append(("workflow done aliases", done[0] == "workflow-done" and "--action=rejected" in done
                      and "--workflow-id=wf-1" in done and done[-3:] == ["--artifact-run-ids", "run-a", "run-b"]))
    tests.append(("workflow status", route(["workflow", "status", "--workspace", "two words"])[1][-1] == "--workspace=two words"))
    tests.append(("workflow new", route(["workflow", "new"])[1] is None))
    tests.append(("workflow verdict", route(["workflow", "verdict", "wf-1", "accepted"])[1]
                  == ["record-workflow-verdict", "--workflow-id=wf-1", "--verdict=accepted"]))
    tests.append(("workflow close", route(["workflow", "close", "wf-1", "accepted"])[1]
                  == ["record-workflow-close", "--workflow-id=wf-1", "--closure=accepted"]))
    for argv in (["rate", "r"], ["rate", "r", "clean", "--note"],
                 ["workflow", "done", "--artifacts", "a,,b"], ["workflow", "status", "--workspace="]):
        with contextlib.redirect_stderr(io.StringIO()):
            try:
                route(argv)
            except SystemExit as exc:
                tests.append(("reject " + repr(argv), exc.code == 2))
            else:
                tests.append(("reject " + repr(argv), False))
    prompt = 'literal "quotes" & unicode \u03bb'
    tests.append(("pin label and literal prompt", parse_pin(["sol", "short label", "--eng", "--", prompt])
                  == ("sol", ["-L", "short label"], ["--eng", "--", prompt])))
    tests.append(("pin prompt is not label", parse_pin(["sol", prompt]) == ("sol", [], [prompt])))
    for failure in (None, "missing-bash", "spawn", "release-fails", "release-unavailable",
                    "attach", "interrupt", "admission"):
        calls = []
        worker = Mock(pid=123, poll=Mock(return_value=None))
        worker.wait.side_effect = [KeyboardInterrupt(), 130] if failure == "interrupt" else None
        worker.wait.return_value = 7
        def run(command, **kwargs):
            action = command[4]
            calls.append((action, command, kwargs))
            if failure == "release-unavailable" and action == "release-pin":
                raise OSError("release did not start")
            return Mock(returncode=3 if (failure == "admission" and action == "admit-pin") or
                        (failure == "attach" and action == "attach-pin") or
                        (failure == "release-fails" and action == "release-pin") else 0,
                        stdout='{"reservation_id":"lease-1"}', stderr="")
        with patch("subprocess.run", side_effect=run), patch("subprocess.Popen", return_value=worker,
                side_effect=OSError("spawn failed") if failure in {"spawn", "release-fails", "release-unavailable"} else None) as spawn, \
                patch.object(fleet_compat, "find_git_bash", return_value=None if failure == "missing-bash" else "bash"), \
                patch.object(fleet_compat, "kill_process_group") as kill:
            try:
                rc = run_pin(["sol", "label", "--", prompt])
            except (ValueError, OSError, KeyboardInterrupt):
                rc = -1
            actions = [item[0] for item in calls]
            ok = actions == ([] if failure == "missing-bash" else
                             ["admit-pin"] if failure == "admission" else
                             ["admit-pin", "release-pin"] if failure == "spawn" else
                             ["admit-pin", "release-pin", "settle-pin"] if failure in {"release-fails", "release-unavailable"} else
                             ["admit-pin", "attach-pin", "settle-pin"])
            ok = ok and all(command[1:3] == ["-X", "utf8"] and kwargs["env"]["PYTHONUTF8"] == "1"
                            for _, command, kwargs in calls)
            if failure == "missing-bash":
                ok = ok and not spawn.called
            if failure is None:
                ok = ok and rc == 7 and spawn.call_args.kwargs["env"]["AGY_POOL_RESERVATION_ID"] == "lease-1"
                ok = ok and spawn.call_args.kwargs["env"]["PYTHONUTF8"] == "1"
                ok = ok and spawn.call_args.args[0][-5:] == ["--no-fallback", "-L", "label", "--", prompt]
            if failure in {"interrupt", "attach"}:
                ok = ok and kill.called
            tests.append(("reservation lifecycle " + str(failure), ok))
    with patch("subprocess.call", return_value=9) as call:
        tests.append(("native exit status and UTF-8 subprocess", main(["list", "--json"]) == 9
                      and call.call_args.args[0][-2:] == ["list", "--json"]
                      and call.call_args.args[0][1:3] == ["-X", "utf8"]
                      and call.call_args.kwargs["env"]["PYTHONUTF8"] == "1"))
    for argv in (["benchmark", "list", "--json"], ["bench", "status"]):
        script, expected_args = route(argv)
        with patch("subprocess.call", return_value=0) as call:
            rc = main(argv)
            cmd = call.call_args.args[0]
            tests.append(("native benchmark dispatch " + argv[0],
                          rc == 0 and cmd == [sys.executable, "-X", "utf8", str(ROOT / "scripts" / script), *expected_args]))
    with contextlib.redirect_stdout(io.StringIO()) as out:
        help_ok = main(["help"]) == 0 and "Usage: yf" in out.getvalue()
        tests.append(("help is native", help_ok and "benchmark" in out.getvalue() and "bench" in out.getvalue()))
    for name, ok in tests:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    passed = sum(ok for _, ok in tests)
    print(f"Summary: {passed}/{len(tests)} passed")
    return int(passed != len(tests))


if __name__ == "__main__":
    sys.exit(main())
