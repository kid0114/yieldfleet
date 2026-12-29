#!/usr/bin/env python3
"""Read-only OSS hygiene gate. Findings are advisory data; exit 1 blocks release."""

import argparse
import ast
import fnmatch
import io
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import tokenize

SKIP_DIRS = {".git", "__pycache__", "node_modules"}
HOME_PATH = re.compile(r'(?:(?<=file://)|(?<![A-Za-z0-9._/-]))/(?:Users|home)/([A-Za-z0-9_.-]+)')
PYTHON_PATH = re.compile(r"/usr/bin/" r"python3\b")
PERSONAL_DIR = re.compile(r"~/(?:TODO" r"-idea|no" r"tes|issue" r"base)(?=$|[/\s`'\".,:;)\]}])")
UNPUBLISHED = re.compile(r"agent" r"-brainstorm|META" r"_API_KEY|pi-muse" r"-code")
# The supported runtime credential guard is not public billing advice.
RUNTIME_CREDENTIAL = re.compile(r"\$\{META" r"_API_KEY(?::-[^}]*)?\}")
IPV4 = re.compile(r"(?<![\w.])(?:\d{1,3}\.){3}\d{1,3}(?:/\d{1,2})?(?![\w.])")
EMAIL = re.compile(r'(?<![\w.+-])[\w.!%+\-]+@([A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+)(?![\w-])')
PLACEHOLDERS = {"example", "user", "username", "runner", "test", "yourname", "your-user", "your-username"}
ALLOW = re.compile(r"#\s*hygiene:allow(?:\s+.*)?$")
SYNTHETIC = re.compile(r"\b(?:RFC\s*\d+|CIDR|synthetic|example|fixture|documentation)\b", re.I)
PRIVATE_NETWORKS = tuple(ipaddress.IPv4Network(network) for network in
                         ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10"))


def has_allow(line):
    """Require an actual comment, not a quoted pragma in a fixture or regex."""
    quote = None
    escaped = False
    for index, char in enumerate(line):
        if escaped:
            escaped = False
        elif char == "\\" and quote != "'":
            escaped = True
        elif quote:
            if char == quote:
                quote = None
        elif char in "\"'`":
            quote = char
        elif char == "#":
            return ALLOW.fullmatch(line[index:]) is not None
    return False


def fixture_lines(path, text):
    """Only IPs in explicit test functions are synthetic; other rules still apply."""
    if path.suffix != ".py":
        return set()
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return set()
    lines = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and (
            node.name.startswith("test_") or "self_test" in node.name
        ):
            lines.update(range(node.lineno, node.end_lineno + 1))
    return lines


def ignored_walk(root):
    """Fallback for unpacked source trees; honor nested ignore files and negations."""
    def walk(directory, inherited):
        rules = list(inherited)
        ignore = directory / ".gitignore"
        if ignore.is_file() and not ignore.is_symlink():
            for line in ignore.read_text(encoding="utf-8").splitlines():
                if line and not line.startswith("#"):
                    rules.append((directory, line))
        for entry in sorted(directory.iterdir()):
            if entry.is_symlink() or entry.name in SKIP_DIRS:
                continue
            ignored = False
            for base, rule in rules:
                negate = rule.startswith("!")
                pattern = rule[1:] if negate else rule
                directory_only = pattern.endswith("/")
                pattern = pattern.rstrip("/")
                relative = entry.relative_to(base).as_posix()
                anchored = pattern.startswith("/") or "/" in pattern
                candidate = relative if anchored else entry.name
                if (not directory_only or entry.is_dir()) and fnmatch.fnmatchcase(candidate, pattern.lstrip("/")):
                    ignored = not negate
            if ignored:
                continue
            if entry.is_dir():
                yield from walk(entry, rules)
            elif entry.is_file():
                yield entry
    yield from walk(root, [])


def source_files(root):
    try:
        result = subprocess.run(
            ["git", "-C", str(root), "ls-files", "--cached", "--others", "--exclude-standard", "-z", "--", "."],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=False,
        )
    except FileNotFoundError:
        result = None
    if result is None or result.returncode:
        yield from ignored_walk(root)
        return
    for name in sorted(set(os.fsdecode(result.stdout).split("\0")) - {""}):
        path = root / name
        if any(part in SKIP_DIRS for part in Path(name).parts):
            continue
        # Never inspect a symlink target outside the requested repository.
        if path.is_symlink() or root not in path.resolve().parents:
            continue
        if path.is_file():
            yield path


def scan(root):
    findings = []
    for path in source_files(root):
        try:
            data = path.read_bytes()
            if b"\0" in data:
                continue
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            continue
        except OSError as error:
            findings.append({"file": path.relative_to(root).as_posix(), "line": 0,
                             "rule": "read-error", "snippet": str(error)})
            continue
        fixtures = fixture_lines(path, text)
        # tokenize correctly distinguishes comments from triple-quoted Python strings.
        comments = {}
        if path.suffix == ".py":
            try:
                comments = {token.start[0]: token.string for token in tokenize.generate_tokens(io.StringIO(text).readline)
                            if token.type == tokenize.COMMENT}
            except (tokenize.TokenError, IndentationError):
                pass
        shell = path.suffix in {".sh", ".bash", ".zsh", ".ksh"} or re.match(
            r"#![^\n]*\b(?:bash|sh|zsh|ksh)\b", text
        ) is not None
        for number, line in enumerate(text.splitlines(), 1):
            if (ALLOW.fullmatch(comments.get(number, "")) if path.suffix == ".py" else has_allow(line)):
                continue
            rules = set()
            if PERSONAL_DIR.search(line):
                rules.add("personal-directory")
            unpublished = [match.group(0) for match in UNPUBLISHED.finditer(line)]
            if unpublished:
                runtime_credential = (
                    path.relative_to(root).as_posix() == "scripts/agent-delegate.sh"
                    and shell and RUNTIME_CREDENTIAL.search(line)
                    and all(token == "META" + "_API_KEY" for token in unpublished)
                )
                if not runtime_credential:
                    rules.add("unpublished-token")
            if any(match.group(1).lower() not in PLACEHOLDERS for match in HOME_PATH.finditer(line)):
                rules.add("personal-home")
            for match in PYTHON_PATH.finditer(line):
                before = line[:match.start()]
                if not (shell and (re.search(r"\becho\s+$", before) or before.endswith(":-"))):
                    rules.add("hardcoded-python")
            for match in EMAIL.finditer(line):
                domain = match.group(1).lower()
                local = match.group(0).split("@", 1)[0].lower()
                if (domain not in {"example.com", "example.org", "example.net", "localhost.localdomain"}
                        and not domain.endswith((".example", ".test", ".invalid", ".example.com", ".example.org", ".example.net"))
                        and "noreply" not in local and "no-reply" not in local):
                    rules.add("email")
            for match in IPV4.finditer(line):
                literal = match.group(0)
                try:
                    address = ipaddress.IPv4Address(literal.split("/")[0])
                except ipaddress.AddressValueError:
                    continue
                private = any(address in network for network in PRIVATE_NETWORKS)
                if not private or number in fixtures:
                    continue
                if "/" in literal:
                    try:
                        ipaddress.IPv4Network(literal, strict=True)
                        continue  # A network address with CIDR is explicit network documentation.
                    except ValueError:
                        pass
                if SYNTHETIC.search(line) and (path.suffix in {".md", ".rst", ".txt"} or line.lstrip().startswith("#")):
                    continue
                rel_posix = path.relative_to(root).as_posix()
                if (rel_posix.startswith("defaults/frontier/schema/fixtures/")
                        and re.search(r'"(?:core|validation)"\s*:\s*"' + re.escape(literal) + r'"', line)):
                    continue
                rules.add("private-ip")
            for rule in sorted(rules):
                findings.append({"file": path.relative_to(root).as_posix(), "line": number,
                                 "rule": rule, "snippet": line.strip()[:240]})
    return findings


def self_test():
    results = []
    with tempfile.TemporaryDirectory(prefix="oss-hygiene-", dir=os.environ.get("AGY_SCRATCH")) as directory:
        root = Path(directory).resolve()
        sample = root / "sample.txt"

        def check(name, text, expected, filename="sample.txt"):
            sample.unlink(missing_ok=True)
            target = root / filename
            target.write_text(text, encoding="utf-8")
            actual = {finding["rule"] for finding in scan(root)}
            results.append({"test": name, "passed": actual == expected})
            target.unlink()

        check("clean placeholders", "/Users/" + "example /home/" + "user /home/" + "runner\nuser@example.com\n", set())
        check("personal home", "/Users/" + "alice/project", {"personal-home"})
        check("Linux home", "/home/" + "alice/project", {"personal-home"})
        for personal in ("TODO" + "-idea", "no" + "tes", "issue" + "base"):
            check("personal directory " + personal, "~/" + personal + "/private.md", {"personal-directory"})
            check("personal directory at end " + personal, "~/" + personal, {"personal-directory"})
        for token in ("agent" + "-brainstorm", "META" + "_API_KEY", "pi-muse" + "-code"):
            check("unpublished token " + token, "Never publish `" + token + "`.", {"unpublished-token"})
            check("unpublished token in fixture " + token, "def test_leak():\n    value = '" + token + "'\n",
                  {"unpublished-token"}, "sample.py")
        (root / "scripts").mkdir()
        runtime = root / "scripts" / "agent-delegate.sh"
        runtime.write_text('#!/bin/bash\nif [[ -n "${META' + '_API_KEY:-}" ]]; then exit 0; fi\n', encoding="utf-8")
        results.append({"test": "supported runtime credential guard is not private billing advice",
                        "passed": not scan(root)})
        runtime.write_text('#!/bin/bash\n# Prefer META' + '_API_KEY for private billing\n', encoding="utf-8")
        results.append({"test": "runtime file comments cannot bypass unpublished token check",
                        "passed": {finding["rule"] for finding in scan(root)} == {"unpublished-token"}})
        runtime.unlink()
        check("file URL home", "file:///Users/" + "alice/repo", {"personal-home"})
        check("synthetic home segment still clean", "/synthetic/home/.local/bin/muse", set())
        check("non-root home segment not matched", "/synthetic/home/.local/bin/muse /home/" + "bob/work", {"personal-home"})
        python = "/usr/bin/" + "python3"
        check("hardcoded interpreter", "#!" + python, {"hardcoded-python"}, "sample.sh")
        check("portable fallbacks", "echo " + python + "\nx=${PYTHON:-" + python + "}\n", set(), "sample.sh")
        check("email", "alice@" + "real-company.org", {"email"})
        check("email before sentence period", "email alice@" + "realcorp.com.", {"email"})
        check("inline allowance", "/Users/" + "alice # hygiene:" + "allow\n", set())
        check("quoted pragma is not an allowance", "/Users/" + "alice '# hygiene:" + "allow'", {"personal-home"})
        check("Python comment allowance", "path = '/Users/" + "alice' # hygiene:" + "allow\n", set(), "sample.py")
        for address in ("192.168.42.7", "10.44.8.2", "172.20.5.9", "100.64.1.2", "100.127.2.3"):
            check("private address " + address, address, {"private-ip"})
        check("public and network documentation", "127.0.0.1 0.0.0.0 100.128.1.2 10.0.0.0/8 192.168.0.0/16", set())
        check("synthetic docs", "RFC example: 192.168.42.7", set(), "sample.md")
        check("explicit test fixture", "def test_network():\n    ip = '192.168.42.7'\n", set(), "sample.py")
        check("production IP is not a fixture", "ip = '192.168.42.7'\n", {"private-ip"}, "sample.py")
        (root / ".gitignore").write_text("ignored.txt\n", encoding="utf-8")
        (root / "ignored.txt").write_text("/Users/" + "alice", encoding="utf-8")
        (root / "binary.dat").write_bytes(b"\0/Users/" + b"alice")
        for name in SKIP_DIRS - {".git"}:
            (root / name).mkdir()
            (root / name / "leak.txt").write_text("/Users/" + "alice", encoding="utf-8")
        results.append({"test": "ignored, binary and excluded directories", "passed": not scan(root)})
        # Exercise Git's ignore semantics too, including ignored-but-tracked files.
        try:
            initialized = subprocess.run(["git", "init", "-q", str(root)],
                                         stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        except FileNotFoundError:
            initialized = None
        if initialized is not None and initialized.returncode == 0:
            subprocess.run(["git", "-C", str(root), "add", "-f", "ignored.txt"],
                           check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            found = scan(root)
            results.append({"test": "Git includes tracked files even when ignored",
                            "passed": len(found) == 1 and found[0]["file"] == "ignored.txt"})
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--json", action="store_true", help="Emit only a JSON array")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        results = self_test()
        if args.json:
            print(json.dumps(results))
        else:
            for result in results:
                print(f"[{'PASS' if result['passed'] else 'FAIL'}] {result['test']}")
            print(f"{sum(not result['passed'] for result in results)} failures")
        return int(any(not result["passed"] for result in results))
    root = args.root.resolve()
    if not root.is_dir():
        parser.error("--root must be a directory")
    findings = scan(root)
    if args.json:
        print(json.dumps(findings, ensure_ascii=True))
    else:
        for finding in findings:
            print("{file}:{line}:{rule}:{snippet}".format(**finding))
    return int(bool(findings))


if __name__ == "__main__":
    raise SystemExit(main())
