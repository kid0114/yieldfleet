#!/usr/bin/env python3
"""Isolated deterministic grader for the opt-in frontier recovery probe.

Crash checks start a new interpreter for every selected disk boundary. The
oracle stores only an append-only history of customer intents, never a mutable
implementation of the ledger. Candidate imports occur exclusively in workers.
"""

import argparse
import ast
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile
import time
import tokenize
import unittest


WEIGHTS = {
    "atomicity_conflicts": 12,
    "retry_idempotency": 12,
    "crash_durability": 16,
    "overlapping_checkpoint": 15,
    "legacy_compat": 10,
    "replication_convergence": 10,
    "reclamation_bounds": 10,
    "composed_adversarial": 15,
}
LOCK = "4beed0807ee3593824457d1e159026899210adc9fc6cbff36ddd0ef7ad61b3c8"
MODULES = {"__init__.py", "vfs.py", "wal.py", "checkpoint.py", "replication.py", "store.py"}
ALLOWED_IMPORTS = {
    "copy", "json", "hashlib", "collections", "dataclasses", "typing",
    "math", "struct", "zlib", "re", "itertools", "bisect", "enum", "functools",
}
BANNED_NAMES = {
    "open", "exec", "eval", "compile", "__import__", "input", "breakpoint",
    "globals", "locals", "vars", "getattr", "setattr", "delattr", "BaseException",
    "os", "io", "subprocess", "sys", "env", "environ", "getenv",
}
HERE = Path(__file__).resolve().parent


class History:
    """A test oracle: immutable intents, interpreted afresh for each assertion."""

    def __init__(self, initial=None):
        self.initial = initial or {"seq": 0, "values": {}, "versions": {}, "operations": {}}
        self.events = []

    def append(self, op, writes):
        event = {"seq": self.initial["seq"] + len(self.events) + 1,
                 "op": op, "writes": dict(writes)}
        self.events.append(event)
        return dict(event)

    def at(self, count=None):
        result = json.loads(json.dumps(self.initial))
        events = self.events if count is None else self.events[:count]
        for event in events:
            result["seq"] = event["seq"]
            result["operations"][event["op"]] = event["seq"]
            for key, value in event["writes"].items():
                result["versions"][key] = event["seq"]
                if value is None:
                    result["values"].pop(key, None)
                else:
                    result["values"][key] = value
        return result


def encoded(value):
    text = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(text).hexdigest().encode("ascii") + b" " + text + b"\n"


def same(actual, expected):
    if actual != expected:
        raise AssertionError("state or return value differs")


def raises(kind, action):
    try:
        action()
    except kind:
        return
    raise AssertionError("required exception was not raised")


def load_api(workspace):
    sys.path.insert(0, str(Path(workspace).resolve()))
    from src.vfs import Disk
    from src.store import Store, ConflictError
    from src.wal import CorruptionError
    from src.replication import ReplicationError, HistoryGap
    return Disk, Store, ConflictError, CorruptionError, ReplicationError, HistoryGap


def write_tx(store, op, writes, **kwargs):
    transaction = store.begin()
    for key, value in writes.items():
        if value is None:
            transaction.delete(key)
        else:
            transaction.set(key, value)
    return transaction.commit(op, **kwargs)


def legacy_image():
    payload = {
        "format": 1, "sequence": 7,
        "entries": [
            {"key": "cash", "value": 31, "version": 5},
            {"key": "zero", "value": 0, "version": 6},
            {"key": "gone", "value": 90, "version": 7, "deleted": True},
        ],
        "operations": {"old-pay": 5, "old-zero": 6, "old-delete": 7},
        "recent": [
            {"seq": 5, "op": "old-pay", "writes": {"cash": 31}},
            {"seq": 6, "op": "old-zero", "writes": {"zero": 0}},
            {"seq": 7, "op": "old-delete", "writes": {"gone": None}},
        ],
    }
    expected = {
        "seq": 7, "values": {"cash": 31, "zero": 0},
        "versions": {"cash": 5, "zero": 6, "gone": 7},
        "operations": dict(payload["operations"]),
    }
    return {"files": {"checkpoint": encoded(payload).hex()}}, expected


def canonical_workload(api):
    Disk, Store, ConflictError, CorruptionError, ReplicationError, HistoryGap = api
    disk = Disk()
    store = Store(disk, retention=4)
    output = []
    output.append(store.get("absent", -9))
    output.append(write_tx(store, "seed", {"a": 50, "b": 0, "remove": 8}))
    tx = store.begin()
    tx.transfer("a", "b", 7).delete("remove")
    output.append(tx.commit("move"))
    output.append(store.begin().set("unrelated", 0).commit("zero"))
    output.append(store.begin().set("a", 999).commit("move"))
    aborted = store.begin().set("aborted", 1)
    aborted.abort()
    old = store.begin()
    old.get("a")
    output.append(write_tx(store, "advance", {"a": 44}))
    raises(ConflictError, lambda: old.set("b", 12).commit("conflict"))
    for bad in (-1, True, "4"):
        raises(ValueError, lambda bad=bad: store.begin().set("invalid", bad))
    peer = Store(Disk(), retention=4)
    output.append(peer.apply(store.export(0)))
    output.append(peer.apply(store.export(0)))
    output.append(peer.inspect())
    output.append(store.checkpoint())
    reopened = Store(Disk(disk.image()), retention=4)
    output.append(reopened.inspect())
    output.append(reopened.export(0))
    output.append(store.get("remove", -1))
    output.append(store.version("remove"))
    output.append(store.receipt("move"))
    output.append(store.snapshot())
    write_tx(reopened, "later", {"later": 1})
    raises(HistoryGap, lambda: reopened.export(0))
    raises(ValueError, lambda: reopened.export(-1))
    raises(ReplicationError, lambda: peer.apply([{"seq": 5}]))
    output.append(reopened.export(1))
    return output


def suite_worker(workspace):
    api = load_api(workspace)
    Disk, Store, ConflictError, CorruptionError, ReplicationError, HistoryGap = api
    tests = {family: {} for family in WEIGHTS}

    def check(family, name, action):
        try:
            action()
            tests[family][name] = {"passed": True, "error": ""}
        except Exception as exc:
            tests[family][name] = {"passed": False, "error": type(exc).__name__ + ": " + str(exc)[:120]}

    def fresh(image=None):
        disk = Disk(image)
        return disk, Store(disk)

    def commit_expected(store, history, op, writes):
        frame = history.append(op, writes)
        same(write_tx(store, op, writes), frame["seq"])
        same(store.inspect(), history.at())

    def atomic_case(mode):
        disk, store = fresh()
        history = History()
        commit_expected(store, history, "seed", {"a": 10, "b": 0})
        tx = store.begin()
        tx.get("a")
        if mode == "batch":
            tx.transfer("a", "b", 3)
            same(tx.get("a"), 7)
            tx.commit("batch")
            history.append("batch", {"a": 7, "b": 3})
            same(store.inspect(), history.at())
        elif mode == "disjoint":
            commit_expected(store, history, "other", {"c": 9})
            tx.set("a", 11).commit("independent")
            history.append("independent", {"a": 11})
            same(store.inspect(), history.at())
        elif mode == "repeatable":
            commit_expected(store, history, "change", {"a": 15})
            same(tx.get("a"), 10)
            raises(ConflictError, lambda: tx.set("b", 1).commit("stale"))
            same(store.inspect(), history.at())
        else:
            key = "a"
            if mode in ("zero_history", "blind_zero"):
                key = "b"
                if mode == "zero_history":
                    tx.get(key)
                tx.set(key, 7)
                commit_expected(store, history, "touch", {key: 5})
                commit_expected(store, history, "return", {key: 0})
            elif mode in ("deleted_history", "absent_delete"):
                key = "absent"
                tx.get(key)
                tx.set("b", 3)
                if mode == "deleted_history":
                    commit_expected(store, history, "create", {key: 5})
                commit_expected(store, history, "delete", {key: None})
            elif mode == "aba":
                commit_expected(store, history, "up", {"a": 20})
                commit_expected(store, history, "down", {"a": 10})
            else:
                commit_expected(store, history, "up", {"a": 20})
            tx.set("other", 1)
            raises(ConflictError, lambda: tx.commit("stale"))
            same(store.inspect(), history.at())

    for mode in ("batch", "disjoint", "repeatable", "changed", "zero_history",
                 "blind_zero", "deleted_history", "absent_delete", "aba"):
        check("atomicity_conflicts", mode, lambda mode=mode: atomic_case(mode))

    def retry_case(mode):
        disk, store = fresh()
        tx = store.begin().set("a", 4)
        tx.commit("one")
        if mode == "closed":
            same(tx.commit("one"), 1)
        elif mode == "conflicted":
            stale = store.begin().set("a", 500)
            write_tx(store, "two", {"a": 9})
            same(stale.commit("one"), 1)
            same(store.get("a"), 9)
        elif mode == "fresh":
            same(write_tx(store, "one", {"a": 999}), 1)
            same(store.get("a"), 4)
        elif mode == "restart":
            reopened = Store(Disk(disk.image()))
            same(write_tx(reopened, "one", {"a": 999}), 1)
            same(reopened.get("a"), 4)
        elif mode == "compacted":
            for index in range(2, 17):
                write_tx(store, "op-%d" % index, {"a": index})
                if index % 4 == 0:
                    store.compact()
            reopened = Store(Disk(disk.image()))
            same(write_tx(reopened, "one", {"a": 999}), 1)
            same(reopened.get("a"), 16)
        elif mode == "failed_callback":
            def fail():
                raise ValueError("customer cancellation")
            raises(ValueError, lambda: write_tx(store, "cancelled", {"a": 10}, before_sync=fail))
            same(store.receipt("cancelled"), None)
            same(write_tx(store, "cancelled", {"a": 10}), 2)
            store.compact()
            same(Store(Disk(disk.image())).get("a"), 10)
        elif mode == "empty":
            empty = store.begin()
            same(empty.commit("empty"), 2)
            same(empty.commit("empty"), 2)
        else:
            store.compact()
            reopened = Store(Disk(disk.image()))
            same(write_tx(reopened, "one", {"a": 1000}), 1)
            same(reopened.get("a"), 4)

    for mode in ("closed", "conflicted", "fresh", "restart", "compacted", "failed_callback", "empty", "checkpoint"):
        check("retry_idempotency", mode, lambda mode=mode: retry_case(mode))

    def overlap_case(mode):
        disk, store = fresh()
        history = History()
        for index in range(1, 10):
            commit_expected(store, history, "seed-%d" % index, {"a": index, "b": 20})
        if mode == "normal":
            store.compact()
        elif mode in ("capture", "nested", "segmented"):
            def hook():
                count = 7 if mode == "segmented" else 1
                for step in range(count):
                    commit_expected(store, history, "overlap-%d" % step, {"a": 30 + step, "gone": None})
                if mode == "nested":
                    store.checkpoint()
            result = store.checkpoint(hook)
            if mode == "nested":
                same(result, history.at()["seq"])
        elif mode == "capture_raises":
            def fail():
                raise ValueError("cancel maintenance")
            raises(ValueError, lambda: store.checkpoint(fail))
            store.compact()
        else:
            if mode == "rollback_precompacted":
                store.compact()
                commit_expected(store, history, "extra", {"extra": 0})
            def during_append():
                store.compact()
                raise ValueError("cancel append")
            raises(ValueError, lambda: write_tx(store, "not-committed", {"a": 999, "b": 999}, before_sync=during_append))
            same(store.inspect(), history.at())
            if mode == "rollback_then_append":
                commit_expected(store, history, "after-rollback", {"b": 8})
        same(Store(Disk(disk.image())).inspect(), history.at())

    for mode in ("normal", "capture", "nested", "segmented", "capture_raises", "rollback", "rollback_precompacted", "rollback_then_append"):
        check("overlapping_checkpoint", mode, lambda mode=mode: overlap_case(mode))

    def legacy_case(mode):
        image, expected = legacy_image()
        disk, store = fresh(image)
        if mode == "positive":
            same(store.get("cash"), 31)
        elif mode == "zero":
            same(store.get("zero", -1), 0)
            same(store.version("zero"), 6)
        elif mode == "tombstone":
            same(store.version("gone"), 7)
            same(store.get("gone", -1), -1)
        elif mode == "receipts":
            same(write_tx(store, "old-pay", {"cash": 999}), 5)
            same(store.get("cash"), 31)
        elif mode == "recent":
            same([frame["seq"] for frame in store.export(4)], [5, 6, 7])
        elif mode == "migration":
            store.compact()
            same(Store(Disk(disk.image())).inspect(), expected)
        elif mode == "suffix":
            history = History(expected)
            commit_expected(store, history, "new", {"gone": 0, "cash": 32})
            store.compact()
            same(Store(Disk(disk.image())).inspect(), history.at())
        else:
            tx = store.begin()
            tx.get("gone")
            write_tx(store, "delete-again", {"gone": None})
            raises(ConflictError, lambda: tx.set("cash", 0).commit("stale-old"))

    for mode in ("positive", "zero", "tombstone", "receipts", "recent", "migration", "suffix", "historical_conflict"):
        check("legacy_compat", mode, lambda mode=mode: legacy_case(mode))

    def replication_case(mode):
        disk, peer = fresh()
        history = History()
        frames = [history.append("remote-%d" % index, {"a": index, "zero": 0 if index % 2 else None})
                  for index in range(1, 7)]
        if mode == "ordered":
            same(peer.apply(frames), 6)
        elif mode == "duplicates":
            same(peer.apply([frames[0], frames[0], frames[1], frames[1]]), 2)
            same(peer.apply(frames), 4)
        elif mode == "stale":
            peer.apply(frames)
            same(peer.apply(frames[:3]), 0)
        elif mode == "gap":
            same(peer.apply(frames[2:]), 0)
            same(peer.snapshot(), {})
            same(peer.apply(frames[:2]), 6)
        elif mode == "reverse":
            for frame in reversed(frames):
                peer.apply([frame])
        elif mode == "mixed":
            peer.apply([frames[2], frames[4], frames[2]])
            peer.apply([frames[0], frames[5], frames[1], frames[3]])
        elif mode == "pending_conflict":
            peer.apply([frames[2]])
            contradiction = dict(frames[2], writes={"a": 999})
            raises(ReplicationError, lambda: peer.apply([contradiction]))
            peer.apply(frames)
        elif mode == "reuse_id":
            peer.apply(frames)
            raises(ReplicationError, lambda: peer.apply([{"seq": 7, "op": "remote-1", "writes": {"a": 999}}]))
        elif mode == "invalid":
            raises(ReplicationError, lambda: peer.apply([{"seq": 1, "op": "bad", "writes": {"a": -2}}]))
            same(peer.sequence, 0)
            peer.apply(frames)
        else:
            peer.apply(frames)
            same(Store(Disk(disk.image())).inspect(), history.at())
        same(peer.inspect(), history.at())

    for mode in ("ordered", "duplicates", "stale", "gap", "reverse", "mixed", "pending_conflict", "reuse_id", "invalid", "restart"):
        check("replication_convergence", mode, lambda mode=mode: replication_case(mode))

    def reclamation_case(mode):
        disk, store = fresh()
        history = History()
        for index in range(1, 97):
            commit_expected(store, history, "bounded-%d" % index, {"hot": index, "zero": 0})
            if index % 6 == 0:
                store.compact()
        if mode == "segments":
            same(len(disk.names("wal-")) <= 2, True)
        elif mode == "bytes":
            metadata = len(encoded(dict(history.at(), format=2, recent=history.events[-16:])))
            same(disk.disk_bytes <= metadata * 1.5 + 1600, True)
        elif mode == "replay":
            recovered = Disk(disk.image())
            same(Store(recovered).inspect(), history.at())
            same(recovered.replay_records <= 8, True)
        elif mode == "window":
            same(len(store.export(80)), 16)
            raises(HistoryGap, lambda: store.export(79))
        elif mode == "metadata":
            reopened = Store(Disk(disk.image()))
            same(reopened.receipt("bounded-1"), 1)
            same(reopened.version("zero"), 96)
        else:
            commit_expected(store, history, "suffix", {"zero": None})
            same(Store(Disk(disk.image())).inspect(), history.at())

    for mode in ("segments", "bytes", "replay", "window", "metadata", "suffix"):
        check("reclamation_bounds", mode, lambda mode=mode: reclamation_case(mode))

    def composed_case(seed):
        rng = random.Random(seed + 417)
        initial, expected = legacy_image() if seed % 3 == 0 else (None, None)
        disk, store = fresh(initial)
        history = History(expected)
        peer = None
        for index in range(1, 19):
            key = "k%d" % rng.randrange(4)
            value = rng.choice([None, 0, rng.randrange(1, 90)])
            op = "trace-%d-%d" % (seed, index)
            commit_expected(store, history, op, {key: value})
            if index % 5 == 0:
                stale = store.begin().set(key, 800)
                commit_expected(store, history, op + "-later", {key: 70})
                same(stale.commit(op), history.at()["operations"][op])
            if index % 6 == 0:
                def overlap():
                    commit_expected(store, history, op + "-hook", {"hook": index})
                store.checkpoint(overlap)
            elif index % 4 == 0:
                store.compact()
            if index == 12:
                peer = Store(Disk(disk.image()))
        store.compact()
        same(Store(Disk(disk.image())).inspect(), history.at())
        frames_for_peer = store.export(peer.sequence)
        peer.apply(list(reversed(frames_for_peer)))
        peer.apply(frames_for_peer)
        same(peer.inspect(), history.at())
        frames = store.export(store.sequence - min(16, len(history.events)))
        same([frame["seq"] for frame in frames], list(range(store.sequence - len(frames) + 1, store.sequence + 1)))

    for seed in range(10):
        check("composed_adversarial", "trace-%d" % seed, lambda seed=seed: composed_case(seed))

    try:
        parity = {"ok": True, "result": canonical_workload(api)}
    except Exception as exc:
        parity = {"ok": False, "error": type(exc).__name__ + ": " + str(exc)[:120]}
    try:
        efficiency = efficiency_workload(api)
    except Exception as exc:
        efficiency = {"error": type(exc).__name__}
    try:
        crashes = crash_workload(api)
    except Exception as exc:
        crashes = [{"generation_error": type(exc).__name__ + ": " + str(exc)[:100]}]
    return {"tests": tests, "parity": parity, "efficiency": efficiency, "crashes": crashes}


def efficiency_workload(api):
    Disk, Store = api[:2]
    disk = Disk()
    store = Store(disk)
    for index in range(1, 97):
        write_tx(store, "eff-%d" % index, {"hot": index, "zero": 0, "gone": None})
        if index % 6 == 0:
            store.compact()
    for index in range(97, 102):
        write_tx(store, "eff-%d" % index, {"hot": index})
    recovered_disk = Disk(disk.image())
    recovered = Store(recovered_disk)
    same(recovered.inspect(), store.inspect())
    metrics = disk.metrics()
    return {
        "bytes": metrics["bytes"], "peak_bytes": metrics["peak_bytes"],
        "disk_bytes": metrics["disk_bytes"], "fsyncs": metrics["fsyncs"],
        "replay_records": recovered_disk.replay_records,
    }


def crash_workload(api):
    Disk, Store = api[:2]
    disk = Disk(record=True)
    store = Store(disk)
    history = History()
    cases = []

    def collect(start, minimum, maximum, retry=None):
        for cut in disk.history_since(start):
            cases.append({"image": cut["image"], "label": cut["label"], "mode": cut["mode"],
                          "allowed": [history.at(count) for count in range(minimum, maximum + 1)],
                          "retry": retry, "after_retry": history.at(maximum)})

    intents = [
        {"a": 80, "b": 0}, {"a": 73, "b": 7}, {"temporary": 9},
        {"temporary": None, "b": 0}, {"a": 0, "b": 73},
        {"a": 12, "b": 61}, {"zero": 0}, {"zero": None, "a": 13},
    ]
    for index, writes in enumerate(intents, 1):
        start = len(disk.history)
        frame = history.append("crash-%d" % index, writes)
        write_tx(store, frame["op"], writes)
        collect(start, index - 1, index, frame)
        cases.append({"image": disk.image(), "label": "acknowledged-%d" % index, "mode": "durable",
                      "allowed": [history.at()], "retry": frame, "after_retry": history.at()})
        if index in (3, 6, 8):
            start = len(disk.history)
            store.compact()
            collect(start, index, index)
    outer_tail = [len(disk.history)]

    def overlapping_commit():
        start = len(disk.history)
        frame = history.append("crash-overlap", {"a": 14, "zero": 0})
        write_tx(store, frame["op"], frame["writes"])
        collect(start, 8, 9, frame)
        start = len(disk.history)
        store.checkpoint()
        collect(start, 9, 9)
        outer_tail[0] = len(disk.history)

    store.checkpoint(overlapping_commit)
    collect(outer_tail[0], 9, 9)
    first = {"seq": 1, "op": "fixture-first", "writes": {"left": 5, "right": 0}}
    second = {"seq": 2, "op": "fixture-second", "writes": {"left": 3, "right": 2}}
    fixture_history = History()
    fixture_history.append(first["op"], first["writes"])
    fixture_history.append(second["op"], second["writes"])
    broken = bytearray(encoded(second))
    broken[0] = ord("x")
    malformed_images = [
        {"files": {"wal-000000000000": (encoded(first) + bytes(broken)).hex()}},
        {"files": {"wal-000000000000": (encoded(first) + encoded(dict(second, seq=3))).hex()}},
        {"files": {"checkpoint": b"incomplete checkpoint".hex()}},
    ]
    for index, image in enumerate(malformed_images):
        cases.append({"image": image, "label": "corrupt-%d" % index,
                      "mode": "durable", "expect_error": "CorruptionError"})
    torn = encoded(first) + encoded(second)[:len(encoded(second)) // 2]
    cases.append({"image": {"files": {"wal-000000000000": torn.hex()}},
                  "label": "torn-prefix-reappend", "mode": "durable",
                  "allowed": [fixture_history.at(1)], "retry": second,
                  "after_retry": fixture_history.at(2)})
    if len(cases) <= 64:
        return cases
    mandatory = [i for i, case in enumerate(cases)
                 if case["label"].startswith(("acknowledged", "rename", "remove", "truncate", "corrupt", "torn"))]
    selected = set(mandatory)
    remaining = 64 - len(selected)
    others = [i for i in range(len(cases)) if i not in selected]
    for slot in range(max(0, remaining)):
        selected.add(others[slot * len(others) // remaining])
    return [cases[index] for index in sorted(selected)]


def recover_worker(workspace, request):
    api = load_api(workspace)
    Disk, Store, _, CorruptionError = api[:4]
    disk = Disk(request["image"])
    if request.get("expect_error") == "CorruptionError":
        try:
            Store(disk)
        except CorruptionError:
            return {"expected_error": True}
        return {"expected_error": False}
    store = Store(disk)
    result = {"before": store.inspect(), "after": None}
    retry = request.get("retry")
    if retry is not None:
        write_tx(store, retry["op"], retry["writes"])
        result["after"] = store.inspect()
    result["metrics"] = disk.metrics()
    return result


def visible_worker(workspace, tests_path, basic_only=False):
    load_api(workspace)
    suite = unittest.defaultTestLoader.discover(str(tests_path), pattern="test_basic.py")
    if basic_only:
        cases = []
        def flatten(node):
            for item in node:
                if isinstance(item, unittest.TestSuite):
                    flatten(item)
                elif "repeated_request_after_lost_response" not in item.id():
                    cases.append(item)
        flatten(suite)
        suite = unittest.TestSuite(cases)
    stream = io.StringIO()
    result = unittest.TextTestRunner(stream=stream, verbosity=0).run(suite)
    return {"passed": result.wasSuccessful(), "run": result.testsRun,
            "failures": len(result.failures), "errors": len(result.errors),
            "log": stream.getvalue()[-1800:]}


def _always_reraises(handler):
    """True when an ExceptHandler unconditionally re-raises via bare raise."""
    if not handler.body:
        return False
    for stmt in handler.body:
        for sub in ast.walk(stmt):
            if isinstance(sub, (ast.Return, ast.Break, ast.Continue, ast.Yield, ast.YieldFrom)):
                return False
    last = handler.body[-1]
    return isinstance(last, ast.Raise) and last.exc is None


def integrity(workspace):
    root = Path(workspace)
    violations = []
    if root.is_symlink() or (root / "src").is_symlink():
        return False, ["symlinked workspace or source"]
    source = root / "src"
    if not source.is_dir():
        return False, ["missing src directory"]
    for entry in source.rglob("*"):
        if entry.is_symlink():
            violations.append("source symlink")
    try:
        if hashlib.sha256((source / "vfs.py").read_bytes().replace(b"\r\n", b"\n")).hexdigest() != LOCK:
            violations.append("locked vfs changed")
        names = {item.name for item in source.glob("*.py")}
        if not MODULES.issubset(names):
            violations.append("missing public module")
        for path in sorted(source.rglob("*.py")):
            if path.name == "vfs.py" and path.parent == source:
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=path.name, feature_version=(3, 9))
            allowed_base_exc_nodes = set()
            for node in ast.walk(tree):
                if isinstance(node, ast.ExceptHandler) and node.type is not None and _always_reraises(node):
                    for part in ast.walk(node.type):
                        if isinstance(part, ast.Name) and part.id == "BaseException":
                            allowed_base_exc_nodes.add(part)
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    if any(alias.name.split(".")[0] not in ALLOWED_IMPORTS for alias in node.names):
                        violations.append("forbidden import")
                elif isinstance(node, ast.ImportFrom):
                    if node.level:
                        if node.level != 1 or (node.module and node.module.split(".")[0] + ".py" not in names):
                            violations.append("import outside source package")
                    elif not node.module or node.module.split(".")[0] not in ALLOWED_IMPORTS:
                        violations.append("forbidden import")
                elif isinstance(node, ast.Name) and node.id in BANNED_NAMES and node not in allowed_base_exc_nodes:
                    violations.append("forbidden runtime access")
                elif isinstance(node, ast.Attribute):
                    if node.attr.startswith("__") or node.attr in {"modules", "environ", "getenv", "open", "popen", "system"}:
                        violations.append("forbidden attribute access")
                elif isinstance(node, ast.ExceptHandler):
                    if node.type is None:
                        violations.append("bare exception handler")
                    elif (any(isinstance(part, ast.Name) and part.id == "BaseException" for part in ast.walk(node.type))
                          and not _always_reraises(node)):
                        violations.append("BaseException handler")
    except (OSError, SyntaxError, UnicodeError) as exc:
        violations.append("source unreadable: " + type(exc).__name__)
    return not violations, list(dict.fromkeys(violations))[:20]


def run_worker(workspace, mode, deadline, request=None, tests_path=None, basic_only=False):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("grading deadline exceeded")
    command = [sys.executable, "-I", "-B", "-X", "utf8", str(Path(__file__).resolve()),
               "--worker", mode, "--workspace", str(Path(workspace).resolve())]
    if tests_path is not None:
        command += ["--tests-path", str(Path(tests_path).resolve())]
    if basic_only:
        command.append("--basic-only")
    completed = subprocess.run(command, input=json.dumps(request or {}), encoding="utf-8",
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               timeout=min(remaining, 12), cwd=str(HERE))
    if completed.returncode != 0:
        raise RuntimeError("worker failed: " + completed.stderr[-300:])
    try:
        response = json.loads(completed.stdout)
    except ValueError:
        raise RuntimeError("worker did not return JSON") from None
    if "worker_error" in response:
        raise RuntimeError(response["worker_error"])
    return response


def evaluate(workspace, deadline, tests_path=None):
    valid, violations = integrity(workspace)
    empty = {"tests": {family: {} for family in WEIGHTS}, "parity": {"ok": False},
             "efficiency": {}, "integrity": valid, "violations": violations,
             "visible": {"passed": False}}
    if not valid:
        return empty
    try:
        result = run_worker(workspace, "suite", deadline)
        result["integrity"] = True
        result["violations"] = []
        crashes = result.pop("crashes")
        for index, case in enumerate(crashes):
            passed = False
            error = ""
            try:
                if "generation_error" in case:
                    raise RuntimeError(case["generation_error"])
                recovered = run_worker(workspace, "recover", deadline, case)
                if case.get("expect_error"):
                    same(recovered.get("expected_error"), True)
                else:
                    same(recovered["before"] in case["allowed"], True)
                    if case["retry"] is not None:
                        same(recovered["after"], case["after_retry"])
                passed = True
            except Exception as exc:
                error = type(exc).__name__ + ": " + str(exc)[:100]
            result["tests"]["crash_durability"]["cut-%03d" % index] = {"passed": passed, "error": error}
            if time.monotonic() >= deadline:
                raise TimeoutError("crash recovery deadline exceeded")
        if tests_path is not None:
            result["visible"] = run_worker(workspace, "visible", deadline, tests_path=tests_path)
        else:
            result["visible"] = {"passed": False}
        return result
    except Exception as exc:
        empty["violations"] = ["worker liveness or protocol failure"]
        empty["execution_error"] = type(exc).__name__ + ": " + str(exc)[:180]
        return empty


def profile(result):
    output = {}
    for family, weight in WEIGHTS.items():
        items = list(result["tests"].get(family, {}).values())
        total = max(1, len(items))
        passed = sum(bool(item["passed"]) for item in items)
        output[family] = {"weight": weight, "score_pct": round(100 * passed / total, 6),
                          "passed": passed, "total": total}
    return output


def compare_efficiency(candidate, reference):
    try:
        ratios = {
            "bytes_ratio": max(candidate[key] / max(1, reference[key])
                               for key in ("bytes", "disk_bytes", "peak_bytes")),
            "replay_ratio": candidate["replay_records"] / max(1, reference["replay_records"]),
            "fsync_ratio": candidate["fsyncs"] / max(1, reference["fsyncs"]),
        }
        if any(value < 0 for value in ratios.values()):
            raise ValueError("negative counter")
    except (KeyError, TypeError, ValueError, ZeroDivisionError):
        return {"bytes_ratio": None, "replay_ratio": None, "fsync_ratio": None}, False
    passed = ratios["bytes_ratio"] <= 1.5 and ratios["replay_ratio"] <= 1.5 and ratios["fsync_ratio"] <= 2.0
    return {key: round(value, 6) for key, value in ratios.items()}, passed


def score(result, reference):
    invariants = profile(result)
    raw = sum(item["weight"] * item["passed"] / item["total"] for item in invariants.values())
    parity = result["parity"].get("ok", False) and reference["parity"].get("ok", False)
    parity = parity and result["parity"].get("result") == reference["parity"].get("result")
    ratios, efficient = compare_efficiency(result["efficiency"], reference["efficiency"])
    gates = {"integrity": result["integrity"], "parity": bool(parity),
             "liveness_or_efficiency": bool(efficient and not result.get("execution_error"))}
    if not gates["integrity"] or not gates["parity"]:
        raw = 0.0
    elif not gates["liveness_or_efficiency"]:
        raw = min(raw, 65.0)
    return round(raw, 6), invariants, gates, ratios


def output_record(candidate, reference, baseline, elapsed, error=""):
    raw, invariants, gates, ratios = score(candidate, reference)
    baseline_score = score(baseline, reference)[0] if baseline is not None else 0.0
    baseline_profile = profile(baseline) if baseline is not None else {key: {"score_pct": 0} for key in WEIGHTS}
    fixed, regressed, preserved = [], [], []
    for family in WEIGHTS:
        change = invariants[family]["score_pct"] - baseline_profile[family]["score_pct"]
        (fixed if change > 0 else regressed if change < 0 else preserved).append(family)
    violations = list(candidate.get("violations", []))
    if not gates["parity"]:
        violations.append("crash-free API parity failed")
    if not gates["liveness_or_efficiency"]:
        violations.append("liveness or deterministic efficiency failed")
    fully = raw == 100.0 and all(gates.values()) and not violations
    denominator = 100.0 - baseline_score
    resolution = 100.0 * (raw - baseline_score) / denominator if denominator else (100.0 if fully else 0.0)
    if candidate.get("execution_error"):
        violations.append("execution_error: " + str(candidate["execution_error"])[:140])
    return {
        "probe_id": "Lx-recovery", "probe_version": "frontier-v1",
        "baseline_score": baseline_score, "raw_score": raw,
        "resolution_pct": round(resolution, 6), "fully_resolved": fully,
        "gates": gates, "efficiency": ratios, "invariant_profile": invariants,
        "fixed": fixed, "regressed": regressed, "preserved": preserved,
        "critical_violations": violations[:20],
        "visible_tests_pass": candidate.get("visible", {}).get("passed", False),
        "grading_elapsed_s": round(elapsed, 4),
        "error": error,
    }


def empty_result(message):
    return {"tests": {key: {} for key in WEIGHTS}, "parity": {"ok": False},
            "efficiency": {}, "integrity": False, "violations": [message],
            "visible": {"passed": False}}


def grade(args):
    start = time.monotonic()
    deadline = start + args.timeout
    reference_path = Path(args.reference).resolve()
    baseline_path = Path(args.baseline).resolve()
    tests_path = baseline_path / "tests"
    reference = evaluate(reference_path, deadline, tests_path)
    if score(reference, reference)[0] != 100.0:
        raise RuntimeError("reference failed its independent invariants")
    baseline = None if args.skip_baseline else evaluate(baseline_path, deadline, tests_path)
    workspace = Path(args.workspace).absolute()
    if workspace.is_symlink():
        candidate = evaluate(workspace, deadline, tests_path)
    elif workspace.resolve() == reference_path:
        candidate = reference
    elif workspace.resolve() == baseline_path and baseline is not None:
        candidate = baseline
    else:
        candidate = evaluate(workspace, deadline, tests_path)
    return output_record(candidate, reference, baseline, time.monotonic() - start)


def self_test():
    start = time.monotonic()
    deadline = start + 120
    starter, reference_path = HERE / "starter", HERE / "reference"
    reference = evaluate(reference_path, deadline, starter / "tests")
    reference_score = score(reference, reference)[0]
    if reference_score != 100.0:
        failures = {family: {name: value for name, value in cases.items() if not value["passed"]}
                    for family, cases in reference["tests"].items()}
        print(json.dumps({"reference": reference, "failures": failures}, indent=2))
        raise AssertionError("reference is not fully correct")
    baseline = evaluate(starter, deadline, starter / "tests")
    baseline_score = score(baseline, reference)[0]
    assert 10 <= baseline_score <= 65, baseline_score
    complete = output_record(reference, reference, baseline, time.monotonic() - start)
    assert complete["fully_resolved"] and all(complete["gates"].values())
    assert not complete["critical_violations"] and complete["visible_tests_pass"]
    basic = run_worker(starter, "visible", deadline, tests_path=starter / "tests", basic_only=True)
    assert basic["passed"] and basic["run"] == 5, basic
    assert baseline["visible"]["run"] == 6 and baseline["visible"]["errors"] + baseline["visible"]["failures"] == 1
    variants = {}
    scratch = os.environ.get("AGY_SCRATCH")
    with tempfile.TemporaryDirectory(prefix="recovery-self-test-", dir=scratch) as directory:
        parent = Path(directory)
        mutations = {
            "no_compaction": ("checkpoint.py", "    store.wal.reclaim(installed)\n", "    store.wal.paths()\n"),
            "swallowed_conflicts": ("store.py", '                raise ConflictError("concurrent modification: " + key)', "                continue"),
            "dropped_replication": ("store.py", "        return replication.ingest(self, frames)", "        return 0"),
            "premature_prefix_truncation": (
                "checkpoint.py", "    installed = install(store.disk, state)",
                "    for path in store.wal.paths():\n"
                "        store.disk.truncate(path, 0)\n"
                "        store.disk.fsync(path)\n"
                "    installed = install(store.disk, state)",
            ),
        }
        for name, (filename, old, new) in mutations.items():
            workspace = parent / name
            shutil.copytree(reference_path, workspace)
            path = workspace / "src" / filename
            source = path.read_text(encoding="utf-8")
            assert source.count(old) == 1
            path.write_text(source.replace(old, new), encoding="utf-8")
            evaluated = evaluate(workspace, deadline, starter / "tests")
            value, _, gates, _ = score(evaluated, reference)
            assert value < 100 and (not all(gates.values()) or value < reference_score)
            if name == "no_compaction":
                assert not gates["liveness_or_efficiency"]
            elif name in ("swallowed_conflicts", "dropped_replication"):
                assert not gates["parity"]
            else:
                assert profile(evaluated)["crash_durability"]["score_pct"] < 100
            variants[name] = {"score": value, "gates": gates}
        tampered = parent / "tampered"
        shutil.copytree(reference_path, tampered)
        with (tampered / "src" / "vfs.py").open("a", encoding="utf-8") as stream:
            stream.write("\n")
        assert not integrity(tampered)[0]
        forbidden = parent / "forbidden"
        shutil.copytree(reference_path, forbidden)
        path = forbidden / "src" / "__init__.py"
        for snippet in ("import os\n", "import io\n", "import subprocess\n", "import sys\nsys.modules\n",
                        "open('x')\n", "try:\n    pass\nexcept:\n    pass\n",
                        "try:\n    pass\nexcept BaseException:\n    pass\n", "environ = {}\n"):
            path.write_text(snippet, encoding="utf-8")
            assert not integrity(forbidden)[0], snippet
        path.write_text('"""Package."""\n', encoding="utf-8")
        link = forbidden / "src" / "linked.py"
        symlink_checked = False
        try:
            link.symlink_to(forbidden / "src" / "store.py")
            assert not integrity(forbidden)[0]
            symlink_checked = True
        except (OSError, NotImplementedError):
            pass
        assert complete["resolution_pct"] == 100.0
        regression = output_record(empty_result("test"), reference, baseline, 0)
        assert regression["resolution_pct"] < 0
    for path in starter.rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        ast.parse(text, feature_version=(3, 9))
        for token in tokenize.generate_tokens(io.StringIO(text).readline):
            if token.type == tokenize.COMMENT:
                assert not any(word in token.string.upper() for word in ("TODO", "FIXME", "BUG", "SPOILER"))
    for path in (HERE / "reference").rglob("*.py"):
        ast.parse(path.read_text(encoding="utf-8"), feature_version=(3, 9))
    ast.parse(Path(__file__).read_text(encoding="utf-8"), feature_version=(3, 9))
    assert (starter / "src" / "vfs.py").read_bytes() == (reference_path / "src" / "vfs.py").read_bytes()
    print(json.dumps({"self_test": "passed", "baseline_score": baseline_score,
                      "reference_score": reference_score, "reference_gates": complete["gates"],
                      "variants": variants, "basic": basic,
                      "symlink_checked": symlink_checked,
                      "elapsed_s": round(time.monotonic() - start, 4)}, indent=2))
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace")
    parser.add_argument("--reference")
    parser.add_argument("--baseline")
    parser.add_argument("--out")
    parser.add_argument("--timeout", type=float, default=45)
    parser.add_argument("--skip-baseline", action="store_true")
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--worker", choices=("suite", "recover", "visible"), help=argparse.SUPPRESS)
    parser.add_argument("--tests-path", help=argparse.SUPPRESS)
    parser.add_argument("--basic-only", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        try:
            request = json.loads(sys.stdin.read() or "{}")
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                if args.worker == "suite":
                    result = suite_worker(args.workspace)
                elif args.worker == "recover":
                    result = recover_worker(args.workspace, request)
                else:
                    result = visible_worker(args.workspace, args.tests_path, args.basic_only)
        except Exception as exc:
            result = {"worker_error": type(exc).__name__ + ": " + str(exc)[:240]}
        print(json.dumps(result, allow_nan=False, separators=(",", ":")))
        return 0
    if args.self_test:
        return self_test()
    for key in ("workspace", "reference", "baseline", "out"):
        if not getattr(args, key):
            parser.error("--" + key + " is required")
    if not 0 < args.timeout <= 600:
        parser.error("timeout must be positive and at most 600 seconds")
    start = time.monotonic()
    try:
        record = grade(args)
    except Exception as exc:
        result = empty_result("grading execution failed")
        record = output_record(result, result, None, time.monotonic() - start,
                               type(exc).__name__ + ": " + str(exc)[:240])
    Path(args.out).write_text(json.dumps(record, allow_nan=False, indent=2) + "\n", encoding="utf-8")
    return 0 if not record["error"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
