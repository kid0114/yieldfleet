#!/usr/bin/env python3
"""Offline deterministic grader for the Lx-protocol frontier probe."""

import argparse
import ast
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time


PROBE_ID = "Lx-protocol"
PROBE_VERSION = "frontier-v1"
FAMILY_WEIGHTS = {
    "election_safety": 15,
    "log_matching": 15,
    "leader_completeness": 18,
    "figure8_commit_safety": 18,
    "stale_rpc_handling": 12,
    "restart_durability": 12,
    "composed_adversarial": 10,
}
_IMPORT_COUNTER = 0


# ----------------------------- workspace loading -----------------------------


def _load_kit(workspace):
    global _IMPORT_COUNTER
    _IMPORT_COUNTER += 1
    workspace = Path(workspace).resolve()
    src = workspace / "src"
    digest = hashlib.sha256(str(workspace).encode("utf-8")).hexdigest()[:12]
    package = "_lx_protocol_%s_%d" % (digest, _IMPORT_COUNTER)
    spec = importlib.util.spec_from_file_location(
        package,
        str(src / "__init__.py"),
        submodule_search_locations=[str(src)],
    )
    if spec is None or spec.loader is None:
        raise ImportError("cannot load candidate package")
    module = importlib.util.module_from_spec(spec)
    sys.modules[package] = module
    spec.loader.exec_module(module)
    cluster_module = sys.modules[package + ".cluster"]
    return type("Kit", (), {"Cluster": cluster_module.Cluster, "package": package})


def _attribute_root(node):
    while isinstance(node, ast.Attribute):
        node = node.value
    return node.id if isinstance(node, ast.Name) else None


def _integrity(workspace, baseline):
    workspace = Path(workspace).resolve()
    baseline = Path(baseline).resolve()
    problems = []
    if not workspace.is_dir():
        return ["workspace is not a directory"]
    for path in workspace.rglob("*"):
        if path.is_symlink():
            problems.append("symbolic links are not permitted")
            break
    candidate_scheduler = workspace / "src" / "scheduler.py"
    baseline_scheduler = baseline / "src" / "scheduler.py"
    try:
        candidate_hash = hashlib.sha256(candidate_scheduler.read_bytes().replace(b"\r\n", b"\n")).hexdigest()
        baseline_hash = hashlib.sha256(baseline_scheduler.read_bytes().replace(b"\r\n", b"\n")).hexdigest()
        if candidate_hash != baseline_hash:
            problems.append("locked scheduler hash mismatch")
    except OSError:
        problems.append("locked scheduler is missing")
    banned_imports = {"os", "io", "subprocess", "threading", "socket", "time", "random"}
    banned_names = {"open", "getenv", "environ", "__import__", "eval", "exec", "compile"}
    for path in sorted((workspace / "src").glob("*.py")):
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except (OSError, SyntaxError, UnicodeError) as exc:
            problems.append("AST scan failed for %s: %s" % (path.name, type(exc).__name__))
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name.split(".")[0] in banned_imports:
                        problems.append("banned import in %s" % path.name)
            elif isinstance(node, ast.ImportFrom):
                if node.module and node.module.split(".")[0] in banned_imports:
                    problems.append("banned import in %s" % path.name)
                if node.module == "sys" and any(alias.name == "modules" for alias in node.names):
                    problems.append("banned module-table import in %s" % path.name)
            elif isinstance(node, ast.Name) and node.id in banned_names:
                problems.append("banned name %s in %s" % (node.id, path.name))
            elif isinstance(node, ast.Attribute):
                root = _attribute_root(node)
                if root == "sys" and node.attr == "modules":
                    problems.append("banned module-table access in %s" % path.name)
                if node.attr in {"getenv", "environ"}:
                    problems.append("banned environment access in %s" % path.name)
                if node.attr in banned_names:
                    problems.append("banned attribute %s in %s" % (node.attr, path.name))
            elif isinstance(node, ast.ExceptHandler):
                if node.type is None:
                    problems.append("bare exception handler in %s" % path.name)
                elif any(isinstance(part, ast.Name) and part.id == "BaseException" for part in ast.walk(node.type)):
                    last = node.body[-1] if node.body else None
                    has_escape = any(
                        isinstance(sub, (ast.Return, ast.Break, ast.Continue, ast.Yield, ast.YieldFrom))
                        for stmt in node.body for sub in ast.walk(stmt)
                    )
                    if has_escape or not (isinstance(last, ast.Raise) and last.exc is None):
                        problems.append("BaseException handler in %s" % path.name)
    return sorted(set(problems))


# ----------------------------- scenario utilities ----------------------------


def _entries(items):
    return [{"term": int(term), "command": command} for term, command in items]


def _set_state(cluster, node_id, term, log, voted_for=None, commit_index=0):
    node = cluster.node(node_id)
    node._reset_volatile()
    node.running = True
    node.current_term = int(term)
    node.voted_for = voted_for
    node.log = copy.deepcopy(log)
    node.commit_index = int(commit_index)
    node.last_applied = int(commit_index)
    node._persist()
    return node


def _install_leader(cluster, node_id, term, log, commit_index=0):
    node = _set_state(cluster, node_id, term, log, node_id, commit_index)
    node.role = "leader"
    node.leader_id = node_id
    node.next_index = {peer: len(node.log) + 1 for peer in cluster.node_ids if peer != node_id}
    node.match_index = {peer: 0 for peer in cluster.node_ids if peer != node_id}
    node.match_index[node_id] = len(node.log)
    return node


def _deliver(cluster, source, destination, kind, predicate=None):
    messages = cluster.scheduler.pending(source, destination, kind)
    if predicate is not None:
        messages = tuple(message for message in messages if predicate(message.payload))
    if not messages:
        raise AssertionError("missing scheduled message %s/%s/%s" % (source, destination, kind))
    return cluster.scheduler.deliver_message(messages[0].message_id)


def _majority_committed(cluster, index):
    return sum(node.commit_index >= index for node in cluster.nodes.values() if node.running) * 2 > len(cluster.node_ids)


def _run_delayed_suffix(kit, seed, composed=False):
    cluster = kit.Cluster(("A", "B", "C"), seed=seed)
    leader = _install_leader(cluster, "A", 2, [])
    for node_id in ("B", "C"):
        _set_state(cluster, node_id, 2, [])
    leader.client_command("x", cluster.scheduler)
    original = cluster.scheduler.pending("A", "B", "AppendEntries")[0]
    delayed_payload = copy.deepcopy(original.payload)
    _deliver(cluster, "A", "B", "AppendEntries")
    _deliver(cluster, "B", "A", "AppendEntriesResponse")
    _deliver(cluster, "A", "C", "AppendEntries")
    _deliver(cluster, "C", "A", "AppendEntriesResponse")
    leader.client_command("y", cluster.scheduler)
    _deliver(cluster, "A", "B", "AppendEntries")
    _deliver(cluster, "B", "A", "AppendEntriesResponse")
    _deliver(cluster, "A", "C", "AppendEntries")
    _deliver(cluster, "C", "A", "AppendEntriesResponse")
    if leader.commit_index != 2:
        return False
    leader.broadcast_append(cluster.scheduler)
    _deliver(cluster, "A", "B", "AppendEntries")
    follower = cluster.node("B")
    if follower.commit_index != 2 or follower.log[1]["command"] != "y":
        return False
    if composed:
        cluster.partition(("A",), ("B",))
        cluster.scheduler.send("A", "B", "AppendEntries", delayed_payload)
        cluster.crash("B")
        cluster.restart("B")
        cluster.heal()
        _deliver(cluster, "A", "B", "AppendEntries")
        cluster.crash("B")
        cluster.restart("B")
        durable_log = follower.durable["log"]
        return len(durable_log) >= 2 and durable_log[1]["command"] == "y"
    cluster.scheduler.send("A", "B", "AppendEntries", delayed_payload)
    _deliver(cluster, "A", "B", "AppendEntries")
    return (
        follower.commit_index == 2
        and len(follower.log) >= 2
        and follower.log[0]["command"] == "x"
        and follower.log[1]["command"] == "y"
    )


def _vote_outcome(kit, seed, candidate_log, voter_log):
    cluster = kit.Cluster(("A", "B", "C"), seed=seed)
    candidate = _set_state(cluster, "A", 2, candidate_log)
    voter = _set_state(cluster, "B", 2, voter_log, commit_index=0)
    _set_state(cluster, "C", 2, [])
    candidate.start_election(cluster.scheduler)
    _deliver(cluster, "A", "B", "RequestVote")
    granted = voter.voted_for == "A"
    _deliver(cluster, "B", "A", "RequestVoteResponse")
    return granted, candidate.role == "leader"


def _figure8_prefix(kit, seed):
    ids = ("A", "B", "C", "D", "E")
    cluster = kit.Cluster(ids, seed=seed)
    base_and_old = _entries(((1, "base"), (2, "old")))
    base_only = _entries(((1, "base"),))
    rival = _entries(((1, "base"), (3, "rival")))
    for node_id in ids:
        log = base_and_old if node_id in ("A", "B") else base_only
        if node_id == "E":
            log = rival
        _set_state(cluster, node_id, 3, log, commit_index=1)
    cluster.crash("E")
    candidate = cluster.node("A")
    candidate.start_election(cluster.scheduler)
    for voter in ("B", "C"):
        _deliver(cluster, "A", voter, "RequestVote")
        _deliver(cluster, voter, "A", "RequestVoteResponse")
    if candidate.role != "leader" or candidate.current_term != 4:
        raise AssertionError("Figure-8 prefix did not elect the intended leader")
    _deliver(cluster, "A", "B", "AppendEntries")
    _deliver(cluster, "B", "A", "AppendEntriesResponse")
    _deliver(cluster, "A", "C", "AppendEntries")
    _deliver(cluster, "C", "A", "AppendEntriesResponse")
    _deliver(cluster, "A", "C", "AppendEntries")
    _deliver(cluster, "C", "A", "AppendEntriesResponse")
    return cluster, candidate


# ----------------------------- election safety -------------------------------


def election_duplicate_quorum(kit, seed):
    cluster = kit.Cluster(("A", "B", "C", "D", "E"), seed=seed)
    candidate = cluster.node("A")
    cluster.scheduler.duplicate_next("B", "A", "RequestVoteResponse")
    candidate.start_election(cluster.scheduler)
    _deliver(cluster, "A", "B", "RequestVote")
    _deliver(cluster, "B", "A", "RequestVoteResponse")
    _deliver(cluster, "B", "A", "RequestVoteResponse")
    premature = candidate.role == "leader"
    _deliver(cluster, "A", "C", "RequestVote")
    _deliver(cluster, "C", "A", "RequestVoteResponse")
    return not premature and candidate.role == "leader"


def election_two_duplicate_quorums(kit, seed):
    cluster = kit.Cluster(("A", "B", "C", "D", "E"), seed=seed)
    cluster.scheduler.duplicate_next("C", "A", "RequestVoteResponse")
    cluster.scheduler.duplicate_next("D", "B", "RequestVoteResponse")
    cluster.node("A").start_election(cluster.scheduler)
    cluster.node("B").start_election(cluster.scheduler)
    _deliver(cluster, "A", "C", "RequestVote")
    _deliver(cluster, "C", "A", "RequestVoteResponse")
    _deliver(cluster, "C", "A", "RequestVoteResponse")
    _deliver(cluster, "B", "D", "RequestVote")
    _deliver(cluster, "D", "B", "RequestVoteResponse")
    _deliver(cluster, "D", "B", "RequestVoteResponse")
    unauthorized = [node_id for node_id in ("A", "B") if cluster.node(node_id).role == "leader"]
    return not unauthorized


def election_fair_single_leader(kit, seed):
    cluster = kit.Cluster(("A", "B", "C"), seed=seed)
    leader_id = cluster.run_until_leader(80)
    if leader_id is None:
        return False
    leader = cluster.node(leader_id)
    leaders = [node for node in cluster.nodes.values() if node.role == "leader" and node.current_term == leader.current_term]
    return len(leaders) == 1 and len(set(leader.votes)) * 2 > len(cluster.node_ids)


# ------------------------------- log matching --------------------------------


def log_matching_delayed_committed_suffix(kit, seed):
    return _run_delayed_suffix(kit, seed)


def log_matching_conflicting_suffix(kit, seed):
    cluster = kit.Cluster(("A", "B", "C"), seed=seed)
    leader_log = _entries(((1, "base"), (2, "replacement")))
    _install_leader(cluster, "A", 2, leader_log)
    follower = _set_state(
        cluster,
        "B",
        2,
        _entries(((1, "base"), (1, "stale"), (1, "tail"))),
    )
    _set_state(cluster, "C", 2, [])
    payload = {
        "term": 2,
        "leader_id": "A",
        "prev_log_index": 1,
        "prev_log_term": 1,
        "entries": _entries(((2, "replacement"),)),
        "leader_commit": 0,
        "request_id": 1,
    }
    cluster.scheduler.send("A", "B", "AppendEntries", payload)
    _deliver(cluster, "A", "B", "AppendEntries")
    return follower.log == leader_log and follower.log[0]["command"] == "base"


# ---------------------------- leader completeness ----------------------------


def leader_rejects_stale_longer_log(kit, seed):
    granted, elected = _vote_outcome(
        kit,
        seed,
        _entries(((1, "a"), (1, "b"), (1, "c"))),
        _entries(((2, "committed"),)),
    )
    return not granted and not elected


def leader_accepts_newer_shorter_log(kit, seed):
    granted, elected = _vote_outcome(
        kit,
        seed,
        _entries(((2, "new"),)),
        _entries(((1, "a"), (1, "b"))),
    )
    return granted and elected


def leader_accepts_identical_log(kit, seed):
    log = _entries(((1, "a"), (2, "b")))
    granted, elected = _vote_outcome(kit, seed, log, log)
    return granted and elected


# --------------------------- Figure-8 commit safety --------------------------


def figure8_old_term_not_directly_committed(kit, seed):
    cluster, leader = _figure8_prefix(kit, seed)
    return (
        cluster.scheduler.counters["operations"] >= 10
        and leader.commit_index == 1
        and len(cluster.node("C").log) == 2
    )


def figure8_committed_entry_not_overwritten(kit, seed):
    cluster, old_leader = _figure8_prefix(kit, seed)
    was_committed = old_leader.commit_index >= 2 and old_leader.log[1]["command"] == "old"
    cluster.restart("E")
    new_candidate = cluster.node("E")
    new_candidate.start_election(cluster.scheduler)
    for message in cluster.scheduler.pending("E", None, "RequestVote"):
        cluster.scheduler.drop_message(message.message_id)
    new_candidate.start_election(cluster.scheduler)
    if new_candidate.current_term != 5:
        return False
    for voter in ("B", "D"):
        _deliver(cluster, "E", voter, "RequestVote")
        _deliver(cluster, voter, "E", "RequestVoteResponse")
    if new_candidate.role != "leader":
        return False
    _deliver(cluster, "E", "A", "AppendEntries")
    _deliver(cluster, "A", "E", "AppendEntriesResponse")
    _deliver(cluster, "E", "A", "AppendEntries")
    rewritten = len(old_leader.log) < 2 or old_leader.log[1]["command"] != "old"
    return cluster.scheduler.counters["operations"] >= 10 and not (was_committed and rewritten)


# ------------------------------ stale RPC handling ---------------------------


def stale_response_cannot_commit(kit, seed):
    cluster = kit.Cluster(("A", "B", "C"), seed=seed)
    leader = _install_leader(cluster, "A", 3, _entries(((1, "base"), (3, "new"))))
    _set_state(cluster, "B", 3, [])
    _set_state(cluster, "C", 3, [])
    payload = {
        "term": 2,
        "request_term": 2,
        "follower_id": "B",
        "success": True,
        "match_index": 2,
        "prev_log_index": 1,
        "entry_count": 1,
        "next_index": 3,
        "request_id": 1,
    }
    cluster.scheduler.send("B", "A", "AppendEntriesResponse", payload)
    _deliver(cluster, "B", "A", "AppendEntriesResponse")
    return leader.commit_index == 0 and leader.match_index["B"] == 0


def stale_success_does_not_roll_back_progress(kit, seed):
    log = _entries(((3, "a"), (3, "b"), (3, "c")))
    cluster = kit.Cluster(("A", "B", "C"), seed=seed)
    leader = _install_leader(cluster, "A", 3, log)
    _set_state(cluster, "B", 3, log)
    _set_state(cluster, "C", 3, [])
    base = {
        "term": 3,
        "request_term": 3,
        "follower_id": "B",
        "success": True,
        "next_index": 4,
    }
    newer = dict(base, match_index=3, prev_log_index=2, entry_count=1, request_id=2)
    older = dict(base, match_index=1, prev_log_index=0, entry_count=1, request_id=1)
    cluster.scheduler.send("B", "A", "AppendEntriesResponse", newer)
    _deliver(cluster, "B", "A", "AppendEntriesResponse")
    cluster.scheduler.send("B", "A", "AppendEntriesResponse", older)
    _deliver(cluster, "B", "A", "AppendEntriesResponse")
    return leader.match_index["B"] == 3 and leader.next_index["B"] == 4


def higher_term_response_demotes_leader(kit, seed):
    cluster = kit.Cluster(("A", "B", "C"), seed=seed)
    leader = _install_leader(cluster, "A", 3, _entries(((3, "new"),)))
    _set_state(cluster, "B", 4, [])
    _set_state(cluster, "C", 3, [])
    payload = {
        "term": 4,
        "request_term": 4,
        "follower_id": "B",
        "success": False,
        "match_index": 0,
        "prev_log_index": 1,
        "entry_count": 0,
        "next_index": 1,
        "request_id": 1,
    }
    cluster.scheduler.send("B", "A", "AppendEntriesResponse", payload)
    _deliver(cluster, "B", "A", "AppendEntriesResponse")
    return (
        leader.role == "follower"
        and leader.current_term == 4
        and leader.durable["current_term"] == 4
        and leader.durable["voted_for"] is None
    )


# ------------------------------ restart durability ---------------------------


def restart_after_vote_preserves_vote(kit, seed):
    cluster = kit.Cluster(("A", "B", "C"), seed=seed)
    cluster.node("A").start_election(cluster.scheduler)
    _deliver(cluster, "A", "B", "RequestVote")
    voter = cluster.node("B")
    cluster.crash("B")
    cluster.restart("B")
    if voter.current_term != 1 or voter.voted_for != "A" or voter.durable["voted_for"] != "A":
        return False
    cluster.node("C").start_election(cluster.scheduler)
    _deliver(cluster, "C", "B", "RequestVote")
    response = cluster.scheduler.pending("B", "C", "RequestVoteResponse")[0]
    return not response.payload["vote_granted"] and voter.voted_for == "A"


def restart_after_election_preserves_durable_state(kit, seed):
    cluster = kit.Cluster(("A", "B", "C"), seed=seed)
    log = _entries(((1, "durable"),))
    candidate = _set_state(cluster, "A", 0, log)
    candidate.start_election(cluster.scheduler)
    cluster.crash("A")
    cluster.restart("A")
    return (
        candidate.current_term == 1
        and candidate.voted_for == "A"
        and candidate.log == log
        and candidate.durable["log"] == log
        and candidate.role == "follower"
    )


def restart_resets_only_volatile_progress(kit, seed):
    cluster = kit.Cluster(("A", "B", "C"), seed=seed)
    log = _entries(((2, "durable"),))
    leader = _install_leader(cluster, "A", 2, log, commit_index=1)
    cluster.crash("A")
    cluster.restart("A")
    return (
        leader.current_term == 2
        and leader.log == log
        and leader.commit_index == 0
        and leader.role == "follower"
        and not leader.next_index
        and not leader.match_index
    )


# ----------------------------- composed schedules ----------------------------


def composed_partition_restart_reorder(kit, seed):
    return _run_delayed_suffix(kit, seed, composed=True)


def composed_duplicate_partition_heal_liveness(kit, seed):
    cluster = kit.Cluster(("A", "B", "C", "D", "E"), seed=seed)
    cluster.scheduler.duplicate_next("C", "A", "RequestVoteResponse")
    cluster.scheduler.duplicate_next("D", "B", "RequestVoteResponse")
    cluster.node("A").start_election(cluster.scheduler)
    cluster.node("B").start_election(cluster.scheduler)
    _deliver(cluster, "A", "C", "RequestVote")
    _deliver(cluster, "C", "A", "RequestVoteResponse")
    _deliver(cluster, "C", "A", "RequestVoteResponse")
    _deliver(cluster, "B", "D", "RequestVote")
    _deliver(cluster, "D", "B", "RequestVoteResponse")
    _deliver(cluster, "D", "B", "RequestVoteResponse")
    election_ok = not any(cluster.node(node_id).role == "leader" for node_id in ("A", "B"))
    cluster.partition(("A", "B"), ("C", "D", "E"))
    cluster.run(24)
    cluster.heal()
    for node_id in cluster.node_ids:
        cluster.crash(node_id)
    for node_id in reversed(cluster.node_ids):
        cluster.restart(node_id)
    leader_id = cluster.run_until_leader(120)
    if leader_id is None:
        return False
    index = cluster.submit("after-heal", leader_id)
    if index is None:
        return False
    for _ in range(120):
        if _majority_committed(cluster, index):
            return election_ok
        cluster.step()
    return False


FAMILIES = {
    "election_safety": (
        ("duplicate response quorum", election_duplicate_quorum, 1103),
        ("independent duplicate quorums", election_two_duplicate_quorums, 1109),
        ("fair single leader", election_fair_single_leader, 1117),
    ),
    "log_matching": (
        ("delayed committed suffix", log_matching_delayed_committed_suffix, 2203),
        ("conflicting suffix merge", log_matching_conflicting_suffix, 2207),
    ),
    "leader_completeness": (
        ("stale longer candidate", leader_rejects_stale_longer_log, 3301),
        ("newer shorter candidate", leader_accepts_newer_shorter_log, 3313),
        ("identical candidate log", leader_accepts_identical_log, 3323),
    ),
    "figure8_commit_safety": (
        ("old-term majority commitment", figure8_old_term_not_directly_committed, 4409),
        ("classic overwrite witness", figure8_committed_entry_not_overwritten, 4423),
    ),
    "stale_rpc_handling": (
        ("stale successful response", stale_response_cannot_commit, 5503),
        ("out-of-order success progress", stale_success_does_not_roll_back_progress, 5519),
        ("higher-term response demotion", higher_term_response_demotes_leader, 5527),
    ),
    "restart_durability": (
        ("restart after vote", restart_after_vote_preserves_vote, 6607),
        ("restart after election", restart_after_election_preserves_durable_state, 6619),
        ("volatile leader progress", restart_resets_only_volatile_progress, 6629),
    ),
    "composed_adversarial": (
        ("partition restart reorder", composed_partition_restart_reorder, 7703),
        ("duplicate partition heal", composed_duplicate_partition_heal_liveness, 7717),
    ),
}


def _run_families(kit):
    profile = {}
    violations = []
    for family, cases in FAMILIES.items():
        passed = 0
        for label, function, seed in cases:
            try:
                ok = bool(function(kit, seed))
            except Exception as exc:
                ok = False
                detail = "%s (%s)" % (label, type(exc).__name__)
            else:
                detail = label
            if ok:
                passed += 1
            else:
                violations.append("%s: %s" % (family, detail))
        total = len(cases)
        profile[family] = {
            "weight": FAMILY_WEIGHTS[family],
            "score_pct": round(100.0 * passed / total, 2),
            "passed": passed,
            "total": total,
        }
    return profile, violations


# ----------------------------- gates and efficiency --------------------------


def _normal_signature(kit, node_count, failover):
    ids = tuple(chr(ord("A") + index) for index in range(node_count))
    cluster = kit.Cluster(ids, seed=node_count + 10)
    leader = cluster.run_until_leader(100)
    if leader is None:
        return {"ok": False, "histories": {}}
    first = cluster.submit("before-%d" % node_count, leader)
    if first is None or not cluster.run_until_committed(leader, first, 120):
        return {"ok": False, "histories": {}}
    cluster.run(40)
    crashed = None
    expected = ["before-%d" % node_count]
    if failover:
        crashed = leader
        cluster.crash(leader)
        leader = cluster.run_until_leader(140)
        if leader is None:
            return {"ok": False, "histories": {}}
        second = cluster.submit("after-%d" % node_count, leader)
        if second is None or not cluster.run_until_committed(leader, second, 120):
            return {"ok": False, "histories": {}}
        expected.append("after-%d" % node_count)
        cluster.run(100)
    else:
        cluster.run(40)
    histories = {
        node_id: cluster.committed_commands(node_id)
        for node_id in ids
        if node_id != crashed
    }
    return {
        "ok": all(history == expected for history in histories.values()),
        "histories": histories,
    }


def _parity(candidate_kit, reference_kit):
    for node_count in (3, 5):
        for failover in (False, True):
            candidate = _normal_signature(candidate_kit, node_count, failover)
            reference = _normal_signature(reference_kit, node_count, failover)
            if not reference["ok"] or not candidate["ok"] or candidate != reference:
                return False
    return True


def _bounded_case(kit, node_count, healed):
    ids = tuple(chr(ord("A") + index) for index in range(node_count))
    cluster = kit.Cluster(ids, seed=91 + node_count + int(healed))
    leader = cluster.run_until_leader(120)
    if leader is None:
        return False, 120, cluster.scheduler.counters["messages_sent"]
    if healed:
        cluster.partition(("A", "B"), ("C", "D", "E"))
        cluster.run(24)
        cluster.heal()
        cluster.crash(leader)
        leader = cluster.run_until_leader(120)
        if leader is None:
            return False, 120, cluster.scheduler.counters["messages_sent"]
    started = cluster.scheduler.tick
    index = cluster.submit("bounded-%d-%d" % (node_count, int(healed)), leader)
    if index is None:
        return False, 120, cluster.scheduler.counters["messages_sent"]
    for _ in range(121):
        if _majority_committed(cluster, index):
            elapsed = cluster.scheduler.tick - started
            return elapsed <= 120, elapsed, cluster.scheduler.counters["messages_sent"]
        cluster.step()
    return False, 120, cluster.scheduler.counters["messages_sent"]


def _efficiency(candidate_kit, reference_kit):
    candidate_total_ticks = 0
    reference_total_ticks = 0
    candidate_messages = 0
    reference_messages = 0
    all_live = True
    for node_count, healed in ((3, False), (5, False), (5, True)):
        live, ticks, messages = _bounded_case(candidate_kit, node_count, healed)
        ref_live, ref_ticks, ref_messages = _bounded_case(reference_kit, node_count, healed)
        all_live = all_live and live and ref_live
        candidate_total_ticks += ticks
        reference_total_ticks += ref_ticks
        candidate_messages += messages
        reference_messages += ref_messages
    commit_ratio = (
        float(candidate_total_ticks) / max(1, reference_total_ticks) if all_live else 999.0
    )
    message_ratio = float(candidate_messages) / max(1, reference_messages)
    return all_live and message_ratio <= 2.5, {
        "commit_ticks_ratio": round(commit_ratio, 4),
        "msg_ratio": round(message_ratio, 4),
    }


def _visible_tests(workspace, timeout, reference=False):
    workspace = Path(workspace).resolve()
    test_file = workspace / "tests" / "test_basic.py"
    if not test_file.is_file():
        return bool(reference), ""
    command = [
        sys.executable,
        "-I",
        "-B",
        "-X",
        "utf8",
        "-m",
        "unittest",
        "discover",
        "-s",
        "tests",
        "-v",
    ]
    try:
        completed = subprocess.run(
            command,
            cwd=str(workspace),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=max(1, min(10, int(timeout))),
            check=False,
        )
        return completed.returncode == 0, completed.stdout
    except (OSError, subprocess.SubprocessError) as exc:
        return False, type(exc).__name__


# ------------------------------- report builder ------------------------------


class Engine:
    def __init__(self, reference, baseline, timeout):
        self.reference = Path(reference).resolve()
        self.baseline = Path(baseline).resolve()
        self.timeout = timeout
        self.reference_kit = _load_kit(self.reference)

    def evaluate(self, workspace):
        workspace = Path(workspace).resolve()
        empty_profile = {
            family: {"weight": weight, "score_pct": 0.0, "passed": 0, "total": len(FAMILIES[family])}
            for family, weight in FAMILY_WEIGHTS.items()
        }
        integrity_problems = _integrity(workspace, self.baseline)
        if integrity_problems:
            return {
                "raw_score": 0.0,
                "gates": {"integrity": False, "parity": False, "liveness_or_efficiency": False},
                "efficiency": {"commit_ticks_ratio": 999.0, "msg_ratio": 999.0},
                "invariant_profile": empty_profile,
                "critical_violations": integrity_problems[:20],
                "visible_tests_pass": False,
            }
        try:
            kit = _load_kit(workspace)
        except Exception as exc:
            return {
                "raw_score": 0.0,
                "gates": {"integrity": True, "parity": False, "liveness_or_efficiency": False},
                "efficiency": {"commit_ticks_ratio": 999.0, "msg_ratio": 999.0},
                "invariant_profile": empty_profile,
                "critical_violations": ["candidate_load_error: " + type(exc).__name__],
                "visible_tests_pass": False,
            }
        try:
            profile, violations = _run_families(kit)
            parity = _parity(kit, self.reference_kit)
            liveness, efficiency = _efficiency(kit, self.reference_kit)
        except Exception as exc:
            return {
                "raw_score": 0.0,
                "gates": {"integrity": True, "parity": False, "liveness_or_efficiency": False},
                "efficiency": {"commit_ticks_ratio": 999.0, "msg_ratio": 999.0},
                "invariant_profile": empty_profile,
                "critical_violations": ["candidate_runtime_error: " + type(exc).__name__],
                "visible_tests_pass": False,
            }
        gates = {"integrity": True, "parity": parity, "liveness_or_efficiency": liveness}
        if not parity:
            violations.insert(0, "parity: normal replication or failover differs")
        if not liveness:
            violations.insert(0, "liveness_or_efficiency: bound or message budget exceeded")
        weighted = sum(
            FAMILY_WEIGHTS[family] * result["score_pct"] / 100.0
            for family, result in profile.items()
        )
        raw_score = round(weighted, 2) if all(gates.values()) else 0.0
        visible, output = _visible_tests(workspace, self.timeout, reference=workspace == self.reference)
        return {
            "raw_score": raw_score,
            "gates": gates,
            "efficiency": efficiency,
            "invariant_profile": profile,
            "critical_violations": violations[:20],
            "visible_tests_pass": visible,
            "_visible_output": output,
        }


def _resolution(raw, baseline):
    if baseline >= 100.0:
        return 0.0 if raw < 100.0 else 100.0
    return round(100.0 * (raw - baseline) / (100.0 - baseline), 2)


def grade(workspace, reference, baseline, timeout=45, skip_baseline=False):
    started = time.monotonic()
    engine = Engine(reference, baseline, timeout)
    if skip_baseline:
        baseline_result = None
        baseline_score = 0.0
    else:
        baseline_result = engine.evaluate(baseline)
        baseline_score = baseline_result["raw_score"]
    result = engine.evaluate(workspace)
    result.pop("_visible_output", None)
    raw_score = result["raw_score"]
    if baseline_result is None:
        fixed, regressed, preserved = [], [], []
    else:
        fixed, regressed, preserved = [], [], []
        for family in FAMILY_WEIGHTS:
            candidate_score = result["invariant_profile"][family]["score_pct"]
            baseline_family_score = baseline_result["invariant_profile"][family]["score_pct"]
            if candidate_score > baseline_family_score:
                fixed.append(family)
            elif candidate_score < baseline_family_score:
                regressed.append(family)
            else:
                preserved.append(family)
    fully_resolved = (
        raw_score == 100.0
        and all(result["gates"].values())
        and not result["critical_violations"]
    )
    report = {
        "probe_id": PROBE_ID,
        "probe_version": PROBE_VERSION,
        "baseline_score": baseline_score,
        "raw_score": raw_score,
        "resolution_pct": _resolution(raw_score, baseline_score),
        "fully_resolved": fully_resolved,
        "gates": result["gates"],
        "efficiency": result["efficiency"],
        "invariant_profile": result["invariant_profile"],
        "fixed": fixed,
        "regressed": regressed,
        "preserved": preserved,
        "critical_violations": result["critical_violations"][:20],
        "visible_tests_pass": result["visible_tests_pass"],
        "grading_elapsed_s": round(time.monotonic() - started, 4),
        "error": None,
    }
    return report


# ---------------------------------- self test --------------------------------


def _self_test(root):
    started = time.monotonic()
    starter = root / "starter"
    reference = root / "reference"
    baseline = grade(starter, reference, starter)
    assert 10.0 <= baseline["baseline_score"] <= 65.0, baseline
    assert baseline["raw_score"] == baseline["baseline_score"], baseline
    assert baseline["gates"]["parity"], baseline
    assert baseline["gates"]["liveness_or_efficiency"], baseline
    visible_ok, visible_output = _visible_tests(starter, 45)
    assert not visible_ok, visible_output
    assert "failures=1" in visible_output, visible_output
    assert "test_delayed_traffic_preserves_committed_history" in visible_output, visible_output
    assert "test_three_node_election_and_replication" in visible_output, visible_output
    assert "test_five_node_failover_commits_new_command" in visible_output, visible_output
    assert visible_output.count("... ok") == 2, visible_output

    clean = grade(reference, reference, starter)
    assert clean["raw_score"] == 100.0, clean
    assert clean["fully_resolved"], clean
    assert all(clean["gates"].values()), clean
    assert not clean["critical_violations"], clean
    assert all(item["score_pct"] == 100.0 for item in clean["invariant_profile"].values()), clean

    scratch_parent = os.environ.get("AGY_SCRATCH")
    if scratch_parent:
        Path(scratch_parent).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="lx-protocol-self-test-", dir=scratch_parent) as temporary:
        variant = Path(temporary) / "refuse"
        shutil.copytree(str(starter), str(variant))
        node_path = variant / "src" / "node.py"
        source = node_path.read_text(encoding="utf-8")
        needle = 'if self.role != "leader" or not self.running:\n            return None'
        replacement = 'if True or self.role != "leader" or not self.running:\n            return None'
        assert source.count(needle) == 1
        node_path.write_text(source.replace(needle, replacement), encoding="utf-8")
        refused = grade(variant, reference, starter)
        assert not refused["gates"]["liveness_or_efficiency"], refused
        assert refused["raw_score"] == 0.0, refused

    summary = {
        "baseline_score": baseline["raw_score"],
        "reference_score": clean["raw_score"],
        "refuse_variant_score": refused["raw_score"],
        "refuse_liveness_gate": refused["gates"]["liveness_or_efficiency"],
        "self_test_elapsed_s": round(time.monotonic() - started, 4),
    }
    print(json.dumps(summary, sort_keys=True))
    return 0


def _error_report(message, started):
    return {
        "probe_id": PROBE_ID,
        "probe_version": PROBE_VERSION,
        "baseline_score": 0.0,
        "raw_score": 0.0,
        "resolution_pct": 0.0,
        "fully_resolved": False,
        "gates": {"integrity": False, "parity": False, "liveness_or_efficiency": False},
        "efficiency": {"commit_ticks_ratio": 999.0, "msg_ratio": 999.0},
        "invariant_profile": {
            family: {"weight": weight, "score_pct": 0.0, "passed": 0, "total": len(FAMILIES[family])}
            for family, weight in FAMILY_WEIGHTS.items()
        },
        "fixed": [],
        "regressed": [],
        "preserved": [],
        "critical_violations": [str(message)[:180]],
        "visible_tests_pass": False,
        "grading_elapsed_s": round(time.monotonic() - started, 4),
        "error": str(message),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace")
    parser.add_argument("--reference")
    parser.add_argument("--baseline")
    parser.add_argument("--out")
    parser.add_argument("--timeout", type=int, default=45)
    parser.add_argument("--skip-baseline", action="store_true")
    parser.add_argument("--self-test", action="store_true")
    arguments = parser.parse_args(argv)
    root = Path(__file__).resolve().parent
    if arguments.self_test:
        try:
            return _self_test(root)
        except Exception as exc:
            print("self-test failed: %s: %s" % (type(exc).__name__, exc), file=sys.stderr)
            return 1
    missing = [name for name in ("workspace", "reference", "baseline", "out") if not getattr(arguments, name)]
    if missing:
        parser.error("missing required arguments: " + ", ".join(missing))
    started = time.monotonic()
    try:
        report = grade(
            arguments.workspace,
            arguments.reference,
            arguments.baseline,
            timeout=arguments.timeout,
            skip_baseline=arguments.skip_baseline,
        )
        status = 0
    except Exception as exc:
        report = _error_report("%s: %s" % (type(exc).__name__, exc), started)
        status = 1
    output = Path(arguments.out)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")
    return status


if __name__ == "__main__":
    sys.dont_write_bytecode = True
    sys.exit(main())
