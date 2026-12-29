"""A Raft-lite node with explicit durable and volatile state."""

from copy import deepcopy
from typing import Dict, List, Optional, Sequence

from .election import (
    election_timeout,
    has_majority,
    heartbeat_interval,
    last_log_index,
    last_log_term,
    log_is_up_to_date,
)
from .replication import commands_through, majority_commit_index, merge_entries, prefix_matches


class Node:
    """Protocol state machine; all communication goes through a scheduler."""

    def __init__(self, node_id: str, node_ids: Sequence[str], seed: int = 0, durable: dict = None) -> None:
        self.node_id = node_id
        self.node_ids = tuple(node_ids)
        self.seed = int(seed)
        self.election_timeout = election_timeout(self.node_ids.index(node_id), seed)
        if durable is None:
            durable = {"current_term": 0, "voted_for": None, "log": []}
        self.durable = deepcopy(durable)
        self.current_term = int(self.durable["current_term"])
        self.voted_for = self.durable["voted_for"]
        self.log = deepcopy(self.durable["log"])
        self.running = True
        self._reset_volatile()

    def _reset_volatile(self) -> None:
        self.role = "follower"
        self.leader_id = None
        self.commit_index = 0
        self.last_applied = 0
        self.votes = set()
        self.next_index = {}  # type: Dict[str, int]
        self.match_index = {}  # type: Dict[str, int]
        self.election_elapsed = 0
        self.heartbeat_elapsed = 0
        self._request_sequence = 0
        self._last_request = {}  # type: Dict[str, int]

    def _persist(self) -> None:
        self.durable = {
            "current_term": int(self.current_term),
            "voted_for": self.voted_for,
            "log": deepcopy(self.log),
        }

    def durable_state(self) -> dict:
        return deepcopy(self.durable)

    def on_crash(self) -> None:
        self.running = False

    def on_restart(self) -> None:
        state = deepcopy(self.durable)
        self.current_term = int(state["current_term"])
        self.voted_for = state["voted_for"]
        self.log = deepcopy(state["log"])
        self._reset_volatile()
        self.running = True

    def _become_follower(self, term: int) -> None:
        if term > self.current_term:
            self.current_term = int(term)
            self.voted_for = None
        self.role = "follower"
        self.leader_id = None
        self.votes = set()
        self.next_index = {}
        self.match_index = {}
        self.election_elapsed = 0
        self.heartbeat_elapsed = 0
        self._persist()

    def start_election(self, scheduler) -> bool:
        if not self.running:
            return False
        self.current_term += 1
        self.role = "candidate"
        self.leader_id = None
        self.voted_for = self.node_id
        self.votes = {self.node_id}
        self.election_elapsed = 0
        self.heartbeat_elapsed = 0
        self._persist()
        payload = {
            "term": self.current_term,
            "candidate_id": self.node_id,
            "last_log_index": last_log_index(self.log),
            "last_log_term": last_log_term(self.log),
        }
        scheduler.broadcast(self.node_id, "RequestVote", payload)
        return True

    def _become_leader(self, scheduler) -> None:
        self.role = "leader"
        self.leader_id = self.node_id
        self.next_index = {peer: len(self.log) + 1 for peer in self.node_ids if peer != self.node_id}
        self.match_index = {peer: 0 for peer in self.node_ids if peer != self.node_id}
        self.match_index[self.node_id] = len(self.log)
        self.heartbeat_elapsed = 0
        self.broadcast_append(scheduler)

    def client_command(self, command: object, scheduler) -> Optional[int]:
        if self.role != "leader" or not self.running:
            return None
        self.log.append({"term": self.current_term, "command": deepcopy(command)})
        index = len(self.log)
        self.match_index[self.node_id] = index
        self.next_index[self.node_id] = index + 1
        self._persist()
        self._advance_commit_index()
        self.broadcast_append(scheduler)
        return index

    def send_append(self, peer: str, scheduler) -> Optional[int]:
        if self.role != "leader" or not self.running or peer == self.node_id:
            return None
        next_index = self.next_index.get(peer, len(self.log) + 1)
        next_index = min(max(1, next_index), len(self.log) + 1)
        self.next_index[peer] = next_index
        previous_index = next_index - 1
        self._request_sequence += 1
        request_id = self._request_sequence
        self._last_request[peer] = request_id
        payload = {
            "term": self.current_term,
            "leader_id": self.node_id,
            "prev_log_index": previous_index,
            "prev_log_term": self.log[previous_index - 1]["term"] if previous_index else 0,
            "entries": deepcopy(self.log[previous_index:]),
            "leader_commit": self.commit_index,
            "request_id": request_id,
        }
        return scheduler.send(self.node_id, peer, "AppendEntries", payload)

    def broadcast_append(self, scheduler) -> None:
        for peer in self.node_ids:
            if peer != self.node_id:
                self.send_append(peer, scheduler)

    def on_tick(self, scheduler) -> None:
        if not self.running:
            return
        if self.role == "leader":
            self.heartbeat_elapsed += 1
            if self.heartbeat_elapsed >= heartbeat_interval():
                self.heartbeat_elapsed = 0
                self.broadcast_append(scheduler)
            return
        self.election_elapsed += 1
        if self.election_elapsed >= self.election_timeout:
            self.start_election(scheduler)

    def handle_message(self, message, scheduler) -> None:
        if not self.running:
            return
        if message.kind == "RequestVote":
            self._handle_request_vote(message, scheduler)
        elif message.kind == "RequestVoteResponse":
            self._handle_request_vote_response(message, scheduler)
        elif message.kind == "AppendEntries":
            self._handle_append_entries(message, scheduler)
        elif message.kind == "AppendEntriesResponse":
            self._handle_append_entries_response(message, scheduler)

    def _handle_request_vote(self, message, scheduler) -> None:
        payload = message.payload
        term = int(payload["term"])
        candidate = payload["candidate_id"]
        if term > self.current_term:
            self._become_follower(term)
        granted = False
        if term == self.current_term and self.voted_for in (None, candidate):
            granted = log_is_up_to_date(
                int(payload["last_log_term"]),
                int(payload["last_log_index"]),
                self.log,
            )
        if granted:
            self.voted_for = candidate
            self.role = "follower"
            self.election_elapsed = 0
            self._persist()
        response = {
            "term": self.current_term,
            "request_term": term,
            "voter_id": self.node_id,
            "vote_granted": bool(granted),
        }
        scheduler.send(self.node_id, candidate, "RequestVoteResponse", response)

    def _handle_request_vote_response(self, message, scheduler) -> None:
        payload = message.payload
        term = int(payload["term"])
        if term > self.current_term:
            self._become_follower(term)
            return
        if self.role != "candidate" or term != self.current_term:
            return
        if int(payload.get("request_term", -1)) != self.current_term:
            return
        if payload.get("vote_granted"):
            self.votes.add(payload.get("voter_id", message.source))
        if has_majority(self.votes, len(self.node_ids)):
            self._become_leader(scheduler)

    def _handle_append_entries(self, message, scheduler) -> None:
        payload = message.payload
        term = int(payload["term"])
        leader = payload["leader_id"]
        previous_index = int(payload["prev_log_index"])
        response = {
            "term": self.current_term,
            "request_term": term,
            "follower_id": self.node_id,
            "success": False,
            "match_index": 0,
            "prev_log_index": previous_index,
            "entry_count": len(payload["entries"]),
            "next_index": len(self.log) + 1,
            "request_id": payload.get("request_id", 0),
        }
        if term < self.current_term:
            scheduler.send(self.node_id, leader, "AppendEntriesResponse", response)
            return
        self._become_follower(term)
        self.leader_id = leader
        response["term"] = self.current_term
        if not prefix_matches(self.log, previous_index, int(payload["prev_log_term"])):
            response["next_index"] = max(1, min(previous_index, len(self.log) + 1))
            scheduler.send(self.node_id, leader, "AppendEntriesResponse", response)
            return
        merged, changed = merge_entries(self.log, previous_index, payload["entries"])
        self.log = merged
        if changed:
            self._persist()
        last_new_index = previous_index + len(payload["entries"])
        if int(payload["leader_commit"]) > self.commit_index:
            self.commit_index = min(int(payload["leader_commit"]), len(self.log))
            self.last_applied = max(self.last_applied, self.commit_index)
        response["success"] = True
        response["match_index"] = last_new_index
        response["next_index"] = len(self.log) + 1
        scheduler.send(self.node_id, leader, "AppendEntriesResponse", response)

    def _handle_append_entries_response(self, message, scheduler) -> None:
        payload = message.payload
        term = int(payload["term"])
        if term > self.current_term:
            self._become_follower(term)
            return
        if self.role != "leader" or term != self.current_term:
            return
        if int(payload.get("request_term", -1)) != self.current_term:
            return
        peer = payload.get("follower_id", message.source)
        if peer not in self.node_ids or peer == self.node_id:
            return
        if payload.get("success"):
            reported = int(payload["match_index"])
            expected = int(payload["prev_log_index"]) + int(payload["entry_count"])
            if reported != expected or reported < 0 or reported > len(self.log):
                return
            self.match_index[peer] = max(self.match_index.get(peer, 0), reported)
            self.next_index[peer] = max(self.next_index.get(peer, 1), self.match_index[peer] + 1)
            self._advance_commit_index()
            return
        current_next = self.next_index.get(peer, len(self.log) + 1)
        if int(payload.get("prev_log_index", -1)) != current_next - 1:
            return
        hint = int(payload.get("next_index", current_next - 1))
        self.next_index[peer] = max(1, min(current_next - 1, hint))
        self.send_append(peer, scheduler)

    def _advance_commit_index(self) -> None:
        candidate = majority_commit_index(self.log, self.match_index, len(self.node_ids), self.current_term)
        if candidate is not None and candidate > self.commit_index:
            self.commit_index = candidate
            self.last_applied = max(self.last_applied, candidate)

    def committed_commands(self) -> List[object]:
        return commands_through(self.log, self.commit_index)
