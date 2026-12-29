"""Convenience composition of nodes and their deterministic scheduler."""

from copy import deepcopy
from typing import Dict, Iterable, List, Optional, Sequence

from .node import Node
from .scheduler import NetworkScheduler


class Cluster:
    """A self-contained replicated cluster suitable for deterministic replay."""

    def __init__(self, node_ids: Sequence[str] = ("A", "B", "C"), seed: int = 0) -> None:
        self.node_ids = tuple(node_ids)
        if not self.node_ids or len(set(self.node_ids)) != len(self.node_ids):
            raise ValueError("node identifiers must be nonempty and unique")
        self.scheduler = NetworkScheduler(self.node_ids, seed=seed)
        self.nodes = {
            node_id: Node(node_id, self.node_ids, seed=seed) for node_id in self.node_ids
        }  # type: Dict[str, Node]
        for node_id, node in self.nodes.items():
            self.scheduler.attach(node_id, node)

    def node(self, node_id: str) -> Node:
        return self.nodes[node_id]

    def leader(self) -> Optional[str]:
        leaders = [
            node_id
            for node_id in self.node_ids
            if self.nodes[node_id].running and self.nodes[node_id].role == "leader"
        ]
        if not leaders:
            return None
        highest_term = max(self.nodes[node_id].current_term for node_id in leaders)
        leaders = [node_id for node_id in leaders if self.nodes[node_id].current_term == highest_term]
        return leaders[0] if len(leaders) == 1 else None

    def submit(self, command: object, leader_id: str = None) -> Optional[int]:
        selected = leader_id if leader_id is not None else self.leader()
        if selected is None:
            return None
        return self.nodes[selected].client_command(command, self.scheduler)

    def step(self):
        return self.scheduler.step()

    def run(self, ticks: int) -> None:
        self.scheduler.run(ticks)

    def crash(self, node_id: str) -> None:
        self.scheduler.crash(node_id)

    def restart(self, node_id: str) -> None:
        self.scheduler.restart(node_id)

    def partition(self, left: Iterable[str], right: Iterable[str]) -> None:
        self.scheduler.partition(left, right)

    def heal(self) -> None:
        self.scheduler.heal()

    def committed_commands(self, node_id: str) -> List[object]:
        return self.nodes[node_id].committed_commands()

    def committed_entries(self, node_id: str) -> List[dict]:
        node = self.nodes[node_id]
        return deepcopy(node.log[: node.commit_index])

    def durable_state(self, node_id: str) -> dict:
        return self.nodes[node_id].durable_state()

    def snapshot(self) -> dict:
        return {
            node_id: {
                "running": node.running,
                "role": node.role,
                "current_term": node.current_term,
                "voted_for": node.voted_for,
                "leader_id": node.leader_id,
                "commit_index": node.commit_index,
                "log": deepcopy(node.log),
                "next_index": dict(node.next_index),
                "match_index": dict(node.match_index),
            }
            for node_id, node in self.nodes.items()
        }

    def run_until_leader(self, max_ticks: int = 120) -> Optional[str]:
        for _ in range(max_ticks):
            selected = self.leader()
            if selected is not None:
                return selected
            self.step()
        return self.leader()

    def run_until_committed(self, node_id: str, index: int, max_ticks: int = 120) -> bool:
        for _ in range(max_ticks):
            if self.nodes[node_id].commit_index >= index:
                return True
            self.step()
        return self.nodes[node_id].commit_index >= index
