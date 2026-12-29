"""Deterministic discrete-event transport and node lifecycle scheduler."""

from copy import deepcopy
from dataclasses import dataclass, replace
from typing import Dict, Iterable, List, Optional, Sequence, Tuple


@dataclass(frozen=True)
class Message:
    """An immutable envelope; the payload is copied at every API boundary."""

    message_id: int
    source: str
    destination: str
    kind: str
    payload: dict
    created_tick: int
    deliver_tick: int


class NetworkScheduler:
    """A logical-clock message queue with explicitly controlled fault injection."""

    def __init__(self, node_ids: Sequence[str], seed: int = 0) -> None:
        self.node_ids = tuple(node_ids)
        self.seed = int(seed)
        self.tick = 0
        self._nodes = {}
        self._queue = []  # type: List[Message]
        self._history = []  # type: List[Message]
        self._next_id = 1
        self._crashed = set()
        self._partitions = set()
        self._link_delays = {}  # type: Dict[Tuple[str, str], int]
        self._drop_rules = []  # type: List[dict]
        self._duplicate_rules = []  # type: List[dict]
        self._delay_rules = []  # type: List[dict]
        self.counters = {
            "operations": 0,
            "messages_sent": 0,
            "messages_delivered": 0,
            "messages_dropped": 0,
            "messages_duplicated": 0,
        }

    @property
    def history(self) -> Tuple[Message, ...]:
        return tuple(self._history)

    @property
    def crashed(self) -> Tuple[str, ...]:
        return tuple(sorted(self._crashed))

    def attach(self, node_id: str, handler: object) -> None:
        if node_id not in self.node_ids:
            raise ValueError("unknown node")
        self._nodes[node_id] = handler

    def _matches(self, rule: dict, source: str, destination: str, kind: str) -> bool:
        return all(
            rule.get(name) is None or rule[name] == value
            for name, value in (
                ("source", source),
                ("destination", destination),
                ("kind", kind),
            )
        )

    def _take_rule(self, rules: List[dict], source: str, destination: str, kind: str) -> Optional[dict]:
        for index, rule in enumerate(rules):
            if self._matches(rule, source, destination, kind):
                return rules.pop(index)
        return None

    def send(
        self,
        source: str,
        destination: str,
        kind: str,
        payload: dict,
        delay: int = 0,
    ) -> Optional[int]:
        self.counters["operations"] += 1
        if source not in self.node_ids or destination not in self.node_ids:
            raise ValueError("unknown endpoint")
        if source in self._crashed:
            return None
        link_delay = self._link_delays.get((source, destination), 0)
        delay_rule = self._take_rule(self._delay_rules, source, destination, kind)
        if delay_rule is not None:
            delay += delay_rule["delay"]
        message = Message(
            self._next_id,
            source,
            destination,
            kind,
            deepcopy(payload),
            self.tick,
            self.tick + 1 + max(0, delay + link_delay),
        )
        self._next_id += 1
        self.counters["messages_sent"] += 1
        if self._take_rule(self._drop_rules, source, destination, kind) is not None:
            self.counters["messages_dropped"] += 1
            return message.message_id
        self._queue.append(message)
        duplicate = self._take_rule(self._duplicate_rules, source, destination, kind)
        if duplicate is not None:
            jitter = 1 + (self.seed + message.message_id) % 3
            copy_message = replace(
                message,
                message_id=self._next_id,
                payload=deepcopy(message.payload),
                deliver_tick=message.deliver_tick + jitter,
            )
            self._next_id += 1
            self._queue.append(copy_message)
            self.counters["messages_duplicated"] += 1
        return message.message_id

    def broadcast(self, source: str, kind: str, payload: dict, delay: int = 0) -> Tuple[int, ...]:
        identifiers = []
        for destination in self.node_ids:
            if destination != source:
                message_id = self.send(source, destination, kind, payload, delay=delay)
                if message_id is not None:
                    identifiers.append(message_id)
        return tuple(identifiers)

    def set_link_delay(self, source: str, destination: str, delay: int) -> None:
        self._link_delays[(source, destination)] = max(0, int(delay))

    def drop_next(self, source: str = None, destination: str = None, kind: str = None) -> None:
        self._drop_rules.append({"source": source, "destination": destination, "kind": kind})

    def duplicate_next(self, source: str = None, destination: str = None, kind: str = None) -> None:
        self._duplicate_rules.append({"source": source, "destination": destination, "kind": kind})

    def delay_next(self, delay: int, source: str = None, destination: str = None, kind: str = None) -> None:
        self._delay_rules.append(
            {"source": source, "destination": destination, "kind": kind, "delay": max(0, int(delay))}
        )

    def delay_message(self, message_id: int, extra_ticks: int) -> bool:
        self.counters["operations"] += 1
        for index, message in enumerate(self._queue):
            if message.message_id == message_id:
                self._queue[index] = replace(
                    message, deliver_tick=message.deliver_tick + max(0, int(extra_ticks))
                )
                return True
        return False

    def drop_message(self, message_id: int) -> bool:
        self.counters["operations"] += 1
        for index, message in enumerate(self._queue):
            if message.message_id == message_id:
                self._queue.pop(index)
                self.counters["messages_dropped"] += 1
                return True
        return False

    def partition(self, left: Iterable[str], right: Iterable[str]) -> None:
        for source in left:
            for destination in right:
                if source != destination:
                    self._partitions.add((source, destination))
                    self._partitions.add((destination, source))

    def heal(self) -> None:
        self._partitions.clear()

    def is_partitioned(self, source: str, destination: str) -> bool:
        return (source, destination) in self._partitions

    def crash(self, node_id: str) -> None:
        self.counters["operations"] += 1
        self._crashed.add(node_id)
        self._nodes[node_id].on_crash()

    def restart(self, node_id: str) -> None:
        self.counters["operations"] += 1
        self._crashed.discard(node_id)
        self._nodes[node_id].on_restart()

    def pending(self, source: str = None, destination: str = None, kind: str = None) -> Tuple[Message, ...]:
        rule = {"source": source, "destination": destination, "kind": kind}
        return tuple(
            sorted(
                (
                    message
                    for message in self._queue
                    if self._matches(rule, message.source, message.destination, message.kind)
                ),
                key=lambda message: (message.deliver_tick, message.message_id),
            )
        )

    def deliver_message(self, message_id: int, force: bool = True) -> Optional[Message]:
        self.counters["operations"] += 1
        selected = None
        for message in self._queue:
            if message.message_id == message_id:
                selected = message
                break
        if selected is None or (not force and selected.deliver_tick > self.tick):
            return None
        self._queue.remove(selected)
        if self.is_partitioned(selected.source, selected.destination) or selected.destination in self._crashed:
            self.counters["messages_dropped"] += 1
            return None
        delivered = replace(selected, payload=deepcopy(selected.payload))
        self._history.append(delivered)
        self.counters["messages_delivered"] += 1
        self._nodes[selected.destination].handle_message(delivered, self)
        return delivered

    def deliver_next(self, force: bool = False) -> Optional[Message]:
        messages = self.pending()
        if not messages:
            return None
        message = messages[0]
        if not force and message.deliver_tick > self.tick:
            return None
        return self.deliver_message(message.message_id, force=force)

    def step(self) -> Optional[Message]:
        self.tick += 1
        self.counters["operations"] += 1
        for node_id in self.node_ids:
            if node_id not in self._crashed:
                self._nodes[node_id].on_tick(self)
        due = [message for message in self.pending() if message.deliver_tick <= self.tick]
        if not due:
            return None
        return self.deliver_message(due[0].message_id, force=False)

    def run(self, ticks: int) -> None:
        for _ in range(max(0, int(ticks))):
            self.step()

    def drain(self, limit: int = 256) -> int:
        delivered = 0
        while self._queue and delivered < limit:
            before = len(self._queue)
            self.deliver_next(force=True)
            delivered += 1
            if len(self._queue) == before:
                break
        return delivered


Scheduler = NetworkScheduler
