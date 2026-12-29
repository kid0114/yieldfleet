"""Incremental ordered commit exchange with bounded retained history."""

import copy


class ReplicationError(Exception):
    """Replication input is inconsistent with the local commit stream."""


class HistoryGap(ReplicationError):
    """A peer must install a snapshot before requesting older history."""


def validate_frame(frame):
    if not isinstance(frame, dict) or set(frame) != {"seq", "op", "writes"}:
        raise ReplicationError("invalid frame shape")
    if type(frame["seq"]) is not int or frame["seq"] <= 0:
        raise ReplicationError("invalid frame sequence")
    if not isinstance(frame["op"], str) or not frame["op"]:
        raise ReplicationError("invalid operation id")
    if not isinstance(frame["writes"], dict):
        raise ReplicationError("invalid writes")
    for key, value in frame["writes"].items():
        if not isinstance(key, str) or not key:
            raise ReplicationError("invalid key")
        if value is not None and (type(value) is not int or value < 0):
            raise ReplicationError("invalid balance")


def export(store, since):
    if type(since) is not int or since < 0 or since > store.sequence:
        raise ValueError("invalid replication cursor")
    floor = store.recent[0]["seq"] - 1 if store.recent else store.sequence
    if since < floor:
        raise HistoryGap("requested history is no longer retained")
    return copy.deepcopy([frame for frame in store.recent if frame["seq"] > since])


def ingest(store, frames):
    applied = 0
    for source in frames:
        validate_frame(source)
        frame = copy.deepcopy(source)
        sequence = frame["seq"]
        if sequence <= store.sequence:
            continue
        pending = store.pending.get(sequence)
        if pending is not None and pending != frame:
            raise ReplicationError("conflicting pending frame")
        store.pending[sequence] = frame
        while store.sequence + 1 in store.pending:
            next_sequence = store.sequence + 1
            next_frame = store.pending[next_sequence]
            prior = store.operations.get(next_frame["op"])
            if prior is not None and prior != next_sequence:
                raise ReplicationError("operation appears at two sequences")
            store._persist(next_frame)
            del store.pending[next_sequence]
            applied += 1
    return applied
