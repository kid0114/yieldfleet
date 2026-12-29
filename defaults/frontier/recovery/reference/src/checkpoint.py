"""Portable checkpoint serialization and atomic installation."""

import copy

from .wal import CorruptionError, pack, unpack


CHECKPOINT = "checkpoint"
TEMPORARY = "checkpoint.tmp"


def empty_state():
    return {"seq": 0, "values": {}, "versions": {}, "operations": {}, "recent": []}


def load(disk):
    if not disk.exists(CHECKPOINT):
        return empty_state()
    data = disk.read(CHECKPOINT)
    if not data.endswith(b"\n") or data.count(b"\n") != 1:
        raise CorruptionError("incomplete checkpoint")
    payload = unpack(data)
    try:
        version = payload.get("format")
        if version == 1:
            return migrate_v1(payload)
        if version != 2:
            raise CorruptionError("unsupported checkpoint format")
        result = {key: copy.deepcopy(payload[key]) for key in empty_state()}
        validate(result)
        return result
    except (KeyError, TypeError, ValueError, AttributeError):
        raise CorruptionError("invalid checkpoint structure") from None


def migrate_v1(payload):
    result = empty_state()
    result["seq"] = payload["sequence"]
    for row in payload["entries"]:
        key = row["key"]
        result["versions"][key] = row["version"]
        if not row.get("deleted", False):
            result["values"][key] = row["value"]
    result["operations"] = dict(payload.get("operations", {}))
    result["recent"] = copy.deepcopy(payload.get("recent", []))
    validate(result)
    return result


def validate(state):
    for field in ("values", "versions", "operations"):
        if not isinstance(state[field], dict):
            raise CorruptionError("invalid checkpoint mapping")
        if any(not isinstance(key, str) or not key for key in state[field]):
            raise CorruptionError("invalid checkpoint key")
    if not isinstance(state["recent"], list):
        raise CorruptionError("invalid retained history")
    if type(state["seq"]) is not int or state["seq"] < 0:
        raise CorruptionError("invalid checkpoint sequence")
    for key, value in state["values"].items():
        if not isinstance(key, str) or type(value) is not int or value < 0:
            raise CorruptionError("invalid checkpoint value")
        if key not in state["versions"]:
            raise CorruptionError("missing version")
    for version in state["versions"].values():
        if type(version) is not int or not 0 < version <= state["seq"]:
            raise CorruptionError("invalid historical version")
    for sequence in state["operations"].values():
        if type(sequence) is not int or not 0 < sequence <= state["seq"]:
            raise CorruptionError("invalid operation sequence")
    validate_recent(state)


def validate_recent(state):
    from .replication import ReplicationError, validate_frame

    previous = None
    for frame in state["recent"]:
        try:
            validate_frame(frame)
        except ReplicationError:
            raise CorruptionError("invalid retained frame") from None
        if previous is not None and frame["seq"] != previous + 1:
            raise CorruptionError("noncontiguous retained history")
        if frame["seq"] > state["seq"]:
            raise CorruptionError("retained frame beyond checkpoint")
        if state["operations"].get(frame["op"]) != frame["seq"]:
            raise CorruptionError("missing retained receipt")
        previous = frame["seq"]
    if previous is not None and previous != state["seq"]:
        raise CorruptionError("incomplete retained suffix")


def capture(store):
    return {
        "seq": store.sequence,
        "values": dict(store.values),
        "versions": dict(store.versions),
        "operations": dict(store.operations),
        "recent": copy.deepcopy(store.recent),
    }


def install(disk, state):
    current = load(disk)
    if current["seq"] > state["seq"]:
        return current["seq"]
    payload = copy.deepcopy(state)
    payload["format"] = 2
    disk.write(TEMPORARY, pack(payload))
    disk.fsync(TEMPORARY)
    disk.rename(TEMPORARY, CHECKPOINT)
    disk.fsync_dir()
    return state["seq"]


def run(store, hook=None):
    state = capture(store)
    if hook is not None:
        hook()
    installed = install(store.disk, state)
    store.checkpoint_sequence = max(store.checkpoint_sequence, installed)
    store.wal.reclaim(installed)
    return installed
