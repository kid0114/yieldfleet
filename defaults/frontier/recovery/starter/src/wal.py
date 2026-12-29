"""Checksummed segmented write-ahead records."""

import hashlib
import json


class CorruptionError(Exception):
    """A complete persistent record failed validation."""


def pack(value):
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return (digest + " " + payload + "\n").encode("utf-8")


def unpack(line):
    try:
        digest, payload = line.decode("utf-8").rstrip("\n").split(" ", 1)
        actual = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        if digest != actual:
            raise ValueError("checksum")
        return json.loads(payload)
    except (ValueError, UnicodeError):
        raise CorruptionError("invalid persistent record") from None


def validate_record(record):
    if not isinstance(record, dict):
        raise CorruptionError("record must be an object")
    if set(record) != {"seq", "op", "writes"}:
        raise CorruptionError("invalid record fields")
    if type(record["seq"]) is not int or record["seq"] < 1:
        raise CorruptionError("invalid record sequence")
    if not isinstance(record["op"], str) or not record["op"]:
        raise CorruptionError("invalid record operation")
    if not isinstance(record["writes"], dict):
        raise CorruptionError("invalid record write set")
    for key, value in record["writes"].items():
        if not isinstance(key, str) or not key:
            raise CorruptionError("invalid record key")
        if value is not None:
            if type(value) is not int or value < 0:
                raise CorruptionError("invalid record value")
    return record


def complete_records(data):
    result = []
    previous = None
    for line in data.splitlines(keepends=True):
        if not line.endswith(b"\n"):
            break
        record = validate_record(unpack(line))
        if previous is not None and record["seq"] <= previous:
            raise CorruptionError("unordered segment")
        previous = record["seq"]
        result.append(record)
    return result


class WAL:
    def __init__(self, disk, segment_size=4):
        if type(segment_size) is not int or segment_size < 1:
            raise ValueError("segment_size must be positive")
        self.disk = disk
        self.segment_size = segment_size

    def paths(self):
        return self.disk.names("wal-")

    def path_for(self, sequence):
        segment = (sequence - 1) // self.segment_size
        return "wal-%012d" % segment

    def append(self, record):
        path = self.path_for(record["seq"])
        offset = len(self.disk.read(path)) if self.disk.exists(path) else 0
        self.disk.append(path, pack(record))
        return self.physical_length() - 1, offset

    def sync(self, token):
        index, offset = token
        paths = self.paths()
        if paths:
            self.disk.fsync(paths[-1])

    def rollback(self, token):
        saved_length, offset = token
        count = 0
        for path in self.paths():
            lines = self.disk.read(path).splitlines(keepends=True)
            keep = max(0, saved_length - count)
            count += len(lines)
            if keep < len(lines):
                self.disk.write(path, b"".join(lines[:keep]))
                self.disk.fsync(path)
        self.disk.fsync_dir()

    def records(self, after=0, count_replay=True):
        result = []
        for path in self.paths():
            data = self.disk.read(path)
            lines = data.splitlines(keepends=True)
            complete_length = 0
            for index, line in enumerate(lines):
                if not line.endswith(b"\n"):
                    if index != len(lines) - 1:
                        raise CorruptionError("interior partial record")
                    break
                record = validate_record(unpack(line))
                complete_length += len(line)
                if count_replay:
                    self.disk.replay_records += 1
                if record["seq"] > after:
                    result.append(record)
            if complete_length < len(data):
                self.disk.truncate(path, complete_length)
                self.disk.fsync(path)
                self.disk.fsync_dir()
        result.sort(key=lambda item: item["seq"])
        return result

    def reclaim(self, sequence):
        removed = False
        for path in self.paths():
            data = self.disk.read(path)
            records = complete_records(data)
            segment = int(path.split("-")[1])
            if records and segment <= sequence and not removed:
                self.disk.remove(path)
                removed = True
        if removed:
            self.disk.fsync_dir()

    def physical_length(self):
        return sum(self.disk.read(path).count(b"\n") for path in self.paths())
