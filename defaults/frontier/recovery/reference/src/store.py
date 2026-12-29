"""Optimistic multi-key transactions backed by a segmented durable log."""

import copy

from . import checkpoint, replication
from .wal import CorruptionError, WAL


class ConflictError(Exception):
    """A transaction observed a key changed by a committed transaction."""


class Transaction:
    """A repeatable-read transaction with an isolated write set."""

    def __init__(self, store):
        self.store = store
        self.base_sequence = store.sequence
        self.base_values = dict(store.values)
        self.base_versions = dict(store.versions)
        self.reads = set()
        self.writes = {}
        self.closed = False

    def _check(self):
        if self.closed:
            raise ValueError("transaction is closed")

    def get(self, key, default=0):
        self._check()
        self.store._key(key)
        self.reads.add(key)
        if key in self.writes:
            value = self.writes[key]
            return default if value is None else value
        return self.base_values.get(key, default)

    def set(self, key, value):
        self._check()
        self.store._key(key)
        self.store._value(value)
        self.writes[key] = value
        return self

    def delete(self, key):
        self._check()
        self.store._key(key)
        self.writes[key] = None
        return self

    def add(self, key, amount):
        if type(amount) is not int:
            raise ValueError("amount must be an integer")
        return self.set(key, self.get(key) + amount)

    def transfer(self, source, destination, amount):
        if type(amount) is not int or amount < 0:
            raise ValueError("amount must be nonnegative")
        self.add(source, -amount)
        self.add(destination, amount)
        return self

    def abort(self):
        self.closed = True
        self.writes.clear()

    def commit(self, operation_id, before_sync=None):
        return self.store.commit(self, operation_id, before_sync=before_sync)


class Store:
    """Persistent balances, historical versions, and operation receipts."""

    def __init__(self, disk, segment_size=4, retention=16):
        if type(retention) is not int or retention < 1:
            raise ValueError("retention must be positive")
        self.disk = disk
        self.retention = retention
        self.wal = WAL(disk, segment_size)
        self.pending = {}
        self._committing = False
        state = checkpoint.load(disk)
        self.sequence = state["seq"]
        self.checkpoint_sequence = state["seq"]
        self.values = state["values"]
        self.versions = state["versions"]
        self.operations = state["operations"]
        self.recent = state["recent"][-retention:]
        for frame in self.wal.records(after=self.sequence):
            if frame["seq"] <= self.sequence:
                continue
            if frame["seq"] != self.sequence + 1:
                raise CorruptionError("noncontiguous recovery stream")
            try:
                replication.validate_frame(frame)
            except replication.ReplicationError:
                raise CorruptionError("invalid recovered frame") from None
            prior = self.operations.get(frame["op"])
            if prior is not None and prior != frame["seq"]:
                raise CorruptionError("duplicate operation in log")
            self._apply_record(frame)

    @staticmethod
    def _key(key):
        if not isinstance(key, str) or not key:
            raise ValueError("key must be a nonempty string")

    @staticmethod
    def _value(value):
        if type(value) is not int or value < 0:
            raise ValueError("balance must be a nonnegative integer")

    def begin(self):
        return Transaction(self)

    def get(self, key, default=0):
        self._key(key)
        return self.values.get(key, default)

    def version(self, key):
        self._key(key)
        return self.versions.get(key, 0)

    def receipt(self, operation_id):
        return self.operations.get(operation_id)

    def snapshot(self):
        return dict(self.values)

    def inspect(self):
        return {
            "seq": self.sequence,
            "values": self.snapshot(),
            "versions": dict(self.versions),
            "operations": dict(self.operations),
        }

    def commit(self, transaction, operation_id, before_sync=None):
        if not isinstance(operation_id, str) or not operation_id:
            raise ValueError("operation id must be nonempty")
        if transaction.store is not self:
            raise ValueError("transaction belongs to another store")
        if operation_id in self.operations:
            transaction.closed = True
            return self.operations[operation_id]
        transaction._check()
        if self._committing:
            raise ValueError("commit callback cannot commit recursively")
        for key in transaction.reads | set(transaction.writes):
            if self.versions.get(key, 0) != transaction.base_versions.get(key, 0):
                raise ConflictError("concurrent modification: " + key)
        frame = {
            "seq": self.sequence + 1,
            "op": operation_id,
            "writes": dict(transaction.writes),
        }
        self._persist(frame, before_sync)
        transaction.closed = True
        return frame["seq"]

    def _persist(self, frame, before_sync=None):
        if self._committing:
            raise ValueError("nested persistence")
        self._committing = True
        token = self.wal.append(frame)
        try:
            if before_sync is not None:
                before_sync()
        except Exception:
            self.wal.rollback(token)
            raise
        finally:
            self._committing = False
        self.wal.sync(token)
        self._apply_record(frame)

    def _apply_record(self, frame):
        for key, value in frame["writes"].items():
            if value is None:
                self.values.pop(key, None)
            else:
                self.values[key] = value
            self.versions[key] = frame["seq"]
        self.sequence = frame["seq"]
        self.operations[frame["op"]] = frame["seq"]
        self.recent.append(copy.deepcopy(frame))
        self.recent = self.recent[-self.retention:]

    def checkpoint(self, hook=None):
        return checkpoint.run(self, hook)

    def export(self, since):
        return replication.export(self, since)

    def apply(self, frames):
        if self._committing:
            raise ValueError("replication during commit")
        return replication.ingest(self, frames)

    def compact(self):
        return self.checkpoint()

    def metrics(self):
        result = self.disk.metrics()
        result["sequence"] = self.sequence
        result["segments"] = len(self.wal.paths())
        result["retained_frames"] = len(self.recent)
        return result
