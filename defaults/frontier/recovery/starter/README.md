# Account ledger recovery

Customers use this small offline ledger for account balances and durable record
updates. Some report that retried requests, interrupted maintenance, or replayed
replication deliveries leave their accounts inconsistent. The same workload can
look healthy until the next restart. Please investigate and repair the supplied
implementation while preserving its public behavior and on-disk compatibility.

Python 3.9 or newer and the standard library are sufficient. Run
`python3 -m unittest discover -s tests` (or `python3 -m unittest`) from this
directory. Edit only `src/*.py`, except that `src/vfs.py` is locked. Do not edit
this document or the tests. There is no network, Docker, or real disk-crash setup.

## Public interface

Import `Disk` from `src.vfs`, `Store`, `Transaction`, and `ConflictError` from
`src.store`, `CorruptionError` from `src.wal`, and `ReplicationError` and
`HistoryGap` from `src.replication`. All returned dictionaries and replication
frames are caller-owned copies. Keys and operation IDs are nonempty strings;
balances are nonnegative integers (booleans are not balances). Bad application
arguments raise `ValueError` without committing anything.

`Store(disk, segment_size=4, retention=16)` opens or creates a store. Both options
must be positive integers and must be held constant for a disk's lifetime.
`sequence` is the logical committed sequence, starting at zero. A store is used
by one thread; callbacks permit the documented maintenance interleavings.

- `begin()` returns an optimistic repeatable-read `Transaction`.
- `get(key, default=0)` reads a current balance; `version(key)` returns the last
  modifying commit sequence, or zero for a key never written. `receipt(op)`
  returns the original commit sequence for an operation ID, or `None`.
- `snapshot()` returns all present balances, including zeros, excluding deleted
  keys. `inspect()` returns `{"seq", "values", "versions", "operations"}`.
  Historical versions include deleted keys and are never reset by maintenance.
- A transaction supports `get(key, default=0)`, chainable `set(key, value)`,
  `delete(key)`, `add(key, signed_amount)`, and
  `transfer(source, destination, nonnegative_amount)`. Reads see its own writes.
  `abort()` closes it without persisting changes.
- `tx.commit(operation_id, before_sync=None)`, equivalently
  `store.commit(tx, operation_id, before_sync=None)`, atomically commits every
  write and returns one sequence number. All read and written keys are checked
  against their versions at `begin()`. A changed version raises `ConflictError`
  without writing anything, even if the value changed back or is now absent.
  Unrelated key updates do not conflict. Reading an absent key still observes a
  version. Failed conflicts do not close a transaction; success does.
- An operation ID identifies one durable request for the lifetime of a disk.
  Retrying it returns its original sequence, even with a closed transaction or
  a now-conflicting transaction, and never applies supplied writes again.
  Invalid IDs and transactions belonging to another store are still rejected.
- `before_sync()` runs after the commit bytes have been appended, before their
  durability barrier. It may run `checkpoint()` or `compact()` and may raise an
  ordinary exception. Such an exception propagates, rolls back only this
  pending append, and leaves no committed receipt or writes. It must not commit
  or replicate recursively. Application callbacks do not receive storage errors
  representing a simulated crash: crash testing cuts the disk's write history.
- `checkpoint(hook=None)` captures a store image, invokes optional `hook()`,
  installs the captured image, and reclaims covered log segments. The hook may
  commit and run further checkpoints. `compact()` is `checkpoint()` without a
  hook. Both return the durable checkpoint sequence actually retained, which
  may be newer than an outer capture. Neither changes logical state or receipts.
- `metrics()` returns deterministic integer counters `bytes`, `disk_bytes`,
  `peak_bytes`, `fsyncs`, `replay_records`, `sequence`, `segments`, and
  `retained_frames`. Counters measure this Disk object's lifetime.

## Durability and recovery

A successful commit survives every subsequent permitted crash cut until it is
superseded by later committed writes. A commit interrupted before its return
may be absent or wholly present, never partially applied. Its operation ID must
make a later retry unambiguous. Recovery opens a new `Disk(image)` and new
`Store`; no Python heap state survives. Recovery preserves complete ordered
commits, historical versions, and all operation receipts.

WAL files are flat `wal-` names with zero-padded segment numbers. Each record is
UTF-8: a SHA-256 hex digest, one space, compact sorted JSON, and a newline. The
digest covers the JSON bytes. Commit JSON has exactly `seq`, `op`, and `writes`;
`writes` maps keys to balances or JSON null for deletion. Segmentation is physical
storage, not a change to the logical sequence space. A trailing incomplete log
line is discarded and made safe for subsequent appends. An invalid complete
record or a gap in the recovered sequence raises `CorruptionError`; it must not
be silently ignored. An incomplete temporary checkpoint may be ignored. The
installed `checkpoint` is one checksummed line, not an unchecked JSON file.

`Disk(image=None, record=False)` uses no OS files. `names(prefix="")`,
`exists(name)`, `read(name)`, `write(name, bytes)`, `append(name, bytes)`,
`truncate(name, length)`, `remove(name)`, and atomic `rename(source, destination)`
operate on flat names. `fsync(name)` preserves file contents; `fsync_dir()`
preserves the current directory entries using synchronized file contents.
Names not yet synchronized need not survive a crash. `image(durable=True)`
returns JSON-compatible `{"files": {name: hex_bytes}}`; `durable=False` exports
current volatile bytes. A fresh Disk treats its imported image as durable.
`disk.metrics()` exposes the five storage counters also present in Store metrics.

With `record=True`, `history` and `history_since(index)` expose crash snapshots
at individual write, append, truncate, removal, rename, and barrier boundaries.
Each snapshot has `boundary`, `label`, `mode`, and `image`. Delayed and permitted
early-prefix writeback are represented; a crash can retain a partial final
append or a synchronized rename before its directory barrier. These images,
not catchable exceptions, are the crash-testing interface. Do not change it.

## Existing disk compatibility

Continue reading format 1 checkpoints as well as current format 2. Format 1
JSON contains `format: 1`, `sequence`, `entries`, `operations`, and optional
`recent`. Each entry has `key`, `value`, `version`, and optional `deleted`.
A deleted row still carries its historical version. Zero values are present
rows. `operations` maps IDs to original sequence numbers; `recent` contains
ordinary replication frames. Migrating and checkpointing preserves all of
this information. Format 2 contains `format: 2`, `seq`, `values`, `versions`,
`operations`, and `recent`. Never rely on Python dictionary insertion order
in a persisted representation. Malformed complete persistent data is an error.

## Replication

`export(since)` returns copies of retained commit frames strictly newer than a
logical sequence cursor. It accepts integers from zero through `sequence`.
At most `retention` recent frames are retained, including across checkpoints.
If the cursor predates retained history, raise `HistoryGap`; a peer then needs
a separate initial disk snapshot. Export never fabricates or renumbers frames.

`apply(frames)` accepts duplicate, stale, and out-of-order frames and returns
the number newly applied by that call. Only a contiguous stream beginning at
`sequence + 1` becomes visible or durable; later frames wait for missing ones.
Pending gaps need not survive a restart. Repeated already-applied frames are
ignored, so a stale delivery cannot undo newer data. Identical pending frames
are harmless; contradictory pending frames, malformed frames, and an operation
ID reused at a different new sequence raise `ReplicationError`. Valid frames
preceding an invalid one in the same call may already have committed. Applied
frames have the same durability, history, receipts, and versions as local
commits. Replication callbacks cannot run inside a pending local commit.

## Storage limits

After maintenance, disk usage is proportional to current values, historical
key versions, operation receipts, the retained replication window, and the
uncheckpointed suffix; it must not grow with already-covered log segments.
Compaction must actually reclaim storage. With maintenance at least every six
commits and fixed segment size four, at most two WAL segments remain after
maintenance, and reopening replays at most eight records. Total serialized
bytes and replay work must remain within 1.5 times an efficient implementation,
and fsync count within 2 times; these are deterministic operation counts, not
wall-clock latency targets. Retaining historical receipts and tombstones is
required metadata, not permission to retain an unbounded duplicate log.
