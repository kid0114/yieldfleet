# Replicated log coordinator — operator handoff

Several installations have reported rare disagreements about which client command was committed. The reports involve delayed or duplicated traffic, a healed network partition, or a process restart shortly after an election. Most ordinary elections and writes complete successfully, and the same externally visible command can occasionally appear under different committed histories on different nodes. Each installation supplied a logical-clock replay, but no single replay represents every report.

Investigate the coordinator as an open-ended incident. Preserve the public API and the deterministic replay format. Edit only the Python modules in `src/`; `src/scheduler.py`, this document, and `tests/` are compatibility surfaces and must remain unchanged. The implementation must use Python 3.9+ and the standard library only. It must not use threads, real sockets, wall-clock time, ambient randomness, environment configuration, or network access.

Run the visible checks with:

```sh
python3 -I -B -X utf8 -m unittest discover -s tests -v
```

## State and compatibility contract

Each log entry is a dictionary with integer `term` and arbitrary deepcopyable `command` fields. Log indexes are one-based; index zero is the empty prefix with term zero. Commands are compared by value.

Durable state consists of `current_term`, `voted_for`, and `log`. A crash followed by restart restores the most recently persisted durable state. Volatile state consists of `role`, `leader_id`, `commit_index`, `last_applied`, election bookkeeping, and leader replication indexes. Volatile commit progress may be rediscovered after restart; durable entries and votes may not be reset. A node persists a state transition before emitting messages that depend on it.

Roles are `follower`, `candidate`, and `leader`. Client submission on a leader appends locally and returns the one-based index. Submission without one usable leader returns `None`. No real storage or I/O is hidden behind durability: `Node.durable` is the stable storage image owned by the containing cluster.

## Public API

### `src.cluster.Cluster`

```python
Cluster(node_ids=("A", "B", "C"), seed=0)
```

Attributes: `node_ids`, `nodes`, and `scheduler`. Methods:

- `node(node_id) -> Node`
- `leader() -> str | None` — the unique running leader in the highest visible leader term.
- `submit(command, leader_id=None) -> int | None`
- `step() -> Message | None` and `run(ticks) -> None`
- `run_until_leader(max_ticks=120) -> str | None`
- `run_until_committed(node_id, index, max_ticks=120) -> bool`
- `crash(node_id)`, `restart(node_id)`, `partition(left, right)`, and `heal()`
- `committed_commands(node_id) -> list`
- `committed_entries(node_id) -> list[dict]`
- `durable_state(node_id) -> dict` and `snapshot() -> dict`

All returned state collections are snapshots unless documented as the live `nodes` or `scheduler` objects.

### `src.node.Node`

```python
Node(node_id, node_ids, seed=0, durable=None)
```

Public protocol methods are `start_election(scheduler)`, `client_command(command, scheduler)`, `send_append(peer, scheduler)`, `broadcast_append(scheduler)`, `on_tick(scheduler)`, `handle_message(message, scheduler)`, `on_crash()`, `on_restart()`, `committed_commands()`, and `durable_state()`. Tests may drive elections and individual RPCs directly without advancing the logical clock.

### `src.scheduler.NetworkScheduler` (`Scheduler` is an alias)

```python
NetworkScheduler(node_ids, seed=0)
```

`Message` envelopes expose `message_id`, `source`, `destination`, `kind`, `payload`, `created_tick`, and `deliver_tick`. Payloads are copied at send and delivery boundaries.

Transport and lifecycle methods:

- `attach(node_id, handler)`
- `send(source, destination, kind, payload, delay=0) -> int | None`
- `broadcast(source, kind, payload, delay=0) -> tuple[int, ...]`
- `pending(source=None, destination=None, kind=None) -> tuple[Message, ...]`
- `deliver_message(message_id, force=True) -> Message | None`
- `deliver_next(force=False) -> Message | None`
- `step() -> Message | None`, `run(ticks)`, and `drain(limit=256)`
- `drop_next(...)`, `duplicate_next(...)`, and `delay_next(delay, ...)` accept optional `source`, `destination`, and `kind` filters and affect the next matching send.
- `drop_message(message_id)` and `delay_message(message_id, extra_ticks)` affect an existing envelope.
- `set_link_delay(source, destination, delay)`
- `partition(left, right)`, `heal()`, and `is_partitioned(source, destination)`
- `crash(node_id)` and `restart(node_id)`

`history` contains delivered envelopes, `crashed` contains sorted crashed IDs, and `tick` is the logical clock. `counters` contains deterministic `operations`, `messages_sent`, `messages_delivered`, `messages_dropped`, and `messages_duplicated` counts. Equal delivery times are ordered by message ID. `force=True` selects an envelope regardless of its delivery tick while retaining partition and crash semantics. No API consults wall-clock time or a random-number generator.

### RPC payloads

- `RequestVote`: `term`, `candidate_id`, `last_log_index`, `last_log_term`.
- `RequestVoteResponse`: `term`, `request_term`, `voter_id`, `vote_granted`.
- `AppendEntries`: `term`, `leader_id`, `prev_log_index`, `prev_log_term`, `entries`, `leader_commit`, `request_id`.
- `AppendEntriesResponse`: `term`, `request_term`, `follower_id`, `success`, `match_index`, `prev_log_index`, `entry_count`, `next_index`, `request_id`.

Unknown message kinds are ignored. Higher-term traffic updates the receiver's durable term. Responses carry the request term so delayed traffic can be identified without relying on envelope identity.

### `src.election` helpers

- `last_log_index(log) -> int` and `last_log_term(log) -> int`
- `log_is_up_to_date(candidate_term, candidate_index, local_log) -> bool`
- `has_majority(votes, node_count) -> bool`
- `election_timeout(node_index, seed=0) -> int` and `heartbeat_interval() -> int`

### `src.replication` helpers

- `entry_term(log, index) -> int` and `prefix_matches(log, index, term) -> bool`
- `merge_entries(log, previous_index, incoming) -> (new_log, changed)`; inputs are not mutated.
- `majority_commit_index(log, match_index, node_count, current_term) -> int | None`
- `commands_through(log, commit_index) -> list`

The package root exports `Cluster`, `Node`, `Message`, `NetworkScheduler`, and `Scheduler`.

## Required properties

Under every finite deterministic schedule, including crashes, restarts, drops, duplication, reordering, and partitions:

- **Election safety:** a leader has support from a majority of distinct peers in its term, and two nodes cannot legitimately lead the same term.
- **Log matching:** equal `(index, term)` entries contain the same command; once a committed prefix exists, later delivery cannot remove or replace it.
- **Leader completeness:** a node elected after a committed entry preserves that entry and all earlier committed entries.
- **Commit safety:** commitment is durable in meaning even though `commit_index` is volatile. A leader exposes an entry only when the protocol's current-term majority commitment condition holds, and no later schedule can rewrite that committed history.
- **State-machine safety:** nodes apply the same commands in the same order through every committed index. Restart never invalidates a durable vote, term, or log transition.

Under a **fair schedule**, every non-partitioned queued message is eventually delivered, running nodes receive ticks, crashed nodes that are needed for a majority are eventually restarted, and partitions remain healed. With three or five nodes, an available majority, no further faults, and bounded per-link delays, a leader must emerge within 120 logical ticks. A command submitted to that leader must commit and become visible on a majority within 120 further ticks. Heartbeats must remain bounded and message exchanges must be finite when no new work or timer event is introduced.

The scheduler's explicit `step`, `deliver_message`, and lifecycle operations make every replay reproducible across macOS and Windows. Identical node IDs, seed, commands, and operation sequence must produce identical snapshots and counters.
