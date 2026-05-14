# Keel Design Notes

This document walks through the invariants Keel relies on and points at the
exact code that enforces each one. It is intended for anyone who wants to
read the implementation without reading every file front to back, and for
anyone who wants to audit a correctness claim before trusting the cluster.

The audience is someone who has read Raft (Ongaro and Ousterhout's extended
paper) at least once and wants to know how this repo maps to that paper.

## Layered architecture, one paragraph each

**L1 raft-storage** owns the on-disk format. The write-ahead log is a
hand-rolled append-only file with CRC32-framed records ([crates/raft-storage/src/wal.rs](crates/raft-storage/src/wal.rs));
hard state and snapshot metadata live in `redb` and a file-per-snapshot
layout respectively. There is no async surface — everything is plain
synchronous I/O, called from one driver thread above. Recovery scans the WAL,
truncates any partial trailing record, and replays the typed
`RaftStorageRecord` stream into an in-memory `RecoveredRaftState`
([crates/raft-storage/src/raft.rs](crates/raft-storage/src/raft.rs)).

**L2 raft-core** is the Raft state machine. The whole crate lives in
[crates/raft-core/src/lib.rs](crates/raft-core/src/lib.rs) and has zero
`tokio`, zero `std::fs`, and zero clock access. Everything the outside world
wants from Raft goes through `Node::step` (line 452) and `Node::tick` (line
517), both pure synchronous functions that mutate the node and return a
`Vec<Action>` describing the side effects the driver must perform. Election
timeouts are integer tick counts, not durations.

**L3 raft-transport** turns those `Action`s into wire traffic. Proto-level
types live in [crates/raft-transport/proto/](crates/raft-transport/proto/);
`GrpcPeerService` / `GrpcPeerClient` carry the peer-to-peer Raft RPCs and
`GrpcKvService` / `GrpcKvClient` carry the client-to-leader KV RPCs. The
chaos policies in [crates/raft-transport/src/chaos.rs](crates/raft-transport/src/chaos.rs)
plug into the same outbound pump as production so the same code path runs
during fault injection.

**L4 raft-kv** layers a KV state machine and dedup table over the Raft log
([crates/raft-kv/src/lib.rs](crates/raft-kv/src/lib.rs)), and the async
driver `RaftKvServer` in [crates/raft-kv/src/server.rs](crates/raft-kv/src/server.rs)
owns the running Node, the storage handle, and the request inbox. Two
binaries ride on top: `raftkvd` (server) and `raftkvctl` (client).

**L5 raft-client** keeps the lightweight `Clerk` that manages monotonic
sequence numbers and last-known-leader caching for higher-level clients.
`raftkvctl` inlines its own retry loop for now.

**L6 raft-testutil** is the deterministic in-process simulator; **raft-bench**
is the workload driver.

**L7 linchecker** is the linearizability checker — brute-force oracle,
Wing-Gong with memoization, P-compositionality, JSON history I/O, and an SVG
failure renderer.

## Action discipline

Every consensus-relevant side effect goes through the `Action` enum
([crates/raft-core/src/lib.rs:162](crates/raft-core/src/lib.rs#L162-L193)):

```
SendMessage      AppendLog          ApplyEntry       NotifyProposal
PersistHardState TruncateLog        InstallSnapshot  NotifyReadIndex
                                                      ResetElectionTimer
```

The driver's `process_actions`
([crates/raft-kv/src/server.rs:411](crates/raft-kv/src/server.rs))
processes a whole batch's actions in one pass:

1. Walk the action list and partition it: outbound envelopes, applied
   entries, snapshot to restore, proposal notifications, read notifications.
2. If a snapshot was installed, restore the KV state machine before any
   other apply work.
3. Send every `PersistHardState` / `AppendLog` / `TruncateLog` /
   `InstallSnapshot` to `RaftStorage`.
4. Call `RaftStorage::sync()` if the WAL has unsynced bytes.
5. Only **after** the storage sync, drain the outbound envelope vector into
   the per-peer mpsc channels.
6. Fire `oneshot::Sender`s for completed proposals and reads.

That ordering is the persist-before-ack discipline at the driver level. A
peer or client cannot observe a response that depends on bytes that have not
hit fsync yet.

## Core Raft invariants

### Election Safety: at most one leader per term

Enforced by the voting rule in `handle_request_vote`
([crates/raft-core/src/lib.rs:541-586](crates/raft-core/src/lib.rs#L541-L586)).
Three things hold together:

- A node only grants a real (non-PreVote) vote when the candidate's term
  matches the node's current term and the node has not yet voted for someone
  else in that term (line 562-565).
- When a vote *is* granted, `voted_for` is updated and a
  `PersistHardState` action is emitted (line 567-572). The driver writes
  that to disk and syncs *before* the `RequestVoteResponse` is sent
  (`process_actions` orders the sync before the outbound flush). A crash
  after granting a vote and before responding can therefore never lead to
  voting twice in the same term.
- The randomized election timeout
  ([crates/raft-core/src/lib.rs:33-37](crates/raft-core/src/lib.rs)) plus
  PreVote ([crates/raft-core/src/lib.rs:559-560](crates/raft-core/src/lib.rs#L559-L560))
  reduce the probability of multiple simultaneous candidates in the first
  place.

The simulator's `assert_one_leader_per_term` invariant
([crates/raft-testutil/](crates/raft-testutil/)) is checked after every
delivery step in the property tests.

### Leader Append-Only

The leader never overwrites or deletes entries in its own log. This is
upheld structurally: the only path that mutates `self.log` on a Leader is
`append_local_entry`
([crates/raft-core/src/lib.rs:978](crates/raft-core/src/lib.rs#L978)), which
appends; there is no leader-side truncation path. Followers can truncate
through `merge_entries`
([crates/raft-core/src/lib.rs:1108](crates/raft-core/src/lib.rs#L1108)), but
the role check in `handle_append_entries` rejects an AppendEntries from a
node that is itself the leader at the same or higher term.

### Log Matching

If two logs contain entries with the same index *and* the same term, those
entries store the same command and all preceding entries are identical.
Enforced by the prev-log consistency check in `handle_append_entries`
([crates/raft-core/src/lib.rs:663-670](crates/raft-core/src/lib.rs#L663-L670)):

```rust
if self.term_at(prev_log_index) != Some(prev_log_term) {
    let conflict_term = self.term_at(prev_log_index);
    let conflict_index = conflict_term
        .and_then(|term| self.first_index_of_term(term))
        .unwrap_or(self.last_log_index() + 1);
    actions.push(self.reject_append(from, conflict_index, conflict_term, read_id));
    return actions;
}
```

The conflict-term backtracking in the rejection — `conflict_index` is the
*first* index of the conflicting term — lets the leader skip whole terms in
one round trip rather than decrementing `next_index` by one entry at a time
(`backtracked_next_index`,
[crates/raft-core/src/lib.rs:1286](crates/raft-core/src/lib.rs#L1286)).

### Leader Completeness

A leader of term T contains every entry committed in any term < T. This
follows from two pieces working together:

- The vote rule's "log is at-least-as-up-to-date" check in
  `candidate_log_is_up_to_date`
  ([crates/raft-core/src/lib.rs:1299](crates/raft-core/src/lib.rs#L1299))
  refuses votes for candidates with shorter or lower-term logs.
- A leader cannot commit an entry from a previous term by counting replicas
  alone — see the Figure-8 commit rule below.

### Figure-8 current-term commit rule

The most-commonly-botched piece of Raft. A leader's `advance_commit`
([crates/raft-core/src/lib.rs:1161-1184](crates/raft-core/src/lib.rs#L1161-L1184))
only commits index N when both conditions hold:

```rust
if self.term_at(index) != Some(self.current_term) {
    continue;
}

let replicated = self.config.voters.iter()
    .filter(|node_id| self.replication_match(**node_id) >= index)
    .count();
if replicated >= self.config.majority() {
    self.commit_index = index;
    ...
}
```

The `self.term_at(index) != Some(self.current_term)` guard is the safety
property. Without it, a new leader could observe a majority of replicas
already storing some old-term entry at index N and "commit" it — and then
have it overwritten by a future leader who never saw it. The hand-crafted
Figure-8 scenario in
[crates/raft-core/tests/figure8.rs](crates/raft-core/tests/figure8.rs)
replays the exact paper figure step by step and asserts the safety check
holds; it was written before the commit logic. Prior-term entries commit
*transitively* once an entry from the current term commits at a higher
index.

### State Machine Safety

If a server has applied an entry at a given index, no other server applies a
different entry at that index. This follows from Leader Completeness plus
the apply-in-order rule in `apply_committed`
([crates/raft-core/src/lib.rs:1186-1207](crates/raft-core/src/lib.rs#L1186-L1207)):
every node steps `last_applied` forward by exactly one at a time and emits
an `ApplyEntry` for that index. The driver applies entries to its KV state
machine in the order it sees `ApplyEntry` actions, so two correct followers
will always apply the same sequence of entries to identical state machine
states.

The simulator's `assert_committed_logs_compatible` and
`assert_committed_logs_converge` invariants are sweeps over this property
across all running nodes.

## ReadIndex correctness

Implemented in
[crates/raft-core/src/lib.rs:825-870](crates/raft-core/src/lib.rs#L825-L870)
and
[crates/raft-core/src/lib.rs:1215-1240](crates/raft-core/src/lib.rs#L1215-L1240).
The contract:

1. A `ReadIndexReq` on a non-leader produces an immediate `NotifyReadIndex`
   with `NotLeader`. The client routes to the hinted leader and retries.
2. On the leader, the request records the current `commit_index` as the
   target `read_index`, but **only if the leader has committed at least one
   entry of its current term** (`has_committed_current_term_entry`,
   [line 1260](crates/raft-core/src/lib.rs#L1260)). Until that condition
   holds the read is parked, then activated by
   `activate_ready_read_indexes` once a current-term commit happens.
3. The leader emits a heartbeat round to all peers tagged with the
   `read_id`. Peers respond through the normal `AppendEntriesResponse` path;
   the responses accumulate in `pending_reads.acks`
   ([line 229-232](crates/raft-core/src/lib.rs#L229-L232)) until a majority
   has acked.
4. `finish_ready_reads`
   ([line 1215](crates/raft-core/src/lib.rs#L1215)) fires
   `NotifyReadIndex::Ready { index }` for any pending read whose acks have
   reached majority *and* whose `read_index <= last_applied`.

The "and last_applied" piece is the second half of linearizability: even
once you have confirmed leadership you must wait for the state machine to
have applied up to the read_index before serving the read. The simulator
tests assert that `last_applied >= read_index` whenever a `Ready` is
observed.

### Stale-read refusal

The negative-control test in
[crates/raft-testutil/tests/read_index.rs](crates/raft-testutil/tests/read_index.rs)
partitions an old leader from the majority, elects a new leader on the
other side, writes a value through the new leader, and then routes a read
request to the partitioned old leader. The old leader cannot complete the
heartbeat round (its `pending_read.acks` never reach majority) and so never
emits `NotifyReadIndex::Ready`. The read either ages out as a timeout from
the test's perspective or fires `NotLeader` once the old leader sees a
higher term. **It never serves a stale local value**, which is the entire
point of `ReadIndex` over "leader-local map lookup".

## Durability and recovery

### WAL framing

Records are length-prefixed and CRC32-tagged
([crates/raft-storage/src/wal.rs](crates/raft-storage/src/wal.rs)). On
`open`, the WAL scans every record; if the last record's length runs past
EOF or its CRC mismatches, the WAL truncates that record and treats the
preceding records as the durable prefix.

### Sync discipline

`RaftStorage` exposes `needs_sync()` and `sync()` separately from
`apply_action()`. The driver's `process_actions` calls `sync()` between
collecting actions and flushing outbound messages, so persist-before-ack
holds at the driver level. The fsync-discipline test in
[crates/raft-storage/](crates/raft-storage/) wraps the WAL in an
instrumenting layer that counts sync calls and asserts every
ack-equivalent operation was preceded by one.

### Crash recovery flow

On startup `RaftStorage::open_with_snapshot_dir` returns a
`RecoveredRaftState` containing the latest snapshot, the hard state, and
the post-snapshot WAL records replayed into an in-memory log. The
`RaftKvServer::spawn` function in
[crates/raft-kv/src/server.rs:211](crates/raft-kv/src/server.rs) hands
that recovered state to `Node::restore_with_snapshot` and to
`KvStateMachine::recover_from_snapshot_and_committed_log`, which:

1. Restores the snapshot blob into the BTreeMap *and* the dedup table.
2. Replays every committed log entry whose index is greater than the
   snapshot index, re-applying it through the same `apply` path used at
   steady state.

This is why the dedup table has to be inside the snapshot — without it, a
restart would re-apply duplicated client retries that the original cluster
had already deduped.

## Snapshot correctness

Snapshot writes go through a temp-file rename
([crates/raft-storage/src/snapshot.rs](crates/raft-storage/src/snapshot.rs))
so a crash mid-write cannot leave a half-written snapshot under the
"current" name.

`Node::compact_log`
([crates/raft-core/src/lib.rs:419](crates/raft-core/src/lib.rs#L419))
emits the snapshot, truncates the log prefix, and refuses to compact past
`last_applied` (`CompactError::SnapshotBeyondApplied`) or to install a
snapshot whose term does not match what the node's log recorded
(`CompactError::SnapshotTermMismatch`). The leader sends
`InstallSnapshot` to a follower only when the follower's `next_index` has
fallen below the leader's log start.

## Driver concurrency model

The driver in [crates/raft-kv/src/server.rs](crates/raft-kv/src/server.rs)
follows the actor pattern: one tokio task owns the `Node`, the
`KvStateMachine`, and the `RaftStorage` handle. Every other layer
(transport handlers, peer outbox pumps, client API) communicates with the
driver through an `mpsc::Sender<DriverRequest>`. No `Mutex<Node>`, no
`Arc<Mutex<...>>` around shared Raft state, no `MutexGuard` lurking across
an `.await`. The `await_holding_lock` clippy lint is moot by construction.

Inside the driver, `handle_request_batch` drains up to
`config.driver_batch_size` requests (mixed proposes, reads, and peer
messages) into a single batch
([crates/raft-kv/src/server.rs:299](crates/raft-kv/src/server.rs)), calls
`node.step()` for each to accumulate actions, then runs `process_actions`
exactly once — meaning one fsync per batch, one outbound flush per batch,
and one notification pass per batch.

## Linearizability checker contract

[crates/linchecker/src/wgl.rs](crates/linchecker/src/wgl.rs) implements the
Wing-Gong algorithm: try to pick a minimal pending operation, apply it to
the sequential specification, and recurse with a memo of
`(sequential_state, used_mask)` so reentry into the same configuration is
pruned. The memo bitmask is a `u128`, which caps single-shard histories at
128 operations; the checker returns `WglError::HistoryTooLarge` past that
rather than silently truncating.

[crates/linchecker/src/composition.rs](crates/linchecker/src/composition.rs)
implements P-compositionality: for a key-keyed model like the KV store, the
overall history is linearizable iff every per-key sub-history is. The
checker groups by `KeyedInput::key()` and runs WGL per partition. The
caveat is documented inline: this optimization stops being valid the moment
the data model gains multi-key atomic operations, which is one of the
explicit out-of-scope items.

Crashed operations follow Porcupine's convention
([crates/linchecker/src/history.rs](crates/linchecker/src/history.rs)):
each `HistoryOperation` is either `Returned { output }` or `Crashed`. The
checker considers a `Crashed` op to be "may have taken effect, may not"
when reordering, and a history is linearizable iff at least one
interpretation per crashed op produces a valid sequential execution. The
brute-force oracle in
[crates/linchecker/src/brute_force.rs](crates/linchecker/src/brute_force.rs)
implements the same semantics independently so the two implementations can
cross-check on every small history.

The recorder in
[crates/linchecker/src/recorder.rs](crates/linchecker/src/recorder.rs)
captures `(call_ts, return_ts, input, output)` from a running client and
emits JSON, suitable for offline replay through `wgl::check` or
`check_p_compositional`.

## What is verified end-to-end

| Layer | Where the assertion lives | What it asserts |
| --- | --- | --- |
| raft-core unit | `crates/raft-core/tests/figure8.rs` | The Figure-8 commit rule rejects the unsafe commit. |
| Simulator | `crates/raft-testutil/tests/*.rs` | One leader per term, term monotonicity, log matching, committed-log compatibility, committed-log convergence after quiescence, PreVote stability under rejoin, diverged-log recovery. |
| Randomized | `crates/raft-testutil/tests/randomized.rs` | Five-node elections and agreement under seeded reordering + drops, replayable from the same seed. |
| KV integration | `crates/raft-kv/tests/raft_integration.rs` | Single-client, 1K-puts, dedup, CAS, leader-change retry, mixed multi-client workloads. |
| KV recovery | `crates/raft-kv/tests/recovery.rs` | WAL truncate-on-partial-record, kill/restart with no committed-data loss, snapshot+restart. |
| Snapshot | `crates/raft-kv/tests/snapshot_catchup.rs` | Fresh-node catch-up over `InstallSnapshot`, dedup table survives snapshot. |
| ReadIndex | `crates/raft-testutil/tests/read_index.rs` | Partitioned old leader cannot complete `ReadIndex` (stale-read refusal). |
| Production router | `crates/raft-kv/tests/production_router.rs` | `Command(Get)` routed through `ReadIndex` returns linearizable data, and the log-backed baseline still works behind the flag. |
| Real gRPC | `crates/raft-kv/tests/grpc_end_to_end.rs` | Three real `tonic::transport::Server` instances with real `GrpcPeerClient` peer links serve a real `GrpcKvClient` over real TCP through real WAL on real disk. |
| Linearizability checker | `crates/linchecker/src/{brute_force,wgl,composition,recorder,viz}.rs` | Brute-force and WGL agree on every small input; P-compositionality checker rejects stale-read histories; crashed-operation semantics match the Porcupine convention. |

## Known gaps

The honest list, current as of this commit:

- The etcd 3.5 head-to-head benchmark in [BENCHMARKS.md](BENCHMARKS.md) is
  scaffolded but the numbers are not collected yet.
- The mixed-workload throughput is bounded by the consensus round-trip plus
  fsync, not by batch width. Sub-100 ms p50 in mixed loads will need either
  pipelined batches (start the next batch's `AppendEntries` while waiting
  on the current batch's responses) or async storage I/O — both bigger than
  a one-slice change.
- Lease reads are deliberately not implemented; the README and this
  document call out why.
- Membership changes are out of scope. Bringing a node up means bringing it
  up at startup with the full `peers.toml`.
- The chaos policies live in the transport crate but are not yet driven
  from the `raftkvd` binary. They are usable from tests and from any code
  that wires its own peer outbox links; production fault injection through
  the running binary is a follow-up.
