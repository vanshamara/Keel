# Keel Design

Keel is built around one idea: keep Raft pure, then make every side effect
visible. The core returns actions. The driver persists them, sends messages,
and wakes clients in a controlled order.

This file is the short map for auditing that design.

## Layers

| Layer | Crate | Job |
| --- | --- | --- |
| L1 | `raft-storage` | WAL, hard state, snapshots, recovery |
| L2 | `raft-core` | Raft roles, voting, log replication, commit, ReadIndex |
| L3 | `raft-transport` | gRPC peer and client APIs, chaos policies |
| L4 | `raft-kv` | KV state machine, server driver, CLI |
| L5 | `raft-client` | Client IDs, sequence numbers, leader hints |
| L6 | `raft-testutil` | Deterministic simulator |
| L6 | `raft-bench` | Local workload driver |
| L7 | `linchecker` | Linearizability checking and failure views |

`raft-core` has no `tokio`, no file system calls, and no clock access. Time is
integer ticks. Storage and transport are driver concerns.

## Driver Rule

Every Raft side effect is an `Action`:

- `PersistHardState`
- `AppendLog`
- `TruncateLog`
- `SendMessage`
- `ApplyEntry`
- `InstallSnapshot`
- `NotifyProposal`
- `NotifyReadIndex`
- `ResetElectionTimer`

`RaftKvServer` processes actions in this order:

1. Collect outbound messages, applied entries, snapshots, and notifications.
2. Restore an installed snapshot before applying newer entries.
3. Write hard state, log changes, truncations, and snapshots to storage.
4. Call `sync()` when the WAL has unsynced bytes.
5. Send peer messages.
6. Notify clients.

That order is the safety line. Peers and clients do not see a response that
depends on bytes that have not been synced.

## Concurrency Model

One tokio task owns the `Node`, the KV state machine, and the storage handle.
Transport handlers send `DriverRequest`s into that task through an `mpsc`
channel.

There is no shared `Mutex<Node>`. No Raft lock crosses an `.await`.

The driver batches up to `driver_batch_size` queued requests. A batch may hold
peer messages, client writes, and ReadIndex reads. It calls `process_actions`
once for the batch, which gives one storage sync and one notification pass.

## Core Raft Rules

### Election Safety

A node grants at most one real vote per term. When it grants a vote, it emits
`PersistHardState` before the vote response is sent. A crash after voting
cannot make the node forget that vote.

PreVote is used so an isolated node does not bump the term of a healthy leader
when it rejoins.

Tests assert one leader per term and monotonic terms during simulation.

### Log Matching

Followers accept `AppendEntries` only when the previous index and term match.
On rejection, the follower returns the conflicting term and the first index for
that term. The leader can then skip a whole bad term instead of walking back
one entry at a time.

Simulator invariants check the log matching property after delivery steps.

### Figure 8 Commit Rule

A leader only advances `commit_index` through an entry from its current term.
Older entries become committed through that current-term entry.

This is the rule that protects Raft from the Figure 8 bug in the paper. Keel
has a direct Figure 8 test in `crates/raft-core/tests/figure8.rs`.

### State Machine Safety

Nodes apply entries in index order. If two nodes apply an entry at the same
index, the committed-log invariants require that entry to be the same command.

The KV layer gets entries only through `ApplyEntry`.

## ReadIndex

ReadIndex reads are used for linearizable `Get`.

The leader does not answer from its local map just because it thinks it is
leader. It must:

1. Have committed an entry in its current term.
2. Record the current commit index as the read index.
3. Send a heartbeat round tagged with the read ID.
4. Receive a majority of acknowledgements.
5. Wait until `last_applied >= read_index`.

An old leader behind a partition cannot complete that heartbeat round, so it
cannot serve a stale read. The tests cover this directly.

## Membership

Keel supports Raft membership changes through learners and joint consensus.

A new node starts as a learner. It receives log entries but does not vote and
does not count for commit. Promotion and removal change the voter set through a
joint configuration. During that joint phase, the old and new voter sets both
need a majority before an entry can commit.

The leader logs the joint configuration first. Once that entry commits, it logs
the final single configuration. Removed voters get one last append for that
final entry so they do not stay stuck in joint state.

Configuration entries carry address updates for newly admitted peers. The
server driver applies those updates, opens peer outboxes for new members, and
drops outboxes for removed members.

## Durability

The WAL uses length-prefixed, CRC32-framed records. On open, a partial or
corrupt final record is truncated. A corrupt middle record is rejected.

Hard state is stored in the Raft WAL. Snapshots are written through a temp file
and then renamed into place.

Startup recovery loads:

1. Latest snapshot.
2. Durable hard state.
3. WAL records after the snapshot.
4. Committed log entries into the KV state machine.

The KV snapshot includes the dedup table. Without that, a client retry after
restart could apply twice.

Raft snapshots also store the active configuration and known peer addresses.
That lets a restarted or snapshot-caught-up node keep the right membership
even after the original config-change entry has been compacted.

## Snapshots

Compaction refuses to remove unapplied log entries. A leader sends
`InstallSnapshot` when a follower falls behind the leader's retained log start.

Snapshot catch-up tests prove a lagging follower can restore the snapshot,
receive the suffix, and converge with the leader.

## Linearizability Checker

`linchecker` contains:

- A brute-force checker for small histories.
- A Wing-Gong checker with memoization.
- P-compositionality for single-key KV histories.
- Crashed-operation semantics.
- JSON history input and output.
- SVG failure rendering.

The KV model is single-key on purpose. P-compositionality stops being valid if
multi-key transactions are added.

## Verification Map

| Area | Tests |
| --- | --- |
| Raft core | Figure 8, current-term commit, snapshots, restore |
| Simulator | election, agreement, partitions, PreVote, diverged logs |
| Randomized | 5-node elections and agreement with seeded drops and reordering |
| KV | put/get, 1K puts, CAS, dedup, leader change, mixed clients |
| ReadIndex | current reads, stale local read negative control, old leader refusal |
| Membership | learners, promote, remove, joint quorum, removed leader step-down |
| Recovery | WAL replay, restart, dedup rebuild, snapshot plus log suffix |
| gRPC | real tonic servers, peer links, client reads and writes |
| Checker | brute force vs WGL, stale history rejection, crashed ops |

## Known Gaps

- The etcd comparison exists, but Keel has not been tuned to compete with etcd.
- Adding a brand new process uses `conf add-learner` plus `raftkvd
  --bootstrap-voter` flags so `peers.toml` can act as an address book. The
  polished Docker script still focuses on voter removal.
- Lease reads are not implemented.
- Transport chaos is wired in tests, not as a `raftkvd` runtime flag.
- Mixed write-heavy performance is limited by consensus, fsync, and the single
  driver actor.
