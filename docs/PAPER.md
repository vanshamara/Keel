# Keel: A Correctness-First Raft KV Store

Keel is a small Rust key-value store backed by Raft. It is built around one
simple goal: make the correctness story easy to inspect.

The project has a pure Raft core, a deterministic simulator, durable storage,
ReadIndex reads, snapshots, gRPC transport, joint-consensus membership changes,
and a linearizability checker.

## Motivation

Raft is simple to explain but easy to get wrong in code. Small ordering mistakes
can break safety: voting before persisting, reading from an old leader, applying
a duplicate client command after restart, or compacting away state that a
snapshot still needs.

Keel treats those points as the project, not as hidden details.

## Architecture

```mermaid
flowchart TB
    Client[client CLI and benchmark driver]
    Transport[raft-transport<br/>gRPC peer and client APIs]
    Server[raft-kv server driver]
    Core[raft-core<br/>pure Raft state machine]
    Storage[raft-storage<br/>WAL, hard state, snapshots]
    KV[KV state machine<br/>dedup table]
    Sim[raft-testutil<br/>deterministic simulator]
    Checker[linchecker<br/>history checker]

    Client --> Transport
    Transport --> Server
    Server --> Core
    Core --> Server
    Server --> Storage
    Server --> KV
    Sim --> Core
    Server --> Checker
```

`raft-core` has no async runtime, file I/O, sockets, or wall clock. It accepts
messages and ticks, then returns actions. The driver decides how to persist,
send, apply, and notify.

## Raft Action Flow

```mermaid
flowchart LR
    Input[client command<br/>peer message<br/>tick]
    Step[Node::step or Node::tick]
    Actions[actions]
    Persist[persist hard state<br/>append log<br/>sync WAL]
    Send[send peer messages]
    Apply[apply committed entries]
    Reply[reply to clients]

    Input --> Step
    Step --> Actions
    Actions --> Persist
    Persist --> Send
    Persist --> Apply
    Apply --> Reply
```

The important rule is persist before visibility. A peer or client should not
observe an effect that the local node has not made durable.

## Correctness Invariants

| Invariant | How Keel Checks It |
| --- | --- |
| One leader per term | simulator invariant |
| Terms never go backward | simulator invariant |
| Log matching property | simulator invariant |
| Committed logs converge | simulator invariant |
| Figure 8 commit rule | direct Raft core test |
| Reads reject stale leaders | ReadIndex partition test |
| Dedup survives restart | recovery and snapshot tests |
| Learners do not vote | joint-consensus tests |
| Removed voters leave joint state | membership-change tests |

## Checker Output

The checker can render bad histories as SVG. This example shows a stale read:
client 1 writes `counter=1`, then client 2 reads `None` after that write has
completed.

![Linearizability failure timeline](assets/linearizability_failure.svg)

## ReadIndex And Stale Leaders

```mermaid
sequenceDiagram
    participant C as Client
    participant Old as old leader
    participant F1 as follower
    participant F2 as follower
    participant New as new leader

    C->>Old: Get(k)
    Old->>F1: ReadIndex heartbeat
    Old-xF2: partition blocks heartbeat
    New->>F1: commits newer value
    Old-->>C: NotLeader or no reply
```

The old leader cannot answer from its local map. It must first prove a current
quorum. If the partition blocks that proof, the read fails instead of returning
stale data.

## Joint Consensus

```mermaid
stateDiagram-v2
    [*] --> Cold: voters 1,2,3,4,5
    Cold --> Joint: conf remove 5
    Joint --> Cnew: joint entry commits<br/>final config is logged
    Cnew --> [*]: voters 1,2,3,4

    note right of Joint
      Old and new voter sets
      both need a majority.
    end note
```

Learners receive logs but do not vote. Promotion and removal use joint
consensus. Removing the final voter is rejected because an empty voter set can
never form quorum.

## Results Summary

Latest local gate:

```sh
cargo fmt --check
cargo clippy --workspace -- -D warnings
cargo test --workspace
bash docker/run_container_failure_quorum.sh
bash docker/run_membership_demo.sh
```

| Workload | Fault Type | Seeds or Events | Invariant Checked | Result |
| --- | --- | ---: | --- | --- |
| 5-node election | reordered delivery | 25 seeds | one leader per term, terms never go back | passed |
| 5-node agreement | drops and reordering | 10 seeds, 200 writes | committed logs converge, log matching holds | passed |
| link recovery | queued message drops | 1 targeted test | later agreement still commits | passed |
| partition recovery | majority and minority split | targeted tests | new leader wins, old leader steps down | passed |
| restart replay | process restart from WAL | 3 tests | committed data and dedup state survive | passed |
| snapshot catch-up | lagging follower | 2 tests | state and dedup converge after compaction | passed |
| stale-read refusal | old leader partition | 3 tests | old leader cannot serve without quorum | passed |
| membership changes | learners, promotion, removal | 11 tests and Docker demo | joint quorum rules and config convergence | passed |
| Docker quorum demo | stop nodes in a 5-node cluster | 5 to 4 to 3 works, 2 fails | availability follows majority | passed |

The randomized gate is intentionally small enough for regular CI. A longer
100-seed soak is good future work before treating the system as production
infrastructure.

## Evaluation

The benchmark driver runs sequential writes, concurrent writes, ReadIndex reads,
and a 50/50 mixed workload against the Docker cluster. Current local Docker
Desktop numbers are in [BENCHMARKS.md](BENCHMARKS.md).

The short version:

- Reads are much faster than writes when they avoid the log.
- Writes pay for Raft replication and durable storage.
- Mixed workloads still share one driver path, so latency is higher.
- Keel is built to be explainable first, not to beat etcd.

## Hard Parts

Three bugs shaped the design:

1. Persist-before-ack ordering. A vote, log append, or commit response cannot
   be visible before the durable state is updated.
2. Dedup state in snapshots. If the dedup table is missing from a snapshot, a
   retried command can apply twice after restart.
3. Stale local reads. A leader bit is not enough. A leader must prove a quorum
   before answering a linearizable read.

Joint consensus added one more lesson: a removed voter still needs to receive
the final `C_new` entry, otherwise it can stay stuck in joint state.

## Limitations

- No Multi-Raft or sharding.
- No lease reads.
- No multi-key transactions.
- No watches or prefix scans.
- Runtime add-node support exists through `conf add-learner` and
  `raftkvd --bootstrap-voter`, but removal is the polished Docker path.
- Performance is not tuned against etcd.

## Future Work

- Longer randomized and multi-process chaos runs.
- Docker script for adding, catching up, and promoting a brand new live node.
- More metrics around commit latency, follower lag, and snapshot installs.
- Separate read and write scheduling in the server driver.
- TLS and authentication for real deployments.
