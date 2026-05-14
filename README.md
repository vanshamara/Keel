# Keel — Raft KV Store

Correctness-focused implementation of Raft in Rust with a linearizable
key-value store layered on top, validated by a hand-rolled linearizability
checker. Five-node clusters run over real gRPC on real disk; client and server
binaries are first-class.

The project's bar is not "I implemented Raft." It is "I implemented Raft, I
implemented a linearizability checker from the original papers, the checker can
flag non-linearizable histories from chaos runs, and the cluster runs end-to-end
on Docker with honest measurements." Everything below documents that.

## Overview

Keel is a Cargo workspace of small Rust crates that compose into a five-node
Raft KV cluster:

- A pure-synchronous Raft state machine with no I/O, no async, and no real
  clock. Everything the outside world wants from Raft goes through `Node::step`
  and `Node::tick`, both of which return a `Vec<Action>` describing the side
  effects to perform. Tests run in microseconds.
- A KV state machine that applies committed Raft entries through a dedup table
  keyed by `(client_id, sequence)`. The dedup table participates in snapshots
  so client retries survive node restarts.
- A write-ahead log with CRC32-framed records, fsync discipline, and partial
  final-record recovery on open. Hard state lives in `redb`. Snapshots are
  written atomically through a temp-file rename.
- A tonic gRPC transport with `RaftPeer` (peer-to-peer Raft RPCs) and `Kv`
  (client KV RPCs) services, plus a chaos policy layer that can partition,
  drop, or delay envelopes on the wire.
- A linearizability checker that implements the Wing-Gong algorithm with
  P-compositionality for single-key KV histories. Histories serialize to JSON
  so they can be recorded from chaos runs and replayed offline.

Static membership is the v1 scope; membership changes, multi-Raft, and lease
reads are intentionally out of scope and called out below.

## Layered Architecture

```
+------------------------------------------------------+
| L7 linchecker        WGL + P-compositionality        |
|                      JSON history I/O, SVG viz       |
+------------------------------------------------------+
| L6 raft-bench        Workload driver                 |
|    raft-testutil     Deterministic in-process sim    |
+------------------------------------------------------+
| L5 raft-client       Clerk: sequence numbering,      |
|                      leader-hint tracking            |
|    raftkvctl         CLI client (Put/Get/Delete/CAS) |
+------------------------------------------------------+
| L4 raft-kv           KV state machine + dedup        |
|    raftkvd           Server binary + async driver    |
+------------------------------------------------------+
| L3 raft-transport    tonic gRPC services + chaos     |
+------------------------------------------------------+
| L2 raft-core         Pure-sync Raft Node             |
|                      (election, replication, commit, |
|                      Figure-8 safety, ReadIndex)     |
+------------------------------------------------------+
| L1 raft-storage      WAL + redb hard state +         |
|                      atomic snapshot blobs           |
+------------------------------------------------------+
```

The hard rule: `raft-core` has zero `tokio`, zero `std::fs`, and zero
`Instant::now`. Election timeouts are expressed as integer tick counts and
fired by whoever drives the node. Persistence, transport, and time are all
the driver's problem, not raft-core's.

## Quickstart

### Five-node Docker cluster

```sh
docker compose -f docker/docker-compose.yml up -d --build

docker exec keel-node1 raftkvctl --peers /etc/keel/peers.toml put foo bar
docker exec keel-node1 raftkvctl --peers /etc/keel/peers.toml get foo
docker exec keel-node1 raftkvctl --peers /etc/keel/peers.toml delete foo

# Or talk to the cluster from the host machine through the port mappings:
./target/debug/raftkvctl --peers docker/peers-host.toml put hello world
./target/debug/raftkvctl --peers docker/peers-host.toml get hello

docker compose -f docker/docker-compose.yml down --volumes
```

The first `up --build` compiles the workspace inside the builder image and
takes a few minutes; subsequent boots reuse the cached image and finish in
seconds.

### Container failure quorum demo

```sh
bash docker/run_container_failure_quorum.sh
```

Walks the cluster from 5 → 4 → 3 → 2 reachable nodes. Puts and `ReadIndex`
gets succeed at 5/4/3 reachable. At 2 reachable the cluster loses quorum and
the demo asserts the read fails — `raftkvctl` exhausts its retries because no
heartbeat round can reach a majority.

### Single-node smoke test

```sh
mkdir -p /tmp/keel/data
cat > /tmp/keel/peers.toml <<'EOF'
[[peer]]
id = 1
uri = "http://127.0.0.1:17001"
EOF

./target/debug/raftkvd \
    --id 1 \
    --peers /tmp/keel/peers.toml \
    --data-dir /tmp/keel/data \
    --listen 127.0.0.1:17001
```

In another terminal, dial `127.0.0.1:17001` through `raftkvctl
--peers /tmp/keel/peers.toml ...`. `Ctrl-C` drains the server gracefully.

### Local verification

```sh
cargo fmt --check
cargo clippy --workspace -- -D warnings
cargo test --workspace
```

The full workspace test suite is 150+ tests across the core, simulator, KV
integration, recovery, snapshot catch-up, gRPC end-to-end, and linearizability
checker layers. The end-to-end tests bind real ephemeral TCP sockets and
exercise the gRPC stack on real disk.

## What is implemented

- **Leader election** — Follower / PreCandidate / Candidate / Leader role
  transitions, randomized election timeouts in ticks, PreVote to stop
  rejoining nodes from disrupting a healthy term, and the "at-least-as-up-to-
  date" voting rule.
- **Log replication** — `AppendEntries` with prev-log consistency check,
  accelerated conflict-term backtracking instead of decrement-by-one,
  per-follower `next_index` / `match_index`, and commit advancement gated by
  the Figure-8 current-term safety rule.
- **Linearizable reads** — `ReadIndex` with a leader heartbeat quorum round
  per request. The server also exposes a "production router" config flag
  (`route_get_through_read_index`, on by default) that routes `Command(Get)`s
  through ReadIndex internally, with the log-backed path kept available as a
  benchmarking baseline.
- **Durability** — Hand-rolled WAL with CRC32 framing, partial final-record
  truncation on open, redb-backed hard state, atomic snapshot blobs written
  through a temp-file rename, replay of the latest snapshot followed by the
  WAL tail at startup. Every `PersistHardState` / `AppendLog` /
  `InstallSnapshot` action flows through storage before the corresponding
  outbound message is sent.
- **Snapshots** — Log prefix compaction, `InstallSnapshot` RPC for followers
  whose `next_index` is below the leader's log start, and inclusion of the KV
  dedup table in the snapshot blob so duplicate client retries do not
  re-apply after recovery.
- **gRPC + multi-process** — `tonic` services for both peer and client
  traffic, static `peers.toml` cluster bootstrap, `raftkvd` server binary and
  `raftkvctl` client binary, application-level chaos transport wrapper for
  partition / drop / delay, five-node Docker Compose cluster, container
  failure quorum demo.
- **Linearizability checker** — Brute-force oracle plus a Wing-Gong checker
  with `(state, used_mask)` memoization, P-compositionality for partitionable
  single-key KV histories, JSON serialization of histories with
  Porcupine-compatible crashed-operation semantics, and an SVG timeline
  renderer for failed histories.
- **Benchmarks** — `raft-bench` driver with sequential-put, concurrent-put,
  linearizable-read, and 50/50 mixed workloads. Mixed runs print separate
  read and write latency breakdowns. See [BENCHMARKS.md](BENCHMARKS.md) for
  current numbers.

## What is out of scope

- **Membership changes** (single-server reconfiguration or joint consensus).
  The cluster runs at a fixed `peers.toml` configuration. This is a
  deliberate v1 scope choice: single-server reconfiguration has a known
  unsafety result from 2015 that needs a non-trivial fix, and joint consensus
  is a multi-week sub-project on its own.
- **Multi-Raft / sharding.** One Raft group, one keyspace.
- **Lease reads.** ReadIndex is correct without bounded clock skew assumptions;
  lease reads trade safety for latency and are off by default in the original
  paper too. Mentioned in the design doc for context but not implemented.
- **Cross-key transactions, multi-key CAS, prefix scans, watches.** Single-key
  point operations only. Keeping the data model partitionable also keeps the
  P-compositionality optimization in the linearizability checker valid.
- **Witness replicas, learners, pre-replication.** Out of scope.

## Performance

Throughput and latency are measured on a five-node Docker Compose cluster
running on a local machine. Numbers are recorded in
[BENCHMARKS.md](BENCHMARKS.md), including a comparable etcd 3.5 run on the
same hardware (or, where it is still pending, an explicit note that the
comparison has not been collected yet — the project deliberately does not
make etcd-relative claims it cannot back up).

Highlights from the current local baseline:

- Linearizable reads on a quiet cluster reach a few thousand ops/sec because
  the read path issues a heartbeat quorum round and does no disk work.
- Sequential single-client puts run at ~400 ops/sec; the bottleneck is the
  fsync at every batch commit point.
- Mixed 50/50 read-write workloads sit around 70 ops/sec with average
  latencies near the 100 ms mark. Read and write averages are nearly
  identical in mixed workloads because they ride the same `AppendEntries`
  round-trip — that is a property of `ReadIndex` piggybacking on writes, not
  a regression.

The first round of driver-side batching (queued client proposals share one
fsync) cut p99 latency from ~950 ms to ~200 ms in the mixed workload while
holding correctness.

## What I learned

A few things stand out from building this:

1. **The pure-sync `raft-core` discipline pays off.** The crate has zero
   `tokio`, zero `std::fs`, and zero `Instant::now`. Tests run in
   microseconds. When a chaos test fails, the seed is enough to replay it
   bit-for-bit. The async driver lives one layer above and is the only place
   that touches a clock or a file handle. Resisting the urge to scatter
   `async fn` through the consensus layer is the single most useful
   architectural decision in the project.

2. **The Figure-8 current-term commit rule is the easiest correctness
   mistake to make.** A leader cannot commit entries from previous terms by
   counting replicas alone — it has to replicate one entry from its current
   term first, and prior entries commit transitively when that one does.
   Hand-writing the exact paper figure as a test before writing the commit
   logic was the right move; the test would have caught a subtly wrong
   implementation that "looks right" against random workloads.

3. **Read/write latency parity in batched mixed workloads is fundamental,
   not a bug.** When a `ReadIndex` request and a `Propose` land in the same
   driver batch they share one outbound `AppendEntries` round-trip — the
   AppendEntries carries the new entries *and* the read's heartbeat tag.
   The leader processes the peer response, advances commit, applies the
   write, and notifies the read in the same `process_actions` pass; both
   client oneshots fire microseconds apart. The 5–10× read speedup that
   tutorials quote for `ReadIndex` is what you observe in *read-only*
   workloads, not in 50/50 mixes. Saying so honestly in the benchmark notes
   was harder than finding a clever fix.

4. **The `MutexGuard` across `.await` lint exists for a reason.** The
   server driver owns the `Node` inside a single tokio task and processes
   requests through an `mpsc<DriverRequest>` channel rather than wrapping the
   `Node` in an `Arc<Mutex<...>>`. That eliminates the entire class of "guard
   crosses an `.await` and the runtime starves" bugs by construction. It
   also keeps the persist-before-ack discipline obvious in the code: one
   driver task, one `process_actions` per batch, storage sync happens
   between the action collection and the outbound flush.

For the deeper invariants and how they map to specific code locations, see
[DESIGN.md](DESIGN.md).

## Repository layout

```
crates/
  raft-core/         L2  Pure-sync Raft state machine
  raft-storage/      L1  WAL + redb + snapshot blobs
  raft-transport/    L3  tonic gRPC services + chaos policies
  raft-kv/           L4  KV state machine + raftkvd + raftkvctl
  raft-client/       L5  Clerk: sequence numbering, leader hint
  raft-testutil/     L6  Deterministic in-process simulator
  raft-bench/        L6  Workload driver and bench binary
  linchecker/        L7  Wing-Gong checker + P-compositionality

docker/              Five-node Docker Compose cluster + quorum demo

BENCHMARKS.md        Throughput and latency numbers
DESIGN.md            Invariants walk-through with code references
README.md            This file
```

## References

- Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus
  Algorithm (Extended Version)* — the Raft paper. The implementation tracks
  Figure 2 plus the PreVote and conflict-term-backtracking enhancements from
  Ongaro's dissertation.
- Jon Gjengset, *A Students' Guide to Raft* — practical pitfalls.
- Jepsen and TiKV write-ups on `ReadIndex` and lease reads — the cleanest
  explanations of why the heartbeat-quorum round is necessary.
- Jeannette Wing and Chun Gong, *Testing and Verifying Concurrent Objects*
  (1993) — the WGL algorithm implemented in `linchecker`.
- Gavin Lowe, *Testing for Linearisability* (2017) — the
  P-compositionality optimization used to make per-key checks tractable.
- Anish Athalye, *Testing Distributed Systems for Linearizability* — the
  motivation for building a linearizability checker, with concrete examples.
