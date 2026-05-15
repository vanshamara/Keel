# Keel: Raft KV Store

[![CI](https://github.com/vanshamara/Keel/actions/workflows/ci.yml/badge.svg)](https://github.com/vanshamara/Keel/actions/workflows/ci.yml)
![CodeQL](https://img.shields.io/badge/CodeQL-enabled-brightgreen?logo=github)
![Rust](https://img.shields.io/badge/Rust-1.75%2B-orange?logo=rust)
![License](https://img.shields.io/badge/license-MIT-blue)

Keel is a small Raft-backed key-value store written in Rust.

It is built to make the hard parts visible: elections, log replication,
durable recovery, linearizable reads, snapshots, gRPC traffic, membership
changes, and history checking.

For a short paper-style overview, see [docs/PAPER.md](docs/PAPER.md).

What is original here is not Raft itself. It is the shape of the project:
a pure core that only returns actions, a simulator that makes faults repeatable,
a checker tied to real KV histories, and demos that show the system failing in
the right way.

## What Is Inside

- `raft-core`: pure synchronous Raft state machine. No async, no file I/O, no
  wall clock. `Node::step` and `Node::tick` return actions for the driver.
- `raft-kv`: KV state machine, server, CLI, deduplication, snapshots, and
  recovery.
- `raft-storage`: CRC32-framed WAL, hard-state records, atomic snapshot blobs, and
  restart replay.
- `raft-transport`: tonic gRPC peer and client services, `peers.toml`
  bootstrap, config-change RPCs, and chaos policies for tests.
- `raft-testutil`: deterministic in-process simulator with partitions, drops,
  reordering, and replayable seeds.
- `linchecker`: brute-force checker plus Wing-Gong with P-compositionality for
  single-key KV histories.
- `raft-bench`: local workload driver for writes, reads, and mixed traffic.

## Quickstart

Run the test suite:

```sh
cargo fmt --check
cargo clippy --workspace -- -D warnings
cargo test --workspace
```

Start a five-node cluster:

```sh
docker compose -f docker/docker-compose.yml up -d --build
```

Write and read a key:

```sh
cargo run --release -p raft-kv --bin raftkvctl -- --peers docker/peers-host.toml put foo bar
cargo run --release -p raft-kv --bin raftkvctl -- --peers docker/peers-host.toml get foo
```

Run the quorum demo:

```sh
bash docker/run_container_failure_quorum.sh
```

The demo keeps serving at 5, 4, and 3 reachable nodes. At 2 of 5 nodes, the
cluster refuses service because no leader can prove a majority.

Stop the cluster:

```sh
docker compose -f docker/docker-compose.yml down --volumes --remove-orphans
```

## Review In 10 Minutes

1. Read [docs/PAPER.md](docs/PAPER.md) for the correctness map and diagrams.
2. Run `cargo test --workspace`.
3. Run `cargo run --release -p raft-kv --example stale_read_refusal`.
4. Run `bash docker/run_container_failure_quorum.sh` if Docker is available.
5. Inspect `crates/raft-core/src/lib.rs` and `crates/linchecker/src`.

## Architecture

![Keel architecture](docs/assets/architecture.svg)

```text
linchecker      history checker and SVG failure view
raft-bench      workload driver
raft-testutil   deterministic simulator
raft-client     client sequence numbers and leader hints
raft-kv         KV state machine, server, and CLI
raft-transport  gRPC and chaos transport
raft-core       Raft roles, log, commit, ReadIndex
raft-storage    WAL, hard state, snapshots
```

The key rule is simple: `raft-core` decides what should happen, but never does
I/O itself. The driver persists data, sends messages, applies entries, and
wakes clients in the order returned by the core.

## Safety Checks

- Election safety with PreVote and one vote per term.
- Log matching with prev-log checks and conflict-term backtracking.
- Figure 8 current-term commit rule tested directly.
- ReadIndex reads that refuse stale values from an old partitioned leader.
- Joint-consensus membership changes with learners.
- Persist-before-ack ordering in the server driver.
- Snapshot catch-up for lagging followers.
- Dedup state stored in snapshots so retries stay safe after restart.
- Linearizability checker run against recorded chaos histories.

| Feature | Implemented | Tested By |
| --- | --- | --- |
| Election safety | Yes | deterministic simulator |
| Figure 8 commit rule | Yes | direct Raft core test |
| ReadIndex | Yes | stale-read refusal tests |
| WAL recovery | Yes | restart tests |
| Snapshots | Yes | catch-up and recovery tests |
| Joint consensus | Yes | membership tests and Docker demo |
| Linearizability checker | Yes | stale-history and chaos-history tests |

## What I Learned

- Persist before visibility. A vote, append, or client response is not real
  until the durable state is updated.
- Snapshots need more than key-value data. The dedup table and Raft metadata
  have to survive compaction too.
- A leader cannot trust itself for reads. ReadIndex makes an old partitioned
  leader prove it still has quorum.
- Joint consensus is delicate. Removed voters need the final config entry so
  they do not stay stuck in the old world.

## Demos

```sh
cargo run --release -p raft-testutil --example three_node_election
cargo run --release -p raft-kv --example kv_leader_change
cargo run --release -p raft-kv --example stale_read_refusal
cargo run --release -p raft-kv --example snapshot_catchup
bash docker/run_container_failure_quorum.sh
bash docker/run_membership_demo.sh
```

## Benchmarks

Current local numbers and the etcd comparison are in
[docs/BENCHMARKS.md](docs/BENCHMARKS.md). They are Docker Desktop baselines,
not production claims.

Recent mixed workload result:

- 1,000 operations
- 8 clients
- 50 percent reads, 50 percent writes
- 67.87 ops/sec
- p99 latency: 231.809 ms

Writes wait for Raft and durable storage. Mixed workloads make reads and writes
share the same driver path. The read-only workload is the cleanest signal for
ReadIndex cost.

## Out Of Scope

- Multi-Raft and sharding.
- Lease reads.
- Multi-key transactions.
- Watches, scans, and prefix APIs.
- Production tuning against etcd.

Keel keeps the first release focused on one understandable Raft group.

## Repository Layout

```text
crates/raft-core       pure Raft core
crates/raft-storage    WAL, hard state, snapshots
crates/raft-transport  gRPC and chaos policies
crates/raft-kv         KV state machine, server, client CLI
crates/raft-client     client helper
crates/raft-testutil   deterministic simulator
crates/raft-bench      benchmark driver
crates/linchecker      linearizability checker
docker/                five-node Docker cluster
```

## References

- Ongaro and Ousterhout, *In Search of an Understandable Consensus Algorithm*
- Ongaro dissertation sections on PreVote and conflict optimization
- Jon Gjengset, *A Students' Guide to Raft*
- Wing and Gong, *Testing and Verifying Concurrent Objects*
- Lowe, *Testing for Linearisability*
