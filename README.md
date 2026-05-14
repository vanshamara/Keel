# Keel: Raft KV Store

[![CI](https://github.com/vanshamara/Keel/actions/workflows/ci.yml/badge.svg)](https://github.com/vanshamara/Keel/actions/workflows/ci.yml)

Keel is a small Raft-backed key-value store written in Rust.

The goal is not to hide the hard parts. The goal is to make them easy to
inspect: elections, log replication, durable recovery, linearizable reads,
snapshots, real gRPC traffic, and a checker that can reject bad histories.

It also supports Raft membership changes with learners and joint consensus.

## What Is Built

- `raft-core`: pure synchronous Raft state machine. No async, no file I/O, no
  wall clock. `Node::step` and `Node::tick` return actions for the driver.
- `raft-kv`: in-memory KV state machine with `Get`, `Put`, `Delete`, single-key
  `CAS`, client deduplication, snapshots, and recovery.
- `raft-storage`: CRC32-framed WAL, redb hard state, atomic snapshot blobs, and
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

## Architecture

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
I/O itself. The server driver persists, sends messages, applies entries, and
notifies clients in the order returned by the core.

## Safety Work

- Election safety with PreVote and one vote per term.
- Log matching with prev-log checks and conflict-term backtracking.
- Figure 8 current-term commit rule tested directly.
- ReadIndex reads that refuse stale values from an old partitioned leader.
- Joint-consensus membership changes with learners.
- Persist-before-ack ordering in the server driver.
- Snapshot catch-up for lagging followers.
- Dedup state stored in snapshots so retries stay safe after restart.
- Linearizability checker run against recorded chaos histories.

## Demos

```sh
cargo run --release -p raft-testutil --example three_node_election
cargo run --release -p raft-kv --example kv_leader_change
cargo run --release -p raft-kv --example stale_read_refusal
cargo run --release -p raft-kv --example snapshot_catchup
bash docker/run_container_failure_quorum.sh
bash docker/run_membership_demo.sh
```

See [docs/DEMO.md](docs/DEMO.md) for the short recording script.

## Benchmarks

Current local numbers and the etcd comparison live in
[docs/BENCHMARKS.md](docs/BENCHMARKS.md). They are local Docker Desktop
baselines, not production claims.

Recent mixed workload result:

- 1,000 operations
- 8 clients
- 50 percent reads, 50 percent writes
- 67.87 ops/sec
- p99 latency: 231.809 ms

The project is honest about the slow parts. Writes wait for Raft and durable
storage. Mixed workloads make reads and writes share the same driver path. The
read-only workload is the cleanest signal for ReadIndex cost.

## Out Of Scope

- Multi-Raft and sharding.
- Lease reads.
- Multi-key transactions.
- Watches, scans, and prefix APIs.
- Production tuning against etcd.

These are real projects by themselves. Keel keeps the first release focused on
one understandable Raft group.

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
