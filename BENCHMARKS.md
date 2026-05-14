# Benchmarks

These numbers are early local baselines for Keel, not claims of production
performance. The implementation is still correctness-first and runs through
Docker Desktop on a MacBook, so the results mainly help catch regressions and
show where the current design is slow.

## Environment

- Machine: local development laptop (Apple Silicon MacBook Pro)
- Runtime: Docker Desktop, five-node `docker/docker-compose.yml` cluster
- Client: host process using `raft-bench`
- Value size: default 256 bytes
- Key size: default 16 bytes minimum

## Keel Results

Commands to use for current runs:

```sh
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload sequential-put --operations 1000
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload concurrent-put --operations 1000 --clients 8
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload linearizable-read --operations 1000 --clients 8
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload mixed --operations 1000 --clients 8
```

| Workload | Operations | Clients | Throughput | p50 latency | p95 latency | p99 latency | Max latency |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Sequential Put | 1,000 | 1 | 398.54 ops/s | 2.323 ms | 3.345 ms | 6.817 ms | 42.690 ms |
| Concurrent Put | 1,000 | 8 | 53.92 ops/s | 175.901 ms | 252.469 ms | 292.151 ms | 320.619 ms |
| Linearizable Read | 1,000 | 8 | 3,832.45 ops/s | 1.830 ms | 2.253 ms | 3.035 ms | 32.479 ms |
| Mixed Read/Write | 1,000 | 8 | 62.77 ops/s | 136.828 ms | 203.609 ms | 250.638 ms | 954.577 ms |

The table is an initial pre-batching development baseline. Rebuild the Docker
image and rerun the release commands above before using these numbers as the
current state of the project.

## Interpretation

Linearizable reads are much faster than writes because the ReadIndex path avoids
appending a user command to the replicated log. It still requires a leader quorum
round, but it does less disk and log work than a write.

The concurrent write result is much slower than the sequential write result in
the initial build. The main write-path issue is that each proposal still has to
flow through the single Raft driver and durable WAL sync before the client can
observe completion. Newer builds batch queued client proposals inside that
driver before the storage sync point; rerun the commands above after rebuilding
the Docker image before treating the table as current.

For mixed workloads, `raft-bench` also prints separate read and write latency
breakdowns. Those fields are the first signal to check when deciding whether
ReadIndex requests are being delayed behind write persistence.

## etcd Comparison

The comparable etcd benchmark has not been run yet. To keep the comparison
honest, it should use the same local machine, five nodes, Docker Desktop, 256
byte values, similar client counts, and comparable sequential-write,
concurrent-write, linearizable-read, and mixed workloads.

Until that run exists, this document should not claim Keel is faster or slower
than etcd. The current Keel numbers are only internal baselines.
