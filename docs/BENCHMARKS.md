# Benchmarks

These are local development numbers. They are useful for spotting regressions,
not for claiming production performance.

## Setup

- Machine: Apple Silicon MacBook Pro
- Runtime: Docker Desktop
- Cluster: five `raftkvd` containers from `docker/docker-compose.yml`
- Client: host process running `raft-bench`
- Value size: 256 bytes
- Key size: at least 16 bytes

## Commands

```sh
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload sequential-put --operations 1000
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload concurrent-put --operations 1000 --clients 8
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload linearizable-read --operations 1000 --clients 8
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload mixed --operations 1000 --clients 8
```

## Results

| Workload | Ops | Clients | Throughput | p50 | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Sequential Put | 1,000 | 1 | 398.54 ops/s | 2.323 ms | 3.345 ms | 6.817 ms | 42.690 ms |
| Concurrent Put | 1,000 | 8 | 53.92 ops/s | 175.901 ms | 252.469 ms | 292.151 ms | 320.619 ms |
| Linearizable Read | 1,000 | 8 | 3,832.45 ops/s | 1.830 ms | 2.253 ms | 3.035 ms | 32.479 ms |
| Mixed Read/Write | 1,000 | 8 | 68.07 ops/s | 127.455 ms | 197.007 ms | 200.620 ms | 220.728 ms |

The mixed row was rerun after driver-side batching. The other rows are older
local baselines and should be rerun before making a fresh comparison.

## Mixed Breakdown

| Kind | Count | Avg | p50 | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Reads | 500 | 116.677 ms | 127.455 ms | 197.117 ms | 200.729 ms | 220.728 ms |
| Writes | 500 | 117.085 ms | 127.850 ms | 196.960 ms | 200.450 ms | 201.364 ms |

Reads and writes are close in the mixed run because they share the same Raft
driver and often the same `AppendEntries` response round. The read-only run is
the cleaner signal for ReadIndex latency.

## Notes

- Reads avoid log appends but still need a ReadIndex quorum round.
- Writes wait for Raft replication and durable storage.
- Batching lets queued writes share one sync point. It does not remove the
  consensus round trip.
- No etcd benchmark has been collected yet. Until then, Keel should not claim
  to be faster or slower than etcd.

## Next Measurements

- Rerun all four workloads after each performance change.
- Sweep `raftkvd --driver-batch-size`.
- Add an explicit unsafe no-fsync experiment to separate storage cost from Raft
  logic cost.
