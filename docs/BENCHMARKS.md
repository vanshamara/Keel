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

Keel:

```sh
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload sequential-put --operations 1000
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload concurrent-put --operations 1000 --clients 8
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload linearizable-read --operations 1000 --clients 8
cargo run --release -p raft-bench -- --peers docker/peers-host.toml --workload mixed --operations 1000 --clients 8
```

etcd:

```sh
docker compose -f docker/etcd-compose.yml up -d

cargo run --release -p raft-bench --bin etcd-bench -- --workload sequential-put --operations 1000
cargo run --release -p raft-bench --bin etcd-bench -- --workload concurrent-put --operations 1000 --clients 8
cargo run --release -p raft-bench --bin etcd-bench -- --workload linearizable-read --operations 1000 --clients 8
cargo run --release -p raft-bench --bin etcd-bench -- --workload mixed --operations 1000 --clients 8

docker compose -f docker/etcd-compose.yml down --volumes --remove-orphans
```

The etcd comparison uses a five-node `quay.io/coreos/etcd:v3.5.13` cluster and
a small gRPC client in `etcd-bench`. It does not use `etcdctl` loops.

## Keel Results

| Workload | Ops | Clients | Throughput | p50 | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Sequential Put | 1,000 | 1 | 383.87 ops/s | 2.518 ms | 3.277 ms | 4.224 ms | 36.452 ms |
| Concurrent Put | 1,000 | 8 | 60.18 ops/s | 168.646 ms | 178.850 ms | 192.470 ms | 197.141 ms |
| Linearizable Read | 1,000 | 8 | 4,069.06 ops/s | 1.711 ms | 2.083 ms | 2.247 ms | 31.522 ms |
| Mixed Read/Write | 1,000 | 8 | 67.87 ops/s | 131.047 ms | 186.051 ms | 231.809 ms | 1004.172 ms |

All rows were refreshed from the same clean five-node Docker cluster.

## etcd Results

| Workload | Ops | Clients | Throughput | p50 | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Sequential Put | 1,000 | 1 | 1,016.41 ops/s | 0.871 ms | 1.643 ms | 2.476 ms | 6.698 ms |
| Concurrent Put | 1,000 | 8 | 2,532.37 ops/s | 2.902 ms | 5.343 ms | 7.698 ms | 11.901 ms |
| Linearizable Read | 1,000 | 8 | 5,974.41 ops/s | 1.230 ms | 1.935 ms | 4.471 ms | 5.784 ms |
| Mixed Read/Write | 1,000 | 8 | 2,971.08 ops/s | 2.481 ms | 4.739 ms | 6.310 ms | 8.479 ms |

## Mixed Breakdown

Keel:

| Kind | Count | Avg | p50 | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Reads | 500 | 117.089 ms | 130.695 ms | 187.321 ms | 250.463 ms | 1004.172 ms |
| Writes | 500 | 116.199 ms | 131.439 ms | 185.432 ms | 231.809 ms | 270.417 ms |

etcd:

| Kind | Count | Avg | p50 | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Reads | 500 | 2.686 ms | 2.635 ms | 5.082 ms | 6.705 ms | 8.479 ms |
| Writes | 500 | 2.486 ms | 2.365 ms | 3.856 ms | 5.397 ms | 6.522 ms |

Reads and writes are close in the mixed run because they share the same Raft
driver and often the same `AppendEntries` response round. The read-only run is
the cleaner signal for ReadIndex latency.

The mixed run had one large read outlier near one second. The p95 and p99
numbers are more useful than max latency for comparing normal runs.

## Notes

- Reads avoid log appends but still need a ReadIndex quorum round.
- Writes wait for Raft replication and durable storage.
- Batching lets queued writes share one sync point. It does not remove the
  consensus round trip.
- etcd is much faster here, especially for concurrent writes and mixed traffic.
  That is expected: it is mature production software with years of tuning.
  Keel is a correctness-first student systems project.

## Next Measurements

- Rerun all four workloads after each performance change.
- Sweep `raftkvd --driver-batch-size`.
- Add an explicit unsafe no-fsync experiment to separate storage cost from Raft
  logic cost.
