# Demo Script

This is the short recording path for Keel. It shows the project running as a
real cluster, not just as tests.

## Commands

Run the test suite:

```sh
cargo test --workspace
```

Start five nodes:

```sh
docker compose -f docker/docker-compose.yml down --volumes --remove-orphans
docker compose -f docker/docker-compose.yml up -d --build
docker compose -f docker/docker-compose.yml ps
```

Write and read a key:

```sh
cargo run --release -p raft-kv --bin raftkvctl -- --peers docker/peers-host.toml put demo-key demo-value
cargo run --release -p raft-kv --bin raftkvctl -- --peers docker/peers-host.toml get demo-key
```

Show quorum behavior:

```sh
bash docker/run_container_failure_quorum.sh
```

Show membership changes:

```sh
bash docker/run_membership_demo.sh
```

Show stale-read refusal:

```sh
cargo run --release -p raft-kv --example stale_read_refusal
```

Clean up:

```sh
docker compose -f docker/docker-compose.yml down --volumes --remove-orphans
```

## What To Say

- `raft-core` is pure Rust state transition code. It emits actions and lets the
  driver do I/O.
- Writes go through Raft and are persisted before responses are sent.
- Reads use ReadIndex, so an old partitioned leader cannot serve stale data.
- Membership changes go through joint consensus, so old and new voter sets
  both agree before the cluster moves on.
- The checker is part of the repo and can reject bad histories.

## Done When

- Tests pass.
- Five Docker containers are running.
- `put` and `get` work.
- The cluster serves at 3 of 5 reachable nodes.
- The cluster refuses service at 2 of 5 reachable nodes.
- The membership demo removes one voter and keeps serving.
