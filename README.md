# Raft KV Store

Correctness-focused Rust implementation of Raft with a linearizable key-value
store layered on top.

Current status: the repository is now initialized as a Rust workspace. The first
implementation slice contains:

- `raft-core`: pure synchronous Raft state machine with PreVote, leader election,
  log replication, accelerated conflict backtracking, proposal notification, and
  the Figure 8 current-term commit rule.
- `raft-testutil`: deterministic in-process cluster simulator with ticks,
  message delivery, partitions, healing, and proposal helpers.
- `raft-kv`: in-memory single-key KV state machine with client sequence dedup.
- `linchecker`: small brute-force checker seed for validating later WGL work.
- placeholder crates for storage, transport, client, and benchmarks.

The source of truth for the long-form project direction is
`docs/raft_kv_project_plan.md`. Static membership is the v1 scope; membership
changes are intentionally out of scope.

## Intended Checks

```sh
cargo fmt --check
cargo clippy --workspace -- -D warnings
cargo test --workspace
cargo run -p raft-testutil --example three_node_election
```

Those commands require a local Rust toolchain. This machine did not have
`cargo` or `rustc` on `PATH` when the workspace was created.
