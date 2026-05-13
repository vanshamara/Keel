# syntax=docker/dockerfile:1.6
#
# Multi-stage build for the Keel Raft KV cluster.
#
# Stage 1 compiles the workspace with the project's pinned Rust toolchain.
# Stage 2 ships only the two release binaries plus CA certificates on a small
# Debian base so the runtime image stays minimal.

FROM rust:1.75-slim-bookworm AS builder

WORKDIR /build

COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates

RUN cargo build --release --bin raftkvd --bin raftkvctl

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install --no-install-recommends --yes ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/raftkvd /usr/local/bin/raftkvd
COPY --from=builder /build/target/release/raftkvctl /usr/local/bin/raftkvctl

EXPOSE 5001

ENTRYPOINT ["/usr/local/bin/raftkvd"]
