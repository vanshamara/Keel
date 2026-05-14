#!/usr/bin/env bash
#
# Membership-change demo for the Keel five-node Docker Compose cluster.
#
# Exercises the Phase 3 / Phase 4 work end-to-end against real gRPC and real
# disk. The story:
#   * 5 of 5 voters: read and write succeed; `conf list` reports the cluster.
#   * `conf remove 5`: the leader logs the joint configuration, replicates it,
#     auto-proposes the final C_new (single voters {1,2,3,4}), and the entry
#     commits across the cluster. The CLI follows leader hints on every step.
#   * After the change: KV operations still succeed and `conf list` now
#     reports only four voters; node 5 has been excised from the quorum.
#
# raftkvctl runs inside keel-node1 so it can resolve other peers by the
# internal Docker DNS names declared in docker/peers.toml.

set -euo pipefail

readonly SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"
readonly PROXY_CONTAINER="keel-node1"

run_raftkvctl_through_node1() {
    docker exec "$PROXY_CONTAINER" raftkvctl \
        --peers /etc/keel/peers.toml \
        --max-attempts 12 \
        "$@"
}

announce_step() {
    echo
    echo "==> $1"
}

cleanup_cluster_on_exit() {
    announce_step "tearing down keel cluster"
    docker compose -f "$COMPOSE_FILE" down --volumes --remove-orphans >/dev/null 2>&1 || true
}

trap cleanup_cluster_on_exit EXIT

announce_step "building image and starting keel five-node cluster"
docker compose -f "$COMPOSE_FILE" up --detach --build

announce_step "waiting 8s for leader election to settle"
sleep 8

announce_step "initial cluster configuration (expect voters {1,2,3,4,5})"
run_raftkvctl_through_node1 conf list

announce_step "5 of 5 voters: put alpha=before-change"
run_raftkvctl_through_node1 put alpha before-change

announce_step "5 of 5 voters: get alpha (expected: before-change)"
run_raftkvctl_through_node1 get alpha

announce_step "removing voter 5 via conf remove (drives joint -> C_new)"
run_raftkvctl_through_node1 conf remove 5

announce_step "let the joint and C_new entries replicate before re-checking"
sleep 3

announce_step "post-change cluster configuration (expect voters {1,2,3,4})"
run_raftkvctl_through_node1 conf list

announce_step "4 of 4 surviving voters: put alpha=after-change"
run_raftkvctl_through_node1 put alpha after-change

announce_step "4 of 4 surviving voters: get alpha (expected: after-change)"
run_raftkvctl_through_node1 get alpha

echo
echo "==> demo complete: the cluster transitioned 5 -> 4 voters and kept serving"
