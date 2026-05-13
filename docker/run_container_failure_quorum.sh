#!/usr/bin/env bash
#
# Container failure quorum demo for the Keel five-node Docker Compose cluster.
#
# Shows the standard Raft availability story end-to-end with real gRPC and
# real disk:
#   * 5 of 5 reachable -> reads and writes succeed.
#   * 4 of 5 reachable -> reads and writes succeed (3-node majority).
#   * 3 of 5 reachable -> reads and writes succeed (still 3-node majority).
#   * 2 of 5 reachable -> reads and writes fail (no majority for ReadIndex
#     heartbeats or AppendEntries quorum acks).
#
# raftkvctl is executed inside the keel-node1 container so it can use the
# internal Docker DNS names declared in docker/peers.toml. Run this script
# from anywhere with docker compose available; it figures out paths relative
# to its own location and cleans the cluster up on exit.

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

announce_step "5 of 5 reachable: put foo=hello"
run_raftkvctl_through_node1 put foo hello

announce_step "5 of 5 reachable: get foo (expected: hello)"
run_raftkvctl_through_node1 get foo

announce_step "stopping keel-node5 (4 of 5 remaining)"
docker compose -f "$COMPOSE_FILE" stop keel-node5
sleep 2

announce_step "4 of 5 reachable: put foo=stillthere"
run_raftkvctl_through_node1 put foo stillthere

announce_step "4 of 5 reachable: get foo (expected: stillthere)"
run_raftkvctl_through_node1 get foo

announce_step "stopping keel-node4 (3 of 5 remaining)"
docker compose -f "$COMPOSE_FILE" stop keel-node4
sleep 2

announce_step "3 of 5 reachable: put foo=goodbye"
run_raftkvctl_through_node1 put foo goodbye

announce_step "3 of 5 reachable: get foo (expected: goodbye)"
run_raftkvctl_through_node1 get foo

announce_step "stopping keel-node3 (only 2 of 5 remaining)"
docker compose -f "$COMPOSE_FILE" stop keel-node3
sleep 2

announce_step "2 of 5 reachable: get foo (expected to FAIL - no quorum)"
if docker exec "$PROXY_CONTAINER" raftkvctl \
    --peers /etc/keel/peers.toml \
    --max-attempts 6 \
    get foo
then
    echo
    echo "ERROR: the read unexpectedly succeeded with only 2 of 5 nodes reachable."
    echo "       Raft should not commit reads without a 3-node majority."
    exit 1
fi

echo
echo "==> demo complete: the cluster lost availability at 2 of 5 nodes, as expected"
