use raft_client::Clerk;
use raft_core::{EntryKind, LogIndex, NodeId, ProposalResult, Snapshot, SnapshotMetadata, Term};
use raft_kv::{decode_command, encode_command, KvCommand, KvOp, KvResult, KvStateMachine};
use raft_testutil::Cluster;
use std::collections::BTreeMap;

fn main() {
    let mut cluster = DemoCluster::new(vec![1, 2, 3]);
    let leader = cluster.elect_leader();
    let lagging_node = cluster
        .raft
        .node_ids()
        .find(|node_id| *node_id != leader)
        .expect("cluster should have a follower");

    println!("leader elected: node {leader}");
    println!("isolating follower node {lagging_node}");
    cluster.raft.isolate(lagging_node);

    for value in 1..=5 {
        cluster.put_to_node(leader, "counter", value);
        println!("committed counter={value} without node {lagging_node}");
    }

    let snapshot_index = cluster.compact_node_at_commit(leader);
    println!("compacted leader log through index {snapshot_index}");

    for value in 6..=8 {
        cluster.put_to_node(leader, "counter", value);
        println!("committed counter={value} after compaction");
    }

    println!("healing follower node {lagging_node}");
    cluster.raft.heal();
    cluster.wait_for_value(lagging_node, "counter", 8);

    for node_id in cluster.raft.node_ids() {
        let value = cluster
            .state_machines
            .get(&node_id)
            .expect("node should have a KV state machine")
            .get("counter")
            .map(bytes_to_u64)
            .expect("counter should exist");
        let snapshot_state = if cluster
            .raft
            .node(node_id)
            .and_then(|node| node.snapshot())
            .is_some()
        {
            "snapshot installed"
        } else {
            "full log retained"
        };

        println!("node {node_id} has counter={value} ({snapshot_state})");
    }
}

fn bytes_to_u64(bytes: &[u8]) -> u64 {
    let mut value = [0u8; 8];
    value.copy_from_slice(bytes);

    u64::from_be_bytes(value)
}

fn value_bytes(value: u64) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

struct DemoCluster {
    raft: Cluster,
    state_machines: BTreeMap<NodeId, KvStateMachine>,
    applied_offsets: BTreeMap<NodeId, usize>,
    results: BTreeMap<(NodeId, LogIndex), KvResult>,
    clerk: Clerk,
    next_proposal_id: u64,
}

impl DemoCluster {
    fn new(node_ids: Vec<NodeId>) -> Self {
        let state_machines = node_ids
            .iter()
            .map(|node_id| (*node_id, KvStateMachine::new()))
            .collect();
        let applied_offsets = node_ids.iter().map(|node_id| (*node_id, 0)).collect();

        Self {
            raft: Cluster::new(node_ids),
            state_machines,
            applied_offsets,
            results: BTreeMap::new(),
            clerk: Clerk::new(1),
            next_proposal_id: 1,
        }
    }

    fn elect_leader(&mut self) -> NodeId {
        self.raft
            .run_until_leader(20)
            .expect("cluster should elect one leader")
    }

    fn put_to_node(&mut self, node_id: NodeId, key: &str, value: u64) -> KvResult {
        let request_id = self.clerk.next_request();
        let command = KvCommand {
            client_id: request_id.client_id,
            sequence: request_id.sequence,
            op: KvOp::Put {
                key: key.to_owned(),
                value: value_bytes(value),
            },
        };

        self.submit_to_node(node_id, command)
    }

    fn submit_to_node(&mut self, node_id: NodeId, command: KvCommand) -> KvResult {
        let proposal_id = self.next_proposal_id;
        self.next_proposal_id += 1;

        let proposal_result = self
            .raft
            .propose_to(node_id, encode_command(&command), proposal_id);
        let committed_index = match proposal_result {
            Some(ProposalResult::Committed { index }) => index,
            Some(ProposalResult::NotLeader { leader_id }) => {
                panic!("proposal rejected with leader hint {leader_id:?}");
            }
            Some(ProposalResult::ConfChangeRejected { reason }) => {
                panic!("kv command proposal received conf-change rejection: {reason:?}");
            }
            None => {
                panic!("proposal did not commit");
            }
        };

        self.sync_state_machines();
        self.result_at(committed_index)
    }

    fn compact_node_at_commit(&mut self, node_id: NodeId) -> LogIndex {
        self.sync_state_machines();

        let snapshot_index = self
            .raft
            .node(node_id)
            .expect("node should exist")
            .commit_index();
        let snapshot_term = self
            .snapshot_term(node_id, snapshot_index)
            .expect("snapshot term should exist");
        let snapshot_data = self
            .state_machines
            .get(&node_id)
            .expect("node should have a KV state machine")
            .snapshot();
        let configuration = self
            .raft
            .node(node_id)
            .expect("node should exist")
            .configuration_at(snapshot_index);
        let snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: snapshot_index,
                last_included_term: snapshot_term,
                configuration,
                addresses: std::collections::BTreeMap::new(),
            },
            snapshot_data,
        );

        self.raft
            .compact_node_log(node_id, snapshot)
            .expect("compaction should succeed");
        self.sync_state_machines();

        snapshot_index
    }

    fn sync_state_machines(&mut self) {
        let node_ids = self.raft.node_ids().collect::<Vec<_>>();

        for node_id in node_ids {
            for snapshot_notification in self.raft.take_snapshot_notifications(node_id) {
                let restored =
                    KvStateMachine::restore_snapshot(&snapshot_notification.snapshot.data)
                        .expect("snapshot should contain a KV state machine");
                self.state_machines.insert(node_id, restored);
                self.applied_offsets
                    .insert(node_id, snapshot_notification.applied_len);
            }

            let applied_entries = self.raft.applied_entries(node_id).to_vec();
            let offset = self.applied_offsets.get(&node_id).copied().unwrap_or(0);

            for entry in applied_entries.iter().skip(offset) {
                let EntryKind::Command(data) = &entry.kind else {
                    continue;
                };

                let command = decode_command(data).expect("raft log should contain KV commands");
                let state_machine = self
                    .state_machines
                    .get_mut(&node_id)
                    .expect("node should have a KV state machine");
                let result = state_machine
                    .apply(command)
                    .expect("demo should submit monotonic sequences");
                self.results.insert((node_id, entry.index), result);
            }

            self.applied_offsets.insert(node_id, applied_entries.len());
        }
    }

    fn wait_for_value(&mut self, node_id: NodeId, key: &str, expected: u64) {
        for _ in 0..40 {
            self.raft.tick_all();
            self.raft.deliver_all();
            self.sync_state_machines();

            let value = self
                .state_machines
                .get(&node_id)
                .expect("node should have a KV state machine")
                .get(key)
                .map(bytes_to_u64);

            if value == Some(expected) {
                return;
            }
        }

        panic!("node {node_id} did not catch up to {key}={expected}");
    }

    fn result_at(&self, log_index: LogIndex) -> KvResult {
        self.results
            .iter()
            .find_map(|((_, result_index), result)| {
                if *result_index == log_index {
                    Some(result.clone())
                } else {
                    None
                }
            })
            .expect("committed KV result should exist")
    }

    fn snapshot_term(&self, node_id: NodeId, snapshot_index: LogIndex) -> Option<Term> {
        let node = self.raft.node(node_id)?;

        if let Some(snapshot) = node.snapshot() {
            if snapshot.metadata.last_included_index == snapshot_index {
                return Some(snapshot.metadata.last_included_term);
            }
        }

        node.log()
            .iter()
            .find(|entry| entry.index == snapshot_index)
            .map(|entry| entry.term)
    }
}
