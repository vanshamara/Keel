use raft_client::Clerk;
use raft_core::{EntryKind, LogIndex, NodeId, ProposalResult, ReadIndexResult};
use raft_kv::{decode_command, encode_command, KvCommand, KvOp, KvResult, KvStateMachine};
use raft_testutil::Cluster;
use std::collections::BTreeMap;

fn main() {
    let mut cluster = DemoCluster::new(vec![1, 2, 3, 4, 5]);
    let old_leader = cluster.elect_leader();

    println!("leader elected: node {old_leader}");
    cluster.put_to_node(old_leader, "version", b"old");
    println!("put version=old through node {old_leader}");

    println!("isolating leader node {old_leader}");
    cluster.raft.isolate(old_leader);

    let majority_node_ids = cluster
        .raft
        .node_ids()
        .filter(|node_id| *node_id != old_leader)
        .collect::<Vec<_>>();
    let new_leader = cluster
        .raft
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect a replacement leader");

    println!("replacement leader elected: node {new_leader}");
    cluster.put_to_node(new_leader, "version", b"new");
    println!("put version=new through node {new_leader}");

    let stale_local_value = cluster
        .value_on_node(old_leader, "version")
        .expect("old leader should have the previous value");
    println!(
        "local read on isolated old leader would see version={}",
        String::from_utf8_lossy(stale_local_value)
    );

    match cluster.read_index_get_from(old_leader, "version", 1, 5) {
        DemoReadResult::Value(value) => {
            println!("unexpected ReadIndex value from old leader: {value:?}");
        }
        DemoReadResult::NotLeader { leader_id } => {
            println!("old leader rejected the read with leader hint {leader_id:?}");
        }
        DemoReadResult::Timeout => {
            println!("old leader could not prove quorum, so the stale read was refused");
        }
    }

    println!("healing partition");
    cluster.raft.heal();
    cluster.raft.run_ticks(10);
    cluster.sync_state_machines();

    for node_id in cluster.raft.node_ids() {
        let value = cluster
            .value_on_node(node_id, "version")
            .expect("version should exist after healing");

        println!(
            "node {node_id} has version={}",
            String::from_utf8_lossy(value)
        );
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum DemoReadResult {
    Value(Option<Vec<u8>>),
    NotLeader { leader_id: Option<NodeId> },
    Timeout,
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
            .run_until_leader(30)
            .expect("cluster should elect one leader")
    }

    fn put_to_node(&mut self, node_id: NodeId, key: &str, value: &[u8]) -> KvResult {
        let request_id = self.clerk.next_request();
        let command = KvCommand {
            client_id: request_id.client_id,
            sequence: request_id.sequence,
            op: KvOp::Put {
                key: key.to_owned(),
                value: value.to_vec(),
            },
        };

        self.submit_to_node(node_id, command)
    }

    fn read_index_get_from(
        &mut self,
        node_id: NodeId,
        key: &str,
        read_id: u64,
        max_ticks: usize,
    ) -> DemoReadResult {
        self.raft
            .submit_read_index_to(node_id, read_id)
            .expect("node should exist");

        for _ in 0..=max_ticks {
            self.raft.deliver_all();
            self.sync_state_machines();

            if let Some(result) = self.raft.read_index_result(read_id) {
                return self.read_from_index_result(node_id, key, result);
            }

            self.raft.tick_all();
        }

        DemoReadResult::Timeout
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

    fn sync_state_machines(&mut self) {
        let node_ids = self.raft.node_ids().collect::<Vec<_>>();

        for node_id in node_ids {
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
                    .expect("demo should not submit stale sequences");
                self.results.insert((node_id, entry.index), result);
            }

            self.applied_offsets.insert(node_id, applied_entries.len());
        }
    }

    fn value_on_node(&self, node_id: NodeId, key: &str) -> Option<&[u8]> {
        self.state_machines
            .get(&node_id)
            .expect("node should have a KV state machine")
            .get(key)
    }

    fn read_from_index_result(
        &self,
        node_id: NodeId,
        key: &str,
        result: ReadIndexResult,
    ) -> DemoReadResult {
        match result {
            ReadIndexResult::Ready { index } => {
                let node = self.raft.node(node_id).expect("node should exist");
                assert!(
                    node.last_applied() >= index,
                    "ReadIndex completed before local state machine caught up"
                );

                DemoReadResult::Value(self.value_on_node(node_id, key).map(|value| value.to_vec()))
            }
            ReadIndexResult::NotLeader { leader_id } => DemoReadResult::NotLeader { leader_id },
        }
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
}
