use raft_client::Clerk;
use raft_core::{EntryKind, LogIndex, NodeId, ProposalResult};
use raft_kv::{decode_command, encode_command, KvCommand, KvOp, KvResult, KvStateMachine};
use raft_testutil::Cluster;
use std::collections::BTreeMap;

fn main() {
    let mut cluster = DemoCluster::new(vec![1, 2, 3]);
    let first_leader = cluster.elect_leader();

    println!("leader elected: node {first_leader}");

    for value in 1..=5u64 {
        let result = cluster.put_to_current_leader("counter", value);
        print_kv_result(value, result);
    }

    println!("isolating leader node {first_leader}");
    cluster.raft.isolate(first_leader);

    let majority_node_ids = cluster
        .raft
        .node_ids()
        .filter(|node_id| *node_id != first_leader)
        .collect::<Vec<_>>();
    let second_leader = cluster
        .raft
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect a replacement leader");

    println!("replacement leader elected: node {second_leader}");

    for value in 6..=10u64 {
        let result = cluster.put_to_node(second_leader, "counter", value);
        print_kv_result(value, result);
    }

    println!("healing partition");
    cluster.raft.heal();
    cluster.raft.run_ticks(10);
    cluster.sync_state_machines();
    cluster.wait_for_applied_commands(10);

    for node_id in cluster.raft.node_ids() {
        let state_machine = cluster
            .state_machines
            .get(&node_id)
            .expect("node should have a KV state machine");
        let value = state_machine
            .get("counter")
            .map(bytes_to_u64)
            .expect("counter should exist");

        println!("node {node_id} has counter={value}");
    }
}

fn print_kv_result(value: u64, result: KvResult) {
    match result {
        KvResult::PreviousValue(Some(previous)) => {
            println!(
                "put counter={value}; previous value={}",
                bytes_to_u64(&previous)
            );
        }
        KvResult::PreviousValue(None) => {
            println!("put counter={value}; previous value=<none>");
        }
        other_result => {
            println!("put counter={value}; result: {other_result:?}");
        }
    }
}

fn bytes_to_u64(bytes: &[u8]) -> u64 {
    let mut value = [0u8; 8];
    value.copy_from_slice(bytes);

    u64::from_be_bytes(value)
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

    fn put_to_current_leader(&mut self, key: &str, value: u64) -> KvResult {
        let leader_id = self
            .raft
            .stable_leader()
            .expect("cluster should have one leader");

        self.put_to_node(leader_id, key, value)
    }

    fn put_to_node(&mut self, node_id: NodeId, key: &str, value: u64) -> KvResult {
        let request_id = self.clerk.next_request();
        let command = KvCommand {
            client_id: request_id.client_id,
            sequence: request_id.sequence,
            op: KvOp::Put {
                key: key.to_owned(),
                value: value.to_be_bytes().to_vec(),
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

    fn wait_for_applied_commands(&mut self, expected_command_count: usize) {
        assert!(
            self.raft
                .wait_for_committed_command_count(expected_command_count, 40),
            "raft did not apply expected command count"
        );
        self.sync_state_machines();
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
