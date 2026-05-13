#![allow(dead_code)]

use raft_client::Clerk;
use raft_core::{EntryKind, LogIndex, NodeId, ProposalResult, ReadIndexResult};
use raft_kv::{decode_command, encode_command, KvCommand, KvError, KvOp, KvResult, KvStateMachine};
use raft_testutil::Cluster;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadIndexKvResult {
    Value(Option<Vec<u8>>),
    NotLeader { leader_id: Option<NodeId> },
    Timeout,
}

pub struct RaftKvCluster {
    pub raft: Cluster,
    state_machines: BTreeMap<NodeId, KvStateMachine>,
    applied_offsets: BTreeMap<NodeId, usize>,
    results: BTreeMap<(NodeId, LogIndex), Result<KvResult, KvError>>,
    clerks: BTreeMap<u64, Clerk>,
    next_proposal_id: u64,
}

impl RaftKvCluster {
    pub fn new(node_ids: Vec<NodeId>) -> Self {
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
            clerks: BTreeMap::new(),
            next_proposal_id: 1,
        }
    }

    pub fn elect_leader(&mut self) -> NodeId {
        self.raft
            .run_until_leader(20)
            .expect("cluster should elect one leader")
    }

    pub fn node_ids(&self) -> Vec<NodeId> {
        self.raft.node_ids().collect()
    }

    pub fn submit_next(&mut self, op: KvOp) -> Result<KvResult, KvError> {
        let leader_id = self
            .raft
            .stable_leader()
            .expect("cluster should have one leader");

        self.submit_next_to(leader_id, op)
    }

    pub fn submit_next_to(&mut self, node_id: NodeId, op: KvOp) -> Result<KvResult, KvError> {
        self.submit_next_for_client_to(1, node_id, op)
    }

    pub fn submit_next_for_client(
        &mut self,
        client_id: u64,
        op: KvOp,
    ) -> Result<KvResult, KvError> {
        let leader_id = self
            .raft
            .stable_leader()
            .expect("cluster should have one leader");

        self.submit_next_for_client_to(client_id, leader_id, op)
    }

    pub fn submit_next_for_client_to(
        &mut self,
        client_id: u64,
        node_id: NodeId,
        op: KvOp,
    ) -> Result<KvResult, KvError> {
        let request_id = self
            .clerks
            .entry(client_id)
            .or_insert_with(|| Clerk::new(client_id))
            .next_request();
        let command = KvCommand {
            client_id: request_id.client_id,
            sequence: request_id.sequence,
            op,
        };

        self.submit_command_to(node_id, command)
    }

    pub fn submit_command(&mut self, command: KvCommand) -> Result<KvResult, KvError> {
        let leader_id = self
            .raft
            .stable_leader()
            .expect("cluster should have one leader");

        self.submit_command_to(leader_id, command)
    }

    pub fn submit_command_to(
        &mut self,
        node_id: NodeId,
        command: KvCommand,
    ) -> Result<KvResult, KvError> {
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
            None => {
                panic!("proposal did not commit");
            }
        };

        self.sync_state_machines();
        self.result_at(committed_index)
    }

    pub fn read_index_get_from(
        &mut self,
        node_id: NodeId,
        key: &str,
        read_id: u64,
        max_ticks: usize,
    ) -> ReadIndexKvResult {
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

        ReadIndexKvResult::Timeout
    }

    pub fn sync_state_machines(&mut self) {
        let node_ids = self.node_ids();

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
                let result = state_machine.apply(command);
                self.results.insert((node_id, entry.index), result);
            }

            self.applied_offsets.insert(node_id, applied_entries.len());
        }
    }

    pub fn wait_for_applied_commands(&mut self, expected_command_count: usize) {
        assert!(
            self.raft
                .wait_for_committed_command_count(expected_command_count, 40),
            "raft did not apply expected command count"
        );
        self.sync_state_machines();
    }

    pub fn isolate_node(&mut self, node_id: NodeId) {
        self.raft.isolate(node_id);
    }

    pub fn heal(&mut self) {
        self.raft.heal();
    }

    pub fn value_on_node(&self, node_id: NodeId, key: &str) -> Option<&[u8]> {
        self.state_machines
            .get(&node_id)
            .expect("node should have a KV state machine")
            .get(key)
    }

    pub fn assert_value_on_all_nodes(&self, key: &str, expected: Option<&[u8]>) {
        for (node_id, state_machine) in &self.state_machines {
            assert_eq!(
                state_machine.get(key),
                expected,
                "node {node_id} has unexpected value for key {key}"
            );
        }
    }

    fn read_from_index_result(
        &self,
        node_id: NodeId,
        key: &str,
        result: ReadIndexResult,
    ) -> ReadIndexKvResult {
        match result {
            ReadIndexResult::Ready { index } => {
                let node = self.raft.node(node_id).expect("node should exist");
                assert!(
                    node.last_applied() >= index,
                    "ReadIndex completed before local state machine caught up"
                );

                ReadIndexKvResult::Value(
                    self.value_on_node(node_id, key).map(|value| value.to_vec()),
                )
            }
            ReadIndexResult::NotLeader { leader_id } => ReadIndexKvResult::NotLeader { leader_id },
        }
    }

    fn result_at(&self, log_index: LogIndex) -> Result<KvResult, KvError> {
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
