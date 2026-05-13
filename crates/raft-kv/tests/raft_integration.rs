use raft_client::Clerk;
use raft_core::{EntryKind, LogIndex, NodeId, ProposalResult};
use raft_kv::{decode_command, encode_command, KvCommand, KvError, KvOp, KvResult, KvStateMachine};
use raft_testutil::Cluster;
use std::collections::BTreeMap;

#[test]
fn single_client_put_then_get_goes_through_raft() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3]);
    cluster.elect_leader();

    let put_result = cluster.submit_next(KvOp::Put {
        key: "city".to_owned(),
        value: b"seattle".to_vec(),
    });
    let get_result = cluster.submit_next(KvOp::Get {
        key: "city".to_owned(),
    });

    assert_eq!(put_result, Ok(KvResult::PreviousValue(None)));
    assert_eq!(get_result, Ok(KvResult::Value(Some(b"seattle".to_vec()))));
    cluster.assert_value_on_all_nodes("city", Some(b"seattle"));
}

#[test]
fn one_thousand_puts_replicate_through_raft() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3]);
    cluster.elect_leader();

    for value in 1..=1_000u64 {
        let put_result = cluster.submit_next(KvOp::Put {
            key: "counter".to_owned(),
            value: value.to_be_bytes().to_vec(),
        });

        assert!(matches!(put_result, Ok(KvResult::PreviousValue(_))));
    }

    cluster.wait_for_applied_commands(1_000);
    cluster.assert_value_on_all_nodes("counter", Some(&1_000u64.to_be_bytes()));
}

#[test]
fn duplicate_client_sequence_returns_cached_result_through_raft() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3]);
    cluster.elect_leader();

    let first_command = KvCommand {
        client_id: 7,
        sequence: 1,
        op: KvOp::Put {
            key: "idempotent".to_owned(),
            value: b"first".to_vec(),
        },
    };
    let duplicate_command = KvCommand {
        client_id: 7,
        sequence: 1,
        op: KvOp::Put {
            key: "idempotent".to_owned(),
            value: b"second".to_vec(),
        },
    };

    let first_result = cluster.submit_command(first_command);
    let duplicate_result = cluster.submit_command(duplicate_command);

    assert_eq!(first_result, Ok(KvResult::PreviousValue(None)));
    assert_eq!(duplicate_result, Ok(KvResult::PreviousValue(None)));
    cluster.assert_value_on_all_nodes("idempotent", Some(b"first"));
}

#[test]
fn compare_and_swap_succeeds_and_fails_through_raft() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3]);
    cluster.elect_leader();

    let initial_put = cluster.submit_next(KvOp::Put {
        key: "lock".to_owned(),
        value: b"free".to_vec(),
    });
    let successful_cas = cluster.submit_next(KvOp::CompareAndSwap {
        key: "lock".to_owned(),
        expected: Some(b"free".to_vec()),
        value: b"held".to_vec(),
    });
    let failed_cas = cluster.submit_next(KvOp::CompareAndSwap {
        key: "lock".to_owned(),
        expected: Some(b"free".to_vec()),
        value: b"stolen".to_vec(),
    });

    assert_eq!(initial_put, Ok(KvResult::PreviousValue(None)));
    assert_eq!(
        successful_cas,
        Ok(KvResult::CompareAndSwap {
            applied: true,
            previous: Some(b"free".to_vec())
        })
    );
    assert_eq!(
        failed_cas,
        Ok(KvResult::CompareAndSwap {
            applied: false,
            previous: Some(b"held".to_vec())
        })
    );
    cluster.assert_value_on_all_nodes("lock", Some(b"held"));
}

#[test]
fn leader_change_does_not_lose_committed_kv_writes() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3]);
    let first_leader = cluster.elect_leader();

    for value in 1..=5u64 {
        let result = cluster.submit_next(KvOp::Put {
            key: "progress".to_owned(),
            value: value.to_be_bytes().to_vec(),
        });

        assert!(matches!(result, Ok(KvResult::PreviousValue(_))));
    }

    cluster.isolate_node(first_leader);

    let majority_node_ids = cluster
        .node_ids()
        .into_iter()
        .filter(|node_id| *node_id != first_leader)
        .collect::<Vec<_>>();
    let second_leader = cluster
        .raft
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect a new leader");

    for value in 6..=10u64 {
        let result = cluster.submit_next_to(
            second_leader,
            KvOp::Put {
                key: "progress".to_owned(),
                value: value.to_be_bytes().to_vec(),
            },
        );

        assert!(matches!(result, Ok(KvResult::PreviousValue(_))));
    }

    cluster.heal();
    cluster.raft.run_ticks(10);
    cluster.sync_state_machines();
    cluster.wait_for_applied_commands(10);

    cluster.assert_value_on_all_nodes("progress", Some(&10u64.to_be_bytes()));
}

#[test]
fn mixed_multi_client_workload_survives_leader_change() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3, 4, 5]);
    let first_leader = cluster.elect_leader();

    assert_eq!(
        cluster.submit_next_for_client(
            10,
            KvOp::Put {
                key: "user:1".to_owned(),
                value: b"alice".to_vec(),
            },
        ),
        Ok(KvResult::PreviousValue(None))
    );
    assert_eq!(
        cluster.submit_next_for_client(
            20,
            KvOp::Put {
                key: "user:2".to_owned(),
                value: b"bob".to_vec(),
            },
        ),
        Ok(KvResult::PreviousValue(None))
    );
    assert_eq!(
        cluster.submit_next_for_client(
            30,
            KvOp::Get {
                key: "user:1".to_owned(),
            },
        ),
        Ok(KvResult::Value(Some(b"alice".to_vec())))
    );
    assert_eq!(
        cluster.submit_next_for_client(
            10,
            KvOp::CompareAndSwap {
                key: "user:1".to_owned(),
                expected: Some(b"alice".to_vec()),
                value: b"alicia".to_vec(),
            },
        ),
        Ok(KvResult::CompareAndSwap {
            applied: true,
            previous: Some(b"alice".to_vec())
        })
    );
    assert_eq!(
        cluster.submit_next_for_client(
            20,
            KvOp::Delete {
                key: "user:2".to_owned(),
            },
        ),
        Ok(KvResult::PreviousValue(Some(b"bob".to_vec())))
    );

    cluster.isolate_node(first_leader);

    let majority_node_ids = cluster
        .node_ids()
        .into_iter()
        .filter(|node_id| *node_id != first_leader)
        .collect::<Vec<_>>();
    let second_leader = cluster
        .raft
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect a new leader");

    assert_eq!(
        cluster.submit_next_for_client_to(
            30,
            second_leader,
            KvOp::Get {
                key: "user:2".to_owned(),
            },
        ),
        Ok(KvResult::Value(None))
    );
    assert_eq!(
        cluster.submit_next_for_client_to(
            40,
            second_leader,
            KvOp::Put {
                key: "user:3".to_owned(),
                value: b"carol".to_vec(),
            },
        ),
        Ok(KvResult::PreviousValue(None))
    );
    assert_eq!(
        cluster.submit_next_for_client_to(
            10,
            second_leader,
            KvOp::CompareAndSwap {
                key: "user:1".to_owned(),
                expected: Some(b"alice".to_vec()),
                value: b"bad".to_vec(),
            },
        ),
        Ok(KvResult::CompareAndSwap {
            applied: false,
            previous: Some(b"alicia".to_vec())
        })
    );
    assert_eq!(
        cluster.submit_next_for_client_to(
            20,
            second_leader,
            KvOp::Put {
                key: "user:2".to_owned(),
                value: b"bobby".to_vec(),
            },
        ),
        Ok(KvResult::PreviousValue(None))
    );

    cluster.heal();
    cluster.raft.run_ticks(10);
    cluster.sync_state_machines();
    cluster.wait_for_applied_commands(9);

    cluster.assert_value_on_all_nodes("user:1", Some(b"alicia"));
    cluster.assert_value_on_all_nodes("user:2", Some(b"bobby"));
    cluster.assert_value_on_all_nodes("user:3", Some(b"carol"));
}

struct RaftKvCluster {
    raft: Cluster,
    state_machines: BTreeMap<NodeId, KvStateMachine>,
    applied_offsets: BTreeMap<NodeId, usize>,
    results: BTreeMap<(NodeId, LogIndex), Result<KvResult, KvError>>,
    clerks: BTreeMap<u64, Clerk>,
    next_proposal_id: u64,
}

impl RaftKvCluster {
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
            clerks: BTreeMap::new(),
            next_proposal_id: 1,
        }
    }

    fn elect_leader(&mut self) -> NodeId {
        self.raft
            .run_until_leader(20)
            .expect("cluster should elect one leader")
    }

    fn node_ids(&self) -> Vec<NodeId> {
        self.raft.node_ids().collect()
    }

    fn submit_next(&mut self, op: KvOp) -> Result<KvResult, KvError> {
        let leader_id = self
            .raft
            .stable_leader()
            .expect("cluster should have one leader");

        self.submit_next_to(leader_id, op)
    }

    fn submit_next_to(&mut self, node_id: NodeId, op: KvOp) -> Result<KvResult, KvError> {
        self.submit_next_for_client_to(1, node_id, op)
    }

    fn submit_next_for_client(&mut self, client_id: u64, op: KvOp) -> Result<KvResult, KvError> {
        let leader_id = self
            .raft
            .stable_leader()
            .expect("cluster should have one leader");

        self.submit_next_for_client_to(client_id, leader_id, op)
    }

    fn submit_next_for_client_to(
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

    fn submit_command(&mut self, command: KvCommand) -> Result<KvResult, KvError> {
        let leader_id = self
            .raft
            .stable_leader()
            .expect("cluster should have one leader");

        self.submit_command_to(leader_id, command)
    }

    fn submit_command_to(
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

    fn sync_state_machines(&mut self) {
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

    fn wait_for_applied_commands(&mut self, expected_command_count: usize) {
        assert!(
            self.raft
                .wait_for_committed_command_count(expected_command_count, 40),
            "raft did not apply expected command count"
        );
        self.sync_state_machines();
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

    fn isolate_node(&mut self, node_id: NodeId) {
        self.raft.isolate(node_id);
    }

    fn heal(&mut self) {
        self.raft.heal();
    }

    fn assert_value_on_all_nodes(&self, key: &str, expected: Option<&[u8]>) {
        for (node_id, state_machine) in &self.state_machines {
            assert_eq!(
                state_machine.get(key),
                expected,
                "node {node_id} has unexpected value for key {key}"
            );
        }
    }
}
