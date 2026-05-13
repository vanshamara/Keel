mod support;

use raft_kv::{KvCommand, KvOp, KvResult};
use support::RaftKvCluster;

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
