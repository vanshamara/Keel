mod support;

use raft_kv::{KvCommand, KvOp, KvResult};
use support::RaftKvCluster;

#[test]
fn snapshot_preserves_dedup_table_after_compaction() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3]);
    cluster.elect_leader();

    let command = KvCommand {
        client_id: 77,
        sequence: 1,
        op: KvOp::Put {
            key: "counter".to_string(),
            value: value_bytes(1),
        },
    };

    let first_result = cluster
        .submit_command(command.clone())
        .expect("first command should apply");
    assert_eq!(first_result, KvResult::PreviousValue(None));

    cluster.compact_leader_at_commit();

    let duplicate_result = cluster
        .submit_command(command)
        .expect("duplicate command should return cached result");

    assert_eq!(duplicate_result, KvResult::PreviousValue(None));
    cluster.assert_value_on_all_nodes("counter", Some(&value_bytes(1)));
}

#[test]
fn lagging_follower_catches_up_from_snapshot_and_log_suffix() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3]);
    let leader = cluster.elect_leader();
    let lagging_node = cluster
        .node_ids()
        .into_iter()
        .find(|node_id| *node_id != leader)
        .expect("cluster should have a follower");

    cluster.isolate_node(lagging_node);

    for value in 1..=5 {
        put_counter(&mut cluster, value);
    }

    let snapshot_index = cluster.compact_node_at_commit(leader);
    assert!(snapshot_index >= 6);

    for value in 6..=8 {
        put_counter(&mut cluster, value);
    }

    cluster.heal();
    wait_for_counter_value(&mut cluster, lagging_node, 8);

    cluster.assert_value_on_all_nodes("counter", Some(&value_bytes(8)));
    assert!(
        cluster
            .raft
            .node(lagging_node)
            .expect("lagging node should exist")
            .snapshot()
            .is_some(),
        "lagging node should install a snapshot"
    );
    assert!(
        cluster.installed_snapshot_count(lagging_node) > 0,
        "KV state machine should restore from an installed snapshot"
    );
}

fn put_counter(cluster: &mut RaftKvCluster, value: u64) {
    let result = cluster
        .submit_next(KvOp::Put {
            key: "counter".to_string(),
            value: value_bytes(value),
        })
        .expect("put should apply");

    assert!(matches!(result, KvResult::PreviousValue(_)));
}

fn wait_for_counter_value(cluster: &mut RaftKvCluster, node_id: u64, expected: u64) {
    for _ in 0..40 {
        cluster.raft.tick_all();
        cluster.raft.deliver_all();
        cluster.sync_state_machines();

        if cluster.value_on_node(node_id, "counter") == Some(&value_bytes(expected)) {
            return;
        }
    }

    panic!("node {node_id} did not catch up to counter={expected}");
}

fn value_bytes(value: u64) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}
