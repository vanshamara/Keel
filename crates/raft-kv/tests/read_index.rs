mod support;

use raft_kv::{KvOp, KvResult};
use support::{RaftKvCluster, ReadIndexKvResult};

#[test]
fn read_index_get_returns_current_value_without_appending_to_log() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3]);
    let leader = cluster.elect_leader();

    assert_eq!(
        cluster.submit_next_to(
            leader,
            KvOp::Put {
                key: "city".to_owned(),
                value: b"seattle".to_vec(),
            },
        ),
        Ok(KvResult::PreviousValue(None))
    );
    cluster.wait_for_applied_commands(1);

    let command_count_before_read = cluster.raft.committed_commands(leader).len();
    let result = cluster.read_index_get_from(leader, "city", 501, 5);
    let command_count_after_read = cluster.raft.committed_commands(leader).len();

    assert_eq!(result, ReadIndexKvResult::Value(Some(b"seattle".to_vec())));
    assert_eq!(command_count_after_read, command_count_before_read);
}

#[test]
fn local_read_without_read_index_can_be_stale_after_leader_change() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3, 4, 5]);
    let old_leader = cluster.elect_leader();

    assert_eq!(
        cluster.submit_next_to(
            old_leader,
            KvOp::Put {
                key: "version".to_owned(),
                value: b"old".to_vec(),
            },
        ),
        Ok(KvResult::PreviousValue(None))
    );
    cluster.wait_for_applied_commands(1);

    cluster.isolate_node(old_leader);

    let majority_node_ids = cluster
        .node_ids()
        .into_iter()
        .filter(|node_id| *node_id != old_leader)
        .collect::<Vec<_>>();
    let new_leader = cluster
        .raft
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect a new leader");

    assert_eq!(
        cluster.submit_next_to(
            new_leader,
            KvOp::Put {
                key: "version".to_owned(),
                value: b"new".to_vec(),
            },
        ),
        Ok(KvResult::PreviousValue(Some(b"old".to_vec())))
    );
    cluster.sync_state_machines();

    assert_eq!(
        cluster.value_on_node(old_leader, "version"),
        Some(&b"old"[..])
    );
    assert_eq!(
        cluster.value_on_node(new_leader, "version"),
        Some(&b"new"[..])
    );
}

#[test]
fn partitioned_old_leader_refuses_stale_read_index_get() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3, 4, 5]);
    let old_leader = cluster.elect_leader();

    assert_eq!(
        cluster.submit_next_to(
            old_leader,
            KvOp::Put {
                key: "version".to_owned(),
                value: b"old".to_vec(),
            },
        ),
        Ok(KvResult::PreviousValue(None))
    );
    cluster.wait_for_applied_commands(1);

    cluster.isolate_node(old_leader);

    let majority_node_ids = cluster
        .node_ids()
        .into_iter()
        .filter(|node_id| *node_id != old_leader)
        .collect::<Vec<_>>();
    let new_leader = cluster
        .raft
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect a new leader");

    assert_eq!(
        cluster.submit_next_to(
            new_leader,
            KvOp::Put {
                key: "version".to_owned(),
                value: b"new".to_vec(),
            },
        ),
        Ok(KvResult::PreviousValue(Some(b"old".to_vec())))
    );
    cluster.sync_state_machines();

    let read_result = cluster.read_index_get_from(old_leader, "version", 601, 5);

    assert_eq!(read_result, ReadIndexKvResult::Timeout);

    cluster.heal();
    cluster.raft.run_ticks(10);
    cluster.sync_state_machines();

    cluster.assert_value_on_all_nodes("version", Some(b"new"));
}
