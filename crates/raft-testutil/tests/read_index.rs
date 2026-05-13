use raft_core::{ProposalResult, ReadIndexResult};
use raft_testutil::Cluster;

#[test]
fn read_index_completes_on_current_leader_after_quorum_heartbeat() {
    let mut cluster = Cluster::new(vec![1, 2, 3]);
    let leader = cluster.run_until_leader(20).expect("leader elected");

    assert!(matches!(
        cluster.propose_to(leader, b"first".to_vec(), 1),
        Some(ProposalResult::Committed { index: _ })
    ));
    assert!(cluster.wait_for_committed_command_count(1, 20));

    let expected_read_index = cluster
        .node(leader)
        .expect("leader should still exist")
        .commit_index();
    let result = cluster.request_read_index_to(leader, 101);

    assert_eq!(
        result,
        Some(ReadIndexResult::Ready {
            index: expected_read_index
        })
    );
    assert!(cluster
        .read_notifications()
        .iter()
        .any(|notification| notification.node_id == leader && notification.read_id == 101));
}

#[test]
fn follower_read_index_returns_not_leader_hint() {
    let mut cluster = Cluster::new(vec![1, 2, 3]);
    let leader = cluster.run_until_leader(20).expect("leader elected");
    let follower = cluster
        .node_ids()
        .find(|node_id| *node_id != leader)
        .expect("follower exists");

    let result = cluster.request_read_index_to(follower, 201);

    assert_eq!(
        result,
        Some(ReadIndexResult::NotLeader {
            leader_id: Some(leader)
        })
    );
}

#[test]
fn partitioned_old_leader_cannot_complete_read_index() {
    let mut cluster = Cluster::new(vec![1, 2, 3, 4, 5]);
    let old_leader = cluster.run_until_leader(30).expect("leader elected");

    assert!(matches!(
        cluster.propose_to(old_leader, b"before".to_vec(), 1),
        Some(ProposalResult::Committed { index: _ })
    ));
    assert!(cluster.wait_for_committed_command_count(1, 30));

    cluster.isolate(old_leader);

    let majority_node_ids = cluster
        .node_ids()
        .filter(|node_id| *node_id != old_leader)
        .collect::<Vec<_>>();
    let new_leader = cluster
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect a new leader");

    assert!(matches!(
        cluster.propose_to(new_leader, b"after".to_vec(), 2),
        Some(ProposalResult::Committed { index: _ })
    ));

    cluster
        .submit_read_index_to(old_leader, 301)
        .expect("old leader still exists");
    cluster.run_ticks(10);

    assert_ne!(
        cluster.read_index_result(301),
        Some(ReadIndexResult::Ready { index: 0 })
    );
    assert!(
        !matches!(
            cluster.read_index_result(301),
            Some(ReadIndexResult::Ready { index: _ })
        ),
        "isolated old leader must not complete a ReadIndex request"
    );

    cluster.heal();
    cluster.run_ticks(10);

    assert!(matches!(
        cluster.read_index_result(301),
        Some(ReadIndexResult::NotLeader { leader_id: _ })
    ));
}
