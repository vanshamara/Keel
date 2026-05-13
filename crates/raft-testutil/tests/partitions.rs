use raft_core::{ProposalResult, Role};
use raft_testutil::Cluster;

#[test]
fn partitioned_majority_elects_new_leader() {
    let mut cluster = Cluster::new(vec![1, 2, 3, 4, 5]);
    let old_leader_id = cluster
        .run_until_leader(30)
        .expect("cluster should elect one leader");
    let majority_node_ids = cluster
        .node_ids()
        .filter(|node_id| *node_id != old_leader_id)
        .collect::<Vec<_>>();

    cluster.isolate(old_leader_id);

    let new_leader_id = cluster
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect one leader");

    assert_ne!(old_leader_id, new_leader_id);
    assert_eq!(
        cluster.leader_ids_among(&majority_node_ids),
        vec![new_leader_id]
    );

    let old_leader_result = cluster.propose_to(old_leader_id, b"minority-write".to_vec(), 99);
    assert!(old_leader_result.is_none());

    let majority_result = cluster.propose_to(new_leader_id, b"majority-write".to_vec(), 100);
    assert!(matches!(
        majority_result,
        Some(ProposalResult::Committed { index: _ })
    ));

    cluster.assert_at_most_one_leader_per_term();
    cluster.assert_terms_never_go_backward();
    cluster.assert_log_matching_property();
}

#[test]
fn healed_partition_makes_old_leader_step_down() {
    let mut cluster = Cluster::new(vec![1, 2, 3, 4, 5]);
    let old_leader_id = cluster
        .run_until_leader(30)
        .expect("cluster should elect one leader");
    let majority_node_ids = cluster
        .node_ids()
        .filter(|node_id| *node_id != old_leader_id)
        .collect::<Vec<_>>();

    cluster.isolate(old_leader_id);
    let new_leader_id = cluster
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect one leader");

    cluster.heal();
    cluster.run_ticks(10);

    assert_eq!(cluster.leader_ids(), vec![new_leader_id]);
    assert_ne!(
        cluster
            .node(old_leader_id)
            .expect("old leader exists")
            .role(),
        Role::Leader
    );

    cluster.assert_at_most_one_leader_per_term();
    cluster.assert_terms_never_go_backward();
    cluster.assert_log_matching_property();
}
