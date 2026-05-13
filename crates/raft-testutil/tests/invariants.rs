use raft_core::ProposalResult;
use raft_testutil::Cluster;

#[test]
fn simulator_invariants_hold_across_progress_and_partition_recovery() {
    let mut cluster = Cluster::new(vec![1, 2, 3, 4, 5]);
    let old_leader_id = cluster
        .run_until_leader(30)
        .expect("cluster should elect one leader");

    for proposal_id in 1..=5 {
        let result = cluster.propose(vec![proposal_id as u8], proposal_id);

        assert!(matches!(
            result,
            Some(ProposalResult::Committed { index: _ })
        ));
    }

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
    assert!(cluster.wait_for_committed_command_count(5, 20));

    cluster.assert_at_most_one_leader_per_term();
    cluster.assert_terms_never_go_backward();
    cluster.assert_log_matching_property();
    cluster.assert_committed_logs_converge();
}
