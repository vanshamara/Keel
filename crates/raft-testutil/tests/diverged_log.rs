use raft_core::ProposalResult;
use raft_testutil::Cluster;

#[test]
fn diverged_uncommitted_log_is_overwritten_after_partition_heals() {
    let mut cluster = Cluster::new(vec![1, 2, 3, 4, 5]);
    let old_leader_id = cluster
        .run_until_leader(30)
        .expect("cluster should elect one leader");
    let majority_node_ids = cluster
        .node_ids()
        .filter(|node_id| *node_id != old_leader_id)
        .collect::<Vec<_>>();

    for proposal_id in 1..=3 {
        let result = cluster.propose(vec![proposal_id as u8], proposal_id);

        assert!(matches!(
            result,
            Some(ProposalResult::Committed { index: _ })
        ));
    }

    cluster.isolate(old_leader_id);

    let stale_result = cluster.propose_to(old_leader_id, b"stale-uncommitted".to_vec(), 100);
    assert!(stale_result.is_none());

    let new_leader_id = cluster
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect one leader");
    let fresh_result = cluster.propose_to(new_leader_id, b"fresh-committed".to_vec(), 101);
    assert!(matches!(
        fresh_result,
        Some(ProposalResult::Committed { index: _ })
    ));

    cluster.heal();
    cluster.run_ticks(20);

    assert!(cluster.wait_for_committed_command_count(4, 20));

    let old_leader_commands = cluster.committed_commands(old_leader_id);
    assert!(old_leader_commands.contains(&b"fresh-committed".to_vec()));
    assert!(!old_leader_commands.contains(&b"stale-uncommitted".to_vec()));
    assert!(cluster.all_committed_commands_equal());

    cluster.assert_at_most_one_leader_per_term();
    cluster.assert_terms_never_go_backward();
    cluster.assert_log_matching_property();
    cluster.assert_committed_logs_converge();
}
