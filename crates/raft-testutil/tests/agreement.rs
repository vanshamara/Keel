use raft_core::ProposalResult;
use raft_testutil::Cluster;

#[test]
fn basic_agreement_replicates_one_hundred_commands() {
    let mut cluster = Cluster::new(vec![1, 2, 3]);
    cluster
        .run_until_leader(20)
        .expect("cluster should elect one leader");

    for proposal_id in 1..=100 {
        let result = cluster.propose(vec![proposal_id as u8], proposal_id);

        assert!(matches!(
            result,
            Some(ProposalResult::Committed { index: _ })
        ));
    }

    assert!(cluster.wait_for_committed_command_count(100, 20));
    assert!(cluster.all_committed_commands_equal());

    cluster.assert_at_most_one_leader_per_term();
    cluster.assert_terms_never_go_backward();
    cluster.assert_log_matching_property();
    cluster.assert_committed_logs_converge();
}
