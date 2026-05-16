use raft_core::ProposalResult;
use raft_testutil::Cluster;

#[test]
fn seeded_reordered_delivery_is_replayable() {
    let first_outcome = run_seeded_election_outcome(42);
    let second_outcome = run_seeded_election_outcome(42);

    assert_eq!(first_outcome, second_outcome);
}

#[test]
fn randomized_five_node_elections_with_reordered_delivery() {
    for seed in 1..=25 {
        let mut cluster = Cluster::new_seeded(vec![1, 2, 3, 4, 5], seed);

        let leader_id = cluster
            .run_until_leader_reordered(60)
            .unwrap_or_else(|| panic!("seed {seed} did not elect a leader"));

        assert_eq!(cluster.leader_ids(), vec![leader_id]);
        cluster.assert_step_invariants();
    }
}

#[test]
fn randomized_five_node_agreement_with_reordering_and_drops() {
    for seed in 1..=10 {
        let mut cluster = Cluster::new_seeded(vec![1, 2, 3, 4, 5], seed);

        cluster
            .run_until_leader_reordered(60)
            .unwrap_or_else(|| panic!("seed {seed} did not elect a leader"));

        for proposal_id in 1_u64..=20 {
            if proposal_id.is_multiple_of(4) {
                cluster.tick_all();
                cluster.drop_random_message();
                cluster.deliver_all_reordered();
            }

            if proposal_id.is_multiple_of(5) {
                cluster.reorder_next_message_to_back();
            }

            let payload = format!("seed-{seed}-proposal-{proposal_id}").into_bytes();
            let result = cluster.propose_reordered(payload, proposal_id);

            assert!(
                matches!(result, Some(ProposalResult::Committed { index: _ })),
                "seed {seed} proposal {proposal_id} did not commit: {result:?}"
            );

            cluster.assert_step_invariants();
        }

        assert!(cluster.wait_for_committed_command_count_reordered(20, 40));
        assert!(cluster.all_committed_commands_equal());
        cluster.assert_committed_logs_converge();
    }
}

#[test]
fn dropping_queued_link_messages_does_not_break_later_agreement() {
    let mut cluster = Cluster::new_seeded(vec![1, 2, 3, 4, 5], 99);
    let leader_id = cluster
        .run_until_leader_reordered(60)
        .expect("cluster should elect a leader");
    let follower_id = cluster
        .node_ids()
        .find(|node_id| *node_id != leader_id)
        .expect("cluster should have a follower");

    cluster.tick_all();
    cluster.tick_all();
    let dropped_count = cluster.drop_messages_between(leader_id, follower_id);
    assert!(dropped_count > 0);

    cluster.deliver_all_reordered();

    for proposal_id in 1..=10 {
        let result = cluster.propose_reordered(vec![proposal_id as u8], proposal_id);

        assert!(matches!(
            result,
            Some(ProposalResult::Committed { index: _ })
        ));
    }

    assert!(cluster.wait_for_committed_command_count_reordered(10, 40));
    assert!(cluster.all_committed_commands_equal());
    cluster.assert_step_invariants();
    cluster.assert_committed_logs_converge();
}

fn run_seeded_election_outcome(seed: u64) -> (Option<u64>, Vec<(u64, u64)>) {
    let mut cluster = Cluster::new_seeded(vec![1, 2, 3, 4, 5], seed);
    let leader_id = cluster.run_until_leader_reordered(60);
    let terms = cluster.current_terms().into_iter().collect::<Vec<_>>();

    (leader_id, terms)
}
