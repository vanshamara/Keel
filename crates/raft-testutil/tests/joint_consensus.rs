use raft_core::{Configuration, ProposalResult};
use raft_testutil::Cluster;

/// Joint consensus splits the cluster into two voter sets (C_old and C_new).
/// A candidate may only win an election if it secures a majority in **both**
/// sets. The simulator should refuse to produce a leader when a partition
/// makes that impossible.
#[test]
fn joint_consensus_blocks_election_when_only_one_voter_set_has_majority() {
    // C_old = {1, 2, 3}, C_new = {3, 4, 5}. Node 3 is the only overlap.
    let configuration = Configuration::joint([3, 4, 5], [1, 2, 3], []);
    let mut cluster = Cluster::new_with_configuration(configuration);

    // Partition {1, 2} from {3, 4, 5}.
    //   Left  : C_old reachable = {1, 2} (majority), C_new reachable = {} (none).
    //   Right : C_old reachable = {3} (no majority), C_new reachable = {3, 4, 5} (full).
    // Neither side satisfies the joint quorum, so no leader can be elected.
    cluster.partition(&[1, 2], &[3, 4, 5]);

    let leader = cluster.run_until_leader(40);
    assert!(
        leader.is_none(),
        "joint quorum split by partition should keep the cluster leaderless, got {leader:?}"
    );
}

/// Same joint configuration as above, but without a partition: a single
/// leader is reachable because some voter can assemble both quorums.
#[test]
fn joint_consensus_elects_when_both_voter_sets_have_majority() {
    let configuration = Configuration::joint([3, 4, 5], [1, 2, 3], []);
    let mut cluster = Cluster::new_with_configuration(configuration);

    let leader = cluster.run_until_leader(40);
    assert!(
        leader.is_some(),
        "joint config without partition should elect a leader"
    );

    cluster.assert_at_most_one_leader_per_term();
    cluster.assert_terms_never_go_backward();
}

/// Commit advance in joint consensus requires both voter sets to ack. After a
/// partition splits the joint quorum, a proposal must not commit; once
/// healed, the same proposal should commit.
#[test]
fn joint_consensus_blocks_commit_when_only_one_voter_set_has_majority() {
    let configuration = Configuration::joint([3, 4, 5], [1, 2, 3], []);
    let mut cluster = Cluster::new_with_configuration(configuration);

    cluster
        .run_until_leader(40)
        .expect("joint cluster should elect first");

    // Baseline: the joint cluster commits a proposal when both sets are reachable.
    let baseline = cluster.propose(b"baseline".to_vec(), 1);
    assert!(
        matches!(baseline, Some(ProposalResult::Committed { .. })),
        "baseline propose should commit in healthy joint cluster: got {baseline:?}"
    );

    // Partition {1, 2, 3} from {4, 5}.
    //   Side A: C_old = {1,2,3} full, C_new = {3} (1/3 — no majority).
    //   Side B: C_old = {} (none),   C_new = {4,5} (2/3 — majority, but no C_old).
    // No side has both quorums, so a new proposal must not commit.
    cluster.partition(&[1, 2, 3], &[4, 5]);

    let blocked = cluster.propose(b"blocked".to_vec(), 2);
    assert!(
        !matches!(blocked, Some(ProposalResult::Committed { .. })),
        "proposal must not commit while joint quorum is split: got {blocked:?}"
    );

    // Heal and let the proposal flush through. The same proposal id must now
    // appear as Committed.
    cluster.heal();
    for _ in 0..60 {
        cluster.tick_all();
        cluster.deliver_all();
        if matches!(
            cluster.proposal_result(2),
            Some(ProposalResult::Committed { .. })
        ) {
            return;
        }
    }
    panic!(
        "proposal 2 should commit once both voter sets are reachable again: got {:?}",
        cluster.proposal_result(2)
    );
}

/// Learners replicate the log but do not count toward voting or commit
/// quorums. A learner should receive and apply committed entries; the cluster
/// should remain available even if every learner is partitioned away.
#[test]
fn learner_replicates_committed_entries_but_does_not_count_for_quorum() {
    // Voters {1, 2, 3} plus learner 4.
    let configuration = Configuration::single_with_learners([1, 2, 3], [4]);
    let mut cluster = Cluster::new_with_configuration(configuration);

    let leader = cluster
        .run_until_leader(40)
        .expect("3-voter cluster should elect normally with a learner attached");
    assert!(
        [1, 2, 3].contains(&leader),
        "learner must never become leader: got {leader}"
    );

    let result = cluster.propose(b"replicated".to_vec(), 1);
    assert!(matches!(result, Some(ProposalResult::Committed { .. })));
    assert!(cluster.wait_for_committed_command_count(1, 20));

    // The learner must have applied the same committed command.
    let learner_commands = cluster.committed_commands(4);
    assert_eq!(
        learner_commands,
        vec![b"replicated".to_vec()],
        "learner should apply committed entries via replication"
    );

    // Partitioning only the learner away must not break voting or commit:
    // the voter set is still fully connected.
    cluster.isolate(4);
    let after_partition = cluster.propose(b"still-working".to_vec(), 2);
    assert!(
        matches!(after_partition, Some(ProposalResult::Committed { .. })),
        "isolating the learner must not block commits: got {after_partition:?}"
    );
}
