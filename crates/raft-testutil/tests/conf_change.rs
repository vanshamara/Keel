use raft_core::{ConfChangeRejection, ConfChangeSpec, Configuration, ProposalResult};
use raft_testutil::Cluster;

/// Helper: bootstrap a cluster with `physical` running, starting from the
/// initial configuration `bootstrap`. Wait for a leader to settle.
fn cluster_with_leader(physical: Vec<u64>, bootstrap: Configuration) -> (Cluster, u64) {
    let mut cluster = Cluster::new_with_physical_nodes_and_configuration(physical, bootstrap);
    let leader = cluster
        .run_until_leader(60)
        .expect("cluster should elect a leader during bootstrap");
    (cluster, leader)
}

/// AddLearner is a learner-only change: voter set is unchanged so Raft must
/// commit it as a single log entry (no joint phase). The new learner
/// replicates committed entries but cannot vote.
#[test]
fn add_learner_commits_in_one_log_entry_and_replicates_to_the_new_node() {
    let (mut cluster, _leader) =
        cluster_with_leader(vec![1, 2, 3, 4], Configuration::single([1, 2, 3]));

    let result = cluster.propose_conf_change(
        ConfChangeSpec::AddLearner {
            id: 4,
            address: "test://node-4".to_owned(),
        },
        1,
    );
    assert!(
        matches!(result, Some(ProposalResult::Committed { .. })),
        "AddLearner should commit: got {result:?}"
    );

    // Every node — including the new learner — must observe the new
    // configuration with 4 as a learner.
    for node_id in [1, 2, 3, 4] {
        let configuration = cluster.node(node_id).unwrap().configuration();
        assert!(
            !configuration.is_joint(),
            "AddLearner must not produce a joint configuration"
        );
        assert!(
            configuration.is_learner(4),
            "node {node_id} did not adopt learner"
        );
        assert!(
            !configuration.is_voter(4),
            "node {node_id} treats the new learner as a voter"
        );
    }

    // A regular KV-style proposal must commit and apply on the learner too:
    // the learner is a replication target even though it does not vote.
    let command_result = cluster.propose(b"after-add-learner".to_vec(), 2);
    assert!(matches!(
        command_result,
        Some(ProposalResult::Committed { .. })
    ));
    assert!(cluster.wait_for_committed_command_count(1, 20));
    assert_eq!(
        cluster.committed_commands(4),
        vec![b"after-add-learner".to_vec()],
        "learner should apply committed Command entries"
    );
}

/// Promoting a learner changes the voter set, so the change must transition
/// through joint consensus and arrive at single({1,2,3,4}).
#[test]
fn promote_learner_transitions_through_joint_and_lands_in_single_config() {
    let (mut cluster, _leader) = cluster_with_leader(
        vec![1, 2, 3, 4],
        Configuration::single_with_learners([1, 2, 3], [4]),
    );

    let result = cluster.propose_conf_change(ConfChangeSpec::Promote { id: 4 }, 1);
    assert!(
        matches!(result, Some(ProposalResult::Committed { .. })),
        "Promote should commit at the joint entry: got {result:?}"
    );

    // The auto-proposed final C_new entry needs another delivery cycle to
    // commit and propagate. Drive the simulator forward until every node has
    // exited joint state.
    for _ in 0..60 {
        cluster.tick_all();
        cluster.deliver_all();
        let all_single = [1u64, 2, 3, 4]
            .iter()
            .all(|id| !cluster.node(*id).unwrap().configuration().is_joint());
        if all_single {
            break;
        }
    }

    for node_id in [1, 2, 3, 4] {
        let configuration = cluster.node(node_id).unwrap().configuration();
        assert!(
            !configuration.is_joint(),
            "node {node_id} stuck in joint after Promote"
        );
        assert!(
            configuration.is_voter(4),
            "node {node_id} did not promote learner 4"
        );
        assert!(
            !configuration.is_learner(4),
            "node {node_id} kept promoted node in learner set"
        );
    }
}

/// Removing a non-leader follower walks through joint consensus and shrinks
/// the voter set. The removed node should no longer count toward quorum.
#[test]
fn remove_follower_shrinks_voter_set_through_joint_consensus() {
    let (mut cluster, leader) =
        cluster_with_leader(vec![1, 2, 3, 4], Configuration::single([1, 2, 3, 4]));
    // Pick any non-leader voter to remove. The simulator's deterministic
    // seed makes the leader stable across runs; pick the lowest other id.
    let to_remove = [1u64, 2, 3, 4]
        .into_iter()
        .find(|id| *id != leader)
        .expect("there must be a non-leader voter to remove");

    let result = cluster.propose_conf_change(ConfChangeSpec::Remove { id: to_remove }, 1);
    assert!(
        matches!(result, Some(ProposalResult::Committed { .. })),
        "Remove should commit at the joint entry: got {result:?}"
    );

    // Drive until the auto-proposed C_new commits on every surviving voter.
    for _ in 0..60 {
        cluster.tick_all();
        cluster.deliver_all();
        let all_settled = [1u64, 2, 3, 4]
            .iter()
            .filter(|id| **id != to_remove)
            .all(|id| {
                let configuration = cluster.node(*id).unwrap().configuration();
                !configuration.is_joint() && !configuration.is_voter(to_remove)
            });
        if all_settled {
            break;
        }
    }

    for node_id in [1, 2, 3, 4].iter().filter(|id| **id != to_remove) {
        let configuration = cluster.node(*node_id).unwrap().configuration();
        assert!(!configuration.is_joint());
        assert!(
            !configuration.is_voter(to_remove),
            "node {node_id} still treats {to_remove} as a voter"
        );
        assert_eq!(configuration.voters().len(), 3);
    }
}

/// Removing the current leader is the trickiest case: the leader can still
/// drive the joint and final commits, then must step down when it observes
/// that the final configuration excludes itself.
#[test]
fn remove_leader_makes_it_step_down_and_a_new_leader_emerges() {
    let (mut cluster, leader) =
        cluster_with_leader(vec![1, 2, 3, 4], Configuration::single([1, 2, 3, 4]));

    let result = cluster.propose_conf_change(ConfChangeSpec::Remove { id: leader }, 1);
    assert!(
        matches!(result, Some(ProposalResult::Committed { .. })),
        "Remove(leader) must commit the joint entry: got {result:?}"
    );

    // Let the final C_new entry commit and the removed leader step down.
    for _ in 0..80 {
        cluster.tick_all();
        cluster.deliver_all();
        let stepped_down = cluster.node(leader).unwrap().role() != raft_core::Role::Leader;
        let final_config_settled = [1u64, 2, 3, 4]
            .iter()
            .filter(|id| **id != leader)
            .all(|id| {
                let configuration = cluster.node(*id).unwrap().configuration();
                !configuration.is_joint() && !configuration.is_voter(leader)
            });
        if stepped_down && final_config_settled {
            break;
        }
    }

    assert_ne!(
        cluster.node(leader).unwrap().role(),
        raft_core::Role::Leader,
        "removed leader {leader} must step down after C_new commits"
    );
    assert!(
        !cluster
            .node(leader)
            .unwrap()
            .configuration()
            .is_voter(leader),
        "removed leader must no longer consider itself a voter"
    );

    // The surviving three-voter cluster should elect a new leader.
    let new_leader = cluster
        .run_until_leader(80)
        .expect("new leader should emerge");
    assert_ne!(new_leader, leader, "stepped-down node must not re-lead");
    assert!([1u64, 2, 3, 4].contains(&new_leader));
}

/// At most one configuration change may be in flight at a time. A second
/// proposal must be rejected with `InFlight` while the first is still
/// uncommitted in the leader's log.
#[test]
fn second_conf_change_proposal_is_rejected_while_first_is_in_flight() {
    let (mut cluster, leader) =
        cluster_with_leader(vec![1, 2, 3, 4, 5], Configuration::single([1, 2, 3]));

    // Queue the first AddLearner without delivering it: the entry is in the
    // leader's log uncommitted.
    cluster
        .submit_conf_change_to(
            leader,
            ConfChangeSpec::AddLearner {
                id: 4,
                address: "test://node-4".to_owned(),
            },
            1,
        )
        .expect("first submit should succeed");

    // Without draining the queue, propose another change. The leader should
    // refuse: at most one config change in flight.
    cluster
        .submit_conf_change_to(
            leader,
            ConfChangeSpec::AddLearner {
                id: 5,
                address: "test://node-5".to_owned(),
            },
            2,
        )
        .expect("second submit should reach the leader");

    let second = cluster.proposal_result(2);
    assert!(
        matches!(
            second,
            Some(ProposalResult::ConfChangeRejected {
                reason: ConfChangeRejection::InFlight,
            })
        ),
        "second conf change must be rejected as in-flight: got {second:?}"
    );

    // Drain and let the first one commit so subsequent changes are allowed.
    cluster.deliver_all();
    let first = cluster.proposal_result(1);
    assert!(
        matches!(first, Some(ProposalResult::Committed { .. })),
        "first conf change should commit once delivered: got {first:?}"
    );

    // A new proposal after the first one commits is no longer rejected.
    let third = cluster.propose_conf_change(
        ConfChangeSpec::AddLearner {
            id: 5,
            address: "test://node-5".to_owned(),
        },
        3,
    );
    assert!(
        matches!(third, Some(ProposalResult::Committed { .. })),
        "third conf change should commit after the first one cleared: got {third:?}"
    );
}

/// Compile-time invalid changes are rejected without a log entry being
/// written: promoting a node that is not a learner, removing one that is
/// not in the configuration, or removing the final voter.
#[test]
fn invalid_conf_change_proposals_are_rejected_without_log_entry() {
    let (mut cluster, leader) =
        cluster_with_leader(vec![1, 2, 3], Configuration::single([1, 2, 3]));

    let promote_voter = cluster.propose_conf_change(ConfChangeSpec::Promote { id: 1 }, 1);
    assert!(matches!(
        promote_voter,
        Some(ProposalResult::ConfChangeRejected {
            reason: ConfChangeRejection::AlreadyVoter
        })
    ));

    let remove_unknown = cluster.propose_conf_change(ConfChangeSpec::Remove { id: 42 }, 2);
    assert!(matches!(
        remove_unknown,
        Some(ProposalResult::ConfChangeRejected {
            reason: ConfChangeRejection::NotInConfig
        })
    ));

    let add_existing = cluster.propose_conf_change(
        ConfChangeSpec::AddLearner {
            id: 1,
            address: "test://node-1".to_owned(),
        },
        3,
    );
    assert!(matches!(
        add_existing,
        Some(ProposalResult::ConfChangeRejected {
            reason: ConfChangeRejection::NoOp
        })
    ));

    // The leader's log must not have grown: rejection happens before any
    // entry is appended.
    let leader_log = cluster.node(leader).unwrap().log();
    assert!(
        leader_log
            .iter()
            .all(|entry| !matches!(entry.kind, raft_core::EntryKind::ConfChange(_))),
        "no ConfChange entry should be appended for rejected proposals"
    );

    let (mut single_node_cluster, single_leader) =
        cluster_with_leader(vec![1], Configuration::single([1]));
    let remove_last_voter =
        single_node_cluster.propose_conf_change(ConfChangeSpec::Remove { id: 1 }, 1);
    assert!(matches!(
        remove_last_voter,
        Some(ProposalResult::ConfChangeRejected {
            reason: ConfChangeRejection::WouldRemoveLastVoter
        })
    ));

    let single_node_log = single_node_cluster.node(single_leader).unwrap().log();
    assert!(
        single_node_log
            .iter()
            .all(|entry| !matches!(entry.kind, raft_core::EntryKind::ConfChange(_))),
        "removing the last voter must be rejected before a ConfChange entry is appended"
    );
    assert!(
        single_node_cluster
            .node(single_leader)
            .unwrap()
            .configuration()
            .is_voter(single_leader),
        "the only node must remain a voter after the rejected change"
    );
}

/// When a voter is removed, the leader must replicate the final C_new entry
/// to the withdrawing voter one last time. Otherwise the removed node sits
/// in joint state forever, periodically trying (and failing) to start
/// elections — a silent operational hazard.
#[test]
fn removed_voter_receives_c_new_entry_and_exits_joint_state_locally() {
    let (mut cluster, leader) =
        cluster_with_leader(vec![1, 2, 3, 4, 5], Configuration::single([1, 2, 3, 4, 5]));

    // Pick a non-leader voter to remove so we don't conflate this test with
    // leader-step-down semantics. We want to observe the *removed* node's
    // local configuration after the change settles.
    let to_remove = [1u64, 2, 3, 4, 5]
        .into_iter()
        .find(|id| *id != leader)
        .expect("there must be a non-leader voter to remove");

    let result = cluster.propose_conf_change(ConfChangeSpec::Remove { id: to_remove }, 1);
    assert!(
        matches!(result, Some(ProposalResult::Committed { .. })),
        "Remove should commit the joint entry: got {result:?}"
    );

    // Drive the simulator until both the C_new and the courtesy send to the
    // withdrawing voter have made it through.
    for _ in 0..60 {
        cluster.tick_all();
        cluster.deliver_all();
        if !cluster.node(to_remove).unwrap().configuration().is_joint() {
            break;
        }
    }

    let removed_configuration = cluster.node(to_remove).unwrap().configuration().clone();
    assert!(
        !removed_configuration.is_joint(),
        "removed voter {to_remove} must leave joint state once C_new reaches it; \
         still sees {removed_configuration:?}"
    );
    assert!(
        !removed_configuration.is_voter(to_remove),
        "removed voter {to_remove} should observe itself excluded from the new voter set"
    );
}
