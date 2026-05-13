use raft_core::Role;
use raft_testutil::Cluster;

#[test]
fn prevote_keeps_rejoining_follower_from_disrupting_leader() {
    let mut cluster = Cluster::new(vec![1, 2, 3]);
    let leader_id = cluster
        .run_until_leader(20)
        .expect("cluster should elect one leader");
    let follower_id = cluster
        .node_ids()
        .find(|node_id| *node_id != leader_id)
        .expect("cluster should have a follower");
    let leader_term = cluster
        .node(leader_id)
        .expect("leader should exist")
        .current_term();

    cluster.isolate(follower_id);
    cluster.run_ticks(20);

    assert_eq!(
        cluster
            .node(follower_id)
            .expect("follower should exist")
            .current_term(),
        leader_term
    );

    cluster.heal();
    cluster.run_ticks(5);

    assert_eq!(
        cluster.node(leader_id).expect("leader should exist").role(),
        Role::Leader
    );
    assert_eq!(
        cluster
            .node(leader_id)
            .expect("leader should exist")
            .current_term(),
        leader_term
    );

    cluster.assert_at_most_one_leader_per_term();
    cluster.assert_terms_never_go_backward();
    cluster.assert_log_matching_property();
}
