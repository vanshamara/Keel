use raft_testutil::Cluster;

#[test]
fn basic_election_chooses_one_leader_and_one_term() {
    let mut cluster = Cluster::new(vec![1, 2, 3]);

    let leader_id = cluster
        .run_until_leader(20)
        .expect("cluster should elect one leader");
    let leader_term = cluster
        .node(leader_id)
        .expect("leader should exist")
        .current_term();

    assert_eq!(cluster.leader_ids(), vec![leader_id]);
    assert_eq!(cluster.leader_ids_in_term(leader_term), vec![leader_id]);

    for (_, current_term) in cluster.current_terms() {
        assert_eq!(current_term, leader_term);
    }

    cluster.assert_at_most_one_leader_per_term();
    cluster.assert_terms_never_go_backward();
    cluster.assert_log_matching_property();
}
