use raft_core::{Config, Configuration, EntryKind, LogEntry, Message, Node, Role};

#[test]
fn previous_term_entry_is_not_committed_by_replica_count_only() {
    let mut config = Config::new(1);
    config.enable_pre_vote = false;
    config.election_timeout_ticks = 1;
    config.election_timeout_jitter_ticks = 1;

    let mut node = Node::new(config, Configuration::single([1, 2, 3]));

    node.step(Message::AppendEntries {
        from: 2,
        term: 1,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![LogEntry {
            index: 1,
            term: 1,
            kind: EntryKind::Command(b"old-term-entry".to_vec()),
        }],
        leader_commit: 0,
        read_id: None,
    });

    node.tick();
    assert_eq!(node.role(), Role::Candidate);
    assert_eq!(node.current_term(), 2);

    node.step(Message::RequestVoteResponse {
        from: 2,
        term: 2,
        granted: true,
        pre_vote: false,
    });

    assert_eq!(node.role(), Role::Leader);
    assert_eq!(node.last_log_index(), 2);
    assert_eq!(node.commit_index(), 0);

    node.step(Message::AppendEntriesResponse {
        from: 2,
        term: 2,
        success: true,
        match_index: 1,
        conflict_index: 0,
        conflict_term: None,
        read_id: None,
    });
    node.step(Message::AppendEntriesResponse {
        from: 3,
        term: 2,
        success: true,
        match_index: 1,
        conflict_index: 0,
        conflict_term: None,
        read_id: None,
    });

    assert_eq!(node.commit_index(), 0);

    node.step(Message::AppendEntriesResponse {
        from: 2,
        term: 2,
        success: true,
        match_index: 2,
        conflict_index: 0,
        conflict_term: None,
        read_id: None,
    });

    assert_eq!(node.commit_index(), 2);
}
