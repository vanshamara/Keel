use raft_core::{
    Action, Config, Configuration, LogIndex, Message, Node, ProposalResult, Snapshot,
    SnapshotMetadata, Term,
};
use raft_kv::{decode_command, encode_command, KvCommand, KvOp, KvResult, KvStateMachine};
use raft_storage::raft::RaftStorage;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn restart_replays_committed_log_and_rebuilds_dedup_table() {
    let path = test_path("kv_restart_dedup");
    let mut storage = RaftStorage::open(&path).expect("storage should open");
    let mut node = Node::new(single_node_config(), single_node_configuration());

    let election_actions = node.tick();
    storage
        .apply_actions(&election_actions)
        .expect("election actions should persist");

    let command = KvCommand {
        client_id: 44,
        sequence: 1,
        op: KvOp::Put {
            key: "session".to_owned(),
            value: b"first".to_vec(),
        },
    };
    let proposal_actions = node.step(Message::Propose {
        id: 1,
        data: encode_command(&command),
    });
    storage
        .apply_actions(&proposal_actions)
        .expect("proposal actions should persist");
    storage.sync().expect("storage should sync");

    assert_committed(&proposal_actions, 1);

    drop(storage);

    let reopened = RaftStorage::open(&path).expect("storage should reopen");
    let mut state_machine = KvStateMachine::recover_from_committed_log(
        &reopened.recovered().log,
        reopened.recovered().hard_state.commit_index,
    )
    .expect("KV state should recover from committed Raft log");

    assert_eq!(state_machine.get("session"), Some(&b"first"[..]));

    let duplicate = KvCommand {
        client_id: 44,
        sequence: 1,
        op: KvOp::Put {
            key: "session".to_owned(),
            value: b"second".to_vec(),
        },
    };
    let duplicate_result = state_machine.apply(duplicate);

    assert_eq!(duplicate_result, Ok(KvResult::PreviousValue(None)));
    assert_eq!(state_machine.get("session"), Some(&b"first"[..]));

    remove_test_file(&path);
}

#[test]
fn restarted_node_accepts_new_writes_after_recovering_kv_state() {
    let path = test_path("kv_restart_new_writes");
    let config = single_node_config();
    let configuration = single_node_configuration();
    let mut storage = RaftStorage::open(&path).expect("storage should open");
    let mut node = Node::new(config.clone(), configuration.clone());
    let mut state_machine = KvStateMachine::new();

    let election_actions = node.tick();
    persist_and_apply(&election_actions, &mut storage, &mut state_machine);

    let first_command = KvCommand {
        client_id: 77,
        sequence: 1,
        op: KvOp::Put {
            key: "counter".to_owned(),
            value: b"one".to_vec(),
        },
    };
    let first_actions = node.step(Message::Propose {
        id: 1,
        data: encode_command(&first_command),
    });
    let first_results = persist_and_apply(&first_actions, &mut storage, &mut state_machine);
    storage.sync().expect("storage should sync");

    assert_committed(&first_actions, 1);
    assert_eq!(first_results, vec![Ok(KvResult::PreviousValue(None))]);
    assert_eq!(state_machine.get("counter"), Some(&b"one"[..]));

    drop(storage);
    drop(node);
    drop(state_machine);

    let mut reopened = RaftStorage::open(&path).expect("storage should reopen");
    let mut restored_node = Node::restore(
        config,
        configuration,
        reopened.recovered().hard_state.clone(),
        reopened.recovered().log.clone(),
    )
    .expect("node should restore");
    let mut recovered_state_machine = KvStateMachine::recover_from_committed_log(
        &reopened.recovered().log,
        reopened.recovered().hard_state.commit_index,
    )
    .expect("KV state should recover");

    assert_eq!(recovered_state_machine.get("counter"), Some(&b"one"[..]));

    let restart_election_actions = restored_node.tick();
    persist_and_apply(
        &restart_election_actions,
        &mut reopened,
        &mut recovered_state_machine,
    );

    let duplicate_command = KvCommand {
        client_id: 77,
        sequence: 1,
        op: KvOp::Put {
            key: "counter".to_owned(),
            value: b"bad".to_vec(),
        },
    };
    let duplicate_actions = restored_node.step(Message::Propose {
        id: 2,
        data: encode_command(&duplicate_command),
    });
    let duplicate_results = persist_and_apply(
        &duplicate_actions,
        &mut reopened,
        &mut recovered_state_machine,
    );

    assert_committed(&duplicate_actions, 2);
    assert_eq!(duplicate_results, vec![Ok(KvResult::PreviousValue(None))]);
    assert_eq!(recovered_state_machine.get("counter"), Some(&b"one"[..]));

    let second_command = KvCommand {
        client_id: 77,
        sequence: 2,
        op: KvOp::Put {
            key: "counter".to_owned(),
            value: b"two".to_vec(),
        },
    };
    let second_actions = restored_node.step(Message::Propose {
        id: 3,
        data: encode_command(&second_command),
    });
    let second_results =
        persist_and_apply(&second_actions, &mut reopened, &mut recovered_state_machine);
    reopened.sync().expect("storage should sync");

    assert_committed(&second_actions, 3);
    assert_eq!(
        second_results,
        vec![Ok(KvResult::PreviousValue(Some(b"one".to_vec())))]
    );
    assert_eq!(recovered_state_machine.get("counter"), Some(&b"two"[..]));

    remove_test_file(&path);
}

#[test]
fn restart_recovers_kv_from_snapshot_and_committed_log_suffix() {
    let wal_path = test_path("kv_snapshot_restart");
    let snapshot_directory = test_directory("kv_snapshot_restart");
    let config = single_node_config();
    let configuration = single_node_configuration();
    let mut storage = RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_directory)
        .expect("storage should open");
    let mut node = Node::new(config.clone(), configuration.clone());
    let mut state_machine = KvStateMachine::new();

    let election_actions = node.tick();
    persist_and_apply(&election_actions, &mut storage, &mut state_machine);

    let first_command = put_command(99, 1, b"one");
    let first_actions = node.step(Message::Propose {
        id: 1,
        data: encode_command(&first_command),
    });
    persist_and_apply(&first_actions, &mut storage, &mut state_machine);
    assert_committed(&first_actions, 1);

    let second_command = put_command(99, 2, b"two");
    let second_actions = node.step(Message::Propose {
        id: 2,
        data: encode_command(&second_command),
    });
    persist_and_apply(&second_actions, &mut storage, &mut state_machine);
    assert_committed(&second_actions, 2);
    assert_eq!(state_machine.get("counter"), Some(&b"two"[..]));

    let snapshot_only_command = KvCommand {
        client_id: 100,
        sequence: 1,
        op: KvOp::Put {
            key: "marker".to_owned(),
            value: b"snapshot".to_vec(),
        },
    };
    let snapshot_only_actions = node.step(Message::Propose {
        id: 3,
        data: encode_command(&snapshot_only_command),
    });
    persist_and_apply(&snapshot_only_actions, &mut storage, &mut state_machine);
    assert_committed(&snapshot_only_actions, 3);
    assert_eq!(state_machine.get("marker"), Some(&b"snapshot"[..]));

    let snapshot_index = node.commit_index();
    let snapshot = Snapshot::new(
        SnapshotMetadata {
            last_included_index: snapshot_index,
            last_included_term: term_for_index(&node, snapshot_index),
            configuration: node.configuration_at(snapshot_index),
            addresses: std::collections::BTreeMap::new(),
        },
        state_machine.snapshot(),
    );
    let compact_actions = node
        .compact_log(snapshot)
        .expect("snapshot should compact applied log prefix");
    persist_and_apply(&compact_actions, &mut storage, &mut state_machine);

    let third_command = put_command(99, 3, b"three");
    let third_actions = node.step(Message::Propose {
        id: 4,
        data: encode_command(&third_command),
    });
    persist_and_apply(&third_actions, &mut storage, &mut state_machine);
    assert_committed(&third_actions, 4);
    storage.sync().expect("storage should sync");

    drop(storage);
    drop(node);
    drop(state_machine);

    let mut reopened = RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_directory)
        .expect("storage should reopen");
    let recovered = reopened.recovered();
    let recovered_snapshot = recovered
        .snapshot
        .as_ref()
        .expect("snapshot should recover");

    assert_eq!(
        recovered_snapshot.metadata.last_included_index,
        snapshot_index
    );
    assert_eq!(recovered.log.len(), 1);
    assert_eq!(recovered.log[0].index, snapshot_index + 1);

    let mut restored_node = Node::restore_with_snapshot(
        config,
        configuration,
        recovered.hard_state.clone(),
        recovered.snapshot.clone(),
        recovered.log.clone(),
    )
    .expect("node should restore from snapshot and suffix");
    let mut recovered_state_machine = KvStateMachine::recover_from_snapshot_and_committed_log(
        recovered.snapshot.as_ref(),
        &recovered.log,
        recovered.hard_state.commit_index,
    )
    .expect("KV state should recover from snapshot and suffix");

    assert_eq!(recovered_state_machine.get("counter"), Some(&b"three"[..]));
    assert_eq!(
        recovered_state_machine.get("marker"),
        Some(&b"snapshot"[..])
    );

    let duplicate_snapshot_only_result = recovered_state_machine.apply(snapshot_only_command);
    assert_eq!(
        duplicate_snapshot_only_result,
        Ok(KvResult::PreviousValue(None))
    );
    assert_eq!(recovered_state_machine.get("counter"), Some(&b"three"[..]));
    assert_eq!(
        recovered_state_machine.get("marker"),
        Some(&b"snapshot"[..])
    );

    let restart_election_actions = restored_node.tick();
    persist_and_apply(
        &restart_election_actions,
        &mut reopened,
        &mut recovered_state_machine,
    );

    let fourth_command = put_command(99, 4, b"four");
    let fourth_actions = restored_node.step(Message::Propose {
        id: 5,
        data: encode_command(&fourth_command),
    });
    let fourth_results =
        persist_and_apply(&fourth_actions, &mut reopened, &mut recovered_state_machine);

    assert_committed(&fourth_actions, 5);
    assert_eq!(
        fourth_results,
        vec![Ok(KvResult::PreviousValue(Some(b"three".to_vec())))]
    );
    assert_eq!(recovered_state_machine.get("counter"), Some(&b"four"[..]));

    remove_test_file(&wal_path);
    remove_test_directory(&snapshot_directory);
}

fn single_node_config() -> Config {
    let mut config = Config::new(1);

    config.election_timeout_ticks = 1;
    config.election_timeout_jitter_ticks = 1;

    config
}

fn single_node_configuration() -> Configuration {
    Configuration::single([1])
}

fn put_command(client_id: u64, sequence: u64, value: &[u8]) -> KvCommand {
    KvCommand {
        client_id,
        sequence,
        op: KvOp::Put {
            key: "counter".to_owned(),
            value: value.to_vec(),
        },
    }
}

fn term_for_index(node: &Node, index: LogIndex) -> Term {
    if let Some(snapshot) = node.snapshot() {
        if snapshot.metadata.last_included_index == index {
            return snapshot.metadata.last_included_term;
        }
    }

    node.log()
        .iter()
        .find(|entry| entry.index == index)
        .map(|entry| entry.term)
        .expect("snapshot index should exist in log")
}

fn persist_and_apply(
    actions: &[Action],
    storage: &mut RaftStorage,
    state_machine: &mut KvStateMachine,
) -> Vec<Result<KvResult, raft_kv::KvError>> {
    storage
        .apply_actions(actions)
        .expect("actions should persist");

    let mut results = Vec::new();

    for action in actions {
        let Action::ApplyEntry { entry } = action else {
            continue;
        };
        let raft_core::EntryKind::Command(data) = &entry.kind else {
            continue;
        };
        let command = decode_command(data).expect("raft log should contain KV commands");
        let result = state_machine.apply(command);

        results.push(result);
    }

    results
}

fn assert_committed(actions: &[Action], proposal_id: u64) {
    assert!(actions.iter().any(|action| {
        matches!(
            action,
            Action::NotifyProposal {
                id,
                result: ProposalResult::Committed { index: _ },
            } if *id == proposal_id
        )
    }));
}

fn test_path(test_name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock should be after Unix epoch")
        .as_nanos();
    let file_name = format!("keel-kv-{test_name}-{}-{nanos}.wal", std::process::id());

    std::env::temp_dir().join(file_name)
}

fn test_directory(test_name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock should be after Unix epoch")
        .as_nanos();
    let directory_name = format!("keel-kv-{test_name}-{}-{nanos}", std::process::id());

    std::env::temp_dir().join(directory_name)
}

fn remove_test_file(path: &Path) {
    let _ = std::fs::remove_file(path);
}

fn remove_test_directory(path: &Path) {
    let _ = std::fs::remove_dir_all(path);
}
