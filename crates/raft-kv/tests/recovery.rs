use raft_core::{Action, Config, Message, Node, ProposalResult};
use raft_kv::{decode_command, encode_command, KvCommand, KvOp, KvResult, KvStateMachine};
use raft_storage::raft::RaftStorage;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn restart_replays_committed_log_and_rebuilds_dedup_table() {
    let path = test_path("kv_restart_dedup");
    let mut storage = RaftStorage::open(&path).expect("storage should open");
    let mut node = Node::new(single_node_config());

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
    let mut storage = RaftStorage::open(&path).expect("storage should open");
    let mut node = Node::new(config.clone());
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

fn single_node_config() -> Config {
    let mut config = Config::new(1, vec![1]);

    config.election_timeout_ticks = 1;
    config.election_timeout_jitter_ticks = 1;

    config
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

fn remove_test_file(path: &Path) {
    let _ = std::fs::remove_file(path);
}
