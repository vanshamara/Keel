use raft_core::{Action, Config, Message, Node, ProposalResult};
use raft_kv::{encode_command, KvCommand, KvOp, KvResult, KvStateMachine};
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

fn single_node_config() -> Config {
    let mut config = Config::new(1, vec![1]);

    config.election_timeout_ticks = 1;
    config.election_timeout_jitter_ticks = 1;

    config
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
