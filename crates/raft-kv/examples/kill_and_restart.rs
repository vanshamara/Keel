use raft_core::{Action, Config, Configuration, EntryKind, Message, Node, ProposalResult};
use raft_kv::{decode_command, encode_command, KvCommand, KvOp, KvResult, KvStateMachine};
use raft_storage::raft::RaftStorage;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

fn main() {
    let path = demo_path();
    let config = single_node_config();
    let configuration = single_node_configuration();

    let mut runtime = DemoRuntime::start(path.clone(), config.clone(), configuration.clone());
    runtime.elect();

    println!("node started and elected as single-node leader");
    print_put_result(1, runtime.put(1, 1, "counter", 1));
    print_put_result(2, runtime.put(1, 2, "counter", 2));
    print_put_result(3, runtime.put(1, 3, "counter", 3));
    runtime.sync();

    println!("simulating process death");
    drop(runtime);

    let mut runtime = DemoRuntime::restart(path.clone(), config, configuration);
    let recovered_counter = runtime
        .counter_value("counter")
        .expect("counter should exist");

    println!("restarted node recovered counter={recovered_counter}");
    runtime.elect();

    println!("retrying client sequence 3 with a conflicting value");
    print_retry_result(99, runtime.put(1, 3, "counter", 99));
    println!(
        "counter after duplicate retry={}",
        runtime
            .counter_value("counter")
            .expect("counter should exist")
    );

    print_put_result(4, runtime.put(1, 4, "counter", 4));
    runtime.sync();

    println!(
        "counter after new write={}",
        runtime
            .counter_value("counter")
            .expect("counter should exist")
    );

    remove_demo_file(&path);
}

struct DemoRuntime {
    storage: RaftStorage,
    node: Node,
    state_machine: KvStateMachine,
    next_proposal_id: u64,
}

impl DemoRuntime {
    fn start(path: PathBuf, config: Config, configuration: Configuration) -> Self {
        Self {
            storage: RaftStorage::open(&path).expect("storage should open"),
            node: Node::new(config, configuration),
            state_machine: KvStateMachine::new(),
            next_proposal_id: 1,
        }
    }

    fn restart(path: PathBuf, config: Config, configuration: Configuration) -> Self {
        let storage = RaftStorage::open(&path).expect("storage should reopen");
        let recovered = storage.recovered().clone();
        let node = Node::restore(
            config,
            configuration,
            recovered.hard_state.clone(),
            recovered.log.clone(),
        )
        .expect("node should restore");
        let state_machine = KvStateMachine::recover_from_committed_log(
            &recovered.log,
            recovered.hard_state.commit_index,
        )
        .expect("KV state should recover");

        Self {
            storage,
            node,
            state_machine,
            next_proposal_id: 1_000,
        }
    }

    fn elect(&mut self) {
        let actions = self.node.tick();

        self.persist_and_apply(&actions);
    }

    fn put(&mut self, client_id: u64, sequence: u64, key: &str, value: u64) -> Vec<KvResult> {
        let command = KvCommand {
            client_id,
            sequence,
            op: KvOp::Put {
                key: key.to_owned(),
                value: value.to_be_bytes().to_vec(),
            },
        };
        let proposal_id = self.next_proposal_id;
        self.next_proposal_id += 1;
        let actions = self.node.step(Message::Propose {
            id: proposal_id,
            data: encode_command(&command),
        });
        let results = self.persist_and_apply(&actions);

        assert_committed(&actions, proposal_id);

        results
            .into_iter()
            .map(|result| result.expect("demo command should apply"))
            .collect()
    }

    fn sync(&mut self) {
        self.storage.sync().expect("storage should sync");
    }

    fn counter_value(&self, key: &str) -> Option<u64> {
        self.state_machine.get(key).map(bytes_to_u64)
    }

    fn persist_and_apply(&mut self, actions: &[Action]) -> Vec<Result<KvResult, raft_kv::KvError>> {
        self.storage
            .apply_actions(actions)
            .expect("actions should persist");

        let mut results = Vec::new();

        for action in actions {
            let Action::ApplyEntry { entry } = action else {
                continue;
            };
            let EntryKind::Command(data) = &entry.kind else {
                continue;
            };
            let command = decode_command(data).expect("raft log should contain KV commands");
            let result = self.state_machine.apply(command);

            results.push(result);
        }

        results
    }
}

fn print_put_result(value: u64, results: Vec<KvResult>) {
    for result in results {
        match result {
            KvResult::PreviousValue(Some(previous)) => {
                println!("put counter={value}; previous={}", bytes_to_u64(&previous));
            }
            KvResult::PreviousValue(None) => {
                println!("put counter={value}; previous=<none>");
            }
            other => {
                println!("put counter={value}; result={other:?}");
            }
        }
    }
}

fn print_retry_result(value: u64, results: Vec<KvResult>) {
    for result in results {
        match result {
            KvResult::PreviousValue(Some(previous)) => {
                println!(
                    "duplicate retry counter={value}; cached previous={}",
                    bytes_to_u64(&previous)
                );
            }
            KvResult::PreviousValue(None) => {
                println!("duplicate retry counter={value}; cached previous=<none>");
            }
            other => {
                println!("duplicate retry counter={value}; result={other:?}");
            }
        }
    }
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

fn bytes_to_u64(bytes: &[u8]) -> u64 {
    let mut value = [0u8; 8];
    value.copy_from_slice(bytes);

    u64::from_be_bytes(value)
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

fn demo_path() -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock should be after Unix epoch")
        .as_nanos();
    let file_name = format!("keel-kill-and-restart-{}-{nanos}.wal", std::process::id());

    std::env::temp_dir().join(file_name)
}

fn remove_demo_file(path: &Path) {
    let _ = std::fs::remove_file(path);
}
