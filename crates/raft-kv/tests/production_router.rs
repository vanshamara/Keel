use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use raft_core::{Config, Configuration, NodeId};
use raft_kv::server::{PeerOutbox, RaftKvServer, RaftKvServerConfig, SpawnedServer};
use raft_storage::raft::RaftStorage;
use raft_transport::{
    ClientKvCommand, ClientKvCommandOutcome, ClientKvOp, KvCommandHandler, PeerMessageHandler,
};
use tempfile::TempDir;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

const OPERATION_DEADLINE: Duration = Duration::from_secs(10);
const ROUTE_RETRY_DELAY: Duration = Duration::from_millis(20);
static ROUTER_TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn command_get_returns_value_when_routed_through_read_index() {
    let _test_guard = router_test_lock().lock().await;
    let cluster = TestCluster::spawn_with_router_enabled(vec![1, 2, 3], true).await;

    let put_outcome = cluster_put(&cluster.servers, 11, 1, "color", b"green").await;
    assert!(
        matches!(put_outcome, ClientKvCommandOutcome::Value(None)),
        "first put unexpected: {put_outcome:?}"
    );

    let command_get_outcome = cluster_command_get(&cluster.servers, 12, 1, "color").await;
    match command_get_outcome {
        ClientKvCommandOutcome::Value(Some(returned_bytes)) => {
            assert_eq!(returned_bytes, b"green");
        }
        other => {
            panic!("Command(Get) routed through ReadIndex returned unexpected outcome: {other:?}")
        }
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn command_get_returns_value_when_routed_through_raft_log_baseline() {
    let _test_guard = router_test_lock().lock().await;
    let cluster = TestCluster::spawn_with_router_enabled(vec![1, 2, 3], false).await;

    let put_outcome = cluster_put(&cluster.servers, 21, 1, "color", b"blue").await;
    assert!(
        matches!(put_outcome, ClientKvCommandOutcome::Value(None)),
        "first put unexpected: {put_outcome:?}"
    );

    let command_get_outcome = cluster_command_get(&cluster.servers, 22, 1, "color").await;
    match command_get_outcome {
        ClientKvCommandOutcome::Value(Some(returned_bytes)) => {
            assert_eq!(returned_bytes, b"blue");
        }
        other => {
            panic!("Command(Get) on log-backed baseline returned unexpected outcome: {other:?}")
        }
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn command_get_does_not_consume_a_client_sequence_when_routed_through_read_index() {
    let _test_guard = router_test_lock().lock().await;
    let cluster = TestCluster::spawn_with_router_enabled(vec![1, 2, 3], true).await;

    let put_outcome = cluster_put(&cluster.servers, 33, 1, "counter", b"one").await;
    assert!(
        matches!(put_outcome, ClientKvCommandOutcome::Value(None)),
        "initial put unexpected: {put_outcome:?}"
    );

    for _read_attempt in 0..5 {
        let command_get_outcome = cluster_command_get(&cluster.servers, 33, 1, "counter").await;
        match command_get_outcome {
            ClientKvCommandOutcome::Value(Some(returned_bytes)) => {
                assert_eq!(returned_bytes, b"one");
            }
            other => panic!(
                "Command(Get) reused client_id should still succeed via ReadIndex, got {other:?}"
            ),
        }
    }

    let follow_up_put = cluster_put(&cluster.servers, 33, 2, "counter", b"two").await;
    assert!(
        matches!(follow_up_put, ClientKvCommandOutcome::Value(_)),
        "follow-up put after ReadIndex routed Gets unexpected: {follow_up_put:?}"
    );

    cluster.shutdown().await;
}

fn router_test_lock() -> &'static Mutex<()> {
    ROUTER_TEST_LOCK.get_or_init(|| Mutex::new(()))
}

struct TestCluster {
    servers: Vec<RaftKvServer>,
    driver_handles: Vec<JoinHandle<()>>,
    forwarder_handles: Vec<JoinHandle<()>>,
    _storage_dirs: Vec<TempDir>,
}

impl TestCluster {
    async fn spawn_with_router_enabled(
        node_ids: Vec<NodeId>,
        route_get_through_read_index: bool,
    ) -> Self {
        let mut storage_dirs: Vec<TempDir> = Vec::with_capacity(node_ids.len());
        let mut spawned_servers: Vec<SpawnedServer> = Vec::with_capacity(node_ids.len());

        for node_id in &node_ids {
            let storage_dir = TempDir::new().expect("temp dir should be created");
            let wal_path = storage_dir.path().join("wal");
            let snapshot_dir = storage_dir.path().join("snapshots");
            std::fs::create_dir_all(&snapshot_dir).expect("snapshot directory should be created");

            let storage = RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_dir)
                .expect("raft storage should open");

            let node_config = Config::new(*node_id);
            let configuration = Configuration::single(node_ids.clone());
            let server_config = RaftKvServerConfig::new(node_config, configuration)
                .with_tick_interval(Duration::from_millis(5))
                .with_route_get_through_read_index(route_get_through_read_index);

            let spawned = RaftKvServer::spawn(server_config, storage).expect("server should spawn");

            storage_dirs.push(storage_dir);
            spawned_servers.push(spawned);
        }

        let servers: Vec<RaftKvServer> = spawned_servers
            .iter()
            .map(|spawned| spawned.server.clone())
            .collect();
        let server_by_id: HashMap<NodeId, RaftKvServer> = servers
            .iter()
            .map(|server| (server.node_id(), server.clone()))
            .collect();
        let server_lookup = Arc::new(server_by_id);

        let mut driver_handles = Vec::with_capacity(spawned_servers.len());
        let mut forwarder_handles = Vec::new();

        for spawned in spawned_servers {
            driver_handles.push(spawned.driver_handle);

            for outbox in spawned.peer_outboxes {
                let server_lookup = Arc::clone(&server_lookup);
                forwarder_handles.push(tokio::spawn(forward_peer_outbox(outbox, server_lookup)));
            }
        }

        Self {
            servers,
            driver_handles,
            forwarder_handles,
            _storage_dirs: storage_dirs,
        }
    }

    async fn shutdown(self) {
        for handle in self.forwarder_handles {
            handle.abort();
        }
        for handle in self.driver_handles {
            handle.abort();
        }
    }
}

async fn forward_peer_outbox(
    mut outbox: PeerOutbox,
    server_by_id: Arc<HashMap<NodeId, RaftKvServer>>,
) {
    while let Some(envelope) = outbox.receiver.recv().await {
        let Some(destination_server) = server_by_id.get(&envelope.to) else {
            continue;
        };
        let _ = destination_server.handle_peer_message(envelope).await;
    }
}

async fn cluster_put(
    servers: &[RaftKvServer],
    client_id: u64,
    sequence: u64,
    key: &str,
    value: &[u8],
) -> ClientKvCommandOutcome {
    let command = ClientKvCommand {
        client_id,
        sequence,
        op: ClientKvOp::Put {
            key: key.to_owned(),
            value: value.to_vec(),
        },
    };

    submit_command_with_retry(servers, command).await
}

async fn cluster_command_get(
    servers: &[RaftKvServer],
    client_id: u64,
    sequence: u64,
    key: &str,
) -> ClientKvCommandOutcome {
    let command = ClientKvCommand {
        client_id,
        sequence,
        op: ClientKvOp::Get {
            key: key.to_owned(),
        },
    };

    submit_command_with_retry(servers, command).await
}

async fn submit_command_with_retry(
    servers: &[RaftKvServer],
    command: ClientKvCommand,
) -> ClientKvCommandOutcome {
    let deadline = Instant::now() + OPERATION_DEADLINE;
    let mut target_index: usize = 0;

    loop {
        let target_server = &servers[target_index];
        let now = Instant::now();
        if now >= deadline {
            panic!("cluster command did not finish before deadline");
        }

        let remaining = deadline.saturating_duration_since(now);
        let outcome =
            match tokio::time::timeout(remaining, target_server.handle_command(command.clone()))
                .await
            {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(error)) => {
                    panic!("driver returned an error to client command: {error:?}");
                }
                Err(_) => {
                    panic!("cluster command timed out while waiting for driver reply");
                }
            };

        match outcome {
            ClientKvCommandOutcome::NotLeader { leader_id } => {
                target_index = follow_leader_hint(servers, leader_id, target_index);
                if Instant::now() >= deadline {
                    panic!("cluster did not converge on a leader before deadline");
                }
                tokio::time::sleep(ROUTE_RETRY_DELAY).await;
            }
            other => return other,
        }
    }
}

fn follow_leader_hint(
    servers: &[RaftKvServer],
    leader_id: Option<NodeId>,
    current_index: usize,
) -> usize {
    if let Some(hint) = leader_id {
        if let Some(found_index) = servers.iter().position(|server| server.node_id() == hint) {
            return found_index;
        }
    }

    (current_index + 1) % servers.len()
}
