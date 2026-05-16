use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use raft_core::{Config, Configuration, HardState, NodeId, Snapshot, SnapshotMetadata};
use raft_kv::server::{PeerOutbox, RaftKvServer, RaftKvServerConfig, SpawnedServer};
use raft_storage::raft::RaftStorage;
use raft_transport::{
    ClientKvCommand, ClientKvCommandOutcome, ClientKvOp, ClientReadIndexGet,
    ClientReadIndexOutcome, KvCommandHandler, PeerMessageHandler,
};
use tempfile::TempDir;
use tokio::task::JoinHandle;

const COMMAND_DEADLINE: Duration = Duration::from_secs(30);
const READ_DEADLINE: Duration = Duration::from_secs(30);
const ROUTE_RETRY_DELAY: Duration = Duration::from_millis(20);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_cluster_routes_put_and_read_index_through_elected_leader() {
    let cluster = TestCluster::spawn(vec![1, 2, 3]).await;

    let put_outcome = cluster_put(&cluster.servers, 42, 1, "city", b"seattle").await;
    assert!(
        matches!(put_outcome, ClientKvCommandOutcome::Value(None)),
        "first put should report no previous value, got {put_outcome:?}"
    );

    let read_outcome = cluster_read_index_get(&cluster.servers, "city").await;
    match read_outcome {
        ClientReadIndexOutcome::Value(value) => {
            assert_eq!(value, Some(b"seattle".to_vec()));
        }
        other => panic!("expected value response, got {other:?}"),
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_client_sequence_returns_cached_previous_value_through_driver() {
    let cluster = TestCluster::spawn(vec![1, 2, 3]).await;

    let first_put = cluster_put(&cluster.servers, 7, 1, "lock", b"first").await;
    assert!(
        matches!(first_put, ClientKvCommandOutcome::Value(None)),
        "first put should report no previous value, got {first_put:?}"
    );

    let duplicate_put = cluster_put(&cluster.servers, 7, 1, "lock", b"second").await;
    assert!(
        matches!(duplicate_put, ClientKvCommandOutcome::Value(None)),
        "duplicate put with stale sequence should re-serve the cached result, got {duplicate_put:?}"
    );

    let read_outcome = cluster_read_index_get(&cluster.servers, "lock").await;
    match read_outcome {
        ClientReadIndexOutcome::Value(value) => {
            assert_eq!(value, Some(b"first".to_vec()));
        }
        other => panic!("expected value response, got {other:?}"),
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_write_burst_commits_all_commands_through_batched_driver() {
    let cluster = TestCluster::spawn_with_driver_batch_size(vec![1, 2, 3], 8).await;

    let mut write_handles = Vec::new();
    for operation_index in 0..8_u64 {
        let servers = cluster.servers.clone();
        write_handles.push(tokio::spawn(async move {
            let key = format!("burst-{operation_index:03}");
            let value = format!("value-{operation_index:03}");
            cluster_put(
                &servers,
                10_000 + operation_index,
                1,
                &key,
                value.as_bytes(),
            )
            .await
        }));
    }

    for handle in write_handles {
        let outcome = tokio::time::timeout(COMMAND_DEADLINE, handle)
            .await
            .expect("burst write should finish before deadline")
            .expect("write task should join");
        assert!(
            matches!(outcome, ClientKvCommandOutcome::Value(None)),
            "burst write should commit, got {outcome:?}"
        );
    }

    for operation_index in [0_u64, 3, 7] {
        let key = format!("burst-{operation_index:03}");
        let expected_value = format!("value-{operation_index:03}").into_bytes();
        let read_outcome = cluster_read_index_get(&cluster.servers, &key).await;
        match read_outcome {
            ClientReadIndexOutcome::Value(value) => {
                assert_eq!(value, Some(expected_value));
            }
            other => panic!("expected value response, got {other:?}"),
        }
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_burst_drains_reads_and_writes_in_one_batch() {
    let cluster = TestCluster::spawn_with_driver_batch_size(vec![1, 2, 3], 8).await;

    let preload_outcome = cluster_put(&cluster.servers, 90_001, 1, "mixed-key-0", b"seed").await;
    assert!(
        matches!(preload_outcome, ClientKvCommandOutcome::Value(None)),
        "preload put unexpected: {preload_outcome:?}"
    );

    let mut mixed_handles = Vec::new();
    for operation_index in 0..8_u64 {
        let servers = cluster.servers.clone();
        if operation_index.is_multiple_of(2) {
            mixed_handles.push(tokio::spawn(async move {
                let read_outcome = cluster_read_index_get(&servers, "mixed-key-0").await;
                MixedBurstOutcome::Read(read_outcome)
            }));
        } else {
            mixed_handles.push(tokio::spawn(async move {
                let key = format!("mixed-key-{operation_index:03}");
                let value = format!("mixed-value-{operation_index:03}");
                let put_outcome = cluster_put(
                    &servers,
                    90_100 + operation_index,
                    1,
                    &key,
                    value.as_bytes(),
                )
                .await;
                MixedBurstOutcome::Write(put_outcome)
            }));
        }
    }

    for handle in mixed_handles {
        let outcome = tokio::time::timeout(COMMAND_DEADLINE, handle)
            .await
            .expect("mixed burst should finish before deadline")
            .expect("mixed task should join");

        match outcome {
            MixedBurstOutcome::Read(ClientReadIndexOutcome::Value(value)) => {
                assert_eq!(value, Some(b"seed".to_vec()));
            }
            MixedBurstOutcome::Write(ClientKvCommandOutcome::Value(_)) => {}
            other => panic!("mixed burst task returned unexpected outcome: {other:?}"),
        }
    }

    cluster.shutdown().await;
}

#[derive(Debug)]
enum MixedBurstOutcome {
    Read(ClientReadIndexOutcome),
    Write(ClientKvCommandOutcome),
}

/// On spawn the driver must merge runtime-admitted peer addresses out of the
/// recovered snapshot into its in-memory peer table. Without this, a node
/// that restarts after a snapshot has compacted away the admitting
/// `ConfChange` entry would forget how to reach learners admitted at
/// runtime, leaving them silently unreachable until an operator notices.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn driver_seeds_address_book_from_recovered_snapshot_on_spawn() {
    let storage_dir = TempDir::new().expect("temp dir should be created");
    let wal_path = storage_dir.path().join("wal");
    let snapshot_dir = storage_dir.path().join("snapshots");
    std::fs::create_dir_all(&snapshot_dir).expect("snapshot directory should be created");

    let learner_id: NodeId = 99;
    let learner_address = "http://recovered-from-snapshot:5099";

    // Stage a snapshot on disk whose metadata.addresses carries a learner
    // address that the bootstrap peers.toml below will *not* know about.
    {
        let mut storage = RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_dir)
            .expect("raft storage should open");
        storage
            .persist_hard_state(HardState {
                current_term: 1,
                voted_for: None,
                commit_index: 1,
            })
            .expect("hard state persist should succeed");
        let mut snapshot_addresses = BTreeMap::new();
        snapshot_addresses.insert(1_u64, "http://snapshot-self:5999".to_owned());
        snapshot_addresses.insert(learner_id, learner_address.to_owned());
        // The KV state machine refuses to restore from an empty blob, so
        // produce a valid (but empty) KV snapshot for the data payload.
        let empty_kv_state = raft_kv::KvStateMachine::new().snapshot();
        let snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 1,
                last_included_term: 1,
                configuration: Configuration::single([1]),
                addresses: snapshot_addresses,
            },
            empty_kv_state,
        );
        storage
            .save_snapshot(snapshot)
            .expect("snapshot should save");
        storage.sync().expect("storage sync should succeed");
    }

    // Re-open storage: `recovered.snapshot` now carries the learner's
    // address. Spawn the server with bootstrap peer_addresses that
    // intentionally omit that learner.
    let storage = RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_dir)
        .expect("raft storage should reopen");

    let mut bootstrap_addresses = BTreeMap::new();
    bootstrap_addresses.insert(1_u64, "http://bootstrap-self:5001".to_owned());

    let server_config = RaftKvServerConfig::new(Config::new(1), Configuration::single([1]))
        .with_peer_addresses(bootstrap_addresses)
        .with_tick_interval(Duration::from_millis(5));

    let SpawnedServer {
        server,
        driver_handle,
        peer_outboxes: _,
        new_peer_outboxes: _,
    } = RaftKvServer::spawn(server_config, storage).expect("server should spawn");

    // The driver's address book is observable through `GetConfiguration`.
    // It must contain the learner the snapshot recorded.
    let snapshot_view = server
        .handle_get_configuration()
        .await
        .expect("get configuration should succeed");

    assert_eq!(
        snapshot_view.addresses.get(&learner_id).map(String::as_str),
        Some(learner_address),
        "driver should seed peer_addresses from snapshot.metadata.addresses; \
         got {:?}",
        snapshot_view.addresses
    );
    assert_eq!(
        snapshot_view.addresses.get(&1_u64).map(String::as_str),
        Some("http://bootstrap-self:5001"),
        "bootstrap peers.toml entries must still win for ids in both maps"
    );

    driver_handle.abort();
}

struct TestCluster {
    servers: Vec<RaftKvServer>,
    driver_handles: Vec<JoinHandle<()>>,
    forwarder_handles: Vec<JoinHandle<()>>,
    _storage_dirs: Vec<TempDir>,
}

impl TestCluster {
    async fn spawn(node_ids: Vec<NodeId>) -> Self {
        Self::spawn_with_driver_batch_size(node_ids, 64).await
    }

    async fn spawn_with_driver_batch_size(node_ids: Vec<NodeId>, driver_batch_size: usize) -> Self {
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
                .with_driver_batch_size(driver_batch_size);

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

    let deadline = Instant::now() + COMMAND_DEADLINE;
    let mut target_index: usize = 0;

    loop {
        let target_server = &servers[target_index];
        let outcome = target_server
            .handle_command(command.clone())
            .await
            .expect("driver should respond to client command");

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

async fn cluster_read_index_get(servers: &[RaftKvServer], key: &str) -> ClientReadIndexOutcome {
    let deadline = Instant::now() + READ_DEADLINE;
    let mut target_index: usize = 0;

    loop {
        let target_server = &servers[target_index];
        let outcome = target_server
            .handle_read_index_get(ClientReadIndexGet {
                key: key.to_owned(),
                read_id: 0,
            })
            .await
            .expect("driver should respond to read-index request");

        match outcome {
            ClientReadIndexOutcome::NotLeader { leader_id } => {
                target_index = follow_leader_hint(servers, leader_id, target_index);
                if Instant::now() >= deadline {
                    panic!("read-index never reached a leader before deadline");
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
        if let Some(found) = servers.iter().position(|server| server.node_id() == hint) {
            return found;
        }
    }

    (current_index + 1) % servers.len()
}
