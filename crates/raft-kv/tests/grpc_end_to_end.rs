use std::net::SocketAddr;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use raft_core::{ConfChangeSpec, Config, Configuration, NodeId};
use raft_kv::server::{run_peer_outbox_link, RaftKvServer, RaftKvServerConfig, SpawnedServer};
use raft_storage::raft::RaftStorage;
use raft_transport::{
    ClientConfChangeOutcome, ClientConfChangeProposal, ClientKvCommand, ClientKvCommandOutcome,
    ClientKvOp, ClientReadIndexGet, ClientReadIndexOutcome, GrpcKvClient, GrpcKvService,
    GrpcPeerService, PeerAddress,
};
use tempfile::TempDir;
use tokio::sync::{oneshot, Mutex};
use tokio::task::JoinHandle;
use tonic::transport::Server;

const PUTS_AND_GETS_PER_TEST: u64 = 30;
const OPERATION_DEADLINE: Duration = Duration::from_secs(15);
const CLIENT_RETRY_DELAY: Duration = Duration::from_millis(50);
const SERVER_BOOT_DEADLINE: Duration = Duration::from_secs(5);
static GRPC_TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_grpc_cluster_serves_puts_and_consistent_reads() {
    let _test_guard = grpc_test_lock().lock().await;
    let cluster = GrpcCluster::spawn(vec![1, 2, 3]).await;

    for sequence_index in 1..=PUTS_AND_GETS_PER_TEST {
        let key_text = format!("key-{sequence_index:03}");
        let value_text = format!("value-{sequence_index:03}");

        let put_outcome = retry_put(
            &cluster.peers,
            sequence_index,
            1,
            &key_text,
            value_text.as_bytes(),
        )
        .await;

        assert!(
            matches!(put_outcome, ClientKvCommandOutcome::Value(None)),
            "put {key_text} returned unexpected outcome {put_outcome:?}"
        );
    }

    for sequence_index in 1..=PUTS_AND_GETS_PER_TEST {
        let key_text = format!("key-{sequence_index:03}");
        let expected_value_text = format!("value-{sequence_index:03}");

        let read_outcome = retry_read_index_get(&cluster.peers, &key_text).await;
        match read_outcome {
            ClientReadIndexOutcome::Value(Some(returned_bytes)) => {
                assert_eq!(
                    returned_bytes,
                    expected_value_text.as_bytes(),
                    "ReadIndex returned wrong value for {key_text}"
                );
            }
            other => panic!("ReadIndex for {key_text} unexpected: {other:?}"),
        }
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_grpc_cluster_caches_duplicate_sequence_through_real_wire() {
    let _test_guard = grpc_test_lock().lock().await;
    let cluster = GrpcCluster::spawn(vec![1, 2, 3]).await;

    let first_put = retry_put(&cluster.peers, 9001, 1, "lock", b"first").await;
    assert!(
        matches!(first_put, ClientKvCommandOutcome::Value(None)),
        "first put unexpected: {first_put:?}"
    );

    let duplicate_put = retry_put(&cluster.peers, 9001, 1, "lock", b"second").await;
    assert!(
        matches!(duplicate_put, ClientKvCommandOutcome::Value(None)),
        "duplicate put with stale sequence should replay the cached result, got {duplicate_put:?}"
    );

    let read_outcome = retry_read_index_get(&cluster.peers, "lock").await;
    match read_outcome {
        ClientReadIndexOutcome::Value(Some(returned_bytes)) => {
            assert_eq!(returned_bytes, b"first");
        }
        other => panic!("ReadIndex unexpected: {other:?}"),
    }

    cluster.shutdown().await;
}

fn grpc_test_lock() -> &'static Mutex<()> {
    GRPC_TEST_LOCK.get_or_init(|| Mutex::new(()))
}

struct GrpcCluster {
    peers: Vec<PeerAddress>,
    server_handles: Vec<JoinHandle<()>>,
    driver_handles: Vec<JoinHandle<()>>,
    peer_link_handles: Vec<JoinHandle<()>>,
    shutdown_senders: Vec<oneshot::Sender<()>>,
    _storage_dirs: Vec<TempDir>,
}

impl GrpcCluster {
    async fn spawn(node_ids: Vec<NodeId>) -> Self {
        let listen_addrs = allocate_local_addrs(node_ids.len());
        let peers: Vec<PeerAddress> = node_ids
            .iter()
            .zip(&listen_addrs)
            .map(|(node_id, listen_addr)| PeerAddress {
                node_id: *node_id,
                uri: format!("http://{listen_addr}"),
            })
            .collect();

        let mut storage_dirs: Vec<TempDir> = Vec::with_capacity(node_ids.len());
        let mut server_handles: Vec<JoinHandle<()>> = Vec::with_capacity(node_ids.len());
        let mut driver_handles: Vec<JoinHandle<()>> = Vec::with_capacity(node_ids.len());
        let mut peer_link_handles: Vec<JoinHandle<()>> = Vec::new();
        let mut shutdown_senders: Vec<oneshot::Sender<()>> = Vec::with_capacity(node_ids.len());

        for (node_index, node_id) in node_ids.iter().enumerate() {
            let storage_dir = TempDir::new().expect("temp dir should be created");
            let wal_path = storage_dir.path().join("wal");
            let snapshot_dir = storage_dir.path().join("snapshots");
            std::fs::create_dir_all(&snapshot_dir).expect("snapshot directory should be created");

            let storage = RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_dir)
                .expect("raft storage should open");

            let node_config = Config::new(*node_id);
            let configuration = Configuration::single(node_ids.clone());
            let server_config = RaftKvServerConfig::new(node_config, configuration)
                .with_tick_interval(Duration::from_millis(5));

            let SpawnedServer {
                server: raft_kv_server,
                driver_handle,
                peer_outboxes,
                mut new_peer_outboxes,
            } = RaftKvServer::spawn(server_config, storage).expect("server should spawn");

            for outbox in peer_outboxes {
                let remote_peer = peers
                    .iter()
                    .find(|peer| peer.node_id == outbox.peer_id)
                    .expect("peer uri should exist for outbox");
                peer_link_handles.push(tokio::spawn(run_peer_outbox_link(
                    outbox,
                    remote_peer.uri.clone(),
                )));
            }

            // Drain any peer outboxes that ConfChange-applied entries create
            // at runtime so the driver's bounded channel does not back up.
            peer_link_handles.push(tokio::spawn(async move {
                while let Some(outbox) = new_peer_outboxes.recv().await {
                    let remote_uri = outbox.address.clone();
                    tokio::spawn(run_peer_outbox_link(outbox, remote_uri));
                }
            }));

            let peer_service = GrpcPeerService::new(raft_kv_server.clone()).into_server();
            let kv_service = GrpcKvService::new(raft_kv_server).into_server();
            let listen_addr = listen_addrs[node_index];
            let (shutdown_sender, shutdown_receiver) = oneshot::channel::<()>();

            let server_handle = tokio::spawn(async move {
                let shutdown_signal = async move {
                    let _ = shutdown_receiver.await;
                };

                let _ = Server::builder()
                    .add_service(peer_service)
                    .add_service(kv_service)
                    .serve_with_shutdown(listen_addr, shutdown_signal)
                    .await;
            });

            storage_dirs.push(storage_dir);
            server_handles.push(server_handle);
            driver_handles.push(driver_handle);
            shutdown_senders.push(shutdown_sender);
        }

        wait_until_all_peers_accept_connections(&peers).await;

        Self {
            peers,
            server_handles,
            driver_handles,
            peer_link_handles,
            shutdown_senders,
            _storage_dirs: storage_dirs,
        }
    }

    async fn shutdown(self) {
        for sender in self.shutdown_senders {
            let _ = sender.send(());
        }
        for handle in self.peer_link_handles {
            handle.abort();
        }
        for handle in self.driver_handles {
            handle.abort();
        }
        for handle in self.server_handles {
            let _ = handle.await;
        }
    }
}

fn allocate_local_addrs(count: usize) -> Vec<SocketAddr> {
    let mut bound_listeners: Vec<std::net::TcpListener> = Vec::with_capacity(count);
    let mut allocated_addrs: Vec<SocketAddr> = Vec::with_capacity(count);

    for _ in 0..count {
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("should bind ephemeral port");
        let local_addr = listener
            .local_addr()
            .expect("listener should have local addr");
        bound_listeners.push(listener);
        allocated_addrs.push(local_addr);
    }

    drop(bound_listeners);
    allocated_addrs
}

async fn wait_until_all_peers_accept_connections(peers: &[PeerAddress]) {
    let deadline = Instant::now() + SERVER_BOOT_DEADLINE;

    for peer in peers {
        loop {
            if Instant::now() >= deadline {
                panic!(
                    "peer {} at {} did not accept gRPC connections before boot deadline",
                    peer.node_id, peer.uri
                );
            }

            match GrpcKvClient::connect(peer.uri.clone()).await {
                Ok(_connected_client) => break,
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            }
        }
    }
}

async fn retry_put(
    peers: &[PeerAddress],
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

    let deadline = Instant::now() + OPERATION_DEADLINE;
    let mut peer_index: usize = 0;

    loop {
        let remaining = remaining_before(
            deadline,
            format!("retry_put exhausted deadline for key {key}"),
        );

        let peer = &peers[peer_index];
        let mut client = match GrpcKvClient::connect(peer.uri.clone()).await {
            Ok(connected_client) => connected_client,
            Err(_) => {
                peer_index = (peer_index + 1) % peers.len();
                tokio::time::sleep(CLIENT_RETRY_DELAY).await;
                continue;
            }
        };

        match tokio::time::timeout(remaining, client.send_command(command.clone())).await {
            Ok(Ok(ClientKvCommandOutcome::NotLeader { leader_id })) => {
                peer_index = follow_leader_hint(peers, leader_id, peer_index);
                tokio::time::sleep(CLIENT_RETRY_DELAY).await;
            }
            Ok(Ok(outcome)) => return outcome,
            Ok(Err(_)) | Err(_) => {
                peer_index = (peer_index + 1) % peers.len();
                tokio::time::sleep(CLIENT_RETRY_DELAY).await;
            }
        }
    }
}

async fn retry_read_index_get(peers: &[PeerAddress], key: &str) -> ClientReadIndexOutcome {
    let request_template = ClientReadIndexGet {
        key: key.to_owned(),
        read_id: 0,
    };

    let deadline = Instant::now() + OPERATION_DEADLINE;
    let mut peer_index: usize = 0;

    loop {
        let remaining = remaining_before(
            deadline,
            format!("retry_read_index_get exhausted deadline for key {key}"),
        );

        let peer = &peers[peer_index];
        let mut client = match GrpcKvClient::connect(peer.uri.clone()).await {
            Ok(connected_client) => connected_client,
            Err(_) => {
                peer_index = (peer_index + 1) % peers.len();
                tokio::time::sleep(CLIENT_RETRY_DELAY).await;
                continue;
            }
        };

        match tokio::time::timeout(
            remaining,
            client.send_read_index_get(request_template.clone()),
        )
        .await
        {
            Ok(Ok(ClientReadIndexOutcome::NotLeader { leader_id })) => {
                peer_index = follow_leader_hint(peers, leader_id, peer_index);
                tokio::time::sleep(CLIENT_RETRY_DELAY).await;
            }
            Ok(Ok(outcome)) => return outcome,
            Ok(Err(_)) | Err(_) => {
                peer_index = (peer_index + 1) % peers.len();
                tokio::time::sleep(CLIENT_RETRY_DELAY).await;
            }
        }
    }
}

fn remaining_before(deadline: Instant, timeout_message: String) -> Duration {
    let now = Instant::now();
    if now >= deadline {
        panic!("{timeout_message}");
    }

    deadline.saturating_duration_since(now)
}

fn follow_leader_hint(
    peers: &[PeerAddress],
    leader_id: Option<NodeId>,
    current_index: usize,
) -> usize {
    if let Some(hint) = leader_id {
        if let Some(found_index) = peers.iter().position(|peer| peer.node_id == hint) {
            return found_index;
        }
    }

    (current_index + 1) % peers.len()
}

/// Push a `ProposeConfChange` over real gRPC against the cluster, following
/// `NotLeader` hints until either the proposal commits or the deadline
/// expires. Used by Phase 4 integration tests.
async fn retry_propose_conf_change(
    peers: &[PeerAddress],
    spec: ConfChangeSpec,
) -> ClientConfChangeOutcome {
    let deadline = Instant::now() + OPERATION_DEADLINE;
    let proposal = ClientConfChangeProposal { spec };
    let mut peer_index = 0;

    loop {
        let remaining = remaining_before(
            deadline,
            "retry_propose_conf_change exhausted deadline".to_owned(),
        );

        let peer = &peers[peer_index];
        let mut client = match GrpcKvClient::connect(peer.uri.clone()).await {
            Ok(connected) => connected,
            Err(_) => {
                peer_index = (peer_index + 1) % peers.len();
                tokio::time::sleep(CLIENT_RETRY_DELAY).await;
                continue;
            }
        };
        match tokio::time::timeout(remaining, client.send_propose_conf_change(proposal.clone()))
            .await
        {
            Ok(Ok(ClientConfChangeOutcome::NotLeader { leader_id })) => {
                peer_index = follow_leader_hint(peers, leader_id, peer_index);
                tokio::time::sleep(CLIENT_RETRY_DELAY).await;
            }
            Ok(Ok(outcome)) => return outcome,
            Ok(Err(_)) | Err(_) => {
                peer_index = (peer_index + 1) % peers.len();
                tokio::time::sleep(CLIENT_RETRY_DELAY).await;
            }
        }
    }
}

async fn wait_for_learner_configuration_snapshot(
    peers: &[PeerAddress],
    learner_id: NodeId,
    learner_address: &str,
) -> raft_transport::ClusterConfigurationSnapshot {
    let deadline = Instant::now() + OPERATION_DEADLINE;
    let mut peer_index = 0;
    let mut last_snapshot: Option<raft_transport::ClusterConfigurationSnapshot> = None;
    loop {
        let remaining = remaining_before(
            deadline,
            format!(
                "wait_for_learner_configuration_snapshot exhausted deadline; last snapshot: {last_snapshot:?}"
            ),
        );

        let peer = &peers[peer_index];
        match GrpcKvClient::connect(peer.uri.clone()).await {
            Ok(mut client) => {
                match tokio::time::timeout(remaining, client.get_configuration()).await {
                    Ok(Ok(snapshot)) => {
                        let learner_present = snapshot.learners.contains(&learner_id);
                        let address_present =
                            snapshot.addresses.get(&learner_id).map(String::as_str)
                                == Some(learner_address);
                        let single_config = snapshot.voters_outgoing.is_empty();

                        if learner_present && address_present && single_config {
                            return snapshot;
                        }

                        last_snapshot = Some(snapshot);
                        peer_index = (peer_index + 1) % peers.len();
                        tokio::time::sleep(CLIENT_RETRY_DELAY).await;
                    }
                    Ok(Err(_)) | Err(_) => {
                        peer_index = (peer_index + 1) % peers.len();
                        tokio::time::sleep(CLIENT_RETRY_DELAY).await;
                    }
                }
            }
            Err(_) => {
                peer_index = (peer_index + 1) % peers.len();
                tokio::time::sleep(CLIENT_RETRY_DELAY).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_propose_conf_change_admits_a_new_learner_over_the_wire() {
    let _test_guard = grpc_test_lock().lock().await;
    let cluster = GrpcCluster::spawn(vec![1, 2, 3]).await;

    // The committee starts as voters {1, 2, 3}. Admit node 99 as a learner
    // via the real gRPC RPC; the address points at an unbound port so the
    // outbox-link task can never actually reach the new node, but the
    // existing 3 voters can still commit the membership entry on their own.
    let outcome = retry_propose_conf_change(
        &cluster.peers,
        ConfChangeSpec::AddLearner {
            id: 99,
            address: "http://127.0.0.1:1".to_owned(),
        },
    )
    .await;
    assert!(
        matches!(outcome, ClientConfChangeOutcome::Committed { .. }),
        "AddLearner should commit over gRPC: got {outcome:?}"
    );

    // GetConfiguration is a local snapshot RPC. Wait until at least one
    // server has applied the committed membership entry.
    let snapshot =
        wait_for_learner_configuration_snapshot(&cluster.peers, 99, "http://127.0.0.1:1").await;
    assert!(
        snapshot.learners.contains(&99),
        "configuration should list node 99 as a learner: {:?}",
        snapshot.learners
    );
    assert!(
        snapshot.voters_outgoing.is_empty(),
        "AddLearner should not produce a joint configuration"
    );
    assert_eq!(
        snapshot.addresses.get(&99).map(String::as_str),
        Some("http://127.0.0.1:1"),
        "GetConfiguration should expose the new learner's address"
    );

    cluster.shutdown().await;
}
