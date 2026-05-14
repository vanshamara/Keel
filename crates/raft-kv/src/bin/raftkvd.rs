use std::env;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use raft_core::{Config, Configuration, NodeId};
use raft_kv::server::{
    run_peer_outbox_link, RaftKvServer, RaftKvServerConfig, ServerStartError, SpawnedServer,
};
use raft_storage::raft::RaftStorage;
use raft_transport::{
    load_peers_toml, ClusterConfigError, GrpcKvService, GrpcPeerService, PeerAddress,
    StaticClusterConfig,
};
use tonic::transport::Server;

const DEFAULT_TICK_INTERVAL: Duration = Duration::from_millis(10);
const DEFAULT_DRIVER_BATCH_SIZE: usize = 64;

const USAGE: &str = "\
Usage:
  raftkvd --id <node-id> --peers <peers.toml path> --data-dir <directory> --listen <host:port> [--tick-ms <millis>] [--driver-batch-size <n>]

All four named arguments are required. The node's URI in peers.toml is the
address that other peers will dial; --listen is the local bind address (often
0.0.0.0:<port> when running inside a container).
";

#[derive(Debug)]
struct RuntimeArgs {
    node_id: NodeId,
    peers_path: PathBuf,
    data_dir: PathBuf,
    listen_addr: SocketAddr,
    tick_interval: Duration,
    driver_batch_size: usize,
}

#[derive(Debug)]
enum ServerBootError {
    Usage(String),
    Cluster(ClusterConfigError),
    Storage(raft_storage::raft::RaftStorageError),
    StorageDir(std::io::Error),
    Start(ServerStartError),
    SelfNotInPeers { node_id: NodeId },
    Transport(tonic::transport::Error),
}

impl std::fmt::Display for ServerBootError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Usage(message) => write!(formatter, "{message}\n\n{USAGE}"),
            Self::Cluster(error) => write!(formatter, "cluster config error: {error}"),
            Self::Storage(error) => write!(formatter, "storage error: {error}"),
            Self::StorageDir(error) => {
                write!(formatter, "failed to create data directory: {error}")
            }
            Self::Start(error) => write!(formatter, "server start error: {error}"),
            Self::SelfNotInPeers { node_id } => {
                write!(
                    formatter,
                    "peers.toml does not declare an entry for node id {node_id}"
                )
            }
            Self::Transport(error) => write!(formatter, "gRPC server transport error: {error}"),
        }
    }
}

fn main() -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(built_runtime) => built_runtime,
        Err(error) => {
            eprintln!("raftkvd: failed to build tokio runtime: {error}");
            return ExitCode::from(2);
        }
    };

    runtime.block_on(async {
        match run_server_until_shutdown().await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("raftkvd: {error}");
                ExitCode::from(1)
            }
        }
    })
}

async fn run_server_until_shutdown() -> Result<(), ServerBootError> {
    let parsed_args = parse_args(env::args_os().skip(1))?;

    let cluster_config =
        load_peers_toml(&parsed_args.peers_path).map_err(ServerBootError::Cluster)?;
    let self_peer = find_self_peer(&cluster_config, parsed_args.node_id)?;
    let peer_ids: Vec<NodeId> = cluster_config
        .peers
        .iter()
        .map(|peer| peer.node_id)
        .collect();

    eprintln!(
        "raftkvd: starting node id {} at {} (advertised uri {})",
        parsed_args.node_id, parsed_args.listen_addr, self_peer.uri
    );

    std::fs::create_dir_all(&parsed_args.data_dir).map_err(ServerBootError::StorageDir)?;
    let wal_path = parsed_args.data_dir.join("wal");
    let snapshot_dir = parsed_args.data_dir.join("snapshots");
    std::fs::create_dir_all(&snapshot_dir).map_err(ServerBootError::StorageDir)?;

    let raft_storage = RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_dir)
        .map_err(ServerBootError::Storage)?;

    let node_config = Config::new(parsed_args.node_id);
    let configuration = Configuration::single(peer_ids);
    // Seed the address book from peers.toml. Runtime ConfChange entries
    // will register any additional addresses for nodes admitted later.
    let mut bootstrap_addresses: std::collections::BTreeMap<NodeId, String> =
        std::collections::BTreeMap::new();
    for peer in &cluster_config.peers {
        bootstrap_addresses.insert(peer.node_id, peer.uri.clone());
    }
    let server_config = RaftKvServerConfig::new(node_config, configuration)
        .with_tick_interval(parsed_args.tick_interval)
        .with_driver_batch_size(parsed_args.driver_batch_size)
        .with_peer_addresses(bootstrap_addresses);

    let SpawnedServer {
        server: raft_kv_server,
        driver_handle,
        peer_outboxes,
        mut new_peer_outboxes,
    } = RaftKvServer::spawn(server_config, raft_storage).map_err(ServerBootError::Start)?;

    for outbox in peer_outboxes {
        let remote_uri = if outbox.address.is_empty() {
            // Older bootstrap path: fall back to peers.toml lookup.
            match cluster_config
                .peers
                .iter()
                .find(|peer| peer.node_id == outbox.peer_id)
            {
                Some(remote_peer) => remote_peer.uri.clone(),
                None => {
                    eprintln!(
                        "raftkvd: cluster config has no uri for peer id {}, skipping link",
                        outbox.peer_id
                    );
                    continue;
                }
            }
        } else {
            outbox.address.clone()
        };
        tokio::spawn(run_peer_outbox_link(outbox, remote_uri));
    }

    // Drain runtime-admitted peer outboxes (from committed ConfChange entries)
    // and spawn a new outbox-link task for each. The task exits naturally when
    // the driver drops the new_peer_outboxes channel on shutdown.
    tokio::spawn(async move {
        while let Some(outbox) = new_peer_outboxes.recv().await {
            let remote_uri = outbox.address.clone();
            tokio::spawn(run_peer_outbox_link(outbox, remote_uri));
        }
    });

    let peer_service = GrpcPeerService::new(raft_kv_server.clone()).into_server();
    let kv_service = GrpcKvService::new(raft_kv_server).into_server();

    eprintln!(
        "raftkvd: serving Raft + KV gRPC services on {}",
        parsed_args.listen_addr
    );

    let shutdown_signal = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            eprintln!("raftkvd: failed to install ctrl-c handler: {error}");
        }
        eprintln!("raftkvd: shutdown signal received, draining server");
    };

    let serve_outcome = Server::builder()
        .add_service(peer_service)
        .add_service(kv_service)
        .serve_with_shutdown(parsed_args.listen_addr, shutdown_signal)
        .await;

    driver_handle.abort();

    if let Err(transport_error) = serve_outcome {
        eprintln!("raftkvd: gRPC server terminated with transport error: {transport_error:?}");
        return Err(ServerBootError::Transport(transport_error));
    }

    Ok(())
}

fn parse_args(
    raw_arguments: impl IntoIterator<Item = OsString>,
) -> Result<RuntimeArgs, ServerBootError> {
    let mut node_id: Option<NodeId> = None;
    let mut peers_path: Option<PathBuf> = None;
    let mut data_dir: Option<PathBuf> = None;
    let mut listen_addr: Option<SocketAddr> = None;
    let mut tick_interval: Duration = DEFAULT_TICK_INTERVAL;
    let mut driver_batch_size: usize = DEFAULT_DRIVER_BATCH_SIZE;

    let mut iter = raw_arguments.into_iter();
    while let Some(raw_flag) = iter.next() {
        let Some(flag_text) = raw_flag.to_str().map(str::to_owned) else {
            return Err(ServerBootError::Usage(format!(
                "argument is not valid UTF-8: {raw_flag:?}"
            )));
        };

        match flag_text.as_str() {
            "--id" | "--node-id" => {
                let value_text = take_string_argument(&flag_text, iter.next())?;
                let parsed_id: NodeId = value_text.parse().map_err(|_| {
                    ServerBootError::Usage(format!(
                        "expected an unsigned integer node id, got `{value_text}`"
                    ))
                })?;
                node_id = Some(parsed_id);
            }
            "--peers" => {
                let value = take_path_argument(&flag_text, iter.next())?;
                peers_path = Some(value);
            }
            "--data-dir" => {
                let value = take_path_argument(&flag_text, iter.next())?;
                data_dir = Some(value);
            }
            "--listen" => {
                let value_text = take_string_argument(&flag_text, iter.next())?;
                let parsed_addr: SocketAddr = value_text.parse().map_err(|error| {
                    ServerBootError::Usage(format!(
                        "expected a socket address for --listen, got `{value_text}`: {error}"
                    ))
                })?;
                listen_addr = Some(parsed_addr);
            }
            "--tick-ms" => {
                let value_text = take_string_argument(&flag_text, iter.next())?;
                let tick_millis: u64 = value_text.parse().map_err(|_| {
                    ServerBootError::Usage(format!(
                        "expected an unsigned integer tick interval in ms, got `{value_text}`"
                    ))
                })?;
                tick_interval = Duration::from_millis(tick_millis);
            }
            "--driver-batch-size" => {
                let value_text = take_string_argument(&flag_text, iter.next())?;
                driver_batch_size = value_text.parse::<usize>().map_err(|_| {
                    ServerBootError::Usage(format!(
                        "expected a positive integer driver batch size, got `{value_text}`"
                    ))
                })?;
                if driver_batch_size == 0 {
                    return Err(ServerBootError::Usage(
                        "--driver-batch-size must be at least 1".to_owned(),
                    ));
                }
            }
            "--help" | "-h" => {
                return Err(ServerBootError::Usage(String::new()));
            }
            other_flag => {
                return Err(ServerBootError::Usage(format!(
                    "unknown argument `{other_flag}`"
                )));
            }
        }
    }

    let node_id = node_id.ok_or_else(|| ServerBootError::Usage("missing --id".to_owned()))?;
    let peers_path =
        peers_path.ok_or_else(|| ServerBootError::Usage("missing --peers".to_owned()))?;
    let data_dir =
        data_dir.ok_or_else(|| ServerBootError::Usage("missing --data-dir".to_owned()))?;
    let listen_addr =
        listen_addr.ok_or_else(|| ServerBootError::Usage("missing --listen".to_owned()))?;

    Ok(RuntimeArgs {
        node_id,
        peers_path,
        data_dir,
        listen_addr,
        tick_interval,
        driver_batch_size,
    })
}

fn find_self_peer(
    cluster_config: &StaticClusterConfig,
    node_id: NodeId,
) -> Result<&PeerAddress, ServerBootError> {
    cluster_config
        .peers
        .iter()
        .find(|peer| peer.node_id == node_id)
        .ok_or(ServerBootError::SelfNotInPeers { node_id })
}

fn take_string_argument(
    flag_text: &str,
    next_argument: Option<OsString>,
) -> Result<String, ServerBootError> {
    let raw_value = next_argument
        .ok_or_else(|| ServerBootError::Usage(format!("flag `{flag_text}` requires a value")))?;
    raw_value.into_string().map_err(|invalid_argument| {
        ServerBootError::Usage(format!(
            "value for `{flag_text}` is not valid UTF-8: {invalid_argument:?}"
        ))
    })
}

fn take_path_argument(
    flag_text: &str,
    next_argument: Option<OsString>,
) -> Result<PathBuf, ServerBootError> {
    let raw_value = next_argument
        .ok_or_else(|| ServerBootError::Usage(format!("flag `{flag_text}` requires a value")))?;

    Ok(PathBuf::from(raw_value))
}
