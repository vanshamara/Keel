use std::collections::BTreeSet;
use std::env;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use raft_core::{ConfChangeSpec, NodeId};
use raft_transport::{
    load_peers_toml, ClientConfChangeOutcome, ClientConfChangeProposal, ClientKvCommand,
    ClientKvCommandOutcome, ClientKvOp, ClientReadIndexGet, ClientReadIndexOutcome,
    ClusterConfigError, GrpcKvClient, PeerAddress, StaticClusterConfig,
};

const DEFAULT_MAX_ATTEMPTS: usize = 12;
const RETRY_DELAY: Duration = Duration::from_millis(100);
const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_millis(3000);

const USAGE: &str = "\
Usage:
  raftkvctl --peers <peers.toml path> [--client-id <id>] [--max-attempts <n>] [--rpc-timeout <ms>] <command> [args...]

KV Commands:
  get <key>                      Read the value of <key> via ReadIndex (linearizable).
  put <key> <value>              Write <value> at <key>; prints the previous value if any.
  delete <key>                   Remove <key>; prints the previous value if any.
  cas <key> <expected> <value>   Set <key>=<value> only if the current value is <expected>.

Membership Commands:
  conf list                      Print the cluster's current voter/learner sets.
  conf add-learner <id> <uri>    Admit a new non-voting learner at <uri>.
  conf promote <id>              Promote an existing learner to a voting member.
  conf remove <id>               Remove a voter or learner from the cluster.

By default each invocation uses a fresh client id derived from the current
time and process id, so retries within a single invocation are deduplicated
but separate invocations are treated as independent clients. Pass --client-id
explicitly when the caller manages dedup state externally.

--rpc-timeout bounds each individual connect attempt and each individual RPC
call (milliseconds, default 3000). A leader that has lost quorum will accept
the request and hold it open indefinitely while it waits for heartbeat acks
that will never arrive; this timeout makes the CLI cycle to the next peer
instead of hanging.
";

#[derive(Debug)]
enum CliCommand {
    Get {
        key: String,
    },
    Put {
        key: String,
        value: Vec<u8>,
    },
    Delete {
        key: String,
    },
    CompareAndSwap {
        key: String,
        expected: Vec<u8>,
        value: Vec<u8>,
    },
    ConfList,
    ConfAddLearner {
        id: NodeId,
        address: String,
    },
    ConfPromote {
        id: NodeId,
    },
    ConfRemove {
        id: NodeId,
    },
}

#[derive(Debug)]
struct CliArgs {
    peers_path: PathBuf,
    client_id: u64,
    max_attempts: usize,
    rpc_timeout: Duration,
    command: CliCommand,
}

#[derive(Debug)]
enum ClientCliError {
    Usage(String),
    Cluster(ClusterConfigError),
    NoPeers,
    Exhausted {
        attempts: usize,
        last_status: String,
    },
    StaleSequence {
        client_id: u64,
        sequence: u64,
        last_sequence: u64,
    },
}

impl std::fmt::Display for ClientCliError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Usage(message) => write!(formatter, "{message}\n\n{USAGE}"),
            Self::Cluster(error) => write!(formatter, "cluster config error: {error}"),
            Self::NoPeers => write!(formatter, "peers.toml declared no peers"),
            Self::Exhausted {
                attempts,
                last_status,
            } => {
                write!(
                    formatter,
                    "gave up after {attempts} attempts; last status: {last_status}"
                )
            }
            Self::StaleSequence {
                client_id,
                sequence,
                last_sequence,
            } => {
                write!(
                    formatter,
                    "server reported stale sequence for client {client_id}: sent={sequence}, last_seen={last_sequence}"
                )
            }
        }
    }
}

fn main() -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(built_runtime) => built_runtime,
        Err(error) => {
            eprintln!("raftkvctl: failed to build tokio runtime: {error}");
            return ExitCode::from(2);
        }
    };

    runtime.block_on(async {
        match run_client_command().await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("raftkvctl: {error}");
                ExitCode::from(1)
            }
        }
    })
}

async fn run_client_command() -> Result<(), ClientCliError> {
    let parsed_args = parse_args(env::args_os().skip(1))?;

    let cluster_config =
        load_peers_toml(&parsed_args.peers_path).map_err(ClientCliError::Cluster)?;

    if cluster_config.peers.is_empty() {
        return Err(ClientCliError::NoPeers);
    }

    match parsed_args.command {
        CliCommand::Get { key } => {
            let outcome = read_index_get_with_retry(
                &cluster_config,
                key.clone(),
                parsed_args.max_attempts,
                parsed_args.rpc_timeout,
            )
            .await?;
            print_read_index_outcome(&key, outcome);
        }
        CliCommand::Put { key, value } => {
            let command_op = ClientKvOp::Put {
                key: key.clone(),
                value,
            };
            let outcome = submit_command_with_retry(
                &cluster_config,
                parsed_args.client_id,
                1,
                command_op,
                parsed_args.max_attempts,
                parsed_args.rpc_timeout,
            )
            .await?;
            print_command_outcome("put", &key, outcome)?;
        }
        CliCommand::Delete { key } => {
            let command_op = ClientKvOp::Delete { key: key.clone() };
            let outcome = submit_command_with_retry(
                &cluster_config,
                parsed_args.client_id,
                1,
                command_op,
                parsed_args.max_attempts,
                parsed_args.rpc_timeout,
            )
            .await?;
            print_command_outcome("delete", &key, outcome)?;
        }
        CliCommand::CompareAndSwap {
            key,
            expected,
            value,
        } => {
            let command_op = ClientKvOp::CompareAndSwap {
                key: key.clone(),
                expected: Some(expected),
                value,
            };
            let outcome = submit_command_with_retry(
                &cluster_config,
                parsed_args.client_id,
                1,
                command_op,
                parsed_args.max_attempts,
                parsed_args.rpc_timeout,
            )
            .await?;
            print_command_outcome("cas", &key, outcome)?;
        }
        CliCommand::ConfList => {
            let snapshot = get_configuration_with_retry(
                &cluster_config,
                parsed_args.max_attempts,
                parsed_args.rpc_timeout,
            )
            .await?;
            print_configuration_snapshot(&snapshot);
        }
        CliCommand::ConfAddLearner { id, address } => {
            let spec = ConfChangeSpec::AddLearner { id, address };
            let outcome = propose_conf_change_with_retry(
                &cluster_config,
                spec,
                parsed_args.max_attempts,
                parsed_args.rpc_timeout,
            )
            .await?;
            print_conf_change_outcome("add-learner", outcome)?;
        }
        CliCommand::ConfPromote { id } => {
            let spec = ConfChangeSpec::Promote { id };
            let outcome = propose_conf_change_with_retry(
                &cluster_config,
                spec,
                parsed_args.max_attempts,
                parsed_args.rpc_timeout,
            )
            .await?;
            print_conf_change_outcome("promote", outcome)?;
        }
        CliCommand::ConfRemove { id } => {
            let spec = ConfChangeSpec::Remove { id };
            let outcome = propose_conf_change_with_retry(
                &cluster_config,
                spec,
                parsed_args.max_attempts,
                parsed_args.rpc_timeout,
            )
            .await?;
            print_conf_change_outcome("remove", outcome)?;
        }
    }

    Ok(())
}

async fn propose_conf_change_with_retry(
    cluster_config: &StaticClusterConfig,
    spec: ConfChangeSpec,
    max_attempts: usize,
    rpc_timeout: Duration,
) -> Result<ClientConfChangeOutcome, ClientCliError> {
    let proposal = ClientConfChangeProposal { spec };
    let mut target_peer_index: usize = 0;
    let mut last_status_text = String::from("no attempt made");

    for _attempt in 0..max_attempts {
        let target_peer = &cluster_config.peers[target_peer_index];
        let mut client =
            match tokio::time::timeout(rpc_timeout, GrpcKvClient::connect(target_peer.uri.clone()))
                .await
            {
                Ok(Ok(connected_client)) => connected_client,
                Ok(Err(error)) => {
                    last_status_text = format!(
                        "connect to {} ({}) failed: {error}",
                        target_peer.node_id, target_peer.uri
                    );
                    target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
                Err(_) => {
                    last_status_text = format!(
                        "connect to {} ({}) timed out after {:?}",
                        target_peer.node_id, target_peer.uri, rpc_timeout
                    );
                    target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
            };
        match tokio::time::timeout(
            rpc_timeout,
            client.send_propose_conf_change(proposal.clone()),
        )
        .await
        {
            Ok(Ok(ClientConfChangeOutcome::NotLeader { leader_id })) => {
                target_peer_index =
                    follow_leader_hint(&cluster_config.peers, leader_id, target_peer_index);
                last_status_text = format!("peer reported NotLeader (hint={leader_id:?})");
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Ok(Ok(outcome)) => return Ok(outcome),
            Ok(Err(error)) => {
                last_status_text = format!("peer {} returned error: {error}", target_peer.node_id);
                target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Err(_) => {
                last_status_text = format!(
                    "peer {} did not respond within {:?} (likely leader without quorum)",
                    target_peer.node_id, rpc_timeout
                );
                target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                tokio::time::sleep(RETRY_DELAY).await;
            }
        }
    }

    Err(ClientCliError::Exhausted {
        attempts: max_attempts,
        last_status: last_status_text,
    })
}

async fn get_configuration_with_retry(
    cluster_config: &StaticClusterConfig,
    max_attempts: usize,
    rpc_timeout: Duration,
) -> Result<raft_transport::ClusterConfigurationSnapshot, ClientCliError> {
    let mut target_peer_index: usize = 0;
    let mut last_status_text = String::from("no attempt made");

    for _attempt in 0..max_attempts {
        let target_peer = &cluster_config.peers[target_peer_index];
        let mut client =
            match tokio::time::timeout(rpc_timeout, GrpcKvClient::connect(target_peer.uri.clone()))
                .await
            {
                Ok(Ok(connected_client)) => connected_client,
                Ok(Err(error)) => {
                    last_status_text = format!(
                        "connect to {} ({}) failed: {error}",
                        target_peer.node_id, target_peer.uri
                    );
                    target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
                Err(_) => {
                    last_status_text = format!(
                        "connect to {} ({}) timed out after {:?}",
                        target_peer.node_id, target_peer.uri, rpc_timeout
                    );
                    target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
            };
        match tokio::time::timeout(rpc_timeout, client.get_configuration()).await {
            Ok(Ok(snapshot)) => return Ok(snapshot),
            Ok(Err(error)) => {
                last_status_text = format!("peer {} returned error: {error}", target_peer.node_id);
                target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Err(_) => {
                last_status_text = format!(
                    "peer {} did not respond within {:?}",
                    target_peer.node_id, rpc_timeout
                );
                target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                tokio::time::sleep(RETRY_DELAY).await;
            }
        }
    }

    Err(ClientCliError::Exhausted {
        attempts: max_attempts,
        last_status: last_status_text,
    })
}

fn print_conf_change_outcome(
    command_name: &str,
    outcome: ClientConfChangeOutcome,
) -> Result<(), ClientCliError> {
    match outcome {
        ClientConfChangeOutcome::Committed { log_index } => {
            println!("ok (conf {command_name}): committed at log index {log_index}");
            Ok(())
        }
        ClientConfChangeOutcome::NotLeader { leader_id } => Err(ClientCliError::Exhausted {
            attempts: 1,
            last_status: format!("server reported NotLeader (hint={leader_id:?})"),
        }),
        ClientConfChangeOutcome::Rejected { reason } => Err(ClientCliError::Exhausted {
            attempts: 1,
            last_status: format!("conf change rejected: {reason:?}"),
        }),
    }
}

fn print_configuration_snapshot(snapshot: &raft_transport::ClusterConfigurationSnapshot) {
    let joint = !snapshot.voters_outgoing.is_empty();
    println!("phase: {}", if joint { "joint" } else { "single" });
    println!("voters: {:?}", snapshot.voters);
    if joint {
        println!("voters_outgoing: {:?}", snapshot.voters_outgoing);
    }
    println!("learners: {:?}", snapshot.learners);
    println!("addresses:");
    for (id, uri) in visible_configuration_addresses(snapshot) {
        println!("  {id} -> {uri}");
    }
}

fn visible_configuration_addresses(
    snapshot: &raft_transport::ClusterConfigurationSnapshot,
) -> Vec<(NodeId, &String)> {
    let active_nodes = active_configuration_node_ids(snapshot);
    snapshot
        .addresses
        .iter()
        .filter_map(|(id, uri)| {
            if active_nodes.contains(id) {
                Some((*id, uri))
            } else {
                None
            }
        })
        .collect()
}

fn active_configuration_node_ids(
    snapshot: &raft_transport::ClusterConfigurationSnapshot,
) -> BTreeSet<NodeId> {
    let mut active_nodes = BTreeSet::new();
    active_nodes.extend(snapshot.voters.iter().copied());
    active_nodes.extend(snapshot.voters_outgoing.iter().copied());
    active_nodes.extend(snapshot.learners.iter().copied());
    active_nodes
}

async fn submit_command_with_retry(
    cluster_config: &StaticClusterConfig,
    client_id: u64,
    sequence: u64,
    op: ClientKvOp,
    max_attempts: usize,
    rpc_timeout: Duration,
) -> Result<ClientKvCommandOutcome, ClientCliError> {
    let command = ClientKvCommand {
        client_id,
        sequence,
        op,
    };

    let mut target_peer_index: usize = 0;
    let mut last_status_text = String::from("no attempt made");

    for _attempt in 0..max_attempts {
        let target_peer = &cluster_config.peers[target_peer_index];

        let mut client =
            match tokio::time::timeout(rpc_timeout, GrpcKvClient::connect(target_peer.uri.clone()))
                .await
            {
                Ok(Ok(connected_client)) => connected_client,
                Ok(Err(error)) => {
                    last_status_text = format!(
                        "connect to {} ({}) failed: {error}",
                        target_peer.node_id, target_peer.uri
                    );
                    target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
                Err(_) => {
                    last_status_text = format!(
                        "connect to {} ({}) timed out after {:?}",
                        target_peer.node_id, target_peer.uri, rpc_timeout
                    );
                    target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
            };

        match tokio::time::timeout(rpc_timeout, client.send_command(command.clone())).await {
            Ok(Ok(ClientKvCommandOutcome::NotLeader { leader_id })) => {
                target_peer_index =
                    follow_leader_hint(&cluster_config.peers, leader_id, target_peer_index);
                last_status_text = format!("peer reported NotLeader (hint={leader_id:?})");
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Ok(Ok(outcome)) => return Ok(outcome),
            Ok(Err(error)) => {
                last_status_text = format!("peer {} returned error: {error}", target_peer.node_id);
                target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Err(_) => {
                last_status_text = format!(
                    "peer {} did not respond within {:?} (likely leader without quorum)",
                    target_peer.node_id, rpc_timeout
                );
                target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                tokio::time::sleep(RETRY_DELAY).await;
            }
        }
    }

    Err(ClientCliError::Exhausted {
        attempts: max_attempts,
        last_status: last_status_text,
    })
}

async fn read_index_get_with_retry(
    cluster_config: &StaticClusterConfig,
    key: String,
    max_attempts: usize,
    rpc_timeout: Duration,
) -> Result<ClientReadIndexOutcome, ClientCliError> {
    let read_id = derive_unique_id();

    let mut target_peer_index: usize = 0;
    let mut last_status_text = String::from("no attempt made");

    for _attempt in 0..max_attempts {
        let target_peer = &cluster_config.peers[target_peer_index];

        let mut client =
            match tokio::time::timeout(rpc_timeout, GrpcKvClient::connect(target_peer.uri.clone()))
                .await
            {
                Ok(Ok(connected_client)) => connected_client,
                Ok(Err(error)) => {
                    last_status_text = format!(
                        "connect to {} ({}) failed: {error}",
                        target_peer.node_id, target_peer.uri
                    );
                    target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
                Err(_) => {
                    last_status_text = format!(
                        "connect to {} ({}) timed out after {:?}",
                        target_peer.node_id, target_peer.uri, rpc_timeout
                    );
                    target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
            };

        let request = ClientReadIndexGet {
            key: key.clone(),
            read_id,
        };

        match tokio::time::timeout(rpc_timeout, client.send_read_index_get(request)).await {
            Ok(Ok(ClientReadIndexOutcome::NotLeader { leader_id })) => {
                target_peer_index =
                    follow_leader_hint(&cluster_config.peers, leader_id, target_peer_index);
                last_status_text = format!("peer reported NotLeader (hint={leader_id:?})");
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Ok(Ok(outcome)) => return Ok(outcome),
            Ok(Err(error)) => {
                last_status_text = format!("peer {} returned error: {error}", target_peer.node_id);
                target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Err(_) => {
                last_status_text = format!(
                    "peer {} did not respond within {:?} (likely leader without quorum)",
                    target_peer.node_id, rpc_timeout
                );
                target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                tokio::time::sleep(RETRY_DELAY).await;
            }
        }
    }

    Err(ClientCliError::Exhausted {
        attempts: max_attempts,
        last_status: last_status_text,
    })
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

fn print_command_outcome(
    command_name: &str,
    key: &str,
    outcome: ClientKvCommandOutcome,
) -> Result<(), ClientCliError> {
    match outcome {
        ClientKvCommandOutcome::Value(previous_value) => {
            match previous_value {
                Some(bytes) => {
                    let display_value = format_value_for_display(&bytes);
                    println!("ok ({command_name} {key}): previous={display_value}");
                }
                None => {
                    println!("ok ({command_name} {key}): previous=(none)");
                }
            }
            Ok(())
        }
        ClientKvCommandOutcome::NotLeader { leader_id } => Err(ClientCliError::Exhausted {
            attempts: 1,
            last_status: format!("server reported NotLeader (hint={leader_id:?})"),
        }),
        ClientKvCommandOutcome::StaleSequence {
            client_id,
            sequence,
            last_sequence,
        } => Err(ClientCliError::StaleSequence {
            client_id,
            sequence,
            last_sequence,
        }),
    }
}

fn print_read_index_outcome(key: &str, outcome: ClientReadIndexOutcome) {
    match outcome {
        ClientReadIndexOutcome::Value(read_value) => match read_value {
            Some(bytes) => {
                let display_value = format_value_for_display(&bytes);
                println!("{key} = {display_value}");
            }
            None => {
                println!("{key} = (none)");
            }
        },
        ClientReadIndexOutcome::NotLeader { leader_id } => {
            eprintln!(
                "raftkvctl: read-index get for {key} returned NotLeader (hint={leader_id:?})"
            );
        }
    }
}

fn format_value_for_display(value_bytes: &[u8]) -> String {
    match std::str::from_utf8(value_bytes) {
        Ok(printable_text) => printable_text.to_owned(),
        Err(_) => format!("<{} non-utf8 bytes>", value_bytes.len()),
    }
}

fn parse_args(
    raw_arguments: impl IntoIterator<Item = OsString>,
) -> Result<CliArgs, ClientCliError> {
    let mut peers_path: Option<PathBuf> = None;
    let mut client_id: Option<u64> = None;
    let mut max_attempts: usize = DEFAULT_MAX_ATTEMPTS;
    let mut rpc_timeout: Duration = DEFAULT_RPC_TIMEOUT;
    let mut positional_arguments: Vec<String> = Vec::new();

    let mut iter = raw_arguments.into_iter();
    while let Some(raw_argument) = iter.next() {
        let Some(argument_text) = raw_argument.to_str().map(str::to_owned) else {
            return Err(ClientCliError::Usage(format!(
                "argument is not valid UTF-8: {raw_argument:?}"
            )));
        };

        match argument_text.as_str() {
            "--peers" => {
                let next_value = iter.next().ok_or_else(|| {
                    ClientCliError::Usage("flag `--peers` requires a value".to_owned())
                })?;
                peers_path = Some(PathBuf::from(next_value));
            }
            "--client-id" => {
                let value_text = take_string_argument("--client-id", iter.next())?;
                let parsed_id: u64 = value_text.parse().map_err(|_| {
                    ClientCliError::Usage(format!(
                        "expected an unsigned integer client id, got `{value_text}`"
                    ))
                })?;
                client_id = Some(parsed_id);
            }
            "--max-attempts" => {
                let value_text = take_string_argument("--max-attempts", iter.next())?;
                let parsed_attempts: usize = value_text.parse().map_err(|_| {
                    ClientCliError::Usage(format!(
                        "expected an unsigned integer for --max-attempts, got `{value_text}`"
                    ))
                })?;
                if parsed_attempts == 0 {
                    return Err(ClientCliError::Usage(
                        "--max-attempts must be at least 1".to_owned(),
                    ));
                }
                max_attempts = parsed_attempts;
            }
            "--rpc-timeout" => {
                let value_text = take_string_argument("--rpc-timeout", iter.next())?;
                let parsed_millis: u64 = value_text.parse().map_err(|_| {
                    ClientCliError::Usage(format!(
                        "expected an unsigned integer of milliseconds for --rpc-timeout, got `{value_text}`"
                    ))
                })?;
                if parsed_millis == 0 {
                    return Err(ClientCliError::Usage(
                        "--rpc-timeout must be at least 1".to_owned(),
                    ));
                }
                rpc_timeout = Duration::from_millis(parsed_millis);
            }
            "--help" | "-h" => {
                return Err(ClientCliError::Usage(String::new()));
            }
            text if text.starts_with("--") => {
                return Err(ClientCliError::Usage(format!(
                    "unknown flag `{argument_text}`"
                )));
            }
            _ => {
                positional_arguments.push(argument_text);
            }
        }
    }

    let peers_path =
        peers_path.ok_or_else(|| ClientCliError::Usage("missing --peers".to_owned()))?;
    let resolved_client_id = client_id.unwrap_or_else(derive_unique_id);

    let parsed_command = parse_command(&positional_arguments)?;

    Ok(CliArgs {
        peers_path,
        client_id: resolved_client_id,
        max_attempts,
        rpc_timeout,
        command: parsed_command,
    })
}

fn parse_command(positional_arguments: &[String]) -> Result<CliCommand, ClientCliError> {
    let (command_name, command_args) = positional_arguments
        .split_first()
        .ok_or_else(|| ClientCliError::Usage("missing command".to_owned()))?;

    match command_name.as_str() {
        "get" => {
            expect_argument_count(command_name, command_args, 1)?;
            Ok(CliCommand::Get {
                key: command_args[0].clone(),
            })
        }
        "put" => {
            expect_argument_count(command_name, command_args, 2)?;
            Ok(CliCommand::Put {
                key: command_args[0].clone(),
                value: command_args[1].as_bytes().to_vec(),
            })
        }
        "delete" => {
            expect_argument_count(command_name, command_args, 1)?;
            Ok(CliCommand::Delete {
                key: command_args[0].clone(),
            })
        }
        "cas" => {
            expect_argument_count(command_name, command_args, 3)?;
            Ok(CliCommand::CompareAndSwap {
                key: command_args[0].clone(),
                expected: command_args[1].as_bytes().to_vec(),
                value: command_args[2].as_bytes().to_vec(),
            })
        }
        "conf" => parse_conf_subcommand(command_args),
        unknown => Err(ClientCliError::Usage(format!(
            "unknown command `{unknown}`"
        ))),
    }
}

fn parse_conf_subcommand(args: &[String]) -> Result<CliCommand, ClientCliError> {
    let (sub_name, sub_args) = args.split_first().ok_or_else(|| {
        ClientCliError::Usage(
            "missing conf subcommand (list / add-learner / promote / remove)".to_owned(),
        )
    })?;
    match sub_name.as_str() {
        "list" => {
            expect_argument_count("conf list", sub_args, 0)?;
            Ok(CliCommand::ConfList)
        }
        "add-learner" => {
            expect_argument_count("conf add-learner", sub_args, 2)?;
            let id: NodeId = sub_args[0].parse().map_err(|_| {
                ClientCliError::Usage(format!(
                    "expected an unsigned integer node id, got `{}`",
                    sub_args[0]
                ))
            })?;
            Ok(CliCommand::ConfAddLearner {
                id,
                address: sub_args[1].clone(),
            })
        }
        "promote" => {
            expect_argument_count("conf promote", sub_args, 1)?;
            let id: NodeId = sub_args[0].parse().map_err(|_| {
                ClientCliError::Usage(format!(
                    "expected an unsigned integer node id, got `{}`",
                    sub_args[0]
                ))
            })?;
            Ok(CliCommand::ConfPromote { id })
        }
        "remove" => {
            expect_argument_count("conf remove", sub_args, 1)?;
            let id: NodeId = sub_args[0].parse().map_err(|_| {
                ClientCliError::Usage(format!(
                    "expected an unsigned integer node id, got `{}`",
                    sub_args[0]
                ))
            })?;
            Ok(CliCommand::ConfRemove { id })
        }
        unknown => Err(ClientCliError::Usage(format!(
            "unknown conf subcommand `{unknown}`"
        ))),
    }
}

fn expect_argument_count(
    command_name: &str,
    command_args: &[String],
    expected_count: usize,
) -> Result<(), ClientCliError> {
    if command_args.len() == expected_count {
        Ok(())
    } else {
        Err(ClientCliError::Usage(format!(
            "command `{command_name}` expects {expected_count} positional arg(s), got {actual}",
            actual = command_args.len()
        )))
    }
}

fn take_string_argument(
    flag_text: &str,
    next_argument: Option<OsString>,
) -> Result<String, ClientCliError> {
    let raw_value = next_argument
        .ok_or_else(|| ClientCliError::Usage(format!("flag `{flag_text}` requires a value")))?;
    raw_value.into_string().map_err(|invalid_argument| {
        ClientCliError::Usage(format!(
            "value for `{flag_text}` is not valid UTF-8: {invalid_argument:?}"
        ))
    })
}

fn derive_unique_id() -> u64 {
    let now_nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as u64)
        .unwrap_or(0);
    let process_id = std::process::id() as u64;

    now_nanos ^ process_id.wrapping_shl(32)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn visible_configuration_addresses_omit_removed_nodes() {
        let snapshot = raft_transport::ClusterConfigurationSnapshot {
            voters: vec![1, 2, 3, 4],
            voters_outgoing: Vec::new(),
            learners: vec![6],
            addresses: BTreeMap::from([
                (1, "http://node1".to_owned()),
                (2, "http://node2".to_owned()),
                (3, "http://node3".to_owned()),
                (4, "http://node4".to_owned()),
                (5, "http://removed-node5".to_owned()),
                (6, "http://learner6".to_owned()),
            ]),
        };

        let visible_addresses: Vec<(NodeId, String)> = visible_configuration_addresses(&snapshot)
            .into_iter()
            .map(|(id, uri)| (id, uri.clone()))
            .collect();

        assert_eq!(
            visible_addresses,
            vec![
                (1, "http://node1".to_owned()),
                (2, "http://node2".to_owned()),
                (3, "http://node3".to_owned()),
                (4, "http://node4".to_owned()),
                (6, "http://learner6".to_owned()),
            ]
        );
    }

    fn os_args(parts: &[&str]) -> Vec<OsString> {
        parts.iter().map(OsString::from).collect()
    }

    #[test]
    fn parse_args_defaults_rpc_timeout_when_flag_absent() {
        let parsed = parse_args(os_args(&["--peers", "peers.toml", "get", "foo"]))
            .expect("default args should parse");

        assert_eq!(parsed.rpc_timeout, DEFAULT_RPC_TIMEOUT);
    }

    #[test]
    fn parse_args_accepts_custom_rpc_timeout() {
        let parsed = parse_args(os_args(&[
            "--peers",
            "peers.toml",
            "--rpc-timeout",
            "1500",
            "get",
            "foo",
        ]))
        .expect("custom rpc-timeout should parse");

        assert_eq!(parsed.rpc_timeout, Duration::from_millis(1500));
    }

    #[test]
    fn parse_args_rejects_zero_rpc_timeout() {
        let error = parse_args(os_args(&[
            "--peers",
            "peers.toml",
            "--rpc-timeout",
            "0",
            "get",
            "foo",
        ]))
        .expect_err("zero rpc-timeout should be rejected");

        let ClientCliError::Usage(message) = error else {
            panic!("expected usage error, got {error:?}");
        };
        assert!(message.contains("--rpc-timeout"));
    }

    #[test]
    fn parse_args_rejects_non_integer_rpc_timeout() {
        let error = parse_args(os_args(&[
            "--peers",
            "peers.toml",
            "--rpc-timeout",
            "abc",
            "get",
            "foo",
        ]))
        .expect_err("non-integer rpc-timeout should be rejected");

        assert!(matches!(error, ClientCliError::Usage(_)));
    }
}
