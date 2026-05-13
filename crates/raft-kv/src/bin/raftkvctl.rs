use std::env;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use raft_core::NodeId;
use raft_transport::{
    load_peers_toml, ClientKvCommand, ClientKvCommandOutcome, ClientKvOp, ClientReadIndexGet,
    ClientReadIndexOutcome, ClusterConfigError, GrpcKvClient, PeerAddress, StaticClusterConfig,
};

const DEFAULT_MAX_ATTEMPTS: usize = 12;
const RETRY_DELAY: Duration = Duration::from_millis(100);

const USAGE: &str = "\
Usage:
  raftkvctl --peers <peers.toml path> [--client-id <id>] [--max-attempts <n>] <command> [args...]

Commands:
  get <key>                      Read the value of <key> via ReadIndex (linearizable).
  put <key> <value>              Write <value> at <key>; prints the previous value if any.
  delete <key>                   Remove <key>; prints the previous value if any.
  cas <key> <expected> <value>   Set <key>=<value> only if the current value is <expected>.

By default each invocation uses a fresh client id derived from the current
time and process id, so retries within a single invocation are deduplicated
but separate invocations are treated as independent clients. Pass --client-id
explicitly when the caller manages dedup state externally.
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
}

#[derive(Debug)]
struct CliArgs {
    peers_path: PathBuf,
    client_id: u64,
    max_attempts: usize,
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
            let outcome =
                read_index_get_with_retry(&cluster_config, key.clone(), parsed_args.max_attempts)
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
            )
            .await?;
            print_command_outcome("cas", &key, outcome)?;
        }
    }

    Ok(())
}

async fn submit_command_with_retry(
    cluster_config: &StaticClusterConfig,
    client_id: u64,
    sequence: u64,
    op: ClientKvOp,
    max_attempts: usize,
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

        let mut client = match GrpcKvClient::connect(target_peer.uri.clone()).await {
            Ok(connected_client) => connected_client,
            Err(error) => {
                last_status_text = format!(
                    "connect to {} ({}) failed: {error}",
                    target_peer.node_id, target_peer.uri
                );
                target_peer_index = (target_peer_index + 1) % cluster_config.peers.len();
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
        };

        match client.send_command(command.clone()).await {
            Ok(ClientKvCommandOutcome::NotLeader { leader_id }) => {
                target_peer_index =
                    follow_leader_hint(&cluster_config.peers, leader_id, target_peer_index);
                last_status_text = format!("peer reported NotLeader (hint={leader_id:?})");
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Ok(outcome) => return Ok(outcome),
            Err(error) => {
                last_status_text = format!("peer {} returned error: {error}", target_peer.node_id);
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
) -> Result<ClientReadIndexOutcome, ClientCliError> {
    let read_id = derive_unique_id();

    let mut target_peer_index: usize = 0;
    let mut last_status_text = String::from("no attempt made");

    for _attempt in 0..max_attempts {
        let target_peer = &cluster_config.peers[target_peer_index];

        let mut client = match GrpcKvClient::connect(target_peer.uri.clone()).await {
            Ok(connected_client) => connected_client,
            Err(error) => {
                last_status_text = format!(
                    "connect to {} ({}) failed: {error}",
                    target_peer.node_id, target_peer.uri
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

        match client.send_read_index_get(request).await {
            Ok(ClientReadIndexOutcome::NotLeader { leader_id }) => {
                target_peer_index =
                    follow_leader_hint(&cluster_config.peers, leader_id, target_peer_index);
                last_status_text = format!("peer reported NotLeader (hint={leader_id:?})");
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Ok(outcome) => return Ok(outcome),
            Err(error) => {
                last_status_text = format!("peer {} returned error: {error}", target_peer.node_id);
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
        unknown => Err(ClientCliError::Usage(format!(
            "unknown command `{unknown}`"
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
