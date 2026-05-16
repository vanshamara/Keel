#![forbid(unsafe_code)]

use raft_core::{
    ConfChangePayload, Configuration, EntryKind, LogEntry, Message, NodeId, Snapshot,
    SnapshotMetadata,
};
use std::fmt;
use std::sync::Arc;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

mod chaos;
mod cluster_config;
mod kv_service;

pub use chaos::{ChainedPolicy, ChaosDecision, ChaosPolicy, FixedDelay, NoChaos, PartitionPolicy};
pub use cluster_config::{load_peers_toml, parse_peers_toml, ClusterConfigError};
pub use kv_service::{
    client_command_from_proto, client_outcome_from_proto_conf_change_response,
    client_outcome_from_proto_response, conf_change_proposal_from_proto,
    proto_request_from_client_command, proto_request_from_conf_change_proposal,
    read_index_outcome_from_proto_response, ClientConfChangeOutcome, ClientConfChangeProposal,
    ClientKvCommand, ClientKvCommandOutcome, ClientKvOp, ClientReadIndexGet,
    ClientReadIndexOutcome, ClusterConfigurationSnapshot, GrpcKvClient, GrpcKvService,
    KvCommandHandler, KvServiceError,
};

pub mod proto {
    pub const DESCRIPTOR_SET: &[u8] = tonic::include_file_descriptor_set!("keel_descriptor");

    pub mod raft {
        tonic::include_proto!("keel.raft.v1");
    }

    pub mod kv {
        tonic::include_proto!("keel.kv.v1");
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PeerEnvelope {
    pub from: NodeId,
    pub to: NodeId,
    pub message: Message,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerConversionError {
    MissingPayload,
    MissingEntryKind {
        index: u64,
    },
    MissingSnapshot,
    UnsupportedLocalMessage {
        message: &'static str,
    },
    SenderMismatch {
        envelope_from: NodeId,
        message_from: NodeId,
    },
}

impl fmt::Display for PeerConversionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingPayload => write!(formatter, "Raft peer message is missing its payload"),
            Self::MissingEntryKind { index } => {
                write!(formatter, "Raft log entry {index} is missing its kind")
            }
            Self::MissingSnapshot => write!(formatter, "InstallSnapshot is missing snapshot data"),
            Self::UnsupportedLocalMessage { message } => {
                write!(
                    formatter,
                    "local Raft message {message} cannot be sent to a peer"
                )
            }
            Self::SenderMismatch {
                envelope_from,
                message_from,
            } => write!(
                formatter,
                "peer envelope sender {envelope_from} did not match message sender {message_from}"
            ),
        }
    }
}

impl std::error::Error for PeerConversionError {}

#[derive(Debug)]
pub enum PeerTransportError {
    Conversion(PeerConversionError),
    Status(Status),
    Transport(tonic::transport::Error),
    Rejected,
}

impl fmt::Display for PeerTransportError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conversion(error) => write!(formatter, "{error}"),
            Self::Status(error) => write!(formatter, "{error}"),
            Self::Transport(error) => write!(formatter, "{error}"),
            Self::Rejected => write!(formatter, "peer rejected Raft message"),
        }
    }
}

impl std::error::Error for PeerTransportError {}

impl From<PeerConversionError> for PeerTransportError {
    fn from(error: PeerConversionError) -> Self {
        Self::Conversion(error)
    }
}

impl From<Status> for PeerTransportError {
    fn from(error: Status) -> Self {
        Self::Status(error)
    }
}

impl From<tonic::transport::Error> for PeerTransportError {
    fn from(error: tonic::transport::Error) -> Self {
        Self::Transport(error)
    }
}

impl TryFrom<PeerEnvelope> for proto::raft::RaftMessage {
    type Error = PeerConversionError;

    fn try_from(envelope: PeerEnvelope) -> Result<Self, Self::Error> {
        let payload = match envelope.message {
            Message::RequestVote {
                from,
                term,
                last_log_index,
                last_log_term,
                pre_vote,
            } => {
                validate_sender(envelope.from, from)?;
                proto::raft::raft_message::Payload::RequestVote(proto::raft::RequestVote {
                    term,
                    last_log_index,
                    last_log_term,
                    pre_vote,
                })
            }
            Message::RequestVoteResponse {
                from,
                term,
                granted,
                pre_vote,
            } => {
                validate_sender(envelope.from, from)?;
                proto::raft::raft_message::Payload::RequestVoteResponse(
                    proto::raft::RequestVoteResponse {
                        term,
                        granted,
                        pre_vote,
                    },
                )
            }
            Message::AppendEntries {
                from,
                term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_id,
            } => {
                validate_sender(envelope.from, from)?;
                proto::raft::raft_message::Payload::AppendEntries(proto::raft::AppendEntries {
                    term,
                    prev_log_index,
                    prev_log_term,
                    entries: entries.into_iter().map(proto_log_entry_from_core).collect(),
                    leader_commit,
                    read_id,
                })
            }
            Message::AppendEntriesResponse {
                from,
                term,
                success,
                match_index,
                conflict_index,
                conflict_term,
                read_id,
            } => {
                validate_sender(envelope.from, from)?;
                proto::raft::raft_message::Payload::AppendEntriesResponse(
                    proto::raft::AppendEntriesResponse {
                        term,
                        success,
                        match_index,
                        conflict_index,
                        conflict_term,
                        read_id,
                    },
                )
            }
            Message::InstallSnapshot {
                from,
                term,
                snapshot,
            } => {
                validate_sender(envelope.from, from)?;
                proto::raft::raft_message::Payload::InstallSnapshot(proto::raft::InstallSnapshot {
                    term,
                    snapshot: Some(proto_snapshot_from_core(snapshot)),
                })
            }
            Message::InstallSnapshotResponse {
                from,
                term,
                last_included_index,
            } => {
                validate_sender(envelope.from, from)?;
                proto::raft::raft_message::Payload::InstallSnapshotResponse(
                    proto::raft::InstallSnapshotResponse {
                        term,
                        last_included_index,
                    },
                )
            }
            Message::Propose { .. } => {
                return Err(PeerConversionError::UnsupportedLocalMessage { message: "Propose" });
            }
            Message::ProposeConfChange { .. } => {
                return Err(PeerConversionError::UnsupportedLocalMessage {
                    message: "ProposeConfChange",
                });
            }
            Message::ReadIndexReq { .. } => {
                return Err(PeerConversionError::UnsupportedLocalMessage {
                    message: "ReadIndexReq",
                });
            }
            Message::Tick => {
                return Err(PeerConversionError::UnsupportedLocalMessage { message: "Tick" });
            }
        };

        Ok(Self {
            from: envelope.from,
            to: envelope.to,
            payload: Some(payload),
        })
    }
}

impl TryFrom<proto::raft::RaftMessage> for PeerEnvelope {
    type Error = PeerConversionError;

    fn try_from(message: proto::raft::RaftMessage) -> Result<Self, Self::Error> {
        let from = message.from;
        let to = message.to;
        let payload = message.payload.ok_or(PeerConversionError::MissingPayload)?;
        let core_message = match payload {
            proto::raft::raft_message::Payload::RequestVote(request) => Message::RequestVote {
                from,
                term: request.term,
                last_log_index: request.last_log_index,
                last_log_term: request.last_log_term,
                pre_vote: request.pre_vote,
            },
            proto::raft::raft_message::Payload::RequestVoteResponse(response) => {
                Message::RequestVoteResponse {
                    from,
                    term: response.term,
                    granted: response.granted,
                    pre_vote: response.pre_vote,
                }
            }
            proto::raft::raft_message::Payload::AppendEntries(append) => Message::AppendEntries {
                from,
                term: append.term,
                prev_log_index: append.prev_log_index,
                prev_log_term: append.prev_log_term,
                entries: append
                    .entries
                    .into_iter()
                    .map(core_log_entry_from_proto)
                    .collect::<Result<Vec<_>, _>>()?,
                leader_commit: append.leader_commit,
                read_id: append.read_id,
            },
            proto::raft::raft_message::Payload::AppendEntriesResponse(response) => {
                Message::AppendEntriesResponse {
                    from,
                    term: response.term,
                    success: response.success,
                    match_index: response.match_index,
                    conflict_index: response.conflict_index,
                    conflict_term: response.conflict_term,
                    read_id: response.read_id,
                }
            }
            proto::raft::raft_message::Payload::InstallSnapshot(install) => {
                Message::InstallSnapshot {
                    from,
                    term: install.term,
                    snapshot: core_snapshot_from_proto(
                        install
                            .snapshot
                            .ok_or(PeerConversionError::MissingSnapshot)?,
                    ),
                }
            }
            proto::raft::raft_message::Payload::InstallSnapshotResponse(response) => {
                Message::InstallSnapshotResponse {
                    from,
                    term: response.term,
                    last_included_index: response.last_included_index,
                }
            }
        };

        Ok(Self {
            from,
            to,
            message: core_message,
        })
    }
}

#[tonic::async_trait]
pub trait PeerMessageHandler: Send + Sync + 'static {
    async fn handle_peer_message(&self, envelope: PeerEnvelope) -> Result<(), PeerTransportError>;
}

#[derive(Clone)]
pub struct GrpcPeerService<H> {
    handler: Arc<H>,
}

impl<H> GrpcPeerService<H> {
    pub fn new(handler: H) -> Self {
        Self {
            handler: Arc::new(handler),
        }
    }

    pub fn into_server(self) -> proto::raft::raft_peer_server::RaftPeerServer<Self>
    where
        H: PeerMessageHandler,
    {
        proto::raft::raft_peer_server::RaftPeerServer::new(self)
    }
}

#[tonic::async_trait]
impl<H> proto::raft::raft_peer_server::RaftPeer for GrpcPeerService<H>
where
    H: PeerMessageHandler,
{
    async fn step(
        &self,
        request: Request<proto::raft::RaftMessage>,
    ) -> Result<Response<proto::raft::RaftAck>, Status> {
        let envelope = PeerEnvelope::try_from(request.into_inner())
            .map_err(|error| Status::invalid_argument(error.to_string()))?;

        self.handler
            .handle_peer_message(envelope)
            .await
            .map_err(|error| Status::internal(error.to_string()))?;

        Ok(Response::new(proto::raft::RaftAck { accepted: true }))
    }
}

pub struct GrpcPeerClient {
    inner: proto::raft::raft_peer_client::RaftPeerClient<Channel>,
}

impl GrpcPeerClient {
    pub async fn connect(uri: String) -> Result<Self, PeerTransportError> {
        let inner = proto::raft::raft_peer_client::RaftPeerClient::connect(uri).await?;

        Ok(Self { inner })
    }

    pub async fn send(&mut self, envelope: PeerEnvelope) -> Result<(), PeerTransportError> {
        let request = proto::raft::RaftMessage::try_from(envelope)?;
        let response = self.inner.step(request).await?.into_inner();

        if response.accepted {
            Ok(())
        } else {
            Err(PeerTransportError::Rejected)
        }
    }
}

fn validate_sender(envelope_from: NodeId, message_from: NodeId) -> Result<(), PeerConversionError> {
    if envelope_from == message_from {
        Ok(())
    } else {
        Err(PeerConversionError::SenderMismatch {
            envelope_from,
            message_from,
        })
    }
}

fn proto_log_entry_from_core(entry: LogEntry) -> proto::raft::LogEntry {
    let kind = match entry.kind {
        EntryKind::Noop => proto::raft::log_entry::Kind::Noop(proto::raft::Empty {}),
        EntryKind::Command(data) => proto::raft::log_entry::Kind::Command(data),
        EntryKind::ConfChange(payload) => {
            let configuration = payload.configuration;
            proto::raft::log_entry::Kind::ConfChange(proto::raft::ConfChange {
                voters: configuration.voters().iter().copied().collect(),
                voters_outgoing: configuration.voters_outgoing().iter().copied().collect(),
                learners: configuration.learners().iter().copied().collect(),
                address_updates: payload.address_updates.into_iter().collect(),
            })
        }
    };

    proto::raft::LogEntry {
        index: entry.index,
        term: entry.term,
        kind: Some(kind),
    }
}

fn core_log_entry_from_proto(
    entry: proto::raft::LogEntry,
) -> Result<LogEntry, PeerConversionError> {
    let kind = match entry.kind {
        Some(proto::raft::log_entry::Kind::Noop(_)) => EntryKind::Noop,
        Some(proto::raft::log_entry::Kind::Command(data)) => EntryKind::Command(data),
        Some(proto::raft::log_entry::Kind::ConfChange(conf)) => {
            let configuration =
                Configuration::joint(conf.voters, conf.voters_outgoing, conf.learners);
            let address_updates = conf.address_updates.into_iter().collect();
            EntryKind::ConfChange(ConfChangePayload {
                configuration,
                address_updates,
            })
        }
        None => return Err(PeerConversionError::MissingEntryKind { index: entry.index }),
    };

    Ok(LogEntry {
        index: entry.index,
        term: entry.term,
        kind,
    })
}

fn proto_snapshot_from_core(snapshot: Snapshot) -> proto::raft::Snapshot {
    let configuration = &snapshot.metadata.configuration;
    proto::raft::Snapshot {
        last_included_index: snapshot.metadata.last_included_index,
        last_included_term: snapshot.metadata.last_included_term,
        data: snapshot.data,
        configuration: Some(proto::raft::ConfChange {
            voters: configuration.voters().iter().copied().collect(),
            voters_outgoing: configuration.voters_outgoing().iter().copied().collect(),
            learners: configuration.learners().iter().copied().collect(),
            address_updates: std::collections::HashMap::new(),
        }),
        addresses: snapshot.metadata.addresses.into_iter().collect(),
    }
}

fn core_snapshot_from_proto(snapshot: proto::raft::Snapshot) -> Snapshot {
    let configuration = match snapshot.configuration {
        Some(conf) => Configuration::joint(conf.voters, conf.voters_outgoing, conf.learners),
        None => Configuration::default(),
    };
    let addresses = snapshot.addresses.into_iter().collect();
    Snapshot::new(
        SnapshotMetadata {
            last_included_index: snapshot.last_included_index,
            last_included_term: snapshot.last_included_term,
            configuration,
            addresses,
        },
        snapshot.data,
    )
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PeerAddress {
    pub node_id: u64,
    pub uri: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StaticClusterConfig {
    pub peers: Vec<PeerAddress>,
}

impl StaticClusterConfig {
    pub fn peer_ids(&self) -> Vec<u64> {
        self.peers.iter().map(|peer| peer.node_id).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::{EntryKind, LogEntry, Snapshot, SnapshotMetadata};
    use std::sync::Arc;
    use tokio::sync::Mutex;

    #[test]
    fn static_cluster_config_exposes_peer_ids() {
        let config = StaticClusterConfig {
            peers: vec![
                PeerAddress {
                    node_id: 1,
                    uri: "http://127.0.0.1:5001".to_owned(),
                },
                PeerAddress {
                    node_id: 2,
                    uri: "http://127.0.0.1:5002".to_owned(),
                },
            ],
        };

        assert_eq!(config.peer_ids(), vec![1, 2]);
    }

    #[test]
    fn raft_proto_exposes_request_vote_payload() {
        let message = proto::raft::RaftMessage {
            from: 1,
            to: 2,
            payload: Some(proto::raft::raft_message::Payload::RequestVote(
                proto::raft::RequestVote {
                    term: 3,
                    last_log_index: 4,
                    last_log_term: 2,
                    pre_vote: true,
                },
            )),
        };

        assert_eq!(message.from, 1);
        assert_eq!(message.to, 2);
        assert!(matches!(
            message.payload,
            Some(proto::raft::raft_message::Payload::RequestVote(
                proto::raft::RequestVote {
                    term: 3,
                    last_log_index: 4,
                    last_log_term: 2,
                    pre_vote: true,
                }
            ))
        ));
    }

    #[test]
    fn kv_proto_exposes_command_payload() {
        let request = proto::kv::KvCommandRequest {
            client_id: 7,
            sequence: 8,
            op: Some(proto::kv::KvOp {
                op: Some(proto::kv::kv_op::Op::Put(proto::kv::KvPut {
                    key: "counter".to_owned(),
                    value: b"1".to_vec(),
                })),
            }),
        };

        assert_eq!(request.client_id, 7);
        assert_eq!(request.sequence, 8);
        assert!(matches!(
            request.op.and_then(|op| op.op),
            Some(proto::kv::kv_op::Op::Put(proto::kv::KvPut { key, value }))
                if key == "counter" && value == b"1"
        ));
    }

    #[test]
    fn descriptor_set_is_generated() {
        // The file_descriptor_set! macro emits a non-empty const at compile
        // time, so check for evidence that our specific proto packages were
        // compiled in rather than asserting non-emptiness (always true).
        let descriptor_bytes = proto::DESCRIPTOR_SET;
        assert!(descriptor_bytes
            .windows(b"keel.raft.v1".len())
            .any(|window| window == b"keel.raft.v1"));
        assert!(descriptor_bytes
            .windows(b"keel.kv.v1".len())
            .any(|window| window == b"keel.kv.v1"));
    }

    #[test]
    fn peer_message_conversion_round_trips_all_network_messages() {
        let messages = vec![
            PeerEnvelope {
                from: 1,
                to: 2,
                message: Message::RequestVote {
                    from: 1,
                    term: 3,
                    last_log_index: 4,
                    last_log_term: 2,
                    pre_vote: true,
                },
            },
            PeerEnvelope {
                from: 2,
                to: 1,
                message: Message::RequestVoteResponse {
                    from: 2,
                    term: 3,
                    granted: true,
                    pre_vote: false,
                },
            },
            PeerEnvelope {
                from: 1,
                to: 2,
                message: Message::AppendEntries {
                    from: 1,
                    term: 4,
                    prev_log_index: 8,
                    prev_log_term: 3,
                    entries: vec![
                        LogEntry {
                            index: 9,
                            term: 4,
                            kind: EntryKind::Noop,
                        },
                        LogEntry {
                            index: 10,
                            term: 4,
                            kind: EntryKind::Command(b"put".to_vec()),
                        },
                    ],
                    leader_commit: 9,
                    read_id: Some(55),
                },
            },
            PeerEnvelope {
                from: 2,
                to: 1,
                message: Message::AppendEntriesResponse {
                    from: 2,
                    term: 4,
                    success: false,
                    match_index: 0,
                    conflict_index: 7,
                    conflict_term: Some(3),
                    read_id: Some(55),
                },
            },
            PeerEnvelope {
                from: 1,
                to: 2,
                message: Message::InstallSnapshot {
                    from: 1,
                    term: 5,
                    snapshot: Snapshot::new(
                        SnapshotMetadata {
                            last_included_index: 12,
                            last_included_term: 4,
                            configuration: Configuration::single([1, 2, 3]),
                            addresses: std::collections::BTreeMap::new(),
                        },
                        b"snapshot".to_vec(),
                    ),
                },
            },
            PeerEnvelope {
                from: 2,
                to: 1,
                message: Message::InstallSnapshotResponse {
                    from: 2,
                    term: 5,
                    last_included_index: 12,
                },
            },
        ];

        for envelope in messages {
            let encoded =
                proto::raft::RaftMessage::try_from(envelope.clone()).expect("message encodes");
            let decoded = PeerEnvelope::try_from(encoded).expect("message decodes");

            assert_eq!(decoded, envelope);
        }
    }

    #[test]
    fn peer_message_conversion_rejects_local_messages() {
        let envelope = PeerEnvelope {
            from: 1,
            to: 2,
            message: Message::Tick,
        };

        let error =
            proto::raft::RaftMessage::try_from(envelope).expect_err("Tick should not encode");

        assert_eq!(
            error,
            PeerConversionError::UnsupportedLocalMessage { message: "Tick" }
        );
    }

    #[test]
    fn peer_message_conversion_rejects_sender_mismatch() {
        let envelope = PeerEnvelope {
            from: 1,
            to: 2,
            message: Message::RequestVote {
                from: 9,
                term: 1,
                last_log_index: 0,
                last_log_term: 0,
                pre_vote: false,
            },
        };

        let error = proto::raft::RaftMessage::try_from(envelope)
            .expect_err("sender mismatch should not encode");

        assert_eq!(
            error,
            PeerConversionError::SenderMismatch {
                envelope_from: 1,
                message_from: 9,
            }
        );
    }

    #[test]
    fn peer_message_conversion_rejects_missing_entry_kind() {
        let message = proto::raft::RaftMessage {
            from: 1,
            to: 2,
            payload: Some(proto::raft::raft_message::Payload::AppendEntries(
                proto::raft::AppendEntries {
                    term: 2,
                    prev_log_index: 0,
                    prev_log_term: 0,
                    entries: vec![proto::raft::LogEntry {
                        index: 1,
                        term: 2,
                        kind: None,
                    }],
                    leader_commit: 0,
                    read_id: None,
                },
            )),
        };

        let error = PeerEnvelope::try_from(message).expect_err("missing kind should fail");

        assert_eq!(error, PeerConversionError::MissingEntryKind { index: 1 });
    }

    #[tokio::test]
    async fn grpc_peer_service_forwards_message_to_handler() {
        use proto::raft::raft_peer_server::RaftPeer;

        let handler = RecordingHandler::default();
        let service = GrpcPeerService::new(handler.clone());
        let envelope = PeerEnvelope {
            from: 1,
            to: 2,
            message: Message::RequestVote {
                from: 1,
                term: 3,
                last_log_index: 4,
                last_log_term: 2,
                pre_vote: true,
            },
        };
        let request =
            proto::raft::RaftMessage::try_from(envelope.clone()).expect("message encodes");

        let response = service
            .step(Request::new(request))
            .await
            .expect("service should accept request")
            .into_inner();
        let messages = handler.messages.lock().await;

        assert!(response.accepted);
        assert_eq!(messages.as_slice(), &[envelope]);
    }

    #[derive(Clone, Default)]
    struct RecordingHandler {
        messages: Arc<Mutex<Vec<PeerEnvelope>>>,
    }

    #[tonic::async_trait]
    impl PeerMessageHandler for RecordingHandler {
        async fn handle_peer_message(
            &self,
            envelope: PeerEnvelope,
        ) -> Result<(), PeerTransportError> {
            self.messages.lock().await.push(envelope);

            Ok(())
        }
    }
}
