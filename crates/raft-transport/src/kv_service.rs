use std::fmt;
use std::sync::Arc;

use raft_core::{ConfChangeRejection, ConfChangeSpec, LogIndex, NodeId, ReadId};
use tonic::{Request, Response, Status};

use crate::proto;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientKvOp {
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
        expected: Option<Vec<u8>>,
        value: Vec<u8>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientKvCommand {
    pub client_id: u64,
    pub sequence: u64,
    pub op: ClientKvOp,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientKvCommandOutcome {
    Value(Option<Vec<u8>>),
    NotLeader {
        leader_id: Option<NodeId>,
    },
    StaleSequence {
        client_id: u64,
        sequence: u64,
        last_sequence: u64,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientReadIndexGet {
    pub key: String,
    pub read_id: ReadId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientReadIndexOutcome {
    Value(Option<Vec<u8>>),
    NotLeader { leader_id: Option<NodeId> },
}

/// Decoded `ProposeConfChange` request from a client.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClientConfChangeProposal {
    pub spec: ConfChangeSpec,
}

/// Outcome of a `ProposeConfChange` RPC.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientConfChangeOutcome {
    Committed { log_index: LogIndex },
    NotLeader { leader_id: Option<NodeId> },
    Rejected { reason: ConfChangeRejection },
}

/// Decoded `GetConfiguration` snapshot response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterConfigurationSnapshot {
    pub voters: Vec<NodeId>,
    pub voters_outgoing: Vec<NodeId>,
    pub learners: Vec<NodeId>,
    pub addresses: std::collections::BTreeMap<NodeId, String>,
}

#[derive(Debug)]
pub enum KvServiceError {
    MissingPayload,
    Status(Status),
    Transport(tonic::transport::Error),
}

impl fmt::Display for KvServiceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingPayload => {
                write!(formatter, "client KV request is missing its payload")
            }
            Self::Status(status) => write!(formatter, "{status}"),
            Self::Transport(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for KvServiceError {}

impl From<Status> for KvServiceError {
    fn from(status: Status) -> Self {
        Self::Status(status)
    }
}

impl From<tonic::transport::Error> for KvServiceError {
    fn from(error: tonic::transport::Error) -> Self {
        Self::Transport(error)
    }
}

/// Trait implemented by the KV server to receive decoded client requests.
///
/// The transport crate handles wire encoding and decoding around this trait so
/// implementations can focus on Raft coordination. Each call corresponds to a
/// single gRPC method on the `Kv` service.
#[tonic::async_trait]
pub trait KvCommandHandler: Send + Sync + 'static {
    async fn handle_command(
        &self,
        command: ClientKvCommand,
    ) -> Result<ClientKvCommandOutcome, KvServiceError>;

    async fn handle_read_index_get(
        &self,
        request: ClientReadIndexGet,
    ) -> Result<ClientReadIndexOutcome, KvServiceError>;

    async fn handle_propose_conf_change(
        &self,
        proposal: ClientConfChangeProposal,
    ) -> Result<ClientConfChangeOutcome, KvServiceError>;

    async fn handle_get_configuration(
        &self,
    ) -> Result<ClusterConfigurationSnapshot, KvServiceError>;
}

/// gRPC adapter that decodes incoming `Kv` service requests and forwards them
/// to a `KvCommandHandler`. Use `into_server` to obtain a `tonic` server type
/// that can be added to a `tonic::transport::Server` router.
#[derive(Clone)]
pub struct GrpcKvService<H> {
    handler: Arc<H>,
}

impl<H> GrpcKvService<H> {
    pub fn new(handler: H) -> Self {
        Self {
            handler: Arc::new(handler),
        }
    }

    pub fn into_server(self) -> proto::kv::kv_server::KvServer<Self>
    where
        H: KvCommandHandler,
    {
        proto::kv::kv_server::KvServer::new(self)
    }
}

#[tonic::async_trait]
impl<H> proto::kv::kv_server::Kv for GrpcKvService<H>
where
    H: KvCommandHandler,
{
    async fn command(
        &self,
        request: Request<proto::kv::KvCommandRequest>,
    ) -> Result<Response<proto::kv::KvCommandResponse>, Status> {
        let inbound_request = request.into_inner();
        let decoded_command = client_command_from_proto(inbound_request)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;

        let command_outcome = self
            .handler
            .handle_command(decoded_command)
            .await
            .map_err(handler_error_to_status)?;

        Ok(Response::new(proto_response_from_command_outcome(
            command_outcome,
        )))
    }

    async fn read_index_get(
        &self,
        request: Request<proto::kv::ReadIndexGetRequest>,
    ) -> Result<Response<proto::kv::ReadIndexGetResponse>, Status> {
        let inbound_request = request.into_inner();
        let decoded_request = ClientReadIndexGet {
            key: inbound_request.key,
            read_id: inbound_request.read_id,
        };

        let read_outcome = self
            .handler
            .handle_read_index_get(decoded_request)
            .await
            .map_err(handler_error_to_status)?;

        Ok(Response::new(proto_response_from_read_index_outcome(
            read_outcome,
        )))
    }

    async fn propose_conf_change(
        &self,
        request: Request<proto::kv::ProposeConfChangeRequest>,
    ) -> Result<Response<proto::kv::ProposeConfChangeResponse>, Status> {
        let proposal = conf_change_proposal_from_proto(request.into_inner())
            .map_err(|error| Status::invalid_argument(error.to_string()))?;

        let outcome = self
            .handler
            .handle_propose_conf_change(proposal)
            .await
            .map_err(handler_error_to_status)?;

        Ok(Response::new(proto_response_from_conf_change_outcome(
            outcome,
        )))
    }

    async fn get_configuration(
        &self,
        _request: Request<proto::kv::GetConfigurationRequest>,
    ) -> Result<Response<proto::kv::GetConfigurationResponse>, Status> {
        let snapshot = self
            .handler
            .handle_get_configuration()
            .await
            .map_err(handler_error_to_status)?;

        Ok(Response::new(proto::kv::GetConfigurationResponse {
            voters: snapshot.voters,
            voters_outgoing: snapshot.voters_outgoing,
            learners: snapshot.learners,
            addresses: snapshot.addresses.into_iter().collect(),
        }))
    }
}

/// Convert the wire-level proposal into a domain `ConfChangeSpec`. Returns
/// `MissingPayload` when the request omits its `spec` oneof.
pub fn conf_change_proposal_from_proto(
    request: proto::kv::ProposeConfChangeRequest,
) -> Result<ClientConfChangeProposal, KvServiceError> {
    let spec = request.spec.ok_or(KvServiceError::MissingPayload)?;
    let spec = match spec {
        proto::kv::propose_conf_change_request::Spec::AddLearner(add) => {
            ConfChangeSpec::AddLearner {
                id: add.id,
                address: add.address,
            }
        }
        proto::kv::propose_conf_change_request::Spec::Promote(promote) => {
            ConfChangeSpec::Promote { id: promote.id }
        }
        proto::kv::propose_conf_change_request::Spec::Remove(remove) => {
            ConfChangeSpec::Remove { id: remove.id }
        }
    };
    Ok(ClientConfChangeProposal { spec })
}

/// Encode a client `ConfChangeSpec` into the wire-level request shape.
pub fn proto_request_from_conf_change_proposal(
    proposal: ClientConfChangeProposal,
) -> proto::kv::ProposeConfChangeRequest {
    let spec = match proposal.spec {
        ConfChangeSpec::AddLearner { id, address } => {
            proto::kv::propose_conf_change_request::Spec::AddLearner(proto::kv::AddLearnerSpec {
                id,
                address,
            })
        }
        ConfChangeSpec::Promote { id } => {
            proto::kv::propose_conf_change_request::Spec::Promote(proto::kv::PromoteSpec { id })
        }
        ConfChangeSpec::Remove { id } => {
            proto::kv::propose_conf_change_request::Spec::Remove(proto::kv::RemoveSpec { id })
        }
    };
    proto::kv::ProposeConfChangeRequest { spec: Some(spec) }
}

fn proto_response_from_conf_change_outcome(
    outcome: ClientConfChangeOutcome,
) -> proto::kv::ProposeConfChangeResponse {
    let result = match outcome {
        ClientConfChangeOutcome::Committed { log_index } => {
            proto::kv::propose_conf_change_response::Result::Committed(
                proto::kv::ConfChangeCommitted { log_index },
            )
        }
        ClientConfChangeOutcome::NotLeader { leader_id } => {
            proto::kv::propose_conf_change_response::Result::NotLeader(proto::kv::KvNotLeader {
                leader_id,
            })
        }
        ClientConfChangeOutcome::Rejected { reason } => {
            proto::kv::propose_conf_change_response::Result::Rejected(
                proto::kv::ConfChangeRejected {
                    reason: conf_change_rejection_to_proto(reason) as i32,
                },
            )
        }
    };
    proto::kv::ProposeConfChangeResponse {
        result: Some(result),
    }
}

/// Decode a wire-level `ProposeConfChangeResponse` into the domain outcome.
pub fn client_outcome_from_proto_conf_change_response(
    response: proto::kv::ProposeConfChangeResponse,
) -> Result<ClientConfChangeOutcome, KvServiceError> {
    let result = response.result.ok_or(KvServiceError::MissingPayload)?;
    Ok(match result {
        proto::kv::propose_conf_change_response::Result::Committed(committed) => {
            ClientConfChangeOutcome::Committed {
                log_index: committed.log_index,
            }
        }
        proto::kv::propose_conf_change_response::Result::NotLeader(not_leader) => {
            ClientConfChangeOutcome::NotLeader {
                leader_id: not_leader.leader_id,
            }
        }
        proto::kv::propose_conf_change_response::Result::Rejected(rejected) => {
            ClientConfChangeOutcome::Rejected {
                reason: conf_change_rejection_from_proto(rejected.reason)?,
            }
        }
    })
}

fn conf_change_rejection_to_proto(
    reason: ConfChangeRejection,
) -> proto::kv::ConfChangeRejectionReason {
    match reason {
        ConfChangeRejection::InFlight => proto::kv::ConfChangeRejectionReason::InFlight,
        ConfChangeRejection::NoOp => proto::kv::ConfChangeRejectionReason::NoOp,
        ConfChangeRejection::NotInConfig => proto::kv::ConfChangeRejectionReason::NotInConfig,
        ConfChangeRejection::AlreadyVoter => proto::kv::ConfChangeRejectionReason::AlreadyVoter,
        ConfChangeRejection::WouldRemoveLastVoter => {
            proto::kv::ConfChangeRejectionReason::WouldRemoveLastVoter
        }
    }
}

fn conf_change_rejection_from_proto(reason: i32) -> Result<ConfChangeRejection, KvServiceError> {
    let proto_reason = proto::kv::ConfChangeRejectionReason::try_from(reason)
        .map_err(|_| KvServiceError::MissingPayload)?;
    Ok(match proto_reason {
        proto::kv::ConfChangeRejectionReason::InFlight => ConfChangeRejection::InFlight,
        proto::kv::ConfChangeRejectionReason::NoOp => ConfChangeRejection::NoOp,
        proto::kv::ConfChangeRejectionReason::NotInConfig => ConfChangeRejection::NotInConfig,
        proto::kv::ConfChangeRejectionReason::AlreadyVoter => ConfChangeRejection::AlreadyVoter,
        proto::kv::ConfChangeRejectionReason::WouldRemoveLastVoter => {
            ConfChangeRejection::WouldRemoveLastVoter
        }
    })
}

/// Convert a wire-level `KvCommandRequest` into the domain-level command.
///
/// Returns `MissingPayload` when the request omits either its `op` envelope or
/// the inner operation variant; both are required by the proto contract.
pub fn client_command_from_proto(
    request: proto::kv::KvCommandRequest,
) -> Result<ClientKvCommand, KvServiceError> {
    let op_envelope = request.op.ok_or(KvServiceError::MissingPayload)?;
    let op_payload = op_envelope.op.ok_or(KvServiceError::MissingPayload)?;

    let decoded_op = match op_payload {
        proto::kv::kv_op::Op::Get(get_request) => ClientKvOp::Get {
            key: get_request.key,
        },
        proto::kv::kv_op::Op::Put(put_request) => ClientKvOp::Put {
            key: put_request.key,
            value: put_request.value,
        },
        proto::kv::kv_op::Op::Delete(delete_request) => ClientKvOp::Delete {
            key: delete_request.key,
        },
        proto::kv::kv_op::Op::CompareAndSwap(cas_request) => ClientKvOp::CompareAndSwap {
            key: cas_request.key,
            expected: cas_request.expected,
            value: cas_request.value,
        },
    };

    Ok(ClientKvCommand {
        client_id: request.client_id,
        sequence: request.sequence,
        op: decoded_op,
    })
}

/// Convert a domain-level command into the wire-level `KvCommandRequest`.
///
/// Provided primarily for testing and for the client side of the gRPC channel
/// so the same encoding logic is shared with the server.
pub fn proto_request_from_client_command(command: ClientKvCommand) -> proto::kv::KvCommandRequest {
    let op_payload = match command.op {
        ClientKvOp::Get { key } => proto::kv::kv_op::Op::Get(proto::kv::KvGet { key }),
        ClientKvOp::Put { key, value } => {
            proto::kv::kv_op::Op::Put(proto::kv::KvPut { key, value })
        }
        ClientKvOp::Delete { key } => proto::kv::kv_op::Op::Delete(proto::kv::KvDelete { key }),
        ClientKvOp::CompareAndSwap {
            key,
            expected,
            value,
        } => proto::kv::kv_op::Op::CompareAndSwap(proto::kv::KvCompareAndSwap {
            key,
            expected,
            value,
        }),
    };

    proto::kv::KvCommandRequest {
        client_id: command.client_id,
        sequence: command.sequence,
        op: Some(proto::kv::KvOp {
            op: Some(op_payload),
        }),
    }
}

fn proto_response_from_command_outcome(
    outcome: ClientKvCommandOutcome,
) -> proto::kv::KvCommandResponse {
    let result_payload = match outcome {
        ClientKvCommandOutcome::Value(value_bytes) => {
            proto::kv::kv_command_response::Result::Value(proto::kv::KvValue { value: value_bytes })
        }
        ClientKvCommandOutcome::NotLeader { leader_id } => {
            proto::kv::kv_command_response::Result::NotLeader(proto::kv::KvNotLeader { leader_id })
        }
        ClientKvCommandOutcome::StaleSequence {
            client_id,
            sequence,
            last_sequence,
        } => proto::kv::kv_command_response::Result::StaleSequence(proto::kv::KvStaleSequence {
            client_id,
            sequence,
            last_sequence,
        }),
    };

    proto::kv::KvCommandResponse {
        result: Some(result_payload),
    }
}

fn proto_response_from_read_index_outcome(
    outcome: ClientReadIndexOutcome,
) -> proto::kv::ReadIndexGetResponse {
    let result_payload = match outcome {
        ClientReadIndexOutcome::Value(value_bytes) => {
            proto::kv::read_index_get_response::Result::Value(proto::kv::KvValue {
                value: value_bytes,
            })
        }
        ClientReadIndexOutcome::NotLeader { leader_id } => {
            proto::kv::read_index_get_response::Result::NotLeader(proto::kv::KvNotLeader {
                leader_id,
            })
        }
    };

    proto::kv::ReadIndexGetResponse {
        result: Some(result_payload),
    }
}

fn handler_error_to_status(error: KvServiceError) -> Status {
    match error {
        KvServiceError::Status(status) => status,
        other => Status::internal(other.to_string()),
    }
}

/// gRPC client adapter for the `Kv` service.
///
/// Mirrors `GrpcPeerClient`: a thin wrapper around the tonic-generated client
/// that encodes domain types to proto on send and decodes proto to domain on
/// receive. Higher-level concerns like leader discovery and retry live above
/// this layer.
pub struct GrpcKvClient {
    inner: proto::kv::kv_client::KvClient<tonic::transport::Channel>,
}

impl GrpcKvClient {
    pub async fn connect(uri: String) -> Result<Self, KvServiceError> {
        let inner = proto::kv::kv_client::KvClient::connect(uri).await?;

        Ok(Self { inner })
    }

    pub async fn send_command(
        &mut self,
        command: ClientKvCommand,
    ) -> Result<ClientKvCommandOutcome, KvServiceError> {
        let proto_request = proto_request_from_client_command(command);
        let proto_response = self.inner.command(proto_request).await?.into_inner();

        client_outcome_from_proto_response(proto_response)
    }

    pub async fn send_read_index_get(
        &mut self,
        request: ClientReadIndexGet,
    ) -> Result<ClientReadIndexOutcome, KvServiceError> {
        let proto_request = proto::kv::ReadIndexGetRequest {
            key: request.key,
            read_id: request.read_id,
        };
        let proto_response = self.inner.read_index_get(proto_request).await?.into_inner();

        read_index_outcome_from_proto_response(proto_response)
    }

    pub async fn send_propose_conf_change(
        &mut self,
        proposal: ClientConfChangeProposal,
    ) -> Result<ClientConfChangeOutcome, KvServiceError> {
        let proto_request = proto_request_from_conf_change_proposal(proposal);
        let proto_response = self
            .inner
            .propose_conf_change(proto_request)
            .await?
            .into_inner();
        client_outcome_from_proto_conf_change_response(proto_response)
    }

    pub async fn get_configuration(
        &mut self,
    ) -> Result<ClusterConfigurationSnapshot, KvServiceError> {
        let proto_response = self
            .inner
            .get_configuration(proto::kv::GetConfigurationRequest {})
            .await?
            .into_inner();
        Ok(ClusterConfigurationSnapshot {
            voters: proto_response.voters,
            voters_outgoing: proto_response.voters_outgoing,
            learners: proto_response.learners,
            addresses: proto_response.addresses.into_iter().collect(),
        })
    }
}

/// Decode a wire-level `KvCommandResponse` into the domain outcome.
///
/// Returns `MissingPayload` when the server response does not populate the
/// `result` oneof; that would indicate a protocol violation by the server.
pub fn client_outcome_from_proto_response(
    response: proto::kv::KvCommandResponse,
) -> Result<ClientKvCommandOutcome, KvServiceError> {
    let result_payload = response.result.ok_or(KvServiceError::MissingPayload)?;

    Ok(match result_payload {
        proto::kv::kv_command_response::Result::Value(value_payload) => {
            ClientKvCommandOutcome::Value(value_payload.value)
        }
        proto::kv::kv_command_response::Result::NotLeader(not_leader_payload) => {
            ClientKvCommandOutcome::NotLeader {
                leader_id: not_leader_payload.leader_id,
            }
        }
        proto::kv::kv_command_response::Result::StaleSequence(stale_payload) => {
            ClientKvCommandOutcome::StaleSequence {
                client_id: stale_payload.client_id,
                sequence: stale_payload.sequence,
                last_sequence: stale_payload.last_sequence,
            }
        }
    })
}

/// Decode a wire-level `ReadIndexGetResponse` into the domain outcome.
///
/// Returns `MissingPayload` when the server response does not populate the
/// `result` oneof; that would indicate a protocol violation by the server.
pub fn read_index_outcome_from_proto_response(
    response: proto::kv::ReadIndexGetResponse,
) -> Result<ClientReadIndexOutcome, KvServiceError> {
    let result_payload = response.result.ok_or(KvServiceError::MissingPayload)?;

    Ok(match result_payload {
        proto::kv::read_index_get_response::Result::Value(value_payload) => {
            ClientReadIndexOutcome::Value(value_payload.value)
        }
        proto::kv::read_index_get_response::Result::NotLeader(not_leader_payload) => {
            ClientReadIndexOutcome::NotLeader {
                leader_id: not_leader_payload.leader_id,
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::kv::kv_server::Kv;
    use std::sync::Arc;
    use tokio::sync::Mutex;

    #[derive(Clone)]
    struct RecordingKvHandler {
        commands: Arc<Mutex<Vec<ClientKvCommand>>>,
        read_index_requests: Arc<Mutex<Vec<ClientReadIndexGet>>>,
        command_outcome: ClientKvCommandOutcome,
        read_index_outcome: ClientReadIndexOutcome,
    }

    impl RecordingKvHandler {
        fn with_outcomes(
            command_outcome: ClientKvCommandOutcome,
            read_index_outcome: ClientReadIndexOutcome,
        ) -> Self {
            Self {
                commands: Arc::new(Mutex::new(Vec::new())),
                read_index_requests: Arc::new(Mutex::new(Vec::new())),
                command_outcome,
                read_index_outcome,
            }
        }
    }

    #[tonic::async_trait]
    impl KvCommandHandler for RecordingKvHandler {
        async fn handle_command(
            &self,
            command: ClientKvCommand,
        ) -> Result<ClientKvCommandOutcome, KvServiceError> {
            self.commands.lock().await.push(command);

            Ok(self.command_outcome.clone())
        }

        async fn handle_read_index_get(
            &self,
            request: ClientReadIndexGet,
        ) -> Result<ClientReadIndexOutcome, KvServiceError> {
            self.read_index_requests.lock().await.push(request);

            Ok(self.read_index_outcome.clone())
        }

        async fn handle_propose_conf_change(
            &self,
            _proposal: ClientConfChangeProposal,
        ) -> Result<ClientConfChangeOutcome, KvServiceError> {
            Ok(ClientConfChangeOutcome::NotLeader { leader_id: None })
        }

        async fn handle_get_configuration(
            &self,
        ) -> Result<ClusterConfigurationSnapshot, KvServiceError> {
            Ok(ClusterConfigurationSnapshot {
                voters: Vec::new(),
                voters_outgoing: Vec::new(),
                learners: Vec::new(),
                addresses: std::collections::BTreeMap::new(),
            })
        }
    }

    fn make_put_request(key: &str, value: &[u8]) -> proto::kv::KvCommandRequest {
        proto::kv::KvCommandRequest {
            client_id: 42,
            sequence: 7,
            op: Some(proto::kv::KvOp {
                op: Some(proto::kv::kv_op::Op::Put(proto::kv::KvPut {
                    key: key.to_owned(),
                    value: value.to_vec(),
                })),
            }),
        }
    }

    #[tokio::test]
    async fn grpc_kv_service_forwards_command_and_returns_value() {
        let returned_outcome = ClientKvCommandOutcome::Value(Some(b"world".to_vec()));
        let handler = RecordingKvHandler::with_outcomes(
            returned_outcome,
            ClientReadIndexOutcome::Value(None),
        );
        let service = GrpcKvService::new(handler.clone());

        let response = service
            .command(Request::new(make_put_request("hello", b"world")))
            .await
            .expect("service should accept request")
            .into_inner();

        let recorded_commands = handler.commands.lock().await;
        assert_eq!(recorded_commands.len(), 1);
        assert_eq!(recorded_commands[0].client_id, 42);
        assert_eq!(recorded_commands[0].sequence, 7);
        assert_eq!(
            recorded_commands[0].op,
            ClientKvOp::Put {
                key: "hello".to_owned(),
                value: b"world".to_vec(),
            }
        );

        match response.result {
            Some(proto::kv::kv_command_response::Result::Value(value)) => {
                assert_eq!(value.value, Some(b"world".to_vec()));
            }
            other => panic!("expected value response, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn grpc_kv_service_returns_not_leader_outcome() {
        let handler = RecordingKvHandler::with_outcomes(
            ClientKvCommandOutcome::NotLeader { leader_id: Some(5) },
            ClientReadIndexOutcome::Value(None),
        );
        let service = GrpcKvService::new(handler);

        let response = service
            .command(Request::new(make_put_request("key", b"value")))
            .await
            .expect("service should respond")
            .into_inner();

        match response.result {
            Some(proto::kv::kv_command_response::Result::NotLeader(not_leader)) => {
                assert_eq!(not_leader.leader_id, Some(5));
            }
            other => panic!("expected not_leader response, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn grpc_kv_service_returns_stale_sequence_outcome() {
        let handler = RecordingKvHandler::with_outcomes(
            ClientKvCommandOutcome::StaleSequence {
                client_id: 11,
                sequence: 2,
                last_sequence: 9,
            },
            ClientReadIndexOutcome::Value(None),
        );
        let service = GrpcKvService::new(handler);

        let response = service
            .command(Request::new(make_put_request("key", b"value")))
            .await
            .expect("service should respond")
            .into_inner();

        match response.result {
            Some(proto::kv::kv_command_response::Result::StaleSequence(stale)) => {
                assert_eq!(stale.client_id, 11);
                assert_eq!(stale.sequence, 2);
                assert_eq!(stale.last_sequence, 9);
            }
            other => panic!("expected stale_sequence response, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn grpc_kv_service_forwards_read_index_get_request() {
        let handler = RecordingKvHandler::with_outcomes(
            ClientKvCommandOutcome::Value(None),
            ClientReadIndexOutcome::Value(Some(b"data".to_vec())),
        );
        let service = GrpcKvService::new(handler.clone());

        let response = service
            .read_index_get(Request::new(proto::kv::ReadIndexGetRequest {
                key: "key".to_owned(),
                read_id: 99,
            }))
            .await
            .expect("service should accept request")
            .into_inner();

        let recorded_requests = handler.read_index_requests.lock().await;
        assert_eq!(recorded_requests.len(), 1);
        assert_eq!(recorded_requests[0].key, "key");
        assert_eq!(recorded_requests[0].read_id, 99);

        match response.result {
            Some(proto::kv::read_index_get_response::Result::Value(value)) => {
                assert_eq!(value.value, Some(b"data".to_vec()));
            }
            other => panic!("expected value response, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn grpc_kv_service_returns_not_leader_outcome_for_read_index_get() {
        let handler = RecordingKvHandler::with_outcomes(
            ClientKvCommandOutcome::Value(None),
            ClientReadIndexOutcome::NotLeader { leader_id: Some(3) },
        );
        let service = GrpcKvService::new(handler);

        let response = service
            .read_index_get(Request::new(proto::kv::ReadIndexGetRequest {
                key: "key".to_owned(),
                read_id: 1,
            }))
            .await
            .expect("service should respond")
            .into_inner();

        match response.result {
            Some(proto::kv::read_index_get_response::Result::NotLeader(not_leader)) => {
                assert_eq!(not_leader.leader_id, Some(3));
            }
            other => panic!("expected not_leader response, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn grpc_kv_service_rejects_command_with_missing_op_envelope() {
        let handler = RecordingKvHandler::with_outcomes(
            ClientKvCommandOutcome::Value(None),
            ClientReadIndexOutcome::Value(None),
        );
        let service = GrpcKvService::new(handler);

        let returned_status = service
            .command(Request::new(proto::kv::KvCommandRequest {
                client_id: 1,
                sequence: 1,
                op: None,
            }))
            .await
            .expect_err("missing op envelope should fail");

        assert_eq!(returned_status.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn grpc_kv_service_rejects_command_with_missing_inner_op_variant() {
        let handler = RecordingKvHandler::with_outcomes(
            ClientKvCommandOutcome::Value(None),
            ClientReadIndexOutcome::Value(None),
        );
        let service = GrpcKvService::new(handler);

        let returned_status = service
            .command(Request::new(proto::kv::KvCommandRequest {
                client_id: 1,
                sequence: 1,
                op: Some(proto::kv::KvOp { op: None }),
            }))
            .await
            .expect_err("missing inner op variant should fail");

        assert_eq!(returned_status.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn client_command_round_trips_through_proto_for_all_operations() {
        let round_trip_commands = vec![
            ClientKvCommand {
                client_id: 1,
                sequence: 1,
                op: ClientKvOp::Get {
                    key: "a".to_owned(),
                },
            },
            ClientKvCommand {
                client_id: 1,
                sequence: 2,
                op: ClientKvOp::Put {
                    key: "b".to_owned(),
                    value: b"value".to_vec(),
                },
            },
            ClientKvCommand {
                client_id: 1,
                sequence: 3,
                op: ClientKvOp::Delete {
                    key: "c".to_owned(),
                },
            },
            ClientKvCommand {
                client_id: 1,
                sequence: 4,
                op: ClientKvOp::CompareAndSwap {
                    key: "d".to_owned(),
                    expected: Some(b"old".to_vec()),
                    value: b"new".to_vec(),
                },
            },
            ClientKvCommand {
                client_id: 1,
                sequence: 5,
                op: ClientKvOp::CompareAndSwap {
                    key: "e".to_owned(),
                    expected: None,
                    value: b"new".to_vec(),
                },
            },
        ];

        for original_command in round_trip_commands {
            let proto_request = proto_request_from_client_command(original_command.clone());
            let decoded_command =
                client_command_from_proto(proto_request).expect("decoding should succeed");

            assert_eq!(decoded_command, original_command);
        }
    }

    #[test]
    fn client_outcome_from_proto_response_decodes_value_payload() {
        let proto_response = proto::kv::KvCommandResponse {
            result: Some(proto::kv::kv_command_response::Result::Value(
                proto::kv::KvValue {
                    value: Some(b"hello".to_vec()),
                },
            )),
        };

        let decoded_outcome =
            client_outcome_from_proto_response(proto_response).expect("decoding should succeed");

        assert_eq!(
            decoded_outcome,
            ClientKvCommandOutcome::Value(Some(b"hello".to_vec()))
        );
    }

    #[test]
    fn client_outcome_from_proto_response_decodes_not_leader_payload() {
        let proto_response = proto::kv::KvCommandResponse {
            result: Some(proto::kv::kv_command_response::Result::NotLeader(
                proto::kv::KvNotLeader { leader_id: Some(4) },
            )),
        };

        let decoded_outcome =
            client_outcome_from_proto_response(proto_response).expect("decoding should succeed");

        assert_eq!(
            decoded_outcome,
            ClientKvCommandOutcome::NotLeader { leader_id: Some(4) }
        );
    }

    #[test]
    fn client_outcome_from_proto_response_decodes_stale_sequence_payload() {
        let proto_response = proto::kv::KvCommandResponse {
            result: Some(proto::kv::kv_command_response::Result::StaleSequence(
                proto::kv::KvStaleSequence {
                    client_id: 11,
                    sequence: 2,
                    last_sequence: 9,
                },
            )),
        };

        let decoded_outcome =
            client_outcome_from_proto_response(proto_response).expect("decoding should succeed");

        assert_eq!(
            decoded_outcome,
            ClientKvCommandOutcome::StaleSequence {
                client_id: 11,
                sequence: 2,
                last_sequence: 9,
            }
        );
    }

    #[test]
    fn client_outcome_from_proto_response_rejects_missing_payload() {
        let proto_response = proto::kv::KvCommandResponse { result: None };

        let decode_error = client_outcome_from_proto_response(proto_response)
            .expect_err("missing payload should fail");

        assert!(matches!(decode_error, KvServiceError::MissingPayload));
    }

    #[test]
    fn read_index_outcome_from_proto_response_decodes_value_payload() {
        let proto_response = proto::kv::ReadIndexGetResponse {
            result: Some(proto::kv::read_index_get_response::Result::Value(
                proto::kv::KvValue {
                    value: Some(b"data".to_vec()),
                },
            )),
        };

        let decoded_outcome = read_index_outcome_from_proto_response(proto_response)
            .expect("decoding should succeed");

        assert_eq!(
            decoded_outcome,
            ClientReadIndexOutcome::Value(Some(b"data".to_vec()))
        );
    }

    #[test]
    fn read_index_outcome_from_proto_response_decodes_not_leader_payload() {
        let proto_response = proto::kv::ReadIndexGetResponse {
            result: Some(proto::kv::read_index_get_response::Result::NotLeader(
                proto::kv::KvNotLeader { leader_id: Some(2) },
            )),
        };

        let decoded_outcome = read_index_outcome_from_proto_response(proto_response)
            .expect("decoding should succeed");

        assert_eq!(
            decoded_outcome,
            ClientReadIndexOutcome::NotLeader { leader_id: Some(2) }
        );
    }

    #[test]
    fn read_index_outcome_from_proto_response_rejects_missing_payload() {
        let proto_response = proto::kv::ReadIndexGetResponse { result: None };

        let decode_error = read_index_outcome_from_proto_response(proto_response)
            .expect_err("missing payload should fail");

        assert!(matches!(decode_error, KvServiceError::MissingPayload));
    }
}
