use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use raft_core::{
    Action, Config, EntryKind, LogIndex, Message, Node, NodeId, ProposalId, ProposalResult, ReadId,
    ReadIndexResult, RestoreError, Snapshot,
};
use raft_storage::raft::{RaftStorage, RaftStorageError};
use raft_transport::{
    ChaosDecision, ChaosPolicy, ClientKvCommand, ClientKvCommandOutcome, ClientKvOp,
    ClientReadIndexGet, ClientReadIndexOutcome, GrpcPeerClient, KvCommandHandler, KvServiceError,
    PeerEnvelope, PeerMessageHandler, PeerTransportError,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::Status;

use crate::{decode_command, encode_command, KvCommand, KvError, KvOp, KvResult, KvStateMachine};

const DEFAULT_TICK_INTERVAL: Duration = Duration::from_millis(10);
const DEFAULT_INBOX_CAPACITY: usize = 1024;
const DEFAULT_OUTBOX_CAPACITY: usize = 1024;
const DEFAULT_DRIVER_BATCH_SIZE: usize = 64;

/// Configuration for spawning a `RaftKvServer`.
///
/// The `node_config` controls Raft behaviour (election timeouts, voters, etc.)
/// while the remaining knobs tune the async driver around it. The defaults are
/// suitable for tests and small clusters; production deployments may want a
/// longer tick interval and larger channels.
///
/// `route_get_through_read_index` defaults to `true`: when the `Command`
/// endpoint receives a `Get` operation, the driver serves it via the ReadIndex
/// path so the read is linearizable. Set this to `false` to keep `Get`s on the
/// log-backed Phase 2 baseline path, which is useful when benchmarking the two
/// strategies head-to-head.
#[derive(Clone, Debug)]
pub struct RaftKvServerConfig {
    pub node_config: Config,
    pub tick_interval: Duration,
    pub inbox_capacity: usize,
    pub outbox_capacity: usize,
    pub route_get_through_read_index: bool,
    pub driver_batch_size: usize,
}

impl RaftKvServerConfig {
    pub fn new(node_config: Config) -> Self {
        Self {
            node_config,
            tick_interval: DEFAULT_TICK_INTERVAL,
            inbox_capacity: DEFAULT_INBOX_CAPACITY,
            outbox_capacity: DEFAULT_OUTBOX_CAPACITY,
            route_get_through_read_index: true,
            driver_batch_size: DEFAULT_DRIVER_BATCH_SIZE,
        }
    }

    pub fn with_tick_interval(mut self, tick_interval: Duration) -> Self {
        self.tick_interval = tick_interval;
        self
    }

    pub fn with_route_get_through_read_index(mut self, enabled: bool) -> Self {
        self.route_get_through_read_index = enabled;
        self
    }

    pub fn with_driver_batch_size(mut self, driver_batch_size: usize) -> Self {
        self.driver_batch_size = driver_batch_size.max(1);
        self
    }
}

#[derive(Debug)]
pub enum ServerStartError {
    Storage(RaftStorageError),
    Restore(RestoreError),
    StateRecovery(crate::KvRecoveryError),
}

impl std::fmt::Display for ServerStartError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(error) => write!(formatter, "raft storage failed to recover: {error}"),
            Self::Restore(error) => {
                write!(
                    formatter,
                    "raft node failed to restore from storage: {error:?}"
                )
            }
            Self::StateRecovery(error) => {
                write!(
                    formatter,
                    "kv state machine failed to replay log: {error:?}"
                )
            }
        }
    }
}

impl std::error::Error for ServerStartError {}

impl From<RaftStorageError> for ServerStartError {
    fn from(error: RaftStorageError) -> Self {
        Self::Storage(error)
    }
}

impl From<RestoreError> for ServerStartError {
    fn from(error: RestoreError) -> Self {
        Self::Restore(error)
    }
}

impl From<crate::KvRecoveryError> for ServerStartError {
    fn from(error: crate::KvRecoveryError) -> Self {
        Self::StateRecovery(error)
    }
}

/// Cloneable handle to a running `RaftKvServer` driver.
///
/// The handle is the only thing transport adapters need to deliver peer
/// messages and client requests into the driver. It implements both
/// `PeerMessageHandler` and `KvCommandHandler` so it can be plugged directly
/// into `GrpcPeerService` and `GrpcKvService`.
#[derive(Clone)]
pub struct RaftKvServer {
    node_id: NodeId,
    request_sender: mpsc::Sender<DriverRequest>,
}

/// Outbound peer envelope stream for one peer node.
///
/// Each peer that the local node knows about gets its own queue. The driver
/// drops messages into the queue with `try_send`, which is consistent with
/// Raft's tolerance for message loss; the consumer (a gRPC client task) reads
/// from `receiver` and forwards to the remote peer.
pub struct PeerOutbox {
    pub peer_id: NodeId,
    pub receiver: mpsc::Receiver<PeerEnvelope>,
}

/// Result of `RaftKvServer::spawn`.
///
/// The caller receives a handle for sending requests in, a join handle for the
/// driver task, and one outbox per peer that must be wired to a peer transport
/// client. The outboxes are returned sorted by peer id for deterministic test
/// setup.
pub struct SpawnedServer {
    pub server: RaftKvServer,
    pub driver_handle: JoinHandle<()>,
    pub peer_outboxes: Vec<PeerOutbox>,
}

enum DriverRequest {
    Peer {
        envelope: PeerEnvelope,
        ack: oneshot::Sender<()>,
    },
    ProposeCommand {
        command: ClientKvCommand,
        reply: oneshot::Sender<ClientKvCommandOutcome>,
    },
    ReadIndexGet {
        request: ClientReadIndexGet,
        reply: oneshot::Sender<ClientReadIndexOutcome>,
    },
}

struct PendingProposal {
    sender: oneshot::Sender<ClientKvCommandOutcome>,
}

enum PendingReadReply {
    ReadIndex(oneshot::Sender<ClientReadIndexOutcome>),
    Command(oneshot::Sender<ClientKvCommandOutcome>),
}

struct PendingRead {
    key: String,
    reply: PendingReadReply,
}

struct Driver {
    node: Node,
    state_machine: KvStateMachine,
    storage: RaftStorage,
    peer_senders: BTreeMap<NodeId, mpsc::Sender<PeerEnvelope>>,
    pending_proposals: BTreeMap<ProposalId, PendingProposal>,
    pending_reads: BTreeMap<ReadId, PendingRead>,
    next_proposal_id: ProposalId,
    next_read_id: ReadId,
    request_receiver: mpsc::Receiver<DriverRequest>,
    deferred_request: Option<DriverRequest>,
    tick_interval: Duration,
    route_get_through_read_index: bool,
    driver_batch_size: usize,
}

impl RaftKvServer {
    /// Spawn a Raft + KV driver task, returning a handle plus the per-peer
    /// outbound envelope queues that the caller must drain into a real
    /// transport.
    ///
    /// The driver recovers the Raft node and KV state machine from `storage`
    /// before any messages are processed, so callers can safely call
    /// `RaftStorage::open_with_snapshot_dir` and pass the result directly.
    pub fn spawn(
        config: RaftKvServerConfig,
        storage: RaftStorage,
    ) -> Result<SpawnedServer, ServerStartError> {
        let recovered = storage.recovered().clone();
        let node = Node::restore_with_snapshot(
            config.node_config.clone(),
            recovered.hard_state.clone(),
            recovered.snapshot.clone(),
            recovered.log.clone(),
        )?;
        let state_machine = KvStateMachine::recover_from_snapshot_and_committed_log(
            recovered.snapshot.as_ref(),
            &recovered.log,
            recovered.hard_state.commit_index,
        )?;

        let mut peer_senders: BTreeMap<NodeId, mpsc::Sender<PeerEnvelope>> = BTreeMap::new();
        let mut peer_outboxes: Vec<PeerOutbox> = Vec::new();

        for peer_id in config.node_config.peers() {
            let (sender, receiver) = mpsc::channel(config.outbox_capacity);
            peer_senders.insert(peer_id, sender);
            peer_outboxes.push(PeerOutbox { peer_id, receiver });
        }

        let (request_sender, request_receiver) = mpsc::channel(config.inbox_capacity);
        let node_id = config.node_config.id;

        let driver = Driver {
            node,
            state_machine,
            storage,
            peer_senders,
            pending_proposals: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            next_proposal_id: 1,
            next_read_id: 1,
            request_receiver,
            deferred_request: None,
            tick_interval: config.tick_interval,
            route_get_through_read_index: config.route_get_through_read_index,
            driver_batch_size: config.driver_batch_size,
        };

        let driver_handle = tokio::spawn(async move {
            driver.run().await;
        });

        Ok(SpawnedServer {
            server: RaftKvServer {
                node_id,
                request_sender,
            },
            driver_handle,
            peer_outboxes,
        })
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }
}

impl Driver {
    async fn run(mut self) {
        let mut tick = tokio::time::interval(self.tick_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            if let Some(request) = self.deferred_request.take() {
                self.handle_request(request);
                continue;
            }

            tokio::select! {
                _ = tick.tick() => {
                    let actions = self.node.tick();
                    self.process_actions(actions);
                }
                received = self.request_receiver.recv() => {
                    let Some(request) = received else { break };
                    self.handle_request_batch(request);
                }
            }
        }
    }

    fn handle_request_batch(&mut self, first_request: DriverRequest) {
        let mut actions: Vec<Action> = Vec::new();

        let DriverRequest::ProposeCommand { command, reply } = first_request else {
            self.handle_request(first_request);
            return;
        };

        self.handle_propose_command(command, reply, &mut actions);

        for _ in 1..self.driver_batch_size {
            match self.request_receiver.try_recv() {
                Ok(DriverRequest::ProposeCommand { command, reply }) => {
                    self.handle_propose_command(command, reply, &mut actions);
                }
                Ok(request) => {
                    self.deferred_request = Some(request);
                    break;
                }
                Err(mpsc::error::TryRecvError::Empty) => {
                    break;
                }
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    break;
                }
            }
        }

        if !actions.is_empty() {
            self.process_actions(actions);
        }
    }

    fn handle_request(&mut self, request: DriverRequest) {
        match request {
            DriverRequest::Peer { envelope, ack } => {
                let actions = self.node.step(envelope.message);
                self.process_actions(actions);
                let _ = ack.send(());
            }
            DriverRequest::ProposeCommand { command, reply } => {
                let mut actions: Vec<Action> = Vec::new();
                self.handle_propose_command(command, reply, &mut actions);
                self.process_actions(actions);
            }
            DriverRequest::ReadIndexGet { request, reply } => {
                let read_id = self.next_read_id;
                self.next_read_id += 1;

                self.pending_reads.insert(
                    read_id,
                    PendingRead {
                        key: request.key,
                        reply: PendingReadReply::ReadIndex(reply),
                    },
                );

                let actions = self.node.step(Message::ReadIndexReq { id: read_id });
                self.process_actions(actions);
            }
        }
    }

    fn handle_propose_command(
        &mut self,
        command: ClientKvCommand,
        reply: oneshot::Sender<ClientKvCommandOutcome>,
        actions: &mut Vec<Action>,
    ) {
        if self.route_get_through_read_index {
            if let ClientKvOp::Get { key } = &command.op {
                let key_for_read = key.clone();
                let read_id = self.next_read_id;
                self.next_read_id += 1;

                self.pending_reads.insert(
                    read_id,
                    PendingRead {
                        key: key_for_read,
                        reply: PendingReadReply::Command(reply),
                    },
                );

                actions.extend(self.node.step(Message::ReadIndexReq { id: read_id }));
                return;
            }
        }

        let kv_command = KvCommand {
            client_id: command.client_id,
            sequence: command.sequence,
            op: kv_op_from_client_op(command.op),
        };
        let encoded_command = encode_command(&kv_command);
        let proposal_id = self.next_proposal_id;
        self.next_proposal_id += 1;

        self.pending_proposals
            .insert(proposal_id, PendingProposal { sender: reply });

        actions.extend(self.node.step(Message::Propose {
            id: proposal_id,
            data: encoded_command,
        }));
    }

    fn process_actions(&mut self, actions: Vec<Action>) {
        let mut outbound_envelopes: Vec<PeerEnvelope> = Vec::new();
        let mut applied_results_this_batch: BTreeMap<LogIndex, Result<KvResult, KvError>> =
            BTreeMap::new();
        let mut snapshot_to_restore: Option<Snapshot> = None;
        let mut proposal_notifications: Vec<(ProposalId, ProposalResult)> = Vec::new();
        let mut read_notifications: Vec<(ReadId, ReadIndexResult)> = Vec::new();

        for action in &actions {
            match action {
                Action::SendMessage { to, msg } => {
                    outbound_envelopes.push(PeerEnvelope {
                        from: self.node.id(),
                        to: *to,
                        message: msg.clone(),
                    });
                }
                Action::ApplyEntry { entry } => {
                    if let EntryKind::Command(data) = &entry.kind {
                        match decode_command(data) {
                            Ok(decoded_command) => {
                                let apply_result = self.state_machine.apply(decoded_command);
                                applied_results_this_batch.insert(entry.index, apply_result);
                            }
                            Err(_) => {
                                eprintln!(
                                    "raft-kv server: failed to decode committed entry at index {}",
                                    entry.index
                                );
                            }
                        }
                    }
                }
                Action::InstallSnapshot { snapshot } => {
                    snapshot_to_restore = Some(snapshot.clone());
                }
                Action::NotifyProposal { id, result } => {
                    proposal_notifications.push((*id, result.clone()));
                }
                Action::NotifyReadIndex { id, result } => {
                    read_notifications.push((*id, result.clone()));
                }
                Action::PersistHardState { .. }
                | Action::AppendLog { .. }
                | Action::TruncateLog { .. }
                | Action::ResetElectionTimer { .. } => {}
            }
        }

        if let Some(snapshot) = &snapshot_to_restore {
            match KvStateMachine::restore_snapshot(&snapshot.data) {
                Ok(restored_state_machine) => {
                    self.state_machine = restored_state_machine;
                }
                Err(error) => {
                    eprintln!(
                        "raft-kv server: failed to restore KV state from installed snapshot: {error:?}"
                    );
                }
            }
        }

        if let Err(error) = self.storage.apply_actions(actions.iter()) {
            eprintln!("raft-kv server: storage write failed: {error}");
        }
        if self.storage.needs_sync() {
            if let Err(error) = self.storage.sync() {
                eprintln!("raft-kv server: storage sync failed: {error}");
            }
        }

        for envelope in outbound_envelopes {
            if let Some(sender) = self.peer_senders.get(&envelope.to) {
                let _ = sender.try_send(envelope);
            }
        }

        for (proposal_id, proposal_result) in proposal_notifications {
            let Some(pending) = self.pending_proposals.remove(&proposal_id) else {
                continue;
            };
            let outcome = match proposal_result {
                ProposalResult::Committed { index } => {
                    outcome_from_apply_result(applied_results_this_batch.remove(&index))
                }
                ProposalResult::NotLeader { leader_id } => {
                    ClientKvCommandOutcome::NotLeader { leader_id }
                }
            };
            let _ = pending.sender.send(outcome);
        }

        for (read_id, read_result) in read_notifications {
            let Some(pending) = self.pending_reads.remove(&read_id) else {
                continue;
            };

            let resolved_value = match read_result {
                ReadIndexResult::Ready { index: _ } => Some(
                    self.state_machine
                        .get(&pending.key)
                        .map(|value| value.to_vec()),
                ),
                ReadIndexResult::NotLeader { .. } => None,
            };
            let not_leader_id = match read_result {
                ReadIndexResult::NotLeader { leader_id } => Some(leader_id),
                ReadIndexResult::Ready { .. } => None,
            };

            match pending.reply {
                PendingReadReply::ReadIndex(read_index_sender) => {
                    let outcome = match resolved_value {
                        Some(read_value) => ClientReadIndexOutcome::Value(read_value),
                        None => ClientReadIndexOutcome::NotLeader {
                            leader_id: not_leader_id.unwrap_or(None),
                        },
                    };
                    let _ = read_index_sender.send(outcome);
                }
                PendingReadReply::Command(command_sender) => {
                    let outcome = match resolved_value {
                        Some(read_value) => ClientKvCommandOutcome::Value(read_value),
                        None => ClientKvCommandOutcome::NotLeader {
                            leader_id: not_leader_id.unwrap_or(None),
                        },
                    };
                    let _ = command_sender.send(outcome);
                }
            }
        }
    }
}

#[tonic::async_trait]
impl PeerMessageHandler for RaftKvServer {
    async fn handle_peer_message(&self, envelope: PeerEnvelope) -> Result<(), PeerTransportError> {
        let (ack_sender, ack_receiver) = oneshot::channel();
        self.request_sender
            .send(DriverRequest::Peer {
                envelope,
                ack: ack_sender,
            })
            .await
            .map_err(|_| {
                PeerTransportError::Status(Status::unavailable("raft-kv driver shut down"))
            })?;
        ack_receiver.await.map_err(|_| {
            PeerTransportError::Status(Status::unavailable("raft-kv driver dropped ack"))
        })?;

        Ok(())
    }
}

#[tonic::async_trait]
impl KvCommandHandler for RaftKvServer {
    async fn handle_command(
        &self,
        command: ClientKvCommand,
    ) -> Result<ClientKvCommandOutcome, KvServiceError> {
        let (reply_sender, reply_receiver) = oneshot::channel();
        self.request_sender
            .send(DriverRequest::ProposeCommand {
                command,
                reply: reply_sender,
            })
            .await
            .map_err(|_| KvServiceError::Status(Status::unavailable("raft-kv driver shut down")))?;
        reply_receiver.await.map_err(|_| {
            KvServiceError::Status(Status::unavailable("raft-kv driver dropped reply"))
        })
    }

    async fn handle_read_index_get(
        &self,
        request: ClientReadIndexGet,
    ) -> Result<ClientReadIndexOutcome, KvServiceError> {
        let (reply_sender, reply_receiver) = oneshot::channel();
        self.request_sender
            .send(DriverRequest::ReadIndexGet {
                request,
                reply: reply_sender,
            })
            .await
            .map_err(|_| KvServiceError::Status(Status::unavailable("raft-kv driver shut down")))?;
        reply_receiver.await.map_err(|_| {
            KvServiceError::Status(Status::unavailable("raft-kv driver dropped reply"))
        })
    }
}

fn kv_op_from_client_op(op: ClientKvOp) -> KvOp {
    match op {
        ClientKvOp::Get { key } => KvOp::Get { key },
        ClientKvOp::Put { key, value } => KvOp::Put { key, value },
        ClientKvOp::Delete { key } => KvOp::Delete { key },
        ClientKvOp::CompareAndSwap {
            key,
            expected,
            value,
        } => KvOp::CompareAndSwap {
            key,
            expected,
            value,
        },
    }
}

const PEER_LINK_INITIAL_BACKOFF: Duration = Duration::from_millis(50);
const PEER_LINK_MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Pump outbound peer envelopes into a remote `GrpcPeerClient`, reconnecting
/// with exponential backoff on transport errors.
///
/// This helper is meant to be spawned once per `PeerOutbox` returned by
/// `RaftKvServer::spawn`. It exits cleanly when the outbox channel closes,
/// which happens when the local driver shuts down. Send failures cause the
/// envelope to be dropped (consistent with Raft's tolerance for lost
/// messages) and the gRPC connection to be reopened.
pub async fn run_peer_outbox_link(mut outbox: PeerOutbox, peer_uri: String) {
    let mut current_backoff = PEER_LINK_INITIAL_BACKOFF;

    loop {
        let mut peer_client = match GrpcPeerClient::connect(peer_uri.clone()).await {
            Ok(connected_client) => {
                current_backoff = PEER_LINK_INITIAL_BACKOFF;
                connected_client
            }
            Err(error) => {
                eprintln!(
                    "raft-kv server: failed to connect to peer {} at {peer_uri}: {error}",
                    outbox.peer_id
                );
                tokio::time::sleep(current_backoff).await;
                current_backoff = (current_backoff * 2).min(PEER_LINK_MAX_BACKOFF);
                continue;
            }
        };

        let mut connection_is_alive = true;
        while connection_is_alive {
            let Some(envelope) = outbox.receiver.recv().await else {
                return;
            };

            if let Err(error) = peer_client.send(envelope).await {
                eprintln!(
                    "raft-kv server: peer {} send failed, reconnecting: {error}",
                    outbox.peer_id
                );
                connection_is_alive = false;
            }
        }
    }
}

const CHAOS_FORWARD_CHANNEL_CAPACITY: usize = 1024;

/// Pump outbound peer envelopes into a remote `GrpcPeerClient`, but route each
/// envelope through the supplied `ChaosPolicy` first.
///
/// The policy decides whether the envelope is dropped, delivered immediately,
/// or delivered after a configurable delay. Delayed deliveries are scheduled
/// on independent tokio tasks so the outbox channel never blocks; this also
/// makes reordering observable (e.g. a 10 ms-delayed envelope can land after
/// a later 5 ms-delayed envelope).
pub async fn run_peer_outbox_link_with_chaos(
    mut outbox: PeerOutbox,
    peer_uri: String,
    chaos_policy: Arc<dyn ChaosPolicy>,
) {
    let (forward_sender, forward_receiver) =
        mpsc::channel::<PeerEnvelope>(CHAOS_FORWARD_CHANNEL_CAPACITY);
    let forward_peer_id = outbox.peer_id;
    let forwarder_handle = tokio::spawn(forward_envelopes_to_peer(
        forward_receiver,
        peer_uri.clone(),
        forward_peer_id,
    ));

    while let Some(envelope) = outbox.receiver.recv().await {
        match chaos_policy.decide(&envelope) {
            ChaosDecision::Drop => {
                continue;
            }
            ChaosDecision::Deliver => {
                let _ = forward_sender.try_send(envelope);
            }
            ChaosDecision::DeliverAfter { delay } => {
                let delayed_sender = forward_sender.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    let _ = delayed_sender.try_send(envelope);
                });
            }
        }
    }

    drop(forward_sender);
    let _ = forwarder_handle.await;
}

async fn forward_envelopes_to_peer(
    mut incoming_envelopes: mpsc::Receiver<PeerEnvelope>,
    peer_uri: String,
    peer_id: NodeId,
) {
    let mut current_backoff = PEER_LINK_INITIAL_BACKOFF;

    loop {
        let mut peer_client = match GrpcPeerClient::connect(peer_uri.clone()).await {
            Ok(connected_client) => {
                current_backoff = PEER_LINK_INITIAL_BACKOFF;
                connected_client
            }
            Err(error) => {
                eprintln!(
                    "raft-kv server: chaos link failed to connect to peer {peer_id} at {peer_uri}: {error}"
                );
                tokio::time::sleep(current_backoff).await;
                current_backoff = (current_backoff * 2).min(PEER_LINK_MAX_BACKOFF);
                continue;
            }
        };

        let mut connection_is_alive = true;
        while connection_is_alive {
            let Some(envelope) = incoming_envelopes.recv().await else {
                return;
            };

            if let Err(error) = peer_client.send(envelope).await {
                eprintln!(
                    "raft-kv server: chaos link peer {peer_id} send failed, reconnecting: {error}"
                );
                connection_is_alive = false;
            }
        }
    }
}

fn outcome_from_apply_result(
    apply_result: Option<Result<KvResult, KvError>>,
) -> ClientKvCommandOutcome {
    match apply_result {
        Some(Ok(KvResult::Value(value))) => ClientKvCommandOutcome::Value(value),
        Some(Ok(KvResult::PreviousValue(previous))) => ClientKvCommandOutcome::Value(previous),
        Some(Ok(KvResult::CompareAndSwap {
            applied: _,
            previous,
        })) => ClientKvCommandOutcome::Value(previous),
        Some(Err(KvError::StaleSequence {
            client_id,
            sequence,
            last_sequence,
        })) => ClientKvCommandOutcome::StaleSequence {
            client_id,
            sequence,
            last_sequence,
        },
        None => ClientKvCommandOutcome::Value(None),
    }
}
