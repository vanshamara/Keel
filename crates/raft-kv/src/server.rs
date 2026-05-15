use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use raft_core::{
    Action, ConfChangeSpec, Config, Configuration, EntryKind, LogIndex, Message, Node, NodeId,
    ProposalId, ProposalResult, ReadId, ReadIndexResult, RestoreError,
};
use raft_storage::raft::{RaftStorage, RaftStorageError};
use raft_transport::{
    ChaosDecision, ChaosPolicy, ClientConfChangeOutcome, ClientConfChangeProposal, ClientKvCommand,
    ClientKvCommandOutcome, ClientKvOp, ClientReadIndexGet, ClientReadIndexOutcome,
    ClusterConfigurationSnapshot, GrpcPeerClient, KvCommandHandler, KvServiceError, PeerEnvelope,
    PeerMessageHandler, PeerTransportError,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::Status;

use crate::{
    decode_command, encode_command, KvCommand, KvError, KvOp, KvResult, KvSnapshotError,
    KvStateMachine,
};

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
    pub configuration: Configuration,
    /// Bootstrap node id → transport URI map. The driver seeds its peer
    /// address table from this map at startup; subsequent address updates
    /// arrive through committed `ConfChange` entries.
    pub peer_addresses: BTreeMap<NodeId, String>,
    pub tick_interval: Duration,
    pub inbox_capacity: usize,
    pub outbox_capacity: usize,
    pub route_get_through_read_index: bool,
    pub driver_batch_size: usize,
}

impl RaftKvServerConfig {
    pub fn new(node_config: Config, configuration: Configuration) -> Self {
        Self {
            node_config,
            configuration,
            peer_addresses: BTreeMap::new(),
            tick_interval: DEFAULT_TICK_INTERVAL,
            inbox_capacity: DEFAULT_INBOX_CAPACITY,
            outbox_capacity: DEFAULT_OUTBOX_CAPACITY,
            route_get_through_read_index: true,
            driver_batch_size: DEFAULT_DRIVER_BATCH_SIZE,
        }
    }

    /// Seed the driver's address table from a node id → URI map. Used at
    /// startup when the operator's `peers.toml` bootstrap names every peer
    /// that should be reachable before the first `ConfChange` commits.
    pub fn with_peer_addresses(mut self, peer_addresses: BTreeMap<NodeId, String>) -> Self {
        self.peer_addresses = peer_addresses;
        self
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
    /// Resolved transport URI for `peer_id`. Empty when the address was not
    /// known at bootstrap; in that case the caller is expected to look it up
    /// from a side channel before connecting.
    pub address: String,
    pub receiver: mpsc::Receiver<PeerEnvelope>,
}

/// Result of `RaftKvServer::spawn`.
///
/// The caller receives a handle for sending requests in, a join handle for the
/// driver task, one outbox per peer that was known at bootstrap, and a
/// receiver that streams in outboxes for peers admitted by future
/// `ConfChange` entries. The bootstrap outboxes are returned sorted by peer
/// id for deterministic test setup.
pub struct SpawnedServer {
    pub server: RaftKvServer,
    pub driver_handle: JoinHandle<()>,
    pub peer_outboxes: Vec<PeerOutbox>,
    /// Stream of additional `PeerOutbox`es created at runtime when a
    /// committed `ConfChange` admits a new peer. The caller is expected to
    /// drain this receiver and spawn one outbox link per item so the new
    /// peer can be reached. Drops to `None` once the driver task exits.
    pub new_peer_outboxes: mpsc::Receiver<PeerOutbox>,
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
    ProposeConfChange {
        spec: ConfChangeSpec,
        reply: oneshot::Sender<ClientConfChangeOutcome>,
    },
    GetConfiguration {
        reply: oneshot::Sender<ClusterConfigurationSnapshot>,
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

#[derive(Debug)]
enum DriverError {
    Storage(RaftStorageError),
    SnapshotRestore(KvSnapshotError),
}

impl fmt::Display for DriverError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DriverError::Storage(error) => write!(formatter, "{error}"),
            DriverError::SnapshotRestore(error) => {
                write!(
                    formatter,
                    "failed to restore installed KV snapshot: {error:?}"
                )
            }
        }
    }
}

impl std::error::Error for DriverError {}

impl From<RaftStorageError> for DriverError {
    fn from(error: RaftStorageError) -> Self {
        DriverError::Storage(error)
    }
}

impl From<KvSnapshotError> for DriverError {
    fn from(error: KvSnapshotError) -> Self {
        DriverError::SnapshotRestore(error)
    }
}

struct Driver {
    node: Node,
    state_machine: KvStateMachine,
    storage: RaftStorage,
    peer_senders: BTreeMap<NodeId, mpsc::Sender<PeerEnvelope>>,
    /// Latest known transport address per node id. Seeded from bootstrap
    /// `peers.toml` and updated as `ConfChange` entries commit.
    peer_addresses: BTreeMap<NodeId, String>,
    /// Stream that hands newly-created `PeerOutbox`es to the binary so it
    /// can spawn an outbox link task for each new peer admitted at runtime.
    new_peer_outbox_sender: mpsc::Sender<PeerOutbox>,
    outbox_capacity: usize,
    pending_proposals: BTreeMap<ProposalId, PendingProposal>,
    /// Reply senders for in-flight membership-change proposals. Kept
    /// separate from `pending_proposals` because the outcome type differs.
    pending_conf_changes: BTreeMap<ProposalId, oneshot::Sender<ClientConfChangeOutcome>>,
    pending_reads: BTreeMap<ReadId, PendingRead>,
    next_proposal_id: ProposalId,
    next_read_id: ReadId,
    request_receiver: mpsc::Receiver<DriverRequest>,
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
            config.configuration.clone(),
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

        for peer_id in config
            .configuration
            .replication_peers(config.node_config.id)
        {
            let (sender, receiver) = mpsc::channel(config.outbox_capacity);
            peer_senders.insert(peer_id, sender);
            let address = config
                .peer_addresses
                .get(&peer_id)
                .cloned()
                .unwrap_or_default();
            peer_outboxes.push(PeerOutbox {
                peer_id,
                address,
                receiver,
            });
        }

        let (request_sender, request_receiver) = mpsc::channel(config.inbox_capacity);
        let (new_peer_outbox_sender, new_peer_outboxes_rx) = mpsc::channel(16);
        let node_id = config.node_config.id;

        // Seed the driver's address book from the bootstrap `peer_addresses`
        // and overlay any addresses persisted in a recovered snapshot. The
        // bootstrap entries win for ids in both maps, matching the
        // semantics of `peers.toml` being the operator's authoritative
        // source for the initial cluster's addresses.
        let mut driver_peer_addresses = config.peer_addresses.clone();
        if let Some(recovered_snapshot) = recovered.snapshot.as_ref() {
            for (peer_id, address) in &recovered_snapshot.metadata.addresses {
                driver_peer_addresses
                    .entry(*peer_id)
                    .or_insert_with(|| address.clone());
            }
        }

        let driver = Driver {
            node,
            state_machine,
            storage,
            peer_senders,
            peer_addresses: driver_peer_addresses,
            new_peer_outbox_sender,
            outbox_capacity: config.outbox_capacity,
            pending_proposals: BTreeMap::new(),
            pending_conf_changes: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            next_proposal_id: 1,
            next_read_id: 1,
            request_receiver,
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
            new_peer_outboxes: new_peer_outboxes_rx,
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
            tokio::select! {
                _ = tick.tick() => {
                    let actions = self.node.tick();
                    if let Err(error) = self.process_actions(actions) {
                        eprintln!("raft-kv server: fatal storage failure: {error}");
                        break;
                    }
                }
                received = self.request_receiver.recv() => {
                    let Some(request) = received else { break };
                    if let Err(error) = self.handle_request_batch(request) {
                        eprintln!("raft-kv server: fatal storage failure: {error}");
                        break;
                    }
                }
            }
        }
    }

    fn handle_request_batch(&mut self, first_request: DriverRequest) -> Result<(), DriverError> {
        let mut batched_actions: Vec<Action> = Vec::new();
        let mut pending_peer_acks: Vec<oneshot::Sender<()>> = Vec::new();

        self.apply_request_to_batch(first_request, &mut batched_actions, &mut pending_peer_acks);

        for _ in 1..self.driver_batch_size {
            match self.request_receiver.try_recv() {
                Ok(next_request) => {
                    self.apply_request_to_batch(
                        next_request,
                        &mut batched_actions,
                        &mut pending_peer_acks,
                    );
                }
                Err(mpsc::error::TryRecvError::Empty) => {
                    break;
                }
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    break;
                }
            }
        }

        if !batched_actions.is_empty() {
            self.process_actions(batched_actions)?;
        }

        for ack in pending_peer_acks {
            let _ = ack.send(());
        }

        Ok(())
    }

    fn apply_request_to_batch(
        &mut self,
        request: DriverRequest,
        actions: &mut Vec<Action>,
        pending_peer_acks: &mut Vec<oneshot::Sender<()>>,
    ) {
        match request {
            DriverRequest::Peer { envelope, ack } => {
                actions.extend(self.node.step(envelope.message));
                pending_peer_acks.push(ack);
            }
            DriverRequest::ProposeCommand { command, reply } => {
                self.handle_propose_command(command, reply, actions);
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

                actions.extend(self.node.step(Message::ReadIndexReq { id: read_id }));
            }
            DriverRequest::ProposeConfChange { spec, reply } => {
                let proposal_id = self.next_proposal_id;
                self.next_proposal_id += 1;
                self.pending_conf_changes.insert(proposal_id, reply);
                actions.extend(self.node.step(Message::ProposeConfChange {
                    id: proposal_id,
                    spec,
                }));
            }
            DriverRequest::GetConfiguration { reply } => {
                let configuration = self.node.configuration();
                let snapshot = ClusterConfigurationSnapshot {
                    voters: configuration.voters().iter().copied().collect(),
                    voters_outgoing: configuration.voters_outgoing().iter().copied().collect(),
                    learners: configuration.learners().iter().copied().collect(),
                    addresses: self.peer_addresses.clone(),
                };
                let _ = reply.send(snapshot);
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

    fn process_actions(&mut self, actions: Vec<Action>) -> Result<(), DriverError> {
        let mut outbound_envelopes: Vec<PeerEnvelope> = Vec::new();
        let mut applied_results_this_batch: BTreeMap<LogIndex, Result<KvResult, KvError>> =
            BTreeMap::new();
        let mut proposal_notifications: Vec<(ProposalId, ProposalResult)> = Vec::new();
        let mut read_notifications: Vec<(ReadId, ReadIndexResult)> = Vec::new();
        let mut restored_snapshots: VecDeque<(KvStateMachine, BTreeMap<NodeId, String>)> =
            VecDeque::new();

        for action in &actions {
            if let Action::InstallSnapshot { snapshot } = action {
                let restored_state_machine = KvStateMachine::restore_snapshot(&snapshot.data)?;
                restored_snapshots
                    .push_back((restored_state_machine, snapshot.metadata.addresses.clone()));
            }
        }

        self.storage.apply_actions(actions.iter())?;
        if self.storage.needs_sync() {
            self.storage.sync()?;
        }

        for action in &actions {
            match action {
                Action::SendMessage { to, msg } => {
                    outbound_envelopes.push(PeerEnvelope {
                        from: self.node.id(),
                        to: *to,
                        message: msg.clone(),
                    });
                }
                Action::ApplyEntry { entry } => match &entry.kind {
                    EntryKind::Command(data) => match decode_command(data) {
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
                    },
                    EntryKind::ConfChange(payload) => {
                        self.apply_conf_change(payload);
                    }
                    EntryKind::Noop => {}
                },
                Action::InstallSnapshot { .. } => {
                    let Some((restored_state_machine, addresses)) = restored_snapshots.pop_front()
                    else {
                        continue;
                    };
                    self.state_machine = restored_state_machine;
                    for (peer_id, address) in &addresses {
                        self.peer_addresses
                            .entry(*peer_id)
                            .or_insert_with(|| address.clone());
                    }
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

        for envelope in outbound_envelopes {
            if let Some(sender) = self.peer_senders.get(&envelope.to) {
                let _ = sender.try_send(envelope);
            }
        }

        for (proposal_id, proposal_result) in proposal_notifications {
            // Membership-change proposals live in their own pending map and
            // produce their own outcome shape.
            if let Some(reply) = self.pending_conf_changes.remove(&proposal_id) {
                let conf_outcome = match proposal_result {
                    ProposalResult::Committed { index } => {
                        ClientConfChangeOutcome::Committed { log_index: index }
                    }
                    ProposalResult::NotLeader { leader_id } => {
                        ClientConfChangeOutcome::NotLeader { leader_id }
                    }
                    ProposalResult::ConfChangeRejected { reason } => {
                        ClientConfChangeOutcome::Rejected { reason }
                    }
                };
                let _ = reply.send(conf_outcome);
                continue;
            }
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
                ProposalResult::ConfChangeRejected { .. } => {
                    // KV command path never proposes a ConfChange; this id
                    // is only valid in `pending_conf_changes` above.
                    unreachable!("kv proposal cannot receive a configuration-change rejection")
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

        Ok(())
    }

    /// Apply a committed `ConfChange` payload to the driver-level state: the
    /// peer address table is merged with the entry's updates, new peers
    /// (those now reachable from the active configuration but missing from
    /// `peer_senders`) get a fresh outbox handed off to the binary for
    /// connection, and removed peers have their senders dropped so the
    /// outbox-link task exits on its own.
    fn apply_conf_change(&mut self, payload: &raft_core::ConfChangePayload) {
        for (id, address) in &payload.address_updates {
            self.peer_addresses.insert(*id, address.clone());
        }

        let desired_peers: BTreeMap<NodeId, ()> = payload
            .configuration
            .replication_peers(self.node.id())
            .into_iter()
            .map(|id| (id, ()))
            .collect();

        // Remove peers no longer in the configuration. Dropping the sender
        // closes the outbox-link's channel and the task exits gracefully.
        self.peer_senders
            .retain(|peer_id, _| desired_peers.contains_key(peer_id));

        // Spawn outboxes for peers that just joined.
        for peer_id in desired_peers.keys() {
            if self.peer_senders.contains_key(peer_id) {
                continue;
            }
            let Some(address) = self.peer_addresses.get(peer_id).cloned() else {
                eprintln!(
                    "raft-kv server: cannot open outbox for new peer {peer_id} \
                     (no address registered); ConfChange entry was missing an address_update"
                );
                continue;
            };
            let (sender, receiver) = mpsc::channel(self.outbox_capacity);
            self.peer_senders.insert(*peer_id, sender);
            let outbox = PeerOutbox {
                peer_id: *peer_id,
                address,
                receiver,
            };
            if self.new_peer_outbox_sender.try_send(outbox).is_err() {
                eprintln!(
                    "raft-kv server: failed to hand off new peer outbox for {peer_id}; \
                     dropping peer until next ConfChange"
                );
                self.peer_senders.remove(peer_id);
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

    async fn handle_propose_conf_change(
        &self,
        proposal: ClientConfChangeProposal,
    ) -> Result<ClientConfChangeOutcome, KvServiceError> {
        let (reply_sender, reply_receiver) = oneshot::channel();
        self.request_sender
            .send(DriverRequest::ProposeConfChange {
                spec: proposal.spec,
                reply: reply_sender,
            })
            .await
            .map_err(|_| KvServiceError::Status(Status::unavailable("raft-kv driver shut down")))?;
        reply_receiver.await.map_err(|_| {
            KvServiceError::Status(Status::unavailable("raft-kv driver dropped reply"))
        })
    }

    async fn handle_get_configuration(
        &self,
    ) -> Result<ClusterConfigurationSnapshot, KvServiceError> {
        let (reply_sender, reply_receiver) = oneshot::channel();
        self.request_sender
            .send(DriverRequest::GetConfiguration {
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

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::{Snapshot, SnapshotMetadata};
    use tempfile::TempDir;
    use tokio::sync::mpsc::error::TryRecvError as MpscTryRecvError;
    use tokio::sync::oneshot::error::TryRecvError as OneshotTryRecvError;

    #[test]
    fn invalid_installed_snapshot_stops_batch_before_visibility() {
        let storage_dir = TempDir::new().expect("temp dir should be created");
        let wal_path = storage_dir.path().join("wal");
        let snapshot_dir = storage_dir.path().join("snapshots");
        std::fs::create_dir_all(&snapshot_dir).expect("snapshot directory should be created");
        let storage = RaftStorage::open_with_snapshot_dir(wal_path, snapshot_dir)
            .expect("storage should open");

        let (peer_sender, mut peer_receiver) = mpsc::channel(8);
        let (new_peer_outbox_sender, _new_peer_outbox_receiver) = mpsc::channel(8);
        let (request_sender, request_receiver) = mpsc::channel(8);
        let (client_reply_sender, mut client_reply_receiver) = oneshot::channel();
        let (ack_sender, mut ack_receiver) = oneshot::channel();

        request_sender
            .try_send(DriverRequest::ProposeCommand {
                command: ClientKvCommand {
                    client_id: 9,
                    sequence: 1,
                    op: ClientKvOp::Put {
                        key: "k".to_owned(),
                        value: b"v".to_vec(),
                    },
                },
                reply: client_reply_sender,
            })
            .expect("queued client request should fit");

        let mut peer_senders = BTreeMap::new();
        peer_senders.insert(2, peer_sender);

        let mut driver = Driver {
            node: Node::new(Config::new(1), Configuration::single([1, 2])),
            state_machine: KvStateMachine::new(),
            storage,
            peer_senders,
            peer_addresses: BTreeMap::new(),
            new_peer_outbox_sender,
            outbox_capacity: 8,
            pending_proposals: BTreeMap::new(),
            pending_conf_changes: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            next_proposal_id: 1,
            next_read_id: 1,
            request_receiver,
            tick_interval: DEFAULT_TICK_INTERVAL,
            route_get_through_read_index: true,
            driver_batch_size: 8,
        };

        let bad_snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 1,
                last_included_term: 1,
                configuration: Configuration::single([1, 2]),
                addresses: BTreeMap::new(),
            },
            b"BAD!".to_vec(),
        );
        let first_request = DriverRequest::Peer {
            envelope: PeerEnvelope {
                from: 2,
                to: 1,
                message: Message::InstallSnapshot {
                    from: 2,
                    term: 1,
                    snapshot: bad_snapshot,
                },
            },
            ack: ack_sender,
        };

        let error = driver
            .handle_request_batch(first_request)
            .expect_err("bad snapshot should stop the batch");

        assert!(matches!(
            error,
            DriverError::SnapshotRestore(KvSnapshotError::BadMagic)
        ));
        assert!(matches!(
            peer_receiver.try_recv(),
            Err(MpscTryRecvError::Empty)
        ));
        assert!(matches!(
            ack_receiver.try_recv(),
            Err(OneshotTryRecvError::Closed)
        ));
        assert!(matches!(
            client_reply_receiver.try_recv(),
            Err(OneshotTryRecvError::Empty)
        ));
        assert!(driver.storage.recovered().snapshot.is_none());
    }
}
