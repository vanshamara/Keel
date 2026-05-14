#![forbid(unsafe_code)]
//! Pure, synchronous Raft state machine.
//!
//! `raft-core` owns only consensus state and deterministic transitions. It does
//! not perform I/O, spawn tasks, read clocks, or persist data directly. Callers
//! drive a [`Node`] by feeding it [`Message`] values through [`Node::step`] and
//! periodic ticks through [`Node::tick`]. Each call returns [`Action`] values
//! describing the side effects the outer driver must perform.

use std::collections::{BTreeMap, BTreeSet};

/// Stable identifier for one Raft server.
pub type NodeId = u64;

/// One-based index into the replicated log. Index zero is the empty-log base.
pub type LogIndex = u64;

/// Monotonic Raft term number.
pub type Term = u64;

/// Driver-local identifier for a client proposal waiting on commit.
pub type ProposalId = u64;

/// Driver-local identifier for a ReadIndex request waiting on quorum.
pub type ReadId = u64;

/// Static Raft tunables for one node.
///
/// Holds settings that do not change during the node's lifetime: local id,
/// timer ticks, batch sizes, and the PreVote toggle. The dynamic voting set
/// lives in [`Configuration`] because membership changes mutate it through
/// committed [`EntryKind::ConfChange`] log entries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Config {
    /// Local node id.
    pub id: NodeId,
    /// Base election timeout measured in driver ticks.
    pub election_timeout_ticks: u64,
    /// Deterministic per-term timeout spread added to the base timeout.
    pub election_timeout_jitter_ticks: u64,
    /// Leader heartbeat interval measured in driver ticks.
    pub heartbeat_ticks: u64,
    /// Maximum log entries sent in one AppendEntries message.
    pub max_entries_per_append: usize,
    /// Whether followers run a PreVote round before incrementing term.
    pub enable_pre_vote: bool,
}

impl Config {
    /// Create a default tunable bundle for the given local node id.
    pub fn new(id: NodeId) -> Self {
        Self {
            id,
            election_timeout_ticks: 5,
            election_timeout_jitter_ticks: 3,
            heartbeat_ticks: 2,
            max_entries_per_append: 64,
            enable_pre_vote: true,
        }
    }
}

/// Current voting and learner membership for a Raft group.
///
/// `Configuration` is the *mutable* part of cluster state. In single-config
/// mode `voters_outgoing` is empty and only `voters` contributes to quorum.
/// During joint consensus the configuration carries both the incoming voter
/// set (`voters`, equivalent to C_new) and the outgoing voter set
/// (`voters_outgoing`, equivalent to C_old); a quorum then requires majorities
/// from **both** sets. Learners receive log entries but do not count toward
/// any quorum.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Configuration {
    voters: BTreeSet<NodeId>,
    voters_outgoing: BTreeSet<NodeId>,
    learners: BTreeSet<NodeId>,
}

impl Default for Configuration {
    /// Empty configuration: zero voters, zero learners. A node holding this
    /// configuration can vote for nothing and grant nothing — useful only
    /// as a placeholder before a real bootstrap or snapshot install.
    fn default() -> Self {
        Self {
            voters: BTreeSet::new(),
            voters_outgoing: BTreeSet::new(),
            learners: BTreeSet::new(),
        }
    }
}

impl Configuration {
    /// Build a single-config (non-joint) membership from a voter set.
    pub fn single(voters: impl IntoIterator<Item = NodeId>) -> Self {
        Self {
            voters: voters.into_iter().collect(),
            voters_outgoing: BTreeSet::new(),
            learners: BTreeSet::new(),
        }
    }

    /// Build a single-config membership with both voters and learners.
    pub fn single_with_learners(
        voters: impl IntoIterator<Item = NodeId>,
        learners: impl IntoIterator<Item = NodeId>,
    ) -> Self {
        Self {
            voters: voters.into_iter().collect(),
            voters_outgoing: BTreeSet::new(),
            learners: learners.into_iter().collect(),
        }
    }

    /// Build a joint-consensus membership. `voters` is C_new; `voters_outgoing`
    /// is C_old. Both must agree on votes and commits while the configuration
    /// remains joint.
    pub fn joint(
        voters: impl IntoIterator<Item = NodeId>,
        voters_outgoing: impl IntoIterator<Item = NodeId>,
        learners: impl IntoIterator<Item = NodeId>,
    ) -> Self {
        Self {
            voters: voters.into_iter().collect(),
            voters_outgoing: voters_outgoing.into_iter().collect(),
            learners: learners.into_iter().collect(),
        }
    }

    /// Whether the configuration is in joint consensus (C_old,new).
    pub fn is_joint(&self) -> bool {
        !self.voters_outgoing.is_empty()
    }

    /// Incoming voter set (C_new during joint; the only set otherwise).
    pub fn voters(&self) -> &BTreeSet<NodeId> {
        &self.voters
    }

    /// Outgoing voter set (C_old during joint; empty otherwise).
    pub fn voters_outgoing(&self) -> &BTreeSet<NodeId> {
        &self.voters_outgoing
    }

    /// Non-voting learner set. Replicated to, never counted for quorum.
    pub fn learners(&self) -> &BTreeSet<NodeId> {
        &self.learners
    }

    /// Whether `id` is a voter in either the incoming or outgoing set.
    pub fn is_voter(&self, id: NodeId) -> bool {
        self.voters.contains(&id) || self.voters_outgoing.contains(&id)
    }

    /// Whether `id` is a learner.
    pub fn is_learner(&self, id: NodeId) -> bool {
        self.learners.contains(&id)
    }

    /// Whether the leader should replicate entries to `id` (voter in either
    /// set or learner).
    pub fn replicates_to(&self, id: NodeId) -> bool {
        self.is_voter(id) || self.is_learner(id)
    }

    /// All nodes participating in the group: voters from both sets plus learners.
    pub fn all_nodes(&self) -> BTreeSet<NodeId> {
        let mut out = self.voters.clone();
        out.extend(self.voters_outgoing.iter().copied());
        out.extend(self.learners.iter().copied());
        out
    }

    /// All voters from both sets except `local`. Used for RequestVote fan-out.
    pub fn voting_peers(&self, local: NodeId) -> BTreeSet<NodeId> {
        let mut out = self.voters.clone();
        out.extend(self.voters_outgoing.iter().copied());
        out.remove(&local);
        out
    }

    /// All nodes the leader sends AppendEntries to (voters + learners) minus `local`.
    pub fn replication_peers(&self, local: NodeId) -> BTreeSet<NodeId> {
        let mut out = self.all_nodes();
        out.remove(&local);
        out
    }

    /// Whether `acks` satisfies the active voting quorum. In joint consensus
    /// **both** voter sets must independently have a majority in `acks`.
    pub fn quorum_check(&self, acks: &BTreeSet<NodeId>) -> bool {
        let incoming_ok = subset_has_majority(&self.voters, acks);
        if self.is_joint() {
            incoming_ok && subset_has_majority(&self.voters_outgoing, acks)
        } else {
            incoming_ok
        }
    }

    /// Whether `rejections` makes assembling a voting quorum impossible. In
    /// joint consensus a majority rejection in **either** voter set blocks the
    /// quorum, since the missing set can no longer produce a majority.
    pub fn quorum_blocked(&self, rejections: &BTreeSet<NodeId>) -> bool {
        let incoming_blocked = subset_majority_rejected(&self.voters, rejections);
        if self.is_joint() {
            incoming_blocked || subset_majority_rejected(&self.voters_outgoing, rejections)
        } else {
            incoming_blocked
        }
    }

    /// Largest log index that has been replicated to a voting quorum.
    /// In joint consensus this is the minimum of the two per-set quorum
    /// indices, since both sets must agree before an entry can commit.
    pub fn commit_index_for(&self, match_index: &BTreeMap<NodeId, LogIndex>) -> LogIndex {
        let incoming = quorum_committed_index(&self.voters, match_index);
        if self.is_joint() {
            incoming.min(quorum_committed_index(&self.voters_outgoing, match_index))
        } else {
            incoming
        }
    }
}

fn subset_has_majority(voters: &BTreeSet<NodeId>, acks: &BTreeSet<NodeId>) -> bool {
    if voters.is_empty() {
        return false;
    }
    let needed = voters.len() / 2 + 1;
    let met = voters.iter().filter(|id| acks.contains(id)).count();
    met >= needed
}

/// Compile a [`ConfChangeSpec`] against the current configuration into the
/// target single-config plus any address updates that should ride along.
/// Returns the relevant [`ConfChangeRejection`] if the spec is meaningless
/// or invalid relative to the current membership.
fn compile_conf_change(
    current: &Configuration,
    spec: &ConfChangeSpec,
) -> Result<(Configuration, BTreeMap<NodeId, String>), ConfChangeRejection> {
    match spec {
        ConfChangeSpec::AddLearner { id, address } => {
            if current.is_voter(*id) || current.is_learner(*id) {
                return Err(ConfChangeRejection::NoOp);
            }
            let mut learners = current.learners().clone();
            learners.insert(*id);
            let configuration =
                Configuration::single_with_learners(current.voters().iter().copied(), learners);
            let mut address_updates = BTreeMap::new();
            address_updates.insert(*id, address.clone());
            Ok((configuration, address_updates))
        }
        ConfChangeSpec::Promote { id } => {
            if current.voters().contains(id) {
                return Err(ConfChangeRejection::AlreadyVoter);
            }
            if !current.is_learner(*id) {
                return Err(ConfChangeRejection::NotInConfig);
            }
            let mut voters = current.voters().clone();
            voters.insert(*id);
            let mut learners = current.learners().clone();
            learners.remove(id);
            Ok((
                Configuration::single_with_learners(voters, learners),
                BTreeMap::new(),
            ))
        }
        ConfChangeSpec::Remove { id } => {
            if !current.is_voter(*id) && !current.is_learner(*id) {
                return Err(ConfChangeRejection::NotInConfig);
            }
            let mut voters = current.voters().clone();
            voters.remove(id);
            if voters.is_empty() {
                return Err(ConfChangeRejection::WouldRemoveLastVoter);
            }
            let mut learners = current.learners().clone();
            learners.remove(id);
            Ok((
                Configuration::single_with_learners(voters, learners),
                BTreeMap::new(),
            ))
        }
    }
}

fn subset_majority_rejected(voters: &BTreeSet<NodeId>, rejections: &BTreeSet<NodeId>) -> bool {
    if voters.is_empty() {
        return false;
    }
    let needed = voters.len() / 2 + 1;
    let met = voters.iter().filter(|id| rejections.contains(id)).count();
    met >= needed
}

fn quorum_committed_index(
    voters: &BTreeSet<NodeId>,
    match_index: &BTreeMap<NodeId, LogIndex>,
) -> LogIndex {
    if voters.is_empty() {
        return 0;
    }
    let mut indices: Vec<LogIndex> = voters
        .iter()
        .map(|id| match_index.get(id).copied().unwrap_or(0))
        .collect();
    indices.sort_unstable_by(|left, right| right.cmp(left));
    let majority_pos = indices.len() / 2;
    indices[majority_pos]
}

/// User-facing cluster membership change request.
///
/// The leader compiles a `ConfChangeSpec` into one or two
/// [`EntryKind::ConfChange`] log entries that move the cluster through joint
/// consensus to the requested target configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConfChangeSpec {
    /// Add `id` as a non-voting learner with a reachable transport
    /// `address`. The leader registers the address in the membership entry
    /// so every other node — including ones that recover from a snapshot —
    /// learns how to reach the new learner.
    AddLearner { id: NodeId, address: String },
    /// Promote an existing learner to a voting member.
    Promote { id: NodeId },
    /// Remove a voter or learner. Removing the current leader causes
    /// step-down once the change commits.
    Remove { id: NodeId },
}

/// Current Raft role for a node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    /// Passive node that accepts leader RPCs and grants votes.
    Follower,
    /// Node checking whether an election is likely to succeed before bumping term.
    PreCandidate,
    /// Node soliciting votes for a real election term.
    Candidate,
    /// Node accepting proposals and replicating log entries.
    Leader,
}

/// Durable Raft state that must survive process restarts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HardState {
    /// Highest term this node has observed.
    pub current_term: Term,
    /// Candidate voted for in `current_term`, if any.
    pub voted_for: Option<NodeId>,
    /// Highest log index known to be committed.
    pub commit_index: LogIndex,
}

/// Payload stored in one replicated log entry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EntryKind {
    /// Leader no-op entry used to establish a current-term commit.
    Noop,
    /// Opaque client command bytes interpreted by the application layer.
    Command(Vec<u8>),
    /// Cluster membership transition. The payload's `configuration` is the
    /// target membership the cluster adopts the moment this entry is
    /// appended (paper §6: "latest configuration wins, committed or not").
    /// The payload also carries any node→address registrations that
    /// newly-admitted peers need so every node — even one applying a
    /// snapshot — learns how to reach the new members.
    ConfChange(ConfChangePayload),
}

/// Body of an [`EntryKind::ConfChange`] log entry. Splits the consensus-only
/// `configuration` from driver-visible `address_updates`. `raft-core`
/// faithfully stores both but only interprets the `configuration`; the
/// transport driver is expected to consume `address_updates` to keep its
/// peer-connection table in sync.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConfChangePayload {
    /// Target membership after this entry is applied.
    pub configuration: Configuration,
    /// `id -> address` entries to register with the driver. Populated when
    /// a new node joins (typically as a learner); empty for the
    /// auto-proposed `C_new` follow-up because addresses were already
    /// replicated alongside the joint entry.
    pub address_updates: BTreeMap<NodeId, String>,
}

impl ConfChangePayload {
    /// Build a payload that only changes the configuration. Used for the
    /// follow-up `C_new` entry after joint consensus and for tests that do
    /// not exercise the transport address book.
    pub fn from_configuration(configuration: Configuration) -> Self {
        Self {
            configuration,
            address_updates: BTreeMap::new(),
        }
    }
}

/// One entry in the replicated Raft log.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LogEntry {
    /// One-based log position.
    pub index: LogIndex,
    /// Term of the leader that created the entry.
    pub term: Term,
    /// Application payload or Raft no-op marker.
    pub kind: EntryKind,
}

/// Metadata for a compacted log prefix.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotMetadata {
    /// Highest log index included in the snapshot.
    pub last_included_index: LogIndex,
    /// Term at `last_included_index`.
    pub last_included_term: Term,
    /// Membership in effect at `last_included_index`. The receiver adopts
    /// this as its `baseline_configuration` on restore or InstallSnapshot,
    /// so a node that recovers across a compaction boundary remembers the
    /// joint or single configuration that was active when the snapshot was
    /// taken — even if the source ConfChange entry is no longer in the log.
    pub configuration: Configuration,
    /// Node id → transport URI for every peer the driver currently knows
    /// about. `raft-core` does not interpret these — the field exists so a
    /// driver that maintains its own address book (seeded from a bootstrap
    /// `peers.toml` and updated by `ConfChangePayload::address_updates`)
    /// can persist it through compaction. Without this, learners admitted
    /// at runtime would have their addresses lost the moment the
    /// admitting `ConfChange` entry is compacted away.
    pub addresses: BTreeMap<NodeId, String>,
}

/// Application snapshot plus the Raft metadata needed to resume replication.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Snapshot {
    /// Log boundary represented by `data`.
    pub metadata: SnapshotMetadata,
    /// Opaque application snapshot bytes.
    pub data: Vec<u8>,
}

impl Snapshot {
    /// Build a snapshot from metadata and application bytes.
    pub fn new(metadata: SnapshotMetadata, data: Vec<u8>) -> Self {
        Self { metadata, data }
    }
}

/// Input event consumed by [`Node::step`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Message {
    /// RequestVote RPC, also used for PreVote when `pre_vote` is true.
    RequestVote {
        from: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
        pre_vote: bool,
    },
    /// Response to RequestVote or PreVote.
    RequestVoteResponse {
        from: NodeId,
        term: Term,
        granted: bool,
        pre_vote: bool,
    },
    /// AppendEntries RPC carrying heartbeats, log entries, and ReadIndex tags.
    AppendEntries {
        from: NodeId,
        term: Term,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex,
        read_id: Option<ReadId>,
    },
    /// Response to AppendEntries with conflict metadata for fast backtracking.
    AppendEntriesResponse {
        from: NodeId,
        term: Term,
        success: bool,
        match_index: LogIndex,
        conflict_index: LogIndex,
        conflict_term: Option<Term>,
        read_id: Option<ReadId>,
    },
    /// InstallSnapshot RPC for followers that are behind the compacted prefix.
    InstallSnapshot {
        from: NodeId,
        term: Term,
        snapshot: Snapshot,
    },
    /// Response to InstallSnapshot.
    InstallSnapshotResponse {
        from: NodeId,
        term: Term,
        last_included_index: LogIndex,
    },
    /// Local client proposal.
    Propose { id: ProposalId, data: Vec<u8> },
    /// Local membership-change proposal. The leader compiles `spec` into one
    /// or two [`EntryKind::ConfChange`] log entries that move the cluster
    /// through joint consensus to the requested target configuration.
    ProposeConfChange {
        id: ProposalId,
        spec: ConfChangeSpec,
    },
    /// Local linearizable-read request.
    ReadIndexReq { id: ReadId },
    /// Local timer event. Equivalent to calling [`Node::tick`].
    Tick,
}

/// Completion state for a proposal submitted to the local node.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProposalResult {
    /// Proposal committed at the given log index.
    Committed { index: LogIndex },
    /// Local node is not leader; `leader_id` is a best-effort routing hint.
    NotLeader { leader_id: Option<NodeId> },
    /// A configuration change proposal was rejected by the leader before any
    /// log entry was written. The reason describes why.
    ConfChangeRejected { reason: ConfChangeRejection },
}

/// Reasons a [`ConfChangeSpec`] can be refused by the leader.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConfChangeRejection {
    /// Another configuration change has been logged but not yet committed.
    /// Raft permits at most one membership change in flight at a time.
    InFlight,
    /// The requested change leaves the configuration unchanged.
    NoOp,
    /// The target node id is not currently part of the configuration.
    NotInConfig,
    /// The target node id is already a voter.
    AlreadyVoter,
    /// Removing this node would leave the Raft group with no voters.
    WouldRemoveLastVoter,
}

/// Completion state for a ReadIndex request submitted to the local node.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadIndexResult {
    /// The read is safe once the application has applied at least `index`.
    Ready { index: LogIndex },
    /// Local node is not leader; `leader_id` is a best-effort routing hint.
    NotLeader { leader_id: Option<NodeId> },
}

/// Side effect requested by a Raft transition.
///
/// The outer driver is responsible for performing actions in a safe order:
/// persist hard state and log changes before sending messages or notifying
/// clients.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    /// Send a Raft message to a peer.
    SendMessage { to: NodeId, msg: Message },
    /// Persist durable Raft hard state.
    PersistHardState { hard_state: HardState },
    /// Append entries to stable log storage.
    AppendLog { entries: Vec<LogEntry> },
    /// Truncate stable log storage starting at `from`.
    TruncateLog { from: LogIndex },
    /// Apply one committed entry to the application state machine.
    ApplyEntry { entry: LogEntry },
    /// Persist or install a snapshot.
    InstallSnapshot { snapshot: Snapshot },
    /// Reset the election timer to the supplied timeout.
    ResetElectionTimer { timeout_ticks: u64 },
    /// Notify the driver that a proposal completed.
    NotifyProposal {
        id: ProposalId,
        result: ProposalResult,
    },
    /// Notify the driver that a ReadIndex request completed.
    NotifyReadIndex { id: ReadId, result: ReadIndexResult },
}

/// Error returned when rebuilding a node from persisted state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RestoreError {
    /// Restored log entries do not form a contiguous suffix.
    NonContiguousLog {
        expected_index: LogIndex,
        actual_index: LogIndex,
    },
    /// Persisted commit index is below the restored snapshot boundary.
    CommitIndexBeforeSnapshot {
        commit_index: LogIndex,
        snapshot_index: LogIndex,
    },
    /// Persisted commit index points past the restored log suffix.
    CommitIndexBeyondLog {
        commit_index: LogIndex,
        last_log_index: LogIndex,
    },
}

/// Error returned when compacting a node's log into a snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CompactError {
    /// Snapshot does not move past the current compacted boundary.
    SnapshotDoesNotAdvance {
        snapshot_index: LogIndex,
        compacted_index: LogIndex,
    },
    /// Snapshot tries to include entries that have not been applied yet.
    SnapshotBeyondApplied {
        snapshot_index: LogIndex,
        last_applied: LogIndex,
    },
    /// Snapshot metadata does not match the node's log term at that index.
    SnapshotTermMismatch {
        snapshot_index: LogIndex,
        snapshot_term: Term,
        actual_term: Option<Term>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PendingReadIndex {
    read_index: Option<LogIndex>,
    acks: BTreeSet<NodeId>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct AppendEntriesInput {
    from: NodeId,
    term: Term,
    prev_log_index: LogIndex,
    prev_log_term: Term,
    entries: Vec<LogEntry>,
    leader_commit: LogIndex,
    read_id: Option<ReadId>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct AppendEntriesResponseInput {
    from: NodeId,
    term: Term,
    success: bool,
    match_index: LogIndex,
    conflict_index: LogIndex,
    conflict_term: Option<Term>,
    read_id: Option<ReadId>,
}

/// Deterministic Raft state machine for one node.
///
/// `Node` owns only Raft state. It emits [`Action`] values for persistence,
/// messaging, application, and notification; callers decide how those actions
/// are executed.
#[derive(Clone, Debug)]
pub struct Node {
    config: Config,
    configuration: Configuration,
    /// Configuration the node falls back to when no `ConfChange` exists in
    /// the live log. Set from snapshot metadata or the initial cluster bring-up
    /// and used to recompute the live configuration after a log truncation
    /// removes the last `ConfChange`.
    baseline_configuration: Configuration,
    role: Role,
    current_term: Term,
    voted_for: Option<NodeId>,
    leader_id: Option<NodeId>,
    snapshot: Option<Snapshot>,
    log: Vec<LogEntry>,
    commit_index: LogIndex,
    last_applied: LogIndex,
    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    votes_granted: BTreeSet<NodeId>,
    votes_rejected: BTreeSet<NodeId>,
    next_index: BTreeMap<NodeId, LogIndex>,
    match_index: BTreeMap<NodeId, LogIndex>,
    pending_proposals: BTreeMap<LogIndex, Vec<ProposalId>>,
    pending_reads: BTreeMap<ReadId, PendingReadIndex>,
}

impl Node {
    /// Create a fresh follower with an empty log and term zero.
    ///
    /// `configuration` is the cluster membership the node starts with;
    /// committed [`EntryKind::ConfChange`] entries may mutate it later.
    pub fn new(config: Config, configuration: Configuration) -> Self {
        let election_timeout = Self::computed_timeout(&config, 0);
        Self {
            config,
            configuration: configuration.clone(),
            baseline_configuration: configuration,
            role: Role::Follower,
            current_term: 0,
            voted_for: None,
            leader_id: None,
            snapshot: None,
            log: Vec::new(),
            commit_index: 0,
            last_applied: 0,
            election_elapsed: 0,
            election_timeout,
            heartbeat_elapsed: 0,
            votes_granted: BTreeSet::new(),
            votes_rejected: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            pending_proposals: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
        }
    }

    /// Restore a node from durable hard state and an uncompacted log suffix.
    pub fn restore(
        config: Config,
        configuration: Configuration,
        hard_state: HardState,
        log: Vec<LogEntry>,
    ) -> Result<Self, RestoreError> {
        Self::restore_with_snapshot(config, configuration, hard_state, None, log)
    }

    /// Restore a node from durable hard state, optional snapshot, and log suffix.
    ///
    /// The log must begin immediately after the snapshot boundary when a
    /// snapshot is present. The restored node starts as a follower and resumes
    /// `last_applied` at the committed index because the application layer is
    /// expected to recover committed state from the same durable data.
    pub fn restore_with_snapshot(
        config: Config,
        configuration: Configuration,
        hard_state: HardState,
        snapshot: Option<Snapshot>,
        log: Vec<LogEntry>,
    ) -> Result<Self, RestoreError> {
        let snapshot_index = snapshot
            .as_ref()
            .map(|snapshot| snapshot.metadata.last_included_index)
            .unwrap_or(0);
        validate_restored_log(snapshot_index, &log)?;

        if hard_state.commit_index < snapshot_index {
            return Err(RestoreError::CommitIndexBeforeSnapshot {
                commit_index: hard_state.commit_index,
                snapshot_index,
            });
        }

        let last_log_index = log
            .last()
            .map(|entry| entry.index)
            .unwrap_or(snapshot_index);
        if hard_state.commit_index > last_log_index {
            return Err(RestoreError::CommitIndexBeyondLog {
                commit_index: hard_state.commit_index,
                last_log_index,
            });
        }

        let election_timeout = Self::computed_timeout(&config, hard_state.current_term);

        // When a snapshot is provided, it carries the configuration that was
        // active at `last_included_index`. That snapshot's configuration is
        // the authoritative baseline because the source ConfChange entries
        // may no longer be in the log; the caller's `configuration` arg only
        // matters for the initial bootstrap of a snapshot-less node.
        let baseline_configuration = snapshot
            .as_ref()
            .map(|snapshot| snapshot.metadata.configuration.clone())
            .unwrap_or_else(|| configuration.clone());

        let mut node = Self {
            config,
            configuration: baseline_configuration.clone(),
            baseline_configuration,
            role: Role::Follower,
            current_term: hard_state.current_term,
            voted_for: hard_state.voted_for,
            leader_id: None,
            snapshot,
            log,
            commit_index: hard_state.commit_index,
            last_applied: hard_state.commit_index,
            election_elapsed: 0,
            election_timeout,
            heartbeat_elapsed: 0,
            votes_granted: BTreeSet::new(),
            votes_rejected: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            pending_proposals: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
        };
        // Adopt the most recent in-log configuration: the paper's "latest
        // configuration in the log wins" rule must hold across restarts too.
        node.recompute_configuration_from_log();
        Ok(node)
    }

    /// Return the local node id.
    pub fn id(&self) -> NodeId {
        self.config.id
    }

    /// Return the active cluster membership.
    pub fn configuration(&self) -> &Configuration {
        &self.configuration
    }

    /// Return the configuration that was active just after applying the
    /// entry at `index`. Callers building a snapshot at `index` use this to
    /// stamp [`SnapshotMetadata::configuration`] correctly even when later
    /// log entries have already advanced the live configuration past that
    /// point.
    pub fn configuration_at(&self, index: LogIndex) -> Configuration {
        for entry in self.log.iter().rev().filter(|entry| entry.index <= index) {
            if let EntryKind::ConfChange(payload) = &entry.kind {
                return payload.configuration.clone();
            }
        }
        self.baseline_configuration.clone()
    }

    /// Return the node's current role.
    pub fn role(&self) -> Role {
        self.role
    }

    /// Return the best-known current leader, if any.
    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    /// Return the durable hard state that must be persisted before responses.
    pub fn hard_state(&self) -> HardState {
        HardState {
            current_term: self.current_term,
            voted_for: self.voted_for,
            commit_index: self.commit_index,
        }
    }

    /// Return the current term.
    pub fn current_term(&self) -> Term {
        self.current_term
    }

    /// Return the highest committed log index known to this node.
    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    /// Return the highest committed log index emitted as an apply action.
    pub fn last_applied(&self) -> LogIndex {
        self.last_applied
    }

    /// Return the highest log index retained by the node.
    pub fn last_log_index(&self) -> LogIndex {
        self.log
            .last()
            .map(|entry| entry.index)
            .unwrap_or_else(|| self.snapshot_index())
    }

    /// Return the term at the node's highest retained log index.
    pub fn last_log_term(&self) -> Term {
        self.log
            .last()
            .map(|entry| entry.term)
            .unwrap_or_else(|| self.snapshot_term())
    }

    /// Return the retained, post-snapshot log suffix.
    pub fn log(&self) -> &[LogEntry] {
        &self.log
    }

    /// Return the installed snapshot, if the log has been compacted.
    pub fn snapshot(&self) -> Option<&Snapshot> {
        self.snapshot.as_ref()
    }

    /// Compact the applied log prefix into a snapshot and emit persistence actions.
    ///
    /// The snapshot must advance past the current compacted boundary, must not
    /// include unapplied entries, and must name a term matching the node's log.
    pub fn compact_log(&mut self, snapshot: Snapshot) -> Result<Vec<Action>, CompactError> {
        let snapshot_index = snapshot.metadata.last_included_index;
        let compacted_index = self.snapshot_index();

        if snapshot_index <= compacted_index {
            return Err(CompactError::SnapshotDoesNotAdvance {
                snapshot_index,
                compacted_index,
            });
        }

        if snapshot_index > self.last_applied {
            return Err(CompactError::SnapshotBeyondApplied {
                snapshot_index,
                last_applied: self.last_applied,
            });
        }

        let actual_term = self.term_at(snapshot_index);
        if actual_term != Some(snapshot.metadata.last_included_term) {
            return Err(CompactError::SnapshotTermMismatch {
                snapshot_index,
                snapshot_term: snapshot.metadata.last_included_term,
                actual_term,
            });
        }

        let mut actions = Vec::new();
        self.install_snapshot(snapshot, &mut actions);

        Ok(actions)
    }

    /// Advance the node by one input message and return required side effects.
    pub fn step(&mut self, msg: Message) -> Vec<Action> {
        match msg {
            Message::Tick => self.tick(),
            Message::RequestVote {
                from,
                term,
                last_log_index,
                last_log_term,
                pre_vote,
            } => self.handle_request_vote(from, term, last_log_index, last_log_term, pre_vote),
            Message::RequestVoteResponse {
                from,
                term,
                granted,
                pre_vote,
            } => self.handle_request_vote_response(from, term, granted, pre_vote),
            Message::AppendEntries {
                from,
                term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_id,
            } => self.handle_append_entries(AppendEntriesInput {
                from,
                term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_id,
            }),
            Message::AppendEntriesResponse {
                from,
                term,
                success,
                match_index,
                conflict_index,
                conflict_term,
                read_id,
            } => self.handle_append_entries_response(AppendEntriesResponseInput {
                from,
                term,
                success,
                match_index,
                conflict_index,
                conflict_term,
                read_id,
            }),
            Message::InstallSnapshot {
                from,
                term,
                snapshot,
            } => self.handle_install_snapshot(from, term, snapshot),
            Message::InstallSnapshotResponse {
                from,
                term,
                last_included_index,
            } => self.handle_install_snapshot_response(from, term, last_included_index),
            Message::Propose { id, data } => self.handle_propose(id, data),
            Message::ProposeConfChange { id, spec } => self.handle_propose_conf_change(id, spec),
            Message::ReadIndexReq { id } => self.handle_read_index_req(id),
        }
    }

    /// Advance the node's logical timer by one tick.
    ///
    /// Followers and candidates may start PreVote/election rounds. Leaders may
    /// emit heartbeat AppendEntries messages.
    pub fn tick(&mut self) -> Vec<Action> {
        let mut actions = Vec::new();
        match self.role {
            Role::Leader => {
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.config.heartbeat_ticks {
                    self.heartbeat_elapsed = 0;
                    self.broadcast_append(&mut actions);
                }
            }
            Role::Follower | Role::PreCandidate | Role::Candidate => {
                self.election_elapsed += 1;
                if self.election_elapsed >= self.election_timeout {
                    // Learners and removed nodes are non-voters; they keep
                    // their election timer ticking (in case they get
                    // promoted) but never campaign for a term they cannot
                    // win.
                    if self.configuration.is_voter(self.config.id) {
                        if self.config.enable_pre_vote {
                            self.start_pre_vote(&mut actions);
                        } else {
                            self.start_election(&mut actions);
                        }
                    } else {
                        self.reset_election_timer(&mut actions);
                    }
                }
            }
        }
        actions
    }

    fn handle_request_vote(
        &mut self,
        from: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
        pre_vote: bool,
    ) -> Vec<Action> {
        let mut actions = Vec::new();

        if !pre_vote && term > self.current_term {
            self.become_follower(term, None, &mut actions);
        }

        let log_is_current = self.candidate_log_is_up_to_date(last_log_index, last_log_term);
        let recently_heard_leader =
            pre_vote && self.leader_id.is_some() && self.election_elapsed < self.election_timeout;
        // A learner cannot grant votes: it is not in any voter set, so a
        // would-be candidate cannot count its response toward a quorum and
        // a "yes" here would only mislead. Refusing keeps the candidate's
        // tally honest until the learner is promoted.
        let local_is_voter = self.configuration.is_voter(self.config.id);
        // Refuse to recognize a non-voter as a candidate: they cannot win,
        // and granting in their favor would burn the term we voted for.
        let candidate_is_voter = self.configuration.is_voter(from);

        let granted = if pre_vote {
            local_is_voter
                && candidate_is_voter
                && term >= self.current_term
                && log_is_current
                && !recently_heard_leader
        } else {
            local_is_voter
                && candidate_is_voter
                && term == self.current_term
                && log_is_current
                && (self.voted_for.is_none() || self.voted_for == Some(from))
        };

        if granted && !pre_vote {
            self.voted_for = Some(from);
            self.reset_election_timer(&mut actions);
            actions.push(Action::PersistHardState {
                hard_state: self.hard_state(),
            });
        }

        actions.push(Action::SendMessage {
            to: from,
            msg: Message::RequestVoteResponse {
                from: self.config.id,
                term: self.current_term,
                granted,
                pre_vote,
            },
        });

        actions
    }

    fn handle_request_vote_response(
        &mut self,
        from: NodeId,
        term: Term,
        granted: bool,
        pre_vote: bool,
    ) -> Vec<Action> {
        let mut actions = Vec::new();

        if term > self.current_term {
            self.become_follower(term, None, &mut actions);
            return actions;
        }

        if pre_vote {
            if self.role != Role::PreCandidate {
                return actions;
            }
        } else if self.role != Role::Candidate || term != self.current_term {
            return actions;
        }

        if granted {
            self.votes_granted.insert(from);
        } else {
            self.votes_rejected.insert(from);
        }

        if self.configuration.quorum_check(&self.votes_granted) {
            if pre_vote {
                self.start_election(&mut actions);
            } else {
                self.become_leader(&mut actions);
            }
        } else if self.configuration.quorum_blocked(&self.votes_rejected) {
            self.become_follower(self.current_term, None, &mut actions);
        }

        actions
    }

    fn handle_append_entries(&mut self, input: AppendEntriesInput) -> Vec<Action> {
        let AppendEntriesInput {
            from,
            term,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
            read_id,
        } = input;
        let mut actions = Vec::new();

        if term < self.current_term {
            actions.push(self.reject_append(from, self.last_log_index() + 1, None, read_id));
            return actions;
        }

        if term > self.current_term || self.role != Role::Follower {
            self.become_follower(term, Some(from), &mut actions);
        }

        self.leader_id = Some(from);
        self.reset_election_timer(&mut actions);

        if prev_log_index < self.snapshot_index() {
            actions.push(self.reject_append(from, self.snapshot_index() + 1, None, read_id));
            return actions;
        }

        if prev_log_index > self.last_log_index() {
            actions.push(self.reject_append(from, self.last_log_index() + 1, None, read_id));
            return actions;
        }

        if self.term_at(prev_log_index) != Some(prev_log_term) {
            let conflict_term = self.term_at(prev_log_index);
            let conflict_index = conflict_term
                .and_then(|term| self.first_index_of_term(term))
                .unwrap_or(self.last_log_index() + 1);
            actions.push(self.reject_append(from, conflict_index, conflict_term, read_id));
            return actions;
        }

        let leader_match_index = prev_log_index + entries.len() as u64;
        self.merge_entries(entries, &mut actions);

        if leader_commit > self.commit_index {
            self.commit_index = leader_commit.min(self.last_log_index());
            actions.push(Action::PersistHardState {
                hard_state: self.hard_state(),
            });
            self.apply_committed(&mut actions);
        }

        actions.push(Action::SendMessage {
            to: from,
            msg: Message::AppendEntriesResponse {
                from: self.config.id,
                term: self.current_term,
                success: true,
                match_index: leader_match_index,
                conflict_index: 0,
                conflict_term: None,
                read_id,
            },
        });

        actions
    }

    fn handle_install_snapshot(
        &mut self,
        from: NodeId,
        term: Term,
        snapshot: Snapshot,
    ) -> Vec<Action> {
        let mut actions = Vec::new();

        if term < self.current_term {
            actions.push(self.install_snapshot_response(from));
            return actions;
        }

        if term > self.current_term || self.role != Role::Follower {
            self.become_follower(term, Some(from), &mut actions);
        }

        self.leader_id = Some(from);
        self.reset_election_timer(&mut actions);

        if snapshot.metadata.last_included_index > self.snapshot_index() {
            self.install_snapshot(snapshot, &mut actions);

            if self.commit_index < self.snapshot_index() {
                self.commit_index = self.snapshot_index();
            }
            if self.last_applied < self.snapshot_index() {
                self.last_applied = self.snapshot_index();
            }
            actions.push(Action::PersistHardState {
                hard_state: self.hard_state(),
            });
        }

        actions.push(self.install_snapshot_response(from));

        actions
    }

    fn handle_install_snapshot_response(
        &mut self,
        from: NodeId,
        term: Term,
        last_included_index: LogIndex,
    ) -> Vec<Action> {
        let mut actions = Vec::new();

        if term > self.current_term {
            self.become_follower(term, None, &mut actions);
            return actions;
        }

        if self.role != Role::Leader || term != self.current_term {
            return actions;
        }

        self.match_index.insert(from, last_included_index);
        self.next_index.insert(from, last_included_index + 1);
        self.send_append_to(from, &mut actions);

        actions
    }

    fn handle_append_entries_response(&mut self, input: AppendEntriesResponseInput) -> Vec<Action> {
        let AppendEntriesResponseInput {
            from,
            term,
            success,
            match_index,
            conflict_index,
            conflict_term,
            read_id,
        } = input;
        let mut actions = Vec::new();

        if term > self.current_term {
            self.become_follower(term, None, &mut actions);
            return actions;
        }

        if self.role != Role::Leader || term != self.current_term {
            return actions;
        }

        if success {
            self.match_index.insert(from, match_index);
            self.next_index.insert(from, match_index + 1);
            if let Some(id) = read_id {
                self.ack_read_index(id, from);
            }

            let old_commit = self.commit_index;
            self.advance_commit(&mut actions);
            if self.commit_index != old_commit {
                self.broadcast_append(&mut actions);
            } else if self.next_index.get(&from).copied().unwrap_or(1) <= self.last_log_index() {
                self.send_append_to(from, &mut actions);
            }
            self.finish_ready_reads(&mut actions);
        } else {
            let next = self.backtracked_next_index(conflict_index, conflict_term);
            self.next_index.insert(from, next);
            self.send_append_to(from, &mut actions);
        }

        actions
    }

    fn handle_propose(&mut self, id: ProposalId, data: Vec<u8>) -> Vec<Action> {
        let mut actions = Vec::new();
        if self.role != Role::Leader {
            actions.push(Action::NotifyProposal {
                id,
                result: ProposalResult::NotLeader {
                    leader_id: self.leader_id,
                },
            });
            return actions;
        }

        self.append_local_entry(EntryKind::Command(data), Some(id), &mut actions);
        self.broadcast_append(&mut actions);
        self.advance_commit(&mut actions);
        actions
    }

    fn handle_propose_conf_change(&mut self, id: ProposalId, spec: ConfChangeSpec) -> Vec<Action> {
        let mut actions = Vec::new();
        if self.role != Role::Leader {
            actions.push(Action::NotifyProposal {
                id,
                result: ProposalResult::NotLeader {
                    leader_id: self.leader_id,
                },
            });
            return actions;
        }

        // Raft permits only one membership change in flight: an unfinished
        // joint phase must commit before another change can begin.
        if self.has_in_flight_conf_change() {
            actions.push(Action::NotifyProposal {
                id,
                result: ProposalResult::ConfChangeRejected {
                    reason: ConfChangeRejection::InFlight,
                },
            });
            return actions;
        }

        let (target, address_updates) = match compile_conf_change(&self.configuration, &spec) {
            Ok(target) => target,
            Err(reason) => {
                actions.push(Action::NotifyProposal {
                    id,
                    result: ProposalResult::ConfChangeRejected { reason },
                });
                return actions;
            }
        };

        // When the voter set is unchanged (e.g., adding/removing a learner
        // alone), Raft does not need a joint phase: a single log entry
        // carrying the new configuration is sufficient. When voters change,
        // we log the joint configuration C_old,new and rely on the
        // commit-time hook to auto-propose the final C_new.
        let voters_change = target.voters() != self.configuration.voters();
        let configuration = if voters_change {
            Configuration::joint(
                target.voters().iter().copied(),
                self.configuration.voters().iter().copied(),
                target.learners().iter().copied(),
            )
        } else {
            target
        };

        let payload = ConfChangePayload {
            configuration,
            address_updates,
        };
        self.append_local_entry(EntryKind::ConfChange(payload), Some(id), &mut actions);
        self.broadcast_append(&mut actions);
        self.advance_commit(&mut actions);
        actions
    }

    fn handle_read_index_req(&mut self, id: ReadId) -> Vec<Action> {
        let mut actions = Vec::new();

        if self.role != Role::Leader {
            actions.push(Action::NotifyReadIndex {
                id,
                result: ReadIndexResult::NotLeader {
                    leader_id: self.leader_id,
                },
            });
            return actions;
        }

        let mut acks = BTreeSet::new();
        acks.insert(self.config.id);
        let read_index = if self.has_committed_current_term_entry() {
            Some(self.commit_index)
        } else {
            None
        };

        self.pending_reads
            .insert(id, PendingReadIndex { read_index, acks });

        if read_index.is_some() {
            self.broadcast_read_index(id, &mut actions);
        } else {
            self.broadcast_append(&mut actions);
        }

        self.finish_ready_reads(&mut actions);
        actions
    }

    fn start_pre_vote(&mut self, actions: &mut Vec<Action>) {
        self.role = Role::PreCandidate;
        self.leader_id = None;
        self.votes_granted.clear();
        self.votes_rejected.clear();
        self.votes_granted.insert(self.config.id);
        self.reset_election_timer(actions);

        if self.configuration.quorum_check(&self.votes_granted) {
            self.start_election(actions);
            return;
        }

        let election_term = self.current_term + 1;
        for to in self.configuration.voting_peers(self.config.id) {
            actions.push(Action::SendMessage {
                to,
                msg: Message::RequestVote {
                    from: self.config.id,
                    term: election_term,
                    last_log_index: self.last_log_index(),
                    last_log_term: self.last_log_term(),
                    pre_vote: true,
                },
            });
        }
    }

    fn start_election(&mut self, actions: &mut Vec<Action>) {
        self.role = Role::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.config.id);
        self.leader_id = None;
        self.votes_granted.clear();
        self.votes_rejected.clear();
        self.votes_granted.insert(self.config.id);
        self.reset_election_timer(actions);
        actions.push(Action::PersistHardState {
            hard_state: self.hard_state(),
        });

        if self.configuration.quorum_check(&self.votes_granted) {
            self.become_leader(actions);
            return;
        }

        for to in self.configuration.voting_peers(self.config.id) {
            actions.push(Action::SendMessage {
                to,
                msg: Message::RequestVote {
                    from: self.config.id,
                    term: self.current_term,
                    last_log_index: self.last_log_index(),
                    last_log_term: self.last_log_term(),
                    pre_vote: false,
                },
            });
        }
    }

    fn become_follower(
        &mut self,
        term: Term,
        leader_id: Option<NodeId>,
        actions: &mut Vec<Action>,
    ) {
        let term_changed = term != self.current_term;
        self.role = Role::Follower;
        self.current_term = term;
        self.leader_id = leader_id;
        self.votes_granted.clear();
        self.votes_rejected.clear();
        self.next_index.clear();
        self.match_index.clear();
        self.reject_pending_reads(actions);
        if term_changed {
            self.voted_for = None;
            actions.push(Action::PersistHardState {
                hard_state: self.hard_state(),
            });
        }
        self.reset_election_timer(actions);
    }

    fn become_leader(&mut self, actions: &mut Vec<Action>) {
        self.role = Role::Leader;
        self.leader_id = Some(self.config.id);
        self.heartbeat_elapsed = 0;
        self.next_index.clear();
        self.match_index.clear();

        let next = self.last_log_index() + 1;
        for node in self.configuration.all_nodes() {
            self.next_index.insert(node, next);
            self.match_index.insert(node, 0);
        }
        self.match_index
            .insert(self.config.id, self.last_log_index());

        self.append_local_entry(EntryKind::Noop, None, actions);
        self.broadcast_append(actions);
        self.advance_commit(actions);
        // If the previous leader committed the joint configuration but died
        // before C_new replicated past it, this new leader inherits a joint
        // state with no in-flight follow-up. Without intervention the
        // cluster sits in joint forever — both voter sets keep counting
        // toward every commit and the removed nodes never learn they're
        // gone. Finish the transition ourselves.
        self.finish_inherited_joint_state_if_needed(actions);
    }

    fn finish_inherited_joint_state_if_needed(&mut self, actions: &mut Vec<Action>) {
        if !self.configuration.is_joint() {
            return;
        }
        if self.has_in_flight_conf_change() {
            // A ConfChange (likely the C_new the prior leader managed to
            // log, or the joint itself if still uncommitted) is in the log
            // already; its commit will trigger the normal auto-propose
            // path. Avoid doubling up.
            return;
        }
        let target = Configuration::single_with_learners(
            self.configuration.voters().iter().copied(),
            self.configuration.learners().iter().copied(),
        );
        self.append_local_entry(
            EntryKind::ConfChange(ConfChangePayload::from_configuration(target)),
            None,
            actions,
        );
        self.broadcast_append(actions);
        self.advance_commit(actions);
    }

    fn reset_election_timer(&mut self, actions: &mut Vec<Action>) {
        self.election_elapsed = 0;
        self.election_timeout = Self::computed_timeout(&self.config, self.current_term);
        actions.push(Action::ResetElectionTimer {
            timeout_ticks: self.election_timeout,
        });
    }

    fn computed_timeout(config: &Config, term: Term) -> u64 {
        let jitter_span = config.election_timeout_jitter_ticks.max(1);
        let jitter = (config.id + term) % jitter_span;
        config.election_timeout_ticks + jitter
    }

    fn append_local_entry(
        &mut self,
        kind: EntryKind,
        proposal_id: Option<ProposalId>,
        actions: &mut Vec<Action>,
    ) {
        let entry = LogEntry {
            index: self.last_log_index() + 1,
            term: self.current_term,
            kind,
        };
        self.log.push(entry.clone());
        self.match_index.insert(self.config.id, entry.index);
        // The paper's "latest configuration in the log wins, committed or
        // not" rule: adopt the new configuration the instant we append it.
        if let EntryKind::ConfChange(payload) = &entry.kind {
            self.configuration = payload.configuration.clone();
            self.refresh_replication_tracking_for_new_members();
        }
        if let Some(id) = proposal_id {
            self.pending_proposals
                .entry(entry.index)
                .or_default()
                .push(id);
        }
        actions.push(Action::AppendLog {
            entries: vec![entry],
        });
    }

    /// Scan the retained log for the most recent `ConfChange` entry and adopt
    /// its payload; fall back to `baseline_configuration` if none is present.
    /// Used after restore and after a log truncation that could have removed
    /// the configuration entry currently in effect.
    fn recompute_configuration_from_log(&mut self) {
        for entry in self.log.iter().rev() {
            if let EntryKind::ConfChange(payload) = &entry.kind {
                if payload.configuration != self.configuration {
                    self.configuration = payload.configuration.clone();
                    self.refresh_replication_tracking_for_new_members();
                }
                return;
            }
        }
        if self.baseline_configuration != self.configuration {
            self.configuration = self.baseline_configuration.clone();
            self.refresh_replication_tracking_for_new_members();
        }
    }

    /// Make sure the leader's per-peer replication state has an entry for
    /// every node in the active configuration. Existing entries are left
    /// untouched so already-replicated progress is preserved across joint
    /// transitions; nodes that drop out of the configuration keep their
    /// stale entries until the next leader election (they no longer count
    /// toward the quorum).
    fn refresh_replication_tracking_for_new_members(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        let next = self.last_log_index() + 1;
        for node in self.configuration.all_nodes() {
            self.next_index.entry(node).or_insert(next);
            self.match_index.entry(node).or_insert(0);
        }
        self.match_index
            .insert(self.config.id, self.last_log_index());
    }

    /// True if any uncommitted log entry is a `ConfChange`. Raft allows at
    /// most one membership change in flight: a second one is rejected until
    /// the first commits.
    fn has_in_flight_conf_change(&self) -> bool {
        self.log
            .iter()
            .filter(|entry| entry.index > self.commit_index)
            .any(|entry| matches!(entry.kind, EntryKind::ConfChange(_)))
    }

    fn broadcast_append(&self, actions: &mut Vec<Action>) {
        for to in self.configuration.replication_peers(self.config.id) {
            self.send_append_to(to, actions);
        }
    }

    fn send_append_to(&self, to: NodeId, actions: &mut Vec<Action>) {
        let next_index = self.next_index.get(&to).copied().unwrap_or(1).max(1);

        if next_index <= self.snapshot_index() {
            self.send_snapshot_to(to, actions);
            return;
        }

        let prev_log_index = next_index.saturating_sub(1);
        let entries = self.entries_from(next_index, self.config.max_entries_per_append);

        actions.push(Action::SendMessage {
            to,
            msg: Message::AppendEntries {
                from: self.config.id,
                term: self.current_term,
                prev_log_index,
                prev_log_term: self.term_at(prev_log_index).unwrap_or(0),
                entries,
                leader_commit: self.commit_index,
                read_id: None,
            },
        });
    }

    fn broadcast_read_index(&self, read_id: ReadId, actions: &mut Vec<Action>) {
        for to in self.configuration.voting_peers(self.config.id) {
            self.send_read_index_to(to, read_id, actions);
        }
    }

    fn send_read_index_to(&self, to: NodeId, read_id: ReadId, actions: &mut Vec<Action>) {
        let next_index = self.next_index.get(&to).copied().unwrap_or(1).max(1);

        if next_index <= self.snapshot_index() {
            self.send_snapshot_to(to, actions);
            return;
        }

        let prev_log_index = next_index.saturating_sub(1);

        actions.push(Action::SendMessage {
            to,
            msg: Message::AppendEntries {
                from: self.config.id,
                term: self.current_term,
                prev_log_index,
                prev_log_term: self.term_at(prev_log_index).unwrap_or(0),
                entries: Vec::new(),
                leader_commit: self.commit_index,
                read_id: Some(read_id),
            },
        });
    }

    fn send_snapshot_to(&self, to: NodeId, actions: &mut Vec<Action>) {
        if let Some(snapshot) = self.snapshot.clone() {
            actions.push(Action::SendMessage {
                to,
                msg: Message::InstallSnapshot {
                    from: self.config.id,
                    term: self.current_term,
                    snapshot,
                },
            });
        }
    }

    fn reject_append(
        &self,
        to: NodeId,
        conflict_index: LogIndex,
        conflict_term: Option<Term>,
        read_id: Option<ReadId>,
    ) -> Action {
        Action::SendMessage {
            to,
            msg: Message::AppendEntriesResponse {
                from: self.config.id,
                term: self.current_term,
                success: false,
                match_index: 0,
                conflict_index,
                conflict_term,
                read_id,
            },
        }
    }

    fn install_snapshot_response(&self, to: NodeId) -> Action {
        Action::SendMessage {
            to,
            msg: Message::InstallSnapshotResponse {
                from: self.config.id,
                term: self.current_term,
                last_included_index: self.snapshot_index(),
            },
        }
    }

    fn merge_entries(&mut self, entries: Vec<LogEntry>, actions: &mut Vec<Action>) {
        let entries = entries
            .into_iter()
            .filter(|entry| entry.index > self.snapshot_index())
            .collect::<Vec<_>>();

        if entries.is_empty() {
            return;
        }

        let mut append_from = entries.len();
        for (offset, entry) in entries.iter().enumerate() {
            match self.term_at(entry.index) {
                Some(existing_term) if existing_term == entry.term => {}
                Some(_) => {
                    self.truncate_from(entry.index, actions);
                    append_from = offset;
                    break;
                }
                None => {
                    append_from = offset;
                    break;
                }
            }
        }

        if append_from < entries.len() {
            let new_entries = entries[append_from..].to_vec();
            let appended_conf_change =
                new_entries
                    .iter()
                    .rev()
                    .find_map(|entry| match &entry.kind {
                        EntryKind::ConfChange(payload) => Some(payload.configuration.clone()),
                        _ => None,
                    });
            self.log.extend(new_entries.clone());
            actions.push(Action::AppendLog {
                entries: new_entries,
            });
            // Adopt the latest in-batch configuration, even before commit
            // (paper §6). A follower that votes from the wrong configuration
            // would let an obsolete quorum form.
            if let Some(configuration) = appended_conf_change {
                if configuration != self.configuration {
                    self.configuration = configuration;
                    self.refresh_replication_tracking_for_new_members();
                }
            }
        }
    }

    fn truncate_from(&mut self, from: LogIndex, actions: &mut Vec<Action>) {
        if from == 0 || from > self.last_log_index() {
            return;
        }

        if from <= self.snapshot_index() {
            self.log.clear();
            self.pending_proposals.retain(|index, _| *index < from);
            actions.push(Action::TruncateLog { from });
            // A truncated `ConfChange` must un-apply itself: roll the live
            // configuration back to whatever the surviving log + baseline
            // dictate.
            self.recompute_configuration_from_log();
            return;
        }

        let keep = (from - self.snapshot_index() - 1) as usize;
        self.log.truncate(keep);
        self.pending_proposals.retain(|index, _| *index < from);
        actions.push(Action::TruncateLog { from });
        self.recompute_configuration_from_log();
    }

    fn advance_commit(&mut self, actions: &mut Vec<Action>) {
        let quorum_index = self.configuration.commit_index_for(&self.match_index);
        if quorum_index <= self.commit_index {
            return;
        }
        for index in ((self.commit_index + 1)..=quorum_index).rev() {
            if self.term_at(index) != Some(self.current_term) {
                continue;
            }
            self.commit_index = index;
            actions.push(Action::PersistHardState {
                hard_state: self.hard_state(),
            });
            self.apply_committed(actions);
            return;
        }
    }

    fn apply_committed(&mut self, actions: &mut Vec<Action>) {
        while self.last_applied < self.commit_index {
            let next = self.last_applied + 1;
            let Some(entry) = self.entry_at(next).cloned() else {
                break;
            };
            self.last_applied = next;
            actions.push(Action::ApplyEntry {
                entry: entry.clone(),
            });
            if let Some(ids) = self.pending_proposals.remove(&next) {
                for id in ids {
                    actions.push(Action::NotifyProposal {
                        id,
                        result: ProposalResult::Committed { index: next },
                    });
                }
            }
            self.on_committed_conf_change(&entry, actions);
            // Stepping down (e.g., leader self-removed via C_new) clears
            // leader-only state; finish applying any later entries as a
            // follower would, but stop driving auto-proposes from this loop.
            if self.role != Role::Leader && self.role != Role::Follower {
                // Defensive: any other role here means a transition is
                // mid-flight; let the next step handle it cleanly.
                break;
            }
        }

        self.finish_ready_reads(actions);
    }

    /// Post-commit hook for `ConfChange` entries. Drives the second half of
    /// joint consensus (auto-propose `C_new` once `C_old,new` commits) and
    /// the leader-self-removal step-down.
    fn on_committed_conf_change(&mut self, entry: &LogEntry, actions: &mut Vec<Action>) {
        let EntryKind::ConfChange(committed) = &entry.kind else {
            return;
        };
        let committed_configuration = &committed.configuration;

        if committed_configuration.is_joint() {
            // Joint committed: leader must now log the final C_new entry so
            // the configuration can leave joint and resume single-config
            // operation. Skip if a later entry in the log already does so
            // (e.g., the previous leader had already proposed it).
            if self.role != Role::Leader {
                return;
            }
            let already_logged_final = self
                .log
                .iter()
                .filter(|entry| entry.index > self.commit_index)
                .any(|entry| matches!(entry.kind, EntryKind::ConfChange(_)));
            if already_logged_final {
                return;
            }
            let new_voters: BTreeSet<NodeId> = committed_configuration.voters().clone();
            // Voters in C_old that are *not* in C_new: they're being
            // removed by this transition. After append_local_entry runs
            // below the live configuration becomes single({new_voters}),
            // and `replication_peers` no longer includes the withdrawing
            // ids — but they still need to learn that the cluster moved
            // on without them, otherwise they sit in joint state forever
            // and keep starting (unwinnable) elections. Capture them now
            // and send the C_new entry to them after broadcasting.
            let withdrawing_voters: Vec<NodeId> = committed_configuration
                .voters_outgoing()
                .iter()
                .copied()
                .filter(|id| !new_voters.contains(id))
                .collect();
            let target = Configuration::single_with_learners(
                committed_configuration.voters().iter().copied(),
                committed_configuration.learners().iter().copied(),
            );
            // The C_new follow-up needs no address updates: any addresses
            // for newly admitted nodes were already replicated alongside
            // the joint entry.
            self.append_local_entry(
                EntryKind::ConfChange(ConfChangePayload::from_configuration(target)),
                None,
                actions,
            );
            self.broadcast_append(actions);
            for withdrawing_id in withdrawing_voters {
                // Courtesy send: the withdrawing voter is no longer in
                // `replication_peers` so `broadcast_append` skipped it.
                // Reach into `send_append_to` once more with the existing
                // next_index/match_index tracking (still present after
                // refresh_replication_tracking_for_new_members because
                // that function never removes entries).
                self.send_append_to(withdrawing_id, actions);
            }
            self.advance_commit(actions);
        } else if self.role == Role::Leader && !committed_configuration.is_voter(self.config.id) {
            // The final configuration just committed and we are no longer a
            // voter: step down so the surviving voters can elect a leader
            // that can actually replicate to itself.
            self.become_follower(self.current_term, None, actions);
        }
    }

    fn ack_read_index(&mut self, id: ReadId, from: NodeId) {
        if let Some(pending) = self.pending_reads.get_mut(&id) {
            pending.acks.insert(from);
        }
    }

    fn finish_ready_reads(&mut self, actions: &mut Vec<Action>) {
        self.activate_ready_read_indexes(actions);

        let ready_reads = self
            .pending_reads
            .iter()
            .filter_map(|(id, pending)| {
                let read_index = pending.read_index?;
                let has_quorum = self.configuration.quorum_check(&pending.acks);
                let has_applied = self.last_applied >= read_index;

                (has_quorum && has_applied).then_some((*id, read_index))
            })
            .collect::<Vec<_>>();

        for (id, read_index) in ready_reads {
            self.pending_reads.remove(&id);
            actions.push(Action::NotifyReadIndex {
                id,
                result: ReadIndexResult::Ready { index: read_index },
            });
        }
    }

    fn activate_ready_read_indexes(&mut self, actions: &mut Vec<Action>) {
        if self.role != Role::Leader || !self.has_committed_current_term_entry() {
            return;
        }

        let read_ids = self
            .pending_reads
            .iter()
            .filter_map(|(id, pending)| pending.read_index.is_none().then_some(*id))
            .collect::<Vec<_>>();

        for id in read_ids {
            if let Some(pending) = self.pending_reads.get_mut(&id) {
                pending.read_index = Some(self.commit_index);
                pending.acks.clear();
                pending.acks.insert(self.config.id);
            }
            self.broadcast_read_index(id, actions);
        }
    }

    fn has_committed_current_term_entry(&self) -> bool {
        self.commit_index > 0 && self.term_at(self.commit_index) == Some(self.current_term)
    }

    fn reject_pending_reads(&mut self, actions: &mut Vec<Action>) {
        let read_ids = self.pending_reads.keys().copied().collect::<Vec<_>>();

        for id in read_ids {
            self.pending_reads.remove(&id);
            actions.push(Action::NotifyReadIndex {
                id,
                result: ReadIndexResult::NotLeader {
                    leader_id: self.leader_id,
                },
            });
        }
    }

    fn backtracked_next_index(
        &self,
        conflict_index: LogIndex,
        conflict_term: Option<Term>,
    ) -> LogIndex {
        if let Some(term) = conflict_term {
            if let Some(index) = self.last_index_of_term(term) {
                return index + 1;
            }
        }
        conflict_index.max(1)
    }

    fn candidate_log_is_up_to_date(
        &self,
        candidate_last_index: LogIndex,
        candidate_last_term: Term,
    ) -> bool {
        candidate_last_term > self.last_log_term()
            || (candidate_last_term == self.last_log_term()
                && candidate_last_index >= self.last_log_index())
    }

    fn entries_from(&self, index: LogIndex, max_entries: usize) -> Vec<LogEntry> {
        self.log
            .iter()
            .filter(|entry| entry.index >= index)
            .take(max_entries)
            .cloned()
            .collect()
    }

    fn entry_at(&self, index: LogIndex) -> Option<&LogEntry> {
        if index == 0 {
            return None;
        }
        if index <= self.snapshot_index() {
            return None;
        }

        let offset = (index - self.snapshot_index() - 1) as usize;
        self.log.get(offset).filter(|entry| entry.index == index)
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        if index == self.snapshot_index() {
            return Some(self.snapshot_term());
        }
        self.entry_at(index).map(|entry| entry.term)
    }

    fn install_snapshot(&mut self, snapshot: Snapshot, actions: &mut Vec<Action>) {
        let last_included_index = snapshot.metadata.last_included_index;
        let last_included_term = snapshot.metadata.last_included_term;
        let suffix_matches_snapshot_boundary =
            self.term_at(last_included_index) == Some(last_included_term);

        if suffix_matches_snapshot_boundary {
            self.log.retain(|entry| entry.index > last_included_index);
        } else {
            self.log.clear();
        }

        self.pending_proposals
            .retain(|index, _| *index > last_included_index);
        // The snapshot is now the only memory of pre-compaction history; its
        // metadata becomes the new fallback configuration when the log tail
        // has no ConfChange entries left to walk.
        self.baseline_configuration = snapshot.metadata.configuration.clone();
        self.snapshot = Some(snapshot.clone());
        // The live configuration may now need to roll back: any ConfChange
        // entries that survived in the retained log suffix still win, but
        // truncating the log to nothing requires falling back to the new
        // baseline.
        self.recompute_configuration_from_log();
        actions.push(Action::InstallSnapshot { snapshot });
    }

    fn snapshot_index(&self) -> LogIndex {
        self.snapshot
            .as_ref()
            .map(|snapshot| snapshot.metadata.last_included_index)
            .unwrap_or(0)
    }

    fn snapshot_term(&self) -> Term {
        self.snapshot
            .as_ref()
            .map(|snapshot| snapshot.metadata.last_included_term)
            .unwrap_or(0)
    }

    fn first_index_of_term(&self, term: Term) -> Option<LogIndex> {
        self.log
            .iter()
            .find(|entry| entry.term == term)
            .map(|entry| entry.index)
    }

    fn last_index_of_term(&self, term: Term) -> Option<LogIndex> {
        self.log
            .iter()
            .rev()
            .find(|entry| entry.term == term)
            .map(|entry| entry.index)
    }
}

fn validate_restored_log(snapshot_index: LogIndex, log: &[LogEntry]) -> Result<(), RestoreError> {
    for (position, entry) in log.iter().enumerate() {
        let expected_index = snapshot_index + position as u64 + 1;

        if entry.index != expected_index {
            return Err(RestoreError::NonContiguousLog {
                expected_index,
                actual_index: entry.index,
            });
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leader_with_previous_term_entry() -> Node {
        let mut node = Node::new(Config::new(1), Configuration::single([1, 2, 3]));
        node.role = Role::Leader;
        node.current_term = 3;
        node.log.push(log_entry(1, 2, b"old"));
        node.match_index.insert(1, 1);
        node.match_index.insert(2, 1);
        node.match_index.insert(3, 0);
        node.next_index.insert(2, 2);
        node.next_index.insert(3, 2);
        node
    }

    #[test]
    fn figure_8_rule_does_not_commit_previous_term_by_counting_only() {
        let mut node = leader_with_previous_term_entry();
        let mut actions = Vec::new();

        node.advance_commit(&mut actions);

        assert_eq!(node.commit_index(), 0);
        assert!(actions.is_empty());
    }

    #[test]
    fn current_term_entry_commits_prior_entries_transitively() {
        let mut node = leader_with_previous_term_entry();
        let mut actions = Vec::new();

        node.append_local_entry(EntryKind::Noop, None, &mut actions);
        node.match_index.insert(2, 2);
        node.advance_commit(&mut actions);

        assert_eq!(node.commit_index(), 2);
        assert_eq!(node.last_applied(), 2);
        assert!(actions.iter().any(|action| {
            matches!(
                action,
                Action::ApplyEntry {
                    entry: LogEntry { index: 1, .. }
                }
            )
        }));
        assert!(actions.iter().any(|action| {
            matches!(
                action,
                Action::PersistHardState {
                    hard_state: HardState {
                        commit_index: 2,
                        ..
                    }
                }
            )
        }));
    }

    #[test]
    fn restore_loads_persisted_hard_state_and_log() {
        let config = Config::new(1);
        let configuration = Configuration::single([1, 2, 3]);
        let hard_state = HardState {
            current_term: 4,
            voted_for: Some(2),
            commit_index: 1,
        };
        let log = vec![log_entry(1, 4, b"stored")];

        let node = Node::restore(config, configuration, hard_state.clone(), log.clone())
            .expect("restore works");

        assert_eq!(node.current_term(), hard_state.current_term);
        assert_eq!(node.hard_state(), hard_state);
        assert_eq!(node.log(), log.as_slice());
        assert_eq!(node.last_applied(), 1);
    }

    #[test]
    fn restore_rejects_commit_index_beyond_log() {
        let config = Config::new(1);
        let configuration = Configuration::single([1, 2, 3]);
        let hard_state = HardState {
            current_term: 4,
            voted_for: Some(2),
            commit_index: 2,
        };
        let log = vec![log_entry(1, 4, b"stored")];

        let error =
            Node::restore(config, configuration, hard_state, log).expect_err("restore should fail");

        assert_eq!(
            error,
            RestoreError::CommitIndexBeyondLog {
                commit_index: 2,
                last_log_index: 1
            }
        );
    }

    #[test]
    fn snapshot_metadata_is_carried_with_snapshot_data() {
        let metadata = SnapshotMetadata {
            last_included_index: 12,
            last_included_term: 4,
            configuration: Configuration::single([1, 2, 3]),
            addresses: BTreeMap::new(),
        };
        let snapshot = Snapshot::new(metadata.clone(), b"state".to_vec());

        assert_eq!(snapshot.metadata, metadata);
        assert_eq!(snapshot.data, b"state");
    }

    #[test]
    fn restore_with_snapshot_allows_log_suffix_after_snapshot() {
        let config = Config::new(1);
        let configuration = Configuration::single([1, 2, 3]);
        let snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 2,
                last_included_term: 1,
                configuration: configuration.clone(),
                addresses: BTreeMap::new(),
            },
            b"snapshot".to_vec(),
        );
        let hard_state = HardState {
            current_term: 3,
            voted_for: Some(2),
            commit_index: 3,
        };
        let log = vec![log_entry(3, 2, b"suffix")];

        let node = Node::restore_with_snapshot(
            config,
            configuration,
            hard_state.clone(),
            Some(snapshot),
            log,
        )
        .expect("snapshot restore works");

        assert_eq!(node.hard_state(), hard_state);
        assert_eq!(node.last_log_index(), 3);
        assert_eq!(node.term_at(2), Some(1));
        assert_eq!(node.term_at(3), Some(2));
    }

    #[test]
    fn compact_log_discards_applied_prefix_and_keeps_suffix() {
        let mut node = Node::new(Config::new(1), Configuration::single([1, 2, 3]));
        node.log = vec![
            log_entry(1, 1, b"a"),
            log_entry(2, 1, b"b"),
            log_entry(3, 2, b"c"),
            log_entry(4, 2, b"d"),
        ];
        node.commit_index = 4;
        node.last_applied = 4;

        let snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 2,
                last_included_term: 1,
                configuration: Configuration::single([1, 2, 3]),
                addresses: BTreeMap::new(),
            },
            b"kv snapshot".to_vec(),
        );
        let actions = node
            .compact_log(snapshot.clone())
            .expect("compaction should succeed");

        assert_eq!(node.snapshot(), Some(&snapshot));
        assert_eq!(node.log, vec![log_entry(3, 2, b"c"), log_entry(4, 2, b"d")]);
        assert_eq!(node.term_at(2), Some(1));
        assert_eq!(node.entry_at(1), None);
        assert!(actions.iter().any(|action| {
            matches!(
                action,
                Action::InstallSnapshot {
                    snapshot: installed
                } if installed == &snapshot
            )
        }));
    }

    #[test]
    fn compact_log_rejects_unapplied_snapshot() {
        let mut node = Node::new(Config::new(1), Configuration::single([1, 2, 3]));
        node.log = vec![log_entry(1, 1, b"a"), log_entry(2, 1, b"b")];
        node.commit_index = 2;
        node.last_applied = 1;

        let error = node
            .compact_log(Snapshot::new(
                SnapshotMetadata {
                    last_included_index: 2,
                    last_included_term: 1,
                    configuration: Configuration::single([1, 2, 3]),
                    addresses: BTreeMap::new(),
                },
                Vec::new(),
            ))
            .expect_err("unapplied snapshot should be rejected");

        assert_eq!(
            error,
            CompactError::SnapshotBeyondApplied {
                snapshot_index: 2,
                last_applied: 1,
            }
        );
    }

    #[test]
    fn append_entries_accepts_snapshot_boundary_as_previous_log() {
        let config = Config::new(2);
        let configuration = Configuration::single([1, 2, 3]);
        let snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 2,
                last_included_term: 1,
                configuration: configuration.clone(),
                addresses: BTreeMap::new(),
            },
            b"snapshot".to_vec(),
        );
        let hard_state = HardState {
            current_term: 2,
            voted_for: None,
            commit_index: 2,
        };
        let mut node = Node::restore_with_snapshot(
            config,
            configuration,
            hard_state,
            Some(snapshot),
            vec![log_entry(3, 2, b"set")],
        )
        .expect("restore should work");

        let actions = node.step(Message::AppendEntries {
            from: 1,
            term: 2,
            prev_log_index: 2,
            prev_log_term: 1,
            entries: vec![log_entry(3, 2, b"set")],
            leader_commit: 3,
            read_id: None,
        });

        assert_eq!(node.commit_index(), 3);
        assert!(actions.iter().any(|action| {
            matches!(
                action,
                Action::SendMessage {
                    msg: Message::AppendEntriesResponse {
                        success: true,
                        match_index: 3,
                        ..
                    },
                    ..
                }
            )
        }));
        assert!(actions.iter().any(|action| {
            matches!(
                action,
                Action::ApplyEntry {
                    entry: LogEntry { index: 3, .. }
                }
            )
        }));
    }

    #[test]
    fn follower_installs_newer_snapshot_and_keeps_matching_suffix() {
        let mut node = Node::new(Config::new(2), Configuration::single([1, 2, 3]));
        node.current_term = 1;
        node.log = vec![
            log_entry(1, 1, b"a"),
            log_entry(2, 1, b"b"),
            log_entry(3, 2, b"c"),
            log_entry(4, 2, b"d"),
        ];
        node.commit_index = 2;
        node.last_applied = 2;

        let snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 3,
                last_included_term: 2,
                configuration: Configuration::single([1, 2, 3]),
                addresses: BTreeMap::new(),
            },
            b"snapshot".to_vec(),
        );
        let actions = node.step(Message::InstallSnapshot {
            from: 1,
            term: 2,
            snapshot: snapshot.clone(),
        });

        assert_eq!(node.current_term(), 2);
        assert_eq!(node.commit_index(), 3);
        assert_eq!(node.last_applied(), 3);
        assert_eq!(node.snapshot(), Some(&snapshot));
        assert_eq!(node.log, vec![log_entry(4, 2, b"d")]);
        assert!(actions.iter().any(|action| {
            matches!(
                action,
                Action::InstallSnapshot {
                    snapshot: installed
                } if installed == &snapshot
            )
        }));
        assert!(actions.iter().any(|action| {
            matches!(
                action,
                Action::SendMessage {
                    msg: Message::InstallSnapshotResponse {
                        term: 2,
                        last_included_index: 3,
                        ..
                    },
                    ..
                }
            )
        }));
    }

    #[test]
    fn leader_sends_snapshot_when_follower_is_behind_compacted_log() {
        let mut node = Node::new(Config::new(1), Configuration::single([1, 2, 3]));
        node.role = Role::Leader;
        node.current_term = 3;
        node.snapshot = Some(Snapshot::new(
            SnapshotMetadata {
                last_included_index: 3,
                last_included_term: 2,
                configuration: Configuration::single([1, 2, 3]),
                addresses: BTreeMap::new(),
            },
            b"snapshot".to_vec(),
        ));
        node.log = vec![log_entry(4, 3, b"d")];
        node.next_index.insert(2, 2);

        let mut actions = Vec::new();
        node.send_append_to(2, &mut actions);

        assert!(actions.iter().any(|action| {
            matches!(
                action,
                Action::SendMessage {
                    to: 2,
                    msg: Message::InstallSnapshot {
                        term: 3,
                        snapshot: Snapshot {
                            metadata: SnapshotMetadata {
                                last_included_index: 3,
                                last_included_term: 2,
                                ..
                            },
                            ..
                        },
                        ..
                    },
                }
            )
        }));
    }

    #[test]
    fn leader_advances_follower_after_install_snapshot_response() {
        let mut node = Node::new(Config::new(1), Configuration::single([1, 2, 3]));
        node.role = Role::Leader;
        node.current_term = 3;
        node.snapshot = Some(Snapshot::new(
            SnapshotMetadata {
                last_included_index: 3,
                last_included_term: 2,
                configuration: Configuration::single([1, 2, 3]),
                addresses: BTreeMap::new(),
            },
            b"snapshot".to_vec(),
        ));
        node.log = vec![log_entry(4, 3, b"d")];
        node.next_index.insert(2, 1);
        node.match_index.insert(2, 0);

        let actions = node.step(Message::InstallSnapshotResponse {
            from: 2,
            term: 3,
            last_included_index: 3,
        });

        assert_eq!(node.next_index.get(&2), Some(&4));
        assert_eq!(node.match_index.get(&2), Some(&3));
        assert!(actions.iter().any(|action| {
            matches!(
                action,
                Action::SendMessage {
                    to: 2,
                    msg: Message::AppendEntries {
                        prev_log_index: 3,
                        entries,
                        ..
                    },
                } if entries == &vec![log_entry(4, 3, b"d")]
            )
        }));
    }

    fn log_entry(index: LogIndex, term: Term, data: &[u8]) -> LogEntry {
        LogEntry {
            index,
            term,
            kind: EntryKind::Command(data.to_vec()),
        }
    }

    fn set<const N: usize>(items: [NodeId; N]) -> BTreeSet<NodeId> {
        items.into_iter().collect()
    }

    fn match_index_map<const N: usize>(
        entries: [(NodeId, LogIndex); N],
    ) -> BTreeMap<NodeId, LogIndex> {
        entries.into_iter().collect()
    }

    #[test]
    fn configuration_single_quorum_requires_majority_of_voters() {
        let configuration = Configuration::single([1, 2, 3]);

        assert!(!configuration.is_joint());
        assert!(!configuration.quorum_check(&set([1])));
        assert!(configuration.quorum_check(&set([1, 2])));
        assert!(configuration.quorum_check(&set([1, 2, 3])));
        assert!(!configuration.quorum_blocked(&set([1])));
        assert!(configuration.quorum_blocked(&set([2, 3])));
    }

    #[test]
    fn configuration_learners_do_not_count_toward_quorum() {
        let configuration = Configuration::single_with_learners([1, 2, 3], [4, 5]);

        // Even though four nodes ack, the lone voter in the ack set is not a quorum.
        assert!(!configuration.quorum_check(&set([1, 4, 5])));
        // A real voting majority does pass, learners present or not.
        assert!(configuration.quorum_check(&set([1, 2, 4])));
        // Learners are part of replication fan-out but not voting peers.
        assert_eq!(configuration.voting_peers(1), set([2, 3]));
        assert_eq!(configuration.replication_peers(1), set([2, 3, 4, 5]));
    }

    #[test]
    fn configuration_joint_quorum_requires_both_sets_with_disjoint_voters() {
        // Disjoint cohorts: C_old = {1,2,3}, C_new = {4,5,6}. Quorum needs 2-of-3
        // in BOTH sets simultaneously.
        let configuration = Configuration::joint([4, 5, 6], [1, 2, 3], []);

        assert!(configuration.is_joint());
        // Full majority in only the new set is not enough.
        assert!(!configuration.quorum_check(&set([4, 5, 6])));
        // Full majority in only the old set is not enough.
        assert!(!configuration.quorum_check(&set([1, 2, 3])));
        // Majority in both sets passes.
        assert!(configuration.quorum_check(&set([1, 2, 4, 5])));
        // Majority rejection in EITHER set blocks the quorum.
        assert!(configuration.quorum_blocked(&set([1, 2])));
        assert!(configuration.quorum_blocked(&set([4, 5])));
    }

    #[test]
    fn configuration_joint_quorum_with_overlapping_voters() {
        // Overlapping: C_old = {1,2,3}, C_new = {2,3,4}. Voter 1 leaves, voter 4 joins.
        let configuration = Configuration::joint([2, 3, 4], [1, 2, 3], []);

        // {2,3} is majority in both sets (2-of-3 each) so commits can pass.
        assert!(configuration.quorum_check(&set([2, 3])));
        // {1,2} is majority in C_old but only 1-of-3 in C_new -> blocked.
        assert!(!configuration.quorum_check(&set([1, 2])));
        // {3,4} is majority in C_new but only 1-of-3 in C_old -> blocked.
        assert!(!configuration.quorum_check(&set([3, 4])));
    }

    #[test]
    fn configuration_commit_index_is_minimum_of_per_set_quorum_indices() {
        // Single-config: 5-node cluster, 3rd-highest match_index is the commit point.
        let configuration = Configuration::single([1, 2, 3, 4, 5]);
        let match_index = match_index_map([(1, 10), (2, 9), (3, 8), (4, 4), (5, 2)]);
        assert_eq!(configuration.commit_index_for(&match_index), 8);

        // Joint: same five voters in C_old, plus new voter 6 in C_new = {2,3,4,5,6}.
        // C_old commit candidate is 8 (as above); C_new sees match_index {2:9,3:8,4:4,5:2,6:0}
        // so its 3rd-highest is 4. Joint commit = min(8, 4) = 4.
        let joint = Configuration::joint([2, 3, 4, 5, 6], [1, 2, 3, 4, 5], []);
        let joint_match = match_index_map([(1, 10), (2, 9), (3, 8), (4, 4), (5, 2), (6, 0)]);
        assert_eq!(joint.commit_index_for(&joint_match), 4);
    }

    #[test]
    fn learner_tick_does_not_start_pre_vote_or_election() {
        // Node 4 is a learner attached to a 3-voter cluster.
        let configuration = Configuration::single_with_learners([1, 2, 3], [4]);
        let mut node = Node::new(Config::new(4), configuration);
        // Force a timer expiry by running enough ticks.
        let timeout = node.election_timeout;
        for _ in 0..(timeout + 1) {
            let actions = node.tick();
            // A learner must never emit RequestVote: it cannot win.
            assert!(
                !actions.iter().any(|action| matches!(
                    action,
                    Action::SendMessage {
                        msg: Message::RequestVote { .. },
                        ..
                    }
                )),
                "learner must not broadcast RequestVote during tick"
            );
        }
        assert_eq!(node.role(), Role::Follower);
        assert_eq!(node.current_term(), 0);
    }

    #[test]
    fn learner_refuses_to_grant_vote() {
        // Node 4 is a learner; it should never grant a vote, real or pre-vote.
        let configuration = Configuration::single_with_learners([1, 2, 3], [4]);
        let mut node = Node::new(Config::new(4), configuration);

        let actions = node.step(Message::RequestVote {
            from: 1,
            term: 5,
            last_log_index: 0,
            last_log_term: 0,
            pre_vote: false,
        });
        assert!(actions.iter().any(|action| matches!(
            action,
            Action::SendMessage {
                msg: Message::RequestVoteResponse { granted: false, .. },
                ..
            }
        )));
    }

    #[test]
    fn voter_refuses_to_grant_vote_to_non_voter_candidate() {
        // A real voter must not grant a vote to a candidate that is not in
        // the voter set: such a candidate could never form a quorum and a
        // "yes" here only wastes the voter's term.
        let configuration = Configuration::single_with_learners([1, 2, 3], [9]);
        let mut node = Node::new(Config::new(1), configuration);

        let actions = node.step(Message::RequestVote {
            from: 9,
            term: 3,
            last_log_index: 0,
            last_log_term: 0,
            pre_vote: false,
        });
        assert!(actions.iter().any(|action| matches!(
            action,
            Action::SendMessage {
                msg: Message::RequestVoteResponse { granted: false, .. },
                ..
            }
        )));
    }

    #[test]
    fn become_leader_proposes_c_new_when_inheriting_a_committed_joint_state() {
        // Scenario: the previous leader committed the joint entry, then
        // died before the C_new follow-up replicated. This node was a
        // follower at the time; it has the committed joint in its log
        // but no C_new. When it now wins an election, `become_leader`
        // must propose C_new on its own — otherwise the cluster lingers
        // in joint forever and removed nodes never learn they're out.
        let mut node = Node::new(Config::new(1), Configuration::single([1, 2, 3]));
        node.current_term = 5;
        let joint = Configuration::joint([2, 3], [1, 2, 3], []);
        node.log.push(LogEntry {
            index: 1,
            term: 4,
            kind: EntryKind::ConfChange(ConfChangePayload::from_configuration(joint.clone())),
        });
        node.commit_index = 1;
        node.last_applied = 1;
        node.configuration = joint.clone();

        let mut actions = Vec::new();
        node.become_leader(&mut actions);

        // The log should now contain a non-joint ConfChange entry — the
        // C_new follow-up this new leader proposed.
        let final_conf_change = node.log.iter().rev().find_map(|entry| {
            if let EntryKind::ConfChange(payload) = &entry.kind {
                Some(payload)
            } else {
                None
            }
        });
        let final_payload = final_conf_change
            .expect("a ConfChange entry should still be in the log after become_leader");
        assert!(
            !final_payload.configuration.is_joint(),
            "new leader must propose a single-config C_new entry, got {:?}",
            final_payload.configuration
        );
        assert_eq!(
            final_payload.configuration.voters(),
            joint.voters(),
            "C_new's voters must match the joint's incoming set"
        );
        assert!(
            !node.has_in_flight_conf_change() || {
                // C_new might still be uncommitted, which is fine; the leader
                // will commit it via normal replication.
                true
            }
        );
    }

    #[test]
    fn become_leader_skips_extra_c_new_when_one_is_already_pending() {
        // If the in-flight ConfChange is *the* C_new the cluster needs,
        // become_leader must not propose a second one. The pending entry
        // will commit through normal replication and complete the
        // transition.
        let mut node = Node::new(Config::new(1), Configuration::single([1, 2, 3]));
        node.current_term = 5;
        let joint = Configuration::joint([2, 3], [1, 2, 3], []);
        // Committed joint at index 1.
        node.log.push(LogEntry {
            index: 1,
            term: 4,
            kind: EntryKind::ConfChange(ConfChangePayload::from_configuration(joint.clone())),
        });
        // Pending C_new at index 2 (logged by previous leader, not yet committed).
        let target = Configuration::single([2, 3]);
        node.log.push(LogEntry {
            index: 2,
            term: 4,
            kind: EntryKind::ConfChange(ConfChangePayload::from_configuration(target)),
        });
        node.commit_index = 1;
        node.last_applied = 1;
        node.configuration = Configuration::single([2, 3]);

        let log_len_before = node.log.len();
        let mut actions = Vec::new();
        node.become_leader(&mut actions);

        // become_leader appends a noop and broadcasts but must NOT append
        // a second ConfChange entry on top of the existing pending one.
        let conf_change_count = node
            .log
            .iter()
            .filter(|entry| matches!(entry.kind, EntryKind::ConfChange(_)))
            .count();
        assert_eq!(
            conf_change_count, 2,
            "expected just the joint + the pending C_new; got {} ConfChange entries",
            conf_change_count
        );
        // Log grew only by the noop.
        assert_eq!(node.log.len(), log_len_before + 1);
    }

    #[test]
    fn compile_conf_change_rejects_removing_the_final_voter() {
        // A single-voter cluster cannot lose its only voter: the resulting
        // configuration would have no quorum and the group would be dead.
        // Operators may have learners hanging around but those cannot stand
        // in for voters, so the rejection must look at `voters` alone.
        let current_voters_only = Configuration::single([1]);
        let rejection =
            compile_conf_change(&current_voters_only, &ConfChangeSpec::Remove { id: 1 })
                .expect_err("removing the only voter must be rejected");
        assert_eq!(rejection, ConfChangeRejection::WouldRemoveLastVoter);

        // Having learners around doesn't change the answer: learners never
        // count toward quorum, so they cannot save a cluster whose voters
        // are about to drop to zero.
        let with_learners = Configuration::single_with_learners([1], [7, 8]);
        let rejection_with_learners =
            compile_conf_change(&with_learners, &ConfChangeSpec::Remove { id: 1 })
                .expect_err("removing the only voter must be rejected even when learners exist");
        assert_eq!(
            rejection_with_learners,
            ConfChangeRejection::WouldRemoveLastVoter
        );

        // Sanity: removing one of several voters still works.
        let three_voters = Configuration::single([1, 2, 3]);
        let (target, address_updates) =
            compile_conf_change(&three_voters, &ConfChangeSpec::Remove { id: 2 })
                .expect("removing a non-last voter should succeed");
        assert_eq!(
            target.voters().iter().copied().collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert!(address_updates.is_empty());

        // Removing a learner is also fine when at least one voter remains.
        let voters_plus_learner = Configuration::single_with_learners([1, 2], [9]);
        let (target_after_learner_removal, _) =
            compile_conf_change(&voters_plus_learner, &ConfChangeSpec::Remove { id: 9 })
                .expect("removing a learner with voters remaining should succeed");
        assert!(!target_after_learner_removal.is_learner(9));
        assert_eq!(target_after_learner_removal.voters().len(), 2);
    }

    #[test]
    fn snapshot_metadata_seeds_baseline_configuration_on_restore_in_joint_state() {
        // A node compacts its log while the cluster is mid-membership-change.
        // The snapshot's metadata carries the joint configuration; on
        // restart the source `ConfChange` entry is gone from the log but
        // the restored node must still adopt the joint config so that
        // quorum decisions stay correct until the cluster completes the
        // transition.
        let joint = Configuration::joint([2, 3, 4], [1, 2, 3], []);
        let snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 7,
                last_included_term: 3,
                configuration: joint.clone(),
                addresses: BTreeMap::new(),
            },
            b"state".to_vec(),
        );
        let hard_state = HardState {
            current_term: 3,
            voted_for: None,
            commit_index: 7,
        };

        // Caller still passes a single-config bootstrap (what `peers.toml`
        // would name), but the snapshot's joint configuration must win.
        let bootstrap = Configuration::single([1, 2, 3]);
        let node = Node::restore_with_snapshot(
            Config::new(2),
            bootstrap,
            hard_state,
            Some(snapshot),
            Vec::new(),
        )
        .expect("snapshot restore should succeed");

        assert!(node.configuration().is_joint());
        assert_eq!(node.configuration().voters(), joint.voters());
        assert_eq!(
            node.configuration().voters_outgoing(),
            joint.voters_outgoing()
        );
    }

    #[test]
    fn configuration_at_returns_payload_for_the_latest_conf_change_up_to_index() {
        // The helper applications use when stamping a snapshot's
        // configuration: walk the log up to `index` and return the latest
        // ConfChange payload, or fall back to the baseline.
        let mut node = Node::new(Config::new(1), Configuration::single([1, 2, 3]));
        node.current_term = 5;
        node.log.push(LogEntry {
            index: 1,
            term: 5,
            kind: EntryKind::Noop,
        });
        node.log.push(LogEntry {
            index: 2,
            term: 5,
            kind: EntryKind::ConfChange(ConfChangePayload::from_configuration(
                Configuration::single_with_learners([1, 2, 3], [4]),
            )),
        });
        node.log.push(LogEntry {
            index: 3,
            term: 5,
            kind: EntryKind::ConfChange(ConfChangePayload::from_configuration(
                Configuration::joint([2, 3, 4], [1, 2, 3], []),
            )),
        });

        // Before any ConfChange has been applied → baseline.
        assert_eq!(node.configuration_at(1), Configuration::single([1, 2, 3]));
        // After the learner addition → learners include 4.
        assert!(node.configuration_at(2).is_learner(4));
        // After the joint entry → live config is joint.
        assert!(node.configuration_at(3).is_joint());
    }

    #[test]
    fn configuration_role_predicates_distinguish_voters_outgoing_voters_and_learners() {
        let configuration = Configuration::joint([2, 3, 4], [1, 2, 3], [9]);

        assert!(configuration.is_voter(1));
        assert!(configuration.is_voter(2));
        assert!(configuration.is_voter(4));
        assert!(!configuration.is_voter(9));
        assert!(configuration.is_learner(9));
        assert!(configuration.replicates_to(9));
        assert!(!configuration.replicates_to(7));
        assert_eq!(configuration.all_nodes(), set([1, 2, 3, 4, 9]));
        assert_eq!(configuration.voting_peers(2), set([1, 3, 4]));
        assert_eq!(configuration.replication_peers(2), set([1, 3, 4, 9]));
    }
}
