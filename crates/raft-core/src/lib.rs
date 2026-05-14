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

/// Static Raft cluster configuration for one node.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Config {
    /// Local node id.
    pub id: NodeId,
    /// Full static voting set, including `id`.
    pub voters: Vec<NodeId>,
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
    /// Create a static voting config, ensuring the local id is in the voter set.
    pub fn new(id: NodeId, mut voters: Vec<NodeId>) -> Self {
        if !voters.contains(&id) {
            voters.push(id);
        }
        voters.sort_unstable();
        voters.dedup();

        Self {
            id,
            voters,
            election_timeout_ticks: 5,
            election_timeout_jitter_ticks: 3,
            heartbeat_ticks: 2,
            max_entries_per_append: 64,
            enable_pre_vote: true,
        }
    }

    /// Return every voter except the local node.
    pub fn peers(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.voters.iter().copied().filter(|id| *id != self.id)
    }

    /// Return the quorum size for the current static voting set.
    pub fn majority(&self) -> usize {
        (self.voters.len() / 2) + 1
    }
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
    pub fn new(config: Config) -> Self {
        let election_timeout = Self::computed_timeout(&config, 0);
        Self {
            config,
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
        hard_state: HardState,
        log: Vec<LogEntry>,
    ) -> Result<Self, RestoreError> {
        Self::restore_with_snapshot(config, hard_state, None, log)
    }

    /// Restore a node from durable hard state, optional snapshot, and log suffix.
    ///
    /// The log must begin immediately after the snapshot boundary when a
    /// snapshot is present. The restored node starts as a follower and resumes
    /// `last_applied` at the committed index because the application layer is
    /// expected to recover committed state from the same durable data.
    pub fn restore_with_snapshot(
        config: Config,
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

        Ok(Self {
            config,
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
        })
    }

    /// Return the local node id.
    pub fn id(&self) -> NodeId {
        self.config.id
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
                    if self.config.enable_pre_vote {
                        self.start_pre_vote(&mut actions);
                    } else {
                        self.start_election(&mut actions);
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

        let granted = if pre_vote {
            term >= self.current_term && log_is_current && !recently_heard_leader
        } else {
            term == self.current_term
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

        if self.votes_granted.len() >= self.config.majority() {
            if pre_vote {
                self.start_election(&mut actions);
            } else {
                self.become_leader(&mut actions);
            }
        } else if self.votes_rejected.len() >= self.config.majority() {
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

        if self.votes_granted.len() >= self.config.majority() {
            self.start_election(actions);
            return;
        }

        let election_term = self.current_term + 1;
        for to in self.config.peers() {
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

        if self.votes_granted.len() >= self.config.majority() {
            self.become_leader(actions);
            return;
        }

        for to in self.config.peers() {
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
        let voters = self.config.voters.clone();
        for voter in voters {
            self.next_index.insert(voter, next);
            self.match_index.insert(voter, 0);
        }
        self.match_index
            .insert(self.config.id, self.last_log_index());

        self.append_local_entry(EntryKind::Noop, None, actions);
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

    fn broadcast_append(&self, actions: &mut Vec<Action>) {
        for to in self.config.peers() {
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
        for to in self.config.peers() {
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
            self.log.extend(new_entries.clone());
            actions.push(Action::AppendLog {
                entries: new_entries,
            });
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
            return;
        }

        let keep = (from - self.snapshot_index() - 1) as usize;
        self.log.truncate(keep);
        self.pending_proposals.retain(|index, _| *index < from);
        actions.push(Action::TruncateLog { from });
    }

    fn advance_commit(&mut self, actions: &mut Vec<Action>) {
        let last = self.last_log_index();
        for index in ((self.commit_index + 1)..=last).rev() {
            if self.term_at(index) != Some(self.current_term) {
                continue;
            }

            let replicated = self
                .config
                .voters
                .iter()
                .filter(|node_id| self.replication_match(**node_id) >= index)
                .count();

            if replicated >= self.config.majority() {
                self.commit_index = index;
                actions.push(Action::PersistHardState {
                    hard_state: self.hard_state(),
                });
                self.apply_committed(actions);
                return;
            }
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
        }

        self.finish_ready_reads(actions);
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
                let has_quorum = pending.acks.len() >= self.config.majority();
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

    fn replication_match(&self, node_id: NodeId) -> LogIndex {
        if node_id == self.config.id {
            self.last_log_index()
        } else {
            self.match_index.get(&node_id).copied().unwrap_or(0)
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
        self.snapshot = Some(snapshot.clone());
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
        let mut node = Node::new(Config::new(1, vec![1, 2, 3]));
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
        let config = Config::new(1, vec![1, 2, 3]);
        let hard_state = HardState {
            current_term: 4,
            voted_for: Some(2),
            commit_index: 1,
        };
        let log = vec![log_entry(1, 4, b"stored")];

        let node = Node::restore(config, hard_state.clone(), log.clone()).expect("restore works");

        assert_eq!(node.current_term(), hard_state.current_term);
        assert_eq!(node.hard_state(), hard_state);
        assert_eq!(node.log(), log.as_slice());
        assert_eq!(node.last_applied(), 1);
    }

    #[test]
    fn restore_rejects_commit_index_beyond_log() {
        let config = Config::new(1, vec![1, 2, 3]);
        let hard_state = HardState {
            current_term: 4,
            voted_for: Some(2),
            commit_index: 2,
        };
        let log = vec![log_entry(1, 4, b"stored")];

        let error = Node::restore(config, hard_state, log).expect_err("restore should fail");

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
        };
        let snapshot = Snapshot::new(metadata.clone(), b"state".to_vec());

        assert_eq!(snapshot.metadata, metadata);
        assert_eq!(snapshot.data, b"state");
    }

    #[test]
    fn restore_with_snapshot_allows_log_suffix_after_snapshot() {
        let config = Config::new(1, vec![1, 2, 3]);
        let snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 2,
                last_included_term: 1,
            },
            b"snapshot".to_vec(),
        );
        let hard_state = HardState {
            current_term: 3,
            voted_for: Some(2),
            commit_index: 3,
        };
        let log = vec![log_entry(3, 2, b"suffix")];

        let node = Node::restore_with_snapshot(config, hard_state.clone(), Some(snapshot), log)
            .expect("snapshot restore works");

        assert_eq!(node.hard_state(), hard_state);
        assert_eq!(node.last_log_index(), 3);
        assert_eq!(node.term_at(2), Some(1));
        assert_eq!(node.term_at(3), Some(2));
    }

    #[test]
    fn compact_log_discards_applied_prefix_and_keeps_suffix() {
        let mut node = Node::new(Config::new(1, vec![1, 2, 3]));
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
        let mut node = Node::new(Config::new(1, vec![1, 2, 3]));
        node.log = vec![log_entry(1, 1, b"a"), log_entry(2, 1, b"b")];
        node.commit_index = 2;
        node.last_applied = 1;

        let error = node
            .compact_log(Snapshot::new(
                SnapshotMetadata {
                    last_included_index: 2,
                    last_included_term: 1,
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
        let config = Config::new(2, vec![1, 2, 3]);
        let snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 2,
                last_included_term: 1,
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
        let mut node = Node::new(Config::new(2, vec![1, 2, 3]));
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
        let mut node = Node::new(Config::new(1, vec![1, 2, 3]));
        node.role = Role::Leader;
        node.current_term = 3;
        node.snapshot = Some(Snapshot::new(
            SnapshotMetadata {
                last_included_index: 3,
                last_included_term: 2,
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
        let mut node = Node::new(Config::new(1, vec![1, 2, 3]));
        node.role = Role::Leader;
        node.current_term = 3;
        node.snapshot = Some(Snapshot::new(
            SnapshotMetadata {
                last_included_index: 3,
                last_included_term: 2,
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
}
