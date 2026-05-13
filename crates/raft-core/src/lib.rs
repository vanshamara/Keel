#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};

pub type NodeId = u64;
pub type LogIndex = u64;
pub type Term = u64;
pub type ProposalId = u64;
pub type ReadId = u64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Config {
    pub id: NodeId,
    pub voters: Vec<NodeId>,
    pub election_timeout_ticks: u64,
    pub election_timeout_jitter_ticks: u64,
    pub heartbeat_ticks: u64,
    pub max_entries_per_append: usize,
    pub enable_pre_vote: bool,
}

impl Config {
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

    pub fn peers(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.voters.iter().copied().filter(|id| *id != self.id)
    }

    pub fn majority(&self) -> usize {
        (self.voters.len() / 2) + 1
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HardState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub commit_index: LogIndex,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EntryKind {
    Noop,
    Command(Vec<u8>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LogEntry {
    pub index: LogIndex,
    pub term: Term,
    pub kind: EntryKind,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotMetadata {
    pub last_included_index: LogIndex,
    pub last_included_term: Term,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Snapshot {
    pub metadata: SnapshotMetadata,
    pub data: Vec<u8>,
}

impl Snapshot {
    pub fn new(metadata: SnapshotMetadata, data: Vec<u8>) -> Self {
        Self { metadata, data }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Message {
    RequestVote {
        from: NodeId,
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
        pre_vote: bool,
    },
    RequestVoteResponse {
        from: NodeId,
        term: Term,
        granted: bool,
        pre_vote: bool,
    },
    AppendEntries {
        from: NodeId,
        term: Term,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex,
        read_id: Option<ReadId>,
    },
    AppendEntriesResponse {
        from: NodeId,
        term: Term,
        success: bool,
        match_index: LogIndex,
        conflict_index: LogIndex,
        conflict_term: Option<Term>,
        read_id: Option<ReadId>,
    },
    Propose {
        id: ProposalId,
        data: Vec<u8>,
    },
    ReadIndexReq {
        id: ReadId,
    },
    Tick,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProposalResult {
    Committed { index: LogIndex },
    NotLeader { leader_id: Option<NodeId> },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadIndexResult {
    Ready { index: LogIndex },
    NotLeader { leader_id: Option<NodeId> },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    SendMessage {
        to: NodeId,
        msg: Message,
    },
    PersistHardState {
        hard_state: HardState,
    },
    AppendLog {
        entries: Vec<LogEntry>,
    },
    TruncateLog {
        from: LogIndex,
    },
    ApplyEntry {
        entry: LogEntry,
    },
    ResetElectionTimer {
        timeout_ticks: u64,
    },
    NotifyProposal {
        id: ProposalId,
        result: ProposalResult,
    },
    NotifyReadIndex {
        id: ReadId,
        result: ReadIndexResult,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RestoreError {
    NonContiguousLog {
        expected_index: LogIndex,
        actual_index: LogIndex,
    },
    CommitIndexBeyondLog {
        commit_index: LogIndex,
        last_log_index: LogIndex,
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

#[derive(Clone, Debug)]
pub struct Node {
    config: Config,
    role: Role,
    current_term: Term,
    voted_for: Option<NodeId>,
    leader_id: Option<NodeId>,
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
    pub fn new(config: Config) -> Self {
        let election_timeout = Self::computed_timeout(&config, 0);
        Self {
            config,
            role: Role::Follower,
            current_term: 0,
            voted_for: None,
            leader_id: None,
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

    pub fn restore(
        config: Config,
        hard_state: HardState,
        log: Vec<LogEntry>,
    ) -> Result<Self, RestoreError> {
        validate_restored_log(&log)?;

        let last_log_index = log.last().map_or(0, |entry| entry.index);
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

    pub fn id(&self) -> NodeId {
        self.config.id
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn hard_state(&self) -> HardState {
        HardState {
            current_term: self.current_term,
            voted_for: self.voted_for,
            commit_index: self.commit_index,
        }
    }

    pub fn current_term(&self) -> Term {
        self.current_term
    }

    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    pub fn last_applied(&self) -> LogIndex {
        self.last_applied
    }

    pub fn last_log_index(&self) -> LogIndex {
        self.log.last().map_or(0, |entry| entry.index)
    }

    pub fn last_log_term(&self) -> Term {
        self.log.last().map_or(0, |entry| entry.term)
    }

    pub fn log(&self) -> &[LogEntry] {
        &self.log
    }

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
            Message::Propose { id, data } => self.handle_propose(id, data),
            Message::ReadIndexReq { id } => self.handle_read_index_req(id),
        }
    }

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

    fn merge_entries(&mut self, entries: Vec<LogEntry>, actions: &mut Vec<Action>) {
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
        let keep = (from - 1) as usize;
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
        self.log.get((index - 1) as usize)
    }

    fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        self.entry_at(index).map(|entry| entry.term)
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

fn validate_restored_log(log: &[LogEntry]) -> Result<(), RestoreError> {
    for (position, entry) in log.iter().enumerate() {
        let expected_index = position as u64 + 1;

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
        node.log.push(LogEntry {
            index: 1,
            term: 2,
            kind: EntryKind::Command(b"old".to_vec()),
        });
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
        let log = vec![LogEntry {
            index: 1,
            term: 4,
            kind: EntryKind::Command(b"stored".to_vec()),
        }];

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
        let log = vec![LogEntry {
            index: 1,
            term: 4,
            kind: EntryKind::Command(b"stored".to_vec()),
        }];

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
}
