#![forbid(unsafe_code)]

use raft_core::{
    Action, CompactError, ConfChangeSpec, Config, Configuration, EntryKind, LogEntry, Message,
    Node, NodeId, ProposalResult, ReadIndexResult, Role, Snapshot, Term,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub msg: Message,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProposalNotification {
    pub node_id: NodeId,
    pub proposal_id: u64,
    pub result: ProposalResult,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadIndexNotification {
    pub node_id: NodeId,
    pub read_id: u64,
    pub result: ReadIndexResult,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotNotification {
    pub node_id: NodeId,
    pub snapshot: Snapshot,
    pub applied_len: usize,
}

#[derive(Clone, Debug)]
pub struct Cluster {
    nodes: BTreeMap<NodeId, Node>,
    queue: VecDeque<Envelope>,
    blocked: BTreeSet<(NodeId, NodeId)>,
    applied: BTreeMap<NodeId, Vec<LogEntry>>,
    notifications: Vec<ProposalNotification>,
    read_notifications: Vec<ReadIndexNotification>,
    snapshot_notifications: BTreeMap<NodeId, Vec<SnapshotNotification>>,
    observed_terms: BTreeMap<NodeId, Term>,
    random: DeterministicRandom,
}

impl Cluster {
    pub fn new(voters: Vec<NodeId>) -> Self {
        Self::new_seeded(voters, 0x5eed)
    }

    pub fn new_seeded(voters: Vec<NodeId>, seed: u64) -> Self {
        Self::new_with_configuration_seeded(Configuration::single(voters), seed)
    }

    /// Build a cluster from an explicit `Configuration`. Every node in the
    /// configuration (voters from both sets plus learners) gets a `Node`
    /// instance with the same starting configuration. Useful for testing
    /// joint consensus and learner replication directly.
    pub fn new_with_configuration(configuration: Configuration) -> Self {
        Self::new_with_configuration_seeded(configuration, 0x5eed)
    }

    pub fn new_with_configuration_seeded(configuration: Configuration, seed: u64) -> Self {
        let physical_node_ids: Vec<NodeId> = configuration.all_nodes().into_iter().collect();
        Self::new_with_physical_nodes_and_configuration_seeded(
            physical_node_ids,
            configuration,
            seed,
        )
    }

    /// Build a cluster whose physical node set may extend past the active
    /// configuration. Nodes not in any voter or learner set behave as
    /// dormant followers: they cannot vote, cannot become leader, and will
    /// only start replicating once a `ConfChange` admits them. This is the
    /// shape needed for tests that exercise add-node / promote / remove
    /// flows on a single simulator instance.
    pub fn new_with_physical_nodes_and_configuration(
        physical_node_ids: Vec<NodeId>,
        bootstrap_configuration: Configuration,
    ) -> Self {
        Self::new_with_physical_nodes_and_configuration_seeded(
            physical_node_ids,
            bootstrap_configuration,
            0x5eed,
        )
    }

    pub fn new_with_physical_nodes_and_configuration_seeded(
        physical_node_ids: Vec<NodeId>,
        bootstrap_configuration: Configuration,
        seed: u64,
    ) -> Self {
        let mut nodes = BTreeMap::new();
        for id in &physical_node_ids {
            nodes.insert(
                *id,
                Node::new(Config::new(*id), bootstrap_configuration.clone()),
            );
        }

        let mut cluster = Self {
            nodes,
            queue: VecDeque::new(),
            blocked: BTreeSet::new(),
            applied: BTreeMap::new(),
            notifications: Vec::new(),
            read_notifications: Vec::new(),
            snapshot_notifications: BTreeMap::new(),
            observed_terms: BTreeMap::new(),
            random: DeterministicRandom::new(seed),
        };
        cluster.record_observed_terms();
        cluster.assert_step_invariants();
        cluster
    }

    pub fn node(&self, id: NodeId) -> Option<&Node> {
        self.nodes.get(&id)
    }

    pub fn node_ids(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.nodes.keys().copied()
    }

    pub fn leader_ids(&self) -> Vec<NodeId> {
        self.nodes
            .iter()
            .filter_map(|(id, node)| (node.role() == Role::Leader).then_some(*id))
            .collect()
    }

    pub fn stable_leader(&self) -> Option<NodeId> {
        let leaders = self.leader_ids();
        if leaders.len() == 1 {
            leaders.first().copied()
        } else {
            None
        }
    }

    pub fn leader_ids_in_term(&self, term: Term) -> Vec<NodeId> {
        self.nodes
            .iter()
            .filter_map(|(id, node)| {
                let is_leader_in_term = node.role() == Role::Leader && node.current_term() == term;
                is_leader_in_term.then_some(*id)
            })
            .collect()
    }

    pub fn current_terms(&self) -> BTreeMap<NodeId, Term> {
        self.nodes
            .iter()
            .map(|(id, node)| (*id, node.current_term()))
            .collect()
    }

    pub fn queue_len(&self) -> usize {
        self.queue.len()
    }

    pub fn applied_entries(&self, node_id: NodeId) -> &[LogEntry] {
        match self.applied.get(&node_id) {
            Some(entries) => entries.as_slice(),
            None => &[],
        }
    }

    pub fn committed_commands(&self, node_id: NodeId) -> Vec<Vec<u8>> {
        self.applied_entries(node_id)
            .iter()
            .filter_map(|entry| match &entry.kind {
                EntryKind::Command(data) => Some(data.clone()),
                EntryKind::Noop | EntryKind::ConfChange(_) => None,
            })
            .collect()
    }

    pub fn notifications(&self) -> &[ProposalNotification] {
        &self.notifications
    }

    pub fn read_notifications(&self) -> &[ReadIndexNotification] {
        &self.read_notifications
    }

    pub fn take_snapshot_notifications(&mut self, node_id: NodeId) -> Vec<SnapshotNotification> {
        self.snapshot_notifications
            .remove(&node_id)
            .unwrap_or_default()
    }

    pub fn tick_all(&mut self) {
        let ids: Vec<NodeId> = self.node_ids().collect();
        for id in ids {
            let actions = self.nodes.get_mut(&id).expect("node exists").tick();
            self.record_observed_terms();
            self.dispatch_actions(id, actions);
            self.assert_step_invariants();
        }
    }

    pub fn deliver_one(&mut self) -> bool {
        let Some(envelope) = self.queue.pop_front() else {
            return false;
        };

        self.deliver_envelope(envelope)
    }

    pub fn deliver_one_reordered(&mut self) -> bool {
        if self.queue.is_empty() {
            return false;
        }

        let message_index = self.random.next_index(self.queue.len());
        let envelope = self
            .queue
            .remove(message_index)
            .expect("random message index should be valid");

        self.deliver_envelope(envelope)
    }

    pub fn deliver_some_reordered(&mut self, max_messages: usize) -> usize {
        let mut delivered = 0usize;

        while delivered < max_messages && self.deliver_one_reordered() {
            delivered += 1;
        }

        delivered
    }

    pub fn deliver_all_reordered(&mut self) {
        let mut delivered = 0usize;

        while self.deliver_one_reordered() {
            delivered += 1;
            assert!(
                delivered < 100_000,
                "reordered message delivery did not quiesce"
            );
        }
    }

    pub fn drop_next_message(&mut self) -> Option<Envelope> {
        let envelope = self.queue.pop_front();
        self.assert_step_invariants();
        envelope
    }

    pub fn drop_random_message(&mut self) -> Option<Envelope> {
        if self.queue.is_empty() {
            self.assert_step_invariants();
            return None;
        }

        let message_index = self.random.next_index(self.queue.len());
        let envelope = self.queue.remove(message_index);
        self.assert_step_invariants();
        envelope
    }

    pub fn drop_messages_on_link(&mut self, from: NodeId, to: NodeId) -> usize {
        let dropped_count =
            self.remove_queued_messages(|envelope| envelope.from == from && envelope.to == to);
        self.assert_step_invariants();
        dropped_count
    }

    pub fn drop_messages_between(&mut self, left: NodeId, right: NodeId) -> usize {
        let dropped_count = self.remove_queued_messages(|envelope| {
            (envelope.from == left && envelope.to == right)
                || (envelope.from == right && envelope.to == left)
        });
        self.assert_step_invariants();
        dropped_count
    }

    pub fn reorder_next_message_to_back(&mut self) -> bool {
        let Some(envelope) = self.queue.pop_front() else {
            self.assert_step_invariants();
            return false;
        };

        self.queue.push_back(envelope);
        self.assert_step_invariants();
        true
    }

    fn deliver_envelope(&mut self, envelope: Envelope) -> bool {
        if self.is_blocked(envelope.from, envelope.to) {
            self.assert_step_invariants();
            return true;
        }

        let Some(node) = self.nodes.get_mut(&envelope.to) else {
            self.assert_step_invariants();
            return true;
        };
        let actions = node.step(envelope.msg);
        self.record_observed_terms();
        self.dispatch_actions(envelope.to, actions);
        self.assert_step_invariants();
        true
    }

    pub fn deliver_all(&mut self) {
        let mut delivered = 0usize;
        while self.deliver_one() {
            delivered += 1;
            assert!(delivered < 100_000, "message delivery did not quiesce");
        }
    }

    pub fn run_ticks(&mut self, ticks: usize) {
        for _ in 0..ticks {
            self.tick_all();
            self.deliver_all();
        }
    }

    pub fn run_ticks_reordered(&mut self, ticks: usize) {
        for _ in 0..ticks {
            self.tick_all();
            self.deliver_all_reordered();
        }
    }

    pub fn run_until_leader(&mut self, max_ticks: usize) -> Option<NodeId> {
        for _ in 0..max_ticks {
            self.tick_all();
            self.deliver_all();
            if let Some(leader) = self.stable_leader() {
                return Some(leader);
            }
        }
        None
    }

    pub fn run_until_leader_reordered(&mut self, max_ticks: usize) -> Option<NodeId> {
        for _ in 0..max_ticks {
            self.tick_all();
            self.deliver_all_reordered();

            if let Some(leader) = self.stable_leader() {
                return Some(leader);
            }
        }

        None
    }

    pub fn run_until_single_leader_among(
        &mut self,
        candidate_node_ids: &[NodeId],
        max_ticks: usize,
    ) -> Option<NodeId> {
        for _ in 0..max_ticks {
            self.tick_all();
            self.deliver_all();

            let leaders = self.leader_ids_among(candidate_node_ids);
            if leaders.len() == 1 {
                return leaders.first().copied();
            }
        }
        None
    }

    pub fn run_until_single_leader_among_reordered(
        &mut self,
        candidate_node_ids: &[NodeId],
        max_ticks: usize,
    ) -> Option<NodeId> {
        for _ in 0..max_ticks {
            self.tick_all();
            self.deliver_all_reordered();

            let leaders = self.leader_ids_among(candidate_node_ids);
            if leaders.len() == 1 {
                return leaders.first().copied();
            }
        }

        None
    }

    pub fn propose(&mut self, data: Vec<u8>, proposal_id: u64) -> Option<ProposalResult> {
        let leader = self.stable_leader()?;
        self.propose_to(leader, data, proposal_id)
    }

    pub fn propose_reordered(&mut self, data: Vec<u8>, proposal_id: u64) -> Option<ProposalResult> {
        let leader = self.stable_leader()?;
        self.propose_to_reordered(leader, data, proposal_id)
    }

    pub fn propose_to(
        &mut self,
        node_id: NodeId,
        data: Vec<u8>,
        proposal_id: u64,
    ) -> Option<ProposalResult> {
        self.submit_proposal_to(node_id, data, proposal_id)?;
        self.deliver_all();
        self.proposal_result(proposal_id)
    }

    pub fn propose_to_reordered(
        &mut self,
        node_id: NodeId,
        data: Vec<u8>,
        proposal_id: u64,
    ) -> Option<ProposalResult> {
        self.submit_proposal_to(node_id, data, proposal_id)?;
        self.deliver_all_reordered();
        self.proposal_result(proposal_id)
    }

    pub fn submit_proposal_to(
        &mut self,
        node_id: NodeId,
        data: Vec<u8>,
        proposal_id: u64,
    ) -> Option<()> {
        let node = self.nodes.get_mut(&node_id)?;
        let actions = node.step(Message::Propose {
            id: proposal_id,
            data,
        });
        self.record_observed_terms();
        self.dispatch_actions(node_id, actions);
        self.assert_step_invariants();
        Some(())
    }

    /// Submit a membership-change proposal to the current stable leader and
    /// drive delivery until the joint and final entries either commit or
    /// the simulator quiesces.
    pub fn propose_conf_change(
        &mut self,
        spec: ConfChangeSpec,
        proposal_id: u64,
    ) -> Option<ProposalResult> {
        let leader = self.stable_leader()?;
        self.propose_conf_change_to(leader, spec, proposal_id)
    }

    /// Submit a membership-change proposal to a specific node (typically the
    /// leader). Useful for tests that want to assert NotLeader/InFlight
    /// rejections from a non-leader or queue multiple proposals before
    /// delivery.
    pub fn propose_conf_change_to(
        &mut self,
        node_id: NodeId,
        spec: ConfChangeSpec,
        proposal_id: u64,
    ) -> Option<ProposalResult> {
        self.submit_conf_change_to(node_id, spec, proposal_id)?;
        self.deliver_all();
        self.proposal_result(proposal_id)
    }

    pub fn submit_conf_change_to(
        &mut self,
        node_id: NodeId,
        spec: ConfChangeSpec,
        proposal_id: u64,
    ) -> Option<()> {
        let node = self.nodes.get_mut(&node_id)?;
        let actions = node.step(Message::ProposeConfChange {
            id: proposal_id,
            spec,
        });
        self.record_observed_terms();
        self.dispatch_actions(node_id, actions);
        self.assert_step_invariants();
        Some(())
    }

    pub fn proposal_result(&self, proposal_id: u64) -> Option<ProposalResult> {
        self.notifications
            .iter()
            .rev()
            .find(|notification| notification.proposal_id == proposal_id)
            .map(|notification| notification.result.clone())
    }

    pub fn request_read_index(&mut self, read_id: u64) -> Option<ReadIndexResult> {
        let leader = self.stable_leader()?;

        self.request_read_index_to(leader, read_id)
    }

    pub fn request_read_index_to(
        &mut self,
        node_id: NodeId,
        read_id: u64,
    ) -> Option<ReadIndexResult> {
        self.submit_read_index_to(node_id, read_id)?;
        self.deliver_all();
        self.read_index_result(read_id)
    }

    pub fn submit_read_index_to(&mut self, node_id: NodeId, read_id: u64) -> Option<()> {
        let node = self.nodes.get_mut(&node_id)?;
        let actions = node.step(Message::ReadIndexReq { id: read_id });
        self.record_observed_terms();
        self.dispatch_actions(node_id, actions);
        self.assert_step_invariants();
        Some(())
    }

    pub fn compact_node_log(
        &mut self,
        node_id: NodeId,
        snapshot: Snapshot,
    ) -> Result<(), CompactError> {
        let actions = self
            .nodes
            .get_mut(&node_id)
            .expect("node should exist")
            .compact_log(snapshot)?;

        self.dispatch_actions(node_id, actions);
        self.assert_step_invariants();

        Ok(())
    }

    pub fn read_index_result(&self, read_id: u64) -> Option<ReadIndexResult> {
        self.read_notifications
            .iter()
            .rev()
            .find(|notification| notification.read_id == read_id)
            .map(|notification| notification.result.clone())
    }

    pub fn wait_for_committed_command_count(
        &mut self,
        expected_command_count: usize,
        max_ticks: usize,
    ) -> bool {
        for _ in 0..max_ticks {
            let all_nodes_caught_up = self
                .node_ids()
                .all(|node_id| self.committed_commands(node_id).len() >= expected_command_count);

            if all_nodes_caught_up {
                return true;
            }

            self.tick_all();
            self.deliver_all();
        }
        false
    }

    pub fn wait_for_committed_command_count_reordered(
        &mut self,
        expected_command_count: usize,
        max_ticks: usize,
    ) -> bool {
        for _ in 0..max_ticks {
            let all_nodes_caught_up = self
                .node_ids()
                .all(|node_id| self.committed_commands(node_id).len() >= expected_command_count);

            if all_nodes_caught_up {
                return true;
            }

            self.tick_all();
            self.deliver_all_reordered();
        }

        false
    }

    pub fn partition(&mut self, left: &[NodeId], right: &[NodeId]) {
        for from in left {
            for to in right {
                self.blocked.insert((*from, *to));
                self.blocked.insert((*to, *from));
            }
        }
        self.assert_step_invariants();
    }

    pub fn isolate(&mut self, node_id: NodeId) {
        let others: Vec<NodeId> = self.node_ids().filter(|id| *id != node_id).collect();
        self.partition(&[node_id], &others);
    }

    pub fn heal(&mut self) {
        self.blocked.clear();
        self.assert_step_invariants();
    }

    pub fn all_committed_commands_equal(&self) -> bool {
        let mut values = self.node_ids().map(|id| self.committed_commands(id));
        let Some(first) = values.next() else {
            return true;
        };
        values.all(|commands| commands == first)
    }

    pub fn leader_ids_among(&self, candidate_node_ids: &[NodeId]) -> Vec<NodeId> {
        candidate_node_ids
            .iter()
            .copied()
            .filter(|node_id| {
                self.node(*node_id)
                    .is_some_and(|node| node.role() == Role::Leader)
            })
            .collect()
    }

    pub fn assert_at_most_one_leader_per_term(&self) {
        let mut leaders_by_term = BTreeMap::<Term, Vec<NodeId>>::new();

        for (node_id, node) in &self.nodes {
            if node.role() == Role::Leader {
                leaders_by_term
                    .entry(node.current_term())
                    .or_default()
                    .push(*node_id);
            }
        }

        for (term, leaders) in leaders_by_term {
            assert!(
                leaders.len() <= 1,
                "term {term} has multiple leaders: {leaders:?}"
            );
        }
    }

    pub fn assert_terms_never_go_backward(&self) {
        for (node_id, node) in &self.nodes {
            let highest_observed_term = self
                .observed_terms
                .get(node_id)
                .copied()
                .unwrap_or_default();

            assert_eq!(
                node.current_term(),
                highest_observed_term,
                "node {node_id} current term does not match its observed high-water mark"
            );
        }
    }

    pub fn assert_committed_logs_converge(&self) {
        let nodes = self.nodes.iter().collect::<Vec<_>>();

        for left_index in 0..nodes.len() {
            for right_index in (left_index + 1)..nodes.len() {
                let (left_node_id, left_node) = nodes[left_index];
                let (right_node_id, right_node) = nodes[right_index];

                assert_matching_committed_entries_between(
                    *left_node_id,
                    left_node,
                    *right_node_id,
                    right_node,
                );
            }
        }
    }

    pub fn assert_log_matching_property(&self) {
        let nodes = self.nodes.iter().collect::<Vec<_>>();

        for left_index in 0..nodes.len() {
            for right_index in (left_index + 1)..nodes.len() {
                let (left_node_id, left_node) = nodes[left_index];
                let (right_node_id, right_node) = nodes[right_index];

                assert_log_matching_between(*left_node_id, left_node, *right_node_id, right_node);
            }
        }
    }

    pub fn assert_committed_log_prefixes_are_compatible(&self) {
        let nodes = self.nodes.iter().collect::<Vec<_>>();

        for left_index in 0..nodes.len() {
            for right_index in (left_index + 1)..nodes.len() {
                let (left_node_id, left_node) = nodes[left_index];
                let (right_node_id, right_node) = nodes[right_index];
                assert_matching_committed_entries_between(
                    *left_node_id,
                    left_node,
                    *right_node_id,
                    right_node,
                );
            }
        }
    }

    pub fn assert_step_invariants(&self) {
        self.assert_at_most_one_leader_per_term();
        self.assert_terms_never_go_backward();
        self.assert_log_matching_property();
        self.assert_committed_log_prefixes_are_compatible();
    }

    fn dispatch_actions(&mut self, from: NodeId, actions: Vec<Action>) {
        for action in actions {
            match action {
                Action::SendMessage { to, msg } => {
                    self.queue.push_back(Envelope { from, to, msg });
                }
                Action::ApplyEntry { entry } => {
                    self.applied.entry(from).or_default().push(entry);
                }
                Action::NotifyProposal { id, result } => {
                    self.notifications.push(ProposalNotification {
                        node_id: from,
                        proposal_id: id,
                        result,
                    });
                }
                Action::NotifyReadIndex { id, result } => {
                    self.read_notifications.push(ReadIndexNotification {
                        node_id: from,
                        read_id: id,
                        result,
                    });
                }
                Action::InstallSnapshot { snapshot } => {
                    let applied_len = self.applied.get(&from).map(Vec::len).unwrap_or(0);
                    self.snapshot_notifications.entry(from).or_default().push(
                        SnapshotNotification {
                            node_id: from,
                            snapshot,
                            applied_len,
                        },
                    );
                }
                Action::PersistHardState { .. }
                | Action::AppendLog { .. }
                | Action::TruncateLog { .. }
                | Action::ResetElectionTimer { .. } => {}
            }
        }
    }

    fn remove_queued_messages(&mut self, mut should_drop: impl FnMut(&Envelope) -> bool) -> usize {
        let mut kept_messages = VecDeque::new();
        let mut dropped_count = 0usize;

        while let Some(envelope) = self.queue.pop_front() {
            if should_drop(&envelope) {
                dropped_count += 1;
            } else {
                kept_messages.push_back(envelope);
            }
        }

        self.queue = kept_messages;
        dropped_count
    }

    fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.blocked.contains(&(from, to))
    }

    fn record_observed_terms(&mut self) {
        for (node_id, node) in &self.nodes {
            let previous_term = self.observed_terms.get(node_id).copied().unwrap_or(0);
            let current_term = node.current_term();

            assert!(
                current_term >= previous_term,
                "node {node_id} moved from term {previous_term} back to {current_term}"
            );

            self.observed_terms.insert(*node_id, current_term);
        }
    }
}

#[derive(Clone, Debug)]
struct DeterministicRandom {
    state: u64,
}

impl DeterministicRandom {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self
            .state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);

        self.state
    }

    fn next_index(&mut self, len: usize) -> usize {
        assert!(len > 0, "cannot choose an index from an empty range");

        (self.next_u64() as usize) % len
    }
}

fn assert_matching_committed_entries_between(
    left_node_id: NodeId,
    left_node: &Node,
    right_node_id: NodeId,
    right_node: &Node,
) {
    let left_entries = left_node
        .log()
        .iter()
        .filter(|entry| entry.index <= left_node.commit_index());
    let right_entries = right_node
        .log()
        .iter()
        .filter(|entry| entry.index <= right_node.commit_index());

    assert_matching_entries_between(
        left_node_id,
        left_entries,
        right_node_id,
        right_entries,
        "committed",
    );
}

fn assert_log_matching_between(
    left_node_id: NodeId,
    left_node: &Node,
    right_node_id: NodeId,
    right_node: &Node,
) {
    assert_matching_entries_between(
        left_node_id,
        left_node.log().iter(),
        right_node_id,
        right_node.log().iter(),
        "log",
    );
}

fn assert_matching_entries_between<'a>(
    left_node_id: NodeId,
    left_entries: impl Iterator<Item = &'a LogEntry>,
    right_node_id: NodeId,
    right_entries: impl Iterator<Item = &'a LogEntry>,
    label: &str,
) {
    let left_entries = left_entries.collect::<Vec<_>>();
    let right_entries = right_entries.collect::<Vec<_>>();
    let mut left_position = 0usize;
    let mut right_position = 0usize;

    while left_position < left_entries.len() && right_position < right_entries.len() {
        let left_entry = left_entries[left_position];
        let right_entry = right_entries[right_position];

        if left_entry.index < right_entry.index {
            left_position += 1;
            continue;
        }

        if right_entry.index < left_entry.index {
            right_position += 1;
            continue;
        }

        if left_entry.term == right_entry.term {
            assert_eq!(
                left_entry, right_entry,
                "nodes {left_node_id} and {right_node_id} have different {label} entries at index {} term {}",
                left_entry.index, left_entry.term
            );
        }

        left_position += 1;
        right_position += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn elects_one_leader_without_faults() {
        let mut cluster = Cluster::new(vec![1, 2, 3]);

        let leader = cluster.run_until_leader(20);

        assert!(leader.is_some());
        assert_eq!(cluster.leader_ids().len(), 1);
    }

    #[test]
    fn commits_proposals_on_all_replicas() {
        let mut cluster = Cluster::new(vec![1, 2, 3]);
        cluster.run_until_leader(20).expect("leader elected");

        for proposal_id in 1..=10 {
            let result = cluster.propose(vec![proposal_id as u8], proposal_id);
            assert!(matches!(
                result,
                Some(ProposalResult::Committed { index: _ })
            ));
        }

        cluster.run_ticks(2);

        for node_id in cluster.node_ids() {
            assert_eq!(cluster.committed_commands(node_id).len(), 10);
        }
        assert!(cluster.all_committed_commands_equal());
    }

    #[test]
    fn majority_partition_elects_new_leader_and_old_leader_steps_down_on_heal() {
        let mut cluster = Cluster::new(vec![1, 2, 3, 4, 5]);
        let old_leader = cluster.run_until_leader(30).expect("leader elected");
        let majority: Vec<NodeId> = cluster
            .node_ids()
            .filter(|node_id| *node_id != old_leader)
            .collect();

        cluster.isolate(old_leader);
        cluster.run_ticks(30);

        let majority_leaders: Vec<NodeId> = majority
            .iter()
            .copied()
            .filter(|node_id| {
                cluster
                    .node(*node_id)
                    .is_some_and(|node| node.role() == Role::Leader)
            })
            .collect();
        assert_eq!(majority_leaders.len(), 1);
        assert_ne!(majority_leaders[0], old_leader);

        cluster.heal();
        cluster.run_ticks(5);

        assert_eq!(cluster.leader_ids(), vec![majority_leaders[0]]);
    }

    #[test]
    fn prevote_does_not_increment_isolated_follower_term() {
        let mut cluster = Cluster::new(vec![1, 2, 3]);
        let leader = cluster.run_until_leader(20).expect("leader elected");
        let follower = cluster
            .node_ids()
            .find(|node_id| *node_id != leader)
            .expect("follower exists");
        let term_before = cluster.node(leader).expect("leader exists").current_term();

        cluster.isolate(follower);
        cluster.run_ticks(20);

        assert_eq!(
            cluster
                .node(follower)
                .expect("follower exists")
                .current_term(),
            term_before
        );

        cluster.heal();
        cluster.run_ticks(3);

        assert_eq!(
            cluster.node(leader).expect("leader exists").role(),
            Role::Leader
        );
        assert_eq!(
            cluster.node(leader).expect("leader exists").current_term(),
            term_before
        );
    }
}
