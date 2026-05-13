#![forbid(unsafe_code)]

use raft_core::{
    Action, Config, EntryKind, LogEntry, Message, Node, NodeId, ProposalResult, Role, Term,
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

#[derive(Clone, Debug)]
pub struct Cluster {
    nodes: BTreeMap<NodeId, Node>,
    queue: VecDeque<Envelope>,
    blocked: BTreeSet<(NodeId, NodeId)>,
    applied: BTreeMap<NodeId, Vec<LogEntry>>,
    notifications: Vec<ProposalNotification>,
    observed_terms: BTreeMap<NodeId, Term>,
}

impl Cluster {
    pub fn new(voters: Vec<NodeId>) -> Self {
        let mut nodes = BTreeMap::new();
        for id in &voters {
            nodes.insert(*id, Node::new(Config::new(*id, voters.clone())));
        }

        let mut cluster = Self {
            nodes,
            queue: VecDeque::new(),
            blocked: BTreeSet::new(),
            applied: BTreeMap::new(),
            notifications: Vec::new(),
            observed_terms: BTreeMap::new(),
        };
        cluster.record_observed_terms();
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
                EntryKind::Noop => None,
            })
            .collect()
    }

    pub fn notifications(&self) -> &[ProposalNotification] {
        &self.notifications
    }

    pub fn tick_all(&mut self) {
        let ids: Vec<NodeId> = self.node_ids().collect();
        for id in ids {
            let actions = self.nodes.get_mut(&id).expect("node exists").tick();
            self.record_observed_terms();
            self.dispatch_actions(id, actions);
        }
    }

    pub fn deliver_one(&mut self) -> bool {
        let Some(envelope) = self.queue.pop_front() else {
            return false;
        };

        if self.is_blocked(envelope.from, envelope.to) {
            return true;
        }

        let Some(node) = self.nodes.get_mut(&envelope.to) else {
            return true;
        };
        let actions = node.step(envelope.msg);
        self.record_observed_terms();
        self.dispatch_actions(envelope.to, actions);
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

    pub fn propose(&mut self, data: Vec<u8>, proposal_id: u64) -> Option<ProposalResult> {
        let leader = self.stable_leader()?;
        self.propose_to(leader, data, proposal_id)
    }

    pub fn propose_to(
        &mut self,
        node_id: NodeId,
        data: Vec<u8>,
        proposal_id: u64,
    ) -> Option<ProposalResult> {
        let node = self.nodes.get_mut(&node_id)?;
        let actions = node.step(Message::Propose {
            id: proposal_id,
            data,
        });
        self.record_observed_terms();
        self.dispatch_actions(node_id, actions);
        self.deliver_all();
        self.notifications
            .iter()
            .rev()
            .find(|notification| notification.proposal_id == proposal_id)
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

    pub fn partition(&mut self, left: &[NodeId], right: &[NodeId]) {
        for from in left {
            for to in right {
                self.blocked.insert((*from, *to));
                self.blocked.insert((*to, *from));
            }
        }
    }

    pub fn isolate(&mut self, node_id: NodeId) {
        let others: Vec<NodeId> = self.node_ids().filter(|id| *id != node_id).collect();
        self.partition(&[node_id], &others);
    }

    pub fn heal(&mut self) {
        self.blocked.clear();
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
        let mut expected_committed_log = None::<Vec<LogEntry>>;

        for (node_id, node) in &self.nodes {
            let committed_log = committed_log_for(node);

            if let Some(expected) = &expected_committed_log {
                assert_eq!(
                    &committed_log, expected,
                    "node {node_id} committed log does not match the cluster"
                );
            } else {
                expected_committed_log = Some(committed_log);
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
                Action::PersistHardState { .. }
                | Action::AppendLog { .. }
                | Action::TruncateLog { .. }
                | Action::ResetElectionTimer { .. } => {}
            }
        }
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

fn committed_log_for(node: &Node) -> Vec<LogEntry> {
    node.log()
        .iter()
        .filter(|entry| entry.index <= node.commit_index())
        .cloned()
        .collect()
}

fn assert_log_matching_between(
    left_node_id: NodeId,
    left_node: &Node,
    right_node_id: NodeId,
    right_node: &Node,
) {
    for left_entry in left_node.log() {
        let matching_right_entry = right_node
            .log()
            .iter()
            .find(|right_entry| right_entry.index == left_entry.index);

        let Some(right_entry) = matching_right_entry else {
            continue;
        };

        if left_entry.term != right_entry.term {
            continue;
        }

        let left_prefix = log_prefix_through(left_node, left_entry.index);
        let right_prefix = log_prefix_through(right_node, right_entry.index);

        assert_eq!(
            left_prefix, right_prefix,
            "nodes {left_node_id} and {right_node_id} violate log matching at index {} term {}",
            left_entry.index, left_entry.term
        );
    }
}

fn log_prefix_through(node: &Node, last_index: u64) -> Vec<LogEntry> {
    node.log()
        .iter()
        .filter(|entry| entry.index <= last_index)
        .cloned()
        .collect()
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
