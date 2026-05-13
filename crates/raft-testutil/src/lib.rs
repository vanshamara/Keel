#![forbid(unsafe_code)]

use raft_core::{Action, Config, EntryKind, LogEntry, Message, Node, NodeId, ProposalResult, Role};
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
}

impl Cluster {
    pub fn new(voters: Vec<NodeId>) -> Self {
        let mut nodes = BTreeMap::new();
        for id in &voters {
            nodes.insert(*id, Node::new(Config::new(*id, voters.clone())));
        }

        Self {
            nodes,
            queue: VecDeque::new(),
            blocked: BTreeSet::new(),
            applied: BTreeMap::new(),
            notifications: Vec::new(),
        }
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
        self.dispatch_actions(node_id, actions);
        self.deliver_all();
        self.notifications
            .iter()
            .rev()
            .find(|notification| notification.proposal_id == proposal_id)
            .map(|notification| notification.result.clone())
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
