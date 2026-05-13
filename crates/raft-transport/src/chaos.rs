use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::Duration;

use raft_core::NodeId;

use crate::PeerEnvelope;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChaosDecision {
    Deliver,
    Drop,
    DeliverAfter { delay: Duration },
}

/// Application-level chaos policy applied to outbound peer envelopes.
///
/// Implementations classify each envelope into one of three outcomes: deliver
/// immediately, drop, or deliver after a delay. The trait deliberately stays
/// synchronous and stateless from the caller's perspective; built-in policies
/// like `PartitionPolicy` use interior mutability for runtime reconfiguration.
pub trait ChaosPolicy: Send + Sync + 'static {
    fn decide(&self, envelope: &PeerEnvelope) -> ChaosDecision;
}

/// No-op policy that always delivers every envelope immediately.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoChaos;

impl ChaosPolicy for NoChaos {
    fn decide(&self, _envelope: &PeerEnvelope) -> ChaosDecision {
        ChaosDecision::Deliver
    }
}

/// Drop every envelope that crosses a configured network partition.
///
/// The partition has two sides; any envelope whose `from` node is on one side
/// and `to` node is on the other (in either direction) is dropped. Nodes that
/// belong to neither side are unaffected, so this also models single-node
/// isolation by putting the isolated node in `side_a` and leaving `side_b`
/// empty (use `isolate` for the standard form).
pub struct PartitionPolicy {
    partition_state: Mutex<PartitionState>,
}

#[derive(Clone, Debug, Default)]
struct PartitionState {
    side_a: BTreeSet<NodeId>,
    side_b: BTreeSet<NodeId>,
}

impl PartitionPolicy {
    pub fn new() -> Self {
        Self {
            partition_state: Mutex::new(PartitionState::default()),
        }
    }

    pub fn partition(
        &self,
        side_a: impl IntoIterator<Item = NodeId>,
        side_b: impl IntoIterator<Item = NodeId>,
    ) {
        let mut state = self
            .partition_state
            .lock()
            .expect("partition mutex poisoned");
        state.side_a = side_a.into_iter().collect();
        state.side_b = side_b.into_iter().collect();
    }

    pub fn isolate(&self, node_id: NodeId, other_node_ids: impl IntoIterator<Item = NodeId>) {
        let mut state = self
            .partition_state
            .lock()
            .expect("partition mutex poisoned");
        state.side_a = BTreeSet::from([node_id]);
        state.side_b = other_node_ids
            .into_iter()
            .filter(|candidate_id| *candidate_id != node_id)
            .collect();
    }

    pub fn heal(&self) {
        let mut state = self
            .partition_state
            .lock()
            .expect("partition mutex poisoned");
        state.side_a.clear();
        state.side_b.clear();
    }
}

impl Default for PartitionPolicy {
    fn default() -> Self {
        Self::new()
    }
}

impl ChaosPolicy for PartitionPolicy {
    fn decide(&self, envelope: &PeerEnvelope) -> ChaosDecision {
        let state = self
            .partition_state
            .lock()
            .expect("partition mutex poisoned");

        let from_in_a = state.side_a.contains(&envelope.from);
        let to_in_b = state.side_b.contains(&envelope.to);
        let from_in_b = state.side_b.contains(&envelope.from);
        let to_in_a = state.side_a.contains(&envelope.to);

        if (from_in_a && to_in_b) || (from_in_b && to_in_a) {
            ChaosDecision::Drop
        } else {
            ChaosDecision::Deliver
        }
    }
}

/// Deliver every envelope after a fixed delay.
///
/// Combined with the chaos pump, multiple in-flight delays naturally yield
/// reordering: an envelope scheduled for `T+50ms` can land after one
/// scheduled for `T+30ms` regardless of dispatch order.
pub struct FixedDelay {
    delay: Duration,
}

impl FixedDelay {
    pub fn new(delay: Duration) -> Self {
        Self { delay }
    }
}

impl ChaosPolicy for FixedDelay {
    fn decide(&self, _envelope: &PeerEnvelope) -> ChaosDecision {
        ChaosDecision::DeliverAfter { delay: self.delay }
    }
}

/// Chain a drop-policy with a delay-policy: if the first says drop, the
/// envelope is dropped; otherwise the second policy decides the timing.
///
/// Useful for combinations like "drop cross-partition messages, otherwise
/// add 50ms of latency to everything else".
pub struct ChainedPolicy<DropPolicy, DelayPolicy> {
    drop_policy: DropPolicy,
    delay_policy: DelayPolicy,
}

impl<DropPolicy, DelayPolicy> ChainedPolicy<DropPolicy, DelayPolicy> {
    pub fn new(drop_policy: DropPolicy, delay_policy: DelayPolicy) -> Self {
        Self {
            drop_policy,
            delay_policy,
        }
    }
}

impl<DropPolicy, DelayPolicy> ChaosPolicy for ChainedPolicy<DropPolicy, DelayPolicy>
where
    DropPolicy: ChaosPolicy,
    DelayPolicy: ChaosPolicy,
{
    fn decide(&self, envelope: &PeerEnvelope) -> ChaosDecision {
        match self.drop_policy.decide(envelope) {
            ChaosDecision::Drop => ChaosDecision::Drop,
            ChaosDecision::Deliver => self.delay_policy.decide(envelope),
            ChaosDecision::DeliverAfter { delay } => ChaosDecision::DeliverAfter { delay },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::Message;

    fn make_envelope(from: NodeId, to: NodeId) -> PeerEnvelope {
        PeerEnvelope {
            from,
            to,
            message: Message::RequestVote {
                from,
                term: 1,
                last_log_index: 0,
                last_log_term: 0,
                pre_vote: false,
            },
        }
    }

    #[test]
    fn no_chaos_always_delivers_envelopes_immediately() {
        let policy = NoChaos;

        for (from_node_id, to_node_id) in [(1, 2), (3, 1), (2, 4), (4, 4)] {
            let envelope = make_envelope(from_node_id, to_node_id);
            assert_eq!(policy.decide(&envelope), ChaosDecision::Deliver);
        }
    }

    #[test]
    fn partition_policy_drops_envelopes_that_cross_the_split() {
        let policy = PartitionPolicy::new();
        policy.partition([1u64, 2], [3, 4, 5]);

        assert_eq!(policy.decide(&make_envelope(1, 3)), ChaosDecision::Drop);
        assert_eq!(policy.decide(&make_envelope(2, 5)), ChaosDecision::Drop);
        assert_eq!(policy.decide(&make_envelope(4, 1)), ChaosDecision::Drop);
        assert_eq!(policy.decide(&make_envelope(5, 2)), ChaosDecision::Drop);
    }

    #[test]
    fn partition_policy_delivers_envelopes_within_the_same_side() {
        let policy = PartitionPolicy::new();
        policy.partition([1u64, 2], [3, 4, 5]);

        assert_eq!(policy.decide(&make_envelope(1, 2)), ChaosDecision::Deliver);
        assert_eq!(policy.decide(&make_envelope(3, 4)), ChaosDecision::Deliver);
        assert_eq!(policy.decide(&make_envelope(4, 5)), ChaosDecision::Deliver);
    }

    #[test]
    fn partition_policy_delivers_envelopes_unrelated_to_partition_when_endpoints_are_outside_both_sides(
    ) {
        let policy = PartitionPolicy::new();
        policy.partition([1u64, 2], [3, 4]);

        assert_eq!(policy.decide(&make_envelope(9, 10)), ChaosDecision::Deliver);
        assert_eq!(policy.decide(&make_envelope(9, 1)), ChaosDecision::Deliver);
    }

    #[test]
    fn isolate_drops_envelopes_to_and_from_the_isolated_node() {
        let policy = PartitionPolicy::new();
        policy.isolate(3, [1u64, 2, 3, 4, 5]);

        assert_eq!(policy.decide(&make_envelope(3, 1)), ChaosDecision::Drop);
        assert_eq!(policy.decide(&make_envelope(1, 3)), ChaosDecision::Drop);
        assert_eq!(policy.decide(&make_envelope(3, 5)), ChaosDecision::Drop);
        assert_eq!(policy.decide(&make_envelope(5, 3)), ChaosDecision::Drop);
    }

    #[test]
    fn isolate_continues_to_deliver_envelopes_between_non_isolated_nodes() {
        let policy = PartitionPolicy::new();
        policy.isolate(3, [1u64, 2, 3, 4, 5]);

        assert_eq!(policy.decide(&make_envelope(1, 2)), ChaosDecision::Deliver);
        assert_eq!(policy.decide(&make_envelope(4, 5)), ChaosDecision::Deliver);
        assert_eq!(policy.decide(&make_envelope(2, 4)), ChaosDecision::Deliver);
    }

    #[test]
    fn heal_clears_the_partition() {
        let policy = PartitionPolicy::new();
        policy.partition([1u64, 2], [3, 4]);
        policy.heal();

        assert_eq!(policy.decide(&make_envelope(1, 3)), ChaosDecision::Deliver);
        assert_eq!(policy.decide(&make_envelope(4, 2)), ChaosDecision::Deliver);
    }

    #[test]
    fn partition_policy_can_be_reconfigured_at_runtime() {
        let policy = PartitionPolicy::new();
        policy.partition([1u64], [2]);

        assert_eq!(policy.decide(&make_envelope(1, 2)), ChaosDecision::Drop);

        policy.partition([2u64], [3]);

        assert_eq!(policy.decide(&make_envelope(1, 2)), ChaosDecision::Deliver);
        assert_eq!(policy.decide(&make_envelope(2, 3)), ChaosDecision::Drop);
    }

    #[test]
    fn fixed_delay_policy_schedules_every_envelope_with_the_configured_delay() {
        let chosen_delay = Duration::from_millis(75);
        let policy = FixedDelay::new(chosen_delay);

        for (from_node_id, to_node_id) in [(1u64, 2), (5, 6), (2, 2)] {
            let envelope = make_envelope(from_node_id, to_node_id);
            assert_eq!(
                policy.decide(&envelope),
                ChaosDecision::DeliverAfter {
                    delay: chosen_delay
                }
            );
        }
    }

    #[test]
    fn chained_policy_drops_when_the_drop_policy_says_drop() {
        let partition = PartitionPolicy::new();
        partition.partition([1u64], [2]);

        let chained = ChainedPolicy::new(partition, FixedDelay::new(Duration::from_millis(20)));

        assert_eq!(chained.decide(&make_envelope(1, 2)), ChaosDecision::Drop);
    }

    #[test]
    fn chained_policy_falls_through_to_delay_policy_when_drop_policy_delivers() {
        let chained = ChainedPolicy::new(NoChaos, FixedDelay::new(Duration::from_millis(20)));

        assert_eq!(
            chained.decide(&make_envelope(1, 2)),
            ChaosDecision::DeliverAfter {
                delay: Duration::from_millis(20)
            }
        );
    }
}
