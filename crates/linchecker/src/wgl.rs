use std::collections::HashSet;
use std::hash::Hash;

use crate::history::HistoryOperation;
use crate::history::Operation;
use crate::history::OperationStatus;
use crate::models::Model;
use crate::Verdict;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WglError {
    HistoryTooLarge { operations: usize },
}

pub fn check_operations<M>(
    model: &M,
    history: &[Operation<M::Input, M::Output>],
) -> Result<Verdict, WglError>
where
    M: Model,
    M::State: Hash,
{
    let history_operations: Vec<HistoryOperation<M::Input, M::Output>> = history
        .iter()
        .cloned()
        .map(HistoryOperation::from)
        .collect();

    check(model, &history_operations)
}

pub fn check<M>(
    model: &M,
    history: &[HistoryOperation<M::Input, M::Output>],
) -> Result<Verdict, WglError>
where
    M: Model,
    M::State: Hash,
{
    if history.len() > u128::BITS as usize {
        return Err(WglError::HistoryTooLarge {
            operations: history.len(),
        });
    }

    let mut visited = HashSet::new();
    if search(model, history, 0, &model.initial_state(), &mut visited) {
        Ok(Verdict::Linearizable)
    } else {
        Ok(Verdict::NotLinearizable)
    }
}

fn search<M>(
    model: &M,
    history: &[HistoryOperation<M::Input, M::Output>],
    used_mask: u128,
    state: &M::State,
    visited: &mut HashSet<(M::State, u128)>,
) -> bool
where
    M: Model,
    M::State: Hash,
{
    if all_returned_operations_used(history, used_mask) {
        return true;
    }

    let memo_key = (state.clone(), used_mask);
    if !visited.insert(memo_key) {
        return false;
    }

    for (operation_index, operation) in history.iter().enumerate() {
        if operation_used(used_mask, operation_index)
            || !predecessors_used(history, used_mask, operation_index)
        {
            continue;
        }

        let (next_state, output) = model.step(state, &operation.input);
        if !output_matches(operation, &output) {
            continue;
        }

        let next_used_mask = used_mask | operation_bit(operation_index);
        if search(model, history, next_used_mask, &next_state, visited) {
            return true;
        }
    }

    false
}

fn all_returned_operations_used<I, O>(history: &[HistoryOperation<I, O>], used_mask: u128) -> bool {
    history
        .iter()
        .enumerate()
        .all(|(operation_index, operation)| {
            operation_used(used_mask, operation_index) || !operation.is_returned()
        })
}

fn output_matches<I, O>(operation: &HistoryOperation<I, O>, output: &O) -> bool
where
    O: Eq,
{
    match &operation.status {
        OperationStatus::Returned { output: expected } => expected == output,
        OperationStatus::Crashed => true,
    }
}

fn predecessors_used<I, O>(
    history: &[HistoryOperation<I, O>],
    used_mask: u128,
    operation_index: usize,
) -> bool {
    let operation = &history[operation_index];
    history.iter().enumerate().all(|(other_index, other)| {
        operation_used(used_mask, other_index)
            || other_index == operation_index
            || other
                .returned_at()
                .map(|return_ts| return_ts >= operation.call_ts)
                .unwrap_or(true)
    })
}

fn operation_used(used_mask: u128, operation_index: usize) -> bool {
    used_mask & operation_bit(operation_index) != 0
}

fn operation_bit(operation_index: usize) -> u128 {
    1_u128 << operation_index
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::brute_force::brute_force_check_history;
    use crate::models::Register;
    use crate::models::RegisterInput;

    #[test]
    fn wgl_matches_brute_force_for_linearizable_register_history() {
        let history = vec![
            HistoryOperation::returned(1, 1, 1, 4, RegisterInput::Write { value: 1 }, 1),
            HistoryOperation::returned(2, 2, 2, 3, RegisterInput::Read, 0),
            HistoryOperation::returned(3, 3, 5, 6, RegisterInput::Read, 1),
        ];

        assert_eq!(
            check(&Register, &history).expect("wgl should check history"),
            brute_force_check_history(&Register, &history)
        );
    }

    #[test]
    fn wgl_matches_brute_force_for_stale_register_history() {
        let history = vec![
            HistoryOperation::returned(1, 1, 1, 2, RegisterInput::Write { value: 1 }, 1),
            HistoryOperation::returned(2, 2, 3, 4, RegisterInput::Read, 0),
        ];

        assert_eq!(
            check(&Register, &history).expect("wgl should check history"),
            brute_force_check_history(&Register, &history)
        );
    }

    #[test]
    fn wgl_matches_brute_force_with_crashed_operations() {
        let history = vec![
            HistoryOperation::crashed(1, 1, 1, RegisterInput::Write { value: 5 }),
            HistoryOperation::returned(2, 2, 3, 4, RegisterInput::Read, 5),
        ];

        assert_eq!(
            check(&Register, &history).expect("wgl should check history"),
            brute_force_check_history(&Register, &history)
        );
    }

    #[test]
    fn wgl_rejects_histories_larger_than_mask_capacity() {
        let history: Vec<HistoryOperation<RegisterInput, i32>> = (0..=u128::BITS)
            .map(|operation_id| {
                HistoryOperation::returned(
                    u64::from(operation_id),
                    1,
                    u64::from(operation_id) * 2,
                    u64::from(operation_id) * 2 + 1,
                    RegisterInput::Read,
                    0,
                )
            })
            .collect();

        assert_eq!(
            check(&Register, &history),
            Err(WglError::HistoryTooLarge {
                operations: u128::BITS as usize + 1
            })
        );
    }
}
