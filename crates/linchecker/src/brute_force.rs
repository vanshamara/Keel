use crate::history::{HistoryOperation, Operation, OperationStatus};
use crate::models::Model;
use crate::Verdict;

pub fn brute_force_check<M>(model: &M, history: &[Operation<M::Input, M::Output>]) -> Verdict
where
    M: Model,
{
    let history_operations: Vec<HistoryOperation<M::Input, M::Output>> = history
        .iter()
        .cloned()
        .map(HistoryOperation::from)
        .collect();

    brute_force_check_history(model, &history_operations)
}

pub fn brute_force_check_history<M>(
    model: &M,
    history: &[HistoryOperation<M::Input, M::Output>],
) -> Verdict
where
    M: Model,
{
    let mut used = vec![false; history.len()];
    if search(model, history, &mut used, &model.initial_state()) {
        Verdict::Linearizable
    } else {
        Verdict::NotLinearizable
    }
}

fn search<M>(
    model: &M,
    history: &[HistoryOperation<M::Input, M::Output>],
    used: &mut [bool],
    state: &M::State,
) -> bool
where
    M: Model,
{
    if all_returned_operations_used(history, used) {
        return true;
    }

    for (index, operation) in history.iter().enumerate() {
        if used[index] || !predecessors_used(history, used, index) {
            continue;
        }

        let (next_state, output) = model.step(state, &operation.input);
        if !output_matches(operation, &output) {
            continue;
        }

        used[index] = true;
        if search(model, history, used, &next_state) {
            return true;
        }
        used[index] = false;
    }

    false
}

fn all_returned_operations_used<I, O>(history: &[HistoryOperation<I, O>], used: &[bool]) -> bool {
    history
        .iter()
        .enumerate()
        .all(|(index, operation)| used[index] || !operation.is_returned())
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
    used: &[bool],
    index: usize,
) -> bool {
    let operation = &history[index];
    history.iter().enumerate().all(|(other_index, other)| {
        used[other_index]
            || other_index == index
            || other
                .returned_at()
                .map(|return_ts| return_ts >= operation.call_ts)
                .unwrap_or(true)
    })
}
