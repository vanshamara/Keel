#![forbid(unsafe_code)]

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Operation<I, O> {
    pub id: u64,
    pub client_id: u64,
    pub call_ts: u64,
    pub return_ts: u64,
    pub input: I,
    pub output: O,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Verdict {
    Linearizable,
    NotLinearizable,
}

pub trait Model {
    type State: Clone + Eq;
    type Input: Clone;
    type Output: Clone + Eq;

    fn initial_state(&self) -> Self::State;
    fn step(&self, state: &Self::State, input: &Self::Input) -> (Self::State, Self::Output);
}

pub fn brute_force_check<M>(model: &M, history: &[Operation<M::Input, M::Output>]) -> Verdict
where
    M: Model,
{
    let mut used = vec![false; history.len()];
    if search(model, history, &mut used, &model.initial_state(), 0) {
        Verdict::Linearizable
    } else {
        Verdict::NotLinearizable
    }
}

fn search<M>(
    model: &M,
    history: &[Operation<M::Input, M::Output>],
    used: &mut [bool],
    state: &M::State,
    depth: usize,
) -> bool
where
    M: Model,
{
    if depth == history.len() {
        return true;
    }

    for (index, operation) in history.iter().enumerate() {
        if used[index] || !predecessors_used(history, used, index) {
            continue;
        }

        let (next_state, output) = model.step(state, &operation.input);
        if output != operation.output {
            continue;
        }

        used[index] = true;
        if search(model, history, used, &next_state, depth + 1) {
            return true;
        }
        used[index] = false;
    }

    false
}

fn predecessors_used<I, O>(history: &[Operation<I, O>], used: &[bool], index: usize) -> bool {
    let operation = &history[index];
    history.iter().enumerate().all(|(other_index, other)| {
        used[other_index] || other.return_ts >= operation.call_ts || other_index == index
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug)]
    struct Register;

    impl Model for Register {
        type State = i32;
        type Input = RegisterInput;
        type Output = i32;

        fn initial_state(&self) -> Self::State {
            0
        }

        fn step(&self, state: &Self::State, input: &Self::Input) -> (Self::State, Self::Output) {
            match input {
                RegisterInput::Read => (*state, *state),
                RegisterInput::Write(value) => (*value, *value),
            }
        }
    }

    #[derive(Clone, Debug)]
    enum RegisterInput {
        Read,
        Write(i32),
    }

    #[test]
    fn brute_force_accepts_linearizable_history() {
        let history = vec![
            Operation {
                id: 1,
                client_id: 1,
                call_ts: 1,
                return_ts: 2,
                input: RegisterInput::Write(5),
                output: 5,
            },
            Operation {
                id: 2,
                client_id: 2,
                call_ts: 3,
                return_ts: 4,
                input: RegisterInput::Read,
                output: 5,
            },
        ];

        assert_eq!(
            brute_force_check(&Register, &history),
            Verdict::Linearizable
        );
    }

    #[test]
    fn brute_force_rejects_stale_read_after_completed_write() {
        let history = vec![
            Operation {
                id: 1,
                client_id: 1,
                call_ts: 1,
                return_ts: 2,
                input: RegisterInput::Write(5),
                output: 5,
            },
            Operation {
                id: 2,
                client_id: 2,
                call_ts: 3,
                return_ts: 4,
                input: RegisterInput::Read,
                output: 0,
            },
        ];

        assert_eq!(
            brute_force_check(&Register, &history),
            Verdict::NotLinearizable
        );
    }
}
