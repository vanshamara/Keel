use serde::{Deserialize, Serialize};

use crate::models::Model;

#[derive(Clone, Debug)]
pub struct Register;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum RegisterInput {
    Read,
    Write { value: i32 },
}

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
            RegisterInput::Write { value } => (*value, *value),
        }
    }
}
