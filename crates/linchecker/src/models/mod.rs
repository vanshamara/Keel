pub mod kv;
pub mod register;

pub use kv::{KvInput, KvModel, KvOutput};
pub use register::{Register, RegisterInput};

pub trait Model {
    type State: Clone + Eq;
    type Input: Clone;
    type Output: Clone + Eq;

    fn initial_state(&self) -> Self::State;
    fn step(&self, state: &Self::State, input: &Self::Input) -> (Self::State, Self::Output);
}
