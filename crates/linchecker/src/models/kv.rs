use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::composition::KeyedInput;
use crate::models::Model;

#[derive(Clone, Debug, Default)]
pub struct KvModel;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum KvInput {
    Get {
        key: String,
    },
    Put {
        key: String,
        value: Vec<u8>,
    },
    Delete {
        key: String,
    },
    CompareAndSwap {
        key: String,
        expected: Option<Vec<u8>>,
        value: Vec<u8>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum KvOutput {
    Value {
        value: Option<Vec<u8>>,
    },
    PreviousValue {
        previous: Option<Vec<u8>>,
    },
    CompareAndSwap {
        applied: bool,
        previous: Option<Vec<u8>>,
    },
}

impl Model for KvModel {
    type State = BTreeMap<String, Vec<u8>>;
    type Input = KvInput;
    type Output = KvOutput;

    fn initial_state(&self) -> Self::State {
        BTreeMap::new()
    }

    fn step(&self, state: &Self::State, input: &Self::Input) -> (Self::State, Self::Output) {
        let mut next_state = state.clone();

        match input {
            KvInput::Get { key } => {
                let value = next_state.get(key).cloned();
                (next_state, KvOutput::Value { value })
            }
            KvInput::Put { key, value } => {
                let previous = next_state.insert(key.clone(), value.clone());
                (next_state, KvOutput::PreviousValue { previous })
            }
            KvInput::Delete { key } => {
                let previous = next_state.remove(key);
                (next_state, KvOutput::PreviousValue { previous })
            }
            KvInput::CompareAndSwap {
                key,
                expected,
                value,
            } => {
                let previous = next_state.get(key).cloned();
                let applied = previous == *expected;
                if applied {
                    next_state.insert(key.clone(), value.clone());
                }

                (next_state, KvOutput::CompareAndSwap { applied, previous })
            }
        }
    }
}

impl KeyedInput for KvInput {
    fn key(&self) -> &str {
        match self {
            KvInput::Get { key }
            | KvInput::Put { key, .. }
            | KvInput::Delete { key }
            | KvInput::CompareAndSwap { key, .. } => key,
        }
    }
}
