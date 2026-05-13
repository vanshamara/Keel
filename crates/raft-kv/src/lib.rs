#![forbid(unsafe_code)]

use std::collections::BTreeMap;

pub type ClientId = u64;
pub type Sequence = u64;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KvCommand {
    pub client_id: ClientId,
    pub sequence: Sequence,
    pub op: KvOp,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KvOp {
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KvResult {
    Value(Option<Vec<u8>>),
    PreviousValue(Option<Vec<u8>>),
    CompareAndSwap {
        applied: bool,
        previous: Option<Vec<u8>>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KvError {
    StaleSequence {
        client_id: ClientId,
        sequence: Sequence,
        last_sequence: Sequence,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct DedupRecord {
    sequence: Sequence,
    result: KvResult,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct KvStateMachine {
    values: BTreeMap<String, Vec<u8>>,
    dedup: BTreeMap<ClientId, DedupRecord>,
}

impl KvStateMachine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &str) -> Option<&[u8]> {
        self.values.get(key).map(Vec::as_slice)
    }

    pub fn apply(&mut self, command: KvCommand) -> Result<KvResult, KvError> {
        if let Some(record) = self.dedup.get(&command.client_id) {
            if command.sequence == record.sequence {
                return Ok(record.result.clone());
            }
            if command.sequence < record.sequence {
                return Err(KvError::StaleSequence {
                    client_id: command.client_id,
                    sequence: command.sequence,
                    last_sequence: record.sequence,
                });
            }
        }

        let result = match command.op {
            KvOp::Get { key } => KvResult::Value(self.values.get(&key).cloned()),
            KvOp::Put { key, value } => KvResult::PreviousValue(self.values.insert(key, value)),
            KvOp::Delete { key } => KvResult::PreviousValue(self.values.remove(&key)),
            KvOp::CompareAndSwap {
                key,
                expected,
                value,
            } => {
                let previous = self.values.get(&key).cloned();
                let applied = previous == expected;
                if applied {
                    self.values.insert(key, value);
                }
                KvResult::CompareAndSwap { applied, previous }
            }
        };

        self.dedup.insert(
            command.client_id,
            DedupRecord {
                sequence: command.sequence,
                result: result.clone(),
            },
        );
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_command_returns_cached_result_without_reapplying() {
        let mut kv = KvStateMachine::new();
        let command = KvCommand {
            client_id: 7,
            sequence: 1,
            op: KvOp::Put {
                key: "k".to_owned(),
                value: b"v1".to_vec(),
            },
        };

        let first = kv.apply(command.clone());
        let second = kv.apply(command);

        assert_eq!(first, Ok(KvResult::PreviousValue(None)));
        assert_eq!(second, Ok(KvResult::PreviousValue(None)));
        assert_eq!(kv.get("k"), Some(&b"v1"[..]));
    }

    #[test]
    fn compare_and_swap_is_single_key_and_exact_match() {
        let mut kv = KvStateMachine::new();
        kv.apply(KvCommand {
            client_id: 1,
            sequence: 1,
            op: KvOp::Put {
                key: "k".to_owned(),
                value: b"old".to_vec(),
            },
        })
        .expect("put succeeds");

        let result = kv.apply(KvCommand {
            client_id: 1,
            sequence: 2,
            op: KvOp::CompareAndSwap {
                key: "k".to_owned(),
                expected: Some(b"old".to_vec()),
                value: b"new".to_vec(),
            },
        });

        assert_eq!(
            result,
            Ok(KvResult::CompareAndSwap {
                applied: true,
                previous: Some(b"old".to_vec())
            })
        );
        assert_eq!(kv.get("k"), Some(&b"new"[..]));
    }
}
