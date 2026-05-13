#![forbid(unsafe_code)]

use raft_core::{EntryKind, LogEntry, LogIndex, Snapshot};
use std::collections::BTreeMap;

pub mod server;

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
pub enum KvRecoveryError {
    Snapshot {
        error: KvSnapshotError,
    },
    Codec {
        log_index: LogIndex,
        error: KvCodecError,
    },
    Apply {
        log_index: LogIndex,
        error: KvError,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KvCodecError {
    TooShort,
    BadMagic,
    UnknownOperation(u8),
    UnknownOption(u8),
    LengthOverflow,
    InvalidUtf8,
    TrailingBytes,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KvSnapshotError {
    TooShort,
    BadMagic,
    UnknownResult(u8),
    UnknownOption(u8),
    UnknownBool(u8),
    LengthOverflow,
    InvalidUtf8,
    TrailingBytes,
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

    pub fn recover_from_committed_log(
        log: &[LogEntry],
        commit_index: LogIndex,
    ) -> Result<Self, KvRecoveryError> {
        Self::recover_from_snapshot_and_committed_log(None, log, commit_index)
    }

    pub fn recover_from_snapshot_and_committed_log(
        snapshot: Option<&Snapshot>,
        log: &[LogEntry],
        commit_index: LogIndex,
    ) -> Result<Self, KvRecoveryError> {
        let mut state_machine = match snapshot {
            Some(snapshot) => Self::restore_snapshot(&snapshot.data)
                .map_err(|error| KvRecoveryError::Snapshot { error })?,
            None => Self::new(),
        };

        state_machine.replay_committed_log(log, commit_index)?;

        Ok(state_machine)
    }

    pub fn replay_committed_log(
        &mut self,
        log: &[LogEntry],
        commit_index: LogIndex,
    ) -> Result<(), KvRecoveryError> {
        for entry in log.iter().filter(|entry| entry.index <= commit_index) {
            let EntryKind::Command(data) = &entry.kind else {
                continue;
            };
            let command = decode_command(data).map_err(|error| KvRecoveryError::Codec {
                log_index: entry.index,
                error,
            })?;

            self.apply(command)
                .map_err(|error| KvRecoveryError::Apply {
                    log_index: entry.index,
                    error,
                })?;
        }

        Ok(())
    }

    pub fn snapshot(&self) -> Vec<u8> {
        let mut output = Vec::new();

        output.extend_from_slice(b"KVS1");
        write_u64(&mut output, self.values.len() as u64);
        for (key, value) in &self.values {
            write_string(&mut output, key);
            write_bytes(&mut output, value);
        }

        write_u64(&mut output, self.dedup.len() as u64);
        for (client_id, record) in &self.dedup {
            write_u64(&mut output, *client_id);
            write_u64(&mut output, record.sequence);
            write_result(&mut output, &record.result);
        }

        output
    }

    pub fn restore_snapshot(input: &[u8]) -> Result<Self, KvSnapshotError> {
        let mut reader = SnapshotReader::new(input);

        reader.expect_magic()?;

        let value_count = reader.read_len()?;
        let mut values = BTreeMap::new();
        for _ in 0..value_count {
            let key = reader.read_string()?;
            let value = reader.read_bytes()?;
            values.insert(key, value);
        }

        let dedup_count = reader.read_len()?;
        let mut dedup = BTreeMap::new();
        for _ in 0..dedup_count {
            let client_id = reader.read_u64()?;
            let sequence = reader.read_u64()?;
            let result = reader.read_result()?;
            dedup.insert(client_id, DedupRecord { sequence, result });
        }

        reader.expect_end()?;

        Ok(Self { values, dedup })
    }
}

pub fn encode_command(command: &KvCommand) -> Vec<u8> {
    let mut output = Vec::new();

    output.extend_from_slice(b"KV01");
    write_u64(&mut output, command.client_id);
    write_u64(&mut output, command.sequence);

    match &command.op {
        KvOp::Get { key } => {
            output.push(1);
            write_string(&mut output, key);
        }
        KvOp::Put { key, value } => {
            output.push(2);
            write_string(&mut output, key);
            write_bytes(&mut output, value);
        }
        KvOp::Delete { key } => {
            output.push(3);
            write_string(&mut output, key);
        }
        KvOp::CompareAndSwap {
            key,
            expected,
            value,
        } => {
            output.push(4);
            write_string(&mut output, key);
            write_optional_bytes(&mut output, expected);
            write_bytes(&mut output, value);
        }
    }

    output
}

pub fn decode_command(input: &[u8]) -> Result<KvCommand, KvCodecError> {
    let mut reader = CommandReader::new(input);

    reader.expect_magic()?;
    let client_id = reader.read_u64()?;
    let sequence = reader.read_u64()?;
    let operation_tag = reader.read_u8()?;

    let op = match operation_tag {
        1 => KvOp::Get {
            key: reader.read_string()?,
        },
        2 => KvOp::Put {
            key: reader.read_string()?,
            value: reader.read_bytes()?,
        },
        3 => KvOp::Delete {
            key: reader.read_string()?,
        },
        4 => KvOp::CompareAndSwap {
            key: reader.read_string()?,
            expected: reader.read_optional_bytes()?,
            value: reader.read_bytes()?,
        },
        unknown_operation => return Err(KvCodecError::UnknownOperation(unknown_operation)),
    };

    reader.expect_end()?;

    Ok(KvCommand {
        client_id,
        sequence,
        op,
    })
}

fn write_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_be_bytes());
}

fn write_string(output: &mut Vec<u8>, value: &str) {
    write_bytes(output, value.as_bytes());
}

fn write_bytes(output: &mut Vec<u8>, value: &[u8]) {
    write_u64(output, value.len() as u64);
    output.extend_from_slice(value);
}

fn write_optional_bytes(output: &mut Vec<u8>, value: &Option<Vec<u8>>) {
    match value {
        Some(bytes) => {
            output.push(1);
            write_bytes(output, bytes);
        }
        None => {
            output.push(0);
        }
    }
}

fn write_result(output: &mut Vec<u8>, result: &KvResult) {
    match result {
        KvResult::Value(value) => {
            output.push(1);
            write_optional_bytes(output, value);
        }
        KvResult::PreviousValue(value) => {
            output.push(2);
            write_optional_bytes(output, value);
        }
        KvResult::CompareAndSwap { applied, previous } => {
            output.push(3);
            write_bool(output, *applied);
            write_optional_bytes(output, previous);
        }
    }
}

fn write_bool(output: &mut Vec<u8>, value: bool) {
    output.push(u8::from(value));
}

#[derive(Clone, Debug)]
struct CommandReader<'a> {
    input: &'a [u8],
    offset: usize,
}

impl<'a> CommandReader<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self { input, offset: 0 }
    }

    fn expect_magic(&mut self) -> Result<(), KvCodecError> {
        let magic = self.read_exact(4)?;

        if magic == b"KV01" {
            Ok(())
        } else {
            Err(KvCodecError::BadMagic)
        }
    }

    fn expect_end(&self) -> Result<(), KvCodecError> {
        if self.offset == self.input.len() {
            Ok(())
        } else {
            Err(KvCodecError::TrailingBytes)
        }
    }

    fn read_u8(&mut self) -> Result<u8, KvCodecError> {
        let bytes = self.read_exact(1)?;

        Ok(bytes[0])
    }

    fn read_u64(&mut self) -> Result<u64, KvCodecError> {
        let bytes = self.read_exact(8)?;
        let mut value = [0u8; 8];
        value.copy_from_slice(bytes);

        Ok(u64::from_be_bytes(value))
    }

    fn read_string(&mut self) -> Result<String, KvCodecError> {
        let bytes = self.read_bytes()?;

        String::from_utf8(bytes).map_err(|_| KvCodecError::InvalidUtf8)
    }

    fn read_optional_bytes(&mut self) -> Result<Option<Vec<u8>>, KvCodecError> {
        let option_tag = self.read_u8()?;

        match option_tag {
            0 => Ok(None),
            1 => Ok(Some(self.read_bytes()?)),
            unknown_option => Err(KvCodecError::UnknownOption(unknown_option)),
        }
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>, KvCodecError> {
        let length = self.read_u64()?;
        let length = usize::try_from(length).map_err(|_| KvCodecError::LengthOverflow)?;
        let bytes = self.read_exact(length)?;

        Ok(bytes.to_vec())
    }

    fn read_exact(&mut self, length: usize) -> Result<&'a [u8], KvCodecError> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or(KvCodecError::LengthOverflow)?;

        if end > self.input.len() {
            return Err(KvCodecError::TooShort);
        }

        let bytes = &self.input[self.offset..end];
        self.offset = end;

        Ok(bytes)
    }
}

#[derive(Clone, Debug)]
struct SnapshotReader<'a> {
    input: &'a [u8],
    offset: usize,
}

impl<'a> SnapshotReader<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self { input, offset: 0 }
    }

    fn expect_magic(&mut self) -> Result<(), KvSnapshotError> {
        let magic = self.read_exact(4)?;

        if magic == b"KVS1" {
            Ok(())
        } else {
            Err(KvSnapshotError::BadMagic)
        }
    }

    fn expect_end(&self) -> Result<(), KvSnapshotError> {
        if self.offset == self.input.len() {
            Ok(())
        } else {
            Err(KvSnapshotError::TrailingBytes)
        }
    }

    fn read_result(&mut self) -> Result<KvResult, KvSnapshotError> {
        let result_tag = self.read_u8()?;

        match result_tag {
            1 => Ok(KvResult::Value(self.read_optional_bytes()?)),
            2 => Ok(KvResult::PreviousValue(self.read_optional_bytes()?)),
            3 => Ok(KvResult::CompareAndSwap {
                applied: self.read_bool()?,
                previous: self.read_optional_bytes()?,
            }),
            unknown => Err(KvSnapshotError::UnknownResult(unknown)),
        }
    }

    fn read_bool(&mut self) -> Result<bool, KvSnapshotError> {
        let tag = self.read_u8()?;

        match tag {
            0 => Ok(false),
            1 => Ok(true),
            unknown => Err(KvSnapshotError::UnknownBool(unknown)),
        }
    }

    fn read_u8(&mut self) -> Result<u8, KvSnapshotError> {
        let bytes = self.read_exact(1)?;

        Ok(bytes[0])
    }

    fn read_u64(&mut self) -> Result<u64, KvSnapshotError> {
        let bytes = self.read_exact(8)?;
        let mut value = [0u8; 8];
        value.copy_from_slice(bytes);

        Ok(u64::from_be_bytes(value))
    }

    fn read_len(&mut self) -> Result<usize, KvSnapshotError> {
        let length = self.read_u64()?;

        usize::try_from(length).map_err(|_| KvSnapshotError::LengthOverflow)
    }

    fn read_string(&mut self) -> Result<String, KvSnapshotError> {
        let bytes = self.read_bytes()?;

        String::from_utf8(bytes).map_err(|_| KvSnapshotError::InvalidUtf8)
    }

    fn read_optional_bytes(&mut self) -> Result<Option<Vec<u8>>, KvSnapshotError> {
        let option_tag = self.read_u8()?;

        match option_tag {
            0 => Ok(None),
            1 => Ok(Some(self.read_bytes()?)),
            unknown => Err(KvSnapshotError::UnknownOption(unknown)),
        }
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>, KvSnapshotError> {
        let length = self.read_len()?;
        let bytes = self.read_exact(length)?;

        Ok(bytes.to_vec())
    }

    fn read_exact(&mut self, length: usize) -> Result<&'a [u8], KvSnapshotError> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or(KvSnapshotError::LengthOverflow)?;

        if end > self.input.len() {
            return Err(KvSnapshotError::TooShort);
        }

        let bytes = &self.input[self.offset..end];
        self.offset = end;

        Ok(bytes)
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

    #[test]
    fn command_codec_round_trips_all_operations() {
        let commands = vec![
            KvCommand {
                client_id: 1,
                sequence: 1,
                op: KvOp::Get {
                    key: "a".to_owned(),
                },
            },
            KvCommand {
                client_id: 1,
                sequence: 2,
                op: KvOp::Put {
                    key: "a".to_owned(),
                    value: b"value".to_vec(),
                },
            },
            KvCommand {
                client_id: 1,
                sequence: 3,
                op: KvOp::Delete {
                    key: "a".to_owned(),
                },
            },
            KvCommand {
                client_id: 1,
                sequence: 4,
                op: KvOp::CompareAndSwap {
                    key: "a".to_owned(),
                    expected: Some(b"old".to_vec()),
                    value: b"new".to_vec(),
                },
            },
            KvCommand {
                client_id: 1,
                sequence: 5,
                op: KvOp::CompareAndSwap {
                    key: "missing".to_owned(),
                    expected: None,
                    value: b"created".to_vec(),
                },
            },
        ];

        for command in commands {
            let encoded = encode_command(&command);
            let decoded = decode_command(&encoded);

            assert_eq!(decoded, Ok(command));
        }
    }

    #[test]
    fn command_codec_rejects_bad_magic() {
        let command = KvCommand {
            client_id: 1,
            sequence: 1,
            op: KvOp::Get {
                key: "a".to_owned(),
            },
        };
        let mut encoded = encode_command(&command);
        encoded[0] = b'X';

        assert_eq!(decode_command(&encoded), Err(KvCodecError::BadMagic));
    }

    #[test]
    fn recovery_replays_only_committed_commands() {
        let committed = KvCommand {
            client_id: 1,
            sequence: 1,
            op: KvOp::Put {
                key: "k".to_owned(),
                value: b"committed".to_vec(),
            },
        };
        let uncommitted = KvCommand {
            client_id: 2,
            sequence: 1,
            op: KvOp::Put {
                key: "k".to_owned(),
                value: b"uncommitted".to_vec(),
            },
        };
        let log = vec![
            LogEntry {
                index: 1,
                term: 1,
                kind: EntryKind::Noop,
            },
            LogEntry {
                index: 2,
                term: 1,
                kind: EntryKind::Command(encode_command(&committed)),
            },
            LogEntry {
                index: 3,
                term: 1,
                kind: EntryKind::Command(encode_command(&uncommitted)),
            },
        ];

        let state_machine = KvStateMachine::recover_from_committed_log(&log, 2)
            .expect("committed log should replay");

        assert_eq!(state_machine.get("k"), Some(&b"committed"[..]));
    }

    #[test]
    fn recovery_rebuilds_dedup_table_from_committed_commands() {
        let command = KvCommand {
            client_id: 7,
            sequence: 1,
            op: KvOp::Put {
                key: "idempotent".to_owned(),
                value: b"first".to_vec(),
            },
        };
        let log = vec![LogEntry {
            index: 1,
            term: 1,
            kind: EntryKind::Command(encode_command(&command)),
        }];
        let mut state_machine = KvStateMachine::recover_from_committed_log(&log, 1)
            .expect("committed log should replay");
        let duplicate = KvCommand {
            client_id: 7,
            sequence: 1,
            op: KvOp::Put {
                key: "idempotent".to_owned(),
                value: b"second".to_vec(),
            },
        };

        let duplicate_result = state_machine.apply(duplicate);

        assert_eq!(duplicate_result, Ok(KvResult::PreviousValue(None)));
        assert_eq!(state_machine.get("idempotent"), Some(&b"first"[..]));
    }

    #[test]
    fn snapshot_restore_preserves_values_and_dedup_table() {
        let mut state_machine = KvStateMachine::new();

        state_machine
            .apply(KvCommand {
                client_id: 1,
                sequence: 1,
                op: KvOp::Put {
                    key: "counter".to_owned(),
                    value: b"one".to_vec(),
                },
            })
            .expect("put should apply");
        state_machine
            .apply(KvCommand {
                client_id: 1,
                sequence: 2,
                op: KvOp::CompareAndSwap {
                    key: "counter".to_owned(),
                    expected: Some(b"one".to_vec()),
                    value: b"two".to_vec(),
                },
            })
            .expect("cas should apply");
        state_machine
            .apply(KvCommand {
                client_id: 2,
                sequence: 1,
                op: KvOp::Get {
                    key: "missing".to_owned(),
                },
            })
            .expect("get should apply");

        let mut restored = KvStateMachine::restore_snapshot(&state_machine.snapshot())
            .expect("snapshot should restore");
        let duplicate = KvCommand {
            client_id: 1,
            sequence: 2,
            op: KvOp::CompareAndSwap {
                key: "counter".to_owned(),
                expected: Some(b"one".to_vec()),
                value: b"bad".to_vec(),
            },
        };

        let duplicate_result = restored.apply(duplicate);

        assert_eq!(restored, state_machine);
        assert_eq!(
            duplicate_result,
            Ok(KvResult::CompareAndSwap {
                applied: true,
                previous: Some(b"one".to_vec())
            })
        );
        assert_eq!(restored.get("counter"), Some(&b"two"[..]));
    }

    #[test]
    fn snapshot_restore_rejects_bad_magic() {
        assert_eq!(
            KvStateMachine::restore_snapshot(b"BAD!"),
            Err(KvSnapshotError::BadMagic)
        );
    }
}
