use crate::snapshot::{SnapshotStore, SnapshotStoreError};
use crate::wal::{Wal, WalError};
use raft_core::{
    Action, ConfChangePayload, Configuration, EntryKind, HardState, LogEntry, LogIndex, NodeId,
    Snapshot,
};
use std::fmt;
use std::path::Path;

const MAGIC: &[u8; 4] = b"KRFT";
const TAG_HARD_STATE: u8 = 1;
const TAG_APPEND_LOG: u8 = 2;
const TAG_TRUNCATE_LOG: u8 = 3;
const TAG_ENTRY_NOOP: u8 = 1;
const TAG_ENTRY_COMMAND: u8 = 2;
const TAG_ENTRY_CONF_CHANGE: u8 = 3;
const TAG_OPTION_NONE: u8 = 0;
const TAG_OPTION_SOME: u8 = 1;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RaftStorageRecord {
    HardState(HardState),
    AppendLog { entries: Vec<LogEntry> },
    TruncateLog { from: LogIndex },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveredRaftState {
    pub hard_state: HardState,
    pub log: Vec<LogEntry>,
    pub snapshot: Option<Snapshot>,
}

impl Default for RecoveredRaftState {
    fn default() -> Self {
        Self {
            hard_state: HardState {
                current_term: 0,
                voted_for: None,
                commit_index: 0,
            },
            log: Vec::new(),
            snapshot: None,
        }
    }
}

#[derive(Debug)]
pub enum RaftStorageError {
    Wal(WalError),
    Snapshot(SnapshotStoreError),
    SnapshotStoreUnavailable,
    Codec(RaftStorageCodecError),
    Replay(String),
}

impl fmt::Display for RaftStorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RaftStorageError::Wal(error) => write!(formatter, "{error}"),
            RaftStorageError::Snapshot(error) => write!(formatter, "{error}"),
            RaftStorageError::SnapshotStoreUnavailable => {
                write!(formatter, "snapshot store is not configured")
            }
            RaftStorageError::Codec(error) => write!(formatter, "{error}"),
            RaftStorageError::Replay(reason) => {
                write!(formatter, "Raft storage replay failed: {reason}")
            }
        }
    }
}

impl std::error::Error for RaftStorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            RaftStorageError::Wal(error) => Some(error),
            RaftStorageError::Snapshot(error) => Some(error),
            RaftStorageError::SnapshotStoreUnavailable => None,
            RaftStorageError::Codec(error) => Some(error),
            RaftStorageError::Replay(_) => None,
        }
    }
}

impl From<WalError> for RaftStorageError {
    fn from(error: WalError) -> Self {
        RaftStorageError::Wal(error)
    }
}

impl From<SnapshotStoreError> for RaftStorageError {
    fn from(error: SnapshotStoreError) -> Self {
        RaftStorageError::Snapshot(error)
    }
}

impl From<RaftStorageCodecError> for RaftStorageError {
    fn from(error: RaftStorageCodecError) -> Self {
        RaftStorageError::Codec(error)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RaftStorageCodecError {
    TooShort,
    BadMagic,
    UnknownRecord(u8),
    UnknownEntryKind(u8),
    UnknownOption(u8),
    LengthOverflow,
    TrailingBytes,
    InvalidUtf8,
}

impl fmt::Display for RaftStorageCodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RaftStorageCodecError::TooShort => {
                write!(formatter, "Raft storage record is too short")
            }
            RaftStorageCodecError::BadMagic => {
                write!(formatter, "Raft storage record has bad magic")
            }
            RaftStorageCodecError::UnknownRecord(tag) => {
                write!(formatter, "unknown Raft storage record tag {tag}")
            }
            RaftStorageCodecError::UnknownEntryKind(tag) => {
                write!(formatter, "unknown Raft log entry kind tag {tag}")
            }
            RaftStorageCodecError::UnknownOption(tag) => {
                write!(formatter, "unknown option tag {tag}")
            }
            RaftStorageCodecError::LengthOverflow => {
                write!(formatter, "Raft storage record length overflowed")
            }
            RaftStorageCodecError::TrailingBytes => {
                write!(formatter, "Raft storage record has trailing bytes")
            }
            RaftStorageCodecError::InvalidUtf8 => {
                write!(formatter, "Raft storage record has invalid UTF-8 string")
            }
        }
    }
}

impl std::error::Error for RaftStorageCodecError {}

#[derive(Debug)]
pub struct RaftStorage {
    wal: Wal,
    snapshot_store: Option<SnapshotStore>,
    recovered: RecoveredRaftState,
}

impl RaftStorage {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, RaftStorageError> {
        let wal = Wal::open(path)?;
        let recovered = replay_wal(&wal)?;

        Ok(Self {
            wal,
            snapshot_store: None,
            recovered,
        })
    }

    pub fn open_with_snapshot_dir(
        wal_path: impl AsRef<Path>,
        snapshot_directory: impl AsRef<Path>,
    ) -> Result<Self, RaftStorageError> {
        let wal = Wal::open(wal_path)?;
        let snapshot_store = SnapshotStore::open(snapshot_directory)?;
        let snapshot = snapshot_store.load_latest()?;
        let recovered = replay_wal_after_snapshot(&wal, snapshot)?;

        Ok(Self {
            wal,
            snapshot_store: Some(snapshot_store),
            recovered,
        })
    }

    pub fn recovered(&self) -> &RecoveredRaftState {
        &self.recovered
    }

    pub fn persist_hard_state(&mut self, hard_state: HardState) -> Result<(), RaftStorageError> {
        let record = RaftStorageRecord::HardState(hard_state.clone());

        self.append_record(&record)?;
        self.recovered.hard_state = hard_state;

        Ok(())
    }

    pub fn append_log(&mut self, entries: Vec<LogEntry>) -> Result<(), RaftStorageError> {
        let record = RaftStorageRecord::AppendLog {
            entries: entries.clone(),
        };

        self.append_record(&record)?;
        apply_append_log(&mut self.recovered, entries)?;

        Ok(())
    }

    pub fn truncate_log(&mut self, from: LogIndex) -> Result<(), RaftStorageError> {
        let record = RaftStorageRecord::TruncateLog { from };

        self.append_record(&record)?;
        apply_truncate_log(&mut self.recovered, from);

        Ok(())
    }

    pub fn apply_action(&mut self, action: &Action) -> Result<(), RaftStorageError> {
        match action {
            Action::PersistHardState { hard_state } => {
                self.persist_hard_state(hard_state.clone())?;
            }
            Action::AppendLog { entries } => {
                self.append_log(entries.clone())?;
            }
            Action::TruncateLog { from } => {
                self.truncate_log(*from)?;
            }
            Action::InstallSnapshot { snapshot } => {
                self.save_snapshot(snapshot.clone())?;
            }
            Action::SendMessage { .. }
            | Action::ApplyEntry { .. }
            | Action::ResetElectionTimer { .. }
            | Action::NotifyProposal { .. }
            | Action::NotifyReadIndex { .. } => {}
        }

        Ok(())
    }

    pub fn apply_actions<'a>(
        &mut self,
        actions: impl IntoIterator<Item = &'a Action>,
    ) -> Result<(), RaftStorageError> {
        for action in actions {
            self.apply_action(action)?;
        }

        Ok(())
    }

    pub fn needs_sync(&self) -> bool {
        self.wal.needs_sync()
    }

    pub fn sync(&mut self) -> Result<(), RaftStorageError> {
        self.wal.sync()?;

        Ok(())
    }

    pub fn save_snapshot(&mut self, snapshot: Snapshot) -> Result<(), RaftStorageError> {
        let snapshot_store = self
            .snapshot_store
            .as_ref()
            .ok_or(RaftStorageError::SnapshotStoreUnavailable)?;

        snapshot_store.save(&snapshot)?;
        install_snapshot(&mut self.recovered, snapshot);

        Ok(())
    }

    fn append_record(&mut self, record: &RaftStorageRecord) -> Result<(), RaftStorageError> {
        let bytes = encode_record(record)?;
        self.wal.append(&bytes)?;

        Ok(())
    }
}

pub fn replay_records(
    records: &[RaftStorageRecord],
) -> Result<RecoveredRaftState, RaftStorageError> {
    let mut recovered = RecoveredRaftState::default();

    for record in records {
        apply_record(&mut recovered, record.clone())?;
    }

    Ok(recovered)
}

pub fn encode_record(record: &RaftStorageRecord) -> Result<Vec<u8>, RaftStorageCodecError> {
    let mut output = Vec::new();

    output.extend_from_slice(MAGIC);

    match record {
        RaftStorageRecord::HardState(hard_state) => {
            output.push(TAG_HARD_STATE);
            write_hard_state(&mut output, hard_state);
        }
        RaftStorageRecord::AppendLog { entries } => {
            output.push(TAG_APPEND_LOG);
            write_u64(&mut output, entries.len() as u64);
            for entry in entries {
                write_log_entry(&mut output, entry);
            }
        }
        RaftStorageRecord::TruncateLog { from } => {
            output.push(TAG_TRUNCATE_LOG);
            write_u64(&mut output, *from);
        }
    }

    Ok(output)
}

pub fn decode_record(bytes: &[u8]) -> Result<RaftStorageRecord, RaftStorageCodecError> {
    let mut reader = RecordReader::new(bytes);

    reader.expect_magic()?;
    let tag = reader.read_u8()?;
    let record = match tag {
        TAG_HARD_STATE => RaftStorageRecord::HardState(reader.read_hard_state()?),
        TAG_APPEND_LOG => {
            let entry_count = reader.read_len()?;
            let mut entries = Vec::with_capacity(entry_count);

            for _ in 0..entry_count {
                entries.push(reader.read_log_entry()?);
            }

            RaftStorageRecord::AppendLog { entries }
        }
        TAG_TRUNCATE_LOG => RaftStorageRecord::TruncateLog {
            from: reader.read_u64()?,
        },
        unknown => return Err(RaftStorageCodecError::UnknownRecord(unknown)),
    };

    reader.expect_end()?;

    Ok(record)
}

fn replay_wal(wal: &Wal) -> Result<RecoveredRaftState, RaftStorageError> {
    let mut recovered = RecoveredRaftState::default();

    for wal_record in wal.records() {
        let record = decode_record(&wal_record.data)?;
        apply_record(&mut recovered, record)?;
    }

    Ok(recovered)
}

fn replay_wal_after_snapshot(
    wal: &Wal,
    snapshot: Option<Snapshot>,
) -> Result<RecoveredRaftState, RaftStorageError> {
    let mut recovered = replay_wal(wal)?;

    if let Some(snapshot) = snapshot {
        install_snapshot(&mut recovered, snapshot);
    }

    Ok(recovered)
}

fn apply_record(
    recovered: &mut RecoveredRaftState,
    record: RaftStorageRecord,
) -> Result<(), RaftStorageError> {
    match record {
        RaftStorageRecord::HardState(hard_state) => {
            recovered.hard_state = hard_state;
        }
        RaftStorageRecord::AppendLog { entries } => {
            apply_append_log(recovered, entries)?;
        }
        RaftStorageRecord::TruncateLog { from } => {
            apply_truncate_log(recovered, from);
        }
    }

    Ok(())
}

fn apply_append_log(
    recovered: &mut RecoveredRaftState,
    entries: Vec<LogEntry>,
) -> Result<(), RaftStorageError> {
    for entry in entries {
        let snapshot_index = snapshot_index(recovered);

        if entry.index <= snapshot_index {
            continue;
        }

        let expected_index = last_recovered_log_index(recovered) + 1;

        if entry.index == expected_index {
            recovered.log.push(entry);
            continue;
        }

        if entry.index < expected_index {
            let position = (entry.index - snapshot_index - 1) as usize;
            let existing = &recovered.log[position];

            if existing == &entry {
                continue;
            }
        }

        return Err(RaftStorageError::Replay(format!(
            "cannot append entry at index {}, expected {}",
            entry.index, expected_index
        )));
    }

    Ok(())
}

fn apply_truncate_log(recovered: &mut RecoveredRaftState, from: LogIndex) {
    let snapshot_index = snapshot_index(recovered);

    if from <= snapshot_index + 1 {
        recovered.log.clear();
        return;
    }

    let keep = from.saturating_sub(snapshot_index + 1) as usize;
    if keep < recovered.log.len() {
        recovered.log.truncate(keep);
    }
}

fn install_snapshot(recovered: &mut RecoveredRaftState, snapshot: Snapshot) {
    let last_included_index = snapshot.metadata.last_included_index;
    let last_included_term = snapshot.metadata.last_included_term;
    let suffix_matches_snapshot_boundary =
        term_at(recovered, last_included_index) == Some(last_included_term);

    if suffix_matches_snapshot_boundary {
        recovered
            .log
            .retain(|entry| entry.index > last_included_index);
    } else {
        recovered.log.clear();
    }
    if recovered.hard_state.commit_index < last_included_index {
        recovered.hard_state.commit_index = last_included_index;
    }
    recovered.snapshot = Some(snapshot);
}

fn snapshot_index(recovered: &RecoveredRaftState) -> LogIndex {
    recovered
        .snapshot
        .as_ref()
        .map(|snapshot| snapshot.metadata.last_included_index)
        .unwrap_or(0)
}

fn last_recovered_log_index(recovered: &RecoveredRaftState) -> LogIndex {
    snapshot_index(recovered) + recovered.log.len() as u64
}

fn term_at(recovered: &RecoveredRaftState, index: LogIndex) -> Option<u64> {
    if index == 0 {
        return Some(0);
    }
    if let Some(snapshot) = &recovered.snapshot {
        if snapshot.metadata.last_included_index == index {
            return Some(snapshot.metadata.last_included_term);
        }
    }
    recovered
        .log
        .iter()
        .find(|entry| entry.index == index)
        .map(|entry| entry.term)
}

fn write_hard_state(output: &mut Vec<u8>, hard_state: &HardState) {
    write_u64(output, hard_state.current_term);
    write_optional_u64(output, hard_state.voted_for);
    write_u64(output, hard_state.commit_index);
}

fn write_log_entry(output: &mut Vec<u8>, entry: &LogEntry) {
    write_u64(output, entry.index);
    write_u64(output, entry.term);

    match &entry.kind {
        EntryKind::Noop => {
            output.push(TAG_ENTRY_NOOP);
        }
        EntryKind::Command(data) => {
            output.push(TAG_ENTRY_COMMAND);
            write_bytes(output, data);
        }
        EntryKind::ConfChange(payload) => {
            output.push(TAG_ENTRY_CONF_CHANGE);
            write_conf_change_payload(output, payload);
        }
    }
}

fn write_conf_change_payload(output: &mut Vec<u8>, payload: &ConfChangePayload) {
    write_configuration(output, &payload.configuration);
    write_node_id_string_map(output, &payload.address_updates);
}

fn write_configuration(output: &mut Vec<u8>, configuration: &Configuration) {
    write_node_id_set(output, configuration.voters());
    write_node_id_set(output, configuration.voters_outgoing());
    write_node_id_set(output, configuration.learners());
}

fn write_node_id_set(output: &mut Vec<u8>, ids: &std::collections::BTreeSet<NodeId>) {
    write_u64(output, ids.len() as u64);
    for id in ids {
        write_u64(output, *id);
    }
}

fn write_node_id_string_map(
    output: &mut Vec<u8>,
    map: &std::collections::BTreeMap<NodeId, String>,
) {
    write_u64(output, map.len() as u64);
    for (id, address) in map {
        write_u64(output, *id);
        write_bytes(output, address.as_bytes());
    }
}

fn write_optional_u64(output: &mut Vec<u8>, value: Option<u64>) {
    match value {
        Some(value) => {
            output.push(TAG_OPTION_SOME);
            write_u64(output, value);
        }
        None => {
            output.push(TAG_OPTION_NONE);
        }
    }
}

fn write_bytes(output: &mut Vec<u8>, bytes: &[u8]) {
    write_u64(output, bytes.len() as u64);
    output.extend_from_slice(bytes);
}

fn write_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_be_bytes());
}

#[derive(Clone, Debug)]
struct RecordReader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> RecordReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn expect_magic(&mut self) -> Result<(), RaftStorageCodecError> {
        let magic = self.read_exact(4)?;

        if magic == MAGIC {
            Ok(())
        } else {
            Err(RaftStorageCodecError::BadMagic)
        }
    }

    fn expect_end(&self) -> Result<(), RaftStorageCodecError> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(RaftStorageCodecError::TrailingBytes)
        }
    }

    fn read_hard_state(&mut self) -> Result<HardState, RaftStorageCodecError> {
        Ok(HardState {
            current_term: self.read_u64()?,
            voted_for: self.read_optional_u64()?,
            commit_index: self.read_u64()?,
        })
    }

    fn read_log_entry(&mut self) -> Result<LogEntry, RaftStorageCodecError> {
        let index = self.read_u64()?;
        let term = self.read_u64()?;
        let kind_tag = self.read_u8()?;
        let kind = match kind_tag {
            TAG_ENTRY_NOOP => EntryKind::Noop,
            TAG_ENTRY_COMMAND => EntryKind::Command(self.read_bytes()?),
            TAG_ENTRY_CONF_CHANGE => EntryKind::ConfChange(self.read_conf_change_payload()?),
            unknown => return Err(RaftStorageCodecError::UnknownEntryKind(unknown)),
        };

        Ok(LogEntry { index, term, kind })
    }

    fn read_conf_change_payload(&mut self) -> Result<ConfChangePayload, RaftStorageCodecError> {
        let configuration = self.read_configuration()?;
        let address_updates = self.read_node_id_string_map()?;
        Ok(ConfChangePayload {
            configuration,
            address_updates,
        })
    }

    fn read_configuration(&mut self) -> Result<Configuration, RaftStorageCodecError> {
        let voters = self.read_node_id_set()?;
        let voters_outgoing = self.read_node_id_set()?;
        let learners = self.read_node_id_set()?;
        Ok(Configuration::joint(voters, voters_outgoing, learners))
    }

    fn read_node_id_string_map(
        &mut self,
    ) -> Result<std::collections::BTreeMap<NodeId, String>, RaftStorageCodecError> {
        let len = self.read_u64()? as usize;
        let mut map = std::collections::BTreeMap::new();
        for _ in 0..len {
            let id = self.read_u64()?;
            let bytes = self.read_bytes()?;
            let address =
                String::from_utf8(bytes).map_err(|_| RaftStorageCodecError::InvalidUtf8)?;
            map.insert(id, address);
        }
        Ok(map)
    }

    fn read_node_id_set(&mut self) -> Result<Vec<NodeId>, RaftStorageCodecError> {
        let len = self.read_u64()? as usize;
        let mut ids = Vec::with_capacity(len);
        for _ in 0..len {
            ids.push(self.read_u64()?);
        }
        Ok(ids)
    }

    fn read_optional_u64(&mut self) -> Result<Option<u64>, RaftStorageCodecError> {
        let option_tag = self.read_u8()?;

        match option_tag {
            TAG_OPTION_NONE => Ok(None),
            TAG_OPTION_SOME => Ok(Some(self.read_u64()?)),
            unknown => Err(RaftStorageCodecError::UnknownOption(unknown)),
        }
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>, RaftStorageCodecError> {
        let length = self.read_len()?;
        let bytes = self.read_exact(length)?;

        Ok(bytes.to_vec())
    }

    fn read_len(&mut self) -> Result<usize, RaftStorageCodecError> {
        let length = self.read_u64()?;

        usize::try_from(length).map_err(|_| RaftStorageCodecError::LengthOverflow)
    }

    fn read_u64(&mut self) -> Result<u64, RaftStorageCodecError> {
        let bytes = self.read_exact(8)?;
        let mut value = [0u8; 8];
        value.copy_from_slice(bytes);

        Ok(u64::from_be_bytes(value))
    }

    fn read_u8(&mut self) -> Result<u8, RaftStorageCodecError> {
        let bytes = self.read_exact(1)?;

        Ok(bytes[0])
    }

    fn read_exact(&mut self, length: usize) -> Result<&'a [u8], RaftStorageCodecError> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or(RaftStorageCodecError::LengthOverflow)?;

        if end > self.bytes.len() {
            return Err(RaftStorageCodecError::TooShort);
        }

        let result = &self.bytes[self.offset..end];
        self.offset = end;

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::{Config, Configuration, Message, Node, ProposalResult, SnapshotMetadata};
    use std::path::{Path, PathBuf};
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn record_codec_round_trips_all_record_types() {
        let records = vec![
            RaftStorageRecord::HardState(HardState {
                current_term: 4,
                voted_for: Some(2),
                commit_index: 7,
            }),
            RaftStorageRecord::AppendLog {
                entries: vec![
                    LogEntry {
                        index: 1,
                        term: 4,
                        kind: EntryKind::Noop,
                    },
                    LogEntry {
                        index: 2,
                        term: 4,
                        kind: EntryKind::Command(b"set x".to_vec()),
                    },
                ],
            },
            RaftStorageRecord::TruncateLog { from: 2 },
        ];

        for record in records {
            let encoded = encode_record(&record).expect("record should encode");
            let decoded = decode_record(&encoded).expect("record should decode");

            assert_eq!(decoded, record);
        }
    }

    #[test]
    fn record_codec_rejects_bad_magic() {
        let error = decode_record(b"BAD!").expect_err("bad magic should fail");

        assert_eq!(error, RaftStorageCodecError::BadMagic);
    }

    #[test]
    fn replay_records_keeps_latest_hard_state_and_log() {
        let records = vec![
            RaftStorageRecord::HardState(HardState {
                current_term: 1,
                voted_for: Some(1),
                commit_index: 0,
            }),
            RaftStorageRecord::AppendLog {
                entries: vec![
                    LogEntry {
                        index: 1,
                        term: 1,
                        kind: EntryKind::Noop,
                    },
                    LogEntry {
                        index: 2,
                        term: 1,
                        kind: EntryKind::Command(b"old".to_vec()),
                    },
                ],
            },
            RaftStorageRecord::TruncateLog { from: 2 },
            RaftStorageRecord::AppendLog {
                entries: vec![LogEntry {
                    index: 2,
                    term: 2,
                    kind: EntryKind::Command(b"new".to_vec()),
                }],
            },
            RaftStorageRecord::HardState(HardState {
                current_term: 2,
                voted_for: Some(3),
                commit_index: 2,
            }),
        ];

        let recovered = replay_records(&records).expect("records should replay");

        assert_eq!(
            recovered.hard_state,
            HardState {
                current_term: 2,
                voted_for: Some(3),
                commit_index: 2,
            }
        );
        assert_eq!(
            recovered.log,
            vec![
                LogEntry {
                    index: 1,
                    term: 1,
                    kind: EntryKind::Noop,
                },
                LogEntry {
                    index: 2,
                    term: 2,
                    kind: EntryKind::Command(b"new".to_vec()),
                },
            ]
        );
    }

    #[test]
    fn replay_rejects_non_contiguous_append() {
        let records = vec![RaftStorageRecord::AppendLog {
            entries: vec![LogEntry {
                index: 2,
                term: 1,
                kind: EntryKind::Command(b"gap".to_vec()),
            }],
        }];

        let error = replay_records(&records).expect_err("gap should be rejected");

        assert!(matches!(error, RaftStorageError::Replay(_)));
    }

    #[test]
    fn storage_reopens_and_recovers_latest_state() {
        let path = test_path("storage_reopens");
        let mut storage = RaftStorage::open(&path).expect("storage should open");

        storage
            .persist_hard_state(HardState {
                current_term: 3,
                voted_for: Some(2),
                commit_index: 0,
            })
            .expect("hard state persist should succeed");
        storage
            .append_log(vec![
                LogEntry {
                    index: 1,
                    term: 3,
                    kind: EntryKind::Noop,
                },
                LogEntry {
                    index: 2,
                    term: 3,
                    kind: EntryKind::Command(b"put a".to_vec()),
                },
            ])
            .expect("append should succeed");
        storage.truncate_log(2).expect("truncate should succeed");
        storage
            .append_log(vec![LogEntry {
                index: 2,
                term: 4,
                kind: EntryKind::Command(b"put b".to_vec()),
            }])
            .expect("second append should succeed");
        storage
            .persist_hard_state(HardState {
                current_term: 4,
                voted_for: Some(1),
                commit_index: 2,
            })
            .expect("hard state persist should succeed");
        storage.sync().expect("sync should succeed");
        drop(storage);

        let storage = RaftStorage::open(&path).expect("storage should reopen");

        assert_eq!(
            storage.recovered().hard_state,
            HardState {
                current_term: 4,
                voted_for: Some(1),
                commit_index: 2,
            }
        );
        assert_eq!(
            storage.recovered().log,
            vec![
                LogEntry {
                    index: 1,
                    term: 3,
                    kind: EntryKind::Noop,
                },
                LogEntry {
                    index: 2,
                    term: 4,
                    kind: EntryKind::Command(b"put b".to_vec()),
                },
            ]
        );

        remove_test_file(&path);
    }

    #[test]
    fn storage_loads_latest_snapshot_before_replaying_wal() {
        let wal_path = test_path("snapshot_replay");
        let snapshot_path = test_directory("snapshot_replay");
        let mut storage =
            RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_path).expect("storage opens");

        storage
            .append_log(vec![
                LogEntry {
                    index: 1,
                    term: 1,
                    kind: EntryKind::Noop,
                },
                LogEntry {
                    index: 2,
                    term: 1,
                    kind: EntryKind::Command(b"set a".to_vec()),
                },
                LogEntry {
                    index: 3,
                    term: 2,
                    kind: EntryKind::Command(b"set b".to_vec()),
                },
            ])
            .expect("append should succeed");
        storage
            .persist_hard_state(HardState {
                current_term: 2,
                voted_for: Some(1),
                commit_index: 3,
            })
            .expect("hard state persist should succeed");
        storage
            .save_snapshot(Snapshot::new(
                SnapshotMetadata {
                    last_included_index: 2,
                    last_included_term: 1,
                    configuration: Configuration::single([1]),
                    addresses: std::collections::BTreeMap::new(),
                },
                b"kv snapshot".to_vec(),
            ))
            .expect("snapshot should save");
        storage.sync().expect("sync should succeed");
        drop(storage);

        let reopened_storage = RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_path)
            .expect("storage should reopen");
        let recovered_snapshot = reopened_storage
            .recovered()
            .snapshot
            .as_ref()
            .expect("snapshot should recover");

        assert_eq!(
            recovered_snapshot.metadata,
            SnapshotMetadata {
                last_included_index: 2,
                last_included_term: 1,
                configuration: Configuration::single([1]),
                addresses: std::collections::BTreeMap::new(),
            }
        );
        assert_eq!(recovered_snapshot.data, b"kv snapshot".to_vec());
        assert_eq!(
            reopened_storage.recovered().hard_state,
            HardState {
                current_term: 2,
                voted_for: Some(1),
                commit_index: 3,
            }
        );
        assert_eq!(
            reopened_storage.recovered().log,
            vec![LogEntry {
                index: 3,
                term: 2,
                kind: EntryKind::Command(b"set b".to_vec()),
            }]
        );

        remove_test_file(&wal_path);
        remove_test_directory(&snapshot_path);
    }

    #[test]
    fn storage_discards_suffix_when_snapshot_boundary_term_mismatches() {
        let wal_path = test_path("snapshot_mismatch");
        let snapshot_path = test_directory("snapshot_mismatch");
        let mut storage =
            RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_path).expect("storage opens");

        storage
            .append_log(vec![
                LogEntry {
                    index: 1,
                    term: 1,
                    kind: EntryKind::Noop,
                },
                LogEntry {
                    index: 2,
                    term: 1,
                    kind: EntryKind::Command(b"old".to_vec()),
                },
                LogEntry {
                    index: 3,
                    term: 2,
                    kind: EntryKind::Command(b"diverged".to_vec()),
                },
            ])
            .expect("append should succeed");
        storage
            .persist_hard_state(HardState {
                current_term: 2,
                voted_for: Some(1),
                commit_index: 1,
            })
            .expect("hard state persist should succeed");
        storage
            .save_snapshot(Snapshot::new(
                SnapshotMetadata {
                    last_included_index: 2,
                    last_included_term: 9,
                    configuration: Configuration::single([1]),
                    addresses: std::collections::BTreeMap::new(),
                },
                b"new snapshot".to_vec(),
            ))
            .expect("snapshot should save");
        storage.sync().expect("sync should succeed");
        drop(storage);

        let reopened_storage = RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_path)
            .expect("storage should reopen");

        assert_eq!(reopened_storage.recovered().log, Vec::new());
        assert_eq!(reopened_storage.recovered().hard_state.commit_index, 2);

        remove_test_file(&wal_path);
        remove_test_directory(&snapshot_path);
    }

    #[test]
    fn storage_advances_commit_index_to_recovered_snapshot_boundary() {
        let wal_path = test_path("snapshot_commit_boundary");
        let snapshot_path = test_directory("snapshot_commit_boundary");
        let mut storage =
            RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_path).expect("storage opens");

        storage
            .append_log(vec![
                LogEntry {
                    index: 1,
                    term: 1,
                    kind: EntryKind::Noop,
                },
                LogEntry {
                    index: 2,
                    term: 1,
                    kind: EntryKind::Command(b"in snapshot".to_vec()),
                },
            ])
            .expect("append should succeed");
        storage
            .persist_hard_state(HardState {
                current_term: 1,
                voted_for: Some(1),
                commit_index: 1,
            })
            .expect("hard state persist should succeed");
        storage
            .save_snapshot(Snapshot::new(
                SnapshotMetadata {
                    last_included_index: 2,
                    last_included_term: 1,
                    configuration: Configuration::single([1]),
                    addresses: std::collections::BTreeMap::new(),
                },
                b"kv snapshot".to_vec(),
            ))
            .expect("snapshot should save");
        storage.sync().expect("sync should succeed");
        drop(storage);

        let reopened_storage = RaftStorage::open_with_snapshot_dir(&wal_path, &snapshot_path)
            .expect("storage should reopen");

        assert_eq!(reopened_storage.recovered().hard_state.commit_index, 2);
        assert_eq!(reopened_storage.recovered().log, Vec::new());

        remove_test_file(&wal_path);
        remove_test_directory(&snapshot_path);
    }

    #[test]
    fn storage_tracks_unsynced_persistence_actions_until_sync() {
        let path = test_path("storage_dirty_tracking");
        let mut storage = RaftStorage::open(&path).expect("storage should open");

        assert!(!storage.needs_sync());

        storage
            .persist_hard_state(HardState {
                current_term: 1,
                voted_for: Some(1),
                commit_index: 0,
            })
            .expect("hard state persist should succeed");

        assert!(storage.needs_sync());

        storage.sync().expect("sync should succeed");

        assert!(!storage.needs_sync());

        remove_test_file(&path);
    }

    #[test]
    fn storage_applies_node_actions_and_restores_node_state() {
        let path = test_path("node_actions_restore");
        let mut storage = RaftStorage::open(&path).expect("storage should open");
        let mut config = Config::new(1);
        config.election_timeout_ticks = 1;
        config.election_timeout_jitter_ticks = 1;
        let configuration = Configuration::single([1]);

        let mut node = Node::new(config.clone(), configuration.clone());
        let election_actions = node.tick();
        storage
            .apply_actions(&election_actions)
            .expect("election actions should persist");

        let proposal_actions = node.step(Message::Propose {
            id: 42,
            data: b"persisted command".to_vec(),
        });
        storage
            .apply_actions(&proposal_actions)
            .expect("proposal actions should persist");
        storage.sync().expect("storage sync should succeed");

        assert!(proposal_actions.iter().any(|action| {
            matches!(
                action,
                Action::NotifyProposal {
                    id: 42,
                    result: ProposalResult::Committed { index: 2 },
                }
            )
        }));

        drop(storage);

        let reopened_storage = RaftStorage::open(&path).expect("storage should reopen");

        assert_eq!(reopened_storage.recovered().hard_state, node.hard_state());
        assert_eq!(reopened_storage.recovered().log, node.log());

        let restored_node = Node::restore(
            config,
            configuration,
            reopened_storage.recovered().hard_state.clone(),
            reopened_storage.recovered().log.clone(),
        )
        .expect("node should restore from recovered state");

        assert_eq!(restored_node.hard_state(), node.hard_state());
        assert_eq!(restored_node.log(), node.log());
        assert_eq!(restored_node.last_applied(), node.commit_index());

        remove_test_file(&path);
    }

    fn test_path(test_name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock should be after Unix epoch")
            .as_nanos();
        let file_name = format!("keel-raft-{test_name}-{}-{nanos}.wal", std::process::id());

        std::env::temp_dir().join(file_name)
    }

    fn test_directory(test_name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock should be after Unix epoch")
            .as_nanos();
        let directory_name = format!("keel-raft-{test_name}-{}-{nanos}", std::process::id());

        std::env::temp_dir().join(directory_name)
    }

    fn remove_test_file(path: &Path) {
        let _ = std::fs::remove_file(path);
    }

    fn remove_test_directory(path: &Path) {
        let _ = std::fs::remove_dir_all(path);
    }
}
