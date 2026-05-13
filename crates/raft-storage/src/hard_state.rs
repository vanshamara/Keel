use raft_core::HardState;
use redb::{Database, TableDefinition};
use std::fmt;
use std::path::Path;

const TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("hard_state");
const KEY: &str = "current";
const MAGIC: &[u8; 4] = b"KHS1";
const TAG_NONE: u8 = 0;
const TAG_SOME: u8 = 1;

#[derive(Debug)]
pub enum RedbHardStateError {
    Database(String),
    Codec(HardStateCodecError),
}

impl fmt::Display for RedbHardStateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RedbHardStateError::Database(error) => {
                write!(formatter, "redb hard state error: {error}")
            }
            RedbHardStateError::Codec(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for RedbHardStateError {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HardStateCodecError {
    TooShort,
    BadMagic,
    UnknownOption(u8),
    LengthOverflow,
    TrailingBytes,
}

impl fmt::Display for HardStateCodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HardStateCodecError::TooShort => write!(formatter, "hard state record is too short"),
            HardStateCodecError::BadMagic => write!(formatter, "hard state record has bad magic"),
            HardStateCodecError::UnknownOption(tag) => {
                write!(formatter, "hard state record has unknown option tag {tag}")
            }
            HardStateCodecError::LengthOverflow => {
                write!(formatter, "hard state record length overflowed")
            }
            HardStateCodecError::TrailingBytes => {
                write!(formatter, "hard state record has trailing bytes")
            }
        }
    }
}

impl std::error::Error for HardStateCodecError {}

#[derive(Debug)]
pub struct RedbHardStateStore {
    database: Database,
}

impl RedbHardStateStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, RedbHardStateError> {
        let database = Database::create(path).map_err(database_error)?;
        let write = database.begin_write().map_err(database_error)?;
        {
            let _table = write.open_table(TABLE).map_err(database_error)?;
        }
        write.commit().map_err(database_error)?;

        Ok(Self { database })
    }

    pub fn save(&self, hard_state: &HardState) -> Result<(), RedbHardStateError> {
        let encoded = encode_hard_state(hard_state);
        let write = self.database.begin_write().map_err(database_error)?;
        {
            let mut table = write.open_table(TABLE).map_err(database_error)?;
            table
                .insert(KEY, encoded.as_slice())
                .map_err(database_error)?;
        }
        write.commit().map_err(database_error)?;

        Ok(())
    }

    pub fn load(&self) -> Result<Option<HardState>, RedbHardStateError> {
        let read = self.database.begin_read().map_err(database_error)?;
        let table = read.open_table(TABLE).map_err(database_error)?;
        let Some(encoded) = table.get(KEY).map_err(database_error)? else {
            return Ok(None);
        };

        decode_hard_state(encoded.value()).map(Some)
    }
}

pub fn encode_hard_state(hard_state: &HardState) -> Vec<u8> {
    let mut output = Vec::new();

    output.extend_from_slice(MAGIC);
    write_u64(&mut output, hard_state.current_term);
    write_optional_u64(&mut output, hard_state.voted_for);
    write_u64(&mut output, hard_state.commit_index);

    output
}

pub fn decode_hard_state(bytes: &[u8]) -> Result<HardState, RedbHardStateError> {
    let mut reader = HardStateReader::new(bytes);

    reader.expect_magic()?;
    let current_term = reader.read_u64()?;
    let voted_for = reader.read_optional_u64()?;
    let commit_index = reader.read_u64()?;
    reader.expect_end()?;

    Ok(HardState {
        current_term,
        voted_for,
        commit_index,
    })
}

fn database_error(error: impl fmt::Display) -> RedbHardStateError {
    RedbHardStateError::Database(error.to_string())
}

fn codec_error(error: HardStateCodecError) -> RedbHardStateError {
    RedbHardStateError::Codec(error)
}

fn write_optional_u64(output: &mut Vec<u8>, value: Option<u64>) {
    match value {
        Some(value) => {
            output.push(TAG_SOME);
            write_u64(output, value);
        }
        None => {
            output.push(TAG_NONE);
        }
    }
}

fn write_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_be_bytes());
}

#[derive(Clone, Debug)]
struct HardStateReader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> HardStateReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn expect_magic(&mut self) -> Result<(), RedbHardStateError> {
        let magic = self.read_exact(4)?;

        if magic == MAGIC {
            Ok(())
        } else {
            Err(codec_error(HardStateCodecError::BadMagic))
        }
    }

    fn expect_end(&self) -> Result<(), RedbHardStateError> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(codec_error(HardStateCodecError::TrailingBytes))
        }
    }

    fn read_optional_u64(&mut self) -> Result<Option<u64>, RedbHardStateError> {
        let tag = self.read_u8()?;

        match tag {
            TAG_NONE => Ok(None),
            TAG_SOME => Ok(Some(self.read_u64()?)),
            unknown => Err(codec_error(HardStateCodecError::UnknownOption(unknown))),
        }
    }

    fn read_u64(&mut self) -> Result<u64, RedbHardStateError> {
        let bytes = self.read_exact(8)?;
        let mut value = [0u8; 8];
        value.copy_from_slice(bytes);

        Ok(u64::from_be_bytes(value))
    }

    fn read_u8(&mut self) -> Result<u8, RedbHardStateError> {
        let bytes = self.read_exact(1)?;

        Ok(bytes[0])
    }

    fn read_exact(&mut self, length: usize) -> Result<&'a [u8], RedbHardStateError> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or_else(|| codec_error(HardStateCodecError::LengthOverflow))?;

        if end > self.bytes.len() {
            return Err(codec_error(HardStateCodecError::TooShort));
        }

        let result = &self.bytes[self.offset..end];
        self.offset = end;

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn hard_state_codec_round_trips_vote_and_commit() {
        let hard_state = HardState {
            current_term: 9,
            voted_for: Some(3),
            commit_index: 12,
        };

        let decoded =
            decode_hard_state(&encode_hard_state(&hard_state)).expect("hard state should decode");

        assert_eq!(decoded, hard_state);
    }

    #[test]
    fn hard_state_codec_round_trips_empty_vote() {
        let hard_state = HardState {
            current_term: 9,
            voted_for: None,
            commit_index: 12,
        };

        let decoded =
            decode_hard_state(&encode_hard_state(&hard_state)).expect("hard state should decode");

        assert_eq!(decoded, hard_state);
    }

    #[test]
    fn hard_state_store_reopens_latest_state() {
        let path = test_path("redb_hard_state");
        let store = RedbHardStateStore::open(&path).expect("store should open");

        assert_eq!(store.load().expect("load should succeed"), None);

        store
            .save(&HardState {
                current_term: 1,
                voted_for: Some(1),
                commit_index: 2,
            })
            .expect("save should succeed");
        store
            .save(&HardState {
                current_term: 3,
                voted_for: None,
                commit_index: 7,
            })
            .expect("save should succeed");

        drop(store);

        let store = RedbHardStateStore::open(&path).expect("store should reopen");

        assert_eq!(
            store.load().expect("load should succeed"),
            Some(HardState {
                current_term: 3,
                voted_for: None,
                commit_index: 7,
            })
        );

        remove_test_file(&path);
    }

    fn test_path(test_name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock should be after Unix epoch")
            .as_nanos();
        let file_name = format!("keel-{test_name}-{}-{nanos}.redb", std::process::id());

        std::env::temp_dir().join(file_name)
    }

    fn remove_test_file(path: &Path) {
        let _ = std::fs::remove_file(path);
    }
}
