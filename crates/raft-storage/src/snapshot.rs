use raft_core::{Snapshot, SnapshotMetadata};
use std::ffi::OsStr;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

const SNAPSHOT_MAGIC: &[u8; 4] = b"KSNP";
const SNAPSHOT_EXTENSION: &str = "snap";

#[derive(Debug)]
pub enum SnapshotStoreError {
    Io(io::Error),
    Codec(String),
}

impl fmt::Display for SnapshotStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "snapshot io error: {error}"),
            Self::Codec(error) => write!(formatter, "snapshot codec error: {error}"),
        }
    }
}

impl std::error::Error for SnapshotStoreError {}

impl From<io::Error> for SnapshotStoreError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Clone, Debug)]
pub struct SnapshotStore {
    directory: PathBuf,
}

impl SnapshotStore {
    pub fn open(directory: impl AsRef<Path>) -> Result<Self, SnapshotStoreError> {
        let directory = directory.as_ref().to_path_buf();
        fs::create_dir_all(&directory)?;

        Ok(Self { directory })
    }

    pub fn save(&self, snapshot: &Snapshot) -> Result<PathBuf, SnapshotStoreError> {
        fs::create_dir_all(&self.directory)?;

        let final_path = self.snapshot_path(snapshot);
        let temporary_path = final_path.with_extension("snap.tmp");
        let encoded_snapshot = encode_snapshot(snapshot);

        {
            let mut file = File::create(&temporary_path)?;
            file.write_all(&encoded_snapshot)?;
            file.sync_all()?;
        }

        fs::rename(&temporary_path, &final_path)?;

        Ok(final_path)
    }

    pub fn load_latest(&self) -> Result<Option<Snapshot>, SnapshotStoreError> {
        if !self.directory.exists() {
            return Ok(None);
        }

        let mut latest_snapshot: Option<Snapshot> = None;

        for directory_entry in fs::read_dir(&self.directory)? {
            let path = directory_entry?.path();

            if path.extension() != Some(OsStr::new(SNAPSHOT_EXTENSION)) {
                continue;
            }

            let snapshot = read_snapshot(&path)?;
            let should_replace = match &latest_snapshot {
                Some(current) => {
                    snapshot.metadata.last_included_index > current.metadata.last_included_index
                        || (snapshot.metadata.last_included_index
                            == current.metadata.last_included_index
                            && snapshot.metadata.last_included_term
                                > current.metadata.last_included_term)
                }
                None => true,
            };

            if should_replace {
                latest_snapshot = Some(snapshot);
            }
        }

        Ok(latest_snapshot)
    }

    fn snapshot_path(&self, snapshot: &Snapshot) -> PathBuf {
        let file_name = format!(
            "snapshot-{:020}-{:020}.{}",
            snapshot.metadata.last_included_index,
            snapshot.metadata.last_included_term,
            SNAPSHOT_EXTENSION
        );

        self.directory.join(file_name)
    }
}

fn read_snapshot(path: &Path) -> Result<Snapshot, SnapshotStoreError> {
    let mut file = File::open(path)?;
    let mut input = Vec::new();
    file.read_to_end(&mut input)?;
    decode_snapshot(&input)
}

fn encode_snapshot(snapshot: &Snapshot) -> Vec<u8> {
    let mut output = Vec::new();
    output.extend_from_slice(SNAPSHOT_MAGIC);
    write_u64(&mut output, snapshot.metadata.last_included_index);
    write_u64(&mut output, snapshot.metadata.last_included_term);
    write_u64(&mut output, snapshot.data.len() as u64);
    output.extend_from_slice(&snapshot.data);
    output
}

fn decode_snapshot(input: &[u8]) -> Result<Snapshot, SnapshotStoreError> {
    let mut reader = SnapshotReader::new(input);

    reader.expect_magic(SNAPSHOT_MAGIC)?;

    let last_included_index = reader.read_u64()?;
    let last_included_term = reader.read_u64()?;
    let data = reader.read_bytes()?;

    if !reader.is_finished() {
        return Err(SnapshotStoreError::Codec(
            "trailing bytes after snapshot payload".to_string(),
        ));
    }

    Ok(Snapshot::new(
        SnapshotMetadata {
            last_included_index,
            last_included_term,
        },
        data,
    ))
}

fn write_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

struct SnapshotReader<'a> {
    input: &'a [u8],
    offset: usize,
}

impl<'a> SnapshotReader<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self { input, offset: 0 }
    }

    fn expect_magic(&mut self, expected: &[u8]) -> Result<(), SnapshotStoreError> {
        let actual = self.read_exact(expected.len())?;

        if actual != expected {
            return Err(SnapshotStoreError::Codec(
                "snapshot magic did not match".to_string(),
            ));
        }

        Ok(())
    }

    fn read_u64(&mut self) -> Result<u64, SnapshotStoreError> {
        let bytes = self.read_exact(8)?;
        let mut array = [0; 8];
        array.copy_from_slice(bytes);

        Ok(u64::from_le_bytes(array))
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>, SnapshotStoreError> {
        let length = self.read_u64()?;
        let bytes = self.read_exact(length as usize)?;

        Ok(bytes.to_vec())
    }

    fn read_exact(&mut self, length: usize) -> Result<&'a [u8], SnapshotStoreError> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or_else(|| SnapshotStoreError::Codec("snapshot length overflowed".to_string()))?;

        if end > self.input.len() {
            return Err(SnapshotStoreError::Codec(
                "snapshot ended before expected bytes".to_string(),
            ));
        }

        let bytes = &self.input[self.offset..end];
        self.offset = end;

        Ok(bytes)
    }

    fn is_finished(&self) -> bool {
        self.offset == self.input.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn snapshot_store_loads_latest_completed_snapshot() {
        let directory = temp_directory("latest");
        let store = SnapshotStore::open(&directory).expect("snapshot store opens");

        let older_snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 2,
                last_included_term: 1,
            },
            b"older".to_vec(),
        );
        let newer_snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 5,
                last_included_term: 2,
            },
            b"newer".to_vec(),
        );

        store.save(&older_snapshot).expect("older snapshot saves");
        store.save(&newer_snapshot).expect("newer snapshot saves");
        fs::write(directory.join("snapshot-999.snap.tmp"), b"partial")
            .expect("temporary snapshot writes");

        let loaded = store
            .load_latest()
            .expect("snapshot loads")
            .expect("latest snapshot exists");

        assert_eq!(loaded.metadata, newer_snapshot.metadata);
        assert_eq!(loaded.data, newer_snapshot.data);

        let _ = fs::remove_dir_all(directory);
    }

    #[test]
    fn snapshot_store_rejects_corrupt_completed_snapshot() {
        let directory = temp_directory("corrupt");
        let store = SnapshotStore::open(&directory).expect("snapshot store opens");

        fs::write(
            directory.join("snapshot-00000000000000000001-00000000000000000001.snap"),
            b"bad",
        )
        .expect("corrupt snapshot writes");

        let result = store.load_latest();

        assert!(matches!(result, Err(SnapshotStoreError::Codec(_))));

        let _ = fs::remove_dir_all(directory);
    }

    fn temp_directory(name: &str) -> PathBuf {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time is valid")
            .as_nanos();

        std::env::temp_dir().join(format!("keel-snapshot-{name}-{now}"))
    }
}
