use raft_core::{Configuration, NodeId, Snapshot, SnapshotMetadata};
use std::collections::{BTreeMap, BTreeSet};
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
    write_node_id_set(&mut output, snapshot.metadata.configuration.voters());
    write_node_id_set(
        &mut output,
        snapshot.metadata.configuration.voters_outgoing(),
    );
    write_node_id_set(&mut output, snapshot.metadata.configuration.learners());
    write_node_id_string_map(&mut output, &snapshot.metadata.addresses);
    write_u64(&mut output, snapshot.data.len() as u64);
    output.extend_from_slice(&snapshot.data);
    output
}

fn write_node_id_string_map(output: &mut Vec<u8>, map: &BTreeMap<NodeId, String>) {
    write_u64(output, map.len() as u64);
    for (id, address) in map {
        write_u64(output, *id);
        write_bytes(output, address.as_bytes());
    }
}

fn write_bytes(output: &mut Vec<u8>, bytes: &[u8]) {
    write_u64(output, bytes.len() as u64);
    output.extend_from_slice(bytes);
}

fn write_node_id_set(output: &mut Vec<u8>, ids: &BTreeSet<NodeId>) {
    write_u64(output, ids.len() as u64);
    for id in ids {
        write_u64(output, *id);
    }
}

fn decode_snapshot(input: &[u8]) -> Result<Snapshot, SnapshotStoreError> {
    let mut reader = SnapshotReader::new(input);

    reader.expect_magic(SNAPSHOT_MAGIC)?;

    let last_included_index = reader.read_u64()?;
    let last_included_term = reader.read_u64()?;
    let voters = reader.read_node_id_vec()?;
    let voters_outgoing = reader.read_node_id_vec()?;
    let learners = reader.read_node_id_vec()?;
    let addresses = reader.read_node_id_string_map()?;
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
            configuration: Configuration::joint(voters, voters_outgoing, learners),
            addresses,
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

    fn read_node_id_vec(&mut self) -> Result<Vec<NodeId>, SnapshotStoreError> {
        let length = self.read_u64()? as usize;
        let mut ids = Vec::with_capacity(length);
        for _ in 0..length {
            ids.push(self.read_u64()?);
        }
        Ok(ids)
    }

    fn read_node_id_string_map(&mut self) -> Result<BTreeMap<NodeId, String>, SnapshotStoreError> {
        let length = self.read_u64()? as usize;
        let mut map = BTreeMap::new();
        for _ in 0..length {
            let id = self.read_u64()?;
            let bytes = self.read_bytes()?;
            let address = String::from_utf8(bytes).map_err(|_| {
                SnapshotStoreError::Codec("snapshot address contains invalid UTF-8".to_string())
            })?;
            map.insert(id, address);
        }
        Ok(map)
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
                configuration: Configuration::single([1, 2, 3]),
                addresses: BTreeMap::new(),
            },
            b"older".to_vec(),
        );
        let newer_snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 5,
                last_included_term: 2,
                configuration: Configuration::single([1, 2, 3]),
                addresses: BTreeMap::new(),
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
    fn snapshot_store_round_trips_joint_configuration_metadata() {
        // A snapshot captured mid-membership-change must round-trip its
        // joint configuration through the on-disk codec; otherwise a node
        // that restarts during a transition would forget which voters
        // matter and the next election could pick a leader off the wrong
        // quorum.
        let directory = temp_directory("joint");
        let store = SnapshotStore::open(&directory).expect("snapshot store opens");

        let joint_configuration = Configuration::joint([2, 3, 4], [1, 2, 3], [9_u64]);
        let mut addresses = BTreeMap::new();
        addresses.insert(2_u64, "http://node-2:5002".to_owned());
        addresses.insert(4_u64, "http://node-4:5004".to_owned());
        addresses.insert(9_u64, "http://node-9:5009".to_owned());
        let snapshot = Snapshot::new(
            SnapshotMetadata {
                last_included_index: 42,
                last_included_term: 7,
                configuration: joint_configuration.clone(),
                addresses: addresses.clone(),
            },
            b"kv-state-bytes".to_vec(),
        );

        store.save(&snapshot).expect("snapshot saves");
        let loaded = store
            .load_latest()
            .expect("snapshot loads")
            .expect("snapshot exists");

        assert_eq!(loaded.metadata.last_included_index, 42);
        assert_eq!(loaded.metadata.last_included_term, 7);
        assert_eq!(
            loaded.metadata.configuration.voters(),
            joint_configuration.voters()
        );
        assert_eq!(
            loaded.metadata.configuration.voters_outgoing(),
            joint_configuration.voters_outgoing()
        );
        assert_eq!(
            loaded.metadata.configuration.learners(),
            joint_configuration.learners()
        );
        assert!(loaded.metadata.configuration.is_joint());
        assert_eq!(loaded.data, b"kv-state-bytes");
        // The driver-level address book travels with the snapshot too, so
        // a node that recovers across a compaction boundary still knows
        // how to reach runtime-admitted peers.
        assert_eq!(loaded.metadata.addresses, addresses);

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
