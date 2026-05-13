#![forbid(unsafe_code)]

pub mod hard_state;
pub mod raft;
pub mod snapshot;
pub mod wal;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageRoadmap {
    pub wal_crc32_framing: bool,
    pub redb_hard_state: bool,
    pub snapshot_blobs: bool,
}

impl Default for StorageRoadmap {
    fn default() -> Self {
        Self {
            wal_crc32_framing: true,
            redb_hard_state: true,
            snapshot_blobs: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_milestone_is_recorded() {
        let roadmap = StorageRoadmap::default();

        assert!(roadmap.wal_crc32_framing);
        assert!(roadmap.redb_hard_state);
        assert!(roadmap.snapshot_blobs);
    }
}
