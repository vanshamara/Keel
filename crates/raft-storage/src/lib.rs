#![forbid(unsafe_code)]

pub mod raft;
pub mod snapshot;
pub mod wal;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageRoadmap {
    pub wal_crc32_framing: bool,
    pub snapshot_blobs: bool,
}

impl Default for StorageRoadmap {
    fn default() -> Self {
        Self {
            wal_crc32_framing: true,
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
        assert!(roadmap.snapshot_blobs);
    }
}
