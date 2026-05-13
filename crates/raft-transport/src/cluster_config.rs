use std::collections::BTreeSet;
use std::fmt;
use std::fs;
use std::io;
use std::path::Path;

use serde::Deserialize;

use crate::{PeerAddress, StaticClusterConfig};

#[derive(Debug)]
pub enum ClusterConfigError {
    Io(io::Error),
    Parse(toml::de::Error),
    EmptyClusterConfig,
    DuplicatePeerId(u64),
    DuplicatePeerUri(String),
    EmptyPeerUri,
}

impl fmt::Display for ClusterConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => {
                write!(formatter, "failed to read peers.toml file: {error}")
            }
            Self::Parse(error) => {
                write!(formatter, "failed to parse peers.toml: {error}")
            }
            Self::EmptyClusterConfig => {
                write!(formatter, "peers.toml must declare at least one peer")
            }
            Self::DuplicatePeerId(node_id) => {
                write!(formatter, "peers.toml declares duplicate peer id {node_id}")
            }
            Self::DuplicatePeerUri(uri) => {
                write!(formatter, "peers.toml declares duplicate peer uri {uri}")
            }
            Self::EmptyPeerUri => {
                write!(formatter, "peers.toml declares a peer with an empty uri")
            }
        }
    }
}

impl std::error::Error for ClusterConfigError {}

impl From<io::Error> for ClusterConfigError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<toml::de::Error> for ClusterConfigError {
    fn from(error: toml::de::Error) -> Self {
        Self::Parse(error)
    }
}

#[derive(Debug, Deserialize)]
struct PeersConfigFile {
    #[serde(default)]
    peer: Vec<PeerEntry>,
}

#[derive(Debug, Deserialize)]
struct PeerEntry {
    id: u64,
    uri: String,
}

/// Parse a peers.toml document into a static cluster configuration.
///
/// The expected document shape is a sequence of `[[peer]]` tables, each with a
/// `id` integer and a `uri` string. The returned configuration is sorted by
/// peer id so callers see a stable ordering regardless of the source layout.
pub fn parse_peers_toml(text: &str) -> Result<StaticClusterConfig, ClusterConfigError> {
    let parsed_document: PeersConfigFile = toml::from_str(text)?;

    if parsed_document.peer.is_empty() {
        return Err(ClusterConfigError::EmptyClusterConfig);
    }

    let mut seen_node_ids: BTreeSet<u64> = BTreeSet::new();
    let mut seen_uris: BTreeSet<String> = BTreeSet::new();
    let mut peer_addresses: Vec<PeerAddress> = Vec::with_capacity(parsed_document.peer.len());

    for peer_entry in parsed_document.peer {
        let trimmed_uri = peer_entry.uri.trim();
        if trimmed_uri.is_empty() {
            return Err(ClusterConfigError::EmptyPeerUri);
        }

        if !seen_node_ids.insert(peer_entry.id) {
            return Err(ClusterConfigError::DuplicatePeerId(peer_entry.id));
        }

        if !seen_uris.insert(trimmed_uri.to_owned()) {
            return Err(ClusterConfigError::DuplicatePeerUri(trimmed_uri.to_owned()));
        }

        peer_addresses.push(PeerAddress {
            node_id: peer_entry.id,
            uri: trimmed_uri.to_owned(),
        });
    }

    peer_addresses.sort_by_key(|address| address.node_id);

    Ok(StaticClusterConfig {
        peers: peer_addresses,
    })
}

/// Read a peers.toml file from disk and parse it into a static cluster
/// configuration. The disk read is performed up front so callers do not need
/// to manage file handles themselves.
pub fn load_peers_toml(path: impl AsRef<Path>) -> Result<StaticClusterConfig, ClusterConfigError> {
    let file_contents = fs::read_to_string(path)?;
    parse_peers_toml(&file_contents)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_peers_toml_returns_peers_in_declared_order_when_already_sorted() {
        let toml_text = r#"
[[peer]]
id = 1
uri = "http://127.0.0.1:5001"

[[peer]]
id = 2
uri = "http://127.0.0.1:5002"

[[peer]]
id = 3
uri = "http://127.0.0.1:5003"
"#;

        let parsed_config = parse_peers_toml(toml_text).expect("config should parse");

        assert_eq!(parsed_config.peers.len(), 3);
        assert_eq!(parsed_config.peer_ids(), vec![1, 2, 3]);
        assert_eq!(parsed_config.peers[0].uri, "http://127.0.0.1:5001");
        assert_eq!(parsed_config.peers[2].uri, "http://127.0.0.1:5003");
    }

    #[test]
    fn parse_peers_toml_sorts_peers_by_node_id() {
        let toml_text = r#"
[[peer]]
id = 3
uri = "http://127.0.0.1:5003"

[[peer]]
id = 1
uri = "http://127.0.0.1:5001"

[[peer]]
id = 2
uri = "http://127.0.0.1:5002"
"#;

        let parsed_config = parse_peers_toml(toml_text).expect("config should parse");

        assert_eq!(parsed_config.peer_ids(), vec![1, 2, 3]);
        assert_eq!(parsed_config.peers[0].node_id, 1);
        assert_eq!(parsed_config.peers[1].node_id, 2);
        assert_eq!(parsed_config.peers[2].node_id, 3);
    }

    #[test]
    fn parse_peers_toml_trims_whitespace_around_uris() {
        let toml_text = r#"
[[peer]]
id = 9
uri = "   http://example.test:9090   "
"#;

        let parsed_config = parse_peers_toml(toml_text).expect("config should parse");

        assert_eq!(parsed_config.peers[0].uri, "http://example.test:9090");
    }

    #[test]
    fn parse_peers_toml_rejects_empty_config() {
        let empty_text = "";

        let parse_error = parse_peers_toml(empty_text).expect_err("empty config should fail");

        assert!(matches!(
            parse_error,
            ClusterConfigError::EmptyClusterConfig
        ));
    }

    #[test]
    fn parse_peers_toml_rejects_duplicate_peer_ids() {
        let toml_text = r#"
[[peer]]
id = 1
uri = "http://127.0.0.1:5001"

[[peer]]
id = 1
uri = "http://127.0.0.1:5002"
"#;

        let parse_error = parse_peers_toml(toml_text).expect_err("duplicate id should fail");

        assert!(matches!(
            parse_error,
            ClusterConfigError::DuplicatePeerId(1)
        ));
    }

    #[test]
    fn parse_peers_toml_rejects_duplicate_peer_uris() {
        let toml_text = r#"
[[peer]]
id = 1
uri = "http://127.0.0.1:5001"

[[peer]]
id = 2
uri = "http://127.0.0.1:5001"
"#;

        let parse_error = parse_peers_toml(toml_text).expect_err("duplicate uri should fail");

        assert!(matches!(
            parse_error,
            ClusterConfigError::DuplicatePeerUri(ref duplicate_uri)
                if duplicate_uri == "http://127.0.0.1:5001"
        ));
    }

    #[test]
    fn parse_peers_toml_rejects_blank_peer_uri() {
        let toml_text = r#"
[[peer]]
id = 1
uri = "   "
"#;

        let parse_error = parse_peers_toml(toml_text).expect_err("blank uri should fail");

        assert!(matches!(parse_error, ClusterConfigError::EmptyPeerUri));
    }

    #[test]
    fn parse_peers_toml_rejects_malformed_input() {
        let malformed_text = "not [[ valid";

        let parse_error = parse_peers_toml(malformed_text).expect_err("bad toml should fail");

        assert!(matches!(parse_error, ClusterConfigError::Parse(_)));
    }

    #[test]
    fn load_peers_toml_reads_file_from_disk() {
        use std::io::Write;

        let mut temp_file = tempfile::NamedTempFile::new().expect("temp file should be created");
        write!(
            temp_file,
            r#"
[[peer]]
id = 7
uri = "http://127.0.0.1:7000"

[[peer]]
id = 8
uri = "http://127.0.0.1:7001"
"#
        )
        .expect("write should succeed");

        let loaded_config = load_peers_toml(temp_file.path()).expect("config should load");

        assert_eq!(loaded_config.peer_ids(), vec![7, 8]);
    }

    #[test]
    fn load_peers_toml_returns_io_error_for_missing_file() {
        let missing_path = "/this/path/does/not/exist/peers.toml";

        let load_error = load_peers_toml(missing_path).expect_err("missing file should fail");

        assert!(matches!(load_error, ClusterConfigError::Io(_)));
    }
}
