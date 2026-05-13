#![forbid(unsafe_code)]

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PeerAddress {
    pub node_id: u64,
    pub uri: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StaticClusterConfig {
    pub peers: Vec<PeerAddress>,
}

impl StaticClusterConfig {
    pub fn peer_ids(&self) -> Vec<u64> {
        self.peers.iter().map(|peer| peer.node_id).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_cluster_config_exposes_peer_ids() {
        let config = StaticClusterConfig {
            peers: vec![
                PeerAddress {
                    node_id: 1,
                    uri: "http://127.0.0.1:5001".to_owned(),
                },
                PeerAddress {
                    node_id: 2,
                    uri: "http://127.0.0.1:5002".to_owned(),
                },
            ],
        };

        assert_eq!(config.peer_ids(), vec![1, 2]);
    }
}

