#![forbid(unsafe_code)]

pub mod proto {
    pub const DESCRIPTOR_SET: &[u8] = tonic::include_file_descriptor_set!("keel_descriptor");

    pub mod raft {
        tonic::include_proto!("keel.raft.v1");
    }

    pub mod kv {
        tonic::include_proto!("keel.kv.v1");
    }
}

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

    #[test]
    fn raft_proto_exposes_request_vote_payload() {
        let message = proto::raft::RaftMessage {
            from: 1,
            to: 2,
            payload: Some(proto::raft::raft_message::Payload::RequestVote(
                proto::raft::RequestVote {
                    term: 3,
                    last_log_index: 4,
                    last_log_term: 2,
                    pre_vote: true,
                },
            )),
        };

        assert_eq!(message.from, 1);
        assert_eq!(message.to, 2);
        assert!(matches!(
            message.payload,
            Some(proto::raft::raft_message::Payload::RequestVote(
                proto::raft::RequestVote {
                    term: 3,
                    last_log_index: 4,
                    last_log_term: 2,
                    pre_vote: true,
                }
            ))
        ));
    }

    #[test]
    fn kv_proto_exposes_command_payload() {
        let request = proto::kv::KvCommandRequest {
            client_id: 7,
            sequence: 8,
            op: Some(proto::kv::KvOp {
                op: Some(proto::kv::kv_op::Op::Put(proto::kv::KvPut {
                    key: "counter".to_owned(),
                    value: b"1".to_vec(),
                })),
            }),
        };

        assert_eq!(request.client_id, 7);
        assert_eq!(request.sequence, 8);
        assert!(matches!(
            request.op.and_then(|op| op.op),
            Some(proto::kv::kv_op::Op::Put(proto::kv::KvPut { key, value }))
                if key == "counter" && value == b"1"
        ));
    }

    #[test]
    fn descriptor_set_is_generated() {
        assert!(!proto::DESCRIPTOR_SET.is_empty());
    }
}
