use raft_core::ProposalResult;
use raft_testutil::Cluster;

fn main() {
    let mut cluster = Cluster::new(vec![1, 2, 3]);
    let leader = cluster
        .run_until_leader(20)
        .expect("three-node cluster should elect a leader");

    println!("leader elected: node {leader}");

    for proposal_id in 1..=10 {
        let result = cluster.propose(vec![proposal_id as u8], proposal_id);
        match result {
            Some(ProposalResult::Committed { index }) => {
                println!("proposal {proposal_id} committed at log index {index}");
            }
            Some(ProposalResult::NotLeader { leader_id }) => {
                println!("proposal {proposal_id} rejected; leader hint: {leader_id:?}");
            }
            None => {
                println!("proposal {proposal_id} did not complete");
            }
        }
    }

    cluster.run_ticks(2);
    for node_id in cluster.node_ids() {
        let count = cluster.committed_commands(node_id).len();
        println!("node {node_id} applied {count} client commands");
    }
}
