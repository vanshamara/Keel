use raft_core::ProposalResult;
use raft_testutil::Cluster;

fn main() {
    let mut cluster = Cluster::new(vec![1, 2, 3]);
    let initial_leader = cluster
        .run_until_leader(20)
        .expect("three-node cluster should elect a leader");

    println!("leader elected: node {initial_leader}");

    for proposal_id in 1..=3 {
        let payload = format!("before-partition-{proposal_id}").into_bytes();
        print_result(proposal_id, cluster.propose(payload, proposal_id));
    }

    println!("isolating leader node {initial_leader}");
    cluster.isolate(initial_leader);

    let isolated_result = cluster.propose_to(initial_leader, b"isolated-write".to_vec(), 50);
    print_result(50, isolated_result);

    let majority_node_ids = cluster
        .node_ids()
        .filter(|node_id| *node_id != initial_leader)
        .collect::<Vec<_>>();
    let replacement_leader = cluster
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect a replacement leader");

    println!("replacement leader elected: node {replacement_leader}");

    for proposal_id in 4..=6 {
        let payload = format!("during-partition-{proposal_id}").into_bytes();
        print_result(
            proposal_id,
            cluster.propose_to(replacement_leader, payload, proposal_id),
        );
    }

    println!("healing partition");
    cluster.heal();
    let healed_leader = cluster
        .run_until_leader(20)
        .expect("cluster should settle on one leader after healing");

    println!("cluster settled on leader node {healed_leader}");

    for proposal_id in 7..=10 {
        let payload = format!("after-heal-{proposal_id}").into_bytes();
        print_result(proposal_id, cluster.propose(payload, proposal_id));
    }

    cluster.wait_for_committed_command_count(10, 20);

    for node_id in cluster.node_ids() {
        let count = cluster.committed_commands(node_id).len();
        println!("node {node_id} applied {count} client commands");
    }

    cluster.assert_at_most_one_leader_per_term();
    cluster.assert_terms_never_go_backward();
    cluster.assert_log_matching_property();
    cluster.assert_committed_logs_converge();
}

fn print_result(proposal_id: u64, result: Option<ProposalResult>) {
    match result {
        Some(ProposalResult::Committed { index }) => {
            println!("proposal {proposal_id} committed at log index {index}");
        }
        Some(ProposalResult::NotLeader { leader_id }) => {
            println!("proposal {proposal_id} rejected; leader hint: {leader_id:?}");
        }
        Some(ProposalResult::ConfChangeRejected { reason }) => {
            println!("proposal {proposal_id} conf-change rejected: {reason:?}");
        }
        None => {
            println!("proposal {proposal_id} did not commit");
        }
    }
}
