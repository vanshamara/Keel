mod support;

use linchecker::check_p_compositional;
use linchecker::models::{KvInput as CheckerKvInput, KvModel, KvOutput as CheckerKvOutput};
use linchecker::HistoryRecorder;
use linchecker::Verdict;
use raft_kv::{KvOp, KvResult};
use support::{RaftKvCluster, ReadIndexKvResult};

#[test]
fn recorded_leader_change_history_is_linearizable() {
    let mut cluster = RaftKvCluster::new(vec![1, 2, 3, 4, 5]);
    let old_leader = cluster.elect_leader();
    let mut recorder = HistoryRecorder::new();

    record_successful_submit(
        &mut cluster,
        &mut recorder,
        10,
        old_leader,
        KvOp::Put {
            key: "account:1".to_owned(),
            value: b"100".to_vec(),
        },
    );
    record_successful_submit(
        &mut cluster,
        &mut recorder,
        20,
        old_leader,
        KvOp::Put {
            key: "account:2".to_owned(),
            value: b"200".to_vec(),
        },
    );

    cluster.wait_for_applied_commands(2);
    cluster.isolate_node(old_leader);

    let majority_node_ids = cluster
        .node_ids()
        .into_iter()
        .filter(|node_id| *node_id != old_leader)
        .collect::<Vec<_>>();
    let new_leader = cluster
        .raft
        .run_until_single_leader_among(&majority_node_ids, 30)
        .expect("majority side should elect a replacement leader");

    record_successful_submit(
        &mut cluster,
        &mut recorder,
        30,
        new_leader,
        KvOp::CompareAndSwap {
            key: "account:1".to_owned(),
            expected: Some(b"100".to_vec()),
            value: b"150".to_vec(),
        },
    );
    record_successful_submit(
        &mut cluster,
        &mut recorder,
        40,
        new_leader,
        KvOp::Delete {
            key: "account:2".to_owned(),
        },
    );

    record_timed_out_read_index(
        &mut cluster,
        &mut recorder,
        50,
        old_leader,
        "account:1",
        700,
    );

    cluster.heal();
    cluster.raft.run_ticks(10);
    cluster.sync_state_machines();

    record_successful_read_index(
        &mut cluster,
        &mut recorder,
        60,
        new_leader,
        "account:1",
        701,
    );
    record_successful_read_index(
        &mut cluster,
        &mut recorder,
        70,
        new_leader,
        "account:2",
        702,
    );

    let history = recorder.into_history();
    assert_eq!(
        check_p_compositional(&KvModel, &history).expect("checker should complete"),
        Verdict::Linearizable
    );
}

fn record_successful_submit(
    cluster: &mut RaftKvCluster,
    recorder: &mut HistoryRecorder<CheckerKvInput, CheckerKvOutput>,
    client_id: u64,
    node_id: u64,
    op: KvOp,
) {
    let checker_input = checker_input_from_op(&op);
    let pending = recorder.start(client_id, checker_input);
    let result = cluster
        .submit_next_for_client_to(client_id, node_id, op)
        .expect("submitted KV command should commit");
    recorder.finish_returned(pending, checker_output_from_result(result));
}

fn record_successful_read_index(
    cluster: &mut RaftKvCluster,
    recorder: &mut HistoryRecorder<CheckerKvInput, CheckerKvOutput>,
    client_id: u64,
    node_id: u64,
    key: &str,
    read_id: u64,
) {
    let pending = recorder.start(
        client_id,
        CheckerKvInput::Get {
            key: key.to_owned(),
        },
    );
    let result = cluster.read_index_get_from(node_id, key, read_id, 10);
    let ReadIndexKvResult::Value(value) = result else {
        panic!("ReadIndex should return a value after healing, got {result:?}");
    };
    recorder.finish_returned(pending, CheckerKvOutput::Value { value });
}

fn record_timed_out_read_index(
    cluster: &mut RaftKvCluster,
    recorder: &mut HistoryRecorder<CheckerKvInput, CheckerKvOutput>,
    client_id: u64,
    node_id: u64,
    key: &str,
    read_id: u64,
) {
    let pending = recorder.start(
        client_id,
        CheckerKvInput::Get {
            key: key.to_owned(),
        },
    );
    let result = cluster.read_index_get_from(node_id, key, read_id, 5);
    assert_eq!(result, ReadIndexKvResult::Timeout);
    recorder.finish_crashed(pending);
}

fn checker_input_from_op(op: &KvOp) -> CheckerKvInput {
    match op {
        KvOp::Get { key } => CheckerKvInput::Get { key: key.clone() },
        KvOp::Put { key, value } => CheckerKvInput::Put {
            key: key.clone(),
            value: value.clone(),
        },
        KvOp::Delete { key } => CheckerKvInput::Delete { key: key.clone() },
        KvOp::CompareAndSwap {
            key,
            expected,
            value,
        } => CheckerKvInput::CompareAndSwap {
            key: key.clone(),
            expected: expected.clone(),
            value: value.clone(),
        },
    }
}

fn checker_output_from_result(result: KvResult) -> CheckerKvOutput {
    match result {
        KvResult::Value(value) => CheckerKvOutput::Value { value },
        KvResult::PreviousValue(previous) => CheckerKvOutput::PreviousValue { previous },
        KvResult::CompareAndSwap { applied, previous } => {
            CheckerKvOutput::CompareAndSwap { applied, previous }
        }
    }
}
