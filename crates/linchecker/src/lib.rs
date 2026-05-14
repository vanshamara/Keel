#![forbid(unsafe_code)]

pub mod brute_force;
pub mod composition;
pub mod history;
pub mod models;
pub mod recorder;
pub mod viz;
pub mod wgl;

pub use brute_force::{brute_force_check, brute_force_check_history};
pub use composition::{check_p_compositional, group_by_key, KeyedInput};
pub use history::{
    history_from_json, history_to_json, HistoryOperation, Operation, OperationStatus,
};
pub use models::Model;
pub use recorder::{HistoryRecorder, PendingOperation};
pub use viz::{render_failure_svg, timeline_events, TimelineEvent};
pub use wgl::{check as wgl_check, check_operations as wgl_check_operations, WglError};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Verdict {
    Linearizable,
    NotLinearizable,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composition::group_by_key;
    use crate::models::{KvInput, KvModel, KvOutput, Register, RegisterInput};

    #[test]
    fn brute_force_accepts_linearizable_history() {
        let history = vec![
            Operation {
                id: 1,
                client_id: 1,
                call_ts: 1,
                return_ts: 2,
                input: RegisterInput::Write { value: 5 },
                output: 5,
            },
            Operation {
                id: 2,
                client_id: 2,
                call_ts: 3,
                return_ts: 4,
                input: RegisterInput::Read,
                output: 5,
            },
        ];

        assert_eq!(
            brute_force_check(&Register, &history),
            Verdict::Linearizable
        );
    }

    #[test]
    fn brute_force_rejects_stale_read_after_completed_write() {
        let history = vec![
            Operation {
                id: 1,
                client_id: 1,
                call_ts: 1,
                return_ts: 2,
                input: RegisterInput::Write { value: 5 },
                output: 5,
            },
            Operation {
                id: 2,
                client_id: 2,
                call_ts: 3,
                return_ts: 4,
                input: RegisterInput::Read,
                output: 0,
            },
        ];

        assert_eq!(
            brute_force_check(&Register, &history),
            Verdict::NotLinearizable
        );
    }

    #[test]
    fn crashed_operation_may_take_effect_without_returning() {
        let history = vec![
            HistoryOperation::crashed(1, 1, 1, RegisterInput::Write { value: 5 }),
            HistoryOperation::returned(2, 2, 3, 4, RegisterInput::Read, 5),
        ];

        assert_eq!(
            brute_force_check_history(&Register, &history),
            Verdict::Linearizable
        );
    }

    #[test]
    fn crashed_operation_may_be_ignored() {
        let history = vec![
            HistoryOperation::crashed(1, 1, 1, RegisterInput::Write { value: 5 }),
            HistoryOperation::returned(2, 2, 3, 4, RegisterInput::Read, 0),
        ];

        assert_eq!(
            brute_force_check_history(&Register, &history),
            Verdict::Linearizable
        );
    }

    #[test]
    fn kv_model_accepts_single_key_history() {
        let history = vec![
            Operation {
                id: 1,
                client_id: 1,
                call_ts: 1,
                return_ts: 2,
                input: KvInput::Put {
                    key: "color".to_owned(),
                    value: b"blue".to_vec(),
                },
                output: KvOutput::PreviousValue { previous: None },
            },
            Operation {
                id: 2,
                client_id: 2,
                call_ts: 3,
                return_ts: 4,
                input: KvInput::CompareAndSwap {
                    key: "color".to_owned(),
                    expected: Some(b"blue".to_vec()),
                    value: b"green".to_vec(),
                },
                output: KvOutput::CompareAndSwap {
                    applied: true,
                    previous: Some(b"blue".to_vec()),
                },
            },
            Operation {
                id: 3,
                client_id: 3,
                call_ts: 5,
                return_ts: 6,
                input: KvInput::Get {
                    key: "color".to_owned(),
                },
                output: KvOutput::Value {
                    value: Some(b"green".to_vec()),
                },
            },
        ];

        assert_eq!(brute_force_check(&KvModel, &history), Verdict::Linearizable);
    }

    #[test]
    fn json_history_round_trips_kv_operations() {
        let history = vec![
            HistoryOperation::returned(
                1,
                7,
                10,
                20,
                KvInput::Put {
                    key: "fruit".to_owned(),
                    value: b"pear".to_vec(),
                },
                KvOutput::PreviousValue { previous: None },
            ),
            HistoryOperation::crashed(
                2,
                8,
                30,
                KvInput::Delete {
                    key: "fruit".to_owned(),
                },
            ),
        ];

        let encoded = history_to_json(&history).expect("history should encode as json");
        let decoded: Vec<HistoryOperation<KvInput, KvOutput>> =
            history_from_json(&encoded).expect("history should decode from json");

        assert_eq!(decoded, history);
    }

    #[test]
    fn composition_groups_kv_operations_by_key() {
        let history = vec![
            HistoryOperation::returned(
                1,
                1,
                1,
                2,
                KvInput::Put {
                    key: "a".to_owned(),
                    value: vec![1],
                },
                KvOutput::PreviousValue { previous: None },
            ),
            HistoryOperation::returned(
                2,
                1,
                3,
                4,
                KvInput::Get {
                    key: "b".to_owned(),
                },
                KvOutput::Value { value: None },
            ),
        ];

        let grouped_history = group_by_key(&history);

        assert_eq!(grouped_history.get("a").expect("key a").len(), 1);
        assert_eq!(grouped_history.get("b").expect("key b").len(), 1);
    }
}
