use std::collections::BTreeMap;
use std::hash::Hash;

use crate::history::HistoryOperation;
use crate::models::Model;
use crate::wgl;
use crate::wgl::WglError;
use crate::Verdict;

pub trait KeyedInput {
    fn key(&self) -> &str;
}

pub fn group_by_key<I, O>(
    history: &[HistoryOperation<I, O>],
) -> BTreeMap<String, Vec<HistoryOperation<I, O>>>
where
    I: KeyedInput + Clone,
    O: Clone,
{
    let mut operations_by_key = BTreeMap::new();

    for operation in history {
        operations_by_key
            .entry(operation.input.key().to_owned())
            .or_insert_with(Vec::new)
            .push(operation.clone());
    }

    operations_by_key
}

pub fn check_p_compositional<M>(
    model: &M,
    history: &[HistoryOperation<M::Input, M::Output>],
) -> Result<Verdict, WglError>
where
    M: Model,
    M::Input: KeyedInput + Clone,
    M::Output: Clone + Eq,
    M::State: Hash,
{
    let operations_by_key = group_by_key(history);

    for key_history in operations_by_key.values() {
        if wgl::check(model, key_history)? == Verdict::NotLinearizable {
            return Ok(Verdict::NotLinearizable);
        }
    }

    Ok(Verdict::Linearizable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::KvInput;
    use crate::models::KvModel;
    use crate::models::KvOutput;

    #[test]
    fn p_compositional_check_accepts_independent_key_histories() {
        let history = vec![
            HistoryOperation::returned(
                1,
                1,
                1,
                2,
                KvInput::Put {
                    key: "a".to_owned(),
                    value: b"one".to_vec(),
                },
                KvOutput::PreviousValue { previous: None },
            ),
            HistoryOperation::returned(
                2,
                2,
                1,
                2,
                KvInput::Put {
                    key: "b".to_owned(),
                    value: b"two".to_vec(),
                },
                KvOutput::PreviousValue { previous: None },
            ),
            HistoryOperation::returned(
                3,
                3,
                3,
                4,
                KvInput::Get {
                    key: "a".to_owned(),
                },
                KvOutput::Value {
                    value: Some(b"one".to_vec()),
                },
            ),
            HistoryOperation::returned(
                4,
                4,
                3,
                4,
                KvInput::Get {
                    key: "b".to_owned(),
                },
                KvOutput::Value {
                    value: Some(b"two".to_vec()),
                },
            ),
        ];

        assert_eq!(
            check_p_compositional(&KvModel, &history).expect("p-check should complete"),
            Verdict::Linearizable
        );
    }

    #[test]
    fn p_compositional_check_rejects_stale_single_key_read() {
        let history = vec![
            HistoryOperation::returned(
                1,
                1,
                1,
                2,
                KvInput::Put {
                    key: "a".to_owned(),
                    value: b"one".to_vec(),
                },
                KvOutput::PreviousValue { previous: None },
            ),
            HistoryOperation::returned(
                2,
                2,
                3,
                4,
                KvInput::Get {
                    key: "a".to_owned(),
                },
                KvOutput::Value { value: None },
            ),
        ];

        assert_eq!(
            check_p_compositional(&KvModel, &history).expect("p-check should complete"),
            Verdict::NotLinearizable
        );
    }
}
