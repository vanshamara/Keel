use std::collections::BTreeMap;

use crate::history::HistoryOperation;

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
