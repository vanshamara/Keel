use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Operation<I, O> {
    pub id: u64,
    pub client_id: u64,
    pub call_ts: u64,
    pub return_ts: u64,
    pub input: I,
    pub output: O,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct HistoryOperation<I, O> {
    pub id: u64,
    pub client_id: u64,
    pub call_ts: u64,
    pub return_ts: Option<u64>,
    pub input: I,
    pub status: OperationStatus<O>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum OperationStatus<O> {
    Returned { output: O },
    Crashed,
}

impl<I, O> HistoryOperation<I, O> {
    pub fn returned(
        id: u64,
        client_id: u64,
        call_ts: u64,
        return_ts: u64,
        input: I,
        output: O,
    ) -> Self {
        Self {
            id,
            client_id,
            call_ts,
            return_ts: Some(return_ts),
            input,
            status: OperationStatus::Returned { output },
        }
    }

    pub fn crashed(id: u64, client_id: u64, call_ts: u64, input: I) -> Self {
        Self {
            id,
            client_id,
            call_ts,
            return_ts: None,
            input,
            status: OperationStatus::Crashed,
        }
    }

    pub fn is_returned(&self) -> bool {
        matches!(self.status, OperationStatus::Returned { .. })
    }

    pub fn returned_at(&self) -> Option<u64> {
        match self.status {
            OperationStatus::Returned { .. } => self.return_ts,
            OperationStatus::Crashed => None,
        }
    }
}

impl<I, O> From<Operation<I, O>> for HistoryOperation<I, O> {
    fn from(operation: Operation<I, O>) -> Self {
        Self::returned(
            operation.id,
            operation.client_id,
            operation.call_ts,
            operation.return_ts,
            operation.input,
            operation.output,
        )
    }
}

pub fn history_from_json<I, O>(
    encoded_history: &str,
) -> Result<Vec<HistoryOperation<I, O>>, serde_json::Error>
where
    I: for<'de> Deserialize<'de>,
    O: for<'de> Deserialize<'de>,
{
    serde_json::from_str(encoded_history)
}

pub fn history_to_json<I, O>(
    history: &[HistoryOperation<I, O>],
) -> Result<String, serde_json::Error>
where
    I: Serialize,
    O: Serialize,
{
    serde_json::to_string_pretty(history)
}
