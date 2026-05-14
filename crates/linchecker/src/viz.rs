use crate::history::HistoryOperation;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TimelineEvent {
    pub operation_id: u64,
    pub client_id: u64,
    pub call_ts: u64,
    pub return_ts: Option<u64>,
}

pub fn timeline_events<I, O>(history: &[HistoryOperation<I, O>]) -> Vec<TimelineEvent> {
    history
        .iter()
        .map(|operation| TimelineEvent {
            operation_id: operation.id,
            client_id: operation.client_id,
            call_ts: operation.call_ts,
            return_ts: operation.return_ts,
        })
        .collect()
}
