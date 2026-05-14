use crate::history::HistoryOperation;

#[derive(Clone, Debug)]
pub struct PendingOperation<I> {
    id: u64,
    client_id: u64,
    call_ts: u64,
    input: I,
}

#[derive(Clone, Debug)]
pub struct HistoryRecorder<I, O> {
    next_id: u64,
    next_ts: u64,
    operations: Vec<HistoryOperation<I, O>>,
}

impl<I, O> HistoryRecorder<I, O> {
    pub fn new() -> Self {
        Self {
            next_id: 1,
            next_ts: 1,
            operations: Vec::new(),
        }
    }

    pub fn start(&mut self, client_id: u64, input: I) -> PendingOperation<I> {
        let pending = PendingOperation {
            id: self.next_id,
            client_id,
            call_ts: self.next_ts,
            input,
        };

        self.next_id += 1;
        self.next_ts += 1;

        pending
    }

    pub fn finish_returned(&mut self, pending: PendingOperation<I>, output: O) {
        let return_ts = self.next_ts;
        self.next_ts += 1;

        self.operations.push(HistoryOperation::returned(
            pending.id,
            pending.client_id,
            pending.call_ts,
            return_ts,
            pending.input,
            output,
        ));
    }

    pub fn finish_crashed(&mut self, pending: PendingOperation<I>) {
        self.operations.push(HistoryOperation::crashed(
            pending.id,
            pending.client_id,
            pending.call_ts,
            pending.input,
        ));
    }

    pub fn record_returned(&mut self, client_id: u64, input: I, output: O) {
        let pending = self.start(client_id, input);
        self.finish_returned(pending, output);
    }

    pub fn record_crashed(&mut self, client_id: u64, input: I) {
        let pending = self.start(client_id, input);
        self.finish_crashed(pending);
    }

    pub fn history(&self) -> &[HistoryOperation<I, O>] {
        &self.operations
    }

    pub fn into_history(self) -> Vec<HistoryOperation<I, O>> {
        self.operations
    }
}

impl<I, O> Default for HistoryRecorder<I, O> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recorder_assigns_monotonic_ids_and_timestamps() {
        let mut recorder = HistoryRecorder::new();

        recorder.record_returned(10, "put", "ok");
        recorder.record_crashed(20, "get");

        let history = recorder.history();

        assert_eq!(history.len(), 2);
        assert_eq!(history[0].id, 1);
        assert_eq!(history[0].call_ts, 1);
        assert_eq!(history[0].return_ts, Some(2));
        assert_eq!(history[1].id, 2);
        assert_eq!(history[1].call_ts, 3);
        assert_eq!(history[1].return_ts, None);
    }
}
