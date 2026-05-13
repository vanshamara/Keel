#![forbid(unsafe_code)]

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkloadKind {
    SequentialPuts,
    ConcurrentPuts,
    LinearizableReads,
    MixedReadWrite,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Workload {
    pub kind: WorkloadKind,
    pub operations: usize,
    pub connections: usize,
    pub clients: usize,
    pub key_bytes: usize,
    pub value_bytes: usize,
}

impl Workload {
    pub fn etcd_sequential_put_baseline() -> Self {
        Self {
            kind: WorkloadKind::SequentialPuts,
            operations: 100_000,
            connections: 1,
            clients: 1,
            key_bytes: 8,
            value_bytes: 256,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn baseline_matches_project_plan() {
        let workload = Workload::etcd_sequential_put_baseline();

        assert_eq!(workload.operations, 100_000);
        assert_eq!(workload.connections, 1);
        assert_eq!(workload.clients, 1);
    }
}

