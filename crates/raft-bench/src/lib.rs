#![forbid(unsafe_code)]

use std::fmt;
use std::str::FromStr;
use std::time::{Duration, Instant};

use raft_transport::{
    ClientKvCommand, ClientKvCommandOutcome, ClientKvOp, ClientReadIndexGet,
    ClientReadIndexOutcome, GrpcKvClient, KvServiceError, StaticClusterConfig,
};
use tokio::task::JoinError;

const DEFAULT_MAX_ATTEMPTS: usize = 12;
const DEFAULT_RETRY_DELAY: Duration = Duration::from_millis(25);
const DEFAULT_CLIENT_ID_BASE: u64 = 100_000;
const READ_PRELOAD_LIMIT: usize = 1_024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkloadKind {
    SequentialPuts,
    ConcurrentPuts,
    LinearizableReads,
    MixedReadWrite,
}

impl FromStr for WorkloadKind {
    type Err = WorkloadParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "sequential-put" | "sequential-puts" | "seq-put" => Ok(Self::SequentialPuts),
            "concurrent-put" | "concurrent-puts" | "conc-put" => Ok(Self::ConcurrentPuts),
            "linearizable-read" | "linearizable-reads" | "read" | "reads" => {
                Ok(Self::LinearizableReads)
            }
            "mixed" | "mixed-read-write" => Ok(Self::MixedReadWrite),
            other => Err(WorkloadParseError {
                value: other.to_owned(),
            }),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkloadParseError {
    value: String,
}

impl fmt::Display for WorkloadParseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "unknown workload kind '{}'", self.value)
    }
}

impl std::error::Error for WorkloadParseError {}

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

    pub fn sequential_puts(operations: usize) -> Self {
        Self {
            kind: WorkloadKind::SequentialPuts,
            operations,
            connections: 1,
            clients: 1,
            key_bytes: 16,
            value_bytes: 256,
        }
    }

    pub fn concurrent_puts(operations: usize, clients: usize) -> Self {
        Self {
            kind: WorkloadKind::ConcurrentPuts,
            operations,
            connections: clients.max(1),
            clients: clients.max(1),
            key_bytes: 16,
            value_bytes: 256,
        }
    }

    pub fn linearizable_reads(operations: usize, clients: usize) -> Self {
        Self {
            kind: WorkloadKind::LinearizableReads,
            operations,
            connections: clients.max(1),
            clients: clients.max(1),
            key_bytes: 16,
            value_bytes: 256,
        }
    }

    pub fn mixed_read_write(operations: usize, clients: usize) -> Self {
        Self {
            kind: WorkloadKind::MixedReadWrite,
            operations,
            connections: clients.max(1),
            clients: clients.max(1),
            key_bytes: 16,
            value_bytes: 256,
        }
    }

    pub fn with_operations(mut self, operations: usize) -> Self {
        self.operations = operations;
        self
    }

    pub fn with_clients(mut self, clients: usize) -> Self {
        let normalized_clients = clients.max(1);
        self.clients = normalized_clients;
        self.connections = self.connections.max(normalized_clients);
        self
    }

    pub fn with_connections(mut self, connections: usize) -> Self {
        self.connections = connections.max(1);
        self
    }

    pub fn with_key_bytes(mut self, key_bytes: usize) -> Self {
        self.key_bytes = key_bytes.max(1);
        self
    }

    pub fn with_value_bytes(mut self, value_bytes: usize) -> Self {
        self.value_bytes = value_bytes;
        self
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BenchmarkConfig {
    pub workload: Workload,
    pub max_attempts: usize,
    pub retry_delay: Duration,
    pub client_id_base: u64,
}

impl BenchmarkConfig {
    pub fn new(workload: Workload) -> Self {
        Self {
            workload,
            max_attempts: DEFAULT_MAX_ATTEMPTS,
            retry_delay: DEFAULT_RETRY_DELAY,
            client_id_base: DEFAULT_CLIENT_ID_BASE,
        }
    }

    pub fn with_max_attempts(mut self, max_attempts: usize) -> Self {
        self.max_attempts = max_attempts.max(1);
        self
    }

    pub fn with_client_id_base(mut self, client_id_base: u64) -> Self {
        self.client_id_base = client_id_base;
        self
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BenchmarkReport {
    pub workload: Workload,
    pub successful_operations: usize,
    pub elapsed: Duration,
    pub latency: LatencySummary,
    pub read_latency: Option<LatencySummary>,
    pub write_latency: Option<LatencySummary>,
}

impl BenchmarkReport {
    pub fn throughput_ops_per_second(&self) -> f64 {
        if self.elapsed.is_zero() {
            return self.successful_operations as f64;
        }

        self.successful_operations as f64 / self.elapsed.as_secs_f64()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LatencySummary {
    pub count: usize,
    pub min: Duration,
    pub avg: Duration,
    pub p50: Duration,
    pub p95: Duration,
    pub p99: Duration,
    pub max: Duration,
}

impl LatencySummary {
    pub fn from_samples(samples: &[Duration]) -> Self {
        if samples.is_empty() {
            return Self {
                count: 0,
                min: Duration::ZERO,
                avg: Duration::ZERO,
                p50: Duration::ZERO,
                p95: Duration::ZERO,
                p99: Duration::ZERO,
                max: Duration::ZERO,
            };
        }

        let mut sorted_samples = samples.to_vec();
        sorted_samples.sort();

        let total_nanos: u128 = sorted_samples.iter().map(Duration::as_nanos).sum();
        let avg_nanos = total_nanos / sorted_samples.len() as u128;

        Self {
            count: sorted_samples.len(),
            min: sorted_samples[0],
            avg: Duration::from_nanos(avg_nanos.min(u64::MAX as u128) as u64),
            p50: percentile(&sorted_samples, 50),
            p95: percentile(&sorted_samples, 95),
            p99: percentile(&sorted_samples, 99),
            max: sorted_samples[sorted_samples.len() - 1],
        }
    }
}

#[derive(Debug)]
pub enum BenchError {
    NoPeers,
    OperationExhausted {
        attempts: usize,
        last_status: String,
    },
    StaleSequence {
        client_id: u64,
        sequence: u64,
        last_sequence: u64,
    },
    Transport(KvServiceError),
    WorkerJoin(String),
}

impl fmt::Display for BenchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoPeers => write!(formatter, "cluster config has no peers"),
            Self::OperationExhausted {
                attempts,
                last_status,
            } => write!(
                formatter,
                "operation exhausted {attempts} attempts; last status: {last_status}"
            ),
            Self::StaleSequence {
                client_id,
                sequence,
                last_sequence,
            } => write!(
                formatter,
                "stale sequence for client {client_id}: sent={sequence}, last_seen={last_sequence}"
            ),
            Self::Transport(error) => write!(formatter, "{error}"),
            Self::WorkerJoin(error) => write!(formatter, "benchmark worker failed: {error}"),
        }
    }
}

impl std::error::Error for BenchError {}

impl From<KvServiceError> for BenchError {
    fn from(error: KvServiceError) -> Self {
        Self::Transport(error)
    }
}

impl From<JoinError> for BenchError {
    fn from(error: JoinError) -> Self {
        Self::WorkerJoin(error.to_string())
    }
}

pub async fn run_benchmark(
    cluster_config: StaticClusterConfig,
    config: BenchmarkConfig,
) -> Result<BenchmarkReport, BenchError> {
    if cluster_config.peers.is_empty() {
        return Err(BenchError::NoPeers);
    }

    match config.workload.kind {
        WorkloadKind::SequentialPuts => run_sequential_puts(cluster_config, config).await,
        WorkloadKind::ConcurrentPuts => run_concurrent_puts(cluster_config, config).await,
        WorkloadKind::LinearizableReads => run_linearizable_reads(cluster_config, config).await,
        WorkloadKind::MixedReadWrite => run_mixed_read_write(cluster_config, config).await,
    }
}

fn make_key(prefix: &str, operation_index: usize, key_bytes: usize) -> String {
    let mut key = format!("{prefix}-{operation_index:020}");

    while key.len() < key_bytes {
        key.push('k');
    }

    key
}

fn make_value(operation_index: usize, value_bytes: usize) -> Vec<u8> {
    let mut value = Vec::with_capacity(value_bytes);

    for byte_index in 0..value_bytes {
        value.push(((operation_index + byte_index) % 251) as u8);
    }

    value
}

fn percentile(sorted_samples: &[Duration], percentile_value: usize) -> Duration {
    let last_index = sorted_samples.len() - 1;
    let rank = percentile_value * last_index;
    let index = rank.div_ceil(100);

    sorted_samples[index.min(last_index)]
}

async fn run_sequential_puts(
    cluster_config: StaticClusterConfig,
    config: BenchmarkConfig,
) -> Result<BenchmarkReport, BenchError> {
    let mut worker = BenchmarkWorker::new(cluster_config);
    let mut write_latencies = Vec::with_capacity(config.workload.operations);
    let start_time = Instant::now();

    for operation_index in 0..config.workload.operations {
        let operation_start = Instant::now();
        let command = ClientKvCommand {
            client_id: config.client_id_base,
            sequence: operation_index as u64 + 1,
            op: ClientKvOp::Put {
                key: make_key("seq-put", operation_index, config.workload.key_bytes),
                value: make_value(operation_index, config.workload.value_bytes),
            },
        };

        worker.submit_command(command, &config).await?;
        write_latencies.push(operation_start.elapsed());
    }

    Ok(report_from_operation_latencies(
        config.workload,
        start_time.elapsed(),
        Vec::new(),
        write_latencies,
    ))
}

async fn run_concurrent_puts(
    cluster_config: StaticClusterConfig,
    config: BenchmarkConfig,
) -> Result<BenchmarkReport, BenchError> {
    let worker_count = config.workload.clients.max(1);
    let start_time = Instant::now();
    let mut handles = Vec::with_capacity(worker_count);

    for worker_index in 0..worker_count {
        let worker_config = config.clone();
        let worker_cluster = cluster_config.clone();
        handles.push(tokio::spawn(async move {
            let mut worker = BenchmarkWorker::new(worker_cluster);
            let mut latencies = Vec::new();
            let operation_count = operations_for_worker(
                worker_config.workload.operations,
                worker_count,
                worker_index,
            );

            for local_index in 0..operation_count {
                let operation_index = worker_index + local_index * worker_count;
                let operation_start = Instant::now();
                let command = ClientKvCommand {
                    client_id: worker_config.client_id_base + worker_index as u64,
                    sequence: local_index as u64 + 1,
                    op: ClientKvOp::Put {
                        key: make_key(
                            "conc-put",
                            operation_index,
                            worker_config.workload.key_bytes,
                        ),
                        value: make_value(operation_index, worker_config.workload.value_bytes),
                    },
                };

                worker.submit_command(command, &worker_config).await?;
                latencies.push(operation_start.elapsed());
            }

            Ok::<Vec<Duration>, BenchError>(latencies)
        }));
    }

    let mut write_latencies = Vec::with_capacity(config.workload.operations);
    for handle in handles {
        write_latencies.extend(handle.await??);
    }

    Ok(report_from_operation_latencies(
        config.workload,
        start_time.elapsed(),
        Vec::new(),
        write_latencies,
    ))
}

async fn run_linearizable_reads(
    cluster_config: StaticClusterConfig,
    config: BenchmarkConfig,
) -> Result<BenchmarkReport, BenchError> {
    let preload_count = config.workload.operations.clamp(1, READ_PRELOAD_LIMIT);
    preload_read_keys(&cluster_config, &config, preload_count).await?;

    let worker_count = config.workload.clients.max(1);
    let start_time = Instant::now();
    let mut handles = Vec::with_capacity(worker_count);

    for worker_index in 0..worker_count {
        let worker_config = config.clone();
        let worker_cluster = cluster_config.clone();
        handles.push(tokio::spawn(async move {
            let mut worker = BenchmarkWorker::new(worker_cluster);
            let mut latencies = Vec::new();
            let operation_count = operations_for_worker(
                worker_config.workload.operations,
                worker_count,
                worker_index,
            );

            for local_index in 0..operation_count {
                let operation_index = worker_index + local_index * worker_count;
                let key_index = operation_index % preload_count;
                let operation_start = Instant::now();
                let read_request = ClientReadIndexGet {
                    key: make_key("read-key", key_index, worker_config.workload.key_bytes),
                    read_id: worker_config.client_id_base + 10_000_000 + operation_index as u64,
                };

                worker.read_index_get(read_request, &worker_config).await?;
                latencies.push(operation_start.elapsed());
            }

            Ok::<Vec<Duration>, BenchError>(latencies)
        }));
    }

    let mut read_latencies = Vec::with_capacity(config.workload.operations);
    for handle in handles {
        read_latencies.extend(handle.await??);
    }

    Ok(report_from_operation_latencies(
        config.workload,
        start_time.elapsed(),
        read_latencies,
        Vec::new(),
    ))
}

async fn run_mixed_read_write(
    cluster_config: StaticClusterConfig,
    config: BenchmarkConfig,
) -> Result<BenchmarkReport, BenchError> {
    let preload_count = config.workload.operations.clamp(1, READ_PRELOAD_LIMIT);
    preload_mixed_keys(&cluster_config, &config, preload_count).await?;

    let worker_count = config.workload.clients.max(1);
    let start_time = Instant::now();
    let mut handles = Vec::with_capacity(worker_count);

    for worker_index in 0..worker_count {
        let worker_config = config.clone();
        let worker_cluster = cluster_config.clone();
        handles.push(tokio::spawn(async move {
            let mut worker = BenchmarkWorker::new(worker_cluster);
            let mut read_latencies = Vec::new();
            let mut write_latencies = Vec::new();
            let operation_count = operations_for_worker(
                worker_config.workload.operations,
                worker_count,
                worker_index,
            );
            let mut write_sequence = 1_u64;

            for local_index in 0..operation_count {
                let operation_index = worker_index + local_index * worker_count;
                let key_index = operation_index % preload_count;
                let operation_start = Instant::now();

                if operation_index.is_multiple_of(2) {
                    let read_request = ClientReadIndexGet {
                        key: make_key("mixed-key", key_index, worker_config.workload.key_bytes),
                        read_id: worker_config.client_id_base + 30_000_000 + operation_index as u64,
                    };

                    worker.read_index_get(read_request, &worker_config).await?;
                    read_latencies.push(operation_start.elapsed());
                } else {
                    let command = ClientKvCommand {
                        client_id: worker_config.client_id_base + worker_index as u64,
                        sequence: write_sequence,
                        op: ClientKvOp::Put {
                            key: make_key("mixed-key", key_index, worker_config.workload.key_bytes),
                            value: make_value(operation_index, worker_config.workload.value_bytes),
                        },
                    };

                    write_sequence += 1;
                    worker.submit_command(command, &worker_config).await?;
                    write_latencies.push(operation_start.elapsed());
                }
            }

            Ok::<(Vec<Duration>, Vec<Duration>), BenchError>((read_latencies, write_latencies))
        }));
    }

    let mut read_latencies = Vec::with_capacity(config.workload.operations / 2);
    let mut write_latencies = Vec::with_capacity(config.workload.operations / 2);
    for handle in handles {
        let (worker_read_latencies, worker_write_latencies) = handle.await??;
        read_latencies.extend(worker_read_latencies);
        write_latencies.extend(worker_write_latencies);
    }

    Ok(report_from_operation_latencies(
        config.workload,
        start_time.elapsed(),
        read_latencies,
        write_latencies,
    ))
}

async fn preload_read_keys(
    cluster_config: &StaticClusterConfig,
    config: &BenchmarkConfig,
    preload_count: usize,
) -> Result<(), BenchError> {
    let mut worker = BenchmarkWorker::new(cluster_config.clone());

    for key_index in 0..preload_count {
        let command = ClientKvCommand {
            client_id: config.client_id_base + 20_000_000,
            sequence: key_index as u64 + 1,
            op: ClientKvOp::Put {
                key: make_key("read-key", key_index, config.workload.key_bytes),
                value: make_value(key_index, config.workload.value_bytes),
            },
        };

        worker.submit_command(command, config).await?;
    }

    Ok(())
}

async fn preload_mixed_keys(
    cluster_config: &StaticClusterConfig,
    config: &BenchmarkConfig,
    preload_count: usize,
) -> Result<(), BenchError> {
    let mut worker = BenchmarkWorker::new(cluster_config.clone());

    for key_index in 0..preload_count {
        let command = ClientKvCommand {
            client_id: config.client_id_base + 40_000_000,
            sequence: key_index as u64 + 1,
            op: ClientKvOp::Put {
                key: make_key("mixed-key", key_index, config.workload.key_bytes),
                value: make_value(key_index, config.workload.value_bytes),
            },
        };

        worker.submit_command(command, config).await?;
    }

    Ok(())
}

fn operations_for_worker(
    total_operations: usize,
    worker_count: usize,
    worker_index: usize,
) -> usize {
    if worker_index >= total_operations {
        return 0;
    }

    1 + (total_operations - 1 - worker_index) / worker_count
}

fn report_from_operation_latencies(
    workload: Workload,
    elapsed: Duration,
    read_latencies: Vec<Duration>,
    write_latencies: Vec<Duration>,
) -> BenchmarkReport {
    let mut all_latencies = Vec::with_capacity(read_latencies.len() + write_latencies.len());
    all_latencies.extend(read_latencies.iter().copied());
    all_latencies.extend(write_latencies.iter().copied());

    let read_latency = if read_latencies.is_empty() {
        None
    } else {
        Some(LatencySummary::from_samples(&read_latencies))
    };
    let write_latency = if write_latencies.is_empty() {
        None
    } else {
        Some(LatencySummary::from_samples(&write_latencies))
    };

    BenchmarkReport {
        workload,
        successful_operations: all_latencies.len(),
        elapsed,
        latency: LatencySummary::from_samples(&all_latencies),
        read_latency,
        write_latency,
    }
}

struct BenchmarkWorker {
    cluster_config: StaticClusterConfig,
    target_peer_index: usize,
    connected_client: Option<GrpcKvClient>,
}

impl BenchmarkWorker {
    fn new(cluster_config: StaticClusterConfig) -> Self {
        Self {
            cluster_config,
            target_peer_index: 0,
            connected_client: None,
        }
    }

    async fn submit_command(
        &mut self,
        command: ClientKvCommand,
        config: &BenchmarkConfig,
    ) -> Result<ClientKvCommandOutcome, BenchError> {
        let mut last_status = String::from("no attempt made");

        for _attempt in 0..config.max_attempts {
            self.ensure_connected().await?;

            let send_result = self
                .connected_client
                .as_mut()
                .expect("client should be connected")
                .send_command(command.clone())
                .await;

            match send_result {
                Ok(ClientKvCommandOutcome::NotLeader { leader_id }) => {
                    self.follow_leader_hint(leader_id);
                    last_status = format!("not leader, hint={leader_id:?}");
                    tokio::time::sleep(config.retry_delay).await;
                }
                Ok(ClientKvCommandOutcome::StaleSequence {
                    client_id,
                    sequence,
                    last_sequence,
                }) => {
                    return Err(BenchError::StaleSequence {
                        client_id,
                        sequence,
                        last_sequence,
                    });
                }
                Ok(outcome) => return Ok(outcome),
                Err(error) => {
                    last_status = error.to_string();
                    self.advance_peer();
                    tokio::time::sleep(config.retry_delay).await;
                }
            }
        }

        Err(BenchError::OperationExhausted {
            attempts: config.max_attempts,
            last_status,
        })
    }

    async fn read_index_get(
        &mut self,
        request: ClientReadIndexGet,
        config: &BenchmarkConfig,
    ) -> Result<ClientReadIndexOutcome, BenchError> {
        let mut last_status = String::from("no attempt made");

        for _attempt in 0..config.max_attempts {
            self.ensure_connected().await?;

            let send_result = self
                .connected_client
                .as_mut()
                .expect("client should be connected")
                .send_read_index_get(request.clone())
                .await;

            match send_result {
                Ok(ClientReadIndexOutcome::NotLeader { leader_id }) => {
                    self.follow_leader_hint(leader_id);
                    last_status = format!("not leader, hint={leader_id:?}");
                    tokio::time::sleep(config.retry_delay).await;
                }
                Ok(outcome) => return Ok(outcome),
                Err(error) => {
                    last_status = error.to_string();
                    self.advance_peer();
                    tokio::time::sleep(config.retry_delay).await;
                }
            }
        }

        Err(BenchError::OperationExhausted {
            attempts: config.max_attempts,
            last_status,
        })
    }

    async fn ensure_connected(&mut self) -> Result<(), BenchError> {
        if self.connected_client.is_some() {
            return Ok(());
        }

        let peer = &self.cluster_config.peers[self.target_peer_index];
        let client = GrpcKvClient::connect(peer.uri.clone()).await?;
        self.connected_client = Some(client);

        Ok(())
    }

    fn follow_leader_hint(&mut self, leader_id: Option<u64>) {
        if let Some(hint) = leader_id {
            if let Some(peer_index) = self
                .cluster_config
                .peers
                .iter()
                .position(|peer| peer.node_id == hint)
            {
                self.target_peer_index = peer_index;
                self.connected_client = None;
                return;
            }
        }

        self.advance_peer();
    }

    fn advance_peer(&mut self) {
        self.target_peer_index = (self.target_peer_index + 1) % self.cluster_config.peers.len();
        self.connected_client = None;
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

    #[test]
    fn workload_kind_parses_cli_names() {
        assert_eq!(
            "sequential-put".parse::<WorkloadKind>(),
            Ok(WorkloadKind::SequentialPuts)
        );
        assert_eq!(
            "concurrent-puts".parse::<WorkloadKind>(),
            Ok(WorkloadKind::ConcurrentPuts)
        );
        assert_eq!(
            "linearizable-read".parse::<WorkloadKind>(),
            Ok(WorkloadKind::LinearizableReads)
        );
        assert_eq!(
            "mixed".parse::<WorkloadKind>(),
            Ok(WorkloadKind::MixedReadWrite)
        );
    }

    #[test]
    fn key_generation_preserves_uniqueness_and_minimum_size() {
        let first_key = make_key("bench", 1, 48);
        let second_key = make_key("bench", 2, 48);

        assert_ne!(first_key, second_key);
        assert!(first_key.len() >= 48);
        assert!(second_key.len() >= 48);
    }

    #[test]
    fn latency_summary_computes_percentiles() {
        let samples = vec![
            Duration::from_micros(10),
            Duration::from_micros(20),
            Duration::from_micros(30),
            Duration::from_micros(40),
        ];

        let summary = LatencySummary::from_samples(&samples);

        assert_eq!(summary.count, 4);
        assert_eq!(summary.min, Duration::from_micros(10));
        assert_eq!(summary.p50, Duration::from_micros(30));
        assert_eq!(summary.p95, Duration::from_micros(40));
        assert_eq!(summary.max, Duration::from_micros(40));
    }

    #[test]
    fn worker_operation_distribution_covers_all_operations() {
        let total: usize = (0..4)
            .map(|worker_index| operations_for_worker(10, 4, worker_index))
            .sum();

        assert_eq!(total, 10);
        assert_eq!(operations_for_worker(2, 4, 3), 0);
    }

    #[test]
    fn report_tracks_read_and_write_latency_breakdowns() {
        let report = report_from_operation_latencies(
            Workload::mixed_read_write(4, 2),
            Duration::from_millis(10),
            vec![Duration::from_micros(10), Duration::from_micros(20)],
            vec![Duration::from_micros(30), Duration::from_micros(40)],
        );

        assert_eq!(report.successful_operations, 4);
        assert_eq!(report.latency.count, 4);
        assert_eq!(report.read_latency.expect("read summary").count, 2);
        assert_eq!(report.write_latency.expect("write summary").count, 2);
    }
}
