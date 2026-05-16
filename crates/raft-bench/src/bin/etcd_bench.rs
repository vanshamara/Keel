use std::env;
use std::ffi::OsString;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use raft_bench::{BenchmarkReport, LatencySummary, Workload, WorkloadKind};
use tokio::task::JoinError;
use tonic::body::Body as BoxBody;
use tonic::codegen::{http, Body, Bytes, StdError};
use tonic::transport::{Channel, Endpoint};
use tonic_prost::ProstCodec;

const DEFAULT_ENDPOINTS: &str = "http://127.0.0.1:23791,http://127.0.0.1:23792,http://127.0.0.1:23793,http://127.0.0.1:23794,http://127.0.0.1:23795";
const DEFAULT_MAX_ATTEMPTS: usize = 12;
const DEFAULT_RETRY_DELAY: Duration = Duration::from_millis(25);
const READ_PRELOAD_LIMIT: usize = 1_024;

const USAGE: &str = "\
Usage:
  etcd-bench --endpoints <comma-separated urls> --workload <kind> [options]

Workloads:
  sequential-put        One client issuing Put operations serially.
  concurrent-put        Multiple clients issuing Put operations in parallel.
  linearizable-read     Multiple clients issuing linearizable Range requests.
  mixed                 50/50 linearizable Range and Put operations.

Options:
  --operations <n>      Operation count to measure. Default: 1000.
  --clients <n>         Logical client count. Default: workload-specific.
  --key-bytes <n>       Minimum generated key size. Default: 16.
  --value-bytes <n>     Generated value size for writes/preload. Default: 256.
  --max-attempts <n>    Retry attempts per operation. Default: 12.
";

#[derive(Debug)]
struct CliArgs {
    endpoints: Vec<String>,
    workload: Workload,
    max_attempts: usize,
}

#[derive(Clone, Debug)]
struct EtcdBenchConfig {
    workload: Workload,
    max_attempts: usize,
    retry_delay: Duration,
}

#[derive(Debug)]
enum EtcdBenchError {
    Usage(String),
    NoEndpoints,
    OperationExhausted {
        attempts: usize,
        last_status: String,
    },
    Transport(tonic::transport::Error),
    Status(tonic::Status),
    WorkerJoin(String),
}

impl std::fmt::Display for EtcdBenchError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Usage(message) => write!(formatter, "{message}\n\n{USAGE}"),
            Self::NoEndpoints => write!(formatter, "no etcd endpoints were provided"),
            Self::OperationExhausted {
                attempts,
                last_status,
            } => write!(
                formatter,
                "operation exhausted {attempts} attempts; last status: {last_status}"
            ),
            Self::Transport(error) => write!(formatter, "transport error: {error}"),
            Self::Status(error) => write!(formatter, "grpc status: {error}"),
            Self::WorkerJoin(error) => write!(formatter, "benchmark worker failed: {error}"),
        }
    }
}

impl std::error::Error for EtcdBenchError {}

impl From<tonic::transport::Error> for EtcdBenchError {
    fn from(error: tonic::transport::Error) -> Self {
        Self::Transport(error)
    }
}

impl From<tonic::Status> for EtcdBenchError {
    fn from(error: tonic::Status) -> Self {
        Self::Status(error)
    }
}

impl From<JoinError> for EtcdBenchError {
    fn from(error: JoinError) -> Self {
        Self::WorkerJoin(error.to_string())
    }
}

fn main() -> ExitCode {
    if help_requested(env::args_os().skip(1)) {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("etcd-bench: failed to build tokio runtime: {error}");
            return ExitCode::from(2);
        }
    };

    runtime.block_on(async {
        match run_cli().await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("etcd-bench: {error}");
                ExitCode::from(1)
            }
        }
    })
}

fn help_requested<I>(args: I) -> bool
where
    I: IntoIterator<Item = OsString>,
{
    args.into_iter().any(|arg| {
        let arg_text = arg.to_string_lossy();
        arg_text == "--help" || arg_text == "-h"
    })
}

async fn run_cli() -> Result<(), EtcdBenchError> {
    let args = parse_args(env::args_os().skip(1))?;
    let config = EtcdBenchConfig {
        workload: args.workload,
        max_attempts: args.max_attempts,
        retry_delay: DEFAULT_RETRY_DELAY,
    };

    let report = run_etcd_benchmark(args.endpoints, config).await?;
    print_report(&report);

    Ok(())
}

fn parse_args<I>(args: I) -> Result<CliArgs, EtcdBenchError>
where
    I: IntoIterator<Item = OsString>,
{
    let mut endpoints = parse_endpoints(DEFAULT_ENDPOINTS);
    let mut workload_kind = None;
    let mut operations = 1_000usize;
    let mut clients = None;
    let mut key_bytes = 16usize;
    let mut value_bytes = 256usize;
    let mut max_attempts = DEFAULT_MAX_ATTEMPTS;

    let mut iterator = args.into_iter();
    while let Some(arg) = iterator.next() {
        let arg_text = arg.to_string_lossy();
        match arg_text.as_ref() {
            "--endpoints" => {
                let value = next_string(&mut iterator, "--endpoints")?;
                endpoints = parse_endpoints(&value);
            }
            "--workload" => {
                let value = next_string(&mut iterator, "--workload")?;
                workload_kind = Some(
                    value
                        .parse::<WorkloadKind>()
                        .map_err(|error| EtcdBenchError::Usage(error.to_string()))?,
                );
            }
            "--operations" => {
                operations = parse_usize(&mut iterator, "--operations")?;
            }
            "--clients" => {
                clients = Some(parse_usize(&mut iterator, "--clients")?);
            }
            "--key-bytes" => {
                key_bytes = parse_usize(&mut iterator, "--key-bytes")?;
            }
            "--value-bytes" => {
                value_bytes = parse_usize(&mut iterator, "--value-bytes")?;
            }
            "--max-attempts" => {
                max_attempts = parse_usize(&mut iterator, "--max-attempts")?;
            }
            "--help" | "-h" => {
                return Err(EtcdBenchError::Usage(USAGE.to_owned()));
            }
            other => {
                return Err(EtcdBenchError::Usage(format!("unknown argument `{other}`")));
            }
        }
    }

    let Some(kind) = workload_kind else {
        return Err(EtcdBenchError::Usage("--workload is required".to_owned()));
    };

    if endpoints.is_empty() {
        return Err(EtcdBenchError::NoEndpoints);
    }

    let workload = build_workload(kind, operations, clients, key_bytes, value_bytes);

    Ok(CliArgs {
        endpoints,
        workload,
        max_attempts,
    })
}

fn parse_endpoints(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|endpoint| !endpoint.is_empty())
        .map(str::to_owned)
        .collect()
}

fn build_workload(
    kind: WorkloadKind,
    operations: usize,
    clients: Option<usize>,
    key_bytes: usize,
    value_bytes: usize,
) -> Workload {
    let default_clients = match kind {
        WorkloadKind::SequentialPuts => 1,
        WorkloadKind::ConcurrentPuts
        | WorkloadKind::LinearizableReads
        | WorkloadKind::MixedReadWrite => 8,
    };
    let client_count = clients.unwrap_or(default_clients);

    let base_workload = match kind {
        WorkloadKind::SequentialPuts => Workload::sequential_puts(operations),
        WorkloadKind::ConcurrentPuts => Workload::concurrent_puts(operations, client_count),
        WorkloadKind::LinearizableReads => Workload::linearizable_reads(operations, client_count),
        WorkloadKind::MixedReadWrite => Workload::mixed_read_write(operations, client_count),
    };

    base_workload
        .with_key_bytes(key_bytes)
        .with_value_bytes(value_bytes)
}

fn next_string<I>(iterator: &mut I, flag: &str) -> Result<String, EtcdBenchError>
where
    I: Iterator<Item = OsString>,
{
    let Some(value) = iterator.next() else {
        return Err(EtcdBenchError::Usage(format!("{flag} requires a value")));
    };

    Ok(value.to_string_lossy().into_owned())
}

fn parse_usize<I>(iterator: &mut I, flag: &str) -> Result<usize, EtcdBenchError>
where
    I: Iterator<Item = OsString>,
{
    let value = next_string(iterator, flag)?;
    value
        .parse::<usize>()
        .map_err(|_| EtcdBenchError::Usage(format!("{flag} expects a positive integer")))
}

async fn run_etcd_benchmark(
    endpoints: Vec<String>,
    config: EtcdBenchConfig,
) -> Result<BenchmarkReport, EtcdBenchError> {
    if endpoints.is_empty() {
        return Err(EtcdBenchError::NoEndpoints);
    }

    match config.workload.kind {
        WorkloadKind::SequentialPuts => run_sequential_puts(endpoints, config).await,
        WorkloadKind::ConcurrentPuts => run_concurrent_puts(endpoints, config).await,
        WorkloadKind::LinearizableReads => run_linearizable_reads(endpoints, config).await,
        WorkloadKind::MixedReadWrite => run_mixed_read_write(endpoints, config).await,
    }
}

async fn run_sequential_puts(
    endpoints: Vec<String>,
    config: EtcdBenchConfig,
) -> Result<BenchmarkReport, EtcdBenchError> {
    let mut worker = EtcdWorker::new(endpoints);
    let mut write_latencies = Vec::with_capacity(config.workload.operations);
    let start_time = Instant::now();

    for operation_index in 0..config.workload.operations {
        let operation_start = Instant::now();
        worker
            .put(
                make_key("etcd-seq-put", operation_index, config.workload.key_bytes),
                make_value(operation_index, config.workload.value_bytes),
                &config,
            )
            .await?;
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
    endpoints: Vec<String>,
    config: EtcdBenchConfig,
) -> Result<BenchmarkReport, EtcdBenchError> {
    let worker_count = config.workload.clients.max(1);
    let start_time = Instant::now();
    let mut handles = Vec::with_capacity(worker_count);

    for worker_index in 0..worker_count {
        let worker_config = config.clone();
        let worker_endpoints = endpoints.clone();
        handles.push(tokio::spawn(async move {
            let mut worker = EtcdWorker::new(worker_endpoints);
            let operation_count = operations_for_worker(
                worker_config.workload.operations,
                worker_count,
                worker_index,
            );
            let mut write_latencies = Vec::with_capacity(operation_count);

            for local_index in 0..operation_count {
                let operation_index = worker_index + local_index * worker_count;
                let operation_start = Instant::now();
                worker
                    .put(
                        make_key(
                            "etcd-conc-put",
                            operation_index,
                            worker_config.workload.key_bytes,
                        ),
                        make_value(operation_index, worker_config.workload.value_bytes),
                        &worker_config,
                    )
                    .await?;
                write_latencies.push(operation_start.elapsed());
            }

            Ok::<Vec<Duration>, EtcdBenchError>(write_latencies)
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
    endpoints: Vec<String>,
    config: EtcdBenchConfig,
) -> Result<BenchmarkReport, EtcdBenchError> {
    let preload_count = config.workload.operations.clamp(1, READ_PRELOAD_LIMIT);
    preload_keys(&endpoints, &config, "etcd-read-key", preload_count).await?;

    let worker_count = config.workload.clients.max(1);
    let start_time = Instant::now();
    let mut handles = Vec::with_capacity(worker_count);

    for worker_index in 0..worker_count {
        let worker_config = config.clone();
        let worker_endpoints = endpoints.clone();
        handles.push(tokio::spawn(async move {
            let mut worker = EtcdWorker::new(worker_endpoints);
            let operation_count = operations_for_worker(
                worker_config.workload.operations,
                worker_count,
                worker_index,
            );
            let mut read_latencies = Vec::with_capacity(operation_count);

            for local_index in 0..operation_count {
                let operation_index = worker_index + local_index * worker_count;
                let key_index = operation_index % preload_count;
                let operation_start = Instant::now();
                worker
                    .range(
                        make_key("etcd-read-key", key_index, worker_config.workload.key_bytes),
                        &worker_config,
                    )
                    .await?;
                read_latencies.push(operation_start.elapsed());
            }

            Ok::<Vec<Duration>, EtcdBenchError>(read_latencies)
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
    endpoints: Vec<String>,
    config: EtcdBenchConfig,
) -> Result<BenchmarkReport, EtcdBenchError> {
    let preload_count = config.workload.operations.clamp(1, READ_PRELOAD_LIMIT);
    preload_keys(&endpoints, &config, "etcd-mixed-key", preload_count).await?;

    let worker_count = config.workload.clients.max(1);
    let start_time = Instant::now();
    let mut handles = Vec::with_capacity(worker_count);

    for worker_index in 0..worker_count {
        let worker_config = config.clone();
        let worker_endpoints = endpoints.clone();
        handles.push(tokio::spawn(async move {
            let mut worker = EtcdWorker::new(worker_endpoints);
            let operation_count = operations_for_worker(
                worker_config.workload.operations,
                worker_count,
                worker_index,
            );
            let mut read_latencies = Vec::new();
            let mut write_latencies = Vec::new();

            for local_index in 0..operation_count {
                let operation_index = worker_index + local_index * worker_count;
                let key_index = operation_index % preload_count;
                let operation_start = Instant::now();

                if operation_index.is_multiple_of(2) {
                    worker
                        .range(
                            make_key(
                                "etcd-mixed-key",
                                key_index,
                                worker_config.workload.key_bytes,
                            ),
                            &worker_config,
                        )
                        .await?;
                    read_latencies.push(operation_start.elapsed());
                } else {
                    worker
                        .put(
                            make_key(
                                "etcd-mixed-key",
                                key_index,
                                worker_config.workload.key_bytes,
                            ),
                            make_value(operation_index, worker_config.workload.value_bytes),
                            &worker_config,
                        )
                        .await?;
                    write_latencies.push(operation_start.elapsed());
                }
            }

            Ok::<(Vec<Duration>, Vec<Duration>), EtcdBenchError>((read_latencies, write_latencies))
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

async fn preload_keys(
    endpoints: &[String],
    config: &EtcdBenchConfig,
    prefix: &str,
    preload_count: usize,
) -> Result<(), EtcdBenchError> {
    let mut worker = EtcdWorker::new(endpoints.to_vec());

    for key_index in 0..preload_count {
        worker
            .put(
                make_key(prefix, key_index, config.workload.key_bytes),
                make_value(key_index, config.workload.value_bytes),
                config,
            )
            .await?;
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

    let remaining = total_operations - worker_index;
    remaining.div_ceil(worker_count)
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

fn make_key(prefix: &str, operation_index: usize, key_bytes: usize) -> Vec<u8> {
    let mut key = format!("{prefix}-{operation_index:020}");

    while key.len() < key_bytes {
        key.push('k');
    }

    key.into_bytes()
}

fn make_value(operation_index: usize, value_bytes: usize) -> Vec<u8> {
    let mut value = Vec::with_capacity(value_bytes);

    for byte_index in 0..value_bytes {
        value.push(((operation_index + byte_index) % 251) as u8);
    }

    value
}

#[derive(Debug)]
struct EtcdWorker {
    endpoints: Vec<String>,
    target_endpoint_index: usize,
    connected_client: Option<KvClient<Channel>>,
}

impl EtcdWorker {
    fn new(endpoints: Vec<String>) -> Self {
        Self {
            endpoints,
            target_endpoint_index: 0,
            connected_client: None,
        }
    }

    async fn put(
        &mut self,
        key: Vec<u8>,
        value: Vec<u8>,
        config: &EtcdBenchConfig,
    ) -> Result<PutResponse, EtcdBenchError> {
        let mut last_status = String::from("not attempted");

        for _ in 0..config.max_attempts {
            self.ensure_connected().await?;

            let request = PutRequest {
                key: key.clone(),
                value: value.clone(),
                lease: 0,
                prev_kv: false,
                ignore_value: false,
                ignore_lease: false,
            };
            let send_result = self
                .connected_client
                .as_mut()
                .expect("client should be connected")
                .put(request)
                .await;

            match send_result {
                Ok(response) => return Ok(response.into_inner()),
                Err(error) => {
                    last_status = error.to_string();
                    self.advance_endpoint();
                    tokio::time::sleep(config.retry_delay).await;
                }
            }
        }

        Err(EtcdBenchError::OperationExhausted {
            attempts: config.max_attempts,
            last_status,
        })
    }

    async fn range(
        &mut self,
        key: Vec<u8>,
        config: &EtcdBenchConfig,
    ) -> Result<RangeResponse, EtcdBenchError> {
        let mut last_status = String::from("not attempted");

        for _ in 0..config.max_attempts {
            self.ensure_connected().await?;

            let request = RangeRequest {
                key: key.clone(),
                range_end: Vec::new(),
                limit: 1,
                revision: 0,
                sort_order: 0,
                sort_target: 0,
                serializable: false,
                keys_only: false,
                count_only: false,
                min_mod_revision: 0,
                max_mod_revision: 0,
                min_create_revision: 0,
                max_create_revision: 0,
            };
            let send_result = self
                .connected_client
                .as_mut()
                .expect("client should be connected")
                .range(request)
                .await;

            match send_result {
                Ok(response) => return Ok(response.into_inner()),
                Err(error) => {
                    last_status = error.to_string();
                    self.advance_endpoint();
                    tokio::time::sleep(config.retry_delay).await;
                }
            }
        }

        Err(EtcdBenchError::OperationExhausted {
            attempts: config.max_attempts,
            last_status,
        })
    }

    async fn ensure_connected(&mut self) -> Result<(), EtcdBenchError> {
        if self.connected_client.is_some() {
            return Ok(());
        }

        if self.endpoints.is_empty() {
            return Err(EtcdBenchError::NoEndpoints);
        }

        let endpoint = self.endpoints[self.target_endpoint_index].clone();
        let client = KvClient::connect(endpoint).await?;
        self.connected_client = Some(client);

        Ok(())
    }

    fn advance_endpoint(&mut self) {
        self.target_endpoint_index = (self.target_endpoint_index + 1) % self.endpoints.len();
        self.connected_client = None;
    }
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct ResponseHeader {
    #[prost(uint64, tag = "1")]
    pub cluster_id: u64,
    #[prost(uint64, tag = "2")]
    pub member_id: u64,
    #[prost(int64, tag = "3")]
    pub revision: i64,
    #[prost(uint64, tag = "4")]
    pub raft_term: u64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct KeyValue {
    #[prost(bytes = "vec", tag = "1")]
    pub key: Vec<u8>,
    #[prost(int64, tag = "2")]
    pub create_revision: i64,
    #[prost(int64, tag = "3")]
    pub mod_revision: i64,
    #[prost(int64, tag = "4")]
    pub version: i64,
    #[prost(bytes = "vec", tag = "5")]
    pub value: Vec<u8>,
    #[prost(int64, tag = "6")]
    pub lease: i64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct RangeRequest {
    #[prost(bytes = "vec", tag = "1")]
    pub key: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub range_end: Vec<u8>,
    #[prost(int64, tag = "3")]
    pub limit: i64,
    #[prost(int64, tag = "4")]
    pub revision: i64,
    #[prost(int32, tag = "5")]
    pub sort_order: i32,
    #[prost(int32, tag = "6")]
    pub sort_target: i32,
    #[prost(bool, tag = "7")]
    pub serializable: bool,
    #[prost(bool, tag = "8")]
    pub keys_only: bool,
    #[prost(bool, tag = "9")]
    pub count_only: bool,
    #[prost(int64, tag = "10")]
    pub min_mod_revision: i64,
    #[prost(int64, tag = "11")]
    pub max_mod_revision: i64,
    #[prost(int64, tag = "12")]
    pub min_create_revision: i64,
    #[prost(int64, tag = "13")]
    pub max_create_revision: i64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct RangeResponse {
    #[prost(message, optional, tag = "1")]
    pub header: Option<ResponseHeader>,
    #[prost(message, repeated, tag = "2")]
    pub kvs: Vec<KeyValue>,
    #[prost(bool, tag = "3")]
    pub more: bool,
    #[prost(int64, tag = "4")]
    pub count: i64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct PutRequest {
    #[prost(bytes = "vec", tag = "1")]
    pub key: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub value: Vec<u8>,
    #[prost(int64, tag = "3")]
    pub lease: i64,
    #[prost(bool, tag = "4")]
    pub prev_kv: bool,
    #[prost(bool, tag = "5")]
    pub ignore_value: bool,
    #[prost(bool, tag = "6")]
    pub ignore_lease: bool,
}

#[derive(Clone, PartialEq, ::prost::Message)]
struct PutResponse {
    #[prost(message, optional, tag = "1")]
    pub header: Option<ResponseHeader>,
    #[prost(message, optional, tag = "2")]
    pub prev_kv: Option<KeyValue>,
}

#[derive(Debug, Clone)]
struct KvClient<T> {
    inner: tonic::client::Grpc<T>,
}

impl KvClient<Channel> {
    async fn connect<D>(destination: D) -> Result<Self, tonic::transport::Error>
    where
        D: TryInto<Endpoint>,
        D::Error: Into<StdError>,
    {
        let connection = Endpoint::new(destination)?.connect().await?;
        Ok(Self::new(connection))
    }
}

impl<T> KvClient<T>
where
    T: tonic::client::GrpcService<BoxBody>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    fn new(inner: T) -> Self {
        let inner = tonic::client::Grpc::new(inner);
        Self { inner }
    }

    async fn range(
        &mut self,
        request: impl tonic::IntoRequest<RangeRequest>,
    ) -> Result<tonic::Response<RangeResponse>, tonic::Status> {
        self.inner.ready().await.map_err(|error| {
            tonic::Status::unknown(format!("service was not ready: {}", error.into()))
        })?;

        let codec = ProstCodec::default();
        let path = http::uri::PathAndQuery::from_static("/etcdserverpb.KV/Range");
        self.inner.unary(request.into_request(), path, codec).await
    }

    async fn put(
        &mut self,
        request: impl tonic::IntoRequest<PutRequest>,
    ) -> Result<tonic::Response<PutResponse>, tonic::Status> {
        self.inner.ready().await.map_err(|error| {
            tonic::Status::unknown(format!("service was not ready: {}", error.into()))
        })?;

        let codec = ProstCodec::default();
        let path = http::uri::PathAndQuery::from_static("/etcdserverpb.KV/Put");
        self.inner.unary(request.into_request(), path, codec).await
    }
}

fn print_report(report: &BenchmarkReport) {
    println!("system: etcd");
    println!("workload: {:?}", report.workload.kind);
    println!("operations: {}", report.successful_operations);
    println!("clients: {}", report.workload.clients);
    println!("connections: {}", report.workload.connections);
    println!("elapsed_ms: {:.3}", duration_ms(report.elapsed));
    println!(
        "throughput_ops_sec: {:.2}",
        report.throughput_ops_per_second()
    );
    print_latency("latency", &report.latency);

    if let Some(read_latency) = &report.read_latency {
        print_latency("read_latency", read_latency);
    }
    if let Some(write_latency) = &report.write_latency {
        print_latency("write_latency", write_latency);
    }
}

fn print_latency(prefix: &str, latency: &LatencySummary) {
    println!("{prefix}_count: {}", latency.count);
    println!("{prefix}_min_us: {:.3}", duration_us(latency.min));
    println!("{prefix}_avg_us: {:.3}", duration_us(latency.avg));
    println!("{prefix}_p50_us: {:.3}", duration_us(latency.p50));
    println!("{prefix}_p95_us: {:.3}", duration_us(latency.p95));
    println!("{prefix}_p99_us: {:.3}", duration_us(latency.p99));
    println!("{prefix}_max_us: {:.3}", duration_us(latency.max));
}

fn duration_ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

fn duration_us(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000_000.0
}
