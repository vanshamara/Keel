use std::env;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime};

use raft_bench::{run_benchmark, BenchmarkConfig, BenchmarkReport, Workload, WorkloadKind};
use raft_transport::{load_peers_toml, ClusterConfigError};

const USAGE: &str = "\
Usage:
  raft-bench --peers <peers.toml> --workload <kind> [options]

Workloads:
  sequential-put        One client issuing Put operations serially.
  concurrent-put        Multiple clients issuing Put operations in parallel.
  linearizable-read     Multiple clients issuing ReadIndex Get operations.
  mixed                 50/50 ReadIndex Get and Put operations.

Options:
  --operations <n>      Operation count to measure. Default: 1000.
  --clients <n>         Logical client count. Default: workload-specific.
  --connections <n>     Connection budget recorded with the workload. Default: clients.
  --key-bytes <n>       Minimum generated key size. Default: 16.
  --value-bytes <n>     Generated value size for writes/preload. Default: 256.
  --max-attempts <n>    Retry attempts per operation. Default: 12.
  --client-id-base <n>  Base id for benchmark clients. Default: 100000.
";

#[derive(Debug)]
struct CliArgs {
    peers_path: PathBuf,
    workload: Workload,
    max_attempts: usize,
    client_id_base: u64,
}

#[derive(Debug)]
enum CliError {
    Usage(String),
    Cluster(ClusterConfigError),
    Bench(raft_bench::BenchError),
}

impl std::fmt::Display for CliError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Usage(message) => write!(formatter, "{message}\n\n{USAGE}"),
            Self::Cluster(error) => write!(formatter, "cluster config error: {error}"),
            Self::Bench(error) => write!(formatter, "{error}"),
        }
    }
}

impl From<ClusterConfigError> for CliError {
    fn from(error: ClusterConfigError) -> Self {
        Self::Cluster(error)
    }
}

impl From<raft_bench::BenchError> for CliError {
    fn from(error: raft_bench::BenchError) -> Self {
        Self::Bench(error)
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
            eprintln!("raft-bench: failed to build tokio runtime: {error}");
            return ExitCode::from(2);
        }
    };

    runtime.block_on(async {
        match run_cli().await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("raft-bench: {error}");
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

async fn run_cli() -> Result<(), CliError> {
    let args = parse_args(env::args_os().skip(1))?;
    let cluster_config = load_peers_toml(&args.peers_path)?;
    let benchmark_config = BenchmarkConfig::new(args.workload)
        .with_max_attempts(args.max_attempts)
        .with_client_id_base(args.client_id_base);

    let report = run_benchmark(cluster_config, benchmark_config).await?;
    print_report(&report);

    Ok(())
}

fn parse_args<I>(args: I) -> Result<CliArgs, CliError>
where
    I: IntoIterator<Item = OsString>,
{
    let mut peers_path = None;
    let mut workload_kind = None;
    let mut operations = 1_000usize;
    let mut clients = None;
    let mut connections = None;
    let mut key_bytes = 16usize;
    let mut value_bytes = 256usize;
    let mut max_attempts = 12usize;
    let mut client_id_base = None;

    let mut iterator = args.into_iter();
    while let Some(arg) = iterator.next() {
        let arg_text = arg.to_string_lossy();
        match arg_text.as_ref() {
            "--peers" => {
                peers_path = Some(PathBuf::from(next_value(&mut iterator, "--peers")?));
            }
            "--workload" => {
                let value = next_string(&mut iterator, "--workload")?;
                workload_kind = Some(
                    value
                        .parse::<WorkloadKind>()
                        .map_err(|error| CliError::Usage(error.to_string()))?,
                );
            }
            "--operations" => {
                operations = parse_usize(&mut iterator, "--operations")?;
            }
            "--clients" => {
                clients = Some(parse_usize(&mut iterator, "--clients")?);
            }
            "--connections" => {
                connections = Some(parse_usize(&mut iterator, "--connections")?);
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
            "--client-id-base" => {
                client_id_base = Some(parse_u64(&mut iterator, "--client-id-base")?);
            }
            "--help" | "-h" => {
                return Err(CliError::Usage(USAGE.to_owned()));
            }
            other => {
                return Err(CliError::Usage(format!("unknown argument {other}")));
            }
        }
    }

    let peers_path =
        peers_path.ok_or_else(|| CliError::Usage("missing --peers <path>".to_owned()))?;
    let workload_kind =
        workload_kind.ok_or_else(|| CliError::Usage("missing --workload <kind>".to_owned()))?;
    let default_clients = match workload_kind {
        WorkloadKind::SequentialPuts => 1,
        WorkloadKind::ConcurrentPuts | WorkloadKind::LinearizableReads => 8,
        WorkloadKind::MixedReadWrite => 8,
    };
    let client_count = clients.unwrap_or(default_clients).max(1);
    let connection_count = connections.unwrap_or(client_count).max(1);

    let workload = Workload {
        kind: workload_kind,
        operations,
        connections: connection_count,
        clients: client_count,
        key_bytes: key_bytes.max(1),
        value_bytes,
    };

    Ok(CliArgs {
        peers_path,
        workload,
        max_attempts,
        client_id_base: client_id_base.unwrap_or_else(derive_client_id_base),
    })
}

fn derive_client_id_base() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);

    nanos ^ u64::from(std::process::id())
}

fn next_value<I>(iterator: &mut I, flag: &str) -> Result<OsString, CliError>
where
    I: Iterator<Item = OsString>,
{
    iterator
        .next()
        .ok_or_else(|| CliError::Usage(format!("missing value for {flag}")))
}

fn next_string<I>(iterator: &mut I, flag: &str) -> Result<String, CliError>
where
    I: Iterator<Item = OsString>,
{
    Ok(next_value(iterator, flag)?.to_string_lossy().into_owned())
}

fn parse_usize<I>(iterator: &mut I, flag: &str) -> Result<usize, CliError>
where
    I: Iterator<Item = OsString>,
{
    let value = next_string(iterator, flag)?;
    value
        .parse::<usize>()
        .map_err(|error| CliError::Usage(format!("invalid {flag} value '{value}': {error}")))
}

fn parse_u64<I>(iterator: &mut I, flag: &str) -> Result<u64, CliError>
where
    I: Iterator<Item = OsString>,
{
    let value = next_string(iterator, flag)?;
    value
        .parse::<u64>()
        .map_err(|error| CliError::Usage(format!("invalid {flag} value '{value}': {error}")))
}

fn print_report(report: &BenchmarkReport) {
    println!("workload: {:?}", report.workload.kind);
    println!("operations: {}", report.successful_operations);
    println!("clients: {}", report.workload.clients);
    println!("connections: {}", report.workload.connections);
    println!("elapsed_ms: {:.3}", millis(report.elapsed));
    println!(
        "throughput_ops_sec: {:.2}",
        report.throughput_ops_per_second()
    );
    println!("latency_count: {}", report.latency.count);
    println!("latency_min_us: {:.3}", micros(report.latency.min));
    println!("latency_avg_us: {:.3}", micros(report.latency.avg));
    println!("latency_p50_us: {:.3}", micros(report.latency.p50));
    println!("latency_p95_us: {:.3}", micros(report.latency.p95));
    println!("latency_p99_us: {:.3}", micros(report.latency.p99));
    println!("latency_max_us: {:.3}", micros(report.latency.max));

    if let Some(read_latency) = &report.read_latency {
        print_latency_breakdown("read", read_latency);
    }
    if let Some(write_latency) = &report.write_latency {
        print_latency_breakdown("write", write_latency);
    }
}

fn print_latency_breakdown(label: &str, latency: &raft_bench::LatencySummary) {
    println!("{label}_latency_count: {}", latency.count);
    println!("{label}_latency_avg_us: {:.3}", micros(latency.avg));
    println!("{label}_latency_p50_us: {:.3}", micros(latency.p50));
    println!("{label}_latency_p95_us: {:.3}", micros(latency.p95));
    println!("{label}_latency_p99_us: {:.3}", micros(latency.p99));
    println!("{label}_latency_max_us: {:.3}", micros(latency.max));
}

fn micros(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000_000.0
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}
