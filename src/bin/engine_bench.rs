#![recursion_limit = "256"]

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use clap::{Parser, ValueEnum};
use crossbeam_channel::{Receiver, Sender};

use onyx_storage::config::OnyxConfig;
use onyx_storage::direct_io::{
    monotonic_ns, HelloCapability, RequestHeader, ResponseHeader, HELLO_CAPABILITY_LEN,
    MAX_DIRECT_IO_BYTES, MAX_DIRECT_IO_OUTSTANDING, MAX_VOLUME_NAME_BYTES, OP_CLOSE, OP_HELLO,
    OP_WRITE, REQUEST_HEADER_LEN, RESPONSE_HEADER_LEN,
};
use onyx_storage::engine::OnyxEngine;
use onyx_storage::metrics::{EngineMetricsSnapshot, EngineStatusSnapshot, MetaMemorySnapshot};
use onyx_storage::types::{CompressionAlgo, BLOCK_SIZE};
use onyx_storage::volume::VolumeWriteTicket;

#[derive(Debug, Parser)]
#[command(
    name = "onyx-engine-bench",
    about = "Run fio-like workloads through the Onyx data API or embedded engine"
)]
struct Cli {
    #[arg(short, long, default_value = "config/nvme-detailed.toml")]
    config: std::path::PathBuf,

    /// Open the storage engine in this process. The default uses the running
    /// daemon's direct data API and can safely benchmark an online engine.
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    embedded: bool,

    #[arg(long, default_value = "engine-bench")]
    volume: String,

    /// Embedded mode only: size used when --reset creates the benchmark volume.
    #[arg(long, default_value = "320g", value_parser = parse_size)]
    volume_size: u64,

    #[arg(long, default_value = "32g", value_parser = parse_size)]
    working_set: u64,

    #[arg(long, default_value_t = 60)]
    runtime_secs: u64,

    #[arg(long, default_value_t = 8)]
    jobs: usize,

    /// Embedded mode only: independent submit/durability lanes. Zero derives
    /// min(jobs, ublk.nr_queues) from the loaded config.
    #[arg(long, default_value_t = 0)]
    submit_lanes: usize,

    /// Maximum durable writes in flight per job. Reads remain synchronous.
    #[arg(long, default_value_t = 64)]
    iodepth: usize,

    /// Embedded mode only: threads performing synchronous LV2 append
    /// preparation. Zero derives submit_lanes * ublk.queue_workers.
    #[arg(long, default_value_t = 0)]
    submitters: usize,

    #[arg(long, default_value_t = 5)]
    ramp_secs: u64,

    #[arg(long, default_value_t = 0)]
    rwmixread: u8,

    #[arg(long, default_value = "4k", value_parser = parse_size)]
    min_bs: u64,

    #[arg(long, default_value = "4k", value_parser = parse_size)]
    max_bs: u64,

    /// Payload behavior. `fio-default` matches fio without refill_buffers:
    /// random initialization once, then a small per-submit scramble.
    #[arg(long, value_enum, default_value_t = Pattern::FioDefault)]
    pattern: Pattern,

    /// Deterministic seed mixed into every workload RNG stream. Omit this
    /// option to preserve the legacy offset and payload sequence exactly. Use
    /// distinct values for A/B runs to avoid reusing dedup content.
    #[arg(long)]
    seed: Option<u64>,

    /// Embedded mode only: compression used when --reset creates the volume.
    #[arg(long, value_enum, default_value_t = CompressionChoice::Lz4)]
    compression: CompressionChoice,

    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    reset: bool,

    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    reset_buffer: bool,

    #[arg(long, default_value = "64m", value_parser = parse_size)]
    reset_buffer_bytes: u64,

    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    prefill: bool,

    #[arg(long, default_value_t = 120)]
    drain_timeout_secs: u64,

    /// Comma/range CPU list to pin bench job threads to (e.g.
    /// "32,34,36,38,40,42,44,46,80,82,84,86,88,90,92,94"). Empty = inherit the
    /// process affinity mask. Used for core-isolation: keep the load generator
    /// on a disjoint node0 core set from the engine's internal threads so the
    /// test never competes with the sync/commit threads for scheduling.
    #[arg(long, default_value = "")]
    job_cpus: String,

    /// Embedded mode only: CPU set for append submitters. Use the same
    /// foreground set as the ublk workers when comparing with fio.
    #[arg(long, default_value = "")]
    submitter_cpus: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "kebab-case")]
enum Pattern {
    FioDefault,
    Zero,
    Repeat,
    Random,
}

impl Pattern {
    fn as_str(self) -> &'static str {
        match self {
            Self::FioDefault => "fio-default",
            Self::Zero => "zero",
            Self::Repeat => "repeat",
            Self::Random => "random",
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
#[value(rename_all = "kebab-case")]
enum CompressionChoice {
    None,
    Lz4,
    Zstd,
}

impl CompressionChoice {
    fn into_algo(self) -> CompressionAlgo {
        match self {
            Self::None => CompressionAlgo::None,
            Self::Lz4 => CompressionAlgo::Lz4,
            Self::Zstd => CompressionAlgo::Zstd { level: 3 },
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct BenchStats {
    read_ops: u64,
    read_bytes: u64,
    write_ops: u64,
    write_bytes: u64,
}

impl BenchStats {
    fn add(&mut self, other: Self) {
        self.read_ops += other.read_ops;
        self.read_bytes += other.read_bytes;
        self.write_ops += other.write_ops;
        self.write_bytes += other.write_bytes;
    }

    fn total_ops(&self) -> u64 {
        self.read_ops + self.write_ops
    }

    fn total_bytes(&self) -> u64 {
        self.read_bytes + self.write_bytes
    }
}

#[derive(Debug, Default)]
struct LatencySamples {
    read_ns: Vec<u64>,
    write_ns: Vec<u64>,
    submit_queue_ns: Vec<u64>,
    append_worker_ns: Vec<u64>,
    post_submit_completion_ns: Vec<u64>,
    completion_delivery_ns: Vec<u64>,
    frontend_total_ns: Vec<u64>,
}

struct PendingWrite {
    job: usize,
    ticket: Option<VolumeWriteTicket>,
    buffer: Option<Vec<u8>>,
    started: Instant,
    submitted: Instant,
    submit_queue_ns: u64,
    append_worker_ns: u64,
    bytes: u64,
    measured: bool,
}

impl PendingWrite {
    fn arm_wakeup(&self, tx: &Sender<()>) -> Result<()> {
        self.ticket
            .as_ref()
            .expect("pending write ticket already completed")
            .arm_wakeup(tx)?;
        Ok(())
    }

    fn poll_durability(&self) -> Result<bool> {
        Ok(self
            .ticket
            .as_ref()
            .expect("pending write ticket already completed")
            .poll_durability()?)
    }

    fn wait(mut self) -> Result<()> {
        if let Some(ticket) = self.ticket.take() {
            ticket.wait()?;
        }
        Ok(())
    }

    fn finish_durable(mut self) -> Result<CompletedWrite> {
        self.ticket
            .take()
            .expect("pending write ticket already completed")
            .finish()?;
        Ok(CompletedWrite {
            buffer: self
                .buffer
                .take()
                .expect("pending write buffer already returned"),
            started: self.started,
            submitted: self.submitted,
            completed_at: Instant::now(),
            submit_queue_ns: self.submit_queue_ns,
            append_worker_ns: self.append_worker_ns,
            bytes: self.bytes,
            measured: self.measured,
        })
    }
}

impl Drop for PendingWrite {
    fn drop(&mut self) {
        if let Some(ticket) = self.ticket.take() {
            let _ = ticket.wait();
        }
    }
}

struct SubmitTask {
    job: usize,
    offset: u64,
    len: usize,
    buffer: Vec<u8>,
    started: Instant,
    measured: bool,
}

enum SubmitResult {
    Pending(PendingWrite),
    Failed {
        job: usize,
        buffer: Vec<u8>,
        error: String,
    },
}

struct CompletedWrite {
    buffer: Vec<u8>,
    started: Instant,
    submitted: Instant,
    completed_at: Instant,
    submit_queue_ns: u64,
    append_worker_ns: u64,
    bytes: u64,
    measured: bool,
}

enum JobEvent {
    Complete(CompletedWrite),
    Failed { buffer: Vec<u8>, error: String },
    LaneFailed(String),
}

struct JobIoState {
    free_buffers: Vec<Vec<u8>>,
    outstanding: usize,
}

impl JobIoState {
    fn new(iodepth: usize, max_len: usize) -> Self {
        Self {
            free_buffers: (0..iodepth).map(|_| vec![0u8; max_len]).collect(),
            outstanding: 0,
        }
    }
}

struct TimedRun {
    stats: BenchStats,
    samples: LatencySamples,
    elapsed: Duration,
    completion_closure: Duration,
    baseline_status: EngineStatusSnapshot,
}

#[derive(Debug, Default)]
struct RemoteLatencySamples {
    client_api_total_ns: Vec<u64>,
    client_transport_ns: Vec<u64>,
    server_total_ns: Vec<u64>,
    server_submit_queue_ns: Vec<u64>,
    server_engine_submit_ns: Vec<u64>,
    server_durable_wait_ns: Vec<u64>,
    server_completion_dispatch_ns: Vec<u64>,
    server_other_ns: Vec<u64>,
}

impl RemoteLatencySamples {
    fn merge(&mut self, mut other: Self) {
        self.client_api_total_ns
            .append(&mut other.client_api_total_ns);
        self.client_transport_ns
            .append(&mut other.client_transport_ns);
        self.server_total_ns.append(&mut other.server_total_ns);
        self.server_submit_queue_ns
            .append(&mut other.server_submit_queue_ns);
        self.server_engine_submit_ns
            .append(&mut other.server_engine_submit_ns);
        self.server_durable_wait_ns
            .append(&mut other.server_durable_wait_ns);
        self.server_completion_dispatch_ns
            .append(&mut other.server_completion_dispatch_ns);
        self.server_other_ns.append(&mut other.server_other_ns);
    }
}

struct RemoteTimedRun {
    stats: BenchStats,
    samples: RemoteLatencySamples,
    elapsed: Duration,
    completion_closure: Duration,
    baseline_metrics: EngineMetricsSnapshot,
    baseline_status: RemoteStatusPoint,
    server_workers_per_lane: u32,
}

#[derive(Clone, Copy)]
struct RemoteStatusPoint {
    pending_entries: u64,
    physical_used_bytes: u64,
    physical_fill_pct: Option<u8>,
}

struct RemoteVolumeInfo {
    size_bytes: u64,
    compression: serde_json::Value,
}

struct RemotePendingWrite {
    buffer: Vec<u8>,
    started: Instant,
    measured: bool,
}

struct DirectWriteCompletion {
    request_id: u64,
    server_total_ns: u64,
    submit_queue_ns: u64,
    engine_submit_ns: u64,
    durable_wait_ns: u64,
    completion_dispatch_ns: u64,
}

struct DirectApiClient {
    stream: UnixStream,
    next_request_id: u64,
    server_workers_per_lane: u32,
    /// Geometry the engine reported at HELLO — protocol 3 makes the session
    /// self-describing, so this harness no longer has to assume it.
    capability: HelloCapability,
    /// `request_id -> io_len` for writes in flight, so a completion can be
    /// checked against what was actually asked for.  Protocol 2 allowed only
    /// one IO size, so comparing against `BLOCK_SIZE` was equivalent; now it
    /// would only be checking this harness's own choice of `bs`.
    inflight_bytes: HashMap<u64, u32>,
}

impl DirectApiClient {
    fn connect(socket_path: &Path, volume: &str) -> Result<Self> {
        if volume.is_empty() || volume.len() > MAX_VOLUME_NAME_BYTES {
            return Err(anyhow!(
                "volume name must contain 1..={MAX_VOLUME_NAME_BYTES} bytes"
            ));
        }
        let stream = UnixStream::connect(socket_path)?;
        stream.set_read_timeout(Some(Duration::from_secs(10)))?;
        stream.set_write_timeout(Some(Duration::from_secs(10)))?;
        let mut client = Self {
            stream,
            next_request_id: 1,
            server_workers_per_lane: 0,
            capability: HelloCapability {
                capacity_bytes: 0,
                block_size: 0,
                max_io_bytes: 0,
            },
            inflight_bytes: HashMap::new(),
        };
        client.write_request(
            RequestHeader {
                opcode: OP_HELLO,
                flags: 0,
                payload_len: volume.len() as u32,
                request_id: 0,
                offset: 0,
                io_len: 0,
                client_submit_ns: 0,
            },
            volume.as_bytes(),
        )?;
        let response = client.read_response()?;
        client.validate_response(&response, OP_HELLO, 0)?;
        client.capability = client.read_hello_capability(&response)?;
        if response.bytes == 0 {
            return Err(anyhow!("direct API HELLO reported zero submit workers"));
        }
        client.server_workers_per_lane = response.bytes;
        Ok(client)
    }

    /// Consume the capability payload protocol 3 appends to a successful
    /// HELLO, and check it describes the geometry this build compiled
    /// against.  Leaving the payload on the socket would desynchronise every
    /// later response, so this must run before the first IO.
    fn read_hello_capability(&mut self, response: &ResponseHeader) -> Result<HelloCapability> {
        if response.payload_len as usize != HELLO_CAPABILITY_LEN {
            return Err(anyhow!(
                "direct API HELLO carried a {}-byte payload, expected {HELLO_CAPABILITY_LEN}",
                response.payload_len
            ));
        }
        let mut payload = vec![0u8; HELLO_CAPABILITY_LEN];
        self.stream.read_exact(&mut payload)?;
        let capability = HelloCapability::decode(&payload)?;
        if capability.block_size != BLOCK_SIZE {
            return Err(anyhow!(
                "engine reports a {}-byte block size, this build assumes {BLOCK_SIZE}",
                capability.block_size
            ));
        }
        if capability.capacity_bytes == 0 {
            return Err(anyhow!("direct API HELLO reported a zero-byte volume"));
        }
        Ok(capability)
    }

    fn submit_write(&mut self, offset: u64, payload: &[u8]) -> Result<u64> {
        let io_len = u32::try_from(payload.len())
            .ok()
            .filter(|len| *len != 0 && *len <= self.capability.max_io_bytes)
            .ok_or_else(|| {
                anyhow!(
                    "write of {} bytes exceeds the engine's {}-byte IO limit",
                    payload.len(),
                    self.capability.max_io_bytes
                )
            })?;
        let request_id = self.take_request_id()?;
        self.write_request(
            RequestHeader {
                opcode: OP_WRITE,
                flags: 0,
                payload_len: io_len,
                request_id,
                offset,
                io_len,
                client_submit_ns: 0,
            },
            payload,
        )?;
        self.inflight_bytes.insert(request_id, io_len);
        Ok(request_id)
    }

    fn recv_write_completion(&mut self) -> Result<DirectWriteCompletion> {
        let response = self.read_response()?;
        self.validate_response(&response, OP_WRITE, response.request_id)?;
        self.reject_response_payload(&response)?;
        let expected = self
            .inflight_bytes
            .remove(&response.request_id)
            .ok_or_else(|| {
                anyhow!(
                    "write completion {} has no matching in-flight request",
                    response.request_id
                )
            })?;
        if response.bytes != expected {
            return Err(anyhow!(
                "write completion {} reports {} bytes, expected {expected}",
                response.request_id,
                response.bytes
            ));
        }
        Ok(DirectWriteCompletion {
            request_id: response.request_id,
            server_total_ns: response.server_total_ns,
            submit_queue_ns: response.submit_queue_ns,
            engine_submit_ns: response.engine_submit_ns,
            durable_wait_ns: response.durable_wait_ns,
            completion_dispatch_ns: response.completion_dispatch_ns,
        })
    }

    fn close(&mut self) -> Result<()> {
        let request_id = self.take_request_id()?;
        self.write_request(
            RequestHeader {
                opcode: OP_CLOSE,
                flags: 0,
                payload_len: 0,
                request_id,
                offset: 0,
                io_len: 0,
                client_submit_ns: 0,
            },
            &[],
        )?;
        let response = self.read_response()?;
        self.validate_response(&response, OP_CLOSE, request_id)?;
        self.reject_response_payload(&response)
    }

    fn take_request_id(&mut self) -> Result<u64> {
        let request_id = self.next_request_id;
        self.next_request_id = self
            .next_request_id
            .checked_add(1)
            .ok_or_else(|| anyhow!("direct API request id exhausted"))?;
        Ok(request_id)
    }

    fn write_request(&mut self, mut header: RequestHeader, payload: &[u8]) -> Result<()> {
        // Stamped here, not at the call sites, so the value is always the
        // last thing measured before the bytes leave — that is what makes the
        // server's `intake_ns` a transit measurement rather than one that has
        // this client's own bookkeeping folded into it.
        header.client_submit_ns = monotonic_ns();
        if payload.len() != header.payload_len as usize {
            return Err(anyhow!(
                "request {} payload length mismatch: header={}, actual={}",
                header.request_id,
                header.payload_len,
                payload.len()
            ));
        }
        self.stream.write_all(&header.encode())?;
        self.stream.write_all(payload)?;
        Ok(())
    }

    fn read_response(&mut self) -> Result<ResponseHeader> {
        let mut bytes = [0u8; RESPONSE_HEADER_LEN];
        self.stream.read_exact(&mut bytes)?;
        Ok(ResponseHeader::decode(&bytes)?)
    }

    fn validate_response(
        &self,
        response: &ResponseHeader,
        expected_opcode: u16,
        expected_request_id: u64,
    ) -> Result<()> {
        if response.opcode != expected_opcode {
            return Err(anyhow!(
                "response opcode mismatch for request {}: got {}, expected {}",
                response.request_id,
                response.opcode,
                expected_opcode
            ));
        }
        if response.request_id != expected_request_id {
            return Err(anyhow!(
                "response request id mismatch: got {}, expected {}",
                response.request_id,
                expected_request_id
            ));
        }
        if response.status != 0 {
            let errno = response.status.saturating_neg();
            return Err(anyhow!(
                "direct API request {} failed with status {} ({})",
                response.request_id,
                response.status,
                std::io::Error::from_raw_os_error(errno)
            ));
        }
        Ok(())
    }

    fn reject_response_payload(&mut self, response: &ResponseHeader) -> Result<()> {
        if response.payload_len == 0 {
            return Ok(());
        }
        let mut payload = vec![0u8; response.payload_len as usize];
        self.stream.read_exact(&mut payload)?;
        Err(anyhow!(
            "unexpected {}-byte payload in opcode {} response",
            response.payload_len,
            response.opcode
        ))
    }
}

struct DrainReport {
    pending_before: Option<u64>,
    physical_used_before_bytes: u64,
    physical_fill_before_pct: Option<u8>,
    pending_after_timed: Option<u64>,
    physical_used_after_timed_bytes: u64,
    physical_fill_after_timed_pct: Option<u8>,
    pending_after_pending_drain: Option<u64>,
    physical_used_after_pending_drain_bytes: u64,
    physical_fill_after_pending_drain_pct: Option<u8>,
    pending_after_physical_drain: Option<u64>,
    physical_used_after_physical_drain_bytes: u64,
    physical_fill_after_physical_drain_pct: Option<u8>,
    pending_drained: bool,
    physical_drained: bool,
    pending_drain_elapsed: Duration,
    physical_drain_elapsed: Duration,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BenchPhase {
    Setup,
    Ramp,
    Measure,
    Stop,
}

struct BenchControlState {
    phase: BenchPhase,
    ready: usize,
    ramp_done: usize,
    error: Option<String>,
}

struct BenchControl {
    state: Mutex<BenchControlState>,
    changed: Condvar,
}

impl BenchControl {
    fn new() -> Self {
        Self {
            state: Mutex::new(BenchControlState {
                phase: BenchPhase::Setup,
                ready: 0,
                ramp_done: 0,
                error: None,
            }),
            changed: Condvar::new(),
        }
    }

    fn record_error(&self, error: &anyhow::Error) {
        let mut state = self.state.lock().unwrap();
        if state.error.is_none() {
            state.error = Some(format!("{error:#}"));
        }
        self.changed.notify_all();
    }
}

impl LatencySamples {
    fn merge(&mut self, mut other: Self) {
        self.read_ns.append(&mut other.read_ns);
        self.write_ns.append(&mut other.write_ns);
        self.submit_queue_ns.append(&mut other.submit_queue_ns);
        self.append_worker_ns.append(&mut other.append_worker_ns);
        self.post_submit_completion_ns
            .append(&mut other.post_submit_completion_ns);
        self.completion_delivery_ns
            .append(&mut other.completion_delivery_ns);
        self.frontend_total_ns.append(&mut other.frontend_total_ns);
    }
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "onyx_storage=warn".to_string()),
        )
        .init();

    let mut cli = Cli::parse();
    validate_args(&cli)?;

    if !cli.embedded {
        validate_remote_args(&cli)?;
    } else if cli.reset {
        remove_configured_paths(&cli.config, cli.reset_buffer, cli.reset_buffer_bytes)?;
    }

    let config = OnyxConfig::load(&cli.config)?;
    if !cli.embedded {
        return run_remote(&config, &cli);
    }
    resolve_submit_topology(
        &mut cli,
        config.ublk.nr_queues as usize,
        config.ublk.queue_workers,
    )?;
    if cli.iodepth > 1 && cli.job_cpus.trim().is_empty() {
        eprintln!(
            "warn: --iodepth > 1 without --job-cpus may let load-generator completion threads compete with engine threads"
        );
    }
    if cli.submitter_cpus.trim().is_empty() {
        eprintln!(
            "warn: append submitters have no explicit --submitter-cpus; NUMA confinement may place them with background engine work"
        );
    }
    let engine = OnyxEngine::open(&config)?;
    if cli.reset {
        let _ = engine.delete_volume(&cli.volume);
        engine
            .create_volume(&cli.volume, cli.volume_size, cli.compression.into_algo())
            .with_context(|| format!("failed to create volume '{}'", cli.volume))?;
    }

    let volume = engine
        .open_volume(&cli.volume)
        .with_context(|| format!("failed to open volume '{}'", cli.volume))?;

    if cli.prefill {
        eprintln!(
            "prefill: {} over working_set={} bs={}",
            cli.volume,
            human_bytes(cli.working_set),
            human_bytes(cli.max_bs)
        );
        prefill(&volume, &cli)?;
        if !wait_for_pending_drain(&engine, Duration::from_secs(cli.drain_timeout_secs)) {
            return Err(anyhow!("prefill drain timeout"));
        }
    }

    let run = run_mixed(&engine, &cli)?;
    // Freeze the performance window before waiting for either logical or
    // physical drain. Otherwise RC/apply work after load stops contaminates
    // the rates paired with timed IOPS and latency.
    let status_after_timed = engine.status_snapshot()?;
    let metrics = status_after_timed
        .metrics
        .saturating_sub(&run.baseline_status.metrics);
    let meta_delta = run
        .baseline_status
        .metadb_memory
        .as_ref()
        .and_then(|before| {
            status_after_timed
                .metadb_memory
                .as_ref()
                .map(|after| after.saturating_sub(before))
        });

    let drain_started = Instant::now();
    let drain_timeout = Duration::from_secs(cli.drain_timeout_secs);
    let pending_drained = wait_for_pending_drain(&engine, drain_timeout);
    let pending_drain_elapsed = drain_started.elapsed();
    let status_after_pending_drain = engine.status_snapshot()?;
    let physical_drained =
        wait_for_physical_drain(&engine, drain_timeout.saturating_sub(pending_drain_elapsed));
    let physical_drain_elapsed = drain_started.elapsed();
    let status_after_physical_drain = engine.status_snapshot()?;
    let drain = DrainReport {
        pending_before: run.baseline_status.buffer_pending_entries,
        physical_used_before_bytes: status_physical_used_bytes(&run.baseline_status),
        physical_fill_before_pct: run.baseline_status.buffer_physical_fill_pct,
        pending_after_timed: status_after_timed.buffer_pending_entries,
        physical_used_after_timed_bytes: status_physical_used_bytes(&status_after_timed),
        physical_fill_after_timed_pct: status_after_timed.buffer_physical_fill_pct,
        pending_after_pending_drain: status_after_pending_drain.buffer_pending_entries,
        physical_used_after_pending_drain_bytes: status_physical_used_bytes(
            &status_after_pending_drain,
        ),
        physical_fill_after_pending_drain_pct: status_after_pending_drain.buffer_physical_fill_pct,
        pending_after_physical_drain: status_after_physical_drain.buffer_pending_entries,
        physical_used_after_physical_drain_bytes: status_physical_used_bytes(
            &status_after_physical_drain,
        ),
        physical_fill_after_physical_drain_pct: status_after_physical_drain
            .buffer_physical_fill_pct,
        pending_drained,
        physical_drained,
        pending_drain_elapsed,
        physical_drain_elapsed,
    };

    print_report(
        &cli,
        run.stats,
        run.samples,
        run.elapsed,
        run.completion_closure,
        &drain,
        &metrics,
        meta_delta.as_ref(),
    );
    engine.shutdown()?;
    Ok(())
}

fn validate_args(cli: &Cli) -> Result<()> {
    if cli.jobs == 0 {
        return Err(anyhow!("--jobs must be > 0"));
    }
    if cli.iodepth == 0 {
        return Err(anyhow!("--iodepth must be > 0"));
    }
    if cli.submit_lanes > cli.jobs {
        return Err(anyhow!("--submit-lanes must be <= --jobs"));
    }
    if cli.runtime_secs == 0 {
        return Err(anyhow!("--runtime-secs must be > 0"));
    }
    if cli.rwmixread > 100 {
        return Err(anyhow!("--rwmixread must be <= 100"));
    }
    if cli.min_bs == 0 || cli.max_bs == 0 || cli.min_bs > cli.max_bs {
        return Err(anyhow!("invalid bs range"));
    }
    if cli.min_bs % BLOCK_SIZE as u64 != 0 || cli.max_bs % BLOCK_SIZE as u64 != 0 {
        return Err(anyhow!("bs range must be aligned to {BLOCK_SIZE} bytes"));
    }
    if cli.working_set == 0 || (cli.embedded && cli.working_set > cli.volume_size) {
        return Err(anyhow!("--working-set must be in 1..=volume-size"));
    }
    if cli.working_set % BLOCK_SIZE as u64 != 0
        || (cli.embedded && cli.volume_size % BLOCK_SIZE as u64 != 0)
    {
        return Err(anyhow!(
            "volume size and working set must be {BLOCK_SIZE}-byte aligned"
        ));
    }
    if cli.working_set < cli.max_bs {
        return Err(anyhow!("--working-set must be >= --max-bs"));
    }
    Ok(())
}

fn validate_remote_args(cli: &Cli) -> Result<()> {
    if cli.reset || cli.reset_buffer || cli.prefill {
        return Err(anyhow!(
            "--reset, --reset-buffer, and --prefill require --embedded true"
        ));
    }
    if cli.rwmixread != 0 {
        return Err(anyhow!(
            "remote mode currently supports randwrite only; use --rwmixread 0"
        ));
    }
    if cli.min_bs != BLOCK_SIZE as u64 || cli.max_bs != BLOCK_SIZE as u64 {
        // The protocol itself accepts any block-aligned IO up to
        // MAX_DIRECT_IO_BYTES; what is still fixed at 4 KiB is this harness's
        // own per-QD-slot buffer pool (`issue_remote_write`'s `free_buffers`).
        // For a variable-size load generator over the same socket, use the
        // fio external ioengine in `fio/` instead.
        return Err(anyhow!(
            "remote mode's buffer pool is fixed at {BLOCK_SIZE}-byte IO (the protocol allows \
             up to {MAX_DIRECT_IO_BYTES}); use --min-bs 4k --max-bs 4k, or the fio plugin \
             in fio/ for a bs range"
        ));
    }
    if cli.pattern != Pattern::FioDefault {
        return Err(anyhow!(
            "remote mode currently supports --pattern fio-default only"
        ));
    }
    if cli.iodepth > MAX_DIRECT_IO_OUTSTANDING {
        return Err(anyhow!(
            "remote --iodepth must be <= {MAX_DIRECT_IO_OUTSTANDING}"
        ));
    }
    if cli.submit_lanes != 0 || cli.submitters != 0 || !cli.submitter_cpus.trim().is_empty() {
        return Err(anyhow!(
            "--submit-lanes, --submitters, and --submitter-cpus require --embedded true"
        ));
    }
    Ok(())
}

fn resolve_submit_topology(cli: &mut Cli, nr_queues: usize, queue_workers: usize) -> Result<()> {
    if cli.submit_lanes == 0 {
        cli.submit_lanes = cli.jobs.min(nr_queues);
    }
    if cli.submit_lanes == 0 {
        return Err(anyhow!(
            "--submit-lanes must be > 0 (ublk.nr_queues is zero)"
        ));
    }
    if cli.submit_lanes > cli.jobs {
        return Err(anyhow!("--submit-lanes must be <= --jobs"));
    }
    if cli.submitters == 0 {
        cli.submitters = cli
            .submit_lanes
            .checked_mul(queue_workers.max(1))
            .ok_or_else(|| anyhow!("derived --submitters value overflows usize"))?;
    }
    if cli.submitters == 0 {
        return Err(anyhow!("--submitters must be > 0"));
    }
    if cli.submitters < cli.submit_lanes {
        return Err(anyhow!(
            "--submitters must be >= --submit-lanes so every submit lane has a worker"
        ));
    }
    Ok(())
}

fn job_submit_lane(job: usize, submit_lanes: usize) -> usize {
    job % submit_lanes
}

fn remove_configured_paths(
    config_path: &std::path::Path,
    reset_buffer: bool,
    reset_buffer_bytes: u64,
) -> Result<()> {
    let config = OnyxConfig::load(config_path)?;
    if let Some(path) = config.meta.path.as_ref() {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let _ = std::fs::remove_dir_all(path);
    }
    if let Some(wal_dir) = config.meta.wal_dir.as_ref() {
        if let Some(parent) = wal_dir.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let _ = std::fs::remove_dir_all(wal_dir);
    }
    if reset_buffer {
        reset_buffer_prefix(&config, reset_buffer_bytes)?;
    }
    Ok(())
}

fn reset_buffer_prefix(config: &OnyxConfig, bytes: u64) -> Result<()> {
    let Some(path) = config.buffer.device.as_ref() else {
        return Ok(());
    };
    if bytes == 0 {
        return Ok(());
    }

    let mut file = OpenOptions::new()
        .write(true)
        .open(path)
        .with_context(|| format!("failed to open buffer device {:?} for reset", path))?;
    file.seek(SeekFrom::Start(0))
        .with_context(|| format!("failed to seek buffer device {:?}", path))?;

    let zero = vec![0u8; 1024 * 1024];
    let mut remaining = bytes;
    while remaining > 0 {
        let len = zero.len().min(remaining as usize);
        file.write_all(&zero[..len])
            .with_context(|| format!("failed to zero buffer device {:?}", path))?;
        remaining -= len as u64;
    }
    file.sync_all()
        .with_context(|| format!("failed to sync buffer device {:?}", path))?;
    Ok(())
}

fn prefill(volume: &onyx_storage::volume::OnyxVolume, cli: &Cli) -> Result<()> {
    let mut rng = XorShift64::seed(mix_optional_seed(PREFILL_RNG_SEED, cli.seed));
    let mut buf = vec![0u8; cli.max_bs as usize];
    let mut offset = 0u64;
    while offset < cli.working_set {
        let len = (cli.max_bs).min(cli.working_set - offset);
        let len = align_down(len, BLOCK_SIZE as u64).max(BLOCK_SIZE as u64);
        fill_buffer(
            cli.pattern,
            &mut buf[..len as usize],
            &mut rng,
            0,
            offset / BLOCK_SIZE as u64,
        );
        volume.write(offset, &buf[..len as usize])?;
        offset += len;
    }
    Ok(())
}

/// Parse a comma/range CPU spec (same grammar as the engine's affinity config:
/// "0-3,8,10-12"). Ranges expand to every integer in [start,end]; pass explicit
/// even-only lists when targeting one NUMA node on an interleaved topology.
fn parse_cpu_list(spec: &str) -> Vec<usize> {
    let mut cpus = Vec::new();
    for part in spec.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        if let Some((start, end)) = part.split_once('-') {
            if let (Ok(start), Ok(end)) =
                (start.trim().parse::<usize>(), end.trim().parse::<usize>())
            {
                if start <= end {
                    cpus.extend(start..=end);
                }
            }
        } else if let Ok(cpu) = part.parse::<usize>() {
            cpus.push(cpu);
        }
    }
    cpus.sort_unstable();
    cpus.dedup();
    cpus
}

/// Pin the calling thread to the given CPU set via sched_setaffinity. A thread
/// may move itself onto CPUs outside the mask it inherited from the process
/// (e.g. one set by `numactl --physcpubind`), so this is how the bench job
/// threads escape the engine's core set A onto the load-gen core set B.
#[cfg(target_os = "linux")]
fn pin_current_thread_to(cpus: &[usize]) -> std::io::Result<()> {
    if cpus.is_empty() {
        return Ok(());
    }
    const CPU_SETSIZE: usize = 1024;
    const BITS_PER_WORD: usize = 8 * std::mem::size_of::<libc::c_ulong>();
    let mut set = [0 as libc::c_ulong; CPU_SETSIZE / BITS_PER_WORD];
    for &cpu in cpus {
        if cpu < CPU_SETSIZE {
            set[cpu / BITS_PER_WORD] |= (1 as libc::c_ulong) << (cpu % BITS_PER_WORD);
        }
    }
    let rc = unsafe {
        libc::sched_setaffinity(
            0,
            std::mem::size_of_val(&set),
            set.as_ptr().cast::<libc::cpu_set_t>(),
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
fn pin_current_thread_to(_cpus: &[usize]) -> std::io::Result<()> {
    Ok(())
}

fn control_json(socket_path: &Path, command: &str) -> Result<serde_json::Value> {
    let mut stream = UnixStream::connect(socket_path)
        .with_context(|| format!("failed to connect to {}", socket_path.display()))?;
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    writeln!(stream, "{command}")?;

    let mut reader = BufReader::new(stream);
    let mut payload = String::new();
    let mut line = String::new();
    let mut saw_ok = false;
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        let trimmed = line.trim_end();
        if trimmed == "ok" || trimmed.starts_with("ok ") {
            saw_ok = true;
            break;
        }
        if let Some(error) = trimmed.strip_prefix("error:") {
            return Err(anyhow!(error.trim().to_string()));
        }
        payload.push_str(trimmed);
        if payload.len() > 8 * 1024 * 1024 {
            return Err(anyhow!("control response exceeds 8 MiB"));
        }
    }
    if !saw_ok {
        return Err(anyhow!("control command '{command}' ended without ok"));
    }
    serde_json::from_str(&payload)
        .with_context(|| format!("invalid JSON response to control command '{command}'"))
}

fn remote_engine_metrics(control_socket_path: &Path) -> Result<EngineMetricsSnapshot> {
    serde_json::from_value(control_json(control_socket_path, "metrics-json")?)
        .context("metrics-json response does not match EngineMetricsSnapshot")
}

fn remote_volume_info(control_socket_path: &Path, volume: &str) -> Result<RemoteVolumeInfo> {
    let volumes = control_json(control_socket_path, "volumes-json")?;
    let volume = volumes
        .as_array()
        .and_then(|volumes| {
            volumes.iter().find(|candidate| {
                candidate.get("id").and_then(serde_json::Value::as_str) == Some(volume)
            })
        })
        .ok_or_else(|| anyhow!("volume '{volume}' is not present in the running daemon"))?;
    let size_bytes = volume
        .get("size_bytes")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| anyhow!("volumes-json omitted size_bytes for benchmark volume"))?;
    Ok(RemoteVolumeInfo {
        size_bytes,
        compression: volume
            .get("compression")
            .cloned()
            .unwrap_or(serde_json::Value::Null),
    })
}

fn remote_status_point(control_socket_path: &Path) -> Result<RemoteStatusPoint> {
    let payload = control_json(control_socket_path, "status-json")?;
    let status = payload
        .get("status")
        .filter(|status| !status.is_null())
        .ok_or_else(|| anyhow!("status-json omitted active engine status"))?;
    let pending_entries = status
        .get("buffer_pending_entries")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| anyhow!("status-json omitted buffer_pending_entries"))?;
    let shards = status
        .get("buffer_shards")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| anyhow!("status-json omitted buffer_shards"))?;
    let physical_used_bytes = shards.iter().try_fold(0u64, |total, shard| {
        let used = shard
            .get("used_bytes")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| anyhow!("status-json buffer shard omitted used_bytes"))?;
        Ok::<_, anyhow::Error>(total.saturating_add(used))
    })?;
    let physical_fill_pct = status
        .get("buffer_physical_fill_pct")
        .and_then(serde_json::Value::as_u64)
        .and_then(|value| u8::try_from(value).ok());
    Ok(RemoteStatusPoint {
        pending_entries,
        physical_used_bytes,
        physical_fill_pct,
    })
}

fn wait_for_remote_drain(
    control_socket_path: &Path,
    baseline: RemoteStatusPoint,
    after_timed: RemoteStatusPoint,
    timeout: Duration,
) -> Result<DrainReport> {
    let started = Instant::now();
    let deadline = started + timeout;
    let mut after_pending = after_timed;
    while after_pending.pending_entries != 0 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(100));
        after_pending = remote_status_point(control_socket_path)?;
    }
    let pending_drain_elapsed = started.elapsed();
    let pending_drained = after_pending.pending_entries == 0;

    let mut after_physical = after_pending;
    while after_physical.physical_used_bytes != 0 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(100));
        after_physical = remote_status_point(control_socket_path)?;
    }
    let physical_drain_elapsed = started.elapsed();
    let physical_drained = after_physical.physical_used_bytes == 0;

    Ok(DrainReport {
        pending_before: Some(baseline.pending_entries),
        physical_used_before_bytes: baseline.physical_used_bytes,
        physical_fill_before_pct: baseline.physical_fill_pct,
        pending_after_timed: Some(after_timed.pending_entries),
        physical_used_after_timed_bytes: after_timed.physical_used_bytes,
        physical_fill_after_timed_pct: after_timed.physical_fill_pct,
        pending_after_pending_drain: Some(after_pending.pending_entries),
        physical_used_after_pending_drain_bytes: after_pending.physical_used_bytes,
        physical_fill_after_pending_drain_pct: after_pending.physical_fill_pct,
        pending_after_physical_drain: Some(after_physical.pending_entries),
        physical_used_after_physical_drain_bytes: after_physical.physical_used_bytes,
        physical_fill_after_physical_drain_pct: after_physical.physical_fill_pct,
        pending_drained,
        physical_drained,
        pending_drain_elapsed,
        physical_drain_elapsed,
    })
}

fn run_remote(config: &OnyxConfig, cli: &Cli) -> Result<()> {
    let socket_path = onyx_storage::direct_io::direct_io_socket_path(&config.service.socket_path);
    let volume_info = remote_volume_info(&config.service.socket_path, &cli.volume)?;
    if cli.working_set > volume_info.size_bytes {
        return Err(anyhow!(
            "--working-set {} exceeds running volume '{}' size {}",
            human_bytes(cli.working_set),
            cli.volume,
            human_bytes(volume_info.size_bytes)
        ));
    }
    let run = run_remote_mixed(&socket_path, &config.service.socket_path, cli)?;
    validate_remote_sample_cardinality(&run.samples, run.stats.write_ops)?;
    let metrics_after_timed = remote_engine_metrics(&config.service.socket_path)?;
    let metrics = metrics_after_timed.saturating_sub(&run.baseline_metrics);
    let status_after_timed = remote_status_point(&config.service.socket_path)?;
    let drain = wait_for_remote_drain(
        &config.service.socket_path,
        run.baseline_status,
        status_after_timed,
        Duration::from_secs(cli.drain_timeout_secs),
    )?;
    print_remote_report(
        cli,
        &socket_path,
        &volume_info,
        config.ublk.nr_queues as usize,
        run,
        &drain,
        &metrics,
    )?;
    Ok(())
}

fn run_remote_mixed(
    socket_path: &Path,
    control_socket_path: &Path,
    cli: &Cli,
) -> Result<RemoteTimedRun> {
    let stop = Arc::new(AtomicBool::new(false));
    let control = Arc::new(BenchControl::new());
    let samples = Arc::new(Mutex::new(RemoteLatencySamples::default()));
    let server_workers_per_lane = Arc::new(Mutex::new(None::<u32>));
    let job_cpus = Arc::new(parse_cpu_list(&cli.job_cpus));
    if !cli.job_cpus.trim().is_empty() && job_cpus.is_empty() {
        return Err(anyhow!("--job-cpus did not contain any valid CPU"));
    }
    if !job_cpus.is_empty() {
        eprintln!(
            "pinning {} remote API job threads to CPUs {:?}",
            cli.jobs, job_cpus
        );
    }

    let mut handles = Vec::with_capacity(cli.jobs);
    for job in 0..cli.jobs {
        let socket_path = socket_path.to_path_buf();
        let volume = cli.volume.clone();
        let worker_stop = stop.clone();
        let worker_control = control.clone();
        let merged_samples = samples.clone();
        let observed_server_workers = server_workers_per_lane.clone();
        let job_cpus = job_cpus.clone();
        let iodepth = cli.iodepth;
        let working_set = cli.working_set;
        let ramp_secs = cli.ramp_secs;
        let seed = cli.seed;
        let spawn_result = thread::Builder::new()
            .name(format!("engine-api-bench-{job}"))
            .spawn(move || -> Result<BenchStats> {
                let result = run_remote_job(
                    job,
                    &socket_path,
                    &volume,
                    iodepth,
                    working_set,
                    ramp_secs,
                    seed,
                    &worker_stop,
                    &worker_control,
                    &job_cpus,
                    &merged_samples,
                    &observed_server_workers,
                );
                if let Err(error) = &result {
                    worker_control.record_error(error);
                    worker_stop.store(true, Ordering::Relaxed);
                }
                result
            });
        match spawn_result {
            Ok(handle) => handles.push(handle),
            Err(error) => {
                stop.store(true, Ordering::Relaxed);
                let mut state = control.state.lock().unwrap();
                state.phase = BenchPhase::Stop;
                control.changed.notify_all();
                drop(state);
                for handle in handles {
                    let _ = handle.join();
                }
                return Err(error.into());
            }
        }
    }

    {
        let mut state = control.state.lock().unwrap();
        while state.ready < cli.jobs && state.error.is_none() {
            if handles.iter().any(|handle| handle.is_finished()) {
                state.error = Some("remote API job exited during setup".to_string());
                break;
            }
            let (next, _) = control
                .changed
                .wait_timeout(state, Duration::from_millis(100))
                .unwrap();
            state = next;
        }
        if state.error.is_none() {
            state.phase = BenchPhase::Ramp;
            control.changed.notify_all();
            while state.ramp_done < cli.jobs && state.error.is_none() {
                if handles.iter().any(|handle| handle.is_finished()) {
                    state.error = Some("remote API job exited during ramp".to_string());
                    break;
                }
                let (next, _) = control
                    .changed
                    .wait_timeout(state, Duration::from_millis(100))
                    .unwrap();
                state = next;
            }
        }
        if let Some(error) = state.error.clone() {
            stop.store(true, Ordering::Relaxed);
            state.phase = BenchPhase::Stop;
            control.changed.notify_all();
            drop(state);
            for handle in handles {
                let _ = handle.join();
            }
            return Err(anyhow!(error));
        }
    }

    let baseline = remote_engine_metrics(control_socket_path).and_then(|metrics| {
        remote_status_point(control_socket_path).map(|status| (metrics, status))
    });
    let (baseline_metrics, baseline_status) = match baseline {
        Ok(baseline) => baseline,
        Err(error) => {
            stop.store(true, Ordering::Relaxed);
            let mut state = control.state.lock().unwrap();
            state.phase = BenchPhase::Stop;
            control.changed.notify_all();
            drop(state);
            for handle in handles {
                let _ = handle.join();
            }
            return Err(error.context("failed to capture remote timed-window baseline"));
        }
    };

    let measured_started = Instant::now();
    {
        let mut state = control.state.lock().unwrap();
        state.phase = BenchPhase::Measure;
        control.changed.notify_all();
    }
    let deadline = measured_started + Duration::from_secs(cli.runtime_secs);
    let mut state = control.state.lock().unwrap();
    while state.error.is_none() && Instant::now() < deadline {
        if handles.iter().any(|handle| handle.is_finished()) {
            state.error = Some("remote API job exited during measurement".to_string());
            break;
        }
        let timeout = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(100));
        let (next, _) = control.changed.wait_timeout(state, timeout).unwrap();
        state = next;
    }
    let worker_error = state.error.clone();
    drop(state);
    let measured_elapsed = measured_started.elapsed();
    stop.store(true, Ordering::Relaxed);

    let mut stats = BenchStats::default();
    let mut join_error = None;
    for handle in handles {
        match handle.join() {
            Ok(Ok(worker_stats)) => stats.add(worker_stats),
            Ok(Err(error)) => {
                if join_error.is_none() {
                    join_error = Some(error);
                }
            }
            Err(_) => {
                if join_error.is_none() {
                    join_error = Some(anyhow!("remote API job panicked"));
                }
            }
        }
    }
    let completion_closure = measured_started.elapsed().saturating_sub(measured_elapsed);
    let worker_error = control.state.lock().unwrap().error.clone().or(worker_error);
    if let Some(error) = worker_error {
        return Err(anyhow!(error));
    }
    if let Some(error) = join_error {
        return Err(error);
    }
    let samples = Arc::try_unwrap(samples)
        .map_err(|_| anyhow!("remote latency samples still shared"))?
        .into_inner()
        .unwrap();
    let server_workers_per_lane = server_workers_per_lane
        .lock()
        .unwrap()
        .ok_or_else(|| anyhow!("remote jobs did not report server submit topology"))?;
    Ok(RemoteTimedRun {
        stats,
        samples,
        elapsed: measured_elapsed,
        completion_closure,
        baseline_metrics,
        baseline_status,
        server_workers_per_lane,
    })
}

#[allow(clippy::too_many_arguments)]
fn run_remote_job(
    job: usize,
    socket_path: &Path,
    volume: &str,
    iodepth: usize,
    working_set: u64,
    ramp_secs: u64,
    seed: Option<u64>,
    stop: &AtomicBool,
    control: &BenchControl,
    job_cpus: &[usize],
    merged_samples: &Mutex<RemoteLatencySamples>,
    observed_server_workers: &Mutex<Option<u32>>,
) -> Result<BenchStats> {
    if let Err(error) = pin_current_thread_to(job_cpus) {
        eprintln!("warn: failed to pin remote API job {job} to {job_cpus:?}: {error}");
    }
    let mut client = DirectApiClient::connect(socket_path, volume)
        .with_context(|| format!("job {job} failed to connect to {}", socket_path.display()))?;
    {
        let mut observed = observed_server_workers.lock().unwrap();
        match *observed {
            Some(workers) if workers != client.server_workers_per_lane => {
                return Err(anyhow!(
                    "job {job} observed {workers} and {} server workers per lane",
                    client.server_workers_per_lane
                ));
            }
            None => *observed = Some(client.server_workers_per_lane),
            _ => {}
        }
    }
    let mut rng = XorShift64::seed(job_rng_seed(job, seed));
    let mut free_buffers = (0..iodepth)
        .map(|_| {
            let mut buffer = vec![0u8; BLOCK_SIZE as usize];
            fill_random_buffer(&mut buffer, &mut rng);
            buffer
        })
        .collect::<Vec<_>>();
    let mut outstanding = HashMap::<u64, RemotePendingWrite>::with_capacity(iodepth);
    let mut local_samples = RemoteLatencySamples::default();
    let mut stats = BenchStats::default();
    let mut issued_writes = 0u64;

    {
        let mut state = control.state.lock().unwrap();
        state.ready += 1;
        control.changed.notify_all();
        while state.phase == BenchPhase::Setup {
            state = control.changed.wait(state).unwrap();
        }
        if state.phase == BenchPhase::Stop {
            client.close()?;
            return Ok(stats);
        }
    }

    let ramp_deadline = Instant::now() + Duration::from_secs(ramp_secs);
    while Instant::now() < ramp_deadline && !stop.load(Ordering::Relaxed) {
        while outstanding.len() < iodepth
            && Instant::now() < ramp_deadline
            && !stop.load(Ordering::Relaxed)
        {
            issue_remote_write(
                &mut client,
                job,
                working_set,
                false,
                &mut rng,
                &mut issued_writes,
                &mut free_buffers,
                &mut outstanding,
            )?;
        }
        if !outstanding.is_empty() {
            complete_remote_write(
                &mut client,
                &mut free_buffers,
                &mut outstanding,
                &mut local_samples,
                &mut stats,
            )?;
        }
    }
    drain_remote_writes(
        &mut client,
        &mut free_buffers,
        &mut outstanding,
        &mut local_samples,
        &mut stats,
    )?;

    {
        let mut state = control.state.lock().unwrap();
        state.ramp_done += 1;
        control.changed.notify_all();
        while state.phase == BenchPhase::Ramp {
            state = control.changed.wait(state).unwrap();
        }
        if state.phase == BenchPhase::Stop {
            client.close()?;
            return Ok(stats);
        }
    }

    while !stop.load(Ordering::Relaxed) {
        while outstanding.len() < iodepth && !stop.load(Ordering::Relaxed) {
            issue_remote_write(
                &mut client,
                job,
                working_set,
                true,
                &mut rng,
                &mut issued_writes,
                &mut free_buffers,
                &mut outstanding,
            )?;
        }
        if !outstanding.is_empty() {
            complete_remote_write(
                &mut client,
                &mut free_buffers,
                &mut outstanding,
                &mut local_samples,
                &mut stats,
            )?;
        }
    }
    drain_remote_writes(
        &mut client,
        &mut free_buffers,
        &mut outstanding,
        &mut local_samples,
        &mut stats,
    )?;
    if free_buffers.len() != iodepth {
        return Err(anyhow!(
            "job {job} remote drain invariant failed: buffers={}/{}",
            free_buffers.len(),
            iodepth
        ));
    }
    client.close()?;
    merged_samples.lock().unwrap().merge(local_samples);
    Ok(stats)
}

#[allow(clippy::too_many_arguments)]
fn issue_remote_write(
    client: &mut DirectApiClient,
    job: usize,
    working_set: u64,
    measured: bool,
    rng: &mut XorShift64,
    issued_writes: &mut u64,
    free_buffers: &mut Vec<Vec<u8>>,
    outstanding: &mut HashMap<u64, RemotePendingWrite>,
) -> Result<()> {
    let block_count = working_set / BLOCK_SIZE as u64;
    let offset = (rng.next_u64() % block_count) * BLOCK_SIZE as u64;
    let mut buffer = free_buffers
        .pop()
        .ok_or_else(|| anyhow!("remote QD buffer pool exhausted"))?;
    fill_buffer(Pattern::FioDefault, &mut buffer, rng, job, *issued_writes);
    *issued_writes = issued_writes.saturating_add(1);
    let started = Instant::now();
    let request_id = client.submit_write(offset, &buffer)?;
    if outstanding
        .insert(
            request_id,
            RemotePendingWrite {
                buffer,
                started,
                measured,
            },
        )
        .is_some()
    {
        return Err(anyhow!("duplicate remote request id {request_id}"));
    }
    Ok(())
}

fn complete_remote_write(
    client: &mut DirectApiClient,
    free_buffers: &mut Vec<Vec<u8>>,
    outstanding: &mut HashMap<u64, RemotePendingWrite>,
    samples: &mut RemoteLatencySamples,
    stats: &mut BenchStats,
) -> Result<()> {
    let completion = client.recv_write_completion()?;
    let pending = outstanding.remove(&completion.request_id).ok_or_else(|| {
        anyhow!(
            "completion references unknown request {}",
            completion.request_id
        )
    })?;
    let completed_at = Instant::now();
    free_buffers.push(pending.buffer);
    if pending.measured {
        let api_total_ns = completed_at
            .saturating_duration_since(pending.started)
            .as_nanos() as u64;
        samples.client_api_total_ns.push(api_total_ns);
        samples
            .client_transport_ns
            .push(api_total_ns.saturating_sub(completion.server_total_ns));
        samples.server_total_ns.push(completion.server_total_ns);
        samples
            .server_submit_queue_ns
            .push(completion.submit_queue_ns);
        samples
            .server_engine_submit_ns
            .push(completion.engine_submit_ns);
        samples
            .server_durable_wait_ns
            .push(completion.durable_wait_ns);
        samples
            .server_completion_dispatch_ns
            .push(completion.completion_dispatch_ns);
        samples.server_other_ns.push(
            completion
                .server_total_ns
                .saturating_sub(completion.submit_queue_ns)
                .saturating_sub(completion.engine_submit_ns)
                .saturating_sub(completion.durable_wait_ns)
                .saturating_sub(completion.completion_dispatch_ns),
        );
        stats.write_ops += 1;
        stats.write_bytes += BLOCK_SIZE as u64;
    }
    Ok(())
}

fn drain_remote_writes(
    client: &mut DirectApiClient,
    free_buffers: &mut Vec<Vec<u8>>,
    outstanding: &mut HashMap<u64, RemotePendingWrite>,
    samples: &mut RemoteLatencySamples,
    stats: &mut BenchStats,
) -> Result<()> {
    while !outstanding.is_empty() {
        complete_remote_write(client, free_buffers, outstanding, samples, stats)?;
    }
    Ok(())
}

fn run_mixed(engine: &OnyxEngine, cli: &Cli) -> Result<TimedRun> {
    let stop = Arc::new(AtomicBool::new(false));
    let control = Arc::new(BenchControl::new());
    let samples = Arc::new(Mutex::new(LatencySamples::default()));
    let job_cpus = Arc::new(parse_cpu_list(&cli.job_cpus));
    let submitter_cpus = Arc::new(parse_cpu_list(&cli.submitter_cpus));
    if !cli.job_cpus.trim().is_empty() && job_cpus.is_empty() {
        return Err(anyhow!("--job-cpus did not contain any valid CPU"));
    }
    if !cli.submitter_cpus.trim().is_empty() && submitter_cpus.is_empty() {
        return Err(anyhow!("--submitter-cpus did not contain any valid CPU"));
    }
    if !job_cpus.is_empty() {
        eprintln!(
            "pinning {} bench job threads to CPUs {:?}",
            cli.jobs, job_cpus
        );
    }
    if !submitter_cpus.is_empty() {
        eprintln!(
            "pinning {} append submitters and {} durability dispatchers to CPUs {:?}",
            cli.submitters, cli.submit_lanes, submitter_cpus
        );
    }

    // Open every handle before starting the pipeline so an open failure cannot
    // leave detached submit or durability threads behind.
    let mut submitter_volumes = Vec::with_capacity(cli.submitters);
    for _ in 0..cli.submitters {
        submitter_volumes.push(engine.open_volume(&cli.volume)?);
    }
    let mut job_volumes = Vec::with_capacity(cli.jobs);
    for _ in 0..cli.jobs {
        job_volumes.push(engine.open_volume(&cli.volume)?);
    }

    // Mirror ublk's topology: each kernel queue has its own request channel,
    // queue-worker group, and durability dispatcher. A global work-stealing
    // queue changes burst shape and hides per-queue head-of-line behavior.
    let mut submit_txs = Vec::with_capacity(cli.submit_lanes);
    let mut submit_rxs = Vec::with_capacity(cli.submit_lanes);
    for lane in 0..cli.submit_lanes {
        let jobs_in_lane =
            cli.jobs / cli.submit_lanes + usize::from(lane < cli.jobs % cli.submit_lanes);
        let lane_depth = cli
            .iodepth
            .checked_mul(jobs_in_lane)
            .ok_or_else(|| anyhow!("submit lane {lane} queue depth overflows usize"))?;
        let (tx, rx) = crossbeam_channel::bounded::<SubmitTask>(lane_depth);
        submit_txs.push(tx);
        submit_rxs.push(rx);
    }

    let mut submitted_txs = Vec::with_capacity(cli.submit_lanes);
    let mut submitted_rxs = Vec::with_capacity(cli.submit_lanes);
    for _ in 0..cli.submit_lanes {
        let (submitted_tx, submitted_rx) = crossbeam_channel::unbounded::<SubmitResult>();
        submitted_txs.push(submitted_tx);
        submitted_rxs.push(submitted_rx);
    }
    let mut job_event_txs = Vec::with_capacity(cli.jobs);
    let mut job_event_rxs = Vec::with_capacity(cli.jobs);
    for _ in 0..cli.jobs {
        let (event_tx, event_rx) = crossbeam_channel::unbounded::<JobEvent>();
        job_event_txs.push(event_tx);
        job_event_rxs.push(event_rx);
    }
    let job_event_txs = Arc::new(job_event_txs);

    let mut durability_handles = Vec::with_capacity(cli.submit_lanes);
    for lane in 0..cli.submit_lanes {
        let submitted_rx = submitted_rxs[lane].clone();
        let event_txs = job_event_txs.clone();
        let failure_txs = event_txs.clone();
        let submit_lanes = cli.submit_lanes;
        let durability_cpus = submitter_cpus.clone();
        let spawn_result = thread::Builder::new()
            .name(format!("engine-durable-{lane}"))
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    run_durability_dispatcher(lane, submitted_rx, &event_txs, &durability_cpus)
                }));
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => {
                        broadcast_lane_failure(
                            lane,
                            submit_lanes,
                            &failure_txs,
                            format!("durability dispatcher {lane} failed: {error:#}"),
                        );
                    }
                    Err(_) => {
                        broadcast_lane_failure(
                            lane,
                            submit_lanes,
                            &failure_txs,
                            format!("durability dispatcher {lane} panicked"),
                        );
                    }
                }
            });
        match spawn_result {
            Ok(handle) => durability_handles.push(handle),
            Err(error) => {
                drop(submitted_txs);
                drop(submitted_rxs);
                drop(job_event_txs);
                for handle in durability_handles {
                    let _ = handle.join();
                }
                return Err(error.into());
            }
        }
    }
    drop(submitted_rxs);

    let mut submitter_handles = Vec::with_capacity(cli.submitters);
    for (idx, volume) in submitter_volumes.into_iter().enumerate() {
        let lane = idx % cli.submit_lanes;
        let worker_submit_rx = submit_rxs[lane].clone();
        let worker_result_tx = submitted_txs[lane].clone();
        let failure_txs = job_event_txs.clone();
        let submit_lanes = cli.submit_lanes;
        let submitter_cpus = submitter_cpus.clone();
        let spawn_result = thread::Builder::new()
            .name(format!("engine-submit-{idx}"))
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    if let Err(error) = pin_current_thread_to(&submitter_cpus) {
                        eprintln!(
                            "warn: failed to pin append submitter {idx} to {submitter_cpus:?}: {error}"
                        );
                    }
                    while let Ok(task) = worker_submit_rx.recv() {
                        let SubmitTask {
                            job,
                            offset,
                            len,
                            buffer,
                            started,
                            measured,
                        } = task;
                        let append_started = Instant::now();
                        let submit_queue_ns =
                            append_started.saturating_duration_since(started).as_nanos() as u64;
                        let append_result =
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                volume.write_aligned_deferred(offset, &buffer[..len])
                            }));
                        let submit_result = match append_result {
                            Ok(Ok(ticket)) => {
                                let submitted = Instant::now();
                                SubmitResult::Pending(PendingWrite {
                                    job,
                                    ticket: Some(ticket),
                                    buffer: Some(buffer),
                                    started,
                                    submitted,
                                    submit_queue_ns,
                                    append_worker_ns: submitted
                                        .saturating_duration_since(append_started)
                                        .as_nanos()
                                        as u64,
                                    bytes: len as u64,
                                    measured,
                                })
                            }
                            Ok(Err(error)) => SubmitResult::Failed {
                                job,
                                buffer,
                                error: error.to_string(),
                            },
                            Err(_) => SubmitResult::Failed {
                                job,
                                buffer,
                                error: format!(
                                    "append submitter {idx} panicked while processing IO"
                                ),
                            },
                        };
                        if let Err(error) = worker_result_tx.send(submit_result) {
                            if let SubmitResult::Pending(pending) = error.0 {
                                let _ = pending.wait();
                            }
                            return;
                        }
                    }
                }));
                if result.is_err() {
                    broadcast_lane_failure(
                        lane,
                        submit_lanes,
                        &failure_txs,
                        format!("append submitter {idx} panicked"),
                    );
                }
            });
        match spawn_result {
            Ok(handle) => submitter_handles.push(handle),
            Err(error) => {
                drop(submit_txs);
                drop(submit_rxs);
                for handle in submitter_handles {
                    let _ = handle.join();
                }
                drop(submitted_txs);
                drop(job_event_txs);
                for handle in durability_handles {
                    let _ = handle.join();
                }
                return Err(error.into());
            }
        }
    }
    drop(submit_rxs);
    drop(submitted_txs);
    drop(job_event_txs);
    let mut handles = Vec::with_capacity(cli.jobs);

    for (job, (volume, event_rx)) in job_volumes
        .into_iter()
        .zip(job_event_rxs.into_iter())
        .enumerate()
    {
        let job_submit_tx = submit_txs[job_submit_lane(job, cli.submit_lanes)].clone();
        let worker_stop = stop.clone();
        let worker_control = control.clone();
        let samples = samples.clone();
        let job_cpus = job_cpus.clone();
        let pattern = cli.pattern;
        let rwmixread = cli.rwmixread;
        let iodepth = cli.iodepth;
        let ramp_secs = cli.ramp_secs;
        let min_blocks = cli.min_bs / BLOCK_SIZE as u64;
        let max_blocks = cli.max_bs / BLOCK_SIZE as u64;
        let max_start_lba = (cli.working_set / BLOCK_SIZE as u64).saturating_sub(max_blocks);
        let seed = cli.seed;
        let spawn_result = thread::Builder::new()
            .name(format!("engine-bench-{job}"))
            .spawn(move || -> Result<BenchStats> {
                if let Err(err) = pin_current_thread_to(&job_cpus) {
                    eprintln!("warn: failed to pin bench job {job} to {job_cpus:?}: {err}");
                }
                let mut rng = XorShift64::seed(job_rng_seed(job, seed));
                let mut read_buf = vec![0u8; (max_blocks * BLOCK_SIZE as u64) as usize];
                let mut local_samples = LatencySamples::default();
                let mut stats = BenchStats::default();
                let mut issued_writes = 0u64;
                let mut io = JobIoState::new(iodepth, (max_blocks * BLOCK_SIZE as u64) as usize);
                if matches!(pattern, Pattern::FioDefault) {
                    for buffer in &mut io.free_buffers {
                        fill_random_buffer(buffer, &mut rng);
                    }
                }
                {
                    let mut state = worker_control.state.lock().unwrap();
                    state.ready += 1;
                    worker_control.changed.notify_all();
                    while state.phase == BenchPhase::Setup {
                        state = worker_control.changed.wait(state).unwrap();
                    }
                    if state.phase == BenchPhase::Stop {
                        return Ok(stats);
                    }
                }

                let ramp_deadline = Instant::now() + Duration::from_secs(ramp_secs);
                let mut ramp_error = None;
                while Instant::now() < ramp_deadline {
                    if let Err(error) = issue_one(
                        &volume,
                        &job_submit_tx,
                        pattern,
                        rwmixread,
                        min_blocks,
                        max_blocks,
                        max_start_lba,
                        iodepth,
                        job,
                        false,
                        &mut rng,
                        &mut read_buf,
                        &mut io,
                        &mut local_samples,
                        &mut stats,
                        &mut issued_writes,
                        &worker_stop,
                        &event_rx,
                    ) {
                        ramp_error = Some(error);
                        break;
                    }
                }
                if let Err(error) = drain_writes(&mut io, &mut local_samples, &mut stats, &event_rx)
                {
                    if ramp_error.is_none() {
                        ramp_error = Some(error);
                    }
                }
                if ramp_error.is_none() && (io.outstanding != 0 || io.free_buffers.len() != iodepth)
                {
                    ramp_error = Some(anyhow!(
                        "job {job} ramp drain invariant failed: outstanding={}, buffers={}/{}",
                        io.outstanding,
                        io.free_buffers.len(),
                        iodepth
                    ));
                }

                {
                    let mut state = worker_control.state.lock().unwrap();
                    if let Some(error) = ramp_error.as_ref() {
                        if state.error.is_none() {
                            state.error = Some(format!("{error:#}"));
                        }
                    }
                    state.ramp_done += 1;
                    worker_control.changed.notify_all();
                    while state.phase == BenchPhase::Ramp {
                        state = worker_control.changed.wait(state).unwrap();
                    }
                    if state.phase == BenchPhase::Stop {
                        return ramp_error.map_or(Ok(stats), Err);
                    }
                }

                while !worker_stop.load(Ordering::Relaxed) {
                    if let Err(error) = issue_one(
                        &volume,
                        &job_submit_tx,
                        pattern,
                        rwmixread,
                        min_blocks,
                        max_blocks,
                        max_start_lba,
                        iodepth,
                        job,
                        true,
                        &mut rng,
                        &mut read_buf,
                        &mut io,
                        &mut local_samples,
                        &mut stats,
                        &mut issued_writes,
                        &worker_stop,
                        &event_rx,
                    ) {
                        worker_control.record_error(&error);
                        worker_stop.store(true, Ordering::Relaxed);
                        break;
                    }
                }
                if let Err(error) = drain_writes(&mut io, &mut local_samples, &mut stats, &event_rx)
                {
                    worker_control.record_error(&error);
                }

                let mut merged = samples.lock().unwrap();
                merged.merge(local_samples);
                Ok(stats)
            });
        match spawn_result {
            Ok(handle) => handles.push(handle),
            Err(error) => {
                stop.store(true, Ordering::Relaxed);
                let mut state = control.state.lock().unwrap();
                state.phase = BenchPhase::Stop;
                control.changed.notify_all();
                drop(state);
                for handle in handles {
                    let _ = handle.join();
                }
                let _ = shutdown_submit_pipeline(submit_txs, submitter_handles, durability_handles);
                return Err(error.into());
            }
        }
    }

    {
        let mut state = control.state.lock().unwrap();
        while state.ready < cli.jobs && state.error.is_none() {
            if handles.iter().any(|handle| handle.is_finished()) {
                state.error = Some("bench job exited during setup".to_string());
                break;
            }
            let (next, _) = control
                .changed
                .wait_timeout(state, Duration::from_millis(100))
                .unwrap();
            state = next;
        }
        if state.error.is_none() {
            state.phase = BenchPhase::Ramp;
            control.changed.notify_all();
            while state.ramp_done < cli.jobs && state.error.is_none() {
                if handles.iter().any(|handle| handle.is_finished()) {
                    state.error = Some("bench job exited during ramp".to_string());
                    break;
                }
                let (next, _) = control
                    .changed
                    .wait_timeout(state, Duration::from_millis(100))
                    .unwrap();
                state = next;
            }
        }
        if let Some(error) = state.error.clone() {
            state.phase = BenchPhase::Stop;
            control.changed.notify_all();
            drop(state);
            for handle in handles {
                let _ = handle.join();
            }
            let _ = shutdown_submit_pipeline(submit_txs, submitter_handles, durability_handles);
            return Err(anyhow!(error));
        }
    }

    let baseline_status = match engine.status_snapshot() {
        Ok(status) => status,
        Err(error) => {
            let mut state = control.state.lock().unwrap();
            state.phase = BenchPhase::Stop;
            control.changed.notify_all();
            drop(state);
            for handle in handles {
                let _ = handle.join();
            }
            let _ = shutdown_submit_pipeline(submit_txs, submitter_handles, durability_handles);
            return Err(error.into());
        }
    };
    let measured_started = Instant::now();
    {
        let mut state = control.state.lock().unwrap();
        state.phase = BenchPhase::Measure;
        control.changed.notify_all();
    }
    let deadline = measured_started + Duration::from_secs(cli.runtime_secs);
    let mut state = control.state.lock().unwrap();
    while state.error.is_none() && Instant::now() < deadline {
        if handles.iter().any(|handle| handle.is_finished()) {
            state.error = Some("bench job exited during measurement".to_string());
            break;
        }
        let timeout = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(100));
        let (next, _) = control.changed.wait_timeout(state, timeout).unwrap();
        state = next;
    }
    let worker_error = state.error.clone();
    drop(state);
    let measured_elapsed = measured_started.elapsed();
    stop.store(true, Ordering::Relaxed);

    let mut stats = BenchStats::default();
    let mut join_error = None;
    for handle in handles {
        match handle.join() {
            Ok(Ok(worker_stats)) => stats.add(worker_stats),
            Ok(Err(error)) => {
                if join_error.is_none() {
                    join_error = Some(error);
                }
            }
            Err(_) => {
                if join_error.is_none() {
                    join_error = Some(anyhow!("worker panicked"));
                }
            }
        }
    }
    let completion_closure = measured_started.elapsed().saturating_sub(measured_elapsed);
    if let Some(error) = shutdown_submit_pipeline(submit_txs, submitter_handles, durability_handles)
    {
        if join_error.is_none() {
            join_error = Some(error);
        }
    }
    let worker_error = control.state.lock().unwrap().error.clone().or(worker_error);
    if let Some(error) = worker_error {
        return Err(anyhow!(error));
    }
    if let Some(error) = join_error {
        return Err(error);
    }
    let samples = Arc::try_unwrap(samples)
        .map_err(|_| anyhow!("latency samples still shared"))?
        .into_inner()
        .unwrap();
    validate_write_sample_cardinality(&samples, stats.write_ops)?;
    Ok(TimedRun {
        stats,
        samples,
        elapsed: measured_elapsed,
        completion_closure,
        baseline_status,
    })
}

fn validate_write_sample_cardinality(samples: &LatencySamples, write_ops: u64) -> Result<()> {
    let expected = samples.write_ns.len();
    let counts = [
        ("stats", write_ops as usize),
        ("submit_queue", samples.submit_queue_ns.len()),
        ("append_worker", samples.append_worker_ns.len()),
        (
            "post_submit_completion",
            samples.post_submit_completion_ns.len(),
        ),
        ("completion_delivery", samples.completion_delivery_ns.len()),
        ("frontend_total", samples.frontend_total_ns.len()),
    ];
    if let Some((name, actual)) = counts.into_iter().find(|(_, count)| *count != expected) {
        return Err(anyhow!(
            "write latency sample mismatch: write={expected}, {name}={actual}"
        ));
    }
    Ok(())
}

fn shutdown_submit_pipeline(
    submit_txs: Vec<Sender<SubmitTask>>,
    submitter_handles: Vec<thread::JoinHandle<()>>,
    durability_handles: Vec<thread::JoinHandle<()>>,
) -> Option<anyhow::Error> {
    drop(submit_txs);
    let mut first_error = None;
    for handle in submitter_handles {
        if handle.join().is_err() && first_error.is_none() {
            first_error = Some(anyhow!("append submitter panicked outside its supervisor"));
        }
    }
    for handle in durability_handles {
        if handle.join().is_err() && first_error.is_none() {
            first_error = Some(anyhow!(
                "durability dispatcher panicked outside its supervisor"
            ));
        }
    }
    first_error
}

fn run_durability_dispatcher(
    lane: usize,
    result_rx: Receiver<SubmitResult>,
    event_txs: &[Sender<JobEvent>],
    cpus: &[usize],
) -> Result<()> {
    if let Err(error) = pin_current_thread_to(cpus) {
        eprintln!("warn: failed to pin durability dispatcher {lane} to {cpus:?}: {error}");
    }

    // This is deliberately the same edge-coalesced scan model as the ublk
    // durability dispatcher. It timestamps completion independently of the
    // load-generator thread that eventually consumes the event.
    let (wake_tx, wake_rx) = crossbeam_channel::bounded::<()>(1);
    let mut pending = Vec::<PendingWrite>::new();
    let mut input_open = true;
    while input_open || !pending.is_empty() {
        if pending.is_empty() {
            match result_rx.recv() {
                Ok(result) => {
                    accept_dispatch_result(result, &wake_tx, event_txs, &mut pending)?;
                }
                Err(_) => input_open = false,
            }
        } else if input_open {
            crossbeam_channel::select! {
                recv(result_rx) -> result => match result {
                    Ok(result) => {
                        accept_dispatch_result(result, &wake_tx, event_txs, &mut pending)?;
                    }
                    Err(_) => input_open = false,
                },
                recv(wake_rx) -> _ => {},
            }
        } else {
            let _ = wake_rx.recv();
        }

        while let Ok(result) = result_rx.try_recv() {
            accept_dispatch_result(result, &wake_tx, event_txs, &mut pending)?;
        }
        while wake_rx.try_recv().is_ok() {}
        dispatch_durable_writes(&mut pending, event_txs)?;
    }
    Ok(())
}

fn accept_dispatch_result(
    result: SubmitResult,
    wake_tx: &Sender<()>,
    event_txs: &[Sender<JobEvent>],
    pending: &mut Vec<PendingWrite>,
) -> Result<()> {
    match result {
        SubmitResult::Pending(write) => {
            write.arm_wakeup(wake_tx)?;
            pending.push(write);
        }
        SubmitResult::Failed { job, buffer, error } => {
            route_job_event(event_txs, job, JobEvent::Failed { buffer, error })?;
        }
    }
    Ok(())
}

fn dispatch_durable_writes(
    pending: &mut Vec<PendingWrite>,
    event_txs: &[Sender<JobEvent>],
) -> Result<()> {
    let mut idx = 0;
    while idx < pending.len() {
        match pending[idx].poll_durability() {
            Ok(false) => {
                idx += 1;
                continue;
            }
            Err(error) => {
                let mut write = pending.swap_remove(idx);
                let job = write.job;
                write.ticket.take();
                let buffer = write
                    .buffer
                    .take()
                    .expect("pending write buffer already returned");
                route_job_event(
                    event_txs,
                    job,
                    JobEvent::Failed {
                        buffer,
                        error: error.to_string(),
                    },
                )?;
                continue;
            }
            Ok(true) => {}
        }
        let write = pending.swap_remove(idx);
        let job = write.job;
        let completed = write.finish_durable()?;
        route_job_event(event_txs, job, JobEvent::Complete(completed))?;
    }
    Ok(())
}

fn route_job_event(event_txs: &[Sender<JobEvent>], job: usize, event: JobEvent) -> Result<()> {
    let event_tx = event_txs
        .get(job)
        .ok_or_else(|| anyhow!("submit result references unknown job {job}"))?;
    // A disconnected receiver means the owning job has already exited. The
    // other jobs sharing this lane must continue draining normally.
    let _ = event_tx.send(event);
    Ok(())
}

fn broadcast_lane_failure(
    lane: usize,
    submit_lanes: usize,
    event_txs: &[Sender<JobEvent>],
    error: String,
) {
    for (job, event_tx) in event_txs.iter().enumerate() {
        if job_submit_lane(job, submit_lanes) == lane {
            let _ = event_tx.send(JobEvent::LaneFailed(error.clone()));
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn issue_one(
    volume: &onyx_storage::volume::OnyxVolume,
    submit_tx: &Sender<SubmitTask>,
    pattern: Pattern,
    rwmixread: u8,
    min_blocks: u64,
    max_blocks: u64,
    max_start_lba: u64,
    iodepth: usize,
    job: usize,
    measured: bool,
    rng: &mut XorShift64,
    read_buf: &mut [u8],
    io: &mut JobIoState,
    samples: &mut LatencySamples,
    stats: &mut BenchStats,
    issued_writes: &mut u64,
    stop: &AtomicBool,
    event_rx: &Receiver<JobEvent>,
) -> Result<()> {
    service_job_events(io, samples, stats, event_rx, false)?;
    while io.outstanding >= iodepth || io.free_buffers.is_empty() {
        service_job_events(io, samples, stats, event_rx, true)?;
    }
    if measured && stop.load(Ordering::Relaxed) {
        return Ok(());
    }
    let blocks = min_blocks + (rng.next_u64() % (max_blocks - min_blocks + 1));
    let len = (blocks * BLOCK_SIZE as u64) as usize;
    let start_lba = if max_start_lba == 0 {
        0
    } else {
        rng.next_u64() % (max_start_lba + 1)
    };
    let offset = start_lba * BLOCK_SIZE as u64;
    let is_read = (rng.next_u64() % 100) < rwmixread as u64;
    if is_read {
        let started = Instant::now();
        volume.read_into(offset, &mut read_buf[..len])?;
        if measured {
            samples.read_ns.push(started.elapsed().as_nanos() as u64);
            stats.read_ops += 1;
            stats.read_bytes += len as u64;
        }
        service_job_events(io, samples, stats, event_rx, false)?;
        return Ok(());
    }

    // Payload generation is load-generator work, not engine write latency.
    let mut buffer = io.free_buffers.pop().expect("capacity checked above");
    fill_buffer(pattern, &mut buffer[..len], rng, job, *issued_writes);
    *issued_writes = (*issued_writes).saturating_add(1);
    let started = Instant::now();
    let task = SubmitTask {
        job,
        offset,
        len,
        buffer,
        started,
        measured,
    };
    if let Err(error) = submit_tx.send(task) {
        io.free_buffers.push(error.0.buffer);
        return Err(anyhow!("append submitter queue closed"));
    }
    io.outstanding += 1;
    Ok(())
}

fn drain_writes(
    io: &mut JobIoState,
    samples: &mut LatencySamples,
    stats: &mut BenchStats,
    event_rx: &Receiver<JobEvent>,
) -> Result<()> {
    let mut first_error = None;
    while io.outstanding > 0 {
        if let Err(error) = service_job_events(io, samples, stats, event_rx, true) {
            if first_error.is_none() {
                first_error = Some(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn service_job_events(
    io: &mut JobIoState,
    samples: &mut LatencySamples,
    stats: &mut BenchStats,
    event_rx: &Receiver<JobEvent>,
    block: bool,
) -> Result<usize> {
    let event = if block {
        match event_rx.recv() {
            Ok(event) => event,
            Err(_) => {
                io.outstanding = 0;
                return Err(anyhow!("job event channel closed with IO outstanding"));
            }
        }
    } else {
        match event_rx.try_recv() {
            Ok(event) => event,
            Err(crossbeam_channel::TryRecvError::Empty) => return Ok(0),
            Err(crossbeam_channel::TryRecvError::Disconnected) => {
                io.outstanding = 0;
                return Err(anyhow!("job event channel closed"));
            }
        }
    };
    accept_job_event(io, samples, stats, event)?;
    Ok(1)
}

fn accept_job_event(
    io: &mut JobIoState,
    samples: &mut LatencySamples,
    stats: &mut BenchStats,
    event: JobEvent,
) -> Result<()> {
    match event {
        JobEvent::Complete(completed) => {
            let CompletedWrite {
                buffer,
                started,
                submitted,
                completed_at,
                submit_queue_ns,
                append_worker_ns,
                bytes,
                measured,
            } = completed;
            io.free_buffers.push(buffer);
            let received_at = Instant::now();
            if measured {
                samples
                    .write_ns
                    .push(completed_at.saturating_duration_since(started).as_nanos() as u64);
                samples.submit_queue_ns.push(submit_queue_ns);
                samples.append_worker_ns.push(append_worker_ns);
                samples
                    .post_submit_completion_ns
                    .push(completed_at.saturating_duration_since(submitted).as_nanos() as u64);
                samples.completion_delivery_ns.push(
                    received_at
                        .saturating_duration_since(completed_at)
                        .as_nanos() as u64,
                );
                samples
                    .frontend_total_ns
                    .push(received_at.saturating_duration_since(started).as_nanos() as u64);
                stats.write_ops += 1;
                stats.write_bytes += bytes;
            }
            if io.outstanding == 0 {
                return Err(anyhow!("completion received with no outstanding IO"));
            }
            io.outstanding -= 1;
            Ok(())
        }
        JobEvent::Failed { buffer, error } => {
            io.free_buffers.push(buffer);
            if io.outstanding == 0 {
                return Err(anyhow!(
                    "append failure received with no outstanding IO: {error}"
                ));
            }
            io.outstanding -= 1;
            Err(anyhow!(error))
        }
        JobEvent::LaneFailed(error) => {
            io.outstanding = 0;
            Err(anyhow!(error))
        }
    }
}

fn wait_for_pending_drain(engine: &OnyxEngine, timeout: Duration) -> bool {
    let Some(pool) = engine.buffer_pool() else {
        return true;
    };
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pool.pending_count() == 0 {
            return true;
        }
        thread::sleep(Duration::from_millis(50));
    }
    pool.pending_count() == 0
}

fn wait_for_physical_drain(engine: &OnyxEngine, timeout: Duration) -> bool {
    let Some(pool) = engine.buffer_pool() else {
        return true;
    };
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pool.physical_is_empty() {
            return true;
        }
        thread::sleep(Duration::from_millis(50));
    }
    pool.physical_is_empty()
}

fn status_physical_used_bytes(status: &EngineStatusSnapshot) -> u64 {
    status
        .buffer_shards
        .iter()
        .map(|shard| shard.used_bytes)
        .sum()
}

fn validate_remote_sample_cardinality(
    samples: &RemoteLatencySamples,
    write_ops: u64,
) -> Result<()> {
    let expected = samples.client_api_total_ns.len();
    let counts = [
        ("stats", write_ops as usize),
        ("client_transport", samples.client_transport_ns.len()),
        ("server_total", samples.server_total_ns.len()),
        ("server_submit_queue", samples.server_submit_queue_ns.len()),
        (
            "server_engine_submit",
            samples.server_engine_submit_ns.len(),
        ),
        ("server_durable_wait", samples.server_durable_wait_ns.len()),
        (
            "server_completion_dispatch",
            samples.server_completion_dispatch_ns.len(),
        ),
        ("server_other", samples.server_other_ns.len()),
    ];
    if let Some((name, actual)) = counts.into_iter().find(|(_, count)| *count != expected) {
        return Err(anyhow!(
            "remote latency sample mismatch: client_api_total={expected}, {name}={actual}"
        ));
    }
    Ok(())
}

fn print_remote_report(
    cli: &Cli,
    socket_path: &Path,
    volume_info: &RemoteVolumeInfo,
    configured_submit_lanes: usize,
    mut run: RemoteTimedRun,
    drain: &DrainReport,
    metrics: &EngineMetricsSnapshot,
) -> Result<()> {
    run.samples.client_api_total_ns.sort_unstable();
    run.samples.client_transport_ns.sort_unstable();
    run.samples.server_total_ns.sort_unstable();
    run.samples.server_submit_queue_ns.sort_unstable();
    run.samples.server_engine_submit_ns.sort_unstable();
    run.samples.server_durable_wait_ns.sort_unstable();
    run.samples.server_completion_dispatch_ns.sort_unstable();
    run.samples.server_other_ns.sort_unstable();

    let secs = run.elapsed.as_secs_f64().max(f64::MIN_POSITIVE);
    let write_iops = run.stats.write_ops as f64 / secs;
    let throughput_mib_s = run.stats.write_bytes as f64 / 1024.0 / 1024.0 / secs;
    let api_total = remote_latency_json(&run.samples.client_api_total_ns);
    let report = serde_json::json!({
        "kind": "onyx-engine-bench",
        "mode": "remote-api",
        "embedded": false,
        "socket_path": socket_path.display().to_string(),
        "protocol_request_header_bytes": REQUEST_HEADER_LEN,
        "protocol_response_header_bytes": RESPONSE_HEADER_LEN,
        "volume": cli.volume,
        "volume_size_bytes": volume_info.size_bytes,
        "volume_compression": volume_info.compression,
        "runtime_secs": run.elapsed.as_secs_f64(),
        "completion_closure_secs": run.completion_closure.as_secs_f64(),
        "requested_runtime_secs": cli.runtime_secs,
        "ramp_secs": cli.ramp_secs,
        "jobs": cli.jobs,
        "configured_server_submit_lanes": configured_submit_lanes,
        "server_workers_per_lane": run.server_workers_per_lane,
        "configured_server_submit_workers": configured_submit_lanes.saturating_mul(run.server_workers_per_lane as usize),
        "server_submit_workers_for_active_connections": cli.jobs.min(configured_submit_lanes).saturating_mul(run.server_workers_per_lane as usize),
        "iodepth": cli.iodepth,
        "inflight_target": cli.jobs.saturating_mul(cli.iodepth),
        "rwmixread": cli.rwmixread,
        "pattern": cli.pattern.as_str(),
        "seed": cli.seed,
        "block_size_bytes": BLOCK_SIZE,
        "working_set_bytes": cli.working_set,
        "read_iops": 0.0,
        "write_iops": write_iops,
        "total_iops": write_iops,
        "throughput_mib_s": throughput_mib_s,
        "write_ops": run.stats.write_ops,
        "write_bytes": run.stats.write_bytes,
        "write_latency_scope": "client_request_start_to_response_header",
        "client_transport_scope": "client_send_plus_server_response_queue_and_socket_delivery",
        "server_total_scope": "request_payload_received_to_durable_response_queued",
        "server_submit_queue_scope": "server_lane_enqueue_to_submit_worker_start",
        "server_engine_submit_scope": "write_aligned_deferred_call",
        "server_durable_wait_scope": "ticket_return_to_actual_durable_watermark",
        "server_completion_dispatch_scope": "durable_watermark_to_server_dispatcher_observation",
        "write_p50_ns": percentile(&run.samples.client_api_total_ns, 50.0),
        "write_p95_ns": percentile(&run.samples.client_api_total_ns, 95.0),
        "write_p99_ns": percentile(&run.samples.client_api_total_ns, 99.0),
        "write_p999_ns": percentile(&run.samples.client_api_total_ns, 99.9),
        "client_api_total": api_total,
        "client_transport": remote_latency_json(&run.samples.client_transport_ns),
        "server_total": remote_latency_json(&run.samples.server_total_ns),
        "server_submit_queue": remote_latency_json(&run.samples.server_submit_queue_ns),
        "server_engine_submit": remote_latency_json(&run.samples.server_engine_submit_ns),
        "server_durable_wait": remote_latency_json(&run.samples.server_durable_wait_ns),
        "server_completion_dispatch": remote_latency_json(&run.samples.server_completion_dispatch_ns),
        "server_other": remote_latency_json(&run.samples.server_other_ns),
        "engine_metrics_delta": metrics,
        "drain": {
            "pending_before": drain.pending_before,
            "physical_used_before_bytes": drain.physical_used_before_bytes,
            "physical_fill_before_pct": drain.physical_fill_before_pct,
            "pending_after_timed": drain.pending_after_timed,
            "physical_used_after_timed_bytes": drain.physical_used_after_timed_bytes,
            "physical_fill_after_timed_pct": drain.physical_fill_after_timed_pct,
            "pending_drained": drain.pending_drained,
            "pending_zero_secs": drain.pending_drained.then(|| drain.pending_drain_elapsed.as_secs_f64()),
            "pending_after_pending_drain": drain.pending_after_pending_drain,
            "physical_used_after_pending_drain_bytes": drain.physical_used_after_pending_drain_bytes,
            "physical_fill_after_pending_drain_pct": drain.physical_fill_after_pending_drain_pct,
            "physical_drained": drain.physical_drained,
            "physical_zero_secs": drain.physical_drained.then(|| drain.physical_drain_elapsed.as_secs_f64()),
            "pending_after_physical_drain": drain.pending_after_physical_drain,
            "physical_used_after_physical_drain_bytes": drain.physical_used_after_physical_drain_bytes,
            "physical_fill_after_physical_drain_pct": drain.physical_fill_after_physical_drain_pct,
        },
    });
    let stdout = std::io::stdout();
    let mut output = stdout.lock();
    serde_json::to_writer_pretty(&mut output, &report)?;
    writeln!(output)?;
    Ok(())
}

fn remote_latency_json(values: &[u64]) -> serde_json::Value {
    let mean_ns = if values.is_empty() {
        0.0
    } else {
        values.iter().map(|value| *value as u128).sum::<u128>() as f64 / values.len() as f64
    };
    serde_json::json!({
        "samples": values.len(),
        "mean_ns": mean_ns,
        "p50_ns": percentile(values, 50.0),
        "p95_ns": percentile(values, 95.0),
        "p99_ns": percentile(values, 99.0),
        "p999_ns": percentile(values, 99.9),
        "max_ns": values.last().copied().unwrap_or(0),
    })
}

fn print_report(
    cli: &Cli,
    stats: BenchStats,
    mut samples: LatencySamples,
    elapsed: Duration,
    completion_closure: Duration,
    drain: &DrainReport,
    metrics: &EngineMetricsSnapshot,
    meta: Option<&MetaMemorySnapshot>,
) {
    samples.read_ns.sort_unstable();
    samples.write_ns.sort_unstable();
    samples.submit_queue_ns.sort_unstable();
    samples.append_worker_ns.sort_unstable();
    samples.post_submit_completion_ns.sort_unstable();
    samples.completion_delivery_ns.sort_unstable();
    samples.frontend_total_ns.sort_unstable();
    let secs = elapsed.as_secs_f64().max(f64::MIN_POSITIVE);
    let read_iops = stats.read_ops as f64 / secs;
    let write_iops = stats.write_ops as f64 / secs;
    let total_iops = stats.total_ops() as f64 / secs;
    let mibps = stats.total_bytes() as f64 / 1024.0 / 1024.0 / secs;
    let avg = |num: u64, den: u64| -> f64 {
        if den == 0 {
            0.0
        } else {
            num as f64 / den as f64
        }
    };
    let mapped_lbas = metrics.read_lv3_hits;
    let lv3_bytes_per_lba = avg(metrics.lv3_read_compressed_bytes, mapped_lbas);
    let lv3_reads_per_submit = avg(metrics.lv3_read_ops, metrics.read_submit_calls);
    let read_pool_batch_avg = avg(metrics.read_pool_batch_ops, metrics.read_pool_batches);
    let read_pool_queue_p95 =
        latency_bucket_percentile(&metrics.read_pool_queue_wait_latency_buckets, 95.0);
    let read_pool_queue_p99 =
        latency_bucket_percentile(&metrics.read_pool_queue_wait_latency_buckets, 99.0);
    let read_pool_queue_p999 =
        latency_bucket_percentile(&metrics.read_pool_queue_wait_latency_buckets, 99.9);
    let read_pool_submit_p95 =
        latency_bucket_percentile(&metrics.read_pool_submit_wait_latency_buckets, 95.0);
    let read_pool_submit_p99 =
        latency_bucket_percentile(&metrics.read_pool_submit_wait_latency_buckets, 99.0);
    let read_pool_submit_p999 =
        latency_bucket_percentile(&metrics.read_pool_submit_wait_latency_buckets, 99.9);
    let read_pool_decode_p99 =
        latency_bucket_percentile(&metrics.read_pool_decode_latency_buckets, 99.0);
    let worker_stats = read_pool_worker_stats(metrics);
    let read_pool_worker_top_share_pct = if metrics.read_pool_batch_ops == 0 {
        0.0
    } else {
        worker_stats.top_requests as f64 * 100.0 / metrics.read_pool_batch_ops as f64
    };
    let read_submit_unit_io_p95 =
        latency_bucket_percentile(&metrics.read_submit_unit_io_latency_buckets, 95.0);
    let read_submit_unit_io_p99 =
        latency_bucket_percentile(&metrics.read_submit_unit_io_latency_buckets, 99.0);
    let read_submit_unit_io_p999 =
        latency_bucket_percentile(&metrics.read_submit_unit_io_latency_buckets, 99.9);
    let fine_p99 = |buckets: &[u64]| {
        bounded_latency_bucket_percentile(
            buckets,
            &metrics.buffer_lv2_latency_bucket_upper_bounds_ns,
            99.0,
        )
    };
    let fine_count = |buckets: &[u64]| buckets.iter().copied().sum::<u64>();
    let durable_p50 = bounded_latency_bucket_percentile(
        &metrics.buffer_append_wait_durable_fine_latency_buckets,
        &metrics.buffer_lv2_latency_bucket_upper_bounds_ns,
        50.0,
    );
    let durable_p95 = bounded_latency_bucket_percentile(
        &metrics.buffer_append_wait_durable_fine_latency_buckets,
        &metrics.buffer_lv2_latency_bucket_upper_bounds_ns,
        95.0,
    );
    let durable_p99 = fine_p99(&metrics.buffer_append_wait_durable_fine_latency_buckets);
    let durable_p999 = bounded_latency_bucket_percentile(
        &metrics.buffer_append_wait_durable_fine_latency_buckets,
        &metrics.buffer_lv2_latency_bucket_upper_bounds_ns,
        99.9,
    );

    println!("{{");
    println!("  \"kind\": \"onyx-engine-bench\",");
    println!(
        "  \"volume\": {},",
        serde_json::to_string(&cli.volume).unwrap()
    );
    println!("  \"runtime_secs\": {:.3},", secs);
    println!(
        "  \"completion_closure_secs\": {:.6},",
        completion_closure.as_secs_f64()
    );
    println!("  \"requested_runtime_secs\": {},", cli.runtime_secs);
    println!("  \"ramp_secs\": {},", cli.ramp_secs);
    println!("  \"jobs\": {},", cli.jobs);
    println!("  \"iodepth\": {},", cli.iodepth);
    println!("  \"submitters\": {},", cli.submitters);
    println!("  \"submit_lanes\": {},", cli.submit_lanes);
    println!("  \"durability_dispatchers\": {},", cli.submit_lanes);
    println!(
        "  \"submitters_per_lane_min\": {},",
        cli.submitters / cli.submit_lanes
    );
    println!(
        "  \"submitters_per_lane_max\": {},",
        cli.submitters.div_ceil(cli.submit_lanes)
    );
    println!(
        "  \"inflight_target\": {},",
        cli.jobs.saturating_mul(cli.iodepth)
    );
    println!("  \"rwmixread\": {},", cli.rwmixread);
    println!("  \"pattern\": \"{}\",", cli.pattern.as_str());
    println!("  \"seed\": {},", json_option_u64(cli.seed));
    println!("  \"working_set_bytes\": {},", cli.working_set);
    println!("  \"read_iops\": {:.3},", read_iops);
    println!("  \"write_iops\": {:.3},", write_iops);
    println!("  \"total_iops\": {:.3},", total_iops);
    println!("  \"throughput_mib_s\": {:.3},", mibps);
    println!("  \"write_latency_scope\": \"request_start_to_durable_dispatcher_confirmation\",");
    println!("  \"read_p50_ns\": {},", percentile(&samples.read_ns, 50.0));
    println!("  \"read_p95_ns\": {},", percentile(&samples.read_ns, 95.0));
    println!("  \"read_p99_ns\": {},", percentile(&samples.read_ns, 99.0));
    println!(
        "  \"read_p999_ns\": {},",
        percentile(&samples.read_ns, 99.9)
    );
    println!(
        "  \"write_p50_ns\": {},",
        percentile(&samples.write_ns, 50.0)
    );
    println!(
        "  \"write_p95_ns\": {},",
        percentile(&samples.write_ns, 95.0)
    );
    println!(
        "  \"write_p99_ns\": {},",
        percentile(&samples.write_ns, 99.0)
    );
    println!(
        "  \"write_p999_ns\": {},",
        percentile(&samples.write_ns, 99.9)
    );
    println!("  \"write_latency_samples\": {},", samples.write_ns.len());
    println!(
        "  \"frontend_total_p50_ns\": {},",
        percentile(&samples.frontend_total_ns, 50.0)
    );
    println!(
        "  \"frontend_total_p95_ns\": {},",
        percentile(&samples.frontend_total_ns, 95.0)
    );
    println!(
        "  \"frontend_total_p99_ns\": {},",
        percentile(&samples.frontend_total_ns, 99.0)
    );
    println!(
        "  \"frontend_total_p999_ns\": {},",
        percentile(&samples.frontend_total_ns, 99.9)
    );
    println!(
        "  \"frontend_total_samples\": {},",
        samples.frontend_total_ns.len()
    );
    println!(
        "  \"submit_queue_samples\": {},",
        samples.submit_queue_ns.len()
    );
    println!(
        "  \"submit_queue_p50_ns\": {},",
        percentile(&samples.submit_queue_ns, 50.0)
    );
    println!(
        "  \"submit_queue_p95_ns\": {},",
        percentile(&samples.submit_queue_ns, 95.0)
    );
    println!(
        "  \"submit_queue_p99_ns\": {},",
        percentile(&samples.submit_queue_ns, 99.0)
    );
    println!(
        "  \"submit_queue_p999_ns\": {},",
        percentile(&samples.submit_queue_ns, 99.9)
    );
    println!(
        "  \"append_worker_p50_ns\": {},",
        percentile(&samples.append_worker_ns, 50.0)
    );
    println!(
        "  \"append_worker_p95_ns\": {},",
        percentile(&samples.append_worker_ns, 95.0)
    );
    println!(
        "  \"append_worker_p99_ns\": {},",
        percentile(&samples.append_worker_ns, 99.0)
    );
    println!(
        "  \"append_worker_p999_ns\": {},",
        percentile(&samples.append_worker_ns, 99.9)
    );
    println!(
        "  \"append_worker_samples\": {},",
        samples.append_worker_ns.len()
    );
    println!(
        "  \"post_submit_completion_p50_ns\": {},",
        percentile(&samples.post_submit_completion_ns, 50.0)
    );
    println!(
        "  \"post_submit_completion_p95_ns\": {},",
        percentile(&samples.post_submit_completion_ns, 95.0)
    );
    println!(
        "  \"post_submit_completion_p99_ns\": {},",
        percentile(&samples.post_submit_completion_ns, 99.0)
    );
    println!(
        "  \"post_submit_completion_p999_ns\": {},",
        percentile(&samples.post_submit_completion_ns, 99.9)
    );
    println!(
        "  \"post_submit_completion_samples\": {},",
        samples.post_submit_completion_ns.len()
    );
    println!(
        "  \"completion_delivery_p50_ns\": {},",
        percentile(&samples.completion_delivery_ns, 50.0)
    );
    println!(
        "  \"completion_delivery_p95_ns\": {},",
        percentile(&samples.completion_delivery_ns, 95.0)
    );
    println!(
        "  \"completion_delivery_p99_ns\": {},",
        percentile(&samples.completion_delivery_ns, 99.0)
    );
    println!(
        "  \"completion_delivery_p999_ns\": {},",
        percentile(&samples.completion_delivery_ns, 99.9)
    );
    println!(
        "  \"completion_delivery_samples\": {},",
        samples.completion_delivery_ns.len()
    );
    println!(
        "  \"pending_before\": {},",
        json_option_u64(drain.pending_before)
    );
    println!(
        "  \"physical_used_before_bytes\": {},",
        drain.physical_used_before_bytes
    );
    println!(
        "  \"physical_fill_before_pct\": {},",
        json_option_u8(drain.physical_fill_before_pct)
    );
    println!(
        "  \"pending_after_timed\": {},",
        json_option_u64(drain.pending_after_timed)
    );
    println!(
        "  \"physical_used_after_timed_bytes\": {},",
        drain.physical_used_after_timed_bytes
    );
    println!(
        "  \"physical_fill_after_timed_pct\": {},",
        json_option_u8(drain.physical_fill_after_timed_pct)
    );
    println!("  \"pending_drained\": {},", drain.pending_drained);
    println!(
        "  \"pending_drain_secs\": {:.3},",
        drain.pending_drain_elapsed.as_secs_f64()
    );
    println!(
        "  \"pending_after_pending_drain\": {},",
        json_option_u64(drain.pending_after_pending_drain)
    );
    println!(
        "  \"physical_used_after_pending_drain_bytes\": {},",
        drain.physical_used_after_pending_drain_bytes
    );
    println!(
        "  \"physical_fill_after_pending_drain_pct\": {},",
        json_option_u8(drain.physical_fill_after_pending_drain_pct)
    );
    println!("  \"physical_drained\": {},", drain.physical_drained);
    println!(
        "  \"physical_drain_secs\": {:.3},",
        drain.physical_drain_elapsed.as_secs_f64()
    );
    println!(
        "  \"pending_after_physical_drain\": {},",
        json_option_u64(drain.pending_after_physical_drain)
    );
    println!(
        "  \"physical_used_after_physical_drain_bytes\": {},",
        drain.physical_used_after_physical_drain_bytes
    );
    println!(
        "  \"physical_fill_after_physical_drain_pct\": {},",
        json_option_u8(drain.physical_fill_after_physical_drain_pct)
    );
    println!("  \"buffer_appends\": {},", metrics.buffer_appends);
    println!(
        "  \"buffer_append_prepare_avg_ns\": {:.3},",
        avg(metrics.buffer_append_prepare_ns, metrics.buffer_appends)
    );
    println!(
        "  \"buffer_append_prepare_samples\": {},",
        fine_count(&metrics.buffer_append_prepare_latency_buckets)
    );
    println!(
        "  \"buffer_append_prepare_p99_ns\": {},",
        latency_bucket_percentile(&metrics.buffer_append_prepare_latency_buckets, 99.0)
    );
    println!(
        "  \"buffer_append_wait_durable_avg_ns\": {:.3},",
        avg(
            metrics.buffer_append_wait_durable_ns,
            metrics.buffer_appends
        )
    );
    println!(
        "  \"buffer_append_wait_durable_samples\": {},",
        fine_count(&metrics.buffer_append_wait_durable_fine_latency_buckets)
    );
    println!("  \"buffer_append_wait_durable_p50_ns\": {durable_p50},");
    println!("  \"buffer_append_wait_durable_p95_ns\": {durable_p95},");
    println!("  \"buffer_append_wait_durable_p99_ns\": {durable_p99},");
    println!("  \"buffer_append_wait_durable_p999_ns\": {durable_p999},");
    print_fine_stage(
        "buffer_lv2_staging_queue",
        &metrics.buffer_lv2_staging_queue_latency_buckets,
        fine_p99(&metrics.buffer_lv2_staging_queue_latency_buckets),
    );
    print_fine_stage(
        "buffer_lv2_prepared_queue",
        &metrics.buffer_lv2_prepared_queue_latency_buckets,
        fine_p99(&metrics.buffer_lv2_prepared_queue_latency_buckets),
    );
    print_fine_stage(
        "buffer_lv2_group_collect",
        &metrics.buffer_lv2_group_collect_latency_buckets,
        fine_p99(&metrics.buffer_lv2_group_collect_latency_buckets),
    );
    print_fine_stage(
        "buffer_lv2_payload_write",
        &metrics.buffer_lv2_payload_write_latency_buckets,
        fine_p99(&metrics.buffer_lv2_payload_write_latency_buckets),
    );
    print_fine_stage(
        "buffer_lv2_checkpoint_write",
        &metrics.buffer_lv2_checkpoint_write_latency_buckets,
        fine_p99(&metrics.buffer_lv2_checkpoint_write_latency_buckets),
    );
    print_fine_stage(
        "buffer_lv2_root_flush",
        &metrics.buffer_lv2_root_flush_latency_buckets,
        fine_p99(&metrics.buffer_lv2_root_flush_latency_buckets),
    );
    print_fine_stage(
        "buffer_lv2_watermark_dispatch",
        &metrics.buffer_lv2_watermark_dispatch_latency_buckets,
        fine_p99(&metrics.buffer_lv2_watermark_dispatch_latency_buckets),
    );
    println!(
        "  \"buffer_sync_entries_per_batch\": {:.3},",
        avg(metrics.buffer_sync_entries, metrics.buffer_sync_batches)
    );
    println!(
        "  \"buffer_backpressure_events\": {},",
        metrics.buffer_backpressure_events
    );
    println!(
        "  \"buffer_backpressure_wait_ns\": {},",
        metrics.buffer_backpressure_wait_ns
    );
    println!(
        "  \"buffer_throttle_count\": {},",
        metrics.buffer_throttle_count
    );
    println!(
        "  \"buffer_throttle_us_total\": {},",
        metrics.buffer_throttle_us_total
    );
    println!(
        "  \"buffer_throttle_us_max\": {},",
        metrics.buffer_throttle_us_max
    );
    println!("  \"read_submit_calls\": {},", metrics.read_submit_calls);
    println!(
        "  \"read_submit_total_ns\": {},",
        metrics.read_submit_total_ns
    );
    println!(
        "  \"read_submit_buffer_lookup_ns\": {},",
        metrics.read_submit_buffer_lookup_ns
    );
    println!(
        "  \"read_submit_meta_get_ns\": {},",
        metrics.read_submit_meta_get_ns
    );
    println!(
        "  \"read_submit_unit_io_ns\": {},",
        metrics.read_submit_unit_io_ns
    );
    println!(
        "  \"read_submit_unit_io_p95_ns\": {},",
        read_submit_unit_io_p95
    );
    println!(
        "  \"read_submit_unit_io_p99_ns\": {},",
        read_submit_unit_io_p99
    );
    println!(
        "  \"read_submit_unit_io_p999_ns\": {},",
        read_submit_unit_io_p999
    );
    println!("  \"read_buffer_hits\": {},", metrics.read_buffer_hits);
    println!("  \"read_lv3_hits\": {},", metrics.read_lv3_hits);
    println!("  \"lv3_read_ops\": {},", metrics.lv3_read_ops);
    println!(
        "  \"lv3_read_compressed_bytes\": {},",
        metrics.lv3_read_compressed_bytes
    );
    println!(
        "  \"lv3_read_bytes_per_mapped_lba\": {:.3},",
        lv3_bytes_per_lba
    );
    println!("  \"lv3_reads_per_submit\": {:.3},", lv3_reads_per_submit);
    println!("  \"read_unmapped\": {},", metrics.read_unmapped);
    println!("  \"read_pool_requests\": {},", metrics.read_pool_requests);
    println!("  \"read_pool_batches\": {},", metrics.read_pool_batches);
    println!(
        "  \"read_pool_batch_ops\": {},",
        metrics.read_pool_batch_ops
    );
    println!("  \"read_pool_batch_avg\": {:.3},", read_pool_batch_avg);
    println!("  \"read_pool_worker_active\": {},", worker_stats.active);
    println!("  \"read_pool_worker_top_idx\": {},", worker_stats.top_idx);
    println!(
        "  \"read_pool_worker_top_requests\": {},",
        worker_stats.top_requests
    );
    println!(
        "  \"read_pool_worker_top_share_pct\": {:.3},",
        read_pool_worker_top_share_pct
    );
    println!(
        "  \"read_pool_worker_top_queue_wait_avg_ns\": {:.3},",
        avg_u64(worker_stats.top_queue_wait_ns, worker_stats.top_requests)
    );
    println!(
        "  \"read_pool_worker_top_submit_wait_avg_ns\": {:.3},",
        avg_u64(worker_stats.top_submit_wait_ns, worker_stats.top_batches)
    );
    println!(
        "  \"read_pool_queue_wait_ns\": {},",
        metrics.read_pool_queue_wait_ns
    );
    println!(
        "  \"read_pool_queue_wait_p95_ns\": {},",
        read_pool_queue_p95
    );
    println!(
        "  \"read_pool_queue_wait_p99_ns\": {},",
        read_pool_queue_p99
    );
    println!(
        "  \"read_pool_queue_wait_p999_ns\": {},",
        read_pool_queue_p999
    );
    println!(
        "  \"read_pool_coalesce_wait_ns\": {},",
        metrics.read_pool_coalesce_wait_ns
    );
    println!("  \"read_pool_alloc_ns\": {},", metrics.read_pool_alloc_ns);
    println!(
        "  \"read_pool_submit_wait_ns\": {},",
        metrics.read_pool_submit_wait_ns
    );
    println!(
        "  \"read_pool_submit_wait_p95_ns\": {},",
        read_pool_submit_p95
    );
    println!(
        "  \"read_pool_submit_wait_p99_ns\": {},",
        read_pool_submit_p99
    );
    println!(
        "  \"read_pool_submit_wait_p999_ns\": {},",
        read_pool_submit_p999
    );
    println!(
        "  \"read_pool_decode_ns\": {},",
        metrics.read_pool_decode_ns
    );
    println!("  \"read_pool_decode_p99_ns\": {},", read_pool_decode_p99);
    println!("  \"dedup_lookups\": {},", metrics.dedup_lookup_ops);
    println!("  \"dedup_lookup_ns\": {},", metrics.dedup_lookup_ns);
    println!("  \"dedup_misses\": {},", metrics.dedup_misses);
    println!("  \"dedup_hits\": {},", metrics.dedup_hits);
    println!(
        "  \"flush_writer_total_ns\": {},",
        metrics.flush_writer_total_ns
    );
    println!(
        "  \"flush_writer_meta_ns\": {},",
        metrics.flush_writer_meta_ns
    );
    println!("  \"flush_errors\": {},", metrics.flush_errors);
    println!("  \"read_crc_errors\": {},", metrics.read_crc_errors);
    print_meta_report(meta);
    println!("}}");
}

fn print_meta_report(meta: Option<&MetaMemorySnapshot>) {
    let Some(meta) = meta else {
        println!("  \"metadb_available\": false");
        return;
    };
    println!("  \"metadb_available\": true,");
    println!("  \"metadb_commit_success\": {},", meta.commit_success);
    println!("  \"metadb_commit_ops\": {},", meta.commit_ops);
    println!("  \"metadb_commit_total_us\": {},", meta.commit_total_us);
    println!(
        "  \"metadb_commit_total_avg_us\": {:.3},",
        avg_u64(meta.commit_total_us, meta.commit_success)
    );
    println!(
        "  \"metadb_commit_total_max_us\": {},",
        meta.commit_total_max_us
    );
    println!(
        "  \"metadb_commit_wal_submit_us\": {},",
        meta.commit_wal_submit_us
    );
    println!(
        "  \"metadb_commit_wal_submit_avg_us\": {:.3},",
        avg_u64(meta.commit_wal_submit_us, meta.commit_success)
    );
    println!(
        "  \"metadb_commit_wal_submit_max_us\": {},",
        meta.commit_wal_submit_max_us
    );
    println!(
        "  \"metadb_commit_apply_wait_us\": {},",
        meta.commit_apply_wait_us
    );
    println!(
        "  \"metadb_commit_apply_wait_avg_us\": {:.3},",
        avg_u64(meta.commit_apply_wait_us, meta.commit_success)
    );
    println!(
        "  \"metadb_commit_apply_wait_max_us\": {},",
        meta.commit_apply_wait_max_us
    );
    println!(
        "  \"metadb_commit_apply_gate_wait_us\": {},",
        meta.commit_apply_gate_wait_us
    );
    println!(
        "  \"metadb_commit_apply_gate_wait_avg_us\": {:.3},",
        avg_u64(meta.commit_apply_gate_wait_us, meta.commit_success)
    );
    println!(
        "  \"metadb_commit_apply_gate_wait_max_us\": {},",
        meta.commit_apply_gate_wait_max_us
    );
    println!("  \"metadb_commit_apply_us\": {},", meta.commit_apply_us);
    println!(
        "  \"metadb_commit_apply_avg_us\": {:.3},",
        avg_u64(meta.commit_apply_us, meta.commit_success)
    );
    println!(
        "  \"metadb_commit_apply_max_us\": {},",
        meta.commit_apply_max_us
    );
    println!(
        "  \"metadb_commit_apply_l2p_wait_us\": {},",
        meta.commit_apply_l2p_wait_us
    );
    println!(
        "  \"metadb_commit_apply_rc_wait_us\": {},",
        meta.commit_apply_rc_wait_us
    );
    println!(
        "  \"metadb_commit_apply_dedup_wait_us\": {},",
        meta.commit_apply_dedup_wait_us
    );
    println!("  \"metadb_wal_submit_calls\": {},", meta.wal_submit_calls);
    println!(
        "  \"metadb_wal_submit_wait_us\": {},",
        meta.wal_submit_wait_us
    );
    println!(
        "  \"metadb_wal_submit_wait_avg_us\": {:.3},",
        avg_u64(meta.wal_submit_wait_us, meta.wal_submit_calls)
    );
    println!(
        "  \"metadb_wal_submit_wait_max_us\": {},",
        meta.wal_submit_wait_max_us
    );
    println!("  \"metadb_wal_batches\": {},", meta.wal_batches);
    println!("  \"metadb_wal_records\": {},", meta.wal_records);
    println!(
        "  \"metadb_wal_records_per_batch\": {:.3},",
        avg_u64(meta.wal_records, meta.wal_batches)
    );
    println!("  \"metadb_wal_bytes\": {},", meta.wal_bytes);
    println!("  \"metadb_wal_fsyncs\": {},", meta.wal_fsyncs);
    println!("  \"metadb_wal_write_us\": {},", meta.wal_write_us);
    println!(
        "  \"metadb_wal_write_avg_us\": {:.3},",
        avg_u64(meta.wal_write_us, meta.wal_batches)
    );
    println!("  \"metadb_wal_write_max_us\": {},", meta.wal_write_max_us);
    println!("  \"metadb_wal_fsync_us\": {},", meta.wal_fsync_us);
    println!(
        "  \"metadb_wal_fsync_avg_us\": {:.3},",
        avg_u64(meta.wal_fsync_us, meta.wal_fsyncs)
    );
    println!("  \"metadb_wal_fsync_max_us\": {},", meta.wal_fsync_max_us);
    println!(
        "  \"metadb_wal_batch_records_max\": {},",
        meta.wal_batch_records_max
    );
    println!(
        "  \"metadb_apply_l2p_remap_count\": {},",
        meta.apply_l2p_remap_count
    );
    println!(
        "  \"metadb_apply_l2p_remap_us\": {},",
        meta.apply_l2p_remap_us
    );
    println!(
        "  \"metadb_apply_l2p_remap_avg_us\": {:.3},",
        avg_u64(meta.apply_l2p_remap_us, meta.apply_l2p_remap_count)
    );
    println!(
        "  \"metadb_apply_l2p_remap_max_us\": {},",
        meta.apply_l2p_remap_max_us
    );
    println!(
        "  \"metadb_apply_refcount_count\": {},",
        meta.apply_refcount_count
    );
    println!(
        "  \"metadb_apply_refcount_us\": {},",
        meta.apply_refcount_us
    );
    println!(
        "  \"metadb_apply_refcount_avg_us\": {:.3},",
        avg_u64(meta.apply_refcount_us, meta.apply_refcount_count)
    );
    println!(
        "  \"metadb_apply_refcount_max_us\": {},",
        meta.apply_refcount_max_us
    );
    println!(
        "  \"metadb_apply_refcount_batch_count\": {},",
        meta.apply_refcount_batch_count
    );
    println!(
        "  \"metadb_apply_refcount_batch_actions\": {},",
        meta.apply_refcount_batch_actions
    );
    println!(
        "  \"metadb_apply_refcount_batch_pbas\": {},",
        meta.apply_refcount_batch_pbas
    );
    println!(
        "  \"metadb_apply_refcount_breakdown_sampled_pbas\": {},",
        meta.apply_refcount_breakdown_sampled_pbas
    );
    println!(
        "  \"metadb_apply_refcount_pba_grouping_us\": {},",
        meta.apply_refcount_pba_grouping_us
    );
    println!(
        "  \"metadb_apply_refcount_base_page_lookup_us\": {},",
        meta.apply_refcount_base_page_lookup_us
    );
    println!(
        "  \"metadb_apply_refcount_base_lookup_attempts\": {},",
        meta.apply_refcount_base_lookup_attempts
    );
    println!(
        "  \"metadb_apply_refcount_epoch_retries\": {},",
        meta.apply_refcount_epoch_retries
    );
    println!(
        "  \"metadb_apply_refcount_fold_lock_wait_us\": {},",
        meta.apply_refcount_fold_lock_wait_us
    );
    println!(
        "  \"metadb_apply_refcount_slot_lock_wait_us\": {},",
        meta.apply_refcount_slot_lock_wait_us
    );
    println!(
        "  \"metadb_apply_refcount_pending_slot_scan_us\": {},",
        meta.apply_refcount_pending_slot_scan_us
    );
    println!(
        "  \"metadb_apply_refcount_delta_merge_us\": {},",
        meta.apply_refcount_delta_merge_us
    );
    println!(
        "  \"metadb_apply_dedup_count\": {},",
        meta.apply_dedup_count
    );
    println!("  \"metadb_apply_dedup_us\": {},", meta.apply_dedup_us);
    println!(
        "  \"metadb_apply_dedup_avg_us\": {:.3},",
        avg_u64(meta.apply_dedup_us, meta.apply_dedup_count)
    );
    println!(
        "  \"metadb_apply_dedup_max_us\": {},",
        meta.apply_dedup_max_us
    );
    println!("  \"metadb_dedup_lane_tasks\": {},", meta.dedup_lane_tasks);
    println!("  \"metadb_dedup_lane_ops\": {},", meta.dedup_lane_ops);
    println!(
        "  \"metadb_dedup_lane_ops_per_task\": {:.3},",
        avg_u64(meta.dedup_lane_ops, meta.dedup_lane_tasks)
    );
    println!(
        "  \"metadb_dedup_lane_ready_queue_wait_us\": {},",
        meta.dedup_lane_ready_queue_wait_us
    );
    println!(
        "  \"metadb_dedup_lane_ready_queue_wait_avg_us\": {:.3},",
        avg_u64(meta.dedup_lane_ready_queue_wait_us, meta.dedup_lane_tasks)
    );
    println!(
        "  \"metadb_dedup_lane_ready_queue_wait_max_us\": {},",
        meta.dedup_lane_ready_queue_wait_max_us
    );
    println!(
        "  \"metadb_dedup_lane_exec_us\": {},",
        meta.dedup_lane_exec_us
    );
    println!(
        "  \"metadb_dedup_lane_exec_avg_us\": {:.3},",
        avg_u64(meta.dedup_lane_exec_us, meta.dedup_lane_tasks)
    );
    println!(
        "  \"metadb_dedup_lane_exec_max_us\": {},",
        meta.dedup_lane_exec_max_us
    );
    println!(
        "  \"metadb_dedup_forward_put_count\": {},",
        meta.dedup_apply_forward_put_count
    );
    println!(
        "  \"metadb_dedup_forward_put_us\": {},",
        meta.dedup_apply_forward_put_us
    );
    println!(
        "  \"metadb_dedup_forward_put_avg_us\": {:.3},",
        avg_u64(
            meta.dedup_apply_forward_put_us,
            meta.dedup_apply_forward_put_count
        )
    );
    println!(
        "  \"metadb_dedup_forward_put_max_us\": {},",
        meta.dedup_apply_forward_put_max_us
    );
    println!(
        "  \"metadb_dedup_guard_count\": {},",
        meta.dedup_apply_guard_count
    );
    println!(
        "  \"metadb_dedup_guard_us\": {},",
        meta.dedup_apply_guard_us
    );
    println!(
        "  \"metadb_dedup_guard_avg_us\": {:.3},",
        avg_u64(meta.dedup_apply_guard_us, meta.dedup_apply_guard_count)
    );
    println!(
        "  \"metadb_dedup_guard_max_us\": {},",
        meta.dedup_apply_guard_max_us
    );
    println!(
        "  \"metadb_dedup_forward_delete_count\": {},",
        meta.dedup_apply_forward_delete_count
    );
    println!(
        "  \"metadb_dedup_forward_delete_us\": {},",
        meta.dedup_apply_forward_delete_us
    );
    println!("  \"metadb_l2p_get_calls\": {},", meta.l2p_get_calls);
    println!(
        "  \"metadb_l2p_get_lock_wait_us\": {},",
        meta.l2p_get_lock_wait_us
    );
    println!(
        "  \"metadb_l2p_get_lock_wait_avg_us\": {:.3},",
        avg_u64(meta.l2p_get_lock_wait_us, meta.l2p_get_calls)
    );
    println!(
        "  \"metadb_l2p_get_lock_wait_max_us\": {},",
        meta.l2p_get_lock_wait_max_us
    );
    println!(
        "  \"metadb_l2p_get_tree_walk_us\": {},",
        meta.l2p_get_tree_walk_us
    );
    println!(
        "  \"metadb_l2p_get_tree_walk_avg_us\": {:.3},",
        avg_u64(meta.l2p_get_tree_walk_us, meta.l2p_get_calls)
    );
    println!(
        "  \"metadb_l2p_get_tree_walk_max_us\": {},",
        meta.l2p_get_tree_walk_max_us
    );
    println!(
        "  \"metadb_l2p_multi_get_calls\": {},",
        meta.l2p_multi_get_calls
    );
    println!(
        "  \"metadb_l2p_multi_get_lbas\": {},",
        meta.l2p_multi_get_lbas
    );
    println!(
        "  \"metadb_l2p_multi_get_pin_us\": {},",
        meta.l2p_multi_get_pin_us
    );
    println!(
        "  \"metadb_l2p_multi_get_view_us\": {},",
        meta.l2p_multi_get_view_us
    );
    println!(
        "  \"metadb_l2p_multi_get_tree_us\": {},",
        meta.l2p_multi_get_tree_us
    );
    println!(
        "  \"metadb_l2p_multi_get_tree_avg_us\": {:.3},",
        avg_u64(meta.l2p_multi_get_tree_us, meta.l2p_multi_get_calls)
    );
    println!(
        "  \"metadb_l2p_multi_get_tree_max_us\": {},",
        meta.l2p_multi_get_tree_max_us
    );
    println!("  \"metadb_flush_calls\": {},", meta.flush_calls);
    println!("  \"metadb_flush_total_us\": {},", meta.flush_total_us);
    println!(
        "  \"metadb_flush_total_avg_us\": {:.3},",
        avg_u64(meta.flush_total_us, meta.flush_calls)
    );
    println!(
        "  \"metadb_flush_total_max_us\": {},",
        meta.flush_total_max_us
    );
    println!(
        "  \"metadb_flush_gate_wait_us\": {},",
        meta.flush_gate_wait_us
    );
    println!(
        "  \"metadb_flush_rc_fold_lock_wait_us\": {},",
        meta.flush_rc_fold_lock_wait_us
    );
    println!(
        "  \"metadb_flush_rc_fold_lock_wait_max_us\": {},",
        meta.flush_rc_fold_lock_wait_max_us
    );
    println!("  \"metadb_flush_io_us\": {},", meta.flush_io_us);
    println!(
        "  \"metadb_flush_manifest_us\": {},",
        meta.flush_manifest_us
    );
    println!("  \"metadb_flush_install_us\": {},", meta.flush_install_us);
    println!("  \"metadb_flush_reclaim_us\": {},", meta.flush_reclaim_us);
    println!(
        "  \"metadb_flush_pages_written\": {},",
        meta.flush_pages_written
    );
    println!("  \"metadb_pending_dispatch\": {},", meta.pending_dispatch);
    println!(
        "  \"metadb_pending_l2p_apply_queue\": {},",
        meta.pending_l2p_apply_queue
    );
    println!(
        "  \"metadb_pending_rc_apply_queue\": {}",
        meta.pending_rc_apply_queue
    );
}

fn avg_u64(num: u64, den: u64) -> f64 {
    if den == 0 {
        0.0
    } else {
        num as f64 / den as f64
    }
}

fn json_option_u64(value: Option<u64>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "null".to_string())
}

fn json_option_u8(value: Option<u8>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "null".to_string())
}

fn percentile(values: &[u64], pct: f64) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let rank = ((pct / 100.0) * (values.len().saturating_sub(1) as f64)).round() as usize;
    values[rank.min(values.len() - 1)]
}

fn latency_bucket_percentile(buckets: &[u64], pct: f64) -> u64 {
    let total: u64 = buckets.iter().sum();
    if total == 0 {
        return 0;
    }
    let rank = ((total as f64 * pct / 100.0).ceil() as u64).max(1);
    let mut seen = 0u64;
    for (idx, count) in buckets.iter().copied().enumerate() {
        seen = seen.saturating_add(count);
        if seen >= rank {
            if idx == 0 {
                return 0;
            }
            return 1u64.checked_shl(idx as u32).unwrap_or(u64::MAX);
        }
    }
    u64::MAX
}

fn bounded_latency_bucket_percentile(buckets: &[u64], bounds: &[u64], pct: f64) -> u64 {
    let total: u64 = buckets.iter().sum();
    if total == 0 || bounds.is_empty() {
        return 0;
    }
    let rank = ((total as f64 * pct / 100.0).ceil() as u64).max(1);
    let mut seen = 0u64;
    for (idx, count) in buckets.iter().copied().enumerate() {
        seen = seen.saturating_add(count);
        if seen >= rank {
            return bounds[idx.min(bounds.len() - 1)];
        }
    }
    *bounds.last().unwrap()
}

fn print_fine_stage(name: &str, buckets: &[u64], p99_ns: u64) {
    println!("  \"{name}_samples\": {},", buckets.iter().sum::<u64>());
    println!("  \"{name}_p99_ns\": {p99_ns},");
}

struct ReadPoolWorkerStats {
    active: usize,
    top_idx: usize,
    top_requests: u64,
    top_batches: u64,
    top_queue_wait_ns: u64,
    top_submit_wait_ns: u64,
}

fn read_pool_worker_stats(metrics: &EngineMetricsSnapshot) -> ReadPoolWorkerStats {
    let mut stats = ReadPoolWorkerStats {
        active: 0,
        top_idx: 0,
        top_requests: 0,
        top_batches: 0,
        top_queue_wait_ns: 0,
        top_submit_wait_ns: 0,
    };

    for (idx, requests) in metrics
        .read_pool_worker_requests
        .iter()
        .copied()
        .enumerate()
    {
        if requests == 0 {
            continue;
        }
        stats.active += 1;
        if requests > stats.top_requests {
            stats.top_idx = idx;
            stats.top_requests = requests;
            stats.top_batches = metrics
                .read_pool_worker_batches
                .get(idx)
                .copied()
                .unwrap_or(0);
            stats.top_queue_wait_ns = metrics
                .read_pool_worker_queue_wait_ns
                .get(idx)
                .copied()
                .unwrap_or(0);
            stats.top_submit_wait_ns = metrics
                .read_pool_worker_submit_wait_ns
                .get(idx)
                .copied()
                .unwrap_or(0);
        }
    }

    stats
}

fn fill_buffer(pattern: Pattern, buf: &mut [u8], rng: &mut XorShift64, tid: usize, op_idx: u64) {
    match pattern {
        Pattern::FioDefault => {
            // fio initializes each IO buffer once, then scramble_buffers=true
            // changes a small portion before every submit. This unique tuple
            // defeats block dedup without paying for a full 4 KiB refill.
            let op = op_idx.to_le_bytes();
            let thread = (tid as u64).to_le_bytes();
            let split = op.len().min(buf.len());
            buf[..split].copy_from_slice(&op[..split]);
            let tail = thread.len().min(buf.len().saturating_sub(split));
            buf[split..split + tail].copy_from_slice(&thread[..tail]);
        }
        Pattern::Zero => buf.fill(0),
        Pattern::Repeat => {
            let seed = ((tid as u64 * 131) ^ op_idx).to_le_bytes();
            for chunk in buf.chunks_mut(seed.len()) {
                let len = chunk.len();
                chunk.copy_from_slice(&seed[..len]);
            }
        }
        Pattern::Random => fill_random_buffer(buf, rng),
    }
}

fn fill_random_buffer(buf: &mut [u8], rng: &mut XorShift64) {
    for chunk in buf.chunks_mut(8) {
        let bytes = rng.next_u64().to_le_bytes();
        let len = chunk.len();
        chunk.copy_from_slice(&bytes[..len]);
    }
}

fn align_down(value: u64, align: u64) -> u64 {
    value / align * align
}

fn parse_size(input: &str) -> Result<u64, String> {
    let s = input.trim().to_ascii_lowercase();
    let split_idx = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (digits, suffix) = s.split_at(split_idx);
    if digits.is_empty() {
        return Err(format!("invalid size '{input}'"));
    }
    let base: u64 = digits
        .parse()
        .map_err(|_| format!("invalid size '{input}'"))?;
    let multiplier = match suffix {
        "" | "b" => 1,
        "k" | "kb" => 1024,
        "m" | "mb" => 1024 * 1024,
        "g" | "gb" => 1024 * 1024 * 1024,
        "t" | "tb" => 1024_u64.pow(4),
        _ => return Err(format!("unsupported size suffix '{suffix}'")),
    };
    base.checked_mul(multiplier)
        .ok_or_else(|| format!("size '{input}' overflows u64"))
}

fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0usize;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{} {}", bytes, UNITS[unit])
    } else {
        format!("{:.2} {}", value, UNITS[unit])
    }
}

#[derive(Debug, Clone, Copy)]
struct XorShift64 {
    state: u64,
}

const JOB_RNG_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const PREFILL_RNG_SEED: u64 = 0x1234_5678_9abc_def0;

fn job_rng_seed(job: usize, seed: Option<u64>) -> u64 {
    mix_optional_seed(JOB_RNG_SEED ^ job as u64, seed)
}

fn mix_optional_seed(legacy_seed: u64, seed: Option<u64>) -> u64 {
    let Some(seed) = seed else {
        return legacy_seed;
    };

    // SplitMix64's finalizer gives nearby CLI seeds independent streams while
    // keeping the legacy stream bit-for-bit unchanged when --seed is omitted.
    let mut value = legacy_seed ^ seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

impl XorShift64 {
    fn seed(seed: u64) -> Self {
        Self { state: seed.max(1) }
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destructive_setup_is_opt_in() {
        let cli = Cli::try_parse_from(["onyx-engine-bench"]).unwrap();
        assert!(!cli.embedded);
        assert!(!cli.reset);
        assert!(!cli.reset_buffer);
        assert!(!cli.prefill);
        assert_eq!(cli.jobs, 8);
        assert_eq!(cli.submit_lanes, 0);
        assert_eq!(cli.iodepth, 64);
        assert_eq!(cli.ramp_secs, 5);
        assert_eq!(cli.rwmixread, 0);
        assert_eq!(cli.min_bs, BLOCK_SIZE as u64);
        assert_eq!(cli.max_bs, BLOCK_SIZE as u64);
        assert_eq!(cli.pattern.as_str(), "fio-default");
        assert_eq!(cli.seed, None);
        validate_remote_args(&cli).unwrap();
    }

    #[test]
    fn explicit_seed_is_validated_and_mixed_deterministically() {
        let cli = Cli::try_parse_from(["onyx-engine-bench", "--seed", "42"]).unwrap();
        assert_eq!(cli.seed, Some(42));
        validate_args(&cli).unwrap();
        validate_remote_args(&cli).unwrap();

        let max =
            Cli::try_parse_from(["onyx-engine-bench", "--seed", "18446744073709551615"]).unwrap();
        assert_eq!(max.seed, Some(u64::MAX));
        assert!(
            Cli::try_parse_from(["onyx-engine-bench", "--seed", "18446744073709551616",]).is_err()
        );

        assert_eq!(job_rng_seed(7, None), JOB_RNG_SEED ^ 7);
        assert_eq!(mix_optional_seed(PREFILL_RNG_SEED, None), PREFILL_RNG_SEED);
        assert_eq!(job_rng_seed(7, Some(42)), job_rng_seed(7, Some(42)));
        assert_ne!(job_rng_seed(7, Some(42)), job_rng_seed(7, Some(43)));
        assert_ne!(job_rng_seed(7, Some(42)), job_rng_seed(8, Some(42)));
        assert_ne!(
            mix_optional_seed(PREFILL_RNG_SEED, Some(42)),
            mix_optional_seed(PREFILL_RNG_SEED, Some(43))
        );
    }

    #[test]
    fn remote_mode_accepts_only_the_supported_randwrite_shape() {
        let cli = Cli::try_parse_from([
            "onyx-engine-bench",
            "--runtime-secs",
            "90",
            "--jobs",
            "8",
            "--iodepth",
            "64",
            "--rwmixread",
            "0",
            "--min-bs",
            "4k",
            "--max-bs",
            "4k",
            "--pattern",
            "fio-default",
        ])
        .unwrap();
        validate_args(&cli).unwrap();
        validate_remote_args(&cli).unwrap();

        let reset = Cli::try_parse_from([
            "onyx-engine-bench",
            "--rwmixread",
            "0",
            "--min-bs",
            "4k",
            "--max-bs",
            "4k",
            "--reset",
            "true",
        ])
        .unwrap();
        assert!(validate_remote_args(&reset)
            .unwrap_err()
            .to_string()
            .contains("--embedded true"));
    }

    #[test]
    fn control_json_consumes_line_protocol_terminator() {
        use std::os::unix::net::UnixListener;

        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&socket_path).unwrap();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream);
            let mut command = String::new();
            reader.read_line(&mut command).unwrap();
            assert_eq!(command, "metrics-json\n");
            let mut stream = reader.into_inner();
            stream.write_all(b"{\"counter\":7}\nok\n").unwrap();
        });

        let response = control_json(&socket_path, "metrics-json").unwrap();
        assert_eq!(response["counter"], 7);
        server.join().unwrap();
    }

    #[test]
    fn direct_api_client_accepts_out_of_order_write_completions_then_closes() {
        use std::os::unix::net::UnixListener;

        fn read_request(stream: &mut UnixStream) -> (RequestHeader, Vec<u8>) {
            let mut header_bytes = [0u8; REQUEST_HEADER_LEN];
            stream.read_exact(&mut header_bytes).unwrap();
            let header = RequestHeader::decode(&header_bytes).unwrap();
            let mut payload = vec![0u8; header.payload_len as usize];
            stream.read_exact(&mut payload).unwrap();
            (header, payload)
        }

        fn send_response(stream: &mut UnixStream, header: ResponseHeader) {
            stream.write_all(&header.encode()).unwrap();
        }

        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("direct-api.sock");
        let listener = UnixListener::bind(&socket_path).unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let (hello, volume) = read_request(&mut stream);
            assert_eq!(hello.opcode, OP_HELLO);
            assert_eq!(volume, b"fio-none");
            send_response(
                &mut stream,
                ResponseHeader {
                    opcode: OP_HELLO,
                    status: 0,
                    request_id: hello.request_id,
                    bytes: 8,
                    payload_len: HELLO_CAPABILITY_LEN as u32,
                    server_total_ns: 0,
                    submit_queue_ns: 0,
                    engine_submit_ns: 0,
                    durable_wait_ns: 0,
                    completion_dispatch_ns: 0,
                    intake_ns: 0,
                    response_queue_ns: 0,
                    server_send_ns: 0,
                },
            );
            let capability = HelloCapability {
                capacity_bytes: 1 << 30,
                block_size: BLOCK_SIZE,
                max_io_bytes: MAX_DIRECT_IO_BYTES as u32,
            };
            stream.write_all(&capability.encode()).unwrap();

            let (first, first_payload) = read_request(&mut stream);
            let (second, second_payload) = read_request(&mut stream);
            assert_eq!(first.opcode, OP_WRITE);
            assert_eq!(second.opcode, OP_WRITE);
            assert_eq!(first_payload.len(), BLOCK_SIZE as usize);
            assert_eq!(second_payload.len(), BLOCK_SIZE as usize);
            for request in [second, first] {
                send_response(
                    &mut stream,
                    ResponseHeader {
                        opcode: OP_WRITE,
                        status: 0,
                        request_id: request.request_id,
                        bytes: BLOCK_SIZE,
                        payload_len: 0,
                        server_total_ns: 32,
                        submit_queue_ns: 2,
                        engine_submit_ns: 10,
                        durable_wait_ns: 15,
                        completion_dispatch_ns: 5,
                        intake_ns: 3,
                        response_queue_ns: 4,
                        server_send_ns: 0,
                    },
                );
            }

            let (close, payload) = read_request(&mut stream);
            assert_eq!(close.opcode, OP_CLOSE);
            assert!(payload.is_empty());
            send_response(
                &mut stream,
                ResponseHeader {
                    opcode: OP_CLOSE,
                    status: 0,
                    request_id: close.request_id,
                    bytes: 0,
                    payload_len: 0,
                    server_total_ns: 0,
                    submit_queue_ns: 0,
                    engine_submit_ns: 0,
                    durable_wait_ns: 0,
                    completion_dispatch_ns: 0,
                    intake_ns: 0,
                    response_queue_ns: 0,
                    server_send_ns: 0,
                },
            );
        });

        let mut client = DirectApiClient::connect(&socket_path, "fio-none").unwrap();
        let first = client
            .submit_write(0, &vec![0x11; BLOCK_SIZE as usize])
            .unwrap();
        let second = client
            .submit_write(BLOCK_SIZE as u64, &vec![0x22; BLOCK_SIZE as usize])
            .unwrap();
        assert_eq!(client.recv_write_completion().unwrap().request_id, second);
        assert_eq!(client.recv_write_completion().unwrap().request_id, first);
        client.close().unwrap();
        server.join().unwrap();
    }

    #[test]
    fn submit_topology_derives_lanes_and_validates_worker_coverage() {
        let mut cli = Cli::try_parse_from(["onyx-engine-bench", "--jobs", "8"]).unwrap();
        resolve_submit_topology(&mut cli, 4, 16).unwrap();
        assert_eq!(cli.submit_lanes, 4);
        assert_eq!(cli.submitters, 64);
        assert_eq!(
            (0..cli.jobs)
                .map(|job| job_submit_lane(job, cli.submit_lanes))
                .collect::<Vec<_>>(),
            vec![0, 1, 2, 3, 0, 1, 2, 3]
        );

        let mut explicit_lanes =
            Cli::try_parse_from(["onyx-engine-bench", "--jobs", "8", "--submit-lanes", "2"])
                .unwrap();
        resolve_submit_topology(&mut explicit_lanes, 8, 8).unwrap();
        assert_eq!(explicit_lanes.submitters, 16);

        let mut invalid = Cli::try_parse_from([
            "onyx-engine-bench",
            "--jobs",
            "8",
            "--submit-lanes",
            "4",
            "--submitters",
            "3",
        ])
        .unwrap();
        let error = resolve_submit_topology(&mut invalid, 4, 16).unwrap_err();
        assert!(error
            .to_string()
            .contains("--submitters must be >= --submit-lanes"));
    }

    #[test]
    fn fio_default_scrambles_only_a_small_unique_prefix() {
        let mut rng = XorShift64::seed(1);
        let mut buffer = vec![0xA5; BLOCK_SIZE as usize];
        fill_buffer(Pattern::FioDefault, &mut buffer, &mut rng, 7, 11);
        let first = buffer.clone();
        assert!(buffer[16..].iter().all(|byte| *byte == 0xA5));

        fill_buffer(Pattern::FioDefault, &mut buffer, &mut rng, 7, 12);
        assert_ne!(buffer, first);
        assert!(buffer[16..].iter().all(|byte| *byte == 0xA5));
    }

    #[test]
    fn bounded_histogram_percentile_uses_bucket_upper_bound() {
        let buckets = [1, 2, 7];
        let bounds = [9, 19, 29];
        assert_eq!(
            bounded_latency_bucket_percentile(&buckets, &bounds, 10.0),
            9
        );
        assert_eq!(
            bounded_latency_bucket_percentile(&buckets, &bounds, 50.0),
            29
        );
        assert_eq!(
            bounded_latency_bucket_percentile(&buckets, &bounds, 99.0),
            29
        );
        assert_eq!(bounded_latency_bucket_percentile(&[], &[], 99.0), 0);
    }

    #[test]
    fn write_latency_sample_cardinality_must_match() {
        let mut samples = LatencySamples::default();
        samples.write_ns.push(1);
        samples.submit_queue_ns.push(1);
        samples.append_worker_ns.push(1);
        samples.post_submit_completion_ns.push(1);
        samples.completion_delivery_ns.push(1);
        samples.frontend_total_ns.push(1);
        validate_write_sample_cardinality(&samples, 1).unwrap();

        samples.completion_delivery_ns.clear();
        assert!(validate_write_sample_cardinality(&samples, 1).is_err());
    }

    #[test]
    fn remote_latency_sample_cardinality_includes_dispatch_delay() {
        let mut samples = RemoteLatencySamples::default();
        samples.client_api_total_ns.push(1);
        samples.client_transport_ns.push(1);
        samples.server_total_ns.push(1);
        samples.server_submit_queue_ns.push(1);
        samples.server_engine_submit_ns.push(1);
        samples.server_durable_wait_ns.push(1);
        samples.server_completion_dispatch_ns.push(1);
        samples.server_other_ns.push(1);
        validate_remote_sample_cardinality(&samples, 1).unwrap();

        samples.server_completion_dispatch_ns.clear();
        assert!(validate_remote_sample_cardinality(&samples, 1).is_err());
    }
}
