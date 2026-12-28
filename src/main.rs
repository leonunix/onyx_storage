use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, Subcommand};

use onyx_storage::config::OnyxConfig;
use onyx_storage::config_file::ConfigFile;
use onyx_storage::engine::OnyxEngine;
use onyx_storage::error::OnyxError;
#[cfg(target_os = "linux")]
use onyx_storage::frontend::control;
#[cfg(target_os = "linux")]
use onyx_storage::frontend::leftovers::remove_leftovers;
use onyx_storage::pool_setup::{self, Wishes};
use onyx_storage::service::{self, ServiceController};
use onyx_storage::types::{CompressionAlgo, VolumeConfig};

#[derive(Parser)]
#[command(
    name = "onyx-storage",
    version,
    about = "Userspace all-flash block storage engine"
)]
struct Cli {
    /// Path to configuration file
    #[arg(short, long, default_value = "/etc/onyx-storage/config.toml")]
    config: PathBuf,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the storage engine, serving one or more volumes via ublk
    Start {
        /// Volume name(s) to serve. Can be specified multiple times.
        /// If omitted, all existing volumes are started.
        #[arg(short, long)]
        volume: Vec<String>,
    },
    /// Stop a running storage engine (via Unix socket IPC)
    Stop {
        /// Return as soon as the stop is requested instead of waiting for the
        /// engine to finish draining the LV2 ring. The drain can take minutes on
        /// a deep ring, and its outcome then only shows up in the service log.
        #[arg(long)]
        no_wait: bool,
        /// Give up waiting after this many seconds (0 = wait indefinitely).
        /// Giving up is reported as a failure — the engine is still draining.
        #[arg(long, default_value_t = 0)]
        wait_timeout_secs: u64,
    },
    /// Reload configuration (equivalent to SIGHUP)
    Reload,
    /// Create a new volume
    CreateVolume {
        /// Volume name
        #[arg(short, long)]
        name: String,
        /// Volume size in bytes
        #[arg(short, long)]
        size: u64,
        /// Compression algorithm: none, lz4, zstd
        #[arg(long, default_value = "lz4")]
        compression: String,
    },
    /// Delete a volume
    DeleteVolume {
        /// Volume name
        #[arg(short, long)]
        name: String,
    },
    /// List volumes
    ListVolumes,
    /// Create a point-in-time snapshot of a volume
    SnapshotCreate {
        /// Source volume name
        #[arg(short, long)]
        volume: String,
        /// Snapshot name
        #[arg(short, long)]
        name: String,
    },
    /// Delete a snapshot
    SnapshotDelete {
        /// Source volume name
        #[arg(short, long)]
        volume: String,
        /// Snapshot name
        #[arg(short, long)]
        name: String,
    },
    /// List snapshots (optionally for one volume)
    SnapshotList {
        /// Restrict to one volume
        #[arg(short, long)]
        volume: Option<String>,
    },
    /// Clone a snapshot into a new writable volume
    SnapshotClone {
        /// Source volume name
        #[arg(short, long)]
        volume: String,
        /// Snapshot name
        #[arg(short, long)]
        name: String,
        /// New volume name to create from the snapshot
        #[arg(long)]
        to: String,
    },
    /// Restore a volume in place to a snapshot: what was written since is lost. The volume must
    /// not be mounted; its block device goes away meanwhile
    SnapshotRestore {
        /// Volume to roll back
        #[arg(short, long)]
        volume: String,
        /// Snapshot name to roll back to
        #[arg(short, long)]
        name: String,
    },
    /// Show engine status
    Status,
    /// Show capacity / dedup / compression usage for a volume
    VolumeUsage {
        /// Volume name
        #[arg(short, long)]
        volume: String,
    },
    /// Remove the ublk devices of engines that were killed. A running engine does it once a
    /// minute. Devices in use are left alone
    CleanupUblk,
    /// Initialize the chunklet RAID pool over `[chunklet].devices` and create
    /// the LV3/LV2/meta LDs. WIPES any existing pool state on those disks —
    /// verify the device list first, then re-run with `--force`.
    ChunkletInit {
        /// Acknowledge that the disks will be wiped.
        #[arg(long)]
        force: bool,
        /// Only show what would be made
        #[arg(long, conflicts_with = "force")]
        plan: bool,
        /// A disk of the pool, instead of those in `[chunklet].devices`. Can be repeated
        #[arg(long)]
        device: Vec<PathBuf>,
        /// Size the LDs by the disks, instead of `[chunklet].lv3`, `lv2` and `meta`
        #[arg(long)]
        auto: bool,
        #[command(flatten)]
        wishes: Wishes,
        /// Write the pool into the configuration file, or make one with the recommended
        /// settings if there is none
        #[arg(long)]
        save: bool,
        /// Where the engine listens for commands, if the configuration file is made
        #[arg(long)]
        socket: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Change settings in the configuration file: a JSON object of sections on the standard
    /// input, where `null` removes a setting. The comments stay, and what the engine would not
    /// start with is refused. Prints the settings that are different now.
    ConfigSet,
    /// Print all settings as JSON, also those that the configuration file does not have
    ConfigGet,
    /// List the disks of this machine, and which of them a pool can be made of
    Disks {
        #[arg(long)]
        json: bool,
    },
    /// Read or set the running engine's allocator lock-accounting sampling
    /// stride (`1` = time every acquisition, the pre-2026-08-12 behaviour).
    ///
    /// The instrumentation is itself a measurable part of the allocator's cost at
    /// ~10^4 region acquisitions per allocation, so this is the A/B for it — and
    /// it has to be done inside ONE process, because on the perf box an
    /// arm-per-restart comparison measures run-order drift, not the knob.
    LockStatsStride {
        /// New stride; omit to just read the current one.
        stride: Option<u64>,
    },
    /// Read or flip the running engine's LV3 slab arena (`src/mem`).
    ///
    /// `off` puts the flush writer back on the heap + thread-local-pool path, so
    /// this is the A/B for the arena — and like `lock-stats-stride` it has to be
    /// done inside ONE process, because on the perf box an arm-per-restart
    /// comparison measures run-order drift rather than the knob.
    MemArena {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip metadb's persistent checkpoint worker pool.
    ///
    /// `off` puts both checkpoint fan-outs back on `std::thread::scope`, which
    /// creates and destroys 16 threads per cycle and makes each exiting thread
    /// purge its jemalloc arena. That is the baseline arm; the judge is
    /// `perf stat -e syscalls:sys_enter_madvise` and the `/proc/interrupts` TLB
    /// row, not throughput.
    MetadbCkptPool {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip metadb's batched L2P buffer probe in `multi_get`.
    ///
    /// `off` probes the L2P buffer LBA by LBA again (up to three slot mutexes
    /// each) — the baseline arm. The self-proof is `batched`/`scalar` on the
    /// reply; the judge is the ublk read worker time, then read latency.
    MetadbReadBatch {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip the foreground read's single hazard guard per host read.
    ///
    /// `off` pins each mapped LBA's blocks with its own guard again — the
    /// baseline arm. The self-proof is `batch_calls` on the reply; the judge
    /// is the ublk read worker time, then read latency.
    HazardBatch {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip the free-generation skip of a host read's post-pin
    /// metadata re-check.
    ///
    /// `off` re-checks every read — the baseline arm. The self-proof is
    /// `skipped` on the reply; the judge is the ublk read worker time, then
    /// read latency.
    ReadRecheckGen {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip the LV2 write payload pool (bounded per-length free lists
    /// instead of an allocation per write).
    ///
    /// `off` allocates and frees per write — the baseline arm. The self-proof
    /// is `hits` on the reply; the judge is allocator CPU (io workers and
    /// flushers) in a same-engine perf bracket.
    PayloadPool {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip chunklet's per-thread reuse of its healthy read path's
    /// `Vec`s (carve, SQE build, CQ drain).
    ///
    /// `off` allocates per call — the baseline arm. The self-proof is `pooled`
    /// on the reply; the judge is io-worker allocator CPU in a same-engine perf
    /// bracket.
    ChunkletScratch {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip the host read's per-thread scratch `Vec`s.
    ///
    /// `off` allocates a fresh set per read — the baseline arm. The self-proof
    /// is `pooled` on the reply; the judge is io-worker allocator CPU in a
    /// same-engine perf bracket, then read latency.
    ReadScratch {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip metadb's process-wide `Page` buffer pool.
    ///
    /// `off` puts every metadb page back on a fresh 4 KiB heap buffer — the
    /// baseline arm. The self-proof is `fresh`/`takes` on the
    /// `metadb_page_pool` status line; the judge is madvise/s and the
    /// `/proc/interrupts` TLB row, not throughput.
    MetadbPagePool {
        /// `on` / `off`, or `cap` followed by a byte count; omit to just read
        /// the current state.
        state: Option<String>,
        /// The byte count after `cap`.
        value: Option<String>,
    },
    /// Read or flip the running engine's LV2 commit-log sync slab arena.
    ///
    /// Separate from `mem-arena` on purpose: one switch for both consumers
    /// would flip them together and then neither arm measures the consumer it
    /// is named after. `off` puts `encode_entries_into_spans` back on
    /// `AlignedBuf::new` -> `alloc_zeroed`, which jemalloc serves by purging a
    /// recycled extent — one `madvise(MADV_DONTNEED)` and a TLB-shootdown IPI
    /// to every CPU sharing the `mm`, per span buffer. That is the baseline
    /// arm; `perf stat -e syscalls:sys_enter_madvise` and the `/proc/interrupts`
    /// TLB row are how the two are told apart.
    MemArenaLv2 {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip how a pooled coalesce driver probes its ready channel on a
    /// zero-wait pass.
    ///
    /// `on` (default) uses `try_recv`. `off` restores `recv_timeout(ZERO)`,
    /// which crossbeam serves by spinning 127 PAUSE + 4 `sched_yield` before it
    /// looks at the deadline — the baseline arm for the wait-strategy work;
    /// `perf stat -e syscalls:sys_enter_sched_yield` tells the two apart.
    CoalesceTryRecv {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip park-first receives on the LV2 commit-log sync threads.
    ///
    /// `on` parks on an empty channel at once (a one-operation `Select`).
    /// `off` is crossbeam's `recv`, which spins 127 PAUSE + 4 `sched_yield`
    /// before parking — the baseline arm; per-thread
    /// `perf stat -e syscalls:sys_enter_sched_yield` tells the two apart.
    Lv2ParkFirst {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip park-first receives on the foreground IO path: a ublk io
    /// worker waiting for its next request and `ZoneManager` waiting for a
    /// read-pool reply. `off` is crossbeam's spin+yield `recv` (baseline).
    IoParkFirst {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip unlocked healthy reads on parity LDs (LV3): `on` = a read
    /// that needs no reconstruct skips chunklet's range lock; `off` = every read
    /// takes it.
    Lv3UnlockedReads {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip who arms a ublk write's LV2 durability wake: `on` = the io
    /// worker parks the write on its dispatcher group itself, so a dispatcher
    /// wakes only when durability advances; `off` = the dispatcher channel.
    /// Default `on`.
    DurableSelfArm {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip inline foreground reads: run a host read's LV3 reads on
    /// the ublk / direct-io worker as one chunklet `read_many_at` instead of
    /// handing each extent to a read-pool worker. Default `on`; `off` = the pool.
    ReadInline {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip direct foreground reads: decode a host read's LV3 reads
    /// straight into the ublk buffer (raw extents DMA there, CRC in place)
    /// instead of returning a `Vec` per read that is copied in. Needs
    /// `read-inline` on. Default `on`; `off` = the copying path.
    ReadDirect {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip least-loaded routing of ublk requests across the io
    /// worker groups (4 channels of 8 workers) instead of round-robin.
    /// Default `on`; `off` = the rotor.
    IoWorkerJsq {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip the separate ublk write pool: every non-READ request
    /// goes to `ublk.write_io_workers` threads of its own instead of the
    /// shared io worker pool, so a read never queues behind a write.
    /// Default `on`.
    IoWritePool {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip the width the shared ublk io worker pool serves at: all
    /// `ublk.io_workers_wide` workers it was spawned with (`on`) or the first
    /// `io_workers` of them (`off`, default).
    IoWorkersWide {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip cascade wakes for the ublk io workers: an idle worker parks
    /// on its group's parker and the worker that takes an item wakes the next,
    /// instead of every queue-thread send waking a parked worker. Default `off`.
    IoCascadeWake {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip the block stripes whole-block appends take (the lock that
    /// keeps them out of a partial write's read-modify-write). Default `on`;
    /// `off` takes none — ⛔ only valid while no partial write runs.
    BlockWriteLock {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip taking whole-block appends' block stripes shared instead
    /// of exclusive (partial writes always take theirs exclusive). Default
    /// `on`; `off` = exclusive (the d201090 shape).
    BlockWriteLockShared {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip compressing writes on their way into the log
    /// (`buffer.compress_log`).
    LogCompress {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip letting writes into a nearly full log at the speed at which space
    /// comes back (`buffer.pace_log_space`).
    LogPacing {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// List the acknowledged writes that cannot be read back from the log
    /// (`LV2_UNREADABLE` in `status`). They keep their part of the log from being
    /// used again. `drop` gives them up: their blocks have older data then.
    LogUnreadable {
        /// `drop`; omit to just list them.
        action: Option<String>,
    },
    /// Read or flip compressed units that fill a RAID stripe
    /// (`flush.compress_fill_stripe`). Default `off`.
    CompressFill {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip cutting units that no free run can hold whole into
    /// one-block units. Default `on`; `off` = fail the allocation and retry
    /// (the old behaviour).
    RawSplit {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip the shared compress pool's hand-off to the writer lanes:
    /// `on` = a unit whose lane channel is full is parked in that lane's inbox
    /// and the worker moves on; `off` = the worker blocks on the full lane (the
    /// old behaviour). Default `off`.
    FlushCompressNonblocking {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip who commits a dedup worker's verified hits: `on` = the hit
    /// completer, so the worker and the batch's misses never wait on the
    /// answer; `off` = the worker commits and blocks (the old behaviour).
    /// Default `on`.
    DedupAsyncHit {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or set the hit completer's batching: up to `max_hits` remaps per
    /// metadb transaction, waiting at most `max_wait_us` for more. `0 0` =
    /// never wait, issue whatever has arrived (the default).
    DedupHitBatch {
        max_hits: Option<u64>,
        max_wait_us: Option<u64>,
    },
    /// Read or flip the parallel reclaim workers (`gc.reclaim_workers`): `on`
    /// = the workers reclaim the retired set continuously, each over its own
    /// slice of shards; `off` = the GC cycle reclaims (the old behaviour).
    /// Default `on`.
    ReclaimParallel {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip exact key locks on LV3 (`chunklet.lv3_exact_locks`): two LV3
    /// batch writes exclude each other only when they share a stripe. Default
    /// `off` (hashed, grouped buckets).
    Lv3ExactLocks {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip exact write locks plus unlocked reads on the metadata LD
    /// (`chunklet.meta_exact_locks`).
    MetaExactLocks {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip lane-affine region walks: each flush lane's region walks
    /// start at its own slice of regions instead of region 0
    /// (`storage.lane_affine_regions`). Default `on`.
    LaneAffineRegions {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or set the LV3 write-bundle width (`flush.stripe_run_max_stripes`).
    ///
    /// How many consecutive exactly-full stripe groups share one contiguous extent
    /// and therefore ONE write op, so each member drive gets one sequential write
    /// instead of one 4 KiB strip per stripe. `1` = the shipped shape. The achieved
    /// width is capped by the pool's contiguity — see `refill-width-bias` for the
    /// supply half. Runtime-settable so the A/B stays inside ONE process.
    StripeRun {
        /// New cap in whole stripes; omit to just read the current one.
        stripes: Option<u32>,
    },
    /// Read or set the LV3 aggregation byte target and its early-dispatch floor.
    ///
    /// `target_bytes` cuts a writer request into chunks AND ends an aggregation
    /// window, and all chunks of one request are submitted before any is waited
    /// on — so lowering it converts one lane's batch into several independent
    /// device calls. That is the device-CONCURRENCY lever (box: 0.85 calls in
    /// flight against six executors, while the same LD does 1738 MiB/s at 6
    /// concurrent callers). `min_dispatch_bytes` (`0` = derive from
    /// `target_bytes`) is the floor that keeps early dispatch from handing the
    /// device a fragment. Runtime-settable so the A/B stays inside ONE process.
    LV3Batch {
        /// Aggregation byte target; `0` keeps the compiled default (4 MiB).
        target_bytes: Option<usize>,
        /// Early-dispatch floor in bytes; `0` derives it from `target_bytes`.
        min_dispatch_bytes: Option<usize>,
        /// Aggregation window in microseconds; omit to leave it alone.
        coalesce_us: Option<u64>,
    },
    /// Read or set the writer lane's batch accumulation targets
    /// (`flush.writer_read_active_batch_*`).
    ///
    /// The read-active pair is the one a mixed workload runs on — `read_active`
    /// is derived from the GLOBAL read counter, so every lane is read-active on
    /// essentially every cycle and its 32-unit target makes each LV3 request
    /// 128 KiB. Check `flush_writer_batch: read_active_cycles / cycles` first.
    /// Raise the deadline with the target or the lane just times out at the old
    /// size. Runtime-settable so the A/B stays inside ONE process.
    WriterBatch {
        /// Read-active unit target; `0` keeps the compiled default (32).
        target_units: Option<usize>,
        /// Read-active drain deadline in microseconds; `0` keeps the default (250).
        coalesce_us: Option<u64>,
        /// Extra byte floor before the unit target may end the drain; `0` = off.
        target_bytes: Option<usize>,
    },
    /// Read or flip the width-biased stripe-reserve refill
    /// (`storage.stripe_refill_width_bias`).
    ///
    /// `on` refills a flush lane from its region's WIDEST free runs instead of its
    /// lowest-address ones, which is what lets `stripe-run` build wide bundles on an
    /// aged pool. Requires a started engine.
    RefillWidthBias {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip chunklet's coalesced completion wait (`uring_coalesced_wait`).
    ///
    /// `on` waits for a whole submit wave in ONE `io_uring_enter`; `off` (the
    /// long-shipped behaviour) wakes once per completion, which box-measured as
    /// 91.3% of a chunklet write call. Runtime-flippable so the A/B stays inside
    /// ONE process at one pool age.
    UringWait {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or set chunklet's submit wave size (`uring_write_chunk_ops`).
    ///
    /// A many-strip write drains each wave before pushing the next, so the wave
    /// size is the barrier count. `0` restores chunklet's historical 64; the value
    /// is clamped to the ring depth. ⛔ Only meaningful with `uring-wait on` —
    /// with a per-completion wake the enter count tracks total SQEs regardless.
    UringWave {
        /// New wave size in ops; omit to just read the current one.
        ops: Option<usize>,
    },
    /// Read or set chunklet's windowed submit cap (`uring_write_window_sqes`).
    ///
    /// `0` is the historical per-wave barrier: publish a whole wave, then wait for
    /// ALL of it, so the wait is the max of that wave's latencies and a drive that
    /// finishes early idles through the tail. Non-zero disables wave chunking and
    /// publishes the batch through a sliding window that refills on every
    /// completion. ⚠ The unit is SQEs and it must EXCEED the wave size (34
    /// measured on the LV3 drain) to deepen the device queue.
    UringWindow {
        /// New window in SQEs; omit to just read the current one.
        sqes: Option<usize>,
    },
    /// Read or flip metadb's parallel checkpoint seal.
    ///
    /// `on` (shipped) seals the L2P shards' dirty pages and builds the refcount
    /// shards' page maps on metadb's checkpoint pool; `off` does one shard after
    /// another on the sync thread, which took half of a checkpoint's IO phase
    /// (box 2026-12-25). The self-proof is
    /// `runs` on the reply; the judge is checkpoint request->release time, then
    /// pure-write MiB/s.
    MetadbParallelSeal {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or flip metadb rc-async commits.
    ///
    /// `on` lets a commit without dedup ops return once its L2P work is
    /// applied; its refcount stages finish on metadb's RC lanes in the same LSN
    /// order, and the PBAs they free are retired by the lineage drain instead of
    /// the writer. Default. `off` waits for the slowest of the 16 RC lanes
    /// inside every commit. Self-proof is `commits=` on the reply; the judge is
    /// metadb commit total_us, then pure-write IOPS.
    MetadbRcAsync {
        /// `on` / `off`; omit to just read the current state and counters.
        state: Option<String>,
    },
    /// Read or flip LV2 lane-publish.
    ///
    /// `on`: each LV2 root-write lane flushes the device after its own write
    /// and advances / publishes its batches itself, and the packed checkpoint
    /// page is written by a low-rate thread off the ack path. `off` (shipped)
    /// hands every lane epoch to the single durability coordinator. Self-proof
    /// is `lane_epochs=`; the judge is LV2 staged->durable, then IOPS.
    Lv2LanePublish {
        /// `on` / `off`; omit to just read the current state.
        state: Option<String>,
    },
    /// Read or set which chunklet IO classes spin on the CQ before sleeping.
    ///
    /// A wave wait normally sleeps in `io_uring_enter` at once; on a busy engine
    /// the wake + runqueue then costs 10x the device (pure write 2026-10-19: LV3
    /// 720-810 µs per wave vs 36-74 µs device write latency). `on` spins up to
    /// `uring-spin-us` first on every class, or name them
    /// (`foreground,drain_data,drain_meta,maintenance`); `off` is shipped. The
    /// self-proof is `hits` per class on the reply.
    UringSpin {
        /// `on` / `off` / a comma list of classes; omit to just read.
        state: Option<String>,
    },
    /// Read or set the `uring-spin` budget per wait, in µs (`0` = default).
    UringSpinUs {
        /// New budget; omit to just read the current one.
        us: Option<u64>,
    },
    /// Read or set the confine CPU budget on a RUNNING engine.
    ///
    /// Rebuilds `[cores] lv2_dedicated_cores` / `lv3_dedicated_cores` and
    /// `[numa] reserve_cores_per_node` without a restart, so a core-budget A/B
    /// keeps its arms in ONE process at ONE pool age instead of paying ~330 s
    /// of restart + burn per arm. Existing threads are re-pinned by the
    /// stray-thread enforcer within two 5 s sweeps — ⚠ wait ~10 s after a flip
    /// before opening a measurement window (tools/core_budget_ab.sh does).
    ///
    /// The first three arguments together, or none to just read what is in
    /// force; `wait` and `groups` are optional on top of them.
    Cores {
        /// Physical cores dedicated to the LV2 sync threads.
        lv2: Option<usize>,
        /// Physical cores dedicated to the LV3 batch executors.
        lv3: Option<usize>,
        /// Physical cores withheld per node for the OS / IRQs.
        reserve: Option<usize>,
        /// Physical cores the wait class is fenced onto (`cores.wait_class_cores`).
        /// Omitted = leave whatever the config asked for; 0 = no fence.
        wait: Option<usize>,
        /// Wait-class groups to fence: comma list of `metadb-apply`, `metaio`,
        /// `flusher-writer`, `flusher-post-commit`, or `all`. Omitted = the
        /// config's `cores.wait_class_groups`.
        groups: Option<String>,
    },
    /// Read or set chunklet's RAID6 pipelined writer (`raid6_pipeline_window_stripes`).
    ///
    /// `0` is the two-phase writer: compute EVERY stripe's syndrome, then submit
    /// every write — box-measured as 5.6 ms of a 22.3 ms call with the drives
    /// idle. Non-zero hands segments to the backend as their syndromes finish.
    R6Pipeline {
        /// New window in stripes; omit to just read the current one.
        stripes: Option<usize>,
    },
    /// chunklet RAID pool online operations (status / scrub / rebuild / job).
    /// Requires a running engine — the pool is flock-held by `start`, so these
    /// are routed to it over the IPC socket, never a second `Pool::open`.
    Chunklet {
        #[command(subcommand)]
        op: ChunkletOp,
    },
    /// Audit metadb for orphan pages (allocated but unreachable and not on
    /// the free list) on the chunklet-backed meta LD. Offline-only: the pool
    /// lock is exclusive, so the engine must be stopped first (`[meta]
    /// backend = "file"` deployments already have this via the standalone
    /// `metadb-verify <path>` binary). Opening may perform required chunklet
    /// reconciliation or MetaDB lifecycle recovery before the audit runs.
    MetadbVerify {
        /// Escalate orphaned pages from a warning to a hard failure (nonzero
        /// exit even if nothing else is wrong).
        #[arg(long)]
        strict: bool,
        /// Print the report as JSON instead of human-readable text.
        #[arg(long)]
        json: bool,
    },
    /// Point-probe chunklet-backed MetaDB without scanning L2P or reading LV3.
    /// Offline-only: the engine must be stopped. Opening may perform required
    /// chunklet reconciliation or MetaDB lifecycle recovery before the query.
    MetadbProbe {
        /// Logical block address to query in every manifest volume.
        #[arg(long)]
        lba: u64,
        /// Also query this physical block's fold-consistent refcount.
        #[arg(long)]
        pba: Option<u64>,
        /// Print the report as JSON instead of human-readable text.
        #[arg(long)]
        json: bool,
    },
    /// Offline refcount audit: compare every head PBA's rc with the live claims
    /// on it (L2P entries + dedup_index entries). Under `rc_authoritative` an
    /// rc below its claims is a premature free waiting to happen. Offline-only,
    /// read-only beyond the open's own recovery.
    MetadbRcAudit {
        /// Commit-seq boundaries for bucketing under-counted blocks by their
        /// newest L2P claim; repeat or comma-separate.
        #[arg(long, value_delimiter = ',')]
        seq_boundary: Vec<u64>,
        /// How many under-counted head PBAs to list.
        #[arg(long, default_value_t = 64)]
        sample: usize,
        /// Print the report as JSON instead of debug text.
        #[arg(long)]
        json: bool,
    },
    /// Offline refcount REPAIR: set every PBA's rc to the claims on it (one
    /// per live L2P mapping under `rc_authoritative`, one per dedup_index
    /// entry), publish it with a checkpoint, then re-audit. Refuses pools with
    /// snapshots or clones. Offline-only; `--dry-run` only audits, those too:
    /// it then finds counts that are too low, and blocks that count as free
    /// while a snapshot or a clone has them.
    MetadbRcRepair {
        /// Audit and report what would change, without writing.
        #[arg(long)]
        dry_run: bool,
        /// How many mismatching PBAs to list.
        #[arg(long, default_value_t = 64)]
        sample: usize,
    },
    /// Offline: rebuild the metadb page free list by scanning the whole meta
    /// LD, returning Free-stamped / zero pages the persisted bitmap lost
    /// (reclaimed after its last publish, then an unclean stop) and pages that
    /// nothing refers to, and persist it. Reads the entire meta region, and needs
    /// memory like `metadb-verify`. Requires `[meta] backend = "chunklet"`
    /// and a stopped engine.
    MetadbRebuildFreeList,
    /// Offline reverse lookup: which L2P / dedup_index entries physically claim
    /// the given PBAs? Discriminates a foreground `CRC mismatch` on a mapped LBA
    /// between a double allocation (two overlapping units on one block) and a
    /// block overwritten with no competing mapping. Offline-only, read-only
    /// beyond the open's own recovery.
    MetadbClaims {
        /// PBA to audit; repeat or comma-separate.
        #[arg(long, value_delimiter = ',')]
        pba: Vec<u64>,
        /// File with one PBA per line (blank lines and `#` comments ignored).
        #[arg(long)]
        pba_file: Option<PathBuf>,
        /// Census EVERY live block instead of an explicit PBA set. Costs one
        /// 32-byte record per claimed block (~2 GiB at 67 M blocks).
        #[arg(long)]
        all: bool,
        /// With `--all`, how many conflicting PBAs to list.
        #[arg(long, default_value_t = 4096)]
        limit: usize,
        /// Print the report as JSON instead of human-readable text.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum ChunkletOp {
    /// Show pool topology + health as JSON (PDs, LDs, capacity, degraded state)
    Status,
    /// Check all of an LD now, and repair what is wrong (LV3 is also checked all the time, see
    /// `chunklet.scrub_lap_days`); prints a job id to poll with `chunklet job <id>`
    Scrub {
        /// Target LD id (as printed by `chunklet-init` / `chunklet status`)
        ld_id: String,
    },
    /// Start a background rebuild of an LD's failed members onto spares; prints
    /// a job id to poll with `chunklet job <id>`
    Rebuild {
        /// Target LD id
        ld_id: String,
    },
    /// Read or set what a rebuild leaves to the user IO (`chunklet.recovery_priority`).
    /// A running rebuild follows at once
    RecoveryPriority {
        /// low, medium or high; omit to just read the current one
        priority: Option<String>,
    },
    /// Read or flip the records of the stripes that are being written (`chunklet.write_intents`),
    /// from which the parity is made good after a crash
    WriteIntents {
        /// `on` / `off`; omit to just read the current state
        state: Option<String>,
    },
    /// Print where on the disks a 4 KiB block of a volume is, with the rest of its stripes, as
    /// JSON. For tests that damage it there
    FindBlock {
        volume: String,
        /// Number of the block in the volume
        lba: u64,
    },
    /// The same for the 4 KiB at an offset of an LD
    Find {
        /// Target LD id
        ld_id: String,
        /// In bytes
        offset: u64,
    },
    /// Poll a background job by id, or list all jobs if no id is given
    Job {
        /// Job id from a prior scrub/rebuild; omit to list all jobs
        id: Option<u64>,
    },
    /// Grow a role LD by N chunklet rows online (`extend_ld` + live capacity
    /// propagation — the allocator/metadb pick it up without a restart)
    Extend {
        /// Which LD to grow: "lv3" (data) or "meta" (metadb)
        role: String,
        /// Additional chunklet rows to add
        rows: u16,
    },
    /// Reintegrate a physically-returned disk: wipe it and re-admit it under a
    /// fresh id reusing the failed slot (safety-gated). Prints a job id to poll
    Reintegrate {
        /// Raw device path of the returned disk (e.g. /dev/nvme3n1)
        device: String,
    },
    /// Add a new disk to the pool while it runs. Lost members that had no room are
    /// rebuilt then, and data moves to it at low priority. Prints a job id to poll
    AddDisk {
        /// Raw device path of the disk
        device: String,
        /// Also take a disk that is not blank. Everything on it is lost
        #[arg(long)]
        force: bool,
    },
    /// Move data between the PDs until they are evenly filled; online, at low priority. The
    /// watchdog does the same by itself. Prints a job id to poll
    Rebalance {
        /// Stop once the used chunklets of the PDs differ by at most this percentage
        #[arg(long, default_value_t = 5.0)]
        target_skew_pct: f64,
        /// Hard cap on committed moves this run (default: none)
        #[arg(long, default_value_t = usize::MAX)]
        max_moves: usize,
    },
    /// Reclaim `Used`-but-unreferenced chunklets pool-wide (returned-disk /
    /// drop-ld leftovers); skips if the pool is incomplete. Prints a job id
    Fsck,
    /// Drain a PD: migrate every member off it onto spares so it can be pulled.
    /// Prints a job id to poll
    Drain {
        /// Target PD id
        pd_id: String,
    },
    /// Take a drained PD back into use; the watchdog's rebalance fills it again
    Undrain {
        /// Target PD id
        pd_id: String,
    },
    /// Retire a gone-for-good failed PD: drop its tombstone + shrink the pool
    /// (re-denses seqs). The disk must be Failed, absent, and unreferenced
    RetireFailed {
        /// Target PD id
        pd_id: String,
    },
    /// Clear a PD's Failed flag (e.g. after a transient fault cleared)
    ClearFailed {
        /// Target PD id
        pd_id: String,
    },
}

fn parse_compression(s: &str) -> CompressionAlgo {
    match s.to_lowercase().as_str() {
        "none" => CompressionAlgo::None,
        "lz4" => CompressionAlgo::Lz4,
        "zstd" => CompressionAlgo::Zstd { level: 3 },
        _ => CompressionAlgo::Lz4,
    }
}

fn is_stale_socket_error(err: &OnyxError) -> bool {
    matches!(err, OnyxError::Config(msg) if msg.contains("cannot connect to"))
}

/// Run a control-plane action against a running engine via IPC when the socket
/// is live, else open a metadata-only engine directly. Mirrors the IPC-first +
/// stale-socket fallback used by create-volume/delete-volume.
fn with_engine_or_ipc<T>(
    config: &OnyxConfig,
    via_ipc: impl FnOnce(&std::path::Path) -> Result<T, OnyxError>,
    via_engine: impl FnOnce(&OnyxEngine) -> Result<T, OnyxError>,
) -> anyhow::Result<T> {
    let sock = &config.service.socket_path;
    if sock.exists() {
        match via_ipc(sock) {
            Ok(v) => Ok(v),
            Err(err) if is_stale_socket_error(&err) => {
                eprintln!(
                    "stale socket {:?} detected, falling back to metadata-only path",
                    sock
                );
                let engine = OnyxEngine::open_meta_only(config)?;
                Ok(via_engine(&engine)?)
            }
            Err(err) => Err(err.into()),
        }
    } else {
        let engine = OnyxEngine::open_meta_only(config)?;
        Ok(via_engine(&engine)?)
    }
}

fn print_new_device(device: Option<service::NewDevice>) {
    match device {
        Some(service::NewDevice::At { path, link }) => {
            println!("block device: {path}");
            if let Some(link) = link {
                println!("the same after every start: {link}");
            }
        }
        Some(service::NewDevice::Missing(why)) => {
            eprintln!("it has no block device before the next start of the engine: {why}")
        }
        None => {}
    }
}

/// Mirrors `metadb-verify`'s own `print_human` (metadb/src/bin/metadb-verify.rs)
/// so the two tools read the same way regardless of which backend a
/// deployment uses.
fn print_verify_report_human(report: &onyx_metadb::VerifyReport) {
    if let Some(slot) = report.manifest_slot {
        println!("manifest_slot: {slot}");
    }
    if let Some(sequence) = report.manifest_sequence {
        println!("manifest_sequence: {sequence}");
    }
    if let Some(line) = format_manifest_body_version_human(report) {
        println!("{line}");
    }
    if let Some(lsn) = report.checkpoint_lsn {
        println!("checkpoint_lsn: {lsn}");
    }
    println!("high_water: {}", report.high_water);
    println!("scanned_pages: {}", report.scanned_pages);
    println!("live_pages: {}", report.live_pages);
    println!("free_pages: {}", report.free_pages);
    println!("orphans: {}", report.orphan_pages.len());
    if !report.orphan_page_types.is_empty() {
        println!("orphan_page_types:");
        for (pid, page_type) in &report.orphan_page_types {
            println!("  - {pid}: {page_type:?}");
        }
    }
    if !report.warnings.is_empty() {
        println!("warnings:");
        for warning in &report.warnings {
            println!("  - {warning}");
        }
    }
    if !report.issues.is_empty() {
        println!("issues:");
        for issue in &report.issues {
            println!("  - {issue}");
        }
    }
    println!(
        "status: {}",
        if report.is_clean() { "clean" } else { "failed" }
    );
}

fn print_verify_report_json(report: &onyx_metadb::VerifyReport) {
    let orphan_ids: Vec<String> = report.orphan_pages.iter().map(u64::to_string).collect();
    let orphan_types: Vec<String> = report
        .orphan_page_types
        .iter()
        .map(|(pid, page_type)| format!("\"{pid}:{page_type:?}\""))
        .collect();
    let warnings: Vec<String> = report.warnings.iter().map(|w| format!("{:?}", w)).collect();
    let issues: Vec<String> = report.issues.iter().map(|i| format!("{:?}", i)).collect();
    println!("{{");
    println!(
        "  \"manifest_slot\": {},",
        report
            .manifest_slot
            .map(|v| v.to_string())
            .unwrap_or_else(|| "null".into())
    );
    println!(
        "  \"manifest_sequence\": {},",
        report
            .manifest_sequence
            .map(|v| v.to_string())
            .unwrap_or_else(|| "null".into())
    );
    println!(
        "  \"manifest_body_version\": {},",
        format_manifest_body_version_json(report)
    );
    println!(
        "  \"checkpoint_lsn\": {},",
        report
            .checkpoint_lsn
            .map(|v| v.to_string())
            .unwrap_or_else(|| "null".into())
    );
    println!("  \"high_water\": {},", report.high_water);
    println!("  \"scanned_pages\": {},", report.scanned_pages);
    println!("  \"live_pages\": {},", report.live_pages);
    println!("  \"free_pages\": {},", report.free_pages);
    println!("  \"orphan_pages\": [{}],", orphan_ids.join(", "));
    println!("  \"orphan_page_types\": [{}],", orphan_types.join(", "));
    println!("  \"warnings\": [{}],", warnings.join(", "));
    println!("  \"issues\": [{}]", issues.join(", "));
    println!("}}");
}

fn format_manifest_body_version_human(report: &onyx_metadb::VerifyReport) -> Option<String> {
    report
        .manifest_body_version
        .map(|version| format!("manifest_body_version: {version}"))
}

fn format_manifest_body_version_json(report: &onyx_metadb::VerifyReport) -> String {
    report
        .manifest_body_version
        .map(|version| version.to_string())
        .unwrap_or_else(|| "null".into())
}

fn format_metadb_claims_human(
    report: &onyx_storage::meta::backend::metadb::MetaDbClaimAuditReport,
) -> String {
    use std::fmt::Write as _;

    let mut out = String::new();
    writeln!(out, "volumes_scanned: {}", report.volumes_scanned).unwrap();
    writeln!(out, "l2p_entries_scanned: {}", report.l2p_entries_scanned).unwrap();
    writeln!(
        out,
        "dedup_entries_scanned: {}",
        report.dedup_entries_scanned
    )
    .unwrap();
    writeln!(out, "requested_pbas: {}", report.requested_pbas).unwrap();
    writeln!(out, "unclaimed: {}", report.unclaimed.len()).unwrap();
    writeln!(out, "single_unit: {}", report.single_unit.len()).unwrap();
    writeln!(
        out,
        "conflicting (proven double allocation): {}",
        report.conflicting.len()
    )
    .unwrap();
    for entry in &report.results {
        writeln!(
            out,
            "pba {} rc={} units={}{}",
            entry.pba,
            entry.refcount,
            entry.distinct_units,
            if entry.conflicting { " CONFLICT" } else { "" }
        )
        .unwrap();
        for claim in &entry.claims {
            let who = match (claim.volume_ordinal, claim.lba, &claim.dedup_hash) {
                (Some(ord), Some(lba), _) => format!("vol {ord} lba {lba}"),
                (_, _, Some(hash)) => format!("hash {hash}"),
                _ => "?".to_string(),
            };
            writeln!(
                out,
                "  [{}] {who} start_pba={} slot_offset={} ucs={} uos={} ulc={} oiu={} \
                 crc32={:#010x} commit_seq={} birth_lsn={} blocks={} mask={:#018x}",
                claim.source,
                claim.start_pba,
                claim.slot_offset,
                claim.unit_compressed_size,
                claim.unit_original_size,
                claim.unit_lba_count,
                claim.offset_in_unit,
                claim.crc32,
                claim.commit_seq,
                claim.birth_lsn,
                claim.covered_blocks,
                claim.block_mask,
            )
            .unwrap();
        }
    }
    out
}

fn format_metadb_probe_human(
    report: &onyx_storage::meta::backend::metadb::MetaDbProbeReport,
) -> String {
    use std::fmt::Write as _;

    let mut out = String::new();
    writeln!(out, "lba: {}", report.lba).unwrap();
    writeln!(out, "volumes_checked: {}", report.volumes.len()).unwrap();
    for volume in &report.volumes {
        let Some(mapping) = &volume.mapping else {
            writeln!(out, "volume {}: unmapped", volume.volume_ordinal).unwrap();
            continue;
        };
        writeln!(out, "volume {}:", volume.volume_ordinal).unwrap();
        writeln!(out, "  pba: {}", mapping.pba).unwrap();
        match mapping.refcount {
            Some(refcount) => writeln!(out, "  refcount: {refcount}").unwrap(),
            None => writeln!(out, "  refcount: n/a").unwrap(),
        }
        writeln!(out, "  commit_seq: {}", mapping.commit_seq).unwrap();
        writeln!(out, "  birth_lsn: {}", mapping.birth_lsn).unwrap();
        writeln!(out, "  compression: {}", mapping.compression).unwrap();
        writeln!(
            out,
            "  unit_compressed_size: {}",
            mapping.unit_compressed_size
        )
        .unwrap();
        writeln!(out, "  unit_original_size: {}", mapping.unit_original_size).unwrap();
        writeln!(out, "  unit_lba_count: {}", mapping.unit_lba_count).unwrap();
        writeln!(out, "  offset_in_unit: {}", mapping.offset_in_unit).unwrap();
        writeln!(out, "  crc32: {:#010x}", mapping.crc32).unwrap();
        writeln!(out, "  slot_offset: {}", mapping.slot_offset).unwrap();
        writeln!(out, "  flags: {:#04x}", mapping.flags).unwrap();
        writeln!(out, "  is_zero: {}", mapping.is_zero).unwrap();
    }
    if let Some(pba) = &report.explicit_pba {
        writeln!(out, "explicit_pba:").unwrap();
        writeln!(out, "  pba: {}", pba.pba).unwrap();
        writeln!(out, "  refcount: {}", pba.refcount).unwrap();
    }
    out
}

/// Raise `RLIMIT_NOFILE` to the hard limit and, under chunklet, warn if it is
/// still low. chunklet's io_uring backend pins one ring (≈1 fd) per onyx IO
/// thread (read-pool + per-shard flush writers + metadb writers) on top of
/// ublk's per-queue fds and the PD handles; the common 1024 soft default is
/// easily overrun. As of chunklet f0395a8 a ring that hits EMFILE degrades to
/// the syscall path instead of failing the write, so a low limit only costs
/// throughput — hence we warn (and point at `LimitNOFILE`) rather than refuse.
fn ensure_fd_limit(config: &OnyxConfig) {
    use nix::sys::resource::{getrlimit, setrlimit, Resource};

    let effective = match getrlimit(Resource::RLIMIT_NOFILE) {
        Ok((soft, hard)) => {
            if soft < hard {
                match setrlimit(Resource::RLIMIT_NOFILE, hard, hard) {
                    Ok(()) => {
                        tracing::info!(
                            old_soft = soft,
                            new_soft = hard,
                            hard,
                            "raised RLIMIT_NOFILE to hard limit"
                        );
                        hard
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, soft, hard, "failed to raise RLIMIT_NOFILE; using current soft limit");
                        soft
                    }
                }
            } else {
                soft
            }
        }
        Err(e) => {
            tracing::warn!(error = %e, "getrlimit(RLIMIT_NOFILE) failed; cannot tune fd limit");
            return;
        }
    };

    if config.chunklet.enabled {
        // Rough working-set: one ring per read-pool worker + per buffer shard,
        // a few ublk fds per queue, plus headroom for PDs/metadb/sockets.
        let recommended = 8
            * (config.storage.read_pool_workers as u64 + config.buffer.shards as u64)
            + 4 * config.ublk.nr_queues as u64
            + 4096;
        if effective < recommended.max(65536) {
            tracing::warn!(
                effective,
                recommended = recommended.max(65536),
                "RLIMIT_NOFILE is low for chunklet + ublk; io_uring will degrade to the \
                 syscall path under load (correct but slower). Raise it via systemd \
                 LimitNOFILE=1048576 (or `ulimit -n`) to keep the io_uring fast path"
            );
        }
    }
}

fn log_filter_from_rust_log(
    rust_log: Option<&std::ffi::OsStr>,
) -> anyhow::Result<tracing_subscriber::EnvFilter> {
    let directives = match rust_log {
        Some(value) => value
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("RUST_LOG must be valid UTF-8"))?,
        None => "onyx_storage=info",
    };

    tracing_subscriber::EnvFilter::try_new(directives)
        .map_err(|error| anyhow::anyhow!("invalid RUST_LOG filter: {error}"))
}

fn list_disks(json: bool) -> anyhow::Result<()> {
    let disks = onyx_storage::disks::list();
    if json {
        println!("{}", serde_json::to_string(&disks)?);
        return Ok(());
    }
    for disk in disks {
        let state = serde_json::to_value(disk.state)?;
        println!(
            "{}  {} GB  {} {}  {}{}",
            disk.path.display(),
            disk.size_bytes / 1_000_000_000,
            disk.model,
            disk.serial,
            state.as_str().unwrap_or_default(),
            if disk.detail.is_empty() { String::new() } else { format!(": {}", disk.detail) },
        );
    }
    Ok(())
}

fn change_settings(mut file: ConfigFile) -> anyhow::Result<()> {
    let changes = serde_json::from_reader(std::io::stdin().lock())
        .map_err(|error| anyhow::anyhow!("the settings on the standard input: {error}"))?;
    let changed = file.change(&changes)?;
    if !changed.is_empty() {
        file.save()?;
    }
    for name in changed {
        println!("{name}");
    }
    Ok(())
}

fn make_pool(
    mut file: ConfigFile,
    devices: Vec<PathBuf>,
    wishes: Option<Wishes>,
    plan_only: bool,
    force: bool,
    save: bool,
    json: bool,
) -> anyhow::Result<()> {
    let mut config = file.settings()?;
    if !devices.is_empty() {
        config.chunklet.devices = devices;
    }
    if config.chunklet.devices.is_empty() {
        anyhow::bail!("no disks: use --device, or [chunklet].devices of the configuration file");
    }
    if !force && !plan_only {
        eprintln!("chunklet-init will WIPE these disks:");
        for d in &config.chunklet.devices {
            eprintln!("  {}", d.display());
        }
        anyhow::bail!("refusing without --force (verify the disks, then re-run with --force)");
    }
    let (chunklet, plan) = pool_setup::plan(&config, wishes.as_ref())?;
    if !json {
        for (name, ld) in [("lv3", &plan.lv3), ("lv2", &plan.lv2), ("meta", &plan.meta)] {
            println!(
                "{name}: {} {}+{}, {} rows, {} GiB usable",
                ld.raid,
                ld.data_disks,
                ld.redundancy,
                ld.rows,
                ld.usable_bytes >> 30
            );
        }
        if plan.needs_new_disk {
            println!("stripes are as wide as the pool: a failed disk is only rebuilt onto a new one");
        }
    }
    let mut made = None;
    if force {
        if save {
            file.check_writable()?;
        }
        let pool = pool_setup::create(&chunklet)?;
        let ids = format!(
            "  lv3_ld_id = \"{}\"\n  lv2_ld_id = \"{}\"\n  meta_ld_id = \"{}\"",
            pool.lv3_ld_id, pool.lv2_ld_id, pool.meta_ld_id
        );
        if save {
            file.set_pool(&chunklet, &pool, wishes.is_some());
            file.save().map_err(|error| {
                anyhow::anyhow!("the pool is made, but not written into the configuration: {error}\n{ids}")
            })?;
        }
        if !json {
            println!("chunklet pool initialized over {} PDs", chunklet.devices.len());
            if save {
                println!("written into {}:\n{ids}", file.path().display());
            } else {
                println!("add these LD ids under [chunklet] in your config:\n{ids}\n");
                println!("to put metadb on the meta LD (removes the host-FS metadata SPOF), set:");
                println!("  [meta]");
                println!("  backend = \"chunklet\"");
            }
        }
        made = Some(pool);
    }
    if json {
        println!("{}", serde_json::json!({ "plan": plan, "pool": made }));
    }
    Ok(())
}

fn main() -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    if let [_, first, args @ ..] = &std::env::args().collect::<Vec<_>>()[..] {
        if first == control::COMMAND {
            return control::main(args).map_err(anyhow::Error::msg);
        }
    }
    let rust_log = std::env::var_os(tracing_subscriber::EnvFilter::DEFAULT_ENV);
    onyx_storage::logging::init(log_filter_from_rust_log(rust_log.as_deref())?);

    let cli = Cli::parse();
    match cli.command {
        Command::Disks { json } => return list_disks(json),
        Command::ConfigSet => return change_settings(ConfigFile::open(&cli.config)?),
        Command::ConfigGet => {
            let settings = ConfigFile::open(&cli.config)?.settings()?;
            println!("{}", serde_json::to_string(&settings)?);
            return Ok(());
        }
        Command::ChunkletInit {
            force,
            plan,
            device,
            auto,
            wishes,
            save,
            socket,
            json,
        } => {
            let wishes = (auto || wishes != Wishes::default()).then_some(wishes);
            let mut file = ConfigFile::open(&cli.config)?;
            if let Some(socket) = socket.filter(|_| file.is_new()) {
                file.set_socket(&socket);
            }
            return make_pool(file, device, wishes, plan, force, save, json);
        }
        _ => {}
    }
    let config = OnyxConfig::load(&cli.config)?;
    ensure_fd_limit(&config);
    onyx_storage::numa::setup(&config)?;

    match cli.command {
        Command::Start { volume } => {
            onyx_storage::panics::install_hook();
            tracing::info!("starting onyx storage engine");
            #[cfg(target_os = "linux")]
            {
                control::load_driver();
                // Also right after the file was replaced by another version.
                control::use_program("/proc/self/exe".into());
            }

            let controller = ServiceController::new(config.clone(), cli.config.clone())?;
            let controller = Arc::new(controller);

            // Install SIGHUP handler for config reload
            onyx_storage::signal::install_signal_handlers();

            // Register Ctrl+C / SIGTERM handler for graceful shutdown
            let ctrl_for_signal = controller.clone();
            ctrlc::set_handler(move || {
                ctrl_for_signal.trigger_shutdown();
            })
            .expect("failed to set signal handler");

            if volume.is_empty() {
                tracing::info!("starting all volumes");
            } else {
                tracing::info!(volumes = ?volume, "starting specified volumes");
            }

            controller.run(&volume)?;
            tracing::info!("engine stopped");
        }
        Command::Stop {
            no_wait,
            wait_timeout_secs,
        } => {
            let sock = &config.service.socket_path;
            service::send_stop_command(sock)?;
            if no_wait {
                println!("stop requested — the engine is still draining; watch the service log");
                return Ok(());
            }

            // The engine drains the LV2 ring inside its shutdown, which on a
            // deep ring is minutes of work. Returning before that finishes is
            // how `stop` used to report success over an abandoned backlog.
            println!("stop requested — waiting for the engine to drain...");
            let timeout = (wait_timeout_secs > 0).then(|| Duration::from_secs(wait_timeout_secs));
            let exited = service::wait_for_service_exit(sock, timeout, |elapsed| {
                println!("  ... still draining ({}s elapsed)", elapsed.as_secs());
            });
            if !exited {
                eprintln!(
                    "engine did NOT stop within {}s — it is still draining; \
                     re-run `stop` or watch the service log",
                    wait_timeout_secs
                );
                std::process::exit(1);
            }
            match service::read_shutdown_outcome(sock) {
                Some(service::ShutdownOutcome::Clean) => println!("engine stopped"),
                Some(service::ShutdownOutcome::Incomplete(reason)) => {
                    eprintln!("engine stopped WITHOUT a clean shutdown: {reason}");
                    eprintln!(
                        "the LV2 ring still holds unflushed entries (they are durable); \
                         the next start will replay them"
                    );
                    std::process::exit(1);
                }
                None => println!(
                    "engine stopped, but it left no shutdown record — check the service log"
                ),
            }
        }
        Command::Reload => {
            service::send_reload_command(&config.service.socket_path)?;
            println!("reload requested");
        }
        Command::CreateVolume {
            name,
            size,
            compression,
        } => {
            let sock = &config.service.socket_path;
            let mut device = None;
            let use_meta_only = if sock.exists() {
                match service::send_create_volume(sock, &name, size, &compression) {
                    Ok(made) => {
                        device = made;
                        false
                    }
                    Err(err) if is_stale_socket_error(&err) => {
                        eprintln!(
                            "stale socket {:?} detected, falling back to metadata-only create",
                            sock
                        );
                        true
                    }
                    Err(err) => return Err(err.into()),
                }
            } else {
                true
            };

            if use_meta_only {
                let engine = OnyxEngine::open_meta_only(&config)?;
                let algo = parse_compression(&compression);
                engine.create_volume(&name, size, algo)?;
            }
            println!(
                "Volume '{}' created ({} bytes, compression={})",
                name, size, compression
            );
            print_new_device(device);
        }
        Command::DeleteVolume { name } => {
            let sock = &config.service.socket_path;
            let freed = if sock.exists() {
                match service::send_delete_volume(sock, &name) {
                    Ok(freed) => freed,
                    Err(err) if is_stale_socket_error(&err) => {
                        eprintln!(
                            "stale socket {:?} detected, falling back to metadata-only delete",
                            sock
                        );
                        let engine = OnyxEngine::open_meta_only(&config)?;
                        engine.delete_volume(&name)? as u64
                    }
                    Err(err) => return Err(err.into()),
                }
            } else {
                let engine = OnyxEngine::open_meta_only(&config)?;
                engine.delete_volume(&name)? as u64
            };
            println!(
                "Volume '{}' deleted ({} physical blocks freed)",
                name, freed
            );
        }
        Command::ListVolumes => {
            let volumes = with_engine_or_ipc(
                &config,
                |sock| service::send_list_volumes(sock),
                |engine| {
                    let line = |vol: VolumeConfig| {
                        let uuid = engine.volume_uuid(&vol.id.0)?;
                        Ok(format!(
                            "{} : {} bytes, zones={}, compression={:?}, uuid={uuid}",
                            vol.id, vol.size_bytes, vol.zone_count, vol.compression
                        ))
                    };
                    engine.list_volumes()?.into_iter().map(line).collect()
                },
            )?;
            if volumes.is_empty() {
                println!("No volumes");
            }
            for volume in &volumes {
                println!("  {volume}");
            }
        }
        Command::SnapshotCreate { volume, name } => {
            with_engine_or_ipc(
                &config,
                |sock| service::send_snapshot_create(sock, &volume, &name),
                |engine| {
                    engine
                        .create_snapshot(&volume, &name)
                        .map(|info| info.snapshot_id)
                },
            )
            .map(|id| println!("Snapshot '{}@{}' created (id {})", volume, name, id))?;
        }
        Command::SnapshotDelete { volume, name } => {
            with_engine_or_ipc(
                &config,
                |sock| service::send_snapshot_delete(sock, &volume, &name),
                |engine| engine.delete_snapshot(&volume, &name).map(|n| n as u64),
            )
            .map(|freed| {
                println!(
                    "Snapshot '{}@{}' deleted ({} physical blocks freed)",
                    volume, name, freed
                )
            })?;
        }
        Command::SnapshotList { volume } => {
            let lines = with_engine_or_ipc(
                &config,
                |sock| service::send_snapshot_list(sock, volume.as_deref()),
                |engine| {
                    Ok(engine
                        .list_snapshots(volume.as_deref())?
                        .into_iter()
                        .map(|s| {
                            format!(
                                "{}@{} id={} created_lsn={} size={}",
                                s.volume, s.name, s.snapshot_id, s.created_lsn, s.size_bytes
                            )
                        })
                        .collect::<Vec<_>>())
                },
            )?;
            if lines.is_empty() {
                println!("No snapshots");
            } else {
                for line in &lines {
                    println!("  {}", line);
                }
            }
        }
        Command::SnapshotClone { volume, name, to } => {
            with_engine_or_ipc(
                &config,
                |sock| service::send_snapshot_clone(sock, &volume, &name, &to),
                |engine| {
                    engine
                        .clone_snapshot(&volume, &name, &to)
                        .map(|cfg| (cfg.id.0, None))
                },
            )
            .map(|(new_vol, device)| {
                println!(
                    "Snapshot '{}@{}' cloned into new volume '{}'",
                    volume, name, new_vol
                );
                print_new_device(device);
            })?;
        }
        Command::SnapshotRestore { volume, name } => {
            with_engine_or_ipc(
                &config,
                |sock| service::send_snapshot_restore(sock, &volume, &name),
                |engine| engine.restore_snapshot(&volume, &name),
            )
            .map(|_| println!("Volume '{}' restored to snapshot '{}'", volume, name))?;
        }
        Command::VolumeUsage { volume } => {
            let u = with_engine_or_ipc(
                &config,
                |sock| {
                    let json = service::send_volume_usage(sock, &volume)?;
                    serde_json::from_str::<onyx_storage::meta::store::VolumeUsage>(&json)
                        .map_err(|e| OnyxError::Config(format!("invalid volume-usage reply: {e}")))
                },
                |engine| engine.volume_usage(&volume),
            )?;
            println!("Volume '{}' usage:", volume);
            println!("  logical size : {} bytes", u.logical_size_bytes);
            println!(
                "  mapped/used  : {} bytes ({} LBAs)",
                u.mapped_bytes, u.mapped_lbas
            );
            println!(
                "  physical     : {} bytes ({} unique units)",
                u.physical_bytes, u.unique_blocks
            );
            println!("  dedup        : {:.2}x", u.dedup_ratio);
            println!("  compression  : {:.2}x", u.compress_ratio);
            println!("  reduction    : {:.2}x", u.data_reduction_ratio);
            println!(
                "  computed_at  : {} (epoch s; cold cache, TTL 60s)",
                u.computed_at
            );
        }
        Command::Status => {
            let sock = &config.service.socket_path;
            println!("onyx-storage v{}", env!("CARGO_PKG_VERSION"));
            println!("config: {:?}", cli.config);

            // Never open the pool for this: it would replay the write buffer, start
            // the background work and keep a real `start` out, all for a query that
            // monitoring repeats every few seconds.
            match service::send_status_command(sock) {
                Ok(lines) => {
                    for line in &lines {
                        println!("{}", line);
                    }
                }
                Err(err) if is_stale_socket_error(&err) => {
                    println!("mode: stopped (no engine answers on {})", sock.display());
                }
                Err(e) => {
                    eprintln!("failed to query running service: {}", e);
                }
            }
        }
        Command::CleanupUblk => {
            #[cfg(target_os = "linux")]
            {
                let leftovers = remove_leftovers();
                println!(
                    "removed {} ublk device(s) that engines left behind; left alone: {} in use, \
                     {} of other programs",
                    leftovers.removed, leftovers.in_use, leftovers.foreign
                );
                for (id, error) in &leftovers.failed {
                    eprintln!("device {id} could not be removed: {error}");
                }
                if !leftovers.failed.is_empty() {
                    anyhow::bail!("{} device(s) could not be removed", leftovers.failed.len());
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                println!("cleanup-ublk is only supported on Linux");
            }
        }
        Command::ChunkletInit { .. }
        | Command::ConfigGet
        | Command::ConfigSet
        | Command::Disks { .. } => unreachable!("they work without a configuration, see above"),
        Command::MetadbVerify { strict, json } => {
            if config.meta.backend != onyx_storage::config::MetaBackendKind::Chunklet {
                let path = config
                    .meta
                    .path()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| "<unset>".to_string());
                println!(
                    "[meta] backend is not \"chunklet\" — use the standalone \
                     `metadb-verify {path}` binary instead"
                );
                return Ok(());
            }
            let (_pool, meta_backend) = onyx_storage::chunklet_pool::open_role_backend(
                &config.chunklet,
                onyx_storage::chunklet_pool::LdRoleSel::Meta,
            )
            .map_err(|err| {
                anyhow::anyhow!(
                    "{err} — if the engine is running against this pool, stop it first \
                     (metadb-verify needs an exclusive open, same as chunklet-init)"
                )
            })?;
            let report = onyx_storage::meta::backend::metadb::verify_meta_ld(
                &config.meta,
                meta_backend,
                onyx_metadb::VerifyOptions {
                    strict,
                    ..Default::default()
                },
            )?;
            if json {
                print_verify_report_json(&report);
            } else {
                print_verify_report_human(&report);
            }
            if !report.is_clean() {
                anyhow::bail!("metadb-verify found issues");
            }
        }
        Command::MetadbProbe { lba, pba, json } => {
            if config.meta.backend != onyx_storage::config::MetaBackendKind::Chunklet {
                anyhow::bail!(
                    "metadb-probe requires [meta] backend = \"chunklet\"; \
                     use `metadb-dump` for a file-backed MetaDB"
                );
            }
            let (_pool, meta_backend) = onyx_storage::chunklet_pool::open_role_backend(
                &config.chunklet,
                onyx_storage::chunklet_pool::LdRoleSel::Meta,
            )
            .map_err(|err| {
                anyhow::anyhow!(
                    "{err} — metadb-probe is offline-only; stop the engine first \
                     so it can acquire the chunklet pool lock"
                )
            })?;
            let report = onyx_storage::meta::backend::metadb::probe_meta_ld(
                &config.meta,
                meta_backend,
                lba,
                pba,
            )?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                print!("{}", format_metadb_probe_human(&report));
            }
        }
        Command::MetadbRcAudit {
            seq_boundary,
            sample,
            json,
        } => {
            if config.meta.backend != onyx_storage::config::MetaBackendKind::Chunklet {
                anyhow::bail!("metadb-rc-audit requires [meta] backend = \"chunklet\"");
            }
            let mut boundaries = seq_boundary;
            boundaries.sort_unstable();
            let (_pool, meta_backend) = onyx_storage::chunklet_pool::open_role_backend(
                &config.chunklet,
                onyx_storage::chunklet_pool::LdRoleSel::Meta,
            )
            .map_err(|err| {
                anyhow::anyhow!(
                    "{err} — metadb-rc-audit is offline-only; stop the engine first \
                     so it can acquire the chunklet pool lock"
                )
            })?;
            let report = onyx_storage::meta::backend::metadb::audit_refcounts_vs_claims(
                &config.meta,
                meta_backend,
                &boundaries,
                sample,
            )?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!("{report:#?}");
            }
        }
        Command::MetadbRcRepair { dry_run, sample } => {
            if config.meta.backend != onyx_storage::config::MetaBackendKind::Chunklet {
                anyhow::bail!("metadb-rc-repair requires [meta] backend = \"chunklet\"");
            }
            let (_pool, meta_backend) = onyx_storage::chunklet_pool::open_role_backend(
                &config.chunklet,
                onyx_storage::chunklet_pool::LdRoleSel::Meta,
            )
            .map_err(|err| {
                anyhow::anyhow!(
                    "{err} — metadb-rc-repair is offline-only; stop the engine first \
                     so it can acquire the chunklet pool lock"
                )
            })?;
            let repair = onyx_storage::meta::backend::metadb::repair_refcounts_offline(
                &config.meta,
                meta_backend,
                dry_run,
                sample,
            )?;
            println!(
                "before: pbas={} matching={} under={} over={}",
                repair.before.pbas, repair.before.matching, repair.before.under, repair.before.over
            );
            for (pba, rc, claims) in &repair.before.samples {
                println!("  mismatch pba={pba} rc={rc} claims={claims}");
            }
            if repair.before.has_snapshots {
                println!(
                    "there are snapshots or clones: what they hold may add to a count, so only \
                     `under` says that something is wrong"
                );
            }
            if dry_run {
                println!("dry run: nothing written");
            } else {
                println!(
                    "repaired {} PBAs; after: pbas={} matching={} under={} over={}",
                    repair.repaired,
                    repair.after.pbas,
                    repair.after.matching,
                    repair.after.under,
                    repair.after.over
                );
                if !repair.after.is_clean() {
                    anyhow::bail!("refcount ledger still mismatches after repair");
                }
            }
        }
        Command::MetadbRebuildFreeList => {
            if config.meta.backend != onyx_storage::config::MetaBackendKind::Chunklet {
                anyhow::bail!("metadb-rebuild-free-list requires [meta] backend = \"chunklet\"");
            }
            let (_pool, meta_backend) = onyx_storage::chunklet_pool::open_role_backend(
                &config.chunklet,
                onyx_storage::chunklet_pool::LdRoleSel::Meta,
            )
            .map_err(|err| {
                anyhow::anyhow!(
                    "{err} — metadb-rebuild-free-list is offline-only; stop the engine \
                     first so it can acquire the chunklet pool lock"
                )
            })?;
            let rebuild = onyx_storage::meta::backend::metadb::rebuild_free_list_offline(
                &config.meta,
                meta_backend,
            )?;
            println!(
                "free pages after rebuild: {} high_water={}",
                rebuild.free_pages, rebuild.high_water
            );
        }
        Command::MetadbClaims {
            pba,
            pba_file,
            all,
            limit,
            json,
        } => {
            if config.meta.backend != onyx_storage::config::MetaBackendKind::Chunklet {
                anyhow::bail!("metadb-claims requires [meta] backend = \"chunklet\"");
            }
            let mut pbas = pba;
            if let Some(path) = &pba_file {
                let text = std::fs::read_to_string(path)
                    .map_err(|err| anyhow::anyhow!("cannot read {}: {err}", path.display()))?;
                for line in text.lines() {
                    let line = line.split('#').next().unwrap_or("").trim();
                    if line.is_empty() {
                        continue;
                    }
                    pbas.push(line.parse::<u64>().map_err(|err| {
                        anyhow::anyhow!("{}: not a PBA: {line:?} ({err})", path.display())
                    })?);
                }
            }
            if pbas.is_empty() && !all {
                anyhow::bail!("metadb-claims needs --all, at least one --pba, or a --pba-file");
            }
            let (_pool, meta_backend) = onyx_storage::chunklet_pool::open_role_backend(
                &config.chunklet,
                onyx_storage::chunklet_pool::LdRoleSel::Meta,
            )
            .map_err(|err| {
                anyhow::anyhow!(
                    "{err} — metadb-claims is offline-only; stop the engine first \
                     so it can acquire the chunklet pool lock"
                )
            })?;
            if all {
                let report = onyx_storage::meta::backend::metadb::census_pba_conflicts(
                    &config.meta,
                    meta_backend,
                    limit,
                )?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&report)?);
                } else {
                    println!("{report:#?}");
                }
            } else {
                let report = onyx_storage::meta::backend::metadb::audit_pba_claims(
                    &config.meta,
                    meta_backend,
                    &pbas,
                )?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&report)?);
                } else {
                    print!("{}", format_metadb_claims_human(&report));
                }
            }
        }
        Command::LockStatsStride { stride } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "lock-stats-stride talks to a running engine (socket {:?} not found) — \
                     start it first, or set ONYX_LOCK_STATS_STRIDE in its environment",
                    sock
                );
            }
            let cmd = match stride {
                Some(n) => format!("lock-stats-stride {n}"),
                None => "lock-stats-stride".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::MemArena { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "mem-arena talks to a running engine (socket {:?} not found) — \
                     start it first, or set [mem].arena_enabled in its config",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("mem-arena {s}"),
                None => "mem-arena".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::MetadbCkptPool { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "metadb-ckpt-pool talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("metadb-ckpt-pool {s}"),
                None => "metadb-ckpt-pool".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::HazardBatch { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "hazard-batch talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("hazard-batch {s}"),
                None => "hazard-batch".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::ReadRecheckGen { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "read-recheck-gen talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("read-recheck-gen {s}"),
                None => "read-recheck-gen".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::PayloadPool { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "payload-pool talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("payload-pool {s}"),
                None => "payload-pool".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::ChunkletScratch { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "chunklet-scratch talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("chunklet-scratch {s}"),
                None => "chunklet-scratch".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::ReadScratch { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "read-scratch talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("read-scratch {s}"),
                None => "read-scratch".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::MetadbReadBatch { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "metadb-read-batch talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("metadb-read-batch {s}"),
                None => "metadb-read-batch".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::MetadbPagePool { state, value } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "metadb-page-pool talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match (state, value) {
                (Some(s), Some(v)) => format!("metadb-page-pool {s} {v}"),
                (Some(s), None) => format!("metadb-page-pool {s}"),
                (None, _) => "metadb-page-pool".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::MemArenaLv2 { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "mem-arena-lv2 talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("mem-arena-lv2 {s}"),
                None => "mem-arena-lv2".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::Lv2ParkFirst { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "lv2-park-first talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("lv2-park-first {s}"),
                None => "lv2-park-first".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::RawSplit { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "raw-split talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("raw-split {s}"),
                None => "raw-split".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::LogCompress { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "log-compress talks to a running engine (socket {:?} not found) — \
                     start it first, or set [buffer].compress_log in its config",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("log-compress {s}"),
                None => "log-compress".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::LogPacing { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "log-pacing talks to a running engine (socket {:?} not found) — \
                     start it first, or set [buffer].pace_log_space in its config",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("log-pacing {s}"),
                None => "log-pacing".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::LogUnreadable { action } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "log-unreadable talks to a running engine (socket {sock:?} not found)"
                );
            }
            let cmd = match action {
                Some(action) => format!("log-unreadable {action}"),
                None => "log-unreadable".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::CompressFill { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "compress-fill talks to a running engine (socket {:?} not found) — \
                     start it first, or set [flush].compress_fill_stripe in its config",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("compress-fill {s}"),
                None => "compress-fill".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::DedupAsyncHit { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "dedup-async-hit talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("dedup-async-hit {s}"),
                None => "dedup-async-hit".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::DedupHitBatch {
            max_hits,
            max_wait_us,
        } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "dedup-hit-batch talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match (max_hits, max_wait_us) {
                (Some(h), Some(w)) => format!("dedup-hit-batch {h} {w}"),
                (None, None) => "dedup-hit-batch".to_string(),
                _ => anyhow::bail!("dedup-hit-batch takes both <max_hits> and <max_wait_us>, or neither"),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::FlushCompressNonblocking { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "flush-compress-nonblocking talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("flush-compress-nonblocking {s}"),
                None => "flush-compress-nonblocking".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::ReclaimParallel { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "reclaim-parallel talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("reclaim-parallel {s}"),
                None => "reclaim-parallel".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::Lv3ExactLocks { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "lv3-exact-locks talks to a running engine (socket {:?} not found) — \
                     start it first, or set [chunklet].lv3_exact_locks in its config",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("lv3-exact-locks {s}"),
                None => "lv3-exact-locks".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::MetaExactLocks { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "meta-exact-locks talks to a running engine (socket {:?} not found) — \
                     start it first, or set [chunklet].meta_exact_locks in its config",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("meta-exact-locks {s}"),
                None => "meta-exact-locks".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::LaneAffineRegions { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "lane-affine-regions talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("lane-affine-regions {s}"),
                None => "lane-affine-regions".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::Lv3UnlockedReads { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "lv3-unlocked-reads talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("lv3-unlocked-reads {s}"),
                None => "lv3-unlocked-reads".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::DurableSelfArm { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "durable-self-arm talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("durable-self-arm {s}"),
                None => "durable-self-arm".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::ReadInline { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "read-inline talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("read-inline {s}"),
                None => "read-inline".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::ReadDirect { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "read-direct talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("read-direct {s}"),
                None => "read-direct".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::IoWorkerJsq { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "io-worker-jsq talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("io-worker-jsq {s}"),
                None => "io-worker-jsq".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::IoCascadeWake { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "io-cascade-wake talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("io-cascade-wake {s}"),
                None => "io-cascade-wake".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::IoWorkersWide { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "io-workers-wide talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("io-workers-wide {s}"),
                None => "io-workers-wide".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::IoWritePool { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "io-write-pool talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("io-write-pool {s}"),
                None => "io-write-pool".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::BlockWriteLock { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "block-write-lock talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("block-write-lock {s}"),
                None => "block-write-lock".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::BlockWriteLockShared { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "block-write-lock-shared talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("block-write-lock-shared {s}"),
                None => "block-write-lock-shared".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::IoParkFirst { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "io-park-first talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("io-park-first {s}"),
                None => "io-park-first".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::CoalesceTryRecv { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "coalesce-try-recv talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("coalesce-try-recv {s}"),
                None => "coalesce-try-recv".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::StripeRun { stripes } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "stripe-run talks to a running engine (socket {:?} not found) — \
                     start it first, or set [flush].stripe_run_max_stripes in its config",
                    sock
                );
            }
            let cmd = match stripes {
                Some(n) => format!("stripe-run {n}"),
                None => "stripe-run".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::LV3Batch {
            target_bytes,
            min_dispatch_bytes,
            coalesce_us,
        } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "lv3-batch talks to a running engine (socket {:?} not found) — \
                     start it first, or set [storage].lv3_batch_target_bytes / \
                     lv3_batch_min_dispatch_bytes in its config",
                    sock
                );
            }
            let cmd = match (target_bytes, min_dispatch_bytes, coalesce_us) {
                (Some(target), floor, window) => {
                    let mut cmd = format!("lv3-batch {target} {}", floor.unwrap_or(0));
                    if let Some(us) = window {
                        cmd.push_str(&format!(" {us}"));
                    }
                    cmd
                }
                (None, _, _) => "lv3-batch".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::WriterBatch {
            target_units,
            coalesce_us,
            target_bytes,
        } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "writer-batch talks to a running engine (socket {:?} not found) — \
                     start it first, or set [flush].writer_read_active_batch_target_units \
                     in its config",
                    sock
                );
            }
            let cmd = match target_units {
                Some(units) => format!(
                    "writer-batch {units} {} {}",
                    coalesce_us.unwrap_or(0),
                    target_bytes.unwrap_or(0)
                ),
                None => "writer-batch".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::RefillWidthBias { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "refill-width-bias talks to a running engine (socket {:?} not found) — \
                     start it first, or set [storage].stripe_refill_width_bias in its config",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("refill-width-bias {s}"),
                None => "refill-width-bias".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::UringWait { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "uring-wait talks to a running engine (socket {:?} not found) — \
                     start it first, or set [chunklet].uring_coalesced_wait in its config",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("uring-wait {s}"),
                None => "uring-wait".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::MetadbParallelSeal { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "metadb-parallel-seal talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("metadb-parallel-seal {s}"),
                None => "metadb-parallel-seal".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::Lv2LanePublish { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "lv2-lane-publish talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("lv2-lane-publish {s}"),
                None => "lv2-lane-publish".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::MetadbRcAsync { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "metadb-rc-async talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("metadb-rc-async {s}"),
                None => "metadb-rc-async".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::UringSpin { state } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "uring-spin talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match state {
                Some(s) => format!("uring-spin {s}"),
                None => "uring-spin".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::UringSpinUs { us } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "uring-spin-us talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match us {
                Some(us) => format!("uring-spin-us {us}"),
                None => "uring-spin-us".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::UringWave { ops } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "uring-wave talks to a running engine (socket {:?} not found) — \
                     start it first, or set [chunklet].uring_write_chunk_ops in its config",
                    sock
                );
            }
            let cmd = match ops {
                Some(n) => format!("uring-wave {n}"),
                None => "uring-wave".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::UringWindow { sqes } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "uring-window talks to a running engine (socket {:?} not found) — \
                     start it first, or set [chunklet].uring_write_window_sqes in its config",
                    sock
                );
            }
            let cmd = match sqes {
                Some(n) => format!("uring-window {n}"),
                None => "uring-window".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::Cores {
            lv2,
            lv3,
            reserve,
            wait,
            groups,
        } => {
            // `wait` before `groups` is enforced by their positional order:
            // clap will not accept a group list with no core count.
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "cores talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match (lv2, lv3, reserve) {
                (None, None, None) => "cores".to_string(),
                (Some(a), Some(b), Some(c)) => {
                    let mut cmd = format!("cores {a} {b} {c}");
                    if let Some(w) = wait {
                        cmd.push_str(&format!(" {w}"));
                    }
                    if let Some(g) = &groups {
                        cmd.push_str(&format!(" {g}"));
                    }
                    cmd
                }
                _ => anyhow::bail!(
                    "cores takes at least the first three arguments (<lv2> <lv3> <reserve>) \
                     or none"
                ),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::R6Pipeline { stripes } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "r6-pipeline talks to a running engine (socket {:?} not found) — \
                     start it first",
                    sock
                );
            }
            let cmd = match stripes {
                Some(n) => format!("r6-pipeline {n}"),
                None => "r6-pipeline".to_string(),
            };
            for line in service::send_chunklet_command(sock, &cmd)? {
                println!("{line}");
            }
        }
        Command::Chunklet { op } => {
            let sock = &config.service.socket_path;
            if !sock.exists() {
                anyhow::bail!(
                    "chunklet online ops require a running engine (socket {:?} not found) — \
                     start the engine first; offline pool setup is `chunklet-init`",
                    sock
                );
            }
            let cmd = match &op {
                ChunkletOp::Status => "chunklet-status-json".to_string(),
                ChunkletOp::Scrub { ld_id } => format!("chunklet-scrub {ld_id}"),
                ChunkletOp::Rebuild { ld_id } => format!("chunklet-rebuild {ld_id}"),
                ChunkletOp::RecoveryPriority { priority } => match priority {
                    Some(priority) => format!("chunklet-recovery-priority {priority}"),
                    None => "chunklet-recovery-priority".to_string(),
                },
                ChunkletOp::WriteIntents { state } => match state {
                    Some(state) => format!("chunklet-write-intents {state}"),
                    None => "chunklet-write-intents".to_string(),
                },
                ChunkletOp::FindBlock { volume, lba } => format!("chunklet-find-block {volume} {lba}"),
                ChunkletOp::Find { ld_id, offset } => format!("chunklet-find {ld_id} {offset}"),
                ChunkletOp::Job { id } => match id {
                    Some(i) => format!("chunklet-job {i}"),
                    None => "chunklet-job".to_string(),
                },
                ChunkletOp::Extend { role, rows } => format!("chunklet-extend {role} {rows}"),
                ChunkletOp::Reintegrate { device } => format!("chunklet-reintegrate {device}"),
                ChunkletOp::AddDisk { device, force } => {
                    format!("chunklet-add-disk {device}{}", if *force { " force" } else { "" })
                }
                ChunkletOp::Rebalance {
                    target_skew_pct,
                    max_moves,
                } => format!("chunklet-rebalance {target_skew_pct} {max_moves}"),
                ChunkletOp::Fsck => "chunklet-fsck".to_string(),
                ChunkletOp::Drain { pd_id } => format!("chunklet-drain {pd_id}"),
                ChunkletOp::Undrain { pd_id } => format!("chunklet-undrain {pd_id}"),
                ChunkletOp::RetireFailed { pd_id } => format!("chunklet-retire-failed {pd_id}"),
                ChunkletOp::ClearFailed { pd_id } => format!("chunklet-clear-failed {pd_id}"),
            };
            let lines = service::send_chunklet_command(sock, &cmd)?;
            match &op {
                ChunkletOp::Scrub { .. }
                | ChunkletOp::Rebuild { .. }
                | ChunkletOp::Reintegrate { .. }
                | ChunkletOp::AddDisk { .. }
                | ChunkletOp::Rebalance { .. }
                | ChunkletOp::Fsck
                | ChunkletOp::Drain { .. } => {
                    // Reply is `ok <job_id>`.
                    let job_id = lines
                        .iter()
                        .find_map(|l| l.strip_prefix("ok "))
                        .unwrap_or("?");
                    println!("started job {job_id}; poll with: chunklet job {job_id}");
                }
                ChunkletOp::Extend { role, .. } => {
                    // Reply is `ok <new_capacity_bytes>`.
                    let cap = lines
                        .iter()
                        .find_map(|l| l.strip_prefix("ok "))
                        .unwrap_or("?");
                    println!("extended {role}: new LD capacity = {cap} bytes");
                }
                _ => {
                    for line in &lines {
                        println!("{line}");
                    }
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use onyx_storage::meta::backend::metadb::{
        MetaDbProbeMapping, MetaDbProbePba, MetaDbProbeReport, MetaDbProbeVolume,
    };

    #[test]
    fn log_filter_defaults_to_onyx_info_when_rust_log_is_unset() {
        let filter = log_filter_from_rust_log(None).unwrap();

        assert_eq!(filter.to_string(), "onyx_storage=info");
    }

    #[test]
    fn log_filter_does_not_reenable_onyx_info_for_global_error() {
        let filter = log_filter_from_rust_log(Some(std::ffi::OsStr::new("error"))).unwrap();

        assert_eq!(filter.to_string(), "error");
        assert!(!filter.to_string().contains("onyx_storage=info"));
    }

    #[test]
    fn log_filter_preserves_explicit_onyx_debug() {
        let filter =
            log_filter_from_rust_log(Some(std::ffi::OsStr::new("onyx_storage=debug"))).unwrap();

        assert_eq!(filter.to_string(), "onyx_storage=debug");
    }

    #[test]
    fn log_filter_rejects_invalid_directives() {
        let error =
            log_filter_from_rust_log(Some(std::ffi::OsStr::new("onyx_storage=not-a-level")))
                .unwrap_err();

        assert!(error.to_string().contains("invalid RUST_LOG filter"));
    }

    #[cfg(unix)]
    #[test]
    fn log_filter_rejects_non_utf8_rust_log() {
        use std::os::unix::ffi::OsStrExt;

        let error =
            log_filter_from_rust_log(Some(std::ffi::OsStr::from_bytes(b"onyx_storage=\xff")))
                .unwrap_err();

        assert_eq!(error.to_string(), "RUST_LOG must be valid UTF-8");
    }

    #[test]
    fn parses_metadb_probe_arguments() {
        let cli = Cli::try_parse_from([
            "onyx-storage",
            "--config",
            "/tmp/onyx.toml",
            "metadb-probe",
            "--lba",
            "123",
            "--pba",
            "456",
            "--json",
        ])
        .unwrap();

        assert_eq!(cli.config, PathBuf::from("/tmp/onyx.toml"));
        match cli.command {
            Command::MetadbProbe { lba, pba, json } => {
                assert_eq!(lba, 123);
                assert_eq!(pba, Some(456));
                assert!(json);
            }
            _ => panic!("parsed the wrong subcommand"),
        }
    }

    #[test]
    fn formats_metadb_probe_report() {
        let report = MetaDbProbeReport {
            lba: 9,
            volumes: vec![
                MetaDbProbeVolume {
                    volume_ordinal: 0,
                    mapping: None,
                },
                MetaDbProbeVolume {
                    volume_ordinal: 2,
                    mapping: Some(MetaDbProbeMapping {
                        pba: 44,
                        refcount: Some(3),
                        commit_seq: 12,
                        birth_lsn: 8,
                        compression: 1,
                        unit_compressed_size: 2048,
                        unit_original_size: 4096,
                        unit_lba_count: 1,
                        offset_in_unit: 0,
                        crc32: 0xaabb_ccdd,
                        slot_offset: 16,
                        flags: 1,
                        is_zero: false,
                    }),
                },
            ],
            explicit_pba: Some(MetaDbProbePba {
                pba: 77,
                refcount: 0,
            }),
        };

        let human = format_metadb_probe_human(&report);
        assert!(human.contains("volume 0: unmapped"));
        assert!(human.contains("volume 2:\n  pba: 44\n  refcount: 3"));
        assert!(human.contains("commit_seq: 12"));
        assert!(human.contains("birth_lsn: 8"));
        assert!(human.contains("crc32: 0xaabbccdd"));
        assert!(human.contains("explicit_pba:\n  pba: 77\n  refcount: 0"));

        let json = serde_json::to_value(&report).unwrap();
        assert_eq!(json["volumes"][1]["mapping"]["pba"], 44);
        assert_eq!(json["explicit_pba"]["refcount"], 0);
    }

    #[test]
    fn verify_report_formatters_expose_manifest_body_version() {
        let report = onyx_metadb::VerifyReport {
            manifest_body_version: Some(25),
            ..Default::default()
        };

        assert_eq!(
            format_manifest_body_version_human(&report).as_deref(),
            Some("manifest_body_version: 25")
        );
        assert_eq!(format_manifest_body_version_json(&report), "25");
    }

    #[test]
    fn verify_report_json_uses_null_without_a_manifest() {
        assert_eq!(
            format_manifest_body_version_json(&onyx_metadb::VerifyReport::default()),
            "null"
        );
    }
}
