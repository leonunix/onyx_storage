use std::path::PathBuf;

use onyx_chunklet::pool::RecoveryPriority;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::buffer::flush::{DEFAULT_PACKED_META_BATCH_LBA_LIMIT, TARGET_OPS_PER_COMMIT};
use crate::dedup::config::DedupConfig;
use crate::error::{OnyxError, OnyxResult};
use crate::gc::config::GcConfig;
use crate::types::{BLOCK_SIZE, CompressionAlgo};

/// What a mapping has room for ([`crate::meta::schema::BlockmapValue`]).
const MAX_UNIT_LBAS: usize = u8::MAX as usize;

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct OnyxConfig {
    #[serde(default)]
    pub meta: MetaConfig,
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub buffer: BufferConfig,
    #[serde(default)]
    pub ublk: UblkConfig,
    #[serde(default)]
    pub flush: FlushConfig,
    #[serde(default)]
    pub engine: EngineConfig,
    #[serde(default)]
    pub gc: GcConfig,
    #[serde(default)]
    pub dedup: DedupConfig,
    #[serde(default)]
    pub service: ServiceConfig,
    #[serde(default)]
    pub ha: HaConfig,
    #[serde(default)]
    pub threading: ThreadingConfig,
    #[serde(default)]
    pub numa: NumaConfig,
    #[serde(default)]
    pub chunklet: ChunkletConfig,
    #[serde(default)]
    pub mem: MemConfig,
    #[serde(default)]
    pub cores: CoresConfig,
}

/// CPU-core budgeting ([`crate::affinity::CoreBudget`]).
///
/// Every worker pool in this engine sizes itself from the *config topology* —
/// `buffer.shards × stages` for the flusher, `shards_per_partition` for metadb's
/// apply lanes, `nr_queues × queue_workers` for ublk — and not one of them knows
/// how many CPUs exist. Those topology knobs were each tuned for throughput or
/// latency (`buffer.shards = 16` buys −68% append p99; `meta.dedup_shards = 8`
/// buys READ p99 1199→476 ms) with no awareness that they multiply into OS
/// threads, so the two concerns got welded together: there was no way to keep a
/// sharding decision while spending fewer threads on it.
///
/// Box-measured 2026-09-15 (memory `thread_starvation_confirmed_census`): 622
/// threads, **mean RUNNABLE 117 against 44 NUMA-confined cores**, mpstat 92%
/// with most cores 94–100% busy, 187k involuntary context switches/s. Under
/// `numa.mode = "confine"` all of them share ONE mask, because
/// `numa.foreground_cores_per_node` defaults to 0 and `confine_cpu_sets` then
/// returns the same full set for both halves — so the 6 LV3 parity executors
/// carrying the 9.65× `compute` inflation get no reserved CPU at all.
///
/// This section is where a role's CPUs stop being an accident of its spawn site.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CoresConfig {
    /// Physical cores (both HT siblings) carved out of the confine engine set
    /// for the LV3 batch executors ([`crate::affinity::ThreadRole::Lv3Batch`])
    /// to own exclusively. `0` (default) keeps them in the shared background
    /// set, i.e. exactly the shipped behaviour.
    ///
    /// WHY this role first: RAID6 P/Q is the one stage whose cost is pure ALU,
    /// so preemption shows up in it undiluted. `chunklet-perf` standalone does
    /// the identical call with `compute` at 4.56 µs/stripe; under onyx the same
    /// work measured 44 µs/stripe, and the per-phase ratios tracked CPU density
    /// while the one pure-WAIT phase got *faster* (memory
    /// `chunklet_call_slowdown_is_cpu_starvation`). Cutting `ublk.io_workers`
    /// and `storage.read_pool_workers` already took this group's preemption from
    /// 205.9 to 78.0 involuntary switches/s/thread; dedicating cores is the next
    /// step at that target.
    ///
    /// ⛔⛔ MEASURED VERDICT (box 2026-09-16, 3 bracketed arms, QD256 j16d16
    /// randrw 70/30 — memory `lv3_dedicated_cores_zero_sum`): **it works and it
    /// buys nothing.** `lv3_dedicated_cores = 3` took this group's involuntary
    /// preemption 48.4 → **0.36** switches/s/thread (134×), chunklet `compute`
    /// 8.59 → 6.29 µs/stripe (−26.8%, halving the gap to the 4.56 µs standalone
    /// CPU-only control) and r6 `write` −38.9% — and total throughput went
    /// **−2.9%** against a +1.8% bracket drift, because the 6 logical CPUs come
    /// out of the other 38: total involuntary switches rose 91k → 125k and
    /// `ublk-io-worker` preemption 823 → 1116/s/thread.
    ///
    /// At 92% CPU utilisation, *moving* CPU between roles is zero-sum. That is
    /// why this defaults to 0 despite the mechanism being correct: the phase
    /// timings confirm the starvation measurement a second time, but the
    /// "un-starve the drain and throughput follows" remedy does not hold for
    /// the mixed workload. The lever that remains is reducing total demand
    /// (voluntary switches outnumber involuntary 2.5:1; `%sys` was 26%), i.e.
    /// removing stage boundaries rather than reallocating cores.
    ///
    /// ⚠ Untested at RWMIX=0, which is the only load where the LV3 drain is
    /// the binding resource — so this verdict covers the mixed workload only.
    ///
    /// ⚠⚠ **3 was the WRONG SIZE, and the reasoning that picked it was wrong
    /// too.** It came from "6 executor threads ⇒ 3 SMT2 cores ⇒ one thread per
    /// logical CPU". But thread count is not demand: this group contributes
    /// only **~1.0 mean runnable**, so 6 logical CPUs over-provisioned it ~6×
    /// and the 5 idle CPUs came straight out of groups that were short. Size a
    /// reservation from `mean runnable` — see `lv2_dedicated_cores` for the
    /// rule and the numbers. The demand-sized value here is **1** core; it has
    /// not been measured.
    ///
    /// ⚠ The carve-out comes from the half this role shares (background for
    /// LV3), and the budget refuses to leave either half empty — a value large
    /// enough to starve everything else is a startup error, not a warning.
    ///
    /// ⚠ Interaction with `chunklet.pd_write_background_workers`: chunklet's
    /// background write-execution pool takes its CPUs from this same role
    /// (`chunklet_pool::uring_pool_config` reads
    /// `role_cpu_set(ThreadRole::Lv3Batch)`), so setting both puts chunklet's
    /// `ckuring-bg-*` workers on these cores alongside the 6 executors and
    /// oversubscribes the reservation. Both default to 0, so the combination
    /// only happens deliberately — but size it as one pool if you do.
    #[serde(default)]
    pub lv3_dedicated_cores: usize,
    /// Physical cores for the LV2 commit-log sync threads
    /// ([`crate::affinity::ThreadRole::BufferSync`] — the
    /// `persistent-slot-sync-global` coordinator plus the per-shard prepare and
    /// write-lane threads). `0` (default) keeps them in the shared foreground
    /// set.
    ///
    /// ⭐ **SIZE THIS FROM `mean runnable`, NOT FROM THREAD COUNT.** Post-Phase-1
    /// census (box 2026-09-16, QD256 j16d16 randrw 70/30, 44 confined cores,
    /// memory `thread_starvation_confirmed_census`):
    ///
    /// ```text
    /// group             threads  mean runnable  involuntary sw/s/thread
    /// ublk-io-worker-        32     10.6-11.7              792-855
    /// persistent-slot        33      7.9-8.6               611-655
    /// read-pool-fg            6      3.4-3.7             1063-1170
    /// lv3-batch-exec-         6      0.87                      48
    /// ```
    ///
    /// LV2 is the **second-largest CPU consumer in the engine** and eats ~630
    /// involuntary switches/s/thread, while LV3 — which got the first
    /// reservation — consumes about one CPU's worth. 5 cores (10 logical on
    /// SMT2) covers LV2's ~8.2 with headroom.
    ///
    /// ⚠ Unlike LV3 this is deliberately NOT one-thread-per-CPU: 33 threads
    /// share the set. That is the point — they are *preempted*, not saturated
    /// (34% runnable), so the reservation buys uninterrupted turns rather than
    /// a private CPU each.
    ///
    /// ⚠ Do NOT "simplify" this by cutting `buffer.shards` or
    /// `buffer.lv2_write_lanes` instead: lane width is load-bearing for append
    /// p99 (`aaf9bd0` — 16 lanes vs 8 bought −39% `append_total` and −68%
    /// `wait_durable` p99). The thread count is deliberate; this knob is about
    /// the CPU underneath it.
    ///
    /// ⚠ BufferSync is a *foreground* role, so the cores come out of the
    /// foreground half. With `numa.foreground_cores_per_node = 0` (the default)
    /// both halves are the same full engine set, so in practice this takes from
    /// everyone — which is why pairing it with a lower
    /// `numa.reserve_cores_per_node` is worth testing: giving 1-2 cores back
    /// from the OS reserve stops the reservation being purely zero-sum.
    #[serde(default)]
    pub lv2_dedicated_cores: usize,
    /// Physical cores the **wait class** is fenced onto
    /// ([`crate::affinity::WaitClassGroup`]). `0` (default) leaves every one of
    /// those groups in the shared background set, i.e. the shipped behaviour.
    ///
    /// This is the INVERSE of the two knobs above, and the reason it exists is
    /// that both of them lost. Box census 2026-09-18, 310 threads / 44 confined
    /// cores: total demand is **70.5 mean-runnable CPUs**, so handing cores to a
    /// busy role cannot create capacity — it converts shared capacity into
    /// private *idle* capacity, which is exactly what the LV2 arm measured
    /// (preemption −66% on the beneficiary, total involuntary −13%, throughput
    /// **−2.5%**; memory `lv2_dedication_throughput_retracted`).
    ///
    /// The distribution says where the slack actually is: **176 of 310 threads
    /// (57%) ask for 19.49 CPUs between them**, at 5-8% per-thread duty, because
    /// they are sized for *concurrency* — each must be able to block without
    /// holding up the thread behind it. Scattered over all 44 CPUs they only
    /// preempt the stages that compute (`read-pool` 73% duty, `ublk-io-worker`
    /// 47%, `flusher-dedup/compress` ~41%). Fencing the four groups in
    /// [`crate::affinity::WaitClassGroup::ALL`] puts **120 threads at 7.67 mean
    /// runnable** onto 4 physical cores (8 logical, ~96% utilised) and takes
    /// them off the runqueues of the other 36.
    ///
    /// ⛔⛔ **MEASURED VERDICT (box 2026-09-18, 7 interleaved segments in one
    /// process, QD256 j16d16 randrw 70/30 — memory
    /// `wait_class_fence_raises_total_preemption`): the fence WORKS and the
    /// hypothesis is FALSIFIED.** All 120 threads confine correctly and the
    /// fenced set ran **91% utilised** — the criterion the LV2 retraction said
    /// to size by — and it still lost:
    ///
    /// ```text
    /// arm              MiB/s   involuntary/s   apply_wait us/commit
    /// B (n=3)          903.9         104,584                   1234   spread 6.12%
    /// W  4 cores       905.3         122,909  (+17.5%)         1391   (+12.7%)
    /// WA 3 cores       891.6         116,582                   1305
    /// W5 5 cores       880.0         131,294                   1268
    /// ```
    ///
    /// Throughput is flat (no arm resolves against a 6.12% bracket), but the
    /// mechanism moved **the opposite way** and it is tight — the two W
    /// segments agree on involuntary/s to 0.27%, versus a 6% spread among the
    /// B segments. Per-thread preemption ROSE on every compute-bound group:
    /// `read-pool` +27.2%, `read-pool-fg` +22.5%, `ublk-io-worker` +21.0%,
    /// `flusher-dedup` +18.2%, `flusher-compress` +18.6%, `persistent-slot`
    /// +16.6%. The fenced groups themselves mostly improved
    /// (`flusher-post-commit` −52.7%, `flusher-writer` −18.7%) except `metaio`
    /// (+43.6%, 32 threads crowded onto 8 CPUs).
    ///
    /// ⭐⭐⭐ **The rule this settles, and it is stronger than the one it
    /// replaces**: a fence does not only park the waiters, it also *takes CPUs
    /// away from the busy side*. At 68/44 = 1.55× oversubscription the 8 CPUs
    /// cost the workers more than the interference they removed — total demand
    /// (`mean runnable`) was unchanged at ~68, only its placement moved. So
    /// "size a reservation so its set is nearly fully used" is **necessary but
    /// not sufficient**: on an oversubscribed box NO static CPU partition pays,
    /// in either direction. Both directions are now measured — dedicating to a
    /// busy role (LV2/LV3) and fencing the idle ones. The remaining lever is
    /// reducing demand, not placing it.
    ///
    /// ⚠ The apply lanes did pay the predicted cost: `apply_wait` +12.7%
    /// per commit under the full fence. Judge that BEFORE host MiB/s on any
    /// future arm — a commit needs every touched shard's lane started.
    #[serde(default)]
    pub wait_class_cores: usize,
    /// Which wait-class groups `wait_class_cores` applies to: a comma list of
    /// `metadb-apply`, `metaio`, `flusher-writer`, `flusher-post-commit`, or
    /// `all` (the default). Ignored when `wait_class_cores = 0`.
    ///
    /// Settable per-arm over the `cores` IPC command, because the groups differ
    /// in risk rather than in kind and the subset that pays is an empirical
    /// question — not one worth a restart per answer.
    #[serde(default)]
    pub wait_class_groups: String,
}

impl Default for CoresConfig {
    fn default() -> Self {
        Self {
            lv3_dedicated_cores: 0,
            lv2_dedicated_cores: 0,
            wait_class_cores: 0,
            wait_class_groups: String::new(),
        }
    }
}

/// Hot-path memory scheduling ([`crate::mem`]).
///
/// Onyx's steady state recycles a few buffer shapes between a fixed set of
/// threads thousands of times per second, and routing that through the general
/// allocator cost more than the work it wrapped: box-measured 2026-08-17, the LV3
/// flush writer spent **21.1 ms of every 59.66 ms `io` leg** on per-buffer
/// allocation plus a redundant `fill(0)`. The slab arena replaces that with a
/// pre-faulted, grow-only, size-classed slot pool.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MemConfig {
    /// Serve LV3 writer buffers from a per-lane slab arena. `false` restores the
    /// previous heap + thread-local-pool path — that is the A/B baseline arm, and
    /// it needs no rebuild.
    #[serde(default = "default_true")]
    pub arena_enabled: bool,
    /// Resident ceiling per lane, bytes. `0` keeps the compiled default (64 MiB).
    ///
    /// Arenas grow on demand and never shrink, so this is a ceiling, not a
    /// reservation: a warm writer lane measured a 7.2 MiB working set. Past the
    /// ceiling a take falls back to the heap and bumps `mem_arena.overflow`, so
    /// a too-small value costs throughput, never correctness.
    #[serde(default)]
    pub arena_max_bytes_per_lane: usize,
    /// Largest arena-served request, in 4 KiB blocks. `0` keeps the compiled
    /// default (64 = 256 KiB), which covers a full stripe and the largest
    /// possible compressed unit (`flush.coalesce_max_raw_bytes`). Anything larger
    /// goes to the heap.
    #[serde(default)]
    pub arena_max_class_blocks: usize,
    /// `MADV_HUGEPAGE` on arena regions. Default off: THP can introduce
    /// allocation stalls that would be charged to whatever else is being
    /// measured, so it has to be its own arm.
    #[serde(default)]
    pub arena_hugepage: bool,
}

impl Default for MemConfig {
    fn default() -> Self {
        Self {
            arena_enabled: true,
            arena_max_bytes_per_lane: 0,
            arena_max_class_blocks: 0,
            arena_hugepage: false,
        }
    }
}

/// NUMA awareness mode (docs/numa-aware-design.md §3.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum NumaMode {
    /// Legacy behaviour: `[threading]` governs affinity, memory placement is
    /// the OS default (use external numactl if desired).
    #[default]
    Off,
    /// Single-node confinement implemented in-engine: every role binds to
    /// `home_node` (minus reserved cores, ublk queue threads included) and
    /// the process memory policy prefers `home_node`, with Tier B caches
    /// allowed to spill per `cold_cache_policy`. Replaces the
    /// "numactl --cpunodebind --membind + threading.enabled=false" recipe.
    Confine,
    /// Dual-socket pod partition mode. Parsing is accepted so
    /// configs can be staged, but startup refuses until implemented.
    Partition,
}

/// Tier B (capacity cache) placement policy under `mode = "confine"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ColdCachePolicy {
    /// Budget-driven: keep Tier B on the home node when the memory plan
    /// fits, otherwise let it spill across nodes.
    #[default]
    Auto,
    Home,
    Interleave,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct NumaConfig {
    #[serde(default)]
    pub mode: NumaMode,
    /// Node hosting the control-plane singletons; the confinement target in
    /// `confine` mode.
    #[serde(default)]
    pub home_node: usize,
    /// Nodes participating in `partition` mode. Empty = all detected nodes.
    #[serde(default)]
    pub data_nodes: Vec<usize>,
    /// Physical cores (both HT siblings) left out of every engine CPU set,
    /// per node, for the OS / IRQs / interactive shells. The highest-numbered
    /// cores are reserved; capped so at least one core remains.
    #[serde(default = "default_numa_reserve_cores")]
    pub reserve_cores_per_node: usize,
    /// Physical cores carved out of the confine engine set for foreground
    /// ublk and LV2 sync threads. Zero preserves the shared-set behaviour.
    #[serde(default)]
    pub foreground_cores_per_node: usize,
    #[serde(default)]
    pub cold_cache_policy: ColdCachePolicy,
    /// Permit startup even when the memory plan does not fit the home node
    /// (the kernel will pick what spills — see design §3.5 for why that is
    /// normally refused).
    #[serde(default)]
    pub allow_overcommit: bool,
}

fn default_numa_reserve_cores() -> usize {
    2
}

impl Default for NumaConfig {
    fn default() -> Self {
        Self {
            mode: NumaMode::Off,
            home_node: 0,
            data_nodes: Vec::new(),
            reserve_cores_per_node: default_numa_reserve_cores(),
            foreground_cores_per_node: 0,
            cold_cache_policy: ColdCachePolicy::Auto,
            allow_overcommit: false,
        }
    }
}

/// What the engine can do given the current configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfiguredMode {
    /// Nothing configured — only IPC socket, no engine at all.
    Bare,
    /// Metadata store available but storage devices missing — metadata-only operations.
    Standby,
    /// Everything configured — full IO.
    Active,
}

impl std::fmt::Display for ConfiguredMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfiguredMode::Bare => write!(f, "bare"),
            ConfiguredMode::Standby => write!(f, "standby"),
            ConfiguredMode::Active => write!(f, "active"),
        }
    }
}

impl OnyxConfig {
    /// Detect what mode the engine should operate in, based on which
    /// paths are configured and actually exist on disk.
    pub fn detect_mode(&self) -> ConfiguredMode {
        let meta_ok = self
            .meta
            .path()
            .map(|p| !p.as_os_str().is_empty())
            .unwrap_or(false);
        if !meta_ok {
            return ConfiguredMode::Bare;
        }

        // Chunklet provides BOTH LV3 (data) and LV2 (buffer) from its pool, so
        // when it is enabled with a PD list the engine is fully configured —
        // storage.data_device / buffer.device are intentionally absent.
        if self.chunklet.enabled && !self.chunklet.devices.is_empty() {
            return ConfiguredMode::Active;
        }

        // Check data + buffer devices
        let data_ok = self
            .storage
            .data_device
            .as_ref()
            .map(|p| !p.as_os_str().is_empty() && p.exists())
            .unwrap_or(false);
        let buffer_ok = self
            .buffer
            .device
            .as_ref()
            .map(|p| !p.as_os_str().is_empty() && p.exists())
            .unwrap_or(false);

        if data_ok && buffer_ok {
            ConfiguredMode::Active
        } else {
            ConfiguredMode::Standby
        }
    }

    pub fn load(path: &std::path::Path) -> OnyxResult<Self> {
        let content = std::fs::read_to_string(path).map_err(|e| {
            OnyxError::Config(format!("failed to read config file {:?}: {}", path, e))
        })?;
        let config: Self = toml::from_str(&content)
            .map_err(|e| OnyxError::Config(format!("failed to parse config: {}", e)))?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> OnyxResult<()> {
        if !(0.0..=365.0).contains(&self.chunklet.scrub_lap_days) {
            return Err(OnyxError::Config(format!(
                "chunklet.scrub_lap_days is {}, has to be from 0 (off) to 365",
                self.chunklet.scrub_lap_days
            )));
        }
        let unit_lbas = (self.flush.coalesce_max_raw_bytes / BLOCK_SIZE as usize)
            .min(self.flush.coalesce_max_lbas as usize);
        if unit_lbas > MAX_UNIT_LBAS {
            return Err(OnyxError::Config(format!(
                "flush.coalesce_max_raw_bytes and flush.coalesce_max_lbas allow {unit_lbas} LBAs \
                 per compression unit; metadb has room for {MAX_UNIT_LBAS}"
            )));
        }
        // Above 1, nothing would be collected when space gets short.
        for (name, ratio) in [
            ("dead_ratio_threshold", self.gc.dead_ratio_threshold),
            ("compactor_resident_threshold", self.gc.compactor_resident_threshold),
        ] {
            if !(0.0..=1.0).contains(&ratio) {
                return Err(OnyxError::Config(format!("gc.{name} is {ratio}, not from 0 to 1")));
            }
        }
        self.chunklet.validate_write_scheduler()
    }
}

/// Buffer-as-sole-journal Phase B / C selector. See
/// `MetaConfig::journal_mode` for the full contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MetadbJournalMode {
    /// Legacy: WAL is the authoritative metadata journal. Default.
    Wal,
    /// Phase B observability: WAL still authoritative, but checkpoint
    /// commits also persist `manifest.last_processed_buffer_seq` so a
    /// parallel buffer-replay can be diffed against the WAL state.
    Shadow,
    /// Phase C cutover: commit_ops skips the WAL submit; LV2 buffer +
    /// lifecycle-log are the only journals.
    Buffer,
}

// MetadbJournalMode helper methods removed post-Phase D: metadb has no
// WAL anymore, and the metadb backend force-overrides this enum to
// `Buffer` regardless of what the TOML file says. The enum is kept only
// so old configuration files continue to parse.

/// Which physical store backs metadb.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum MetaBackendKind {
    /// Host-filesystem directory at `meta.path` (default; the `pages.onyx_meta`
    /// flat file + a `lifecycle_log/` segment dir + `onyx-volume-catalog.bin`).
    #[default]
    File,
    /// A chunklet meta LogicalDisk (RAID10). Requires `[chunklet].enabled` +
    /// `meta_ld_id`; `meta.path` is ignored for persistence. Removes the
    /// single-disk metadata SPOF.
    Chunklet,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MetaConfig {
    /// Path to metadata directory (on LV1 / XFS). Holds blockmap, refcount,
    /// dedup index, volume metadata. None = bare mode (no metadata store).
    /// Ignored for persistence when `backend = "chunklet"` (kept as a label).
    #[serde(default)]
    pub path: Option<PathBuf>,
    /// Physical store backing metadb: `"file"` (default) or `"chunklet"` (meta
    /// LD). See [`MetaBackendKind`].
    #[serde(default)]
    pub backend: MetaBackendKind,
    /// Shared block cache size in MB. One LRU cache is created at startup and
    /// shared across the metadata indexes (blockmap + refcount + dedup_index).
    /// Index + filter blocks are accounted against this cache
    /// (`cache_index_and_filter_blocks=true`), so this is the authoritative
    /// upper bound on metadb read-side memory. Scale roughly proportional to
    /// working set; on a 256 GiB host, 16–32 GiB is a reasonable starting
    /// point.
    #[serde(default = "default_block_cache_mb")]
    pub block_cache_mb: usize,
    /// Total memtable memory budget in MB across all CFs. Enforced via
    /// metadb's `WriteBufferManager`; when this is exceeded, writes stall
    /// (`allow_stall=true`) rather than blow up RSS. Default 0 = auto = half
    /// of `block_cache_mb`. Override when you want a different write-buffer
    /// vs read-cache ratio (e.g. write-heavy: raise; read-heavy: lower).
    #[serde(default)]
    pub memtable_budget_mb: usize,
    /// Per-`Db` upper bound on bytes used to pin L2P index pages in metadb's
    /// page cache. Pinned pages live outside the LRU and never compete with
    /// leaf capacity, so random L2P gets never miss on inner nodes. Index
    /// pages are ~1/256 of leaf bytes, so 1 GiB covers on the order of
    /// hundreds of GiB of leaf data. Default 1024 = 1 GiB; raise on
    /// large-memory deployments. Set to 0 to disable.
    #[serde(default = "default_index_pin_mb")]
    pub index_pin_mb: usize,
    /// Bloom-filter budget for metadb's dedup LSM SSTs. Higher values
    /// reduce false positives on all-miss foreground dedup lookups at the
    /// cost of more metadata pages. Large-memory NVMe deployments should
    /// prefer 16-20 bits/entry; the default is 10 bits/entry.
    #[serde(default = "default_lsm_bloom_bits_per_entry")]
    pub lsm_bloom_bits_per_entry: u32,
    /// Minimum interval between background metadb checkpoints, in
    /// milliseconds. Metadb WAL fsync makes user writes durable; full
    /// checkpoints are for WAL pruning and recovery-time control, so they
    /// should not run at buffer-ring watermark cadence.
    #[serde(default = "default_metadb_checkpoint_interval_ms")]
    pub checkpoint_interval_ms: u64,
    /// Trigger a metadb checkpoint early when the physical LV2 ring occupancy
    /// reaches this percentage. The ring is the durable write journal in
    /// buffer mode, so this lets deployments use it as the cheap aggregation
    /// window while retaining headroom for a checkpoint to finish before
    /// write throttling starts. Set to 0 to disable the ring trigger; a ring that
    /// is nearly full of applied writes starts a checkpoint all the same.
    #[serde(default)]
    pub checkpoint_ring_fill_pct: u8,
    /// How long metadb's WAL writer waits for new sibling committers before
    /// fsyncing a partial group-commit batch. The writer still drains already
    /// queued commits first, so this should stay tiny on low-latency NVMe.
    #[serde(default = "default_metadb_group_commit_timeout_us")]
    pub group_commit_timeout_us: u64,
    /// Async-WAL group-commit window: how long the writer holds the
    /// batch open before acking when every submit in the batch has
    /// `synchronous=false`. Metadb default is 1000 µs (amortises fsync
    /// cost). With `wal_async_commits_enabled=true` plus
    /// `commit_deferred_outcomes_enabled=true` (both default on),
    /// fsync runs only at the BFG-sync barrier, so the window is pure
    /// per-submit latency. 2026-05-27 instrumentation pinned this as
    /// the dominant chunk of `wal_submit_us`.
    #[serde(default = "default_metadb_wal_async_group_commit_window_us")]
    pub wal_async_group_commit_window_us: u64,
    /// Buffer-as-sole-journal Phase B / C selector. `"wal"` (default)
    /// keeps the legacy hot-path WAL submit + fsync_all_lanes barrier.
    /// `"buffer"` skips the WAL submit, treating the LV2 buffer as the
    /// single intent log: metadb mutations live in memory until a
    /// checkpoint persists them, and onyx replays buffer entries with
    /// `seq > manifest.last_processed_buffer_seq` on open.
    ///
    /// `"shadow"` (Phase B observability) keeps the WAL authoritative
    /// but additionally maintains `manifest.last_processed_buffer_seq`
    /// on every checkpoint so a parallel buffer-replay can be compared
    /// against the WAL-derived state. No commit-path latency cost; the
    /// only added work is one extra atomic load + manifest field write
    /// per checkpoint.
    ///
    /// See `.claude/plans/ethereal-exploring-pretzel.md` for the
    /// migration plan.
    #[serde(default = "default_metadb_journal_mode")]
    pub journal_mode: MetadbJournalMode,
    /// Trigger an early metadb checkpoint when the in-memory dirty
    /// work (L2P dirty pages + RC pending deltas) exceeds this
    /// count, instead of waiting only for the periodic checkpoint
    /// interval. Caps single-flush sample size, smoothing the
    /// otherwise-bursty NVMe IO + apply_gate hold pattern.
    ///
    /// 2026-05-15 nvme-box sweep: 100k is the sweet spot on the
    /// configured profile (READ +2.7 %, p99 -16 %,
    /// buffer_volatile_payload 12.3 GB → 0.59 GB = -95 %).
    /// 500k / 2M trailed the parallel-rc-drain baseline. Set to 0
    /// to disable the early trigger and preserve the prior
    /// periodic-only behaviour.
    #[serde(default = "default_metadb_flush_dirty_pages_threshold")]
    pub flush_dirty_pages_threshold: u64,
    /// Background streaming-writeback target: when total dirty L2P
    /// pages exceeds this value the writeback worker actively seals
    /// and writes pages outside `apply_gate.write()`. Below the
    /// target the worker idles. Pairs with
    /// `flush_dirty_pages_threshold` as the target/trigger duality
    /// (writeback drains the steady backlog; the threshold remains
    /// the apply-gate-holding fallback). 0 disables the gate (worker
    /// runs whenever per-shard `min_dirty_pages` is met). Only takes
    /// effect when `l2p_writeback_enabled = true`.
    #[serde(default = "default_metadb_flush_dirty_pages_target")]
    pub flush_dirty_pages_target: u64,
    /// Cap on background-priority ops in flight at metadb's centralised
    /// IoSubmitter. Sync-priority ops (commit-path writes / fsync) always
    /// admit up to SQ capacity; background ops (L2P streaming writeback)
    /// wait in a deferred queue once `inflight_bg` reaches this cap.
    /// Keeps writeback from displacing commits from the SQ — required
    /// for `l2p_writeback_enabled=true` to not regress commit p99.
    /// 0 disables the cap.
    #[serde(default = "default_metadb_io_submitter_bg_inflight_cap")]
    pub io_submitter_bg_inflight_cap: u64,
    /// Per-flush budget on the sum of `(dirty_l2p_pages +
    /// pending_rc_deltas)` the sample phase will process. When the
    /// running total crosses this cap during shard selection,
    /// remaining shards stay unselected and their roots /
    /// `last_flushed_lsn` carry over to the next flush. Combined
    /// with the metadb-side round-robin cursor, partial sampling
    /// keeps a single flush short enough to interleave with commit
    /// apply. `manifest.checkpoint_lsn` becomes
    /// `min(per-shard last_flushed_lsn)` so WAL prune / recovery
    /// remain correct even when most flushes are partial.
    /// Set to 0 to disable partial sampling and force every flush
    /// to sample every shard.
    #[serde(default = "default_metadb_flush_select_budget")]
    pub flush_select_budget: u64,
    /// Move `page_store.deferred_free` draining off the
    /// `flush_with_gate` critical path into a background worker.
    /// 2026-05-15 nvme-box: reclaim was ~35 % of `flush_total_max`
    /// (23 s of 67 s); detaching it lets the single-outstanding
    /// dispatcher fire the next flush as soon as the manifest
    /// commits. Disable to fall back to inline reclaim (debug / A/B).
    #[serde(default = "default_metadb_async_reclaim_enabled")]
    pub async_reclaim_enabled: bool,
    /// Pages reclaimed per worker cycle. Caps single-cycle NVMe
    /// burst (zero-write + punch_hole) while amortising per-page
    /// overhead. Default 65 536 pages = 256 MiB.
    #[serde(default = "default_metadb_async_reclaim_max_pages_per_cycle")]
    pub async_reclaim_max_pages_per_cycle: u64,
    /// Worker idle parking time in milliseconds. Flush
    /// notifications cut this short via a condvar, so this only
    /// matters on quiet systems. Default 50 ms.
    #[serde(default = "default_metadb_async_reclaim_idle_interval_ms")]
    pub async_reclaim_idle_interval_ms: u64,
    /// Run metadb's background Lineage GC driver — the **only** trigger
    /// that surfaces dead LV3 PBAs (`FreePbas`) so onyx can free them.
    /// Without it dead-list chains grow without bound and no reclaim ever
    /// happens (`gc_lineage_freed_blocks` stays 0). Defaults ON; disable
    /// only for A/B or debugging. (metadb's own `Config::new` defaults
    /// this OFF — onyx overrides it here.)
    #[serde(default = "default_metadb_lineage_gc_enabled")]
    pub lineage_gc_enabled: bool,
    /// Idle park (ms) between Lineage GC wakes once nothing more can
    /// advance. Default 1000 ms.
    #[serde(default = "default_metadb_lineage_gc_interval_ms")]
    pub lineage_gc_interval_ms: u64,
    /// Per-wake budget: GC cycles (each advances ≤1 dead-list segment per
    /// volume) driven before parking. Bounds `apply_gate.write()` pressure
    /// on the commit path while letting a backlog drain. Default 256.
    #[serde(default = "default_metadb_lineage_gc_max_cycles_per_wake")]
    pub lineage_gc_max_cycles_per_wake: usize,
    /// Lineage GC head-advance: DROP `rc > 0` (dedup-membership) dead-list
    /// records and advance the head past them, surfacing only the `rc == 0`
    /// exclusive records — instead of bailing the whole segment on the first
    /// `rc > 0`. This is the reclaim-lag fix: under sustained dedup overwrite
    /// the old whole-segment bail left every rc==0 exclusive PBA stranded
    /// behind a dedup-shared sibling, so `gc_lineage_freed_blocks` stayed ~0
    /// and a 320 GiB volume grew to multiples of its logical size.
    ///
    /// Safe for onyx because onyx never promotes a clone, so every `rc > 0` PBA
    /// is a dedup target whose reclaim is owned by the dedup orphan-reclaim path
    /// — dropping the redundant dead-list record cannot leak. (With
    /// `rc_authoritative_reclaim` there are no dead-list records at all.)
    /// Defaults ON. **Must be OFF once onyx promotes clones**: a PBA shared by a
    /// promotion has no dedup entry and would then leak. metadb standalone
    /// defaults this OFF.
    #[serde(default = "default_metadb_lineage_gc_drop_dedup_shared")]
    pub lineage_gc_drop_dedup_shared: bool,
    /// Experimental NVMe mode: ordinary flusher metadata commits bypass the
    /// metadb WAL and rely on LV2's durable write log until the next metadb
    /// checkpoint. Leave off unless the buffer device has enough headroom to
    /// retain flushed entries until checkpoint durability advances.
    #[serde(default)]
    pub unlogged_flush_commits: bool,
    /// Optional separate WAL directory for the metadata store.
    pub wal_dir: Option<PathBuf>,
    /// Number of metadb dedup LSM shards. Must be a power of two in
    /// `[1, 64]`. Recorded in the metadb manifest at create time;
    /// changing this value on an existing database will be rejected
    /// at open with a "recreate the database" error. Default 8 matches
    /// the 2026-05 NVMe phase-4 perf result: it removes the single dedup
    /// apply-lane ceiling without the unstable N=4 balance point.
    #[serde(default = "default_metadb_dedup_shards")]
    pub dedup_shards: u32,
    /// Number of metadb L2P / refcount partition shards. Recorded in
    /// the manifest at create time. Default 16 matches metadb's own
    /// default; raise on hosts where per-shard apply-lane queue_wait
    /// has become the bottleneck (a doubled shard count halves the
    /// per-shard task arrival rate at the cost of more metadb apply
    /// threads + per-shard memory). Changing this value on an existing
    /// database is rejected at open.
    #[serde(default = "default_metadb_shards_per_partition")]
    pub shards_per_partition: u32,
    /// Number of buckets in metadb's cuckoo dedup index. Each data page
    /// holds 64 slots; choose enough buckets that the unique-hash working
    /// set stays well below the physical slot count. Recorded at create time.
    #[serde(default = "default_metadb_dedup_cuckoo_buckets")]
    pub dedup_cuckoo_buckets: u64,
    /// Entries in metadb's in-memory dedup L1 hot cache.
    #[serde(default = "default_metadb_dedup_l1_cache_entries")]
    pub dedup_l1_cache_entries: usize,
    /// Threads in the `metaio-*` page-write pool that serves every concurrent
    /// L2P/RC caller on a chunklet meta LD (`backend = "chunklet"`).
    /// `0` keeps the compiled default (8).
    ///
    /// ⚠ This is how many MiB of a checkpoint are on their way to the disks at
    /// once: each worker writes one ticket of up to 1 MiB. Too many, and the
    /// user's LV2 writes wait behind them in the disks' queues; too few, and
    /// the checkpoint, which alone releases LV2 ring space, takes too long.
    /// Box 2026-12-25, with pages in runs of 256 KiB spread over all disks
    /// (fixed 150 MiB/s of writes, p99 / longest checkpoint of a wide pure
    /// write): 4 → 0.9 ms / 10.9 s, 8 → 1.0 ms / 5.8 s, 16 → 1.3 ms / 3.5 s.
    #[serde(default)]
    pub page_write_workers: usize,
    /// Enable metadb's background refcount drainer. Default **on**
    /// (Tier 1.A, `/root/.claude/plans/ticklish-sparking-barto.md`):
    /// the drainer absorbs `RcShard.delta_active` into a sealed-page
    /// overlay outside `apply_gate.write()`, shrinking sample-phase
    /// `rc_drain` from seconds to sub-100 ms. Flip back to `false` to
    /// recover the priority-1 path for bisection.
    #[serde(default = "default_refcount_drainer_enabled")]
    pub refcount_drainer_enabled: bool,
    #[serde(default = "default_refcount_drainer_interval_ms")]
    pub refcount_drainer_interval_ms: u64,
    #[serde(default = "default_refcount_drainer_threshold_entries")]
    pub refcount_drainer_threshold_entries: usize,
    #[serde(default = "default_refcount_drainer_max_entries_per_cycle")]
    pub refcount_drainer_max_entries_per_cycle: usize,
    #[serde(default = "default_refcount_drainer_alloc_run_size")]
    pub refcount_drainer_alloc_run_size: usize,
    #[serde(default = "default_refcount_drainer_backpressure_pages")]
    pub refcount_drainer_backpressure_pages: usize,

    /// IGNORED (kept so existing configs still parse). metadb now always
    /// stages dedup-index mutations per BFG and drains them in the BFG's
    /// checkpoint, atomically with its refcount deltas — the background
    /// drainer and its `dedup_drainer_*` knobs are gone.
    #[serde(default = "default_dedup_drainer_enabled")]
    pub dedup_drainer_enabled: bool,
    #[serde(default = "default_dedup_drainer_interval_ms")]
    pub dedup_drainer_interval_ms: u64,
    #[serde(default = "default_dedup_drainer_threshold_entries")]
    pub dedup_drainer_threshold_entries: usize,
    #[serde(default = "default_dedup_drainer_max_entries_per_cycle")]
    pub dedup_drainer_max_entries_per_cycle: usize,
    #[serde(default = "default_dedup_drainer_backpressure_entries")]
    pub dedup_drainer_backpressure_entries: usize,

    /// Enable metadb's L2P streaming writeback worker. When `true`, a
    /// background thread continuously seals dirty L2P pages and writes
    /// them through the centralised `IoSubmitter` outside
    /// `apply_gate.write()`. The next `Db::flush()` then samples a
    /// small dirty set so its gate-hold time stays in the
    /// low-millisecond range under sustained mixed write load.
    /// Production-on by default for Onyx; tests and bisects can flip
    /// to `false` to recover the pre-writeback checkpoint shape.
    #[serde(default = "default_l2p_writeback_enabled")]
    pub l2p_writeback_enabled: bool,

    /// Microseconds the writeback worker parks between idle cycles.
    /// Active cycles run back-to-back without sleeping; this only
    /// applies when every shard is below
    /// `l2p_writeback_min_dirty_pages`.
    #[serde(default = "default_l2p_writeback_idle_sleep_us")]
    pub l2p_writeback_idle_sleep_us: u64,

    /// Minimum per-shard dirty page count to trigger a writeback cycle.
    /// Smaller values keep dirty backlog tighter at the cost of more
    /// install-lock acquisitions.
    #[serde(default = "default_l2p_writeback_min_dirty_pages")]
    pub l2p_writeback_min_dirty_pages: usize,

    /// Hard cap on pages written by a single writeback cycle per
    /// shard. Caps install-lock hold time (commits on the same shard
    /// queue on this lock for the duration of `install_writeback`).
    #[serde(default = "default_l2p_writeback_max_pages_per_cycle")]
    pub l2p_writeback_max_pages_per_cycle: usize,

    /// Enable the B2 in-memory L2P buffer + periodic compaction path.
    /// When `false` (default), commits mutate the paged radix tree
    /// in-line. When `true`, commits insert into the per-shard buffer
    /// and a background compactor folds them into the tree. See
    /// `metadb/src/db/l2p_buffer.rs`.
    #[serde(default = "default_l2p_buffer_enabled")]
    pub l2p_buffer_enabled: bool,

    /// Global L2P mutation budget per Open BFG. The crossing batch is admitted
    /// and closes that generation to later commits until it rolls, bounding
    /// submitted work by `limit + max_single_batch - 1`. The checkpoint timer
    /// remains a low-rate fallback. Attempted mutations are counted
    /// conservatively; the trigger is suspended while snapshots are live,
    /// whose lifecycle uses its own forced checkpoint boundaries.
    #[serde(default = "default_l2p_buffer_soft_entries")]
    pub l2p_buffer_soft_entries: usize,

    /// Reserved compatibility setting for a future per-shard hard trigger.
    /// It is currently parsed and forwarded but not enforced; use
    /// `l2p_buffer_soft_entries` for the active global BFG admission bound.
    #[serde(default = "default_l2p_buffer_hard_entries")]
    pub l2p_buffer_hard_entries: usize,

    /// Pipeline-mode hard ceiling on admitted-but-not-yet-folded L2P entries
    /// across all active BFG generations (forwarded to metadb
    /// `l2p_buffer_total_hard_entries`). Bounds RAM/WAL when
    /// `bfg_admission_pipeline_enabled` decouples admission from the fold.
    #[serde(default = "default_l2p_buffer_total_hard_entries")]
    pub l2p_buffer_total_hard_entries: usize,

    /// Maximum wall time the compactor may wait between cycles when
    /// the entry-count triggers do not fire.
    #[serde(default = "default_l2p_buffer_max_interval_ms")]
    pub l2p_buffer_max_interval_ms: u64,

    /// Enable the direct L2P apply fast path.
    /// When `true` and every target L2P shard runs in `use_buffer`
    /// mode (requires `l2p_buffer_enabled = true`), L2P-only commits
    /// apply on the caller thread instead of enqueuing closures onto
    /// per-shard apply-lane workers. Falls back to the lane path
    /// automatically for commits that don't match the eligibility
    /// check. See `metadb/src/config.rs::commit_direct_apply_enabled`.
    #[serde(default = "default_commit_direct_apply_enabled")]
    pub commit_direct_apply_enabled: bool,

    /// Enable deferred commit outcomes on the onyx side. When `true`,
    /// the commit_worker calls metadb's
    /// `Db::commit_ops_deferred` and the returned outcomes are
    /// delivered at the next BFG sync boundary rather than
    /// synchronously on the commit thread.
    /// This config also requires the metadb-side flag
    /// `commit_deferred_outcomes_enabled = true`; with either flag
    /// off the call resolves to the existing synchronous path.
    /// This lets each per-volume commit worker pipeline multiple
    /// metadata commits instead of waiting for each one inline.
    #[serde(default = "default_commit_deferred_outcomes_enabled")]
    pub commit_deferred_outcomes_enabled: bool,

    /// Enable the BFG background workers in metadb. When `true`,
    /// metadb spawns the `BfgQuiesceThread` + `BfgSyncThread`: the
    /// open BFG rolls on a timer and a
    /// background sync drains only the frozen syncing slot per cycle,
    /// so buffer-ring reclaim (`release_below`) runs continuously
    /// instead of being gated behind one giant inline checkpoint.
    /// Requires `l2p_buffer_enabled = true` (buffer mode).
    #[serde(default = "default_bfg_threads_enabled")]
    pub bfg_threads_enabled: bool,

    /// Decouple BFG commit admission from L2P fold completion (forwarded to
    /// metadb `bfg_admission_pipeline_enabled`). The quiesce worker rolls the
    /// next generation without blocking on the prior fold, so a soft-limit
    /// crossing during a fold no longer parks commits for the fold's duration.
    /// Requires `bfg_threads_enabled` + `l2p_buffer_enabled`. Default off.
    #[serde(default = "default_bfg_admission_pipeline_enabled")]
    pub bfg_admission_pipeline_enabled: bool,

    /// Stream threads-on refcount checkpoint page writeback in bounded chunks.
    /// Disable only for a controlled A/B against the legacy one-shot path;
    /// commit queues, BFG cadence, and shard selection remain unchanged.
    #[serde(default = "default_rc_checkpoint_streaming_enabled")]
    pub rc_checkpoint_streaming_enabled: bool,

    /// Encode candidate RC delta-run pages during checkpoint sampling and
    /// discard them after exporting size/CPU metrics. This never changes
    /// durable metadata and is intended only for controlled L3 measurements.
    #[serde(default = "default_rc_delta_run_shadow_enabled")]
    pub rc_delta_run_shadow_enabled: bool,

    /// L3: make delta-run segments the DURABLE refcount representation between
    /// condenses — the streaming BFG checkpoint appends a compact segment
    /// instead of rewriting scattered base pages, and the base array is
    /// condensed only every [`Self::rc_condense_interval_cycles`] cycles.
    /// Requires `rc_checkpoint_streaming_enabled` + `bfg_threads_enabled`.
    /// Default off (byte/behaviour-identical to the eager fold when off). ⚠ Do
    /// not enable across restarts on the box until the metadb soak gate passes.
    #[serde(default = "default_rc_delta_run_persist_enabled")]
    pub rc_delta_run_persist_enabled: bool,

    /// Condense interval K: fold a shard's accumulated segments back into the
    /// base array once it has appended this many since the last condense. Only
    /// consulted when [`Self::rc_delta_run_persist_enabled`] is on. Default 8.
    #[serde(default = "default_rc_condense_interval_cycles")]
    pub rc_condense_interval_cycles: u64,

    /// Global cap on unique PBAs across every shard's segment overlay; a shard
    /// force-condenses when its slice is exceeded. Only consulted when
    /// [`Self::rc_delta_run_persist_enabled`] is on. Default 4_000_000.
    #[serde(default = "default_rc_segment_overlay_max_entries")]
    pub rc_segment_overlay_max_entries: usize,

    /// Fan the per-BFG L2P syncing-slot drain out across shards instead of
    /// folding them serially on the single `metadb-bfg-sync` thread (which
    /// was the drain bottleneck capping single-volume write throughput).
    /// Default off because the historical implementation regressed on
    /// nvme-box; enable only for a current A/B.
    #[serde(default = "default_parallel_l2p_drain_enabled")]
    pub parallel_l2p_drain_enabled: bool,

    /// Maximum concurrently executing L2P shard folds when parallel drain is
    /// enabled. `0` preserves the legacy unbounded fan-out; positive values are
    /// a hard cap. Set this explicitly for production A/B runs.
    ///
    /// This cap sits on the LV2 ring's critical path: the ring is released only
    /// by a metadb checkpoint and this fold is ~48% of a checkpoint's wall time.
    /// See `default_parallel_l2p_drain_workers` for the measured scaling.
    #[serde(default = "default_parallel_l2p_drain_workers")]
    pub parallel_l2p_drain_workers: usize,

    /// Bound on buffered entries the BFG syncing-slot drain folds per
    /// `tree.write()` hold. The one-shot fold parked every commit worker
    /// (`apply_l2p_remap` takes the same write lock) and dedup/read
    /// lookup (read lock) on the shard for the fold's full multi-second
    /// duration. `0` = legacy unbounded hold (A/B fallback). Default 4096.
    #[serde(default = "default_l2p_drain_chunk_entries")]
    pub l2p_drain_chunk_entries: usize,

    /// Overlap the next frozen BFG's serial L2P fold with current checkpoint
    /// page IO. This is a cross-stage pipeline, not the disproven per-shard
    /// parallel drain. Snapshot/clone lifecycles automatically fall back to
    /// strict serial checkpoint boundaries.
    #[serde(default = "default_l2p_checkpoint_pipeline_enabled")]
    pub l2p_checkpoint_pipeline_enabled: bool,

    /// Make PBA refcount authoritative for ALL live L2P references so GC
    /// reclaim is a pure `rc==0` check and the full-volume `referenced_extents`
    /// reverify scan (which stalled the BFG fold/checkpoint → multi-second
    /// commit spikes) is eliminated. Default `false`. ⚠ Requires a FRESH
    /// metadb — turning this on against an existing store is refused at open
    /// (existing `rc==0` exclusive PBAs would be mass-premature-freed).
    #[serde(default = "default_rc_authoritative_reclaim")]
    pub rc_authoritative_reclaim: bool,

    /// Recycle metadb's 4 KiB `Page` buffers through its process-wide pool
    /// instead of the heap. A 4 KiB heap buffer is a jemalloc slab of its own,
    /// so every page alloc/free was an extent operation and every freed page a
    /// dirty extent to purge (`madvise` + a TLB-shootdown broadcast); the
    /// checkpoint thread spent 22.4 % of its CPU in the allocator on exactly
    /// that. Default on; also flippable live with `metadb-page-pool on|off`.
    #[serde(default = "default_true")]
    pub page_pool_enabled: bool,
    /// Cap on the free buffers the pool's global stack keeps, in bytes (past it
    /// a release goes back to the heap). `0` = an eighth of `block_cache_mb`
    /// (metadb's page cache budget) with a 1 GiB floor — 4 GiB on the box's
    /// 32 GiB cache. The cap has to cover the page-lifecycle swing between a
    /// checkpoint's seal and the release of what it replaces, which measured
    /// 3.26 GiB peak under ring pressure; a 1 GiB cap missed and overflowed
    /// at once there. The pool never pre-allocates, so the cap bounds memory;
    /// it is not a reservation.
    #[serde(default)]
    pub page_pool_max_free_bytes: u64,
}

impl MetaConfig {
    pub fn path(&self) -> Option<&PathBuf> {
        self.path.as_ref()
    }

    /// Resolved memtable budget in bytes. `memtable_budget_mb = 0` → half of
    /// `block_cache_mb`, clamped to at least 64 MiB so a tiny config doesn't
    /// starve memtables entirely.
    pub fn memtable_budget_bytes(&self) -> usize {
        let explicit = self.memtable_budget_mb.saturating_mul(1024 * 1024);
        if explicit > 0 {
            return explicit.max(64 * 1024 * 1024);
        }
        let cache_bytes = self.block_cache_mb.saturating_mul(1024 * 1024);
        (cache_bytes / 2).max(64 * 1024 * 1024)
    }

    /// Resolved block cache capacity in bytes, with a minimum floor so an
    /// empty/zero config still yields a usable cache.
    pub fn block_cache_bytes(&self) -> usize {
        self.block_cache_mb
            .saturating_mul(1024 * 1024)
            .max(8 * 1024 * 1024)
    }

    /// Resolved index-pin budget in bytes. `index_pin_mb = 0` disables
    /// pinning and lets index pages compete with leaves for LRU space.
    pub fn index_pin_bytes(&self) -> usize {
        self.index_pin_mb.saturating_mul(1024 * 1024)
    }

    pub fn checkpoint_interval(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.checkpoint_interval_ms.max(1))
    }

    pub fn group_commit_timeout_us(&self) -> u64 {
        self.group_commit_timeout_us.max(1)
    }

    pub fn wal_async_group_commit_window_us(&self) -> u64 {
        self.wal_async_group_commit_window_us
    }

    pub fn lsm_bloom_bits_per_entry(&self) -> u32 {
        self.lsm_bloom_bits_per_entry.clamp(1, 32)
    }
}

impl Default for MetaConfig {
    fn default() -> Self {
        Self {
            path: None,
            backend: MetaBackendKind::File,
            block_cache_mb: default_block_cache_mb(),
            memtable_budget_mb: 0,
            index_pin_mb: default_index_pin_mb(),
            lsm_bloom_bits_per_entry: default_lsm_bloom_bits_per_entry(),
            checkpoint_interval_ms: default_metadb_checkpoint_interval_ms(),
            checkpoint_ring_fill_pct: 0,
            group_commit_timeout_us: default_metadb_group_commit_timeout_us(),
            wal_async_group_commit_window_us: default_metadb_wal_async_group_commit_window_us(),
            journal_mode: default_metadb_journal_mode(),
            flush_dirty_pages_threshold: default_metadb_flush_dirty_pages_threshold(),
            flush_dirty_pages_target: default_metadb_flush_dirty_pages_target(),
            io_submitter_bg_inflight_cap: default_metadb_io_submitter_bg_inflight_cap(),
            flush_select_budget: default_metadb_flush_select_budget(),
            async_reclaim_enabled: default_metadb_async_reclaim_enabled(),
            async_reclaim_max_pages_per_cycle: default_metadb_async_reclaim_max_pages_per_cycle(),
            async_reclaim_idle_interval_ms: default_metadb_async_reclaim_idle_interval_ms(),
            lineage_gc_enabled: default_metadb_lineage_gc_enabled(),
            lineage_gc_interval_ms: default_metadb_lineage_gc_interval_ms(),
            lineage_gc_max_cycles_per_wake: default_metadb_lineage_gc_max_cycles_per_wake(),
            lineage_gc_drop_dedup_shared: default_metadb_lineage_gc_drop_dedup_shared(),
            unlogged_flush_commits: false,
            wal_dir: None,
            dedup_shards: default_metadb_dedup_shards(),
            shards_per_partition: default_metadb_shards_per_partition(),
            dedup_cuckoo_buckets: default_metadb_dedup_cuckoo_buckets(),
            dedup_l1_cache_entries: default_metadb_dedup_l1_cache_entries(),
            page_write_workers: 0,
            refcount_drainer_enabled: default_refcount_drainer_enabled(),
            refcount_drainer_interval_ms: default_refcount_drainer_interval_ms(),
            refcount_drainer_threshold_entries: default_refcount_drainer_threshold_entries(),
            refcount_drainer_max_entries_per_cycle: default_refcount_drainer_max_entries_per_cycle(
            ),
            refcount_drainer_alloc_run_size: default_refcount_drainer_alloc_run_size(),
            refcount_drainer_backpressure_pages: default_refcount_drainer_backpressure_pages(),
            dedup_drainer_enabled: default_dedup_drainer_enabled(),
            dedup_drainer_interval_ms: default_dedup_drainer_interval_ms(),
            dedup_drainer_threshold_entries: default_dedup_drainer_threshold_entries(),
            dedup_drainer_max_entries_per_cycle: default_dedup_drainer_max_entries_per_cycle(),
            dedup_drainer_backpressure_entries: default_dedup_drainer_backpressure_entries(),
            l2p_writeback_enabled: default_l2p_writeback_enabled(),
            l2p_writeback_idle_sleep_us: default_l2p_writeback_idle_sleep_us(),
            l2p_writeback_min_dirty_pages: default_l2p_writeback_min_dirty_pages(),
            l2p_writeback_max_pages_per_cycle: default_l2p_writeback_max_pages_per_cycle(),
            l2p_buffer_enabled: default_l2p_buffer_enabled(),
            l2p_buffer_soft_entries: default_l2p_buffer_soft_entries(),
            l2p_buffer_hard_entries: default_l2p_buffer_hard_entries(),
            l2p_buffer_total_hard_entries: default_l2p_buffer_total_hard_entries(),
            l2p_buffer_max_interval_ms: default_l2p_buffer_max_interval_ms(),
            commit_direct_apply_enabled: default_commit_direct_apply_enabled(),
            commit_deferred_outcomes_enabled: default_commit_deferred_outcomes_enabled(),
            bfg_threads_enabled: default_bfg_threads_enabled(),
            bfg_admission_pipeline_enabled: default_bfg_admission_pipeline_enabled(),
            rc_checkpoint_streaming_enabled: default_rc_checkpoint_streaming_enabled(),
            rc_delta_run_shadow_enabled: default_rc_delta_run_shadow_enabled(),
            rc_delta_run_persist_enabled: default_rc_delta_run_persist_enabled(),
            rc_condense_interval_cycles: default_rc_condense_interval_cycles(),
            rc_segment_overlay_max_entries: default_rc_segment_overlay_max_entries(),
            parallel_l2p_drain_enabled: default_parallel_l2p_drain_enabled(),
            parallel_l2p_drain_workers: default_parallel_l2p_drain_workers(),
            l2p_drain_chunk_entries: default_l2p_drain_chunk_entries(),
            l2p_checkpoint_pipeline_enabled: default_l2p_checkpoint_pipeline_enabled(),
            rc_authoritative_reclaim: default_rc_authoritative_reclaim(),
            page_pool_enabled: true,
            page_pool_max_free_bytes: 0,
        }
    }
}

fn default_metadb_dedup_shards() -> u32 {
    8
}

fn default_metadb_shards_per_partition() -> u32 {
    16
}

fn default_metadb_dedup_cuckoo_buckets() -> u64 {
    1_000_000
}

fn default_metadb_dedup_l1_cache_entries() -> usize {
    256_000
}
fn default_refcount_drainer_enabled() -> bool {
    true
}
fn default_refcount_drainer_interval_ms() -> u64 {
    50
}
fn default_refcount_drainer_threshold_entries() -> usize {
    4_096
}
fn default_refcount_drainer_max_entries_per_cycle() -> usize {
    65_536
}
fn default_refcount_drainer_alloc_run_size() -> usize {
    64
}
fn default_refcount_drainer_backpressure_pages() -> usize {
    8_192
}
fn default_dedup_drainer_enabled() -> bool {
    // Default-off behind a flag (see field doc); flip on after soak.
    false
}
fn default_dedup_drainer_interval_ms() -> u64 {
    50
}
fn default_dedup_drainer_threshold_entries() -> usize {
    4_096
}
fn default_dedup_drainer_max_entries_per_cycle() -> usize {
    65_536
}
fn default_dedup_drainer_backpressure_entries() -> usize {
    16_384
}
fn default_l2p_writeback_enabled() -> bool {
    // Default off. The streaming writeback worker correctly shrinks
    // the checkpoint sample dirty set (validated: 558k → 1.3k pages,
    // gate-hold 728 → 45 ms), but its writes share the metadb page
    // store's `IoSubmitter` queue (SQ=1024) with commit-apply's own
    // RC-delta and dirty-page writes. Under sustained writeback the
    // submitter saturates, raising commit-apply latency and net
    // costing more foreground IOPS than the sample-hold reduction
    // saves on this `j8 d4` mixed workload. Once the submitter has a
    // dedicated writeback channel (or adaptive backpressure that
    // yields to commits), flip back to `true`.
    false
}
fn default_l2p_writeback_idle_sleep_us() -> u64 {
    500
}
fn default_l2p_writeback_min_dirty_pages() -> usize {
    64
}
fn default_l2p_writeback_max_pages_per_cycle() -> usize {
    512
}
fn default_l2p_buffer_enabled() -> bool {
    // Default off until every production profile is ready for buffered L2P
    // commits. Enabling this makes commits write the per-shard buffer first;
    // the compactor folds entries into the tree later.
    false
}
fn default_l2p_buffer_soft_entries() -> usize {
    // This is a global per-BFG admission budget, not the old per-shard
    // compactor wake threshold. The nvme-box A/B validated 4 M mutations;
    // retaining the historical 64 K default causes checkpoint storms in any
    // profile that enables buffered L2P without an explicit override.
    4_000_000
}
fn default_l2p_buffer_hard_entries() -> usize {
    512_000
}
fn default_l2p_buffer_total_hard_entries() -> usize {
    // 12 M entries ~= +0.9 GB worst-case RAM over the 4 M soft budget; caps
    // pipeline-mode outstanding work when the fold falls behind.
    12_000_000
}
fn default_l2p_buffer_max_interval_ms() -> u64 {
    30_000
}
fn default_commit_direct_apply_enabled() -> bool {
    // metadb defaults to true; safe fallback to lane path when the
    // commit isn't eligible (touches dedup, guarded remap, lifecycle).
    // Engages only when `l2p_buffer_enabled` is also set, since every
    // target shard must have `use_buffer = true`.
    true
}
fn default_commit_deferred_outcomes_enabled() -> bool {
    // Production default. Paired with the onyx
    // `commit_worker_deferred_outcomes` default so both sides engage
    // together.
    true
}
fn default_bfg_threads_enabled() -> bool {
    // Default ON: the BFG quiesce/sync workers keep metadata draining in
    // the background, which keeps buffer reclaim moving during sustained
    // write load. Only engages when `l2p_buffer_enabled = true`.
    true
}
fn default_bfg_admission_pipeline_enabled() -> bool {
    // Default OFF: the legacy at-most-one-Quiescing blocking promote is the
    // validated path. Flip on (with bfg_threads + l2p_buffer) to decouple
    // commit admission from L2P fold completion.
    false
}
fn default_rc_checkpoint_streaming_enabled() -> bool {
    true
}
fn default_rc_delta_run_shadow_enabled() -> bool {
    false
}
fn default_rc_delta_run_persist_enabled() -> bool {
    false
}
fn default_rc_condense_interval_cycles() -> u64 {
    8
}
fn default_rc_segment_overlay_max_entries() -> usize {
    4_000_000
}
fn default_parallel_l2p_drain_enabled() -> bool {
    // The bounded worker pool and per-shard NUMA binding remove the old
    // spawn-per-cycle affinity regression. Aged A/B/A' validation retained
    // foreground performance while substantially reducing L2P fold time.
    true
}
fn default_parallel_l2p_drain_workers() -> usize {
    // 8, raised from 4 on 2026-08-26. LV2 ring bytes are released only when a
    // metadb checkpoint lands, and the checkpoint's biggest phase is this fold:
    // box-measured 16 shard folds per checkpoint at ~520 ms each, 3315 ms of CPU
    // squeezed into 843 ms of wall = achieved concurrency 3.93 of the old cap 4
    // (98% — hard-binding, on a 96-core box where every other stage was under
    // 20% duty).
    //
    // A/B `tools/l2p_fold_workers_ab.sh`, bracketed arms 4/8/4: concurrency
    // 3.91 -> 7.69, fold wall -38%, flush wall -18%, and the checkpoint's
    // request->release latency -22% at BOTH p50 (4565 -> 3311 ms) and p99-ish
    // p95 (8616 -> 6528 ms). The RC apply this cap was originally sized to
    // protect did not regress (`fold_lock_wait` 16.0 -> 4.7 ms/checkpoint).
    //
    // ⚠ This buys TAIL LATENCY ONLY. Host throughput and `append_total` moved
    // monotonically with arm ORDER, not with the knob, so the foreground effect
    // is indistinguishable from this box's drift. It is worth having because
    // those multi-second ring stalls are what produce the append's multi-second
    // p99, not because it makes anything faster on average.
    //
    // Not higher: per-shard fold time rose 524 -> 624 ms (+19%) at 8-wide, so
    // the fan-out is already paying for contention (page_store refill / memory
    // bandwidth) and 16 would scale sub-linearly. Zero remains available for an
    // explicit legacy unbounded-fan-out A/B.
    8
}
fn default_l2p_drain_chunk_entries() -> usize {
    // Bounded fold lock-holds default-ON (semantics-preserving: same lock,
    // same op order, same publish-before-clear point). 0 restores the
    // one-shot hold for A/B. Root-caused 2026-06-12: the unbounded hold
    // parked all commit workers + dedup lookups for multi-second folds.
    4096
}
fn default_l2p_checkpoint_pipeline_enabled() -> bool {
    // Default ON. The serial successor-fold checkpoint worker is a box-measured
    // FREE WIN on the aged/sustained-drain wall: median drain +136% (92->218
    // MB/s), hard-stall seconds 42%->22%, write p999 4731ms->261ms (18x). It is
    // a pure runtime worker toggle (no on-disk format gate, no fresh-pool
    // requirement). See memory write_drain_22mbps_lv2_durability_roundtrip.
    true
}
fn default_rc_authoritative_reclaim() -> bool {
    // Default OFF. Turning it on eliminates the reclaim
    // reverify scan + the commit-latency spike, but requires a FRESH metadb
    // (refused at open against an existing store). See memory
    // commit_spike_rc_authoritative_reclaim.
    false
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum IoBackend {
    /// Classic pread/pwrite + fsync via libc.
    Syscall,
    /// io_uring batched submission (Linux only). Default backend.
    Uring,
}

impl Default for IoBackend {
    fn default() -> Self {
        // Set `[storage] io_backend = "syscall"` to fall back to pread/pwrite.
        IoBackend::Uring
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StorageConfig {
    /// Path to data device (LV3). None = standby mode (no IO).
    #[serde(default)]
    pub data_device: Option<PathBuf>,
    /// Block size in bytes (default 4096)
    #[serde(default = "default_block_size")]
    pub block_size: u32,
    /// Enable hugepage memory allocation
    #[serde(default)]
    pub use_hugepages: bool,
    /// Default compression algorithm for new volumes
    #[serde(default = "default_compression")]
    pub default_compression: CompressionAlgo,
    /// IO backend for LV3 + buffer commit log + heartbeat (default syscall).
    #[serde(default)]
    pub io_backend: IoBackend,
    /// io_uring submission-queue depth per ring (default 128).
    #[serde(default = "default_uring_sq_entries")]
    pub uring_sq_entries: u32,
    /// Number of LV3 read-pool worker threads (default 4). Each owns its own
    /// io_uring ring; reads are sharded across workers by hash(PBA). 0 = disable
    /// the pool and execute reads inline on the caller thread.
    #[serde(default = "default_read_pool_workers")]
    pub read_pool_workers: usize,
    /// Give each flusher writer shard its own io_uring ring for LV3 writes
    /// (default true). Removes the engine-wide serialization where all writers
    /// contend on one shared `Mutex<IoUring>` held across `submit_and_wait`.
    /// Set false to reproduce the legacy single-shared-ring behavior (A/B
    /// baseline). No effect on the syscall backend.
    #[serde(default = "default_lv3_per_shard_write_rings")]
    pub lv3_per_shard_write_rings: bool,
    /// LV3 cross-lane aggregation window, microseconds. Writer lanes block
    /// synchronously until their aggregated batch completes, so this delay is on
    /// the drain path. `0` keeps the compiled default (2000 us). 2026-07-25
    /// nvme-box: the aggregator emitted 259 batches/s of ~300 KiB — 13x short of
    /// `lv3_batch_target_bytes` — so every batch left on this timeout while the
    /// six executors ran at 3.3 % utilisation.
    #[serde(default)]
    pub lv3_batch_coalesce_us: u64,
    /// Byte target that ends an LV3 aggregation window early. `0` keeps the
    /// compiled default (4 MiB = two RAID6 full stripes).
    ///
    /// ⭐ This also cuts the writer's request into chunks (one `submit_many` call
    /// sends every chunk before waiting on any), so it doubles as the device
    /// CONCURRENCY knob: a 4 MiB lane batch at a 1 MiB target arrives as four
    /// independent requests that each hit the target on their own and dispatch to
    /// four executors, while the writer's batch — and therefore the metadb commit
    /// size — is untouched. Before 2026-09-14 the chunk split used the compiled
    /// constant while dispatch used this knob, so values below 4 MiB had no
    /// reachable effect and were never A/B'd.
    ///
    /// Judge it on `lv3_batch` requests/batch and `flush_delta.py`'s `device
    /// concurrency` (0.85 measured at 250 MB/s), then check `chunklet_submit_*`
    /// sqes/byte did not rise and metadb commits/s did not.
    #[serde(default)]
    pub lv3_batch_target_bytes: usize,
    /// Number of LV3 batch executor threads (each owns one chunklet io_uring).
    /// `0` keeps the compiled default (6).
    ///
    /// Sweep this together with `lv3_batch_coalesce_us`: shortening the window
    /// raised batch frequency 5x on nvme-box, at which point `exec_queue` --
    /// a producer waiting for a free executor -- became the largest non-device
    /// term in its blocked time (1006-1934 us per request vs 347-1016 us at the
    /// 2 ms default). Either knob alone is capped by the other.
    #[serde(default)]
    pub lv3_batch_executors: usize,
    /// Skip the coalesce window whenever an executor is idle, so a batch is only
    /// grown while the device is already saturated.
    ///
    /// ⛔ DEFAULT OFF — box-measured 2026-08-14 as a **net regression** in the
    /// healthy regime, and the reason is instructive. It does exactly what it
    /// says: dispatch reason went TIMEOUT 92.2% -> idle_dispatch 100%, the window
    /// went 1.43 ms -> 0.00 ms per request, producer wait 10.47 -> 0.65 ms, LV3
    /// device concurrency 0.97 -> 1.35 calls. But the window was also, by
    /// accident, the thing that let a writer lane ACCUMULATE a work quantum: with
    /// it gone the writer cycles 5x faster and carries 5x less, so chunklet saw
    /// 68.4 -> 2.4 stripes per call, its adjacency merge collapsed 2.93x -> 1.05x,
    /// and total device time ROSE 268 -> 444 s for less data. metadb commits went
    /// 583 -> 2949/s and `meta_commit` went 14.3% -> 53.0% of the writer. End to
    /// end: fio 1007 -> 771 MiB/s aggregate.
    ///
    /// Kept as a knob because the defect it targets is real (five of six
    /// executors permanently idle) and it is the right shape for a drain-BOUND
    /// pool; it just must not be paired with a demand-driven quantum. Judge it on
    /// `lv3_batch.idle_dispatches`, `chunklet_r6_batch.ops/call`, and
    /// `flush_writer_ns.meta_commit` — never on latency alone.
    #[serde(default)]
    pub lv3_batch_idle_dispatch: bool,
    /// Smallest batch `lv3_batch_idle_dispatch` may release early, in bytes.
    /// `0` derives it as HALF of `lv3_batch_target_bytes` — "half a full device
    /// call is enough to go now when a device slot is free". It is deliberately
    /// not the target itself: the chunk split cuts at "adding the next write
    /// would exceed the target", so chunks land just under it and a floor of
    /// exactly the target can never be reached.
    ///
    /// This is the floor the 2026-08-14 `idle_dispatch` arm lacked. Without it
    /// the aggregator releases whatever it holds the instant an executor frees
    /// up — which buys concurrency but hands the device a fragment and, through
    /// the writer's `try_recv`-empty drain loop, shrinks the producer's next
    /// batch to match. With it, early dispatch can only ever convert an
    /// already-full call from "wait for a second lane" into "go now", so
    /// concurrency rises and the work quantum does not fall.
    #[serde(default)]
    pub lv3_batch_min_dispatch_bytes: usize,
    /// RAID-aware full-stripe writes (roadmap ③). When true, the flush writer
    /// allocates + zero-pads each LV3 passthrough write to a whole RAID stripe
    /// (`full_stripe_bytes` from the chunklet LD geometry) so a RAID5/6 backend
    /// takes its zero-RMW full-stripe path instead of read-modify-write parity.
    /// Default false (legacy unaligned writes). Only affects a parity chunklet
    /// backend; non-parity backends report a 1-block stripe and no-op. Pair with
    /// `flush.coalesce_max_raw_bytes` tuned to a stripe multiple to keep pad
    /// waste low. Flag exists for A/B baselining + instant rollback.
    #[serde(default = "default_raid_full_stripe_writes")]
    pub raid_full_stripe_writes: bool,
    /// Pack each RAID stripe from units of the same volume with adjacent LBAs
    /// ("lifetime affinity") instead of purely by block count.
    ///
    /// The stripe reserve only regains a 24 KiB window when *every* block in it
    /// is free at the same time, and a window is never re-folded while one live
    /// block pins it. Size-only bin-packing mixes six unrelated LBAs into one
    /// stripe, so their overwrite times are independent and the window stays
    /// part-pinned indefinitely — that is what drives `stripe_capable` down
    /// monotonically on an aged pool and pushes the writer onto the general
    /// pool. Co-locating same-volume neighbours makes a whole stripe far more
    /// likely to die at once and return to the reserve without any defrag IO.
    ///
    /// Affinity alone can cost space: it hands a subset back to the size-first
    /// packer, and a packer with fewer options can pack worse (measured
    /// counterexample: `[8,2,2,2,6,5,6,4,4,3,1,8,1]`, pad 6 vs 0). So both plans
    /// are computed and affinity is kept only when its stripe padding ties or
    /// beats size-only — the knob can never trade space for co-location.
    /// Default false for A/B baselining and instant rollback.
    #[serde(default)]
    pub stripe_group_lifetime_affinity: bool,
    /// Shard the PBA allocator's free space AND its retired set into this many
    /// address regions, each with its own lock. `0` (default) = compiled default
    /// (2048). `1` = one global lock per structure, i.e. exactly the pre-region
    /// behaviour, kept as the rollback path.
    ///
    /// **On by default since 2026-08-01**, on two nvme-box reads of the same aged
    /// 256 GiB volume (QD256 j16d16, 480 s window deltas, `free_lock.<site>` /
    /// `retired_lock.<site>` in `status`):
    ///
    /// - the single free lock was **68.4% busy with 98% of all holding coming from
    ///   GC retire/reclaim**, and **98.8% of the flush writer's whole allocation
    ///   time was WAIT** while its own holding was 1.9%. Sharding makes no hold
    ///   shorter — it decouples GC's holding from the writer's acquisition:
    ///   `writer_refill` wait **22936 → 136 µs/acq**, `aligned` **871 → 2.13
    ///   µs/op**, writer `alloc` **21.0% → 0.2%** of its time.
    /// - the retired set was a second global mutex behind it (**49.1% busy at
    ///   17567 acq/s**), which sharding on the same layout removed:
    ///   `retire_batch`'s summed region hold **1588 → 153 s** and its wait share
    ///   **87.3% → 2.2%**, `writer_refill wait_max` **1359 → 1.33 ms**.
    ///
    /// ⚠ THROUGHPUT IS FLAT (253.4 → 252.2 MB/s) and always was: the writer spends
    /// 85% in `io`, of which 99.7% is `submit.io` and only 5.7% the real device
    /// write, so the queue lives downstream in LV3 aggregation. What this buys is
    /// ~3 cores of blocked cleanup-thread time and the removal of 1.4-1.65 s tail
    /// events that did reach the writer. Do not expect (or gate on) bandwidth.
    ///
    /// The one deliberate semantic change: aligned allocation becomes first-fit
    /// WITHIN a lane's active region rather than globally. Every other path still
    /// walks regions in ascending address order, which is identical to global
    /// first-fit, and the metadb L2P leaf codec only needs PBAs of one leaf to
    /// stay near each other (leaf ⊂ zone ⊂ lane ⊂ region).
    #[serde(default = "default_allocator_regions")]
    pub allocator_regions: usize,
    /// Prefer stripe-reserve runs at least this many whole stripes long when
    /// refilling a flush lane's aligned extent cache. `0` = off (the pre-2026-08-02
    /// behaviour, kept as the rollback path).
    ///
    /// **Why this knob exists.** The aligned refill asks the reserve for
    /// `first_fit(one stripe)`, and at a one-stripe floor first-fit-by-address
    /// degenerates into "take the lowest-address run", which on an aged pool is a
    /// window pinned by a single live block. The 2026-08-01 box read: **43.9 runs
    /// per refill at 6.15 blocks/run** — i.e. 64 isolated 24 KiB windows in the
    /// lane cache, so the writer's consecutive stripes land at unrelated PBAs,
    /// chunklet's per-PD adjacency merge collapses to **1.02x**, and one flusher
    /// batch becomes **563 separate 4 KiB device writes** (78% of the RAID6 call,
    /// 84.6% of `submit.io`). Meanwhile `largest_run = 76800` (a whole region) sat
    /// unused at higher addresses. See `submit_io_is_a_563_way_4k_fanout`.
    ///
    /// The floor only *filters* which runs qualify — a qualifying run is still
    /// drained up to the refill block budget, so one hit typically parks a single
    /// multi-thousand-block run in the lane cache and every subsequent carve is
    /// strictly adjacent to the last. That is what chunklet needs: the merge is
    /// computed across ops by device offset, so contiguous PBAs alone raise it —
    /// no change to the write path.
    ///
    /// A miss falls straight back to the one-stripe floor (byte-identical to the
    /// legacy path), so this can never turn a servable request into `ENOSPC`; it
    /// only changes which free run is picked first. 8 stripes is the width that
    /// makes the merge ~8x; wider is not worse (the take is budget-bound either
    /// way) but needs more of the reserve intact to hit.
    #[serde(default = "default_stripe_refill_run_stripes")]
    pub stripe_refill_run_stripes: u32,
    /// Refill a flush lane's aligned extent cache from the region's **widest**
    /// stripe-reserve runs instead of its lowest-address ones. `false` = the
    /// shipped first-fit-by-address refill, byte for byte.
    ///
    /// This is the supply half of design D1 (`flush.stripe_run_max_stripes`). The
    /// consumer can only bundle as many consecutive stripes as the lane cache holds
    /// contiguously, and address-argmin on an aged pool means "the low-address
    /// window one live block has pinned" — box-measured **13 blocks per run (2.1
    /// stripes)** while `largest_run` was 4506 blocks at higher addresses. The width
    /// floor above filters candidates and then gives up when nothing qualifies;
    /// this reorders them, so it degrades to "the widest of whatever is left"
    /// instead of to the legacy pick.
    ///
    /// ⚠ Two known costs, both to be read off the box A/B rather than assumed:
    /// consuming the widest material first is a one-time budget on an aged pool
    /// (watch `allocator_contiguity largest_run` decay), and widest-first is a
    /// *best-fit* selection — safe here only because it stays inside ONE region, so
    /// a metadb L2P leaf's PBA span is region-bounded (~200 MiB at 2048 regions)
    /// rather than global, which is what made the historical global best-fit
    /// corrupt the leaf codec.
    ///
    /// ⛔ **Box 2026-08-20: no signal, because there was nothing to select.** Two
    /// interleaved arms moved `blocks_per_run` 12.1 → 11.2-11.9, i.e. not at all:
    /// the aged pool's whole `largest_run` was 1494 blocks (249 stripes) and its
    /// reserve runs were ~2 stripes each, so "prefer the widest run in this region"
    /// had no wider run to prefer. The arms did come out marginally best on the
    /// write leg (19.56-20.33 ms vs 20.32-21.84), but inside the noise band. This
    /// knob is a SELECTOR, and a selector cannot manufacture contiguity — see
    /// `stripe_run_max_stripes` for the arithmetic that closes the whole axis.
    #[serde(default)]
    pub stripe_refill_width_bias: bool,
    /// Lane-affine region walks: every region walk a flush lane makes starts at
    /// the lane's own slice of regions (`lane * regions / lanes`) and wraps,
    /// instead of every lane walking up from region 0 (`false`).
    ///
    /// Box 2026-10-05 (aged pool, QD256 randrw 70/30): only aligned refills
    /// kept lanes apart, so every lane's unaligned blocks interleaved in the
    /// same low regions and concurrent LV3 batches met in one 4 MiB group of
    /// chunklet's outer range lock — ~62 of 101 ms per LV3 call waiting, all
    /// `same_group` in `chunklet_lock_contention`. Judge on that census first,
    /// then LV3 ms/call, then write latency and the drain. Runtime-settable
    /// over IPC (`lane-affine-regions on|off`).
    ///
    /// On by default since 2026-12-24: on a pool with 3.6 TiB free in single
    /// blocks, three interleaved rounds wrote 757 instead of 464 MB/s, reads
    /// likewise, and an LV3 write took 13.5 instead of 29 ms.
    #[serde(default = "default_lane_affine_regions")]
    pub lane_affine_regions: bool,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            data_device: None,
            block_size: default_block_size(),
            use_hugepages: false,
            default_compression: default_compression(),
            io_backend: IoBackend::default(),
            uring_sq_entries: default_uring_sq_entries(),
            read_pool_workers: default_read_pool_workers(),
            lv3_per_shard_write_rings: default_lv3_per_shard_write_rings(),
            lv3_batch_coalesce_us: 0,
            lv3_batch_target_bytes: 0,
            lv3_batch_executors: 0,
            lv3_batch_idle_dispatch: false,
            lv3_batch_min_dispatch_bytes: 0,
            raid_full_stripe_writes: default_raid_full_stripe_writes(),
            stripe_group_lifetime_affinity: false,
            allocator_regions: default_allocator_regions(),
            stripe_refill_run_stripes: default_stripe_refill_run_stripes(),
            stripe_refill_width_bias: false,
            lane_affine_regions: default_lane_affine_regions(),
        }
    }
}

/// `0` = off. Default off pending the nvme-box A/B — see
/// [`StorageConfig::stripe_refill_run_stripes`] for what it does and why.
fn default_stripe_refill_run_stripes() -> u32 {
    0
}

/// `0` = the allocator's compiled region target (2048). See
/// [`StorageConfig::allocator_regions`] for the box evidence behind turning this
/// on by default; `1` is the single-lock rollback.
fn default_allocator_regions() -> usize {
    0
}

/// See [`StorageConfig::lane_affine_regions`].
fn default_lane_affine_regions() -> bool {
    true
}

fn default_uring_sq_entries() -> u32 {
    128
}

fn default_lv3_per_shard_write_rings() -> bool {
    true
}

fn default_raid_full_stripe_writes() -> bool {
    false
}

fn default_read_pool_workers() -> usize {
    4
}

/// See [`ChunkletConfig::uring_write_window_sqes`].
fn default_uring_write_window_sqes() -> usize {
    64
}
/// On since 2026-08-02 — see [`ChunkletConfig::uring_writev_coalesce`] for the
/// box acceptance; `false` is the rollback.
fn default_uring_writev_coalesce() -> bool {
    true
}

/// chunklet RAID backend wiring (roadmap ③ RAID-aware / Phase 8 integration).
/// When `enabled`, LV3 (and later LV2 / metadb) sit on chunklet `LogicalDisk`s
/// carved from one Pool over `devices`, replacing the single-device paths.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChunkletConfig {
    /// Master switch. `false` (default) keeps the legacy single-device paths.
    #[serde(default)]
    pub enabled: bool,
    /// Raw PD block devices forming the pool (count ≥ the widest LD set size).
    #[serde(default)]
    pub devices: Vec<PathBuf>,
    /// Cross-PD IO backend inside chunklet: `uring` (default) or `sync`.
    #[serde(default)]
    pub io_backend: ChunkletIoBackend,
    /// Wait for a whole chunklet write batch in ONE `io_uring_enter` instead of
    /// waking once per completion. A logical flush write fans out to hundreds of
    /// per-strip writes whose NVMe completions arrive staggered, so the legacy
    /// per-CQE wake costs one syscall + wakeup round-trip each (box-measured:
    /// ~16 us per 4 KiB strip, submit = 75.6% of chunklet write time). Only the
    /// no-observer drain path changes; streaming/scheduler observers keep their
    /// per-arrival wake. Default off pending the box A/B.
    #[serde(default)]
    pub uring_coalesced_wait: bool,
    /// Healthy reads on parity LDs (LV3 is onyx's only one) skip chunklet's
    /// outer range lock and take it only when a segment needs a reconstruct
    /// (`onyx_chunklet::pool::set_unlocked_healthy_reads`).
    ///
    /// The range lock is keyed per 4 KiB strip and grouped 1024 to a bucket, and
    /// an LV3 batch write holds its buckets for the whole call. On an aged,
    /// fragmented pool a batch writes FREE blocks interleaved with live ones, so
    /// a foreground read of a live block waited out the whole batch: box
    /// 2026-10-05, 384 waits/s on the ublk io workers at a 14.6 ms mean, 5.6 of
    /// 32 workers. Onyx reads only committed PBAs and the allocator never hands a
    /// live PBA to a writer, so no read overlaps a concurrent write's bytes.
    ///
    /// Default on. Box, QD256 randrw 70/30, 6 interleaved 120 s segments in one
    /// process (runtime switch `lv3-unlocked-reads`): mean read latency on/off
    /// 1652/2649, 1589/2416, 1193/2536 us, MiB/s 1056/966, 1039/973, 995/929,
    /// write MiB/s +7.7 %, ctx-switches -24 %; reads waiting on the range lock
    /// 10.4-12.0 s/s -> under 2 ms/s, zero fallbacks.
    #[serde(default = "default_true")]
    pub unlocked_healthy_reads: bool,
    /// LV3's two key lock tables (chunklet's outer range table and the inner
    /// stripe table) use EXACT range locks instead of hashed, grouped buckets
    /// (`onyx_chunklet::Pool::set_exact_key_locks`): two LV3 batches exclude
    /// each other only when they share a stripe, not a 1024-stripe lock group.
    ///
    /// Box 2026-10-05 (aged pool, QD256 randrw 70/30, ring 71-100 %): ~62 of
    /// 101 ms per LV3 batch call waited in the outer table, 3.45-3.86 thread
    /// equivalents, every wait on a SAME-GROUP holder (`chunklet_lock_contention`
    /// census): neighbouring blocks of different writers, not the same blocks.
    /// Applied at pool open from `lv3_ld_id`; runtime switch `lv3-exact-locks`
    /// (quiesces LV3 for the instant of the switch).
    ///
    /// Default on, for the time that a disk is missing. Healthy reads take no range lock,
    /// but one that needs a lost strip does, and with groups it waits for whole write
    /// batches of its neighbours. Box 2026-12-24, rebuild of a pulled disk next to 450
    /// MiB/s of user IO, 2 pairs: 200 ms windows with a read over 40 ms 135/146 -> 7/4 at
    /// priority high and 16/31 -> 4/8 at medium, read max 330/409 -> 59/64 ms at high; the
    /// writes and the rebuild were as fast.
    /// On a healthy pool there is no difference: QD256 randrw 70/30, 240 s each after 60 s,
    /// off/on/on/off: 2283, 2431, 2529, 2552 MiB/s, read p99 3.3, 3.2, 3.1, 3.1 ms, write
    /// p99 26, 22, 19, 17 ms, the same CPU per MiB. (It was off before: a run of 2026-10-06
    /// showed +16 % CPU and a reclaim that fell behind, on a box whose power cap held the
    /// CPUs at 1.07 GHz.)
    #[serde(default = "default_true")]
    pub lv3_exact_locks: bool,
    /// What a rebuild leaves to the user IO, after a disk failed: `low`, `medium` (default) or
    /// `high`. It runs at full speed while there is no user IO, and for data that one more
    /// failed disk would destroy. See [`RecoveryPriority`] for what each one costs. Can be
    /// changed while the engine runs, also during a rebuild
    /// (`onyx-storage chunklet recovery-priority <level>`). A rebalance always has the lowest
    /// priority.
    #[serde(
        default,
        deserialize_with = "recovery_priority",
        serialize_with = "write_recovery_priority"
    )]
    pub recovery_priority: RecoveryPriority,
    /// Refuse to create or grow an LD if after that the pool could not rebuild whatever is on
    /// any one of its disks (`onyx_chunklet::Pool::set_keep_recovery_room`).
    #[serde(default = "default_true")]
    pub keep_recovery_room: bool,
    /// Discard the chunklets that no LD uses. A flash disk that is not told what is unused
    /// moves it around for good: the ten disks of nvme-box, which had been full once, wrote
    /// 2.1 times as much to flash as the engine wrote to them, and a mixed load got 37 %
    /// faster after a discard of the tenth of them that was free. Runs in the background, at
    /// 0.6 GiB per second and disk.
    #[serde(default = "default_true")]
    pub discard_unused: bool,
    /// With `discard_unused`, also discard the free space inside of LV3. It is most of what
    /// a pool has that is not in use ([`crate::chunklet_discard`]).
    #[serde(default = "default_true")]
    pub discard_free_space: bool,
    /// Before a write to a RAID5/6 LD, put down on three of its disks (RAID5: two) which stripes
    /// it is for. After a crash the engine makes the parity of just those good again, when it
    /// opens the pool. Without it the parity of a stripe that was half written stays wrong
    /// until somebody scrubs the LD, which takes a day, and if a disk fails before that, data
    /// that is computed from it is wrong. Runtime switch `chunklet write-intents on|off`.
    #[serde(default = "default_true")]
    pub write_intents: bool,
    /// Read all of LV3 once in this many days, also what nobody asks for, and repair what the
    /// disks do not give back as it was written ([`crate::chunklet_scrub`]). `0`: only when an
    /// operator starts it (`chunklet scrub <ld_id>`). 7 days are 100 MiB per second for 55 TiB
    /// on the disks, parity included.
    #[serde(default = "default_scrub_lap_days")]
    pub scrub_lap_days: f64,
    /// The metadata LD's batch writes exclude each other by exact range instead
    /// of by hashed bucket, and its reads take no range lock at all
    /// (`onyx_chunklet::Pool::{set_exact_key_locks, set_unlocked_reads}`). Safe
    /// because metadb never reads a page it is writing: a checkpoint writes
    /// fresh pages, and nobody knows their ids before it is installed.
    ///
    /// Box 2026-12-23, mixed load over 44 TiB: a checkpoint writes 16 batches of
    /// 256 scattered pages side by side, and they waited 5.7 thread-seconds per
    /// second for each other's buckets against 1.1 for the disks. A third of
    /// the time of all metadata reads (the L2P leaves a commit needs) went into
    /// the same buckets.
    /// Default on: over two on/off pairs in one process it gave +20 % writes,
    /// +28 % reads and +47 % commits (4.9 instead of 7.9 ms each).
    /// Applied at pool open from `meta_ld_id`; runtime switch `meta-exact-locks`.
    #[serde(default = "default_true")]
    pub meta_exact_locks: bool,
    /// SQEs per stop-and-wait wave inside chunklet's batched submit paths. A
    /// many-strip write must fully drain each wave before the next is pushed, so
    /// a small wave leaves the disks idle at every barrier (box-measured: an
    /// 847 KB write fans out to ~414 strips = 7 waves at the historical 64).
    /// `0` keeps that legacy 64; the value is capped by chunklet's ring depth.
    #[serde(default)]
    pub uring_write_chunk_ops: usize,
    /// Requests a batched chunklet write keeps on their way to the disks at once.
    /// Each completion lets the next one go, so one slow disk no longer holds up
    /// the others at the end of every wave. `0` brings the waves back (send
    /// `uring_write_chunk_ops`, wait for all of them); the value is capped by
    /// chunklet's ring depth.
    ///
    /// Default 64, measured on 2026-12-26 on a pool whose free space is in pieces
    /// of 25 KiB on average, off/on/off/on in one process: sequential 128 KiB
    /// writes 1770 -> 2510 MiB/s with p99 20.7 -> 9.6 ms, and a saturated 70/30 mix
    /// reads 2020 -> 2210 MiB/s with p99 3.6 -> 3.3 ms.
    /// Runtime switch `uring-window`.
    #[serde(default = "default_uring_write_window_sqes")]
    pub uring_write_window_sqes: usize,
    /// Submit an adjacency-merged strip group as one `IORING_OP_WRITEV` with an
    /// iovec per strip, instead of copying the strips into one bounce buffer.
    ///
    /// **On by default since 2026-08-02** (box-accepted). Per-PD strip data is
    /// strided in memory (24 KiB apart for a 6+2 RAID6 stripe), so a merged group
    /// can never be contiguous in the caller's buffer — the copy is inherent to
    /// merging, and it is what made merging a net loss (raising the LV3 merge
    /// saved 0.29 ms/call of SQE wait but added 0.94 ms/call of materialise).
    ///
    /// Measured with the once-per-op grouping key of the same session, as the
    /// pre-submit stage per submit call (`chunklet_submit_<class>` in `status`,
    /// split printed by `tools/flush_delta.py`):
    ///
    /// | class | before | grouping fix only | + writev |
    /// |---|---|---|---|
    /// | foreground (LV2) | 205.3 µs | 37.9 µs | **4.7 µs** |
    /// | drain_data (LV3) | 505 µs | 179.5 µs | **52.2 µs** |
    /// | drain_meta | 1262 µs | 499.0 µs | **131.8 µs** |
    ///
    /// `bounce_bytes`/`bounce_allocs` go to 0 and `sqes`/merge per call are
    /// unchanged. The payoff is CPU, not bandwidth: the LV2 `lane` duty fell
    /// 56.4 → 41.6 % and `coord` 41.7 → 28.8 %, i.e. ~1.3 cores returned to the
    /// ack path, while throughput stayed inside this box's drift band.
    ///
    /// `false` is the rollback. Any strip that is not itself block aligned (parity
    /// strips are plain `Vec<u8>`) falls its whole group back to the bounce path,
    /// so correctness never depends on this knob.
    #[serde(default = "default_uring_writev_coalesce")]
    pub uring_writev_coalesce: bool,
    /// Persistent chunklet io_uring workers reserved for foreground writes.
    /// `0` together with `pd_write_background_workers = 0` preserves the
    /// caller-thread execution path.
    #[serde(default)]
    pub pd_write_foreground_workers: usize,
    /// Persistent chunklet io_uring workers shared by LV3, MetaDB, rebuild,
    /// and rebalance writes. Must be enabled together with the foreground pool.
    #[serde(default)]
    pub pd_write_background_workers: usize,
    /// Pool-wide cap on concurrent chunklet write batches across LV2, LV3,
    /// and MetaDB. `0` disables Onyx-side class admission. When enabled, the
    /// three class reservations below must be non-zero and their sum must not
    /// exceed this value. Remaining slots are shared headroom.
    #[serde(default)]
    pub write_max_active: u32,
    /// LV2 durability share while LV3 or MetaDB writes are waiting.
    #[serde(default)]
    pub write_foreground_active: u32,
    /// LV3 drain share while LV2 or MetaDB writes are waiting.
    #[serde(default)]
    pub write_lv3_active: u32,
    /// MetaDB apply/checkpoint share while LV2 or LV3 writes are waiting.
    #[serde(default)]
    pub write_meta_active: u32,
    /// Per-physical-disk cap measured in actual 4 KiB write blocks after the
    /// chunklet LD expands RAID fanout. `0` disables nested block admission.
    #[serde(default)]
    pub pd_write_max_active_blocks: u64,
    /// Guaranteed LV2 foreground floor per PD while that class is queued.
    #[serde(default)]
    pub pd_write_foreground_min_blocks: u64,
    /// Guaranteed LV3 drain floor per PD while that class is queued.
    #[serde(default)]
    pub pd_write_lv3_min_blocks: u64,
    /// Guaranteed MetaDB drain floor per PD while that class is queued.
    #[serde(default)]
    pub pd_write_meta_min_blocks: u64,
    /// Guaranteed rebuild/rebalance floor per PD while maintenance is queued.
    #[serde(default)]
    pub pd_write_maintenance_min_blocks: u64,
    /// Per-PD free chunklets reserved for rebuild (percent, default 5).
    #[serde(default = "default_chunklet_spare_pct")]
    pub spare_pct: u8,
    /// LV3 data LD geometry (RAID6). Used by `chunklet-init`; id resolved after.
    #[serde(default = "ChunkletLdGeom::lv3_default")]
    pub lv3: ChunkletLdGeom,
    /// LV2 write-buffer LD geometry (RAID10). Phase 2.
    #[serde(default = "ChunkletLdGeom::lv2_default")]
    pub lv2: ChunkletLdGeom,
    /// metadb LD geometry (RAID10). Phase 3.
    #[serde(default = "ChunkletLdGeom::meta_default")]
    pub meta: ChunkletLdGeom,
    /// LD ids (UUID strings) resolved by `chunklet-init` and written back here.
    /// When a role's id is unset but exactly one LD exists in the pool, onyx
    /// falls back to that single LD.
    #[serde(default)]
    pub lv3_ld_id: Option<String>,
    #[serde(default)]
    pub lv2_ld_id: Option<String>,
    #[serde(default)]
    pub meta_ld_id: Option<String>,
    /// Stripe-lock key grouping for the LV2 LD: chunklet hashes `key >> shift`,
    /// so `10` collapses a run of 1024 contiguous 4 KiB keys (4 MiB) onto ONE
    /// lock bucket. `0` (default) = one bucket per key, chunklet's per-RAID-level
    /// default for a mirror LD.
    ///
    /// Why LV2 wants it: a chunklet batched write holds EVERY bucket it touches
    /// for the whole call, so two calls of N keys are disjoint only with
    /// probability `exp(-N²/65536)` — 1.8 % at the ~512 keys one 1 MiB LV2 mirror
    /// write fans out to (LV2's RAID10 LD runs `strip_kib = 0` = one 4 KiB block
    /// per strip). That is the measured reason queue depth does not convert to
    /// throughput on this path: box 2026-08-26, raising submit depth moved
    /// `aqu-sz` 1.42 → 2.19 while `stripe_wait` p50 blew up 84 → 1919 µs and host
    /// throughput FELL 592 → 437 MB/s. Bounding the footprint has to come first.
    ///
    /// Why it is per-LD and not per-RAID-level: the metadb page window is also
    /// RAID10, but writes scattered single pages, where grouping would only
    /// manufacture false sharing. LV2's concurrent callers are one write lane per
    /// buffer shard on disjoint 768 MiB slices, so a 4 MiB group can never be
    /// shared by two lanes.
    ///
    /// Read once at pool open and immutable for the LD's life — two callers under
    /// different shifts would map one key to different buckets, i.e. not exclude
    /// at all. Requires `lv2_ld_id` to be set (the id cannot be resolved before
    /// the pool is open).
    #[serde(default)]
    pub lv2_lock_group_shift: u32,
    /// Runtime PD health watchdog (Phase 4d): a background thread periodically
    /// probes each live PD (`Pool::probe_pd_liveness`) and auto-marks
    /// unresponsive ones Failed after `watchdog_fail_threshold` consecutive
    /// misses. Default `false` (opt-in) — a false positive marks a healthy PD
    /// Failed and forces degraded reads until it is cleared/rebuilt.
    #[serde(default)]
    pub watchdog_enabled: bool,
    /// Seconds between watchdog probe sweeps (default 10). Kept coarse: a probe
    /// is a single O_DIRECT read per PD, and a pulled disk is not a sub-second
    /// event.
    #[serde(default = "default_watchdog_interval_secs")]
    pub watchdog_interval_secs: u64,
    /// Consecutive failed probes before a PD is marked Failed (default 3).
    /// Debounces a single transient IO hiccup from flapping a PD.
    #[serde(default = "default_watchdog_fail_threshold")]
    pub watchdog_fail_threshold: u32,
    /// After the watchdog auto-marks a PD Failed, or while LDs still have members
    /// on a Failed one (absent since the start, unfinished rebuild), automatically
    /// rebuild every affected redundant LD onto spares (`Pool::auto_recover`).
    /// Default `true`
    /// — inert unless `watchdog_enabled` is also on, in which case auto-heal is
    /// the sensible posture.
    ///
    /// chunklet's `rebuild_ld` is now ONLINE (non-blocking): it holds only
    /// `io_lock.read()` during the backfill and swaps the descriptor under a
    /// brief write lock, so foreground IO keeps flowing and a live ublk is not
    /// starved. (The old whole-op write lock that made this unsafe is gone.)
    #[serde(default = "default_true")]
    pub auto_failover: bool,
    /// Content-addressed device discovery: scan `device_glob` and select the
    /// pool's PDs by the on-disk pool_id in their superblocks, not by their
    /// `/dev/nvmeXnY` path. Robust to NVMe re-enumeration across reboots /
    /// hot-plug (a returned disk reappears under a new name). Default `true`;
    /// `devices` is always the seed/fallback set. When off, `devices` is used
    /// verbatim (legacy behavior).
    #[serde(default = "default_true")]
    pub device_discovery: bool,
    /// Glob of candidate raw devices to probe for this pool (e.g.
    /// `/dev/nvme*n*`). Only used when `device_discovery` is on: a single
    /// directory + a `*`-wildcard filename pattern. Matched paths are probed
    /// and the majority-pool_id set is kept. Without a glob, all physical disks of the
    /// machine are looked at if `devices` has block devices.
    #[serde(default)]
    pub device_glob: Option<String>,
    /// Tolerant open: if a strict open fails because a PD is missing, retry with
    /// `Pool::open_with_missing` so the engine starts degraded (reads reconstruct
    /// from redundancy; the missing member is rebuilt/reintegrated online).
    /// Default `true` — full-auto operation must survive a single absent disk at
    /// boot. A complete pool always opens strict (which also reverse-reconciles
    /// stale capacity); only a genuinely-incomplete set falls to the degraded
    /// path.
    #[serde(default = "default_true")]
    pub tolerant_open: bool,
    /// Full-auto returned-disk reintegration: the watchdog scans `device_glob`
    /// each sweep for a disk whose superblock carries this pool_id and a Failed
    /// tombstone's pd_id (a returned disk), and starts a `reintegrate_wipe` job
    /// automatically (safety-gated in chunklet). Default `true`; inert unless
    /// `watchdog_enabled` + a `device_glob` are set. A disk that failed without
    /// having been away is left to the operator.
    #[serde(default = "default_true")]
    pub auto_reintegrate: bool,
    /// Full-auto data rebalance: whenever all members of the LDs are healthy, no other
    /// chunklet job runs, and moving some of them would bring the disks nearer to
    /// `rebalance_target_skew_pct`, the watchdog starts an online `rebalance` job, e.g. after
    /// a disk was added. Default `true`; inert unless `watchdog_enabled`.
    #[serde(default = "default_true")]
    pub auto_rebalance: bool,
    /// Target worst-case per-PD used-skew percent for auto/manual rebalance
    /// (default 5).
    #[serde(default = "default_rebalance_target_skew_pct")]
    pub rebalance_target_skew_pct: f64,
}

fn default_true() -> bool {
    true
}

fn default_scrub_lap_days() -> f64 {
    7.0
}

impl Default for ChunkletConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            devices: Vec::new(),
            io_backend: ChunkletIoBackend::default(),
            uring_coalesced_wait: false,
            unlocked_healthy_reads: true,
            lv3_exact_locks: true,
            recovery_priority: RecoveryPriority::default(),
            keep_recovery_room: true,
            discard_unused: true,
            discard_free_space: true,
            write_intents: true,
            scrub_lap_days: default_scrub_lap_days(),
            meta_exact_locks: true,
            uring_write_chunk_ops: 0,
            uring_write_window_sqes: default_uring_write_window_sqes(),
            uring_writev_coalesce: default_uring_writev_coalesce(),
            pd_write_foreground_workers: 0,
            pd_write_background_workers: 0,
            write_max_active: 0,
            write_foreground_active: 0,
            write_lv3_active: 0,
            write_meta_active: 0,
            pd_write_max_active_blocks: 0,
            pd_write_foreground_min_blocks: 0,
            pd_write_lv3_min_blocks: 0,
            pd_write_meta_min_blocks: 0,
            pd_write_maintenance_min_blocks: 0,
            spare_pct: default_chunklet_spare_pct(),
            lv3: ChunkletLdGeom::lv3_default(),
            lv2: ChunkletLdGeom::lv2_default(),
            meta: ChunkletLdGeom::meta_default(),
            lv3_ld_id: None,
            lv2_ld_id: None,
            meta_ld_id: None,
            lv2_lock_group_shift: 0,
            watchdog_enabled: false,
            watchdog_interval_secs: default_watchdog_interval_secs(),
            watchdog_fail_threshold: default_watchdog_fail_threshold(),
            auto_failover: true,
            device_discovery: true,
            device_glob: None,
            tolerant_open: true,
            auto_reintegrate: true,
            auto_rebalance: true,
            rebalance_target_skew_pct: default_rebalance_target_skew_pct(),
        }
    }
}

impl ChunkletConfig {
    pub fn validate_write_scheduler(&self) -> OnyxResult<()> {
        let shares = [
            self.write_foreground_active,
            self.write_lv3_active,
            self.write_meta_active,
        ];
        if self.write_max_active == 0 {
            if shares.into_iter().any(|share| share != 0) {
                return Err(OnyxError::Config(
                    "chunklet write class shares require write_max_active > 0".into(),
                ));
            }
        } else {
            if !self.enabled {
                return Err(OnyxError::Config(
                    "chunklet write scheduler requires [chunklet].enabled = true".into(),
                ));
            }
            let sum = shares
                .into_iter()
                .try_fold(0u32, |total, share| total.checked_add(share));
            if shares.into_iter().any(|share| share == 0)
                || !sum.is_some_and(|total| total <= self.write_max_active)
            {
                return Err(OnyxError::Config(
                    "chunklet write scheduler requires three non-zero reservations whose checked sum does not exceed write_max_active"
                        .into(),
                ));
            }
        }

        self.validate_pd_write_workers()?;
        self.validate_pd_write_scheduler()
    }

    fn validate_pd_write_workers(&self) -> OnyxResult<()> {
        let foreground = self.pd_write_foreground_workers;
        let background = self.pd_write_background_workers;
        if (foreground == 0) != (background == 0) {
            return Err(OnyxError::Config(
                "chunklet persistent write execution requires both pd_write_foreground_workers and pd_write_background_workers to be zero or both to be non-zero"
                    .into(),
            ));
        }
        if foreground == 0 {
            return Ok(());
        }
        if !self.enabled {
            return Err(OnyxError::Config(
                "chunklet persistent write execution requires [chunklet].enabled = true".into(),
            ));
        }
        if self.io_backend != ChunkletIoBackend::Uring {
            return Err(OnyxError::Config(
                "chunklet persistent write execution requires io_backend = \"uring\"".into(),
            ));
        }
        Ok(())
    }

    fn validate_pd_write_scheduler(&self) -> OnyxResult<()> {
        let minimums = [
            self.pd_write_foreground_min_blocks,
            self.pd_write_lv3_min_blocks,
            self.pd_write_meta_min_blocks,
            self.pd_write_maintenance_min_blocks,
        ];
        if self.pd_write_max_active_blocks == 0 {
            if minimums.into_iter().any(|minimum| minimum != 0) {
                return Err(OnyxError::Config(
                    "chunklet per-PD write minimums require pd_write_max_active_blocks > 0".into(),
                ));
            }
            return Ok(());
        }
        if !self.enabled {
            return Err(OnyxError::Config(
                "chunklet per-PD write scheduler requires [chunklet].enabled = true".into(),
            ));
        }
        let sum = minimums
            .into_iter()
            .try_fold(0u64, |total, minimum| total.checked_add(minimum));
        if minimums.into_iter().any(|minimum| minimum == 0)
            || !sum.is_some_and(|total| total <= self.pd_write_max_active_blocks)
        {
            return Err(OnyxError::Config(
                "chunklet per-PD write scheduler requires four non-zero class minimums whose checked sum does not exceed pd_write_max_active_blocks"
                    .into(),
            ));
        }
        Ok(())
    }
}

fn default_rebalance_target_skew_pct() -> f64 {
    5.0
}

fn recovery_priority<'de, D: Deserializer<'de>>(from: D) -> Result<RecoveryPriority, D::Error> {
    String::deserialize(from)?.parse().map_err(serde::de::Error::custom)
}

fn write_recovery_priority<S: Serializer>(priority: &RecoveryPriority, to: S) -> Result<S::Ok, S::Error> {
    to.serialize_str(priority.as_str())
}

fn default_chunklet_spare_pct() -> u8 {
    5
}

fn default_watchdog_interval_secs() -> u64 {
    10
}

fn default_watchdog_fail_threshold() -> u32 {
    3
}

/// Cross-PD IO submission backend selector inside chunklet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ChunkletIoBackend {
    #[default]
    Uring,
    Sync,
}

/// LD geometry for `chunklet-init`, mirroring chunklet's `LdSpec` constructors.
/// `raid` selects the level; the remaining fields map onto that constructor's
/// parameters (see chunklet `pool::LdSpec`).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChunkletLdGeom {
    /// `raid6` | `raid10` | `raid5` | `raid0` | `plain`.
    pub raid: String,
    /// raid5/6: data chunklets per set (K). raid10/mirror: mirror copies.
    /// raid0: stripe width. plain: chunklet count.
    #[serde(default = "default_geom_set")]
    pub set_size: u8,
    /// Rows of sets striped together (1 = no striping above the set).
    #[serde(default = "default_geom_one")]
    pub row_size: u16,
    /// Rows chained for capacity.
    #[serde(default = "default_geom_one")]
    pub num_rows: u16,
    /// Strip size in KiB; 0 = one 4 KiB block. Must be a power of two.
    #[serde(default)]
    pub strip_kib: u32,
}

impl ChunkletLdGeom {
    fn lv3_default() -> Self {
        // RAID6 over 6 data + 2 parity = 8 PDs; 256 KiB strip for big sequential.
        Self {
            raid: "raid6".to_string(),
            set_size: 6,
            row_size: 1,
            num_rows: 1,
            strip_kib: 256,
        }
    }
    fn lv2_default() -> Self {
        // RAID10: 2-way mirror striped 2 wide.
        Self {
            raid: "raid10".to_string(),
            set_size: 2,
            row_size: 2,
            num_rows: 1,
            strip_kib: 0,
        }
    }
    fn meta_default() -> Self {
        Self {
            raid: "raid10".to_string(),
            set_size: 2,
            row_size: 2,
            num_rows: 1,
            strip_kib: 0,
        }
    }
}

fn default_geom_set() -> u8 {
    6
}

fn default_geom_one() -> u16 {
    1
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BufferConfig {
    /// Path to write buffer device (LV2). None = standby mode (no IO).
    #[serde(default)]
    pub device: Option<PathBuf>,
    /// Buffer capacity in MB (default 16384 = 16GB)
    #[serde(default = "default_buffer_capacity_mb")]
    pub capacity_mb: usize,
    /// Flush watermark percentage (default 80)
    #[serde(default = "default_flush_watermark_pct")]
    pub flush_watermark_pct: u8,
    /// Max time an LV2 write lane keeps collecting batches after the first one
    /// before it writes (default 0 = write at once)
    #[serde(default = "default_group_commit_wait_us")]
    pub group_commit_wait_us: u64,
    /// Number of internal journal shards inside the buffer device (default 1)
    #[serde(default = "default_buffer_shards")]
    pub shards: usize,
    /// Maximum in-memory payload bytes before append backpressure kicks in.
    /// Default 0 = auto (50% of system memory, capped at 8 GiB).
    #[serde(default)]
    pub max_memory_mb: usize,
    /// Per-shard staging queue length between appenders and sync thread.
    /// 0 = engine default.
    #[serde(default)]
    pub staging_queue_entries: usize,
    /// Allow append producers to enqueue in publication order and restore the
    /// physical reservation order in the single per-shard sync consumer.
    /// Enabled by default; set false to restore producer-side serialization.
    #[serde(default = "default_stage_reorder_enabled")]
    pub stage_reorder_enabled: bool,
    /// Max entries one sync thread drains into a single fdatasync epoch.
    /// 0 = engine default.
    #[serde(default)]
    pub sync_batch_max_entries: usize,
    /// Max payload bytes one sync thread drains into a single fdatasync epoch.
    /// 0 = engine default.
    #[serde(default)]
    pub sync_batch_max_bytes_mb: usize,
    /// Durability epochs per LV2 packed-checkpoint page write. `0`/`1` writes one
    /// page per epoch (the long-shipped behaviour).
    ///
    /// Box-measured 2026-08-01 (QD256, aged 256 GiB volume): that 4 KiB mirrored
    /// write cost 101 us and **44 % of the single durability coordinator's whole
    /// capacity** at 4387 epochs/s, with the thread 79 % busy — the front-end
    /// ceiling in the healthy regime. The page is a RECOVERY START POINT, not a
    /// durability record (its only runtime reader is pool open), so raising this
    /// trades pool-open replay distance for coordinator capacity. At 4387
    /// epochs/s, N=4 widens the replay window by ~0.9 ms of appends.
    #[serde(default)]
    pub lv2_checkpoint_epoch_interval: usize,
    /// LZ4-compress each write on its way into the log. Payloads are whole
    /// blocks, so an entry otherwise takes one block more than its data for a
    /// header of 50 bytes: a 16 KiB write is 20 KiB in the log, twice (mirror).
    /// Data that does not compress is written as it is. Versions before
    /// 2026-12-26 cannot read compressed entries: before going back to one, stop
    /// the engine cleanly, which empties the log. Runtime switch: `log-compress`.
    #[serde(default = "default_compress_log")]
    pub compress_log: bool,
    /// Let writes into a nearly full log at the speed at which space comes back. Space comes
    /// back in large portions, one per metadb checkpoint; without this the writers take each
    /// portion at full speed and then all stand still for seconds. Runtime switch:
    /// `log-pacing`.
    #[serde(default = "default_pace_log_space")]
    pub pace_log_space: bool,
    /// Seconds that a write waits when LV3 is full, for what is being deleted or overwritten
    /// to become free. That takes `gc.reclaim_grace_secs` and a checkpoint, so less than a
    /// minute makes writes fail although there would be space. Afterwards writes fail with
    /// "no space" (`ENOSPC`) at once, until there is some.
    #[serde(default = "default_no_space_wait_secs")]
    pub no_space_wait_secs: u64,
    /// Prepared-batch channel depth for each LV2 global root-write lane.
    /// Smaller values propagate a slow root write back to shard staging sooner,
    /// allowing later entries to coalesce before encoding. 0 preserves the
    /// existing depth of one slot per buffer shard.
    #[serde(default)]
    pub lv2_prepared_queue_depth_per_lane: usize,
    /// Number of LV2 global root-write lanes. `0` = the compiled default, ONE
    /// LANE PER `buffer.shards`.
    ///
    /// A shard maps to a lane by `shard_idx % lanes`, so ANY value keeps a
    /// shard's batches on ONE lane — which the scalar LV2 durability watermark
    /// requires: it is a prefix marker, so publishing a shard's batches out of
    /// seq order would ack an append whose payload is not written yet.
    ///
    /// The previous default capped this at 8 to "match the eight foreground ublk
    /// queues"; that queue model was replaced by a single shared io-worker pool
    /// in 086a47a, so the cap only paired two of 16 shards onto one lane with no
    /// work stealing.
    ///
    /// Box-measured 2026-08-25 (RWMIX=0, QD256 j16d16, aged 256 GiB volume,
    /// arms 8/16/8 each with its own 430 s burn): lifting the cap cut
    /// `append_total` 8.6 -> 5.4 ms (**-39%**) and its p99 37.7 -> 12.1 ms
    /// (**-68%**), with the two 8-arms bracketing the 16-arm inside 8%.
    /// ⚠ Throughput was FLAT (610/568/579 MB/s) and drive util stayed ~20%; this
    /// is a latency knob. See `resolve_global_write_lane_count` for the table.
    #[serde(default)]
    pub lv2_write_lanes: usize,
    /// Drain LV2 ring backpressure BEFORE taking the append-order stripe
    /// locks, so a full ring blocks one appender instead of convoying everyone
    /// who collides with its LBAs.
    ///
    /// Measured 2026-07-26, randrw 70/30 on an aged full volume: `order_hold`
    /// 30.0 ms was within 0.1 ms of `backpressure_wait` 29.9 ms — the stripe
    /// locks were held for the entire space wait — and the resulting
    /// `order_wait` was 20.8 ms of a 67 ms append. Default off pending an A/B.
    #[serde(default)]
    pub prewait_ring_space_outside_order: bool,
    /// Tier 1.B (ZFS-inspired) hyperbolic write throttle: LV2 fill percentage
    /// at which the throttle starts paying per-append delay. 0 disables the
    /// throttle entirely (the existing condvar-based hard backpressure at
    /// 100% fill still applies).
    #[serde(default)]
    pub throttle_min_pct: u8,
    /// LV2 fill percentage at which the hyperbolic divisor approaches zero
    /// and per-append delay saturates to `throttle_cap_us`. 0 = use 100.
    #[serde(default)]
    pub throttle_max_pct: u8,
    /// Throttle curve scale (microseconds). 0 disables the throttle.
    /// `delay_us = scale * (fill - min_pct) / (max_pct - fill)`.
    #[serde(default)]
    pub throttle_scale_us: u64,
    /// Per-append throttle delay cap (microseconds). 0 = 100_000 = 100 ms.
    #[serde(default)]
    pub throttle_cap_us: u64,
    /// Also drive the foreground throttle from sustained MetaDB commit
    /// executor debt. Disabled by default so existing physical-fill profiles
    /// keep identical pacing until this controller is explicitly enabled.
    #[serde(default)]
    pub throttle_backend_debt: bool,
    /// Number of LV2 fdatasync chains a sync thread keeps in flight at once.
    /// 1 = legacy serial behaviour (submit → wait-all → submit-next). >1
    /// pipelines: batch N+1's writes overlap batch N's fdatasync flush, so the
    /// per-batch fsync stall no longer gates the front→buffer→flush pipeline.
    /// Durability is preserved by advancing the LV2 watermark only over the
    /// contiguous FIFO prefix of fully-fsync'd batches. 0 = engine default (2).
    #[serde(default)]
    pub lv2_sync_pipeline_depth: usize,
    /// ZFS `zfs_commit_timeout_pct` analog for the LV2 sync pipeline. The OPEN
    /// (accumulating) batch is sealed when full OR after
    /// `ema_lv2_write_latency * pct/100` (floored) of accumulation, so the
    /// window self-clocks to device latency and overlaps in-flight fdatasyncs.
    /// Larger = bigger batches / higher latency; smaller = lower latency.
    /// 0 = engine default (10).
    #[serde(default)]
    pub lv2_commit_timeout_pct: u64,
}

impl Default for BufferConfig {
    fn default() -> Self {
        Self {
            device: None,
            capacity_mb: default_buffer_capacity_mb(),
            flush_watermark_pct: default_flush_watermark_pct(),
            group_commit_wait_us: default_group_commit_wait_us(),
            shards: default_buffer_shards(),
            max_memory_mb: 0,
            staging_queue_entries: 0,
            stage_reorder_enabled: default_stage_reorder_enabled(),
            sync_batch_max_entries: 0,
            sync_batch_max_bytes_mb: 0,
            lv2_prepared_queue_depth_per_lane: 0,
            lv2_write_lanes: 0,
            lv2_checkpoint_epoch_interval: 0,
            compress_log: default_compress_log(),
            pace_log_space: default_pace_log_space(),
            no_space_wait_secs: default_no_space_wait_secs(),
            prewait_ring_space_outside_order: false,
            throttle_min_pct: 0,
            throttle_max_pct: 0,
            throttle_scale_us: 0,
            throttle_cap_us: 0,
            throttle_backend_debt: false,
            lv2_sync_pipeline_depth: 0,
            lv2_commit_timeout_pct: 0,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct UblkConfig {
    /// Number of IO queues (default 4)
    #[serde(default = "default_nr_queues")]
    pub nr_queues: u16,
    /// Queue depth (default 128)
    #[serde(default = "default_queue_depth")]
    pub queue_depth: u16,
    /// IO buffer size in bytes (default 1MB)
    #[serde(default = "default_io_buf_bytes")]
    pub io_buf_bytes: u32,
    /// Worker threads per ublk queue used to offload backend IO before
    /// completing commands on the queue thread.
    #[serde(default = "default_queue_workers")]
    pub queue_workers: usize,
    /// Serve every ublk queue from ONE shared worker pool instead of giving
    /// each queue its own private `queue_workers` threads.
    ///
    /// WHY (box 2026-08-24, QD256 randrw 70/30 on a filled 256 GiB volume):
    /// the kernel maps a submitting CPU to exactly one ublk hardware queue
    /// (`/sys/block/ublkb0/mq/<q>/cpu_list`), and with `[numa] mode = "confine"`
    /// the free-est CPUs on the home node are the `reserve_cores_per_node`
    /// ones — so CFS parks the fio submitters there and the whole host load
    /// funnels into 3-4 queues. With private pools that is 12-16 reachable
    /// worker threads out of 128: measured `ublk_read_split_ns` queue_wait was
    /// **19.6 ms = 92% of read and 98% of write host latency** while mean
    /// worker busy was 13.9 of a 128 cap, and per-queue worker CPU over one
    /// 60 s window was 703/526/478 ticks for q27/q31/q29 against 0-4 for all
    /// of q0..q15. A shared pool makes every worker reachable from every
    /// queue, so the placement skew stops bounding concurrency.
    ///
    /// BOX ACCEPTANCE 2026-08-24, two 220 s windows per arm, one process per arm
    /// (a restart is unavoidable — the pools are built when the device starts):
    ///
    ///   arm       host MiB/s   read lat   write lat   in-service   read queue_wait
    ///   private   212.9/194.1  21.2/23.2  20.0/21.8   13.9/14.8    92.4/91.8 %
    ///   shared    270.2/246.8  19.4/21.5   9.3/ 9.5   126.6/127.9  40.2/40.3 %
    ///
    /// +27 % host throughput with the arms' ranges disjoint (private max 212.9 <
    /// shared min 246.8), write latency more than halved, and the mechanism moved
    /// where the diagnosis says it should: queue_wait 19.6 -> 7.8 ms and worker
    /// service 1.6 -> 11.6 ms, i.e. the wait became work. `false` is the rollback.
    ///
    /// ⚠ The shared pool then runs 98.9-99.9 % saturated, so the pool SIZE is the
    /// next constraint — see `io_workers`.
    #[serde(default = "default_shared_io_workers")]
    pub shared_io_workers: bool,
    /// Size of the shared pool when `shared_io_workers` is set.
    /// 0 = `nr_queues * queue_workers`, i.e. exactly today's thread count,
    /// which keeps the pooling A/B free of a thread-count confound.
    #[serde(default)]
    pub io_workers: usize,
    /// Number of shared durability-dispatcher threads when `shared_io_workers`
    /// is set. 0 = a small fixed default (8).
    ///
    /// The durability dispatcher (waits for a write's LV2 durability ticket
    /// before acking it to ublk) stayed ONE PRIVATE THREAD PER QUEUE even
    /// after `shared_io_workers` made the read/write reply path shared —
    /// `PendingDurableIo` now carries its own `QueueSinks`, so a shared pool
    /// can complete on whichever queue an item actually belongs to. This
    /// matters because the kernel still maps a submitting CPU to exactly one
    /// hardware queue (the root cause `shared_io_workers` documents above),
    /// so a private-per-queue dispatcher inherits the same funnel: box
    /// schedstat sampling (2026-09-02, QD256 j16d16 randrw 70/30) showed
    /// `ublk-q27-durable` at 6.5 core-seconds of CPU in a 20 s+ window against
    /// `ublk-q16..q30-durable` at 0.01-0.07 — a >100x skew across queues that
    /// are otherwise identical. A shared pool spreads dispatch load the same
    /// way the shared IO worker pool already spreads read/write load.
    /// `false` (private mode) is unaffected: it still spawns one dispatcher
    /// per queue, matching pre-existing behavior exactly.
    #[serde(default)]
    pub durability_dispatchers: usize,
    /// Size of the separate WRITE pool when `shared_io_workers` is set.
    /// 0 = 8. The pool always exists in shared mode; the runtime switch
    /// `io-write-pool` decides whether writes use it or the shared pool
    /// (`frontend::ublk::IO_WRITE_POOL`).
    #[serde(default)]
    pub write_io_workers: usize,
    /// Spawned size of the shared pool when larger than `io_workers`: the
    /// extra workers sit parked until the runtime switch `io-workers-wide`
    /// routes to them (`frontend::ublk::IO_WORKERS_WIDE`). 0 = no extra.
    #[serde(default)]
    pub io_workers_wide: usize,
}

impl Default for UblkConfig {
    fn default() -> Self {
        Self {
            nr_queues: default_nr_queues(),
            queue_depth: default_queue_depth(),
            io_buf_bytes: default_io_buf_bytes(),
            queue_workers: default_queue_workers(),
            shared_io_workers: default_shared_io_workers(),
            io_workers: 0,
            durability_dispatchers: 0,
            write_io_workers: 0,
            io_workers_wide: 0,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FlushConfig {
    /// Number of compression worker threads **per flush lane** (default 2).
    /// Each buffer shard has its own flush lane. Total compress threads = shards × compress_workers.
    /// Ignored when `shared_compress_pool` is set — see that field.
    #[serde(default = "default_compress_workers")]
    pub compress_workers: usize,
    /// Serve every shard's compression stage from ONE shared pool of
    /// `compress_pool_workers` threads instead of `compress_workers`
    /// dedicated threads per shard.
    ///
    /// WHY: `compress_loop` (`src/buffer/flush/stages/compress.rs`) is
    /// stateless beyond a per-worker scratch buffer — it takes one
    /// `CoalesceUnit`, emits one self-describing `CompressedUnit`
    /// (`start_lba`/`lba_count`/`seq_lba_ranges` identify it), with no
    /// ordering assumption. 2 compress workers already race concurrently on
    /// one shard's own queue today with no FIFO guarantee, so widening that
    /// same race across shards changes nothing in kind — only how many
    /// dedicated OS threads exist. Box schedstat (2026-09-02, QD256 j16d16
    /// randrw 70/30): the engine runs 638 OS threads confined by
    /// `[numa] mode=confine` to ~44 cores (schedstat run-queue wait 40-52%
    /// on every hot thread group, 22-95 µs/switch — see memory
    /// `cpu_oversubscription_is_the_real_wake_floor`), and `compress_workers`
    /// × `buffer.shards` is 32 of those threads on the canonical config.
    /// Mirrors the exact pattern already landed twice for the ublk frontend
    /// (`shared_io_workers`, `durability_dispatchers`): a job carries its
    /// own routing (`CoalesceUnit`/`CompressedUnit.shard_idx`) so a shared
    /// pool can route each result to the shard it belongs to.
    /// `false` (default) reproduces today's per-lane behavior exactly.
    #[serde(default)]
    pub shared_compress_pool: bool,
    /// Shared pool size when `shared_compress_pool` is set. 0 = a small
    /// fixed default (8).
    #[serde(default)]
    pub compress_pool_workers: usize,
    /// Serve every shard's post-write cleanup stage (`cleanup_loop` in
    /// `src/buffer/flush/cleanup.rs`) from ONE shared pool of
    /// `cleanup_pool_workers` threads instead of one dedicated thread per
    /// shard.
    ///
    /// WHY: cleanup already operates on a single engine-wide
    /// `PbaLifecycle` instance shared by every shard's cleanup thread today
    /// ("one instance ⇒ one retire-retry queue") and a `CleanupBatch` is a
    /// plain `Vec<RemapCleanup>` with no shard affinity and no downstream
    /// per-shard destination (it is the terminal stage) — sharing this pool
    /// needs no per-item routing at all, unlike compress. `false` (default)
    /// reproduces today's one-thread-per-shard behavior exactly.
    #[serde(default)]
    pub shared_cleanup_pool: bool,
    /// Shared pool size when `shared_cleanup_pool` is set. 0 = a small fixed
    /// default (4) — cleanup does less CPU work per item than compress.
    #[serde(default)]
    pub cleanup_pool_workers: usize,
    /// Serve every shard's admission stage (`coalesce_loop` in
    /// `src/buffer/flush/stages/coalesce.rs`) from ONE pool of
    /// `coalesce_pool_workers` drivers instead of one dedicated thread per
    /// shard.
    ///
    /// WHY: this stage is **over-provisioned, not overloaded**. Box census
    /// 2026-09-17 after the global compression (QD256 j16d16 randrw 70/30, 44
    /// confined cores, memory `global_thread_compression_498_to_310`):
    ///
    /// ```text
    /// group             threads  mean runnable  R%     voluntary sw/s
    /// flusher-coalesc        16      3.32      20.8%       15,813
    /// flusher-writer-        16      1.03       6.5%        2,977
    /// ```
    ///
    /// 16 threads carrying 3.32 mean runnable is a ~5× over-provision, the
    /// same ratio that made `shared_compress_pool` / `shared_cleanup_pool` /
    /// `dedup.shared_pool` free wins.
    ///
    /// ⛔ **This does NOT delete a pipeline boundary, and it was mis-sold as
    /// doing so.** The `done_tx` feedback channel a coalescer reads is fed by
    /// the dedup workers and the commit workers, not by the writer, so it
    /// survives any regrouping of this stage. The win here is thread count and
    /// nothing else; budget for it accordingly.
    ///
    /// Unlike the other three shared pools this is NOT one channel with N
    /// receivers — each shard keeps its own ready/done channels and its own
    /// accumulator state, and a driver **claims** a lane for one pass. So
    /// `worker_queue::MAX_RECEIVERS_PER_CHANNEL` does not apply; the
    /// meaningful bound is `buffer.shards`, above which extra drivers only
    /// lose claim races. `false` (default) reproduces today's
    /// one-thread-per-shard behavior exactly.
    #[serde(default)]
    pub shared_coalesce_pool: bool,
    /// Pool size when `shared_coalesce_pool` is set. 0 = a small fixed default
    /// (8), clamped to `buffer.shards`.
    #[serde(default)]
    pub coalesce_pool_workers: usize,
    /// Max raw bytes to coalesce before compressing (default 128KB)
    #[serde(default = "default_coalesce_max_raw_bytes")]
    pub coalesce_max_raw_bytes: usize,
    /// Max number of LBAs to coalesce into one compression unit (default 32)
    #[serde(default = "default_coalesce_max_lbas")]
    pub coalesce_max_lbas: u32,
    /// Give each compressed unit as many LBAs as it takes to fill a RAID stripe
    /// of LV3. Units are otherwise cut to `coalesce_max_lbas`; where that is one
    /// stripe of raw data and the data shrinks to more than half of it, nothing
    /// fits beside a unit in its stripe and compression saves no space. Costs
    /// longer reads: a 4 KiB read fetches its whole unit. Only applies where
    /// `coalesce_max_lbas` is at most one stripe; incompressible data and volumes
    /// without compression are not affected. Runtime switch: `compress-fill`.
    #[serde(default)]
    pub compress_fill_stripe: bool,
    /// Minimum space saving required to keep a compressed unit after the
    /// compression attempt. If compression saves less than this percentage,
    /// the flusher stores the unit raw to avoid read-time decompression and
    /// reduce compressed-byte read amplification.
    #[serde(default = "default_min_compression_savings_pct")]
    pub min_compression_savings_pct: u8,
    /// Skip coalesce/compress/dedup work for pending entries whose LBAs have
    /// all been superseded by a later seq still in the ring. Entries are
    /// mark_flushed immediately so the ring tail can advance without paying
    /// SHA-256 + compress + dedup_index insert/delete for soon-to-be-dead
    /// data. Default `true`; set `false` to regression-test the full path.
    #[serde(default = "default_skip_fully_superseded")]
    pub skip_fully_superseded: bool,
    /// Keep newly durable LV2 entries resident for at least this long before
    /// admitting them to the LV3 flush pipeline. This gives later writes to
    /// the same LBA a chance to supersede the old version in the cheap buffer.
    /// `0` preserves immediate draining.
    #[serde(default)]
    pub buffer_write_window_ms: u64,
    /// Deprecated combined-pressure knob retained for config compatibility.
    /// When both split thresholds are unset, this value is used for physical
    /// and payload pressure, preserving old configuration behavior.
    #[serde(default)]
    pub buffer_write_window_pressure_pct: u8,
    /// Bypass the write window when this shard's physical LV2 ring fill reaches
    /// the threshold. Admission remains paced until the separate QoS emergency
    /// watermark is reached. `0` falls back to the legacy field, then 80%.
    #[serde(default)]
    pub buffer_write_window_physical_pressure_pct: u8,
    /// Bypass the write window when the global resident-payload cache reaches
    /// this threshold. Payload pressure is deliberately separate from physical
    /// LV2 occupancy: it should admit old work, but must not unleash an
    /// unpaced, device-wide catch-up burst while foreground IO is active. `0`
    /// means 80 percent.
    #[serde(default)]
    pub buffer_write_window_payload_pressure_pct: u8,
    /// Foreground durable-write p99 target used by the global flush-admission
    /// controller. The controller AIMD-adjusts aggregate raw bytes admitted to
    /// coalesce/dedup/compress while ublk writes are active. `0` disables QoS.
    #[serde(default = "default_foreground_flush_target_p99_ms")]
    pub foreground_flush_target_p99_ms: u64,
    /// Normal aggregate admission rate while foreground writes are active and
    /// LV2 occupancy is below the recovery watermark. `0` means 128 MiB/s.
    #[serde(default)]
    pub foreground_flush_active_mib_s: u64,
    /// Lower bound after latency-driven multiplicative backoff. `0` means 32
    /// MiB/s; space-recovery mode can override it.
    #[serde(default)]
    pub foreground_flush_min_mib_s: u64,
    /// Admission rate reached as LV2 approaches its emergency watermark. `0`
    /// means 384 MiB/s.
    #[serde(default)]
    pub foreground_flush_max_mib_s: u64,
    /// Global token-bucket burst allowance. It is clamped to at least one
    /// coalesced unit; `0` means 8 MiB.
    #[serde(default)]
    pub foreground_flush_burst_mib: u64,
    /// Logical/physical LV2 fill where occupancy recovery starts ramping above
    /// the normal foreground-active rate. `0` means 40 percent.
    #[serde(default)]
    pub foreground_flush_recovery_pct: u8,
    /// Physical LV2 fill where admission becomes unlimited so cache QoS cannot
    /// consume durability capacity. `0` means 65 percent.
    #[serde(default)]
    pub foreground_flush_emergency_pct: u8,
    /// Maximum mapped LBAs folded into one packed-slot metadata commit.
    /// Lower values reduce metadb apply head-of-line tail under heavy mixed
    /// read/write load; higher values amortise WAL/apply overhead and improve
    /// drain throughput. Set 0 to use the built-in default.
    #[serde(default = "default_packed_meta_batch_max_lbas")]
    pub packed_meta_batch_max_lbas: usize,
    /// Whole RAID stripes one LV3 write op may cover (design D1). `1` = the shipped
    /// one-stripe-per-op shape.
    ///
    /// ⛔⛔ **MEASURED A DEAD END — box 2026-08-20, keep this at 1.** The premise was
    /// that a wider op means fewer device IOs. It does not: chunklet's adjacency
    /// merge works ACROSS ops, and the baseline arm proves it — every LV3 op there is
    /// exactly one 24 KiB stripe, yet `chunklet_submit_drain_data` reports a merge of
    /// **1.79x, not 1.0x**, so 1.79 strips per SQE were already being merged BETWEEN
    /// separate ops. Bundling therefore changes only how the same PBAs are expressed:
    /// 3 interleaved pairs measured `r6 ops/call` 291 → 209 (−28 %) with `sqes/call`
    /// 1278-1308 → 1335-1359 (**up** 4-6 %), merge 1.79 → 1.68, the write leg +0.5 to
    /// +1.1 ms/call, and host throughput −1.3 to −2.4 %. Device cost is per SQE and
    /// flat at 16.0 µs on both arms.
    ///
    /// What the same run DID settle: at `blocks_per_run = 12` (≈2 stripes) the merge
    /// ceiling the free-space supply allows is ~2.0, and the shipped path already
    /// achieves 1.79 — **90 % of it**. The consumer side of this axis is done; the
    /// only lever left is a contiguity PRODUCER (compaction / segment cleaning), and
    /// no knob on the write path can substitute for one.
    ///
    /// Kept (default off) because it is the instrument that would re-measure this the
    /// day a producer exists, and because it is the evidence: `allocator_stripe_runs`
    /// plus the baseline merge is what closes the axis.
    ///
    /// ⚠ Raising it needs the value set at OPEN, not over IPC, when the arena has to
    /// serve the wider buffers (`apply_stripe_run_tuning` sizes the class table from
    /// this field). Over IPC alone, wide bundles fall back to the heap and bump
    /// `mem_arena.overflow`.
    ///
    /// **Why.** A passthrough batch emits one write op per stripe group, each with
    /// its own stripe-wide allocation, so consecutive stripes land at unrelated
    /// PBAs: box-measured **285 ops → 2277 × 4 KiB strip writes → 1245 SQEs**, an
    /// adjacency merge of only 1.9x, and `r6.write` = 16.2 ms of a 28.8 ms RAID6
    /// call. Neither of the syscall-shaped fixes moved it (`uring_coalesced_wait`
    /// regressed 9 %; `uring_write_chunk_ops = 256` cut barriers 3.8x and gave the
    /// leg back to parity compute) because both changed how the same IOs are waited
    /// on, not how many there are.
    ///
    /// With this set to `W`, up to `W` consecutive **exactly-full** stripe groups
    /// share ONE contiguous extent, ONE buffer and ONE op. Contiguous PBAs are
    /// contiguous inside every member's chunklet, so chunklet's existing
    /// `(pd, chunklet)` adjacency merge collapses the bundle into one writev per
    /// drive — fewer device IOs, less per-op CPU (plan / grouping / SQE build), and
    /// **identical parity work** (same stripes, same stripe locks).
    ///
    /// The allocation is greedy, never demanding: a bundle is as wide as the lane
    /// cache can serve right now and a miss falls back to one stripe, so this cannot
    /// turn a servable write into `SpaceExhausted`. That also means the achieved
    /// width is capped by SUPPLY (`allocator_supply blocks_per_run`, 13 blocks =
    /// 2.1 stripes on the box) — widening supply is
    /// `storage.stripe_refill_width_bias`'s job.
    ///
    /// Values above 64 are pointless: chunklet merges at most 256 KiB per drive, so
    /// a wider bundle just splits again. Partial stripe groups keep the per-group
    /// path, which is what keeps the padded-tail accounting (and therefore the space
    /// amplification) exactly as it was.
    #[serde(default = "default_stripe_run_max_stripes")]
    pub stripe_run_max_stripes: u32,
    /// Number of commit executor threads. All executors consume one shared,
    /// bounded MPMC queue, so queued jobs from every writer shard can be
    /// coalesced before MetaDB apply. Capped at NUM_COMMIT_WORKERS.
    #[serde(default = "default_commit_workers_per_volume")]
    pub commit_workers_per_volume: usize,
    /// Maximum live LBAs placed in one passthrough metadb transaction.
    /// This replaces the built-in target in the commit worker so NVMe
    /// experiments can sweep transaction shape without rebuilding.
    #[serde(default = "default_commit_target_lbas_per_tx")]
    pub commit_target_lbas_per_tx: usize,
    /// Soft LBA budget a commit worker drains from its bounded queue
    /// before dispatching. Adjacent same-volume passthrough jobs are
    /// merged, then split into transactions by `commit_target_lbas_per_tx`.
    /// Set 0 to disable cross-job coalescing.
    #[serde(default = "default_commit_coalesce_lba_budget")]
    pub commit_coalesce_lba_budget: usize,
    /// Retain a sub-target commit tail across receive cycles so sustained
    /// traffic can form transactions closer to `commit_target_lbas_per_tx`.
    /// Disabled by default to preserve the legacy fixed-window drain behavior.
    #[serde(default)]
    pub commit_retain_tail: bool,
    /// Maximum aggregation residence measured from the oldest queued commit
    /// job. Retain-tail may seal earlier at the transaction target, under LV2
    /// physical pressure, or after sustained underfill; arrivals never extend
    /// this hard ceiling. Set 0 for try_recv-only drain.
    #[serde(default = "default_commit_coalesce_timeout_us")]
    pub commit_coalesce_timeout_us: u64,
    /// No-wait LBA budget for batching consecutive packed-slot metadata jobs.
    /// Set 0 to keep one packed slot per metadb commit. Higher values reduce
    /// commit count but can evict hot write-buffer entries sooner, hurting
    /// mixed read/write foreground IOPS.
    #[serde(default = "default_packed_commit_try_drain_lba_budget")]
    pub packed_commit_try_drain_lba_budget: usize,
    /// Maximum units a writer lane drains per cycle while foreground reads
    /// are active. Lower values protect read tail latency; higher values
    /// improve backend drain when the write queue is saturated.
    ///
    /// ⚠ This has equalled `flush.writer_batch_size` (1024) since 2026-05, so
    /// the read-active path currently caps NOTHING. What actually differs is
    /// `writer_read_active_batch_target_units` below.
    #[serde(default = "default_writer_read_active_batch_size")]
    pub writer_read_active_batch_size: usize,
    /// Units a writer lane accumulates before it stops waiting, while foreground
    /// reads are active. `0` keeps the compiled default (32).
    ///
    /// ⚠ `read_active` is computed from the GLOBAL read counter, so under any
    /// mixed workload this — not the 512 idle target — is the steady-state batch
    /// target for every lane. 32 units is a 128 KiB LV3 request, which is too
    /// small to stand alone as a device call, so the aggregator folds ~9 lanes
    /// into one batch and device concurrency lands at ~0.9. Confirm the premise
    /// with `flush_writer_batch: read_active_cycles / cycles` before tuning.
    /// Runtime-settable via the `writer-batch` IPC/CLI command.
    #[serde(default)]
    pub writer_read_active_batch_target_units: usize,
    /// Drain deadline for a read-active writer cycle, microseconds. `0` keeps the
    /// compiled default (250). Raising the target units without raising this does
    /// nothing — the lane just times out at the old size.
    #[serde(default)]
    pub writer_read_active_batch_coalesce_us: u64,
    /// Additional byte floor a writer lane batch must clear before its unit
    /// target may end the drain. `0` = off (unit target alone decides).
    ///
    /// Units are 4 KiB up to `coalesce_max_raw_bytes` and compression shrinks
    /// them, so a unit count alone lets the LV3 request size drift with the
    /// compression ratio. Set this when an arm needs a stable request size —
    /// e.g. to keep every lane request at or above
    /// `storage.lv3_batch_target_bytes` so it dispatches as its own device call.
    #[serde(default)]
    pub writer_batch_target_bytes: usize,
    /// Enable the per-volume commit_worker pipeline. When enabled, a
    /// worker can issue up to `commit_worker_pipeline_depth` metadb
    /// `atomic_batch_write_multi_with_dedup_deferred` calls before
    /// blocking on the oldest handle. When disabled, the worker drains
    /// every issued handle immediately, preserving synchronous pacing.
    /// This flag and `metadb.commit_deferred_outcomes_enabled` must
    /// both be true before pipelining changes runtime behavior.
    #[serde(default = "default_commit_worker_deferred_outcomes")]
    pub commit_worker_deferred_outcomes: bool,
    /// Maximum number of in-flight deferred commits a passthrough
    /// commit worker keeps queued before blocking on the oldest. Has
    /// no effect when `commit_worker_deferred_outcomes = false`
    /// (worker still issues + drains one at a time). Default 4
    /// matches the plan's per-volume FIFO budget.
    #[serde(default = "default_commit_worker_pipeline_depth")]
    pub commit_worker_pipeline_depth: usize,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EngineConfig {
    /// Number of zones (default 4)
    #[serde(default = "default_zone_count")]
    pub zone_count: u32,
    /// Blocks per zone (default 256)
    #[serde(default = "default_zone_size_blocks")]
    pub zone_size_blocks: u64,
    /// ABSOLUTE cap on the wall time `Engine::open` will spend draining any
    /// buffer entries that exist past the last checkpoint before accepting
    /// client IO. Post-WAL, the buffer ring is the only durable record of
    /// commits between checkpoints, so a graceful start MUST replay them
    /// through the flush pipeline.
    ///
    /// **Default 0 = no absolute cap**: replay runs as long as it keeps making
    /// progress and only fails when it stalls (see
    /// `recovery_stall_timeout_ms`). A constant here can never be right — ring
    /// capacity and replay rate are independent, and a ring holding ~1.16 M
    /// entries needs ~15 min at the measured ~1300 entries/s, so every constant
    /// small enough to bound a hang was also small enough to abort a healthy
    /// replay. Set non-zero only when you need a hard bound on open time and
    /// accept that hitting it refuses the open.
    #[serde(default = "default_recovery_timeout_ms")]
    pub recovery_timeout_ms: u64,
    /// Engine-open replay gives up once the pending count has not decreased for
    /// this long — the "entries are genuinely stuck" detector that replaces the
    /// absolute cap. Default 60000 ms. 0 falls back to
    /// `recovery_timeout_ms` (or 60 s when that is also 0).
    #[serde(default = "default_drain_stall_timeout_ms")]
    pub recovery_stall_timeout_ms: u64,
    /// ABSOLUTE cap on the graceful-shutdown buffer drain. **Default 0 = no
    /// cap** (progress-gated, see `shutdown_drain_stall_timeout_ms`).
    ///
    /// This was a hardcoded 60 s whose result was discarded, so a `stop` under
    /// load abandoned hundreds of thousands of entries, still stamped the LV3
    /// superblock clean, and reported success — handing the whole backlog to the
    /// startup replay, which is the half that hard-fails. A drain that does not
    /// finish now leaves the ring dirty and fails the shutdown loudly.
    #[serde(default = "default_shutdown_drain_timeout_ms")]
    pub shutdown_drain_timeout_ms: u64,
    /// Graceful-shutdown drain gives up once the pending count has not
    /// decreased for this long. Default 60000 ms. 0 falls back to
    /// `shutdown_drain_timeout_ms` (or 60 s when that is also 0).
    #[serde(default = "default_drain_stall_timeout_ms")]
    pub shutdown_drain_stall_timeout_ms: u64,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            zone_count: default_zone_count(),
            zone_size_blocks: default_zone_size_blocks(),
            recovery_timeout_ms: default_recovery_timeout_ms(),
            recovery_stall_timeout_ms: default_drain_stall_timeout_ms(),
            shutdown_drain_timeout_ms: default_shutdown_drain_timeout_ms(),
            shutdown_drain_stall_timeout_ms: default_drain_stall_timeout_ms(),
        }
    }
}

fn default_recovery_timeout_ms() -> u64 {
    0
}

fn default_shutdown_drain_timeout_ms() -> u64 {
    0
}

fn default_drain_stall_timeout_ms() -> u64 {
    60_000
}

impl Default for FlushConfig {
    fn default() -> Self {
        Self {
            compress_workers: default_compress_workers(),
            shared_compress_pool: false,
            compress_pool_workers: 0,
            shared_cleanup_pool: false,
            cleanup_pool_workers: 0,
            shared_coalesce_pool: false,
            coalesce_pool_workers: 0,
            coalesce_max_raw_bytes: default_coalesce_max_raw_bytes(),
            coalesce_max_lbas: default_coalesce_max_lbas(),
            compress_fill_stripe: false,
            min_compression_savings_pct: default_min_compression_savings_pct(),
            skip_fully_superseded: default_skip_fully_superseded(),
            buffer_write_window_ms: 0,
            buffer_write_window_pressure_pct: 0,
            buffer_write_window_physical_pressure_pct: 0,
            buffer_write_window_payload_pressure_pct: 0,
            foreground_flush_target_p99_ms: default_foreground_flush_target_p99_ms(),
            foreground_flush_active_mib_s: 0,
            foreground_flush_min_mib_s: 0,
            foreground_flush_max_mib_s: 0,
            foreground_flush_burst_mib: 0,
            foreground_flush_recovery_pct: 0,
            foreground_flush_emergency_pct: 0,
            packed_meta_batch_max_lbas: default_packed_meta_batch_max_lbas(),
            stripe_run_max_stripes: default_stripe_run_max_stripes(),
            commit_workers_per_volume: default_commit_workers_per_volume(),
            commit_target_lbas_per_tx: default_commit_target_lbas_per_tx(),
            commit_coalesce_lba_budget: default_commit_coalesce_lba_budget(),
            commit_retain_tail: false,
            commit_coalesce_timeout_us: default_commit_coalesce_timeout_us(),
            packed_commit_try_drain_lba_budget: default_packed_commit_try_drain_lba_budget(),
            writer_read_active_batch_size: default_writer_read_active_batch_size(),
            writer_read_active_batch_target_units: 0,
            writer_read_active_batch_coalesce_us: 0,
            writer_batch_target_bytes: 0,
            commit_worker_deferred_outcomes: default_commit_worker_deferred_outcomes(),
            commit_worker_pipeline_depth: default_commit_worker_pipeline_depth(),
        }
    }
}

fn default_compress_workers() -> usize {
    2 // per flush lane (1 lane per buffer shard)
}
fn default_coalesce_max_raw_bytes() -> usize {
    131072 // 128KB
}
fn default_coalesce_max_lbas() -> u32 {
    32
}
fn default_min_compression_savings_pct() -> u8 {
    12
}
fn default_skip_fully_superseded() -> bool {
    true
}
fn default_foreground_flush_target_p99_ms() -> u64 {
    100
}
fn default_packed_meta_batch_max_lbas() -> usize {
    DEFAULT_PACKED_META_BATCH_LBA_LIMIT
}
/// One stripe per LV3 op — the shipped shape. Design D1 is opt-in until the box
/// A/B says otherwise, and it is IPC-flippable (`stripe-run`) so that decision
/// needs no rebuild.
fn default_stripe_run_max_stripes() -> u32 {
    1
}
fn default_commit_workers_per_volume() -> usize {
    8
}
fn default_commit_target_lbas_per_tx() -> usize {
    TARGET_OPS_PER_COMMIT
}
fn default_commit_coalesce_lba_budget() -> usize {
    16_384
}
fn default_commit_coalesce_timeout_us() -> u64 {
    0
}
fn default_packed_commit_try_drain_lba_budget() -> usize {
    0
}
fn default_writer_read_active_batch_size() -> usize {
    crate::buffer::flush::BufferFlusher::WRITER_BATCH_SIZE_READ_ACTIVE
}
fn default_commit_worker_deferred_outcomes() -> bool {
    // Production default. Paired with the metadb-side
    // `commit_deferred_outcomes_enabled`; flipping either alone leaves
    // the pipeline draining each handle inline.
    true
}
fn default_commit_worker_pipeline_depth() -> usize {
    4
}
fn default_zone_count() -> u32 {
    4
}
fn default_zone_size_blocks() -> u64 {
    256
}
fn default_block_cache_mb() -> usize {
    256
}
fn default_index_pin_mb() -> usize {
    1024
}
fn default_lsm_bloom_bits_per_entry() -> u32 {
    10
}
fn default_metadb_checkpoint_interval_ms() -> u64 {
    5_000
}
fn default_metadb_group_commit_timeout_us() -> u64 {
    1
}
fn default_metadb_wal_async_group_commit_window_us() -> u64 {
    // Match metadb's own default; opt-in tuning lives in nvme-detailed.toml.
    1000
}
fn default_metadb_journal_mode() -> MetadbJournalMode {
    // Phase D cutover complete: metadb has no WAL of its own anymore;
    // the LV2 buffer ring + lifecycle journal are the sole durability
    // records. `Wal` / `Shadow` are retained in the enum so existing
    // TOML files parse, but they are force-overridden to `Buffer` by
    // `meta/backend/metadb.rs` since the metadb crate only supports
    // Buffer mode.
    MetadbJournalMode::Buffer
}
fn default_metadb_flush_dirty_pages_threshold() -> u64 {
    // 2026-05-15 nvme-box sweep: 100k caps single-flush sample size
    // so dirty work is drained continuously rather than in
    // multi-second bursts. buffer_volatile_payload dropped 12.3 GB →
    // 0.59 GB at this threshold. Set to 0 to disable.
    100_000
}
fn default_metadb_flush_dirty_pages_target() -> u64 {
    // Default 0 = streaming writeback target gate disabled, preserves
    // status quo (writeback worker, when enabled, runs whenever
    // per-shard `l2p_writeback_min_dirty_pages` is met). Operators
    // pairing this with `l2p_writeback_enabled = true` typically set
    // target ≈ threshold / 3 (e.g. 100_000 with threshold 300_000)
    // so the writeback worker drains the steady backlog before the
    // apply-gate-holding checkpoint trigger fires.
    0
}
fn default_metadb_io_submitter_bg_inflight_cap() -> u64 {
    // 1024 ≈ 6 % of SQ_ENTRIES=16384 in metadb's IoSubmitter. Below
    // this the bg admission gate is invisible (sync ops always have
    // headroom); above it bg ops park in the submitter's deferred
    // queue. 0 disables the cap.
    1024
}
fn default_metadb_async_reclaim_enabled() -> bool {
    // Reclaim is post-manifest maintenance and must not delay BFG durability.
    // The worker is page-store-only, retryable, and background-priority;
    // lineage GC runs on its separate Db-aware path.
    true
}
fn default_metadb_async_reclaim_max_pages_per_cycle() -> u64 {
    // 4 096 (559ceff, a tail-latency pass) capped reclaim at ~26-30k pages/s
    // (~56 ms per cycle + the 50 ms park). Since every refcount condense became
    // copy-on-write (~400k pages superseded per condense on top of the L2P
    // churn), that cap let the deferred backlog empty the free list and the
    // meta LD hit CapacityExhausted (box 2026-10-16). The per-cycle O(n) cost it
    // was guarding against is gone (V12 free stack).
    65_536
}
fn default_metadb_async_reclaim_idle_interval_ms() -> u64 {
    50
}
fn default_metadb_lineage_gc_enabled() -> bool {
    // ON. The FreePbas-emitting Lineage GC driver is the sole production
    // trigger for PBA reclaim under rc-neutral writes; without it
    // dead-list chains grow without bound (gc_lineage_freed_blocks=0,
    // allocator slowly exhausts). Independent of async_reclaim_enabled,
    // which gates a different worker (page_store deferred_free) that is OFF
    // for an unrelated refcount-underflow reason.
    true
}
fn default_metadb_lineage_gc_interval_ms() -> u64 {
    1000
}
fn default_metadb_lineage_gc_max_cycles_per_wake() -> usize {
    256
}
fn default_metadb_lineage_gc_drop_dedup_shared() -> bool {
    // ON for onyx. onyx promotes no clone, so every rc>0 dead-list
    // record is a dedup-membership PBA reclaimed by the dedup orphan-reclaim
    // path; dropping the redundant record lets lineage GC advance the head and
    // surface the rc==0 exclusive siblings (the reclaim-lag fix). Set to false
    // only if onyx ever promotes clones.
    true
}
fn default_metadb_flush_select_budget() -> u64 {
    // Default OFF — every flush samples every shard.
    //
    // 2026-05-15 nvme-box A/B with budget=100_000 (matching the
    // threshold trigger): partial sample correctly capped sample /
    // IO / reclaim max (sample_max 13.1 s → 0.6 s; meta_io
    // batch_bytes 4.9 GB → 390 MB), but backend throughput stayed
    // single-outstanding-dispatcher-bound at ~1.5 flushes/s and the
    // unlogged-commit buffer reclaim path got pinned by
    // `min(per-shard last_flushed_lsn)` not advancing (cold shards
    // never get re-flushed, so `manifest.checkpoint_lsn` lags).
    // Result: READ IOPS -8.5 %, buffer_volatile 0.6 GB → 32 GB.
    // Disabling `unlogged_flush_commits` didn't help — WAL fsync
    // became the new bottleneck (buffer 42 GB, IOPS -14 %).
    //
    // The infrastructure is sound (495 tests pass, 0 CRC /
    // corruption, recovery via per-shard idempotent apply) and the
    // knob remains exposed so configurations that DO benefit from
    // partial sampling (e.g. workloads where most shards are cold,
    // or where the embedder doesn't gate buffer reclaim on
    // checkpoint LSN) can enable it. Set to a positive value to
    // activate.
    0
}
fn default_block_size() -> u32 {
    4096
}
fn default_compression() -> CompressionAlgo {
    CompressionAlgo::Lz4
}
fn default_buffer_capacity_mb() -> usize {
    16384
}
fn default_flush_watermark_pct() -> u8 {
    80
}
fn default_compress_log() -> bool {
    true
}
fn default_pace_log_space() -> bool {
    true
}
fn default_no_space_wait_secs() -> u64 {
    60
}
fn default_group_commit_wait_us() -> u64 {
    // Under load the next batch builds up while the lane writes; at low load a
    // window only adds latency (box 2026-10-26: QD1 write 245 -> 100 us).
    0
}
fn default_buffer_shards() -> usize {
    4
}
fn default_stage_reorder_enabled() -> bool {
    true
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ServiceConfig {
    /// Unix socket path for IPC (stop command, status queries)
    #[serde(default = "default_socket_path")]
    pub socket_path: PathBuf,
    /// Startup-only CPU set for the direct-IO data-plane API. Accepts Linux
    /// CPU-list syntax such as `"2"` or `"2,4-5"`. In NUMA confine mode,
    /// background roles are kept off this set while normal foreground roles
    /// retain their full CPU pool. Empty uses the normal foreground
    /// (`ThreadRole::Ublk`) placement policy. Changing this value requires a
    /// service restart.
    #[serde(default)]
    pub direct_io_cpus: String,
    /// Override the direct-IO submit pool's thread count (shared-pool mode
    /// only — see `direct_io::SubmitLanes::start`). 0 (default) preserves
    /// the historical behavior of sizing this pool identically to the
    /// unrelated ublk-frontend pool (`ublk.nr_queues * ublk.queue_workers`,
    /// 128 on the canonical box config) — this pool serves the separate
    /// `<socket>.io` benchmark IPC protocol (`onyx-fio-engine`/
    /// `engine_bench`), not real ublk block IO, and a pure-ublk fio run
    /// never connects to it (`cpu_oversubscription_is_the_real_wake_floor`
    /// memory flagged these 128 threads as a candidate idle-thread-count
    /// contributor worth measuring directly rather than assuming). Set to a
    /// smaller value (e.g. 32) to A/B whether this idle pool's thread count
    /// actually affects the 44-core scheduling contention measured for the
    /// engine's other thread groups.
    #[serde(default)]
    pub direct_io_workers: usize,
}

impl ServiceConfig {
    pub fn direct_io_cpu_set(&self) -> OnyxResult<Vec<usize>> {
        crate::numa::parse_cpu_list_checked(&self.direct_io_cpus).map_err(|error| {
            OnyxError::Config(format!(
                "invalid service.direct_io_cpus {:?}: {error}",
                self.direct_io_cpus
            ))
        })
    }
}

impl Default for ServiceConfig {
    fn default() -> Self {
        Self {
            socket_path: default_socket_path(),
            direct_io_cpus: String::new(),
            direct_io_workers: 0,
        }
    }
}

fn default_socket_path() -> PathBuf {
    PathBuf::from("/var/run/onyx-storage.sock")
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct HaConfig {
    /// Whether HA heartbeat is enabled (default false).
    #[serde(default)]
    pub enabled: bool,
    /// Node identifier for this engine instance (default 0).
    #[serde(default)]
    pub node_id: u64,
    /// Heartbeat write interval in milliseconds (default 3000).
    #[serde(default = "default_heartbeat_interval_ms")]
    pub heartbeat_interval_ms: u64,
    /// Lease duration in seconds for HA lock (default 30).
    #[serde(default = "default_lease_duration_secs")]
    pub lease_duration_secs: u64,
}

impl Default for HaConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            node_id: 0,
            heartbeat_interval_ms: default_heartbeat_interval_ms(),
            lease_duration_secs: default_lease_duration_secs(),
        }
    }
}

fn default_heartbeat_interval_ms() -> u64 {
    3000
}
fn default_lease_duration_secs() -> u64 {
    30
}

/// Optional CPU affinity layout. All fields accept Linux CPU-list syntax such
/// as `"0-7,16-23"`. Empty fields leave that role unbound.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ThreadingConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub ublk_cpus: String,
    #[serde(default)]
    pub read_pool_cpus: String,
    #[serde(default)]
    pub buffer_sync_cpus: String,
    #[serde(default)]
    pub flusher_coalesce_cpus: String,
    #[serde(default)]
    pub flusher_dedup_cpus: String,
    #[serde(default)]
    pub flusher_compress_cpus: String,
    #[serde(default)]
    pub flusher_writer_cpus: String,
    #[serde(default)]
    pub flusher_cleanup_cpus: String,
    #[serde(default)]
    pub metadb_wal_cpus: String,
    #[serde(default)]
    pub metadb_l2p_apply_cpus: String,
    #[serde(default)]
    pub metadb_refcount_apply_cpus: String,
    #[serde(default)]
    pub metadb_dedup_apply_cpus: String,
    #[serde(default)]
    pub metadb_checkpoint_cpus: String,
    /// CPU set for the metadb refcount drainer threads (one per
    /// refcount shard). The drainer absorbs `RcShard.delta_active`
    /// into a sealed-page overlay outside `apply_gate.write()`; pin
    /// it to a small same-NUMA CPU set so its working set stays in
    /// L2/L3 next to the apply lanes. Leave empty to inherit the OS
    /// default — correctness unaffected, but the drainer can be
    /// starved on a busy box and the in-gate fallback rises.
    #[serde(default)]
    pub metadb_refcount_drainer_cpus: String,
    /// CPU set for the metadb L2P compactor (single serial thread).
    /// Pin to 1–2 CPUs on the same NUMA node as `metadb_l2p_apply`
    /// to keep its working set local; without pinning the kernel
    /// scheduler can co-locate the compactor on an apply-lane CPU
    /// during a flush window and push apply-lane exec tails up.
    /// Leave empty to inherit the OS default.
    #[serde(default)]
    pub metadb_l2p_compactor_cpus: String,
    /// CPU set for the metadb io_uring submitter threads. With
    /// `io_submitter_pool_size > 1`, each submitter pins to
    /// `cpus[ordinal % len]` so the kernel mq-block layer routes
    /// each submitter's IO to a distinct NVMe hardware queue. Leave
    /// empty to inherit the OS default (only safe when pool=1).
    #[serde(default)]
    pub metadb_io_submitter_cpus: String,
    /// CPU set for the onyx per-volume commit workers (one channel
    /// per `hash(vol_id) % NUM_COMMIT_WORKERS`). Each commit_worker
    /// calls `tx.commit_with_outcomes` so it benefits from sharing
    /// a NUMA node with `metadb_l2p_apply` / `metadb_refcount_apply`
    /// — the previous default of borrowing `flusher_writer`'s CPUs
    /// crossed sockets on the v4 layout and added ~0.5–1 ms /
    /// commit of cache-line bounce. Leave empty to inherit the
    /// previous behaviour (commit workers fall back to
    /// `flusher_writer_cpus`).
    #[serde(default)]
    pub commit_worker_cpus: String,
    #[serde(default)]
    pub background_cpus: String,
}

impl Default for ThreadingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            ublk_cpus: String::new(),
            read_pool_cpus: String::new(),
            buffer_sync_cpus: String::new(),
            flusher_coalesce_cpus: String::new(),
            flusher_dedup_cpus: String::new(),
            flusher_compress_cpus: String::new(),
            flusher_writer_cpus: String::new(),
            flusher_cleanup_cpus: String::new(),
            metadb_wal_cpus: String::new(),
            metadb_l2p_apply_cpus: String::new(),
            metadb_refcount_apply_cpus: String::new(),
            metadb_dedup_apply_cpus: String::new(),
            metadb_checkpoint_cpus: String::new(),
            metadb_refcount_drainer_cpus: String::new(),
            metadb_l2p_compactor_cpus: String::new(),
            metadb_io_submitter_cpus: String::new(),
            commit_worker_cpus: String::new(),
            background_cpus: String::new(),
        }
    }
}

fn default_nr_queues() -> u16 {
    4
}
fn default_queue_depth() -> u16 {
    128
}
fn default_io_buf_bytes() -> u32 {
    1024 * 1024
}
fn default_queue_workers() -> usize {
    1
}
fn default_shared_io_workers() -> bool {
    true
}

// OnyxConfig::load and should_standby are defined in the impl block above.

#[cfg(test)]
mod service_config_tests {
    use super::*;
    use std::io::Write;

    /// The admission pool ships OFF, like the other three flusher pools did
    /// before they earned their way into `config/nvme-chunklet.toml`. A default
    /// flip would change the shape of the drain stage on every deployment
    /// without a measurement behind it.
    #[test]
    fn shared_coalesce_pool_defaults_to_off() {
        let config: OnyxConfig = toml::from_str("").unwrap();
        assert!(!config.flush.shared_coalesce_pool);
        assert_eq!(config.flush.coalesce_pool_workers, 0);
    }

    #[test]
    fn shared_coalesce_pool_knobs_deserialize_independently() {
        let config: OnyxConfig = toml::from_str(
            r#"
                [flush]
                shared_coalesce_pool = true
                coalesce_pool_workers = 6
            "#,
        )
        .unwrap();
        assert!(config.flush.shared_coalesce_pool);
        assert_eq!(config.flush.coalesce_pool_workers, 6);

        // Enabling the pool without sizing it must stay legal: 0 means "use
        // the built-in default", not "run zero drivers".
        let unsized_pool: OnyxConfig = toml::from_str(
            r#"
                [flush]
                shared_coalesce_pool = true
            "#,
        )
        .unwrap();
        assert!(unsized_pool.flush.shared_coalesce_pool);
        assert_eq!(unsized_pool.flush.coalesce_pool_workers, 0);
    }

    #[test]
    fn recovery_priority_is_medium_unless_set() {
        let parse = |text: &str| toml::from_str::<OnyxConfig>(text).map(|config| config.chunklet);
        let config = parse("").unwrap();
        assert_eq!(config.recovery_priority, RecoveryPriority::Medium);
        assert!(config.keep_recovery_room);
        let config = parse("[chunklet]\nrecovery_priority = \"low\"").unwrap();
        assert_eq!(config.recovery_priority, RecoveryPriority::Low);
        let err = parse("[chunklet]\nrecovery_priority = \"fast\"").unwrap_err();
        assert!(err.to_string().contains("not low, medium or high"), "{err}");
    }

    /// Omitting `[cores]` must keep every role in the shared set, so the
    /// budget is a mechanism before it is a policy.
    #[test]
    fn cores_dedications_default_to_none() {
        let config: OnyxConfig = toml::from_str("").unwrap();
        assert_eq!(config.cores.lv3_dedicated_cores, 0);
        assert_eq!(config.cores.lv2_dedicated_cores, 0);
        // The wait-class fence is off by default too, so `[cores]`-less
        // configs keep every group in the shared set.
        assert_eq!(config.cores.wait_class_cores, 0);
        assert!(config.cores.wait_class_groups.is_empty());
    }

    /// The fence's group list is a subset knob, and an empty string has to mean
    /// "all four" — otherwise setting only `wait_class_cores` would fence
    /// nothing while reporting a fence.
    #[test]
    fn wait_class_fence_knobs_deserialize_and_default_to_all_groups() {
        let config: OnyxConfig = toml::from_str(
            r#"
                [cores]
                wait_class_cores = 4
            "#,
        )
        .unwrap();
        assert_eq!(config.cores.wait_class_cores, 4);
        assert_eq!(
            crate::affinity::parse_wait_class_groups(&config.cores.wait_class_groups).unwrap(),
            crate::affinity::WaitClassGroup::ALL.to_vec()
        );

        let subset: OnyxConfig = toml::from_str(
            r#"
                [cores]
                wait_class_cores = 3
                wait_class_groups = "metadb-apply,metaio"
            "#,
        )
        .unwrap();
        assert_eq!(
            crate::affinity::parse_wait_class_groups(&subset.cores.wait_class_groups).unwrap(),
            vec![
                crate::affinity::WaitClassGroup::MetadbApply,
                crate::affinity::WaitClassGroup::MetaIo
            ]
        );
    }

    #[test]
    fn cores_dedicated_core_knobs_deserialize_independently() {
        let config: OnyxConfig = toml::from_str(
            r#"
                [cores]
                lv3_dedicated_cores = 1
                lv2_dedicated_cores = 5
            "#,
        )
        .unwrap();
        assert_eq!(config.cores.lv3_dedicated_cores, 1);
        assert_eq!(config.cores.lv2_dedicated_cores, 5);

        // One set, the other still defaulted.
        let only_lv2: OnyxConfig = toml::from_str(
            r#"
                [cores]
                lv2_dedicated_cores = 5
            "#,
        )
        .unwrap();
        assert_eq!(only_lv2.cores.lv2_dedicated_cores, 5);
        assert_eq!(only_lv2.cores.lv3_dedicated_cores, 0);
    }

    #[test]
    fn service_direct_io_cpus_defaults_to_unset() {
        let config: OnyxConfig = toml::from_str("").unwrap();
        assert!(config.service.direct_io_cpus.is_empty());
    }

    #[test]
    fn parallel_l2p_drain_workers_default_bounded_and_accept_legacy_zero() {
        let default_config: OnyxConfig = toml::from_str("").unwrap();
        assert!(default_config.meta.parallel_l2p_drain_enabled);
        assert_eq!(default_config.meta.parallel_l2p_drain_workers, 8);

        let legacy: OnyxConfig = toml::from_str(
            r#"
                [meta]
                parallel_l2p_drain_workers = 0
            "#,
        )
        .unwrap();
        assert_eq!(legacy.meta.parallel_l2p_drain_workers, 0);
    }

    #[test]
    fn l2p_buffer_default_uses_validated_global_bfg_budget() {
        let config: OnyxConfig = toml::from_str("").unwrap();
        assert_eq!(config.meta.l2p_buffer_soft_entries, 4_000_000);
    }

    #[test]
    fn service_direct_io_cpus_deserializes_linux_cpu_list() {
        let config: OnyxConfig = toml::from_str(
            r#"
                [service]
                direct_io_cpus = "2,4-5"
            "#,
        )
        .unwrap();
        assert_eq!(config.service.direct_io_cpus, "2,4-5");
        assert_eq!(config.service.direct_io_cpu_set().unwrap(), vec![2, 4, 5]);
    }

    #[test]
    fn service_direct_io_cpus_rejects_invalid_cpu_list() {
        let config: OnyxConfig = toml::from_str(
            r#"
                [service]
                direct_io_cpus = "2,bad"
            "#,
        )
        .unwrap();
        assert!(matches!(
            config.service.direct_io_cpu_set(),
            Err(OnyxError::Config(_))
        ));
    }

    #[test]
    fn lv2_prepared_queue_depth_defaults_to_auto_and_accepts_explicit_value() {
        let default_config: OnyxConfig = toml::from_str("").unwrap();
        assert_eq!(default_config.buffer.lv2_prepared_queue_depth_per_lane, 0);

        let configured: OnyxConfig = toml::from_str(
            r#"
                [buffer]
                lv2_prepared_queue_depth_per_lane = 4
            "#,
        )
        .unwrap();
        assert_eq!(configured.buffer.lv2_prepared_queue_depth_per_lane, 4);
    }

    #[test]
    fn stage_reorder_defaults_on_and_accepts_explicit_disable() {
        let default_config: OnyxConfig = toml::from_str("").unwrap();
        assert!(default_config.buffer.stage_reorder_enabled);

        let existing_buffer_config: OnyxConfig = toml::from_str(
            r#"
                [buffer]
                shards = 16
            "#,
        )
        .unwrap();
        assert!(existing_buffer_config.buffer.stage_reorder_enabled);

        let configured: OnyxConfig = toml::from_str(
            r#"
                [buffer]
                stage_reorder_enabled = false
            "#,
        )
        .unwrap();
        assert!(!configured.buffer.stage_reorder_enabled);
    }

    /// The three LV3 batcher knobs have to be sweepable together: the window and
    /// the executor count cap each other (a short window multiplies batch
    /// frequency until producers queue on the fixed executors).
    #[test]
    fn lv3_batch_knobs_default_to_compiled_values_and_parse_together() {
        let default_config: OnyxConfig = toml::from_str("").unwrap();
        assert_eq!(default_config.storage.lv3_batch_coalesce_us, 0);
        assert_eq!(default_config.storage.lv3_batch_target_bytes, 0);
        assert_eq!(default_config.storage.lv3_batch_executors, 0);

        let configured: OnyxConfig = toml::from_str(
            r#"
                [storage]
                lv3_batch_coalesce_us = 200
                lv3_batch_executors = 12
            "#,
        )
        .unwrap();
        assert_eq!(configured.storage.lv3_batch_coalesce_us, 200);
        assert_eq!(configured.storage.lv3_batch_executors, 12);
        // Unset knobs must stay on the compiled default rather than zeroing the
        // byte target, which would make every batch dispatch immediately.
        assert_eq!(configured.storage.lv3_batch_target_bytes, 0);
    }

    /// The concurrency pair: a smaller byte target cuts one producer request into
    /// several independent device calls, and the floor keeps early dispatch from
    /// releasing a fragment. `0` on the floor must mean "derive from the target",
    /// not "no floor" — that difference is the whole 2026-08-14 regression.
    #[test]
    #[serial_test::serial]
    fn lv3_batch_min_dispatch_floor_defaults_to_the_byte_target() {
        let default_config: OnyxConfig = toml::from_str("").unwrap();
        assert_eq!(default_config.storage.lv3_batch_min_dispatch_bytes, 0);

        let configured: OnyxConfig = toml::from_str(
            r#"
                [storage]
                lv3_batch_target_bytes = 1048576
                lv3_batch_min_dispatch_bytes = 1048576
                lv3_batch_idle_dispatch = true
            "#,
        )
        .unwrap();
        assert_eq!(configured.storage.lv3_batch_target_bytes, 1_048_576);
        assert_eq!(configured.storage.lv3_batch_min_dispatch_bytes, 1_048_576);

        use crate::io::engine::{lv3_batch_tuning, set_lv3_batch_tuning};
        let (coalesce, target, executors, idle, _) = lv3_batch_tuning();
        // `0` derives the floor as HALF the byte target — a chunk lands just
        // under the target, so a floor equal to it would be unreachable.
        set_lv3_batch_tuning(0, 1_048_576, 0, true, 0);
        assert_eq!(lv3_batch_tuning().4, 524_288);
        // An explicit floor wins over the derivation.
        set_lv3_batch_tuning(0, 1_048_576, 0, true, 4096);
        assert_eq!(lv3_batch_tuning().4, 4096);
        set_lv3_batch_tuning(coalesce, target, executors, idle, 0);
    }

    /// The writer lane's read-active targets are what a mixed workload actually
    /// runs on, so they have to be both configurable and live-settable.
    #[test]
    #[serial_test::serial]
    fn writer_batch_targets_default_to_compiled_values_and_round_trip() {
        let default_config: OnyxConfig = toml::from_str("").unwrap();
        assert_eq!(
            default_config
                .flush
                .writer_read_active_batch_target_units,
            0
        );
        assert_eq!(default_config.flush.writer_read_active_batch_coalesce_us, 0);
        assert_eq!(default_config.flush.writer_batch_target_bytes, 0);

        let configured: OnyxConfig = toml::from_str(
            r#"
                [flush]
                writer_read_active_batch_target_units = 256
                writer_read_active_batch_coalesce_us = 2000
                writer_batch_target_bytes = 1048576
            "#,
        )
        .unwrap();
        assert_eq!(configured.flush.writer_read_active_batch_target_units, 256);
        assert_eq!(configured.flush.writer_read_active_batch_coalesce_us, 2000);
        assert_eq!(configured.flush.writer_batch_target_bytes, 1_048_576);

        use crate::buffer::flush::{set_writer_batch_tuning, writer_batch_tuning};
        let (units, coalesce_us, bytes) = writer_batch_tuning();
        assert_eq!(
            set_writer_batch_tuning(0, 0, 0),
            (32, 250, 0),
            "0 restores the compiled read-active target and deadline"
        );
        assert_eq!(
            set_writer_batch_tuning(256, 2000, 1_048_576),
            (256, 2000, 1_048_576)
        );
        set_writer_batch_tuning(units, coalesce_us, bytes);
    }

    /// Design D's two knobs default OFF — that is what makes the box A/B a
    /// comparison against the shipped shape rather than against another new path —
    /// and the width cap is clamped to chunklet's per-drive merge window so the
    /// value the engine reports back over IPC is the value in force.
    #[test]
    fn stripe_run_knobs_default_off_and_clamp() {
        let default_config: OnyxConfig = toml::from_str("").unwrap();
        assert_eq!(default_config.flush.stripe_run_max_stripes, 1);
        assert!(!default_config.storage.stripe_refill_width_bias);
        assert!(default_config.storage.lane_affine_regions);

        let configured: OnyxConfig = toml::from_str(
            r#"
                [flush]
                stripe_run_max_stripes = 32

                [storage]
                stripe_refill_width_bias = true
            "#,
        )
        .unwrap();
        assert_eq!(configured.flush.stripe_run_max_stripes, 32);
        assert!(configured.storage.stripe_refill_width_bias);

        use crate::buffer::flush::{
            set_stripe_run_max_stripes, stripe_run_env_override, stripe_run_max_stripes,
            MAX_STRIPE_RUN_STRIPES,
        };
        if stripe_run_env_override().is_some() {
            // The whole-suite bundling arm pins the width; the setter is still
            // exercised by the run without the override.
            return;
        }
        let restore = stripe_run_max_stripes();
        assert_eq!(
            set_stripe_run_max_stripes(0),
            1,
            "0 means one stripe per op"
        );
        assert_eq!(set_stripe_run_max_stripes(32), 32);
        assert_eq!(stripe_run_max_stripes(), 32);
        assert_eq!(
            set_stripe_run_max_stripes(u32::MAX),
            MAX_STRIPE_RUN_STRIPES,
            "past chunklet's 256 KiB/drive merge window a wider bundle just splits"
        );
        set_stripe_run_max_stripes(restore);
    }

    #[test]
    fn units_larger_than_a_mapping_has_room_for_are_refused() {
        let mut config = OnyxConfig::default();
        config.flush.coalesce_max_raw_bytes = 1 << 20;
        config.flush.coalesce_max_lbas = 256;
        assert!(config.validate().is_err());
        config.flush.coalesce_max_lbas = 255;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn gc_thresholds_are_parts_of_a_unit() {
        let mut config = OnyxConfig::default();
        for (ratio, good) in [(0.0, true), (0.25, true), (1.0, true), (7.0, false), (-0.1, false)] {
            config.gc.dead_ratio_threshold = ratio;
            assert_eq!(config.validate().is_ok(), good, "{ratio}");
        }
    }

    #[test]
    fn chunklet_write_scheduler_validation_rejects_partial_or_invalid_shares() {
        let mut config = OnyxConfig::default();
        config.chunklet.write_foreground_active = 1;
        assert!(config.validate().is_err());

        config.chunklet.enabled = true;
        config.chunklet.write_max_active = 4;
        config.chunklet.write_lv3_active = 1;
        config.chunklet.write_meta_active = 0;
        assert!(config.validate().is_err());

        config.chunklet.write_meta_active = 1;
        assert!(config.validate().is_ok());

        config.chunklet.write_foreground_active = 2;
        assert!(config.validate().is_ok());

        config.chunklet.write_foreground_active = 3;
        assert!(config.validate().is_err());
    }

    #[test]
    fn config_load_rejects_invalid_chunklet_write_scheduler() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(
            file,
            r#"
                [chunklet]
                enabled = true
                write_max_active = 24
                write_foreground_active = 9
                write_lv3_active = 6
                write_meta_active = 10
            "#
        )
        .unwrap();
        assert!(OnyxConfig::load(file.path()).is_err());
    }

    #[test]
    fn chunklet_pd_write_scheduler_defaults_parse_and_validate_independently() {
        let default_config: OnyxConfig = toml::from_str("").unwrap();
        assert_eq!(default_config.chunklet.pd_write_foreground_workers, 0);
        assert_eq!(default_config.chunklet.pd_write_background_workers, 0);
        assert_eq!(default_config.chunklet.pd_write_max_active_blocks, 0);
        assert_eq!(default_config.chunklet.pd_write_foreground_min_blocks, 0);
        assert_eq!(default_config.chunklet.pd_write_lv3_min_blocks, 0);
        assert_eq!(default_config.chunklet.pd_write_meta_min_blocks, 0);
        assert_eq!(default_config.chunklet.pd_write_maintenance_min_blocks, 0);

        let configured: OnyxConfig = toml::from_str(
            r#"
                [chunklet]
                enabled = true
                pd_write_max_active_blocks = 512
                pd_write_foreground_min_blocks = 32
                pd_write_lv3_min_blocks = 128
                pd_write_meta_min_blocks = 64
                pd_write_maintenance_min_blocks = 8
            "#,
        )
        .unwrap();
        assert_eq!(configured.chunklet.write_max_active, 0);
        assert_eq!(configured.chunklet.pd_write_max_active_blocks, 512);
        assert!(configured.validate().is_ok());
    }

    #[test]
    fn chunklet_pd_write_scheduler_rejects_orphaned_or_excess_minimums() {
        let mut config = OnyxConfig::default();
        config.chunklet.pd_write_lv3_min_blocks = 1;
        assert!(config.validate().is_err());

        config.chunklet.enabled = true;
        config.chunklet.pd_write_max_active_blocks = 8;
        config.chunklet.pd_write_foreground_min_blocks = 1;
        config.chunklet.pd_write_lv3_min_blocks = 3;
        config.chunklet.pd_write_meta_min_blocks = 3;
        config.chunklet.pd_write_maintenance_min_blocks = 1;
        assert!(config.validate().is_ok());

        config.chunklet.pd_write_maintenance_min_blocks = 2;
        assert!(config.validate().is_err());
    }

    #[test]
    fn chunklet_pd_write_scheduler_rejects_any_zero_class_minimum() {
        let mut config = OnyxConfig::default();
        config.chunklet.enabled = true;
        config.chunklet.pd_write_max_active_blocks = 8;
        config.chunklet.pd_write_foreground_min_blocks = 1;
        config.chunklet.pd_write_lv3_min_blocks = 3;
        config.chunklet.pd_write_meta_min_blocks = 3;
        config.chunklet.pd_write_maintenance_min_blocks = 1;
        assert!(config.validate().is_ok());

        config.chunklet.pd_write_foreground_min_blocks = 0;
        assert!(config.validate().is_err());
        config.chunklet.pd_write_foreground_min_blocks = 1;

        config.chunklet.pd_write_lv3_min_blocks = 0;
        assert!(config.validate().is_err());
        config.chunklet.pd_write_lv3_min_blocks = 3;

        config.chunklet.pd_write_meta_min_blocks = 0;
        assert!(config.validate().is_err());
        config.chunklet.pd_write_meta_min_blocks = 3;

        config.chunklet.pd_write_maintenance_min_blocks = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn chunklet_persistent_write_workers_parse_without_pd_admission() {
        let configured: OnyxConfig = toml::from_str(
            r#"
                [chunklet]
                enabled = true
                io_backend = "uring"
                pd_write_foreground_workers = 8
                pd_write_background_workers = 12
            "#,
        )
        .unwrap();

        assert_eq!(configured.chunklet.pd_write_foreground_workers, 8);
        assert_eq!(configured.chunklet.pd_write_background_workers, 12);
        assert_eq!(configured.chunklet.pd_write_max_active_blocks, 0);
        assert!(configured.validate().is_ok());
    }

    #[test]
    fn chunklet_persistent_write_workers_require_a_pair_and_uring() {
        let mut config = OnyxConfig::default();
        config.chunklet.enabled = true;
        config.chunklet.pd_write_foreground_workers = 1;
        assert!(config.validate().is_err());

        config.chunklet.pd_write_background_workers = 1;
        assert!(config.validate().is_ok());

        config.chunklet.io_backend = ChunkletIoBackend::Sync;
        assert!(config.validate().is_err());

        config.chunklet.pd_write_foreground_workers = 0;
        config.chunklet.pd_write_background_workers = 0;
        assert!(config.validate().is_ok());
    }
}
