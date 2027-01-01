use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crossbeam_channel::{unbounded, Receiver, Sender};
use dashmap::DashMap;
use onyx_metadb::dedup::{DedupMigrationStatus, MigrateStepStats};
use onyx_metadb::{
    Config as MetaDbConfig, Db, DedupValue, DeferredOutcomeHandle, L2pValue, Lsn, VolumeOrdinal,
};
use serde::Serialize;

use crate::config::MetaConfig;
use crate::error::{OnyxError, OnyxResult};
use crate::meta::schema::{BlockmapValue, ContentHash, DedupEntry, FLAG_DEDUP_SKIPPED};
use crate::meta::store::{
    DedupHitResult, MetaCheck, RemapCleanup, SnapshotInfo, SnapshotRestoreStats,
};
use crate::metrics::MetaMemorySnapshot;
use crate::space::extent::Extent;
use crate::types::{Lba, Pba, VolumeConfig, VolumeId, VolumeUuid};

use super::codec::{
    blockmap_from_l2p_bytes, freed_blocks_for_l2p_value, L2P_BIRTH_OFFSET, L2P_SEQ_OFFSET,
};

const METADB_DEDUP_VALUE_BYTES: usize = 28;
const METADB_PAGE_FILE: &str = "pages.onyx_meta";
const BLOCKMAP_SCAN_CHUNK_LBAS: u64 = 262_144; // 1 GiB of 4 KiB LBAs.

/// Internal chunk size for the *windowed* background scan (`scan_blockmap_range`,
/// used by the resident GC compactor, the heat refresh, and the dedup cold-tail
/// scanner). The chunk is the granularity at which metadb's
/// `scan_range_unordered_chunked` acquires/releases a shard's L2P read view
/// (`active_readers`): while a shard is being walked, concurrent commit-apply to
/// that shard cannot take its empty-overlay fast path and falls to the COW-clone
/// slow path. Passing the caller's whole window (up to ~1M LBAs) as one chunk
/// pinned each shard for milliseconds, near-constantly forcing commits onto the
/// slow path (~180× commit-apply collapse observed with the compactor on). A
/// small chunk keeps each per-shard hold to ~tens of µs with frequent
/// `active_readers == 0` gaps, so commits keep hitting the fast path. The chunk
/// is purely a lock-granularity knob — the callback still fires for every entry
/// in the window, so aggregation results are unchanged (a unit straddling a
/// chunk boundary is still seen whole by the caller's accumulator). Smaller =
/// shorter holds but more acquire overhead; 8192 LBAs ≈ a few hundred entries
/// per shard per hold.
const BACKGROUND_SCAN_CHUNK_LBAS: u64 = 8_192;
const DEDUP_PERSIST_BATCH_LIMIT: usize = crate::dedup::config::DEDUP_PUT_BATCH_HARD_MAX_ENTRIES;

pub(crate) struct MetadbBackend {
    db: Arc<Db>,
    checkpoint: AsyncCheckpoint,
    durable_time: Mutex<durable_time::DurableTime>,
    unlogged_flush_commits: bool,
    catalog: Mutex<VolumeCatalog>,
    volume_ordinals: DashMap<String, VolumeOrdinal, crate::types::FastHasher>,
    /// Where the volume catalog is persisted: a host-FS file (default path) or
    /// A/B slots on the meta LD (chunklet backend).
    catalog_store: CatalogStore,
    /// The chunklet Pool metadb was opened over (device path only). Kept alive
    /// here for the meta LD's lifetime and handed to the engine's LV3/LV2 open on
    /// the standby→active upgrade so the pool is never opened twice.
    chunklet_pool: Option<Arc<onyx_chunklet::Pool>>,
    /// Online-grow handle for the meta LD page window (device path only). `None`
    /// on the file backend. Drives `swap_ld` + OMET superblock rewrite + metadb
    /// device ceiling widen when the meta LD is extended online.
    meta_grower: Option<meta_ld::MetaLdGrower>,
    /// Damaged copies of the superblock and the volume catalog on the meta LD that were
    /// repaired. The others metadb counts.
    meta_ld_repaired: AtomicU64,
    // Lineage GC freed-PBA signal channel.
    //
    // `metadb` invokes `freed_pbas_sink` synchronously on its GC driver
    // thread. The sink does a non-blocking enqueue here so the GC thread
    // never blocks on onyx's retire pipeline. The engine drains this
    // channel and feeds the PBAs through the existing allocator retire
    // path (coalesced into extents).
    //
    // Rc-neutral mode requires `lineage_gc_emit_freepbas=true`, so this channel is
    // the normal Lineage-GC retire signal path.
    lineage_freed_pbas_tx: Sender<Pba>,
    lineage_freed_pbas_rx: Receiver<Pba>,
    // Extents freed by rc-async commits (metadb `metadb-rc-async`): the same
    // set the synchronous path returns as `newly_zeroed`, delivered from a
    // metadb refcount lane after the commit returned. Drained and retired by
    // the lineage drain thread.
    rc_freed_rx: Receiver<Extent>,
}

mod catalog;
mod checkpoint;
mod durable_time;
mod meta_ld;
mod values;

/// Where the volume catalog is persisted. The file path uses the host-FS
/// tmp+rename `atomic_write`; the chunklet path uses generational A/B slots on
/// the meta LD (no host FS involved).
enum CatalogStore {
    File(PathBuf),
    Ld(meta_ld::MetaLdCatalog),
}

impl CatalogStore {
    fn persist(&self, catalog: &VolumeCatalog) -> OnyxResult<()> {
        match self {
            CatalogStore::File(path) => catalog.persist(path),
            CatalogStore::Ld(slots) => slots.persist(catalog),
        }
    }
}

pub(crate) use catalog::Deletion;
use catalog::{
    Restore, SnapshotCatalogEntry, VolumeCatalog, VolumeCatalogEntry, CATALOG_FILE,
};
use checkpoint::AsyncCheckpoint;
pub(crate) use values::coalesce_free_pbas_to_extents;
use values::{
    decode_dedup_value, decode_l2p_value, dedup_hit_results_from_remaps, emit_l2p_remap_runs,
    from_l2p_value, from_metadb_pba, newly_zeroed_from_remaps, seq_for, to_dedup_value,
    to_l2p_value, to_l2p_value_with_seq, to_metadb_pba,
};

/// Gets what a deletion freed, one step at a time and with no lock held. An
/// error ends the deletion there.
pub(crate) type OnFreed<'a> = &'a mut dyn FnMut(Freed) -> OnyxResult<()>;

/// What one step of a deletion freed.
pub(crate) enum Freed {
    /// As metadb reports it. To decode and sort a few hundred thousand of them takes
    /// longer than the step did, and need not hold up the next one.
    Mappings(onyx_metadb::FreedMappings),
    Extents(Vec<Extent>),
}

impl Freed {
    fn heads(pbas: Vec<onyx_metadb::Pba>) -> Self {
        Self::Extents(pbas.into_iter().map(|pba| Extent::single(from_metadb_pba(pba))).collect())
    }

    /// In the order of their addresses and without overlap, neighbours in one.
    pub(crate) fn into_extents(self) -> OnyxResult<Vec<Extent>> {
        let mut extents = match self {
            Self::Extents(extents) => extents,
            Self::Mappings(mappings) => mappings
                .into_iter()
                .map(|(_, value)| {
                    let value = decode_l2p_value(value)?;
                    Ok(Extent::new(value.pba, freed_blocks_for_l2p_value(&value)))
                })
                .collect::<OnyxResult<_>>()?,
        };
        extents.sort_unstable();
        Ok(join_neighbours(&extents))
    }
}

/// `extents` are sorted.
fn join_neighbours(extents: &[Extent]) -> Vec<Extent> {
    /// What cannot be retired is tried again as a whole.
    const LONGEST: u64 = 256;
    let mut joined: Vec<Extent> = Vec::new();
    for &extent in extents {
        if let Some(last) = joined.last_mut().filter(|last| extent.start.0 <= last.end_pba().0) {
            let blocks = last.end_pba().0.max(extent.end_pba().0) - last.start.0;
            if blocks <= LONGEST || extent.start.0 < last.end_pba().0 {
                last.count = blocks as u32;
                continue;
            }
        }
        joined.push(extent);
    }
    joined
}

/// Keep the caller's error while metadb unwinds with one of its own.
fn stop_with(stopped: &mut Option<OnyxError>, err: OnyxError) -> onyx_metadb::MetaDbError {
    *stopped = Some(err);
    onyx_metadb::MetaDbError::Stopped
}

fn still_cloned(catalog: &VolumeCatalog, what: &str, clones: &[VolumeOrdinal]) -> OnyxError {
    let names: Vec<String> = clones
        .iter()
        .map(|&clone| {
            let entry = catalog.by_id.values().find(|entry| entry.ordinal == clone);
            entry.map_or_else(
                || format!("volume ordinal {clone}, being deleted"),
                |entry| format!("'{}'", entry.config.id.0),
            )
        })
        .collect();
    OnyxError::Config(format!(
        "{what} cannot be deleted: it has clones ({}); delete them first",
        names.join(", ")
    ))
}

/// Onyx-side wrapper around a metadb [`DeferredOutcomeHandle`].
/// Carries the `new_values` slice the caller had buffered so that
/// the cleanup tuple
/// `(HashMap<Pba, RemapCleanup>, Vec<bool>)` can be assembled inside
/// `recv()` after the deferred outcomes arrive.
///
/// Two construction modes:
///   * `ready(value)` — outcome already known (empty batch / unlogged
///     fallback). `recv` returns immediately.
///   * `wrap(handle, new_values, remap_count)` — outcomes arrive
///     later via the metadb compactor's per-pass drain.
pub(crate) struct DeferredCleanupHandle {
    state: DeferredCleanupHandleState,
}

enum DeferredCleanupHandleState {
    Ready {
        value: OnyxResult<(HashMap<Pba, RemapCleanup>, Vec<bool>)>,
        /// LSN assigned by metadb when the stage path resolved the
        /// commit inline. `None` only for the empty-batch shortcut
        /// (no LSN allocated).
        lsn: Option<Lsn>,
    },
    Pending {
        inner: DeferredOutcomeHandle,
        new_values: Vec<BlockmapValue>,
        remap_count: usize,
    },
}

impl DeferredCleanupHandle {
    /// Build a handle whose cleanup tuple is already known. Used by
    /// the empty-batch path inside the metadb adapter so all entry
    /// points can return `DeferredCleanupHandle` uniformly. The LSN is
    /// `None` because no metadb commit happened.
    pub(crate) fn ready(value: OnyxResult<(HashMap<Pba, RemapCleanup>, Vec<bool>)>) -> Self {
        Self {
            state: DeferredCleanupHandleState::Ready { value, lsn: None },
        }
    }

    /// Like [`Self::ready`] but carries the metadb-assigned LSN. Used
    /// by the staged metadb commit path. The commit completes
    /// synchronously on the caller thread, but downstream code (the
    /// commit_worker per-volume sequencer) still wants `lsn()` to
    /// return `Some(lsn)`.
    pub(crate) fn ready_with_lsn(
        value: OnyxResult<(HashMap<Pba, RemapCleanup>, Vec<bool>)>,
        lsn: Lsn,
    ) -> Self {
        Self {
            state: DeferredCleanupHandleState::Ready {
                value,
                lsn: Some(lsn),
            },
        }
    }

    /// Wrap a metadb deferred-outcome handle plus the `new_values`
    /// slice the caller pushed before issuing the commit. `recv()`
    /// will block on the metadb handle, then run
    /// `newly_zeroed_from_remaps` to materialise the cleanup tuple.
    pub(crate) fn wrap(
        inner: DeferredOutcomeHandle,
        new_values: Vec<BlockmapValue>,
        remap_count: usize,
    ) -> Self {
        Self {
            state: DeferredCleanupHandleState::Pending {
                inner,
                new_values,
                remap_count,
            },
        }
    }

    /// Resolve the cleanup tuple. Consumes the handle.
    pub(crate) fn recv(self) -> OnyxResult<(HashMap<Pba, RemapCleanup>, Vec<bool>)> {
        match self.state {
            DeferredCleanupHandleState::Ready { value, .. } => value,
            DeferredCleanupHandleState::Pending {
                inner,
                new_values,
                remap_count,
            } => {
                let outcomes = inner.recv().map_err(|err| {
                    OnyxError::Config(format!("metadb deferred outcome recv failed: {err}"))
                })?;
                newly_zeroed_from_remaps(
                    new_values,
                    outcomes.into_iter().take(remap_count).collect::<Vec<_>>(),
                )
            }
        }
    }

    /// Non-consuming readiness probe. `true` when `recv` would
    /// resolve without blocking — either because the handle was
    /// constructed via [`Self::ready`] / [`Self::ready_with_lsn`] or
    /// because the metadb compactor has already released the staged
    /// outcome.
    pub(crate) fn is_ready(&self) -> bool {
        match &self.state {
            DeferredCleanupHandleState::Ready { .. } => true,
            DeferredCleanupHandleState::Pending { inner, .. } => inner.is_ready(),
        }
    }

    /// Non-blocking probe; consumes the handle on `Ok`, returns it
    /// back on `Err(self)` if the metadb compactor has not yet
    /// released the staged outcome. Reserved for future opportunistic
    /// drain paths in `commit_worker/passthrough.rs`; the current
    /// pipeline relies on `recv()` only.
    #[allow(dead_code)]
    pub(crate) fn try_recv(
        self,
    ) -> Result<OnyxResult<(HashMap<Pba, RemapCleanup>, Vec<bool>)>, Self> {
        match self.state {
            DeferredCleanupHandleState::Ready { value, .. } => Ok(value),
            DeferredCleanupHandleState::Pending {
                inner,
                new_values,
                remap_count,
            } => match inner.try_recv() {
                Ok(outcomes_result) => {
                    let outcomes = match outcomes_result {
                        Ok(outcomes) => outcomes,
                        Err(err) => {
                            return Ok(Err(OnyxError::Config(format!(
                                "metadb deferred outcome recv failed: {err}"
                            ))));
                        }
                    };
                    Ok(newly_zeroed_from_remaps(
                        new_values,
                        outcomes.into_iter().take(remap_count).collect::<Vec<_>>(),
                    ))
                }
                Err(inner) => Err(Self {
                    state: DeferredCleanupHandleState::Pending {
                        inner,
                        new_values,
                        remap_count,
                    },
                }),
            },
        }
    }

    /// Return the metadb-side LSN this commit was assigned. Available
    /// before `recv()` resolves so callers can sequence per-volume
    /// FIFO without waiting for outcome delivery. `None` only for the
    /// empty-batch shortcut (no metadb commit happened).
    #[allow(dead_code)]
    pub(crate) fn lsn(&self) -> Option<Lsn> {
        match &self.state {
            DeferredCleanupHandleState::Pending { inner, .. } => Some(inner.lsn()),
            DeferredCleanupHandleState::Ready { lsn, .. } => *lsn,
        }
    }
}

fn snapshot_info_from_entry(entry: &SnapshotCatalogEntry) -> SnapshotInfo {
    SnapshotInfo {
        volume: entry.volume.clone(),
        name: entry.name.clone(),
        snapshot_id: entry.snapshot_id,
        created_lsn: entry.created_lsn,
        created_at: entry.created_at,
        size_bytes: entry.size_bytes,
    }
}

impl MetadbBackend {
    /// Open (or create) the metadb backend on the host filesystem at
    /// `config.meta.path` (the default `backend = "file"` path).
    pub(crate) fn open(config: &MetaConfig) -> OnyxResult<Self> {
        let path = config.path().ok_or_else(|| {
            OnyxError::Config("meta.path is required to open metadb backend".into())
        })?;
        fs::create_dir_all(path)?;

        let db_config = metadb_config_from_onyx(path, config);
        // metadb's `open_with_config` / `create_with_config` return
        // `Arc<Db>` directly so `BfgSyncThread` can hold a `Weak<Db>`
        // without creating a shutdown cycle. No extra `Arc::new` wrap.
        let db = if path.join(METADB_PAGE_FILE).exists() {
            Db::open_with_config(db_config)?
        } else {
            Db::create_with_config(db_config)?
        };

        let catalog_path = path.join(CATALOG_FILE);
        let catalog = VolumeCatalog::load(&catalog_path)?;
        Self::assemble(
            config,
            db,
            catalog,
            CatalogStore::File(catalog_path),
            None,
            None,
        )
    }

    /// Open (or first-time create) the metadb backend on a chunklet meta
    /// LogicalDisk (`backend = "chunklet"`). `meta_backend` is the meta-role LD
    /// backend; `pool` is the shared chunklet Pool (kept alive here + handed to a
    /// later LV3/LV2 open so the pool is never opened twice).
    pub(crate) fn open_on_meta_ld(
        config: &MetaConfig,
        meta_backend: Arc<crate::io::block_backend::ChunkletBackend>,
        pool: Arc<onyx_chunklet::Pool>,
    ) -> OnyxResult<Self> {
        // `config.meta.path` is only a diagnostic label on the device path; still
        // build the metadb Config from it (it carries every non-path knob).
        let label = config
            .path()
            .cloned()
            .unwrap_or_else(|| PathBuf::from("<meta-ld>"));
        let db_config = metadb_config_from_onyx(&label, config);
        let meta_ld = meta_ld::open_or_create(meta_backend, db_config, config.page_write_workers)?;
        Self::assemble(
            config,
            meta_ld.db,
            meta_ld.catalog,
            CatalogStore::Ld(meta_ld.catalog_store),
            Some(pool),
            Some(meta_ld.grower),
        )
        .inspect(|this| this.meta_ld_repaired.store(meta_ld.repaired, Ordering::Relaxed))
    }

    /// Propagate an online meta-LD extend: swap the freshly-opened extended LD
    /// into the meta `ChunkletBackend`, rewrite the OMET superblock's page-window
    /// size, and widen the metadb page device so a full-meta `CapacityExhausted`
    /// clears. Errors on the file backend (no growable device). `new_ld` is a
    /// re-`open_ld` of the SAME meta LD after `pool.extend_ld`.
    pub(crate) fn grow_meta_capacity(
        &self,
        new_ld: Arc<dyn onyx_chunklet::ld::LogicalDisk>,
    ) -> OnyxResult<()> {
        match &self.meta_grower {
            Some(g) => g.grow(&self.db, new_ld),
            None => Err(OnyxError::Config(
                "meta backend is not on a growable chunklet LD".into(),
            )),
        }
    }

    /// See [`MetaStore::check_meta_pages`](crate::meta::store::MetaStore::check_meta_pages).
    pub(crate) fn check_meta_pages(&self, from: u64, budget: usize) -> OnyxResult<MetaCheck> {
        let mut repaired = 0;
        if from == 0 {
            if let Some(grower) = &self.meta_grower {
                repaired += u64::from(grower.check_superblock()?);
            }
            if let CatalogStore::Ld(slots) = &self.catalog_store {
                repaired += slots.check(&self.catalog.lock().unwrap())?;
            }
            self.meta_ld_repaired.fetch_add(repaired, Ordering::Relaxed);
        }
        let check = self.db.check_pages(from, budget)?;
        let pages = check.bad.iter().map(|page_id| format!("page {page_id}"));
        let records = check.bad_journal_records.iter().map(|seq| format!("journal record {seq}"));
        Ok(MetaCheck {
            checked: check.checked,
            repaired: repaired + check.repaired,
            bad: pages.chain(records).collect(),
            next: check.next,
        })
    }

    pub(crate) fn is_meta_page_in_use(&self, offset: u64) -> Option<bool> {
        let page = self.meta_grower.as_ref()?.page_at(offset)?;
        Some(self.db.is_page_in_use(page))
    }

    pub(crate) fn meta_pages_repaired(&self) -> u64 {
        self.meta_ld_repaired.load(Ordering::Relaxed) + self.db.meta_pages_repaired()
    }

    pub(crate) fn meta_pages_bad(&self) -> usize {
        self.db.meta_pages_bad()
    }

    /// Shared tail of both open paths: validate the catalog against the store,
    /// seed the ordinal cache, start the async checkpoint, and wire the lineage
    /// freed-PBA sink.
    fn assemble(
        config: &MetaConfig,
        db: Arc<Db>,
        mut catalog: VolumeCatalog,
        catalog_store: CatalogStore,
        chunklet_pool: Option<Arc<onyx_chunklet::Pool>>,
        meta_grower: Option<meta_ld::MetaLdGrower>,
    ) -> OnyxResult<Self> {
        catalog.forget_deleted(&db);
        catalog.validate_against_db(&db)?;
        if std::mem::take(&mut catalog.upgraded) {
            catalog_store.persist(&catalog)?;
        }
        let volume_ordinals = catalog
            .by_id
            .iter()
            .map(|(id, entry)| (id.clone(), entry.ordinal))
            .collect();
        let checkpoint = AsyncCheckpoint::start(db.clone())?;

        let (lineage_freed_pbas_tx, lineage_freed_pbas_rx) = unbounded::<Pba>();
        let sink_tx = lineage_freed_pbas_tx.clone();
        db.set_freed_pbas_sink(Arc::new(move |_vol_ord, pbas| {
            for pba in pbas {
                // Unbounded channel: send only fails when all receivers are
                // dropped, which means `MetadbBackend` itself is gone.
                let _ = sink_tx.send(from_metadb_pba(pba));
            }
        }));

        let (rc_freed_tx, rc_freed_rx) = unbounded::<Extent>();
        db.set_rc_freed_sink(Arc::new(move |freed| {
            for (pba, value) in freed {
                let pba = from_metadb_pba(pba);
                // Sized exactly like the outcome path (`newly_zeroed_from_remaps`):
                // the whole extent of the mapping that held the last reference.
                let blocks = match from_l2p_value(value) {
                    Some(old) => freed_blocks_for_l2p_value(&old),
                    None => {
                        tracing::warn!(
                            pba = pba.0,
                            "rc-async freed a PBA whose mapping has no Onyx layout; retiring one block"
                        );
                        1
                    }
                };
                let _ = rc_freed_tx.send(Extent::new(pba, blocks.max(1)));
            }
        }));

        Ok(Self {
            db,
            checkpoint,
            durable_time: Mutex::default(),
            unlogged_flush_commits: config.unlogged_flush_commits,
            catalog: Mutex::new(catalog),
            volume_ordinals,
            catalog_store,
            chunklet_pool,
            meta_grower,
            meta_ld_repaired: AtomicU64::new(0),
            lineage_freed_pbas_tx,
            lineage_freed_pbas_rx,
            rc_freed_rx,
        })
    }

    /// The chunklet Pool this backend was opened over (device path), for reuse by
    /// the engine's LV3/LV2 open on the standby→active upgrade. `None` on the file
    /// path.
    pub(crate) fn chunklet_pool(&self) -> Option<Arc<onyx_chunklet::Pool>> {
        self.chunklet_pool.clone()
    }

    pub(crate) fn chunklet_io_scheduler(
        &self,
    ) -> Option<Arc<crate::io::block_backend::ChunkletIoScheduler>> {
        self.meta_grower
            .as_ref()
            .and_then(meta_ld::MetaLdGrower::io_scheduler)
    }

    /// Non-blocking drain of every PBA that lineage GC has signalled as
    /// freed since the last call. Returns owned `Vec<Pba>`; the engine
    /// passes this through `coalesce_free_pbas_to_extents` and retires the
    /// resulting extents via the allocator.
    /// L2P-shard routing helper for the commit_worker pre-shard path
    /// (see `buffer/flush/writer/commit_worker/passthrough.rs::
    /// commit_passthrough_chunk`). Delegates to metadb so the
    /// client-side bucketing stays in lockstep with apply-side
    /// `shard_for_key_l2p` — divergence would cause sub-commits to
    /// claim L2P shards they don't actually touch.
    pub(crate) fn l2p_shard_of(&self, lba: Lba) -> usize {
        self.db.l2p_shard_for(lba.0)
    }

    pub(crate) fn rc_authoritative_reclaim(&self) -> bool {
        self.db.rc_authoritative_reclaim()
    }

    pub(crate) fn drain_lineage_freed_pbas(&self) -> Vec<Pba> {
        let mut out = Vec::new();
        while let Ok(pba) = self.lineage_freed_pbas_rx.try_recv() {
            out.push(pba);
        }
        out
    }

    /// Non-blocking drain of the extents rc-async commits freed, one per head
    /// PBA (widest wins, as in the writer's cleanup merge), in PBA order.
    pub(crate) fn drain_rc_freed_extents(&self) -> Vec<Extent> {
        let mut by_pba: HashMap<Pba, u32> = HashMap::new();
        while let Ok(extent) = self.rc_freed_rx.try_recv() {
            let blocks = by_pba.entry(extent.start).or_default();
            *blocks = (*blocks).max(extent.count);
        }
        let mut out: Vec<Extent> = by_pba
            .into_iter()
            .map(|(pba, blocks)| Extent::new(pba, blocks))
            .collect();
        out.sort_unstable_by_key(|extent| extent.start);
        out
    }

    pub(crate) fn rc_async_stats(&self) -> onyx_metadb::RcAsyncStats {
        self.db.rc_async_stats()
    }

    pub(crate) fn latch_rc_async_switch(&self) {
        self.db.latch_rc_async_switch();
    }

    /// Pin rc-async for this Db only (tests run in parallel; the process-wide
    /// switch would leak into their neighbours).
    #[cfg(test)]
    pub(crate) fn set_rc_async_override(&self, mode: Option<bool>) {
        self.db.set_rc_async_override(mode);
    }

    /// Wait until every metadb apply lane is drained, rc-async stages
    /// included (so their freed extents are all in the drain channel).
    pub(crate) fn wait_apply_idle(&self) {
        self.db.wait_apply_idle();
    }

    #[cfg(test)]
    pub(crate) fn lineage_freed_pbas_sender(&self) -> Sender<Pba> {
        self.lineage_freed_pbas_tx.clone()
    }

    pub(crate) fn put_volume(&self, config: &VolumeConfig) -> OnyxResult<()> {
        let mut catalog = self.catalog.lock().unwrap();
        if let Some(entry) = catalog.by_id.get_mut(&config.id.0) {
            entry.config = config.clone();
            self.volume_ordinals
                .insert(config.id.0.clone(), entry.ordinal);
            self.catalog_store.persist(&catalog)?;
            return Ok(());
        }

        let ordinal = self.db.create_volume()?;
        let entry = VolumeCatalogEntry::new(ordinal, config.clone());
        catalog.by_id.insert(config.id.0.clone(), entry);
        self.volume_ordinals.insert(config.id.0.clone(), ordinal);
        self.catalog_store.persist(&catalog)?;
        Ok(())
    }

    pub(crate) fn get_volume(&self, id: &VolumeId) -> OnyxResult<Option<VolumeConfig>> {
        let catalog = self.catalog.lock().unwrap();
        Ok(catalog.by_id.get(&id.0).map(|entry| entry.config.clone()))
    }

    pub(crate) fn volume_uuid(&self, id: &VolumeId) -> OnyxResult<VolumeUuid> {
        let catalog = self.catalog.lock().unwrap();
        let entry = catalog.by_id.get(&id.0);
        entry.map(|entry| entry.uuid).ok_or_else(|| OnyxError::VolumeNotFound(id.0.clone()))
    }

    pub(crate) fn list_volumes(&self) -> OnyxResult<Vec<VolumeConfig>> {
        let catalog = self.catalog.lock().unwrap();
        let mut volumes: Vec<VolumeConfig> = catalog
            .by_id
            .values()
            .map(|entry| entry.config.clone())
            .collect();
        volumes.sort_by(|a, b| a.id.0.cmp(&b.id.0));
        Ok(volumes)
    }

    pub(crate) fn volume_ordinal(&self, id: &VolumeId) -> OnyxResult<VolumeOrdinal> {
        self.volume_ordinal_str(&id.0)
    }

    fn volume_ordinal_optional(&self, id: &VolumeId) -> Option<VolumeOrdinal> {
        self.volume_ordinal_optional_str(&id.0)
    }

    pub(crate) fn volume_ordinal_str(&self, id: &str) -> OnyxResult<VolumeOrdinal> {
        self.volume_ordinal_optional_str(id)
            .ok_or_else(|| OnyxError::VolumeNotFound(id.to_string()))
    }

    fn volume_ordinal_optional_str(&self, id: &str) -> Option<VolumeOrdinal> {
        if let Some(ord) = self.volume_ordinals.get(id) {
            return Some(*ord);
        }
        let catalog = self.catalog.lock().unwrap();
        let ord = catalog.by_id.get(id).map(|entry| entry.ordinal)?;
        self.volume_ordinals.insert(id.to_string(), ord);
        Some(ord)
    }

    /// Clones share the mappings of the volume they come from.
    fn refuse_if_volume_cloned(
        &self,
        catalog: &VolumeCatalog,
        id: &VolumeId,
        ordinal: VolumeOrdinal,
    ) -> OnyxResult<()> {
        let clones = self.db.clones_of_volume(ordinal);
        if clones.is_empty() {
            return Ok(());
        }
        Err(still_cloned(catalog, &format!("volume '{}'", id.0), &clones))
    }

    /// Take a volume and its snapshots away from the user, for good: the name is
    /// free from now on. [`finish_deletion`](Self::finish_deletion) gives up what
    /// they hold. `None` for an unknown volume.
    pub(crate) fn begin_delete_volume(&self, id: &VolumeId) -> OnyxResult<Option<Deletion>> {
        let mut catalog = self.catalog.lock().unwrap();
        let Some(ordinal) = catalog.by_id.get(&id.0).map(|entry| entry.ordinal) else {
            return Ok(None);
        };
        self.refuse_if_volume_cloned(&catalog, id, ordinal)?;
        let deletion = Deletion::Volume(ordinal);
        let mut without = catalog.clone();
        without.by_id.remove(&id.0);
        without.snapshots.retain(|s| s.volume != id.0);
        without.restoring.retain(|restore| restore.volume != ordinal);
        without.deleting.push(deletion);
        self.catalog_store.persist(&without)?;
        *catalog = without;
        self.volume_ordinals.remove(&id.0);
        Ok(Some(deletion))
    }

    /// The same for one snapshot.
    pub(crate) fn begin_delete_snapshot(
        &self,
        vol_id: &VolumeId,
        snap_name: &str,
    ) -> OnyxResult<Option<Deletion>> {
        let mut catalog = self.catalog.lock().unwrap();
        let Some(id) = catalog.find_snapshot(&vol_id.0, snap_name).map(|s| s.snapshot_id) else {
            return Ok(None);
        };
        if catalog.restoring.iter().any(|restore| restore.snapshot == id) {
            return Err(OnyxError::Config(format!(
                "volume '{}' is being restored to snapshot '{snap_name}'",
                vol_id.0
            )));
        }
        let clones = self.db.clones_of_snapshot(id);
        if self.rc_authoritative_reclaim() && !clones.is_empty() {
            let what = format!("snapshot '{snap_name}' of volume '{}'", vol_id.0);
            return Err(still_cloned(&catalog, &what, &clones));
        }
        let deletion = Deletion::Snapshot(id);
        let mut without = catalog.clone();
        without.snapshots.retain(|s| s.snapshot_id != id);
        without.deleting.push(deletion);
        self.catalog_store.persist(&without)?;
        *catalog = without;
        Ok(Some(deletion))
    }

    /// The clones that keep a volume or one of its snapshots from being deleted, if all of
    /// them are being deleted themselves.
    pub(crate) fn clones_going(&self, vol_id: &VolumeId, snap_name: Option<&str>) -> Vec<Deletion> {
        let catalog = self.catalog.lock().unwrap();
        let clones = if let Some(snap_name) = snap_name {
            let snapshot = catalog.find_snapshot(&vol_id.0, snap_name);
            snapshot
                .filter(|_| self.rc_authoritative_reclaim())
                .map(|snapshot| self.db.clones_of_snapshot(snapshot.snapshot_id))
        } else {
            let volume = catalog.by_id.get(&vol_id.0);
            volume.map(|volume| self.db.clones_of_volume(volume.ordinal))
        };
        let clones = clones.unwrap_or_default().into_iter().map(Deletion::Volume);
        let clones: Vec<Deletion> = clones.collect();
        if clones.iter().all(|clone| catalog.deleting.contains(clone)) {
            clones
        } else {
            Vec::new()
        }
    }

    /// Deletions that have begun and not ended.
    pub(crate) fn unfinished_deletions(&self) -> Vec<Deletion> {
        self.catalog.lock().unwrap().deleting.clone()
    }

    /// Give up everything the deleted volume or snapshot holds, handing
    /// `on_freed` what each step freed, to be retired and not freed directly
    /// (`PbaLifecycle`). An error from it stops the deletion
    /// between two steps; calling again goes on from there, also after a crash.
    pub(crate) fn finish_deletion(&self, deletion: Deletion, on_freed: OnFreed) -> OnyxResult<()> {
        match deletion {
            Deletion::Volume(ordinal) => {
                for snapshot in self.db.snapshots_for(ordinal) {
                    self.drop_snapshot(snapshot.id, on_freed)?;
                }
                self.delete_mappings(ordinal, Lba(0), Lba(u64::MAX), on_freed)?;
                // Dropping a clone can reveal promotion over-pin PBAs whose
                // global refcount reached 0 and that no surviving root maps.
                if let Some(report) = self.db.drop_volume(ordinal)? {
                    on_freed(Freed::heads(report.freed_pbas))?;
                }
            }
            Deletion::Snapshot(id) => self.drop_snapshot(id, on_freed)?,
        }
        let mut catalog = self.catalog.lock().unwrap();
        catalog.deleting.retain(|&other| other != deletion);
        self.catalog_store.persist(&catalog)
    }

    fn drop_snapshot(&self, id: u64, on_freed: OnFreed) -> OnyxResult<()> {
        let mut stopped = None;
        let report = self.db.drop_snapshot_with(id, &mut |freed| {
            on_freed(Freed::Mappings(freed)).map_err(|err| stop_with(&mut stopped, err))
        });
        let report = report.map_err(|err| stopped.unwrap_or(err.into()))?;
        match report {
            Some(report) => on_freed(Freed::heads(report.freed_pbas)),
            None => Ok(()),
        }
    }

    // ── Snapshot lifecycle ──────────────────────────────────────────────────

    /// What the snapshot will be of, unless [`Self::create_snapshot`] would refuse.
    pub(crate) fn source_of_new_snapshot(
        &self,
        vol_id: &VolumeId,
        snap_name: &str,
    ) -> OnyxResult<(VolumeOrdinal, VolumeConfig)> {
        if snap_name.is_empty() {
            return Err(OnyxError::Config("snapshot name must not be empty".into()));
        }
        let catalog = self.catalog.lock().unwrap();
        let entry = catalog
            .by_id
            .get(&vol_id.0)
            .ok_or_else(|| OnyxError::VolumeNotFound(vol_id.0.clone()))?;
        if catalog.find_snapshot(&vol_id.0, snap_name).is_some() {
            return Err(OnyxError::Config(format!(
                "snapshot '{}' already exists for volume '{}'",
                snap_name, vol_id.0
            )));
        }
        if catalog.restore_of(entry.ordinal).is_some() {
            return Err(OnyxError::Config(format!(
                "volume '{}' is half-way between two states: restoring it to a snapshot has \
                 not succeeded yet",
                vol_id.0
            )));
        }
        Ok((entry.ordinal, entry.config.clone()))
    }

    pub(crate) fn create_snapshot(
        &self,
        vol_id: &VolumeId,
        snap_name: &str,
        created_at: u64,
    ) -> OnyxResult<SnapshotInfo> {
        let (ordinal, volume) = self.source_of_new_snapshot(vol_id, snap_name)?;
        let snapshot_id = self.db.take_snapshot(ordinal)?;
        // Recover the capture LSN from the manifest entry metadb just wrote.
        let created_lsn = self
            .db
            .snapshots_for(ordinal)
            .into_iter()
            .find(|s| s.id == snapshot_id)
            .map(|s| s.created_lsn)
            .unwrap_or(0);

        let entry = SnapshotCatalogEntry {
            volume: vol_id.0.clone(),
            name: snap_name.to_string(),
            snapshot_id,
            vol_ord: ordinal,
            created_lsn,
            created_at,
            size_bytes: volume.size_bytes,
        };
        let info = snapshot_info_from_entry(&entry);
        let mut catalog = self.catalog.lock().unwrap();
        catalog.snapshots.push(entry);
        self.catalog_store.persist(&catalog)?;
        Ok(info)
    }

    pub(crate) fn list_snapshots(&self, volume: Option<&str>) -> OnyxResult<Vec<SnapshotInfo>> {
        let catalog = self.catalog.lock().unwrap();
        let mut out: Vec<SnapshotInfo> = catalog
            .snapshots
            .iter()
            .filter(|s| volume.map_or(true, |v| s.volume == v))
            .map(snapshot_info_from_entry)
            .collect();
        out.sort_by(|a, b| {
            a.volume
                .cmp(&b.volume)
                .then(a.created_at.cmp(&b.created_at))
                .then(a.name.cmp(&b.name))
        });
        Ok(out)
    }

    /// Drop a named snapshot, handing `on_freed` what each step freed. One left
    /// half dropped can only be deleted again; the next open does so by itself.
    pub(crate) fn clone_snapshot(
        &self,
        vol_id: &VolumeId,
        snap_name: &str,
        new_name: &str,
        created_at: u64,
    ) -> OnyxResult<VolumeConfig> {
        if new_name.is_empty() {
            return Err(OnyxError::Config(
                "clone target volume name must not be empty".into(),
            ));
        }
        // Held to the end: neither the snapshot nor the new name may change
        // hands before the clone is on record.
        let mut catalog = self.catalog.lock().unwrap();
        if catalog.by_id.contains_key(new_name) {
            return Err(OnyxError::Config(format!(
                "volume '{}' already exists",
                new_name
            )));
        }
        let snapshot_id = catalog
            .find_snapshot(&vol_id.0, snap_name)
            .ok_or_else(|| {
                OnyxError::Config(format!(
                    "snapshot '{}' not found for volume '{}'",
                    snap_name, vol_id.0
                ))
            })?
            .snapshot_id;
        let mut new_config = catalog
            .by_id
            .get(&vol_id.0)
            .ok_or_else(|| OnyxError::VolumeNotFound(vol_id.0.clone()))?
            .config
            .clone();
        new_config.id = VolumeId(new_name.to_string());
        new_config.created_at = created_at;

        let new_ordinal = self.db.clone_volume(snapshot_id)?;
        let entry = VolumeCatalogEntry::new(new_ordinal, new_config.clone());
        catalog.by_id.insert(new_name.to_string(), entry);
        self.volume_ordinals
            .insert(new_name.to_string(), new_ordinal);
        self.catalog_store.persist(&catalog)?;
        Ok(new_config)
    }

    /// See [`MetaStore::begin_restore`](crate::meta::store::MetaStore::begin_restore).
    pub(crate) fn begin_restore(
        &self,
        vol_id: &VolumeId,
        snap_name: &str,
        created_at: u64,
    ) -> OnyxResult<()> {
        let mut catalog = self.catalog.lock().unwrap();
        let snapshot = catalog.find_snapshot(&vol_id.0, snap_name).ok_or_else(|| {
            OnyxError::Config(format!(
                "snapshot '{}' not found for volume '{}'",
                snap_name, vol_id.0
            ))
        })?;
        let restore = Restore { volume: snapshot.vol_ord, snapshot: snapshot.snapshot_id };
        let mut begun = catalog.clone();
        begun.new_generation(vol_id, created_at)?;
        begun.restoring.retain(|other| other.volume != restore.volume);
        begun.restoring.push(restore);
        self.catalog_store.persist(&begun)?;
        *catalog = begun;
        Ok(())
    }

    /// See [`MetaStore::finish_restore`](crate::meta::store::MetaStore::finish_restore).
    pub(crate) fn finish_restore(
        &self,
        vol_id: &VolumeId,
        created_at: u64,
        restored: impl FnOnce(),
    ) -> OnyxResult<SnapshotRestoreStats> {
        let volume = self.volume_ordinal(vol_id)?;
        let restore = self.catalog.lock().unwrap().restore_of(volume);
        let restore = restore.ok_or_else(|| {
            OnyxError::Config(format!("volume '{}' is not being restored", vol_id.0))
        })?;
        let report = self.db.restore_volume_to_snapshot(restore.snapshot)?;
        // Also if this changed nothing: an earlier attempt may have done so just now.
        self.sync_durable()?;
        restored();
        let mut catalog = self.catalog.lock().unwrap();
        let mut done = catalog.clone();
        done.new_generation(vol_id, created_at)?;
        done.restoring.retain(|other| other.volume != volume);
        self.catalog_store.persist(&done)?;
        *catalog = done;
        Ok(SnapshotRestoreStats {
            lbas_remapped: report.lbas_remapped,
            lbas_deleted: report.lbas_deleted,
        })
    }

    pub(crate) fn unfinished_restores(&self) -> Vec<VolumeId> {
        let catalog = self.catalog.lock().unwrap();
        let unfinished = catalog.by_id.values().filter(|v| catalog.restore_of(v.ordinal).is_some());
        unfinished.map(|volume| volume.config.id.clone()).collect()
    }

    pub(crate) fn is_being_restored(&self, vol_id: &VolumeId) -> bool {
        let catalog = self.catalog.lock().unwrap();
        let volume = catalog.by_id.get(&vol_id.0);
        volume.is_some_and(|volume| catalog.restore_of(volume.ordinal).is_some())
    }

    pub(crate) fn get_mapping(
        &self,
        vol_id: &VolumeId,
        lba: Lba,
    ) -> OnyxResult<Option<BlockmapValue>> {
        self.get_mapping_str(&vol_id.0, lba)
    }

    pub(crate) fn get_mapping_str(
        &self,
        vol_id: &str,
        lba: Lba,
    ) -> OnyxResult<Option<BlockmapValue>> {
        let Some(ord) = self.volume_ordinal_optional_str(vol_id) else {
            return Ok(None);
        };
        self.get_mapping_ord(ord, lba)
    }

    pub(crate) fn get_mapping_ord(
        &self,
        ord: VolumeOrdinal,
        lba: Lba,
    ) -> OnyxResult<Option<BlockmapValue>> {
        self.db.get(ord, lba.0)?.map(decode_l2p_value).transpose()
    }

    /// Like [`get_mapping`] but also returns the committed L2pValue
    /// seq so the caller can forward it as the seq_guard on a
    /// subsequent `l2p_remap`. Background scanners that re-check an
    /// LBA's mapping and then submit a derived update must use this
    /// (not plain `get_mapping`) — emitting seq=0 silently bypasses
    /// `seq_guard_rejects` and clobbers any newer write that landed in
    /// the meantime (see `update_blockmap_flags` and the
    /// `metadb_seq0_in_l2p_remap_bypasses_guard_and_clobbers_newer_write`
    /// regression test).
    pub(crate) fn get_mapping_with_seq(
        &self,
        vol_id: &VolumeId,
        lba: Lba,
    ) -> OnyxResult<Option<(BlockmapValue, u64)>> {
        let ord = self.volume_ordinal(vol_id)?;
        let Some(raw) = self.db.get(ord, lba.0)? else {
            return Ok(None);
        };
        let seq = raw.seq();
        let Some(bv) = blockmap_from_l2p_bytes(&raw.0) else {
            return Ok(None);
        };
        Ok(Some((bv, seq)))
    }

    pub(crate) fn put_mapping(
        &self,
        vol_id: &VolumeId,
        lba: Lba,
        value: &BlockmapValue,
    ) -> OnyxResult<()> {
        let ord = self.volume_ordinal(vol_id)?;
        self.db.insert(ord, lba.0, to_l2p_value(value))?;
        Ok(())
    }

    pub(crate) fn delete_mapping(&self, vol_id: &VolumeId, lba: Lba) -> OnyxResult<()> {
        let ord = self.volume_ordinal(vol_id)?;
        self.db.delete(ord, lba.0)?;
        Ok(())
    }

    pub(crate) fn multi_get_mappings(
        &self,
        vol_id: &VolumeId,
        lbas: &[Lba],
    ) -> OnyxResult<Vec<Option<BlockmapValue>>> {
        self.multi_get_mappings_str(&vol_id.0, lbas)
    }

    pub(crate) fn multi_get_mappings_str(
        &self,
        vol_id: &str,
        lbas: &[Lba],
    ) -> OnyxResult<Vec<Option<BlockmapValue>>> {
        if lbas.is_empty() {
            return Ok(Vec::new());
        }
        let Some(ord) = self.volume_ordinal_optional_str(vol_id) else {
            return Ok(vec![None; lbas.len()]);
        };
        self.multi_get_mappings_ord(ord, lbas)
    }

    pub(crate) fn multi_get_mappings_ord(
        &self,
        ord: VolumeOrdinal,
        lbas: &[Lba],
    ) -> OnyxResult<Vec<Option<BlockmapValue>>> {
        let raw_lbas: Vec<onyx_metadb::Lba> = lbas.iter().map(|lba| lba.0).collect();
        self.multi_get_mappings_raw_ord(ord, &raw_lbas)
    }

    pub(crate) fn multi_get_mappings_raw_ord(
        &self,
        ord: VolumeOrdinal,
        lbas: &[onyx_metadb::Lba],
    ) -> OnyxResult<Vec<Option<BlockmapValue>>> {
        if lbas.is_empty() {
            return Ok(Vec::new());
        }
        self.db
            .multi_get(ord, lbas)?
            .into_iter()
            .map(|value| value.map(decode_l2p_value).transpose())
            .collect()
    }

    /// [`Self::multi_get_mappings_raw_ord`] into `out` (cleared first), through
    /// `raw` as metadb's result buffer: a host read keeps both across reads
    /// (`read-scratch`).
    pub(crate) fn multi_get_mappings_raw_ord_into(
        &self,
        ord: VolumeOrdinal,
        lbas: &[onyx_metadb::Lba],
        raw: &mut Vec<Option<L2pValue>>,
        out: &mut Vec<Option<BlockmapValue>>,
    ) -> OnyxResult<()> {
        out.clear();
        self.db.multi_get_into(ord, lbas, raw)?;
        out.reserve(raw.len());
        for value in raw.drain(..) {
            out.push(value.map(decode_l2p_value).transpose()?);
        }
        Ok(())
    }

    pub(crate) fn get_mappings_range(
        &self,
        vol_id: &VolumeId,
        start: Lba,
        end: Lba,
    ) -> OnyxResult<Vec<(Lba, BlockmapValue)>> {
        let Some(ord) = self.volume_ordinal_optional(vol_id) else {
            return Ok(Vec::new());
        };
        self.db
            .range_current(ord, start.0..end.0)?
            .map(|item| {
                let (lba, value) = item?;
                Ok((Lba(lba), decode_l2p_value(value)?))
            })
            .collect()
    }

    pub(crate) fn get_mappings_range_unordered(
        &self,
        vol_id: &VolumeId,
        start: Lba,
        end: Lba,
    ) -> OnyxResult<Vec<(Lba, BlockmapValue)>> {
        self.get_mappings_range_unordered_str(&vol_id.0, start, end)
    }

    pub(crate) fn get_mappings_range_unordered_str(
        &self,
        vol_id: &str,
        start: Lba,
        end: Lba,
    ) -> OnyxResult<Vec<(Lba, BlockmapValue)>> {
        let Some(ord) = self.volume_ordinal_optional_str(vol_id) else {
            return Ok(Vec::new());
        };
        self.get_mappings_range_unordered_ord(ord, start, end)
    }

    pub(crate) fn get_mappings_range_unordered_ord(
        &self,
        ord: VolumeOrdinal,
        start: Lba,
        end: Lba,
    ) -> OnyxResult<Vec<(Lba, BlockmapValue)>> {
        let mut out = Vec::new();
        self.db
            .scan_range_unordered(ord, start.0..end.0, |lba, value| {
                let decoded = from_l2p_value(value).ok_or_else(|| {
                    onyx_metadb::MetaDbError::Corruption("invalid onyx blockmap value".into())
                })?;
                out.push((Lba(lba), decoded));
                Ok(())
            })?;
        Ok(out)
    }

    pub(crate) fn delete_blockmap_range(
        &self,
        vol_id: &VolumeId,
        start: Lba,
        end: Lba,
    ) -> OnyxResult<Vec<Extent>> {
        if start >= end {
            return Ok(Vec::new());
        }

        let Some(ord) = self.volume_ordinal_optional(vol_id) else {
            return Ok(Vec::new());
        };
        let mut extents = Vec::new();
        self.delete_mappings(ord, start, end, &mut |freed| {
            extents.extend(freed.into_extents()?);
            Ok(())
        })?;
        extents.sort_unstable();
        Ok(extents)
    }

    fn delete_mappings(
        &self,
        ord: VolumeOrdinal,
        start: Lba,
        end: Lba,
        on_freed: OnFreed,
    ) -> OnyxResult<()> {
        if self.rc_authoritative_reclaim() {
            let mut stopped = None;
            let deleted = self.db.range_delete_with(ord, start.0, end.0, &mut |freed| {
                on_freed(Freed::Mappings(freed)).map_err(|err| stop_with(&mut stopped, err))
            });
            deleted.map_err(|err| stopped.unwrap_or(err.into()))?;
            return Ok(());
        }
        // The mappings of a window are held in memory.
        const WINDOW_LBAS: u64 = 1 << 20;
        let mut from = start.0;
        while let Some(next) = self.db.next_mapped_lba(ord, from)?.filter(|&lba| lba < end.0) {
            from = next.saturating_add(WINDOW_LBAS).min(end.0);
            on_freed(self.delete_mapping_window(ord, Lba(next), Lba(from))?)?;
        }
        Ok(())
    }

    /// Without authoritative refcounts: what looks unreferenced once the window
    /// is gone. The rest of the volume may still map it, which GC finds out.
    fn delete_mapping_window(
        &self,
        ord: VolumeOrdinal,
        start: Lba,
        end: Lba,
    ) -> OnyxResult<Freed> {
        let mut blocks_at: HashMap<Pba, u32> = HashMap::new();
        // ⚠ `range_current`, not `range`: the folded view still shows an
        // overwritten-but-unfolded LBA's OLD block — retired by the overwrite,
        // possibly reclaimed and reused since — and misses the new one.
        for item in self.db.range_current(ord, start.0..end.0)? {
            let (_, value) = item?;
            let value = decode_l2p_value(value)?;
            if value.is_zero() {
                continue;
            }
            let blocks = freed_blocks_for_l2p_value(&value);
            let most = blocks_at.entry(value.pba).or_default();
            *most = blocks.max(*most);
        }
        if blocks_at.is_empty() {
            return Ok(Freed::Extents(Vec::new()));
        }

        self.db.range_delete(ord, start.0, end.0)?;

        let pbas: Vec<Pba> = blocks_at.keys().copied().collect();
        let refcounts = self.multi_get_refcounts(&pbas)?;
        let freed = pbas.into_iter().zip(refcounts).filter(|&(_, refcount)| refcount == 0);
        Ok(Freed::Extents(freed.map(|(pba, _)| Extent::new(pba, blocks_at[&pba])).collect()))
    }

    pub(crate) fn get_refcount(&self, pba: Pba) -> OnyxResult<u32> {
        Ok(self.db.get_refcount(to_metadb_pba(pba))?)
    }

    pub(crate) fn multi_get_refcounts(&self, pbas: &[Pba]) -> OnyxResult<Vec<u32>> {
        let pbas: Vec<onyx_metadb::Pba> = pbas.iter().map(|pba| to_metadb_pba(*pba)).collect();
        Ok(self.db.multi_get_refcount(&pbas)?)
    }

    /// Fold-consistent refcount read (see metadb
    /// `Db::multi_get_refcount_consistent`). The plain `multi_get_refcounts`
    /// can transiently read a live PBA's rc as a spurious 0 when it straddles
    /// a refcount fold's publish-before-clear window. That is harmless for the
    /// dedup-hit guard (reversible demote-to-miss) but, under
    /// `rc_authoritative_reclaim`, fatal for the GC reclaim gate: it skips the
    /// Gate-2 blockmap reverify and frees the PBA on rc==0 alone, so a
    /// spurious 0 frees a still-referenced PBA → reuse → read CRC. Reclaim
    /// uses THIS for the irreversible free decision.
    pub(crate) fn multi_get_refcounts_consistent(&self, pbas: &[Pba]) -> OnyxResult<Vec<u32>> {
        let pbas: Vec<onyx_metadb::Pba> = pbas.iter().map(|pba| to_metadb_pba(*pba)).collect();
        Ok(self.db.multi_get_refcount_consistent(&pbas)?)
    }

    /// Test-only refcount seed. Rc-neutral mode removed the per-write refcount
    /// path; production code mutates rc only via lineage events
    /// (PromotionChunk / FreePbas / drop_volume). This helper exists
    /// so existing tests can prep a non-zero rc on a PBA when
    /// exercising dedup hit / packed-slot scenarios. Routes through the
    /// metadb test helper which itself drives a PromotionChunk.
    #[doc(hidden)]
    pub(crate) fn set_refcount(&self, pba: Pba, count: u32) -> OnyxResult<()> {
        let current = self.get_refcount(pba)?;
        if count > current {
            self.db.incref_pba(to_metadb_pba(pba), count - current)?;
        } else if current > count {
            self.db.decref_pba(to_metadb_pba(pba), current - count)?;
        }
        Ok(())
    }

    pub(crate) fn atomic_write_mapping(
        &self,
        vol_id: &VolumeId,
        lba: Lba,
        value: &BlockmapValue,
    ) -> OnyxResult<()> {
        self.atomic_batch_write(vol_id, &[(lba, *value)], 1)?;
        Ok(())
    }

    pub(crate) fn atomic_remap(
        &self,
        vol_id: &VolumeId,
        lba: Lba,
        _old_pba: Option<Pba>,
        new_value: &BlockmapValue,
    ) -> OnyxResult<()> {
        self.atomic_batch_write(vol_id, &[(lba, *new_value)], 1)?;
        Ok(())
    }

    pub(crate) fn get_dedup(&self, hash: &ContentHash) -> OnyxResult<Option<DedupEntry>> {
        self.db.get_dedup(hash)?.map(decode_dedup_value).transpose()
    }

    pub(crate) fn multi_get_dedup(
        &self,
        hashes: &[ContentHash],
    ) -> OnyxResult<Vec<Option<DedupEntry>>> {
        self.db
            .multi_get_dedup(hashes)?
            .into_iter()
            .map(|value| value.map(decode_dedup_value).transpose())
            .collect()
    }

    pub(crate) fn multi_dedup_entries_are_live(
        &self,
        entries: &[(ContentHash, DedupEntry)],
    ) -> OnyxResult<Vec<bool>> {
        let metadb_entries: Vec<(ContentHash, DedupValue)> = entries
            .iter()
            .map(|(hash, entry)| (*hash, to_dedup_value(entry)))
            .collect();
        Ok(self.db.multi_dedup_entries_are_live(&metadb_entries)?)
    }

    pub(crate) fn atomic_batch_write(
        &self,
        vol_id: &VolumeId,
        batch_values: &[(Lba, BlockmapValue)],
        new_refcount: u32,
    ) -> OnyxResult<HashMap<Pba, RemapCleanup>> {
        let (cleanups, _accepted) =
            self.atomic_batch_write_with_dedup(vol_id, batch_values, new_refcount, &[], &[])?;
        Ok(cleanups)
    }

    pub(crate) fn atomic_batch_write_with_dedup(
        &self,
        vol_id: &VolumeId,
        batch_values: &[(Lba, BlockmapValue)],
        new_refcount: u32,
        dedup_entries: &[(ContentHash, DedupEntry)],
        seqs: &[u64],
    ) -> OnyxResult<(HashMap<Pba, RemapCleanup>, Vec<bool>)> {
        debug_assert!(seqs.is_empty() || seqs.len() == batch_values.len());
        if batch_values.is_empty() {
            self.put_dedup_entries(dedup_entries)?;
            return Ok((HashMap::new(), Vec::new()));
        }
        let ord = self.volume_ordinal(vol_id)?;
        let _ = new_refcount;
        let mut tx = self.db.begin();
        let remap_ops = emit_l2p_remap_runs(&mut tx, ord, batch_values, seqs, 0);
        for (hash, entry) in dedup_entries {
            tx.put_dedup(*hash, to_dedup_value(entry));
        }
        // Stage the metadb update without waiting for the old per-LSN
        // dispatch path. Durability is via the LV2 buffer; the metadb
        // fold runs at the next BFG sync.
        let (_, outcomes) = tx.commit_staged_with_outcomes()?;
        newly_zeroed_from_remaps(
            batch_values.iter().map(|(_, value)| *value),
            outcomes.into_iter().take(remap_ops).collect(),
        )
    }

    pub(crate) fn atomic_batch_write_packed(
        &self,
        batch_values: &[(VolumeId, Lba, BlockmapValue)],
        _new_pba: Pba,
        _new_refcount: u32,
    ) -> OnyxResult<HashMap<Pba, RemapCleanup>> {
        let (cleanups, _accepted) = self.atomic_batch_write_packed_with_dedup(
            batch_values,
            _new_pba,
            _new_refcount,
            &[],
            &[],
        )?;
        Ok(cleanups)
    }

    pub(crate) fn atomic_batch_write_packed_with_dedup(
        &self,
        batch_values: &[(VolumeId, Lba, BlockmapValue)],
        _new_pba: Pba,
        _new_refcount: u32,
        dedup_entries: &[(ContentHash, DedupEntry)],
        seqs: &[u64],
    ) -> OnyxResult<(HashMap<Pba, RemapCleanup>, Vec<bool>)> {
        debug_assert!(seqs.is_empty() || seqs.len() == batch_values.len());
        if batch_values.is_empty() {
            self.put_dedup_entries(dedup_entries)?;
            return Ok((HashMap::new(), Vec::new()));
        }
        let mut tx = self.db.begin();
        let mut new_values = Vec::with_capacity(batch_values.len());
        let mut ordinal_cache: HashMap<&str, VolumeOrdinal> = HashMap::new();
        for (i, (vol_id, lba, value)) in batch_values.iter().enumerate() {
            let ord = match ordinal_cache.get(vol_id.0.as_str()) {
                Some(ord) => *ord,
                None => {
                    let ord = self.volume_ordinal(vol_id)?;
                    ordinal_cache.insert(vol_id.0.as_str(), ord);
                    ord
                }
            };
            tx.l2p_remap(
                ord,
                lba.0,
                to_l2p_value_with_seq(value, seq_for(seqs, i)),
                None,
            );
            new_values.push(*value);
        }
        for (hash, entry) in dedup_entries {
            tx.put_dedup(*hash, to_dedup_value(entry));
        }
        // Same staged metadb commit path as `atomic_batch_write_with_dedup`.
        let (_, outcomes) = tx.commit_staged_with_outcomes()?;
        let remap_count = new_values.len();
        newly_zeroed_from_remaps(new_values, outcomes.into_iter().take(remap_count).collect())
    }

    pub(crate) fn atomic_batch_write_multi(
        &self,
        units: &[(&VolumeId, &[(Lba, BlockmapValue)], u32)],
    ) -> OnyxResult<HashMap<Pba, RemapCleanup>> {
        let (cleanups, _accepted) = self.atomic_batch_write_multi_with_dedup(units, &[], &[])?;
        Ok(cleanups)
    }

    pub(crate) fn atomic_batch_write_multi_with_dedup(
        &self,
        units: &[(&VolumeId, &[(Lba, BlockmapValue)], u32)],
        dedup_entries: &[(ContentHash, DedupEntry)],
        seqs: &[u64],
    ) -> OnyxResult<(HashMap<Pba, RemapCleanup>, Vec<bool>)> {
        self.atomic_batch_write_multi_with_dedup_deferred(units, dedup_entries, seqs)?
            .recv()
    }

    /// Deferred counterpart to [`Self::atomic_batch_write_multi_with_dedup`].
    /// Issues the commit and returns a handle that resolves to the same
    /// `(HashMap<Pba, RemapCleanup>, Vec<bool>)` tuple — synchronously
    /// when the metadb-side flag is off (handle pre-populated), at
    /// the next L2P compactor pass otherwise.
    ///
    /// Onyx commit_worker can pipeline multiple in-flight commits per
    /// volume by issuing several `_deferred` calls before draining
    /// their handles; the sync wrapper above is the back-compat
    /// entry point (`recv()` immediately on the handle).
    pub(crate) fn atomic_batch_write_multi_with_dedup_deferred(
        &self,
        units: &[(&VolumeId, &[(Lba, BlockmapValue)], u32)],
        dedup_entries: &[(ContentHash, DedupEntry)],
        seqs: &[u64],
    ) -> OnyxResult<DeferredCleanupHandle> {
        let total_lbas: usize = units.iter().map(|(_, b, _)| b.len()).sum();
        debug_assert!(seqs.is_empty() || seqs.len() == total_lbas);
        if units.is_empty() {
            self.put_dedup_entries(dedup_entries)?;
            return Ok(DeferredCleanupHandle::ready(Ok((
                HashMap::new(),
                Vec::new(),
            ))));
        }
        let mut tx = self.db.begin();
        let mut new_values = Vec::new();
        let mut flat_idx: usize = 0;
        let mut remap_ops = 0usize;
        for (vol_id, batch_values, new_refcount) in units {
            let _ = new_refcount;
            let ord = self.volume_ordinal(vol_id)?;
            // Each unit's batch_values is contiguous LBAs by construction
            // (one CompressedUnit / one passthrough sub-batch); emit one
            // range op per maximal contiguous LBA run within the unit.
            remap_ops += emit_l2p_remap_runs(&mut tx, ord, batch_values, seqs, flat_idx);
            for (_, value) in *batch_values {
                new_values.push(*value);
            }
            flat_idx += batch_values.len();
        }
        for (hash, entry) in dedup_entries {
            tx.put_dedup(*hash, to_dedup_value(entry));
        }
        // The old deferred-outcome surface parked outcomes in the L2P
        // compactor's per-pass drain so the caller could pipeline
        // multiple in-flight commits before paying the per-LSN dispatch
        // wait. The staged path removes that wait entirely: outcomes
        // are materialised synchronously on the caller thread, so the
        // handle returned here is always pre-populated (`Ready`). Onyx
        // commit_worker still drives the call site through the deferred
        // surface, but `.recv()` returns immediately. The LSN flows
        // through `ready_with_lsn` so the per-volume sequencer's
        // `handle.lsn()` contract is preserved.
        let (lsn, outcomes) = tx.commit_staged_with_outcomes()?;
        let result = newly_zeroed_from_remaps(
            new_values,
            outcomes.into_iter().take(remap_ops).collect::<Vec<_>>(),
        );
        Ok(DeferredCleanupHandle::ready_with_lsn(result, lsn))
    }

    pub(crate) fn put_dedup_entries(
        &self,
        entries: &[(ContentHash, DedupEntry)],
    ) -> OnyxResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        if entries.len() > DEDUP_PERSIST_BATCH_LIMIT {
            for chunk in entries.chunks(DEDUP_PERSIST_BATCH_LIMIT) {
                self.put_dedup_entries(chunk)?;
            }
            return Ok(());
        }

        let mut tx = self.db.begin();
        for (hash, entry) in entries {
            tx.put_dedup(*hash, to_dedup_value(entry));
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn delete_dedup_index(&self, hash: &ContentHash) -> OnyxResult<()> {
        let mut tx = self.db.begin();
        tx.delete_dedup(*hash);
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn delete_dedup_index_if_matches(
        &self,
        hash: &ContentHash,
        mapping: &BlockmapValue,
    ) -> OnyxResult<bool> {
        let entry = BlockmapValue {
            flags: 0,
            ..*mapping
        }
        .to_dedup_entry();
        Ok(self
            .db
            .compare_delete_dedup(*hash, to_dedup_value(&entry))?)
    }

    pub(crate) fn delete_dedup_entries_if_match(
        &self,
        entries: &[(ContentHash, BlockmapValue)],
    ) -> OnyxResult<Vec<bool>> {
        let expected: Vec<_> = entries
            .iter()
            .map(|(hash, mapping)| {
                let unflagged = BlockmapValue {
                    flags: 0,
                    ..*mapping
                };
                (*hash, to_dedup_value(&unflagged.to_dedup_entry()))
            })
            .collect();
        Ok(self.db.compare_delete_dedup_many(&expected)?)
    }

    pub(crate) fn dedup_lap_steps(&self) -> usize {
        self.db.dedup_lap_steps()
    }

    pub(crate) fn visit_dedup_lap_step(
        &self,
        step: usize,
        mut visit: impl FnMut(ContentHash, DedupEntry),
    ) -> OnyxResult<()> {
        let mut undecodable = None;
        self.db
            .visit_dedup_lap_step(step, |hash, value| match decode_dedup_value(value) {
                Ok(entry) => visit(hash, entry),
                Err(e) => undecodable = Some(e),
            })?;
        undecodable.map_or(Ok(()), Err)
    }

    pub(crate) fn compare_put_dedup_index(
        &self,
        hash: &ContentHash,
        old_entry: &DedupEntry,
        new_entry: &DedupEntry,
    ) -> OnyxResult<bool> {
        Ok(self.db.compare_put_dedup(
            *hash,
            to_dedup_value(old_entry),
            to_dedup_value(new_entry),
        )?)
    }

    pub(crate) fn dedup_entry_is_live(
        &self,
        hash: &ContentHash,
        entry: &DedupEntry,
    ) -> OnyxResult<bool> {
        // Hot-path liveness check (one per dedup hit). Two semantics:
        //   1. Re-lookup the forward index for `hash`. If it still
        //      points at exactly `entry` (same pba + payload), the
        //      original lookup hasn't been superseded by a concurrent
        //      re-registration or tombstoned by old-mapping cleanup.
        //   2. Short-circuit if the entry's pba already nets to refcount 0.
        //      Cleanup runs lazily; the forward entry can momentarily point
        //      at a doomed pba whose final decref already landed. Treating
        //      it as live here would let us bump a refcount that's about
        //      to be reclaimed.
        Ok(self.multi_dedup_entries_are_live(&[(*hash, *entry)])?[0])
    }

    pub(crate) fn scan_all_blockmap_entries(
        &self,
    ) -> OnyxResult<Vec<(VolumeId, Lba, BlockmapValue)>> {
        let mut entries = Vec::new();
        self.scan_all_blockmap_entries_with(&mut |volume, lba, value| {
            entries.push((volume.clone(), lba, value));
        })?;
        Ok(entries)
    }

    pub(crate) fn scan_all_blockmap_entries_with(
        &self,
        callback: &mut dyn FnMut(&VolumeId, Lba, BlockmapValue),
    ) -> OnyxResult<()> {
        let volumes = self.list_volumes()?;
        for volume in volumes {
            let ord = self.volume_ordinal(&volume.id)?;
            let lba_count = volume.size_bytes / u64::from(volume.block_size);
            let mut decode_error = None;
            let scan_result = self.db.scan_range_unordered_chunked(
                ord,
                0,
                lba_count,
                BLOCKMAP_SCAN_CHUNK_LBAS,
                |lba, value| {
                    match decode_l2p_value(value) {
                        Ok(decoded) => callback(&volume.id, Lba(lba), decoded),
                        Err(err) => {
                            decode_error = Some(err);
                            return Err(onyx_metadb::MetaDbError::Corruption(
                                "onyx blockmap decode failed".into(),
                            ));
                        }
                    }
                    Ok(())
                },
            );
            if let Some(err) = decode_error {
                return Err(err);
            }
            scan_result?;
        }
        Ok(())
    }

    pub(crate) fn scan_blockmap_range(
        &self,
        vol_id: &VolumeId,
        start_lba: Lba,
        count: u64,
        callback: &mut dyn FnMut(Lba, BlockmapValue),
    ) -> OnyxResult<()> {
        if count == 0 {
            return Ok(());
        }
        let ord = self.volume_ordinal(vol_id)?;
        let end = start_lba.0.saturating_add(count);
        let mut decode_error = None;
        let scan_result = self.db.scan_range_unordered_chunked(
            ord,
            start_lba.0,
            end,
            BACKGROUND_SCAN_CHUNK_LBAS,
            |lba, value| {
                match decode_l2p_value(value) {
                    Ok(decoded) => callback(Lba(lba), decoded),
                    Err(err) => {
                        decode_error = Some(err);
                        return Err(onyx_metadb::MetaDbError::Corruption(
                            "onyx blockmap decode failed".into(),
                        ));
                    }
                }
                Ok(())
            },
        );
        if let Some(err) = decode_error {
            return Err(err);
        }
        scan_result?;
        Ok(())
    }

    pub(crate) fn count_blockmap_refs_for_pba(&self, target: Pba) -> OnyxResult<u32> {
        let mut count = 0u32;
        self.scan_all_blockmap_entries_with(&mut |_, _, value| {
            if value.pba == target {
                count = count.saturating_add(1);
            }
        })?;
        Ok(count)
    }

    pub(crate) fn has_any_blockmap_ref(&self, target: Pba) -> OnyxResult<bool> {
        let mut found = false;
        self.scan_all_blockmap_entries_with(&mut |_, _, value| {
            if !value.is_zero()
                && value
                    .physical_pbas(crate::types::BLOCK_SIZE)
                    .any(|pba| pba == target)
            {
                found = true;
            }
        })?;
        Ok(found)
    }

    /// Batched counterpart to the old single-extent blockmap-reference check:
    /// given candidate extents as `(start_pba, blocks)`, perform ONE scan of
    /// every volume and snapshot and return, per candidate (input order),
    /// whether any mapping references a PBA inside it. Early-exits the scan
    /// once every candidate has been marked referenced.
    ///
    /// This collapses GC retired-extent reclaim from `O(retired × all_L2P)`
    /// (one full scan per extent) to a single scan per cycle. Retired extents
    /// handed in by the reclaim path are coalesced and non-overlapping, so each
    /// PBA is covered by at most one candidate; the covering lookup is a binary
    /// search over candidates sorted by start.
    pub(crate) fn referenced_extents(&self, extents: &[(Pba, u32)]) -> OnyxResult<Vec<bool>> {
        // Indices sorted by start PBA (skipping zero-length candidates) for the
        // O(log n) covering lookup inside the scan callback.
        let mut order: Vec<usize> = (0..extents.len()).filter(|&i| extents[i].1 != 0).collect();
        order.sort_unstable_by_key(|&i| extents[i].0 .0);
        if order.is_empty() {
            return Ok(vec![false; extents.len()]);
        }
        let referenced: Vec<AtomicBool> = extents.iter().map(|_| AtomicBool::new(false)).collect();
        let remaining = AtomicUsize::new(order.len());

        // ONE fold-consistent scan: metadb holds `tree.read()` per shard across
        // BOTH the folded read-view scan AND the l2p_buffer scan, so a
        // concurrent BFG fold can't make a migrating reference (e.g. a
        // packed-slot sibling mid-fold) transiently invisible between two
        // unsynchronised passes. This is LOAD-BEARING: a plain two-pass reverify
        // (even buffer-first + publish-before-clear, even paired with the
        // reclaim-age grace) let the premature-free CRC back in (soak-proven
        // 2026-06-08 AND 2026-06-09). ⚠ The `tree.read()` blocks the
        // fold/checkpoint `tree.write()` for the whole walk → multi-second
        // commit-apply spikes; a latency fix must keep this consistency, not
        // drop it. See fixb_soak_exposed_referenced_extents_race.
        let scan = self.db.scan_l2p_reachable_parallel(1, |value| {
            let decoded = decode_l2p_value(value)
                .map_err(|err| onyx_metadb::MetaDbError::Corruption(err.to_string()))?;
            if decoded.is_zero() {
                return Ok(());
            }
            for pba in decoded.physical_pbas(crate::types::BLOCK_SIZE) {
                // Rightmost candidate whose start <= pba is the only one that
                // can cover it (candidates are non-overlapping).
                let pos = order.partition_point(|&i| extents[i].0 .0 <= pba.0);
                let Some(&idx) = pos.checked_sub(1).and_then(|pos| order.get(pos)) else {
                    continue;
                };
                let (start, blocks) = extents[idx];
                if pba.0 < start.0 + u64::from(blocks)
                    && !referenced[idx].swap(true, Ordering::Relaxed)
                    && remaining.fetch_sub(1, Ordering::Relaxed) == 1
                {
                    return Err(onyx_metadb::MetaDbError::Corruption(
                        "referenced_extents: all candidates marked (early stop)".into(),
                    ));
                }
            }
            Ok(())
        });
        if remaining.load(Ordering::Relaxed) != 0 {
            scan?;
        }
        Ok(referenced.into_iter().map(AtomicBool::into_inner).collect())
    }

    /// Every unit that a volume or a snapshot has in one of `extents`, once, as one of its
    /// mappings. One scan of all mappings, from up to `threads` threads. Nothing waits for it: a
    /// unit that moves to another LBA meanwhile can be missing.
    ///
    /// By the time the caller looks at a unit it can be gone, and its blocks have something else,
    /// unless they were pinned before this call. An error as soon as `is_wanted` says no.
    pub(crate) fn units_on(
        &self,
        extents: &[(Pba, u32)],
        threads: usize,
        is_wanted: &(dyn Fn() -> bool + Sync),
    ) -> OnyxResult<Vec<BlockmapValue>> {
        let mut sorted: Vec<(u64, u64)> =
            extents.iter().map(|(start, count)| (start.0, start.0 + u64::from(*count))).collect();
        sorted.sort_unstable();
        // Apart from each other, so that only the last one that starts early enough can match.
        let mut parts: Vec<(u64, u64)> = Vec::new();
        for (start, end) in sorted.into_iter().filter(|(start, end)| start < end) {
            match parts.last_mut() {
                Some(last) if start <= last.1 => last.1 = last.1.max(end),
                _ => parts.push((start, end)),
            }
        }
        if parts.is_empty() {
            return Ok(Vec::new());
        }
        let units = Mutex::new(HashMap::new());
        self.db.scan_l2p_reachable_now(threads, |value| {
            if !is_wanted() {
                return Err(onyx_metadb::MetaDbError::Stopped);
            }
            let unit = decode_l2p_value(value)
                .map_err(|err| onyx_metadb::MetaDbError::Corruption(err.to_string()))?;
            let start = unit.pba.0;
            let end = start + u64::from(unit.physical_blocks(crate::types::BLOCK_SIZE));
            let before = parts.partition_point(|part| part.0 < end);
            if start < end && before > 0 && parts[before - 1].1 > start {
                let id = (start, unit.slot_offset, unit.unit_compressed_size, unit.crc32);
                units.lock().unwrap().insert(id, unit);
            }
            Ok(())
        })?;
        Ok(units.into_inner().unwrap().into_values().collect())
    }

    pub(crate) fn iter_refcounts(&self) -> OnyxResult<Vec<(Pba, u32)>> {
        self.db
            .iter_refcounts()?
            .map(|item| {
                let (pba, rc) = item?;
                Ok((from_metadb_pba(pba), rc))
            })
            .collect()
    }

    pub(crate) fn iter_dedup_entries(&self) -> OnyxResult<Vec<(ContentHash, DedupEntry)>> {
        self.db
            .iter_dedup()?
            .map(|item| {
                let (hash, value) = item?;
                Ok((hash, decode_dedup_value(value)?))
            })
            .collect()
    }

    /// Resumable, bounded scan over the dedup forward index — the scalable
    /// alternative to [`Self::iter_dedup_entries`] for background sweeps. Returns
    /// up to `limit` decoded entries from `cursor`, plus the resume cursor and a
    /// `wrapped` flag (a full pass completed). O(`limit`) — does not materialise
    /// the whole index, so it scales to a multi-billion-entry index where
    /// `iter_dedup_entries` would allocate hundreds of GiB.
    pub(crate) fn scan_dedup_from(
        &self,
        cursor: onyx_metadb::DedupScanCursor,
        limit: usize,
    ) -> OnyxResult<(
        Vec<(ContentHash, DedupEntry)>,
        onyx_metadb::DedupScanCursor,
        bool,
    )> {
        let batch = self.db.scan_dedup_from(cursor, limit)?;
        let entries = batch
            .entries
            .into_iter()
            .map(|(hash, value)| Ok((hash, decode_dedup_value(value)?)))
            .collect::<OnyxResult<Vec<_>>>()?;
        Ok((entries, batch.next, batch.wrapped))
    }

    /// Call `mark` for every block the metadata still references, from up to
    /// `threads` threads, in no order and possibly more than once per block.
    pub(crate) fn for_each_allocated_block(
        &self,
        threads: usize,
        mark: impl Fn(Pba) + Sync,
    ) -> OnyxResult<()> {
        // Diagnostic classifier (ONYX_PBA_TRACE=1): snapshot which source
        // reserved each PBA in this scan so CRC sites can report membership.
        crate::space::free_trace::classifier_reset();
        let undecodable = |err: OnyxError| onyx_metadb::MetaDbError::Corruption(err.to_string());
        // COMPLETE L2P read-view = folded paged tree UNION the l2p_buffer
        // (committed-but-not-yet-folded staged mappings). `scan_all_blockmap_entries`
        // / `scan_range_unordered_chunked` only see the folded tree; on a heavily
        // overwritten (REUSED) pool the l2p_buffer holds many committed single-block
        // mappings that have not yet drained. Omitting them makes
        // `rebuild_from_metadata` treat a still-live block as a free gap → the next
        // allocation reuses it → foreground CRC + `retire_extent ... overlaps free
        // extent` (soak-reproduced on a reused chunklet pool 2026-07-02;
        // fresh-init-each-run masked it because the l2p_buffer was ~empty). The GC
        // reclaim gate (`referenced_extents`) scans tree ∪ l2p_buffer too; the
        // free-list builder MUST use the same read-view or it frees exactly what
        // the reclaim gate would protect.
        //
        // Snapshots are part of it: a block the volume has overwritten since
        // the snapshot is reachable from nowhere else, and the restart that
        // forgets it hands it to the next writer.
        self.db.scan_l2p_reachable_parallel(threads, |value| {
            let decoded = decode_l2p_value(value).map_err(undecodable)?;
            if !decoded.is_zero() {
                for pba in decoded.physical_pbas(crate::types::BLOCK_SIZE) {
                    crate::space::free_trace::mark_reserved_blockmap(pba);
                    mark(pba);
                }
            }
            Ok(())
        })?;
        // Also reserve PBAs referenced by the dedup_index. A promoted dedup
        // entry (hash → pba) keeps its block alive at rc>0 even after every L2P
        // sharer LBA has been overwritten (until orphan-reclaim demotes it).
        // Such "dedup-only" blocks are NOT in the blockmap scan above; omitting
        // them makes `rebuild_from_metadata` treat a still-referenced block as a
        // free gap on restart → the next allocation reuses it → CRC corruption +
        // a flood of dedup verify mismatches ("dedup entry overlaps free
        // extent"). rebuild rebuilds only the allocator free list (not refcount),
        // so the freed block still has rc>0 and the two views desynchronize.
        self.db.for_each_dedup_parallel(threads, |_hash, value| {
            let entry = decode_dedup_value(value).map_err(undecodable)?;
            for pba in entry
                .to_blockmap_value()
                .physical_pbas(crate::types::BLOCK_SIZE)
            {
                crate::space::free_trace::mark_reserved_dedup(pba);
                mark(pba);
            }
            Ok(())
        })?;
        Ok(())
    }

    pub(crate) fn sync_durable(&self) -> OnyxResult<u64> {
        self.checkpoint.sync()
    }

    pub(crate) fn drain_deferred_reclaim_durable(&self) -> OnyxResult<usize> {
        Ok(self.db.drain_deferred_reclaim_durable()?)
    }

    pub(crate) fn set_buffer_applied_watermark(&self, seq: u64) {
        self.db.set_buffer_applied_watermark(seq);
    }

    pub(crate) fn durable_until(&self) -> Option<std::time::Instant> {
        let mut time = self.durable_time.lock().unwrap();
        let now = std::time::Instant::now();
        let (open, durable) = self.db.open_and_durable_group();
        time.update(now, open, durable)
    }

    /// See `onyx_metadb::Db::flush_data_before_sync`.
    pub(crate) fn flush_data_before_sync(
        &self,
        flush: impl Fn() -> OnyxResult<()> + Send + Sync + 'static,
    ) {
        let error = |error: OnyxError| std::io::Error::other(error.to_string()).into();
        self.db.flush_data_before_sync(Arc::new(move || flush().map_err(error)));
    }

    pub(crate) fn durable_buffer_applied_watermark(&self) -> u64 {
        self.db.durable_buffer_applied_watermark()
    }

    pub(crate) fn request_durable_checkpoint(&self) -> OnyxResult<()> {
        self.checkpoint.request_async()
    }

    pub(crate) fn try_request_durable_checkpoint(&self) -> OnyxResult<bool> {
        self.checkpoint.try_request_async()
    }

    pub(crate) fn dirty_pages_estimate(&self) -> usize {
        self.db.dirty_pages_estimate()
    }

    // ---- online cuckoo dedup-index modulus resize (driven by DedupScanner) ----

    pub(crate) fn dedup_migration_status(&self) -> DedupMigrationStatus {
        self.db.dedup_migration_status()
    }

    pub(crate) fn dedup_resize_begin(&self, target_bucket_count: u64) -> OnyxResult<()> {
        Ok(self.db.dedup_resize_begin(target_bucket_count)?)
    }

    pub(crate) fn dedup_migrate_step(
        &self,
        start_page: usize,
        max_pages: usize,
    ) -> OnyxResult<MigrateStepStats> {
        Ok(self.db.dedup_migrate_step(start_page, max_pages)?)
    }

    pub(crate) fn dedup_resize_finish(&self) -> OnyxResult<()> {
        Ok(self.db.dedup_resize_finish()?)
    }

    pub(crate) fn try_request_durable_checkpoint_token(&self) -> OnyxResult<Option<u64>> {
        self.checkpoint.try_request_async_token()
    }

    pub(crate) fn durable_checkpoint_outcome(
        &self,
        token: u64,
    ) -> OnyxResult<Option<crate::meta::store::DurableCheckpointOutcome>> {
        self.checkpoint.checkpoint_outcome(token)
    }

    /// Test-only: arm this backend's checkpoint failpoint (injects a fatal
    /// `CapacityExhausted` on the next checkpoint) to exercise the fence path.
    #[cfg(test)]
    pub(crate) fn arm_checkpoint_capacity_fail(&self) {
        self.checkpoint.arm_capacity_fail();
    }

    pub(crate) fn memory_stats(&self) -> OnyxResult<MetaMemorySnapshot> {
        let mut snapshot = MetaMemorySnapshot::from_metadb(
            self.db.last_applied_lsn_best_effort(),
            self.db.high_water(),
            self.db.free_list_len() as u64,
            self.db.dedup_tier_sizes_best_effort(),
            self.db.cache_stats(),
            self.db.metrics_snapshot(),
            self.db.pending_state_best_effort(),
        );
        snapshot.meta_capacity_pages = self.db.page_capacity().unwrap_or(0);
        Ok(snapshot)
    }

    pub(crate) fn scan_dedup_skipped(
        &self,
        vol_id: &VolumeId,
        start: Lba,
        count: u64,
    ) -> OnyxResult<Vec<(Lba, BlockmapValue)>> {
        let mut skipped = Vec::new();
        self.scan_blockmap_range(vol_id, start, count, &mut |lba, value| {
            if value.flags & FLAG_DEDUP_SKIPPED != 0 {
                skipped.push((lba, value));
            }
        })?;
        skipped.sort_unstable_by_key(|(lba, _)| lba.0);
        Ok(skipped)
    }

    pub(crate) fn update_blockmap_flags(
        &self,
        vol_id: &VolumeId,
        lba: Lba,
        new_flags: u8,
    ) -> OnyxResult<()> {
        let ord = self.volume_ordinal(vol_id)?;
        // Read the raw L2pValue so we can carry its commit seq through
        // and use it as the seq_guard at apply time. Plain
        // `get_mapping` decodes only the BlockmapValue payload and
        // drops the trailing 8 B seq, which is the field metadb's
        // `apply_l2p_remap` checks. Without this, the tx below would
        // emit seq=0 and `seq_guard_rejects` short-circuits — a
        // concurrent buffer-flusher commit landing between our get and
        // the apply would be silently clobbered. See the
        // `update_blockmap_flags_seq0_must_not_clobber_newer_write`
        // regression test for the exact race.
        let Some(raw) = self.db.get(ord, lba.0)? else {
            return Ok(());
        };
        let observed_seq = raw.seq();
        let Some(mut value) = blockmap_from_l2p_bytes(&raw.0) else {
            return Ok(());
        };
        if value.flags == new_flags {
            return Ok(());
        }
        value.flags = new_flags;
        let mut tx = self.db.begin();
        // Re-emit with the same seq we observed. The apply path's
        // `seq_guard_rejects` will accept the equal-seq update (no
        // concurrent commit) and reject the strictly-less-than case
        // (a newer flusher commit raced us), preserving the invariant
        // that newer seqs win.
        tx.l2p_remap(
            ord,
            lba.0,
            to_l2p_value_with_seq(&value, observed_seq),
            None,
        );
        // Same staged metadb commit path as `atomic_batch_write_with_dedup`.
        // No LV3 write; this is a flag-bit edit on an existing mapping.
        // Crash safety: if this flag-clear is lost, the next scanner
        // cycle re-processes the LBA — idempotent.
        tx.commit_staged_with_outcomes()?;
        Ok(())
    }

    pub(crate) fn atomic_dedup_hit(
        &self,
        vol_id: &VolumeId,
        lba: Lba,
        new_value: &BlockmapValue,
        _hash: &ContentHash,
        seq: u64,
    ) -> OnyxResult<Option<RemapCleanup>> {
        let ord = self.volume_ordinal(vol_id)?;
        let mut tx = self.db.begin();
        tx.l2p_remap(
            ord,
            lba.0,
            to_l2p_value_with_seq(new_value, seq),
            Some((to_metadb_pba(new_value.pba), 1)),
        );
        // Dedup-hit has no LV3 write — it just remaps an LBA onto an
        // existing PBA. Crash before the commit checkpoints rolls the
        // state back to "pre-hit": the LBA still points to its previous
        // PBA, refcounts unchanged. The buffer's pending entry stays
        // visible to the flusher and will be re-hashed on the next
        // cycle, so the worst case is a single missed dedup hit, not
        // data loss. Uses the same staged metadb commit path as
        // `atomic_batch_write_with_dedup`.
        let (_, outcomes) = tx.commit_staged_with_outcomes()?;
        let (newly_zeroed, _accepted) = newly_zeroed_from_remaps([*new_value], outcomes)?;
        Ok(newly_zeroed.into_iter().next().map(|(_, cleanup)| cleanup))
    }

    pub(crate) fn atomic_batch_dedup_hits(
        &self,
        vol_id: &VolumeId,
        hits: &[(Lba, BlockmapValue, ContentHash)],
    ) -> OnyxResult<(Vec<DedupHitResult>, HashMap<Pba, RemapCleanup>)> {
        self.atomic_batch_dedup_hits_with_promote(vol_id, hits, &[], &[])
    }

    pub(crate) fn atomic_batch_dedup_hits_with_promote(
        &self,
        vol_id: &VolumeId,
        hits: &[(Lba, BlockmapValue, ContentHash)],
        promote_entries: &[(ContentHash, DedupEntry)],
        seqs: &[u64],
    ) -> OnyxResult<(Vec<DedupHitResult>, HashMap<Pba, RemapCleanup>)> {
        debug_assert!(seqs.is_empty() || seqs.len() == hits.len());
        if hits.is_empty() && promote_entries.is_empty() {
            return Ok((Vec::new(), HashMap::new()));
        }
        let ord = self.volume_ordinal(vol_id)?;
        // Rc-neutral path: per-WalOp apply runs on per-shard lanes
        // (`apply_l2p_bucket` for L2P, `apply_dedup_indices_to` for
        // dedup), so even within a single tx the L2pRemap may execute
        // before the paired DedupPut bumps rc. Hits whose target PBA
        // is being promoted **must not** carry an `rc >= 1` guard:
        // the target's rc is 0 before this tx, the lane racing the
        // dedup lane would observe rc=0 and reject the remap, and
        // pre-rc-neutral the hot-path L2pRemap itself drove rc so the
        // race didn't exist.
        //
        // Race-safety for the unguarded promote: the dedup pipeline
        // calls `candidate.remove_by_pba(pba)` before
        // `allocator.free(pba)` (see [`buffer::flush::cleanup`]), so
        // any candidate-cache hit on PBA `P` proves `P` has not yet
        // been retired — there is no "promote to a PBA already
        // freed" path to protect against.
        //
        // Non-promote hits (target already in `dedup_index`,
        // `rc >= 1` from the prior DedupPut) keep the guard as a
        // belt-and-suspenders defense against a concurrent
        // FreePbas-driven decref-to-zero.
        //
        // A full index takes no more promotes. The hits still remap: with the
        // entry missing, their target is held by its mappings alone, like any
        // block. (Without authoritative refcounts it would be held by nothing,
        // so there the put has to go in and take its chances.)
        let promote_entries =
            if self.rc_authoritative_reclaim() && !self.db.dedup_index_has_room() {
                &[]
            } else {
                promote_entries
            };
        let promote_hashes: std::collections::HashSet<ContentHash> =
            promote_entries.iter().map(|(h, _)| *h).collect();
        let mut tx = self.db.begin();
        for (i, (lba, value, hash)) in hits.iter().enumerate() {
            let guard = if promote_hashes.contains(hash) {
                None
            } else {
                Some((to_metadb_pba(value.pba), 1))
            };
            tx.l2p_remap(
                ord,
                lba.0,
                to_l2p_value_with_seq(value, seq_for(seqs, i)),
                guard,
            );
        }
        // Promote candidate-cache hits into the persistent dedup
        // tables. Atomic with the LBA remaps: if the commit succeeds,
        // both happen; if it fails, neither. Use unguarded `put_dedup`
        // for the same reason the L2pRemap is unguarded above — the
        // candidate cache eviction contract closes the race window.
        for (hash, entry) in promote_entries {
            tx.put_dedup(*hash, to_dedup_value(entry));
        }
        // Same reasoning as `atomic_dedup_hit`: no LV3 write, refcount
        // guard inside metadb handles the race against a concurrent
        // decref-to-zero, and crash rolls back atomically.
        // Same staged metadb commit path as `atomic_batch_write_with_dedup`.
        let (_, outcomes) = tx.commit_staged_with_outcomes()?;
        dedup_hit_results_from_remaps(hits, outcomes)
    }
}

/// Offline audit entry point: open metadb on the meta LD `meta_backend` and
/// run the same reachability/orphan-page scan `metadb-verify` runs for the
/// plain-file backend. The audit open never initialises a fresh MetaDB and
/// disables continuous background mutation, but it is not a strictly
/// read-only open: chunklet may already have reconciled the pool, and MetaDB
/// may replay lifecycle records and persist the recovery result. Callers own
/// opening the chunklet pool exclusively first (e.g.
/// `chunklet_pool::open_role_backend`) — the live engine must not hold its
/// flock.
pub fn verify_meta_ld(
    config: &MetaConfig,
    meta_backend: Arc<crate::io::block_backend::ChunkletBackend>,
    options: onyx_metadb::VerifyOptions,
) -> OnyxResult<onyx_metadb::VerifyReport> {
    let db = open_meta_ld_for_offline_audit(config, meta_backend)?;
    Ok(db.verify(options)?)
}

/// One volume's result in an offline chunklet-backed MetaDB point probe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetaDbProbeVolume {
    pub volume_ordinal: VolumeOrdinal,
    pub mapping: Option<MetaDbProbeMapping>,
}

/// Decoded Onyx payload plus the MetaDB-owned L2P trailer fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetaDbProbeMapping {
    pub pba: u64,
    /// `None` for an explicit zero mapping, whose PBA field is ignored.
    pub refcount: Option<u32>,
    pub commit_seq: u64,
    pub birth_lsn: u64,
    pub compression: u8,
    pub unit_compressed_size: u32,
    pub unit_original_size: u32,
    pub unit_lba_count: u16,
    pub offset_in_unit: u16,
    pub crc32: u32,
    pub slot_offset: u16,
    pub flags: u8,
    pub is_zero: bool,
}

/// Optional independent refcount point query requested with `--pba`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetaDbProbePba {
    pub pba: u64,
    pub refcount: u32,
}

/// Complete result of one bounded, offline MetaDB probe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetaDbProbeReport {
    pub lba: u64,
    pub volumes: Vec<MetaDbProbeVolume>,
    pub explicit_pba: Option<MetaDbProbePba>,
}

/// Open chunklet-backed MetaDB for an offline audit and perform bounded point
/// lookups.
///
/// The caller must own an exclusive chunklet pool open, which naturally
/// enforces the offline-only contract. The open can perform required pool
/// reconciliation and MetaDB lifecycle recovery before the query, but all
/// continuous background mutators are disabled. The query walks only the
/// manifest's volume ordinals, performs one L2P lookup per volume, and batches
/// the mapped/explicit PBAs through MetaDB's fold-consistent refcount reader.
/// It never scans L2P or reads LV3 payload data.
pub fn probe_meta_ld(
    config: &MetaConfig,
    meta_backend: Arc<crate::io::block_backend::ChunkletBackend>,
    lba: u64,
    explicit_pba: Option<u64>,
) -> OnyxResult<MetaDbProbeReport> {
    let db = open_meta_ld_for_offline_audit(config, meta_backend)?;

    let mut volumes = Vec::new();
    let mut refcount_pbas = Vec::new();
    for volume in db.manifest().volumes {
        let mapping = match db.get(volume.ord, lba)? {
            Some(raw) => {
                let value = decode_l2p_value(raw).map_err(|err| {
                    OnyxError::Config(format!(
                        "metadb L2P value for volume {} LBA {} is invalid: {err}",
                        volume.ord, lba
                    ))
                })?;
                if !value.is_zero() {
                    refcount_pbas.push(value.pba.0);
                }
                let commit_seq = u64::from_be_bytes(
                    raw.0[L2P_SEQ_OFFSET..L2P_BIRTH_OFFSET]
                        .try_into()
                        .expect("MetaDB L2P seq field has fixed length"),
                );
                let birth_lsn = u64::from_be_bytes(
                    raw.0[L2P_BIRTH_OFFSET..]
                        .try_into()
                        .expect("MetaDB L2P birth field has fixed length"),
                );
                Some(MetaDbProbeMapping {
                    pba: value.pba.0,
                    refcount: None,
                    commit_seq,
                    birth_lsn,
                    compression: value.compression,
                    unit_compressed_size: value.unit_compressed_size,
                    unit_original_size: value.unit_original_size,
                    unit_lba_count: value.unit_lba_count,
                    offset_in_unit: value.offset_in_unit,
                    crc32: value.crc32,
                    slot_offset: value.slot_offset,
                    flags: value.flags,
                    is_zero: value.is_zero(),
                })
            }
            None => None,
        };
        volumes.push(MetaDbProbeVolume {
            volume_ordinal: volume.ord,
            mapping,
        });
    }
    if let Some(pba) = explicit_pba {
        refcount_pbas.push(pba);
    }
    refcount_pbas.sort_unstable();
    refcount_pbas.dedup();

    let refcounts = db.multi_get_refcount_consistent(&refcount_pbas)?;
    let refcounts: HashMap<u64, u32> = refcount_pbas.into_iter().zip(refcounts).collect();
    for volume in &mut volumes {
        if let Some(mapping) = &mut volume.mapping {
            if !mapping.is_zero {
                mapping.refcount = refcounts.get(&mapping.pba).copied();
            }
        }
    }
    let explicit_pba = explicit_pba.map(|pba| MetaDbProbePba {
        pba,
        refcount: refcounts.get(&pba).copied().unwrap_or(0),
    });

    Ok(MetaDbProbeReport {
        lba,
        volumes,
        explicit_pba,
    })
}

/// Byte-occupancy granularity of the per-block claim mask: one bit per
/// `BLOCK_SIZE / 64` bytes, so a 4 KiB block maps onto a `u64`.
const CLAIM_MASK_GRANULES: usize = 64;

/// One L2P or dedup_index entry whose physical unit covers an audited PBA.
///
/// `start_pba` + `slot_offset` is the *physical unit identity*: two claims that
/// agree on it (and on `unit_compressed_size` / `crc32`) are the same unit seen
/// through two references — normal dedup sharing. Two claims that disagree on
/// it while occupying overlapping bytes of the same block cannot both be right.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetaDbPbaClaim {
    /// `"l2p"` or `"dedup_index"`.
    pub source: &'static str,
    pub volume_ordinal: Option<VolumeOrdinal>,
    pub lba: Option<u64>,
    pub dedup_hash: Option<String>,
    pub start_pba: u64,
    pub slot_offset: u16,
    pub unit_compressed_size: u32,
    pub unit_original_size: u32,
    pub unit_lba_count: u16,
    pub offset_in_unit: u16,
    pub compression: u8,
    pub flags: u8,
    pub crc32: u32,
    pub commit_seq: u64,
    pub birth_lsn: u64,
    pub covered_blocks: u32,
    /// Which 64-byte granules of the audited block this claim occupies.
    pub block_mask: u64,
}

impl MetaDbPbaClaim {
    /// Physical unit identity — equal for two references to one unit.
    fn unit_key(&self) -> (u64, u16, u32, u32) {
        (
            self.start_pba,
            self.slot_offset,
            self.unit_compressed_size,
            self.crc32,
        )
    }
}

/// Every claim covering one audited PBA, plus the conflict verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetaDbPbaClaims {
    pub pba: u64,
    pub refcount: u32,
    pub claims: Vec<MetaDbPbaClaim>,
    /// Distinct physical units (by [`MetaDbPbaClaim::unit_key`]) on this block.
    pub distinct_units: usize,
    /// Two distinct units occupy overlapping bytes of this block. Only a
    /// double allocation can produce this; packed fragments share a block at
    /// disjoint `slot_offset`s and dedup sharing repeats one identical unit.
    pub conflicting: bool,
}

/// Result of one offline physical-claim audit over a caller-supplied PBA set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetaDbClaimAuditReport {
    pub volumes_scanned: usize,
    pub l2p_entries_scanned: u64,
    pub dedup_entries_scanned: u64,
    pub requested_pbas: usize,
    /// Audited PBAs no live L2P entry and no dedup entry covers.
    pub unclaimed: Vec<u64>,
    /// Audited PBAs with exactly one physical unit on them.
    pub single_unit: Vec<u64>,
    /// Audited PBAs where two distinct units overlap — proven double allocation.
    pub conflicting: Vec<u64>,
    pub results: Vec<MetaDbPbaClaims>,
}

/// Offline reverse lookup: which L2P / dedup_index entries physically cover
/// each PBA in `pbas`?
///
/// This is the discriminator for a foreground `CRC mismatch` on a mapped LBA.
/// The mapping exists and points at a block whose bytes do not hash to the
/// recorded `crc32`, which leaves exactly two shapes, and they need different
/// fixes:
///
/// * **two overlapping units on the block** (`conflicting`) — the allocator
///   handed the same block to two writers, so one of them ran over live data.
///   The bug is on the free-list side (rebuild gap, premature reclaim, or a
///   double hand-out).
/// * **one unit on the block** (`single_unit`) — nothing else claims it, so the
///   block was written by something that never committed a mapping (a rolled-back
///   transient allocation, a replay write, a GC rewrite) or the read came back
///   wrong from below onyx (chunklet reconstruct / a lost write).
///
/// One full `tree ∪ l2p_buffer` scan per volume plus one dedup_index scan; the
/// per-PBA state is bounded by `pbas`, so memory stays proportional to the
/// audited set, not to the pool.
pub fn audit_pba_claims(
    config: &MetaConfig,
    meta_backend: Arc<crate::io::block_backend::ChunkletBackend>,
    pbas: &[u64],
) -> OnyxResult<MetaDbClaimAuditReport> {
    let db = open_meta_ld_for_offline_audit(config, meta_backend)?;

    let mut wanted: Vec<u64> = pbas.to_vec();
    wanted.sort_unstable();
    wanted.dedup();
    let wanted_set: std::collections::HashSet<u64> = wanted.iter().copied().collect();
    let mut claims: HashMap<u64, Vec<MetaDbPbaClaim>> =
        wanted.iter().map(|&pba| (pba, Vec::new())).collect();

    let mut l2p_entries_scanned: u64 = 0;
    let volumes = db.manifest().volumes;
    for volume in &volumes {
        let ord = volume.ord;
        let mut decode_error = None;
        let scan = db.scan_l2p_live_consistent(ord, |lba, raw| {
            l2p_entries_scanned += 1;
            let value = match decode_l2p_value(raw) {
                Ok(value) => value,
                Err(err) => {
                    decode_error = Some(err);
                    return Err(onyx_metadb::MetaDbError::Corruption(
                        "onyx blockmap decode failed".into(),
                    ));
                }
            };
            if value.is_zero() {
                return Ok(());
            }
            for (pba, mask) in claim_block_masks(&value) {
                if !wanted_set.contains(&pba) {
                    continue;
                }
                let commit_seq = u64::from_be_bytes(
                    raw.0[L2P_SEQ_OFFSET..L2P_BIRTH_OFFSET]
                        .try_into()
                        .expect("MetaDB L2P seq field has fixed length"),
                );
                let birth_lsn = u64::from_be_bytes(
                    raw.0[L2P_BIRTH_OFFSET..]
                        .try_into()
                        .expect("MetaDB L2P birth field has fixed length"),
                );
                claims.entry(pba).or_default().push(MetaDbPbaClaim {
                    source: "l2p",
                    volume_ordinal: Some(ord),
                    lba: Some(lba),
                    dedup_hash: None,
                    start_pba: value.pba.0,
                    slot_offset: value.slot_offset,
                    unit_compressed_size: value.unit_compressed_size,
                    unit_original_size: value.unit_original_size,
                    unit_lba_count: value.unit_lba_count,
                    offset_in_unit: value.offset_in_unit,
                    compression: value.compression,
                    flags: value.flags,
                    crc32: value.crc32,
                    commit_seq,
                    birth_lsn,
                    covered_blocks: value.physical_blocks(crate::types::BLOCK_SIZE),
                    block_mask: mask,
                });
            }
            Ok(())
        });
        if let Some(err) = decode_error {
            return Err(err);
        }
        scan?;
    }

    let mut dedup_entries_scanned: u64 = 0;
    let mut cursor = onyx_metadb::DedupScanCursor::default();
    loop {
        let batch = db.scan_dedup_from(cursor, 4096)?;
        let empty = batch.entries.is_empty();
        for (hash, raw) in batch.entries {
            dedup_entries_scanned += 1;
            let entry = decode_dedup_value(raw)?;
            let value = entry.to_blockmap_value();
            for (pba, mask) in claim_block_masks(&value) {
                if !wanted_set.contains(&pba) {
                    continue;
                }
                claims.entry(pba).or_default().push(MetaDbPbaClaim {
                    source: "dedup_index",
                    volume_ordinal: None,
                    lba: None,
                    dedup_hash: Some(hex_hash(&hash)),
                    start_pba: value.pba.0,
                    slot_offset: value.slot_offset,
                    unit_compressed_size: value.unit_compressed_size,
                    unit_original_size: value.unit_original_size,
                    unit_lba_count: value.unit_lba_count,
                    offset_in_unit: value.offset_in_unit,
                    compression: value.compression,
                    flags: value.flags,
                    crc32: value.crc32,
                    commit_seq: 0,
                    birth_lsn: 0,
                    covered_blocks: value.physical_blocks(crate::types::BLOCK_SIZE),
                    block_mask: mask,
                });
            }
        }
        cursor = batch.next;
        if batch.wrapped || empty {
            break;
        }
    }

    let refcounts = db.multi_get_refcount_consistent(&wanted)?;
    let refcounts: HashMap<u64, u32> = wanted.iter().copied().zip(refcounts).collect();

    let mut unclaimed = Vec::new();
    let mut single_unit = Vec::new();
    let mut conflicting = Vec::new();
    let mut results = Vec::with_capacity(wanted.len());
    for pba in wanted {
        let mut pba_claims = claims.remove(&pba).unwrap_or_default();
        pba_claims.sort_by_key(|claim| (claim.start_pba, claim.slot_offset, claim.lba));
        let mut units: Vec<((u64, u16, u32, u32), u64)> = Vec::new();
        let mut conflict = false;
        for claim in &pba_claims {
            let key = claim.unit_key();
            match units.iter_mut().find(|(existing, _)| *existing == key) {
                Some((_, mask)) => *mask |= claim.block_mask,
                None => {
                    if units
                        .iter()
                        .any(|(_, mask)| mask & claim.block_mask != 0)
                    {
                        conflict = true;
                    }
                    units.push((key, claim.block_mask));
                }
            }
        }
        if pba_claims.is_empty() {
            unclaimed.push(pba);
        } else if units.len() == 1 {
            single_unit.push(pba);
        }
        if conflict {
            conflicting.push(pba);
        }
        results.push(MetaDbPbaClaims {
            pba,
            refcount: refcounts.get(&pba).copied().unwrap_or(0),
            distinct_units: units.len(),
            conflicting: conflict,
            claims: pba_claims,
        });
    }

    Ok(MetaDbClaimAuditReport {
        volumes_scanned: volumes.len(),
        l2p_entries_scanned,
        dedup_entries_scanned,
        requested_pbas: results.len(),
        unclaimed,
        single_unit,
        conflicting,
        results,
    })
}

/// Pool-wide double-allocation census produced by [`census_pba_conflicts`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetaDbConflictCensus {
    pub volumes_scanned: usize,
    pub l2p_entries_scanned: u64,
    pub dedup_entries_scanned: u64,
    /// One record per (claim, covered block) pair.
    pub claim_records: u64,
    pub distinct_blocks: u64,
    /// Blocks with several claim records that all resolve to one unit, or to
    /// units at disjoint byte ranges — normal dedup sharing / packed slots.
    pub shared_blocks: u64,
    pub conflict_blocks: u64,
    /// Conflicting blocks, ascending; truncated to `limit`.
    pub conflict_pbas: Vec<u64>,
    pub truncated: bool,
    /// `(block >> 20, count)` — where the conflicts sit in PBA space.
    pub conflict_buckets_1m: Vec<(u64, u64)>,
    pub max_commit_seq: u64,
    pub conflict_seq_min: u64,
    pub conflict_seq_max: u64,
    /// Ascending deciles of the commit seq of every claim on a conflicting block.
    pub conflict_seq_deciles: Vec<u64>,
}

/// Pool-wide version of [`audit_pba_claims`]: walk every live L2P entry and
/// dedup_index entry once and report every physical block that two distinct
/// units overlap on.
///
/// Memory is one 32-byte record per (claim, covered block) pair — ~2 GiB at
/// 67 M live blocks — so this is an offline-audit tool, not something to wire
/// into open.
pub fn census_pba_conflicts(
    config: &MetaConfig,
    meta_backend: Arc<crate::io::block_backend::ChunkletBackend>,
    limit: usize,
) -> OnyxResult<MetaDbConflictCensus> {
    /// One claim's footprint on one physical block.
    struct Rec {
        pba: u64,
        /// Physical unit identity digest — equal iff the same unit.
        unit: u64,
        mask: u64,
        seq: u64,
    }

    let db = open_meta_ld_for_offline_audit(config, meta_backend)?;
    let mut recs: Vec<Rec> = Vec::new();
    let mut l2p_entries_scanned: u64 = 0;
    let mut max_commit_seq: u64 = 0;

    let volumes = db.manifest().volumes;
    for volume in &volumes {
        let ord = volume.ord;
        let mut decode_error = None;
        let scan = db.scan_l2p_live_consistent(ord, |_lba, raw| {
            l2p_entries_scanned += 1;
            let value = match decode_l2p_value(raw) {
                Ok(value) => value,
                Err(err) => {
                    decode_error = Some(err);
                    return Err(onyx_metadb::MetaDbError::Corruption(
                        "onyx blockmap decode failed".into(),
                    ));
                }
            };
            if value.is_zero() {
                return Ok(());
            }
            let seq = u64::from_be_bytes(
                raw.0[L2P_SEQ_OFFSET..L2P_BIRTH_OFFSET]
                    .try_into()
                    .expect("MetaDB L2P seq field has fixed length"),
            );
            max_commit_seq = max_commit_seq.max(seq);
            let unit = unit_digest(&value);
            for (pba, mask) in claim_block_masks(&value) {
                recs.push(Rec {
                    pba,
                    unit,
                    mask,
                    seq,
                });
            }
            Ok(())
        });
        if let Some(err) = decode_error {
            return Err(err);
        }
        scan?;
    }

    let mut dedup_entries_scanned: u64 = 0;
    let mut cursor = onyx_metadb::DedupScanCursor::default();
    loop {
        let batch = db.scan_dedup_from(cursor, 4096)?;
        let empty = batch.entries.is_empty();
        for (_hash, raw) in batch.entries {
            dedup_entries_scanned += 1;
            let value = decode_dedup_value(raw)?.to_blockmap_value();
            let unit = unit_digest(&value);
            for (pba, mask) in claim_block_masks(&value) {
                recs.push(Rec {
                    pba,
                    unit,
                    mask,
                    seq: 0,
                });
            }
        }
        cursor = batch.next;
        if batch.wrapped || empty {
            break;
        }
    }

    let claim_records = recs.len() as u64;
    recs.sort_unstable_by_key(|rec| rec.pba);

    let mut distinct_blocks: u64 = 0;
    let mut shared_blocks: u64 = 0;
    let mut conflict_blocks: u64 = 0;
    let mut conflict_pbas: Vec<u64> = Vec::new();
    let mut truncated = false;
    let mut buckets: std::collections::BTreeMap<u64, u64> = std::collections::BTreeMap::new();
    let mut conflict_seqs: Vec<u64> = Vec::new();

    let mut idx = 0usize;
    while idx < recs.len() {
        let pba = recs[idx].pba;
        let mut end = idx + 1;
        while end < recs.len() && recs[end].pba == pba {
            end += 1;
        }
        distinct_blocks += 1;
        let group = &recs[idx..end];
        // Fold to distinct units, OR-ing each unit's mask; a new unit that
        // overlaps an already-seen unit's bytes is a double allocation.
        let mut units: Vec<(u64, u64)> = Vec::new();
        let mut conflict = false;
        for rec in group {
            match units.iter_mut().find(|(unit, _)| *unit == rec.unit) {
                Some((_, mask)) => *mask |= rec.mask,
                None => {
                    if units.iter().any(|(_, mask)| mask & rec.mask != 0) {
                        conflict = true;
                    }
                    units.push((rec.unit, rec.mask));
                }
            }
        }
        if units.len() > 1 && !conflict {
            shared_blocks += 1;
        } else if group.len() > 1 && units.len() == 1 {
            shared_blocks += 1;
        }
        if conflict {
            conflict_blocks += 1;
            *buckets.entry(pba >> 20).or_default() += 1;
            for rec in group {
                if rec.seq != 0 {
                    conflict_seqs.push(rec.seq);
                }
            }
            if conflict_pbas.len() < limit {
                conflict_pbas.push(pba);
            } else {
                truncated = true;
            }
        }
        idx = end;
    }

    conflict_seqs.sort_unstable();
    let deciles = if conflict_seqs.is_empty() {
        Vec::new()
    } else {
        (0..=10)
            .map(|i| {
                let pos = (conflict_seqs.len() - 1) * i / 10;
                conflict_seqs[pos]
            })
            .collect()
    };

    Ok(MetaDbConflictCensus {
        volumes_scanned: volumes.len(),
        l2p_entries_scanned,
        dedup_entries_scanned,
        claim_records,
        distinct_blocks,
        shared_blocks,
        conflict_blocks,
        conflict_pbas,
        truncated,
        conflict_buckets_1m: buckets.into_iter().collect(),
        max_commit_seq,
        conflict_seq_min: conflict_seqs.first().copied().unwrap_or(0),
        conflict_seq_max: conflict_seqs.last().copied().unwrap_or(0),
        conflict_seq_deciles: deciles,
    })
}

/// Pool-wide refcount-vs-claims audit produced by [`audit_refcounts_vs_claims`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetaDbRcAudit {
    pub volumes_scanned: usize,
    /// Live snapshots. With any, a suppressed decref legitimately keeps rc
    /// above the live-claim count, so `over` is not evidence of a leak.
    pub snapshots: usize,
    pub l2p_entries_scanned: u64,
    pub dedup_entries_scanned: u64,
    /// Distinct head PBAs claimed by an L2P entry or a dedup_index entry.
    pub head_pbas: u64,
    pub matching: u64,
    /// rc below the claim count: a reclaim trusting rc frees a live block.
    pub under: u64,
    /// rc above the claim count: leaked (never reclaimed) unless snapshots.
    pub over: u64,
    pub under_with_dedup: u64,
    /// `(claims − rc, blocks)` over under-counted head PBAs (key capped at 16).
    pub under_by: Vec<(u64, u64)>,
    /// `(rc − claims, blocks)` over over-counted head PBAs (key capped at 16).
    pub over_by: Vec<(u64, u64)>,
    /// Under-counted blocks by the NEWEST L2P claim's commit seq, split at the
    /// caller's boundaries: entry `i` counts seqs in `[b[i-1], b[i])`, the last
    /// one everything at or above the last boundary; dedup-only blocks (no L2P
    /// claim) are counted in `under_dedup_only`.
    pub seq_boundaries: Vec<u64>,
    pub under_by_seq_bucket: Vec<u64>,
    pub under_dedup_only: u64,
    pub under_sample: Vec<MetaDbRcAuditSample>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetaDbRcAuditSample {
    pub pba: u64,
    pub rc: u32,
    pub l2p_claims: u32,
    pub dedup_claims: u32,
    pub oldest_seq: u64,
    pub newest_seq: u64,
}

/// Offline audit of the refcount ledger against the live claims on it.
///
/// Under `rc_authoritative` a block's rc must equal the number of live L2P
/// entries whose head PBA it is (zero-flag values excepted) plus one per
/// dedup_index entry on it (`DedupPut` increfs its head; see metadb
/// `apply_dedup_put_with_rc`). Reclaim then trusts rc alone — Gate 2 is a
/// consistent rc re-read, not a blockmap scan — so a head PBA whose rc is
/// BELOW its claims is freed while still referenced once enough of its
/// sharers are overwritten. That is what this counts.
///
/// One `tree ∪ l2p_buffer` scan per volume plus one dedup scan into a
/// 24-byte record per claim (~1.6 GiB at 68 M claims), then fold-consistent
/// rc reads in batches of 65,536 head PBAs.
pub fn audit_refcounts_vs_claims(
    config: &MetaConfig,
    meta_backend: Arc<crate::io::block_backend::ChunkletBackend>,
    seq_boundaries: &[u64],
    sample_limit: usize,
) -> OnyxResult<MetaDbRcAudit> {
    struct Rec {
        pba: u64,
        seq: u64,
        dedup: bool,
    }
    struct Head {
        pba: u64,
        l2p: u32,
        dedup: u32,
        oldest: u64,
        newest: u64,
    }

    let db = open_meta_ld_for_offline_audit(config, meta_backend)?;
    let mut recs: Vec<Rec> = Vec::new();
    let mut l2p_entries_scanned: u64 = 0;
    let volumes = db.manifest().volumes;
    for volume in &volumes {
        // `scan_l2p_live_consistent` is a SUPERSET walk (tree, then buffer: an
        // LBA in both is visited twice). Collect the LBAs, then read each
        // one's current value through the buffer-aware point lookup.
        let mut lbas: Vec<u64> = Vec::new();
        db.scan_l2p_live_consistent(volume.ord, |lba, _raw| {
            lbas.push(lba);
            Ok(())
        })?;
        lbas.sort_unstable();
        lbas.dedup();
        for chunk in lbas.chunks(65_536) {
            for raw in db.multi_get(volume.ord, chunk)?.into_iter().flatten() {
                l2p_entries_scanned += 1;
                let value = decode_l2p_value(raw)?;
                if value.is_zero() {
                    continue;
                }
                let seq = u64::from_be_bytes(
                    raw.0[L2P_SEQ_OFFSET..L2P_BIRTH_OFFSET]
                        .try_into()
                        .expect("MetaDB L2P seq field has fixed length"),
                );
                recs.push(Rec {
                    pba: value.pba.0,
                    seq,
                    dedup: false,
                });
            }
        }
    }

    let mut dedup_entries_scanned: u64 = 0;
    let mut cursor = onyx_metadb::DedupScanCursor::default();
    loop {
        let batch = db.scan_dedup_from(cursor, 4096)?;
        let empty = batch.entries.is_empty();
        for (_hash, raw) in batch.entries {
            dedup_entries_scanned += 1;
            let value = decode_dedup_value(raw)?.to_blockmap_value();
            recs.push(Rec {
                pba: value.pba.0,
                seq: 0,
                dedup: true,
            });
        }
        cursor = batch.next;
        if batch.wrapped || empty {
            break;
        }
    }
    recs.sort_unstable_by_key(|rec| rec.pba);

    let mut report = MetaDbRcAudit {
        volumes_scanned: volumes.len(),
        snapshots: db.snapshots().len(),
        l2p_entries_scanned,
        dedup_entries_scanned,
        head_pbas: 0,
        matching: 0,
        under: 0,
        over: 0,
        under_with_dedup: 0,
        under_by: Vec::new(),
        over_by: Vec::new(),
        seq_boundaries: seq_boundaries.to_vec(),
        under_by_seq_bucket: vec![0; seq_boundaries.len() + 1],
        under_dedup_only: 0,
        under_sample: Vec::new(),
    };
    let mut under_by: std::collections::BTreeMap<u64, u64> = std::collections::BTreeMap::new();
    let mut over_by: std::collections::BTreeMap<u64, u64> = std::collections::BTreeMap::new();

    let mut check = |heads: &mut Vec<Head>, report: &mut MetaDbRcAudit| -> OnyxResult<()> {
        if heads.is_empty() {
            return Ok(());
        }
        let pbas: Vec<u64> = heads.iter().map(|h| h.pba).collect();
        let rcs = db.multi_get_refcount_consistent(&pbas)?;
        for (head, rc) in heads.iter().zip(rcs) {
            report.head_pbas += 1;
            let claims = head.l2p + head.dedup;
            match rc.cmp(&claims) {
                std::cmp::Ordering::Equal => report.matching += 1,
                std::cmp::Ordering::Greater => {
                    report.over += 1;
                    *over_by.entry(u64::from(rc - claims).min(16)).or_default() += 1;
                }
                std::cmp::Ordering::Less => {
                    report.under += 1;
                    *under_by.entry(u64::from(claims - rc).min(16)).or_default() += 1;
                    if head.dedup > 0 {
                        report.under_with_dedup += 1;
                    }
                    if head.l2p == 0 {
                        report.under_dedup_only += 1;
                    } else {
                        let bucket = seq_boundaries.partition_point(|&b| b <= head.newest);
                        report.under_by_seq_bucket[bucket] += 1;
                    }
                    if report.under_sample.len() < sample_limit {
                        report.under_sample.push(MetaDbRcAuditSample {
                            pba: head.pba,
                            rc,
                            l2p_claims: head.l2p,
                            dedup_claims: head.dedup,
                            oldest_seq: head.oldest,
                            newest_seq: head.newest,
                        });
                    }
                }
            }
        }
        heads.clear();
        Ok(())
    };

    let mut heads: Vec<Head> = Vec::with_capacity(65_536);
    let mut idx = 0usize;
    while idx < recs.len() {
        let pba = recs[idx].pba;
        let mut head = Head {
            pba,
            l2p: 0,
            dedup: 0,
            oldest: u64::MAX,
            newest: 0,
        };
        while idx < recs.len() && recs[idx].pba == pba {
            let rec = &recs[idx];
            if rec.dedup {
                head.dedup += 1;
            } else {
                head.l2p += 1;
                head.oldest = head.oldest.min(rec.seq);
                head.newest = head.newest.max(rec.seq);
            }
            idx += 1;
        }
        if head.l2p == 0 {
            head.oldest = 0;
        }
        heads.push(head);
        if heads.len() == 65_536 {
            check(&mut heads, &mut report)?;
        }
    }
    check(&mut heads, &mut report)?;
    report.under_by = under_by.into_iter().collect();
    report.over_by = over_by.into_iter().collect();
    Ok(report)
}

/// Offline refcount repair: open the meta LD, set every PBA's rc to its claims
/// (metadb [`onyx_metadb::Db::repair_refcounts`]: one per live L2P mapping under
/// `rc_authoritative`, one per dedup_index entry), publish it with a checkpoint,
/// and re-audit. `dry_run` only audits.
///
/// The repair checkpoint COW-rewrites every touched refcount page and frees the
/// superseded ones after its publish — into deferred-free, which the persisted
/// free bitmap only learns about on a LATER publish. Exiting right after the
/// repair orphaned them (box 2026-10-16: 245,150 pages), so end with the same
/// terminal reclaim drain the engine's clean stop runs.
pub fn repair_refcounts_offline(
    config: &MetaConfig,
    meta_backend: Arc<crate::io::block_backend::ChunkletBackend>,
    dry_run: bool,
    sample_limit: usize,
) -> OnyxResult<onyx_metadb::RefcountRepair> {
    let db = open_meta_ld_for_offline_audit(config, meta_backend)?;
    let repair = db.repair_refcounts(dry_run, sample_limit)?;
    if !dry_run {
        db.drain_deferred_reclaim_durable()?;
    }
    Ok(repair)
}

/// Result of [`rebuild_free_list_offline`]. The bitmap-only and scanned counts
/// are in metadb's open log ("free list rebuilt from bitmap + full scan").
#[derive(Debug, Clone, Copy)]
pub struct MetaDbFreeListRebuild {
    /// Free pages after the scan rebuild, the publish and the terminal drain.
    pub free_pages: usize,
    pub high_water: u64,
}

/// Offline free-list rebuild: open with metadb's `device_free_list_scan_on_open`
/// — the persisted bitmap plus every Free-stamped / all-zero page below the
/// frontier that it lost (reclaimed after the last bitmap publish, then an
/// unclean stop) — and `reclaim_orphans_on_open`, which frees what no manifest
/// reaches, and persist the result with a forced checkpoint + the terminal
/// drain. Also the way back from `CapacityExhausted` at open: a bitmap-only
/// open of such a pool cannot even finish its own recovery checkpoint.
pub fn rebuild_free_list_offline(
    config: &MetaConfig,
    meta_backend: Arc<crate::io::block_backend::ChunkletBackend>,
) -> OnyxResult<MetaDbFreeListRebuild> {
    let label = config
        .path()
        .cloned()
        .unwrap_or_else(|| PathBuf::from("<meta-ld>"));
    let db_config = metadb_config_for_offline_audit(&label, config);
    let (workers, find) = (config.page_write_workers, meta_ld::FreePages::Find);
    let db = meta_ld::open_for_offline_audit(meta_backend, db_config, workers, find)?;
    // A forced flush selects every shard, so it always publishes a manifest
    // and with it a bitmap carrying the rebuilt list.
    db.flush()?;
    db.drain_deferred_reclaim_durable()?;
    Ok(MetaDbFreeListRebuild {
        free_pages: db.free_list_len(),
        high_water: db.high_water(),
    })
}

/// Physical unit identity digest: equal iff two claims name the same unit.
fn unit_digest(value: &BlockmapValue) -> u64 {
    let mut hash = value.pba.0.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    hash ^= (value.slot_offset as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    hash ^= (value.unit_compressed_size as u64).wrapping_mul(0x94D0_49BB_1331_11EB);
    hash ^= (value.crc32 as u64).wrapping_mul(0xD6E8_FEB8_6659_FD93);
    hash
}

/// `(pba, occupancy mask)` for every physical block this unit covers.
///
/// A packed fragment occupies `[slot_offset, slot_offset + unit_compressed_size)`
/// of its single block; an unpacked unit starts at byte 0 and runs across
/// `covered_blocks`, with only the tail block partially filled.
fn claim_block_masks(value: &BlockmapValue) -> Vec<(u64, u64)> {
    let block_size = crate::types::BLOCK_SIZE as usize;
    let blocks = value.physical_blocks(crate::types::BLOCK_SIZE);
    let mut out = Vec::with_capacity(blocks as usize);
    if blocks == 1 {
        let (start, end) = value.compressed_slice_range();
        out.push((value.pba.0, byte_mask(start, end, block_size)));
        return out;
    }
    let total = value.unit_compressed_size as usize;
    for idx in 0..blocks as usize {
        let consumed = idx * block_size;
        let end = total.saturating_sub(consumed).min(block_size);
        out.push((value.pba.0 + idx as u64, byte_mask(0, end, block_size)));
    }
    out
}

/// Occupancy mask of `[start, end)` within one block, one bit per granule.
fn byte_mask(start: usize, end: usize, block_size: usize) -> u64 {
    let end = end.min(block_size);
    if start >= end {
        return 0;
    }
    let granule = (block_size / CLAIM_MASK_GRANULES).max(1);
    let first = (start / granule).min(CLAIM_MASK_GRANULES - 1);
    let last = ((end - 1) / granule).min(CLAIM_MASK_GRANULES - 1);
    let mut mask = 0u64;
    for bit in first..=last {
        mask |= 1u64 << bit;
    }
    mask
}

fn hex_hash(hash: &ContentHash) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Build and open the shared offline-audit MetaDB view used by point probes
/// and full verification.
///
/// This deliberately preserves layout/recovery settings from production while
/// disabling every configured background writer. It does not suppress the
/// one-time mutations required to make an existing store coherent: the caller's
/// `Pool::open` may reconcile chunklet state, and `Db::open_on_device` may replay
/// lifecycle records and commit their recovered roots.
fn open_meta_ld_for_offline_audit(
    config: &MetaConfig,
    meta_backend: Arc<crate::io::block_backend::ChunkletBackend>,
) -> OnyxResult<Arc<Db>> {
    let label = config
        .path()
        .cloned()
        .unwrap_or_else(|| PathBuf::from("<meta-ld>"));
    let db_config = metadb_config_for_offline_audit(&label, config);
    let (workers, listed) = (config.page_write_workers, meta_ld::FreePages::AsListed);
    meta_ld::open_for_offline_audit(meta_backend, db_config, workers, listed)
}

fn metadb_config_for_offline_audit(path: &Path, config: &MetaConfig) -> MetaDbConfig {
    let mut cfg = metadb_config_from_onyx(path, config);
    sanitize_offline_audit_config(&mut cfg);
    cfg
}

/// Turn a production MetaDB config into an offline-audit config. Keep this in
/// one place so every audit entry point stays inert after open-time recovery.
pub(super) fn sanitize_offline_audit_config(cfg: &mut MetaDbConfig) {
    // Tell metadb this is an audit open BEFORE disarming anything. Turning
    // `bfg_threads_enabled` off while `rc_delta_run_persist_enabled` stays on is
    // a combination the production cross-check refuses ("durable delta-run
    // segments are emitted only by the streaming BFG checkpoint"), and it is not
    // avoidable by flipping the persist flag instead: a manifest that carries
    // un-condensed segments cannot be opened with the persist arm disarmed
    // either. So the audit config was simply unopenable, and
    // `onyx-storage metadb-verify` / `metadb-probe` died at open on every config
    // that turns persist on — `config/nvme-chunklet.toml`, i.e. exactly the
    // configs whose orphan-page count we have no other way to measure (see the
    // `metadb-verify` section of CLAUDE.md). The flag exempts that one check;
    // the segment READ/drain path never needed the workers.
    cfg.offline_audit = true;
    cfg.bfg_threads_enabled = false;
    cfg.bfg_admission_pipeline_enabled = false;
    cfg.parallel_l2p_drain_enabled = false;
    cfg.l2p_checkpoint_pipeline_enabled = false;
    cfg.l2p_writeback_enabled = false;
    // The current refcount fold is inline, but keep the legacy/configured
    // drainer disabled so a future implementation cannot silently re-arm it.
    cfg.refcount_drainer_enabled = false;
    cfg.async_reclaim_enabled = false;
    cfg.livelist_condense_min_segments = 0;
    cfg.lineage_gc_enabled = false;
    cfg.reclaim_orphans_on_open = false;
}

fn metadb_config_from_onyx(path: &Path, config: &MetaConfig) -> MetaDbConfig {
    let mut cfg = MetaDbConfig::new(path);
    cfg.page_cache_bytes = config.block_cache_bytes() as u64;
    cfg.lsm_memtable_bytes = config.memtable_budget_bytes() as u64;
    cfg.lsm_bloom_bits_per_entry = config.lsm_bloom_bits_per_entry();
    cfg.group_commit_max_batch_bytes = 16 * 1024 * 1024;
    cfg.index_pin_bytes = config.index_pin_bytes() as u64;
    cfg.group_commit_timeout_us = config.group_commit_timeout_us();
    cfg.wal_async_group_commit_window_us = config.wal_async_group_commit_window_us();
    // Phase D.5b retired metadb's internal WAL; `Buffer` is now the
    // only engine-side journal mode. Onyx's three-variant enum still
    // governs onyx-side semantics (checkpoint watermark, buffer
    // replay), but the metadb engine itself sees only Buffer.
    let _ = config.journal_mode;
    cfg.journal_mode = onyx_metadb::MetaDbJournalMode::Buffer;
    cfg.unlogged_commits_enabled = config.unlogged_flush_commits;
    cfg.dedup_shards = config.dedup_shards;
    cfg.shards_per_partition = config.shards_per_partition;
    cfg.dedup_cuckoo_buckets = config.dedup_cuckoo_buckets;
    cfg.dedup_l1_cache_entries = config.dedup_l1_cache_entries;
    cfg.refcount_drainer_enabled = config.refcount_drainer_enabled;
    cfg.refcount_drainer_interval_ms = config.refcount_drainer_interval_ms;
    cfg.refcount_drainer_threshold_entries = config.refcount_drainer_threshold_entries;
    cfg.refcount_drainer_max_entries_per_cycle = config.refcount_drainer_max_entries_per_cycle;
    cfg.refcount_drainer_alloc_run_size = config.refcount_drainer_alloc_run_size;
    cfg.refcount_drainer_backpressure_pages = config.refcount_drainer_backpressure_pages;
    // L2P streaming writeback: continuously seal dirty L2P pages and
    // write them through metadb's IoSubmitter outside `apply_gate.write()`.
    // Onyx defaults this on so checkpoint sample's gate-hold stays
    // bounded by lifecycle work, not by clone/seal of accumulated
    // dirty pages. Mirrors the runtime knobs exposed in `[meta]` so
    // operators can tune without rebuilding.
    cfg.l2p_writeback_enabled = config.l2p_writeback_enabled;
    cfg.l2p_writeback_idle_sleep_us = config.l2p_writeback_idle_sleep_us;
    cfg.l2p_writeback_min_dirty_pages = config.l2p_writeback_min_dirty_pages;
    cfg.l2p_writeback_max_pages_per_cycle = config.l2p_writeback_max_pages_per_cycle;
    cfg.flush_dirty_pages_target = config.flush_dirty_pages_target as usize;
    cfg.io_submitter_bg_inflight_cap = config.io_submitter_bg_inflight_cap as usize;
    cfg.l2p_buffer_enabled = config.l2p_buffer_enabled;
    cfg.l2p_buffer_soft_entries = config.l2p_buffer_soft_entries;
    cfg.l2p_buffer_hard_entries = config.l2p_buffer_hard_entries;
    cfg.l2p_buffer_total_hard_entries = config.l2p_buffer_total_hard_entries;
    cfg.l2p_buffer_max_interval_ms = config.l2p_buffer_max_interval_ms;
    cfg.commit_direct_apply_enabled = config.commit_direct_apply_enabled;
    cfg.commit_deferred_outcomes_enabled = config.commit_deferred_outcomes_enabled;
    // Spawn metadb's background BFG quiesce/sync workers so the open BFG
    // rolls on a timer and sync drains only the frozen slot. That keeps
    // buffer-ring reclaim moving instead of tying it to one giant inline
    // checkpoint.
    cfg.bfg_threads_enabled = config.bfg_threads_enabled;
    cfg.bfg_admission_pipeline_enabled = config.bfg_admission_pipeline_enabled;
    cfg.rc_checkpoint_streaming_enabled = config.rc_checkpoint_streaming_enabled;
    cfg.rc_delta_run_shadow_enabled = config.rc_delta_run_shadow_enabled;
    cfg.rc_delta_run_persist_enabled = config.rc_delta_run_persist_enabled;
    cfg.rc_condense_interval_cycles = config.rc_condense_interval_cycles;
    cfg.rc_segment_overlay_max_entries = config.rc_segment_overlay_max_entries;
    // Keep the BFG roll timer aligned with Onyx's configured L2P buffering
    // window. Leaving this at metadb's 5 s default defeats a larger durable
    // LV2 window by forcing page-tree materialisation five times per 30 s.
    cfg.bfg_timeout_ms = config.l2p_buffer_max_interval_ms;
    cfg.parallel_l2p_drain_enabled = config.parallel_l2p_drain_enabled;
    cfg.parallel_l2p_drain_workers = config.parallel_l2p_drain_workers;
    cfg.l2p_drain_chunk_entries = config.l2p_drain_chunk_entries;
    cfg.l2p_checkpoint_pipeline_enabled = config.l2p_checkpoint_pipeline_enabled;
    cfg.rc_authoritative_reclaim = config.rc_authoritative_reclaim;
    cfg.flush_select_budget = config.flush_select_budget as usize;
    cfg.async_reclaim_enabled = config.async_reclaim_enabled;
    cfg.async_reclaim_max_pages_per_cycle = config.async_reclaim_max_pages_per_cycle as usize;
    cfg.async_reclaim_idle_interval_ms = config.async_reclaim_idle_interval_ms;
    // Lineage GC driver — the production trigger for FreePbas-emitting PBA
    // reclaim. metadb defaults this OFF; onyx turns it ON (default).
    cfg.lineage_gc_enabled = config.lineage_gc_enabled;
    cfg.lineage_gc_interval_ms = config.lineage_gc_interval_ms;
    cfg.lineage_gc_max_cycles_per_wake = config.lineage_gc_max_cycles_per_wake;
    cfg.lineage_gc_drop_dedup_shared = config.lineage_gc_drop_dedup_shared;
    // Onyx treats startup as a data-plane path. Full page-file scans are
    // available through offline metadb-verify, but should not gate service
    // restart on large metadata files.
    cfg.rebuild_free_list_on_open = false;
    cfg.reclaim_orphans_on_open = false;
    cfg
}
#[cfg(test)]
mod tests;
