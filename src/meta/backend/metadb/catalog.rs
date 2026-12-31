use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use onyx_metadb::{Config as MetaDbConfig, Db, VolumeOrdinal};
use serde::{Deserialize, Serialize};

use crate::config::MetaConfig;
use crate::error::{OnyxError, OnyxResult};
use crate::types::{VolumeConfig, VolumeId, VolumeUuid};

pub(super) const CATALOG_FILE: &str = "onyx-volume-catalog.bin";
// v1: volumes only. v2: adds the snapshot registry (name → metadb SnapshotId).
// v3: adds the deletions that have begun. v4: adds the UUIDs of the volumes.
// Older files load with those sets empty and new UUIDs.
const CATALOG_VERSION: u32 = 4;
// v5: v4 with the restores that have begun behind it. Only written while there are any: an
// engine that does not know of them must not open the pool then, and may at any other time.
const CATALOG_VERSION_RESTORING: u32 = 5;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct VolumeCatalogFile {
    version: u32,
    volumes: Vec<VolumeCatalogEntry>,
    snapshots: Vec<SnapshotCatalogEntry>,
    deleting: Vec<Deletion>,
}

/// v3 on-disk shape (no UUIDs), kept for backward-compatible read.
#[derive(Clone, Debug, Deserialize)]
struct VolumeCatalogFileV3 {
    #[allow(dead_code)]
    version: u32,
    volumes: Vec<VolumeCatalogEntryV3>,
    snapshots: Vec<SnapshotCatalogEntry>,
    deleting: Vec<Deletion>,
}

/// v2 on-disk shape (no deletions), kept for backward-compatible read.
#[derive(Clone, Debug, Deserialize)]
struct VolumeCatalogFileV2 {
    #[allow(dead_code)]
    version: u32,
    volumes: Vec<VolumeCatalogEntryV3>,
    snapshots: Vec<SnapshotCatalogEntry>,
}

/// v1 on-disk shape (no snapshot registry), kept for backward-compatible read.
#[derive(Clone, Debug, Deserialize)]
struct VolumeCatalogFileV1 {
    #[allow(dead_code)]
    version: u32,
    volumes: Vec<VolumeCatalogEntryV3>,
}

#[derive(Clone, Debug, Deserialize)]
struct VolumeCatalogEntryV3 {
    ordinal: VolumeOrdinal,
    config: VolumeConfig,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct VolumeCatalogEntry {
    pub(super) ordinal: VolumeOrdinal,
    pub(super) config: VolumeConfig,
    pub(super) uuid: VolumeUuid,
}

impl VolumeCatalogEntry {
    /// A volume that has just been made.
    pub(super) fn new(ordinal: VolumeOrdinal, config: VolumeConfig) -> Self {
        Self { ordinal, config, uuid: VolumeUuid::random() }
    }
}

/// Something that is gone for the user and still being taken apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Deletion {
    /// Volume ordinal; its snapshots go with it.
    Volume(VolumeOrdinal),
    /// Snapshot id.
    Snapshot(u64),
}

/// A volume that is to be what the snapshot holds, and may be so in parts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Restore {
    pub(super) volume: VolumeOrdinal,
    pub(super) snapshot: u64,
}

/// One named snapshot. `(volume, name)` is the user-facing identity; `snapshot_id`
/// is the metadb `SnapshotId` (u64) the COW primitives operate on.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct SnapshotCatalogEntry {
    pub(super) volume: String,
    pub(super) name: String,
    pub(super) snapshot_id: u64,
    pub(super) vol_ord: VolumeOrdinal,
    pub(super) created_lsn: u64,
    pub(super) created_at: u64,
    pub(super) size_bytes: u64,
}

#[derive(Clone, Debug, Default)]
pub(super) struct VolumeCatalog {
    pub(super) by_id: HashMap<String, VolumeCatalogEntry>,
    pub(super) snapshots: Vec<SnapshotCatalogEntry>,
    /// A deletion cut short by a crash, an error or a shutdown is finished
    /// after the next open.
    pub(super) deleting: Vec<Deletion>,
    /// The same for restores. At most one for each volume.
    pub(super) restoring: Vec<Restore>,
    /// Read from an older version: the UUIDs are new and not written down yet.
    pub(super) upgraded: bool,
}
impl VolumeCatalog {
    pub(super) fn load(path: &Path) -> OnyxResult<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        Self::decode(&fs::read(path)?)
    }

    /// Deserialize a catalog from its bincode bytes (version-branched). Shared by
    /// the file path ([`load`](Self::load)) and the meta-LD A/B slots.
    pub(super) fn decode(bytes: &[u8]) -> OnyxResult<Self> {
        // bincode 1.x encodes the leading `version: u32` as a 4-byte LE fixint, so
        // we can branch on the on-disk version without committing to a struct shape
        // that would mis-parse an older file (or reject its trailing-byte layout).
        if bytes.len() < 4 {
            return Err(OnyxError::Config(
                "metadb volume catalog is truncated".into(),
            ));
        }
        let version = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        let with_uuids = |volumes: Vec<VolumeCatalogEntryV3>| -> Vec<_> {
            let volumes = volumes.into_iter();
            volumes.map(|volume| VolumeCatalogEntry::new(volume.ordinal, volume.config)).collect()
        };
        let mut restoring = Vec::new();
        let (volumes, snapshots, deleting) = match version {
            1 => {
                let file: VolumeCatalogFileV1 =
                    bincode::deserialize(bytes).map_err(|e| OnyxError::Config(e.to_string()))?;
                (with_uuids(file.volumes), Vec::new(), Vec::new())
            }
            2 => {
                let file: VolumeCatalogFileV2 =
                    bincode::deserialize(bytes).map_err(|e| OnyxError::Config(e.to_string()))?;
                (with_uuids(file.volumes), file.snapshots, Vec::new())
            }
            3 => {
                let file: VolumeCatalogFileV3 =
                    bincode::deserialize(bytes).map_err(|e| OnyxError::Config(e.to_string()))?;
                (with_uuids(file.volumes), file.snapshots, file.deleting)
            }
            4 => {
                let file: VolumeCatalogFile =
                    bincode::deserialize(bytes).map_err(|e| OnyxError::Config(e.to_string()))?;
                (file.volumes, file.snapshots, file.deleting)
            }
            5 => {
                let file: VolumeCatalogFile;
                (file, restoring) =
                    bincode::deserialize(bytes).map_err(|e| OnyxError::Config(e.to_string()))?;
                (file.volumes, file.snapshots, file.deleting)
            }
            other => {
                return Err(OnyxError::Config(format!(
                    "unsupported metadb volume catalog version {}, expected <= {}",
                    other, CATALOG_VERSION_RESTORING
                )));
            }
        };

        let mut by_id = HashMap::with_capacity(volumes.len());
        for entry in volumes {
            let id = entry.config.id.0.clone();
            if by_id.insert(id.clone(), entry).is_some() {
                return Err(OnyxError::Config(format!(
                    "duplicate volume id '{id}' in metadb volume catalog"
                )));
            }
        }
        Ok(Self {
            by_id,
            snapshots,
            deleting,
            restoring,
            upgraded: version < CATALOG_VERSION,
        })
    }

    /// Serialize to the current bincode wire form. Shared by the file path
    /// and the meta-LD A/B slots.
    pub(super) fn encode(&self) -> OnyxResult<Vec<u8>> {
        let mut volumes: Vec<VolumeCatalogEntry> = self.by_id.values().cloned().collect();
        volumes.sort_by_key(|entry| entry.ordinal);
        let mut snapshots = self.snapshots.clone();
        snapshots.sort_by(|a, b| (a.vol_ord, a.snapshot_id).cmp(&(b.vol_ord, b.snapshot_id)));
        let mut file = VolumeCatalogFile {
            version: CATALOG_VERSION,
            volumes,
            snapshots,
            deleting: self.deleting.clone(),
        };
        let bytes = if self.restoring.is_empty() {
            bincode::serialize(&file)
        } else {
            file.version = CATALOG_VERSION_RESTORING;
            bincode::serialize(&(file, &self.restoring))
        };
        bytes.map_err(|e| OnyxError::Config(e.to_string()))
    }

    pub(super) fn persist(&self, path: &Path) -> OnyxResult<()> {
        atomic_write(path, &self.encode()?)
    }

    /// Find a named snapshot by `(volume, name)`.
    pub(super) fn find_snapshot(&self, volume: &str, name: &str) -> Option<&SnapshotCatalogEntry> {
        self.snapshots
            .iter()
            .find(|s| s.volume == volume && s.name == name)
    }

    pub(super) fn restore_of(&self, volume: VolumeOrdinal) -> Option<Restore> {
        self.restoring.iter().copied().find(|restore| restore.volume == volume)
    }

    /// The write log may still hold writes to the volume, also ones that metadb has. After a
    /// restore they are over, and nothing in the restored mappings would tell: they have no
    /// seq that such a write loses against. It loses for being of an older generation.
    pub(super) fn new_generation(&mut self, id: &VolumeId, created_at: u64) -> OnyxResult<()> {
        let entry = self.by_id.get_mut(&id.0);
        let entry = entry.ok_or_else(|| OnyxError::VolumeNotFound(id.0.clone()))?;
        entry.config.created_at = created_at;
        Ok(())
    }

    /// Forget what a crash between metadb and this catalog left behind: deleted
    /// volumes and snapshots whose last trace is their entry here.
    pub(super) fn forget_deleted(&mut self, db: &Db) {
        let volumes = db.volumes();
        let snapshots: std::collections::HashSet<u64> =
            db.snapshots().into_iter().map(|s| s.id).collect();
        self.deleting.retain(|deletion| match deletion {
            Deletion::Volume(ordinal) => volumes.contains(ordinal),
            Deletion::Snapshot(id) => snapshots.contains(id),
        });
        self.snapshots.retain(|s| {
            let exists = snapshots.contains(&s.snapshot_id);
            if !exists {
                tracing::info!(volume = %s.volume, snapshot = %s.name, "snapshot was deleted");
            }
            exists
        });
    }

    pub(super) fn validate_against_db(&self, db: &Db) -> OnyxResult<()> {
        let live_ordinals: std::collections::HashSet<VolumeOrdinal> =
            db.volumes().into_iter().collect();
        for entry in self.by_id.values() {
            if !live_ordinals.contains(&entry.ordinal) {
                return Err(OnyxError::Config(format!(
                    "volume '{}' maps to missing metadb ordinal {}",
                    entry.config.id, entry.ordinal
                )));
            }
        }
        Ok(())
    }
}

fn metadb_config_from_onyx(path: &Path, config: &MetaConfig) -> MetaDbConfig {
    let mut cfg = MetaDbConfig::new(path);
    cfg.page_cache_bytes = config.block_cache_bytes() as u64;
    cfg.lsm_memtable_bytes = config.memtable_budget_bytes() as u64;
    cfg.lsm_bloom_bits_per_entry = config.lsm_bloom_bits_per_entry();
    cfg.group_commit_max_batch_bytes = 16 * 1024 * 1024;
    cfg.index_pin_bytes = config.index_pin_bytes() as u64;
    cfg.group_commit_timeout_us = config.group_commit_timeout_us();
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
    cfg.l2p_buffer_max_interval_ms = config.l2p_buffer_max_interval_ms;
    cfg.commit_direct_apply_enabled = config.commit_direct_apply_enabled;
    cfg.bfg_timeout_ms = config.l2p_buffer_max_interval_ms;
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

fn atomic_write(path: &Path, bytes: &[u8]) -> OnyxResult<()> {
    let parent = path.parent().ok_or_else(|| {
        OnyxError::Config(format!(
            "cannot persist metadb catalog at path without parent: {}",
            path.display()
        ))
    })?;
    fs::create_dir_all(parent)?;

    let tmp = path.with_extension("tmp");
    {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    File::open(parent)?.sync_all()?;
    Ok(())
}
