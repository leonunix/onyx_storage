//! Restoring a volume to a snapshot.
//!
//! The mappings of a large volume change in many transactions, and what was written before is
//! thrown away. So that a crash leaves either the volume as it was, with every write that has
//! returned, or the snapshot:
//!
//! 1. The volume catalog gets a note that the volume is being restored, and the volume a new
//!    generation, in one write. That decides it. Before it nothing is lost, after it what the
//!    write log holds of the volume belongs to an old generation and is dropped.
//! 2. metadb changes the mappings, and makes them durable.
//! 3. The note goes. Only now the caller is told, and the volume can be opened again.
//!
//! An open that finds a note does steps 2 and 3 ([`OnyxEngine::finish_restores`]). Doing the
//! second again is harmless: it changes what differs from the snapshot.

use std::sync::atomic::Ordering;
use std::sync::Mutex;
use std::time::Duration;

use super::OnyxEngine;
use crate::error::{OnyxError, OnyxResult};
use crate::meta::store::MetaStore;
use crate::types::VolumeId;

impl OnyxEngine {
    /// Restore a volume in place to a named snapshot (destructive rollback): every write made
    /// since the snapshot is discarded. The diverged PBAs are retired by the drain thread.
    ///
    /// The volume must be **stopped** (no live IO handle), and cannot be opened meanwhile. If
    /// this fails half-way it stays closed, until restoring it once more or the next open of
    /// the engine succeeds.
    pub fn restore_snapshot(&self, volume: &str, snap_name: &str) -> OnyxResult<()> {
        let one_at_a_time = self.lifecycle.snapshot_lock(volume);
        let _one_at_a_time = one_at_a_time.lock().unwrap();
        let vol_id = VolumeId(volume.to_string());
        let old_generation = self.lifecycle.with_write_lock(volume, || {
            if self.has_active_handle(volume) {
                return Err(OnyxError::Config(format!(
                    "cannot restore volume '{volume}' while it is in use: \
                     start the engine without it, or stop the engine, and try again"
                )));
            }
            let old = self.meta.get_volume(&vol_id)?;
            let old = old.ok_or_else(|| OnyxError::VolumeNotFound(volume.to_string()))?;
            test_hook(self, volume, RestoreStep::Checked);
            self.meta.begin_restore(&vol_id, snap_name, self.next_volume_generation())?;
            test_hook(self, volume, RestoreStep::Begun);
            // Not before: a crash would lose them, and the volume not be restored.
            self.purge_log(volume);
            test_hook(self, volume, RestoreStep::Purged);
            Ok(old.created_at)
        })?;
        // The flusher may still have some of the old writes in hand. It takes the volume's lock
        // to drop them.
        if let Some(flusher) = self.flusher.lock().unwrap().as_ref() {
            flusher.wait_volume_generation_idle(volume, old_generation, Duration::from_secs(60));
        }

        let stats = self.lifecycle.with_write_lock(volume, || {
            // One more generation: GC may have put blocks of the volume into the write log,
            // as they were before.
            self.meta.finish_restore(&vol_id, self.next_volume_generation(), || {
                test_hook(self, volume, RestoreStep::Restored)
            })
        })?;

        // A read within its TTL must not see what the volume used before.
        self.usage_cache.remove(volume);
        self.metrics.snapshot_restore_ops.fetch_add(1, Ordering::Relaxed);
        tracing::info!(
            volume,
            snapshot = snap_name,
            lbas_remapped = stats.lbas_remapped,
            lbas_deleted = stats.lbas_deleted,
            "volume restored to snapshot"
        );
        Ok(())
    }

    /// Go on with the restores that a crash or an error cut short. For an open, before it looks
    /// at the free space and the write log, and before anybody can read the volumes.
    ///
    /// A volume with which this fails stays closed. That is no reason to keep the others from
    /// their users.
    pub(super) fn finish_restores(meta: &MetaStore) -> OnyxResult<()> {
        for volume in meta.unfinished_restores() {
            tracing::info!(volume = %volume.0, "going on with a restore that was cut short");
            let generation = Self::seed_generation_clock(meta)? + 1;
            match meta.finish_restore(&volume, generation, || {}) {
                Ok(stats) => tracing::info!(
                    volume = %volume.0,
                    lbas_remapped = stats.lbas_remapped,
                    lbas_deleted = stats.lbas_deleted,
                    "volume restored to snapshot"
                ),
                Err(error) => tracing::error!(
                    volume = %volume.0,
                    %error,
                    "cannot restore the volume to its snapshot: it stays closed; the next start \
                     tries again"
                ),
            }
            // The free space is worked out from what is mapped now. It has these already.
            meta.drain_rc_freed_extents();
        }
        Ok(())
    }
}

/// Where a restore has got to.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreStep {
    /// Nothing has changed yet.
    Checked,
    Begun,
    Purged,
    Restored,
}

type TestHook = Box<dyn FnMut(&OnyxEngine, RestoreStep) + Send>;

static TEST_HOOK: Mutex<Option<(String, TestHook)>> = Mutex::new(None);

/// Calls `hook` at every step of a restore of the volume, until it is replaced or taken away.
#[doc(hidden)]
pub fn set_test_restore_hook(hook: Option<(String, TestHook)>) {
    *TEST_HOOK.lock().unwrap() = hook;
}

fn test_hook(engine: &OnyxEngine, volume: &str, step: RestoreStep) {
    let mut hook = TEST_HOOK.lock().unwrap();
    if let Some((_, hook)) = hook.as_mut().filter(|(name, _)| name == volume) {
        hook(engine, step);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{MetaConfig, OnyxConfig};
    use crate::types::CompressionAlgo;

    fn config(dir: &std::path::Path) -> OnyxConfig {
        let mut config: OnyxConfig = toml::from_str("").unwrap();
        config.meta = MetaConfig {
            path: Some(dir.join("meta")),
            block_cache_mb: 8,
            dedup_cuckoo_buckets: 1024,
            ..Default::default()
        };
        for (name, blocks) in [("log", 257), ("data", 1000)] {
            std::fs::File::create(dir.join(name)).unwrap().set_len(blocks * 4096).unwrap();
        }
        config.buffer.device = Some(dir.join("log"));
        config.buffer.capacity_mb = 1;
        config.buffer.shards = 1;
        config.storage.data_device = Some(dir.join("data"));
        config.storage.use_hugepages = false;
        config
    }

    fn first_bytes(engine: &OnyxEngine, volume: &str) -> [u8; 2] {
        let volume = engine.open_volume(volume).unwrap();
        [0, 1].map(|block| volume.read(block * 4096, 4096).unwrap()[0])
    }

    /// A volume that is neither what it was nor what it is to be is for nobody.
    #[test]
    fn a_volume_stays_closed_until_a_failed_restore_has_succeeded() {
        let dir = tempfile::tempdir().unwrap();
        let config = config(dir.path());
        let engine = OnyxEngine::open(&config).unwrap();
        for volume in ["v", "other"] {
            engine.create_volume(volume, 64 * 4096, CompressionAlgo::None).unwrap();
            engine.open_volume(volume).unwrap().write(0, &[1; 4096]).unwrap();
        }
        for snapshot in ["s", "t"] {
            engine.create_snapshot("v", snapshot).unwrap();
        }
        engine.open_volume("v").unwrap().write(0, &[2; 8192]).unwrap();

        engine.meta.arm_checkpoint_capacity_fail();
        engine.restore_snapshot("v", "s").unwrap_err();
        assert!(engine.open_volume("v").is_err());
        assert!(engine.create_snapshot("v", "half").is_err());
        assert!(engine.delete_snapshot("v", "s").is_err(), "it is needed");
        assert_eq!(first_bytes(&engine, "other"), [1, 0]);
        // Whatever becomes of this engine, it does not come to a checkpoint any more.
        let _ = engine.shutdown();
        drop(engine);

        // Without data there is no need to go on, and this must not forget it.
        let engine = OnyxEngine::open_meta_only(&config).unwrap();
        assert!(engine.is_being_restored("v"));
        assert!(engine.delete_snapshot("v", "s").is_err());
        drop(engine);

        let engine = OnyxEngine::open(&config).unwrap();
        assert!(!engine.is_being_restored("v"));
        assert_eq!(first_bytes(&engine, "v"), [1, 0]);
        engine.open_volume("v").unwrap().write(4096, &[3; 4096]).unwrap();
        assert_eq!(first_bytes(&engine, "v"), [1, 3]);
        engine.delete_snapshot("v", "s").unwrap();
        engine.restore_snapshot("v", "t").unwrap();
        assert_eq!(first_bytes(&engine, "v"), [1, 0]);
    }
}
