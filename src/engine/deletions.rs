use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::affinity::{self, ThreadRole};
use crate::error::{OnyxError, OnyxResult};
use crate::meta::backend::metadb::{Deletion, Freed};
use crate::meta::store::MetaStore;
use crate::space::pba_lifecycle::PbaLifecycle;
use crate::types::VolumeId;

/// The slow half of deleting volumes and snapshots: giving up what they hold,
/// after the user has seen them disappear. On a large volume that takes a while,
/// so it holds no volume lock and a shutdown interrupts it.
pub(super) struct Deletions {
    work: Arc<Work>,
    /// Finishes what an earlier run did not get to the end of.
    resumed: Mutex<Option<JoinHandle<()>>>,
}

struct Work {
    meta: Arc<MetaStore>,
    /// `None` without a data device: no allocator to tell. The next full open
    /// rebuilds its free space from what is still mapped.
    pba_lifecycle: Option<PbaLifecycle>,
    stop: AtomicBool,
    /// Read-locked by every deletion under way.
    running: RwLock<()>,
    /// What this run will not get to the end of.
    failed: Mutex<Vec<Deletion>>,
}

impl Deletions {
    pub(super) fn new(meta: &Arc<MetaStore>, pba_lifecycle: Option<&PbaLifecycle>) -> Self {
        Self {
            work: Arc::new(Work {
                meta: meta.clone(),
                pba_lifecycle: pba_lifecycle.cloned(),
                stop: AtomicBool::new(false),
                running: RwLock::new(()),
                failed: Mutex::default(),
            }),
            resumed: Mutex::new(None),
        }
    }

    /// Go on with what an earlier run left, while the engine already serves.
    pub(super) fn resume(&self) {
        let unfinished = self.work.meta.unfinished_deletions();
        if unfinished.is_empty() {
            return;
        }
        let work = self.work.clone();
        let thread = std::thread::Builder::new()
            .name("onyx-delete".into())
            .spawn(move || {
                for deletion in unfinished {
                    match work.finish(deletion) {
                        Ok(blocks) => tracing::info!(?deletion, blocks, "deletion finished"),
                        Err(error) => tracing::warn!(
                            ?deletion,
                            %error,
                            "deletion left unfinished; the next start goes on"
                        ),
                    }
                }
            })
            .expect("spawn deletion thread");
        *self.resumed.lock().unwrap() = Some(thread);
    }

    /// Before a volume or snapshot is deleted. A clone that is being deleted is gone for the
    /// user, who could do nothing about a refusal because of it. It may take minutes, or go on
    /// from an earlier run.
    pub(super) fn wait_for_clones(&self, volume: &str, snapshot: Option<&str>) -> OnyxResult<()> {
        let volume = VolumeId(volume.to_string());
        loop {
            let clones = self.work.meta.clones_going(&volume, snapshot);
            let failed = |clone| self.work.failed.lock().unwrap().contains(clone);
            if clones.is_empty() || clones.iter().any(failed) {
                return Ok(());
            }
            if self.work.stop.load(Ordering::Relaxed) {
                return Err(OnyxError::Config(
                    "the engine is shutting down; nothing was deleted".into(),
                ));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Returns the number of blocks freed.
    pub(super) fn finish(&self, deletion: Deletion) -> OnyxResult<usize> {
        self.work.finish(deletion)
    }

    /// Interrupt the deletions under way and refuse new ones.
    pub(super) fn stop(&self) {
        self.work.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.resumed.lock().unwrap().take() {
            let _ = thread.join();
        }
        drop(self.work.running.write().unwrap());
    }
}

impl Work {
    fn finish(&self, deletion: Deletion) -> OnyxResult<usize> {
        let done = self.try_finish(deletion);
        if done.is_err() {
            self.failed.lock().unwrap().push(deletion);
        }
        done
    }

    fn try_finish(&self, deletion: Deletion) -> OnyxResult<usize> {
        /// To retire blocks takes several times as long as to delete their mappings.
        const RETIRERS: usize = 4;
        let _running = self.running.read().unwrap();
        self.check_stop()?;
        std::thread::scope(|scope| {
            let (steps, freed) = crossbeam_channel::bounded(RETIRERS);
            let retirers: Vec<_> = (0..RETIRERS)
                .map(|_| {
                    let freed = freed.clone();
                    scope.spawn(move || self.retire(freed))
                })
                .collect();
            drop(freed);
            let deleted = self.meta.finish_deletion(deletion, &mut |freed| {
                // Fails if all of them have. Their error is below.
                let _ = steps.send(freed);
                self.check_stop()
            });
            drop(steps);
            let mut blocks = 0;
            for retirer in retirers {
                blocks += retirer.join().expect("retirer panicked")?;
            }
            deleted.map(|()| blocks)
        })
    }

    fn retire(&self, steps: crossbeam_channel::Receiver<Freed>) -> OnyxResult<usize> {
        affinity::bind_current(ThreadRole::Background, 0);
        let mut blocks = 0;
        for freed in steps {
            let extents = freed.into_extents()?;
            blocks += extents.iter().map(|extent| extent.count as usize).sum::<usize>();
            if let Some(pba_lifecycle) = &self.pba_lifecycle {
                pba_lifecycle.retire_committed_batch("delete", &extents);
            }
        }
        Ok(blocks)
    }

    fn check_stop(&self) -> OnyxResult<()> {
        if self.stop.load(Ordering::Relaxed) {
            return Err(OnyxError::Config(
                "the engine is shutting down; the deletion goes on after the next start".into(),
            ));
        }
        Ok(())
    }
}
