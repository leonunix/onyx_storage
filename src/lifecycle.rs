use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

/// Per-volume lifecycle locks used to serialize same-name create/delete/open
/// transitions against foreground IO and flusher metadata commits.
#[derive(Default)]
pub struct VolumeLifecycleManager {
    locks: Mutex<HashMap<String, Arc<RwLock<()>>>>,
    snapshot_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl VolumeLifecycleManager {
    fn lock_for(&self, vol_id: &str) -> Arc<RwLock<()>> {
        let mut locks = self.locks.lock().unwrap();
        locks
            .entry(vol_id.to_string())
            .or_insert_with(|| Arc::new(RwLock::new(())))
            .clone()
    }

    /// Held while a snapshot of the volume is made or restored. Not the lifecycle lock: the
    /// flusher needs that one to work off the writes that belong into it.
    pub fn snapshot_lock(&self, vol_id: &str) -> Arc<Mutex<()>> {
        let mut locks = self.snapshot_locks.lock().unwrap();
        locks.entry(vol_id.to_string()).or_default().clone()
    }

    pub fn with_read_lock<T>(&self, vol_id: &str, f: impl FnOnce() -> T) -> T {
        let lock = self.lock_for(vol_id);
        let _guard = lock.read().unwrap();
        f()
    }

    pub fn with_write_lock<T>(&self, vol_id: &str, f: impl FnOnce() -> T) -> T {
        let lock = self.lock_for(vol_id);
        let _guard = lock.write().unwrap();
        f()
    }

    /// `source` stays, and nobody makes or deletes `new` meanwhile.
    pub fn with_clone_locks<T>(&self, source: &str, new: &str, f: impl FnOnce() -> T) -> T {
        let (source_lock, new_lock) = (self.lock_for(source), self.lock_for(new));
        // By name, as everyone does who takes several.
        match source.cmp(new) {
            std::cmp::Ordering::Less => {
                let _source = source_lock.read().unwrap();
                let _new = new_lock.write().unwrap();
                f()
            }
            std::cmp::Ordering::Equal => {
                let _both = source_lock.write().unwrap();
                f()
            }
            std::cmp::Ordering::Greater => {
                let _new = new_lock.write().unwrap();
                let _source = source_lock.read().unwrap();
                f()
            }
        }
    }

    /// Get the underlying lock Arc for a volume, for callers that need
    /// to hold multiple read locks simultaneously across an operation.
    /// Caller must acquire the read guard and keep both the Arc and guard alive.
    pub fn get_lock(&self, vol_id: &str) -> Arc<RwLock<()>> {
        self.lock_for(vol_id)
    }
}
