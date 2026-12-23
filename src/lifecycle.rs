use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

/// Per-volume lifecycle locks used to serialize same-name create/delete/open
/// transitions against foreground IO and flusher metadata commits.
#[derive(Default)]
pub struct VolumeLifecycleManager {
    locks: Mutex<HashMap<String, Arc<RwLock<()>>>>,
    write_gates: Mutex<HashMap<String, Arc<RwLock<()>>>>,
}

impl VolumeLifecycleManager {
    fn lock_for(&self, vol_id: &str) -> Arc<RwLock<()>> {
        let mut locks = self.locks.lock().unwrap();
        locks
            .entry(vol_id.to_string())
            .or_insert_with(|| Arc::new(RwLock::new(())))
            .clone()
    }

    /// Read-locked while a write enters the write buffer, and by nothing else:
    /// whoever write-locks it stops the volume's new writes while the flusher,
    /// which needs the lifecycle lock, works off the ones before.
    pub fn write_gate(&self, vol_id: &str) -> Arc<RwLock<()>> {
        let mut gates = self.write_gates.lock().unwrap();
        gates.entry(vol_id.to_string()).or_default().clone()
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

    /// Get the underlying lock Arc for a volume, for callers that need
    /// to hold multiple read locks simultaneously across an operation.
    /// Caller must acquire the read guard and keep both the Arc and guard alive.
    pub fn get_lock(&self, vol_id: &str) -> Arc<RwLock<()>> {
        self.lock_for(vol_id)
    }
}
