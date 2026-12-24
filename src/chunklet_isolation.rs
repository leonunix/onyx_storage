//! Fast PD isolation reactor (inline-degrade companion).
//!
//! # Why this exists
//!
//! chunklet's RAID LDs now ride through a member's runtime write EIO on the
//! surviving redundancy (`ld::degrade`) instead of failing the write — this is
//! what stops a single disk fault from fencing metadb before the slow liveness
//! watchdog can react. Riding through leaves a *torn* copy on the failed member.
//! chunklet itself reads nothing from that member any more, but each IO still
//! tries it first: `isolate_pd` bumps the LD runtime epoch, which makes onyx's
//! `ChunkletBackend` reopen the LD degraded (dead leg skipped) and starts a
//! rebuild-to-spare. This reactor is the consumer that turns each absorbed-write
//! event into that isolation, in ~ms, versus the ~25 s the `ck-watchdog` probe
//! loop takes.
//!
//! A disk that failed some IO but holds the last good copy of any data (another
//! disk is out and not rebuilt yet) stays in use. Where it missed a write, chunklet
//! marked that chunklet `Bad`; the watchdog has it rebuilt. If the disk does not
//! answer at all, the watchdog marks it failed.
//!
//! The write hot path only does a lock-free `try_send(SuspectMember)` (it holds
//! the LD's `io_lock.read()`, and `isolate_pd` needs `io_lock.write()`, so
//! the heavy isolation MUST run off the write path). This reactor is that off-
//! path consumer.
//!
//! # Not gated on the watchdog
//!
//! Only a rebuild gives the data its redundancy back, and that starts with the
//! isolation, so the reactor starts whenever the chunklet backend is active,
//! independent of `[chunklet].watchdog_enabled`. The follow-on rebuild-to-spare
//! is gated on `auto_failover` (matching the watchdog), so an operator who
//! disabled auto-failover still gets the isolation but keeps manual control of
//! the rebuild.
//!
//! # Lifecycle
//!
//! `ChunkletWatchdog`-style: an `AtomicBool` stop flag + a `JoinHandle`. The
//! loop blocks on the suspect channel with a short timeout so a stop request is
//! honored promptly. `stop()` / `Drop` flip the flag and join.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crossbeam_channel::{Receiver, RecvTimeoutError};

use onyx_chunklet::pool::PdHealth;
use onyx_chunklet::{Pool, SuspectMember};

/// How long the reactor blocks on the channel before re-checking the stop flag.
const RECV_TICK: Duration = Duration::from_millis(200);

/// Background isolation reactor handle.
pub struct ChunkletIsolationReactor {
    running: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl ChunkletIsolationReactor {
    /// Start the reactor against a live pool. `auto_failover` gates only the
    /// rebuild-to-spare, not the isolation.
    pub fn start(pool: Arc<Pool>, auto_failover: bool) -> Self {
        let running = Arc::new(AtomicBool::new(true));
        let running_clone = running.clone();
        let rx = pool.suspect_events();
        let handle = thread::Builder::new()
            .name("ck-isolate".into())
            .spawn(move || run_loop(&pool, &rx, auto_failover, &running_clone))
            .expect("failed to spawn chunklet isolation reactor thread");
        tracing::info!(
            auto_failover,
            "chunklet inline-degrade isolation reactor started"
        );
        Self {
            running,
            handle: Some(handle),
        }
    }

    pub fn stop(&mut self) {
        self.running.store(false, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for ChunkletIsolationReactor {
    fn drop(&mut self) {
        self.stop();
    }
}

fn run_loop(
    pool: &Arc<Pool>,
    rx: &Receiver<SuspectMember>,
    auto_failover: bool,
    running: &AtomicBool,
) {
    while running.load(Ordering::Relaxed) {
        match rx.recv_timeout(RECV_TICK) {
            Ok(suspect) => isolate(pool, suspect, auto_failover),
            Err(RecvTimeoutError::Timeout) => continue,
            // Pool (and its Sender) dropped → nothing left to react to.
            Err(RecvTimeoutError::Disconnected) => return,
        }
    }
}

fn isolate(pool: &Arc<Pool>, suspect: SuspectMember, auto_failover: bool) {
    let pd = suspect.pd_id;
    // A storm of suspects for one disk is normal, the serial write path re-emits
    // per stripe. Ask the pool rather than remember them: an operator can clear
    // the mark, and the disk fail again.
    if pool.pd_health(pd) != Some(PdHealth::Healthy) {
        return;
    }

    // isolate_pd tolerates the pulled disk's own superblock write failing
    // (it records the FAILED flag on the survivors) and bumps the LD epoch, so
    // onyx's ChunkletBackend reopens degraded on its next IO.
    match pool.isolate_pd(pd) {
        Ok(false) => tracing::error!(
            pd = %pd,
            "chunklet isolation: PD fails IOs but holds the last good copy of some data; \
             it stays in use without the chunklets that missed a write. Replace and \
             rebuild the other failed PDs first"
        ),
        Ok(true) => {
            tracing::error!(
                pd = %pd,
                "chunklet isolation: PD marked Failed after an inline-degraded write (fast path)"
            );
            if auto_failover {
                match crate::chunklet_ops::start_auto_failover(pool, &pd.to_string()) {
                    Ok(job) => tracing::warn!(
                        pd = %pd,
                        job,
                        "chunklet isolation: auto-failover rebuild job started"
                    ),
                    Err(e) => tracing::error!(
                        pd = %pd,
                        error = %e,
                        "chunklet isolation: failed to start auto-failover job"
                    ),
                }
            }
        }
        Err(e) => tracing::error!(
            pd = %pd,
            error = %e,
            "chunklet isolation: isolate_pd failed; will retry on the next suspect"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use onyx_chunklet::io::RawDevice;
    use onyx_chunklet::pool::LdSpec;
    use onyx_chunklet::PoolConfig;

    fn raid6_pool() -> (Arc<Pool>, onyx_chunklet::LdId) {
        let dir = tempfile::tempdir().unwrap();
        // Leak the dir so the sparse files outlive the pool for the test body.
        let dir = Box::leak(Box::new(dir));
        let mut raws = Vec::new();
        for i in 0..5 {
            let p = dir.path().join(format!("pd{i}"));
            raws.push(RawDevice::open_or_create(&p, 4 << 30).unwrap());
        }
        let pool = Pool::create(
            raws,
            PoolConfig {
                spare_pct: 0,
                ..Default::default()
            },
        )
        .unwrap();
        let id = pool.create_ld(LdSpec::raid6(3, 1, 1, 0)).unwrap();
        (pool, id)
    }

    /// A suspect for a live member PD isolates it (`isolate_pd`) so onyx's
    /// backend reopens degraded. With `auto_failover=false` no rebuild job runs,
    /// keeping the test fast.
    #[test]
    fn isolate_marks_a_member_failed_each_time_it_fails() {
        let (pool, id) = raid6_pool();
        let member = pool.find_ld(id).unwrap().members[0].pd;
        let suspect = SuspectMember {
            pd_id: member,
            chunklet_index: 0,
        };
        for _ in 0..2 {
            assert_eq!(pool.pd_health(member), Some(PdHealth::Healthy));
            // The second suspect of a storm changes nothing.
            for _ in 0..2 {
                isolate(&pool, suspect.clone(), false);
                assert_eq!(pool.pd_health(member), Some(PdHealth::Failed));
            }
            pool.clear_pd_failed(member).unwrap();
        }
    }

    #[test]
    fn a_member_that_the_others_cannot_replace_stays_in_use() {
        let (pool, id) = raid6_pool();
        let members = pool.find_ld(id).unwrap().members;
        let suspects = || {
            members.iter().map(|m| SuspectMember {
                pd_id: m.pd,
                chunklet_index: 0,
            })
        };
        suspects().for_each(|s| isolate(&pool, s, false));
        assert_eq!(pool.failed_pds().len(), 2);
        assert!(pool.open_ld(id).unwrap().read_at(0, &mut [0; 4096]).is_ok());
    }
}
