//! Runtime PD health watchdog (Phase 4d).
//!
//! # Why this lives in onyx, not chunklet
//!
//! chunklet exposes the detection *primitive* (`Pool::probe_pd_liveness`, a
//! lock-free O_DIRECT superblock read per PD) but runs no background probe
//! thread of its own — its recovery model is the external `run_recovery_cycle`
//! re-open loop. onyx already owns the engine lifecycle and the `GcRunner`
//! stop/join/Drop pattern, so the periodic probe loop is a natural fit here,
//! and its auto-failover rebuilds reuse the `chunklet_ops` background-job
//! registry (visible via `onyx chunklet job`).
//!
//! # What it does each sweep
//!
//! For every live PD that is not already Failed, probe it. A PD that answers
//! resets its miss counter; a PD that fails (or has vanished from the live set)
//! increments it. Once a PD crosses `fail_threshold` consecutive misses the
//! watchdog calls `Pool::mark_pd_failed` (idempotent, tolerant of the pulled
//! disk's own superblock write failing) and, if `auto_failover` is on, kicks a
//! background `auto_recover` job to rebuild the affected redundant LDs onto
//! spares. The same job runs for a PD that was Failed all along but still has LD
//! members: one that was away when the pool opened, or whose rebuild did not
//! finish. And for single chunklets marked `Bad`, on a PD that failed a write but
//! has the last good copy of other data, or by a scrub.
//!
//! # Lifecycle
//!
//! `GcRunner`-style: an `AtomicBool` stop flag + a `JoinHandle`. `stop()` (and
//! `Drop`) flip the flag and join. The loop sleeps in short ticks so a stop
//! request is honored within one tick regardless of the probe interval.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use onyx_chunklet::pool::PdHealth;
use onyx_chunklet::{PdId, Pool, RaidLevel};

/// How often the loop wakes to check the stop flag. The configured probe
/// interval is rounded up to a whole number of these ticks.
const STOP_CHECK_TICK: Duration = Duration::from_millis(500);

#[derive(Clone, Debug)]
pub struct WatchdogConfig {
    pub interval: Duration,
    pub fail_threshold: u32,
    pub auto_failover: bool,
    /// Scan `device_glob` each sweep for a returned disk (Failed tombstone's
    /// superblock present again) and auto-start a `reintegrate_wipe` job.
    pub auto_reintegrate: bool,
    /// Start an online `rebalance` job whenever that has something to move and nothing is
    /// left to rebuild.
    pub auto_rebalance: bool,
    pub rebalance_target_skew_pct: f64,
    /// Content-addressed candidate device glob (e.g. `/dev/nvme*n*`). Required
    /// for `auto_reintegrate` to find a returned disk by pool_id.
    pub device_glob: Option<String>,
}

/// Mutable per-loop state threaded through each `sweep`.
#[derive(Default)]
struct SweepState {
    /// Per-PD consecutive failed-probe counter.
    misses: HashMap<PdId, u32>,
    failover: Backoff,
    rebalance: Backoff,
    reintegrate: HashMap<PdId, Backoff>,
}

/// Counts sweeps between attempts at something that may keep failing. The wait
/// doubles with every attempt.
#[derive(Default)]
struct Backoff {
    waited: u32,
    attempts: u32,
}

impl Backoff {
    /// Called once per sweep while there is something to do. True if the next
    /// attempt is due, the first one after `first` sweeps.
    fn due(&mut self, first: u32) -> bool {
        self.waited += 1;
        if self.waited < first.max(1) << self.attempts.min(6) {
            return false;
        }
        self.waited = 0;
        self.attempts += 1;
        true
    }
}

/// Background PD-health watchdog thread handle.
pub struct ChunkletWatchdog {
    running: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl ChunkletWatchdog {
    /// Start the watchdog against a live pool. Cheap: spawns one thread that
    /// sleeps most of the time.
    pub fn start(pool: Arc<Pool>, cfg: WatchdogConfig) -> Self {
        let running = Arc::new(AtomicBool::new(true));
        let running_clone = running.clone();
        // Snapshot the log fields before `cfg` moves into the worker closure
        // (WatchdogConfig is Clone, not Copy).
        let (interval_ms, fail_threshold, auto_failover, auto_reintegrate, auto_rebalance) = (
            cfg.interval.as_millis() as u64,
            cfg.fail_threshold,
            cfg.auto_failover,
            cfg.auto_reintegrate,
            cfg.auto_rebalance,
        );
        let handle = thread::Builder::new()
            .name("ck-watchdog".into())
            .spawn(move || run_loop(&pool, cfg, &running_clone))
            .expect("failed to spawn chunklet watchdog thread");
        tracing::info!(
            interval_ms,
            fail_threshold,
            auto_failover,
            auto_reintegrate,
            auto_rebalance,
            "chunklet PD health watchdog started"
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

impl Drop for ChunkletWatchdog {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Sleep `interval`, but wake every `STOP_CHECK_TICK` to honor a stop request.
/// Returns `false` if a stop was requested during the wait.
fn sleep_interruptible(interval: Duration, running: &AtomicBool) -> bool {
    let ticks = interval
        .as_millis()
        .div_ceil(STOP_CHECK_TICK.as_millis())
        .max(1);
    for _ in 0..ticks {
        if !running.load(Ordering::Relaxed) {
            return false;
        }
        thread::sleep(STOP_CHECK_TICK);
    }
    running.load(Ordering::Relaxed)
}

fn run_loop(pool: &Arc<Pool>, cfg: WatchdogConfig, running: &AtomicBool) {
    let mut state = SweepState::default();
    while sleep_interruptible(cfg.interval, running) {
        sweep(pool, &cfg, &mut state);
    }
}

fn sweep(pool: &Arc<Pool>, cfg: &WatchdogConfig, state: &mut SweepState) {
    detect_failures(pool, cfg, state);
    // Stripes whose parity a write that failed left behind, once their disks work again.
    let resync = pool.resync();
    if resync.checked > 0 {
        tracing::info!(
            checked = resync.checked,
            repaired = resync.repaired,
            "chunklet watchdog: made the parity of stripes good"
        );
    }
    if cfg.auto_failover {
        resume_failover(pool, cfg, state);
    }
    if cfg.auto_reintegrate {
        auto_reintegrate(pool, cfg, state);
    }
    if cfg.auto_rebalance {
        auto_rebalance(pool, cfg, state);
    }
}

/// Probe every non-Failed PD; mark one Failed after `fail_threshold` consecutive
/// misses and (if `auto_failover`) kick an `auto_recover` rebuild job.
fn detect_failures(pool: &Arc<Pool>, cfg: &WatchdogConfig, state: &mut SweepState) {
    // PDs the pool already considers Failed are skipped (and their counters
    // cleared) — no point probing a disk we already gave up on.
    let already_failed: HashSet<PdId> = pool.failed_pds().into_iter().collect();

    for info in pool.list_pds() {
        let pd_id = info.pd_id;
        if already_failed.contains(&pd_id) {
            state.misses.remove(&pd_id);
            continue;
        }
        // Belt-and-suspenders: skip if health already reads Failed even if it
        // isn't in the snapshot above (race with a manual mark).
        if pool.pd_health(pd_id) == Some(PdHealth::Failed) {
            state.misses.remove(&pd_id);
            continue;
        }

        // `None` (no live handle) is treated as a miss, same as a failed read.
        let alive = pool.probe_pd_liveness(pd_id).unwrap_or(false);
        if alive {
            state.misses.remove(&pd_id);
            continue;
        }

        let n = state.misses.entry(pd_id).or_insert(0);
        *n += 1;
        tracing::warn!(
            pd = %pd_id,
            misses = *n,
            threshold = cfg.fail_threshold,
            "chunklet watchdog: PD failed liveness probe"
        );
        if *n < cfg.fail_threshold {
            continue;
        }

        // Threshold crossed → mark Failed. mark_pd_failed tolerates the pulled
        // disk's own superblock write failing (it persists the FAILED flag on
        // the survivors), so this succeeds even when the disk is truly gone.
        match pool.mark_pd_failed(pd_id) {
            Ok(()) => {
                state.misses.remove(&pd_id);
                tracing::error!(pd = %pd_id, "chunklet watchdog: PD marked Failed after repeated probe failures");
                if cfg.auto_failover {
                    let pool_arc = pool.clone();
                    match crate::chunklet_ops::start_auto_failover(&pool_arc, &pd_id.to_string()) {
                        Ok(job) => tracing::warn!(
                            pd = %pd_id,
                            job,
                            "chunklet watchdog: auto-failover rebuild job started"
                        ),
                        Err(e) => tracing::error!(
                            pd = %pd_id,
                            error = %e,
                            "chunklet watchdog: failed to start auto-failover job"
                        ),
                    }
                }
            }
            // Leave the counter at/above threshold so the next sweep retries.
            Err(e) => tracing::error!(
                pd = %pd_id,
                error = %e,
                "chunklet watchdog: mark_pd_failed failed; will retry next sweep"
            ),
        }
    }
}

/// The PD of a member that a rebuild would replace ([`Pool::is_lost`]).
fn lost_member(pool: &Pool) -> Option<PdId> {
    pool.list_lds().into_iter().find_map(|ld| {
        let redundant = !matches!(ld.raid_level, RaidLevel::Plain | RaidLevel::Raid0);
        let mut members = ld.members.iter().filter(|_| redundant);
        members.find(|m| pool.is_lost(m)).map(|m| m.pd)
    })
}

/// Rebuild LDs that still have lost members while nobody works on it.
fn resume_failover(pool: &Arc<Pool>, cfg: &WatchdogConfig, state: &mut SweepState) {
    let Some(pd_id) = lost_member(pool) else {
        state.failover = Backoff::default();
        return;
    };
    // A rebuild ends a rebalance, but cannot run next to another one.
    if any_job_running(&["scrub", "rebalance"]) || !state.failover.due(cfg.fail_threshold) {
        return;
    }
    match crate::chunklet_ops::start_auto_failover(pool, &pd_id.to_string()) {
        Ok(job) => tracing::warn!(
            pd = %pd_id,
            job,
            "chunklet watchdog: LDs still have members that are failed or bad, rebuild job started"
        ),
        Err(e) => tracing::error!(
            pd = %pd_id,
            error = %e,
            "chunklet watchdog: failed to start auto-failover job"
        ),
    }
}

/// Scan `device_glob` for a returned disk (a Failed tombstone's superblock
/// present again) and auto-start a `reintegrate_wipe` job for it. One chunklet job
/// at a time: this one rebuilds the LDs that still name the old PD, and collides
/// with a failover that does the same.
fn auto_reintegrate(pool: &Arc<Pool>, cfg: &WatchdogConfig, state: &mut SweepState) {
    let Some(glob) = &cfg.device_glob else {
        return;
    };
    let failed: HashSet<PdId> = pool.failed_pds().into_iter().collect();
    state.reintegrate.retain(|pd_id, _| failed.contains(pd_id));
    if failed.is_empty() || any_job_running(&["scrub", "rebalance"]) {
        return;
    }
    for (path, old_pd) in crate::chunklet_pool::find_returned_pool_disks(glob, pool) {
        if !state.reintegrate.entry(old_pd).or_default().due(1) {
            continue;
        }
        let path_str = path.display().to_string();
        match crate::chunklet_ops::start_reintegrate(pool, &path_str) {
            Ok(job) => {
                tracing::warn!(pd = %old_pd, device = %path_str, job, "chunklet watchdog: auto-reintegrate started");
                return;
            }
            Err(e) => tracing::error!(
                device = %path_str,
                error = %e,
                "chunklet watchdog: failed to start auto-reintegrate"
            ),
        }
    }
}

/// Start a rebalance once nothing is lost any more and there is something to move, whatever
/// the reason: a disk that is back or new, a rebuild, or a rebalance that a rebuild ended.
/// If there is still something left after it, it failed and waits longer each time.
fn auto_rebalance(pool: &Arc<Pool>, cfg: &WatchdogConfig, state: &mut SweepState) {
    if any_job_running(&["scrub"]) || lost_member(pool).is_some() {
        return;
    }
    let target = cfg.rebalance_target_skew_pct;
    match pool.needs_rebalance(target) {
        Ok(true) if state.rebalance.due(1) => {
            match crate::chunklet_ops::start_rebalance(pool, target, usize::MAX) {
                Ok(job) => tracing::warn!(
                    job,
                    target_skew_pct = target,
                    "chunklet watchdog: auto-rebalance started"
                ),
                Err(e) => tracing::error!(
                    error = %e,
                    "chunklet watchdog: failed to start auto-rebalance"
                ),
            }
        }
        Ok(true) => {}
        Ok(false) => state.rebalance = Backoff::default(),
        Err(e) => tracing::warn!(
            error = %e,
            "chunklet watchdog: cannot tell whether data has to be moved, will retry next sweep"
        ),
    }
}

/// Of any kind but those in `but`.
fn any_job_running(but: &[&str]) -> bool {
    let jobs = crate::chunklet_ops::all_jobs();
    jobs.iter().any(|job| job.state == "running" && !but.contains(&job.kind.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use onyx_chunklet::io::RawDevice;
    use onyx_chunklet::pool::LdSpec;
    use onyx_chunklet::PoolConfig;

    #[test]
    fn sleep_interruptible_returns_immediately_when_stopped() {
        let running = AtomicBool::new(false);
        let start = std::time::Instant::now();
        // Already-stopped: must not sleep a full interval.
        assert!(!sleep_interruptible(Duration::from_secs(60), &running));
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn sleep_interruptible_completes_short_interval() {
        let running = AtomicBool::new(true);
        // One tick's worth of interval completes and reports still-running.
        assert!(sleep_interruptible(Duration::from_millis(1), &running));
    }

    #[test]
    fn backoff_doubles_up_to_a_limit() {
        let mut backoff = Backoff::default();
        let mut waits = Vec::new();
        let mut waited = 0;
        while waits.len() < 9 {
            waited += 1;
            if backoff.due(3) {
                waits.push(std::mem::take(&mut waited));
            }
        }
        assert_eq!(waits, [3, 6, 12, 24, 48, 96, 192, 192, 192]);
    }

    struct TestPool {
        dir: tempfile::TempDir,
        pool: Option<Arc<Pool>>,
        ld: onyx_chunklet::LdId,
    }

    const PDS: usize = 6;

    impl TestPool {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let raws = (0..PDS)
                .map(|i| RawDevice::open_or_create(&dir.path().join(format!("pd{i}")), 4 << 30))
                .collect::<Result<_, _>>()
                .unwrap();
            let pool = Pool::create(raws, PoolConfig::default()).unwrap();
            let ld = pool.create_ld(LdSpec::mirror(2, 1, 1, 0)).unwrap();
            let pool = Some(pool);
            Self { dir, pool, ld }
        }

        fn pool(&self) -> &Arc<Pool> {
            self.pool.as_ref().unwrap()
        }

        fn write(&self, byte: u8) {
            let ld = self.pool().open_ld(self.ld).unwrap();
            ld.write_at(0, &[byte; 4096]).unwrap();
        }

        /// Start again with the devices that are there.
        fn restart(&mut self) {
            self.restart_with(&[]);
        }

        fn restart_with(&mut self, others: &[&str]) {
            let old = self.pool.take().unwrap();
            assert_eq!(Arc::strong_count(&old), 1);
            drop(old);
            let names = (0..PDS).map(|i| format!("pd{i}"));
            let names = names.chain(others.iter().map(|name| name.to_string()));
            let paths: Vec<_> = names.map(|name| self.dir.path().join(name)).collect();
            let pool = crate::chunklet_pool::open_pool_tolerant(&paths, Default::default());
            self.pool = Some(pool.unwrap());
        }

        fn sweep_until(&self, state: &mut SweepState, done: impl Fn(&Pool) -> bool) {
            self.sweep_until_with(false, state, done);
        }

        fn sweep_until_with(
            &self,
            auto_rebalance: bool,
            state: &mut SweepState,
            done: impl Fn(&Pool) -> bool,
        ) {
            let cfg = WatchdogConfig {
                interval: Duration::ZERO,
                fail_threshold: 3,
                auto_failover: true,
                auto_reintegrate: true,
                auto_rebalance,
                rebalance_target_skew_pct: 20.0,
                device_glob: Some(self.dir.path().join("pd*").display().to_string()),
            };
            let give_up = std::time::Instant::now() + Duration::from_secs(120);
            // A job holds the pool until it is done with it.
            while !done(self.pool()) || Arc::strong_count(self.pool()) > 1 {
                assert!(std::time::Instant::now() < give_up, "still not done");
                sweep(self.pool(), &cfg, state);
                thread::sleep(Duration::from_millis(20));
            }
        }
    }

    /// Away at one start, back at the next one: rebuilt meanwhile, and never
    /// trusted again before it was wiped.
    #[test]
    fn a_disk_away_at_the_start_is_replaced_and_then_reintegrated() {
        let mut t = TestPool::new();
        t.write(1);
        let away = t.pool().find_ld(t.ld).unwrap().members[0].pd;
        let device = t.pool().pd(away).unwrap().path().to_path_buf();
        let shelf = t.dir.path().join("shelf");
        std::fs::rename(&device, &shelf).unwrap();
        t.restart();
        assert_eq!(t.pool().failed_pds(), vec![away]);
        t.write(2);
        let on = |pool: &Pool, pd| {
            let ld = pool.find_ld(t.ld).unwrap();
            ld.members.iter().any(|m| m.pd == pd)
        };
        let mut state = SweepState::default();
        t.sweep_until(&mut state, |pool| !on(pool, away));
        t.write(3);

        std::fs::rename(&shelf, &device).unwrap();
        t.restart();
        assert_eq!(t.pool().returned_pds(), vec![away]);
        t.sweep_until(&mut SweepState::default(), |pool| {
            pool.failed_pds().is_empty()
        });
        assert_eq!(t.pool().pd_count(), PDS);
        assert_eq!(t.pool().pd_health(away), None);
        let ld = t.pool().open_ld(t.ld).unwrap();
        for _ in 0..2 {
            let mut got = [0; 4096];
            ld.read_at(0, &mut got).unwrap();
            assert_eq!(got, [3; 4096]);
        }
    }

    /// A disk fails that the others have no room for. The operator adds another one, and
    /// the rest goes by itself: the rebuild onto it, then the rebalance.
    #[test]
    fn a_disk_that_is_added_is_put_to_use() {
        let mut t = TestPool::new();
        t.pool().set_keep_recovery_room(false);
        let rows = t.pool().metrics().unwrap().free_chunklets as u16 / 2 - 2;
        t.pool().extend_ld(t.ld, rows).unwrap();
        t.write(1);
        let gone = t.pool().find_ld(t.ld).unwrap().members[0].pd;
        t.pool().mark_pd_failed(gone).unwrap();
        let new = t.dir.path().join("new");
        RawDevice::open_or_create(&new, 8 << 30).unwrap();
        let job = crate::chunklet_ops::start_add_disk(t.pool(), new.to_str().unwrap(), false);
        let job = job.unwrap();
        let mut state = SweepState::default();
        t.sweep_until_with(true, &mut state, |pool| {
            lost_member(pool).is_none() && !pool.needs_rebalance(20.0).unwrap()
        });
        let view = crate::chunklet_ops::job_view(job).unwrap();
        assert_eq!(view.state, "done", "{}", view.detail);
        let (ld, pds) = (t.pool().find_ld(t.ld).unwrap(), t.pool().list_pds());
        let on = |pd: PdId| ld.members.iter().filter(|m| m.pd == pd).count();
        assert_eq!(on(gone), 0);
        let counts: Vec<usize> =
            pds.iter().map(|pd| on(pd.pd_id)).filter(|n| *n > 0).collect();
        let (min, max) = (counts.iter().min().unwrap(), counts.iter().max().unwrap());
        assert!(counts.len() == PDS && max - min <= 1, "{counts:?}");
        t.write(2);
        t.restart_with(&["new"]);
        assert_eq!(t.pool().failed_pds(), vec![gone]);
    }

    #[test]
    fn a_bad_chunklet_on_a_disk_in_use_is_replaced() {
        let t = TestPool::new();
        t.write(1);
        let bad = t.pool().find_ld(t.ld).unwrap().members[0];
        t.pool().mark_chunklet_bad(bad.pd, bad.chunklet_index).unwrap();
        t.sweep_until(&mut SweepState::default(), |pool| {
            let members = pool.find_ld(t.ld).unwrap().members;
            members.iter().all(|m| (m.pd, m.chunklet_index) != (bad.pd, bad.chunklet_index))
        });
        assert!(t.pool().failed_pds().is_empty());
    }
}
