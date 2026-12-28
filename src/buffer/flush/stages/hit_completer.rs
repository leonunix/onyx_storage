//! Dedup hit completer: owns the remap commits of verified dedup hits so the
//! dedup workers never wait on them (`dedup-async-hit`), and can merge many
//! workers' hits into one metadb transaction (`dedup-hit-batch`).
//!
//! Concurrency: one thread per [`WORKERS_PER_COMPLETER`] dedup workers, which
//! share nothing. Its workers send it [`HitHandoff`]s after they have already
//! sent every unit's misses on; it alone touches a handed-off unit afterwards.
//! Two completers can commit hits on one LBA in any order, as two workers can:
//! the seq guard of the remap decides. It waits on the hand-off channel and on
//! every in-flight commit response at once (`crossbeam_channel::Select`), so
//! neither blocks the other.
//!
//! Lifecycle: exits once all of its workers have dropped their sender AND every
//! commit it issued has been answered. It holds `MissRoute` / `DoneRoute`
//! clones, so the compress stage cannot drain before it has sent its late
//! misses; the commit executors are joined after compress, so every response
//! it waits for still arrives.
//!
//! Why: nvme-box 2026-11-02 (QD256 4k-32k pure write): the 8 dedup workers were
//! 57 % blocked on hit-commit responses (8 ms each) while the misses of the same
//! batch waited with them, and the hit commits were 318 of the 374 metadb
//! commits per second carrying ~15 hits each — in a commit chain that the
//! refcount lanes serialise per COMMIT, not per op.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::*;
use crate::space::hazard::PbaHazardGuard;

/// One coalesced unit whose verified hits still owe a remap commit.
pub(in crate::buffer::flush) struct HitRemainder {
    /// The original unit: its seq ranges map each hit LBA to the seqs to mark
    /// applied, and its blocks become a late miss if a hit is refused.
    pub unit: CoalesceUnit,
    pub all_hashes: Vec<ContentHash>,
    pub stale_index_repairs: Vec<Option<DedupEntry>>,
    /// Pins on the hit targets, held until the remap response is consumed —
    /// never read, released by dropping the remainder.
    #[allow(dead_code)]
    pub target_guards: Vec<PbaHazardGuard>,
    /// Counts the unit's misses plus ONE for its pending hits.
    pub completion: Arc<crate::buffer::pipeline::DedupCompletion>,
    /// `(lba_index_in_unit, target, hash)`.
    pub hits: Vec<(usize, BlockmapValue, ContentHash)>,
    /// Candidate-cache hits to promote into the persistent index with them.
    pub promote_candidates: Vec<(usize, ContentHash, DedupEntry)>,
}

pub(in crate::buffer::flush) type HitHandoff = Vec<HitRemainder>;

/// A completer needs 3.4 us per hit. With one for all eight workers, writes that
/// were nothing but repeats stopped at 1.1 GiB/s (nvme-box, 2026-12-27).
pub(in crate::buffer::flush) const WORKERS_PER_COMPLETER: usize = 2;

/// Runtime switch `dedup-async-hit`. Off = each worker commits its own hits
/// and blocks on the response.
///
/// On by default since 2026-12-27 (nvme-box, four volumes at once): off, about
/// 4 of the 8 workers were waiting for such a response at any time, half of the
/// log was data not flushed yet and half of it was read back from the log; on,
/// there was no backlog and nothing was read back.
pub(in crate::buffer::flush) const ASYNC_HIT_DEFAULT: bool = true;
static ASYNC_HIT: AtomicBool = AtomicBool::new(ASYNC_HIT_DEFAULT);
/// `dedup-hit-batch <max_hits> <max_wait_us>`. 0 / 0 = never wait: issue
/// whatever hits have arrived as soon as the completer runs (hand-offs that
/// land together still share a transaction), `DEDUP_HIT_COMMIT_BATCH_SIZE`
/// per transaction at most.
static HIT_BATCH_MAX: AtomicU64 = AtomicU64::new(0);
static HIT_BATCH_WAIT_US: AtomicU64 = AtomicU64::new(0);
static HANDED_OFF: AtomicU64 = AtomicU64::new(0);
static LATE_MISS_UNITS: AtomicU64 = AtomicU64::new(0);
static HIT_TXS: AtomicU64 = AtomicU64::new(0);
static HIT_TX_HITS: AtomicU64 = AtomicU64::new(0);

pub fn dedup_async_hit_enabled() -> bool {
    ASYNC_HIT.load(Ordering::Relaxed)
}

pub fn set_dedup_async_hit_enabled(enabled: bool) {
    ASYNC_HIT.store(enabled, Ordering::Relaxed);
}

/// `(max_hits, max_wait_us)` as configured (0 = default).
pub fn dedup_hit_batch() -> (u64, u64) {
    (
        HIT_BATCH_MAX.load(Ordering::Relaxed),
        HIT_BATCH_WAIT_US.load(Ordering::Relaxed),
    )
}

pub fn set_dedup_hit_batch(max_hits: u64, max_wait_us: u64) {
    HIT_BATCH_MAX.store(max_hits, Ordering::Relaxed);
    HIT_BATCH_WAIT_US.store(max_wait_us, Ordering::Relaxed);
}

/// `(units handed off, late-miss sub-units, hit transactions, hits in them)`
/// since start — the self-proof: all four move only under `dedup-async-hit`.
pub fn dedup_async_hit_stats() -> (u64, u64, u64, u64) {
    (
        HANDED_OFF.load(Ordering::Relaxed),
        LATE_MISS_UNITS.load(Ordering::Relaxed),
        HIT_TXS.load(Ordering::Relaxed),
        HIT_TX_HITS.load(Ordering::Relaxed),
    )
}

pub(super) fn note_handed_off(units: usize) {
    HANDED_OFF.fetch_add(units as u64, Ordering::Relaxed);
}

fn batch_policy() -> (usize, Duration) {
    let (max_hits, wait_us) = dedup_hit_batch();
    let cap = BufferFlusher::DEDUP_HIT_COMMIT_BATCH_SIZE;
    let max_hits = if max_hits == 0 { cap } else { (max_hits as usize).min(cap) };
    (max_hits, Duration::from_micros(wait_us))
}

/// A remainder still waiting for answers.
struct Tracked {
    remainder: HitRemainder,
    outstanding: usize,
    accepted: u64,
    late_misses: Vec<usize>,
}

/// Hits of one (volume, generation) waiting to be issued.
struct Accum {
    shard_idx: usize,
    /// `(remainder id, lba_index_in_unit, lba, target, hash, seq)`.
    entries: Vec<(u64, usize, Lba, BlockmapValue, ContentHash, u64)>,
    promotes: Vec<(ContentHash, DedupEntry)>,
    since: Instant,
}

struct InflightTx {
    /// `(remainder id, lba_index_in_unit, lba)` in commit order.
    entries: Vec<(u64, usize, Lba)>,
    promote_hashes: Vec<ContentHash>,
    claimed_promotes: Vec<ContentHash>,
    response_rx: Receiver<writer::DedupHitCommitResponse>,
    vol_id_str: String,
}

impl BufferFlusher {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::buffer::flush) fn hit_completer_loop(
        rx: &Receiver<HitHandoff>,
        miss_route: &MissRoute,
        done_route: &DoneRoute,
        pool: &WriteBufferPool,
        meta: &MetaStore,
        metrics: &EngineMetrics,
        cleanup_tx: &Sender<CleanupBatch>,
        candidate: &crate::dedup::CandidateCache,
        commit_worker_txs: &[Sender<writer::CommitJob>],
        commit_workers_per_volume: usize,
    ) {
        let mut tracked: HashMap<u64, Tracked> = HashMap::new();
        let mut next_id = 0u64;
        let mut accums: HashMap<(String, u64), Accum> = HashMap::new();
        let mut inflight: Vec<InflightTx> = Vec::new();
        let mut rx_open = true;

        loop {
            let (max_hits, max_wait) = batch_policy();
            let now = Instant::now();
            let due: Vec<(String, u64)> = accums
                .iter()
                .filter(|(_, a)| {
                    !rx_open
                        || a.entries.len() >= max_hits
                        || now.saturating_duration_since(a.since) >= max_wait
                })
                .map(|(key, _)| key.clone())
                .collect();
            for key in due {
                let accum = accums.remove(&key).expect("due key present");
                for tx in Self::issue_hit_txs(
                    &key,
                    accum,
                    max_hits,
                    &tracked,
                    pool,
                    meta,
                    metrics,
                    candidate,
                    commit_worker_txs,
                    commit_workers_per_volume,
                ) {
                    inflight.push(tx);
                }
            }

            if !rx_open && accums.is_empty() && inflight.is_empty() {
                debug_assert!(tracked.is_empty(), "every hit was answered");
                return;
            }

            // Sleep until a hand-off, a response, or the oldest batch is due.
            let timeout = accums
                .values()
                .map(|a| max_wait.saturating_sub(now.saturating_duration_since(a.since)))
                .min()
                .unwrap_or(Duration::from_millis(50));
            let mut select = crossbeam_channel::Select::new();
            let rx_op = rx_open.then(|| select.recv(rx));
            let first_tx_op = rx_op.map_or(0, |op| op + 1);
            for tx in &inflight {
                select.recv(&tx.response_rx);
            }
            let Ok(ready) = select.ready_timeout(timeout) else {
                continue;
            };

            if Some(ready) == rx_op {
                loop {
                    match rx.try_recv() {
                        Ok(handoff) => {
                            for remainder in handoff {
                                if remainder.hits.is_empty() {
                                    // Nothing to commit: release it now.
                                    let t = Tracked {
                                        remainder,
                                        outstanding: 0,
                                        accepted: 0,
                                        late_misses: Vec::new(),
                                    };
                                    if !Self::finish_remainder(t, miss_route, done_route, metrics)
                                    {
                                        return;
                                    }
                                    continue;
                                }
                                Self::register_remainder(
                                    &mut tracked,
                                    &mut accums,
                                    &mut next_id,
                                    remainder,
                                );
                            }
                        }
                        Err(crossbeam_channel::TryRecvError::Empty) => break,
                        Err(crossbeam_channel::TryRecvError::Disconnected) => {
                            rx_open = false;
                            break;
                        }
                    }
                }
                continue;
            }

            let tx_idx = ready - first_tx_op;
            let response = match inflight[tx_idx].response_rx.try_recv() {
                Ok(response) => response,
                Err(crossbeam_channel::TryRecvError::Empty) => continue,
                Err(crossbeam_channel::TryRecvError::Disconnected) => {
                    writer::DedupHitCommitResponse::Failed(
                        "dedup hit commit response disconnected".to_string(),
                    )
                }
            };
            let tx = inflight.swap_remove(tx_idx);
            if !Self::finish_hit_tx(
                tx, response, &mut tracked, miss_route, done_route, pool, metrics, cleanup_tx,
                candidate,
            ) {
                return;
            }
        }
    }

    fn register_remainder(
        tracked: &mut HashMap<u64, Tracked>,
        accums: &mut HashMap<(String, u64), Accum>,
        next_id: &mut u64,
        mut remainder: HitRemainder,
    ) {
        let id = *next_id;
        *next_id += 1;
        let key = (remainder.unit.vol_id.clone(), remainder.unit.vol_created_at);
        let accum = accums.entry(key).or_insert_with(|| Accum {
            shard_idx: remainder.unit.shard_idx,
            entries: Vec::new(),
            promotes: Vec::new(),
            since: Instant::now(),
        });
        for (i, value, hash) in &remainder.hits {
            let lba = Lba(remainder.unit.start_lba.0 + *i as u64);
            let seq = Self::latest_seq_for_lba(&remainder.unit.seq_lba_ranges, lba);
            accum.entries.push((id, *i, lba, *value, *hash, seq));
        }
        accum.promotes.extend(
            std::mem::take(&mut remainder.promote_candidates)
                .into_iter()
                .map(|(_, hash, entry)| (hash, entry)),
        );
        let outstanding = remainder.hits.len();
        tracked.insert(
            id,
            Tracked {
                remainder,
                outstanding,
                accepted: 0,
                late_misses: Vec::new(),
            },
        );
    }

    /// Issue `accum` as one or more remap transactions of at most `max_hits`.
    #[allow(clippy::too_many_arguments)]
    fn issue_hit_txs(
        key: &(String, u64),
        accum: Accum,
        max_hits: usize,
        tracked: &HashMap<u64, Tracked>,
        pool: &WriteBufferPool,
        meta: &MetaStore,
        metrics: &EngineMetrics,
        candidate: &crate::dedup::CandidateCache,
        commit_worker_txs: &[Sender<writer::CommitJob>],
        commit_workers_per_volume: usize,
    ) -> Vec<InflightTx> {
        let (vol_id_str, vol_created_at) = key;
        let vol_id = VolumeId(vol_id_str.clone());
        let Accum {
            shard_idx,
            entries,
            mut promotes,
            ..
        } = accum;
        let mut issued = Vec::new();
        for chunk in entries.chunks(max_hits.max(1)) {
            debug_assert!(chunk.iter().all(|(id, ..)| tracked.contains_key(id)));
            // Promotes ride with the first transaction, as the synchronous
            // path attaches a unit's promotes to its first chunk.
            let mut promote_entries = std::mem::take(&mut promotes);
            // Same cross-lane promote gate as `issue_dedup_hit_chunk`: two
            // owners of one hash in flight would both decref its old PBA.
            let mut claimed_promotes: Vec<ContentHash> = Vec::new();
            let mut this_tx: std::collections::HashSet<ContentHash> =
                std::collections::HashSet::new();
            let mut skipped = 0u64;
            promote_entries.retain(|(hash, _)| {
                if this_tx.contains(hash) {
                    true
                } else if candidate.try_claim_promote(hash) {
                    this_tx.insert(*hash);
                    claimed_promotes.push(*hash);
                    true
                } else {
                    skipped += 1;
                    false
                }
            });
            if skipped > 0 {
                metrics
                    .dedup_promote_skipped_inflight
                    .fetch_add(skipped, Ordering::Relaxed);
            }
            let promote_hashes: Vec<ContentHash> =
                promote_entries.iter().map(|(hash, _)| *hash).collect();
            let hits: Vec<(Lba, BlockmapValue, ContentHash)> = chunk
                .iter()
                .map(|(_, _, lba, value, hash, _)| (*lba, *value, *hash))
                .collect();
            let seqs: Vec<u64> = chunk.iter().map(|entry| entry.5).collect();
            metrics
                .dedup_hit_commit_ops
                .fetch_add(hits.len() as u64, Ordering::Relaxed);
            HIT_TXS.fetch_add(1, Ordering::Relaxed);
            HIT_TX_HITS.fetch_add(hits.len() as u64, Ordering::Relaxed);

            let (response_tx, response_rx) = bounded(1);
            if commit_worker_txs.is_empty() {
                let started = Instant::now();
                let volume = (&vol_id, *vol_created_at);
                let result = Self::commit_latest_hits(pool, meta, volume, &hits, &promote_entries, &seqs)
                    .map(|(results, newly_zeroed)| writer::DedupHitCommitResponse::Committed {
                        results,
                        newly_zeroed,
                    })
                    .unwrap_or_else(|e| writer::DedupHitCommitResponse::Failed(e.to_string()));
                Self::record_elapsed(&metrics.dedup_hit_commit_ns, started);
                let _ = response_tx.send(result);
            } else {
                let worker_idx = writer::route_volume_to_worker(
                    vol_id_str,
                    shard_idx,
                    commit_workers_per_volume,
                );
                match commit_worker_txs.get(worker_idx) {
                    Some(tx) => {
                        let job = writer::CommitJob::DedupHit(writer::DedupHitCommitJob {
                            vol_id: vol_id.clone(),
                            vol_created_at: *vol_created_at,
                            hits,
                            promote_entries,
                            seqs,
                            response_tx,
                            enqueued_at: Instant::now(),
                        });
                        if let Err(error) = tx.send(job) {
                            let writer::CommitJob::DedupHit(job) = error.0 else {
                                unreachable!("dedup sender returned a different commit job kind")
                            };
                            let _ = job.response_tx.send(writer::DedupHitCommitResponse::Failed(
                                "dedup hit commit worker disconnected".to_string(),
                            ));
                        }
                    }
                    None => {
                        let _ = response_tx.send(writer::DedupHitCommitResponse::Failed(
                            "dedup hit commit worker route missing".to_string(),
                        ));
                    }
                }
            }
            issued.push(InflightTx {
                entries: chunk.iter().map(|(id, i, lba, ..)| (*id, *i, *lba)).collect(),
                promote_hashes,
                claimed_promotes,
                response_rx,
                vol_id_str: vol_id_str.clone(),
            });
        }
        issued
    }

    /// Apply one transaction's answer. `false` = a downstream channel closed.
    #[allow(clippy::too_many_arguments)]
    fn finish_hit_tx(
        tx: InflightTx,
        response: writer::DedupHitCommitResponse,
        tracked: &mut HashMap<u64, Tracked>,
        miss_route: &MissRoute,
        done_route: &DoneRoute,
        pool: &WriteBufferPool,
        metrics: &EngineMetrics,
        cleanup_tx: &Sender<CleanupBatch>,
        candidate: &crate::dedup::CandidateCache,
    ) -> bool {
        let InflightTx {
            entries,
            promote_hashes,
            claimed_promotes,
            vol_id_str,
            ..
        } = tx;
        // Per entry: accepted (true) or refused (false).
        let mut outcomes: Vec<bool> = vec![false; entries.len()];
        match response {
            writer::DedupHitCommitResponse::Committed {
                results,
                newly_zeroed,
            } => {
                for hash in &promote_hashes {
                    candidate.remove_by_hash(hash);
                }
                metrics
                    .dedup_promotions_committed
                    .fetch_add(promote_hashes.len() as u64, Ordering::Relaxed);
                // A short result vector leaves the tail refused: written as
                // misses rather than silently dropped.
                for (k, result) in results.into_iter().enumerate().take(entries.len()) {
                    outcomes[k] = matches!(result, DedupHitResult::Accepted(_));
                }
                if !newly_zeroed.is_empty() {
                    let _ = cleanup_tx.send(newly_zeroed.into_values().collect());
                }
            }
            writer::DedupHitCommitResponse::Failed(error) => {
                metrics
                    .dedup_promotions_failed
                    .fetch_add(promote_hashes.len() as u64, Ordering::Relaxed);
                tracing::error!(
                    vol = %vol_id_str,
                    count = entries.len(),
                    promotes = promote_hashes.len(),
                    error = %error,
                    "dedup hit completer: hit + promote commit failed, demoting all to miss"
                );
            }
        }
        // Every path releases its promote claims; a leaked claim would block
        // future promotes of that hash forever.
        for hash in &claimed_promotes {
            candidate.release_promote(hash);
        }

        let mut finished: Vec<u64> = Vec::new();
        for ((id, hit_idx, lba), accepted) in entries.into_iter().zip(outcomes) {
            let Some(t) = tracked.get_mut(&id) else {
                debug_assert!(false, "hit answered for an unknown remainder");
                continue;
            };
            if accepted {
                Self::mark_lba_applied(pool, &t.remainder.unit, lba);
                t.accepted += 1;
            } else {
                metrics.dedup_hit_failures.fetch_add(1, Ordering::Relaxed);
                t.late_misses.push(hit_idx);
            }
            t.outstanding -= 1;
            if t.outstanding == 0 {
                finished.push(id);
            }
        }
        for id in finished {
            let t = tracked.remove(&id).expect("finished id tracked");
            if !Self::finish_remainder(t, miss_route, done_route, metrics) {
                return false;
            }
        }
        true
    }

    /// Every hit of the unit is answered: write the refused ones as misses,
    /// then release the hit placeholder. Dropping the remainder releases its
    /// target pins.
    fn finish_remainder(
        t: Tracked,
        miss_route: &MissRoute,
        done_route: &DoneRoute,
        metrics: &EngineMetrics,
    ) -> bool {
        let Tracked {
            remainder,
            accepted,
            mut late_misses,
            ..
        } = t;
        metrics.dedup_hits.fetch_add(accepted, Ordering::Relaxed);
        metrics
            .dedup_misses
            .fetch_add(late_misses.len() as u64, Ordering::Relaxed);
        late_misses.sort_unstable();
        late_misses.dedup();
        let mut late = vec![false; remainder.unit.lba_count as usize];
        for i in late_misses {
            if let Some(flag) = late.get_mut(i) {
                *flag = true;
            }
        }
        let ranges = Self::contiguous_ranges(late.into_iter());
        if !ranges.is_empty() {
            // Before the placeholder is released below, so the completion
            // cannot reach zero while a late miss is still on its way.
            remainder.completion.add_pending(ranges.len() as u32);
            LATE_MISS_UNITS.fetch_add(ranges.len() as u64, Ordering::Relaxed);
            for (start, end) in &ranges {
                let miss_unit = Self::build_miss_unit(
                    &remainder.unit,
                    *start,
                    *end,
                    &remainder.all_hashes,
                    &remainder.stale_index_repairs,
                    Some(remainder.completion.clone()),
                );
                let len_before = miss_route.len();
                let started = Instant::now();
                let result = miss_route.send(miss_unit);
                Self::record_stage_send(
                    &metrics.flush_stage_dedup_send_ns,
                    &metrics.flush_stage_dedup_send_ops,
                    &metrics.flush_stage_dedup_send_len_sum,
                    &metrics.flush_stage_dedup_send_len_max,
                    started,
                    len_before,
                );
                if result.is_err() {
                    return false;
                }
            }
        }
        if let Some(seqs) = remainder.completion.decrement() {
            let _ = done_route.send(remainder.unit.shard_idx, seqs);
        }
        true
    }
}
