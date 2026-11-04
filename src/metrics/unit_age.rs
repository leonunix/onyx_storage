//! How old a flush unit is when it reaches each flusher hand-off.
//!
//! The coalescer stamps every unit it builds (`CoalesceUnit::coalesced_at`) and
//! every unit derived from it — dedup split, compressed unit, single-block
//! split — inherits the stamp, so the age recorded at a hand-off is the time
//! the unit has spent in the pipeline so far. Per stage: units seen, summed
//! age, and how many were already older than 250 ms / 1 s / 4 s. Walking the
//! stages downstream, the first one whose `4s` count is non-zero is where the
//! old units waited.
//!
//! Why: LV2 ring space is released only up to the oldest un-applied entry.
//! nvme-box 2026-11-02 (4 KiB pure write, QD256): a few thousand admitted
//! entries pinned the whole 12.9 GB ring for up to 13 s while every stage that
//! had a timer stayed under 1.5 s, so the wait sat in a stage without one.
//!
//! `HitCommitWait` is a duration, not an age: how long a dedup worker blocked
//! on the commit worker's answer for a hit chunk.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushUnitStage {
    /// A dedup worker took the unit off its channel.
    DedupIn,
    /// A compress worker took the unit off its channel.
    CompressIn,
    /// The shard writer took the unit into a write cycle.
    WriterIn,
    /// Allocation and LV3 IO done; handed to the commit workers.
    CommitQueued,
    /// A commit worker started the metadb commit for the unit.
    CommitStart,
    /// The post-commit thread dequeued the job (oldest unit of the job).
    PostCommitIn,
    /// The job's entries are marked applied (oldest unit of the job).
    Applied,
    /// Dedup worker's wait for a hit chunk's commit response.
    HitCommitWait,
}

impl FlushUnitStage {
    pub const ALL: [Self; 8] = [
        Self::DedupIn,
        Self::CompressIn,
        Self::WriterIn,
        Self::CommitQueued,
        Self::CommitStart,
        Self::PostCommitIn,
        Self::Applied,
        Self::HitCommitWait,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::DedupIn => "dedup_in",
            Self::CompressIn => "compress_in",
            Self::WriterIn => "writer_in",
            Self::CommitQueued => "commit_queued",
            Self::CommitStart => "commit_start",
            Self::PostCommitIn => "post_commit_in",
            Self::Applied => "applied",
            Self::HitCommitWait => "hit_commit_wait",
        }
    }
}

/// Values kept per stage, in snapshot order.
pub const FLUSH_UNIT_AGE_FIELDS: [&str; 5] = ["n", "us", "250ms", "1s", "4s"];

#[derive(Debug, Default)]
struct StageAge {
    count: AtomicU64,
    age_us: AtomicU64,
    over_250ms: AtomicU64,
    over_1s: AtomicU64,
    over_4s: AtomicU64,
}

#[derive(Debug, Default)]
pub struct FlushUnitAgeStats {
    stages: [StageAge; FlushUnitStage::ALL.len()],
}

impl FlushUnitAgeStats {
    pub fn record_since(&self, stage: FlushUnitStage, since: Instant) {
        self.record(stage, since.elapsed());
    }

    pub fn record(&self, stage: FlushUnitStage, age: Duration) {
        let slot = &self.stages[stage as usize];
        slot.count.fetch_add(1, Ordering::Relaxed);
        slot.age_us
            .fetch_add(age.as_micros().min(u64::MAX as u128) as u64, Ordering::Relaxed);
        if age >= Duration::from_millis(250) {
            slot.over_250ms.fetch_add(1, Ordering::Relaxed);
            if age >= Duration::from_secs(1) {
                slot.over_1s.fetch_add(1, Ordering::Relaxed);
                if age >= Duration::from_secs(4) {
                    slot.over_4s.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// Stage-major, `FLUSH_UNIT_AGE_FIELDS` per stage. Cumulative counters, so
    /// two snapshots difference element-wise.
    pub fn snapshot(&self) -> Vec<u64> {
        self.stages
            .iter()
            .flat_map(|slot| {
                [
                    slot.count.load(Ordering::Relaxed),
                    slot.age_us.load(Ordering::Relaxed),
                    slot.over_250ms.load(Ordering::Relaxed),
                    slot.over_1s.load(Ordering::Relaxed),
                    slot.over_4s.load(Ordering::Relaxed),
                ]
            })
            .collect()
    }

    /// The status line body: `dedup_in_n=.. dedup_in_us=.. dedup_in_250ms=..`.
    pub fn render(values: &[u64]) -> String {
        let mut out = String::new();
        for (stage_idx, stage) in FlushUnitStage::ALL.iter().enumerate() {
            for (field_idx, field) in FLUSH_UNIT_AGE_FIELDS.iter().enumerate() {
                let value = values
                    .get(stage_idx * FLUSH_UNIT_AGE_FIELDS.len() + field_idx)
                    .copied()
                    .unwrap_or(0);
                if !out.is_empty() {
                    out.push(' ');
                }
                out.push_str(&format!("{}_{}={}", stage.name(), field, value));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ages_land_in_their_stage_and_thresholds() {
        let stats = FlushUnitAgeStats::default();
        stats.record(FlushUnitStage::WriterIn, Duration::from_millis(10));
        stats.record(FlushUnitStage::WriterIn, Duration::from_millis(1500));
        stats.record(FlushUnitStage::Applied, Duration::from_secs(5));
        let snap = stats.snapshot();
        let n = FLUSH_UNIT_AGE_FIELDS.len();
        let writer = &snap[FlushUnitStage::WriterIn as usize * n..][..n];
        assert_eq!(writer, &[2, 1_510_000, 1, 1, 0]);
        let applied = &snap[FlushUnitStage::Applied as usize * n..][..n];
        assert_eq!(applied, &[1, 5_000_000, 1, 1, 1]);
        let dedup = &snap[FlushUnitStage::DedupIn as usize * n..][..n];
        assert_eq!(dedup, &[0, 0, 0, 0, 0]);
    }

    #[test]
    fn render_names_every_stage_field() {
        let stats = FlushUnitAgeStats::default();
        stats.record(FlushUnitStage::HitCommitWait, Duration::from_millis(300));
        let line = FlushUnitAgeStats::render(&stats.snapshot());
        assert!(line.starts_with("dedup_in_n=0 dedup_in_us=0"));
        assert!(line.contains("hit_commit_wait_n=1 hit_commit_wait_us=300000 hit_commit_wait_250ms=1"));
        assert_eq!(
            line.split(' ').count(),
            FlushUnitStage::ALL.len() * FLUSH_UNIT_AGE_FIELDS.len()
        );
    }
}
