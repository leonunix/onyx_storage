use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Instant;

use crate::buffer::commit_log::PendingEntry;
use crate::buffer::entry::BufferEntry;
use crate::mem::payload::Payload;
use crate::meta::schema::{BlockmapValue, ContentHash, DedupEntry};
use crate::metrics::EngineMetrics;
use crate::space::extent::Extent;
use crate::types::{CompressionAlgo, Lba, BLOCK_SIZE};

/// Tracks completion of sub-units produced by dedup splitting.
///
/// When dedup splits a coalesced unit into N miss sub-units, it creates a
/// DedupCompletion with `remaining = N` and the original unit's full seqs.
/// Each sub-unit carries an `Arc<DedupCompletion>`. When the writer finishes
/// a sub-unit, it calls `decrement()`. The last one to reach 0 gets back
/// the seqs to send via done_tx.
#[derive(Debug)]
pub struct DedupCompletion {
    remaining: AtomicU32,
    /// All seqs from the original coalesced unit (for done_tx).
    seqs: Vec<u64>,
}

impl DedupCompletion {
    pub fn new(count: u32, seqs: Vec<u64>) -> Arc<Self> {
        Arc::new(Self {
            remaining: AtomicU32::new(count),
            seqs,
        })
    }

    /// Decrement the counter. If this was the last sub-unit (counter reaches 0),
    /// returns the seqs that should be sent to done_tx.
    pub fn decrement(&self) -> Option<Vec<u64>> {
        let prev = self.remaining.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            // We were the last one
            Some(self.seqs.clone())
        } else {
            None
        }
    }

    pub fn seqs(&self) -> &[u64] {
        &self.seqs
    }

    /// Account for `extra` more sub-units of a unit that already holds one
    /// count (the writer splitting an in-flight unit). The caller's own count
    /// keeps `remaining` above zero, so no completion can fire in between.
    pub fn add_pending(&self, extra: u32) {
        self.remaining.fetch_add(extra, Ordering::AcqRel);
    }
}

/// A group of contiguous LBAs from the same volume, merged from buffer entries.
/// Ready to be compressed as a single unit.
#[derive(Debug, Clone)]
pub struct CoalesceUnit {
    /// Which flush lane produced this unit. Set by the coalescer to its own
    /// `shard_idx` after `coalesce_pending` returns; downstream stages that
    /// run as a shared pool across shards (see `FlushConfig::shared_compress_pool`)
    /// use it to route their output to the right shard instead of relying on
    /// which thread happened to process the unit.
    pub shard_idx: usize,
    pub vol_id: String,
    pub start_lba: Lba,
    pub lba_count: u32,
    pub(crate) raw_blocks: Vec<RawBlockRef>,
    /// Per-volume compression algorithm (from VolumeConfig metadata).
    pub compression: CompressionAlgo,
    /// Volume generation epoch from the buffer entries.
    pub vol_created_at: u64,
    /// (seq, first_lba_from_this_entry_in_unit, count) — tracks exactly which
    /// LBAs from each original entry are in this unit. Needed for idempotent
    /// partial mark_flushed when a multi-LBA entry is split across units.
    pub seq_lba_ranges: Vec<(u64, Lba, u32)>,
    /// True if dedup was skipped under backpressure (buffer > threshold).
    pub dedup_skipped: bool,
    /// SHA-256 hashes per 4KB block, populated by dedup stage for miss blocks.
    /// None if dedup not yet run or skipped.
    pub block_hashes: Option<Vec<ContentHash>>,
    /// Stale persistent dedup_index mappings seen during verify.
    /// Indexed by LBA position within this unit. Once the fresh miss
    /// write commits, the writer can compare-put the index from the
    /// stale entry to the newly written entry without clobbering a
    /// concurrent repair.
    pub dedup_stale_repairs: Option<Vec<Option<DedupEntry>>>,
    /// When set, this sub-unit is part of a dedup split. The writer calls
    /// `decrement()` on completion; the last sub-unit to finish triggers done_tx
    /// with the original unit's full seqs. When None, the writer sends done_tx
    /// directly using this unit's own seq_lba_ranges (normal non-dedup path).
    pub dedup_completion: Option<Arc<DedupCompletion>>,
    /// When the coalescer built this unit. Every unit derived from it (dedup
    /// split, compressed unit, single-block split) inherits the stamp, so each
    /// flusher hand-off can record how old the unit is when it arrives — see
    /// `metrics::FlushUnitAgeStats`.
    pub coalesced_at: Instant,
}

#[derive(Debug, Clone)]
pub(crate) struct RawBlockRef {
    pub payload: Payload,
    pub offset: usize,
    /// Old physical extent when this block was injected by GC relocation.
    /// Dedup targets overlapping it must be treated as misses.
    pub relocation_source: Option<Extent>,
}

impl RawBlockRef {
    pub(crate) fn bytes(&self) -> &[u8] {
        let bs = BLOCK_SIZE as usize;
        &self.payload[self.offset..self.offset + bs]
    }
}

impl CoalesceUnit {
    pub fn raw_len(&self) -> usize {
        self.raw_blocks.len() * BLOCK_SIZE as usize
    }

    pub fn materialize_raw_data(&self) -> Vec<u8> {
        let mut raw = Vec::with_capacity(self.raw_len());
        for block in &self.raw_blocks {
            raw.extend_from_slice(block.bytes());
        }
        raw
    }

    /// Cut the unit into pieces of `lba_counts` LBAs, which add up to all of
    /// them. The pieces complete together: the unit's seqs are reported once the
    /// last one is done.
    pub(crate) fn cut(mut self, lba_counts: &[u32]) -> Vec<CoalesceUnit> {
        debug_assert_eq!(lba_counts.iter().sum::<u32>(), self.lba_count);
        if lba_counts.len() <= 1 {
            return vec![self];
        }
        let pieces = lba_counts.len() as u32;
        let completion = match self.dedup_completion.take() {
            Some(completion) => {
                completion.add_pending(pieces - 1);
                completion
            }
            None => {
                let seqs = self.seq_lba_ranges.iter().map(|(seq, _, _)| *seq);
                DedupCompletion::new(pieces, seqs.collect())
            }
        };
        let mut blocks = std::mem::take(&mut self.raw_blocks).into_iter();
        let mut at = 0u32;
        let mut cut = Vec::with_capacity(lba_counts.len());
        for &count in lba_counts {
            let range = at as usize..(at + count) as usize;
            let start = self.start_lba.0 + u64::from(at);
            let end = start + u64::from(count);
            at += count;
            let seq_lba_ranges = self.seq_lba_ranges.iter().filter_map(|&(seq, from, len)| {
                let from_lba = from.0.max(start);
                let to_lba = (from.0 + u64::from(len)).min(end);
                (from_lba < to_lba).then(|| (seq, Lba(from_lba), (to_lba - from_lba) as u32))
            });
            cut.push(CoalesceUnit {
                shard_idx: self.shard_idx,
                vol_id: self.vol_id.clone(),
                start_lba: Lba(start),
                lba_count: count,
                raw_blocks: blocks.by_ref().take(count as usize).collect(),
                compression: self.compression,
                vol_created_at: self.vol_created_at,
                seq_lba_ranges: seq_lba_ranges.collect(),
                dedup_skipped: self.dedup_skipped,
                block_hashes: self.block_hashes.as_ref().map(|all| all[range.clone()].to_vec()),
                dedup_stale_repairs: self
                    .dedup_stale_repairs
                    .as_ref()
                    .map(|all| all[range].to_vec())
                    .filter(|repairs| repairs.iter().any(Option::is_some)),
                dedup_completion: Some(completion.clone()),
                coalesced_at: self.coalesced_at,
            });
        }
        cut
    }
}

/// A dedup hit: this 4KB block matches an existing entry in the dedup index.
/// Sent from dedup workers to the writer thread for metadata-only update.
#[derive(Debug, Clone)]
pub struct DedupHit {
    pub vol_id: String,
    pub lba: Lba,
    pub content_hash: ContentHash,
    pub existing_value: BlockmapValue,
    pub vol_created_at: u64,
    pub seq_lba_ranges: Vec<(u64, Lba, u32)>,
}

/// A compressed coalesce unit, ready to be written to LV3.
#[derive(Debug, Clone)]
pub struct RawBlockPayload {
    blocks: Vec<RawBlockRef>,
}

impl RawBlockPayload {
    pub(crate) fn new(blocks: Vec<RawBlockRef>) -> Self {
        Self { blocks }
    }

    fn len(&self) -> usize {
        self.blocks.len() * BLOCK_SIZE as usize
    }

    fn copy_to(&self, dst: &mut [u8]) {
        let bs = BLOCK_SIZE as usize;
        for (idx, block) in self.blocks.iter().enumerate() {
            let start = idx * bs;
            dst[start..start + bs].copy_from_slice(block.bytes());
        }
    }

    fn single_block(&self, position: usize) -> Self {
        Self {
            blocks: vec![self.blocks[position].clone()],
        }
    }

    fn block(&self, position: usize) -> &[u8] {
        self.blocks[position].bytes()
    }

    pub(crate) fn crc32(&self) -> u32 {
        let mut hasher = crc32fast::Hasher::new();
        for block in &self.blocks {
            hasher.update(block.bytes());
        }
        hasher.finalize()
    }
}

/// Owned compressed bytes, or raw block references for the no-compression
/// fast path. The latter avoids materialising a second full copy before the
/// writer assembles its final RAID stripe buffer.
#[derive(Debug, Clone)]
pub enum CompressedPayload {
    Contiguous(Vec<u8>),
    RawBlocks(RawBlockPayload),
}

impl CompressedPayload {
    pub fn len(&self) -> usize {
        match self {
            Self::Contiguous(data) => data.len(),
            Self::RawBlocks(data) => data.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn crc32(&self) -> u32 {
        match self {
            Self::Contiguous(data) => crc32fast::hash(data),
            Self::RawBlocks(data) => data.crc32(),
        }
    }

    pub fn as_contiguous(&self) -> Option<&[u8]> {
        match self {
            Self::Contiguous(data) => Some(data),
            Self::RawBlocks(_) => None,
        }
    }

    /// The 4 KiB block at `position`, as its own payload.
    fn single_block(&self, position: usize) -> Self {
        match self {
            Self::Contiguous(data) => {
                let bs = BLOCK_SIZE as usize;
                Self::Contiguous(data[position * bs..(position + 1) * bs].to_vec())
            }
            Self::RawBlocks(data) => Self::RawBlocks(data.single_block(position)),
        }
    }

    pub fn materialize(&self) -> Vec<u8> {
        match self {
            Self::Contiguous(data) => data.clone(),
            Self::RawBlocks(data) => {
                let mut out = vec![0u8; data.len()];
                data.copy_to(&mut out);
                out
            }
        }
    }

    pub(crate) fn copy_to(&self, dst: &mut [u8]) {
        assert!(dst.len() >= self.len(), "payload destination is too small");
        match self {
            Self::Contiguous(data) => dst[..data.len()].copy_from_slice(data),
            Self::RawBlocks(data) => data.copy_to(&mut dst[..data.len()]),
        }
    }

    pub(crate) fn block(&self, position: usize) -> &[u8] {
        let bs = BLOCK_SIZE as usize;
        match self {
            Self::Contiguous(data) => {
                let start = position * bs;
                &data[start..start + bs]
            }
            Self::RawBlocks(data) => data.block(position),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompressedUnit {
    /// See `CoalesceUnit::shard_idx` — carried through unchanged by the
    /// compress stage so a shared compress pool can route its output.
    pub shard_idx: usize,
    pub vol_id: String,
    pub start_lba: Lba,
    pub lba_count: u32,
    pub original_size: u32,
    pub payload: CompressedPayload,
    pub compression: u8,
    pub crc32: u32,
    /// Volume generation epoch from the buffer entries.
    pub vol_created_at: u64,
    pub seq_lba_ranges: Vec<(u64, Lba, u32)>,
    /// SHA-256 hashes per 4KB block (one per LBA), populated by dedup stage.
    /// None if dedup was skipped under backpressure.
    pub block_hashes: Option<Vec<ContentHash>>,
    /// See CoalesceUnit::dedup_stale_repairs.
    pub dedup_stale_repairs: Option<Vec<Option<DedupEntry>>>,
    /// True if dedup was skipped under backpressure.
    pub dedup_skipped: bool,
    /// True when a configured compression codec was attempted but bypassed
    /// because the output did not save enough space. These raw bytes should be
    /// mapped as per-LBA 4KB blocks instead of one large raw extent.
    pub compression_bypassed: bool,
    /// See CoalesceUnit::dedup_completion.
    pub dedup_completion: Option<Arc<DedupCompletion>>,
    /// See CoalesceUnit::coalesced_at.
    pub coalesced_at: Instant,
}

impl CompressedUnit {
    pub fn payload_len(&self) -> usize {
        self.payload.len()
    }

    pub fn payload_contiguous(&self) -> Option<&[u8]> {
        self.payload.as_contiguous()
    }

    pub fn materialize_payload(&self) -> Vec<u8> {
        self.payload.materialize()
    }

    pub(crate) fn copy_payload_to(&self, dst: &mut [u8]) {
        self.payload.copy_to(dst);
    }

    pub(crate) fn payload_block(&self, position: usize) -> &[u8] {
        self.payload.block(position)
    }

    /// The LBA at `position` of an UNCOMPRESSED unit as a one-block unit that
    /// shares `completion`. Commit already maps every LBA of a full raw unit to
    /// its own PBA (`blockmap_for_unit_position_with_raw_split`), so N one-block
    /// units commit exactly the mappings the N-block unit would have; only the
    /// allocation stops needing N contiguous blocks. The caller guarantees the
    /// unit is full raw (`compression == 0`, one payload block per LBA).
    pub(crate) fn single_block_unit(
        &self,
        position: usize,
        completion: Arc<DedupCompletion>,
    ) -> CompressedUnit {
        self.piece(position, 1, self.payload.single_block(position), 0, completion)
    }

    /// `count` LBAs from `position` on as a unit of their own, stored as
    /// `payload`, that shares `completion`.
    pub(crate) fn piece(
        &self,
        position: usize,
        count: u32,
        payload: CompressedPayload,
        compression: u8,
        completion: Arc<DedupCompletion>,
    ) -> CompressedUnit {
        let start = self.start_lba.0 + position as u64;
        let end = start + u64::from(count);
        let range = position..position + count as usize;
        // Every seq that wrote one of these LBAs (several seqs can cover the
        // same one when the coalescer kept overwritten ones).
        let seq_lba_ranges = self.seq_lba_ranges.iter().filter_map(|&(seq, from, len)| {
            let from_lba = from.0.max(start);
            let to_lba = (from.0 + u64::from(len)).min(end);
            (from_lba < to_lba).then(|| (seq, Lba(from_lba), (to_lba - from_lba) as u32))
        });
        CompressedUnit {
            shard_idx: self.shard_idx,
            vol_id: self.vol_id.clone(),
            start_lba: Lba(start),
            lba_count: count,
            original_size: count * BLOCK_SIZE,
            crc32: payload.crc32(),
            payload,
            compression,
            vol_created_at: self.vol_created_at,
            seq_lba_ranges: seq_lba_ranges.collect(),
            block_hashes: self.block_hashes.as_ref().map(|all| all[range.clone()].to_vec()),
            dedup_stale_repairs: self
                .dedup_stale_repairs
                .as_ref()
                .map(|all| all[range].to_vec())
                .filter(|repairs| repairs.iter().any(Option::is_some)),
            dedup_skipped: self.dedup_skipped,
            compression_bypassed: self.compression_bypassed,
            dedup_completion: Some(completion),
            coalesced_at: self.coalesced_at,
        }
    }
}

/// A single-LBA slice extracted from a (possibly multi-LBA) buffer entry.
struct LbaSlice<'a> {
    vol_id: &'a str,
    lba: Lba,
    payload: Payload,
    offset: usize,
    entry_seq: u64,
    vol_created_at: u64,
    relocation_source: Option<Extent>,
}

/// Record that `lba` from entry `seq` is in this unit.
/// Tracks contiguous ranges per seq: if seq already has a range ending at lba-1,
/// extend it; otherwise start a new range.
fn add_seq_lba(acc: &mut Vec<(u64, Lba, u32)>, seq: u64, lba: Lba) {
    if let Some(existing) = acc
        .iter_mut()
        .find(|(s, start, count)| *s == seq && start.0 + *count as u64 == lba.0)
    {
        existing.2 += 1;
    } else {
        acc.push((seq, lba, 1));
    }
}

fn block_payload(payload: &Payload, offset: usize, bs: usize) -> Payload {
    if offset == 0 && payload.len() == bs {
        payload.clone()
    } else {
        Payload::copy_from(&payload[offset..offset + bs])
    }
}

/// Coalesce buffer entries into compression units.
///
/// Multi-LBA entries are expanded into per-LBA slices for dedup, then
/// contiguous same-volume LBAs are merged up to the configured limits.
/// Same volume means same generation too: after a crash the log can still have
/// writes of a deleted volume next to those of a new one with its name (or of
/// before and after a snapshot was restored). A unit that is of the old
/// generation is thrown away as a whole.
///
/// `vol_compression` returns the compression algorithm for a given volume ID.
/// If the volume is not found (e.g., deleted while entries were pending),
/// `CompressionAlgo::None` is used as fallback.
pub fn coalesce(
    entries: &[BufferEntry],
    max_raw_bytes: usize,
    max_lbas: u32,
    vol_compression: &dyn Fn(&str) -> CompressionAlgo,
) -> Vec<CoalesceUnit> {
    let bs = BLOCK_SIZE as usize;

    let mut all_slices: Vec<LbaSlice> = Vec::new();
    for entry in entries {
        for i in 0..entry.lba_count {
            let offset = i as usize * bs;
            let end = offset + bs;
            if end <= entry.payload.len() {
                all_slices.push(LbaSlice {
                    vol_id: &entry.vol_id,
                    lba: Lba(entry.start_lba.0 + i as u64),
                    payload: entry.payload.clone(),
                    offset,
                    entry_seq: entry.seq,
                    vol_created_at: entry.vol_created_at,
                    relocation_source: None,
                });
            }
        }
    }
    coalesce_slices(all_slices, max_raw_bytes, max_lbas, 0, vol_compression, None)
}

/// [`coalesce`] for pending entries. On volumes that compress up to
/// `compressed_run_lbas` LBAs stay together, if that is more than the limits
/// allow otherwise: the compress stage cuts them.
pub fn coalesce_pending(
    entries: &[Arc<PendingEntry>],
    max_raw_bytes: usize,
    max_lbas: u32,
    compressed_run_lbas: u32,
    vol_compression: &dyn Fn(&str) -> CompressionAlgo,
    skip_offsets: &HashMap<u64, HashSet<u16>>,
    metrics: Option<&EngineMetrics>,
) -> Vec<CoalesceUnit> {
    let bs = BLOCK_SIZE as usize;

    let mut all_slices: Vec<LbaSlice> = Vec::new();
    for entry in entries {
        let Some(ref payload) = entry.payload else {
            continue;
        };
        let skip = skip_offsets.get(&entry.seq);
        for i in 0..entry.lba_count {
            if let Some(flushed) = skip {
                if flushed.contains(&(i as u16)) {
                    continue;
                }
            }
            let offset = i as usize * bs;
            let end = offset + bs;
            if end <= payload.len() {
                all_slices.push(LbaSlice {
                    vol_id: &entry.vol_id,
                    lba: Lba(entry.start_lba.0 + i as u64),
                    payload: payload.clone(),
                    offset,
                    entry_seq: entry.seq,
                    vol_created_at: entry.vol_created_at,
                    relocation_source: entry.relocation_source,
                });
            }
        }
    }
    coalesce_slices(
        all_slices,
        max_raw_bytes,
        max_lbas,
        compressed_run_lbas,
        vol_compression,
        metrics,
    )
}

fn coalesce_slices(
    all_slices: Vec<LbaSlice<'_>>,
    max_raw_bytes: usize,
    max_lbas: u32,
    compressed_run_lbas: u32,
    vol_compression: &dyn Fn(&str) -> CompressionAlgo,
    metrics: Option<&EngineMetrics>,
) -> Vec<CoalesceUnit> {
    if all_slices.is_empty() {
        return Vec::new();
    }
    let bs = BLOCK_SIZE as usize;

    // Helper for recording a phase elapsed if metrics is present.
    let record = |counter: &std::sync::atomic::AtomicU64, started: Instant| {
        let ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        counter.fetch_add(ns, Ordering::Relaxed);
    };

    // Phase 2: Dedup — keep latest (highest seq) per (vol_id, lba).
    // Collect all seqs per key for flushing.
    let phase2_start = Instant::now();
    struct DedupSlice<'a> {
        latest: LbaSlice<'a>,
        all_seqs: Vec<u64>,
    }

    let mut deduped: std::collections::HashMap<(String, u64), DedupSlice> =
        std::collections::HashMap::new();
    for slice in all_slices {
        let key = (slice.vol_id.to_string(), slice.lba.0);
        match deduped.entry(key) {
            std::collections::hash_map::Entry::Occupied(mut e) => {
                let existing = e.get_mut();
                existing.all_seqs.push(slice.entry_seq);
                if slice.entry_seq > existing.latest.entry_seq {
                    existing.latest = slice;
                }
            }
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(DedupSlice {
                    all_seqs: vec![slice.entry_seq],
                    latest: slice,
                });
            }
        }
    }
    if let Some(m) = metrics {
        record(&m.flush_coalesce_phase2_dedup_ns, phase2_start);
    }

    // Phase 3: Sort by (vol_id, lba)
    let phase3_start = Instant::now();
    let mut sorted: Vec<&DedupSlice> = deduped.values().collect();
    sorted.sort_by(|a, b| {
        (&a.latest.vol_id, a.latest.lba.0).cmp(&(&b.latest.vol_id, b.latest.lba.0))
    });
    if let Some(m) = metrics {
        record(&m.flush_coalesce_phase3_sort_ns, phase3_start);
    }

    // Phase 4: Merge contiguous LBAs
    let phase4_start = Instant::now();
    let mut units = Vec::new();
    let mut current: Option<CoalesceUnit> = None;

    for ds in sorted {
        let should_extend = if let Some(ref cur) = current {
            cur.vol_id == ds.latest.vol_id
                && cur.vol_created_at == ds.latest.vol_created_at
                && ds.latest.lba.0 == cur.start_lba.0 + cur.lba_count as u64
                && ((cur.raw_len() + bs <= max_raw_bytes && cur.lba_count < max_lbas)
                    || (cur.lba_count < compressed_run_lbas
                        && !matches!(cur.compression, CompressionAlgo::None)))
        } else {
            false
        };

        if should_extend {
            let cur = current.as_mut().unwrap();
            cur.lba_count += 1;
            cur.raw_blocks.push(RawBlockRef {
                payload: block_payload(&ds.latest.payload, ds.latest.offset, bs),
                offset: 0,
                relocation_source: ds.latest.relocation_source,
            });
            for &seq in &ds.all_seqs {
                add_seq_lba(&mut cur.seq_lba_ranges, seq, ds.latest.lba);
            }
        } else {
            if let Some(unit) = current.take() {
                units.push(unit);
            }
            let mut seq_lba_ranges = Vec::new();
            for &seq in &ds.all_seqs {
                add_seq_lba(&mut seq_lba_ranges, seq, ds.latest.lba);
            }
            current = Some(CoalesceUnit {
                // Real shard identity isn't known this deep in the merge —
                // `coalesce_loop` stamps its own `shard_idx` onto every unit
                // this function returns.
                shard_idx: 0,
                vol_id: ds.latest.vol_id.to_string(),
                start_lba: ds.latest.lba,
                lba_count: 1,
                raw_blocks: vec![RawBlockRef {
                    payload: block_payload(&ds.latest.payload, ds.latest.offset, bs),
                    offset: 0,
                    relocation_source: ds.latest.relocation_source,
                }],
                compression: vol_compression(ds.latest.vol_id),
                vol_created_at: ds.latest.vol_created_at,
                seq_lba_ranges,
                dedup_skipped: false,
                block_hashes: None,
                dedup_stale_repairs: None,
                dedup_completion: None,
                coalesced_at: phase4_start,
            });
        }
    }

    if let Some(unit) = current {
        units.push(unit);
    }

    if let Some(m) = metrics {
        record(&m.flush_coalesce_phase4_merge_ns, phase4_start);
    }

    units
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_entry(vol_id: &str, start_lba: u64, lba_count: u32, seq: u64, fill: u8) -> BufferEntry {
        let payload = vec![fill; lba_count as usize * BLOCK_SIZE as usize];
        let payload_crc32 = crc32fast::hash(&payload);
        BufferEntry {
            seq,
            vol_id: vol_id.to_string(),
            start_lba: Lba(start_lba),
            lba_count,
            payload_crc32,
            flushed: false,
            vol_created_at: 0,
            payload: Payload::from(payload),
        }
    }

    #[test]
    fn coalesce_pending_preserves_relocation_source_per_block() {
        let source = Extent::new(crate::types::Pba(100), 2);
        let payload: Payload = vec![0xA5; 2 * BLOCK_SIZE as usize].into();
        let entry = Arc::new(PendingEntry::test_entry(
            7,
            "vol-a",
            Lba(20),
            2,
            payload,
            9,
            Some(source),
        ));

        let units = coalesce_pending(
            &[entry],
            2 * BLOCK_SIZE as usize,
            2,
            0,
            &|_| CompressionAlgo::None,
            &HashMap::new(),
            None,
        );

        assert_eq!(units.len(), 1);
        assert_eq!(units[0].raw_blocks.len(), 2);
        assert!(units[0]
            .raw_blocks
            .iter()
            .all(|block| block.relocation_source == Some(source)));
    }

    /// A volume that compresses gets longer runs, others stay within the limits.
    #[test]
    fn coalesce_pending_leaves_longer_runs_to_volumes_that_compress() {
        let entry = |seq, vol: &str, lba, count| {
            let payload: Payload = vec![1; count as usize * BLOCK_SIZE as usize].into();
            Arc::new(PendingEntry::test_entry(seq, vol, Lba(lba), count, payload, 0, None))
        };
        let entries = [
            entry(1, "lz4", 0, 20),
            entry(2, "lz4", 20, 10),
            entry(3, "raw", 0, 14),
        ];
        let compression = |vol: &str| match vol {
            "lz4" => CompressionAlgo::Lz4,
            _ => CompressionAlgo::None,
        };
        let lengths = |run| {
            let limit = 6 * BLOCK_SIZE as usize;
            let skip = HashMap::new();
            let units = coalesce_pending(&entries, limit, 6, run, &compression, &skip, None);
            let mut all: Vec<_> = units
                .iter()
                .map(|unit| (unit.vol_id.clone(), unit.start_lba.0, unit.lba_count))
                .collect();
            all.sort();
            all.into_iter().map(|(_, _, count)| count).collect::<Vec<_>>()
        };
        assert_eq!(lengths(6), [6, 6, 6, 6, 6, 6, 6, 2]);
        assert_eq!(lengths(24), [24, 6, 6, 6, 2]);
    }

    #[test]
    fn cut_shares_out_everything_a_unit_carries() {
        let entries: Vec<_> = (0..3).map(|i| make_entry("v", i * 4, 4, i + 1, i as u8)).collect();
        let mut unit = coalesce(&entries, 1 << 20, 32, &|_| CompressionAlgo::Lz4).remove(0);
        assert_eq!(unit.lba_count, 12);
        let hash = |i: usize| [i as u8; 8];
        unit.block_hashes = Some((0..12).map(hash).collect());
        unit.dedup_completion = Some(DedupCompletion::new(2, vec![1, 2, 3]));
        let completion = unit.dedup_completion.clone().unwrap();
        let raw = unit.materialize_raw_data();

        let pieces = unit.cut(&[5, 1, 6]);
        let ranges: Vec<_> = pieces.iter().map(|piece| piece.seq_lba_ranges.clone()).collect();
        assert_eq!(ranges[0], [(1, Lba(0), 4), (2, Lba(4), 1)]);
        assert_eq!(ranges[1], [(2, Lba(5), 1)]);
        assert_eq!(ranges[2], [(2, Lba(6), 2), (3, Lba(8), 4)]);
        let starts: Vec<_> =
            pieces.iter().map(|piece| (piece.start_lba.0, piece.lba_count)).collect();
        assert_eq!(starts, [(0, 5), (5, 1), (6, 6)]);
        let data: Vec<_> = pieces.iter().map(CoalesceUnit::materialize_raw_data).collect();
        assert_eq!(data.concat(), raw);
        let hashes: Vec<_> =
            pieces.iter().map(|piece| piece.block_hashes.clone().unwrap()).collect();
        assert_eq!(hashes.concat(), (0..12).map(hash).collect::<Vec<_>>());
        // The other half of the original unit, then the three pieces.
        let done: Vec<_> = (0..4).map(|_| completion.decrement().is_some()).collect();
        assert_eq!(done, [false, false, false, true]);
    }

    #[test]
    fn coalesce_single_lba_entries() {
        let entries: Vec<_> = (0..8).map(|i| make_entry("vol-a", i, 1, i, 0xAA)).collect();
        let units = coalesce(&entries, 131072, 32, &|_| CompressionAlgo::None);
        assert_eq!(units.len(), 1);
        assert_eq!(units[0].lba_count, 8);
        assert_eq!(units[0].raw_len(), 8 * BLOCK_SIZE as usize);
    }

    #[test]
    fn coalesce_multi_lba_entry() {
        // One entry covering 4 LBAs
        let entries = vec![make_entry("vol-a", 0, 4, 0, 0xBB)];
        let units = coalesce(&entries, 131072, 32, &|_| CompressionAlgo::None);
        assert_eq!(units.len(), 1);
        assert_eq!(units[0].lba_count, 4);
    }

    #[test]
    fn coalesce_does_not_retain_large_source_payloads() {
        let payload = Payload::from(vec![0xCC; 256 * BLOCK_SIZE as usize]);
        let payload_crc32 = crc32fast::hash(&payload);
        let entries = vec![BufferEntry {
            seq: 7,
            vol_id: "vol-a".to_string(),
            start_lba: Lba(0),
            lba_count: 256,
            payload_crc32,
            flushed: false,
            vol_created_at: 0,
            payload: payload.clone(),
        }];

        let units = coalesce(&entries, BLOCK_SIZE as usize, 1, &|_| CompressionAlgo::None);
        assert_eq!(units.len(), 256);
        drop(entries);

        assert_eq!(
            Payload::ref_count(&payload),
            1,
            "coalesced 4KB units must not keep a 1MB buffer entry alive"
        );
        assert_eq!(
            units[17].materialize_raw_data(),
            vec![0xCC; BLOCK_SIZE as usize]
        );
    }

    /// With `payload-pool` on, coalescing a large entry into 4 KiB units still
    /// does not keep the source payload alive (the per-block copies are
    /// independent allocations), every unit carries exactly its block's bytes
    /// even when the per-block payloads come from the free list, and dropping
    /// the units recycles those copies.
    #[test]
    fn coalesce_with_payload_pool_keeps_retention_and_bytes() {
        use crate::mem::payload::{payload_pool_stats, set_payload_pool_enabled, SWITCH_TEST_LOCK};
        struct Restore;
        impl Drop for Restore {
            fn drop(&mut self) {
                // Back to the shipped value.
                set_payload_pool_enabled(true);
            }
        }
        let _g = SWITCH_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = Restore;
        set_payload_pool_enabled(true);

        let bs = BLOCK_SIZE as usize;
        let blocks = 64usize;
        for round in 0u8..2 {
            let bytes: Vec<u8> = (0..blocks * bs)
                .map(|j| {
                    ((j / bs) as u8)
                        .wrapping_mul(5)
                        .wrapping_add(round * 101)
                        .wrapping_add((j % 7) as u8)
                })
                .collect();
            let payload = Payload::from(bytes.clone());
            let entries = vec![BufferEntry {
                seq: 3,
                vol_id: "vol-a".to_string(),
                start_lba: Lba(0),
                lba_count: blocks as u32,
                payload_crc32: crc32fast::hash(&bytes),
                flushed: false,
                vol_created_at: 0,
                payload: payload.clone(),
            }];
            let hits_before = payload_pool_stats().hits;
            let units = coalesce(&entries, bs, 1, &|_| CompressionAlgo::None);
            assert_eq!(units.len(), blocks);
            if round == 1 {
                assert!(
                    payload_pool_stats().hits > hits_before,
                    "round 2 should reuse blocks recycled from round 1"
                );
            }
            drop(entries);
            assert_eq!(
                Payload::ref_count(&payload),
                1,
                "coalesced 4KB units must not keep the source entry alive"
            );
            for (i, unit) in units.iter().enumerate() {
                assert_eq!(
                    unit.materialize_raw_data(),
                    &bytes[i * bs..(i + 1) * bs],
                    "round {round} unit {i}"
                );
            }
            drop(units);
            drop(payload);
        }
    }

    #[test]
    fn coalesce_adjacent_multi_lba_entries() {
        // Two entries: LBAs 0-3 and LBAs 4-7 → should merge into one 8-LBA unit
        let entries = vec![
            make_entry("vol-a", 0, 4, 0, 0xAA),
            make_entry("vol-a", 4, 4, 1, 0xBB),
        ];
        let units = coalesce(&entries, 131072, 32, &|_| CompressionAlgo::None);
        assert_eq!(units.len(), 1);
        assert_eq!(units[0].lba_count, 8);
        let raw = units[0].materialize_raw_data();
        // First 4 LBAs filled with 0xAA, next 4 with 0xBB
        assert_eq!(raw[0], 0xAA);
        assert_eq!(raw[4 * BLOCK_SIZE as usize], 0xBB);
    }

    #[test]
    fn coalesce_gap_splits() {
        let entries = vec![
            make_entry("vol-a", 0, 2, 0, 0xAA),
            make_entry("vol-a", 5, 2, 1, 0xBB), // gap at LBA 2-4
        ];
        let units = coalesce(&entries, 131072, 32, &|_| CompressionAlgo::None);
        assert_eq!(units.len(), 2);
        assert_eq!(units[0].lba_count, 2);
        assert_eq!(units[1].lba_count, 2);
    }

    #[test]
    fn coalesce_cross_volume_splits() {
        let entries = vec![
            make_entry("vol-a", 0, 2, 0, 0xAA),
            make_entry("vol-b", 2, 2, 1, 0xBB),
        ];
        let units = coalesce(&entries, 131072, 32, &|_| CompressionAlgo::None);
        assert_eq!(units.len(), 2);
    }

    #[test]
    fn coalesce_keeps_generations_of_a_volume_apart() {
        let of_generation = |generation, start, lbas, seq| BufferEntry {
            vol_created_at: generation,
            ..make_entry("vol-a", start, lbas, seq, seq as u8)
        };
        let entries = [
            of_generation(7, 0, 4, 1),
            of_generation(9, 3, 3, 2),
            of_generation(7, 6, 2, 1),
        ];
        let units = coalesce(&entries, 1 << 20, 32, &|_| CompressionAlgo::None);
        let got: Vec<_> =
            units.iter().map(|unit| (unit.vol_created_at, unit.start_lba.0, unit.lba_count)).collect();
        assert_eq!(got, [(7, 0, 3), (9, 3, 3), (7, 6, 2)]);
    }

    #[test]
    fn coalesce_max_lbas_limit() {
        let entries: Vec<_> = (0..10)
            .map(|i| make_entry("vol-a", i, 1, i, 0xAA))
            .collect();
        let units = coalesce(&entries, 131072, 4, &|_| CompressionAlgo::None);
        assert_eq!(units.len(), 3); // 4 + 4 + 2
    }

    #[test]
    fn coalesce_dedup_overwrites() {
        let entries = vec![
            make_entry("vol-a", 0, 1, 0, 0x11), // old
            make_entry("vol-a", 0, 1, 5, 0x22), // new (higher seq)
            make_entry("vol-a", 1, 1, 1, 0x33),
        ];
        let units = coalesce(&entries, 131072, 32, &|_| CompressionAlgo::None);
        assert_eq!(units.len(), 1);
        assert_eq!(units[0].lba_count, 2);
        assert_eq!(units[0].materialize_raw_data()[0], 0x22); // latest data
    }

    #[test]
    fn coalesce_multi_lba_partial_overwrite() {
        // Entry covers LBAs 0-3, then a single-LBA overwrite at LBA 1
        let entries = vec![
            make_entry("vol-a", 0, 4, 0, 0xAA),
            make_entry("vol-a", 1, 1, 5, 0xFF), // overwrite LBA 1
        ];
        let units = coalesce(&entries, 131072, 32, &|_| CompressionAlgo::None);
        assert_eq!(units.len(), 1);
        assert_eq!(units[0].lba_count, 4);
        let raw = units[0].materialize_raw_data();
        // LBA 0: 0xAA, LBA 1: 0xFF (overwritten), LBA 2-3: 0xAA
        assert_eq!(raw[0], 0xAA);
        assert_eq!(raw[BLOCK_SIZE as usize], 0xFF);
        assert_eq!(raw[2 * BLOCK_SIZE as usize], 0xAA);
    }

    #[test]
    fn coalesce_empty() {
        assert!(coalesce(&[], 131072, 32, &|_| CompressionAlgo::None).is_empty());
    }
}
