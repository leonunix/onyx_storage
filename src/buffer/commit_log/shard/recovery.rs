use super::*;
use std::collections::BTreeMap;

/// Startup-scan chunk size. Recovery reads the commit-log ring in 16 MiB
/// windows and parses entries from memory. Chosen so that typical shards
/// finish in a handful of sequential pread() calls instead of one per 4 KiB
/// slot (MAX_ENTRY_SIZE is 2 MiB, leaving ≥ 14 MiB of new data per window).
const SCAN_CHUNK_BYTES: usize = 16 * 1024 * 1024;

/// How far recovery looks for the next entry that a crash left behind. More than one
/// shard can have on its way to the disk at once.
const LEFT_BEHIND_REACH: u64 = 64 * 1024 * 1024;

/// Sliding read-ahead buffer for recovery scans. Holds one aligned window
/// from the commit-log device; refills when the caller's offset leaves the
/// window or when fewer than MAX_ENTRY_SIZE bytes remain ahead of the
/// cursor (so the next entry is always fully buffered unless we have truly
/// hit the end of the ring).
struct ChunkReader<'a> {
    device: &'a dyn BlockBackend,
    buf: AlignedBuf,
    buf_disk_start: u64,
    buf_valid_bytes: usize,
    capacity_bytes: u64,
}

impl<'a> ChunkReader<'a> {
    fn new(device: &'a dyn BlockBackend, capacity_bytes: u64) -> OnyxResult<Self> {
        let block = BLOCK_SIZE as usize;
        let cap_usize = usize::try_from(capacity_bytes).unwrap_or(usize::MAX);
        let mut chunk = SCAN_CHUNK_BYTES.min(cap_usize);
        chunk &= !(block - 1);
        if chunk < block {
            chunk = block;
        }
        let buf = AlignedBuf::new(chunk, false)?;
        Ok(Self {
            device,
            buf,
            buf_disk_start: 0,
            buf_valid_bytes: 0,
            capacity_bytes,
        })
    }

    /// Return a slice starting at `disk_offset` with as many valid bytes as
    /// are currently buffered (at least one full entry unless we have
    /// reached `capacity_bytes`).
    fn slice_at(&mut self, disk_offset: u64) -> OnyxResult<&[u8]> {
        debug_assert!(disk_offset.is_multiple_of(BLOCK_SIZE as u64));
        debug_assert!(disk_offset < self.capacity_bytes);

        let buf_end = self.buf_disk_start + self.buf_valid_bytes as u64;
        let in_window =
            self.buf_valid_bytes > 0 && disk_offset >= self.buf_disk_start && disk_offset < buf_end;
        let need_refill = if !in_window {
            true
        } else {
            let tail = buf_end - disk_offset;
            tail < MAX_ENTRY_SIZE as u64 && buf_end < self.capacity_bytes
        };

        if need_refill {
            self.load(disk_offset)?;
        }
        let local = (disk_offset - self.buf_disk_start) as usize;
        Ok(&self.buf.as_slice()[local..self.buf_valid_bytes])
    }

    fn load(&mut self, disk_offset: u64) -> OnyxResult<()> {
        debug_assert!(disk_offset.is_multiple_of(BLOCK_SIZE as u64));
        let remaining = self.capacity_bytes.saturating_sub(disk_offset);
        let cap = self.buf.len();
        let mut want = usize::try_from(remaining).unwrap_or(usize::MAX).min(cap);
        want &= !(BLOCK_SIZE as usize - 1);
        if want == 0 {
            self.buf_disk_start = disk_offset;
            self.buf_valid_bytes = 0;
            return Ok(());
        }
        self.device
            .read_at(&mut self.buf.as_mut_slice()[..want], disk_offset)?;
        self.buf_disk_start = disk_offset;
        self.buf_valid_bytes = want;
        Ok(())
    }
}

/// An entry that recovery found on the device.
struct ScannedRecord {
    seq: u64,
    disk_offset: u64,
    slot_count: u32,
    /// `None` = it was marked as flushed.
    pending: Option<Arc<PendingEntry>>,
}

impl ScannedRecord {
    fn new(disk_offset: u64, entry: BufferEntry, slot_count: u32) -> Self {
        Self {
            seq: entry.seq,
            disk_offset,
            slot_count,
            pending: (!entry.flushed).then(|| {
                Arc::new(PendingEntry {
                    seq: entry.seq,
                    vol_id: entry.vol_id,
                    start_lba: entry.start_lba,
                    lba_count: entry.lba_count,
                    payload_crc32: entry.payload_crc32,
                    vol_created_at: entry.vol_created_at,
                    relocation_source: None,
                    payload: None, // lazy: hydrated from disk on demand
                    disk_offset,
                    disk_len: BufferShard::slot_bytes(slot_count) as u32,
                    enqueued_at: Instant::now(),
                    durability_advanced_at_ns: AtomicU64::new(0),
                    superseded_ranges: Vec::new(),
                })
            }),
        }
    }
}

impl BufferShard {
    /// Parse a single entry from an already-buffered slice beginning at
    /// `disk_offset`. Returns `None` when there is no valid entry at the
    /// current offset (bad magic, bad length, or end-of-capacity).
    ///
    /// Callers must ensure `buf` contains at least `MAX_ENTRY_SIZE` bytes or
    /// all remaining bytes up to `capacity_bytes`. `ChunkReader::slice_at`
    /// guarantees this.
    pub(super) fn scan_entry_buf(
        buf: &[u8],
        disk_offset: u64,
        capacity_bytes: u64,
    ) -> Option<(BufferEntry, u32)> {
        if disk_offset + Self::slot_size() > capacity_bytes {
            return None;
        }
        if buf.len() < BLOCK_SIZE as usize {
            return None;
        }
        let total_len = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        let magic = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        if total_len < MIN_ENTRY_SIZE || total_len > MAX_ENTRY_SIZE || magic != BUFFER_ENTRY_MAGIC {
            return None;
        }
        let slot_count = round_up(total_len as usize, BLOCK_SIZE as usize) as u32 / BLOCK_SIZE;
        let slot_bytes = Self::slot_bytes(slot_count) as usize;
        if disk_offset + slot_bytes as u64 > capacity_bytes {
            return None;
        }
        if buf.len() < slot_bytes {
            return None;
        }
        BufferEntry::from_bytes(&buf[..slot_bytes]).map(|entry| (entry, slot_count))
    }

    /// Recovery without a checkpoint: every entry on the device.
    pub(in crate::buffer::commit_log) fn rebuild_indices(
        device: &dyn BlockBackend,
        capacity_bytes: u64,
        lba_index: &DashMap<LbaKey, Arc<PendingEntry>, FastHasher>,
        latest_lba_seq: &DashMap<LbaKey, (u64, u64), FastHasher>,
        pending_lba_buckets: &DashMap<PendingBucketKey, AtomicU32, FastHasher>,
        pending_entries: &DashMap<u64, Arc<PendingEntry>, FastHasher>,
        pending_count: &AtomicU64,
    ) -> OnyxResult<ScanResult> {
        let mut max_seq = 0u64;
        let mut scanned = Vec::new();
        let mut reader = ChunkReader::new(device, capacity_bytes)?;
        let end = Self::total_slots(capacity_bytes) * Self::slot_size();
        let mut offset = 0;
        while offset < end {
            let window = reader.slice_at(offset)?;
            match Self::scan_entry_buf(window, offset, capacity_bytes) {
                Some((entry, slot_count)) => {
                    max_seq = max_seq.max(entry.seq);
                    scanned.push(ScannedRecord::new(offset, entry, slot_count));
                    offset += Self::slot_bytes(slot_count);
                }
                None => offset += Self::slot_size(),
            }
        }
        Ok(Self::index_scanned(
            scanned,
            max_seq,
            0,
            capacity_bytes,
            lba_index,
            latest_lba_seq,
            pending_lba_buckets,
            pending_entries,
            pending_count,
        ))
    }

    /// Guided recovery: scan only the occupied region [checkpoint.tail, checkpoint.head)
    /// plus a forward margin to catch entries written after the last checkpoint persist.
    /// Falls back to full scan if no entries are found in the guided region.

    pub(in crate::buffer::commit_log) fn rebuild_indices_guided(
        device: &dyn BlockBackend,
        capacity_bytes: u64,
        checkpoint: &ShardCheckpoint,
        lba_index: &DashMap<LbaKey, Arc<PendingEntry>, FastHasher>,
        latest_lba_seq: &DashMap<LbaKey, (u64, u64), FastHasher>,
        pending_lba_buckets: &DashMap<PendingBucketKey, AtomicU32, FastHasher>,
        pending_entries: &DashMap<u64, Arc<PendingEntry>, FastHasher>,
        pending_count: &AtomicU64,
    ) -> OnyxResult<ScanResult> {
        // Validate checkpoint offsets are within bounds and block-aligned.
        let slot_sz = Self::slot_size();
        if checkpoint.tail_offset % slot_sz != 0
            || checkpoint.head_offset % slot_sz != 0
            || checkpoint.tail_offset >= capacity_bytes
            || checkpoint.head_offset >= capacity_bytes
        {
            tracing::warn!("shard checkpoint offsets invalid, falling back to full scan");
            return Self::rebuild_indices(
                device,
                capacity_bytes,
                lba_index,
                latest_lba_seq,
                pending_lba_buckets,
                pending_entries,
                pending_count,
            );
        }

        // A freshly initialized v3 checkpoint is authoritative for an empty
        // shard. Do not scan stale bytes left behind by a prior Onyx format or
        // reinitialization and accidentally resurrect them as new writes.
        if checkpoint.is_fresh_empty() {
            return Ok(ScanResult {
                max_seq: 0,
                used_bytes: 0,
                head_offset: 0,
                tail_offset: 0,
                log_order: VecDeque::new(),
                flushed_seqs: HashSet::new(),
                left_behind: Vec::new(),
            });
        }

        let mut scanned: Vec<ScannedRecord> = Vec::new();
        let mut max_seq = 0u64;
        let mut seen_offsets = HashSet::new();

        // Phase 1: scan [tail, head) (the occupied region of the checkpoint).
        // Phase 2: scan forward from checkpoint.head, but only while entries are
        // physically contiguous. Once we hit the first gap, later "valid-looking"
        // bytes are stale reclaimed history and must not be recovered.
        let mut occupied_ranges: Vec<(u64, u64)> = Vec::new();
        if checkpoint.used_bytes == 0 {
            // Checkpoint says empty. A head/tail mismatch here is stale pointer
            // drift from prior wrap/reclaim history, not a live occupied range.
            // Only do the contiguous forward scan below to catch post-checkpoint
            // appends.
            if checkpoint.head_offset != checkpoint.tail_offset {
                tracing::warn!(
                    head = checkpoint.head_offset,
                    tail = checkpoint.tail_offset,
                    "empty shard checkpoint has mismatched offsets; ignoring stale occupied range"
                );
            }
        } else if checkpoint.head_offset > checkpoint.tail_offset {
            // No wrap in occupied region: [tail, head)
            occupied_ranges.push((checkpoint.tail_offset, checkpoint.head_offset));
        } else {
            // Wrap-around: [tail, capacity) + [0, head). Both offsets are the same
            // when the ring is exactly full.
            occupied_ranges.push((checkpoint.tail_offset, capacity_bytes));
            occupied_ranges.push((0, checkpoint.head_offset));
        }

        // Here we can tolerate gaps and continue scanning slot-by-slot because
        // corruption should not hide later still-live entries inside the known
        // used range. What an earlier lap left there is older than
        // checkpoint.tail_seq. What is newer than checkpoint.head_seq was written
        // since, at the start of the region where space had become free, and is found
        // below.
        // Checkpoints before 2026-12-26 do not have the two seqs. What is older than
        // an entry before it is from an earlier lap there. Their max_seq is that of
        // the entries written by then, so that newer ones may belong to either kind.
        let mut reader = ChunkReader::new(device, capacity_bytes)?;
        let mut oldest_allowed = checkpoint.tail_seq;
        let (last_counted, newest_allowed) = match checkpoint.head_seq {
            0 => (checkpoint.max_seq, u64::MAX),
            head_seq => (head_seq, head_seq),
        };
        let mut written_since = Vec::new();
        for (range_start, range_end) in &occupied_ranges {
            let mut offset = *range_start;
            while offset < *range_end {
                let window = reader.slice_at(offset)?;
                let Some((entry, slot_count)) =
                    Self::scan_entry_buf(window, offset, capacity_bytes)
                else {
                    offset += slot_sz;
                    continue;
                };
                max_seq = max_seq.max(entry.seq);
                if (oldest_allowed..=newest_allowed).contains(&entry.seq) {
                    if checkpoint.head_seq == 0 && entry.seq <= checkpoint.max_seq {
                        oldest_allowed = entry.seq;
                    }
                    seen_offsets.insert(offset);
                    scanned.push(ScannedRecord::new(offset, entry, slot_count));
                } else if entry.seq > newest_allowed {
                    written_since.push(offset);
                }
                offset += Self::slot_bytes(slot_count);
            }
        }

        // Scan forward from the checkpoint head to catch entries appended after
        // the last checkpoint write. These entries must be contiguous from the
        // old head and must keep increasing in seq beyond those counted there.
        //
        // A fixed forward-scan window is not safe here: a single committed
        // batch can easily exceed 1024 slots under heavy load, and truncating
        // recovery there loses still-live entries while rebuilding a too-small
        // ring that later reuses live buffer space.
        let mut forward_offset = checkpoint.head_offset;
        let mut forward_scanned_bytes = 0u64;
        let mut last_forward_seq = last_counted;
        let mut forward_wrapped = false;
        let mut skipped_from = None;
        while forward_scanned_bytes < capacity_bytes {
            let window = reader.slice_at(forward_offset)?;
            let next_entry = Self::scan_entry_buf(window, forward_offset, capacity_bytes)
                .filter(|(entry, _)| entry.seq > last_forward_seq);
            match next_entry {
                Some((entry, slot_count)) => {
                    if let Some(gap) = skipped_from.take() {
                        // The ring goes on at offset zero only if an entry does not
                        // fit into the gap. If this one does, the one before it was
                        // lost, and nothing behind that was acknowledged.
                        if Self::slot_bytes(slot_count) <= capacity_bytes - gap {
                            break;
                        }
                        // What the checkpoint still counts in the gap had been freed
                        // by then, and entries newer than it may be overwritten.
                        scanned.retain(|record| record.disk_offset < gap);
                    }
                    last_forward_seq = entry.seq;
                    max_seq = max_seq.max(entry.seq);
                    if seen_offsets.insert(forward_offset) {
                        scanned.push(ScannedRecord::new(forward_offset, entry, slot_count));
                    }
                    let step = Self::slot_bytes(slot_count);
                    let next = (forward_offset + step) % capacity_bytes;
                    if next < forward_offset {
                        if forward_wrapped {
                            break;
                        }
                        forward_wrapped = true;
                    }
                    forward_offset = next;
                    forward_scanned_bytes = forward_scanned_bytes.saturating_add(step);
                }
                None if !forward_wrapped && forward_offset != 0 => {
                    // A ring allocation that does not fit at the physical end
                    // leaves an intentional gap and resumes at offset zero. The
                    // gap may hold an intact entry of an earlier lap. A
                    // previous A/B generation can be one durability epoch stale,
                    // so cross that one end-gap and continue only if seq remains
                    // strictly above those of the checkpoint. More than one wrap is
                    // impossible for one unacknowledged epoch: its entries cannot
                    // be reclaimed before this durability barrier completes.
                    forward_scanned_bytes = forward_scanned_bytes
                        .saturating_add(capacity_bytes.saturating_sub(forward_offset));
                    skipped_from = Some(forward_offset);
                    forward_offset = 0;
                    forward_wrapped = true;
                }
                None => break,
            }
        }

        let recovered: BTreeMap<u64, u64> = scanned
            .iter()
            .map(|record| (record.disk_offset, Self::slot_bytes(record.slot_count)))
            .collect();
        let mut scan = Self::index_scanned(
            scanned,
            max_seq,
            checkpoint.head_offset,
            capacity_bytes,
            lba_index,
            latest_lba_seq,
            pending_lba_buckets,
            pending_entries,
            pending_count,
        );

        // Entries behind the first hole. (Inside of a recovered entry it is data.)
        written_since.retain(|offset| {
            recovered.range(..=offset).next_back().is_none_or(|(start, len)| start + len <= *offset)
        });
        scan.left_behind = written_since;
        let free = capacity_bytes - scan.used_bytes;
        let mut offset = scan.head_offset;
        let mut walked = 0;
        let mut give_up_at = LEFT_BEHIND_REACH;
        while walked < free.min(give_up_at) {
            let window = reader.slice_at(offset)?;
            let found = Self::scan_entry_buf(window, offset, capacity_bytes);
            if found.is_some_and(|(entry, _)| entry.seq > last_forward_seq) {
                scan.left_behind.push(offset);
                give_up_at = walked + LEFT_BEHIND_REACH;
            }
            offset = (offset + slot_sz) % capacity_bytes;
            walked += slot_sz;
        }
        Ok(scan)
    }

    /// Entries that recovery leaves out for good, because one before them did not reach
    /// the disk, were never acknowledged. They have to go: once the ring has moved on
    /// they could not be told from those that belong there, and what was read as the
    /// old data would turn into the new.
    pub(in crate::buffer::commit_log) fn erase_left_behind(
        device: &dyn BlockBackend,
        left_behind: &[u64],
    ) -> OnyxResult<()> {
        if left_behind.is_empty() {
            return Ok(());
        }
        let zeros = AlignedBuf::new_zeroed(BLOCK_SIZE as usize, false)?;
        for offset in left_behind {
            device.write_at(&zeros.as_slice()[..BLOCK_SIZE as usize], *offset)?;
        }
        device.flush()
    }

    /// Fills the indices with the unflushed entries and lays out the ring.
    /// `empty_head` is where the ring goes on if no entry was found.
    fn index_scanned(
        mut scanned: Vec<ScannedRecord>,
        max_seq: u64,
        empty_head: u64,
        capacity_bytes: u64,
        lba_index: &DashMap<LbaKey, Arc<PendingEntry>, FastHasher>,
        latest_lba_seq: &DashMap<LbaKey, (u64, u64), FastHasher>,
        pending_lba_buckets: &DashMap<PendingBucketKey, AtomicU32, FastHasher>,
        pending_entries: &DashMap<u64, Arc<PendingEntry>, FastHasher>,
        pending_count: &AtomicU64,
    ) -> ScanResult {
        scanned.sort_by_key(|record| record.seq);

        for record in &scanned {
            let Some(pending) = record.pending.as_ref() else {
                continue;
            };
            let vid: Arc<str> = Arc::from(pending.vol_id.as_str());
            if pending_entries
                .insert(pending.seq, pending.clone())
                .is_none()
            {
                pending_count.fetch_add(1, Ordering::Relaxed);
            }
            Self::add_pending_buckets(
                pending_lba_buckets,
                &vid,
                pending.start_lba,
                pending.lba_count,
            );
            for i in 0..pending.lba_count {
                let key = LbaKey {
                    vol_id: vid.clone(),
                    lba: Lba(pending.start_lba.0 + i as u64),
                };
                lba_index.insert(key.clone(), pending.clone());
                latest_lba_seq.insert(key, (pending.seq, pending.vol_created_at));
            }
        }

        // The ring goes on behind the newest entry. Going around from there, the
        // first unflushed entry is the tail, and everything from it to the head is
        // in use, with whatever lies between the entries. The order is the one of
        // the ring and not of the seqs, so that space is freed in one piece from
        // the tail even if an entry is not where its seq belongs.
        let head_offset = scanned.last().map_or(empty_head, |last| {
            (last.disk_offset + Self::slot_bytes(last.slot_count)) % capacity_bytes
        });
        let behind_head =
            |offset: u64| (offset + capacity_bytes - head_offset) % capacity_bytes;
        scanned.sort_by_key(|record| behind_head(record.disk_offset));

        let first_unreclaimed = scanned
            .iter()
            .position(|record| record.pending.is_some())
            .unwrap_or(scanned.len());
        let mut log_order = VecDeque::new();
        let mut flushed_seqs = HashSet::new();
        for record in &scanned[first_unreclaimed..] {
            log_order.push_back(LogRecord {
                seq: record.seq,
                disk_offset: record.disk_offset,
                slot_count: record.slot_count,
            });
            if record.pending.is_none() {
                flushed_seqs.insert(record.seq);
            }
        }
        let (tail_offset, used_bytes) = log_order.front().map_or((head_offset, 0), |first| {
            (first.disk_offset, capacity_bytes - behind_head(first.disk_offset))
        });

        ScanResult {
            max_seq,
            used_bytes,
            head_offset,
            tail_offset,
            log_order,
            flushed_seqs,
            left_behind: Vec::new(),
        }
    }
}
