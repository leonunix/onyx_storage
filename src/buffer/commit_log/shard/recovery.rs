use super::*;

/// Startup-scan chunk size. Recovery reads the commit-log ring in 16 MiB
/// windows and parses entries from memory. Chosen so that typical shards
/// finish in a handful of sequential pread() calls instead of one per 4 KiB
/// slot (MAX_ENTRY_SIZE is 2 MiB, leaving ≥ 14 MiB of new data per window).
const SCAN_CHUNK_BYTES: usize = 16 * 1024 * 1024;

/// How far recovery looks for the next entry behind a hole. More than one shard can have
/// on its way to the disk at once.
const SCAN_REACH: u64 = 64 * 1024 * 1024;

/// Sliding read-ahead buffer for recovery scans. Holds one aligned window
/// from the commit-log device; refills when the caller's offset leaves the
/// window or when fewer than MAX_ENTRY_SIZE bytes remain ahead of the
/// cursor (so the next entry is always fully buffered unless we have truly
/// hit the end of the ring).
struct ChunkReader<'a> {
    device: &'a dyn BlockBackend,
    /// See [`read_from_copy`]. `None` reads the device as everybody does, and fails if that
    /// fails.
    copy: Option<usize>,
    buf: AlignedBuf,
    buf_disk_start: u64,
    buf_valid_bytes: usize,
    /// Blocks of the window that this copy could not read.
    unreadable: Vec<u64>,
    capacity_bytes: u64,
}

impl<'a> ChunkReader<'a> {
    fn new(
        device: &'a dyn BlockBackend,
        copy: Option<usize>,
        capacity_bytes: u64,
    ) -> OnyxResult<Self> {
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
            copy,
            buf,
            buf_disk_start: 0,
            buf_valid_bytes: 0,
            unreadable: Vec::new(),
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
        self.buf_disk_start = disk_offset;
        self.buf_valid_bytes = 0;
        self.unreadable.clear();
        let buf = &mut self.buf.as_mut_slice()[..want];
        match self.copy {
            None if want > 0 => self.device.read_at(buf, disk_offset)?,
            Some(copy) if want > 0 => {
                read_from_copy(self.device, copy, buf, disk_offset, &mut self.unreadable)?;
            }
            _ => {}
        }
        self.buf_valid_bytes = want;
        Ok(())
    }
}

/// Reads one copy. A block that it cannot read comes from another one, or is zero if none
/// can read it; `unreadable` gets its offset in either case. An error of the caller, or a
/// block that is on no disk at all, is an error.
pub(super) fn read_from_copy(
    device: &dyn BlockBackend,
    copy: usize,
    buf: &mut [u8],
    offset: u64,
    unreadable: &mut Vec<u64>,
) -> OnyxResult<()> {
    let is_device_fault = |error: &OnyxError| match error {
        OnyxError::Chunklet(error) => error.is_device_fault(),
        _ => true,
    };
    let Err(error) = device.read_copy(copy, buf, offset) else { return Ok(()) };
    if !is_device_fault(&error) {
        return Err(error);
    }
    if buf.len() > BLOCK_SIZE as usize {
        let half = (buf.len() / 2) & !(BLOCK_SIZE as usize - 1);
        let (first, second) = buf.split_at_mut(half);
        read_from_copy(device, copy, first, offset, unreadable)?;
        return read_from_copy(device, copy, second, offset + half as u64, unreadable);
    }
    unreadable.push(offset);
    let mut others = (0..device.copies()).filter(|other| *other != copy);
    if others.any(|other| device.read_copy(other, buf, offset).is_ok()) {
        tracing::warn!(copy, offset, %error, "a copy of the log has an unreadable block");
    } else {
        tracing::error!(offset, %error, "no copy of the log can read this block");
        buf.fill(0);
    }
    Ok(())
}

/// An entry that recovery found on the device.
struct ScannedRecord {
    seq: u64,
    disk_offset: u64,
    slot_count: u32,
    /// `None` = it was marked as flushed.
    pending: Option<Arc<PendingEntry>>,
    link: Option<EntryLink>,
    /// It should have a link and does not. So it may be user data that looks like an entry,
    /// unless another entry names it.
    unproven: bool,
    /// Only the header is as it was written.
    damaged: bool,
    /// See [`Rewrite::source`].
    source: Option<usize>,
    /// Not every copy has it as it was written.
    restored: bool,
}

impl ScannedRecord {
    /// The entry that starts with `buf`, if there is one and its seq is `wanted`.
    fn parse(
        buf: &[u8],
        disk_offset: u64,
        capacity_bytes: u64,
        keyed: LinkedFrom,
        wanted: &dyn Fn(u64) -> bool,
    ) -> Option<Self> {
        if !wanted(BufferEntry::claimed_seq(buf)?) {
            return None;
        }
        let whole = BufferShard::scan_entry_buf(buf, disk_offset, capacity_bytes);
        let damaged = whole.is_none();
        let (entry, slot_count) = match whole {
            Some(found) => found,
            None => {
                let (entry, len) = BufferEntry::from_intact_header(buf)?;
                if disk_offset + u64::from(len) > capacity_bytes || buf.len() < len as usize {
                    return None;
                }
                (entry, len / BLOCK_SIZE)
            }
        };
        let slot = &buf[..BufferShard::slot_bytes(slot_count) as usize];
        let linked = keyed.key != 0 && entry.seq >= keyed.seq;
        let link =
            linked.then(|| EntryLink::read(keyed.key, entry.seq, disk_offset, slot)).flatten();
        Some(Self {
            seq: entry.seq,
            disk_offset,
            slot_count,
            unproven: linked && link.is_none(),
            link,
            damaged,
            source: None,
            restored: false,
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
        })
    }

    fn slot_bytes(&self) -> u64 {
        BufferShard::slot_bytes(self.slot_count)
    }

    /// It cannot be user data in a log with links. In one without, that is all there is.
    fn is_certain(&self) -> bool {
        self.link.is_some() || (!self.unproven && !self.damaged)
    }

    /// Whether to rather believe in this one than in what another copy has there.
    fn is_better_than(&self, other: &Self) -> bool {
        let rank = |record: &Self| (!record.unproven, record.seq, !record.damaged);
        rank(self) > rank(other)
    }
}

/// The log as recovery reads it: as one device, and each copy where the device keeps
/// several. A mirror returns what one copy has, whether it is right or not.
struct LogReader<'a> {
    capacity_bytes: u64,
    linked: LinkedFrom,
    device: ChunkReader<'a>,
    copies: Vec<ChunkReader<'a>>,
}

impl<'a> LogReader<'a> {
    fn new(
        device: &'a dyn BlockBackend,
        capacity_bytes: u64,
        linked: LinkedFrom,
    ) -> OnyxResult<Self> {
        let copies = match device.copies() {
            0 | 1 => 0..0,
            copies => 0..copies,
        };
        Ok(Self {
            capacity_bytes,
            linked,
            device: ChunkReader::new(device, None, capacity_bytes)?,
            copies: copies
                .map(|copy| ChunkReader::new(device, Some(copy), capacity_bytes))
                .collect::<OnyxResult<_>>()?,
        })
    }

    /// The entry at `disk_offset` whose seq is `wanted`. What the device returns is only
    /// believed if it is intact: it may be put together from several copies, differently each
    /// time.
    fn find(
        &mut self,
        disk_offset: u64,
        wanted: impl Fn(u64) -> bool,
    ) -> OnyxResult<Option<ScannedRecord>> {
        let window = self.device.slice_at(disk_offset)?;
        let found =
            ScannedRecord::parse(window, disk_offset, self.capacity_bytes, self.linked, &wanted);
        let intact = found.as_ref().is_some_and(|record| !record.damaged && !record.unproven);
        if intact || self.copies.is_empty() {
            return Ok(found);
        }
        self.find_newest(disk_offset, wanted)
    }

    /// The newest entry at `disk_offset` whose seq is `wanted`, from the copy that has the
    /// most of it. The copies do not have the same one while a write is on its way.
    fn find_newest(
        &mut self,
        disk_offset: u64,
        wanted: impl Fn(u64) -> bool,
    ) -> OnyxResult<Option<ScannedRecord>> {
        let (capacity_bytes, linked) = (self.capacity_bytes, self.linked);
        let readers = match self.copies.is_empty() {
            true => std::slice::from_mut(&mut self.device),
            false => &mut self.copies[..],
        };
        let looked_at = readers.len();
        let mut best: Option<ScannedRecord> = None;
        // The copies that have it as it was written.
        let mut intact = 0;
        for reader in readers {
            let window = reader.slice_at(disk_offset)?;
            let found = ScannedRecord::parse(window, disk_offset, capacity_bytes, linked, &wanted);
            let Some(record) = found else { continue };
            let blocks = disk_offset..disk_offset + record.slot_bytes();
            let all_read = !reader.unreadable.iter().any(|block| blocks.contains(block));
            let good = usize::from(!record.damaged && all_read);
            match &best {
                Some(best) if !record.is_better_than(best) => {
                    let same = (record.seq, record.unproven) == (best.seq, best.unproven);
                    intact += good * usize::from(same);
                }
                _ => {
                    intact = good;
                    best = Some(ScannedRecord { source: reader.copy, ..record });
                }
            }
        }
        Ok(best.map(|best| ScannedRecord {
            restored: intact < looked_at,
            ..best
        }))
    }
}

/// What [`BufferShard::walk`] found.
#[derive(Default)]
struct Appended {
    records: Vec<ScannedRecord>,
    /// Up to the end of the last one, from the head of the checkpoint.
    reached: u64,
    erase: Vec<u64>,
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
        let mut log = LogReader::new(device, capacity_bytes, LinkedFrom::default())?;
        let end = Self::total_slots(capacity_bytes) * Self::slot_size();
        let mut offset = 0;
        while offset < end {
            match log.find(offset, |_| true)?.filter(|record| !record.damaged) {
                Some(record) => {
                    max_seq = max_seq.max(record.seq);
                    offset += record.slot_bytes();
                    scanned.push(record);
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
    /// plus what was written behind it after the last checkpoint persist.
    ///
    /// An entry may be missing for two reasons. It never got to the disk, and then nobody
    /// was told that it did: its shard acknowledges in the order of the ring. Or it did, and
    /// all copies of it are damaged now. The other entries tell which it was (see
    /// [`EntryLink`]), and only the second one is reported ([`LogDamage`]). It costs none of
    /// those behind it: they are recovered in both cases.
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
            return Ok(ScanResult::empty());
        }

        let mut occupied_ranges: Vec<(u64, u64)> = Vec::new();
        if checkpoint.used_bytes == 0 {
            // Checkpoint says empty. A head/tail mismatch here is stale pointer
            // drift from prior wrap/reclaim history, not a live occupied range.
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

        // What an earlier lap left in the region is older than checkpoint.tail_seq. What is
        // newer than checkpoint.head_seq was written since, at the start of the region where
        // space had become free, and is found below.
        // Checkpoints before 2026-12-26 do not have the two seqs. What is older than
        // an entry before it is from an earlier lap there. Their max_seq is that of
        // the entries written by then, so that newer ones may belong to either kind.
        let mut log = LogReader::new(device, capacity_bytes, checkpoint.linked)?;
        let behind_head =
            |offset: u64| (offset + capacity_bytes - checkpoint.head_offset) % capacity_bytes;
        let mut oldest_allowed = checkpoint.tail_seq;
        let (last_counted, newest_allowed) = match checkpoint.head_seq {
            0 => (checkpoint.max_seq, u64::MAX),
            head_seq => (head_seq, head_seq),
        };
        let mut scanned: Vec<ScannedRecord> = Vec::new();
        let mut reach = SCAN_REACH;
        for (range_start, range_end) in &occupied_ranges {
            let mut offset = *range_start;
            while offset < *range_end {
                let mut found = log.find(offset, |seq| seq >= oldest_allowed)?;
                // This one was on its way when the checkpoint was written, and may not have
                // got to every copy. The device puts together what the copies have; to be
                // written again, there has to be one that has all of it.
                if found.as_ref().is_some_and(|record| record.seq > checkpoint.acknowledged_seq) {
                    found = log.find_newest(offset, |seq| seq >= oldest_allowed)?;
                }
                let Some(record) = found else {
                    offset += slot_sz;
                    continue;
                };
                if checkpoint.head_seq == 0 && record.seq <= checkpoint.max_seq {
                    oldest_allowed = record.seq;
                }
                let next = match record.damaged || record.unproven {
                    true => offset + slot_sz,
                    false => offset + record.slot_bytes(),
                };
                if record.seq <= newest_allowed {
                    scanned.push(record);
                } else {
                    reach = reach.max(behind_head(offset) + slot_sz);
                }
                offset = next;
            }
        }

        let appended = match checkpoint.linked.key {
            0 => Self::walk_without_links(&mut log, checkpoint, last_counted, reach, &scanned)?,
            _ => Self::walk(&mut log, checkpoint, last_counted, reach)?,
        };
        let mut erase = appended.erase;
        // Space is only written to after it was freed: whatever the checkpoint still counts in
        // front of the last entry appended since is obsolete, although it may be intact.
        scanned.retain(|record| behind_head(record.disk_offset) >= appended.reached);
        scanned.extend(appended.records);
        let certain = scanned.iter().filter(|record| record.is_certain());
        let max_seq = certain.map(|record| record.seq).fold(last_counted, u64::max);
        Self::drop_overwritten(&mut scanned);
        // A disk may have written one to another place as well.
        scanned.sort_by_key(|record| (record.seq, record.unproven, record.damaged));
        scanned.dedup_by_key(|record| record.seq);

        let links = || scanned.iter().filter_map(|record| record.link);
        let acknowledged =
            links().map(|link| link.acknowledged).fold(checkpoint.acknowledged_seq, u64::max);
        // That these existed is certain, and up to `acknowledged` they were on the disk.
        let mut named: HashSet<u64> =
            links().flat_map(|link| [link.previous, link.acknowledged]).collect();
        named.insert(checkpoint.acknowledged_seq);
        named.retain(|seq| (1..=acknowledged).contains(seq));

        let mut damage = LogDamage::default();
        scanned.retain(|record| {
            let keep = match (record.unproven, record.damaged) {
                (true, _) => named.contains(&record.seq),
                // Those without a link were all there when the first one got one.
                (false, true) => {
                    record.seq <= acknowledged || record.seq < checkpoint.linked.seq
                }
                (false, false) => true,
            };
            if keep && record.unproven {
                damage.lost.push(record.seq);
            }
            if keep && record.damaged {
                damage.damaged.push(record.seq);
            } else if keep && record.restored && record.seq <= acknowledged {
                damage.restored.insert(record.seq);
            } else if !keep {
                // It never got to the disk as a whole. From the next checkpoint on it would
                // look like one that did, all the more so where one copy has its start and
                // another one its end.
                erase.push(record.disk_offset);
            }
            keep
        });
        // Inside of an entry it is user data.
        let kept: BTreeMap<u64, u64> =
            scanned.iter().map(|record| (record.disk_offset, record.slot_bytes())).collect();
        erase.retain(|offset| {
            kept.range(..=offset).next_back().is_none_or(|(start, len)| start + len <= *offset)
        });
        let present: HashSet<u64> = scanned.iter().map(|record| record.seq).collect();
        damage.lost.extend(named.into_iter().filter(|seq| !present.contains(seq)));
        damage.lost.sort_unstable();
        erase.sort_unstable();

        // From here on all of them count as acknowledged. So each copy has to have them, and
        // they must not name one that never was: it would look like a lost one next time.
        let mut rewrite = Vec::new();
        let mut previous = 0;
        for record in &scanned {
            let unsettled = record.seq > acknowledged && record.link.is_some();
            if !record.damaged && (unsettled || record.restored) {
                rewrite.push(Rewrite {
                    disk_offset: record.disk_offset,
                    disk_len: record.slot_bytes() as u32,
                    seq: record.seq,
                    source: record.source,
                    link: record.link.map(|link| match unsettled {
                        true => EntryLink { previous, ..link },
                        false => link,
                    }),
                });
            }
            previous = record.seq;
        }

        let scan = Self::index_scanned(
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
        Ok(ScanResult { rewrite, erase, damage, ..scan })
    }

    /// What was appended behind the head of the checkpoint, on whichever lap. Not every one
    /// of the last entries before a crash gets to the disk, or not to every copy, so that
    /// there are holes between the ones that did, with older entries in them. The links tell
    /// all of these from user data.
    fn walk(
        log: &mut LogReader,
        checkpoint: &ShardCheckpoint,
        last_counted: u64,
        mut reach: u64,
    ) -> OnyxResult<Appended> {
        let mut found = Appended::default();
        let mut walked = 0;
        while walked < log.capacity_bytes.min(reach) {
            let offset = (checkpoint.head_offset + walked) % log.capacity_bytes;
            let mut step = Self::slot_size();
            if let Some(record) = log.find_newest(offset, |seq| seq > last_counted)? {
                if !record.unproven {
                    found.reached = found.reached.max(walked + record.slot_bytes());
                    reach = reach.max(found.reached + SCAN_REACH);
                    // Unless every copy has it, one of them may have what the next lap put
                    // over parts of it.
                    if !record.restored {
                        step = record.slot_bytes();
                    }
                }
                found.records.push(record);
            }
            walked += step;
        }
        Ok(found)
    }

    /// The same in a log of an older version. Nothing there tells an entry from user data,
    /// so that everything behind the first hole is erased: it would look like the
    /// continuation of what is written into the hole.
    fn walk_without_links(
        log: &mut LogReader,
        checkpoint: &ShardCheckpoint,
        last_counted: u64,
        mut reach: u64,
        region: &[ScannedRecord],
    ) -> OnyxResult<Appended> {
        let known: HashSet<u64> = match checkpoint.head_seq {
            0 => region.iter().map(|record| record.disk_offset).collect(),
            _ => HashSet::new(),
        };
        let mut found = Appended::default();
        let mut last_seq = last_counted;
        let mut walked = 0;
        while walked < log.capacity_bytes.min(reach) {
            let offset = (checkpoint.head_offset + walked) % log.capacity_bytes;
            if known.contains(&offset) {
                break;
            }
            let Some(record) = log.find_newest(offset, |seq| seq > last_seq)? else {
                walked += Self::slot_size();
                continue;
            };
            if record.damaged {
                found.erase.push(offset);
                walked += Self::slot_size();
                continue;
            }
            // The ring goes on at offset zero only if an entry does not fit at its end.
            let skipped = walked - found.reached;
            let wrapped = offset == 0 && record.slot_bytes() > skipped;
            let hole = skipped > 0 && !wrapped;
            last_seq = record.seq;
            walked += record.slot_bytes();
            reach = reach.max(walked + SCAN_REACH);
            if hole {
                found.erase.push(offset);
            } else {
                found.reached = walked;
                found.records.push(record);
            }
        }
        Ok(found)
    }

    /// Of two entries that share space, the older one had been freed.
    fn drop_overwritten(scanned: &mut Vec<ScannedRecord>) {
        scanned.sort_by_key(|record| record.disk_offset);
        let mut kept: Vec<ScannedRecord> = Vec::with_capacity(scanned.len());
        'next: for record in scanned.drain(..) {
            while let Some(last) = kept.last() {
                if last.disk_offset + last.slot_bytes() <= record.disk_offset {
                    break;
                }
                if (last.is_certain(), last.seq) >= (record.is_certain(), record.seq) {
                    continue 'next;
                }
                kept.pop();
            }
            kept.push(record);
        }
        *scanned = kept;
    }

    /// Bring the device in line with what recovery made of it, before anything else is
    /// written. A crash in here changes nothing: the blocks are the same as before, except
    /// for the link in the last sector of an entry, and the headers that are erased belong
    /// to nothing that was recovered.
    pub(in crate::buffer::commit_log) fn settle_device(
        device: &dyn BlockBackend,
        linked: LinkedFrom,
        scan: &ScanResult,
    ) -> OnyxResult<()> {
        if scan.rewrite.is_empty() && scan.erase.is_empty() {
            return Ok(());
        }
        const BATCH: usize = 64;
        for batch in scan.rewrite.chunks(BATCH) {
            let slots: Vec<AlignedBuf> = batch
                .iter()
                .map(|entry| Self::read_for_rewrite(device, linked.key, entry))
                .collect::<OnyxResult<_>>()?;
            let writes: Vec<(u64, &[u8])> = batch
                .iter()
                .zip(&slots)
                .map(|(entry, slot)| {
                    (entry.disk_offset, &slot.as_slice()[..entry.disk_len as usize])
                })
                .collect();
            device.write_many_at(&writes)?;
        }
        let zeros = AlignedBuf::new_zeroed(BLOCK_SIZE as usize, false)?;
        for offset in &scan.erase {
            device.write_at(&zeros.as_slice()[..BLOCK_SIZE as usize], *offset)?;
        }
        device.flush()
    }

    fn read_for_rewrite(
        device: &dyn BlockBackend,
        link_key: u64,
        entry: &Rewrite,
    ) -> OnyxResult<AlignedBuf> {
        let len = entry.disk_len as usize;
        let mut buf = AlignedBuf::new(len, false)?;
        // Without a copy to name, the device may return another one than it did before.
        for source in std::iter::once(entry.source).chain((0..device.copies()).map(Some)) {
            let slot = &mut buf.as_mut_slice()[..len];
            let read = match source {
                Some(copy) => {
                    read_from_copy(device, copy, slot, entry.disk_offset, &mut Vec::new())
                }
                None => device.read_at(slot, entry.disk_offset),
            };
            if read.is_err()
                || BufferEntry::from_bytes(slot).is_none_or(|found| found.seq != entry.seq)
            {
                continue;
            }
            if let Some(link) = entry.link {
                link.write(link_key, entry.seq, entry.disk_offset, slot);
            }
            return Ok(buf);
        }
        Err(OnyxError::Io(std::io::Error::other(format!(
            "entry {} of the log at offset {} cannot be read again",
            entry.seq, entry.disk_offset
        ))))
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
        let newest_entry = scanned.last().map_or(0, |newest| newest.seq);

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
            newest_entry,
            ..ScanResult::empty()
        }
    }
}
