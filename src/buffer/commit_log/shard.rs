use super::*;

mod payload;
mod recovery;

impl AppendStageTurn {
    pub(super) fn run<T>(&self, order: u64, f: impl FnOnce() -> T) -> T {
        let mut next = self.next.lock();
        while *next < order {
            self.changed.wait(&mut next);
        }
        assert_eq!(
            *next, order,
            "append stage order must be consumed exactly once"
        );
        let result = f();
        *next = next
            .checked_add(1)
            .expect("append stage order exhausted u64");
        self.changed.notify_all();
        result
    }
}

impl BufferShard {
    pub(super) fn elapsed_ns(start: Instant) -> u64 {
        start.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }

    #[cfg(any(test, feature = "diagnostic-metrics"))]
    pub(super) fn record_metric(counter: &std::sync::atomic::AtomicU64, start: Instant) {
        counter.fetch_add(Self::elapsed_ns(start), Ordering::Relaxed);
    }

    pub(super) fn slot_size() -> u64 {
        BLOCK_SIZE as u64
    }

    pub(super) fn add_seq_lba_range(acc: &mut Vec<(u64, Lba, u32)>, seq: u64, lba: Lba) {
        if let Some((last_seq, last_start, last_count)) = acc.last_mut() {
            if *last_seq == seq && last_start.0 + *last_count as u64 == lba.0 {
                *last_count += 1;
                return;
            }
        }
        acc.push((seq, lba, 1));
    }

    fn bucket_key(vid: &Arc<str>, bucket: u64) -> PendingBucketKey {
        use std::hash::{Hash, Hasher};

        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        vid.hash(&mut hasher);
        PendingBucketKey {
            vol_hash: hasher.finish(),
            bucket,
        }
    }

    fn bucket_range(start_lba: Lba, lba_count: u32) -> Option<std::ops::RangeInclusive<u64>> {
        if lba_count == 0 {
            return None;
        }
        let first = start_lba.0 / PENDING_LBA_BUCKET_BLOCKS;
        let last_lba = start_lba.0.saturating_add(lba_count as u64 - 1);
        let last = last_lba / PENDING_LBA_BUCKET_BLOCKS;
        Some(first..=last)
    }

    fn add_pending_buckets(
        buckets: &DashMap<PendingBucketKey, AtomicU32, FastHasher>,
        vid: &Arc<str>,
        start_lba: Lba,
        lba_count: u32,
    ) {
        let Some(range) = Self::bucket_range(start_lba, lba_count) else {
            return;
        };
        for bucket in range {
            buckets
                .entry(Self::bucket_key(vid, bucket))
                .and_modify(|count| {
                    count
                        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                            Some(current.saturating_add(1))
                        })
                        .ok();
                })
                .or_insert_with(|| AtomicU32::new(1));
        }
    }

    fn remove_pending_buckets(&self, vid: &Arc<str>, start_lba: Lba, lba_count: u32) {
        let Some(range) = Self::bucket_range(start_lba, lba_count) else {
            return;
        };
        for bucket in range {
            // The last entry of a bucket takes the bucket with it, or the map
            // would grow with every address ever written.
            self.pending_lba_buckets
                .remove_if_mut(&Self::bucket_key(vid, bucket), |_, count| {
                    let count = count.get_mut();
                    *count = count.saturating_sub(1);
                    *count == 0
                });
        }
    }

    fn pending_range_maybe_contains_interned(
        &self,
        vid: &Arc<str>,
        start_lba: Lba,
        lba_count: u32,
    ) -> bool {
        let Some(range) = Self::bucket_range(start_lba, lba_count) else {
            return false;
        };
        range.into_iter().any(|bucket| {
            self.pending_lba_buckets
                .get(&Self::bucket_key(vid, bucket))
                .is_some_and(|count| count.load(Ordering::Relaxed) > 0)
        })
    }

    pub(super) fn total_slots(capacity_bytes: u64) -> u64 {
        capacity_bytes / Self::slot_size()
    }

    pub(super) fn slot_bytes(slot_count: u32) -> u64 {
        slot_count as u64 * Self::slot_size()
    }

    /// Intern vol_id → Arc<str>. Read-lock fast path (common), write-lock
    /// only on first encounter of a new volume. Typically ≤10 volumes.
    pub(super) fn intern_vol_id(&self, vol_id: &str) -> Arc<str> {
        {
            let cache = self.vol_id_cache.read();
            if let Some(arc) = cache.iter().find(|s| &***s == vol_id) {
                return arc.clone();
            }
        }
        let mut cache = self.vol_id_cache.write();
        // Double-check after acquiring write lock.
        if let Some(arc) = cache.iter().find(|s| &***s == vol_id) {
            return arc.clone();
        }
        let arc: Arc<str> = Arc::from(vol_id);
        cache.push(arc.clone());
        arc
    }

    fn log_space_offset(ring: &RingState, slot_count: u32) -> Option<(u64, u64)> {
        let len_bytes = Self::slot_bytes(slot_count);
        if len_bytes > ring.capacity_bytes {
            return None;
        }
        if ring.capacity_bytes.saturating_sub(ring.used_bytes) < len_bytes {
            return None;
        }

        let head = ring.head_offset;
        let tail = ring.tail_offset;
        let capacity = ring.capacity_bytes;

        // When wrapping to offset 0, the space from head to the end of the
        // ring becomes a dead gap.  Track it in `gap` so used_bytes stays
        // accurate (prevents head==tail with used<capacity from being
        // misinterpreted as "has space").
        let offset_and_gap = if ring.used_bytes == 0 {
            // Ring is empty — the entire capacity is available, but we must
            // still check whether the entry fits between head and the end of
            // the device.  If it doesn't, wrap to offset 0.
            if len_bytes <= capacity - head {
                (head, 0)
            } else {
                (0, capacity - head)
            }
        } else if head > tail {
            let bytes_to_end = capacity - head;
            if len_bytes <= bytes_to_end {
                (head, 0)
            } else if len_bytes <= tail {
                (0, bytes_to_end)
            } else {
                return None;
            }
        } else if head < tail {
            if len_bytes <= tail - head {
                (head, 0)
            } else {
                return None;
            }
        } else {
            // head == tail && used_bytes > 0 → ring is full (entries + gap
            // fill the entire capacity).
            return None;
        };
        Some(offset_and_gap)
    }

    pub(super) fn reserve_log_space(
        ring: &mut RingState,
        seq: u64,
        slot_count: u32,
    ) -> Option<u64> {
        let len_bytes = Self::slot_bytes(slot_count);
        let (offset, gap) = Self::log_space_offset(ring, slot_count)?;

        let was_empty = ring.log_order.is_empty();
        ring.head_offset = (offset + len_bytes) % ring.capacity_bytes;
        ring.used_bytes += len_bytes + gap;
        ring.head_seq = seq;
        ring.newest_entry = seq;
        ring.log_order.push_back(LogRecord {
            seq,
            disk_offset: offset,
            slot_count,
        });
        if was_empty {
            ring.head_became_at = Some(Instant::now());
        }
        Some(offset)
    }

    fn record_reserve_wait(&self, wait_start: Option<Instant>) {
        let Some(start) = wait_start else {
            return;
        };
        let waited_ns = start.elapsed().as_nanos() as u64;
        self.reserve_wait_ns.fetch_add(waited_ns, Ordering::Relaxed);
        if let Some(metrics) = self.metrics.get() {
            metrics
                .buffer_backpressure_wait_ns
                .fetch_add(waited_ns, Ordering::Relaxed);
            metrics.front_wait.park_exit();
        }
    }

    /// Advance the ring tail past contiguously-flushed-and-durable entries
    /// at the front of `log_order`. An entry is reclaimable only when
    /// BOTH conditions hold:
    ///   1. its seq is in `ring.flushed_seqs` (flusher has finished with it)
    ///   2. its seq ≤ `durable_seq` (the DB commits it drove have been fsync'd)
    ///
    /// Condition 2 closes the race where a flushed but not-yet-durable entry
    /// would otherwise be physically overwritten by a newer append and then
    /// lost on crash before its DB writes reached disk. Pass
    /// `u64::MAX` from legacy tests / paths that already guarantee durability
    /// separately (e.g. `mark_entry_flushed` in the purge path).
    pub(super) fn reclaim_log_prefix(ring: &mut RingState, durable_seq: u64) {
        loop {
            let Some(front) = ring.log_order.front().copied() else {
                ring.tail_offset = ring.head_offset;
                ring.head_became_at = None;
                // All entries reclaimed — any orphaned wrap gap is also gone.
                ring.used_bytes = 0;
                break;
            };
            if !ring.flushed_seqs.contains(&front.seq) {
                ring.tail_offset = front.disk_offset;
                break;
            }
            if front.seq > durable_seq {
                // Flushed but not yet durable — leave at front so its ring
                // slot stays intact until the watermark thread catches up.
                ring.tail_offset = front.disk_offset;
                break;
            }

            ring.log_order.pop_front();
            ring.flushed_seqs.remove(&front.seq);

            // Free everything up to the next entry (or the head): the entry, and the
            // gap behind it where the ring wrapped, or where recovery found nothing.
            let next_offset = ring
                .log_order
                .front()
                .map(|next| next.disk_offset)
                .unwrap_or(ring.head_offset);
            let freed = match (next_offset + ring.capacity_bytes - front.disk_offset)
                % ring.capacity_bytes
            {
                0 => ring.capacity_bytes,
                bytes => bytes,
            };
            ring.used_bytes = ring.used_bytes.saturating_sub(freed);
            ring.reclaim_ready += 1;
            ring.tail_offset = next_offset;
            ring.head_became_at = ring.log_order.front().map(|_| Instant::now());
        }
    }

    pub(super) fn mark_entry_flushed(
        device: &dyn BlockBackend,
        pending: &PendingEntry,
    ) -> OnyxResult<()> {
        let payload_len = pending.lba_count as usize * BLOCK_SIZE as usize;
        let raw_len = BufferEntry::raw_size_for(&pending.vol_id, payload_len);
        if (pending.disk_len as usize) < raw_len {
            // The markers below take the length of the entry from its payload.
            let mut block = AlignedBuf::new_zeroed(BLOCK_SIZE as usize, false)?;
            // The link of an entry of one block is in this block.
            let mut link = [0u8; ENTRY_LINK_SIZE];
            if pending.disk_len == BLOCK_SIZE {
                device.read_at(block.as_mut_slice(), pending.disk_offset)?;
                link.copy_from_slice(&block.as_slice()[BLOCK_SIZE as usize - ENTRY_LINK_SIZE..]);
            }
            BufferEntry::encode_compressed_into_slice(
                pending.seq,
                &pending.vol_id,
                pending.start_lba,
                pending.lba_count,
                pending.payload_crc32,
                true,
                pending.vol_created_at,
                &[],
                pending.disk_len,
                block.as_mut_slice(),
            )?;
            block.as_mut_slice()[BLOCK_SIZE as usize - ENTRY_LINK_SIZE..].copy_from_slice(&link);
            device.write_at(&block.as_slice()[..BLOCK_SIZE as usize], pending.disk_offset)?;
        } else if device.direct_io() {
            let bytes = BufferEntry::encode_direct_compact_header(
                pending.seq,
                &pending.vol_id,
                pending.start_lba,
                pending.lba_count,
                true,
                pending.vol_created_at,
                payload_len,
            )?;
            device.write_at(
                &bytes.as_slice()[..BLOCK_SIZE as usize],
                pending.disk_offset,
            )?;
        } else {
            // Compact parts only needs the payload for the header CRC, which
            // for compact format doesn't cover payload. Use empty placeholder.
            let empty_payload: &[u8] = &vec![0u8; payload_len];
            let (header, _) = BufferEntry::encode_compact_parts(
                pending.seq,
                &pending.vol_id,
                pending.start_lba,
                pending.lba_count,
                true,
                pending.vol_created_at,
                empty_payload,
            )?;
            let mut block = vec![0u8; BLOCK_SIZE as usize];
            block[..header.len()].copy_from_slice(&header);
            device.write_at(&block[..BLOCK_SIZE as usize], pending.disk_offset)?;
        }
        Ok(())
    }

    pub(super) fn open(
        shard_idx: usize,
        device: Arc<dyn BlockBackend>,
        backpressure_timeout: Duration,
        metrics: Arc<OnceLock<Arc<EngineMetrics>>>,
        checkpoint: Option<ShardCheckpoint>,
        checkpoint_device: Option<Arc<dyn BlockBackend>>,
        link_key: u64,
        payload_bytes_in_memory: Arc<AtomicU64>,
        max_payload_memory: u64,
        runtime_limits: BufferRuntimeLimits,
        max_flushed_seq: Arc<AtomicU64>,
        durable_seq: Arc<AtomicU64>,
        lv2_durability: Arc<Lv2DurabilityWaiter>,
        persistence_fence: Arc<OnceLock<String>>,
        write_holds: Arc<WriteHolds>,
        ready_tx: Sender<u64>,
        shard_ready_tx: Sender<u64>,
    ) -> OnyxResult<(Self, u64)> {
        let capacity_bytes = device.size();
        if capacity_bytes < Self::slot_size() {
            return Err(OnyxError::Config(
                "persistent slot shard too small for any entries".into(),
            ));
        }

        let lba_index = fast_dashmap(DASHMAP_SHARDS);
        let latest_lba_seq = fast_dashmap(DASHMAP_SHARDS);
        let pending_lba_buckets = fast_dashmap(DASHMAP_SHARDS);
        let pending_entries = fast_dashmap(DASHMAP_SHARDS);
        let pending_count = AtomicU64::new(0);
        let recover_start = Instant::now();
        let mut scan = if let Some(ref ckpt) = checkpoint {
            let r = Self::rebuild_indices_guided(
                device.as_ref(),
                capacity_bytes,
                ckpt,
                &lba_index,
                &latest_lba_seq,
                &pending_lba_buckets,
                &pending_entries,
                &pending_count,
            )?;
            Self::settle_device(device.as_ref(), ckpt.linked, &r)?;
            tracing::info!(
                shard = shard_idx,
                elapsed_us = recover_start.elapsed().as_micros() as u64,
                pending = pending_entries.len(),
                rewritten = r.rewrite.len(),
                incomplete = r.erase.len(),
                head = ckpt.head_offset,
                tail = ckpt.tail_offset,
                "shard recovery (checkpoint-guided)"
            );
            r
        } else {
            let r = Self::rebuild_indices(
                device.as_ref(),
                capacity_bytes,
                &lba_index,
                &latest_lba_seq,
                &pending_lba_buckets,
                &pending_entries,
                &pending_count,
            )?;
            tracing::info!(
                shard = shard_idx,
                elapsed_us = recover_start.elapsed().as_micros() as u64,
                pending = pending_entries.len(),
                capacity_bytes,
                "shard recovery (full scan)"
            );
            r
        };
        // The scan's max_seq only reflects entries still on disk; once the
        // tail advances past them, `scan.max_seq` drops back to 0. But
        // metadb's L2P still carries the higher seqs those entries
        // committed, and metadb's seq_guard rejects any subsequent
        // commit with new_seq < stored_seq. Carrying `checkpoint.max_seq`
        // forward keeps `next_seq` monotonically increasing across
        // restarts so new commits always have a strictly greater seq
        // than anything L2P has seen before.
        if let Some(ref ckpt) = checkpoint {
            scan.max_seq = scan.max_seq.max(ckpt.max_seq);
        }

        let staging_capacity = runtime_limits.staging_channel_capacity.max(1);
        let (staging_tx, staging_rx) = bounded(staging_capacity);
        let had_head = !scan.log_order.is_empty();
        let mut log_order = VecDeque::with_capacity(scan.log_order.len());
        log_order.extend(scan.log_order);

        // Seed pending_bytes from recovered pending entries — recovery
        // populated `pending_entries` with `disk_len` matching the ring
        // log_order, so summing here mirrors what append() would have
        // accumulated.
        let pending_bytes_init: u64 = pending_entries
            .iter()
            .map(|e| e.value().disk_len as u64)
            .sum();

        // Build the pending_seqs index = seqs in log_order whose
        // pending_entries slot is still present (i.e. NOT in
        // flushed_seqs). Matches the open-time semantics: scan
        // hydrated `pending_entries` only for non-applied seqs;
        // pending_seqs mirrors that key set in sorted order so the
        // coalescer's "oldest pending" lookup is O(P) not O(L).
        let pending_seqs: BTreeSet<u64> = log_order
            .iter()
            .filter(|r| !scan.flushed_seqs.contains(&r.seq))
            .map(|r| r.seq)
            .collect();
        Ok((
            Self {
                device,
                ring: parking_lot::Mutex::new(RingState {
                    used_bytes: scan.used_bytes,
                    capacity_bytes,
                    reclaim_ready: 0,
                    head_offset: scan.head_offset,
                    tail_offset: scan.tail_offset,
                    head_seq: scan.max_seq,
                    newest_entry: scan.newest_entry,
                    linked_from: checkpoint.as_ref().map_or(0, |checkpoint| checkpoint.linked.seq),
                    log_order,
                    flushed_seqs: scan.flushed_seqs,
                    pending_seqs,
                    head_became_at: had_head.then(Instant::now),
                    pacing: SpacePacing::new(Instant::now()),
                }),
                ring_space_cv: parking_lot::Condvar::new(),
                backpressure_timeout,
                lba_index,
                latest_lba_seq,
                write_holds,
                before_hold: fast_dashmap(DASHMAP_SHARDS),
                pending_lba_buckets,
                pending_entries,
                pending_count,
                append_ops: AtomicU64::new(0),
                append_bytes: AtomicU64::new(0),
                reserve_wait_ns: AtomicU64::new(0),
                release_calls: AtomicU64::new(0),
                released_entries: AtomicU64::new(0),
                released_bytes: AtomicU64::new(0),
                last_release_cap: AtomicU64::new(0),
                pending_bytes: AtomicU64::new(pending_bytes_init),
                flush_progress: fast_dashmap(DASHMAP_SHARDS),
                staging_tx,
                staging_rx,
                next_reservation_order: AtomicU64::new(0),
                stage_turn: AppendStageTurn::default(),
                stage_window: StageWindow::new(staging_capacity),
                stage_reorder_enabled: runtime_limits.stage_reorder_enabled,
                stage_fault: OnceLock::new(),
                persistence_fence,
                #[cfg(test)]
                fail_next_staging_send: AtomicBool::new(false),
                #[cfg(test)]
                stage_pause: parking_lot::Mutex::new(None),
                sync_batch_max_entries: runtime_limits.sync_batch_max_entries.max(1),
                sync_batch_max_bytes: runtime_limits.sync_batch_max_bytes.max(BLOCK_SIZE as usize),
                cached_payload_order: parking_lot::Mutex::new(VecDeque::with_capacity(1024)),
                unreadable: parking_lot::Mutex::new(HashMap::new()),
                link_key,
                damage: parking_lot::Mutex::new(scan.damage),
                payload_order_recount_at: AtomicUsize::new(PAYLOAD_ORDER_MIN_LEN),
                lifecycle: parking_lot::Mutex::new(LifecycleState {
                    cancelled: HashSet::with_capacity(64),
                }),
                lv2_durability,
                ready_tx,
                shard_ready_tx,
                io_lock: parking_lot::Mutex::new(()),
                vol_id_cache: RwLock::new(Vec::with_capacity(16)),
                metrics,
                checkpoint_device,
                payload_bytes_in_memory,
                max_payload_memory,
                max_flushed_seq,
                durable_seq,
                lv2_arena: OnceLock::new(),
            },
            scan.max_seq,
        ))
    }

    /// Snapshot current ring state into a checkpoint structure.
    pub(super) fn snapshot_checkpoint(&self) -> ShardCheckpoint {
        let synced_seq = self.lv2_durability.synced_seq.load(Ordering::Acquire);
        let ring = self.ring.lock();
        let tail_offset = if ring.used_bytes == 0 {
            ring.head_offset
        } else {
            ring.tail_offset
        };
        ShardCheckpoint {
            head_offset: ring.head_offset,
            tail_offset,
            max_seq: 0, // updated by caller with global max_seq
            used_bytes: ring.used_bytes,
            tail_seq: match ring.log_order.front() {
                Some(oldest) if ring.used_bytes != 0 => oldest.seq,
                _ => 0,
            },
            head_seq: ring.head_seq,
            // Only those on their way to the disk are behind it.
            acknowledged_seq: ring
                .log_order
                .iter()
                .rev()
                .find(|record| record.seq <= synced_seq)
                .map_or(0, |record| record.seq),
            linked: LinkedFrom { key: self.link_key, seq: ring.linked_from },
        }
    }

    /// Key and `acknowledged` for the [`EntryLink`]s of entries encoded from now on.
    pub(super) fn link_stamp(&self) -> (u64, u64) {
        (self.link_key, self.lv2_durability.synced_seq.load(Ordering::Acquire))
    }

    /// Write the current checkpoint to disk (no sync — this is a hint).
    pub(super) fn write_checkpoint(&self, max_seq: u64) {
        if let Err(e) = self.persist_checkpoint(max_seq) {
            tracing::debug!(error = %e, "failed to persist shard checkpoint (non-fatal)");
        }
    }

    /// Persist the current checkpoint and surface write failures to callers
    /// that must not advertise a clean shutdown without it.
    pub(super) fn persist_checkpoint(&self, max_seq: u64) -> OnyxResult<()> {
        let Some(ref ckpt_dev) = self.checkpoint_device else {
            return Ok(());
        };
        let mut ckpt = self.snapshot_checkpoint();
        ckpt.max_seq = max_seq;
        ckpt_dev.write_at(&ckpt.encode(), 0)?;
        Ok(())
    }

    /// This shard's span-buffer arena, created on first call.
    ///
    /// ⚠ Only ever called from the thread running this shard's sync loop, which
    /// is what makes the lazy creation correct: [`crate::mem::lv2_sync_arena`]
    /// pre-faults on first take, and pre-faulting is what decides which NUMA
    /// node the pages land on. Nothing else in the pool allocates span buffers.
    ///
    /// Returns `None` while `mem-arena-lv2` is off, so the A/B arm alternates
    /// inside one process — an arm-per-restart on the perf box measures
    /// run-order drift instead of the knob.
    pub(super) fn lv2_arena(&self) -> Option<&Arc<SlabArena>> {
        if !crate::mem::arena_lv2_enabled() {
            return None;
        }
        Some(
            self.lv2_arena
                .get_or_init(|| crate::mem::lv2_sync_arena(self.metrics.clone())),
        )
    }

    /// Encode the current checkpoint with the supplied max_seq, ready to be
    /// passed as a write SQE inside the sync_loop's batched io_uring submission.
    pub(super) fn encode_checkpoint_for_uring(&self, max_seq: u64) -> Option<Vec<u8>> {
        let _ = self.checkpoint_device.as_ref()?;
        let mut ckpt = self.snapshot_checkpoint();
        ckpt.max_seq = max_seq;
        Some(ckpt.encode().to_vec())
    }

    /// Returns the checkpoint device's raw fd plus the absolute offset where
    /// the checkpoint block is written. Used by the io_uring sync_loop path to
    /// piggyback the checkpoint write onto the same submit_batch as the entry
    /// writes + fsync. Returns None when no checkpoint device is attached.
    pub(super) fn checkpoint_target(&self) -> Option<(std::os::fd::RawFd, u64)> {
        // Only the io_uring path consumes this (to piggyback the checkpoint
        // write onto the entry-writes+fsync submit). A chunklet-backed
        // checkpoint device has no fd → None, and the chunklet sync path
        // persists the checkpoint through `write_checkpoint` + `flush` instead.
        let dev = self.checkpoint_device.as_ref()?;
        dev.uring_target()
    }

    /// Evict in-memory payloads from committed entries. The normal sync path
    /// now keeps durable payloads resident while budget allows; this helper is
    /// retained for tests and emergency cache trimming.
    #[allow(dead_code)]
    pub(super) fn evict_committed_payloads(&self, committed: &[Arc<PendingEntry>]) {
        for pending in committed {
            if let Some(ref p) = pending.payload {
                let payload_len = p.len() as u64;
                let evicted = Self::evicted_pending_entry(pending.as_ref());
                if self.replace_pending_entry_if_current(pending, evicted.clone()) {
                    Self::release_payload_bytes(self.payload_bytes_in_memory.as_ref(), payload_len);
                    self.record_payload_cache_evict(payload_len);
                    self.replace_lba_index_if_current(pending, &evicted);
                }
            }
        }
    }

    /// After the coalescer has copied payload data into CoalesceUnits, evict
    /// the hydrated payloads from pending_entries so the memory budget is freed
    /// immediately — without waiting for mark_flushed at the end of the pipeline.
    pub(super) fn evict_hydrated_payloads(&self, seqs: &[u64]) {
        for &seq in seqs {
            let pending = match self.pending_entries.get(&seq) {
                Some(entry_ref) => Arc::clone(entry_ref.value()),
                None => continue,
            };
            let Some(ref p) = pending.payload else {
                continue;
            };
            let payload_len = p.len() as u64;
            let evicted = Self::evicted_pending_entry(pending.as_ref());
            if self.replace_pending_entry_if_current(&pending, evicted.clone()) {
                Self::release_payload_bytes(self.payload_bytes_in_memory.as_ref(), payload_len);
                self.record_payload_cache_evict(payload_len);
                self.replace_lba_index_if_current(&pending, &evicted);
            }
        }
    }

    pub(super) fn backpressure_waits_forever(&self) -> bool {
        self.backpressure_timeout == Duration::MAX
    }

    pub(super) fn retire_superseded_by_durable_entries(&self, committed: &[Arc<PendingEntry>]) {
        for pending in committed {
            for (old_seq, lba_start, lba_count) in &pending.superseded_ranges {
                // Internal supersede path: the superseding seq is already
                // committed, so the old range's in-memory state is safe
                // to drop. Ring slot reclaim still waits for the next
                // checkpoint's release_below — the inline prefix attempt
                // inside mark_flushed is just an opportunistic no-op now.
                #[allow(deprecated)]
                let r = self.mark_flushed(*old_seq, *lba_start, *lba_count);
                if let Err(e) = r {
                    tracing::warn!(
                        new_seq = pending.seq,
                        old_seq,
                        start_lba = lba_start.0,
                        lba_count,
                        error = %e,
                        "failed to retire superseded buffered range"
                    );
                }
            }
        }
    }

    pub(super) fn compact_recovered_stale_ranges(&self) {
        let mut entries: Vec<Arc<PendingEntry>> = self
            .pending_entries
            .iter()
            .map(|entry| entry.value().clone())
            .collect();
        entries.sort_by_key(|entry| entry.seq);

        for entry in entries {
            let mut stale_ranges = Vec::new();
            for i in 0..entry.lba_count {
                let lba = Lba(entry.start_lba.0 + i as u64);
                if !self.is_latest_lba_seq(&entry.vol_id, lba, entry.seq, entry.vol_created_at) {
                    Self::add_seq_lba_range(&mut stale_ranges, entry.seq, lba);
                }
            }

            for (seq, lba_start, lba_count) in stale_ranges {
                // Recovery-time compaction: dropping ranges already
                // superseded on the next-seq side. Same rationale as
                // `retire_superseded_by_durable_entries` for using the
                // deprecated mark_flushed path.
                #[allow(deprecated)]
                let r = self.mark_flushed(seq, lba_start, lba_count);
                if let Err(e) = r {
                    tracing::warn!(
                        seq,
                        start_lba = lba_start.0,
                        lba_count,
                        error = %e,
                        "failed to compact recovered stale buffered range"
                    );
                }
            }
        }
    }

    /// Perform all fallible validation, payload copying, CRC work, and LBA-key
    /// construction before entering an append ordering domain.
    pub(super) fn prepare_append(
        &self,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        payload: AppendPayload<'_>,
        vol_created_at: u64,
        compress: bool,
    ) -> OnyxResult<PreparedAppend> {
        if vol_id.is_empty() || vol_id.len() > MAX_VOLUME_ID_BYTES {
            return Err(OnyxError::Config(format!(
                "vol_id must be 1..{} bytes, got {}",
                MAX_VOLUME_ID_BYTES,
                vol_id.len()
            )));
        }
        if lba_count == 0 {
            return Err(OnyxError::Config("lba_count must be > 0".into()));
        }
        let expected_len = (lba_count as usize)
            .checked_mul(BLOCK_SIZE as usize)
            .ok_or_else(|| OnyxError::Config("buffer append payload length overflow".into()))?;
        if payload.len() != expected_len {
            return Err(OnyxError::Config(format!(
                "payload must be {} bytes (lba_count={} * {}), got {}",
                expected_len,
                lba_count,
                BLOCK_SIZE,
                payload.len()
            )));
        }
        start_lba
            .0
            .checked_add(lba_count as u64 - 1)
            .ok_or_else(|| OnyxError::Config("buffer append LBA range overflows u64".into()))?;

        let raw_size = BufferEntry::raw_size_for(vol_id, payload.len());
        let disk_len = round_up(raw_size, BLOCK_SIZE as usize) as u32;
        if disk_len > MAX_ENTRY_SIZE {
            return Err(OnyxError::Config(format!(
                "entry too large: {} bytes (max {}). Reduce lba_count.",
                disk_len, MAX_ENTRY_SIZE
            )));
        }

        let payload = payload.into_payload();
        let payload_crc32 = crc32fast::hash(&payload);
        let stored = compress
            .then(|| BufferEntry::compress_payload(vol_id, &payload))
            .flatten();
        let disk_len = match &stored {
            Some(stored) => BufferEntry::compressed_disk_len(vol_id, stored.len()) as u32,
            None => disk_len,
        };
        let slot_count = disk_len / BLOCK_SIZE;
        let payload_len = payload.len() as u64;
        let vid = self.intern_vol_id(vol_id);
        let mut keys = Vec::with_capacity(lba_count as usize);
        for i in 0..lba_count {
            keys.push(LbaKey {
                vol_id: vid.clone(),
                lba: Lba(start_lba.0 + i as u64),
            });
        }

        Ok(PreparedAppend {
            vol_id: vol_id.to_string(),
            vid,
            start_lba,
            lba_count,
            payload,
            payload_crc32,
            stored,
            payload_len,
            vol_created_at,
            disk_len,
            slot_count,
            keys,
        })
    }

    /// Reserve a physical ring record and assign its global seq while holding
    /// the ring mutex. The seq is allocated only after space is known to be
    /// available, so condvar waits cannot let a later seq occupy an earlier
    /// physical position.
    /// Wait for ring space WITHOUT reserving it, holding no append-order
    /// stripe.
    ///
    /// `reserve_append` below parks on the same condvar, but its caller has
    /// already taken every LBA stripe this append covers, so a full ring turns
    /// one blocked appender into a convoy: measured 2026-07-26 under randrw
    /// 70/30, `order_hold` 30.0 ms was within 0.1 ms of `backpressure_wait`
    /// 29.9 ms, and everyone colliding on those stripes paid `order_wait`
    /// 20.8 ms behind it. Draining that wait here leaves the stripes free.
    ///
    /// This is a hint, not a reservation: the space can be taken by another
    /// appender before this one reaches `reserve_append`, which then blocks as
    /// it always did. Every terminal condition (capacity, timeout, shutdown)
    /// is therefore left to `reserve_append` — this returns unconditionally.
    /// Wake every appender parked on this shard's ring-space condvar.
    ///
    /// `WriteBufferPool::cancel_relocation_appends` calls this purely to cut
    /// latency: the wait-forever loop already re-checks its cancel flag every
    /// [`BACKPRESSURE_POLL_INTERVAL`] (50 ms), so correctness does not depend on
    /// the notify — it only turns "cancelled within 50 ms" into "cancelled now".
    pub(super) fn wake_ring_waiters(&self) {
        let _guard = self.ring.lock();
        self.ring_space_cv.notify_all();
        self.stage_window.wake_all();
    }

    /// After any `reclaim_log_prefix`. `before`: `used_bytes` until then.
    fn space_came_back(&self, ring: &mut RingState, before: u64) {
        let released = before - ring.used_bytes;
        if released > 0 {
            let (free, capacity) = (ring.capacity_bytes - ring.used_bytes, ring.capacity_bytes);
            ring.pacing.space_came_back(Instant::now(), released, free, capacity);
            self.ring_space_cv.notify_all();
        }
    }

    /// Wait until [`SpacePacing`] lets this write in, or until more space comes back.
    pub(super) fn wait_for_turn(&self, slot_count: u32) {
        /// The space may be gone after that anyway, and `reserve_append` waits for it.
        const LONGEST_WAIT: Duration = Duration::from_secs(2);
        if self.backpressure_timeout.is_zero() {
            return;
        }
        let mut ring = self.ring.lock();
        let (used, capacity) = (ring.used_bytes, ring.capacity_bytes);
        let started = Instant::now();
        let bytes = Self::slot_bytes(slot_count);
        let Some(turn) = ring.pacing.turn_of(started, bytes, capacity - used, capacity) else {
            return;
        };
        let turn = turn.min(started + LONGEST_WAIT);
        let portions = ring.pacing.portions();
        while ring.pacing.portions() == portions
            && !self.ring_space_cv.wait_until(&mut ring, turn).timed_out()
        {}
        drop(ring);
        if let Some(metrics) = self.metrics.get() {
            let waited_us = started.elapsed().as_micros() as u64;
            metrics.buffer_throttle_count.fetch_add(1, Ordering::Relaxed);
            metrics.buffer_throttle_us_total.fetch_add(waited_us, Ordering::Relaxed);
            metrics.buffer_throttle_us_max.fetch_max(waited_us, Ordering::Relaxed);
        }
    }

    pub(super) fn wait_for_ring_space(&self, slot_count: u32) {
        let mut ring = self.ring.lock();
        if Self::log_space_offset(&ring, slot_count).is_some() {
            return;
        }
        if Self::slot_bytes(slot_count) > ring.capacity_bytes || self.backpressure_timeout.is_zero()
        {
            return; // reserve_append turns both into BufferPoolFull.
        }
        let wait_start = Instant::now();
        if let Some(metrics) = self.metrics.get() {
            metrics
                .buffer_backpressure_events
                .fetch_add(1, Ordering::Relaxed);
            metrics.front_wait.park_enter();
        }
        // Bounded budget, never `backpressure_timeout` itself: that can be
        // `Duration::MAX` (wait-forever mode), and the terminal decision must
        // stay in `reserve_append` regardless. Overshooting the budget only
        // means the appender finishes waiting under the stripe locks as before.
        const PREWAIT_BUDGET: Duration = Duration::from_secs(2);
        let deadline = Instant::now() + self.backpressure_timeout.min(PREWAIT_BUDGET);
        while Self::log_space_offset(&ring, slot_count).is_none() {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let slice = (deadline - now).min(BACKPRESSURE_POLL_INTERVAL);
            let _ = self.ring_space_cv.wait_for(&mut ring, slice);
        }
        drop(ring);
        // Same bucket as the in-lock wait: an A/B on this path should move the
        // wait between `order_wait` and here, not make it disappear.
        self.record_reserve_wait(Some(wait_start));
    }

    /// `relocation_cancel` is `Some` only for GC relocation appends. It is the
    /// ONLY escape from the wait-forever backpressure mode production runs in
    /// (`backpressure_timeout = Duration::MAX`): without it a parked rewrite
    /// append pins the gc-runner, `GcRunner::stop()`'s join inherits the wait, and
    /// the shutdown drain that would free the ring never starts. Foreground
    /// appends pass `None` and keep waiting — `ack` means durable.
    pub(super) fn reserve_append<'a>(
        &self,
        next_seq: &AtomicU64,
        frontier_gate: &'a parking_lot::RwLock<()>,
        slot_count: u32,
        relocation_cancel: Option<&AtomicBool>,
        _profile_detail: bool,
    ) -> OnyxResult<(AppendReservation, parking_lot::RwLockReadGuard<'a, ()>)> {
        // ── Ring lock: reserve space, wait if shard is temporarily full ──
        // The flush lane will drain entries and notify ring_space_cv.
        // The wait is TIMED (`buffer_backpressure_wait_ns` + `..._events`):
        // when the flusher can't keep up, appenders park HERE — before the
        // log-write/durability buckets — and without this bucket the stall is
        // invisible in `front_write_ns` (the 2026-07-03 gap hunt found ~45% of
        // append wall-time unaccounted, all of it this wait).
        // A RELOCATION append never waits forever, even outside shutdown. It runs
        // on the gc-runner thread, and mandatory reclaim runs on that same thread
        // between candidates — so a rewrite parked on a ring the flusher cannot
        // drain stops reclaim outright (box 2026-08-10: `gc: cycles` frozen for
        // minutes at a time while the writer failed hundreds of thousands of
        // allocations). Giving up is free: the candidate is re-selected on the
        // next lap, and `gc.defrag_fill_stop_pct` already encodes the same policy
        // ("do not relocate into a nearly-full buffer"). Foreground appends keep
        // the configured behaviour, wait-forever included — `ack` means durable.
        let effective_timeout = match relocation_cancel {
            Some(_) => self.backpressure_timeout.min(RELOCATION_BACKPRESSURE_BUDGET),
            None => self.backpressure_timeout,
        };
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let ring_lock_started = _profile_detail.then(Instant::now);
        let mut ring = self.ring.lock();
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let ring_lock_ns = ring_lock_started
            .map(Self::elapsed_ns)
            .unwrap_or_default();
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let mut frontier_lock_ns = 0u64;
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let mut ring_relock_ns = 0u64;
        let mut wait_start: Option<Instant> = None;
        loop {
            if Self::log_space_offset(&ring, slot_count).is_some() {
                // `applied_frontier` takes frontier(write) before ring. Drop the
                // ring before taking frontier(read), then recheck under both in
                // that same order. This keeps a full-ring waiter from blocking
                // the durability path that must release its space.
                drop(ring);
                #[cfg(any(test, feature = "diagnostic-metrics"))]
                let frontier_started = _profile_detail.then(Instant::now);
                let frontier_guard = frontier_gate.read();
                #[cfg(any(test, feature = "diagnostic-metrics"))]
                if let Some(started) = frontier_started {
                    frontier_lock_ns = frontier_lock_ns.saturating_add(Self::elapsed_ns(started));
                }
                #[cfg(any(test, feature = "diagnostic-metrics"))]
                let ring_relock_started = _profile_detail.then(Instant::now);
                ring = self.ring.lock();
                #[cfg(any(test, feature = "diagnostic-metrics"))]
                if let Some(started) = ring_relock_started {
                    ring_relock_ns = ring_relock_ns.saturating_add(Self::elapsed_ns(started));
                }
                if Self::log_space_offset(&ring, slot_count).is_some() {
                    let seq = next_seq.fetch_add(1, Ordering::Relaxed);
                    let previous = ring.newest_entry;
                    let write_offset = Self::reserve_log_space(&mut ring, seq, slot_count)
                        .expect("ring geometry unchanged while mutex is held");
                    let stage_order = self.next_reservation_order.fetch_add(1, Ordering::Relaxed);
                    let reservation = AppendReservation {
                        seq,
                        previous,
                        write_offset,
                        stage_order,
                        #[cfg(any(test, feature = "diagnostic-metrics"))]
                        backpressured: wait_start.is_some(),
                        #[cfg(any(test, feature = "diagnostic-metrics"))]
                        ring_lock_ns,
                        #[cfg(any(test, feature = "diagnostic-metrics"))]
                        frontier_lock_ns,
                        #[cfg(any(test, feature = "diagnostic-metrics"))]
                        ring_relock_ns,
                    };
                    self.record_reserve_wait(wait_start);
                    drop(ring);
                    return Ok((reservation, frontier_guard));
                }
                drop(frontier_guard);
                continue;
            }
            // Entry physically cannot fit even in empty ring → real error.
            if Self::slot_bytes(slot_count) > ring.capacity_bytes {
                return Err(OnyxError::BufferPoolFull(ring.used_bytes as usize));
            }
            // No backpressure configured (tests) → fail immediately.
            if effective_timeout.is_zero() {
                return Err(OnyxError::BufferPoolFull(ring.used_bytes as usize));
            }
            if wait_start.is_none() {
                wait_start = Some(Instant::now());
                if let Some(metrics) = self.metrics.get() {
                    metrics
                        .buffer_backpressure_events
                        .fetch_add(1, Ordering::Relaxed);
                    metrics.front_wait.park_enter();
                }
            }
            if let Some(cancel) = relocation_cancel {
                if cancel.load(Ordering::Acquire) {
                    drop(ring);
                    self.record_reserve_wait(wait_start);
                    return Err(OnyxError::RelocationCancelled);
                }
            }
            // Nothing will make room any more.
            if let Some(reason) = self.persistence_fence.get() {
                drop(ring);
                self.record_reserve_wait(wait_start);
                return Err(OnyxError::MetaFenced(reason.clone()));
            }
            if effective_timeout == Duration::MAX {
                // Everything older is applied, so nothing but this entry can
                // make room. Waiting for a dead disk would hang the host for good.
                let oldest = ring.pending_seqs.first().copied();
                if let Some((seq, unreadable_for)) = oldest
                    .and_then(|seq| Some((seq, self.unreadable_for(seq)?)))
                    .filter(|(_, unreadable_for)| *unreadable_for >= UNREADABLE_FAILS_APPENDS_AFTER)
                {
                    drop(ring);
                    self.record_reserve_wait(wait_start);
                    return Err(OnyxError::Io(std::io::Error::other(format!(
                        "the LV2 ring is full and cannot move: write {seq} at its end has \
                         been unreadable for {} s",
                        unreadable_for.as_secs()
                    ))));
                }
                let _ = self
                    .ring_space_cv
                    .wait_for(&mut ring, BACKPRESSURE_POLL_INTERVAL);
                continue;
            }
            // Wait for flush lane to free space (condvar releases ring lock).
            let wait = self.ring_space_cv.wait_for(&mut ring, effective_timeout);
            if wait.timed_out() {
                let used_bytes = ring.used_bytes as usize;
                drop(ring);
                self.record_reserve_wait(wait_start);
                return Err(OnyxError::BufferPoolFull(used_bytes));
            }
        }
    }

    /// Publish a prepared append into the in-memory indices, then hand it to the
    /// sync thread in physical reservation order. Callers hold every LBA stripe
    /// covered by `prepared`, so overlapping foreground and GC writes cannot
    /// reorder their validation or index publication.
    pub(super) fn publish_prepared(
        &self,
        reservation: AppendReservation,
        prepared: PreparedAppend,
        relocation_source: Option<crate::space::extent::Extent>,
        stage_permit: StagePermit,
        _profile_detail: bool,
    ) -> OnyxResult<Arc<PendingEntry>> {
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        let mut detail_started = _profile_detail.then(Instant::now);
        #[cfg(any(test, feature = "diagnostic-metrics"))]
        if _profile_detail {
            if let Some(metrics) = self.metrics.get() {
                metrics
                    .buffer_append_detail_samples
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        macro_rules! detail_lap {
            ($field:ident) => {
                crate::diagnostic_metrics! {
                    if let Some(started) = detail_started {
                        if let Some(metrics) = self.metrics.get() {
                            metrics.$field.fetch_add(
                                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                                Ordering::Relaxed,
                            );
                        }
                        detail_started = Some(Instant::now());
                    }
                }
            };
        }
        let PreparedAppend {
            vol_id,
            vid,
            start_lba,
            lba_count,
            payload,
            payload_crc32,
            stored,
            payload_len,
            vol_created_at,
            disk_len,
            slot_count: _,
            keys,
        } = prepared;
        if let Some(metrics) = self.metrics.get() {
            metrics
                .buffer_log_bytes
                .fetch_add(disk_len as u64, Ordering::Relaxed);
            metrics
                .buffer_log_compressed_entries
                .fetch_add(stored.is_some() as u64, Ordering::Relaxed);
        }
        // A snapshot that is being made still needs what it replaces, see `holds`.
        let hold = self.write_holds.written(&vid, start_lba.0, start_lba.0 + lba_count as u64);
        let hold = hold.filter(|&from_seq| reservation.seq >= from_seq);
        let needed_by_snapshot = |seq: u64| hold.is_some_and(|from_seq| seq < from_seq);
        let mut superseded_ranges = Vec::new();
        let mut replaced_indices = Vec::with_capacity(keys.len());
        for key in &keys {
            let previous = self.lba_index.get(key).map(|entry| entry.value().clone());
            if let Some(existing) = previous.as_ref() {
                if existing.seq != reservation.seq && !needed_by_snapshot(existing.seq) {
                    Self::add_seq_lba_range(&mut superseded_ranges, existing.seq, key.lba);
                }
            }
            let previous_latest = self.latest_lba_seq.get(key).map(|entry| *entry.value());
            if let Some(latest) = previous_latest.filter(|&(seq, _)| needed_by_snapshot(seq)) {
                self.before_hold.insert(key.clone(), latest);
            }
            replaced_indices.push((key.clone(), previous, previous_latest));
        }
        detail_lap!(buffer_append_supersede_scan_ns);

        // Build PendingEntry with payload populated eagerly. This is the
        // post-volatile design: payload lives in the in-memory cache from
        // append time until the flusher retires it; reads consult
        // `entry.payload` (Some) or fall back to LV2 disk for crash-recovered
        // entries that were rebuilt with `payload: None`.
        let pending = Arc::new(PendingEntry {
            seq: reservation.seq,
            vol_id,
            start_lba,
            lba_count,
            payload_crc32,
            vol_created_at,
            relocation_source,
            payload: Some(payload.clone()),
            disk_offset: reservation.write_offset,
            disk_len,
            enqueued_at: Instant::now(),
            durability_advanced_at_ns: AtomicU64::new(0),
            superseded_ranges,
        });

        // ── DashMap inserts (concurrent sharded locks) ──
        // Entries are visible to readers immediately but their seq is
        // strictly greater than `lv2_durability.synced_seq` until the write
        // thread fdatasync's the batch — flusher gating is by watermark
        // comparison (see `is_seq_ready_for_flush`), not by membership set.
        Self::add_pending_buckets(&self.pending_lba_buckets, &vid, start_lba, lba_count);
        for key in keys {
            self.lba_index.insert(key.clone(), pending.clone());
            self.latest_lba_seq
                .insert(key, (reservation.seq, vol_created_at));
        }
        if self
            .pending_entries
            .insert(reservation.seq, pending.clone())
            .is_none()
        {
            self.pending_count.fetch_add(1, Ordering::Relaxed);
            self.pending_bytes
                .fetch_add(disk_len as u64, Ordering::Relaxed);
        }
        detail_lap!(buffer_append_index_publish_ns);
        // Publish to the bounded coalescer index only AFTER pending_entries is
        // visible. If reserve_log_space inserts first, oldest_pending_arcs can
        // observe the seq in this window, fail its DashMap lookup, and prune it
        // as stale. The append then leaves a real durable pending entry that no
        // bounded retry can ever find. Removal remains paired with
        // note_applied; release_below does not need to touch this set.
        self.ring.lock().pending_seqs.insert(reservation.seq);
        detail_lap!(buffer_append_ring_publish_ns);

        // Account payload bytes toward the in-memory cache budget. LRU
        // eviction (`evict_payload_cache_to_budget`) will strip oldest
        // entries' payload field if we exceed `max_payload_memory`.
        self.payload_bytes_in_memory
            .fetch_add(payload_len, Ordering::Relaxed);
        self.cached_payload_order.lock().push_back(reservation.seq);
        detail_lap!(buffer_append_cache_publish_ns);

        // Different LBA stripes may reach this point out of order. The legacy
        // arm orders the final handoff here; the consumer-reorder arm sends
        // immediately and restores the dense stage-order prefix in the shard's
        // single sync consumer.
        let send = || {
            detail_lap!(buffer_append_stage_turn_wait_ns);
            let staged = StagedEntry {
                pending: pending.clone(),
                payload,
                stored,
                previous: reservation.previous,
                #[cfg(any(test, feature = "diagnostic-metrics"))]
                staged_at: Instant::now(),
            };
            #[cfg(test)]
            self.pause_stage_for_test(reservation.stage_order);
            #[cfg(test)]
            if self.fail_next_staging_send.swap(false, Ordering::Relaxed) {
                self.fence_stage(format!(
                    "injected LV2 staging failure at order {} seq {}",
                    reservation.stage_order, reservation.seq
                ));
                return Err(());
            }
            let envelope = StageEnvelope::new(reservation.stage_order, staged, stage_permit);
            let result = if self.stage_reorder_enabled {
                self.staging_tx.try_send(envelope).map_err(|error| {
                    let (reason, envelope) = match error {
                        TrySendError::Full(envelope) => (
                            format!(
                                "LV2 staging channel full despite permit: order={} seq={}",
                                reservation.stage_order, reservation.seq
                            ),
                            envelope,
                        ),
                        TrySendError::Disconnected(envelope) => (
                            format!(
                                "LV2 staging consumer disconnected: order={} seq={}",
                                reservation.stage_order, reservation.seq
                            ),
                            envelope,
                        ),
                    };
                    self.fence_stage(reason);
                    drop(envelope);
                })
            } else {
                let mut envelope = envelope;
                loop {
                    match self
                        .staging_tx
                        .send_timeout(envelope, BACKPRESSURE_POLL_INTERVAL)
                    {
                        Ok(()) => break Ok(()),
                        Err(SendTimeoutError::Timeout(returned)) => {
                            envelope = returned;
                            if self.stage_fault.get().is_some() {
                                break Err(());
                            }
                        }
                        Err(SendTimeoutError::Disconnected(returned)) => {
                            self.fence_stage(format!(
                                "LV2 staging consumer disconnected: order={} seq={}",
                                reservation.stage_order, reservation.seq
                            ));
                            drop(returned);
                            break Err(());
                        }
                    }
                }
            };
            detail_lap!(buffer_append_stage_send_ns);
            result
        };
        let send_result = if self.stage_reorder_enabled {
            send()
        } else {
            self.stage_turn.run(reservation.stage_order, send)
        };
        // A sibling producer can poison this shard after our pre-reservation
        // fence check but before this handoff completes. Convert that race into
        // the normal rollback path instead of returning a ticket for a consumer
        // that has already stopped.
        let send_result = send_result.and_then(|()| {
            if self.stage_fault.get().is_some() {
                Err(())
            } else {
                Ok(())
            }
        });
        if send_result.is_err() {
            // Back out the new entry and restore the successfully published
            // value it replaced. The caller still fail-stops the whole pool:
            // the physical reservation is a ghost record that cannot be
            // safely removed once later non-overlapping reservations exist.
            self.evict_pending_entry(reservation.seq, &pending);
            for (key, previous, previous_latest) in replaced_indices {
                if let Some(previous) = previous {
                    self.lba_index.insert(key.clone(), previous);
                }
                if let Some(previous_latest) = previous_latest {
                    self.latest_lba_seq.insert(key, previous_latest);
                }
            }
            return Err(OnyxError::MetaFenced(
                "buffer sync staging handoff failed".into(),
            ));
        }

        if let Some(metrics) = self.metrics.get() {
            metrics.buffer_appends.fetch_add(1, Ordering::Relaxed);
            metrics
                .buffer_append_bytes
                .fetch_add(payload_len, Ordering::Relaxed);
            metrics.buffer_write_ops.fetch_add(1, Ordering::Relaxed);
            metrics
                .buffer_write_bytes
                .fetch_add(payload_len, Ordering::Relaxed);
        }
        self.append_ops.fetch_add(1, Ordering::Relaxed);
        self.append_bytes.fetch_add(payload_len, Ordering::Relaxed);
        Ok(pending)
    }

    /// Cache eviction does not participate in append ordering. Running it after
    /// the caller releases LBA stripes keeps scans and payload replacement out
    /// of foreground ordering critical sections.
    pub(super) fn maintain_payload_cache_after_append(&self) {
        self.evict_payload_cache_to_budget();
        self.compact_payload_cache_order_if_needed();
    }

    #[cfg(test)]
    pub(super) fn fail_next_staging_send_for_test(&self) {
        self.fail_next_staging_send.store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn pause_next_stage_for_test(&self) -> (u64, Receiver<()>, Sender<()>) {
        let order = self.next_reservation_order.load(Ordering::Acquire);
        let (hit_tx, hit_rx) = bounded(1);
        let (release_tx, release_rx) = bounded(1);
        let previous = self.stage_pause.lock().replace(TestStagePause {
            order,
            hit_tx,
            release_rx,
        });
        assert!(previous.is_none(), "only one LV2 stage pause may be armed");
        (order, hit_rx, release_tx)
    }

    #[cfg(test)]
    fn pause_stage_for_test(&self, order: u64) {
        let pause = {
            let mut armed = self.stage_pause.lock();
            if armed.as_ref().is_some_and(|pause| pause.order == order) {
                armed.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            let _ = pause.hit_tx.send(());
            let _ = pause.release_rx.recv();
        }
    }

    pub(super) fn acquire_stage_permit(
        &self,
        relocation_cancel: Option<&AtomicBool>,
    ) -> OnyxResult<StagePermit> {
        if !self.stage_reorder_enabled {
            return Ok(StagePermit::unbounded());
        }
        if let Some(reason) = self.persistence_fence.get() {
            return Err(OnyxError::MetaFenced(reason.clone()));
        }
        if let Some(reason) = self.stage_fault.get() {
            return Err(OnyxError::MetaFenced(reason.clone()));
        }
        let (permit, waited) = self
            .stage_window
            .acquire(relocation_cancel, self.persistence_fence.as_ref())?;
        if let Some(waited) = waited {
            if let Some(metrics) = self.metrics.get() {
                metrics
                    .buffer_append_stage_window_wait_events
                    .fetch_add(1, Ordering::Relaxed);
                metrics.buffer_append_stage_window_wait_ns.fetch_add(
                    waited.as_nanos().min(u64::MAX as u128) as u64,
                    Ordering::Relaxed,
                );
            }
        }
        Ok(permit)
    }

    pub(super) fn stage_fault_reason(&self) -> Option<&str> {
        self.stage_fault.get().map(String::as_str)
    }

    pub(super) fn fence_stage(&self, reason: impl Into<String>) {
        let reason = reason.into();
        if self.stage_fault.set(reason.clone()).is_ok() {
            let _ = self.persistence_fence.set(reason.clone());
            self.lv2_durability.poison(reason.clone());
            if let Some(metrics) = self.metrics.get() {
                metrics
                    .buffer_stage_reorder_faults
                    .fetch_add(1, Ordering::Relaxed);
            }
            self.stage_window.wake_all();
            tracing::error!(reason = %reason, "LV2 staging pipeline fenced");
        }
    }

    pub(super) fn stage_input_ready(&self, reorder: &StageReorder) -> bool {
        reorder.has_ready() || !self.staging_rx.is_empty()
    }

    /// A clean stop has consumed every assigned stage order. A non-empty
    /// future map or an assigned-but-unsent order is a permanent gap once the
    /// pool owns no live appenders, so fail-stop instead of skipping it.
    pub(super) fn stage_shutdown_complete(&self, reorder: &StageReorder) -> bool {
        if self.stage_input_ready(reorder) {
            return false;
        }
        let issued = self.next_reservation_order.load(Ordering::Acquire);
        if reorder.is_empty() && reorder.next_order() == issued {
            return true;
        }
        self.fence_stage(format!(
            "LV2 staging shutdown gap: next_order={} issued_order={} buffered={}",
            reorder.next_order(),
            issued,
            reorder.buffered_len()
        ));
        true
    }

    /// Block until the LV2 fdatasync watermark covers `seq`. The sync
    /// thread advances `lv2_durability.synced_seq` after each successful
    /// io_uring fdatasync barrier; `notify_all` then releases every parked
    /// appender whose seq is now durable. Called by `WriteBufferPool::append`
    /// before returning the ack to the caller.
    pub(super) fn wait_for_durable(&self, seq: u64) -> OnyxResult<()> {
        self.lv2_durability.wait_for(seq).map(|_| ())
    }

    /// Wake the flusher after this seq becomes durable. These bounded channels
    /// are hints only: pending_entries + pending_seqs remain authoritative, so
    /// a full channel may safely coalesce this wakeup with an earlier one.
    pub(super) fn publish_ready(&self, seq: u64) {
        let _ = self.ready_tx.try_send(seq);
        let _ = self.shard_ready_tx.try_send(seq);
    }

    /// Drop the per-LBA index entries that still name `pending`. An LBA a
    /// newer append took over keeps the newer entry.
    ///
    /// Runs when `pending` leaves `pending_entries`: from then on nothing may
    /// be written for it, and "no entry" answers every question the flusher
    /// asks: `is_latest_lba_seq` is false and `is_entry_fully_superseded` is
    /// true for whatever older unit of these LBAs is still in the pipeline.
    /// Both maps therefore hold the LBAs of the pending entries only, not one
    /// entry for every LBA ever written.
    pub(super) fn forget_lbas(&self, vid: &Arc<str>, pending: &PendingEntry) {
        let mut key = LbaKey {
            vol_id: vid.clone(),
            lba: pending.start_lba,
        };
        for i in 0..u64::from(pending.lba_count) {
            key.lba = Lba(pending.start_lba.0 + i);
            self.lba_index
                .remove_if(&key, |_, value| value.seq == pending.seq);
            self.latest_lba_seq
                .remove_if(&key, |_, &(latest, _)| latest == pending.seq);
        }
    }

    /// Drop the indices + cache state for an entry that was inserted but
    /// then failed to publish to the sync thread. Idempotent.
    fn evict_pending_entry(&self, seq: u64, pending: &Arc<PendingEntry>) {
        let vid = self.intern_vol_id(&pending.vol_id);
        self.forget_lbas(&vid, pending);
        self.remove_pending_buckets(&vid, pending.start_lba, pending.lba_count);
        if let Some((_, removed)) = self.pending_entries.remove(&seq) {
            self.pending_count.fetch_sub(1, Ordering::Relaxed);
            self.pending_bytes
                .fetch_sub(removed.disk_len as u64, Ordering::Relaxed);
            if let Some(ref p) = removed.payload {
                Self::release_payload_bytes(self.payload_bytes_in_memory.as_ref(), p.len() as u64);
            }
            // Drop the seq from the pending-only index too. `append`
            // inserted into pending_seqs under the ring lock; failure
            // before staging_tx.send must roll back both halves.
            self.ring.lock().pending_seqs.remove(&seq);
        }
    }

    pub(super) fn drain_staged_limited(
        &self,
        reorder: &mut StageReorder,
    ) -> OnyxResult<Vec<StagedEntry>> {
        self.drain_staged_capped(reorder, self.sync_batch_max_entries)
    }

    /// Like `drain_staged_limited` but also bounds the entry count at
    /// `max_entries` (clamped to the configured `sync_batch_max_entries`). The
    /// pipelined uring sync path uses this to keep one batch's IO_LINK chain
    /// (≤ `entries + 2` SQEs) within the ring's SQ depth — a chain cannot be
    /// split across submits without dangling the trailing LINK.
    pub(super) fn drain_staged_capped(
        &self,
        reorder: &mut StageReorder,
        max_entries: usize,
    ) -> OnyxResult<Vec<StagedEntry>> {
        if let Some(reason) = self.stage_fault.get() {
            return Err(OnyxError::MetaFenced(reason.clone()));
        }
        let cap = max_entries.min(self.sync_batch_max_entries).max(1);
        let result = reorder
            .drain(&self.staging_rx, cap, self.sync_batch_max_bytes)
            .map_err(|reason| {
                self.fence_stage(reason.clone());
                OnyxError::MetaFenced(reason)
            });
        result
    }

    pub(super) fn used_bytes(&self) -> u64 {
        self.ring.lock().used_bytes
    }

    /// Bytes of ring entries that have not yet been mark_applied.
    /// Distinct from physical `used_bytes` post-Phase-D: physical slots
    /// are only released on checkpoint, so `used_bytes` overstates the
    /// soft "work in flight" pressure. Heuristics (dedup skip thresholds,
    /// `fill_percentage`) want this view, not the physical one.
    pub(super) fn pending_bytes(&self) -> u64 {
        self.pending_bytes.load(Ordering::Relaxed)
    }

    pub(super) fn capacity(&self) -> u64 {
        self.ring.lock().capacity_bytes
    }

    pub(super) fn invalidate_lba_range(&self, vol_id: &str, start_lba: Lba, lba_count: u32) {
        let vid = self.intern_vol_id(vol_id);
        let mut key = LbaKey {
            vol_id: vid,
            lba: start_lba,
        };
        for i in 0..lba_count as u64 {
            key.lba = Lba(start_lba.0 + i);
            self.lba_index.remove(&key);
        }
    }

    pub(super) fn is_latest_lba_seq(
        &self,
        vol_id: &str,
        lba: Lba,
        seq: u64,
        vol_created_at: u64,
    ) -> bool {
        let vid = self.intern_vol_id(vol_id);
        let key = LbaKey { vol_id: vid, lba };
        let latest = self.latest_lba_seq.get(&key).map(|entry| *entry);
        latest == Some((seq, vol_created_at)) || self.is_latest_before_hold(&key, seq)
    }

    /// Whether `seq` is what a snapshot that is being made has to find at this address,
    /// although there is a later write. That one waits.
    fn is_latest_before_hold(&self, key: &LbaKey, seq: u64) -> bool {
        self.write_holds.any() && self.before_hold.get(key).is_some_and(|latest| latest.0 == seq)
    }

    /// Return `true` iff every LBA covered by this entry has a strictly later
    /// seq in `latest_lba_seq` (same vol generation). That means a newer
    /// pending write will supply each LBA's content to the flusher, so this
    /// older entry can be dropped without ever compressing, hashing, or
    /// writing it to LV3.
    ///
    /// The check is conservative — we only return true when *all* LBAs are
    /// covered; a partially-superseded entry still goes through the pipeline
    /// (the writer's per-LBA `is_latest_lba_seq` filter handles that case).
    pub(super) fn is_entry_fully_superseded(
        &self,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        seq: u64,
        vol_created_at: u64,
    ) -> bool {
        if lba_count == 0 {
            return false;
        }
        let vid = self.intern_vol_id(vol_id);
        for offset in 0..lba_count {
            let key = LbaKey {
                vol_id: vid.clone(),
                lba: Lba(start_lba.0 + offset as u64),
            };
            // First this, then `before_hold`: a write enters them the other way round.
            let latest = self.latest_lba_seq.get(&key).map(|entry| *entry);
            if self.is_latest_before_hold(&key, seq) {
                return false;
            }
            match latest {
                Some((latest_seq, latest_created_at)) => {
                    // Map says *this* entry is still the latest for this LBA
                    // (or the generation changed — leave it to writer).
                    if latest_seq == seq || latest_created_at != vol_created_at {
                        return false;
                    }
                    // latest_seq > seq here → this LBA is superseded. Continue.
                }
                // Absent → the coalescer/writer has already processed the
                // latest seq for this LBA and retired it. Treat as superseded;
                // there's nothing useful left to flush.
                None => continue,
            }
        }
        true
    }

    pub(super) fn is_seq_ready_for_flush(&self, seq: u64) -> bool {
        // A seq becomes "ready for the flusher" once the LV2 sync thread
        // has fdatasync'd it. Pure atomic load — no lock, no set membership.
        seq <= self.lv2_durability.synced_seq.load(Ordering::Acquire)
    }

    /// Bounded variant of [`pending_entries_arc_snapshot`] that returns
    /// up to `limit` oldest-seq pending entries that are ready to
    /// flush, **without** walking the entire pending DashMap.
    ///
    /// The flusher's `coalesce_loop` calls this every 100 ms as a
    /// safety net for "payload-less recovered entries that were
    /// skipped once under memory pressure". The previous unbounded
    /// snapshot did `pending_entries.iter().clone(Arc).collect().sort()`
    /// on the entire DashMap — a 280 k-entry full-table scan + sort
    /// per shard per 100 ms in steady state. Profiling pinned that
    /// path as the largest single contributor (~19 G of 152 G) to the
    /// coalesce thread's CPU; this routine drops it to O(limit).
    ///
    /// The ordered `pending_seqs` index is scanned with a bounded cursor.
    /// Each ring-lock hold copies at most twice the remaining result count
    /// (and at least 64 seqs), then resolves entries outside the lock. Missing
    /// entries are pruned after the walk, so an arbitrarily long stale prefix
    /// cannot hide live work or force future calls to rescan it.
    pub(super) fn oldest_pending_arcs(&self, limit: usize) -> Vec<Arc<PendingEntry>> {
        self.oldest_pending_arcs_with_budget(limit, usize::MAX, None)
    }

    /// Byte-bounded oldest-pending snapshot for flusher admission. The entry
    /// count remains a hard safety cap; `byte_limit` avoids cloning thousands
    /// of random-write Arcs when a few hundred entries already fill the 16 MiB
    /// coalesce window.
    /// `after_seq` is an EXCLUSIVE lower bound on the walk. `None` starts at the
    /// oldest pending seq, which is what every caller used to do — and what made
    /// the coalescer re-walk its whole in-flight admission window every cycle
    /// (box 2026-08-24: 526.7 M Arcs cloned to admit 4.37 M, a 120.6x waste, with
    /// 1.67 M/s `SkipReason::InFlight` rejections). An entry stays in
    /// `pending_seqs` until `mark_flushed`, so "oldest pending" is NOT the same
    /// as "oldest admissible"; a caller that already knows how far it got can say
    /// so here.
    pub(super) fn oldest_pending_arcs_with_budget(
        &self,
        limit: usize,
        byte_limit: usize,
        after_seq: Option<u64>,
    ) -> Vec<Arc<PendingEntry>> {
        self.admission_walk(limit, byte_limit, after_seq).entries
    }

    /// Same walk as [`oldest_pending_arcs_with_budget`], but it also reports
    /// **why** it stopped and how much appended-but-not-yet-LV2-durable work sits
    /// beyond the watermark.
    ///
    /// This is the discriminator for the open LV3 drain question: the walk is
    /// clamped at `lv2_durability.synced_seq`, so a walk that ends in
    /// [`AdmissionWalkStop::RangeExhausted`] means the coalescer has consumed
    /// every admissible entry and is **paced by LV2 durability**, whereas one
    /// that ends on the entry/byte budget means there is an admissible backlog
    /// and the constraint lives downstream. Both look identical in the existing
    /// `walk_arcs` counter, which is why "nothing is saturated and the ring
    /// still backs up" could not be resolved from it.
    pub(super) fn admission_walk(
        &self,
        limit: usize,
        byte_limit: usize,
        after_seq: Option<u64>,
    ) -> AdmissionWalk {
        if limit == 0 || byte_limit == 0 || self.pending_count.load(Ordering::Relaxed) == 0 {
            return AdmissionWalk::empty();
        }
        let synced = self.lv2_durability.synced_seq.load(Ordering::Acquire);
        let mut result = Vec::with_capacity(limit);
        let mut result_bytes = 0usize;
        let mut stale = Vec::new();
        let mut after = after_seq;
        let mut stop = AdmissionWalkStop::RangeExhausted;
        let mut undurable_debt: Option<u64> = None;

        // Copy only a bounded slice of the ordered index at a time. The old
        // whole-set snapshot made every 16 MiB coalesce admission O(all
        // pending), which becomes O(n^2) while draining a large residence
        // window. A cursor also walks past an arbitrarily long stale prefix;
        // stale seqs are pruned after the DashMap probes, outside its locks.
        while result.len() < limit {
            let remaining = limit - result.len();
            // A byte-budgeted caller usually fills its window long before the
            // entry cap (random writes average several LBAs per entry). Resolve
            // the ordered index in small chunks so we do not copy thousands of
            // seqs under the ring lock only to discard the unused suffix.
            let scan_limit = if byte_limit == usize::MAX {
                remaining.saturating_mul(2).max(64)
            } else {
                remaining.saturating_mul(2).clamp(64, 256)
            };
            let (candidates, newest_pending): (Vec<u64>, Option<u64>) = {
                use std::ops::Bound::{Excluded, Included, Unbounded};

                // Sized up front: a BTree range reports a lower size bound of
                // 0, so `collect` grew the Vec by doubling — ~7 reallocs per
                // chunk, all inside the ring lock appends also take.
                let mut candidates = Vec::with_capacity(scan_limit);
                let ring = self.ring.lock();
                let lower = match after {
                    Some(seq) => Excluded(seq),
                    None => Unbounded,
                };
                candidates.extend(
                    ring.pending_seqs
                        .range((lower, Included(synced)))
                        .take(scan_limit)
                        .copied(),
                );
                // Sampled inside the lock hold we are already paying for, once
                // per walk. The newest pending seq is the newest append that has
                // not been flushed, so `newest - synced` is the LV2 durability
                // debt: work the coalescer cannot admit yet no matter how idle
                // every downstream stage is.
                let newest = match undurable_debt {
                    Some(_) => None,
                    None => ring.pending_seqs.last().copied(),
                };
                (candidates, newest)
            };
            if let Some(newest) = newest_pending {
                undurable_debt = Some(newest.saturating_sub(synced));
            }
            let Some(last) = candidates.last().copied() else {
                // Nothing left at or below the LV2 watermark: the coalescer is
                // caught up with durability, not budget-limited.
                stop = AdmissionWalkStop::RangeExhausted;
                break;
            };
            after = Some(last);

            for seq in candidates {
                if let Some(entry) = self.pending_entries.get(&seq) {
                    let entry = entry.value().clone();
                    result_bytes =
                        result_bytes.saturating_add(entry.lba_count as usize * BLOCK_SIZE as usize);
                    result.push(entry);
                    if result_bytes >= byte_limit {
                        stop = AdmissionWalkStop::ByteLimit;
                        break;
                    }
                    if result.len() >= limit {
                        stop = AdmissionWalkStop::EntryLimit;
                        break;
                    }
                } else {
                    stale.push(seq);
                }
            }
            if result_bytes >= byte_limit {
                stop = AdmissionWalkStop::ByteLimit;
                break;
            }
        }

        if !stale.is_empty() {
            let mut ring = self.ring.lock();
            for seq in stale {
                ring.pending_seqs.remove(&seq);
            }
        }
        AdmissionWalk {
            entries: result,
            stop,
            undurable_debt: undurable_debt.unwrap_or(0),
        }
    }

    pub(super) fn head_pending_seq_if_stuck(&self, min_age: Duration) -> Option<u64> {
        // Reuse the bounded ordered-index cursor instead of snapshotting the
        // entire pending_seqs BTreeSet. This diagnostic runs from every
        // coalescer iteration; copying a 30-second random-write window here
        // made an otherwise idle residence window consume multiple CPU cores.
        // oldest_pending_arcs(1) also walks and prunes a stale prefix while
        // respecting the LV2 durable watermark.
        let entry = self.oldest_pending_arcs(1).into_iter().next()?;
        let seq = entry.seq;

        // This is the logical pending head. Its retry age must not be derived
        // from RingState::head_became_at: the physical ring head may be an
        // already-applied entry retained only until the next checkpoint, and
        // can sit far in front of this seq.
        let old_enough = entry.enqueued_at.elapsed() >= min_age;
        drop(entry);
        let has_partial_progress = self.flush_progress.contains_key(&seq);
        (has_partial_progress || old_enough).then_some(seq)
    }

    /// Cheap, non-hydrating diagnostic snapshot for a given seq. Returns
    /// (lba_count, flushed_count, age_ms, vol_id) so the flusher can correlate
    /// "head stuck" symptoms with in_flight refcount and per-LBA flush progress
    /// without paying the hydration cost of `pending_entry_arc_hydrated`.
    pub(super) fn pending_diag_snapshot(&self, seq: u64) -> Option<(u32, u32, u64, String)> {
        let entry = self.pending_entries.get(&seq)?;
        let lba_count = entry.lba_count;
        let age_ms = entry
            .enqueued_at
            .elapsed()
            .as_millis()
            .min(u64::MAX as u128) as u64;
        let vol_id = entry.vol_id.to_string();
        drop(entry);
        let flushed_count = self
            .flush_progress
            .get(&seq)
            .map(|set| set.len() as u32)
            .unwrap_or(0);
        Some((lba_count, flushed_count, age_ms, vol_id))
    }

    pub(super) fn head_seq_debug_state(
        &self,
        head_seq: Option<u64>,
        head_became_at: Option<Instant>,
    ) -> (Option<u32>, Option<u64>, Option<u64>) {
        let Some(seq) = head_seq else {
            return (None, None, None);
        };
        let Some(pending) = self.pending_entries.get(&seq) else {
            return (None, None, None);
        };
        let flushed = self
            .flush_progress
            .get(&seq)
            .map(|offsets| offsets.len() as u32)
            .unwrap_or(0);
        let remaining = pending
            .lba_count
            .saturating_sub(flushed.min(pending.lba_count));
        let age_ms = pending
            .enqueued_at
            .elapsed()
            .as_millis()
            .min(u64::MAX as u128) as u64;
        let residency_ms =
            head_became_at.map(|ts| ts.elapsed().as_millis().min(u64::MAX as u128) as u64);
        (Some(remaining), Some(age_ms), residency_ms)
    }

    pub(super) fn flushed_offsets_snapshot(&self, seq: u64) -> Option<HashSet<u16>> {
        self.flush_progress.get(&seq).map(|s| s.clone())
    }

    pub(super) fn has_seq(&self, seq: u64) -> bool {
        self.pending_entries.contains_key(&seq)
    }

    pub(super) fn oldest_pending_seq(&self) -> Option<u64> {
        self.ring.lock().pending_seqs.first().copied()
    }

    /// Memory-only: reclaim ring space, cancel write thread if needed.
    /// No disk write — metadata commit to metadb is the durable record.
    /// On crash recovery, stale "unflushed" entries are detected by
    /// cross-checking against the blockmap.
    ///
    /// The reclaim tail is gated on `durable_seq` so a flushed-but-not-yet-
    /// durable entry cannot be physically overwritten until the engine's
    /// watermark thread has fsync'd the DB commits that back it.
    pub(super) fn free_seq_allocation(&self, seq: u64, _pending: &PendingEntry) {
        // With ack-after-LV2-fdatasync semantics, any seq reaching this
        // path was already ack'd to the caller (i.e. sync thread processed
        // it). No need to flag the seq as cancelled — sync will not see it
        // again.
        //
        // Record that this seq has been mark_flushed'd so the durability
        // watermark thread can include it in its next sync cycle.
        self.max_flushed_seq.fetch_max(seq, Ordering::Relaxed);
        let durable_seq = self.durable_seq.load(Ordering::Acquire);
        {
            let mut ring = self.ring.lock();
            if !ring.flushed_seqs.insert(seq) {
                // Already freed by a concurrent purge_volume / free_seq_allocation_durable.
                // The ring space was already reclaimed — nothing left to do.
                return;
            }
            // Mirror `note_applied`: pending_seqs must drop in lockstep
            // with pending_entries. cfec549 introduced the index but only
            // wired the mark_applied → note_applied path; supersede /
            // purge / corrupt-evict all flow through here and would
            // otherwise leave permanent stale seqs at the front of
            // pending_seqs, blocking the coalescer's bounded lookups.
            ring.pending_seqs.remove(&seq);
            let before = ring.used_bytes;
            Self::reclaim_log_prefix(&mut ring, durable_seq);
            self.space_came_back(&mut ring, before);
        }
        self.flush_progress.remove(&seq);
    }

    /// Durable mark: writes flushed header to disk. Only used by purge_volume
    /// which needs disk-durable state before returning.
    ///
    /// This path writes the entry's flushed flag directly to disk via
    /// `mark_entry_flushed`, so this entry is durably "done". Those before it
    /// may be other volumes' writes that metadb has applied but not made durable:
    /// they stay until `durable_seq` covers them, and this one with them.
    pub(super) fn free_seq_allocation_durable(
        &self,
        seq: u64,
        pending: &PendingEntry,
    ) -> OnyxResult<()> {
        // See `free_seq_allocation`: ack-after-LV2-fdatasync means no
        // cancellation handshake with the sync thread is required.
        {
            let _guard = self.io_lock.lock();
            Self::mark_entry_flushed(self.device.as_ref(), pending)?;
        }
        {
            let mut ring = self.ring.lock();
            if !ring.flushed_seqs.insert(seq) {
                return Ok(());
            }
            // See `free_seq_allocation`: pending_seqs is the coalescer's
            // bounded lookup index and must drop in lockstep with
            // pending_entries on every path, not just mark_applied.
            ring.pending_seqs.remove(&seq);
            let before = ring.used_bytes;
            Self::reclaim_log_prefix(&mut ring, self.durable_seq.load(Ordering::Acquire));
            self.space_came_back(&mut ring, before);
        }
        self.flush_progress.remove(&seq);
        Ok(())
    }

    #[deprecated(
        note = "use mark_applied + release_below; mark_flushed conflates apply with checkpoint durability"
    )]
    pub(super) fn mark_flushed(
        &self,
        seq: u64,
        flushed_lba_start: Lba,
        flushed_lba_count: u32,
    ) -> OnyxResult<()> {
        let Some(pending) = self
            .pending_entries
            .get(&seq)
            .map(|e| Arc::clone(e.value()))
        else {
            return Ok(());
        };

        let entry_start = pending.start_lba.0;

        if pending.lba_count == 1 {
            let covers = entry_start >= flushed_lba_start.0
                && entry_start < flushed_lba_start.0 + flushed_lba_count as u64;
            if !covers {
                return Ok(());
            }
            let vid = self.intern_vol_id(&pending.vol_id);
            self.forget_lbas(&vid, &pending);
            let Some((_, removed_pending)) = self.pending_entries.remove(&seq) else {
                return Ok(());
            };
            self.pending_count.fetch_sub(1, Ordering::Relaxed);
            self.pending_bytes
                .fetch_sub(removed_pending.disk_len as u64, Ordering::Relaxed);
            self.remove_pending_buckets(&vid, pending.start_lba, pending.lba_count);
            if let Some(ref p) = removed_pending.payload {
                Self::release_payload_bytes(self.payload_bytes_in_memory.as_ref(), p.len() as u64);
            }
            self.free_seq_allocation(seq, &removed_pending);
            return Ok(());
        }

        let all_done = {
            let mut flushed_offsets = self.flush_progress.entry(seq).or_default();
            for i in 0..flushed_lba_count {
                let abs_lba = flushed_lba_start.0 + i as u64;
                if abs_lba >= entry_start {
                    flushed_offsets.insert((abs_lba - entry_start) as u16);
                }
            }
            flushed_offsets.len() >= pending.lba_count as usize
        };
        if !all_done {
            return Ok(());
        }

        let vid = self.intern_vol_id(&pending.vol_id);
        self.forget_lbas(&vid, &pending);
        let Some((_, removed_pending)) = self.pending_entries.remove(&seq) else {
            return Ok(());
        };
        self.pending_count.fetch_sub(1, Ordering::Relaxed);
        self.pending_bytes
            .fetch_sub(removed_pending.disk_len as u64, Ordering::Relaxed);
        self.remove_pending_buckets(&vid, pending.start_lba, pending.lba_count);
        if let Some(ref p) = removed_pending.payload {
            Self::release_payload_bytes(self.payload_bytes_in_memory.as_ref(), p.len() as u64);
        }
        self.free_seq_allocation(seq, &removed_pending);
        Ok(())
    }

    /// Buffer-as-sole-journal Phase A: in-memory bookkeeping for an
    /// applied buffer entry, without advancing the ring head.
    ///
    /// Identical to [`mark_flushed`] for the in-memory parts — drops
    /// from `lba_index`, `pending_entries`, pending buckets, volatile
    /// payload, and accounts the released payload bytes — but **does
    /// not** run `reclaim_log_prefix`. The ring slot stays held until
    /// a later [`release_below`] sweep covers this seq under both the
    /// data durability watermark and the metadb-checkpoint watermark.
    ///
    /// `flushed_seqs` is still populated so the eventual reclaim pass
    /// sees this seq as eligible. Multi-LBA partial-flush handling is
    /// mirrored from `mark_flushed` (the per-seq progress map advances
    /// until every LBA in the entry is covered, then the entry drops).
    ///
    /// Wired in Phase C cutover; in Phase A this is dead code outside
    /// tests.
    pub(super) fn mark_applied(
        &self,
        seq: u64,
        flushed_lba_start: Lba,
        flushed_lba_count: u32,
    ) -> OnyxResult<()> {
        let Some(pending) = self
            .pending_entries
            .get(&seq)
            .map(|e| Arc::clone(e.value()))
        else {
            return Ok(());
        };

        let entry_start = pending.start_lba.0;

        if pending.lba_count == 1 {
            let covers = entry_start >= flushed_lba_start.0
                && entry_start < flushed_lba_start.0 + flushed_lba_count as u64;
            if !covers {
                return Ok(());
            }
            let vid = self.intern_vol_id(&pending.vol_id);
            self.forget_lbas(&vid, &pending);
            let Some((_, removed_pending)) = self.pending_entries.remove(&seq) else {
                return Ok(());
            };
            self.pending_count.fetch_sub(1, Ordering::Relaxed);
            self.pending_bytes
                .fetch_sub(removed_pending.disk_len as u64, Ordering::Relaxed);
            self.remove_pending_buckets(&vid, pending.start_lba, pending.lba_count);
            if let Some(ref p) = removed_pending.payload {
                Self::release_payload_bytes(self.payload_bytes_in_memory.as_ref(), p.len() as u64);
            }
            self.note_applied(seq);
            return Ok(());
        }

        let all_done = {
            let mut flushed_offsets = self.flush_progress.entry(seq).or_default();
            for i in 0..flushed_lba_count {
                let abs_lba = flushed_lba_start.0 + i as u64;
                if abs_lba >= entry_start {
                    flushed_offsets.insert((abs_lba - entry_start) as u16);
                }
            }
            flushed_offsets.len() >= pending.lba_count as usize
        };
        if !all_done {
            return Ok(());
        }

        let vid = self.intern_vol_id(&pending.vol_id);
        self.forget_lbas(&vid, &pending);
        let Some((_, removed_pending)) = self.pending_entries.remove(&seq) else {
            return Ok(());
        };
        self.pending_count.fetch_sub(1, Ordering::Relaxed);
        self.pending_bytes
            .fetch_sub(removed_pending.disk_len as u64, Ordering::Relaxed);
        self.remove_pending_buckets(&vid, pending.start_lba, pending.lba_count);
        if let Some(ref p) = removed_pending.payload {
            Self::release_payload_bytes(self.payload_bytes_in_memory.as_ref(), p.len() as u64);
        }
        self.note_applied(seq);
        Ok(())
    }

    /// Buffer-as-sole-journal Phase A: mirrors `free_seq_allocation` but
    /// only the bookkeeping half (record the seq as ring-reclaim-eligible
    /// without driving the reclaim pass). The ring-head advance comes
    /// later through [`release_below`].
    fn note_applied(&self, seq: u64) {
        // ack-after-fdatasync: no inflight set to consult; the seq was
        // already durable on LV2 when the appender returned.
        self.max_flushed_seq.fetch_max(seq, Ordering::Relaxed);
        let mut ring = self.ring.lock();
        ring.flushed_seqs.insert(seq);
        // Drop the seq from the pending-only index. Coalesce lookups
        // are then O(P) instead of O(log_order.len()) in the
        // applied-but-not-released steady state.
        ring.pending_seqs.remove(&seq);
        self.flush_progress.remove(&seq);
    }

    /// Buffer-as-sole-journal Phase A: advance the ring head past every
    /// already-applied seq whose checkpoint coverage is also assured.
    ///
    /// The reclaim cap is `min(durable_seq, checkpoint_seq)` — both data
    /// (the LV2 fdatasync watermark) and metadb checkpoint (the manifest
    /// commit watermark) must cover an entry before its ring bytes can
    /// be recycled. Returns exact `(entries, bytes)` released by this locked pass.
    pub(super) fn release_below(&self, checkpoint_seq: u64) -> OnyxResult<(u64, u64)> {
        let durable_seq = self.durable_seq.load(Ordering::Acquire);
        let cap = durable_seq.min(checkpoint_seq);
        let mut ring = self.ring.lock();
        let before = ring.used_bytes;
        let entries_before = ring.log_order.len();
        Self::reclaim_log_prefix(&mut ring, cap);
        self.space_came_back(&mut ring, before);
        let released_entries = entries_before.saturating_sub(ring.log_order.len()) as u64;
        let released_bytes = before.saturating_sub(ring.used_bytes);
        // Other reclaim entry points use this as a since-last-observation
        // accumulator. A manifest release reports only this locked pass.
        ring.reclaim_ready = 0;
        self.release_calls.fetch_add(1, Ordering::Relaxed);
        self.released_entries
            .fetch_add(released_entries, Ordering::Relaxed);
        self.released_bytes
            .fetch_add(released_bytes, Ordering::Relaxed);
        self.last_release_cap.store(cap, Ordering::Relaxed);
        Ok((released_entries, released_bytes))
    }

    pub(super) fn advance_tail(&self) -> OnyxResult<u64> {
        // Re-run reclaim with the LATEST durable_seq. The original
        // `mark_flushed` → `free_seq_allocation` chain runs `reclaim_log_prefix`
        // inline, but only with whatever durable_seq was visible at that
        // instant. When the durability watermark thread advances durable_seq
        // after that point, no one re-visits the stuck prefix — so the tail
        // lags the actual durability envelope and a clean shutdown reopens
        // with phantom pending entries. Driving another reclaim pass here
        // closes that gap with no extra IO.
        let durable_seq = self.durable_seq.load(Ordering::Acquire);
        let mut ring = self.ring.lock();
        let before = ring.used_bytes;
        Self::reclaim_log_prefix(&mut ring, durable_seq);
        self.space_came_back(&mut ring, before);
        let advanced = ring.reclaim_ready;
        ring.reclaim_ready = 0;
        Ok(advanced)
    }

    pub(super) fn recover(&self) -> OnyxResult<Vec<BufferEntry>> {
        Ok(self.pending_entries_snapshot())
    }

    pub(super) fn recover_metadata(&self) -> Vec<RecoveredMeta> {
        self.pending_entries
            .iter()
            .map(|entry| RecoveredMeta {
                seq: entry.seq,
                vol_id: entry.vol_id.clone(),
                start_lba: entry.start_lba,
                lba_count: entry.lba_count,
                vol_created_at: entry.vol_created_at,
            })
            .collect()
    }

    pub(super) fn get_pending_arc(&self, seq: u64) -> Option<Arc<PendingEntry>> {
        self.pending_entry_arc(seq)
    }

    pub(super) fn pending_count(&self) -> u64 {
        self.pending_count.load(Ordering::Relaxed)
    }

    pub(super) fn purge_volume(&self, vol_id: &str) -> OnyxResult<Vec<u64>> {
        if test_purge_fail_volumes().lock().unwrap().contains(vol_id) {
            return Err(OnyxError::Io(std::io::Error::other(format!(
                "injected purge failure for volume {vol_id}"
            ))));
        }

        let to_purge: Vec<(u64, Arc<PendingEntry>)> = {
            let mut seqs = HashSet::new();
            for entry in self.lba_index.iter() {
                if &*entry.key().vol_id == vol_id {
                    seqs.insert(entry.value().seq);
                }
            }
            // Pending ones that a held write has replaced in `lba_index`.
            for entry in self.before_hold.iter() {
                if &*entry.key().vol_id == vol_id {
                    seqs.insert(entry.value().0);
                }
            }
            seqs.into_iter()
                .filter_map(|seq| self.pending_entries.get(&seq).map(|p| (seq, p.clone())))
                .collect()
        };

        // Drop the volume's resident read-cache (lba_index + latest_lba_seq)
        // unconditionally — even when nothing is pending. A flushed entry stays
        // resident (and read-serving) until its ring slot is reclaimed; after an
        // in-place snapshot restore or a delete, those stale entries must not
        // keep masking the rewritten metadb L2P. The pending-entry freeing below
        // still only runs for entries actually in `pending_entries`.
        self.lba_index.retain(|key, _| &*key.vol_id != vol_id);
        self.latest_lba_seq.retain(|key, _| &*key.vol_id != vol_id);
        self.before_hold.retain(|key, _| &*key.vol_id != vol_id);

        if to_purge.is_empty() {
            return Ok(Vec::new());
        }

        let mut removed_entries = Vec::with_capacity(to_purge.len());
        for (seq, _) in &to_purge {
            if let Some((_, pending)) = self.pending_entries.remove(seq) {
                self.pending_count.fetch_sub(1, Ordering::Relaxed);
                self.pending_bytes
                    .fetch_sub(pending.disk_len as u64, Ordering::Relaxed);
                let vid = self.intern_vol_id(&pending.vol_id);
                self.remove_pending_buckets(&vid, pending.start_lba, pending.lba_count);
                if let Some(ref p) = pending.payload {
                    Self::release_payload_bytes(
                        self.payload_bytes_in_memory.as_ref(),
                        p.len() as u64,
                    );
                }
                removed_entries.push((*seq, pending));
            }
            self.flush_progress.remove(seq);
        }

        let seqs: Vec<u64> = removed_entries.iter().map(|(seq, _)| *seq).collect();
        for (seq, pending) in &removed_entries {
            self.free_seq_allocation_durable(*seq, pending)?;
        }

        Ok(seqs)
    }

    pub(super) fn discard_pending_seq_durable(&self, seq: u64) -> OnyxResult<bool> {
        let Some(pending) = self.pending_entries.get(&seq).map(|e| (*e).clone()) else {
            return Ok(false);
        };

        let vid = self.intern_vol_id(&pending.vol_id);
        self.forget_lbas(&vid, &pending);
        let Some((_, removed_pending)) = self.pending_entries.remove(&seq) else {
            return Ok(false);
        };
        self.pending_count.fetch_sub(1, Ordering::Relaxed);
        self.pending_bytes
            .fetch_sub(removed_pending.disk_len as u64, Ordering::Relaxed);
        self.remove_pending_buckets(&vid, pending.start_lba, pending.lba_count);
        if let Some(ref p) = removed_pending.payload {
            Self::release_payload_bytes(self.payload_bytes_in_memory.as_ref(), p.len() as u64);
        }
        self.flush_progress.remove(&seq);
        self.free_seq_allocation_durable(seq, &removed_pending)?;
        Ok(true)
    }
}
