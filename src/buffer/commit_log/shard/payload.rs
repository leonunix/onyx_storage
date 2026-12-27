use super::*;
use crate::mem::payload::Payload;

impl BufferShard {
    pub(super) fn release_payload_bytes(counter: &AtomicU64, bytes: u64) {
        let mut current = counter.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(bytes);
            match counter.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => {
                    if current < bytes {
                        tracing::warn!(
                            current_payload_bytes = current,
                            release_bytes = bytes,
                            "prevented payload memory accounting underflow"
                        );
                    }
                    return;
                }
                Err(actual) => current = actual,
            }
        }
    }

    // NOTE: `cache_committed_payload` was deleted as part of the
    // ack-after-LV2-fdatasync refactor. Payload now lives in
    // `PendingEntry::payload` from append time onward (set eagerly in
    // `publish_prepared`); the sync thread no longer mutates index state
    // post-fdatasync, so the previous "swap Arc to inject payload" dance
    // disappears entirely.

    pub(in crate::buffer::commit_log) fn evict_payload_cache_to_budget(&self) {
        let budget = self.max_payload_memory;
        if budget == 0 {
            return;
        }
        while self.payload_bytes_in_memory.load(Ordering::Relaxed) > budget {
            // The newest one: the flusher takes the oldest first, and would have to read
            // it back. With more waiting than fits, dropping the oldest meant that every
            // payload was dropped just before its turn.
            //
            // But not before the entry is on LV2: until then nobody could read it back.
            let seq = {
                let mut order = self.cached_payload_order.lock();
                let newest = order.iter().rposition(|&seq| self.is_seq_ready_for_flush(seq));
                newest.and_then(|at| order.remove(at))
            };
            let Some(seq) = seq else {
                return;
            };
            self.evict_cached_payload(seq);
        }
    }

    fn evict_cached_payload(&self, seq: u64) -> bool {
        let Some(pending) = self
            .pending_entries
            .get(&seq)
            .map(|entry| entry.value().clone())
        else {
            return false;
        };
        let Some(ref payload) = pending.payload else {
            return false;
        };
        let payload_len = payload.len() as u64;
        let evicted = Self::evicted_pending_entry(pending.as_ref());
        if !self.replace_pending_entry_if_current(&pending, evicted.clone()) {
            return false;
        }
        Self::release_payload_bytes(self.payload_bytes_in_memory.as_ref(), payload_len);
        self.record_payload_cache_evict(payload_len);
        self.replace_lba_index_if_current(&pending, &evicted);
        true
    }

    pub(super) fn record_payload_cache_evict(&self, payload_len: u64) {
        if let Some(metrics) = self.metrics.get() {
            metrics
                .buffer_payload_cache_evict_entries
                .fetch_add(1, Ordering::Relaxed);
            metrics
                .buffer_payload_cache_evict_bytes
                .fetch_add(payload_len, Ordering::Relaxed);
        }
    }

    /// Drop seqs of entries that left `pending_entries` (or lost their
    /// payload) once the order queue holds more than twice the live entries.
    ///
    /// ⚠ The live count is `DashMap::len`, which read-locks all
    /// `DASHMAP_SHARDS` (256) shards. This runs after every append on the
    /// foreground write path, and taking that count every time cost ~20 µs per
    /// append (nvme-box 2026-10-07: 0.45 CPU in the ublk io workers at 22k
    /// appends/s, no eviction ever running). So the count is only retaken once
    /// the queue outgrows the bound computed at the previous count: the queue
    /// stays within the same 2× of the live set as of that count, and a recount
    /// happens about twice per compaction instead of once per append.
    pub(in crate::buffer::commit_log) fn compact_payload_cache_order_if_needed(&self) {
        let mut order = self.cached_payload_order.lock();
        if order.len() <= self.payload_order_recount_at.load(Ordering::Relaxed) {
            return;
        }
        let max_order_len = self
            .pending_entries
            .len()
            .saturating_mul(2)
            .max(PAYLOAD_ORDER_MIN_LEN);
        if order.len() > max_order_len {
            order.retain(|seq| {
                self.pending_entries
                    .get(seq)
                    .is_some_and(|entry| entry.payload.is_some())
            });
        }
        self.payload_order_recount_at
            .store(max_order_len.max(order.len()), Ordering::Relaxed);
    }

    /// Read one entry's payload back from the ring. `None`: the entry has left
    /// the ring meanwhile, so its slot may hold another one, and LV3 has the data.
    ///
    /// An error means that an acknowledged write cannot be read. The entry stays
    /// where it is: dropping it would bring the older data of its LBAs back.
    fn read_back(&self, pending: &PendingEntry) -> OnyxResult<Option<Payload>> {
        let mut result = self.read_slot(pending, None);
        if matches!(result, Ok(Err(_))) && self.is_pending(pending.seq) {
            // A copy that returns wrong bytes without an error is only noticed here. An entry
            // may be damaged in both, in different places: then another read of the whole,
            // which takes its parts from other copies than before, may still have it.
            let copies = (0..self.device.copies()).map(Some);
            for source in copies.chain([None; 3]) {
                if let Ok(Ok(payload)) = self.read_slot(pending, source) {
                    self.note_restored(pending);
                    result = Ok(Ok(payload));
                    break;
                }
            }
        }
        match result.and_then(|decoded| decoded) {
            Ok(payload) => {
                self.unreadable.lock().remove(&pending.seq);
                Ok(Some(payload))
            }
            Err(_) if !self.is_pending(pending.seq) => Ok(None),
            Err(error) => {
                self.note_unreadable(pending, &error);
                Err(error)
            }
        }
    }

    /// Outer error: the device could not read the slot. Inner error: it could,
    /// and the slot does not hold the entry.
    fn read_slot(
        &self,
        pending: &PendingEntry,
        copy: Option<usize>,
    ) -> OnyxResult<OnyxResult<Payload>> {
        let len = pending.disk_len as usize;
        let slot = match copy {
            None => self.read_entry_slots(&[pending])?,
            Some(copy) => {
                let mut slot = AlignedBuf::new(len, false)?;
                let buf = &mut slot.as_mut_slice()[..len];
                let unreadable = &mut Vec::new();
                recovery::read_from_copy(&*self.device, copy, buf, pending.disk_offset, unreadable)?;
                slot
            }
        };
        Ok(self.decode_hydrated_payload(pending, &slot.as_slice()[..len]))
    }

    fn note_restored(&self, pending: &PendingEntry) {
        if self.is_pending(pending.seq) && self.damage.lock().restored.insert(pending.seq) {
            tracing::error!(
                seq = pending.seq,
                disk_offset = pending.disk_offset,
                "an acknowledged write is damaged in one copy of LV2; it came from another one. \
                 A disk of LV2 returns wrong data"
            );
        }
    }

    /// See `WriteBufferPool::settle_recovery`.
    pub(in crate::buffer::commit_log) fn settle_recovery(
        &self,
        shard_idx: usize,
        durable_manifest_seq: u64,
    ) -> OnyxResult<()> {
        let applied: Vec<Arc<PendingEntry>> = self
            .pending_entries
            .iter()
            .filter(|entry| *entry.key() <= durable_manifest_seq)
            .map(|entry| entry.value().clone())
            .collect();
        for entry in applied {
            self.mark_applied(entry.seq, entry.start_lba, entry.lba_count)?;
        }

        let damage = {
            let mut damage = self.damage.lock();
            let LogDamage { restored, damaged, lost } = &mut *damage;
            restored.retain(|seq| *seq > durable_manifest_seq);
            damaged.retain(|seq| *seq > durable_manifest_seq);
            lost.retain(|seq| *seq > durable_manifest_seq);
            damage.clone()
        };
        if !damage.restored.is_empty() {
            tracing::error!(
                shard = shard_idx,
                entries = damage.restored.len(),
                "acknowledged writes were damaged in one copy of LV2; they were read from another \
                 one, and every copy has them again. A disk of LV2 returns wrong data"
            );
        }
        for seq in damage.damaged {
            // Reports and lists it, if it is still not there.
            if let Some(pending) = self.pending_entries.get(&seq).map(|entry| entry.value().clone()) {
                let _ = self.read_back(&pending);
            }
        }
        for seq in damage.lost {
            tracing::error!(
                shard = shard_idx,
                seq,
                "an acknowledged write, or the end of it, is gone from LV2 in every copy. Nothing \
                 is left that tells which blocks have older data now than they should. There may \
                 have been more of them right before it"
            );
        }
        Ok(())
    }

    fn is_pending(&self, seq: u64) -> bool {
        self.pending_entries.contains_key(&seq)
    }

    fn note_unreadable(&self, pending: &PendingEntry, error: &OnyxError) {
        const LOG_INTERVAL: Duration = Duration::from_secs(30);
        let now = Instant::now();
        let mut unreadable = self.unreadable.lock();
        let entry = unreadable.entry(pending.seq).or_insert(UnreadableEntry {
            since: now,
            logged: None,
        });
        if entry
            .logged
            .is_some_and(|logged| now.duration_since(logged) < LOG_INTERVAL)
        {
            return;
        }
        entry.logged = Some(now);
        tracing::error!(
            seq = pending.seq,
            vol_id = %pending.vol_id,
            start_lba = pending.start_lba.0,
            lba_count = pending.lba_count,
            disk_offset = pending.disk_offset,
            disk_len = pending.disk_len,
            unreadable_ms = now.duration_since(entry.since).as_millis() as u64,
            %error,
            "an acknowledged write cannot be read back from LV2; its blocks return \
             errors until it can be read, is overwritten, or its volume is deleted"
        );
    }

    /// Entries that cannot be read back at present.
    pub(in crate::buffer::commit_log) fn unreadable_entries(&self) -> usize {
        let mut seqs: Vec<u64> = self.unreadable.lock().keys().copied().collect();
        seqs.retain(|seq| {
            let pending = self.is_pending(*seq);
            if !pending {
                self.unreadable.lock().remove(seq);
            }
            pending
        });
        seqs.len()
    }

    /// The acknowledged writes that cannot be read back. They keep all space of the ring
    /// from them on, across restarts too. With `give_up` they are dropped: their blocks have
    /// again what they had before, and only an operator can decide that. Each is tried once
    /// more first.
    pub(in crate::buffer::commit_log) fn unreadable_writes(
        &self,
        give_up: bool,
    ) -> OnyxResult<Vec<UnreadableWrite>> {
        let mut seqs: BTreeSet<u64> = self.unreadable.lock().keys().copied().collect();
        seqs.extend(self.damage.lock().damaged.iter().copied());
        let mut writes = Vec::new();
        for seq in seqs {
            let entry = self.pending_entries.get(&seq).map(|entry| entry.value().clone());
            let Some(entry) = entry.filter(|entry| self.read_back(entry).is_err()) else {
                continue;
            };
            if give_up {
                tracing::error!(
                    seq,
                    vol_id = %entry.vol_id,
                    start_lba = entry.start_lba.0,
                    lba_count = entry.lba_count,
                    "an acknowledged write was given up by the operator; its blocks have older \
                     data now"
                );
                self.mark_applied(seq, entry.start_lba, entry.lba_count)?;
            }
            writes.push(UnreadableWrite {
                seq,
                vol_id: entry.vol_id.clone(),
                start_lba: entry.start_lba,
                lba_count: entry.lba_count,
            });
        }
        Ok(writes)
    }

    /// For how long `seq` has been unreadable.
    pub(super) fn unreadable_for(&self, seq: u64) -> Option<Duration> {
        let unreadable = self.unreadable.lock();
        unreadable.get(&seq).map(|entry| entry.since.elapsed())
    }

    fn decode_hydrated_payload(&self, pending: &PendingEntry, bytes: &[u8]) -> OnyxResult<Payload> {
        let entry = BufferEntry::from_bytes(bytes).ok_or_else(|| {
            OnyxError::Io(std::io::Error::other(format!(
                "failed to parse entry at offset {} during payload hydration",
                pending.disk_offset,
            )))
        })?;
        if entry.seq != pending.seq
            || entry.vol_id.as_str() != pending.vol_id.as_str()
            || entry.start_lba != pending.start_lba
            || entry.lba_count != pending.lba_count
            || entry.payload_crc32 != pending.payload_crc32
            || entry.vol_created_at != pending.vol_created_at
        {
            return Err(OnyxError::Io(std::io::Error::other(format!(
                "buffer entry metadata mismatch during payload hydration: disk_offset={} expected seq={} vol={} lba={} count={} created_at={}",
                pending.disk_offset,
                pending.seq,
                pending.vol_id,
                pending.start_lba.0,
                pending.lba_count,
                pending.vol_created_at,
            ))));
        }
        Ok(entry.payload)
    }

    fn record_lookup_hydrate_metric(&self, start: Instant) {
        if let Some(metrics) = self.metrics.get() {
            metrics
                .buffer_lookup_hydrate_ns
                .fetch_add(Self::elapsed_ns(start), Ordering::Relaxed);
            metrics
                .buffer_lookup_hydrate_ops
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Read the payloads of `entries` back from the ring, in rounds of at most
    /// [`HYDRATE_ROUND_MAX_BYTES`]. One round is one batched read: the entries
    /// wait for the disks together, not one after the other.
    ///
    /// The second list has the entries that could not be read (see
    /// [`Self::read_back`]). An entry in neither has left the ring.
    fn hydrate_missing_payloads_batched(
        &self,
        entries: &[Arc<PendingEntry>],
        record_lookup_metrics: bool,
    ) -> (HashMap<u64, Payload>, Vec<(u64, OnyxError)>) {
        let mut hydrated = HashMap::with_capacity(entries.len());
        let mut unreadable = Vec::new();
        let mut sorted: Vec<_> = entries.iter().map(Arc::as_ref).collect();
        sorted.sort_by_key(|entry| entry.disk_offset);

        let mut rest = sorted.as_slice();
        while !rest.is_empty() {
            let mut bytes = 0usize;
            let count = rest
                .iter()
                .take_while(|entry| {
                    let first = bytes == 0;
                    bytes += entry.disk_len as usize;
                    first || bytes <= HYDRATE_ROUND_MAX_BYTES
                })
                .count();
            let (round, tail) = rest.split_at(count);
            rest = tail;

            let hydrate_started = Instant::now();
            let read = self.read_entry_slots(round);
            if record_lookup_metrics {
                self.record_lookup_hydrate_metric(hydrate_started);
            }
            if let Err(error) = &read {
                tracing::warn!(
                    first_offset = round[0].disk_offset,
                    entries = round.len(),
                    %error,
                    "batched payload hydration read failed; retrying individually"
                );
            }
            let mut at = 0usize;
            for entry in round {
                let slot = at..at + entry.disk_len as usize;
                at = slot.end;
                let from_batch = read.as_ref().ok().and_then(|slots| {
                    self.decode_hydrated_payload(entry, &slots.as_slice()[slot])
                        .ok()
                });
                if let Some(payload) = from_batch {
                    self.unreadable.lock().remove(&entry.seq);
                    hydrated.insert(entry.seq, payload);
                    continue;
                }
                let one_started = Instant::now();
                let one = self.read_back(entry);
                if record_lookup_metrics {
                    self.record_lookup_hydrate_metric(one_started);
                }
                match one {
                    Ok(Some(payload)) => {
                        hydrated.insert(entry.seq, payload);
                    }
                    Ok(None) => {}
                    Err(error) => unreadable.push((entry.seq, error)),
                }
            }
        }

        (hydrated, unreadable)
    }

    /// Read the slots of `round` (in ring order) into one buffer, back to back.
    /// Slots that are neighbours in the ring are one read.
    fn read_entry_slots(&self, round: &[&PendingEntry]) -> OnyxResult<AlignedBuf> {
        let bytes = round.iter().map(|entry| entry.disk_len as usize).sum();
        let mut slots = AlignedBuf::new(bytes, false)?;
        let mut unread = &mut slots.as_mut_slice()[..bytes];
        let mut ops: Vec<(u64, &mut [u8])> = Vec::with_capacity(round.len());
        for run in round.chunk_by(|a, b| a.disk_offset + u64::from(a.disk_len) == b.disk_offset) {
            let run_bytes = run.iter().map(|entry| entry.disk_len as usize).sum();
            let (into, tail) = unread.split_at_mut(run_bytes);
            unread = tail;
            ops.push((run[0].disk_offset, into));
        }
        self.device.read_many_at(&mut ops)?;
        Ok(slots)
    }

    // `volatile_payload` / `remove_volatile_payload` / `is_seq_inflight`
    // were removed. Payload now lives in `PendingEntry::payload` from append
    // time onward; reads consult that field, falling back to LV2 disk only
    // for crash-recovered entries (which keep `payload: None`). The flusher's
    // readiness check is `seq <= lv2_durability.synced_seq` — see
    // `is_seq_ready_for_flush`.

    /// Return a PendingEntry with payload guaranteed present. If the entry has
    /// none in memory, reads it from the ring now. An error if that fails: the
    /// blockmap (LV3) has at most older data for this LBA.
    pub(in crate::buffer::commit_log) fn lookup_hydrated(
        &self,
        vol_id: &str,
        lba: Lba,
    ) -> OnyxResult<Option<PendingEntry>> {
        let vid = self.intern_vol_id(vol_id);
        self.lookup_hydrated_interned(&vid, lba)
    }

    pub(in crate::buffer::commit_log) fn lookup_hydrated_interned(
        &self,
        vid: &Arc<str>,
        lba: Lba,
    ) -> OnyxResult<Option<PendingEntry>> {
        if !self.pending_range_maybe_contains_interned(vid, lba, 1) {
            return Ok(None);
        }

        let index_started = Instant::now();
        // Clone the Arc and release the DashMap guard before disk hydration.
        // Holding lba_index across pread() can stall flusher mark_flushed under
        // heavy buffered reads.
        let entry = self
            .lba_index
            .get(&LbaKey {
                vol_id: vid.clone(),
                lba,
            })
            .map(|entry_ref| entry_ref.value().clone());
        let index_elapsed = Self::elapsed_ns(index_started);
        if let Some(metrics) = self.metrics.get() {
            metrics
                .buffer_lookup_index_ns
                .fetch_add(index_elapsed, Ordering::Relaxed);
        }
        let Some(entry) = entry else {
            return Ok(None);
        };
        if entry.payload.is_some() {
            return Ok(Some((*entry).clone()));
        }
        // Recovered after a crash, or evicted from memory: read it from LV2.
        let hydrate_started = Instant::now();
        let result = self.read_back(entry.as_ref());
        self.record_lookup_hydrate_metric(hydrate_started);
        Ok(result?.map(|payload| {
            let mut hydrated = (*entry).clone();
            hydrated.payload = Some(payload);
            hydrated
        }))
    }

    pub(in crate::buffer::commit_log) fn lookup_hydrated_range_interned(
        &self,
        vid: &Arc<str>,
        start_lba: Lba,
        lba_count: u32,
    ) -> OnyxResult<Vec<Option<PendingEntry>>> {
        if !self.pending_range_maybe_contains_interned(vid, start_lba, lba_count) {
            if let Some(metrics) = self.metrics.get() {
                metrics
                    .buffer_lookup_index_ns
                    .fetch_add(Self::elapsed_ns(Instant::now()), Ordering::Relaxed);
            }
            return Ok(vec![None; lba_count as usize]);
        }
        self.lookup_hydrated_range_indexed(vid, start_lba, lba_count)
    }

    /// [`Self::lookup_hydrated_range_interned`] appended to `out`: the common
    /// no-pending-entry range costs no allocation of its own.
    pub(in crate::buffer::commit_log) fn lookup_hydrated_range_interned_into(
        &self,
        vid: &Arc<str>,
        start_lba: Lba,
        lba_count: u32,
        out: &mut Vec<Option<PendingEntry>>,
    ) -> OnyxResult<()> {
        if !self.pending_range_maybe_contains_interned(vid, start_lba, lba_count) {
            if let Some(metrics) = self.metrics.get() {
                metrics
                    .buffer_lookup_index_ns
                    .fetch_add(Self::elapsed_ns(Instant::now()), Ordering::Relaxed);
            }
            out.resize(out.len() + lba_count as usize, None);
            return Ok(());
        }
        out.extend(self.lookup_hydrated_range_indexed(vid, start_lba, lba_count)?);
        Ok(())
    }

    fn lookup_hydrated_range_indexed(
        &self,
        vid: &Arc<str>,
        start_lba: Lba,
        lba_count: u32,
    ) -> OnyxResult<Vec<Option<PendingEntry>>> {
        let mut indexed = Vec::with_capacity(lba_count as usize);
        let index_started = Instant::now();
        for i in 0..lba_count {
            let lba = Lba(start_lba.0 + i as u64);
            let entry = self
                .lba_index
                .get(&LbaKey {
                    vol_id: vid.clone(),
                    lba,
                })
                .map(|entry_ref| entry_ref.value().clone());
            indexed.push(entry);
        }
        let index_elapsed = Self::elapsed_ns(index_started);
        if let Some(metrics) = self.metrics.get() {
            metrics
                .buffer_lookup_index_ns
                .fetch_add(index_elapsed, Ordering::Relaxed);
        }

        let mut payloads: HashMap<u64, Payload> = HashMap::new();
        let mut missing = Vec::new();
        let mut seen_missing = HashSet::new();
        for entry in indexed.iter().flatten() {
            if let Some(payload) = entry.payload.clone() {
                payloads.entry(entry.seq).or_insert(payload);
            } else if seen_missing.insert(entry.seq) {
                missing.push(entry.clone());
            }
        }
        let (read, unreadable) = self.hydrate_missing_payloads_batched(&missing, true);
        if let Some((_, error)) = unreadable.into_iter().next() {
            return Err(error);
        }
        payloads.extend(read);

        let mut out = Vec::with_capacity(indexed.len());
        for entry in indexed {
            let Some(entry) = entry else {
                out.push(None);
                continue;
            };
            if let Some(payload) = payloads.get(&entry.seq) {
                let mut hydrated = (*entry).clone();
                hydrated.payload = Some(payload.clone());
                out.push(Some(hydrated));
            } else {
                out.push(None);
            }
        }
        Ok(out)
    }

    /// Remove LBA index entries for a range so reads see unmapped immediately.
    /// Does not remove pending_entries (flusher handles stale entries gracefully).

    pub(super) fn pending_to_buffer_entry(pending: &PendingEntry) -> BufferEntry {
        BufferEntry {
            seq: pending.seq,
            vol_id: pending.vol_id.clone(),
            start_lba: pending.start_lba,
            lba_count: pending.lba_count,
            payload_crc32: pending.payload_crc32,
            flushed: false,
            vol_created_at: pending.vol_created_at,
            payload: pending
                .payload
                .clone()
                .unwrap_or_else(|| Payload::from(Vec::new())),
        }
    }

    pub(super) fn pending_with_payload_to_buffer_entry(
        pending: &PendingEntry,
        payload: Payload,
    ) -> BufferEntry {
        BufferEntry {
            seq: pending.seq,
            vol_id: pending.vol_id.clone(),
            start_lba: pending.start_lba,
            lba_count: pending.lba_count,
            payload_crc32: pending.payload_crc32,
            flushed: false,
            vol_created_at: pending.vol_created_at,
            payload,
        }
    }

    pub(in crate::buffer::commit_log) fn pending_entry(&self, seq: u64) -> Option<BufferEntry> {
        let entry = self.pending_entries.get(&seq)?;
        if let Some(payload) = entry.payload.clone() {
            return Some(Self::pending_with_payload_to_buffer_entry(&entry, payload));
        }
        Some(Self::pending_to_buffer_entry(&entry))
    }

    pub(in crate::buffer::commit_log) fn pending_entry_arc(
        &self,
        seq: u64,
    ) -> Option<Arc<PendingEntry>> {
        self.pending_entries
            .get(&seq)
            .map(|entry| entry.value().clone())
    }

    pub(in crate::buffer::commit_log) fn evicted_pending_entry(
        pending: &PendingEntry,
    ) -> Arc<PendingEntry> {
        Arc::new(PendingEntry {
            seq: pending.seq,
            vol_id: pending.vol_id.clone(),
            start_lba: pending.start_lba,
            lba_count: pending.lba_count,
            payload_crc32: pending.payload_crc32,
            vol_created_at: pending.vol_created_at,
            relocation_source: pending.relocation_source,
            payload: None,
            disk_offset: pending.disk_offset,
            disk_len: pending.disk_len,
            enqueued_at: pending.enqueued_at,
            durability_advanced_at_ns: AtomicU64::new(
                pending.durability_advanced_at_ns.load(Ordering::Relaxed),
            ),
            superseded_ranges: pending.superseded_ranges.clone(),
        })
    }

    pub(in crate::buffer::commit_log) fn replace_pending_entry_if_current(
        &self,
        expected: &Arc<PendingEntry>,
        replacement: Arc<PendingEntry>,
    ) -> bool {
        let Some(mut current) = self.pending_entries.get_mut(&expected.seq) else {
            return false;
        };
        if !Arc::ptr_eq(&*current, expected) {
            return false;
        }
        *current = replacement;
        true
    }

    pub(super) fn replace_lba_index_if_current(
        &self,
        expected: &Arc<PendingEntry>,
        replacement: &Arc<PendingEntry>,
    ) {
        let vid = self.intern_vol_id(&expected.vol_id);
        for i in 0..expected.lba_count {
            let key = LbaKey {
                vol_id: vid.clone(),
                lba: Lba(expected.start_lba.0 + i as u64),
            };
            if let Some(mut current) = self.lba_index.get_mut(&key) {
                if Arc::ptr_eq(&*current, expected) {
                    *current = replacement.clone();
                }
            }
        }
    }

    /// Return a detached PendingEntry with payload hydrated from the buffer
    /// device. The flusher only needs a transient payload copy to build
    /// CoalesceUnits; installing that copy back into pending_entries/lba_index
    /// makes the coalescer contend with foreground read lookups and can stall
    /// the whole flush pipeline under buffered-read pressure.

    pub(in crate::buffer::commit_log) fn pending_entry_arc_hydrated(
        &self,
        seq: u64,
    ) -> Option<Arc<PendingEntry>> {
        let entry_ref = self.pending_entries.get(&seq)?;
        let entry = entry_ref.value().clone();
        if entry.payload.is_some() {
            return Some(entry);
        }
        drop(entry_ref);
        // payload=None means crash-recovered entry: lazy-hydrate from LV2,
        // returning a detached PendingEntry so the indices stay payload-less
        // and read budget is unbounded only for the call's lifetime.
        let payload = self.read_back(entry.as_ref()).ok()??;
        let mut hydrated = (*entry).clone();
        hydrated.payload = Some(payload);
        Some(Arc::new(hydrated))
    }

    /// The entries with their payloads, and the seqs of those that could not be
    /// read and stay pending. Entries that have left the ring are in neither.
    pub(in crate::buffer::commit_log) fn pending_entry_arcs_hydrated(
        &self,
        entries: Vec<Arc<PendingEntry>>,
    ) -> (Vec<Arc<PendingEntry>>, Vec<u64>) {
        if entries.is_empty() {
            return (entries, Vec::new());
        }

        let hydrate_started = Instant::now();
        let total_entries = entries.len() as u64;
        let mut memory_entries = 0u64;
        let mut payloads: HashMap<u64, Payload> = HashMap::with_capacity(entries.len());
        let mut missing = Vec::new();
        let mut seen_missing = HashSet::new();
        for entry in &entries {
            if let Some(payload) = entry.payload.clone() {
                memory_entries += 1;
                payloads.entry(entry.seq).or_insert(payload);
            } else if seen_missing.insert(entry.seq) {
                missing.push(entry.clone());
            }
        }
        let disk_entries = missing.len() as u64;
        let (read, unreadable) = self.hydrate_missing_payloads_batched(&missing, false);
        payloads.extend(read);

        if let Some(metrics) = self.metrics.get() {
            metrics
                .buffer_coalesce_hydrate_ns
                .fetch_add(Self::elapsed_ns(hydrate_started), Ordering::Relaxed);
            metrics
                .buffer_coalesce_hydrate_ops
                .fetch_add(1, Ordering::Relaxed);
            metrics
                .buffer_coalesce_hydrate_entries
                .fetch_add(total_entries, Ordering::Relaxed);
            metrics
                .buffer_coalesce_hydrate_memory_entries
                .fetch_add(memory_entries, Ordering::Relaxed);
            metrics
                .buffer_coalesce_hydrate_disk_entries
                .fetch_add(disk_entries, Ordering::Relaxed);
        }

        let mut hydrated = Vec::with_capacity(entries.len());
        for entry in entries {
            if entry.payload.is_some() {
                hydrated.push(entry);
            } else if let Some(payload) = payloads.get(&entry.seq) {
                let mut with_payload = entry.as_ref().clone();
                with_payload.payload = Some(payload.clone());
                hydrated.push(Arc::new(with_payload));
            }
        }
        let unreadable = unreadable.into_iter().map(|(seq, _)| seq).collect();
        (hydrated, unreadable)
    }

    pub(in crate::buffer::commit_log) fn pending_entries_snapshot(&self) -> Vec<BufferEntry> {
        self.pending_entries
            .iter()
            .map(|entry| Self::pending_to_buffer_entry(&entry))
            .collect()
    }

    pub(in crate::buffer::commit_log) fn pending_entries_arc_snapshot(
        &self,
    ) -> Vec<Arc<PendingEntry>> {
        self.pending_entries
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }
}
