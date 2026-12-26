//! What recovery makes of a log on a mirror whose copies are not the same, or damaged.
//! (`crash_model` does the same at random; here each case is spelled out.)

use super::*;

const SLOT: u64 = BLOCK_SIZE as u64;
const LINKED: LinkedFrom = LinkedFrom { key: 77, seq: 1 };

struct Mirror {
    copies: Mutex<[Vec<u8>; 2]>,
    /// The copy that reads go to as long as nobody asks for a certain one.
    preferred: usize,
    /// Whether the disk with this block of this copy is gone.
    gone: Mutex<fn(usize, u64) -> bool>,
    /// Blocks that give an error, in the preferred copy as well as if asked for.
    unreadable: Vec<(usize, u64)>,
    flush: Mutex<Flush>,
}

#[derive(Clone, Copy, PartialEq)]
enum Flush {
    Works,
    /// Until it is changed.
    Hangs,
    Broken,
}

impl Mirror {
    fn new(size: u64) -> Self {
        let copy = vec![0u8; size as usize];
        Self {
            copies: Mutex::new([copy.clone(), copy]),
            preferred: 0,
            gone: Mutex::new(|_, _| false),
            unreadable: Vec::new(),
            flush: Mutex::new(Flush::Works),
        }
    }

    fn set_flush(&self, flush: Flush) {
        *self.flush.lock().unwrap() = flush;
    }

    fn change(&self, copies: &[usize], offset: u64, change: impl Fn(&mut [u8])) {
        for copy in copies {
            change(&mut self.copies.lock().unwrap()[*copy][offset as usize..]);
        }
    }
}

impl BlockBackend for Mirror {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> OnyxResult<()> {
        for (at, block) in (offset..).step_by(SLOT as usize).zip(buf.chunks_mut(SLOT as usize)) {
            if self.read_copy(self.preferred, block, at).is_err() {
                self.read_copy(1 - self.preferred, block, at)?;
            }
        }
        Ok(())
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> OnyxResult<()> {
        self.change(&[0, 1], offset, |copy| copy[..buf.len()].copy_from_slice(buf));
        Ok(())
    }

    fn flush(&self) -> OnyxResult<()> {
        while *self.flush.lock().unwrap() == Flush::Hangs {
            thread::sleep(Duration::from_millis(1));
        }
        if self.flush_is_broken() {
            return Err(OnyxError::Io(std::io::Error::other("an earlier flush failed")));
        }
        Ok(())
    }

    fn flush_is_broken(&self) -> bool {
        *self.flush.lock().unwrap() == Flush::Broken
    }

    fn size(&self) -> u64 {
        self.copies.lock().unwrap()[0].len() as u64
    }

    fn copies(&self) -> usize {
        2
    }

    fn read_copy(&self, copy: usize, buf: &mut [u8], offset: u64) -> OnyxResult<()> {
        let (gone, copies) = (self.gone.lock().unwrap(), self.copies.lock().unwrap());
        for (block, buf) in (offset / SLOT..).zip(buf.chunks_mut(SLOT as usize)) {
            let copy = if gone(copy, block) { 1 - copy } else { copy };
            if self.unreadable.contains(&(copy, block)) {
                return Err(OnyxError::Io(std::io::Error::other("medium error")));
            }
            buf.copy_from_slice(&copies[copy][(block * SLOT) as usize..][..buf.len()]);
        }
        Ok(())
    }
}

/// A ring of `SLOTS` blocks with entries of two: the header and one of data.
struct Ring {
    device: Mirror,
    checkpoint: ShardCheckpoint,
}

const SLOTS: u64 = 20;
const BOTH: &[usize] = &[0, 1];

/// `blocks` of data for address `seq`, all of them `seq`.
fn encoded(at: u64, seq: u64, link: Option<EntryLink>, blocks: u32) -> Vec<u8> {
    let data = vec![seq as u8; (blocks * BLOCK_SIZE) as usize];
    let crc = crc32fast::hash(&data);
    let mut slot =
        BufferEntry::encode(seq, "ring", Lba(seq), blocks, crc, false, 1, &data).unwrap();
    if let Some(link) = link {
        link.write(LINKED.key, seq, at * SLOT, &mut slot);
    }
    slot
}

impl Ring {
    /// Entries 1, 2, ... one behind the other from slot 0 on, each written when all before it
    /// had been acknowledged. The checkpoint counts the first `counted`.
    fn new(entries: u64, counted: u64) -> Self {
        let checkpoint = ShardCheckpoint {
            head_offset: counted * 2 * SLOT,
            tail_offset: 0,
            max_seq: counted,
            used_bytes: counted * 2 * SLOT,
            tail_seq: 1,
            head_seq: counted,
            acknowledged_seq: counted,
            linked: LINKED,
        };
        let ring = Self { device: Mirror::new(SLOTS * SLOT), checkpoint };
        for seq in 1..=entries {
            ring.put(BOTH, (seq - 1) * 2, seq, seq - 1, seq - 1);
        }
        ring
    }

    fn put(&self, copies: &[usize], at: u64, seq: u64, previous: u64, acknowledged: u64) {
        let slot = encoded(at, seq, Some(EntryLink { previous, acknowledged }), 1);
        self.device.change(copies, at * SLOT, |copy| copy[..slot.len()].copy_from_slice(&slot));
    }

    fn erase(&self, copies: &[usize], at: u64) {
        self.device.change(copies, at * SLOT, |copy| copy[..BLOCK_SIZE as usize].fill(0));
    }

    fn recover(&self) -> (Vec<u64>, ScanResult) {
        let pending_entries = fast_dashmap(DASHMAP_SHARDS);
        let scan = BufferShard::rebuild_indices_guided(
            &self.device,
            SLOTS * SLOT,
            &self.checkpoint,
            &fast_dashmap(DASHMAP_SHARDS),
            &fast_dashmap(DASHMAP_SHARDS),
            &fast_dashmap(DASHMAP_SHARDS),
            &pending_entries,
            &AtomicU64::new(0),
        )
        .unwrap();
        let mut seqs: Vec<u64> = pending_entries.iter().map(|entry| *entry.key()).collect();
        seqs.sort_unstable();
        (seqs, scan)
    }

    /// Recovers, brings the device in line, and checks that both copies then have all of it.
    fn recover_and_settle(&mut self) -> (Vec<u64>, LogDamage) {
        let (seqs, scan) = self.recover();
        BufferShard::settle_device(&self.device, LINKED, &scan).unwrap();
        for preferred in [0, 1] {
            self.device.preferred = preferred;
            let (again, scan) = self.recover();
            assert_eq!(again, seqs);
            assert!(scan.damage.restored.is_empty(), "{:?}", scan.damage);
        }
        (seqs, scan.damage)
    }
}

fn damage(restored: &[u64], damaged: &[u64], lost: &[u64]) -> LogDamage {
    LogDamage { restored: restored.iter().copied().collect(), damaged: damaged.into(), lost: lost.into() }
}

#[test]
fn an_entry_damaged_in_one_copy_comes_from_the_other() {
    // Entries 1 to 3 are counted by the checkpoint, 4 to 6 are behind it.
    for seq in [2, 5] {
        for bad in [0, 1] {
            // Its header, its data, or its link.
            for at in [20, BLOCK_SIZE as usize + 20, 2 * BLOCK_SIZE as usize - 10] {
                let mut ring = Ring::new(6, 3);
                ring.device.preferred = bad;
                ring.device.change(&[bad], (seq - 1) * 2 * SLOT, |slot| slot[at] ^= 1);
                let (seqs, found) = ring.recover_and_settle();
                assert_eq!(seqs, [1, 2, 3, 4, 5, 6]);
                assert_eq!(found, damage(&[seq], &[], &[]), "copy {bad}, byte {at}");
            }
        }
    }
}

#[test]
fn an_unreadable_block_of_one_copy_comes_from_the_other() {
    // Two blocks in one copy; and the header in one, the data in the other.
    for unreadable in [[(0, 3), (0, 8)], [(0, 8), (1, 9)]] {
        let mut ring = Ring::new(6, 3);
        ring.device.unreadable = unreadable.to_vec();
        let (seqs, scan) = ring.recover();
        assert_eq!(seqs, [1, 2, 3, 4, 5, 6]);
        assert_eq!(scan.damage, damage(&[5], &[], &[]));
        BufferShard::settle_device(&ring.device, LINKED, &scan).unwrap();
        ring.device.unreadable.clear();
        assert_eq!(ring.recover().1.damage, LogDamage::default());
    }
}

#[test]
fn a_missing_disk_is_no_damage() {
    // Either copy, one disk of each, which leaves no copy complete, and a disk whose part
    // of the second row, from block 11 on, belongs to the other copy.
    let gone: [fn(usize, u64) -> bool; 4] = [
        |copy, _| copy == 0,
        |copy, _| copy == 1,
        |copy, block| copy as u64 == block % 2,
        |copy, block| copy == usize::from(block >= 11),
    ];
    for gone in gone {
        let ring = Ring::new(6, 3);
        *ring.device.gone.lock().unwrap() = gone;
        for (copy, image) in ring.device.copies.lock().unwrap().iter_mut().enumerate() {
            for (block, data) in image.chunks_mut(SLOT as usize).enumerate() {
                if gone(copy, block as u64) {
                    data.fill(0);
                }
            }
        }
        let (seqs, scan) = ring.recover();
        assert_eq!(seqs, [1, 2, 3, 4, 5, 6]);
        assert_eq!(scan.damage, LogDamage::default());
        assert_eq!(scan.rewrite.iter().map(|entry| entry.seq).collect::<Vec<_>>(), [6]);
    }
}

#[test]
fn an_entry_whose_data_is_gone_stays_as_unreadable() {
    for seq in [2, 5] {
        let mut ring = Ring::new(6, 3);
        ring.device.change(BOTH, ((seq - 1) * 2 + 1) * SLOT, |data| data[20] ^= 1);
        let (seqs, found) = ring.recover_and_settle();
        assert_eq!(seqs, [1, 2, 3, 4, 5, 6]);
        assert_eq!(found, damage(&[], &[seq], &[]));
    }
}

#[test]
fn an_entry_that_is_gone_is_missed_and_costs_no_other() {
    for seq in [2, 5] {
        let mut ring = Ring::new(6, 3);
        ring.erase(BOTH, (seq - 1) * 2);
        let (seqs, found) = ring.recover_and_settle();
        assert_eq!(seqs, (1..=6).filter(|at| *at != seq).collect::<Vec<_>>());
        assert_eq!(found, damage(&[], &[], &[seq]));
    }
    // The last one of the checkpoint, and nothing behind it: only the checkpoint knows.
    let mut ring = Ring::new(3, 3);
    ring.erase(BOTH, 4);
    assert_eq!(ring.recover_and_settle(), (vec![1, 2], damage(&[], &[], &[3])));
}

/// Entries 5 and 6 are both gone, and so is the link of 7, which was not acknowledged. That
/// of 8 names 7 only, but it also tells that 6 was there.
#[test]
fn the_last_acknowledged_entry_is_missed_too() {
    let mut ring = Ring::new(6, 3);
    ring.erase(BOTH, 8);
    ring.erase(BOTH, 10);
    ring.put(BOTH, 14, 8, 7, 6);
    let (seqs, found) = ring.recover_and_settle();
    assert_eq!(seqs, [1, 2, 3, 4, 8]);
    assert_eq!(found, damage(&[], &[], &[6]));
}

/// Its link was the only one to tell what was before it.
#[test]
fn an_entry_without_its_link_is_kept_and_reported() {
    let mut ring = Ring::new(6, 3);
    ring.device.change(BOTH, 10 * SLOT - 10, |link| link[0] ^= 1);
    let (seqs, found) = ring.recover_and_settle();
    assert_eq!(seqs, [1, 2, 3, 4, 5, 6]);
    assert_eq!(found, damage(&[], &[], &[5]));
}

/// Entries 4 to 7 were on their way together. What got to a disk stays, and what did not is
/// no loss: nobody was told of it.
#[test]
fn what_was_on_its_way_is_kept_without_an_alarm() {
    let mut ring = Ring::new(3, 3);
    ring.put(&[0], 6, 4, 3, 3);
    // 5 is nowhere, of 6 there is only the header, 7 is in one copy.
    ring.put(BOTH, 10, 6, 5, 3);
    ring.device.change(BOTH, 11 * SLOT, |data| data[..BLOCK_SIZE as usize].fill(9));
    ring.put(&[1], 12, 7, 6, 3);
    let (seqs, scan) = ring.recover();
    assert_eq!(seqs, [1, 2, 3, 4, 7]);
    assert_eq!(scan.damage, LogDamage::default());
    BufferShard::settle_device(&ring.device, LINKED, &scan).unwrap();

    // By the next crash all of them are acknowledged, and one more behind them.
    ring.put(BOTH, 14, 8, 7, 7);
    for preferred in [0, 1] {
        ring.device.preferred = preferred;
        let (seqs, scan) = ring.recover();
        assert_eq!(seqs, [1, 2, 3, 4, 7, 8]);
        assert_eq!(scan.damage, LogDamage::default());
    }
}

/// One entry on its way got to the first copy, and what it was written over is still in the
/// second one: entry 1, longer than it, across the start of the next one.
#[test]
fn a_write_of_which_each_copy_has_a_part_does_not_come_back() {
    let mut ring = Ring::new(5, 3);
    // Entries 4 and 5 were on their way, and nobody was told that they are there.
    ring.put(BOTH, 8, 5, 4, 3);
    ring.erase(&[0], 7);
    ring.erase(&[1], 6);
    let (seqs, found) = ring.recover_and_settle();
    assert_eq!(seqs, [1, 2, 3, 5]);
    assert_eq!(found, damage(&[], &[], &[]));
    // A read of both blocks may take one from each copy.
    for copy in &*ring.device.copies.lock().unwrap() {
        assert_eq!(BufferEntry::claimed_seq(&copy[6 * SLOT as usize..]), None);
    }
}

#[test]
fn an_old_entry_in_one_copy_does_not_hide_a_new_one_in_the_other() {
    let ring = Ring::new(0, 3);
    let slot = encoded(6, 4, Some(EntryLink { previous: 3, acknowledged: 0 }), 3);
    ring.device.change(BOTH, 6 * SLOT, |copy| copy[..slot.len()].copy_from_slice(&slot));
    // A lap later: 9 in front of it is nowhere, 10 is in one copy.
    ring.put(&[0], 8, 10, 9, 8);
    let (seqs, scan) = ring.recover();
    // The space of the old one had been freed before 10 went there.
    assert_eq!(seqs, [10]);
    assert_eq!((scan.head_offset, scan.max_seq), (10 * SLOT, 10));
}

/// More than a lap since the last checkpoint: the newest entry is in front of older ones.
#[test]
fn recovery_goes_on_behind_the_newest_entry() {
    let mut ring = Ring::new(10, 0);
    ring.checkpoint.max_seq = 1;
    ring.checkpoint.head_seq = 0;
    ring.checkpoint.acknowledged_seq = 0;
    for seq in 11..=13 {
        ring.put(BOTH, (seq - 11) * 2, seq, seq - 1, seq - 1);
    }
    let (seqs, scan) = ring.recover();
    assert_eq!(seqs, (4..=13).collect::<Vec<_>>());
    assert_eq!((scan.tail_offset, scan.head_offset), (6 * SLOT, 6 * SLOT));
    assert_eq!(scan.used_bytes, SLOTS * SLOT);
}

/// User data may look like an entry, and be where recovery looks for one: in what is left of
/// an older entry, at a place that belongs to the log or behind its end.
#[test]
fn user_data_that_looks_like_an_entry_is_not_believed() {
    let mut ring = Ring::new(6, 3);
    ring.erase(BOTH, 2);
    let link = EntryLink { previous: 1, acknowledged: 1000 };
    let mut other_key = encoded(14, 8, None, 1);
    link.write(LINKED.key + 1, 8, 14 * SLOT, &mut other_key);
    for (at, forged) in [
        (2, encoded(2, 3, None, 1)),
        (12, encoded(12, 7, None, 1)),
        (14, other_key),
        // Another one of the log's own entries, somewhere else.
        (16, encoded(4, 9, Some(link), 1)),
    ] {
        ring.device.change(BOTH, at * SLOT, |copy| copy[..forged.len()].copy_from_slice(&forged));
    }
    let (seqs, found) = ring.recover_and_settle();
    assert_eq!(seqs, [1, 3, 4, 5, 6]);
    assert_eq!(found, damage(&[], &[], &[2]));
}

/// The data of an entry may be an entry itself. Whatever it claims, it stays as it is, and
/// so do the sequence numbers.
#[test]
fn an_entry_inside_of_an_entry_is_left_alone() {
    for linked in [LINKED, LinkedFrom::default()] {
        let mut ring = Ring::new(0, 3);
        ring.checkpoint.linked = linked;
        ring.checkpoint.acknowledged_seq = 0;
        ring.checkpoint.max_seq = 3;
        let inner = encoded(0, 1 << 40, None, 1);
        let mut data = vec![0u8; 4 * BLOCK_SIZE as usize];
        // The header and the name of the outer one take 52 bytes. The first of the two is an
        // entry, and the second one only has the header of one.
        data[BLOCK_SIZE as usize - 52..][..inner.len()].copy_from_slice(&inner);
        data[3 * BLOCK_SIZE as usize - 52..][..100].copy_from_slice(&inner[..100]);
        let crc = crc32fast::hash(&data);
        for (at, seq) in [(0, 1), (6, 4)] {
            let mut slot =
                BufferEntry::encode(seq, "ring", Lba(seq), 4, crc, false, 1, &data).unwrap();
            if linked.key != 0 {
                EntryLink { previous: seq / 4, acknowledged: 0 }.write(
                    linked.key,
                    seq,
                    at * SLOT,
                    &mut slot,
                );
            }
            ring.device
                .change(BOTH, at * SLOT, |copy| copy[..slot.len()].copy_from_slice(&slot));
        }
        // One copy of entry 4 has another first block, so that recovery looks inside of it.
        ring.device.change(&[1], 6 * SLOT, |copy| copy[..BLOCK_SIZE as usize].fill(1));
        let before = ring.device.copies.lock().unwrap()[0].clone();
        let (seqs, scan) = ring.recover();
        assert_eq!(seqs, [1, 4]);
        assert_eq!((scan.max_seq, &scan.erase), (4, &vec![]));
        BufferShard::settle_device(&ring.device, linked, &scan).unwrap();
        assert!(ring.device.copies.lock().unwrap()[0] == before);
    }
}

/// A log of a version without links, opened by this one: its entries have none.
#[test]
fn entries_from_before_the_first_link_are_believed() {
    let mut ring = Ring::new(0, 3);
    ring.checkpoint.linked.seq = 3;
    for seq in 1..=2 {
        let slot = encoded((seq - 1) * 2, seq, None, 1);
        ring.device
            .change(BOTH, (seq - 1) * 2 * SLOT, |copy| copy[..slot.len()].copy_from_slice(&slot));
    }
    ring.put(BOTH, 4, 3, 0, 2);
    assert_eq!(ring.recover_and_settle(), (vec![1, 2, 3], LogDamage::default()));
}

/// Every way to damage up to three of the blocks that four acknowledged entries have in the
/// two copies. What one copy has all of is recovered, and what is gone is reported if any
/// entry or the checkpoint still knows that it was acknowledged.
#[test]
fn no_damage_is_silent() {
    let changes: [fn(&mut [u8]); 4] = [
        |block| block.fill(0),
        |block| block[20] ^= 1,
        |block| block[BLOCK_SIZE as usize - 10] ^= 1,
        |block| block.fill(0xAA),
    ];
    const BLOCKS: usize = 4 * 2 * 2;
    let mut cases = 0;
    // Zeros in place of a block of zeros leave the data as it was, without the link.
    for (data, counted) in [(7, 0), (0, 0), (7, 2), (0, 2)] {
        let four = Four::new(data, counted);
        let intact = four.ring.device.copies.lock().unwrap().clone();
        for chosen in (0u32..1 << BLOCKS).filter(|chosen| chosen.count_ones() <= 3) {
            let chosen: Vec<usize> = (0..BLOCKS).filter(|at| chosen & (1 << at) != 0).collect();
            for kinds in 0..changes.len().pow(chosen.len() as u32) {
                *four.ring.device.copies.lock().unwrap() = intact.clone();
                let mut damage = Vec::new();
                for (nth, at) in chosen.iter().enumerate() {
                    let kind = kinds / changes.len().pow(nth as u32) % changes.len();
                    damage.push((at % 2, at / 2, kind));
                    four.ring.device.change(&[at % 2], (at / 2) as u64 * SLOT, |bytes| {
                        changes[kind](&mut bytes[..BLOCK_SIZE as usize])
                    });
                }
                four.check(&format!("data {data}, counted {counted}, damage {damage:?}"));
                cases += 1;
            }
        }
    }
    assert!(cases > 100_000, "{cases}");
}

/// Entries 11 to 14 in a log whose seqs before were lost, each written when all before it
/// had been acknowledged.
struct Four {
    ring: Ring,
}

impl Four {
    const SEQS: std::ops::RangeInclusive<u64> = 11..=14;

    fn new(data: u8, counted: u64) -> Self {
        let checkpoint = ShardCheckpoint {
            head_offset: counted * 2 * SLOT,
            tail_offset: 0,
            max_seq: 10 + counted,
            used_bytes: counted * 2 * SLOT,
            tail_seq: if counted > 0 { 11 } else { 0 },
            head_seq: 10 + counted,
            acknowledged_seq: if counted > 0 { 10 + counted } else { 0 },
            linked: LINKED,
        };
        let ring = Ring { device: Mirror::new(SLOTS * SLOT), checkpoint };
        for seq in Self::SEQS {
            let data = vec![data; BLOCK_SIZE as usize];
            let crc = crc32fast::hash(&data);
            let mut slot =
                BufferEntry::encode(seq, "ring", Lba(seq), 1, crc, false, 1, &data).unwrap();
            let before = if seq == 11 { 0 } else { seq - 1 };
            let link = EntryLink { previous: before, acknowledged: before };
            link.write(LINKED.key, seq, Self::offset(seq), &mut slot);
            ring.device.write_at(&slot, Self::offset(seq)).unwrap();
        }
        Self { ring }
    }

    fn offset(seq: u64) -> u64 {
        (seq - 11) * 2 * SLOT
    }

    fn check(&self, case: &str) {
        let copies = self.ring.device.copies.lock().unwrap().clone();
        let slot = |copy: &'_ Vec<u8>, seq| {
            copy[Self::offset(seq) as usize..][..2 * SLOT as usize].to_vec()
        };
        let whole = |copy: &Vec<u8>, seq| {
            BufferEntry::from_bytes(&slot(copy, seq)).is_some_and(|entry| entry.seq == seq)
        };
        let link = |copy: &Vec<u8>, seq| {
            let slot = slot(copy, seq);
            BufferEntry::from_intact_header(&slot).filter(|(entry, _)| entry.seq == seq)?;
            EntryLink::read(LINKED.key, seq, Self::offset(seq), &slot)
        };
        let links = Self::SEQS.flat_map(|seq| [link(&copies[0], seq), link(&copies[1], seq)]);
        let known = links
            .flatten()
            .map(|link| link.acknowledged)
            .fold(self.ring.checkpoint.acknowledged_seq, u64::max);

        let (seqs, scan) = self.ring.recover();
        let case = format!("{case}: recovered {seqs:?}, {:?}", scan.damage);
        for seq in Self::SEQS {
            let there = seqs.contains(&seq);
            let reported = scan.damage.damaged.contains(&seq) || scan.damage.lost.contains(&seq);
            if copies.iter().any(|copy| whole(copy, seq) && link(copy, seq).is_some()) {
                assert!(there && !reported, "{seq} is there; {case}");
            } else if there {
                let readable = copies.iter().any(|copy| whole(copy, seq));
                assert!(readable || reported, "{seq} cannot be read; {case}");
            } else {
                let silent = scan.damage.lost.is_empty();
                assert!(!silent || seq > known, "{seq} of {known} is gone; {case}");
            }
        }
        BufferShard::settle_device(&self.ring.device, LINKED, &scan)
            .unwrap_or_else(|error| panic!("{error}; {case}"));
    }
}

fn open(device: &Arc<Mirror>) -> OnyxResult<WriteBufferPool> {
    open_shards(device, 2)
}

fn open_shards(device: &Arc<Mirror>, shards: usize) -> OnyxResult<WriteBufferPool> {
    WriteBufferPool::open_with_options_full_and_limits(
        device.clone(),
        Duration::ZERO,
        shards,
        16,
        Duration::from_secs(5),
        0,
        None,
        BufferRuntimeLimits::default(),
    )
}

fn written(pool: &WriteBufferPool, lbas: std::ops::Range<u64>) -> Vec<u64> {
    let write = |lba: u64| {
        // One shard after the other.
        let data = vec![lba as u8 + 1; BLOCK_SIZE as usize];
        pool.append("volume", Lba(lba * 256), 1, &data, 1).unwrap()
    };
    lbas.map(write).collect()
}

fn read(pool: &WriteBufferPool, lba: u64) -> OnyxResult<Option<u8>> {
    let entry = pool.lookup("volume", Lba(lba * 256))?;
    Ok(entry.map(|entry| entry.payload.unwrap()[0]))
}

/// The pages in front of the ring are read from every copy too.
#[test]
fn a_page_damaged_in_one_copy_comes_from_the_other() {
    let device = Arc::new(Mirror::new(200 * SLOT));
    let pool = open(&device).unwrap();
    written(&pool, 0..10);
    pool.persist_checkpoints().unwrap();
    drop(pool);
    for page in 0..3 {
        for bad in [0, 1] {
            device.change(&[bad], page * SLOT, |page| page[..BLOCK_SIZE as usize].fill(0x5A));
            let pool = open(&device).unwrap();
            pool.settle_recovery(0).unwrap();
            for lba in 0..10 {
                assert_eq!(read(&pool, lba).unwrap(), Some(lba as u8 + 1), "page {page} {bad}");
            }
            let shards = pool.shard_snapshots();
            assert!(shards.iter().all(|shard| shard.lost_entries + shard.restored_entries == 0));
            drop(pool);
        }
    }
    let copies = device.copies.lock().unwrap();
    assert_eq!(copies[0][..BLOCK_SIZE as usize], copies[1][..BLOCK_SIZE as usize]);
}

/// No page reads as something else because one of its bytes has changed.
#[test]
fn every_byte_of_a_page_is_protected() {
    let checkpoint = ShardCheckpoint {
        head_offset: 8 * SLOT,
        tail_offset: 2 * SLOT,
        max_seq: 90,
        used_bytes: 6 * SLOT,
        tail_seq: 80,
        head_seq: 91,
        acknowledged_seq: 89,
        linked: LINKED,
    };
    let old = ShardCheckpoint {
        tail_seq: 0,
        head_seq: 0,
        acknowledged_seq: 0,
        linked: LinkedFrom::default(),
        ..checkpoint
    };
    let superblock = GlobalSuperblock::new(2);
    let marker = LayoutMigrationMarker::new(2, 90);
    let packed = PackedCheckpointTable::new(3, vec![checkpoint, old]).unwrap();
    type Page = [u8; BLOCK_SIZE as usize];
    fn check<T: std::fmt::Debug>(page: Page, decode: impl Fn(&Page) -> Option<T>) {
        let right = format!("{:?}", decode(&page).unwrap());
        for byte in 0..page.len() {
            for bit in 0..8 {
                let mut changed = page;
                changed[byte] ^= 1 << bit;
                if let Some(read) = decode(&changed) {
                    assert_eq!(format!("{read:?}"), right, "byte {byte} bit {bit}");
                }
            }
        }
    }
    check(superblock.encode(), GlobalSuperblock::decode);
    check(marker.encode(), LayoutMigrationMarker::decode);
    check(marker.encode_checkpoint(), LayoutMigrationMarker::decode_checkpoint);
    check(checkpoint.encode(), ShardCheckpoint::decode);
    check(packed.encode(), PackedCheckpointTable::decode);
    // As older versions write it: without links, and before that without the two seqs.
    for (written, old) in [(64, ShardCheckpoint { tail_seq: 80, head_seq: 91, ..old }), (44, old)] {
        let mut page = old.encode();
        page[written..].fill(0);
        check(page, ShardCheckpoint::decode);
        assert_eq!(ShardCheckpoint::decode(&page), Some(old));
    }
}

/// Whichever byte of the pages it is: with one copy damaged nothing is missing, with both
/// the log does not open, or it has everything nevertheless.
#[test]
fn a_changed_byte_in_a_page_is_noticed() {
    for shards in [1, 2] {
        let device = Arc::new(Mirror::new(200 * SLOT));
        let pool = open_shards(&device, shards).unwrap();
        written(&pool, 0..10);
        pool.persist_checkpoints().unwrap();
        drop(pool);
        let intact = device.copies.lock().unwrap().clone();
        let mut refused = 0;
        for page in 0..=shards as u64 {
            for byte in [0, 5, 8, 17, 24, 50, 60, 100, 110, 120, 300, 4000] {
                for copies in [&[0][..], BOTH] {
                    device.copies.lock().unwrap().clone_from(&intact);
                    device.change(copies, page * SLOT, |page| page[byte] ^= 0x10);
                    let case = format!("{shards} shards, page {page}, byte {byte} of {copies:?}");
                    let pool = match open_shards(&device, shards) {
                        Ok(pool) => pool,
                        Err(_) if copies.len() == 2 => {
                            refused += 1;
                            continue;
                        }
                        Err(error) => panic!("{case}: {error}"),
                    };
                    for lba in 0..10 {
                        assert_eq!(read(&pool, lba).unwrap(), Some(lba as u8 + 1), "{case}");
                    }
                    let snapshots = pool.shard_snapshots();
                    assert!(snapshots.iter().all(|shard| shard.lost_entries == 0), "{case}");
                }
            }
        }
        assert!(refused >= 4, "{refused}");
    }
}

/// A superblock of an older version does not protect the number of shards.
#[test]
fn an_unprotected_superblock_is_protected_once_it_is_known_to_be_right() {
    let old = |shard_count| {
        GlobalSuperblock { shard_count, version: COMMIT_LOG_VERSION, checked: false }.encode()
    };
    let device = Arc::new(Mirror::new(200 * SLOT));
    let pool = open(&device).unwrap();
    written(&pool, 0..10);
    drop(pool);
    let put = |copies: &[usize], page: &[u8]| {
        device.change(copies, 0, |copy| copy[..page.len()].copy_from_slice(page));
    };
    put(&[0], &old(18));
    put(&[1], &old(2));
    assert!(open(&device).is_err(), "nothing tells which one is right");
    put(BOTH, &old(18));
    assert!(open(&device).is_err(), "there are entries");
    put(BOTH, &old(2));
    drop(open(&device).unwrap());
    let page: [u8; BLOCK_SIZE as usize] =
        device.copies.lock().unwrap()[1][..BLOCK_SIZE as usize].try_into().unwrap();
    assert!(GlobalSuperblock::decode(&page).unwrap().checked);
    put(&[0], &old(18));
    let pool = open(&device).unwrap();
    for lba in 0..10 {
        assert_eq!(read(&pool, lba).unwrap(), Some(lba as u8 + 1));
    }
}

/// With that number of shards the start of the first one is not looked at, and the log is
/// empty.
#[test]
fn a_superblock_that_contradicts_the_checkpoint_is_not_believed() {
    for lba in 0..8 {
        let device = Arc::new(Mirror::new(200 * SLOT));
        let pool = open(&device).unwrap();
        written(&pool, lba..lba + 1);
        drop(pool);
        let page =
            GlobalSuperblock { shard_count: 18, version: COMMIT_LOG_VERSION, checked: false };
        device.change(BOTH, 0, |copy| copy[..SLOT as usize].copy_from_slice(&page.encode()));
        let error = open(&device).err().unwrap().to_string();
        assert!(error.contains("18 shards"), "{error}");
    }
}

/// From the damage to what `status` and the readers see. What metadb durably has is not
/// missed: it does not matter what became of it in the log.
#[test]
fn damage_counts_unless_metadb_has_the_write() {
    let device = Arc::new(Mirror::new(200 * SLOT));
    let pool = open(&device).unwrap();
    let seqs = written(&pool, 0..12);
    let place = |lba: u64| {
        let entry = pool.pending_entry_arc(seqs[lba as usize]).unwrap();
        // One page for the superblock, and one for each shard.
        3 * SLOT + pool.shard_for_lba(entry.start_lba) as u64 * (197 / 2) * SLOT + entry.disk_offset
    };
    let len = pool.pending_entry_arc(seqs[0]).unwrap().disk_len as usize;
    let end = len - ENTRY_LINK_SIZE;
    let header = |copy: &mut [u8]| copy[..BLOCK_SIZE as usize].fill(0);
    let (gone, broken, one_copy) = (place(4), place(5), place(6));
    device.change(BOTH, gone, header);
    device.change(BOTH, broken, |copy| copy[60..end].fill(0x77));
    device.change(&[0], one_copy, header);
    drop(pool);
    let images = device.copies.lock().unwrap().clone();

    let counts = |frontier: u64| {
        *device.copies.lock().unwrap() = images.clone();
        let pool = open(&device).unwrap();
        pool.settle_recovery(frontier).unwrap();
        let shards = pool.shard_snapshots();
        let sum = |count: fn(&BufferShardSnapshot) -> usize| shards.iter().map(count).sum::<usize>();
        (
            pool,
            sum(|shard| shard.lost_entries),
            sum(|shard| shard.unreadable_entries),
            sum(|shard| shard.restored_entries),
        )
    };
    let (pool, lost, unreadable, restored) = counts(seqs[3]);
    assert_eq!((lost, unreadable, restored), (1, 1, 1));
    assert_eq!(read(&pool, 3).unwrap(), None, "metadb has it");
    assert_eq!(read(&pool, 4).unwrap(), None);
    assert!(read(&pool, 5).is_err());
    for lba in 6..12 {
        assert_eq!(read(&pool, lba).unwrap(), Some(lba as u8 + 1));
    }
    drop(pool);
    let (_pool, lost, unreadable, restored) = counts(seqs[6]);
    assert_eq!((lost, unreadable, restored), (0, 0, 0));
}

/// The versions before the links wrote manifests that claimed more than they had.
#[test]
fn what_an_old_version_says_about_its_log_is_not_believed() {
    let device = Arc::new(Mirror::new(200 * SLOT));
    let pool = open(&device).unwrap();
    let old = written(&pool, 0..6);
    pool.persist_checkpoints().unwrap();
    drop(pool);
    let PackedCheckpointLoad::Packed(mut page) =
        WriteBufferPool::read_packed_checkpoint(device.as_ref(), 2).unwrap()
    else {
        panic!("no page");
    };
    page.generation += 1;
    page.checkpoints.iter_mut().for_each(|shard| shard.linked = LinkedFrom::default());
    WriteBufferPool::write_packed_checkpoint(device.as_ref(), &page).unwrap();

    // Twice: the manifest stays as it is until the first checkpoint.
    for _ in 0..2 {
        let pool = open(&device).unwrap();
        pool.settle_recovery(old[3]).unwrap();
        for lba in 0..6 {
            assert_eq!(read(&pool, lba).unwrap(), Some(lba as u8 + 1));
        }
        assert_eq!(pool.durable_seq_handle().load(Ordering::Relaxed), 0);
    }
    let pool = open(&device).unwrap();
    let new = written(&pool, 6..8);
    drop(pool);
    let pool = open(&device).unwrap();
    pool.settle_recovery(new[0]).unwrap();
    for lba in 0..8 {
        assert_eq!(read(&pool, lba).unwrap(), (lba == 7).then_some(8));
    }
}

/// The first manifest of the new version claims just what is not linked, all of it.
#[test]
fn the_first_manifest_after_an_update_is_believed() {
    let device = Arc::new(Mirror::new(200 * SLOT));
    let old = written(&open(&device).unwrap(), 0..6);
    let pool = open(&device).unwrap();
    pool.persist_checkpoints().unwrap();
    drop(pool);
    let PackedCheckpointLoad::Packed(mut page) =
        WriteBufferPool::read_packed_checkpoint(device.as_ref(), 2).unwrap()
    else {
        panic!("no page");
    };
    page.generation += 1;
    page.checkpoints.iter_mut().for_each(|shard| shard.linked = LinkedFrom::default());
    WriteBufferPool::write_packed_checkpoint(device.as_ref(), &page).unwrap();

    let pool = open(&device).unwrap();
    pool.settle_recovery(0).unwrap();
    for seq in &old {
        let entry = pool.pending_entry_arc(*seq).unwrap();
        pool.mark_flushed(*seq, entry.start_lba, entry.lba_count).unwrap();
    }
    let frontier = pool.applied_frontier();
    pool.durable_seq_handle().fetch_max(frontier, Ordering::SeqCst);
    pool.release_below(frontier).unwrap();
    pool.persist_checkpoints().unwrap();
    written(&pool, 6..8);
    drop(pool);

    let pool = open(&device).unwrap();
    pool.settle_recovery(frontier).unwrap();
    let lost: usize = pool.shard_snapshots().iter().map(|shard| shard.lost_entries).sum();
    assert_eq!(lost, 0, "metadb has all that is not in the log");
    for lba in 0..8 {
        assert_eq!(read(&pool, lba).unwrap(), (lba >= 6).then_some(lba as u8 + 1));
    }
}

/// The flusher drops an acknowledged write for a newer one to the same address. As long as
/// that one is not in the log, no manifest may say that the older one is done.
#[test]
fn a_manifest_waits_for_the_write_that_an_older_one_was_dropped_for() {
    let device = Arc::new(Mirror::new(200 * SLOT));
    let pool = Arc::new(open(&device).unwrap());
    let old = pool.append("volume", Lba(0), 1, &[1; 4096], 1).unwrap();
    assert!(pool.frontier_for_manifest(Duration::ZERO).unwrap() < old);
    device.set_flush(Flush::Hangs);
    let writer = pool.clone();
    let newer = thread::spawn(move || writer.append("volume", Lba(0), 1, &[2; 4096], 1));
    while pool.pending_count() < 2 {
        thread::sleep(Duration::from_millis(1));
    }
    assert!(!pool.is_latest_lba_seq("volume", Lba(0), old, 1));
    pool.mark_applied(old, Lba(0), 1).unwrap();
    assert_eq!(pool.applied_frontier(), old);
    let error = pool.frontier_for_manifest(Duration::from_millis(50)).unwrap_err().to_string();
    assert!(error.contains("still writing"), "{error}");
    assert!(!newer.is_finished());

    let waits = {
        let pool = pool.clone();
        thread::spawn(move || pool.frontier_for_manifest(Duration::from_secs(20)))
    };
    thread::sleep(Duration::from_millis(20));
    assert!(!waits.is_finished());
    device.set_flush(Flush::Works);
    assert_eq!(waits.join().unwrap().unwrap(), old);
    newer.join().unwrap().unwrap();
}

/// A log that can never be flushed again fails the writes, instead of keeping them waiting.
#[test]
fn a_log_that_cannot_be_flushed_any_more_fails_the_writes() {
    for (shards, by_lane) in [(1, false), (2, false), (2, true)] {
        let device = Arc::new(Mirror::new(200 * SLOT));
        let pool = Arc::new(open_shards(&device, shards).unwrap());
        pool.set_lane_publish_for_test(by_lane);
        written(&pool, 0..2);
        device.set_flush(Flush::Broken);
        let (tx, rx) = std::sync::mpsc::channel();
        let writer = pool.clone();
        thread::spawn(move || {
            tx.send(writer.append("volume", Lba(0), 1, &[1; 4096], 1).is_err()).unwrap();
        });
        let failed = rx.recv_timeout(Duration::from_secs(20));
        assert_eq!(failed, Ok(true), "{shards} shards, by lane: {by_lane}");
        assert!(pool.frontier_for_manifest(Duration::from_secs(20)).is_err());
        assert_eq!(read(&pool, 1).unwrap(), Some(2), "reads go on");
        // This must come to an end too.
        drop(pool);
    }
}

/// An entry that cannot be read keeps the ring from moving on until somebody decides.
#[test]
fn an_unreadable_write_can_be_given_up() {
    let device = Arc::new(Mirror::new(200 * SLOT));
    let seqs = written(&open(&device).unwrap(), 0..4);
    let pool = open(&device).unwrap();
    let entry = pool.pending_entry_arc(seqs[1]).unwrap();
    let ring = pool.shard_for_lba(entry.start_lba) as u64 * (197 / 2);
    let data = (3 + ring + 1) * SLOT + entry.disk_offset;
    drop(pool);
    device.change(BOTH, data, |data| data[0] ^= 1);

    let pool = open(&device).unwrap();
    pool.settle_recovery(0).unwrap();
    let unreadable = |pool: &WriteBufferPool| {
        pool.shard_snapshots().iter().map(|shard| shard.unreadable_entries).sum::<usize>()
    };
    for lba in [0, 2, 3] {
        let seq = seqs[lba as usize];
        assert_eq!(read(&pool, lba).unwrap(), Some(lba as u8 + 1));
        pool.mark_applied(seq, Lba(lba * 256), 1).unwrap();
    }
    assert_eq!(pool.applied_frontier(), seqs[0]);
    let expected = [(seqs[1], "volume".to_string(), Lba(256), 1)];
    for give_up in [false, false, true] {
        assert_eq!(unreadable(&pool), 1);
        assert!(read(&pool, 1).is_err());
        let writes = pool.unreadable_writes(give_up).unwrap();
        let writes: Vec<_> = writes
            .into_iter()
            .map(|write| (write.seq, write.vol_id, write.start_lba, write.lba_count))
            .collect();
        assert_eq!(writes, expected);
    }
    assert_eq!(unreadable(&pool), 0);
    assert_eq!(read(&pool, 1).unwrap(), None, "metadb is asked");
    assert!(pool.unreadable_writes(true).unwrap().is_empty());
    let frontier = pool.applied_frontier();
    assert!(frontier >= seqs[3]);
    pool.durable_seq_handle().fetch_max(frontier, Ordering::SeqCst);
    pool.release_below(frontier).unwrap();
    assert!(pool.physical_is_empty());
    pool.persist_checkpoints().unwrap();
    drop(pool);
    let pool = open(&device).unwrap();
    pool.settle_recovery(frontier).unwrap();
    assert_eq!((pool.pending_count(), unreadable(&pool)), (0, 0));
}

/// Damage that recovery did not see, or that came later.
#[test]
fn a_write_is_read_from_the_copy_that_has_it() {
    let device = Arc::new(Mirror::new(200 * SLOT));
    let seqs = written(&open(&device).unwrap(), 0..4);
    let pool = open(&device).unwrap();
    pool.settle_recovery(0).unwrap();
    let restored = |pool: &WriteBufferPool| {
        pool.shard_snapshots().iter().map(|shard| shard.restored_entries).sum::<usize>()
    };
    assert_eq!(restored(&pool), 0);
    let entry = pool.pending_entry_arc(seqs[2]).unwrap();
    let ring = pool.shard_for_lba(entry.start_lba) as u64 * (197 / 2);
    let data = (3 + ring + 1) * SLOT + entry.disk_offset;
    // Reads go to copy 0.
    device.change(&[0], data, |data| data[0] ^= 1);
    for _ in 0..3 {
        assert_eq!(read(&pool, 2).unwrap(), Some(3));
        assert_eq!(restored(&pool), 1);
    }
    device.change(&[1], data, |data| data[1] ^= 1);
    assert!(read(&pool, 2).is_err());
    assert_eq!(read(&pool, 3).unwrap(), Some(4));
}
