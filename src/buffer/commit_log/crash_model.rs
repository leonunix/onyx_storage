//! Several writers and a flusher on an in-memory mirror that keeps the order of its writes
//! and flushes, cut off at any point: what no flush covered is there or not, block by block
//! and in each copy on its own. The next run goes on from there, up to ten crashes in a row.
//! On top of that, blocks of one copy, or of both, turn into something else.
//!
//! For more than a run in passing: `CRASH_SEED=n CRASH_CHAINS=60`, side by side with other
//! seeds.

use super::*;

const BLOCK: usize = BLOCK_SIZE as usize;

enum Event {
    Write(u64, Vec<u8>),
    FlushBegins(u64),
    FlushEnds(u64),
    Issued { lba: u64, id: u64 },
    Acknowledged { lba: u64, id: u64, seq: u64 },
    Metadb(Metadb),
}

/// What metadb has made durable.
#[derive(Clone, Default)]
struct Metadb {
    /// address -> (seq, id)
    blocks: HashMap<u64, (u64, u64)>,
    /// It has every write up to this one.
    frontier: u64,
}

/// Whether the disk with a block of a copy is not there: none, one, or one of each copy, so
/// that neither is complete.
const MISSING: [fn(usize, usize) -> bool; 4] = [
    |_, _| false,
    |copy, _| copy == 1,
    |copy, block| copy == block % 2,
    |copy, block| copy == block / 16 % 2,
];

struct Recorder {
    copies: Mutex<[Vec<u8>; 2]>,
    /// See [`MISSING`].
    missing: usize,
    reads: AtomicUsize,
    events: Mutex<Vec<Event>>,
    flushes: AtomicU64,
}

impl Recorder {
    fn new(copies: [Vec<u8>; 2], missing: usize) -> Arc<Self> {
        Arc::new(Self {
            copies: Mutex::new(copies),
            missing,
            reads: AtomicUsize::new(0),
            events: Mutex::new(Vec::new()),
            flushes: AtomicU64::new(0),
        })
    }

    fn note(&self, event: Event) {
        self.events.lock().unwrap().push(event);
    }
}

impl BlockBackend for Recorder {
    /// Each piece from another copy than the one before it, and than the last time.
    fn read_at(&self, buf: &mut [u8], offset: u64) -> OnyxResult<()> {
        let turn = self.reads.fetch_add(1, Ordering::Relaxed);
        let mut at = offset;
        for piece in buf.chunks_mut(3 * BLOCK) {
            let copy = (turn + at as usize / (3 * BLOCK)) % 2;
            self.read_copy(copy, piece, at)?;
            at += piece.len() as u64;
        }
        Ok(())
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> OnyxResult<()> {
        let mut copies = self.copies.lock().unwrap();
        self.note(Event::Write(offset, buf.to_vec()));
        for copy in copies.iter_mut() {
            copy[offset as usize..][..buf.len()].copy_from_slice(buf);
        }
        Ok(())
    }

    fn copies(&self) -> usize {
        2
    }

    fn read_copy(&self, copy: usize, buf: &mut [u8], offset: u64) -> OnyxResult<()> {
        let copies = self.copies.lock().unwrap();
        for (block, buf) in (offset as usize / BLOCK..).zip(buf.chunks_mut(BLOCK)) {
            let copy = if MISSING[self.missing](copy, block) { 1 - copy } else { copy };
            buf.copy_from_slice(&copies[copy][block * BLOCK..][..buf.len()]);
        }
        Ok(())
    }

    fn flush(&self) -> OnyxResult<()> {
        let id = self.flushes.fetch_add(1, Ordering::Relaxed);
        self.note(Event::FlushBegins(id));
        thread::yield_now();
        self.note(Event::FlushEnds(id));
        Ok(())
    }

    fn size(&self) -> u64 {
        self.copies.lock().unwrap()[0].len() as u64
    }
}

struct Random(u64);

impl Random {
    fn below(&mut self, end: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (self.0 >> 33) % end
    }
}

/// The id in front, and behind it nothing or noise that does not compress.
fn payload_of(id: u64, blocks: u32, noise: bool) -> Vec<u8> {
    let mut payload = vec![0u8; blocks as usize * BLOCK];
    if noise {
        let mut random = Random(id);
        payload.iter_mut().for_each(|byte| *byte = random.below(256) as u8);
    }
    payload[..8].copy_from_slice(&id.to_le_bytes());
    payload
}

fn id_of(entry: &PendingEntry) -> u64 {
    u64::from_le_bytes(entry.payload.as_ref().unwrap()[..8].try_into().unwrap())
}

/// Shape of one log and what is run on it.
#[derive(Clone, Copy, Debug)]
struct Setup {
    shards: usize,
    lane_publish: bool,
    blocks_per_shard: usize,
    /// See [`MISSING`].
    missing: usize,
}

impl Setup {
    fn random(random: &mut Random) -> Self {
        let shards = [1, 4, 4][random.below(3) as usize];
        Self {
            shards,
            lane_publish: shards == 4 && random.below(2) == 0,
            blocks_per_shard: [100, 200, 1200][random.below(3) as usize],
            missing: [0, 0, 0, 0, 0, 1, 2, 3][random.below(8) as usize],
        }
    }

    fn empty(&self) -> [Vec<u8>; 2] {
        let copy = vec![0u8; (1 + self.shards + self.blocks_per_shard * self.shards) * BLOCK];
        [copy.clone(), copy]
    }

    fn open(&self, device: &Arc<Recorder>, compress: bool, metadb: &Metadb) -> WriteBufferPool {
        let pool = WriteBufferPool::open_with_options_full_and_limits(
            device.clone(),
            Duration::ZERO,
            self.shards,
            16,
            Duration::from_secs(20),
            0,
            None,
            BufferRuntimeLimits::default()
                .with_checkpoint_epoch_interval(8)
                .with_compress_log(compress)
                .with_lane_publish(self.lane_publish),
        )
        .unwrap();
        pool.settle_recovery(metadb.frontier).unwrap();
        pool
    }
}

/// What the log and metadb have after a crash.
struct Found {
    /// The id that an address reads as: the newest of the two.
    ids: HashMap<u64, u64>,
    /// Addresses that give an error.
    unreadable: HashSet<u64>,
    /// Seqs that each shard reports as gone.
    lost: Vec<Vec<u64>>,
    restored: Vec<u64>,
}

impl Found {
    fn read(pool: &WriteBufferPool, metadb: &Metadb) -> Self {
        let mut newest = metadb.blocks.clone();
        let mut unreadable = HashSet::new();
        for found in pool.recover_metadata() {
            let lba = found.start_lba.0;
            let Some(entry) = pool.pending_entry_arc(found.seq) else {
                unreadable.insert(lba);
                continue;
            };
            let current = newest.entry(lba).or_default();
            if entry.seq >= current.0 {
                *current = (entry.seq, id_of(&entry));
                unreadable.remove(&lba);
            }
        }
        let damage = pool.shards.iter().map(|handle| handle.shard.damage.lock().clone());
        let damage: Vec<LogDamage> = damage.collect();
        Self {
            ids: newest.into_iter().map(|(lba, (_, id))| (lba, id)).collect(),
            unreadable,
            restored: damage.iter().flat_map(|damage| damage.restored.clone()).collect(),
            lost: damage.into_iter().map(|damage| damage.lost).collect(),
        }
    }
}

/// Works on `pool` until all writers are done.
fn run(
    device: &Recorder,
    pool: &WriteBufferPool,
    metadb: &Metadb,
    next_id: &AtomicU64,
    random: &mut Random,
) {
    let writers = [2, 8, 16][random.below(3) as usize];
    let one_size = random.below(2) == 0;
    // Often a crash comes before the first checkpoint page.
    let writes = [1, 3, 40 + random.below(3200 / writers), 40 + random.below(3200 / writers)]
        [random.below(4) as usize];
    let applied = Mutex::new(metadb.clone());
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        let handles: Vec<_> = (0..writers)
            .map(|writer| {
                let mut random = Random(random.below(u64::MAX >> 34));
                scope.spawn(move || {
                    for _ in 0..writes {
                        let lba = (random.below(12) * writers + writer) * 16;
                        let blocks = if one_size { 1 } else { 1 + random.below(6) as u32 };
                        let id = next_id.fetch_add(1, Ordering::Relaxed);
                        let payload = payload_of(id, blocks, random.below(2) == 0);
                        device.note(Event::Issued { lba, id });
                        let seq = pool.append("volume", Lba(lba), blocks, &payload, 1).unwrap();
                        device.note(Event::Acknowledged { lba, id, seq });
                    }
                })
            })
            .collect();
        let mut random = Random(random.below(u64::MAX >> 34));
        let (applied, done) = (&applied, &done);
        scope.spawn(move || {
            while !done.load(Ordering::Relaxed) {
                for shard in 0..pool.shard_count() {
                    let batch = 1 + random.below(60) as usize;
                    for entry in pool.oldest_ready_pending_arcs_for_shard(shard, batch) {
                        let Some(entry) = pool.pending_entry_arc(entry.seq) else { continue };
                        let mut applied = applied.lock().unwrap();
                        let current = applied.blocks.entry(entry.start_lba.0).or_default();
                        if entry.seq >= current.0 {
                            *current = (entry.seq, id_of(&entry));
                        }
                        drop(applied);
                        pool.mark_applied(entry.seq, entry.start_lba, entry.lba_count).unwrap();
                    }
                }
                if random.below(3) == 0 || pool.physical_fill_percentage() > 50 {
                    let frontier = pool.applied_frontier();
                    let blocks = applied.lock().unwrap().blocks.clone();
                    device.note(Event::Metadb(Metadb { blocks, frontier }));
                    pool.durable_seq_handle().fetch_max(frontier, Ordering::Release);
                    pool.release_below(frontier).unwrap();
                    if random.below(2) == 0 {
                        pool.try_persist_checkpoints().unwrap();
                    }
                }
                thread::sleep(Duration::from_micros(random.below(300)));
            }
        });
        handles.into_iter().for_each(|handle| handle.join().unwrap());
        done.store(true, Ordering::Relaxed);
    });
}

/// Several runs on one log, with a crash at the end of each.
struct Chain {
    name: String,
    setup: Setup,
    random: Random,
    copies: [Vec<u8>; 2],
    /// `copies` as they were one crash earlier.
    before: [Vec<u8>; 2],
    metadb: Metadb,
    /// What each address was found to be after the last crash, and that it must stay.
    decided: HashMap<u64, u64>,
    next_id: AtomicU64,
}

/// What the writers had been told when it crashed.
struct Told {
    issued: HashMap<u64, u64>,
    /// address -> (id, seq)
    acknowledged: HashMap<u64, (u64, u64)>,
    /// The crash was in the middle of opening the log.
    opening: bool,
}

impl Chain {
    fn new(seed: u64, chain: u64) -> Self {
        let mut random = Random(seed * 1_000_003 + chain);
        let setup = Setup::random(&mut random);
        Self {
            name: format!("seed {seed} chain {chain}"),
            setup,
            random,
            copies: setup.empty(),
            before: setup.empty(),
            metadb: Metadb::default(),
            decided: HashMap::new(),
            next_id: AtomicU64::new(1),
        }
    }

    fn run_and_crash(&mut self) -> Told {
        let random = &mut self.random;
        let device = Recorder::new(self.copies.clone(), self.setup.missing);
        let pool = self.setup.open(&device, random.below(2) == 0, &self.metadb);
        let opened = device.events.lock().unwrap().len();
        run(&device, &pool, &self.metadb, &self.next_id, random);
        let events = std::mem::take(&mut *device.events.lock().unwrap());
        drop(pool);
        self.before.clone_from(&self.copies);

        let opening = random.below(8) == 0;
        let end = match opening {
            true => random.below(opened as u64) as usize,
            false => opened + random.below((events.len() - opened) as u64 + 1) as usize,
        };
        let mut begun = HashMap::new();
        let mut durable = 0;
        for (at, event) in events[..end].iter().enumerate() {
            match event {
                Event::FlushBegins(id) => _ = begun.insert(id, at),
                Event::FlushEnds(id) => durable = durable.max(begun[id]),
                _ => {}
            }
        }
        let mut told = Told { issued: HashMap::new(), acknowledged: HashMap::new(), opening };
        let kept_percent = [0, 50, 80, 100][random.below(4) as usize];
        for (at, event) in events[..end].iter().enumerate() {
            match event {
                Event::Write(offset, data) => {
                    for copy in &mut self.copies {
                        let torn = random.below(2) == 0;
                        let mut kept = random.below(100) < kept_percent;
                        for (block, data) in data.chunks(BLOCK).enumerate() {
                            if torn {
                                kept = random.below(100) < kept_percent;
                            }
                            if at < durable || kept {
                                let offset = *offset as usize + block * BLOCK;
                                copy[offset..offset + data.len()].copy_from_slice(data);
                            }
                        }
                    }
                }
                Event::Issued { lba, id } => _ = told.issued.insert(*lba, *id),
                Event::Acknowledged { lba, id, seq } => {
                    told.acknowledged.insert(*lba, (*id, *seq));
                }
                Event::Metadb(state) => self.metadb.clone_from(state),
                Event::FlushBegins(_) | Event::FlushEnds(_) => {}
            }
        }
        told
    }

    /// Something else in one block of `every`, the log's own pages included.
    fn damage(&mut self, copy: usize, every: u64) {
        for block in 0..self.copies[copy].len() / BLOCK {
            if self.random.below(every) != 0 {
                continue;
            }
            // Another block that went here: any, or one close by, which looks right the most.
            let blocks = self.copies[copy].len() / BLOCK;
            let from = match self.random.below(2) {
                0 => self.random.below(blocks as u64) as usize,
                _ => (block + blocks - 3 + self.random.below(7) as usize) % blocks,
            };
            let kind = self.random.below(3);
            let byte = block * BLOCK + self.random.below(BLOCK as u64) as usize;
            match kind {
                0 => self.copies[copy][block * BLOCK..][..BLOCK].fill(0),
                1 => self.copies[copy][byte] ^= 0x10,
                _ => self.copies[copy].copy_within(from * BLOCK..(from + 1) * BLOCK, block * BLOCK),
            }
        }
    }

    /// What is there now, and each address that is not what it has to be, with its id.
    fn check(&mut self, told: &Told) -> (WriteBufferPool, Found, Vec<(u64, u64)>) {
        let device = Recorder::new(self.copies.clone(), self.setup.missing);
        let pool = self.setup.open(&device, false, &self.metadb);
        let found = Found::read(&pool, &self.metadb);
        let lbas: HashSet<u64> =
            told.issued.keys().chain(self.decided.keys()).chain(found.ids.keys()).copied().collect();
        let mut wrong = Vec::new();
        for lba in lbas {
            let id = found.ids.get(&lba).copied().unwrap_or(0);
            let before = self.decided.insert(lba, id).unwrap_or(0);
            let least = told.acknowledged.get(&lba).map_or(before, |(id, _)| *id);
            // A write on its way may have made it.
            if id != least && !(id > least && told.issued.get(&lba) == Some(&id)) {
                wrong.push((lba, id));
            }
        }
        (pool, found, wrong)
    }

    /// Of all shards, if they can still be read. A log of one shard has a page of its own.
    fn checkpoints(&self) -> Option<Vec<ShardCheckpoint>> {
        let device = Recorder::new(self.copies.clone(), 0);
        if self.setup.shards < PACKED_CHECKPOINT_SLOT_COUNT {
            return WriteBufferPool::read_shard_checkpoint(device.as_ref(), 0).ok()?.map(|p| vec![p]);
        }
        match WriteBufferPool::read_packed_checkpoint(device.as_ref(), self.setup.shards) {
            Ok(PackedCheckpointLoad::Packed(table)) => Some(table.checkpoints),
            _ => None,
        }
    }

    /// Up to which seq what is left of `shard` proves that everything had been acknowledged.
    fn known_to_be_acknowledged(&self, shard: usize) -> u64 {
        let shards = self.setup.shards;
        let Some(page) = self.checkpoints().map(|pages| pages[shard]) else {
            return 0;
        };
        let start = (1 + shards + shard * self.setup.blocks_per_shard) * BLOCK;
        let blocks = (0..self.setup.blocks_per_shard).flat_map(|block| {
            self.copies.iter().map(move |copy| (block * BLOCK, &copy[start + block * BLOCK..]))
        });
        blocks
            .filter_map(|(offset, bytes)| {
                let (entry, len) = BufferEntry::from_intact_header(bytes)?;
                let slot = bytes.get(..len as usize)?;
                EntryLink::read(page.linked.key, entry.seq, offset as u64, slot)
            })
            .map(|link| link.acknowledged)
            .fold(page.acknowledged_seq, u64::max)
    }

    /// For somebody who has to find out why `lba` is wrong.
    fn describe(&self, lba: u64) -> String {
        let mut text = format!("{} {:?} frontier {}\n", self.name, self.setup, self.metadb.frontier);
        for (when, copies) in [("before", &self.before), ("now", &self.copies)] {
            let device = Recorder::new(copies.clone(), 0);
            let shards = self.setup.shards;
            let pages = WriteBufferPool::read_packed_checkpoint(device.as_ref(), shards);
            text += &format!("{when}: {pages:?}\n");
            for (copy, image) in copies.iter().enumerate() {
                for block in 1 + shards..image.len() / BLOCK {
                    let Some(entry) = BufferEntry::from_intact_header(&image[block * BLOCK..])
                    else {
                        continue;
                    };
                    let whole = image[block * BLOCK..].get(..entry.1 as usize);
                    let whole = whole.and_then(BufferEntry::from_bytes);
                    text += &format!(
                        "{when} copy {copy} shard {} block {}+{}: seq {} address {}{}{}\n",
                        (block - 1 - shards) / self.setup.blocks_per_shard,
                        (block - 1 - shards) % self.setup.blocks_per_shard,
                        entry.1 / BLOCK_SIZE,
                        entry.0.seq,
                        entry.0.start_lba.0,
                        if whole.is_none() { " DAMAGED" } else { "" },
                        if entry.0.start_lba.0 == lba { " <--" } else { "" },
                    );
                }
            }
        }
        text
    }
}

/// `CRASH_SEED` and all chains of it.
fn chains(default: u64) -> impl Iterator<Item = Chain> {
    let env = |name: &str, default: u64| {
        std::env::var(name).map_or(default, |value| value.parse().unwrap())
    };
    let seed = env("CRASH_SEED", 1);
    (0..env("CRASH_CHAINS", default)).map(move |chain| Chain::new(seed, chain))
}

/// In half of the chains blocks of one copy turn into something else at every crash. All of
/// it has to be there nevertheless, and nothing is reported that is not true.
#[test]
fn acknowledged_writes_survive_any_crash() {
    for mut chain in chains(6) {
        let damaged_copy = (chain.setup.missing == 0 && chain.random.below(2) == 0)
            .then(|| chain.random.below(2) as usize);
        for crash in 1..=10 {
            let told = chain.run_and_crash();
            // What the last check found may be in one copy only as long as no log was opened.
            if let Some(copy) = damaged_copy.filter(|_| !told.opening) {
                chain.damage(copy, 20);
            }
            let (_pool, found, wrong) = chain.check(&told);
            if let Some((lba, id)) = wrong.first() {
                panic!(
                    "crash {crash}: address {lba} is write {id} (acknowledged: {:?})\n{}",
                    told.acknowledged.get(lba),
                    chain.describe(*lba)
                );
            }
            assert!(
                found.unreadable.is_empty()
                    && found.lost.iter().all(Vec::is_empty)
                    && (found.restored.is_empty() || damaged_copy.is_some()),
                "crash {crash}: false alarm: unreadable {:?}, lost {:?}, restored {:?}\n{}",
                found.unreadable,
                found.lost,
                found.restored,
                chain.describe(u64::MAX)
            );
        }
    }
}

/// Damage in both copies costs acknowledged writes. It must not do so silently: an address
/// with older data than it should have gives an error, or its shard reports a loss, unless
/// nothing that is left tells that there was more.
#[test]
fn what_is_damaged_in_every_copy_is_reported() {
    let (mut unreadable, mut reported) = (0, 0);
    for mut chain in chains(30) {
        chain.setup.missing = 0;
        for _ in 0..chain.random.below(3) {
            let told = chain.run_and_crash();
            chain.check(&told);
        }
        let told = chain.run_and_crash();
        if told.opening {
            continue;
        }
        let every = [4, 10, 20][chain.random.below(3) as usize];
        chain.damage(0, every);
        chain.damage(1, every);
        let device = Recorder::new(chain.copies.clone(), 0);
        if WriteBufferPool::read_disk_shard_count(device.as_ref()).ok().flatten().is_none()
            || chain.checkpoints().is_none()
        {
            continue; // It does not open, which nobody can overlook.
        }
        let (pool, found, wrong) = chain.check(&told);
        unreadable += found.unreadable.len();
        reported += found.lost.iter().map(Vec::len).sum::<usize>();
        for (lba, id) in wrong {
            let shard = pool.shard_for_lba(Lba(lba));
            let Some((_, seq)) = told.acknowledged.get(&lba) else { continue };
            let known = chain.known_to_be_acknowledged(shard);
            assert!(
                found.unreadable.contains(&lba) || !found.lost[shard].is_empty() || known < *seq,
                "address {lba} is write {id} and nobody says so (acknowledged: {:?}, the log \
                 knows of {known})\n{}",
                told.acknowledged.get(&lba),
                chain.describe(lba)
            );
        }
    }
    // The usual seed comes across both; any other may not.
    let usual = std::env::var_os("CRASH_SEED").is_none();
    assert!(!usual || unreadable > 0 && reported > 0, "{unreadable} unreadable, {reported} reported");
}
