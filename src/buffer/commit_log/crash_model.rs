//! Several writers and a flusher on an in-memory device that keeps the order of its writes
//! and flushes, cut off at any point: what no flush covered is there or not, block by block.
//! The next run goes on from there, up to ten crashes in a row.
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
    Acknowledged { lba: u64, id: u64 },
    /// What metadb has made durable: address -> (seq, id).
    Metadb(HashMap<u64, (u64, u64)>),
}

struct Recorder {
    image: Mutex<Vec<u8>>,
    events: Mutex<Vec<Event>>,
    flushes: AtomicU64,
}

impl Recorder {
    fn new(image: Vec<u8>) -> Arc<Self> {
        Arc::new(Self {
            image: Mutex::new(image),
            events: Mutex::new(Vec::new()),
            flushes: AtomicU64::new(0),
        })
    }

    fn note(&self, event: Event) {
        self.events.lock().unwrap().push(event);
    }
}

impl BlockBackend for Recorder {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> OnyxResult<()> {
        let at = offset as usize;
        buf.copy_from_slice(&self.image.lock().unwrap()[at..at + buf.len()]);
        Ok(())
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> OnyxResult<()> {
        let mut image = self.image.lock().unwrap();
        self.note(Event::Write(offset, buf.to_vec()));
        image[offset as usize..][..buf.len()].copy_from_slice(buf);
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
        self.image.lock().unwrap().len() as u64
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

fn open(device: &Arc<Recorder>, shards: usize, lane_publish: bool, compress: bool) -> WriteBufferPool {
    WriteBufferPool::open_with_options_full_and_limits(
        device.clone(),
        Duration::ZERO,
        shards,
        16,
        Duration::from_secs(20),
        0,
        None,
        BufferRuntimeLimits::default()
            .with_checkpoint_epoch_interval(8)
            .with_compress_log(compress)
            .with_lane_publish(lane_publish),
    )
    .unwrap()
}

/// The id that `lba` reads as: the newest of the log and metadb.
fn contents(pool: &WriteBufferPool, metadb: &HashMap<u64, (u64, u64)>) -> HashMap<u64, u64> {
    let mut newest = metadb.clone();
    for found in pool.recover_metadata() {
        let entry = pool.pending_entry_arc(found.seq).unwrap();
        let current = newest.entry(entry.start_lba.0).or_default();
        if entry.seq >= current.0 {
            *current = (entry.seq, id_of(&entry));
        }
    }
    newest.into_iter().map(|(lba, (_, id))| (lba, id)).collect()
}

/// Works on `pool` until all writers are done.
fn run(
    device: &Recorder,
    pool: &WriteBufferPool,
    metadb: &HashMap<u64, (u64, u64)>,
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
                        pool.append("volume", Lba(lba), blocks, &payload, 1).unwrap();
                        device.note(Event::Acknowledged { lba, id });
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
                        let current = applied.entry(entry.start_lba.0).or_default();
                        if entry.seq >= current.0 {
                            *current = (entry.seq, id_of(&entry));
                        }
                        drop(applied);
                        pool.mark_applied(entry.seq, entry.start_lba, entry.lba_count).unwrap();
                    }
                }
                if random.below(3) == 0 || pool.physical_fill_percentage() > 50 {
                    let frontier = pool.applied_frontier();
                    device.note(Event::Metadb(applied.lock().unwrap().clone()));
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

#[test]
fn acknowledged_writes_survive_any_crash() {
    let env = |name: &str, default: u64| {
        std::env::var(name).map_or(default, |value| value.parse().unwrap())
    };
    let seed = env("CRASH_SEED", 1);
    for chain in 0..env("CRASH_CHAINS", 6) {
        let mut random = Random(seed * 1_000_003 + chain);
        let shards = [1, 4, 4][random.below(3) as usize];
        let lane_publish = shards == 4 && random.below(2) == 0;
        let blocks_per_shard = [100, 200, 1200][random.below(3) as usize];
        let mut image = vec![0u8; (1 + shards + blocks_per_shard * shards) * BLOCK];
        let mut metadb = HashMap::new();
        // What each address was found to be after the last crash, and that it must stay.
        let mut decided: HashMap<u64, u64> = HashMap::new();
        let next_id = AtomicU64::new(1);
        for crash in 1..=10 {
            let device = Recorder::new(image.clone());
            let pool = open(&device, shards, lane_publish, random.below(2) == 0);
            let opened = device.events.lock().unwrap().len();
            run(&device, &pool, &metadb, &next_id, &mut random);
            let events = std::mem::take(&mut *device.events.lock().unwrap());
            drop(pool);

            let end = opened + random.below((events.len() - opened) as u64 + 1) as usize;
            let mut begun = HashMap::new();
            let mut durable = 0;
            for (at, event) in events[..end].iter().enumerate() {
                match event {
                    Event::FlushBegins(id) => _ = begun.insert(id, at),
                    Event::FlushEnds(id) => durable = durable.max(begun[id]),
                    _ => {}
                }
            }
            let kept_percent = [0, 50, 80, 100][random.below(4) as usize];
            let mut issued: HashMap<u64, u64> = HashMap::new();
            let mut acknowledged: HashMap<u64, u64> = HashMap::new();
            for (at, event) in events[..end].iter().enumerate() {
                match event {
                    Event::Write(offset, data) => {
                        let torn = random.below(2) == 0;
                        let mut kept = random.below(100) < kept_percent;
                        for (block, data) in data.chunks(BLOCK).enumerate() {
                            if torn {
                                kept = random.below(100) < kept_percent;
                            }
                            if at < durable || kept {
                                let offset = *offset as usize + block * BLOCK;
                                image[offset..offset + data.len()].copy_from_slice(data);
                            }
                        }
                    }
                    Event::Issued { lba, id } => _ = issued.insert(*lba, *id),
                    Event::Acknowledged { lba, id } => _ = acknowledged.insert(*lba, *id),
                    Event::Metadb(state) => metadb.clone_from(state),
                    Event::FlushBegins(_) | Event::FlushEnds(_) => {}
                }
            }

            let pool = open(&Recorder::new(image.clone()), shards, lane_publish, false);
            let found = contents(&pool, &metadb);
            let lbas: HashSet<u64> =
                issued.keys().chain(decided.keys()).chain(found.keys()).copied().collect();
            for lba in lbas {
                let id = found.get(&lba).copied().unwrap_or(0);
                let before = decided.insert(lba, id).unwrap_or(0);
                let least = acknowledged.get(&lba).copied().unwrap_or(before);
                // A write on its way may have made it.
                assert!(
                    id == least || (id > least && issued.get(&lba) == Some(&id)),
                    "seed {seed} chain {chain} crash {crash}: address {lba} is write {id}, not \
                     {least} (acknowledged: {:?}, before: {before}; {shards} shards of \
                     {blocks_per_shard} blocks, lane publish {lane_publish})",
                    acknowledged.get(&lba),
                );
            }
        }
    }
}
