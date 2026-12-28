//! Disks that give back something else than was written, under a running engine: what one disk
//! says is replaced by garbage, in its file, and the engine has to find that out and repair it.

use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use onyx_chunklet::types::{CHUNKLET_HEADER_BYTES, CHUNKLET_SIZE, PD_RESERVED_BYTES};
use onyx_chunklet::{LdDescriptor, LdId};
use onyx_storage::config::{ChunkletConfig, ChunkletIoBackend, MetaBackendKind, MetaConfig, OnyxConfig};
use onyx_storage::engine::OnyxEngine;
use onyx_storage::types::{CompressionAlgo, BLOCK_SIZE};
use rand::rngs::StdRng;
use rand::{Rng, RngCore, SeedableRng};
use tempfile::TempDir;

const BLOCK: usize = BLOCK_SIZE as usize;
const BLOCKS: usize = 4096;
/// Of each chunklet: more than what the tests write.
const USED: usize = 16 << 20;

struct Setup {
    dir: TempDir,
    _meta: TempDir,
    config: OnyxConfig,
    lv3: LdId,
    desc: LdDescriptor,
    paths: Vec<PathBuf>,
    /// Members that can be gone together: none of the mirrors has both of its copies there.
    pairs: Vec<[usize; 2]>,
    rng: StdRng,
    /// What the volume has now, and what it had when the snapshot was made.
    now: Vec<u8>,
    then: Vec<u8>,
}

struct OnDrop<F: Fn()>(F);

impl<F: Fn()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

/// Blocks as they come: random ones, text, and some that are there twice.
fn content(rng: &mut StdRng, blocks: usize) -> Vec<u8> {
    let mut data = vec![0u8; blocks * BLOCK];
    let mut at = 0;
    while at < blocks {
        let n = rng.gen_range(1..=16).min(blocks - at);
        let part = &mut data[at * BLOCK..][..n * BLOCK];
        match rng.gen_range(0..3) {
            0 => rng.fill_bytes(part),
            1 => {
                rng.fill_bytes(part);
                part.iter_mut().for_each(|b| *b = b'a' + *b % 4);
            }
            _ => {
                rng.fill_bytes(&mut part[..BLOCK / 8]);
                part[BLOCK / 8..].fill(b'x');
            }
        }
        at += n;
    }
    data
}

impl Setup {
    fn new(seed: u64) -> Self {
        Self::with_disks(8, seed)
    }

    fn with_disks(disks: usize, seed: u64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let devices: Vec<_> = (0..disks).map(|i| dir.path().join(format!("pd{i}"))).collect();
        for path in &devices {
            std::fs::File::create(path).unwrap().set_len(5 << 30).unwrap();
        }
        let mut chunklet = ChunkletConfig {
            enabled: true,
            devices,
            io_backend: ChunkletIoBackend::Uring,
            spare_pct: 0,
            watchdog_enabled: false,
            auto_failover: false,
            scrub_lap_days: 0.0,
            ..Default::default()
        };
        let (pool, lv3, lv2, meta_ld) = onyx_storage::chunklet_pool::init_pool(&chunklet).unwrap();
        let desc = pool.find_ld(lv3).unwrap();
        let path = |m: &onyx_chunklet::LdMember| pool.pd(m.pd).unwrap().path().to_path_buf();
        let paths = desc.members.iter().map(path).collect();
        let mirrors = [lv2, meta_ld].map(|ld| pool.find_ld(ld).unwrap());
        let have_one = |gone: &[usize; 2]| {
            let gone = gone.map(|member| desc.members[member].pd);
            let mut sets = mirrors.iter().flat_map(|ld| ld.members.chunks(ld.set_size as usize));
            sets.all(|set| set.iter().any(|m| !gone.contains(&m.pd)))
        };
        let pairs = (0..7).flat_map(|a| (a + 1..8).map(move |b| [a, b])).filter(have_one).collect();
        drop(pool);
        chunklet.lv3_ld_id = Some(lv3.to_string());
        chunklet.lv2_ld_id = Some(lv2.to_string());
        chunklet.meta_ld_id = Some(meta_ld.to_string());
        let meta = tempfile::tempdir().unwrap();
        let mut config = OnyxConfig {
            meta: MetaConfig {
                path: Some(meta.path().to_path_buf()),
                backend: MetaBackendKind::Chunklet,
                block_cache_mb: 32,
                checkpoint_interval_ms: 500,
                dedup_cuckoo_buckets: 100_000,
                ..MetaConfig::default()
            },
            chunklet,
            ..Default::default()
        };
        config.storage.read_pool_workers = 2;
        config.dedup.rescan_interval_ms = 50;
        config.gc.enabled = false;
        let mut rng = StdRng::seed_from_u64(seed);
        let then = content(&mut rng, BLOCKS);
        let mut setup =
            Self { dir, _meta: meta, config, lv3, desc, paths, pairs, rng, now: then.clone(), then };
        setup.fill();
        setup
    }

    /// A volume, a snapshot of it, and then half of it written again.
    fn fill(&mut self) {
        let engine = self.start();
        engine.create_volume("v", (BLOCKS * BLOCK) as u64, CompressionAlgo::Lz4).unwrap();
        let vol = engine.open_volume("v").unwrap();
        let mut at = 0;
        while at < BLOCKS {
            let n = self.rng.gen_range(1..=32).min(BLOCKS - at);
            vol.write((at * BLOCK) as u64, &self.then[at * BLOCK..][..n * BLOCK]).unwrap();
            at += n;
        }
        engine.create_snapshot("v", "s").unwrap();
        for _ in 0..BLOCKS / 16 {
            let n = self.rng.gen_range(1..=16);
            let at = self.rng.gen_range(0..BLOCKS - n) * BLOCK;
            let new = content(&mut self.rng, n);
            vol.write(at as u64, &new).unwrap();
            self.now[at..at + new.len()].copy_from_slice(&new);
        }
        drop(vol);
        engine.shutdown().unwrap();
    }

    fn start(&self) -> OnyxEngine {
        OnyxEngine::open(&self.config).unwrap()
    }

    /// The file and the place in it of what a member of LV3 has at `offset`.
    fn place(&self, member: usize, offset: usize) -> (std::fs::File, u64) {
        let file = std::fs::OpenOptions::new().read(true).write(true).open(&self.paths[member]);
        let index = self.desc.members[member].chunklet_index;
        let start = PD_RESERVED_BYTES + u64::from(index) * CHUNKLET_SIZE + CHUNKLET_HEADER_BYTES;
        (file.unwrap(), start + offset as u64)
    }

    fn on_disk(&self, member: usize) -> Vec<u8> {
        let mut content = vec![0; USED];
        let (file, at) = self.place(member, 0);
        file.read_exact_at(&mut content, at).unwrap();
        content
    }

    fn put_on_disk(&self, member: usize, content: &[u8]) {
        let (file, at) = self.place(member, 0);
        file.write_all_at(content, at).unwrap();
    }

    /// Of the blocks that a member uses, those that `which` says are garbage now. Returns how many.
    fn damage(&mut self, member: usize, which: impl Fn(usize) -> bool) -> usize {
        let mut content = self.on_disk(member);
        let mut damaged = 0;
        for (i, block) in content.chunks_exact_mut(BLOCK).enumerate() {
            if which(i) && block.iter().any(|b| *b != 0) {
                self.rng.fill_bytes(block);
                damaged += 1;
            }
        }
        self.put_on_disk(member, &content);
        damaged
    }

    /// Returns how many reads failed. Nothing else than what was written may come back.
    fn check(&self, engine: &OnyxEngine, volume: &str, data: &[u8]) -> usize {
        let vol = engine.open_volume(volume).unwrap();
        let mut failed = 0;
        for (i, piece) in data.chunks(8 * BLOCK).enumerate() {
            match vol.read((i * 8 * BLOCK) as u64, piece.len()) {
                Ok(got) => assert!(got == piece, "wrong data in {volume} at block {}", i * 8),
                Err(_) => failed += 1,
            }
        }
        failed
    }

    fn check_all(&self, engine: &OnyxEngine) -> usize {
        engine.clone_snapshot("v", "s", "clone").unwrap();
        let failed = self.check(engine, "v", &self.now) + self.check(engine, "clone", &self.then);
        engine.delete_volume("clone").unwrap();
        failed
    }

    fn scrub(&self, engine: &OnyxEngine) -> (String, String) {
        let id = engine.start_scrub(&self.lv3.to_string()).unwrap();
        let give_up = Instant::now() + Duration::from_secs(600);
        loop {
            let job = onyx_storage::chunklet_ops::job_view(id).unwrap();
            if job.state != "running" {
                return (job.state, job.detail);
            }
            assert!(Instant::now() < give_up, "{job:?}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Everything is as it was, also what is computed from the other disks when two are gone.
    fn assert_whole(&self, engine: OnyxEngine) {
        let (state, detail) = self.scrub(&engine);
        assert_eq!(state, "done", "{detail}");
        assert!(detail.contains("sets_skipped_degraded=0 blocks_repaired=0 "), "{detail}");
        assert_eq!(self.check_all(&engine), 0);
        engine.shutdown().unwrap();
        drop(engine);
        let shelf = tempfile::tempdir().unwrap();
        let copy = |from: &Path, to: &Path| {
            for file in from.read_dir().unwrap().map(|file| file.unwrap().path()) {
                let mut cp = std::process::Command::new("cp");
                assert!(cp.arg("--sparse=always").arg(file).arg(to).status().unwrap().success());
            }
        };
        copy(self.dir.path(), shelf.path());
        for gone in [self.pairs[0], *self.pairs.last().unwrap()] {
            gone.map(|member| std::fs::remove_file(&self.paths[member]).unwrap());
            let engine = self.start();
            assert_eq!(engine.chunklet_pool().unwrap().failed_pds().len(), 2);
            assert_eq!(self.check_all(&engine), 0);
            engine.shutdown().unwrap();
            drop(engine);
            copy(shelf.path(), self.dir.path());
        }
    }
}

fn status(engine: &OnyxEngine) -> String {
    engine.status_report().unwrap()
}

fn units_repaired(engine: &OnyxEngine) -> u64 {
    engine.metrics_snapshot().lv3_units_repaired
}

#[test]
fn reads_repair_what_one_disk_has_wrong() {
    let mut setup = Setup::new(1);
    assert!(setup.damage(3, |_| true) > 100);
    let engine = setup.start();
    assert!(!status(&engine).contains("DATA_"), "{}", status(&engine));
    assert_eq!(setup.check_all(&engine), 0);
    assert!(units_repaired(&engine) > 20);
    let text = status(&engine);
    assert!(text.contains("DATA_REPAIRED: ") && !text.contains("DATA_DAMAGED"), "{text}");
    // Not only for the reader: the disk has it again.
    let before = units_repaired(&engine);
    assert_eq!(setup.check_all(&engine), 0);
    assert_eq!(units_repaired(&engine), before);
    // Which leaves what nobody reads.
    assert_eq!(setup.scrub(&engine).0, "done");
    setup.assert_whole(engine);
}

#[test]
fn so_do_reads_of_what_two_disks_have_wrong_in_the_same_stripes() {
    let mut setup = Setup::new(2);
    assert!(setup.damage(0, |i| i % 3 == 0) > 50);
    assert!(setup.damage(5, |i| i % 2 == 0) > 50);
    let engine = setup.start();
    assert_eq!(setup.check_all(&engine), 0);
    assert_eq!(setup.scrub(&engine).0, "done");
    setup.assert_whole(engine);
}

/// A read repairs what its checksum is of. The rest of the stripe is not left to the next lap:
/// until it is right as well, a disk that fails would be one too many.
#[test]
fn what_reads_have_found_is_made_whole_soon() {
    let mut setup = Setup::new(8);
    let engine = setup.start();
    let mut read = std::collections::HashSet::new();
    let start = setup.place(3, 0).1;
    for lba in 0..BLOCKS as u64 {
        let found = engine.find_block("v", lba).unwrap();
        let places = found["blocks"].as_array().unwrap().iter().flat_map(|b| b["places"].as_array().unwrap());
        let is_on = |place: &&serde_json::Value| {
            place["is_it"] == true && place["disk"] == setup.paths[3].to_str().unwrap()
        };
        let offsets = places.filter(is_on).map(|place| place["offset"].as_u64().unwrap() - start);
        read.extend(offsets.map(|at| at as usize / BLOCK));
    }
    engine.shutdown().unwrap();
    drop(engine);
    assert!(setup.damage(3, |i| read.contains(&i)) > 50);
    assert!(setup.damage(7, |i| read.contains(&i)) > 50);
    let engine = setup.start();
    assert_eq!(setup.check_all(&engine), 0);
    let give_up = Instant::now() + Duration::from_secs(300);
    loop {
        let scrub = engine.status_snapshot().unwrap().chunklet_scrub.unwrap();
        if scrub.undecided == 0 {
            assert!(scrub.blocks_repaired > 50 && scrub.undecided_secs == 0, "{}", status(&engine));
            break;
        }
        assert!(scrub.undecided_secs > 0 && Instant::now() < give_up, "{}", status(&engine));
        std::thread::sleep(Duration::from_millis(50));
    }
    engine.shutdown().unwrap();
    drop(engine);
    assert!(setup.damage(0, |i| read.contains(&i)) > 50);
    let engine = setup.start();
    assert_eq!(setup.check_all(&engine), 0);
    assert_eq!(setup.scrub(&engine).0, "done");
    setup.assert_whole(engine);
}

/// Also what only a snapshot has, and parity.
#[test]
fn a_scrub_repairs_what_nobody_has_read() {
    let mut setup = Setup::new(3);
    for member in 0..8 {
        assert!(setup.damage(member, |i| i % 8 == member) > 10);
    }
    let engine = setup.start();
    let (state, detail) = setup.scrub(&engine);
    assert_eq!(state, "done", "{detail}");
    assert!(detail.contains("units_lost=0 undecided=0"), "{detail}");
    let repaired = units_repaired(&engine);
    assert!(repaired > 10, "{detail}");
    // After that not one read has to repair something.
    assert_eq!(setup.check_all(&engine), 0);
    assert_eq!(units_repaired(&engine), repaired);
    let text = status(&engine);
    assert!(text.contains("DATA_REPAIRED: ") && !text.contains("DATA_DAMAGED"), "{text}");
    setup.assert_whole(engine);
}

/// Nothing can compute data from five of eight disks. The reads fail, and nobody makes it
/// worse: as soon as one of the disks has its data again all of it is there.
#[test]
fn damage_that_cannot_be_repaired_is_reported_and_kept() {
    let mut setup = Setup::new(4);
    let original = setup.on_disk(1);
    let is_hit = |i: usize| i % 16 == 0;
    for member in [1, 2, 4] {
        assert!(setup.damage(member, is_hit) > 5);
    }
    let engine = setup.start();
    let failed = setup.check_all(&engine);
    assert!(failed > 5, "{failed}");
    let text = status(&engine);
    assert!(text.contains("DATA_DAMAGED: "), "{text}");
    for _ in 0..2 {
        let (state, detail) = setup.scrub(&engine);
        assert_eq!(state, "error", "{detail}");
        assert!(!detail.contains("units_lost=0"), "{detail}");
    }
    assert_eq!(setup.check_all(&engine), failed);
    setup.put_on_disk(1, &original);
    assert_eq!(setup.check_all(&engine), 0);
    assert_eq!(setup.scrub(&engine).0, "done");
    setup.assert_whole(engine);
}

/// The disk has to stay in use, as another one is gone and it has the last copy of something.
/// Its block stays wrong, and so the stripe must stay as it is: what the disk says is not what
/// the parity has to fit.
#[test]
fn a_stripe_stays_as_it_is_when_a_disk_does_not_take_the_repair() {
    let setup = Setup::with_disks(9, 8);
    let engine = setup.start();
    let pool = engine.chunklet_pool().unwrap().clone();
    let member_of = |pd| setup.desc.members.iter().position(|m| m.pd == pd);
    let chunklet = &setup.config.chunklet;
    let mirrors = pool.list_lds().into_iter().filter(|ld| {
        [&chunklet.lv2_ld_id, &chunklet.meta_ld_id].contains(&&Some(ld.id.to_string()))
    });
    let pairs: Vec<_> = mirrors
        .flat_map(|ld| ld.members.chunks(2).map(|set| [set[0].pd, set[1].pd]).collect::<Vec<_>>())
        .flat_map(|[a, b]| [(a, b), (b, a)])
        .collect();
    // LV3 itself does not miss a disk.
    let pair = pairs.into_iter().find(|(gone, _)| member_of(*gone).is_none());
    let (gone, stays) = pair.expect("the ninth disk has a copy of something");
    let gone = pool.pd(gone).unwrap().path().to_path_buf();
    let stays = member_of(stays).unwrap();
    drop(pool);
    let disk = setup.paths[stays].to_str().unwrap();
    let place = (0..BLOCKS as u64).find_map(|lba| {
        let found = engine.find_block("v", lba).unwrap();
        let blocks = found["blocks"].as_array().unwrap().iter();
        let mut places = blocks.flat_map(|block| block["places"].as_array().unwrap());
        let place = places.find(|place| place["is_it"] == true && place["disk"] == disk);
        place.map(|place| place["offset"].as_u64().unwrap())
    });
    let place = place.unwrap();
    engine.shutdown().unwrap();
    drop(engine);
    std::fs::remove_file(gone).unwrap();

    let is_over = AtomicBool::new(false);
    std::thread::scope(|scope| {
        // Also when a check fails.
        let _end = OnDrop(|| is_over.store(true, Ordering::Relaxed));
        let file = setup.place(stays, 0).0;
        let write = move || file.write_all_at(&[0xA5; BLOCK], place).unwrap();
        write();
        scope.spawn(|| {
            let write = write;
            while !is_over.load(Ordering::Relaxed) {
                write();
            }
        });
        let engine = setup.start();
        assert_eq!(setup.check(&engine, "v", &setup.now), 0);
        let (_, detail) = setup.scrub(&engine);
        assert!(detail.contains("units_lost=0 "), "{detail}");
        assert_eq!(setup.check(&engine, "v", &setup.now), 0);
        assert!(!status(&engine).contains("DATA_DAMAGED"));
        engine.shutdown().unwrap();
    });
    // The next scrub finds it again.
    let engine = setup.start();
    let (state, detail) = setup.scrub(&engine);
    assert_eq!(state, "done", "{detail}");
    let repaired = units_repaired(&engine);
    assert_eq!(setup.check_all(&engine), 0);
    assert_eq!(units_repaired(&engine), repaired);
    engine.shutdown().unwrap();
}

#[test]
fn the_scrub_in_the_background_repairs_without_being_asked() {
    let mut setup = Setup::new(5);
    assert!(setup.damage(2, |i| i % 5 == 0) > 20);
    setup.config.chunklet.scrub_lap_days = 5.0 / 86400.0;
    let engine = setup.start();
    let give_up = Instant::now() + Duration::from_secs(600);
    loop {
        let scrub = engine.status_snapshot().unwrap().chunklet_scrub.unwrap();
        if scrub.sets_done == scrub.sets && scrub.blocks_repaired > 0 && scrub.undecided == 0 {
            break;
        }
        assert!(Instant::now() < give_up, "{}", status(&engine));
        std::thread::sleep(Duration::from_millis(50));
    }
    let repaired = units_repaired(&engine);
    assert!(repaired > 0);
    assert_eq!(setup.check_all(&engine), 0);
    assert_eq!(units_repaired(&engine), repaired);
    engine.shutdown().unwrap();
    drop(engine);
    setup.config.chunklet.scrub_lap_days = 0.0;
    let engine = setup.start();
    setup.assert_whole(engine);
}

/// The garbage collector moves live data. It must not move garbage, nor give up.
#[test]
fn the_garbage_collector_moves_what_was_written() {
    let mut setup = Setup::new(6);
    for member in [1, 4] {
        assert!(setup.damage(member, |_| true) > 100);
    }
    setup.config.gc.enabled = true;
    setup.config.gc.scan_interval_ms = 50;
    setup.config.gc.dead_ratio_threshold = 0.1;
    let engine = setup.start();
    let give_up = Instant::now() + Duration::from_secs(300);
    while units_repaired(&engine) < 3 || engine.metrics_snapshot().gc_blocks_rewritten < 50 {
        assert!(Instant::now() < give_up, "{}", status(&engine));
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(setup.check_all(&engine), 0);
    engine.shutdown().unwrap();
}

#[test]
fn a_damaged_superblock_does_not_keep_the_engine_from_starting() {
    let mut setup = Setup::new(7);
    assert_eq!(setup.damage(0, |i| i == 0), 1);
    let engine = setup.start();
    assert_eq!(setup.check_all(&engine), 0);
    // The rest of its block, which has no checksum, is left to the scrub.
    assert_eq!(setup.scrub(&engine).0, "done");
    setup.assert_whole(engine);
}
