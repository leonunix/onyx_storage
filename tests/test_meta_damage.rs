//! The metadata is on a mirror. What one of its disks has wrong, in its file, must not matter:
//! not to the engine, not to the data, and not for longer than until the next check.

use std::fs::{File, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use onyx_chunklet::types::{CHUNKLET_HEADER_BYTES, CHUNKLET_SIZE, PD_RESERVED_BYTES};
use onyx_storage::config::{ChunkletConfig, ChunkletIoBackend, MetaBackendKind, MetaConfig, OnyxConfig};
use onyx_storage::engine::OnyxEngine;
use onyx_storage::meta::backend::metadb;
use onyx_storage::meta::store::MetaCheck;
use onyx_storage::types::CompressionAlgo;
use rand::rngs::StdRng;
use rand::{Rng, RngCore, SeedableRng};
use tempfile::TempDir;

const BLOCK: usize = 4096;
const BLOCKS: usize = 2048;

/// One copy of a part of the meta LD: a file and where in it that is.
type Copy = (File, u64);

struct Setup {
    _dir: TempDir,
    config: OnyxConfig,
    /// The two copies of each part.
    mirrors: Vec<[Copy; 2]>,
    data: Vec<u8>,
    rng: StdRng,
}

impl Setup {
    fn new(seed: u64) -> Self {
        Self::with(seed, MetaConfig::default())
    }

    fn with(seed: u64, meta_config: MetaConfig) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let devices: Vec<PathBuf> = (0..8).map(|i| dir.path().join(format!("pd{i}"))).collect();
        for path in &devices {
            File::create(path).unwrap().set_len(5 << 30).unwrap();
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
        let (pool, lv3, lv2, meta) = onyx_storage::chunklet_pool::init_pool(&chunklet).unwrap();
        let ld = pool.find_ld(meta).unwrap();
        assert_eq!(ld.set_size, 2);
        let place = |member: &onyx_chunklet::LdMember| {
            let path = pool.pd(member.pd).unwrap().path().to_path_buf();
            let start = PD_RESERVED_BYTES + u64::from(member.chunklet_index) * CHUNKLET_SIZE;
            let file = OpenOptions::new().read(true).write(true).open(path).unwrap();
            (file, start + CHUNKLET_HEADER_BYTES)
        };
        let mirrors = ld.members.chunks(2).map(|set| [place(&set[0]), place(&set[1])]).collect();
        drop(pool);
        chunklet.lv3_ld_id = Some(lv3.to_string());
        chunklet.lv2_ld_id = Some(lv2.to_string());
        chunklet.meta_ld_id = Some(meta.to_string());
        let config = OnyxConfig {
            meta: MetaConfig {
                path: Some(dir.path().join("meta")),
                backend: MetaBackendKind::Chunklet,
                block_cache_mb: 32,
                checkpoint_interval_ms: 500,
                dedup_cuckoo_buckets: 100_000,
                ..meta_config
            },
            chunklet,
            ..Default::default()
        };
        let mut rng = StdRng::seed_from_u64(seed);
        let mut data = vec![0; BLOCKS * BLOCK];
        rng.fill_bytes(&mut data);
        let mut setup = Self { _dir: dir, config, mirrors, data, rng };
        let engine = setup.start();
        engine.create_volume("v", (BLOCKS * BLOCK) as u64, CompressionAlgo::Lz4).unwrap();
        setup.write_some(&engine);
        engine.create_snapshot("v", "s").unwrap();
        setup.write_some(&engine);
        engine.shutdown().unwrap();
        setup
    }

    fn start(&self) -> OnyxEngine {
        OnyxEngine::open(&self.config).unwrap()
    }

    fn write_some(&mut self, engine: &OnyxEngine) {
        let vol = engine.open_volume("v").unwrap();
        for _ in 0..200 {
            let blocks = self.rng.gen_range(1..=16);
            let at = self.rng.gen_range(0..BLOCKS - blocks) * BLOCK;
            let new = &mut self.data[at..at + blocks * BLOCK];
            self.rng.fill_bytes(new);
            vol.write(at as u64, new).unwrap();
        }
        let whole: Vec<u8> = vol.read(0, self.data.len()).unwrap();
        // What was never written reads as zeros.
        self.data = whole;
    }

    fn assert_data(&self, engine: &OnyxEngine) {
        let vol = engine.open_volume("v").unwrap();
        assert!(vol.read(0, self.data.len()).unwrap() == self.data);
    }

    /// Damage every block of the meta LD that has something in it, in one of the copies that
    /// `copies` names.
    fn damage(&mut self, copies: &[usize]) -> usize {
        let mut damaged = 0;
        for mirror in &self.mirrors {
            for at in blocks_with_data(&mirror[0]) {
                let copy = copies[self.rng.gen_range(0..copies.len())];
                damage_block(&mirror[copy], at, &mut self.rng);
                damaged += 1;
            }
        }
        damaged
    }
}

fn damage_block((file, start): &Copy, at: u64, rng: &mut StdRng) {
    let mut block = [0; BLOCK];
    file.read_exact_at(&mut block, start + at).unwrap();
    match rng.gen_range(0..3) {
        0 => block[rng.gen_range(0..BLOCK)] ^= 1 << rng.gen_range(0..8),
        1 => rng.fill_bytes(&mut block),
        _ => block.fill(0),
    }
    file.write_all_at(&block, start + at).unwrap();
}

/// Those that are not zero.
fn blocks_with_data((file, start): &Copy) -> Vec<u64> {
    let (mut blocks, mut at) = (Vec::new(), *start as i64);
    let end = (start + CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES) as i64;
    loop {
        // The files have holes.
        at = unsafe { libc::lseek(file.as_raw_fd(), at, libc::SEEK_DATA) };
        if at < 0 || at >= end {
            return blocks;
        }
        let mut block = [0; BLOCK];
        file.read_exact_at(&mut block, at as u64).unwrap();
        if block.iter().any(|byte| *byte != 0) {
            blocks.push(at as u64 - start);
        }
        at += BLOCK as i64;
    }
}

fn check(engine: &OnyxEngine) -> MetaCheck {
    let mut total = MetaCheck::default();
    let mut from = Some(0);
    while let Some(at) = from {
        let check = engine.meta().check_meta_pages(at, 500).unwrap();
        total.checked += check.checked;
        total.repaired += check.repaired;
        total.bad.extend(check.bad);
        from = check.next;
    }
    total
}

#[test]
fn metadata_damaged_on_one_disk_of_each_mirror_costs_nothing() {
    let mut setup = Setup::new(1);
    for copies in [&[0][..], &[1], &[0, 1]] {
        let damaged = setup.damage(copies);
        assert!(damaged > 50, "{damaged}");
        let engine = setup.start();
        setup.assert_data(&engine);
        let found = check(&engine);
        assert!(found.checked > 50 && found.bad.is_empty(), "{found:?}");
        assert!(engine.meta().meta_pages_repaired() > 0);
        assert_eq!(engine.meta().meta_pages_bad(), 0);
        assert_eq!(check(&engine).repaired, 0, "all of it is good again");
        // While it runs, between two checks.
        setup.write_some(&engine);
        setup.damage(copies);
        let found = check(&engine);
        assert!(found.repaired > 0 && found.bad.is_empty(), "{found:?}");
        setup.write_some(&engine);
        engine.clone_snapshot("v", "s", "clone").unwrap();
        engine.delete_volume("clone").unwrap();
        engine.shutdown().unwrap();
        drop(engine);
        let engine = setup.start();
        setup.assert_data(&engine);
        engine.shutdown().unwrap();
    }
}

/// No new database in place of the one that is there.
#[test]
fn metadata_damaged_on_both_disks_is_an_error() {
    let mut setup = Setup::new(2);
    let superblock = |setup: &mut Setup, copy: usize| {
        let mut block = [0; BLOCK];
        setup.rng.fill_bytes(&mut block);
        let (file, start) = &setup.mirrors[0][copy];
        file.write_all_at(&block, *start).unwrap();
    };
    superblock(&mut setup, 0);
    let engine = setup.start();
    setup.assert_data(&engine);
    engine.shutdown().unwrap();
    drop(engine);
    superblock(&mut setup, 0);
    superblock(&mut setup, 1);
    let error = OnyxEngine::open(&setup.config).err().unwrap().to_string();
    assert!(error.contains("superblock of the metadata is damaged"), "{error}");
}

/// By the scrub, both when an operator asks for it and by itself.
#[test]
fn the_scrub_repairs_metadata() {
    let mut setup = Setup::new(3);
    let engine = setup.start();
    assert!(setup.damage(&[0, 1]) > 50);
    let ld = setup.config.chunklet.meta_ld_id.clone().unwrap();
    let job = engine.start_scrub(&ld).unwrap();
    let wait_for = |what: &str, is_there: &dyn Fn() -> bool| {
        let give_up = Instant::now() + Duration::from_secs(300);
        while !is_there() {
            assert!(Instant::now() < give_up, "{what}: {}", engine.status_report().unwrap());
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    // The first page of all that is in use, on both disks.
    let find = |block: u64| engine.find_in_ld(&ld, block * BLOCK as u64).unwrap();
    assert!(find(0)["in_use"].is_null(), "the superblock is not a page");
    let used = (0..).map(find).find(|found| found["in_use"] == true).unwrap();
    let copies = used["blocks"][0]["places"].as_array().unwrap().clone();
    let result = || onyx_storage::chunklet_ops::job_view(job).unwrap();
    wait_for("the job", &|| result().state != "running");
    assert_eq!(result().state, "done", "{:?}", result());
    assert_eq!(check(&engine).repaired, 0, "{:?}", result());
    let read = |copy: &serde_json::Value| {
        let mut block = [0; BLOCK];
        let file = File::open(copy["disk"].as_str().unwrap()).unwrap();
        file.read_exact_at(&mut block, copy["offset"].as_u64().unwrap()).unwrap();
        block
    };
    assert!(copies.len() == 2 && read(&copies[0]) == read(&copies[1]) && read(&copies[0]) != [0; BLOCK]);
    let report = engine.status_report().unwrap();
    assert!(report.contains("META_COPY_DAMAGED: ") && !report.contains("META_DAMAGED"), "{report}");
    engine.shutdown().unwrap();
    drop(engine);

    setup.config.chunklet.scrub_lap_days = 1.0 / 86400.0;
    let engine = setup.start();
    let scrub = || engine.status_snapshot().unwrap().chunklet_scrub.unwrap();
    let pages = check(&engine).checked;
    assert_eq!(scrub().meta_pages_repaired, 0);
    assert!(setup.damage(&[0, 1]) > 50);
    let give_up = Instant::now() + Duration::from_secs(300);
    // Two whole rounds after the damage.
    let enough = scrub().meta_pages_checked + 2 * pages;
    while scrub().meta_pages_checked < enough {
        assert!(Instant::now() < give_up, "{:?}", scrub());
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(scrub().meta_pages_repaired > 0 && scrub().meta_pages_bad == 0);
    setup.assert_data(&engine);
    engine.shutdown().unwrap();
}

/// Pages that are neither in use nor listed as free. Versions before 2026-12-29 lost some
/// whenever two volumes that have nothing to do with each other had clones, and without
/// authoritative refcounts it still happens.
#[test]
fn lost_pages_are_found_again() {
    let mut setup = Setup::with(7, MetaConfig { rc_authoritative_reclaim: false, ..MetaConfig::default() });
    let engine = setup.start();
    engine.create_volume("other", BLOCKS as u64 * BLOCK as u64, CompressionAlgo::Lz4).unwrap();
    engine.clone_snapshot("v", "s", "clone").unwrap();
    setup.write_some(&engine);
    engine.create_snapshot("other", "s").unwrap();
    engine.clone_snapshot("other", "s", "clone of other").unwrap();
    setup.write_some(&engine);
    for clone in ["clone", "clone of other"] {
        engine.delete_volume(clone).unwrap();
    }
    engine.delete_snapshot("v", "s").unwrap();
    engine.delete_volume("other").unwrap();
    engine.shutdown().unwrap();
    drop(engine);

    let meta = || {
        let role = onyx_storage::chunklet_pool::LdRoleSel::Meta;
        onyx_storage::chunklet_pool::open_role_backend(&setup.config.chunklet, role).unwrap()
    };
    let verify = || {
        let (_pool, backend) = meta();
        let report = metadb::verify_meta_ld(&setup.config.meta, backend, Default::default()).unwrap();
        assert!(report.is_clean(), "{:?}", report.issues);
        report
    };
    let before = verify();
    assert!(!before.orphan_pages.is_empty());
    let (pool, backend) = meta();
    metadb::rebuild_free_list_offline(&setup.config.meta, backend).unwrap();
    drop(pool);
    let after = verify();
    assert!(after.orphan_pages.is_empty(), "{:?}", after.orphan_page_types);
    // Give or take what the checkpoints of the two opens moved.
    let found = after.free_pages as i64 - before.free_pages as i64;
    let lost = before.orphan_pages.len() as i64;
    assert!((found - lost).abs() < 100, "{lost} were lost, {found} more are free");
    let engine = setup.start();
    setup.assert_data(&engine);
    engine.shutdown().unwrap();
}
