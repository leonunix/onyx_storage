//! LV3 has no room left. Writes that were acknowledged stay, others are refused, and what
//! makes room works.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use onyx_storage::config::{BufferConfig, MetaConfig, OnyxConfig, StorageConfig};
use onyx_storage::engine::OnyxEngine;
use onyx_storage::error::OnyxError;
use onyx_storage::types::CompressionAlgo;
use tempfile::TempDir;

const BLOCK: usize = 4096;
/// LV3 has this many blocks, and the volume four times as many.
const BLOCKS: usize = 16 * 1024;

struct Setup {
    dir: TempDir,
    config: OnyxConfig,
}

/// What nobody else writes: the block knows where it belongs, and which write it is from.
fn block(lba: usize, version: u64) -> [u8; BLOCK] {
    let mut data = [0u8; BLOCK];
    let mut state = (lba as u64) << 32 ^ version.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    for word in data.chunks_exact_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        word.copy_from_slice(&state.to_le_bytes());
    }
    data
}

fn blocks(lba: usize, count: usize, version: u64) -> Vec<u8> {
    (lba..lba + count).flat_map(|lba| block(lba, version)).collect()
}

impl Setup {
    fn new() -> Self {
        let _ = tracing_subscriber::fmt().with_env_filter("warn").with_test_writer().try_init();
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, blocks: usize| {
            let path = dir.path().join(name);
            std::fs::File::create(&path).unwrap().set_len((blocks * BLOCK) as u64).unwrap();
            path
        };
        let mut config = OnyxConfig {
            meta: MetaConfig {
                path: Some(dir.path().join("meta")),
                block_cache_mb: 16,
                checkpoint_interval_ms: 500,
                dedup_cuckoo_buckets: 100_000,
                ..MetaConfig::default()
            },
            storage: StorageConfig {
                data_device: Some(file("data", BLOCKS)),
                default_compression: CompressionAlgo::None,
                read_pool_workers: 2,
                ..StorageConfig::default()
            },
            buffer: BufferConfig {
                device: Some(file("buffer", 4096)),
                capacity_mb: 16,
                shards: 2,
                no_space_wait_secs: 10,
                ..BufferConfig::default()
            },
            ..OnyxConfig::default()
        };
        config.gc.reclaim_grace_secs = 0;
        config.gc.scan_interval_ms = 100;
        Self { dir, config }
    }

    fn start(&self) -> OnyxEngine {
        OnyxEngine::open(&self.config).unwrap()
    }

    /// The same files as a crash would leave them.
    fn crashed(&self) -> Self {
        let copy = tempfile::tempdir().unwrap();
        let status = std::process::Command::new("cp")
            .args(["-r", "--sparse=always"])
            .arg(self.dir.path().join("."))
            .arg(copy.path())
            .status();
        assert!(status.unwrap().success());
        let mut config = self.config.clone();
        config.meta.path = Some(copy.path().join("meta"));
        config.storage.data_device = Some(copy.path().join("data"));
        config.buffer.device = Some(copy.path().join("buffer"));
        Self { dir: copy, config }
    }
}

fn check(engine: &OnyxEngine, volume: &str, versions: &[u64]) {
    let vol = engine.open_volume(volume).unwrap();
    for (lba, &version) in versions.iter().enumerate() {
        let got = vol.read((lba * BLOCK) as u64, BLOCK).unwrap();
        let expected = if version == 0 { [0; BLOCK] } else { block(lba, version) };
        assert!(got == expected, "block {lba} is not what write {version} put there");
    }
}

/// Writes until the engine says that there is no room. Returns how many blocks are in.
fn fill(engine: &OnyxEngine, volume: &str) -> usize {
    const WRITE: usize = 8;
    let (next, full) = (AtomicUsize::new(0), AtomicBool::new(false));
    let vol = engine.open_volume(volume).unwrap();
    let done = std::sync::Mutex::new(vec![false; 4 * BLOCKS]);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while !full.load(Ordering::Relaxed) {
                    let lba = next.fetch_add(WRITE, Ordering::Relaxed);
                    match vol.write((lba * BLOCK) as u64, &blocks(lba, WRITE, 1)) {
                        Ok(()) => done.lock().unwrap()[lba..lba + WRITE].fill(true),
                        Err(OnyxError::SpaceExhausted) => full.store(true, Ordering::Relaxed),
                        Err(error) => panic!("{error}"),
                    }
                }
            });
        }
    });
    let done = done.into_inner().unwrap();
    // Those that were refused are in none of the checks.
    done.iter().position(|done| !done).unwrap()
}

#[test]
fn a_full_pool_refuses_writes_and_keeps_those_it_took() {
    let setup = Setup::new();
    let engine = setup.start();
    engine.create_volume("v", (4 * BLOCKS * BLOCK) as u64, CompressionAlgo::None).unwrap();
    let started = Instant::now();
    let written = fill(&engine, "v");
    println!("{written} of {BLOCKS} blocks in {:?}", started.elapsed());
    assert!(written > BLOCKS * 9 / 10, "{written}");
    check(&engine, "v", &vec![1; written]);

    // A crash with the log as full as it gets.
    let copy = setup.crashed();
    let crashed = copy.start();
    check(&crashed, "v", &vec![1; written]);
    crashed.shutdown().unwrap();

    // What is given back can be written again.
    let vol = engine.open_volume("v").unwrap();
    vol.discard(0, (BLOCKS / 4 * BLOCK) as u64).unwrap();
    let started = Instant::now();
    for lba in (0..BLOCKS / 8).step_by(8) {
        vol.write((lba * BLOCK) as u64, &blocks(lba, 8, 2)).unwrap();
    }
    println!("room was back after {:?}", started.elapsed());
    assert!(started.elapsed() < Duration::from_secs(30));
    let mut versions = vec![1; written];
    versions[..BLOCKS / 4].fill(0);
    versions[..BLOCKS / 8].fill(2);
    check(&engine, "v", &versions);
    drop(vol);
    engine.shutdown().unwrap();
    let again = setup.start();
    check(&again, "v", &versions);
}

/// An overwrite gives back what it takes. So what is written already can be written again,
/// as often as one likes, when there is no room for anything new.
#[test]
fn what_is_there_can_be_overwritten_in_a_full_pool() {
    let setup = Setup::new();
    let engine = setup.start();
    engine.create_volume("v", (4 * BLOCKS * BLOCK) as u64, CompressionAlgo::None).unwrap();
    let written = fill(&engine, "v");
    let vol = engine.open_volume("v").unwrap();
    let mut versions = vec![1; written];
    let started = Instant::now();
    // Ten times what overwrites may take before something has to come back.
    const OVERWRITTEN: usize = 1280;
    for i in 0..OVERWRITTEN / 8 {
        let lba = i * 8 % 512;
        let version = 2 + (i * 8 / 512) as u64;
        vol.write((lba * BLOCK) as u64, &blocks(lba, 8, version)).unwrap();
        versions[lba..lba + 8].fill(version);
        if i % 16 == 0 {
            let new = vol.write((3 * BLOCKS * BLOCK) as u64, &blocks(0, 8, 1));
            assert!(matches!(new, Err(OnyxError::SpaceExhausted)), "{new:?}");
        }
    }
    println!("{OVERWRITTEN} blocks overwritten in {:?}", started.elapsed());
    check(&engine, "v", &versions);
    let copy = setup.crashed();
    check(&copy.start(), "v", &versions);
}

/// The log has more than LV3 has room for: versions that let in every write left it like that.
/// Its block device cannot go before its requests are done.
#[test]
fn a_write_does_not_wait_for_room_in_a_deleted_volume() {
    let mut setup = Setup::new();
    setup.config.buffer.no_space_wait_secs = 300;
    setup.config.gc.enabled = false;
    let engine = setup.start();
    engine.create_volume("v", (2 * BLOCKS * BLOCK) as u64, CompressionAlgo::None).unwrap();
    let vol = engine.open_volume("v").unwrap();
    let written = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            (0..2 * BLOCKS).find_map(|lba| {
                let result = vol.write((lba * BLOCK) as u64, &block(lba, 1));
                written.fetch_add(1, Ordering::Relaxed);
                result.err()
            })
        });
        let stuck = || {
            let before = written.load(Ordering::Relaxed);
            std::thread::sleep(Duration::from_millis(500));
            before > BLOCKS / 2 && before == written.load(Ordering::Relaxed)
        };
        while !stuck() {}
        let started = Instant::now();
        engine.delete_volume("v").unwrap();
        let error = writer.join().unwrap();
        assert!(matches!(error, Some(OnyxError::VolumeDeleted(_))), "{error:?}");
        assert!(started.elapsed() < Duration::from_secs(30), "{:?}", started.elapsed());
    });
    engine.shutdown().unwrap();
}

#[test]
fn an_engine_starts_although_the_log_does_not_fit() {
    let setup = Setup::new();
    let engine = setup.start();
    engine.create_volume("v", (4 * BLOCKS * BLOCK) as u64, CompressionAlgo::None).unwrap();
    let mut written = fill(&engine, "v");
    engine.buffer_pool().unwrap().ignore_room_for_test(true);
    let vol = engine.open_volume("v").unwrap();
    let more = BLOCKS / 16;
    for lba in (written..written + more).step_by(8) {
        vol.write((lba * BLOCK) as u64, &blocks(lba, 8, 1)).unwrap();
    }
    written += more;
    let copy = setup.crashed();
    let started = Instant::now();
    let crashed = copy.start();
    println!("started in {:?}", started.elapsed());
    check(&crashed, "v", &vec![1; written]);
    let status = crashed.status_report().unwrap();
    assert!(status.contains("LV3_SPACE_FULL"), "{status}");
    let vol = crashed.open_volume("v").unwrap();
    let new = vol.write((3 * BLOCKS * BLOCK) as u64, &blocks(0, 8, 1));
    assert!(matches!(new, Err(OnyxError::SpaceExhausted)), "{new:?}");
    // Stopping takes no longer than usual, and starting again is no different.
    drop(vol);
    let started = Instant::now();
    assert!(crashed.shutdown().is_err(), "the log is not empty");
    println!("stopped in {:?}", started.elapsed());
    drop(crashed);
    let crashed = copy.start();
    check(&crashed, "v", &vec![1; written]);

    let vol = crashed.open_volume("v").unwrap();
    vol.discard(0, (BLOCKS / 4 * BLOCK) as u64).unwrap();
    let started = Instant::now();
    while crashed.buffer_pool().unwrap().pending_count() > 0 {
        assert!(started.elapsed() < Duration::from_secs(30));
        std::thread::sleep(Duration::from_millis(10));
    }
    println!("the log was in LV3 {:?} after the discard", started.elapsed());
    vol.write((3 * BLOCKS * BLOCK) as u64, &blocks(3 * BLOCKS, 8, 1)).unwrap();
    let mut versions = vec![1; written];
    versions[..BLOCKS / 4].fill(0);
    check(&crashed, "v", &versions);
    drop(vol);
    crashed.shutdown().unwrap();
}
