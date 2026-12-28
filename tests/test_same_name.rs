//! A volume is deleted and another one gets its name, while something for the first one is still
//! on its way: a thread of its block device has it, or it waits.

use onyx_storage::config::OnyxConfig;
use onyx_storage::engine::OnyxEngine;
use onyx_storage::error::OnyxError;
use onyx_storage::types::{CompressionAlgo, Lba};
use onyx_storage::volume::OnyxVolume;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const BLOCK: usize = 4096;
const SIZE: u64 = 4 << 20;

struct Setup {
    _dir: TempDir,
    config: OnyxConfig,
    engine: OnyxEngine,
    /// The generation of the volume that is gone, and what somebody still has of it.
    old: u64,
    handle: OnyxVolume,
}

fn setup() -> Setup {
    let dir = tempfile::tempdir().unwrap();
    let file = |name: &str, size: u64| {
        let path = dir.path().join(name);
        std::fs::File::create(&path).unwrap().set_len(size).unwrap();
        Some(path)
    };
    let mut config = OnyxConfig::default();
    config.meta.path = Some(dir.path().join("meta"));
    config.meta.block_cache_mb = 8;
    config.storage.data_device = file("data", 16 << 20);
    config.buffer.device = file("log", 4096 + (4 << 20));
    config.buffer.capacity_mb = 4;
    config.buffer.shards = 1;
    config.gc.enabled = false;
    let engine = OnyxEngine::open(&config).unwrap();
    engine.create_volume("v", SIZE, CompressionAlgo::None).unwrap();
    let old = engine.list_volumes().unwrap()[0].created_at;
    let handle = engine.open_volume("v").unwrap();
    engine.delete_volume("v").unwrap();
    engine.create_volume("v", SIZE, CompressionAlgo::None).unwrap();
    Setup { _dir: dir, config, engine, old, handle }
}

#[test]
fn a_late_write_does_not_cost_the_new_volume_one() {
    let Setup { _dir, config, engine, old, .. } = setup();
    let has_all = |engine: &OnyxEngine| {
        let data = engine.open_volume("v").unwrap().read(0, 2 * BLOCK).unwrap();
        assert!(data[..BLOCK].iter().all(|b| *b == 2), "the acknowledged write is gone");
        assert!(data[BLOCK..].iter().all(|b| *b == 0), "from the volume before");
    };
    engine.open_volume("v").unwrap().write(0, &[2; BLOCK]).unwrap();
    let zones = engine.zone_manager().unwrap();
    for (offset, len) in [(0, BLOCK), (BLOCK as u64, BLOCK), (512, 1024)] {
        let late = match len {
            BLOCK => zones.submit_write("v", Lba(offset / BLOCK as u64), 1, &[1; BLOCK], old),
            _ => zones.submit_write_partial("v", offset, &[1; 1024], old),
        };
        assert!(matches!(late, Err(OnyxError::VolumeDeleted(_))), "{offset}+{len}: {late:?}");
    }
    has_all(&engine);
    let started = Instant::now();
    while engine.buffer_pool().unwrap().pending_count() > 0 {
        assert!(started.elapsed() < Duration::from_secs(30));
        std::thread::sleep(Duration::from_millis(5));
    }
    has_all(&engine);
    engine.shutdown().unwrap();
    drop(engine);
    has_all(&OnyxEngine::open(&config).unwrap());
}

#[test]
fn a_late_discard_does_not_reach_the_new_volume() {
    let Setup { _dir, engine, handle, .. } = setup();
    engine.open_volume("v").unwrap().write(0, &[2; BLOCK]).unwrap();
    engine.create_snapshot("v", "s").unwrap();
    let late = handle.discard(0, SIZE);
    assert!(matches!(late, Err(OnyxError::VolumeDeleted(_))), "{late:?}");
    let data = engine.open_volume("v").unwrap().read(0, BLOCK).unwrap();
    assert!(data.iter().all(|b| *b == 2));
}
