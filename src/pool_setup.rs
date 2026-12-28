//! Making a pool out of blank disks: what fits on them, and the pool itself.
//!
//! What fits is not calculated. The LDs are made in a pool of empty files as large as the
//! disks, so the answer is that of the code that makes the real one.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use onyx_chunklet::io::{IoBackendKind, RawDevice};
use onyx_chunklet::ops;
use onyx_chunklet::pool::LdSpec;
use onyx_chunklet::types::{LdId, CHUNKLET_HEADER_BYTES, CHUNKLET_SIZE};
use onyx_chunklet::{Pool, PoolConfig};
use serde::Serialize;

use crate::chunklet_pool::{geom_to_spec, init_pool};
use crate::config::{ChunkletConfig, ChunkletLdGeom, OnyxConfig};
use crate::error::{OnyxError, OnyxResult};
use crate::types::BLOCK_SIZE;

const GIB: u64 = 1 << 30;
/// The rows of the write log and of the metadata are two mirrored chunklets wide.
const MIRROR_WIDTH: u16 = 2;

/// What the user wants of the layout. The rest is suggested.
#[derive(Clone, Debug, Default, PartialEq, Eq, clap::Args)]
pub struct Wishes {
    /// How LV3, which holds the data, is protected: raid6, raid5 or raid10
    #[arg(long)]
    pub raid: Option<String>,
    /// Data disks per stripe of LV3 (raid6 and raid5)
    #[arg(long)]
    pub data_disks: Option<u8>,
    /// Size of LV3
    #[arg(long)]
    pub lv3_gib: Option<u64>,
    /// Size of LV2, the write log
    #[arg(long)]
    pub lv2_gib: Option<u64>,
    /// Size of the metadata
    #[arg(long)]
    pub meta_gib: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PlannedLd {
    pub raid: String,
    /// Per stripe or mirror.
    pub data_disks: u8,
    /// Disks of a stripe or mirror that may fail.
    pub redundancy: u8,
    pub rows: u16,
    pub usable_bytes: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct Plan {
    pub devices: Vec<PathBuf>,
    pub lv3: PlannedLd,
    pub lv2: PlannedLd,
    pub meta: PlannedLd,
    /// The largest LV3 that the other two leave room for.
    pub lv3_most_bytes: u64,
    pub raw_bytes: u64,
    /// Not of any LD: where a failed disk is rebuilt to.
    pub free_bytes: u64,
    /// Stripes are as wide as the pool, so a failed disk can only be rebuilt onto a new one.
    pub needs_new_disk: bool,
}

/// The LDs for the disks of `config.chunklet.devices`: as `config.chunklet` has them, or by
/// the size of the disks if there are wishes. Returns also `config.chunklet` with their
/// geometry. Changes nothing on the disks.
pub fn plan(config: &OnyxConfig, wishes: Option<&Wishes>) -> OnyxResult<(ChunkletConfig, Plan)> {
    let mut chunklet = config.chunklet.clone();
    let sizes = chunklet.devices.iter().map(|path| size_of(path)).collect::<OnyxResult<Vec<_>>>()?;
    let raw_bytes: u64 = sizes.iter().sum();
    if let Some(wishes) = wishes {
        (chunklet.lv2, chunklet.meta) = mirrored_ones(config, wishes, sizes.len(), raw_bytes)?;
        chunklet.lv3 = lv3_geometry(sizes.len(), wishes)?;
    }
    let widest = [&chunklet.lv3, &chunklet.lv2, &chunklet.meta].map(width_of).into_iter().max();
    let needed = widest.unwrap_or(1) as usize;
    if sizes.len() < needed {
        return Err(refused(format!("it needs {needed} disks or more, there are {}", sizes.len())));
    }

    let trial = TrialPool::new(&chunklet, &sizes)?;
    trial.make("LV2", &chunklet.lv2)?;
    trial.make("the metadata", &chunklet.meta)?;
    let most = trial.pool.rows_that_fit(geom_to_spec(&chunklet.lv3)?)?;
    if most == 0 {
        return Err(refused("LV2 and the metadata leave no room for LV3".into()));
    }
    let lv3_most_bytes = most as u64 * row_bytes(&chunklet.lv3);
    if let Some(wishes) = wishes {
        chunklet.lv3.num_rows = match wishes.lv3_gib {
            Some(gib) if gib > lv3_most_bytes.div_ceil(GIB) => {
                let most = lv3_most_bytes.div_ceil(GIB);
                return Err(refused(format!("LV3 cannot have {gib} GiB, {most} GiB is the most")));
            }
            Some(gib) => rows_for(&chunklet.lv3, gib)?,
            // Some room to extend the others later.
            None => (most as u32 * 97 / 100).max(1) as u16,
        };
    }
    trial.make("LV3", &chunklet.lv3)?;

    let metrics = trial.pool.metrics()?;
    let plan = Plan {
        devices: chunklet.devices.clone(),
        lv3: planned(&chunklet.lv3),
        lv2: planned(&chunklet.lv2),
        meta: planned(&chunklet.meta),
        lv3_most_bytes,
        raw_bytes,
        free_bytes: (metrics.free_chunklets + metrics.spare_chunklets) as u64 * CHUNKLET_SIZE,
        needs_new_disk: trial.pool.recovery_room()?.needs_new_disk,
    };
    Ok((chunklet, plan))
}

const DEDUP_BUCKETS_PER_PAGE: u64 = onyx_metadb::dedup::cuckoo::BUCKETS_PER_PAGE as u64;

fn refused(why: String) -> OnyxError {
    OnyxError::Config(format!("this pool cannot be made: {why}"))
}

fn size_of(path: &Path) -> OnyxResult<u64> {
    use std::io::{Seek, SeekFrom};
    let size = std::fs::File::open(path).and_then(|mut file| file.seek(SeekFrom::End(0)));
    size.map_err(|error| refused(format!("{}: {error}", path.display())))
}

/// LV2 and the metadata.
fn mirrored_ones(
    config: &OnyxConfig,
    wishes: &Wishes,
    disks: usize,
    raw_bytes: u64,
) -> OnyxResult<(ChunkletLdGeom, ChunkletLdGeom)> {
    let lv2_gib = wishes.lv2_gib.unwrap_or_else(|| (raw_bytes / GIB / 64).clamp(2, 64));

    // 2 TiB for ten disks of 7.68 TB. A pool that is out of metadata space takes no writes.
    let (data, redundancy) = data_and_redundancy(&lv3_geometry(disks, wishes)?);
    let without_others = raw_bytes / (data + redundancy) as u64 * data as u64;
    let buckets = config.meta.dedup_cuckoo_buckets;
    let dedup_table = buckets.div_ceil(DEDUP_BUCKETS_PER_PAGE) * BLOCK_SIZE as u64;
    let least = (dedup_table * 3 / 2).div_ceil(GIB) + 2;
    let meta_gib = wishes.meta_gib.unwrap_or_else(|| (without_others / 26 / GIB).max(least));
    if meta_gib < least {
        return Err(refused(format!(
            "{meta_gib} GiB are too little for the metadata: the dedup table of \
             meta.dedup_cuckoo_buckets = {buckets} makes that {least} GiB or more"
        )));
    }
    Ok((mirrored(lv2_gib)?, mirrored(meta_gib)?))
}

/// LV3 without its rows. Unless told otherwise, stripes that do not use every disk, so that
/// a failed one is rebuilt onto the others at once.
fn lv3_geometry(disks: usize, wishes: &Wishes) -> OnyxResult<ChunkletLdGeom> {
    let suggested = match disks {
        0..=3 => "raid10",
        4 => "raid5",
        _ => "raid6",
    };
    let raid = wishes.raid.as_deref().unwrap_or(suggested).to_ascii_lowercase();
    let parity = match &*raid {
        "raid6" => 2,
        "raid5" => 1,
        "raid10" => {
            return Ok(ChunkletLdGeom {
                raid,
                set_size: 2,
                row_size: 1,
                num_rows: 1,
                strip_kib: 0,
            })
        }
        _ => return Err(refused(format!("raid is raid6, raid5 or raid10, not '{raid}'"))),
    };
    let data_disks = wishes.data_disks.unwrap_or_else(|| {
        // 6 data blocks are the 24 KiB that everything was measured with.
        disks.saturating_sub(1 + parity).clamp(2, 6) as u8
    });
    if !(2..=32).contains(&data_disks) {
        return Err(refused(format!("{data_disks} data disks per stripe, 2 to 32 are possible")));
    }
    // A strip is one block: only then can writes fill whole stripes.
    Ok(ChunkletLdGeom {
        raid,
        set_size: data_disks,
        row_size: 1,
        num_rows: 1,
        strip_kib: (BLOCK_SIZE / 1024) as u32,
    })
}

fn mirrored(gib: u64) -> OnyxResult<ChunkletLdGeom> {
    let mut geom = ChunkletLdGeom {
        raid: "raid10".into(),
        set_size: 2,
        row_size: MIRROR_WIDTH,
        num_rows: 1,
        strip_kib: 0,
    };
    geom.num_rows = rows_for(&geom, gib)?;
    Ok(geom)
}

/// The rows that hold `gib`: a row has a few KiB less than whole GiB, which do not count.
fn rows_for(geom: &ChunkletLdGeom, gib: u64) -> OnyxResult<u16> {
    let per_row = row_bytes(geom).div_ceil(GIB);
    let rows = u16::try_from(gib.max(1).div_ceil(per_row));
    rows.map_err(|_| refused(format!("{gib} GiB in rows of {per_row} GiB are too many rows")))
}

fn data_and_redundancy(geom: &ChunkletLdGeom) -> (u8, u8) {
    match &*geom.raid {
        "raid6" => (geom.set_size, 2),
        "raid5" => (geom.set_size, 1),
        _ => (1, geom.set_size - 1),
    }
}

/// Disks of one stripe or mirror.
fn width_of(geom: &ChunkletLdGeom) -> u8 {
    let (data, redundancy) = data_and_redundancy(geom);
    data + redundancy
}

fn row_bytes(geom: &ChunkletLdGeom) -> u64 {
    let data = data_and_redundancy(geom).0 as u64 * geom.row_size as u64;
    data * (CHUNKLET_SIZE - CHUNKLET_HEADER_BYTES)
}

fn planned(geom: &ChunkletLdGeom) -> PlannedLd {
    let (data_disks, redundancy) = data_and_redundancy(geom);
    PlannedLd {
        raid: geom.raid.clone(),
        data_disks,
        redundancy,
        rows: geom.num_rows,
        usable_bytes: geom.num_rows as u64 * row_bytes(geom),
    }
}

/// A pool of empty files. They are gone when it is dropped.
struct TrialPool {
    pool: Arc<Pool>,
    _files: TrialFiles,
}

struct TrialFiles(PathBuf);

impl Drop for TrialFiles {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl TrialPool {
    fn new(cfg: &ChunkletConfig, sizes: &[u64]) -> OnyxResult<Self> {
        // Not in a file system on a disk: ext4 has no files as large as the disks can be.
        let shm = Path::new("/dev/shm");
        let parent = if shm.is_dir() { shm.to_path_buf() } else { std::env::temp_dir() };
        let dir = parent.join(format!("onyx-pool-plan-{}", LdId::new_v4()));
        std::fs::create_dir(&dir)?;
        let files = TrialFiles(dir);
        let file = |(nr, size): (usize, &u64)| {
            RawDevice::open_or_create(&files.0.join(nr.to_string()), *size)
        };
        let raws = sizes.iter().enumerate().map(file).collect::<Result<Vec<_>, _>>()?;
        let pool_config = PoolConfig {
            spare_pct: cfg.spare_pct,
            io_backend: IoBackendKind::Sync,
        };
        let pool = Pool::create(raws, pool_config)?;
        pool.set_keep_recovery_room(cfg.keep_recovery_room);
        Ok(Self { pool, _files: files })
    }

    fn make(&self, what: &str, geom: &ChunkletLdGeom) -> OnyxResult<()> {
        let spec: LdSpec = geom_to_spec(geom)?;
        let made = self.pool.create_ld(spec);
        made.map(drop).map_err(|error| refused(format!("no room for {what}: {error}")))
    }
}

/// The ids of the LDs of a new pool.
#[derive(Clone, Debug, Serialize)]
pub struct NewPool {
    pub lv3_ld_id: String,
    pub lv2_ld_id: String,
    pub meta_ld_id: String,
}

/// Make the pool. What is on the disks is lost, but one that is mounted or otherwise in use
/// is refused, before any of them is written.
pub fn create(cfg: &ChunkletConfig) -> OnyxResult<NewPool> {
    for device in &cfg.devices {
        drop(ops::open_new_disk(device, true)?);
    }
    let (_pool, lv3, lv2, meta) = init_pool(cfg)?;
    Ok(NewPool {
        lv3_ld_id: lv3.to_string(),
        lv2_ld_id: lv2.to_string(),
        meta_ld_id: meta.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunklet_pool::{open_pool, resolve_ld, LdRoleSel};
    use crate::config::ConfiguredMode;
    use crate::config_file::ConfigFile;

    const TB: u64 = 1_000_000_000_000;

    /// Empty files in place of the disks.
    fn config(dir: &Path, sizes: &[u64]) -> OnyxConfig {
        let mut config = OnyxConfig::default();
        config.chunklet.io_backend = crate::config::ChunkletIoBackend::Sync;
        for (nr, size) in sizes.iter().enumerate() {
            let path = dir.join(format!("disk{nr}"));
            RawDevice::open_or_create(&path, *size).unwrap();
            config.chunklet.devices.push(path);
        }
        config
    }

    fn plan_of(sizes: &[u64], wishes: Wishes) -> OnyxResult<Plan> {
        let dir = tempfile::tempdir().unwrap();
        plan(&config(dir.path(), sizes), Some(&wishes)).map(|(_, plan)| plan)
    }

    fn lv3(plan: &Plan) -> (&str, u8, u8) {
        (&plan.lv3.raid, plan.lv3.data_disks, plan.lv3.redundancy)
    }

    /// The pool that was laid out by hand has 7400 rows, 64 GiB and 2 TiB.
    #[test]
    fn ten_large_disks_get_what_was_chosen_by_hand() {
        let plan = plan_of(&[7_681_501_126_656; 10], Wishes::default()).unwrap();
        assert_eq!(lv3(&plan), ("raid6", 6, 2));
        assert!((7200..7500).contains(&plan.lv3.rows), "{plan:?}");
        assert_eq!(plan.lv2.usable_bytes.div_ceil(GIB), 64);
        assert!((1900..2200).contains(&(plan.meta.usable_bytes / GIB)), "{plan:?}");
        assert!(plan.lv3_most_bytes > plan.lv3.usable_bytes);
        assert!(!plan.needs_new_disk);
    }

    #[test]
    fn a_failed_disk_can_be_rebuilt_onto_the_others_if_there_are_enough() {
        let expected = [
            (2, ("raid10", 1, 1)),
            (3, ("raid10", 1, 1)),
            (4, ("raid5", 2, 1)),
            (5, ("raid6", 2, 2)),
            (8, ("raid6", 5, 2)),
            (24, ("raid6", 6, 2)),
        ];
        for (disks, layout) in expected {
            let plan = plan_of(&vec![TB; disks], Wishes::default()).unwrap();
            assert_eq!(lv3(&plan), layout, "{disks} disks");
            assert_eq!(plan.needs_new_disk, disks == 2, "{disks} disks");
            assert!(plan.free_bytes >= TB || disks == 2, "{disks} disks: {plan:?}");
        }
        let wide = Wishes { data_disks: Some(6), ..Default::default() };
        let plan = plan_of(&[TB; 8], wide).unwrap();
        assert_eq!(lv3(&plan), ("raid6", 6, 2));
        assert!(plan.needs_new_disk);
    }

    #[test]
    fn wishes_are_kept_or_refused() {
        let wishes = Wishes {
            raid: Some("RAID5".into()),
            data_disks: Some(3),
            lv3_gib: Some(300),
            lv2_gib: Some(5),
            meta_gib: Some(50),
        };
        let plan = plan_of(&[TB; 6], wishes.clone()).unwrap();
        assert_eq!(lv3(&plan), ("raid5", 3, 1));
        let gib = [&plan.lv3, &plan.lv2, &plan.meta].map(|ld| ld.usable_bytes.div_ceil(GIB));
        assert_eq!(gib, [300, 6, 50]);

        let refused = |sizes: &[u64], wishes: Wishes| plan_of(sizes, wishes).unwrap_err().to_string();
        let too_large = Wishes { lv3_gib: Some(10_000), ..wishes.clone() };
        assert!(refused(&[TB; 6], too_large).contains("GiB is the most"));
        let most = plan.lv3_most_bytes.div_ceil(GIB);
        let largest = |gib| plan_of(&[TB; 6], Wishes { lv3_gib: Some(gib), ..wishes.clone() });
        assert_eq!(largest(most).unwrap().lv3.usable_bytes, plan.lv3_most_bytes);
        assert!(largest(most + 1).is_err());
        let too_wide = Wishes { data_disks: Some(6), ..wishes.clone() };
        assert!(refused(&[TB; 6], too_wide).contains("7 disks or more"));
        let no_meta = Wishes { meta_gib: Some(1), ..wishes.clone() };
        assert!(refused(&[TB; 6], no_meta).contains("too little for the metadata"));
        let no_raid = Wishes { raid: Some("raid7".into()), ..wishes };
        assert!(refused(&[TB; 6], no_raid).contains("raid7"));
        assert!(refused(&[TB], Wishes::default()).contains("2 disks or more"));
        assert!(refused(&[8 * GIB; 3], Wishes { meta_gib: Some(100), ..Default::default() })
            .contains("no room for the metadata"));
    }

    #[test]
    fn a_new_pool_is_written_into_the_configuration() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            "# mine\n[meta]\nbackend = \"file\" # was\npath = \"/meta\"\n\n[storage]\n\
             data_device = \"/dev/md0\"\nblock_size = 4096\n\n[buffer]\n# keep this\nshards = 2\n\n\
             [chunklet]\nenabled = false\n# old\nlv3_ld_id = \"x\"\nio_backend = \"sync\"\n",
        )
        .unwrap();
        let mut file = ConfigFile::open(&path).unwrap();
        assert!(!file.is_new());
        let mut config_of_pool = file.settings().unwrap();
        config_of_pool.chunklet.devices = config(dir.path(), &[40 * GIB; 5]).chunklet.devices;
        let (cfg, plan) = plan(&config_of_pool, Some(&Wishes::default())).unwrap();
        file.check_writable().unwrap();
        let pool = create(&cfg).unwrap();
        file.set_pool(&cfg, &pool, true);
        file.save().unwrap();

        let text = std::fs::read_to_string(&path).unwrap();
        for kept in ["# mine\n", "# keep this\nshards = 2", "# old\n", "path = \"/meta\""] {
            assert!(text.contains(kept), "{kept:?} in {text}");
        }
        assert!(!text.contains("md0"), "{text}");
        let saved = OnyxConfig::load(&path).unwrap();
        assert_eq!(saved.detect_mode(), ConfiguredMode::Active);
        assert_eq!(saved.meta.backend, crate::config::MetaBackendKind::Chunklet);
        assert_eq!(saved.chunklet.devices, cfg.devices);
        assert!(saved.storage.raid_full_stripe_writes);
        // Two stripes of two blocks.
        assert_eq!(saved.flush.coalesce_max_lbas, 4);
        assert_eq!(saved.flush.coalesce_max_raw_bytes, 16 << 10);

        let opened = open_pool(&saved.chunklet).unwrap();
        for (role, planned) in
            [(LdRoleSel::Lv3, &plan.lv3), (LdRoleSel::Lv2, &plan.lv2), (LdRoleSel::Meta, &plan.meta)]
        {
            let ld = resolve_ld(&opened, &saved.chunklet, role).unwrap();
            assert_eq!(ld.capacity_bytes(), planned.usable_bytes, "{role:?}");
        }
        let left: Vec<_> = std::fs::read_dir(dir.path()).unwrap().flatten().collect();
        assert_eq!(left.len(), 6, "{left:?}");
    }

    #[test]
    fn without_a_configuration_the_recommended_one_is_used() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("etc/onyx/config.toml");
        let mut file = ConfigFile::open(&path).unwrap();
        assert!(file.is_new());
        file.set_socket(Path::new("/run/x.sock"));
        let mut settings = file.settings().unwrap();
        assert!(settings.chunklet.devices.is_empty() && settings.chunklet.lv3_ld_id.is_none());
        settings.chunklet.io_backend = crate::config::ChunkletIoBackend::Sync;
        settings.chunklet.devices = config(dir.path(), &[100 * GIB; 4]).chunklet.devices;
        let (cfg, _) = plan(&settings, Some(&Wishes::default())).unwrap();
        let pool = create(&cfg).unwrap();
        file.set_pool(&cfg, &pool, true);
        file.save().unwrap();
        let saved = OnyxConfig::load(&path).unwrap();
        assert_eq!(saved.service.socket_path, Path::new("/run/x.sock"));
        assert_eq!(saved.detect_mode(), ConfiguredMode::Active);
        assert_eq!(saved.chunklet.lv3_ld_id, Some(pool.lv3_ld_id));
    }
}
