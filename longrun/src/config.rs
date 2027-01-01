//! The settings, from a TOML file.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::Deserialize;

use crate::content::Mix;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Events, failures, what the snapshots should have in them. Outlives a restart of the machine.
    pub run_dir: PathBuf,
    /// What the volumes should have in them. In memory.
    pub model_dir: PathBuf,
    /// Where the file systems are mounted. Each run on a machine needs one of its own.
    #[serde(default = "mount_dir")]
    pub mount_dir: PathBuf,
    pub seed: u64,
    pub hours: f64,
    #[serde(default = "eight")]
    pub tz_hours: i64,
    pub engine: EngineConfig,
    #[serde(default)]
    pub every: Every,
    #[serde(default)]
    pub at_hours: AtHours,
    #[serde(default)]
    pub limits: Limits,
    #[serde(default)]
    pub disks: Disks,
    pub volume: Vec<VolumeConfig>,
    #[serde(default)]
    pub files: Vec<FilesConfig>,
    /// Tests that run next to it, again and again: `{seed}` is another number each time.
    #[serde(default)]
    pub side_test: Vec<SideTest>,
}

fn mount_dir() -> PathBuf {
    "/run/onyx-longrun".into()
}

fn eight() -> i64 {
    8
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    pub program: PathBuf,
    pub config: PathBuf,
    /// Of systemd. It starts the engine again when that is killed.
    pub unit: String,
    #[serde(default = "start_minutes")]
    pub start_minutes: u64,
}

fn start_minutes() -> u64 {
    30
}

/// Mean minutes between two of each kind. 0: never.
#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Every {
    pub kill: f64,
    pub stop: f64,
    pub snapshot: f64,
    pub restore: f64,
    pub temporary_volume: f64,
    pub damage: f64,
    pub metadata_damage: f64,
    pub file_snapshot: f64,
    pub switch: f64,
    pub weather: f64,
    pub others_check: f64,
    pub idle: f64,
}

impl Default for Every {
    fn default() -> Self {
        Self {
            kill: 90.0,
            stop: 480.0,
            snapshot: 25.0,
            restore: 300.0,
            temporary_volume: 40.0,
            damage: 10.0,
            metadata_damage: 60.0,
            file_snapshot: 120.0,
            switch: 45.0,
            weather: 20.0,
            others_check: 720.0,
            idle: 700.0,
        }
    }
}

/// What takes long, at these hours after the begin.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AtHours {
    /// A clean stop, and an audit of the metadata.
    pub audit: Vec<f64>,
    /// A disk goes, and comes back.
    pub disk_removal: Vec<f64>,
    /// LV3 is filled to the end.
    pub full: Vec<f64>,
}

/// How a disk is taken away and brought back, if it is not a PCI device: `{serial}`.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Disks {
    pub remove: Vec<String>,
    pub bring_back: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    /// Snapshots of a volume that are kept.
    pub snapshots: usize,
    /// Snapshots go when less than this is free in LV3.
    pub least_free_gib: u64,
    /// A TRIM that returned this long before a crash stays.
    pub trim_settles_secs: u64,
    /// What was trimmed reads as zeros at once. Otherwise it may also be what was there.
    pub strict_trims: bool,
    /// An IO that takes longer is reported.
    pub stall_secs: u64,
    /// The test stops after that many failures.
    pub failures: usize,
    pub temporary_gib: u64,
    /// A clone is written to for that long at most.
    pub clone_secs: u64,
    /// An audit also reads every page of the metadata that is in use.
    pub audits_pages: bool,
    /// Reads by which all data is looked at again and again, of each volume.
    pub sweep_mib_s: u64,
    /// Of the volumes that are not of this test: that much of each is compared.
    pub others_samples: usize,
    /// Data next to that of the test is damaged on the disks too. It can belong to any volume, and
    /// is repaired when that is read, or by the scrub.
    pub damages_neighbours: bool,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            snapshots: 3,
            least_free_gib: 1500,
            trim_settles_secs: 180,
            strict_trims: true,
            stall_secs: 75,
            failures: 10,
            temporary_gib: 64,
            clone_secs: 600,
            audits_pages: true,
            sweep_mib_s: 100,
            others_samples: 2000,
            damages_neighbours: false,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeConfig {
    pub name: String,
    pub size_gib: f64,
    #[serde(default = "lz4")]
    pub compression: String,
    #[serde(default = "four_k")]
    pub block: u32,
    /// Only this much of it is used, in pieces of 16 MiB all over it.
    #[serde(default)]
    pub used_gib: Option<f64>,
    #[serde(default)]
    pub mix: Mix,
    #[serde(flatten)]
    pub load: Load,
}

fn lz4() -> String {
    "lz4".into()
}

fn four_k() -> u32 {
    4096
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Pattern {
    /// Most of it goes to a small part, that moves slowly.
    Hot,
    Even,
    /// One after the other, from as many places as there are threads.
    Streams,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Load {
    pub threads: usize,
    /// Reads and writes together.
    pub mib_s: u64,
    pub read_pct: u32,
    #[serde(default)]
    pub trim_pct: u32,
    /// Weight and size in KiB.
    pub sizes: Vec<(u32, f64)>,
    pub pattern: Pattern,
    /// Of the writes: with FUA, or with a flush after it.
    #[serde(default)]
    pub sync_pct: u32,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FilesConfig {
    pub name: String,
    pub size_gib: f64,
    /// `xfs` or `ext4`.
    pub kind: String,
    pub threads: usize,
    pub mib_s: u64,
    #[serde(default = "lz4")]
    pub compression: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SideTest {
    pub name: String,
    pub command: Vec<String>,
    #[serde(default)]
    pub env: std::collections::BTreeMap<String, String>,
    /// How many of them at once.
    #[serde(default = "one")]
    pub at_once: usize,
}

fn one() -> usize {
    1
}

impl Config {
    pub fn read(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("{}", path.display()))?;
        let config: Self = toml::from_str(&text).with_context(|| format!("{}", path.display()))?;
        for volume in &config.volume {
            let least = u64::from(volume.block);
            let bad = |kib: f64| kib * 1024.0 % least as f64 != 0.0 || kib <= 0.0 || kib > 4096.0;
            anyhow::ensure!(least == 512 || least == 4096, "{}: block", volume.name);
            anyhow::ensure!(volume.name.starts_with(PREFIX), "names begin with {PREFIX}");
            anyhow::ensure!(!volume.load.sizes.iter().any(|(_, kib)| bad(*kib)), "{}: sizes", volume.name);
            anyhow::ensure!(volume.load.threads > 0, "{}: threads", volume.name);
        }
        let fine = |files: &FilesConfig| files.name.starts_with(PREFIX);
        anyhow::ensure!(config.files.iter().all(fine), "names begin with {PREFIX}");
        Ok(config)
    }

    /// Everything that the test calls is there.
    pub fn check_programs(&self) -> Result<()> {
        anyhow::ensure!(self.engine.program.is_file(), "there is no {}", self.engine.program.display());
        for test in &self.side_test {
            let is_there = test.command.first().is_some_and(|program| Path::new(program).is_file());
            anyhow::ensure!(is_there, "side test {}: there is no program {:?}", test.name, test.command.first());
        }
        Ok(())
    }
}

/// Of the names of all volumes that this test makes, and the only ones that it removes.
pub const PREFIX: &str = "lr-";
