//! Editing the configuration file: the settings that belong to a new pool, and those that
//! somebody changed.

use std::path::{Path, PathBuf};

use toml_edit::{DocumentMut, Item, Table, TableLike, Value};

use crate::config::{ChunkletConfig, ChunkletLdGeom, OnyxConfig};
use crate::error::{OnyxError, OnyxResult};
use crate::pool_setup::NewPool;
use crate::types::BLOCK_SIZE;

/// A configuration file that is edited: what is not changed stays as it is, with its comments.
pub struct ConfigFile {
    path: PathBuf,
    text: DocumentMut,
    is_new: bool,
}

/// The settings that this machine's pool was tuned with. They are for [`TUNED_FOR_GIB`] of
/// memory.
const TUNED: &str = include_str!("../config/nvme-chunklet.toml");
const TUNED_FOR_GIB: u64 = 250;

/// The settings that take memory in proportion, and the least that makes sense.
const TAKE_MEMORY: [(&str, &str, i64); 9] = [
    ("meta", "block_cache_mb", 256),
    ("meta", "memtable_budget_mb", 256),
    ("meta", "index_pin_mb", 64),
    ("meta", "l2p_buffer_soft_entries", 1_000_000),
    ("meta", "rc_segment_overlay_max_entries", 4_000_000),
    ("meta", "flush_dirty_pages_threshold", 100_000),
    ("meta", "dedup_cuckoo_buckets", 1_000_000),
    ("buffer", "max_memory_mb", 512),
    ("dedup", "candidate_per_shard_capacity", 65_536),
];

impl ConfigFile {
    /// The file at `path`, or the recommended settings if there is none.
    pub fn open(path: &Path) -> OnyxResult<Self> {
        let (text, is_new) = match std::fs::read_to_string(path) {
            Ok(text) => (parse(&text)?, false),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                (recommended(memory_gib())?, true)
            }
            Err(error) => return Err(config_error(path, error)),
        };
        let path = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        Ok(Self { path, text, is_new })
    }

    pub fn is_new(&self) -> bool {
        self.is_new
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Where the engine listens for commands.
    pub fn set_socket(&mut self, socket: &Path) {
        self.section("service")["socket_path"] = text(socket);
    }

    pub fn settings(&self) -> OnyxResult<OnyxConfig> {
        let config: OnyxConfig = toml::from_str(&self.text.to_string())
            .map_err(|error| OnyxError::Config(format!("{}: {error}", self.path.display())))?;
        config.validate()?;
        Ok(config)
    }

    /// Set what belongs to the pool: its disks and LDs, and that the metadata is in it. With
    /// `fit_writes` also how the flusher cuts the data, so that it fills whole stripes.
    pub fn set_pool(&mut self, cfg: &ChunkletConfig, pool: &NewPool, fit_writes: bool) {
        let mut devices = toml_edit::Array::new();
        for device in &cfg.devices {
            devices.push_formatted(Value::from(device.display().to_string()).decorated("\n    ", ""));
        }
        devices.set_trailing("\n");
        devices.set_trailing_comma(true);

        let chunklet = self.section("chunklet");
        chunklet["enabled"] = toml_edit::value(true);
        chunklet["devices"] = toml_edit::value(devices);
        chunklet["lv3"] = geometry(&cfg.lv3);
        chunklet["lv2"] = geometry(&cfg.lv2);
        chunklet["meta"] = geometry(&cfg.meta);
        chunklet["lv3_ld_id"] = toml_edit::value(&pool.lv3_ld_id);
        chunklet["lv2_ld_id"] = toml_edit::value(&pool.lv2_ld_id);
        chunklet["meta_ld_id"] = toml_edit::value(&pool.meta_ld_id);

        let meta = self.section("meta");
        meta["backend"] = toml_edit::value("chunklet");
        if !meta.contains_key("path") {
            meta["path"] = toml_edit::value("chunklet");
        }
        // They are what the engine used before, and it would not start without them.
        self.section("storage").remove("data_device");
        self.section("buffer").remove("device");

        if fit_writes {
            let stripes = cfg.lv3.raid != "raid10";
            self.section("storage")["raid_full_stripe_writes"] = toml_edit::value(stripes);
            let blocks = if stripes { blocks_per_unit(cfg.lv3.set_size) } else { 8 };
            let flush = self.section("flush");
            flush["coalesce_max_lbas"] = toml_edit::value(blocks);
            flush["coalesce_max_raw_bytes"] = toml_edit::value(blocks * BLOCK_SIZE as i64);
        }
    }

    /// Whether the file can be written, to be asked before the disks are erased.
    pub fn check_writable(&self) -> OnyxResult<()> {
        self.write_next_to(|_| Ok(())).map(drop)
    }

    /// Take over `changes`, a JSON object of sections: a value replaces the one that is there,
    /// `null` removes it, and what is not mentioned stays. Returns what is different now.
    pub fn change(&mut self, changes: &serde_json::Value) -> OnyxResult<Vec<String>> {
        let changes = changes.as_object().ok_or_else(|| {
            OnyxError::Config("the settings are not a JSON object of sections".into())
        })?;
        let mut changed = Vec::new();
        change_table(self.text.as_table_mut(), changes, "", &mut changed)?;
        Ok(changed)
    }

    /// Replace the file in one step, if the engine accepts the settings.
    pub fn save(&self) -> OnyxResult<()> {
        self.settings()?;
        let new = self.write_next_to(|file| std::io::Write::write_all(file, self.text.to_string().as_bytes()))?;
        std::fs::rename(&new.0, &self.path).map_err(|error| config_error(&self.path, error))?;
        if let Some(dir) = self.path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
            let _ = std::fs::File::open(dir).and_then(|dir| dir.sync_all());
        }
        Ok(())
    }

    fn write_next_to(
        &self,
        write: impl FnOnce(&mut std::fs::File) -> std::io::Result<()>,
    ) -> OnyxResult<TemporaryFile> {
        let mut name = self.path.as_os_str().to_owned();
        name.push(".new");
        let new = TemporaryFile(name.into());
        let written = || {
            if let Some(dir) = self.path.parent() {
                std::fs::create_dir_all(dir)?;
            }
            let mut file = std::fs::File::create(&new.0)?;
            if let Ok(old) = std::fs::metadata(&self.path) {
                file.set_permissions(old.permissions())?;
            }
            write(&mut file)?;
            file.sync_all()
        };
        written().map_err(|error| config_error(&new.0, error))?;
        Ok(new)
    }

    fn section(&mut self, name: &str) -> &mut Table {
        let section = self.text.entry(name).or_insert_with(|| Item::Table(Table::new()));
        if !section.is_table() {
            // `name = { .. }`: nothing says so in this project, but it is valid.
            let table = std::mem::take(section).into_table().unwrap_or_default();
            *section = Item::Table(table);
        }
        section.as_table_mut().expect("made one above")
    }
}

/// Removed when it is dropped, unless it was renamed.
struct TemporaryFile(PathBuf);

impl Drop for TemporaryFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn parse(text: &str) -> OnyxResult<DocumentMut> {
    text.parse().map_err(|error| OnyxError::Config(format!("failed to parse config: {error}")))
}

fn change_table(
    table: &mut dyn TableLike,
    changes: &serde_json::Map<String, serde_json::Value>,
    prefix: &str,
    changed: &mut Vec<String>,
) -> OnyxResult<()> {
    for (key, new) in changes {
        let name = if prefix.is_empty() { key.clone() } else { format!("{prefix}.{key}") };
        if new.is_null() {
            if table.remove(key).is_some() {
                changed.push(name);
            }
        } else if let Some(new) = new.as_object() {
            let inner = table.entry(key).or_insert_with(toml_edit::table);
            let inner = inner
                .as_table_like_mut()
                .ok_or_else(|| OnyxError::Config(format!("{name} is not a section")))?;
            change_table(inner, new, &name, changed)?;
        } else if prefix.is_empty() {
            return Err(OnyxError::Config(format!("{name}: a section is needed")));
        } else {
            let mut value = value_of(new, &name)?;
            let entry = table.entry(key).or_insert(Item::None);
            if let Some(old) = entry.as_value() {
                if same(old, &value) {
                    continue;
                }
                // The comment behind it.
                *value.decor_mut() = old.decor().clone();
            }
            *entry = Item::Value(value);
            changed.push(name);
        }
    }
    Ok(())
}

fn value_of(json: &serde_json::Value, name: &str) -> OnyxResult<Value> {
    Ok(match json {
        serde_json::Value::Bool(value) => (*value).into(),
        serde_json::Value::String(value) => value.as_str().into(),
        serde_json::Value::Number(value) => match value.as_i64() {
            Some(value) => value.into(),
            None => value.as_f64().unwrap_or_default().into(),
        },
        serde_json::Value::Array(values) => {
            let values = values.iter().map(|value| value_of(value, name));
            Value::Array(values.collect::<OnyxResult<toml_edit::Array>>()?)
        }
        _ => return Err(OnyxError::Config(format!("{name}: not a value for a setting"))),
    })
}

/// 5 and 5.0 are the same setting.
fn same(old: &Value, new: &Value) -> bool {
    let number = |value: &Value| value.as_float().or(value.as_integer().map(|value| value as f64));
    match (old, new) {
        (Value::Array(old), Value::Array(new)) => {
            old.len() == new.len() && old.iter().zip(new).all(|(old, new)| same(old, new))
        }
        (Value::String(old), Value::String(new)) => old.value() == new.value(),
        (Value::Boolean(old), Value::Boolean(new)) => old.value() == new.value(),
        _ => number(old).is_some() && number(old) == number(new),
    }
}

fn config_error(path: &Path, error: std::io::Error) -> OnyxError {
    OnyxError::Config(format!("{}: {error}", path.display()))
}

fn text(path: &Path) -> Item {
    toml_edit::value(path.display().to_string())
}

fn geometry(geom: &ChunkletLdGeom) -> Item {
    let mut table = toml_edit::InlineTable::new();
    table.insert("raid", geom.raid.as_str().into());
    table.insert("set_size", (geom.set_size as i64).into());
    table.insert("row_size", (geom.row_size as i64).into());
    table.insert("num_rows", (geom.num_rows as i64).into());
    table.insert("strip_kib", (geom.strip_kib as i64).into());
    toml_edit::value(table)
}

/// How many blocks of a volume are compressed as one: whole stripes, and 16 KiB or more,
/// which compress better than less.
fn blocks_per_unit(data_disks: u8) -> i64 {
    let stripe = data_disks as u32;
    (stripe * 4u32.div_ceil(stripe)) as i64
}

/// The tuned settings without what they say about the pool of that machine, and scaled to
/// the memory of this one.
fn recommended(memory_gib: u64) -> OnyxResult<DocumentMut> {
    let mut settings: toml::Table = toml::from_str(TUNED)
        .map_err(|error| OnyxError::Config(format!("recommended settings: {error}")))?;
    let section = |settings: &mut toml::Table, name: &str| match settings.remove(name) {
        Some(toml::Value::Table(table)) => table,
        _ => toml::Table::new(),
    };
    let mut chunklet = section(&mut settings, "chunklet");
    for key in ["devices", "lv3", "lv2", "meta", "lv3_ld_id", "lv2_ld_id", "meta_ld_id"] {
        chunklet.remove(key);
    }
    settings.insert("chunklet".into(), chunklet.into());
    for (name, key, least) in TAKE_MEMORY {
        let mut table = section(&mut settings, name);
        if let Some(value) = table.get_mut(key) {
            let tuned = value.as_integer().unwrap_or(least);
            let scaled = tuned * memory_gib.min(TUNED_FOR_GIB) as i64 / TUNED_FOR_GIB as i64;
            *value = scaled.max(least).into();
        }
        settings.insert(name.into(), table.into());
    }
    let mut meta = section(&mut settings, "meta");
    meta.insert("path".into(), "chunklet".into());
    settings.insert("meta".into(), meta.into());
    let mut service = section(&mut settings, "service");
    service.remove("socket_path");
    settings.insert("service".into(), service.into());
    parse(&format!(
        "# Written by `onyx-storage chunklet-init`: the settings of config/nvme-chunklet.toml, where\n\
         # they are explained, for {memory_gib} GiB of memory.\n\n{settings}"
    ))
}

/// Of this machine. A machine with 256 GiB has some 250.
fn memory_gib() -> u64 {
    let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let total = meminfo.lines().find_map(|line| line.strip_prefix("MemTotal:"));
    let kib = total.and_then(|total| total.split_whitespace().next()?.parse::<u64>().ok());
    kib.map_or(8, |kib| (kib >> 20).max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    const OLD: &str = "# mine\n[meta]\npath = \"/meta\" # where\nblock_cache_mb = 64\n\n[flush]\n\
        # why\ncompress_workers = 2 # two\n\n[chunklet]\nspare_pct = 5\n\
        devices = [\n    \"/dev/a\", # left\n    \"/dev/b\",\n]\n\
        lv3 = { raid = \"raid6\", set_size = 6 } # shape\n";

    fn changed(changes: serde_json::Value) -> OnyxResult<(Vec<String>, String)> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, OLD).unwrap();
        let mut file = ConfigFile::open(&path)?;
        let changed = file.change(&changes)?;
        file.save()?;
        Ok((changed, std::fs::read_to_string(&path).unwrap()))
    }

    #[test]
    fn only_what_is_changed_changes() {
        let (names, text) = changed(serde_json::json!({
            "meta": { "path": "/meta", "block_cache_mb": 128 },
            "flush": { "compress_workers": 4 },
            "gc": { "enabled": false },
            "chunklet": {
                "spare_pct": 5.0,
                "devices": ["/dev/a", "/dev/b"],
                "lv3": { "set_size": 4, "row_size": 1 },
            },
        }))
        .unwrap();
        let mut sorted = names.clone();
        sorted.sort();
        let expected = [
            "chunklet.lv3.row_size",
            "chunklet.lv3.set_size",
            "flush.compress_workers",
            "gc.enabled",
            "meta.block_cache_mb",
        ];
        assert_eq!(sorted, expected);
        for part in [
            "# mine\n[meta]\npath = \"/meta\" # where\nblock_cache_mb = 128\n",
            "# why\ncompress_workers = 4 # two\n",
            "spare_pct = 5\n",
            "\"/dev/a\", # left\n",
            "} # shape\n",
            "[gc]\nenabled = false\n",
        ] {
            assert!(text.contains(part), "{part:?} in {text}");
        }
    }

    /// Whoever shows the settings can also set them.
    #[test]
    fn settings_that_are_written_out_can_be_read_again() {
        for text in [OLD, include_str!("../config/default.toml"), include_str!("../config/nvme-chunklet.toml")] {
            let settings: OnyxConfig = toml::from_str(text).unwrap();
            let written = serde_json::to_value(&settings).unwrap();
            let again: OnyxConfig = serde_json::from_value(written.clone()).unwrap();
            assert_eq!(serde_json::to_value(&again).unwrap(), written);
        }
    }

    #[test]
    fn null_removes_a_setting() {
        let (names, text) =
            changed(serde_json::json!({ "meta": { "block_cache_mb": null, "backend": null } })).unwrap();
        assert_eq!(names, ["meta.block_cache_mb"]);
        assert!(!text.contains("block_cache_mb"), "{text}");
        assert_eq!(changed(serde_json::json!({})).unwrap(), (vec![], OLD.to_string()));
    }

    #[test]
    fn what_the_engine_would_not_start_with_is_not_saved() {
        for bad in [
            serde_json::json!({ "flush": { "compress_workers": "many" } }),
            serde_json::json!({ "flush": { "coalesce_max_lbas": 4096, "coalesce_max_raw_bytes": 16777216 } }),
            serde_json::json!({ "flush": 5 }),
            serde_json::json!({ "meta": { "path": { "a": 1 } } }),
            serde_json::json!([1]),
        ] {
            assert!(changed(bad.clone()).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_recommended_settings_fit_the_memory() {
        let settings = |gib| -> OnyxConfig {
            toml::from_str(&recommended(gib).unwrap().to_string()).unwrap()
        };
        let (tuned, large, small) = (toml::from_str::<OnyxConfig>(TUNED).unwrap(), settings(1000), settings(25));
        assert_eq!(large.meta.block_cache_mb, tuned.meta.block_cache_mb);
        assert_eq!(small.meta.block_cache_mb, tuned.meta.block_cache_mb / 10);
        assert_eq!(small.meta.dedup_cuckoo_buckets, tuned.meta.dedup_cuckoo_buckets / 10);
        assert_eq!(small.buffer.shards, tuned.buffer.shards);
        assert_eq!(settings(1).buffer.max_memory_mb, 512);
        // Every one of them is there: none was renamed since.
        let keys: toml::Table = toml::from_str(TUNED).unwrap();
        for (section, key, _) in TAKE_MEMORY {
            assert!(keys[section].get(key).is_some(), "{section}.{key}");
        }
    }

    #[test]
    fn writes_are_cut_to_whole_stripes() {
        let blocks: Vec<i64> = [2, 3, 4, 5, 6, 8, 10].map(blocks_per_unit).into();
        assert_eq!(blocks, [4, 6, 4, 5, 6, 8, 10]);
    }
}
