//! What all parts share: the engine, the volumes, what happened so far.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Mutex, RwLock};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::engine::{Done, Engine, Failed};
use crate::model::PER_EPOCH;
use crate::util::{clock, now, unix_secs};
use crate::vol::Vol;

/// Why the engine went away.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Why {
    Killed,
    Stopped,
    /// By itself.
    Died,
}

/// Something with a volume of the engine that has its own way to live through its end.
pub trait Client: Send + Sync {
    /// Stop, the devices are gone. Returns when nothing is open any more.
    fn went_down(&self);
    /// Look at what is there now, and go on.
    fn came_back(&self, ctl: &Ctl, why: Why);
}

macro_rules! counts {
    ($($name:ident),* $(,)?) => {
        #[derive(Default)]
        pub struct Counts { $(pub $name: AtomicU64),* }

        #[derive(Clone, Debug, Default, Serialize, Deserialize)]
        #[serde(default)]
        pub struct Sums { $(pub $name: u64),* }

        impl Counts {
            pub fn sums(&self) -> Sums {
                Sums { $($name: self.$name.load(Relaxed)),* }
            }
            pub fn set(&self, sums: &Sums) {
                $(self.$name.store(sums.$name, Relaxed);)*
            }
        }
    };
}

counts!(
    written, read, trimmed, writes, reads, trims, checked, no_space,
    kills, kills_in_start, stops, deaths, start_ms_sum, start_ms_max,
    unsettled, came_new, stayed_old, trims_undone, last_writes,
    snapshots, clones, clones_written, restores, snapshots_deleted, snapshot_checked, kills_in_snapshot,
    temporaries, sweeps, damages, damages_repaired, damages_left, damages_scrubbed, metadata_damages,
    disk_removals, fills, audits, switches, others_checks,
    file_ops, file_checks, file_system_checks, side_tests, side_test_failures,
    slowest_write_us, slowest_read_us, slow_ios, warnings,
);

pub fn add(count: &AtomicU64, n: u64) {
    count.fetch_add(n, Relaxed);
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Failure {
    pub id: usize,
    pub unix: u64,
    pub kind: String,
    pub text: String,
    /// Of the same volume, after this one.
    pub more: u64,
}

#[derive(Clone, Debug)]
pub struct IoError {
    pub at: u64,
    pub epoch: u64,
    pub volume: String,
    pub what: &'static str,
    pub errno: i32,
}

/// Written to `state.json` all the time, for `status` and for the next start of this program.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct State {
    pub started: u64,
    pub ends: u64,
    pub updated: u64,
    /// `running`, `finishing`, `finished`, `halted`.
    pub phase: String,
    pub epochs: u32,
    pub sums: Sums,
    pub failures: Vec<Failure>,
    /// Volumes and snapshots (`volume@name`) with a failure, and which. Nobody touches them any
    /// more, so that they can be looked at, and the test goes on with the others.
    pub aside: BTreeMap<String, usize>,
    pub doing: BTreeMap<String, String>,
    pub recent: Vec<String>,
    pub volumes: Vec<SavedVolume>,
    pub snapshots: Vec<crate::snaps::Snapshot>,
    pub engine: BTreeMap<String, String>,
    pub first_free_gib: f64,
    pub last_kill: u64,
    /// Pages of the metadata that nobody has and that are not free, at the last audit.
    pub orphans: Option<u64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct SavedVolume {
    pub name: String,
    pub uuid: String,
    pub base: u32,
    /// The first run of it wrote something.
    pub is_set_up: bool,
    pub sweeps: u64,
}

pub struct Ctl {
    pub config: Config,
    pub engine: Engine,
    pub counts: Counts,
    pub stop: AtomicBool,
    pub vols: RwLock<Vec<Arc<Vol>>>,
    pub clients: RwLock<Vec<Arc<dyn Client>>>,
    pub io_errors: Mutex<Vec<IoError>>,
    /// When the engine went away last.
    pub last_down: AtomicU64,
    /// Somebody wants it killed at that time, and why.
    pub kill_at: Mutex<Option<(u64, String)>>,
    /// In percent of what the volumes are set to.
    pub weather: AtomicU32,
    /// LV3 may be full now.
    pub may_be_full: AtomicUsize,
    /// In seconds, when that was over.
    pub was_full: AtomicU64,
    /// Stripes of LV3 that were damaged, by where one of the strips is. Each once: what is left
    /// there until the scrub comes and a disk that goes must not be too much together.
    pub damaged: Mutex<BTreeSet<(PathBuf, u64)>>,
    /// What of it the engine has not been seen to repair.
    pub left: Mutex<Vec<crate::tasks::Left>>,
    /// Held while something is damaged on the disks, and while one of them is gone.
    pub damaging: Mutex<()>,
    /// Alarms that are no surprise now, until the time.
    pub expected: Mutex<BTreeMap<String, u64>>,
    pub state: Mutex<State>,
    /// When a slow read or write was reported.
    last_slow: AtomicU64,
    /// How many there are in the state, to ask without its lock.
    aside: AtomicUsize,
    events: Mutex<File>,
}

impl Ctl {
    pub fn new(config: Config) -> Result<Self> {
        fs::create_dir_all(config.run_dir.join("failures"))?;
        fs::create_dir_all(config.run_dir.join("snapshots"))?;
        fs::create_dir_all(&config.model_dir)?;
        let path = config.run_dir.join("state.json");
        let state: State = match fs::read(&path) {
            Ok(text) => serde_json::from_slice(&text).with_context(|| format!("{}", path.display()))?,
            Err(_) => State::default(),
        };
        let events = OpenOptions::new().create(true).append(true).open(config.run_dir.join("events.log"))?;
        let engine = Engine::new(config.engine.clone())?;
        let counts = Counts::default();
        counts.set(&state.sums);
        now();
        Ok(Self {
            config,
            engine,
            counts,
            stop: AtomicBool::new(false),
            vols: RwLock::default(),
            clients: RwLock::default(),
            io_errors: Mutex::default(),
            last_down: AtomicU64::new(0),
            kill_at: Mutex::default(),
            weather: AtomicU32::new(100),
            may_be_full: AtomicUsize::new(0),
            was_full: AtomicU64::new(0),
            damaged: Mutex::default(),
            left: Mutex::default(),
            damaging: Mutex::default(),
            expected: Mutex::default(),
            last_slow: AtomicU64::new(0),
            aside: AtomicUsize::new(state.aside.len()),
            state: Mutex::new(state),
            events: Mutex::new(events),
        })
    }

    pub fn is_stopping(&self) -> bool {
        self.stop.load(Acquire)
    }

    /// Without space for its journal a file system gives up. Somebody who finds out later has to
    /// know why.
    pub fn was_full_lately(&self) -> bool {
        self.may_be_full.load(Acquire) > 0 || unix_secs() < self.was_full.load(Acquire) + 3600
    }

    /// False if the test ends before.
    pub fn sleep(&self, secs: f64) -> bool {
        let until = now() + (secs * 1e9) as u64;
        while now() < until {
            if self.is_stopping() {
                return false;
            }
            crate::util::sleep_ms(((until - now().min(until)) / 1_000_000).min(200));
        }
        !self.is_stopping()
    }

    fn line(&self, text: &str) {
        let line = format!("{} {text}", clock(unix_secs(), self.config.tz_hours));
        println!("{line}");
        let _ = writeln!(self.events.lock().unwrap(), "{line}");
        let mut state = self.state.lock().unwrap();
        state.recent.push(line);
        let n = state.recent.len().saturating_sub(40);
        state.recent.drain(..n);
    }

    pub fn event(&self, text: impl AsRef<str>) {
        self.line(text.as_ref());
    }

    /// Not what was expected, and no wrong data.
    pub fn warn(&self, text: impl AsRef<str>) {
        add(&self.counts.warnings, 1);
        self.line(&format!("[注意] {}", text.as_ref()));
    }

    pub fn is_aside(&self, name: &str) -> bool {
        self.aside.load(Acquire) > 0 && self.state.lock().unwrap().aside.contains_key(name)
    }

    /// It has to do with the failure of `other`.
    pub fn set_aside_with(&self, name: &str, other: &str) {
        let mut state = self.state.lock().unwrap();
        if let Some(id) = state.aside.get(other).copied() {
            state.aside.entry(name.into()).or_insert(id);
            self.aside.store(state.aside.len(), Release);
        }
    }

    /// Those that can be deleted or restored.
    pub fn snapshots_of(&self, volume: &str) -> Vec<crate::snaps::Snapshot> {
        let state = self.state.lock().unwrap();
        let is_aside = |s: &crate::snaps::Snapshot| state.aside.contains_key(&format!("{}@{}", s.volume, s.name));
        state.snapshots.iter().filter(|s| s.volume == volume && !is_aside(s)).cloned().collect()
    }

    /// Something is wrong with what is in this volume or snapshot. What else is wrong there is
    /// most likely the same, and only counted.
    pub fn failure_in(&self, name: &str, kind: &str, text: impl AsRef<str>, evidence: &[(&str, Vec<u8>)]) {
        let text = text.as_ref();
        let known = {
            let mut state = self.state.lock().unwrap();
            let next = state.failures.iter().map(|f| f.id).max().unwrap_or(0) + 1;
            let known = state.aside.get(name).copied();
            let id = *state.aside.entry(name.into()).or_insert(next);
            if let Some(failure) = state.failures.iter_mut().find(|f| f.id == id) {
                failure.more += 1;
            }
            self.aside.store(state.aside.len(), Release);
            known
        };
        let Some(id) = known else {
            self.failure(kind, text, evidence);
            self.event(format!("{name} 从现在起不再读写,也不删,保持现在的样子;其他的继续"));
            return;
        };
        const MOST: u64 = 16 << 20;
        let path = self.config.run_dir.join(format!("failures/{id:03}/more.txt"));
        if let Ok(mut more) = OpenOptions::new().create(true).append(true).open(path) {
            if more.metadata().is_ok_and(|file| file.len() < MOST) {
                let _ = writeln!(more, "{} {kind}: {text}", clock(unix_secs(), self.config.tz_hours));
            }
        }
    }

    /// Something that must not happen. The evidence is kept in a directory of its own.
    pub fn failure(&self, kind: &str, text: impl AsRef<str>, evidence: &[(&str, Vec<u8>)]) {
        let text = text.as_ref();
        let id = {
            let mut state = self.state.lock().unwrap();
            let id = state.failures.iter().map(|f| f.id).max().unwrap_or(0) + 1;
            let short: String = text.chars().take(2000).collect();
            state.failures.push(Failure { id, unix: unix_secs(), kind: kind.into(), text: short, more: 0 });
            id
        };
        self.line(&format!("[失败 {id}] {kind}: {text}"));
        let dir: PathBuf = self.config.run_dir.join(format!("failures/{id:03}"));
        let _ = fs::create_dir_all(&dir);
        let _ = fs::write(dir.join("what.txt"), format!("{kind}\n{text}\n"));
        for (name, content) in evidence {
            let _ = fs::write(dir.join(name), content);
        }
        let status = self.engine.ask("status", std::time::Duration::from_secs(20));
        let status = status.map_or_else(|e| e.to_string(), |lines| lines.join("\n"));
        let _ = fs::write(dir.join("status.txt"), status);
        let _ = fs::write(dir.join("engine.log"), self.engine.log_since(unix_secs() - 900));
        self.save();
        let n = self.state.lock().unwrap().failures.len();
        if n >= self.config.limits.failures && !self.stop.swap(true, AcqRel) {
            self.line("失败太多,测试停下来,引擎和卷保持现在的样子");
            self.state.lock().unwrap().phase = "halted".into();
        }
    }

    pub fn failures(&self) -> usize {
        self.state.lock().unwrap().failures.len()
    }

    /// Shown by `status` as long as the guard lives.
    pub fn doing(&self, what: &str, text: impl Into<String>) -> Doing<'_> {
        let mut state = self.state.lock().unwrap();
        state.doing.insert(what.into(), format!("{}(从 {} 起)", text.into(), clock(unix_secs(), self.config.tz_hours)));
        Doing { ctl: self, what: what.into() }
    }

    /// The first version of a life of a volume that has nothing in common with any before.
    pub fn new_base(&self) -> u32 {
        let base = {
            let mut state = self.state.lock().unwrap();
            state.epochs += 1;
            state.epochs * PER_EPOCH
        };
        self.save();
        base
    }

    pub fn save(&self) {
        let vols: Vec<_> = self.vols.read().unwrap().iter().filter(|v| v.is_kept).map(|v| v.saved()).collect();
        let text = {
            let mut state = self.state.lock().unwrap();
            state.sums = self.counts.sums();
            state.updated = unix_secs();
            if !vols.is_empty() {
                state.volumes = vols;
            }
            serde_json::to_vec_pretty(&*state)
        };
        let path = self.config.run_dir.join("state.json");
        // One writer at a time: the lock of the events will do.
        let _one = self.events.lock().unwrap();
        let new = path.with_extension("new");
        if let Ok(text) = text {
            if fs::write(&new, text).is_ok() {
                let _ = fs::rename(&new, &path);
            }
        }
    }

    pub fn expect(&self, alarms: &[&str], secs: u64) {
        let mut expected = self.expected.lock().unwrap();
        for alarm in alarms {
            let until = expected.entry(alarm.to_string()).or_default();
            *until = (*until).max(unix_secs() + secs);
        }
    }

    pub fn is_expected(&self, alarm: &str) -> bool {
        self.expected.lock().unwrap().get(alarm).is_some_and(|until| *until > unix_secs())
    }

    pub fn io_error(&self, volume: &str, what: &'static str, errno: i32) {
        let error = IoError { at: now(), epoch: self.engine.epoch(), volume: volume.into(), what, errno };
        let mut errors = self.io_errors.lock().unwrap();
        if errors.len() < 10_000 {
            errors.push(error);
        }
    }

    /// From now on the volume goes through each end of the engine with the others. False if the
    /// test ends before.
    pub fn register(&self, vol: &Arc<Vol>) -> bool {
        while !self.is_stopping() {
            {
                let mut vols = self.vols.write().unwrap();
                if self.engine.is_up() {
                    vols.push(vol.clone());
                    return true;
                }
            }
            crate::util::sleep_ms(100);
        }
        false
    }

    pub fn unregister(&self, vol: &Arc<Vol>) {
        loop {
            {
                let mut vols = self.vols.write().unwrap();
                if self.engine.is_up() || self.is_stopping() {
                    vols.retain(|v| !Arc::ptr_eq(v, vol));
                    return;
                }
            }
            crate::util::sleep_ms(100);
        }
    }

    /// Have the engine killed in the middle of what is about to begin.
    pub fn kill_soon(&self, ms: u64, during: &str) {
        if !self.engine.is_spared() {
            *self.kill_at.lock().unwrap() = Some((now() + ms * 1_000_000, during.into()));
        }
    }

    /// Until the command is done, also if the engine goes away before it says so: then `is_done`
    /// finds out. `None` if the test ends before.
    pub fn insist(&self, command: &str, is_done: impl Fn() -> Done<bool>) -> Option<std::result::Result<(), String>> {
        let mut is_in_doubt = false;
        while !self.is_stopping() {
            if !self.engine.wait_up(std::time::Duration::from_secs(1)) {
                continue;
            }
            if is_in_doubt {
                match is_done() {
                    Ok(true) => return Some(Ok(())),
                    Ok(false) => is_in_doubt = false,
                    Err(_) => crate::util::sleep_ms(200),
                }
                continue;
            }
            match self.engine.command(command) {
                Ok(_) => return Some(Ok(())),
                Err(Failed::Down) => is_in_doubt = true,
                Err(Failed::Refused(why)) => return Some(Err(why)),
            }
        }
        None
    }

    /// The volumes that are always there, without those that are set aside.
    pub fn kept(&self) -> Vec<Arc<Vol>> {
        let vols = self.vols.read().unwrap();
        vols.iter().filter(|v| v.is_kept && !self.is_aside(&v.name)).cloned().collect()
    }

    pub fn delete_volume(&self, name: &str) -> bool {
        assert!(name.starts_with(crate::config::PREFIX));
        if self.is_aside(name) {
            return false;
        }
        let is_done = || Ok(!self.engine.volumes()?.iter().any(|v| v.name == name));
        match self.insist(&format!("delete-volume {name}"), is_done) {
            Some(Err(why)) => {
                self.failure("删不掉", format!("卷 {name}:{why}"), &[]);
                false
            }
            done => done.is_some(),
        }
    }

    pub fn vol(&self, name: &str) -> Option<Arc<Vol>> {
        self.vols.read().unwrap().iter().find(|v| v.name == name).cloned()
    }

    /// A read or a write of a volume has taken this long.
    pub fn took(&self, name: &str, is_read: bool, ns: u64) {
        const SLOW: u64 = 5_000_000_000;
        let (what, slowest) = match is_read {
            true => ("读", &self.counts.slowest_read_us),
            false => ("写", &self.counts.slowest_write_us),
        };
        slowest.fetch_max(ns / 1000, Relaxed);
        if ns <= SLOW {
            return;
        }
        add(&self.counts.slow_ios, 1);
        // There are many at once. The first says when.
        let (now, last) = (now(), self.last_slow.load(Relaxed));
        let is_first = now > last + 60_000_000_000;
        if is_first && self.last_slow.compare_exchange(last, now, Relaxed, Relaxed).is_ok() {
            self.event(format!("{name} 的一次{what}用了 {:.1} 秒", ns as f64 / 1e9));
        }
    }
}

pub struct Doing<'a> {
    ctl: &'a Ctl,
    what: String,
}

impl Doing<'_> {
    pub fn now(&self, text: impl Into<String>) {
        let mut state = self.ctl.state.lock().unwrap();
        let text = format!("{}(从 {} 起)", text.into(), clock(unix_secs(), self.ctl.config.tz_hours));
        state.doing.insert(self.what.clone(), text);
    }
}

impl Drop for Doing<'_> {
    fn drop(&mut self) {
        self.ctl.state.lock().unwrap().doing.remove(&self.what);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_volume_that_fails_is_set_aside_and_counts_once() {
        let dir = std::env::temp_dir().join(format!("longrun-aside-{}", std::process::id()));
        let settings = format!(
            "run_dir = '{0}/run'\nmodel_dir = '{0}/models'\nseed = 1\nhours = 1\nvolume = []\n[engine]\nprogram = '/bin/true'\n\
             config = '{0}/onyx.toml'\nunit = 'none.service'\n[limits]\nfailures = 3\n",
            dir.display()
        );
        let new = || Ctl::new(toml::from_str(&settings).unwrap()).unwrap();
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("onyx.toml"), "[service]\nsocket_path = '/nonexistent'\n").unwrap();
        let ctl = new();
        for i in 0..50 {
            ctl.failure_in("lr-a", "wrong", format!("block {i}"), &[]);
        }
        ctl.set_aside_with("lr-b@s", "lr-a");
        ctl.set_aside_with("lr-c@s", "lr-b");
        assert!(ctl.is_aside("lr-a") && ctl.is_aside("lr-b@s"));
        assert!(!ctl.is_aside("lr-c@s") && !ctl.is_aside("lr-b"));
        assert_eq!((ctl.failures(), ctl.state.lock().unwrap().failures[0].more), (1, 49));
        let more = fs::read_to_string(dir.join("run/failures/001/more.txt")).unwrap();
        assert_eq!(more.lines().count(), 49);
        assert!(!ctl.is_stopping());
        assert!(!ctl.delete_volume("lr-a"), "it is kept");
        ctl.failure_in("lr-c", "wrong", "", &[]);
        drop(ctl);

        // It stays so for the next start.
        let ctl = new();
        assert!(ctl.is_aside("lr-a") && ctl.is_aside("lr-c"));
        assert!(!ctl.is_stopping());
        ctl.failure("something else", "", &[]);
        assert!(ctl.is_stopping());
        fs::remove_dir_all(&dir).unwrap();
    }
}
