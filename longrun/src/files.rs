//! File systems on volumes: what `fsync` has promised has to be there after every crash, and the
//! file system itself has to be sound.

use std::collections::BTreeMap;
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::*};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};

use crate::config::FilesConfig;
use crate::content::{Mix, Source};
use crate::ctl::{add, Client, Ctl, Why};
use crate::engine::{device, run, system};
use crate::util::{hash3, now, sleep_ms, unix_secs, Buf, Rng};

const BLOCK: usize = 4096;
const PIECE: usize = 1 << 20;

#[derive(Clone, Debug, PartialEq)]
struct Content {
    /// Another one for each file that was ever made.
    key: u64,
    /// Of each block. 0: a hole.
    versions: Vec<u32>,
}

/// What is on its way to the disk. Before the last `fsync` of it returns, a crash can leave
/// either.
#[derive(Clone, Debug)]
enum Pending {
    Nothing,
    /// A new file, or a new one in the place of an old one: all or nothing.
    Put(String, Content),
    /// Blocks that change in place: each of them.
    Change(String, Vec<(usize, u32)>),
    Grow(String, Vec<u32>),
    Cut(String, usize),
    Delete(String),
    Rename(String, String),
}

struct Dir {
    volume: String,
    path: PathBuf,
    files: BTreeMap<String, Content>,
    pending: Pending,
    rng: Rng,
    counter: u64,
    buf: Buf,
}

pub struct Files {
    config: FilesConfig,
    uuid: String,
    source: Source,
    at: PathBuf,
    dirs: Vec<Mutex<Dir>>,
    closed: AtomicBool,
    pub ends: AtomicBool,
    tokens: AtomicI64,
    is_mounted: AtomicBool,
    /// Without space for what it had to write.
    gave_up: AtomicBool,
    /// One at a time takes it off and puts it on.
    mounting: Mutex<()>,
    trims_at: AtomicU64,
    /// Of files, that each directory keeps to.
    most_blocks: usize,
}

type Io<T> = std::io::Result<T>;

fn sync_dir(path: &Path) -> Io<()> {
    File::open(path)?.sync_all()?;
    is_alive(path)
}

/// Whether the file system still takes changes, which has to be asked after an `fsync` that worked:
/// if the journal could not be written, there is nothing left to commit, and then ext4 says that
/// all is well.
fn is_alive(dir: &Path) -> Io<()> {
    let path = CString::new(dir.as_os_str().as_bytes())?;
    let value = b"1";
    let done = unsafe { libc::setxattr(path.as_ptr(), c"user.longrun".as_ptr(), value.as_ptr().cast(), value.len(), 0) };
    if done == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

impl Dir {
    fn version(&mut self) -> u32 {
        self.counter += 1;
        self.counter as u32
    }

    fn blocks(&self) -> usize {
        self.files.values().map(|c| c.versions.len()).sum()
    }

    fn write(&mut self, source: &Source, file: &File, key: u64, from: usize, versions: &[u32]) -> Io<()> {
        for (n, piece) in versions.chunks(PIECE / BLOCK).enumerate() {
            let first = from + n * (PIECE / BLOCK);
            let len = piece.len() * BLOCK;
            for (i, (out, version)) in self.buf[..len].chunks_exact_mut(BLOCK).zip(piece).enumerate() {
                source.fill(out, key << 32 | (first + i) as u64, *version);
            }
            file.write_all_at(&self.buf[..len], (first * BLOCK) as u64)?;
        }
        Ok(())
    }

    /// One thing that a program does with files, up to the `fsync` that makes it last.
    fn step(&mut self, ctl: &Ctl, source: &Source, most: usize) -> Io<u64> {
        assert!(matches!(self.pending, Pending::Nothing));
        let names: Vec<String> = self.files.keys().cloned().collect();
        let is_full = self.blocks() > most;
        let what = if names.len() < 5 { 0 } else { self.rng.below(100) };
        let direct = if self.rng.percent(50) { libc::O_DIRECT } else { 0 };
        let path = self.path.clone();
        let name = if names.is_empty() { String::new() } else { self.rng.pick(&names).clone() };
        let open = |name: &str, more: i32| {
            OpenOptions::new().read(true).write(true).custom_flags(more).open(path.join(name))
        };
        let bytes = match what {
            // A new file, or a new content for one, the way that editors and databases do it.
            0..25 if !is_full => {
                let size = *self.rng.weighted(&[(50, 16u64), (30, 256), (15, 4096), (5, 65536)]);
                let n = self.rng.between(1, size) as usize;
                self.counter += 1;
                let key = self.counter;
                let versions = vec![self.version(); n];
                let name = if self.rng.percent(40) && !name.is_empty() { name } else { format!("f{key}") };
                let new = path.join(format!("t{key}"));
                self.pending = Pending::Put(name.clone(), Content { key, versions: versions.clone() });
                let file = OpenOptions::new().write(true).create_new(true).custom_flags(direct).open(&new)?;
                self.write(source, &file, key, 0, &versions)?;
                file.sync_all()?;
                drop(file);
                fs::rename(&new, path.join(&name))?;
                sync_dir(&path)?;
                self.files.insert(name, Content { key, versions });
                n * BLOCK
            }
            // In place, like a database.
            0..60 => {
                let had = self.files[&name].clone();
                let mut changes: BTreeMap<usize, u32> = BTreeMap::new();
                for _ in 0..self.rng.between(1, 8) {
                    let from = self.rng.below(had.versions.len() as u64) as usize;
                    let n = (self.rng.between(1, 16) as usize).min(had.versions.len() - from);
                    let version = self.version();
                    changes.extend((from..from + n).map(|i| (i, version)));
                }
                self.pending = Pending::Change(name.clone(), changes.iter().map(|(i, v)| (*i, *v)).collect());
                let file = open(&name, direct)?;
                for (i, version) in &changes {
                    self.write(source, &file, had.key, *i, &[*version])?;
                }
                file.sync_data()?;
                is_alive(&path)?;
                let now = self.files.get_mut(&name).unwrap();
                for (i, version) in &changes {
                    now.versions[*i] = *version;
                }
                changes.len() * BLOCK
            }
            60..72 if !is_full => {
                let had = self.files[&name].clone();
                let more = vec![self.version(); self.rng.between(1, 64) as usize];
                self.pending = Pending::Grow(name.clone(), more.clone());
                let file = open(&name, direct)?;
                self.write(source, &file, had.key, had.versions.len(), &more)?;
                file.sync_all()?;
                is_alive(&path)?;
                self.files.get_mut(&name).unwrap().versions.extend(&more);
                more.len() * BLOCK
            }
            60..77 => {
                let len = self.files[&name].versions.len();
                let to = self.rng.below(len as u64) as usize;
                self.pending = Pending::Cut(name.clone(), to);
                let file = open(&name, 0)?;
                file.set_len((to * BLOCK) as u64)?;
                file.sync_all()?;
                is_alive(&path)?;
                self.files.get_mut(&name).unwrap().versions.truncate(to);
                BLOCK
            }
            77..80 => {
                let len = self.files[&name].versions.len();
                if len == 0 {
                    return Ok(0);
                }
                let from = self.rng.below(len as u64) as usize;
                let n = (self.rng.between(1, 64) as usize).min(len - from);
                self.pending = Pending::Change(name.clone(), (from..from + n).map(|i| (i, 0)).collect());
                let file = open(&name, 0)?;
                let mode = libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;
                let (at, bytes) = ((from * BLOCK) as i64, (n * BLOCK) as i64);
                if unsafe { libc::fallocate(file.as_raw_fd(), mode, at, bytes) } != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                file.sync_all()?;
                is_alive(&path)?;
                self.files.get_mut(&name).unwrap().versions[from..from + n].fill(0);
                BLOCK
            }
            80..85 => {
                self.counter += 1;
                let to = format!("f{}", self.counter);
                self.pending = Pending::Rename(name.clone(), to.clone());
                fs::rename(path.join(&name), path.join(&to))?;
                sync_dir(&path)?;
                let content = self.files.remove(&name).unwrap();
                self.files.insert(to, content);
                BLOCK
            }
            85..89 => {
                self.pending = Pending::Delete(name.clone());
                fs::remove_file(path.join(&name))?;
                sync_dir(&path)?;
                self.files.remove(&name);
                BLOCK
            }
            _ if is_full && what < 95 => {
                self.pending = Pending::Delete(name.clone());
                fs::remove_file(path.join(&name))?;
                sync_dir(&path)?;
                self.files.remove(&name);
                BLOCK
            }
            _ => {
                let content = self.files[&name].clone();
                let read = self.read(&path.join(&name))?;
                if let Err(why) = is_like(&read, &content, source) {
                    ctl.failure_in(&self.volume, "文件不对", format!("{}: {why}", path.join(&name).display()), &[]);
                }
                add(&ctl.counts.file_checks, 1);
                content.versions.len() * BLOCK
            }
        };
        self.pending = Pending::Nothing;
        add(&ctl.counts.file_ops, 1);
        Ok(bytes as u64)
    }

    /// All of a file, past the page cache.
    fn read(&mut self, path: &Path) -> Io<Vec<u8>> {
        let file = OpenOptions::new().read(true).custom_flags(libc::O_DIRECT).open(path)?;
        let len = file.metadata()?.len() as usize;
        let mut data = Vec::with_capacity(len);
        while data.len() < len {
            let n = file.read_at(&mut self.buf[..PIECE], data.len() as u64)?;
            if n == 0 {
                break;
            }
            data.extend_from_slice(&self.buf[..n]);
        }
        Ok(data)
    }

    /// Compare all of it with what it can be after a crash, and take over what is there. After an
    /// error everything is as before, also what was going on.
    fn check(&mut self, ctl: &Ctl, source: &Source) -> Result<usize> {
        let mut there: BTreeMap<String, PathBuf> = BTreeMap::new();
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            there.insert(entry.file_name().to_string_lossy().into_owned(), entry.path());
        }
        let pending = self.pending.clone();
        // What was being written under another name.
        if let Pending::Put(_, content) = &pending {
            if let Some(path) = there.remove(&format!("t{}", content.key)) {
                fs::remove_file(path)?;
            }
        }
        let mut found = BTreeMap::new();
        let mut files = self.files.clone();
        match &pending {
            Pending::Rename(from, to) => {
                ensure!(there.contains_key(from) != there.contains_key(to), "改名 {from} -> {to} 之后两个名字都在或都不在");
                if there.contains_key(to) {
                    let content = files.remove(from).unwrap();
                    files.insert(to.clone(), content);
                }
            }
            Pending::Delete(name) if !there.contains_key(name) => {
                files.remove(name);
            }
            Pending::Put(name, content) if !files.contains_key(name) && there.contains_key(name) => {
                files.insert(name.clone(), content.clone());
            }
            _ => {}
        }
        for (name, path) in &there {
            let Some(want) = files.remove(name) else { bail!("多出一个文件 {}", path.display()) };
            let data = self.read(path).with_context(|| format!("读 {}", path.display()))?;
            let mut can_be = vec![want.clone()];
            match &pending {
                Pending::Put(n, content) if n == name => can_be.push(content.clone()),
                Pending::Cut(n, to) if n == name => {
                    let versions = want.versions[..*to].to_vec();
                    can_be.push(Content { key: want.key, versions });
                }
                Pending::Grow(n, more) if n == name => {
                    // Any part of it, with holes where the data did not get to.
                    let blocks = data.len() / BLOCK;
                    let mut grown = want.clone();
                    let extra = blocks.saturating_sub(want.versions.len()).min(more.len());
                    for (i, version) in more[..extra].iter().enumerate() {
                        let at = want.versions.len() + i;
                        let block = &data[at * BLOCK..][..BLOCK];
                        let is_new = source.is(block, want.key << 32 | at as u64, *version);
                        grown.versions.push(if is_new { *version } else { 0 });
                    }
                    can_be.push(grown);
                }
                Pending::Change(n, changes) if n == name => {
                    let mut now = want.clone();
                    for (i, version) in changes {
                        let block = data.get(i * BLOCK..(i + 1) * BLOCK).unwrap_or(&[]);
                        if source.is(block, want.key << 32 | *i as u64, *version) {
                            now.versions[*i] = *version;
                        }
                    }
                    can_be.push(now);
                }
                _ => {}
            }
            let is = can_be.iter().rev().find(|content| is_like(&data, content, source).is_ok());
            let Some(is) = is else {
                let why = is_like(&data, &want, source).unwrap_err();
                bail!("{}: {why}(正在做的是 {pending:?})", path.display());
            };
            found.insert(name.clone(), is.clone());
            add(&ctl.counts.file_checks, 1);
        }
        if let Some(name) = files.keys().next() {
            bail!("少了 {} 个文件,如 {}", files.len(), self.path.join(name).display());
        }
        if !matches!(pending, Pending::Nothing) {
            // What was found may be on no disk yet.
            let dir = File::open(&self.path)?;
            if unsafe { libc::syncfs(dir.as_raw_fd()) } != 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            is_alive(&self.path)?;
        }
        let n = found.len();
        self.files = found;
        self.pending = Pending::Nothing;
        Ok(n)
    }
}

fn is_like(data: &[u8], content: &Content, source: &Source) -> std::result::Result<(), String> {
    let blocks = content.versions.len();
    if data.len() != blocks * BLOCK {
        return Err(format!("有 {} 字节,应该有 {}", data.len(), blocks * BLOCK));
    }
    for (i, (block, version)) in data.chunks_exact(BLOCK).zip(&content.versions).enumerate() {
        let lba = content.key << 32 | i as u64;
        if !source.is(block, lba, *version) {
            return Err(format!("第 {i} 块应该是第 {version} 版,是:{}", source.explain(block, lba)));
        }
    }
    Ok(())
}

impl Files {
    pub fn create(ctl: &Arc<Ctl>, config: &FilesConfig) -> Result<Arc<Self>> {
        let size = (config.size_gib * (1u64 << 30) as f64) as u64;
        let command = format!("create-volume {} {size} {}", config.name, config.compression);
        ctl.engine.command(&command).map_err(|e| anyhow::anyhow!("{e}"))?;
        let volumes = ctl.engine.volumes().map_err(|e| anyhow::anyhow!("{e}"))?;
        let uuid = volumes.into_iter().find(|v| v.name == config.name).context("不在列表里")?.uuid;
        let path = device(&uuid).to_string_lossy().into_owned();
        match config.kind.as_str() {
            "xfs" => system("mkfs.xfs", &["-f", "-q", &path])?,
            "ext4" => system("mkfs.ext4", &["-F", "-q", "-E", "lazy_itable_init=0,lazy_journal_init=0", &path])?,
            other => bail!("不认识的文件系统 {other}"),
        };
        let at = PathBuf::from("/run/onyx-longrun").join(&config.name);
        let seed = hash3(ctl.config.seed, unix_secs(), crate::vol::seed_of(3, &config.name));
        let dir = |i: usize| {
            Mutex::new(Dir {
                volume: config.name.clone(),
                path: at.join(format!("d{i}")),
                files: BTreeMap::new(),
                pending: Pending::Nothing,
                rng: Rng::new(hash3(seed, i as u64, 5)),
                // The versions and keys of one are not those of another.
                counter: (i as u64) << 24,
                buf: Buf::new(PIECE),
            })
        };
        let dirs = (0..config.threads).map(dir).collect();
        let files = Self {
            uuid,
            source: Source { seed, mix: Mix::default() },
            at: at.clone(),
            dirs,
            closed: AtomicBool::new(false),
            ends: AtomicBool::new(false),
            tokens: AtomicI64::new(0),
            is_mounted: AtomicBool::new(false),
            gave_up: AtomicBool::new(false),
            mounting: Mutex::new(()),
            trims_at: AtomicU64::new(0),
            most_blocks: (size / 3) as usize / BLOCK / config.threads.max(1),
            config: config.clone(),
        };
        files.mount()?;
        for dir in &files.dirs {
            fs::create_dir_all(&dir.lock().unwrap().path)?;
        }
        sync_dir(&files.at)?;
        Ok(Arc::new(files))
    }

    fn mount_at(&self, uuid: &str, at: &Path, more: &str) -> Result<()> {
        fs::create_dir_all(at)?;
        let path = device(uuid);
        let options = match self.config.kind.as_str() {
            "xfs" => format!("discard,noatime{more}"),
            _ => "noatime".into(),
        };
        system("mount", &["-o", &options, &path.to_string_lossy(), &at.to_string_lossy()]).map(drop)
    }

    fn mount(&self) -> Result<()> {
        self.mount_at(&self.uuid, &self.at, "")?;
        self.is_mounted.store(true, Release);
        Ok(())
    }

    fn unmount(&self) -> Result<()> {
        if self.is_mounted.swap(false, AcqRel) {
            unmount(&self.at)?;
        }
        Ok(())
    }

    pub fn feed(&self, bytes: i64) {
        if self.tokens.load(Relaxed) < bytes * 50 {
            self.tokens.fetch_add(bytes, Relaxed);
        }
    }

    pub fn mib_s(&self) -> u64 {
        self.config.mib_s
    }

    pub fn worker(self: Arc<Self>, ctl: Arc<Ctl>, i: usize) {
        while !ctl.is_stopping() && !self.ends.load(Acquire) {
            if self.closed.load(Acquire) || self.tokens.load(Relaxed) <= 0 || ctl.is_aside(&self.config.name) {
                sleep_ms(5);
                continue;
            }
            let mut dir = self.dirs[i].lock().unwrap();
            if self.closed.load(Acquire) {
                continue;
            }
            if !matches!(dir.pending, Pending::Nothing) {
                // The engine is on its way down. When it is back, all is looked at.
                drop(dir);
                sleep_ms(5);
                continue;
            }
            match dir.step(&ctl, &self.source, self.most_blocks) {
                Ok(bytes) => {
                    self.tokens.fetch_sub(bytes as i64, Relaxed);
                }
                Err(e) => {
                    let errno = e.raw_os_error().unwrap_or(-1);
                    let can_be = matches!(errno, libc::ENOSPC | libc::EROFS | libc::EIO);
                    let is_full = can_be && (ctl.was_full_lately() || self.gave_up.load(Acquire));
                    if is_full {
                        self.gave_up.store(true, Release);
                    } else {
                        ctl.io_error(&self.config.name, "文件", errno);
                    }
                    drop(dir);
                    self.look_again(&ctl, i, is_full.then(|| e.to_string()));
                }
            }
            if i == 0 && self.config.kind != "xfs" && self.trims_at.load(Relaxed) + 900 < unix_secs() {
                self.trims_at.store(unix_secs(), Relaxed);
                let _ = run(Path::new("fstrim"), &[&self.at.to_string_lossy()], Duration::from_secs(600));
            }
        }
    }

    /// Something failed. If that was the engine, the recovery looks at everything. If it was not,
    /// the file system may still be good: only what was going on is not known. `no_space`: it
    /// found no space, which also can be why the file system gave up.
    fn look_again(&self, ctl: &Ctl, i: usize, no_space: Option<String>) {
        let until = now() + 25_000_000_000;
        while now() < until {
            if self.closed.load(Acquire) || ctl.is_stopping() {
                return;
            }
            sleep_ms(100);
        }
        let mut dir = self.dirs[i].lock().unwrap();
        if self.closed.load(Acquire) || matches!(dir.pending, Pending::Nothing) {
            return;
        }
        if let Some(why) = no_space {
            // Not before it was mounted again: a file that could not grow has its new length in
            // memory, and after the next mount the old one.
            drop(dir);
            let is_done = || matches!(self.dirs[i].lock().unwrap().pending, Pending::Nothing);
            self.mount_again(ctl, &why, is_done);
            return;
        }
        if let (Err(e), true) = (dir.check(ctl, &self.source), ctl.engine.is_up()) {
            ctl.failure_in(&self.config.name, "文件不对", format!("{}: {e:#}", self.config.name), &[]);
        }
    }

    /// What helps a file system that gave up.
    fn mount_again(&self, ctl: &Ctl, why: &str, is_done: impl Fn() -> bool) {
        let _spare = ctl.engine.spare();
        let _one = self.mounting.lock().unwrap();
        // By another thread, or it is about to be, because the engine went down.
        if is_done() || self.closed.swap(true, AcqRel) {
            return;
        }
        self.wait_idle();
        if let Err(e) = self.unmount() {
            ctl.warn(format!("{}: {e:#}", self.config.name));
        }
        ctl.event(format!("{} 没有空间({why}),重新挂上再核对", self.config.name));
        self.come_back(ctl);
    }

    fn wait_idle(&self) {
        for dir in &self.dirs {
            drop(dir.lock().unwrap());
        }
    }

    fn come_back(&self, ctl: &Ctl) {
        if let Err(e) = self.mount() {
            if !ctl.engine.is_up() {
                return;
            }
            ctl.failure_in(&self.config.name, "文件系统挂不上", format!("{}: {e:#}", self.config.name), &[]);
            self.ends.store(true, Release);
            return;
        }
        self.check_dirs(ctl);
        self.gave_up.store(false, Release);
        // If the engine went down in the meantime, this is done again when it is back.
        self.closed.store(!ctl.engine.is_up(), Release);
    }

    /// All files, and go on from what was found.
    fn check_dirs(&self, ctl: &Ctl) {
        std::thread::scope(|s| {
            for dir in &self.dirs {
                s.spawn(move || {
                    let result = dir.lock().unwrap().check(ctl, &self.source);
                    if let (Err(e), true) = (result, ctl.engine.is_up()) {
                        ctl.failure_in(&self.config.name, "文件不对", format!("{}: {e:#}", self.config.name), &[]);
                    }
                });
            }
        });
    }

    fn check_file_system(&self, ctl: &Ctl, volume: &str, uuid: &str) {
        let path = device(uuid).to_string_lossy().into_owned();
        let (program, args): (&str, &[&str]) = match self.config.kind.as_str() {
            "xfs" => ("xfs_repair", &["-n", &path]),
            _ => ("e2fsck", &["-f", "-n", &path]),
        };
        match run(Path::new(program), args, Duration::from_secs(3600)) {
            Ok((true, _)) => add(&ctl.counts.file_system_checks, 1),
            Ok((false, text)) if ctl.engine.is_up() => {
                ctl.failure_in(volume, "文件系统坏了", format!("{} {program} 报告有错", self.config.name), &[("fsck.txt", text.into_bytes())]);
            }
            Ok(_) => {}
            Err(e) => ctl.warn(format!("{} {program}: {e:#}", self.config.name)),
        }
    }

    /// Take it off, have the file system checked, and mount it again.
    pub fn check_offline(&self, ctl: &Ctl) {
        self.closed.store(true, Release);
        self.wait_idle();
        match self.unmount() {
            Ok(()) => self.check_file_system(ctl, &self.config.name, &self.uuid),
            Err(e) => ctl.warn(format!("{}: {e:#}", self.config.name)),
        }
        self.come_back(ctl);
    }

    /// A snapshot of the mounted file system has all that was synced, also in a clone of it.
    pub fn snapshot_round(&self, ctl: &Ctl) -> Result<()> {
        if ctl.is_aside(&self.config.name) {
            return Ok(());
        }
        let n = now();
        let (snapshot, clone) = (format!("s{n}"), format!("lr-f{n}"));
        let _spare = ctl.engine.spare();
        let then: Vec<BTreeMap<String, Content>> = {
            let dirs: Vec<_> = self.dirs.iter().map(|dir| dir.lock().unwrap()).collect();
            ensure!(!self.closed.load(Acquire), "正好停了");
            if self.gave_up.load(Acquire) {
                return Ok(());
            }
            if dirs.iter().any(|dir| !matches!(dir.pending, Pending::Nothing)) {
                return Ok(());
            }
            ctl.engine.command(&format!("snapshot-create {} {snapshot}", self.config.name)).map_err(|e| anyhow::anyhow!("{e}"))?;
            dirs.iter().map(|dir| dir.files.clone()).collect()
        };
        let made = ctl.engine.command(&format!("snapshot-clone {} {snapshot} {clone}", self.config.name));
        made.map_err(|e| anyhow::anyhow!("{e}"))?;
        let volumes = ctl.engine.volumes().map_err(|e| anyhow::anyhow!("{e}"))?;
        let uuid = volumes.into_iter().find(|v| v.name == clone).context("克隆不在列表里")?.uuid;
        let at = self.at.with_file_name(&clone);
        let more = if self.config.kind == "xfs" { ",nouuid" } else { "" };
        self.mount_at(&uuid, &at, more)?;
        let mut all = 0;
        let mut wrong = None;
        for (i, files) in then.into_iter().enumerate() {
            let mut dir = Dir {
                volume: clone.clone(),
                path: at.join(format!("d{i}")),
                files,
                pending: Pending::Nothing,
                rng: Rng::new(1),
                counter: 0,
                buf: Buf::new(PIECE),
            };
            match dir.check(ctl, &self.source) {
                Ok(n) => all += n,
                Err(e) => wrong = Some(format!("{}: {e:#}", clone)),
            }
        }
        unmount(&at)?;
        let _ = fs::remove_dir(&at);
        self.check_file_system(ctl, &clone, &uuid);
        if let Some(wrong) = wrong {
            ctl.failure_in(&clone, "快照里的文件不对", wrong, &[]);
        }
        if ctl.is_aside(&clone) {
            ctl.set_aside_with(&format!("{}@{snapshot}", self.config.name), &clone);
        } else {
            ctl.event(format!("{} 的快照克隆后挂上,{all} 个文件全部正确", self.config.name));
        }
        if !ctl.delete_volume(&clone) {
            return Ok(());
        }
        let command = format!("snapshot-delete {} {snapshot}", self.config.name);
        ctl.engine.command(&command).map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(())
    }

    /// At the end of the test.
    pub fn finish(&self, ctl: &Ctl) {
        if ctl.is_aside(&self.config.name) {
            return self.went_down();
        }
        // Nobody may have noticed: the writers have ended.
        if self.gave_up.load(Acquire) || ctl.was_full_lately() && is_alive(&self.at).is_err() {
            self.mount_again(ctl, "收尾之前", || false);
        }
        self.closed.store(true, Release);
        self.wait_idle();
        self.check_dirs(ctl);
        match self.unmount() {
            Ok(()) => self.check_file_system(ctl, &self.config.name, &self.uuid),
            Err(e) => ctl.warn(format!("{}: {e:#}", self.config.name)),
        }
    }

    pub fn threads(&self) -> usize {
        self.dirs.len()
    }

    pub fn name(&self) -> &str {
        &self.config.name
    }
}

pub fn unmount(at: &Path) -> Result<()> {
    let at = at.to_string_lossy().into_owned();
    let mut why = String::new();
    for _ in 0..50 {
        match run(Path::new("umount"), &[&at], Duration::from_secs(600))? {
            (true, _) => return Ok(()),
            (false, text) if text.contains("not mounted") => return Ok(()),
            (false, text) => why = text,
        }
        sleep_ms(200);
    }
    bail!("umount {at}: {}", why.trim())
}

impl Client for Files {
    fn went_down(&self) {
        let _one = self.mounting.lock().unwrap();
        self.closed.store(true, Release);
        self.wait_idle();
        if let Err(e) = self.unmount() {
            println!("{e:#}");
            let _ = run(Path::new("umount"), &["-l", &self.at.to_string_lossy()], Duration::from_secs(60));
        }
    }

    fn came_back(&self, ctl: &Ctl, _why: Why) {
        if self.ends.load(Acquire) || ctl.is_aside(&self.config.name) {
            return;
        }
        self.come_back(ctl);
        if unix_secs() % 3 == 0 && !ctl.is_aside(&self.config.name) {
            self.check_offline(ctl);
        }
    }
}
