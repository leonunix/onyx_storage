//! Snapshots that are taken while the volume is written to, and what becomes of them.
//!
//! A snapshot has to be the volume at one moment between the begin and the end of the command:
//! every write that returned before is in it, none that began after it, and of those between
//! there is a moment that separates the ones that are in it from the others. A clone of it tells.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::config::VolumeConfig;
use crate::ctl::{add, Ctl, Why};
use crate::engine::{Done, Failed};
use crate::model::{next, reads_as, BAD, IDLE, STATE, TRIMMED, VERSION, WRITING};
use crate::util::{now, sleep_ms, span, unix_secs, Buf, Rng};
use crate::vol::{start, Vol};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Snapshot {
    pub volume: String,
    pub name: String,
    pub taken: u64,
    /// What its blocks have in them, as in the model of a volume. Known for each of them only
    /// after a clone was read.
    pub file: PathBuf,
    pub is_exact: bool,
}

/// The writes that went on while it was taken.
struct Moment {
    /// What was there before, without them.
    words: Vec<u32>,
    base: u32,
    /// What was trimmed may still be there.
    lazy: bool,
    /// Block, issued, acknowledged, version. In the order of the first two.
    recs: Vec<(u64, u64, u64, u32)>,
}

impl Moment {
    /// `recs`: all that returned after `words` were looked at, maybe also some before.
    fn new(mut words: Vec<u32>, base: u32, recs: Vec<crate::vol::Rec>, (start, end): (u64, u64), lazy: bool) -> Self {
        let mut recs: Vec<_> = recs.into_iter().filter(|rec| rec.issued <= end).collect();
        recs.sort_by_key(|rec| rec.issued);
        let mut open = Vec::new();
        for rec in recs {
            for (i, version) in rec.versions.iter().enumerate() {
                let at = rec.at + i as u64;
                if rec.acked < start {
                    let word = &mut words[at as usize];
                    *word = if *version == 0 { *word & VERSION | TRIMMED } else { *version };
                } else {
                    open.push((at, rec.issued, rec.acked, *version));
                }
            }
        }
        open.sort_unstable();
        Self { words, base, lazy, recs: open }
    }

    fn of(&self, at: u64) -> &[(u64, u64, u64, u32)] {
        let from = self.recs.partition_point(|rec| rec.0 < at);
        let len = self.recs[from..].partition_point(|rec| rec.0 == at);
        &self.recs[from..][..len]
    }

    /// The word of the block that reads like this, and which of the writes are in it and which are
    /// not, if that is certain. `is`: does it read as this version?
    fn settle(&self, at: u64, is: impl Fn(u32) -> bool) -> Option<(u32, Option<usize>)> {
        let recs = self.of(at);
        let word = self.words[at as usize];
        let mut before = vec![word & (VERSION | TRIMMED)];
        if word & STATE == WRITING {
            before.push(next(word, self.base));
        } else if word & STATE != IDLE && word & STATE != BAD {
            before.push(word & VERSION | TRIMMED);
        }
        let mut states: Vec<(u32, usize)> = before.into_iter().map(|word| (word, 0)).collect();
        if self.lazy && word & TRIMMED != 0 {
            states.insert(0, (word & VERSION, 0));
        }
        for (i, rec) in recs.iter().enumerate() {
            let last = states.last().unwrap().0;
            let word = if rec.3 == 0 { last & VERSION | TRIMMED } else { rec.3 };
            if self.lazy && word & TRIMMED != 0 {
                states.push((word & VERSION, i + 1));
            }
            states.push((word, i + 1));
        }
        let fits: Vec<_> = states.into_iter().filter(|(word, _)| is(reads_as(*word))).collect();
        let (word, n) = *fits.last()?;
        // Two writes of the same content say nothing about the time.
        let is_certain = fits.iter().all(|(_, other)| *other == n);
        Some((word, is_certain.then_some(n)))
    }
}

fn names(ctl: &Ctl, volume: &str) -> Done<Vec<String>> {
    let all = ctl.engine.snapshots()?;
    Ok(all.into_iter().filter(|(v, _)| v == volume).map(|(_, name)| name).collect())
}

pub struct Round<'a> {
    pub ctl: &'a Arc<Ctl>,
    pub rng: Rng,
}

/// For names: another one each time, also after a restart of this program.
fn number() -> u64 {
    static LAST: Mutex<u64> = Mutex::new(0);
    let mut last = LAST.lock().unwrap();
    *last = (*last + 1).max(unix_secs() % 100_000_000);
    *last
}

impl Round<'_> {
    /// Take a snapshot of a volume under load, look at all of it, and do something with it.
    pub fn go(&mut self, vol: &Arc<Vol>) {
        let ctl = self.ctl;
        let Ok(_admin) = vol.admin.try_lock() else { return };
        let doing = ctl.doing(&format!("快照 {}", vol.name), "建快照");
        self.make_room(vol);
        let is_killed = self.rng.percent(12);
        if is_killed {
            ctl.kill_soon(self.rng.below(2500), "正在建快照");
        }
        let Some((mut snapshot, moment, took)) = self.take(vol) else { return };
        if is_killed {
            add(&ctl.counts.kills_in_snapshot, 1);
        }
        doing.now(format!("逐块核对快照 {}", snapshot.name));
        let trims = self.rng.percent(60);
        let Some(clone) = self.clone_of(vol, &snapshot, trims) else {
            self.delete(&snapshot);
            return;
        };
        let begin = now();
        let n = moment.recs.len();
        let good = resolve(ctl, vol, &snapshot, &clone, &moment);
        drop(moment);
        if !good {
            if ctl.is_aside(&clone.name) {
                ctl.set_aside_with(&format!("{}@{}", vol.name, snapshot.name), &clone.name);
            }
            self.drop_volume(&clone);
            self.delete(&snapshot);
            return;
        }
        let words = clone.model.copy();
        if self.keep(&mut snapshot, &words) {
            ctl.state.lock().unwrap().snapshots.push(snapshot.clone());
            ctl.save();
        }
        ctl.event(format!(
            "快照 {}@{} 用了 {:.1} 秒,{} 个块在这期间正被写;逐块核对 {} GiB 正确,用了 {}",
            vol.name, snapshot.name, took, n, vol.model.len() * u64::from(vol.block) >> 30, span((now() - begin) / 1_000_000_000),
        ));
        drop(words);
        if self.rng.percent(60) {
            doing.now(format!("在克隆 {} 上写数据", clone.name));
            self.write_to(&clone);
            // What is written to the clone must not show in the snapshot.
            if self.rng.percent(50) && !ctl.is_stopping() {
                doing.now(format!("克隆写过之后再核对快照 {}", snapshot.name));
                self.check_again(vol, &snapshot);
            }
        }
        self.drop_volume(&clone);
    }

    fn take(&mut self, vol: &Arc<Vol>) -> Option<(Snapshot, Moment, f64)> {
        let ctl = self.ctl;
        if !ctl.engine.is_up() {
            return None;
        }
        let name = format!("s{}", number());
        vol.record();
        let (words, base) = (vol.model.copy(), vol.base.load(Acquire));
        vol.lazy_trims.fetch_add(1, SeqCst);
        let start = now();
        let made = ctl.engine.command(&format!("snapshot-create {} {name}", vol.name));
        let mut end = now();
        // Reads that are under way may still have seen the old data.
        vol.wait_for_ops();
        vol.lazy_trims.fetch_sub(1, SeqCst);
        let is_there = match made {
            Ok(_) => true,
            Err(Failed::Refused(why)) => {
                vol.recorded();
                let full = ctl.may_be_full.load(Acquire) > 0;
                if !full {
                    ctl.failure("快照建不成", format!("{}@{name}:{why}", vol.name), &[]);
                }
                return None;
            }
            // Either is right. If it is there it has to be complete.
            Err(Failed::Down) => loop {
                if ctl.is_stopping() {
                    vol.recorded();
                    return None;
                }
                end = end.max(ctl.last_down.load(Acquire));
                if ctl.engine.wait_up(Duration::from_secs(1)) {
                    if let Ok(names) = names(ctl, &vol.name) {
                        ctl.event(format!(
                            "建快照 {}@{name} 的时候引擎被杀,重启后{}",
                            vol.name, if names.contains(&name) { "快照在,照样逐块核对" } else { "没有这个快照" }
                        ));
                        break names.contains(&name);
                    }
                }
            },
        };
        let recs = vol.recorded();
        if !is_there {
            return None;
        }
        add(&ctl.counts.snapshots, 1);
        let file = ctl.config.run_dir.join(format!("snapshots/{}-{name}", vol.name));
        let snapshot = Snapshot { volume: vol.name.clone(), name, taken: unix_secs(), file, is_exact: false };
        Some((snapshot, Moment::new(words, base, recs, (start, end), !ctl.config.limits.strict_trims), (end - start) as f64 / 1e9))
    }

    fn keep(&self, snapshot: &mut Snapshot, words: &[u32]) -> bool {
        let bytes = unsafe { std::slice::from_raw_parts(words.as_ptr().cast::<u8>(), words.len() * 4) };
        match std::fs::write(&snapshot.file, bytes) {
            Ok(()) => snapshot.is_exact = true,
            Err(e) => {
                self.ctl.warn(format!("记不下快照的内容 {}:{e}", snapshot.file.display()));
                self.delete(snapshot);
            }
        }
        snapshot.is_exact
    }

    fn clone_of(&mut self, vol: &Arc<Vol>, snapshot: &Snapshot, trims: bool) -> Option<Arc<Vol>> {
        let ctl = self.ctl;
        let name = format!("lr-c{}", number());
        let command = format!("snapshot-clone {} {} {name}", snapshot.volume, snapshot.name);
        let is_there = || Ok(ctl.engine.volumes()?.iter().any(|v| v.name == name));
        if let Err(why) = ctl.insist(&command, is_there)? {
            ctl.failure("克隆不成", format!("{}@{}:{why}", snapshot.volume, snapshot.name), &[]);
            return None;
        }
        add(&ctl.counts.clones, 1);
        let there = loop {
            match ctl.engine.volumes() {
                Ok(volumes) => break volumes.into_iter().find(|v| v.name == name),
                Err(_) if ctl.is_stopping() => return None,
                Err(_) => sleep_ms(200),
            }
        };
        let Some(there) = there else {
            ctl.failure_in(&name, "克隆不见了", format!("{name} 建成之后列表里没有"), &[]);
            return None;
        };
        let mut load = vol.load.clone();
        load.trim_pct = if trims { load.trim_pct.max(3) } else { load.trim_pct };
        let gib = |bytes: u64| bytes as f64 / (1u64 << 30) as f64;
        let config = VolumeConfig {
            name: name.clone(),
            size_gib: gib(vol.size),
            compression: vol.compression.clone(),
            block: vol.block,
            used_gib: None,
            mix: vol.source.mix,
            load,
        };
        match Vol::like(ctl, &config, &there.uuid, vol) {
            Ok(clone) => Some(Arc::new(clone)),
            Err(e) => {
                ctl.warn(format!("{name}: {e:#}"));
                ctl.delete_volume(&name);
                None
            }
        }
    }

    /// Write to the clone as to any other volume.
    fn write_to(&mut self, clone: &Arc<Vol>) {
        let ctl = self.ctl;
        clone.base.store(ctl.new_base(), Release);
        if !ctl.register(clone) {
            return;
        }
        add(&ctl.counts.clones_written, 1);
        let threads = start(ctl, clone, false);
        let most = ctl.config.limits.clone_secs;
        ctl.sleep(self.rng.between(most / 10, most) as f64);
        clone.ends.store(true, Release);
        for thread in threads {
            let _ = thread.join();
        }
        ctl.unregister(clone);
        if let Err(e) = clone.check_whole(ctl, 8) {
            ctl.failure_in(&clone.name, "克隆不对", format!("{e:#}"), &[]);
        }
    }

    /// Another clone of a snapshot whose content is known.
    pub fn check_again(&mut self, vol: &Arc<Vol>, snapshot: &Snapshot) -> bool {
        let ctl = self.ctl;
        let Ok(words) = read_words(&snapshot.file) else { return false };
        let Some(clone) = self.clone_of(vol, snapshot, false) else { return false };
        clone.becomes(ctl, &words);
        drop(words);
        match clone.check_whole(ctl, 8) {
            Ok(true) => add(&ctl.counts.snapshot_checked, 1),
            Ok(false) => {}
            Err(e) => ctl.failure_in(&clone.name, "克隆不对", format!("{e:#}"), &[]),
        }
        let is_good = !ctl.is_aside(&clone.name);
        if !is_good {
            ctl.set_aside_with(&format!("{}@{}", vol.name, snapshot.name), &clone.name);
        }
        self.drop_volume(&clone);
        is_good
    }

    fn drop_volume(&mut self, vol: &Arc<Vol>) {
        if self.ctl.is_aside(&vol.name) {
            return;
        }
        if self.rng.percent(8) {
            self.ctl.kill_soon(self.rng.below(3000), "正在删克隆");
        }
        self.ctl.delete_volume(&vol.name);
        let _ = std::fs::remove_file(vol.model_path(self.ctl));
    }

    pub fn delete(&self, snapshot: &Snapshot) {
        let ctl = self.ctl;
        if ctl.is_aside(&snapshot.volume) || ctl.is_aside(&format!("{}@{}", snapshot.volume, snapshot.name)) {
            return;
        }
        let is_gone = || Ok(!names(ctl, &snapshot.volume)?.contains(&snapshot.name));
        let command = format!("snapshot-delete {} {}", snapshot.volume, snapshot.name);
        if let Some(Err(why)) = ctl.insist(&command, is_gone) {
            ctl.failure("快照删不掉", format!("{}@{}:{why}", snapshot.volume, snapshot.name), &[]);
        }
        add(&ctl.counts.snapshots_deleted, 1);
        ctl.state.lock().unwrap().snapshots.retain(|s| (&s.volume, &s.name) != (&snapshot.volume, &snapshot.name));
        let _ = std::fs::remove_file(&snapshot.file);
        ctl.save();
    }

    /// Not only the oldest ones: every order has to be right.
    fn make_room(&mut self, vol: &Vol) {
        loop {
            let ctl = self.ctl;
            let have = ctl.snapshots_of(&vol.name);
            if ctl.is_aside(&vol.name) {
                return;
            }
            let free = ctl.engine.status().map_or(f64::MAX, |status| status.free_gib());
            let is_short = free < ctl.config.limits.least_free_gib as f64;
            if have.is_empty() || (have.len() < ctl.config.limits.snapshots && !is_short) || ctl.is_stopping() {
                return;
            }
            let old = self.rng.below(have.len() as u64) as usize;
            if self.rng.percent(10) {
                ctl.kill_soon(self.rng.below(2000), "正在删快照");
            }
            // Is it still as it was, after all that was written since?
            if self.rng.percent(50) && !is_short {
                if let Some(v) = ctl.vol(&vol.name) {
                    let age = span(unix_secs() - have[old].taken);
                    if self.check_again(&v, &have[old]) {
                        ctl.event(format!("快照 {}@{} 过了 {age},重新逐块核对,没有变", vol.name, have[old].name));
                    }
                }
            }
            self.delete(&have[old]);
        }
    }

    /// Take the volume back to one of its snapshots.
    pub fn restore(&mut self, vol: &Arc<Vol>) {
        let ctl = self.ctl;
        // Mostly someone is busy with a clone of it.
        let _admin = loop {
            match vol.admin.try_lock() {
                Ok(admin) => break admin,
                Err(_) if ctl.sleep(0.2) => {}
                Err(_) => return,
            }
        };
        let have: Vec<Snapshot> = ctl.snapshots_of(&vol.name).into_iter().filter(|s| s.is_exact).collect();
        if have.is_empty() || !ctl.engine.is_up() || ctl.is_aside(&vol.name) {
            return;
        }
        let snapshot = self.rng.pick(&have).clone();
        let Ok(then) = read_words(&snapshot.file) else { return };
        let _doing = ctl.doing(&format!("快照 {}", vol.name), format!("恢复到快照 {}", snapshot.name));
        // Between two ends of the engine, so that it is clear who looks after it at the next one.
        let closed = {
            let _vols = ctl.vols.write().unwrap();
            if !ctl.engine.is_up() {
                return;
            }
            vol.is_restoring.store(true, Release);
            vol.close()
        };
        vol.wait_empty(Duration::from_secs(600));
        // The threads let go of the device.
        sleep_ms(200);
        // Also soon after it is done: from then on it must not be undone.
        if self.rng.percent(50) {
            ctl.kill_soon(self.rng.below(2500), "正在恢复快照");
        }
        let command = format!("snapshot-restore {} {}", vol.name, snapshot.name);
        let begin = now();
        let result = ctl.engine.command(&command);
        match result {
            Ok(_) => {
                vol.becomes(ctl, &then);
                add(&ctl.counts.restores, 1);
                let secs = (now() - begin) as f64 / 1e9;
                ctl.event(format!("卷 {} 恢复到 {} 前的快照 {},用了 {secs:.1} 秒", vol.name, span(unix_secs() - snapshot.taken), snapshot.name));
            }
            Err(Failed::Refused(why)) => {
                ctl.failure_in(&vol.name, "恢复不成", format!("{}@{}:{why}", vol.name, snapshot.name), &[]);
                vol.has_new_device();
            }
            Err(Failed::Down) => {
                while !ctl.engine.wait_up(Duration::from_secs(1)) {
                    if ctl.is_stopping() {
                        return;
                    }
                }
                vol.has_new_device();
                match which(ctl, vol, &then) {
                    Some(true) => {
                        vol.becomes(ctl, &then);
                        add(&ctl.counts.restores, 1);
                        ctl.event(format!("恢复快照 {}@{} 的时候引擎没了,重启后是恢复好的样子", vol.name, snapshot.name));
                    }
                    Some(false) => {
                        ctl.event(format!("恢复快照 {}@{} 的时候引擎没了,重启后是恢复前的样子", vol.name, snapshot.name));
                        if let Err(e) = vol.recover(ctl, Why::Killed, ctl.last_down.load(Acquire)) {
                            ctl.failure_in(&vol.name, "引擎重启后卷不对", format!("{e:#}"), &[]);
                        }
                    }
                    None => {}
                }
            }
        }
        {
            let _vols = ctl.vols.write().unwrap();
            vol.is_restoring.store(false, Release);
            drop(closed);
        }
        // Look at all of it at once, and also after a crash in the meantime.
        for _ in 0..5 {
            if ctl.is_aside(&vol.name) || vol.check_all(ctl, 8) || ctl.is_stopping() {
                break;
            }
            ctl.engine.wait_up(Duration::from_secs(300));
        }
    }
}

/// After a restore of which nobody knows whether it was done: is the volume like `then`, or like
/// its model? `None`: neither, and that is reported.
fn which(ctl: &Ctl, vol: &Vol, then: &[u32]) -> Option<bool> {
    let now_words = vol.model.words();
    let differ: Vec<u64> = (0..vol.model.len())
        .filter(|at| {
            let (now, then) = (now_words[*at as usize].load(Acquire), then[*at as usize]);
            // A TRIM just before the crash can be undone. Then it reads as the snapshot does.
            let is_open = now & TRIMMED != 0 && now & VERSION == reads_as(then);
            now & STATE == IDLE && then & STATE == IDLE && reads_as(now) != reads_as(then) && !is_open
        })
        .collect();
    let mut rng = Rng::new(now());
    let (mut like_then, mut like_now) = (Vec::new(), Vec::new());
    let Ok(file) = vol.open(0) else {
        ctl.failure_in(&vol.name, "读不出来", format!("{} 恢复之后打不开", vol.name), &[]);
        return None;
    };
    let mut buf = Buf::new(4096);
    let len = vol.block as usize;
    for _ in 0..4000.min(differ.len()) {
        let at = *rng.pick(&differ);
        let lba = vol.place(at).0;
        if std::os::unix::fs::FileExt::read_exact_at(&file, &mut buf[..len], lba * len as u64).is_err() {
            ctl.failure_in(&vol.name, "读不出来", format!("{} 块 {lba} 恢复之后读不出来", vol.name), &[]);
            return None;
        }
        let is = |word: u32| vol.source.is(&buf[..len], lba, reads_as(word));
        match (is(then[at as usize]), is(now_words[at as usize].load(Acquire))) {
            (true, false) => like_then.push(lba),
            (false, true) => like_now.push(lba),
            // A TRIM just before can come back: that is for the recovery to judge.
            _ => {}
        }
    }
    if !like_then.is_empty() && !like_now.is_empty() {
        let text = format!(
            "{}:恢复到一半。{} 个块是快照的样子(如 {}),{} 个是恢复前的样子(如 {})",
            vol.name, like_then.len(), like_then[0], like_now.len(), like_now[0]
        );
        ctl.failure_in(&vol.name, "恢复只做了一半", text, &[]);
        return None;
    }
    Some(!like_then.is_empty())
}

pub fn read_words(path: &std::path::Path) -> std::io::Result<Vec<u32>> {
    let bytes = std::fs::read(path)?;
    Ok(bytes.chunks_exact(4).map(|b| u32::from_ne_bytes(b.try_into().unwrap())).collect())
}

/// Read all of the clone. Its model is what was found then.
fn resolve(ctl: &Ctl, vol: &Vol, snapshot: &Snapshot, clone: &Vol, moment: &Moment) -> bool {
    let block = vol.block as usize;
    let step = (1u64 << 20) / vol.block as u64;
    let len = vol.model.len();
    let next = AtomicU64::new(0);
    let is_bad = AtomicBool::new(false);
    // The last write that is in it, and the first that is not: when it was issued, and when it
    // returned.
    let last_in = Mutex::new((0u64, 0u64));
    let first_out = Mutex::new((u64::MAX, 0u64));
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                let mut buf = Buf::new(1 << 20);
                let mut file = None;
                let (mut newest, mut oldest) = ((0, 0), (u64::MAX, 0));
                loop {
                    let at = next.fetch_add(step, Relaxed);
                    if at >= len || is_bad.load(Relaxed) || ctl.is_stopping() {
                        break;
                    }
                    let n = step.min(len - at);
                    let bytes = n as usize * block;
                    let from = vol.place(at).0 * block as u64;
                    // However often the engine goes away.
                    let mut tries = 0;
                    loop {
                        if file.is_none() {
                            file = clone.open(0).ok();
                        }
                        let read = file.as_ref().map(|f| std::os::unix::fs::FileExt::read_exact_at(f, &mut buf[..bytes], from));
                        if matches!(read, Some(Ok(()))) {
                            break;
                        }
                        file = None;
                        if ctl.is_stopping() {
                            return;
                        }
                        let was_up = ctl.engine.is_up();
                        ctl.engine.wait_up(Duration::from_secs(1));
                        sleep_ms(200);
                        tries += usize::from(was_up);
                        if tries > 300 {
                            ctl.failure_in(&clone.name, "读不出来", format!("克隆 {} 偏移 {from}:{read:?}", clone.name), &[]);
                            is_bad.store(true, Relaxed);
                            return;
                        }
                    }
                    for i in 0..n {
                        let lba = vol.place(at + i).0;
                        let data = &buf[i as usize * block..][..block];
                        let word = moment.words[(at + i) as usize];
                        let is = |version| vol.source.is(data, lba, version);
                        if word & STATE == BAD {
                            clone.model.set(at + i, word);
                            continue;
                        }
                        let Some((word, sure)) = moment.settle(at + i, is) else {
                            let recs = moment.of(at + i);
                            let text = format!(
                                "快照 {}@{} 块 {lba}:开始建的时候是第 {} 版{},期间写了 {:?},克隆里读到:{}",
                                snapshot.volume, snapshot.name, word & VERSION,
                                if word & TRIMMED != 0 { "(已 TRIM)" } else { "" },
                                recs.iter().map(|r| r.3).collect::<Vec<_>>(), vol.source.explain(data, lba),
                            );
                            if !is_bad.swap(true, Relaxed) {
                                let place = ctl.engine.ask(&format!("chunklet-find-block {} {lba}", clone.name), Duration::from_secs(20));
                                let place = place.map_or_else(|e| e.to_string(), |lines| lines.join("\n"));
                                ctl.failure_in(&clone.name, "快照不对", text, &[("read.bin", data.to_vec()), ("place.json", place.into_bytes())]);
                            }
                            return;
                        };
                        clone.model.set(at + i, word);
                        if let Some(n) = sure {
                            let recs = moment.of(at + i);
                            for rec in &recs[..n] {
                                newest = newest.max((rec.1, lba));
                            }
                            for rec in &recs[n..] {
                                oldest = oldest.min((rec.2, lba));
                            }
                        }
                    }
                }
                let mut last = last_in.lock().unwrap();
                *last = (*last).max(newest);
                let mut first = first_out.lock().unwrap();
                *first = (*first).min(oldest);
            });
        }
    });
    if is_bad.load(Relaxed) || ctl.is_stopping() {
        return false;
    }
    let (last, first) = (*last_in.lock().unwrap(), *first_out.lock().unwrap());
    if last.0 > first.0 {
        let text = format!(
            "{}@{}:块 {} 的写入在快照里,块 {} 的不在,可是后者返回之后 {:.3} 毫秒前者才开始",
            snapshot.volume, snapshot.name, last.1, first.1, (last.0 - first.0) as f64 / 1e6
        );
        ctl.failure_in(&clone.name, "快照不是同一个时刻", text, &[]);
        return false;
    }
    add(&ctl.counts.snapshot_checked, 1);
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vol::Rec;

    fn rec(issued: u64, acked: u64, at: u64, versions: &[u32]) -> Rec {
        Rec { issued, acked, at, versions: versions.into() }
    }

    #[test]
    fn a_moment_knows_what_can_be_in_a_snapshot() {
        let recs = vec![
            rec(5, 8, 0, &[3, 3]),        // before it: is in it
            rec(9, 15, 1, &[4]),          // while it was taken
            rec(16, 17, 1, &[5]),         // the same block again
            rec(12, u64::MAX, 2, &[9]),   // never returned
            rec(11, 14, 3, &[0]),         // a TRIM
            rec(30, 31, 0, &[4]),         // after it: is not
        ];
        let moment = Moment::new(vec![2 | WRITING, 2, 8, 6, 7 | WRITING], 0, recs, (10, 20), false);
        let settle = |at, version: u32| moment.settle(at, |v| v == version);
        assert_eq!(settle(0, 3), Some((3, Some(0))));
        assert_eq!(settle(0, 2), None);
        assert_eq!(settle(0, 4), None);
        assert_eq!(settle(1, 3), Some((3, Some(0))));
        assert_eq!(settle(1, 4), Some((4, Some(1))));
        assert_eq!(settle(1, 5), Some((5, Some(2))));
        assert_eq!(settle(2, 8), Some((8, Some(0))));
        assert_eq!(settle(2, 9), Some((9, Some(1))));
        assert_eq!(settle(3, 6), Some((6, Some(0))));
        assert_eq!(settle(3, 0), Some((6 | TRIMMED, Some(1))));
        assert_eq!(settle(4, 7), Some((7, Some(0))));
        assert_eq!(settle(4, 8), Some((8, Some(0))));
        // Content that says nothing about the version.
        assert_eq!(moment.settle(1, |v| v >= 4), Some((5, None)));
    }
}
