//! The test itself: the volumes, the ends of the engine, and what comes when.

use std::fs::File;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::atomic::Ordering::*;
use std::sync::Arc;
use std::thread::{Builder, JoinHandle};
use std::time::Duration;

use anyhow::{Context, Result};

use crate::config::{Config, PREFIX};
use crate::ctl::{add, Client, Ctl, Why};
use crate::engine::run as run_program;
use crate::files::Files;
use crate::snaps::Round;
use crate::tasks;
use crate::util::{hash3, now, sleep_ms, span, unix_secs, Rng};
use crate::vol::{create, seed_of, start, Vol};

/// Alarms that say that something was lost.
const SERIOUS: [&str; 7] = [
    "DATA_DAMAGED", "LV2_WRITES_LOST", "LV2_UNREADABLE", "META_FENCED", "THREADS_PANICKED", "PARITY_UNRELIABLE",
    "META_DAMAGED",
];

/// One end of the engine and the start after it.
struct Cycle<'a> {
    why: Why,
    during: &'a str,
    /// Kill it once more while it starts, after so long.
    again_after_ms: Option<u64>,
    audit: bool,
    log_places: Vec<(std::path::PathBuf, u64)>,
}

fn cycle(ctl: &Arc<Ctl>, rng: &mut Rng, cycle: Cycle) {
    let begin = now();
    let what = match cycle.why {
        Why::Killed => "杀掉引擎",
        Why::Stopped => "正常停止引擎",
        Why::Died => "引擎自己没了",
    };
    let doing = ctl.doing("引擎", format!("{what}({})", cycle.during));
    let (vols, clients) = {
        let vols = ctl.vols.write().unwrap();
        ctl.engine.set_down();
        (vols.clone(), ctl.clients.read().unwrap().clone())
    };
    ctl.engine.forgive();
    let result = match cycle.why {
        Why::Killed => ctl.engine.kill(),
        Why::Stopped => ctl.engine.stop(),
        Why::Died => Ok(()),
    };
    if let Err(e) = result {
        ctl.failure("引擎停不下来", format!("{e:#}"), &[]);
    }
    let down = now();
    ctl.last_down.store(down, Release);
    let closed: Vec<_> = vols.iter().map(|vol| vol.close()).collect();
    std::thread::scope(|s| {
        for client in &clients {
            s.spawn(|| client.went_down());
        }
    });
    for vol in &vols {
        // A volume that is being restored waits for its own.
        if !vol.wait_empty(Duration::from_secs(180)) {
            ctl.failure("IO 不返回", format!("{}:引擎没了 3 分钟,还有 IO 没有返回", vol.name), &[]);
            vol.wait_empty(Duration::from_secs(3600));
        }
    }
    let mut notes = Vec::new();
    if !cycle.log_places.is_empty() {
        let n = tasks::damage_log(&cycle.log_places, rng);
        ctl.expect(&["LV2_COPY_DAMAGED"], 400 * 86400);
        notes.push(format!("日志的一份拷贝弄坏了 {n} 处"));
    }
    if cycle.audit {
        doing.now("引擎停着,审计元数据");
        audit(ctl);
    }
    if let Some(ms) = cycle.again_after_ms {
        // From the moment that there is a process.
        let until = now() + 60_000_000_000;
        while ctl.engine.pid_now() == 0 && now() < until {
            if cycle.why == Why::Stopped {
                let _ = crate::engine::system("systemctl", &["start", "--no-block", &ctl.config.engine.unit]);
            }
            sleep_ms(200);
        }
        sleep_ms(ms);
        if ctl.engine.pid_now() > 0 && ctl.engine.kill().is_ok() {
            add(&ctl.counts.kills_in_start, 1);
            notes.push(format!("启动 {:.1} 秒的时候又杀了一次", ms as f64 / 1000.0));
        }
        sleep_ms(500);
    }
    doing.now("引擎正在启动");
    let took = loop {
        match ctl.engine.start() {
            Ok(took) => break took,
            Err(e) => {
                ctl.failure("引擎起不来", format!("{e:#}"), &[]);
                if ctl.is_stopping() {
                    return;
                }
                let _ = ctl.engine.kill();
                sleep_ms(5000);
            }
        }
    };
    doing.now("核对重启前最后的写入");
    let before = ctl.counts.sums();
    std::thread::scope(|s| {
        for vol in vols.iter().filter(|v| !v.is_restoring.load(Acquire) && !ctl.is_aside(&v.name)) {
            s.spawn(move || {
                if let Err(e) = vol.recover(ctl, cycle.why, down) {
                    ctl.failure_in(&vol.name, "引擎重启后卷不对", format!("{e:#}"), &[]);
                }
            });
        }
    });
    ctl.engine.set_up();
    drop(closed);
    std::thread::scope(|s| {
        for client in &clients {
            s.spawn(|| client.came_back(ctl, cycle.why));
        }
    });
    let after = ctl.counts.sums();
    let count = match cycle.why {
        Why::Killed => &ctl.counts.kills,
        Why::Stopped => &ctl.counts.stops,
        Why::Died => &ctl.counts.deaths,
    };
    add(count, 1);
    add(&ctl.counts.start_ms_sum, took.as_millis() as u64);
    ctl.counts.start_ms_max.fetch_max(took.as_millis() as u64, Relaxed);
    ctl.state.lock().unwrap().last_kill = unix_secs();
    let notes = if notes.is_empty() { String::new() } else { format!(",{}", notes.join(",")) };
    ctl.event(format!(
        "{what}({}{notes}):{:.1} 秒后重新可用。没返回的写入 {} 块(新 {} / 旧 {}),最后 {} 次写入都在,TRIM 退回 {} 块,前后共 {}",
        cycle.during, took.as_secs_f64(), after.unsettled - before.unsettled, after.came_new - before.came_new,
        after.stayed_old - before.stayed_old, after.last_writes - before.last_writes,
        after.trims_undone - before.trims_undone, span((now() - begin) / 1_000_000_000),
    ));
    ctl.save();
}

/// The engine is stopped: is there anything that counts as free and is not, and is all of the
/// metadata reachable?
fn audit(ctl: &Ctl) {
    let number = |text: &str, before: &str| -> Option<u64> {
        let rest = &text[text.find(before)? + before.len()..];
        rest.split(|c: char| !c.is_ascii_digit()).next()?.parse().ok()
    };
    let run = |args: &[&str], judge: &dyn Fn(&str) -> std::result::Result<String, String>| {
        let begin = now();
        let answer = ctl.engine.offline(args);
        if let Ok((_, text)) = &answer {
            let name = format!("audit-{}-{}.txt", unix_secs(), args[0]);
            let _ = std::fs::write(ctl.config.run_dir.join(name), text);
        }
        match answer {
            Ok((is_ok, text)) => match judge(&text) {
                Ok(what) if is_ok => ctl.event(format!("{}:{what},用了 {}", args[0], span((now() - begin) / 1_000_000_000))),
                Ok(what) | Err(what) => {
                    let last: String = text.lines().rev().take(3).map(|l| l.chars().take(300).collect::<String>()).collect::<Vec<_>>().join(" | ");
                    ctl.failure("元数据审计", format!("{}:{what}。{last}", args[0]), &[("audit.txt", text.into_bytes())]);
                }
            },
            Err(e) => ctl.warn(format!("{}: {e:#}", args[0])),
        }
    };
    run(&["metadb-rc-repair", "--dry-run"], &|text| match (number(text, "pbas="), number(text, "under=")) {
        (Some(blocks), Some(0)) => Ok(format!("{blocks} 个块的引用计数没有一个偏少")),
        (_, Some(n)) => Err(format!("{n} 个块的引用计数偏少,还在用就会被回收")),
        _ => Err("看不懂它的回答".into()),
    });
    if ctl.config.limits.audits_pages {
        run(&["metadb-verify"], &|text| {
            let Some(orphans) = number(text, "\norphans: ") else { return Err("看不懂它的回答".into()) };
            // Those from before the test are nobody's fault now.
            let before = ctl.state.lock().unwrap().orphans.replace(orphans);
            match before {
                Some(before) if orphans > before => Err(format!("漏掉的元数据页从 {before} 个变成 {orphans} 个")),
                _ => Ok(format!("元数据页都对,漏掉的 {orphans} 个")),
            }
        });
    }
    add(&ctl.counts.audits, 1);
}

/// Kills and stops, by plan, on request, and by accident.
fn keeper(ctl: Arc<Ctl>) {
    let mut rng = Rng::new(hash3(ctl.config.seed, unix_secs(), 1));
    let every = ctl.config.every.clone();
    let begin = now();
    let minutes = |rng: &mut Rng, mean: f64| match mean > 0.0 {
        true => now() + (rng.wait_secs(mean * 60.0) * 1e9) as u64,
        false => u64::MAX,
    };
    // Which TRIMs were just before the start of this program is not known.
    let settles = ctl.config.limits.trim_settles_secs * 1_000_000_000;
    let mut kill = minutes(&mut rng, every.kill).max(begin + settles);
    let mut stop = minutes(&mut rng, every.stop).max(begin + settles);
    // Kills that follow within seconds. The metadata has no checkpoint in between, so that the
    // same log is replayed each time, with more in it.
    let mut in_a_row = 0;
    let started = ctl.state.lock().unwrap().started;
    let hours = |h: f64| started + (h * 3600.0) as u64;
    let mut audits: Vec<u64> = ctl.config.at_hours.audit.iter().map(|h| hours(*h)).filter(|t| *t > unix_secs()).collect();
    while !ctl.is_stopping() {
        sleep_ms(50);
        // Did it end by itself?
        let pid = ctl.engine.pid.load(Acquire);
        if !Path::new(&format!("/proc/{pid}")).exists() {
            let log = ctl.engine.log_since(unix_secs() - 120);
            ctl.failure("引擎自己没了", format!("进程 {pid} 不在了,没有人杀它"), &[("last.log", log.into_bytes())]);
            cycle(&ctl, &mut rng, Cycle { why: Why::Died, during: "", again_after_ms: None, audit: false, log_places: vec![] });
            continue;
        }
        let wish = {
            let mut wish = ctl.kill_at.lock().unwrap();
            if wish.as_ref().is_some_and(|(at, _)| *at <= now()) { wish.take() } else { None }
        };
        if ctl.engine.is_spared() {
            continue;
        }
        if let Some((_, during)) = wish {
            cycle(&ctl, &mut rng, Cycle { why: Why::Killed, during: &during, again_after_ms: None, audit: false, log_places: vec![] });
            continue;
        }
        if now() >= kill {
            in_a_row = match in_a_row {
                0 if rng.percent(25) => rng.between(1, 5),
                n => u64::saturating_sub(n, 1),
            };
            let places = if rng.percent(35) { tasks::places_in_log(&ctl, &mut rng, 300) } else { Vec::new() };
            let again_after_ms = rng.percent(35).then(|| rng.below(12_000));
            cycle(&ctl, &mut rng, Cycle { why: Why::Killed, during: "正常读写中", again_after_ms, audit: false, log_places: places });
            kill = match in_a_row {
                0 => minutes(&mut rng, every.kill),
                _ => now() + rng.below(8000) * 1_000_000,
            };
        } else if now() >= stop {
            stop = minutes(&mut rng, every.stop);
            let again_after_ms = rng.percent(20).then(|| rng.below(12_000));
            cycle(&ctl, &mut rng, Cycle { why: Why::Stopped, during: "正常读写中", again_after_ms, audit: false, log_places: vec![] });
        } else if audits.first().is_some_and(|at| *at <= unix_secs()) {
            audits.remove(0);
            cycle(&ctl, &mut rng, Cycle { why: Why::Stopped, during: "审计", again_after_ms: None, audit: true, log_places: vec![] });
        }
    }
}

/// Status, IO errors, IO that hangs, and what the kernel says.
fn watcher(ctl: Arc<Ctl>) {
    let mut last = 0;
    let mut reported = std::collections::BTreeMap::<String, u64>::new();
    let mut stalled = false;
    while !ctl.is_stopping() {
        sleep_ms(1000);
        let settled = now().saturating_sub(20_000_000_000);
        let errors: Vec<_> = {
            let mut errors = ctl.io_errors.lock().unwrap();
            let (old, new) = std::mem::take(&mut *errors).into_iter().partition(|e| e.at < settled);
            *errors = new;
            old
        };
        // Those of an engine that has gone since are its end.
        let real: Vec<_> = errors.iter().filter(|e| ctl.engine.is_up() && e.epoch == ctl.engine.epoch()).collect();
        let mut volumes = std::collections::BTreeMap::<&str, Vec<_>>::new();
        for error in &real {
            volumes.entry(&error.volume).or_default().push(error);
        }
        for (volume, errors) in volumes {
            let (first, n) = (errors[0], errors.len());
            let error = std::io::Error::from_raw_os_error(first.errno);
            ctl.failure_in(volume, "IO 出错", format!("{volume} {}:{error}。20 秒内共 {n} 次,引擎一直在运行", first.what), &[]);
        }
        let oldest = ctl.vols.read().unwrap().iter().map(|v| (v.oldest_io(), v.name.clone())).max();
        if let Some((secs, name)) = oldest {
            let is_long = secs > ctl.config.limits.stall_secs && ctl.engine.is_up() && ctl.may_be_full.load(Relaxed) == 0;
            if is_long && !stalled {
                ctl.failure("IO 太慢", format!("{name} 有一个 IO {secs} 秒没有返回"), &[]);
            }
            stalled = is_long;
        }
        if unix_secs() < last + 30 {
            continue;
        }
        last = unix_secs();
        if !ctl.engine.is_up() {
            ctl.save();
            continue;
        }
        let Ok(status) = ctl.engine.status() else { continue };
        for (alarm, says) in &status.alarms {
            let is_known = reported.get(alarm).is_some_and(|at| *at + 6 * 3600 > unix_secs());
            if ctl.is_expected(alarm) || is_known || !ctl.engine.is_up() {
                continue;
            }
            reported.insert(alarm.clone(), unix_secs());
            if SERIOUS.contains(&alarm.as_str()) {
                ctl.failure("引擎报警", format!("{alarm}: {says}"), &[]);
            } else {
                ctl.warn(format!("引擎报警 {alarm}: {says}"));
            }
        }
        let pid = ctl.engine.pid.load(Acquire);
        let rss = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
        let rss = rss.lines().find_map(|l| l.strip_prefix("VmRSS:")?.trim().split(' ').next()?.parse::<f64>().ok()).unwrap_or(0.0);
        let mut state = ctl.state.lock().unwrap();
        let mut set = |name: &str, value: String| state.engine.insert(name.into(), value);
        set("free_gib", format!("{:.0}", status.free_gib()));
        set("rss_gib", format!("{:.1}", rss / 1048576.0));
        set("pid", pid.to_string());
        set("alarms", status.alarms.keys().cloned().collect::<Vec<_>>().join(" "));
        for (name, line, key) in [
            ("log_fill_pct", "buffer_fill_pct:", "buffer_fill_pct: "),
            ("repaired", "lv3_damage", "units_repaired="),
        ] {
            if let Some(value) = status.number(line, key) {
                set(name, value.to_string());
            }
        }
        drop(state);
        ctl.save();
    }
}

/// How fast the volumes may go, and how that changes.
fn feeder(ctl: Arc<Ctl>, files: Vec<Arc<Files>>) {
    let mut rng = Rng::new(hash3(ctl.config.seed, unix_secs(), 2));
    let mut last = now();
    let mut weather_until = 0;
    let idle = ctl.config.every.idle;
    let next_idle = |rng: &mut Rng| match idle > 0.0 {
        true => now() + (rng.wait_secs(idle * 60.0) * 1e9) as u64,
        false => u64::MAX,
    };
    let mut idle_at = next_idle(&mut rng);
    while !ctl.is_stopping() {
        sleep_ms(10);
        let t = now();
        if t > weather_until {
            let percent = match t > idle_at {
                true => {
                    idle_at = next_idle(&mut rng);
                    0
                }
                false => *rng.weighted(&[(25, 40), (40, 100), (20, 200), (10, 100_000), (5, 5)]),
            };
            let secs = if percent == 0 { 1200.0 } else { rng.wait_secs(ctl.config.every.weather * 60.0).clamp(20.0, 3600.0) };
            weather_until = t + (secs * 1e9) as u64;
            ctl.weather.store(percent, Relaxed);
        }
        let percent = u64::from(ctl.weather.load(Relaxed));
        let ns = (t - last).min(200_000_000);
        last = t;
        let bytes = |mib_s: u64| (mib_s << 20) as f64 * ns as f64 / 1e9 * percent as f64 / 100.0;
        for vol in ctl.vols.read().unwrap().iter() {
            let rate = vol.load.mib_s << 20;
            vol.feed(bytes(vol.load.mib_s) as i64, (rate / 2).max(16 << 20) as i64);
        }
        for files in &files {
            files.feed(bytes(files.mib_s()) as i64);
        }
    }
}

/// Every `mean` minutes on average, not before the last one is done.
fn repeat(ctl: &Arc<Ctl>, name: &str, mean: f64, mut act: impl FnMut(&Arc<Ctl>, &mut Rng) + Send + 'static) -> Option<JoinHandle<()>> {
    if mean <= 0.0 {
        return None;
    }
    let (ctl, name) = (ctl.clone(), name.to_string());
    let salt = seed_of(4, &name);
    let thread = Builder::new().name(name).spawn(move || {
        let mut rng = Rng::new(hash3(ctl.config.seed, unix_secs(), salt));
        while ctl.sleep(rng.wait_secs(mean * 60.0)) {
            act(&ctl, &mut rng);
        }
    });
    Some(thread.unwrap())
}

fn at_hours(ctl: &Arc<Ctl>, name: &str, hours: &[f64], mut act: impl FnMut(&Arc<Ctl>, &mut Rng) + Send + 'static) -> Option<JoinHandle<()>> {
    let started = ctl.state.lock().unwrap().started;
    let times: Vec<u64> = hours.iter().map(|h| started + (h * 3600.0) as u64).filter(|t| *t > unix_secs()).collect();
    if times.is_empty() {
        return None;
    }
    let ctl = ctl.clone();
    let salt = seed_of(5, name);
    let thread = Builder::new().name(name.into()).spawn(move || {
        let mut rng = Rng::new(hash3(ctl.config.seed, unix_secs(), salt));
        for time in times {
            if !ctl.sleep(time.saturating_sub(unix_secs()) as f64) {
                return;
            }
            act(&ctl, &mut rng);
        }
    });
    Some(thread.unwrap())
}

/// The volumes of the settings: those of the last run, or new ones.
fn volumes(ctl: &Arc<Ctl>) -> Result<Vec<Arc<Vol>>> {
    let there = ctl.engine.volumes().map_err(|e| anyhow::anyhow!("{e}"))?;
    let saved = ctl.state.lock().unwrap().volumes.clone();
    let model_of = |name: &str| ctl.config.model_dir.join(format!("{name}.model")).exists();
    let mut vols = Vec::new();
    for config in ctl.config.volume.iter().filter(|config| !ctl.is_aside(&config.name)) {
        let seed = seed_of(ctl.config.seed, &config.name);
        let old = there.iter().find(|v| v.name == config.name);
        let known = saved.iter().find(|s| s.name == config.name && old.is_some_and(|o| o.uuid == s.uuid));
        let mut vol = match (old, known) {
            (Some(old), Some(saved)) if model_of(&config.name) => {
                let vol = Vol::new(ctl, config, &old.uuid, seed, Some(saved))?;
                anyhow::ensure!(vol.size == old.size, "{} 的大小和设置里的不一样", config.name);
                ctl.event(format!("卷 {} 接着上次的继续", config.name));
                vol
            }
            (old, _) => {
                if old.is_some() {
                    ctl.event(format!("卷 {} 是以前的测试留下的,不知道里面应该是什么,删掉重建", config.name));
                    drop_snapshots(ctl, &config.name)?;
                    ctl.delete_volume(&config.name);
                }
                ctl.state.lock().unwrap().snapshots.retain(|s| s.volume != config.name);
                create(ctl, config, seed).map_err(|e| anyhow::anyhow!("{}: {e}", config.name))?
            }
        };
        vol.is_kept = true;
        vols.push(Arc::new(vol));
    }
    Ok(vols)
}

fn drop_snapshots(ctl: &Ctl, volume: &str) -> Result<()> {
    let all = ctl.engine.snapshots().map_err(|e| anyhow::anyhow!("{e}"))?;
    for (_, name) in all.iter().filter(|(v, n)| v == volume && !ctl.is_aside(&format!("{v}@{n}"))) {
        ctl.engine.command(&format!("snapshot-delete {volume} {name}")).map_err(|e| anyhow::anyhow!("{e}"))?;
    }
    Ok(())
}

fn drop_volumes(ctl: &Ctl, keep: impl Fn(&str) -> bool) -> Result<()> {
    for vol in ctl.engine.volumes().map_err(|e| anyhow::anyhow!("{e}"))? {
        if vol.name.starts_with(PREFIX) && !keep(&vol.name) && !ctl.is_aside(&vol.name) {
            drop_snapshots(ctl, &vol.name)?;
            ctl.delete_volume(&vol.name);
        }
    }
    Ok(())
}

/// Volumes of this test that nothing is known of: clones, temporary ones.
fn clean(ctl: &Ctl, keep: impl Fn(&str) -> bool) -> Result<()> {
    let mounts = ctl.config.mount_dir.to_string_lossy();
    let _ = run_program(Path::new("sh"), &["-c", "for m in \"$1\"/*/; do umount \"$m\" 2>/dev/null; done", "sh", &mounts], Duration::from_secs(300));
    drop_volumes(ctl, keep)?;
    // Snapshots of which nobody knows what they should have in them.
    let known = ctl.state.lock().unwrap().snapshots.clone();
    let is_known = |v: &str, n: &str| known.iter().any(|s| s.volume == v && s.name == n && s.is_exact && s.file.exists());
    let all = ctl.engine.snapshots().map_err(|e| anyhow::anyhow!("{e}"))?;
    let is_aside = |v: &str, n: &str| ctl.is_aside(v) || ctl.is_aside(&format!("{v}@{n}"));
    for (volume, name) in all.iter().filter(|(v, n)| v.starts_with(PREFIX) && !is_known(v, n) && !is_aside(v, n)) {
        ctl.engine.command(&format!("snapshot-delete {volume} {name}")).map_err(|e| anyhow::anyhow!("{e}"))?;
    }
    ctl.state.lock().unwrap().snapshots.retain(|s| all.iter().any(|(v, n)| *v == s.volume && *n == s.name));
    Ok(())
}

/// A second run with the same directory would take the file systems of the first one away.
fn lock_mounts(dir: &Path) -> Result<File> {
    std::fs::create_dir_all(dir)?;
    let file = File::create(dir.join("lock"))?;
    // SAFETY: the descriptor is that of `file`.
    let is_free = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0;
    anyhow::ensure!(is_free, "另一个测试正在用 {},给这一个另设 mount_dir", dir.display());
    Ok(file)
}

pub fn run(config: Config) -> Result<()> {
    let _mounts = lock_mounts(&config.mount_dir)?;
    let ctl = Arc::new(Ctl::new(config)?);
    let is_new = {
        let mut state = ctl.state.lock().unwrap();
        anyhow::ensure!(state.phase != "halted" && state.phase != "finished", "上次的测试已经结束({}),要重新开始先删掉 {}", state.phase, ctl.config.run_dir.display());
        let is_new = state.started == 0;
        if is_new {
            state.started = unix_secs();
        }
        // It may have been given more time.
        state.ends = state.started + (ctl.config.hours * 3600.0) as u64;
        state.phase = "running".into();
        is_new
    };
    crate::catch_signals(&ctl);
    ctl.engine.start().context("引擎")?;
    ctl.engine.set_up();
    ctl.event(if is_new { "测试开始" } else { "测试程序重新启动,接着上次的继续" });
    let kept: Vec<String> = ctl.config.volume.iter().map(|v| v.name.clone()).collect();
    clean(&ctl, |name| kept.iter().any(|k| k == name))?;
    if is_new {
        let free = ctl.engine.status().map_or(0.0, |s| s.free_gib());
        ctl.state.lock().unwrap().first_free_gib = free;
    }
    let vols = volumes(&ctl)?;
    for vol in &vols {
        // What this program did when it ended is not known any more; after some seconds it is.
        if !vol.model.unsettled(256).is_empty() {
            sleep_ms(3000);
            vol.recover(&ctl, Why::Stopped, now())?;
        }
        vol.base.store(ctl.new_base(), Release);
        vol.is_set_up.store(true, Release);
        anyhow::ensure!(ctl.register(vol), "stopped");
    }
    ctl.save();
    if ctl.config.limits.others_samples > 0 && ctl.config.every.others_check > 0.0 {
        tasks::others(&ctl);
    }
    let mut files = Vec::new();
    for config in ctl.config.files.iter().filter(|config| !ctl.is_aside(&config.name)) {
        let one = Files::create(&ctl, config).with_context(|| config.name.clone())?;
        ctl.clients.write().unwrap().push(one.clone());
        files.push(one);
    }
    let mut threads: Vec<JoinHandle<()>> = vols.iter().flat_map(|vol| start(&ctl, vol, true)).collect();
    let named = |name: &str| Builder::new().name(name.into());
    for one in &files {
        for i in 0..one.threads() {
            let (one, ctl) = (one.clone(), ctl.clone());
            threads.push(named(one.name()).spawn(move || one.worker(ctl, i))?);
        }
    }
    {
        let (ctl, files) = (ctl.clone(), files.clone());
        threads.push(named("feeder").spawn(move || feeder(ctl, files))?);
    }
    for (name, act) in [("keeper", keeper as fn(Arc<Ctl>)), ("watcher", watcher)] {
        let ctl = ctl.clone();
        threads.push(named(name).spawn(move || act(ctl))?);
    }
    let every = ctl.config.every.clone();
    for i in 0..2 {
        threads.extend(repeat(&ctl, &format!("snapshots{i}"), every.snapshot * 2.0, |ctl, rng| {
            let vols = ctl.kept();
            if !vols.is_empty() {
                Round { ctl, rng: Rng::new(rng.next()) }.go(rng.pick(&vols));
            }
        }));
    }
    threads.extend(repeat(&ctl, "restore", every.restore, |ctl, rng| {
        // A volume must not change under what is damaged now, or while a disk is away.
        while ctl.engine.is_spared() {
            if !ctl.sleep(1.0) {
                return;
            }
        }
        let has = |vol: &Arc<Vol>| ctl.state.lock().unwrap().snapshots.iter().any(|s| s.volume == vol.name && s.is_exact);
        let vols: Vec<_> = ctl.kept().into_iter().filter(has).collect();
        if !vols.is_empty() {
            Round { ctl, rng: Rng::new(rng.next()) }.restore(rng.pick(&vols));
        }
    }));
    threads.extend(repeat(&ctl, "temporary", every.temporary_volume, tasks::temporary_volume));
    threads.extend(repeat(&ctl, "damage", every.damage, |ctl, rng| tasks::damage(ctl, rng)));
    threads.extend(repeat(&ctl, "meta-damage", every.metadata_damage, |ctl, rng| tasks::metadata_damage(ctl, rng)));
    threads.extend(repeat(&ctl, "switch", every.switch, |ctl, rng| tasks::switch(ctl, rng)));
    threads.extend(repeat(&ctl, "others", every.others_check, |ctl, _| tasks::others(ctl)));
    {
        let files = files.clone();
        if !files.is_empty() {
            threads.extend(repeat(&ctl, "file-snapshot", every.file_snapshot, move |ctl, rng| {
                let one = rng.pick(&files);
                if let Err(e) = one.snapshot_round(ctl) {
                    ctl.warn(format!("{} 的快照没有做完:{e:#}", one.name()));
                }
            }));
        }
    }
    let hours = ctl.config.at_hours.clone();
    threads.extend(at_hours(&ctl, "disk", &hours.disk_removal, |ctl, rng| tasks::disk_removal(ctl, rng)));
    threads.extend(at_hours(&ctl, "full", &hours.full, tasks::fill));
    let mut side = Vec::new();
    for test in &ctl.config.side_test {
        for i in 0..test.at_once {
            let (ctl, test) = (ctl.clone(), test.clone());
            side.push(named("side").spawn(move || tasks::side_test(&ctl, &test, i))?);
        }
    }

    let ends = ctl.state.lock().unwrap().ends;
    while !ctl.is_stopping() && unix_secs() < ends {
        sleep_ms(500);
    }
    let is_at_end = !ctl.is_stopping();
    let is_halted = ctl.state.lock().unwrap().phase == "halted";
    ctl.stop.store(true, Release);
    ctl.event(if is_at_end { "时间到了,停止读写,做最后的核对" } else { "停止" });
    for thread in threads {
        if thread.join().is_err() {
            ctl.warn("测试程序的一个线程出错退出,见它的日志");
        }
    }
    if is_at_end && !is_halted {
        ctl.stop.store(false, Release);
        ctl.state.lock().unwrap().phase = "finishing".into();
        finish(&ctl, &vols, &files);
        ctl.state.lock().unwrap().phase = "finished".into();
        ctl.stop.store(true, Release);
    } else {
        for one in &files {
            one.went_down();
        }
    }
    ctl.save();
    Ok(())
}

/// Nobody writes any more: read all, stop and start, read all, and give everything back.
fn finish(ctl: &Arc<Ctl>, vols: &[Arc<Vol>], files: &[Arc<Files>]) {
    let doing = ctl.doing("收尾", "读出所有数据核对");
    let all = |ctl: &Ctl| {
        for vol in vols.iter().filter(|vol| !ctl.is_aside(&vol.name)) {
            match vol.check_whole(ctl, 16) {
                Ok(_) => {}
                Err(e) => ctl.failure_in(&vol.name, "引擎重启后卷不对", format!("{e:#}"), &[]),
            }
            vol.check_between(ctl, 2000);
        }
    };
    all(ctl);
    for one in files {
        one.finish(ctl);
    }
    ctl.clients.write().unwrap().clear();
    // What was going on when the time was over left clones behind.
    if let Err(e) = drop_volumes(ctl, |name| vols.iter().any(|v| v.name == name) || files.iter().any(|f| f.name() == name)) {
        ctl.warn(format!("留下的克隆没有删掉:{e:#}"));
    }
    doing.now("正常停止,审计元数据,再启动");
    let mut rng = Rng::new(9);
    cycle(ctl, &mut rng, Cycle { why: Why::Stopped, during: "收尾", again_after_ms: None, audit: true, log_places: vec![] });
    doing.now("重启之后再读一遍");
    all(ctl);
    let mut round = Round { ctl, rng };
    let snapshots = ctl.state.lock().unwrap().snapshots.clone();
    for snapshot in snapshots.into_iter().filter(|s| !ctl.is_aside(&s.volume)) {
        if let Some(vol) = vols.iter().find(|v| v.name == snapshot.volume) {
            doing.now(format!("核对快照 {}@{}", snapshot.volume, snapshot.name));
            round.check_again(vol, &snapshot);
        }
        round.delete(&snapshot);
    }
    if ctl.config.every.others_check > 0.0 {
        tasks::others(ctl);
    }
    doing.now("删掉测试的卷,看空间有没有全部回来");
    let names: Vec<String> = vols.iter().map(|v| v.name.clone()).chain(files.iter().map(|f| f.name().to_string())).collect();
    ctl.vols.write().unwrap().clear();
    for name in names {
        ctl.delete_volume(&name);
    }
    let first = ctl.state.lock().unwrap().first_free_gib;
    let mut free = 0.0;
    for _ in 0..120 {
        ctl.sleep(15.0);
        free = ctl.engine.status().map_or(free, |s| s.free_gib());
        if free > first - 2.0 {
            break;
        }
    }
    let text = format!("开始时空闲 {first:.1} GiB,删掉测试的卷之后 {free:.1} GiB");
    let left: Vec<String> = ctl.state.lock().unwrap().aside.keys().cloned().collect();
    if !left.is_empty() {
        ctl.event(format!("{text}。出过错的留着没有删:{}", left.join("、")));
    } else if free < first - 20.0 {
        ctl.failure("空间没有全部回来", text, &[]);
    } else {
        ctl.event(text);
    }
    ctl.event(format!("测试结束,失败 {} 个", ctl.failures()));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_runs_do_not_share_a_mount_directory() {
        let dir = std::env::temp_dir().join(format!("onyx-longrun-mounts-{}", std::process::id()));
        let first = lock_mounts(&dir).unwrap();
        assert!(lock_mounts(&dir).is_err());
        drop(first);
        lock_mounts(&dir).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
