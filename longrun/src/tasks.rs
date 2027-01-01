//! What else happens to the engine and its disks while the volumes are under load.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::ops::Range;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering::*};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::config::{Load, Pattern, SideTest, VolumeConfig, PREFIX};
use crate::content::{Mix, Source};
use crate::ctl::{add, Ctl};
use crate::engine::{device, run_unless, system, Failed, Status};
use crate::model::{IDLE, STATE, TRIMMED, VERSION};
use crate::util::{hash3, now, sleep_ms, span, unix_secs, Buf, Rng};
use crate::vol::{create, start, Vol};

fn wait_up(ctl: &Ctl) -> bool {
    while !ctl.is_stopping() {
        if ctl.engine.wait_up(Duration::from_secs(1)) {
            return true;
        }
    }
    false
}

/// `None` if the test ends before there is one.
fn status(ctl: &Ctl) -> Option<Status> {
    while wait_up(ctl) {
        if let Ok(status) = ctl.engine.status() {
            return Some(status);
        }
        sleep_ms(300);
    }
    None
}

// Volumes that come and go.

/// A new volume has nothing in it, whatever was in its blocks before, and also when one of the
/// same name was there just now.
pub fn temporary_volume(ctl: &Arc<Ctl>, rng: &mut Rng) {
    let name = format!("{PREFIX}tmp{}", rng.below(4));
    let doing = ctl.doing("临时卷", format!("{name} 建卷"));
    for round in 0..rng.between(1, 3) {
        if !wait_up(ctl) {
            return;
        }
        let gib = rng.between(1, ctl.config.limits.temporary_gib.max(1)) as f64;
        let patterns = [Pattern::Even, Pattern::Hot, Pattern::Streams];
        let config = VolumeConfig {
            name: name.clone(),
            size_gib: gib,
            compression: rng.pick(&["lz4", "zstd", "none"]).to_string(),
            block: 4096,
            used_gib: None,
            mix: Mix::default(),
            load: Load {
                threads: rng.between(1, 12) as usize,
                mib_s: rng.between(50, 800),
                read_pct: 30,
                trim_pct: rng.below(6) as u32,
                sizes: vec![(1, 4.0), (1, 16.0), (2, 64.0), (1, 256.0), (1, 1024.0)],
                pattern: *rng.pick(&patterns),
                sync_pct: 10,
            },
        };
        let seed = hash3(ctl.config.seed, now(), 77);
        let vol = match create(ctl, &config, seed) {
            Ok(vol) => Arc::new(vol),
            // It may be there or not.
            Err(Failed::Down) => {
                if !wait_up(ctl) || !ctl.engine.volumes().is_ok_and(|all| all.iter().any(|v| v.name == name)) {
                    return;
                }
                ctl.delete_volume(&name);
                return;
            }
            Err(Failed::Refused(why)) => {
                ctl.failure("卷建不成", format!("{name}:{why}"), &[]);
                return;
            }
        };
        let finish = |vol: &Vol| {
            if ctl.delete_volume(&vol.name) {
                let _ = fs::remove_file(vol.model_path(ctl));
            }
        };
        let whole = |what: &str| match vol.check_whole(ctl, 8) {
            Ok(_) => !ctl.is_aside(&vol.name),
            Err(e) => {
                ctl.failure_in(&vol.name, "临时卷不对", format!("{what}:{e:#}"), &[]);
                false
            }
        };
        doing.now(format!("{name} 新卷读出来应该全是零"));
        if !whole("新卷") {
            return finish(&vol);
        }
        doing.now(format!("{name}({gib} GiB)读写"));
        vol.base.store(ctl.new_base(), Release);
        if ctl.register(&vol) {
            let threads = start(ctl, &vol, false);
            if round > 0 && rng.percent(50) {
                // The log still has writes of the volume that had this name before.
                ctl.kill_soon(rng.between(500, 15_000), "刚建了同名的卷");
            }
            ctl.sleep(rng.between(60, 480) as f64);
            vol.ends.store(true, Release);
            threads.into_iter().for_each(|thread| drop(thread.join()));
            ctl.unregister(&vol);
        }
        doing.now(format!("{name} 核对后删除"));
        if whole("写过之后") && rng.percent(40) {
            // All of it at once.
            let mut hand = crate::vol::Hand::new(1);
            let mut at = 0;
            while at < vol.model.len() && ctl.engine.is_up() {
                let n = (vol.model.len() - at).min(1 << 20) as u32;
                vol.trim(ctl, &mut hand, at, n);
                at += u64::from(n);
            }
            whole("整卷 TRIM 之后");
        }
        if rng.percent(15) {
            ctl.kill_soon(rng.below(2500), "正在删临时卷");
        }
        finish(&vol);
        add(&ctl.counts.temporaries, 1);
        if round == 0 {
            ctl.event(format!("临时卷 {name}({gib} GiB,{})写入、核对、删除完成", config.compression));
        }
        if ctl.is_stopping() {
            return;
        }
    }
}

// Disks that give back something else than what was written.

#[derive(Clone)]
struct Place {
    disk: PathBuf,
    offset: u64,
    is_it: bool,
    is_parity: bool,
}

/// Something that was damaged, and that no read has to find.
pub struct Left {
    place: Place,
    /// What is there until it is repaired.
    now: Vec<u8>,
    vol: String,
    lba: u64,
    pba: Value,
    /// In a stripe that had another damage, which was found. The engine looks at the rest of it
    /// after that, but not if it was killed before.
    is_second: bool,
    since: u64,
}

impl Left {
    fn is_repaired(&self) -> bool {
        read_disk(&self.place).is_ok_and(|now| now != self.now)
    }
}

/// Of each block of a unit, or of an LD.
fn places(found: &Value) -> Vec<Vec<Place>> {
    let place = |p: &Value| {
        Some(Place {
            disk: p["disk"].as_str()?.into(),
            offset: p["offset"].as_u64()?,
            is_it: p["is_it"].as_bool()?,
            is_parity: p["is_parity"].as_bool()?,
        })
    };
    let block = |b: &Value| b["places"].as_array()?.iter().map(place).collect::<Option<Vec<_>>>();
    found["blocks"].as_array().map_or_else(Vec::new, |blocks| blocks.iter().filter_map(block).collect())
}

fn is_disk_of_pool(path: &Path) -> bool {
    let name = path.to_string_lossy();
    name.starts_with("/dev/nvme") && !name.contains("..")
}

fn read_disk(place: &Place) -> std::io::Result<Vec<u8>> {
    let file = OpenOptions::new().read(true).custom_flags(libc::O_DIRECT).open(&place.disk)?;
    let mut buf = Buf::new(4096);
    file.read_exact_at(&mut buf[..4096], place.offset)?;
    Ok(buf[..4096].to_vec())
}

/// Something else than before in `used`, and maybe around it. Returns what was there, and is now.
fn damage_disk(place: &Place, used: Range<usize>, rng: &mut Rng) -> std::io::Result<(Vec<u8>, Vec<u8>)> {
    // Never a disk that the pool does not have, and nothing before its first chunklet.
    if !is_disk_of_pool(&place.disk) || place.offset < 1 << 20 || place.offset % 4096 != 0 {
        return Err(std::io::Error::other(format!("{} {}", place.disk.display(), place.offset)));
    }
    let had = read_disk(place)?;
    let mut buf = Buf::new(4096);
    buf[..4096].copy_from_slice(&had);
    match rng.below(4) {
        0 => {
            let bit = rng.below(used.len() as u64 * 8);
            buf[used.start + bit as usize / 8] ^= 1 << (bit % 8);
        }
        1 => buf[..4096].fill(0),
        // What another write left there.
        2 => {
            let other = Place { disk: place.disk.clone(), offset: place.offset ^ 4096, is_it: false, is_parity: false };
            let other = read_disk(&other)?;
            if is_page_without_place(&other) {
                buf[..4096].fill(0);
            } else {
                buf[..4096].copy_from_slice(&other);
            }
        }
        _ => {
            for word in buf[..4096].chunks_exact_mut(8) {
                word.copy_from_slice(&rng.next().to_le_bytes());
            }
        }
    }
    if buf[used.clone()] == had[used.clone()] {
        buf[used.start] ^= 0x55;
    }
    let file = OpenOptions::new().write(true).custom_flags(libc::O_DIRECT | libc::O_DSYNC).open(&place.disk)?;
    file.write_all_at(&buf[..4096], place.offset)?;
    Ok((had, buf[..4096].to_vec()))
}

/// A page of metadata that an engine from before 2026-12-28 wrote. It does not say where it
/// belongs, so in another place nobody can tell that it is the wrong one: a pool that has such
/// pages keeps this weakness for as long as they are not written again.
fn is_page_without_place(block: &[u8]) -> bool {
    block[..4] == *b"OXNP" && block[15] == 0
}

fn is_healthy(ctl: &Ctl) -> bool {
    let Ok(pool) = ctl.engine.json("chunklet-status-json") else { return false };
    let is = |name: &str| pool[name].as_u64() == Some(0);
    is("failed_pds") && is("bad_chunklets") && ctl.engine.status().is_ok_and(|s| !s.is_recovering())
}

/// The scrub that runs all the time has to find everything within a lap. Unless the engine did
/// not run when it was the turn of that place, or it was busy with other things; so three.
fn check_what_was_left(ctl: &Ctl) {
    let lap = status(ctl).and_then(|s| s.number("chunklet_scrub:", "lap_days=")).unwrap_or(0.0);
    let mut left = ctl.left.lock().unwrap();
    let before = left.len();
    left.retain(|left| !left.is_repaired());
    add(&ctl.counts.damages_scrubbed, (before - left.len()) as u64);
    if lap == 0.0 {
        return;
    }
    let is_due = |left: &mut Left| unix_secs() > left.since + (lap * 3.0 * 86400.0) as u64 + 60;
    for left in left.extract_if(.., is_due) {
        let found = ctl.engine.json(&format!("chunklet-find-block {} {}", left.vol, left.lba));
        // Nobody has to repair what nobody has there any more.
        if found.is_ok_and(|found| found["unit"]["pba"] == left.pba) && !left.is_repaired() {
            let place = format!("{} 偏移 {}", left.place.disk.display(), left.place.offset);
            let text = format!("{} 块 {},{place}:弄坏已经超过三轮巡检,盘上还是坏的", left.vol, left.lba);
            ctl.failure("巡检没有修好", text, &[]);
        }
    }
}

/// Damage a block of a volume on a disk, or two, or its parity. Reads give the right data all the
/// same, and the disk has it again after that.
pub fn damage(ctl: &Ctl, rng: &mut Rng) {
    if !ctl.engine.is_up() || !is_healthy(ctl) {
        return;
    }
    let Ok(_damaging) = ctl.damaging.try_lock() else { return };
    check_what_was_left(ctl);
    let vols = ctl.kept();
    if vols.is_empty() {
        return;
    }
    let _spare = ctl.engine.spare();
    for _ in 0..rng.between(1, 12) {
        let vol = rng.pick(&vols);
        let unit = u64::from(4096 / vol.block);
        let at = rng.below(vol.model.len()) / unit * unit;
        let word = vol.model.get(at);
        if word & (STATE | TRIMMED) != IDLE || word & VERSION == 0 {
            continue;
        }
        let lba = vol.place(at).0 / unit;
        let Ok(found) = ctl.engine.json(&format!("chunklet-find-block {} {lba}", vol.name)) else { return };
        let blocks = places(&found);
        if blocks.is_empty() {
            continue;
        }
        let nr = rng.below(blocks.len() as u64) as usize;
        let block = &blocks[nr];
        // Nobody misses what is behind the end of the data, or belongs to others in the block.
        let of_unit = |name: &str| found["unit"][name].as_u64().unwrap_or(0) as usize;
        let (first, size) = (of_unit("slot_offset"), of_unit("compressed_size"));
        let used = first * usize::from(nr == 0)..(first + size).saturating_sub(nr * 4096).min(4096);
        if block.iter().any(|p| !is_disk_of_pool(&p.disk)) {
            ctl.warn(format!("不认识的盘:{found}"));
            return;
        }
        let data = block.iter().position(|p| p.is_it).unwrap();
        let is_mine = |i: &usize| block[*i].is_parity || ctl.config.limits.damages_neighbours;
        let others: Vec<usize> = (0..block.len()).filter(|i| *i != data && is_mine(i)).collect();
        let stripe = block.iter().find(|p| p.is_parity).unwrap_or(&block[0]);
        if !ctl.damaged.lock().unwrap().insert((stripe.disk.clone(), stripe.offset)) {
            continue;
        }
        let which = match rng.below(10) {
            0..6 => vec![data],
            6..8 => vec![data, *rng.pick(&others)],
            _ => vec![*rng.pick(&(0..block.len()).filter(|i| block[*i].is_parity).collect::<Vec<_>>())],
        };
        let is_seen = which.contains(&data);
        // One is enough to say what this is about; the scrub finds the rest within a lap.
        let is_left = !is_seen || (which.len() == 1 && rng.percent(20));
        ctl.expect(&["DATA_REPAIRED"], 400 * 86400);
        let mut had = Vec::new();
        for i in &which {
            let used = if *i == data { used.clone() } else { 0..4096 };
            match damage_disk(&block[*i], used, rng) {
                Ok((was, now)) => {
                    had.push(was);
                    if is_left || *i != data {
                        let (place, vol) = (block[*i].clone(), vol.name.clone());
                        let (pba, is_second) = (found["unit"]["pba"].clone(), which.len() > 1);
                        let left = Left { place, now, vol, lba, pba, is_second, since: unix_secs() };
                        ctl.left.lock().unwrap().push(left);
                        add(&ctl.counts.damages_left, 1);
                    }
                }
                Err(e) => ctl.warn(format!("往盘上写坏数据没成:{e}")),
            }
        }
        add(&ctl.counts.damages, 1);
        if had.len() != which.len() {
            continue;
        }
        if is_left {
            continue;
        }
        let mut hand = crate::vol::Hand::new(rng.next());
        let before = ctl.failures();
        let n = (unit as u32).max(1);
        if !vol.check(ctl, &mut hand, at, n) {
            ctl.failure_in(&vol.name, "坏块没有修好", format!("{} 块 {lba}:读出错,{found}", vol.name), &[]);
            continue;
        }
        if ctl.failures() != before {
            continue;
        }
        // It is on the disks again, unless the block has moved meanwhile. The read returns first.
        let mut is_good = false;
        for _ in 0..50 {
            // What else is wrong in the stripe, and in the block, has to wait for the scrub or for
            // someone who knows what it was.
            is_good = read_disk(&block[data]).is_ok_and(|now| now[used.clone()] == had[0][used.clone()]);
            let moved = ctl.engine.json(&format!("chunklet-find-block {} {lba}", vol.name));
            let moved = moved.map_or(true, |now| now["unit"]["pba"] != found["unit"]["pba"]);
            if is_good || moved {
                is_good = true;
                break;
            }
            sleep_ms(100);
        }
        if is_good {
            add(&ctl.counts.damages_repaired, 1);
        } else {
            let text = format!("{} 块 {lba}:读到的是对的,盘上 5 秒后还是坏的,位置 {which:?},{found}", vol.name);
            ctl.failure_in(&vol.name, "坏块没有写回", text, &[]);
        }
    }
}

fn ld(ctl: &Ctl, role: &str) -> Option<(String, u64)> {
    let pool = ctl.engine.json("chunklet-status-json").ok()?;
    let ld = pool["lds"].as_array()?.iter().find(|ld| ld["role"] == role)?.clone();
    Some((ld["ld_id"].as_str()?.into(), ld["capacity_bytes"].as_u64()?))
}

fn wait_job(ctl: &Ctl, command: &str) -> Option<Value> {
    let lines = match ctl.engine.command(command) {
        Ok(lines) => lines,
        Err(e) => {
            ctl.warn(format!("{command}: {e}"));
            return None;
        }
    };
    let job = lines.iter().find_map(|l| l.strip_prefix("ok "))?.trim().to_string();
    loop {
        if !ctl.sleep(2.0) {
            return None;
        }
        let job = ctl.engine.json(&format!("chunklet-job {job}")).ok()?;
        if job["state"] != "running" {
            return Some(job);
        }
    }
}

/// Damage metadata in one of its two copies. The other one is right, and both are after a scrub.
pub fn metadata_damage(ctl: &Ctl, rng: &mut Rng) {
    if !ctl.engine.is_up() || !is_healthy(ctl) {
        return;
    }
    let Ok(_damaging) = ctl.damaging.try_lock() else { return };
    let _spare = ctl.engine.spare();
    let (Some((id, capacity)), Some(status)) = (ld(ctl, "meta"), status(ctl)) else { return };
    let used = status.number("metadb_state:", "high_water_pages=").unwrap_or(0.0) as u64 * 4096;
    ctl.expect(&["META_COPY_DAMAGED"], 400 * 86400);
    let mut done = Vec::new();
    // Most pages may be free, and nobody looks at those.
    let count = rng.between(1, 30) as usize;
    for _ in 0..count * 20 {
        if done.len() == count {
            break;
        }
        // Some of them where the most important things are.
        let most = if rng.percent(20) { 64 << 20 } else { used.min(capacity) };
        let offset = rng.below(most.max(4096)) / 4096 * 4096;
        let Ok(found) = ctl.engine.json(&format!("chunklet-find {id} {offset}")) else { return };
        let Some(copies) = places(&found).pop() else { continue };
        if copies.len() != 2 {
            return;
        }
        if found["in_use"] == false && !rng.percent(3) {
            continue;
        }
        // Always the same one: with both damaged nobody could repair it.
        if let Err(e) = damage_disk(&copies[0], 0..4096, rng) {
            ctl.warn(format!("往盘上写坏元数据没成:{e}"));
            return;
        }
        add(&ctl.counts.metadata_damages, 1);
        done.push((offset, copies));
    }
    let _doing = ctl.doing("元数据", format!("弄坏了 {} 个元数据块的一份拷贝,正在巡检修复", done.len()));
    ctl.sleep(rng.between(1, 120) as f64);
    let Some(job) = wait_job(ctl, &format!("chunklet-scrub {id}")) else { return };
    if job["state"] != "done" {
        ctl.failure("元数据巡检失败", format!("{job}"), &[]);
        return;
    }
    for (offset, copies) in &done {
        // Pages that are written at this moment differ for some milliseconds.
        let same = || matches!((read_disk(&copies[0]), read_disk(&copies[1])), (Ok(a), Ok(b)) if a == b);
        let in_use = || {
            let found = ctl.engine.json(&format!("chunklet-find {id} {offset}"));
            found.is_ok_and(|found| found["in_use"] == true)
        };
        if !(0..30).any(|_| same() || { sleep_ms(100); false }) && in_use() {
            ctl.failure("元数据没有修好", format!("偏移 {offset}:巡检之后两份拷贝还是不一样,{job}"), &[]);
        }
    }
}

/// Where to damage one copy of the write log while the engine is dead.
pub fn places_in_log(ctl: &Ctl, rng: &mut Rng, n: usize) -> Vec<(PathBuf, u64)> {
    let Some((id, capacity)) = ld(ctl, "lv2") else { return Vec::new() };
    let mut all = Vec::new();
    for _ in 0..n {
        let offset = rng.below(capacity / 4096) * 4096;
        let Ok(found) = ctl.engine.json(&format!("chunklet-find {id} {offset}")) else { return Vec::new() };
        if let Some(mut copies) = places(&found).pop().filter(|copies| copies.len() == 2) {
            let first = copies.swap_remove(0);
            all.push((first.disk, first.offset));
        }
    }
    all
}

pub fn damage_log(places: &[(PathBuf, u64)], rng: &mut Rng) -> usize {
    let one = |(disk, offset): &(PathBuf, u64)| {
        let place = Place { disk: disk.clone(), offset: *offset, is_it: true, is_parity: false };
        damage_disk(&place, 0..4096, rng).is_ok()
    };
    places.iter().map(one).filter(|done| *done).count()
}

// A disk that goes away.

/// NVMe devices with this serial number that are there now.
fn disk_of(serial: &str) -> Option<PathBuf> {
    let mut disks: Vec<_> = fs::read_dir("/sys/block").ok()?.filter_map(|e| e.ok()).map(|e| e.file_name().to_string_lossy().into_owned()).collect();
    disks.sort();
    let is = |name: &String| {
        let has = fs::read_to_string(format!("/sys/block/{name}/device/serial"));
        name.starts_with("nvme") && has.is_ok_and(|s| s.trim() == serial)
    };
    disks.into_iter().rev().find(is).map(|name| Path::new("/dev").join(name))
}

fn controller_of(serial: &str) -> Option<PathBuf> {
    let all = fs::read_dir("/sys/class/nvme").ok()?.filter_map(|e| e.ok()).map(|e| e.path());
    let is = |path: &PathBuf| fs::read_to_string(path.join("serial")).is_ok_and(|s| s.trim() == serial);
    all.into_iter().find(is)
}

fn disk_command(command: &[String], serial: &str) -> anyhow::Result<()> {
    let args: Vec<String> = command[1..].iter().map(|a| a.replace("{serial}", serial)).collect();
    system(&command[0], &args.iter().map(String::as_str).collect::<Vec<_>>()).map(drop)
}

/// Two disks may be wrong in a stripe, and one that is gone is one of them. So whatever was damaged
/// twice has to be repaired before. False if that does not come to an end.
fn is_ready_to_lose_a_disk(ctl: &Ctl) -> bool {
    // Since then nothing was damaged any more.
    let begin = unix_secs();
    let (Some((meta, _)), Some((lv3, _))) = (ld(ctl, "meta"), ld(ctl, "lv3")) else { return false };
    wait_job(ctl, &format!("chunklet-scrub {meta}"));
    loop {
        let minutes = status(ctl).and_then(|s| s.number("chunklet_scrub:", "undecided_min="));
        if minutes.is_some_and(|minutes| minutes == 0.0 || minutes * 60.0 < (unix_secs() - begin) as f64) {
            break;
        }
        if unix_secs() > begin + 3 * 3600 {
            ctl.failure("条带没有核对完", "读的时候修过数据的条带,三小时后还没有核对完".to_string(), &[]);
            return false;
        }
        if !ctl.sleep(5.0) {
            return false;
        }
    }
    let is_left = || ctl.left.lock().unwrap().iter().any(|left| left.is_second && !left.is_repaired());
    if is_left() {
        ctl.event("有条带弄坏了两处、引擎在核对之前被杀掉,拔盘之前先把数据全部巡检一遍".to_string());
        let job = wait_job(ctl, &format!("chunklet-scrub {lv3}"));
        if !job.as_ref().is_some_and(|job| job["state"] == "done") {
            ctl.failure("巡检失败", format!("{job:?}"), &[]);
            return false;
        }
    }
    true
}

/// A disk goes while everything runs. Its data is made again on the others, then it comes back.
pub fn disk_removal(ctl: &Ctl, rng: &mut Rng) {
    if !wait_up(ctl) {
        return;
    }
    if !is_healthy(ctl) {
        ctl.warn("池子现在不是全好的,这次不拔盘");
        return;
    }
    let _damaging = ctl.damaging.lock().unwrap();
    let _spare = ctl.engine.spare();
    if !is_ready_to_lose_a_disk(ctl) {
        ctl.warn("这次不拔盘");
        return;
    }
    // Disks and places have other names after that.
    ctl.left.lock().unwrap().clear();
    let Ok(pool) = ctl.engine.json("chunklet-status-json") else { return };
    let disks: Vec<PathBuf> = pool["pds"].as_array().into_iter().flatten().filter_map(|pd| pd["path"].as_str()).map(PathBuf::from).collect();
    let disk = rng.pick(&disks).clone();
    let name = disk.file_name().unwrap_or_default().to_string_lossy().into_owned();
    let Ok(serial) = fs::read_to_string(format!("/sys/block/{name}/device/serial")) else { return };
    let serial = serial.trim().to_string();
    let doing = ctl.doing("拔盘", format!("{name}({serial})拔掉"));
    let alarms = [
        "POOL_DEGRADED", "DISK_MISSING", "RECOVERY_ROOM_LOW", "PARITY_UNRELIABLE", "DISK_FAILED", "DISK_MEDIA_ERRORS",
        "SCRUB_OVERDUE", "CHUNKLET_DEGRADED", "LD_DEGRADED",
    ];
    ctl.expect(&alarms, 12 * 3600);
    let begin = unix_secs();
    let result = if ctl.config.disks.remove.is_empty() {
        let controller = controller_of(&serial);
        let remove = controller.map(|c| c.join("device/remove"));
        remove.map_or(Err(anyhow::anyhow!("没有找到它的控制器")), |path| fs::write(path, "1").map_err(Into::into))
    } else {
        disk_command(&ctl.config.disks.remove, &serial)
    };
    if let Err(e) = result {
        ctl.warn(format!("拔不掉 {name}:{e:#}"));
        return;
    }
    add(&ctl.counts.disk_removals, 1);
    ctl.event(format!("拔掉了 {name}({serial}),读写继续"));
    let is_short = rng.percent(35);
    // The engine has to notice first.
    ctl.sleep(if is_short { rng.between(20, 180) as f64 } else { 60.0 });
    if !is_short {
        doing.now(format!("{name} 不在,数据正在别的盘上重建"));
        while !ctl.is_stopping() && unix_secs() < begin + 10 * 3600 {
            ctl.sleep(15.0);
            if status(ctl).is_some_and(|s| !s.is_recovering()) {
                break;
            }
        }
        ctl.event(format!("{name} 上的数据在别的盘上重建完成,离拔掉 {}", span(unix_secs() - begin)));
        ctl.sleep(rng.between(10, 600) as f64);
    }
    doing.now(format!("{name} 插回"));
    let result = if ctl.config.disks.bring_back.is_empty() {
        fs::write("/sys/bus/pci/rescan", "1").map_err(Into::into)
    } else {
        disk_command(&ctl.config.disks.bring_back, &serial)
    };
    if let Err(e) = result {
        ctl.failure("盘插不回来", format!("{name}({serial}):{e:#}"), &[]);
        return;
    }
    let until = unix_secs() + 180;
    let back = loop {
        if let Some(path) = disk_of(&serial).filter(|p| p.exists()) {
            break path;
        }
        if unix_secs() > until {
            ctl.failure("盘没有回来", format!("{name}({serial})"), &[]);
            return;
        }
        sleep_ms(500);
    };
    ctl.sleep(5.0);
    let job = wait_job(ctl, &format!("chunklet-reintegrate {}", back.display()));
    if !job.as_ref().is_some_and(|job| job["state"] == "done") {
        ctl.failure("盘加不回池子", format!("{}:{job:?}", back.display()), &[]);
        return;
    }
    doing.now(format!("{} 回到池子,正在搬匀", back.display()));
    let until = unix_secs() + 3600;
    while !ctl.is_stopping() && !is_healthy(ctl) {
        if unix_secs() > until {
            ctl.failure("池子没有恢复", format!("{} 回来一小时后池子还不是全好的", back.display()), &[]);
            return;
        }
        ctl.sleep(10.0);
    }
    ctl.expect(&alarms, 900);
    ctl.event(format!("{}({serial})回到了池子,整个过程 {}", back.display(), span(unix_secs() - begin)));
}

// LV3 full.

/// Write to a volume until there is no space, let the others feel it, maybe crash there, and give
/// it all back.
pub fn fill(ctl: &Arc<Ctl>, rng: &mut Rng) {
    let Some(status) = status(ctl) else { return };
    let gib = status.free_gib();
    let name = format!("{PREFIX}fill");
    let doing = ctl.doing("写满", format!("往 {name} 写 {gib:.0} GiB,直到没有空间"));
    ctl.may_be_full.fetch_add(1, AcqRel);
    ctl.expect(&["LV3_SPACE_FULL", "LV3_SPACE_LOW", "RECOVERY_ROOM_LOW", "META_HEADROOM_LOW"], 24 * 3600);
    let done = fill_to_the_end(ctl, rng, &name, gib, &doing);
    if done.is_none() && !ctl.is_stopping() {
        ctl.warn("写满的测试没有做完");
    }
    doing.now("把空间还回去");
    if ctl.engine.wait_up(Duration::from_secs(3600)) && ctl.engine.volumes().is_ok_and(|v| v.iter().any(|v| v.name == name)) {
        ctl.delete_volume(&name);
    }
    // Everybody else has written what was refused.
    let until = unix_secs() + 1800;
    let mut last = u64::MAX;
    while unix_secs() < until && !ctl.is_stopping() {
        ctl.sleep(20.0);
        let refused = ctl.counts.no_space.load(Relaxed);
        if refused == last {
            break;
        }
        last = refused;
    }
    ctl.was_full.store(unix_secs(), Release);
    ctl.may_be_full.fetch_sub(1, AcqRel);
    ctl.expect(&["LV3_SPACE_FULL", "LV3_SPACE_LOW"], 1800);
    add(&ctl.counts.fills, 1);
}

fn fill_to_the_end(ctl: &Arc<Ctl>, rng: &mut Rng, name: &str, gib: f64, doing: &crate::ctl::Doing) -> Option<()> {
    const PIECE: usize = 1 << 20;
    let size = (gib * 1.2) as u64 * 1024 + 65536; // MiB
    ctl.engine.command(&format!("create-volume {name} {} lz4", size << 20)).ok()?;
    let uuid = ctl.engine.volumes().ok()?.into_iter().find(|v| v.name == name)?.uuid;
    let only_random = Mix { random: 100, quarter: 0, half: 0, three_quarters: 0, text: 0, repeated: 0, zero: 0 };
    let source = Source { seed: hash3(now(), 5, ctl.config.seed), mix: only_random };
    // 0: nothing, 1: maybe some of it, 2: all.
    let pieces: Vec<AtomicU8> = (0..size).map(|_| AtomicU8::new(0)).collect();
    let next = AtomicU64::new(0);
    let refused_since = AtomicU64::new(0);
    let first_refused = AtomicU64::new(0);
    let ends = AtomicBool::new(false);
    let open = |ctl: &Ctl| loop {
        if ctl.is_stopping() || ends.load(Acquire) {
            return None;
        }
        if ctl.engine.wait_up(Duration::from_secs(1)) {
            let file = OpenOptions::new().read(true).write(true).custom_flags(libc::O_DIRECT).open(device(&uuid));
            if let Ok(file) = file {
                return Some(file);
            }
        }
        sleep_ms(200);
    };
    let begin = now();
    std::thread::scope(|s| {
        for _ in 0..12 {
            s.spawn(|| {
                let mut buf = Buf::new(PIECE);
                let Some(mut file) = open(ctl) else { return };
                loop {
                    let at = next.fetch_add(1, Relaxed);
                    if at >= size || ends.load(Acquire) {
                        return;
                    }
                    for (i, block) in buf[..PIECE].chunks_exact_mut(4096).enumerate() {
                        source.fill(block, at * 256 + i as u64, 1);
                    }
                    pieces[at as usize].store(1, Release);
                    loop {
                        match file.write_all_at(&buf[..PIECE], at * PIECE as u64) {
                            Ok(()) => {
                                pieces[at as usize].store(2, Release);
                                refused_since.store(0, Release);
                                break;
                            }
                            Err(e) if e.raw_os_error() == Some(libc::ENOSPC) => {
                                for since in [&refused_since, &first_refused] {
                                    let _ = since.compare_exchange(0, now(), AcqRel, Acquire);
                                }
                                sleep_ms(500);
                            }
                            Err(_) => match open(ctl) {
                                Some(new) => file = new,
                                None => return,
                            },
                        }
                        if ends.load(Acquire) || ctl.is_stopping() {
                            return;
                        }
                    }
                }
            });
        }
        // Full is when nobody got anything in for some minutes. But what the others discard comes
        // here, a piece now and then, for hours.
        let is_over = |since: &AtomicU64, minutes: u64| {
            let since = since.load(Acquire);
            since > 0 && now() - since > minutes * 60_000_000_000
        };
        while !ctl.is_stopping() && !is_over(&refused_since, 3) && !is_over(&first_refused, 15) {
            sleep_ms(1000);
        }
        ends.store(true, Release);
    });
    let written = pieces.iter().filter(|p| p.load(Acquire) == 2).count();
    ctl.event(format!("写满了:{} GiB 用了 {},之后的写入返回空间不足", written >> 10, span((now() - begin) / 1_000_000_000)));
    ctl.sleep(rng.between(60, 300) as f64);
    if rng.percent(70) {
        doing.now("写满的时候杀掉引擎");
        let epoch = ctl.engine.epoch();
        // Again and again: while something needs the engine, a disk is away for example, nobody
        // kills it.
        while ctl.engine.epoch() == epoch && !ctl.is_stopping() {
            if ctl.engine.is_up() {
                ctl.kill_soon(0, "LV3 写满");
            }
            ctl.sleep(1.0);
        }
        ctl.sleep(60.0);
    }
    doing.now("核对写满的卷");
    let samples = 60_000.min(written.max(1));
    let bad = AtomicUsize::new(0);
    ends.store(false, Release);
    std::thread::scope(|s| {
        for t in 0..8u64 {
            let (pieces, source, bad, open) = (&pieces, &source, &bad, &open);
            s.spawn(move || {
                let mut rng = Rng::new(t);
                let mut buf = Buf::new(PIECE);
                let Some(mut file) = open(ctl) else { return };
                for _ in 0..samples / 8 {
                    let at = rng.below(size);
                    let state = pieces[at as usize].load(Acquire);
                    while file.read_exact_at(&mut buf[..PIECE], at * PIECE as u64).is_err() {
                        match open(ctl) {
                            Some(new) => file = new,
                            None => return,
                        }
                    }
                    for (i, block) in buf[..PIECE].chunks_exact(4096).enumerate() {
                        let lba = at * 256 + i as u64;
                        let (is_new, is_zero) = (source.is(block, lba, 1), block.iter().all(|b| *b == 0));
                        if !(is_new && state > 0 || is_zero && state < 2) && bad.fetch_add(1, Relaxed) == 0 {
                            let text = format!("{name} 块 {lba}(状态 {state}):{}", source.explain(block, lba));
                            ctl.failure("数据不对", text, &[("read.bin", block.to_vec())]);
                        }
                    }
                    add(&ctl.counts.checked, 256);
                }
            });
        }
    });
    Some(())
}

// Settings.

/// Change something that can be changed while it runs, and back again after some time.
pub fn switch(ctl: &Ctl, rng: &mut Rng) {
    let has = |section: &str, name: &str| ctl.engine.setting(section, name).cloned();
    let on = |value: Option<toml::Value>, default: bool| value.and_then(|v| v.as_bool()).unwrap_or(default);
    let state = |on: bool| if on { "on" } else { "off" };
    let window = has("chunklet", "uring_write_window_sqes").and_then(|v| v.as_integer()).unwrap_or(64);
    let priority = has("chunklet", "recovery_priority").and_then(|v| v.as_str().map(String::from));
    let all: Vec<(&str, Vec<&str>, String)> = vec![
        ("log-compress", vec!["on", "off"], state(on(has("buffer", "compress_log"), true)).into()),
        ("log-pacing", vec!["on", "off"], state(on(has("buffer", "pace_log_space"), true)).into()),
        ("dedup-async-hit", vec!["on", "off"], state(on(has("dedup", "async_hit"), true)).into()),
        ("compress-fill", vec!["on", "off"], state(on(has("flush", "compress_fill_stripe"), false)).into()),
        ("uring-window", vec!["0", "16", "64", "256"], window.to_string()),
        ("chunklet-recovery-priority", vec!["low", "medium", "high"], priority.unwrap_or("medium".into())),
    ];
    let (name, values, usual) = rng.pick(&all);
    let value = *rng.pick(values);
    if value == usual || !ctl.engine.is_up() {
        return;
    }
    let epoch = ctl.engine.epoch();
    match ctl.engine.command(&format!("{name} {value}")) {
        Ok(_) => add(&ctl.counts.switches, 1),
        Err(Failed::Refused(why)) => return ctl.warn(format!("{name} {value}:{why}")),
        Err(Failed::Down) => return,
    }
    let _doing = ctl.doing("开关", format!("{name} = {value}(平时 {usual})"));
    ctl.sleep(rng.between(120, 1800) as f64);
    // After a start it is as in the settings.
    if ctl.engine.is_up() && ctl.engine.epoch() == epoch {
        let _ = ctl.engine.command(&format!("{name} {usual}"));
    }
}

// The volumes that were there before.

/// Hash of what is at some places of the volumes that are not of this test. Nobody writes to
/// them, so it stays.
pub fn others(ctl: &Ctl) {
    let path = ctl.config.run_dir.join("others.json");
    let Ok(volumes) = ctl.engine.volumes() else { return };
    let mut known: BTreeMap<String, BTreeMap<u64, u64>> =
        fs::read(&path).ok().and_then(|text| serde_json::from_slice(&text).ok()).unwrap_or_default();
    let _doing = ctl.doing("原有的卷", "抽样核对");
    let mut total = 0;
    for vol in volumes.iter().filter(|v| !v.name.starts_with(PREFIX)) {
        let is_new = !known.contains_key(&vol.uuid);
        let mut hashes = known.remove(&vol.uuid).unwrap_or_default();
        if is_new {
            let mut rng = Rng::new(vol.size);
            hashes.extend((0..ctl.config.limits.others_samples).map(|_| (rng.below(vol.size >> 20) << 20, 0)));
        }
        let file = OpenOptions::new().read(true).custom_flags(libc::O_DIRECT).open(device(&vol.uuid));
        let Ok(file) = file else { continue };
        let list: Vec<u64> = hashes.keys().copied().collect();
        let next = AtomicUsize::new(0);
        let found: Vec<(u64, Option<u64>)> = std::thread::scope(|s| {
            let work = || {
                let mut buf = Buf::new(1 << 20);
                let mut found = Vec::new();
                while let Some(at) = list.get(next.fetch_add(1, Relaxed)) {
                    let read = file.read_exact_at(&mut buf[..1 << 20], *at);
                    let words = buf[..1 << 20].chunks_exact(8).map(|w| u64::from_le_bytes(w.try_into().unwrap()));
                    found.push((*at, read.ok().map(|()| words.fold(1, |h: u64, w| (h ^ w).wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(29)))));
                }
                found
            };
            let threads: Vec<_> = (0..8).map(|_| s.spawn(work)).collect();
            threads.into_iter().flat_map(|t| t.join().unwrap_or_default()).collect()
        });
        if found.iter().any(|(_, hash)| hash.is_none()) {
            if ctl.engine.is_up() {
                ctl.warn(format!("原有的卷 {} 有的地方读不出来", vol.name));
            }
            return;
        }
        let changed: Vec<u64> = found.iter().filter(|(at, hash)| !is_new && hashes[at] != hash.unwrap()).map(|(at, _)| *at).collect();
        if !changed.is_empty() {
            let text = format!("{}:{} 处抽样里有 {} 处变了,第一处在偏移 {}。如果有人用过这个卷,这是正常的", vol.name, list.len(), changed.len(), changed[0]);
            ctl.failure("原有的卷变了", text, &[]);
        }
        total += found.len();
        known.insert(vol.uuid.clone(), found.into_iter().map(|(at, hash)| (at, hash.unwrap())).collect());
    }
    if let Ok(text) = serde_json::to_vec(&known) {
        let _ = fs::write(&path, text);
    }
    add(&ctl.counts.others_checks, 1);
    ctl.event(format!("原有的卷抽样 {total} 处,每处 1 MiB,没有变化"));
}

// Tests next to it.

/// One that fails is not run for ever: the failures would end everything else too.
const SIDE_TEST_FAILURES: usize = 3;

pub fn side_test(ctl: &Ctl, test: &SideTest, index: usize) {
    let mut n = 0;
    let mut failed = 0;
    while !ctl.is_stopping() {
        n += 1;
        let seed = hash3(ctl.config.seed ^ unix_secs(), n, index as u64) % 1_000_000_000;
        let dir = ctl.config.model_dir.join(format!("side-{}-{index}", test.name));
        let _ = fs::create_dir_all(&dir);
        let fill = |text: &str| text.replace("{seed}", &seed.to_string()).replace("{dir}", &dir.to_string_lossy());
        let env = test.env.iter().map(|(k, v)| format!("{k}={}", fill(v)));
        let args: Vec<String> = ["-n", "19", "env"].map(String::from).into_iter().chain(env).chain(test.command.iter().map(|a| fill(a))).collect();
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        match run_unless(Path::new("nice"), &args, Duration::from_secs(4 * 3600), &|| ctl.is_stopping()) {
            Ok(None) => {}
            Ok(Some((true, _))) => add(&ctl.counts.side_tests, 1),
            Ok(Some((false, text))) => {
                add(&ctl.counts.side_test_failures, 1);
                ctl.failure("随机崩溃测试失败", format!("{} 种子 {seed}", test.name), &[("output.txt", text.into_bytes())]);
                failed += 1;
                if failed == SIDE_TEST_FAILURES {
                    ctl.warn(format!("{} 失败了 {failed} 次,不再跑它", test.name));
                    return;
                }
            }
            Err(e) => ctl.warn(format!("{} 种子 {seed}:{e:#}", test.name)),
        }
        let _ = fs::remove_dir_all(&dir);
        ctl.sleep(5.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_without_its_place_is_known_by_its_header() {
        let mut page = vec![0; 4096];
        assert!(!is_page_without_place(&page), "nothing written there");
        page[..4].copy_from_slice(b"OXNP");
        assert!(is_page_without_place(&page));
        page[15] = 7;
        assert!(!is_page_without_place(&page), "it says where it belongs");
    }
}
