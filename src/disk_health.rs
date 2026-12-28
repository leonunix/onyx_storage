//! What the disks of the chunklet pool say about their own health.
//!
//! An NVMe disk keeps a page with it (SMART / Health Information): how warm and how worn it is,
//! and what it could not read. A thread of its own reads it now and then. A disk that is about
//! to fail can take a minute to answer, so nobody else waits for that: `status` shows what was
//! read last, and a stop leaves a thread that is stuck to itself.
//!
//! A disk that has no such page, or does not give it, is unknown. That alone is no alarm: what
//! a missing disk means for the pool is up to [`crate::chunklet_watchdog`].

use std::collections::HashMap;
use std::fmt::Write;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use onyx_chunklet::Pool;
use serde::Serialize;

use crate::background;

/// Between two reads of the same disk, also if it did not answer.
const INTERVAL: Duration = Duration::from_secs(600);
/// Between two looks for disks that are new in the pool or have left it.
const LOOK_FOR_DISKS: Duration = Duration::from_secs(15);
/// How long a stop waits for a disk that is just being read.
const STOP_WAIT: Duration = Duration::from_secs(1);
/// `DISK_WORN` threshold. The rated life is used up at 100, and the count goes on after that.
const WORN_PCT: u8 = 90;

const PAGE_LEN: usize = 512;
type Page = [u8; PAGE_LEN];

/// The bits of `critical_warning`: their names, and what to tell people.
const WARNINGS: [(&str, &str); 6] = [
    ("spare_low", "it has hardly any spare blocks left"),
    ("temperature", "its temperature is outside of its limits"),
    ("reliability_degraded", "it had so many errors that it is not reliable any more"),
    ("read_only", "it does not take writes any more"),
    ("backup_failed", "it can lose its write cache when the power fails"),
    ("pmr_unreliable", "its persistent memory region is not reliable any more"),
];
const HOT: u8 = 1 << 1;
/// Everything that says that the disk has to be replaced.
const FAILING: u8 = 1 | 1 << 2 | 1 << 3 | 1 << 4;

/// The page, without what nobody needs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct NvmeHealth {
    pub critical_warning: u8,
    /// The names of its bits.
    pub warnings: Vec<&'static str>,
    /// `None`: the disk does not measure it.
    pub temperature_c: Option<i32>,
    /// How long it was too warm in its life, and how long much too warm.
    pub warning_temp_minutes: u32,
    pub critical_temp_minutes: u32,
    pub available_spare_pct: u8,
    pub spare_threshold_pct: u8,
    /// Of the rated life. Can be more than 100.
    pub percentage_used: u8,
    /// Data that it could not give back.
    pub media_errors: u64,
    pub error_log_entries: u64,
    pub unsafe_shutdowns: u64,
    pub power_on_hours: u64,
    /// In units of 512,000 bytes.
    pub data_units_written: u64,
}

impl NvmeHealth {
    fn parse(page: &Page) -> Self {
        let half = |at: usize| u16::from_le_bytes(page[at..at + 2].try_into().unwrap());
        let word = |at: usize| u32::from_le_bytes(page[at..at + 4].try_into().unwrap());
        // They have 16 bytes, which nobody ever fills.
        let count = |at: usize| {
            let count = u128::from_le_bytes(page[at..at + 16].try_into().unwrap());
            u64::try_from(count).unwrap_or(u64::MAX)
        };
        let critical_warning = page[0];
        let is_set = |bit: usize| critical_warning & 1 << bit != 0;
        let names = WARNINGS.iter().enumerate();
        Self {
            critical_warning,
            warnings: names.filter(|(bit, _)| is_set(*bit)).map(|(_, (name, _))| *name).collect(),
            temperature_c: match half(1) {
                0 => None,
                kelvin => Some(i32::from(kelvin) - 273),
            },
            warning_temp_minutes: word(192),
            critical_temp_minutes: word(196),
            available_spare_pct: page[3],
            spare_threshold_pct: page[4],
            percentage_used: page[5],
            media_errors: count(160),
            error_log_entries: count(176),
            unsafe_shutdowns: count(144),
            power_on_hours: count(128),
            data_units_written: count(48),
        }
    }

    /// What the bits of `critical_warning` that are in `of` mean.
    fn say(&self, of: u8) -> String {
        let set = self.critical_warning & of;
        let texts = WARNINGS.iter().enumerate().filter(|(bit, _)| set & 1 << bit != 0);
        texts.map(|(_, (_, text))| *text).collect::<Vec<_>>().join(", ")
    }
}

/// One disk of the pool.
#[derive(Debug, Clone, Default, Serialize)]
pub struct DiskHealth {
    pub pd_id: String,
    pub path: String,
    pub serial: String,
    pub model: String,
    /// What it said last. `None`: it has said nothing yet.
    pub health: Option<NvmeHealth>,
    /// How old that is.
    pub age_secs: Option<u64>,
    /// Since the engine started.
    pub new_media_errors: u64,
    /// Why the last read of it failed.
    pub error: Option<String>,
}

/// The lines of the disks in the status text, and the alarms about them. Each alarm names one
/// disk in front of the second colon: that is how others tell them apart.
pub(crate) fn render(disks: &[DiskHealth], out: &mut String) {
    for disk in disks {
        disk.render(out);
    }
}

impl DiskHealth {
    fn render(&self, out: &mut String) {
        let error = self.error.as_deref();
        let _ = write!(out, "disk_health: disk={} serial={}", self.path, or_dash(&self.serial));
        let Some(health) = &self.health else {
            let _ = writeln!(out, " unknown ({})", error.unwrap_or("not read yet"));
            return;
        };
        let _ = writeln!(
            out,
            " temp_c={} spare_pct={} spare_limit_pct={} worn_pct={} media_errors={} \
             new_media_errors={} error_log_entries={} unsafe_shutdowns={} power_on_hours={} \
             written_tb={:.1} warm_minutes={} hot_minutes={} warnings={} age_secs={}{}",
            health.temperature_c.map_or("-".into(), |c| c.to_string()),
            health.available_spare_pct,
            health.spare_threshold_pct,
            health.percentage_used,
            health.media_errors,
            self.new_media_errors,
            health.error_log_entries,
            health.unsafe_shutdowns,
            health.power_on_hours,
            health.data_units_written as f64 * 512_000.0 / 1e12,
            health.warning_temp_minutes,
            health.critical_temp_minutes,
            or_dash(&health.warnings.join(",")),
            self.age_secs.unwrap_or(0),
            error.map_or(String::new(), |error| format!(" last_read_failed ({error})")),
        );
        let mut alarm = |code: &str, text: String| {
            let (path, serial) = (&self.path, or_dash(&self.serial));
            let _ = writeln!(out, "{code}: {path} (serial {serial}): {text}");
        };
        if health.critical_warning & FAILING != 0 {
            let spare = (health.available_spare_pct, health.spare_threshold_pct);
            alarm(
                "DISK_FAILING",
                format!(
                    "{}; replace it (spare blocks {} %, its limit is {} %)",
                    health.say(FAILING),
                    spare.0,
                    spare.1
                ),
            );
        }
        if health.percentage_used >= WORN_PCT {
            let used = health.percentage_used;
            alarm("DISK_WORN", format!("{used} % of its rated life is used; plan to replace it"));
        }
        if health.critical_warning & HOT != 0 {
            let at = health.temperature_c.map_or(String::new(), |c| format!(" ({c} C)"));
            alarm("DISK_HOT", format!("{}{at}; look at the cooling", health.say(HOT)));
        }
        if self.new_media_errors > 0 {
            alarm(
                "DISK_MEDIA_ERRORS",
                format!(
                    "it could not give back data {} times since the engine started, {} times in \
                     its life",
                    self.new_media_errors, health.media_errors
                ),
            );
        }
    }
}

fn or_dash(text: &str) -> &str {
    if text.is_empty() { "-" } else { text }
}

/// A disk that the pool has now.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Member {
    pd_id: String,
    path: PathBuf,
}

/// Where the pool's disks and their pages come from.
trait Source: Send {
    /// `None`: the pool is closed.
    fn members(&self) -> Option<Vec<Member>>;
    /// Serial number and model.
    fn identity(&self, path: &Path) -> (String, String);
    /// Can take as long as the disk takes.
    fn read(&self, path: &Path) -> Result<Page, String>;
}

struct Seen {
    disk: DiskHealth,
    tried: Instant,
    read: Option<Instant>,
}

#[derive(Default)]
struct Shared {
    running: AtomicBool,
    /// Nobody holds it while a disk is read.
    disks: Mutex<Vec<Seen>>,
}

/// Reads the pages until it is stopped. The default one has no pool and no disks.
#[derive(Default)]
pub struct DiskHealthMonitor {
    shared: Arc<Shared>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl DiskHealthMonitor {
    pub fn start(pool: Option<&Arc<Pool>>) -> Self {
        // A thread that is stuck must not keep the disks of the pool locked.
        pool.map_or_else(Self::default, |pool| Self::start_with(PoolDisks(Arc::downgrade(pool))))
    }

    fn start_with(source: impl Source + 'static) -> Self {
        let shared = Arc::new(Shared { running: AtomicBool::new(true), ..Default::default() });
        let work = shared.clone();
        let thread = thread::Builder::new()
            .name("disk-health".into())
            .spawn(move || work.run(&source))
            .expect("failed to spawn the disk health thread");
        Self { shared, thread: Mutex::new(Some(thread)) }
    }

    /// In the order of the pool.
    pub fn snapshot(&self) -> Vec<DiskHealth> {
        let disks = self.shared.disks.lock().unwrap();
        let now = Instant::now();
        let age = |at: Instant| now.saturating_duration_since(at).as_secs();
        disks
            .iter()
            .map(|seen| DiskHealth { age_secs: seen.read.map(age), ..seen.disk.clone() })
            .collect()
    }

    pub fn stop(&self) {
        self.shared.running.store(false, Ordering::Relaxed);
        let Some(thread) = self.thread.lock().unwrap().take() else {
            return;
        };
        thread.thread().unpark();
        let started = Instant::now();
        while !thread.is_finished() {
            if started.elapsed() >= STOP_WAIT {
                tracing::warn!("a disk does not say how healthy it is; the stop does not wait for it");
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
        let _ = thread.join();
    }
}

impl Drop for DiskHealthMonitor {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Shared {
    fn run(&self, source: &impl Source) {
        // The first count of media errors, by serial number: a disk that comes back can have
        // another path, and at the path of an old one there can be a new one.
        let mut first = HashMap::new();
        while self.running.load(Ordering::Relaxed) {
            let Some(members) = source.members() else {
                return;
            };
            self.look(source, members, &mut first, Instant::now());
            background::sleep(&self.running, LOOK_FOR_DISKS);
        }
    }

    /// Reads the disks whose turn it is.
    fn look(
        &self,
        source: &impl Source,
        members: Vec<Member>,
        first: &mut HashMap<String, u64>,
        now: Instant,
    ) {
        let members: Vec<_> = members
            .into_iter()
            .map(|member| {
                let (serial, model) = source.identity(&member.path);
                DiskHealth {
                    pd_id: member.pd_id,
                    path: member.path.display().to_string(),
                    serial,
                    model,
                    ..Default::default()
                }
            })
            .collect();
        // One that was just pulled has no serial number any more.
        let is_same = |known: &DiskHealth, disk: &DiskHealth| {
            (&known.pd_id, &known.path) == (&disk.pd_id, &disk.path)
                && (known.serial == disk.serial || disk.serial.is_empty())
        };
        let due: Vec<_> = {
            let mut disks = self.disks.lock().unwrap();
            let mut old = std::mem::take(&mut *disks);
            let mut due = Vec::new();
            for member in members {
                let known = old.iter().position(|seen| is_same(&seen.disk, &member));
                let known = known.map(|at| old.swap_remove(at));
                if known.as_ref().is_none_or(|seen| now.duration_since(seen.tried) >= INTERVAL) {
                    due.push(member.clone());
                }
                disks.push(known.unwrap_or(Seen { disk: member, tried: now, read: None }));
            }
            due
        };
        for disk in due {
            if !self.running.load(Ordering::Relaxed) {
                return;
            }
            let page = source.read(Path::new(&disk.path)).map(|page| NvmeHealth::parse(&page));
            let mut disks = self.disks.lock().unwrap();
            let Some(seen) = disks.iter_mut().find(|seen| is_same(&seen.disk, &disk)) else {
                continue;
            };
            seen.tried = now;
            match page {
                Ok(health) => {
                    let id = if disk.serial.is_empty() { &disk.path } else { &disk.serial };
                    let before = *first.entry(id.clone()).or_insert(health.media_errors);
                    let new = health.media_errors.saturating_sub(before);
                    if new > seen.disk.new_media_errors {
                        let (path, serial) = (&disk.path, &disk.serial);
                        tracing::warn!(path, serial, new, "a disk has new media errors");
                    }
                    seen.disk.new_media_errors = new;
                    seen.disk.health = Some(health);
                    seen.disk.error = None;
                    seen.read = Some(Instant::now());
                }
                // What it said before stays: a disk that was failing is not better now.
                Err(error) => seen.disk.error = Some(error),
            }
        }
    }
}

struct PoolDisks(std::sync::Weak<Pool>);

impl Source for PoolDisks {
    fn members(&self) -> Option<Vec<Member>> {
        let disks = self.0.upgrade()?.list_pds().into_iter();
        Some(disks.map(|disk| Member { pd_id: disk.pd_id.to_string(), path: disk.path }).collect())
    }

    fn identity(&self, path: &Path) -> (String, String) {
        let Ok(disk) = nvme_name(path) else {
            return Default::default();
        };
        // The directory of a partition is in that of its disk.
        let sys = std::fs::canonicalize(Path::new("/sys/class/block").join(disk)).unwrap_or_default();
        let read = |file: &str| {
            let places = [sys.join("device").join(file), sys.join("../device").join(file)];
            let text = places.iter().find_map(|path| std::fs::read_to_string(path).ok());
            text.unwrap_or_default().trim().to_string()
        };
        (read("serial"), read("model"))
    }

    fn read(&self, path: &Path) -> Result<Page, String> {
        // Others can take the number of the command for something else.
        nvme_name(path)?;
        read_page(path)
    }
}

/// `nvme0n1` for `/dev/nvme0n1` and for every link to it, an error for other devices.
fn nvme_name(path: &Path) -> Result<String, String> {
    let path = std::fs::canonicalize(path).map_err(|error| error.to_string())?;
    let name = path.strip_prefix("/dev").ok().and_then(Path::to_str);
    let name = name.filter(|name| name.starts_with("nvme") && !name.contains('/'));
    name.map(String::from).ok_or_else(|| "it is not an NVMe disk".into())
}

/// `struct nvme_admin_cmd` of `linux/nvme_ioctl.h`.
#[repr(C)]
#[derive(Default)]
struct AdminCommand {
    opcode: u8,
    flags: u8,
    reserved: u16,
    nsid: u32,
    cdw2: u32,
    cdw3: u32,
    metadata: u64,
    addr: u64,
    metadata_len: u32,
    data_len: u32,
    cdw10: u32,
    cdw11: u32,
    cdw12: u32,
    cdw13: u32,
    cdw14: u32,
    cdw15: u32,
    timeout_ms: u32,
    result: u32,
}

/// `_IOWR('N', 0x41, struct nvme_admin_cmd)`.
const NVME_IOCTL_ADMIN_CMD: libc::c_ulong =
    3 << 30 | (std::mem::size_of::<AdminCommand>() as libc::c_ulong) << 16 | (b'N' as libc::c_ulong) << 8 | 0x41;
const GET_LOG_PAGE: u8 = 0x02;
const HEALTH_PAGE: u32 = 0x02;

fn read_page(path: &Path) -> Result<Page, String> {
    let device = std::fs::File::open(path).map_err(|error| error.to_string())?;
    let mut page = [0; PAGE_LEN];
    let mut command = AdminCommand {
        opcode: GET_LOG_PAGE,
        // The page of the whole disk, not of one namespace.
        nsid: u32::MAX,
        addr: page.as_mut_ptr() as u64,
        data_len: PAGE_LEN as u32,
        // How many words it has, less one, and which page it is.
        cdw10: (PAGE_LEN as u32 / 4 - 1) << 16 | HEALTH_PAGE,
        // Not less than the kernel's own time: it resets a disk that is too slow, and this
        // read is not worth that.
        timeout_ms: 0,
        ..Default::default()
    };
    // SAFETY: the command and the page live until it returns, and `data_len` is the length of
    // the page. The command only reads from the disk.
    let status = unsafe { libc::ioctl(device.as_raw_fd(), NVME_IOCTL_ADMIN_CMD, &mut command) };
    match status {
        0 => Ok(page),
        status if status > 0 => Err(format!("it refused, NVMe status {status:#x}")),
        _ => Err(std::io::Error::last_os_error().to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    /// A page as disks send it, with a different value everywhere.
    fn page() -> Page {
        let mut page = [0; PAGE_LEN];
        page[1..3].copy_from_slice(&310u16.to_le_bytes());
        (page[3], page[4], page[5]) = (99, 10, 7);
        for (at, value) in [(32, 1u128), (48, 2_000_000), (112, 3), (128, 24_479), (144, 16), (160, 5), (176, 6)] {
            page[at..at + 16].copy_from_slice(&value.to_le_bytes());
        }
        page[192..196].copy_from_slice(&11u32.to_le_bytes());
        page[196..200].copy_from_slice(&12u32.to_le_bytes());
        page
    }

    #[test]
    fn the_page_is_understood() {
        let want = NvmeHealth {
            critical_warning: 0,
            warnings: vec![],
            temperature_c: Some(37),
            warning_temp_minutes: 11,
            critical_temp_minutes: 12,
            available_spare_pct: 99,
            spare_threshold_pct: 10,
            percentage_used: 7,
            media_errors: 5,
            error_log_entries: 6,
            unsafe_shutdowns: 16,
            power_on_hours: 24_479,
            data_units_written: 2_000_000,
        };
        assert_eq!(NvmeHealth::parse(&page()), want);
        let mut full = [0xff; PAGE_LEN];
        full[1..3].fill(0);
        let health = NvmeHealth::parse(&full);
        assert_eq!((health.temperature_c, health.media_errors), (None, u64::MAX));
        assert_eq!(health.warnings.len(), WARNINGS.len());
    }

    #[test]
    fn each_warning_has_its_bit() {
        for (bit, (name, _)) in WARNINGS.iter().enumerate() {
            let mut page = page();
            page[0] = 1 << bit;
            assert_eq!(NvmeHealth::parse(&page).warnings, [*name]);
        }
    }

    fn text_of(change: impl FnOnce(&mut Page), new_media_errors: u64) -> String {
        let mut page = page();
        change(&mut page);
        let disk = DiskHealth {
            path: "/dev/nvme3n1".into(),
            serial: "S1".into(),
            health: Some(NvmeHealth::parse(&page)),
            age_secs: Some(9),
            new_media_errors,
            ..Default::default()
        };
        let mut out = String::new();
        render(&[disk], &mut out);
        out
    }

    /// The lines after the first one.
    fn alarms_of(change: impl FnOnce(&mut Page), new_media_errors: u64) -> Vec<String> {
        text_of(change, new_media_errors).lines().skip(1).map(String::from).collect()
    }

    #[test]
    fn a_healthy_disk_has_a_line_and_no_alarm() {
        assert_eq!(
            text_of(|_| {}, 0),
            "disk_health: disk=/dev/nvme3n1 serial=S1 temp_c=37 spare_pct=99 spare_limit_pct=10 \
             worn_pct=7 media_errors=5 new_media_errors=0 error_log_entries=6 unsafe_shutdowns=16 \
             power_on_hours=24479 written_tb=1.0 warm_minutes=11 hot_minutes=12 warnings=- \
             age_secs=9\n"
        );
    }

    #[test]
    fn what_is_wrong_with_a_disk_is_an_alarm() {
        for (bit, alarm) in [
            (0, "DISK_FAILING: /dev/nvme3n1 (serial S1): it has hardly any spare"),
            (1, "DISK_HOT: /dev/nvme3n1 (serial S1): its temperature is outside of its limits (37 C)"),
            (2, "DISK_FAILING: /dev/nvme3n1 (serial S1): it had so many errors"),
            (3, "DISK_FAILING: /dev/nvme3n1 (serial S1): it does not take writes"),
            (4, "DISK_FAILING: /dev/nvme3n1 (serial S1): it can lose its write cache"),
        ] {
            let alarms = alarms_of(|page| page[0] = 1 << bit, 0);
            assert!(alarms.len() == 1 && alarms[0].starts_with(alarm), "{alarms:?}");
        }
        // Not used by the engine.
        assert_eq!(alarms_of(|page| page[0] = 1 << 5, 0), [""; 0]);
        assert_eq!(alarms_of(|page| page[5] = 89, 0), [""; 0]);
        let worn = alarms_of(|page| page[5] = 90, 0);
        assert!(worn.len() == 1 && worn[0].starts_with("DISK_WORN: /dev/nvme3n1 (serial S1): 90 %"), "{worn:?}");
        let media = alarms_of(|_| {}, 2);
        assert!(media.len() == 1 && media[0].starts_with("DISK_MEDIA_ERRORS: /dev/nvme3n1 (serial S1): "), "{media:?}");
        assert!(media[0].contains("2 times since") && media[0].contains("5 times in"), "{media:?}");
        let all = alarms_of(|page| (page[0], page[5]) = (0b11111, 100), 1);
        assert_eq!(all.len(), 4, "{all:?}");
    }

    #[test]
    fn a_disk_that_says_nothing_is_unknown_and_no_alarm() {
        let mut disk = DiskHealth { path: "/dev/sdb".into(), ..Default::default() };
        let mut out = String::new();
        render(std::slice::from_ref(&disk), &mut out);
        assert_eq!(out, "disk_health: disk=/dev/sdb serial=- unknown (not read yet)\n");
        out.clear();
        disk.error = Some("it is not an NVMe disk".into());
        render(&[disk], &mut out);
        assert_eq!(out, "disk_health: disk=/dev/sdb serial=- unknown (it is not an NVMe disk)\n");
    }

    /// Disks by path, with a serial number and a page or an error.
    #[derive(Default)]
    struct Fake {
        disks: Vec<(&'static str, &'static str, Result<Page, String>)>,
        reads: Mutex<Vec<String>>,
    }

    impl Source for Fake {
        fn members(&self) -> Option<Vec<Member>> {
            Some(self.disks.iter().map(|(path, ..)| Member { pd_id: format!("pd of {path}"), path: path.into() }).collect())
        }
        fn identity(&self, path: &Path) -> (String, String) {
            let disk = self.disks.iter().find(|disk| Path::new(disk.0) == path).unwrap();
            (disk.1.into(), "model".into())
        }
        fn read(&self, path: &Path) -> Result<Page, String> {
            self.reads.lock().unwrap().push(path.display().to_string());
            self.disks.iter().find(|disk| Path::new(disk.0) == path).unwrap().2.clone()
        }
    }

    fn with_media_errors(count: u8) -> Result<Page, String> {
        let mut page = page();
        page[160] = count;
        Ok(page)
    }

    struct Bench {
        monitor: DiskHealthMonitor,
        fake: Fake,
        first: HashMap<String, u64>,
        now: Instant,
    }

    impl Bench {
        fn new() -> Self {
            let monitor = DiskHealthMonitor::default();
            monitor.shared.running.store(true, Ordering::Relaxed);
            Self { monitor, fake: Fake::default(), first: HashMap::new(), now: Instant::now() }
        }
        /// Returns which disks it read, and what is known after it.
        fn look(&mut self, after: Duration, disks: Vec<(&'static str, &'static str, Result<Page, String>)>) -> (Vec<String>, Vec<DiskHealth>) {
            self.now += after;
            self.fake.disks = disks;
            let members = self.fake.members().unwrap();
            self.monitor.shared.look(&self.fake, members, &mut self.first, self.now);
            (std::mem::take(&mut *self.fake.reads.lock().unwrap()), self.monitor.snapshot())
        }
    }

    #[test]
    fn media_errors_count_from_the_first_look() {
        let mut bench = Bench::new();
        let (_, seen) = bench.look(Duration::ZERO, vec![("/dev/a", "A", with_media_errors(5))]);
        assert_eq!((seen[0].new_media_errors, &*seen[0].pd_id), (0, "pd of /dev/a"));
        let (_, seen) = bench.look(INTERVAL, vec![("/dev/a", "A", with_media_errors(8))]);
        assert_eq!(seen[0].new_media_errors, 3);
        // It was pulled and has another name now.
        bench.look(LOOK_FOR_DISKS, vec![]);
        let (_, seen) = bench.look(LOOK_FOR_DISKS, vec![("/dev/b", "A", with_media_errors(9))]);
        assert_eq!((seen.len(), seen[0].new_media_errors), (1, 4));
        // Just pulled: the pool still has it.
        let (_, seen) = bench.look(LOOK_FOR_DISKS, vec![("/dev/b", "", Err("gone".into()))]);
        assert_eq!((&*seen[0].serial, seen[0].new_media_errors), ("A", 4));
        // Another disk at the place of the old one.
        let (_, seen) = bench.look(LOOK_FOR_DISKS, vec![("/dev/b", "B", with_media_errors(200))]);
        assert_eq!((seen.len(), seen[0].new_media_errors), (1, 0));
    }

    #[test]
    fn disks_are_read_when_it_is_their_turn() {
        let mut bench = Bench::new();
        let a = || ("/dev/a", "A", with_media_errors(0));
        let b = || ("/dev/b", "B", Err("no answer".into()));
        assert_eq!(bench.look(Duration::ZERO, vec![a()]).0, ["/dev/a"]);
        // A new one at once. One that does not answer is not asked more often than others.
        let (reads, seen) = bench.look(LOOK_FOR_DISKS, vec![a(), b()]);
        assert_eq!((reads.as_slice(), seen[1].error.as_deref()), (&["/dev/b".to_string()][..], Some("no answer")));
        assert_eq!(bench.look(LOOK_FOR_DISKS, vec![a(), b()]).0, [""; 0]);
        assert_eq!(bench.look(INTERVAL - LOOK_FOR_DISKS * 2, vec![a(), b()]).0, ["/dev/a"]);
        assert_eq!(bench.look(LOOK_FOR_DISKS, vec![a(), b()]).0, ["/dev/b"]);
    }

    #[test]
    fn what_a_disk_said_stays_when_it_does_not_answer_any_more() {
        let mut bench = Bench::new();
        let mut failing = page();
        failing[0] = 4;
        bench.look(Duration::ZERO, vec![("/dev/a", "A", Ok(failing))]);
        let (_, seen) = bench.look(INTERVAL, vec![("/dev/a", "A", Err("I/O error".into()))]);
        let mut out = String::new();
        render(&seen, &mut out);
        assert!(out.contains("last_read_failed (I/O error)\nDISK_FAILING: "), "{out}");
        let (_, seen) = bench.look(INTERVAL, vec![("/dev/a", "A", Ok(page()))]);
        assert_eq!((seen[0].error.as_deref(), seen[0].health.as_ref().unwrap().critical_warning), (None, 0));
    }

    /// Its first disk is fine, its second one never answers.
    struct Stuck {
        answer: Mutex<mpsc::Receiver<()>>,
        asked: mpsc::Sender<()>,
    }

    impl Source for Stuck {
        fn members(&self) -> Option<Vec<Member>> {
            Some(["/dev/a", "/dev/b"].map(|path| Member { pd_id: path.into(), path: path.into() }).into())
        }
        fn identity(&self, path: &Path) -> (String, String) {
            (path.display().to_string(), String::new())
        }
        fn read(&self, path: &Path) -> Result<Page, String> {
            if path == Path::new("/dev/b") {
                self.asked.send(()).unwrap();
                let _ = self.answer.lock().unwrap().recv();
            }
            Ok(page())
        }
    }

    #[test]
    fn a_disk_that_does_not_answer_holds_up_nobody() {
        let (answer, wait) = mpsc::channel();
        let (asked, is_asked) = mpsc::channel();
        let monitor = DiskHealthMonitor::start_with(Stuck { answer: Mutex::new(wait), asked });
        is_asked.recv_timeout(Duration::from_secs(10)).unwrap();
        let started = Instant::now();
        let seen = monitor.snapshot();
        assert!(seen[0].health.is_some() && seen[1].health.is_none());
        assert!(started.elapsed() < STOP_WAIT / 2);
        monitor.stop();
        assert!(started.elapsed() < STOP_WAIT * 5, "{:?}", started.elapsed());
        // The thread ends when the disk answers at last.
        let shared = Arc::downgrade(&monitor.shared);
        drop(monitor);
        drop(answer);
        while shared.strong_count() > 0 {
            assert!(started.elapsed() < Duration::from_secs(20));
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn a_stop_does_not_wait_for_the_next_look() {
        let monitor = DiskHealthMonitor::start_with(Fake::default());
        let started = Instant::now();
        monitor.stop();
        assert!(started.elapsed() < STOP_WAIT);
        monitor.stop();
        assert!(DiskHealthMonitor::start(None).snapshot().is_empty());
    }

    #[test]
    fn a_pool_of_files_has_disks_that_are_unknown() {
        let dir = tempfile::tempdir().unwrap();
        let open = |i: usize| {
            onyx_chunklet::io::RawDevice::open_or_create(&dir.path().join(format!("pd{i}")), 4 << 30).unwrap()
        };
        let pool = Pool::create((0..2).map(open).collect(), Default::default()).unwrap();
        let monitor = DiskHealthMonitor::start(Some(&pool));
        let started = Instant::now();
        let seen = loop {
            let seen = monitor.snapshot();
            if seen.len() == 2 && seen.iter().all(|disk| disk.error.is_some()) {
                break seen;
            }
            assert!(started.elapsed() < Duration::from_secs(10), "{seen:?}");
            thread::sleep(Duration::from_millis(5));
        };
        assert_eq!(seen[0].error.as_deref(), Some("it is not an NVMe disk"));
        assert!(seen.iter().all(|disk| disk.health.is_none() && disk.serial.is_empty()));
        // It does not keep the pool open.
        drop(monitor);
        assert_eq!(Arc::strong_count(&pool), 1);
    }

    #[test]
    fn a_device_that_is_no_nvme_disk_gets_no_command() {
        assert_eq!(nvme_name(Path::new("/dev/null")).unwrap_err(), "it is not an NVMe disk");
        assert!(nvme_name(Path::new("/dev/there-is-none")).unwrap_err().contains("No such file"));
        assert!(read_page(Path::new("/dev/there-is-none")).unwrap_err().contains("No such file"));
        // The kernel says no.
        assert!(read_page(Path::new("/dev/null")).is_err());
        assert_eq!(std::mem::size_of::<AdminCommand>(), 72);
        assert_eq!(NVME_IOCTL_ADMIN_CMD, 0xc048_4e41);
    }

    /// Reads the disks of this machine and shows them: `cargo test --lib -- --ignored --nocapture
    /// the_disks_of_this_machine`. To be compared with `nvme smart-log`.
    #[test]
    #[ignore = "needs root and NVMe disks"]
    fn the_disks_of_this_machine() {
        let source = PoolDisks(std::sync::Weak::new());
        for entry in std::fs::read_dir("/sys/block").unwrap().flatten() {
            let path = Path::new("/dev").join(entry.file_name());
            if nvme_name(&path).is_err() {
                continue;
            }
            let (serial, model) = source.identity(&path);
            let started = Instant::now();
            let page = source.read(&path).unwrap();
            println!("{} {serial} {model} in {:?}", path.display(), started.elapsed());
            println!("{}", serde_json::to_string(&NvmeHealth::parse(&page)).unwrap());
        }
    }
}
