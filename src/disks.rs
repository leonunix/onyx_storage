//! The disks of this machine, and which of them a pool can be made of.

use std::collections::BTreeSet;
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use onyx_chunklet::io::RawDevice;
use onyx_chunklet::ops;
use serde::Serialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskState {
    Blank,
    /// A partition table, a file system or anything else that is not zero.
    HasData,
    /// Of a pool that no engine has open.
    InPool,
    /// Mounted, swap, part of another device, or of the pool of an engine that runs.
    InUse,
    Unreadable,
}

#[derive(Clone, Debug, Serialize)]
pub struct Disk {
    pub path: PathBuf,
    pub model: String,
    pub serial: String,
    pub size_bytes: u64,
    pub rotational: bool,
    pub state: DiskState,
    /// Why it is in that state.
    pub detail: String,
    pub pool_id: Option<String>,
}

const SYS_BLOCK: &str = "/sys/block";

/// The whole disks that are hardware, sorted by path. Only reads them.
pub fn list() -> Vec<Disk> {
    let entries = std::fs::read_dir(SYS_BLOCK).into_iter().flatten().flatten();
    let names = entries
        .filter(|entry| entry.path().join("device").exists())
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|name| !name.starts_with("ublk") && !name.starts_with("sr"));
    // Those of NVMe's own multipath have no node.
    let mut names: Vec<String> = names.filter(|name| Path::new("/dev").join(name).exists()).collect();
    names.sort_by_key(|name| natural_order(name));
    names.iter().map(|name| describe(name)).filter(|disk| disk.size_bytes > 0).collect()
}

/// `nvme10n1` comes after `nvme9n1`.
fn natural_order(name: &str) -> Vec<(String, u64)> {
    let mut parts = Vec::new();
    let mut rest = name;
    while !rest.is_empty() {
        let text = rest.find(|c: char| c.is_ascii_digit()).unwrap_or(rest.len());
        let digits = rest[text..].find(|c: char| !c.is_ascii_digit()).map_or(rest.len(), |n| text + n);
        parts.push((rest[..text].to_string(), rest[text..digits].parse().unwrap_or(0)));
        rest = &rest[digits..];
    }
    parts
}

fn describe(name: &str) -> Disk {
    let sys = Path::new(SYS_BLOCK).join(name);
    let read = |file: &str| {
        let text = std::fs::read_to_string(sys.join(file)).unwrap_or_default();
        text.trim_matches(|c: char| c.is_whitespace() || c == '\0').to_string()
    };
    let path = Path::new("/dev").join(name);
    let (state, detail, pool_id) = inspect(&path, || users_of(&sys));
    Disk {
        model: read("device/model"),
        serial: read("device/serial"),
        // In units of 512 bytes, whatever the sectors of the disk are.
        size_bytes: read("size").parse::<u64>().unwrap_or(0) * 512,
        rotational: read("queue/rotational") == "1",
        path,
        state,
        detail,
        pool_id,
    }
}

fn inspect(path: &Path, users: impl Fn() -> Vec<String>) -> (DiskState, String, Option<String>) {
    // Before it is opened for writing. For a block device this fails while the kernel has it
    // or a partition of it in use. It is closed again at once: below, others open it the same way.
    let exclusive = std::fs::OpenOptions::new().read(true).custom_flags(libc::O_EXCL).open(path);
    if let Err(error) = exclusive.map(drop) {
        let users = users();
        return match error.raw_os_error() {
            Some(libc::EBUSY) if users.is_empty() => (DiskState::InUse, error.to_string(), None),
            Some(libc::EBUSY) => (DiskState::InUse, users.join(", "), None),
            _ => (DiskState::Unreadable, error.to_string(), None),
        };
    }
    let probed = RawDevice::open(path).and_then(|raw| ops::probe_pool_id(&raw));
    match probed {
        Err(error) => (DiskState::Unreadable, error.to_string(), None),
        Ok(Some(id)) if is_locked(path) => {
            (DiskState::InUse, "an engine that runs has it".into(), Some(id.to_string()))
        }
        Ok(Some(id)) => (DiskState::InPool, format!("part of pool {id}"), Some(id.to_string())),
        Ok(None) => match ops::open_new_disk(path, false) {
            Ok(_) => (DiskState::Blank, String::new(), None),
            Err(error) => (DiskState::HasData, error.to_string(), None),
        },
    }
}

/// Whether an engine has the disk: each keeps an exclusive lock on those of its pool.
fn is_locked(path: &Path) -> bool {
    let Ok(file) = std::fs::File::open(path) else {
        return false;
    };
    // SAFETY: the descriptor stays open during the call, and closing it gives the lock back.
    let locked = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) };
    locked != 0
}

/// What uses the disk, a partition of it, or a device that is made of one of these.
fn users_of(sys: &Path) -> Vec<String> {
    let mounts = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    let swaps = std::fs::read_to_string("/proc/swaps").unwrap_or_default();
    let mut users = BTreeSet::new();
    let mut devices = vec![sys.to_path_buf()];
    while let Some(device) = devices.pop() {
        let Some(name) = device.file_name().map(|name| name.to_string_lossy().into_owned()) else {
            continue;
        };
        let number = std::fs::read_to_string(device.join("dev")).unwrap_or_default();
        users.extend(mount_points(&mounts, number.trim()).map(|at| format!("mounted on {at}")));
        let node = format!("/dev/{name}");
        if swaps.lines().any(|line| line.split_whitespace().next() == Some(&node)) {
            users.insert("swap space".into());
        }
        let below = std::fs::read_dir(&device).into_iter().flatten().flatten();
        devices.extend(below.map(|e| e.path()).filter(|path| path.join("partition").exists()));
        for holder in std::fs::read_dir(device.join("holders")).into_iter().flatten().flatten() {
            users.insert(format!("part of {}", holder.file_name().to_string_lossy()));
            devices.push(Path::new(SYS_BLOCK).join(holder.file_name()));
        }
    }
    users.into_iter().collect()
}

/// Where the device `number` (`major:minor`) is mounted, according to `mountinfo`.
fn mount_points<'a>(mountinfo: &'a str, number: &'a str) -> impl Iterator<Item = &'a str> {
    mountinfo.lines().filter_map(move |line| {
        let mut fields = line.split_whitespace().skip(2);
        (fields.next() == Some(number)).then_some(())?;
        fields.nth(1)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn inspect_file(path: &Path) -> (DiskState, String, Option<String>) {
        inspect(path, Vec::new)
    }

    #[test]
    fn disks_are_sorted_by_number() {
        let mut names = ["nvme10n1", "sda", "nvme9n1", "nvme9n2", "nvme0n1", "sdab"];
        names.sort_by_key(|name| natural_order(name));
        assert_eq!(names, ["nvme0n1", "nvme9n1", "nvme9n2", "nvme10n1", "sda", "sdab"]);
    }

    #[test]
    fn a_disk_is_blank_has_data_or_is_in_a_pool() {
        let dir = tempfile::tempdir().unwrap();
        let paths: Vec<_> = (0..2).map(|i| dir.path().join(format!("pd{i}"))).collect();
        let open = || {
            let open = |path: &PathBuf| RawDevice::open_or_create(path, 4 << 30).unwrap();
            paths.iter().map(open).collect::<Vec<_>>()
        };
        drop(open());
        assert_eq!(inspect_file(&paths[0]).0, DiskState::Blank);

        let pool = onyx_chunklet::Pool::create(open(), Default::default()).unwrap();
        let id = pool.id().to_string();
        let (state, _, pool_id) = inspect_file(&paths[1]);
        assert_eq!((state, pool_id.as_deref()), (DiskState::InUse, Some(&*id)));
        drop(pool);
        let (state, detail, pool_id) = inspect_file(&paths[1]);
        assert_eq!((state, pool_id.as_deref()), (DiskState::InPool, Some(&*id)));
        assert!(detail.contains(&id), "{detail}");

        let other = dir.path().join("other");
        let mut file = std::fs::File::create(&other).unwrap();
        file.set_len(4 << 30).unwrap();
        file.write_all(&[0; 510]).unwrap();
        file.write_all(&[0x55, 0xaa]).unwrap();
        assert_eq!(inspect_file(&other).0, DiskState::HasData);
        assert_eq!(inspect_file(&dir.path().join("none")).0, DiskState::Unreadable);
    }

    #[test]
    fn mount_points_come_from_mountinfo() {
        let mountinfo = "36 35 98:0 / /mnt/a rw - ext3 /dev/root rw\n\
                         37 35 98:01 / /mnt/b rw - xfs /dev/b rw\n\
                         38 35 98:0 /sub /mnt/c rw,noatime shared:1 - ext3 /dev/root rw\n";
        assert_eq!(mount_points(mountinfo, "98:0").collect::<Vec<_>>(), ["/mnt/a", "/mnt/c"]);
        assert_eq!(mount_points(mountinfo, "8:0").count(), 0);
    }
}
