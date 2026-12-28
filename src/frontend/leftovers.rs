//! The kernel keeps the devices of an engine that was killed. Nobody can use them any more,
//! but they stay in `/dev` until someone deletes them or the machine restarts.

use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use libublk::ctrl::UblkCtrl;

use crate::error::{OnyxError, OnyxResult};
use crate::frontend::devices::LINKS;
use crate::frontend::{control, links};
use crate::frontend::ublk::DEVICE_NAME_PREFIX;

const DEVICES: &str = "/sys/class/ublk-char";

#[derive(Debug, Default)]
pub struct Leftovers {
    pub removed: usize,
    /// Served by an engine that runs.
    pub in_use: usize,
    /// Made by other programs, or only being made.
    pub foreign: usize,
    pub failed: Vec<(u32, OnyxError)>,
}

/// "ox"
const MARK: u64 = 0x6f78;
/// Of Linux.
const PID_BITS: u32 = 22;
const START_BITS: u32 = 26;

/// A process, also when another one has its number later on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Server {
    pid: u32,
    /// When it started, in ticks. As much of it as there is room for: a week.
    started: u32,
}

impl Server {
    /// `None` if there is no such process, or if it has ended.
    fn find(pid: u32) -> Option<Self> {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        // The name before that can have anything in it.
        let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
        let state = fields.next()?;
        let started: u64 = fields.nth(18)?.parse().ok()?;
        let started = (started & ((1 << START_BITS) - 1)) as u32;
        (!["Z", "X"].contains(&state)).then_some(Self { pid, started })
    }

    fn mark(self) -> u64 {
        MARK << 48 | u64::from(self.pid) << START_BITS | u64::from(self.started)
    }

    /// The one that serves a device with this mark. `None` if it is not one of ours.
    fn in_mark(mark: u64) -> Option<Self> {
        let pid = (mark >> START_BITS) as u32 & ((1 << PID_BITS) - 1);
        let started = mark as u32 & ((1 << START_BITS) - 1);
        (mark >> 48 == MARK).then_some(Self { pid, started })
    }
}

/// The kernel keeps this number with a device, for whoever made it: that it is ours, and which
/// process serves it.
pub(super) fn mark() -> u64 {
    let pid = std::process::id();
    Server::find(pid).unwrap_or(Server { pid, started: 0 }).mark()
}

/// Delete the devices that no engine serves any more. The others are not touched.
pub fn remove_leftovers() -> Leftovers {
    let mut leftovers = Leftovers::default();
    for id in device_ids(Path::new(DEVICES)) {
        let node = PathBuf::from(format!("/dev/ublkc{id}"));
        // Where libublk writes down what it made. Our devices had no mark at first.
        let state = PathBuf::from(format!("{}/{id:04}.json", UblkCtrl::run_dir()));
        let server = control::info(id).ok().and_then(|info| Server::in_mark(info.ublksrv_flags));
        let deleted = match look_at(&node, server, &state) {
            Ok(Device::Left(_node)) => {
                let unlinked = links::remove(Path::new(LINKS), id);
                unlinked.map_err(OnyxError::from).and_then(|()| delete(id, &state))
            }
            Ok(Device::InUse) => {
                leftovers.in_use += 1;
                continue;
            }
            Ok(Device::Foreign) => {
                leftovers.foreign += 1;
                continue;
            }
            Err(error) => Err(error),
        };
        match deleted {
            Ok(()) => leftovers.removed += 1,
            // Someone else was faster.
            Err(_) if !exists(id) => {}
            Err(error) => leftovers.failed.push((id, error)),
        }
    }
    leftovers
}

#[derive(Debug)]
enum Device {
    /// With its node, which nobody else can open meanwhile.
    Left(#[allow(dead_code)] File),
    InUse,
    Foreign,
}

fn look_at(node: &Path, server: Option<Server>, state: &Path) -> OnyxResult<Device> {
    if server.is_none() && !is_ours(state) {
        return Ok(Device::Foreign);
    }
    // One process at a time can open it, and whoever serves a device has it open.
    match File::open(node) {
        Ok(node) if server.is_some() => {
            let lives = server.is_some_and(|server| Server::find(server.pid) == Some(server));
            Ok(if lives { Device::Foreign } else { Device::Left(node) })
        }
        // The state is written after the device was made. An older one is about an earlier
        // device with this number, and this one may be about to be served.
        Ok(node) if state.metadata()?.modified()? < node.metadata()?.modified()? => {
            Ok(Device::Foreign)
        }
        Ok(node) => Ok(Device::Left(node)),
        Err(error) if error.kind() == ErrorKind::ResourceBusy => Ok(Device::InUse),
        Err(error) => Err(error.into()),
    }
}

/// No if there is no state: another program's device, or one that is only being made.
fn is_ours(state: &Path) -> bool {
    let state = std::fs::read(state).unwrap_or_default();
    let state: serde_json::Value = serde_json::from_slice(&state).unwrap_or_default();
    let name = state["target"]["tgt_type"].as_str();
    name.is_some_and(|name| name.starts_with(DEVICE_NAME_PREFIX))
}

fn delete(id: u32, state: &Path) -> OnyxResult<()> {
    control::delete(id)?;
    let _ = std::fs::remove_file(state);
    if exists(id) {
        return Err(OnyxError::Ublk("it is still there after it was deleted".into()));
    }
    Ok(())
}

/// None if the driver is not loaded.
fn device_ids(devices: &Path) -> Vec<u32> {
    let entries = std::fs::read_dir(devices).into_iter().flatten().flatten();
    let names = entries.filter_map(|entry| entry.file_name().into_string().ok());
    let mut ids: Vec<u32> =
        names.filter_map(|name| name.strip_prefix("ublkc")?.parse().ok()).collect();
    ids.sort_unstable();
    ids
}

fn exists(id: u32) -> bool {
    Path::new(DEVICES).join(format!("ublkc{id}")).exists()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn only_our_own_devices_can_be_left() {
        let dir = tempfile::tempdir().unwrap();
        let (node, state) = (dir.path().join("ublkc3"), dir.path().join("0003.json"));
        std::fs::write(&node, "").unwrap();
        assert!(matches!(look_at(&node, None, &state), Ok(Device::Foreign)), "no state");
        for (text, ours) in [
            ("", false),
            ("{}", false),
            (r#"{"target": {"tgt_type": "loop"}}"#, false),
            (r#"{"target": {"tgt_type": "onyx-v"}}"#, true),
        ] {
            std::fs::write(&state, text).unwrap();
            let device = look_at(&node, None, &state).unwrap();
            assert_eq!(matches!(device, Device::Left(_)), ours, "{text}: {device:?}");
            assert_eq!(matches!(device, Device::Foreign), !ours, "{text}: {device:?}");
        }
        std::fs::remove_file(&node).unwrap();
        assert!(look_at(&node, None, &state).is_err());
    }

    #[test]
    fn a_marked_device_is_left_when_its_process_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let (node, state) = (dir.path().join("ublkc3"), dir.path().join("0003.json"));
        std::fs::write(&node, "").unwrap();
        assert_eq!(Server::in_mark(0), None);
        assert_eq!(Server::in_mark(0xbeef), None);
        let own = Server::in_mark(mark()).unwrap();
        assert_eq!(own.pid, std::process::id());
        let look = |server: Server| look_at(&node, Some(server), &state).unwrap();
        assert!(matches!(look(own), Device::Foreign), "being made");
        let mut process = std::process::Command::new("sleep").arg("100").spawn().unwrap();
        let other = Server::find(process.id()).unwrap();
        assert_eq!(Server::in_mark(other.mark()), Some(other));
        assert!(matches!(look(other), Device::Foreign));
        let earlier = Server { started: other.started.wrapping_sub(1), ..other };
        assert!(matches!(look(earlier), Device::Left(_)), "another process has its number");
        process.kill().unwrap();
        // It has ended, but nobody has asked for its status yet.
        while matches!(look(other), Device::Foreign) {
            std::thread::sleep(Duration::from_millis(1));
        }
        process.wait().unwrap();
        assert!(matches!(look(other), Device::Left(_)));
    }

    #[test]
    fn a_device_that_is_being_made_is_not_left() {
        let dir = tempfile::tempdir().unwrap();
        let (node, state) = (dir.path().join("ublkc3"), dir.path().join("0003.json"));
        std::fs::write(&state, r#"{"target": {"tgt_type": "onyx-old"}}"#).unwrap();
        let made = File::create(&node).unwrap();
        let written = state.metadata().unwrap().modified().unwrap();
        for (later, being_made) in [(1, true), (0, false)] {
            made.set_modified(written + Duration::from_millis(later)).unwrap();
            let device = look_at(&node, None, &state).unwrap();
            assert_eq!(matches!(device, Device::Foreign), being_made, "{later}: {device:?}");
        }
    }

    #[test]
    fn devices_are_found_by_their_names() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["ublkc12", "ublkc3", "ublkb3", "ublkc", "other"] {
            std::fs::write(dir.path().join(name), "").unwrap();
        }
        assert_eq!(device_ids(dir.path()), [3, 12]);
        assert!(device_ids(&dir.path().join("none")).is_empty(), "no driver");
    }
}
