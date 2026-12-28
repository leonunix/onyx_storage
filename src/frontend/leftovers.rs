//! The kernel keeps the devices of an engine that was killed. Nobody can use them any more,
//! but they stay in `/dev` until someone deletes them or the machine restarts.

use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use libublk::ctrl::UblkCtrl;

use crate::error::{OnyxError, OnyxResult};
use crate::frontend::devices::LINKS;
use crate::frontend::links;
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

/// Delete the devices that no engine serves any more. The others are not touched.
pub fn remove_leftovers() -> Leftovers {
    let mut leftovers = Leftovers::default();
    for id in device_ids(Path::new(DEVICES)) {
        let node = PathBuf::from(format!("/dev/ublkc{id}"));
        // Where libublk writes down what it made.
        let state = PathBuf::from(format!("{}/{id:04}.json", UblkCtrl::run_dir()));
        let deleted = match look_at(&node, &state) {
            Ok(Device::Left(_node)) => {
                let unlinked = links::remove(Path::new(LINKS), id);
                unlinked.map_err(OnyxError::from).and_then(|()| delete(id))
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

fn look_at(node: &Path, state: &Path) -> OnyxResult<Device> {
    if !is_ours(state) {
        return Ok(Device::Foreign);
    }
    // One process at a time can open it, and whoever serves a device has it open.
    match File::open(node) {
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

fn delete(id: u32) -> OnyxResult<()> {
    let failed = |error| OnyxError::Ublk(format!("cannot delete it: {error:?}"));
    let ctrl = UblkCtrl::new_simple(id as i32).map_err(failed)?;
    // The other way waits until the last user has closed the block device, and a file system
    // may still be mounted on it.
    ctrl.del_dev_async().map_err(failed)?;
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
        assert!(matches!(look_at(&node, &state), Ok(Device::Foreign)), "no state");
        for (text, ours) in [
            ("", false),
            ("{}", false),
            (r#"{"target": {"tgt_type": "loop"}}"#, false),
            (r#"{"target": {"tgt_type": "onyx-v"}}"#, true),
        ] {
            std::fs::write(&state, text).unwrap();
            let device = look_at(&node, &state).unwrap();
            assert_eq!(matches!(device, Device::Left(_)), ours, "{text}: {device:?}");
            assert_eq!(matches!(device, Device::Foreign), !ours, "{text}: {device:?}");
        }
        std::fs::remove_file(&node).unwrap();
        assert!(look_at(&node, &state).is_err());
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
            let device = look_at(&node, &state).unwrap();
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
