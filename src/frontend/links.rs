//! `/dev/onyx/<uuid of the volume>` leads to its block device. The kernel numbers the devices
//! anew at every start; these paths stay the same.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

use crate::types::VolumeUuid;

/// Lead `uuid` to device `id`, wherever it led before.
pub(super) fn make(links: &Path, uuid: VolumeUuid, id: u32) -> io::Result<()> {
    std::fs::create_dir_all(links)?;
    let _lock = lock(links)?;
    // An engine that was killed may have had a device of that number.
    remove_all(links, id)?;
    let new = links.join(".new");
    match std::fs::remove_file(&new) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        _ => std::os::unix::fs::symlink(target(id), &new)?,
    }
    std::fs::rename(new, links.join(uuid.to_string()))
}

/// To be called before another device can get the number `id`.
pub(super) fn remove(links: &Path, id: u32) -> io::Result<()> {
    match lock(links) {
        Ok(_lock) => remove_all(links, id),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Engines on the same machine share the directory. Without the lock one of them could remove
/// a link that another one has just led elsewhere.
fn lock(links: &Path) -> io::Result<File> {
    let links = File::open(links)?;
    links.lock()?;
    Ok(links)
}

/// Those to `id`, and those to devices that are gone.
fn remove_all(links: &Path, id: u32) -> io::Result<()> {
    for link in std::fs::read_dir(links)? {
        let link = link?.path();
        if std::fs::read_link(&link).is_ok_and(|to| to == target(id)) || !link.exists() {
            std::fs::remove_file(link)?;
        }
    }
    Ok(())
}

fn target(id: u32) -> PathBuf {
    PathBuf::from(format!("../ublkb{id}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_link_leads_to_the_device_its_volume_has_now() {
        let dir = tempfile::tempdir().unwrap();
        let links = dir.path().join("onyx");
        let (a, b) = (VolumeUuid::random(), VolumeUuid::random());
        let leads_to = |uuid: VolumeUuid| std::fs::read_link(links.join(uuid.to_string())).ok();
        let device = |id: u32| dir.path().join(format!("ublkb{id}"));
        for id in [1, 2, 11] {
            std::fs::write(device(id), "").unwrap();
        }
        remove(&links, 1).unwrap();

        make(&links, a, 1).unwrap();
        make(&links, b, 11).unwrap();
        assert_eq!((leads_to(a), leads_to(b)), (Some(target(1)), Some(target(11))));

        make(&links, a, 2).unwrap();
        remove(&links, 1).unwrap();
        assert_eq!((leads_to(a), leads_to(b)), (Some(target(2)), Some(target(11))));

        // As after a kill: `a` still leads to the number that `b` gets.
        make(&links, b, 2).unwrap();
        assert_eq!((leads_to(a), leads_to(b)), (None, Some(target(2))));

        make(&links, a, 11).unwrap();
        std::fs::remove_file(device(11)).unwrap();
        remove(&links, 1).unwrap();
        assert_eq!((leads_to(a), leads_to(b)), (None, Some(target(2))), "device 11 is gone");

        remove(&links, 2).unwrap();
        assert_eq!(std::fs::read_dir(&links).unwrap().count(), 0);
    }
}
