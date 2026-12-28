//! The block devices of the volumes that are served, one thread each. They come and go while
//! the engine runs: a new volume gets one, a deleted volume loses it.

use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::error::{OnyxError, OnyxResult};
use crate::types::VolumeUuid;

/// Tells the kernel to stop a device. Returns when the last request of the device is done,
/// so it blocks for as long as a write waits for space in the log.
type StopDevice = fn(u32) -> OnyxResult<()>;

/// Told by a device what id the kernel gave it.
pub(crate) type Ready = Box<dyn FnOnce(u32) + Send + Sync>;

#[derive(Clone)]
pub(crate) struct BlockDevices {
    shared: Arc<Shared>,
}

struct Shared {
    stop_device: StopDevice,
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Default)]
struct State {
    devices: Vec<Device>,
    /// No more of them: the service stops.
    closed: bool,
    started: u64,
}

struct Device {
    /// A volume of the same name may be made while the device of the old one still goes.
    nr: u64,
    volume: String,
    /// `None` until the kernel has it.
    id: Option<u32>,
    stopping: bool,
}

/// One device: what [`BlockDevices::start`] returns.
#[derive(Clone, Copy)]
pub(crate) struct DeviceNr(u64);

impl BlockDevices {
    pub(crate) fn new(stop_device: StopDevice) -> Self {
        let shared = Shared {
            stop_device,
            state: Mutex::default(),
            changed: Condvar::new(),
        };
        Self { shared: Arc::new(shared) }
    }

    /// Serve `volume` on a thread of its own. `run` returns when the device is gone.
    pub(crate) fn start(
        &self,
        volume: &str,
        run: impl FnOnce(Ready) -> OnyxResult<()> + Send + 'static,
    ) -> OnyxResult<DeviceNr> {
        let nr = {
            let mut state = self.shared.state.lock().unwrap();
            if state.closed {
                return Err(OnyxError::Config("the engine is shutting down".into()));
            }
            if state.devices.iter().any(|d| d.volume == volume && !d.stopping) {
                return Err(OnyxError::Config(format!("volume '{volume}' has a device already")));
            }
            state.started += 1;
            let nr = state.started;
            let volume = volume.to_string();
            state.devices.push(Device { nr, volume, id: None, stopping: false });
            nr
        };
        // Also if the thread cannot be made, or panics.
        let gone = Gone { shared: self.shared.clone(), nr };
        let volume = volume.to_string();
        std::thread::Builder::new()
            .name(format!("ublk-{volume}"))
            .spawn(move || {
                let shared = gone.shared.clone();
                match run(Box::new(move |id| shared.ready(nr, id))) {
                    Ok(()) => tracing::info!(volume, "ublk device stopped"),
                    Err(error) => tracing::error!(volume, %error, "ublk device failed"),
                }
                drop(gone);
            })?;
        Ok(DeviceNr(nr))
    }

    /// Wait until the device can be used, and return its id. `None`: it failed.
    pub(crate) fn wait_ready(&self, device: DeviceNr) -> Option<u32> {
        let mut state = self.shared.state.lock().unwrap();
        loop {
            let id = state.devices.iter().find(|d| d.nr == device.0)?.id;
            if id.is_some() {
                return id;
            }
            state = self.shared.changed.wait(state).unwrap();
        }
    }

    /// The device that serves `volume`.
    pub(crate) fn id_of(&self, volume: &str) -> Option<u32> {
        let state = self.shared.state.lock().unwrap();
        state.devices.iter().find(|d| d.volume == volume && !d.stopping)?.id
    }

    pub(crate) fn ids(&self) -> Vec<u32> {
        let state = self.shared.state.lock().unwrap();
        state.devices.iter().filter_map(|d| d.id).collect()
    }

    /// Whether a block device is still there. The node of one that is stopped goes away even if
    /// a mounted file system keeps the device.
    pub(crate) fn any_node_left(&self) -> bool {
        let state = self.shared.state.lock().unwrap();
        let there = |id| std::path::Path::new(&device_path(id)).exists();
        state.devices.iter().any(|d| d.id.is_none_or(there))
    }

    /// Stop the device of `volume`, if there is one.
    pub(crate) fn stop(&self, volume: &str) {
        self.shared.stop_where(&mut self.shared.state.lock().unwrap(), |d| d.volume == volume);
    }

    /// Stop them all, and start no more.
    pub(crate) fn stop_all(&self) {
        let mut state = self.shared.state.lock().unwrap();
        state.closed = true;
        self.shared.stop_where(&mut state, |_| true);
    }

    /// Wait until no device of `volume` is left, or of any volume. Returns the volumes that
    /// still have one after `timeout`.
    pub(crate) fn wait_gone(&self, volume: Option<&str>, timeout: Duration) -> Vec<String> {
        let deadline = Instant::now() + timeout;
        let mut state = self.shared.state.lock().unwrap();
        loop {
            let left: Vec<String> = state
                .devices
                .iter()
                .filter(|d| d.stopping && volume.is_none_or(|volume| d.volume == volume))
                .map(|d| d.volume.clone())
                .collect();
            let wait = deadline.saturating_duration_since(Instant::now());
            if left.is_empty() || wait.is_zero() {
                return left;
            }
            state = self.shared.changed.wait_timeout(state, wait).unwrap().0;
        }
    }
}

impl Shared {
    fn ready(self: &Arc<Self>, nr: u64, id: u32) {
        let mut state = self.state.lock().unwrap();
        let Some(device) = state.devices.iter_mut().find(|d| d.nr == nr) else {
            return;
        };
        tracing::info!(volume = %device.volume, dev_id = id, "ublk device registered");
        device.id = Some(id);
        // Could not be stopped before.
        if device.stopping {
            self.stop_in_background(nr, id);
        }
        self.changed.notify_all();
    }

    fn stop_where(self: &Arc<Self>, state: &mut State, which: impl Fn(&Device) -> bool) {
        for device in state.devices.iter_mut().filter(|d| !d.stopping && which(d)) {
            device.stopping = true;
            if let Some(id) = device.id {
                self.stop_in_background(device.nr, id);
            }
        }
    }

    fn has(&self, nr: u64) -> bool {
        self.state.lock().unwrap().devices.iter().any(|d| d.nr == nr)
    }

    /// Each on a thread of its own: one that has to wait must not keep the others going.
    fn stop_in_background(self: &Arc<Self>, nr: u64, id: u32) {
        let shared = self.clone();
        let stop = move || {
            tracing::info!(dev_id = id, "stopping ublk device");
            let mut pause = Duration::from_millis(100);
            while let Err(error) = (shared.stop_device)(id) {
                std::thread::sleep(pause);
                // Until it is gone the number is not given to another device.
                if !shared.has(nr) {
                    return;
                }
                tracing::warn!(dev_id = id, %error, "failed to stop ublk device, trying again");
                pause = (pause * 2).min(Duration::from_secs(10));
            }
        };
        if let Err(error) = std::thread::Builder::new().name("ublk-stop".into()).spawn(stop) {
            tracing::error!(dev_id = id, %error, "no thread to stop the ublk device");
        }
    }
}

struct Gone {
    shared: Arc<Shared>,
    nr: u64,
}

impl Drop for Gone {
    fn drop(&mut self) {
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        state.devices.retain(|d| d.nr != self.nr);
        self.shared.changed.notify_all();
    }
}

/// Whether something holds `/dev/ublkb<id>`: a mounted file system, or a device made of it.
/// A program that just has it open does not count.
#[cfg(target_os = "linux")]
pub(crate) fn is_claimed(id: u32) -> bool {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_EXCL)
        .open(device_path(id))
        .is_err_and(|error| error.raw_os_error() == Some(libc::EBUSY))
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn is_claimed(_id: u32) -> bool {
    false
}

pub(crate) fn device_path(id: u32) -> String {
    format!("/dev/ublkb{id}")
}

pub(super) const LINKS: &str = "/dev/onyx";

/// Leads to the block device of the volume as long as it has one (`links.rs`).
pub(crate) fn link_path(uuid: VolumeUuid) -> String {
    format!("{LINKS}/{uuid}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    const LONG: Duration = Duration::from_secs(10);
    const SHORT: Duration = Duration::from_millis(50);

    /// What the "kernel" was told to stop. Each test has ids of its own.
    static STOPPED: Mutex<Vec<u32>> = Mutex::new(Vec::new());

    fn stop_device(id: u32) -> OnyxResult<()> {
        STOPPED.lock().unwrap().push(id);
        Ok(())
    }

    fn wait_stopped(id: u32) {
        while !STOPPED.lock().unwrap().contains(&id) {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Runs until it is stopped.
    fn device(id: u32) -> impl FnOnce(Ready) -> OnyxResult<()> + Send + 'static {
        move |ready| {
            ready(id);
            wait_stopped(id);
            Ok(())
        }
    }

    #[test]
    fn a_device_comes_and_goes_with_its_volume() {
        let devices = BlockDevices::new(stop_device);
        let first = devices.start("a", device(10)).unwrap();
        let second = devices.start("b", device(11)).unwrap();
        assert_eq!(devices.wait_ready(first), Some(10));
        assert_eq!(devices.wait_ready(second), Some(11));
        assert_eq!(devices.id_of("a"), Some(10));
        assert!(devices.start("a", device(12)).is_err());

        devices.stop("a");
        assert!(devices.wait_gone(Some("a"), LONG).is_empty());
        assert_eq!(devices.ids(), [11]);
        let again = devices.start("a", device(13)).unwrap();
        assert_eq!(devices.wait_ready(again), Some(13));

        devices.stop_all();
        assert!(devices.wait_gone(None, LONG).is_empty());
        assert!(devices.ids().is_empty());
        assert!(devices.start("c", device(14)).is_err(), "the service stops");
    }

    #[test]
    fn a_stop_reaches_a_device_that_is_only_starting() {
        let devices = BlockDevices::new(stop_device);
        let go = Arc::new(AtomicBool::new(false));
        let late = {
            let go = go.clone();
            move |ready: Ready| {
                while !go.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                device(20)(ready)
            }
        };
        devices.start("a", late).unwrap();
        devices.stop_all();
        assert_eq!(devices.wait_gone(None, SHORT), ["a"]);
        assert!(devices.any_node_left(), "it may still come");
        go.store(true, Ordering::Relaxed);
        assert!(devices.wait_gone(None, LONG).is_empty());
    }

    #[test]
    fn one_that_cannot_stop_keeps_neither_the_others_nor_its_name() {
        let devices = BlockDevices::new(stop_device);
        let stuck = |ready: Ready| {
            ready(30);
            wait_stopped(u32::MAX);
            Ok(())
        };
        devices.start("a", stuck).unwrap();
        devices.start("b", device(31)).unwrap();
        devices.stop("a");
        assert_eq!(devices.wait_gone(Some("a"), SHORT), ["a"]);
        let again = devices.start("a", device(32)).unwrap();
        assert_eq!(devices.wait_ready(again), Some(32));
        assert_eq!(devices.id_of("a"), Some(32));
        devices.stop_all();
        while devices.ids() != [30] {
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_device_that_fails_or_panics_is_gone() {
        let devices = BlockDevices::new(stop_device);
        let fails = |_: Ready| Err(OnyxError::Ublk("no such module".into()));
        let failed = devices.start("a", fails).unwrap();
        assert_eq!(devices.wait_ready(failed), None);
        let panicked = devices.start("a", |_| panic!("on purpose")).unwrap();
        assert_eq!(devices.wait_ready(panicked), None);
        assert!(devices.ids().is_empty());
    }
}
