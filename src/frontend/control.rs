//! Has a short-lived process start and stop the ublk devices.
//!
//! The kernel reads the partition table while it starts a device, and it waits for the requests
//! under way while it stops one: the engine has to answer. If the engine is killed right then, the
//! kernel gives up on the answers when the engine has closed its files. But a thread that is still
//! waiting for the start keeps them open. Such an engine never goes away, and it holds on to its
//! disks, so that no other can use them until the machine restarts. A process without these files
//! may wait as long as it likes.

use std::fs::File;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::Duration;

use io_uring::{opcode, squeue, types, IoUring};
use libublk::sys;

use crate::error::{OnyxError, OnyxResult};

/// The first argument of the short-lived process.
pub const COMMAND: &str = "ublk-control";

const DRIVER: &str = "/dev/ublk-control";

/// A program that calls [`main`] when it is started with [`COMMAND`].
static PROGRAM: OnceLock<PathBuf> = OnceLock::new();

/// Without this, the engine does it in the process that it is in.
pub fn use_program(program: PathBuf) {
    let _ = PROGRAM.set(program);
}

/// Nothing else loads the kernel's part after the machine has started.
pub fn load_driver() {
    if Path::new(DRIVER).exists() {
        return;
    }
    let output = Command::new("modprobe").arg("ublk_drv").output();
    match output {
        Ok(output) if output.status.success() => tracing::info!("loaded ublk_drv"),
        Ok(output) => {
            let error = String::from_utf8_lossy(&output.stderr);
            tracing::error!(error = error.trim(), "no ublk_drv: volumes get no block devices");
        }
        Err(error) => tracing::error!(%error, "no ublk_drv: volumes get no block devices"),
    }
}

/// Make `/dev/ublkb<id>`. This process has to serve all queues of the device, or be about to:
/// `is_hopeless` says when that will not be.
pub(super) fn start(id: u32, is_hopeless: &dyn Fn() -> bool) -> OnyxResult<()> {
    control("start", id, is_hopeless)
}

/// Remove `/dev/ublkb<id>`. Returns when its last request is done.
pub(super) fn stop(id: u32) -> OnyxResult<()> {
    control("stop", id, &|| false)
}

fn control(action: &str, id: u32, is_hopeless: &dyn Fn() -> bool) -> OnyxResult<()> {
    let failed = |why: &str| OnyxError::Ublk(format!("cannot {action} ublk device {id}: {why}"));
    let args = [action.to_string(), id.to_string(), std::process::id().to_string()];
    let Some(program) = PROGRAM.get() else {
        return run(&args).map_err(|error| failed(&error));
    };
    let mut process = Command::new(program)
        .arg(COMMAND)
        .args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        // Not told to stop by a Ctrl+C that is for the engine.
        .process_group(0)
        .spawn()?;
    let mut pause = Duration::from_micros(200);
    let status = loop {
        if let Some(status) = process.try_wait()? {
            break status;
        }
        if is_hopeless() {
            let _ = process.kill();
            let _ = process.wait();
            return Err(failed("a queue thread has ended"));
        }
        std::thread::sleep(pause);
        pause = (pause * 2).min(Duration::from_millis(20));
    };
    if status.success() {
        return Ok(());
    }
    let mut said = String::new();
    if let Some(mut stderr) = process.stderr.take() {
        let _ = stderr.read_to_string(&mut said);
    }
    Err(failed(&format!("{} ({status})", said.trim())))
}

/// What the short-lived process does. `args` are those after [`COMMAND`].
pub fn main(args: &[String]) -> Result<(), String> {
    // It goes when the engine is gone: a device that nobody serves does not get started, and the
    // kernel would have it wait for that. SAFETY: this only sets a flag.
    unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) };
    let is_gone = |server: &String| *server != std::os::unix::process::parent_id().to_string();
    if args.get(2).is_some_and(is_gone) {
        return Err("the engine is gone".into());
    }
    run(args)
}

fn run(args: &[String]) -> Result<(), String> {
    let [action, id, server] = args else {
        return Err("expected: start|stop DEVICE SERVER".into());
    };
    let number = |text: &str| text.parse::<u32>().map_err(|error| format!("'{text}': {error}"));
    let (id, server) = (number(id)?, number(server)?);
    let (op, data) = match action.as_str() {
        "start" => (sys::UBLK_U_CMD_START_DEV, u64::from(server)),
        "stop" => (sys::UBLK_U_CMD_STOP_DEV, 0),
        _ => return Err(format!("unknown action '{action}'")),
    };
    tell_kernel(op, id, data, None).map_err(|error| error.to_string())
}

/// What the kernel knows about a device.
pub(super) fn info(id: u32) -> std::io::Result<sys::ublksrv_ctrl_dev_info> {
    let mut info = sys::ublksrv_ctrl_dev_info::default();
    tell_kernel(sys::UBLK_U_CMD_GET_DEV_INFO, id, 0, Some(&mut info))?;
    Ok(info)
}

/// Delete a device that nobody serves. Does not wait for the last user of the block device: a
/// file system may still be mounted on it.
pub(super) fn delete(id: u32) -> std::io::Result<()> {
    tell_kernel(sys::UBLK_U_CMD_DEL_DEV_ASYNC, id, 0, None)
}

fn tell_kernel(
    op: u32,
    dev_id: u32,
    data: u64,
    answer: Option<&mut sys::ublksrv_ctrl_dev_info>,
) -> std::io::Result<()> {
    /// The room for a command in an entry of this size.
    #[repr(C)]
    union Room {
        command: sys::ublksrv_ctrl_cmd,
        bytes: [u8; 80],
    }
    let control = File::options().read(true).write(true).open(DRIVER)?;
    let mut room = Room { bytes: [0; 80] };
    let (addr, len) = answer.map_or((0, 0), |answer| {
        (std::ptr::from_mut(answer) as u64, size_of_val(answer) as u16)
    });
    room.command = sys::ublksrv_ctrl_cmd {
        dev_id,
        queue_id: u16::MAX,
        data: [data],
        addr,
        len,
        ..Default::default()
    };
    // SAFETY: all bytes were set, and any value will do for a byte.
    let bytes = unsafe { room.bytes };
    let entry = opcode::UringCmd80::new(types::Fd(control.as_raw_fd()), op).cmd(bytes).build();

    let mut ring: IoUring<squeue::Entry128> = IoUring::builder().build(4)?;
    // SAFETY: `answer` is borrowed, and `control` open, until the command is done.
    unsafe { ring.submission().push(&entry) }.expect("the ring is empty");
    loop {
        match ring.submit_and_wait(1) {
            Err(error) if error.kind() != std::io::ErrorKind::Interrupted => return Err(error),
            _ => {}
        }
        if let Some(answer) = ring.completion().next() {
            return match answer.result() {
                error if error < 0 => Err(std::io::Error::from_raw_os_error(-error)),
                _ => Ok(()),
            };
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn says_what_is_wrong_with_the_arguments() {
        let run = |args: &str| {
            let args: Vec<String> = args.split_whitespace().map(String::from).collect();
            super::run(&args).unwrap_err()
        };
        assert!(run("start 3").contains("expected"));
        assert!(run("start x 1").contains("'x'"));
        assert!(run("begin 3 1").contains("unknown action"));
    }
}
