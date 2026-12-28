//! Commands to the engine, and its life: killed, stopped and started through systemd.
//!
//! The commands go to its socket and not through its program: without an engine there the program
//! opens the pool itself, and the engine that starts at that moment finds it locked.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde_json::Value;

use crate::config::EngineConfig;
use crate::util::sleep_ms;

pub struct Engine {
    pub config: EngineConfig,
    settings: toml::Table,
    socket: PathBuf,
    life: Mutex<Life>,
    changed: Condvar,
    /// Tasks during which it must not be killed.
    spared: AtomicUsize,
    pub pid: AtomicU64,
}

struct Life {
    up: bool,
    /// How many times it was started.
    epoch: u64,
}

/// Keeps the engine from being killed.
pub struct Spare<'a>(&'a Engine);

impl Drop for Spare<'_> {
    fn drop(&mut self) {
        self.0.spared.fetch_sub(1, AcqRel);
    }
}

#[derive(Debug)]
pub enum Failed {
    /// It went away meanwhile. Nobody knows whether it was done.
    Down,
    /// It said no.
    Refused(String),
}

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Down => f.write_str("引擎中途停了"),
            Self::Refused(why) => f.write_str(why),
        }
    }
}

pub type Done<T> = std::result::Result<T, Failed>;

pub fn run(program: &Path, args: &[&str], limit: Duration) -> Result<(bool, String)> {
    run_unless(program, args, limit, &|| false).map(Option::unwrap_or_default)
}

/// [`run`], but ended as soon as `is_over`, with `None`.
pub fn run_unless(program: &Path, args: &[&str], limit: Duration, is_over: &dyn Fn() -> bool) -> Result<Option<(bool, String)>> {
    let mut command = Command::new(program);
    command.args(args).env("NO_COLOR", "1").stdin(Stdio::null());
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().with_context(|| format!("{}", program.display()))?;
    fn read(mut from: impl std::io::Read + Send + 'static) -> std::thread::JoinHandle<String> {
        std::thread::spawn(move || {
            let mut text = Vec::new();
            let _ = from.read_to_end(&mut text);
            String::from_utf8_lossy(&text).into_owned()
        })
    }
    let (out, err) = (read(child.stdout.take().unwrap()), read(child.stderr.take().unwrap()));
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        let is_over = is_over();
        if is_over || start.elapsed() > limit {
            let _ = child.kill();
            let _ = child.wait();
            if is_over {
                return Ok(None);
            }
            bail!("{} {}: 超过 {} 秒没有返回", program.display(), args.join(" "), limit.as_secs());
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let (out, err) = (out.join().unwrap_or_default(), err.join().unwrap_or_default());
    Ok(Some((status.success(), if status.success() { out } else { format!("{out}{err}") })))
}

/// A command of the system that has to work.
pub fn system(program: &str, args: &[&str]) -> Result<String> {
    let (good, text) = run(Path::new(program), args, Duration::from_secs(1800))?;
    if !good {
        bail!("{program} {}: {}", args.join(" "), text.trim());
    }
    Ok(text)
}

#[derive(Clone, Debug)]
pub struct Listed {
    pub name: String,
    pub size: u64,
    pub uuid: String,
    pub has_device: bool,
}

#[derive(Clone, Debug, Default)]
pub struct Status {
    pub text: String,
    /// Those that shout: a name in capitals, and what it says.
    pub alarms: BTreeMap<String, String>,
}

impl Status {
    /// The number after `name` in the line that starts with `line`.
    pub fn number(&self, line: &str, name: &str) -> Option<f64> {
        let line = self.text.lines().find(|l| l.trim_start().starts_with(line))?;
        let after = &line[line.find(name)? + name.len()..];
        let end = after.find(|c: char| !(c.is_ascii_digit() || c == '.')).unwrap_or(after.len());
        after[..end].parse().ok()
    }

    pub fn free_gib(&self) -> f64 {
        self.number("allocator_free_blocks:", "allocator_free_blocks: ").unwrap_or(0.0) / 262_144.0
    }

    /// Something is copied to other disks, or could not be.
    pub fn is_recovering(&self) -> bool {
        let line = self.text.lines().find(|l| l.starts_with("chunklet_recovery:")).unwrap_or("");
        !line.contains("work=idle") || self.number("chunklet_recovery:", "short_chunklets=") != Some(0.0)
    }
}

impl Engine {
    pub fn new(config: EngineConfig) -> Result<Self> {
        let life = Life { up: false, epoch: 1 };
        let text = std::fs::read_to_string(&config.config);
        let text = text.with_context(|| format!("{}", config.config.display()))?;
        let settings: toml::Table = toml::from_str(&text).context("引擎的配置文件")?;
        let socket = settings.get("service").and_then(|s| s.get("socket_path")).and_then(|s| s.as_str());
        Ok(Self {
            socket: socket.unwrap_or("/var/run/onyx-storage.sock").into(),
            settings,
            config,
            life: Mutex::new(life),
            changed: Condvar::new(),
            spared: AtomicUsize::new(0),
            pid: AtomicU64::new(0),
        })
    }

    pub fn setting(&self, section: &str, name: &str) -> Option<&toml::Value> {
        self.settings.get(section)?.get(name)
    }

    pub fn is_up(&self) -> bool {
        self.life.lock().unwrap().up
    }

    pub fn epoch(&self) -> u64 {
        self.life.lock().unwrap().epoch
    }

    pub fn set_down(&self) {
        self.life.lock().unwrap().up = false;
        self.changed.notify_all();
    }

    pub fn set_up(&self) {
        let mut life = self.life.lock().unwrap();
        life.up = true;
        life.epoch += 1;
        self.changed.notify_all();
    }

    /// False after `limit`.
    pub fn wait_up(&self, limit: Duration) -> bool {
        let life = self.life.lock().unwrap();
        self.changed.wait_timeout_while(life, limit, |life| !life.up).unwrap().0.up
    }

    pub fn spare(&self) -> Spare<'_> {
        self.spared.fetch_add(1, AcqRel);
        Spare(self)
    }

    pub fn is_spared(&self) -> bool {
        self.spared.load(Acquire) > 0
    }

    /// Its program, for what is done while it does not run.
    pub fn offline(&self, args: &[&str]) -> Result<(bool, String)> {
        let config = self.config.config.to_string_lossy();
        let all: Vec<&str> = ["-c", &*config].into_iter().chain(args.iter().copied()).collect();
        run(&self.config.program, &all, Duration::from_secs(4 * 3600))
    }

    /// One command, whatever state it is in. The error is what it said, or that it is not there.
    pub fn ask(&self, command: &str, limit: Duration) -> Done<Vec<String>> {
        let gone = |_: std::io::Error| Failed::Down;
        let mut stream = UnixStream::connect(&self.socket).map_err(gone)?;
        stream.set_read_timeout(Some(limit)).map_err(gone)?;
        stream.write_all(format!("{command}\n").as_bytes()).map_err(gone)?;
        let mut lines = Vec::new();
        for line in BufReader::new(stream).lines() {
            let line = match line {
                Ok(line) => line.trim().to_string(),
                Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
                    return Err(Failed::Refused(format!("{command}: {} 秒没有回答", limit.as_secs())));
                }
                Err(_) => return Err(Failed::Down),
            };
            if let Some(why) = line.strip_prefix("error:") {
                return Err(Failed::Refused(why.trim().to_string()));
            }
            let is_end = line == "ok" || line.starts_with("ok ");
            lines.push(line);
            if is_end {
                return Ok(lines);
            }
        }
        Err(Failed::Down)
    }

    /// Of an engine that is up, as far as this test knows.
    pub fn command(&self, command: &str) -> Done<Vec<String>> {
        if !self.is_up() {
            return Err(Failed::Down);
        }
        let epoch = self.epoch();
        let result = self.ask(command, Duration::from_secs(3600));
        // While it ends it says no to some of them.
        if let Err(Failed::Refused(_)) = &result {
            sleep_ms(200);
            if !self.is_up() || self.epoch() != epoch {
                return Err(Failed::Down);
            }
        }
        result
    }

    pub fn json(&self, command: &str) -> Done<Value> {
        let lines = self.command(command)?;
        let line = lines.iter().find(|l| l.starts_with(['{', '['])).map_or("", |l| l);
        serde_json::from_str(line).map_err(|e| Failed::Refused(format!("{command}: {e}: {lines:?}")))
    }

    pub fn volumes(&self) -> Done<Vec<Listed>> {
        listed(&self.command("volumes-json")?)
    }

    /// Also while the test holds it for down.
    pub fn volumes_now(&self) -> Done<Vec<Listed>> {
        listed(&self.ask("volumes-json", Duration::from_secs(60))?)
    }

    /// Of `(volume, name)`.
    pub fn snapshots(&self) -> Done<Vec<(String, String)>> {
        let one = |line: &str| {
            let (volume, name) = line.trim().split_whitespace().next()?.split_once('@')?;
            Some((volume.to_string(), name.to_string()))
        };
        Ok(self.command("snapshot-list")?.iter().filter_map(|line| one(line)).collect())
    }

    pub fn status(&self) -> Done<Status> {
        Ok(status(self.command("status")?.join("\n")))
    }

    // Its life.

    pub fn pid_now(&self) -> u64 {
        let args = ["show", "-p", "MainPID", "--value", &self.config.unit];
        let text = run(Path::new("systemctl"), &args, Duration::from_secs(20));
        text.ok().and_then(|(_, text)| text.trim().parse().ok()).unwrap_or(0)
    }

    /// Before a kill: systemd gives up on units that die too often.
    pub fn forgive(&self) {
        let _ = run(Path::new("systemctl"), &["reset-failed", &self.config.unit], Duration::from_secs(20));
    }

    pub fn kill(&self) -> Result<()> {
        self.forgive();
        let pid = self.pid_now();
        anyhow::ensure!(pid > 1, "引擎没有在跑,没法杀");
        let killed = unsafe { libc::kill(pid as i32, libc::SIGKILL) };
        anyhow::ensure!(killed == 0, "kill {pid}: {}", std::io::Error::last_os_error());
        Ok(())
    }

    pub fn stop(&self) -> Result<()> {
        system("systemctl", &["stop", &self.config.unit]).map(drop)
    }

    /// Returns when it serves its volumes again.
    pub fn start(&self) -> Result<Duration> {
        let start = Instant::now();
        let limit = Duration::from_secs(self.config.start_minutes * 60);
        let mut asked = Instant::now() - Duration::from_secs(60);
        loop {
            anyhow::ensure!(start.elapsed() < limit, "引擎 {} 分钟都没有起来", limit.as_secs() / 60);
            let pid = self.pid_now();
            if pid == 0 {
                // systemd does it after a kill, some seconds later. This one does not wait.
                if asked.elapsed() > Duration::from_secs(20) {
                    self.forgive();
                    system("systemctl", &["start", "--no-block", &self.config.unit])?;
                    asked = Instant::now();
                }
            } else if self.is_serving() && self.pid_now() == pid {
                self.pid.store(pid, Release);
                return Ok(start.elapsed());
            }
            sleep_ms(300);
        }
    }

    /// All volumes have their device.
    fn is_serving(&self) -> bool {
        let limit = Duration::from_secs(20);
        let Ok(status) = self.ask("status", limit) else { return false };
        if !status.iter().any(|line| line.starts_with("mode: active")) {
            return false;
        }
        let volumes = self.ask("volumes-json", limit).and_then(|lines| listed(&lines));
        volumes.is_ok_and(|all| all.iter().all(|v| v.has_device && device(&v.uuid).exists()))
    }

    pub fn log_since(&self, unix: u64) -> String {
        let since = format!("@{unix}");
        let args = ["-u", &self.config.unit, "--since", &since, "-o", "short-iso", "--no-pager", "-n", "20000"];
        run(Path::new("journalctl"), &args, Duration::from_secs(120)).map_or_else(|e| e.to_string(), |r| r.1)
    }
}

pub fn device(uuid: &str) -> PathBuf {
    Path::new("/dev/onyx").join(uuid)
}

fn listed(lines: &[String]) -> Done<Vec<Listed>> {
    let json = lines.iter().find(|l| l.starts_with('[')).map_or("", |l| l);
    let all: Vec<Value> = serde_json::from_str(json).map_err(|e| Failed::Refused(format!("volumes-json: {e}")))?;
    let one = |v: &Value| {
        Some(Listed {
            name: v["id"].as_str()?.into(),
            size: v["size_bytes"].as_u64()?,
            uuid: v["uuid"].as_str()?.into(),
            has_device: v["device"].is_string(),
        })
    };
    let list: Option<Vec<_>> = all.iter().map(one).collect();
    list.ok_or_else(|| Failed::Refused(format!("volumes-json: {json}")))
}

pub fn status(text: String) -> Status {
    let mut alarms = BTreeMap::new();
    for line in text.lines() {
        let name = line.trim_start_matches(|c: char| !c.is_ascii_alphanumeric());
        let Some((name, says)) = name.split_once(':') else { continue };
        let shouts = |c: char| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_';
        if name.len() > 5 && name.contains('_') && name.chars().all(shouts) {
            alarms.insert(name.to_string(), says.trim().to_string());
        }
    }
    Status { text, alarms }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_what_the_engine_says() {
        let line = r#"[{"id":"vdb","uuid":"e4f4","device":"/dev/ublkb1","size_bytes":4096},{"id":"b","uuid":"c","device":null,"size_bytes":1}]"#;
        let v = listed(&[line.into(), "ok".into()]).unwrap();
        assert_eq!((v[0].name.as_str(), v[0].size, v[0].uuid.as_str(), v[0].has_device), ("vdb", 4096, "e4f4", true));
        assert!(!v[1].has_device);
        let text = "mode: active\nallocator_free_blocks: 262144/11639149192\n  DATA_DAMAGED: 3 units\n\
                    chunklet_recovery: priority=medium work=idle user_io=idle rate_mib_s=0 left_gib=7.5 short_chunklets=0\n";
        let s = status(text.into());
        assert_eq!(s.free_gib(), 1.0);
        assert_eq!(s.number("chunklet_recovery:", "left_gib="), Some(7.5));
        assert!(!s.is_recovering());
        assert_eq!(s.alarms.keys().collect::<Vec<_>>(), ["DATA_DAMAGED"]);
    }

    #[test]
    fn a_program_that_is_not_waited_for_has_not_failed() {
        let (sh, hour) = (Path::new("sh"), Duration::from_secs(3600));
        let start = Instant::now();
        let is_over = || start.elapsed() > Duration::from_millis(50);
        assert!(run_unless(sh, &["-c", "exec sleep 600"], hour, &is_over).unwrap().is_none());
        assert_eq!(run(sh, &["-c", "echo yes"], hour).unwrap(), (true, "yes\n".into()));
        assert_eq!(run(sh, &["-c", "echo no; exit 1"], hour).unwrap(), (false, "no\n".into()));
        assert!(run(sh, &["-c", "exec sleep 600"], Duration::from_millis(50)).is_err());
    }
}
