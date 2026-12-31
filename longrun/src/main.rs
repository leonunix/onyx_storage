//! Days of load on a running engine, with everything that can happen to it, and a comparison of
//! every block with what it should be. See README.md.

mod config;
mod content;
mod ctl;
mod engine;
mod files;
mod model;
mod run;
mod snaps;
mod tasks;
mod util;
mod vol;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::*};
use std::sync::Arc;

use anyhow::{bail, Context, Result};

use config::Config;
use ctl::{Ctl, State};
use util::{clock, span, unix_secs};

static STOP: AtomicBool = AtomicBool::new(false);

/// SIGTERM and SIGINT end the test between two IOs.
pub fn catch_signals(ctl: &Arc<Ctl>) {
    extern "C" fn stop(_: libc::c_int) {
        STOP.store(true, SeqCst);
    }
    unsafe {
        libc::signal(libc::SIGTERM, stop as *const () as libc::sighandler_t);
        libc::signal(libc::SIGINT, stop as *const () as libc::sighandler_t);
    }
    let ctl = ctl.clone();
    std::thread::spawn(move || {
        while !STOP.load(SeqCst) {
            util::sleep_ms(100);
        }
        ctl.stop.store(true, SeqCst);
    });
}

fn tib(bytes: u64) -> String {
    match bytes as f64 / (1u64 << 40) as f64 {
        t if t >= 1.0 => format!("{t:.2} TiB"),
        t => format!("{:.1} GiB", t * 1024.0),
    }
}

fn status(run_dir: &Path, tz: i64) -> Result<()> {
    let path = run_dir.join("state.json");
    let text = std::fs::read(&path).with_context(|| format!("{}(测试还没有开始?)", path.display()))?;
    let state: State = serde_json::from_slice(&text)?;
    let now = unix_secs();
    let s = &state.sums;
    let phase = match state.phase.as_str() {
        "running" if now > state.updated + 180 => "测试程序没有在更新状态,可能停了",
        "running" => "进行中",
        "finishing" => "时间到了,正在做最后的核对",
        "finished" => "已完成",
        "halted" => "因为失败太多停下来了",
        other => other,
    };
    let end = if matches!(state.phase.as_str(), "finished" | "halted") { state.updated } else { now };
    println!("状态      {phase}");
    println!("时间      {} 开始,已经 {},计划到 {}", clock(state.started, tz), span(end.saturating_sub(state.started)), clock(state.ends, tz));
    println!("失败      {} 个,注意 {} 条", state.failures.len(), s.warnings);
    for failure in &state.failures {
        let more = if failure.more > 0 { format!("(同一个卷后来还有 {} 处)", failure.more) } else { String::new() };
        println!("  [{}] {} {}:{}{more}", failure.id, clock(failure.unix, tz), failure.kind, failure.text);
    }
    if !state.aside.is_empty() {
        let aside: Vec<String> = state.aside.iter().map(|(name, id)| format!("{name}(失败 {id})")).collect();
        println!("放在一边  {},保持出错时的样子,测试用其他的卷继续", aside.join("、"));
    }
    println!("数据      写 {},读 {},逐块核对 {} 块,TRIM {},所有卷从头到尾读了 {} 遍", tib(s.written), tib(s.read), s.checked, tib(s.trimmed), s.sweeps);
    let starts = (s.kills + s.stops + s.deaths).max(1);
    println!(
        "引擎      杀掉 {} 次(启动中又杀 {} 次),正常停 {} 次,自己退出 {} 次;启动平均 {:.1} 秒,最长 {:.1} 秒",
        s.kills, s.kills_in_start, s.stops, s.deaths, s.start_ms_sum as f64 / starts as f64 / 1000.0, s.start_ms_max as f64 / 1000.0
    );
    println!("崩溃核对  没返回的写入 {} 块(新 {} / 旧 {}),重启前最后的 {} 次写入都读过,TRIM 退回 {} 块", s.unsettled, s.came_new, s.stayed_old, s.last_writes, s.trims_undone);
    println!(
        "快照      建 {}(其中建的时候杀引擎 {}),克隆 {}(写过 {}),整个核对 {} 次,恢复 {},删除 {}",
        s.snapshots, s.kills_in_snapshot, s.clones, s.clones_written, s.snapshot_checked, s.restores, s.snapshots_deleted
    );
    println!("临时卷    {} 个", s.temporaries);
    println!("文件系统  文件操作 {},文件核对 {},文件系统检查 {} 次", s.file_ops, s.file_checks, s.file_system_checks);
    println!(
        "坏数据    盘上弄坏 {} 处(读的时候修好 {};留给巡检 {},其中 {} 处已经修好),元数据弄坏 {} 处",
        s.damages, s.damages_repaired, s.damages_left, s.damages_scrubbed, s.metadata_damages
    );
    println!("其他      拔盘 {},写满 {},元数据审计 {},运行中改设置 {},原有卷抽样 {},随机崩溃测试 {}(失败 {})", s.disk_removals, s.fills, s.audits, s.switches, s.others_checks, s.side_tests, s.side_test_failures);
    println!("延迟      写最长 {:.1} 秒,读最长 {:.1} 秒,超过 5 秒的 {} 次,空间不足 {} 次", s.slowest_write_us as f64 / 1e6, s.slowest_read_us as f64 / 1e6, s.slow_ios, s.no_space);
    let engine: Vec<String> = state.engine.iter().map(|(k, v)| format!("{k}={v}")).collect();
    println!("引擎现在  {}", engine.join(" "));
    if !state.doing.is_empty() && end == now {
        println!("正在做");
        for (what, text) in &state.doing {
            println!("  {what}:{text}");
        }
    }
    println!("最近");
    for line in state.recent.iter().rev().take(12).rev() {
        println!("  {line}");
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let (command, path) = match args[..] {
        [command, path] => (command, PathBuf::from(path)),
        [command] => (command, PathBuf::from("/etc/onyx-longrun.toml")),
        _ => bail!("onyx-longrun run|status|check-config [settings.toml]"),
    };
    let config = Config::read(&path)?;
    match command {
        "run" => config.check_programs().and_then(|()| run::run(config)),
        "status" => status(&config.run_dir, config.tz_hours),
        "check-config" => {
            println!("{config:#?}");
            config.check_programs()
        }
        other => bail!("{other}?"),
    }
}
