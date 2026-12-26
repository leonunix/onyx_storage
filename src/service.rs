// Service controller: manages multi-volume ublk lifecycle, Unix socket IPC,
// bare/standby/active mode transitions, and config reload.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use arc_swap::ArcSwap;

use onyx_chunklet::pool::RecoveryPriority;

use crate::affinity::{self, ThreadRole};
use crate::config::{ConfiguredMode, OnyxConfig};
use crate::direct_io::DirectIoServer;
use crate::engine::OnyxEngine;
use crate::error::{OnyxError, OnyxResult};
#[cfg(target_os = "linux")]
use crate::frontend::ublk::OnyxUblkTarget;
use crate::types::{CompressionAlgo, VolumeConfig};

/// How often the control socket's listener checks its stop flag between
/// connections (the main loop's own cadence).
const SOCKET_POLL_MS: libc::c_int = 200;

// ── Helpers for engine behind ArcSwap<Option<…>> ────────────────────────

/// Convenience: load the current engine from the ArcSwap, return error if bare.
/// Check that the engine is available; if bare mode, send error and `continue`.
macro_rules! require_engine {
    ($engine:expr, $stream:expr) => {{
        let __guard = $engine.load();
        let __opt: &Option<OnyxEngine> = &__guard;
        if __opt.is_none() {
            let _ = $stream.write_all(
                b"error: engine not initialised (bare mode) - configure and reload first\n",
            );
            let _ = $stream.flush();
            continue;
        }
    }};
}

/// Manages the engine lifecycle: multiple ublk devices + Unix socket for IPC.
pub struct ServiceController {
    /// `None` = bare mode (no engine). `Some` = standby or active.
    engine: Arc<ArcSwap<Option<OnyxEngine>>>,
    config: parking_lot::RwLock<OnyxConfig>,
    config_path: PathBuf,
    socket_path: PathBuf,
    shutdown: Arc<AtomicBool>,
    reload_signal: Arc<AtomicBool>,
    /// Kernel device IDs of running ublk devices.
    dev_ids: Arc<Mutex<Vec<u32>>>,
}

impl ServiceController {
    /// Create a new service controller.
    /// Auto-detects bare / standby / active mode from configuration.
    pub fn new(config: OnyxConfig, config_path: PathBuf) -> OnyxResult<Self> {
        let detected = config.detect_mode();

        let engine: Option<OnyxEngine> = match detected {
            ConfiguredMode::Bare => {
                tracing::info!("no storage paths configured — starting in bare mode (IPC only)");
                None
            }
            ConfiguredMode::Standby => {
                tracing::info!(
                    "storage devices not configured — starting in standby mode (metadata only)"
                );
                Some(OnyxEngine::open_meta_only(&config)?)
            }
            ConfiguredMode::Active => Some(OnyxEngine::open(&config)?),
        };

        let socket_path = config.service.socket_path.clone();

        Ok(Self {
            engine: Arc::new(ArcSwap::from_pointee(engine)),
            config: parking_lot::RwLock::new(config),
            config_path,
            socket_path,
            shutdown: Arc::new(AtomicBool::new(false)),
            reload_signal: Arc::new(AtomicBool::new(false)),
            dev_ids: Arc::new(Mutex::new(Vec::new())),
        })
    }

    /// Start serving volumes (or idle in bare/standby mode).
    /// Blocks until shutdown is triggered (via socket, signal, or Ctrl+C).
    pub fn run(&self, volume_names: &[String]) -> OnyxResult<()> {
        // Clean up stale socket file
        if self.socket_path.exists() {
            let _ = std::fs::remove_file(&self.socket_path);
        }
        // Drop any outcome record from a previous run so `stop` can never read a
        // stale "clean" verdict for this one.
        let _ = std::fs::remove_file(shutdown_outcome_path(&self.socket_path));

        // The binary data-plane listener must stop and join every session
        // before engine shutdown. Start it first so a control-socket bind
        // failure can still unwind it cleanly through Drop.
        let (nr_queues, queue_workers, shared_io_workers, direct_io_workers_override, direct_io_cpus) = {
            let config = self.config.read();
            (
                config.ublk.nr_queues as usize,
                config.ublk.queue_workers,
                config.ublk.shared_io_workers,
                (config.service.direct_io_workers > 0)
                    .then_some(config.service.direct_io_workers),
                config.service.direct_io_cpu_set()?,
            )
        };
        let mut direct_io_server = DirectIoServer::start(
            &self.socket_path,
            self.engine.clone(),
            nr_queues,
            queue_workers,
            shared_io_workers,
            direct_io_workers_override,
            direct_io_cpus,
        )
        .map_err(OnyxError::Io)?;

        // Start socket listener thread (always, even in bare/standby)
        let (socket_handle, socket_stop) = self.start_socket_listener()?;

        // In active mode, open volumes and start ublk devices
        #[cfg(target_os = "linux")]
        let mut device_handles: Vec<JoinHandle<OnyxResult<()>>> = Vec::new();

        {
            let guard = self.engine.load();
            let opt: &Option<OnyxEngine> = &guard;
            match opt.as_ref() {
                Some(eng) if eng.is_full_mode() => {
                    let volumes = self.resolve_volumes(volume_names)?;
                    if !volumes.is_empty() {
                        for vol in &volumes {
                            tracing::info!(volume = %vol.id.0, "opening volume");
                            eng.open_volume(&vol.id.0)?;
                        }
                        #[cfg(target_os = "linux")]
                        {
                            device_handles = self.start_ublk_devices(&volumes)?;
                        }
                    }
                }
                Some(_) => {
                    tracing::info!("standby mode -- waiting for config reload to activate");
                }
                None => {
                    tracing::info!("bare mode -- waiting for config reload");
                }
            }
        }

        // Main loop: poll shutdown and reload flags
        loop {
            if self.shutdown.load(Ordering::Relaxed) {
                break;
            }

            let needs_reload = self.reload_signal.swap(false, Ordering::SeqCst)
                || crate::signal::take_reload_flag();
            if needs_reload {
                if let Err(e) = self.handle_reload() {
                    tracing::error!(error = %e, "config reload failed");
                }
            }

            std::thread::sleep(std::time::Duration::from_millis(200));
        }

        // Stop accepting direct IO. Already-durable writes are acknowledged;
        // undurable tickets are failed after a bounded grace period so a dead
        // LV2 durability watermark cannot block engine shutdown forever.
        direct_io_server.shutdown_and_join();

        // Graceful shutdown. A failed shutdown (undrained LV2 ring) must still
        // run the rest of the teardown — socket listener, ublk threads — so we
        // hold the error and return it at the very end instead of `?`-ing out
        // here and leaking those threads.
        let shutdown_err = {
            let guard = self.engine.load();
            let opt: &Option<OnyxEngine> = &guard;
            match opt.as_ref() {
                Some(eng) => eng.shutdown().err(),
                None => None,
            }
        };

        // Wait for ublk device threads
        #[cfg(target_os = "linux")]
        for handle in device_handles {
            if let Err(e) = handle.join() {
                tracing::error!("ublk device thread panicked: {:?}", e);
            }
        }

        // Record the verdict where the `stop` CLI can read it: that process has
        // no other way to learn whether the drain finished, and printing
        // "engine stopped" over an undrained ring is exactly the lie this fix
        // removes. Written BEFORE the control socket closes: `stop` reads it
        // the moment its liveness probe is refused.
        write_shutdown_outcome(&self.socket_path, shutdown_err.as_ref());

        // Only now stop the socket listener: it served through the drain, so
        // `stop` waited on it and `status` kept answering. It polls its own
        // flag — no wake-up `connect` through the socket path, which by now
        // may be unlinked or bound by a successor service (either one left the
        // join below waiting forever).
        socket_stop.store(true, Ordering::Release);
        if let Err(e) = socket_handle.join() {
            tracing::error!("socket listener thread panicked: {:?}", e);
        }
        // Do not unlink the socket path on shutdown. A previous service can
        // still be unwinding while a new service has already bound the same
        // pathname; unlinking here would make the new listener unreachable
        // even though it continues to appear in `ss`. Startup already removes
        // stale socket files before binding.

        if let Some(err) = shutdown_err {
            tracing::error!(error = %err, "service stopped WITHOUT a clean shutdown");
            return Err(err);
        }

        tracing::info!("service stopped");
        Ok(())
    }

    /// Trigger graceful shutdown.
    pub fn trigger_shutdown(&self) {
        if self.shutdown.swap(true, Ordering::SeqCst) {
            return;
        }
        tracing::info!("shutdown requested");

        #[cfg(target_os = "linux")]
        {
            let dev_ids = self.dev_ids.lock().unwrap().clone();
            for dev_id in dev_ids {
                tracing::info!(dev_id, "stopping ublk device");
                if let Err(e) = OnyxUblkTarget::kill_device(dev_id) {
                    tracing::warn!(dev_id, error = %e, "failed to kill ublk device");
                }
            }
        }
    }

    /// Trigger a config reload (from IPC).
    pub fn trigger_reload(&self) {
        self.reload_signal.store(true, Ordering::SeqCst);
    }

    // ── Reload logic ────────────────────────────────────────────────────

    fn handle_reload(&self) -> OnyxResult<()> {
        tracing::info!(path = %self.config_path.display(), "reloading configuration");

        let new_config = OnyxConfig::load(&self.config_path)?;
        let new_mode = new_config.detect_mode();
        let guard = self.engine.load();
        let engine_ref: &Option<OnyxEngine> = &guard;
        let has_engine = engine_ref.is_some();
        let is_active = engine_ref
            .as_ref()
            .map(|e| e.is_full_mode())
            .unwrap_or(false);
        drop(guard);

        match (has_engine, is_active, new_mode) {
            // bare → standby
            (false, _, ConfiguredMode::Standby) => {
                tracing::info!("bare → standby: opening metadata store");
                let eng = OnyxEngine::open_meta_only(&new_config)?;
                self.engine.store(Arc::new(Some(eng)));
            }
            // bare → active
            (false, _, ConfiguredMode::Active) => {
                tracing::info!("bare → active: opening full engine");
                let eng = OnyxEngine::open(&new_config)?;
                let eng = Arc::new(Some(eng));
                self.engine.store(eng.clone());
                self.activate_volumes(&new_config)?;
            }
            // standby → active
            (true, false, ConfiguredMode::Active) => {
                self.transition_to_active(&new_config)?;
            }
            // active → active: hot-reload params
            (true, true, ConfiguredMode::Active) => {
                self.hot_reload_params(&new_config);
            }
            // still bare
            (false, _, ConfiguredMode::Bare) => {
                tracing::info!("config reload: still in bare mode (nothing configured)");
            }
            // still standby
            (true, false, ConfiguredMode::Standby) => {
                tracing::info!("config reload: still in standby (devices not configured)");
            }
            // active → downgrade not supported
            (true, true, ConfiguredMode::Standby | ConfiguredMode::Bare) => {
                tracing::warn!("config reload: downgrade from active requires a restart");
            }
            // bare → bare (already covered above but for completeness)
            _ => {}
        }

        *self.config.write() = new_config;
        Ok(())
    }

    fn transition_to_active(&self, new_config: &OnyxConfig) -> OnyxResult<()> {
        tracing::info!("transitioning from standby to active mode");

        // Extract MetaStore from old engine (avoid metadb double-open)
        let meta = {
            let guard = self.engine.load();
            let opt: &Option<OnyxEngine> = &guard;
            let old_engine = opt
                .as_ref()
                .ok_or_else(|| OnyxError::Config("expected standby engine but got bare".into()))?;
            let meta = old_engine.meta().clone();
            old_engine.shutdown()?;
            meta
        };

        // Build full engine reusing the existing MetaStore
        let new_engine = OnyxEngine::upgrade_from_meta_only(meta, new_config)?;
        self.engine.store(Arc::new(Some(new_engine)));

        self.activate_volumes(new_config)?;
        tracing::info!("engine activated successfully");
        Ok(())
    }

    /// Open all volumes and start ublk devices for them.
    fn activate_volumes(&self, new_config: &OnyxConfig) -> OnyxResult<()> {
        let guard = self.engine.load();
        let opt: &Option<OnyxEngine> = &guard;
        let engine = opt.as_ref().unwrap();
        let volumes = engine.list_volumes()?;

        for vol in &volumes {
            tracing::info!(volume = %vol.id.0, "opening volume after activation");
            engine.open_volume(&vol.id.0)?;
        }

        #[cfg(target_os = "linux")]
        if !volumes.is_empty() {
            let zm = engine
                .zone_manager()
                .ok_or_else(|| OnyxError::Config("no zone manager after activation".into()))?
                .clone();

            for vol in &volumes {
                let target = OnyxUblkTarget::new(&new_config.ublk, zm.clone(), vol)?;
                let dev_ids = self.dev_ids.clone();
                let vol_name = vol.id.0.clone();

                thread::Builder::new()
                    .name(format!("ublk-{}", vol_name))
                    .spawn(move || {
                        affinity::bind_current(ThreadRole::Ublk, 0);
                        let (tx, rx) = std::sync::mpsc::channel();
                        let dev_ids_inner = dev_ids.clone();
                        let vol_name_inner = vol_name.clone();
                        thread::spawn(move || {
                            if let Ok(id) = rx.recv() {
                                tracing::info!(volume = %vol_name_inner, dev_id = id, "ublk device registered");
                                dev_ids_inner.lock().unwrap().push(id);
                            }
                        });
                        if let Err(e) = target.run(Some(tx)) {
                            tracing::error!(volume = %vol_name, error = %e, "ublk device failed");
                        }
                    })
                    .map_err(|e| OnyxError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;
            }
        }

        Ok(())
    }

    fn hot_reload_params(&self, new_config: &OnyxConfig) {
        let old_config = self.config.read();

        if old_config.storage.data_device != new_config.storage.data_device {
            tracing::warn!("storage.data_device changed — requires restart to take effect");
        }
        if old_config.buffer.device != new_config.buffer.device {
            tracing::warn!("buffer.device changed — requires restart to take effect");
        }
        if old_config.meta.path() != new_config.meta.path() {
            tracing::warn!("meta.path changed — requires restart to take effect");
        }
        if old_config.meta.rc_checkpoint_streaming_enabled
            != new_config.meta.rc_checkpoint_streaming_enabled
        {
            tracing::warn!(
                old = old_config.meta.rc_checkpoint_streaming_enabled,
                new = new_config.meta.rc_checkpoint_streaming_enabled,
                "meta.rc_checkpoint_streaming_enabled changed — requires restart to take effect"
            );
        }
        if old_config.meta.rc_delta_run_shadow_enabled
            != new_config.meta.rc_delta_run_shadow_enabled
        {
            tracing::warn!(
                old = old_config.meta.rc_delta_run_shadow_enabled,
                new = new_config.meta.rc_delta_run_shadow_enabled,
                "meta.rc_delta_run_shadow_enabled changed - requires restart to take effect"
            );
        }
        if old_config.engine.zone_count != new_config.engine.zone_count {
            tracing::warn!("engine.zone_count changed — requires restart to take effect");
        }
        if old_config.buffer.shards != new_config.buffer.shards {
            tracing::warn!(
                "buffer.shards changed — requires restart. \
                 Will auto-reinit if buffer is fully drained, otherwise start with old shard count first to drain"
            );
        }
        if old_config.buffer.lv2_prepared_queue_depth_per_lane
            != new_config.buffer.lv2_prepared_queue_depth_per_lane
        {
            tracing::warn!(
                "buffer.lv2_prepared_queue_depth_per_lane changed — requires restart to take effect"
            );
        }
        if old_config.buffer.lv2_write_lanes != new_config.buffer.lv2_write_lanes {
            tracing::warn!("buffer.lv2_write_lanes changed — requires restart to take effect");
        }
        if old_config.buffer.lv2_checkpoint_epoch_interval
            != new_config.buffer.lv2_checkpoint_epoch_interval
        {
            tracing::warn!(
                "buffer.lv2_checkpoint_epoch_interval changed — requires restart to take effect"
            );
        }
        if old_config.buffer.throttle_min_pct != new_config.buffer.throttle_min_pct
            || old_config.buffer.throttle_max_pct != new_config.buffer.throttle_max_pct
            || old_config.buffer.throttle_scale_us != new_config.buffer.throttle_scale_us
            || old_config.buffer.throttle_cap_us != new_config.buffer.throttle_cap_us
            || old_config.buffer.throttle_backend_debt != new_config.buffer.throttle_backend_debt
        {
            tracing::warn!("buffer write throttle changed — requires restart to take effect");
        }
        if old_config.chunklet.write_max_active != new_config.chunklet.write_max_active
            || old_config.chunklet.write_foreground_active
                != new_config.chunklet.write_foreground_active
            || old_config.chunklet.write_lv3_active != new_config.chunklet.write_lv3_active
            || old_config.chunklet.write_meta_active != new_config.chunklet.write_meta_active
        {
            tracing::warn!("chunklet write scheduler changed — requires restart to take effect");
        }
        if old_config.chunklet.pd_write_max_active_blocks
            != new_config.chunklet.pd_write_max_active_blocks
            || old_config.chunklet.pd_write_foreground_min_blocks
                != new_config.chunklet.pd_write_foreground_min_blocks
            || old_config.chunklet.pd_write_lv3_min_blocks
                != new_config.chunklet.pd_write_lv3_min_blocks
            || old_config.chunklet.pd_write_meta_min_blocks
                != new_config.chunklet.pd_write_meta_min_blocks
            || old_config.chunklet.pd_write_maintenance_min_blocks
                != new_config.chunklet.pd_write_maintenance_min_blocks
        {
            tracing::warn!(
                "chunklet per-PD write scheduler changed — requires restart to take effect"
            );
        }
        if old_config.chunklet.pd_write_foreground_workers
            != new_config.chunklet.pd_write_foreground_workers
            || old_config.chunklet.pd_write_background_workers
                != new_config.chunklet.pd_write_background_workers
        {
            tracing::warn!(
                "chunklet persistent write execution pools changed — requires restart to take effect"
            );
        }
        if old_config.service.direct_io_cpus != new_config.service.direct_io_cpus {
            tracing::warn!(
                old = %old_config.service.direct_io_cpus,
                new = %new_config.service.direct_io_cpus,
                "service.direct_io_cpus changed — requires restart to rebuild direct IO and backend CPU masks"
            );
        }
        if old_config.ublk.nr_queues != new_config.ublk.nr_queues
            || old_config.ublk.queue_workers != new_config.ublk.queue_workers
        {
            tracing::warn!(
                "ublk submit topology changed — requires restart to rebuild direct IO submit lanes"
            );
        }

        if old_config.gc.reclaim_workers != new_config.gc.reclaim_workers {
            tracing::warn!("gc.reclaim_workers changed — requires restart to take effect");
        }

        {
            let guard = self.engine.load();
            let opt: &Option<OnyxEngine> = &guard;
            if let Some(eng) = opt.as_ref() {
                eng.update_gc_config(new_config.gc.clone());
                eng.update_dedup_config(new_config.dedup.clone());
            }
        }

        tracing::info!("configuration hot-reloaded (gc, dedup parameters updated)");
    }

    // ── Volume / device helpers ─────────────────────────────────────────

    fn resolve_volumes(&self, names: &[String]) -> OnyxResult<Vec<VolumeConfig>> {
        let guard = self.engine.load();
        let opt: &Option<OnyxEngine> = &guard;
        let engine = opt
            .as_ref()
            .ok_or_else(|| OnyxError::Config("engine not initialised".into()))?;
        if names.is_empty() {
            engine.list_volumes()
        } else {
            let mut volumes = Vec::with_capacity(names.len());
            for name in names {
                let vol = engine
                    .meta()
                    .get_volume(&crate::types::VolumeId(name.clone()))?
                    .ok_or_else(|| OnyxError::VolumeNotFound(name.clone()))?;
                volumes.push(vol);
            }
            Ok(volumes)
        }
    }

    #[cfg(target_os = "linux")]
    fn start_ublk_devices(
        &self,
        volumes: &[VolumeConfig],
    ) -> OnyxResult<Vec<JoinHandle<OnyxResult<()>>>> {
        let guard = self.engine.load();
        let opt: &Option<OnyxEngine> = &guard;
        let engine = opt
            .as_ref()
            .ok_or_else(|| OnyxError::Config("engine not initialised".into()))?;
        let zm = engine
            .zone_manager()
            .ok_or_else(|| OnyxError::Config("no zone manager in meta-only mode".into()))?
            .clone();
        let config = self.config.read();

        let mut handles = Vec::with_capacity(volumes.len());

        for vol in volumes {
            let target = OnyxUblkTarget::new(&config.ublk, zm.clone(), vol)?;
            let dev_ids = self.dev_ids.clone();
            let vol_name = vol.id.0.clone();

            let handle = thread::Builder::new()
                .name(format!("ublk-{}", vol_name))
                .spawn(move || {
                    affinity::bind_current(ThreadRole::Ublk, 0);
                    let (tx, rx) = std::sync::mpsc::channel();
                    let dev_ids_inner = dev_ids.clone();
                    let vol_name_inner = vol_name.clone();
                    thread::spawn(move || {
                        if let Ok(id) = rx.recv() {
                            tracing::info!(volume = %vol_name_inner, dev_id = id, "ublk device registered");
                            dev_ids_inner.lock().unwrap().push(id);
                        }
                    });
                    target.run(Some(tx))?;
                    tracing::info!(volume = %vol_name, "ublk device stopped");
                    Ok(())
                })
                .map_err(|e| OnyxError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;

            handles.push(handle);
        }

        Ok(handles)
    }

    // ── IPC socket ──────────────────────────────────────────────────────

    /// The listener thread and the flag that stops it (polled every
    /// [`SOCKET_POLL_MS`]).
    fn start_socket_listener(&self) -> OnyxResult<(JoinHandle<()>, Arc<AtomicBool>)> {
        if let Some(parent) = self.socket_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                OnyxError::Config(format!(
                    "failed to create socket directory {:?}: {}",
                    parent, e
                ))
            })?;
        }

        let listener = UnixListener::bind(&self.socket_path).map_err(|e| {
            OnyxError::Config(format!(
                "failed to bind socket {:?}: {}",
                self.socket_path, e
            ))
        })?;
        // Non-blocking: the loop waits in `poll`, and a wake-up with nothing
        // left to accept must not park the thread in `accept`.
        listener
            .set_nonblocking(true)
            .map_err(|e| OnyxError::Io(e))?;

        let stop = Arc::new(AtomicBool::new(false));
        let listener_stop = stop.clone();
        let shutdown = self.shutdown.clone();
        let dev_ids = self.dev_ids.clone();
        let socket_path = self.socket_path.clone();
        let engine = self.engine.clone();
        let reload_signal = self.reload_signal.clone();

        let handle = thread::Builder::new()
            .name("ipc-listener".into())
            .spawn(move || {
                Self::socket_loop(
                    &listener,
                    &listener_stop,
                    &shutdown,
                    &dev_ids,
                    &socket_path,
                    &engine,
                    &reload_signal,
                );
            })
            .map_err(|e| OnyxError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;

        tracing::info!(path = %self.socket_path.display(), "IPC socket listening");
        Ok((handle, stop))
    }

    /// Accepts control connections until `stop` — NOT until `shutdown`: the
    /// engine's shutdown drains for seconds to minutes, and `stop` learns it
    /// finished only when this socket starts refusing connections.
    fn socket_loop(
        listener: &UnixListener,
        stop: &AtomicBool,
        shutdown: &Arc<AtomicBool>,
        dev_ids: &Arc<Mutex<Vec<u32>>>,
        _socket_path: &Path,
        engine: &Arc<ArcSwap<Option<OnyxEngine>>>,
        reload_signal: &Arc<AtomicBool>,
    ) {
        let mut pending = libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        while !stop.load(Ordering::Acquire) {
            // SAFETY: one valid `pollfd`, alive across the call.
            let ready = unsafe { libc::poll(&mut pending, 1, SOCKET_POLL_MS) };
            if ready == 0 {
                continue;
            }
            if ready < 0 {
                let e = std::io::Error::last_os_error();
                if e.kind() != std::io::ErrorKind::Interrupted {
                    tracing::warn!(error = %e, "socket poll error");
                    thread::sleep(std::time::Duration::from_millis(SOCKET_POLL_MS as u64));
                }
                continue;
            }
            match listener.accept() {
                Ok((stream, _)) => {
                    // The handler reads with a timeout on a blocking stream
                    // (an accepted socket inherits O_NONBLOCK on some systems).
                    if let Err(e) = stream.set_nonblocking(false) {
                        tracing::warn!(error = %e, "IPC client socket setup failed");
                        continue;
                    }
                    let shutdown = Arc::clone(shutdown);
                    let dev_ids = Arc::clone(dev_ids);
                    let engine = Arc::clone(engine);
                    let reload_signal = Arc::clone(reload_signal);
                    if let Err(err) =
                        thread::Builder::new()
                            .name("ipc-client".into())
                            .spawn(move || {
                                Self::handle_client(
                                    stream,
                                    &shutdown,
                                    &dev_ids,
                                    &engine,
                                    &reload_signal,
                                );
                            })
                    {
                        tracing::warn!(error = %err, "failed to spawn IPC client handler");
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(e) => {
                    tracing::warn!(error = %e, "socket accept error");
                    // A persistent failure (EMFILE) keeps the socket readable.
                    thread::sleep(std::time::Duration::from_millis(10));
                }
            }
        }
    }

    fn handle_client(
        mut stream: UnixStream,
        shutdown: &AtomicBool,
        dev_ids: &Mutex<Vec<u32>>,
        engine: &Arc<ArcSwap<Option<OnyxEngine>>>,
        reload_signal: &AtomicBool,
    ) {
        let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(5)));

        let stream_clone = match stream.try_clone() {
            Ok(s) => s,
            Err(_) => return,
        };
        let reader = BufReader::new(stream_clone);
        for line in reader.lines() {
            let line = match line {
                Ok(l) => l,
                Err(_) => break,
            };
            let cmd = line.trim().to_string();
            let parts: Vec<&str> = cmd.splitn(4, ' ').collect();
            // The socket stays up through the shutdown drain (that is how
            // `stop` waits for it), but nothing may change the engine under
            // the drain: only liveness, status and a repeated stop get through.
            if shutdown.load(Ordering::Acquire)
                && !matches!(parts[0], "ping" | "status" | "shutdown" | "stop")
            {
                let _ = stream.write_all(b"error: engine is shutting down\n");
                let _ = stream.flush();
                continue;
            }
            match parts[0] {
                // ── Always-available commands ────────────────────────
                "shutdown" | "stop" => {
                    tracing::info!("received shutdown command via socket");
                    shutdown.store(true, Ordering::SeqCst);

                    #[cfg(target_os = "linux")]
                    {
                        let ids = dev_ids.lock().unwrap().clone();
                        for dev_id in ids {
                            tracing::info!(dev_id, "stopping ublk device");
                            if let Err(e) = OnyxUblkTarget::kill_device(dev_id) {
                                tracing::warn!(dev_id, error = %e, "failed to kill ublk device");
                            }
                        }
                    }
                    let _ = stream.write_all(b"ok\n");
                    let _ = stream.flush();
                    return;
                }
                "reload" => {
                    tracing::info!("received reload command via socket");
                    reload_signal.store(true, Ordering::SeqCst);
                    let _ = stream.write_all(b"ok\n");
                    let _ = stream.flush();
                }
                "ping" => {
                    let _ = stream.write_all(b"pong\n");
                    let _ = stream.flush();
                }
                "status" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let ids = dev_ids.lock().unwrap();
                    match opt.as_ref() {
                        None => {
                            let msg =
                                format!("mode: bare, {} ublk device(s): {:?}\n", ids.len(), *ids);
                            let _ = stream.write_all(msg.as_bytes());
                        }
                        Some(eng) => {
                            let mode_str = if eng.is_full_mode() {
                                "active"
                            } else {
                                "standby"
                            };
                            let msg = format!(
                                "mode: {}, {} ublk device(s): {:?}\n",
                                mode_str,
                                ids.len(),
                                *ids
                            );
                            let _ = stream.write_all(msg.as_bytes());
                            if let Ok(report) = eng.status_report() {
                                let _ = stream.write_all(report.as_bytes());
                            }
                        }
                    }
                    let _ = stream.write_all(b"ok\n");
                    let _ = stream.flush();
                }
                // Read or set the allocator's lock-accounting sampling stride.
                // Process-global (no engine needed) and safe at any time — see
                // `space::allocator::set_lock_stats_stride`. It lives on the IPC
                // surface rather than behind a restart because on this box an
                // arm-per-restart A/B measures run-order drift, not the knob.
                "lock-stats-stride" => {
                    if let Some(arg) = parts.get(1) {
                        match arg.parse::<u64>() {
                            Ok(n) if n > 0 => {
                                crate::space::allocator::set_lock_stats_stride(n);
                                tracing::info!(stride = n, "lock accounting stride set");
                            }
                            _ => {
                                let _ = stream.write_all(
                                    b"error: usage: lock-stats-stride [<stride >= 1>]\n",
                                );
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!(
                        "{}\nok\n",
                        crate::space::allocator::lock_stats_stride()
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Read or flip arena-backed LV3 write buffers. Same reasoning as
                // `lock-stats-stride` above: this knob's whole point is to be
                // A/B'd inside ONE process, because an arm-per-restart on the
                // perf box measures run-order drift (two identical baseline arms
                // once landed 2.13x apart). Safe at any moment — provenance
                // travels with each buffer, so buffers taken before a flip are
                // still released to the right place after it.
                "mem-arena" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::mem::set_arena_enabled(true);
                                tracing::info!("LV3 slab arena enabled");
                            }
                            "off" | "false" | "0" => {
                                crate::mem::set_arena_enabled(false);
                                tracing::info!("LV3 slab arena disabled (heap path)");
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: mem-arena [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!(
                        "{}\nok\n",
                        if crate::mem::arena_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // How a pooled coalesce driver probes its lane's ready channel
                // on a zero-wait pass. `off` restores `recv_timeout(ZERO)`,
                // which in crossbeam spins 127 PAUSE + 4 `sched_yield` before
                // it times out: the baseline arm, told apart by
                // `perf stat -e syscalls:sys_enter_sched_yield` per thread.
                "coalesce-try-recv" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::buffer::flush::set_zero_wait_try_recv_enabled(true);
                                tracing::info!("coalesce zero-wait probe: try_recv");
                            }
                            "off" | "false" | "0" => {
                                crate::buffer::flush::set_zero_wait_try_recv_enabled(false);
                                tracing::info!("coalesce zero-wait probe: recv_timeout(0)");
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: coalesce-try-recv [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!(
                        "{}\nok\n",
                        if crate::buffer::flush::zero_wait_try_recv_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Park-first receives on the LV2 commit-log sync threads
                // (prepare, write lanes, coordinator). `off` is crossbeam's own
                // `recv`, which spins 127 PAUSE + 4 `sched_yield` before it
                // parks: the baseline arm, told apart by per-thread
                // `perf stat -e syscalls:sys_enter_sched_yield`.
                "lv2-park-first" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::wait::set_lv2_park_first_enabled(true);
                                tracing::info!("LV2 sync receives: park-first");
                            }
                            "off" | "false" | "0" => {
                                crate::wait::set_lv2_park_first_enabled(false);
                                tracing::info!("LV2 sync receives: crossbeam spin+yield");
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: lv2-park-first [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!(
                        "{}\nok\n",
                        if crate::wait::lv2_park_first_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Cut units that no free run can hold whole into one-block
                // units instead of failing their allocation.
                "raw-split" => {
                    use crate::buffer::flush as pt;
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                pt::set_raw_split_enabled(true);
                                tracing::info!("units no free run can hold: cut into blocks");
                            }
                            "off" | "false" | "0" => {
                                pt::set_raw_split_enabled(false);
                                tracing::info!("units no free run can hold: fail and retry");
                            }
                            _ => {
                                let _ = stream.write_all(b"error: usage: raw-split [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!(
                        "{}\nok\n",
                        if pt::raw_split_enabled() { "on" } else { "off" }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Compression of writes on their way into the log.
                "log-compress" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let want = match parts.get(1).copied() {
                        None => Ok(None),
                        Some("on" | "true" | "1") => Ok(Some(true)),
                        Some("off" | "false" | "0") => Ok(Some(false)),
                        Some(_) => Err("usage: log-compress [on|off]"),
                    };
                    if let (Some(engine), Ok(Some(want))) = (opt.as_ref(), want) {
                        engine.set_compress_log(want);
                        tracing::info!(enabled = want, "compression of the write log");
                    }
                    let state = opt.as_ref().and_then(OnyxEngine::compress_log);
                    let msg = match (want, state) {
                        (Err(usage), _) => format!("error: {usage}\n"),
                        (_, Some(true)) => "on\nok\n".to_string(),
                        (_, Some(false)) => "off\nok\n".to_string(),
                        (_, None) => "error: log-compress needs a started engine\n".to_string(),
                    };
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Acknowledged writes that the log cannot read back: list or give up.
                "log-unreadable" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let give_up = match parts.get(1).copied() {
                        None => Ok(false),
                        Some("drop") => Ok(true),
                        Some(_) => Err("usage: log-unreadable [drop]".to_string()),
                    };
                    let writes = give_up.and_then(|give_up| {
                        let pool = opt.as_ref().and_then(OnyxEngine::buffer_pool);
                        let pool = pool.ok_or("log-unreadable needs a started engine")?;
                        pool.unreadable_writes(give_up).map_err(|error| error.to_string())
                    });
                    let msg = match writes {
                        Ok(writes) => {
                            let mut msg = String::new();
                            for write in &writes {
                                msg += &format!(
                                    "volume {} blocks {}+{} seq {}\n",
                                    write.vol_id, write.start_lba.0, write.lba_count, write.seq
                                );
                            }
                            msg + &format!("unreadable_writes: {}\nok\n", writes.len())
                        }
                        Err(error) => format!("error: {error}\n"),
                    };
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Compressed units that fill a RAID stripe. The reply is what is in
                // effect: `off` after `on` means it does not apply to this LV3.
                "compress-fill" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let Some(engine) = opt.as_ref() else {
                        let _ = stream.write_all(b"error: compress-fill needs a started engine\n");
                        let _ = stream.flush();
                        continue;
                    };
                    if let Some(arg) = parts.get(1) {
                        let want = match *arg {
                            "on" | "true" | "1" => true,
                            "off" | "false" | "0" => false,
                            _ => {
                                let _ =
                                    stream.write_all(b"error: usage: compress-fill [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        };
                        engine.set_compress_fill_stripe(want);
                        tracing::info!(enabled = want, "compressed units that fill a stripe");
                    }
                    let state = match engine.compress_fill_stripe() {
                        Some(true) => "on",
                        Some(false) => "off",
                        None => {
                            let _ = stream.write_all(b"error: the flusher is not running\n");
                            let _ = stream.flush();
                            continue;
                        }
                    };
                    let _ = stream.write_all(format!("{state}\nok\n").as_bytes());
                    let _ = stream.flush();
                }
                // Who commits a dedup worker's verified hits: the worker itself,
                // blocking on the answer (off), or the hit completer (on).
                // `handed_off` / `late_miss_units` / `hit_txs` move only under `on`.
                "dedup-async-hit" => {
                    use crate::buffer::flush as fl;
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                fl::set_dedup_async_hit_enabled(true);
                                tracing::info!("dedup hit remaps: committed by the hit completer");
                            }
                            "off" | "false" | "0" => {
                                fl::set_dedup_async_hit_enabled(false);
                                tracing::info!("dedup hit remaps: committed by the worker");
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: dedup-async-hit [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (handed_off, late, txs, tx_hits) = fl::dedup_async_hit_stats();
                    let msg = format!(
                        "handed_off={handed_off} late_miss_units={late} hit_txs={txs} hit_tx_hits={tx_hits}\n{}\nok\n",
                        if fl::dedup_async_hit_enabled() { "on" } else { "off" }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // How the hit completer batches remaps: up to <max_hits> per
                // transaction, waiting at most <max_wait_us> for more. 0 0 =
                // never wait, issue what has arrived (the default).
                "dedup-hit-batch" => {
                    use crate::buffer::flush as fl;
                    if parts.len() >= 3 {
                        match (parts[1].parse::<u64>(), parts[2].parse::<u64>()) {
                            (Ok(max_hits), Ok(wait_us)) => {
                                fl::set_dedup_hit_batch(max_hits, wait_us);
                                tracing::info!(max_hits, wait_us, "dedup hit completer batching set");
                            }
                            _ => {
                                let _ = stream.write_all(
                                    b"error: usage: dedup-hit-batch [<max_hits> <max_wait_us>]\n",
                                );
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    } else if parts.len() == 2 {
                        let _ = stream.write_all(
                            b"error: usage: dedup-hit-batch [<max_hits> <max_wait_us>]\n",
                        );
                        let _ = stream.flush();
                        continue;
                    }
                    let (max_hits, wait_us) = fl::dedup_hit_batch();
                    let (_, _, txs, tx_hits) = fl::dedup_async_hit_stats();
                    let msg = format!(
                        "max_hits={max_hits} max_wait_us={wait_us} hit_txs={txs} hit_tx_hits={tx_hits}\nok\n"
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Shared compress pool -> writer hand-off: block on a full lane
                // (off) or park the unit in that lane's inbox (on). `pushes` /
                // `len_max` move only under `on`.
                "flush-compress-nonblocking" => {
                    use crate::buffer::flush as fl;
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                fl::set_compress_nonblocking_enabled(true);
                                tracing::info!("compress -> writer hand-off: park on a full lane");
                            }
                            "off" | "false" | "0" => {
                                fl::set_compress_nonblocking_enabled(false);
                                tracing::info!("compress -> writer hand-off: block on a full lane");
                            }
                            _ => {
                                let _ = stream.write_all(
                                    b"error: usage: flush-compress-nonblocking [on|off]\n",
                                );
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (pushes, len_max) = fl::compress_nonblocking_stats();
                    let msg = format!(
                        "pushes={pushes} len_max={len_max}\n{}\nok\n",
                        if fl::compress_nonblocking_enabled() { "on" } else { "off" }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Who reclaims the retired set: the GC cycle (off) or the parallel
                // reclaim workers (on). The reply's counters are the self-proof:
                // `passes`/`blocks` move only under `on`.
                "reclaim-parallel" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let Some(engine) = opt.as_ref() else {
                        let _ = stream
                            .write_all(b"error: reclaim-parallel needs a started engine\n");
                        let _ = stream.flush();
                        continue;
                    };
                    let workers = engine.metrics_snapshot().gc_reclaim_parallel_workers;
                    if let Some(arg) = parts.get(1) {
                        let want = match *arg {
                            "on" | "true" | "1" => true,
                            "off" | "false" | "0" => false,
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: reclaim-parallel [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        };
                        if want && workers == 0 {
                            let _ = stream.write_all(
                                b"error: no reclaim workers (gc.reclaim_workers = 0)\n",
                            );
                            let _ = stream.flush();
                            continue;
                        }
                        crate::gc::runner::set_reclaim_parallel_enabled(want);
                        tracing::info!(parallel = want, workers, "retired-set reclaim switched");
                    }
                    let m = engine.metrics_snapshot();
                    let msg = format!(
                        "workers={} passes={} idle_passes={} blocks={} busy_ns={} retired_in={} retired_reclaimed={} retired_depth={}\n{}\nok\n",
                        m.gc_reclaim_parallel_workers,
                        m.gc_reclaim_parallel_passes,
                        m.gc_reclaim_parallel_idle_passes,
                        m.gc_reclaim_parallel_blocks,
                        m.gc_reclaim_parallel_busy_ns,
                        m.pba_blocks_retired,
                        m.gc_retired_blocks_reclaimed,
                        m.gc_retired_blocks_depth,
                        if crate::gc::runner::reclaim_parallel_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // LV3 key locks: exact ranges vs hashed buckets. The reply's census
                // is the self-proof: under `on` the hashed same-group/alias waits
                // stop moving and only exact waits (true stripe overlaps) remain.
                "lv3-exact-locks" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let Some(engine) = opt.as_ref() else {
                        let _ = stream.write_all(b"error: lv3-exact-locks needs a started engine\n");
                        let _ = stream.flush();
                        continue;
                    };
                    if let Some(arg) = parts.get(1) {
                        let want = match *arg {
                            "on" | "true" | "1" => true,
                            "off" | "false" | "0" => false,
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: lv3-exact-locks [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        };
                        if let Err(e) = engine.set_lv3_exact_locks(want) {
                            let _ = stream.write_all(format!("error: {e}\n").as_bytes());
                            let _ = stream.flush();
                            continue;
                        }
                        tracing::info!(exact = want, "LV3 key locks switched");
                    }
                    let Some((range, stripe)) = engine.lv3_lock_contention() else {
                        let _ = stream.write_all(b"error: no chunklet LV3\n");
                        let _ = stream.flush();
                        continue;
                    };
                    let msg = format!(
                        "range_same_group_ns={} range_alias_ns={} range_exact_waits={} range_exact_wait_ns={} stripe_same_group_ns={} stripe_alias_ns={} stripe_exact_waits={} stripe_exact_wait_ns={}\n{}\nok\n",
                        range.same_group_ns,
                        range.alias_ns,
                        range.exact_waits,
                        range.exact_wait_ns,
                        stripe.same_group_ns,
                        stripe.alias_ns,
                        stripe.exact_waits,
                        stripe.exact_wait_ns,
                        if range.exact_mode && stripe.exact_mode {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Exact write locks plus unlocked reads on the metadata LD.
                "meta-exact-locks" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let want = match parts.get(1).copied() {
                        None => Ok(None),
                        Some("on" | "true" | "1") => Ok(Some(true)),
                        Some("off" | "false" | "0") => Ok(Some(false)),
                        Some(_) => Err("usage: meta-exact-locks [on|off]".to_string()),
                    };
                    let msg = match (opt.as_ref(), want) {
                        (None, _) => Err("meta-exact-locks needs a started engine".to_string()),
                        (_, Err(e)) => Err(e),
                        (Some(engine), Ok(want)) => want
                            .map_or(Ok(()), |exact| {
                                tracing::info!(exact, "metadata LD locks switched");
                                engine.set_meta_exact_locks(exact).map(|_| ())
                            })
                            .and_then(|()| engine.meta_lock_contention())
                            .map_err(|e| e.to_string()),
                    };
                    let msg = match msg {
                        Ok((range, stripe)) => format!(
                            "range_alias_ns={} range_exact_waits={} range_exact_wait_ns={} stripe_alias_ns={} stripe_exact_waits={} stripe_exact_wait_ns={}\n{}\nok\n",
                            range.alias_ns,
                            range.exact_waits,
                            range.exact_wait_ns,
                            stripe.alias_ns,
                            stripe.exact_waits,
                            stripe.exact_wait_ns,
                            if range.exact_mode { "on" } else { "off" }
                        ),
                        Err(e) => format!("error: {e}\n"),
                    };
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Lane-affine region walks. The reply's census is the self-proof
                // AND the mechanism: lane refills inside vs outside each lane's
                // slice, counted under both arms.
                "lane-affine-regions" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let Some(allocator) = opt.as_ref().and_then(|e| e.allocator()) else {
                        let _ = stream.write_all(
                            b"error: lane-affine-regions needs a started engine\n",
                        );
                        let _ = stream.flush();
                        continue;
                    };
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                allocator.set_lane_affine_regions(true);
                                tracing::info!("lane region walks: from each lane's slice");
                            }
                            "off" | "false" | "0" => {
                                allocator.set_lane_affine_regions(false);
                                tracing::info!("lane region walks: ascending from region 0");
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: lane-affine-regions [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let st = allocator.lane_affine_stats();
                    let msg = format!(
                        "unaligned_in_slice={} unaligned_out_of_slice={} aligned_switch_in_slice={} aligned_switch_out_of_slice={}\n{}\nok\n",
                        st.unaligned_in_slice,
                        st.unaligned_out_of_slice,
                        st.aligned_switch_in_slice,
                        st.aligned_switch_out_of_slice,
                        if allocator.lane_affine_regions() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Healthy parity-LD (LV3) reads without chunklet's outer range
                // lock. The reply's counters prove the path: `unlocked` moves only
                // under `on`; `range_lock_ns` is the wait it removes.
                "lv3-unlocked-reads" => {
                    use crate::chunklet_pool::read_lock;
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                read_lock::set_unlocked(true);
                                tracing::info!("parity-LD healthy reads: no range lock");
                            }
                            "off" | "false" | "0" => {
                                read_lock::set_unlocked(false);
                                tracing::info!("parity-LD reads: range lock");
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: lv3-unlocked-reads [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (calls, unlocked, fallbacks, range_lock_ns) = read_lock::stats();
                    let msg = format!(
                        "read_calls={calls} unlocked={unlocked} fallbacks={fallbacks} \
                         range_lock_ns={range_lock_ns}\n{}\nok\n",
                        if read_lock::unlocked() { "on" } else { "off" }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // ublk writes owing LV2 durability: the io worker parks them on
                // its dispatcher group and arms the wake itself (`on`), or sends
                // them down the dispatcher channel, waking a dispatcher per
                // write (`off`). The reply's counters prove which path ran.
                "durable-self-arm" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::frontend::ublk::set_durable_self_arm_enabled(true);
                                tracing::info!("ublk durability: io worker arms the wake");
                            }
                            "off" | "false" | "0" => {
                                crate::frontend::ublk::set_durable_self_arm_enabled(false);
                                tracing::info!("ublk durability: dispatcher channel");
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: durable-self-arm [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (parked, resolved, routed) =
                        crate::frontend::ublk::durable_self_arm_stats();
                    let msg = format!(
                        "self_parked={parked} self_resolved={resolved} routed={routed}\n{}\nok\n",
                        if crate::frontend::ublk::durable_self_arm_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Foreground LV3 reads on the caller's thread instead of a
                // read-pool worker (chunklet backend only). The reply carries
                // the inline call/read counters ahead of the state line, so a
                // flip can be proven by the counters moving.
                "read-inline" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::io::read_pool::set_read_inline_enabled(true);
                                tracing::info!("foreground reads: inline on the caller thread");
                            }
                            "off" | "false" | "0" => {
                                crate::io::read_pool::set_read_inline_enabled(false);
                                tracing::info!("foreground reads: read pool");
                            }
                            _ => {
                                let _ = stream.write_all(b"error: usage: read-inline [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (calls, reads) = crate::io::read_pool::read_inline_stats();
                    let msg = format!(
                        "inline_calls={calls} inline_reads={reads}\n{}\nok\n",
                        if crate::io::read_pool::read_inline_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Foreground reads decoded straight into the host buffer
                // (needs `read-inline`). The reply carries the direct-DMA,
                // direct-decode and staged read counters ahead of the state
                // line: under `off` none of them move.
                "read-direct" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::io::read_pool::set_read_direct_enabled(true);
                                tracing::info!("foreground reads: decoded into the host buffer");
                            }
                            "off" | "false" | "0" => {
                                crate::io::read_pool::set_read_direct_enabled(false);
                                tracing::info!("foreground reads: Vec per read, then copied");
                            }
                            _ => {
                                let _ = stream.write_all(b"error: usage: read-direct [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (dma, decode, staged) = crate::io::read_pool::read_direct_stats();
                    let msg = format!(
                        "direct_dma={dma} direct_decode={decode} staged={staged}\n{}\nok\n",
                        if crate::io::read_pool::read_direct_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // LV2 root-write lanes flush and publish their own epochs
                // (`on`) instead of handing them to the single durability
                // coordinator (`off`); the packed checkpoint page moves to a
                // low-rate thread off the ack path. Self-proof: `lane_epochs`
                // moves only under `on`, `ckpt_pages` with it.
                "lv2-lane-publish" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::buffer::pool::set_lv2_lane_publish_enabled(true)
                            }
                            "off" | "false" | "0" => {
                                crate::buffer::pool::set_lv2_lane_publish_enabled(false)
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: lv2-lane-publish [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                        tracing::info!(
                            enabled = crate::buffer::pool::lv2_lane_publish_enabled(),
                            "LV2 lane-publish switched"
                        );
                    }
                    let s = crate::buffer::pool::lv2_lane_publish_stats();
                    let msg = format!(
                        "lane_epochs={} lane_flush_ns={} lane_publish_ns={} ckpt_pages={} \
                         ckpt_failures={}\n{}\nok\n",
                        s.lane_epochs,
                        s.lane_flush_ns,
                        s.lane_publish_ns,
                        s.ckpt_pages,
                        s.ckpt_failures,
                        if crate::buffer::pool::lv2_lane_publish_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // ublk requests routed to the least-loaded io worker group
                // (`on`) or round-robin (`off`). The reply's `redirected`
                // count moves only under `on`.
                "io-worker-jsq" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::frontend::ublk::set_io_worker_jsq_enabled(true);
                                tracing::info!("ublk io workers: least-loaded group");
                            }
                            "off" | "false" | "0" => {
                                crate::frontend::ublk::set_io_worker_jsq_enabled(false);
                                tracing::info!("ublk io workers: round-robin groups");
                            }
                            _ => {
                                let _ = stream.write_all(b"error: usage: io-worker-jsq [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (routed, redirected) = crate::frontend::ublk::io_worker_jsq_stats();
                    let msg = format!(
                        "routed={routed} redirected={redirected}\n{}\nok\n",
                        if crate::frontend::ublk::io_worker_jsq_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Idle ublk io workers park on their group's cascade parker
                // (`on`) or inside the crossbeam channel (`off`). The reply's
                // `parks` moves only under `on`; `sender_wakes` vs
                // `worker_wakes` says who paid for the wakes.
                "io-cascade-wake" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::frontend::ublk::set_io_cascade_wake_enabled(true);
                                tracing::info!("ublk io workers: cascade wake");
                            }
                            "off" | "false" | "0" => {
                                crate::frontend::ublk::set_io_cascade_wake_enabled(false);
                                tracing::info!("ublk io workers: channel wake");
                            }
                            _ => {
                                let _ = stream.write_all(b"error: usage: io-cascade-wake [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (sender_wakes, worker_wakes, parks) =
                        crate::worker_queue::cascade_stats();
                    let msg = format!(
                        "sender_wakes={sender_wakes} worker_wakes={worker_wakes} parks={parks}\n{}\nok\n",
                        if crate::frontend::ublk::io_cascade_wake_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // The shared io worker pool served at its spawned width
                // (`ublk.io_workers_wide`, `on`) or at `io_workers` (`off`). The
                // reply's `wide` count moves only under `on`.
                "io-workers-wide" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::frontend::ublk::set_io_workers_wide_enabled(true);
                                tracing::info!("ublk io workers: spawned width");
                            }
                            "off" | "false" | "0" => {
                                crate::frontend::ublk::set_io_workers_wide_enabled(false);
                                tracing::info!("ublk io workers: io_workers width");
                            }
                            _ => {
                                let _ = stream.write_all(b"error: usage: io-workers-wide [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (routed, wide) = crate::frontend::ublk::io_workers_wide_stats();
                    let msg = format!(
                        "routed={routed} wide={wide}\n{}\nok\n",
                        if crate::frontend::ublk::io_workers_wide_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Non-READ ublk requests on the separate write pool (`on`) or
                // the shared io worker pool (`off`). The reply's `write_pool`
                // count moves only under `on`.
                "io-write-pool" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::frontend::ublk::set_io_write_pool_enabled(true);
                                tracing::info!("ublk writes: separate write pool");
                            }
                            "off" | "false" | "0" => {
                                crate::frontend::ublk::set_io_write_pool_enabled(false);
                                tracing::info!("ublk writes: shared io worker pool");
                            }
                            _ => {
                                let _ = stream.write_all(b"error: usage: io-write-pool [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (routed, write_pool) = crate::frontend::ublk::io_write_pool_stats();
                    let msg = format!(
                        "routed={routed} write_pool={write_pool}\n{}\nok\n",
                        if crate::frontend::ublk::io_write_pool_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Whole-block appends' block stripes: `block-write-lock off`
                // takes none (⛔ aligned-only loads: `partial` must not move),
                // `block-write-lock-shared on` takes them shared. The reply's
                // exclusive / shared / unlocked counts say which arm ran.
                "block-write-lock" | "block-write-lock-shared" => {
                    let knob = parts[0];
                    let set: fn(bool) = if knob == "block-write-lock" {
                        crate::zone::manager::set_block_write_lock_enabled
                    } else {
                        crate::zone::manager::set_block_write_lock_shared
                    };
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => set(true),
                            "off" | "false" | "0" => set(false),
                            _ => {
                                let _ = stream
                                    .write_all(format!("error: usage: {knob} [on|off]\n").as_bytes());
                                let _ = stream.flush();
                                continue;
                            }
                        }
                        tracing::info!(
                            locked = crate::zone::manager::block_write_lock_enabled(),
                            shared = crate::zone::manager::block_write_lock_shared(),
                            "whole-block appends: block stripes"
                        );
                    }
                    let st = crate::zone::manager::block_lock_stats();
                    let state = if knob == "block-write-lock" {
                        crate::zone::manager::block_write_lock_enabled()
                    } else {
                        crate::zone::manager::block_write_lock_shared()
                    };
                    let msg = format!(
                        "exclusive={} shared={} unlocked={} contended={} wait_us={} partial={}\n{}\nok\n",
                        st.exclusive,
                        st.shared,
                        st.unlocked,
                        st.contended,
                        st.wait_ns / 1000,
                        st.partial,
                        if state { "on" } else { "off" }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Park-first receives on the foreground IO path (ublk io
                // worker request wait, read-pool reply wait). `off` is crossbeam's own
                // `recv`, which spins 127 PAUSE + 4 `sched_yield` before it
                // parks: the baseline arm, told apart by per-thread
                // `perf stat -e syscalls:sys_enter_sched_yield`.
                "io-park-first" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::wait::set_io_park_first_enabled(true);
                                tracing::info!("foreground IO receives: park-first");
                            }
                            "off" | "false" | "0" => {
                                crate::wait::set_io_park_first_enabled(false);
                                tracing::info!("foreground IO receives: crossbeam spin+yield");
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: io-park-first [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!(
                        "{}\nok\n",
                        if crate::wait::io_park_first_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // The same switch for the LV2 commit-log sync arena, separate
                // from `mem-arena` so the two consumers are separately
                // measurable: one flag for both would flip them together and
                // then neither arm measures the consumer it is named after.
                //
                // This is the arm for the madvise/TLB-shootdown work — with it
                // off, every span buffer goes back to `alloc_zeroed` and
                // jemalloc's purge-to-zero, which is what
                // `perf stat -e syscalls:sys_enter_madvise` and the
                // `/proc/interrupts` TLB row should then show.
                "mem-arena-lv2" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::mem::set_arena_lv2_enabled(true);
                                tracing::info!("LV2 sync slab arena enabled");
                            }
                            "off" | "false" | "0" => {
                                crate::mem::set_arena_lv2_enabled(false);
                                tracing::info!("LV2 sync slab arena disabled (heap path)");
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: mem-arena-lv2 [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!(
                        "{}\nok\n",
                        if crate::mem::arena_lv2_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // metadb's two checkpoint fan-outs (L2P fold, rc sample) used
                // `std::thread::scope`, i.e. 16 fresh threads per cycle, and
                // each exiting thread ran jemalloc's `tsd_cleanup` ->
                // `pac_decay_all`, purging every dirty extent it had built:
                // ~954 `madvise(MADV_DONTNEED)` per exit, 3,815/s, each
                // broadcasting a TLB-shootdown IPI to every CPU sharing the mm.
                // `off` restores the scoped threads, which is the baseline arm
                // for that measurement.
                // metadb L2P leaf writes: an overwrite whose old unit dies with
                // it rewrites that unit-dict entry in place instead of
                // compacting the whole page. `off` restores compact-on-every-
                // full-dict-overwrite — the baseline arm. Self-proof is the
                // `in_place` counter in the reply (moves only under `on`).
                "metadb-leaf-reuse" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => onyx_metadb::set_leaf_unit_reuse_enabled(true),
                            "off" | "false" | "0" => {
                                onyx_metadb::set_leaf_unit_reuse_enabled(false)
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: metadb-leaf-reuse [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                        tracing::info!(
                            enabled = onyx_metadb::leaf_unit_reuse_enabled(),
                            "metadb leaf unit reuse switched"
                        );
                    }
                    let s = onyx_metadb::leaf_unit_stats();
                    // `seq_clamps`: live L2P seqs raised to a saturated leaf
                    // base (a leaf's live seqs spanning >= 2^32; metadb
                    // `leaf_compact::saturating_seq_base`).
                    let msg = format!(
                        "in_place={} compactions={} seq_clamps={}\n{}\nok\n",
                        s.in_place_reuses,
                        s.compactions,
                        s.seq_clamps,
                        if s.reuse_enabled { "on" } else { "off" }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // A host read pins its LV3 blocks with ONE hazard guard
                // (`pin_batch`) instead of one per mapped LBA. `off` restores
                // the per-LBA `pin_many` guards — the baseline arm. Self-proof
                // is `batch_calls` in the reply (moves only under `on`).
                "hazard-batch" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::space::hazard::set_hazard_batch_enabled(true)
                            }
                            "off" | "false" | "0" => {
                                crate::space::hazard::set_hazard_batch_enabled(false)
                            }
                            _ => {
                                let _ = stream.write_all(b"error: usage: hazard-batch [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                        tracing::info!(
                            enabled = crate::space::hazard::hazard_batch_enabled(),
                            "read-path hazard batch pin switched"
                        );
                    }
                    let hz = crate::space::hazard::PbaHazards::stats();
                    let msg = format!(
                        "batch_calls={} pin_calls={} pin_pbas={}\n{}\nok\n",
                        hz.batch_calls,
                        hz.pin_calls,
                        hz.pin_pbas,
                        if crate::space::hazard::hazard_batch_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // A host read (< 32 LBAs) skips its post-pin metadata re-check
                // when the hazard table's free generation did not move between
                // its lookup and its pins. `off` always re-checks — the
                // baseline arm. Self-proof is `skipped` in the reply (moves
                // only under `on`); `free_generation` is the rate that forces
                // a re-check under `on`.
                "read-recheck-gen" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::zone::manager::set_read_recheck_gen_enabled(true)
                            }
                            "off" | "false" | "0" => {
                                crate::zone::manager::set_read_recheck_gen_enabled(false)
                            }
                            _ => {
                                let _ =
                                    stream.write_all(b"error: usage: read-recheck-gen [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                        tracing::info!(
                            enabled = crate::zone::manager::read_recheck_gen_enabled(),
                            "read post-pin re-check generation skip switched"
                        );
                    }
                    let (skipped, rechecked) = crate::zone::manager::read_recheck_stats();
                    let msg = format!(
                        "skipped={} rechecked={} free_generation={}\n{}\nok\n",
                        skipped,
                        rechecked,
                        crate::space::hazard::PbaHazards::stats().generation,
                        if crate::zone::manager::read_recheck_gen_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // LV2 write payloads come from / go back to bounded per-length
                // free lists instead of jemalloc. `off` allocates and frees per
                // write again — the baseline arm. Self-proof is `hits` in the
                // reply (moves only under `on`).
                "payload-pool" => {
                    use crate::mem::payload;
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => payload::set_payload_pool_enabled(true),
                            "off" | "false" | "0" => payload::set_payload_pool_enabled(false),
                            _ => {
                                let _ = stream.write_all(b"error: usage: payload-pool [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                        tracing::info!(
                            enabled = payload::payload_pool_enabled(),
                            "write payload pool switched"
                        );
                    }
                    let st = payload::payload_pool_stats();
                    let msg = format!(
                        "hits={} misses={} recycled={} evicted={} pooled_bytes={}\n{}\nok\n",
                        st.hits,
                        st.misses,
                        st.recycled,
                        st.evicted,
                        st.pooled_bytes,
                        if payload::payload_pool_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // chunklet's healthy read path (carve, SQE build, CQ drain) runs
                // on its thread's reused `Vec`s. `off` allocates per call again —
                // the baseline arm. Self-proof is `pooled` in the reply (moves
                // only under `on`).
                "chunklet-scratch" => {
                    use crate::chunklet_pool::submit_scratch;
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => submit_scratch::set_enabled(true),
                            "off" | "false" | "0" => submit_scratch::set_enabled(false),
                            _ => {
                                let _ =
                                    stream.write_all(b"error: usage: chunklet-scratch [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                        tracing::info!(
                            enabled = submit_scratch::enabled(),
                            "chunklet read scratch switched"
                        );
                    }
                    let msg = format!(
                        "pooled={}\n{}\nok\n",
                        submit_scratch::pooled(),
                        if submit_scratch::enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // A host read runs on its thread's reused `Vec`s (zone manager,
                // inline read pool, `pin_batch`, metadb `multi_get`) instead of
                // fresh ones. `off` allocates per read again — the baseline
                // arm. Self-proof is `pooled` in the reply (moves only under
                // `on`; `fresh` under `off`).
                "read-scratch" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                crate::mem::scratch::set_read_scratch_enabled(true)
                            }
                            "off" | "false" | "0" => {
                                crate::mem::scratch::set_read_scratch_enabled(false)
                            }
                            _ => {
                                let _ = stream.write_all(b"error: usage: read-scratch [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                        tracing::info!(
                            enabled = crate::mem::scratch::read_scratch_enabled(),
                            "host read scratch switched"
                        );
                    }
                    let (pooled, fresh) = crate::mem::scratch::read_scratch_stats();
                    let msg = format!(
                        "pooled={} fresh={}\n{}\nok\n",
                        pooled,
                        fresh,
                        if crate::mem::scratch::read_scratch_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // metadb `multi_get`: probe the L2P buffer once per slot per
                // shard batch instead of per LBA. `off` restores the scalar
                // walk — the baseline arm. Self-proof is `batched`/`scalar` in
                // the reply (each moves only under its own arm).
                "metadb-read-batch" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => onyx_metadb::set_read_batch_enabled(true),
                            "off" | "false" | "0" => onyx_metadb::set_read_batch_enabled(false),
                            _ => {
                                let _ =
                                    stream.write_all(b"error: usage: metadb-read-batch [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                        tracing::info!(
                            enabled = onyx_metadb::read_batch_enabled(),
                            "metadb multi_get batched buffer probe switched"
                        );
                    }
                    let s = onyx_metadb::read_batch_stats();
                    let msg = format!(
                        "batched={} scalar={}\n{}\nok\n",
                        s.batched,
                        s.scalar,
                        if s.enabled { "on" } else { "off" }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // metadb seals the L2P shards' dirty pages and builds the RC
                // shards' page maps on its checkpoint pool instead of one shard
                // after another on the sync thread. Default on. Self-proof is `runs` on the reply (moves only under `on`,
                // once per checkpoint). Safe at any moment: read per checkpoint.
                "metadb-parallel-seal" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => onyx_metadb::set_parallel_seal_enabled(true),
                            "off" | "false" | "0" => onyx_metadb::set_parallel_seal_enabled(false),
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: metadb-parallel-seal [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                        tracing::info!(
                            enabled = onyx_metadb::parallel_seal_enabled(),
                            "metadb parallel checkpoint seal switched"
                        );
                    }
                    let msg = format!(
                        "runs={}\n{}\nok\n",
                        onyx_metadb::parallel_seal_runs(),
                        if onyx_metadb::parallel_seal_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // metadb commits without dedup ops return once their L2P work
                // is applied; the refcount stages finish on the RC lanes in the
                // same LSN order and report freed PBAs through a sink that the
                // lineage drain retires. Default off. Self-proof is `commits=`
                // (moves only under `on`); `lag_*` is commit return -> last RC
                // stage, `waits=` counts rc readers that had to wait.
                "metadb-rc-async" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => onyx_metadb::set_rc_async_enabled(true),
                            "off" | "false" | "0" => onyx_metadb::set_rc_async_enabled(false),
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: metadb-rc-async [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    if parts.get(1).is_some() {
                        // A Db follows the switch only under its apply gate's
                        // write side; latch now rather than at the next
                        // checkpoint.
                        if let Some(e) = opt.as_ref() {
                            e.meta().latch_rc_async_switch();
                        }
                        tracing::info!(
                            enabled = onyx_metadb::rc_async_enabled(),
                            "metadb rc-async commit switched"
                        );
                    }
                    let stats = opt
                        .as_ref()
                        .map(|e| {
                            let s = e.meta().rc_async_stats();
                            format!(
                                "commits={} sync_fallbacks={} outstanding={} outstanding_max={} \
                                 lag_us={} lag_max_us={} freed_pbas={} waits={} wait_us={} \
                                 failures={}\n",
                                s.commits,
                                s.sync_fallbacks,
                                s.outstanding,
                                s.outstanding_max,
                                s.lag_us,
                                s.lag_max_us,
                                s.freed_pbas,
                                s.waits,
                                s.wait_us,
                                s.failures
                            )
                        })
                        .unwrap_or_default();
                    let msg = format!(
                        "{stats}{}\nok\n",
                        if onyx_metadb::rc_async_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // A refcount condense builds its pages before taking the shard's
                // fold lock; only the publish + clears hold it, so commits' RC
                // stages on that shard stop parking behind a whole-table rewrite
                // (~2 s per shard every 8th checkpoint). Default off. Self-proof
                // is `runs=` (moves only under `on`, once per condensed shard).
                "metadb-condense-outside" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                onyx_metadb::set_condense_build_outside_fold_enabled(true)
                            }
                            "off" | "false" | "0" => {
                                onyx_metadb::set_condense_build_outside_fold_enabled(false)
                            }
                            _ => {
                                let _ = stream.write_all(
                                    b"error: usage: metadb-condense-outside [on|off]\n",
                                );
                                let _ = stream.flush();
                                continue;
                            }
                        }
                        tracing::info!(
                            enabled = onyx_metadb::condense_build_outside_fold_enabled(),
                            "metadb condense build outside the fold lock switched"
                        );
                    }
                    let msg = format!(
                        "runs={}\n{}\nok\n",
                        onyx_metadb::condense_builds_outside_fold(),
                        if onyx_metadb::condense_build_outside_fold_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                "metadb-ckpt-pool" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                onyx_metadb::set_checkpoint_pool_enabled(true);
                                tracing::info!("metadb checkpoint worker pool enabled");
                            }
                            "off" | "false" | "0" => {
                                onyx_metadb::set_checkpoint_pool_enabled(false);
                                tracing::info!(
                                    "metadb checkpoint worker pool disabled (scoped threads)"
                                );
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: metadb-ckpt-pool [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!(
                        "{}\nok\n",
                        if onyx_metadb::checkpoint_pool_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // metadb's process-wide `Page` buffer pool. A 4 KiB heap buffer is
                // a jemalloc slab of its own, so every page alloc/free was an
                // extent operation and every freed page a dirty extent to purge;
                // the checkpoint thread spent 22.4 % of its CPU in the allocator.
                // `off` puts every page back on a fresh heap buffer — the baseline
                // arm; the self-proof is `fresh`/`takes` on `metadb_page_pool`.
                // `metadb-page-pool cap <bytes>` resizes the global stack's cap
                // live, so a cap sweep needs no restart; it echoes the cap.
                "metadb-page-pool" if parts.get(1) == Some(&"cap") => {
                    let Some(bytes) = parts.get(2).and_then(|v| v.parse::<usize>().ok()) else {
                        let _ = stream.write_all(b"error: usage: metadb-page-pool cap <bytes>\n");
                        let _ = stream.flush();
                        continue;
                    };
                    onyx_metadb::set_page_pool_max_free_bytes(bytes);
                    let cap = onyx_metadb::page_pool_stats().max_free_pages * 4096;
                    tracing::info!(cap_bytes = cap, "metadb page buffer pool cap set");
                    let _ = stream.write_all(format!("{cap}\nok\n").as_bytes());
                    let _ = stream.flush();
                }
                "metadb-page-pool" => {
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                onyx_metadb::set_page_pool_enabled(true);
                                tracing::info!("metadb page buffer pool enabled");
                            }
                            "off" | "false" | "0" => {
                                onyx_metadb::set_page_pool_enabled(false);
                                tracing::info!("metadb page buffer pool disabled (heap pages)");
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: metadb-page-pool [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!(
                        "{}\nok\n",
                        if onyx_metadb::page_pool_enabled() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Read or set the LV3 write-bundle width (design D1,
                // `flush.stripe_run_max_stripes`): how many consecutive exactly-full
                // stripe groups share one contiguous extent and therefore one write
                // op. `1` is the shipped one-stripe-per-op shape.
                //
                // Flippable at runtime because that is the only valid A/B on this
                // box (see `mem-arena`), and safe mid-run: it changes how the NEXT
                // batch groups its allocations, and a bundle already in flight
                // carries its own width. ⚠ The ARENA class table is only widened at
                // open (`apply_stripe_run_tuning`), so raising this past the
                // configured cap in a running engine can push bundle buffers to the
                // heap — watch `mem_arena.overflow`.
                "stripe-run" => {
                    if let Some(arg) = parts.get(1) {
                        match arg.parse::<u32>() {
                            Ok(stripes) => {
                                let effective =
                                    crate::buffer::flush::set_stripe_run_max_stripes(stripes);
                                tracing::info!(
                                    requested = stripes,
                                    effective,
                                    "LV3 write bundle width set"
                                );
                            }
                            Err(_) => {
                                let msg = format!(
                                    "error: usage: stripe-run [<stripes 1..={}>]\n",
                                    crate::buffer::flush::MAX_STRIPE_RUN_STRIPES
                                );
                                let _ = stream.write_all(msg.as_bytes());
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!("{}\nok\n", crate::buffer::flush::stripe_run_max_stripes());
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Read or set the LV3 device-concurrency pair:
                //   lv3-batch [<target_bytes> <min_dispatch_bytes> [<coalesce_us>]]
                //
                // `target_bytes` both ends an aggregation window early AND cuts a
                // writer request into chunks, and `submit_many` sends every chunk
                // before waiting on any of them — so lowering it turns ONE lane's
                // batch into several independent requests that each dispatch to
                // their own executor. That is the concurrency lever: the box
                // measured 0.85 device calls in flight against six executors while
                // the same LD does 1738 MiB/s at 6 concurrent callers.
                //
                // `min_dispatch_bytes` is the floor under `idle_dispatch`. An
                // explicit value arms early dispatch; `0` derives the floor from
                // `target_bytes` and disarms it, so `lv3-batch 0 0` restores the
                // shipped shape exactly. Without a floor, early dispatch hands
                // the device a fragment and (through the writer's
                // try_recv-empty drain) shrinks the producer's next batch to
                // match — that is exactly how the 2026-08-14 zero-floor arm lost
                // 1007 -> 771 MiB/s.
                //
                // ⚠ The executor COUNT is not settable here: it sizes a thread
                // pool at engine start. Everything that can be live is, because an
                // arm-per-restart A/B on this box measures pool age.
                "lv3-batch" => {
                    if let Some(target) = parts.get(1) {
                        let min_dispatch = parts.get(2).copied().unwrap_or("0");
                        let parsed = target.parse::<usize>().and_then(|target_bytes| {
                            min_dispatch.parse::<usize>().map(|floor| (target_bytes, floor))
                        });
                        let coalesce_us = match parts.get(3) {
                            Some(raw) => match raw.parse::<u64>() {
                                Ok(us) => Some(us),
                                Err(_) => {
                                    let _ = stream.write_all(
                                        b"error: usage: lv3-batch [<target_bytes> <min_dispatch_bytes> [<coalesce_us>]]\n",
                                    );
                                    let _ = stream.flush();
                                    continue;
                                }
                            },
                            None => None,
                        };
                        match parsed {
                            Ok((target_bytes, min_dispatch_bytes)) => {
                                let (cur_coalesce, _, executors, _, _) =
                                    crate::io::engine::lv3_batch_tuning();
                                crate::io::engine::set_lv3_batch_tuning(
                                    coalesce_us.unwrap_or(cur_coalesce),
                                    target_bytes,
                                    executors,
                                    // A floor is only meaningful with early
                                    // dispatch, so an explicit floor arms it and
                                    // `0` disarms it. That makes `lv3-batch 0 0`
                                    // restore the shipped shape exactly, which a
                                    // bracketing baseline arm depends on.
                                    //
                                    // Clearing the config's `idle_dispatch` here
                                    // is behaviourally exact, not a silent
                                    // override: with `0` the floor DERIVES from
                                    // the byte target, and a batch at the byte
                                    // target already left through the target-hit
                                    // branch — so early dispatch is unreachable
                                    // either way. Pass `1` for the old
                                    // zero-floor behaviour.
                                    min_dispatch_bytes > 0,
                                    min_dispatch_bytes,
                                );
                            }
                            Err(_) => {
                                let _ = stream.write_all(
                                    b"error: usage: lv3-batch [<target_bytes> <min_dispatch_bytes> [<coalesce_us>]]\n",
                                );
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (coalesce_us, target_bytes, executors, idle, min_dispatch_bytes) =
                        crate::io::engine::lv3_batch_tuning();
                    tracing::info!(
                        coalesce_us,
                        target_bytes,
                        executors,
                        idle_dispatch = idle,
                        min_dispatch_bytes,
                        "LV3 batch tuning"
                    );
                    let msg = format!(
                        "target_bytes={target_bytes} min_dispatch_bytes={min_dispatch_bytes} coalesce_us={coalesce_us} idle_dispatch={idle} executors={executors}\nok\n"
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Read or set the writer lane's batch accumulation targets:
                //   writer-batch [<read_active_target_units> <coalesce_us> [<target_bytes>]]
                //
                // The read-active pair is what a mixed workload actually runs on:
                // `read_active` comes from the GLOBAL read counter, so every lane
                // is read-active on essentially every cycle, and its 32-unit
                // target makes each LV3 request 128 KiB. Confirm with
                // `flush_writer_batch: read_active_cycles / cycles` before tuning.
                //
                // Pair a raised target with a raised deadline or the lane just
                // times out at the old size, and watch metadb commits/s: a bigger
                // lane batch should LOWER them.
                "writer-batch" => {
                    if let Some(units) = parts.get(1) {
                        let coalesce = parts.get(2).copied().unwrap_or("0");
                        let target_bytes = parts.get(3).copied().unwrap_or("0");
                        let parsed = units.parse::<usize>().ok().and_then(|units| {
                            let us = coalesce.parse::<u64>().ok()?;
                            let bytes = target_bytes.parse::<usize>().ok()?;
                            Some((units, us, bytes))
                        });
                        match parsed {
                            Some((units, us, bytes)) => {
                                crate::buffer::flush::set_writer_batch_tuning(units, us, bytes);
                            }
                            None => {
                                let _ = stream.write_all(
                                    b"error: usage: writer-batch [<target_units> <coalesce_us> [<target_bytes>]]\n",
                                );
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let (units, coalesce_us, target_bytes) =
                        crate::buffer::flush::writer_batch_tuning();
                    tracing::info!(
                        read_active_target_units = units,
                        read_active_coalesce_us = coalesce_us,
                        batch_target_bytes = target_bytes,
                        "writer lane batch targets"
                    );
                    let msg = format!(
                        "read_active_target_units={units} read_active_coalesce_us={coalesce_us} batch_target_bytes={target_bytes}\nok\n"
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Read or flip the width-biased stripe-reserve refill (design D2,
                // `storage.stripe_refill_width_bias`) — the SUPPLY half of
                // `stripe-run`: without it a bundle is only as wide as the
                // low-address window a live block has pinned (box: 2.1 stripes).
                // Needs a running engine because it lives on the allocator instance.
                "refill-width-bias" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let Some(allocator) = opt.as_ref().and_then(|e| e.allocator()) else {
                        let _ = stream.write_all(
                            b"error: refill-width-bias needs a started engine\n",
                        );
                        let _ = stream.flush();
                        continue;
                    };
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                allocator.set_stripe_refill_width_bias(true);
                                tracing::info!("stripe-reserve refill: widest run first");
                            }
                            "off" | "false" | "0" => {
                                allocator.set_stripe_refill_width_bias(false);
                                tracing::info!("stripe-reserve refill: lowest address first");
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: refill-width-bias [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!(
                        "{}\nok\n",
                        if allocator.stripe_refill_width_bias() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // Read or flip chunklet's batched-submit knobs. `uring-wait` is
                // one `io_uring_enter` per wave instead of one per completion;
                // `uring-wave` is how many SQEs a wave carries. Box-measured
                // 2026-08-18: 91.3% of a chunklet write call is completion wait,
                // ~1186 enters per call because the wait is per-CQE.
                //
                // ⛔ `uring-wave` ALONE is near-useless: with a per-CQE wake the
                // total enters ≈ total SQEs no matter how wide the wave is, so
                // `uring-wait on` is the prerequisite for it to mean anything.
                //
                // Runtime-flippable for the same reason as `mem-arena`: the A/B
                // must stay inside one process at one pool age. Safe mid-IO —
                // both are read once per drain, and a wave already in flight
                // finishes under the value it started with.
                #[cfg(target_os = "linux")]
                "uring-wait" => {
                    use crate::chunklet_pool::uring_submit;
                    if let Some(arg) = parts.get(1) {
                        match *arg {
                            "on" | "true" | "1" => {
                                uring_submit::set_coalesced_wait(true);
                                tracing::info!("chunklet coalesced CQE wait enabled");
                            }
                            "off" | "false" | "0" => {
                                uring_submit::set_coalesced_wait(false);
                                tracing::info!(
                                    "chunklet coalesced CQE wait disabled (per-completion wake)"
                                );
                            }
                            _ => {
                                let _ = stream
                                    .write_all(b"error: usage: uring-wait [on|off]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!(
                        "{}\nok\n",
                        if uring_submit::coalesced_wait() {
                            "on"
                        } else {
                            "off"
                        }
                    );
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                #[cfg(target_os = "linux")]
                "uring-wave" => {
                    use crate::chunklet_pool::uring_submit;
                    if let Some(arg) = parts.get(1) {
                        match arg.parse::<usize>() {
                            // `0` is chunklet's "restore the historical wave"
                            // sentinel, so it is a legal argument here.
                            Ok(ops) => {
                                let effective = uring_submit::set_wave_ops(ops);
                                tracing::info!(
                                    requested = ops,
                                    effective,
                                    "chunklet submit wave size set"
                                );
                            }
                            Err(_) => {
                                let msg = format!(
                                    "error: usage: uring-wave [<ops 0..={}>]\n",
                                    uring_submit::MAX_WAVE_OPS
                                );
                                let _ = stream.write_all(msg.as_bytes());
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!("{}\nok\n", uring_submit::wave_ops());
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // The two SHAPE knobs, as opposed to the two syscall knobs above.
                // `uring-window` replaces the per-wave barrier with a sliding
                // window that refills on each completion; `r6-pipeline` overlaps
                // stripe i+1's parity compute with stripe i's device time.
                //
                // Box 2026-08-24, RWMIX=0 QD256 (the only load where LV3's device
                // leg dominates — at 70/30 the ring sits at 4% and these are
                // unmeasurable): a 22.3 ms RAID6 call is plan 1.70 + compute 3.92
                // + write 16.49 ms, and 15.2 ms of that write leg is 37 SEQUENTIAL
                // waves each waiting 0.41 ms for 34 SQEs while the drives answer
                // in 0.02-0.06 ms with aqu-sz 0.17-1.83. Both knobs attack that.
                //
                // ⚠ `uring-window` is in SQEs and must EXCEED the wave size (34
                // measured) to deepen the queue — the value 8 used to re-run the
                // chunklet test suite is a correctness stress value, not a perf
                // one. Runtime-flippable so the arms stay in one process at one
                // pool age; both are read once per batch, so a batch already in
                // flight finishes under the value it started with.
                #[cfg(target_os = "linux")]
                "uring-window" => {
                    use crate::chunklet_pool::uring_submit;
                    if let Some(arg) = parts.get(1) {
                        match arg.parse::<usize>() {
                            // `0` is chunklet's "restore the barrier" sentinel.
                            Ok(sqes) => {
                                let effective = uring_submit::set_write_window_sqes(sqes);
                                tracing::info!(
                                    requested = sqes,
                                    effective,
                                    "chunklet windowed submit set"
                                );
                            }
                            Err(_) => {
                                let msg = format!(
                                    "error: usage: uring-window [<sqes 0..={}>]\n",
                                    uring_submit::MAX_WAVE_OPS
                                );
                                let _ = stream.write_all(msg.as_bytes());
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!("{}\nok\n", uring_submit::write_window_sqes());
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                // chunklet's wave waits spin on the CQ for up to `uring-spin-us`
                // before sleeping, so a completion that lands within the budget
                // costs no wake and no runqueue wait. `on` = every IO class, or a
                // comma list of `foreground,drain_data,drain_meta,maintenance`;
                // `off` (shipped) sleeps at once. Self-proof is `hits` per class
                // on the reply (moves only while that class spins). Safe mid-IO:
                // read once per wait.
                #[cfg(target_os = "linux")]
                "uring-spin" => {
                    use crate::chunklet_pool::uring_submit;
                    if let Some(arg) = parts.get(1) {
                        match parse_spin_classes(arg) {
                            Some(mask) => {
                                uring_submit::set_spin_classes(mask);
                                tracing::info!(
                                    classes = %spin_class_names(mask),
                                    spin_us = uring_submit::spin_us(),
                                    "chunklet CQ spin-before-sleep set"
                                );
                            }
                            None => {
                                let _ = stream.write_all(
                                    b"error: usage: uring-spin [on|off|<foreground,drain_data,drain_meta,maintenance>]\n",
                                );
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let mask = uring_submit::spin_classes();
                    let wp = onyx_chunklet::write_path_stats();
                    let mut msg = format!(
                        "classes={} spin_us={}",
                        spin_class_names(mask),
                        uring_submit::spin_us()
                    );
                    for (class, c) in onyx_chunklet::io::IoClass::ALL.iter().zip(wp.submit.iter()) {
                        msg.push_str(&format!(
                            " {}=hits:{},misses:{},spin_ms:{}",
                            crate::metrics::chunklet_io_class_label(*class),
                            c.spin_hits,
                            c.spin_misses,
                            c.spin_ns / 1_000_000
                        ));
                    }
                    msg.push_str(if mask != 0 { "\non\nok\n" } else { "\noff\nok\n" });
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                #[cfg(target_os = "linux")]
                "uring-spin-us" => {
                    use crate::chunklet_pool::uring_submit;
                    if let Some(arg) = parts.get(1) {
                        match arg.parse::<u64>() {
                            // `0` restores chunklet's default budget.
                            Ok(us) => {
                                let effective = uring_submit::set_spin_us(us);
                                tracing::info!(requested = us, effective, "chunklet CQ spin budget set");
                            }
                            Err(_) => {
                                let _ = stream
                                    .write_all(b"error: usage: uring-spin-us [<us, 0 = default>]\n");
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!("{}\nok\n", uring_submit::spin_us());
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                #[cfg(target_os = "linux")]
                "r6-pipeline" => {
                    use crate::chunklet_pool::uring_submit;
                    if let Some(arg) = parts.get(1) {
                        match arg.parse::<usize>() {
                            // `0` restores the two-phase writer.
                            Ok(stripes) => {
                                let effective = uring_submit::set_r6_pipeline_stripes(stripes);
                                tracing::info!(
                                    requested = stripes,
                                    effective,
                                    "chunklet RAID6 pipelined writer set"
                                );
                            }
                            Err(_) => {
                                let _ = stream.write_all(
                                    b"error: usage: r6-pipeline [<stripes, 0 = two-phase>]\n",
                                );
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    let msg = format!("{}\nok\n", uring_submit::r6_pipeline_stripes());
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                #[cfg(not(target_os = "linux"))]
                "uring-wait" | "uring-wave" | "uring-window" | "r6-pipeline" => {
                    let _ = stream
                        .write_all(b"error: chunklet io_uring submit is Linux-only\n");
                    let _ = stream.flush();
                }
                // Rebuild the confine CPU budget on a LIVE engine. Same
                // motivation as the two shape knobs above — keep an A/B's arms
                // in one process at one pool age — but here the mechanism is
                // affinity rather than a global atomic: the stray-thread
                // enforcer re-pins every thread onto its role's set every 5 s
                // and its test is EXACT set equality, so a swap converges in
                // both directions (a new dedication narrows the shared halves,
                // dropping one widens them again) within two sweeps.
                //
                // ⚠ Wait ~10 s after a flip before opening a measurement
                // window; tools/core_budget_ab.sh does.
                //
                // Only the core-count parameters are settable. The rebuild
                // reads the config SNAPSHOT taken at confine setup, never the
                // file on disk, because the restart-per-arm harness rewrites
                // that file (see numa::CONFINE_CONFIG).
                //
                // ⚠ Parsed off `cmd` rather than `parts`, which is a
                // `splitn(4, ' ')` and therefore leaves everything from the
                // third argument on in one string.
                #[cfg(target_os = "linux")]
                "cores" => {
                    const CORES_USAGE: &[u8] = b"error: usage: cores [<lv2_cores> <lv3_cores> \
                        <reserve_cores> [<wait_class_cores> [<wait_class_groups>]]]\n";
                    let args: Vec<&str> = cmd.split_whitespace().skip(1).collect();
                    if !args.is_empty() {
                        match parse_cores_args(&args) {
                            Some((lv2, lv3, rsv, wait, groups)) => {
                                match crate::numa::apply_confine_budget(
                                    lv2, lv3, rsv, wait, groups,
                                ) {
                                    Ok(summary) => {
                                        tracing::info!(
                                            requested_lv2 = lv2,
                                            requested_lv3 = lv3,
                                            requested_reserve = rsv,
                                            requested_wait_class = ?wait,
                                            requested_wait_groups = ?groups,
                                            effective = %summary,
                                            "core budget swapped"
                                        );
                                    }
                                    Err(e) => {
                                        let msg = format!("error: {e}\n");
                                        let _ = stream.write_all(msg.as_bytes());
                                        let _ = stream.flush();
                                        continue;
                                    }
                                }
                            }
                            None => {
                                let _ = stream.write_all(CORES_USAGE);
                                let _ = stream.flush();
                                continue;
                            }
                        }
                    }
                    // Echo what is actually in force, so an arm can self-prove
                    // off the LIVE object rather than off the config it wrote.
                    let msg = format!("{}\nok\n", crate::numa::confine_budget_summary());
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }
                #[cfg(not(target_os = "linux"))]
                "cores" => {
                    let _ = stream.write_all(b"error: numa confine is Linux-only\n");
                    let _ = stream.flush();
                }
                "mode" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let mode_str = match opt.as_ref() {
                        None => "bare",
                        Some(eng) if eng.is_full_mode() => "active",
                        Some(_) => "standby",
                    };
                    let msg = format!("{}\nok\n", mode_str);
                    let _ = stream.write_all(msg.as_bytes());
                    let _ = stream.flush();
                }

                // ── Commands that require an engine ─────────────────
                "create-volume" => {
                    require_engine!(engine, stream);
                    if parts.len() < 4 {
                        let _ = stream.write_all(
                            b"error: usage: create-volume <name> <size> <compression>\n",
                        );
                        let _ = stream.flush();
                        continue;
                    }
                    let name = parts[1];
                    let size: u64 = match parts[2].parse() {
                        Ok(s) => s,
                        Err(_) => {
                            let _ = stream.write_all(b"error: invalid size\n");
                            let _ = stream.flush();
                            continue;
                        }
                    };
                    let algo = match parts[3].to_lowercase().as_str() {
                        "none" => CompressionAlgo::None,
                        "lz4" => CompressionAlgo::Lz4,
                        "zstd" => CompressionAlgo::Zstd { level: 3 },
                        _ => CompressionAlgo::Lz4,
                    };
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    match eng.create_volume(name, size, algo) {
                        Ok(_) => {
                            let msg = format!("ok {}\n", name);
                            let _ = stream.write_all(msg.as_bytes());
                        }
                        Err(e) => {
                            let msg = format!("error: {}\n", e);
                            let _ = stream.write_all(msg.as_bytes());
                        }
                    }
                    let _ = stream.flush();
                }
                "delete-volume" => {
                    require_engine!(engine, stream);
                    if parts.len() < 2 {
                        let _ = stream.write_all(b"error: usage: delete-volume <name>\n");
                        let _ = stream.flush();
                        continue;
                    }
                    let name = parts[1];
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    match eng.delete_volume(name) {
                        Ok(freed) => {
                            let msg = format!("ok {}\n", freed);
                            let _ = stream.write_all(msg.as_bytes());
                        }
                        Err(e) => {
                            let msg = format!("error: {}\n", e);
                            let _ = stream.write_all(msg.as_bytes());
                        }
                    }
                    let _ = stream.flush();
                }
                "list-volumes" => {
                    require_engine!(engine, stream);
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    match eng.list_volumes() {
                        Ok(volumes) => {
                            for vol in &volumes {
                                let msg = format!(
                                    "{} {} {} {:?}\n",
                                    vol.id.0, vol.size_bytes, vol.zone_count, vol.compression
                                );
                                let _ = stream.write_all(msg.as_bytes());
                            }
                            let _ = stream.write_all(b"ok\n");
                        }
                        Err(e) => {
                            let msg = format!("error: {}\n", e);
                            let _ = stream.write_all(msg.as_bytes());
                        }
                    }
                    let _ = stream.flush();
                }
                // ── Snapshot lifecycle commands ──────────────────
                "snapshot-create" => {
                    require_engine!(engine, stream);
                    if parts.len() < 3 {
                        let _ =
                            stream.write_all(b"error: usage: snapshot-create <volume> <name>\n");
                        let _ = stream.flush();
                        continue;
                    }
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    match eng.create_snapshot(parts[1], parts[2]) {
                        Ok(info) => {
                            let _ =
                                stream.write_all(format!("ok {}\n", info.snapshot_id).as_bytes());
                        }
                        Err(e) => {
                            let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                        }
                    }
                    let _ = stream.flush();
                }
                "snapshot-delete" => {
                    require_engine!(engine, stream);
                    if parts.len() < 3 {
                        let _ =
                            stream.write_all(b"error: usage: snapshot-delete <volume> <name>\n");
                        let _ = stream.flush();
                        continue;
                    }
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    match eng.delete_snapshot(parts[1], parts[2]) {
                        Ok(freed) => {
                            let _ = stream.write_all(format!("ok {}\n", freed).as_bytes());
                        }
                        Err(e) => {
                            let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                        }
                    }
                    let _ = stream.flush();
                }
                "snapshot-list" => {
                    require_engine!(engine, stream);
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    let volume = parts.get(1).copied().filter(|s| !s.is_empty());
                    match eng.list_snapshots(volume) {
                        Ok(snaps) => {
                            for s in &snaps {
                                let _ = stream.write_all(
                                    format!(
                                        "{}@{} id={} created_lsn={} created_at={} size={}\n",
                                        s.volume,
                                        s.name,
                                        s.snapshot_id,
                                        s.created_lsn,
                                        s.created_at,
                                        s.size_bytes
                                    )
                                    .as_bytes(),
                                );
                            }
                            let _ = stream.write_all(b"ok\n");
                        }
                        Err(e) => {
                            let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                        }
                    }
                    let _ = stream.flush();
                }
                "snapshot-clone" => {
                    require_engine!(engine, stream);
                    if parts.len() < 4 {
                        let _ = stream.write_all(
                            b"error: usage: snapshot-clone <volume> <name> <new_volume>\n",
                        );
                        let _ = stream.flush();
                        continue;
                    }
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    match eng.clone_snapshot(parts[1], parts[2], parts[3]) {
                        Ok(cfg) => {
                            let _ = stream.write_all(format!("ok {}\n", cfg.id.0).as_bytes());
                        }
                        Err(e) => {
                            let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                        }
                    }
                    let _ = stream.flush();
                }
                "snapshot-restore" => {
                    require_engine!(engine, stream);
                    if parts.len() < 3 {
                        let _ =
                            stream.write_all(b"error: usage: snapshot-restore <volume> <name>\n");
                        let _ = stream.flush();
                        continue;
                    }
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    match eng.restore_snapshot(parts[1], parts[2]) {
                        Ok(()) => {
                            let _ = stream.write_all(b"ok\n");
                        }
                        Err(e) => {
                            let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                        }
                    }
                    let _ = stream.flush();
                }
                "snapshots-json" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    match opt.as_ref() {
                        None => {
                            let _ = stream.write_all(b"[]\nok\n");
                        }
                        Some(eng) => {
                            let volume = parts.get(1).copied().filter(|s| !s.is_empty());
                            match eng.list_snapshots(volume) {
                                Ok(snaps) => {
                                    let arr: Vec<serde_json::Value> = snaps
                                        .iter()
                                        .map(|s| {
                                            serde_json::json!({
                                                "volume": s.volume,
                                                "name": s.name,
                                                "snapshot_id": s.snapshot_id,
                                                // created_at is stored as epoch nanos
                                                // (matches volume.created_at); emit
                                                // epoch seconds for the dashboard.
                                                "created_at": s.created_at / 1_000_000_000,
                                                "created_lsn": s.created_lsn,
                                                "size_bytes": s.size_bytes,
                                            })
                                        })
                                        .collect();
                                    let json =
                                        serde_json::to_string(&arr).unwrap_or_else(|_| "[]".into());
                                    let _ = stream.write_all(json.as_bytes());
                                    let _ = stream.write_all(b"\nok\n");
                                }
                                Err(e) => {
                                    let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                                }
                            }
                        }
                    }
                    let _ = stream.flush();
                }

                "volume-usage" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    match opt.as_ref() {
                        None => {
                            let _ = stream.write_all(b"error: engine not initialised\n");
                        }
                        Some(eng) => {
                            if parts.len() < 2 {
                                let _ = stream.write_all(b"error: usage: volume-usage <volume>\n");
                                let _ = stream.flush();
                                continue;
                            }
                            match eng.volume_usage(parts[1]) {
                                Ok(u) => {
                                    let payload =
                                        serde_json::to_string(&u).unwrap_or_else(|_| "{}".into());
                                    let _ = stream.write_all(payload.as_bytes());
                                    let _ = stream.write_all(b"\nok\n");
                                }
                                Err(e) => {
                                    let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                                }
                            }
                        }
                    }
                    let _ = stream.flush();
                }

                // ── JSON IPC commands (for dashboard) ────────────
                "status-json" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let ids = dev_ids.lock().unwrap().clone();
                    let mode_str = match opt.as_ref() {
                        None => "bare",
                        Some(eng) if eng.is_full_mode() => "active",
                        Some(_) => "standby",
                    };
                    let status = opt.as_ref().and_then(|eng| eng.status_snapshot().ok());
                    let payload = serde_json::json!({
                        "mode": mode_str,
                        "ublk_devices": ids,
                        "status": status,
                    });
                    let _ = stream.write_all(payload.to_string().as_bytes());
                    let _ = stream.write_all(b"\nok\n");
                    let _ = stream.flush();
                }
                "volumes-json" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    match opt.as_ref() {
                        None => {
                            let _ = stream.write_all(b"[]\nok\n");
                        }
                        Some(eng) => match eng.list_volumes() {
                            Ok(volumes) => {
                                // Enrich each volume with per-volume IO metrics
                                let vol_metrics = eng.metrics_snapshot();
                                let per_vol = eng.volume_metrics_snapshot();
                                let enriched: Vec<serde_json::Value> = volumes
                                    .iter()
                                    .map(|v| {
                                        let vm = per_vol
                                            .iter()
                                            .find(|(name, _)| name == &v.id.0)
                                            .map(|(_, s)| s.clone());
                                        serde_json::json!({
                                            "id": v.id.0,
                                            "size_bytes": v.size_bytes,
                                            "block_size": v.block_size,
                                            "compression": v.compression,
                                            "created_at": v.created_at,
                                            "zone_count": v.zone_count,
                                            "metrics": vm,
                                        })
                                    })
                                    .collect();
                                let _ = vol_metrics; // suppress unused warning
                                let json = serde_json::to_string(&enriched)
                                    .unwrap_or_else(|_| "[]".into());
                                let _ = stream.write_all(json.as_bytes());
                                let _ = stream.write_all(b"\nok\n");
                            }
                            Err(e) => {
                                let msg = format!("error: {}\n", e);
                                let _ = stream.write_all(msg.as_bytes());
                            }
                        },
                    }
                    let _ = stream.flush();
                }
                "metrics-json" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    match opt.as_ref() {
                        None => {
                            let _ = stream.write_all(b"{}\nok\n");
                        }
                        Some(eng) => {
                            let snapshot = eng.metrics_snapshot();
                            let json =
                                serde_json::to_string(&snapshot).unwrap_or_else(|_| "{}".into());
                            let _ = stream.write_all(json.as_bytes());
                            let _ = stream.write_all(b"\nok\n");
                        }
                    }
                    let _ = stream.flush();
                }

                // ── chunklet online operator ops ─────────────────
                "chunklet-status-json" => {
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    match opt.as_ref().and_then(|eng| eng.chunklet_pool()) {
                        Some(pool) => match pool.metrics() {
                            Ok(m) => {
                                let snap = onyx_chunklet::ops::PoolSnapshot::from_metrics(&m);
                                let json =
                                    serde_json::to_string(&snap).unwrap_or_else(|_| "{}".into());
                                let _ = stream.write_all(json.as_bytes());
                                let _ = stream.write_all(b"\nok\n");
                            }
                            Err(e) => {
                                let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                            }
                        },
                        None => {
                            let _ = stream.write_all(b"error: chunklet backend not enabled\n");
                        }
                    }
                    let _ = stream.flush();
                }
                // rebuild/scrub hold the LD write lock for the whole op → spawn a
                // background worker and return a job id immediately; poll via
                // `chunklet-job`. Never block the handler thread on them.
                "chunklet-rebuild" | "chunklet-scrub" => {
                    require_engine!(engine, stream);
                    if parts.len() < 2 {
                        let _ = stream
                            .write_all(format!("error: usage: {} <ld_id>\n", parts[0]).as_bytes());
                        let _ = stream.flush();
                        continue;
                    }
                    let ld = parts[1];
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    match eng.chunklet_pool() {
                        Some(pool) => {
                            let res = if parts[0] == "chunklet-rebuild" {
                                crate::chunklet_ops::start_rebuild(&pool, ld)
                            } else {
                                crate::chunklet_ops::start_scrub(&pool, ld)
                            };
                            match res {
                                Ok(job_id) => {
                                    let _ = stream.write_all(format!("ok {}\n", job_id).as_bytes());
                                }
                                Err(e) => {
                                    let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                                }
                            }
                        }
                        None => {
                            let _ = stream.write_all(b"error: chunklet backend not enabled\n");
                        }
                    }
                    let _ = stream.flush();
                }
                "chunklet-recovery-priority" => {
                    require_engine!(engine, stream);
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let set = parts.get(1).map(|p| p.parse::<RecoveryPriority>()).transpose();
                    let reply = match (opt.as_ref().unwrap().chunklet_pool(), set) {
                        (None, _) => "error: chunklet backend not enabled\n".to_string(),
                        (_, Err(e)) => format!("error: {e}\n"),
                        (Some(pool), Ok(set)) => {
                            if let Some(priority) = set {
                                pool.set_recovery_priority(priority);
                                tracing::info!(%priority, "chunklet recovery priority set");
                            }
                            format!("{}\nok\n", pool.recovery_priority())
                        }
                    };
                    let _ = stream.write_all(reply.as_bytes());
                    let _ = stream.flush();
                }
                "chunklet-write-intents" => {
                    require_engine!(engine, stream);
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let set = match parts.get(1).copied() {
                        None => Ok(None),
                        Some("on" | "true" | "1") => Ok(Some(true)),
                        Some("off" | "false" | "0") => Ok(Some(false)),
                        Some(_) => Err("error: usage: chunklet-write-intents [on|off]\n"),
                    };
                    let reply = match (opt.as_ref().unwrap().chunklet_pool(), set) {
                        (None, _) => "error: chunklet backend not enabled\n".to_string(),
                        (_, Err(usage)) => usage.to_string(),
                        (Some(pool), Ok(set)) => {
                            if let Some(on) = set {
                                pool.set_write_intents(on);
                                tracing::info!(on, "chunklet write intents switched");
                            }
                            let state = if pool.write_intents_enabled() { "on" } else { "off" };
                            format!("{state}\nok\n")
                        }
                    };
                    let _ = stream.write_all(reply.as_bytes());
                    let _ = stream.flush();
                }
                // extend holds only the LD read lock (additive rows) → fast,
                // runs inline; returns the new LD capacity in bytes.
                "chunklet-extend" => {
                    require_engine!(engine, stream);
                    if parts.len() < 3 {
                        let _ = stream.write_all(
                            b"error: usage: chunklet-extend <lv3|meta> <additional_rows>\n",
                        );
                        let _ = stream.flush();
                        continue;
                    }
                    let role = parts[1];
                    let rows: u16 = match parts[2].parse() {
                        Ok(r) => r,
                        Err(_) => {
                            let _ = stream.write_all(b"error: invalid additional_rows\n");
                            let _ = stream.flush();
                            continue;
                        }
                    };
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    match eng.chunklet_extend(role, rows) {
                        Ok(new_cap) => {
                            let _ = stream.write_all(format!("ok {}\n", new_cap).as_bytes());
                        }
                        Err(e) => {
                            let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                        }
                    }
                    let _ = stream.flush();
                }
                "chunklet-job" => {
                    // Job state lives in a process-global registry, so this is
                    // serviceable without loading the engine. No arg = list all.
                    if parts.len() < 2 {
                        let jobs = crate::chunklet_ops::all_jobs();
                        let json = serde_json::to_string(&jobs).unwrap_or_else(|_| "[]".into());
                        let _ = stream.write_all(json.as_bytes());
                        let _ = stream.write_all(b"\nok\n");
                    } else {
                        match parts[1].parse::<u64>() {
                            Ok(id) => match crate::chunklet_ops::job_view(id) {
                                Some(v) => {
                                    let json =
                                        serde_json::to_string(&v).unwrap_or_else(|_| "{}".into());
                                    let _ = stream.write_all(json.as_bytes());
                                    let _ = stream.write_all(b"\nok\n");
                                }
                                None => {
                                    let _ = stream.write_all(b"error: no such job\n");
                                }
                            },
                            Err(_) => {
                                let _ = stream.write_all(b"error: invalid job id\n");
                            }
                        }
                    }
                    let _ = stream.flush();
                }

                // Pool-wide / PD-lifecycle background ops. All hold chunklet
                // locks for a while (rebalance/fsck take manifest_lock per
                // step; reintegrate/drain run rebuild_ld) → spawn a job and
                // return its id immediately, poll via `chunklet-job`.
                "chunklet-fsck"
                | "chunklet-rebalance"
                | "chunklet-reintegrate"
                | "chunklet-add-disk"
                | "chunklet-drain" => {
                    require_engine!(engine, stream);
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    match eng.chunklet_pool() {
                        Some(pool) => {
                            let res: Result<u64, _> = match parts[0] {
                                "chunklet-fsck" => crate::chunklet_ops::start_fsck(&pool),
                                "chunklet-rebalance" => {
                                    // optional: <target_skew_pct> <max_moves>
                                    let target = parts
                                        .get(1)
                                        .and_then(|s| s.parse::<f64>().ok())
                                        .unwrap_or(5.0);
                                    let max_moves = parts
                                        .get(2)
                                        .and_then(|s| s.parse::<usize>().ok())
                                        .unwrap_or(usize::MAX);
                                    crate::chunklet_ops::start_rebalance(&pool, target, max_moves)
                                }
                                "chunklet-reintegrate" => {
                                    if parts.len() < 2 {
                                        let _ = stream.write_all(
                                            b"error: usage: chunklet-reintegrate <device_path>\n",
                                        );
                                        let _ = stream.flush();
                                        continue;
                                    }
                                    crate::chunklet_ops::start_reintegrate(&pool, parts[1])
                                }
                                "chunklet-add-disk" => {
                                    let Some(device) = parts.get(1) else {
                                        let _ = stream.write_all(
                                            b"error: usage: chunklet-add-disk <device_path> [force]\n",
                                        );
                                        let _ = stream.flush();
                                        continue;
                                    };
                                    let force = parts.get(2) == Some(&"force");
                                    crate::chunklet_ops::start_add_disk(&pool, device, force)
                                }
                                _ /* chunklet-drain */ => {
                                    if parts.len() < 2 {
                                        let _ = stream
                                            .write_all(b"error: usage: chunklet-drain <pd_id>\n");
                                        let _ = stream.flush();
                                        continue;
                                    }
                                    crate::chunklet_ops::start_drain(&pool, parts[1])
                                }
                            };
                            match res {
                                Ok(job_id) => {
                                    let _ = stream.write_all(format!("ok {}\n", job_id).as_bytes());
                                }
                                Err(e) => {
                                    let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                                }
                            }
                        }
                        None => {
                            let _ = stream.write_all(b"error: chunklet backend not enabled\n");
                        }
                    }
                    let _ = stream.flush();
                }
                // Fast PD bookkeeping ops (single manifest commit each) → inline.
                "chunklet-retire-failed" | "chunklet-clear-failed" | "chunklet-undrain" => {
                    require_engine!(engine, stream);
                    if parts.len() < 2 {
                        let _ = stream
                            .write_all(format!("error: usage: {} <pd_id>\n", parts[0]).as_bytes());
                        let _ = stream.flush();
                        continue;
                    }
                    let guard = engine.load();
                    let opt: &Option<OnyxEngine> = &guard;
                    let eng = opt.as_ref().unwrap();
                    match eng.chunklet_pool() {
                        Some(pool) => {
                            let res = onyx_chunklet::ops::parse_pd_id(parts[1]).and_then(|pd_id| {
                                match parts[0] {
                                    "chunklet-retire-failed" => pool.retire_failed_pd(pd_id),
                                    "chunklet-undrain" => pool.undrain_pd(pd_id),
                                    _ => pool.clear_pd_failed(pd_id),
                                }
                            });
                            match res {
                                Ok(()) => {
                                    let _ = stream.write_all(b"ok\n");
                                }
                                Err(e) => {
                                    let _ = stream.write_all(format!("error: {}\n", e).as_bytes());
                                }
                            }
                        }
                        None => {
                            let _ = stream.write_all(b"error: chunklet backend not enabled\n");
                        }
                    }
                    let _ = stream.flush();
                }

                _ => {
                    let _ = stream.write_all(b"error: unknown command\n");
                    let _ = stream.flush();
                }
            }
        }
    }
}

// ── IPC client helpers ──────────────────────────────────────────────────

/// Send a command to a running service via its Unix socket.
fn send_ipc_command(socket_path: &Path, command: &str) -> OnyxResult<Vec<String>> {
    send_ipc_command_timeout(socket_path, command, Some(std::time::Duration::from_secs(30)))
}

/// The same for commands whose answer takes as long as the volume is large.
fn send_long_ipc_command(socket_path: &Path, command: &str) -> OnyxResult<Vec<String>> {
    send_ipc_command_timeout(socket_path, command, None)
}

fn send_ipc_command_timeout(
    socket_path: &Path,
    command: &str,
    timeout: Option<std::time::Duration>,
) -> OnyxResult<Vec<String>> {
    let mut stream = UnixStream::connect(socket_path).map_err(|e| {
        OnyxError::Config(format!(
            "cannot connect to {:?} — is the engine running? ({})",
            socket_path, e
        ))
    })?;

    stream
        .set_read_timeout(timeout)
        .map_err(OnyxError::Io)?;
    stream
        .write_all(format!("{}\n", command).as_bytes())
        .map_err(OnyxError::Io)?;
    stream.flush().map_err(OnyxError::Io)?;

    let reader = BufReader::new(stream);
    let mut lines = Vec::new();
    for line in reader.lines() {
        let line = line.map_err(OnyxError::Io)?;
        let trimmed = line.trim().to_string();
        if trimmed.starts_with("error:") {
            return Err(OnyxError::Config(
                trimmed["error:".len()..].trim().to_string(),
            ));
        }
        if trimmed == "ok" || trimmed.starts_with("ok ") {
            lines.push(trimmed);
            break;
        }
        lines.push(trimmed);
    }
    Ok(lines)
}

pub fn send_stop_command(socket_path: &Path) -> OnyxResult<()> {
    send_ipc_command(socket_path, "shutdown")?;
    Ok(())
}

/// Where the service records how its last shutdown went. The `stop` CLI is a
/// separate process and the control socket is gone by the time the drain
/// finishes, so this file is the only channel that can carry the verdict.
pub fn shutdown_outcome_path(socket_path: &Path) -> PathBuf {
    let mut name = socket_path.file_name().unwrap_or_default().to_os_string();
    name.push(".last-shutdown");
    socket_path.with_file_name(name)
}

/// Verdict of the most recent shutdown, as recorded by the service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShutdownOutcome {
    /// Ring drained, superblock marked clean.
    Clean,
    /// The shutdown did not complete; the string is the service's reason.
    Incomplete(String),
}

fn write_shutdown_outcome(socket_path: &Path, err: Option<&OnyxError>) {
    let body = match err {
        None => "clean\n".to_string(),
        Some(err) => format!("incomplete {err}\n"),
    };
    let path = shutdown_outcome_path(socket_path);
    if let Err(e) = std::fs::write(&path, body) {
        tracing::warn!(path = ?path, error = %e, "could not record the shutdown outcome");
    }
}

/// Read the recorded verdict. `None` = no record (killed, crashed, or a build
/// that predates the record), which the caller must NOT treat as clean.
pub fn read_shutdown_outcome(socket_path: &Path) -> Option<ShutdownOutcome> {
    let body = std::fs::read_to_string(shutdown_outcome_path(socket_path)).ok()?;
    let trimmed = body.trim();
    if trimmed == "clean" {
        return Some(ShutdownOutcome::Clean);
    }
    let reason = trimmed
        .strip_prefix("incomplete")
        .map(|rest| rest.trim().to_string())?;
    Some(ShutdownOutcome::Incomplete(reason))
}

/// Block until the service stops accepting control connections, i.e. until the
/// engine has actually finished shutting down.
///
/// Liveness is probed with `connect`, not `Path::exists`: a graceful shutdown
/// deliberately leaves the socket file in place (see the note in
/// [`ServiceController::run`]), so file presence says nothing. `on_progress` is
/// invoked roughly every 5 s with the elapsed wait so callers can show that a
/// multi-minute drain is progressing. Returns `false` iff `timeout` elapsed with
/// the service still up.
pub fn wait_for_service_exit(
    socket_path: &Path,
    timeout: Option<std::time::Duration>,
    mut on_progress: impl FnMut(std::time::Duration),
) -> bool {
    let started = std::time::Instant::now();
    let mut last_progress = started;
    loop {
        if UnixStream::connect(socket_path).is_err() {
            return true;
        }
        let elapsed = started.elapsed();
        if let Some(cap) = timeout {
            if elapsed >= cap {
                return false;
            }
        }
        if last_progress.elapsed() >= std::time::Duration::from_secs(5) {
            last_progress = std::time::Instant::now();
            on_progress(elapsed);
        }
        thread::sleep(std::time::Duration::from_millis(200));
    }
}

pub fn send_reload_command(socket_path: &Path) -> OnyxResult<()> {
    send_ipc_command(socket_path, "reload")?;
    Ok(())
}

pub fn send_create_volume(
    socket_path: &Path,
    name: &str,
    size: u64,
    compression: &str,
) -> OnyxResult<()> {
    let cmd = format!("create-volume {} {} {}", name, size, compression);
    send_ipc_command(socket_path, &cmd)?;
    Ok(())
}

pub fn send_delete_volume(socket_path: &Path, name: &str) -> OnyxResult<u64> {
    let lines = send_long_ipc_command(socket_path, &format!("delete-volume {}", name))?;
    if let Some(line) = lines.first() {
        if let Some(freed_str) = line.strip_prefix("ok ") {
            return freed_str
                .parse()
                .map_err(|_| OnyxError::Config(format!("invalid freed count: {}", freed_str)));
        }
    }
    Ok(0)
}

pub fn send_list_volumes(socket_path: &Path) -> OnyxResult<Vec<String>> {
    let lines = send_ipc_command(socket_path, "list-volumes")?;
    Ok(lines.into_iter().filter(|l| l != "ok").collect())
}

pub fn send_status_command(socket_path: &Path) -> OnyxResult<Vec<String>> {
    let lines = send_ipc_command(socket_path, "status")?;
    Ok(lines.into_iter().filter(|l| l != "ok").collect())
}

/// Send a chunklet online-ops command (`chunklet-status-json` / `chunklet-scrub
/// <ld>` / `chunklet-rebuild <ld>` / `chunklet-job [id]`) and return the reply
/// payload lines with the bare `ok` terminator stripped (an `ok <id>` line is
/// kept so the caller can read a job id).
pub fn send_chunklet_command(socket_path: &Path, command: &str) -> OnyxResult<Vec<String>> {
    let lines = send_ipc_command(socket_path, command)?;
    Ok(lines.into_iter().filter(|l| l != "ok").collect())
}

/// `uring-spin` argument -> chunklet IO class mask: `on` / `off`, or a comma
/// list of class labels as `status` prints them (`foreground,drain_data`).
#[cfg(target_os = "linux")]
fn parse_spin_classes(arg: &str) -> Option<u8> {
    use crate::chunklet_pool::uring_submit;
    match arg {
        "on" | "true" | "1" | "all" => return Some(uring_submit::SPIN_ALL_CLASSES),
        "off" | "false" | "0" | "none" => return Some(0),
        _ => {}
    }
    let mut mask = 0u8;
    for name in arg.split(',') {
        let class = onyx_chunklet::io::IoClass::ALL
            .iter()
            .find(|c| crate::metrics::chunklet_io_class_label(**c) == name)?;
        mask |= 1u8 << (*class as u8);
    }
    Some(mask)
}

#[cfg(target_os = "linux")]
fn spin_class_names(mask: u8) -> String {
    let names: Vec<&str> = onyx_chunklet::io::IoClass::ALL
        .iter()
        .filter(|c| mask & (1u8 << (**c as u8)) != 0)
        .map(|c| crate::metrics::chunklet_io_class_label(*c))
        .collect();
    if names.is_empty() {
        "none".to_string()
    } else {
        names.join(",")
    }
}

/// Parse the `ok <value>` terminator from an IPC reply.
fn ok_suffix(lines: &[String]) -> Option<&str> {
    lines.iter().find_map(|l| l.strip_prefix("ok "))
}

pub fn send_snapshot_create(socket_path: &Path, volume: &str, name: &str) -> OnyxResult<u64> {
    let lines = send_long_ipc_command(socket_path, &format!("snapshot-create {} {}", volume, name))?;
    ok_suffix(&lines)
        .and_then(|s| s.trim().parse().ok())
        .ok_or_else(|| OnyxError::Config("snapshot-create: missing snapshot id in reply".into()))
}

pub fn send_snapshot_delete(socket_path: &Path, volume: &str, name: &str) -> OnyxResult<u64> {
    let lines = send_long_ipc_command(socket_path, &format!("snapshot-delete {} {}", volume, name))?;
    Ok(ok_suffix(&lines)
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0))
}

pub fn send_snapshot_list(socket_path: &Path, volume: Option<&str>) -> OnyxResult<Vec<String>> {
    let cmd = match volume {
        Some(v) => format!("snapshot-list {}", v),
        None => "snapshot-list".to_string(),
    };
    let lines = send_ipc_command(socket_path, &cmd)?;
    Ok(lines.into_iter().filter(|l| l != "ok").collect())
}

pub fn send_snapshot_clone(
    socket_path: &Path,
    volume: &str,
    name: &str,
    to: &str,
) -> OnyxResult<String> {
    let lines = send_long_ipc_command(
        socket_path,
        &format!("snapshot-clone {} {} {}", volume, name, to),
    )?;
    ok_suffix(&lines)
        .map(|s| s.trim().to_string())
        .ok_or_else(|| OnyxError::Config("snapshot-clone: missing new volume in reply".into()))
}

pub fn send_snapshot_restore(socket_path: &Path, volume: &str, name: &str) -> OnyxResult<()> {
    send_long_ipc_command(
        socket_path,
        &format!("snapshot-restore {} {}", volume, name),
    )?;
    Ok(())
}

/// Returns the `volume-usage` JSON payload line from a running engine.
pub fn send_volume_usage(socket_path: &Path, volume: &str) -> OnyxResult<String> {
    let lines = send_long_ipc_command(socket_path, &format!("volume-usage {}", volume))?;
    lines
        .into_iter()
        .find(|l| l != "ok" && l.starts_with('{'))
        .ok_or_else(|| OnyxError::Config("volume-usage: empty reply".into()))
}

pub fn send_mode_command(socket_path: &Path) -> OnyxResult<String> {
    let lines = send_ipc_command(socket_path, "mode")?;
    Ok(lines.into_iter().find(|l| l != "ok").unwrap_or_default())
}

/// Parse the arguments of the `cores` IPC command:
/// `<lv2> <lv3> <reserve> [<wait_class_cores> [<wait_class_groups>]]`.
///
/// Pulled out of the handler as a pure function so the one path an A/B arm
/// cannot self-prove — a typo here answers `usage:` and the arm aborts before
/// it measures anything, which is safe but costs a box run — is covered by a
/// unit test instead.
///
/// `None` for `wait` means "not asked about": the fence is inherited from the
/// config rather than disarmed, so the pre-fence 3-argument form cannot
/// silently remove a configured fence.
#[allow(clippy::type_complexity)]
fn parse_cores_args<'a>(
    args: &[&'a str],
) -> Option<(usize, usize, usize, Option<usize>, Option<&'a str>)> {
    if !(3..=5).contains(&args.len()) {
        return None;
    }
    let lv2 = args[0].parse::<usize>().ok()?;
    let lv3 = args[1].parse::<usize>().ok()?;
    let reserve = args[2].parse::<usize>().ok()?;
    let wait = match args.get(3) {
        Some(a) => Some(a.parse::<usize>().ok()?),
        None => None,
    };
    Some((lv2, lv3, reserve, wait, args.get(4).copied()))
}

#[cfg(test)]
mod cores_command_tests {
    use super::*;

    #[test]
    fn the_pre_fence_three_argument_form_leaves_the_fence_alone() {
        assert_eq!(
            parse_cores_args(&["0", "0", "2"]),
            Some((0, 0, 2, None, None)),
            "3 args must parse with wait = None (inherit), not Some(0) (disarm)"
        );
    }

    #[test]
    fn the_fence_and_its_group_list_are_optional_in_that_order() {
        assert_eq!(
            parse_cores_args(&["0", "0", "2", "4"]),
            Some((0, 0, 2, Some(4), None))
        );
        assert_eq!(
            parse_cores_args(&["5", "2", "0", "3", "metadb-apply,metaio"]),
            Some((5, 2, 0, Some(3), Some("metadb-apply,metaio")))
        );
    }

    #[test]
    fn a_malformed_request_is_rejected_rather_than_partly_applied() {
        for args in [
            vec!["0"],
            vec!["0", "0"],
            vec!["0", "0", "2", "4", "all", "extra"],
            vec!["0", "0", "two"],
            vec!["0", "0", "2", "four"],
            vec!["0", "0", "2", "-1"],
        ] {
            assert_eq!(parse_cores_args(&args), None, "{args:?} must not parse");
        }
    }
}

#[cfg(test)]
mod shutdown_outcome_tests {
    use super::*;

    #[test]
    fn outcome_file_sits_next_to_the_socket() {
        let path = shutdown_outcome_path(Path::new("/run/onyx/onyx.sock"));
        assert_eq!(path, Path::new("/run/onyx/onyx.sock.last-shutdown"));
    }

    #[test]
    fn clean_and_incomplete_verdicts_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("onyx.sock");

        // No record yet: absence must never read as clean.
        assert_eq!(read_shutdown_outcome(&sock), None);

        write_shutdown_outcome(&sock, None);
        assert_eq!(read_shutdown_outcome(&sock), Some(ShutdownOutcome::Clean));

        let err = OnyxError::ShutdownIncomplete("pending 632549 of 711230".into());
        write_shutdown_outcome(&sock, Some(&err));
        match read_shutdown_outcome(&sock) {
            Some(ShutdownOutcome::Incomplete(reason)) => {
                assert!(reason.contains("632549"), "lost the reason: {reason}");
            }
            other => panic!("expected an incomplete verdict, got {other:?}"),
        }
    }
}

#[cfg(test)]
mod socket_listener_tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn ask(path: &Path, cmd: &str) -> String {
        let mut stream = UnixStream::connect(path).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        writeln!(stream, "{cmd}").unwrap();
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).unwrap();
        line
    }

    /// `stop` learns the drain finished only when this socket refuses a
    /// connection, so the listener must keep serving after the shutdown flag
    /// rises (refusing anything that would change the engine), and must exit
    /// on its own flag even when its path no longer leads to it.
    #[test]
    fn listener_serves_through_shutdown_and_stops_without_its_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("onyx.sock");
        let listener = UnixListener::bind(&path).unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let shutdown = Arc::new(AtomicBool::new(false));
        let handle = {
            let (stop, shutdown, path) = (stop.clone(), shutdown.clone(), path.clone());
            thread::spawn(move || {
                let engine: Arc<ArcSwap<Option<OnyxEngine>>> =
                    Arc::new(ArcSwap::from_pointee(None));
                ServiceController::socket_loop(
                    &listener,
                    &stop,
                    &shutdown,
                    &Arc::new(Mutex::new(Vec::new())),
                    &path,
                    &engine,
                    &Arc::new(AtomicBool::new(false)),
                );
            })
        };
        assert_eq!(ask(&path, "ping"), "pong\n");

        shutdown.store(true, Ordering::SeqCst);
        for _ in 0..3 {
            assert_eq!(ask(&path, "ping"), "pong\n", "listener died with the shutdown flag");
        }
        assert!(ask(&path, "status").starts_with("mode: bare"));
        assert_eq!(ask(&path, "reload"), "error: engine is shutting down\n");

        std::fs::remove_file(&path).unwrap();
        let started = Instant::now();
        stop.store(true, Ordering::Release);
        while !handle.is_finished() {
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "listener did not stop with its socket path unlinked"
            );
            thread::sleep(Duration::from_millis(20));
        }
        handle.join().unwrap();
    }

    /// The `stop` CLI's sequence against a whole (bare) service: the wait
    /// returns only once the service is down, and the verdict is already there.
    #[test]
    fn stop_returns_after_the_service_recorded_its_verdict() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("onyx.sock");
        let mut config = OnyxConfig::default();
        config.service.socket_path = path.clone();
        let service = Arc::new(ServiceController::new(config, PathBuf::new()).unwrap());
        let run = {
            let service = service.clone();
            thread::spawn(move || service.run(&[]))
        };
        let started = Instant::now();
        while UnixStream::connect(&path).is_err() {
            assert!(started.elapsed() < Duration::from_secs(10), "service never listened");
            thread::sleep(Duration::from_millis(20));
        }

        send_stop_command(&path).unwrap();
        assert!(wait_for_service_exit(
            &path,
            Some(Duration::from_secs(10)),
            |_| {}
        ));
        assert_eq!(read_shutdown_outcome(&path), Some(ShutdownOutcome::Clean));
        run.join().unwrap().unwrap();
    }
}
