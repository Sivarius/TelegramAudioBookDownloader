//! Windows desktop mode: single-instance guard and tray icon (plan task T10.1).
//!
//! The Windows desktop build (`--features embedded-pg`) starts `tgab serve` in
//! *desktop mode*: the web UI binds loopback only, a tray icon offers
//! **Open UI** / **Quit**, and a named mutex (`tgab-serve`) guarantees a single
//! running instance. On other builds or with `TGAB_DESKTOP=0`, `serve` keeps the
//! plain server behaviour (setting `TGAB_DESKTOP=1` forces desktop mode on a
//! Windows build for development).
//!
//! The impure parts (Win32 mutex via `single-instance`, tray icon + winit
//! event loop on a dedicated thread) live behind `cfg(windows)`; the decision
//! helpers, menu labels, generated icon pixels and port resolution are portable
//! and unit-tested in `tests/desktop.rs`.

#[cfg(windows)]
use std::time::Duration;

/// Name of the Windows named mutex guarding against a second desktop instance.
pub const INSTANCE_MUTEX_NAME: &str = "tgab-serve";
/// Environment variable forcing (`1`) or disabling (`0`) desktop mode.
pub const DESKTOP_ENV: &str = "TGAB_DESKTOP";
/// Environment variable holding the default web UI port (legacy `APP_PORT`).
pub const APP_PORT_ENV: &str = "APP_PORT";
/// Port used when neither `--port` nor `APP_PORT` is set.
pub const DEFAULT_PORT: u16 = 8080;
/// Tray icon tooltip.
pub const TRAY_TOOLTIP: &str = "TGAB — Telegram Audiobook Downloader";
/// Tray context-menu entry that opens the web UI in the browser.
pub const MENU_OPEN_UI: &str = "Open UI";
/// Tray context-menu entry that shuts the app down gracefully.
pub const MENU_QUIT: &str = "Quit";
/// Tray icon edge length in pixels.
pub const TRAY_ICON_SIZE: u32 = 32;
/// How long [`spawn_tray`] waits for the tray thread to install the icon.
#[cfg(windows)]
const TRAY_START_TIMEOUT: Duration = Duration::from_secs(10);

/// Pure desktop-mode decision.
///
/// Windows desktop builds (with the `embedded-pg` feature) run in desktop mode
/// unless `TGAB_DESKTOP=0`/`false`. Any Windows build can force desktop mode
/// with `TGAB_DESKTOP=1`/`true` (e.g. an external-PostgreSQL build). Other
/// platforms never use desktop mode.
pub fn evaluate_desktop_mode(
    env: &dyn Fn(&str) -> Option<String>,
    platform_windows: bool,
    build_has_embedded_pg: bool,
) -> bool {
    if !platform_windows {
        return false;
    }
    let value = env(DESKTOP_ENV);
    match value.as_deref().map(str::trim) {
        Some(v)
            if v.eq_ignore_ascii_case("0")
                || v.eq_ignore_ascii_case("false")
                || v.eq_ignore_ascii_case("off")
                || v.eq_ignore_ascii_case("no") =>
        {
            false
        }
        Some(v)
            if v.eq_ignore_ascii_case("1")
                || v.eq_ignore_ascii_case("true")
                || v.eq_ignore_ascii_case("on")
                || v.eq_ignore_ascii_case("yes") =>
        {
            true
        }
        _ => build_has_embedded_pg,
    }
}

/// Desktop mode for the current build and process environment.
pub fn desktop_mode(env: &dyn Fn(&str) -> Option<String>) -> bool {
    evaluate_desktop_mode(env, cfg!(windows), cfg!(feature = "embedded-pg"))
}

/// Port for the second-launch browser hint: `--port`, then `APP_PORT`, then
/// [`DEFAULT_PORT`].
pub fn desktop_port(port: Option<u16>, env: &dyn Fn(&str) -> Option<String>) -> u16 {
    port.or_else(|| env(APP_PORT_ENV).and_then(|value| value.trim().parse::<u16>().ok()))
        .unwrap_or(DEFAULT_PORT)
}

/// Tray context-menu labels in display order.
pub fn menu_labels() -> [&'static str; 2] {
    [MENU_OPEN_UI, MENU_QUIT]
}

/// Generates the tray icon as RGBA pixels (`size` × `size`).
///
/// A rounded accent-blue tile with a white download arrow, drawn
/// procedurally so no binary asset is needed.
pub fn tray_icon_rgba(size: u32) -> Vec<u8> {
    const ACCENT: [u8; 4] = [0x6E, 0x8B, 0xFF, 0xFF];
    const ACCENT_DARK: [u8; 4] = [0x4F, 0x68, 0xD8, 0xFF];
    const GLYPH: [u8; 4] = [0xFF, 0xFF, 0xFF, 0xFF];
    const CLEAR: [u8; 4] = [0, 0, 0, 0];

    let n = size as usize;
    let mut pixels = vec![0u8; n * n * 4];
    if size == 0 {
        return pixels;
    }
    let s = size as f32;
    let radius = s * 0.22;
    let margin = s * 0.06;

    // Glyph geometry in normalised [0,1] coordinates.
    let shaft_left = 0.43;
    let shaft_right = 0.57;
    let shaft_top = 0.22;
    let shaft_bottom = 0.50;
    let head_left = 0.27;
    let head_right = 0.73;
    let head_top = 0.48;
    let head_tip_y = 0.80;

    for y in 0..n {
        for x in 0..n {
            let fx = (x as f32 + 0.5) / s;
            let fy = (y as f32 + 0.5) / s;
            // Rounded-rectangle signed distance in pixel space.
            let left = margin;
            let right = s - margin;
            let top = margin;
            let bottom = s - margin;
            let cx = x as f32 + 0.5;
            let cy = y as f32 + 0.5;
            let half_w = (right - left) / 2.0 - radius;
            let half_h = (bottom - top) / 2.0 - radius;
            let center_x = (left + right) / 2.0;
            let center_y = (top + bottom) / 2.0;
            let dx = (cx - center_x).abs() - half_w;
            let dy = (cy - center_y).abs() - half_h;
            let dist = dx.max(0.0).hypot(dy.max(0.0)) + dx.min(0.0).max(dy.min(0.0));
            let inside = dist <= radius;

            let color = if !inside {
                CLEAR
            } else {
                // Subtle vertical shade for depth.
                let shaded = if fy > 0.72 { ACCENT_DARK } else { ACCENT };
                let in_shaft =
                    fx >= shaft_left && fx <= shaft_right && fy >= shaft_top && fy <= shaft_bottom;
                let in_head = fy >= head_top && fy <= head_tip_y && {
                    let t = (fy - head_top) / (head_tip_y - head_top);
                    let half_span = (head_right - head_left) / 2.0 * (1.0 - t);
                    let mid = (head_left + head_right) / 2.0;
                    (fx - mid).abs() <= half_span
                };
                if in_shaft || in_head { GLYPH } else { shaded }
            };

            let idx = (y * n + x) * 4;
            pixels[idx..idx + 4].copy_from_slice(&color);
        }
    }
    pixels
}

// ---------------------------------------------------------------------
// Windows implementation
// ---------------------------------------------------------------------

#[cfg(windows)]
mod imp {
    use std::sync::Arc;
    use std::sync::mpsc::{SyncSender, sync_channel};
    use std::thread::{self, JoinHandle};

    use anyhow::{Context, Result, anyhow};
    use tokio_util::sync::CancellationToken;
    use tracing::{info, warn};
    use tray_icon::menu::{Menu, MenuEvent, MenuItem};
    use tray_icon::{Icon, TrayIcon, TrayIconBuilder};
    use winit::application::ApplicationHandler;
    use winit::event::WindowEvent;
    use winit::event_loop::{ActiveEventLoop, ControlFlow, EventLoop, EventLoopProxy};
    use winit::platform::windows::EventLoopBuilderExtWindows;
    use winit::window::WindowId;

    use super::{
        MENU_OPEN_UI, MENU_QUIT, TRAY_ICON_SIZE, TRAY_START_TIMEOUT, TRAY_TOOLTIP, tray_icon_rgba,
    };

    /// Held for the lifetime of the desktop process; dropping it releases the
    /// named mutex so the next launch can start.
    pub struct SingleInstanceGuard {
        _inner: single_instance::SingleInstance,
    }

    /// Acquires the named mutex `name`. Returns `Ok(None)` when another process
    /// already holds it (single-instance signal).
    pub fn acquire_instance(name: &str) -> Result<Option<SingleInstanceGuard>> {
        let inner = single_instance::SingleInstance::new(name)
            .map_err(|err| anyhow!("failed to create named mutex {name:?}: {err}"))?;
        if inner.is_single() {
            Ok(Some(SingleInstanceGuard { _inner: inner }))
        } else {
            Ok(None)
        }
    }

    /// Events delivered to the winit loop on the tray thread.
    enum UserEvent {
        OpenUi,
        Quit,
        Close,
    }

    type StartupSender = SyncSender<Result<EventLoopProxy<UserEvent>, String>>;

    struct TrayApp {
        url: String,
        shutdown: CancellationToken,
        proxy: EventLoopProxy<UserEvent>,
        tray: Option<TrayIcon>,
        menu: Option<Menu>,
        open_item: Option<MenuItem>,
        quit_item: Option<MenuItem>,
        ready: Option<StartupSender>,
    }

    impl TrayApp {
        fn report_ready(&mut self, result: Result<EventLoopProxy<UserEvent>, String>) {
            if let Some(tx) = self.ready.take() {
                let _ = tx.send(result);
            }
        }

        fn install_tray(&mut self) -> Result<(), String> {
            let menu = Menu::new();
            let open_item = MenuItem::new(MENU_OPEN_UI, true, None);
            let quit_item = MenuItem::new(MENU_QUIT, true, None);
            menu.append(&open_item).map_err(|e| e.to_string())?;
            menu.append(&quit_item).map_err(|e| e.to_string())?;

            let icon = Icon::from_rgba(
                tray_icon_rgba(TRAY_ICON_SIZE),
                TRAY_ICON_SIZE,
                TRAY_ICON_SIZE,
            )
            .map_err(|e| format!("failed to build tray icon: {e}"))?;

            let tray = TrayIconBuilder::new()
                .with_menu(Box::new(menu.clone()))
                .with_tooltip(TRAY_TOOLTIP)
                .with_icon(icon)
                .build()
                .map_err(|e| format!("failed to install tray icon: {e}"))?;

            let open_id = open_item.id().clone();
            let quit_id = quit_item.id().clone();
            let proxy = self.proxy.clone();
            MenuEvent::set_event_handler(Some(Arc::new(move |event: MenuEvent| {
                let command = if event.id == open_id {
                    Some(UserEvent::OpenUi)
                } else if event.id == quit_id {
                    Some(UserEvent::Quit)
                } else {
                    None
                };
                if let Some(command) = command {
                    let _ = proxy.send_event(command);
                }
            })));

            self.tray = Some(tray);
            self.menu = Some(menu);
            self.open_item = Some(open_item);
            self.quit_item = Some(quit_item);
            Ok(())
        }
    }

    impl ApplicationHandler<UserEvent> for TrayApp {
        fn resumed(&mut self, event_loop: &ActiveEventLoop) {
            if self.tray.is_none() {
                match self.install_tray() {
                    Ok(()) => {
                        info!(tooltip = TRAY_TOOLTIP, "system tray icon installed");
                        let proxy = self.proxy.clone();
                        self.report_ready(Ok(proxy));
                    }
                    Err(err) => {
                        self.report_ready(Err(err));
                        event_loop.exit();
                        return;
                    }
                }
            }
            event_loop.set_control_flow(ControlFlow::Wait);
        }

        fn user_event(&mut self, event_loop: &ActiveEventLoop, event: UserEvent) {
            match event {
                UserEvent::OpenUi => {
                    if let Err(err) = crate::serve::spawn_browser(&self.url) {
                        warn!(error = %err, "failed to open the system browser from the tray");
                    }
                }
                UserEvent::Quit => {
                    info!("quit requested from the system tray");
                    self.shutdown.cancel();
                    event_loop.exit();
                }
                UserEvent::Close => {
                    event_loop.exit();
                }
            }
        }

        fn window_event(
            &mut self,
            _event_loop: &ActiveEventLoop,
            _window_id: WindowId,
            _event: WindowEvent,
        ) {
        }

        fn exiting(&mut self, _event_loop: &ActiveEventLoop) {
            // Dropping the tray icon removes it from the notification area.
            self.tray = None;
            self.menu = None;
            self.open_item = None;
            self.quit_item = None;
        }
    }

    /// Handle to the tray thread; [`TrayHandle::close`] stops the event loop and
    /// joins the thread, removing the icon.
    pub struct TrayHandle {
        proxy: EventLoopProxy<UserEvent>,
        join: Option<JoinHandle<()>>,
    }

    impl TrayHandle {
        /// Stops the tray event loop, joins its thread and drops the icon.
        pub fn close(&mut self) {
            if let Some(join) = self.join.take() {
                let _ = self.proxy.send_event(UserEvent::Close);
                let _ = join.join();
            }
        }
    }

    impl Drop for TrayHandle {
        fn drop(&mut self) {
            self.close();
        }
    }

    /// Starts the tray icon on a dedicated thread running the winit message
    /// loop. The menu **Open UI** opens `url` in the browser, **Quit** cancels
    /// `shutdown` (which drives the same graceful shutdown as Ctrl-C or
    /// `POST /stop_server`).
    pub fn spawn_tray(url: String, shutdown: CancellationToken) -> Result<TrayHandle> {
        let (ready_tx, ready_rx) = sync_channel::<Result<EventLoopProxy<UserEvent>, String>>(1);
        let tray_url = url.clone();
        let join = thread::Builder::new()
            .name("tgab-tray".to_string())
            .spawn(move || {
                let event_loop = match EventLoop::<UserEvent>::with_user_event()
                    .with_any_thread(true)
                    .build()
                {
                    Ok(event_loop) => event_loop,
                    Err(err) => {
                        let _ = ready_tx.send(Err(format!("tray event loop failed: {err}")));
                        return;
                    }
                };
                let proxy = event_loop.create_proxy();
                let mut app = TrayApp {
                    url: tray_url,
                    shutdown,
                    proxy,
                    tray: None,
                    menu: None,
                    open_item: None,
                    quit_item: None,
                    ready: Some(ready_tx),
                };
                if let Err(err) = event_loop.run_app(&mut app) {
                    warn!(error = %err, "tray event loop stopped with error");
                }
            })
            .context("failed to spawn the tray thread")?;

        match ready_rx.recv_timeout(TRAY_START_TIMEOUT) {
            Ok(Ok(proxy)) => Ok(TrayHandle {
                proxy,
                join: Some(join),
            }),
            Ok(Err(err)) => {
                let _ = join.join();
                Err(anyhow!(err))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                let _ = join.join();
                Err(anyhow!("tray thread exited before installing the icon"))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                join.thread().unpark();
                Err(anyhow!("timed out waiting for the tray icon to start"))
            }
        }
    }
}

#[cfg(windows)]
pub use imp::{SingleInstanceGuard, TrayHandle, acquire_instance, spawn_tray};

#[cfg(not(windows))]
mod imp {
    use anyhow::{Result, anyhow};
    use tokio_util::sync::CancellationToken;

    /// Placeholder guard on non-Windows platforms (desktop mode is Windows-only).
    pub struct SingleInstanceGuard;

    /// Desktop mode never runs outside Windows, so every acquire succeeds.
    pub fn acquire_instance(_name: &str) -> Result<Option<SingleInstanceGuard>> {
        Ok(Some(SingleInstanceGuard))
    }

    /// Placeholder tray handle on non-Windows platforms.
    pub struct TrayHandle;

    impl TrayHandle {
        /// No-op outside Windows.
        pub fn close(&mut self) {}
    }

    /// Tray icons are only implemented for the Windows desktop app.
    pub fn spawn_tray(_url: String, _shutdown: CancellationToken) -> Result<TrayHandle> {
        Err(anyhow!(
            "the system tray is only available in the Windows desktop app"
        ))
    }
}

#[cfg(not(windows))]
pub use imp::{SingleInstanceGuard, TrayHandle, acquire_instance, spawn_tray};
