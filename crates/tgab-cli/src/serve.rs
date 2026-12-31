//! `tgab serve`: single-binary web UI backed by the axum parity router
//! (plan task T7.11).
//!
//! Startup sequence:
//!
//! 1. select the storage mode ([`resolve_pg_mode`]): an explicit `DATABASE_URL`
//!    means external PostgreSQL, otherwise a build with the `embedded-pg`
//!    feature starts/reuses the embedded local cluster under the data root
//!    (`TGAB_PG_MODE=external|embedded` forces either mode), resolve `DB_SCHEMA`,
//!    connect and load [`Settings`] with the legacy environment-over-`app_settings`
//!    precedence;
//! 2. install a `tracing` subscriber with a reloadable `EnvFilter` and wire its
//!    handle into [`DebugController`] for `POST /debug_mode`;
//! 3. build the runtime dependencies ([`AppDeps`]) — settings store, database,
//!    Telegram gateway (when credentials/session allow) and the shutdown token;
//! 4. start the background workers: the upload worker always, the download
//!    worker plus the auto-check scheduler when a Telegram gateway is available;
//! 5. bind the HTTP listener, optionally open the system browser (legacy 1.5s
//!    delay) and serve the router until Ctrl-C or `POST /stop_server` cancels
//!    the shutdown token; then stop the workers again.
//!
//! Browser opening precedence: `--no-open` disables it, `--open-browser`
//! enables it, otherwise `Settings::open_browser` (`OPEN_BROWSER`, default
//! true) wins.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use clap::Args;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use tgab_app::download::DownloadWorker;
use tgab_app::scheduler::SchedulerConfig;
use tgab_app::state::AppState;
use tgab_app::stop::StopControls;
use tgab_app::upload_worker::UploadWorker;
use tgab_config::{ProxyConfig, Settings, load_settings};
use tgab_store::preferences_repo::PreferencesRepo;
use tgab_store::settings_repo::SettingsRepo;
use tgab_store::{Db, is_valid_schema};
use tgab_telegram::gateway::TelegramGateway;
use tgab_web::checks::{ConnectionChecks, RealConnectionChecks};
use tgab_web::debug::{DebugController, FilterReloadHandle};
use tgab_web::{AppDeps, router as web_router};
use tracing_appender::non_blocking::WorkerGuard;

use crate::bootstrap::{connect_gateway, database_target};
use crate::desktop::{self, SingleInstanceGuard, TrayHandle};
use crate::embedded_pg::{EmbeddedPostgres, ensure_running};
use crate::paths::{Paths, resolve_paths, rolling_log_writer};
use crate::pg_mode::{
    DATABASE_URL_REQUIRED, EMBEDDED_PG_AVAILABLE, PgMode, embedded_data_root, resolve_pg_mode,
};

/// Legacy initial idle message (`web/runtime.py` `worker_status["message"]`).
pub const INITIAL_IDLE_MESSAGE: &str = "Ожидание запуска.";

/// Delay before opening the system browser so the listener is ready (legacy
/// `threading.Timer(1.5, ...)`).
pub const BROWSER_OPEN_DELAY: Duration = Duration::from_millis(1500);

/// Arguments of `tgab serve`.
#[derive(Debug, Clone, PartialEq, Eq, Args)]
pub struct ServeArgs {
    /// Bind host (defaults to `APP_HOST` or `127.0.0.1`)
    #[arg(long, value_name = "HOST")]
    pub host: Option<String>,
    /// Bind port (defaults to `APP_PORT` or `8080`)
    #[arg(long, value_name = "PORT")]
    pub port: Option<u16>,
    /// Open the web UI in the system browser (overrides `OPEN_BROWSER=0`)
    #[arg(long, conflicts_with = "no_open")]
    pub open_browser: bool,
    /// Do not open the web UI in the system browser
    #[arg(long)]
    pub no_open: bool,
}

/// Resolved listen address and browser preference of `tgab serve`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeBind {
    /// Host interface to bind.
    pub host: String,
    /// TCP port to bind.
    pub port: u16,
    /// Whether to open the system browser after startup.
    pub open_browser: bool,
}

/// Resolved configuration, database connection and bind options of `serve`.
pub struct LoadedServe {
    /// Resolved settings (environment over `app_settings`).
    pub settings: Settings,
    /// Connection pool bound to the configured schema.
    pub db: Db,
    /// Listen address and browser preference.
    pub bind: ServeBind,
    /// Selected PostgreSQL storage mode.
    pub mode: PgMode,
    /// Embedded PostgreSQL started (or reused) for [`PgMode::Embedded`]; it is
    /// stopped again on graceful shutdown.
    pub embedded_pg: Option<EmbeddedPostgres>,
    /// Desktop mode: the Windows tray app is active. The bind host is forced
    /// to `127.0.0.1`, the single-instance guard is held and a tray icon is
    /// installed (see [`crate::desktop`]).
    pub desktop: bool,
}

/// Which background workers [`start_workers`] managed to spawn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WorkerStartup {
    /// Download queue worker is running.
    pub download: bool,
    /// Upload queue worker is running.
    pub uploads: bool,
    /// Auto-check scheduler is running.
    pub scheduler: bool,
}

/// Fully wired application ready to be served: router, worker supervisor and
/// the token whose cancellation triggers graceful shutdown.
pub struct WiredApp {
    /// Axum router with every parity route registered.
    pub router: axum::Router,
    /// Supervisor owning the downloaded/upload workers and the scheduler.
    pub stop_controls: Arc<StopControls>,
    /// Cancelled on Ctrl-C or by `POST /stop_server`.
    pub shutdown: CancellationToken,
    /// Which workers were started at boot.
    pub workers: WorkerStartup,
}

/// Resolves bind host/port and the browser preference from CLI flags and
/// settings. `--no-open` beats `--open-browser`, which beats the setting.
pub fn resolve_bind(args: &ServeArgs, settings: &Settings) -> ServeBind {
    resolve_bind_with(args, settings, false)
}

/// Like [`resolve_bind`], but in desktop mode the host is always loopback
/// (`127.0.0.1`) regardless of `--host` or `APP_HOST`: the Windows tray app
/// never exposes the UI to the network. Port and browser preference keep the
/// normal precedence.
pub fn resolve_bind_with(args: &ServeArgs, settings: &Settings, desktop: bool) -> ServeBind {
    let flag_host = args
        .host
        .as_deref()
        .map(str::trim)
        .filter(|host| !host.is_empty());
    let setting_host = settings.app_host.trim();
    let host = if desktop {
        "127.0.0.1".to_string()
    } else {
        flag_host
            .or((!setting_host.is_empty()).then_some(setting_host))
            .unwrap_or("127.0.0.1")
            .to_string()
    };
    let port = args.port.unwrap_or(settings.app_port);
    let open_browser = if args.no_open {
        false
    } else if args.open_browser {
        true
    } else {
        settings.open_browser
    };
    ServeBind {
        host,
        port,
        open_browser,
    }
}

/// URL opened in the browser: wildcard binds are shown via loopback, IPv6
/// literals are bracketed.
pub fn browser_url(host: &str, port: u16) -> String {
    let host = match host.trim() {
        "" | "0.0.0.0" | "::" | "[::]" => "127.0.0.1",
        other => other,
    };
    if host.contains(':') && !host.starts_with('[') {
        format!("http://[{host}]:{port}")
    } else {
        format!("http://{host}:{port}")
    }
}

/// Program and arguments used to open `url` in the platform default browser.
pub fn browser_command(url: &str) -> (String, Vec<String>) {
    #[cfg(target_os = "windows")]
    {
        (
            "cmd".to_string(),
            vec![
                "/C".to_string(),
                "start".to_string(),
                String::new(),
                url.to_string(),
            ],
        )
    }
    #[cfg(target_os = "macos")]
    {
        ("open".to_string(), vec![url.to_string()])
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        ("xdg-open".to_string(), vec![url.to_string()])
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos", unix)))]
    {
        let _ = url;
        (String::new(), Vec::new())
    }
}

/// Spawns the platform browser opener detached from the server process.
pub fn spawn_browser(url: &str) -> std::io::Result<()> {
    let (program, args) = browser_command(url);
    std::process::Command::new(program)
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map(|_| ())
}

/// Schedules the browser to open after [`BROWSER_OPEN_DELAY`] when enabled.
pub fn schedule_browser(open: bool, url: &str) {
    if !open {
        return;
    }
    let url = url.to_string();
    tokio::spawn(async move {
        tokio::time::sleep(BROWSER_OPEN_DELAY).await;
        if let Err(err) = spawn_browser(&url) {
            warn!(error = %err, "failed to open the system browser");
        }
    });
}

/// Creates the application schema inside the embedded cluster.
///
/// External databases are prepared by the operator (`scripts/pg/bootstrap-shared.sql`),
/// while the embedded cluster is owned by the app, so the schema (and its
/// migrations, run by [`Db::connect`]) is created here on first use.
async fn ensure_embedded_schema(database_url: &str, schema: &str) -> Result<()> {
    use sqlx::Connection as _;

    let mut conn = sqlx::PgConnection::connect(database_url)
        .await
        .context("failed to connect to embedded PostgreSQL")?;
    let result = sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\""))
        .execute(&mut conn)
        .await
        .with_context(|| format!("failed to create schema {schema:?} in embedded PostgreSQL"));
    let _ = conn.close().await;
    result.map(|_| ())
}

/// Connects PostgreSQL and resolves the full serve configuration.
///
/// The storage mode follows [`resolve_pg_mode`]: `DATABASE_URL` selects external
/// PostgreSQL, otherwise a build with the `embedded-pg` feature starts (or
/// reuses) the local embedded cluster under the data directory and derives the
/// connection URL from it. Without either, serving fails with
/// [`DATABASE_URL_REQUIRED`]. `DB_SCHEMA` defaults to `tgab` (shared with
/// `tgab doctor`). Stored `app_settings` values are merged under the
/// environment exactly like [`crate::bootstrap::load_settings_from_env_and_db`].
pub async fn load_serve_config(
    args: &ServeArgs,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<LoadedServe> {
    let target = database_target(env);
    let mode = resolve_pg_mode(env, EMBEDDED_PG_AVAILABLE)?;
    if !is_valid_schema(&target.schema) {
        bail!("invalid schema name {:?}", target.schema);
    }
    let desktop = desktop::desktop_mode(env);

    let (url, embedded_pg) = match mode {
        PgMode::External => {
            let url = target
                .url
                .clone()
                .ok_or_else(|| anyhow!(DATABASE_URL_REQUIRED))?;
            (url, None)
        }
        PgMode::Embedded => {
            let root = embedded_data_root(env)?;
            let pg = ensure_running(&root).await.with_context(|| {
                format!("failed to start embedded PostgreSQL in {}", root.display())
            })?;
            (pg.database_url().to_string(), Some(pg))
        }
    };

    let loaded = async {
        if mode == PgMode::Embedded {
            ensure_embedded_schema(&url, &target.schema).await?;
        }
        let db = Db::connect(&url, &target.schema).await.with_context(|| {
            format!(
                "failed to connect to PostgreSQL schema {:?} ({})",
                target.schema,
                mode.as_str()
            )
        })?;
        let db_values = SettingsRepo::new(&db)
            .all()
            .await
            .context("failed to read app_settings from PostgreSQL")?;
        let settings = load_settings(env, &db_values)?;
        let bind = resolve_bind_with(args, &settings, desktop);
        Ok::<LoadedServe, anyhow::Error>(LoadedServe {
            settings,
            db,
            bind,
            mode,
            embedded_pg: None,
            desktop,
        })
    }
    .await;

    match loaded {
        Ok(mut loaded) => {
            loaded.embedded_pg = embedded_pg;
            Ok(loaded)
        }
        Err(err) => {
            if let Some(pg) = embedded_pg {
                let _ = pg.stop().await;
            }
            Err(err)
        }
    }
}

/// Spawns the background workers supervised by `stop_controls`.
///
/// The upload worker always starts (it does not need Telegram). With a gateway
/// the download worker and the auto-check scheduler start too; without one
/// (for example missing API credentials before the first QR login) the UI still
/// serves and the remaining workers are skipped.
pub fn start_workers(
    stop_controls: &StopControls,
    gateway: Option<Arc<dyn TelegramGateway>>,
    db: &Db,
    settings: &Settings,
) -> WorkerStartup {
    let state = Arc::clone(stop_controls.state());
    let mut startup = WorkerStartup::default();

    let upload_worker = Arc::new(UploadWorker::new(
        db.clone(),
        Arc::clone(&state),
        settings.clone(),
    ));
    match stop_controls.start_uploads(upload_worker) {
        Ok(()) => startup.uploads = true,
        Err(err) => warn!(error = %err, "upload worker did not start"),
    }

    if let Some(gateway) = gateway {
        let download_worker = Arc::new(DownloadWorker::new(
            Arc::clone(&gateway),
            db.clone(),
            Arc::clone(&state),
            settings.clone(),
        ));
        match stop_controls.start_download(download_worker) {
            Ok(()) => startup.download = true,
            Err(err) => warn!(error = %err, "download worker did not start"),
        }

        let config = SchedulerConfig::from_interval_secs(settings.auto_check_interval_secs);
        match stop_controls.start_scheduler(gateway, PreferencesRepo::new(db), config) {
            Ok(()) => startup.scheduler = true,
            Err(err) => warn!(error = %err, "auto-check scheduler did not start"),
        }
    }

    startup
}

/// Restores the legacy initial idle status after boot-time worker spawn.
///
/// `StopControls::start_*` mark a run as active (`running=true`, worker mode);
/// at startup the legacy app reports `running=false` with
/// [`INITIAL_IDLE_MESSAGE`] until the user presses start.
fn reset_boot_status(state: &AppState) {
    state.update(|status| {
        status.running = false;
        status.mode = "idle".to_string();
        status.message = INITIAL_IDLE_MESSAGE.to_string();
        status.configured_concurrency = 1;
        status.current_concurrency = 1;
    });
}

/// Wires [`AppDeps`], starts the workers and builds the axum router.
pub fn build_app(
    settings: Settings,
    db: Db,
    gateway: Option<Arc<dyn TelegramGateway>>,
    debug: DebugController,
) -> WiredApp {
    let shutdown = CancellationToken::new();
    let state = Arc::new(AppState::new());
    let stop_controls = Arc::new(StopControls::new(Arc::clone(&state)));

    let mut deps = AppDeps::new(Arc::clone(&state), settings.clone())
        .with_debug(debug)
        .with_settings_store(Arc::new(SettingsRepo::new(&db)))
        .with_db(db.clone())
        .with_stop_controls(Arc::clone(&stop_controls))
        .with_shutdown(shutdown.clone());
    if let Some(gateway) = gateway.clone() {
        deps = deps.with_telegram_gateway(gateway);
    }

    let workers = start_workers(&stop_controls, gateway.clone(), &db, &settings);
    reset_boot_status(&state);
    spawn_boot_status_checks(Arc::clone(&state), settings.clone(), gateway);

    WiredApp {
        router: web_router(deps),
        stop_controls,
        shutdown,
        workers,
    }
}

/// Seeds the runtime auth/proxy/SFTP/FTPS statuses shortly after boot.
///
/// The parity UI renders these statuses in the status block and in the
/// preview/start banners. The legacy app filled them only while handling an
/// authorize/start action, so right after a restart a configured proxy and
/// FTPS were reported as «не используется» until the operator pressed a
/// check button. The probes run once in the background: the Telegram session
/// via the gateway, a TCP reachability probe for the proxy and the real
/// SFTP/FTPS connection checks from [`RealConnectionChecks`].
fn spawn_boot_status_checks(
    state: Arc<AppState>,
    settings: Settings,
    gateway: Option<Arc<dyn TelegramGateway>>,
) {
    tokio::spawn(async move {
        if let Some(gateway) = gateway {
            match gateway.is_authorized().await {
                Ok(true) => state.set_auth_status(true, "Авторизация прошла успешно."),
                Ok(false) => {}
                Err(err) => warn!(error = %err, "boot auth status probe failed"),
            }
        }
        if let Some((ok, message)) = probe_proxy(&settings.proxy).await {
            state.set_proxy_status(true, ok, message);
        }
        let checks = RealConnectionChecks::new();
        if settings.sftp.is_some() {
            let (ok, message) = checks.validate_sftp(&settings).await;
            state.set_sftp_status(true, ok, message);
        }
        if settings.ftps.is_some() {
            let (ok, message) = checks.validate_ftps(&settings).await;
            state.set_ftps_status(true, ok, message);
        }
    });
}

/// TCP reachability probe for the configured proxy, phrased like the legacy
/// `_validate_proxy` result (`"SOCKS5: подключение установлено (host:port)."`).
async fn probe_proxy(proxy: &ProxyConfig) -> Option<(bool, String)> {
    let (label, host, port, detail) = match proxy {
        ProxyConfig::None => return None,
        ProxyConfig::Socks5 { host, port, .. } => {
            ("SOCKS5", host.as_str(), *port, format!("{host}:{port}"))
        }
        ProxyConfig::Http { host, port, .. } => {
            ("HTTP", host.as_str(), *port, format!("{host}:{port}"))
        }
        ProxyConfig::MtProxy { endpoint, .. } => (
            "MTPROXY",
            endpoint.host.as_str(),
            endpoint.port,
            format!(
                "{}:{}, {}",
                endpoint.host,
                endpoint.port,
                endpoint.kind.as_str()
            ),
        ),
    };
    let target = format!("{host}:{port}");
    let probe = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::net::TcpStream::connect(&target),
    )
    .await;
    match probe {
        Ok(Ok(_stream)) => Some((
            true,
            format!("{label}: подключение установлено ({detail})."),
        )),
        Ok(Err(err)) => Some((false, format!("{label}: ошибка подключения ({err})."))),
        Err(_) => Some((false, format!("{label}: ошибка подключения (timeout)."))),
    }
}

/// Serves `app` on `listener` until the `shutdown` future resolves, then
/// waits for in-flight requests to finish.
pub async fn serve_on(
    listener: TcpListener,
    app: axum::Router,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await
        .map_err(|err| anyhow!("web server error: {err}"))
}

/// Resolves when Ctrl-C is pressed or the shutdown token is cancelled (for
/// example by `POST /stop_server`).
pub async fn wait_for_shutdown(token: CancellationToken) {
    if token.is_cancelled() {
        return;
    }
    tokio::select! {
        _ = token.cancelled() => {
            info!("shutdown requested");
        }
        result = tokio::signal::ctrl_c() => {
            if let Err(err) = result {
                warn!(error = %err, "failed to listen for Ctrl-C");
            }
            info!("received Ctrl-C; shutting down");
            token.cancel();
        }
    }
}

/// Installs the process tracing subscriber with a reloadable `EnvFilter`
/// seeded from `Settings::log_level` and returns the debug controller whose
/// `POST /debug_mode` toggles that filter.
///
/// Logs also roll daily into `<data dir>/logs/tgab.log` via
/// `tracing-appender`; the returned guard must be kept alive for the lifetime
/// of the process so buffered records are flushed on shutdown. The legacy
/// `/debug_logs` compatibility file is `<data dir>/debug.log.txt`.
fn init_debug_controller(
    settings: &Settings,
    paths: &Paths,
) -> (DebugController, Option<WorkerGuard>) {
    use tracing_subscriber::EnvFilter;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let base_filter = {
        let trimmed = settings.log_level.trim();
        if trimmed.is_empty() {
            "info".to_string()
        } else {
            trimmed.to_string()
        }
    };
    let (filter, handle): (_, FilterReloadHandle) =
        tracing_subscriber::reload::Layer::new(EnvFilter::new(&base_filter));
    match rolling_log_writer(paths) {
        Ok((writer, guard)) => {
            let _ = tracing_subscriber::registry()
                .with(filter)
                .with(tracing_subscriber::fmt::layer())
                .with(
                    tracing_subscriber::fmt::layer()
                        .with_ansi(false)
                        .with_writer(writer),
                )
                .try_init();
            (
                DebugController::with_reload(&paths.debug_log_file, base_filter, handle),
                Some(guard),
            )
        }
        Err(err) => {
            eprintln!(
                "warning: failed to open log file in {}: {err}",
                paths.logs_dir.display()
            );
            let _ = tracing_subscriber::registry()
                .with(filter)
                .with(tracing_subscriber::fmt::layer())
                .try_init();
            (
                DebugController::with_reload(&paths.debug_log_file, base_filter, handle),
                None,
            )
        }
    }
}

/// Runs `tgab serve` until graceful shutdown.
pub async fn execute(args: &ServeArgs) -> Result<()> {
    let env = |key: &str| std::env::var(key).ok();
    // Desktop mode holds the single-instance mutex before touching PostgreSQL
    // so a second launch returns immediately. A second launch opens the
    // existing UI in the browser (unless `--no-open`) and exits cleanly.
    let desktop = desktop::desktop_mode(&env);
    let _instance_guard: Option<SingleInstanceGuard> = if desktop {
        match desktop::acquire_instance(desktop::INSTANCE_MUTEX_NAME)? {
            Some(guard) => Some(guard),
            None => {
                let port = desktop::desktop_port(args.port, &env);
                let url = browser_url("127.0.0.1", port);
                info!(%url, "tgab is already running; exiting second instance");
                println!("tgab is already running: {url}");
                if !args.no_open
                    && let Err(err) = spawn_browser(&url)
                {
                    warn!(error = %err, "failed to open the browser for the running instance");
                }
                return Ok(());
            }
        }
    } else {
        None
    };
    let LoadedServe {
        settings,
        db,
        bind,
        mode,
        embedded_pg,
        desktop: desktop_mode,
    } = load_serve_config(args, &env).await?;
    info!(
        mode = mode.as_str(),
        desktop = desktop_mode,
        "PostgreSQL storage mode selected"
    );
    let paths = resolve_paths(env);
    let (debug, _log_guard) = init_debug_controller(&settings, &paths);

    let gateway: Option<Arc<dyn TelegramGateway>> = match connect_gateway(&settings) {
        Ok(gateway) => Some(Arc::new(gateway)),
        Err(err) => {
            let reason = format!("{err:#}").replace(['\n', '\r'], " ");
            warn!(
                error = %reason,
                "Telegram gateway unavailable; download and auto-check workers are not started"
            );
            None
        }
    };

    let WiredApp {
        router,
        stop_controls,
        shutdown,
        workers,
    } = build_app(settings, db, gateway, debug);
    info!(?workers, "background workers started");

    let bind_addr = format!("{}:{}", bind.host, bind.port);
    let listener = match TcpListener::bind(&bind_addr).await {
        Ok(listener) => listener,
        Err(err) => {
            stop_embedded_pg(embedded_pg).await;
            return Err(anyhow!(err).context(format!("failed to bind {bind_addr}")));
        }
    };
    let url = browser_url(&bind.host, bind.port);
    info!("tgab web UI listening on {url}");
    println!("tgab web UI listening on {url}");
    schedule_browser(bind.open_browser, &url);

    // Tray icon (desktop mode): Open UI spawns the browser, Quit cancels the
    // shutdown token so the normal graceful shutdown below stops the workers
    // and the embedded PostgreSQL cluster.
    let mut tray: Option<TrayHandle> = if desktop_mode {
        match desktop::spawn_tray(url.clone(), shutdown.clone()) {
            Ok(handle) => Some(handle),
            Err(err) => {
                let reason = format!("{err:#}").replace(['\n', '\r'], " ");
                warn!(error = %reason, "system tray unavailable; continuing without tray icon");
                None
            }
        }
    } else {
        None
    };

    let serve_result = serve_on(listener, router, wait_for_shutdown(shutdown)).await;
    stop_controls.stop_all().await;
    stop_embedded_pg(embedded_pg).await;
    if let Some(handle) = tray.as_mut() {
        handle.close();
    }
    serve_result?;
    info!("tgab web UI stopped");
    Ok(())
}

/// Stops the embedded PostgreSQL cluster started for `tgab serve`, logging
/// (rather than masking) a shutdown failure.
async fn stop_embedded_pg(embedded_pg: Option<EmbeddedPostgres>) {
    let Some(pg) = embedded_pg else {
        return;
    };
    if let Err(err) = pg.stop().await {
        warn!(error = %format!("{err:#}"), "failed to stop embedded PostgreSQL");
    }
}
