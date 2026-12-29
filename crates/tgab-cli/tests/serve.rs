//! T7.11 — `tgab serve` command tests.
//!
//! Covers CLI parsing (`--host`, `--port`, `--open-browser`, `--no-open`),
//! option resolution against resolved settings (`APP_HOST`, `APP_PORT`,
//! `OPEN_BROWSER`), database/config loading, worker startup, and the real
//! axum server with graceful shutdown triggered by Ctrl-C or `POST /stop_server`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;
use clap::Parser;
use tempfile::TempDir;
use tgab_cli::cli::{Cli, Command};
use tgab_cli::serve::{
    LoadedServe, ServeArgs, WiredApp, browser_command, browser_url, build_app, load_serve_config,
    resolve_bind, serve_on, wait_for_shutdown,
};
use tgab_config::{ProxyConfig, Settings};
use tgab_store::settings_repo::SettingsRepo;
use tgab_store::test_support::{TestDb, test_database_url};
use tgab_telegram::gateway::{AudioMessage, LoginToken, QrPoll, TelegramGateway};
use tgab_web::debug::DebugController;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn test_settings(dir: &Path) -> Settings {
    Settings {
        api_id: Some(12345),
        api_hash: Some("abc".to_string()),
        channel_id: Some("@test".to_string()),
        download_dir: dir.join("downloads"),
        session_path: dir.join("telegram.session"),
        startup_scan_limit: 200,
        download_concurrency: 3,
        proxy: ProxyConfig::None,
        sftp: None,
        ftps: None,
        cleanup_local_after_sftp: false,
        cleanup_local_after_ftps: false,
        ftps_verify_hash: true,
        auto_check_interval_secs: 7200,
        app_host: "127.0.0.1".to_string(),
        app_port: 8080,
        open_browser: true,
        log_level: "info".to_string(),
    }
}

fn no_args() -> ServeArgs {
    ServeArgs {
        host: None,
        port: None,
        open_browser: false,
        no_open: false,
    }
}

/// Minimal Telegram gateway stub: never touches the network.
struct FakeGateway;

#[async_trait]
impl TelegramGateway for FakeGateway {
    async fn qr_start(&self) -> Result<LoginToken> {
        bail!("qr_start is not used by serve tests")
    }

    async fn qr_poll(&self, _token: &LoginToken) -> Result<QrPoll> {
        bail!("qr_poll is not used by serve tests")
    }

    async fn submit_password(&self, _password: &str) -> Result<()> {
        bail!("submit_password is not used by serve tests")
    }

    async fn is_authorized(&self) -> Result<bool> {
        Ok(true)
    }

    async fn list_audio(
        &self,
        _channel_ref: &str,
        _after_id: i32,
        _limit: usize,
    ) -> Result<Vec<AudioMessage>> {
        Ok(Vec::new())
    }

    async fn download(
        &self,
        _message: &AudioMessage,
        _dest_path: &Path,
        _progress: &(dyn Fn(u64, u64) + Send + Sync),
    ) -> Result<()> {
        bail!("download is not used by serve tests")
    }
}

fn env_of(pairs: &[(&str, String)]) -> impl Fn(&str) -> Option<String> + use<> {
    let map: BTreeMap<String, String> = pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), value.clone()))
        .collect();
    move |key: &str| map.get(key).cloned()
}

// -- CLI parsing ------------------------------------------------------

#[test]
fn cli_parses_serve_flags() {
    let cli = Cli::try_parse_from([
        "tgab",
        "serve",
        "--host",
        "127.0.0.1",
        "--port",
        "18080",
        "--no-open",
    ])
    .expect("serve flags parse");
    match cli.command {
        Some(Command::Serve(args)) => {
            assert_eq!(args.host.as_deref(), Some("127.0.0.1"));
            assert_eq!(args.port, Some(18080));
            assert!(args.no_open);
            assert!(!args.open_browser);
        }
        other => panic!("expected Serve subcommand, got {other:?}"),
    }
}

#[test]
fn cli_serve_defaults_and_open_browser_flag() {
    let cli = Cli::try_parse_from(["tgab", "serve"]).expect("bare serve parses");
    match cli.command {
        Some(Command::Serve(args)) => {
            assert_eq!(args, no_args());
        }
        other => panic!("expected Serve subcommand, got {other:?}"),
    }

    let cli = Cli::try_parse_from(["tgab", "serve", "--open-browser"]).expect("flag parses");
    match cli.command {
        Some(Command::Serve(args)) => assert!(args.open_browser && !args.no_open),
        other => panic!("expected Serve subcommand, got {other:?}"),
    }
}

#[test]
fn cli_rejects_open_browser_with_no_open() {
    let err = Cli::try_parse_from(["tgab", "serve", "--open-browser", "--no-open"])
        .expect_err("--open-browser and --no-open conflict");
    assert!(
        err.to_string().contains("--no-open") || err.to_string().contains("--open-browser"),
        "conflict error should name the flags: {err}"
    );
}

// -- Option resolution ------------------------------------------------

#[test]
fn resolve_bind_uses_settings_defaults() {
    let dir = TempDir::new().unwrap();
    let settings = test_settings(dir.path());
    let bind = resolve_bind(&no_args(), &settings);
    assert_eq!(bind.host, "127.0.0.1");
    assert_eq!(bind.port, 8080);
    assert!(bind.open_browser);
}

#[test]
fn resolve_bind_flags_override_settings() {
    let dir = TempDir::new().unwrap();
    let settings = test_settings(dir.path());
    let args = ServeArgs {
        host: Some("0.0.0.0".to_string()),
        port: Some(18080),
        open_browser: false,
        no_open: true,
    };
    let bind = resolve_bind(&args, &settings);
    assert_eq!(bind.host, "0.0.0.0");
    assert_eq!(bind.port, 18080);
    assert!(!bind.open_browser, "--no-open must win over OPEN_BROWSER");
}

#[test]
fn resolve_bind_open_browser_flag_overrides_disabled_setting() {
    let dir = TempDir::new().unwrap();
    let mut settings = test_settings(dir.path());
    settings.open_browser = false;
    let args = ServeArgs {
        open_browser: true,
        ..no_args()
    };
    assert!(resolve_bind(&args, &settings).open_browser);
}

#[test]
fn browser_url_normalizes_wildcard_and_ipv6_hosts() {
    assert_eq!(browser_url("127.0.0.1", 18080), "http://127.0.0.1:18080");
    assert_eq!(browser_url("0.0.0.0", 8080), "http://127.0.0.1:8080");
    assert_eq!(browser_url("::", 8080), "http://127.0.0.1:8080");
    assert_eq!(browser_url("[::]", 8080), "http://127.0.0.1:8080");
    assert_eq!(browser_url("::1", 18080), "http://[::1]:18080");
    assert_eq!(browser_url("localhost", 18080), "http://localhost:18080");
}

#[test]
fn browser_command_targets_the_platform_opener() {
    let (program, args) = browser_command("http://127.0.0.1:18080");
    let expected_url = "http://127.0.0.1:18080";
    assert_eq!(
        args.last().map(String::as_str),
        Some(expected_url),
        "URL must be the final argument"
    );
    #[cfg(target_os = "windows")]
    {
        assert_eq!(program, "cmd");
        assert_eq!(args, ["/C", "start", "", expected_url]);
    }
    #[cfg(target_os = "macos")]
    {
        assert_eq!(program, "open");
        assert_eq!(args, [expected_url]);
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        assert_eq!(program, "xdg-open");
        assert_eq!(args, [expected_url]);
    }
}

// -- Config and database loading -------------------------------------

#[tokio::test]
async fn load_serve_config_requires_database_url() {
    let dir = TempDir::new().unwrap();
    // Pin external mode so this stays deterministic even when the test binary
    // is built with the `embedded-pg` feature (T9.6).
    let env = env_of(&[
        (
            "SESSION_PATH",
            dir.path().join("telegram.session").display().to_string(),
        ),
        ("TGAB_PG_MODE", "external".to_string()),
    ]);
    let err = load_serve_config(&no_args(), &env)
        .await
        .err()
        .expect("serving without DATABASE_URL must fail");
    let message = format!("{err:#}");
    assert!(
        message.contains("DATABASE_URL"),
        "error must mention DATABASE_URL: {message}"
    );
}

#[tokio::test]
async fn load_serve_config_merges_db_settings_and_env_overrides() {
    let test_db = TestDb::new().await;
    SettingsRepo::new(test_db.db())
        .set("DOWNLOAD_CONCURRENCY", "7")
        .await
        .unwrap();
    let dir = TempDir::new().unwrap();
    let session = dir.path().join("telegram.session");

    let env = env_of(&[
        ("DATABASE_URL", test_database_url()),
        ("DB_SCHEMA", test_db.schema().to_string()),
        ("SESSION_PATH", session.display().to_string()),
        ("APP_HOST", "0.0.0.0".to_string()),
        ("APP_PORT", "18080".to_string()),
        ("OPEN_BROWSER", "0".to_string()),
    ]);
    let loaded: LoadedServe = load_serve_config(&no_args(), &env)
        .await
        .expect("serve config loads");
    assert_eq!(loaded.settings.download_concurrency, 7);
    assert_eq!(loaded.settings.app_host, "0.0.0.0");
    assert_eq!(loaded.settings.app_port, 18080);
    assert!(!loaded.settings.open_browser);
    assert_eq!(loaded.db.schema(), test_db.schema());
    assert_eq!(loaded.bind.host, "0.0.0.0");
    assert_eq!(loaded.bind.port, 18080);
    assert!(!loaded.bind.open_browser);

    // Environment wins over the database value for the same key.
    let env = env_of(&[
        ("DATABASE_URL", test_database_url()),
        ("DB_SCHEMA", test_db.schema().to_string()),
        ("SESSION_PATH", session.display().to_string()),
        ("DOWNLOAD_CONCURRENCY", "2".to_string()),
    ]);
    let loaded = load_serve_config(&no_args(), &env).await.unwrap();
    assert_eq!(loaded.settings.download_concurrency, 2);
}

// -- Worker startup and HTTP server ----------------------------------

async fn http_request(port: u16, method: &str, path: &str) -> (String, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("connect to test server");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((text.as_str(), ""));
    (head.to_string(), body.to_string())
}

#[tokio::test]
async fn serve_builds_app_with_workers_and_answers_status_until_shutdown() {
    let test_db = TestDb::new().await;
    let dir = TempDir::new().unwrap();
    let settings = test_settings(dir.path());
    let debug = DebugController::new(dir.path().join("debug.log.txt"));

    let wired = build_app(settings, test_db.db().clone(), None, debug);
    assert!(
        wired.workers.uploads,
        "upload worker starts without a gateway"
    );
    assert!(!wired.workers.download, "download worker needs a gateway");
    assert!(!wired.workers.scheduler, "scheduler needs a gateway");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let WiredApp {
        router,
        stop_controls,
        shutdown,
        workers: _,
    } = wired;
    let shutdown_for_server = shutdown.clone();
    let server = tokio::spawn(async move {
        serve_on(listener, router, wait_for_shutdown(shutdown_for_server)).await
    });

    let (head, body) = http_request(port, "GET", "/status").await;
    assert!(head.starts_with("HTTP/1.1 200"), "status route: {head}");
    assert!(
        body.contains("\"status\":\"ok\""),
        "status payload missing ok marker: {body}"
    );
    assert!(
        body.contains("\"running\":false"),
        "status payload missing running flag: {body}"
    );

    let (head, body) = http_request(port, "GET", "/").await;
    assert!(head.starts_with("HTTP/1.1 200"), "index route: {head}");
    assert!(
        body.contains("name=\"api_id\""),
        "index page missing settings form: {body}"
    );

    let (head, body) = http_request(port, "GET", "/debug_logs").await;
    assert!(head.starts_with("HTTP/1.1 200"), "debug logs route: {head}");
    assert!(
        body.contains("\"lines\""),
        "debug logs payload missing lines: {body}"
    );

    shutdown.cancel();
    let joined = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("server stops after shutdown token")
        .expect("server task joins");
    joined.expect("server finishes cleanly");
    stop_controls.stop_all().await;
}

#[tokio::test]
async fn serve_posts_stop_server_stops_workers_and_shuts_down() {
    let test_db = TestDb::new().await;
    let dir = TempDir::new().unwrap();
    let settings = test_settings(dir.path());
    let debug = DebugController::new(dir.path().join("debug.log.txt"));
    let gateway = Arc::new(FakeGateway) as Arc<dyn TelegramGateway>;

    let wired = build_app(settings, test_db.db().clone(), Some(gateway), debug);
    assert!(wired.workers.download);
    assert!(wired.workers.uploads);
    assert!(wired.workers.scheduler);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let WiredApp {
        router,
        stop_controls,
        shutdown,
        workers: _,
    } = wired;
    let shutdown_for_server = shutdown.clone();
    let server = tokio::spawn(async move {
        serve_on(listener, router, wait_for_shutdown(shutdown_for_server)).await
    });

    let (head, body) = http_request(port, "POST", "/stop_server").await;
    assert!(
        head.starts_with("HTTP/1.1 200"),
        "stop_server route: {head}"
    );
    assert!(
        body.contains("Сервер остановлен (fallback)."),
        "stop_server reply missing legacy text: {body}"
    );

    let joined = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("stop_server triggers graceful shutdown")
        .expect("server task joins");
    joined.expect("server finishes cleanly");
    stop_controls.stop_all().await;
}
