//! T7.9 — `GET /debug_logs` and `POST /debug_mode` contract tests.
//!
//! Ports the legacy `test_integration_web.py` expectations (`lines` + `count`
//! JSON, `enabled=1` form toggle) and covers reading the last N lines of
//! `debug.log.txt` from the data dir plus reloading the tracing filter.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::Value;
use tgab_app::state::AppState;
use tgab_config::{ProxyConfig, Settings};
use tgab_web::debug::{
    DEBUG_LOG_FILE, DEFAULT_TAIL_LINES, DebugController, default_debug_log_path,
};
use tgab_web::{AppDeps, router};
use tower::ServiceExt;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;

fn test_settings(data_dir: &Path) -> Settings {
    Settings {
        api_id: Some(12345),
        api_hash: Some("abc".to_string()),
        channel_id: Some("@test".to_string()),
        download_dir: PathBuf::from("/downloads"),
        session_path: data_dir.join("telegram.session"),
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

fn test_deps(data_dir: &Path) -> AppDeps {
    AppDeps::new(Arc::new(AppState::new()), test_settings(data_dir))
}

async fn send(app: Router, request: Request<Body>) -> (StatusCode, String, Value) {
    let response = app.oneshot(request).await.expect("router responds");
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    let json: Value = serde_json::from_slice(&body).expect("body is JSON");
    (status, content_type, json)
}

async fn get_debug_logs(app: Router, uri: &str) -> (StatusCode, String, Value) {
    let request = Request::builder()
        .uri(uri)
        .method("GET")
        .body(Body::empty())
        .expect("request builds");
    send(app, request).await
}

async fn post_debug_mode(app: Router, body: &str) -> (StatusCode, String, Value) {
    let request = Request::builder()
        .uri("/debug_mode")
        .method("POST")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(body.to_string()))
        .expect("request builds");
    send(app, request).await
}

/// Shared in-memory writer capturing formatted tracing output in tests.
#[derive(Clone, Default)]
struct CaptureBuffer(Arc<Mutex<Vec<u8>>>);

struct CaptureWriter(Arc<Mutex<Vec<u8>>>);

impl io::Write for CaptureWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("buffer lock").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CaptureBuffer {
    type Writer = CaptureWriter;

    fn make_writer(&'a self) -> Self::Writer {
        CaptureWriter(self.0.clone())
    }
}

impl CaptureBuffer {
    fn contents(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().expect("buffer lock")).into_owned()
    }
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tgab-web-debug-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("temp dir creates");
    dir
}

#[tokio::test]
async fn debug_logs_returns_lines_and_count() {
    let data_dir = temp_dir("lines");
    std::fs::write(
        data_dir.join(DEBUG_LOG_FILE),
        "2026-12-29 10:00:00 | INFO | first\n\
         2026-12-29 10:00:01 | DEBUG | second\n\
         2026-12-29 10:00:02 | ERROR | third\n",
    )
    .expect("log file written");

    let app = router(test_deps(&data_dir));
    let (status, content_type, json) = get_debug_logs(app, "/debug_logs").await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("application/json"),
        "unexpected content-type: {content_type}"
    );
    assert_eq!(json["count"], 3);
    assert_eq!(
        json["lines"],
        serde_json::json!([
            "2026-12-29 10:00:00 | INFO | first",
            "2026-12-29 10:00:01 | DEBUG | second",
            "2026-12-29 10:00:02 | ERROR | third",
        ])
    );
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn debug_logs_missing_file_returns_empty_list() {
    let data_dir = temp_dir("missing");
    let app = router(test_deps(&data_dir));
    let (status, _, json) = get_debug_logs(app, "/debug_logs").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["lines"], serde_json::json!([]));
    assert_eq!(json["count"], 0);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn debug_logs_tails_last_n_lines() {
    let data_dir = temp_dir("tail");
    let content: String = (0..500).map(|i| format!("line {i}\n")).collect();
    std::fs::write(data_dir.join(DEBUG_LOG_FILE), content).expect("log file written");

    // Default tail: legacy in-memory buffer capacity (400).
    let app = router(test_deps(&data_dir));
    let (status, _, json) = get_debug_logs(app, "/debug_logs").await;
    assert_eq!(status, StatusCode::OK);
    let lines = json["lines"].as_array().expect("lines array");
    assert_eq!(lines.len(), DEFAULT_TAIL_LINES);
    assert_eq!(json["count"], DEFAULT_TAIL_LINES);
    assert_eq!(lines.first(), Some(&serde_json::json!("line 100")));
    assert_eq!(lines.last(), Some(&serde_json::json!("line 499")));

    // Explicit limit: only the newest N lines, in chronological order.
    let app = router(test_deps(&data_dir));
    let (status, _, json) = get_debug_logs(app, "/debug_logs?limit=2").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["lines"], serde_json::json!(["line 498", "line 499"]));
    assert_eq!(json["count"], 2);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn debug_log_path_defaults_to_data_dir() {
    let dir = temp_dir("path");
    let settings = test_settings(&dir);
    assert_eq!(default_debug_log_path(&settings), dir.join("debug.log.txt"));
    let deps = AppDeps::new(Arc::new(AppState::new()), settings);
    assert_eq!(deps.debug.log_path(), dir.join("debug.log.txt"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn debug_mode_toggle_returns_enabled() {
    let data_dir = temp_dir("toggle");
    let app = router(test_deps(&data_dir));

    let (status, content_type, json) = post_debug_mode(app, "enabled=1").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("application/json"),
        "unexpected content-type: {content_type}"
    );
    assert_eq!(json["ok"], true);
    assert_eq!(json["enabled"], true);

    let app = router(test_deps(&data_dir));
    let (status, _, json) = post_debug_mode(app, "enabled=0").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["ok"], true);
    assert_eq!(json["enabled"], false);

    // Missing field or empty body counts as disabled, like the legacy form.
    let app = router(test_deps(&data_dir));
    let (status, _, json) = post_debug_mode(app, "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["ok"], true);
    assert_eq!(json["enabled"], false);
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn debug_mode_reloads_tracing_filter() {
    let data_dir = temp_dir("filter");
    let buffer = CaptureBuffer::default();
    let (filter_layer, reload_handle) =
        tracing_subscriber::reload::Layer::new(EnvFilter::new("info"));
    let subscriber = tracing_subscriber::registry().with(filter_layer).with(
        tracing_subscriber::fmt::layer()
            .with_writer(buffer.clone())
            .with_ansi(false)
            .with_target(false),
    );
    let _guard = tracing::subscriber::set_default(subscriber);

    // Sanity: the reload handle type matches what the web crate stores.
    let controller = DebugController::with_reload(
        data_dir.join(DEBUG_LOG_FILE),
        "info".to_string(),
        reload_handle,
    );
    let app = router(test_deps(&data_dir).with_debug(controller.clone()));

    tracing::debug!(target: "tgab_debug_test", "before enable hidden");
    tracing::info!(target: "tgab_debug_test", "before enable visible");
    assert!(!buffer.contents().contains("before enable hidden"));
    assert!(buffer.contents().contains("before enable visible"));

    let (status, _, json) = post_debug_mode(app.clone(), "enabled=1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["enabled"], true);
    assert!(controller.enabled());

    tracing::debug!(target: "tgab_debug_test", "after enable shown");
    assert!(
        buffer.contents().contains("after enable shown"),
        "debug filter should be active after POST /debug_mode enabled=1"
    );

    let app = router(test_deps(&data_dir).with_debug(controller.clone()));
    let (status, _, json) = post_debug_mode(app, "enabled=0").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["enabled"], false);
    assert!(!controller.enabled());

    tracing::debug!(target: "tgab_debug_test", "after disable hidden");
    assert!(
        !buffer.contents().contains("after disable hidden"),
        "debug filter should be restored after POST /debug_mode enabled=0"
    );
    let _ = std::fs::remove_dir_all(&data_dir);
}
