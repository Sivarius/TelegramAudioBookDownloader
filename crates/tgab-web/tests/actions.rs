//! T7.7 — action endpoint tests.
//!
//! Covers the legacy action routes from `legacy-python/src/web/actions.py`:
//!
//! - `POST /stop_download` cancels the active download worker and renders the
//!   legacy result message in the index page (HTTP 200 HTML);
//! - `POST /stop_server` stops every supervised worker and answers with the
//!   legacy plain-text fallback message;
//! - `POST /authorize` is retired: it responds HTTP 410 JSON with
//!   `{"error":"use_qr_login"}` pointing clients at the QR login API.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, bail};
use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use chrono::{TimeZone, Utc};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tempfile::TempDir;
use tgab_app::download::DownloadWorker;
use tgab_app::state::{AppState, DownloadJob};
use tgab_config::{ProxyConfig, Settings};
use tgab_store::preferences_repo::{PreferenceFlags, PreferencesRepo};
use tgab_store::test_support::TestDb;
use tgab_telegram::download::part_path;
use tgab_telegram::gateway::{AudioMessage, LoginToken, QrPoll, TelegramGateway};
use tgab_web::{AppDeps, router};
use tower::ServiceExt;

fn test_settings(download_dir: &Path) -> Settings {
    Settings {
        api_id: Some(12345),
        api_hash: Some("abc".to_string()),
        channel_id: Some("@test".to_string()),
        download_dir: download_dir.to_path_buf(),
        session_path: download_dir.join("telegram.session"),
        startup_scan_limit: 200,
        download_concurrency: 2,
        proxy: ProxyConfig::None,
        sftp: None,
        ftps: None,
        cleanup_local_after_sftp: false,
        cleanup_local_after_ftps: false,
        ftps_verify_hash: true,
        auto_check_interval_secs: 7200,
        app_host: "127.0.0.1".to_string(),
        app_port: 8080,
        open_browser: false,
        log_level: "info".to_string(),
    }
}

/// In-memory `TelegramGateway` whose download writes a partial `.part` and
/// then blocks until cancelled.
struct FakeGateway {
    messages: Mutex<HashMap<String, Vec<AudioMessage>>>,
}

impl FakeGateway {
    fn new() -> Self {
        Self {
            messages: Mutex::new(HashMap::new()),
        }
    }

    fn add_messages(&self, channel_ref: &str, messages: Vec<AudioMessage>) {
        self.messages
            .lock()
            .unwrap()
            .entry(channel_ref.to_string())
            .or_default()
            .extend(messages);
    }
}

#[async_trait]
impl TelegramGateway for FakeGateway {
    async fn qr_start(&self) -> Result<LoginToken> {
        bail!("qr_start is not used by action tests")
    }

    async fn qr_poll(&self, _token: &LoginToken) -> Result<QrPoll> {
        bail!("qr_poll is not used by action tests")
    }

    async fn submit_password(&self, _password: &str) -> Result<()> {
        bail!("submit_password is not used by action tests")
    }

    async fn is_authorized(&self) -> Result<bool> {
        Ok(true)
    }

    async fn list_audio(
        &self,
        channel_ref: &str,
        after_id: i32,
        limit: usize,
    ) -> Result<Vec<AudioMessage>> {
        let guard = self.messages.lock().unwrap();
        let mut found: Vec<AudioMessage> = guard
            .get(channel_ref)
            .into_iter()
            .flatten()
            .filter(|message| message.message_id > after_id)
            .cloned()
            .collect();
        found.sort_by_key(|message| message.message_id);
        found.truncate(limit);
        Ok(found)
    }

    async fn download(
        &self,
        _message: &AudioMessage,
        dest_path: &Path,
        progress: &(dyn Fn(u64, u64) + Send + Sync),
    ) -> Result<()> {
        if let Some(parent) = dest_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let part = part_path(dest_path);
        tokio::fs::write(&part, b"partial").await?;
        progress(1, 3);
        tokio::time::sleep(Duration::from_secs(30)).await;
        Ok(())
    }
}

fn audio(channel_id: i64, message_id: i32) -> AudioMessage {
    AudioMessage {
        channel_id,
        message_id,
        file_name: "slow.mp3".to_string(),
        size: 3,
        mime: Some("audio/mpeg".to_string()),
        date: Utc.with_ymd_and_hms(2026, 12, 29, 10, 0, 0).unwrap(),
    }
}

fn flags() -> PreferenceFlags {
    PreferenceFlags {
        check_new: true,
        auto_download: true,
        auto_sftp: true,
        auto_ftps: false,
        cleanup_local: false,
    }
}

async fn post(app: &Router, uri: &str, body: &str) -> (StatusCode, String, String) {
    let request = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(body.to_string()))
        .expect("request builds");
    let response = app.clone().oneshot(request).await.expect("route responds");
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    (
        status,
        content_type,
        String::from_utf8_lossy(&bytes).into_owned(),
    )
}

async fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + timeout;
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition not reached within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Starts a download worker that blocks on a partial `.part` write and returns
/// the path of that partial file plus the router built on the same state.
async fn running_download() -> (Router, Arc<AppState>, PathBuf) {
    let test_db = TestDb::new().await;
    PreferencesRepo::new(test_db.db())
        .upsert_pref("@book", -1_001, "Book", flags())
        .await
        .unwrap();

    let temp = TempDir::new().unwrap();
    let gateway = Arc::new(FakeGateway::new());
    gateway.add_messages("@book", vec![audio(-1_001, 7)]);

    let state = Arc::new(AppState::new());
    state
        .download_queue
        .send(DownloadJob {
            channel_id: -1_001,
            message_id: 7,
        })
        .await
        .unwrap();

    let deps = AppDeps::new(Arc::clone(&state), test_settings(temp.path()));
    let worker = Arc::new(DownloadWorker::new(
        gateway,
        test_db.db().clone(),
        Arc::clone(&state),
        test_settings(temp.path()),
    ));
    deps.stop_controls.start_download(worker).unwrap();

    let part = part_path(&temp.path().join("Book").join("slow.mp3"));
    let state_probe = Arc::clone(&state);
    wait_until(Duration::from_secs(5), || {
        part.exists() && state_probe.status().current_message_id == "7"
    })
    .await;
    // Keep the temp dir alive so the partial file path stays readable.
    std::mem::forget(temp);
    (router(deps), state, part)
}

#[tokio::test]
async fn actions_authorize_returns_410_json_use_qr_login() {
    let temp = TempDir::new().unwrap();
    let state = Arc::new(AppState::new());
    let app = router(AppDeps::new(state, test_settings(temp.path())));

    let (status, content_type, body) = post(&app, "/authorize", "").await;

    assert_eq!(status, StatusCode::GONE);
    assert!(
        content_type.starts_with("application/json"),
        "expected JSON content type, got {content_type:?}"
    );
    let payload: Value = serde_json::from_str(&body).expect("JSON body");
    assert_eq!(payload, json!({"error": "use_qr_login"}));
}

#[tokio::test]
async fn actions_stop_download_when_idle_renders_legacy_message() {
    let temp = TempDir::new().unwrap();
    let state = Arc::new(AppState::new());
    let app = router(AppDeps::new(Arc::clone(&state), test_settings(temp.path())));

    let (status, content_type, body) = post(&app, "/stop_download", "").await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("text/html"),
        "expected HTML content type, got {content_type:?}"
    );
    assert!(
        body.contains("Активная загрузка не выполняется."),
        "legacy idle message missing from HTML body"
    );
    let runtime = state.status();
    assert!(!runtime.running);
    assert_eq!(runtime.mode, "idle");
    assert_eq!(runtime.message, "Активная загрузка не выполняется.");
}

#[tokio::test]
async fn actions_stop_download_cancels_active_download_and_renders_message() {
    let (app, state, part) = running_download().await;

    let (status, content_type, body) = post(&app, "/stop_download", "").await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("text/html"),
        "expected HTML content type, got {content_type:?}"
    );
    assert!(
        body.contains("Текущая задача остановлена."),
        "legacy stopped message missing from HTML body"
    );
    assert!(!part.exists(), "partial .part must be removed on stop");
    let runtime = state.status();
    assert!(!runtime.running);
    assert_eq!(runtime.mode, "idle");
    assert_eq!(runtime.message, "Текущая задача остановлена.");
}

#[tokio::test]
async fn actions_stop_server_stops_workers_and_reports_stopping() {
    let (app, state, part) = running_download().await;

    let (status, content_type, body) = post(&app, "/stop_server", "").await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("text/plain"),
        "expected plain-text content type, got {content_type:?}"
    );
    assert_eq!(body, "Сервер остановлен (fallback).");
    assert!(
        !part.exists(),
        "partial .part must be removed on server stop"
    );
    let runtime = state.status();
    assert!(!runtime.running);
    assert_eq!(runtime.mode, "idle");
    assert_eq!(runtime.message, "Остановка сервера...");
    assert!(state.cancellation_token().is_cancelled());
}

#[tokio::test]
async fn actions_stop_server_cancels_app_shutdown_token() {
    let temp = TempDir::new().unwrap();
    let state = Arc::new(AppState::new());
    let shutdown = tokio_util::sync::CancellationToken::new();
    let deps = AppDeps::new(state, test_settings(temp.path())).with_shutdown(shutdown.clone());
    let app = router(deps);

    let (status, _, body) = post(&app, "/stop_server", "").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "Сервер остановлен (fallback).");
    assert!(
        shutdown.is_cancelled(),
        "POST /stop_server must cancel the app shutdown token"
    );
}
