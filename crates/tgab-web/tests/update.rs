//! T10.5 — Update check and apply API endpoint tests.
//!
//! Covers `GET /api/v1/update` (`{current, latest, available, notes}`) and
//! `POST /api/v1/update/apply` (background download/install with SSE progress,
//! disabled when `TGAB_AUTO_UPDATE=0`) through a fake [`UpdateService`].

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tgab_app::state::AppState;
use tgab_config::{ProxyConfig, Settings};
use tgab_web::update::{UPDATE_PROGRESS_ID, UpdateService, UpdateStatus, emit_update_progress};
use tgab_web::{AppDeps, router};
use tokio::sync::Notify;
use tower::ServiceExt;

const FRAME_TIMEOUT: Duration = Duration::from_secs(2);

fn test_settings() -> Settings {
    Settings {
        api_id: Some(12345),
        api_hash: Some("abc".to_string()),
        channel_id: Some("@test".to_string()),
        download_dir: PathBuf::from("/downloads"),
        session_path: PathBuf::from("/data/telegram.session"),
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

fn test_deps(state: Arc<AppState>) -> AppDeps {
    AppDeps::new(state, test_settings()).with_auto_update(true)
}

fn available_status() -> UpdateStatus {
    UpdateStatus {
        current: "2.0.0".to_string(),
        latest: "2.1.0".to_string(),
        available: true,
        notes: "Новые возможности и исправления.".to_string(),
    }
}

fn unavailable_status() -> UpdateStatus {
    UpdateStatus {
        current: "2.0.0".to_string(),
        latest: "2.0.0".to_string(),
        available: false,
        notes: String::new(),
    }
}

/// Fake updater recording calls and emitting SSE progress like production.
struct FakeUpdater {
    check_result: Result<UpdateStatus, String>,
    apply_result: Result<(), String>,
    gate: Option<Arc<Notify>>,
    started: Arc<Notify>,
    apply_calls: AtomicUsize,
    finished: AtomicBool,
}

impl FakeUpdater {
    fn new(check_result: Result<UpdateStatus, String>) -> Self {
        Self {
            check_result,
            apply_result: Ok(()),
            gate: None,
            started: Arc::new(Notify::new()),
            apply_calls: AtomicUsize::new(0),
            finished: AtomicBool::new(false),
        }
    }

    fn with_gate(mut self, gate: Arc<Notify>) -> Self {
        self.gate = Some(gate);
        self
    }

    fn with_apply_result(mut self, result: Result<(), String>) -> Self {
        self.apply_result = result;
        self
    }
}

#[async_trait]
impl UpdateService for FakeUpdater {
    async fn check(&self) -> Result<UpdateStatus, String> {
        self.check_result.clone()
    }

    async fn apply(&self, state: &AppState) -> Result<(), String> {
        self.apply_calls.fetch_add(1, Ordering::SeqCst);
        emit_update_progress(state, Some(10), "downloading");
        self.started.notify_one();
        if let Some(gate) = &self.gate {
            gate.notified().await;
        }
        if self.apply_result.is_ok() {
            emit_update_progress(state, Some(100), "done");
        }
        self.finished.store(true, Ordering::SeqCst);
        self.apply_result.clone()
    }
}

async fn get_update(app: Router) -> (StatusCode, Value) {
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/update")
                .method("GET")
                .body(Body::empty())
                .expect("request builds"),
        )
        .await
        .expect("router responds");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    let json = serde_json::from_slice(&bytes).expect("response is JSON");
    (status, json)
}

async fn post_apply(app: Router) -> (StatusCode, Value) {
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/update/apply")
                .method("POST")
                .body(Body::empty())
                .expect("request builds"),
        )
        .await
        .expect("router responds");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    let json = serde_json::from_slice(&bytes).expect("response is JSON");
    (status, json)
}

/// One decoded SSE frame: event name plus parsed JSON data payload.
#[derive(Debug, Clone)]
struct Frame {
    event: String,
    data: Value,
}

/// Minimal SSE frame reader for the update progress assertions.
struct SseReader {
    body: Body,
    buffer: String,
}

impl SseReader {
    async fn open(app: Router) -> (StatusCode, String, Self) {
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/events")
                    .method("GET")
                    .body(Body::empty())
                    .expect("request builds"),
            )
            .await
            .expect("router responds");
        let status = response.status();
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        (
            status,
            content_type,
            Self {
                body: response.into_body(),
                buffer: String::new(),
            },
        )
    }

    async fn next_frame(&mut self) -> Frame {
        loop {
            if let Some(frame) = self.take_buffered_frame() {
                return frame;
            }
            let frame = tokio::time::timeout(FRAME_TIMEOUT, self.body.frame())
                .await
                .expect("SSE frame arrives before timeout")
                .expect("SSE body yields a frame")
                .expect("SSE frame decodes");
            let data = frame.into_data().expect("SSE frame carries data");
            self.buffer
                .push_str(std::str::from_utf8(&data).expect("SSE data is UTF-8"));
        }
    }

    fn take_buffered_frame(&mut self) -> Option<Frame> {
        loop {
            let boundary = self.buffer.find("\n\n")?;
            let block: String = self.buffer.drain(..boundary + 2).collect();
            let mut event = String::new();
            let mut data = String::new();
            for line in block.lines() {
                if let Some(rest) = line.strip_prefix("event:") {
                    event = rest.trim().to_string();
                } else if let Some(rest) = line.strip_prefix("data:") {
                    if !data.is_empty() {
                        data.push('\n');
                    }
                    data.push_str(rest.trim());
                }
            }
            if event.is_empty() && data.is_empty() {
                continue;
            }
            return Some(Frame {
                event,
                data: serde_json::from_str(&data).expect("SSE data is JSON"),
            });
        }
    }
}

#[tokio::test]
async fn update_check_reports_available_upgrade() {
    let state = Arc::new(AppState::new());
    let app = router(
        test_deps(Arc::clone(&state))
            .with_updater(Arc::new(FakeUpdater::new(Ok(available_status())))),
    );

    let (status, body) = get_update(app).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({
            "current": "2.0.0",
            "latest": "2.1.0",
            "available": true,
            "notes": "Новые возможности и исправления.",
        })
    );
}

#[tokio::test]
async fn update_check_reports_no_update() {
    let state = Arc::new(AppState::new());
    let app = router(
        test_deps(Arc::clone(&state))
            .with_updater(Arc::new(FakeUpdater::new(Ok(unavailable_status())))),
    );

    let (status, body) = get_update(app).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({
            "current": "2.0.0",
            "latest": "2.0.0",
            "available": false,
            "notes": "",
        })
    );
}

#[tokio::test]
async fn update_check_failure_returns_bad_gateway() {
    let state = Arc::new(AppState::new());
    let app = router(
        test_deps(Arc::clone(&state)).with_updater(Arc::new(FakeUpdater::new(Err(
            "feed unreachable".to_string(),
        )))),
    );

    let (status, body) = get_update(app).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body, json!({"error": "feed unreachable"}));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_apply_runs_in_background_and_emits_sse_progress() {
    let state = Arc::new(AppState::new());
    let gate = Arc::new(Notify::new());
    let fake = Arc::new(FakeUpdater::new(Ok(available_status())).with_gate(Arc::clone(&gate)));
    let app = router(test_deps(Arc::clone(&state)).with_updater(fake.clone()));

    let (sse_status, content_type, mut reader) = SseReader::open(app.clone()).await;
    assert_eq!(sse_status, StatusCode::OK);
    assert!(content_type.starts_with("text/event-stream"));
    let initial = reader.next_frame().await;
    assert_eq!(initial.event, "state");

    // POST returns before the background download/install finishes.
    let (status, body) = post_apply(app.clone()).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(body, json!({"status": "started"}));

    tokio::time::timeout(FRAME_TIMEOUT, fake.started.notified())
        .await
        .expect("background apply started");
    assert_eq!(fake.apply_calls.load(Ordering::SeqCst), 1);
    assert!(!fake.finished.load(Ordering::SeqCst));

    gate.notify_one();

    let mut first_progress = None;
    let mut last_progress = None;
    let mut completion_log = None;
    for _ in 0..16 {
        let frame = reader.next_frame().await;
        match frame.event.as_str() {
            "progress" if frame.data["id"] == json!(UPDATE_PROGRESS_ID) => {
                if first_progress.is_none() {
                    first_progress = Some(frame.data.clone());
                }
                last_progress = Some(frame.data.clone());
            }
            "log" => completion_log = Some(frame.data),
            _ => {}
        }
        if last_progress
            .as_ref()
            .is_some_and(|data| data["item"]["state"] == json!("done"))
            && completion_log.is_some()
        {
            break;
        }
    }

    let first = first_progress.expect("initial update progress event emitted");
    assert_eq!(first["id"], json!(UPDATE_PROGRESS_ID));
    assert_eq!(first["item"]["percent"], json!(10));
    assert_eq!(first["item"]["state"], json!("downloading"));
    let last = last_progress.expect("final update progress event emitted");
    assert_eq!(last["item"]["percent"], json!(100));
    assert_eq!(last["item"]["state"], json!("done"));
    let log = completion_log.expect("completion log event emitted");
    assert!(
        log["line"].as_str().is_some_and(|line| !line.is_empty()),
        "completion log carries a message: {log}"
    );
    assert!(fake.finished.load(Ordering::SeqCst));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_apply_rejects_concurrent_request() {
    let state = Arc::new(AppState::new());
    let gate = Arc::new(Notify::new());
    let fake = Arc::new(FakeUpdater::new(Ok(available_status())).with_gate(Arc::clone(&gate)));
    let app = router(test_deps(Arc::clone(&state)).with_updater(fake.clone()));

    let (status, body) = post_apply(app.clone()).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(body, json!({"status": "started"}));
    tokio::time::timeout(FRAME_TIMEOUT, fake.started.notified())
        .await
        .expect("background apply started");

    let (status, body) = post_apply(app.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|value| !value.is_empty()),
        "conflict response carries an error message: {body}"
    );
    assert_eq!(fake.apply_calls.load(Ordering::SeqCst), 1);

    gate.notify_one();
    for _ in 0..100 {
        if fake.finished.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(fake.finished.load(Ordering::SeqCst));
}

#[tokio::test]
async fn update_apply_disabled_when_auto_update_zero() {
    let state = Arc::new(AppState::new());
    let fake = Arc::new(FakeUpdater::new(Ok(available_status())));
    let deps = AppDeps::new(Arc::clone(&state), test_settings())
        .with_auto_update(false)
        .with_updater(fake.clone());
    let app = router(deps);

    let (status, body) = post_apply(app).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        body,
        json!({"error": "auto-update is disabled (TGAB_AUTO_UPDATE=0)"})
    );
    assert_eq!(fake.apply_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn update_apply_failure_logs_error_over_sse() {
    let state = Arc::new(AppState::new());
    let fake = Arc::new(
        FakeUpdater::new(Ok(available_status()))
            .with_apply_result(Err("checksum mismatch".to_string())),
    );
    let app = router(test_deps(Arc::clone(&state)).with_updater(fake.clone()));

    let (sse_status, _, mut reader) = SseReader::open(app.clone()).await;
    assert_eq!(sse_status, StatusCode::OK);
    let initial = reader.next_frame().await;
    assert_eq!(initial.event, "state");

    let (status, _) = post_apply(app).await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let mut error_log = None;
    for _ in 0..16 {
        let frame = reader.next_frame().await;
        if frame.event == "log"
            && frame.data["line"]
                .as_str()
                .is_some_and(|line| line.contains("checksum mismatch"))
        {
            error_log = Some(frame.data);
            break;
        }
    }
    let log = error_log.expect("failure log event emitted");
    assert!(log["line"].as_str().unwrap().contains("checksum mismatch"));
}
