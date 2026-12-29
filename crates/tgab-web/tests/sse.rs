//! T7.10 — `GET /api/v1/events` SSE contract tests.
//!
//! Verifies the text/event-stream response, the initial `state` event on
//! connect and forwarding of `progress`, `log` and later `state` events from
//! the app broadcast bus.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tgab_app::state::{AppState, Event, ProgressItem};
use tgab_config::{ProxyConfig, Settings};
use tgab_web::{AppDeps, router};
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
    AppDeps::new(state, test_settings())
}

/// One decoded SSE frame: event name plus parsed JSON data payload.
#[derive(Debug, Clone)]
struct Frame {
    event: String,
    data: Value,
}

/// Reads chunks from the response body, buffering until whole SSE frames
/// (separated by a blank line) are available.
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

    /// Returns the next complete SSE frame, failing the test on timeout.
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
                // Keep-alive comment or other non-frame block; skip it.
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
async fn sse_streams_initial_state_on_connect() {
    let state = Arc::new(AppState::new());
    state.update(|s| {
        s.downloaded = 5;
        s.message = "Загрузка...".to_string();
    });
    let expected = serde_json::to_value(state.status()).expect("status serializes");

    let app = router(test_deps(Arc::clone(&state)));
    let (status, content_type, mut reader) = SseReader::open(app).await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("text/event-stream"),
        "unexpected content-type: {content_type}"
    );

    let first = reader.next_frame().await;
    assert_eq!(first.event, "state");
    assert_eq!(first.data, expected);
    assert_eq!(first.data["downloaded"], 5);
    assert!(
        first.data["updated_at"]
            .as_str()
            .is_some_and(|value| !value.is_empty()),
        "initial state carries the stamped updated_at"
    );
}

#[tokio::test]
async fn sse_forwards_progress_log_and_state_events() {
    let state = Arc::new(AppState::new());
    let app = router(test_deps(Arc::clone(&state)));
    let (status, _, mut reader) = SseReader::open(app).await;
    assert_eq!(status, StatusCode::OK);

    let initial = reader.next_frame().await;
    assert_eq!(initial.event, "state");

    let item = ProgressItem {
        percent: Some(50),
        received: Some(10),
        total: Some(20),
        state: Some("downloading".to_string()),
        updated_at: "12:00:00".to_string(),
        ..ProgressItem::default()
    };
    state.emit(Event::Progress {
        id: "42".to_string(),
        item: item.clone(),
    });
    state.emit(Event::Log {
        line: "hello".to_string(),
    });
    state.update(|s| s.downloaded = 1);

    let mut progress = None;
    let mut log = None;
    let mut updated = None;
    for _ in 0..16 {
        let frame = reader.next_frame().await;
        match frame.event.as_str() {
            "progress" if progress.is_none() => progress = Some(frame.data),
            "log" if log.is_none() => log = Some(frame.data),
            "state" => updated = Some(frame.data),
            _ => {}
        }
        if progress.is_some() && log.is_some() && updated.is_some() {
            break;
        }
    }

    let progress = progress.expect("progress event forwarded");
    assert_eq!(
        progress,
        json!({
            "id": "42",
            "item": serde_json::to_value(&item).expect("item serializes"),
        })
    );
    let log = log.expect("log event forwarded");
    assert_eq!(log, json!({"line": "hello"}));
    let updated = updated.expect("updated state event forwarded");
    assert_eq!(updated["downloaded"], 1);
}
