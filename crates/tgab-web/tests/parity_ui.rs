//! Parity UI static wiring checks (follow-up to T12.1).
//!
//! The legacy Python UI script called `GET /status_stream` and
//! `POST /start_upload`, neither of which exists in the v2 router. These tests
//! pin the parity UI to the v2 endpoints: live status arrives through the
//! named `state` events of `GET /api/v1/events`, and the upload toggle is
//! disabled with an explanatory message because the v2 upload worker runs
//! continuously.

use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use tgab_app::state::AppState;
use tgab_config::{ProxyConfig, Settings};
use tgab_web::{AppDeps, router};
use tower::ServiceExt;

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
        open_browser: false,
        log_level: "info".to_string(),
    }
}

fn test_app() -> Router {
    router(AppDeps::new(Arc::new(AppState::new()), test_settings()))
}

async fn request(app: Router, method: &str, uri: &str) -> (StatusCode, String, String) {
    let response = app
        .oneshot(
            Request::builder()
                .uri(uri)
                .method(method)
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
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    (
        status,
        content_type,
        String::from_utf8_lossy(&body).into_owned(),
    )
}

#[tokio::test]
async fn parity_ui_script_subscribes_to_v2_events_stream() {
    let (status, _, main_js) = request(test_app(), "GET", "/static/js/main.js").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        main_js.contains("new EventSource('/api/v1/events')"),
        "main.js must open the v2 SSE endpoint /api/v1/events"
    );
    assert!(
        main_js.contains("addEventListener('state'"),
        "main.js must listen for the named SSE `state` event"
    );
    assert!(
        !main_js.contains("/status_stream"),
        "main.js must not reference the removed /status_stream route"
    );
    assert!(
        !main_js.contains("/start_upload"),
        "main.js must not post to the removed /start_upload route"
    );
}

#[tokio::test]
async fn parity_ui_status_script_keeps_upload_toggle_disabled() {
    let (status, _, status_js) = request(test_app(), "GET", "/static/js/status.js").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        status_js.contains("uploadBtn.disabled = true"),
        "status.js must keep the upload toggle disabled (always-on v2 upload worker)"
    );
    assert!(
        !status_js.contains("/start_upload"),
        "status.js must not reference the removed /start_upload route"
    );
}

#[tokio::test]
async fn parity_ui_upload_button_is_disabled_with_explanation() {
    let (status, content_type, html) = request(test_app(), "GET", "/").await;
    assert_eq!(status, StatusCode::OK);
    assert!(content_type.starts_with("text/html"));

    let start = html
        .find("<button id=\"upload-toggle-btn\"")
        .expect("upload toggle button is rendered");
    let tag_end = html[start..].find('>').expect("button tag closes") + start;
    let tag = &html[start..=tag_end];
    assert!(
        tag.contains("disabled"),
        "upload toggle must be rendered disabled, tag: {tag}"
    );

    assert!(
        html.contains("id=\"upload-auto-hint\""),
        "index page must render the upload auto-mode hint"
    );
    assert!(
        html.contains("Загрузка файлов выполняется автоматически"),
        "upload hint must explain that uploads run automatically in v2"
    );
}

#[tokio::test]
async fn removed_legacy_routes_are_not_registered() {
    let (status, _, _) = request(test_app(), "GET", "/status_stream").await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "GET /status_stream must stay removed (use GET /api/v1/events)"
    );

    let (status, _, _) = request(test_app(), "POST", "/start_upload").await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "POST /start_upload must stay removed (uploads run continuously)"
    );
}
