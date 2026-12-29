//! T7.1 — `GET /status` contract tests.

use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::Value;
use tgab_app::state::AppState;
use tgab_config::{ProxyConfig, Settings};
use tgab_web::{AppDeps, router};
use tower::ServiceExt;

/// Default legacy `_status_payload()` snapshot generated from the Python runtime.
const LEGACY_STATUS_FIXTURE: &str =
    include_str!("../../tgab-app/tests/fixtures/runtime_status.json");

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

async fn get_status(app: Router) -> (StatusCode, String, Value) {
    let response = app
        .oneshot(
            Request::builder()
                .uri("/status")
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

#[tokio::test]
async fn status_returns_ok_json_with_legacy_payload() {
    let app = router(test_deps(Arc::new(AppState::new())));
    let (status, content_type, json) = get_status(app).await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("application/json"),
        "unexpected content-type: {content_type}"
    );
    assert_eq!(json["status"], "ok");
    assert_eq!(json["running"], false);

    let obj = json.as_object().expect("JSON object");
    let fixture: Value =
        serde_json::from_str(LEGACY_STATUS_FIXTURE).expect("fixture is valid JSON");
    let fixture = fixture.as_object().expect("fixture is an object");
    for (key, expected) in fixture {
        let actual = obj
            .get(key)
            .unwrap_or_else(|| panic!("missing legacy status key: {key}"));
        assert_eq!(actual, expected, "value mismatch for legacy key {key}");
    }
    assert_eq!(
        obj.len(),
        fixture.len() + 1,
        "only the additive `status` key may be added to the legacy payload"
    );
}

#[tokio::test]
async fn status_reflects_live_app_state() {
    let state = Arc::new(AppState::new());
    state.update(|s| {
        s.downloaded = 3;
        s.message = "Загрузка...".to_string();
    });
    state.begin_run();

    let app = router(test_deps(state));
    let (status, _, json) = get_status(app).await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["status"], "ok");
    assert_eq!(json["running"], true);
    assert_eq!(json["downloaded"], 3);
    assert_eq!(json["message"], "Загрузка...");
    assert!(
        json["updated_at"]
            .as_str()
            .is_some_and(|value| !value.is_empty()),
        "updated_at is stamped by the last state update"
    );
}
