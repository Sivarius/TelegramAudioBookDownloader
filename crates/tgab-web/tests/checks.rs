//! T7.5 — SFTP/FTPS connection checks and manifest warmup endpoint tests.
//!
//! Ports the legacy expectations from `legacy-python/tests/test_form_ops.py`
//! (`TestValidateSftp` / `TestValidateFtps` disabled messages),
//! `test_ftps_ops.py` (audit outcome messages) and `test_integration_web.py`
//! (`/check_sftp`, `/check_ftps`, `/warmup_ftps_manifest` routes): always
//! HTTP 200 HTML, the message rendered in the result banner and the runtime
//! `sftp_*` / `ftps_*` status fields updated exactly like the legacy handlers.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use tgab_app::state::AppState;
use tgab_config::{FtpsConfig, ProxyConfig, Settings};
use tgab_web::checks::{
    ConnectionChecks, MSG_FTPS_DISABLED, MSG_SFTP_DISABLED, MSG_WARMUP_CHANNEL,
    MSG_WARMUP_DISABLED, MSG_WARMUP_DONE_PREFIX, RealConnectionChecks,
};
use tgab_web::forms::SettingsStore;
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
        open_browser: true,
        log_level: "info".to_string(),
    }
}

fn kv(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

#[derive(Default)]
struct MemoryStore {
    values: Mutex<BTreeMap<String, String>>,
}

impl MemoryStore {
    fn new(pairs: &[(&str, &str)]) -> Self {
        Self {
            values: Mutex::new(kv(pairs)),
        }
    }

    fn snapshot(&self) -> BTreeMap<String, String> {
        self.values.lock().expect("store lock").clone()
    }
}

#[async_trait]
impl SettingsStore for MemoryStore {
    async fn load_all(&self) -> Result<BTreeMap<String, String>, String> {
        Ok(self.snapshot())
    }

    async fn save_all(&self, entries: &[(String, String)]) -> Result<(), String> {
        let mut values = self.values.lock().expect("store lock");
        for (key, value) in entries {
            values.insert(key.clone(), value.clone());
        }
        Ok(())
    }
}

/// Fake [`ConnectionChecks`] recording every call and the settings it saw.
struct FakeChecks {
    sftp_result: (bool, String),
    ftps_result: (bool, String),
    audit_result: (bool, String),
    calls: Mutex<Vec<String>>,
    audit_verify_hash: Mutex<Vec<bool>>,
    preview_calls: AtomicUsize,
}

impl FakeChecks {
    fn new() -> Self {
        Self {
            sftp_result: (true, "SFTP: подключение установлено. Каталог доступен: /".to_string()),
            ftps_result: (
                true,
                "FTPS: подключение установлено (verify=on; mode=passive; security=explicit; encoding=utf-8; hash_verify=on). Каталог доступен: /uploads.".to_string(),
            ),
            audit_result: (
                true,
                "FTPS проверка: проверено 1, подтверждено 1, отсутствуют на сервере 0, ошибок 0, локально удалено 0.".to_string(),
            ),
            calls: Mutex::new(Vec::new()),
            audit_verify_hash: Mutex::new(Vec::new()),
            preview_calls: AtomicUsize::new(0),
        }
    }

    fn with_sftp(mut self, ok: bool, message: &str) -> Self {
        self.sftp_result = (ok, message.to_string());
        self
    }

    fn with_ftps(mut self, ok: bool, message: &str) -> Self {
        self.ftps_result = (ok, message.to_string());
        self
    }

    fn with_audit(mut self, ok: bool, message: &str) -> Self {
        self.audit_result = (ok, message.to_string());
        self
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().expect("calls lock").clone()
    }

    fn audit_verify_hash(&self) -> Vec<bool> {
        self.audit_verify_hash.lock().expect("audit lock").clone()
    }

    fn preview_calls(&self) -> usize {
        self.preview_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ConnectionChecks for FakeChecks {
    async fn validate_sftp(&self, _settings: &Settings) -> (bool, String) {
        self.calls
            .lock()
            .expect("calls lock")
            .push("validate_sftp".to_string());
        self.sftp_result.clone()
    }

    async fn validate_ftps(&self, _settings: &Settings) -> (bool, String) {
        self.calls
            .lock()
            .expect("calls lock")
            .push("validate_ftps".to_string());
        self.ftps_result.clone()
    }

    async fn audit_ftps_selected_channel(&self, settings: &Settings) -> (bool, String) {
        self.calls
            .lock()
            .expect("calls lock")
            .push("audit_ftps_selected_channel".to_string());
        self.audit_verify_hash
            .lock()
            .expect("audit lock")
            .push(settings.ftps_verify_hash);
        self.audit_result.clone()
    }

    async fn fetch_preview(&self, _settings: &Settings) -> bool {
        self.calls
            .lock()
            .expect("calls lock")
            .push("fetch_preview".to_string());
        self.preview_calls.fetch_add(1, Ordering::SeqCst);
        true
    }
}

fn app(checks: Arc<FakeChecks>, store: Arc<MemoryStore>) -> (Router, Arc<AppState>) {
    let state = Arc::new(AppState::new());
    let deps = AppDeps::new(state.clone(), test_settings())
        .with_settings_store(store)
        .with_connection_checks(checks);
    (router(deps), state)
}

async fn post(app: Router, uri: &str, body: &str) -> (StatusCode, String, String) {
    let request = Request::builder()
        .uri(uri)
        .method("POST")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(body.to_string()))
        .expect("request builds");
    let response = app.oneshot(request).await.expect("router responds");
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
    let body = String::from_utf8(body.to_vec()).expect("html body is utf-8");
    (status, content_type, body)
}

const BASE_FORM: &str = "api_id=12345&api_hash=h&phone=79990000000&download_dir=%2Fdownloads&session_name=user_session&startup_scan_limit=200&download_concurrency=3";

fn form_with(extra: &str) -> String {
    format!("{BASE_FORM}&{extra}")
}

fn assert_html_ok(status: StatusCode, content_type: &str) {
    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("text/html"),
        "unexpected content-type: {content_type}"
    );
}

// -- POST /check_sftp -------------------------------------------------------

#[tokio::test]
async fn check_sftp_disabled_reports_not_used() {
    let checks = Arc::new(FakeChecks::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, state) = app(checks.clone(), store.clone());

    let (status, content_type, html) = post(app, "/check_sftp", &form_with("use_sftp=0")).await;
    assert_html_ok(status, &content_type);
    assert!(
        html.contains(MSG_SFTP_DISABLED),
        "banner should report disabled SFTP"
    );
    assert_eq!(checks.calls(), vec!["validate_sftp".to_string()]);
    let sftp_off = state.status();
    assert!(!sftp_off.sftp_enabled);
    assert!(sftp_off.sftp_available);
    assert_eq!(sftp_off.sftp_message, MSG_SFTP_DISABLED);
    let saved = store.snapshot();
    assert_eq!(saved.get("USE_SFTP").map(String::as_str), Some("0"));
}

#[tokio::test]
async fn check_sftp_ok_sets_status_and_renders_message() {
    let checks = Arc::new(FakeChecks::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, state) = app(checks.clone(), store.clone());

    let body = form_with("use_sftp=on&sftp_host=h&sftp_port=2222&sftp_username=u&sftp_password=p");
    let (status, content_type, html) = post(app, "/check_sftp", &body).await;
    assert_html_ok(status, &content_type);
    assert!(
        html.contains("SFTP: подключение установлено. Каталог доступен: /"),
        "banner should render the validation message"
    );
    let runtime = state.status();
    assert!(runtime.sftp_enabled);
    assert!(runtime.sftp_available);
    assert_eq!(
        runtime.sftp_message,
        "SFTP: подключение установлено. Каталог доступен: /"
    );
    let saved = store.snapshot();
    assert_eq!(saved.get("USE_SFTP").map(String::as_str), Some("1"));
    assert_eq!(saved.get("SFTP_HOST").map(String::as_str), Some("h"));
    assert_eq!(saved.get("SFTP_PORT").map(String::as_str), Some("2222"));
    assert_eq!(saved.get("SFTP_USERNAME").map(String::as_str), Some("u"));
}

#[tokio::test]
async fn check_sftp_failure_sets_unavailable_status() {
    let checks = Arc::new(
        FakeChecks::new().with_sftp(false, "SFTP: ошибка подключения (connection refused)"),
    );
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, state) = app(checks.clone(), store.clone());

    let body = form_with("use_sftp=on&sftp_host=h&sftp_username=u");
    let (status, content_type, html) = post(app, "/check_sftp", &body).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("SFTP: ошибка подключения (connection refused)"));
    let runtime = state.status();
    assert!(runtime.sftp_enabled);
    assert!(!runtime.sftp_available);
    assert_eq!(
        runtime.sftp_message,
        "SFTP: ошибка подключения (connection refused)"
    );
}

#[tokio::test]
async fn check_sftp_validation_error_rerenders_without_saving() {
    let checks = Arc::new(FakeChecks::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, _state) = app(checks.clone(), store.clone());

    let (status, content_type, html) = post(app, "/check_sftp", "api_id=&api_hash=h&phone=1").await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("Заполните API_ID, API_HASH и PHONE."));
    assert!(
        checks.calls().is_empty(),
        "checks must not run on validation errors"
    );
    assert!(
        store.snapshot().is_empty(),
        "invalid settings must not be saved"
    );
}

// -- POST /check_ftps -------------------------------------------------------

#[tokio::test]
async fn check_ftps_disabled_reports_not_used() {
    let checks = Arc::new(FakeChecks::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, state) = app(checks.clone(), store.clone());

    let (status, content_type, html) = post(app, "/check_ftps", &form_with("use_ftps=0")).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains(MSG_FTPS_DISABLED));
    assert_eq!(checks.calls(), vec!["validate_ftps".to_string()]);
    let runtime = state.status();
    assert!(!runtime.ftps_enabled);
    assert!(runtime.ftps_available);
    assert_eq!(runtime.ftps_message, MSG_FTPS_DISABLED);
    let saved = store.snapshot();
    assert_eq!(saved.get("USE_FTPS").map(String::as_str), Some("0"));
}

#[tokio::test]
async fn check_ftps_ok_without_channel_skips_audit() {
    let checks = Arc::new(FakeChecks::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, state) = app(checks.clone(), store.clone());

    let body = form_with(
        "use_ftps=on&ftps_host=h&ftps_port=21&ftps_username=u&ftps_password=p&channel_id=_",
    );
    let (status, content_type, html) = post(app, "/check_ftps", &body).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("FTPS: подключение установлено"));
    assert_eq!(checks.calls(), vec!["validate_ftps".to_string()]);
    let runtime = state.status();
    assert!(runtime.ftps_enabled);
    assert!(runtime.ftps_available);
    assert_eq!(checks.preview_calls(), 0);
}

#[tokio::test]
async fn check_ftps_ok_with_channel_runs_audit_and_refreshes_preview() {
    let checks = Arc::new(FakeChecks::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, state) = app(checks.clone(), store.clone());

    let body = form_with(
        "use_ftps=on&ftps_host=h&ftps_username=u&ftps_password=p&channel_id=%40ch&ftps_verify_hash=on",
    );
    let (status, content_type, html) = post(app, "/check_ftps", &body).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("FTPS: подключение установлено"));
    assert!(html.contains("FTPS проверка: проверено 1, подтверждено 1"));
    assert_eq!(
        checks.calls(),
        vec![
            "validate_ftps".to_string(),
            "audit_ftps_selected_channel".to_string(),
            "fetch_preview".to_string(),
        ]
    );
    assert_eq!(checks.audit_verify_hash(), vec![true]);
    assert_eq!(checks.preview_calls(), 1);
    let runtime = state.status();
    assert!(runtime.ftps_enabled);
    assert!(runtime.ftps_available);
    // Runtime status keeps the validation message only (the banner carries the
    // audit tail, matching legacy `set_ftps_status(true, ok, ftps_message)`).
    assert_eq!(
        runtime.ftps_message,
        "FTPS: подключение установлено (verify=on; mode=passive; security=explicit; encoding=utf-8; hash_verify=on). Каталог доступен: /uploads."
    );
    let saved = store.snapshot();
    assert_eq!(saved.get("CHANNEL_ID").map(String::as_str), Some("@ch"));
    assert_eq!(saved.get("FTPS_VERIFY_HASH").map(String::as_str), Some("1"));
}

#[tokio::test]
async fn check_ftps_validate_failure_skips_audit() {
    let checks = Arc::new(
        FakeChecks::new().with_ftps(false, "FTPS: ошибка подключения (connection refused)"),
    );
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, state) = app(checks.clone(), store.clone());

    let body =
        form_with("use_ftps=on&ftps_host=h&ftps_username=u&ftps_password=p&channel_id=%40ch");
    let (status, content_type, html) = post(app, "/check_ftps", &body).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("FTPS: ошибка подключения (connection refused)"));
    assert_eq!(checks.calls(), vec!["validate_ftps".to_string()]);
    assert_eq!(checks.preview_calls(), 0);
    let runtime = state.status();
    assert!(runtime.ftps_enabled);
    assert!(!runtime.ftps_available);
}

#[tokio::test]
async fn check_ftps_audit_failure_keeps_combined_message_without_preview() {
    let checks = Arc::new(FakeChecks::new().with_audit(false, "FTPS проверка: ошибка (boom)"));
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, state) = app(checks.clone(), store.clone());

    let body =
        form_with("use_ftps=on&ftps_host=h&ftps_username=u&ftps_password=p&channel_id=%40ch");
    let (status, content_type, html) = post(app, "/check_ftps", &body).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("FTPS проверка: ошибка (boom)"));
    assert_eq!(
        checks.calls(),
        vec![
            "validate_ftps".to_string(),
            "audit_ftps_selected_channel".to_string(),
        ]
    );
    assert_eq!(checks.preview_calls(), 0);
    let runtime = state.status();
    assert!(runtime.ftps_available);
}

#[tokio::test]
async fn check_ftps_validation_error_rerenders_without_saving() {
    let checks = Arc::new(FakeChecks::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, _state) = app(checks.clone(), store.clone());

    // FTPS enabled without host/username fails `build_settings`.
    let (status, content_type, html) = post(app, "/check_ftps", &form_with("use_ftps=on")).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("Для FTPS заполните host и username."));
    assert!(checks.calls().is_empty());
    assert!(store.snapshot().is_empty());
}

// -- POST /warmup_ftps_manifest --------------------------------------------

#[tokio::test]
async fn check_warmup_ftps_disabled_reports_not_used() {
    let checks = Arc::new(FakeChecks::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, state) = app(checks.clone(), store.clone());

    let (status, content_type, html) =
        post(app, "/warmup_ftps_manifest", &form_with("use_ftps=0")).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains(MSG_WARMUP_DISABLED));
    // Disabled warmup returns before `validate_ftps`.
    assert!(checks.calls().is_empty());
    let runtime = state.status();
    assert!(!runtime.ftps_enabled);
    assert!(runtime.ftps_available);
    assert_eq!(runtime.ftps_message, MSG_FTPS_DISABLED);
    let saved = store.snapshot();
    assert_eq!(saved.get("USE_FTPS").map(String::as_str), Some("0"));
}

#[tokio::test]
async fn check_warmup_ftps_validate_failure_returns_prefixed_message() {
    let checks = Arc::new(
        FakeChecks::new().with_ftps(false, "FTPS: ошибка подключения (connection refused)"),
    );
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, state) = app(checks.clone(), store.clone());

    let body =
        form_with("use_ftps=on&ftps_host=h&ftps_username=u&ftps_password=p&channel_id=%40ch");
    let (status, content_type, html) = post(app, "/warmup_ftps_manifest", &body).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("Прогрев manifest: FTPS: ошибка подключения (connection refused)"));
    assert_eq!(checks.calls(), vec!["validate_ftps".to_string()]);
    let runtime = state.status();
    assert!(runtime.ftps_enabled);
    assert!(!runtime.ftps_available);
}

#[tokio::test]
async fn check_warmup_ftps_requires_channel() {
    for channel in ["", "_"] {
        let checks = Arc::new(FakeChecks::new());
        let store = Arc::new(MemoryStore::new(&[]));
        let (app, state) = app(checks.clone(), store.clone());
        let body = form_with(&format!(
            "use_ftps=on&ftps_host=h&ftps_username=u&ftps_password=p&channel_id={channel}"
        ));
        let (status, content_type, html) = post(app, "/warmup_ftps_manifest", &body).await;
        assert_html_ok(status, &content_type);
        assert!(html.contains(MSG_WARMUP_CHANNEL));
        assert_eq!(checks.calls(), vec!["validate_ftps".to_string()]);
        let runtime = state.status();
        assert!(runtime.ftps_enabled);
        assert!(runtime.ftps_available);
        assert_eq!(checks.preview_calls(), 0);
    }
}

#[tokio::test]
async fn check_warmup_ftps_runs_audit_without_hash_and_refreshes_preview() {
    let checks = Arc::new(FakeChecks::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, state) = app(checks.clone(), store.clone());

    let body = form_with(
        "use_ftps=on&ftps_host=h&ftps_username=u&ftps_password=p&channel_id=%40ch&ftps_verify_hash=on",
    );
    let (status, content_type, html) = post(app, "/warmup_ftps_manifest", &body).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains(MSG_WARMUP_DONE_PREFIX));
    assert!(html.contains("FTPS проверка: проверено 1, подтверждено 1"));
    assert_eq!(
        checks.calls(),
        vec![
            "validate_ftps".to_string(),
            "audit_ftps_selected_channel".to_string(),
            "fetch_preview".to_string(),
        ]
    );
    // Warmup forces the fast mode: `ftps_verify_hash = false` is passed to the
    // audit while the persisted setting keeps the user's value.
    assert_eq!(checks.audit_verify_hash(), vec![false]);
    assert_eq!(checks.preview_calls(), 1);
    let saved = store.snapshot();
    assert_eq!(saved.get("FTPS_VERIFY_HASH").map(String::as_str), Some("1"));
    let runtime = state.status();
    assert!(runtime.ftps_enabled);
    assert!(runtime.ftps_available);
}

#[tokio::test]
async fn check_warmup_ftps_audit_failure_skips_preview() {
    let checks = Arc::new(FakeChecks::new().with_audit(false, "FTPS проверка: ошибка (boom)"));
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, _state) = app(checks.clone(), store.clone());

    let body =
        form_with("use_ftps=on&ftps_host=h&ftps_username=u&ftps_password=p&channel_id=%40ch");
    let (status, content_type, html) = post(app, "/warmup_ftps_manifest", &body).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains(MSG_WARMUP_DONE_PREFIX));
    assert!(html.contains("FTPS проверка: ошибка (boom)"));
    assert_eq!(checks.preview_calls(), 0);
}

// -- RealConnectionChecks disabled/invalid cases ---------------------------

#[tokio::test]
async fn check_real_validate_sftp_disabled_message() {
    let checks = RealConnectionChecks::new();
    let settings = test_settings();
    let (ok, message) = checks.validate_sftp(&settings).await;
    assert!(ok);
    assert!(
        message.to_lowercase().contains("выключен"),
        "unexpected message: {message}"
    );
    assert_eq!(message, "SFTP выключен.");
}

#[tokio::test]
async fn check_real_validate_ftps_disabled_message() {
    let checks = RealConnectionChecks::new();
    let settings = test_settings();
    let (ok, message) = checks.validate_ftps(&settings).await;
    assert!(ok);
    assert!(
        message.to_lowercase().contains("выключен"),
        "unexpected message: {message}"
    );
    assert_eq!(message, "FTPS выключен.");
}

#[tokio::test]
async fn check_real_validate_ftps_invalid_config_reports_connection_error() {
    let checks = RealConnectionChecks::new();
    let mut settings = test_settings();
    settings.ftps = Some(FtpsConfig {
        host: String::new(),
        port: 21,
        username: "u".to_string(),
        password: "p".to_string(),
        remote_dir: "/uploads".to_string(),
        encoding: "auto".to_string(),
        verify_tls: true,
        passive_mode: true,
        security_mode: "explicit".to_string(),
        upload_concurrency: 1,
    });
    let (ok, message) = checks.validate_ftps(&settings).await;
    assert!(!ok);
    assert!(
        message.contains("FTPS: ошибка подключения"),
        "unexpected message: {message}"
    );
    assert!(
        message.contains("host/username"),
        "unexpected message: {message}"
    );
}
