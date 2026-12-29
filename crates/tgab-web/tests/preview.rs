//! T7.4 — `POST /preview` and `POST /preview_ftps` endpoint tests.
//!
//! Ports the legacy route expectations from
//! `legacy-python/tests/test_integration_web.py` and the preview contract from
//! `legacy-python/src/web/routes_basic.py`: always HTTP 200 HTML (validation
//! errors re-render the form), fetched rows cached and rendered through the
//! ported `preview_block.html` partial, and byte-identical empty-state text.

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
use tgab_config::{ProxyConfig, Settings};
use tgab_web::forms::SettingsStore;
use tgab_web::preview::{PreviewProvider, RealPreviewProvider};
use tgab_web::templates::{FtpsRemotePreviewItem, PreviewItem};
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

/// Fake preview provider returning programmable results and recording calls.
struct FakePreview {
    preview_result: Mutex<(bool, String, Vec<PreviewItem>)>,
    ftps_result: Mutex<(bool, String, Vec<FtpsRemotePreviewItem>)>,
    preview_calls: AtomicUsize,
    ftps_calls: AtomicUsize,
    channel_ids: Mutex<Vec<Option<String>>>,
}

impl FakePreview {
    fn new() -> Self {
        Self {
            preview_result: Mutex::new((true, "Найдено аудио: 0".to_string(), Vec::new())),
            ftps_result: Mutex::new((true, "FTPS preview: 0 entries".to_string(), Vec::new())),
            preview_calls: AtomicUsize::new(0),
            ftps_calls: AtomicUsize::new(0),
            channel_ids: Mutex::new(Vec::new()),
        }
    }

    fn with_preview(&self, ok: bool, message: &str, items: Vec<PreviewItem>) {
        *self.preview_result.lock().expect("preview lock") = (ok, message.to_string(), items);
    }

    fn with_ftps(&self, ok: bool, message: &str, items: Vec<FtpsRemotePreviewItem>) {
        *self.ftps_result.lock().expect("ftps lock") = (ok, message.to_string(), items);
    }

    fn preview_calls(&self) -> usize {
        self.preview_calls.load(Ordering::SeqCst)
    }

    fn ftps_calls(&self) -> usize {
        self.ftps_calls.load(Ordering::SeqCst)
    }

    fn channel_ids(&self) -> Vec<Option<String>> {
        self.channel_ids.lock().expect("channel lock").clone()
    }
}

#[async_trait]
impl PreviewProvider for FakePreview {
    async fn fetch_preview(&self, settings: &Settings) -> (bool, String, Vec<PreviewItem>) {
        self.preview_calls.fetch_add(1, Ordering::SeqCst);
        self.channel_ids
            .lock()
            .expect("channel lock")
            .push(settings.channel_id.clone());
        self.preview_result.lock().expect("preview lock").clone()
    }

    async fn fetch_ftps_preview(
        &self,
        settings: &Settings,
    ) -> (bool, String, Vec<FtpsRemotePreviewItem>) {
        self.ftps_calls.fetch_add(1, Ordering::SeqCst);
        self.channel_ids
            .lock()
            .expect("channel lock")
            .push(settings.channel_id.clone());
        self.ftps_result.lock().expect("ftps lock").clone()
    }
}

fn sample_preview_item() -> PreviewItem {
    PreviewItem {
        index: 1,
        message_id: 42,
        downloaded: true,
        remote_uploaded: false,
        title: "Глава 1".to_string(),
        date: "2026-12-29 10:00".to_string(),
    }
}

fn sample_ftps_item() -> FtpsRemotePreviewItem {
    FtpsRemotePreviewItem {
        scope: "channel".to_string(),
        kind: "file".to_string(),
        name: "Глава 1.mp3".to_string(),
        size: "12345".to_string(),
        modify: "20261229100000".to_string(),
        path: "/uploads/@test/Глава 1.mp3".to_string(),
        list_source: "ftplib:mlsd".to_string(),
    }
}

fn app_with(provider: Arc<FakePreview>, store: Arc<MemoryStore>) -> (Router, Arc<AppState>) {
    let state = Arc::new(AppState::new());
    state.set_proxy_status(true, true, "proxy ok");
    state.set_sftp_status(false, true, "sftp ok");
    state.set_ftps_status(false, true, "ftps ok");
    let deps = AppDeps::new(state.clone(), test_settings())
        .with_settings_store(store)
        .with_preview_provider(provider);
    (router(deps), state)
}

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, String, String) {
    let response = app.clone().oneshot(request).await.expect("router responds");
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
    let body = String::from_utf8(body.to_vec()).expect("body is utf-8");
    (status, content_type, body)
}

async fn post(app: &Router, uri: &str, body: &str) -> (StatusCode, String, String) {
    let request = Request::builder()
        .uri(uri)
        .method("POST")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(body.to_string()))
        .expect("request builds");
    send(app, request).await
}

async fn get(app: &Router, uri: &str) -> (StatusCode, String, String) {
    let request = Request::builder()
        .uri(uri)
        .method("GET")
        .body(Body::empty())
        .expect("request builds");
    send(app, request).await
}

const BASE_FORM: &str = "api_id=12345&api_hash=h&phone=79990000000&download_dir=%2Fdownloads&session_name=user_session&startup_scan_limit=200&download_concurrency=3";

fn preview_form(extra: &str) -> String {
    format!("{BASE_FORM}&channel_id=%40test&{extra}")
}

fn assert_html_ok(status: StatusCode, content_type: &str) {
    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("text/html"),
        "unexpected content-type: {content_type}"
    );
}

const PREVIEW_EMPTY_STATE: &str =
    "Нет данных. Нажмите \"Авторизоваться\" или \"Обновить предпросмотр\".";
const FTPS_PREVIEW_EMPTY_STATE: &str =
    "Нажмите \"Предпросмотр FTPS\", чтобы посмотреть файлы на удаленном каталоге.";

#[tokio::test]
async fn preview_post_renders_rows_and_caches_them() {
    let provider = Arc::new(FakePreview::new());
    provider.with_preview(true, "Найдено аудио: 1", vec![sample_preview_item()]);
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, _state) = app_with(provider.clone(), store.clone());

    let (status, content_type, html) =
        post(&app, "/preview", &preview_form("enable_periodic_checks=on")).await;
    assert_html_ok(status, &content_type);
    assert_eq!(provider.preview_calls(), 1);
    assert_eq!(provider.channel_ids(), vec![Some("@test".to_string())]);

    assert!(
        html.contains("data-index=\"1\""),
        "missing index row: {html}"
    );
    assert!(
        html.contains("data-message-id=\"42\""),
        "missing message id"
    );
    assert!(
        html.contains("data-downloaded=\"1\""),
        "missing downloaded flag"
    );
    assert!(
        html.contains("data-remote-uploaded=\"0\""),
        "missing remote_uploaded flag"
    );
    assert!(html.contains("Глава 1"), "missing title");
    assert!(html.contains("2026-12-29 10:00"), "missing date");
    assert!(
        !html.contains(PREVIEW_EMPTY_STATE),
        "empty-state must be hidden"
    );
    // Legacy combined message: proxy + sftp + ftps + preview.
    assert!(
        html.contains("proxy ok sftp ok ftps ok Найдено аудио: 1"),
        "combined message missing: {html}"
    );
    // Settings persisted plus the ENABLE_PERIODIC_CHECKS flag the legacy
    // handler writes before building settings.
    let saved = store.snapshot();
    assert_eq!(saved.get("API_ID").map(String::as_str), Some("12345"));
    assert_eq!(
        saved.get("ENABLE_PERIODIC_CHECKS").map(String::as_str),
        Some("1")
    );

    // The fetched rows stay cached for subsequent index renders.
    let (status, content_type, index_html) = get(&app, "/").await;
    assert_html_ok(status, &content_type);
    assert!(index_html.contains("data-message-id=\"42\""));
    assert!(!index_html.contains(PREVIEW_EMPTY_STATE));
}

#[tokio::test]
async fn preview_post_failure_clears_cached_rows_and_shows_empty_state() {
    let provider = Arc::new(FakePreview::new());
    provider.with_preview(true, "Найдено аудио: 1", vec![sample_preview_item()]);
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, _state) = app_with(provider.clone(), store.clone());

    let (status, content_type, _) =
        post(&app, "/preview", &preview_form("enable_periodic_checks=1")).await;
    assert_html_ok(status, &content_type);

    provider.with_preview(
        false,
        "Ошибка предпросмотра: boom",
        vec![sample_preview_item()],
    );
    let (status, content_type, html) = post(&app, "/preview", &preview_form("")).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("Ошибка предпросмотра: boom"));
    assert!(
        html.contains(PREVIEW_EMPTY_STATE),
        "empty-state should show"
    );
    assert!(
        !html.contains("data-message-id=\"42\""),
        "stale rows must be cleared"
    );
    // Without the checkbox flag the legacy handler stores False.
    assert_eq!(
        store
            .snapshot()
            .get("ENABLE_PERIODIC_CHECKS")
            .map(String::as_str),
        Some("0")
    );

    let (status, content_type, index_html) = get(&app, "/").await;
    assert_html_ok(status, &content_type);
    assert!(index_html.contains(PREVIEW_EMPTY_STATE));
    assert!(!index_html.contains("data-message-id=\"42\""));
}

#[tokio::test]
async fn preview_post_success_with_no_items_shows_empty_state() {
    let provider = Arc::new(FakePreview::new());
    provider.with_preview(true, "Найдено аудио: 0", Vec::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, _state) = app_with(provider.clone(), store);

    let (status, content_type, html) = post(&app, "/preview", &preview_form("")).await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("Найдено аудио: 0"));
    assert!(html.contains(PREVIEW_EMPTY_STATE));
}

#[tokio::test]
async fn preview_post_validation_error_renders_form_without_calling_provider() {
    let provider = Arc::new(FakePreview::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, _state) = app_with(provider.clone(), store.clone());

    let (status, content_type, html) = post(
        &app,
        "/preview",
        "api_id=&api_hash=x&phone=%2B1&channel_id=%40test",
    )
    .await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("Заполните API_ID, API_HASH и PHONE."));
    assert_eq!(provider.preview_calls(), 0);
    assert!(
        store.snapshot().is_empty(),
        "validation error must not persist"
    );

    let (status, content_type, html) = post(
        &app,
        "/preview",
        "api_id=12345&api_hash=x&phone=%2B1&channel_id=",
    )
    .await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("Заполните CHANNEL_ID."));
    assert_eq!(provider.preview_calls(), 0);
}

#[tokio::test]
async fn preview_ftps_post_renders_rows_meta_and_caches_them() {
    let provider = Arc::new(FakePreview::new());
    provider.with_ftps(
        true,
        "FTPS preview: 1 entries from /uploads/@test",
        vec![sample_ftps_item()],
    );
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, _state) = app_with(provider.clone(), store.clone());

    // `/preview_ftps` does not require a channel (legacy require_channel=False).
    let body = format!("{BASE_FORM}&enable_periodic_checks=on");
    let (status, content_type, html) = post(&app, "/preview_ftps", &body).await;
    assert_html_ok(status, &content_type);
    assert_eq!(provider.ftps_calls(), 1);
    assert_eq!(provider.channel_ids(), vec![None]);

    assert!(html.contains(">channel<"), "missing scope cell: {html}");
    assert!(html.contains(">file<"), "missing type cell");
    assert!(html.contains("Глава 1.mp3"), "missing name");
    assert!(html.contains("12345"), "missing size");
    assert!(html.contains("20261229100000"), "missing modify");
    assert!(html.contains("/uploads/@test/Глава 1.mp3"), "missing path");
    assert!(html.contains("ftplib:mlsd"), "missing list_source");
    assert!(html.contains("FTPS preview: 1 entries from /uploads/@test"));
    assert!(html.contains("id=\"remote-preview-meta\""));
    assert!(!html.contains(FTPS_PREVIEW_EMPTY_STATE));
    assert_eq!(
        store
            .snapshot()
            .get("ENABLE_PERIODIC_CHECKS")
            .map(String::as_str),
        Some("1")
    );

    // Cached for GET /.
    let (status, content_type, index_html) = get(&app, "/").await;
    assert_html_ok(status, &content_type);
    assert!(index_html.contains("Глава 1.mp3"));
    assert!(index_html.contains("FTPS preview: 1 entries from /uploads/@test"));
    assert!(!index_html.contains(FTPS_PREVIEW_EMPTY_STATE));
}

#[tokio::test]
async fn preview_ftps_post_failure_clears_rows_but_keeps_meta_message() {
    let provider = Arc::new(FakePreview::new());
    provider.with_ftps(
        true,
        "FTPS preview: 1 entries from /uploads",
        vec![sample_ftps_item()],
    );
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, _state) = app_with(provider.clone(), store);

    let (status, content_type, _) = post(
        &app,
        "/preview_ftps",
        &format!("{BASE_FORM}&enable_periodic_checks=0"),
    )
    .await;
    assert_html_ok(status, &content_type);

    provider.with_ftps(false, "FTPS preview error: boom", vec![sample_ftps_item()]);
    let (status, content_type, html) = post(
        &app,
        "/preview_ftps",
        &format!("{BASE_FORM}&enable_periodic_checks=0"),
    )
    .await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("FTPS preview error: boom"));
    assert!(html.contains(FTPS_PREVIEW_EMPTY_STATE));
    assert!(
        !html.contains("Глава 1.mp3"),
        "stale remote rows must be cleared"
    );

    let (status, content_type, index_html) = get(&app, "/").await;
    assert_html_ok(status, &content_type);
    assert!(index_html.contains("FTPS preview error: boom"));
    assert!(index_html.contains(FTPS_PREVIEW_EMPTY_STATE));
    assert!(!index_html.contains("Глава 1.mp3"));
}

#[tokio::test]
async fn preview_ftps_post_validation_error_renders_form() {
    let provider = Arc::new(FakePreview::new());
    let store = Arc::new(MemoryStore::new(&[]));
    let (app, _state) = app_with(provider.clone(), store);

    let (status, content_type, html) =
        post(&app, "/preview_ftps", "api_id=&api_hash=x&phone=%2B1").await;
    assert_html_ok(status, &content_type);
    assert!(html.contains("Заполните API_ID, API_HASH и PHONE."));
    assert_eq!(provider.ftps_calls(), 0);
}

#[tokio::test]
async fn real_preview_provider_reports_disabled_ftps_and_missing_credentials() {
    let provider = RealPreviewProvider::new();

    let (ok, message, rows) = provider.fetch_ftps_preview(&test_settings()).await;
    assert!(!ok);
    assert_eq!(message, "FTPS не используется.");
    assert!(rows.is_empty());

    let mut settings = test_settings();
    settings.api_id = None;
    settings.api_hash = None;
    // When built-in credentials are compiled in, the provider would try to
    // connect; skip this branch in that case.
    if tgab_telegram::credentials::try_resolve(None, None).is_err() {
        let (ok, message, rows) = provider.fetch_preview(&settings).await;
        assert!(!ok);
        assert!(
            message.starts_with("Ошибка предпросмотра: "),
            "unexpected message: {message}"
        );
        assert!(rows.is_empty());
    }
}
