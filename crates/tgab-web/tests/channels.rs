//! T7.6b — channel management HTTP endpoint tests.
//!
//! Covers `POST /channels_status`, `/channels_delete`,
//! `/channels_preferences_update` and `/suggest_new_range` against the ported
//! legacy contract in `legacy-python/src/web/routes_basic.py:156-273`:
//! status codes, JSON bodies, persistence side effects and the gateway /
//! preview dependency paths.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Result, bail};
use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tgab_app::state::AppState;
use tgab_config::{ProxyConfig, Settings};
use tgab_store::channel_state_repo::ChannelStateRepo;
use tgab_store::downloads_repo::DownloadsRepo;
use tgab_store::listing_cache_repo::{CacheEntry, ListingCacheRepo};
use tgab_store::models::ChannelStateRow;
use tgab_store::preferences_repo::{PreferenceFlags, PreferencesRepo};
use tgab_store::remote_uploads_repo::RemoteUploadsRepo;
use tgab_store::test_support::TestDb;
use tgab_telegram::gateway::{AudioMessage, LoginToken, QrPoll, TelegramGateway};
use tgab_web::forms::SettingsStore;
use tgab_web::preview::PreviewProvider;
use tgab_web::templates::{FtpsRemotePreviewItem, PreviewItem};
use tgab_web::{AppDeps, router};
use tower::ServiceExt;

// ── Support ──────────────────────────────────────────────────────────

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

#[derive(Default)]
struct MemoryStore {
    values: Mutex<BTreeMap<String, String>>,
}

impl MemoryStore {
    fn new(pairs: &[(&str, &str)]) -> Self {
        Self {
            values: Mutex::new(
                pairs
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                    .collect(),
            ),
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

/// Saved settings form rows (credentials + channel) used by the handlers that
/// build `Settings` from the saved form merged with the submitted body.
fn base_saved(channel_id: &'static str) -> Vec<(&'static str, &'static str)> {
    vec![
        ("API_ID", "12345"),
        ("API_HASH", "h"),
        ("PHONE", "79990000000"),
        ("CHANNEL_ID", channel_id),
        ("DOWNLOAD_DIR", "/downloads"),
        ("SESSION_NAME", "user_session"),
        ("STARTUP_SCAN_LIMIT", "200"),
        ("DOWNLOAD_CONCURRENCY", "3"),
    ]
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ListAudioCall {
    channel_ref: String,
    after_id: i32,
    limit: usize,
}

enum GatewayReply {
    Messages(Vec<AudioMessage>),
    Error(String),
}

struct FakeGateway {
    authorized: bool,
    replies: Mutex<HashMap<String, GatewayReply>>,
    calls: Mutex<Vec<ListAudioCall>>,
}

impl FakeGateway {
    fn new(authorized: bool) -> Self {
        Self {
            authorized,
            replies: Mutex::new(HashMap::new()),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn with_messages(self, channel_ref: &str, messages: Vec<AudioMessage>) -> Self {
        self.replies
            .lock()
            .unwrap()
            .insert(channel_ref.to_string(), GatewayReply::Messages(messages));
        self
    }

    fn with_error(self, channel_ref: &str, message: &str) -> Self {
        self.replies.lock().unwrap().insert(
            channel_ref.to_string(),
            GatewayReply::Error(message.to_string()),
        );
        self
    }

    fn calls(&self) -> Vec<ListAudioCall> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl TelegramGateway for FakeGateway {
    async fn qr_start(&self) -> Result<LoginToken> {
        bail!("qr_start is not used by channel route tests")
    }

    async fn qr_poll(&self, _token: &LoginToken) -> Result<QrPoll> {
        bail!("qr_poll is not used by channel route tests")
    }

    async fn submit_password(&self, _password: &str) -> Result<()> {
        bail!("submit_password is not used by channel route tests")
    }

    async fn is_authorized(&self) -> Result<bool> {
        Ok(self.authorized)
    }

    async fn list_audio(
        &self,
        channel_ref: &str,
        after_id: i32,
        limit: usize,
    ) -> Result<Vec<AudioMessage>> {
        self.calls.lock().unwrap().push(ListAudioCall {
            channel_ref: channel_ref.to_string(),
            after_id,
            limit,
        });
        match self.replies.lock().unwrap().get(channel_ref) {
            Some(GatewayReply::Messages(messages)) => Ok(messages.clone()),
            Some(GatewayReply::Error(message)) => bail!("{message}"),
            None => Ok(Vec::new()),
        }
    }

    async fn download(
        &self,
        _message: &AudioMessage,
        _dest_path: &std::path::Path,
        _progress: &(dyn Fn(u64, u64) + Send + Sync),
    ) -> Result<()> {
        bail!("download is not used by channel route tests")
    }
}

struct FakePreview {
    result: Mutex<(bool, String, Vec<PreviewItem>)>,
    calls: AtomicUsize,
}

impl FakePreview {
    fn new() -> Self {
        Self {
            result: Mutex::new((true, "Найдено аудио: 0".to_string(), Vec::new())),
            calls: AtomicUsize::new(0),
        }
    }

    fn with_items(&self, ok: bool, message: &str, items: Vec<PreviewItem>) {
        *self.result.lock().unwrap() = (ok, message.to_string(), items);
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl PreviewProvider for FakePreview {
    async fn fetch_preview(&self, _settings: &Settings) -> (bool, String, Vec<PreviewItem>) {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.result.lock().unwrap().clone()
    }

    async fn fetch_ftps_preview(
        &self,
        _settings: &Settings,
    ) -> (bool, String, Vec<FtpsRemotePreviewItem>) {
        (true, "FTPS preview: 0 entries".to_string(), Vec::new())
    }
}

struct Harness {
    app: Router,
    db: TestDb,
    store: Arc<MemoryStore>,
    gateway: Arc<FakeGateway>,
    preview: Arc<FakePreview>,
    state: Arc<AppState>,
}

async fn harness_with(
    saved: &[(&str, &str)],
    gateway: Arc<FakeGateway>,
    preview: Arc<FakePreview>,
    seed_cache: Vec<PreviewItem>,
) -> Harness {
    let db = TestDb::new().await;
    let store = Arc::new(MemoryStore::new(saved));
    let state = Arc::new(AppState::new());
    let deps = AppDeps::new(state.clone(), test_settings())
        .with_db(db.db().clone())
        .with_settings_store(store.clone())
        .with_telegram_gateway(gateway.clone())
        .with_preview_provider(preview.clone());
    if !seed_cache.is_empty() {
        deps.preview_cache.set_preview(seed_cache);
    }
    let app = router(deps);
    Harness {
        app,
        db,
        store,
        gateway,
        preview,
        state,
    }
}

async fn harness(saved: &[(&str, &str)]) -> Harness {
    harness_with(
        saved,
        Arc::new(FakeGateway::new(true)),
        Arc::new(FakePreview::new()),
        Vec::new(),
    )
    .await
}

fn audio(channel_id: i64, message_id: i32) -> AudioMessage {
    AudioMessage {
        channel_id,
        message_id,
        file_name: format!("{message_id}.ogg"),
        size: 1,
        mime: None,
        date: Utc::now(),
    }
}

fn flags(
    check_new: bool,
    auto_download: bool,
    auto_sftp: bool,
    auto_ftps: bool,
    cleanup_local: bool,
) -> PreferenceFlags {
    PreferenceFlags {
        check_new,
        auto_download,
        auto_sftp,
        auto_ftps,
        cleanup_local,
    }
}

async fn seed_pref(
    db: &tgab_store::Db,
    channel_ref: &str,
    channel_id: i64,
    title: &str,
    pref_flags: PreferenceFlags,
) {
    PreferencesRepo::new(db)
        .upsert_pref(channel_ref, channel_id, title, pref_flags)
        .await
        .unwrap();
}

async fn seed_state(
    states: &ChannelStateRepo,
    channel_id: i64,
    channel_ref: &str,
    last_message_id: i64,
    last_file_path: Option<&str>,
) {
    states
        .upsert(&ChannelStateRow {
            channel_id,
            channel_ref: Some(channel_ref.to_string()),
            channel_title: Some("Книга".to_string()),
            download_folder: None,
            last_message_id,
            last_file_path: last_file_path.map(str::to_string),
            updated_at: Utc::now(),
        })
        .await
        .unwrap();
}

fn preview_item(index: i64, message_id: i64, title: &str) -> PreviewItem {
    PreviewItem {
        index,
        message_id,
        downloaded: false,
        remote_uploaded: false,
        title: title.to_string(),
        date: "2026-12-29 10:00".to_string(),
    }
}

async fn post_json(app: &Router, uri: &str, body: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .uri(uri)
        .method("POST")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(body.to_string()))
        .expect("request builds");
    let response = app.clone().oneshot(request).await.expect("router responds");
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(
        content_type.starts_with("application/json"),
        "unexpected content-type: {content_type}"
    );
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    let json: Value = serde_json::from_slice(&body).expect("body is JSON");
    (status, json)
}

// ── POST /channels_status ────────────────────────────────────────────

#[tokio::test]
async fn channels_status_cached_lists_saved_channels_without_gateway() {
    let h = harness(&[]).await;
    seed_pref(
        h.db.db(),
        "@book",
        -100555,
        "Книга",
        flags(true, false, false, false, false),
    )
    .await;
    seed_state(
        &ChannelStateRepo::new(h.db.db()),
        -100555,
        "@book",
        50,
        Some("/downloads/book/50.ogg"),
    )
    .await;

    let (status, json) = post_json(
        &h.app,
        "/channels_status",
        "enable_periodic_checks=1&refresh=0",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["ok"], json!(true));
    assert_eq!(json["message"], json!("Каналов в истории: 1 (кэш)"));
    let items = json["items"].as_array().expect("items array");
    assert_eq!(items.len(), 1);
    let item = items[0].as_object().expect("item object");
    assert_eq!(item.len(), 16, "legacy item shape has 16 keys");
    assert_eq!(item["channel_id"], json!(-100555));
    assert_eq!(item["channel_ref"], json!("@book"));
    assert_eq!(item["channel_title"], json!("Книга"));
    assert_eq!(item["check_new"], json!(true));
    assert_eq!(item["auto_download"], json!(false));
    assert_eq!(item["last_message_id"], json!(50));
    assert_eq!(item["last_file_path"], json!("/downloads/book/50.ogg"));
    assert_eq!(item["has_new_audio"], json!(false));
    assert_eq!(item["status"], json!("Нет новых аудио"));
    assert_eq!(item["last_error"], json!(""));
    assert_eq!(item["last_checked_at"], json!(""));
    assert!(
        item["updated_at"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
    );
    assert!(
        h.gateway.calls().is_empty(),
        "cached status must not call the gateway"
    );
    assert_eq!(
        h.store
            .snapshot()
            .get("ENABLE_PERIODIC_CHECKS")
            .map(String::as_str),
        Some("1")
    );
}

#[tokio::test]
async fn channels_status_cached_empty_history_reports_missing_channels() {
    let h = harness(&[]).await;

    let (status, json) = post_json(&h.app, "/channels_status", "refresh=0").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({"ok": true, "message": "Сохраненные каналы отсутствуют.", "items": []})
    );
    assert_eq!(
        h.store
            .snapshot()
            .get("ENABLE_PERIODIC_CHECKS")
            .map(String::as_str),
        Some("0"),
        "an omitted checkbox stores 0"
    );
}

#[tokio::test]
async fn channels_status_refresh_reports_new_audio_and_persists_check() {
    let gateway = Arc::new(
        FakeGateway::new(true).with_messages("@book", vec![audio(-100777, 42), audio(-100777, 41)]),
    );
    let h = harness_with(
        &base_saved("@book"),
        gateway,
        Arc::new(FakePreview::new()),
        Vec::new(),
    )
    .await;
    seed_pref(
        h.db.db(),
        "@book",
        0,
        "Книга",
        flags(true, false, false, false, false),
    )
    .await;
    seed_state(
        &ChannelStateRepo::new(h.db.db()),
        777,
        "@book",
        40,
        Some("/downloads/book/40.ogg"),
    )
    .await;

    let (status, json) = post_json(
        &h.app,
        "/channels_status",
        "enable_periodic_checks=1&refresh=1",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["ok"], json!(true));
    assert_eq!(json["message"], json!("Проверено каналов: 1"));
    let item = &json["items"][0];
    assert_eq!(item["channel_id"], json!(-100777));
    assert_eq!(item["channel_ref"], json!("-100777"));
    assert_eq!(item["channel_title"], json!("Книга"));
    assert_eq!(item["latest_audio_id"], json!(42));
    assert_eq!(item["last_message_id"], json!(40));
    assert_eq!(item["has_new_audio"], json!(true));
    assert_eq!(item["status"], json!("Есть новые аудио"));

    let calls = h.gateway.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].channel_ref, "@book");
    assert_eq!(calls[0].limit, 200);

    // The check persists the canonical ref and the marked status.
    let prefs = PreferencesRepo::new(h.db.db());
    let canonical = prefs.get("-100777").await.unwrap().expect("canonical row");
    assert!(canonical.has_new_audio);
    assert_eq!(canonical.latest_audio_id, 42);
    assert_eq!(canonical.channel_id, Some(-100777));
    assert_eq!(
        h.store
            .snapshot()
            .get("ENABLE_PERIODIC_CHECKS")
            .map(String::as_str),
        Some("1")
    );
}

#[tokio::test]
async fn channels_status_refresh_unauthorized_marks_items() {
    let gateway = Arc::new(FakeGateway::new(false));
    let h = harness_with(
        &base_saved("@book"),
        gateway,
        Arc::new(FakePreview::new()),
        Vec::new(),
    )
    .await;
    seed_pref(
        h.db.db(),
        "@book",
        777,
        "Книга",
        flags(true, false, false, false, false),
    )
    .await;

    let (status, json) = post_json(&h.app, "/channels_status", "refresh=1").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["ok"], json!(false));
    assert_eq!(
        json["message"],
        json!("Сессия не авторизована. Сначала нажмите Авторизоваться.")
    );
    let item = &json["items"][0];
    assert_eq!(item["channel_ref"], json!("@book"));
    assert_eq!(item["status"], json!("Требуется авторизация"));
    assert_eq!(item["has_new_audio"], json!(false));
    assert!(
        h.gateway.calls().is_empty(),
        "unauthorized session must not scan channels"
    );
}

#[tokio::test]
async fn channels_status_refresh_worker_busy_falls_back_to_cached() {
    let gateway = Arc::new(FakeGateway::new(true).with_messages("@book", vec![audio(-100777, 42)]));
    let h = harness_with(
        &base_saved("@book"),
        gateway,
        Arc::new(FakePreview::new()),
        Vec::new(),
    )
    .await;
    seed_pref(
        h.db.db(),
        "@book",
        777,
        "Книга",
        flags(true, false, false, false, false),
    )
    .await;
    PreferencesRepo::new(h.db.db())
        .mark_checked("@book", true, 40)
        .await
        .unwrap();
    h.state.begin_run();

    let (status, json) = post_json(&h.app, "/channels_status", "refresh=1").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["ok"], json!(true));
    assert_eq!(
        json["message"],
        json!("Проверка каналов отложена: идёт активное скачивание.")
    );
    assert_eq!(json["items"][0]["status"], json!("Есть новые аудио"));
    assert!(
        h.gateway.calls().is_empty(),
        "busy worker must skip the gateway"
    );
}

#[tokio::test]
async fn channels_status_refresh_validation_error_returns_400_and_keeps_toggle() {
    let h = harness(&[]).await;

    let (status, json) = post_json(
        &h.app,
        "/channels_status",
        "enable_periodic_checks=1&refresh=1",
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        json,
        json!({
            "ok": false,
            "message": "Заполните API_ID, API_HASH и PHONE.",
            "items": []
        })
    );
    assert_eq!(
        h.store
            .snapshot()
            .get("ENABLE_PERIODIC_CHECKS")
            .map(String::as_str),
        Some("1"),
        "the periodic toggle is stored before settings validation"
    );
}

// ── POST /channels_delete ────────────────────────────────────────────

#[tokio::test]
async fn channels_delete_removes_every_trace_of_the_channel() {
    let h = harness(&[]).await;
    let db = h.db.db();
    let prefs = PreferencesRepo::new(db);
    let states = ChannelStateRepo::new(db);
    let downloads = DownloadsRepo::new(db);
    let uploads = RemoteUploadsRepo::new(db);

    // Channel resolved through channel_state.channel_ref (777).
    seed_pref(
        db,
        "@book",
        777,
        "Книга",
        flags(true, false, false, false, false),
    )
    .await;
    seed_state(&states, 777, "@book", 10, None).await;
    ListingCacheRepo::new(db)
        .replace_for(
            "@book",
            "ftps",
            &[CacheEntry {
                name: "a.mp3".to_string(),
                path: "/remote/a.mp3".to_string(),
                item_type: Some("file".to_string()),
                item_size: None,
            }],
        )
        .await
        .unwrap();
    downloads
        .mark_downloaded(777, 10, "/d/a.mp3")
        .await
        .unwrap();
    uploads
        .record(777, 10, "sftp", "/remote/a.mp3")
        .await
        .unwrap();

    // Channel resolved through channel_preferences only (555, no state row).
    seed_pref(db, "@prefonly", 555, "Pref", PreferenceFlags::default()).await;
    downloads.mark_downloaded(555, 5, "/d/c.mp3").await.unwrap();
    uploads
        .record(555, 5, "sftp", "/remote/c.mp3")
        .await
        .unwrap();

    // Unrelated channel data that must survive (888).
    seed_pref(db, "@other", 888, "Other", PreferenceFlags::default()).await;
    downloads
        .mark_downloaded(888, 10, "/d/b.mp3")
        .await
        .unwrap();
    uploads
        .record(888, 10, "sftp", "/remote/b.mp3")
        .await
        .unwrap();

    let (status, json) = post_json(&h.app, "/channels_delete", "channel_ref=%40book").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({"ok": true, "message": "Канал удален из истории: @book"})
    );
    assert!(prefs.get("@book").await.unwrap().is_none());
    assert!(states.get(777).await.unwrap().is_none());
    assert!(
        ListingCacheRepo::new(db)
            .list("@book", "ftps")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(downloads.list_for_channel(777).await.unwrap().is_empty());
    assert!(uploads.list(777).await.unwrap().is_empty());
    assert_eq!(downloads.list_for_channel(888).await.unwrap().len(), 1);
    assert_eq!(uploads.list(888).await.unwrap().len(), 1);

    let (status, json) = post_json(&h.app, "/channels_delete", "channel_ref=%40prefonly").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({"ok": true, "message": "Канал удален из истории: @prefonly"})
    );
    assert!(prefs.get("@prefonly").await.unwrap().is_none());
    assert!(downloads.list_for_channel(555).await.unwrap().is_empty());
    assert!(uploads.list(555).await.unwrap().is_empty());
    assert_eq!(downloads.list_for_channel(888).await.unwrap().len(), 1);
    assert_eq!(uploads.list(888).await.unwrap().len(), 1);

    // Deleting an unknown ref is a successful no-op.
    let (status, json) = post_json(&h.app, "/channels_delete", "channel_ref=missing").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({"ok": true, "message": "Канал удален из истории: missing"})
    );
    assert!(prefs.get("@other").await.unwrap().is_some());
}

#[tokio::test]
async fn channels_delete_blank_ref_returns_400() {
    let h = harness(&[]).await;

    for body in ["channel_ref=%20%20", "channel_ref=", ""] {
        let (status, json) = post_json(&h.app, "/channels_delete", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body:?}");
        assert_eq!(
            json,
            json!({"ok": false, "message": "channel_ref is required"}),
            "body: {body:?}"
        );
    }
}

// ── POST /channels_preferences_update ────────────────────────────────

#[tokio::test]
async fn channels_preferences_update_saves_flags_and_cleanup_settings() {
    let h = harness(&base_saved("@test")).await;

    let (status, json) = post_json(
        &h.app,
        "/channels_preferences_update",
        "enable_periodic_checks=1&channel_ref=%40book&channel_id=777\
         &channel_title=%D0%9A%D0%BD%D0%B8%D0%B3%D0%B0\
         &check_new=1&auto_download=1&auto_sftp=1&auto_ftps=0&cleanup_local=1",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({"ok": true, "message": "Настройки канала сохранены."})
    );
    let prefs = PreferencesRepo::new(h.db.db());
    let row = prefs.get("@book").await.unwrap().expect("saved preference");
    assert_eq!(row.channel_id, Some(777));
    assert_eq!(row.channel_title.as_deref(), Some("Книга"));
    assert!(row.check_new);
    assert!(row.auto_download);
    assert!(row.auto_sftp);
    assert!(!row.auto_ftps);
    assert!(row.cleanup_local);

    let saved = h.store.snapshot();
    assert_eq!(
        saved.get("CLEANUP_LOCAL_AFTER_SFTP").map(String::as_str),
        Some("1")
    );
    assert_eq!(
        saved.get("CLEANUP_LOCAL_AFTER_FTPS").map(String::as_str),
        Some("1")
    );
    assert_eq!(
        saved.get("ENABLE_PERIODIC_CHECKS").map(String::as_str),
        Some("1")
    );
    assert_eq!(saved.get("API_ID").map(String::as_str), Some("12345"));
    assert_eq!(saved.get("PHONE").map(String::as_str), Some("79990000000"));
    // Legacy `_form_from_request` reads the submitted `channel_id` field, so
    // the numeric channel id is what `store_settings` writes to CHANNEL_ID.
    assert_eq!(saved.get("CHANNEL_ID").map(String::as_str), Some("777"));

    // Turning cleanup off clears both legacy settings keys and the flags.
    let (status, json) = post_json(
        &h.app,
        "/channels_preferences_update",
        "enable_periodic_checks=&channel_ref=%40book&channel_id=777&channel_title=\
         &check_new=0&auto_download=0&auto_sftp=0&auto_ftps=0&cleanup_local=0",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({"ok": true, "message": "Настройки канала сохранены."})
    );
    let row = prefs
        .get("@book")
        .await
        .unwrap()
        .expect("updated preference");
    assert_eq!(row.channel_title.as_deref(), Some("@book"));
    assert!(!row.check_new);
    assert!(!row.auto_download);
    assert!(!row.auto_sftp);
    assert!(!row.auto_ftps);
    assert!(!row.cleanup_local);
    let saved = h.store.snapshot();
    assert_eq!(
        saved.get("CLEANUP_LOCAL_AFTER_SFTP").map(String::as_str),
        Some("0")
    );
    assert_eq!(
        saved.get("CLEANUP_LOCAL_AFTER_FTPS").map(String::as_str),
        Some("0")
    );
    assert_eq!(
        saved.get("ENABLE_PERIODIC_CHECKS").map(String::as_str),
        Some("0")
    );
}

#[tokio::test]
async fn channels_preferences_update_rejects_validation_errors_and_blank_ref() {
    // Missing credentials: validation error before touching the preferences.
    let h = harness(&[]).await;
    let (status, json) = post_json(
        &h.app,
        "/channels_preferences_update",
        "channel_ref=%40book&check_new=1",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        json,
        json!({"ok": false, "message": "Заполните API_ID, API_HASH и PHONE."})
    );
    assert!(
        PreferencesRepo::new(h.db.db())
            .list()
            .await
            .unwrap()
            .is_empty()
    );

    // Valid settings but blank channel_ref: 400 after the settings build, and
    // the periodic toggle persists before validation like legacy.
    let h = harness(&base_saved("@test")).await;
    let (status, json) = post_json(
        &h.app,
        "/channels_preferences_update",
        "enable_periodic_checks=1&channel_ref=%20%20&check_new=1",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        json,
        json!({"ok": false, "message": "channel_ref is required"})
    );
    assert!(
        PreferencesRepo::new(h.db.db())
            .list()
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        h.store
            .snapshot()
            .get("ENABLE_PERIODIC_CHECKS")
            .map(String::as_str),
        Some("1")
    );
}

// ── POST /suggest_new_range ──────────────────────────────────────────

#[tokio::test]
async fn suggest_new_range_validation_error_returns_400() {
    let h = harness(&[]).await;

    let (status, json) = post_json(&h.app, "/suggest_new_range", "channel_id=%40book").await;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        json,
        json!({"ok": false, "message": "Заполните API_ID, API_HASH и PHONE."})
    );
}

#[tokio::test]
async fn suggest_new_range_without_channel_returns_channel_required() {
    let h = harness(&base_saved("")).await;

    let (status, json) = post_json(&h.app, "/suggest_new_range", "").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({
            "ok": false,
            "message": "Укажите CHANNEL_ID.",
            "from_index": "",
            "to_index": "",
            "has_new": false,
            "last_downloaded_id": 0
        })
    );
    assert_eq!(h.preview.calls(), 0);
}

#[tokio::test]
async fn suggest_new_range_without_preview_fetches_then_reports_missing_preview() {
    let preview = Arc::new(FakePreview::new());
    let h = harness_with(
        &base_saved("@book"),
        Arc::new(FakeGateway::new(true)),
        preview.clone(),
        Vec::new(),
    )
    .await;

    let (status, json) = post_json(&h.app, "/suggest_new_range", "").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({
            "ok": false,
            "message": "Нет данных предпросмотра. Нажмите Обновить предпросмотр.",
            "from_index": "",
            "to_index": "",
            "has_new": false,
            "last_downloaded_id": 0
        })
    );
    assert_eq!(
        h.preview.calls(),
        1,
        "empty cache triggers one preview fetch"
    );

    // A failing preview also ends with the legacy no-preview response and an
    // empty cache (stale rows cleared).
    preview.with_items(
        false,
        "Ошибка предпросмотра: boom",
        vec![preview_item(1, 42, "Глава 1")],
    );
    let (status, json) = post_json(&h.app, "/suggest_new_range", "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["ok"], json!(false));
    assert_eq!(
        json["message"],
        json!("Нет данных предпросмотра. Нажмите Обновить предпросмотр.")
    );
    assert_eq!(h.preview.calls(), 2);
}

#[tokio::test]
async fn suggest_new_range_reports_no_new_chapters_from_cached_preview() {
    let seeded = vec![
        preview_item(1, 100, "Глава 1"),
        preview_item(2, 90, "Глава 2"),
    ];
    let h = harness_with(
        &base_saved("@book"),
        Arc::new(FakeGateway::new(true)),
        Arc::new(FakePreview::new()),
        seeded,
    )
    .await;
    seed_state(&ChannelStateRepo::new(h.db.db()), 777, "@book", 100, None).await;

    let (status, json) = post_json(&h.app, "/suggest_new_range", "").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({
            "ok": true,
            "message": "Новых глав не найдено.",
            "from_index": "",
            "to_index": "",
            "has_new": false,
            "last_downloaded_id": 100
        })
    );
    assert_eq!(h.preview.calls(), 0, "cached preview must be used");
}

#[tokio::test]
async fn suggest_new_range_fetches_preview_once_and_returns_new_range() {
    let preview = Arc::new(FakePreview::new());
    preview.with_items(
        true,
        "Найдено аудио: 4",
        vec![
            preview_item(1, 10, "Глава 1"),
            preview_item(2, 20, "Глава 2"),
            preview_item(3, 30, "Глава 3"),
            preview_item(4, 40, "Глава 4"),
        ],
    );
    let h = harness_with(
        &base_saved("@book"),
        Arc::new(FakeGateway::new(true)),
        preview,
        Vec::new(),
    )
    .await;
    seed_state(&ChannelStateRepo::new(h.db.db()), 777, "@book", 15, None).await;

    let expected = json!({
        "ok": true,
        "message": "Диапазон новых глав определен.",
        "from_index": "2",
        "to_index": "4",
        "has_new": true,
        "last_downloaded_id": 15
    });
    let (status, json) = post_json(&h.app, "/suggest_new_range", "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json, expected);
    assert_eq!(h.preview.calls(), 1);

    // The fetched rows are cached for subsequent requests.
    let (status, json) = post_json(&h.app, "/suggest_new_range", "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json, expected);
    assert_eq!(h.preview.calls(), 1);
}

#[tokio::test]
async fn suggest_new_range_uses_channel_id_downloads_when_state_cursor_empty() {
    let seeded = vec![
        preview_item(1, 20, "Глава 1"),
        preview_item(2, 35, "Глава 2"),
    ];
    let h = harness_with(
        &base_saved("@book"),
        Arc::new(FakeGateway::new(true)),
        Arc::new(FakePreview::new()),
        seeded,
    )
    .await;
    seed_state(&ChannelStateRepo::new(h.db.db()), 777, "@book", 0, None).await;
    let downloads = DownloadsRepo::new(h.db.db());
    downloads
        .mark_downloaded(777, 25, "/d/25.ogg")
        .await
        .unwrap();
    downloads
        .mark_downloaded(777, 30, "/d/30.ogg")
        .await
        .unwrap();

    let (status, json) = post_json(&h.app, "/suggest_new_range", "").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({
            "ok": true,
            "message": "Диапазон новых глав определен.",
            "from_index": "2",
            "to_index": "2",
            "has_new": true,
            "last_downloaded_id": 30
        })
    );
}

#[tokio::test]
async fn suggest_new_range_gateway_fallback_resolves_peer_id_and_reports_errors() {
    // Gateway fallback: no state row for the ref, the gateway reveals the
    // channel id 888 whose downloads hold the cursor.
    let seeded = vec![
        preview_item(1, 40, "Глава 1"),
        preview_item(2, 60, "Глава 2"),
    ];
    let gateway = Arc::new(FakeGateway::new(true).with_messages("@book", vec![audio(888, 1)]));
    let h = harness_with(
        &base_saved("@book"),
        gateway,
        Arc::new(FakePreview::new()),
        seeded.clone(),
    )
    .await;
    DownloadsRepo::new(h.db.db())
        .mark_downloaded(888, 50, "/d/50.ogg")
        .await
        .unwrap();

    let (status, json) = post_json(&h.app, "/suggest_new_range", "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({
            "ok": true,
            "message": "Диапазон новых глав определен.",
            "from_index": "2",
            "to_index": "2",
            "has_new": true,
            "last_downloaded_id": 50
        })
    );
    let calls = h.gateway.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].channel_ref, "@book");

    // Gateway failure surfaces as the legacy 200 error payload.
    let gateway = Arc::new(FakeGateway::new(true).with_error("@book", "network down"));
    let h = harness_with(
        &base_saved("@book"),
        gateway,
        Arc::new(FakePreview::new()),
        seeded,
    )
    .await;
    let (status, json) = post_json(&h.app, "/suggest_new_range", "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({
            "ok": false,
            "message": "Не удалось вычислить диапазон новых: network down"
        })
    );
}
