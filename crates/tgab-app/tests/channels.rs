//! Channel management tests (T7.6), porting `legacy-python/tests/test_channels.py`
//! to the Rust app layer plus coverage for the preference-update and
//! suggest-range helpers behind the `/channels_*` / `/suggest_new_range`
//! endpoints.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

use anyhow::{Result, bail};
use async_trait::async_trait;
use chrono::{Local, TimeDelta, Utc};
use tgab_app::channels::{
    CHANNEL_REF_REQUIRED_MESSAGE, ChannelPreferencesUpdate, ChannelStatusOptions,
    PREFERENCES_SAVED_MESSAGE, PreviewEntry, WORKER_BUSY_MESSAGE, channels_delete,
    collect_saved_channels_cached, collect_saved_channels_status,
    effective_last_downloaded_message_id, is_check_due, latest_audio_message_id, parse_db_time,
    suggest_new_range, update_channel_preferences, upsert_current_channel_preference,
};
use tgab_store::channel_state_repo::ChannelStateRepo;
use tgab_store::downloads_repo::DownloadsRepo;
use tgab_store::listing_cache_repo::{CacheEntry, ListingCacheRepo};
use tgab_store::models::ChannelStateRow;
use tgab_store::preferences_repo::{PreferenceFlags, PreferencesRepo};
use tgab_store::remote_uploads_repo::RemoteUploadsRepo;
use tgab_store::test_support::TestDb;
use tgab_telegram::gateway::{AudioMessage, LoginToken, QrPoll, TelegramGateway};

// ── Support ──────────────────────────────────────────────────────────

/// One recorded `list_audio` call.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ListAudioCall {
    channel_ref: String,
    after_id: i32,
    limit: usize,
}

enum Reply {
    Messages(Vec<AudioMessage>),
    Error(String),
}

/// In-memory `TelegramGateway` with canned per-channel answers.
struct FakeGateway {
    authorized: bool,
    replies: Mutex<HashMap<String, Reply>>,
    calls: Mutex<Vec<ListAudioCall>>,
}

impl FakeGateway {
    fn new() -> Self {
        Self {
            authorized: true,
            replies: Mutex::new(HashMap::new()),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn unauthorized(mut self) -> Self {
        self.authorized = false;
        self
    }

    fn with_messages(self, channel_ref: &str, messages: Vec<AudioMessage>) -> Self {
        self.replies
            .lock()
            .unwrap()
            .insert(channel_ref.to_string(), Reply::Messages(messages));
        self
    }

    fn with_error(self, channel_ref: &str, message: &str) -> Self {
        self.replies
            .lock()
            .unwrap()
            .insert(channel_ref.to_string(), Reply::Error(message.to_string()));
        self
    }

    fn calls(&self) -> Vec<ListAudioCall> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl TelegramGateway for FakeGateway {
    async fn qr_start(&self) -> Result<LoginToken> {
        bail!("qr_start is not used by channel tests")
    }

    async fn qr_poll(&self, _token: &LoginToken) -> Result<QrPoll> {
        bail!("qr_poll is not used by channel tests")
    }

    async fn submit_password(&self, _password: &str) -> Result<()> {
        bail!("submit_password is not used by channel tests")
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
            Some(Reply::Messages(messages)) => Ok(messages.clone()),
            Some(Reply::Error(message)) => bail!("{message}"),
            None => Ok(Vec::new()),
        }
    }

    async fn download(
        &self,
        _message: &AudioMessage,
        _dest_path: &Path,
        _progress: &(dyn Fn(u64, u64) + Send + Sync),
    ) -> Result<()> {
        bail!("download is not used by channel tests")
    }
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

/// Inserts a `channel_state` row through the repository.
async fn seed_state(
    states: &ChannelStateRepo,
    channel_id: i64,
    channel_ref: &str,
    title: &str,
    last_message_id: i64,
    last_file_path: Option<&str>,
) {
    states
        .upsert(&ChannelStateRow {
            channel_id,
            channel_ref: Some(channel_ref.to_string()),
            channel_title: Some(title.to_string()),
            download_folder: None,
            last_message_id,
            last_file_path: last_file_path.map(str::to_string),
            updated_at: Utc::now(),
        })
        .await
        .unwrap();
}

fn preview(entries: &[(i64, i64)]) -> Vec<PreviewEntry> {
    entries
        .iter()
        .map(|&(message_id, index)| PreviewEntry { message_id, index })
        .collect()
}

// ── upsert_current_channel_preference ────────────────────────────────

mod upsert_current_channel_preference_tests {
    use super::*;

    #[tokio::test]
    async fn empty_ref_is_ignored() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());

        let written = upsert_current_channel_preference(&prefs, "", true, true)
            .await
            .unwrap();

        assert!(!written);
        assert!(prefs.list().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn underscore_ref_is_ignored() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());

        let written = upsert_current_channel_preference(&prefs, "_", true, true)
            .await
            .unwrap();

        assert!(!written);
        assert!(prefs.list().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn new_channel_uses_defaults_and_cleanup_flag() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());

        let written = upsert_current_channel_preference(&prefs, "mychannel", true, false)
            .await
            .unwrap();

        assert!(written);
        let row = prefs.get("mychannel").await.unwrap().unwrap();
        assert_eq!(row.channel_id, Some(0));
        assert_eq!(row.channel_title.as_deref(), Some("mychannel"));
        assert!(!row.check_new);
        assert!(!row.auto_download);
        assert!(!row.auto_sftp);
        assert!(!row.auto_ftps);
        assert!(row.cleanup_local);
    }

    #[tokio::test]
    async fn existing_preferences_are_preserved() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref(
                "mychannel",
                42,
                "Old Title",
                flags(true, false, true, false, true),
            )
            .await
            .unwrap();

        let written = upsert_current_channel_preference(&prefs, "mychannel", false, false)
            .await
            .unwrap();

        assert!(written);
        let row = prefs.get("mychannel").await.unwrap().unwrap();
        assert_eq!(row.channel_id, Some(42));
        assert_eq!(row.channel_title.as_deref(), Some("Old Title"));
        assert!(row.check_new);
        assert!(!row.auto_download);
        assert!(row.auto_sftp);
        assert!(!row.auto_ftps);
        assert!(row.cleanup_local);
    }
}

// ── parse_db_time / is_check_due ─────────────────────────────────────

#[test]
fn parse_db_time_accepts_legacy_format() {
    let parsed = parse_db_time("2024-01-15 10:30:00").unwrap();
    assert_eq!(parsed.to_string(), "2024-01-15 10:30:00");
}

#[test]
fn parse_db_time_rejects_garbage() {
    assert_eq!(parse_db_time("not-a-date"), None);
    assert_eq!(parse_db_time(""), None);
}

#[test]
fn check_is_due_without_last_check() {
    assert!(is_check_due("", 3600));
}

#[test]
fn check_is_due_after_interval() {
    let old = (Local::now() - TimeDelta::seconds(7200))
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    assert!(is_check_due(&old, 3600));
}

#[test]
fn check_is_not_due_within_interval() {
    let recent = (Local::now() - TimeDelta::seconds(60))
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    assert!(!is_check_due(&recent, 3600));
}

// ── collect_saved_channels_cached ────────────────────────────────────

mod collect_saved_channels_cached_tests {
    use super::*;

    #[tokio::test]
    async fn empty_history_reports_missing_channels() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());

        let res = collect_saved_channels_cached(&prefs, &states)
            .await
            .unwrap();

        assert!(res.ok);
        assert!(res.message.contains("отсутствуют"));
        assert!(res.items.is_empty());
    }

    #[tokio::test]
    async fn with_data_merges_preferences_and_state() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());
        prefs
            .upsert_pref(
                "ch1",
                1,
                "Channel One",
                flags(true, false, false, true, false),
            )
            .await
            .unwrap();
        prefs.mark_checked("ch1", true, 5).await.unwrap();
        seed_state(&states, 1, "ch1", "Channel One", 3, Some("/tmp/f.mp3")).await;

        let res = collect_saved_channels_cached(&prefs, &states)
            .await
            .unwrap();

        assert!(res.ok);
        assert_eq!(res.message, "Каналов в истории: 1 (кэш)");
        assert_eq!(res.items.len(), 1);
        let item = &res.items[0];
        assert_eq!(item.channel_id, 1);
        assert_eq!(item.channel_ref, "ch1");
        assert_eq!(item.channel_title, "Channel One");
        assert!(item.check_new);
        assert!(!item.auto_download);
        assert!(!item.auto_sftp);
        assert!(item.auto_ftps);
        assert!(!item.cleanup_local);
        assert_eq!(item.latest_audio_id, 5);
        assert_eq!(item.last_message_id, 3);
        assert_eq!(item.last_file_path, "/tmp/f.mp3");
        assert!(item.has_new_audio);
        assert_eq!(item.status, "Есть новые аудио");
        assert_eq!(item.last_error, "");
    }

    #[tokio::test]
    async fn empty_preferences_fall_back_to_channel_states() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());
        seed_state(&states, 2, "ch2", "Ch2", 0, None).await;

        let res = collect_saved_channels_cached(&prefs, &states)
            .await
            .unwrap();

        assert_eq!(res.items.len(), 1);
        assert_eq!(res.items[0].channel_ref, "ch2");
        assert_eq!(res.items[0].channel_title, "Ch2");
        assert_eq!(res.items[0].status, "Нет новых аудио");
        let pref = prefs.get("ch2").await.unwrap().unwrap();
        assert_eq!(pref.channel_id, Some(2));
        assert_eq!(pref.channel_title.as_deref(), Some("Ch2"));
    }

    #[tokio::test]
    async fn serializes_legacy_item_shape() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());
        prefs
            .upsert_pref("ch1", 1, "Channel One", PreferenceFlags::default())
            .await
            .unwrap();

        let res = collect_saved_channels_cached(&prefs, &states)
            .await
            .unwrap();
        let value = serde_json::to_value(&res).unwrap();

        assert_eq!(value["ok"], true);
        assert_eq!(value["message"], "Каналов в истории: 1 (кэш)");
        assert_eq!(value["items"][0]["channel_ref"], "ch1");
        assert_eq!(value["items"][0]["status"], "Нет новых аудио");
        for key in [
            "channel_id",
            "channel_ref",
            "channel_title",
            "check_new",
            "auto_download",
            "auto_sftp",
            "auto_ftps",
            "cleanup_local",
            "last_checked_at",
            "latest_audio_id",
            "last_message_id",
            "last_file_path",
            "has_new_audio",
            "status",
            "last_error",
            "updated_at",
        ] {
            assert!(
                value["items"][0].get(key).is_some(),
                "item JSON missing legacy key {key}"
            );
        }
    }
}

// ── latest_audio_message_id ──────────────────────────────────────────

mod latest_audio_message_id_tests {
    use super::*;

    #[tokio::test]
    async fn returns_newest_audio_id_in_window() {
        let gateway =
            FakeGateway::new().with_messages("ch", vec![audio(-1001, 1), audio(-1001, 2)]);

        let id = latest_audio_message_id(&gateway, "ch", 2).await.unwrap();

        assert_eq!(id, 2);
        assert_eq!(
            gateway.calls(),
            vec![ListAudioCall {
                channel_ref: "ch".to_string(),
                after_id: 0,
                limit: 2,
            }]
        );
    }

    #[tokio::test]
    async fn returns_zero_without_audio() {
        let gateway = FakeGateway::new().with_messages("ch", Vec::new());

        let id = latest_audio_message_id(&gateway, "ch", 200).await.unwrap();

        assert_eq!(id, 0);
    }
}

// ── collect_saved_channels_status ────────────────────────────────────

mod collect_saved_channels_status_tests {
    use super::*;

    #[tokio::test]
    async fn empty_history_reports_missing_channels() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());
        let gateway = FakeGateway::new();

        let res = collect_saved_channels_status(
            &gateway,
            &prefs,
            &states,
            &ChannelStatusOptions::default(),
        )
        .await
        .unwrap();

        assert!(res.ok);
        assert_eq!(res.message, "Сохраненные каналы отсутствуют.");
        assert!(res.items.is_empty());
        assert!(gateway.calls().is_empty());
    }

    #[tokio::test]
    async fn worker_busy_falls_back_to_cached_listing() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());
        prefs
            .upsert_pref("ch1", 0, "Ch1", PreferenceFlags::default())
            .await
            .unwrap();
        let gateway = FakeGateway::new();

        let options = ChannelStatusOptions {
            worker_busy: true,
            ..Default::default()
        };
        let res = collect_saved_channels_status(&gateway, &prefs, &states, &options)
            .await
            .unwrap();

        assert!(res.ok);
        assert_eq!(res.message, WORKER_BUSY_MESSAGE);
        assert!(res.message.contains("отложена"));
        assert_eq!(res.items.len(), 1);
        assert_eq!(res.items[0].status, "Нет новых аудио");
        assert_eq!(res.items[0].last_message_id, 0);
        assert_eq!(res.items[0].last_file_path, "");
        assert!(gateway.calls().is_empty());
    }

    #[tokio::test]
    async fn unauthorized_session_marks_every_channel() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());
        prefs
            .upsert_pref("ch1", 0, "Ch1", PreferenceFlags::default())
            .await
            .unwrap();
        let gateway = FakeGateway::new().unauthorized();

        let res = collect_saved_channels_status(
            &gateway,
            &prefs,
            &states,
            &ChannelStatusOptions::default(),
        )
        .await
        .unwrap();

        assert!(!res.ok);
        assert!(res.message.to_lowercase().contains("авториз"));
        assert_eq!(res.items.len(), 1);
        assert_eq!(res.items[0].status, "Требуется авторизация");
        assert!(!res.items[0].has_new_audio);
        assert!(gateway.calls().is_empty());
    }

    #[tokio::test]
    async fn normal_check_marks_canonical_channel_with_new_audio() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());
        prefs
            .upsert_pref("ch1", 0, "Ch1", flags(true, true, false, true, false))
            .await
            .unwrap();
        seed_state(&states, 0, "ch1", "Ch1", 5, None).await;
        let gateway =
            FakeGateway::new().with_messages("ch1", vec![audio(-100123, 40), audio(-100123, 42)]);

        let res = collect_saved_channels_status(
            &gateway,
            &prefs,
            &states,
            &ChannelStatusOptions::default(),
        )
        .await
        .unwrap();

        assert!(res.ok);
        assert_eq!(res.message, "Проверено каналов: 1");
        assert_eq!(res.items.len(), 1);
        let item = &res.items[0];
        assert_eq!(item.channel_ref, "-100123");
        assert_eq!(item.channel_id, -100123);
        assert_eq!(item.latest_audio_id, 42);
        assert_eq!(item.last_message_id, 5);
        assert!(item.has_new_audio);
        assert_eq!(item.status, "Есть новые аудио");
        assert_eq!(
            gateway.calls(),
            vec![ListAudioCall {
                channel_ref: "ch1".to_string(),
                after_id: 0,
                limit: 200,
            }]
        );

        let canonical = prefs.get("-100123").await.unwrap().unwrap();
        assert_eq!(canonical.channel_id, Some(-100123));
        assert_eq!(canonical.latest_audio_id, 42);
        assert!(canonical.has_new_audio);
        assert_eq!(canonical.last_error.as_deref(), Some(""));
        assert!(canonical.check_new);
        assert!(canonical.auto_download);
        assert!(!canonical.auto_sftp);
        assert!(canonical.auto_ftps);
        assert!(canonical.last_checked_at.is_some());
    }

    #[tokio::test]
    async fn up_to_date_channel_reports_no_new_audio() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());
        prefs
            .upsert_pref("ch1", 0, "Ch1", PreferenceFlags::default())
            .await
            .unwrap();
        seed_state(&states, 0, "ch1", "Ch1", 50, None).await;
        let gateway = FakeGateway::new().with_messages("ch1", vec![audio(-100123, 42)]);

        let res = collect_saved_channels_status(
            &gateway,
            &prefs,
            &states,
            &ChannelStatusOptions::default(),
        )
        .await
        .unwrap();

        assert!(res.ok);
        assert_eq!(res.items[0].latest_audio_id, 42);
        assert!(!res.items[0].has_new_audio);
        assert_eq!(res.items[0].status, "Нет новых аудио");
        let canonical = prefs.get("-100123").await.unwrap().unwrap();
        assert!(!canonical.has_new_audio);
        assert_eq!(canonical.latest_audio_id, 42);
    }

    #[tokio::test]
    async fn gateway_error_is_recorded_without_failing_the_pass() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());
        prefs
            .upsert_pref("ch1", 0, "Ch1", PreferenceFlags::default())
            .await
            .unwrap();
        let gateway = FakeGateway::new().with_error("ch1", "boom");

        let res = collect_saved_channels_status(
            &gateway,
            &prefs,
            &states,
            &ChannelStatusOptions::default(),
        )
        .await
        .unwrap();

        assert!(res.ok);
        assert_eq!(res.message, "Проверено каналов: 1");
        assert_eq!(res.items[0].status, "Ошибка проверки: boom");
        assert_eq!(res.items[0].last_error, "boom");
        assert!(!res.items[0].has_new_audio);
        let row = prefs.get("ch1").await.unwrap().unwrap();
        assert_eq!(row.last_error.as_deref(), Some("boom"));
        assert!(!row.has_new_audio);
        assert_eq!(row.latest_audio_id, 0);
    }

    #[tokio::test]
    async fn only_due_skips_recently_checked_channels() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());
        prefs
            .upsert_pref("recent", 0, "Recent", PreferenceFlags::default())
            .await
            .unwrap();
        prefs.mark_checked("recent", false, 0).await.unwrap();
        prefs
            .upsert_pref("fresh", 0, "Fresh", PreferenceFlags::default())
            .await
            .unwrap();
        let gateway = FakeGateway::new().with_messages("fresh", vec![audio(-1005, 7)]);

        let options = ChannelStatusOptions {
            auto_check_interval_seconds: 3600,
            only_due: true,
            ..Default::default()
        };
        let res = collect_saved_channels_status(&gateway, &prefs, &states, &options)
            .await
            .unwrap();

        assert!(res.ok);
        assert_eq!(res.message, "Проверено каналов: 1");
        assert_eq!(res.items.len(), 1);
        assert_eq!(res.items[0].channel_ref, "-1005");
        let calls = gateway.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].channel_ref, "fresh");
    }
}

// ── Endpoint helpers ─────────────────────────────────────────────────

mod update_channel_preferences_tests {
    use super::*;

    fn update(channel_ref: &str) -> ChannelPreferencesUpdate {
        ChannelPreferencesUpdate {
            channel_ref: channel_ref.to_string(),
            channel_id: 7,
            channel_title: String::new(),
            check_new: true,
            auto_download: true,
            auto_sftp: false,
            auto_ftps: true,
            cleanup_local: true,
        }
    }

    #[tokio::test]
    async fn saves_flags_and_falls_back_to_ref_for_empty_title() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());

        let res = update_channel_preferences(&prefs, &update(" chan1 "))
            .await
            .unwrap();

        assert!(res.ok);
        assert_eq!(res.message, PREFERENCES_SAVED_MESSAGE);
        let row = prefs.get("chan1").await.unwrap().unwrap();
        assert_eq!(row.channel_id, Some(7));
        assert_eq!(row.channel_title.as_deref(), Some("chan1"));
        assert!(row.check_new);
        assert!(row.auto_download);
        assert!(!row.auto_sftp);
        assert!(row.auto_ftps);
        assert!(row.cleanup_local);
    }

    #[tokio::test]
    async fn blank_ref_is_rejected() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());

        let res = update_channel_preferences(&prefs, &update("   "))
            .await
            .unwrap();

        assert!(!res.ok);
        assert_eq!(res.message, CHANNEL_REF_REQUIRED_MESSAGE);
        assert!(prefs.list().await.unwrap().is_empty());
    }
}

mod suggest_new_range_tests {
    use super::*;

    #[test]
    fn suggests_range_from_first_new_chapter() {
        let entries = preview(&[(10, 1), (11, 2), (12, 3), (13, 4)]);

        let res = suggest_new_range(&entries, 11);

        assert!(res.ok);
        assert_eq!(res.message, "Диапазон новых глав определен.");
        assert_eq!(res.from_index, "3");
        assert_eq!(res.to_index, "4");
        assert!(res.has_new);
        assert_eq!(res.last_downloaded_id, 11);
    }

    #[test]
    fn reports_no_new_chapters_when_all_downloaded() {
        let entries = preview(&[(10, 1), (11, 2)]);

        let res = suggest_new_range(&entries, 11);

        assert!(res.ok);
        assert_eq!(res.message, "Новых глав не найдено.");
        assert_eq!(res.from_index, "");
        assert_eq!(res.to_index, "");
        assert!(!res.has_new);
        assert_eq!(res.last_downloaded_id, 11);
    }

    #[test]
    fn serializes_legacy_keys() {
        let res = suggest_new_range(&preview(&[(10, 1), (11, 2)]), 0);

        let value = serde_json::to_value(&res).unwrap();

        assert_eq!(
            value,
            serde_json::json!({
                "ok": true,
                "message": "Диапазон новых глав определен.",
                "from_index": "1",
                "to_index": "2",
                "has_new": true,
                "last_downloaded_id": 0
            })
        );
    }
}

// ── channels_delete / effective_last_downloaded_message_id ───────────

mod channels_delete_tests {
    use super::*;

    #[tokio::test]
    async fn deletes_preferences_state_listing_cache_downloads_and_uploads() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let states = ChannelStateRepo::new(test_db.db());
        let downloads = DownloadsRepo::new(test_db.db());
        let uploads = RemoteUploadsRepo::new(test_db.db());
        let listing = ListingCacheRepo::new(test_db.db());

        prefs
            .upsert_pref("ch1", 42, "Ch1", PreferenceFlags::default())
            .await
            .unwrap();
        seed_state(&states, 42, "ch1", "Ch1", 10, None).await;
        listing
            .replace_for(
                "ch1",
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
        downloads.mark_downloaded(42, 10, "/d/a.mp3").await.unwrap();
        uploads
            .record(42, 10, "sftp", "/remote/a.mp3")
            .await
            .unwrap();

        let res = channels_delete(test_db.db(), " ch1 ").await.unwrap();

        assert!(res.ok);
        assert_eq!(res.message, "Канал удален из истории: ch1");
        assert!(prefs.list().await.unwrap().is_empty());
        assert!(states.list().await.unwrap().is_empty());
        assert!(listing.list("ch1", "ftps").await.unwrap().is_empty());
        assert!(downloads.list_for_channel(42).await.unwrap().is_empty());
        assert!(uploads.list(42).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn blank_ref_is_rejected_without_touching_data() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("ch1", 42, "Ch1", PreferenceFlags::default())
            .await
            .unwrap();

        let res = channels_delete(test_db.db(), "   ").await.unwrap();

        assert!(!res.ok);
        assert_eq!(res.message, CHANNEL_REF_REQUIRED_MESSAGE);
        assert_eq!(prefs.list().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn channel_id_from_preferences_removes_downloads_without_state_row() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        let downloads = DownloadsRepo::new(test_db.db());
        let uploads = RemoteUploadsRepo::new(test_db.db());

        prefs
            .upsert_pref("@prefonly", 555, "Pref", PreferenceFlags::default())
            .await
            .unwrap();
        downloads.mark_downloaded(555, 5, "/d/c.mp3").await.unwrap();
        uploads
            .record(555, 5, "sftp", "/remote/c.mp3")
            .await
            .unwrap();

        let res = channels_delete(test_db.db(), "@prefonly").await.unwrap();

        assert!(res.ok);
        assert!(prefs.list().await.unwrap().is_empty());
        assert!(downloads.list_for_channel(555).await.unwrap().is_empty());
        assert!(uploads.list(555).await.unwrap().is_empty());
    }
}

mod effective_last_downloaded_message_id_tests {
    use super::*;

    #[tokio::test]
    async fn prefers_state_cursor_for_ref_then_downloads_by_channel_id() {
        let test_db = TestDb::new().await;
        let states = ChannelStateRepo::new(test_db.db());
        let downloads = DownloadsRepo::new(test_db.db());
        let gateway = FakeGateway::new();

        seed_state(&states, 42, "ch1", "Ch1", 30, None).await;
        let id = effective_last_downloaded_message_id(&gateway, &states, &downloads, "ch1")
            .await
            .unwrap();
        assert_eq!(id, 30);

        // State cursor zero: fall back to the newest downloads row for the id.
        seed_state(&states, 43, "ch2", "Ch2", 0, None).await;
        downloads
            .mark_downloaded(43, 25, "/d/25.ogg")
            .await
            .unwrap();
        downloads
            .mark_downloaded(43, 28, "/d/28.ogg")
            .await
            .unwrap();
        let id = effective_last_downloaded_message_id(&gateway, &states, &downloads, "ch2")
            .await
            .unwrap();
        assert_eq!(id, 28);
    }

    #[tokio::test]
    async fn falls_back_to_gateway_peer_id_and_propagates_errors() {
        let test_db = TestDb::new().await;
        let states = ChannelStateRepo::new(test_db.db());
        let downloads = DownloadsRepo::new(test_db.db());

        let gateway = FakeGateway::new().with_messages("@ch", vec![audio(888, 1)]);
        downloads
            .mark_downloaded(888, 50, "/d/50.ogg")
            .await
            .unwrap();
        let id = effective_last_downloaded_message_id(&gateway, &states, &downloads, "@ch")
            .await
            .unwrap();
        assert_eq!(id, 50);
        assert_eq!(gateway.calls()[0].channel_ref, "@ch");

        let failing = FakeGateway::new().with_error("@ch", "network down");
        let err = effective_last_downloaded_message_id(&failing, &states, &downloads, "@ch")
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "network down");
    }
}
