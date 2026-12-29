//! Channel management business logic, porting `legacy-python/src/web/channels.py`
//! (and the logic behind `POST /channels_preferences_update` and
//! `POST /suggest_new_range` from `web/routes_basic.py`) to the app layer.
//!
//! The web handlers stay thin: they parse the form, call one of the functions
//! here and serialize the returned result. All functions work on
//! [`PreferencesRepo`] / [`ChannelStateRepo`] repositories instead of SQLite
//! handles; gateway access goes through the [`TelegramGateway`] trait so tests
//! drive the exact same code paths as production.
//!
//! Ported surface:
//!
//! - [`upsert_current_channel_preference`] — persist the currently configured
//!   channel (`legacy upsert_current_channel_preference`);
//! - [`parse_db_time`] / [`is_check_due`] — legacy timestamp parsing and
//!   auto-check due test;
//! - [`collect_saved_channels_cached`] — saved-channels listing merged with
//!   `channel_state` (`legacy collect_saved_channels_cached`);
//! - [`latest_audio_message_id`] — newest audio id in a channel window;
//! - [`collect_saved_channels_status`] — live check of saved channels with
//!   worker-busy / unauthorized fallbacks (`legacy collect_saved_channels_status`);
//! - [`update_channel_preferences`] — `/channels_preferences_update` core;
//! - [`channels_delete`] — `/channels_delete` core (store-level fan-out delete);
//! - [`effective_last_downloaded_message_id`] — last-downloaded cursor lookup
//!   behind `/suggest_new_range` (state by ref → channel id → downloads →
//!   gateway peer-id fallback);
//! - [`suggest_new_range`] — `/suggest_new_range` range calculation.
//!
//! The legacy `run_periodic_checks_once` glue is intentionally not ported:
//! periodic checks live in [`crate::scheduler`] (T6.5), which calls
//! [`crate::scan::scan_channels`]. The legacy check also resolved the entity
//! title and marked peer id via Telethon; the current [`TelegramGateway`] only
//! exposes `list_audio`, so the canonical channel ref is derived from the
//! returned messages' `channel_id` and the stored title is kept.

use anyhow::Result;
use chrono::{DateTime, Local, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};
use tgab_store::Db;
use tgab_store::channel_data::delete_channel_data;
use tgab_store::channel_state_repo::ChannelStateRepo;
use tgab_store::downloads_repo::DownloadsRepo;
use tgab_store::models::{ChannelPreferenceRow, ChannelStateRow};
use tgab_store::preferences_repo::{PreferenceFlags, PreferencesRepo};
use tgab_telegram::gateway::{AudioMessage, TelegramGateway};

/// Message returned when no saved channels exist (legacy literal).
pub const EMPTY_CHANNELS_MESSAGE: &str = "Сохраненные каналы отсутствуют.";
/// Message returned while a download worker is busy (legacy literal).
pub const WORKER_BUSY_MESSAGE: &str = "Проверка каналов отложена: идёт активное скачивание.";
/// Message for a busy Telethon session (legacy literal; kept for API parity).
pub const SESSION_BUSY_MESSAGE: &str =
    "Проверка каналов временно недоступна: Telethon session занята активной загрузкой.";
/// Message returned when the Telegram session is not authorized (legacy literal).
pub const NOT_AUTHORIZED_MESSAGE: &str = "Сессия не авторизована. Сначала нажмите Авторизоваться.";
/// Item status when new audio is available (legacy literal).
pub const STATUS_NEW_AUDIO: &str = "Есть новые аудио";
/// Item status when there is no new audio (legacy literal).
pub const STATUS_NO_NEW_AUDIO: &str = "Нет новых аудио";
/// Item status when the session needs authorization (legacy literal).
pub const STATUS_UNAUTHORIZED: &str = "Требуется авторизация";
/// Default per-channel scan window (legacy `latest_audio_message_id` default 200).
pub const DEFAULT_SCAN_LIMIT: usize = 200;
/// Default auto-check interval in seconds (legacy `AUTO_CHECK_INTERVAL_SECONDS`).
pub const DEFAULT_AUTO_CHECK_INTERVAL_SECS: u64 = 7200;

/// Message returned by [`update_channel_preferences`] for a blank ref.
pub const CHANNEL_REF_REQUIRED_MESSAGE: &str = "channel_ref is required";
/// Message returned by [`update_channel_preferences`] after a successful save.
pub const PREFERENCES_SAVED_MESSAGE: &str = "Настройки канала сохранены.";
/// `/suggest_new_range` message when no channel is configured.
pub const SUGGEST_CHANNEL_REQUIRED_MESSAGE: &str = "Укажите CHANNEL_ID.";
/// `/suggest_new_range` message when there is no preview cache.
pub const SUGGEST_NO_PREVIEW_MESSAGE: &str =
    "Нет данных предпросмотра. Нажмите Обновить предпросмотр.";
/// `/suggest_new_range` message when every preview chapter is already downloaded.
pub const SUGGEST_NO_NEW_MESSAGE: &str = "Новых глав не найдено.";
/// `/suggest_new_range` message when a new chapter range was found.
pub const SUGGEST_RANGE_MESSAGE: &str = "Диапазон новых глав определен.";

/// One channel row as shown in the `/channels_status` JSON `items` array.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelStatusItem {
    /// Telegram channel id (0 when unknown).
    pub channel_id: i64,
    /// Channel reference used for checks (`@name`, numeric id, ...).
    pub channel_ref: String,
    /// Display title, falling back to `channel_ref`.
    pub channel_title: String,
    /// Periodic auto-check enabled.
    pub check_new: bool,
    /// Auto-download new audio enabled.
    pub auto_download: bool,
    /// Auto-upload via SFTP enabled.
    pub auto_sftp: bool,
    /// Auto-upload via FTPS enabled.
    pub auto_ftps: bool,
    /// Delete the local file after upload.
    pub cleanup_local: bool,
    /// Last successful check time (`YYYY-MM-DD HH:MM:SS`) or empty.
    pub last_checked_at: String,
    /// Newest audio message id observed by the last check.
    pub latest_audio_id: i64,
    /// Last downloaded message id from `channel_state`.
    pub last_message_id: i64,
    /// Last downloaded file path from `channel_state`.
    pub last_file_path: String,
    /// Whether the last check found audio newer than `last_message_id`.
    pub has_new_audio: bool,
    /// Human-readable status shown in the UI.
    pub status: String,
    /// Last check error text or empty.
    pub last_error: String,
    /// Row update time (`YYYY-MM-DD HH:MM:SS`) or empty.
    pub updated_at: String,
}

/// JSON payload of `/channels_status`: `{ok, message, items}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelListResult {
    /// Whether the operation succeeded (legacy `ok` flag).
    pub ok: bool,
    /// Human-readable summary message.
    pub message: String,
    /// Channel rows.
    pub items: Vec<ChannelStatusItem>,
}

/// JSON payload of the small `{ok, message}` endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiResult {
    /// Whether the operation succeeded.
    pub ok: bool,
    /// Human-readable message.
    pub message: String,
}

/// Fields submitted by `POST /channels_preferences_update`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelPreferencesUpdate {
    /// Channel reference (trimmed; required).
    pub channel_ref: String,
    /// Telegram channel id (0 when unknown).
    pub channel_id: i64,
    /// Display title; an empty value falls back to `channel_ref`.
    pub channel_title: String,
    /// Periodic auto-check flag.
    pub check_new: bool,
    /// Auto-download flag.
    pub auto_download: bool,
    /// Auto-SFTP flag.
    pub auto_sftp: bool,
    /// Auto-FTPS flag.
    pub auto_ftps: bool,
    /// Delete local file after upload flag.
    pub cleanup_local: bool,
}

impl ChannelPreferencesUpdate {
    /// The five repository flags described by this update.
    fn flags(&self) -> PreferenceFlags {
        PreferenceFlags {
            check_new: self.check_new,
            auto_download: self.auto_download,
            auto_sftp: self.auto_sftp,
            auto_ftps: self.auto_ftps,
            cleanup_local: self.cleanup_local,
        }
    }
}

/// Options for one live channel status pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelStatusOptions {
    /// Minimum seconds between checks of the same channel (`only_due`).
    pub auto_check_interval_seconds: u64,
    /// Skip channels checked more recently than the interval.
    pub only_due: bool,
    /// When true, return the cached listing without touching the gateway.
    pub worker_busy: bool,
    /// Per-channel message scan window passed to `list_audio`.
    pub scan_limit: usize,
}

impl Default for ChannelStatusOptions {
    fn default() -> Self {
        Self {
            auto_check_interval_seconds: DEFAULT_AUTO_CHECK_INTERVAL_SECS,
            only_due: false,
            worker_busy: false,
            scan_limit: DEFAULT_SCAN_LIMIT,
        }
    }
}

/// One preview entry used to compute the new-chapter range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreviewEntry {
    /// Telegram message id of the chapter.
    pub message_id: i64,
    /// 1-based position of the chapter in the preview list.
    pub index: i64,
}

/// JSON payload of `/suggest_new_range`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SuggestRangeResponse {
    /// Whether the request was handled (legacy `ok` flag).
    pub ok: bool,
    /// Human-readable message.
    pub message: String,
    /// First index of the new range as a string (`""` when nothing is new).
    pub from_index: String,
    /// Last index of the new range as a string (`""` when nothing is new).
    pub to_index: String,
    /// Whether new chapters were found.
    pub has_new: bool,
    /// Effective last downloaded message id used for the comparison.
    pub last_downloaded_id: i64,
}

impl SuggestRangeResponse {
    fn empty(ok: bool, message: &str) -> Self {
        Self {
            ok,
            message: message.to_string(),
            from_index: String::new(),
            to_index: String::new(),
            has_new: false,
            last_downloaded_id: 0,
        }
    }
}

/// [`SuggestRangeResponse`] for a request without a configured channel.
pub fn suggest_channel_required() -> SuggestRangeResponse {
    SuggestRangeResponse::empty(false, SUGGEST_CHANNEL_REQUIRED_MESSAGE)
}

/// [`SuggestRangeResponse`] when no preview data is available.
pub fn suggest_no_preview() -> SuggestRangeResponse {
    SuggestRangeResponse::empty(false, SUGGEST_NO_PREVIEW_MESSAGE)
}

/// Parses a legacy SQLite timestamp (`%Y-%m-%d %H:%M:%S`), returning `None`
/// for empty or malformed values.
pub fn parse_db_time(value: &str) -> Option<NaiveDateTime> {
    if value.is_empty() {
        return None;
    }
    NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S").ok()
}

/// Returns whether a channel whose `last_checked_at` is `last_checked_at`
/// (legacy DB format) is due for a check given the interval. An empty or
/// unparsable timestamp is always due.
pub fn is_check_due(last_checked_at: &str, auto_check_interval_seconds: u64) -> bool {
    let Some(last_time) = parse_db_time(last_checked_at) else {
        return true;
    };
    let elapsed = (Local::now().naive_local() - last_time).num_seconds();
    elapsed >= auto_check_interval_seconds as i64
}

/// [`is_check_due`] for a `TIMESTAMPTZ` row value: `None` is always due.
pub fn is_check_due_at(
    last_checked_at: Option<DateTime<Utc>>,
    auto_check_interval_seconds: u64,
) -> bool {
    let Some(last_time) = last_checked_at else {
        return true;
    };
    let elapsed = (Utc::now() - last_time).num_seconds();
    elapsed >= auto_check_interval_seconds as i64
}

/// Formats a row timestamp the way the legacy SQLite strings were displayed.
fn format_ts(ts: Option<DateTime<Utc>>) -> String {
    ts.map(|value| value.format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_default()
}

/// Non-blank trimmed channel ref, falling back to the numeric channel id.
fn pref_channel_ref(row: &ChannelPreferenceRow) -> String {
    let trimmed = row.channel_ref.trim();
    if trimmed.is_empty() {
        row.channel_id.unwrap_or(0).to_string()
    } else {
        trimmed.to_string()
    }
}

/// Non-empty channel title, falling back to the resolved channel ref.
fn pref_channel_title(row: &ChannelPreferenceRow, channel_ref: &str) -> String {
    row.channel_title
        .clone()
        .filter(|title| !title.is_empty())
        .unwrap_or_else(|| channel_ref.to_string())
}

impl ChannelStatusItem {
    /// Builds an item carrying the preferences-row fields, with state-derived
    /// fields (`last_message_id`, `last_file_path`, `status`) left at their
    /// empty defaults for the caller to fill in with struct update syntax.
    fn base(row: &ChannelPreferenceRow) -> Self {
        let channel_ref = pref_channel_ref(row);
        let channel_title = pref_channel_title(row, &channel_ref);
        Self {
            channel_id: row.channel_id.unwrap_or(0),
            channel_ref,
            channel_title,
            check_new: row.check_new,
            auto_download: row.auto_download,
            auto_sftp: row.auto_sftp,
            auto_ftps: row.auto_ftps,
            cleanup_local: row.cleanup_local,
            last_checked_at: format_ts(row.last_checked_at),
            latest_audio_id: row.latest_audio_id,
            last_message_id: 0,
            last_file_path: String::new(),
            has_new_audio: row.has_new_audio,
            status: String::new(),
            last_error: row.last_error.clone().unwrap_or_default(),
            updated_at: format_ts(Some(row.updated_at)),
        }
    }
}

/// Returns the state row whose `channel_ref` matches `channel_ref`.
fn state_for_ref<'a>(
    state_rows: &'a [ChannelStateRow],
    channel_ref: &str,
) -> Option<&'a ChannelStateRow> {
    state_rows.iter().find(|state| {
        state
            .channel_ref
            .as_deref()
            .is_some_and(|value| value.trim() == channel_ref)
    })
}

/// Lists saved channel preferences, seeding them from `channel_state` when the
/// preferences table is empty (legacy behavior).
async fn load_saved_channels(
    prefs: &PreferencesRepo,
    states: &ChannelStateRepo,
) -> Result<Vec<ChannelPreferenceRow>> {
    let mut saved = prefs.list().await?;
    if saved.is_empty() {
        for state in states.list().await? {
            let channel_ref = state
                .channel_ref
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| state.channel_id.to_string());
            let title = state.channel_title.clone().unwrap_or_default();
            prefs.ensure(state.channel_id, &channel_ref, &title).await?;
        }
        saved = prefs.list().await?;
    }
    Ok(saved)
}

/// Builds the fallback listing from preferences rows only (no gateway call),
/// with the given message. Port of legacy `saved_channels_fallback`.
pub fn saved_channels_fallback(
    saved_channels: &[ChannelPreferenceRow],
    message: &str,
) -> ChannelListResult {
    let items = saved_channels
        .iter()
        .map(|row| {
            let status = if row.has_new_audio {
                STATUS_NEW_AUDIO
            } else {
                STATUS_NO_NEW_AUDIO
            };
            ChannelStatusItem {
                status: status.to_string(),
                ..ChannelStatusItem::base(row)
            }
        })
        .collect();
    ChannelListResult {
        ok: true,
        message: message.to_string(),
        items,
    }
}

/// Lists saved channels merged with their `channel_state` rows without
/// contacting Telegram. Port of legacy `collect_saved_channels_cached`.
///
/// When `channel_preferences` is empty, preferences are first ensured from
/// `channel_state` rows (legacy fallback for databases created before
/// preferences existed).
pub async fn collect_saved_channels_cached(
    prefs: &PreferencesRepo,
    states: &ChannelStateRepo,
) -> Result<ChannelListResult> {
    let saved = load_saved_channels(prefs, states).await?;
    if saved.is_empty() {
        return Ok(ChannelListResult {
            ok: true,
            message: EMPTY_CHANNELS_MESSAGE.to_string(),
            items: Vec::new(),
        });
    }

    let state_rows = states.list().await?;
    let mut items = Vec::with_capacity(saved.len());
    for row in &saved {
        let base = ChannelStatusItem::base(row);
        let status = if row.has_new_audio {
            STATUS_NEW_AUDIO
        } else {
            STATUS_NO_NEW_AUDIO
        };
        let state = state_for_ref(&state_rows, &base.channel_ref);
        items.push(ChannelStatusItem {
            last_message_id: state.map_or(0, |state| state.last_message_id),
            last_file_path: state
                .and_then(|state| state.last_file_path.clone())
                .unwrap_or_default(),
            status: status.to_string(),
            ..base
        });
    }

    let message = format!("Каналов в истории: {} (кэш)", items.len());
    Ok(ChannelListResult {
        ok: true,
        message,
        items,
    })
}

/// Returns the newest audio message id among the gateway messages for a
/// channel scan window, or `0` when the window holds no audio. Port of legacy
/// `latest_audio_message_id`.
pub async fn latest_audio_message_id(
    gateway: &dyn TelegramGateway,
    channel_ref: &str,
    scan_limit: usize,
) -> Result<i64> {
    let messages: Vec<AudioMessage> = gateway.list_audio(channel_ref, 0, scan_limit).await?;
    Ok(messages
        .iter()
        .map(|message| i64::from(message.message_id))
        .max()
        .unwrap_or(0))
}

/// Checks every saved channel against Telegram and reports the merged status
/// list. Port of legacy `collect_saved_channels_status`.
///
/// Behavior, in legacy order:
/// 1. empty history → `ok: true`, [`EMPTY_CHANNELS_MESSAGE`], no items;
/// 2. `worker_busy` → cached fallback with [`WORKER_BUSY_MESSAGE`], no gateway
///    call;
/// 3. unauthorized session → `ok: false`, [`NOT_AUTHORIZED_MESSAGE`], every
///    item marked [`STATUS_UNAUTHORIZED`] with `has_new_audio = false`;
/// 4. per channel (skipping non-due rows when `only_due`): fetch the audio
///    window, compare the newest audio id with `channel_state.last_message_id`,
///    persist the canonical ref/flags plus the check outcome, or record the
///    failure in `last_error` without aborting the remaining channels.
///
/// Returns `ok: true` with `Проверено каналов: N` on the live path. Only a
/// database failure is returned as `Err`.
pub async fn collect_saved_channels_status(
    gateway: &dyn TelegramGateway,
    prefs: &PreferencesRepo,
    states: &ChannelStateRepo,
    options: &ChannelStatusOptions,
) -> Result<ChannelListResult> {
    let saved = load_saved_channels(prefs, states).await?;
    if saved.is_empty() {
        return Ok(ChannelListResult {
            ok: true,
            message: EMPTY_CHANNELS_MESSAGE.to_string(),
            items: Vec::new(),
        });
    }

    if options.worker_busy {
        return Ok(saved_channels_fallback(&saved, WORKER_BUSY_MESSAGE));
    }

    if !gateway.is_authorized().await? {
        let items = saved
            .iter()
            .map(|row| ChannelStatusItem {
                has_new_audio: false,
                status: STATUS_UNAUTHORIZED.to_string(),
                ..ChannelStatusItem::base(row)
            })
            .collect();
        return Ok(ChannelListResult {
            ok: false,
            message: NOT_AUTHORIZED_MESSAGE.to_string(),
            items,
        });
    }

    let state_rows = states.list().await?;
    let mut items = Vec::with_capacity(saved.len());
    for row in &saved {
        let mut channel_ref = pref_channel_ref(row);
        if options.only_due
            && !is_check_due_at(row.last_checked_at, options.auto_check_interval_seconds)
        {
            continue;
        }

        let channel_title = pref_channel_title(row, &channel_ref);
        let mut has_new_audio = false;
        let status: String;
        let mut latest_audio_id = row.latest_audio_id;
        let mut error_text = String::new();
        let state = state_for_ref(&state_rows, &channel_ref);
        let last_message_id = state.map_or(0, |state| state.last_message_id);
        let last_file_path = state
            .and_then(|state| state.last_file_path.clone())
            .unwrap_or_default();

        let mut resolved_channel_id = row.channel_id.unwrap_or(0);
        match gateway
            .list_audio(&channel_ref, 0, options.scan_limit)
            .await
        {
            Ok(messages) => {
                latest_audio_id = messages
                    .iter()
                    .map(|message| i64::from(message.message_id))
                    .max()
                    .unwrap_or(0);
                has_new_audio = latest_audio_id > 0 && latest_audio_id > last_message_id;
                status = if has_new_audio {
                    STATUS_NEW_AUDIO.to_string()
                } else {
                    STATUS_NO_NEW_AUDIO.to_string()
                };

                if let Some(channel_id) = messages
                    .iter()
                    .map(|message| message.channel_id)
                    .find(|channel_id| *channel_id != 0)
                {
                    resolved_channel_id = channel_id;
                }
                let canonical_ref = if resolved_channel_id != 0 {
                    resolved_channel_id.to_string()
                } else {
                    channel_ref.clone()
                };
                let flags = PreferenceFlags {
                    check_new: row.check_new,
                    auto_download: row.auto_download,
                    auto_sftp: row.auto_sftp,
                    auto_ftps: row.auto_ftps,
                    cleanup_local: row.cleanup_local,
                };
                prefs
                    .upsert_pref(&canonical_ref, resolved_channel_id, &channel_title, flags)
                    .await?;
                prefs
                    .mark_checked(&canonical_ref, has_new_audio, latest_audio_id)
                    .await?;
                channel_ref = canonical_ref;
            }
            Err(err) => {
                error_text = err.to_string();
                status = format!("Ошибка проверки: {error_text}");
                prefs.set_error(&channel_ref, &error_text).await?;
            }
        }

        let last_error = if error_text.is_empty() {
            row.last_error.clone().unwrap_or_default()
        } else {
            error_text
        };
        items.push(ChannelStatusItem {
            channel_id: resolved_channel_id,
            channel_ref,
            channel_title,
            latest_audio_id,
            last_message_id,
            last_file_path,
            has_new_audio,
            status,
            last_error,
            ..ChannelStatusItem::base(row)
        });
    }

    let message = format!("Проверено каналов: {}", items.len());
    Ok(ChannelListResult {
        ok: true,
        message,
        items,
    })
}

/// Persists the currently configured channel as a preferences row, keeping any
/// existing row's id, title and flags. Port of legacy
/// `upsert_current_channel_preference`.
///
/// Blank refs and the legacy placeholder `_` are ignored. For a brand-new row
/// `cleanup_local` defaults to the OR of the configured SFTP/FTPS cleanup
/// flags; existing rows keep their stored value. Returns whether a row was
/// written.
pub async fn upsert_current_channel_preference(
    prefs: &PreferencesRepo,
    channel_ref: &str,
    cleanup_local_after_sftp: bool,
    cleanup_local_after_ftps: bool,
) -> Result<bool> {
    let trimmed = channel_ref.trim();
    if trimmed.is_empty() || trimmed == "_" {
        return Ok(false);
    }

    let existing = prefs.get(trimmed).await?;
    let (channel_id, channel_title, flags) = match &existing {
        Some(row) => {
            let title = row
                .channel_title
                .clone()
                .filter(|title| !title.is_empty())
                .unwrap_or_else(|| trimmed.to_string());
            let flags = PreferenceFlags {
                check_new: row.check_new,
                auto_download: row.auto_download,
                auto_sftp: row.auto_sftp,
                auto_ftps: row.auto_ftps,
                cleanup_local: row.cleanup_local,
            };
            (row.channel_id.unwrap_or(0), title, flags)
        }
        None => {
            let flags = PreferenceFlags {
                cleanup_local: cleanup_local_after_sftp || cleanup_local_after_ftps,
                ..PreferenceFlags::default()
            };
            (0, trimmed.to_string(), flags)
        }
    };

    prefs
        .upsert_pref(trimmed, channel_id, &channel_title, flags)
        .await?;
    Ok(true)
}

/// Prefix of the `/channels_delete` success message (legacy `Канал удален из
/// истории: {channel_ref}`).
pub const CHANNEL_DELETED_MESSAGE_PREFIX: &str = "Канал удален из истории: ";
/// Prefix of the `/suggest_new_range` error message when resolving the last
/// downloaded message id fails.
pub const SUGGEST_RANGE_ERROR_PREFIX: &str = "Не удалось вычислить диапазон новых: ";

/// Saves a channel's preferences from `POST /channels_preferences_update`.
///
/// A blank ref is rejected with `{ok: false, message: "channel_ref is
/// required"}` (the handler maps that to HTTP 400). A blank title falls back
/// to the ref, matching the legacy route.
pub async fn update_channel_preferences(
    prefs: &PreferencesRepo,
    update: &ChannelPreferencesUpdate,
) -> Result<ApiResult> {
    let channel_ref = update.channel_ref.trim();
    if channel_ref.is_empty() {
        return Ok(ApiResult {
            ok: false,
            message: CHANNEL_REF_REQUIRED_MESSAGE.to_string(),
        });
    }
    let channel_title = if update.channel_title.trim().is_empty() {
        channel_ref.to_string()
    } else {
        update.channel_title.trim().to_string()
    };
    prefs
        .upsert_pref(
            channel_ref,
            update.channel_id,
            &channel_title,
            update.flags(),
        )
        .await?;
    Ok(ApiResult {
        ok: true,
        message: PREFERENCES_SAVED_MESSAGE.to_string(),
    })
}

/// Deletes every stored record for `channel_ref` from `POST /channels_delete`.
///
/// Blank refs are rejected with `{ok: false, message: "channel_ref is
/// required"}` (the handler maps that to HTTP 400). On success the store
/// fan-out removes preferences, state, listing cache and (by resolved channel
/// id) downloads and remote uploads, matching legacy `delete_channel_data`.
pub async fn channels_delete(db: &Db, channel_ref: &str) -> Result<ApiResult> {
    let reference = channel_ref.trim();
    if reference.is_empty() {
        return Ok(ApiResult {
            ok: false,
            message: CHANNEL_REF_REQUIRED_MESSAGE.to_string(),
        });
    }
    delete_channel_data(db, reference).await?;
    Ok(ApiResult {
        ok: true,
        message: format!("{CHANNEL_DELETED_MESSAGE_PREFIX}{reference}"),
    })
}

/// Resolves the effective last downloaded message id for `channel_ref`, the
/// value compared against preview message ids by `/suggest_new_range`.
///
/// Port of legacy `resolve_effective_last_downloaded_message_id`:
/// 1. `channel_state.last_message_id` for the matching `channel_ref`;
/// 2. else the row's `channel_id` → newest downloaded message id
///    (`channel_state.last_message_id` by id, then `MAX(downloads.message_id)`);
/// 3. else the gateway fallback: list the channel's audio messages to learn
///    its peer id(s) and take the newest downloaded message id among them.
pub async fn effective_last_downloaded_message_id(
    gateway: &dyn TelegramGateway,
    states: &ChannelStateRepo,
    downloads: &DownloadsRepo<'_>,
    channel_ref: &str,
) -> Result<i64> {
    let reference = channel_ref.trim();
    let state = states.get_by_ref(reference).await?;
    if let Some(row) = &state
        && row.last_message_id > 0
    {
        return Ok(row.last_message_id);
    }

    let channel_id = state.as_ref().map_or(0, |row| row.channel_id);
    if channel_id > 0 {
        let last = last_downloaded_for_channel_id(states, downloads, channel_id).await?;
        if last > 0 {
            return Ok(last);
        }
    }

    // Gateway fallback: legacy resolves the channel entity and checks the
    // marked/bare peer id variants. The gateway exposes the resolved peer id
    // through the audio messages of the channel, so probe them.
    let messages = gateway.list_audio(reference, 0, DEFAULT_SCAN_LIMIT).await?;
    let mut resolved_ids: Vec<i64> = messages
        .iter()
        .map(|message| message.channel_id)
        .filter(|channel_id| *channel_id != 0)
        .collect();
    resolved_ids.sort_unstable();
    resolved_ids.dedup();

    let mut best = 0i64;
    for id in resolved_ids {
        let last = last_downloaded_for_channel_id(states, downloads, id).await?;
        best = best.max(last);
    }
    Ok(best)
}

/// Legacy `get_last_downloaded_message_id(channel_id)`: the state cursor for
/// the channel id, falling back to the newest `downloads` message id.
async fn last_downloaded_for_channel_id(
    states: &ChannelStateRepo,
    downloads: &DownloadsRepo<'_>,
    channel_id: i64,
) -> Result<i64> {
    if let Some(row) = states.get(channel_id).await?
        && row.last_message_id > 0
    {
        return Ok(row.last_message_id);
    }
    downloads.max_message_id_for_channel(channel_id).await
}

/// Computes the new-chapter range for `/suggest_new_range` from the preview
/// entries and the effective last downloaded message id.
///
/// The range starts at the first preview entry whose `message_id` is greater
/// than `last_downloaded_id` and ends at the number of preview entries
/// (legacy uses `len(preview_cache)` as the upper bound).
pub fn suggest_new_range(
    preview: &[PreviewEntry],
    last_downloaded_id: i64,
) -> SuggestRangeResponse {
    let mut from_index = 0i64;
    for entry in preview {
        if entry.message_id > last_downloaded_id {
            from_index = entry.index;
            break;
        }
    }

    if from_index <= 0 {
        return SuggestRangeResponse {
            ok: true,
            message: SUGGEST_NO_NEW_MESSAGE.to_string(),
            from_index: String::new(),
            to_index: String::new(),
            has_new: false,
            last_downloaded_id,
        };
    }

    SuggestRangeResponse {
        ok: true,
        message: SUGGEST_RANGE_MESSAGE.to_string(),
        from_index: from_index.to_string(),
        to_index: preview.len().to_string(),
        has_new: true,
        last_downloaded_id,
    }
}
