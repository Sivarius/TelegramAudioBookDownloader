//! Channel management HTTP endpoints (plan task T7.6b).
//!
//! Ports the four JSON routes from `legacy-python/src/web/routes_basic.py`
//! (lines 156-273) onto the `tgab-app` channel logic and `tgab-store`
//! repositories:
//!
//! - `POST /channels_status` — persists the periodic-check toggle, then
//!   returns the cached saved-channel listing or (with `refresh=1`) a live
//!   check through the installed Telegram gateway. Validation errors on the
//!   live path respond HTTP 400 with the legacy `{ok, message, items: []}`.
//! - `POST /channels_delete` — requires a non-empty `channel_ref` (HTTP 400
//!   otherwise) and removes all stored data for the channel.
//! - `POST /channels_preferences_update` — validates the settings, saves the
//!   channel flags, and on success persists the cleanup flags into
//!   `app_settings` alongside the regular settings rows.
//! - `POST /suggest_new_range` — computes the new-chapter range from the
//!   shared preview cache (fetching a preview when the cache is empty) and
//!   the effective last downloaded message id.
//!
//! Handlers stay thin: parsing, persistence and the decision logic live in
//! [`crate::forms`] and [`tgab_app::channels`].

use std::collections::BTreeMap;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use tgab_app::channels::{
    CHANNEL_REF_REQUIRED_MESSAGE, ChannelPreferencesUpdate, ChannelStatusOptions, PreviewEntry,
    SUGGEST_RANGE_ERROR_PREFIX, channels_delete, collect_saved_channels_cached,
    collect_saved_channels_status, effective_last_downloaded_message_id, suggest_channel_required,
    suggest_new_range, suggest_no_preview, update_channel_preferences,
};
use tgab_store::channel_state_repo::ChannelStateRepo;
use tgab_store::downloads_repo::DownloadsRepo;
use tgab_store::preferences_repo::PreferencesRepo;

use crate::preview::preview_of;
use crate::{AppDeps, forms};

/// JSON response with `status` and the serialized `value`.
fn json_response<T: Serialize>(status: StatusCode, value: T) -> Response {
    (status, Json(value)).into_response()
}

/// `{"ok": false, "message": message}` response.
fn message_error(status: StatusCode, message: impl Into<String>) -> Response {
    json_response(
        status,
        serde_json::json!({"ok": false, "message": message.into()}),
    )
}

/// Legacy `bool(form.get(key, False))` truthiness: any present, non-empty
/// value counts as set.
fn form_flag(raw: &BTreeMap<String, String>, key: &str) -> bool {
    raw.get(key).is_some_and(|value| !value.is_empty())
}

/// Persists the raw `ENABLE_PERIODIC_CHECKS` flag (legacy
/// `_store_enable_periodic_checks`) when a settings store is installed.
async fn persist_periodic_toggle(
    deps: &AppDeps,
    raw: &BTreeMap<String, String>,
) -> Result<(), Response> {
    let Some(store) = &deps.settings_store else {
        return Ok(());
    };
    let entries = [forms::enable_periodic_checks_entry(form_flag(
        raw,
        "enable_periodic_checks",
    ))];
    store
        .save_all(&entries)
        .await
        .map_err(|message| message_error(StatusCode::INTERNAL_SERVER_ERROR, message))
}

/// `POST /channels_status`: cached listing or live status check.
pub async fn channels_status_handler(State(deps): State<AppDeps>, body: String) -> Response {
    let raw = forms::parse_form_urlencoded(&body);
    if let Err(response) = persist_periodic_toggle(&deps, &raw).await {
        return response;
    }
    let Some(db) = deps.db.as_ref() else {
        return json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            serde_json::json!({
                "ok": false,
                "message": "database is not configured",
                "items": [],
            }),
        );
    };
    let prefs = PreferencesRepo::new(db);
    let states = ChannelStateRepo::new(db);

    let result = if raw.get("refresh").map(String::as_str) == Some("1") {
        let values = match forms::load_saved_values(&deps).await {
            Ok(values) => values,
            Err(message) => return message_error(StatusCode::INTERNAL_SERVER_ERROR, message),
        };
        let settings = match forms::build_submitted_settings(&values, &body, false) {
            Ok((_form, settings, _)) => settings,
            Err(message) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    serde_json::json!({"ok": false, "message": message, "items": []}),
                );
            }
        };
        let Some(gateway) = deps.telegram_gateway.as_deref() else {
            return message_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "telegram gateway is not configured",
            );
        };
        let options = ChannelStatusOptions {
            auto_check_interval_seconds: settings.auto_check_interval_secs,
            worker_busy: deps.state.status().running,
            ..Default::default()
        };
        collect_saved_channels_status(gateway, &prefs, &states, &options).await
    } else {
        collect_saved_channels_cached(&prefs, &states).await
    };

    match result {
        Ok(list) => json_response(StatusCode::OK, list),
        Err(err) => message_error(StatusCode::INTERNAL_SERVER_ERROR, format!("{err:#}")),
    }
}

/// `POST /channels_delete`: delete every stored record of a channel.
pub async fn channels_delete_handler(State(deps): State<AppDeps>, body: String) -> Response {
    let raw = forms::parse_form_urlencoded(&body);
    let channel_ref = raw
        .get("channel_ref")
        .map(|value| value.trim())
        .unwrap_or("");
    if channel_ref.is_empty() {
        return message_error(StatusCode::BAD_REQUEST, CHANNEL_REF_REQUIRED_MESSAGE);
    }
    let Some(db) = deps.db.as_ref() else {
        return message_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "database is not configured",
        );
    };
    match channels_delete(db, channel_ref).await {
        Ok(result) if result.ok => json_response(StatusCode::OK, result),
        Ok(result) => json_response(StatusCode::BAD_REQUEST, result),
        Err(err) => message_error(StatusCode::INTERNAL_SERVER_ERROR, format!("{err:#}")),
    }
}

/// `POST /channels_preferences_update`: persist channel flags and cleanup
/// settings.
pub async fn channels_preferences_update_handler(
    State(deps): State<AppDeps>,
    body: String,
) -> Response {
    let raw = forms::parse_form_urlencoded(&body);
    if let Err(response) = persist_periodic_toggle(&deps, &raw).await {
        return response;
    }
    let values = match forms::load_saved_values(&deps).await {
        Ok(values) => values,
        Err(message) => return message_error(StatusCode::INTERNAL_SERVER_ERROR, message),
    };
    let (form, mut settings) = match forms::build_submitted_settings(&values, &body, false) {
        Ok((form, settings, _)) => (form, settings),
        Err(message) => return message_error(StatusCode::BAD_REQUEST, message),
    };
    let Some(db) = deps.db.as_ref() else {
        return message_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "database is not configured",
        );
    };
    let prefs = PreferencesRepo::new(db);
    let update = ChannelPreferencesUpdate {
        channel_ref: raw
            .get("channel_ref")
            .map(|value| value.trim().to_string())
            .unwrap_or_default(),
        channel_id: forms::safe_int(raw.get("channel_id").map(String::as_str).unwrap_or("0"), 0),
        channel_title: raw
            .get("channel_title")
            .map(|value| value.trim().to_string())
            .unwrap_or_default(),
        check_new: raw.get("check_new").map(String::as_str) == Some("1"),
        auto_download: raw.get("auto_download").map(String::as_str) == Some("1"),
        auto_sftp: raw.get("auto_sftp").map(String::as_str) == Some("1"),
        auto_ftps: raw.get("auto_ftps").map(String::as_str) == Some("1"),
        cleanup_local: raw.get("cleanup_local").map(String::as_str) == Some("1"),
    };

    let result = match update_channel_preferences(&prefs, &update).await {
        Ok(result) => result,
        Err(err) => return message_error(StatusCode::INTERNAL_SERVER_ERROR, format!("{err:#}")),
    };
    if !result.ok {
        return json_response(StatusCode::BAD_REQUEST, result);
    }

    settings.cleanup_local_after_sftp = update.cleanup_local;
    settings.cleanup_local_after_ftps = update.cleanup_local;
    if let Err(response) = forms::persist_settings(&deps, &form, &settings).await {
        return response;
    }
    json_response(StatusCode::OK, result)
}

/// `POST /suggest_new_range`: compute the new-chapter range from the preview
/// cache and the effective last downloaded message id.
pub async fn suggest_new_range_handler(State(deps): State<AppDeps>, body: String) -> Response {
    let values = match forms::load_saved_values(&deps).await {
        Ok(values) => values,
        Err(message) => return message_error(StatusCode::INTERNAL_SERVER_ERROR, message),
    };
    let settings = match forms::build_submitted_settings(&values, &body, false) {
        Ok((_form, settings, _)) => settings,
        Err(message) => return message_error(StatusCode::BAD_REQUEST, message),
    };
    let channel_ref = settings
        .channel_id
        .as_deref()
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    if channel_ref.is_empty() {
        return json_response(StatusCode::OK, suggest_channel_required());
    }

    let (mut preview, _, _) = deps.preview_cache.snapshot();
    if preview.is_empty() {
        let provider = preview_of(&deps);
        let (ok, _, items) = provider.fetch_preview(&settings).await;
        preview = if ok { items } else { Vec::new() };
        deps.preview_cache.set_preview(preview.clone());
    }
    if preview.is_empty() {
        return json_response(StatusCode::OK, suggest_no_preview());
    }

    let Some(db) = deps.db.as_ref() else {
        return message_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "database is not configured",
        );
    };
    let Some(gateway) = deps.telegram_gateway.as_deref() else {
        return message_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "telegram gateway is not configured",
        );
    };
    let states = ChannelStateRepo::new(db);
    let downloads = DownloadsRepo::new(db);
    let last_downloaded_id = match effective_last_downloaded_message_id(
        gateway,
        &states,
        &downloads,
        &channel_ref,
    )
    .await
    {
        Ok(id) => id,
        Err(err) => {
            return json_response(
                StatusCode::OK,
                serde_json::json!({
                    "ok": false,
                    "message": format!("{SUGGEST_RANGE_ERROR_PREFIX}{err}"),
                }),
            );
        }
    };

    let entries: Vec<PreviewEntry> = preview
        .iter()
        .map(|item| PreviewEntry {
            message_id: item.message_id,
            index: item.index,
        })
        .collect();
    json_response(
        StatusCode::OK,
        suggest_new_range(&entries, last_downloaded_id),
    )
}
