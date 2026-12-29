//! Update check and apply API endpoints (plan task T10.5).
//!
//! * `GET /api/v1/update` → `{current, latest, available, notes}` — asks the
//!   installed [`UpdateService`] whether the release feed advertises a newer
//!   version.
//! * `POST /api/v1/update/apply` — triggers download/install in a background
//!   task and answers `202 Accepted` with `{"status":"started"}`. Progress is
//!   streamed over the SSE bus as `progress` events with id [`UPDATE_PROGRESS_ID`]
//!   and completion/failure as `log` events. A concurrent request is rejected
//!   with `409 Conflict`.
//! * Both endpoints are read-only when the updater is disabled; applying is
//!   refused with `403 Forbidden` while `TGAB_AUTO_UPDATE=0`.
//!
//! Production uses [`RealUpdater`] (the `tgab-updater` crate); tests install an
//! in-memory fake through [`AppDeps::with_updater`].

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tgab_app::state::{AppState, Event, ProgressItem};

use crate::AppDeps;

/// Environment variable that disables update application when set to `0`.
pub const ENV_AUTO_UPDATE: &str = "TGAB_AUTO_UPDATE";
/// Progress stream id used for update download/install events.
pub const UPDATE_PROGRESS_ID: &str = "update";
/// Error body returned by `POST /api/v1/update/apply` when updates are disabled.
pub const MSG_UPDATE_DISABLED: &str = "auto-update is disabled (TGAB_AUTO_UPDATE=0)";
/// Error body returned when a second apply request arrives while one runs.
pub const MSG_UPDATE_IN_PROGRESS: &str = "update already in progress";
/// Log line emitted over SSE after the update service reports success.
pub const MSG_UPDATE_INSTALLED: &str = "Обновление установлено.";
/// Prefix of the SSE log line emitted when applying the update fails.
pub const MSG_UPDATE_FAILED_PREFIX: &str = "Ошибка обновления: ";

/// `GET /api/v1/update` payload: the four documented keys, nothing else.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateStatus {
    /// Running application version.
    pub current: String,
    /// Newest version advertised by the feed (equals `current` when no update).
    pub latest: String,
    /// Whether `latest` is a newer version that can be installed.
    pub available: bool,
    /// Release notes for the available update (empty when none).
    pub notes: String,
}

/// Checks the release feed and applies updates in the background.
///
/// Production uses [`RealUpdater`]; tests inject fakes through
/// [`AppDeps::with_updater`]. Implementations of [`UpdateService::apply`] emit
/// progress through [`emit_update_progress`] on the shared [`AppState`] so
/// `GET /api/v1/events` forwards it to clients.
#[async_trait]
pub trait UpdateService: Send + Sync {
    /// Checks whether a newer release is available.
    async fn check(&self) -> Result<UpdateStatus, String>;

    /// Downloads and installs the available update, emitting progress through
    /// `state`. Called inside a background task started by the apply handler.
    async fn apply(&self, state: &AppState) -> Result<(), String>;
}

/// Production [`UpdateService`] backed by the `tgab-updater` crate.
#[derive(Debug, Clone)]
pub struct RealUpdater {
    current_version: String,
    feed_url: String,
    shutdown: Option<tokio_util::sync::CancellationToken>,
}

impl RealUpdater {
    /// Creates an updater for the compiled-in application version and the
    /// default GitHub Releases feed.
    pub fn new() -> Self {
        Self {
            current_version: env!("CARGO_PKG_VERSION").to_string(),
            feed_url: tgab_updater::DEFAULT_FEED_URL.to_string(),
            shutdown: None,
        }
    }

    /// Creates an updater against an explicit version/feed (used by tests and
    /// release-feed overrides).
    pub fn with_feed(current_version: impl Into<String>, feed_url: impl Into<String>) -> Self {
        Self {
            current_version: current_version.into(),
            feed_url: feed_url.into(),
            shutdown: None,
        }
    }

    /// Sets the token cancelled once a verified update has been installed so
    /// the app shuts down gracefully and the new version can take over.
    pub fn with_shutdown(mut self, shutdown: tokio_util::sync::CancellationToken) -> Self {
        self.shutdown = Some(shutdown);
        self
    }
}

impl Default for RealUpdater {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl UpdateService for RealUpdater {
    async fn check(&self) -> Result<UpdateStatus, String> {
        let upgrade = tgab_updater::check(&self.current_version, &self.feed_url)
            .await
            .map_err(|err| err.to_string())?;
        Ok(match upgrade {
            Some(upgrade) => UpdateStatus {
                current: self.current_version.clone(),
                latest: upgrade.latest.to_string(),
                available: true,
                notes: upgrade.notes,
            },
            None => UpdateStatus {
                current: self.current_version.clone(),
                latest: self.current_version.clone(),
                available: false,
                notes: String::new(),
            },
        })
    }

    async fn apply(&self, state: &AppState) -> Result<(), String> {
        let upgrade = tgab_updater::check(&self.current_version, &self.feed_url)
            .await
            .map_err(|err| format!("check update feed: {err}"))?
            .ok_or_else(|| "no update available".to_string())?;
        let asset_key = platform_asset_key();
        let asset = upgrade
            .asset(asset_key)
            .ok_or_else(|| format!("update {} has no {asset_key} asset", upgrade.latest))?;
        let dest = update_download_path(&upgrade.latest.to_string(), &asset.url);
        emit_update_progress(state, Some(0), "downloading");
        let path = tgab_updater::download_and_verify(asset, &dest)
            .await
            .map_err(|err| format!("download update: {err}"))?;
        emit_update_progress(state, Some(100), "downloading");
        state.emit(Event::Log {
            line: format!("Обновление {} загружено и проверено.", upgrade.latest),
        });
        emit_update_progress(state, None, "installing");
        let needs_shutdown = install_downloaded_update(&path)?;
        // The installer (or the restarted portable exe) needs this process to
        // exit: cancel the shutdown token so `tgab serve` stops gracefully.
        if needs_shutdown && let Some(shutdown) = &self.shutdown {
            shutdown.cancel();
        }
        Ok(())
    }
}

/// `GET /api/v1/update`: report the current/latest versions and availability.
pub async fn update_status_handler(State(deps): State<AppDeps>) -> (StatusCode, Json<Value>) {
    let service = service_for(&deps);
    match service.check().await {
        Ok(status) => (
            StatusCode::OK,
            Json(json!({
                "current": status.current,
                "latest": status.latest,
                "available": status.available,
                "notes": status.notes,
            })),
        ),
        Err(err) => (StatusCode::BAD_GATEWAY, Json(json!({"error": err}))),
    }
}

/// `POST /api/v1/update/apply`: start download/install in a background task.
pub async fn update_apply_handler(State(deps): State<AppDeps>) -> (StatusCode, Json<Value>) {
    if !deps.auto_update_enabled {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": MSG_UPDATE_DISABLED})),
        );
    }
    if deps.update_running.swap(true, Ordering::SeqCst) {
        return (
            StatusCode::CONFLICT,
            Json(json!({"error": MSG_UPDATE_IN_PROGRESS})),
        );
    }

    let service = service_for(&deps);
    let state = Arc::clone(&deps.state);
    let running = Arc::clone(&deps.update_running);
    tokio::spawn(async move {
        let result = service.apply(state.as_ref()).await;
        running.store(false, Ordering::SeqCst);
        match result {
            Ok(()) => state.emit(Event::Log {
                line: MSG_UPDATE_INSTALLED.to_string(),
            }),
            Err(err) => {
                state.emit(Event::Progress {
                    id: UPDATE_PROGRESS_ID.to_string(),
                    item: ProgressItem {
                        state: Some("error".to_string()),
                        error: Some(err.clone()),
                        updated_at: clock_hms(),
                        ..ProgressItem::default()
                    },
                });
                state.emit(Event::Log {
                    line: format!("{MSG_UPDATE_FAILED_PREFIX}{err}"),
                });
            }
        }
    });

    (StatusCode::ACCEPTED, Json(json!({"status": "started"})))
}

/// Resolves the installed updater or builds the production one.
fn service_for(deps: &AppDeps) -> Arc<dyn UpdateService> {
    deps.updater
        .clone()
        .unwrap_or_else(|| Arc::new(RealUpdater::new().with_shutdown(deps.shutdown.clone())))
}

/// Emits an update progress entry on the SSE bus (`progress` event with id
/// [`UPDATE_PROGRESS_ID`]).
pub fn emit_update_progress(state: &AppState, percent: Option<i64>, status: &str) {
    state.emit(Event::Progress {
        id: UPDATE_PROGRESS_ID.to_string(),
        item: ProgressItem {
            percent,
            state: Some(status.to_string()),
            updated_at: clock_hms(),
            ..ProgressItem::default()
        },
    });
}

/// Parses a raw `TGAB_AUTO_UPDATE` value; unset/empty means enabled, `0` /
/// `false` / `no` / `off` disable update application.
pub fn auto_update_enabled(raw: Option<&str>) -> bool {
    match raw.map(str::trim) {
        None | Some("") => true,
        Some(value) => !matches!(
            value.to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        ),
    }
}

/// Reads `TGAB_AUTO_UPDATE` from the process environment.
pub fn auto_update_enabled_from_env() -> bool {
    auto_update_enabled(std::env::var(ENV_AUTO_UPDATE).ok().as_deref())
}

/// Asset key published in `latest.json` for the current platform.
fn platform_asset_key() -> &'static str {
    if cfg!(windows) {
        "windows-x64-setup"
    } else {
        "linux-x64"
    }
}

/// Chooses a temp-file destination for the downloaded update asset.
fn update_download_path(version: &str, asset_url: &str) -> PathBuf {
    let raw = asset_url.rsplit('/').next().unwrap_or_default();
    let filename = sanitize_path_component(raw, "tgab-update.exe");
    let version = sanitize_path_component(version, "0.0.0");
    std::env::temp_dir().join(format!("tgab-update-{version}-{filename}"))
}

fn sanitize_path_component(raw: &str, fallback: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_') {
                ch
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches('.');
    if trimmed.is_empty() {
        fallback.to_string()
    } else {
        trimmed.to_string()
    }
}

/// Installs the verified update via `tgab-updater` (plan task T10.4): Inno
/// Setup installer for installed builds, in-place swap + restart for portable
/// builds. Returns whether the running app must shut down afterwards.
#[cfg(windows)]
fn install_downloaded_update(path: &Path) -> Result<bool, String> {
    let outcome = tgab_updater::install_windows(path)
        .map_err(|err| format!("install update {}: {err:#}", path.display()))?;
    Ok(outcome.requires_shutdown())
}

#[cfg(not(windows))]
fn install_downloaded_update(path: &Path) -> Result<bool, String> {
    Err(format!(
        "update installation is not supported on this platform (downloaded {})",
        path.display()
    ))
}

fn clock_hms() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0);
    let day = secs % 86_400;
    format!("{:02}:{:02}:{:02}", day / 3600, (day % 3600) / 60, day % 60)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_update_enabled_parses_env_values() {
        assert!(auto_update_enabled(None));
        assert!(auto_update_enabled(Some("")));
        assert!(auto_update_enabled(Some("1")));
        assert!(auto_update_enabled(Some("true")));
        assert!(!auto_update_enabled(Some("0")));
        assert!(!auto_update_enabled(Some("false")));
        assert!(!auto_update_enabled(Some("OFF")));
        assert!(!auto_update_enabled(Some(" 0 ")));
    }

    #[test]
    fn update_download_path_sanitizes_asset_name() {
        let path = update_download_path(
            "2.1.0",
            "https://example.com/releases/v2.1.0/tgab-windows-x64-setup.exe",
        );
        assert_eq!(
            path.file_name().and_then(|name| name.to_str()),
            Some("tgab-update-2.1.0-tgab-windows-x64-setup.exe")
        );

        let dirty = update_download_path("2.1.0+1", "https://example.com/../evil name?.exe");
        let name = dirty
            .file_name()
            .and_then(|name| name.to_str())
            .expect("file name");
        assert_eq!(name, "tgab-update-2.1.0_1-evil_name_.exe");
    }

    #[test]
    fn platform_asset_key_matches_platform() {
        if cfg!(windows) {
            assert_eq!(platform_asset_key(), "windows-x64-setup");
        } else {
            assert_eq!(platform_asset_key(), "linux-x64");
        }
    }

    #[test]
    fn update_status_serializes_exact_keys() {
        let value = serde_json::to_value(UpdateStatus {
            current: "2.0.0".to_string(),
            latest: "2.1.0".to_string(),
            available: true,
            notes: "notes".to_string(),
        })
        .expect("serializes");
        assert_eq!(
            value,
            json!({
                "current": "2.0.0",
                "latest": "2.1.0",
                "available": true,
                "notes": "notes",
            })
        );
    }
}
