//! Preview endpoints (plan task T7.4): `POST /preview` and `POST /preview_ftps`.
//!
//! Ports the legacy handlers from `legacy-python/src/web/routes_basic.py` and
//! the preview listing sources from `legacy-python/src/web/ops/telegram_ops.py`
//! and `legacy-python/src/web/ops/ftps_ops.py`:
//!
//! * `POST /preview` builds the settings form (channel required), persists the
//!   settings plus the legacy `ENABLE_PERIODIC_CHECKS` flag, calls the preview
//!   provider and caches the fetched rows (cleared on failure). The rendered
//!   page carries the legacy combined banner:
//!   `proxy_message sftp_message ftps_message preview_message`.
//! * `POST /preview_ftps` builds the settings form without requiring a channel,
//!   prefers the remote directory listing, caches the rows and stores the
//!   returned message as the remote preview meta line; validation errors and
//!   fetch failures keep HTTP 200 HTML like the legacy FastAPI routes.
//!
//! Both routes render the full index page (the ported `preview_block.html`
//! partial included) because `static/js/main.js` swaps the `tbody` from the
//! returned document. Fetching is abstracted behind [`PreviewProvider`] so
//! tests use in-memory fakes; production uses [`RealPreviewProvider`].

use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use tgab_config::Settings;
use tgab_config::naming::sanitize_folder_name;
use tgab_store::Db;
use tgab_store::channel_state_repo::ChannelStateRepo;
use tgab_telegram::credentials;
use tgab_telegram::gateway::TelegramGateway;
use tgab_telegram::grammers_client::GrammersGateway;
use tgab_upload::ftps::{FtpTransport, FtpsError, FtpsOptions, RawFtpsOptions, SuppaFtpTransport};
use tgab_upload::ftps_encoding::ListingDecoder;

use crate::templates::{FtpsRemotePreviewItem, PreviewItem};
use crate::{AppDeps, forms};

/// Maximum number of Telegram audio messages fetched for the preview
/// (legacy `PREVIEW_LIMIT`).
pub const PREVIEW_LIMIT: usize = 10_000;

/// Maximum number of FTPS entries fetched per directory for the remote
/// preview (legacy `fetch_ftps_preview` default `limit=300`).
pub const FTPS_PREVIEW_LIMIT: usize = 300;

/// Message shown when the FTPS endpoint is called without FTPS configured.
pub const MSG_FTPS_DISABLED: &str = "FTPS не используется.";

/// Message shown when the Telegram session is not authorized.
pub const MSG_NOT_AUTHORIZED: &str = "Сначала выполните авторизацию.";

/// One preview listing source (Telegram audio or FTPS remote directory).
///
/// Production uses [`RealPreviewProvider`]; tests install fakes through
/// [`AppDeps::with_preview_provider`].
#[async_trait]
pub trait PreviewProvider: Send + Sync {
    /// Legacy `fetch_preview`: returns `(ok, message, rows)`.
    async fn fetch_preview(&self, settings: &Settings) -> (bool, String, Vec<PreviewItem>);

    /// Legacy `fetch_ftps_preview`: returns `(ok, message, rows)`.
    async fn fetch_ftps_preview(
        &self,
        settings: &Settings,
    ) -> (bool, String, Vec<FtpsRemotePreviewItem>);
}

/// In-memory preview caches shared with the index renderer.
///
/// Mirrors the legacy module-level runtime caches: the audio preview rows, the
/// FTPS remote preview rows and the FTPS meta line.
#[derive(Clone, Default)]
pub struct PreviewCache {
    inner: Arc<RwLock<PreviewCacheState>>,
}

#[derive(Default)]
struct PreviewCacheState {
    preview: Vec<PreviewItem>,
    ftps_remote_preview: Vec<FtpsRemotePreviewItem>,
    ftps_remote_preview_meta: String,
}

impl PreviewCache {
    /// Creates an empty preview cache.
    pub fn new() -> Self {
        Self::default()
    }

    /// Snapshots `(preview, ftps_remote_preview, ftps_remote_preview_meta)`.
    pub fn snapshot(&self) -> (Vec<PreviewItem>, Vec<FtpsRemotePreviewItem>, String) {
        let state = self.inner.read().expect("preview cache lock");
        (
            state.preview.clone(),
            state.ftps_remote_preview.clone(),
            state.ftps_remote_preview_meta.clone(),
        )
    }

    /// Replaces the Telegram audio preview rows (legacy `_set_preview_cache`).
    pub fn set_preview(&self, items: Vec<PreviewItem>) {
        self.inner.write().expect("preview cache lock").preview = items;
    }

    /// Replaces the FTPS remote preview rows (legacy
    /// `_set_ftps_remote_preview_cache`).
    pub fn set_ftps_remote_preview(&self, items: Vec<FtpsRemotePreviewItem>) {
        self.inner
            .write()
            .expect("preview cache lock")
            .ftps_remote_preview = items;
    }

    /// Stores the FTPS remote preview meta line (legacy
    /// `_set_ftps_remote_preview_meta`).
    pub fn set_ftps_remote_preview_meta(&self, message: String) {
        self.inner
            .write()
            .expect("preview cache lock")
            .ftps_remote_preview_meta = message;
    }
}

/// Production [`PreviewProvider`] backed by the Telegram gateway and the FTPS
/// transport.
///
/// Holds the database handle so the FTPS preview can resolve the channel's
/// download folder name (`channel_state.download_folder` / `channel_title`)
/// exactly like the legacy `fetch_ftps_preview` did.
#[derive(Debug, Default, Clone)]
pub struct RealPreviewProvider {
    db: Option<Db>,
}

impl RealPreviewProvider {
    /// Creates the production preview provider.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates the production preview provider with a database handle used to
    /// resolve the channel folder name for the remote FTPS preview.
    pub fn with_db(db: Option<Db>) -> Self {
        Self { db }
    }
}

#[async_trait]
impl PreviewProvider for RealPreviewProvider {
    async fn fetch_preview(&self, settings: &Settings) -> (bool, String, Vec<PreviewItem>) {
        let channel_ref = settings.channel_id.as_deref().unwrap_or("").trim();
        let (api_id, api_hash) =
            match credentials::try_resolve(settings.api_id, settings.api_hash.as_deref()) {
                Ok(resolved) => resolved,
                Err(err) => {
                    return (false, format!("Ошибка предпросмотра: {err}"), Vec::new());
                }
            };
        let gateway = match &settings.proxy {
            tgab_config::ProxyConfig::None => {
                GrammersGateway::connect_path(&settings.session_path, api_id, &api_hash)
            }
            proxy => GrammersGateway::connect_path_with_proxy(
                &settings.session_path,
                api_id,
                &api_hash,
                proxy,
            ),
        };
        let gateway = match gateway {
            Ok(gateway) => gateway,
            Err(err) => {
                return (false, format!("Ошибка предпросмотра: {err}"), Vec::new());
            }
        };
        match gateway.is_authorized().await {
            Ok(true) => {}
            Ok(false) => return (false, MSG_NOT_AUTHORIZED.to_string(), Vec::new()),
            Err(err) => {
                return (false, format!("Ошибка предпросмотра: {err}"), Vec::new());
            }
        }
        let messages = match gateway.list_audio(channel_ref, 0, PREVIEW_LIMIT).await {
            Ok(messages) => messages,
            Err(err) => {
                return (false, format!("Ошибка предпросмотра: {err}"), Vec::new());
            }
        };
        let items: Vec<PreviewItem> = messages
            .into_iter()
            .enumerate()
            .map(|(index, message)| {
                let title = if message.file_name.is_empty() {
                    "audio".to_string()
                } else {
                    message.file_name.clone()
                };
                let title = title.replace(['\n', '\r'], " ");
                let title = title.chars().take(80).collect::<String>();
                PreviewItem {
                    index: (index + 1) as i64,
                    message_id: i64::from(message.message_id),
                    downloaded: false,
                    remote_uploaded: false,
                    title,
                    date: message.date.format("%Y-%m-%d %H:%M").to_string(),
                }
            })
            .collect();
        let message = format!("Найдено аудио: {}", items.len());
        (true, message, items)
    }

    async fn fetch_ftps_preview(
        &self,
        settings: &Settings,
    ) -> (bool, String, Vec<FtpsRemotePreviewItem>) {
        let Some(ftps) = settings.ftps.as_ref() else {
            return (false, MSG_FTPS_DISABLED.to_string(), Vec::new());
        };
        match fetch_ftps_listing(self.db.as_ref(), settings, ftps).await {
            Ok((message, rows)) => (true, message, rows),
            Err(err) => (false, format!("FTPS preview error: {err}"), Vec::new()),
        }
    }
}

fn ftps_options_for(ftps: &tgab_config::FtpsConfig) -> Result<FtpsOptions, FtpsError> {
    let raw = RawFtpsOptions {
        host: ftps.host.clone(),
        port: i32::from(ftps.port),
        username: ftps.username.clone(),
        password: ftps.password.clone(),
        security_mode: ftps.security_mode.clone(),
        verify_tls: ftps.verify_tls,
        passive_mode: ftps.passive_mode,
        encoding: ftps.encoding.clone(),
    };
    FtpsOptions::from_raw(raw)
}

async fn fetch_ftps_listing(
    db: Option<&Db>,
    settings: &Settings,
    ftps: &tgab_config::FtpsConfig,
) -> Result<(String, Vec<FtpsRemotePreviewItem>), FtpsError> {
    let options = ftps_options_for(ftps)?;
    let channel_ref = settings
        .channel_id
        .as_deref()
        .unwrap_or("")
        .trim()
        .to_string();
    let channel_folder = resolve_channel_folder(db, &channel_ref).await;
    let mut transport = SuppaFtpTransport::new();
    let outcome = (|| -> Result<(String, Vec<FtpsRemotePreviewItem>), FtpsError> {
        transport.connect_and_login(&options)?;
        let base_remote_raw = ftps.remote_dir.trim();
        let base_remote = if base_remote_raw.is_empty() {
            "/"
        } else {
            base_remote_raw
        };
        let channel_remote = join_remote(base_remote, &channel_folder);

        let mut decoder = ListingDecoder::new(&options.encoding);
        let (base_entries, _) = transport.list_dir_detailed_with_encoding(
            base_remote,
            FTPS_PREVIEW_LIMIT.max(20),
            &mut decoder,
        );
        let (channel_entries, channel_source_label) = transport.list_dir_detailed_with_encoding(
            channel_remote.as_str(),
            FTPS_PREVIEW_LIMIT,
            &mut decoder,
        );

        let mut rows: Vec<FtpsRemotePreviewItem> = channel_entries
            .into_iter()
            .map(|entry| remote_row("channel", entry, &channel_source_label))
            .collect();

        if rows.is_empty() {
            let base_count = base_entries.len();
            rows = base_entries
                .into_iter()
                .map(|entry| remote_row("base", entry, ""))
                .collect();
            if rows.is_empty() {
                let (root_items, _) =
                    transport.list_dir_detailed_with_encoding(".", 50, &mut decoder);
                rows = vec![
                    FtpsRemotePreviewItem {
                        scope: "info".to_string(),
                        kind: "info".to_string(),
                        name: "channel dir empty/missing".to_string(),
                        size: String::new(),
                        modify: String::new(),
                        path: channel_remote.clone(),
                        list_source: String::new(),
                    },
                    FtpsRemotePreviewItem {
                        scope: "info".to_string(),
                        kind: "info".to_string(),
                        name: "base dir entries: 0".to_string(),
                        size: String::new(),
                        modify: String::new(),
                        path: base_remote.to_string(),
                        list_source: String::new(),
                    },
                    FtpsRemotePreviewItem {
                        scope: "info".to_string(),
                        kind: "info".to_string(),
                        name: format!("cwd entries: {}", root_items.len()),
                        size: String::new(),
                        modify: String::new(),
                        path: ".".to_string(),
                        list_source: ".".to_string(),
                    },
                ];
            }
            return Ok((
                format!(
                    "FTPS preview: channel dir empty/missing ({channel_remote}), base dir ({base_remote}) entries={base_count}."
                ),
                rows,
            ));
        }

        Ok((
            format!("FTPS preview: {} entries from {channel_remote}", rows.len()),
            rows,
        ))
    })();
    let _ = transport.quit();
    outcome
}

/// Legacy `fetch_ftps_preview` folder rule: prefer the basename of the recorded
/// `channel_state.download_folder` (the folder v1 actually downloaded into and
/// uploaded from), otherwise the sanitized channel title, and finally the raw
/// channel reference (`"_"` when even that is missing).
fn channel_folder_name(
    channel_ref: &str,
    channel_title: Option<&str>,
    download_folder: Option<&str>,
) -> String {
    let download_folder = download_folder.unwrap_or("").trim();
    if !download_folder.is_empty() {
        // `Path(...).name` semantics: trailing separators are ignored.
        let trimmed = download_folder.trim_end_matches(['/', '\\']);
        let base = trimmed.rsplit(['/', '\\']).next().unwrap_or("").trim();
        if !base.is_empty() {
            return base.to_string();
        }
    }
    let title = channel_title.unwrap_or("").trim();
    let source = if !title.is_empty() {
        title
    } else if !channel_ref.trim().is_empty() {
        channel_ref.trim()
    } else {
        "_"
    };
    sanitize_folder_name(source)
}

/// Resolves the remote channel folder for the FTPS preview from
/// `channel_state`, mirroring the legacy `fetch_ftps_preview` lookup by
/// `channel_ref` (no row → raw ref / `"_"` fallback).
async fn resolve_channel_folder(db: Option<&Db>, channel_ref: &str) -> String {
    let channel_ref = channel_ref.trim();
    if channel_ref.is_empty() {
        return channel_folder_name(channel_ref, None, None);
    }
    let row = match db {
        Some(db) => ChannelStateRepo::new(db)
            .get_by_ref(channel_ref)
            .await
            .ok()
            .flatten(),
        None => None,
    };
    match row {
        Some(row) => channel_folder_name(
            channel_ref,
            row.channel_title.as_deref(),
            row.download_folder.as_deref(),
        ),
        None => channel_folder_name(channel_ref, None, None),
    }
}

fn join_remote(base: &str, name: &str) -> String {
    if base == "/" {
        format!("/{name}")
    } else {
        format!("{}/{}", base.trim_end_matches('/'), name)
    }
}

fn remote_row(
    scope: &str,
    entry: tgab_upload::ftps::RemoteListEntry,
    list_source: &str,
) -> FtpsRemotePreviewItem {
    FtpsRemotePreviewItem {
        scope: scope.to_string(),
        kind: entry.item_type,
        name: entry.name,
        size: entry.size,
        modify: entry.modify,
        path: entry.path,
        list_source: list_source.to_string(),
    }
}

pub(crate) fn preview_of(deps: &AppDeps) -> Arc<dyn PreviewProvider> {
    deps.preview_provider
        .clone()
        .unwrap_or_else(|| Arc::new(RealPreviewProvider::with_db(deps.db.clone())))
}

/// Persists the 35 settings keys plus the raw `ENABLE_PERIODIC_CHECKS` flag,
/// matching the legacy handlers which store the checkbox before building
/// settings (`_store_enable_periodic_checks`).
async fn persist_preview_settings(
    deps: &AppDeps,
    body: &str,
    form: &crate::templates::FormView,
    settings: &Settings,
) -> Result<(), Response> {
    let Some(store) = &deps.settings_store else {
        return Ok(());
    };
    let raw = forms::parse_form_urlencoded(body);
    let enable_periodic_checks = raw
        .get("enable_periodic_checks")
        .is_some_and(|value| !value.is_empty());
    let mut entries = forms::settings_entries(form, settings);
    entries.push(forms::enable_periodic_checks_entry(enable_periodic_checks));
    store
        .save_all(&entries)
        .await
        .map_err(|message| (StatusCode::INTERNAL_SERVER_ERROR, message).into_response())
}

/// `POST /preview`: refresh the Telegram audio preview cache and re-render
/// the index page with the legacy combined status banner.
pub async fn refresh_preview_handler(State(deps): State<AppDeps>, body: String) -> Response {
    let (form, settings) = match forms::parse_submitted_settings(&deps, &body, true).await {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    if let Err(response) = persist_preview_settings(&deps, &body, &form, &settings).await {
        return response;
    }

    let provider = preview_of(&deps);
    let (preview_ok, preview_message, items) = provider.fetch_preview(&settings).await;
    deps.preview_cache
        .set_preview(if preview_ok { items } else { Vec::new() });

    let runtime = deps.state.status();
    let combined = format!(
        "{} {} {} {}",
        runtime.proxy_message, runtime.sftp_message, runtime.ftps_message, preview_message
    );
    forms::render_index(&deps, form, combined)
}

/// `POST /preview_ftps`: refresh the FTPS remote directory preview cache and
/// meta line, then re-render the index page with the returned message.
pub async fn refresh_ftps_preview_handler(State(deps): State<AppDeps>, body: String) -> Response {
    let (form, settings) = match forms::parse_submitted_settings(&deps, &body, false).await {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    if let Err(response) = persist_preview_settings(&deps, &body, &form, &settings).await {
        return response;
    }

    let provider = preview_of(&deps);
    let (ok, message, items) = provider.fetch_ftps_preview(&settings).await;
    deps.preview_cache
        .set_ftps_remote_preview(if ok { items } else { Vec::new() });
    deps.preview_cache
        .set_ftps_remote_preview_meta(message.clone());
    forms::render_index(&deps, form, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_folder_prefers_download_folder_basename() {
        assert_eq!(
            channel_folder_name(
                "-1002545785248",
                Some("Сказания о Пастухе Богов"),
                Some("/app/downloads/Сказания о Пастухе Богов"),
            ),
            "Сказания о Пастухе Богов"
        );
        // Trailing separators and Windows separators behave like `Path.name`.
        assert_eq!(
            channel_folder_name("-1", None, Some("C:\\data\\books\\Мир Крипипасты\\")),
            "Мир Крипипасты"
        );
    }

    #[test]
    fn channel_folder_falls_back_to_sanitized_title_then_ref() {
        assert_eq!(
            channel_folder_name("-1002545785248", Some("Сказания о Пастухе Богов"), None),
            sanitize_folder_name("Сказания о Пастухе Богов")
        );
        assert_eq!(
            channel_folder_name("-1002545785248", Some("  "), Some("")),
            sanitize_folder_name("-1002545785248")
        );
        assert_eq!(
            channel_folder_name("", None, None),
            sanitize_folder_name("_")
        );
    }

    #[test]
    fn channel_folder_never_uses_the_numeric_ref_when_title_is_known() {
        // Regression: the FTPS preview listed `base_remote/<channel_ref>` and
        // then silently fell back to the base directory listing.
        let folder = channel_folder_name(
            "-1002987670712",
            Some("Мир Крипипасты"),
            Some("/app/downloads/Мир Крипипасты"),
        );
        assert_eq!(folder, "Мир Крипипасты");
        assert_ne!(folder, "-1002987670712");
    }
}
