//! Settings form handling ported from `legacy-python/src/web/form_ops.py`.
//!
//! The legacy web UI keeps every editable setting in the `app_settings`
//! key/value table. On `GET /` the saved form is loaded from that table
//! (`_load_saved_form`); on form posts the submitted fields are merged with
//! the saved ones (`_form_from_request`), validated and normalized into a
//! [`Settings`] value (`_build_settings`) and written back to the table
//! (`store_settings`). This module ports that pipeline one-to-one, keeping
//! the Russian validation messages byte-for-byte identical.
//!
//! Deliberate v2 differences (see the rewrite plan):
//!
//! * [`Settings`] keeps the typed `proxy`/`sftp`/`ftps` values from
//!   `tgab-config` instead of the legacy flat fields, so the form adapter
//!   converts between the flat form view and the typed settings. Disabled
//!   SFTP/FTPS fields are stored from the form view so the form round-trips
//!   even when a protocol is switched off (legacy stored them too).
//! * An empty channel is `None` in [`Settings`] (the legacy `"_"` placeholder
//!   is only written to `CHANNEL_ID` on save, matching legacy `store_settings`).
//! * `download_dir` is kept as configured (no legacy `Path.resolve()`), the
//!   same decision as `tgab-config`'s loader.
//! * Telegram phone-code login helpers and connection validators from
//!   `form_ops.py` live with their own tasks (QR login, connection checks).

use std::collections::BTreeMap;
use std::path::PathBuf;

use askama::Template;
use async_trait::async_trait;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use tgab_app::state::AppState;
use tgab_config::mtproxy::{describe_mtproxy_error, parse_mtproxy_endpoint};
use tgab_config::{FtpsConfig, ProxyConfig, Settings, SftpConfig};
use tgab_store::settings_repo::SettingsRepo;

use crate::AppDeps;
use crate::templates::{AuthStatusView, ConnectionStatusView, FormView, IndexTemplate, StatusView};

/// Result message returned by `POST /start` when the run was started
/// (legacy `_start_worker(..., source="manual")` return value).
pub const START_MESSAGE: &str = "Загрузчик запущен (manual).";

/// Runtime status message set when `POST /start` starts a download run
/// (legacy `_start_worker` status message for `source="manual"`).
pub const DOWNLOAD_STARTED_MESSAGE: &str = "Скачивание запущено (manual).";

/// Error message when Telegram credentials are missing.
pub const ERR_MISSING_CREDENTIALS: &str = "Заполните API_ID, API_HASH и PHONE.";
/// Error message when the channel is required but empty.
pub const ERR_MISSING_CHANNEL: &str = "Заполните CHANNEL_ID.";
/// Error message when `API_ID` is not a positive integer.
pub const ERR_INVALID_API_ID: &str = "API_ID должен быть числом больше 0.";
/// Error message when MTProxy is selected without a link.
pub const ERR_EMPTY_MTPROXY_LINK: &str = "Включен MTProxy, но строка прокси пустая.";
/// Error message when SFTP is enabled without host/username.
pub const ERR_MISSING_SFTP_CREDENTIALS: &str = "Для SFTP заполните host и username.";
/// Error message when FTPS is enabled without host/username.
pub const ERR_MISSING_FTPS_CREDENTIALS: &str = "Для FTPS заполните host и username.";
/// Error message when both upload protocols are enabled at once.
pub const ERR_BOTH_PROTOCOLS: &str =
    "Одновременно можно включить только один протокол: SFTP или FTPS.";

/// Keys whose presence marks a full control-form submit (legacy
/// `_form_from_request` `full_form_submit` check). Partial posts (e.g. JSON
/// helper endpoints that only send a subset) keep the saved checkbox values.
const FULL_FORM_KEYS: [&str; 8] = [
    "api_id",
    "api_hash",
    "phone",
    "channel_id",
    "download_dir",
    "session_name",
    "startup_scan_limit",
    "download_concurrency",
];

/// Persistence backend for the `app_settings` key/value table.
///
/// [`SettingsRepo`] from `tgab-store` implements this for production use;
/// tests can install an in-memory implementation through
/// [`AppDeps::with_settings_store`].
#[async_trait]
pub trait SettingsStore: Send + Sync {
    /// Returns every stored `app_settings` key/value pair.
    async fn load_all(&self) -> Result<BTreeMap<String, String>, String>;
    /// Upserts `entries` in one batch (duplicate keys: last value wins).
    async fn save_all(&self, entries: &[(String, String)]) -> Result<(), String>;
}

#[async_trait]
impl SettingsStore for SettingsRepo {
    async fn load_all(&self) -> Result<BTreeMap<String, String>, String> {
        self.all().await.map_err(|err| format!("{err:#}"))
    }

    async fn save_all(&self, entries: &[(String, String)]) -> Result<(), String> {
        self.set_many(entries)
            .await
            .map_err(|err| format!("{err:#}"))
    }
}

/// Python `int(value)` with a fallback (legacy `_safe_int`).
pub fn safe_int(value: &str, default: i64) -> i64 {
    value.trim().parse::<i64>().unwrap_or(default)
}

/// Resolves the default download directory the way legacy
/// `str(Path("downloads").resolve())` did: `<cwd>/downloads`.
fn default_download_dir() -> String {
    std::env::current_dir()
        .map(|dir| dir.join("downloads").display().to_string())
        .unwrap_or_else(|_| "downloads".to_string())
}

/// Expands a leading `~` the way `Path.expanduser()` did.
fn expand_tilde(path: &str) -> PathBuf {
    if (path == "~" || path.starts_with("~/") || path.starts_with("~\\"))
        && let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))
    {
        let mut expanded = PathBuf::from(home);
        let rest = path[1..].trim_start_matches(['/', '\\']);
        if !rest.is_empty() {
            expanded.push(rest);
        }
        return expanded;
    }
    PathBuf::from(path)
}

/// Loads the settings form view from saved `app_settings` values (legacy
/// `_load_saved_form`). Defaults match the legacy form defaults exactly.
pub fn load_saved_form(
    db_values: &BTreeMap<String, String>,
    env: &dyn Fn(&str) -> Option<String>,
) -> FormView {
    let get = |key: &str| db_values.get(key).cloned().unwrap_or_default();
    let or = |key: &str, default: &str| {
        let value = get(key);
        if value.is_empty() {
            default.to_string()
        } else {
            value
        }
    };
    let flag = |key: &str| get(key) == "1";
    // `(value or "1") == "1"` for default-on checkboxes.
    let flag_default_on = |key: &str| {
        let value = get(key);
        value.is_empty() || value == "1"
    };

    let use_mtproxy = flag("USE_MTPROXY");
    let proxy_type = {
        let raw = get("PROXY_TYPE").trim().to_ascii_lowercase();
        if !raw.is_empty() {
            raw
        } else if use_mtproxy {
            "mtproxy".to_string()
        } else {
            "none".to_string()
        }
    };
    let session_name = {
        let saved = get("SESSION_NAME");
        if !saved.is_empty() {
            saved
        } else {
            env("SESSION_NAME").unwrap_or_else(|| "user_session".to_string())
        }
    };
    let download_dir = {
        let saved = get("DOWNLOAD_DIR");
        if saved.is_empty() {
            default_download_dir()
        } else {
            saved
        }
    };

    FormView {
        api_id: get("API_ID"),
        api_hash: get("API_HASH"),
        phone: get("PHONE"),
        channel_id: get("CHANNEL_ID"),
        download_dir,
        session_name,
        startup_scan_limit: or("STARTUP_SCAN_LIMIT", "200"),
        download_concurrency: or("DOWNLOAD_CONCURRENCY", "3"),
        code: String::new(),
        password: String::new(),
        from_index: String::new(),
        to_index: String::new(),
        use_mtproxy,
        mtproxy_link: get("MTPROXY_LINK"),
        proxy_type,
        proxy_host: get("PROXY_HOST"),
        proxy_port: or("PROXY_PORT", "1080"),
        proxy_username: get("PROXY_USERNAME"),
        proxy_password: get("PROXY_PASSWORD"),
        use_sftp: flag("USE_SFTP"),
        sftp_host: get("SFTP_HOST"),
        sftp_port: or("SFTP_PORT", "22"),
        sftp_username: get("SFTP_USERNAME"),
        sftp_password: get("SFTP_PASSWORD"),
        sftp_remote_dir: or("SFTP_REMOTE_DIR", "/uploads"),
        cleanup_local_after_sftp: flag("CLEANUP_LOCAL_AFTER_SFTP"),
        use_ftps: flag("USE_FTPS"),
        ftps_host: get("FTPS_HOST"),
        ftps_port: or("FTPS_PORT", "21"),
        ftps_username: get("FTPS_USERNAME"),
        ftps_password: get("FTPS_PASSWORD"),
        ftps_remote_dir: or("FTPS_REMOTE_DIR", "/uploads"),
        ftps_encoding: or("FTPS_ENCODING", "auto"),
        ftps_verify_tls: flag_default_on("FTPS_VERIFY_TLS"),
        ftps_passive_mode: flag_default_on("FTPS_PASSIVE_MODE"),
        ftps_security_mode: or("FTPS_SECURITY_MODE", "explicit"),
        ftps_upload_concurrency: or("FTPS_UPLOAD_CONCURRENCY", "2"),
        cleanup_local_after_ftps: flag("CLEANUP_LOCAL_AFTER_FTPS"),
        ftps_verify_hash: flag_default_on("FTPS_VERIFY_HASH"),
        download_new: false,
        remember_me: get("REMEMBER_ME") != "0",
        enable_periodic_checks: flag("ENABLE_PERIODIC_CHECKS"),
    }
}

/// Merges a submitted form body with the saved settings into a [`FormView`]
/// (legacy `_form_from_request`).
///
/// When the submission contains any full-form key, checkboxes are read as
/// "present with value `on`" (browser semantics). Partial posts keep the saved
/// checkbox states. Submitted values are trimmed; missing keys fall back to
/// the saved form.
pub fn form_from_request(
    db_values: &BTreeMap<String, String>,
    env: &dyn Fn(&str) -> Option<String>,
    form_data: &BTreeMap<String, String>,
) -> FormView {
    let saved = load_saved_form(db_values, env);
    let full_form_submit = FULL_FORM_KEYS
        .iter()
        .any(|key| form_data.contains_key(*key));

    let get = |name: &str, default: &str| -> String {
        match form_data.get(name) {
            Some(value) => value.trim().to_string(),
            None => default.to_string(),
        }
    };
    let checkbox = |name: &str, saved_value: bool| -> bool {
        if full_form_submit {
            form_data.get(name).map(String::as_str) == Some("on")
        } else {
            saved_value
        }
    };

    let proxy_type_raw = get("proxy_type", &saved.proxy_type);
    let proxy_type = if proxy_type_raw.is_empty() {
        "none".to_string()
    } else {
        proxy_type_raw.to_ascii_lowercase()
    };
    let session_name_raw = get("session_name", &saved.session_name);
    let session_name = if session_name_raw.is_empty() {
        "user_session".to_string()
    } else {
        session_name_raw
    };

    FormView {
        api_id: get("api_id", &saved.api_id),
        api_hash: get("api_hash", &saved.api_hash),
        phone: get("phone", &saved.phone),
        channel_id: get("channel_id", &saved.channel_id),
        download_dir: get("download_dir", &saved.download_dir),
        session_name,
        startup_scan_limit: get("startup_scan_limit", &saved.startup_scan_limit),
        download_concurrency: get("download_concurrency", &saved.download_concurrency),
        code: get("code", ""),
        password: get("password", ""),
        from_index: get("from_index", ""),
        to_index: get("to_index", ""),
        use_mtproxy: checkbox("use_mtproxy", saved.use_mtproxy),
        mtproxy_link: get("mtproxy_link", &saved.mtproxy_link),
        proxy_type,
        proxy_host: get("proxy_host", &saved.proxy_host),
        proxy_port: get("proxy_port", &saved.proxy_port),
        proxy_username: get("proxy_username", &saved.proxy_username),
        proxy_password: get("proxy_password", &saved.proxy_password),
        use_sftp: checkbox("use_sftp", saved.use_sftp),
        sftp_host: get("sftp_host", &saved.sftp_host),
        sftp_port: get("sftp_port", &saved.sftp_port),
        sftp_username: get("sftp_username", &saved.sftp_username),
        sftp_password: get("sftp_password", &saved.sftp_password),
        sftp_remote_dir: get("sftp_remote_dir", &saved.sftp_remote_dir),
        cleanup_local_after_sftp: checkbox(
            "cleanup_local_after_sftp",
            saved.cleanup_local_after_sftp,
        ),
        use_ftps: checkbox("use_ftps", saved.use_ftps),
        ftps_host: get("ftps_host", &saved.ftps_host),
        ftps_port: get("ftps_port", &saved.ftps_port),
        ftps_username: get("ftps_username", &saved.ftps_username),
        ftps_password: get("ftps_password", &saved.ftps_password),
        ftps_remote_dir: get("ftps_remote_dir", &saved.ftps_remote_dir),
        ftps_encoding: get("ftps_encoding", &saved.ftps_encoding).to_ascii_lowercase(),
        ftps_verify_tls: checkbox("ftps_verify_tls", saved.ftps_verify_tls),
        ftps_passive_mode: checkbox("ftps_passive_mode", saved.ftps_passive_mode),
        ftps_security_mode: get("ftps_security_mode", &saved.ftps_security_mode)
            .to_ascii_lowercase(),
        ftps_upload_concurrency: get("ftps_upload_concurrency", &saved.ftps_upload_concurrency),
        cleanup_local_after_ftps: checkbox(
            "cleanup_local_after_ftps",
            saved.cleanup_local_after_ftps,
        ),
        ftps_verify_hash: checkbox("ftps_verify_hash", saved.ftps_verify_hash),
        download_new: checkbox("download_new", saved.download_new),
        remember_me: checkbox("remember_me", saved.remember_me),
        enable_periodic_checks: checkbox("enable_periodic_checks", saved.enable_periodic_checks),
    }
}

/// Validates and normalizes a submitted form into [`Settings`] (legacy
/// `_build_settings`). Error strings are the exact Russian UI messages.
///
/// Fields that are not part of the settings form (`auto_check_interval_secs`,
/// `app_host`, `app_port`, `open_browser`, `log_level`) keep the loader
/// defaults; the running configuration is not replaced by this value.
pub fn build_settings(form: &FormView, require_channel: bool) -> Result<Settings, String> {
    // QR login no longer asks for a phone number, and API credentials fall back
    // to the built-in app credentials when the settings form leaves them blank.
    let (api_id, api_hash) = if form.api_id.trim().is_empty() || form.api_hash.trim().is_empty() {
        if form.api_id.trim().is_empty() && form.api_hash.trim().is_empty() {
            match tgab_telegram::credentials::try_resolve(None, None) {
                Ok((id, hash)) => (id, hash),
                Err(_) => return Err(ERR_MISSING_CREDENTIALS.to_string()),
            }
        } else {
            return Err(ERR_MISSING_CREDENTIALS.to_string());
        }
    } else {
        let api_id_value = safe_int(&form.api_id, 0);
        if api_id_value <= 0 {
            return Err(ERR_INVALID_API_ID.to_string());
        }
        let api_id = i32::try_from(api_id_value).map_err(|_| ERR_INVALID_API_ID.to_string())?;
        (api_id, form.api_hash.clone())
    };
    if require_channel && form.channel_id.is_empty() {
        return Err(ERR_MISSING_CHANNEL.to_string());
    }

    let scan_limit_value = safe_int(&form.startup_scan_limit, 200);
    let startup_scan_limit = if scan_limit_value < 0 {
        200
    } else {
        u32::try_from(scan_limit_value).unwrap_or(u32::MAX)
    };

    let concurrency_value = safe_int(&form.download_concurrency, 3);
    let download_concurrency = if concurrency_value < 1 {
        1
    } else {
        u32::try_from(concurrency_value).unwrap_or(u32::MAX)
    };

    let mut proxy_type = if form.proxy_type.trim().is_empty() {
        "none".to_string()
    } else {
        form.proxy_type.trim().to_ascii_lowercase()
    };
    // Backward compat: the old `use_mtproxy` checkbox is still accepted when
    // no explicit proxy type was selected.
    if form.use_mtproxy && (proxy_type.is_empty() || proxy_type == "none") {
        proxy_type = "mtproxy".to_string();
    }
    if !matches!(proxy_type.as_str(), "none" | "mtproxy" | "socks5" | "http") {
        proxy_type = "none".to_string();
    }

    if proxy_type == "mtproxy" && form.mtproxy_link.is_empty() {
        return Err(ERR_EMPTY_MTPROXY_LINK.to_string());
    }
    let proxy_port_value = safe_int(&form.proxy_port, 0);
    let proxy_port: u16 = if matches!(proxy_type.as_str(), "socks5" | "http") {
        let host = form.proxy_host.trim();
        let port = u16::try_from(proxy_port_value)
            .ok()
            .filter(|port| *port > 0);
        match port {
            Some(port) if !host.is_empty() => port,
            _ => {
                return Err(format!(
                    "Для {} укажите host и port.",
                    proxy_type.to_ascii_uppercase()
                ));
            }
        }
    } else {
        0
    };
    let proxy = match proxy_type.as_str() {
        "mtproxy" => {
            let link = form.mtproxy_link.clone();
            let endpoint = parse_mtproxy_endpoint(&link)
                .map_err(|err| describe_mtproxy_error(&err.to_string()))?;
            ProxyConfig::MtProxy { link, endpoint }
        }
        "socks5" => ProxyConfig::Socks5 {
            host: form.proxy_host.trim().to_string(),
            port: proxy_port,
            username: non_empty(form.proxy_username.trim()),
            password: non_empty(form.proxy_password.trim()),
        },
        "http" => ProxyConfig::Http {
            host: form.proxy_host.trim().to_string(),
            port: proxy_port,
            username: non_empty(form.proxy_username.trim()),
            password: non_empty(form.proxy_password.trim()),
        },
        _ => ProxyConfig::None,
    };

    let sftp_port = normalized_port(&form.sftp_port, 22);
    if form.use_sftp && (form.sftp_host.is_empty() || form.sftp_username.is_empty()) {
        return Err(ERR_MISSING_SFTP_CREDENTIALS.to_string());
    }

    let ftps_port = normalized_port(&form.ftps_port, 21);
    let ftps_encoding = if matches!(
        form.ftps_encoding.as_str(),
        "auto" | "utf-8" | "cp1251" | "latin-1"
    ) {
        form.ftps_encoding.clone()
    } else {
        "auto".to_string()
    };
    let ftps_security_mode = if matches!(form.ftps_security_mode.as_str(), "explicit" | "implicit")
    {
        form.ftps_security_mode.clone()
    } else {
        "explicit".to_string()
    };
    let ftps_upload_concurrency = normalized_concurrency(&form.ftps_upload_concurrency, 2);
    if form.use_ftps && (form.ftps_host.is_empty() || form.ftps_username.is_empty()) {
        return Err(ERR_MISSING_FTPS_CREDENTIALS.to_string());
    }
    if form.use_sftp && form.use_ftps {
        return Err(ERR_BOTH_PROTOCOLS.to_string());
    }
    // Active FTPS transfer mode is not supported by the upload flow.
    let ftps_passive_mode = form.ftps_passive_mode || form.use_ftps;

    let sftp = if form.use_sftp {
        Some(SftpConfig {
            host: form.sftp_host.clone(),
            port: sftp_port,
            username: form.sftp_username.clone(),
            password: form.sftp_password.clone(),
            remote_dir: default_str(&form.sftp_remote_dir, "/uploads"),
        })
    } else {
        None
    };
    let ftps = if form.use_ftps {
        Some(FtpsConfig {
            host: form.ftps_host.clone(),
            port: ftps_port,
            username: form.ftps_username.clone(),
            password: form.ftps_password.clone(),
            remote_dir: default_str(&form.ftps_remote_dir, "/uploads"),
            encoding: ftps_encoding,
            verify_tls: form.ftps_verify_tls,
            passive_mode: ftps_passive_mode,
            security_mode: ftps_security_mode,
            upload_concurrency: ftps_upload_concurrency,
        })
    } else {
        None
    };

    let channel_id = if form.channel_id.is_empty() {
        None
    } else {
        Some(form.channel_id.clone())
    };
    let download_dir = {
        let raw = form.download_dir.trim();
        if raw.is_empty() {
            PathBuf::from("downloads")
        } else {
            expand_tilde(raw)
        }
    };
    let session_path = PathBuf::from(format!("{}.session", session_name_from_form(form)));

    Ok(Settings {
        api_id: Some(api_id),
        api_hash: Some(api_hash),
        channel_id,
        download_dir,
        session_path,
        startup_scan_limit,
        download_concurrency,
        proxy,
        sftp,
        ftps,
        cleanup_local_after_sftp: form.cleanup_local_after_sftp,
        cleanup_local_after_ftps: form.cleanup_local_after_ftps,
        ftps_verify_hash: form.ftps_verify_hash,
        auto_check_interval_secs: 7200,
        app_host: "127.0.0.1".to_string(),
        app_port: 8080,
        open_browser: true,
        log_level: "info".to_string(),
    })
}

/// Builds the `app_settings` key/value rows written by legacy `store_settings`
/// (35 keys, same order). Disabled SFTP/FTPS configuration is taken from the
/// form view so values survive an off-toggle, and `CHANNEL_ID` uses the legacy
/// `"_"` placeholder when no channel is selected.
pub fn settings_entries(form: &FormView, settings: &Settings) -> Vec<(String, String)> {
    let mut entries: Vec<(String, String)> = Vec::with_capacity(35);
    let mut push = |key: &str, value: String| entries.push((key.to_string(), value));

    push(
        "API_ID",
        settings.api_id.map(|id| id.to_string()).unwrap_or_default(),
    );
    push("API_HASH", settings.api_hash.clone().unwrap_or_default());
    push("PHONE", form.phone.clone());
    push(
        "CHANNEL_ID",
        settings
            .channel_id
            .clone()
            .unwrap_or_else(|| "_".to_string()),
    );
    push("DOWNLOAD_DIR", settings.download_dir.display().to_string());
    push("SESSION_NAME", session_name_from_form(form));
    push(
        "STARTUP_SCAN_LIMIT",
        settings.startup_scan_limit.to_string(),
    );
    push(
        "DOWNLOAD_CONCURRENCY",
        settings.download_concurrency.to_string(),
    );

    let (proxy_type, proxy_host, proxy_port, proxy_username, proxy_password, mtproxy_link) =
        match &settings.proxy {
            ProxyConfig::MtProxy { link, .. } => (
                "mtproxy".to_string(),
                form.proxy_host.trim().to_string(),
                "0".to_string(),
                form.proxy_username.trim().to_string(),
                form.proxy_password.clone(),
                link.clone(),
            ),
            ProxyConfig::Socks5 {
                host,
                port,
                username,
                password,
            } => (
                "socks5".to_string(),
                host.clone(),
                port.to_string(),
                username.clone().unwrap_or_default(),
                password.clone().unwrap_or_default(),
                form.mtproxy_link.clone(),
            ),
            ProxyConfig::Http {
                host,
                port,
                username,
                password,
            } => (
                "http".to_string(),
                host.clone(),
                port.to_string(),
                username.clone().unwrap_or_default(),
                password.clone().unwrap_or_default(),
                form.mtproxy_link.clone(),
            ),
            ProxyConfig::None => (
                "none".to_string(),
                form.proxy_host.trim().to_string(),
                "0".to_string(),
                form.proxy_username.trim().to_string(),
                form.proxy_password.clone(),
                form.mtproxy_link.clone(),
            ),
        };
    push("USE_MTPROXY", bool_str(proxy_type == "mtproxy"));
    push("MTPROXY_LINK", mtproxy_link);
    push("PROXY_TYPE", proxy_type);
    push("PROXY_HOST", proxy_host);
    push("PROXY_PORT", proxy_port);
    push("PROXY_USERNAME", proxy_username);
    push("PROXY_PASSWORD", proxy_password);

    let (sftp_host, sftp_port, sftp_username, sftp_password, sftp_remote_dir) = match &settings.sftp
    {
        Some(sftp) => (
            sftp.host.clone(),
            sftp.port.to_string(),
            sftp.username.clone(),
            sftp.password.clone(),
            sftp.remote_dir.clone(),
        ),
        None => (
            form.sftp_host.clone(),
            normalized_port(&form.sftp_port, 22).to_string(),
            form.sftp_username.clone(),
            form.sftp_password.clone(),
            default_str(&form.sftp_remote_dir, "/uploads"),
        ),
    };
    push("USE_SFTP", bool_str(settings.sftp.is_some()));
    push("SFTP_HOST", sftp_host);
    push("SFTP_PORT", sftp_port);
    push("SFTP_USERNAME", sftp_username);
    push("SFTP_PASSWORD", sftp_password);
    push("SFTP_REMOTE_DIR", sftp_remote_dir);
    push(
        "CLEANUP_LOCAL_AFTER_SFTP",
        bool_str(settings.cleanup_local_after_sftp),
    );

    let (
        ftps_host,
        ftps_port,
        ftps_username,
        ftps_password,
        ftps_remote_dir,
        ftps_encoding,
        ftps_verify_tls,
        ftps_passive_mode,
        ftps_security_mode,
        ftps_upload_concurrency,
    ) = match &settings.ftps {
        Some(ftps) => (
            ftps.host.clone(),
            ftps.port.to_string(),
            ftps.username.clone(),
            ftps.password.clone(),
            ftps.remote_dir.clone(),
            ftps.encoding.clone(),
            ftps.verify_tls,
            ftps.passive_mode,
            ftps.security_mode.clone(),
            ftps.upload_concurrency,
        ),
        None => {
            let encoding = if matches!(
                form.ftps_encoding.as_str(),
                "auto" | "utf-8" | "cp1251" | "latin-1"
            ) {
                form.ftps_encoding.clone()
            } else {
                "auto".to_string()
            };
            let security_mode =
                if matches!(form.ftps_security_mode.as_str(), "explicit" | "implicit") {
                    form.ftps_security_mode.clone()
                } else {
                    "explicit".to_string()
                };
            (
                form.ftps_host.clone(),
                normalized_port(&form.ftps_port, 21).to_string(),
                form.ftps_username.clone(),
                form.ftps_password.clone(),
                default_str(&form.ftps_remote_dir, "/uploads"),
                encoding,
                form.ftps_verify_tls,
                form.ftps_passive_mode,
                security_mode,
                normalized_concurrency(&form.ftps_upload_concurrency, 2),
            )
        }
    };
    push("USE_FTPS", bool_str(settings.ftps.is_some()));
    push("FTPS_HOST", ftps_host);
    push("FTPS_PORT", ftps_port);
    push("FTPS_USERNAME", ftps_username);
    push("FTPS_PASSWORD", ftps_password);
    push("FTPS_REMOTE_DIR", ftps_remote_dir);
    push("FTPS_ENCODING", ftps_encoding);
    push("FTPS_VERIFY_TLS", bool_str(ftps_verify_tls));
    push("FTPS_PASSIVE_MODE", bool_str(ftps_passive_mode));
    push("FTPS_SECURITY_MODE", ftps_security_mode);
    push(
        "FTPS_UPLOAD_CONCURRENCY",
        ftps_upload_concurrency.to_string(),
    );
    push("FTPS_VERIFY_HASH", bool_str(settings.ftps_verify_hash));
    push(
        "CLEANUP_LOCAL_AFTER_FTPS",
        bool_str(settings.cleanup_local_after_ftps),
    );

    entries
}

/// `REMEMBER_ME` entry persisted by `persist_runtime_state`.
pub fn remember_me_entry(remember_me: bool) -> (String, String) {
    ("REMEMBER_ME".to_string(), bool_str(remember_me))
}

/// `ENABLE_PERIODIC_CHECKS` entry persisted by `persist_runtime_state`.
pub fn enable_periodic_checks_entry(enabled: bool) -> (String, String) {
    ("ENABLE_PERIODIC_CHECKS".to_string(), bool_str(enabled))
}

/// Parses an `application/x-www-form-urlencoded` body into a map; duplicate
/// keys keep the last value (like legacy `dict(await request.form())`).
pub fn parse_form_urlencoded(body: &str) -> BTreeMap<String, String> {
    let mut parsed = BTreeMap::new();
    for pair in body.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (name, value) = match pair.split_once('=') {
            Some((name, value)) => (name, value),
            None => (pair, ""),
        };
        parsed.insert(percent_decode(name), percent_decode(value));
    }
    parsed
}

/// `GET /`: renders the index page with the saved settings form.
pub async fn index_handler(State(deps): State<AppDeps>) -> Response {
    let values = match load_saved_values(&deps).await {
        Ok(values) => values,
        Err(message) => return page_error(message),
    };
    let form = load_saved_form(&values, &env_lookup);
    render_index(&deps, form, "")
}

/// `POST /start`: validates the settings form, saves it and starts a download
/// run. Validation errors re-render the form with HTTP 200 and the error
/// message in the result banner, exactly like the legacy handler.
pub async fn start_handler(State(deps): State<AppDeps>, body: String) -> Response {
    let values = match load_saved_values(&deps).await {
        Ok(values) => values,
        Err(message) => return page_error(message),
    };
    let form_data = parse_form_urlencoded(&body);
    let form = form_from_request(&values, &env_lookup, &form_data);
    let settings = match build_settings(&form, true) {
        Ok(settings) => settings,
        Err(message) => return render_index(&deps, form, message),
    };

    let mut entries = settings_entries(&form, &settings);
    entries.push(remember_me_entry(form.remember_me));
    entries.push(enable_periodic_checks_entry(form.enable_periodic_checks));
    if let Some(store) = &deps.settings_store
        && let Err(message) = store.save_all(&entries).await
    {
        return page_error(message);
    }

    start_download_run(&deps.state, settings.download_concurrency);

    let runtime = deps.state.status();
    let message = format!(
        "{} {} {} {}",
        runtime.proxy_message, runtime.sftp_message, runtime.ftps_message, START_MESSAGE
    );
    render_index(&deps, form, message)
}

/// Marks the shared runtime as running a manual download (legacy
/// `_start_worker(..., source="manual")` status transition).
///
/// The download worker itself (T6.3) will consume `download_queue`; this
/// records the legacy status snapshot fields `_start_worker` sets.
pub fn start_download_run(state: &AppState, download_concurrency: u32) {
    state.begin_run();
    state.update(|status| {
        status.message = DOWNLOAD_STARTED_MESSAGE.to_string();
        status.downloaded = 0;
        status.failed = 0;
        status.skipped = 0;
        status.sftp_uploaded = 0;
        status.sftp_skipped = 0;
        status.sftp_failed = 0;
        status.progress_percent = 0;
        status.progress_received = 0;
        status.progress_total = 0;
        status.upload_progress_percent = 0;
        status.upload_progress_received = 0;
        status.upload_progress_total = 0;
        status.upload_progress_speed_bps = 0.0;
        status.upload_progress_eta_sec = 0.0;
        status.file_progresses.clear();
        status.upload_file_progresses.clear();
        status.current_message_id.clear();
        status.last_file.clear();
        status.configured_concurrency = download_concurrency;
        status.current_concurrency = download_concurrency;
        status.mode = "download".to_string();
    });
}

/// Builds the full [`IndexTemplate`] context from the runtime status snapshot.
///
/// Preview rows and the FTPS preview meta line come from the shared
/// [`AppDeps::preview_cache`] populated by `POST /preview` and
/// `POST /preview_ftps`. `need_code`/`need_password` belong to the QR login
/// flow.
pub fn index_template(deps: &AppDeps, form: FormView, message: impl Into<String>) -> IndexTemplate {
    let runtime = deps.state.status();
    let (preview, ftps_remote_preview, ftps_remote_preview_meta) = deps.preview_cache.snapshot();
    IndexTemplate {
        form,
        status: StatusView::from_runtime(&runtime),
        auth_status: AuthStatusView {
            authorized: runtime.auth_authorized,
            message: runtime.auth_message.clone(),
        },
        proxy_status: ConnectionStatusView {
            enabled: runtime.proxy_enabled,
            available: runtime.proxy_available,
            message: runtime.proxy_message.clone(),
        },
        sftp_status: ConnectionStatusView {
            enabled: runtime.sftp_enabled,
            available: runtime.sftp_available,
            message: runtime.sftp_message.clone(),
        },
        ftps_status: ConnectionStatusView {
            enabled: runtime.ftps_enabled,
            available: runtime.ftps_available,
            message: runtime.ftps_message.clone(),
        },
        message: message.into(),
        need_code: false,
        need_password: false,
        preview,
        ftps_remote_preview,
        ftps_remote_preview_meta,
    }
}

/// Renders the index page for `deps` with `form` and the result banner
/// `message`, always responding HTTP 200 HTML.
pub fn render_index(deps: &AppDeps, form: FormView, message: impl Into<String>) -> Response {
    match index_template(deps, form, message).render() {
        Ok(html) => Html(html).into_response(),
        Err(err) => page_error(format!("template error: {err}")),
    }
}

/// Loads the saved form from the settings store, merges the submitted
/// urlencoded body into it (legacy `_form_from_request`) and builds the
/// validated [`Settings`] with `require_channel`.
///
/// Validation failures re-render the index page (HTTP 200 HTML) with the
/// legacy error message; the caller returns the inner `Err` response as-is.
pub(crate) async fn parse_submitted_settings(
    deps: &AppDeps,
    body: &str,
    require_channel: bool,
) -> Result<(FormView, Settings), Response> {
    let values = match load_saved_values(deps).await {
        Ok(values) => values,
        Err(message) => return Err(page_error(message)),
    };
    match build_submitted_settings(&values, body, require_channel) {
        Ok((form, settings, _)) => Ok((form, settings)),
        Err(message) => {
            let form_data = parse_form_urlencoded(body);
            let form = form_from_request(&values, &env_lookup, &form_data);
            let response = render_index(deps, form, message);
            Err(response)
        }
    }
}

/// Loads the saved `app_settings` values from the installed store (empty map
/// when no store is installed, e.g. in tests).
pub(crate) async fn load_saved_values(deps: &AppDeps) -> Result<BTreeMap<String, String>, String> {
    match &deps.settings_store {
        Some(store) => store.load_all().await,
        None => Ok(BTreeMap::new()),
    }
}

/// Merges a submitted urlencoded `body` with the saved `values` and builds the
/// validated [`Settings`] with `require_channel`.
///
/// Returns the merged form, the settings and the parsed submitted fields.
/// Errors are the legacy Russian validation messages.
pub(crate) fn build_submitted_settings(
    values: &BTreeMap<String, String>,
    body: &str,
    require_channel: bool,
) -> Result<(FormView, Settings, BTreeMap<String, String>), String> {
    let form_data = parse_form_urlencoded(body);
    let form = form_from_request(values, &env_lookup, &form_data);
    let settings = build_settings(&form, require_channel)?;
    Ok((form, settings, form_data))
}

/// Persists the settings form rows (legacy `store_settings` -> the 35
/// `app_settings` keys) when a settings store is installed.
///
/// An absent store is a no-op (tests). Store failures respond HTTP 500, the
/// same as `POST /start`.
pub(crate) async fn persist_settings(
    deps: &AppDeps,
    form: &FormView,
    settings: &Settings,
) -> Result<(), Response> {
    if let Some(store) = &deps.settings_store {
        let entries = settings_entries(form, settings);
        if let Err(message) = store.save_all(&entries).await {
            return Err(page_error(message));
        }
    }
    Ok(())
}

fn env_lookup(key: &str) -> Option<String> {
    std::env::var(key).ok()
}

fn page_error(message: String) -> Response {
    (StatusCode::INTERNAL_SERVER_ERROR, message).into_response()
}

fn session_name_from_form(form: &FormView) -> String {
    let name = form.session_name.trim();
    if name.is_empty() {
        "user_session".to_string()
    } else {
        name.to_string()
    }
}

fn default_str(value: &str, default: &str) -> String {
    if value.is_empty() {
        default.to_string()
    } else {
        value.to_string()
    }
}

fn non_empty(value: &str) -> Option<String> {
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}

fn bool_str(value: bool) -> String {
    if value { "1" } else { "0" }.to_string()
}

fn normalized_port(raw: &str, default: u16) -> u16 {
    let value = safe_int(raw, i64::from(default));
    if value <= 0 {
        default
    } else {
        u16::try_from(value).unwrap_or(default)
    }
}

fn normalized_concurrency(raw: &str, default: u32) -> u32 {
    let value = safe_int(raw, i64::from(default));
    if value < 1 {
        1
    } else {
        u32::try_from(value).unwrap_or(u32::MAX)
    }
}

/// Decodes `application/x-www-form-urlencoded` components (`+` → space,
/// `%XX` → byte) as UTF-8 (lossy on invalid sequences).
fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let hi = (bytes[index + 1] as char).to_digit(16);
                let lo = (bytes[index + 2] as char).to_digit(16);
                match (hi, lo) {
                    (Some(hi), Some(lo)) => {
                        out.push((hi * 16 + lo) as u8);
                        index += 3;
                    }
                    _ => {
                        out.push(bytes[index]);
                        index += 1;
                    }
                }
            }
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}
