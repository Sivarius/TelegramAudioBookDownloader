//! Askama templates ported from the legacy Jinja2 pages.
//!
//! The markup, Russian UI strings and every form field `name=` attribute are
//! kept byte-for-byte compatible with `legacy-python/src/templates/` so the
//! parity handlers and `static/js/*` continue to work unchanged.

use askama::Template;
use tgab_app::state::RuntimeStatus;

/// Values backing the settings form inputs.
#[derive(Debug, Clone, Default)]
pub struct FormView {
    /// `STARTUP_SCAN_LIMIT` input value.
    pub startup_scan_limit: String,
    /// Download concurrency input value.
    pub download_concurrency: String,
    /// "Запомнить меня" checkbox.
    pub remember_me: bool,
    /// "Загружать на SFTP" checkbox.
    pub use_sftp: bool,
    /// "Загружать на FTPS" checkbox.
    pub use_ftps: bool,
    /// "Проверять новые главы" checkbox.
    pub enable_periodic_checks: bool,
    /// "Скачать новые" checkbox.
    pub download_new: bool,
    /// Channel reference input value.
    pub channel_id: String,
    /// Range start index input value.
    pub from_index: String,
    /// Range end index input value.
    pub to_index: String,
    /// Telegram API id input value.
    pub api_id: String,
    /// Telegram API hash input value.
    pub api_hash: String,
    /// Phone number input value.
    pub phone: String,
    /// Login code input value.
    pub code: String,
    /// 2FA password input value.
    pub password: String,
    /// Raw proxy type selector value.
    pub proxy_type: String,
    /// Legacy MTProxy flag (used when `proxy_type` is empty).
    pub use_mtproxy: bool,
    /// MTProxy link/string input value.
    pub mtproxy_link: String,
    /// SOCKS5/HTTP proxy host.
    pub proxy_host: String,
    /// SOCKS5/HTTP proxy port.
    pub proxy_port: String,
    /// SOCKS5/HTTP proxy username.
    pub proxy_username: String,
    /// SOCKS5/HTTP proxy password.
    pub proxy_password: String,
    /// Telethon session name.
    pub session_name: String,
    /// Audio download directory.
    pub download_dir: String,
    /// SFTP host.
    pub sftp_host: String,
    /// SFTP port.
    pub sftp_port: String,
    /// SFTP username.
    pub sftp_username: String,
    /// SFTP password.
    pub sftp_password: String,
    /// SFTP base remote directory.
    pub sftp_remote_dir: String,
    /// Delete local file after verified SFTP upload.
    pub cleanup_local_after_sftp: bool,
    /// FTPS host.
    pub ftps_host: String,
    /// FTPS port.
    pub ftps_port: String,
    /// FTPS username.
    pub ftps_username: String,
    /// FTPS password.
    pub ftps_password: String,
    /// FTPS base remote directory.
    pub ftps_remote_dir: String,
    /// FTPS encoding selector value (`auto`, `utf-8`, `cp1251`, `latin-1`).
    pub ftps_encoding: String,
    /// FTPS security mode selector value (`explicit`, `implicit`).
    pub ftps_security_mode: String,
    /// FTPS passive-mode checkbox.
    pub ftps_passive_mode: bool,
    /// FTPS upload concurrency input value.
    pub ftps_upload_concurrency: String,
    /// Verify the FTPS TLS certificate.
    pub ftps_verify_tls: bool,
    /// Verify the SFTP/FTPS remote manifest hash (SHA-256).
    pub ftps_verify_hash: bool,
    /// Delete local file after verified FTPS upload.
    pub cleanup_local_after_ftps: bool,
}

impl FormView {
    /// Effective proxy type selector value, mirroring the legacy Jinja
    /// expression `form.proxy_type if form.proxy_type else ('mtproxy' if
    /// form.use_mtproxy else 'none')`.
    pub fn ptype(&self) -> &str {
        if !self.proxy_type.is_empty() {
            &self.proxy_type
        } else if self.use_mtproxy {
            "mtproxy"
        } else {
            "none"
        }
    }
}

/// Runtime status values displayed by `status_block.html`.
#[derive(Debug, Clone, Default)]
pub struct StatusView {
    /// Whether background work is running.
    pub running: bool,
    /// Last status update timestamp.
    pub updated_at: String,
    /// Successful downloads.
    pub downloaded: u64,
    /// Failed downloads.
    pub failed: u64,
    /// Skipped downloads.
    pub skipped: u64,
    /// Successful SFTP uploads.
    pub sftp_uploaded: u64,
    /// Skipped SFTP uploads.
    pub sftp_skipped: u64,
    /// Failed SFTP uploads.
    pub sftp_failed: u64,
    /// Current download progress percentage.
    pub progress_percent: i64,
    /// Bytes received for the current download.
    pub progress_received: u64,
    /// Total bytes of the current download.
    pub progress_total: u64,
    /// Current upload progress percentage.
    pub upload_progress_percent: i64,
    /// Bytes sent for the current upload.
    pub upload_progress_received: u64,
    /// Total bytes of the current upload.
    pub upload_progress_total: u64,
    /// Human-readable worker message.
    pub message: String,
    /// Currently active download concurrency.
    pub current_concurrency: u32,
    /// Configured download concurrency.
    pub configured_concurrency: u32,
    /// Telegram message id currently being handled.
    pub current_message_id: String,
    /// Last downloaded file path.
    pub last_file: String,
    /// Whether the FTPS remote check is running.
    pub ftps_check_running: bool,
    /// FTPS check: files inspected.
    pub ftps_check_checked: u64,
    /// FTPS check: files to inspect.
    pub ftps_check_total: u64,
    /// FTPS check: files verified.
    pub ftps_check_verified: u64,
    /// FTPS check: files missing remotely.
    pub ftps_check_missing: u64,
    /// FTPS check: failed verifications.
    pub ftps_check_failed: u64,
    /// FTPS check: cleaned temp files.
    pub ftps_check_cleaned: u64,
    /// FTPS check: current file.
    pub ftps_check_current_file: String,
    /// FTPS check: last info line.
    pub ftps_check_last_info: String,
    /// FTPS check: sample missing paths.
    pub ftps_check_missing_examples: Vec<String>,
}

impl StatusView {
    /// Builds the template view from the shared runtime status snapshot.
    pub fn from_runtime(status: &RuntimeStatus) -> Self {
        Self {
            running: status.running,
            updated_at: status.updated_at.clone(),
            downloaded: status.downloaded,
            failed: status.failed,
            skipped: status.skipped,
            sftp_uploaded: status.sftp_uploaded,
            sftp_skipped: status.sftp_skipped,
            sftp_failed: status.sftp_failed,
            progress_percent: status.progress_percent,
            progress_received: status.progress_received,
            progress_total: status.progress_total,
            upload_progress_percent: status.upload_progress_percent,
            upload_progress_received: status.upload_progress_received,
            upload_progress_total: status.upload_progress_total,
            message: status.message.clone(),
            current_concurrency: status.current_concurrency,
            configured_concurrency: status.configured_concurrency,
            current_message_id: status.current_message_id.clone(),
            last_file: status.last_file.clone(),
            ftps_check_running: status.ftps_check_running,
            ftps_check_checked: status.ftps_check_checked,
            ftps_check_total: status.ftps_check_total,
            ftps_check_verified: status.ftps_check_verified,
            ftps_check_missing: status.ftps_check_missing,
            ftps_check_failed: status.ftps_check_failed,
            ftps_check_cleaned: status.ftps_check_cleaned,
            ftps_check_current_file: status.ftps_check_current_file.clone(),
            ftps_check_last_info: status.ftps_check_last_info.clone(),
            ftps_check_missing_examples: status.ftps_check_missing_examples.clone(),
        }
    }
}

/// Telegram authorization status pill.
#[derive(Debug, Clone, Default)]
pub struct AuthStatusView {
    /// Whether Telegram authorization succeeded.
    pub authorized: bool,
    /// Legacy status message.
    pub message: String,
}

/// Connectivity status pill shared by proxy, SFTP and FTPS.
#[derive(Debug, Clone, Default)]
pub struct ConnectionStatusView {
    /// Whether the integration is enabled.
    pub enabled: bool,
    /// Whether the connection check passed.
    pub available: bool,
    /// Legacy status message.
    pub message: String,
}

/// One row of the Telegram audio preview table.
#[derive(Debug, Clone, Default)]
pub struct PreviewItem {
    /// 1-based display index.
    pub index: i64,
    /// Telegram message id.
    pub message_id: i64,
    /// Local file already downloaded.
    pub downloaded: bool,
    /// File already uploaded to remote storage.
    pub remote_uploaded: bool,
    /// Display title (file name or message text).
    pub title: String,
    /// Formatted message date.
    pub date: String,
}

/// One row of the FTPS remote directory preview table.
#[derive(Debug, Clone, Default)]
pub struct FtpsRemotePreviewItem {
    /// Row scope (`channel`, `base`, `info`).
    pub scope: String,
    /// Entry type (legacy field name `type`).
    pub kind: String,
    /// Entry name.
    pub name: String,
    /// Entry size as displayed.
    pub size: String,
    /// Modification time as displayed.
    pub modify: String,
    /// Remote path.
    pub path: String,
    /// Listing source (`mlsd`, `list`, ...).
    pub list_source: String,
}

/// Full index page context (`GET /` and form re-renders).
#[derive(Template, Debug, Clone, Default)]
#[template(path = "index.html")]
pub struct IndexTemplate {
    /// Settings form values.
    pub form: FormView,
    /// Runtime status view.
    pub status: StatusView,
    /// Telegram authorization status.
    pub auth_status: AuthStatusView,
    /// Proxy connection status.
    pub proxy_status: ConnectionStatusView,
    /// SFTP connection status.
    pub sftp_status: ConnectionStatusView,
    /// FTPS connection status.
    pub ftps_status: ConnectionStatusView,
    /// Flash/result message shown in the banner.
    pub message: String,
    /// Whether the Telegram login code prompt should show.
    pub need_code: bool,
    /// Whether the Telegram 2FA password prompt should show.
    pub need_password: bool,
    /// Telegram audio preview rows.
    pub preview: Vec<PreviewItem>,
    /// FTPS remote preview rows.
    pub ftps_remote_preview: Vec<FtpsRemotePreviewItem>,
    /// FTPS preview summary line.
    pub ftps_remote_preview_meta: String,
}

/// Standalone preview partial context (`preview_block.html`).
#[derive(Template, Debug, Clone, Default)]
#[template(path = "partials/preview_block.html")]
pub struct PreviewBlockTemplate {
    /// Telegram audio preview rows.
    pub preview: Vec<PreviewItem>,
    /// FTPS remote preview rows.
    pub ftps_remote_preview: Vec<FtpsRemotePreviewItem>,
    /// FTPS preview summary line.
    pub ftps_remote_preview_meta: String,
}
