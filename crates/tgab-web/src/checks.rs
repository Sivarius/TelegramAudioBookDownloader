//! Connection check and manifest warmup endpoints (plan task T7.5).
//!
//! Ports the legacy handlers from `legacy-python/src/web/routes_basic.py`:
//!
//! * `POST /check_sftp` — validates the SFTP connection and updates the
//!   runtime `sftp_*` status fields.
//! * `POST /check_ftps` — validates the FTPS connection and, when a channel is
//!   selected, audits the channel's uploaded files and refreshes the preview
//!   cache.
//! * `POST /warmup_ftps_manifest` — validates FTPS, audits the selected
//!   channel with hash verification forced off (fast manifest warmup) and
//!   refreshes the preview cache.
//!
//! Every handler parses and persists the settings form exactly like
//! `legacy-python/src/web/action_service.py` (`store_settings`), re-renders
//! the form with HTTP 200 HTML on validation errors, and renders the returned
//! message in the result banner.
//!
//! Upload-side work is injected through the [`ConnectionChecks`] trait so
//! tests can use in-memory fakes and production can swap in real clients.

use async_trait::async_trait;
use axum::extract::State;
use axum::response::Response;
use tgab_config::{Settings, SftpConfig as ConfigSftpConfig};
use tgab_upload::ftps::{
    FTPS_TIMEOUT_SECONDS, FtpTransport, FtpsError, FtpsOptions, RawFtpsOptions, SecurityMode,
    SuppaFtpTransport,
};
use tgab_upload::sftp::{SftpClient, SftpConfig as UploadSftpConfig};

use crate::AppDeps;
use crate::forms;

/// Banner message when SFTP is not enabled in the submitted settings.
pub const MSG_SFTP_DISABLED: &str = "SFTP не используется.";
/// Banner message when FTPS is not enabled in the submitted settings.
pub const MSG_FTPS_DISABLED: &str = "FTPS не используется.";
/// Banner message when manifest warmup is requested with FTPS disabled.
pub const MSG_WARMUP_DISABLED: &str = "Прогрев manifest: FTPS не используется.";
/// Banner message when manifest warmup is requested without a channel.
pub const MSG_WARMUP_CHANNEL: &str = "Прогрев manifest: укажите CHANNEL_ID.";
/// Prefix of the manifest warmup result message (fast mode notice, legacy
/// `warmup_ftps_manifest`).
pub const MSG_WARMUP_DONE_PREFIX: &str =
    "Прогрев manifest завершен. Проверка выполнялась без SHA-256 (только быстрый режим).";
/// Audit message used by [`RealConnectionChecks`] until the channel audit is
/// ported from `legacy-python/src/web/ops/ftps_ops.py`.
pub const MSG_AUDIT_UNAVAILABLE: &str = "FTPS проверка: ошибка (аудит канала не реализован).";

/// Upload-side operations the connection check endpoints call.
///
/// Production code uses [`RealConnectionChecks`]; tests install in-memory
/// fakes through [`AppDeps::with_connection_checks`].
#[async_trait]
pub trait ConnectionChecks: Send + Sync {
    /// Legacy `_validate_sftp`: returns `(ok, message)`.
    async fn validate_sftp(&self, settings: &Settings) -> (bool, String);

    /// Legacy `_validate_ftps`: returns `(ok, message)`.
    async fn validate_ftps(&self, settings: &Settings) -> (bool, String);

    /// Legacy `ftps_audit_selected_channel`: checks the selected channel's
    /// local download records against the FTPS server and returns
    /// `(ok, message)`.
    async fn audit_ftps_selected_channel(&self, settings: &Settings) -> (bool, String);

    /// Legacy `fetch_preview` cache refresh after a successful audit. Returns
    /// whether the preview was refreshed. Defaults to a no-op.
    async fn fetch_preview(&self, settings: &Settings) -> bool {
        let _ = settings;
        false
    }
}

/// Production [`ConnectionChecks`] backed by the `tgab-upload` clients.
///
/// `validate_sftp` and `validate_ftps` perform real connection checks.
/// `audit_ftps_selected_channel` reports [`MSG_AUDIT_UNAVAILABLE`] until the
/// channel audit (DB download records + Telegram channel resolution) is
/// ported; `fetch_preview` is a no-op placeholder for the preview cache.
#[derive(Debug, Default, Clone, Copy)]
pub struct RealConnectionChecks;

impl RealConnectionChecks {
    /// Creates the production checks implementation.
    pub fn new() -> Self {
        Self
    }
}

/// Maps `tgab-config`'s SFTP settings onto the upload client configuration.
fn upload_sftp_config(config: &ConfigSftpConfig) -> UploadSftpConfig {
    UploadSftpConfig {
        enabled: true,
        host: config.host.clone(),
        port: u32::from(config.port),
        username: config.username.clone(),
        password: config.password.clone(),
        remote_dir: config.remote_dir.clone(),
        ..UploadSftpConfig::default()
    }
}

#[async_trait]
impl ConnectionChecks for RealConnectionChecks {
    async fn validate_sftp(&self, settings: &Settings) -> (bool, String) {
        let Some(sftp) = settings.sftp.as_ref() else {
            return (true, "SFTP выключен.".to_string());
        };
        let mut client = SftpClient::new(upload_sftp_config(sftp));
        client.validate_connection().await
    }

    async fn validate_ftps(&self, settings: &Settings) -> (bool, String) {
        let Some(ftps) = settings.ftps.as_ref() else {
            return (true, "FTPS выключен.".to_string());
        };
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
        let options = match FtpsOptions::from_raw(raw) {
            Ok(options) => options,
            Err(err) => {
                return (false, format!("FTPS: ошибка подключения ({err})"));
            }
        };

        let mut transport = SuppaFtpTransport::new();
        let outcome = (|| -> Result<String, FtpsError> {
            transport.connect_and_login(&options)?;
            transport.ensure_remote_dir(&ftps.remote_dir)
        })();
        let _ = transport.quit();

        match outcome {
            Ok(base_remote) => {
                let tls_mode = if options.verify_tls {
                    "verify=on"
                } else {
                    "verify=off"
                };
                let transfer_mode = if options.passive_forced {
                    "passive(auto)"
                } else {
                    "passive"
                };
                let secure_mode = match options.security_mode {
                    SecurityMode::Explicit => "explicit",
                    SecurityMode::Implicit => "implicit",
                };
                let forced_note = if options.passive_forced {
                    " Active mode недоступен в текущем FTPS клиенте, режим был автоматически переключен на passive."
                } else {
                    ""
                };
                let message = format!(
                    "FTPS: подключение установлено ({tls_mode}; mode={transfer_mode}; security={secure_mode}; encoding={}; hash_verify={}). Каталог доступен: {base_remote}.{forced_note}",
                    options.encoding,
                    if settings.ftps_verify_hash {
                        "on"
                    } else {
                        "off"
                    },
                );
                (true, message)
            }
            Err(err) => (false, describe_ftps_connect_error(&err)),
        }
    }

    async fn audit_ftps_selected_channel(&self, _settings: &Settings) -> (bool, String) {
        (false, MSG_AUDIT_UNAVAILABLE.to_string())
    }
}

/// Legacy FTPS `validate_connection` error mapping (TLS certificate, timeout
/// and generic connection errors).
fn describe_ftps_connect_error(err: &FtpsError) -> String {
    match err {
        FtpsError::Tls(_) => format!(
            "FTPS: ошибка TLS-сертификата. Проверьте цепочку сертификатов на сервере или отключите проверку TLS в настройках FTPS. ({err})"
        ),
        FtpsError::Io(io)
            if matches!(
                io.kind(),
                std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
            ) =>
        {
            format!(
                "FTPS: таймаут чтения/ответа сервера. Проверьте доступность хоста/порта, настройки firewall/NAT и режим FTPS на сервере. (timeout={FTPS_TIMEOUT_SECONDS}s; {err})"
            )
        }
        _ => format!("FTPS: ошибка подключения ({err})"),
    }
}

fn checks_of(deps: &AppDeps) -> std::sync::Arc<dyn ConnectionChecks> {
    deps.connection_checks
        .clone()
        .unwrap_or_else(|| std::sync::Arc::new(RealConnectionChecks::new()))
}

fn trimmed_channel(settings: &Settings) -> &str {
    settings.channel_id.as_deref().unwrap_or("").trim()
}

/// `POST /check_sftp`: validate the SFTP connection and update the runtime
/// status fields.
pub async fn check_sftp_handler(State(deps): State<AppDeps>, body: String) -> Response {
    let (form, settings) = match forms::parse_submitted_settings(&deps, &body, false).await {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    if let Err(response) = forms::persist_settings(&deps, &form, &settings).await {
        return response;
    }

    let checks = checks_of(&deps);
    let (sftp_ok, sftp_message) = checks.validate_sftp(&settings).await;
    let message = if settings.sftp.is_some() {
        deps.state
            .set_sftp_status(true, sftp_ok, sftp_message.clone());
        sftp_message
    } else {
        deps.state.set_sftp_status(false, true, MSG_SFTP_DISABLED);
        MSG_SFTP_DISABLED.to_string()
    };
    forms::render_index(&deps, form, message)
}

/// `POST /check_ftps`: validate the FTPS connection and, when a channel is
/// selected and the connection works, audit the channel and refresh preview.
pub async fn check_ftps_handler(State(deps): State<AppDeps>, body: String) -> Response {
    let (form, settings) = match forms::parse_submitted_settings(&deps, &body, false).await {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    if let Err(response) = forms::persist_settings(&deps, &form, &settings).await {
        return response;
    }

    let checks = checks_of(&deps);
    let (ftps_ok, ftps_message) = checks.validate_ftps(&settings).await;
    let message = if settings.ftps.is_some() {
        deps.state
            .set_ftps_status(true, ftps_ok, ftps_message.clone());
        let mut message = ftps_message;
        let channel = trimmed_channel(&settings);
        if ftps_ok && !channel.is_empty() && channel != "_" {
            let (audit_ok, audit_message) = checks.audit_ftps_selected_channel(&settings).await;
            message = format!("{message} {audit_message}").trim().to_string();
            if audit_ok {
                checks.fetch_preview(&settings).await;
            }
        }
        message
    } else {
        deps.state.set_ftps_status(false, true, MSG_FTPS_DISABLED);
        MSG_FTPS_DISABLED.to_string()
    };
    forms::render_index(&deps, form, message)
}

/// `POST /warmup_ftps_manifest`: validate FTPS and audit the selected channel
/// with hash verification forced off (fast manifest warmup).
pub async fn warmup_ftps_manifest_handler(State(deps): State<AppDeps>, body: String) -> Response {
    let (form, settings) = match forms::parse_submitted_settings(&deps, &body, false).await {
        Ok(parsed) => parsed,
        Err(response) => return response,
    };
    if let Err(response) = forms::persist_settings(&deps, &form, &settings).await {
        return response;
    }

    if settings.ftps.is_none() {
        deps.state.set_ftps_status(false, true, MSG_FTPS_DISABLED);
        return forms::render_index(&deps, form, MSG_WARMUP_DISABLED);
    }

    let checks = checks_of(&deps);
    let (ftps_ok, ftps_message) = checks.validate_ftps(&settings).await;
    deps.state
        .set_ftps_status(true, ftps_ok, ftps_message.clone());
    if !ftps_ok {
        return forms::render_index(&deps, form, format!("Прогрев manifest: {ftps_message}"));
    }

    let channel = trimmed_channel(&settings);
    if channel.is_empty() || channel == "_" {
        return forms::render_index(&deps, form, MSG_WARMUP_CHANNEL);
    }

    let mut warmup_settings = settings.clone();
    warmup_settings.ftps_verify_hash = false;
    let (audit_ok, audit_message) = checks.audit_ftps_selected_channel(&warmup_settings).await;
    let result_message = format!("{MSG_WARMUP_DONE_PREFIX} {audit_message}");
    if audit_ok {
        checks.fetch_preview(&settings).await;
    }
    forms::render_index(&deps, form, result_message)
}
