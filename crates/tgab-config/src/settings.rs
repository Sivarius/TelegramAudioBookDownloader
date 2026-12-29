//! Resolved configuration model.
//!
//! [`Settings`] mirrors the legacy Python `Settings` dataclass
//! (`legacy-python/src/core/models.py`) with two deliberate changes for v2:
//!
//! * Telegram API credentials and the default channel are optional — QR login
//!   works with the built-in application credentials and no preselected channel.
//! * Proxy selection is a typed [`ProxyConfig`] enum instead of a mode string
//!   plus the legacy `USE_MTPROXY` flag.

use std::path::PathBuf;

/// Fully resolved runtime configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// Telegram API id. `None` means "use the built-in application credentials"
    /// resolved in `tgab-telegram`.
    pub api_id: Option<i32>,
    /// Telegram API hash. `None` means "use the built-in application credentials"
    /// resolved in `tgab-telegram`.
    pub api_hash: Option<String>,
    /// Default channel reference (`@username`, numeric id, `t.me/...`), if any.
    pub channel_id: Option<String>,
    /// Directory where downloaded files are stored (`DOWNLOAD_DIR`).
    pub download_dir: PathBuf,
    /// Path of the grammers session file (`SESSION_PATH`; derived from the
    /// legacy `SESSION_NAME` when only that is set).
    pub session_path: PathBuf,
    /// Maximum number of messages scanned on startup (`STARTUP_SCAN_LIMIT`).
    pub startup_scan_limit: u32,
    /// Number of parallel downloads (`DOWNLOAD_CONCURRENCY`).
    pub download_concurrency: u32,
    /// Outbound proxy configuration (`PROXY_TYPE`).
    pub proxy: ProxyConfig,
    /// SFTP upload target; `None` when SFTP uploads are disabled.
    pub sftp: Option<SftpConfig>,
    /// FTPS upload target; `None` when FTPS uploads are disabled.
    pub ftps: Option<FtpsConfig>,
    /// Delete the local file after a successful SFTP upload.
    pub cleanup_local_after_sftp: bool,
    /// Delete the local file after a successful FTPS upload.
    pub cleanup_local_after_ftps: bool,
    /// Verify the remote SHA-256 after an FTPS upload when the server supports it.
    pub ftps_verify_hash: bool,
    /// Interval between automatic channel checks, in seconds.
    pub auto_check_interval_secs: u64,
    /// Web UI bind address (`APP_HOST`).
    pub app_host: String,
    /// Web UI bind port (`APP_PORT`).
    pub app_port: u16,
    /// Open the system browser when the web UI starts (`OPEN_BROWSER`).
    pub open_browser: bool,
    /// Log filter directive / level (`LOG_LEVEL`), e.g. `info` or `debug`.
    pub log_level: String,
}

/// Outbound proxy selection.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ProxyConfig {
    /// Direct connection, no proxy.
    #[default]
    None,
    /// SOCKS5 proxy (`PROXY_TYPE=socks5`).
    Socks5 {
        /// Proxy host.
        host: String,
        /// Proxy port.
        port: u16,
        /// Username; `None` when the proxy needs no authentication.
        username: Option<String>,
        /// Password; `None` when the proxy needs no authentication.
        password: Option<String>,
    },
    /// HTTP CONNECT proxy (`PROXY_TYPE=http`).
    Http {
        /// Proxy host.
        host: String,
        /// Proxy port.
        port: u16,
        /// Username; `None` when the proxy needs no authentication.
        username: Option<String>,
        /// Password; `None` when the proxy needs no authentication.
        password: Option<String>,
    },
    /// MTProxy link (`PROXY_TYPE=mtproxy` or legacy `USE_MTPROXY=1`).
    MtProxy {
        /// Original link exactly as configured (`MTPROXY_LINK`).
        link: String,
        /// Parsed endpoint; parsing lives in the crate's `mtproxy` module.
        endpoint: MtProxyEndpoint,
    },
}

/// Secret transport class for an MTProxy link (mirrors legacy `SecretKind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MtProxySecretKind {
    /// Classic 16-byte secret.
    Plain,
    /// Secure/randomized intermediate secret (`dd` prefix).
    Dd,
    /// Fake-TLS secret (`ee` prefix).
    Ee,
}

impl MtProxySecretKind {
    /// Lowercase legacy name: `plain`, `dd`, or `ee`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Plain => "plain",
            Self::Dd => "dd",
            Self::Ee => "ee",
        }
    }
}

/// Parsed MTProxy endpoint (mirrors legacy `MtproxyEndpoint`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MtProxyEndpoint {
    /// Proxy server host.
    pub host: String,
    /// Proxy server port.
    pub port: u16,
    /// Secret normalized for the selected transport.
    pub secret: String,
    /// Transport class of the secret.
    pub kind: MtProxySecretKind,
    /// Secret exactly as it appeared in the link (trimmed and unquoted only).
    pub raw_secret: String,
}

/// SFTP upload target (present only when SFTP uploads are enabled).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SftpConfig {
    /// SFTP host (`SFTP_HOST`).
    pub host: String,
    /// SFTP port (`SFTP_PORT`, default 22).
    pub port: u16,
    /// SFTP username (`SFTP_USERNAME`).
    pub username: String,
    /// SFTP password (`SFTP_PASSWORD`).
    pub password: String,
    /// Remote upload directory (`SFTP_REMOTE_DIR`, default `/uploads`).
    pub remote_dir: String,
}

/// FTPS upload target (present only when FTPS uploads are enabled).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FtpsConfig {
    /// FTPS host (`FTPS_HOST`).
    pub host: String,
    /// FTPS port (`FTPS_PORT`, default 21).
    pub port: u16,
    /// FTPS username (`FTPS_USERNAME`).
    pub username: String,
    /// FTPS password (`FTPS_PASSWORD`).
    pub password: String,
    /// Remote upload directory (`FTPS_REMOTE_DIR`, default `/uploads`).
    pub remote_dir: String,
    /// Listing encoding: `auto`, `utf-8`, `cp1251`, or `latin-1`.
    pub encoding: String,
    /// Verify the TLS certificate chain (`FTPS_VERIFY_TLS`, default true).
    pub verify_tls: bool,
    /// Passive transfer mode (`FTPS_PASSIVE_MODE`); always true when enabled.
    pub passive_mode: bool,
    /// Security mode: `explicit` (AUTH TLS) or `implicit`.
    pub security_mode: String,
    /// Parallel FTPS uploads (`FTPS_UPLOAD_CONCURRENCY`, default 2, minimum 1).
    pub upload_concurrency: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_settings() -> Settings {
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

    #[test]
    fn settings_is_cloneable_and_comparable() {
        let settings = sample_settings();
        assert_eq!(settings.clone(), settings);
    }

    #[test]
    fn proxy_defaults_to_none() {
        assert_eq!(ProxyConfig::default(), ProxyConfig::None);
    }

    #[test]
    fn proxy_variants_are_distinct() {
        let socks = ProxyConfig::Socks5 {
            host: "127.0.0.1".to_string(),
            port: 1080,
            username: Some("u".to_string()),
            password: Some("p".to_string()),
        };
        let http = ProxyConfig::Http {
            host: "127.0.0.1".to_string(),
            port: 8080,
            username: None,
            password: None,
        };
        assert_ne!(socks, http);
        assert_ne!(socks, ProxyConfig::None);
    }

    #[test]
    fn mtproxy_secret_kind_names_match_legacy() {
        assert_eq!(MtProxySecretKind::Plain.as_str(), "plain");
        assert_eq!(MtProxySecretKind::Dd.as_str(), "dd");
        assert_eq!(MtProxySecretKind::Ee.as_str(), "ee");
    }

    #[test]
    fn mtproxy_variant_carries_link_and_endpoint() {
        let endpoint = MtProxyEndpoint {
            host: "proxy.example.com".to_string(),
            port: 443,
            secret: "0123456789abcdef0123456789abcdef".to_string(),
            kind: MtProxySecretKind::Plain,
            raw_secret: "0123456789abcdef0123456789abcdef".to_string(),
        };
        let proxy = ProxyConfig::MtProxy {
            link: "server=proxy.example.com&port=443&secret=0123456789abcdef0123456789abcdef"
                .to_string(),
            endpoint: endpoint.clone(),
        };
        match proxy {
            ProxyConfig::MtProxy { endpoint: got, .. } => assert_eq!(got, endpoint),
            other => panic!("unexpected proxy variant: {other:?}"),
        }
    }

    #[test]
    fn sftp_and_ftps_configs_hold_legacy_fields() {
        let sftp = SftpConfig {
            host: "sftp.example.com".to_string(),
            port: 22,
            username: "user".to_string(),
            password: "secret".to_string(),
            remote_dir: "/uploads".to_string(),
        };
        let ftps = FtpsConfig {
            host: "ftps.example.com".to_string(),
            port: 21,
            username: "user".to_string(),
            password: "secret".to_string(),
            remote_dir: "/uploads".to_string(),
            encoding: "auto".to_string(),
            verify_tls: true,
            passive_mode: true,
            security_mode: "explicit".to_string(),
            upload_concurrency: 2,
        };
        assert_eq!(sftp.port, 22);
        assert!(ftps.verify_tls);
        assert!(ftps.passive_mode);
    }
}
