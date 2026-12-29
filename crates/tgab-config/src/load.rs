//! Settings loading with environment-over-database precedence.
//!
//! [`load_settings`] is a pure function: callers pass an environment lookup
//! closure and the `app_settings` key/value map, so no `std::env` or database
//! access happens here. Precedence, trimming, boolean parsing, and defaults
//! mirror `legacy-python/src/core/config.py`.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

use crate::settings::{
    FtpsConfig, MtProxyEndpoint, MtProxySecretKind, ProxyConfig, Settings, SftpConfig,
};

/// Error produced while loading or converting configuration values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}

impl ConfigError {
    /// Build a configuration error with a human-readable message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// The error message.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConfigError {}

/// Parse a boolean the way the legacy configuration did.
///
/// Accepts `1`, `true`, `yes`, and `on` case-insensitively (surrounding
/// whitespace ignored); everything else is `false`.
pub fn to_bool(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

/// Resolve a setting: non-empty trimmed environment value first, then the
/// trimmed database value, else an empty string.
fn env_or_db(
    env: &dyn Fn(&str) -> Option<String>,
    db: &BTreeMap<String, String>,
    key: &str,
) -> String {
    let env_value = env(key).unwrap_or_default();
    let trimmed = env_value.trim();
    if !trimmed.is_empty() {
        return trimmed.to_string();
    }
    db.get(key)
        .map(|value| value.trim().to_string())
        .unwrap_or_default()
}

fn non_empty(value: String) -> Option<String> {
    if value.is_empty() { None } else { Some(value) }
}

fn with_default(value: String, default: &str) -> String {
    if value.is_empty() {
        default.to_string()
    } else {
        value
    }
}

fn bool_setting(
    env: &dyn Fn(&str) -> Option<String>,
    db: &BTreeMap<String, String>,
    key: &str,
    default: bool,
) -> bool {
    let raw = env_or_db(env, db, key);
    if raw.is_empty() {
        default
    } else {
        to_bool(&raw)
    }
}

fn parse_integer(key: &str, raw: &str) -> Result<i64, ConfigError> {
    raw.parse::<i64>()
        .map_err(|_| ConfigError::new(format!("{key} must be an integer")))
}

fn parse_port(key: &str, raw: &str) -> Result<u16, ConfigError> {
    let value = parse_integer(key, raw)?;
    if value < 0 || value > i64::from(u16::MAX) {
        return Err(ConfigError::new(format!("{key} is out of range")));
    }
    Ok(value as u16)
}

/// Load [`Settings`] from an environment lookup and database values.
///
/// For every key the environment wins when it holds a non-blank value; a
/// missing or whitespace-only environment value falls back to the database.
/// All values are trimmed.
pub fn load_settings(
    env: &dyn Fn(&str) -> Option<String>,
    db_values: &BTreeMap<String, String>,
) -> Result<Settings, ConfigError> {
    let api_id = match env_or_db(env, db_values, "API_ID") {
        raw if raw.is_empty() => None,
        raw => Some(
            raw.parse::<i32>()
                .map_err(|_| ConfigError::new("API_ID must be an integer"))?,
        ),
    };
    let api_hash = non_empty(env_or_db(env, db_values, "API_HASH"));
    // `CHANNEL` is the legacy environment alias for `CHANNEL_ID`.
    let channel_id = non_empty(env_or_db(env, db_values, "CHANNEL_ID"))
        .or_else(|| non_empty(env("CHANNEL").unwrap_or_default().trim().to_string()));

    let download_dir = PathBuf::from(with_default(
        env_or_db(env, db_values, "DOWNLOAD_DIR"),
        "downloads",
    ));

    // v2 `SESSION_PATH` wins; otherwise derive the grammers session path from
    // the legacy `SESSION_NAME` (`<name>.session`).
    let session_path = {
        let explicit = env_or_db(env, db_values, "SESSION_PATH");
        if !explicit.is_empty() {
            PathBuf::from(explicit)
        } else {
            let name = with_default(env_or_db(env, db_values, "SESSION_NAME"), "user_session");
            PathBuf::from(format!("{name}.session"))
        }
    };

    let scan_limit_raw = with_default(env_or_db(env, db_values, "STARTUP_SCAN_LIMIT"), "200");
    let scan_limit = parse_integer("STARTUP_SCAN_LIMIT", &scan_limit_raw)?;
    if scan_limit < 0 {
        return Err(ConfigError::new("STARTUP_SCAN_LIMIT must be >= 0"));
    }
    let startup_scan_limit = u32::try_from(scan_limit)
        .map_err(|_| ConfigError::new("STARTUP_SCAN_LIMIT is out of range"))?;

    let concurrency_raw = with_default(env_or_db(env, db_values, "DOWNLOAD_CONCURRENCY"), "3");
    let concurrency = parse_integer("DOWNLOAD_CONCURRENCY", &concurrency_raw)?;
    if concurrency < 1 {
        return Err(ConfigError::new("DOWNLOAD_CONCURRENCY must be >= 1"));
    }
    let download_concurrency = u32::try_from(concurrency)
        .map_err(|_| ConfigError::new("DOWNLOAD_CONCURRENCY is out of range"))?;

    let proxy_type_raw = env_or_db(env, db_values, "PROXY_TYPE").to_ascii_lowercase();
    let use_mtproxy_flag = to_bool(&env_or_db(env, db_values, "USE_MTPROXY"));
    let proxy_type = if matches!(
        proxy_type_raw.as_str(),
        "none" | "mtproxy" | "socks5" | "http"
    ) {
        proxy_type_raw
    } else if use_mtproxy_flag {
        "mtproxy".to_string()
    } else {
        "none".to_string()
    };
    let proxy = match proxy_type.as_str() {
        "mtproxy" => {
            let link = env_or_db(env, db_values, "MTPROXY_LINK");
            if link.is_empty() {
                return Err(ConfigError::new(
                    "PROXY_TYPE=mtproxy / USE_MTPROXY enabled but MTPROXY_LINK is empty.",
                ));
            }
            let endpoint = parse_mtproxy_endpoint(&link)?;
            ProxyConfig::MtProxy { link, endpoint }
        }
        "socks5" | "http" => {
            let default_port = if proxy_type == "socks5" {
                "1080"
            } else {
                "8080"
            };
            let port_raw = with_default(env_or_db(env, db_values, "PROXY_PORT"), default_port);
            let port_value = parse_integer("PROXY_PORT", &port_raw)?;
            let host = env_or_db(env, db_values, "PROXY_HOST");
            // Legacy rule: an explicit socks5/http proxy needs both host and a positive port.
            if host.is_empty() || port_value <= 0 {
                return Err(ConfigError::new(format!(
                    "PROXY_TYPE={proxy_type} requires PROXY_HOST and PROXY_PORT."
                )));
            }
            let port = u16::try_from(port_value)
                .map_err(|_| ConfigError::new("PROXY_PORT is out of range"))?;
            let username = non_empty(env_or_db(env, db_values, "PROXY_USERNAME"));
            let password = non_empty(env_or_db(env, db_values, "PROXY_PASSWORD"));
            if proxy_type == "socks5" {
                ProxyConfig::Socks5 {
                    host,
                    port,
                    username,
                    password,
                }
            } else {
                ProxyConfig::Http {
                    host,
                    port,
                    username,
                    password,
                }
            }
        }
        _ => ProxyConfig::None,
    };

    let use_sftp = bool_setting(env, db_values, "USE_SFTP", false);
    let sftp_port_raw = with_default(env_or_db(env, db_values, "SFTP_PORT"), "22");
    let sftp_port = parse_port("SFTP_PORT", &sftp_port_raw)?;
    let sftp_host = env_or_db(env, db_values, "SFTP_HOST");
    let sftp_username = env_or_db(env, db_values, "SFTP_USERNAME");
    if use_sftp && (sftp_host.is_empty() || sftp_username.is_empty()) {
        return Err(ConfigError::new(
            "USE_SFTP is enabled but SFTP_HOST/SFTP_USERNAME is empty.",
        ));
    }
    let sftp = if use_sftp {
        Some(SftpConfig {
            host: sftp_host,
            port: sftp_port,
            username: sftp_username,
            password: env_or_db(env, db_values, "SFTP_PASSWORD"),
            remote_dir: with_default(env_or_db(env, db_values, "SFTP_REMOTE_DIR"), "/uploads"),
        })
    } else {
        None
    };
    let cleanup_local_after_sftp = bool_setting(env, db_values, "CLEANUP_LOCAL_AFTER_SFTP", false);

    let use_ftps = bool_setting(env, db_values, "USE_FTPS", false);
    let ftps_port_raw = with_default(env_or_db(env, db_values, "FTPS_PORT"), "21");
    let ftps_port = parse_port("FTPS_PORT", &ftps_port_raw)?;
    let encoding_raw =
        with_default(env_or_db(env, db_values, "FTPS_ENCODING"), "auto").to_ascii_lowercase();
    let encoding = match encoding_raw.as_str() {
        "auto" | "utf-8" | "cp1251" | "latin-1" => encoding_raw,
        _ => "auto".to_string(),
    };
    let ftps_verify_tls = bool_setting(env, db_values, "FTPS_VERIFY_TLS", true);
    // Active FTPS transfer mode is not supported by the upload flow; passive
    // mode is forced on whenever FTPS is enabled (legacy behavior).
    let ftps_passive_mode = use_ftps || bool_setting(env, db_values, "FTPS_PASSIVE_MODE", true);
    let security_raw = with_default(env_or_db(env, db_values, "FTPS_SECURITY_MODE"), "explicit")
        .to_ascii_lowercase();
    let security_mode = match security_raw.as_str() {
        "explicit" | "implicit" => security_raw,
        _ => "explicit".to_string(),
    };
    let upload_concurrency_raw =
        with_default(env_or_db(env, db_values, "FTPS_UPLOAD_CONCURRENCY"), "2");
    let upload_concurrency_value =
        parse_integer("FTPS_UPLOAD_CONCURRENCY", &upload_concurrency_raw)?;
    let upload_concurrency = if upload_concurrency_value < 1 {
        1
    } else {
        u32::try_from(upload_concurrency_value)
            .map_err(|_| ConfigError::new("FTPS_UPLOAD_CONCURRENCY is out of range"))?
    };
    let ftps_host = env_or_db(env, db_values, "FTPS_HOST");
    let ftps_username = env_or_db(env, db_values, "FTPS_USERNAME");
    if use_ftps && (ftps_host.is_empty() || ftps_username.is_empty()) {
        return Err(ConfigError::new(
            "USE_FTPS is enabled but FTPS_HOST/FTPS_USERNAME is empty.",
        ));
    }
    if use_sftp && use_ftps {
        return Err(ConfigError::new(
            "USE_SFTP and USE_FTPS cannot be enabled together.",
        ));
    }
    let ftps = if use_ftps {
        Some(FtpsConfig {
            host: ftps_host,
            port: ftps_port,
            username: ftps_username,
            password: env_or_db(env, db_values, "FTPS_PASSWORD"),
            remote_dir: with_default(env_or_db(env, db_values, "FTPS_REMOTE_DIR"), "/uploads"),
            encoding,
            verify_tls: ftps_verify_tls,
            passive_mode: ftps_passive_mode,
            security_mode,
            upload_concurrency,
        })
    } else {
        None
    };
    let cleanup_local_after_ftps = bool_setting(env, db_values, "CLEANUP_LOCAL_AFTER_FTPS", false);
    let ftps_verify_hash = bool_setting(env, db_values, "FTPS_VERIFY_HASH", true);

    let interval_raw = with_default(
        env_or_db(env, db_values, "AUTO_CHECK_INTERVAL_SECONDS"),
        "7200",
    );
    let auto_check_interval_secs = interval_raw
        .parse::<u64>()
        .map_err(|_| ConfigError::new("AUTO_CHECK_INTERVAL_SECONDS must be an integer"))?;

    let app_host = with_default(env_or_db(env, db_values, "APP_HOST"), "127.0.0.1");
    let app_port_raw = with_default(env_or_db(env, db_values, "APP_PORT"), "8080");
    let app_port = parse_port("APP_PORT", &app_port_raw)?;
    let open_browser = bool_setting(env, db_values, "OPEN_BROWSER", true);
    let log_level = with_default(env_or_db(env, db_values, "LOG_LEVEL"), "info");

    Ok(Settings {
        api_id,
        api_hash,
        channel_id,
        download_dir,
        session_path,
        startup_scan_limit,
        download_concurrency,
        proxy,
        sftp,
        ftps,
        cleanup_local_after_sftp,
        cleanup_local_after_ftps,
        ftps_verify_hash,
        auto_check_interval_secs,
        app_host,
        app_port,
        open_browser,
        log_level,
    })
}

/// Minimal MTProxy link extraction for the loader.
///
/// The full parser with base64/Fake-TLS secret normalization lives in the
/// crate's `mtproxy` module; this handles the standard link forms so the
/// loader can produce a typed [`MtProxyEndpoint`].
fn parse_mtproxy_endpoint(link: &str) -> Result<MtProxyEndpoint, ConfigError> {
    let raw = link.trim();
    if raw.is_empty() {
        return Err(ConfigError::new("MTPROXY_LINK is empty."));
    }

    let query = if raw.contains("://") || raw.starts_with("tg:") {
        match raw.split_once('?') {
            Some((_, query)) => query,
            None => raw,
        }
    } else {
        raw
    };

    if query.contains("server=") || query.contains("port=") || query.contains("secret=") {
        let mut server = String::new();
        let mut port_raw = String::new();
        let mut secret_raw = String::new();
        for pair in query.trim_start_matches('?').split('&') {
            let Some((key, value)) = pair.split_once('=') else {
                continue;
            };
            let value = percent_decode(value);
            match key {
                "server" => server = value.trim().to_string(),
                "port" => port_raw = value.trim().to_string(),
                "secret" => secret_raw = value.trim().to_string(),
                _ => {}
            }
        }
        return build_endpoint(&server, &port_raw, &secret_raw);
    }

    // Fallback: host:port:secret
    if raw.matches(':').count() >= 2 {
        let mut parts = raw.rsplitn(3, ':');
        let secret_raw = parts.next().unwrap_or_default().trim().to_string();
        let port_raw = parts.next().unwrap_or_default().trim().to_string();
        let server = parts.next().unwrap_or_default().trim().to_string();
        return build_endpoint(&server, &port_raw, &secret_raw);
    }

    Err(ConfigError::new(format!(
        "Invalid MTPROXY_LINK. Expected format: server=HOST&port=PORT&secret=SECRET \
         or https://t.me/proxy?server=...&port=...&secret=... (got {raw:?})"
    )))
}

fn build_endpoint(
    server: &str,
    port_raw: &str,
    secret_raw: &str,
) -> Result<MtProxyEndpoint, ConfigError> {
    if server.is_empty() || port_raw.is_empty() || secret_raw.is_empty() {
        return Err(ConfigError::new(
            "Invalid MTPROXY_LINK. Expected format: server=HOST&port=PORT&secret=SECRET \
             or https://t.me/proxy?server=...&port=...&secret=...",
        ));
    }
    let port: u16 = port_raw
        .parse()
        .map_err(|_| ConfigError::new("Invalid MTProxy port in MTPROXY_LINK."))?;
    if port == 0 {
        return Err(ConfigError::new(
            "Invalid MTProxy port range in MTPROXY_LINK.",
        ));
    }
    let low = secret_raw.to_ascii_lowercase();
    let (kind, secret) = if low.starts_with("ee") && low.len() >= 34 {
        (MtProxySecretKind::Ee, low[2..].to_string())
    } else if low.starts_with("dd") && low.len() >= 34 {
        (MtProxySecretKind::Dd, low)
    } else if low.chars().all(|c| c.is_ascii_hexdigit()) && low.len() == 32 {
        (MtProxySecretKind::Plain, low)
    } else {
        return Err(ConfigError::new(
            "Invalid MTProxy secret. Expected hex (optionally with dd/ee prefix) \
             or base64 secret from t.me/proxy link.",
        ));
    };
    Ok(MtProxyEndpoint {
        host: server.to_string(),
        port,
        secret,
        kind,
        raw_secret: secret_raw.to_string(),
    })
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).ok();
            if let Some(decoded) = hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                out.push(decoded);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
