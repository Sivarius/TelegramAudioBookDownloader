//! Windows data directories and rolling file logging (plan task T10.2).
//!
//! Default layout under `%LOCALAPPDATA%\tgab\`:
//!
//! ```text
//! %LOCALAPPDATA%\tgab\
//! ├── pgdata/             embedded PostgreSQL cluster (see `embedded_pg`)
//! ├── logs/tgab.log       daily rolling log (tracing-appender, e.g. tgab.log.YYYY-MM-DD)
//! ├── debug.log.txt       legacy compatibility file read by `GET /debug_logs`
//! ├── telegram.session    Telegram user session
//! └── config.toml         optional user overrides
//! ```
//!
//! Downloads default to `%USERPROFILE%\Downloads\tgab`. Environment overrides
//! (`TGAB_DATA_DIR`, `TGAB_DOWNLOADS_DIR`) win over the platform defaults, and
//! `config.toml` is reserved for optional overrides at the resolved location.
//! [`resolve_paths`] is a pure function over an env lookup so it is testable
//! without touching the process environment.

use std::path::{Path, PathBuf};

use tracing_appender::non_blocking::{NonBlocking, WorkerGuard};

/// Directory name of the application data root.
pub const APP_DIR_NAME: &str = "tgab";
/// Embedded PostgreSQL cluster directory inside the data root.
pub const PGDATA_DIR: &str = "pgdata";
/// Log directory inside the data root.
pub const LOGS_DIR: &str = "logs";
/// File prefix of the daily rolling log (tracing-appender appends `.YYYY-MM-DD`).
pub const LOG_FILE: &str = "tgab.log";
/// Legacy debug log file read by `GET /debug_logs`.
pub const DEBUG_LOG_FILE: &str = "debug.log.txt";
/// Telegram session file inside the data root.
pub const SESSION_FILE: &str = "telegram.session";
/// Optional user override file inside the data root.
pub const CONFIG_FILE: &str = "config.toml";
/// Downloads subdirectory name under the user's `Downloads` folder.
pub const DOWNLOADS_DIR_NAME: &str = "tgab";

/// Environment variable overriding the application data root.
pub const DATA_DIR_ENV: &str = "TGAB_DATA_DIR";
/// Environment variable overriding the downloads directory.
pub const DOWNLOADS_DIR_ENV: &str = "TGAB_DOWNLOADS_DIR";

/// Resolved application directories.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Paths {
    /// Application data root (`%LOCALAPPDATA%\tgab` by default).
    pub data_dir: PathBuf,
    /// Embedded PostgreSQL cluster directory (`<data_dir>/pgdata`).
    pub pgdata_dir: PathBuf,
    /// Log directory (`<data_dir>/logs`).
    pub logs_dir: PathBuf,
    /// Daily rolling log prefix (`<data_dir>/logs/tgab.log`).
    pub log_file: PathBuf,
    /// Legacy debug log file (`<data_dir>/debug.log.txt`).
    pub debug_log_file: PathBuf,
    /// Telegram session file (`<data_dir>/telegram.session`).
    pub session_file: PathBuf,
    /// Optional configuration overrides (`<data_dir>/config.toml`).
    pub config_file: PathBuf,
    /// Downloads directory (`%USERPROFILE%\Downloads\tgab` by default).
    pub downloads_dir: PathBuf,
}

impl Paths {
    /// Resolves the paths from the current process environment.
    pub fn from_env() -> Self {
        resolve_paths(|key| std::env::var(key).ok())
    }
}

/// Pure path resolution over an environment lookup.
///
/// Precedence for the data root: non-empty `TGAB_DATA_DIR`, then
/// `%LOCALAPPDATA%\tgab` (Windows), then `$XDG_DATA_HOME/tgab`, then
/// `$HOME/.local/share/tgab`, then a relative `tgab` directory.
///
/// Precedence for downloads: non-empty `TGAB_DOWNLOADS_DIR`, then
/// `%USERPROFILE%\Downloads\tgab`, then `$HOME/Downloads/tgab`, then
/// `<data_dir>/downloads`.
pub fn resolve_paths<F>(env: F) -> Paths
where
    F: Fn(&str) -> Option<String>,
{
    let lookup = |key: &str| env(key).filter(|value| !value.trim().is_empty());

    let data_dir = lookup(DATA_DIR_ENV)
        .map(PathBuf::from)
        .or_else(|| lookup("LOCALAPPDATA").map(|base| PathBuf::from(base).join(APP_DIR_NAME)))
        .or_else(|| lookup("XDG_DATA_HOME").map(|base| PathBuf::from(base).join(APP_DIR_NAME)))
        .or_else(|| {
            lookup("HOME").map(|home| {
                PathBuf::from(home)
                    .join(".local")
                    .join("share")
                    .join(APP_DIR_NAME)
            })
        })
        .unwrap_or_else(|| PathBuf::from(APP_DIR_NAME));

    let downloads_dir = lookup(DOWNLOADS_DIR_ENV)
        .map(PathBuf::from)
        .or_else(|| {
            lookup("USERPROFILE")
                .or_else(|| lookup("HOME"))
                .map(|home| {
                    PathBuf::from(home)
                        .join("Downloads")
                        .join(DOWNLOADS_DIR_NAME)
                })
        })
        .unwrap_or_else(|| data_dir.join("downloads"));

    let logs_dir = data_dir.join(LOGS_DIR);

    Paths {
        pgdata_dir: data_dir.join(PGDATA_DIR),
        logs_dir: logs_dir.clone(),
        log_file: logs_dir.join(LOG_FILE),
        debug_log_file: data_dir.join(DEBUG_LOG_FILE),
        session_file: data_dir.join(SESSION_FILE),
        config_file: data_dir.join(CONFIG_FILE),
        downloads_dir,
        data_dir,
    }
}

/// Creates the data directories (`data_dir`, `pgdata`, `logs`, downloads).
pub fn ensure_dirs(paths: &Paths) -> std::io::Result<()> {
    std::fs::create_dir_all(&paths.data_dir)?;
    std::fs::create_dir_all(&paths.pgdata_dir)?;
    std::fs::create_dir_all(&paths.logs_dir)?;
    std::fs::create_dir_all(&paths.downloads_dir)?;
    Ok(())
}

/// Builds a non-blocking daily rolling appender writing `<logs_dir>/tgab.log`.
///
/// The returned [`WorkerGuard`] must be kept alive for as long as the
/// subscriber is installed so buffered records are flushed on shutdown.
pub fn rolling_log_writer(paths: &Paths) -> std::io::Result<(NonBlocking, WorkerGuard)> {
    std::fs::create_dir_all(&paths.logs_dir)?;
    let appender = tracing_appender::rolling::daily(&paths.logs_dir, LOG_FILE);
    Ok(tracing_appender::non_blocking(appender))
}

/// Resolves the legacy debug log path located in the data root for a given
/// data directory.
pub fn debug_log_path(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join(DEBUG_LOG_FILE)
}
