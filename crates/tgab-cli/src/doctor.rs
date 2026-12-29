//! `tgab doctor`: report PostgreSQL connectivity, settings count, post-migration
//! warnings, and Telegram session state.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::Result;
use clap::Args;
use tgab_store::settings_repo::SettingsRepo;
use tgab_store::{Db, is_valid_schema};
use tgab_telegram::session::load_or_create;

/// Legacy 1.x `app_settings` keys that v2 no longer reads.
pub const IGNORED_LEGACY_KEYS: [&str; 5] =
    ["API_ID", "API_HASH", "PHONE", "SESSION_NAME", "DB_PATH"];

/// Arguments of `tgab doctor`.
#[derive(Debug, Clone, PartialEq, Eq, Args)]
pub struct DoctorArgs {
    /// PostgreSQL connection URL (defaults to `DATABASE_URL`)
    #[arg(long, value_name = "URL")]
    pub database_url: Option<String>,
    /// Target PostgreSQL schema (defaults to `DB_SCHEMA` or `tgab`)
    #[arg(long, value_name = "SCHEMA")]
    pub schema: Option<String>,
    /// Telegram session file (defaults to `SESSION_PATH`, else `<SESSION_NAME>.session`)
    #[arg(long, value_name = "PATH")]
    pub session: Option<PathBuf>,
}

/// Print-ready report from `tgab doctor`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DoctorReport {
    /// Lines to print to stdout, in order.
    pub lines: Vec<String>,
    /// `false` when a fatal check (for example PostgreSQL connectivity) failed.
    pub healthy: bool,
}

/// Inputs resolved from CLI flags and the process environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DoctorSettings {
    pub database_url: Option<String>,
    pub schema: String,
    pub session_path: PathBuf,
}

/// Resolve doctor arguments with flags taking precedence over the environment.
pub fn resolve_settings(args: &DoctorArgs, env: &dyn Fn(&str) -> Option<String>) -> DoctorSettings {
    let env_trim = |key: &str| {
        env(key)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    let flag_trim = |value: &Option<String>| {
        value
            .as_ref()
            .map(|raw| raw.trim().to_string())
            .filter(|value| !value.is_empty())
    };

    let database_url = flag_trim(&args.database_url).or_else(|| env_trim("DATABASE_URL"));
    let schema = flag_trim(&args.schema)
        .or_else(|| env_trim("DB_SCHEMA"))
        .unwrap_or_else(|| "tgab".to_string());

    let session_path = args
        .session
        .clone()
        .or_else(|| env_trim("SESSION_PATH").map(PathBuf::from))
        .unwrap_or_else(|| {
            let name = env_trim("SESSION_NAME").unwrap_or_else(|| "user_session".to_string());
            PathBuf::from(format!("{name}.session"))
        });

    DoctorSettings {
        database_url,
        schema,
        session_path,
    }
}

/// Runs the doctor checks and builds the report lines.
pub async fn execute(args: &DoctorArgs) -> Result<DoctorReport> {
    let settings = resolve_settings(args, &|key| std::env::var(key).ok());
    let mut lines = Vec::new();
    let mut healthy = true;
    let mut settings_map: Option<BTreeMap<String, String>> = None;

    match &settings.database_url {
        None => {
            healthy = false;
            lines.push("postgres: failed: DATABASE_URL is not set".to_string());
        }
        Some(url) => {
            if !is_valid_schema(&settings.schema) {
                healthy = false;
                lines.push(format!(
                    "postgres: failed: invalid schema name {:?}",
                    settings.schema
                ));
            } else {
                match Db::connect(url, &settings.schema).await {
                    Ok(db) => {
                        lines.push(format!("postgres: ok (schema {})", settings.schema));
                        match SettingsRepo::new(&db).all().await {
                            Ok(map) => settings_map = Some(map),
                            Err(err) => {
                                healthy = false;
                                lines.push(format!("app_settings: failed: {}", one_line(&err)));
                            }
                        }
                    }
                    Err(err) => {
                        healthy = false;
                        lines.push(format!("postgres: failed: {}", one_line(&err)));
                    }
                }
            }
        }
    }

    match &settings_map {
        Some(map) => {
            let count = map.len();
            let noun = if count == 1 { "key" } else { "keys" };
            lines.push(format!("app_settings: {count} {noun}"));
            for key in IGNORED_LEGACY_KEYS {
                if map.contains_key(key) {
                    lines.push(format!("warning: legacy setting {key} is ignored in v2"));
                }
            }
        }
        None => lines.push("app_settings: unavailable".to_string()),
    }

    lines.push(telegram_status(&settings.session_path));

    Ok(DoctorReport { lines, healthy })
}

/// Offline Telegram session status: a session file with an auth key on its
/// home DC is treated as authorized; a missing or fresh file is not.
fn telegram_status(path: &Path) -> String {
    if !path.exists() {
        return format!(
            "telegram: not authorized (session file {} not found)",
            path.display()
        );
    }
    match load_or_create(path) {
        Ok(session) => match session.is_home_dc_authorized() {
            Ok(true) => format!("telegram: authorized (session {})", path.display()),
            Ok(false) => format!(
                "telegram: not authorized (no auth key in session {})",
                path.display()
            ),
            Err(err) => format!("telegram: error: {err}"),
        },
        Err(err) => format!("telegram: error: {err}"),
    }
}

fn one_line(err: &anyhow::Error) -> String {
    format!("{err:#}").replace(['\n', '\r'], " ")
}
