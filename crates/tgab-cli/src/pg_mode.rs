//! PostgreSQL storage-mode selection for `tgab serve` (T9.6).
//!
//! Resolution order (ADR 0003):
//!
//! 1. `TGAB_PG_MODE=external|embedded` forces a mode;
//! 2. `DATABASE_URL` set → [`PgMode::External`];
//! 3. binary built with the `embedded-pg` feature → [`PgMode::Embedded`];
//! 4. otherwise [`DATABASE_URL_REQUIRED`].
//!
//! [`resolve_pg_mode`] is pure: it neither reads the process environment nor
//! starts PostgreSQL, so every branch is unit-tested cheaply.

use std::path::PathBuf;

use anyhow::{Result, anyhow, bail};

/// Environment variable that forces the PostgreSQL storage mode.
pub const PG_MODE_ENV: &str = "TGAB_PG_MODE";

/// Environment variable overriding the embedded PostgreSQL data root.
pub const DATA_DIR_ENV: &str = "TGAB_DATA_DIR";

/// Error shown when no storage mode can be selected.
pub const DATABASE_URL_REQUIRED: &str =
    "DATABASE_URL is required (set it or use the Windows build)";

/// Whether this binary was built with the bundled embedded PostgreSQL.
///
/// Windows/desktop builds pass `--features embedded-pg`; Docker/Linux builds
/// keep default features and always talk to an external PostgreSQL.
pub const EMBEDDED_PG_AVAILABLE: bool = cfg!(feature = "embedded-pg");

/// Where `tgab serve` gets its PostgreSQL database from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgMode {
    /// Connect to the server at `DATABASE_URL`.
    External,
    /// Start or reuse the embedded local cluster under the data root.
    Embedded,
}

impl PgMode {
    /// Lower-case label used in logs and error messages.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::External => "external",
            Self::Embedded => "embedded",
        }
    }
}

fn non_empty(env: &dyn Fn(&str) -> Option<String>, key: &str) -> Option<String> {
    env(key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// Resolves the PostgreSQL storage mode for `tgab serve`.
///
/// `embedded_available` is the compile-time [`EMBEDDED_PG_AVAILABLE`] flag; it
/// is a parameter so tests can exercise builds both with and without the
/// `embedded-pg` feature.
///
/// # Errors
///
/// Returns an error for an unknown `TGAB_PG_MODE`, for
/// `TGAB_PG_MODE=external` without `DATABASE_URL`, for
/// `TGAB_PG_MODE=embedded` in a build without the `embedded-pg` feature, and
/// when neither `DATABASE_URL` nor embedded support is available.
pub fn resolve_pg_mode(
    env: &dyn Fn(&str) -> Option<String>,
    embedded_available: bool,
) -> Result<PgMode> {
    let database_url = non_empty(env, "DATABASE_URL");
    let forced = non_empty(env, PG_MODE_ENV).map(|value| value.to_ascii_lowercase());

    if let Some(forced) = forced.as_deref() {
        return match forced {
            "external" => {
                if database_url.is_some() {
                    Ok(PgMode::External)
                } else {
                    Err(anyhow!(
                        "DATABASE_URL is required when {PG_MODE_ENV}=external (set it or use the Windows build)"
                    ))
                }
            }
            "embedded" => {
                if embedded_available {
                    Ok(PgMode::Embedded)
                } else {
                    Err(anyhow!(
                        "{PG_MODE_ENV}=embedded requires a build with the `embedded-pg` feature (or set DATABASE_URL for an external PostgreSQL)"
                    ))
                }
            }
            other => Err(anyhow!(
                "invalid {PG_MODE_ENV} {other:?}: expected `external` or `embedded`"
            )),
        };
    }

    if database_url.is_some() {
        Ok(PgMode::External)
    } else if embedded_available {
        Ok(PgMode::Embedded)
    } else {
        Err(anyhow!(DATABASE_URL_REQUIRED))
    }
}

/// Resolves the data root directory for the embedded PostgreSQL cluster.
///
/// Precedence: `TGAB_DATA_DIR`, then `%LOCALAPPDATA%\tgab`, then
/// `$XDG_DATA_HOME/tgab`, then `$HOME/.local/share/tgab`. The cluster itself
/// lives in `<data_root>/pgdata` (see [`crate::embedded_pg::ensure_running`]).
///
/// # Errors
///
/// Returns an error when none of the environment variables is set.
pub fn embedded_data_root(env: &dyn Fn(&str) -> Option<String>) -> Result<PathBuf> {
    if let Some(dir) = non_empty(env, DATA_DIR_ENV) {
        return Ok(PathBuf::from(dir));
    }
    if let Some(local) = non_empty(env, "LOCALAPPDATA") {
        return Ok(PathBuf::from(local).join("tgab"));
    }
    if let Some(xdg) = non_empty(env, "XDG_DATA_HOME") {
        return Ok(PathBuf::from(xdg).join("tgab"));
    }
    if let Some(home) = non_empty(env, "HOME") {
        return Ok(PathBuf::from(home)
            .join(".local")
            .join("share")
            .join("tgab"));
    }
    bail!(
        "cannot locate the embedded PostgreSQL data directory (set {DATA_DIR_ENV} or LOCALAPPDATA)"
    )
}
