//! Startup wiring shared by `tgab` subcommands: settings loading (environment
//! over PostgreSQL `app_settings`) and proxy-aware Telegram constructors.
//!
//! Every Telegram client tgab builds goes through this module so
//! `Settings.proxy` is never dropped on the floor: `PROXY_TYPE=http` and
//! `PROXY_TYPE=mtproxy` fail startup with the [`TransportError`] message
//! instead of silently connecting directly (support matrix:
//! `docs/spikes/grammers-proxy.md`).

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result};
use tgab_config::{ProxyConfig, Settings, load_settings};
use tgab_store::Db;
use tgab_store::settings_repo::SettingsRepo;
use tgab_telegram::credentials::try_resolve;
use tgab_telegram::grammers_client::{GrammersGateway, GrammersQrRpc};
use tgab_telegram::login::QrRpc;
use tgab_telegram::transport::{TransportError, proxy_url};

/// Default PostgreSQL schema when `DB_SCHEMA` is unset.
pub const DEFAULT_DB_SCHEMA: &str = "tgab";

/// Constructor that opens a QR RPC client for a resolved session and proxy.
///
/// Production code passes [`grammers_qr_connector`]; tests pass a recording
/// connector to assert exactly which proxy reaches the constructor.
pub type QrRpcConnector<'a> = dyn Fn(&Path, i32, &str, &ProxyConfig) -> Result<Box<dyn QrRpc>> + 'a;

/// PostgreSQL connection target resolved from the process environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseTarget {
    /// `DATABASE_URL`; `None` when unset or blank (settings are env-only then).
    pub url: Option<String>,
    /// `DB_SCHEMA`, defaulting to [`DEFAULT_DB_SCHEMA`].
    pub schema: String,
}

/// Resolve `DATABASE_URL` / `DB_SCHEMA` the same way `tgab doctor` does.
pub fn database_target(env: &dyn Fn(&str) -> Option<String>) -> DatabaseTarget {
    let trimmed = |key: &str| {
        env(key)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    DatabaseTarget {
        url: trimmed("DATABASE_URL"),
        schema: trimmed("DB_SCHEMA").unwrap_or_else(|| DEFAULT_DB_SCHEMA.to_string()),
    }
}

/// Load [`Settings`] from the environment and PostgreSQL `app_settings`.
///
/// With `DATABASE_URL` set, the `app_settings` table is read and merged under
/// the environment (environment wins per key, exactly like
/// [`tgab_config::load_settings`]). A configured database that cannot be read
/// is an error rather than a silent env-only fallback: the table may store
/// `PROXY_TYPE`, and ignoring it would connect directly behind the user's
/// back. Without `DATABASE_URL` only environment values and defaults apply.
pub async fn load_settings_from_env_and_db(
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Settings> {
    let target = database_target(env);
    let db_values = match &target.url {
        None => BTreeMap::new(),
        Some(url) => {
            let refusal = format!(
                "failed to read app_settings from PostgreSQL schema {:?}; refusing to fall back \
                 to environment-only settings because the database may configure a proxy \
                 (check DATABASE_URL/DB_SCHEMA, or unset DATABASE_URL to run env-only)",
                target.schema
            );
            let db = Db::connect(url, &target.schema)
                .await
                .with_context(|| refusal.clone())?;
            SettingsRepo::new(&db)
                .all()
                .await
                .with_context(|| refusal)?
        }
    };
    Ok(load_settings(env, &db_values)?)
}

/// Reject proxy types grammers cannot honour.
///
/// Called before credentials, the session file or any network work so a
/// configured HTTP or MTProxy proxy fails startup with the
/// [`TransportError`] message instead of connecting directly.
pub fn ensure_proxy_supported(proxy: &ProxyConfig) -> Result<(), TransportError> {
    proxy_url(proxy)?;
    Ok(())
}

/// Resolve Telegram API credentials: `TGAB_API_ID` / `TGAB_API_HASH`
/// environment overrides first, then `settings.api_id` / `settings.api_hash`
/// (already resolved env-over-database), then the compiled-in application
/// credentials.
pub fn resolve_api_credentials(
    settings: &Settings,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<(i32, String)> {
    let non_empty = |key: &str| {
        env(key)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    let api_id = match non_empty("TGAB_API_ID") {
        Some(raw) => Some(
            raw.parse::<i32>()
                .with_context(|| format!("TGAB_API_ID must be an integer, got {raw:?}"))?,
        ),
        None => settings.api_id,
    };
    let api_hash = non_empty("TGAB_API_HASH").or_else(|| settings.api_hash.clone());
    try_resolve(api_id, api_hash.as_deref()).map_err(|err| anyhow::anyhow!("{err}"))
}

/// Open the QR RPC client for `settings`, honouring `settings.proxy`.
///
/// Unsupported proxy types fail here and never reach `connector`, so a
/// configured proxy can never degrade into a direct connection.
pub fn connect_qr_rpc(
    settings: &Settings,
    session: &Path,
    api_id: i32,
    api_hash: &str,
    connector: &QrRpcConnector<'_>,
) -> Result<Box<dyn QrRpc>> {
    ensure_proxy_supported(&settings.proxy)?;
    connector(session, api_id, api_hash, &settings.proxy)
}

/// Production connector backed by
/// [`GrammersQrRpc::connect_path_with_proxy`].
pub fn grammers_qr_connector(
    session: &Path,
    api_id: i32,
    api_hash: &str,
    proxy: &ProxyConfig,
) -> Result<Box<dyn QrRpc>> {
    let rpc = GrammersQrRpc::connect_path_with_proxy(session, api_id, api_hash, proxy)?;
    Ok(Box::new(rpc))
}

/// Full `qr-login` startup: load settings (env + database), reject unsupported
/// proxies, resolve credentials and open the QR RPC client.
pub async fn open_qr_rpc(
    env: &dyn Fn(&str) -> Option<String>,
    session: &Path,
    connector: &QrRpcConnector<'_>,
) -> Result<Box<dyn QrRpc>> {
    let settings = load_settings_from_env_and_db(env).await?;
    ensure_proxy_supported(&settings.proxy)?;
    let (api_id, api_hash) = resolve_api_credentials(&settings, env)?;
    connect_qr_rpc(&settings, session, api_id, &api_hash, connector)
}

/// Connect the app-level [`GrammersGateway`] for download/listing work using
/// `settings.proxy` and the configured session file.
///
/// Must be called from within a Tokio runtime. Unsupported proxy types fail
/// with the [`TransportError`] message before the session file is touched.
pub fn connect_gateway(settings: &Settings) -> Result<GrammersGateway> {
    ensure_proxy_supported(&settings.proxy)?;
    let (api_id, api_hash) = try_resolve(settings.api_id, settings.api_hash.as_deref())
        .map_err(|err| anyhow::anyhow!("{err}"))?;
    let gateway = GrammersGateway::connect_path_with_proxy(
        &settings.session_path,
        api_id,
        api_hash,
        &settings.proxy,
    )
    .with_context(|| {
        format!(
            "failed to open session file {}",
            settings.session_path.display()
        )
    })?;
    Ok(gateway)
}
