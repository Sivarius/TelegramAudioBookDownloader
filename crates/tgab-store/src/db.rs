//! PostgreSQL connection management with schema isolation.
//!
//! [`Db::connect`] validates the schema name, runs the embedded migrations inside that schema
//! under a per-schema advisory lock, and returns a pool whose every connection has
//! `search_path` pinned to the schema.

use std::str::FromStr;
use std::sync::OnceLock;

use anyhow::{Context as _, Result, bail};
use regex::Regex;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{Connection as _, PgConnection};

/// Embedded `migrations/` directory (compiled into the binary, runtime queries only).
static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// Schema identifiers are interpolated into `SET search_path` and into the advisory-lock key, so
/// they are restricted to plain unquoted PostgreSQL identifiers (max 63 bytes).
pub const SCHEMA_PATTERN: &str = r"^[a-z_][a-z0-9_]{0,62}$";

/// Default pool size; enough for the web app and the background worker sharing one `Db`.
const MAX_CONNECTIONS: u32 = 10;

fn schema_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(SCHEMA_PATTERN).expect("schema regex is valid"))
}

/// Returns `true` when `schema` matches [`SCHEMA_PATTERN`].
pub fn is_valid_schema(schema: &str) -> bool {
    schema_regex().is_match(schema)
}

/// A PostgreSQL pool whose connections all use `search_path = <schema>`.
#[derive(Clone, Debug)]
pub struct Db {
    pool: PgPool,
    schema: String,
}

impl Db {
    /// Connects to `database_url`, applies embedded migrations to `schema`, and returns a pool
    /// bound to that schema.
    ///
    /// The schema must already exist (bootstrap SQL / the test harness create it). Migrations
    /// are serialized across processes with `pg_advisory_lock(hashtext('tgab:' || schema))`.
    pub async fn connect(database_url: &str, schema: &str) -> Result<Self> {
        if !is_valid_schema(schema) {
            bail!("invalid schema name {schema:?}: must match {SCHEMA_PATTERN}");
        }

        let options = PgConnectOptions::from_str(database_url)
            .with_context(|| "invalid PostgreSQL connection URL")?;

        // Migrations run on a dedicated connection: the session-level advisory lock and the
        // migration transaction must execute on the same backend.
        let mut conn = PgConnection::connect_with(&options)
            .await
            .with_context(|| "failed to connect to PostgreSQL")?;

        let result = async {
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)")
                    .bind(schema)
                    .fetch_one(&mut conn)
                    .await?;
            if !exists {
                bail!("schema {schema:?} does not exist; create it before connecting");
            }

            sqlx::query(&format!("SET search_path TO \"{schema}\""))
                .execute(&mut conn)
                .await?;

            sqlx::query("SELECT pg_advisory_lock(hashtext('tgab:' || $1))")
                .bind(schema)
                .execute(&mut conn)
                .await?;

            let migrate_result = MIGRATOR.run(&mut conn).await;
            let unlock_result = sqlx::query("SELECT pg_advisory_unlock(hashtext('tgab:' || $1))")
                .bind(schema)
                .execute(&mut conn)
                .await;

            migrate_result?;
            unlock_result?;
            Ok::<(), anyhow::Error>(())
        }
        .await;

        let _ = conn.close().await;
        result.with_context(|| format!("failed to run migrations in schema {schema:?}"))?;

        // `after_connect` runs for every pooled connection (and after reconnects), so the
        // search_path survives pool recycling without rewriting the URL startup options.
        let hook_schema = schema.to_owned();
        let pool = PgPoolOptions::new()
            .max_connections(MAX_CONNECTIONS)
            .after_connect(move |conn, _meta| {
                let sql = format!("SET search_path TO \"{hook_schema}\"");
                Box::pin(async move {
                    sqlx::query(&sql).execute(&mut *conn).await?;
                    Ok(())
                })
            })
            .connect_with(options)
            .await
            .with_context(|| format!("failed to open a connection pool for schema {schema:?}"))?;

        Ok(Self {
            pool,
            schema: schema.to_owned(),
        })
    }

    /// The underlying pool (use it for `sqlx::query` / `query_as` calls).
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// The schema all connections of this handle are bound to via `search_path`.
    pub fn schema(&self) -> &str {
        &self.schema
    }
}
