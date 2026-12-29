//! `tgab migrate-sqlite`: import a legacy 1.x SQLite database into PostgreSQL.

use std::path::PathBuf;

use anyhow::{Context as _, Result, bail};
use clap::Args;
use sqlx::{Connection as _, PgConnection};
use tgab_store::{Db, is_valid_schema};

use crate::migrate::{
    ImportReport, LegacyData, import_legacy, read_legacy, unique_row_counts, validate_legacy,
};

/// Arguments of `tgab migrate-sqlite`.
#[derive(Debug, Clone, PartialEq, Eq, Args)]
pub struct MigrateSqliteArgs {
    /// Path to the legacy SQLite database (for example `bot_data.sqlite3`)
    #[arg(long = "from", value_name = "FILE")]
    pub from: PathBuf,
    /// PostgreSQL connection URL
    #[arg(long, value_name = "URL")]
    pub database_url: String,
    /// Target PostgreSQL schema
    #[arg(long, default_value = "tgab")]
    pub schema: String,
    /// Validate the legacy database and print the report without writing anything
    #[arg(long)]
    pub dry_run: bool,
}

/// Runs the command and returns the report lines to print.
///
/// A dry-run reads the legacy database, validates every timestamp and boolean, and returns
/// `table <would-import>/<legacy-rows>` lines without connecting to PostgreSQL or opening a
/// write transaction. A real run creates the schema when missing, applies migrations via
/// [`Db::connect`], imports inside one transaction, and returns
/// `table <inserted>/<legacy-rows>` lines.
pub async fn execute(args: &MigrateSqliteArgs) -> Result<Vec<String>> {
    if !is_valid_schema(&args.schema) {
        bail!("invalid schema name {:?}", args.schema);
    }

    let data = read_legacy(&args.from)?;
    validate_legacy(&data)?;

    if args.dry_run {
        return Ok(dry_run_lines(&data));
    }

    ensure_schema(&args.database_url, &args.schema).await?;
    let db = Db::connect(&args.database_url, &args.schema).await?;
    let report = import_legacy(&db, data.clone()).await?;
    Ok(report_lines(&report, &data))
}

/// Creates `schema` when it does not exist yet; an existing schema needs no privileges.
async fn ensure_schema(database_url: &str, schema: &str) -> Result<()> {
    let mut conn = PgConnection::connect(database_url)
        .await
        .context("failed to connect to PostgreSQL")?;
    let result = async {
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)")
                .bind(schema)
                .fetch_one(&mut conn)
                .await?;
        if !exists {
            sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\""))
                .execute(&mut conn)
                .await
                .with_context(|| format!("failed to create schema {schema:?}"))?;
        }
        Ok::<(), anyhow::Error>(())
    }
    .await;
    let _ = conn.close().await;
    result
}

/// Total legacy rows per table, in canonical (schema) order.
fn row_totals(data: &LegacyData) -> [(&'static str, u64); 7] {
    [
        ("app_settings", data.app_settings.len() as u64),
        ("downloads", data.downloads.len() as u64),
        ("channel_state", data.channel_state.len() as u64),
        ("remote_uploads", data.remote_uploads.len() as u64),
        ("local_file_meta", data.local_file_meta.len() as u64),
        ("channel_preferences", data.channel_preferences.len() as u64),
        (
            "remote_listing_cache",
            data.remote_listing_cache.len() as u64,
        ),
    ]
}

fn dry_run_lines(data: &LegacyData) -> Vec<String> {
    let totals = row_totals(data);
    unique_row_counts(data)
        .into_iter()
        .zip(totals)
        .map(|((table, would_import), (_, total))| format!("{table} {would_import}/{total}"))
        .collect()
}

fn report_lines(report: &ImportReport, data: &LegacyData) -> Vec<String> {
    let totals = row_totals(data);
    report
        .tables()
        .into_iter()
        .zip(totals)
        .map(|((table, row), (_, total))| {
            let mut line = format!("{table} {}/{total}", row.inserted);
            let mut details = Vec::new();
            if row.updated > 0 {
                details.push(format!("updated {}", row.updated));
            }
            if row.skipped > 0 {
                details.push(format!("skipped {}", row.skipped));
            }
            if !details.is_empty() {
                line.push_str(&format!(" ({})", details.join(", ")));
            }
            line
        })
        .collect()
}
