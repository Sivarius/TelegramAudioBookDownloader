//! Read a legacy 1.x SQLite database into typed rows.
//!
//! The database is opened strictly read-only. Columns are read by name (not by
//! positional index), so unknown extra columns are ignored while a missing or
//! wrongly typed column produces an error naming the table, row and column.

use std::collections::HashSet;
use std::path::Path;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, NaiveDateTime, Utc};
use rusqlite::{Connection, OpenFlags, Row};
use sqlx::{Postgres, Transaction};
use tgab_store::Db;

/// Row of the legacy `downloads` table.
#[derive(Debug, Clone, PartialEq)]
pub struct DownloadRow {
    pub channel_id: i64,
    pub message_id: i64,
    pub file_path: Option<String>,
    pub downloaded_at: String,
}

/// Row of the legacy `app_settings` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppSettingRow {
    pub key: String,
    pub value: String,
    pub updated_at: String,
}

/// Row of the legacy `channel_state` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelStateRow {
    pub channel_id: i64,
    pub channel_ref: Option<String>,
    pub channel_title: Option<String>,
    pub download_folder: Option<String>,
    pub last_message_id: i64,
    pub last_file_path: Option<String>,
    pub updated_at: String,
}

/// Row of the legacy `remote_uploads` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteUploadRow {
    pub channel_id: i64,
    pub message_id: i64,
    pub transport: String,
    pub remote_path: Option<String>,
    pub uploaded_at: String,
}

/// Row of the legacy `local_file_meta` table.
#[derive(Debug, Clone, PartialEq)]
pub struct LocalFileMetaRow {
    pub channel_id: i64,
    pub message_id: i64,
    pub file_path: String,
    pub file_size: i64,
    pub file_mtime: f64,
    pub file_sha256: String,
    pub updated_at: String,
}

/// Row of the legacy `channel_preferences` table.
///
/// Booleans stay as the raw SQLite 0/1 integers; conversion happens on import.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelPreferencesRow {
    pub channel_ref: String,
    pub channel_id: Option<i64>,
    pub channel_title: Option<String>,
    pub check_new: i64,
    pub auto_download: i64,
    pub auto_sftp: i64,
    pub auto_ftps: i64,
    pub cleanup_local: i64,
    pub last_checked_at: Option<String>,
    pub has_new_audio: i64,
    pub latest_audio_id: i64,
    pub last_error: Option<String>,
    pub updated_at: String,
}

/// Row of the legacy `remote_listing_cache` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteListingCacheRow {
    pub channel_ref: String,
    pub transport: String,
    pub file_name: String,
    pub remote_path: String,
    pub item_type: Option<String>,
    pub item_size: Option<String>,
    pub updated_at: String,
}

/// Every row of every legacy table, in the raw SQLite representation.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct LegacyData {
    pub downloads: Vec<DownloadRow>,
    pub app_settings: Vec<AppSettingRow>,
    pub channel_state: Vec<ChannelStateRow>,
    pub remote_uploads: Vec<RemoteUploadRow>,
    pub local_file_meta: Vec<LocalFileMetaRow>,
    pub channel_preferences: Vec<ChannelPreferencesRow>,
    pub remote_listing_cache: Vec<RemoteListingCacheRow>,
}

/// Open the legacy SQLite database at `path` read-only and read all 7 tables.
pub fn read_legacy(path: impl AsRef<Path>) -> Result<LegacyData> {
    let path = path.as_ref();
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .with_context(|| format!("failed to open legacy database {}", path.display()))?;
    read_legacy_connection(&conn)
}

fn read_legacy_connection(conn: &Connection) -> Result<LegacyData> {
    Ok(LegacyData {
        downloads: read_table(conn, "downloads", |row| {
            Ok(DownloadRow {
                channel_id: row.get("channel_id")?,
                message_id: row.get("message_id")?,
                file_path: row.get("file_path")?,
                downloaded_at: row.get("downloaded_at")?,
            })
        })?,
        app_settings: read_table(conn, "app_settings", |row| {
            Ok(AppSettingRow {
                key: row.get("key")?,
                value: row.get("value")?,
                updated_at: row.get("updated_at")?,
            })
        })?,
        channel_state: read_table(conn, "channel_state", |row| {
            Ok(ChannelStateRow {
                channel_id: row.get("channel_id")?,
                channel_ref: row.get("channel_ref")?,
                channel_title: row.get("channel_title")?,
                download_folder: row.get("download_folder")?,
                last_message_id: row.get("last_message_id")?,
                last_file_path: row.get("last_file_path")?,
                updated_at: row.get("updated_at")?,
            })
        })?,
        remote_uploads: read_optional_table(conn, "remote_uploads", |row| {
            Ok(RemoteUploadRow {
                channel_id: row.get("channel_id")?,
                message_id: row.get("message_id")?,
                transport: row.get("transport")?,
                remote_path: row.get("remote_path")?,
                uploaded_at: row.get("uploaded_at")?,
            })
        })?,
        local_file_meta: read_optional_table(conn, "local_file_meta", |row| {
            Ok(LocalFileMetaRow {
                channel_id: row.get("channel_id")?,
                message_id: row.get("message_id")?,
                file_path: row.get("file_path")?,
                file_size: row.get("file_size")?,
                file_mtime: row.get("file_mtime")?,
                file_sha256: row.get("file_sha256")?,
                updated_at: row.get("updated_at")?,
            })
        })?,
        channel_preferences: read_optional_table(conn, "channel_preferences", |row| {
            Ok(ChannelPreferencesRow {
                channel_ref: row.get("channel_ref")?,
                channel_id: row.get("channel_id")?,
                channel_title: row.get("channel_title")?,
                check_new: row.get("check_new")?,
                auto_download: row.get("auto_download")?,
                auto_sftp: row.get("auto_sftp")?,
                auto_ftps: row.get("auto_ftps")?,
                cleanup_local: row.get("cleanup_local")?,
                last_checked_at: row.get("last_checked_at")?,
                has_new_audio: row.get("has_new_audio")?,
                latest_audio_id: row.get("latest_audio_id")?,
                last_error: row.get("last_error")?,
                updated_at: row.get("updated_at")?,
            })
        })?,
        remote_listing_cache: read_optional_table(conn, "remote_listing_cache", |row| {
            Ok(RemoteListingCacheRow {
                channel_ref: row.get("channel_ref")?,
                transport: row.get("transport")?,
                file_name: row.get("file_name")?,
                remote_path: row.get("remote_path")?,
                item_type: row.get("item_type")?,
                item_size: row.get("item_size")?,
                updated_at: row.get("updated_at")?,
            })
        })?,
    })
}

/// Row counts for one table during [`import_legacy`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableReport {
    /// Rows newly inserted into the table.
    pub inserted: u64,
    /// Existing rows overwritten by an upsert (`0` for append-only tables).
    pub updated: u64,
    /// Legacy rows not written because the same key was already present or duplicated
    /// (`0` for upsert tables).
    pub skipped: u64,
}

/// Per-table outcome of [`import_legacy`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImportReport {
    pub app_settings: TableReport,
    pub downloads: TableReport,
    pub channel_state: TableReport,
    pub remote_uploads: TableReport,
    pub local_file_meta: TableReport,
    pub channel_preferences: TableReport,
    pub remote_listing_cache: TableReport,
}

impl ImportReport {
    /// Every table with its report, in canonical (schema) order.
    pub fn tables(&self) -> [(&'static str, TableReport); 7] {
        [
            ("app_settings", self.app_settings),
            ("downloads", self.downloads),
            ("channel_state", self.channel_state),
            ("remote_uploads", self.remote_uploads),
            ("local_file_meta", self.local_file_meta),
            ("channel_preferences", self.channel_preferences),
            ("remote_listing_cache", self.remote_listing_cache),
        ]
    }
}

/// Imports every legacy row into the PostgreSQL schema behind `db` inside one transaction.
///
/// Settings, channel state and channel preferences are upserted (`ON CONFLICT ... DO UPDATE`);
/// downloads, remote uploads, local file metadata and the remote listing cache are append-only
/// (`ON CONFLICT ... DO NOTHING`) because legacy has no update path for them. Timestamps are
/// parsed as `%Y-%m-%d %H:%M:%S` or RFC 3339 and stored as UTC; legacy 0/1 integers become
/// booleans.
///
/// After the inserts, each table's row count is compared with the number of distinct legacy
/// primary keys. A mismatch (or any row-conversion error) rolls the whole transaction back and
/// returns an error naming the table, expected and actual counts.
pub async fn import_legacy(db: &Db, data: LegacyData) -> Result<ImportReport> {
    let mut tx = db
        .pool()
        .begin()
        .await
        .context("failed to begin legacy import transaction")?;

    match import_legacy_in_tx(&mut tx, &data).await {
        Ok(report) => {
            tx.commit()
                .await
                .context("failed to commit legacy import transaction")?;
            Ok(report)
        }
        Err(err) => {
            let _ = tx.rollback().await;
            Err(err)
        }
    }
}

fn parse_timestamp(table: &str, row: usize, column: &str, raw: &str) -> Result<DateTime<Utc>> {
    let trimmed = raw.trim();
    if let Ok(parsed) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(parsed.with_timezone(&Utc));
    }
    if let Ok(naive) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S") {
        return Ok(naive.and_utc());
    }
    bail!(
        "invalid timestamp in table `{table}` row {row} column `{column}`: {raw:?} \
         (expected `%Y-%m-%d %H:%M:%S` or RFC 3339)"
    )
}

fn parse_optional_timestamp(
    table: &str,
    row: usize,
    column: &str,
    raw: Option<&str>,
) -> Result<Option<DateTime<Utc>>> {
    match raw {
        None => Ok(None),
        Some(value) => parse_timestamp(table, row, column, value).map(Some),
    }
}

fn parse_bool(table: &str, row: usize, column: &str, raw: i64) -> Result<bool> {
    match raw {
        0 => Ok(false),
        1 => Ok(true),
        other => bail!(
            "invalid boolean in table `{table}` row {row} column `{column}`: {other} \
             (expected 0 or 1)"
        ),
    }
}

/// Validates every legacy row's timestamps and booleans without touching PostgreSQL.
///
/// Uses the same parsers and error messages as [`import_legacy`], so a dry-run reports exactly
/// the row conversion errors a real import would hit.
pub fn validate_legacy(data: &LegacyData) -> Result<()> {
    {
        const TABLE: &str = "app_settings";
        for (idx, row) in data.app_settings.iter().enumerate() {
            parse_timestamp(TABLE, idx, "updated_at", &row.updated_at)?;
        }
    }
    {
        const TABLE: &str = "downloads";
        for (idx, row) in data.downloads.iter().enumerate() {
            parse_timestamp(TABLE, idx, "downloaded_at", &row.downloaded_at)?;
        }
    }
    {
        const TABLE: &str = "channel_state";
        for (idx, row) in data.channel_state.iter().enumerate() {
            parse_timestamp(TABLE, idx, "updated_at", &row.updated_at)?;
        }
    }
    {
        const TABLE: &str = "remote_uploads";
        for (idx, row) in data.remote_uploads.iter().enumerate() {
            parse_timestamp(TABLE, idx, "uploaded_at", &row.uploaded_at)?;
        }
    }
    {
        const TABLE: &str = "local_file_meta";
        for (idx, row) in data.local_file_meta.iter().enumerate() {
            parse_timestamp(TABLE, idx, "updated_at", &row.updated_at)?;
        }
    }
    {
        const TABLE: &str = "channel_preferences";
        for (idx, row) in data.channel_preferences.iter().enumerate() {
            parse_bool(TABLE, idx, "check_new", row.check_new)?;
            parse_bool(TABLE, idx, "auto_download", row.auto_download)?;
            parse_bool(TABLE, idx, "auto_sftp", row.auto_sftp)?;
            parse_bool(TABLE, idx, "auto_ftps", row.auto_ftps)?;
            parse_bool(TABLE, idx, "cleanup_local", row.cleanup_local)?;
            parse_bool(TABLE, idx, "has_new_audio", row.has_new_audio)?;
            parse_optional_timestamp(
                TABLE,
                idx,
                "last_checked_at",
                row.last_checked_at.as_deref(),
            )?;
            parse_timestamp(TABLE, idx, "updated_at", &row.updated_at)?;
        }
    }
    {
        const TABLE: &str = "remote_listing_cache";
        for (idx, row) in data.remote_listing_cache.iter().enumerate() {
            parse_timestamp(TABLE, idx, "updated_at", &row.updated_at)?;
        }
    }
    Ok(())
}

/// Distinct legacy primary-key counts per table (duplicates within the legacy data collapse).
pub fn unique_row_counts(data: &LegacyData) -> [(&'static str, u64); 7] {
    let app_settings = data
        .app_settings
        .iter()
        .map(|r| r.key.as_str())
        .collect::<HashSet<_>>()
        .len();
    let downloads = data
        .downloads
        .iter()
        .map(|r| (r.channel_id, r.message_id))
        .collect::<HashSet<_>>()
        .len();
    let channel_state = data
        .channel_state
        .iter()
        .map(|r| r.channel_id)
        .collect::<HashSet<_>>()
        .len();
    let remote_uploads = data
        .remote_uploads
        .iter()
        .map(|r| (r.channel_id, r.message_id, r.transport.as_str()))
        .collect::<HashSet<_>>()
        .len();
    let local_file_meta = data
        .local_file_meta
        .iter()
        .map(|r| (r.channel_id, r.message_id, r.file_path.as_str()))
        .collect::<HashSet<_>>()
        .len();
    let channel_preferences = data
        .channel_preferences
        .iter()
        .map(|r| r.channel_ref.as_str())
        .collect::<HashSet<_>>()
        .len();
    let remote_listing_cache = data
        .remote_listing_cache
        .iter()
        .map(|r| {
            (
                r.channel_ref.as_str(),
                r.transport.as_str(),
                r.file_name.as_str(),
            )
        })
        .collect::<HashSet<_>>()
        .len();

    [
        ("app_settings", app_settings as u64),
        ("downloads", downloads as u64),
        ("channel_state", channel_state as u64),
        ("remote_uploads", remote_uploads as u64),
        ("local_file_meta", local_file_meta as u64),
        ("channel_preferences", channel_preferences as u64),
        ("remote_listing_cache", remote_listing_cache as u64),
    ]
}

async fn import_legacy_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    data: &LegacyData,
) -> Result<ImportReport> {
    let expected = unique_row_counts(data);
    let mut report = ImportReport::default();

    // app_settings: upsert
    let table = "app_settings";
    for (idx, row) in data.app_settings.iter().enumerate() {
        let updated_at = parse_timestamp(table, idx, "updated_at", &row.updated_at)?;
        let inserted: bool = sqlx::query_scalar(
            "INSERT INTO app_settings (key, value, updated_at) VALUES ($1, $2, $3) \
             ON CONFLICT (key) DO UPDATE SET \
                 value = EXCLUDED.value, updated_at = EXCLUDED.updated_at \
             RETURNING (xmax = 0)",
        )
        .bind(&row.key)
        .bind(&row.value)
        .bind(updated_at)
        .fetch_one(&mut **tx)
        .await
        .with_context(|| format!("failed to import table `{table}` row {idx}"))?;
        if inserted {
            report.app_settings.inserted += 1;
        } else {
            report.app_settings.updated += 1;
        }
    }

    // downloads: append-only
    let table = "downloads";
    for (idx, row) in data.downloads.iter().enumerate() {
        let downloaded_at = parse_timestamp(table, idx, "downloaded_at", &row.downloaded_at)?;
        let written: Option<i32> = sqlx::query_scalar(
            "INSERT INTO downloads (channel_id, message_id, file_path, downloaded_at) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (channel_id, message_id) DO NOTHING \
             RETURNING 1",
        )
        .bind(row.channel_id)
        .bind(row.message_id)
        .bind(row.file_path.as_deref())
        .bind(downloaded_at)
        .fetch_optional(&mut **tx)
        .await
        .with_context(|| format!("failed to import table `{table}` row {idx}"))?;
        if written.is_some() {
            report.downloads.inserted += 1;
        } else {
            report.downloads.skipped += 1;
        }
    }

    // channel_state: upsert
    let table = "channel_state";
    for (idx, row) in data.channel_state.iter().enumerate() {
        let updated_at = parse_timestamp(table, idx, "updated_at", &row.updated_at)?;
        let inserted: bool = sqlx::query_scalar(
            "INSERT INTO channel_state \
                 (channel_id, channel_ref, channel_title, download_folder, \
                  last_message_id, last_file_path, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7) \
             ON CONFLICT (channel_id) DO UPDATE SET \
                 channel_ref = EXCLUDED.channel_ref, \
                 channel_title = EXCLUDED.channel_title, \
                 download_folder = EXCLUDED.download_folder, \
                 last_message_id = EXCLUDED.last_message_id, \
                 last_file_path = EXCLUDED.last_file_path, \
                 updated_at = EXCLUDED.updated_at \
             RETURNING (xmax = 0)",
        )
        .bind(row.channel_id)
        .bind(row.channel_ref.as_deref())
        .bind(row.channel_title.as_deref())
        .bind(row.download_folder.as_deref())
        .bind(row.last_message_id)
        .bind(row.last_file_path.as_deref())
        .bind(updated_at)
        .fetch_one(&mut **tx)
        .await
        .with_context(|| format!("failed to import table `{table}` row {idx}"))?;
        if inserted {
            report.channel_state.inserted += 1;
        } else {
            report.channel_state.updated += 1;
        }
    }

    // remote_uploads: append-only
    let table = "remote_uploads";
    for (idx, row) in data.remote_uploads.iter().enumerate() {
        let uploaded_at = parse_timestamp(table, idx, "uploaded_at", &row.uploaded_at)?;
        let written: Option<i32> = sqlx::query_scalar(
            "INSERT INTO remote_uploads \
                 (channel_id, message_id, transport, remote_path, uploaded_at) \
             VALUES ($1, $2, $3, $4, $5) \
             ON CONFLICT (channel_id, message_id, transport) DO NOTHING \
             RETURNING 1",
        )
        .bind(row.channel_id)
        .bind(row.message_id)
        .bind(&row.transport)
        .bind(row.remote_path.as_deref())
        .bind(uploaded_at)
        .fetch_optional(&mut **tx)
        .await
        .with_context(|| format!("failed to import table `{table}` row {idx}"))?;
        if written.is_some() {
            report.remote_uploads.inserted += 1;
        } else {
            report.remote_uploads.skipped += 1;
        }
    }

    // local_file_meta: append-only
    let table = "local_file_meta";
    for (idx, row) in data.local_file_meta.iter().enumerate() {
        let updated_at = parse_timestamp(table, idx, "updated_at", &row.updated_at)?;
        let written: Option<i32> = sqlx::query_scalar(
            "INSERT INTO local_file_meta \
                 (channel_id, message_id, file_path, file_size, file_mtime, \
                  file_sha256, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7) \
             ON CONFLICT (channel_id, message_id, file_path) DO NOTHING \
             RETURNING 1",
        )
        .bind(row.channel_id)
        .bind(row.message_id)
        .bind(&row.file_path)
        .bind(row.file_size)
        .bind(row.file_mtime)
        .bind(&row.file_sha256)
        .bind(updated_at)
        .fetch_optional(&mut **tx)
        .await
        .with_context(|| format!("failed to import table `{table}` row {idx}"))?;
        if written.is_some() {
            report.local_file_meta.inserted += 1;
        } else {
            report.local_file_meta.skipped += 1;
        }
    }

    // channel_preferences: upsert
    let table = "channel_preferences";
    for (idx, row) in data.channel_preferences.iter().enumerate() {
        let check_new = parse_bool(table, idx, "check_new", row.check_new)?;
        let auto_download = parse_bool(table, idx, "auto_download", row.auto_download)?;
        let auto_sftp = parse_bool(table, idx, "auto_sftp", row.auto_sftp)?;
        let auto_ftps = parse_bool(table, idx, "auto_ftps", row.auto_ftps)?;
        let cleanup_local = parse_bool(table, idx, "cleanup_local", row.cleanup_local)?;
        let has_new_audio = parse_bool(table, idx, "has_new_audio", row.has_new_audio)?;
        let last_checked_at = parse_optional_timestamp(
            table,
            idx,
            "last_checked_at",
            row.last_checked_at.as_deref(),
        )?;
        let updated_at = parse_timestamp(table, idx, "updated_at", &row.updated_at)?;
        let inserted: bool = sqlx::query_scalar(
            "INSERT INTO channel_preferences \
                 (channel_ref, channel_id, channel_title, check_new, auto_download, \
                  auto_sftp, auto_ftps, cleanup_local, last_checked_at, has_new_audio, \
                  latest_audio_id, last_error, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
             ON CONFLICT (channel_ref) DO UPDATE SET \
                 channel_id = EXCLUDED.channel_id, \
                 channel_title = EXCLUDED.channel_title, \
                 check_new = EXCLUDED.check_new, \
                 auto_download = EXCLUDED.auto_download, \
                 auto_sftp = EXCLUDED.auto_sftp, \
                 auto_ftps = EXCLUDED.auto_ftps, \
                 cleanup_local = EXCLUDED.cleanup_local, \
                 last_checked_at = EXCLUDED.last_checked_at, \
                 has_new_audio = EXCLUDED.has_new_audio, \
                 latest_audio_id = EXCLUDED.latest_audio_id, \
                 last_error = EXCLUDED.last_error, \
                 updated_at = EXCLUDED.updated_at \
             RETURNING (xmax = 0)",
        )
        .bind(&row.channel_ref)
        .bind(row.channel_id)
        .bind(row.channel_title.as_deref())
        .bind(check_new)
        .bind(auto_download)
        .bind(auto_sftp)
        .bind(auto_ftps)
        .bind(cleanup_local)
        .bind(last_checked_at)
        .bind(has_new_audio)
        .bind(row.latest_audio_id)
        .bind(row.last_error.as_deref())
        .bind(updated_at)
        .fetch_one(&mut **tx)
        .await
        .with_context(|| format!("failed to import table `{table}` row {idx}"))?;
        if inserted {
            report.channel_preferences.inserted += 1;
        } else {
            report.channel_preferences.updated += 1;
        }
    }

    // remote_listing_cache: append-only
    let table = "remote_listing_cache";
    for (idx, row) in data.remote_listing_cache.iter().enumerate() {
        let updated_at = parse_timestamp(table, idx, "updated_at", &row.updated_at)?;
        let written: Option<i32> = sqlx::query_scalar(
            "INSERT INTO remote_listing_cache \
                 (channel_ref, transport, file_name, remote_path, item_type, item_size, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7) \
             ON CONFLICT (channel_ref, transport, file_name) DO NOTHING \
             RETURNING 1",
        )
        .bind(&row.channel_ref)
        .bind(&row.transport)
        .bind(&row.file_name)
        .bind(&row.remote_path)
        .bind(row.item_type.as_deref())
        .bind(row.item_size.as_deref())
        .bind(updated_at)
        .fetch_optional(&mut **tx)
        .await
        .with_context(|| format!("failed to import table `{table}` row {idx}"))?;
        if written.is_some() {
            report.remote_listing_cache.inserted += 1;
        } else {
            report.remote_listing_cache.skipped += 1;
        }
    }

    verify_row_counts(tx, &expected).await?;
    Ok(report)
}

async fn verify_row_counts(
    tx: &mut Transaction<'_, Postgres>,
    expected: &[(&'static str, u64)],
) -> Result<()> {
    for (table, expected_count) in expected {
        let actual: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(&mut **tx)
            .await
            .with_context(|| format!("failed to count rows in table `{table}` after import"))?;
        let actual = actual as u64;
        if actual != *expected_count {
            bail!(
                "row count mismatch after import for table `{table}`: \
                 expected {expected_count}, actual {actual}; transaction rolled back"
            );
        }
    }
    Ok(())
}

/// Reads a table introduced late in 1.x. Databases created by older 1.x builds do not
/// have it; an absent table is treated as empty rather than an error.
fn read_optional_table<T>(
    conn: &Connection,
    table: &str,
    map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [table],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok(Vec::new());
    }
    read_table(conn, table, map)
}

fn read_table<T>(
    conn: &Connection,
    table: &str,
    mut map: impl FnMut(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    let mut stmt = conn
        .prepare(&format!("SELECT * FROM {table}"))
        .with_context(|| format!("failed to read legacy table `{table}`"))?;
    let mut rows = stmt
        .query([])
        .with_context(|| format!("failed to read legacy table `{table}`"))?;
    let mut out = Vec::new();
    let mut index = 0usize;
    while let Some(row) = rows
        .next()
        .with_context(|| format!("failed to read row {index} of legacy table `{table}`"))?
    {
        let item = map(row)
            .with_context(|| format!("invalid data in legacy table `{table}` at row {index}"))?;
        out.push(item);
        index += 1;
    }
    Ok(out)
}
