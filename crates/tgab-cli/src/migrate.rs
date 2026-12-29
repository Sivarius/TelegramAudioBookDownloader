//! Read a legacy 1.x SQLite database into typed rows.
//!
//! The database is opened strictly read-only. Columns are read by name (not by
//! positional index), so unknown extra columns are ignored while a missing or
//! wrongly typed column produces an error naming the table, row and column.

use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{Connection, OpenFlags, Row};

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
        remote_uploads: read_table(conn, "remote_uploads", |row| {
            Ok(RemoteUploadRow {
                channel_id: row.get("channel_id")?,
                message_id: row.get("message_id")?,
                transport: row.get("transport")?,
                remote_path: row.get("remote_path")?,
                uploaded_at: row.get("uploaded_at")?,
            })
        })?,
        local_file_meta: read_table(conn, "local_file_meta", |row| {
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
        channel_preferences: read_table(conn, "channel_preferences", |row| {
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
        remote_listing_cache: read_table(conn, "remote_listing_cache", |row| {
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
