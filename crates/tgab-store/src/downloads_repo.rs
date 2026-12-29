//! Repository for the `downloads` table (one row per downloaded Telegram message).
//!
//! Legacy methods touching `downloads` in `legacy-python/src/core/db.py` and where they live now:
//!
//! - `mark_downloaded(channel_id, message_id, file_path)` → [`DownloadsRepo::mark_downloaded`]
//!   (called from `core/downloader_transfer.py`)
//! - `already_downloaded(channel_id, message_id)` → [`DownloadsRepo::is_downloaded`]
//!   (called from `core/downloader_transfer.py`, `web/ops/telegram_ops.py`)
//! - `get_downloaded_file_path(channel_id, message_id)` →
//!   [`DownloadsRepo::get_downloaded_file_path`] (called from `core/downloader_transfer.py`)
//! - `unmark_downloaded(channel_id, message_id)` → [`DownloadsRepo::unmark_downloaded`]
//!   (called from `core/downloader_transfer.py`)
//! - `list_downloads_by_channel(channel_id)` → [`DownloadsRepo::list_for_channel`]
//!   (called from `web/ops/ftps_ops.py`)
//! - `get_download_record_by_file_path(file_path)` → [`DownloadsRepo::find_by_file_path`]
//!   (called from `core/downloader_upload.py`)
//! - `get_message_id_by_file_path(...)` — defined in `db.py` but never called in `src/`; not ported.
//! - `get_last_downloaded_message_id(...)` — reads `channel_state` first, so it belongs to the
//!   channel-state repository (T2.6), not here.
//! - No legacy delete-all exists: `delete_channel_data` removes rows per channel (channel
//!   management) and `unmark_downloaded` removes one row, so this repository has no `clear()`.

use anyhow::Result;
use sqlx::PgPool;

use crate::db::Db;
use crate::models::DownloadRow;

/// CRUD over `downloads`, keyed by `(channel_id, message_id)`.
pub struct DownloadsRepo<'a> {
    pool: &'a PgPool,
}

impl<'a> DownloadsRepo<'a> {
    /// Binds the repository to a [`Db`] (its pool has `search_path` pinned to the app schema).
    pub fn new(db: &'a Db) -> Self {
        Self { pool: db.pool() }
    }

    /// Inserts or updates the download record for `(channel_id, message_id)`.
    ///
    /// Mirrors legacy `mark_downloaded`: `ON CONFLICT(channel_id, message_id)` refreshes
    /// `file_path` and `downloaded_at = now()` without creating a duplicate row.
    pub async fn mark_downloaded(
        &self,
        channel_id: i64,
        message_id: i64,
        file_path: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO downloads (channel_id, message_id, file_path, downloaded_at) \
             VALUES ($1, $2, $3, now()) \
             ON CONFLICT (channel_id, message_id) DO UPDATE SET \
                 file_path = excluded.file_path, \
                 downloaded_at = now()",
        )
        .bind(channel_id)
        .bind(message_id)
        .bind(file_path)
        .execute(self.pool)
        .await?;
        Ok(())
    }

    /// `true` when `(channel_id, message_id)` has a `downloads` row (legacy `already_downloaded`).
    pub async fn is_downloaded(&self, channel_id: i64, message_id: i64) -> Result<bool> {
        let exists = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM downloads WHERE channel_id = $1 AND message_id = $2 \
             )",
        )
        .bind(channel_id)
        .bind(message_id)
        .fetch_one(self.pool)
        .await?;
        Ok(exists)
    }

    /// Stored `file_path` for `(channel_id, message_id)`, trimmed; empty string when the row is
    /// missing or the path is NULL (legacy `get_downloaded_file_path` contract).
    pub async fn get_downloaded_file_path(
        &self,
        channel_id: i64,
        message_id: i64,
    ) -> Result<String> {
        let file_path: Option<String> = sqlx::query_scalar(
            "SELECT file_path FROM downloads WHERE channel_id = $1 AND message_id = $2",
        )
        .bind(channel_id)
        .bind(message_id)
        .fetch_optional(self.pool)
        .await?
        .flatten();
        Ok(file_path.unwrap_or_default().trim().to_owned())
    }

    /// Removes the download record for `(channel_id, message_id)` (no-op when missing).
    pub async fn unmark_downloaded(&self, channel_id: i64, message_id: i64) -> Result<()> {
        sqlx::query("DELETE FROM downloads WHERE channel_id = $1 AND message_id = $2")
            .bind(channel_id)
            .bind(message_id)
            .execute(self.pool)
            .await?;
        Ok(())
    }

    /// All download records for `channel_id`, ordered by `message_id` ASC
    /// (legacy `list_downloads_by_channel`).
    pub async fn list_for_channel(&self, channel_id: i64) -> Result<Vec<DownloadRow>> {
        let rows = sqlx::query_as::<_, DownloadRow>(
            "SELECT channel_id, message_id, file_path, downloaded_at \
             FROM downloads \
             WHERE channel_id = $1 \
             ORDER BY message_id ASC",
        )
        .bind(channel_id)
        .fetch_all(self.pool)
        .await?;
        Ok(rows)
    }

    /// Newest downloaded message id for `channel_id`, or `0` when the channel
    /// has no download records (legacy `get_last_downloaded_message_id`
    /// fallback query `SELECT COALESCE(MAX(message_id), 0) FROM downloads`).
    pub async fn max_message_id_for_channel(&self, channel_id: i64) -> Result<i64> {
        let max_id: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(message_id), 0)::bigint \
             FROM downloads WHERE channel_id = $1",
        )
        .bind(channel_id)
        .fetch_one(self.pool)
        .await?;
        Ok(max_id)
    }

    /// First download record whose `file_path` equals the trimmed lookup key
    /// (legacy `get_download_record_by_file_path`; blank input returns `None`).
    pub async fn find_by_file_path(&self, file_path: &str) -> Result<Option<DownloadRow>> {
        let normalized = file_path.trim();
        if normalized.is_empty() {
            return Ok(None);
        }
        let row = sqlx::query_as::<_, DownloadRow>(
            "SELECT channel_id, message_id, file_path, downloaded_at \
             FROM downloads \
             WHERE file_path = $1 \
             LIMIT 1",
        )
        .bind(normalized)
        .fetch_optional(self.pool)
        .await?;
        Ok(row)
    }
}
