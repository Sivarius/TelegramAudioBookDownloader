//! Repository for the `local_file_meta` table (size/mtime/sha256 of downloaded local files).
//!
//! Mirrors the legacy Python helpers in `legacy-python/src/core/db.py`:
//!
//! - `upsert_local_file_meta(channel_id, message_id, file_path, file_size, file_mtime, file_sha256)`
//!   → [`LocalMetaRepo::upsert`] (called from `core/downloader_upload.py`, `web/ops/ftps_ops.py`)
//! - `get_local_file_meta_by_path(channel_id, file_path)` → [`LocalMetaRepo::find_by_path`]
//!   (called from `core/downloader_upload.py`, `web/ops/ftps_ops.py`)
//! - `delete_local_file_meta(channel_id, file_path)` — not part of T2.9; added with the cleanup
//!   task if still needed.

use anyhow::Result;
use sqlx::PgPool;

use crate::db::Db;
use crate::models::LocalFileMetaRow;

/// CRUD over `local_file_meta`, keyed by `(channel_id, message_id, file_path)`.
#[derive(Clone, Debug)]
pub struct LocalMetaRepo {
    pool: PgPool,
}

impl LocalMetaRepo {
    /// Binds the repository to a [`Db`] (its pool has `search_path` pinned to the app schema).
    pub fn new(db: &Db) -> Self {
        Self {
            pool: db.pool().clone(),
        }
    }

    /// Inserts or updates the metadata row for `(channel_id, message_id, file_path)`.
    ///
    /// Mirrors legacy `upsert_local_file_meta`: `file_path` and `sha256` are trimmed, and
    /// `ON CONFLICT(channel_id, message_id, file_path)` refreshes `file_size`, `file_mtime`,
    /// `file_sha256` and `updated_at = now()` without creating a duplicate row. The same message
    /// may own several rows as long as their `file_path` differs.
    pub async fn upsert(
        &self,
        channel_id: i64,
        message_id: i64,
        path: &str,
        size: i64,
        mtime_secs: f64,
        sha256: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO local_file_meta \
                 (channel_id, message_id, file_path, file_size, file_mtime, file_sha256, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, now()) \
             ON CONFLICT (channel_id, message_id, file_path) DO UPDATE SET \
                 file_size = excluded.file_size, \
                 file_mtime = excluded.file_mtime, \
                 file_sha256 = excluded.file_sha256, \
                 updated_at = now()",
        )
        .bind(channel_id)
        .bind(message_id)
        .bind(path.trim())
        .bind(size)
        .bind(mtime_secs)
        .bind(sha256.trim())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Metadata row for `channel_id` + `file_path` (trimmed lookup key); `None` when missing or
    /// when the lookup key is blank (legacy `get_local_file_meta_by_path`).
    pub async fn find_by_path(
        &self,
        channel_id: i64,
        file_path: &str,
    ) -> Result<Option<LocalFileMetaRow>> {
        let normalized = file_path.trim();
        if normalized.is_empty() {
            return Ok(None);
        }
        let row = sqlx::query_as::<_, LocalFileMetaRow>(
            "SELECT channel_id, message_id, file_path, file_size, file_mtime, file_sha256, \
                    updated_at \
             FROM local_file_meta \
             WHERE channel_id = $1 AND file_path = $2 \
             ORDER BY message_id ASC \
             LIMIT 1",
        )
        .bind(channel_id)
        .bind(normalized)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    /// All metadata rows for `channel_id`, ordered by `message_id` ASC then `file_path` ASC.
    pub async fn list(&self, channel_id: i64) -> Result<Vec<LocalFileMetaRow>> {
        let rows = sqlx::query_as::<_, LocalFileMetaRow>(
            "SELECT channel_id, message_id, file_path, file_size, file_mtime, file_sha256, \
                    updated_at \
             FROM local_file_meta \
             WHERE channel_id = $1 \
             ORDER BY message_id ASC, file_path ASC",
        )
        .bind(channel_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }
}
