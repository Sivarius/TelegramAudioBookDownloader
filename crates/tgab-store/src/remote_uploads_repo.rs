//! Repository for the `remote_uploads` table.
//!
//! Mirrors the legacy Python remote-upload tracker (`mark_remote_uploaded` /
//! `is_remote_uploaded` in `legacy-python/src/core/db.py`) on top of PostgreSQL. The primary key
//! is `(channel_id, message_id, transport)`, so the same message can be tracked independently per
//! transport (`sftp`, `ftps`, ...). [`RemoteUploadsRepo::record`] upserts and refreshes
//! `uploaded_at`; [`RemoteUploadsRepo::exists`] and [`RemoteUploadsRepo::list`] read it back.

use anyhow::{Context as _, Result};
use sqlx::postgres::PgPool;

use crate::db::Db;
use crate::models::RemoteUploadRow;

/// Legacy fallback transport when the caller passes an empty/blank transport string.
const DEFAULT_TRANSPORT: &str = "REMOTE";

/// Access to `remote_uploads` inside the schema of a [`Db`].
#[derive(Clone, Debug)]
pub struct RemoteUploadsRepo {
    pool: PgPool,
}

impl RemoteUploadsRepo {
    /// Creates a repository bound to `db`'s schema via its connection pool.
    pub fn new(db: &Db) -> Self {
        Self {
            pool: db.pool().clone(),
        }
    }

    /// Records that `(channel_id, message_id)` was uploaded over `transport` to `remote_path`.
    ///
    /// Re-recording the same key updates `remote_path` and refreshes `uploaded_at` to `now()`.
    /// Like the legacy Python store, a blank `transport` falls back to `"REMOTE"`.
    pub async fn record(
        &self,
        channel_id: i64,
        message_id: i64,
        transport: &str,
        remote_path: &str,
    ) -> Result<()> {
        let transport = match transport.trim() {
            "" => DEFAULT_TRANSPORT,
            trimmed => trimmed,
        };
        sqlx::query(
            "INSERT INTO remote_uploads (channel_id, message_id, transport, remote_path, uploaded_at) \
             VALUES ($1, $2, $3, $4, now()) \
             ON CONFLICT (channel_id, message_id, transport) DO UPDATE SET \
                 remote_path = EXCLUDED.remote_path, \
                 uploaded_at = now()",
        )
        .bind(channel_id)
        .bind(message_id)
        .bind(transport)
        .bind(remote_path)
        .execute(&self.pool)
        .await
        .with_context(|| {
            format!(
                "failed to record upload for channel {channel_id} message {message_id} transport {transport:?}"
            )
        })?;
        Ok(())
    }

    /// Returns `true` when an upload row exists for `(channel_id, message_id)`.
    ///
    /// With `transport = Some(t)` only that transport is considered; with `None` any transport
    /// matches, mirroring legacy `is_remote_uploaded(channel_id, message_id)`.
    pub async fn exists(
        &self,
        channel_id: i64,
        message_id: i64,
        transport: Option<&str>,
    ) -> Result<bool> {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
                 SELECT 1 FROM remote_uploads \
                 WHERE channel_id = $1 AND message_id = $2 \
                   AND ($3::text IS NULL OR transport = $3) \
             )",
        )
        .bind(channel_id)
        .bind(message_id)
        .bind(transport.map(str::trim))
        .fetch_one(&self.pool)
        .await
        .with_context(|| {
            format!(
                "failed to check upload for channel {channel_id} message {message_id} transport {transport:?}"
            )
        })?;
        Ok(exists)
    }

    /// Returns every upload row for `channel_id`, ordered by `(message_id, transport)`.
    pub async fn list(&self, channel_id: i64) -> Result<Vec<RemoteUploadRow>> {
        let rows = sqlx::query_as::<_, RemoteUploadRow>(
            "SELECT channel_id, message_id, transport, remote_path, uploaded_at \
             FROM remote_uploads \
             WHERE channel_id = $1 \
             ORDER BY message_id, transport",
        )
        .bind(channel_id)
        .fetch_all(&self.pool)
        .await
        .with_context(|| format!("failed to list uploads for channel {channel_id}"))?;
        Ok(rows)
    }
}
