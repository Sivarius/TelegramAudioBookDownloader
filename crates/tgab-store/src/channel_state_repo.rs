//! Repository for the `channel_state` table: per-channel download cursor and metadata.
//!
//! Mirrors the legacy `update_channel_state` / `get_last_downloaded_message_id` /
//! `get_channel_id_by_ref` / `list_channel_states` queries from `src/core/db.py` on top of
//! PostgreSQL. Progress columns (`last_message_id`, `last_file_path`) advance monotonically —
//! exactly like the legacy `ON CONFLICT ... CASE WHEN excluded.last_message_id >
//! channel_state.last_message_id` upsert — so a stale writer can never rewind the cursor.
//! Channel preferences fan-out (`ensure_channel_preferences`) lives in the preferences
//! repository, not here.

use anyhow::{Context as _, Result};
use sqlx::postgres::PgPool;

use crate::db::Db;
use crate::models::ChannelStateRow;

/// Access to `channel_state` rows inside the schema of a [`Db`].
#[derive(Clone, Debug)]
pub struct ChannelStateRepo {
    pool: PgPool,
}

impl ChannelStateRepo {
    /// Creates a repository bound to `db`'s schema via its connection pool.
    pub fn new(db: &Db) -> Self {
        Self {
            pool: db.pool().clone(),
        }
    }

    /// Returns the state row for `channel_id`, or `None` when the channel has no row yet.
    pub async fn get(&self, channel_id: i64) -> Result<Option<ChannelStateRow>> {
        sqlx::query_as(
            "SELECT channel_id, channel_ref, channel_title, download_folder, \
             last_message_id, last_file_path, updated_at \
             FROM channel_state WHERE channel_id = $1",
        )
        .bind(channel_id)
        .fetch_optional(&self.pool)
        .await
        .with_context(|| format!("failed to read channel_state row for channel {channel_id}"))
    }

    /// Returns the state row whose `channel_ref` matches `channel_ref`
    /// (legacy `get_channel_state_by_ref` / `get_channel_id_by_ref`).
    ///
    /// The ref is trimmed; a blank ref and a missing row both yield `None`.
    /// When several rows share a ref the lowest `channel_id` wins so the
    /// lookup is deterministic.
    pub async fn get_by_ref(&self, channel_ref: &str) -> Result<Option<ChannelStateRow>> {
        let reference = channel_ref.trim();
        if reference.is_empty() {
            return Ok(None);
        }
        sqlx::query_as(
            "SELECT channel_id, channel_ref, channel_title, download_folder, \
             last_message_id, last_file_path, updated_at \
             FROM channel_state WHERE channel_ref = $1 \
             ORDER BY channel_id LIMIT 1",
        )
        .bind(reference)
        .fetch_optional(&self.pool)
        .await
        .with_context(|| format!("failed to read channel_state row for ref {reference:?}"))
    }

    /// Inserts or updates the row keyed by `channel_id`.
    ///
    /// `channel_ref`, `channel_title` and `download_folder` are overwritten from `row`.
    /// `last_message_id` and `last_file_path` only advance: they are replaced when
    /// `row.last_message_id` is greater than the stored value and kept otherwise (unchanged or
    /// stale input preserves both, matching legacy `update_channel_state`). `row.updated_at` is
    /// ignored — the database clock stamps `updated_at = now()`.
    pub async fn upsert(&self, row: &ChannelStateRow) -> Result<()> {
        sqlx::query(
            "INSERT INTO channel_state (channel_id, channel_ref, channel_title, download_folder, \
             last_message_id, last_file_path, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, now()) \
             ON CONFLICT (channel_id) DO UPDATE SET \
                 channel_ref = EXCLUDED.channel_ref, \
                 channel_title = EXCLUDED.channel_title, \
                 download_folder = EXCLUDED.download_folder, \
                 last_message_id = CASE \
                     WHEN EXCLUDED.last_message_id > channel_state.last_message_id \
                     THEN EXCLUDED.last_message_id \
                     ELSE channel_state.last_message_id \
                 END, \
                 last_file_path = CASE \
                     WHEN EXCLUDED.last_message_id > channel_state.last_message_id \
                     THEN EXCLUDED.last_file_path \
                     ELSE channel_state.last_file_path \
                 END, \
                 updated_at = now()",
        )
        .bind(row.channel_id)
        .bind(&row.channel_ref)
        .bind(&row.channel_title)
        .bind(&row.download_folder)
        .bind(row.last_message_id)
        .bind(&row.last_file_path)
        .execute(&self.pool)
        .await
        .with_context(|| {
            format!(
                "failed to upsert channel_state row for channel {}",
                row.channel_id
            )
        })?;
        Ok(())
    }

    /// Advances the download cursor for `channel_id`.
    ///
    /// `last_message_id` and `last_file_path` are only replaced when `last_message_id` is
    /// greater than the stored value; a stale (smaller or equal) id leaves both untouched. A
    /// missing row is a no-op.
    pub async fn update_last_message(
        &self,
        channel_id: i64,
        last_message_id: i64,
        last_file_path: Option<&str>,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE channel_state SET \
                 last_message_id = CASE \
                     WHEN $2 > last_message_id THEN $2 \
                     ELSE last_message_id \
                 END, \
                 last_file_path = CASE \
                     WHEN $2 > last_message_id THEN $3 \
                     ELSE last_file_path \
                 END, \
                 updated_at = now() \
             WHERE channel_id = $1",
        )
        .bind(channel_id)
        .bind(last_message_id)
        .bind(last_file_path)
        .execute(&self.pool)
        .await
        .with_context(|| format!("failed to update last message for channel {channel_id}"))?;
        Ok(())
    }

    /// Returns every state row ordered by `channel_id`.
    pub async fn list(&self) -> Result<Vec<ChannelStateRow>> {
        sqlx::query_as(
            "SELECT channel_id, channel_ref, channel_title, download_folder, \
             last_message_id, last_file_path, updated_at \
             FROM channel_state ORDER BY channel_id",
        )
        .fetch_all(&self.pool)
        .await
        .context("failed to list channel_state rows")
    }
}
