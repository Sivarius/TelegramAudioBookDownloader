//! Repository for the `channel_preferences` table.
//!
//! Ports the legacy Python channel-preferences surface (`get_channel_preferences`,
//! `ensure_channel_preferences`, `upsert_channel_preferences`, `list_channel_preferences`,
//! `update_channel_check_status`, plus the `DELETE FROM channel_preferences` done by
//! `delete_channel_data`) onto PostgreSQL.
//!
//! Semantics preserved from `legacy-python/src/core/db.py`:
//! - every channel ref is trimmed before use; a blank ref makes reads return `None` and writes a
//!   silent no-op;
//! - a new row defaults every flag to `false`, `has_new_audio` to `false` and `latest_audio_id`
//!   to `0` (the column defaults);
//! - `ensure` updates `channel_id`, and replaces `channel_title` only when the incoming title is
//!   non-empty, without touching the flag columns;
//! - `upsert_pref` replaces all five flags and `channel_id`, and replaces `channel_title` only when
//!   the incoming title is non-empty;
//! - checked status (`mark_checked` / `set_error`) stamps `last_checked_at` and `updated_at`,
//!   where a successful check clears `last_error` to `""` and a failed one resets
//!   `has_new_audio`/`latest_audio_id`.

use anyhow::{Context as _, Result};
use sqlx::postgres::PgPool;

use crate::db::Db;
use crate::models::ChannelPreferenceRow;

/// The five per-channel boolean flags stored in `channel_preferences`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PreferenceFlags {
    pub check_new: bool,
    pub auto_download: bool,
    pub auto_sftp: bool,
    pub auto_ftps: bool,
    pub cleanup_local: bool,
}

const SELECT_COLUMNS: &str = "channel_ref, channel_id, channel_title, \
     check_new, auto_download, auto_sftp, auto_ftps, cleanup_local, \
     last_checked_at, has_new_audio, latest_audio_id, last_error, updated_at";

/// Access to `channel_preferences` inside the schema of a [`Db`].
#[derive(Clone, Debug)]
pub struct PreferencesRepo {
    pool: PgPool,
}

impl PreferencesRepo {
    /// Creates a repository bound to `db`'s schema via its connection pool.
    pub fn new(db: &Db) -> Self {
        Self {
            pool: db.pool().clone(),
        }
    }

    /// Trims `channel_ref` and returns `None` when the result is empty.
    fn normalize_ref(channel_ref: &str) -> Option<&str> {
        let trimmed = channel_ref.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        }
    }

    /// Returns the stored preferences for `channel_ref`, or `None` when absent.
    pub async fn get(&self, channel_ref: &str) -> Result<Option<ChannelPreferenceRow>> {
        let Some(reference) = Self::normalize_ref(channel_ref) else {
            return Ok(None);
        };
        let row = sqlx::query_as::<_, ChannelPreferenceRow>(&format!(
            "SELECT {SELECT_COLUMNS} FROM channel_preferences WHERE channel_ref = $1"
        ))
        .bind(reference)
        .fetch_optional(&self.pool)
        .await
        .with_context(|| format!("failed to read channel preferences {reference:?}"))?;
        Ok(row)
    }

    /// Returns every row ordered by `updated_at` descending (newest first, ref as tiebreaker).
    pub async fn list(&self) -> Result<Vec<ChannelPreferenceRow>> {
        sqlx::query_as::<_, ChannelPreferenceRow>(&format!(
            "SELECT {SELECT_COLUMNS} FROM channel_preferences \
             ORDER BY updated_at DESC, channel_ref ASC"
        ))
        .fetch_all(&self.pool)
        .await
        .context("failed to list channel preferences")
    }

    /// Inserts a defaults row for `channel_ref` when missing, or updates `channel_id` and a
    /// non-empty `channel_title` on the existing row. Flags are left untouched.
    ///
    /// A blank `channel_ref` is a silent no-op.
    pub async fn ensure(
        &self,
        channel_id: i64,
        channel_ref: &str,
        channel_title: &str,
    ) -> Result<()> {
        let Some(reference) = Self::normalize_ref(channel_ref) else {
            return Ok(());
        };
        sqlx::query(
            "INSERT INTO channel_preferences (channel_ref, channel_id, channel_title, updated_at) \
             VALUES ($1, $2, $3, now()) \
             ON CONFLICT (channel_ref) DO UPDATE SET \
                 channel_id = EXCLUDED.channel_id, \
                 channel_title = CASE \
                     WHEN EXCLUDED.channel_title <> '' THEN EXCLUDED.channel_title \
                     ELSE channel_preferences.channel_title \
                 END, \
                 updated_at = now()",
        )
        .bind(reference)
        .bind(channel_id)
        .bind(channel_title)
        .execute(&self.pool)
        .await
        .with_context(|| format!("failed to ensure channel preferences {reference:?}"))?;
        Ok(())
    }

    /// Inserts or updates the preferences row, replacing `channel_id` and all five flags.
    ///
    /// `channel_title` replaces the stored title only when non-empty (legacy `CASE` behavior).
    /// A blank `channel_ref` is a silent no-op.
    pub async fn upsert_pref(
        &self,
        channel_ref: &str,
        channel_id: i64,
        channel_title: &str,
        flags: PreferenceFlags,
    ) -> Result<()> {
        let Some(reference) = Self::normalize_ref(channel_ref) else {
            return Ok(());
        };
        sqlx::query(
            "INSERT INTO channel_preferences (\
                 channel_ref, channel_id, channel_title, \
                 check_new, auto_download, auto_sftp, auto_ftps, cleanup_local, updated_at\
             ) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now()) \
             ON CONFLICT (channel_ref) DO UPDATE SET \
                 channel_id = EXCLUDED.channel_id, \
                 channel_title = CASE \
                     WHEN EXCLUDED.channel_title <> '' THEN EXCLUDED.channel_title \
                     ELSE channel_preferences.channel_title \
                 END, \
                 check_new = EXCLUDED.check_new, \
                 auto_download = EXCLUDED.auto_download, \
                 auto_sftp = EXCLUDED.auto_sftp, \
                 auto_ftps = EXCLUDED.auto_ftps, \
                 cleanup_local = EXCLUDED.cleanup_local, \
                 updated_at = now()",
        )
        .bind(reference)
        .bind(channel_id)
        .bind(channel_title)
        .bind(flags.check_new)
        .bind(flags.auto_download)
        .bind(flags.auto_sftp)
        .bind(flags.auto_ftps)
        .bind(flags.cleanup_local)
        .execute(&self.pool)
        .await
        .with_context(|| format!("failed to upsert channel preferences {reference:?}"))?;
        Ok(())
    }

    /// Deletes the preferences row for `channel_ref`; missing or blank refs are a no-op.
    pub async fn delete(&self, channel_ref: &str) -> Result<()> {
        let Some(reference) = Self::normalize_ref(channel_ref) else {
            return Ok(());
        };
        sqlx::query("DELETE FROM channel_preferences WHERE channel_ref = $1")
            .bind(reference)
            .execute(&self.pool)
            .await
            .with_context(|| format!("failed to delete channel preferences {reference:?}"))?;
        Ok(())
    }

    /// Records a successful check: sets `has_new_audio` / `latest_audio_id`, clears
    /// `last_error` to `""` and stamps `last_checked_at` / `updated_at`.
    ///
    /// A blank `channel_ref` is a silent no-op.
    pub async fn mark_checked(
        &self,
        channel_ref: &str,
        has_new_audio: bool,
        latest_audio_id: i64,
    ) -> Result<()> {
        self.update_check_status(channel_ref, has_new_audio, latest_audio_id, "")
            .await
    }

    /// Records a failed check: stores `error` in `last_error`, resets `has_new_audio` to
    /// `false` and `latest_audio_id` to `0`, and stamps `last_checked_at` / `updated_at`.
    ///
    /// A blank `channel_ref` is a silent no-op.
    pub async fn set_error(&self, channel_ref: &str, error: &str) -> Result<()> {
        self.update_check_status(channel_ref, false, 0, error).await
    }

    /// Legacy `update_channel_check_status` update applied in one statement.
    async fn update_check_status(
        &self,
        channel_ref: &str,
        has_new_audio: bool,
        latest_audio_id: i64,
        last_error: &str,
    ) -> Result<()> {
        let Some(reference) = Self::normalize_ref(channel_ref) else {
            return Ok(());
        };
        sqlx::query(
            "UPDATE channel_preferences SET \
                 has_new_audio = $1, \
                 latest_audio_id = $2, \
                 last_error = $3, \
                 last_checked_at = now(), \
                 updated_at = now() \
             WHERE channel_ref = $4",
        )
        .bind(has_new_audio)
        .bind(latest_audio_id)
        .bind(last_error)
        .bind(reference)
        .execute(&self.pool)
        .await
        .with_context(|| format!("failed to update check status for {reference:?}"))?;
        Ok(())
    }
}
