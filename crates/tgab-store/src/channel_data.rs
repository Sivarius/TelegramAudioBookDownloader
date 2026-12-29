//! Store-level channel deletion, porting `delete_channel_data` from
//! `legacy-python/src/core/db.py`.
//!
//! One call removes every trace of a channel: its `channel_preferences` row,
//! its `channel_state` row, every `remote_listing_cache` entry keyed by the
//! ref, and — when the channel id can be resolved — its `downloads` and
//! `remote_uploads` rows. The channel id is resolved the legacy way: the
//! `channel_state.channel_ref` row first, falling back to the
//! `channel_preferences.channel_ref` row, else `0` (no per-id fan-out).

use anyhow::{Context as _, Result};

use crate::db::Db;

/// Deletes every stored record belonging to `channel_ref`.
///
/// The ref is trimmed; a blank ref is a silent no-op (legacy behavior). All
/// statements run in one transaction so a failure leaves the channel intact.
pub async fn delete_channel_data(db: &Db, channel_ref: &str) -> Result<()> {
    let reference = channel_ref.trim();
    if reference.is_empty() {
        return Ok(());
    }

    let mut tx = db
        .pool()
        .begin()
        .await
        .context("failed to begin channel deletion transaction")?;

    let state_channel_id: Option<i64> = sqlx::query_scalar(
        "SELECT channel_id FROM channel_state WHERE channel_ref = $1 \
         ORDER BY channel_id LIMIT 1",
    )
    .bind(reference)
    .fetch_optional(&mut *tx)
    .await
    .with_context(|| format!("failed to resolve channel_state id for {reference:?}"))?;
    let mut channel_id = state_channel_id.unwrap_or(0);
    if channel_id <= 0 {
        let pref_channel_id: Option<i64> =
            sqlx::query_scalar("SELECT channel_id FROM channel_preferences WHERE channel_ref = $1")
                .bind(reference)
                .fetch_optional(&mut *tx)
                .await
                .with_context(|| {
                    format!("failed to resolve channel_preferences id for {reference:?}")
                })?;
        channel_id = pref_channel_id.unwrap_or(0);
    }

    sqlx::query("DELETE FROM channel_preferences WHERE channel_ref = $1")
        .bind(reference)
        .execute(&mut *tx)
        .await
        .with_context(|| format!("failed to delete channel preferences {reference:?}"))?;

    sqlx::query("DELETE FROM channel_state WHERE channel_ref = $1")
        .bind(reference)
        .execute(&mut *tx)
        .await
        .with_context(|| format!("failed to delete channel_state rows for {reference:?}"))?;

    sqlx::query("DELETE FROM remote_listing_cache WHERE channel_ref = $1")
        .bind(reference)
        .execute(&mut *tx)
        .await
        .with_context(|| format!("failed to delete remote_listing_cache rows for {reference:?}"))?;

    if channel_id > 0 {
        sqlx::query("DELETE FROM downloads WHERE channel_id = $1")
            .bind(channel_id)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("failed to delete downloads for channel {channel_id}"))?;

        sqlx::query("DELETE FROM remote_uploads WHERE channel_id = $1")
            .bind(channel_id)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("failed to delete remote_uploads for channel {channel_id}"))?;
    }

    tx.commit()
        .await
        .context("failed to commit channel deletion transaction")?;
    Ok(())
}
