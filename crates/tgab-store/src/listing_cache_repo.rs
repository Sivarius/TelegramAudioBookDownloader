//! Repository for the `remote_listing_cache` table.
//!
//! Ports the legacy remote-listing cache (`replace_remote_listing_cache` in
//! `legacy-python/src/core/db.py`, called from `core/downloader_upload.py` and
//! `web/ops/ftps_ops.py`). Each `(channel_ref, transport)` pair stores a snapshot of the remote
//! file listing: [`ListingCacheRepo::replace_for`] clears that snapshot and inserts the new
//! entries inside one transaction, and [`ListingCacheRepo::list`] reads it back.

use anyhow::Result;
use sqlx::postgres::PgPool;

use crate::db::Db;
use crate::models::RemoteListingCacheRow;

/// Legacy fallback transport when the caller passes an empty/blank transport string.
const DEFAULT_TRANSPORT: &str = "REMOTE";

/// One entry of a remote listing to cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheEntry {
    /// Remote file name (the cache key within `(channel_ref, transport)`).
    pub name: String,
    /// Full remote path for the file.
    pub path: String,
    /// Optional listing item type (`"file"`, `"dir"`, ...).
    pub item_type: Option<String>,
    /// Optional listing item size as reported by the transport.
    pub item_size: Option<String>,
}

/// Access to `remote_listing_cache` inside the schema of a [`Db`].
pub struct ListingCacheRepo<'a> {
    pool: &'a PgPool,
}

/// Trims and uppercases a transport name, falling back to [`DEFAULT_TRANSPORT`].
fn normalize_transport(transport: &str) -> String {
    let trimmed = transport.trim();
    if trimmed.is_empty() {
        DEFAULT_TRANSPORT.to_owned()
    } else {
        trimmed.to_uppercase()
    }
}

impl<'a> ListingCacheRepo<'a> {
    /// Binds the repository to a [`Db`] (its pool has `search_path` pinned to the app schema).
    pub fn new(db: &'a Db) -> Self {
        Self { pool: db.pool() }
    }

    /// Replaces the cached listing for `(channel_ref, transport)` with `entries`.
    ///
    /// In one transaction: deletes every existing row for the `(channel_ref, transport)` pair and
    /// inserts `entries` (upserting on `(channel_ref, transport, file_name)`). Entries with a blank
    /// name or path are skipped, matching legacy `replace_remote_listing_cache`. A blank
    /// `channel_ref` is a no-op.
    pub async fn replace_for(
        &self,
        channel_ref: &str,
        transport: &str,
        entries: &[CacheEntry],
    ) -> Result<()> {
        let channel_ref = channel_ref.trim();
        if channel_ref.is_empty() {
            return Ok(());
        }
        let transport = normalize_transport(transport);

        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM remote_listing_cache WHERE channel_ref = $1 AND transport = $2")
            .bind(channel_ref)
            .bind(&transport)
            .execute(&mut *tx)
            .await?;

        for entry in entries {
            let file_name = entry.name.trim();
            let remote_path = entry.path.trim();
            if file_name.is_empty() || remote_path.is_empty() {
                continue;
            }
            let item_type = entry
                .item_type
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty());
            let item_size = entry
                .item_size
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty());
            sqlx::query(
                "INSERT INTO remote_listing_cache \
                     (channel_ref, transport, file_name, remote_path, item_type, item_size, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, now()) \
                 ON CONFLICT (channel_ref, transport, file_name) DO UPDATE SET \
                     remote_path = EXCLUDED.remote_path, \
                     item_type = EXCLUDED.item_type, \
                     item_size = EXCLUDED.item_size, \
                     updated_at = now()",
            )
            .bind(channel_ref)
            .bind(&transport)
            .bind(file_name)
            .bind(remote_path)
            .bind(item_type)
            .bind(item_size)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Returns the cached listing for `(channel_ref, transport)` ordered by `file_name`.
    ///
    /// A blank `channel_ref` yields an empty list. The transport is normalized the same way as in
    /// [`Self::replace_for`] (`trim` + uppercase, blank → `"REMOTE"`).
    pub async fn list(
        &self,
        channel_ref: &str,
        transport: &str,
    ) -> Result<Vec<RemoteListingCacheRow>> {
        let channel_ref = channel_ref.trim();
        if channel_ref.is_empty() {
            return Ok(Vec::new());
        }
        let transport = normalize_transport(transport);
        let rows = sqlx::query_as::<_, RemoteListingCacheRow>(
            "SELECT channel_ref, transport, file_name, remote_path, item_type, item_size, updated_at \
             FROM remote_listing_cache \
             WHERE channel_ref = $1 AND transport = $2 \
             ORDER BY file_name ASC",
        )
        .bind(channel_ref)
        .bind(&transport)
        .fetch_all(self.pool)
        .await?;
        Ok(rows)
    }
}
