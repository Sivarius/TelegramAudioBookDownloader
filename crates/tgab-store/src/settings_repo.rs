//! Repository for the `app_settings` key/value table.
//!
//! Mirrors the legacy Python settings store (`get_setting` / `set_setting` / bulk upsert) on top
//! of PostgreSQL. Writes are upserts that refresh `updated_at`; [`SettingsRepo::set_many`] runs
//! all writes in one transaction so a failure leaves the table untouched.

use std::collections::BTreeMap;

use anyhow::{Context as _, Result};
use sqlx::postgres::PgPool;

use crate::db::Db;

/// Key/value access to `app_settings` inside the schema of a [`Db`].
#[derive(Clone, Debug)]
pub struct SettingsRepo {
    pool: PgPool,
}

impl SettingsRepo {
    /// Creates a repository bound to `db`'s schema via its connection pool.
    pub fn new(db: &Db) -> Self {
        Self {
            pool: db.pool().clone(),
        }
    }

    /// Returns the stored value for `key`, or `None` when the key is absent.
    pub async fn get(&self, key: &str) -> Result<Option<String>> {
        let value: Option<String> =
            sqlx::query_scalar("SELECT value FROM app_settings WHERE key = $1")
                .bind(key)
                .fetch_optional(&self.pool)
                .await
                .with_context(|| format!("failed to read setting {key:?}"))?;
        Ok(value)
    }

    /// Inserts or updates `key` with `value`, refreshing `updated_at` to `now()`.
    pub async fn set(&self, key: &str, value: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO app_settings (key, value, updated_at) \
             VALUES ($1, $2, now()) \
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
        )
        .bind(key)
        .bind(value)
        .execute(&self.pool)
        .await
        .with_context(|| format!("failed to write setting {key:?}"))?;
        Ok(())
    }

    /// Upserts every pair in `entries` inside a single transaction.
    ///
    /// Duplicate keys in the slice are applied in order, so the last value wins.
    pub async fn set_many(&self, entries: &[(String, String)]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }

        let mut tx = self
            .pool
            .begin()
            .await
            .context("failed to begin settings transaction")?;

        for (key, value) in entries {
            sqlx::query(
                "INSERT INTO app_settings (key, value, updated_at) \
                 VALUES ($1, $2, now()) \
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()",
            )
            .bind(key)
            .bind(value)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("failed to write setting {key:?}"))?;
        }

        tx.commit()
            .await
            .context("failed to commit settings transaction")?;
        Ok(())
    }

    /// Returns every setting as a map sorted by key.
    pub async fn all(&self) -> Result<BTreeMap<String, String>> {
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT key, value FROM app_settings ORDER BY key")
                .fetch_all(&self.pool)
                .await
                .context("failed to read settings")?;
        Ok(rows.into_iter().collect())
    }

    /// Deletes `key`; deleting a missing key is a no-op.
    pub async fn delete(&self, key: &str) -> Result<()> {
        sqlx::query("DELETE FROM app_settings WHERE key = $1")
            .bind(key)
            .execute(&self.pool)
            .await
            .with_context(|| format!("failed to delete setting {key:?}"))?;
        Ok(())
    }
}
