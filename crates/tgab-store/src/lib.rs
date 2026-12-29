//! `tgab-store`: the only crate that talks to PostgreSQL.
//!
//! Exposes [`Db`] — a connection pool bound to one PostgreSQL schema, with embedded migrations
//! applied on connect — plus a per-test schema harness behind the `test-support` feature.

pub mod channel_data;
pub mod channel_state_repo;
pub mod db;
pub mod downloads_repo;
pub mod listing_cache_repo;
pub mod local_meta_repo;
pub mod models;
pub mod preferences_repo;
pub mod remote_uploads_repo;
pub mod settings_repo;

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

pub use db::{Db, is_valid_schema};
