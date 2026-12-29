//! Row models mirroring the schema created by `migrations/0001_init.sql`.
//!
//! One struct per table; field names and types match the DDL exactly (`Option<T>` for nullable
//! columns, `chrono::DateTime<Utc>` for `TIMESTAMPTZ`). All models derive [`sqlx::FromRow`] so
//! they can be fetched directly with `sqlx::query_as`.

use chrono::{DateTime, Utc};
use sqlx::FromRow;

/// Row of `downloads`.
#[derive(Debug, Clone, FromRow, PartialEq)]
pub struct DownloadRow {
    pub channel_id: i64,
    pub message_id: i64,
    pub file_path: Option<String>,
    pub downloaded_at: DateTime<Utc>,
}

/// Row of `channel_state`.
#[derive(Debug, Clone, FromRow, PartialEq)]
pub struct ChannelStateRow {
    pub channel_id: i64,
    pub channel_ref: Option<String>,
    pub channel_title: Option<String>,
    pub download_folder: Option<String>,
    pub last_message_id: i64,
    pub last_file_path: Option<String>,
    pub updated_at: DateTime<Utc>,
}

/// Row of `remote_uploads`.
#[derive(Debug, Clone, FromRow, PartialEq)]
pub struct RemoteUploadRow {
    pub channel_id: i64,
    pub message_id: i64,
    pub transport: String,
    pub remote_path: Option<String>,
    pub uploaded_at: DateTime<Utc>,
}

/// Row of `local_file_meta`.
#[derive(Debug, Clone, FromRow, PartialEq)]
pub struct LocalFileMetaRow {
    pub channel_id: i64,
    pub message_id: i64,
    pub file_path: String,
    pub file_size: i64,
    pub file_mtime: f64,
    pub file_sha256: String,
    pub updated_at: DateTime<Utc>,
}

/// Row of `channel_preferences`.
#[derive(Debug, Clone, FromRow, PartialEq)]
pub struct ChannelPreferenceRow {
    pub channel_ref: String,
    pub channel_id: Option<i64>,
    pub channel_title: Option<String>,
    pub check_new: bool,
    pub auto_download: bool,
    pub auto_sftp: bool,
    pub auto_ftps: bool,
    pub cleanup_local: bool,
    pub last_checked_at: Option<DateTime<Utc>>,
    pub has_new_audio: bool,
    pub latest_audio_id: i64,
    pub last_error: Option<String>,
    pub updated_at: DateTime<Utc>,
}

/// Row of `remote_listing_cache`.
#[derive(Debug, Clone, FromRow, PartialEq)]
pub struct RemoteListingCacheRow {
    pub channel_ref: String,
    pub transport: String,
    pub file_name: String,
    pub remote_path: String,
    pub item_type: Option<String>,
    pub item_size: Option<String>,
    pub updated_at: DateTime<Utc>,
}

/// Row of `app_settings`.
#[derive(Debug, Clone, FromRow, PartialEq)]
pub struct SettingRow {
    pub key: String,
    pub value: String,
    pub updated_at: DateTime<Utc>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::TestDb;
    use chrono::{DateTime, TimeZone, Utc};

    #[tokio::test]
    async fn models_compile_and_row_roundtrip() {
        let test_db = TestDb::new().await;
        let pool = test_db.pool();
        let ts: DateTime<Utc> = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();

        let download: DownloadRow = sqlx::query_as(
            "SELECT 1::bigint AS channel_id, 2::bigint AS message_id, \
             'a.ogg'::text AS file_path, $1::timestamptz AS downloaded_at",
        )
        .bind(ts)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(
            download,
            DownloadRow {
                channel_id: 1,
                message_id: 2,
                file_path: Some("a.ogg".to_owned()),
                downloaded_at: ts,
            }
        );

        let state: ChannelStateRow = sqlx::query_as(
            "SELECT 1::bigint AS channel_id, 'ref'::text AS channel_ref, \
             'Title'::text AS channel_title, 'folder'::text AS download_folder, \
             7::bigint AS last_message_id, 'last.ogg'::text AS last_file_path, \
             $1::timestamptz AS updated_at",
        )
        .bind(ts)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(state.channel_id, 1);
        assert_eq!(state.channel_ref.as_deref(), Some("ref"));
        assert_eq!(state.channel_title.as_deref(), Some("Title"));
        assert_eq!(state.download_folder.as_deref(), Some("folder"));
        assert_eq!(state.last_message_id, 7);
        assert_eq!(state.last_file_path.as_deref(), Some("last.ogg"));
        assert_eq!(state.updated_at, ts);

        let upload: RemoteUploadRow = sqlx::query_as(
            "SELECT 1::bigint AS channel_id, 2::bigint AS message_id, 'sftp'::text AS transport, \
             NULL::text AS remote_path, $1::timestamptz AS uploaded_at",
        )
        .bind(ts)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(
            upload,
            RemoteUploadRow {
                channel_id: 1,
                message_id: 2,
                transport: "sftp".to_owned(),
                remote_path: None,
                uploaded_at: ts,
            }
        );

        let meta: LocalFileMetaRow = sqlx::query_as(
            "SELECT 1::bigint AS channel_id, 2::bigint AS message_id, 'a.ogg'::text AS file_path, \
             42::bigint AS file_size, 1.5::double precision AS file_mtime, \
             'deadbeef'::text AS file_sha256, $1::timestamptz AS updated_at",
        )
        .bind(ts)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(meta.channel_id, 1);
        assert_eq!(meta.message_id, 2);
        assert_eq!(meta.file_path, "a.ogg");
        assert_eq!(meta.file_size, 42);
        assert_eq!(meta.file_mtime, 1.5);
        assert_eq!(meta.file_sha256, "deadbeef");
        assert_eq!(meta.updated_at, ts);

        let pref: ChannelPreferenceRow = sqlx::query_as(
            "SELECT 'ref'::text AS channel_ref, NULL::bigint AS channel_id, \
             NULL::text AS channel_title, TRUE AS check_new, FALSE AS auto_download, \
             TRUE AS auto_sftp, FALSE AS auto_ftps, TRUE AS cleanup_local, \
             NULL::timestamptz AS last_checked_at, FALSE AS has_new_audio, \
             0::bigint AS latest_audio_id, NULL::text AS last_error, \
             $1::timestamptz AS updated_at",
        )
        .bind(ts)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(pref.channel_ref, "ref");
        assert_eq!(pref.channel_id, None);
        assert!(pref.check_new);
        assert!(!pref.auto_download);
        assert!(pref.auto_sftp);
        assert!(!pref.auto_ftps);
        assert!(pref.cleanup_local);
        assert_eq!(pref.last_checked_at, None);
        assert!(!pref.has_new_audio);
        assert_eq!(pref.latest_audio_id, 0);
        assert_eq!(pref.last_error, None);
        assert_eq!(pref.updated_at, ts);

        let cache: RemoteListingCacheRow = sqlx::query_as(
            "SELECT 'ref'::text AS channel_ref, 'ftps'::text AS transport, \
             'a.ogg'::text AS file_name, '/remote/a.ogg'::text AS remote_path, \
             'file'::text AS item_type, '1024'::text AS item_size, \
             $1::timestamptz AS updated_at",
        )
        .bind(ts)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(cache.channel_ref, "ref");
        assert_eq!(cache.transport, "ftps");
        assert_eq!(cache.file_name, "a.ogg");
        assert_eq!(cache.remote_path, "/remote/a.ogg");
        assert_eq!(cache.item_type.as_deref(), Some("file"));
        assert_eq!(cache.item_size.as_deref(), Some("1024"));
        assert_eq!(cache.updated_at, ts);

        let setting: SettingRow = sqlx::query_as(
            "SELECT 'k'::text AS key, 'v'::text AS value, $1::timestamptz AS updated_at",
        )
        .bind(ts)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(
            setting,
            SettingRow {
                key: "k".to_owned(),
                value: "v".to_owned(),
                updated_at: ts,
            }
        );

        // And a real table roundtrip: DEFAULTs decode into the model.
        sqlx::query("INSERT INTO app_settings (key, value) VALUES ('probe', 'ok')")
            .execute(pool)
            .await
            .unwrap();
        let row: SettingRow =
            sqlx::query_as("SELECT key, value, updated_at FROM app_settings WHERE key = 'probe'")
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(row.key, "probe");
        assert_eq!(row.value, "ok");
    }
}
