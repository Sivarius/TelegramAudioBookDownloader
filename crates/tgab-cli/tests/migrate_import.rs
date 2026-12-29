use std::path::{Path, PathBuf};

use chrono::{TimeZone, Utc};
use tgab_cli::migrate::{
    AppSettingRow, ChannelPreferencesRow, ChannelStateRow, DownloadRow, ImportReport, LegacyData,
    LocalFileMetaRow, RemoteListingCacheRow, TableReport, import_legacy, read_legacy,
};
use tgab_store::test_support::TestDb;

fn fixture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/legacy.sqlite3")
}

fn fixture_data() -> LegacyData {
    read_legacy(fixture_path()).unwrap()
}

async fn table_count(pool: &sqlx::PgPool, table: &str) -> i64 {
    sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn migrate_import_fixture_into_fresh_schema_matches_counts() {
    let test_db = TestDb::new().await;
    let report = import_legacy(test_db.db(), fixture_data()).await.unwrap();

    let fresh = TableReport {
        inserted: 2,
        updated: 0,
        skipped: 0,
    };
    assert_eq!(report.app_settings, fresh);
    assert_eq!(report.downloads, fresh);
    assert_eq!(report.channel_state, fresh);
    assert_eq!(report.remote_uploads, fresh);
    assert_eq!(report.local_file_meta, fresh);
    assert_eq!(report.channel_preferences, fresh);
    assert_eq!(report.remote_listing_cache, fresh);

    for table in [
        "app_settings",
        "downloads",
        "channel_state",
        "remote_uploads",
        "local_file_meta",
        "channel_preferences",
        "remote_listing_cache",
    ] {
        assert_eq!(
            table_count(test_db.pool(), table).await,
            2,
            "unexpected row count in {table}"
        );
    }

    // Timestamps are interpreted as UTC.
    let downloaded_at: chrono::DateTime<Utc> = sqlx::query_scalar(
        "SELECT downloaded_at FROM downloads WHERE channel_id = $1 AND message_id = $2",
    )
    .bind(-1_001_234_567_890_i64)
    .bind(101_i64)
    .fetch_one(test_db.pool())
    .await
    .unwrap();
    assert_eq!(
        downloaded_at,
        Utc.with_ymd_and_hms(2026, 1, 15, 10, 0, 0).unwrap()
    );

    // 0/1 integers become booleans; NULL timestamp stays NULL.
    type PreferenceTuple = (
        bool,
        bool,
        bool,
        bool,
        bool,
        Option<chrono::DateTime<Utc>>,
        i64,
        Option<String>,
    );
    let pref: PreferenceTuple = sqlx::query_as(
        "SELECT check_new, auto_download, auto_sftp, auto_ftps, cleanup_local, \
             last_checked_at, latest_audio_id, last_error \
             FROM channel_preferences WHERE channel_ref = $1",
    )
    .bind("@audio_books")
    .fetch_one(test_db.pool())
    .await
    .unwrap();
    assert!(pref.0);
    assert!(pref.1);
    assert!(pref.2);
    assert!(!pref.3);
    assert!(pref.4);
    assert_eq!(
        pref.5,
        Some(Utc.with_ymd_and_hms(2026, 1, 15, 10, 5, 30).unwrap())
    );
    assert_eq!(pref.6, 102);
    assert_eq!(pref.7.as_deref(), Some(""));

    let no_check: (bool, Option<chrono::DateTime<Utc>>, Option<String>) = sqlx::query_as(
        "SELECT has_new_audio, last_checked_at, last_error \
         FROM channel_preferences WHERE channel_ref = $1",
    )
    .bind("@night_reads")
    .fetch_one(test_db.pool())
    .await
    .unwrap();
    assert!(no_check.0);
    assert_eq!(no_check.1, None);
    assert_eq!(no_check.2.as_deref(), Some("timed out"));

    let meta: (i64, f64, String) = sqlx::query_as(
        "SELECT file_size, file_mtime, file_sha256 FROM local_file_meta \
         WHERE channel_id = $1 AND message_id = $2 AND file_path = $3",
    )
    .bind(-1_001_234_567_890_i64)
    .bind(101_i64)
    .bind("/downloads/book_one/part_01.mp3")
    .fetch_one(test_db.pool())
    .await
    .unwrap();
    assert_eq!(meta.0, 52_428_800);
    assert!((meta.1 - 1_768_471_200.25).abs() < f64::EPSILON);
    assert_eq!(meta.2, "a".repeat(64));
}

#[tokio::test]
async fn migrate_import_twice_is_idempotent() {
    let test_db = TestDb::new().await;
    let data = fixture_data();

    let first = import_legacy(test_db.db(), data.clone()).await.unwrap();
    assert_eq!(first.downloads.inserted, 2);

    let second = import_legacy(test_db.db(), data).await.unwrap();

    // Upsert tables: existing keys are updated, nothing inserted.
    for report in [
        second.app_settings,
        second.channel_state,
        second.channel_preferences,
    ] {
        assert_eq!(
            report,
            TableReport {
                inserted: 0,
                updated: 2,
                skipped: 0
            }
        );
    }
    // DO NOTHING tables: conflicting rows are skipped, nothing inserted.
    for report in [
        second.downloads,
        second.remote_uploads,
        second.local_file_meta,
        second.remote_listing_cache,
    ] {
        assert_eq!(
            report,
            TableReport {
                inserted: 0,
                updated: 0,
                skipped: 2
            }
        );
    }

    for table in [
        "app_settings",
        "downloads",
        "channel_state",
        "remote_uploads",
        "local_file_meta",
        "channel_preferences",
        "remote_listing_cache",
    ] {
        assert_eq!(
            table_count(test_db.pool(), table).await,
            2,
            "duplicate rows in {table} after re-import"
        );
    }

    // Legacy timestamps survive re-import unchanged.
    let downloaded_at: chrono::DateTime<Utc> = sqlx::query_scalar(
        "SELECT downloaded_at FROM downloads WHERE channel_id = $1 AND message_id = $2",
    )
    .bind(-1_001_234_567_890_i64)
    .bind(101_i64)
    .fetch_one(test_db.pool())
    .await
    .unwrap();
    assert_eq!(
        downloaded_at,
        Utc.with_ymd_and_hms(2026, 1, 15, 10, 0, 0).unwrap()
    );
}

#[tokio::test]
async fn migrate_import_invalid_timestamp_rolls_back_everything() {
    let test_db = TestDb::new().await;
    let mut data = fixture_data();
    // Corrupt a row in the last table so earlier inserts must be rolled back too.
    data.remote_listing_cache[0].updated_at = "not-a-timestamp".to_owned();

    let err = import_legacy(test_db.db(), data).await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("remote_listing_cache"),
        "error should name the table, got: {msg}"
    );
    assert!(
        msg.contains("row 0"),
        "error should name the row, got: {msg}"
    );
    assert!(
        msg.contains("not-a-timestamp"),
        "error should quote the bad value, got: {msg}"
    );

    for table in [
        "app_settings",
        "downloads",
        "channel_state",
        "remote_uploads",
        "local_file_meta",
        "channel_preferences",
        "remote_listing_cache",
    ] {
        assert_eq!(
            table_count(test_db.pool(), table).await,
            0,
            "rollback must leave {table} empty"
        );
    }
}

#[tokio::test]
async fn migrate_import_count_mismatch_rolls_back_and_names_table() {
    let test_db = TestDb::new().await;

    // Pre-existing row means the post-import count (3) exceeds the unique legacy count (2).
    sqlx::query(
        "INSERT INTO remote_listing_cache (channel_ref, transport, file_name, remote_path) \
         VALUES ('@extra', 'SFTP', 'extra.mp3', '/sftp/extra.mp3')",
    )
    .execute(test_db.pool())
    .await
    .unwrap();

    let err = import_legacy(test_db.db(), fixture_data())
        .await
        .unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("remote_listing_cache"),
        "error should name the table, got: {msg}"
    );
    assert!(
        msg.contains("expected 2") && msg.contains("actual 3"),
        "error should list expected/actual counts, got: {msg}"
    );

    // Everything inserted before the check was rolled back; only the pre-existing row remains.
    assert_eq!(table_count(test_db.pool(), "app_settings").await, 0);
    assert_eq!(table_count(test_db.pool(), "downloads").await, 0);
    assert_eq!(table_count(test_db.pool(), "remote_listing_cache").await, 1);
}

#[tokio::test]
async fn migrate_import_accepts_rfc3339_and_dedupes_legacy_keys() {
    let test_db = TestDb::new().await;

    let data = LegacyData {
        app_settings: vec![AppSettingRow {
            key: "RFC_KEY".to_owned(),
            value: "v".to_owned(),
            updated_at: "2026-01-15T12:00:00+02:00".to_owned(),
        }],
        downloads: vec![DownloadRow {
            channel_id: 1,
            message_id: 2,
            file_path: None,
            downloaded_at: "2026-01-15T10:00:00Z".to_owned(),
        }],
        channel_state: vec![ChannelStateRow {
            channel_id: 1,
            channel_ref: None,
            channel_title: None,
            download_folder: None,
            last_message_id: 0,
            last_file_path: None,
            updated_at: "2026-01-15 10:00:00".to_owned(),
        }],
        remote_uploads: vec![],
        local_file_meta: vec![LocalFileMetaRow {
            channel_id: 1,
            message_id: 2,
            file_path: "/a.ogg".to_owned(),
            file_size: 1,
            file_mtime: 0.5,
            file_sha256: "ff".to_owned(),
            updated_at: "2026-01-15 10:00:00".to_owned(),
        }],
        channel_preferences: vec![ChannelPreferencesRow {
            channel_ref: "@a".to_owned(),
            channel_id: Some(1),
            channel_title: None,
            check_new: 0,
            auto_download: 1,
            auto_sftp: 0,
            auto_ftps: 0,
            cleanup_local: 0,
            last_checked_at: Some("2026-01-15T10:00:00Z".to_owned()),
            has_new_audio: 0,
            latest_audio_id: 0,
            last_error: None,
            updated_at: "2026-01-15 10:00:00".to_owned(),
        }],
        remote_listing_cache: vec![
            RemoteListingCacheRow {
                channel_ref: "@a".to_owned(),
                transport: "SFTP".to_owned(),
                file_name: "a.ogg".to_owned(),
                remote_path: "/first/a.ogg".to_owned(),
                item_type: None,
                item_size: None,
                updated_at: "2026-01-15 10:00:00".to_owned(),
            },
            RemoteListingCacheRow {
                channel_ref: "@a".to_owned(),
                transport: "SFTP".to_owned(),
                file_name: "a.ogg".to_owned(),
                remote_path: "/second/a.ogg".to_owned(),
                item_type: None,
                item_size: None,
                updated_at: "2026-01-15 10:00:00".to_owned(),
            },
        ],
    };

    let report = import_legacy(test_db.db(), data).await.unwrap();
    assert_eq!(
        report.remote_listing_cache,
        TableReport {
            inserted: 1,
            updated: 0,
            skipped: 1
        }
    );

    let setting_at: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT updated_at FROM app_settings WHERE key = 'RFC_KEY'")
            .fetch_one(test_db.pool())
            .await
            .unwrap();
    assert_eq!(
        setting_at,
        Utc.with_ymd_and_hms(2026, 1, 15, 10, 0, 0).unwrap()
    );

    let download_at: chrono::DateTime<Utc> = sqlx::query_scalar(
        "SELECT downloaded_at FROM downloads WHERE channel_id = 1 AND message_id = 2",
    )
    .fetch_one(test_db.pool())
    .await
    .unwrap();
    assert_eq!(
        download_at,
        Utc.with_ymd_and_hms(2026, 1, 15, 10, 0, 0).unwrap()
    );

    let first_path: String = sqlx::query_scalar(
        "SELECT remote_path FROM remote_listing_cache \
         WHERE channel_ref = '@a' AND transport = 'SFTP' AND file_name = 'a.ogg'",
    )
    .fetch_one(test_db.pool())
    .await
    .unwrap();
    assert_eq!(first_path, "/first/a.ogg");
}

#[tokio::test]
async fn migrate_import_invalid_boolean_errors_with_table_and_row() {
    let test_db = TestDb::new().await;
    let data = LegacyData {
        channel_preferences: vec![ChannelPreferencesRow {
            channel_ref: "@bad".to_owned(),
            channel_id: None,
            channel_title: None,
            check_new: 2,
            auto_download: 0,
            auto_sftp: 0,
            auto_ftps: 0,
            cleanup_local: 0,
            last_checked_at: None,
            has_new_audio: 0,
            latest_audio_id: 0,
            last_error: None,
            updated_at: "2026-01-15 10:00:00".to_owned(),
        }],
        ..LegacyData::default()
    };

    let err = import_legacy(test_db.db(), data).await.unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("channel_preferences"), "got: {msg}");
    assert!(msg.contains("check_new"), "got: {msg}");
    assert!(msg.contains("row 0"), "got: {msg}");
    assert_eq!(table_count(test_db.pool(), "channel_preferences").await, 0);
}

#[test]
fn migrate_import_report_iterates_tables() {
    let report = ImportReport::default();
    let names: Vec<&str> = report.tables().into_iter().map(|(name, _)| name).collect();
    assert_eq!(
        names,
        vec![
            "app_settings",
            "downloads",
            "channel_state",
            "remote_uploads",
            "local_file_meta",
            "channel_preferences",
            "remote_listing_cache",
        ]
    );
}
