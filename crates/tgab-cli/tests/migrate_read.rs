use std::path::{Path, PathBuf};

use rusqlite::Connection;
use tgab_cli::migrate::read_legacy;

fn fixture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/legacy.sqlite3")
}

/// Copy the committed fixture so a test can mutate its schema safely.
fn writable_copy(dir: &tempfile::TempDir) -> PathBuf {
    let path = dir.path().join("legacy.sqlite3");
    std::fs::copy(fixture_path(), &path).unwrap();
    path
}

#[test]
fn migrate_read_reads_all_seven_tables_from_fixture() {
    let data = read_legacy(fixture_path()).unwrap();

    assert_eq!(data.downloads.len(), 2);
    assert_eq!(data.app_settings.len(), 2);
    assert_eq!(data.channel_state.len(), 2);
    assert_eq!(data.remote_uploads.len(), 2);
    assert_eq!(data.local_file_meta.len(), 2);
    assert_eq!(data.channel_preferences.len(), 2);
    assert_eq!(data.remote_listing_cache.len(), 2);

    let download = data
        .downloads
        .iter()
        .find(|row| row.message_id == 101)
        .expect("download row 101");
    assert_eq!(download.channel_id, -1001234567890);
    assert_eq!(
        download.file_path.as_deref(),
        Some("/downloads/book_one/part_01.mp3")
    );
    assert_eq!(download.downloaded_at, "2026-01-15 10:00:00");

    let setting = data
        .app_settings
        .iter()
        .find(|row| row.key == "API_ID")
        .expect("app_settings API_ID");
    assert_eq!(setting.value, "1234567");
    assert_eq!(setting.updated_at, "2026-01-14 08:00:00");

    let state = data
        .channel_state
        .iter()
        .find(|row| row.channel_id == -1001234567890)
        .expect("channel_state @audio_books");
    assert_eq!(state.channel_ref.as_deref(), Some("@audio_books"));
    assert_eq!(state.channel_title.as_deref(), Some("Audio Books"));
    assert_eq!(
        state.download_folder.as_deref(),
        Some("downloads/audio_books")
    );
    assert_eq!(state.last_message_id, 102);
    assert_eq!(
        state.last_file_path.as_deref(),
        Some("/downloads/book_one/part_02.mp3")
    );
    assert_eq!(state.updated_at, "2026-01-15 10:05:30");

    let upload = data
        .remote_uploads
        .iter()
        .find(|row| row.transport == "SFTP")
        .expect("remote_uploads SFTP");
    assert_eq!(upload.channel_id, -1001234567890);
    assert_eq!(upload.message_id, 101);
    assert_eq!(
        upload.remote_path.as_deref(),
        Some("/sftp/audio_books/part_01.mp3")
    );
    assert_eq!(upload.uploaded_at, "2026-01-15 10:10:00");

    let meta = data
        .local_file_meta
        .iter()
        .find(|row| row.message_id == 101)
        .expect("local_file_meta 101");
    assert_eq!(meta.channel_id, -1001234567890);
    assert_eq!(meta.file_path, "/downloads/book_one/part_01.mp3");
    assert_eq!(meta.file_size, 52_428_800);
    assert_eq!(meta.file_mtime, 1_768_471_200.25);
    assert_eq!(meta.file_sha256, "a".repeat(64));
    assert_eq!(meta.updated_at, "2026-01-15 10:00:00");

    let pref = data
        .channel_preferences
        .iter()
        .find(|row| row.channel_ref == "@audio_books")
        .expect("channel_preferences @audio_books");
    assert_eq!(pref.channel_id, Some(-1001234567890));
    assert_eq!(pref.channel_title.as_deref(), Some("Audio Books"));
    assert_eq!(pref.check_new, 1);
    assert_eq!(pref.auto_download, 1);
    assert_eq!(pref.auto_sftp, 1);
    assert_eq!(pref.auto_ftps, 0);
    assert_eq!(pref.cleanup_local, 1);
    assert_eq!(pref.last_checked_at.as_deref(), Some("2026-01-15 10:05:30"));
    assert_eq!(pref.has_new_audio, 0);
    assert_eq!(pref.latest_audio_id, 102);
    assert_eq!(pref.last_error.as_deref(), Some(""));
    assert_eq!(pref.updated_at, "2026-01-15 10:05:30");

    let pref2 = data
        .channel_preferences
        .iter()
        .find(|row| row.channel_ref == "@night_reads")
        .expect("channel_preferences @night_reads");
    assert_eq!(pref2.last_checked_at, None);
    assert_eq!(pref2.has_new_audio, 1);
    assert_eq!(pref2.last_error.as_deref(), Some("timed out"));

    let cache = data
        .remote_listing_cache
        .iter()
        .find(|row| row.transport == "SFTP")
        .expect("remote_listing_cache SFTP");
    assert_eq!(cache.channel_ref, "@audio_books");
    assert_eq!(cache.file_name, "part_01.mp3");
    assert_eq!(cache.remote_path, "/sftp/audio_books/part_01.mp3");
    assert_eq!(cache.item_type.as_deref(), Some("file"));
    assert_eq!(cache.item_size.as_deref(), Some("52428800"));
    assert_eq!(cache.updated_at, "2026-01-15 10:10:00");
}

#[test]
fn migrate_read_missing_table_error_names_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = writable_copy(&dir);
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("DROP TABLE app_settings;").unwrap();
    }

    let err = read_legacy(&path).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("app_settings"),
        "error should name the missing table, got: {msg}"
    );
}

#[test]
fn migrate_read_missing_optional_tables_are_empty() {
    // Older 1.x databases predate remote_uploads, local_file_meta,
    // channel_preferences and remote_listing_cache. They must read as empty
    // instead of aborting the migration.
    let dir = tempfile::tempdir().unwrap();
    let path = writable_copy(&dir);
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "DROP TABLE remote_uploads;\n\
             DROP TABLE local_file_meta;\n\
             DROP TABLE channel_preferences;\n\
             DROP TABLE remote_listing_cache;",
        )
        .unwrap();
    }

    let data = read_legacy(&path).unwrap();
    assert_eq!(data.downloads.len(), 2);
    assert_eq!(data.app_settings.len(), 2);
    assert_eq!(data.channel_state.len(), 2);
    assert!(data.remote_uploads.is_empty());
    assert!(data.local_file_meta.is_empty());
    assert!(data.channel_preferences.is_empty());
    assert!(data.remote_listing_cache.is_empty());
}

#[test]
fn migrate_read_ignores_unknown_extra_column() {
    let dir = tempfile::tempdir().unwrap();
    let path = writable_copy(&dir);
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "ALTER TABLE downloads ADD COLUMN unexpected_extra TEXT;\n\
             UPDATE downloads SET unexpected_extra = 'ignored';",
        )
        .unwrap();
    }

    let data = read_legacy(&path).unwrap();
    assert_eq!(data.downloads.len(), 2);
    assert_eq!(
        data.downloads[0].file_path.as_deref(),
        Some("/downloads/book_one/part_01.mp3")
    );
}

#[test]
fn migrate_read_missing_required_column_error_names_table_and_column() {
    let dir = tempfile::tempdir().unwrap();
    let path = writable_copy(&dir);
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("ALTER TABLE local_file_meta DROP COLUMN file_sha256;")
            .unwrap();
    }

    let err = read_legacy(&path).unwrap_err();
    let msg = format!("{err:#}");
    assert!(
        msg.contains("local_file_meta"),
        "error should name the table, got: {msg}"
    );
    assert!(
        msg.contains("file_sha256"),
        "error should name the missing column, got: {msg}"
    );
}

#[test]
fn migrate_read_missing_file_error_names_path() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("nope.sqlite3");

    let err = read_legacy(&missing).unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("nope.sqlite3"), "got: {msg}");
    assert!(!missing.exists(), "read-only open must not create the file");
}
