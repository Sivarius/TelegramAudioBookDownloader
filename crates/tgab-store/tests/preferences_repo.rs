//! Repository tests for `channel_preferences` (`PreferencesRepo`).
//!
//! Each test gets its own throw-away schema via `TestDb`, so tests run in parallel against the
//! PostgreSQL at `TEST_DATABASE_URL`.

use tgab_store::preferences_repo::{PreferenceFlags, PreferencesRepo};
use tgab_store::test_support::TestDb;

fn flags(
    check_new: bool,
    auto_download: bool,
    auto_sftp: bool,
    auto_ftps: bool,
    cleanup_local: bool,
) -> PreferenceFlags {
    PreferenceFlags {
        check_new,
        auto_download,
        auto_sftp,
        auto_ftps,
        cleanup_local,
    }
}

#[tokio::test]
async fn get_missing_or_blank_ref_returns_none() {
    let test_db = TestDb::new().await;
    let repo = PreferencesRepo::new(test_db.db());

    assert_eq!(repo.get("missing").await.expect("get missing"), None);
    assert_eq!(repo.get("   ").await.expect("get blank"), None);
    assert_eq!(
        repo.get("  missing  ").await.expect("get padded"),
        None,
        "refs are trimmed before lookup"
    );
}

#[tokio::test]
async fn ensure_inserts_defaults_all_false_and_zero() {
    let test_db = TestDb::new().await;
    let repo = PreferencesRepo::new(test_db.db());

    repo.ensure(-1001234, "  @book_channel  ", "Book Channel")
        .await
        .expect("ensure");

    let row = repo
        .get("@book_channel")
        .await
        .expect("get after ensure")
        .expect("row exists");
    assert_eq!(row.channel_ref, "@book_channel", "ref is trimmed");
    assert_eq!(row.channel_id, Some(-1001234));
    assert_eq!(row.channel_title.as_deref(), Some("Book Channel"));
    assert!(!row.check_new);
    assert!(!row.auto_download);
    assert!(!row.auto_sftp);
    assert!(!row.auto_ftps);
    assert!(!row.cleanup_local);
    assert!(!row.has_new_audio);
    assert_eq!(row.latest_audio_id, 0);
    assert_eq!(row.last_checked_at, None);
    assert!(row.last_error.is_none());
}

#[tokio::test]
async fn ensure_updates_id_and_preserves_title_when_new_title_blank() {
    let test_db = TestDb::new().await;
    let repo = PreferencesRepo::new(test_db.db());

    repo.ensure(1, "@ref", "Old Title").await.expect("ensure");
    repo.upsert_pref("@ref", 1, "Old Title", flags(true, true, true, true, true))
        .await
        .expect("upsert flags");

    repo.ensure(2, "@ref", "")
        .await
        .expect("ensure blank title");

    let row = repo.get("@ref").await.expect("get").expect("row exists");
    assert_eq!(row.channel_id, Some(2), "channel_id is updated");
    assert_eq!(
        row.channel_title.as_deref(),
        Some("Old Title"),
        "blank title must not clobber the stored title"
    );
    // ensure never touches the flag columns.
    assert!(row.check_new);
    assert!(row.auto_download);
    assert!(row.auto_sftp);
    assert!(row.auto_ftps);
    assert!(row.cleanup_local);
}

#[tokio::test]
async fn upsert_pref_inserts_and_updates_flags_without_duplicate_rows() {
    let test_db = TestDb::new().await;
    let repo = PreferencesRepo::new(test_db.db());

    repo.upsert_pref(
        "@books",
        100,
        "Books",
        flags(true, false, false, false, false),
    )
    .await
    .expect("insert pref");

    let row = repo.get("@books").await.expect("get").expect("row exists");
    assert_eq!(row.channel_id, Some(100));
    assert_eq!(row.channel_title.as_deref(), Some("Books"));
    assert!(row.check_new);
    assert!(!row.auto_download);
    assert!(!row.auto_sftp);
    assert!(!row.auto_ftps);
    assert!(!row.cleanup_local);

    repo.upsert_pref(
        "  @books  ",
        200,
        "Books Renamed",
        flags(false, true, true, true, true),
    )
    .await
    .expect("update pref");

    let row = repo.get("@books").await.expect("get").expect("row exists");
    assert_eq!(row.channel_ref, "@books");
    assert_eq!(row.channel_id, Some(200));
    assert_eq!(row.channel_title.as_deref(), Some("Books Renamed"));
    assert!(!row.check_new);
    assert!(row.auto_download);
    assert!(row.auto_sftp);
    assert!(row.auto_ftps);
    assert!(row.cleanup_local);

    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM channel_preferences")
        .fetch_one(test_db.pool())
        .await
        .expect("count rows");
    assert_eq!(count, 1, "upsert must not create duplicate rows");

    // A blank title on update keeps the previously stored title.
    repo.upsert_pref("@books", 201, "", flags(false, false, false, false, false))
        .await
        .expect("update blank title");
    let row = repo.get("@books").await.expect("get").expect("row exists");
    assert_eq!(row.channel_id, Some(201));
    assert_eq!(row.channel_title.as_deref(), Some("Books Renamed"));
    assert!(!row.auto_download);
    assert!(!row.cleanup_local);

    // A blank ref is a silent no-op, matching the legacy Python repository.
    repo.upsert_pref("   ", 999, "Nope", flags(true, true, true, true, true))
        .await
        .expect("blank ref no-op");
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM channel_preferences")
        .fetch_one(test_db.pool())
        .await
        .expect("count rows");
    assert_eq!(count, 1);
}

#[tokio::test]
async fn list_orders_by_updated_at_desc() {
    let test_db = TestDb::new().await;
    let repo = PreferencesRepo::new(test_db.db());

    for reference in ["@old", "@mid", "@new"] {
        repo.ensure(1, reference, reference).await.expect("ensure");
    }
    sqlx::query(
        "UPDATE channel_preferences SET updated_at = CASE channel_ref \
         WHEN '@old' THEN '2026-01-01T00:00:00Z'::timestamptz \
         WHEN '@mid' THEN '2026-01-02T00:00:00Z'::timestamptz \
         ELSE '2026-01-03T00:00:00Z'::timestamptz END",
    )
    .execute(test_db.pool())
    .await
    .expect("backdate updated_at");

    let rows = repo.list().await.expect("list");
    let refs: Vec<&str> = rows.iter().map(|row| row.channel_ref.as_str()).collect();
    assert_eq!(refs, ["@new", "@mid", "@old"]);
}

#[tokio::test]
async fn delete_removes_row_and_missing_ref_is_noop() {
    let test_db = TestDb::new().await;
    let repo = PreferencesRepo::new(test_db.db());

    repo.ensure(1, "@gone", "Gone").await.expect("ensure");

    repo.delete("  @gone  ").await.expect("delete");
    assert_eq!(repo.get("@gone").await.expect("get after delete"), None);
    assert!(repo.list().await.expect("list").is_empty());

    // Deleting a missing or blank ref does not error.
    repo.delete("@gone").await.expect("delete missing");
    repo.delete("   ").await.expect("delete blank");
}

#[tokio::test]
async fn mark_checked_sets_status_and_clears_error() {
    let test_db = TestDb::new().await;
    let repo = PreferencesRepo::new(test_db.db());

    repo.ensure(1, "@check", "Check").await.expect("ensure");
    repo.set_error("@check", "connection reset")
        .await
        .expect("set error");

    repo.mark_checked("@check", true, 555)
        .await
        .expect("mark checked");

    let row = repo.get("@check").await.expect("get").expect("row exists");
    assert!(row.has_new_audio);
    assert_eq!(row.latest_audio_id, 555);
    assert_eq!(
        row.last_error.as_deref(),
        Some(""),
        "successful check clears the stored error"
    );
    assert!(
        row.last_checked_at.is_some(),
        "mark_checked stamps last_checked_at"
    );

    // A blank ref is a silent no-op.
    repo.mark_checked("   ", true, 1)
        .await
        .expect("blank no-op");
    let row = repo.get("@check").await.expect("get").expect("row exists");
    assert_eq!(row.latest_audio_id, 555);
}

#[tokio::test]
async fn set_error_records_error_and_resets_audio_status() {
    let test_db = TestDb::new().await;
    let repo = PreferencesRepo::new(test_db.db());

    repo.ensure(1, "@err", "Err").await.expect("ensure");
    repo.mark_checked("@err", true, 777)
        .await
        .expect("mark checked");

    repo.set_error("  @err  ", "flood wait 30s")
        .await
        .expect("set error");

    let row = repo.get("@err").await.expect("get").expect("row exists");
    assert!(!row.has_new_audio);
    assert_eq!(row.latest_audio_id, 0);
    assert_eq!(row.last_error.as_deref(), Some("flood wait 30s"));
    assert!(
        row.last_checked_at.is_some(),
        "set_error stamps last_checked_at like the legacy check-status update"
    );

    // A blank ref is a silent no-op.
    repo.set_error("   ", "ignored").await.expect("blank no-op");
    let row = repo.get("@err").await.expect("get").expect("row exists");
    assert_eq!(row.last_error.as_deref(), Some("flood wait 30s"));
}
