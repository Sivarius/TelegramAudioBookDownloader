//! Repository tests for the `downloads` table (`DownloadsRepo`).
//!
//! Each test gets its own throw-away schema via `TestDb`, so tests run in parallel against the
//! PostgreSQL at `TEST_DATABASE_URL`.

use tgab_store::downloads_repo::DownloadsRepo;
use tgab_store::test_support::TestDb;

#[tokio::test]
async fn insert_once_then_second_insert_upserts_without_duplicate() {
    let test_db = TestDb::new().await;
    let repo = DownloadsRepo::new(test_db.db());

    repo.mark_downloaded(1001, 42, "/downloads/book/01.ogg")
        .await
        .expect("first mark_downloaded");
    repo.mark_downloaded(1001, 42, "/downloads/book/01-renamed.ogg")
        .await
        .expect("second mark_downloaded");

    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT message_id FROM downloads WHERE channel_id = 1001 ORDER BY message_id",
    )
    .fetch_all(test_db.pool())
    .await
    .expect("select downloads");
    assert_eq!(ids, vec![42], "upsert must not create duplicate rows");

    let path = repo
        .get_downloaded_file_path(1001, 42)
        .await
        .expect("get_downloaded_file_path");
    assert_eq!(path, "/downloads/book/01-renamed.ogg");

    let rows = repo.list_for_channel(1001).await.expect("list_for_channel");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].file_path.as_deref(),
        Some("/downloads/book/01-renamed.ogg")
    );
}

#[tokio::test]
async fn is_downloaded_false_until_marked_and_scoped_to_channel() {
    let test_db = TestDb::new().await;
    let repo = DownloadsRepo::new(test_db.db());

    assert!(
        !repo.is_downloaded(1001, 7).await.expect("missing lookup"),
        "unmarked message must not be reported as downloaded"
    );

    repo.mark_downloaded(1001, 7, "/downloads/a.ogg")
        .await
        .expect("mark_downloaded");

    assert!(repo.is_downloaded(1001, 7).await.expect("marked lookup"));
    assert!(
        !repo
            .is_downloaded(1002, 7)
            .await
            .expect("other channel lookup"),
        "downloads are keyed by (channel_id, message_id)"
    );
    assert!(
        !repo
            .is_downloaded(1001, 8)
            .await
            .expect("other message lookup"),
        "downloads are keyed by (channel_id, message_id)"
    );
}

#[tokio::test]
async fn list_for_channel_orders_by_message_id_and_filters_channel() {
    let test_db = TestDb::new().await;
    let repo = DownloadsRepo::new(test_db.db());

    // Insert out of order, plus rows for another channel.
    repo.mark_downloaded(1001, 30, "/d/30.ogg")
        .await
        .expect("mark 30");
    repo.mark_downloaded(1001, 10, "/d/10.ogg")
        .await
        .expect("mark 10");
    repo.mark_downloaded(1001, 20, "/d/20.ogg")
        .await
        .expect("mark 20");
    repo.mark_downloaded(2002, 15, "/other/15.ogg")
        .await
        .expect("mark other channel");

    let rows = repo.list_for_channel(1001).await.expect("list_for_channel");
    let message_ids: Vec<i64> = rows.iter().map(|row| row.message_id).collect();
    assert_eq!(message_ids, vec![10, 20, 30], "ordered by message_id ASC");

    let paths: Vec<&str> = rows
        .iter()
        .map(|row| row.file_path.as_deref().unwrap_or(""))
        .collect();
    assert_eq!(paths, vec!["/d/10.ogg", "/d/20.ogg", "/d/30.ogg"]);

    assert!(
        repo.list_for_channel(9999)
            .await
            .expect("empty channel")
            .is_empty()
    );
}

#[tokio::test]
async fn get_downloaded_file_path_is_empty_for_missing_message() {
    let test_db = TestDb::new().await;
    let repo = DownloadsRepo::new(test_db.db());

    let missing = repo
        .get_downloaded_file_path(1001, 1)
        .await
        .expect("missing path lookup");
    assert_eq!(missing, "");
}

#[tokio::test]
async fn unmark_downloaded_removes_only_the_target_row() {
    let test_db = TestDb::new().await;
    let repo = DownloadsRepo::new(test_db.db());

    repo.mark_downloaded(1001, 1, "/d/1.ogg")
        .await
        .expect("mark 1");
    repo.mark_downloaded(1001, 2, "/d/2.ogg")
        .await
        .expect("mark 2");

    repo.unmark_downloaded(1001, 1).await.expect("unmark 1");

    assert!(!repo.is_downloaded(1001, 1).await.expect("check 1"));
    assert!(repo.is_downloaded(1001, 2).await.expect("check 2"));

    // Unmarking a missing row is a no-op, not an error.
    repo.unmark_downloaded(1001, 1)
        .await
        .expect("unmark missing row");
}

#[tokio::test]
async fn find_by_file_path_locates_record_and_ignores_blank_paths() {
    let test_db = TestDb::new().await;
    let repo = DownloadsRepo::new(test_db.db());

    repo.mark_downloaded(1001, 55, "/downloads/book/05.ogg")
        .await
        .expect("mark_downloaded");

    let found = repo
        .find_by_file_path("/downloads/book/05.ogg")
        .await
        .expect("find existing")
        .expect("record must exist for a stored path");
    assert_eq!(found.channel_id, 1001);
    assert_eq!(found.message_id, 55);

    // Legacy trims the lookup key.
    let found_trimmed = repo
        .find_by_file_path("  /downloads/book/05.ogg  ")
        .await
        .expect("find trimmed")
        .expect("trimmed lookup must match");
    assert_eq!(found_trimmed.message_id, 55);

    assert!(
        repo.find_by_file_path("/downloads/nope.ogg")
            .await
            .expect("find missing")
            .is_none()
    );
    assert!(
        repo.find_by_file_path("   ")
            .await
            .expect("find blank")
            .is_none()
    );
}
