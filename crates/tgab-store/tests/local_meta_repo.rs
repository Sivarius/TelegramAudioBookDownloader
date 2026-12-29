//! Repository tests for the `local_file_meta` table (`LocalMetaRepo`).
//!
//! Each test gets its own throw-away schema via `TestDb`, so tests run in parallel against the
//! PostgreSQL at `TEST_DATABASE_URL`.

use tgab_store::local_meta_repo::LocalMetaRepo;
use tgab_store::test_support::TestDb;

#[tokio::test]
async fn upsert_and_find_by_path_roundtrip() {
    let test_db = TestDb::new().await;
    let repo = LocalMetaRepo::new(test_db.db());

    repo.upsert(
        1001,
        10,
        "/downloads/a.mp3",
        1024,
        1234567890.5,
        "sha256abc",
    )
    .await
    .expect("upsert local file meta");

    let meta = repo
        .find_by_path(1001, "/downloads/a.mp3")
        .await
        .expect("find_by_path")
        .expect("row must exist for the stored path");
    assert_eq!(meta.channel_id, 1001);
    assert_eq!(meta.message_id, 10);
    assert_eq!(meta.file_path, "/downloads/a.mp3");
    assert_eq!(meta.file_size, 1024);
    assert_eq!(meta.file_mtime, 1234567890.5);
    assert_eq!(meta.file_sha256, "sha256abc");
}

#[tokio::test]
async fn pk_includes_file_path_so_two_paths_for_one_message_coexist() {
    let test_db = TestDb::new().await;
    let repo = LocalMetaRepo::new(test_db.db());

    repo.upsert(1001, 10, "/downloads/a.mp3", 100, 1.0, "sha-a")
        .await
        .expect("first path");
    repo.upsert(1001, 10, "/downloads/b.mp3", 200, 2.0, "sha-b")
        .await
        .expect("second path");

    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM local_file_meta WHERE channel_id = 1001 AND message_id = 10",
    )
    .fetch_one(test_db.pool())
    .await
    .expect("count rows");
    assert_eq!(count, 2, "PK is (channel_id, message_id, file_path)");

    let a = repo
        .find_by_path(1001, "/downloads/a.mp3")
        .await
        .expect("find a")
        .expect("path a exists");
    assert_eq!(a.file_sha256, "sha-a");
    let b = repo
        .find_by_path(1001, "/downloads/b.mp3")
        .await
        .expect("find b")
        .expect("path b exists");
    assert_eq!(b.file_sha256, "sha-b");
}

#[tokio::test]
async fn reupsert_same_path_updates_sha_without_duplicate() {
    let test_db = TestDb::new().await;
    let repo = LocalMetaRepo::new(test_db.db());

    repo.upsert(1001, 10, "/downloads/a.mp3", 1024, 1.5, "sha-old")
        .await
        .expect("initial upsert");
    repo.upsert(1001, 10, "/downloads/a.mp3", 2048, 2.5, "sha-new")
        .await
        .expect("re-upsert");

    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM local_file_meta WHERE file_path = '/downloads/a.mp3'",
    )
    .fetch_one(test_db.pool())
    .await
    .expect("count rows");
    assert_eq!(count, 1, "re-upsert must not create a duplicate row");

    let meta = repo
        .find_by_path(1001, "/downloads/a.mp3")
        .await
        .expect("find after re-upsert")
        .expect("row exists");
    assert_eq!(meta.file_sha256, "sha-new");
    assert_eq!(meta.file_size, 2048);
    assert_eq!(meta.file_mtime, 2.5);
}

#[tokio::test]
async fn list_returns_channel_rows_ordered_and_scoped() {
    let test_db = TestDb::new().await;
    let repo = LocalMetaRepo::new(test_db.db());

    repo.upsert(1001, 30, "/d/30.mp3", 30, 0.0, "s30")
        .await
        .expect("upsert 30");
    repo.upsert(1001, 10, "/d/10.mp3", 10, 0.0, "s10")
        .await
        .expect("upsert 10");
    repo.upsert(1001, 20, "/d/20a.mp3", 20, 0.0, "s20a")
        .await
        .expect("upsert 20a");
    repo.upsert(1001, 20, "/d/20b.mp3", 21, 0.0, "s20b")
        .await
        .expect("upsert 20b");
    repo.upsert(2002, 15, "/other/15.mp3", 15, 0.0, "s15")
        .await
        .expect("upsert other channel");

    let rows = repo.list(1001).await.expect("list channel");
    let keys: Vec<(i64, &str)> = rows
        .iter()
        .map(|row| (row.message_id, row.file_path.as_str()))
        .collect();
    assert_eq!(
        keys,
        vec![
            (10, "/d/10.mp3"),
            (20, "/d/20a.mp3"),
            (20, "/d/20b.mp3"),
            (30, "/d/30.mp3"),
        ],
        "ordered by message_id ASC, file_path ASC and filtered by channel"
    );

    assert!(repo.list(9999).await.expect("empty channel").is_empty());
}

#[tokio::test]
async fn find_by_path_is_channel_scoped_trimmed_and_none_for_missing() {
    let test_db = TestDb::new().await;
    let repo = LocalMetaRepo::new(test_db.db());

    repo.upsert(1001, 10, "/d/a.mp3", 1, 0.0, "sha")
        .await
        .expect("upsert");

    // Legacy trims the lookup key.
    let found = repo
        .find_by_path(1001, "  /d/a.mp3  ")
        .await
        .expect("find trimmed")
        .expect("trimmed lookup must match");
    assert_eq!(found.message_id, 10);

    assert!(
        repo.find_by_path(2002, "/d/a.mp3")
            .await
            .expect("other channel lookup")
            .is_none(),
        "lookup is scoped to channel_id"
    );
    assert!(
        repo.find_by_path(1001, "/d/missing.mp3")
            .await
            .expect("missing path lookup")
            .is_none()
    );
    assert!(
        repo.find_by_path(1001, "   ")
            .await
            .expect("blank path lookup")
            .is_none(),
        "blank lookup must not match anything"
    );
}
