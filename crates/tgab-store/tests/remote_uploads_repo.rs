//! Repository tests for `remote_uploads` (`RemoteUploadsRepo`).
//!
//! Each test gets its own throw-away schema via `TestDb`, so tests run in parallel against the
//! PostgreSQL at `TEST_DATABASE_URL`.

use tgab_store::remote_uploads_repo::RemoteUploadsRepo;
use tgab_store::test_support::TestDb;

#[tokio::test]
async fn record_and_exists_roundtrip() {
    let test_db = TestDb::new().await;
    let repo = RemoteUploadsRepo::new(test_db.db());

    assert!(
        !repo
            .exists(1, 10, Some("sftp"))
            .await
            .expect("exists before record")
    );
    assert!(
        !repo
            .exists(1, 10, None)
            .await
            .expect("exists any transport before record")
    );

    repo.record(1, 10, "sftp", "/remote/a.ogg")
        .await
        .expect("record upload");

    assert!(
        repo.exists(1, 10, Some("sftp"))
            .await
            .expect("exists after record")
    );
    assert!(
        !repo
            .exists(1, 10, Some("ftps"))
            .await
            .expect("exists for other transport")
    );
    // `None` matches any transport, mirroring legacy `is_remote_uploaded(channel_id, message_id)`.
    assert!(
        repo.exists(1, 10, None)
            .await
            .expect("exists any transport after record")
    );
    // Different channel or message is independent.
    assert!(!repo.exists(2, 10, None).await.expect("other channel"));
    assert!(!repo.exists(1, 11, None).await.expect("other message"));
}

#[tokio::test]
async fn primary_key_includes_transport_so_sftp_and_ftps_coexist() {
    let test_db = TestDb::new().await;
    let repo = RemoteUploadsRepo::new(test_db.db());

    repo.record(7, 42, "sftp", "/sftp/books/a.ogg")
        .await
        .expect("record sftp");
    repo.record(7, 42, "ftps", "/ftps/books/a.ogg")
        .await
        .expect("record ftps");

    assert!(repo.exists(7, 42, Some("sftp")).await.expect("exists sftp"));
    assert!(repo.exists(7, 42, Some("ftps")).await.expect("exists ftps"));

    let rows = repo.list(7).await.expect("list channel 7");
    assert_eq!(rows.len(), 2, "sftp and ftps rows must coexist");

    let sftp = rows
        .iter()
        .find(|row| row.transport == "sftp")
        .expect("sftp row present");
    assert_eq!(sftp.channel_id, 7);
    assert_eq!(sftp.message_id, 42);
    assert_eq!(sftp.remote_path.as_deref(), Some("/sftp/books/a.ogg"));

    let ftps = rows
        .iter()
        .find(|row| row.transport == "ftps")
        .expect("ftps row present");
    assert_eq!(ftps.remote_path.as_deref(), Some("/ftps/books/a.ogg"));
}

#[tokio::test]
async fn re_record_updates_path_without_duplicating_row() {
    let test_db = TestDb::new().await;
    let repo = RemoteUploadsRepo::new(test_db.db());

    repo.record(3, 5, "sftp", "/remote/old.ogg")
        .await
        .expect("first record");
    let first = repo.list(3).await.expect("list after first record");
    assert_eq!(first.len(), 1);
    let first_uploaded_at = first[0].uploaded_at;

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    repo.record(3, 5, "sftp", "/remote/new.ogg")
        .await
        .expect("re-record");

    let rows = repo.list(3).await.expect("list after re-record");
    assert_eq!(rows.len(), 1, "re-record must upsert, not duplicate");
    assert_eq!(rows[0].remote_path.as_deref(), Some("/remote/new.ogg"));
    assert!(
        rows[0].uploaded_at >= first_uploaded_at,
        "re-record must refresh uploaded_at"
    );

    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM remote_uploads WHERE channel_id = 3")
        .fetch_one(test_db.pool())
        .await
        .expect("count rows");
    assert_eq!(count, 1);
}

#[tokio::test]
async fn list_returns_only_channel_rows_ordered_by_message_and_transport() {
    let test_db = TestDb::new().await;
    let repo = RemoteUploadsRepo::new(test_db.db());

    repo.record(9, 30, "sftp", "/r/30-sftp.ogg")
        .await
        .expect("record 30 sftp");
    repo.record(9, 10, "ftps", "/r/10-ftps.ogg")
        .await
        .expect("record 10 ftps");
    repo.record(9, 10, "sftp", "/r/10-sftp.ogg")
        .await
        .expect("record 10 sftp");
    repo.record(10, 5, "sftp", "/r/other-channel.ogg")
        .await
        .expect("record other channel");

    let rows = repo.list(9).await.expect("list channel 9");
    let keys: Vec<(i64, &str)> = rows
        .iter()
        .map(|row| (row.message_id, row.transport.as_str()))
        .collect();
    assert_eq!(keys, [(10, "ftps"), (10, "sftp"), (30, "sftp")]);

    let empty = repo.list(999).await.expect("list empty channel");
    assert!(empty.is_empty());
}
