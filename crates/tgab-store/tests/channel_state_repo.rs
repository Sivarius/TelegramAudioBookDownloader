//! Repository tests for `channel_state` (`ChannelStateRepo`).
//!
//! Each test gets its own throw-away schema via `TestDb`, so tests run in parallel against the
//! PostgreSQL at `TEST_DATABASE_URL`.

use tgab_store::channel_state_repo::ChannelStateRepo;
use tgab_store::models::ChannelStateRow;
use tgab_store::test_support::TestDb;

/// Builds a row skeleton with DB-provided timestamp and zeroed progress columns, so tests can
/// override only the fields they care about (`ChannelStateRow { channel_title: ..., ..row }`).
async fn row_template(test_db: &TestDb, channel_id: i64) -> ChannelStateRow {
    sqlx::query_as(
        "SELECT $1::bigint AS channel_id, NULL::text AS channel_ref, \
         NULL::text AS channel_title, NULL::text AS download_folder, \
         0::bigint AS last_message_id, NULL::text AS last_file_path, \
         now() AS updated_at",
    )
    .bind(channel_id)
    .fetch_one(test_db.pool())
    .await
    .expect("fetch template row")
}

fn sample_row(template: ChannelStateRow) -> ChannelStateRow {
    ChannelStateRow {
        channel_id: 123,
        channel_ref: Some("@test".to_owned()),
        channel_title: Some("Test Channel".to_owned()),
        download_folder: Some("/dl".to_owned()),
        last_message_id: 50,
        last_file_path: Some("/dl/file.mp3".to_owned()),
        ..template
    }
}

#[tokio::test]
async fn get_missing_returns_none() {
    let test_db = TestDb::new().await;
    let repo = ChannelStateRepo::new(test_db.db());

    let state = repo.get(999).await.expect("get missing channel");
    assert_eq!(state, None);
}

#[tokio::test]
async fn upsert_inserts_row() {
    let test_db = TestDb::new().await;
    let repo = ChannelStateRepo::new(test_db.db());

    let row = sample_row(row_template(&test_db, 123).await);
    repo.upsert(&row).await.expect("upsert insert");

    let state = repo
        .get(123)
        .await
        .expect("get inserted channel")
        .expect("row exists");
    assert_eq!(state.channel_id, 123);
    assert_eq!(state.channel_ref.as_deref(), Some("@test"));
    assert_eq!(state.channel_title.as_deref(), Some("Test Channel"));
    assert_eq!(state.download_folder.as_deref(), Some("/dl"));
    assert_eq!(state.last_message_id, 50);
    assert_eq!(state.last_file_path.as_deref(), Some("/dl/file.mp3"));
}

#[tokio::test]
async fn upsert_updates_title_and_folder_preserving_unchanged_last_message() {
    let test_db = TestDb::new().await;
    let repo = ChannelStateRepo::new(test_db.db());

    let original = sample_row(row_template(&test_db, 123).await);
    repo.upsert(&original).await.expect("initial upsert");

    // Same last_message_id (unchanged): metadata must be overwritten, progress preserved.
    let updated = ChannelStateRow {
        channel_ref: Some("@test_renamed".to_owned()),
        channel_title: Some("Renamed Channel".to_owned()),
        download_folder: Some("/dl/new".to_owned()),
        ..original.clone()
    };
    repo.upsert(&updated).await.expect("metadata upsert");

    let state = repo
        .get(123)
        .await
        .expect("get after metadata update")
        .expect("row exists");
    assert_eq!(state.channel_ref.as_deref(), Some("@test_renamed"));
    assert_eq!(state.channel_title.as_deref(), Some("Renamed Channel"));
    assert_eq!(state.download_folder.as_deref(), Some("/dl/new"));
    assert_eq!(state.last_message_id, 50, "unchanged last_message_id stays");
    assert_eq!(
        state.last_file_path.as_deref(),
        Some("/dl/file.mp3"),
        "unchanged last_message_id keeps the stored last_file_path"
    );

    // A stale (smaller) last_message_id must never regress progress either.
    let stale = ChannelStateRow {
        channel_title: Some("Renamed Again".to_owned()),
        last_message_id: 30,
        last_file_path: Some("/dl/old.mp3".to_owned()),
        ..original.clone()
    };
    repo.upsert(&stale).await.expect("stale upsert");

    let state = repo
        .get(123)
        .await
        .expect("get after stale update")
        .expect("row exists");
    assert_eq!(state.channel_title.as_deref(), Some("Renamed Again"));
    assert_eq!(state.last_message_id, 50, "stale id must not regress");
    assert_eq!(state.last_file_path.as_deref(), Some("/dl/file.mp3"));

    // Exactly one row exists for the channel.
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM channel_state WHERE channel_id = 123")
            .fetch_one(test_db.pool())
            .await
            .expect("count rows");
    assert_eq!(count, 1);
}

#[tokio::test]
async fn upsert_advances_last_message_and_file_path() {
    let test_db = TestDb::new().await;
    let repo = ChannelStateRepo::new(test_db.db());

    let original = sample_row(row_template(&test_db, 123).await);
    repo.upsert(&original).await.expect("initial upsert");

    let advanced = ChannelStateRow {
        last_message_id: 80,
        last_file_path: Some("/dl/file80.mp3".to_owned()),
        ..original.clone()
    };
    repo.upsert(&advanced).await.expect("advanced upsert");

    let state = repo
        .get(123)
        .await
        .expect("get after advance")
        .expect("row exists");
    assert_eq!(state.last_message_id, 80);
    assert_eq!(state.last_file_path.as_deref(), Some("/dl/file80.mp3"));
}

#[tokio::test]
async fn update_last_message_advances_and_ignores_stale_values() {
    let test_db = TestDb::new().await;
    let repo = ChannelStateRepo::new(test_db.db());

    let original = sample_row(row_template(&test_db, 123).await);
    repo.upsert(&original).await.expect("initial upsert");

    repo.update_last_message(123, 75, Some("/dl/m75.mp3"))
        .await
        .expect("advance last message");
    let state = repo.get(123).await.expect("get").expect("row exists");
    assert_eq!(state.last_message_id, 75);
    assert_eq!(state.last_file_path.as_deref(), Some("/dl/m75.mp3"));
    // Metadata untouched by progress updates.
    assert_eq!(state.channel_title.as_deref(), Some("Test Channel"));

    repo.update_last_message(123, 20, Some("/dl/stale.mp3"))
        .await
        .expect("stale update is a no-op");
    let state = repo.get(123).await.expect("get").expect("row exists");
    assert_eq!(state.last_message_id, 75, "stale id must not regress");
    assert_eq!(state.last_file_path.as_deref(), Some("/dl/m75.mp3"));

    // Updating a channel without a state row is a no-op, not an error.
    repo.update_last_message(404, 10, Some("/dl/none.mp3"))
        .await
        .expect("update missing channel");
    assert_eq!(repo.get(404).await.expect("get missing"), None);
}

#[tokio::test]
async fn list_returns_rows_ordered_by_channel_id() {
    let test_db = TestDb::new().await;
    let repo = ChannelStateRepo::new(test_db.db());

    for channel_id in [30_i64, 10, 20] {
        let template = row_template(&test_db, channel_id).await;
        let row = ChannelStateRow {
            channel_ref: Some(format!("@ch{channel_id}")),
            channel_title: Some(format!("Channel {channel_id}")),
            download_folder: Some(format!("/dl/{channel_id}")),
            last_message_id: channel_id,
            ..template
        };
        repo.upsert(&row).await.expect("upsert channel");
    }

    let states = repo.list().await.expect("list channel states");
    let ids: Vec<i64> = states.iter().map(|row| row.channel_id).collect();
    assert_eq!(ids, [10, 20, 30], "list() must be ordered by channel_id");
    assert_eq!(states[0].channel_title.as_deref(), Some("Channel 10"));
    assert_eq!(states[2].last_message_id, 30);
}
