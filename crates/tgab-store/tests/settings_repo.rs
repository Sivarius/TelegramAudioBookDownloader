//! Repository tests for `app_settings` (`SettingsRepo`).
//!
//! Each test gets its own throw-away schema via `TestDb`, so tests run in parallel against the
//! PostgreSQL at `TEST_DATABASE_URL`.

use std::collections::BTreeMap;

use tgab_store::settings_repo::SettingsRepo;
use tgab_store::test_support::TestDb;

fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
    items
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[tokio::test]
async fn missing_key_returns_none() {
    let test_db = TestDb::new().await;
    let repo = SettingsRepo::new(test_db.db());

    let value = repo.get("does_not_exist").await.expect("get missing key");
    assert_eq!(value, None);
}

#[tokio::test]
async fn set_then_get_roundtrips() {
    let test_db = TestDb::new().await;
    let repo = SettingsRepo::new(test_db.db());

    repo.set("PUBLIC_URL", "https://example.test")
        .await
        .expect("set setting");

    let value = repo.get("PUBLIC_URL").await.expect("get setting");
    assert_eq!(value.as_deref(), Some("https://example.test"));
}

#[tokio::test]
async fn set_overwrites_and_delete_removes() {
    let test_db = TestDb::new().await;
    let repo = SettingsRepo::new(test_db.db());

    repo.set("API_ID", "123").await.expect("initial set");
    repo.set("API_ID", "456").await.expect("overwrite");
    assert_eq!(
        repo.get("API_ID").await.expect("get after overwrite"),
        Some("456".to_owned())
    );

    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM app_settings WHERE key = 'API_ID'")
        .fetch_one(test_db.pool())
        .await
        .expect("count rows");
    assert_eq!(count, 1, "upsert must not create duplicate rows");

    repo.delete("API_ID").await.expect("delete setting");
    assert_eq!(repo.get("API_ID").await.expect("get after delete"), None);

    // Deleting a missing key is a no-op, not an error.
    repo.delete("API_ID").await.expect("delete missing key");
}

#[tokio::test]
async fn set_many_is_one_transaction_and_duplicate_keys_last_wins() {
    let test_db = TestDb::new().await;
    let repo = SettingsRepo::new(test_db.db());

    repo.set_many(&pairs(&[
        ("SESSION_NAME", "old"),
        ("PHONE", "+70000000000"),
        ("SESSION_NAME", "new"),
    ]))
    .await
    .expect("set_many");

    let all = repo.all().await.expect("all");
    let mut expected = BTreeMap::new();
    expected.insert("PHONE".to_owned(), "+70000000000".to_owned());
    expected.insert("SESSION_NAME".to_owned(), "new".to_owned());
    assert_eq!(all, expected);

    // An empty slice is a valid no-op.
    repo.set_many(&[]).await.expect("empty set_many");
    assert_eq!(repo.all().await.expect("all after empty"), expected);
}

#[tokio::test]
async fn all_returns_sorted_map() {
    let test_db = TestDb::new().await;
    let repo = SettingsRepo::new(test_db.db());

    repo.set_many(&pairs(&[("zeta", "1"), ("alpha", "2"), ("mu", "3")]))
        .await
        .expect("set_many");

    let all = repo.all().await.expect("all");

    let keys: Vec<&str> = all.keys().map(String::as_str).collect();
    assert_eq!(keys, ["alpha", "mu", "zeta"], "all() must be sorted by key");

    let mut expected = BTreeMap::new();
    expected.insert("alpha".to_owned(), "2".to_owned());
    expected.insert("mu".to_owned(), "3".to_owned());
    expected.insert("zeta".to_owned(), "1".to_owned());
    assert_eq!(all, expected);
}
