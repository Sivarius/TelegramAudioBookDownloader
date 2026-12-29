//! Harness tests for `tgab_store`: schema-name validation and schema-isolated migrations.
//!
//! Needs a reachable PostgreSQL at `TEST_DATABASE_URL`
//! (default `postgres://tgab:tgab@127.0.0.1:55432/tgab_test`). Every test runs in its own
//! throw-away schema, so the tests pass in parallel.

use tgab_store::db::Db;
use tgab_store::test_support::TestDb;

/// Schema names are interpolated into `SET search_path` and advisory-lock keys, so `Db::connect`
/// must reject anything outside `^[a-z_][a-z0-9_]{0,62}$` before it touches the network.
#[tokio::test]
async fn schema_name_validation_rejects_unsafe_names() {
    // Nothing listens on port 1: if validation did not run first we would see a connect error.
    let unreachable = "postgres://tgab:tgab@127.0.0.1:1/tgab_test";
    let too_long = "a".repeat(64);
    let bad_names: Vec<&str> = vec![
        "public;drop",
        "Public",
        "",
        "1schema",
        "has-dash",
        "drop schema public",
        too_long.as_str(),
    ];

    for bad in bad_names {
        let err = Db::connect(unreachable, bad)
            .await
            .expect_err("Db::connect must reject an unsafe schema name");
        let message = format!("{err:#}");
        assert!(
            message.contains("invalid schema name"),
            "expected a schema validation error for {bad:?}, got: {message}"
        );
    }
}

/// A fresh schema gets all seven tables from `0001_init.sql` plus sqlx's bookkeeping table.
#[tokio::test]
async fn migrations_create_all_tables() {
    let test_db = TestDb::new().await;
    let db = test_db.db();

    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT table_name::text \
         FROM information_schema.tables \
         WHERE table_schema = $1 \
         ORDER BY table_name",
    )
    .bind(db.schema())
    .fetch_all(db.pool())
    .await
    .expect("query information_schema.tables");

    let expected = [
        "_sqlx_migrations",
        "app_settings",
        "channel_preferences",
        "channel_state",
        "downloads",
        "local_file_meta",
        "remote_listing_cache",
        "remote_uploads",
    ];
    assert_eq!(tables, expected);

    let leak: i64 = sqlx::query_scalar(
        "SELECT count(*) \
         FROM information_schema.tables \
         WHERE table_schema = 'public' AND table_name = ANY($1)",
    )
    .bind(&expected[1..])
    .fetch_one(db.pool())
    .await
    .expect("query public schema");
    assert_eq!(leak, 0, "migration tables leaked into the public schema");

    // Every pooled connection has search_path pinned to the test schema...
    let current_schema: String = sqlx::query_scalar("SELECT current_schema()::text")
        .fetch_one(db.pool())
        .await
        .expect("query current_schema");
    assert_eq!(current_schema, db.schema());

    // ...so unqualified table names resolve inside it (this only works with the schema bound).
    sqlx::query("INSERT INTO app_settings (key, value) VALUES ('probe', 'ok')")
        .execute(db.pool())
        .await
        .expect("unqualified insert into app_settings");
    let probe: String = sqlx::query_scalar("SELECT value FROM app_settings WHERE key = 'probe'")
        .fetch_one(db.pool())
        .await
        .expect("unqualified select from app_settings");
    assert_eq!(probe, "ok");
}
