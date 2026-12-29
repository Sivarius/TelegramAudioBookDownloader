//! Concurrent-migration safety test for `tgab_store`.
//!
//! Two `Db::connect` calls race against the same fresh schema (the schema itself is created
//! up-front, outside the advisory lock, like the production bootstrap SQL does). Both must
//! succeed without duplicate-object errors from the embedded migrations.
//!
//! Needs a reachable PostgreSQL at `TEST_DATABASE_URL`
//! (default `postgres://tgab:tgab@127.0.0.1:55432/tgab_test`).

use std::time::{SystemTime, UNIX_EPOCH};

use sqlx::{Connection as _, PgConnection};
use tgab_store::db::Db;
use tgab_store::test_support::test_database_url;

/// Drops the throw-away schema (cascade) when the test finishes, even on panic.
struct SchemaGuard {
    admin_url: String,
    schema: String,
}

impl Drop for SchemaGuard {
    fn drop(&mut self) {
        let url = self.admin_url.clone();
        let schema = self.schema.clone();

        let cleanup = std::thread::spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(_) => return,
            };
            runtime.block_on(async move {
                let mut conn = match PgConnection::connect(&url).await {
                    Ok(conn) => conn,
                    Err(_) => return,
                };
                let _ = sqlx::query("SET lock_timeout = '3s'")
                    .execute(&mut conn)
                    .await;
                let _ = sqlx::query("SET statement_timeout = '10s'")
                    .execute(&mut conn)
                    .await;
                let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
                    .execute(&mut conn)
                    .await;
                let _ = conn.close().await;
            });
        });
        let _ = cleanup.join();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_connect_on_fresh_schema_both_succeed() {
    let admin_url = test_database_url();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is after the Unix epoch")
        .as_nanos();
    let schema = format!("tgab_test_mig_{}_{}", std::process::id(), nanos);

    // Create the schema up-front: the `CREATE SCHEMA` race is outside the advisory lock and is
    // not what this test is about.
    let mut admin = PgConnection::connect(&admin_url)
        .await
        .unwrap_or_else(|err| panic!("cannot connect to PostgreSQL at TEST_DATABASE_URL: {err}"));
    sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
        .execute(&mut admin)
        .await
        .unwrap_or_else(|err| panic!("failed to create schema {schema:?}: {err}"));
    let _ = admin.close().await;

    let _guard = SchemaGuard {
        admin_url: admin_url.clone(),
        schema: schema.clone(),
    };

    // Start both migrations concurrently against the same schema. `Db::connect`'s future is not
    // `Send` (sqlx's migrator borrows the connection), so `tokio::join!` is used instead of
    // `tokio::spawn`: both futures make progress interleaved at each database await.
    let (first_result, second_result) = tokio::join!(
        Db::connect(&admin_url, &schema),
        Db::connect(&admin_url, &schema),
    );
    let db_a = first_result.unwrap_or_else(|err| panic!("first Db::connect failed: {err:#}"));
    let db_b = second_result.unwrap_or_else(|err| panic!("second Db::connect failed: {err:#}"));

    assert_eq!(db_a.schema(), schema);
    assert_eq!(db_b.schema(), schema);

    // Both handles see the fully migrated schema.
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
    for db in [&db_a, &db_b] {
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
        assert_eq!(tables, expected);

        let applied: i64 = sqlx::query_scalar("SELECT count(*) FROM _sqlx_migrations")
            .fetch_one(db.pool())
            .await
            .expect("count applied migrations");
        assert!(applied >= 1, "no migrations recorded in _sqlx_migrations");
    }

    // The schema is usable from both pools (search_path pinned per connection).
    sqlx::query("INSERT INTO app_settings (key, value) VALUES ('race', 'ok')")
        .execute(db_a.pool())
        .await
        .expect("insert via first handle");
    let value: String = sqlx::query_scalar("SELECT value FROM app_settings WHERE key = 'race'")
        .fetch_one(db_b.pool())
        .await
        .expect("select via second handle");
    assert_eq!(value, "ok");
}
