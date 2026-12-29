//! Embedded PostgreSQL manager tests (T9.5).
//!
//! These tests start the bundled PostgreSQL server, so they are `#[ignore]`d by default:
//! run with `cargo test -p tgab-cli embedded_pg -- --ignored`.

use sqlx::Connection as _;
use tgab_cli::embedded_pg::ensure_running;

#[tokio::test]
#[ignore = "starts bundled PostgreSQL"]
async fn embedded_pg_starts_serves_and_persists_across_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data_root = dir.path();

    let pg = ensure_running(data_root).await.expect("first start");
    let url = pg.database_url().to_string();
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    assert!(data_root.join("pg.port").exists());

    let mut conn = sqlx::PgConnection::connect(&url)
        .await
        .expect("connect to embedded postgres");
    let one: (i32,) = sqlx::query_as("SELECT 1")
        .fetch_one(&mut conn)
        .await
        .expect("select 1");
    assert_eq!(one.0, 1);
    sqlx::query("CREATE TABLE embedded_pg_persist (value integer NOT NULL)")
        .execute(&mut conn)
        .await
        .expect("create table");
    sqlx::query("INSERT INTO embedded_pg_persist (value) VALUES (42)")
        .execute(&mut conn)
        .await
        .expect("insert row");
    conn.close().await.expect("close connection");
    let first_port = pg.port();
    pg.stop().await.expect("stop embedded postgres");
    assert!(!data_root.join("pgdata").join("postmaster.pid").exists());

    let pg = ensure_running(data_root).await.expect("second start");
    assert_eq!(pg.port(), first_port, "port persisted in pg.port");
    let mut conn = sqlx::PgConnection::connect(pg.database_url())
        .await
        .expect("connect after restart");
    let stored: (i32,) = sqlx::query_as("SELECT value FROM embedded_pg_persist")
        .fetch_one(&mut conn)
        .await
        .expect("row persisted");
    assert_eq!(stored.0, 42);
    conn.close().await.expect("close connection");
    pg.stop().await.expect("stop embedded postgres again");
}

#[tokio::test]
#[ignore = "starts bundled PostgreSQL"]
async fn embedded_pg_reuses_running_instance() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data_root = dir.path();

    let first = ensure_running(data_root).await.expect("first start");
    let port = first.port();
    let url = first.database_url().to_string();

    let second = ensure_running(data_root)
        .await
        .expect("reuse running instance");
    assert_eq!(second.port(), port);
    assert_eq!(second.database_url(), url);
    let mut conn = sqlx::PgConnection::connect(second.database_url())
        .await
        .expect("connect to reused instance");
    let one: (i32,) = sqlx::query_as("SELECT 1")
        .fetch_one(&mut conn)
        .await
        .expect("select 1");
    assert_eq!(one.0, 1);
    conn.close().await.expect("close connection");

    second.stop().await.expect("stop reused instance");
    drop(first);
}
