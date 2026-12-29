//! Per-test database harness.
//!
//! [`TestDb::new`] connects to `TEST_DATABASE_URL`, creates a unique `tgab_test_<uuid>` schema,
//! runs migrations through [`Db::connect`], and drops the schema (cascade) when the guard is
//! dropped. Tests can therefore run in parallel against one shared database.

use crate::db::Db;
use sqlx::postgres::PgPool;
use sqlx::{Connection as _, PgConnection};
use uuid::Uuid;

/// Matches the CI service and the `docker run` recipe from the rewrite plan; override via the
/// `TEST_DATABASE_URL` environment variable.
pub const DEFAULT_TEST_DATABASE_URL: &str = "postgres://tgab:tgab@127.0.0.1:55432/tgab_test";

/// `TEST_DATABASE_URL` if set, otherwise [`DEFAULT_TEST_DATABASE_URL`].
pub fn test_database_url() -> String {
    std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| DEFAULT_TEST_DATABASE_URL.to_owned())
}

/// A throw-away schema that is dropped, together with everything in it, on drop.
pub struct TestDb {
    db: Option<Db>,
    admin_url: String,
    schema: String,
}

impl TestDb {
    /// Creates a fresh uniquely-named schema and connects a [`Db`] to it.
    ///
    /// Panics with the underlying error when PostgreSQL is unreachable or migrations fail; the
    /// message names `TEST_DATABASE_URL` so a missing test server is easy to spot.
    pub async fn new() -> Self {
        let admin_url = test_database_url();
        let schema = format!("tgab_test_{}", Uuid::new_v4().simple());

        let mut admin = PgConnection::connect(&admin_url).await.unwrap_or_else(|err| {
            panic!(
                "cannot connect to PostgreSQL at TEST_DATABASE_URL ({DEFAULT_TEST_DATABASE_URL}); \
                 start the test server first: {err}"
            )
        });
        sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
            .execute(&mut admin)
            .await
            .unwrap_or_else(|err| panic!("failed to create schema {schema:?}: {err}"));
        let _ = admin.close().await;

        let db = Db::connect(&admin_url, &schema)
            .await
            .unwrap_or_else(|err| panic!("Db::connect for schema {schema:?} failed: {err:#}"));

        Self {
            db: Some(db),
            admin_url,
            schema,
        }
    }

    /// The handle bound to this test's schema.
    pub fn db(&self) -> &Db {
        self.db
            .as_ref()
            .expect("TestDb database handle already dropped")
    }

    /// Shorthand for `self.db().pool()`.
    pub fn pool(&self) -> &PgPool {
        self.db().pool()
    }

    /// Name of the per-test schema.
    pub fn schema(&self) -> &str {
        &self.schema
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        // Drop the pool first so no pooled session keeps referencing the schema.
        self.db.take();

        let url = self.admin_url.clone();
        let schema = self.schema.clone();

        // `Drop` is synchronous: run the cleanup on its own thread with its own runtime so it
        // completes even while the test's runtime is winding down.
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
                // Never let a stray open transaction hang the test run.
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
