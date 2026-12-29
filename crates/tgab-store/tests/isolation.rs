//! Shared-database isolation tests for `tgab_store` (T9.4).
//!
//! Two applications can share one PostgreSQL database by using different schemas.
//! These tests prove that schema-isolated pools never see each other's rows, and that a role
//! without `CREATE` on the schema gets a clear permission error from `Db::connect` instead of a
//! confusing connection failure.

use sqlx::Connection as _;
use sqlx::PgConnection;
use tgab_store::db::Db;
use tgab_store::test_support::test_database_url;
use uuid::Uuid;

/// Rebuilds a `postgres://user:password@host...` URL with the given user and password.
fn database_url_for_user(base: &str, user: &str, password: &str) -> String {
    let (scheme, rest) = base
        .split_once("://")
        .expect("database URL must contain a scheme");
    let authority_end = rest.find('/').unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_end);
    let host = authority
        .split_once('@')
        .map(|(_, host)| host)
        .unwrap_or(authority);
    format!("{scheme}://{user}:{password}@{host}{tail}")
}

/// Admin connection helper for schema/role setup and teardown.
struct Admin {
    url: String,
    database_url: String,
    schema: String,
    role: Option<String>,
    role_password: Option<String>,
}

impl Admin {
    async fn new(database_url: &str, prefix: &str, with_role: bool) -> Self {
        let suffix = Uuid::new_v4().simple().to_string();
        let schema = format!("{prefix}_{suffix}");
        let role = with_role.then(|| format!("{prefix}_role_{suffix}"));
        let role_password = role.as_ref().map(|_| Uuid::new_v4().simple().to_string());

        let mut conn = PgConnection::connect(database_url)
            .await
            .expect("connect to TEST_DATABASE_URL admin");
        sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
            .execute(&mut conn)
            .await
            .expect("create test schema");
        if let (Some(role), Some(password)) = (&role, &role_password) {
            sqlx::query(&format!(
                "CREATE ROLE \"{role}\" LOGIN PASSWORD '{password}'"
            ))
            .execute(&mut conn)
            .await
            .expect("create test role");
            sqlx::query(&format!("REVOKE ALL ON SCHEMA \"{schema}\" FROM PUBLIC"))
                .execute(&mut conn)
                .await
                .expect("revoke public schema privileges");
            sqlx::query(&format!(
                "REVOKE ALL ON SCHEMA \"{schema}\" FROM \"{role}\""
            ))
            .execute(&mut conn)
            .await
            .expect("revoke role schema privileges");
            sqlx::query(&format!("GRANT USAGE ON SCHEMA \"{schema}\" TO \"{role}\""))
                .execute(&mut conn)
                .await
                .expect("grant usage on schema");
        }
        let _ = conn.close().await;

        Self {
            url: test_database_url(),
            database_url: database_url.to_owned(),
            schema,
            role,
            role_password,
        }
    }

    fn schema(&self) -> &str {
        &self.schema
    }

    fn role_url(&self) -> String {
        database_url_for_user(
            &self.database_url,
            self.role.as_deref().expect("admin created without a role"),
            self.role_password
                .as_deref()
                .expect("admin created without a role password"),
        )
    }
}

impl Drop for Admin {
    fn drop(&mut self) {
        let url = self.url.clone();
        let schema = self.schema.clone();
        let role = self.role.clone();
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
                let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
                    .execute(&mut conn)
                    .await;
                if let Some(role) = role {
                    let _ = sqlx::query(&format!("DROP ROLE IF EXISTS \"{role}\""))
                        .execute(&mut conn)
                        .await;
                }
                let _ = conn.close().await;
            });
        });
        let _ = cleanup.join();
    }
}

/// Creates a clean `tgab_a`/`tgab_b` pair in the shared database and drops them on drop.
struct TwoSchemas {
    url: String,
}

impl TwoSchemas {
    async fn new() -> Self {
        let url = test_database_url();
        let mut conn = PgConnection::connect(&url)
            .await
            .expect("connect to TEST_DATABASE_URL admin");
        for schema in ["tgab_a", "tgab_b"] {
            sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
                .execute(&mut conn)
                .await
                .expect("drop stale schema");
            sqlx::query(&format!("CREATE SCHEMA \"{schema}\""))
                .execute(&mut conn)
                .await
                .expect("create schema");
        }
        let _ = conn.close().await;
        Self { url }
    }

    fn url(&self) -> &str {
        &self.url
    }
}

impl Drop for TwoSchemas {
    fn drop(&mut self) {
        let url = self.url.clone();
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
                for schema in ["tgab_a", "tgab_b"] {
                    let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
                        .execute(&mut conn)
                        .await;
                }
                let _ = conn.close().await;
            });
        });
        let _ = cleanup.join();
    }
}

/// Two schemas in one database are migrated independently and their rows are invisible to each
/// other through unqualified (search_path-bound) queries.
#[tokio::test]
async fn two_schemas_share_one_database_without_cross_visibility() {
    let schemas = TwoSchemas::new().await;
    let url = schemas.url();

    let db_a = Db::connect(url, "tgab_a")
        .await
        .expect("migrate schema tgab_a");
    let db_b = Db::connect(url, "tgab_b")
        .await
        .expect("migrate schema tgab_b");

    // Both pools resolve unqualified names to their own schema.
    let current_a: String = sqlx::query_scalar("SELECT current_schema()::text")
        .fetch_one(db_a.pool())
        .await
        .expect("current_schema for tgab_a");
    let current_b: String = sqlx::query_scalar("SELECT current_schema()::text")
        .fetch_one(db_b.pool())
        .await
        .expect("current_schema for tgab_b");
    assert_eq!(current_a, "tgab_a");
    assert_eq!(current_b, "tgab_b");

    // Same key, distinct values; plus keys that exist in only one schema.
    for (db, shared, only_here, only_key) in [
        (&db_a, "value-a", "only-a", "only_a"),
        (&db_b, "value-b", "only-b", "only_b"),
    ] {
        sqlx::query("INSERT INTO app_settings (key, value) VALUES ('shared', $1)")
            .bind(shared)
            .execute(db.pool())
            .await
            .expect("insert shared setting");
        sqlx::query("INSERT INTO app_settings (key, value) VALUES ($1, $2)")
            .bind(only_key)
            .bind(only_here)
            .execute(db.pool())
            .await
            .expect("insert schema-local setting");
    }

    let shared_a: String =
        sqlx::query_scalar("SELECT value FROM app_settings WHERE key = 'shared'")
            .fetch_one(db_a.pool())
            .await
            .expect("read shared setting from tgab_a");
    let shared_b: String =
        sqlx::query_scalar("SELECT value FROM app_settings WHERE key = 'shared'")
            .fetch_one(db_b.pool())
            .await
            .expect("read shared setting from tgab_b");
    assert_eq!(shared_a, "value-a");
    assert_eq!(shared_b, "value-b");

    // Rows inserted in one schema do not leak into the other.
    let leak_in_a: i64 =
        sqlx::query_scalar("SELECT count(*) FROM app_settings WHERE key = 'only_b'")
            .fetch_one(db_a.pool())
            .await
            .expect("count only_b in tgab_a");
    let leak_in_b: i64 =
        sqlx::query_scalar("SELECT count(*) FROM app_settings WHERE key = 'only_a'")
            .fetch_one(db_b.pool())
            .await
            .expect("count only_a in tgab_b");
    assert_eq!(leak_in_a, 0, "tgab_b's row is visible from tgab_a");
    assert_eq!(leak_in_b, 0, "tgab_a's row is visible from tgab_b");

    // Each schema holds exactly its own two rows.
    let count_a: i64 = sqlx::query_scalar("SELECT count(*) FROM app_settings")
        .fetch_one(db_a.pool())
        .await
        .expect("count app_settings in tgab_a");
    let count_b: i64 = sqlx::query_scalar("SELECT count(*) FROM app_settings")
        .fetch_one(db_b.pool())
        .await
        .expect("count app_settings in tgab_b");
    assert_eq!((count_a, count_b), (2, 2));
}

/// A role that can connect and `USAGE` a schema but has no `CREATE` privilege cannot migrate it;
/// `Db::connect` must fail with a message naming the schema and the permission problem.
#[tokio::test]
async fn role_without_create_privilege_gets_clear_permission_error() {
    let admin = Admin::new(&test_database_url(), "tgab_perm", true).await;
    let role_url = admin.role_url();

    let err = Db::connect(&role_url, admin.schema())
        .await
        .expect_err("migrations must fail without CREATE on the schema");
    let message = format!("{err:#}");

    assert!(
        message.contains("failed to run migrations in schema"),
        "error should name the failing phase, got: {message}"
    );
    assert!(
        message.contains(admin.schema()),
        "error should name the schema {:?}, got: {message}",
        admin.schema()
    );
    let lower = message.to_lowercase();
    assert!(
        lower.contains("permission denied"),
        "error should clearly mention permission denied, got: {message}"
    );
}
