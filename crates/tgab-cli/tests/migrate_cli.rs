use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use clap::Parser;
use rusqlite::Connection;
use tgab_cli::cli::Cli;
use tgab_store::test_support::{TestDb, test_database_url};

const TABLES: [&str; 7] = [
    "app_settings",
    "downloads",
    "channel_state",
    "remote_uploads",
    "local_file_meta",
    "channel_preferences",
    "remote_listing_cache",
];

fn fixture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/legacy.sqlite3")
}

fn run_tgab(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_tgab"))
        .args(args)
        .env_remove("RUST_BACKTRACE")
        .output()
        .expect("run tgab binary")
}

async fn table_count(pool: &sqlx::PgPool, table: &str) -> i64 {
    sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
        .fetch_one(pool)
        .await
        .unwrap()
}

#[test]
fn migrate_cli_parses_flags_and_defaults() {
    let cli = Cli::try_parse_from([
        "tgab",
        "migrate-sqlite",
        "--from",
        "legacy.sqlite3",
        "--database-url",
        "postgres://tgab:pw@localhost/tgab",
        "--schema",
        "custom",
        "--dry-run",
    ])
    .expect("parse migrate-sqlite command");
    let Some(tgab_cli::cli::Command::MigrateSqlite(args)) = cli.command else {
        panic!("expected migrate-sqlite subcommand");
    };
    assert_eq!(args.from, PathBuf::from("legacy.sqlite3"));
    assert_eq!(args.database_url, "postgres://tgab:pw@localhost/tgab");
    assert_eq!(args.schema, "custom");
    assert!(args.dry_run);

    let cli = Cli::try_parse_from([
        "tgab",
        "migrate-sqlite",
        "--from",
        "legacy.sqlite3",
        "--database-url",
        "postgres://tgab:pw@localhost/tgab",
    ])
    .expect("parse migrate-sqlite defaults");
    let Some(tgab_cli::cli::Command::MigrateSqlite(args)) = cli.command else {
        panic!("expected migrate-sqlite subcommand");
    };
    assert_eq!(args.schema, "tgab");
    assert!(!args.dry_run);
}

#[tokio::test]
async fn migrate_cli_dry_run_leaves_target_schema_empty() {
    let test_db = TestDb::new().await;

    let out = run_tgab(&[
        "migrate-sqlite",
        "--from",
        fixture_path().to_str().unwrap(),
        "--database-url",
        &test_database_url(),
        "--schema",
        test_db.schema(),
        "--dry-run",
    ]);

    assert!(
        out.status.success(),
        "dry-run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.lines().any(|line| line == "app_settings 2/2"),
        "stdout should contain app_settings 2/2, got: {stdout}"
    );
    for table in TABLES {
        assert_eq!(
            table_count(test_db.pool(), table).await,
            0,
            "dry-run must not write {table}"
        );
    }
}

#[tokio::test]
async fn migrate_cli_real_run_imports_and_prints_report() {
    let test_db = TestDb::new().await;

    let out = run_tgab(&[
        "migrate-sqlite",
        "--from",
        fixture_path().to_str().unwrap(),
        "--database-url",
        &test_database_url(),
        "--schema",
        test_db.schema(),
    ]);

    assert!(
        out.status.success(),
        "import failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(
        lines,
        vec![
            "app_settings 2/2",
            "downloads 2/2",
            "channel_state 2/2",
            "remote_uploads 2/2",
            "local_file_meta 2/2",
            "channel_preferences 2/2",
            "remote_listing_cache 2/2",
        ]
    );
    for table in TABLES {
        assert_eq!(
            table_count(test_db.pool(), table).await,
            2,
            "unexpected row count in {table}"
        );
    }

    // A second run inserts nothing and reports 0 of 2 for every table.
    let second = run_tgab(&[
        "migrate-sqlite",
        "--from",
        fixture_path().to_str().unwrap(),
        "--database-url",
        &test_database_url(),
        "--schema",
        test_db.schema(),
    ]);
    assert!(
        second.status.success(),
        "second import failed: stderr={}",
        String::from_utf8_lossy(&second.stderr)
    );
    let second_stdout = String::from_utf8_lossy(&second.stdout);
    for table in TABLES {
        assert!(
            second_stdout
                .lines()
                .any(|line| line.starts_with(&format!("{table} 0/2"))),
            "second run should report {table} 0/2, got: {second_stdout}"
        );
    }
    for table in TABLES {
        assert_eq!(table_count(test_db.pool(), table).await, 2);
    }
}

#[tokio::test]
async fn migrate_cli_invalid_legacy_exits_one_with_one_line_error() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("legacy.sqlite3");
    std::fs::copy(fixture_path(), &db_path).unwrap();
    let conn = Connection::open(&db_path).unwrap();
    conn.execute(
        "UPDATE remote_listing_cache SET updated_at = 'not-a-timestamp'",
        [],
    )
    .unwrap();
    drop(conn);

    let test_db = TestDb::new().await;
    let out = run_tgab(&[
        "migrate-sqlite",
        "--from",
        db_path.to_str().unwrap(),
        "--database-url",
        &test_database_url(),
        "--schema",
        test_db.schema(),
        "--dry-run",
    ]);

    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    let lines: Vec<&str> = stderr.lines().collect();
    assert_eq!(lines.len(), 1, "expected one-line error, got: {stderr:?}");
    assert!(
        lines[0].contains("remote_listing_cache") && lines[0].contains("not-a-timestamp"),
        "error should name the table and bad value, got: {stderr}"
    );
    assert!(
        !stderr.to_lowercase().contains("backtrace"),
        "must not print a backtrace by default, got: {stderr}"
    );
    for table in TABLES {
        assert_eq!(table_count(test_db.pool(), table).await, 0);
    }
}
