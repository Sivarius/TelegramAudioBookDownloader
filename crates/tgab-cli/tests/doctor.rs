use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Output};

use clap::Parser;
use tgab_cli::cli::{Cli, Command};
use tgab_store::settings_repo::SettingsRepo;
use tgab_store::test_support::{TestDb, test_database_url};

const IGNORED_KEYS: [&str; 5] = ["API_ID", "API_HASH", "PHONE", "SESSION_NAME", "DB_PATH"];

fn fixture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/legacy.sqlite3")
}

fn run_tgab(args: &[&str]) -> Output {
    ProcessCommand::new(env!("CARGO_BIN_EXE_tgab"))
        .args(args)
        .env_remove("RUST_BACKTRACE")
        .env_remove("DATABASE_URL")
        .env_remove("DB_SCHEMA")
        .env_remove("SESSION_PATH")
        .env_remove("SESSION_NAME")
        .output()
        .expect("run tgab binary")
}

#[test]
fn doctor_parses_optional_flags() {
    let cli = Cli::try_parse_from(["tgab", "doctor"]).expect("parse bare doctor");
    let Some(Command::Doctor(args)) = cli.command else {
        panic!("expected doctor subcommand");
    };
    assert_eq!(args.database_url, None);
    assert_eq!(args.schema, None);
    assert_eq!(args.session, None);

    let cli = Cli::try_parse_from([
        "tgab",
        "doctor",
        "--database-url",
        "postgres://tgab:***@localhost/tgab",
        "--schema",
        "custom",
        "--session",
        "data/telegram.session",
    ])
    .expect("parse doctor flags");
    let Some(Command::Doctor(args)) = cli.command else {
        panic!("expected doctor subcommand");
    };
    assert_eq!(
        args.database_url.as_deref(),
        Some("postgres://tgab:***@localhost/tgab")
    );
    assert_eq!(args.schema.as_deref(), Some("custom"));
    assert_eq!(args.session, Some(PathBuf::from("data/telegram.session")));
}

#[tokio::test]
async fn doctor_reports_imported_settings_and_legacy_warnings() {
    let test_db = TestDb::new().await;

    let import = run_tgab(&[
        "migrate-sqlite",
        "--from",
        fixture_path().to_str().unwrap(),
        "--database-url",
        &test_database_url(),
        "--schema",
        test_db.schema(),
    ]);
    assert!(
        import.status.success(),
        "import failed: stderr={}",
        String::from_utf8_lossy(&import.stderr)
    );

    // The fixture only carries API_ID; add the remaining legacy keys so all
    // migration warnings are exercised, plus a current key that is not ignored.
    let repo = SettingsRepo::new(test_db.db());
    for key in ["API_HASH", "PHONE", "SESSION_NAME", "DB_PATH"] {
        repo.set(key, "legacy-value").await.unwrap();
    }
    repo.set("DOWNLOAD_DIR", "downloads").await.unwrap();
    let expected_keys = repo.all().await.unwrap().len();

    let dir = tempfile::tempdir().unwrap();
    let missing_session = dir.path().join("missing.session");

    let out = run_tgab(&[
        "doctor",
        "--database-url",
        &test_database_url(),
        "--schema",
        test_db.schema(),
        "--session",
        missing_session.to_str().unwrap(),
    ]);

    assert!(
        out.status.success(),
        "doctor failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains(&format!("postgres: ok (schema {})", test_db.schema())),
        "missing postgres ok line in: {stdout}"
    );
    assert!(
        stdout.contains(&format!("app_settings: {expected_keys} keys")),
        "missing app_settings count in: {stdout}"
    );

    let warning_lines: Vec<&str> = stdout
        .lines()
        .filter(|line| line.starts_with("warning:"))
        .collect();
    for key in IGNORED_KEYS {
        assert!(
            warning_lines.iter().any(|line| line.contains(key)),
            "missing migration warning for {key} in: {stdout}"
        );
    }
    assert!(
        !warning_lines
            .iter()
            .any(|line| line.contains("DOWNLOAD_DIR")),
        "DOWNLOAD_DIR must not be flagged as ignored: {stdout}"
    );
    assert!(
        stdout.contains("telegram: not authorized") && stdout.contains("not found"),
        "missing telegram status in: {stdout}"
    );
}

#[tokio::test]
async fn doctor_accepts_existing_session_without_auth_key_as_unauthorized() {
    let test_db = TestDb::new().await;
    let dir = tempfile::tempdir().unwrap();
    let session_path = dir.path().join("telegram.session");
    let _session = tgab_telegram::session::load_or_create(&session_path).unwrap();

    let out = run_tgab(&[
        "doctor",
        "--database-url",
        &test_database_url(),
        "--schema",
        test_db.schema(),
        "--session",
        session_path.to_str().unwrap(),
    ]);

    assert!(
        out.status.success(),
        "doctor failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("telegram: not authorized"),
        "expected unauthorized for a fresh session: {stdout}"
    );
}

#[tokio::test]
async fn doctor_reports_authorized_when_home_dc_has_an_auth_key() {
    let test_db = TestDb::new().await;
    let dir = tempfile::tempdir().unwrap();
    let session_path = dir.path().join("telegram.session");
    drop(tgab_telegram::session::load_or_create(&session_path).unwrap());

    // Patch the home-DC option with a synthetic auth key (512 hex chars) the
    // same way grammers serializes `Option<[u8; 256]>`.
    let raw = std::fs::read_to_string(&session_path).unwrap();
    let mut doc: serde_json::Value = serde_json::from_str(&raw).unwrap();
    let home_dc = doc["home_dc"].to_string();
    doc["dc_options"][home_dc]["auth_key"] = serde_json::Value::String("ab".repeat(256));
    std::fs::write(&session_path, serde_json::to_vec(&doc).unwrap()).unwrap();

    let out = run_tgab(&[
        "doctor",
        "--database-url",
        &test_database_url(),
        "--schema",
        test_db.schema(),
        "--session",
        session_path.to_str().unwrap(),
    ]);

    assert!(
        out.status.success(),
        "doctor failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("telegram: authorized"),
        "expected authorized for a session with an auth key: {stdout}"
    );
}

#[tokio::test]
async fn doctor_exits_one_when_database_url_is_unusable() {
    let dir = tempfile::tempdir().unwrap();
    let missing_session = dir.path().join("missing.session");

    let out = run_tgab(&[
        "doctor",
        "--database-url",
        "not-a-postgres-url",
        "--schema",
        "tgab",
        "--session",
        missing_session.to_str().unwrap(),
    ]);

    assert_eq!(out.status.code(), Some(1));
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    let combined = format!("{stdout}{stderr}");
    assert!(
        combined.contains("postgres: failed"),
        "expected postgres failure line, got: {combined}"
    );
    assert!(
        combined.contains("telegram: not authorized"),
        "telegram status should still be reported: {combined}"
    );
}

#[tokio::test]
async fn doctor_exits_one_without_database_url() {
    let dir = tempfile::tempdir().unwrap();
    let missing_session = dir.path().join("missing.session");
    let out = ProcessCommand::new(env!("CARGO_BIN_EXE_tgab"))
        .args(["doctor", "--session", missing_session.to_str().unwrap()])
        .env_remove("RUST_BACKTRACE")
        .env_remove("DATABASE_URL")
        .env_remove("DB_SCHEMA")
        .output()
        .expect("run tgab binary");

    assert_eq!(out.status.code(), Some(1));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("postgres: failed") && stdout.contains("DATABASE_URL"),
        "expected missing DATABASE_URL report, got: {stdout}"
    );
}
