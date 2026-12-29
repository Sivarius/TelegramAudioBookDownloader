//! T9.6 — PostgreSQL storage mode selection (`external` vs `embedded`).
//!
//! The decision function is pure, so every branch is covered without starting
//! PostgreSQL.

use std::collections::BTreeMap;
use std::path::PathBuf;

use tgab_cli::pg_mode::{DATABASE_URL_REQUIRED, PgMode, embedded_data_root, resolve_pg_mode};
use tgab_cli::serve::{ServeArgs, load_serve_config};

fn env_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
    let map: BTreeMap<String, String> = pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect();
    move |key: &str| map.get(key).cloned()
}

fn no_args() -> ServeArgs {
    ServeArgs {
        host: None,
        port: None,
        open_browser: false,
        no_open: false,
    }
}

// -- resolve_pg_mode --------------------------------------------------

#[test]
fn mode_external_when_database_url_is_set() {
    let env = env_of(&[("DATABASE_URL", "postgres://tgab:pw@db:5432/tgab")]);
    assert_eq!(resolve_pg_mode(&env, false).unwrap(), PgMode::External);
    assert_eq!(
        resolve_pg_mode(&env, true).unwrap(),
        PgMode::External,
        "DATABASE_URL wins over embedded availability"
    );
}

#[test]
fn mode_embedded_when_available_and_no_database_url() {
    let env = env_of(&[]);
    assert_eq!(resolve_pg_mode(&env, true).unwrap(), PgMode::Embedded);
}

#[test]
fn mode_errors_without_url_or_embedded_build() {
    let env = env_of(&[]);
    let err = resolve_pg_mode(&env, false).unwrap_err();
    assert_eq!(format!("{err:#}"), DATABASE_URL_REQUIRED);
    assert_eq!(
        DATABASE_URL_REQUIRED,
        "DATABASE_URL is required (set it or use the Windows build)"
    );
}

#[test]
fn mode_blank_database_url_is_treated_as_unset() {
    let env = env_of(&[("DATABASE_URL", "   ")]);
    assert_eq!(resolve_pg_mode(&env, true).unwrap(), PgMode::Embedded);
    let err = resolve_pg_mode(&env, false).unwrap_err();
    assert_eq!(format!("{err:#}"), DATABASE_URL_REQUIRED);
}

#[test]
fn mode_env_forces_external() {
    let env = env_of(&[
        ("DATABASE_URL", "postgres://tgab:pw@db:5432/tgab"),
        ("TGAB_PG_MODE", "external"),
    ]);
    assert_eq!(resolve_pg_mode(&env, true).unwrap(), PgMode::External);
}

#[test]
fn mode_env_forced_external_requires_database_url() {
    let env = env_of(&[("TGAB_PG_MODE", "external")]);
    for embedded_available in [false, true] {
        let err = resolve_pg_mode(&env, embedded_available).unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("DATABASE_URL is required"),
            "forced external without URL must say DATABASE_URL is required: {message}"
        );
        assert!(
            message.contains("TGAB_PG_MODE"),
            "error should mention the forcing variable: {message}"
        );
    }
}

#[test]
fn mode_env_forces_embedded_over_database_url() {
    let env = env_of(&[
        ("DATABASE_URL", "postgres://tgab:pw@db:5432/tgab"),
        ("TGAB_PG_MODE", "EMBEDDED"),
    ]);
    assert_eq!(
        resolve_pg_mode(&env, true).unwrap(),
        PgMode::Embedded,
        "explicit TGAB_PG_MODE=embedded overrides DATABASE_URL"
    );
}

#[test]
fn mode_env_forced_embedded_requires_embedded_build() {
    let env = env_of(&[("TGAB_PG_MODE", "embedded")]);
    let err = resolve_pg_mode(&env, false).unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains("embedded-pg"),
        "error must name the missing feature: {message}"
    );
}

#[test]
fn mode_env_rejects_unknown_value() {
    let env = env_of(&[("TGAB_PG_MODE", "sqlite")]);
    let err = resolve_pg_mode(&env, true).unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains("sqlite") && message.contains("external") && message.contains("embedded"),
        "error must list the accepted values: {message}"
    );
}

#[test]
fn mode_env_blank_is_ignored() {
    let env = env_of(&[("TGAB_PG_MODE", "  ")]);
    assert_eq!(resolve_pg_mode(&env, true).unwrap(), PgMode::Embedded);
}

// -- embedded data root ------------------------------------------------

#[test]
fn mode_embedded_data_root_uses_localappdata_by_default() {
    let env = env_of(&[
        ("LOCALAPPDATA", r"C:\Users\me\AppData\Local"),
        ("HOME", "/home/me"),
    ]);
    assert_eq!(
        embedded_data_root(&env).unwrap(),
        PathBuf::from(r"C:\Users\me\AppData\Local").join("tgab")
    );
}

#[test]
fn mode_embedded_data_root_falls_back_to_xdg_and_home() {
    let env = env_of(&[("XDG_DATA_HOME", "/var/data")]);
    assert_eq!(
        embedded_data_root(&env).unwrap(),
        PathBuf::from("/var/data").join("tgab")
    );
    let env = env_of(&[("HOME", "/home/me")]);
    assert_eq!(
        embedded_data_root(&env).unwrap(),
        PathBuf::from("/home/me")
            .join(".local")
            .join("share")
            .join("tgab")
    );
}

#[test]
fn mode_embedded_data_root_override_wins() {
    let env = env_of(&[
        ("TGAB_DATA_DIR", "/srv/tgab-data"),
        ("LOCALAPPDATA", r"C:\Users\me\AppData\Local"),
    ]);
    assert_eq!(
        embedded_data_root(&env).unwrap(),
        PathBuf::from("/srv/tgab-data")
    );
}

#[test]
fn mode_embedded_data_root_errors_when_no_base_env() {
    let env = env_of(&[]);
    let err = embedded_data_root(&env).unwrap_err();
    let message = format!("{err:#}");
    assert!(
        message.contains("TGAB_DATA_DIR") || message.contains("LOCALAPPDATA"),
        "error should name the variables that locate the data dir: {message}"
    );
}

// -- load_serve_config rejects bad mode before touching the database ---

#[tokio::test]
async fn load_serve_config_invalid_mode_fails_before_connecting() {
    let env = env_of(&[("TGAB_PG_MODE", "mongo")]);
    let err = load_serve_config(&no_args(), &env)
        .await
        .err()
        .expect("invalid mode must fail");
    let message = format!("{err:#}");
    assert!(message.contains("mongo"), "error: {message}");
}

#[tokio::test]
async fn load_serve_config_forced_external_requires_database_url() {
    let env = env_of(&[("TGAB_PG_MODE", "external")]);
    let err = load_serve_config(&no_args(), &env)
        .await
        .err()
        .expect("external mode without DATABASE_URL must fail");
    let message = format!("{err:#}");
    assert!(
        message.contains("DATABASE_URL is required"),
        "error: {message}"
    );
}
