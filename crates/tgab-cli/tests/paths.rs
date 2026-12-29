//! T10.2 — Windows data directories (`resolve_paths`) and rolling file logs.

use std::collections::HashMap;
use std::path::PathBuf;

use tgab_cli::paths::{
    CONFIG_FILE, DEBUG_LOG_FILE, LOG_FILE, Paths, resolve_paths, rolling_log_writer,
};
use tracing_subscriber::layer::SubscriberExt;

fn env_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect();
    move |key: &str| map.get(key).cloned()
}

#[test]
fn paths_resolve_windows_defaults() {
    let paths = resolve_paths(env_from(&[
        ("LOCALAPPDATA", r"C:\Users\alice\AppData\Local"),
        ("USERPROFILE", r"C:\Users\alice"),
    ]));

    let local_app_data = PathBuf::from(r"C:\Users\alice\AppData\Local");
    let data_dir = local_app_data.join("tgab");
    assert_eq!(paths.data_dir, data_dir);
    assert_eq!(paths.pgdata_dir, data_dir.join("pgdata"));
    assert_eq!(paths.logs_dir, data_dir.join("logs"));
    assert_eq!(paths.log_file, data_dir.join("logs").join(LOG_FILE));
    assert_eq!(paths.log_file, data_dir.join("logs").join("tgab.log"));
    assert_eq!(paths.debug_log_file, data_dir.join(DEBUG_LOG_FILE));
    assert_eq!(paths.debug_log_file, data_dir.join("debug.log.txt"));
    assert_eq!(paths.session_file, data_dir.join("telegram.session"));
    assert_eq!(paths.config_file, data_dir.join(CONFIG_FILE));
    assert_eq!(paths.config_file, data_dir.join("config.toml"));
    assert_eq!(
        paths.downloads_dir,
        PathBuf::from(r"C:\Users\alice")
            .join("Downloads")
            .join("tgab")
    );
}

#[test]
fn paths_resolve_env_overrides() {
    let paths = resolve_paths(env_from(&[
        ("LOCALAPPDATA", r"C:\Users\alice\AppData\Local"),
        ("USERPROFILE", r"C:\Users\alice"),
        ("TGAB_DATA_DIR", r"D:\tgab-data"),
        ("TGAB_DOWNLOADS_DIR", r"E:\books\audio"),
    ]));

    let data_dir = PathBuf::from(r"D:\tgab-data");
    assert_eq!(paths.data_dir, data_dir);
    assert_eq!(paths.pgdata_dir, data_dir.join("pgdata"));
    assert_eq!(paths.log_file, data_dir.join("logs").join("tgab.log"));
    assert_eq!(paths.debug_log_file, data_dir.join("debug.log.txt"));
    assert_eq!(paths.session_file, data_dir.join("telegram.session"));
    assert_eq!(paths.config_file, data_dir.join("config.toml"));
    assert_eq!(paths.downloads_dir, PathBuf::from(r"E:\books\audio"));
}

#[test]
fn paths_empty_override_values_are_ignored() {
    let paths = resolve_paths(env_from(&[
        ("LOCALAPPDATA", r"C:\Users\alice\AppData\Local"),
        ("USERPROFILE", r"C:\Users\alice"),
        ("TGAB_DATA_DIR", "   "),
        ("TGAB_DOWNLOADS_DIR", ""),
    ]));

    assert_eq!(
        paths.data_dir,
        PathBuf::from(r"C:\Users\alice\AppData\Local").join("tgab")
    );
    assert_eq!(
        paths.downloads_dir,
        PathBuf::from(r"C:\Users\alice")
            .join("Downloads")
            .join("tgab")
    );
}

#[test]
fn paths_resolve_unix_fallbacks() {
    let paths = resolve_paths(env_from(&[
        ("HOME", "/home/alice"),
        ("XDG_DATA_HOME", "/home/alice/.local/share"),
    ]));

    let data_dir = PathBuf::from("/home/alice/.local/share/tgab");
    assert_eq!(paths.data_dir, data_dir);
    assert_eq!(paths.logs_dir, data_dir.join("logs"));
    assert_eq!(
        paths.downloads_dir,
        PathBuf::from("/home/alice/Downloads/tgab")
    );
}

#[test]
fn paths_home_without_xdg_falls_back_to_local_share() {
    let paths = resolve_paths(env_from(&[("HOME", "/home/bob")]));

    assert_eq!(paths.data_dir, PathBuf::from("/home/bob/.local/share/tgab"));
    assert_eq!(paths.pgdata_dir, paths.data_dir.join("pgdata"));
    assert_eq!(
        paths.downloads_dir,
        PathBuf::from("/home/bob/Downloads/tgab")
    );
}

#[test]
fn paths_rolling_log_writes_daily_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data_dir = dir.path().join("tgab");
    let data_dir_str = data_dir.to_string_lossy().into_owned();
    let paths = resolve_paths(env_from(&[("TGAB_DATA_DIR", &data_dir_str)]));

    let (writer, guard) = rolling_log_writer(&paths).expect("rolling writer");
    assert!(paths.logs_dir.is_dir());

    let subscriber = tracing_subscriber::registry().with(
        tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(writer),
    );
    tracing::subscriber::with_default(subscriber, || {
        tracing::info!("rolling-log-marker: hello from test");
    });
    drop(guard);

    let entries: Vec<_> = std::fs::read_dir(&paths.logs_dir)
        .expect("read logs dir")
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .collect();
    assert!(
        !entries.is_empty(),
        "rolling appender must create a log file"
    );
    for entry in &entries {
        let name = entry.file_name().unwrap().to_string_lossy().to_string();
        assert!(
            name.starts_with("tgab.log"),
            "unexpected log file name: {name}"
        );
    }
    let combined: String = entries
        .iter()
        .map(|path| std::fs::read_to_string(path).unwrap_or_default())
        .collect();
    assert!(
        combined.contains("rolling-log-marker: hello from test"),
        "log contents: {combined:?}"
    );
}

#[test]
fn paths_struct_fields_are_public() {
    let paths = resolve_paths(env_from(&[("TGAB_DATA_DIR", "/tmp/tgab")]));
    let Paths {
        data_dir,
        pgdata_dir,
        logs_dir,
        log_file,
        debug_log_file,
        session_file,
        config_file,
        downloads_dir,
    } = paths;
    assert_eq!(data_dir, PathBuf::from("/tmp/tgab"));
    assert_eq!(pgdata_dir, data_dir.join("pgdata"));
    assert_eq!(logs_dir, data_dir.join("logs"));
    assert_eq!(log_file, logs_dir.join("tgab.log"));
    assert_eq!(debug_log_file, data_dir.join("debug.log.txt"));
    assert_eq!(session_file, data_dir.join("telegram.session"));
    assert_eq!(config_file, data_dir.join("config.toml"));
    assert!(!downloads_dir.as_os_str().is_empty());
}
