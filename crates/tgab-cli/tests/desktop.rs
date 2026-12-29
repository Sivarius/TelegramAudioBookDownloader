//! T10.1 — Windows desktop mode: tray app and single-instance guard.
//!
//! Covers the pure decisions that make desktop mode testable without creating
//! a tray icon (`evaluate_desktop_mode`, loopback-only bind, menu labels,
//! generated tray icon pixels, second-instance port resolution) and, on
//! Windows, the named-mutex single-instance guard itself.

use std::collections::BTreeMap;
use std::path::Path;

use tempfile::TempDir;
use tgab_cli::desktop::{
    INSTANCE_MUTEX_NAME, MENU_OPEN_UI, MENU_QUIT, acquire_instance, desktop_mode, desktop_port,
    evaluate_desktop_mode, menu_labels, tray_icon_rgba,
};
use tgab_cli::serve::{ServeArgs, resolve_bind_with};
use tgab_config::{ProxyConfig, Settings};

fn env_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
    let map: BTreeMap<String, String> = pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect();
    move |key: &str| map.get(key).cloned()
}

fn test_settings(dir: &Path) -> Settings {
    Settings {
        api_id: Some(12345),
        api_hash: Some("abc".to_string()),
        channel_id: Some("@test".to_string()),
        download_dir: dir.join("downloads"),
        session_path: dir.join("telegram.session"),
        startup_scan_limit: 200,
        download_concurrency: 3,
        proxy: ProxyConfig::None,
        sftp: None,
        ftps: None,
        cleanup_local_after_sftp: false,
        cleanup_local_after_ftps: false,
        ftps_verify_hash: true,
        auto_check_interval_secs: 7200,
        app_host: "127.0.0.1".to_string(),
        app_port: 8080,
        open_browser: true,
        log_level: "info".to_string(),
    }
}

// -- Desktop mode selection -------------------------------------------

#[test]
fn desktop_mode_defaults_to_on_for_windows_desktop_build() {
    let env = env_of(&[]);
    assert!(evaluate_desktop_mode(&env, true, true));
}

#[test]
fn desktop_mode_is_off_for_plain_windows_build_without_embedded_pg() {
    let env = env_of(&[]);
    assert!(!evaluate_desktop_mode(&env, true, false));
}

#[test]
fn desktop_mode_is_never_on_outside_windows() {
    let plain = env_of(&[]);
    assert!(!evaluate_desktop_mode(&plain, false, false));
    assert!(!evaluate_desktop_mode(&plain, false, true));
    let forced = env_of(&[("TGAB_DESKTOP", "1")]);
    assert!(!evaluate_desktop_mode(&forced, false, true));
}

#[test]
fn desktop_mode_can_be_disabled_by_env() {
    for value in ["0", "false", "FALSE", " off "] {
        let env_map = env_of(&[("TGAB_DESKTOP", value)]);
        assert!(
            !evaluate_desktop_mode(&env_map, true, true),
            "TGAB_DESKTOP={value:?} must disable desktop mode"
        );
    }
}

#[test]
fn desktop_mode_can_be_forced_by_env_on_windows() {
    let env_map = env_of(&[("TGAB_DESKTOP", "1")]);
    assert!(evaluate_desktop_mode(&env_map, true, false));
    let env_map = env_of(&[("TGAB_DESKTOP", "true")]);
    assert!(evaluate_desktop_mode(&env_map, true, false));
}

#[test]
fn desktop_mode_matches_build_flags_for_current_environment() {
    let expected = cfg!(windows) && cfg!(feature = "embedded-pg");
    assert_eq!(desktop_mode(&env_of(&[])), expected);
}

// -- Desktop bind ------------------------------------------------------

#[test]
fn desktop_bind_forces_loopback_even_when_host_is_requested() {
    let dir = TempDir::new().unwrap();
    let settings = test_settings(dir.path());
    let args = ServeArgs {
        host: Some("0.0.0.0".to_string()),
        port: Some(18080),
        open_browser: false,
        no_open: true,
    };
    let bind = resolve_bind_with(&args, &settings, true);
    assert_eq!(bind.host, "127.0.0.1");
    assert_eq!(bind.port, 18080);
    assert!(!bind.open_browser, "--no-open still wins in desktop mode");

    // Settings host is ignored too, but OPEN_BROWSER still decides the browser.
    let bind = resolve_bind_with(&args_without_host(), &settings, true);
    assert_eq!(bind.host, "127.0.0.1");
    assert!(bind.open_browser);
}

#[test]
fn server_bind_still_honours_requested_host() {
    let dir = TempDir::new().unwrap();
    let settings = test_settings(dir.path());
    let args = ServeArgs {
        host: Some("0.0.0.0".to_string()),
        port: None,
        open_browser: false,
        no_open: true,
    };
    let bind = resolve_bind_with(&args, &settings, false);
    assert_eq!(bind.host, "0.0.0.0");
    assert_eq!(bind.port, 8080);
}

fn args_without_host() -> ServeArgs {
    ServeArgs {
        host: None,
        port: None,
        open_browser: false,
        no_open: false,
    }
}

// -- Tray model --------------------------------------------------------

#[test]
fn tray_menu_has_open_ui_and_quit_entries() {
    assert_eq!(menu_labels(), [MENU_OPEN_UI, MENU_QUIT]);
    assert_eq!(menu_labels(), ["Open UI", "Quit"]);
}

#[test]
fn tray_icon_rgba_has_expected_shape_and_visible_pixels() {
    let size = 32u32;
    let pixels = tray_icon_rgba(size);
    assert_eq!(pixels.len(), (size * size * 4) as usize);

    let alpha_at = |x: u32, y: u32| pixels[((y * size + x) * 4 + 3) as usize];
    assert_eq!(alpha_at(0, 0), 0, "rounded corners stay transparent");
    assert_eq!(alpha_at(size - 1, size - 1), 0);
    assert_eq!(alpha_at(size / 2, size / 2), 255, "centre is opaque");
    assert!(
        pixels
            .as_chunks::<4>()
            .0
            .iter()
            .filter(|px| px[3] > 0)
            .count()
            > 100,
        "icon should contain a visible glyph"
    );

    let small = tray_icon_rgba(16);
    assert_eq!(small.len(), 16 * 16 * 4);
}

// -- Single-instance guard -------------------------------------------

#[test]
fn instance_mutex_name_matches_plan() {
    assert_eq!(INSTANCE_MUTEX_NAME, "tgab-serve");
}

#[cfg(windows)]
#[test]
fn single_instance_guard_blocks_second_holder_until_dropped() {
    let name = format!("{INSTANCE_MUTEX_NAME}-test-{}", uuid::Uuid::new_v4());
    let first = acquire_instance(&name)
        .expect("mutex creation succeeds")
        .expect("first acquire wins the mutex");
    assert!(
        acquire_instance(&name)
            .expect("second mutex creation succeeds")
            .is_none(),
        "second acquire must see the running instance"
    );
    drop(first);
    let again = acquire_instance(&name)
        .expect("mutex creation succeeds after drop")
        .expect("mutex can be re-acquired after the holder exits");
    drop(again);
}

#[cfg(not(windows))]
#[test]
fn single_instance_guard_is_a_noop_outside_windows() {
    let name = format!("{INSTANCE_MUTEX_NAME}-test-{}", uuid::Uuid::new_v4());
    let first = acquire_instance(&name).unwrap();
    assert!(first.is_some());
    assert!(acquire_instance(&name).unwrap().is_some());
}

// -- Second launch -----------------------------------------------------

#[test]
fn desktop_port_prefers_args_then_env_then_default() {
    let env = env_of(&[("APP_PORT", "18080")]);
    assert_eq!(desktop_port(Some(19090), &env), 19090);
    assert_eq!(desktop_port(None, &env), 18080);

    let empty = env_of(&[]);
    assert_eq!(desktop_port(None, &empty), 8080);

    let invalid = env_of(&[("APP_PORT", "not-a-port")]);
    assert_eq!(desktop_port(None, &invalid), 8080);
}
