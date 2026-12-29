//! T7.3 — root page and settings form handling contract tests.
//!
//! Ports `legacy-python/tests/test_form_ops.py` (saved-form loading, request
//! parsing, `build_settings` validation and messages, store entries) plus the
//! `test_integration_web.py` expectations for `GET /` and the validation path
//! of `POST /start` (HTTP 200 HTML re-render with the error in the banner).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use tgab_app::state::AppState;
use tgab_config::{ProxyConfig, Settings};
use tgab_web::forms::{
    SettingsStore, build_settings, enable_periodic_checks_entry, form_from_request,
    load_saved_form, parse_form_urlencoded, remember_me_entry, safe_int, settings_entries,
};
use tgab_web::templates::FormView;
use tgab_web::{AppDeps, router};
use tower::ServiceExt;

fn test_settings() -> Settings {
    Settings {
        api_id: Some(12345),
        api_hash: Some("abc".to_string()),
        channel_id: Some("@test".to_string()),
        download_dir: PathBuf::from("/downloads"),
        session_path: PathBuf::from("/data/telegram.session"),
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

fn kv(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

fn env_none(_key: &str) -> Option<String> {
    None
}

/// Builds a [`FormView`] the way the handlers do: empty saved settings merged
/// with the submitted form fields.
fn form_from_pairs(pairs: &[(&str, &str)]) -> FormView {
    form_from_request(&BTreeMap::new(), &env_none, &kv(pairs))
}

fn entry_value(entries: &[(String, String)], key: &str) -> Option<String> {
    entries
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.clone())
}

// -- safe_int ---------------------------------------------------------------

mod safe_int_tests {
    use super::*;

    #[test]
    fn safe_int_valid_number() {
        assert_eq!(safe_int("42", 0), 42);
    }

    #[test]
    fn safe_int_default_on_empty() {
        assert_eq!(safe_int("", 7), 7);
    }

    #[test]
    fn safe_int_default_on_invalid() {
        assert_eq!(safe_int("abc", 5), 5);
    }

    #[test]
    fn safe_int_negative() {
        assert_eq!(safe_int("-3", 0), -3);
    }
}

// -- load_saved_form --------------------------------------------------------

mod load_saved_form_tests {
    use super::*;

    #[test]
    fn defaults_match_legacy_form_defaults() {
        let form = load_saved_form(&BTreeMap::new(), &env_none);
        assert_eq!(form.api_id, "");
        assert_eq!(form.api_hash, "");
        assert_eq!(form.phone, "");
        assert_eq!(form.channel_id, "");
        assert!(
            form.download_dir.contains("downloads"),
            "default download_dir should resolve to downloads: {}",
            form.download_dir
        );
        assert_eq!(form.session_name, "user_session");
        assert_eq!(form.startup_scan_limit, "200");
        assert_eq!(form.download_concurrency, "3");
        assert_eq!(form.code, "");
        assert_eq!(form.password, "");
        assert_eq!(form.from_index, "");
        assert_eq!(form.to_index, "");
        assert!(!form.use_mtproxy);
        assert_eq!(form.mtproxy_link, "");
        assert_eq!(form.proxy_type, "none");
        assert_eq!(form.proxy_host, "");
        assert_eq!(form.proxy_port, "1080");
        assert_eq!(form.proxy_username, "");
        assert_eq!(form.proxy_password, "");
        assert!(!form.use_sftp);
        assert_eq!(form.sftp_host, "");
        assert_eq!(form.sftp_port, "22");
        assert_eq!(form.sftp_username, "");
        assert_eq!(form.sftp_password, "");
        assert_eq!(form.sftp_remote_dir, "/uploads");
        assert!(!form.cleanup_local_after_sftp);
        assert!(!form.use_ftps);
        assert_eq!(form.ftps_host, "");
        assert_eq!(form.ftps_port, "21");
        assert_eq!(form.ftps_username, "");
        assert_eq!(form.ftps_password, "");
        assert_eq!(form.ftps_remote_dir, "/uploads");
        assert_eq!(form.ftps_encoding, "auto");
        assert!(form.ftps_verify_tls);
        assert!(form.ftps_passive_mode);
        assert_eq!(form.ftps_security_mode, "explicit");
        assert_eq!(form.ftps_upload_concurrency, "2");
        assert!(!form.cleanup_local_after_ftps);
        assert!(form.ftps_verify_hash);
        assert!(!form.download_new);
        assert!(form.remember_me);
        assert!(!form.enable_periodic_checks);
    }

    #[test]
    fn saved_values_are_loaded_from_db_map() {
        let values = kv(&[
            ("API_ID", "12345"),
            ("API_HASH", "hash"),
            ("PHONE", "+7999"),
            ("CHANNEL_ID", "@saved"),
            ("USE_SFTP", "1"),
            ("USE_FTPS", "0"),
            ("FTPS_VERIFY_TLS", "0"),
            ("FTPS_PASSIVE_MODE", "0"),
            ("CLEANUP_LOCAL_AFTER_FTPS", "1"),
            ("CLEANUP_LOCAL_AFTER_SFTP", "1"),
            ("FTPS_VERIFY_HASH", "0"),
            ("REMEMBER_ME", "0"),
            ("ENABLE_PERIODIC_CHECKS", "1"),
        ]);
        let form = load_saved_form(&values, &env_none);
        assert_eq!(form.api_id, "12345");
        assert_eq!(form.api_hash, "hash");
        assert_eq!(form.phone, "+7999");
        assert_eq!(form.channel_id, "@saved");
        assert!(form.use_sftp);
        assert!(!form.use_ftps);
        assert!(!form.ftps_verify_tls);
        assert!(!form.ftps_passive_mode);
        assert!(form.cleanup_local_after_ftps);
        assert!(form.cleanup_local_after_sftp);
        assert!(!form.ftps_verify_hash);
        assert!(!form.remember_me);
        assert!(form.enable_periodic_checks);
    }

    #[test]
    fn proxy_type_falls_back_to_mtproxy_for_legacy_flag() {
        let values = kv(&[
            ("USE_MTPROXY", "1"),
            ("MTPROXY_LINK", "server=x&port=1&secret=y"),
        ]);
        let form = load_saved_form(&values, &env_none);
        assert!(form.use_mtproxy);
        assert_eq!(form.proxy_type, "mtproxy");
        assert_eq!(form.mtproxy_link, "server=x&port=1&secret=y");
    }

    #[test]
    fn session_name_falls_back_to_env_then_user_session() {
        let env = |key: &str| (key == "SESSION_NAME").then(|| "env_session".to_string());
        let form = load_saved_form(&BTreeMap::new(), &env);
        assert_eq!(form.session_name, "env_session");

        let db = kv(&[("SESSION_NAME", "db_session")]);
        let form = load_saved_form(&db, &env);
        assert_eq!(form.session_name, "db_session");
    }
}

// -- form_from_request ------------------------------------------------------

mod form_from_request_tests {
    use super::*;

    #[test]
    fn empty_request_uses_saved_defaults() {
        let form = form_from_request(&BTreeMap::new(), &env_none, &BTreeMap::new());
        assert_eq!(form.api_id, "");
        assert!(!form.use_sftp);
        assert!(form.remember_me);
    }

    #[test]
    fn full_form_submit_reads_submitted_checkboxes() {
        let data = kv(&[
            ("api_id", "999"),
            ("api_hash", "new_hash"),
            ("phone", "+7111"),
            ("channel_id", "new_ch"),
            ("download_dir", "/tmp/new"),
            ("session_name", "new_session"),
            ("startup_scan_limit", "50"),
            ("download_concurrency", "1"),
            ("use_mtproxy", "on"),
            ("mtproxy_link", "proxy://link"),
        ]);
        let form = form_from_request(&BTreeMap::new(), &env_none, &data);
        assert_eq!(form.api_id, "999");
        assert_eq!(form.api_hash, "new_hash");
        assert_eq!(form.channel_id, "new_ch");
        assert_eq!(form.download_dir, "/tmp/new");
        assert_eq!(form.session_name, "new_session");
        assert_eq!(form.startup_scan_limit, "50");
        assert_eq!(form.download_concurrency, "1");
        assert!(form.use_mtproxy);
        assert_eq!(form.mtproxy_link, "proxy://link");
        assert!(!form.use_sftp);
        assert!(!form.remember_me);
    }

    #[test]
    fn partial_update_keeps_saved_fields() {
        let saved = kv(&[
            ("API_HASH", "saved_hash"),
            ("USE_SFTP", "1"),
            ("SFTP_HOST", "sftp.example.com"),
            ("REMEMBER_ME", "1"),
        ]);
        let data = kv(&[("api_id", "777")]);
        let form = form_from_request(&saved, &env_none, &data);
        assert_eq!(form.api_id, "777");
        assert_eq!(form.api_hash, "saved_hash");
        // Full form submit was detected (api_id present), so unchecked
        // checkboxes are false just like the legacy handler.
        assert!(!form.use_sftp);
        assert!(!form.remember_me);
    }

    #[test]
    fn request_without_full_form_keys_keeps_saved_checkboxes() {
        let saved = kv(&[("USE_SFTP", "1"), ("REMEMBER_ME", "1")]);
        let data = kv(&[("proxy_host", "1.2.3.4")]);
        let form = form_from_request(&saved, &env_none, &data);
        assert_eq!(form.proxy_host, "1.2.3.4");
        assert!(form.use_sftp);
        assert!(form.remember_me);
    }

    #[test]
    fn submitted_values_are_trimmed_and_empty_session_defaults() {
        let data = kv(&[("api_id", " 42 "), ("session_name", "   ")]);
        let form = form_from_request(&BTreeMap::new(), &env_none, &data);
        assert_eq!(form.api_id, "42");
        assert_eq!(form.session_name, "user_session");
    }
}

// -- build_settings ---------------------------------------------------------

mod build_settings_tests {
    use super::*;

    #[test]
    fn valid_settings_are_built() {
        let form = form_from_pairs(&[
            ("api_id", "123"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "mychannel"),
            ("download_dir", "/tmp/dl"),
            ("session_name", "sess"),
            ("startup_scan_limit", "100"),
            ("download_concurrency", "5"),
        ]);
        let settings = build_settings(&form, true).expect("valid settings");
        assert_eq!(settings.api_id, Some(123));
        assert_eq!(settings.api_hash.as_deref(), Some("abc"));
        assert_eq!(settings.channel_id.as_deref(), Some("mychannel"));
        assert_eq!(settings.download_dir, PathBuf::from("/tmp/dl"));
        assert_eq!(settings.session_path, PathBuf::from("sess.session"));
        assert_eq!(settings.startup_scan_limit, 100);
        assert_eq!(settings.download_concurrency, 5);
        assert_eq!(settings.proxy, ProxyConfig::None);
        assert!(settings.sftp.is_none());
        assert!(settings.ftps.is_none());
    }

    #[test]
    fn missing_credentials_errors_like_legacy() {
        let form = form_from_pairs(&[("api_id", ""), ("api_hash", "abc"), ("phone", "+7999")]);
        let err = build_settings(&form, true).expect_err("missing api_id");
        assert_eq!(err, "Заполните API_ID, API_HASH и PHONE.");
    }

    #[test]
    fn invalid_api_id_errors_like_legacy() {
        let form = form_from_pairs(&[
            ("api_id", "0"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
        ]);
        let err = build_settings(&form, true).expect_err("api_id must be > 0");
        assert_eq!(err, "API_ID должен быть числом больше 0.");
    }

    #[test]
    fn missing_channel_errors_like_legacy() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", ""),
        ]);
        let err = build_settings(&form, true).expect_err("missing channel");
        assert_eq!(err, "Заполните CHANNEL_ID.");
    }

    #[test]
    fn require_channel_false_allows_empty_channel() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", ""),
        ]);
        let settings = build_settings(&form, false).expect("channel optional");
        assert_eq!(settings.channel_id, None);
    }

    #[test]
    fn negative_scan_limit_and_zero_concurrency_fall_back() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("startup_scan_limit", "-5"),
            ("download_concurrency", "0"),
        ]);
        let settings = build_settings(&form, true).expect("valid");
        assert_eq!(settings.startup_scan_limit, 200);
        assert_eq!(settings.download_concurrency, 1);
    }

    #[test]
    fn mtproxy_without_link_errors_like_legacy() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("proxy_type", "mtproxy"),
            ("use_mtproxy", "on"),
            ("mtproxy_link", ""),
        ]);
        let err = build_settings(&form, true).expect_err("missing mtproxy link");
        assert_eq!(err, "Включен MTProxy, но строка прокси пустая.");
    }

    #[test]
    fn legacy_use_mtproxy_checkbox_selects_mtproxy_when_type_none() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("use_mtproxy", "on"),
            (
                "mtproxy_link",
                "server=proxy.example&port=443&secret=0123456789abcdef0123456789abcdef",
            ),
        ]);
        let settings = build_settings(&form, true).expect("valid mtproxy");
        match settings.proxy {
            ProxyConfig::MtProxy { link, endpoint } => {
                assert_eq!(
                    link,
                    "server=proxy.example&port=443&secret=0123456789abcdef0123456789abcdef"
                );
                assert_eq!(endpoint.host, "proxy.example");
                assert_eq!(endpoint.port, 443);
            }
            other => panic!("expected mtproxy config, got {other:?}"),
        }
    }

    #[test]
    fn socks5_missing_host_errors_like_legacy() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("proxy_type", "socks5"),
            ("proxy_host", ""),
            ("proxy_port", "1080"),
        ]);
        let err = build_settings(&form, true).expect_err("missing socks host");
        assert_eq!(err, "Для SOCKS5 укажите host и port.");
    }

    #[test]
    fn http_missing_port_errors_with_upper_label() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("proxy_type", "http"),
            ("proxy_host", "1.2.3.4"),
            ("proxy_port", "0"),
        ]);
        let err = build_settings(&form, true).expect_err("missing http port");
        assert_eq!(err, "Для HTTP укажите host и port.");
    }

    #[test]
    fn socks5_ok_builds_typed_proxy() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("proxy_type", "socks5"),
            ("proxy_host", "1.2.3.4"),
            ("proxy_port", "1080"),
            ("proxy_username", "u"),
            ("proxy_password", "p"),
        ]);
        let settings = build_settings(&form, true).expect("valid socks5");
        match settings.proxy {
            ProxyConfig::Socks5 {
                host,
                port,
                username,
                password,
            } => {
                assert_eq!(host, "1.2.3.4");
                assert_eq!(port, 1080);
                assert_eq!(username.as_deref(), Some("u"));
                assert_eq!(password.as_deref(), Some("p"));
            }
            other => panic!("expected socks5 config, got {other:?}"),
        }
    }

    #[test]
    fn unknown_proxy_type_normalizes_to_none() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("proxy_type", "wat"),
            ("proxy_host", "1.2.3.4"),
            ("proxy_port", "1080"),
        ]);
        let settings = build_settings(&form, true).expect("valid");
        assert_eq!(settings.proxy, ProxyConfig::None);
    }

    #[test]
    fn sftp_missing_credentials_errors_like_legacy() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("use_sftp", "on"),
            ("sftp_host", ""),
            ("sftp_username", ""),
        ]);
        let err = build_settings(&form, true).expect_err("missing sftp creds");
        assert_eq!(err, "Для SFTP заполните host и username.");
    }

    #[test]
    fn sftp_enabled_builds_config_with_default_port_and_dir() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("use_sftp", "on"),
            ("sftp_host", "h"),
            ("sftp_username", "u"),
            ("sftp_port", "0"),
            ("sftp_remote_dir", ""),
        ]);
        let settings = build_settings(&form, true).expect("valid sftp");
        let sftp = settings.sftp.expect("sftp config");
        assert_eq!(sftp.host, "h");
        assert_eq!(sftp.username, "u");
        assert_eq!(sftp.port, 22);
        assert_eq!(sftp.remote_dir, "/uploads");
    }

    #[test]
    fn both_protocols_error_like_legacy() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("use_sftp", "on"),
            ("sftp_host", "h"),
            ("sftp_username", "u"),
            ("use_ftps", "on"),
            ("ftps_host", "h"),
            ("ftps_username", "u"),
        ]);
        let err = build_settings(&form, true).expect_err("both protocols");
        assert_eq!(
            err,
            "Одновременно можно включить только один протокол: SFTP или FTPS."
        );
    }

    #[test]
    fn ftps_missing_credentials_errors_like_legacy() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("use_ftps", "on"),
            ("ftps_host", ""),
            ("ftps_username", "u"),
        ]);
        let err = build_settings(&form, true).expect_err("missing ftps host");
        assert_eq!(err, "Для FTPS заполните host и username.");
    }

    #[test]
    fn ftps_passive_mode_is_forced_when_enabled() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("use_ftps", "on"),
            ("ftps_host", "h"),
            ("ftps_username", "u"),
        ]);
        let settings = build_settings(&form, true).expect("valid ftps");
        let ftps = settings.ftps.expect("ftps config");
        assert!(ftps.passive_mode);
    }

    #[test]
    fn ftps_invalid_encoding_and_security_fall_back() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "ch"),
            ("use_ftps", "on"),
            ("ftps_host", "h"),
            ("ftps_username", "u"),
            ("ftps_encoding", "xyz"),
            ("ftps_security_mode", "unknown"),
            ("ftps_upload_concurrency", "0"),
            ("ftps_port", "0"),
        ]);
        let settings = build_settings(&form, true).expect("valid ftps");
        let ftps = settings.ftps.expect("ftps config");
        assert_eq!(ftps.encoding, "auto");
        assert_eq!(ftps.security_mode, "explicit");
        assert_eq!(ftps.upload_concurrency, 1);
        assert_eq!(ftps.port, 21);
    }
}

// -- persistence entries ----------------------------------------------------

mod entries_tests {
    use super::*;

    #[test]
    fn remember_me_and_periodic_check_entries() {
        assert_eq!(
            remember_me_entry(true),
            ("REMEMBER_ME".to_string(), "1".to_string())
        );
        assert_eq!(
            remember_me_entry(false),
            ("REMEMBER_ME".to_string(), "0".to_string())
        );
        assert_eq!(
            enable_periodic_checks_entry(true),
            ("ENABLE_PERIODIC_CHECKS".to_string(), "1".to_string())
        );
        assert_eq!(
            enable_periodic_checks_entry(false),
            ("ENABLE_PERIODIC_CHECKS".to_string(), "0".to_string())
        );
    }

    #[test]
    fn settings_entries_mirror_legacy_store_settings_keys() {
        let form = form_from_pairs(&[
            ("api_id", "123"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "@ch"),
            ("download_dir", "/tmp/dl"),
            ("session_name", "sess"),
            ("startup_scan_limit", "100"),
            ("download_concurrency", "5"),
            ("use_sftp", "on"),
            ("sftp_host", "h"),
            ("sftp_port", "2222"),
            ("sftp_username", "u"),
            ("sftp_password", "p"),
            ("sftp_remote_dir", "/books"),
            ("cleanup_local_after_sftp", "on"),
            ("ftps_verify_tls", "on"),
            ("ftps_passive_mode", "on"),
            ("ftps_verify_hash", "on"),
        ]);
        let settings = build_settings(&form, true).expect("valid");
        let entries = settings_entries(&form, &settings);

        let expected = [
            ("API_ID", "123"),
            ("API_HASH", "abc"),
            ("PHONE", "+7999"),
            ("CHANNEL_ID", "@ch"),
            ("DOWNLOAD_DIR", "/tmp/dl"),
            ("SESSION_NAME", "sess"),
            ("STARTUP_SCAN_LIMIT", "100"),
            ("DOWNLOAD_CONCURRENCY", "5"),
            ("USE_MTPROXY", "0"),
            ("MTPROXY_LINK", ""),
            ("PROXY_TYPE", "none"),
            ("PROXY_HOST", ""),
            ("PROXY_PORT", "0"),
            ("PROXY_USERNAME", ""),
            ("PROXY_PASSWORD", ""),
            ("USE_SFTP", "1"),
            ("SFTP_HOST", "h"),
            ("SFTP_PORT", "2222"),
            ("SFTP_USERNAME", "u"),
            ("SFTP_PASSWORD", "p"),
            ("SFTP_REMOTE_DIR", "/books"),
            ("CLEANUP_LOCAL_AFTER_SFTP", "1"),
            ("USE_FTPS", "0"),
            ("FTPS_HOST", ""),
            ("FTPS_PORT", "21"),
            ("FTPS_USERNAME", ""),
            ("FTPS_PASSWORD", ""),
            ("FTPS_REMOTE_DIR", "/uploads"),
            ("FTPS_ENCODING", "auto"),
            ("FTPS_VERIFY_TLS", "1"),
            ("FTPS_PASSIVE_MODE", "1"),
            ("FTPS_SECURITY_MODE", "explicit"),
            ("FTPS_UPLOAD_CONCURRENCY", "2"),
            ("FTPS_VERIFY_HASH", "1"),
            ("CLEANUP_LOCAL_AFTER_FTPS", "0"),
        ];
        for (key, value) in expected {
            assert_eq!(
                entry_value(&entries, key).as_deref(),
                Some(value),
                "unexpected value for {key}"
            );
        }
        assert_eq!(entries.len(), expected.len());
    }

    #[test]
    fn disabled_ftps_configuration_is_preserved_in_entries() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "@ch"),
            ("ftps_host", "ftps.example.com"),
            ("ftps_username", "u"),
            ("ftps_password", "p"),
            ("ftps_remote_dir", "/remote"),
            ("ftps_encoding", "cp1251"),
            ("ftps_port", "2121"),
            ("ftps_passive_mode", "on"),
        ]);
        let settings = build_settings(&form, true).expect("valid");
        assert!(settings.ftps.is_none());
        let entries = settings_entries(&form, &settings);
        assert_eq!(entry_value(&entries, "USE_FTPS").as_deref(), Some("0"));
        assert_eq!(
            entry_value(&entries, "FTPS_HOST").as_deref(),
            Some("ftps.example.com")
        );
        assert_eq!(entry_value(&entries, "FTPS_PORT").as_deref(), Some("2121"));
        assert_eq!(
            entry_value(&entries, "FTPS_ENCODING").as_deref(),
            Some("cp1251")
        );
        assert_eq!(
            entry_value(&entries, "FTPS_REMOTE_DIR").as_deref(),
            Some("/remote")
        );
        assert_eq!(
            entry_value(&entries, "FTPS_PASSIVE_MODE").as_deref(),
            Some("1")
        );
    }

    #[test]
    fn socks5_entries_store_resolved_proxy_fields() {
        let form = form_from_pairs(&[
            ("api_id", "1"),
            ("api_hash", "abc"),
            ("phone", "+7999"),
            ("channel_id", "@ch"),
            ("proxy_type", "socks5"),
            ("proxy_host", "1.2.3.4"),
            ("proxy_port", "1080"),
            ("proxy_username", "u"),
            ("proxy_password", "p"),
        ]);
        let settings = build_settings(&form, true).expect("valid");
        let entries = settings_entries(&form, &settings);
        assert_eq!(entry_value(&entries, "USE_MTPROXY").as_deref(), Some("0"));
        assert_eq!(
            entry_value(&entries, "PROXY_TYPE").as_deref(),
            Some("socks5")
        );
        assert_eq!(
            entry_value(&entries, "PROXY_HOST").as_deref(),
            Some("1.2.3.4")
        );
        assert_eq!(entry_value(&entries, "PROXY_PORT").as_deref(), Some("1080"));
        assert_eq!(
            entry_value(&entries, "PROXY_USERNAME").as_deref(),
            Some("u")
        );
        assert_eq!(
            entry_value(&entries, "PROXY_PASSWORD").as_deref(),
            Some("p")
        );
    }
}

// -- urlencoded body parsing ------------------------------------------------

mod parse_form_tests {
    use super::*;

    #[test]
    fn parse_form_decodes_percent_and_plus_and_last_duplicate_wins() {
        let parsed =
            parse_form_urlencoded("api_id=123&api_hash=a%2Bb&phone=%2B7999&extra=x+y&api_id=456");
        assert_eq!(parsed.get("api_id").map(String::as_str), Some("456"));
        assert_eq!(parsed.get("api_hash").map(String::as_str), Some("a+b"));
        assert_eq!(parsed.get("phone").map(String::as_str), Some("+7999"));
        assert_eq!(parsed.get("extra").map(String::as_str), Some("x y"));
    }

    #[test]
    fn parse_form_handles_empty_body_and_valueless_keys() {
        assert!(parse_form_urlencoded("").is_empty());
        let parsed = parse_form_urlencoded("remember_me=on&lonely");
        assert_eq!(parsed.get("remember_me").map(String::as_str), Some("on"));
        assert_eq!(parsed.get("lonely").map(String::as_str), Some(""));
    }
}

// -- HTTP handlers ----------------------------------------------------------

#[derive(Default)]
struct MemoryStore {
    values: Mutex<BTreeMap<String, String>>,
}

impl MemoryStore {
    fn new(pairs: &[(&str, &str)]) -> Self {
        Self {
            values: Mutex::new(kv(pairs)),
        }
    }

    fn snapshot(&self) -> BTreeMap<String, String> {
        self.values.lock().expect("store lock").clone()
    }
}

#[async_trait]
impl SettingsStore for MemoryStore {
    async fn load_all(&self) -> Result<BTreeMap<String, String>, String> {
        Ok(self.snapshot())
    }

    async fn save_all(&self, entries: &[(String, String)]) -> Result<(), String> {
        let mut values = self.values.lock().expect("store lock");
        for (key, value) in entries {
            values.insert(key.clone(), value.clone());
        }
        Ok(())
    }
}

fn app_with_store(store: Arc<dyn SettingsStore>, state: Arc<AppState>) -> Router {
    router(AppDeps::new(state, test_settings()).with_settings_store(store))
}

async fn send(app: Router, request: Request<Body>) -> (StatusCode, String, String) {
    let response = app.oneshot(request).await.expect("router responds");
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    let body = String::from_utf8(body.to_vec()).expect("html body is utf-8");
    (status, content_type, body)
}

async fn get_root(app: Router) -> (StatusCode, String, String) {
    let request = Request::builder()
        .uri("/")
        .method("GET")
        .body(Body::empty())
        .expect("request builds");
    send(app, request).await
}

async fn post_start(app: Router, body: &str) -> (StatusCode, String, String) {
    let request = Request::builder()
        .uri("/start")
        .method("POST")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(body.to_string()))
        .expect("request builds");
    send(app, request).await
}

#[tokio::test]
async fn index_form_renders_default_form_without_store() {
    let app = router(AppDeps::new(Arc::new(AppState::new()), test_settings()));
    let (status, content_type, html) = get_root(app).await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type.starts_with("text/html"),
        "unexpected content-type: {content_type}"
    );
    assert!(html.contains("TelegramAudioBookDownloader"));
    assert!(html.contains("name=\"startup_scan_limit\" value=\"200\""));
    assert!(html.contains("name=\"download_concurrency\" value=\"3\""));
    assert!(html.contains("name=\"session_name\" value=\"user_session\""));
    assert!(html.contains("id=\"remember_me\" type=\"checkbox\" name=\"remember_me\" checked"));
    assert!(html.contains("id=\"use_sftp\" type=\"checkbox\" name=\"use_sftp\" >"));
    assert!(!html.contains("class=\"result-banner show\""));
}

#[tokio::test]
async fn index_form_renders_saved_settings_from_store() {
    let store = Arc::new(MemoryStore::new(&[
        ("API_ID", "12345"),
        ("API_HASH", "hash"),
        ("PHONE", "+7999"),
        ("CHANNEL_ID", "@saved"),
        ("SESSION_NAME", "saved_session"),
        ("STARTUP_SCAN_LIMIT", "50"),
        ("DOWNLOAD_CONCURRENCY", "7"),
        ("USE_SFTP", "1"),
        ("SFTP_HOST", "sftp.example.com"),
        ("REMEMBER_ME", "0"),
        ("ENABLE_PERIODIC_CHECKS", "1"),
    ]));
    let app = app_with_store(store, Arc::new(AppState::new()));
    let (status, _, html) = get_root(app).await;

    assert_eq!(status, StatusCode::OK);
    assert!(html.contains("name=\"api_id\" value=\"12345\""));
    assert!(html.contains("name=\"session_name\" value=\"saved_session\""));
    assert!(html.contains("name=\"startup_scan_limit\" value=\"50\""));
    assert!(html.contains("name=\"download_concurrency\" value=\"7\""));
    assert!(html.contains("id=\"channel_id\" name=\"channel_id\" value=\"@saved\""));
    assert!(html.contains("id=\"use_sftp\" type=\"checkbox\" name=\"use_sftp\" checked"));
    assert!(html.contains("id=\"remember_me\" type=\"checkbox\" name=\"remember_me\" >"));
    assert!(html.contains(
        "id=\"enable_periodic_checks\" type=\"checkbox\" name=\"enable_periodic_checks\" checked"
    ));
}

#[tokio::test]
async fn start_form_validation_error_rerenders_form_with_http_200() {
    let store = Arc::new(MemoryStore::default());
    let state = Arc::new(AppState::new());
    let app = app_with_store(store.clone(), state.clone());

    let (status, content_type, html) = post_start(
        app,
        "api_id=&api_hash=&phone=&channel_id=&startup_scan_limit=200&download_concurrency=3",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(content_type.starts_with("text/html"));
    assert!(html.contains("Заполните API_ID, API_HASH и PHONE."));
    assert!(html.contains("id=\"result-banner\" class=\"result-banner show\""));
    assert!(store.snapshot().is_empty(), "invalid form must not persist");
    assert!(!state.status().running, "invalid form must not start");
}

#[tokio::test]
async fn start_form_missing_channel_rerenders_with_message() {
    let store = Arc::new(MemoryStore::default());
    let state = Arc::new(AppState::new());
    let app = app_with_store(store.clone(), state.clone());

    let (status, _, html) = post_start(
        app,
        "api_id=123&api_hash=abc&phone=%2B7999&channel_id=&startup_scan_limit=200&download_concurrency=3",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(html.contains("Заполните CHANNEL_ID."));
    assert!(store.snapshot().is_empty());
    assert!(!state.status().running);
}

#[tokio::test]
async fn start_form_saves_settings_then_starts_run() {
    let store = Arc::new(MemoryStore::default());
    let state = Arc::new(AppState::new());
    let app = app_with_store(store.clone(), state.clone());

    let body = "api_id=12345&api_hash=abc&phone=%2B7999&channel_id=%40demo\
        &download_dir=%2Ftmp%2Fdl&session_name=manual_session\
        &startup_scan_limit=50&download_concurrency=2\
        &remember_me=on&enable_periodic_checks=on\
        &ftps_verify_tls=on&ftps_passive_mode=on&ftps_verify_hash=on";
    let (status, content_type, html) = post_start(app, body).await;

    assert_eq!(status, StatusCode::OK);
    assert!(content_type.starts_with("text/html"));
    assert!(html.contains("Загрузчик запущен (manual)."));
    assert!(html.contains("id=\"result-banner\" class=\"result-banner show\""));

    let saved = store.snapshot();
    let expected = [
        ("API_ID", "12345"),
        ("API_HASH", "abc"),
        ("PHONE", "+7999"),
        ("CHANNEL_ID", "@demo"),
        ("DOWNLOAD_DIR", "/tmp/dl"),
        ("SESSION_NAME", "manual_session"),
        ("STARTUP_SCAN_LIMIT", "50"),
        ("DOWNLOAD_CONCURRENCY", "2"),
        ("PROXY_TYPE", "none"),
        ("USE_SFTP", "0"),
        ("USE_FTPS", "0"),
        ("FTPS_VERIFY_TLS", "1"),
        ("FTPS_PASSIVE_MODE", "1"),
        ("FTPS_VERIFY_HASH", "1"),
        ("REMEMBER_ME", "1"),
        ("ENABLE_PERIODIC_CHECKS", "1"),
    ];
    for (key, value) in expected {
        assert_eq!(
            saved.get(key).map(String::as_str),
            Some(value),
            "unexpected stored value for {key}"
        );
    }

    let status = state.status();
    assert!(status.running);
    assert_eq!(status.mode, "download");
    assert_eq!(status.message, "Скачивание запущено (manual).");
    assert_eq!(status.configured_concurrency, 2);
    assert_eq!(status.current_concurrency, 2);
    assert_eq!(status.downloaded, 0);
    assert_eq!(status.failed, 0);
    assert_eq!(status.skipped, 0);
}

#[tokio::test]
async fn saved_settings_round_trip_into_the_next_index_render() {
    let store = Arc::new(MemoryStore::default());
    let state = Arc::new(AppState::new());

    let body = "api_id=12345&api_hash=abc&phone=%2B7999&channel_id=%40demo\
        &download_dir=%2Ftmp%2Fdl&session_name=rt_session\
        &startup_scan_limit=50&download_concurrency=2&remember_me=on";
    let (status, _, _) = post_start(app_with_store(store.clone(), state.clone()), body).await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, html) = get_root(app_with_store(store, state)).await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains("name=\"api_id\" value=\"12345\""));
    assert!(html.contains("name=\"channel_id\" value=\"@demo\""));
    assert!(html.contains("name=\"session_name\" value=\"rt_session\""));
    assert!(html.contains("name=\"download_dir\" value=\"/tmp/dl\""));
    assert!(html.contains("name=\"startup_scan_limit\" value=\"50\""));
    assert!(html.contains("name=\"download_concurrency\" value=\"2\""));
    assert!(html.contains("id=\"remember_me\" type=\"checkbox\" name=\"remember_me\" checked"));
}

#[tokio::test]
async fn start_form_without_store_still_renders_validation_errors() {
    let app = router(AppDeps::new(Arc::new(AppState::new()), test_settings()));
    let (status, _, html) =
        post_start(app, "api_id=bad&api_hash=abc&phone=%2B7999&channel_id=@ch").await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains("API_ID должен быть числом больше 0."));
}
