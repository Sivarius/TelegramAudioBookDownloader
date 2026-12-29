//! Ports the loading/precedence cases from `legacy-python/tests/test_config.py`.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

use tgab_config::{
    ConfigError, FtpsConfig, MtProxySecretKind, ProxyConfig, Settings, SftpConfig, load_settings,
    to_bool,
};

fn env_map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

fn db_map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

fn load_with(
    env_pairs: &[(&str, &str)],
    db_pairs: &[(&str, &str)],
) -> Result<Settings, ConfigError> {
    let env = env_map(env_pairs);
    let db = db_map(db_pairs);
    let env_fn = |key: &str| env.get(key).cloned();
    load_settings(&env_fn, &db)
}

const PLAIN_SECRET: &str = "0123456789abcdef0123456789abcdef";

#[test]
fn to_bool_accepts_legacy_truthy_values() {
    for value in ["1", "true", "TRUE", "yes", "on", " true "] {
        assert!(to_bool(value), "expected truthy: {value:?}");
    }
    for value in ["0", "false", "no", "off", "", "maybe", "   "] {
        assert!(!to_bool(value), "expected falsy: {value:?}");
    }
}

#[test]
fn defaults_apply_when_env_and_db_empty() {
    let s = load_with(&[], &[]).expect("default settings load");
    assert_eq!(s.api_id, None);
    assert_eq!(s.api_hash, None);
    assert_eq!(s.channel_id, None);
    assert_eq!(s.download_dir, PathBuf::from("downloads"));
    assert_eq!(s.session_path, PathBuf::from("user_session.session"));
    assert_eq!(s.startup_scan_limit, 200);
    assert_eq!(s.download_concurrency, 3);
    assert_eq!(s.proxy, ProxyConfig::None);
    assert_eq!(s.sftp, None);
    assert_eq!(s.ftps, None);
    assert!(!s.cleanup_local_after_sftp);
    assert!(!s.cleanup_local_after_ftps);
    assert!(s.ftps_verify_hash);
    assert_eq!(s.auto_check_interval_secs, 7200);
    assert_eq!(s.app_host, "127.0.0.1");
    assert_eq!(s.app_port, 8080);
    assert!(s.open_browser);
    assert_eq!(s.log_level, "info");
}

#[test]
fn db_values_are_used_when_env_missing_or_blank() {
    let db = [
        ("API_ID", "12345"),
        ("API_HASH", "abc"),
        ("CHANNEL_ID", "@test"),
        ("DOWNLOAD_DIR", "/data/books"),
        ("SESSION_NAME", "my_session"),
        ("STARTUP_SCAN_LIMIT", "50"),
        ("DOWNLOAD_CONCURRENCY", "5"),
        ("AUTO_CHECK_INTERVAL_SECONDS", "60"),
        ("APP_HOST", "0.0.0.0"),
        ("APP_PORT", "9090"),
        ("OPEN_BROWSER", "0"),
        ("LOG_LEVEL", "debug"),
    ];
    let blank_env = [("API_ID", "   "), ("API_HASH", ""), ("CHANNEL_ID", "  ")];
    let s = load_with(&blank_env, &db).expect("settings from db");
    assert_eq!(s.api_id, Some(12345));
    assert_eq!(s.api_hash.as_deref(), Some("abc"));
    assert_eq!(s.channel_id.as_deref(), Some("@test"));
    assert_eq!(s.download_dir, PathBuf::from("/data/books"));
    assert_eq!(s.session_path, PathBuf::from("my_session.session"));
    assert_eq!(s.startup_scan_limit, 50);
    assert_eq!(s.download_concurrency, 5);
    assert_eq!(s.auto_check_interval_secs, 60);
    assert_eq!(s.app_host, "0.0.0.0");
    assert_eq!(s.app_port, 9090);
    assert!(!s.open_browser);
    assert_eq!(s.log_level, "debug");
}

#[test]
fn env_overrides_db_values() {
    let env = [
        ("API_ID", "99999"),
        ("API_HASH", "env_hash"),
        ("CHANNEL_ID", "@env"),
        ("DOWNLOAD_DIR", "env_downloads"),
        ("SESSION_NAME", "env_session"),
        ("STARTUP_SCAN_LIMIT", "7"),
        ("DOWNLOAD_CONCURRENCY", "9"),
        ("AUTO_CHECK_INTERVAL_SECONDS", "30"),
        ("APP_HOST", "10.0.0.5"),
        ("APP_PORT", "18080"),
        ("OPEN_BROWSER", "0"),
        ("LOG_LEVEL", "warn"),
    ];
    let db = [
        ("API_ID", "1"),
        ("API_HASH", "db_hash"),
        ("CHANNEL_ID", "@db"),
        ("DOWNLOAD_DIR", "db_downloads"),
        ("SESSION_NAME", "db_session"),
        ("STARTUP_SCAN_LIMIT", "100"),
        ("DOWNLOAD_CONCURRENCY", "2"),
        ("AUTO_CHECK_INTERVAL_SECONDS", "7200"),
        ("APP_HOST", "127.0.0.1"),
        ("APP_PORT", "8080"),
        ("OPEN_BROWSER", "1"),
        ("LOG_LEVEL", "info"),
    ];
    let s = load_with(&env, &db).expect("settings from env");
    assert_eq!(s.api_id, Some(99999));
    assert_eq!(s.api_hash.as_deref(), Some("env_hash"));
    assert_eq!(s.channel_id.as_deref(), Some("@env"));
    assert_eq!(s.download_dir, PathBuf::from("env_downloads"));
    assert_eq!(s.session_path, PathBuf::from("env_session.session"));
    assert_eq!(s.startup_scan_limit, 7);
    assert_eq!(s.download_concurrency, 9);
    assert_eq!(s.auto_check_interval_secs, 30);
    assert_eq!(s.app_host, "10.0.0.5");
    assert_eq!(s.app_port, 18080);
    assert!(!s.open_browser);
    assert_eq!(s.log_level, "warn");
}

#[test]
fn values_are_whitespace_trimmed() {
    let env = [
        ("API_ID", "  42  "),
        ("API_HASH", "  hash  "),
        ("CHANNEL_ID", "  @trim  "),
        ("DOWNLOAD_DIR", "  /data/x  "),
    ];
    let db = [
        ("SESSION_NAME", "  db_session  "),
        ("LOG_LEVEL", "  warn  "),
        ("APP_HOST", "  10.0.0.1  "),
        ("DOWNLOAD_DIR", "  /from/db  "),
    ];
    let s = load_with(&env, &db).expect("trimmed settings");
    assert_eq!(s.api_id, Some(42));
    assert_eq!(s.api_hash.as_deref(), Some("hash"));
    assert_eq!(s.channel_id.as_deref(), Some("@trim"));
    assert_eq!(s.download_dir, PathBuf::from("/data/x"));
    assert_eq!(s.session_path, PathBuf::from("db_session.session"));
    assert_eq!(s.log_level, "warn");
    assert_eq!(s.app_host, "10.0.0.1");
}

#[test]
fn explicit_session_path_beats_legacy_session_name() {
    let s = load_with(
        &[
            ("SESSION_PATH", "/data/telegram.session"),
            ("SESSION_NAME", "ignored"),
        ],
        &[("SESSION_NAME", "db_ignored")],
    )
    .expect("session path from env");
    assert_eq!(s.session_path, PathBuf::from("/data/telegram.session"));

    let s = load_with(
        &[("SESSION_PATH", "   ")],
        &[("SESSION_PATH", "/db/tg.session")],
    )
    .expect("session path from db");
    assert_eq!(s.session_path, PathBuf::from("/db/tg.session"));
}

#[test]
fn channel_id_falls_back_to_legacy_channel_env_alias() {
    let s = load_with(&[("CHANNEL", "  @alias  ")], &[]).expect("channel alias");
    assert_eq!(s.channel_id.as_deref(), Some("@alias"));
}

#[test]
fn proxy_defaults_to_none_for_unset_or_unknown_type() {
    assert_eq!(
        load_with(&[("PROXY_TYPE", "bogus")], &[])
            .expect("unknown proxy type")
            .proxy,
        ProxyConfig::None
    );
    // Legacy precedence: an explicit PROXY_TYPE=none wins over USE_MTPROXY=1.
    assert_eq!(
        load_with(&[("PROXY_TYPE", "none"), ("USE_MTPROXY", "1")], &[])
            .expect("none wins")
            .proxy,
        ProxyConfig::None
    );
}

#[test]
fn socks5_and_http_proxy_fields_are_parsed() {
    let socks = load_with(
        &[
            ("PROXY_TYPE", "socks5"),
            ("PROXY_HOST", " 127.0.0.1 "),
            ("PROXY_PORT", "1081"),
            ("PROXY_USERNAME", " user "),
            ("PROXY_PASSWORD", "   "),
        ],
        &[],
    )
    .expect("socks5 proxy")
    .proxy;
    assert_eq!(
        socks,
        ProxyConfig::Socks5 {
            host: "127.0.0.1".to_string(),
            port: 1081,
            username: Some("user".to_string()),
            password: None,
        }
    );

    // Default port for socks5 is 1080; http defaults to 8080.
    let socks_default = load_with(
        &[("PROXY_TYPE", "socks5"), ("PROXY_HOST", "127.0.0.1")],
        &[],
    )
    .expect("socks5 default port")
    .proxy;
    assert_eq!(
        socks_default,
        ProxyConfig::Socks5 {
            host: "127.0.0.1".to_string(),
            port: 1080,
            username: None,
            password: None,
        }
    );

    let http = load_with(
        &[
            ("PROXY_TYPE", "http"),
            ("PROXY_HOST", "proxy.local"),
            ("PROXY_USERNAME", "u"),
            ("PROXY_PASSWORD", "p"),
        ],
        &[],
    )
    .expect("http proxy")
    .proxy;
    assert_eq!(
        http,
        ProxyConfig::Http {
            host: "proxy.local".to_string(),
            port: 8080,
            username: Some("u".to_string()),
            password: Some("p".to_string()),
        }
    );
}

#[test]
fn legacy_use_mtproxy_flag_selects_mtproxy() {
    let link = format!("server=proxy.example.com&port=443&secret={PLAIN_SECRET}");
    let s =
        load_with(&[("USE_MTPROXY", "1"), ("MTPROXY_LINK", &link)], &[]).expect("mtproxy via flag");
    match s.proxy {
        ProxyConfig::MtProxy {
            link: got_link,
            endpoint,
        } => {
            assert_eq!(got_link, link);
            assert_eq!(endpoint.host, "proxy.example.com");
            assert_eq!(endpoint.port, 443);
            assert_eq!(endpoint.kind, MtProxySecretKind::Plain);
            assert_eq!(endpoint.raw_secret, PLAIN_SECRET);
        }
        other => panic!("expected MtProxy, got {other:?}"),
    }

    let s = load_with(&[("PROXY_TYPE", "mtproxy"), ("MTPROXY_LINK", &link)], &[])
        .expect("mtproxy via type");
    assert!(matches!(s.proxy, ProxyConfig::MtProxy { .. }));
}

#[test]
fn sftp_config_is_present_only_when_enabled() {
    let base_env = [
        ("SFTP_HOST", "sftp.example.com"),
        ("SFTP_USERNAME", "user"),
        ("SFTP_PASSWORD", "pass"),
    ];
    let disabled = load_with(&base_env, &[]).expect("sftp disabled");
    assert_eq!(disabled.sftp, None);

    let mut enabled = base_env.to_vec();
    enabled.push(("USE_SFTP", "1"));
    let s = load_with(&enabled, &[]).expect("sftp enabled");
    assert_eq!(
        s.sftp,
        Some(SftpConfig {
            host: "sftp.example.com".to_string(),
            port: 22,
            username: "user".to_string(),
            password: "pass".to_string(),
            remote_dir: "/uploads".to_string(),
        })
    );

    let custom = load_with(
        &[
            ("USE_SFTP", "yes"),
            ("SFTP_HOST", "h"),
            ("SFTP_PORT", "2222"),
            ("SFTP_USERNAME", "u"),
            ("SFTP_PASSWORD", "p"),
            ("SFTP_REMOTE_DIR", "/books"),
        ],
        &[],
    )
    .expect("custom sftp");
    let sftp = custom.sftp.expect("sftp config present");
    assert_eq!(sftp.port, 2222);
    assert_eq!(sftp.remote_dir, "/books");
}

#[test]
fn ftps_config_is_present_only_when_enabled_with_legacy_normalization() {
    let base_env = [
        ("USE_FTPS", "1"),
        ("FTPS_HOST", "ftps.example.com"),
        ("FTPS_USERNAME", "user"),
        ("FTPS_PASSWORD", "pass"),
    ];
    let s = load_with(&base_env, &[]).expect("ftps enabled");
    assert_eq!(
        s.ftps,
        Some(FtpsConfig {
            host: "ftps.example.com".to_string(),
            port: 21,
            username: "user".to_string(),
            password: "pass".to_string(),
            remote_dir: "/uploads".to_string(),
            encoding: "auto".to_string(),
            verify_tls: true,
            passive_mode: true,
            security_mode: "explicit".to_string(),
            upload_concurrency: 2,
        })
    );

    let disabled = load_with(
        &[
            ("USE_FTPS", "0"),
            ("FTPS_HOST", "ftps.example.com"),
            ("FTPS_USERNAME", "user"),
        ],
        &[],
    )
    .expect("ftps disabled");
    assert_eq!(disabled.ftps, None);

    let normalized = load_with(
        &[
            ("USE_FTPS", "1"),
            ("FTPS_HOST", "h"),
            ("FTPS_USERNAME", "u"),
            ("FTPS_PORT", "2121"),
            ("FTPS_ENCODING", " CP1251 "),
            ("FTPS_VERIFY_TLS", "0"),
            ("FTPS_PASSIVE_MODE", "0"),
            ("FTPS_SECURITY_MODE", "Implicit"),
            ("FTPS_UPLOAD_CONCURRENCY", "4"),
        ],
        &[],
    )
    .expect("normalized ftps");
    let ftps = normalized.ftps.expect("ftps config present");
    assert_eq!(ftps.port, 2121);
    assert_eq!(ftps.encoding, "cp1251");
    assert!(!ftps.verify_tls);
    // T3.3: passive mode is forced on whenever FTPS is enabled.
    assert!(ftps.passive_mode);
    assert_eq!(ftps.security_mode, "implicit");
    assert_eq!(ftps.upload_concurrency, 4);

    let unknown_values = load_with(
        &[
            ("USE_FTPS", "1"),
            ("FTPS_HOST", "h"),
            ("FTPS_USERNAME", "u"),
            ("FTPS_ENCODING", "bogus-charset"),
            ("FTPS_SECURITY_MODE", "bogus-mode"),
            ("FTPS_UPLOAD_CONCURRENCY", "0"),
        ],
        &[],
    )
    .expect("unknown ftps values fall back");
    let ftps = unknown_values.ftps.expect("ftps config present");
    assert_eq!(ftps.encoding, "auto");
    assert_eq!(ftps.security_mode, "explicit");
    assert_eq!(ftps.upload_concurrency, 1);
}

#[test]
fn cleanup_and_verify_flags_parse_as_legacy_booleans() {
    let s = load_with(
        &[
            ("CLEANUP_LOCAL_AFTER_SFTP", "yes"),
            ("CLEANUP_LOCAL_AFTER_FTPS", "1"),
            ("FTPS_VERIFY_HASH", "no"),
        ],
        &[],
    )
    .expect("flags parsed");
    assert!(s.cleanup_local_after_sftp);
    assert!(s.cleanup_local_after_ftps);
    assert!(!s.ftps_verify_hash);

    let defaults = load_with(&[], &[]).expect("flag defaults");
    assert!(defaults.ftps_verify_hash);
    assert!(!defaults.cleanup_local_after_sftp);
    assert!(!defaults.cleanup_local_after_ftps);
}

#[test]
fn all_keys_can_come_from_db() {
    let db = [
        ("PROXY_TYPE", "socks5"),
        ("PROXY_HOST", "10.0.0.2"),
        ("USE_SFTP", "1"),
        ("SFTP_HOST", "nas.local"),
        ("SFTP_USERNAME", "nas"),
        ("DOWNLOAD_DIR", "/from/db"),
    ];
    let s = load_with(&[], &db).expect("db-only settings");
    assert_eq!(
        s.proxy,
        ProxyConfig::Socks5 {
            host: "10.0.0.2".to_string(),
            port: 1080,
            username: None,
            password: None,
        }
    );
    let sftp = s.sftp.expect("sftp from db");
    assert_eq!(sftp.host, "nas.local");
    assert_eq!(s.download_dir, PathBuf::from("/from/db"));
}

#[test]
fn invalid_numeric_values_return_errors() {
    let err = load_with(&[("API_ID", "abc")], &[]).expect_err("invalid API_ID");
    assert!(
        err.to_string().contains("API_ID must be an integer"),
        "{err}"
    );

    let err = load_with(&[("STARTUP_SCAN_LIMIT", "-1")], &[]).expect_err("negative scan limit");
    assert!(
        err.to_string().contains("STARTUP_SCAN_LIMIT must be >= 0"),
        "{err}"
    );

    let err = load_with(&[("DOWNLOAD_CONCURRENCY", "0")], &[]).expect_err("zero concurrency");
    assert!(
        err.to_string()
            .contains("DOWNLOAD_CONCURRENCY must be >= 1"),
        "{err}"
    );
}
