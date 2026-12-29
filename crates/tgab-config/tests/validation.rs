//! Ports the validation cases from `legacy-python/tests/test_config.py` plus the
//! QR-era relaxations of T3.3.

use std::collections::{BTreeMap, HashMap};

use tgab_config::{ConfigError, ProxyConfig, load_settings};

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
) -> Result<tgab_config::Settings, ConfigError> {
    let env = env_map(env_pairs);
    let db = db_map(db_pairs);
    let env_fn = |key: &str| env.get(key).cloned();
    load_settings(&env_fn, &db)
}

fn expect_error(env_pairs: &[(&str, &str)], expected: &str) {
    let err = load_with(env_pairs, &[]).expect_err(&format!("expected error: {expected}"));
    assert!(
        err.to_string().contains(expected),
        "expected error containing {expected:?}, got {err:?}"
    );
}

const PLAIN_SECRET: &str = "0123456789abcdef0123456789abcdef";

#[test]
fn invalid_api_id_is_rejected() {
    expect_error(&[("API_ID", "abc")], "API_ID must be an integer");
}

#[test]
fn negative_scan_limit_is_rejected() {
    expect_error(
        &[("STARTUP_SCAN_LIMIT", "-1")],
        "STARTUP_SCAN_LIMIT must be >= 0",
    );
}

#[test]
fn download_concurrency_below_one_is_rejected() {
    expect_error(
        &[("DOWNLOAD_CONCURRENCY", "0")],
        "DOWNLOAD_CONCURRENCY must be >= 1",
    );
    expect_error(
        &[("DOWNLOAD_CONCURRENCY", "-3")],
        "DOWNLOAD_CONCURRENCY must be >= 1",
    );
}

#[test]
fn socks5_without_host_or_port_is_rejected() {
    expect_error(
        &[("PROXY_TYPE", "socks5")],
        "PROXY_TYPE=socks5 requires PROXY_HOST and PROXY_PORT.",
    );
    expect_error(
        &[("PROXY_TYPE", "socks5"), ("PROXY_PORT", "1081")],
        "PROXY_TYPE=socks5 requires PROXY_HOST and PROXY_PORT.",
    );
    expect_error(
        &[
            ("PROXY_TYPE", "socks5"),
            ("PROXY_HOST", "127.0.0.1"),
            ("PROXY_PORT", "0"),
        ],
        "PROXY_TYPE=socks5 requires PROXY_HOST and PROXY_PORT.",
    );
}

#[test]
fn http_proxy_requires_host_and_port() {
    expect_error(
        &[("PROXY_TYPE", "http")],
        "PROXY_TYPE=http requires PROXY_HOST and PROXY_PORT.",
    );
    expect_error(
        &[
            ("PROXY_TYPE", "http"),
            ("PROXY_HOST", "proxy.local"),
            ("PROXY_PORT", "0"),
        ],
        "PROXY_TYPE=http requires PROXY_HOST and PROXY_PORT.",
    );
}

#[test]
fn mtproxy_without_link_is_rejected() {
    expect_error(
        &[("USE_MTPROXY", "1")],
        "PROXY_TYPE=mtproxy / USE_MTPROXY enabled but MTPROXY_LINK is empty.",
    );
    expect_error(
        &[("PROXY_TYPE", "mtproxy")],
        "PROXY_TYPE=mtproxy / USE_MTPROXY enabled but MTPROXY_LINK is empty.",
    );
    // Non-empty but invalid link still errors.
    expect_error(
        &[("PROXY_TYPE", "mtproxy"), ("MTPROXY_LINK", "garbage")],
        "Invalid MTPROXY_LINK",
    );
}

#[test]
fn sftp_enabled_requires_host_and_username() {
    expect_error(
        &[("USE_SFTP", "1")],
        "USE_SFTP is enabled but SFTP_HOST/SFTP_USERNAME is empty.",
    );
    expect_error(
        &[("USE_SFTP", "1"), ("SFTP_HOST", "h")],
        "USE_SFTP is enabled but SFTP_HOST/SFTP_USERNAME is empty.",
    );
    // Disabled SFTP does not validate its fields.
    assert!(load_with(&[("SFTP_HOST", "")], &[]).is_ok());
}

#[test]
fn ftps_enabled_requires_host_and_username() {
    expect_error(
        &[("USE_FTPS", "1")],
        "USE_FTPS is enabled but FTPS_HOST/FTPS_USERNAME is empty.",
    );
    expect_error(
        &[("USE_FTPS", "1"), ("FTPS_USERNAME", "u")],
        "USE_FTPS is enabled but FTPS_HOST/FTPS_USERNAME is empty.",
    );
}

#[test]
fn both_sftp_and_ftps_enabled_is_an_error() {
    expect_error(
        &[
            ("USE_SFTP", "1"),
            ("SFTP_HOST", "h"),
            ("SFTP_USERNAME", "u"),
            ("USE_FTPS", "1"),
            ("FTPS_HOST", "h2"),
            ("FTPS_USERNAME", "u2"),
        ],
        "USE_SFTP and USE_FTPS cannot be enabled together.",
    );
}

#[test]
fn ftps_forces_passive_mode_true_when_enabled() {
    let s = load_with(
        &[
            ("USE_FTPS", "1"),
            ("FTPS_HOST", "ftps.example.com"),
            ("FTPS_USERNAME", "user"),
            ("FTPS_PASSIVE_MODE", "0"),
        ],
        &[],
    )
    .expect("ftps enabled with active mode requested");
    let ftps = s.ftps.expect("ftps config present");
    assert!(ftps.passive_mode, "passive mode must be forced on");
}

#[test]
fn ftps_disabled_keeps_parsed_passive_flag_without_validation() {
    let s = load_with(&[("USE_FTPS", "0"), ("FTPS_PASSIVE_MODE", "0")], &[]).expect("ftps off");
    assert_eq!(s.ftps, None);
}

#[test]
fn empty_channel_and_api_credentials_are_allowed() {
    let s = load_with(
        &[
            ("API_ID", "   "),
            ("API_HASH", ""),
            ("CHANNEL_ID", "   "),
            ("PROXY_TYPE", "none"),
        ],
        &[],
    )
    .expect("QR-era relaxations allow empty credentials");
    assert_eq!(s.api_id, None);
    assert_eq!(s.api_hash, None);
    assert_eq!(s.channel_id, None);
    assert_eq!(s.proxy, ProxyConfig::None);
}

#[test]
fn minimal_valid_sftp_and_ftps_configs_pass_validation() {
    let sftp = load_with(
        &[
            ("USE_SFTP", "1"),
            ("SFTP_HOST", "h"),
            ("SFTP_USERNAME", "u"),
        ],
        &[],
    )
    .expect("valid sftp");
    assert!(sftp.sftp.is_some());

    let ftps = load_with(
        &[
            ("USE_FTPS", "1"),
            ("FTPS_HOST", "h"),
            ("FTPS_USERNAME", "u"),
        ],
        &[],
    )
    .expect("valid ftps");
    assert!(ftps.ftps.is_some());

    let mtproxy = load_with(
        &[
            ("PROXY_TYPE", "mtproxy"),
            (
                "MTPROXY_LINK",
                &format!("server=proxy.example.com&port=443&secret={PLAIN_SECRET}"),
            ),
        ],
        &[],
    )
    .expect("valid mtproxy");
    assert!(matches!(mtproxy.proxy, ProxyConfig::MtProxy { .. }));
}
