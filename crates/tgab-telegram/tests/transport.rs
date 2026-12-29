//! Pure-parsing tests for the proxy transport wiring (no network).
//!
//! The support matrix these tests encode lives in
//! `docs/spikes/grammers-proxy.md`: SOCKS5 is supported through grammers'
//! `proxy` feature, HTTP CONNECT and MTProxy/Fake-TLS are rejected with an
//! explicit error instead of being silently ignored.

use std::collections::BTreeMap;

use grammers_client::sender::ConnectionParams;
use tgab_config::{MtProxyEndpoint, MtProxySecretKind, ProxyConfig, load_settings};
use tgab_telegram::transport::{TransportError, connection_params, proxy_url};

fn socks5(host: &str, port: u16, username: Option<&str>, password: Option<&str>) -> ProxyConfig {
    ProxyConfig::Socks5 {
        host: host.to_string(),
        port,
        username: username.map(str::to_string),
        password: password.map(str::to_string),
    }
}

fn http(host: &str, port: u16, username: Option<&str>, password: Option<&str>) -> ProxyConfig {
    ProxyConfig::Http {
        host: host.to_string(),
        port,
        username: username.map(str::to_string),
        password: password.map(str::to_string),
    }
}

fn mtproxy(kind: MtProxySecretKind, secret: &str) -> ProxyConfig {
    ProxyConfig::MtProxy {
        link: format!("server=proxy.example.com&port=443&secret={secret}"),
        endpoint: MtProxyEndpoint {
            host: "proxy.example.com".to_string(),
            port: 443,
            secret: secret.to_string(),
            kind,
            raw_secret: secret.to_string(),
        },
    }
}

fn load_with(env_pairs: &[(&str, &str)]) -> ProxyConfig {
    let env: BTreeMap<String, String> = env_pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    let env_fn = |key: &str| env.get(key).cloned();
    load_settings(&env_fn, &BTreeMap::new())
        .expect("settings load")
        .proxy
}

#[test]
fn direct_connection_uses_no_proxy() {
    assert_eq!(proxy_url(&ProxyConfig::None), Ok(None));
    let params: ConnectionParams = connection_params(&ProxyConfig::None).expect("direct params");
    assert_eq!(params.proxy_url, None);
}

#[test]
fn socks5_without_credentials_builds_url_and_wires_params() {
    let cfg = socks5("127.0.0.1", 1080, None, None);
    assert_eq!(
        proxy_url(&cfg).expect("socks5 url").as_deref(),
        Some("socks5://127.0.0.1:1080")
    );
    let params = connection_params(&cfg).expect("socks5 params");
    assert_eq!(params.proxy_url.as_deref(), Some("socks5://127.0.0.1:1080"));
}

#[test]
fn socks5_with_credentials_builds_url() {
    let cfg = socks5("proxy.local", 9050, Some("alice"), Some("secret"));
    assert_eq!(
        proxy_url(&cfg).expect("socks5 url").as_deref(),
        Some("socks5://alice:secret@proxy.local:9050")
    );
}

#[test]
fn socks5_username_without_password_builds_url() {
    let cfg = socks5("proxy.local", 9050, Some("alice"), None);
    assert_eq!(
        proxy_url(&cfg).expect("socks5 url").as_deref(),
        Some("socks5://alice@proxy.local:9050")
    );
}

#[test]
fn socks5_ipv6_host_is_bracketed() {
    let cfg = socks5("::1", 1080, None, None);
    assert_eq!(
        proxy_url(&cfg).expect("socks5 url").as_deref(),
        Some("socks5://[::1]:1080")
    );
}

#[test]
fn socks5_rejects_credentials_that_need_percent_encoding() {
    // grammers 0.12 hands the URL's percent-encoded userinfo verbatim to
    // tokio-socks, so credentials needing escaping would silently fail auth.
    for (user, pass) in [
        (Some("alice"), Some("p@ss word")),
        (Some("al ice"), Some("secret")),
        (Some("alice"), Some("pa:ss")),
    ] {
        let cfg = socks5("proxy.local", 9050, user, pass);
        assert_eq!(
            proxy_url(&cfg),
            Err(TransportError::CredentialsNotUrlSafe),
            "credentials {user:?}/{pass:?} must be rejected"
        );
    }
}

#[test]
fn socks5_rejects_password_without_username() {
    let cfg = socks5("proxy.local", 9050, None, Some("secret"));
    assert_eq!(
        proxy_url(&cfg),
        Err(TransportError::PasswordWithoutUsername)
    );
}

#[test]
fn socks5_rejects_empty_host_and_zero_port() {
    assert_eq!(
        proxy_url(&socks5("", 1080, None, None)),
        Err(TransportError::EmptyHost)
    );
    assert_eq!(
        proxy_url(&socks5("   ", 1080, None, None)),
        Err(TransportError::EmptyHost)
    );
    assert_eq!(
        proxy_url(&socks5("127.0.0.1", 0, None, None)),
        Err(TransportError::InvalidPort)
    );
}

#[test]
fn http_proxy_is_rejected_with_sidecar_hint() {
    let cfg = http("proxy.local", 8080, Some("alice"), Some("secret"));
    let err = proxy_url(&cfg).expect_err("http proxy must not be accepted");
    assert_eq!(err, TransportError::HttpUnsupported);
    let message = err.to_string();
    assert!(
        message.contains("sidecar"),
        "error must point at the sidecar fallback: {message}"
    );
    assert!(
        connection_params(&cfg).is_err(),
        "connection_params must not silently drop an HTTP proxy"
    );
}

#[test]
fn mtproxy_is_rejected_with_sidecar_hint() {
    let cfg = mtproxy(MtProxySecretKind::Plain, "0123456789abcdef0123456789abcdef");
    let err = proxy_url(&cfg).expect_err("mtproxy must not be accepted");
    assert_eq!(err, TransportError::MtProxySidecarRequired);
    let message = err.to_string();
    assert!(
        message.contains("sidecar"),
        "error must point at the sidecar fallback: {message}"
    );
    assert!(
        connection_params(&cfg).is_err(),
        "connection_params must not silently drop an MTProxy"
    );
}

#[test]
fn fake_tls_mtproxy_is_rejected_with_sidecar_hint() {
    let cfg = mtproxy(
        MtProxySecretKind::Ee,
        "0123456789abcdef0123456789abcdef636c6f7564666c6172652e636f6d",
    );
    let err = proxy_url(&cfg).expect_err("fake-tls mtproxy must not be accepted");
    assert_eq!(err, TransportError::MtProxySidecarRequired);
    assert!(err.to_string().contains("Fake-TLS") || err.to_string().contains("sidecar"));
}

#[test]
fn environment_socks5_settings_wire_through_to_connection_params() {
    let proxy = load_with(&[
        ("PROXY_TYPE", "socks5"),
        ("PROXY_HOST", "127.0.0.1"),
        ("PROXY_PORT", "1080"),
        ("PROXY_USERNAME", "alice"),
        ("PROXY_PASSWORD", "secret"),
    ]);
    let params = connection_params(&proxy).expect("env socks5 params");
    assert_eq!(
        params.proxy_url.as_deref(),
        Some("socks5://alice:secret@127.0.0.1:1080")
    );
}

#[test]
fn environment_http_settings_are_rejected_not_ignored() {
    let proxy = load_with(&[
        ("PROXY_TYPE", "http"),
        ("PROXY_HOST", "proxy.local"),
        ("PROXY_PORT", "8080"),
    ]);
    assert_eq!(proxy_url(&proxy), Err(TransportError::HttpUnsupported));
}
