//! T4.12 — `Settings.proxy` wiring tests (no Telegram network access).
//!
//! Covers the two entry points that build Telegram clients: `tgab qr-login`
//! (library startup in `tgab_cli::bootstrap` plus the real binary) and the
//! app-level `GrammersGateway`. The support matrix asserted here lives in
//! `docs/spikes/grammers-proxy.md`: SOCKS5 reaches the grammers constructor,
//! HTTP CONNECT and MTProxy fail startup with their `TransportError` message
//! and never fall back to a direct connection.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use tgab_cli::bootstrap::{
    connect_gateway, connect_qr_rpc, ensure_proxy_supported, grammers_qr_connector,
    load_settings_from_env_and_db, open_qr_rpc, resolve_api_credentials,
};
use tgab_config::{ProxyConfig, Settings, load_settings};
use tgab_store::settings_repo::SettingsRepo;
use tgab_store::test_support::{TestDb, test_database_url};
use tgab_telegram::login::{AuthorizedUser, LoginToken, QrRpc};
use tgab_telegram::transport::TransportError;

const MT_PROXY_LINK: &str =
    "server=proxy.example.com&port=443&secret=0123456789abcdef0123456789abcdef";

fn env_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
    let map: BTreeMap<String, String> = pairs
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    move |key: &str| map.get(key).cloned()
}

fn settings_from(pairs: &[(&str, &str)]) -> Settings {
    let env = env_of(pairs);
    load_settings(&env, &BTreeMap::new()).expect("test settings are valid")
}

/// QR RPC stub returned by the recording connector; never polled.
struct DummyRpc;

#[async_trait::async_trait]
impl QrRpc for DummyRpc {
    async fn export_token(&mut self, _except: &[i64]) -> Result<LoginToken> {
        Ok(LoginToken::Waiting)
    }

    async fn import_token(&mut self, _token: &[u8]) -> Result<()> {
        Ok(())
    }

    async fn check_password(&mut self, _password: &str) -> Result<AuthorizedUser> {
        bail!("dummy QR RPC is never authorized")
    }

    async fn migrate(&mut self, _dc_id: i32) -> Result<()> {
        Ok(())
    }
}

/// Captures every call the wiring makes into the grammers constructor.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ConnectCall {
    session: PathBuf,
    api_id: i32,
    api_hash: String,
    proxy: ProxyConfig,
}

#[derive(Default)]
struct RecordingConnector {
    calls: Mutex<Vec<ConnectCall>>,
}

impl RecordingConnector {
    fn new() -> Self {
        Self::default()
    }

    fn calls(&self) -> Vec<ConnectCall> {
        self.calls.lock().unwrap().clone()
    }

    fn connector(&self) -> impl Fn(&Path, i32, &str, &ProxyConfig) -> Result<Box<dyn QrRpc>> + '_ {
        move |session: &Path, api_id: i32, api_hash: &str, proxy: &ProxyConfig| {
            self.calls.lock().unwrap().push(ConnectCall {
                session: session.to_path_buf(),
                api_id,
                api_hash: api_hash.to_string(),
                proxy: proxy.clone(),
            });
            Ok(Box::new(DummyRpc) as Box<dyn QrRpc>)
        }
    }
}

fn assert_http_error(err: &anyhow::Error) {
    assert_eq!(
        format!("{err:#}"),
        TransportError::HttpUnsupported.to_string(),
        "expected the HTTP-unsupported TransportError message"
    );
}

fn assert_mtproxy_error(err: &anyhow::Error) {
    assert_eq!(
        format!("{err:#}"),
        TransportError::MtProxySidecarRequired.to_string(),
        "expected the MTProxy sidecar TransportError message"
    );
}

#[tokio::test]
async fn http_proxy_config_fails_startup_before_the_connector() {
    let dir = tempfile::tempdir().unwrap();
    let session = dir.path().join("telegram.session");
    let env = env_of(&[
        ("PROXY_TYPE", "http"),
        ("PROXY_HOST", "127.0.0.1"),
        ("PROXY_PORT", "8080"),
        ("API_ID", "12345"),
        ("API_HASH", "test-hash"),
    ]);
    let recorder = RecordingConnector::new();

    let err = open_qr_rpc(&env, &session, &recorder.connector())
        .await
        .err()
        .expect("PROXY_TYPE=http must fail startup");

    assert_http_error(&err);
    assert!(
        recorder.calls().is_empty(),
        "an unsupported proxy must never reach the grammers constructor"
    );
    assert!(
        !session.exists(),
        "the session file must not be created when the proxy is rejected"
    );
}

#[tokio::test]
async fn mtproxy_config_fails_startup_before_the_connector() {
    let dir = tempfile::tempdir().unwrap();
    let session = dir.path().join("telegram.session");
    let env = env_of(&[
        ("PROXY_TYPE", "mtproxy"),
        ("MTPROXY_LINK", MT_PROXY_LINK),
        ("API_ID", "12345"),
        ("API_HASH", "test-hash"),
    ]);
    let recorder = RecordingConnector::new();

    let err = open_qr_rpc(&env, &session, &recorder.connector())
        .await
        .err()
        .expect("PROXY_TYPE=mtproxy must fail startup");

    assert_mtproxy_error(&err);
    assert!(
        recorder.calls().is_empty(),
        "an unsupported proxy must never reach the grammers constructor"
    );
    assert!(!session.exists());
}

#[tokio::test]
async fn http_and_mtproxy_fail_with_the_real_grammers_connector() {
    let dir = tempfile::tempdir().unwrap();

    let http_session = dir.path().join("http.session");
    let http_env = env_of(&[
        ("PROXY_TYPE", "http"),
        ("PROXY_HOST", "127.0.0.1"),
        ("PROXY_PORT", "8080"),
        ("API_ID", "12345"),
        ("API_HASH", "test-hash"),
    ]);
    let err = open_qr_rpc(&http_env, &http_session, &grammers_qr_connector)
        .await
        .err()
        .expect("PROXY_TYPE=http must fail with the production connector");
    assert_http_error(&err);
    assert!(!http_session.exists());

    let mt_session = dir.path().join("mt.session");
    let mt_env = env_of(&[
        ("PROXY_TYPE", "mtproxy"),
        ("MTPROXY_LINK", MT_PROXY_LINK),
        ("API_ID", "12345"),
        ("API_HASH", "test-hash"),
    ]);
    let err = open_qr_rpc(&mt_env, &mt_session, &grammers_qr_connector)
        .await
        .err()
        .expect("PROXY_TYPE=mtproxy must fail with the production connector");
    assert_mtproxy_error(&err);
    assert!(!mt_session.exists());
}

#[tokio::test]
async fn socks5_config_reaches_the_connector() {
    let dir = tempfile::tempdir().unwrap();
    let session = dir.path().join("telegram.session");
    let env = env_of(&[
        ("PROXY_TYPE", "socks5"),
        ("PROXY_HOST", "10.0.0.5"),
        ("PROXY_PORT", "1080"),
        ("PROXY_USERNAME", "alice"),
        ("PROXY_PASSWORD", "app-pass-1"),
        ("API_ID", "12345"),
        ("API_HASH", "test-hash"),
    ]);
    let recorder = RecordingConnector::new();

    open_qr_rpc(&env, &session, &recorder.connector())
        .await
        .expect("socks5 config must open the QR RPC client");

    assert_eq!(
        recorder.calls(),
        vec![ConnectCall {
            session: session.clone(),
            api_id: 12345,
            api_hash: "test-hash".to_string(),
            proxy: ProxyConfig::Socks5 {
                host: "10.0.0.5".to_string(),
                port: 1080,
                username: Some("alice".to_string()),
                password: Some("app-pass-1".to_string()),
            },
        }]
    );
}

#[tokio::test]
async fn socks5_config_reaches_the_real_grammers_constructor() {
    let dir = tempfile::tempdir().unwrap();
    let session = dir.path().join("telegram.session");
    let env = env_of(&[
        ("PROXY_TYPE", "socks5"),
        ("PROXY_HOST", "127.0.0.1"),
        ("PROXY_PORT", "1080"),
        ("API_ID", "12345"),
        ("API_HASH", "test-hash"),
    ]);

    // The constructor only opens the session and spawns the sender pool; the
    // SOCKS5 dial happens lazily in the background, so this needs no proxy.
    let _rpc = open_qr_rpc(&env, &session, &grammers_qr_connector)
        .await
        .expect("socks5 config must be accepted by GrammersQrRpc::connect_path_with_proxy");
    assert!(session.exists(), "the session file must be opened/created");
}

#[test]
fn ensure_proxy_supported_matrix() {
    assert!(ensure_proxy_supported(&ProxyConfig::None).is_ok());
    assert!(
        ensure_proxy_supported(&ProxyConfig::Socks5 {
            host: "127.0.0.1".to_string(),
            port: 1080,
            username: None,
            password: None,
        })
        .is_ok()
    );
    assert_eq!(
        ensure_proxy_supported(&ProxyConfig::Http {
            host: "127.0.0.1".to_string(),
            port: 8080,
            username: None,
            password: None,
        }),
        Err(TransportError::HttpUnsupported)
    );
    let mtproxy =
        settings_from(&[("PROXY_TYPE", "mtproxy"), ("MTPROXY_LINK", MT_PROXY_LINK)]).proxy;
    assert_eq!(
        ensure_proxy_supported(&mtproxy),
        Err(TransportError::MtProxySidecarRequired)
    );
}

#[test]
fn connect_qr_rpc_passes_settings_proxy_to_the_connector() {
    let settings = settings_from(&[
        ("PROXY_TYPE", "socks5"),
        ("PROXY_HOST", "proxy.internal"),
        ("PROXY_PORT", "1081"),
    ]);
    let recorder = RecordingConnector::new();
    let session = Path::new("data/telegram.session");

    connect_qr_rpc(&settings, session, 777, "hash", &recorder.connector())
        .expect("socks5 settings connect through the connector");

    let calls = recorder.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].session, session.to_path_buf());
    assert_eq!(calls[0].api_id, 777);
    assert_eq!(calls[0].api_hash, "hash");
    assert_eq!(
        calls[0].proxy,
        ProxyConfig::Socks5 {
            host: "proxy.internal".to_string(),
            port: 1081,
            username: None,
            password: None,
        }
    );
}

#[test]
fn tgab_api_env_aliases_override_settings_credentials() {
    let settings = settings_from(&[("API_ID", "111"), ("API_HASH", "settings-hash")]);

    let env = env_of(&[("TGAB_API_ID", "222"), ("TGAB_API_HASH", "alias-hash")]);
    let (api_id, api_hash) = resolve_api_credentials(&settings, &env).expect("alias credentials");
    assert_eq!((api_id, api_hash.as_str()), (222, "alias-hash"));

    let empty = env_of(&[]);
    let (api_id, api_hash) = resolve_api_credentials(&settings, &empty).expect("settings creds");
    assert_eq!((api_id, api_hash.as_str()), (111, "settings-hash"));
}

#[tokio::test]
async fn database_app_settings_supply_the_proxy_and_env_wins() {
    let test_db = TestDb::new().await;
    let repo = SettingsRepo::new(test_db.db());
    repo.set("PROXY_TYPE", "socks5").await.unwrap();
    repo.set("PROXY_HOST", "10.1.2.3").await.unwrap();
    repo.set("PROXY_PORT", "1080").await.unwrap();

    let url = test_database_url();
    let schema = test_db.schema();
    let env = env_of(&[("DATABASE_URL", &url), ("DB_SCHEMA", schema)]);
    let settings = load_settings_from_env_and_db(&env).await.unwrap();
    assert_eq!(
        settings.proxy,
        ProxyConfig::Socks5 {
            host: "10.1.2.3".to_string(),
            port: 1080,
            username: None,
            password: None,
        }
    );

    // Environment values win over the database for the same key.
    let env_override = env_of(&[
        ("DATABASE_URL", &url),
        ("DB_SCHEMA", schema),
        ("PROXY_HOST", "10.9.9.9"),
    ]);
    let settings = load_settings_from_env_and_db(&env_override).await.unwrap();
    assert_eq!(
        settings.proxy,
        ProxyConfig::Socks5 {
            host: "10.9.9.9".to_string(),
            port: 1080,
            username: None,
            password: None,
        }
    );
}

#[tokio::test]
async fn database_configured_http_proxy_fails_cli_startup() {
    let test_db = TestDb::new().await;
    let repo = SettingsRepo::new(test_db.db());
    repo.set("PROXY_TYPE", "http").await.unwrap();
    repo.set("PROXY_HOST", "127.0.0.1").await.unwrap();
    repo.set("PROXY_PORT", "8080").await.unwrap();

    let dir = tempfile::tempdir().unwrap();
    let session = dir.path().join("telegram.session");
    let url = test_database_url();
    let schema = test_db.schema();
    let env = env_of(&[
        ("DATABASE_URL", &url),
        ("DB_SCHEMA", schema),
        ("API_ID", "12345"),
        ("API_HASH", "test-hash"),
    ]);
    let recorder = RecordingConnector::new();

    let err = open_qr_rpc(&env, &session, &recorder.connector())
        .await
        .err()
        .expect("an http proxy stored in the database must fail startup");

    assert_http_error(&err);
    assert!(recorder.calls().is_empty());
    assert!(!session.exists());
}

#[tokio::test]
async fn unreadable_database_is_an_error_not_an_env_only_fallback() {
    let env = env_of(&[
        ("DATABASE_URL", "postgres://tgab:pw@127.0.0.1:1/tgab_test"),
        ("DB_SCHEMA", "tgab"),
        ("PROXY_TYPE", "socks5"),
        ("PROXY_HOST", "127.0.0.1"),
        ("PROXY_PORT", "1080"),
    ]);

    let err = load_settings_from_env_and_db(&env)
        .await
        .expect_err("a configured database that cannot be read must not be ignored");

    let text = format!("{err:#}");
    assert!(
        text.contains("refusing to fall back to environment-only settings"),
        "unexpected error: {text}"
    );
}

#[tokio::test]
async fn gateway_construction_uses_settings_proxy() {
    let dir = tempfile::tempdir().unwrap();

    // Unsupported proxies fail before the session file is created.
    let unsupported: [(&[(&str, &str)], TransportError); 2] = [
        (
            &[
                ("PROXY_TYPE", "http"),
                ("PROXY_HOST", "127.0.0.1"),
                ("PROXY_PORT", "8080"),
            ],
            TransportError::HttpUnsupported,
        ),
        (
            &[("PROXY_TYPE", "mtproxy"), ("MTPROXY_LINK", MT_PROXY_LINK)],
            TransportError::MtProxySidecarRequired,
        ),
    ];
    for (index, (pairs, expected)) in unsupported.iter().enumerate() {
        let session_path = dir.path().join(format!("rejected-{index}.session"));
        let mut settings = settings_from(pairs);
        settings.session_path = session_path.clone();
        settings.api_id = Some(12345);
        settings.api_hash = Some("test-hash".to_string());

        let err = connect_gateway(&settings)
            .err()
            .expect("unsupported proxy must fail gateway construction");
        assert_eq!(
            format!("{err:#}"),
            expected.to_string(),
            "unexpected gateway error"
        );
        assert!(!session_path.exists());
    }

    // SOCKS5 and direct connections are accepted by GrammersGateway::connect_path_with_proxy.
    let supported = [Some(("127.0.0.1", 1080u16)), None];
    for (index, endpoint) in supported.into_iter().enumerate() {
        let session_path = dir.path().join(format!("gateway-{index}.session"));
        let mut settings = settings_from(&[]);
        settings.session_path = session_path.clone();
        settings.api_id = Some(12345);
        settings.api_hash = Some("test-hash".to_string());
        settings.proxy = match endpoint {
            Some((host, port)) => ProxyConfig::Socks5 {
                host: host.to_string(),
                port,
                username: None,
                password: None,
            },
            None => ProxyConfig::None,
        };

        let _gateway =
            connect_gateway(&settings).expect("gateway must build for a supported proxy");
        assert!(session_path.exists(), "gateway must open the session file");
    }
}

fn tgab_command(args: &[&str]) -> ProcessCommand {
    let mut command = ProcessCommand::new(env!("CARGO_BIN_EXE_tgab"));
    command.args(args);
    for key in [
        "RUST_BACKTRACE",
        "DATABASE_URL",
        "DB_SCHEMA",
        "API_ID",
        "API_HASH",
        "TGAB_API_ID",
        "TGAB_API_HASH",
        "PROXY_TYPE",
        "PROXY_HOST",
        "PROXY_PORT",
        "PROXY_USERNAME",
        "PROXY_PASSWORD",
        "MTPROXY_LINK",
        "USE_MTPROXY",
        "SESSION_PATH",
        "SESSION_NAME",
    ] {
        command.env_remove(key);
    }
    command
}

#[test]
fn cli_qr_login_http_proxy_errors_before_connecting() {
    let dir = tempfile::tempdir().unwrap();
    let session = dir.path().join("telegram.session");

    let out = tgab_command(&["qr-login", "--session", session.to_str().unwrap()])
        .env("PROXY_TYPE", "http")
        .env("PROXY_HOST", "127.0.0.1")
        .env("PROXY_PORT", "8080")
        .env("API_ID", "12345")
        .env("API_HASH", "test-hash")
        .output()
        .expect("run tgab");

    assert!(
        !out.status.success(),
        "tgab qr-login must fail for PROXY_TYPE=http, stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains(&TransportError::HttpUnsupported.to_string()),
        "stderr must carry the TransportError message, got: {stderr}"
    );
    assert!(
        !session.exists(),
        "the CLI must not open or create a session when the proxy is rejected"
    );
}

#[test]
fn cli_qr_login_mtproxy_errors_before_connecting() {
    let dir = tempfile::tempdir().unwrap();
    let session = dir.path().join("telegram.session");

    let out = tgab_command(&["qr-login", "--session", session.to_str().unwrap()])
        .env("PROXY_TYPE", "mtproxy")
        .env("MTPROXY_LINK", MT_PROXY_LINK)
        .env("API_ID", "12345")
        .env("API_HASH", "test-hash")
        .output()
        .expect("run tgab");

    assert!(
        !out.status.success(),
        "tgab qr-login must fail for PROXY_TYPE=mtproxy"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains(&TransportError::MtProxySidecarRequired.to_string()),
        "stderr must carry the TransportError message, got: {stderr}"
    );
    assert!(
        !session.exists(),
        "the CLI must not open or create a session when the proxy is rejected"
    );
}

#[test]
fn cli_qr_login_socks5_reaches_constructor_and_opens_session() {
    let dir = tempfile::tempdir().unwrap();
    let session = dir.path().join("telegram.session");

    let mut child = tgab_command(&["qr-login", "--session", session.to_str().unwrap()])
        .env("PROXY_TYPE", "socks5")
        .env("PROXY_HOST", "127.0.0.1")
        .env("PROXY_PORT", "1")
        .env("API_ID", "12345")
        .env("API_HASH", "test-hash")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn tgab");

    // Opening the session file happens right after proxy validation and before
    // the first Telegram RPC, so its appearance proves the socks5 config went
    // through to the grammers constructor.
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !session.exists() {
        if child.try_wait().expect("poll child").is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let _ = child.kill();
    let output = child.wait_with_output().expect("collect child output");
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        session.exists(),
        "socks5 config must reach the grammers constructor and open the session; stderr: {stderr}"
    );
    assert!(
        !stderr.contains("not supported by grammers")
            && !stderr.contains("MTProxy sidecar")
            && !stderr.contains("built-in Telegram app credentials not configured"),
        "socks5 startup must not be rejected as an unsupported proxy or missing creds: {stderr}"
    );
}
