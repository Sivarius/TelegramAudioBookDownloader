//! T7.8 — QR login JSON API contract tests.
//!
//! The endpoints are driven by a scripted fake QR RPC "gateway" injected via
//! [`AppState::set_qr_factory`], so every [`LoginFlow`] state can be covered
//! without network access.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use anyhow::{Result, bail};
use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tgab_app::state::{AppState, QrRpcFactory};
use tgab_config::{MtProxyEndpoint, MtProxySecretKind, ProxyConfig, Settings};
use tgab_telegram::login::{AuthorizedUser, LoginToken, QrRpc};
use tgab_telegram::transport::TransportError;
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

/// One scripted `export_token` reply of the fake gateway.
#[derive(Debug, Clone)]
enum Reply {
    Waiting,
    Token {
        token: Vec<u8>,
        expires_in: u32,
    },
    Success {
        user_id: i64,
        username: Option<String>,
    },
    MigrateTo {
        dc_id: i32,
    },
    PasswordNeeded,
    Error(String),
}

impl Reply {
    fn token(token: &[u8], expires_in: u32) -> Self {
        Self::Token {
            token: token.to_vec(),
            expires_in,
        }
    }

    fn success(user_id: i64, username: Option<&str>) -> Self {
        Self::Success {
            user_id,
            username: username.map(str::to_string),
        }
    }
}

/// Shared state of one scripted fake QR RPC client.
struct FakeInner {
    replies: Mutex<VecDeque<Reply>>,
    export_calls: Mutex<usize>,
    passwords: Mutex<Vec<String>>,
    expected_password: Mutex<String>,
    password_user: Mutex<AuthorizedUser>,
    migrated: Mutex<Vec<i32>>,
}

impl FakeInner {
    fn new(replies: Vec<Reply>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            export_calls: Mutex::new(0),
            passwords: Mutex::new(Vec::new()),
            expected_password: Mutex::new("hunter2".to_string()),
            password_user: Mutex::new(AuthorizedUser {
                user_id: 42,
                username: Some("reader".to_string()),
            }),
            migrated: Mutex::new(Vec::new()),
        })
    }

    fn with_password_user(self: &Arc<Self>, user: AuthorizedUser) -> Arc<Self> {
        *self.password_user.lock().unwrap() = user;
        Arc::clone(self)
    }

    fn export_calls(&self) -> usize {
        *self.export_calls.lock().unwrap()
    }

    fn passwords(&self) -> Vec<String> {
        self.passwords.lock().unwrap().clone()
    }

    fn migrated(&self) -> Vec<i32> {
        self.migrated.lock().unwrap().clone()
    }
}

/// Fake [`QrRpc`] replaying its scripted `Reply` queue in order.
struct FakeQrGateway {
    inner: Arc<FakeInner>,
}

#[async_trait]
impl QrRpc for FakeQrGateway {
    async fn export_token(&mut self, _except: &[i64]) -> Result<LoginToken> {
        *self.inner.export_calls.lock().unwrap() += 1;
        let reply = self
            .inner
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Reply::Waiting);
        match reply {
            Reply::Waiting => Ok(LoginToken::Waiting),
            Reply::Token { token, expires_in } => Ok(LoginToken::Token { token, expires_in }),
            Reply::Success { user_id, username } => {
                Ok(LoginToken::Success(AuthorizedUser { user_id, username }))
            }
            Reply::MigrateTo { dc_id } => Ok(LoginToken::MigrateTo { dc_id }),
            Reply::PasswordNeeded => Ok(LoginToken::PasswordNeeded),
            Reply::Error(message) => bail!("{message}"),
        }
    }

    async fn import_token(&mut self, _token: &[u8]) -> Result<()> {
        Ok(())
    }

    async fn check_password(&mut self, password: &str) -> Result<AuthorizedUser> {
        self.inner
            .passwords
            .lock()
            .unwrap()
            .push(password.to_string());
        if *self.inner.expected_password.lock().unwrap() == password {
            Ok(self.inner.password_user.lock().unwrap().clone())
        } else {
            bail!("password invalid")
        }
    }

    async fn migrate(&mut self, dc_id: i32) -> Result<()> {
        self.inner.migrated.lock().unwrap().push(dc_id);
        Ok(())
    }
}

/// Factory handing out one fresh fake flow per `qr/start` call, in order.
fn fake_factory(inners: Vec<Arc<FakeInner>>) -> QrRpcFactory {
    let queue = Arc::new(Mutex::new(VecDeque::from(inners)));
    Arc::new(move || {
        let inner = queue
            .lock()
            .unwrap()
            .pop_front()
            .expect("test scripted a fake QR flow for every start");
        Ok(Box::new(FakeQrGateway { inner }) as Box<dyn QrRpc>)
    })
}

fn app_with_qr(state: Arc<AppState>, inners: Vec<Arc<FakeInner>>) -> Router {
    state.set_qr_factory(fake_factory(inners));
    router(AppDeps::new(state, test_settings()))
}

async fn call(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, String, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    let body = match body {
        Some(value) => {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(builder.body(body).expect("request builds"))
        .await
        .expect("router responds");
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body collects")
        .to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| {
        panic!(
            "expected JSON body, got {:?}",
            String::from_utf8_lossy(&bytes)
        )
    });
    (status, content_type, json)
}

async fn start(app: &Router) -> Value {
    let (status, _, json) = call(app, Method::POST, "/api/v1/auth/qr/start", None).await;
    assert_eq!(status, StatusCode::OK, "start failed: {json}");
    json
}

async fn poll(app: &Router) -> Value {
    let (status, _, json) = call(app, Method::POST, "/api/v1/auth/qr/poll", None).await;
    assert_eq!(status, StatusCode::OK, "poll failed: {json}");
    json
}

async fn auth_status(app: &Router) -> Value {
    let (status, _, json) = call(app, Method::GET, "/api/v1/auth/status", None).await;
    assert_eq!(status, StatusCode::OK, "auth status failed: {json}");
    json
}

async fn submit_password(app: &Router, password: &str) -> (StatusCode, Value) {
    let (status, _, json) = call(
        app,
        Method::POST,
        "/api/v1/auth/qr/password",
        Some(json!({ "password": password })),
    )
    .await;
    (status, json)
}

#[tokio::test]
async fn qr_endpoints_return_409_before_start_and_status_is_unauthorized() {
    let state = Arc::new(AppState::new());
    let app = router(AppDeps::new(state, test_settings()));

    let (status, content_type, json) = call(&app, Method::GET, "/api/v1/auth/status", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(content_type.starts_with("application/json"));
    assert_eq!(json, json!({"authorized": false, "user": null}));

    let (status, content_type, json) = call(&app, Method::POST, "/api/v1/auth/qr/poll", None).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(content_type.starts_with("application/json"));
    assert!(
        json["error"].as_str().is_some(),
        "expected error JSON: {json}"
    );

    let (status, json) = submit_password(&app, "hunter2").await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(
        json["error"].as_str().is_some(),
        "expected error JSON: {json}"
    );
}

#[tokio::test]
async fn qr_start_returns_waiting_with_url_and_svg() {
    let inner = FakeInner::new(vec![Reply::token(&[0xfb, 0xff, 0x01], 30)]);
    let state = Arc::new(AppState::new());
    let app = app_with_qr(Arc::clone(&state), vec![Arc::clone(&inner)]);

    let (status, content_type, json) =
        call(&app, Method::POST, "/api/v1/auth/qr/start", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(content_type.starts_with("application/json"));
    assert_eq!(json["status"], "waiting");
    assert_eq!(json["url"], "tg://login?token=-_8B");
    let svg = json["svg"].as_str().expect("svg is a string");
    assert!(svg.starts_with("<svg"), "svg starts with <svg: {svg}");
    assert!(svg.contains("<path"), "svg contains a path");
    assert_eq!(inner.export_calls(), 1);
}

#[tokio::test]
async fn qr_poll_covers_waiting_token_migrated_and_needs_2fa_states() {
    let inner = FakeInner::new(vec![
        Reply::token(b"\x01\x02", 30),
        Reply::Waiting,
        Reply::token(b"\x03\x04", 30),
        Reply::MigrateTo { dc_id: 2 },
        Reply::token(b"\x05\x06", 30),
        Reply::PasswordNeeded,
    ]);
    let state = Arc::new(AppState::new());
    let app = app_with_qr(state, vec![Arc::clone(&inner)]);

    let start_json = start(&app).await;
    assert_eq!(start_json["status"], "waiting");
    let first_url = start_json["url"].as_str().expect("start url").to_string();
    assert!(first_url.starts_with("tg://login?token="));

    // `Waiting` keeps the flow pending without a new url.
    assert_eq!(poll(&app).await, json!({"status": "waiting"}));

    // A rotated token is reported with its new url and rendered svg.
    let rotated = poll(&app).await;
    assert_eq!(rotated["status"], "token");
    let second_url = rotated["url"].as_str().expect("token url");
    assert!(second_url.starts_with("tg://login?token="));
    assert_ne!(second_url, first_url);
    assert!(
        rotated["svg"]
            .as_str()
            .is_some_and(|svg| svg.starts_with("<svg")),
        "token poll includes rendered svg: {rotated}"
    );

    // Migration reports the target DC and calls `migrate` on the RPC.
    assert_eq!(poll(&app).await, json!({"status": "migrated", "dc_id": 2}));
    assert_eq!(inner.migrated(), vec![2]);

    // A token on the new DC after migration.
    let after_migration = poll(&app).await;
    assert_eq!(after_migration["status"], "token");

    // Password requirement, then cached without another RPC call.
    assert_eq!(poll(&app).await, json!({"status": "needs_2fa"}));
    let export_calls = inner.export_calls();
    assert_eq!(poll(&app).await, json!({"status": "needs_2fa"}));
    assert_eq!(
        inner.export_calls(),
        export_calls,
        "needs_2fa is cached without another export_token call"
    );
}

#[tokio::test]
async fn qr_password_flow_rejects_wrong_password_and_authorizes_on_success() {
    let inner = FakeInner::new(vec![Reply::token(b"\x01\x02", 30), Reply::PasswordNeeded])
        .with_password_user(AuthorizedUser {
            user_id: 42,
            username: Some("reader".to_string()),
        });
    let state = Arc::new(AppState::new());
    let app = app_with_qr(Arc::clone(&state), vec![Arc::clone(&inner)]);

    start(&app).await;
    assert_eq!(poll(&app).await, json!({"status": "needs_2fa"}));

    let (status, json) = submit_password(&app, "wrong").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(json["error"], "password invalid");

    // Rejected password keeps the flow in the 2FA state.
    assert_eq!(poll(&app).await, json!({"status": "needs_2fa"}));
    assert_eq!(
        auth_status(&app).await,
        json!({"authorized": false, "user": null})
    );

    let (status, json) = submit_password(&app, "hunter2").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        json,
        json!({"status": "authorized", "user_id": 42, "username": "reader"})
    );

    // Poll afterwards reports the cached authorized state.
    assert_eq!(
        poll(&app).await,
        json!({"status": "authorized", "user_id": 42, "username": "reader"})
    );

    // Auth status exposes the user and updates the legacy auth fields.
    assert_eq!(
        auth_status(&app).await,
        json!({"authorized": true, "user": {"user_id": 42, "username": "reader"}})
    );
    let runtime = state.status();
    assert!(runtime.auth_authorized);
    assert_eq!(runtime.auth_message, "Авторизация прошла успешно.");
    assert!(!runtime.auth_updated_at.is_empty());
    assert_eq!(
        inner.passwords(),
        vec!["wrong".to_string(), "hunter2".to_string()]
    );
}

#[tokio::test]
async fn qr_poll_authorizes_on_success_without_password() {
    let inner = FakeInner::new(vec![Reply::token(b"\x07", 30), Reply::success(7, None)]);
    let state = Arc::new(AppState::new());
    let app = app_with_qr(state, vec![Arc::clone(&inner)]);

    start(&app).await;
    assert_eq!(
        poll(&app).await,
        json!({"status": "authorized", "user_id": 7, "username": null})
    );
    assert_eq!(
        auth_status(&app).await,
        json!({"authorized": true, "user": {"user_id": 7, "username": null}})
    );
    assert_eq!(inner.export_calls(), 2);
}

#[tokio::test]
async fn qr_start_replaces_previous_flow() {
    let first = FakeInner::new(vec![Reply::token(b"\x01", 30), Reply::PasswordNeeded]);
    let second = FakeInner::new(vec![
        Reply::token(b"\x02", 30),
        Reply::success(9, Some("second")),
    ]);
    let state = Arc::new(AppState::new());
    let app = app_with_qr(state, vec![Arc::clone(&first), Arc::clone(&second)]);

    let start_one = start(&app).await;
    assert_eq!(start_one["url"], "tg://login?token=AQ");
    assert_eq!(poll(&app).await, json!({"status": "needs_2fa"}));
    assert_eq!(first.export_calls(), 2);

    // Starting again builds a fresh flow and replaces the old one.
    let start_two = start(&app).await;
    assert_eq!(start_two["status"], "waiting");
    assert_ne!(start_two["url"], start_one["url"]);
    assert_eq!(second.export_calls(), 1);

    assert_eq!(
        poll(&app).await,
        json!({"status": "authorized", "user_id": 9, "username": "second"})
    );
    assert_eq!(
        first.export_calls(),
        2,
        "the replaced flow must no longer be polled"
    );
    assert_eq!(second.export_calls(), 2);
}

#[tokio::test]
async fn qr_poll_reports_upstream_errors_as_bad_gateway() {
    let inner = FakeInner::new(vec![
        Reply::token(b"\x01", 30),
        Reply::Error("network down".to_string()),
    ]);
    let state = Arc::new(AppState::new());
    let app = app_with_qr(state, vec![Arc::clone(&inner)]);

    start(&app).await;

    let (status, _, json) = call(&app, Method::POST, "/api/v1/auth/qr/poll", None).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(json["error"], "network down");

    // The flow stays installed and usable after an upstream error.
    assert_eq!(poll(&app).await, json!({"status": "waiting"}));
}

/// T4.12: the production QR factory passes `Settings.proxy` to grammers, so a
/// configured HTTP proxy fails the QR start with its `TransportError` message
/// instead of silently connecting directly.
#[tokio::test]
async fn qr_start_reports_transport_error_for_http_proxy_config() {
    let dir = tempfile::tempdir().unwrap();
    let session_path = dir.path().join("telegram.session");
    let mut settings = test_settings();
    settings.session_path = session_path.clone();
    settings.proxy = ProxyConfig::Http {
        host: "127.0.0.1".to_string(),
        port: 8080,
        username: None,
        password: None,
    };
    let app = router(AppDeps::new(Arc::new(AppState::new()), settings));

    let (status, _, json) = call(&app, Method::POST, "/api/v1/auth/qr/start", None).await;

    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(json["error"], TransportError::HttpUnsupported.to_string());
    assert!(
        !session_path.exists(),
        "the QR factory must not open a session when the proxy is rejected"
    );
}

/// T4.12: `PROXY_TYPE=mtproxy` reaches the constructor and fails with the
/// sidecar hint instead of connecting directly.
#[tokio::test]
async fn qr_start_reports_transport_error_for_mtproxy_config() {
    let dir = tempfile::tempdir().unwrap();
    let session_path = dir.path().join("telegram.session");
    let secret = "0123456789abcdef0123456789abcdef";
    let mut settings = test_settings();
    settings.session_path = session_path.clone();
    settings.proxy = ProxyConfig::MtProxy {
        link: format!("server=proxy.example.com&port=443&secret={secret}"),
        endpoint: MtProxyEndpoint {
            host: "proxy.example.com".to_string(),
            port: 443,
            secret: secret.to_string(),
            kind: MtProxySecretKind::Plain,
            raw_secret: secret.to_string(),
        },
    };
    let app = router(AppDeps::new(Arc::new(AppState::new()), settings));

    let (status, _, json) = call(&app, Method::POST, "/api/v1/auth/qr/start", None).await;

    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(
        json["error"],
        TransportError::MtProxySidecarRequired.to_string()
    );
    assert!(!session_path.exists());
}
