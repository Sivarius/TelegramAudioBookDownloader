use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use tgab_cli::qr_login::{QrLoginIo, QrLoginOptions, run_qr_login};
use tgab_telegram::gateway::QrPoll;
use tgab_telegram::login::{AuthorizedUser, LoginFlow, LoginToken, QrRpc};
use tgab_telegram::qr::login_url;

#[derive(Default)]
struct ScriptState {
    script: VecDeque<LoginToken>,
    export_calls: usize,
    password_calls: Vec<String>,
}

/// Scripted `QrRpc` driving `LoginFlow` through a fixed sequence of replies.
struct FakeQrRpc {
    state: Arc<Mutex<ScriptState>>,
}

impl FakeQrRpc {
    fn new(script: Vec<LoginToken>) -> (Self, Arc<Mutex<ScriptState>>) {
        let state = Arc::new(Mutex::new(ScriptState {
            script: script.into(),
            ..ScriptState::default()
        }));
        (
            Self {
                state: Arc::clone(&state),
            },
            state,
        )
    }
}

#[async_trait::async_trait]
impl QrRpc for FakeQrRpc {
    async fn export_token(&mut self, _except: &[i64]) -> Result<LoginToken> {
        let mut state = self.state.lock().unwrap();
        state.export_calls += 1;
        state
            .script
            .pop_front()
            .ok_or_else(|| anyhow!("fake QR script exhausted"))
    }

    async fn import_token(&mut self, _token: &[u8]) -> Result<()> {
        Ok(())
    }

    async fn check_password(&mut self, password: &str) -> Result<AuthorizedUser> {
        let mut state = self.state.lock().unwrap();
        state.password_calls.push(password.to_string());
        if password == "secret" {
            Ok(AuthorizedUser {
                user_id: 42,
                username: Some("reader".to_string()),
            })
        } else {
            bail!("password invalid")
        }
    }

    async fn migrate(&mut self, _dc_id: i32) -> Result<()> {
        Ok(())
    }
}

/// Captures every printed line and feeds scripted passwords to the flow.
struct FakeIo {
    lines: Vec<String>,
    passwords: VecDeque<Result<String>>,
    prompts: usize,
}

impl FakeIo {
    fn new(lines: Vec<&str>) -> Self {
        Self {
            lines: Vec::new(),
            passwords: passwords(lines),
            prompts: 0,
        }
    }
}

fn passwords(passwords: Vec<&str>) -> VecDeque<Result<String>> {
    passwords
        .into_iter()
        .map(|p| Ok(p.to_string()))
        .collect::<VecDeque<_>>()
}

impl QrLoginIo for FakeIo {
    fn line(&mut self, text: &str) {
        self.lines.push(text.to_string());
    }

    fn prompt_password(&mut self) -> Result<String> {
        self.prompts += 1;
        self.passwords
            .pop_front()
            .unwrap_or_else(|| Err(anyhow!("no scripted password left")))
    }
}

fn fast_options(png: Option<PathBuf>) -> QrLoginOptions {
    QrLoginOptions {
        png,
        poll_interval: Duration::ZERO,
        password_retry_delay: Duration::ZERO,
    }
}

fn token(bytes: &[u8]) -> LoginToken {
    LoginToken::Token {
        token: bytes.to_vec(),
        expires_in: 30,
    }
}

#[tokio::test]
async fn prints_url_and_ascii_qr_once_per_url_then_authorized() {
    let url = login_url(&[0xfb, 0xff, 0x01]);
    let (rpc, state) = FakeQrRpc::new(vec![
        LoginToken::Waiting,
        token(&[0xfb, 0xff, 0x01]),
        token(&[0xfb, 0xff, 0x01]),
        LoginToken::Success(AuthorizedUser {
            user_id: 42,
            username: Some("reader".to_string()),
        }),
    ]);
    let mut flow = LoginFlow::new(rpc);
    let mut io = FakeIo::new(vec![]);

    let user = run_qr_login(&mut flow, &mut io, &fast_options(None))
        .await
        .unwrap();

    assert_eq!(
        user,
        AuthorizedUser {
            user_id: 42,
            username: Some("reader".to_string()),
        }
    );
    // The same URL is not re-rendered when polled again.
    assert_eq!(io.lines.iter().filter(|l| *l == &url).count(), 1);
    // The ASCII QR block is rendered using the unicode half-block renderer.
    assert!(
        io.lines
            .iter()
            .any(|l| l.contains('█') || l.contains('▀') || l.contains('▄')),
        "missing unicode QR block in {:?}",
        io.lines
    );
    assert_eq!(
        io.lines.last().map(String::as_str),
        Some("authorized as 42 (reader)")
    );
    assert_eq!(state.lock().unwrap().export_calls, 4);
    assert!(
        flow.state()
            == &tgab_telegram::login::LoginState::Authorized(AuthorizedUser {
                user_id: 42,
                username: Some("reader".to_string()),
            })
    );
}

#[tokio::test]
async fn reprints_qr_when_token_changes() {
    let old_url = login_url(&[1, 2, 3]);
    let new_url = login_url(&[4, 5, 6]);
    let (rpc, _state) = FakeQrRpc::new(vec![
        token(&[1, 2, 3]),
        token(&[4, 5, 6]),
        LoginToken::Success(AuthorizedUser {
            user_id: 42,
            username: Some("reader".to_string()),
        }),
    ]);
    let mut flow = LoginFlow::new(rpc);
    let mut io = FakeIo::new(vec![]);

    run_qr_login(&mut flow, &mut io, &fast_options(None))
        .await
        .unwrap();

    assert_eq!(io.lines.iter().filter(|l| *l == &old_url).count(), 1);
    assert_eq!(io.lines.iter().filter(|l| *l == &new_url).count(), 1);
}

#[tokio::test]
async fn prompts_again_after_rejected_2fa_password() {
    let (rpc, state) = FakeQrRpc::new(vec![LoginToken::PasswordNeeded]);
    let mut flow = LoginFlow::new(rpc);
    let mut io = FakeIo::new(vec!["wrong", "secret"]);

    let user = run_qr_login(&mut flow, &mut io, &fast_options(None))
        .await
        .unwrap();

    assert_eq!(user.user_id, 42);
    assert_eq!(io.prompts, 2);
    assert_eq!(
        state.lock().unwrap().password_calls,
        vec!["wrong".to_string(), "secret".to_string()]
    );
    assert!(
        io.lines.iter().any(|l| l.contains("password rejected:")),
        "missing rejection line in {:?}",
        io.lines
    );
    assert_eq!(
        io.lines.last().map(String::as_str),
        Some("authorized as 42 (reader)")
    );
}

#[tokio::test]
async fn missing_username_is_printed_as_dash() {
    let (rpc, _state) = FakeQrRpc::new(vec![LoginToken::Success(AuthorizedUser {
        user_id: 7,
        username: None,
    })]);
    let mut flow = LoginFlow::new(rpc);
    let mut io = FakeIo::new(vec![]);

    run_qr_login(&mut flow, &mut io, &fast_options(None))
        .await
        .unwrap();

    assert_eq!(
        io.lines.last().map(String::as_str),
        Some("authorized as 7 (-)")
    );
}

#[tokio::test]
async fn writes_qr_png_when_requested() {
    let dir = tempfile::tempdir().unwrap();
    let png_path = dir.path().join("login.png");
    let url = login_url(&[0xfb, 0xff, 0x01]);
    let (rpc, _state) = FakeQrRpc::new(vec![
        token(&[0xfb, 0xff, 0x01]),
        LoginToken::Success(AuthorizedUser {
            user_id: 42,
            username: Some("reader".to_string()),
        }),
    ]);
    let mut flow = LoginFlow::new(rpc);
    let mut io = FakeIo::new(vec![]);

    run_qr_login(&mut flow, &mut io, &fast_options(Some(png_path.clone())))
        .await
        .unwrap();

    let bytes = std::fs::read(&png_path).unwrap();
    assert!(bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a]));
    assert!(bytes.len() > 100);
    assert!(io.lines.iter().any(|l| l == &url));
    assert!(
        io.lines
            .iter()
            .any(|l| l.contains("saved QR code to") && l.contains("login.png"))
    );
}

#[tokio::test]
async fn reports_migrated_dc_and_keeps_polling() {
    let url = login_url(&[9, 9]);
    let (rpc, _state) = FakeQrRpc::new(vec![
        LoginToken::MigrateTo { dc_id: 2 },
        token(&[9, 9]),
        LoginToken::Success(AuthorizedUser {
            user_id: 42,
            username: Some("reader".to_string()),
        }),
    ]);
    let mut flow = LoginFlow::new(rpc);
    let mut io = FakeIo::new(vec![]);

    run_qr_login(&mut flow, &mut io, &fast_options(None))
        .await
        .unwrap();

    assert!(
        io.lines.iter().any(|l| l.contains("DC 2")),
        "missing migration line in {:?}",
        io.lines
    );
    assert!(io.lines.iter().any(|l| l == &url));
    assert_eq!(
        io.lines.last().map(String::as_str),
        Some("authorized as 42 (reader)")
    );
}

#[tokio::test]
async fn qr_poll_type_is_exhaustive() {
    // Guards against new QrPoll variants slipping past run_qr_login.
    fn _all_variants(poll: QrPoll) {
        match poll {
            QrPoll::Waiting
            | QrPoll::Token(_)
            | QrPoll::Needs2fa
            | QrPoll::Migrated { .. }
            | QrPoll::Authorized { .. } => {}
        }
    }
}
