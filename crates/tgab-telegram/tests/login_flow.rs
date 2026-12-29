use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use tgab_telegram::gateway::QrPoll;
use tgab_telegram::login::{
    AuthorizedUser, LoginFlow, LoginState, LoginToken, PASSWORD_RETRY_DELAY, QrRpc,
};
use tgab_telegram::qr::login_url;

#[derive(Default)]
struct ScriptState {
    script: VecDeque<LoginToken>,
    export_calls: Vec<Vec<i64>>,
    migrate_calls: Vec<i32>,
    password_calls: Vec<String>,
    import_calls: Vec<Vec<u8>>,
}

/// Scripted in-memory `QrRpc` used to drive the login state machine without network.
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
    async fn export_token(&mut self, except: &[i64]) -> Result<LoginToken> {
        let mut state = self.state.lock().unwrap();
        state.export_calls.push(except.to_vec());
        state
            .script
            .pop_front()
            .ok_or_else(|| anyhow!("fake QR script exhausted"))
    }

    async fn import_token(&mut self, token: &[u8]) -> Result<()> {
        self.state.lock().unwrap().import_calls.push(token.to_vec());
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

    async fn migrate(&mut self, dc_id: i32) -> Result<()> {
        self.state.lock().unwrap().migrate_calls.push(dc_id);
        Ok(())
    }
}

fn reader() -> AuthorizedUser {
    AuthorizedUser {
        user_id: 42,
        username: Some("reader".to_string()),
    }
}

#[tokio::test]
async fn waiting_then_token_then_success() {
    let (rpc, state) = FakeQrRpc::new(vec![
        LoginToken::Waiting,
        LoginToken::Token {
            token: vec![0xfb, 0xff, 0x01],
            expires_in: 30,
        },
        LoginToken::Success(reader()),
    ]);
    let mut flow = LoginFlow::new(rpc);

    assert_eq!(flow.poll().await.unwrap(), QrPoll::Waiting);
    assert_eq!(flow.state(), &LoginState::Pending);
    assert_eq!(flow.current_url(), None);

    let expected_url = login_url(&[0xfb, 0xff, 0x01]);
    assert_eq!(
        flow.poll().await.unwrap(),
        QrPoll::Token(expected_url.clone())
    );
    assert!(expected_url.starts_with("tg://login?token="));
    assert_eq!(flow.current_url(), Some(expected_url.as_str()));
    assert!(!flow.token_expired());

    assert_eq!(
        flow.poll().await.unwrap(),
        QrPoll::Authorized {
            user_id: 42,
            username: Some("reader".to_string()),
        }
    );
    assert_eq!(flow.state(), &LoginState::Authorized(reader()));

    // Once authorized the flow answers from cached state without another RPC call.
    assert_eq!(
        flow.poll().await.unwrap(),
        QrPoll::Authorized {
            user_id: 42,
            username: Some("reader".to_string()),
        }
    );

    let state = state.lock().unwrap();
    // No typed "user scanned but lacked access" error is representable through
    // `QrRpc::export_token`, so except_ids stays empty on every poll.
    assert!(flow.except_ids().is_empty());
    assert_eq!(state.export_calls.len(), 3);
    assert!(state.export_calls.iter().all(Vec::is_empty));
}

#[tokio::test]
async fn waiting_retains_current_token() {
    let (rpc, state) = FakeQrRpc::new(vec![
        LoginToken::Token {
            token: vec![1, 2, 3],
            expires_in: 30,
        },
        LoginToken::Waiting,
    ]);
    let mut flow = LoginFlow::new(rpc);

    let url = match flow.poll().await.unwrap() {
        QrPoll::Token(url) => url,
        other => panic!("expected token, got {other:?}"),
    };
    assert_eq!(flow.poll().await.unwrap(), QrPoll::Waiting);
    assert_eq!(flow.current_url(), Some(url.as_str()));
    assert_eq!(flow.current_token(), Some([1u8, 2, 3].as_slice()));

    let state = state.lock().unwrap();
    assert_eq!(state.export_calls.len(), 2);
    assert!(state.export_calls.iter().all(Vec::is_empty));
}

#[tokio::test]
async fn migrate_then_success() {
    let (rpc, state) = FakeQrRpc::new(vec![
        LoginToken::MigrateTo { dc_id: 2 },
        LoginToken::Success(reader()),
    ]);
    let mut flow = LoginFlow::new(rpc);

    assert_eq!(flow.poll().await.unwrap(), QrPoll::Migrated { dc_id: 2 });
    assert_eq!(state.lock().unwrap().migrate_calls, vec![2]);

    assert_eq!(
        flow.poll().await.unwrap(),
        QrPoll::Authorized {
            user_id: 42,
            username: Some("reader".to_string()),
        }
    );
    assert_eq!(state.lock().unwrap().export_calls.len(), 2);
}

#[tokio::test]
async fn expires_in_refresh_eventually_changes_token() {
    let (rpc, _state) = FakeQrRpc::new(vec![
        LoginToken::Token {
            token: vec![0xaa],
            expires_in: 0,
        },
        LoginToken::Token {
            token: vec![0xbb],
            expires_in: 30,
        },
    ]);
    let mut flow = LoginFlow::new(rpc);

    let first = match flow.poll().await.unwrap() {
        QrPoll::Token(url) => url,
        other => panic!("expected token, got {other:?}"),
    };
    assert_eq!(flow.token_expires_in(), Some(0));
    assert!(flow.token_expired());

    let second = match flow.poll().await.unwrap() {
        QrPoll::Token(url) => url,
        other => panic!("expected refreshed token, got {other:?}"),
    };
    assert_ne!(first, second);
    assert_eq!(second, login_url(&[0xbb]));
    assert_eq!(flow.current_url(), Some(second.as_str()));
    assert!(!flow.token_expired());
    assert_eq!(flow.token_expires_in(), Some(30));
}

#[tokio::test]
async fn two_factor_wrong_password_then_right_password() {
    assert_eq!(PASSWORD_RETRY_DELAY, Duration::from_secs(5));

    let (rpc, state) = FakeQrRpc::new(vec![LoginToken::PasswordNeeded]);
    let mut flow = LoginFlow::new(rpc);

    assert_eq!(flow.poll().await.unwrap(), QrPoll::Needs2fa);
    assert_eq!(flow.state(), &LoginState::Needs2fa);

    // Polling while waiting for the password does not hit the RPC again.
    assert_eq!(flow.poll().await.unwrap(), QrPoll::Needs2fa);
    assert_eq!(state.lock().unwrap().export_calls.len(), 1);

    let err = flow.submit_password("wrong").await.unwrap_err();
    assert!(err.to_string().contains("password invalid"));
    assert_eq!(flow.state(), &LoginState::Needs2fa);
    assert_eq!(flow.poll().await.unwrap(), QrPoll::Needs2fa);

    flow.submit_password("secret").await.unwrap();
    assert_eq!(flow.state(), &LoginState::Authorized(reader()));
    assert_eq!(
        flow.poll().await.unwrap(),
        QrPoll::Authorized {
            user_id: 42,
            username: Some("reader".to_string()),
        }
    );

    let state = state.lock().unwrap();
    assert_eq!(state.password_calls, vec!["wrong", "secret"]);
    assert!(state.import_calls.is_empty());
    assert_eq!(state.export_calls.len(), 1);
}

#[tokio::test]
async fn submit_password_before_password_needed_is_rejected() {
    let (rpc, state) = FakeQrRpc::new(vec![]);
    let mut flow = LoginFlow::new(rpc);

    let err = flow.submit_password("secret").await.unwrap_err();
    assert!(err.to_string().to_lowercase().contains("password"));
    assert!(state.lock().unwrap().password_calls.is_empty());
    assert_eq!(flow.state(), &LoginState::Pending);
}
