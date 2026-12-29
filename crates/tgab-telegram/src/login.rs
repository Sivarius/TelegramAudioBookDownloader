//! QR login state machine driven through the small [`QrRpc`] trait so it can be
//! tested without network and wired to grammers later.

use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use async_trait::async_trait;

use crate::gateway::QrPoll;
use crate::qr::login_url;

/// How long a caller should wait before prompting for the 2FA password again
/// after Telegram rejected it.
pub const PASSWORD_RETRY_DELAY: Duration = Duration::from_secs(5);

/// The Telegram account that completed the login.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedUser {
    pub user_id: i64,
    pub username: Option<String>,
}

/// Raw result of Telegram's `auth.exportLoginToken` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoginToken {
    Waiting,
    Token { token: Vec<u8>, expires_in: u32 },
    Success(AuthorizedUser),
    MigrateTo { dc_id: i32 },
    PasswordNeeded,
}

/// Minimal RPC surface required by [`LoginFlow`]; implemented by the grammers
/// adapter in production and by scripted fakes in tests.
#[async_trait]
pub trait QrRpc: Send {
    /// Export a fresh login token; `except` lists users that scanned a token but
    /// were not allowed to log in and must be excluded from future tokens.
    async fn export_token(&mut self, except: &[i64]) -> Result<LoginToken>;

    /// Accept a login token exported by another device (the approving side of
    /// QR login), e.g. `auth.importLoginToken`.
    async fn import_token(&mut self, token: &[u8]) -> Result<()>;

    /// Finish a login that requires the account's 2FA password.
    async fn check_password(&mut self, password: &str) -> Result<AuthorizedUser>;

    /// Reconnect to a different data center after `LoginToken::MigrateTo`.
    async fn migrate(&mut self, dc_id: i32) -> Result<()>;
}

/// Blanket impl so a type-erased RPC client can drive a [`LoginFlow`] stored in
/// application state (the flow type is generic over its RPC implementation).
#[async_trait]
impl QrRpc for Box<dyn QrRpc> {
    async fn export_token(&mut self, except: &[i64]) -> Result<LoginToken> {
        self.as_mut().export_token(except).await
    }

    async fn import_token(&mut self, token: &[u8]) -> Result<()> {
        self.as_mut().import_token(token).await
    }

    async fn check_password(&mut self, password: &str) -> Result<AuthorizedUser> {
        self.as_mut().check_password(password).await
    }

    async fn migrate(&mut self, dc_id: i32) -> Result<()> {
        self.as_mut().migrate(dc_id).await
    }
}

/// Coarse lifecycle state of a [`LoginFlow`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoginState {
    /// Login is in progress (waiting for a scan or a QR token).
    Pending,
    /// Telegram asked for the 2FA password.
    Needs2fa,
    /// Login finished.
    Authorized(AuthorizedUser),
}

#[derive(Debug, Clone)]
struct CurrentToken {
    url: String,
    token: Vec<u8>,
    expires_in: u32,
    expires_at: Instant,
}

/// State machine that turns repeated [`QrRpc::export_token`] results into the
/// poll states the UI understands ([`QrPoll`]).
pub struct LoginFlow<R: QrRpc> {
    rpc: R,
    state: LoginState,
    except_ids: Vec<i64>,
    current: Option<CurrentToken>,
}

impl<R: QrRpc> LoginFlow<R> {
    pub fn new(rpc: R) -> Self {
        Self {
            rpc,
            state: LoginState::Pending,
            // `QrRpc::export_token` returns `anyhow::Result`, which carries no
            // typed "user scanned but lacks access" error and therefore no user
            // id to accumulate; keep the list for the real API parameter.
            except_ids: Vec::new(),
            current: None,
        }
    }

    pub fn state(&self) -> &LoginState {
        &self.state
    }

    /// Login URL of the most recently exported token, if any.
    pub fn current_url(&self) -> Option<&str> {
        self.current.as_ref().map(|t| t.url.as_str())
    }

    /// Raw bytes of the most recently exported token, if any.
    pub fn current_token(&self) -> Option<&[u8]> {
        self.current.as_ref().map(|t| t.token.as_slice())
    }

    /// `expires_in` value reported with the most recent token.
    pub fn token_expires_in(&self) -> Option<u32> {
        self.current.as_ref().map(|t| t.expires_in)
    }

    /// Whether the current token is past its `expires_in` lifetime. `true` when
    /// no token has been exported yet.
    pub fn token_expired(&self) -> bool {
        match &self.current {
            Some(token) => Instant::now() >= token.expires_at,
            None => true,
        }
    }

    pub fn except_ids(&self) -> &[i64] {
        &self.except_ids
    }

    /// Advance the login by one RPC step.
    pub async fn poll(&mut self) -> Result<QrPoll> {
        match &self.state {
            LoginState::Authorized(user) => {
                return Ok(QrPoll::Authorized {
                    user_id: user.user_id,
                    username: user.username.clone(),
                });
            }
            LoginState::Needs2fa => return Ok(QrPoll::Needs2fa),
            LoginState::Pending => {}
        }

        match self.rpc.export_token(&self.except_ids).await? {
            LoginToken::Waiting => Ok(QrPoll::Waiting),
            LoginToken::Token { token, expires_in } => {
                let url = login_url(&token);
                self.current = Some(CurrentToken {
                    url: url.clone(),
                    token,
                    expires_in,
                    expires_at: Instant::now() + Duration::from_secs(u64::from(expires_in)),
                });
                Ok(QrPoll::Token(url))
            }
            LoginToken::Success(user) => {
                self.state = LoginState::Authorized(user.clone());
                Ok(QrPoll::Authorized {
                    user_id: user.user_id,
                    username: user.username,
                })
            }
            LoginToken::MigrateTo { dc_id } => {
                self.rpc.migrate(dc_id).await?;
                Ok(QrPoll::Migrated { dc_id })
            }
            LoginToken::PasswordNeeded => {
                self.state = LoginState::Needs2fa;
                Ok(QrPoll::Needs2fa)
            }
        }
    }

    /// Submit the 2FA password after [`Self::poll`] returned [`QrPoll::Needs2fa`].
    ///
    /// On rejection the flow stays in [`LoginState::Needs2fa`] so the caller
    /// can retry after [`PASSWORD_RETRY_DELAY`]. On success subsequent polls
    /// return [`QrPoll::Authorized`] from cached state.
    pub async fn submit_password(&mut self, password: &str) -> Result<()> {
        if self.state != LoginState::Needs2fa {
            bail!("password submitted but Telegram has not requested a password");
        }
        match self.rpc.check_password(password).await {
            Ok(user) => {
                self.state = LoginState::Authorized(user);
                Ok(())
            }
            Err(err) => Err(err),
        }
    }
}
