//! Telegram gateway abstraction: DTOs and the trait implemented by the grammers client
//! (T4.6) and by in-memory fakes in tests.

use std::path::Path;

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};

/// One audio file discovered in a Telegram channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AudioMessage {
    pub channel_id: i64,
    pub message_id: i32,
    pub file_name: String,
    pub size: u64,
    pub mime: Option<String>,
    pub date: DateTime<Utc>,
}

/// A login token returned by `qr_start` (and used for a QR code image).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoginToken {
    pub token: Vec<u8>,
    pub expires_in: u32,
}

/// Result of polling Telegram's login-token endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QrPoll {
    Waiting,
    Token(String),
    Needs2fa,
    Migrated {
        dc_id: i32,
    },
    Authorized {
        user_id: i64,
        username: Option<String>,
    },
}

/// Transport-agnostic Telegram operations used by the app layer.
#[async_trait]
pub trait TelegramGateway: Send + Sync {
    /// Start a QR login and return the token to render as a QR code.
    async fn qr_start(&self) -> Result<LoginToken>;

    /// Poll the current QR login state.
    async fn qr_poll(&self, token: &LoginToken) -> Result<QrPoll>;

    /// Submit the account's 2FA password when `qr_poll` reported `Needs2fa`.
    async fn submit_password(&self, password: &str) -> Result<()>;

    /// Whether the client holds an authorized session.
    async fn is_authorized(&self) -> Result<bool>;

    /// List audio messages in `channel_ref` with `message_id > after_id`, up to `limit`.
    async fn list_audio(
        &self,
        channel_ref: &str,
        after_id: i32,
        limit: usize,
    ) -> Result<Vec<AudioMessage>>;

    /// Download `message` to `dest_path`, reporting `(done, total)` bytes to `progress`.
    async fn download(
        &self,
        message: &AudioMessage,
        dest_path: &Path,
        progress: &(dyn Fn(u64, u64) + Send + Sync),
    ) -> Result<()>;
}
