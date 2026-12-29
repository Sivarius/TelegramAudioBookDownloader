//! `tgab qr-login`: drive [`LoginFlow`] from the terminal.
//!
//! The loop is generic over [`QrLoginIo`] so the whole command can be tested
//! against a scripted [`QrRpc`] without network or a real TTY.

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use qrcode::QrCode;
use qrcode::render::unicode::Dense1x2;
use tgab_telegram::gateway::QrPoll;
use tgab_telegram::login::{AuthorizedUser, LoginFlow, PASSWORD_RETRY_DELAY, QrRpc};

/// How long to wait between login-token polls.
pub const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Side effects of the command: printing lines and asking for the 2FA password.
pub trait QrLoginIo {
    /// Print one line (a multi-line string is allowed for the ASCII QR block).
    fn line(&mut self, text: &str);

    /// Prompt for the 2FA password and return it without the trailing newline.
    fn prompt_password(&mut self) -> Result<String>;
}

/// Terminal-backed [`QrLoginIo`] writing to stdout and reading stdin.
pub struct StdioIo;

impl QrLoginIo for StdioIo {
    fn line(&mut self, text: &str) {
        println!("{text}");
    }

    fn prompt_password(&mut self) -> Result<String> {
        print!("2FA password: ");
        io::stdout().flush().context("failed to flush stdout")?;
        let mut password = String::new();
        let read = io::stdin()
            .read_line(&mut password)
            .context("failed to read 2FA password from stdin")?;
        if read == 0 {
            bail!("stdin closed while waiting for the 2FA password");
        }
        Ok(password.trim().to_string())
    }
}

/// Knobs for [`run_qr_login`].
#[derive(Debug, Clone)]
pub struct QrLoginOptions {
    /// When set, every new login URL is also saved as a PNG image at this path.
    pub png: Option<PathBuf>,
    /// Delay between polls while waiting for a scan.
    pub poll_interval: Duration,
    /// Delay before prompting again after Telegram rejected the 2FA password.
    pub password_retry_delay: Duration,
}

impl Default for QrLoginOptions {
    fn default() -> Self {
        Self {
            png: None,
            poll_interval: POLL_INTERVAL,
            password_retry_delay: PASSWORD_RETRY_DELAY,
        }
    }
}

/// Run the QR login loop until the account is authorized.
///
/// Prints the login URL and its ASCII QR code whenever the URL changes, asks
/// for the 2FA password when Telegram requests it, and returns the authorized
/// user after printing `authorized as <id> (<username>)`.
pub async fn run_qr_login<R: QrRpc, I: QrLoginIo>(
    flow: &mut LoginFlow<R>,
    io: &mut I,
    opts: &QrLoginOptions,
) -> Result<AuthorizedUser> {
    let mut shown_url: Option<String> = None;
    loop {
        match flow.poll().await? {
            QrPoll::Waiting => sleep(opts.poll_interval).await,
            QrPoll::Migrated { dc_id } => {
                io.line(&format!("migrated to DC {dc_id}, continuing login"));
                sleep(opts.poll_interval).await;
            }
            QrPoll::Token(url) => {
                if shown_url.as_deref() != Some(url.as_str()) {
                    io.line(
                        "Scan this QR code in Telegram (Settings -> Devices -> Link Desktop Device):",
                    );
                    io.line(&url);
                    io.line(&ascii_qr(&url)?);
                    if let Some(path) = &opts.png {
                        write_qr_png(&url, path)?;
                        io.line(&format!("saved QR code to {}", path.display()));
                    }
                    shown_url = Some(url);
                }
                sleep(opts.poll_interval).await;
            }
            QrPoll::Needs2fa => {
                let password = io.prompt_password()?;
                match flow.submit_password(&password).await {
                    Ok(()) => {}
                    Err(err) => {
                        io.line(&format!("password rejected: {err}"));
                        sleep(opts.password_retry_delay).await;
                    }
                }
            }
            QrPoll::Authorized { user_id, username } => {
                let name = username.as_deref().unwrap_or("-");
                io.line(&format!("authorized as {user_id} ({name})"));
                return Ok(AuthorizedUser { user_id, username });
            }
        }
    }
}

async fn sleep(duration: Duration) {
    if !duration.is_zero() {
        tokio::time::sleep(duration).await;
    }
}

/// Render `url` as an ASCII QR code made of unicode half-block characters.
pub fn ascii_qr(url: &str) -> Result<String> {
    let code = QrCode::new(url.as_bytes()).context("failed to encode QR code")?;
    Ok(code.render::<Dense1x2>().build())
}

/// Render `url` as a PNG QR code at `path` (creating parent directories).
pub fn write_qr_png(url: &str, path: &Path) -> Result<()> {
    let code = QrCode::new(url.as_bytes()).context("failed to encode QR code")?;
    let image = code
        .render::<image::Luma<u8>>()
        .min_dimensions(256, 256)
        .build();
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory for {}", path.display()))?;
    }
    image
        .save_with_format(path, image::ImageFormat::Png)
        .with_context(|| format!("failed to write QR code PNG to {}", path.display()))
}
