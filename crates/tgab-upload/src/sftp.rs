//! SFTP upload client: port of `legacy-python/src/core/sftp_client.py` on top
//! of `russh` + `russh-sftp`.
//!
//! The client mirrors the legacy [`SFTPSync`] surface (connect, validate,
//! prepare channel directory, upload-if-needed, verify, status check) while
//! fixing one legacy wart: uploads stream to a sibling `.part` file, are
//! verified, and only then renamed into place, so an interrupted transfer
//! never leaves a truncated file under the final name.
//!
//! Remote operations sit behind the [`SftpTransport`] trait so the client can
//! be exercised against an in-memory fake in tests; [`RusshSftpTransport`] is
//! the production implementation.
//!
//! # Host key verification
//!
//! The legacy client used paramiko's `load_system_host_keys()` together with
//! `AutoAddPolicy()`: a host key recorded in `known_hosts` must match (a
//! mismatch is rejected), an unknown host is accepted and its key is appended
//! to `known_hosts`. That is [`HostKeyMode::AcceptNew`] — the default here.
//! [`HostKeyMode::Strict`] refuses unknown hosts, [`HostKeyMode::Insecure`]
//! accepts any host key without consulting or updating `known_hosts`.

use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use russh_sftp::client::SftpSession;
use russh_sftp::client::error::Error as RusshSftpError;
use russh_sftp::protocol::StatusCode;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::hash::{HASH_CHUNK_SIZE, sha256_file};

/// Upload read/write chunk: 256 KiB.
const UPLOAD_CHUNK_SIZE: usize = 256 * 1024;

/// Default socket/auth timeout matching legacy paramiko `timeout=12`.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(12);

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Errors returned by the SFTP client and its transports.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SftpError {
    /// Invalid client configuration (missing host/username, bad port, ...).
    #[error("SFTP: {0}")]
    InvalidConfig(String),
    /// Operation attempted before `connect` succeeded.
    #[error("SFTP: not connected")]
    NotConnected,
    /// Remote path does not exist (`SSH_FX_NO_SUCH_FILE`).
    #[error("SFTP: no such file: {0}")]
    NotFound(String),
    /// SSH/SFTP authentication failure.
    #[error("SFTP: {0}")]
    Auth(String),
    /// Local file/system I/O failure.
    #[error("SFTP: I/O error: {0}")]
    Io(String),
    /// Remote verification failed after upload.
    #[error("SFTP: {0}")]
    VerifyFailed(String),
    /// Any other transport failure (protocol, connection, server status).
    #[error("SFTP: {0}")]
    Other(String),
}

// ---------------------------------------------------------------------------
// Transport trait
// ---------------------------------------------------------------------------

/// Remote metadata needed by the client (SFTP `stat`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteStat {
    pub size: u64,
    pub is_dir: bool,
}

/// Progress callback: bytes transferred / total bytes.
pub type ProgressCallback = dyn Fn(u64, u64) + Send + Sync;

/// Raw remote operations the SFTP client orchestrates.
///
/// Production code uses [`RusshSftpTransport`]; tests provide an in-memory
/// fake. Implementations must not require an active network connection to be
/// constructed — connection setup lives in the connector, not here.
#[async_trait]
pub trait SftpTransport: Send + Sync {
    /// Create a single directory (parent must exist).
    async fn mkdir(&self, path: &str) -> Result<(), SftpError>;

    /// `stat` a remote path.
    async fn stat(&self, path: &str) -> Result<RemoteStat, SftpError>;

    /// List entry names in a remote directory (without `.`/`..`).
    async fn list_dir(&self, path: &str) -> Result<Vec<String>, SftpError>;

    /// Stream `local_path` to `remote_path`, creating/truncating it, and
    /// report `(bytes_written, total)` to `progress` after each chunk.
    async fn upload_file(
        &self,
        local_path: &Path,
        remote_path: &str,
        progress: Option<&ProgressCallback>,
    ) -> Result<(), SftpError>;

    /// SHA-256 (lowercase hex) of a remote file, streamed in chunks.
    async fn sha256_file(&self, remote_path: &str) -> Result<String, SftpError>;

    /// Rename `from` to `to`, replacing `to` if it exists.
    async fn rename(&self, from: &str, to: &str) -> Result<(), SftpError>;

    /// Remove a remote file; missing files are reported as [`SftpError::NotFound`].
    async fn remove_file(&self, path: &str) -> Result<(), SftpError>;

    /// Tear the connection down. Best-effort.
    async fn close(&self) {}
}

/// Opens a connected transport for the given configuration.
///
/// Injected in tests; production uses [`RusshSftpTransport::connect`].
pub type SftpConnector = Arc<
    dyn Fn(
            &SftpConfig,
        )
            -> Pin<Box<dyn Future<Output = Result<Box<dyn SftpTransport>, SftpError>> + Send>>
        + Send
        + Sync,
>;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// How the server's host key is verified during the SSH handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HostKeyMode {
    /// Check `known_hosts`; reject a mismatch, accept and record an unknown
    /// host (legacy `load_system_host_keys` + `AutoAddPolicy`). Default.
    #[default]
    AcceptNew,
    /// Check `known_hosts`; reject unknown hosts and mismatches.
    Strict,
    /// Accept any host key without touching `known_hosts`.
    Insecure,
}

/// SFTP connection settings.
///
/// Field set mirrors the legacy `Settings` SFTP group (`USE_SFTP`,
/// `SFTP_HOST`, `SFTP_PORT`, `SFTP_USERNAME`, `SFTP_PASSWORD`,
/// `SFTP_REMOTE_DIR`) plus optional key auth and host-key policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SftpConfig {
    /// `USE_SFTP`.
    pub enabled: bool,
    /// `SFTP_HOST`.
    pub host: String,
    /// `SFTP_PORT` (validated to `1..=65535` at connect time).
    pub port: u32,
    /// `SFTP_USERNAME`.
    pub username: String,
    /// `SFTP_PASSWORD`; empty means password auth is skipped.
    pub password: String,
    /// Optional private key for public-key auth, tried before the password.
    pub key_path: Option<PathBuf>,
    /// Passphrase for an encrypted `key_path`.
    pub key_passphrase: Option<String>,
    /// `SFTP_REMOTE_DIR`; empty means `/`.
    pub remote_dir: String,
    /// Host key verification policy (default [`HostKeyMode::AcceptNew`]).
    pub host_key_mode: HostKeyMode,
    /// Override for the `known_hosts` file (default `~/.ssh/known_hosts`).
    pub known_hosts_path: Option<PathBuf>,
    /// Connect / inactivity timeout (legacy `timeout=12` seconds).
    pub connect_timeout: Duration,
}

impl Default for SftpConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            host: String::new(),
            port: 22,
            username: String::new(),
            password: String::new(),
            key_path: None,
            key_passphrase: None,
            remote_dir: "/uploads".to_string(),
            host_key_mode: HostKeyMode::default(),
            known_hosts_path: None,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
        }
    }
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

/// SFTP upload client, mirroring the legacy `SFTPSync` behavior.
pub struct SftpClient {
    config: SftpConfig,
    connector: SftpConnector,
    transport: Option<Box<dyn SftpTransport>>,
    remote_channel_dir: String,
    remote_file_names: BTreeSet<String>,
}

impl fmt::Debug for SftpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SftpClient")
            .field("config", &self.config)
            .field("connected", &self.transport.is_some())
            .field("remote_channel_dir", &self.remote_channel_dir)
            .field("remote_file_names", &self.remote_file_names)
            .finish()
    }
}

impl SftpClient {
    /// Create a client that connects through the real russh transport.
    pub fn new(config: SftpConfig) -> Self {
        Self::with_connector(config, default_connector())
    }

    /// Create a client using a custom connector (tests).
    pub fn with_connector(config: SftpConfig, connector: SftpConnector) -> Self {
        Self {
            config,
            connector,
            transport: None,
            remote_channel_dir: String::new(),
            remote_file_names: BTreeSet::new(),
        }
    }

    /// Create an already-connected client over a prepared transport (tests).
    pub fn with_transport(config: SftpConfig, transport: Box<dyn SftpTransport>) -> Self {
        Self {
            config,
            connector: default_connector(),
            transport: Some(transport),
            remote_channel_dir: String::new(),
            remote_file_names: BTreeSet::new(),
        }
    }

    /// Legacy `enabled` property.
    pub fn enabled(&self) -> bool {
        self.config.enabled
    }

    /// Whether a transport is currently attached.
    pub fn is_connected(&self) -> bool {
        self.transport.is_some()
    }

    /// The active configuration.
    pub fn config(&self) -> &SftpConfig {
        &self.config
    }

    /// Remote directory prepared by [`Self::prepare_channel_dir`].
    pub fn remote_channel_dir(&self) -> &str {
        &self.remote_channel_dir
    }

    /// Validate host/username/port before opening a connection.
    fn validate_config(&self) -> Result<(), SftpError> {
        if self.config.host.trim().is_empty() || self.config.username.trim().is_empty() {
            return Err(SftpError::InvalidConfig(
                "SFTP включен, но не заполнены host/username.".to_string(),
            ));
        }
        if self.config.port == 0 || self.config.port > 65535 {
            return Err(SftpError::InvalidConfig(
                "SFTP_PORT должен быть в диапазоне 1..65535.".to_string(),
            ));
        }
        Ok(())
    }

    /// Connect to the SFTP server. A disabled client is a no-op.
    pub async fn connect(&mut self) -> Result<(), SftpError> {
        if !self.config.enabled {
            return Ok(());
        }
        self.validate_config()?;
        let transport = (self.connector)(&self.config).await?;
        self.transport = Some(transport);
        Ok(())
    }

    /// Close the connection if open.
    pub async fn close(&mut self) {
        if let Some(transport) = self.transport.take() {
            transport.close().await;
        }
    }

    fn base_remote_dir(&self) -> String {
        let base = self.config.remote_dir.trim();
        if base.is_empty() {
            "/".to_string()
        } else {
            base.to_string()
        }
    }

    fn transport(&self) -> Result<&dyn SftpTransport, SftpError> {
        self.transport.as_deref().ok_or(SftpError::NotConnected)
    }

    /// `stat` a remote path.
    pub async fn stat(&self, remote_path: &str) -> Result<RemoteStat, SftpError> {
        self.transport()?.stat(remote_path).await
    }

    /// List entry names in a remote directory.
    pub async fn list(&self, remote_dir: &str) -> Result<Vec<String>, SftpError> {
        self.transport()?.list_dir(remote_dir).await
    }

    /// Delete a remote file. A missing file is treated as already deleted.
    pub async fn delete(&self, remote_path: &str) -> Result<(), SftpError> {
        match self.transport()?.remove_file(remote_path).await {
            Ok(()) => Ok(()),
            Err(SftpError::NotFound(_)) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Legacy `validate_connection`: connect, ensure the base remote directory
    /// exists, and always close. Returns `(ok, message)`; never raises.
    pub async fn validate_connection(&mut self) -> (bool, String) {
        if !self.config.enabled {
            return (true, "SFTP выключен.".to_string());
        }

        let outcome: Result<String, SftpError> = match self.connect().await {
            Ok(()) => {
                let base_remote = self.base_remote_dir();
                match self.ensure_remote_dir(&base_remote).await {
                    Ok(()) => Ok(base_remote),
                    Err(err) => Err(err),
                }
            }
            Err(err) => Err(err),
        };
        self.close().await;

        match outcome {
            Ok(base_remote) => (
                true,
                format!("SFTP: подключение установлено. Каталог доступен: {base_remote}"),
            ),
            Err(err) => (false, format!("SFTP: ошибка подключения ({err})")),
        }
    }

    /// Legacy `prepare_channel_dir`: ensure base + channel directory exist and
    /// cache the channel listing.
    pub async fn prepare_channel_dir(&mut self, channel_folder: &str) -> Result<(), SftpError> {
        if !self.config.enabled {
            return Ok(());
        }
        self.transport()?;

        let base_remote = self.base_remote_dir();
        self.ensure_remote_dir(&base_remote).await?;
        let channel_remote = posix_join(base_remote.trim_end_matches('/'), channel_folder);
        self.ensure_remote_dir(&channel_remote).await?;
        let names = self.list(&channel_remote).await?;
        self.remote_channel_dir = channel_remote;
        self.remote_file_names = names.into_iter().collect();
        Ok(())
    }

    /// Legacy `ensure_remote_dir`: `mkdir -p` for an absolute or relative path.
    pub async fn ensure_remote_dir(&self, remote_dir: &str) -> Result<(), SftpError> {
        let path = remote_dir.trim();
        if path.is_empty() {
            return Ok(());
        }
        let transport = self.transport()?;

        let is_abs = path.starts_with('/');
        let mut current = if is_abs {
            "/".to_string()
        } else {
            String::new()
        };

        for part in path.split('/').filter(|part| !part.is_empty()) {
            current = posix_join(&current, part);
            match transport.stat(&current).await {
                Ok(_) => {}
                Err(SftpError::NotFound(_)) => transport.mkdir(&current).await?,
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    /// Compute the SHA-256 (lowercase hex) of a local file.
    pub fn sha256_local(path: &Path) -> Result<String, SftpError> {
        sha256_file(path, |_, _| {})
            .map_err(|err| SftpError::Io(format!("{}: {err}", path.display())))
    }

    /// Legacy `verify_remote_file`: compare remote size, and optionally hash,
    /// against the local file. Returns `(size_match, hash_match)`.
    pub async fn verify_remote_file(
        &self,
        local_file_path: &Path,
        remote_file_path: &str,
        verify_hash: bool,
        local_hash: &str,
    ) -> Result<(bool, bool), SftpError> {
        let transport = self.transport()?;
        let local_size = local_file_size(local_file_path)?;
        let remote_stat = transport.stat(remote_file_path).await?;
        let size_match = remote_stat.size == local_size;

        let mut hash_match = true;
        if verify_hash {
            let local_hash_value = if local_hash.trim().is_empty() {
                Self::sha256_local(local_file_path)?
            } else {
                local_hash.trim().to_string()
            };
            let remote_hash = transport.sha256_file(remote_file_path).await?;
            hash_match = local_hash_value == remote_hash;
        }
        Ok((size_match, hash_match))
    }

    /// Legacy `upload_file_if_needed`: upload the local file into the prepared
    /// channel directory unless an identical (verified) remote copy exists.
    ///
    /// Uploads stream to `<remote>.part`, are verified, then renamed into
    /// place; the `.part` file is removed on any failure.
    ///
    /// Soft refusals (disabled, not connected, no channel dir, empty file
    /// name, already verified) return `Ok((false, message))`, mirroring the
    /// legacy `(ok, message)` tuples. Verification failures return `Err`.
    pub async fn upload_file_if_needed(
        &mut self,
        local_file_path: &Path,
        progress: Option<&ProgressCallback>,
        verify_hash: bool,
        force_upload: bool,
    ) -> Result<(bool, String), SftpError> {
        if !self.config.enabled {
            return Ok((false, "SFTP выключен.".to_string()));
        }
        if self.transport.is_none() {
            return Ok((false, "SFTP не подключен.".to_string()));
        }
        if self.remote_channel_dir.is_empty() {
            return Ok((false, "Не подготовлен удаленный каталог.".to_string()));
        }
        let file_name = match local_file_path.file_name().and_then(|name| name.to_str()) {
            Some(name) if !name.is_empty() => name.to_string(),
            _ => return Ok((false, "Пустое имя файла.".to_string())),
        };
        let remote_path = posix_join(&self.remote_channel_dir, &file_name);

        let remote_exists = if self.remote_file_names.contains(&file_name) {
            true
        } else {
            self.transport()?.stat(&remote_path).await.is_ok()
        };

        let mut uploaded = false;
        let mut reuploaded = false;

        if remote_exists && !force_upload {
            let (size_match, hash_match) = self
                .verify_remote_file(local_file_path, &remote_path, verify_hash, "")
                .await?;
            let verified = size_match && hash_match;
            if verified {
                self.remote_file_names.insert(file_name);
                return Ok((
                    false,
                    format!(
                        "already_exists; remote={remote_path}; size_match={}; \
                         hash_match={}; verified={}",
                        py_bool(size_match),
                        py_bool(hash_match),
                        py_bool(verified)
                    ),
                ));
            }
            reuploaded = true;
        }

        let (size_match, hash_match) = if force_upload || !remote_exists || reuploaded {
            let local_size = local_file_size(local_file_path)?;
            let part_path = format!("{remote_path}.part");
            let transport = self.transport()?;

            if let Err(err) = transport
                .upload_file(local_file_path, &part_path, progress)
                .await
            {
                let _ = transport.remove_file(&part_path).await;
                return Err(err);
            }
            if let Some(progress) = progress {
                progress(local_size, local_size);
            }

            let verification = self
                .verify_remote_file(local_file_path, &part_path, verify_hash, "")
                .await;
            let (size_match, hash_match) = match verification {
                Ok(pair) => pair,
                Err(err) => {
                    let _ = transport.remove_file(&part_path).await;
                    return Err(err);
                }
            };
            if !(size_match && hash_match) {
                let _ = transport.remove_file(&part_path).await;
                return Err(SftpError::VerifyFailed(format!(
                    "SFTP verify failed: remote={remote_path} size_match={} hash_match={}",
                    py_bool(size_match),
                    py_bool(hash_match)
                )));
            }
            if let Err(err) = transport.rename(&part_path, &remote_path).await {
                let _ = transport.remove_file(&part_path).await;
                return Err(err);
            }
            uploaded = true;
            (size_match, hash_match)
        } else {
            self.verify_remote_file(local_file_path, &remote_path, verify_hash, "")
                .await?
        };

        if uploaded {
            self.remote_file_names.insert(file_name);
        }

        let verified = size_match && hash_match;
        if !verified {
            return Err(SftpError::VerifyFailed(format!(
                "SFTP verify failed: remote={remote_path} size_match={} hash_match={}",
                py_bool(size_match),
                py_bool(hash_match)
            )));
        }
        let reason = if reuploaded {
            "reuploaded"
        } else if uploaded {
            "uploaded"
        } else {
            "already_exists"
        };
        Ok((
            uploaded,
            format!(
                "{reason}; remote={remote_path}; size_match={}; hash_match={}; verified={}",
                py_bool(size_match),
                py_bool(hash_match),
                py_bool(verified)
            ),
        ))
    }

    /// Legacy `check_remote_file_status`: report whether the remote copy of
    /// the local file exists and matches.
    pub async fn check_remote_file_status(
        &mut self,
        local_file_path: &Path,
        verify_hash: bool,
        local_hash: &str,
    ) -> Result<(bool, String), SftpError> {
        if !self.config.enabled {
            return Ok((false, "SFTP выключен.".to_string()));
        }
        if self.transport.is_none() {
            return Ok((false, "SFTP не подключен.".to_string()));
        }
        if self.remote_channel_dir.is_empty() {
            return Ok((false, "Не подготовлен удаленный каталог.".to_string()));
        }
        let file_name = match local_file_path.file_name().and_then(|name| name.to_str()) {
            Some(name) if !name.is_empty() => name.to_string(),
            _ => return Ok((false, "Пустое имя файла.".to_string())),
        };
        let remote_path = posix_join(&self.remote_channel_dir, &file_name);

        match self.transport()?.stat(&remote_path).await {
            Ok(_) => {}
            Err(SftpError::NotFound(_)) => {
                return Ok((false, format!("remote_missing; remote={remote_path}")));
            }
            Err(err) => return Err(err),
        }

        let (size_match, hash_match) = self
            .verify_remote_file(local_file_path, &remote_path, verify_hash, local_hash)
            .await?;
        let verified = size_match && hash_match;
        if verified {
            self.remote_file_names.insert(file_name);
        }
        Ok((
            verified,
            format!(
                "remote={remote_path}; size_match={}; hash_match={}; verified={}",
                py_bool(size_match),
                py_bool(hash_match),
                py_bool(verified)
            ),
        ))
    }
}

fn default_connector() -> SftpConnector {
    Arc::new(|config: &SftpConfig| {
        let config = config.clone();
        Box::pin(async move {
            let transport = RusshSftpTransport::connect(&config).await?;
            Ok(Box::new(transport) as Box<dyn SftpTransport>)
        })
    })
}

/// Format a bool like Python's `str(bool)`: `True` / `False`.
///
/// The legacy status messages are part of the UI contract, so they keep the
/// Python spelling.
fn py_bool(value: bool) -> &'static str {
    if value { "True" } else { "False" }
}

fn local_file_size(path: &Path) -> Result<u64, SftpError> {
    std::fs::metadata(path)
        .map(|meta| meta.len())
        .map_err(|err| SftpError::Io(format!("{}: {err}", path.display())))
}

/// `posixpath.join`-compatible join (SFTP paths always use `/`).
fn posix_join(dir: &str, name: &str) -> String {
    if name.is_empty() {
        return dir.to_string();
    }
    if dir.is_empty() {
        return name.to_string();
    }
    if name.starts_with('/') {
        return name.to_string();
    }
    if dir == "/" {
        return format!("/{name}");
    }
    format!("{}/{}", dir.trim_end_matches('/'), name)
}

// ---------------------------------------------------------------------------
// Production transport (russh + russh-sftp)
// ---------------------------------------------------------------------------

struct ClientHandler {
    host: String,
    port: u16,
    mode: HostKeyMode,
    known_hosts_path: Option<PathBuf>,
}

impl russh::client::Handler for ClientHandler {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        server_public_key: &russh::keys::PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        if self.mode == HostKeyMode::Insecure {
            return Ok(true);
        }
        let key = server_public_key.public_key();
        let path = self
            .known_hosts_path
            .clone()
            .unwrap_or_else(default_known_hosts_path);

        match russh::keys::known_hosts::check_known_hosts_path(&self.host, self.port, &key, &path) {
            Ok(true) => Ok(true),
            Ok(false) => match self.mode {
                HostKeyMode::AcceptNew => {
                    if let Err(err) = russh::keys::known_hosts::learn_known_hosts_path(
                        &self.host, self.port, &key, &path,
                    ) {
                        tracing::warn!(
                            host = %self.host,
                            port = self.port,
                            error = %err,
                            "failed to record SFTP host key in known_hosts"
                        );
                    }
                    Ok(true)
                }
                HostKeyMode::Strict => Ok(false),
                HostKeyMode::Insecure => Ok(true),
            },
            Err(err) => {
                // Key changed or known_hosts unreadable: reject (legacy BadHostKeyException).
                tracing::warn!(
                    host = %self.host,
                    port = self.port,
                    error = %err,
                    "SFTP host key rejected"
                );
                Ok(false)
            }
        }
    }
}

fn default_known_hosts_path() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_default()
        .join(".ssh")
        .join("known_hosts")
}

fn map_sftp_error(err: RusshSftpError) -> SftpError {
    match &err {
        RusshSftpError::Status(status) if status.status_code == StatusCode::NoSuchFile => {
            SftpError::NotFound(status.error_message.clone())
        }
        _ => SftpError::Other(err.to_string()),
    }
}

/// [`SftpTransport`] backed by a real `russh` SSH session and SFTP subsystem.
pub struct RusshSftpTransport {
    handle: russh::client::Handle<ClientHandler>,
    sftp: SftpSession,
}

impl RusshSftpTransport {
    /// Open an SSH connection, authenticate (key first if configured, then
    /// password) and start the SFTP subsystem.
    pub async fn connect(config: &SftpConfig) -> Result<Self, SftpError> {
        let port = u16::try_from(config.port).map_err(|_| {
            SftpError::InvalidConfig("SFTP_PORT должен быть в диапазоне 1..65535.".to_string())
        })?;

        let handler = ClientHandler {
            host: config.host.clone(),
            port,
            mode: config.host_key_mode,
            known_hosts_path: config.known_hosts_path.clone(),
        };
        let mut ssh_config = russh::client::Config::default();
        ssh_config.inactivity_timeout = Some(config.connect_timeout);
        ssh_config.keepalive_interval = Some(Duration::from_secs(30));
        ssh_config.nodelay = true;

        let connect =
            russh::client::connect(Arc::new(ssh_config), (config.host.as_str(), port), handler);
        let mut handle = tokio::time::timeout(config.connect_timeout, connect)
            .await
            .map_err(|_| SftpError::Other(format!("таймаут подключения к {}:{port}", config.host)))?
            .map_err(|err| {
                SftpError::Other(format!(
                    "ошибка подключения к {}:{port}: {err}",
                    config.host
                ))
            })?;

        let mut authenticated = false;
        if let Some(key_path) = &config.key_path {
            let key = russh::keys::load_secret_key(key_path, config.key_passphrase.as_deref())
                .map_err(|err| {
                    SftpError::Auth(format!(
                        "не удалось загрузить ключ {}: {err}",
                        key_path.display()
                    ))
                })?;
            let hash_alg = handle
                .best_supported_rsa_hash()
                .await
                .ok()
                .flatten()
                .flatten();
            let key = russh::keys::PrivateKeyWithHashAlg::new(Arc::new(key), hash_alg);
            let result = handle
                .authenticate_publickey(&config.username, key)
                .await
                .map_err(|err| SftpError::Auth(format!("ошибка аутентификации по ключу: {err}")))?;
            authenticated = result.success();
        }
        if !authenticated && !config.password.is_empty() {
            let result = handle
                .authenticate_password(&config.username, &config.password)
                .await
                .map_err(|err| SftpError::Auth(format!("ошибка аутентификации: {err}")))?;
            authenticated = result.success();
        }
        if !authenticated {
            return Err(SftpError::Auth(format!(
                "аутентификация отклонена для пользователя {}",
                config.username
            )));
        }

        let channel = handle
            .channel_open_session()
            .await
            .map_err(|err| SftpError::Other(format!("не удалось открыть SSH-сессию: {err}")))?;
        channel
            .request_subsystem(true, "sftp")
            .await
            .map_err(|err| {
                SftpError::Other(format!("не удалось запросить подсистему sftp: {err}"))
            })?;
        let sftp = SftpSession::new(channel.into_stream())
            .await
            .map_err(map_sftp_error)?;

        Ok(Self { handle, sftp })
    }
}

#[async_trait]
impl SftpTransport for RusshSftpTransport {
    async fn mkdir(&self, path: &str) -> Result<(), SftpError> {
        self.sftp.create_dir(path).await.map_err(map_sftp_error)
    }

    async fn stat(&self, path: &str) -> Result<RemoteStat, SftpError> {
        let metadata = self.sftp.metadata(path).await.map_err(map_sftp_error)?;
        Ok(RemoteStat {
            size: metadata.size.unwrap_or(0),
            is_dir: metadata.is_dir(),
        })
    }

    async fn list_dir(&self, path: &str) -> Result<Vec<String>, SftpError> {
        // `ReadDir` already skips `.` and `..`.
        let entries = self.sftp.read_dir(path).await.map_err(map_sftp_error)?;
        Ok(entries.map(|entry| entry.file_name()).collect())
    }

    async fn upload_file(
        &self,
        local_path: &Path,
        remote_path: &str,
        progress: Option<&ProgressCallback>,
    ) -> Result<(), SftpError> {
        let local_display = local_path.display().to_string();
        let mut local = tokio::fs::File::open(local_path)
            .await
            .map_err(|err| SftpError::Io(format!("{local_display}: {err}")))?;
        let total = local
            .metadata()
            .await
            .map_err(|err| SftpError::Io(format!("{local_display}: {err}")))?
            .len();
        let mut remote = self
            .sftp
            .create(remote_path)
            .await
            .map_err(map_sftp_error)?;

        let mut buffer = vec![0u8; UPLOAD_CHUNK_SIZE];
        let mut done: u64 = 0;
        loop {
            let read = local
                .read(&mut buffer)
                .await
                .map_err(|err| SftpError::Io(format!("{local_display}: {err}")))?;
            if read == 0 {
                break;
            }
            remote
                .write_all(&buffer[..read])
                .await
                .map_err(|err| SftpError::Io(err.to_string()))?;
            done += read as u64;
            if let Some(progress) = progress {
                progress(done, total);
            }
        }
        remote
            .flush()
            .await
            .map_err(|err| SftpError::Io(err.to_string()))?;
        remote
            .shutdown()
            .await
            .map_err(|err| SftpError::Io(err.to_string()))?;
        Ok(())
    }

    async fn sha256_file(&self, remote_path: &str) -> Result<String, SftpError> {
        let mut remote = self.sftp.open(remote_path).await.map_err(map_sftp_error)?;
        let mut hasher = Sha256::new();
        let mut buffer = vec![0u8; HASH_CHUNK_SIZE];
        loop {
            let read = remote
                .read(&mut buffer)
                .await
                .map_err(|err| SftpError::Io(err.to_string()))?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        Ok(format!("{:x}", hasher.finalize()))
    }

    async fn rename(&self, from: &str, to: &str) -> Result<(), SftpError> {
        // Prefer the OpenSSH extension that atomically replaces the target.
        match self.sftp.posix_rename(from, to).await {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            Err(err) => return Err(map_sftp_error(err)),
        }
        // Fallback for servers without posix-rename: remove target, then rename.
        match self.sftp.remove_file(to).await {
            Ok(()) => {}
            Err(RusshSftpError::Status(status)) if status.status_code == StatusCode::NoSuchFile => {
            }
            Err(err) => return Err(map_sftp_error(err)),
        }
        self.sftp.rename(from, to).await.map_err(map_sftp_error)
    }

    async fn remove_file(&self, path: &str) -> Result<(), SftpError> {
        self.sftp.remove_file(path).await.map_err(map_sftp_error)
    }

    async fn close(&self) {
        let _ = self
            .handle
            .disconnect(russh::Disconnect::ByApplication, "closing", "en")
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn posix_join_matches_python() {
        assert_eq!(posix_join("/remote", "Ch"), "/remote/Ch");
        assert_eq!(posix_join("/remote/", "Ch"), "/remote/Ch");
        assert_eq!(posix_join("/", "Ch"), "/Ch");
        assert_eq!(posix_join("", "Ch"), "Ch");
        assert_eq!(posix_join("/remote", "f.mp3"), "/remote/f.mp3");
        assert_eq!(posix_join("/remote", ""), "/remote");
    }
}
