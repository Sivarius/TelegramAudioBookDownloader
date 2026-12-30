//! Upload orchestrator: single-file upload with transport selection and
//! cleanup rules (plan task T5.8).
//!
//! Ports the decision-making parts of `legacy-python/src/core/downloader_upload.py`
//! (`_build_remote_sync`, `channel_folder = local_dir.name`, the
//! `cleanup_local_after_sftp/ftps` rule) without touching the database — the
//! caller (`tgab-app`) records `remote_uploads` from the returned
//! [`UploadOutcome`].
//!
//! Flow for one [`UploadRequest`]:
//!
//! 1. Resolve the effective transport from [`Settings`] (legacy precedence:
//!    SFTP before FTPS; a requested transport is honored when it is enabled).
//! 2. Derive the remote channel folder from the local file's parent directory
//!    name (`local_dir.name` in the legacy uploader).
//! 3. Upload through the chosen backend (SFTP: [`SftpBackend`], FTPS:
//!    [`FtpsBackend`]), passing the same verification flags the legacy
//!    caller used (`cleanup_local_after_*` doubles as the hash-verify switch).
//! 4. Only when the upload succeeded (`uploaded` or a verified
//!    `already_exists` skip) and the matching `cleanup_local_after_*` setting
//!    is on, delete the local file; report that in
//!    [`UploadOutcome::deleted_local`]. Any failure leaves the local file
//!    untouched.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use tgab_config::Settings;
use thiserror::Error;

use crate::ftps::{FtpTransport, FtpsError, FtpsOptions, RawFtpsOptions, SuppaFtpTransport};
use crate::ftps_upload::{FtpsUploadConfig, FtpsUploader, posix_join};
use crate::sftp::{SftpClient, SftpConfig, SftpError};

/// Which remote transport an upload uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    /// SFTP (`USE_SFTP`).
    Sftp,
    /// FTPS (`USE_FTPS`).
    Ftps,
}

impl TransportKind {
    /// Legacy transport label used in status messages and the database.
    pub fn name(self) -> &'static str {
        match self {
            Self::Sftp => "SFTP",
            Self::Ftps => "FTPS",
        }
    }
}

/// One file to upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadRequest {
    /// Channel the file belongs to (carried through for the caller's records).
    pub channel_id: i64,
    /// Telegram message the file was downloaded from (carried through).
    pub message_id: i64,
    /// Local file to upload.
    pub local_path: PathBuf,
    /// Requested transport; the settings decide whether it is actually used
    /// (see [`resolve_transport`]).
    pub transport: TransportKind,
}

/// Result of a successful [`UploadOrchestrator::upload`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadOutcome {
    /// Channel id from the request.
    pub channel_id: i64,
    /// Message id from the request.
    pub message_id: i64,
    /// Effective transport that was used.
    pub transport: TransportKind,
    /// Remote path of the uploaded (or already present) file; empty when the
    /// client refused the upload before resolving a path.
    pub remote_path: String,
    /// `true` when bytes were transferred, `false` for a verified
    /// `already_exists` skip (and for soft refusals).
    pub uploaded: bool,
    /// `true` when the local file was deleted (cleanup flag on + success).
    pub deleted_local: bool,
    /// Raw `info` string returned by the transport client.
    pub info: String,
}

/// Errors surfaced by the orchestrator.
#[derive(Debug, Error)]
pub enum UploadError {
    /// Neither SFTP nor FTPS is enabled in the settings (legacy message).
    #[error("Включите SFTP или FTPS для загрузки.")]
    NoTransport,
    /// The local file to upload does not exist.
    #[error("Локальный файл для upload не найден: {}", .0.display())]
    LocalFileMissing(PathBuf),
    /// The channel folder could not be derived from the local path.
    #[error("Не удалось определить папку канала для файла: {}", .0.display())]
    ChannelFolder(PathBuf),
    /// SFTP failure.
    #[error("{0}")]
    Sftp(#[from] SftpError),
    /// FTPS failure.
    #[error("{0}")]
    Ftps(#[from] FtpsError),
    /// Generic backend failure (test doubles, injected backends).
    #[error("upload failed: {0}")]
    Backend(String),
    /// The blocking FTPS worker task failed to join.
    #[error("upload task failed: {0}")]
    Join(String),
}

/// What a backend reports after running one upload attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendOutcome {
    /// `true` when bytes were transferred.
    pub uploaded: bool,
    /// Legacy `info` string (`"<reason>; remote=<path>; ..."`).
    pub info: String,
    /// Remote channel directory prepared by the backend.
    pub remote_channel_dir: String,
}

/// One upload execution path (real SFTP/FTPS client or a test fake).
///
/// The backend owns the whole connect → prepare → upload → close cycle so
/// implementations may keep non-`Send` clients inside a blocking worker.
#[async_trait]
pub trait UploadBackend: Send {
    /// Transport implemented by this backend.
    fn transport(&self) -> TransportKind;

    /// Connect, ensure the remote channel directory, upload `local_path`
    /// into it, and close again.
    async fn upload(
        &mut self,
        channel_folder: &str,
        local_path: &Path,
    ) -> Result<BackendOutcome, UploadError>;
}

/// Factory building the backend for an effective transport.
pub type BackendFactory =
    Arc<dyn Fn(TransportKind) -> Result<Box<dyn UploadBackend>, UploadError> + Send + Sync>;

/// Resolve which transport the settings enable, matching the legacy
/// `_build_remote_sync`: SFTP first, then FTPS, `None` when neither is set.
pub fn select_transport(settings: &Settings) -> Option<TransportKind> {
    if settings.sftp.is_some() {
        Some(TransportKind::Sftp)
    } else if settings.ftps.is_some() {
        Some(TransportKind::Ftps)
    } else {
        None
    }
}

/// Pick the effective transport for a request.
///
/// The requested transport is honored when it is enabled in the settings;
/// otherwise the enabled transport is used (legacy precedence via
/// [`select_transport`]). With neither configured the legacy error message is
/// returned.
pub fn resolve_transport(
    settings: &Settings,
    requested: TransportKind,
) -> Result<TransportKind, UploadError> {
    match requested {
        TransportKind::Sftp if settings.sftp.is_some() => Ok(TransportKind::Sftp),
        TransportKind::Ftps if settings.ftps.is_some() => Ok(TransportKind::Ftps),
        _ => select_transport(settings).ok_or(UploadError::NoTransport),
    }
}

/// Remote channel folder for a local file: the parent directory name
/// (legacy `channel_folder = local_dir.name`).
pub fn channel_folder_for(local_path: &Path) -> Result<String, UploadError> {
    local_path
        .parent()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .ok_or_else(|| UploadError::ChannelFolder(local_path.to_path_buf()))
}

/// Extract `remote=<path>` from a legacy transport `info` string.
pub fn parse_remote_path(info: &str) -> Option<String> {
    let marker = "remote=";
    let start = info.find(marker)? + marker.len();
    let value = info[start..].split(';').next().unwrap_or("").trim();
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}

fn file_name_of(local_path: &Path) -> String {
    local_path
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
        .unwrap_or_default()
}

/// SFTP backend around [`SftpClient`].
pub struct SftpBackend {
    client: SftpClient,
    verify_hash: bool,
}

impl SftpBackend {
    /// Build from an existing client. `verify_hash` is passed to
    /// `upload_file_if_needed` (legacy uses the cleanup flag here).
    pub fn new(client: SftpClient, verify_hash: bool) -> Self {
        Self {
            client,
            verify_hash,
        }
    }

    /// Build the production SFTP backend from [`Settings`].
    pub fn from_settings(settings: &Settings) -> Result<Self, UploadError> {
        let sftp = settings.sftp.as_ref().ok_or(UploadError::NoTransport)?;
        let config = SftpConfig {
            enabled: true,
            host: sftp.host.clone(),
            port: u32::from(sftp.port),
            username: sftp.username.clone(),
            password: sftp.password.clone(),
            remote_dir: sftp.remote_dir.clone(),
            ..SftpConfig::default()
        };
        Ok(Self::new(
            SftpClient::new(config),
            settings.cleanup_local_after_sftp,
        ))
    }
}

#[async_trait]
impl UploadBackend for SftpBackend {
    fn transport(&self) -> TransportKind {
        TransportKind::Sftp
    }

    async fn upload(
        &mut self,
        channel_folder: &str,
        local_path: &Path,
    ) -> Result<BackendOutcome, UploadError> {
        self.client.connect().await?;
        let result: Result<BackendOutcome, SftpError> = async {
            self.client.prepare_channel_dir(channel_folder).await?;
            let (uploaded, info) = self
                .client
                .upload_file_if_needed(local_path, None, self.verify_hash, false)
                .await?;
            Ok(BackendOutcome {
                uploaded,
                info,
                remote_channel_dir: self.client.remote_channel_dir().to_string(),
            })
        }
        .await;
        self.client.close().await;
        Ok(result?)
    }
}

/// FTPS backend around [`FtpsUploader`].
///
/// `FtpsUploader` is not `Send` (its manifest store holds boxed closures), so
/// each upload constructs the uploader inside a blocking worker task; only
/// [`Send`] data (config, options, transport) crosses the boundary.
pub struct FtpsBackend {
    config: FtpsUploadConfig,
    options: FtpsOptions,
    transport: Option<Box<dyn FtpTransport>>,
    verify_hash: bool,
}

impl FtpsBackend {
    /// Build from explicit parts (tests inject a fake [`FtpTransport`]).
    ///
    /// `verify_hash` is passed to `upload_file_if_needed`; the legacy caller
    /// passes `cleanup_local_after_ftps and name != "FTPS"`, so hash
    /// verification during the upload happens on cleanup runs only. The
    /// uploader additionally gates it on `config.verify_hash`
    /// (`FTPS_VERIFY_HASH`).
    pub fn new(
        config: FtpsUploadConfig,
        options: FtpsOptions,
        transport: Box<dyn FtpTransport>,
        verify_hash: bool,
    ) -> Self {
        Self {
            config,
            options,
            transport: Some(transport),
            verify_hash,
        }
    }

    /// Build the production FTPS backend from [`Settings`].
    pub fn from_settings(settings: &Settings) -> Result<Self, UploadError> {
        let ftps = settings.ftps.as_ref().ok_or(UploadError::NoTransport)?;
        let options = FtpsOptions::from_raw(RawFtpsOptions {
            host: ftps.host.clone(),
            port: i32::from(ftps.port),
            username: ftps.username.clone(),
            password: ftps.password.clone(),
            security_mode: ftps.security_mode.clone(),
            verify_tls: ftps.verify_tls,
            passive_mode: ftps.passive_mode,
            encoding: ftps.encoding.clone(),
        })?;
        let config = FtpsUploadConfig {
            enabled: true,
            remote_dir: ftps.remote_dir.clone(),
            verify_hash: settings.ftps_verify_hash,
            ..FtpsUploadConfig::default()
        };
        Ok(Self::new(
            config,
            options,
            Box::new(SuppaFtpTransport::new()),
            settings.cleanup_local_after_ftps,
        ))
    }
}

fn run_ftps_upload(
    config: FtpsUploadConfig,
    options: FtpsOptions,
    transport: Box<dyn FtpTransport>,
    verify_hash: bool,
    channel_folder: &str,
    local_path: &Path,
) -> Result<BackendOutcome, UploadError> {
    let mut uploader = FtpsUploader::new(config, options, transport);
    uploader.connect()?;
    let result: Result<BackendOutcome, FtpsError> = (|| {
        uploader.prepare_channel_dir(channel_folder)?;
        let (uploaded, info) =
            uploader.upload_file_if_needed(local_path, None, verify_hash, false)?;
        Ok(BackendOutcome {
            uploaded,
            info,
            remote_channel_dir: uploader.remote_channel_dir().to_string(),
        })
    })();
    uploader.close();
    Ok(result?)
}

#[async_trait]
impl UploadBackend for FtpsBackend {
    fn transport(&self) -> TransportKind {
        TransportKind::Ftps
    }

    async fn upload(
        &mut self,
        channel_folder: &str,
        local_path: &Path,
    ) -> Result<BackendOutcome, UploadError> {
        let transport = self
            .transport
            .take()
            .ok_or_else(|| UploadError::Backend("FTPS transport already consumed".to_string()))?;
        let config = self.config.clone();
        let options = self.options.clone();
        let verify_hash = self.verify_hash;
        let folder = channel_folder.to_string();
        let local = local_path.to_path_buf();
        tokio::task::spawn_blocking(move || {
            run_ftps_upload(config, options, transport, verify_hash, &folder, &local)
        })
        .await
        .map_err(|err| UploadError::Join(err.to_string()))?
    }
}

fn build_backend(
    settings: &Settings,
    kind: TransportKind,
) -> Result<Box<dyn UploadBackend>, UploadError> {
    match kind {
        TransportKind::Sftp => Ok(Box::new(SftpBackend::from_settings(settings)?)),
        TransportKind::Ftps => Ok(Box::new(FtpsBackend::from_settings(settings)?)),
    }
}

/// Uploads files through the transport selected by the settings.
pub struct UploadOrchestrator {
    settings: Settings,
    factory: BackendFactory,
}

impl UploadOrchestrator {
    /// Production orchestrator using real SFTP/FTPS clients built from
    /// `settings`.
    pub fn new(settings: Settings) -> Self {
        let factory_settings = settings.clone();
        let factory: BackendFactory = Arc::new(move |kind| build_backend(&factory_settings, kind));
        Self { settings, factory }
    }

    /// Orchestrator with a custom backend factory (tests / injected
    /// transports).
    pub fn with_factory(settings: Settings, factory: BackendFactory) -> Self {
        Self { settings, factory }
    }

    /// The settings this orchestrator was built with.
    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    /// Transport the settings enable (see [`select_transport`]).
    pub fn selected_transport(&self) -> Option<TransportKind> {
        select_transport(&self.settings)
    }

    /// Upload one file.
    ///
    /// Local cleanup only happens on success: when the backend reported an
    /// upload or a verified `already_exists` skip, and the effective
    /// transport's `cleanup_local_after_*` flag is on. Errors never delete the
    /// local file.
    pub async fn upload(&self, request: UploadRequest) -> Result<UploadOutcome, UploadError> {
        let transport = resolve_transport(&self.settings, request.transport)?;
        if !request.local_path.is_file() {
            return Err(UploadError::LocalFileMissing(request.local_path));
        }
        let channel_folder = channel_folder_for(&request.local_path)?;
        let mut backend = (self.factory)(transport)?;
        debug_assert_eq!(backend.transport(), transport);
        let backend_outcome = backend.upload(&channel_folder, &request.local_path).await?;

        let uploaded = backend_outcome.uploaded;
        let info = backend_outcome.info;
        let remote_verified = uploaded || info.starts_with("already_exists");
        let remote_path = match parse_remote_path(&info) {
            Some(path) => path,
            None if remote_verified => posix_join(
                &backend_outcome.remote_channel_dir,
                &file_name_of(&request.local_path),
            ),
            None => String::new(),
        };
        if !remote_verified {
            tracing::warn!(
                info = %info,
                channel_id = request.channel_id,
                message_id = request.message_id,
                "upload refused by the transport backend"
            );
        }

        let cleanup = match transport {
            TransportKind::Sftp => self.settings.cleanup_local_after_sftp,
            TransportKind::Ftps => self.settings.cleanup_local_after_ftps,
        };
        let mut deleted_local = false;
        if cleanup && remote_verified {
            match std::fs::remove_file(&request.local_path) {
                Ok(()) => deleted_local = true,
                Err(err) => tracing::warn!(
                    path = %request.local_path.display(),
                    %err,
                    "failed to remove local file after upload"
                ),
            }
        }

        Ok(UploadOutcome {
            channel_id: request.channel_id,
            message_id: request.message_id,
            transport,
            remote_path,
            uploaded,
            deleted_local,
            info,
        })
    }
}
