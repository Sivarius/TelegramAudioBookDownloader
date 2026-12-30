//! FTPS upload flow with manifest tracking and verification (plan task T5.6).
//!
//! Ports the upload/verify/retry semantics of
//! `legacy-python/src/core/ftps_client.py` (`upload_file_if_needed`,
//! `_upload_file_if_needed_async`, `verify_remote_file`) on top of the
//! [`crate::ftps::FtpTransport`] trait and the manifest store from
//! [`crate::manifest`].
//!
//! Behavior kept from the legacy client:
//!
//! * Skip the upload when the remote copy is already present and verified
//!   (manifest match confirmed by a size check, or direct size/hash verify).
//! * Resolve the remote file name through the listing/collision resolver so a
//!   differently-cased or re-encoded remote name is reused instead of creating
//!   a duplicate.
//! * Verify size, plus SHA-256 when hash verification is requested and enabled
//!   (`FTPS_VERIFY_HASH`), by streaming the remote file back (the legacy
//!   download-back compare). A first hash mismatch is retried once with a
//!   freshly computed local hash so the error can report both hash prefixes.
//! * Record verified uploads in the manifest (best effort, never fatal).
//! * Retry recoverable transport failures up to 3 times, reconnecting and
//!   re-preparing the channel directory between attempts.
//!
//! One deliberate hardening over the legacy direct `STOR`: the transfer goes
//! to `<remote>.part`, is verified, and only then renamed into place; the
//! `.part` file is removed when any step fails (mirrors the Rust SFTP port).

use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::ftps::{FtpTransport, FtpsError, FtpsOptions, FtpsProgressCallback};
use crate::ftps_encoding::ListingDecoder;
use crate::ftps_name_resolver::{
    RemoteEntry, RemoteNameHost, normalize_name, resolve_remote_name_from_listing,
};
use crate::hash::sha256_file;
use crate::manifest::{FtpsManifestStore, ManifestClient, ManifestError};

/// Manifest file name used in the remote channel directory
/// (legacy `FTPS_MANIFEST_FILE`).
pub const FTPS_MANIFEST_FILE: &str = ".teleparser_manifest.json";

/// Number of upload attempts on recoverable failures (legacy `attempts = 3`).
pub const FTPS_UPLOAD_ATTEMPTS: usize = 3;

type SharedTransport = Arc<Mutex<Box<dyn FtpTransport>>>;

fn lock_transport(transport: &SharedTransport) -> MutexGuard<'_, Box<dyn FtpTransport>> {
    transport
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Settings for the FTPS upload flow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FtpsUploadConfig {
    /// `USE_FTPS` — disabled clients return the legacy soft refusal.
    pub enabled: bool,
    /// `FTPS_REMOTE_DIR` — base remote directory (`/` when empty).
    pub remote_dir: String,
    /// `FTPS_VERIFY_HASH` — whether remote SHA-256 verification runs when the
    /// caller also requests `verify_hash`.
    pub verify_hash: bool,
    /// Manifest file name inside the remote channel directory.
    pub manifest_file_name: String,
    /// Attempts for recoverable upload failures (legacy 3).
    pub max_attempts: usize,
}

impl Default for FtpsUploadConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            remote_dir: "/".to_string(),
            verify_hash: false,
            manifest_file_name: FTPS_MANIFEST_FILE.to_string(),
            max_attempts: FTPS_UPLOAD_ATTEMPTS,
        }
    }
}

/// Manifest client adapter over the shared transport.
struct SharedManifestClient {
    transport: SharedTransport,
    connected: Arc<AtomicBool>,
}

impl ManifestClient for SharedManifestClient {
    fn retr_bytes(&mut self, remote_path: &str) -> Result<Vec<u8>, ManifestError> {
        lock_transport(&self.transport)
            .retr_bytes(remote_path)
            .map_err(|err| ManifestError::new(err.to_string()))
    }

    fn stor_bytes(&mut self, remote_path: &str, data: &[u8]) -> Result<(), ManifestError> {
        lock_transport(&self.transport)
            .upload_bytes(remote_path, data)
            .map_err(|err| ManifestError::new(err.to_string()))
    }

    fn delete(&mut self, remote_path: &str) -> Result<(), ManifestError> {
        lock_transport(&self.transport)
            .delete(remote_path)
            .map_err(|err| ManifestError::new(err.to_string()))
    }

    fn rename(&mut self, from: &str, to: &str) -> Result<(), ManifestError> {
        lock_transport(&self.transport)
            .rename(from, to)
            .map_err(|err| ManifestError::new(err.to_string()))
    }

    fn close(&mut self) {
        let _ = lock_transport(&self.transport).quit();
        self.connected.store(false, Ordering::SeqCst);
    }
}

/// Resolver host implementation used to reuse the name resolver verbatim.
struct UploadResolverHost<'a> {
    transport: &'a SharedTransport,
    decoder: &'a mut ListingDecoder,
    remote_channel_dir: &'a str,
    base_remote_dir: &'a str,
    remote_file_names: &'a mut BTreeSet<String>,
}

impl RemoteNameHost for UploadResolverHost<'_> {
    fn remote_channel_dir(&self) -> &str {
        self.remote_channel_dir
    }

    fn base_remote_dir(&self) -> &str {
        self.base_remote_dir
    }

    fn remote_file_names(&self) -> &BTreeSet<String> {
        self.remote_file_names
    }

    fn remote_file_names_mut(&mut self) -> &mut BTreeSet<String> {
        self.remote_file_names
    }

    fn list_names(&mut self, remote_dir: &str) -> Result<BTreeSet<String>, String> {
        let transport = Arc::clone(self.transport);
        let mut guard = lock_transport(&transport);
        let (rows, _source) =
            guard.list_dir_detailed_with_encoding(remote_dir, 10_000, self.decoder);
        Ok(rows
            .into_iter()
            .map(|row| row.name)
            .filter(|name| !name.trim().is_empty())
            .collect())
    }

    fn list_dir_entries(&mut self, remote_dir: &str) -> Result<Vec<(String, String)>, String> {
        let transport = Arc::clone(self.transport);
        let mut guard = lock_transport(&transport);
        let (rows, _source) = guard.list_dir_detailed_with_encoding(remote_dir, 500, self.decoder);
        Ok(rows
            .into_iter()
            .map(|row| (row.name, row.item_type))
            .collect())
    }

    fn list_dir_detailed_fallback(
        &mut self,
        remote_dir: &str,
        limit: usize,
    ) -> (Vec<RemoteEntry>, String) {
        let transport = Arc::clone(self.transport);
        let mut guard = lock_transport(&transport);
        let (rows, source) = guard.list_dir_detailed(remote_dir, limit);
        let entries = rows
            .into_iter()
            .map(|row| RemoteEntry {
                name: row.name,
                item_type: row.item_type,
            })
            .collect();
        (entries, source)
    }
}

/// FTPS upload client with manifest tracking, verification and retries.
pub struct FtpsUploader {
    config: FtpsUploadConfig,
    options: FtpsOptions,
    transport: SharedTransport,
    connected: Arc<AtomicBool>,
    manifest: FtpsManifestStore,
    decoder: ListingDecoder,
    base_remote_dir: String,
    remote_channel_dir: String,
    remote_file_names: BTreeSet<String>,
}

impl FtpsUploader {
    /// Build an uploader around a transport (real or in-memory fake).
    pub fn new(
        config: FtpsUploadConfig,
        options: FtpsOptions,
        transport: Box<dyn FtpTransport>,
    ) -> Self {
        let transport: SharedTransport = Arc::new(Mutex::new(transport));
        let connected = Arc::new(AtomicBool::new(false));
        let manifest_file_name = if config.manifest_file_name.trim().is_empty() {
            FTPS_MANIFEST_FILE.to_string()
        } else {
            config.manifest_file_name.clone()
        };
        let verify_hash_enabled = config.verify_hash;
        let client = SharedManifestClient {
            transport: Arc::clone(&transport),
            connected: Arc::clone(&connected),
        };
        let manifest = FtpsManifestStore::new(
            Box::new(client),
            manifest_file_name,
            normalize_name,
            |path: &str| sha256_file(path, |_, _| {}).unwrap_or_default(),
            move || verify_hash_enabled,
        );
        let decoder = ListingDecoder::new(&options.encoding);
        Self {
            config,
            options,
            transport,
            connected,
            manifest,
            decoder,
            base_remote_dir: String::new(),
            remote_channel_dir: String::new(),
            remote_file_names: BTreeSet::new(),
        }
    }

    /// Whether FTPS uploads are enabled (`USE_FTPS`).
    pub fn enabled(&self) -> bool {
        self.config.enabled
    }

    /// Whether the client is connected.
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    /// Prepared remote channel directory (empty until
    /// [`FtpsUploader::prepare_channel_dir`] runs).
    pub fn remote_channel_dir(&self) -> &str {
        &self.remote_channel_dir
    }

    /// Cached remote file names for the channel directory.
    pub fn remote_file_names(&self) -> &BTreeSet<String> {
        &self.remote_file_names
    }

    /// Access the upload manifest store.
    pub fn manifest(&self) -> &FtpsManifestStore {
        &self.manifest
    }

    /// Access the upload manifest store mutably.
    pub fn manifest_mut(&mut self) -> &mut FtpsManifestStore {
        &mut self.manifest
    }

    /// Connect and log in (legacy `FTPSSync.connect` + `_connect_async`).
    /// A disabled client is a no-op.
    pub fn connect(&mut self) -> Result<(), FtpsError> {
        if !self.config.enabled {
            return Ok(());
        }
        let transport = Arc::clone(&self.transport);
        let result = lock_transport(&transport).connect_and_login(&self.options);
        match result {
            Ok(()) => {
                self.connected.store(true, Ordering::SeqCst);
                Ok(())
            }
            Err(err) => {
                self.connected.store(false, Ordering::SeqCst);
                Err(err)
            }
        }
    }

    /// Close the session (best effort).
    pub fn close(&mut self) {
        let transport = Arc::clone(&self.transport);
        let _ = lock_transport(&transport).quit();
        self.connected.store(false, Ordering::SeqCst);
    }

    /// Legacy `prepare_channel_dir`: ensure the base and channel directories
    /// exist, reset/load the manifest, and cache the channel listing names.
    pub fn prepare_channel_dir(&mut self, channel_folder: &str) -> Result<(), FtpsError> {
        if !self.config.enabled {
            return Ok(());
        }
        if !self.is_connected() {
            return Err(FtpsError::NotConnected);
        }

        let base_request = self.config.remote_dir.trim();
        let base_request = if base_request.is_empty() {
            "/"
        } else {
            base_request
        };
        let transport = Arc::clone(&self.transport);
        let base_remote = lock_transport(&transport).ensure_remote_dir(base_request)?;
        self.base_remote_dir = base_remote.clone();

        let channel_remote = if base_remote != "/" {
            posix_join(base_remote.trim_end_matches('/'), channel_folder)
        } else {
            format!("/{channel_folder}")
        };
        let channel_remote = lock_transport(&transport).ensure_remote_dir(&channel_remote)?;
        self.remote_channel_dir = channel_remote.clone();
        self.manifest.reset(&channel_remote);
        self.manifest.load();

        let names = {
            let mut guard = lock_transport(&transport);
            let (rows, _source) =
                guard.list_dir_detailed_with_encoding(&channel_remote, 10_000, &mut self.decoder);
            let mut names: BTreeSet<String> = rows
                .into_iter()
                .map(|row| row.name.trim().to_string())
                .filter(|name| !name.is_empty())
                .collect();
            if names.is_empty()
                && let Ok(list) = guard.nlst(&channel_remote)
            {
                for raw in list {
                    let name = raw.trim().to_string();
                    if !name.is_empty() {
                        names.insert(name);
                    }
                }
            }
            names
        };
        self.remote_file_names = names;
        Ok(())
    }

    /// Legacy `verify_remote_file`: compare remote size and (when requested
    /// and enabled) remote SHA-256 against the local file. Returns
    /// `(size_match, hash_match)`.
    pub fn verify_remote_file(
        &mut self,
        local_file_path: &Path,
        remote_file_path: &str,
        verify_hash: bool,
        local_hash: &str,
    ) -> Result<(bool, bool), FtpsError> {
        if !self.config.enabled {
            return Ok((true, true));
        }
        if !self.is_connected() {
            return Err(FtpsError::NotConnected);
        }
        let local_size = std::fs::metadata(local_file_path)
            .map_err(FtpsError::Io)?
            .len();
        let remote_size = {
            let transport = Arc::clone(&self.transport);
            lock_transport(&transport)
                .size(remote_file_path)?
                .unwrap_or(0)
        };
        let mut size_match = remote_size == local_size;
        let mut hash_match = true;
        if verify_hash && self.config.verify_hash {
            let local_hash_value = if local_hash.trim().is_empty() {
                local_sha256(local_file_path)?
            } else {
                local_hash.trim().to_string()
            };
            let (remote_hash, streamed_size) = {
                let transport = Arc::clone(&self.transport);
                lock_transport(&transport).sha256_remote(remote_file_path)?
            };
            hash_match = local_hash_value == remote_hash;
            // Some FTPS servers report an incomplete/incorrect size in
            // STAT/LIST; when hashing streamed the content, trust that size.
            if remote_size == 0 {
                size_match = streamed_size == local_size;
            } else if hash_match && streamed_size == local_size {
                size_match = true;
            }
        }
        Ok((size_match, hash_match))
    }

    /// Legacy `_verify_remote_with_diagnostics`: verify, and on a hash-only
    /// failure retry once with a freshly computed local hash, collecting the
    /// hash prefixes used in the failure message.
    fn verify_with_diagnostics(
        &mut self,
        local_file_path: &Path,
        remote_path: &str,
        verify_hash: bool,
        local_hash: &str,
    ) -> Result<(bool, bool, String, String), FtpsError> {
        let (mut size_match, mut hash_match) =
            self.verify_remote_file(local_file_path, remote_path, verify_hash, local_hash)?;
        let mut local_hash_dbg = local_hash.trim().to_string();
        let mut remote_hash_dbg = String::new();
        if verify_hash && size_match && !hash_match {
            let forced_local_hash = local_sha256(local_file_path)?;
            let (retry_size, retry_hash) =
                self.verify_remote_file(local_file_path, remote_path, true, &forced_local_hash)?;
            size_match = retry_size;
            hash_match = retry_hash;
            local_hash_dbg = forced_local_hash;
            let transport = Arc::clone(&self.transport);
            remote_hash_dbg = lock_transport(&transport)
                .sha256_remote(remote_path)
                .map(|(hash, _)| hash)
                .unwrap_or_default();
        }
        Ok((size_match, hash_match, local_hash_dbg, remote_hash_dbg))
    }

    /// Legacy `upload_file_if_needed`: upload the local file into the prepared
    /// channel directory unless an identical verified copy already exists.
    ///
    /// Soft refusals (disabled, not connected, no channel directory, empty
    /// file name, already verified) return `Ok((false, message))` mirroring
    /// the legacy `(uploaded, message)` tuple. Verification failures return
    /// [`FtpsError::VerifyFailed`] after removing the temporary file.
    pub fn upload_file_if_needed(
        &mut self,
        local_file_path: &Path,
        progress: Option<&FtpsProgressCallback>,
        verify_hash: bool,
        force_upload: bool,
    ) -> Result<(bool, String), FtpsError> {
        if !self.config.enabled {
            tracing::warn!("FTPS upload refused: disabled in configuration");
            return Ok((false, "FTPS выключен.".to_string()));
        }
        if !self.is_connected() {
            tracing::warn!("FTPS upload refused: transport is not connected");
            return Ok((false, "FTPS не подключен.".to_string()));
        }
        if self.remote_channel_dir.is_empty() {
            tracing::warn!("FTPS upload refused: remote channel directory is not prepared");
            return Ok((false, "Не подготовлен удаленный каталог.".to_string()));
        }
        let file_name = match local_file_path
            .file_name()
            .map(|name| name.to_string_lossy().to_string())
        {
            Some(name) if !name.is_empty() => name,
            _ => {
                tracing::warn!(
                    path = %local_file_path.display(),
                    "FTPS upload refused: empty file name"
                );
                return Ok((false, "Пустое имя файла.".to_string()));
            }
        };

        let attempts = self.config.max_attempts.max(1);
        let mut last_err: Option<FtpsError> = None;
        for attempt in 1..=attempts {
            match self.upload_once(
                local_file_path,
                &file_name,
                progress,
                verify_hash,
                force_upload,
            ) {
                Ok(result) => return Ok(result),
                Err(err) => {
                    if attempt >= attempts || !is_recoverable_error(&err) {
                        return Err(err);
                    }
                    last_err = Some(err);
                    if let Err(reconnect_err) = self.reconnect_current_channel_dir() {
                        last_err = Some(reconnect_err);
                        if attempt >= attempts {
                            return Err(last_err.unwrap());
                        }
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            FtpsError::Protocol("FTPS upload failed for unknown reason.".to_string())
        }))
    }

    fn upload_once(
        &mut self,
        local_file_path: &Path,
        file_name: &str,
        progress: Option<&FtpsProgressCallback>,
        verify_hash: bool,
        force_upload: bool,
    ) -> Result<(bool, String), FtpsError> {
        let local_path_str = local_file_path.to_string_lossy().to_string();
        let local_size = std::fs::metadata(local_file_path)
            .map_err(FtpsError::Io)?
            .len();

        let resolved = self.resolve_remote_name(file_name);
        let remote_name = if resolved.is_empty() {
            file_name.to_string()
        } else {
            resolved
        };
        let remote_path = posix_join(&self.remote_channel_dir, &remote_name);

        let mut remote_exists = self.remote_file_names.contains(&remote_name);
        if !remote_exists {
            // Avoid an MLST/exists pre-check: use SIZE (legacy ftplib status
            // check, size only). Existence failures are treated as missing.
            let transport = Arc::clone(&self.transport);
            if let Ok(Some(_size)) = lock_transport(&transport).size(&remote_path) {
                remote_exists = true;
                self.remote_file_names.insert(file_name.to_string());
            }
        }

        let mut reuploaded = false;
        if remote_exists && !force_upload {
            if let Ok((true, manifest_remote_path)) =
                self.manifest.match_file(&local_path_str, verify_hash, "")
            {
                let manifest_path = if manifest_remote_path.trim().is_empty() {
                    remote_path.clone()
                } else {
                    manifest_remote_path.trim().to_string()
                };
                let transport = Arc::clone(&self.transport);
                let size_ok = matches!(
                    lock_transport(&transport).size(&manifest_path),
                    Ok(Some(size)) if size == local_size
                );
                if size_ok {
                    self.remote_file_names.insert(file_name.to_string());
                    return Ok((
                        false,
                        format!(
                            "already_exists; remote={manifest_path}; size_match=True; \
                             hash_match=True; verified=True; matched_by=manifest"
                        ),
                    ));
                }
            }

            let (size_match, hash_match) =
                self.verify_remote_file(local_file_path, &remote_path, verify_hash, "")?;
            if size_match && hash_match {
                self.remote_file_names.insert(file_name.to_string());
                return Ok((
                    false,
                    format!(
                        "already_exists; remote={remote_path}; size_match={}; \
                         hash_match={}; verified=True",
                        py_bool(size_match),
                        py_bool(hash_match)
                    ),
                ));
            }
            reuploaded = true;
        }

        let uploaded;
        let (size_match, hash_match) = if force_upload || !remote_exists || reuploaded {
            let part_path = format!("{remote_path}.part");
            let transport = Arc::clone(&self.transport);
            {
                let mut guard = lock_transport(&transport);
                let _ = guard.set_binary();
            }
            let upload_result =
                lock_transport(&transport).upload_file(local_file_path, &part_path, progress);
            if let Err(err) = upload_result {
                let _ = lock_transport(&transport).delete(&part_path);
                return Err(err);
            }
            if let Some(callback) = progress {
                callback(local_size, local_size);
            }

            let verification =
                self.verify_with_diagnostics(local_file_path, &part_path, verify_hash, "");
            let (size_match, hash_match, local_hash_dbg, remote_hash_dbg) = match verification {
                Ok(values) => values,
                Err(err) => {
                    let _ = lock_transport(&transport).delete(&part_path);
                    return Err(err);
                }
            };
            if !(size_match && hash_match) {
                let _ = lock_transport(&transport).delete(&part_path);
                return Err(FtpsError::VerifyFailed(format!(
                    "FTPS verify failed: remote={remote_path} size_match={} hash_match={} \
                     local_hash={} remote_hash={}",
                    py_bool(size_match),
                    py_bool(hash_match),
                    prefix_12(&local_hash_dbg),
                    prefix_12(&remote_hash_dbg)
                )));
            }

            let rename_result = lock_transport(&transport).rename(&part_path, &remote_path);
            if let Err(first_err) = rename_result {
                // Some servers refuse RNTO over an existing file; remove the
                // stale destination once and retry the rename.
                let retry = {
                    let mut guard = lock_transport(&transport);
                    match guard.delete(&remote_path) {
                        Ok(()) => guard.rename(&part_path, &remote_path),
                        Err(_) => Err(first_err),
                    }
                };
                if let Err(err) = retry {
                    let _ = lock_transport(&transport).delete(&part_path);
                    return Err(err);
                }
            }
            uploaded = true;
            (size_match, hash_match)
        } else {
            let pair = self.verify_remote_file(local_file_path, &remote_path, verify_hash, "")?;
            uploaded = false;
            pair
        };

        let verified = size_match && hash_match;
        if !verified {
            return Err(FtpsError::VerifyFailed(format!(
                "FTPS verify failed: remote={remote_path} size_match={} hash_match={} \
                 local_hash= remote_hash=",
                py_bool(size_match),
                py_bool(hash_match)
            )));
        }

        if uploaded {
            self.remote_file_names.insert(file_name.to_string());
        }
        let reason = if reuploaded {
            "reuploaded"
        } else if uploaded {
            "uploaded"
        } else {
            "already_exists"
        };
        let local_hash_final = if self.config.verify_hash && verify_hash {
            local_sha256(local_file_path)?
        } else {
            String::new()
        };
        self.manifest
            .record_verified(&local_path_str, &remote_path, &local_hash_final);
        Ok((
            uploaded,
            format!(
                "{reason}; remote={remote_path}; size_match={}; hash_match={}; verified=True",
                py_bool(size_match),
                py_bool(hash_match)
            ),
        ))
    }

    fn resolve_remote_name(&mut self, file_name: &str) -> String {
        let mut host = UploadResolverHost {
            transport: &self.transport,
            decoder: &mut self.decoder,
            remote_channel_dir: &self.remote_channel_dir,
            base_remote_dir: &self.base_remote_dir,
            remote_file_names: &mut self.remote_file_names,
        };
        resolve_remote_name_from_listing(&mut host, file_name)
    }

    fn reconnect_current_channel_dir(&mut self) -> Result<(), FtpsError> {
        let channel_folder = self
            .remote_channel_dir
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .unwrap_or("")
            .to_string();
        self.close();
        self.connect()?;
        if !channel_folder.is_empty() {
            self.prepare_channel_dir(&channel_folder)?;
        }
        Ok(())
    }
}

/// Legacy `_is_recoverable_error`: transient network/TLS failures eligible
/// for the reconnect-and-retry loop. Verification failures and config errors
/// are never retried.
pub fn is_recoverable_error(err: &FtpsError) -> bool {
    match err {
        FtpsError::InvalidConfig(_) | FtpsError::VerifyFailed(_) => false,
        FtpsError::NotConnected => true,
        FtpsError::Io(io) => {
            if matches!(
                io.kind(),
                ErrorKind::TimedOut
                    | ErrorKind::BrokenPipe
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::UnexpectedEof
                    | ErrorKind::NotConnected
            ) {
                return true;
            }
            if matches!(
                io.raw_os_error(),
                Some(32) | Some(54) | Some(104) | Some(110)
            ) {
                return true;
            }
            message_is_recoverable(&io.to_string())
        }
        FtpsError::Tls(message) | FtpsError::Protocol(message) => message_is_recoverable(message),
    }
}

fn message_is_recoverable(message: &str) -> bool {
    let text = message.to_lowercase();
    text.contains("timed out")
        || text.contains("broken pipe")
        || text.contains("eof occurred")
        || text.contains("ftps не подключен")
        || text.contains("not connected")
        || text.contains("connection reset")
}

/// Python `posixpath.join` for the two-segment combinations used here.
pub fn posix_join(base: &str, name: &str) -> String {
    if base.is_empty() || base == "." {
        return name.to_string();
    }
    if name.is_empty() {
        return base.to_string();
    }
    if name.starts_with('/') {
        return name.to_string();
    }
    if base == "/" {
        return format!("/{}", name.trim_start_matches('/'));
    }
    format!(
        "{}/{}",
        base.trim_end_matches('/'),
        name.trim_start_matches('/')
    )
}

fn py_bool(value: bool) -> &'static str {
    if value { "True" } else { "False" }
}

fn prefix_12(value: &str) -> String {
    value.chars().take(12).collect()
}

fn local_sha256(path: &Path) -> Result<String, FtpsError> {
    sha256_file(path, |_, _| {}).map_err(FtpsError::Io)
}
