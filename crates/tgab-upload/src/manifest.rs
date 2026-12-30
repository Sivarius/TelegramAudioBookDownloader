//! FTPS upload manifest store.
//!
//! Ports `legacy-python/src/core/ftps_manifest.py`. The on-the-wire format is
//! unchanged from the Python implementation:
//!
//! ```json
//! {"version":1,"files":{"<name>":{"size":0,"sha256":"","remote_path":"","updated_at":""}}}
//! ```
//!
//! A manifest written by Python loads here without migration. The store owns a
//! [`ManifestClient`] transport (implemented by the FTPS connection layer in
//! `ftps.rs` and by in-memory fakes in tests), normalizes file names through an
//! injected closure, and computes local hashes lazily only when hash
//! verification is enabled.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Error raised by manifest I/O or local filesystem access.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestError {
    message: String,
}

impl ManifestError {
    /// Build an error with a human-readable message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// The error message.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ManifestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ManifestError {}

impl From<String> for ManifestError {
    fn from(message: String) -> Self {
        Self::new(message)
    }
}

impl From<&str> for ManifestError {
    fn from(message: &str) -> Self {
        Self::new(message)
    }
}

/// Minimal remote-store operations the manifest needs.
///
/// Mirrors the `ftplib` calls the Python store performs (`RETR`, `STOR`,
/// `DELETE`, `RNFR`/`RNTO`, `close`). Not every failure should tear down the
/// control connection; callers indicate that through [`ManifestClient::close`].
pub trait ManifestClient {
    /// Download the whole remote file.
    fn retr_bytes(&mut self, remote_path: &str) -> Result<Vec<u8>, ManifestError>;
    /// Upload `data` to `remote_path`, replacing it.
    fn stor_bytes(&mut self, remote_path: &str, data: &[u8]) -> Result<(), ManifestError>;
    /// Delete a remote file.
    fn delete(&mut self, remote_path: &str) -> Result<(), ManifestError>;
    /// Rename a remote file.
    fn rename(&mut self, from: &str, to: &str) -> Result<(), ManifestError>;
    /// Signal that the control connection is unusable and should be reopened.
    fn close(&mut self) {}
}

/// One manifest record keyed by normalized local file name.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestEntry {
    /// Local file size in bytes at upload time.
    pub size: u64,
    /// Lowercase SHA-256 hex of the local file, or empty when not verified.
    pub sha256: String,
    /// Remote path the file was uploaded to.
    pub remote_path: String,
    /// Unix epoch seconds as a string.
    pub updated_at: String,
}

#[derive(Serialize)]
struct ManifestFile<'a> {
    version: u32,
    files: &'a BTreeMap<String, ManifestEntry>,
}

/// In-memory FTP manifest state with lazy load and explicit flush.
pub struct FtpsManifestStore {
    client: Box<dyn ManifestClient>,
    normalize_name: Box<dyn Fn(&str) -> String>,
    sha256_local: Box<dyn Fn(&str) -> String>,
    verify_hash_enabled: Box<dyn Fn() -> bool>,
    manifest_file_name: String,

    /// Loaded entries keyed by normalized local file name.
    pub entries: BTreeMap<String, ManifestEntry>,
    /// Whether `load` has run since the last `reset`.
    pub loaded: bool,
    /// Whether `entries` has changes not yet flushed remotely.
    pub dirty: bool,
    /// Remote channel directory the manifest belongs to.
    pub remote_channel_dir: String,
}

impl FtpsManifestStore {
    /// Create a store. The manifest file name is usually
    /// `.teleparser_manifest.json` (`FTPS_MANIFEST_FILE` in the legacy client).
    pub fn new<N, S, V>(
        client: Box<dyn ManifestClient>,
        manifest_file_name: impl Into<String>,
        normalize_name: N,
        sha256_local: S,
        verify_hash_enabled: V,
    ) -> Self
    where
        N: Fn(&str) -> String + 'static,
        S: Fn(&str) -> String + 'static,
        V: Fn() -> bool + 'static,
    {
        Self {
            client,
            normalize_name: Box::new(normalize_name),
            sha256_local: Box::new(sha256_local),
            verify_hash_enabled: Box::new(verify_hash_enabled),
            manifest_file_name: manifest_file_name.into(),
            entries: BTreeMap::new(),
            loaded: false,
            dirty: false,
            remote_channel_dir: String::new(),
        }
    }

    /// Point the store at another remote channel directory and drop state.
    pub fn reset(&mut self, remote_channel_dir: &str) {
        self.remote_channel_dir = remote_channel_dir.to_string();
        self.entries.clear();
        self.loaded = false;
        self.dirty = false;
    }

    /// Full remote path of the manifest file, or empty without a channel dir.
    pub fn manifest_remote_path(&self) -> String {
        if self.remote_channel_dir.is_empty() {
            return String::new();
        }
        if self.manifest_file_name.starts_with('/') {
            return self.manifest_file_name.clone();
        }
        let dir = self.remote_channel_dir.trim_end_matches('/');
        if dir.is_empty() {
            // The directory was "/" (or only slashes).
            format!("/{}", self.manifest_file_name)
        } else {
            format!("{dir}/{}", self.manifest_file_name)
        }
    }

    /// Load the manifest once. Missing manifests (`550` / `not found`) are
    /// treated as empty; any other failure closes the client and also leaves
    /// the store empty rather than aborting the upload.
    pub fn load(&mut self) {
        if self.loaded {
            return;
        }
        self.entries.clear();
        self.dirty = false;
        let manifest_path = self.manifest_remote_path();
        if manifest_path.is_empty() {
            self.loaded = true;
            return;
        }
        if let Err(err) = self.load_from_remote(&manifest_path) {
            let text = err.message().to_ascii_lowercase();
            if !text.contains("550") && !text.contains("not found") {
                tracing::warn!(
                    manifest = %manifest_path,
                    error = %err.message(),
                    "FTPS manifest load failed; closing the connection"
                );
                self.client.close();
            } else {
                tracing::debug!(
                    manifest = %manifest_path,
                    error = %err.message(),
                    "FTPS manifest not present; starting empty"
                );
            }
        }
        self.loaded = true;
    }

    fn load_from_remote(&mut self, manifest_path: &str) -> Result<(), ManifestError> {
        let bytes = self.client.retr_bytes(manifest_path)?;
        let payload = String::from_utf8_lossy(&bytes).trim().to_string();
        if payload.is_empty() {
            return Ok(());
        }
        let raw: Value =
            serde_json::from_str(&payload).map_err(|err| ManifestError::new(err.to_string()))?;
        let Some(root) = raw.as_object() else {
            return Ok(());
        };
        // Legacy manifests wrap entries in `files`; some old snapshots are a
        // bare map of file name -> entry.
        let files = match root.get("files") {
            Some(value) => value.as_object(),
            None => Some(root),
        };
        let Some(files) = files else {
            return Ok(());
        };
        for (name, item) in files {
            let Some(item) = item.as_object() else {
                continue;
            };
            let key = (self.normalize_name)(name);
            let size = parse_size(item.get("size"))?;
            let sha256 = value_str(item.get("sha256")).trim().to_lowercase();
            let remote_path = value_str(item.get("remote_path")).trim().to_string();
            let updated_at = value_str(item.get("updated_at")).trim().to_string();
            self.entries.insert(
                key,
                ManifestEntry {
                    size,
                    sha256,
                    remote_path,
                    updated_at,
                },
            );
        }
        Ok(())
    }

    /// Write the manifest back via temp file + rename. No-op when clean or
    /// without a remote directory. A transport failure on the temp upload
    /// closes the client and returns the error.
    pub fn flush(&mut self) -> Result<(), ManifestError> {
        if !self.loaded {
            self.load();
        }
        if !self.dirty {
            return Ok(());
        }
        let manifest_path = self.manifest_remote_path();
        if manifest_path.is_empty() {
            return Ok(());
        }
        let temp_path = format!("{manifest_path}.tmp");
        let payload = serde_json::to_vec(&ManifestFile {
            version: 1,
            files: &self.entries,
        })
        .map_err(|err| ManifestError::new(err.to_string()))?;
        if let Err(err) = self.client.stor_bytes(&temp_path, &payload) {
            self.client.close();
            return Err(err);
        }
        let _ = self.client.delete(&manifest_path);
        if self.client.rename(&temp_path, &manifest_path).is_err() {
            if let Err(err) = self.client.stor_bytes(&manifest_path, &payload) {
                self.client.close();
                return Err(err);
            }
            let _ = self.client.delete(&temp_path);
        }
        self.dirty = false;
        Ok(())
    }

    /// Check whether the local file matches an existing manifest entry.
    ///
    /// Returns `(true, remote_path)` on a size match (plus hash match when
    /// `verify_hash` is requested and verification is enabled in config), or
    /// `(false, reason)` where `reason` is `manifest_size_mismatch`,
    /// `manifest_hash_mismatch`, or empty when no entry exists.
    pub fn match_file(
        &mut self,
        local_file_path: &str,
        verify_hash: bool,
        local_hash: &str,
    ) -> Result<(bool, String), ManifestError> {
        if !self.loaded {
            self.load();
        }
        let file_name = (self.normalize_name)(&basename(local_file_path));
        let Some(entry) = self.entries.get(&file_name).cloned() else {
            return Ok((false, String::new()));
        };
        let local_size = std::fs::metadata(local_file_path)
            .map_err(|err| ManifestError::new(format!("{local_file_path}: {err}")))?
            .len();
        if entry.size != local_size {
            return Ok((false, "manifest_size_mismatch".to_string()));
        }
        if verify_hash && (self.verify_hash_enabled)() {
            let provided = local_hash.trim().to_lowercase();
            let local_hash_value = if provided.is_empty() {
                (self.sha256_local)(local_file_path).trim().to_lowercase()
            } else {
                provided
            };
            let remote_hash_value = entry.sha256.trim().to_lowercase();
            let hash_match = !remote_hash_value.is_empty() && remote_hash_value == local_hash_value;
            if !hash_match {
                return Ok((false, "manifest_hash_mismatch".to_string()));
            }
        }
        Ok((true, entry.remote_path.trim().to_string()))
    }

    /// Insert or replace the entry for a local file and mark the store dirty.
    pub fn upsert(
        &mut self,
        local_file_path: &str,
        remote_path: &str,
        local_hash: &str,
    ) -> Result<(), ManifestError> {
        if !self.loaded {
            self.load();
        }
        let file_name = (self.normalize_name)(&basename(local_file_path));
        if file_name.is_empty() {
            return Ok(());
        }
        let mut hash_value = local_hash.trim().to_lowercase();
        if (self.verify_hash_enabled)() && hash_value.is_empty() {
            hash_value = (self.sha256_local)(local_file_path);
        }
        let size = std::fs::metadata(local_file_path)
            .map_err(|err| ManifestError::new(format!("{local_file_path}: {err}")))?
            .len();
        let updated_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .unwrap_or(0)
            .to_string();
        self.entries.insert(
            file_name,
            ManifestEntry {
                size,
                sha256: hash_value,
                remote_path: remote_path.trim().to_string(),
                updated_at,
            },
        );
        self.dirty = true;
        Ok(())
    }

    /// Best-effort upsert + flush. The manifest is an optimization layer, so
    /// errors must never break the main upload flow.
    pub fn record_verified(&mut self, local_file_path: &str, remote_path: &str, local_hash: &str) {
        let _ = self
            .upsert(local_file_path, remote_path, local_hash)
            .and_then(|()| self.flush());
    }
}

/// `basename` that splits on both `/` and `\` regardless of host platform,
/// matching Python's `os.path.basename` on Windows-authored paths.
fn basename(path: &str) -> String {
    let trimmed = path.trim_end_matches(['/', '\\']);
    trimmed.rsplit(['/', '\\']).next().unwrap_or("").to_string()
}

fn value_str(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Null) | None => String::new(),
        Some(Value::Number(number)) => number.to_string(),
        Some(Value::Bool(flag)) => flag.to_string(),
        Some(other) => other.to_string(),
    }
}

fn parse_size(value: Option<&Value>) -> Result<u64, ManifestError> {
    match value {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Number(number)) => {
            if let Some(unsigned) = number.as_u64() {
                Ok(unsigned)
            } else if let Some(signed) = number.as_i64() {
                u64::try_from(signed).map_err(|_| ManifestError::new("negative manifest size"))
            } else if let Some(float) = number.as_f64() {
                if float < 0.0 || !float.is_finite() {
                    Err(ManifestError::new("invalid manifest size"))
                } else {
                    Ok(float as u64)
                }
            } else {
                Err(ManifestError::new("invalid manifest size"))
            }
        }
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return Ok(0);
            }
            trimmed
                .parse::<u64>()
                .map_err(|_| ManifestError::new(format!("invalid manifest size: {trimmed}")))
        }
        Some(Value::Bool(flag)) => Ok(u64::from(*flag)),
        Some(other) => Err(ManifestError::new(format!(
            "invalid manifest size: {other}"
        ))),
    }
}
