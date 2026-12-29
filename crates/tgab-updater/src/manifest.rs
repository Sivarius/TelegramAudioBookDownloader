//! Builds the `latest.json` update feed published with every release
//! (plan task T10.7).
//!
//! The feed lists each release artifact under the key the updater looks up for
//! the current platform (`windows-x64-setup`, `linux-x64`), with the public
//! download URL and the SHA-256 of the file on disk.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};

use crate::{Asset, LatestRelease, parse_version};

/// A release artifact to list in the feed: the feed key (as looked up by the
/// updater, e.g. `windows-x64-setup`) and the file to hash on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestAsset {
    pub key: String,
    pub path: PathBuf,
}

impl ManifestAsset {
    /// Creates an asset entry for `key`, hashed from the file at `path`.
    pub fn new(key: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            key: key.into(),
            path: path.into(),
        }
    }
}

/// SHA-256 of the file at `path` as lowercase hex, streamed in chunks.
pub fn sha256_file(path: &Path) -> Result<String> {
    let mut file = File::open(path).with_context(|| format!("open artifact {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .with_context(|| format!("read artifact {}", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

/// Builds the release feed for `version`: every asset is published at
/// `<download_base_url>/<file name>` with the SHA-256 of its file on disk.
///
/// `version` may carry the leading `v` of the git tag; it is stored without it.
/// Missing files and duplicate asset keys fail the build so a broken release
/// never produces a feed.
pub fn build_manifest(
    version: &str,
    notes_url: &str,
    download_base_url: &str,
    assets: &[ManifestAsset],
) -> Result<LatestRelease> {
    let version = parse_version(version)?;
    let base = download_base_url.trim_end_matches('/');
    if base.is_empty() {
        bail!("download base URL must not be empty");
    }

    let mut entries = BTreeMap::new();
    for asset in assets {
        let key = asset.key.trim();
        if key.is_empty() {
            bail!("asset key must not be empty");
        }
        let file_name = asset
            .path
            .file_name()
            .and_then(|name| name.to_str())
            .with_context(|| format!("artifact path {} has no file name", asset.path.display()))?;
        let sha256 = sha256_file(&asset.path)?;
        let entry = Asset {
            url: format!("{base}/{file_name}"),
            sha256,
        };
        if entries.insert(key.to_string(), entry).is_some() {
            bail!("duplicate asset key in release feed: {key}");
        }
    }

    Ok(LatestRelease {
        version,
        notes: notes_url.to_string(),
        assets: entries,
    })
}
