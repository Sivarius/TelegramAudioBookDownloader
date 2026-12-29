pub mod install;
pub mod manifest;

pub use install::*;
pub use manifest::*;

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use reqwest::{Client, StatusCode};
use semver::Version;
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tracing::debug;

/// Default location of the release feed published alongside every GitHub Release.
pub const DEFAULT_FEED_URL: &str =
    "https://github.com/Sivarius/TelegramAudioBookDownloader/releases/latest/download/latest.json";

const USER_AGENT: &str = concat!("tgab-updater/", env!("CARGO_PKG_VERSION"));
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const FEED_TIMEOUT: Duration = Duration::from_secs(30);

/// A single downloadable release artifact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Asset {
    pub url: String,
    pub sha256: String,
}

/// Parsed `latest.json` published by the release workflow.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatestRelease {
    #[serde(deserialize_with = "deserialize_version")]
    pub version: Version,
    /// Release notes/documentation URL. Published as `notesUrl` (the shape
    /// `gen-latest-json` writes); plain `notes` is still accepted on read.
    #[serde(
        default,
        rename = "notesUrl",
        alias = "notes",
        deserialize_with = "deserialize_nullable_string"
    )]
    pub notes: String,
    #[serde(default)]
    pub assets: BTreeMap<String, Asset>,
}

/// An available upgrade from the running version to a newer release.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Upgrade {
    pub current: Version,
    pub latest: Version,
    pub notes: String,
    pub assets: BTreeMap<String, Asset>,
}

impl Upgrade {
    /// Look up a release asset by its key in the feed (e.g. `windows-x64-setup`).
    pub fn asset(&self, name: &str) -> Option<&Asset> {
        self.assets.get(name)
    }
}

fn deserialize_version<'de, D>(deserializer: D) -> Result<Version, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    parse_version(&raw).map_err(serde::de::Error::custom)
}

fn deserialize_nullable_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}

/// Parse a semantic version, tolerating a leading `v`/`V` tag prefix.
pub fn parse_version(raw: &str) -> Result<Version> {
    let trimmed = raw.trim();
    let stripped = trimmed
        .strip_prefix('v')
        .or_else(|| trimmed.strip_prefix('V'))
        .unwrap_or(trimmed);
    Version::parse(stripped).with_context(|| format!("invalid semantic version: {raw:?}"))
}

fn feed_client() -> Result<Client> {
    Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(FEED_TIMEOUT)
        .build()
        .context("build updater HTTP client")
}

fn download_client() -> Result<Client> {
    Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(CONNECT_TIMEOUT)
        .build()
        .context("build updater download client")
}

/// Fetch `feed_url` and return an [`Upgrade`] when the feed advertises a version newer than
/// `current_version`. A missing feed (HTTP 404) is treated as "no update available".
pub async fn check(
    current_version: impl AsRef<str>,
    feed_url: impl AsRef<str>,
) -> Result<Option<Upgrade>> {
    let current = parse_version(current_version.as_ref())?;
    let client = feed_client()?;
    check_with_client(&client, &current, feed_url.as_ref()).await
}

/// Same as [`check`], using a caller-provided HTTP client.
pub async fn check_with_client(
    client: &Client,
    current: &Version,
    feed_url: &str,
) -> Result<Option<Upgrade>> {
    let response = client
        .get(feed_url)
        .send()
        .await
        .with_context(|| format!("fetch update feed {feed_url}"))?;

    match response.status() {
        StatusCode::NOT_FOUND => {
            debug!(feed = feed_url, "update feed not published yet");
            return Ok(None);
        }
        status if !status.is_success() => {
            bail!("update feed {feed_url} returned HTTP {status}");
        }
        _ => {}
    }

    let body = response
        .bytes()
        .await
        .with_context(|| format!("read update feed {feed_url}"))?;
    let release: LatestRelease =
        serde_json::from_slice(&body).with_context(|| format!("parse update feed {feed_url}"))?;

    let LatestRelease {
        version,
        notes,
        assets,
    } = release;

    if version > *current {
        Ok(Some(Upgrade {
            current: current.clone(),
            latest: version,
            notes,
            assets,
        }))
    } else {
        Ok(None)
    }
}

/// Download `asset.url` into a temporary file next to `dest`, verify its SHA-256 and only then
/// move it into place. A checksum mismatch deletes the temp file and returns an error.
pub async fn download_and_verify(asset: &Asset, dest: &Path) -> Result<PathBuf> {
    let client = download_client()?;
    download_and_verify_with_client(&client, asset, dest).await
}

/// Same as [`download_and_verify`], using a caller-provided HTTP client.
pub async fn download_and_verify_with_client(
    client: &Client,
    asset: &Asset,
    dest: &Path,
) -> Result<PathBuf> {
    if let Some(parent) = dest.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("create destination directory {}", parent.display()))?;
    }

    let mut response = client
        .get(&asset.url)
        .send()
        .await
        .with_context(|| format!("download {}", asset.url))?;
    let status = response.status();
    if !status.is_success() {
        bail!("download {} returned HTTP {status}", asset.url);
    }

    let parent = dest
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut temp = NamedTempFile::new_in(parent)
        .with_context(|| format!("create temp file in {}", parent.display()))?;

    let mut hasher = Sha256::new();
    let mut total: u64 = 0;
    while let Some(chunk) = response
        .chunk()
        .await
        .with_context(|| format!("read {}", asset.url))?
    {
        hasher.update(&chunk);
        temp.as_file_mut()
            .write_all(&chunk)
            .with_context(|| format!("write temp file for {}", dest.display()))?;
        total += chunk.len() as u64;
    }
    temp.as_file_mut()
        .flush()
        .with_context(|| format!("flush temp file for {}", dest.display()))?;

    let actual = format!("{:x}", hasher.finalize());
    let expected = asset.sha256.trim();
    if !actual.eq_ignore_ascii_case(expected) {
        drop(temp);
        bail!(
            "checksum mismatch for {}: expected {expected}, got {actual}",
            asset.url
        );
    }

    if dest.exists() {
        std::fs::remove_file(dest)
            .with_context(|| format!("remove existing {}", dest.display()))?;
    }
    temp.persist(dest)
        .map_err(|err| anyhow!("persist {}: {}", dest.display(), err.error))?;

    debug!(path = %dest.display(), bytes = total, "verified update download");
    Ok(dest.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_version_strips_tag_prefix() {
        assert_eq!(parse_version("v2.0.0").unwrap(), Version::new(2, 0, 0));
        assert_eq!(
            parse_version("2.0.0-rc.1").unwrap(),
            Version::parse("2.0.0-rc.1").unwrap()
        );
        assert!(parse_version("banana").is_err());
    }
}
