//! Streaming download transfer helpers.
//!
//! Ports the file-handling half of
//! `legacy-python/src/core/downloader_transfer.py` (and the skip rule from
//! `downloader_utils.py`): stream chunks into `<dest>.part`, report progress as
//! `(done, total)` bytes, validate the final size against the expected size,
//! atomically rename the temporary file over `dest`, and delete `.part` on any
//! error. A `dest` that already matches the legacy validity rule is skipped.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use tokio::io::AsyncWriteExt;

/// Source of sequential chunks for [`download_to_path`].
#[async_trait]
pub trait ChunkSource: Send {
    /// Fetch the next chunk, or `None` when the stream is complete.
    async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>>;
}

/// Outcome of [`download_to_path`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownloadOutcome {
    /// `dest` already existed and satisfied [`existing_file_valid`].
    SkippedExisting,
    /// The stream was written and renamed into `dest`.
    Downloaded,
}

/// Temporary `.part` path used while streaming `dest`.
///
/// Matches legacy `target_path.with_name(f"{target_path.name}.part")`.
pub fn part_path(dest: &Path) -> PathBuf {
    let mut name = dest.as_os_str().to_os_string();
    name.push(".part");
    PathBuf::from(name)
}

/// Legacy `_is_local_file_valid` (`downloader_utils.py`).
///
/// An existing regular file is valid when its size matches `expected_size`, or
/// when `expected_size == 0` (unknown) and the file is non-empty.
pub fn existing_file_valid(dest: &Path, expected_size: u64) -> bool {
    let Ok(metadata) = std::fs::metadata(dest) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    if expected_size > 0 {
        metadata.len() == expected_size
    } else {
        metadata.len() > 0
    }
}

/// Stream `source` into `dest` through `<dest>.part`.
///
/// * skips the download when [`existing_file_valid`] holds for `dest`;
/// * creates parent directories as needed;
/// * discards a stale `.part` left by an interrupted download;
/// * reports `(written, expected_size)` to `progress` (0 when size is unknown);
/// * rejects an incomplete result (`expected_size > 0` requires an exact match,
///   `expected_size == 0` requires a non-empty file) and removes the `.part`;
/// * deletes the `.part` on any source or write error;
/// * renames the validated `.part` over `dest` on success.
pub async fn download_to_path(
    source: &mut dyn ChunkSource,
    dest: &Path,
    expected_size: u64,
    progress: &(dyn Fn(u64, u64) + Send + Sync),
) -> Result<DownloadOutcome> {
    if existing_file_valid(dest, expected_size) {
        return Ok(DownloadOutcome::SkippedExisting);
    }

    if let Some(parent) = dest
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }

    let part = part_path(dest);
    remove_if_exists(&part).await?;

    let written = match write_part(source, &part, expected_size, progress).await {
        Ok(written) => written,
        Err(error) => {
            let _ = tokio::fs::remove_file(&part).await;
            return Err(error);
        }
    };

    if !size_matches(written, expected_size) {
        let _ = tokio::fs::remove_file(&part).await;
        bail!("Incomplete download (expected_size={expected_size}, got={written})");
    }

    if let Err(error) = replace_file(&part, dest).await {
        let _ = tokio::fs::remove_file(&part).await;
        return Err(error);
    }

    Ok(DownloadOutcome::Downloaded)
}

async fn write_part(
    source: &mut dyn ChunkSource,
    part: &Path,
    expected_size: u64,
    progress: &(dyn Fn(u64, u64) + Send + Sync),
) -> Result<u64> {
    let mut file = tokio::fs::File::create(part)
        .await
        .with_context(|| format!("failed to create {}", part.display()))?;
    let mut written: u64 = 0;
    progress(0, expected_size);
    while let Some(chunk) = source.next_chunk().await? {
        file.write_all(&chunk)
            .await
            .with_context(|| format!("failed to write {}", part.display()))?;
        written += chunk.len() as u64;
        progress(written, expected_size);
    }
    file.flush()
        .await
        .with_context(|| format!("failed to flush {}", part.display()))?;
    Ok(written)
}

fn size_matches(written: u64, expected_size: u64) -> bool {
    if expected_size > 0 {
        written == expected_size
    } else {
        written > 0
    }
}

async fn remove_if_exists(path: &Path) -> Result<()> {
    match tokio::fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("failed to remove {}", path.display())),
    }
}

async fn replace_file(part: &Path, dest: &Path) -> Result<()> {
    // Python's `Path.replace` overwrites; Windows `rename` fails when the
    // destination exists, so drop an invalid existing destination first.
    remove_if_exists(dest).await?;
    tokio::fs::rename(part, dest)
        .await
        .with_context(|| format!("failed to move {} to {}", part.display(), dest.display()))
}
