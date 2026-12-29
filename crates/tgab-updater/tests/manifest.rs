//! Release feed generation for `latest.json` (plan task T10.7).
//!
//! `build_manifest` turns the release artifacts on disk into the feed the
//! updater reads: `{version, notesUrl, assets: {key: {url, sha256}}}`. The
//! `gen-latest-json` binary is what `.github/workflows/release.yml` runs in the
//! publish job.

use std::process::Command;

use sha2::{Digest, Sha256};
use tempfile::tempdir;
use tgab_updater::{LatestRelease, ManifestAsset, build_manifest, sha256_file};

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

fn write(dir: &std::path::Path, name: &str, bytes: &[u8]) -> std::path::PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, bytes).expect("write fixture");
    path
}

#[test]
fn sha256_file_hashes_the_contents_as_lowercase_hex() {
    let dir = tempdir().expect("tempdir");
    let path = write(dir.path(), "artifact.bin", b"tgab-installer-bytes");
    assert_eq!(
        sha256_file(&path).expect("hash"),
        sha256_hex(b"tgab-installer-bytes")
    );

    let empty = write(dir.path(), "empty.bin", b"");
    assert_eq!(
        sha256_file(&empty).expect("hash"),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert!(sha256_file(&dir.path().join("missing.bin")).is_err());
}

#[test]
fn build_manifest_maps_assets_to_release_download_urls_with_sha256() {
    let dir = tempdir().expect("tempdir");
    let setup = write(
        dir.path(),
        "tgab-windows-x64-setup.exe",
        b"windows installer",
    );
    let tarball = write(dir.path(), "tgab-linux-x64.tar.gz", b"linux tarball");

    let release = build_manifest(
        "v2.0.0",
        "https://github.com/Sivarius/TelegramAudioBookDownloader/releases/tag/v2.0.0",
        "https://github.com/Sivarius/TelegramAudioBookDownloader/releases/download/v2.0.0",
        &[
            ManifestAsset::new("windows-x64-setup", &setup),
            ManifestAsset::new("linux-x64", &tarball),
        ],
    )
    .expect("manifest");

    assert_eq!(release.version.to_string(), "2.0.0");
    assert_eq!(
        release.notes,
        "https://github.com/Sivarius/TelegramAudioBookDownloader/releases/tag/v2.0.0"
    );
    let windows = release
        .assets
        .get("windows-x64-setup")
        .expect("windows asset");
    assert_eq!(
        windows.url,
        "https://github.com/Sivarius/TelegramAudioBookDownloader/releases/download/v2.0.0/tgab-windows-x64-setup.exe"
    );
    assert_eq!(windows.sha256, sha256_hex(b"windows installer"));
    let linux = release.assets.get("linux-x64").expect("linux asset");
    assert_eq!(
        linux.url,
        "https://github.com/Sivarius/TelegramAudioBookDownloader/releases/download/v2.0.0/tgab-linux-x64.tar.gz"
    );
    assert_eq!(linux.sha256, sha256_hex(b"linux tarball"));
}

#[test]
fn build_manifest_rejects_missing_files_and_duplicate_keys() {
    let dir = tempdir().expect("tempdir");
    let setup = write(
        dir.path(),
        "tgab-windows-x64-setup.exe",
        b"windows installer",
    );

    let missing = build_manifest(
        "2.0.0",
        "https://example.invalid/notes",
        "https://example.invalid/download",
        &[ManifestAsset::new(
            "windows-x64-setup",
            dir.path().join("nope.exe"),
        )],
    );
    assert!(missing.is_err(), "a missing artifact must fail the release");

    let duplicate = build_manifest(
        "2.0.0",
        "https://example.invalid/notes",
        "https://example.invalid/download",
        &[
            ManifestAsset::new("windows-x64-setup", &setup),
            ManifestAsset::new("windows-x64-setup", &setup),
        ],
    );
    assert!(
        duplicate.is_err(),
        "duplicate asset keys must fail the release"
    );
}

#[test]
fn serialized_manifest_uses_notes_url_and_round_trips_through_the_updater() {
    let dir = tempdir().expect("tempdir");
    let setup = write(
        dir.path(),
        "tgab-windows-x64-setup.exe",
        b"windows installer",
    );

    let release = build_manifest(
        "2.0.0",
        "https://github.com/Sivarius/TelegramAudioBookDownloader/releases/tag/v2.0.0",
        "https://github.com/Sivarius/TelegramAudioBookDownloader/releases/download/v2.0.0",
        &[ManifestAsset::new("windows-x64-setup", &setup)],
    )
    .expect("manifest");

    let json = serde_json::to_value(&release).expect("serialize");
    assert_eq!(json["version"], "2.0.0");
    assert_eq!(
        json["notesUrl"],
        "https://github.com/Sivarius/TelegramAudioBookDownloader/releases/tag/v2.0.0"
    );
    assert!(
        json.get("notes").is_none(),
        "the feed publishes `notesUrl`, not `notes`"
    );
    assert_eq!(
        json["assets"]["windows-x64-setup"]["sha256"],
        sha256_hex(b"windows installer")
    );

    // The exact shape the updater parses.
    let parsed: LatestRelease =
        serde_json::from_value(json).expect("feed must deserialize as LatestRelease");
    assert_eq!(parsed, release);
}

#[test]
fn gen_latest_json_binary_writes_the_feed_file() {
    let dir = tempdir().expect("tempdir");
    let setup = write(
        dir.path(),
        "tgab-windows-x64-setup.exe",
        b"windows installer",
    );
    let tarball = write(dir.path(), "tgab-linux-x64.tar.gz", b"linux tarball");
    let output = dir.path().join("latest.json");

    let run = Command::new(env!("CARGO_BIN_EXE_gen-latest-json"))
        .arg("--version")
        .arg("2.0.0")
        .arg("--notes-url")
        .arg("https://github.com/Sivarius/TelegramAudioBookDownloader/releases/tag/v2.0.0")
        .arg("--download-base")
        .arg("https://github.com/Sivarius/TelegramAudioBookDownloader/releases/download/v2.0.0")
        .arg("--asset")
        .arg(format!("windows-x64-setup={}", setup.display()))
        .arg("--asset")
        .arg(format!("linux-x64={}", tarball.display()))
        .arg("--output")
        .arg(&output)
        .output()
        .expect("run gen-latest-json");
    assert!(
        run.status.success(),
        "gen-latest-json failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&run.stdout),
        String::from_utf8_lossy(&run.stderr)
    );

    let raw = std::fs::read_to_string(&output).expect("read latest.json");
    let value: serde_json::Value = serde_json::from_str(&raw).expect("latest.json is valid JSON");
    assert_eq!(value["version"], "2.0.0");
    assert!(
        value["notesUrl"]
            .as_str()
            .is_some_and(|s| s.ends_with("/releases/tag/v2.0.0"))
    );
    assert_eq!(
        value["assets"]["windows-x64-setup"]["url"],
        "https://github.com/Sivarius/TelegramAudioBookDownloader/releases/download/v2.0.0/tgab-windows-x64-setup.exe"
    );
    assert_eq!(
        value["assets"]["windows-x64-setup"]["sha256"],
        sha256_hex(b"windows installer")
    );
    assert_eq!(
        value["assets"]["linux-x64"]["sha256"],
        sha256_hex(b"linux tarball")
    );
    let parsed: LatestRelease = serde_json::from_str(&raw).expect("feed parses as LatestRelease");
    assert_eq!(parsed.version.to_string(), "2.0.0");
}

#[test]
fn gen_latest_json_binary_fails_on_a_missing_artifact() {
    let dir = tempdir().expect("tempdir");
    let run = Command::new(env!("CARGO_BIN_EXE_gen-latest-json"))
        .arg("--version")
        .arg("2.0.0")
        .arg("--notes-url")
        .arg("https://example.invalid/notes")
        .arg("--download-base")
        .arg("https://example.invalid/download")
        .arg("--asset")
        .arg(format!(
            "windows-x64-setup={}",
            dir.path().join("missing.exe").display()
        ))
        .arg("--output")
        .arg(dir.path().join("latest.json"))
        .output()
        .expect("run gen-latest-json");
    assert!(
        !run.status.success(),
        "a missing artifact must fail the command"
    );
    assert!(
        !dir.path().join("latest.json").exists(),
        "no feed file may be left behind on failure"
    );
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(
        stderr.contains("missing.exe"),
        "the error must name the missing artifact, got: {stderr}"
    );
}
