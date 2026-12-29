use std::sync::Arc;

use axum::Router;
use axum::http::StatusCode;
use axum::routing::get;
use semver::Version;
use sha2::{Digest, Sha256};
use tempfile::tempdir;
use tgab_updater::{Asset, check, download_and_verify};

async fn spawn(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fixture server");
    let addr = listener.local_addr().expect("fixture addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

fn feed_router(json: String) -> Router {
    let body = Arc::new(json);
    Router::new().route(
        "/latest.json",
        get(move || {
            let body = Arc::clone(&body);
            async move { (*body).clone() }
        }),
    )
}

fn binary_router(path: &'static str, bytes: &'static [u8]) -> Router {
    Router::new().route(path, get(move || async move { bytes.to_vec() }))
}

fn sha256(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

#[tokio::test]
async fn no_update_when_equal_or_older() {
    let sha = sha256(b"installer");
    let json = serde_json::json!({
        "version": "2.0.0",
        "notes": "Release",
        "assets": {
            "windows-x64-setup": {
                "url": "http://example.invalid/tgab.exe",
                "sha256": sha
            }
        }
    })
    .to_string();
    let base = spawn(feed_router(json)).await;
    let url = format!("{base}/latest.json");

    assert!(check("2.0.0", &url).await.expect("equal").is_none());
    assert!(
        check("2.1.0", &url)
            .await
            .expect("running version is newer")
            .is_none()
    );
    assert!(check("v2.0.0", &url).await.expect("v-prefixed").is_none());
}

#[tokio::test]
async fn update_when_newer() {
    let asset_url = "http://example.invalid/tgab-windows-x64-setup.exe".to_string();
    let sha = sha256(b"installer");
    let json = serde_json::json!({
        "version": "2.1.0",
        "notes": "Bug fixes",
        "assets": {
            "windows-x64-setup": {
                "url": asset_url,
                "sha256": sha
            }
        }
    })
    .to_string();
    let base = spawn(feed_router(json)).await;

    let upgrade = check("2.0.0", &format!("{base}/latest.json"))
        .await
        .expect("check")
        .expect("upgrade available");

    assert_eq!(upgrade.current, Version::new(2, 0, 0));
    assert_eq!(upgrade.latest, Version::new(2, 1, 0));
    assert_eq!(upgrade.notes, "Bug fixes");
    let asset = upgrade.asset("windows-x64-setup").expect("asset");
    assert_eq!(asset.url, asset_url);
    assert_eq!(asset.sha256, sha);
}

#[tokio::test]
async fn prerelease_current_is_upgraded_by_final_release() {
    let json = serde_json::json!({
        "version": "2.0.0",
        "notes": "",
        "assets": {}
    })
    .to_string();
    let base = spawn(feed_router(json)).await;

    let upgrade = check("2.0.0-rc.1", &format!("{base}/latest.json"))
        .await
        .expect("check")
        .expect("final release is newer than rc");

    assert_eq!(upgrade.latest, Version::new(2, 0, 0));
}

#[tokio::test]
async fn accepts_notes_url_alias_from_release_workflow() {
    let notes_url = "https://github.com/Sivarius/TelegramAudioBookDownloader/releases/tag/v2.0.0";
    let json = serde_json::json!({
        "version": "2.0.0",
        "notesUrl": notes_url,
        "assets": {}
    })
    .to_string();
    let base = spawn(feed_router(json)).await;

    let upgrade = check("1.0.0", &format!("{base}/latest.json"))
        .await
        .expect("check")
        .expect("upgrade");

    assert_eq!(upgrade.notes, notes_url);
}

#[tokio::test]
async fn not_found_feed_means_no_update() {
    let base = spawn(Router::new()).await;

    let result = check("1.0.0", &format!("{base}/latest.json"))
        .await
        .expect("404 is not an error");

    assert!(result.is_none());
}

#[tokio::test]
async fn server_error_is_an_error() {
    let app = Router::new().route(
        "/latest.json",
        get(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
    );
    let base = spawn(app).await;

    assert!(
        check("1.0.0", &format!("{base}/latest.json"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn invalid_current_version_errors() {
    let json = serde_json::json!({
        "version": "2.0.0",
        "notes": "",
        "assets": {}
    })
    .to_string();
    let base = spawn(feed_router(json)).await;

    assert!(
        check("not-a-version", &format!("{base}/latest.json"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn download_streams_and_verifies_checksum() {
    let base = spawn(binary_router("/tgab-setup.exe", b"installer-bytes")).await;
    let dir = tempdir().expect("tempdir");
    let dest = dir.path().join("tgab-setup.exe");
    let asset = Asset {
        url: format!("{base}/tgab-setup.exe"),
        sha256: sha256(b"installer-bytes"),
    };

    let path = download_and_verify(&asset, &dest)
        .await
        .expect("download succeeds");

    assert_eq!(path, dest);
    assert_eq!(std::fs::read(&dest).expect("read dest"), b"installer-bytes");
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .expect("read dir")
        .map(|entry| entry.expect("entry").file_name())
        .collect();
    assert_eq!(names.len(), 1, "temp file left behind: {names:?}");
}

#[tokio::test]
async fn checksum_mismatch_removes_temp_and_errors() {
    let base = spawn(binary_router("/tgab-setup.exe", b"tampered")).await;
    let dir = tempdir().expect("tempdir");
    let dest = dir.path().join("tgab-setup.exe");
    let asset = Asset {
        url: format!("{base}/tgab-setup.exe"),
        sha256: sha256(b"expected"),
    };

    let err = download_and_verify(&asset, &dest)
        .await
        .expect_err("checksum mismatch must fail");
    let message = format!("{err:#}");
    assert!(message.contains("checksum"), "unexpected error: {message}");
    assert!(!dest.exists(), "destination must not be created");
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .expect("read dir")
        .map(|entry| entry.expect("entry").file_name())
        .collect();
    assert!(names.is_empty(), "temp file left behind: {names:?}");
}

#[tokio::test]
async fn download_http_error_leaves_no_file() {
    let base = spawn(Router::new()).await;
    let dir = tempdir().expect("tempdir");
    let dest = dir.path().join("tgab-setup.exe");
    let asset = Asset {
        url: format!("{base}/missing.exe"),
        sha256: sha256(b"anything"),
    };

    assert!(download_and_verify(&asset, &dest).await.is_err());
    assert!(!dest.exists());
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .expect("read dir")
        .map(|entry| entry.expect("entry").file_name())
        .collect();
    assert!(names.is_empty(), "temp file left behind: {names:?}");
}
