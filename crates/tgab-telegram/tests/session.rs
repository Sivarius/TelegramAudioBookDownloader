use std::fs;
use std::path::{Path, PathBuf};

use grammers_client::session::types::{DcOption, PeerAuth, PeerId, PeerInfo, UpdateState};
use grammers_client::session::{Session, SessionData};
use tempfile::tempdir;
use tgab_telegram::session::{SessionError, default_session_path, load_or_create};

fn private_test_dc(id: i32) -> DcOption {
    DcOption {
        id,
        ipv4: "149.154.167.51:443".parse().unwrap(),
        ipv6: "[2001:b28:f23d:f001::a]:443".parse().unwrap(),
        auth_key: Some([0xAB; 256]),
    }
}

#[test]
fn default_path_is_data_dir_telegram_session() {
    let data_dir = Path::new("some-data-dir");
    assert_eq!(
        default_session_path(data_dir),
        data_dir.join("telegram.session")
    );
}

#[tokio::test]
async fn session_load_or_create_creates_file_and_default_state() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("nested").join("telegram.session");

    let session = load_or_create(&path).unwrap();

    assert!(path.exists(), "session file should be created");
    let default = SessionData::default();
    assert_eq!(session.home_dc_id().unwrap(), default.home_dc);
    for dc_id in default.dc_options.keys() {
        assert_eq!(
            session.dc_option(*dc_id).unwrap(),
            default.dc_options.get(dc_id).cloned()
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn created_session_file_has_mode_600() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempdir().unwrap();
    let path = dir.path().join("telegram.session");

    let _session = load_or_create(&path).unwrap();

    let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
}

#[tokio::test]
async fn session_state_survives_reload() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("telegram.session");
    let session = load_or_create(&path).unwrap();

    let dc = private_test_dc(2);
    let user = PeerInfo::User {
        id: 42,
        auth: Some(PeerAuth::from_hash(-123456)),
        bot: Some(false),
        is_self: Some(true),
    };

    session.set_home_dc_id(2).await.unwrap();
    session.set_dc_option(&dc).await.unwrap();
    session.cache_peer(user.clone()).await.unwrap();
    session
        .set_update_state(UpdateState::Primary {
            pts: 10,
            date: 2000,
            seq: 3,
        })
        .await
        .unwrap();
    drop(session);

    let reloaded = load_or_create(&path).unwrap();
    assert_eq!(reloaded.home_dc_id().unwrap(), 2);
    assert_eq!(reloaded.dc_option(2).unwrap(), Some(dc));
    assert_eq!(
        reloaded.peer(PeerId::user(42).unwrap()).await.unwrap(),
        Some(user)
    );
    let updates = reloaded.updates_state().await.unwrap();
    assert_eq!(updates.pts, 10);
    assert_eq!(updates.date, 2000);
    assert_eq!(updates.seq, 3);
    assert_eq!(updates.qts, 0);
}

#[tokio::test]
async fn session_failed_atomic_replace_keeps_old_content_and_state() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("telegram.session");
    let session = load_or_create(&path).unwrap();
    let original_bytes = fs::read(&path).unwrap();

    // Block creation of the temporary file by putting a directory in its place.
    let tmp_path = PathBuf::from(format!("{}.tmp", path.display()));
    fs::create_dir(&tmp_path).unwrap();

    let outer_path = path.clone();
    let err = session.set_home_dc_id(4).await.unwrap_err();
    assert!(
        matches!(err, SessionError::Write { ref path, .. } if path == &outer_path),
        "unexpected error: {err}"
    );
    assert_eq!(fs::read(&path).unwrap(), original_bytes);
    assert_eq!(
        session.home_dc_id().unwrap(),
        SessionData::default().home_dc,
        "in-memory state must not change when persistence fails"
    );
}

#[tokio::test]
async fn session_corrupt_file_errors_with_path_and_is_not_overwritten() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("telegram.session");
    let garbage = b"{ not a valid session file";
    fs::write(&path, garbage).unwrap();

    let outer_path = path.clone();
    let err = load_or_create(&path).unwrap_err();

    assert!(
        matches!(err, SessionError::Corrupt { ref path, .. } if path == &outer_path),
        "unexpected error: {err}"
    );
    assert!(
        err.to_string().contains(&path.display().to_string()),
        "error should name the corrupt file path: {err}"
    );
    assert_eq!(fs::read(&path).unwrap(), garbage);
}

#[tokio::test]
async fn unsupported_session_version_errors_with_path() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("telegram.session");
    drop(load_or_create(&path).unwrap());

    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    value["version"] = serde_json::Value::from(999);
    let unsupported = serde_json::to_vec(&value).unwrap();
    fs::write(&path, &unsupported).unwrap();

    let outer_path = path.clone();
    let err = load_or_create(&path).unwrap_err();

    assert!(
        matches!(err, SessionError::UnsupportedVersion { ref path, version: 999 } if path == &outer_path),
        "unexpected error: {err}"
    );
    assert_eq!(fs::read(&path).unwrap(), unsupported);
}
