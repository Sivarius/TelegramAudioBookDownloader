//! Ignored integration test for [`SftpClient`] / [`RusshSftpTransport`] against
//! a real SFTP server.
//!
//! Run manually with:
//!
//! ```bash
//! cargo test -p tgab-upload --test sftp_integration -- --ignored --nocapture
//! ```
//!
//! Configuration comes from environment variables:
//!
//! * `SFTP_TEST_HOST`      — server host (required)
//! * `SFTP_TEST_PORT`      — SSH port (default `22`)
//! * `SFTP_TEST_USER`      — username (required)
//! * `SFTP_TEST_PASSWORD`  — password (default empty)
//! * `SFTP_TEST_KEY_PATH`  — optional private key; tried before the password
//! * `SFTP_TEST_KEY_PASSPHRASE` — optional passphrase for that key
//! * `SFTP_TEST_REMOTE_DIR` — remote base directory (default `/uploads`)
//! * `SFTP_TEST_CHANNEL_DIR` — channel folder created under the base
//!   directory (default `tgab-it`)
//! * `SFTP_TEST_HOST_KEY_MODE` — `accept_new` (default), `strict` or `insecure`
//! * `SFTP_TEST_KNOWN_HOSTS` — known_hosts file to consult. Default: a fresh
//!   temporary file, so `accept_new` exercises the real host-key learning path
//!   without touching `~/.ssh/known_hosts` (and can be inspected below).
//! * `SFTP_TEST_VERIFY_HASH` — `0`/`false` to skip the remote SHA-256
//!   comparison (default `1`; remote hash is computed by downloading the file
//!   back through the SFTP session, so it works on every server)
//!
//! # Running against the user's NAS
//!
//! The Synology NAS exposes SFTP when *Control Panel → File Services → FTP →
//! SFTP* is enabled (port 22 unless changed there). Point the test at it with
//! the same credentials the web UI uses for `SFTP_*` settings:
//!
//! ```bash
//! SFTP_TEST_HOST=sivanas \            # LAN name, or nas-docker over Tailscale
//! SFTP_TEST_PORT=22 \
//! SFTP_TEST_USER=<sftp user> \
//! SFTP_TEST_PASSWORD=<sftp password> \
//! SFTP_TEST_REMOTE_DIR=/book-audiobooks/tgab-it \
//! cargo test -p tgab-upload --test sftp_integration -- --ignored --nocapture
//! ```
//!
//! The test writes one file (`tgab-it-track.mp3`) into
//! `<SFTP_TEST_REMOTE_DIR>/<SFTP_TEST_CHANNEL_DIR>`, exercises upload, verify,
//! skip, re-upload and delete, and removes the remote file again. The channel
//! directory itself is left in place. Host-key verification uses the real
//! `AcceptNew` path by default (`known_hosts` in a temp file); pass
//! `SFTP_TEST_HOST_KEY_MODE=strict` with `SFTP_TEST_KNOWN_HOSTS=~/.ssh/known_hosts`
//! to verify against your established host key.
//!
//! A throwaway SFTP server works too: any OpenSSH `sshd` with the `sftp`
//! subsystem enabled, or `atmoz/sftp` via Docker.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tgab_upload::sftp::{
    HostKeyMode, ProgressCallback, SftpClient, SftpConfig, SftpError, SftpTransport,
};

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

fn optional_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn permissive_bool(name: &str, default: bool) -> bool {
    match std::env::var(name) {
        Ok(value) => matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes"
        ),
        Err(_) => default,
    }
}

fn host_key_mode() -> HostKeyMode {
    let raw = env_or("SFTP_TEST_HOST_KEY_MODE", "accept_new");
    match raw.trim().to_ascii_lowercase().replace('-', "_").as_str() {
        "accept_new" | "acceptnew" => HostKeyMode::AcceptNew,
        "strict" => HostKeyMode::Strict,
        "insecure" => HostKeyMode::Insecure,
        other => {
            panic!("SFTP_TEST_HOST_KEY_MODE must be accept_new, strict or insecure (got {other:?})")
        }
    }
}

fn base_config() -> SftpConfig {
    let host =
        std::env::var("SFTP_TEST_HOST").expect("SFTP_TEST_HOST must be set for ignored SFTP tests");
    let port: u32 = env_or("SFTP_TEST_PORT", "22")
        .parse()
        .expect("SFTP_TEST_PORT must be an integer");
    let username =
        std::env::var("SFTP_TEST_USER").expect("SFTP_TEST_USER must be set for ignored SFTP tests");

    SftpConfig {
        enabled: true,
        host,
        port,
        username,
        password: env_or("SFTP_TEST_PASSWORD", ""),
        key_path: optional_env("SFTP_TEST_KEY_PATH").map(PathBuf::from),
        key_passphrase: optional_env("SFTP_TEST_KEY_PASSPHRASE"),
        remote_dir: env_or("SFTP_TEST_REMOTE_DIR", "/uploads"),
        host_key_mode: host_key_mode(),
        known_hosts_path: None,
        connect_timeout: Duration::from_secs(30),
    }
}

/// Deterministic pseudo-random bytes so the upload can be verified by hash.
fn deterministic_bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    (0..len)
        .map(|_| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as u8
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires SFTP_TEST_* env and a live SFTP server"]
async fn sftp_integration_connect_list_crud() {
    let mut config = base_config();
    let temp_known_hosts = tempfile::tempdir().expect("temp known_hosts dir");
    let explicit_known_hosts = optional_env("SFTP_TEST_KNOWN_HOSTS").map(PathBuf::from);
    let known_hosts_path = explicit_known_hosts
        .clone()
        .unwrap_or_else(|| temp_known_hosts.path().join("known_hosts"));
    config.known_hosts_path = Some(known_hosts_path.clone());

    let channel = env_or("SFTP_TEST_CHANNEL_DIR", "tgab-it");
    let verify_hash = permissive_bool("SFTP_TEST_VERIFY_HASH", true);

    // 1. validate_connection: connect, ensure the base remote dir exists, close.
    let mut probe = SftpClient::new(config.clone());
    let (ok, message) = probe.validate_connection().await;
    assert!(ok, "validate_connection failed: {message}");
    assert!(
        message.contains("SFTP: подключение установлено"),
        "unexpected validate_connection message: {message}"
    );
    assert!(
        !probe.is_connected(),
        "validate_connection must close the session"
    );

    // AcceptNew must have recorded the server key in the temp known_hosts file
    // instead of touching the user's ~/.ssh/known_hosts.
    if config.host_key_mode == HostKeyMode::AcceptNew && explicit_known_hosts.is_none() {
        let recorded = std::fs::read_to_string(&known_hosts_path).unwrap_or_default();
        assert!(
            recorded.contains(config.host.as_str()),
            "AcceptNew must learn the host key into {known_hosts_path:?}; got {recorded:?}"
        );
    }

    // 2. connect + prepare the channel directory (mkdir -p + listing).
    let mut client = SftpClient::new(config.clone());
    client.connect().await.expect("connect");
    assert!(client.is_connected());
    client
        .prepare_channel_dir(&channel)
        .await
        .expect("prepare_channel_dir");
    let channel_remote = client.remote_channel_dir().to_string();
    assert!(
        channel_remote.ends_with(&format!("/{channel}")),
        "unexpected channel dir: {channel_remote}"
    );

    // Local fixture: 600 KiB spans several 256 KiB upload chunks.
    let local_dir = tempfile::tempdir().expect("temp local dir");
    let local_path = local_dir.path().join("tgab-it-track.mp3");
    let original = deterministic_bytes(600 * 1024 + 7, 0x5eed);
    std::fs::write(&local_path, &original).expect("write local fixture");
    let remote_path = format!("{channel_remote}/tgab-it-track.mp3");

    // Start from a clean slate even if an earlier run died mid-test.
    client
        .delete(&remote_path)
        .await
        .expect("cleanup stale remote file");
    let (present, status) = client
        .check_remote_file_status(&local_path, verify_hash, "")
        .await
        .expect("check status before upload");
    assert!(!present, "remote file must not exist yet: {status}");
    assert!(
        status.contains("remote_missing"),
        "unexpected pre-upload status: {status}"
    );

    // 3. Fresh upload (force_upload=true) with a progress callback.
    let progress_log: Arc<Mutex<Vec<(u64, u64)>>> = Arc::new(Mutex::new(Vec::new()));
    let progress_sink = Arc::clone(&progress_log);
    let progress = move |done: u64, total: u64| {
        progress_sink
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .push((done, total));
    };
    let progress_ref: &ProgressCallback = &progress;

    let (uploaded, message) = client
        .upload_file_if_needed(&local_path, Some(progress_ref), verify_hash, true)
        .await
        .expect("fresh upload");
    assert!(
        uploaded,
        "fresh upload must report uploaded=true: {message}"
    );
    assert!(
        message.starts_with("uploaded;"),
        "unexpected upload message: {message}"
    );
    assert!(
        message.contains(&format!("remote={remote_path}")),
        "upload message must name the remote path: {message}"
    );
    assert!(
        message.contains("verified=True"),
        "upload must verify the remote copy: {message}"
    );

    {
        let log = progress_log
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        assert!(!log.is_empty(), "progress callback must be invoked");
        let &(last_done, last_total) = log.last().expect("progress entry");
        assert_eq!(last_done, original.len() as u64);
        assert_eq!(last_total, original.len() as u64);
    }

    let remote_stat = client.stat(&remote_path).await.expect("stat uploaded file");
    assert_eq!(remote_stat.size, original.len() as u64);
    assert!(!remote_stat.is_dir);

    let local_hash = SftpClient::sha256_local(&local_path).expect("local sha256");
    let (size_match, hash_match) = client
        .verify_remote_file(&local_path, &remote_path, true, &local_hash)
        .await
        .expect("verify remote file");
    assert!(size_match, "remote size must match the local size");
    assert!(hash_match, "remote sha256 must match the local sha256");

    let names = client
        .list(&channel_remote)
        .await
        .expect("list channel dir");
    assert!(
        names.iter().any(|name| name == "tgab-it-track.mp3"),
        "channel listing must include the uploaded file: {names:?}"
    );
    assert!(
        !names.iter().any(|name| name.ends_with(".part")),
        "no .part leftovers may remain after upload: {names:?}"
    );

    let (present, status) = client
        .check_remote_file_status(&local_path, verify_hash, "")
        .await
        .expect("check status after upload");
    assert!(present, "remote file must verify after upload: {status}");
    assert!(
        status.contains("verified=True"),
        "unexpected post-upload status: {status}"
    );

    // 4. Identical remote copy must be skipped.
    let (uploaded_again, message) = client
        .upload_file_if_needed(&local_path, None, verify_hash, false)
        .await
        .expect("second upload");
    assert!(
        !uploaded_again,
        "identical remote copy must skip the upload: {message}"
    );
    assert!(
        message.starts_with("already_exists;"),
        "unexpected skip message: {message}"
    );
    assert!(
        message.contains("verified=True"),
        "skip decision must report a verified copy: {message}"
    );

    // 5. A changed local file is detected and re-uploaded over the old one.
    let updated = deterministic_bytes(600 * 1024 + 4242, 0xfeed);
    std::fs::write(&local_path, &updated).expect("rewrite local fixture");
    let (present, status) = client
        .check_remote_file_status(&local_path, verify_hash, "")
        .await
        .expect("check status after local change");
    assert!(
        !present,
        "changed local file must not match the remote copy: {status}"
    );
    assert!(
        status.contains("verified=False"),
        "unexpected status after local change: {status}"
    );

    let (reuploaded, message) = client
        .upload_file_if_needed(&local_path, None, verify_hash, false)
        .await
        .expect("re-upload");
    assert!(
        reuploaded,
        "changed local file must be re-uploaded: {message}"
    );
    assert!(
        message.starts_with("reuploaded;"),
        "unexpected re-upload message: {message}"
    );
    assert!(
        message.contains("verified=True"),
        "re-upload must verify the remote copy: {message}"
    );

    let remote_stat = client
        .stat(&remote_path)
        .await
        .expect("stat re-uploaded file");
    assert_eq!(remote_stat.size, updated.len() as u64);
    let (size_match, hash_match) = client
        .verify_remote_file(&local_path, &remote_path, verify_hash, "")
        .await
        .expect("verify re-uploaded file");
    assert!(
        size_match && hash_match,
        "re-uploaded copy must match local"
    );

    let names = client
        .list(&channel_remote)
        .await
        .expect("list channel dir");
    assert!(
        !names.iter().any(|name| name.ends_with(".part")),
        "no .part leftovers may remain after re-upload: {names:?}"
    );

    // 6. Delete is idempotent and the file is really gone.
    client
        .delete(&remote_path)
        .await
        .expect("delete remote file");
    assert!(
        matches!(client.stat(&remote_path).await, Err(SftpError::NotFound(_))),
        "deleted file must report NotFound on stat"
    );
    client
        .delete(&remote_path)
        .await
        .expect("deleting a missing remote file must be a no-op");
    let names = client
        .list(&channel_remote)
        .await
        .expect("list after delete");
    assert!(
        !names.iter().any(|name| name == "tgab-it-track.mp3"),
        "deleted file must be gone from the listing: {names:?}"
    );

    client.close().await;
    assert!(!client.is_connected());
}

#[tokio::test]
#[ignore = "requires SFTP_TEST_* env and a live SFTP server"]
async fn sftp_integration_strict_host_key_rejects_unknown_host() {
    let mut config = base_config();
    let known_hosts_dir = tempfile::tempdir().expect("temp known_hosts dir");
    let known_hosts_path = known_hosts_dir.path().join("known_hosts");
    std::fs::write(&known_hosts_path, "").expect("seed empty known_hosts");
    config.host_key_mode = HostKeyMode::Strict;
    config.known_hosts_path = Some(known_hosts_path.clone());

    let mut client = SftpClient::new(config);
    let err = client
        .connect()
        .await
        .expect_err("strict host-key mode must reject a server absent from known_hosts");
    assert!(
        matches!(err, SftpError::Other(_)),
        "unexpected error variant for a rejected host key: {err:?}"
    );
    assert!(err.to_string().contains("ошибка подключения"), "{err}");
    assert!(!client.is_connected());

    let recorded = std::fs::read_to_string(&known_hosts_path).expect("read known_hosts");
    assert!(
        recorded.trim().is_empty(),
        "strict mode must not modify known_hosts: {recorded:?}"
    );
}

#[allow(dead_code)]
fn _assert_transport_object_safe() {
    fn _takes(_t: Box<dyn SftpTransport>) {}
}
