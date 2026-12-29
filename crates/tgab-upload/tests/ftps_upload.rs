//! Tests for the FTPS upload flow (`src/ftps_upload.rs`, plan task T5.6).
//!
//! Uses an in-memory [`FtpTransport`] fake shared via `Arc<Mutex<FakeState>>`
//! so assertions can inspect remote files, rename/delete calls, retry counts
//! and the written manifest.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use tgab_upload::ftps::{
    FtpTransport, FtpsError, FtpsOptions, FtpsProgressCallback, RawFtpsOptions, RemoteListEntry,
};
use tgab_upload::ftps_upload::{
    FTPS_MANIFEST_FILE, FtpsUploadConfig, FtpsUploader, is_recoverable_error, posix_join,
};

const CHANNEL_DIR: &str = "/uploads/channel";

#[derive(Default)]
struct FakeState {
    files: BTreeMap<String, Vec<u8>>,
    dirs: BTreeSet<String>,
    files_listed: usize,
    upload_calls: usize,
    uploaded_paths: Vec<String>,
    deleted: Vec<String>,
    renamed: Vec<(String, String)>,
    connect_calls: usize,
    login_calls: usize,
    binary_calls: usize,
    fail_uploads_remaining: usize,
    corrupt_uploads: bool,
    truncate_uploads: bool,
}

impl FakeState {
    fn file(&self, path: &str) -> Option<&Vec<u8>> {
        self.files.get(path)
    }

    fn part_paths(&self) -> Vec<&String> {
        self.files
            .keys()
            .filter(|path| path.ends_with(".part"))
            .collect()
    }
}

type SharedState = Arc<Mutex<FakeState>>;

struct FakeTransport {
    state: SharedState,
    connected: bool,
}

impl FakeTransport {
    fn new() -> (Self, SharedState) {
        let state = Arc::new(Mutex::new(FakeState::default()));
        (
            Self {
                state: Arc::clone(&state),
                connected: false,
            },
            state,
        )
    }

    fn new_with_state(state: SharedState) -> Self {
        Self {
            state,
            connected: false,
        }
    }
}

fn listing_rows(state: &FakeState, remote_dir: &str) -> Vec<RemoteListEntry> {
    let trimmed = remote_dir.trim_end_matches('/');
    let prefix = if trimmed.is_empty() {
        "/".to_string()
    } else {
        format!("{trimmed}/")
    };
    let mut rows = Vec::new();
    for (path, data) in &state.files {
        if let Some(rest) = path.strip_prefix(&prefix)
            && !rest.is_empty()
            && !rest.contains('/')
        {
            rows.push(RemoteListEntry {
                name: rest.to_string(),
                path: path.clone(),
                item_type: "file".to_string(),
                size: data.len().to_string(),
                modify: String::new(),
            });
        }
    }
    for dir in &state.dirs {
        if let Some(rest) = dir.strip_prefix(&prefix)
            && !rest.is_empty()
            && !rest.contains('/')
        {
            rows.push(RemoteListEntry {
                name: rest.to_string(),
                path: dir.clone(),
                item_type: "dir".to_string(),
                size: String::new(),
                modify: String::new(),
            });
        }
    }
    rows
}

impl FtpTransport for FakeTransport {
    fn connect(&mut self, _options: &FtpsOptions) -> Result<(), FtpsError> {
        self.connected = true;
        self.state.lock().unwrap().connect_calls += 1;
        Ok(())
    }

    fn login(&mut self, _username: &str, _password: &str) -> Result<(), FtpsError> {
        self.state.lock().unwrap().login_calls += 1;
        Ok(())
    }

    fn pwd(&mut self) -> Result<String, FtpsError> {
        Ok("/".to_string())
    }

    fn set_binary(&mut self) -> Result<(), FtpsError> {
        self.state.lock().unwrap().binary_calls += 1;
        Ok(())
    }

    fn exists(&mut self, remote_path: &str) -> Result<bool, FtpsError> {
        let state = self.state.lock().unwrap();
        Ok(state.files.contains_key(remote_path) || state.dirs.contains(remote_path))
    }

    fn mkdir(&mut self, remote_path: &str) -> Result<(), FtpsError> {
        self.state
            .lock()
            .unwrap()
            .dirs
            .insert(remote_path.to_string());
        Ok(())
    }

    fn size(&mut self, remote_path: &str) -> Result<Option<u64>, FtpsError> {
        let state = self.state.lock().unwrap();
        Ok(state.files.get(remote_path).map(|data| data.len() as u64))
    }

    fn mdtm(&mut self, _remote_path: &str) -> Result<Option<chrono::NaiveDateTime>, FtpsError> {
        Ok(None)
    }

    fn list(&mut self, remote_dir: &str) -> Result<Vec<RemoteListEntry>, FtpsError> {
        let state = self.state.lock().unwrap();
        Ok(listing_rows(&state, remote_dir))
    }

    fn mlsd(&mut self, remote_dir: &str) -> Result<Vec<RemoteListEntry>, FtpsError> {
        let mut state = self.state.lock().unwrap();
        state.files_listed += 1;
        Ok(listing_rows(&state, remote_dir))
    }

    fn nlst(&mut self, remote_dir: &str) -> Result<Vec<String>, FtpsError> {
        let state = self.state.lock().unwrap();
        Ok(listing_rows(&state, remote_dir)
            .into_iter()
            .map(|row| row.name)
            .collect())
    }

    fn rename(&mut self, from: &str, to: &str) -> Result<(), FtpsError> {
        let mut state = self.state.lock().unwrap();
        let data = state
            .files
            .remove(from)
            .ok_or_else(|| FtpsError::Protocol(format!("550 rename failed: {from}")))?;
        state.files.insert(to.to_string(), data);
        state.renamed.push((from.to_string(), to.to_string()));
        Ok(())
    }

    fn delete(&mut self, remote_path: &str) -> Result<(), FtpsError> {
        let mut state = self.state.lock().unwrap();
        state.deleted.push(remote_path.to_string());
        state
            .files
            .remove(remote_path)
            .map(|_| ())
            .ok_or_else(|| FtpsError::Protocol(format!("550 no such file: {remote_path}")))
    }

    fn quit(&mut self) -> Result<(), FtpsError> {
        self.connected = false;
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    fn upload_file(
        &mut self,
        local_path: &Path,
        remote_path: &str,
        progress: Option<&FtpsProgressCallback>,
    ) -> Result<(), FtpsError> {
        let data = fs::read(local_path).map_err(FtpsError::Io)?;
        let mut state = self.state.lock().unwrap();
        state.upload_calls += 1;
        state.uploaded_paths.push(remote_path.to_string());
        if state.fail_uploads_remaining > 0 {
            state.fail_uploads_remaining -= 1;
            return Err(FtpsError::Io(std::io::Error::new(
                ErrorKind::BrokenPipe,
                "broken pipe",
            )));
        }
        if let Some(callback) = progress
            && !data.is_empty()
        {
            callback((data.len() / 2) as u64, data.len() as u64);
        }
        let mut stored = data.clone();
        if state.corrupt_uploads && !stored.is_empty() {
            stored[0] ^= 0xff;
        }
        if state.truncate_uploads {
            let keep = stored.len() / 2;
            stored.truncate(keep);
        }
        state.files.insert(remote_path.to_string(), stored);
        Ok(())
    }

    fn upload_bytes(&mut self, remote_path: &str, data: &[u8]) -> Result<(), FtpsError> {
        self.state
            .lock()
            .unwrap()
            .files
            .insert(remote_path.to_string(), data.to_vec());
        Ok(())
    }

    fn retr_bytes(&mut self, remote_path: &str) -> Result<Vec<u8>, FtpsError> {
        self.state
            .lock()
            .unwrap()
            .files
            .get(remote_path)
            .cloned()
            .ok_or_else(|| FtpsError::Protocol(format!("550 no such file: {remote_path}")))
    }
}

fn options() -> FtpsOptions {
    FtpsOptions::from_raw(RawFtpsOptions {
        host: "ftp.example.com".to_string(),
        port: 21,
        username: "user".to_string(),
        password: "pass".to_string(),
        security_mode: "explicit".to_string(),
        verify_tls: false,
        passive_mode: true,
        encoding: "utf-8".to_string(),
    })
    .expect("valid options")
}

fn config(verify_hash: bool) -> FtpsUploadConfig {
    FtpsUploadConfig {
        enabled: true,
        remote_dir: "/uploads".to_string(),
        verify_hash,
        manifest_file_name: FTPS_MANIFEST_FILE.to_string(),
        max_attempts: 3,
    }
}

fn write_local(dir: &Path, name: &str, data: &[u8]) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, data).expect("write local fixture");
    path
}

fn connect_and_prepare(state: SharedState, cfg: FtpsUploadConfig) -> FtpsUploader {
    let mut uploader = FtpsUploader::new(
        cfg,
        options(),
        Box::new(FakeTransport::new_with_state(state)),
    );
    uploader.connect().expect("connect");
    uploader
        .prepare_channel_dir("channel")
        .expect("prepare channel dir");
    uploader
}

fn seed_remote_file(state: &SharedState, path: &str, data: &[u8]) {
    state
        .lock()
        .unwrap()
        .files
        .insert(path.to_string(), data.to_vec());
}

// ---------------------------------------------------------------------------
// Fresh upload
// ---------------------------------------------------------------------------

#[test]
fn ftps_upload_fresh_upload_verifies_renames_and_updates_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let local = write_local(dir.path(), "sample.bin", b"hello audio payload");
    let (_, state) = FakeTransport::new();
    let mut uploader = connect_and_prepare(Arc::clone(&state), config(false));

    let progress_log = Arc::new(Mutex::new(Vec::new()));
    let progress_log_for_cb = Arc::clone(&progress_log);
    let progress = move |done: u64, total: u64| {
        progress_log_for_cb.lock().unwrap().push((done, total));
    };
    let (uploaded, message) = uploader
        .upload_file_if_needed(&local, Some(&progress), false, false)
        .expect("upload succeeds");

    assert!(uploaded, "fresh upload reports uploaded=true: {message}");
    let final_path = format!("{CHANNEL_DIR}/sample.bin");
    assert!(
        message.starts_with(&format!("uploaded; remote={final_path};")),
        "unexpected message: {message}"
    );
    assert!(message.contains("size_match=True"));
    assert!(message.contains("hash_match=True"));
    assert!(message.contains("verified=True"));

    let state = state.lock().unwrap();
    assert_eq!(state.upload_calls, 1);
    assert_eq!(
        state.uploaded_paths,
        vec![format!("{final_path}.part")],
        "upload must target the temporary .part name"
    );
    assert_eq!(
        state
            .renamed
            .iter()
            .filter(|(_, to)| !to.contains(FTPS_MANIFEST_FILE))
            .cloned()
            .collect::<Vec<_>>(),
        vec![(format!("{final_path}.part"), final_path.clone())],
        "temp file must be renamed into place"
    );
    assert_eq!(state.file(&final_path).unwrap(), b"hello audio payload");
    assert!(
        state.part_paths().is_empty(),
        "no temp file may remain: {:?}",
        state.part_paths()
    );
    let manifest_bytes = state
        .file(&format!("{CHANNEL_DIR}/{FTPS_MANIFEST_FILE}"))
        .expect("manifest written remotely");
    let manifest_text = String::from_utf8(manifest_bytes.clone()).unwrap();
    assert!(manifest_text.contains("\"version\":1"));
    assert!(manifest_text.contains("\"sample.bin\""));
    assert!(manifest_text.contains(&final_path));
    assert!(!manifest_text.contains(".tmp"), "temp manifest cleaned");
    drop(state);

    let entries = &uploader.manifest().entries;
    let entry = entries.get("sample.bin").expect("manifest entry");
    assert_eq!(entry.size, b"hello audio payload".len() as u64);
    assert_eq!(entry.remote_path, final_path);
    assert!(
        entry.sha256.is_empty(),
        "hash not stored when hash verification is disabled"
    );

    let log = progress_log.lock().unwrap();
    assert!(
        log.contains(&(
            b"hello audio payload".len() as u64,
            b"hello audio payload".len() as u64
        )),
        "progress must finish at total/total: {log:?}"
    );
}

// ---------------------------------------------------------------------------
// Already uploaded skip
// ---------------------------------------------------------------------------

#[test]
fn ftps_upload_already_uploaded_is_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let payload = b"same remote content";
    let local = write_local(dir.path(), "sample.bin", payload);
    let (_, state) = FakeTransport::new();
    seed_remote_file(&state, &format!("{CHANNEL_DIR}/sample.bin"), payload);

    let mut uploader = connect_and_prepare(Arc::clone(&state), config(true));
    let (uploaded, message) = uploader
        .upload_file_if_needed(&local, None, true, false)
        .expect("skip succeeds");

    assert!(!uploaded, "already present file must not re-upload");
    assert!(
        message.starts_with(&format!("already_exists; remote={CHANNEL_DIR}/sample.bin;")),
        "unexpected message: {message}"
    );
    assert!(message.contains("size_match=True"));
    assert!(message.contains("hash_match=True"));
    assert!(message.contains("verified=True"));
    assert!(!message.contains("matched_by=manifest"));

    let state = state.lock().unwrap();
    assert_eq!(state.upload_calls, 0, "no upload may be attempted");
    assert!(state.renamed.is_empty());
    assert!(state.uploaded_paths.is_empty());
    assert!(state.part_paths().is_empty());
    assert_eq!(
        state.file(&format!("{CHANNEL_DIR}/sample.bin")).unwrap(),
        payload
    );
}

#[test]
fn ftps_upload_manifest_match_skips_upload() {
    let dir = tempfile::tempdir().unwrap();
    let payload = b"manifest covered payload";
    let local = write_local(dir.path(), "sample.bin", payload);
    let (_, state) = FakeTransport::new();
    let remote_path = format!("{CHANNEL_DIR}/sample.bin");
    seed_remote_file(&state, &remote_path, payload);
    let manifest = format!(
        r#"{{"version":1,"files":{{"sample.bin":{{"size":{},"sha256":"","remote_path":"{}","updated_at":"1"}}}}}}"#,
        payload.len(),
        remote_path
    );
    seed_remote_file(
        &state,
        &format!("{CHANNEL_DIR}/{FTPS_MANIFEST_FILE}"),
        manifest.as_bytes(),
    );

    let mut uploader = connect_and_prepare(Arc::clone(&state), config(false));
    let (uploaded, message) = uploader
        .upload_file_if_needed(&local, None, false, false)
        .expect("manifest skip succeeds");

    assert!(!uploaded);
    assert!(
        message.contains("matched_by=manifest"),
        "unexpected message: {message}"
    );
    assert_eq!(state.lock().unwrap().upload_calls, 0);
}

#[test]
fn ftps_upload_force_upload_overwrites_existing_file() {
    let dir = tempfile::tempdir().unwrap();
    let payload = b"fresh content";
    let local = write_local(dir.path(), "sample.bin", payload);
    let (_, state) = FakeTransport::new();
    let remote_path = format!("{CHANNEL_DIR}/sample.bin");
    seed_remote_file(&state, &remote_path, b"old content!!!");

    let mut uploader = connect_and_prepare(Arc::clone(&state), config(false));
    let (uploaded, message) = uploader
        .upload_file_if_needed(&local, None, false, true)
        .expect("forced upload succeeds");

    assert!(uploaded);
    assert!(
        message.starts_with("uploaded;"),
        "unexpected message: {message}"
    );
    let state = state.lock().unwrap();
    assert_eq!(state.upload_calls, 1);
    assert_eq!(state.file(&remote_path).unwrap(), payload);
    assert!(state.part_paths().is_empty());
}

// ---------------------------------------------------------------------------
// Name resolver collision
// ---------------------------------------------------------------------------

#[test]
fn ftps_upload_rename_collision_uses_resolved_remote_name() {
    let dir = tempfile::tempdir().unwrap();
    let payload = b"new chapter content";
    let local = write_local(dir.path(), "book.mp3", payload);
    let (_, state) = FakeTransport::new();
    let existing = format!("{CHANNEL_DIR}/Book.MP3");
    seed_remote_file(&state, &existing, b"old");

    let mut uploader = connect_and_prepare(Arc::clone(&state), config(false));
    let (uploaded, message) = uploader
        .upload_file_if_needed(&local, None, false, false)
        .expect("reupload succeeds");

    assert!(uploaded, "mismatched existing copy must be re-uploaded");
    assert!(
        message.starts_with(&format!("reuploaded; remote={existing};")),
        "resolved name must be reused: {message}"
    );

    let state = state.lock().unwrap();
    let part = format!("{existing}.part");
    assert_eq!(state.uploaded_paths, vec![part.clone()]);
    assert_eq!(
        state
            .renamed
            .iter()
            .filter(|(_, to)| !to.contains(FTPS_MANIFEST_FILE))
            .cloned()
            .collect::<Vec<_>>(),
        vec![(part, existing.clone())]
    );
    assert_eq!(state.file(&existing).unwrap(), payload);
    assert!(
        !state.files.contains_key(&format!("{CHANNEL_DIR}/book.mp3")),
        "resolver collision must not create a duplicate remote name"
    );
    assert!(state.part_paths().is_empty());
    drop(state);

    let entry = uploader
        .manifest()
        .entries
        .get("book.mp3")
        .expect("manifest entry keyed by local file name");
    assert_eq!(entry.remote_path, existing);
}

// ---------------------------------------------------------------------------
// Verification failures
// ---------------------------------------------------------------------------

#[test]
fn ftps_upload_verify_hash_failure_removes_temp_and_returns_error() {
    let dir = tempfile::tempdir().unwrap();
    let local = write_local(dir.path(), "sample.bin", b"payload with hash check");
    let (_, state) = FakeTransport::new();
    state.lock().unwrap().corrupt_uploads = true;

    let mut uploader = connect_and_prepare(Arc::clone(&state), config(true));
    let err = uploader
        .upload_file_if_needed(&local, None, true, false)
        .expect_err("hash mismatch must fail the upload");

    let message = err.to_string();
    assert!(
        message.starts_with("FTPS verify failed: "),
        "unexpected error: {message}"
    );
    assert!(message.contains("hash_match=False"), "message: {message}");
    assert!(message.contains("local_hash="), "message: {message}");
    assert!(message.contains("remote_hash="), "message: {message}");

    let state = state.lock().unwrap();
    assert_eq!(state.upload_calls, 1, "verify failure must not be retried");
    assert_eq!(state.connect_calls, 1, "no reconnect on verify failure");
    assert!(
        state.part_paths().is_empty(),
        "temp file must be removed after failed verification: {:?}",
        state.part_paths()
    );
    assert!(
        !state
            .files
            .contains_key(&format!("{CHANNEL_DIR}/sample.bin")),
        "failed upload must not be renamed into place"
    );
    assert!(state.renamed.is_empty());
    assert!(
        state
            .deleted
            .iter()
            .any(|path| path.ends_with("sample.bin.part")),
        "temp deletion must be issued: {:?}",
        state.deleted
    );
    drop(state);

    assert!(
        uploader.manifest().entries.is_empty(),
        "failed upload must not be recorded in the manifest"
    );
}

#[test]
fn ftps_upload_verify_size_failure_removes_temp_and_returns_error() {
    let dir = tempfile::tempdir().unwrap();
    let local = write_local(dir.path(), "sample.bin", b"full payload");
    let (_, state) = FakeTransport::new();
    state.lock().unwrap().truncate_uploads = true;

    let mut uploader = connect_and_prepare(Arc::clone(&state), config(false));
    let err = uploader
        .upload_file_if_needed(&local, None, false, false)
        .expect_err("size mismatch must fail the upload");
    let message = err.to_string();
    assert!(
        message.starts_with("FTPS verify failed: "),
        "unexpected error: {message}"
    );
    assert!(message.contains("size_match=False"), "message: {message}");

    let state = state.lock().unwrap();
    assert_eq!(state.upload_calls, 1);
    assert!(
        state.part_paths().is_empty(),
        "temp file must be removed after failed verification"
    );
    assert!(
        !state
            .files
            .contains_key(&format!("{CHANNEL_DIR}/sample.bin"))
    );
    assert!(state.renamed.is_empty());
}

// ---------------------------------------------------------------------------
// Retry semantics
// ---------------------------------------------------------------------------

#[test]
fn ftps_upload_retries_recoverable_failure_then_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let payload = b"retry payload";
    let local = write_local(dir.path(), "retry.bin", payload);
    let (_, state) = FakeTransport::new();
    state.lock().unwrap().fail_uploads_remaining = 1;

    let mut uploader = connect_and_prepare(Arc::clone(&state), config(false));
    let (uploaded, message) = uploader
        .upload_file_if_needed(&local, None, false, false)
        .expect("second attempt succeeds");

    assert!(uploaded);
    assert!(
        message.starts_with("uploaded;"),
        "unexpected message: {message}"
    );
    let state = state.lock().unwrap();
    assert_eq!(state.upload_calls, 2, "one failed attempt plus one success");
    assert_eq!(state.connect_calls, 2, "reconnect between attempts");
    assert_eq!(state.login_calls, 2);
    assert_eq!(
        state.file(&format!("{CHANNEL_DIR}/retry.bin")).unwrap(),
        payload
    );
    assert!(
        state
            .deleted
            .iter()
            .any(|path| path.ends_with("retry.bin.part")),
        "failed attempt removes its temp file: {:?}",
        state.deleted
    );
    assert!(state.part_paths().is_empty());
}

#[test]
fn ftps_upload_gives_up_after_three_recoverable_failures() {
    let dir = tempfile::tempdir().unwrap();
    let local = write_local(dir.path(), "retry.bin", b"payload");
    let (_, state) = FakeTransport::new();
    state.lock().unwrap().fail_uploads_remaining = 10;

    let mut uploader = connect_and_prepare(Arc::clone(&state), config(false));
    let err = uploader
        .upload_file_if_needed(&local, None, false, false)
        .expect_err("all attempts fail");
    assert!(is_recoverable_error(&err), "unexpected error: {err}");

    let state = state.lock().unwrap();
    assert_eq!(state.upload_calls, 3, "legacy attempts = 3");
    assert_eq!(state.connect_calls, 3, "two reconnects after the first try");
    assert!(state.part_paths().is_empty());
    assert!(
        !state
            .files
            .contains_key(&format!("{CHANNEL_DIR}/retry.bin"))
    );
}

#[test]
fn ftps_upload_progress_and_binary_mode_are_used() {
    let dir = tempfile::tempdir().unwrap();
    let local = write_local(dir.path(), "binary.bin", b"1234567890");
    let (_, state) = FakeTransport::new();
    let mut uploader = connect_and_prepare(Arc::clone(&state), config(false));

    let (uploaded, _) = uploader
        .upload_file_if_needed(&local, None, false, false)
        .expect("upload succeeds");
    assert!(uploaded);
    assert!(
        state.lock().unwrap().binary_calls >= 1,
        "TYPE I set before upload"
    );
}

// ---------------------------------------------------------------------------
// Soft refusals and helper parity
// ---------------------------------------------------------------------------

#[test]
fn ftps_upload_soft_refusals_match_legacy_messages() {
    let dir = tempfile::tempdir().unwrap();
    let local = write_local(dir.path(), "f.bin", b"x");

    // Disabled client.
    let (_, state) = FakeTransport::new();
    let mut disabled = FtpsUploader::new(
        FtpsUploadConfig {
            enabled: false,
            ..config(false)
        },
        options(),
        Box::new(FakeTransport::new_with_state(Arc::clone(&state))),
    );
    let (uploaded, message) = disabled
        .upload_file_if_needed(&local, None, false, false)
        .expect("disabled is a soft refusal");
    assert!(!uploaded);
    assert!(message.contains("FTPS выключен"));

    // Not connected.
    let (_, state) = FakeTransport::new();
    let mut not_connected = FtpsUploader::new(
        config(false),
        options(),
        Box::new(FakeTransport::new_with_state(Arc::clone(&state))),
    );
    let (uploaded, message) = not_connected
        .upload_file_if_needed(&local, None, false, false)
        .expect("not connected is a soft refusal");
    assert!(!uploaded);
    assert!(message.contains("не подключен"));

    // Connected but channel directory not prepared.
    let (_, state) = FakeTransport::new();
    let mut unprepared = FtpsUploader::new(
        config(false),
        options(),
        Box::new(FakeTransport::new_with_state(Arc::clone(&state))),
    );
    unprepared.connect().expect("connect");
    let (uploaded, message) = unprepared
        .upload_file_if_needed(&local, None, false, false)
        .expect("missing channel dir is a soft refusal");
    assert!(!uploaded);
    assert!(message.contains("Не подготовлен удаленный каталог"));
}

#[test]
fn ftps_verify_remote_file_disabled_and_not_connected() {
    let dir = tempfile::tempdir().unwrap();
    let local = write_local(dir.path(), "f.bin", b"data");

    let (_, state) = FakeTransport::new();
    let mut disabled = FtpsUploader::new(
        FtpsUploadConfig {
            enabled: false,
            ..config(false)
        },
        options(),
        Box::new(FakeTransport::new_with_state(Arc::clone(&state))),
    );
    assert_eq!(
        disabled
            .verify_remote_file(&local, "/remote/f.bin", false, "")
            .unwrap(),
        (true, true)
    );

    let (_, state) = FakeTransport::new();
    let mut disconnected = FtpsUploader::new(
        config(false),
        options(),
        Box::new(FakeTransport::new_with_state(Arc::clone(&state))),
    );
    let err = disconnected
        .verify_remote_file(&local, "/remote/f.bin", false, "")
        .expect_err("not connected");
    assert!(matches!(err, FtpsError::NotConnected));
}

#[test]
fn ftps_upload_recoverable_error_classification() {
    assert!(is_recoverable_error(&FtpsError::NotConnected));
    assert!(is_recoverable_error(&FtpsError::Io(std::io::Error::new(
        ErrorKind::BrokenPipe,
        "broken pipe",
    ))));
    assert!(is_recoverable_error(&FtpsError::Io(std::io::Error::new(
        ErrorKind::TimedOut,
        "timed out",
    ))));
    assert!(is_recoverable_error(&FtpsError::Protocol(
        "FTPS operation timed out".to_string()
    )));
    assert!(!is_recoverable_error(&FtpsError::VerifyFailed(
        "FTPS verify failed".to_string()
    )));
    assert!(!is_recoverable_error(&FtpsError::Protocol(
        "550 permission denied".to_string()
    )));
}

#[test]
fn ftps_upload_posix_join_matches_legacy_paths() {
    assert_eq!(posix_join("/uploads", "channel"), "/uploads/channel");
    assert_eq!(posix_join("/uploads/", "file.bin"), "/uploads/file.bin");
    assert_eq!(posix_join("/", "file.bin"), "/file.bin");
    assert_eq!(posix_join("relative", "file.bin"), "relative/file.bin");
    assert_eq!(
        posix_join("/uploads", "already/abs"),
        "/uploads/already/abs"
    );
}
