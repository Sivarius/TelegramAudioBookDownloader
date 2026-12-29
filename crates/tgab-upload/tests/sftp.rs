//! Tests for the SFTP client, ported from `legacy-python/tests/test_sftp_client.py`
//! and driven through a fake [`SftpTransport`].

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use tgab_upload::sftp::{
    HostKeyMode, ProgressCallback, RemoteStat, SftpClient, SftpConfig, SftpConnector, SftpError,
    SftpTransport,
};

// The module name makes every test match the plan's `cargo test -p tgab-upload sftp` filter.
mod sftp {
    use super::*;

    // ---------------------------------------------------------------------------
    // Fake transport
    // ---------------------------------------------------------------------------

    #[derive(Default)]
    struct FakeFs {
        dirs: BTreeSet<String>,
        files: BTreeMap<String, Vec<u8>>,
        mkdir_calls: Vec<String>,
        stat_calls: Vec<String>,
        list_calls: Vec<String>,
        upload_calls: Vec<String>,
        rename_calls: Vec<(String, String)>,
        remove_calls: Vec<String>,
        close_calls: usize,
        /// Store only this many leading bytes on upload (simulates a truncated transfer).
        upload_truncate_to: Option<usize>,
        /// Flip the first stored byte on upload (same size, different content).
        mangle_uploads: bool,
    }

    impl FakeFs {
        fn insert_file(&mut self, path: &str, data: &[u8]) {
            self.files.insert(path.to_string(), data.to_vec());
        }

        fn children(&self, dir: &str) -> Vec<String> {
            let mut names = BTreeSet::new();
            for path in self.files.keys().chain(self.dirs.iter()) {
                if path == dir {
                    continue;
                }
                let (parent, name) = parent_and_name(path);
                if parent == dir && !name.is_empty() {
                    names.insert(name);
                }
            }
            names.into_iter().collect()
        }
    }

    fn parent_and_name(path: &str) -> (String, String) {
        let trimmed = path.trim_end_matches('/');
        match trimmed.rfind('/') {
            Some(0) => ("/".to_string(), trimmed[1..].to_string()),
            Some(idx) => (trimmed[..idx].to_string(), trimmed[idx + 1..].to_string()),
            None => (String::new(), trimmed.to_string()),
        }
    }

    #[derive(Clone)]
    struct FakeTransport {
        fs: Arc<Mutex<FakeFs>>,
    }

    impl FakeTransport {
        fn new() -> (Self, Arc<Mutex<FakeFs>>) {
            let fs = Arc::new(Mutex::new(FakeFs::default()));
            (Self { fs: fs.clone() }, fs)
        }
    }

    fn sha256_hex(data: &[u8]) -> String {
        let digest = Sha256::digest(data);
        format!("{digest:x}")
    }

    #[async_trait]
    impl SftpTransport for FakeTransport {
        async fn mkdir(&self, path: &str) -> Result<(), SftpError> {
            let mut fs = self.fs.lock().unwrap();
            fs.mkdir_calls.push(path.to_string());
            if fs.dirs.contains(path) {
                return Err(SftpError::Other(format!("already exists: {path}")));
            }
            fs.dirs.insert(path.to_string());
            Ok(())
        }

        async fn stat(&self, path: &str) -> Result<RemoteStat, SftpError> {
            let mut fs = self.fs.lock().unwrap();
            fs.stat_calls.push(path.to_string());
            if fs.dirs.contains(path) {
                return Ok(RemoteStat {
                    size: 0,
                    is_dir: true,
                });
            }
            match fs.files.get(path) {
                Some(data) => Ok(RemoteStat {
                    size: data.len() as u64,
                    is_dir: false,
                }),
                None => Err(SftpError::NotFound(format!("no such file: {path}"))),
            }
        }

        async fn list_dir(&self, path: &str) -> Result<Vec<String>, SftpError> {
            let mut fs = self.fs.lock().unwrap();
            fs.list_calls.push(path.to_string());
            if !fs.dirs.contains(path) && path != "/" {
                return Err(SftpError::NotFound(format!("no such dir: {path}")));
            }
            Ok(fs.children(path))
        }

        async fn upload_file(
            &self,
            local_path: &Path,
            remote_path: &str,
            progress: Option<&ProgressCallback>,
        ) -> Result<(), SftpError> {
            let mut data = fs::read(local_path)
                .map_err(|err| SftpError::Io(format!("{}: {err}", local_path.display())))?;
            let total = data.len() as u64;
            let mut fs_state = self.fs.lock().unwrap();
            fs_state.upload_calls.push(remote_path.to_string());
            if let Some(limit) = fs_state.upload_truncate_to {
                data.truncate(limit);
            }
            if fs_state.mangle_uploads && !data.is_empty() {
                data[0] ^= 0xFF;
            }
            let (parent, _) = parent_and_name(remote_path);
            if !parent.is_empty() {
                fs_state.dirs.insert(parent);
            }
            fs_state.files.insert(remote_path.to_string(), data);
            drop(fs_state);
            if let Some(progress) = progress {
                progress(total, total);
            }
            Ok(())
        }

        async fn sha256_file(&self, remote_path: &str) -> Result<String, SftpError> {
            let fs = self.fs.lock().unwrap();
            match fs.files.get(remote_path) {
                Some(data) => Ok(sha256_hex(data)),
                None => Err(SftpError::NotFound(format!("no such file: {remote_path}"))),
            }
        }

        async fn rename(&self, from: &str, to: &str) -> Result<(), SftpError> {
            let mut fs = self.fs.lock().unwrap();
            fs.rename_calls.push((from.to_string(), to.to_string()));
            let data = fs
                .files
                .remove(from)
                .ok_or_else(|| SftpError::NotFound(format!("no such file: {from}")))?;
            fs.files.insert(to.to_string(), data);
            Ok(())
        }

        async fn remove_file(&self, path: &str) -> Result<(), SftpError> {
            let mut fs = self.fs.lock().unwrap();
            fs.remove_calls.push(path.to_string());
            match fs.files.remove(path) {
                Some(_) => Ok(()),
                None => Err(SftpError::NotFound(format!("no such file: {path}"))),
            }
        }

        async fn close(&self) {
            self.fs.lock().unwrap().close_calls += 1;
        }
    }

    // ---------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------

    fn settings() -> SftpConfig {
        SftpConfig {
            enabled: true,
            host: "test.host".to_string(),
            port: 22,
            username: "user".to_string(),
            password: "pass".to_string(),
            key_path: None,
            key_passphrase: None,
            remote_dir: "/remote".to_string(),
            host_key_mode: HostKeyMode::AcceptNew,
            known_hosts_path: None,
            connect_timeout: Duration::from_secs(12),
        }
    }

    fn settings_with(port: u32) -> SftpConfig {
        SftpConfig { port, ..settings() }
    }

    fn connected_client() -> (SftpClient, Arc<Mutex<FakeFs>>) {
        let (fake, fs) = FakeTransport::new();
        let client = SftpClient::with_transport(settings(), Box::new(fake));
        (client, fs)
    }

    fn temp_file(name: &str, data: &[u8]) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(name);
        fs::write(&path, data).unwrap();
        (dir, path)
    }

    type ConnectResult = Result<Box<dyn SftpTransport>, SftpError>;
    type ConnectFuture = Pin<Box<dyn Future<Output = ConnectResult> + Send>>;

    fn recording_connector(
        fake: FakeTransport,
        seen: Arc<Mutex<Vec<SftpConfig>>>,
    ) -> SftpConnector {
        Arc::new(move |config: &SftpConfig| {
            seen.lock().unwrap().push(config.clone());
            let fake = fake.clone();
            let fut: ConnectFuture =
                Box::pin(async move { Ok(Box::new(fake) as Box<dyn SftpTransport>) });
            fut
        })
    }

    // ---------------------------------------------------------------------------
    // Ported legacy test: TestEnabledProperty
    // ---------------------------------------------------------------------------

    #[test]
    fn enabled_when_use_sftp_true() {
        let client = SftpClient::new(settings());
        assert!(client.enabled());
    }

    #[test]
    fn disabled_when_use_sftp_false() {
        let config = SftpConfig {
            enabled: false,
            ..settings()
        };
        let client = SftpClient::new(config);
        assert!(!client.enabled());
    }

    // ---------------------------------------------------------------------------
    // Ported legacy test: TestValidateConnection
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn validate_connection_happy_path() {
        let (fake, fs) = FakeTransport::new();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let connector = recording_connector(fake, seen.clone());

        let mut client = SftpClient::with_connector(settings_with(2222), connector);
        let (ok, msg) = client.validate_connection().await;

        assert!(ok, "expected success, got: {msg}");
        assert!(
            msg.contains("подключение установлено"),
            "unexpected message: {msg}"
        );
        assert!(
            msg.contains("Каталог доступен: /remote"),
            "unexpected message: {msg}"
        );

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].port, 2222);
        assert_eq!(seen[0].host, "test.host");
        assert_eq!(seen[0].username, "user");

        let fs = fs.lock().unwrap();
        assert!(fs.mkdir_calls.contains(&"/remote".to_string()));
        assert_eq!(fs.close_calls, 1, "connection must be closed afterwards");
        drop(fs);
        assert!(!client.is_connected());
    }

    #[tokio::test]
    async fn validate_connection_disabled() {
        let (fake, fs) = FakeTransport::new();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let connector = recording_connector(fake, seen.clone());
        let config = SftpConfig {
            enabled: false,
            ..settings()
        };
        let mut client = SftpClient::with_connector(config, connector);

        let (ok, msg) = client.validate_connection().await;
        assert!(ok);
        assert!(msg.contains("выключен"), "unexpected message: {msg}");
        assert!(seen.lock().unwrap().is_empty(), "disabled must not connect");
        assert!(fs.lock().unwrap().mkdir_calls.is_empty());
    }

    #[tokio::test]
    async fn connect_missing_host_is_a_config_error() {
        let mut client = SftpClient::new(SftpConfig {
            host: String::new(),
            ..settings()
        });
        let err = client.connect().await.unwrap_err();
        assert!(
            err.to_string().contains("host/username"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn connect_missing_username_is_a_config_error() {
        let mut client = SftpClient::new(SftpConfig {
            username: String::new(),
            ..settings()
        });
        let err = client.connect().await.unwrap_err();
        assert!(
            err.to_string().contains("host/username"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn connect_invalid_port_is_a_config_error() {
        let mut client = SftpClient::new(settings_with(99_999));
        let err = client.connect().await.unwrap_err();
        assert!(
            err.to_string().contains("SFTP_PORT"),
            "unexpected error: {err}"
        );

        let mut client = SftpClient::new(settings_with(0));
        let err = client.connect().await.unwrap_err();
        assert!(
            err.to_string().contains("SFTP_PORT"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn validate_connection_reports_connect_errors() {
        let connector: SftpConnector = Arc::new(|_: &SftpConfig| {
            Box::pin(async { Err(SftpError::Other("connection refused".to_string())) })
        });
        let mut client = SftpClient::with_connector(settings(), connector);
        let (ok, msg) = client.validate_connection().await;
        assert!(!ok);
        assert!(msg.contains("SFTP: ошибка подключения"), "got: {msg}");
        assert!(msg.contains("connection refused"), "got: {msg}");
        assert!(!client.is_connected());
    }

    // ---------------------------------------------------------------------------
    // Ported legacy test: TestPrepareChannelDir
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn prepare_channel_dir_creates_channel_dir() {
        let (mut client, fs) = connected_client();
        fs.lock()
            .unwrap()
            .insert_file("/remote/MyChannel/a.mp3", b"x");

        client.prepare_channel_dir("MyChannel").await.unwrap();

        assert_eq!(client.remote_channel_dir(), "/remote/MyChannel");
        let fs = fs.lock().unwrap();
        assert!(fs.mkdir_calls.contains(&"/remote/MyChannel".to_string()));
        assert!(fs.list_calls.contains(&"/remote/MyChannel".to_string()));
    }

    #[tokio::test]
    async fn prepare_channel_dir_skips_existing_parent_dirs() {
        let (mut client, fs) = connected_client();
        fs.lock().unwrap().dirs.insert("/remote".to_string());

        client.prepare_channel_dir("Ch").await.unwrap();

        assert_eq!(client.remote_channel_dir(), "/remote/Ch");
        let fs = fs.lock().unwrap();
        assert!(
            !fs.mkdir_calls.contains(&"/remote".to_string()),
            "existing directory must not be re-created: {:?}",
            fs.mkdir_calls
        );
        assert!(fs.mkdir_calls.contains(&"/remote/Ch".to_string()));
    }

    #[tokio::test]
    async fn prepare_channel_dir_disabled_is_a_noop() {
        let config = SftpConfig {
            enabled: false,
            ..settings()
        };
        let (fake, fs) = FakeTransport::new();
        let mut client = SftpClient::with_transport(config, Box::new(fake));

        client.prepare_channel_dir("x").await.unwrap();

        assert_eq!(client.remote_channel_dir(), "");
        assert!(fs.lock().unwrap().mkdir_calls.is_empty());
    }

    #[tokio::test]
    async fn prepare_channel_dir_not_connected_is_an_error() {
        let mut client = SftpClient::new(settings());
        let err = client.prepare_channel_dir("x").await.unwrap_err();
        assert!(
            err.to_string().contains("not connected"),
            "unexpected error: {err}"
        );
    }

    // ---------------------------------------------------------------------------
    // Ported legacy test: TestUploadFileIfNeeded (plus .part + rename behavior)
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn upload_new_file_uses_part_then_renames() {
        let (mut client, fs) = connected_client();
        client.prepare_channel_dir("Ch").await.unwrap();

        let (_dir, local) = temp_file("new.mp3", b"x");
        let noop = |_done: u64, _total: u64| {};
        let progress: &ProgressCallback = &noop;
        let (ok, msg) = client
            .upload_file_if_needed(&local, Some(progress), false, false)
            .await
            .unwrap();

        assert!(ok, "unexpected message: {msg}");
        assert!(msg.contains("uploaded"), "unexpected message: {msg}");
        assert!(
            msg.contains("remote=/remote/Ch/new.mp3"),
            "unexpected message: {msg}"
        );
        assert!(msg.contains("verified=True"), "unexpected message: {msg}");

        let fs = fs.lock().unwrap();
        assert_eq!(fs.upload_calls, vec!["/remote/Ch/new.mp3.part"]);
        assert_eq!(
            fs.rename_calls,
            vec![(
                "/remote/Ch/new.mp3.part".to_string(),
                "/remote/Ch/new.mp3".to_string()
            )]
        );
        assert!(!fs.files.contains_key("/remote/Ch/new.mp3.part"));
        assert_eq!(
            fs.files.get("/remote/Ch/new.mp3").map(Vec::as_slice),
            Some(&b"x"[..])
        );
    }

    #[tokio::test]
    async fn upload_reports_final_progress() {
        let (mut client, _fs) = connected_client();
        client.prepare_channel_dir("Ch").await.unwrap();

        let (_dir, local) = temp_file("progress.mp3", b"hello world");
        let calls: Arc<Mutex<Vec<(u64, u64)>>> = Arc::new(Mutex::new(Vec::new()));
        let calls_for_cb = calls.clone();
        let collector = move |done: u64, total: u64| {
            calls_for_cb.lock().unwrap().push((done, total));
        };
        let progress: &ProgressCallback = &collector;
        let (ok, _msg) = client
            .upload_file_if_needed(&local, Some(progress), false, false)
            .await
            .unwrap();
        assert!(ok);
        let calls = calls.lock().unwrap();
        assert_eq!(calls.last().copied(), Some((11, 11)));
    }

    #[tokio::test]
    async fn upload_skips_existing_verified_file() {
        let (mut client, fs) = connected_client();
        {
            let mut guard = fs.lock().unwrap();
            guard.insert_file("/remote/Ch/existing.mp3", b"x");
        }
        client.prepare_channel_dir("Ch").await.unwrap();

        let (_dir, local) = temp_file("existing.mp3", b"x");
        let (ok, msg) = client
            .upload_file_if_needed(&local, None, false, false)
            .await
            .unwrap();

        assert!(!ok, "already existing file must not report upload");
        assert!(msg.contains("already_exists"), "unexpected message: {msg}");

        let fs = fs.lock().unwrap();
        assert!(fs.upload_calls.is_empty());
        assert!(fs.rename_calls.is_empty());
    }

    #[tokio::test]
    async fn upload_reuploads_when_remote_size_differs() {
        let (mut client, fs) = connected_client();
        {
            let mut guard = fs.lock().unwrap();
            guard.insert_file("/remote/Ch/file.mp3", b"old");
        }
        client.prepare_channel_dir("Ch").await.unwrap();

        let (_dir, local) = temp_file("file.mp3", b"newdata");
        let (ok, msg) = client
            .upload_file_if_needed(&local, None, false, false)
            .await
            .unwrap();

        assert!(ok, "unexpected message: {msg}");
        assert!(msg.contains("reuploaded"), "unexpected message: {msg}");

        let fs = fs.lock().unwrap();
        assert_eq!(fs.upload_calls, vec!["/remote/Ch/file.mp3.part"]);
        assert_eq!(
            fs.files.get("/remote/Ch/file.mp3").map(Vec::as_slice),
            Some(&b"newdata"[..])
        );
    }

    #[tokio::test]
    async fn upload_force_overwrites_existing_file() {
        let (mut client, fs) = connected_client();
        {
            let mut guard = fs.lock().unwrap();
            guard.insert_file("/remote/Ch/file.mp3", b"x");
        }
        client.prepare_channel_dir("Ch").await.unwrap();

        let (_dir, local) = temp_file("file.mp3", b"y");
        let (ok, msg) = client
            .upload_file_if_needed(&local, None, false, true)
            .await
            .unwrap();

        assert!(ok, "unexpected message: {msg}");
        assert!(msg.contains("uploaded"), "unexpected message: {msg}");
        let fs = fs.lock().unwrap();
        assert_eq!(
            fs.files.get("/remote/Ch/file.mp3").map(Vec::as_slice),
            Some(&b"y"[..])
        );
    }

    #[tokio::test]
    async fn upload_disabled() {
        let config = SftpConfig {
            enabled: false,
            ..settings()
        };
        let mut client = SftpClient::new(config);
        let (ok, msg) = client
            .upload_file_if_needed(Path::new("/f.mp3"), None, false, false)
            .await
            .unwrap();
        assert!(!ok);
        assert!(msg.contains("выключен"), "unexpected message: {msg}");
    }

    #[tokio::test]
    async fn upload_not_connected() {
        let mut client = SftpClient::new(settings());
        let (ok, msg) = client
            .upload_file_if_needed(Path::new("/f.mp3"), None, false, false)
            .await
            .unwrap();
        assert!(!ok);
        assert!(msg.contains("не подключен"), "unexpected message: {msg}");
    }

    #[tokio::test]
    async fn upload_empty_file_name() {
        let (mut client, _fs) = connected_client();
        client.prepare_channel_dir("Ch").await.unwrap();
        let (ok, msg) = client
            .upload_file_if_needed(Path::new("/"), None, false, false)
            .await
            .unwrap();
        assert!(!ok);
        assert!(msg.contains("Пустое имя"), "unexpected message: {msg}");
    }

    #[tokio::test]
    async fn upload_size_mismatch_removes_part_and_errors() {
        let (mut client, fs) = connected_client();
        fs.lock().unwrap().upload_truncate_to = Some(1);
        client.prepare_channel_dir("Ch").await.unwrap();

        let (_dir, local) = temp_file("big.mp3", b"abcdef");
        let err = client
            .upload_file_if_needed(&local, None, false, false)
            .await
            .unwrap_err();

        assert!(
            err.to_string().contains("SFTP verify failed"),
            "unexpected error: {err}"
        );
        let fs = fs.lock().unwrap();
        assert!(
            fs.files.is_empty(),
            "partial file must be removed: {fs:?}",
            fs = fs.files
        );
        assert!(fs.rename_calls.is_empty());
        assert!(
            fs.remove_calls
                .contains(&"/remote/Ch/big.mp3.part".to_string())
        );
    }

    #[tokio::test]
    async fn upload_hash_mismatch_removes_part_and_errors() {
        let (mut client, fs) = connected_client();
        fs.lock().unwrap().mangle_uploads = true;
        client.prepare_channel_dir("Ch").await.unwrap();

        let (_dir, local) = temp_file("book.mp3", b"abcd");
        let err = client
            .upload_file_if_needed(&local, None, true, false)
            .await
            .unwrap_err();

        assert!(
            err.to_string().contains("SFTP verify failed"),
            "unexpected error: {err}"
        );
        assert!(
            err.to_string().contains("hash_match=False"),
            "unexpected error: {err}"
        );
        let fs = fs.lock().unwrap();
        assert!(fs.files.is_empty());
        assert!(
            fs.remove_calls
                .contains(&"/remote/Ch/book.mp3.part".to_string())
        );
    }

    #[tokio::test]
    async fn upload_with_hash_verification_succeeds() {
        let (mut client, fs) = connected_client();
        client.prepare_channel_dir("Ch").await.unwrap();

        let (_dir, local) = temp_file("good.mp3", b"abcd");
        let (ok, msg) = client
            .upload_file_if_needed(&local, None, true, false)
            .await
            .unwrap();

        assert!(ok, "unexpected message: {msg}");
        assert!(msg.contains("hash_match=True"), "unexpected message: {msg}");
        assert!(msg.contains("verified=True"), "unexpected message: {msg}");
        let fs = fs.lock().unwrap();
        assert!(fs.files.contains_key("/remote/Ch/good.mp3"));
    }

    // ---------------------------------------------------------------------------
    // Ported legacy test: TestVerifyRemoteFile
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn verify_remote_file_size_matches() {
        let (client, fs) = connected_client();
        fs.lock().unwrap().insert_file("/r/file.mp3", b"abcd");

        let (_dir, local) = temp_file("file.mp3", b"abcd");
        let (size_match, hash_match) = client
            .verify_remote_file(&local, "/r/file.mp3", false, "")
            .await
            .unwrap();

        assert!(size_match);
        assert!(hash_match);
    }

    #[tokio::test]
    async fn verify_remote_file_size_mismatches() {
        let (client, fs) = connected_client();
        fs.lock().unwrap().insert_file("/r/file.mp3", &[b'a'; 99]);

        let (_dir, local) = temp_file("file.mp3", b"a");
        let (size_match, _hash_match) = client
            .verify_remote_file(&local, "/r/file.mp3", false, "")
            .await
            .unwrap();

        assert!(!size_match);
    }

    #[tokio::test]
    async fn verify_remote_file_recomputes_hash_or_uses_provided_hash() {
        let (client, fs) = connected_client();
        fs.lock().unwrap().insert_file("/r/file.mp3", b"abcd");

        let (_dir, local) = temp_file("file.mp3", b"abcd");
        let (size_match, hash_match) = client
            .verify_remote_file(&local, "/r/file.mp3", true, "")
            .await
            .unwrap();
        assert!(size_match && hash_match);

        let (_size_match, hash_match) = client
            .verify_remote_file(&local, "/r/file.mp3", true, &"0".repeat(64))
            .await
            .unwrap();
        assert!(!hash_match, "wrong provided local hash must mismatch");
    }

    // ---------------------------------------------------------------------------
    // Ported legacy test: TestCheckRemoteFileStatus
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn check_remote_file_status_remote_exists() {
        let (mut client, fs) = connected_client();
        fs.lock().unwrap().insert_file("/remote/Ch/f.mp3", b"x");
        client.prepare_channel_dir("Ch").await.unwrap();

        let (_dir, local) = temp_file("f.mp3", b"x");
        let (ok, msg) = client
            .check_remote_file_status(&local, false, "")
            .await
            .unwrap();

        assert!(ok, "unexpected message: {msg}");
        assert!(msg.contains("verified=True"), "unexpected message: {msg}");
    }

    #[tokio::test]
    async fn check_remote_file_status_remote_missing() {
        let (mut client, fs) = connected_client();
        fs.lock().unwrap().insert_file("/remote/Ch/other.mp3", b"x");
        client.prepare_channel_dir("Ch").await.unwrap();

        let (_dir, local) = temp_file("f.mp3", b"x");
        let (ok, msg) = client
            .check_remote_file_status(&local, false, "")
            .await
            .unwrap();

        assert!(!ok);
        assert!(msg.contains("remote_missing"), "unexpected message: {msg}");
    }

    #[tokio::test]
    async fn check_remote_file_status_disabled() {
        let config = SftpConfig {
            enabled: false,
            ..settings()
        };
        let mut client = SftpClient::new(config);
        let (ok, msg) = client
            .check_remote_file_status(Path::new("/f.mp3"), false, "")
            .await
            .unwrap();
        assert!(!ok);
        assert!(msg.contains("выключен"), "unexpected message: {msg}");
    }

    // ---------------------------------------------------------------------------
    // Ported legacy test: TestSha256Local
    // ---------------------------------------------------------------------------

    #[test]
    fn sha256_local_computes_digest() {
        let (_dir, path) = temp_file("data.bin", b"abc");
        let result = SftpClient::sha256_local(&path).unwrap();
        assert_eq!(result.len(), 64);
        assert_eq!(
            result,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    // ---------------------------------------------------------------------------
    // delete / list / stat helpers
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn delete_removes_remote_file() {
        let (client, fs) = connected_client();
        fs.lock().unwrap().insert_file("/remote/Ch/f.mp3", b"x");

        client.delete("/remote/Ch/f.mp3").await.unwrap();
        assert!(!fs.lock().unwrap().files.contains_key("/remote/Ch/f.mp3"));

        // Deleting a missing remote file is a no-op.
        client.delete("/remote/Ch/missing.mp3").await.unwrap();
    }

    #[tokio::test]
    async fn delete_not_connected_is_an_error() {
        let client = SftpClient::new(settings());
        let err = client.delete("/remote/f.mp3").await.unwrap_err();
        assert!(
            err.to_string().contains("not connected"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn list_returns_directory_entries() {
        let (client, fs) = connected_client();
        {
            let mut guard = fs.lock().unwrap();
            guard.dirs.insert("/remote/Ch".to_string());
            guard.insert_file("/remote/Ch/a.mp3", b"a");
            guard.insert_file("/remote/Ch/b.mp3", b"b");
        }

        let mut names = client.list("/remote/Ch").await.unwrap();
        names.sort();
        assert_eq!(names, vec!["a.mp3".to_string(), "b.mp3".to_string()]);
    }

    #[tokio::test]
    async fn stat_returns_remote_metadata() {
        let (client, fs) = connected_client();
        fs.lock().unwrap().insert_file("/remote/Ch/a.mp3", b"abc");

        let stat = client.stat("/remote/Ch/a.mp3").await.unwrap();
        assert_eq!(
            stat,
            RemoteStat {
                size: 3,
                is_dir: false
            }
        );

        let missing = client.stat("/remote/Ch/nope.mp3").await.unwrap_err();
        assert!(matches!(missing, SftpError::NotFound(_)));
    }

    // ---------------------------------------------------------------------------
    // Host key policy / defaults documentation tests
    // ---------------------------------------------------------------------------

    #[test]
    fn defaults_match_legacy_behavior() {
        let config = SftpConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.port, 22);
        assert_eq!(config.remote_dir, "/uploads");
        // Legacy `load_system_host_keys` + `AutoAddPolicy`: unknown hosts accepted
        // and recorded into known_hosts.
        assert_eq!(config.host_key_mode, HostKeyMode::AcceptNew);
        assert_eq!(config.connect_timeout, Duration::from_secs(12));
        assert!(config.key_path.is_none());
    }
}
