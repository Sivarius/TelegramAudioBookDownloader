//! Tests for the upload orchestrator (`src/orchestrator.rs`, plan task T5.8).
//!
//! The orchestrator picks the transport from settings (legacy
//! `_build_remote_sync` precedence), derives the remote channel folder from
//! the local file path (legacy `downloader_upload.py`), runs a single upload
//! through a [`UploadBackend`], and only deletes the local file when the
//! matching `cleanup_local_after_*` flag is set and the upload succeeded.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use tgab_config::{FtpsConfig, ProxyConfig, Settings, SftpConfig as SettingsSftpConfig};
use tgab_upload::ftps::FtpsError;
use tgab_upload::orchestrator::{
    BackendFactory, BackendOutcome, FtpsBackend, SftpBackend, TransportKind, UploadBackend,
    UploadError, UploadOrchestrator, UploadRequest, parse_remote_path, resolve_transport,
    select_transport,
};
use tgab_upload::sftp::{
    HostKeyMode, ProgressCallback, RemoteStat, SftpClient, SftpConfig, SftpConnector, SftpError,
    SftpTransport,
};

// The module name makes every test match the plan's `cargo test -p tgab-upload orchestrator` filter.
mod orchestrator {
    use super::*;

    // ---------------------------------------------------------------------------
    // Settings fixtures (mirror legacy `test_downloader_upload._make_settings`)
    // ---------------------------------------------------------------------------

    fn base_settings() -> Settings {
        Settings {
            api_id: Some(1),
            api_hash: Some("h".to_string()),
            channel_id: Some("@ch".to_string()),
            download_dir: PathBuf::from("/tmp"),
            session_path: PathBuf::from("/tmp/s.session"),
            startup_scan_limit: 200,
            download_concurrency: 1,
            proxy: ProxyConfig::None,
            sftp: None,
            ftps: None,
            cleanup_local_after_sftp: false,
            cleanup_local_after_ftps: false,
            ftps_verify_hash: true,
            auto_check_interval_secs: 7200,
            app_host: "127.0.0.1".to_string(),
            app_port: 8080,
            open_browser: false,
            log_level: "info".to_string(),
        }
    }

    fn settings_sftp() -> SettingsSftpConfig {
        SettingsSftpConfig {
            host: "sftp.example".to_string(),
            port: 22,
            username: "user".to_string(),
            password: "pass".to_string(),
            remote_dir: "/uploads".to_string(),
        }
    }

    /// Legacy `_make_settings()` defaults: `use_sftp=False, use_ftps=True`.
    fn settings_ftps() -> FtpsConfig {
        FtpsConfig {
            host: "ftps.example".to_string(),
            port: 21,
            username: "user".to_string(),
            password: "pass".to_string(),
            remote_dir: "/base".to_string(),
            encoding: "utf-8".to_string(),
            verify_tls: false,
            passive_mode: true,
            security_mode: "explicit".to_string(),
            upload_concurrency: 1,
        }
    }

    fn local_file(folder: &str, name: &str, data: &[u8]) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let channel = dir.path().join(folder);
        fs::create_dir_all(&channel).unwrap();
        let path = channel.join(name);
        fs::write(&path, data).unwrap();
        (dir, path)
    }

    fn request(local_path: &Path, transport: TransportKind) -> UploadRequest {
        UploadRequest {
            channel_id: 123,
            message_id: 456,
            local_path: local_path.to_path_buf(),
            transport,
        }
    }

    // ---------------------------------------------------------------------------
    // Fake orchestrator backend
    // ---------------------------------------------------------------------------

    struct FakeBackendState {
        created: Vec<TransportKind>,
        uploads: Vec<(TransportKind, String)>,
        result: Result<BackendOutcome, String>,
    }

    struct FakeBackend {
        kind: TransportKind,
        state: Arc<Mutex<FakeBackendState>>,
    }

    #[async_trait]
    impl UploadBackend for FakeBackend {
        fn transport(&self) -> TransportKind {
            self.kind
        }

        async fn upload(
            &mut self,
            channel_folder: &str,
            _local_path: &Path,
        ) -> Result<BackendOutcome, UploadError> {
            let mut state = self.state.lock().unwrap();
            state.uploads.push((self.kind, channel_folder.to_string()));
            match &state.result {
                Ok(outcome) => Ok(outcome.clone()),
                Err(message) => Err(UploadError::Backend(message.clone())),
            }
        }
    }

    fn fake_orchestrator(
        settings: Settings,
        result: Result<BackendOutcome, String>,
    ) -> (UploadOrchestrator, Arc<Mutex<FakeBackendState>>) {
        let state = Arc::new(Mutex::new(FakeBackendState {
            created: Vec::new(),
            uploads: Vec::new(),
            result,
        }));
        let captured = Arc::clone(&state);
        let factory: BackendFactory = Arc::new(move |kind| {
            captured.lock().unwrap().created.push(kind);
            let backend_state = Arc::clone(&captured);
            Ok(Box::new(FakeBackend {
                kind,
                state: backend_state,
            }) as Box<dyn UploadBackend>)
        });
        (UploadOrchestrator::with_factory(settings, factory), state)
    }

    fn uploaded_outcome(remote_path: &str, remote_channel_dir: &str) -> BackendOutcome {
        BackendOutcome {
            uploaded: true,
            info: format!(
                "uploaded; remote={remote_path}; size_match=True; hash_match=True; verified=True"
            ),
            remote_channel_dir: remote_channel_dir.to_string(),
        }
    }

    // ---------------------------------------------------------------------------
    // Transport selection (legacy `_build_remote_sync` parity)
    // ---------------------------------------------------------------------------

    #[test]
    fn ftps_selected_when_only_ftps_enabled() {
        let mut settings = base_settings();
        settings.ftps = Some(settings_ftps());
        assert_eq!(select_transport(&settings), Some(TransportKind::Ftps));
    }

    #[test]
    fn sftp_selected_when_only_sftp_enabled() {
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        assert_eq!(select_transport(&settings), Some(TransportKind::Sftp));
    }

    #[test]
    fn sftp_takes_precedence_when_both_enabled() {
        // Legacy `_build_remote_sync`: `if settings.use_sftp: return SFTPSync`
        // runs before the FTPS branch.
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        settings.ftps = Some(settings_ftps());
        assert_eq!(select_transport(&settings), Some(TransportKind::Sftp));
    }

    #[test]
    fn no_transport_selected_when_neither_enabled() {
        assert_eq!(select_transport(&base_settings()), None);
    }

    #[test]
    fn resolve_transport_honors_request_when_enabled() {
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        settings.ftps = Some(settings_ftps());
        assert_eq!(
            resolve_transport(&settings, TransportKind::Ftps).unwrap(),
            TransportKind::Ftps
        );
        assert_eq!(
            resolve_transport(&settings, TransportKind::Sftp).unwrap(),
            TransportKind::Sftp
        );
    }

    #[test]
    fn resolve_transport_falls_back_to_enabled_transport() {
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        assert_eq!(
            resolve_transport(&settings, TransportKind::Ftps).unwrap(),
            TransportKind::Sftp
        );
    }

    #[test]
    fn resolve_transport_without_settings_is_the_legacy_error() {
        let err = resolve_transport(&base_settings(), TransportKind::Sftp).unwrap_err();
        assert_eq!(err.to_string(), "Включите SFTP или FTPS для загрузки.");
    }

    // ---------------------------------------------------------------------------
    // Upload happy paths and cleanup rules
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn no_transport_enabled_returns_legacy_error_without_creating_backend() {
        let (_dir, path) = local_file("ch", "file1.mp3", b"hello");
        let (orchestrator, state) =
            fake_orchestrator(base_settings(), Ok(uploaded_outcome("/x", "/x")));

        let err = orchestrator
            .upload(request(&path, TransportKind::Sftp))
            .await
            .unwrap_err();

        assert_eq!(err.to_string(), "Включите SFTP или FTPS для загрузки.");
        assert!(state.lock().unwrap().created.is_empty());
        assert!(state.lock().unwrap().uploads.is_empty());
        assert!(path.exists());
    }

    #[tokio::test]
    async fn ftps_path_from_legacy_default_settings_keeps_local_when_cleanup_off() {
        // Python `_make_settings()`: use_sftp=False, use_ftps=True, cleanup False.
        let mut settings = base_settings();
        settings.ftps = Some(settings_ftps());
        let (_dir, path) = local_file("ch", "file1.mp3", b"hello");
        let (orchestrator, state) = fake_orchestrator(
            settings,
            Ok(uploaded_outcome("/base/ch/file1.mp3", "/base/ch")),
        );

        let outcome = orchestrator
            .upload(request(&path, TransportKind::Ftps))
            .await
            .unwrap();

        assert_eq!(outcome.transport, TransportKind::Ftps);
        assert_eq!(outcome.remote_path, "/base/ch/file1.mp3");
        assert_eq!(outcome.channel_id, 123);
        assert_eq!(outcome.message_id, 456);
        assert!(outcome.uploaded);
        assert!(!outcome.deleted_local);
        assert!(path.exists());
        assert_eq!(state.lock().unwrap().created, vec![TransportKind::Ftps]);
        assert_eq!(
            state.lock().unwrap().uploads,
            vec![(TransportKind::Ftps, "ch".to_string())]
        );
    }

    #[tokio::test]
    async fn sftp_cleanup_true_deletes_local_on_success() {
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        settings.cleanup_local_after_sftp = true;
        let (_dir, path) = local_file("ch", "file1.mp3", b"hello");
        let (orchestrator, state) = fake_orchestrator(
            settings,
            Ok(uploaded_outcome("/remote/ch/file1.mp3", "/remote/ch")),
        );

        let outcome = orchestrator
            .upload(request(&path, TransportKind::Sftp))
            .await
            .unwrap();

        assert_eq!(outcome.transport, TransportKind::Sftp);
        assert_eq!(outcome.remote_path, "/remote/ch/file1.mp3");
        assert!(outcome.uploaded);
        assert!(outcome.deleted_local);
        assert!(!path.exists(), "local file must be removed after cleanup");
        assert_eq!(
            state.lock().unwrap().uploads,
            vec![(TransportKind::Sftp, "ch".to_string())]
        );
    }

    #[tokio::test]
    async fn sftp_cleanup_false_keeps_local() {
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        settings.cleanup_local_after_sftp = false;
        let (_dir, path) = local_file("My Channel", "book.mp3", b"hello");
        let (orchestrator, _state) = fake_orchestrator(
            settings,
            Ok(uploaded_outcome(
                "/uploads/My Channel/book.mp3",
                "/uploads/My Channel",
            )),
        );

        let outcome = orchestrator
            .upload(request(&path, TransportKind::Sftp))
            .await
            .unwrap();

        assert!(!outcome.deleted_local);
        assert!(path.exists(), "local file must remain with cleanup off");
        assert_eq!(outcome.remote_path, "/uploads/My Channel/book.mp3");
    }

    #[tokio::test]
    async fn ftps_cleanup_true_deletes_local_on_success() {
        let mut settings = base_settings();
        settings.ftps = Some(settings_ftps());
        settings.cleanup_local_after_ftps = true;
        let (_dir, path) = local_file("ch", "file1.mp3", b"hello");
        let (orchestrator, _state) = fake_orchestrator(
            settings,
            Ok(uploaded_outcome("/base/ch/file1.mp3", "/base/ch")),
        );

        let outcome = orchestrator
            .upload(request(&path, TransportKind::Ftps))
            .await
            .unwrap();

        assert!(outcome.deleted_local);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn cleanup_flag_of_the_other_transport_is_ignored() {
        // Only FTPS is enabled, so cleanup_local_after_sftp must not delete.
        let mut settings = base_settings();
        settings.ftps = Some(settings_ftps());
        settings.cleanup_local_after_sftp = true;
        settings.cleanup_local_after_ftps = false;
        let (_dir, path) = local_file("ch", "file1.mp3", b"hello");
        let (orchestrator, _state) = fake_orchestrator(
            settings,
            Ok(uploaded_outcome("/base/ch/file1.mp3", "/base/ch")),
        );

        let outcome = orchestrator
            .upload(request(&path, TransportKind::Ftps))
            .await
            .unwrap();

        assert_eq!(outcome.transport, TransportKind::Ftps);
        assert!(!outcome.deleted_local);
        assert!(path.exists());
    }

    #[tokio::test]
    async fn already_uploaded_skip_still_honors_cleanup() {
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        settings.cleanup_local_after_sftp = true;
        let (_dir, path) = local_file("ch", "file1.mp3", b"hello");
        let (orchestrator, _state) = fake_orchestrator(
            settings,
            Ok(BackendOutcome {
                uploaded: false,
                info: "already_exists; remote=/remote/ch/file1.mp3; size_match=True; \
                       hash_match=True; verified=True"
                    .to_string(),
                remote_channel_dir: "/remote/ch".to_string(),
            }),
        );

        let outcome = orchestrator
            .upload(request(&path, TransportKind::Sftp))
            .await
            .unwrap();

        assert!(!outcome.uploaded);
        assert!(outcome.deleted_local);
        assert!(!path.exists());
        assert_eq!(outcome.remote_path, "/remote/ch/file1.mp3");
    }

    #[tokio::test]
    async fn soft_refusal_keeps_local_and_reports_no_remote_path() {
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        settings.cleanup_local_after_sftp = true;
        let (_dir, path) = local_file("ch", "file1.mp3", b"hello");
        let (orchestrator, _state) = fake_orchestrator(
            settings,
            Ok(BackendOutcome {
                uploaded: false,
                info: "SFTP выключен.".to_string(),
                remote_channel_dir: String::new(),
            }),
        );

        let outcome = orchestrator
            .upload(request(&path, TransportKind::Sftp))
            .await
            .unwrap();

        assert!(!outcome.uploaded);
        assert!(!outcome.deleted_local);
        assert!(path.exists());
        assert_eq!(outcome.remote_path, "");
    }

    #[tokio::test]
    async fn failure_keeps_local_and_returns_error() {
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        settings.cleanup_local_after_sftp = true;
        settings.cleanup_local_after_ftps = true;
        let (_dir, path) = local_file("ch", "file1.mp3", b"hello");
        let (orchestrator, _state) =
            fake_orchestrator(settings, Err("upload exploded".to_string()));

        let err = orchestrator
            .upload(request(&path, TransportKind::Sftp))
            .await
            .unwrap_err();

        assert!(
            err.to_string().contains("upload exploded"),
            "unexpected error: {err}"
        );
        assert!(
            path.exists(),
            "failed upload must never delete the local file"
        );
    }

    #[tokio::test]
    async fn missing_local_file_is_an_error_and_creates_no_backend() {
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        settings.cleanup_local_after_sftp = true;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ch").join("file1.mp3");
        let (orchestrator, state) = fake_orchestrator(settings, Ok(uploaded_outcome("/x", "/x")));

        let err = orchestrator
            .upload(request(&path, TransportKind::Sftp))
            .await
            .unwrap_err();

        assert!(
            matches!(err, UploadError::LocalFileMissing(_)),
            "got: {err}"
        );
        assert!(state.lock().unwrap().created.is_empty());
        assert!(state.lock().unwrap().uploads.is_empty());
    }

    #[tokio::test]
    async fn remote_path_falls_back_to_channel_dir_and_file_name() {
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        let (_dir, path) = local_file("ch", "file1.mp3", b"hello");
        let (orchestrator, _state) = fake_orchestrator(
            settings,
            Ok(BackendOutcome {
                uploaded: true,
                info: "uploaded; verified=true".to_string(),
                remote_channel_dir: "/remote/ch".to_string(),
            }),
        );

        let outcome = orchestrator
            .upload(request(&path, TransportKind::Sftp))
            .await
            .unwrap();

        assert_eq!(outcome.remote_path, "/remote/ch/file1.mp3");
    }

    #[test]
    fn parse_remote_path_reads_the_legacy_info_marker() {
        assert_eq!(
            parse_remote_path("uploaded; remote=/base/ch/file 1.mp3; size_match=True"),
            Some("/base/ch/file 1.mp3".to_string())
        );
        assert_eq!(parse_remote_path("remote=/x/y;"), Some("/x/y".to_string()));
        assert_eq!(parse_remote_path("already_exists; verified=True"), None);
        assert_eq!(parse_remote_path(""), None);
    }

    // ---------------------------------------------------------------------------
    // Default factory config mapping (no network: validation fails first)
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn default_factory_maps_sftp_settings_and_validates_config() {
        let mut settings = base_settings();
        settings.sftp = Some(SettingsSftpConfig {
            host: String::new(),
            ..settings_sftp()
        });
        let (_dir, path) = local_file("ch", "file1.mp3", b"hello");
        let orchestrator = UploadOrchestrator::new(settings);

        let err = orchestrator
            .upload(request(&path, TransportKind::Sftp))
            .await
            .unwrap_err();

        assert!(
            matches!(err, UploadError::Sftp(SftpError::InvalidConfig(_))),
            "got: {err}"
        );
        assert!(err.to_string().contains("host/username"), "got: {err}");
        assert!(path.exists());
    }

    #[tokio::test]
    async fn default_factory_maps_ftps_settings_and_validates_config() {
        let mut settings = base_settings();
        settings.ftps = Some(FtpsConfig {
            host: String::new(),
            ..settings_ftps()
        });
        let (_dir, path) = local_file("ch", "file1.mp3", b"hello");
        let orchestrator = UploadOrchestrator::new(settings);

        let err = orchestrator
            .upload(request(&path, TransportKind::Ftps))
            .await
            .unwrap_err();

        assert!(
            matches!(err, UploadError::Ftps(FtpsError::InvalidConfig(_))),
            "got: {err}"
        );
        assert!(err.to_string().contains("host/username"), "got: {err}");
        assert!(path.exists());
    }

    // ---------------------------------------------------------------------------
    // Real SFTP backend driven through a fake SftpTransport
    // ---------------------------------------------------------------------------

    #[derive(Default)]
    struct FakeSftpState {
        dirs: BTreeSet<String>,
        files: BTreeMap<String, Vec<u8>>,
        uploads: usize,
        mangle_uploads: bool,
    }

    #[derive(Clone)]
    struct FakeSftpTransport {
        state: Arc<Mutex<FakeSftpState>>,
    }

    fn split_parent(path: &str) -> (String, String) {
        let trimmed = path.trim_end_matches('/');
        match trimmed.rfind('/') {
            Some(0) => ("/".to_string(), trimmed[1..].to_string()),
            Some(idx) => (trimmed[..idx].to_string(), trimmed[idx + 1..].to_string()),
            None => (String::new(), trimmed.to_string()),
        }
    }

    #[async_trait]
    impl SftpTransport for FakeSftpTransport {
        async fn mkdir(&self, path: &str) -> Result<(), SftpError> {
            self.state.lock().unwrap().dirs.insert(path.to_string());
            Ok(())
        }

        async fn stat(&self, path: &str) -> Result<RemoteStat, SftpError> {
            let state = self.state.lock().unwrap();
            if state.dirs.contains(path) {
                return Ok(RemoteStat {
                    size: 0,
                    is_dir: true,
                });
            }
            match state.files.get(path) {
                Some(data) => Ok(RemoteStat {
                    size: data.len() as u64,
                    is_dir: false,
                }),
                None => Err(SftpError::NotFound(format!("no such file: {path}"))),
            }
        }

        async fn list_dir(&self, path: &str) -> Result<Vec<String>, SftpError> {
            let state = self.state.lock().unwrap();
            if !state.dirs.contains(path) && path != "/" {
                return Err(SftpError::NotFound(format!("no such dir: {path}")));
            }
            let mut names = BTreeSet::new();
            for entry in state.files.keys().chain(state.dirs.iter()) {
                if entry == path {
                    continue;
                }
                let (parent, name) = split_parent(entry);
                if parent == path && !name.is_empty() {
                    names.insert(name);
                }
            }
            Ok(names.into_iter().collect())
        }

        async fn upload_file(
            &self,
            local_path: &Path,
            remote_path: &str,
            _progress: Option<&ProgressCallback>,
        ) -> Result<(), SftpError> {
            let mut data = fs::read(local_path)
                .map_err(|err| SftpError::Io(format!("{}: {err}", local_path.display())))?;
            let mut state = self.state.lock().unwrap();
            state.uploads += 1;
            if state.mangle_uploads && !data.is_empty() {
                data[0] ^= 0xff;
            }
            state.files.insert(remote_path.to_string(), data);
            Ok(())
        }

        async fn sha256_file(&self, remote_path: &str) -> Result<String, SftpError> {
            let state = self.state.lock().unwrap();
            let data = state
                .files
                .get(remote_path)
                .ok_or_else(|| SftpError::NotFound(remote_path.to_string()))?;
            let digest = Sha256::digest(data);
            Ok(format!("{digest:x}"))
        }

        async fn rename(&self, from: &str, to: &str) -> Result<(), SftpError> {
            let mut state = self.state.lock().unwrap();
            let data = state
                .files
                .remove(from)
                .ok_or_else(|| SftpError::NotFound(from.to_string()))?;
            state.files.insert(to.to_string(), data);
            Ok(())
        }

        async fn remove_file(&self, path: &str) -> Result<(), SftpError> {
            let mut state = self.state.lock().unwrap();
            match state.files.remove(path) {
                Some(_) => Ok(()),
                None => Err(SftpError::NotFound(path.to_string())),
            }
        }
    }

    type ConnectResult = Result<Box<dyn SftpTransport>, SftpError>;
    type ConnectFuture = Pin<Box<dyn Future<Output = ConnectResult> + Send>>;

    fn sftp_connector(transport: FakeSftpTransport) -> SftpConnector {
        Arc::new(move |_: &SftpConfig| {
            let transport = transport.clone();
            let fut: ConnectFuture =
                Box::pin(async move { Ok(Box::new(transport) as Box<dyn SftpTransport>) });
            fut
        })
    }

    fn sftp_orchestrator(
        settings: Settings,
        transport: FakeSftpTransport,
        verify_hash: bool,
    ) -> UploadOrchestrator {
        let factory: BackendFactory = Arc::new(move |kind| match kind {
            TransportKind::Sftp => {
                let config = SftpConfig {
                    enabled: true,
                    host: "test.host".to_string(),
                    port: 22,
                    username: "user".to_string(),
                    password: "pass".to_string(),
                    remote_dir: "/uploads".to_string(),
                    host_key_mode: HostKeyMode::AcceptNew,
                    ..Default::default()
                };
                let client = SftpClient::with_connector(config, sftp_connector(transport.clone()));
                Ok(Box::new(SftpBackend::new(client, verify_hash)) as Box<dyn UploadBackend>)
            }
            TransportKind::Ftps => Err(UploadError::Backend("unexpected FTPS backend".to_string())),
        });
        UploadOrchestrator::with_factory(settings, factory)
    }

    #[tokio::test]
    async fn sftp_backend_uploads_and_cleans_up_through_real_client() {
        let state = Arc::new(Mutex::new(FakeSftpState::default()));
        let transport = FakeSftpTransport {
            state: Arc::clone(&state),
        };
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        settings.cleanup_local_after_sftp = true;
        let (_dir, path) = local_file("ch", "book.mp3", b"hello sftp");
        let orchestrator = sftp_orchestrator(settings, transport, true);

        let outcome = orchestrator
            .upload(request(&path, TransportKind::Sftp))
            .await
            .unwrap();

        assert_eq!(outcome.remote_path, "/uploads/ch/book.mp3");
        assert!(outcome.uploaded);
        assert!(outcome.deleted_local);
        assert!(!path.exists());

        let state = state.lock().unwrap();
        assert_eq!(state.uploads, 1);
        assert_eq!(
            state.files.get("/uploads/ch/book.mp3").map(Vec::as_slice),
            Some(b"hello sftp".as_slice())
        );
        assert!(
            !state.files.keys().any(|key| key.ends_with(".part")),
            "temp upload must be renamed away"
        );
    }

    #[tokio::test]
    async fn sftp_backend_verify_failure_keeps_local_and_removes_temp() {
        let state = Arc::new(Mutex::new(FakeSftpState {
            mangle_uploads: true,
            ..Default::default()
        }));
        let transport = FakeSftpTransport {
            state: Arc::clone(&state),
        };
        let mut settings = base_settings();
        settings.sftp = Some(settings_sftp());
        settings.cleanup_local_after_sftp = true;
        let (_dir, path) = local_file("ch", "book.mp3", b"hello sftp");
        let orchestrator = sftp_orchestrator(settings, transport, true);

        let err = orchestrator
            .upload(request(&path, TransportKind::Sftp))
            .await
            .unwrap_err();

        assert!(
            matches!(err, UploadError::Sftp(SftpError::VerifyFailed(_))),
            "got: {err}"
        );
        assert!(
            path.exists(),
            "failed verification must keep the local file"
        );
        let state = state.lock().unwrap();
        assert!(state.files.is_empty(), "no remote file may remain");
    }

    // ---------------------------------------------------------------------------
    // Send-ness checks for spawning from the app workers
    // ---------------------------------------------------------------------------

    fn assert_send<T: Send>() {}

    #[test]
    fn backends_and_orchestrator_are_send() {
        assert_send::<UploadOrchestrator>();
        assert_send::<SftpBackend>();
        assert_send::<FtpsBackend>();
    }

    #[test]
    fn upload_future_is_send() {
        fn assert_send_future<F: Future + Send>(_: F) {}

        let (orchestrator, _state) = fake_orchestrator(base_settings(), Err("unused".to_string()));
        let request = UploadRequest {
            channel_id: 1,
            message_id: 2,
            local_path: PathBuf::from("/tmp/ch/file.mp3"),
            transport: TransportKind::Sftp,
        };
        assert_send_future(orchestrator.upload(request));
    }
}
