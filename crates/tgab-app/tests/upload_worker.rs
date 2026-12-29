//! Upload worker tests (T6.4): an upload job goes through
//! `tgab_upload::orchestrator` using the channel's effective settings, records
//! `remote_uploads`, applies the cleanup result, updates the legacy upload
//! status fields and emits progress/state events.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tempfile::TempDir;
use tgab_app::state::{AppState, Event, ProgressItem, UploadJob};
use tgab_app::upload_worker::{OrchestratorFactory, UploadJobOutcome, UploadWorker};
use tgab_config::settings::{FtpsConfig, ProxyConfig, Settings, SftpConfig};
use tgab_store::db::Db;
use tgab_store::preferences_repo::{PreferenceFlags, PreferencesRepo};
use tgab_store::remote_uploads_repo::RemoteUploadsRepo;
use tgab_store::test_support::TestDb;
use tgab_upload::orchestrator::{
    BackendFactory, BackendOutcome, TransportKind, UploadBackend, UploadError, UploadOrchestrator,
};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

mod upload_worker {
    use super::*;

    /// What the fake upload backend does for one file (keyed by file name).
    #[derive(Clone)]
    enum FakeReply {
        Uploaded,
        AlreadyExists,
        Error(String),
        Pending,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct UploadCall {
        transport: TransportKind,
        channel_folder: String,
        file_name: String,
        local_path: PathBuf,
    }

    struct FakeUploader {
        results: Mutex<HashMap<String, FakeReply>>,
        calls: Mutex<Vec<UploadCall>>,
        gate: Mutex<Option<Arc<Semaphore>>>,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
    }

    impl FakeUploader {
        fn new() -> Self {
            Self {
                results: Mutex::new(HashMap::new()),
                calls: Mutex::new(Vec::new()),
                gate: Mutex::new(None),
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
            }
        }

        fn set_reply(&self, file_name: &str, reply: FakeReply) {
            self.results
                .lock()
                .unwrap()
                .insert(file_name.to_string(), reply);
        }

        fn set_gate(&self, gate: Arc<Semaphore>) {
            *self.gate.lock().unwrap() = Some(gate);
        }

        fn in_flight(&self) -> usize {
            self.in_flight.load(Ordering::SeqCst)
        }

        fn max_in_flight(&self) -> usize {
            self.max_in_flight.load(Ordering::SeqCst)
        }

        fn calls(&self) -> Vec<UploadCall> {
            self.calls.lock().unwrap().clone()
        }
    }

    struct InFlightGuard<'a>(&'a AtomicUsize);

    impl Drop for InFlightGuard<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    struct FakeBackend {
        transport: TransportKind,
        uploader: Arc<FakeUploader>,
    }

    #[async_trait]
    impl UploadBackend for FakeBackend {
        fn transport(&self) -> TransportKind {
            self.transport
        }

        async fn upload(
            &mut self,
            channel_folder: &str,
            local_path: &Path,
        ) -> Result<BackendOutcome, UploadError> {
            let file_name = local_path
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_default();
            self.uploader.calls.lock().unwrap().push(UploadCall {
                transport: self.transport,
                channel_folder: channel_folder.to_string(),
                file_name: file_name.clone(),
                local_path: local_path.to_path_buf(),
            });
            let current = self.uploader.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.uploader
                .max_in_flight
                .fetch_max(current, Ordering::SeqCst);
            let _guard = InFlightGuard(&self.uploader.in_flight);
            let gate = self.uploader.gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                let _permit = gate.acquire().await.expect("fake upload gate stays open");
            }

            let reply = self
                .uploader
                .results
                .lock()
                .unwrap()
                .get(&file_name)
                .cloned()
                .unwrap_or(FakeReply::Uploaded);
            let remote_channel_dir = format!("/remote/{channel_folder}");
            let remote = format!("{remote_channel_dir}/{file_name}");
            match reply {
                FakeReply::Uploaded => Ok(BackendOutcome {
                    uploaded: true,
                    info: format!("uploaded; remote={remote}"),
                    remote_channel_dir,
                }),
                FakeReply::AlreadyExists => Ok(BackendOutcome {
                    uploaded: false,
                    info: format!("already_exists; remote={remote}"),
                    remote_channel_dir,
                }),
                FakeReply::Error(msg) => Err(UploadError::Backend(msg)),
                FakeReply::Pending => {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    Ok(BackendOutcome {
                        uploaded: true,
                        info: format!("uploaded; remote={remote}"),
                        remote_channel_dir,
                    })
                }
            }
        }
    }

    fn sftp_config() -> SftpConfig {
        SftpConfig {
            host: "sftp.example.com".to_string(),
            port: 22,
            username: "user".to_string(),
            password: "secret".to_string(),
            remote_dir: "/uploads".to_string(),
        }
    }

    fn ftps_config(upload_concurrency: u32) -> FtpsConfig {
        FtpsConfig {
            host: "ftps.example.com".to_string(),
            port: 21,
            username: "user".to_string(),
            password: "secret".to_string(),
            remote_dir: "/uploads".to_string(),
            encoding: "auto".to_string(),
            verify_tls: true,
            passive_mode: true,
            security_mode: "explicit".to_string(),
            upload_concurrency,
        }
    }

    fn base_settings(download_dir: &Path) -> Settings {
        Settings {
            api_id: None,
            api_hash: None,
            channel_id: None,
            download_dir: download_dir.to_path_buf(),
            session_path: download_dir.join("telegram.session"),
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

    fn flags(auto_sftp: bool, auto_ftps: bool, cleanup_local: bool) -> PreferenceFlags {
        PreferenceFlags {
            check_new: false,
            auto_download: true,
            auto_sftp,
            auto_ftps,
            cleanup_local,
        }
    }

    fn worker(
        db: &Db,
        state: &Arc<AppState>,
        settings: Settings,
        uploader: &Arc<FakeUploader>,
    ) -> Arc<UploadWorker> {
        let uploader = Arc::clone(uploader);
        let factory: OrchestratorFactory = Arc::new(move |settings| {
            let uploader = Arc::clone(&uploader);
            let backend_factory: BackendFactory = Arc::new(move |kind| {
                Ok(Box::new(FakeBackend {
                    transport: kind,
                    uploader: Arc::clone(&uploader),
                }) as Box<dyn UploadBackend>)
            });
            UploadOrchestrator::with_factory(settings, backend_factory)
        });
        Arc::new(UploadWorker::with_orchestrator_factory(
            db.clone(),
            state.clone(),
            settings,
            factory,
        ))
    }

    fn write_file(dir: &Path, folder: &str, name: &str, bytes: &[u8]) -> PathBuf {
        let path = dir.join(folder).join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, bytes).unwrap();
        path
    }

    async fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + timeout;
        while !cond() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "condition not reached within {timeout:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn upload_job_records_remote_upload_updates_status_and_emits_events() {
        let test_db = TestDb::new().await;
        PreferencesRepo::new(test_db.db())
            .upsert_pref("@book", -1_001, "Book", flags(true, false, false))
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let local_path = write_file(temp.path(), "Book", "a.mp3", b"hello world!");
        let uploader = Arc::new(FakeUploader::new());
        let state = Arc::new(AppState::new());
        let mut events = state.subscribe();

        let mut settings = base_settings(temp.path());
        settings.sftp = Some(sftp_config());
        let worker = worker(test_db.db(), &state, settings, &uploader);

        let report = worker
            .clone()
            .process_batch(vec![UploadJob {
                channel_id: -1_001,
                message_id: 10,
                local_path: local_path.clone(),
            }])
            .await;

        assert_eq!(report.processed(), 1);
        assert_eq!(report.uploaded(), 1);
        assert_eq!(report.skipped(), 0);
        assert_eq!(report.failed(), 0);
        assert_eq!(report.cancelled(), 0);
        assert_eq!(report.cleaned(), 0);
        assert_eq!(
            report.outcomes[0],
            UploadJobOutcome::Uploaded {
                transport: TransportKind::Sftp,
                remote_path: "/remote/Book/a.mp3".to_string(),
                deleted_local: false,
            }
        );

        // The fake backend received the channel folder derived from the local path.
        let calls = uploader.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].transport, TransportKind::Sftp);
        assert_eq!(calls[0].channel_folder, "Book");
        assert_eq!(calls[0].file_name, "a.mp3");
        assert_eq!(calls[0].local_path, local_path);

        // remote_uploads row recorded under the transport label.
        let uploads = RemoteUploadsRepo::new(test_db.db());
        assert!(uploads.exists(-1_001, 10, Some("SFTP")).await.unwrap());
        let rows = uploads.list(-1_001).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].message_id, 10);
        assert_eq!(rows[0].transport, "SFTP");
        assert_eq!(rows[0].remote_path.as_deref(), Some("/remote/Book/a.mp3"));

        // cleanup_local=false: local file kept.
        assert!(local_path.is_file());

        let status = state.status();
        assert_eq!(status.sftp_uploaded, 1);
        assert_eq!(status.sftp_skipped, 0);
        assert_eq!(status.sftp_failed, 0);
        assert_eq!(status.message, "SFTP загружен: message_id=10");
        assert_eq!(status.upload_progress_percent, 100);
        assert_eq!(status.upload_progress_received, 12);
        assert_eq!(status.upload_progress_total, 12);
        assert_eq!(status.upload_progress_eta_sec, 0.0);
        let item = status
            .upload_file_progresses
            .get("upload:a.mp3")
            .expect("upload progress item");
        assert_eq!(item.state.as_deref(), Some("done"));
        assert_eq!(item.percent, Some(100));
        assert_eq!(item.received, Some(12));
        assert_eq!(item.total, Some(12));
        assert_eq!(
            item.file_path.as_deref(),
            Some(&*local_path.to_string_lossy())
        );

        // Events: uploading progress, uploaded/final done progress, state snapshot.
        let mut progress_items: Vec<ProgressItem> = Vec::new();
        let mut saw_uploaded_state = false;
        while let Ok(event) = events.try_recv() {
            match event {
                Event::Progress { id, item } => {
                    if id == "upload:a.mp3" {
                        progress_items.push(item);
                    }
                }
                Event::State { status } => {
                    if status.sftp_uploaded == 1 {
                        saw_uploaded_state = true;
                    }
                }
                Event::Log { .. } => {}
            }
        }
        assert!(
            progress_items
                .iter()
                .any(|item| item.state.as_deref() == Some("uploading")),
            "expected an uploading progress event, got {progress_items:?}"
        );
        assert!(
            progress_items
                .iter()
                .any(|item| item.state.as_deref() == Some("uploaded")),
            "expected an uploaded progress event, got {progress_items:?}"
        );
        assert!(
            progress_items
                .iter()
                .any(|item| item.state.as_deref() == Some("done")),
            "expected a done progress event, got {progress_items:?}"
        );
        assert!(saw_uploaded_state, "expected state with sftp_uploaded=1");
    }

    #[tokio::test]
    async fn cleanup_local_deletes_uploaded_file_and_failure_keeps_file() {
        let test_db = TestDb::new().await;
        PreferencesRepo::new(test_db.db())
            .upsert_pref("@book", -1_001, "Book", flags(true, false, true))
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let good = write_file(temp.path(), "Book", "good.mp3", b"good bytes");
        let bad = write_file(temp.path(), "Book", "bad.mp3", b"bad bytes");
        let uploader = Arc::new(FakeUploader::new());
        uploader.set_reply("bad.mp3", FakeReply::Error("connection reset".to_string()));

        let state = Arc::new(AppState::new());
        let mut settings = base_settings(temp.path());
        settings.sftp = Some(sftp_config());
        let worker = worker(test_db.db(), &state, settings, &uploader);

        let report = worker
            .clone()
            .process_batch(vec![
                UploadJob {
                    channel_id: -1_001,
                    message_id: 11,
                    local_path: good.clone(),
                },
                UploadJob {
                    channel_id: -1_001,
                    message_id: 12,
                    local_path: bad.clone(),
                },
            ])
            .await;

        assert_eq!(report.processed(), 2);
        assert_eq!(report.uploaded(), 1);
        assert_eq!(report.failed(), 1);
        assert_eq!(report.cleaned(), 1);
        assert_eq!(
            report.outcomes[0],
            UploadJobOutcome::Uploaded {
                transport: TransportKind::Sftp,
                remote_path: "/remote/Book/good.mp3".to_string(),
                deleted_local: true,
            }
        );
        assert_eq!(
            report.outcomes[1],
            UploadJobOutcome::Failed {
                error: "upload failed: connection reset".to_string(),
            }
        );

        // Verified upload + channel cleanup_local → local file removed.
        assert!(!good.exists(), "uploaded file must be deleted by cleanup");
        // Failure leaves the local file untouched and records no remote upload.
        assert!(bad.is_file(), "failed upload must keep the local file");

        let uploads = RemoteUploadsRepo::new(test_db.db());
        assert!(uploads.exists(-1_001, 11, Some("SFTP")).await.unwrap());
        assert!(!uploads.exists(-1_001, 12, None).await.unwrap());

        let status = state.status();
        assert_eq!(status.sftp_uploaded, 1);
        assert_eq!(status.sftp_failed, 1);
        assert_eq!(status.sftp_skipped, 0);
        assert_eq!(
            status.message,
            "SFTP ошибка: message_id=12 (upload failed: connection reset)"
        );
        let failed = status
            .upload_file_progresses
            .get("upload:bad.mp3")
            .expect("failed progress item");
        assert_eq!(failed.state.as_deref(), Some("failed"));
        assert_eq!(
            failed.error.as_deref(),
            Some("upload failed: connection reset")
        );
        let done = status
            .upload_file_progresses
            .get("upload:good.mp3")
            .expect("done progress item");
        assert_eq!(done.state.as_deref(), Some("done"));
    }

    #[tokio::test]
    async fn already_exists_upload_is_recorded_as_skipped_and_cleaned_when_requested() {
        let test_db = TestDb::new().await;
        PreferencesRepo::new(test_db.db())
            .upsert_pref("@book", -1_001, "Book", flags(true, false, true))
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let local_path = write_file(temp.path(), "Book", "a.mp3", b"same bytes");
        let uploader = Arc::new(FakeUploader::new());
        uploader.set_reply("a.mp3", FakeReply::AlreadyExists);

        let state = Arc::new(AppState::new());
        let mut events = state.subscribe();
        let mut settings = base_settings(temp.path());
        settings.sftp = Some(sftp_config());
        let worker = worker(test_db.db(), &state, settings, &uploader);

        let report = worker
            .clone()
            .process_batch(vec![UploadJob {
                channel_id: -1_001,
                message_id: 20,
                local_path: local_path.clone(),
            }])
            .await;

        assert_eq!(report.uploaded(), 0);
        assert_eq!(report.skipped(), 1);
        assert_eq!(report.cleaned(), 1);
        assert_eq!(
            report.outcomes[0],
            UploadJobOutcome::Skipped {
                transport: TransportKind::Sftp,
                remote_path: "/remote/Book/a.mp3".to_string(),
                deleted_local: true,
            }
        );
        // A verified already_exists skip counts as remote and allows cleanup.
        assert!(!local_path.exists());
        let uploads = RemoteUploadsRepo::new(test_db.db());
        let rows = uploads.list(-1_001).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].message_id, 20);
        assert_eq!(rows[0].remote_path.as_deref(), Some("/remote/Book/a.mp3"));

        let status = state.status();
        assert_eq!(status.sftp_uploaded, 0);
        assert_eq!(status.sftp_skipped, 1);
        assert_eq!(status.sftp_failed, 0);
        assert_eq!(
            status.message,
            "Локальный файл удален после SFTP: message_id=20"
        );
        assert_eq!(
            status
                .upload_file_progresses
                .get("upload:a.mp3")
                .and_then(|item| item.state.as_deref()),
            Some("done")
        );

        let mut saw_skipped_progress = false;
        while let Ok(event) = events.try_recv() {
            if let Event::Progress { id, item } = event
                && id == "upload:a.mp3"
                && item.state.as_deref() == Some("skipped")
            {
                saw_skipped_progress = true;
            }
        }
        assert!(saw_skipped_progress, "expected a skipped progress event");
    }

    #[tokio::test]
    async fn channel_preferences_gate_transport_and_cleanup_over_global_flags() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("@ftps_channel", -1_002, "Ftps", flags(false, true, false))
            .await
            .unwrap();
        prefs
            .upsert_pref("@disabled", -1_003, "Disabled", flags(false, false, true))
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let ftps_file = write_file(temp.path(), "Ftps", "f.mp3", b"ftps bytes");
        let disabled_file = write_file(temp.path(), "Disabled", "d.mp3", b"disabled bytes");
        let uploader = Arc::new(FakeUploader::new());
        let state = Arc::new(AppState::new());

        // Both transports configured and global cleanup flags on: the channel
        // preference must select FTPS and disable cleanup.
        let mut settings = base_settings(temp.path());
        settings.sftp = Some(sftp_config());
        settings.ftps = Some(ftps_config(1));
        settings.cleanup_local_after_sftp = true;
        settings.cleanup_local_after_ftps = true;
        let worker = worker(test_db.db(), &state, settings, &uploader);

        let report = worker
            .clone()
            .process_batch(vec![
                UploadJob {
                    channel_id: -1_002,
                    message_id: 1,
                    local_path: ftps_file.clone(),
                },
                UploadJob {
                    channel_id: -1_003,
                    message_id: 2,
                    local_path: disabled_file.clone(),
                },
            ])
            .await;

        assert_eq!(report.processed(), 2);
        assert_eq!(report.uploaded(), 1);
        assert_eq!(report.failed(), 1);
        assert_eq!(
            report.outcomes[0],
            UploadJobOutcome::Uploaded {
                transport: TransportKind::Ftps,
                remote_path: "/remote/Ftps/f.mp3".to_string(),
                deleted_local: false,
            }
        );
        assert_eq!(
            report.outcomes[1],
            UploadJobOutcome::Failed {
                error: "Включите SFTP или FTPS для загрузки.".to_string(),
            }
        );

        // FTPS was used and the local file kept despite global cleanup being on.
        let calls = uploader.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].transport, TransportKind::Ftps);
        assert_eq!(calls[0].file_name, "f.mp3");
        assert!(ftps_file.is_file());
        assert!(disabled_file.is_file());

        let uploads = RemoteUploadsRepo::new(test_db.db());
        let rows = uploads.list(-1_002).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].transport, "FTPS");
        assert_eq!(rows[0].remote_path.as_deref(), Some("/remote/Ftps/f.mp3"));
        assert!(!uploads.exists(-1_003, 2, None).await.unwrap());

        let status = state.status();
        assert_eq!(status.sftp_uploaded, 1);
        assert_eq!(status.sftp_failed, 1);
        assert!(
            status
                .message
                .contains("Включите SFTP или FTPS для загрузки."),
            "unexpected message: {}",
            status.message
        );
    }

    #[tokio::test]
    async fn missing_local_file_fails_without_recording_remote_upload() {
        let test_db = TestDb::new().await;
        PreferencesRepo::new(test_db.db())
            .upsert_pref("@book", -1_001, "Book", flags(true, false, true))
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let missing = temp.path().join("Book").join("missing.mp3");
        let uploader = Arc::new(FakeUploader::new());
        let state = Arc::new(AppState::new());
        let mut settings = base_settings(temp.path());
        settings.sftp = Some(sftp_config());
        let worker = worker(test_db.db(), &state, settings, &uploader);

        let report = worker
            .clone()
            .process_batch(vec![UploadJob {
                channel_id: -1_001,
                message_id: 30,
                local_path: missing.clone(),
            }])
            .await;

        assert_eq!(report.processed(), 1);
        assert_eq!(report.failed(), 1);
        assert_eq!(report.uploaded(), 0);
        assert_eq!(report.cleaned(), 0);
        let UploadJobOutcome::Failed { error } = &report.outcomes[0] else {
            panic!("expected failure, got {:?}", report.outcomes[0]);
        };
        assert!(
            error.contains("Локальный файл для upload не найден"),
            "unexpected error: {error}"
        );
        assert!(uploader.calls().is_empty());
        assert!(!missing.exists());

        let uploads = RemoteUploadsRepo::new(test_db.db());
        assert!(!uploads.exists(-1_001, 30, None).await.unwrap());
        let status = state.status();
        assert_eq!(status.sftp_failed, 1);
        assert_eq!(
            status
                .upload_file_progresses
                .get("upload:missing.mp3")
                .and_then(|item| item.state.as_deref()),
            Some("failed")
        );
    }

    #[tokio::test]
    async fn concurrency_never_exceeds_configured_upload_concurrency() {
        let test_db = TestDb::new().await;
        PreferencesRepo::new(test_db.db())
            .upsert_pref("@book", -1_001, "Book", flags(true, false, false))
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let uploader = Arc::new(FakeUploader::new());
        // All uploads block on a closed gate so in-flight work is observable.
        let gate = Arc::new(Semaphore::new(0));
        uploader.set_gate(Arc::clone(&gate));

        let state = Arc::new(AppState::new());
        let mut settings = base_settings(temp.path());
        settings.sftp = Some(sftp_config());
        settings.ftps = Some(ftps_config(2));
        let worker = worker(test_db.db(), &state, settings, &uploader);
        assert_eq!(worker.concurrency(), 2);

        let mut jobs = Vec::new();
        for id in 1..=5 {
            let path = write_file(temp.path(), "Book", &format!("{id}.mp3"), b"abc");
            jobs.push(UploadJob {
                channel_id: -1_001,
                message_id: id,
                local_path: path,
            });
        }

        let batch = tokio::spawn(worker.clone().process_batch(jobs));
        wait_until(Duration::from_secs(5), || uploader.in_flight() >= 2).await;
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(
            uploader.max_in_flight(),
            2,
            "in-flight peak must equal the configured limit"
        );
        assert_eq!(uploader.in_flight(), 2, "only two uploads may run at once");

        gate.add_permits(5);
        let report = tokio::time::timeout(Duration::from_secs(10), batch)
            .await
            .expect("batch finishes once the gate opens")
            .expect("batch task joins");

        assert_eq!(report.processed(), 5);
        assert_eq!(report.uploaded(), 5);
        assert_eq!(report.failed(), 0);
        assert_eq!(uploader.max_in_flight(), 2);
        let uploads = RemoteUploadsRepo::new(test_db.db());
        assert_eq!(uploads.list(-1_001).await.unwrap().len(), 5);
    }

    #[tokio::test]
    async fn run_consumes_queue_and_cancellation_stops_in_flight_upload() {
        let test_db = TestDb::new().await;
        PreferencesRepo::new(test_db.db())
            .upsert_pref("@book", -1_001, "Book", flags(true, false, false))
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let local_path = write_file(temp.path(), "Book", "slow.mp3", b"slow bytes");
        let uploader = Arc::new(FakeUploader::new());
        uploader.set_reply("slow.mp3", FakeReply::Pending);

        let state = Arc::new(AppState::new());
        state
            .upload_queue
            .send(UploadJob {
                channel_id: -1_001,
                message_id: 7,
                local_path,
            })
            .await
            .unwrap();

        let mut settings = base_settings(temp.path());
        settings.sftp = Some(sftp_config());
        let worker = worker(test_db.db(), &state, settings, &uploader);
        let cancel = CancellationToken::new();
        let run_task = tokio::spawn(worker.clone().run(cancel.clone()));

        let probe = Arc::clone(&uploader);
        wait_until(Duration::from_secs(5), || probe.in_flight() == 1).await;
        wait_until(Duration::from_secs(5), || {
            state
                .status()
                .upload_file_progresses
                .get("upload:slow.mp3")
                .and_then(|item| item.state.as_deref())
                == Some("uploading")
        })
        .await;

        cancel.cancel();
        let report = tokio::time::timeout(Duration::from_secs(2), run_task)
            .await
            .expect("worker stops promptly on cancellation")
            .expect("worker task joins");

        assert_eq!(report.processed(), 1);
        assert_eq!(report.cancelled(), 1);
        assert_eq!(report.uploaded(), 0);
        assert_eq!(report.failed(), 0);
        assert_eq!(report.outcomes[0], UploadJobOutcome::Cancelled);
        assert_eq!(
            state
                .status()
                .upload_file_progresses
                .get("upload:slow.mp3")
                .and_then(|item| item.state.clone())
                .as_deref(),
            Some("cancelled")
        );
        let uploads = RemoteUploadsRepo::new(test_db.db());
        assert!(!uploads.exists(-1_001, 7, None).await.unwrap());
        assert_eq!(state.status().sftp_uploaded, 0);
        assert_eq!(state.status().sftp_failed, 0);
    }
}
