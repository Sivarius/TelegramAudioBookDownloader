//! Stop controls tests (T6.6): `stop_download()` cancels in-flight downloads
//! promptly (removing the partial `.part`), `stop_uploads()` cancels only the
//! upload worker, `stop_all()` stops the scheduler and both workers and marks
//! the runtime as not running, and the workers can be started again after a
//! stop (the status counters reset and pending queue items stay consumable).

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use tempfile::TempDir;
use tgab_app::download::DownloadWorker;
use tgab_app::scheduler::SchedulerConfig;
use tgab_app::state::{AppState, DownloadJob, UploadJob};
use tgab_app::stop::{StartError, StopControls};
use tgab_app::upload_worker::{OrchestratorFactory, UploadWorker};
use tgab_config::settings::{FtpsConfig, ProxyConfig, Settings, SftpConfig};
use tgab_store::downloads_repo::DownloadsRepo;
use tgab_store::preferences_repo::{PreferenceFlags, PreferencesRepo};
use tgab_store::remote_uploads_repo::RemoteUploadsRepo;
use tgab_store::test_support::TestDb;
use tgab_telegram::download::part_path;
use tgab_telegram::gateway::{AudioMessage, LoginToken, QrPoll, TelegramGateway};
use tgab_upload::orchestrator::{
    BackendFactory, BackendOutcome, TransportKind, UploadBackend, UploadError, UploadOrchestrator,
};

mod stop {
    use super::*;

    /// What the fake gateway does for a `download` call.
    #[derive(Clone)]
    enum DownloadReply {
        /// Write these bytes to `dest` (through `<dest>.part`), reporting progress.
        Ok(Vec<u8>),
        /// Write a partial `.part` and block for a long time (cancellation test).
        Pending,
    }

    /// In-memory `TelegramGateway` serving canned audio messages and downloads.
    struct FakeGateway {
        messages: Mutex<HashMap<String, Vec<AudioMessage>>>,
        replies: Mutex<HashMap<i32, DownloadReply>>,
        list_calls: Mutex<Vec<String>>,
        download_calls: Mutex<Vec<i32>>,
    }

    impl FakeGateway {
        fn new() -> Self {
            Self {
                messages: Mutex::new(HashMap::new()),
                replies: Mutex::new(HashMap::new()),
                list_calls: Mutex::new(Vec::new()),
                download_calls: Mutex::new(Vec::new()),
            }
        }

        fn add_messages(&self, channel_ref: &str, messages: Vec<AudioMessage>) {
            self.messages
                .lock()
                .unwrap()
                .entry(channel_ref.to_string())
                .or_default()
                .extend(messages);
        }

        fn set_reply(&self, message_id: i32, reply: DownloadReply) {
            self.replies.lock().unwrap().insert(message_id, reply);
        }

        fn list_calls(&self) -> Vec<String> {
            self.list_calls.lock().unwrap().clone()
        }

        fn download_calls(&self) -> Vec<i32> {
            self.download_calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl TelegramGateway for FakeGateway {
        async fn qr_start(&self) -> Result<LoginToken> {
            bail!("qr_start is not used by stop tests")
        }

        async fn qr_poll(&self, _token: &LoginToken) -> Result<QrPoll> {
            bail!("qr_poll is not used by stop tests")
        }

        async fn submit_password(&self, _password: &str) -> Result<()> {
            bail!("submit_password is not used by stop tests")
        }

        async fn is_authorized(&self) -> Result<bool> {
            Ok(true)
        }

        async fn list_audio(
            &self,
            channel_ref: &str,
            after_id: i32,
            limit: usize,
        ) -> Result<Vec<AudioMessage>> {
            self.list_calls
                .lock()
                .unwrap()
                .push(channel_ref.to_string());
            let guard = self.messages.lock().unwrap();
            let mut found: Vec<AudioMessage> = guard
                .get(channel_ref)
                .into_iter()
                .flatten()
                .filter(|message| message.message_id > after_id)
                .cloned()
                .collect();
            found.sort_by_key(|message| message.message_id);
            found.truncate(limit);
            Ok(found)
        }

        async fn download(
            &self,
            message: &AudioMessage,
            dest_path: &Path,
            progress: &(dyn Fn(u64, u64) + Send + Sync),
        ) -> Result<()> {
            self.download_calls.lock().unwrap().push(message.message_id);
            if let Some(parent) = dest_path.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            let reply = self
                .replies
                .lock()
                .unwrap()
                .get(&message.message_id)
                .cloned()
                .unwrap_or_else(|| DownloadReply::Pending);
            match reply {
                DownloadReply::Ok(bytes) => {
                    let total = bytes.len() as u64;
                    let part = part_path(dest_path);
                    progress(0, total);
                    tokio::fs::write(&part, &bytes).await?;
                    if total > 0 {
                        progress(total / 2, total);
                    }
                    tokio::fs::rename(&part, dest_path).await?;
                    progress(total, total);
                    Ok(())
                }
                DownloadReply::Pending => {
                    let part = part_path(dest_path);
                    tokio::fs::write(&part, b"partial").await?;
                    progress(1, 3);
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    Ok(())
                }
            }
        }
    }

    struct FakeUploader {
        in_flight: AtomicUsize,
    }

    impl FakeUploader {
        fn new() -> Self {
            Self {
                in_flight: AtomicUsize::new(0),
            }
        }

        fn in_flight(&self) -> usize {
            self.in_flight.load(Ordering::SeqCst)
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
            let _guard = InFlightGuard(&self.uploader.in_flight);
            self.uploader.in_flight.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(30)).await;
            let file_name = local_path
                .file_name()
                .map(|name| name.to_string_lossy().to_string())
                .unwrap_or_default();
            let remote_channel_dir = format!("/remote/{channel_folder}");
            Ok(BackendOutcome {
                uploaded: true,
                info: format!("uploaded; remote={remote_channel_dir}/{file_name}"),
                remote_channel_dir,
            })
        }
    }

    fn audio(channel_id: i64, message_id: i32, file_name: &str, size: u64) -> AudioMessage {
        AudioMessage {
            channel_id,
            message_id,
            file_name: file_name.to_string(),
            size,
            mime: Some("audio/mpeg".to_string()),
            date: Utc.with_ymd_and_hms(2026, 12, 29, 10, 0, 0).unwrap(),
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

    #[allow(dead_code)]
    fn ftps_config() -> FtpsConfig {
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
            upload_concurrency: 1,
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
            download_concurrency: 2,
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

    fn flags(check_new: bool, auto_download: bool, auto_sftp: bool) -> PreferenceFlags {
        PreferenceFlags {
            check_new,
            auto_download,
            auto_sftp,
            auto_ftps: false,
            cleanup_local: false,
        }
    }

    fn download_worker(
        gateway: &Arc<FakeGateway>,
        db: &tgab_store::db::Db,
        state: &Arc<AppState>,
        settings: Settings,
    ) -> Arc<DownloadWorker> {
        Arc::new(DownloadWorker::new(
            gateway.clone(),
            db.clone(),
            state.clone(),
            settings,
        ))
    }

    fn upload_worker(
        db: &tgab_store::db::Db,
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

    fn write_file(dir: &Path, folder: &str, name: &str, bytes: &[u8]) -> std::path::PathBuf {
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
    async fn stop_download_cancels_active_download_promptly_and_resets_state() {
        let test_db = TestDb::new().await;
        PreferencesRepo::new(test_db.db())
            .upsert_pref("@book", -1_001, "Book", flags(true, true, false))
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        gateway.add_messages("@book", vec![audio(-1_001, 7, "slow.mp3", 3)]);
        gateway.set_reply(7, DownloadReply::Pending);

        let state = Arc::new(AppState::new());
        let controls = StopControls::new(Arc::clone(&state));
        state
            .download_queue
            .send(DownloadJob {
                channel_id: -1_001,
                message_id: 7,
            })
            .await
            .unwrap();

        let worker = download_worker(&gateway, test_db.db(), &state, base_settings(temp.path()));
        controls.start_download(worker).unwrap();

        assert!(state.status().running);
        assert_eq!(state.status().mode, "download");
        assert!(controls.workers().download);
        assert!(!controls.workers().uploads);

        let dest = temp.path().join("Book").join("slow.mp3");
        let part = part_path(&dest);
        let state_probe = Arc::clone(&state);
        wait_until(Duration::from_secs(5), || {
            part.exists() && state_probe.status().current_message_id == "7"
        })
        .await;

        let started = Instant::now();
        let result = tokio::time::timeout(Duration::from_millis(200), controls.stop_download())
            .await
            .expect("stop_download must return within 200 ms");
        assert!(started.elapsed() < Duration::from_millis(200));

        assert!(result.stopped);
        assert_eq!(result.message, "Текущая задача остановлена.");
        assert!(!part.exists(), "partial .part must be removed on stop");
        assert!(!dest.exists());
        assert_eq!(gateway.download_calls(), vec![7]);
        assert!(
            !DownloadsRepo::new(test_db.db())
                .is_downloaded(-1_001, 7)
                .await
                .unwrap()
        );

        let status = state.status();
        assert!(!status.running);
        assert_eq!(status.mode, "idle");
        assert_eq!(status.message, "Текущая задача остановлена.");
        assert_eq!(
            status
                .file_progresses
                .get("7")
                .and_then(|item| item.state.clone())
                .as_deref(),
            Some("cancelled")
        );
        assert!(!controls.workers().download);
    }

    #[tokio::test]
    async fn stop_download_when_idle_reports_nothing_running() {
        let state = Arc::new(AppState::new());
        let controls = StopControls::new(Arc::clone(&state));

        let result = controls.stop_download().await;
        assert!(!result.stopped);
        assert_eq!(result.message, "Активная загрузка не выполняется.");

        let status = state.status();
        assert!(!status.running);
        assert_eq!(status.mode, "idle");
        assert_eq!(status.message, "Активная загрузка не выполняется.");
        assert!(!controls.stop_all().await.stopped);
    }

    #[tokio::test]
    async fn restart_download_after_stop_resets_counters_and_consumes_queue_again() {
        let test_db = TestDb::new().await;
        PreferencesRepo::new(test_db.db())
            .upsert_pref("@book", -1_001, "Book", flags(true, true, false))
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        gateway.add_messages("@book", vec![audio(-1_001, 7, "slow.mp3", 3)]);
        gateway.set_reply(7, DownloadReply::Pending);

        let state = Arc::new(AppState::new());
        let controls = StopControls::new(Arc::clone(&state));
        state
            .download_queue
            .send(DownloadJob {
                channel_id: -1_001,
                message_id: 7,
            })
            .await
            .unwrap();

        let worker = download_worker(&gateway, test_db.db(), &state, base_settings(temp.path()));
        controls.start_download(worker).unwrap();
        let part = part_path(&temp.path().join("Book").join("slow.mp3"));
        let state_probe = Arc::clone(&state);
        wait_until(Duration::from_secs(5), || {
            part.exists() && state_probe.status().current_message_id == "7"
        })
        .await;
        controls.stop_download().await;
        assert!(!part.exists());

        // Dirty counters from the stopped run; a restart must reset them.
        state.update(|s| {
            s.downloaded = 9;
            s.failed = 4;
            s.skipped = 2;
            s.sftp_uploaded = 7;
            s.progress_percent = 55;
            s.current_message_id = "7".to_string();
            s.last_file = "old/file.mp3".to_string();
        });
        assert!(!state.status().file_progresses.is_empty());

        // Queue a new job: it must still be consumable after the restart (the
        // queue receiver is handed back when the worker is stopped).
        gateway.add_messages("@book", vec![audio(-1_001, 8, "next.mp3", 5)]);
        gateway.set_reply(8, DownloadReply::Ok(b"hello".to_vec()));
        state
            .download_queue
            .send(DownloadJob {
                channel_id: -1_001,
                message_id: 8,
            })
            .await
            .unwrap();

        let worker2 = download_worker(&gateway, test_db.db(), &state, base_settings(temp.path()));
        controls.start_download(worker2).unwrap();

        let status = state.status();
        assert!(status.running);
        assert_eq!(status.mode, "download");
        assert_eq!(status.downloaded, 0);
        assert_eq!(status.failed, 0);
        assert_eq!(status.skipped, 0);
        assert_eq!(status.sftp_uploaded, 0);
        assert_eq!(status.progress_percent, 0);
        assert_eq!(status.current_message_id, "");
        assert_eq!(status.last_file, "");
        assert!(status.file_progresses.is_empty());

        let dest = temp.path().join("Book").join("next.mp3");
        let state_probe = Arc::clone(&state);
        wait_until(Duration::from_secs(5), || {
            dest.exists() && state_probe.status().downloaded == 1
        })
        .await;
        assert!(
            DownloadsRepo::new(test_db.db())
                .is_downloaded(-1_001, 8)
                .await
                .unwrap()
        );
        assert_eq!(
            state
                .status()
                .file_progresses
                .get("8")
                .and_then(|item| item.state.clone())
                .as_deref(),
            Some("done")
        );

        controls.stop_download().await;
        assert!(!state.status().running);
    }

    #[tokio::test]
    async fn stop_uploads_cancels_only_uploads_and_leaves_download_running() {
        let test_db = TestDb::new().await;
        PreferencesRepo::new(test_db.db())
            .upsert_pref("@book", -1_001, "Book", flags(true, true, true))
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let local_path = write_file(temp.path(), "Book", "up.mp3", b"upload bytes");
        let gateway = Arc::new(FakeGateway::new());
        gateway.add_messages("@book", vec![audio(-1_001, 7, "slow.mp3", 3)]);
        gateway.set_reply(7, DownloadReply::Pending);

        let uploader = Arc::new(FakeUploader::new());
        let state = Arc::new(AppState::new());
        let controls = StopControls::new(Arc::clone(&state));

        let mut download_settings = base_settings(temp.path());
        download_settings.sftp = Some(sftp_config());
        let mut upload_settings = base_settings(temp.path());
        upload_settings.sftp = Some(sftp_config());

        state
            .download_queue
            .send(DownloadJob {
                channel_id: -1_001,
                message_id: 7,
            })
            .await
            .unwrap();
        send_upload_job(&state, local_path.clone()).await;

        controls
            .start_download(download_worker(
                &gateway,
                test_db.db(),
                &state,
                download_settings,
            ))
            .unwrap();
        controls
            .start_uploads(upload_worker(
                test_db.db(),
                &state,
                upload_settings,
                &uploader,
            ))
            .unwrap();

        assert!(controls.workers().download);
        assert!(controls.workers().uploads);
        let part = part_path(&temp.path().join("Book").join("slow.mp3"));
        let state_probe = Arc::clone(&state);
        let uploader_probe = Arc::clone(&uploader);
        wait_until(Duration::from_secs(5), || {
            part.exists()
                && uploader_probe.in_flight() == 1
                && state_probe.status().current_message_id == "7"
        })
        .await;

        let result = tokio::time::timeout(Duration::from_millis(200), controls.stop_uploads())
            .await
            .expect("stop_uploads must return within 200 ms");
        assert!(result.stopped);
        assert_eq!(result.message, "Загрузка файлов остановлена.");
        assert!(!controls.workers().uploads);
        assert!(controls.workers().download);
        assert!(state.status().running);
        assert_eq!(state.status().mode, "download");
        assert!(
            local_path.is_file(),
            "cancelled upload keeps the local file"
        );
        assert!(part.exists(), "download keeps running while uploads stop");
        assert!(
            RemoteUploadsRepo::new(test_db.db())
                .list(-1_001)
                .await
                .unwrap()
                .is_empty()
        );

        let download_result = controls.stop_download().await;
        assert!(download_result.stopped);
        assert!(!controls.stop_download().await.stopped);
        assert!(!state.status().running);
        assert_eq!(state.status().mode, "idle");
        assert!(!part.exists());
    }

    async fn send_upload_job(state: &AppState, local_path: std::path::PathBuf) {
        state
            .upload_queue
            .send(UploadJob {
                channel_id: -1_001,
                message_id: 9,
                local_path,
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn stop_all_stops_scheduler_and_workers_and_can_restart() {
        let test_db = TestDb::new().await;
        let prefs = PreferencesRepo::new(test_db.db());
        prefs
            .upsert_pref("@sched", -2_002, "Sched", flags(true, false, false))
            .await
            .unwrap();
        prefs
            .upsert_pref("@book", -1_001, "Book", flags(true, true, false))
            .await
            .unwrap();

        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        gateway.add_messages("@book", vec![audio(-1_001, 7, "slow.mp3", 3)]);
        gateway.set_reply(7, DownloadReply::Pending);

        let state = Arc::new(AppState::new());
        let controls = StopControls::new(Arc::clone(&state));
        state
            .download_queue
            .send(DownloadJob {
                channel_id: -1_001,
                message_id: 7,
            })
            .await
            .unwrap();

        let config = SchedulerConfig {
            interval: Duration::from_millis(20),
            ..SchedulerConfig::default()
        };
        controls
            .start_scheduler(gateway.clone(), prefs.clone(), config.clone())
            .unwrap();
        assert!(controls.workers().scheduler);

        controls
            .start_download(download_worker(
                &gateway,
                test_db.db(),
                &state,
                base_settings(temp.path()),
            ))
            .unwrap();
        assert!(state.status().running);

        let part = part_path(&temp.path().join("Book").join("slow.mp3"));
        let gateway_probe = Arc::clone(&gateway);
        let state_probe = Arc::clone(&state);
        wait_until(Duration::from_secs(5), || {
            part.exists()
                && state_probe.status().current_message_id == "7"
                && gateway_probe.list_calls().iter().any(|c| c == "@sched")
        })
        .await;

        let result = tokio::time::timeout(Duration::from_millis(200), controls.stop_all())
            .await
            .expect("stop_all must return within 200 ms");
        assert!(result.stopped);
        assert_eq!(result.message, "Остановка выполнена.");
        assert!(!result.message.is_empty());

        assert!(!state.status().running);
        assert_eq!(state.status().mode, "idle");
        assert_eq!(state.status().message, "Остановка выполнена.");
        let workers = controls.workers();
        assert!(!workers.download);
        assert!(!workers.uploads);
        assert!(!workers.scheduler);
        assert!(!part.exists());

        // Scheduler stopped: no further scans.
        let calls = gateway.list_calls().len();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(gateway.list_calls().len(), calls);

        // Restart: workers and scheduler can be started again.
        let restart_worker =
            download_worker(&gateway, test_db.db(), &state, base_settings(temp.path()));
        controls.start_download(restart_worker).unwrap();
        controls
            .start_scheduler(gateway.clone(), prefs.clone(), config)
            .unwrap();
        assert!(state.status().running);
        assert_eq!(state.status().mode, "download");
        assert!(controls.workers().download);
        assert!(controls.workers().scheduler);

        controls.stop_all().await;
        assert!(!state.status().running);
        assert!(!controls.workers().download);
        assert!(!controls.workers().scheduler);
    }

    #[tokio::test]
    async fn starting_same_worker_twice_is_rejected_until_stopped() {
        let test_db = TestDb::new().await;
        let temp = TempDir::new().unwrap();
        let gateway = Arc::new(FakeGateway::new());
        let uploader = Arc::new(FakeUploader::new());
        let state = Arc::new(AppState::new());
        let controls = StopControls::new(Arc::clone(&state));

        let download = download_worker(&gateway, test_db.db(), &state, base_settings(temp.path()));
        controls.start_download(download.clone()).unwrap();
        assert_eq!(
            controls.start_download(download.clone()),
            Err(StartError::DownloadAlreadyRunning)
        );

        let mut settings = base_settings(temp.path());
        settings.sftp = Some(sftp_config());
        let upload = upload_worker(test_db.db(), &state, settings, &uploader);
        controls.start_uploads(upload.clone()).unwrap();
        assert_eq!(
            controls.start_uploads(upload),
            Err(StartError::UploadsAlreadyRunning)
        );

        let config = SchedulerConfig::default();
        let prefs = PreferencesRepo::new(test_db.db());
        controls
            .start_scheduler(gateway.clone(), prefs.clone(), config.clone())
            .unwrap();
        assert_eq!(
            controls.start_scheduler(gateway.clone(), prefs.clone(), config.clone()),
            Err(StartError::SchedulerAlreadyRunning)
        );

        controls.stop_all().await;
        // After stop_all the same handles can be started again.
        controls.start_download(download).unwrap();
        controls
            .start_scheduler(gateway.clone(), prefs, config)
            .unwrap();
        controls.stop_all().await;
    }
}
